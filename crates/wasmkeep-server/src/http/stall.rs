//! Cuts a connection whose writes make no progress for too long: a client
//! that asks for a response and then stops reading would otherwise hold
//! its connection slot, and the response, for as long as it likes.
//!
//! Only a write that is waiting counts. A connection with nothing to
//! write (kept alive between requests, an idle WebSocket) is never cut by
//! this, nor is a slow reader that keeps taking bytes.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// How a transport tells a peer that takes bytes slowly from one that takes
/// none, once a write has waited for the limit.
///
/// A socket's own word is not enough. It takes bytes as long as its send
/// buffer has room, whether or not the peer reads; and it reports room to
/// write only once about a third of the buffer is free, which a slow reader
/// may need longer than the limit for.
pub(crate) trait Peer {
    /// The bytes written that the peer has not taken yet (not acknowledged),
    /// or `None` where the system does not say.
    fn not_taken(&self) -> Option<u64>;

    /// Writes what of `buf` the transport takes now, without its readiness:
    /// `None` when it takes nothing (or cannot be asked). Asked only when
    /// [`Self::not_taken`] says nothing.
    fn offer(&self, buf: &[u8]) -> Option<io::Result<usize>>;
}

impl Peer for tokio::net::TcpStream {
    #[cfg(unix)]
    fn not_taken(&self) -> Option<u64> {
        wasmkeep_runtime::socket::unacknowledged(std::os::fd::AsFd::as_fd(self))
    }

    #[cfg(not(unix))]
    fn not_taken(&self) -> Option<u64> {
        None
    }

    #[cfg(unix)]
    fn offer(&self, buf: &[u8]) -> Option<io::Result<usize>> {
        // The socket is non-blocking: this takes what fits, or fails with
        // EAGAIN. Nothing of `buf` was written before (its poll was
        // pending), so the stream's order holds.
        match rustix::io::write(self, buf) {
            Ok(0) => None,
            Ok(n) => Some(Ok(n)),
            Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => None,
            Err(e) => Some(Err(e.into())),
        }
    }

    #[cfg(not(unix))]
    fn offer(&self, _buf: &[u8]) -> Option<io::Result<usize>> {
        None
    }
}

impl Peer for tokio::io::DuplexStream {
    fn not_taken(&self) -> Option<u64> {
        None
    }

    fn offer(&self, _buf: &[u8]) -> Option<io::Result<usize>> {
        None
    }
}

/// Offers taken in a row, with the transport not ready to write in between,
/// that count as the peer reading, where it cannot be asked what it took.
/// They may only have found room in the send buffer. A slow reader has this
/// many limits (ten minutes by default) to free enough for the transport to
/// report room: only a write it was ready for starts the count again. A
/// flush does not: a socket's is always ready, and one follows each small
/// answer.
const OFFERS_IN_A_ROW: u32 = 10;

/// `io`, whose writes fail with `TimedOut` once one has waited for `limit`
/// and the peer took nothing in that time.
///
/// Looked at when a write begins to wait, and then once a limit: a peer that
/// stops is cut between one limit and two after the last byte it took.
pub(crate) struct WriteIdle<I> {
    io: I,
    limit: Duration,
    /// Set while a write waits: when to look at the peer next.
    stalled: Option<Pin<Box<tokio::time::Sleep>>>,
    /// Bytes `io` took, since the start.
    written: u64,
    /// Of those, the bytes the peer had taken when last looked at.
    taken: u64,
    /// See [`OFFERS_IN_A_ROW`].
    offers: u32,
    /// It gave up on the peer: counted once.
    cut: bool,
}

impl<I: Peer> WriteIdle<I> {
    pub(crate) fn new(io: I, limit: Duration) -> Self {
        Self {
            io,
            limit,
            stalled: None,
            written: 0,
            taken: 0,
            offers: 0,
            cut: false,
        }
    }

    /// Looks at what the peer took: whether it is more than at the last
    /// look, or `None` where the system does not say.
    fn peer_took(&mut self) -> Option<bool> {
        let taken = self.written.saturating_sub(self.io.not_taken()?);
        let more = taken > self.taken;
        self.taken = self.taken.max(taken);
        Some(more)
    }

    /// Whether the write that waits has waited `limit`; its first wait arms
    /// the deadline and looks at the peer.
    fn timed_out(&mut self, cx: &mut Context<'_>) -> bool {
        if self.stalled.is_none() {
            let _ = self.peer_took();
        }
        let limit = self.limit;
        let deadline = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        deadline.as_mut().poll(cx).is_ready()
    }

    /// The inner call returned `polled`. Done, it clears the deadline. A
    /// wait arms it (once); when it passes, the wait goes on for another
    /// limit if the peer took anything, and fails otherwise. Where the peer
    /// cannot be asked, `offered` stands in for it: the bytes `io` takes
    /// then, [`OFFERS_IN_A_ROW`] times at most.
    fn after<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
        offered: impl FnOnce(&I) -> Option<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            self.stalled = None;
            return polled;
        }
        while self.timed_out(cx) {
            self.stalled = None;
            match self.peer_took() {
                // Armed again, for a whole limit from now.
                Some(true) => {}
                Some(false) => return Poll::Ready(Err(self.give_up())),
                None => {
                    if self.offers < OFFERS_IN_A_ROW
                        && let Some(taken) = offered(&self.io)
                    {
                        self.offers += 1;
                        return Poll::Ready(taken);
                    }
                    return Poll::Ready(Err(self.give_up()));
                }
            }
        }
        Poll::Pending
    }

    /// [`Self::after`] a write: one `io` was ready for ends a row of offers,
    /// and the bytes it took, offered ones too, are counted.
    fn after_write(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<usize>>,
        offered: impl FnOnce(&I) -> Option<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if polled.is_ready() {
            self.offers = 0;
        }
        let wrote = self.after(cx, polled, offered);
        if let Poll::Ready(Ok(n)) = &wrote {
            self.written = self
                .written
                .saturating_add(u64::try_from(*n).unwrap_or(u64::MAX));
        }
        wrote
    }

    /// The peer took nothing: the write's error, and the connection counted.
    fn give_up(&mut self) -> io::Error {
        if !std::mem::replace(&mut self.cut, true) {
            crate::metrics::inc(&crate::metrics::METRICS.write_idle_cuts);
        }
        io::Error::new(
            io::ErrorKind::TimedOut,
            "the peer read nothing for the write-idle limit",
        )
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for WriteIdle<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Peer + Unpin> AsyncWrite for WriteIdle<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.io).poll_write(cx, buf);
        self.after_write(cx, polled, |io| io.offer(buf))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.after_write(cx, polled, |io| {
            bufs.iter()
                .find(|b| !b.is_empty())
                .and_then(|b| io.offer(b))
        })
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.io).poll_flush(cx);
        self.after(cx, polled, |_| None)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.io).poll_shutdown(cx);
        self.after(cx, polled, |_| None)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_write_nobody_reads_fails_after_the_limit() {
        let (_reader, io) = tokio::io::duplex(4);
        let mut io = WriteIdle::new(io, Duration::from_millis(100));
        let err = tokio::time::timeout(Duration::from_secs(5), io.write_all(b"0123456789"))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn time_with_nothing_to_write_does_not_count() {
        let (mut reader, io) = tokio::io::duplex(4);
        let mut io = WriteIdle::new(io, Duration::from_millis(50));
        tokio::time::sleep(Duration::from_millis(200)).await;
        io.write_all(b"ab").await.unwrap();
        let mut buf = [0u8; 2];
        reader.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ab");
    }

    #[tokio::test(start_paused = true)]
    async fn each_accepted_byte_restarts_the_limit() {
        let (mut reader, io) = tokio::io::duplex(1);
        let mut io = WriteIdle::new(io, Duration::from_millis(100));
        let read = tokio::spawn(async move {
            let mut got = Vec::new();
            let mut buf = [0u8; 1];
            while got.len() < 10 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                reader.read_exact(&mut buf).await.unwrap();
                got.push(buf[0]);
            }
            got
        });
        // About 400 ms in all, well past the limit, yet never 100 ms idle.
        io.write_all(b"0123456789").await.unwrap();
        assert_eq!(read.await.unwrap(), b"0123456789");
    }

    /// A transport that is ready for one write once `ready` is set, and
    /// takes any offer. It says how much its peer has not taken, or nothing.
    struct Takes {
        ready: Arc<AtomicBool>,
        not_taken: Option<Arc<AtomicU64>>,
    }

    impl Peer for Takes {
        fn not_taken(&self) -> Option<u64> {
            self.not_taken.as_ref().map(|n| n.load(Ordering::SeqCst))
        }
        fn offer(&self, buf: &[u8]) -> Option<io::Result<usize>> {
            Some(Ok(buf.len()))
        }
    }

    impl AsyncWrite for Takes {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.ready.swap(false, Ordering::SeqCst) {
                return Poll::Ready(Ok(buf.len()));
            }
            Poll::Pending
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A real socket of a system that does not say what the peer took.
    #[cfg(target_os = "linux")]
    struct Unasked(tokio::net::TcpStream);

    #[cfg(target_os = "linux")]
    impl Peer for Unasked {
        fn not_taken(&self) -> Option<u64> {
            None
        }
        fn offer(&self, buf: &[u8]) -> Option<io::Result<usize>> {
            self.0.offer(buf)
        }
    }

    #[cfg(target_os = "linux")]
    impl AsyncWrite for Unasked {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    /// Where the system does not say what the peer took, offers taken keep
    /// a connection a set number of times in a row; a write the transport
    /// was ready for starts the count again, a flush does not.
    #[tokio::test(start_paused = true)]
    async fn offers_taken_in_a_row_are_counted_where_the_peer_cannot_be_asked() {
        let ready = Arc::new(AtomicBool::new(false));
        let takes = Takes {
            ready: Arc::clone(&ready),
            not_taken: None,
        };
        let mut io = WriteIdle::new(takes, Duration::from_secs(1));
        for _ in 0..OFFERS_IN_A_ROW {
            io.write_all(b"x").await.unwrap();
            io.flush().await.unwrap();
        }
        ready.store(true, Ordering::SeqCst);
        io.write_all(b"x").await.unwrap();
        for _ in 0..OFFERS_IN_A_ROW {
            io.write_all(b"x").await.unwrap();
            io.flush().await.unwrap();
        }
        let cuts = || {
            crate::metrics::METRICS
                .write_idle_cuts
                .load(Ordering::Relaxed)
        };
        let before = cuts();
        for _ in 0..2 {
            let err = io.write_all(b"x").await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        }
        assert_eq!(cuts() - before, 1, "a connection cut is counted once");
    }

    /// What the peer took before a write began to wait does not count, and
    /// room for the bytes that wait does not either: cut at the limit. What
    /// it takes while the write waits does, for one more limit.
    #[tokio::test(start_paused = true)]
    async fn only_what_the_peer_takes_during_the_wait_counts() {
        let limit = Duration::from_secs(60);
        for takes_more in [false, true] {
            let not_taken = Arc::new(AtomicU64::new(0));
            let takes = Takes {
                ready: Arc::new(AtomicBool::new(true)),
                not_taken: Some(Arc::clone(&not_taken)),
            };
            let mut io = WriteIdle::new(takes, limit);
            io.write_all(&[0; 100]).await.unwrap();
            not_taken.store(40, Ordering::SeqCst);
            let started = tokio::time::Instant::now();
            let waits = tokio::spawn(async move { io.write_all(b"x").await });
            tokio::time::sleep(limit / 2).await;
            if takes_more {
                not_taken.store(39, Ordering::SeqCst);
            }
            let err = waits.await.unwrap().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
            let limits = if takes_more { 2 } else { 1 };
            let over = started.elapsed().saturating_sub(limit * limits);
            assert!(started.elapsed() >= limit * limits, "{takes_more}");
            assert!(over < Duration::from_secs(1), "{takes_more}: {over:?}");
        }
    }

    /// A real socket whose client never reads is cut.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_socket_whose_client_never_reads_is_cut() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut io = WriteIdle::new(server, Duration::from_millis(300));
        let chunk = vec![0u8; 1 << 20];
        let err = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Err(e) = io.write_all(&chunk).await {
                    return e;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    /// A connected pair whose server side has a send buffer of 2 MiB and
    /// whose client takes little ahead of its reads, whatever this machine's
    /// defaults: neither grows.
    #[cfg(target_os = "linux")]
    async fn fixed_pair() -> (tokio::net::TcpStream, tokio::net::TcpStream) {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(1 << 20).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let client = tokio::net::TcpSocket::new_v4().unwrap();
        client.set_recv_buffer_size(64 * 1024).unwrap();
        let client = client.connect(listener.local_addr().unwrap()).await;
        let (server, _) = listener.accept().await.unwrap();
        (client.unwrap(), server)
    }

    /// Writes answers of 119 bytes until one fails, each flushed, as the
    /// HTTP server does; `waits` is told when one has waited 50 ms (the
    /// buffers are full).
    #[cfg(target_os = "linux")]
    async fn small_answers<I: AsyncWrite + Peer + Unpin>(
        mut io: WriteIdle<I>,
        waits: tokio::sync::oneshot::Sender<()>,
    ) -> io::Error {
        let mut waits = Some(waits);
        loop {
            let write = io.write_all(&[7u8; 119]);
            tokio::pin!(write);
            let wrote = match tokio::time::timeout(Duration::from_millis(50), &mut write).await {
                Ok(wrote) => wrote,
                Err(_) => {
                    if let Some(waits) = waits.take() {
                        let _ = waits.send(());
                    }
                    write.await
                }
            };
            if let Err(e) = wrote {
                return e;
            }
            io.flush().await.unwrap();
        }
    }

    /// Room left in the send buffer, too little for the socket to report it,
    /// takes a small answer at each limit. That is not the client reading:
    /// one that took some bytes and then none is cut at the limit.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn small_answers_that_fit_the_send_buffer_are_not_progress() {
        let (client, server) = fixed_pair().await;
        let limit = Duration::from_millis(400);
        // One look may still see what it took before it stopped.
        takes_some_then_none(client, server, limit, limit * 6).await;
    }

    /// The same where the system does not say what the client took: the
    /// answers that fit are taken ten times, and no more.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn small_answers_that_fit_are_bounded_where_the_peer_cannot_be_asked() {
        let (client, server) = fixed_pair().await;
        let limit = Duration::from_millis(200);
        takes_some_then_none(
            client,
            Unasked(server),
            limit,
            limit * (OFFERS_IN_A_ROW + 5),
        )
        .await;
    }

    #[cfg(target_os = "linux")]
    async fn takes_some_then_none<I: AsyncWrite + Peer + Unpin + Send + 'static>(
        mut client: tokio::net::TcpStream,
        server: I,
        limit: Duration,
        within: Duration,
    ) {
        let (waits, full) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn(small_answers(WriteIdle::new(server, limit), waits));
        full.await.unwrap();
        // Frees room, less than the third that would wake the writer.
        let mut taken = vec![0u8; 300 * 1024];
        client.read_exact(&mut taken).await.unwrap();
        let stopped = std::time::Instant::now();
        let err = tokio::time::timeout(Duration::from_secs(10), writer)
            .await
            .expect("a client that takes nothing keeps the connection")
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(stopped.elapsed() < within, "{:?}", stopped.elapsed());
    }

    /// The same small answers, to a client that stops for less than the
    /// limit again and again, and takes too little each time to wake the
    /// writer: it is never cut.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_that_pauses_for_less_than_the_limit_is_not_cut() {
        let (mut client, server) = fixed_pair().await;
        let (waits, full) = tokio::sync::oneshot::channel();
        // The rounds together take longer than the limit, and one pause is far
        // below it, also on a machine under load.
        let io = WriteIdle::new(server, Duration::from_secs(4));
        let writer = tokio::spawn(small_answers(io, waits));
        full.await.unwrap();
        for round in 0..12 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut taken = vec![0u8; 100 * 1024];
            client.read_exact(&mut taken).await.unwrap();
            assert!(!writer.is_finished(), "cut in round {round}");
        }
        writer.abort();
    }

    /// A socket with a large send buffer reports room only once about a
    /// third of it is free, which a slow reader takes long to free: what it
    /// took by each limit keeps the writer waiting.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_reader_behind_a_large_send_buffer_is_not_cut() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(4 << 20).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpSocket::new_v4().unwrap();
        client.set_recv_buffer_size(64 * 1024).unwrap();
        let mut client = client.connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut io = WriteIdle::new(server, Duration::from_millis(500));
        let writer = tokio::spawn(async move {
            let chunk = vec![0u8; 64 * 1024];
            loop {
                if let Err(e) = io.write_all(&chunk).await {
                    return e;
                }
            }
        });
        // About 320 KiB/s: freeing a third of an 8 MiB buffer takes over
        // 8 s, sixteen times the limit.
        let started = std::time::Instant::now();
        let mut buf = vec![0u8; 32 * 1024];
        while started.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut chunk = 0;
            while chunk < buf.len() {
                match client.read(&mut buf[chunk..]).await {
                    Ok(0) | Err(_) => panic!("the slow reader was cut"),
                    Ok(n) => chunk += n,
                }
            }
            assert!(!writer.is_finished(), "the writer gave up");
        }
        writer.abort();
    }
}
