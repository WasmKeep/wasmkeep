//! A channel's leg (ADR 0050, section 1): the host's side of a channel.
//!
//! A local leg is a socket of this node's registry, run by
//! `ServiceInner::run_leg` over a [`LegServer`] instead of a transport. A
//! relayed leg is the relayed hand-off that exists, whose connection to
//! the owner this node ends itself ([`run_relayed`]): it is that socket's
//! WebSocket client. Either way the channel sees a [`LegEnd`].

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::socket_limits::QueuedBytes;
use crate::websocket::WritingBytes;

/// A connection a relayed leg ends: the owner's side of a relay.
pub(crate) trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> Io for T {}

/// A relayed leg's connection to the owner after its 101, and the session
/// the relay holds.
pub(crate) struct Relayed {
    pub(crate) io: Box<dyn Io>,
    pub(crate) permit: crate::socket_limits::SessionPermit,
}

/// A message toward the client, its bytes still charged (to the socket's
/// queue, its app, its process and the channel's share) until the channel
/// socket has written it.
pub(crate) struct Item {
    pub(crate) msg: WsMessage,
    pub(crate) charge: WritingBytes,
}

/// What the client sends a leg. Its close goes beside the messages, in
/// [`LegEnd::close_leg`], so it never waits behind them nor is lost when
/// their queue is full.
#[derive(Debug)]
pub(crate) enum LegIn {
    Message(WsMessage),
}

/// The client's messages a leg has passed on: the window the host gives
/// back (ADR 0050, section 4).
#[derive(Debug)]
pub(crate) struct Consumed {
    bytes: AtomicU64,
    messages: AtomicU64,
    wake: Arc<Notify>,
}

impl Consumed {
    pub(crate) fn new(wake: Arc<Notify>) -> Arc<Self> {
        Arc::new(Self {
            bytes: AtomicU64::new(0),
            messages: AtomicU64::new(0),
            wake,
        })
    }
    /// One message of `bytes` passed on.
    pub(crate) fn add(&self, bytes: usize) {
        self.bytes.fetch_add(bytes as u64, Ordering::AcqRel);
        self.messages.fetch_add(1, Ordering::AcqRel);
        self.wake.notify_one();
    }
    /// What was passed on since the last take.
    pub(crate) fn take(&self) -> (u64, u64) {
        (
            self.bytes.swap(0, Ordering::AcqRel),
            self.messages.swap(0, Ordering::AcqRel),
        )
    }
}

/// The host's side of a leg.
pub(crate) struct LegServer {
    /// Messages toward the client.
    pub(crate) data: mpsc::Sender<Item>,
    /// The leg's close, with its code and reason (the actor's or the
    /// host's): sent at once, whatever the channel's credit.
    pub(crate) close: Option<oneshot::Sender<(u16, String)>>,
    /// The client's messages.
    pub(crate) from_client: mpsc::Receiver<LegIn>,
    /// The client's close (an `unsub`, a cancel, the host closing the
    /// channel): its code. Dropped unsent: the client is gone (1006).
    /// Either way the messages still queued are not delivered.
    pub(crate) client_close: oneshot::Receiver<(u16, String)>,
    pub(crate) consumed: Arc<Consumed>,
    /// Dropped last, when the leg's cleanup is done.
    _done: oneshot::Sender<()>,
}

impl LegServer {
    /// Says the leg closed with `code` and `reason`, once.
    pub(crate) fn closed(&mut self, code: u16, reason: String) {
        if let Some(close) = self.close.take() {
            let _ = close.send((code, reason));
        }
    }
}

/// The channel's side of a leg.
pub(crate) struct LegEnd {
    pub(crate) data: mpsc::Receiver<Item>,
    pub(crate) close: oneshot::Receiver<(u16, String)>,
    pub(crate) to_leg: mpsc::Sender<LegIn>,
    /// The client's close, sent once; dropped when the client is gone.
    pub(crate) close_leg: Option<oneshot::Sender<(u16, String)>>,
    pub(crate) done: oneshot::Receiver<()>,
    pub(crate) consumed: Arc<Consumed>,
    /// Whether the leg is relayed (for the metric).
    pub(crate) relayed: bool,
}

/// Waits until a leg closed: its code and reason (1006 if it ended without
/// saying any), and whether it is `done` already. A leg says its close, then
/// ends; both can fall between the look at `close` and the one at `done`,
/// so `close` is looked at again once `done` is seen. Taken for a leg that
/// said nothing, it would lose the actor's code.
pub(crate) async fn closed(
    close: &mut oneshot::Receiver<(u16, String)>,
    done: impl Future,
) -> ((u16, String), bool) {
    let (said, ended) = tokio::select! {
        biased;
        said = &mut *close => (said.ok(), false),
        _ = done => (None, true),
    };
    let said = said.or_else(|| ended.then(|| close.try_recv().ok()).flatten());
    (said.unwrap_or((1006, String::new())), ended)
}

/// The client's next message (`next`), or why there is none: its close, or
/// `None` when it is gone. As in [`closed`], a client's close and the end of
/// its messages can both fall between the two looks, so `close` is looked at
/// again at that end: the actor would be told 1006 for a client that said
/// its code.
pub(crate) async fn from_client<T>(
    close: &mut oneshot::Receiver<(u16, String)>,
    next: impl Future<Output = Option<T>>,
) -> Result<T, Option<(u16, String)>> {
    tokio::select! {
        biased;
        said = &mut *close => Err(said.ok()),
        next = next => next.ok_or_else(|| close.try_recv().ok()),
    }
}

/// A leg's two sides. `toward_client` messages may wait between the leg
/// and the channel; `from_client` bounds what the client may have in
/// flight (its window, plus one).
pub(crate) fn pair(
    toward_client: usize,
    from_client: usize,
    consumed: Arc<Consumed>,
) -> (LegServer, LegEnd) {
    let (data_tx, data_rx) = mpsc::channel(toward_client.max(1));
    let (close_tx, close_rx) = oneshot::channel();
    let (in_tx, in_rx) = mpsc::channel(from_client.max(1));
    let (done_tx, done_rx) = oneshot::channel();
    let (client_close_tx, client_close_rx) = oneshot::channel();
    (
        LegServer {
            data: data_tx,
            close: Some(close_tx),
            from_client: in_rx,
            client_close: client_close_rx,
            consumed: Arc::clone(&consumed),
            _done: done_tx,
        },
        LegEnd {
            data: data_rx,
            close: close_rx,
            to_leg: in_tx,
            close_leg: Some(client_close_tx),
            done: done_rx,
            consumed,
            relayed: false,
        },
    )
}

/// Ends a relayed leg: the WebSocket client of the owner's socket. It is
/// always read, so the owner's pings are answered and its close is seen
/// whatever the channel's credit; what cannot be written to the client yet
/// waits in a bounded buffer here, and when that overflows the channel is
/// closed (1013, `slow`) and the owner sees a close.
pub(crate) fn relayed_leg(
    relayed: Relayed,
    buffer: Arc<QueuedBytes>,
    messages: usize,
    from_client: usize,
    wake: Arc<Notify>,
    timings: Timings,
) -> LegEnd {
    let consumed = Consumed::new(wake);
    let (server, mut end) = pair(messages, from_client, consumed);
    end.relayed = true;
    tokio::spawn(run_relayed(relayed, server, buffer, timings));
    end
}

/// A relayed leg's timings: how long it waits for the owner's close after
/// its own, when it pings a silent owner, and how long it waits for the
/// pong.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timings {
    pub(crate) close_wait: std::time::Duration,
    pub(crate) ping_after: std::time::Duration,
    pub(crate) pong_wait: std::time::Duration,
}

async fn run_relayed(
    relayed: Relayed,
    mut server: LegServer,
    buffer: Arc<QueuedBytes>,
    timings: Timings,
) {
    let Relayed { io, permit } = relayed;
    let _permit = permit;
    let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
        io,
        tokio_tungstenite::tungstenite::protocol::Role::Client,
        Some(crate::websocket::config()),
    )
    .await;
    let (mut sink, mut stream) = ws.split();
    // The writer: the client's messages to the owner, one at a time; the
    // window comes back once each is written (the relay gives no word of
    // the owner's mailbox).
    let mut from_client = std::mem::replace(&mut server.from_client, mpsc::channel(1).1);
    let mut client_close = std::mem::replace(&mut server.client_close, oneshot::channel().1);
    let consumed = Arc::clone(&server.consumed);
    let (stop_tx, mut stop_rx) = oneshot::channel::<(u16, String)>();
    let (ping_tx, mut ping_rx) = mpsc::channel::<()>(1);
    let mut writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                stop = &mut stop_rx => {
                    if let Ok((code, reason)) = stop {
                        let _ = sink.send(crate::websocket::close_frame(code, reason)).await;
                    }
                    break;
                }
                Some(()) = ping_rx.recv() => {
                    if sink.send(WsMessage::Ping(bytes::Bytes::new())).await.is_err() {
                        break;
                    }
                }
                next = self::from_client(&mut client_close, from_client.recv()) => match next {
                    Ok(LegIn::Message(msg)) => {
                        let size = msg.len();
                        if sink.send(msg).await.is_err() {
                            break;
                        }
                        consumed.add(size);
                    }
                    Err(Some((code, reason))) => {
                        let _ = sink.send(crate::websocket::close_frame(code, reason)).await;
                        // The owner's close answers it, within the close wait.
                        return;
                    }
                    // The channel socket went: the relay is cut, and the
                    // owner delivers a client gone.
                    Err(None) => break,
                },
            }
        }
        let _ = sink.close().await;
    });
    let mut stop = Some(stop_tx);
    // Set once the writer ended (the client's close sent, or the relay
    // cut): the owner's close is waited for the close wait at most.
    let mut closing: Option<tokio::time::Instant> = None;
    let mut writer_ended = false;
    let mut pinged = false;
    let slow = |stop: &mut Option<oneshot::Sender<(u16, String)>>| {
        if let Some(stop) = stop.take() {
            let _ = stop.send((1013, "slow".into()));
        }
        (1013, "slow".to_owned())
    };
    let (code, reason) = loop {
        // A silent owner is pinged, then given up (1006) if it stays
        // silent: a dead owner never holds the channel.
        // The close wait is over: an owner that keeps sending (a frame
        // always ready) must not keep the leg past it.
        if closing.is_some_and(|at| tokio::time::Instant::now() >= at) {
            break (1006, String::new());
        }
        let wait = match closing {
            Some(at) => at.saturating_duration_since(tokio::time::Instant::now()),
            None if pinged => timings.pong_wait,
            None => timings.ping_after,
        };
        let next = tokio::select! {
            biased;
            _ = &mut writer, if !writer_ended => {
                writer_ended = true;
                closing.get_or_insert_with(|| tokio::time::Instant::now() + timings.close_wait);
                continue;
            }
            next = tokio::time::timeout(wait, stream.next()) => next,
        };
        let next = match next {
            Ok(next) => next,
            Err(_) if closing.is_some() || pinged => break (1006, String::new()),
            Err(_) => {
                pinged = true;
                let _ = ping_tx.try_send(());
                continue;
            }
        };
        pinged = false;
        match next {
            Some(Ok(msg @ (WsMessage::Text(_) | WsMessage::Binary(_)))) => {
                if closing.is_some() {
                    continue;
                }
                let size = msg.len();
                match buffer.charge_first(size) {
                    Ok(()) => {}
                    // The channel's own buffer or share: its client is slow.
                    Err(
                        crate::socket_limits::Over::Socket | crate::socket_limits::Over::Channel,
                    ) => {
                        break slow(&mut stop);
                    }
                    // A ceiling shared with others (its client address's,
                    // the app's, the process's): the node is short of
                    // room, which says nothing of this client.
                    Err(over) => {
                        crate::metrics::socket_queue_refused(over);
                        if let Some(stop) = stop.take() {
                            let _ = stop.send((1013, "busy".into()));
                        }
                        break (1013, "busy".to_owned());
                    }
                }
                let item = Item {
                    msg,
                    charge: WritingBytes(Arc::clone(&buffer), size),
                };
                // A full buffer drops the item, and its charge with it.
                if server.data.try_send(item).is_err() {
                    break slow(&mut stop);
                }
            }
            Some(Ok(WsMessage::Close(frame))) => {
                break match frame {
                    Some(f) => (u16::from(f.code), f.reason.to_string()),
                    None => (1005, String::new()),
                };
            }
            // Pings are answered by the WebSocket layer as they are read.
            Some(Ok(_)) => {}
            Some(Err(_)) | None => break (1006, String::new()),
        }
    };
    server.closed(code, reason);
    drop(stop);
    if !writer_ended
        && tokio::time::timeout(timings.close_wait, &mut writer)
            .await
            .is_err()
    {
        writer.abort();
    }
    // `server` drops here: the leg's cleanup is done.
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An owner that never answers the leg's close, and keeps sending, is
    /// given up once the close wait is over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owner_that_ignores_the_close_is_given_up_in_time() {
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let process = crate::SocketBudget::new(10, 10);
        let app = crate::SocketBudget::new(10, 10);
        let permit = crate::socket_limits::SessionPermit {
            _process: process.reserve().unwrap(),
            _app: app.reserve().unwrap(),
        };
        let buffer = Arc::new(QueuedBytes::new(
            1 << 30,
            Arc::new(crate::socket_limits::ByteBudget::new(1 << 30)),
            crate::SocketBudget::new(10, 10),
        ));
        let wake = Arc::new(Notify::new());
        let mut end = relayed_leg(
            Relayed {
                io: Box::new(ours),
                permit,
            },
            buffer,
            1 << 20,
            17,
            wake,
            Timings {
                close_wait: std::time::Duration::from_millis(200),
                ping_after: std::time::Duration::from_secs(25),
                pong_wait: std::time::Duration::from_secs(30),
            },
        );
        // The channel takes everything, as fast as it comes.
        let mut data = std::mem::replace(&mut end.data, mpsc::channel(1).1);
        let taking = tokio::spawn(async move { while data.recv().await.is_some() {} });
        // The owner floods and never closes.
        let owner = tokio::spawn(async move {
            let mut ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
                theirs,
                tokio_tungstenite::tungstenite::protocol::Role::Server,
                None,
            )
            .await;
            loop {
                // Never reads, so never answers the close (the WebSocket
                // layer answers a close as it reads it).
                if ws.send(WsMessage::text("spam")).await.is_err() {
                    break;
                }
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if let Err(e) = end.close_leg.take().unwrap().send((4000, "bye".into())) {
            panic!(
                "the leg ended before its close ({e:?}): {:?}",
                end.close.try_recv()
            );
        }
        let started = std::time::Instant::now();
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut end.done)
            .await
            .expect("the leg ended")
            .ok();
        taking.abort();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        owner.abort();
    }

    /// A leg that says its close and ends between the two looks is closed
    /// with the code it said, not 1006 (a revoked grant's 4403, seen once
    /// on a loaded runner).
    #[tokio::test]
    async fn a_close_said_just_before_the_leg_ended_keeps_its_code() {
        let (say, mut close) = oneshot::channel();
        let mut say = Some(say);
        // Polled only after `close` was found empty.
        let done = std::future::poll_fn(|_| {
            let said = say.take().unwrap().send((4403, "revoked".to_owned()));
            assert_eq!(said, Ok(()));
            std::task::Poll::Ready(())
        });
        assert_eq!(
            closed(&mut close, done).await,
            ((4403, "revoked".to_owned()), true)
        );
    }

    /// A leg that ends without a word is a connection lost.
    #[tokio::test]
    async fn a_leg_that_ends_without_a_close_is_1006() {
        let (say, mut close) = oneshot::channel();
        drop(say);
        let pending = std::future::pending::<()>();
        let lost = (1006, String::new());
        assert_eq!(closed(&mut close, pending).await, (lost.clone(), false));
        let (_say, mut close) = oneshot::channel();
        assert_eq!(
            closed(&mut close, std::future::ready(())).await,
            (lost, true)
        );
    }

    /// The same toward the actor: a client's close said just before its
    /// messages ended is the code the actor is told.
    #[tokio::test]
    async fn a_clients_close_just_before_its_messages_end_keeps_its_code() {
        let (say, mut close) = oneshot::channel();
        let mut say = Some(say);
        let next = std::future::poll_fn(|_| {
            let said = say.take().unwrap().send((4000, "bye".to_owned()));
            assert_eq!(said, Ok(()));
            std::task::Poll::Ready(None::<()>)
        });
        assert_eq!(
            from_client(&mut close, next).await,
            Err(Some((4000, "bye".to_owned())))
        );
        // Gone without a word, and a message.
        let (say, mut close) = oneshot::channel();
        let gone = std::future::ready(None::<()>);
        assert_eq!(from_client(&mut close, gone).await, Err(None));
        let one = std::future::ready(Some(1));
        assert_eq!(from_client(&mut close, one).await, Ok(1));
        drop(say);
    }

    #[test]
    fn consumed_counts_add_up_and_wake() {
        let wake = Arc::new(Notify::new());
        let c = Consumed::new(Arc::clone(&wake));
        c.add(10);
        c.add(0);
        assert_eq!(c.take(), (10, 2));
        assert_eq!(c.take(), (0, 0));
    }
}
