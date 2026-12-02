//! A channel's leg (ADR 0050, section 1): the host's side of a channel.
//!
//! A local leg is a socket of this node's registry, run by
//! `ServiceInner::run_leg` over a [`LegServer`] instead of a transport. A
//! relayed leg is the relayed hand-off that exists, whose connection to
//! the owner this node ends itself ([`run_relayed`]): it is that socket's
//! WebSocket client. Either way the channel sees a [`LegEnd`].

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::socket_limits::ShareCharge;

/// A connection a relayed leg ends: the owner's side of a relay.
pub(crate) trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> Io for T {}

/// A relayed leg's connection to the owner after its 101, and the session
/// the relay holds.
pub(crate) struct Relayed {
    pub(crate) io: Box<dyn Io>,
    pub(crate) permit: crate::socket_limits::SessionPermit,
}

/// What the client sends a leg.
#[derive(Debug)]
pub(crate) enum LegIn {
    Message(WsMessage),
    /// The client's close (an `unsub`, a cancel, a host close on the
    /// channel's behalf).
    Close(u16, String),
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
    pub(crate) data: mpsc::Sender<WsMessage>,
    /// The leg's close, with its code and reason (the actor's or the
    /// host's): sent at once, whatever the channel's credit.
    pub(crate) close: Option<oneshot::Sender<(u16, String)>>,
    /// The client's messages and close.
    pub(crate) from_client: mpsc::Receiver<LegIn>,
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
    pub(crate) data: mpsc::Receiver<WsMessage>,
    pub(crate) close: oneshot::Receiver<(u16, String)>,
    pub(crate) to_leg: mpsc::Sender<LegIn>,
    pub(crate) done: oneshot::Receiver<()>,
    pub(crate) consumed: Arc<Consumed>,
    /// Whether the leg is relayed (for the metric).
    pub(crate) relayed: bool,
    /// Bytes a relayed leg holds read and not yet taken by the channel,
    /// charged to its share: given back as the channel takes them.
    pub(crate) buffered: Option<Arc<RelayBuffer>>,
}

/// A relayed leg's buffer: what was read from the owner and not yet
/// written to the client.
#[derive(Debug)]
pub(crate) struct RelayBuffer {
    bytes: AtomicUsize,
    cap: usize,
    share: Arc<super::ChannelShare>,
}

impl RelayBuffer {
    /// Holds `n` bytes more; false when the buffer or the channel's part
    /// of the socket's allowance is full.
    fn hold(&self, n: usize) -> bool {
        let held = self
            .bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |b| {
                b.checked_add(n).filter(|t| *t <= self.cap || b == 0)
            })
            .is_ok();
        if held && !self.share.charge(n) {
            self.bytes.fetch_sub(n, Ordering::AcqRel);
            return false;
        }
        held
    }
    /// The channel took `n` bytes.
    pub(crate) fn taken(&self, n: usize) {
        self.bytes.fetch_sub(n, Ordering::AcqRel);
        self.share.release(n);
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
    (
        LegServer {
            data: data_tx,
            close: Some(close_tx),
            from_client: in_rx,
            consumed: Arc::clone(&consumed),
            _done: done_tx,
        },
        LegEnd {
            data: data_rx,
            close: close_rx,
            to_leg: in_tx,
            done: done_rx,
            consumed,
            relayed: false,
            buffered: None,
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
    share: Arc<super::ChannelShare>,
    limits: &super::ChannelLimits,
    from_client: usize,
    wake: Arc<Notify>,
    close_wait: std::time::Duration,
) -> LegEnd {
    let consumed = Consumed::new(wake);
    let (server, mut end) = pair(limits.relay_buffer_messages, from_client, consumed);
    let buffer = Arc::new(RelayBuffer {
        bytes: AtomicUsize::new(0),
        cap: limits.relay_buffer_bytes,
        share,
    });
    end.relayed = true;
    end.buffered = Some(Arc::clone(&buffer));
    tokio::spawn(run_relayed(relayed, server, buffer, close_wait));
    end
}

async fn run_relayed(
    relayed: Relayed,
    mut server: LegServer,
    buffer: Arc<RelayBuffer>,
    close_wait: std::time::Duration,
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
    let consumed = Arc::clone(&server.consumed);
    let (stop_tx, mut stop_rx) = oneshot::channel::<(u16, String)>();
    let writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                stop = &mut stop_rx => {
                    if let Ok((code, reason)) = stop {
                        let _ = sink.send(crate::websocket::close_frame(code, reason)).await;
                    }
                    break;
                }
                next = from_client.recv() => match next {
                    Some(LegIn::Message(msg)) => {
                        let size = msg.len();
                        if sink.send(msg).await.is_err() {
                            break;
                        }
                        consumed.add(size);
                    }
                    Some(LegIn::Close(code, reason)) => {
                        let _ = sink.send(crate::websocket::close_frame(code, reason)).await;
                        // The owner's close answers it; the reader sees it.
                        return Some(());
                    }
                    // The channel socket went: the relay is cut, and the
                    // owner delivers a client gone (1006).
                    None => break,
                },
            }
        }
        let _ = sink.close().await;
        None
    });
    let mut stop = Some(stop_tx);
    let mut client_closed = false;
    let (code, reason) = loop {
        let next = if client_closed {
            match tokio::time::timeout(close_wait, stream.next()).await {
                Ok(next) => next,
                Err(_) => break (1006, String::new()),
            }
        } else {
            stream.next().await
        };
        match next {
            Some(Ok(msg @ (WsMessage::Text(_) | WsMessage::Binary(_)))) => {
                if client_closed {
                    continue;
                }
                let size = msg.len();
                if !buffer.hold(size) {
                    if let Some(stop) = stop.take() {
                        let _ = stop.send((1013, "slow".into()));
                    }
                    break (1013, "slow".to_owned());
                }
                if server.data.try_send(msg).is_err() {
                    buffer.taken(size);
                    if let Some(stop) = stop.take() {
                        let _ = stop.send((1013, "slow".into()));
                    }
                    break (1013, "slow".to_owned());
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
        if !client_closed && writer.is_finished() {
            client_closed = true;
        }
    };
    server.closed(code, reason);
    drop(stop);
    let _ = writer.await;
    // `server` drops here: the leg's cleanup is done.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumed_counts_add_up_and_wake() {
        let wake = Arc::new(Notify::new());
        let c = Consumed::new(Arc::clone(&wake));
        c.add(10);
        c.add(0);
        assert_eq!(c.take(), (10, 2));
        assert_eq!(c.take(), (0, 0));
    }

    #[test]
    fn a_relay_buffer_holds_its_cap_and_one_message_when_empty() {
        let socket = super::super::Allowance::new(1_000, 4);
        let buffer = RelayBuffer {
            bytes: AtomicUsize::new(0),
            cap: 100,
            share: socket.channel(),
        };
        assert!(buffer.hold(150), "one message when empty");
        assert!(!buffer.hold(1));
        buffer.taken(150);
        assert!(buffer.hold(60));
        assert!(buffer.hold(40));
        assert!(!buffer.hold(1));
    }
}
