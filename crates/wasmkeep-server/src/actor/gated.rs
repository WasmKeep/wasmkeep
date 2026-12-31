//! The answers of a `gated` hold (ADR 0067, sections 1 and 2): what an
//! event answers its caller is carried from the event to the caller by a
//! task of its own, which lets each piece go once the hold's gate is open to
//! the piece's position. The event ends meanwhile, and the actor goes on.
//!
//! - **Pieces.** The head (status and headers), then each frame of the
//!   body, each with the position it had when it was taken from the guest.
//!   They leave in that order, and a body breaks off after the pieces that
//!   may still go (G9).
//! - **One outcome** (G3). The head is sent, or the host's `503` with
//!   `x-wasmkeep-outcome: unknown` in its place: never both, since the
//!   caller's sender is used once.
//! - **An error the host answers for an event that ran** (a trap, a cut, no
//!   answer) waits the same way, at the position of the event's end: its
//!   text can come from the guest.
//! - **What the host answers before guest code ran** (a refusal) says
//!   nothing of the actor's rows, and goes at once.
//! - **A body that fills its room** (`BODY_BYTES`) is read no further, so
//!   the guest waits in its write and its event does not end. The mailbox
//!   captures nothing then: the task asks for the capture itself, while
//!   the body stands. Behind an open transaction no capture helps, since
//!   the commit cannot come while the guest waits: the answer is refused
//!   at once, by an error that says so.
//! - **A caller that left** drops its answer: the task ends when the
//!   receiver is gone. The write stays.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::BodyExt as _;
use tokio::sync::{mpsc, oneshot};
use wasmtime_wasi_http::Error as BodyError;
use wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;

use super::routing::Ended;
use super::state::Outcome;
use super::uploads::Left;
use crate::replica::{Gate, GatePosition as Position, HeldBytes};

/// What a head counts for in the gate beside its header bytes.
const HEAD_BYTES: u64 = 256;

/// How often the task asks for the capture while a body stands full.
const ASK_CAPTURE: std::time::Duration = std::time::Duration::from_millis(20);

/// What the caller is told, and the log says, of a body that filled its
/// room behind an open transaction.
pub(super) const BEHIND_TRANSACTION: &str = "the answer's body reached 1 MiB inside an open \
     transaction: none of it can leave before the commit, and the commit cannot come while the \
     body waits. Commit before you stream.";

/// A body whose frames come from the task that holds them.
struct Released(mpsc::Receiver<Result<Frame<Bytes>, BodyError>>);

impl Body for Released {
    type Data = Bytes;
    type Error = BodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        self.0.poll_recv(cx)
    }
}

/// The two ends an event of a gated hold answers through, in place of its
/// caller's sender: what it sends on `answer` is held by [`carry`], and
/// `ended` tells how the event ended if it answered nothing.
pub(super) struct Carried<B> {
    pub(super) answer: oneshot::Sender<Outcome<B>>,
    pub(super) ended: oneshot::Sender<Option<Ended>>,
}

/// Starts the task that carries one event's answer through `gate` to `to`.
/// `left`: what it asks for a capture with while a body stands full
/// ([`Left`]).
pub(super) fn carry<B: Send + 'static>(
    gate: Gate,
    left: Option<Left>,
    to: oneshot::Sender<Outcome<B>>,
) -> Carried<B> {
    let (answer, answered) = oneshot::channel();
    let (ended, how) = oneshot::channel();
    tokio::spawn(carried(gate, left, to, answered, how));
    Carried { answer, ended }
}

async fn carried<B>(
    gate: Gate,
    left: Option<Left>,
    mut to: oneshot::Sender<Outcome<B>>,
    answered: oneshot::Receiver<Outcome<B>>,
    how: oneshot::Receiver<Option<Ended>>,
) {
    let answered = tokio::select! {
        answered = answered => answered,
        // The caller left before the event answered.
        () = to.closed() => return,
    };
    let response = match answered {
        Ok(Outcome::Served(response)) => response,
        // An error the guest set, or the host's for an event that began:
        // held as a head is.
        Ok(Outcome::Failed(text)) => {
            let position = gate.position();
            let _held = gate.hold(HEAD_BYTES);
            let waited = Waited::start();
            let outcome = tokio::select! {
                opened = gate.wait(position) => match opened {
                    Ok(()) => {
                        waited.told();
                        Outcome::Failed(text)
                    }
                    Err(why) => unknown(&why),
                },
                () = to.closed() => return,
            };
            let _ = to.send(outcome);
            return;
        }
        // The host's own words, from before guest code ran.
        Ok(other) => {
            let _ = to.send(other);
            return;
        }
        // The event ended and answered nothing: the host answers for it,
        // once the event's own writes are in the bucket.
        Err(_) => {
            let Ok(Some(ended)) = how.await else {
                // Not told how: the sender is dropped, as without a gate.
                return;
            };
            let position = gate.position();
            let _held = gate.hold(HEAD_BYTES);
            let waited = Waited::start();
            let outcome = tokio::select! {
                opened = gate.wait(position) => match opened {
                    Ok(()) => {
                        waited.told();
                        Outcome::Ended(ended)
                    }
                    Err(why) => unknown(&why),
                },
                () = to.closed() => return,
            };
            let _ = to.send(outcome);
            return;
        }
    };
    let position = gate.position();
    let (head, body) = response.into_parts();
    let head_bytes = head
        .headers
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len())
        .sum::<usize>();
    let mut held = gate.hold(HEAD_BYTES + u64::try_from(head_bytes).unwrap_or(u64::MAX));
    // The body is read on while the head waits, up to its room in the
    // gate: each frame gets the position it had when the guest wrote it.
    let mut pieces = Pieces::new(body);
    let waited = Waited::start();
    let opened = loop {
        let full = pieces.full();
        tokio::select! {
            biased;
            () = to.closed() => return,
            opened = gate.wait(position) => break opened,
            () = pieces.read(&gate, &mut held) => {}
            () = stands(full, &gate, left.as_ref(), position) => {
                // The body goes: the guest's write fails, and its event
                // runs on. The host's error waits as one for an event
                // that ran does, for what the event has written by then,
                // and is logged with the event's failure.
                held.sub(pieces.bytes);
                drop(pieces);
                let position = gate.position();
                let outcome = tokio::select! {
                    opened = gate.wait(position) => match opened {
                        Ok(()) => Outcome::Failed(BEHIND_TRANSACTION.into()),
                        Err(why) => unknown(&why),
                    },
                    () = to.closed() => return,
                };
                let _ = to.send(outcome);
                return;
            }
        }
    };
    if let Err(why) = opened {
        let _ = to.send(unknown(&why));
        return;
    }
    waited.told();
    let (frames, released) = mpsc::channel(1);
    let body = Released(released).boxed_unsync();
    if to
        .send(Outcome::Served(hyper::Response::from_parts(head, body)))
        .is_err()
    {
        return;
    }
    held.sub(HEAD_BYTES + u64::try_from(head_bytes).unwrap_or(u64::MAX));
    pieces
        .release(&gate, left.as_ref(), &mut held, frames)
        .await;
}

/// How long an answer's head waits at the gate, for
/// `wasmkeep_gated_answer_wait_seconds`: observed when it is told, not
/// when the caller left or it became "unknown".
struct Waited(std::time::Instant);

impl Waited {
    fn start() -> Self {
        Self(std::time::Instant::now())
    }

    fn told(self) {
        crate::metrics::gated_answer_waited(self.0.elapsed());
    }
}

/// The host's `503` for [`Outcome::Unknown`].
pub(super) fn unknown_answer() -> hyper::Response<wasmtime_wasi_http::p2::body::HyperOutgoingBody> {
    crate::cluster::outcome_unknown(
        "the actor's writes behind this answer are not known to be saved",
    )
}

/// The host's answer in place of one that may not be told (G7): guest code
/// ran, so never "not run".
fn unknown<B>(why: &crate::replica::Shut) -> Outcome<B> {
    tracing::debug!(%why, "an answer held for its write failed");
    crate::metrics::gated_answer_unknown(why.reason);
    Outcome::Unknown
}

/// While a body stands `full`, with the guest waiting in its write: asks
/// for the capture that the mailbox cannot make, again and again. Ends
/// when what stands at `front` (the piece that must go first) waits for a
/// boundary that an open transaction keeps away: nothing can move then,
/// and the body is refused. Otherwise never ends.
async fn stands(full: bool, gate: &Gate, left: Option<&Left>, front: Position) {
    if !full {
        return std::future::pending().await;
    }
    loop {
        if gate.behind_transaction(front) {
            return;
        }
        if let Some(left) = left {
            left.capture();
        }
        tokio::time::sleep(ASK_CAPTURE).await;
    }
}

/// A body's frames in the gate: read from the guest, each with its
/// position, and let go in order.
struct Pieces {
    body: wasmtime_wasi_http::p2::body::HyperOutgoingBody,
    waiting: VecDeque<(Result<Frame<Bytes>, BodyError>, Position, u64)>,
    bytes: u64,
    ended: bool,
}

impl Pieces {
    fn new(body: wasmtime_wasi_http::p2::body::HyperOutgoingBody) -> Self {
        Self {
            body,
            waiting: VecDeque::new(),
            bytes: 0,
            ended: false,
        }
    }

    /// Whether another frame may be read: the body goes on, and has room
    /// in the gate. Without room the guest waits in its write.
    fn may_read(&self) -> bool {
        !self.ended && self.bytes < crate::replica::BODY_BYTES
    }

    /// Whether the body stands full: it goes on and has no room left in
    /// the gate, so the guest waits in its write.
    fn full(&self) -> bool {
        !self.ended && self.bytes >= crate::replica::BODY_BYTES
    }

    /// Reads one frame, if one may be read; otherwise never ends.
    async fn read(&mut self, gate: &Gate, held: &mut HeldBytes) {
        if !self.may_read() {
            return std::future::pending().await;
        }
        match self.body.frame().await {
            None => self.ended = true,
            Some(frame) => {
                let bytes = match &frame {
                    Ok(frame) => frame.data_ref().map_or(0, Bytes::len),
                    Err(_) => 0,
                };
                let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
                // An error ends the body: nothing is read after it.
                self.ended = frame.is_err();
                held.add(bytes);
                self.bytes += bytes;
                self.waiting.push_back((frame, gate.position(), bytes));
            }
        }
    }

    /// Lets every frame go once the gate is open to it, in order, reading
    /// on meanwhile. Ends with the body, when the caller left, or after
    /// the last frame that may go: the caller then sees the body break off.
    async fn release(
        mut self,
        gate: &Gate,
        left: Option<&Left>,
        held: &mut HeldBytes,
        to: mpsc::Sender<Result<Frame<Bytes>, BodyError>>,
    ) {
        loop {
            let Some(position) = self.waiting.front().map(|(_, at, _)| *at) else {
                if self.ended {
                    return;
                }
                tokio::select! {
                    () = to.closed() => return,
                    () = self.read(gate, held) => {}
                }
                continue;
            };
            let full = self.full();
            tokio::select! {
                biased;
                () = to.closed() => return,
                opened = gate.wait(position) => {
                    let Some((frame, _, bytes)) = self.waiting.pop_front() else {
                        return;
                    };
                    held.sub(bytes);
                    self.bytes -= bytes;
                    let frame = match opened {
                        Ok(()) => frame,
                        Err(why) => {
                            tracing::debug!(%why, "a body held for its write breaks off");
                            crate::metrics::gated_answer_unknown(why.reason);
                            Err(BodyError::from(ErrorCode::InternalError(Some(
                                "the actor's writes behind this body are not known to be saved"
                                    .into(),
                            ))))
                        }
                    };
                    let last = frame.is_err();
                    if to.send(frame).await.is_err() || last {
                        return;
                    }
                }
                () = self.read(gate, held) => {}
                () = stands(full, gate, left, position) => {
                    // The head went, so the body breaks off, with the
                    // cause for whoever reads the error.
                    match left {
                        Some(left) => {
                            crate::traces::warn!(actor = %crate::logging::actor(left.address()), "an answer's body breaks off: {BEHIND_TRANSACTION}");
                        }
                        None => tracing::warn!("an answer's body breaks off: {BEHIND_TRANSACTION}"),
                    }
                    let _ = to
                        .send(Err(BodyError::from(ErrorCode::InternalError(Some(
                            BEHIND_TRANSACTION.into(),
                        )))))
                        .await;
                    return;
                }
            }
        }
    }
}
