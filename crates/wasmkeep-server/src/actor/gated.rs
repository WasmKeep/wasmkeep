//! The answers of a `gated` hold (ADR 0067, sections 1 and 2): what an
//! event answers its caller is carried from the event to the caller by a
//! task of its own, which lets each piece go once the hold's gate is open to
//! the piece's position. The event ends meanwhile, and the actor goes on.
//!
//! - **Pieces.** The head (status and headers), then each frame of the
//!   body, each with the position it had when it was taken from the guest.
//!   Once the event ended, that is where its writes stood at its end, however
//!   late this task takes the piece.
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
//! - **Room first** (the amendment of 2027-01-01). Nothing is taken from
//!   the guest without room for it ([`answer::AnswerRoom`]), and what is
//!   held counts until the caller's side takes it ([`handed`]).
//! - **A body that finds no room**, or fills its own (`BODY_BYTES`), is
//!   read no further, so the guest waits in its write and its event does
//!   not end. The mailbox captures nothing then: the task asks for the
//!   capture itself, while the body stands. What waits for the event's own
//!   end (an open transaction, its own delete) cannot go while the guest
//!   waits: the answer is refused at once, by an error that says so.
//! - **A caller that left** drops its answer: the task ends when the
//!   receiver is gone. The write stays. One that takes nothing of what may
//!   go for 30 s loses the rest.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll};

use http_body::Body as _;
use http_body_util::BodyExt as _;
use tokio::sync::oneshot;

use super::routing::Ended;
use super::state::Outcome;
use super::uploads::Left;
use crate::replica::{GatePosition as Position, Room};

pub(super) mod answer;
mod handed;
use answer::{AnswerRoom, Carrier, frame_bytes};
use handed::{Hand, Piece, breaks_off, hand};

/// How often the capture is asked for while a body stands, or the event
/// waits for room.
const ASK_CAPTURE: std::time::Duration = std::time::Duration::from_millis(20);

/// What a body waits for that only its event's end can bring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Behind {
    Transaction,
    Delete,
}

impl Behind {
    /// What the caller is told, and the log says, of a body that could not
    /// be held.
    fn says(self) -> &'static str {
        match self {
            Self::Transaction => {
                "the answer's body reached 1 MiB, or found no room, inside an open transaction: \
                 none of it can leave before the commit, and the commit cannot come while the body \
                 waits. Commit before you stream."
            }
            Self::Delete => {
                "the answer's body reached 1 MiB, or found no room, after the event asked for its \
                 actor's delete: none of it can leave before the delete is saved, which comes after \
                 the event. Answer before `delete-self`, or call `delete-self-durable`."
            }
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Transaction => "transaction",
            Self::Delete => "delete",
        }
    }
}

/// Why a body was given up while its event or its carrier went on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refused {
    /// It waits for its event's end, and has no room.
    Behind(Behind),
    /// Trailers larger than a frame, and no room for them: they are read
    /// whole or not at all.
    Trailers,
}

impl Refused {
    fn says(self) -> &'static str {
        match self {
            Self::Behind(behind) => behind.says(),
            Self::Trailers => "there was no room for the trailers of the answer's body",
        }
    }

    /// Counts it, and says it in the node's log.
    fn noted(self, left: Option<&Left>) {
        if let Self::Behind(behind) = self {
            crate::metrics::gated_body_cut(behind.reason());
        }
        let says = self.says();
        match left {
            Some(left) => {
                crate::traces::warn!(actor = %crate::logging::actor(left.address()), "an answer's body is cut: {says}");
            }
            None => tracing::warn!("an answer's body is cut: {says}"),
        }
    }
}

/// The two ends an event of a gated hold answers through, in place of its
/// caller's sender: what it sends on `answer` is held by [`carry`], and
/// `ended` tells how the event ended if it answered nothing.
pub(super) struct Carried<B> {
    pub(super) answer: oneshot::Sender<Outcome<B>>,
    pub(super) ended: oneshot::Sender<Option<Ended>>,
}

/// Starts the task that carries one event's answer to `to`, through the
/// gate and in the room of `room`, which counts what the event answers
/// before it is sent here. `left`: what it asks for a capture with while a
/// body stands ([`Left`]).
pub(super) fn carry<B: Send + 'static>(
    room: AnswerRoom,
    left: Option<Left>,
    to: oneshot::Sender<Outcome<B>>,
) -> Carried<B> {
    let (answer, answered) = oneshot::channel();
    let (ended, how) = oneshot::channel();
    // Made here: a task that never runs gives the room back as well.
    let room = Carrier(room);
    tokio::spawn(carried(room, left, to, answered, how));
    Carried { answer, ended }
}

async fn carried<B>(
    room: Carrier,
    left: Option<Left>,
    mut to: oneshot::Sender<Outcome<B>>,
    answered: oneshot::Receiver<Outcome<B>>,
    how: oneshot::Receiver<Option<Ended>>,
) {
    let room = &room.0;
    let gate = room.gate().clone();
    let answered = tokio::select! {
        answered = answered => answered,
        // The caller left before the event answered.
        () = to.closed() => return,
    };
    let response = match answered {
        Ok(Outcome::Served(response)) => response,
        // An error the guest set, or the host's for an event that began:
        // held as a head is.
        Ok(Outcome::Failed(mut text)) => {
            answer::cut_words(&mut text);
            let words = text.len();
            return tells(room, Outcome::Failed(text), words, to).await;
        }
        // The host's own words, from before guest code ran.
        Ok(other) => {
            let _ = to.send(other);
            return;
        }
        // The event ended and answered nothing: the host answers for it,
        // once the event's own writes are in the bucket.
        Err(_) => {
            let Ok(Some(mut ended)) = how.await else {
                // Not told how: the sender is dropped, as without a gate.
                return;
            };
            ended.cut_words();
            let words = ended.words().len();
            return tells(room, Outcome::Ended(ended), words, to).await;
        }
    };
    let position = room.position();
    let (head, body) = response.into_parts();
    // The body is read on while the head waits, as far as it has room: each
    // frame gets the position it had when the guest wrote it.
    let mut pieces = Pieces::new(body);
    let waited = Waited::start();
    let opened = loop {
        tokio::select! {
            biased;
            () = to.closed() => return,
            opened = gate.wait(position) => break opened,
            read = pieces.read(room, left.as_ref(), Some(position)) => {
                let Err(refused) = read else { continue };
                // The body goes: the guest's write fails, and its event
                // runs on. The host's error waits as one for an event
                // that ran does, for what the event has written by then,
                // and is logged with the event's failure.
                refused.noted(left.as_ref());
                pieces.drop_all(room);
                let position = room.position();
                let outcome = tokio::select! {
                    opened = gate.wait(position) => match opened {
                        Ok(()) => Outcome::Failed(refused.says().into()),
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
    let (hand, released) = hand(room.clone());
    let response = hyper::Response::from_parts(head, released.boxed_unsync());
    if to.send(Outcome::Served(response)).is_err() {
        return;
    }
    room.gave_head();
    pieces.release(room, left.as_ref(), hand).await;
}

/// Tells the caller `outcome`, whose text is `words` bytes long, once there
/// is room to hold it and the gate is open to where it was said.
async fn tells<B>(
    room: &AnswerRoom,
    outcome: Outcome<B>,
    words: usize,
    mut to: oneshot::Sender<Outcome<B>>,
) {
    let gate = room.gate();
    let position = room.position();
    let waited = Waited::start();
    let told = async {
        tokio::select! {
            biased;
            () = room.room_for_words(words) => {}
            // The hold ended: what the bucket has still goes, at once, and
            // the rest never will.
            _ = gate.stops() => {}
        }
        gate.wait(position).await
    };
    let outcome = tokio::select! {
        opened = told => match opened {
            Ok(()) => {
                waited.told();
                outcome
            }
            Err(why) => unknown(&why),
        },
        () = to.closed() => return,
    };
    let _ = to.send(outcome);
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

/// A body's frames in the gate: read from the guest, each with its
/// position, and let go in order.
struct Pieces {
    /// Until nothing more is read of it.
    body: Option<wasmtime_wasi_http::p2::body::HyperOutgoingBody>,
    waiting: VecDeque<(Piece, Position, u64)>,
    /// When the capture was last asked for.
    asked: Option<tokio::time::Instant>,
}

/// What a look at the guest's body found.
enum Look {
    /// It has no room for another frame, or is at its own limit.
    Stands,
    /// A frame, or the body's end: taken in.
    Read,
    Refused(Refused),
}

impl Pieces {
    fn new(body: wasmtime_wasi_http::p2::body::HyperOutgoingBody) -> Self {
        Self {
            body: Some(body),
            waiting: VecDeque::new(),
            asked: None,
        }
    }

    fn front(&self) -> Option<Position> {
        self.waiting.front().map(|(_, at, _)| *at)
    }

    /// Everything that waits goes, and the body with it: the guest's next
    /// write fails.
    fn drop_all(&mut self, room: &AnswerRoom) {
        self.body = None;
        for (_, _, bytes) in self.waiting.drain(..) {
            room.gave(bytes);
        }
    }

    /// What the body waits for that its event's end alone can bring, if the
    /// event still runs: `front` is where the piece stands that must go
    /// first.
    fn behind(room: &AnswerRoom, front: Option<Position>) -> Option<Behind> {
        let gate = room.gate();
        let front = front.unwrap_or_else(|| room.position());
        let behind = if gate.behind_transaction(front) {
            Behind::Transaction
        } else if gate.behind_delete(front) {
            Behind::Delete
        } else {
            return None;
        };
        (!room.event_ended()).then_some(behind)
    }

    /// Reads one frame, if there is room for it. A frame that waits for its
    /// event's end is looked at without: it stays if it fits what is free
    /// now, and is dropped at once if not (rule 9).
    fn look(
        &mut self,
        cx: &mut Context<'_>,
        room: &AnswerRoom,
        front: Option<Position>,
    ) -> Poll<Look> {
        let Some(body) = &mut self.body else {
            return Poll::Pending;
        };
        let stands = room.stands();
        let behind = stands.then(|| Self::behind(room, front)).flatten();
        if stands && behind.is_none() {
            return Poll::Ready(Look::Stands);
        }
        let Poll::Ready(frame) = Pin::new(body).poll_frame(cx) else {
            room.settle();
            return Poll::Pending;
        };
        let Some(frame) = frame else {
            self.body = None;
            room.settle();
            return Poll::Ready(Look::Read);
        };
        let bytes = frame.as_ref().map_or(0, frame_bytes);
        if !room.reads(bytes) {
            room.settle();
            return Poll::Ready(Look::Refused(
                behind.map_or(Refused::Trailers, Refused::Behind),
            ));
        }
        if frame.is_err() {
            // An error ends the body: nothing is read after it.
            self.body = None;
        }
        self.waiting.push_back((frame, room.position(), bytes));
        Poll::Ready(Look::Read)
    }

    /// Reads one frame into room it has, or the body's end. While there is
    /// none the guest waits in its write, and the capture is asked for that
    /// the mailbox cannot make. Without a body it never ends.
    async fn read(
        &mut self,
        room: &AnswerRoom,
        left: Option<&Left>,
        front: Option<Position>,
    ) -> Result<(), Refused> {
        let mut freed = None;
        loop {
            match poll_fn(|cx| self.look(cx, room, front)).await {
                Look::Read => return Ok(()),
                Look::Refused(refused) => return Err(refused),
                Look::Stands => {}
            }
            let Some(freed) = &mut freed else {
                // Looked at once more: nothing given back in between is
                // missed.
                freed = Some(Room::process().freed());
                continue;
            };
            let now = tokio::time::Instant::now();
            let next = self.asked.map_or(now, |at| at + ASK_CAPTURE);
            if next <= now {
                if let Some(left) = left {
                    left.capture();
                }
                self.asked = Some(now);
                continue;
            }
            tokio::select! {
                _ = freed.changed() => {}
                () = tokio::time::sleep_until(next) => {}
            }
        }
    }

    /// Lets every frame go once the gate is open to it, in order, reading
    /// on meanwhile. Ends once the caller took the last one that may go, or
    /// left: a body that does not end there breaks off.
    async fn release(mut self, room: &AnswerRoom, left: Option<&Left>, hand: Hand) {
        let gate = room.gate().clone();
        let reader = Room::process().limits().reader;
        // Since when the caller has something to take, and took nothing
        // (rule 10).
        let mut since: Option<tokio::time::Instant> = None;
        // The gate is open to the front, or will not be.
        let mut opened = None;
        loop {
            while let Some(position) = self.front() {
                use futures_util::FutureExt as _;
                let now = opened.take().or_else(|| gate.wait(position).now_or_never());
                let Some(now) = now else { break };
                match now {
                    Ok(()) => {
                        if let Some((frame, _, bytes)) = self.waiting.pop_front() {
                            hand.put(frame, bytes);
                        }
                    }
                    Err(why) => {
                        tracing::debug!(%why, "a body held for its write breaks off");
                        crate::metrics::gated_answer_unknown(why.reason);
                        self.drop_all(room);
                        hand.put(
                            breaks_off(
                                "the actor's writes behind this body are not known to be saved",
                            ),
                            0,
                        );
                    }
                }
            }
            if hand.left() {
                return;
            }
            if self.body.is_none() && self.waiting.is_empty() && hand.holds() == 0 {
                hand.ends();
                return;
            }
            if hand.taken() {
                since = None;
            } else {
                since.get_or_insert_with(tokio::time::Instant::now);
            }
            let front = self.front();
            tokio::select! {
                biased;
                // It took something, so its time starts again, whatever still
                // waits for it.
                () = hand.moved() => since = None,
                now = async {
                    match front {
                        Some(position) => gate.wait(position).await,
                        None => std::future::pending().await,
                    }
                } => opened = Some(now),
                () = async {
                    match since {
                        Some(since) => tokio::time::sleep_until(since + reader).await,
                        None => std::future::pending().await,
                    }
                } => {
                    let why = "the caller took nothing of what was ready for it in time";
                    crate::metrics::gated_body_cut("reader");
                    tracing::debug!("an answer's body breaks off: {why}");
                    hand.cut(why);
                    return;
                }
                read = self.read(room, left, front) => {
                    if let Err(refused) = read {
                        // The head went, so the body breaks off, with the
                        // cause for whoever reads the error.
                        refused.noted(left);
                        self.drop_all(room);
                        hand.put(breaks_off(refused.says()), 0);
                    }
                }
            }
        }
    }
}
