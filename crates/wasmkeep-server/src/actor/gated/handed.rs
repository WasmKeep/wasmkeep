//! The body that a caller reads of a held answer: the frames that may go,
//! counted until the caller takes them (ADR 0067, amendment of 2027-01-01,
//! rules 5 and 10).

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http_body::{Body, Frame};
use tokio::sync::Notify;
use wasmtime_wasi_http::Error as BodyError;
use wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;

use super::answer::AnswerRoom;

pub(super) type Piece = Result<Frame<Bytes>, BodyError>;

/// An error that breaks a body off, with why.
pub(super) fn breaks_off(why: &str) -> Piece {
    Err(BodyError::from(ErrorCode::InternalError(Some(why.into()))))
}

#[derive(Default)]
struct State {
    /// Frames that may go, with what each counts for.
    ready: VecDeque<(Piece, u64)>,
    reader: Option<Waker>,
    /// Nothing follows what is ready.
    ended: bool,
    /// The caller dropped the body.
    left: bool,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    /// The caller took a frame, or left.
    moved: Notify,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, how: impl FnOnce(&mut State)) {
        let reader = {
            let mut state = self.state();
            how(&mut state);
            state.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

/// The carrier's end of a body.
pub(super) struct Hand(Arc<Shared>);

/// The caller's end of it.
pub(super) struct Released {
    shared: Arc<Shared>,
    room: AnswerRoom,
}

pub(super) fn hand(room: AnswerRoom) -> (Hand, Released) {
    let shared = Arc::<Shared>::default();
    (Hand(Arc::clone(&shared)), Released { shared, room })
}

impl Hand {
    /// Hands `piece` over, which counts for `bytes` until it is taken.
    pub(super) fn put(&self, piece: Piece, bytes: u64) {
        self.0.change(|s| s.ready.push_back((piece, bytes)));
    }

    /// Whether the caller took all that was handed over.
    pub(super) fn taken(&self) -> bool {
        self.0.state().ready.is_empty()
    }

    /// What the frames count for that the caller did not take yet.
    pub(super) fn holds(&self) -> u64 {
        self.0.state().ready.iter().map(|(_, bytes)| bytes).sum()
    }

    /// Whether the caller dropped the body.
    pub(super) fn left(&self) -> bool {
        self.0.state().left
    }

    /// Ends after the caller took a frame, or left.
    pub(super) async fn moved(&self) {
        self.0.moved.notified().await;
    }

    /// Nothing follows: the body ends after what is ready.
    pub(super) fn ends(self) {
        self.0.change(|s| s.ended = true);
    }

    /// The caller takes nothing: what is ready is dropped, and the body
    /// breaks off.
    pub(super) fn cut(self, why: &str) {
        self.0.change(|s| {
            s.ready.clear();
            s.ready.push_back((breaks_off(why), 0));
            s.ended = true;
        });
    }
}

impl Drop for Hand {
    /// A carrier that did not get to the end (its runtime stops) leaves no
    /// body that looks whole.
    fn drop(&mut self) {
        self.0.change(|s| {
            if !s.ended {
                s.ready.clear();
                s.ready
                    .push_back((breaks_off("the answer was not carried to its end"), 0));
                s.ended = true;
            }
        });
    }
}

impl Body for Released {
    type Data = Bytes;
    type Error = BodyError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Piece>> {
        let taken = {
            let mut state = self.shared.state();
            match state.ready.pop_front() {
                Some(taken) => taken,
                None if state.ended => return Poll::Ready(None),
                None => {
                    state.reader = Some(cx.waker().clone());
                    return Poll::Pending;
                }
            }
        };
        let (piece, bytes) = taken;
        self.room.gave(bytes);
        self.shared.moved.notify_one();
        Poll::Ready(Some(piece))
    }
}

impl Drop for Released {
    fn drop(&mut self) {
        let ready = {
            let mut state = self.shared.state();
            state.left = true;
            std::mem::take(&mut state.ready)
        };
        drop(ready);
        self.shared.moved.notify_one();
    }
}
