use std::ops::Add;
use std::pin::{Pin, pin};
use std::time::Duration;

use futures_util::future::{Either, select};

/// The timer of the runtime that the code runs on: what an upload and its pauses are bounded
/// by. Not [`Clock::steady_ms`](crate::lease::Clock::steady_ms), which a lease is held against:
/// that one goes on while the machine sleeps, and a runtime's need not.
///
/// A deadline is a moment and never what is left: a process that was paused in between would
/// have that much again from when it goes on.
pub trait Timer {
    type Moment: Copy + Ord + Add<Duration, Output = Self::Moment>;
    /// What the sleeps give.
    type Sleep: Future<Output = ()>;

    fn now(&self) -> Self::Moment;

    /// What is left until `then`, nothing once it is over.
    fn left(&self, then: Self::Moment) -> Duration;

    /// Done at `then`.
    fn sleep_until(&self, then: Self::Moment) -> Self::Sleep;

    /// Done once `duration` is over from this call on, whatever its length.
    fn sleep(&self, duration: Duration) -> Self::Sleep;

    /// Where a process may be paused for any time and it matters (simulation builds only):
    /// a simulation makes some of them last.
    #[cfg(madsim)]
    fn stalls(&self, _at: Stall) -> impl Future<Output = ()> {
        std::future::ready(())
    }
}

/// The answer to `request`, if it comes before `until`. Pinned by the caller: moved in
/// here, an upload would have room for it twice.
pub(super) async fn within<T: Timer, R>(
    timer: &T,
    until: T::Moment,
    request: Pin<&mut impl Future<Output = R>>,
) -> Option<R> {
    let over = pin!(timer.sleep_until(until));
    match select(request, over).await {
        Either::Left((answer, _)) => Some(answer),
        Either::Right(_) => None,
    }
}

/// The places that a simulation may pause at ([`Timer::stalls`]).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stall {
    /// A request under a lease: before the look at how long it is valid.
    BeforeLook,
    /// After that look, and before the first or next part of the request is sent.
    BeforeSend,
    /// An upload: after the moment that its time goes from, before the look at the lease.
    Began,
    /// The bucket has it: before it is acknowledged.
    Answered,
    /// A restore: the history was listed, and nothing is made of it yet.
    Listed,
    /// A restore: before the hold is asked and told.
    BeforeVerify,
    /// A hold's anchor: its attempt is recorded, and not sent yet.
    BeforeAnchor,
    /// Its answer is there: before the hold is asked whether it still lives.
    Anchored,
    /// A release: before the node is asked whether it may still send one.
    BeforeRelease,
    /// Its answer is there, or was not in time.
    ReleaseAnswered,
}
