use std::pin::pin;
use std::time::Duration;

use futures_util::future::{Either, select};

use super::{Changes, Signal, Timer};
use crate::holds::Validity;
use crate::lease::{Clock, Now, Until};

/// This node's lease validity, shared with every hold (see
/// [`LeaseView::is_valid`](super::LeaseView::is_valid)): [`Validity`] (until
/// when the lease is valid, and the epoch a lapse moves), in a [`Signal`] so
/// waiters learn of every change. One value: a read never sees a new
/// validity with an old epoch.
pub struct NodeValidity<C, T> {
    value: Signal<Validity>,
    clock: C,
    timer: T,
    #[cfg(madsim)]
    fault: ValidityFault,
}

/// What a simulation breaks in a [`NodeValidity`] (simulation builds only).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ValidityFault {
    /// The real code.
    #[default]
    None,
    /// A hold may act again once the lease is valid, whatever epoch it was acquired in.
    EpochIgnored,
    /// A request is sent under a lease that was looked at only before it was made.
    LooksOnce,
}

impl<C, T> std::fmt::Debug for NodeValidity<C, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("NodeValidity").field(&self.value).finish()
    }
}

impl<C: Clock + Default, T: Timer + Default> NodeValidity<C, T> {
    pub fn new() -> Self {
        Self::with(C::default(), T::default())
    }
}

impl<C: Clock + Default, T: Timer + Default> Default for NodeValidity<C, T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Clock, T: Timer> NodeValidity<C, T> {
    /// A lease that is not valid yet, by these of the node.
    pub fn with(clock: C, timer: T) -> Self {
        Self {
            value: Signal::new(Validity::default()),
            clock,
            timer,
            #[cfg(madsim)]
            fault: ValidityFault::None,
        }
    }

    /// A simulation's broken variant (simulation builds only).
    #[cfg(madsim)]
    #[must_use]
    pub fn with_fault(mut self, fault: ValidityFault) -> Self {
        self.fault = fault;
        self
    }

    /// Now, by both of this node's clocks.
    pub fn now(&self) -> Now {
        self.clock.now()
    }

    /// The node's timer.
    pub fn timer(&self) -> &T {
        &self.timer
    }

    /// The validity as of now.
    pub fn get(&self) -> Validity {
        self.value.get()
    }

    /// For how long the lease is valid yet (ms), by the clock that ends it first.
    pub fn left_ms(&self) -> u64 {
        self.get().left_ms(self.now())
    }

    /// Until when the lease is valid (ms, this node's wall clock).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn until(&self) -> Option<u64> {
        self.get().until.map(|until| until.wall_ms)
    }

    /// The current epoch: a hold acquired now records it.
    pub fn epoch(&self) -> u64 {
        self.get().epoch
    }

    /// Whether the lease is valid now.
    pub fn valid(&self) -> bool {
        self.get().valid(self.now())
    }

    /// Whether a hold acquired in `epoch` may act now.
    pub fn valid_in(&self, epoch: u64) -> bool {
        #[cfg(madsim)]
        if self.fault == ValidityFault::EpochIgnored {
            return self.valid();
        }
        self.get().valid_in(epoch, self.now())
    }

    /// Records a lease write's outcome ([`Validity::publish`]); `true` if
    /// the lease had run out since, and every hold must end.
    pub fn publish(&self, until: Option<Until>) -> bool {
        let now = self.now();
        let mut lapsed = false;
        self.value.modify(|v| lapsed = v.publish(until, now));
        lapsed
    }

    /// Makes the lease invalid at once, for every hold so far.
    pub fn invalidate(&self) {
        self.value.modify(Validity::invalidate);
    }

    /// `request`, given up (`None`) as soon as the lease of `epoch`, the one
    /// it was decided under, is not valid any more. For a DELETE that goes on
    /// behind its actor: the bucket's client sends one again after an error,
    /// for minutes, and a restore of the whole app, which waits only for what
    /// a node sent under its lease, may write the same key again.
    pub async fn while_valid<R>(&self, epoch: u64, request: impl Future<Output = R>) -> Option<R> {
        #[cfg(madsim)]
        self.timer.stalls(super::Stall::BeforeLook).await;
        let mut changes = self.subscribe();
        let mut request = std::pin::pin!(request);
        loop {
            // Marked seen before the check, as in every wait for the validity.
            let left = changes.look().left_ms(self.now());
            if !self.valid_in(epoch) {
                return None;
            }
            #[cfg(madsim)]
            {
                if self.fault == ValidityFault::LooksOnce {
                    return Some(request.await);
                }
                self.timer.stalls(super::Stall::BeforeSend).await;
            }
            // Asked again each time the request goes on: a process that was
            // frozen may find its answer, and the lease long gone, at once.
            let going = std::future::poll_fn(|cx| {
                if self.valid_in(epoch) {
                    request.as_mut().poll(cx).map(Some)
                } else {
                    std::task::Poll::Ready(None)
                }
            });
            let over = pin!(self.timer.sleep(Duration::from_millis(left)));
            let changed = pin!(changes.changed());
            // The request first: it asks for the validity itself.
            match select(going, select(over, changed)).await {
                Either::Left((done, _)) => return done,
                Either::Right((Either::Right((Err(_), _)), _)) => return None,
                Either::Right(_) => {}
            }
        }
    }

    /// Wakes on every change.
    pub fn subscribe(&self) -> Changes<Validity> {
        self.value.subscribe()
    }

    /// Sets the validity directly (tests).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_until(&self, until_ms: Option<u64>) {
        let now = self.now();
        let until = until_ms.map(|wall_ms| Until {
            wall_ms,
            steady_ms: (now.steady_ms.saturating_add(wall_ms)).saturating_sub(now.wall_ms),
        });
        self.value.modify(|v| v.until = until);
    }

    /// Moves the epoch alone (tests).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn bump_epoch(&self) {
        self.value.modify(|v| v.epoch = v.epoch.wrapping_add(1));
    }
}
