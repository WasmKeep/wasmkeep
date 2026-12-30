//! The switch of a running app to ownership records that carry a head ([ADR 0068], section
//! 7). The setting is published while the nodes serve; each of them reads it again once it is
//! told that something changed ([`Cluster::follow_format`]), and writes such records from then
//! on. What it took before says nothing of its history, so this module lets go of it: the
//! actor's sockets are closed as before a move, and it is released by a job in its own queue,
//! behind the events that waited. Those after it take the actor again, with the head. So it
//! needs no moment at which nobody asks for the actor, which a busy one may never have.
//!
//! An event that runs is waited for, however long it takes: released under it, the actor
//! could be taken elsewhere while its writes are on their way. It holds up no other actor.
//!
//! Until nothing of that is left the node does not say `history-by-record`, and no node of
//! the app goes by the records alone. Only for that is it waited: a node that had not read the
//! setting would refuse, once, an actor whose record has a head.
//!
//! [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md

use super::*;
use crate::websocket::Keep;

/// Actors let go at once, as a drain's.
const PARALLEL: usize = 16;
/// How long an actor keeps its place among them: one that takes longer waits for its own
/// events, and asks nothing of the bucket meanwhile.
const PLACE: Duration = Duration::from_secs(2);
/// As a drain's hand-over waits for the closes of an actor's sockets.
const CLOSES: Duration = Duration::from_secs(5);
/// An actor still held after this is named in the log.
const NAMED_AFTER: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests;

/// The actors that are being let go, each in a task of its own.
#[derive(Clone)]
pub(super) struct Switching {
    actors: Arc<std::sync::Mutex<std::collections::HashSet<ActorAddress>>>,
    places: Arc<tokio::sync::Semaphore>,
    /// Whether the parked records are being released.
    parked: Arc<std::sync::atomic::AtomicBool>,
}

impl Default for Switching {
    fn default() -> Self {
        Self {
            actors: Arc::default(),
            places: Arc::new(tokio::sync::Semaphore::new(PARALLEL)),
            parked: Arc::default(),
        }
    }
}

/// Runs when its task ends, however it ends.
struct Ended<F: FnMut()>(F);

impl<F: FnMut()> Drop for Ended<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// Lets go of what this node took before it read that the app's records carry a head. Asks
/// the bucket nothing, and does nothing where there is none. Once per heartbeat period: an
/// actor whose attempt ended without its release is tried again.
pub(super) fn pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, switching: &Switching) {
    if !cluster.has_switched() || !cluster.holds_without_head() {
        return;
    }
    switching.release_parked(cluster);
    let held = inner.mailboxes.addresses().into_iter();
    let held = held.filter(|address| cluster.holds_live_without_head(address));
    let started = held.filter(|address| switching.start(inner, cluster, address));
    let actors = started.count();
    if actors > 0 {
        tracing::info!(app = %crate::logging::named(cluster.serves()), actors, "the app's ownership records carry a head from now on: letting go of the actors that this node took before");
    }
}

impl Switching {
    /// Rooms that sleep with their sockets open keep them: a parked record alone is let go,
    /// and the next event takes the actor again.
    fn release_parked(&self, cluster: &Arc<Cluster>) {
        use std::sync::atomic::Ordering::{AcqRel, Release};
        let parked: Vec<ActorAddress> = cluster.parked_without_head();
        if parked.is_empty() || self.parked.swap(true, AcqRel) {
            return;
        }
        let under_way = Arc::clone(&self.parked);
        let ended = Ended(move || under_way.store(false, Release));
        let cluster = Arc::clone(cluster);
        tokio::spawn(async move {
            let _ended = ended;
            for address in parked {
                if cluster.is_without_head(&address) {
                    let _ = cluster.release_parked(&address, "switch").await;
                }
            }
        });
    }

    fn actors(&self) -> std::sync::MutexGuard<'_, std::collections::HashSet<ActorAddress>> {
        self.actors.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Lets go of `address` in a task of its own, unless one is under way.
    fn start(
        &self,
        inner: &Arc<ServiceInner>,
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
    ) -> bool {
        if !self.actors().insert(address.clone()) {
            return false;
        }
        let (this, listed) = (self.clone(), address.clone());
        let ended = Ended(move || {
            this.actors().remove(&listed);
        });
        let places = Arc::clone(&self.places);
        let (inner, cluster) = (Arc::clone(inner), Arc::clone(cluster));
        let address = address.clone();
        tokio::spawn(async move {
            let _ended = ended;
            let place = places.acquire_owned().await;
            let going = let_go(&inner, &cluster, &address);
            tokio::pin!(going);
            if tokio::time::timeout(PLACE, &mut going).await.is_ok() {
                return;
            }
            drop(place);
            let left = NAMED_AFTER.saturating_sub(PLACE);
            if tokio::time::timeout(left, &mut going).await.is_ok() {
                return;
            }
            tracing::warn!(
                app = %crate::logging::app(&address),
                actor = %crate::logging::actor(&address),
                events_waiting = inner.mailboxes.waiting(&address),
                sockets = inner.sockets.of(&address, None).len(),
                "this actor holds up the switch to ownership records with a head: it is let go once the event that runs now, and those that came before the switch, have ended and its sockets are closed"
            );
            going.await;
        });
        true
    }
}

/// One attempt: the actor's sockets first, if it has any, then the job in its queue. An
/// attempt ends without the release if a socket opened meanwhile, if the queue is full, or if
/// a flush took too long.
async fn let_go(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, address: &ActorAddress) {
    let goes_on = || cluster.is_without_head(address) && !inner.mailboxes.is_closed();
    // As before a move: until the job has run, a client that connects again at once gets `503`
    // with a wait.
    let mut _closing = None;
    let keep: Keep = if inner.sockets.reserved_by(address) > 0 {
        let Some((pin, look)) = moving::look_held(inner, address) else {
            return;
        };
        let moving::Pinned::Held(pin) = moving::Pinned::of(pin, look.await) else {
            return;
        };
        _closing = Some(inner.rebalance.mark_closing(address));
        let keep: Keep = pin;
        let closed = moving::close_sockets_and_wait(inner, address, &keep, CLOSES, goes_on).await;
        if closed.1 == moving::Closes::CalledOff {
            return;
        }
        keep
    } else {
        let Some(pin) = inner.mailboxes.pin(address) else {
            return;
        };
        Arc::new(pin)
    };
    if !goes_on() {
        return;
    }
    // Never given up: a job that runs late finds what there is to do.
    let claim = Arc::new(moving::Claim::default());
    let (job_keep, job_claim) = (Arc::clone(&keep), Arc::clone(&claim));
    moving::submit_claimed(
        &inner.mailboxes,
        &inner.sockets,
        address,
        keep,
        Duration::MAX,
        &claim,
        move |state: &mut ActorState| {
            Box::pin(async move {
                if job_claim.claim() {
                    state.let_go().await;
                }
                state.sockets.keep_closing(&state.address, &job_keep);
            })
        },
    )
    .await;
}

impl ActorState {
    /// Runs in the actor's queue, after every event before it: releases the actor if its
    /// record carries no head, as a move does. The events after it take it again.
    async fn let_go(&mut self) {
        let Some(cluster) = self.cluster.clone() else {
            return;
        };
        // Looked at when the job runs, not when it was queued. The close event of a socket
        // has to run here, with the hold.
        if !cluster.is_without_head(&self.address) || self.sockets.reserved_by(&self.address) > 0 {
            return;
        }
        if !self.held.as_ref().is_some_and(Held::is_valid) {
            self.drop_hold(self.invalid_hold_reason());
            return;
        }
        let until = tokio::time::Instant::now() + drain::HAND_OVER_FLUSH;
        match self.flush_to_barrier(Some(until)).await {
            Some(Barrier::Flushed) if self.batched_replica().is_none() => {}
            // A snapshot that is still uploading is given up below. One with a witness still
            // has something that the bucket has not.
            None if self.batched_replica().is_none() && !self.peer_held() => {}
            Some(Barrier::Flushed) => self.end_capture_at_barrier().await,
            Some(Barrier::GaveUp(reason)) => {
                self.drop_hold(reason);
                return;
            }
            None => return,
        }
        self.live = None;
        self.db = None;
        self.cancel_periodic_upload();
        if let Some(hold) = self.held.take() {
            let barrier = hold.barrier();
            // One that does not land is tried again in the background, and counts until then.
            let _ = hold.release(barrier).returned().await;
        }
    }
}
