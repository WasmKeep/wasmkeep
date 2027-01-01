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
//! An actor whose class left `peer-held` goes the same way ([`Switching::left_its_mode`]): its
//! hold acknowledges on a witness for as long as it lives (ADR 0046), and that of a busy actor
//! may live for days. Its next hold runs the mode that was deployed. Its writes are brought to
//! the bucket before a socket is closed, and an attempt that could not do it is not repeated
//! at once: behind a slow bucket the actor would send its clients away again and again.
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

/// How long the events of an actor that left its mode wait for the bucket to hold its writes,
/// before its sockets are closed.
const FIRST_FLUSH: Duration = Duration::from_secs(5);
/// How long a job waits for a place in the actor's queue. It is the next to get one, so a
/// queue that is never empty lets it in once an event ends, however busy the actor is.
const QUEUE_PLACE: Duration = Duration::from_secs(60);
/// Between an attempt to leave a mode that ended without the release, and the next.
const PAUSE: Duration = Duration::from_secs(20);

#[cfg(test)]
mod tests;

/// Why an actor is let go.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Why {
    /// It was taken before the app's records carried a head.
    NoHead,
    /// Its hold acknowledges on a witness, and its class is not `peer-held` any more.
    OldMode,
}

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
    let started = held.filter(|address| switching.start(inner, cluster, address, Why::NoHead));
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

    /// Asked by an event of `address` that found its class deployed with another mode than
    /// `peer-held`, under a hold that keeps that one until it ends. Events go on meanwhile, in
    /// the old mode; each asks again, so an attempt that ends without the release is repeated
    /// after [`PAUSE`].
    pub(super) fn left_its_mode(
        &self,
        inner: &Arc<ServiceInner>,
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
    ) {
        if self.start(inner, cluster, address, Why::OldMode) {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), "the actor's class is not peer-held any more: letting go of the actor, so that it runs the new mode of writes");
        }
    }

    /// Lets go of `address` in a task of its own, unless one is under way.
    fn start(
        &self,
        inner: &Arc<ServiceInner>,
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
        why: Why,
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
            let Ok(place) = places.acquire_owned().await else {
                return;
            };
            let done = attempt(&inner, &cluster, &address, why, place).await;
            // The pause keeps nothing of the service.
            drop((inner, cluster));
            if !done && why == Why::OldMode {
                tokio::time::sleep(PAUSE).await;
            }
        });
        true
    }
}

/// [`let_go`], which gives its place among [`PARALLEL`] to another after [`PLACE`] and is
/// named in the log after [`NAMED_AFTER`].
async fn attempt(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    why: Why,
    place: tokio::sync::OwnedSemaphorePermit,
) -> bool {
    let going = let_go(inner, cluster, address, why);
    tokio::pin!(going);
    if let Ok(done) = tokio::time::timeout(PLACE, &mut going).await {
        return done;
    }
    drop(place);
    let left = NAMED_AFTER.saturating_sub(PLACE);
    if let Ok(done) = tokio::time::timeout(left, &mut going).await {
        return done;
    }
    tracing::warn!(
        app = %crate::logging::app(address),
        actor = %crate::logging::actor(address),
        events_waiting = inner.mailboxes.waiting(address),
        sockets = inner.sockets.of(address, None).len(),
        "{}: it is let go once the event that runs now, and those that came before, have ended and its sockets are closed",
        match why {
            Why::NoHead => "this actor holds up the switch to ownership records with a head",
            Why::OldMode => "this actor still runs the mode of writes that its class had before",
        }
    );
    going.await
}

/// Whether the class is deployed with another mode than `peer-held`.
fn is_of_another_mode(inner: &ServiceInner, address: &ActorAddress) -> bool {
    read(&inner.classes)
        .get(address.class())
        .is_some_and(|c| c.writes != crate::apps::Writes::PeerHeld)
}

/// Whether the actor can be let go now, looked at in its queue with its sockets open: it is
/// held, and the bucket has what it wrote, within [`FIRST_FLUSH`]. A failed upload counts as
/// done: the hold is given up by what comes next.
async fn is_ready(inner: &Arc<ServiceInner>, address: &ActorAddress) -> bool {
    let looked = inner.mailboxes.submit_if_resident_within(
        address,
        QUEUE_PLACE,
        |state: &mut ActorState| {
            Box::pin(async move {
                if !state.backlog_is_in_the_bucket().await {
                    return false;
                }
                let held = state.held.as_ref().is_some_and(Held::is_valid);
                if !held && state.held.is_some() {
                    let reason = state.invalid_hold_reason();
                    state.drop_hold(reason);
                }
                held
            })
        },
    );
    looked.await.unwrap_or(false)
}

/// One attempt: the actor's sockets first, if it has any, then the job in its queue. It ends
/// without the release, and says `false`, if a socket opened meanwhile, if its queue had no
/// place for so long, or if a flush took too long.
async fn let_go(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    why: Why,
) -> bool {
    let goes_on = || {
        let still = match why {
            Why::NoHead => cluster.is_without_head(address),
            // Not once it is deployed as `peer-held` again.
            Why::OldMode => is_of_another_mode(inner, address),
        };
        still && !inner.mailboxes.is_closed()
    };
    let Some(pin) = inner.mailboxes.pin(address) else {
        return false;
    };
    let keep: Keep = Arc::new(pin);
    let has_sockets = || inner.sockets.reserved_by(address) > 0;
    if (why == Why::OldMode || has_sockets()) && !is_ready(inner, address).await {
        return !goes_on();
    }
    // It may have changed back during that wait.
    if !goes_on() {
        return true;
    }
    // As before a move: until the job has run, a client that connects again at once gets `503`
    // with a wait.
    let mut _closing = None;
    if has_sockets() {
        _closing = Some(inner.rebalance.mark_closing(address));
        let closed = moving::close_sockets_and_wait(inner, address, &keep, CLOSES, goes_on).await;
        if closed.1 == moving::Closes::CalledOff {
            return true;
        }
    }
    if !goes_on() {
        return true;
    }
    // Never given up once it is queued: a job that runs late finds what there is to do.
    let (job_keep, job_inner) = (Arc::clone(&keep), Arc::downgrade(inner));
    let job = inner.mailboxes.submit_if_resident_within(
        address,
        QUEUE_PLACE,
        move |state: &mut ActorState| {
            Box::pin(async move {
                // The class as it is now: no event may have run since it changed back.
                let called_off = why == Why::OldMode
                    && job_inner
                        .upgrade()
                        .is_none_or(|inner| !is_of_another_mode(&inner, &state.address));
                let done = called_off || state.let_go(why).await;
                state.sockets.keep_closing(&state.address, &job_keep);
                done
            })
        },
    );
    job.await.unwrap_or_else(|_| {
        // The slots that are still closing keep the actor.
        inner.sockets.keep_closing(address, &keep);
        false
    })
}

impl ActorState {
    /// See [`is_ready`].
    async fn backlog_is_in_the_bucket(&mut self) -> bool {
        if !self.in_a_mode_it_left() {
            return true;
        }
        let Some(slot) = self.replica().cloned() else {
            return true;
        };
        let until = tokio::time::Instant::now() + FIRST_FLUSH;
        let drained = async { slot.lock().await.drain_backlog(Some(until)).await };
        !matches!(
            tokio::time::timeout_at(until, drained).await,
            Ok(Ok(false)) | Err(_)
        )
    }

    /// Whether the hold acknowledges on a witness though the class is not `peer-held` any more.
    pub(super) fn in_a_mode_it_left(&self) -> bool {
        self.peer_held() && self.class.writes != crate::apps::Writes::PeerHeld
    }

    /// Runs in the actor's queue, after every event before it: releases the actor if the
    /// reason for it still holds, as a move does. The events after it take it again. Gives
    /// whether there is nothing left to do.
    async fn let_go(&mut self, why: Why) -> bool {
        let Some(cluster) = self.cluster.clone() else {
            return true;
        };
        // Looked at when the job runs, not when it was queued. The close event of a socket
        // has to run here, with the hold.
        let still = match why {
            Why::NoHead => cluster.is_without_head(&self.address),
            Why::OldMode => self.in_a_mode_it_left(),
        };
        if !still {
            return true;
        }
        if self.sockets.reserved_by(&self.address) > 0 {
            return false;
        }
        if !self.held.as_ref().is_some_and(Held::is_valid) {
            self.drop_hold(self.invalid_hold_reason());
            return true;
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
                return true;
            }
            None => return false,
        }
        self.live = None;
        self.db = None;
        self.cancel_periodic_upload();
        if let Some(hold) = self.held.take() {
            let barrier = hold.barrier();
            // One that does not land is tried again in the background, and counts until then.
            let _ = hold.release(barrier).returned().await;
        }
        true
    }
}
