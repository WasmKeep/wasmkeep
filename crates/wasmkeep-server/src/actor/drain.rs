//! Draining a node (ADR 0014): handing resident actors over, and the alarm
//! hand-off between nodes.
//!
//! A draining node claims nothing new (`ensure_owner`). This module empties
//! it of the actors it already holds, a few at a time: close the actor's
//! sockets (their close events run here, with their uploads), then a
//! hand-over job in the actor's own mailbox, after every event already
//! queued: it reads the committed alarm, drops the instance and database,
//! and releases the lease, waiting for the release to be written. The
//! actor is then dropped from memory; events queued behind the job find no
//! lease and go to the chosen peer, which claims. Its alarm, if any, is
//! handed to that peer, which arms it in its own timer. Rooms that
//! hibernated with sockets open (not resident, so not handed over) have
//! their parked records released (ADR 0024) and their sockets closed;
//! their close events are lost.

use std::collections::HashMap;

use super::*;
use crate::cluster::{LeaseReturn, parse_alarm_handoff};
use crate::websocket::Keep;
use wasmkeep_cluster::membership::DrainState;

/// Actors handed over at once.
const DRAIN_PARALLEL: usize = 16;
/// How long a hand-over waits, past the node's close wait, with none of an
/// actor's closed sockets finishing its close (their close events run on
/// this node), before going on (`moving::close_sockets_and_wait`).
const SOCKETS_CLOSE_WAIT: Duration = Duration::from_secs(5);
/// How long a hand-over keeps its place among [`DRAIN_PARALLEL`] while its
/// look at the actor waits behind queued events. Past it the look goes on
/// waiting without one, so that slow actors never hold up the others, and
/// the hand-over takes a place again once the look ran.
const LOOK_PLACE: Duration = Duration::from_secs(1);
/// The same for its job: past it, a job still waiting for its turn goes on
/// waiting, and runs, without a place. One that started by then keeps its
/// place to its end, so that a slow bucket does not raise the number of
/// flushes and releases at once. Long, as a job that runs without a place
/// is outside that bound; so sixteen slow actors can hold the others up for
/// about this long.
///
/// Neither wait has an end of its own (#923): an attempt given up starts
/// over at the back of the queue, so an actor with a longer backlog than
/// the wait was never handed over. No later event passes the look or the
/// job, so each one's turn comes, and both end at once when the hand-over is
/// no longer wanted ([`draining_on`], [`wanted`]). The job claims its attempt as it starts
/// (`moving::submit_claimed`), and from then on the hand-over waits for its
/// result, however long its flush and its release take, still marked
/// closing.
const JOB_PLACE: Duration = Duration::from_secs(120);
/// How long an actor's hand-over goes on before the log names the actor,
/// once per drain.
const NAMED_AFTER: Duration = Duration::from_secs(60);

/// What one hand-over did.
#[derive(Debug)]
pub(super) enum HandOver {
    /// Released; `alarm` is the committed alarm to hand to a peer.
    Done { alarm: Option<u64> },
    /// The release failed: the lease expires on its own. The alarm, if
    /// any, stays in this node's timer (another node cannot take the actor
    /// before then).
    Expiring { alarm: Option<u64> },
    /// Nothing to release: the actor held no lease (a routing stub, or a
    /// lapsed hold, dropped).
    NotHeld,
    /// A socket is still open or closing: its close event must run here,
    /// with the lease. Tried again on the next pass.
    Busy,
    /// The node is no longer draining, or has no peer to hand to, or the
    /// job started after its attempt was given up ([`wanted`]): the actor
    /// stays (a job that ran late does nothing).
    Kept,
}

/// A move of one actor under way (ADR 0017).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Move {
    /// The node it moves to.
    pub(super) target: String,
    /// When the move gives up if it has not ended (ms since the epoch).
    pub(super) until_ms: u64,
}

impl Move {
    /// Records this move of `address`, unless another one is under way.
    pub(super) fn begin(&self, moves: &Moves, address: &ActorAddress) -> bool {
        let mut moves = moves.lock().unwrap_or_else(|p| p.into_inner());
        if moves.get(address).is_some_and(|m| now_ms() < m.until_ms) {
            return false;
        }
        moves.insert(address.clone(), self.clone());
        true
    }

    /// Forgets this move of `address`, and no other.
    pub(super) fn end(&self, moves: &Moves, address: &ActorAddress) {
        let mut moves = moves.lock().unwrap_or_else(|p| p.into_inner());
        if moves.get(address) == Some(self) {
            moves.remove(address);
        }
    }
}

/// Moves under way on a node, by actor.
pub(super) type Moves = Arc<std::sync::Mutex<HashMap<ActorAddress, Move>>>;

/// How long a hand-over's flush may take (ADR 0034, section 6): 20 s from
/// the job's start.
pub(super) const HAND_OVER_FLUSH: Duration = Duration::from_secs(20);

impl ActorState {
    /// The target of a move under way, if one is and its deadline has not
    /// passed (a passed one is cleared).
    pub(super) fn moving_target(&mut self) -> Option<String> {
        let mut moves = self.moves.lock().unwrap_or_else(|p| p.into_inner());
        let target = moves
            .get(&self.address)
            .filter(|m| now_ms() < m.until_ms)
            .map(|m| m.target.clone());
        if target.is_none() {
            moves.remove(&self.address);
        }
        target
    }

    /// The hand-over job: [`Self::hand_over`], then, whichever way it
    /// ended, `keep` (the actor's resident pin) handed to its slots if one
    /// of them is closing or pending (`Sockets::keep_closing`). It claims
    /// its attempt first, as a move job does ([`moving::Claim`]): one whose
    /// attempt was given up before it started does nothing.
    pub(super) async fn hand_over_job(
        &mut self,
        keep: Keep,
        claim: Arc<moving::Claim>,
    ) -> HandOver {
        if !claim.claim() {
            self.sockets.keep_closing(&self.address, &keep);
            return HandOver::Kept;
        }
        #[cfg(feature = "test-hooks")]
        claim.gate().await;
        let out = self.hand_over(Arc::clone(&keep)).await;
        self.sockets.keep_closing(&self.address, &keep);
        out
    }

    /// Runs in the actor's mailbox, after every event queued before it.
    pub(super) async fn hand_over(&mut self, keep: Keep) -> HandOver {
        let Some(cluster) = self.cluster.clone() else {
            return HandOver::Kept;
        };
        // Checked when the job runs, not when it was queued.
        if !cluster.draining() || cluster.chosen_peer(&self.address).is_none() {
            return HandOver::Kept;
        }
        // A socket accepted since the drain closed the others, or one whose
        // client has not answered the close yet: its close event would run
        // after the release and find no lease.
        if self.sockets.reserved_by(&self.address) > 0 {
            // The slots keep the actor pinned while one closes.
            self.sockets.close_accepted_keeping(
                &self.address,
                1012,
                "actor moving; reconnect",
                &keep,
            );
            return HandOver::Busy;
        }
        if !self.held.as_ref().is_some_and(Held::is_valid) {
            // A lapsed or lost hold: dropped (released), nothing to hand.
            self.drop_hold(self.invalid_hold_reason());
            return HandOver::NotHeld;
        }
        // A batched hold flushes first, within 20 s from the job's start
        // (ADR 0034, section 6): past it the hold stays, and the next pass
        // tries again; on a failure it is given up.
        match self
            .flush_to_barrier(Some(tokio::time::Instant::now() + HAND_OVER_FLUSH))
            .await
        {
            Some(Barrier::Flushed) if self.batched_replica().is_none() => {}
            // A tenure with a witness past the deadline still has a backlog
            // (ADR 0046): busy, as a batched hold is.
            None if self.batched_replica().is_none() && !self.peer_held() => {}
            Some(Barrier::Flushed) => self.end_capture_at_barrier().await,
            Some(Barrier::GaveUp(reason)) => {
                self.drop_hold(reason);
                return HandOver::NotHeld;
            }
            None => return HandOver::Busy,
        }
        let alarm = self.committed_alarm().await;
        // Looked at again, last thing before the release, which cannot be
        // undone: the flush can have taken its 20 s, and a drain withdrawn
        // meanwhile, or a peer gone, would leave the actor to nobody.
        if !cluster.draining() || cluster.chosen_peer(&self.address).is_none() {
            return HandOver::Kept;
        }
        // Every event before this job finished with its upload (a batched
        // hold's flushed above): nothing is left to replicate. Close the
        // instance and the database before giving the lease up.
        self.live = None;
        self.db = None;
        // A strict hold whose snapshot is still uploading past the
        // deadline is handed over anyway: that upload sends no request it
        // has not started (#472).
        self.cancel_periodic_upload();
        let Some(hold) = self.held.take() else {
            return HandOver::NotHeld;
        };
        let barrier = hold.barrier();
        // Up to three lease attempts plus 1 s (`LeaseHold::release`): the
        // hand-over, which claimed this job, waits for all of it.
        match hold.release(barrier).returned().await {
            LeaseReturn::Released | LeaseReturn::Superseded => HandOver::Done { alarm },
            LeaseReturn::Pending => HandOver::Expiring { alarm },
        }
    }

    /// The actor's committed alarm, read from its open instance or
    /// database. `None` if it has none or it cannot be read: this node's
    /// timer still holds it then, and hands it off when it fires.
    async fn committed_alarm(&mut self) -> Option<u64> {
        if let Some(live) = self.live.as_mut() {
            return match with_db(&mut live.store, |db| db.alarm()).await {
                Ok(Ok(at)) => at,
                _ => None,
            };
        }
        let db = self.db.take()?;
        let (db, read) = tokio::task::spawn_blocking(move || {
            let mut db = db;
            let read = db.alarm();
            (db, read)
        })
        .await
        .ok()?;
        self.db = Some(db);
        read.ok().flatten()
    }
}

impl ActorService {
    /// A draining node handed `address`'s alarm to this node (a verified,
    /// single-use node call whose signature covers the marker): arm it
    /// here. The alarm path does the rest when it fires: acquire, restore,
    /// run it if still committed, clear stale index entries.
    pub(super) fn accept_alarm(
        &self,
        address: &ActorAddress,
        body: &[u8],
    ) -> Response<HyperOutgoingBody> {
        let Some((tenant, at)) = parse_alarm_handoff(body) else {
            return text_response(StatusCode::BAD_REQUEST, "malformed alarm hand-off\n");
        };
        if tenant != address.tenant() {
            return text_response(StatusCode::FORBIDDEN, "not this node's tenant\n");
        }
        if self.inner.cluster.as_ref().is_some_and(|c| c.draining()) {
            return text_response(StatusCode::CONFLICT, "this node is draining\n");
        }
        // `--no-alarms`: this node's timer fires nothing, so an alarm armed
        // here would wait for another node's sweep to find it. Refused, the
        // sender keeps it and offers it to another peer.
        if self.inner.no_alarms {
            let mut refused = text_response(StatusCode::CONFLICT, "this node fires no alarms\n");
            refused.headers_mut().insert(
                crate::cluster::NO_ALARMS,
                hyper::header::HeaderValue::from_static("1"),
            );
            return refused;
        }
        // An owner learned before the hand-over would make the alarm path
        // skip the actor as someone else's.
        self.inner.forget_owner(address);
        // Its record may still name the sender, its release pending: the
        // alarm path looks again rather than leave it to the sender.
        self.inner.note_handed(address, at);
        // An earlier time already registered here stays.
        self.inner.alarms.set_if_earlier(address.clone(), at);
        text_response(StatusCode::OK, crate::cluster::ALARM_ARMED)
    }
}

/// Once per heartbeat period. While this node is asked to drain, it hands
/// over its resident actors and the alarms its timer holds for actors it
/// does not hold (failed hand-offs, alarms other nodes handed it before it
/// drained), and publishes `draining`, `drained` or `stuck` on heartbeat
/// line 9; it is `drained` only with no actor, no alarm and no socket left
/// (it closes the sockets of rooms that hibernated with them open), so
/// stopping it then leaves nothing to the sweep. Otherwise it acts on move
/// requests (ADR 0017).
pub(super) async fn drain_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    let every = cluster.heartbeat_period();
    // Moves under way (ADR 0017), by request key.
    let moving: moving::Active = Arc::default();
    // Parked rooms whose move waits on their record (ADR 0024, section 3).
    let awaiting: moving::Awaiting = Arc::default();
    // Deletes under way (ADR 0028), by request key.
    let deleting: deletes::Active = Arc::default();
    let restoring = restores::Active::default();
    // What commands ask, being answered.
    let answering = asked::Active::default();
    let switching = switching::Switching::default();
    // Hand-overs under way, by actor.
    let handing = Handing::default();
    // The records that name this node as their witness, counted while it
    // is drained.
    let named = Named::default();
    // Whether this drain said that copies are left (`cluster::owner_tails`).
    let mut copies_said = false;
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return; // shutting down: the clean stop hands everything over
        }
        if let Some(w) = &inner.witness {
            w.set_draining(
                cluster.draining()
                    || inner
                        .shutting_down
                        .load(std::sync::atomic::Ordering::Acquire),
            );
            // Asked to drain: an append is refused, which ends the level
            // for its tenure, so nothing more is held here.
            w.set_node_draining(cluster.draining());
        }
        // Draining or not: a draining node deletes the actors it holds.
        deletes::deletes_pass(&inner, &cluster, &deleting);
        restores::restores_pass(&inner, &cluster, &restoring);
        asked::pass(&inner, &cluster, &answering);
        // Spread actors return home (ADR 0040, section 14): paused while
        // this node drains, which still counts its misplaced actors.
        rebalancing::tick(&inner, &cluster, &awaiting);
        // Not draining: act on move requests instead (a drain already moves
        // every actor).
        if !cluster.draining() {
            named.forget();
            copies_said = false;
            handing.forget();
            switching::pass(&inner, &cluster, &switching);
            moving::moves_pass(&inner, &cluster, &moving, &awaiting).await;
            continue;
        }
        let addresses = inner.mailboxes.addresses();
        let any_peer = cluster.has_eligible_peer();
        if any_peer {
            // Parked records first (ADR 0024; on every pass, since a park
            // may land just after the drain began): until released, their
            // rooms' events come here and find a node that claims nothing,
            // while the peer finds them held here. The hand-overs below
            // can take a while.
            cluster.release_all_parked("drain").await;
            // Each in a task of its own, DRAIN_PARALLEL at once: one actor
            // whose sockets take long to close holds up neither the others
            // nor this pass (its alarms, its state, the next passes).
            for address in addresses {
                handing.start(&inner, &cluster, address);
            }
            handing.name_long(&inner, &cluster);
            for (address, at) in inner.alarms.registered().await {
                if !inner.mailboxes.contains(&address) {
                    hand_off(&inner, &cluster, &address, at).await;
                }
            }
            // Rooms that hibernated with sockets open are not resident, so
            // no hand-over closes them: their records were released above;
            // close their sockets, and their clients reconnect to the peer.
            // Their close events find no hold on this draining node and
            // are lost.
            for address in inner.sockets.owners() {
                if !inner.mailboxes.contains(&address) {
                    let closed =
                        inner
                            .sockets
                            .close_owner(&address, 1012, "node draining; reconnect");
                    crate::metrics::owner_closes("drain", closed);
                }
            }
        }
        // After the pass: what is still here decides the state. `resident`
        // counts every registered mailbox, including one delivering an
        // alarm whose timer entry is already gone: a node is never
        // `drained` (and stopped) in the middle of an alarm. Counting only
        // actors that hold a lease would bring that race back (found by
        // the drain simulation).
        // Sockets too, closing ones included: a node that still holds a
        // socket is not drained.
        // Hand-overs under way too: one between its release and its alarm's
        // hand-off holds that alarm nowhere else.
        let left = inner.mailboxes.resident()
            + inner.alarms.registered().await.len()
            + inner.sockets.len()
            + handing.len();
        // Drained only once no release is pending either: no record is left
        // naming this node while it no longer serves the actor (ADR 0020,
        // section 4).
        let witness_empty = match &inner.witness {
            Some(w) => w.drain_pass().await,
            None => true,
        };
        // With nothing left here, tenures held elsewhere may still name
        // this node as their witness, with or without bytes on its store:
        // counted before the node says `drained`, and said with it.
        let counted = left > 0
            || !cluster.nothing_pending()
            || !witness_empty
            || inner.witness.is_none()
            || !inner.has_peer_held_class()
            || named.counted(&cluster);
        let state = match (left, any_peer) {
            // Nor once its lease was replaced: it dropped its holds without
            // releasing them.
            (0, _)
                if cluster.nothing_pending()
                    && witness_empty
                    && counted
                    && !cluster.identity_taken() =>
            {
                DrainState::Drained
            }
            (0, _) => DrainState::Draining,
            (_, true) => DrainState::Draining,
            (_, false) => DrainState::Stuck,
        };
        if state == DrainState::Drained && !copies_said {
            let left = cluster
                .owner_tails
                .warn_left(&inner.app_name, "this node is drained");
            copies_said = left > 0;
        }
        cluster.set_drain_state(state);
        drop(inner);
    }
}

impl ServiceInner {
    /// Whether a class of the app's current version acknowledges on a
    /// witness (`writes = "peer-held"`): only then can a record name one.
    fn has_peer_held_class(&self) -> bool {
        read(&self.classes)
            .values()
            .any(|c| c.writes == crate::apps::Writes::PeerHeld)
    }
}

/// How often a drained node counts the records that name it as their
/// witness: a listing and a read per record of the app.
const NAMED_EVERY: Duration = Duration::from_secs(60);
/// How long `drained` waits for the first count: a large app's can take
/// longer, and is logged when it ends.
const NAMED_WAIT: Duration = Duration::from_secs(30);

/// The ownership records that name this node as their witness (ADR 0046),
/// counted in the background while the node is drained with nothing else
/// left. A drained node holds no actor, but the takeover of an actor whose
/// record names it, after an unclean stop of that actor's owner, asks its
/// store to seal, and waits while the store does not answer: such a node
/// can be restarted, not removed. An app with no `peer-held` class counts
/// nothing (no record of it names a witness, and the count reads every
/// record of the app); one with such a class counts whether or not this
/// node's store was ever asked to hold anything. `drained`
/// keeps its meaning (no actor,
/// no socket, no alarm left: a rolling upgrade waits for nothing more);
/// what it does not mean is said in the log, with the count.
#[derive(Default)]
struct Named(Arc<std::sync::Mutex<NamedState>>);

#[derive(Default)]
struct NamedState {
    /// When the first count of this drain started.
    started: Option<tokio::time::Instant>,
    running: bool,
    /// When the last count ended.
    ended: Option<tokio::time::Instant>,
    /// What the last count found and said: records, unreadable objects.
    said: Option<(usize, usize)>,
}

impl Named {
    /// The node no longer drains: the next drain counts anew.
    fn forget(&self) {
        let mut s = self.0.lock().unwrap_or_else(|p| p.into_inner());
        *s = NamedState {
            running: s.running,
            ..NamedState::default()
        };
    }

    /// Starts a count if one is due, and says whether `drained` may be
    /// reported: a count of this drain ended, or the first has run for
    /// [`NAMED_WAIT`].
    fn counted(&self, cluster: &Arc<Cluster>) -> bool {
        let now = tokio::time::Instant::now();
        let mut s = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let due = s
            .ended
            .is_none_or(|at| now.duration_since(at) >= NAMED_EVERY);
        if due && !s.running {
            s.running = true;
            s.started.get_or_insert(now);
            let (state, cluster) = (Arc::clone(&self.0), Arc::clone(cluster));
            tokio::spawn(async move {
                let found = cluster.records_naming_this_witness().await;
                let mut s = state.lock().unwrap_or_else(|p| p.into_inner());
                s.running = false;
                if s.started.is_none() {
                    return; // the drain ended meanwhile
                }
                s.ended = Some(tokio::time::Instant::now());
                match found {
                    Ok(naming) => {
                        let now = (naming.records, naming.unreadable);
                        if s.said != Some(now) {
                            s.said = Some(now);
                            said(&naming);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "the records that name this node as their witness could not be counted: keep its data directory until they are (counted again in a minute)");
                    }
                }
            });
        }
        s.ended.is_some()
            || s.started
                .is_some_and(|at| now.duration_since(at) >= NAMED_WAIT)
    }
}

/// Says what a count found, when it differs from the last one said.
fn said(naming: &wasmkeep_cluster::takeover::Naming) {
    if naming.none() {
        tracing::info!(
            "no ownership record names this node as its witness: no takeover waits for its witness store"
        );
        return;
    }
    tracing::warn!(
        records = naming.records,
        unreadable = naming.unreadable,
        first = %crate::logging::text(&naming.first.join(" ")),
        "ownership records still name this draining node as their witness: after an unclean stop of such an actor's owner, its takeover waits for this node's witness store (503) until the node is back with its data directory, or the loss is accepted. Restarting the node with its data directory is safe. Before removing it for good, wait for this count to reach zero (a record stops naming it at its actor's next clean release; counted again every minute) or keep its data directory"
    );
}

/// The drain's hand-overs under way, each in its own task, at most
/// [`DRAIN_PARALLEL`] with a [`Place`] at once.
struct Handing {
    actors: Arc<std::sync::Mutex<std::collections::HashSet<ActorAddress>>>,
    permits: Arc<tokio::sync::Semaphore>,
    since: Since,
}

/// When this drain first tried to hand each actor still here over, and
/// whether the log named it.
type Since = Arc<std::sync::Mutex<HashMap<ActorAddress, (tokio::time::Instant, bool)>>>;

impl Default for Handing {
    fn default() -> Self {
        Self {
            actors: Arc::default(),
            permits: Arc::new(tokio::sync::Semaphore::new(DRAIN_PARALLEL)),
            since: Since::default(),
        }
    }
}

/// A hand-over's place among [`DRAIN_PARALLEL`]: what bounds the closes,
/// flushes and releases a drain runs at once.
struct Place {
    permits: Arc<tokio::sync::Semaphore>,
    held: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Place {
    /// Waits for a place, unless it has one.
    async fn take(&mut self) {
        if self.held.is_none() {
            self.held = Arc::clone(&self.permits).acquire_owned().await.ok();
        }
    }
}

/// Forgets an actor's hand-over when its task ends, however it ends.
struct Handed {
    actors: Arc<std::sync::Mutex<std::collections::HashSet<ActorAddress>>>,
    address: ActorAddress,
}

impl Drop for Handed {
    fn drop(&mut self) {
        self.actors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.address);
    }
}

impl Handing {
    /// Hands `address` over in a task of its own, unless its hand-over is
    /// under way. The task waits for a permit, then goes on only if the
    /// node still drains and the actor is still resident.
    fn start(&self, inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, address: ActorAddress) {
        if !self
            .actors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(address.clone())
        {
            return;
        }
        let handed = Handed {
            actors: Arc::clone(&self.actors),
            address,
        };
        let mut place = Place {
            permits: Arc::clone(&self.permits),
            held: None,
        };
        let (since, inner, cluster) = (
            Arc::clone(&self.since),
            Arc::downgrade(inner),
            Arc::clone(cluster),
        );
        tokio::spawn(async move {
            place.take().await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            if cluster.draining()
                && !inner.mailboxes.is_closed()
                && inner.mailboxes.contains(&handed.address)
            {
                since
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .entry(handed.address.clone())
                    .or_insert_with(|| (tokio::time::Instant::now(), false));
                hand_over_one(inner, cluster, handed.address.clone(), place).await;
            }
            drop(handed);
        });
    }

    /// The node no longer drains: the next drain counts anew.
    fn forget(&self) {
        self.since.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// The actors still here (`resident`) and still to be released (`held`)
    /// whose hand-over began [`NAMED_AFTER`] ago or more, each once a drain,
    /// with for how long.
    fn long(
        &self,
        resident: impl Fn(&ActorAddress) -> bool,
        held: impl Fn(&ActorAddress) -> bool,
    ) -> Vec<(ActorAddress, Duration)> {
        let mut since = self.since.lock().unwrap_or_else(|p| p.into_inner());
        since.retain(|address, _| resident(address));
        since
            .iter_mut()
            .filter(|(address, (at, named))| !named && at.elapsed() >= NAMED_AFTER && held(address))
            .map(|(address, (at, named))| {
                *named = true;
                (address.clone(), at.elapsed())
            })
            .collect()
    }

    /// Names in the log the actors that hold the drain ([`Self::long`]).
    fn name_long(&self, inner: &ServiceInner, cluster: &Cluster) {
        let long = self.long(|a| inner.mailboxes.contains(a), |a| cluster.holds_here(a));
        for (address, held) in long {
            tracing::warn!(
                app = %crate::logging::app(&address),
                actor = %crate::logging::actor(&address),
                draining_s = held.as_secs(),
                events_waiting = inner.mailboxes.waiting(&address),
                sockets = inner.sockets.of(&address, None).len(),
                "this actor holds the drain: it is handed over once the events queued before its hand-over ran and its sockets closed. Send it less to end the drain sooner; stopping the node cleanly now loses nothing acknowledged, but cuts the event running"
            );
            #[cfg(feature = "test-hooks")]
            inner.rebalance.hand_overs.note_named(&address);
        }
    }

    fn len(&self) -> usize {
        self.actors.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

/// Hands one resident actor over: sockets first, then the job in its
/// mailbox, then its alarm to the peer. An alarm whose hand-off failed
/// stays in this node's timer, for the next pass.
async fn hand_over_one(
    inner: Arc<ServiceInner>,
    cluster: Arc<Cluster>,
    address: ActorAddress,
    mut place: Place,
) {
    #[cfg(feature = "test-hooks")]
    let _under_way = inner.rebalance.hand_overs.under_way();
    // Resident until the job is queued (`moving::pin_held`). Not marked
    // closing yet: no socket is closed before the look ran, and it can wait
    // for minutes.
    let Some((pin, look)) = moving::look_held(&inner, &address) else {
        return;
    };
    let looked = {
        tokio::pin!(look);
        tokio::select! {
            biased;
            held = &mut look => Some(held),
            () = tokio::time::sleep(LOOK_PLACE) => {
                place.held = None;
                tokio::select! {
                    biased;
                    held = &mut look => Some(held),
                    () = until_not(|| draining_on(&inner, &cluster)) => None,
                }
            }
        }
    };
    let Some(looked) = looked else {
        return;
    };
    let pin = match moving::Pinned::of(pin, looked) {
        moving::Pinned::Held(pin) => pin,
        // Nothing to hand over: it goes, as the job's `NotHeld` would.
        moving::Pinned::NotHeld => {
            inner.mailboxes.hibernate(&address);
            return;
        }
        moving::Pinned::Gone => return,
    };
    tokio::select! {
        biased;
        () = place.take() => {}
        () = until_not(|| draining_on(&inner, &cluster)) => return,
    }
    // Marked closing until the hand-over job ends, as a move is: a client
    // reconnecting at once, relayed back here by a node that still names
    // this one, is refused with `503`, `Retry-After: 1`, instead of
    // reopening a socket the hand-over job would find (and the drain
    // waiting a pass for it, again and again). Once released, upgrades
    // here go to the chosen peer.
    let closing = inner.rebalance.mark_closing(&address);
    // Sockets close first, so their close events run here, each with its
    // upload, before the lease goes. The job checks again. Called off if
    // the node is no longer draining: the actor stays, as the job would
    // keep it. The actor's slots keep the pin while one closes.
    let keep: Keep = pin;
    let (_, ended) =
        moving::close_sockets_and_wait(&inner, &address, &keep, SOCKETS_CLOSE_WAIT, || {
            wanted(&inner, &cluster, &address)
        })
        .await;
    if ended == moving::Closes::CalledOff {
        return;
    }
    // Only to a mailbox that is still here: never creates one. Given up
    // before it started, the job, if it runs later, does nothing; started,
    // it is waited for, still marked closing: a socket accepted while it
    // flushes would be closed with 1012 on the next pass, its close event
    // lost (issue #848).
    #[cfg(feature = "test-hooks")]
    let (claim, job_place) = (
        inner.rebalance.hand_over_claim(),
        inner.rebalance.hand_overs.job_place(JOB_PLACE),
    );
    #[cfg(not(feature = "test-hooks"))]
    let (claim, job_place) = (Arc::new(moving::Claim::default()), JOB_PLACE);
    let (job_keep, job_claim) = (Arc::clone(&keep), Arc::clone(&claim));
    let ended = {
        let submitted = moving::submit_claimed(
            &inner.mailboxes,
            &inner.sockets,
            &address,
            keep,
            Duration::MAX,
            &claim,
            move |state: &mut ActorState| Box::pin(state.hand_over_job(job_keep, job_claim)),
        );
        let waited_for = async {
            tokio::time::sleep(job_place).await;
            if claim.is_open() {
                place.held = None;
            }
            std::future::pending::<()>().await;
        };
        tokio::pin!(submitted, waited_for);
        tokio::select! {
            biased;
            ended = &mut submitted => ended,
            // No longer wanted (the drain withdrawn, say): the actor stays,
            // and takes sockets again now. A job that claimed first is
            // waited for as ever.
            () = until_not(|| wanted(&inner, &cluster, &address)) => {
                if claim.abandon() { None } else { submitted.await }
            }
            () = waited_for => None,
        }
    };
    // The mailbox gone, the job refused, or the hand-over given up.
    let Some(outcome) = ended else {
        return;
    };
    drop(closing);
    match outcome {
        HandOver::Done { alarm } => {
            inner.mailboxes.hibernate(&address);
            cluster.snapshot_waits.forget(&address);
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "handed over (draining)");
            if let Some(at) = alarm {
                hand_off(&inner, &cluster, &address, at).await;
            }
        }
        HandOver::Expiring { alarm } => {
            inner.mailboxes.hibernate(&address);
            tracing::warn!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "the actor's release is pending; retried in the background");
            // Nobody can take the actor before the release lands: keep its
            // alarm here, where the timer hands it off when it fires.
            if let Some(at) = alarm {
                inner.alarms.set_if_earlier(address, at);
            }
        }
        HandOver::NotHeld => inner.mailboxes.hibernate(&address),
        HandOver::Busy | HandOver::Kept => {}
    }
}

/// Whether hand-overs go on: the node drains and is not stopping (its stop
/// releases what it holds), and the app was not deleted.
fn draining_on(inner: &ServiceInner, cluster: &Cluster) -> bool {
    cluster.draining()
        && !inner.mailboxes.is_closed()
        && !inner
            .tombstone_seen
            .load(std::sync::atomic::Ordering::Acquire)
}

/// Whether `address`, looked at already, is still to be handed over: its
/// hold may lapse or be lost since. Not asked of a waiting look, which finds
/// that itself and lets the actor go.
fn wanted(inner: &ServiceInner, cluster: &Cluster, address: &ActorAddress) -> bool {
    draining_on(inner, cluster) && cluster.holds_here(address)
}

/// Returns once `go_on` is false.
async fn until_not(go_on: impl Fn() -> bool) {
    while go_on() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Hands `address`'s alarm, due at `at`, to the chosen peer. On success
/// this node forgets it (only that registration: a newer one stays); on
/// failure it keeps it registered, so its timer still fires it.
async fn hand_off(
    inner: &ServiceInner,
    cluster: &Cluster,
    address: &ActorAddress,
    at: u64,
) -> bool {
    // An actor kept apart from a companion goes to a peer that does not
    // hold it, if there is one (ADR 0041, amendment of 2026-11-22).
    let mut avoid = ActorState::companion_owner(inner.companion(address), cluster).await;
    // And to one that fires alarms.
    avoid.extend(cluster.no_alarm_peers());
    let Some(peer) = cluster.chosen_peer_apart(address, &avoid) else {
        inner.alarms.set_if_earlier(address.clone(), at);
        return false;
    };
    let asked = cluster.peer_instance(&peer);
    match cluster.hand_off_alarm(&peer, address, at).await {
        Ok(()) => {
            inner.alarms.clear_if(address.clone(), at);
            true
        }
        Err(e) => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %peer, error = %e, "alarm hand-off failed; kept here");
            cluster.alarm_refused(&peer, asked, &e);
            inner.alarms.set_if_earlier(address.clone(), at);
            false
        }
    }
}

/// The hand-overs' test hooks: how long a job keeps its place, the claim of
/// each attempt that got to queue one, the attempts under way, and the
/// actors the log named.
#[cfg(feature = "test-hooks")]
#[derive(Default)]
pub(super) struct Hooks {
    job_place: std::sync::Mutex<Option<Duration>>,
    claims: std::sync::Mutex<Vec<Arc<moving::Claim>>>,
    under_way: Arc<std::sync::atomic::AtomicUsize>,
    named: std::sync::Mutex<Vec<String>>,
}

/// One attempt under way, counted until dropped.
#[cfg(feature = "test-hooks")]
struct UnderWay(Arc<std::sync::atomic::AtomicUsize>);

#[cfg(feature = "test-hooks")]
impl Drop for UnderWay {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(feature = "test-hooks")]
impl Hooks {
    /// The time a test set, or `real`.
    fn job_place(&self, real: Duration) -> Duration {
        let set = self.job_place.lock().unwrap_or_else(|p| p.into_inner());
        set.unwrap_or(real)
    }

    pub(super) fn note(&self, claim: &Arc<moving::Claim>) {
        let mut claims = self.claims.lock().unwrap_or_else(|p| p.into_inner());
        claims.push(Arc::clone(claim));
    }

    fn under_way(&self) -> UnderWay {
        self.under_way
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        UnderWay(Arc::clone(&self.under_way))
    }

    fn note_named(&self, address: &ActorAddress) {
        let mut named = self.named.lock().unwrap_or_else(|p| p.into_inner());
        named.push(address.name().to_owned());
    }
}

#[cfg(feature = "test-hooks")]
impl ActorService {
    /// Tests: a hand-over's job on this node keeps its place among the
    /// drain's for `place` while it waits.
    pub fn set_hand_over_place_for_tests(&self, place: Duration) {
        let hooks = &self.inner.rebalance.hand_overs;
        *hooks.job_place.lock().unwrap_or_else(|p| p.into_inner()) = Some(place);
    }

    /// Tests: this node's hand-over attempts that got to queue their job,
    /// in order, each `open` (its job not started), `claimed` (started) or
    /// `abandoned` (given up before its job started).
    pub fn hand_over_attempts_for_tests(&self) -> Vec<&'static str> {
        let hooks = &self.inner.rebalance.hand_overs;
        let claims = hooks.claims.lock().unwrap_or_else(|p| p.into_inner());
        claims.iter().map(|c| c.word()).collect()
    }

    /// Tests: the hand-overs under way here, their looks included.
    pub fn hand_overs_under_way_for_tests(&self) -> usize {
        let hooks = &self.inner.rebalance.hand_overs;
        hooks.under_way.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Tests: the names of the actors the log said hold the drain.
    pub fn hand_overs_named_for_tests(&self) -> Vec<String> {
        let hooks = &self.inner.rebalance.hand_overs;
        hooks
            .named
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Tests: whether `class/name` is marked closing here.
    pub fn marked_closing_for_tests(&self, class: &str, name: &str) -> bool {
        ActorAddress::new(&self.inner.tenant, class, name)
            .is_ok_and(|address| self.inner.rebalance.closing(&address))
    }

    /// Tests: how many jobs wait in `class/name`'s mailbox here, the one
    /// running not counted.
    pub fn jobs_waiting_for_tests(&self, class: &str, name: &str) -> usize {
        ActorAddress::new(&self.inner.tenant, class, name)
            .map_or(0, |address| self.inner.mailboxes.waiting(&address))
    }
}

#[cfg(test)]
mod long_tests;
