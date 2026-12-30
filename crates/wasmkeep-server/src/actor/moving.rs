//! Moving one actor to a named node ([ADR 0017](../../../../docs/adr/0017-moving-one-actor.md)).
//!
//! A move is a drain of one actor. The owner's move job, in the actor's
//! mailbox, records the move in the node's map of moves under way and
//! releases the lease; from then on `ensure_owner` sends every event for the
//! actor to the target, whatever state the event finds (the map outlives a
//! hibernated or rebuilt state). The owner then sends the target a signed
//! take call, so the actor moves even if no event arrives: the target
//! acquires, restores and arms the alarm from the database. An actor nobody
//! holds is taken by the target itself.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use super::*;
use crate::cluster::{HOLDER, LeaseReturn, TakeAnswer, parse_take};
use crate::websocket::Keep;
use wasmkeep_cluster::control::MoveIntent;

/// What the key of a move the node decided itself starts with: no request
/// to read, or to withdraw.
const REBALANCE: &str = "rebalance/";
/// How long a move may stay under way before it gives up.
const MOVE_DEADLINE: Duration = Duration::from_secs(30);
/// Moves run at once per node.
const MOVES_PARALLEL: usize = 16;
/// How long the owner waits, past the node's close wait, with none of an
/// actor's closed sockets finishing its close, before the move goes on
/// (`close_sockets_and_wait`).
const SOCKETS_CLOSE_WAIT: Duration = Duration::from_secs(5);
/// How long the owner waits for the events queued before the move job.
const MOVE_WAIT: Duration = Duration::from_secs(30);
/// How long the owner of a parked room whose move waits on its record
/// (a release left pending, or a record naming this node again) looks for
/// the target taking it, to close the sockets left here; past it, the
/// owner sweep closes them.
const AWAITING_LIMIT: Duration = Duration::from_secs(120);
/// How long one look at such a room waits for its record.
const AWAITING_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Move requests being acted on, by key, each with its attempt's token: a
/// move job whose token is no longer there (the attempt was abandoned)
/// does nothing.
pub(super) type Active = Arc<Mutex<HashMap<String, u64>>>;

/// An attempt's entry in [`Active`], its key with its token: removed when
/// dropped, however the attempt's task ends (a panic included), unless a
/// later attempt put its own token there since.
pub(super) struct ActiveEntry {
    active: Active,
    key: String,
    token: u64,
}

impl ActiveEntry {
    /// Lists `key` with `token`, replacing any earlier attempt's.
    pub(super) fn insert(active: &Active, key: String, token: u64) -> Self {
        active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.clone(), token);
        Self::listed(active, key, token)
    }

    /// The entry of `key` with `token`, listed already.
    fn listed(active: &Active, key: String, token: u64) -> Self {
        Self {
            active: Arc::clone(active),
            key,
            token,
        }
    }
}

impl Drop for ActiveEntry {
    fn drop(&mut self) {
        let mut active = self.active.lock().unwrap_or_else(|p| p.into_inner());
        if active.get(&self.key) == Some(&self.token) {
            active.remove(&self.key);
        }
    }
}

/// Parked rooms whose move waits on their record (ADR 0024, section 3):
/// the parked entry is gone (its release was sent), but the record may
/// still name this node, so the target cannot take the room yet and the
/// sockets stay. Once another node holds it, the sockets here close with
/// 1012. By actor, with when to stop looking (ms). Looked at on every move
/// pass, whether or not the request is still listed: the target deletes
/// it as soon as it takes the room.
pub(super) type Awaiting = Arc<AwaitingRooms>;

/// The rooms of [`Awaiting`], and whether a look at them is under way.
#[derive(Default)]
pub(super) struct AwaitingRooms {
    rooms: Mutex<HashMap<ActorAddress, u64>>,
    /// A look runs in its own task, one at a time: a slow bucket never
    /// holds up the drain loop.
    looking: std::sync::atomic::AtomicBool,
}

impl AwaitingRooms {
    fn rooms(&self) -> std::sync::MutexGuard<'_, HashMap<ActorAddress, u64>> {
        self.rooms.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// A move job's claim on its attempt. The attempt's wait
/// ([`MOVE_WAIT`]) covers the job's queueing and its start only: the job
/// claims the attempt as it starts, and from then on the attempt waits for
/// its result, however long its flush and its release take, and goes on
/// with the take and the cleanup. An attempt whose wait ended first
/// abandons the claim, and its job, if it runs later, does nothing. One
/// or the other, never both.
#[derive(Debug, Default)]
pub(super) struct Claim {
    state: AtomicU8,
    /// Move jobs wait here, once claimed, while it holds `true` (test
    /// hooks).
    #[cfg(feature = "test-hooks")]
    held: Option<tokio::sync::watch::Receiver<bool>>,
}

const CLAIM_OPEN: u8 = 0;
const CLAIM_CLAIMED: u8 = 1;
const CLAIM_ABANDONED: u8 = 2;

impl Claim {
    /// The job claims the attempt: `false` if the attempt abandoned it.
    pub(super) fn claim(&self) -> bool {
        self.state
            .compare_exchange(
                CLAIM_OPEN,
                CLAIM_CLAIMED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// The attempt, its wait over, abandons the claim: `false` if the job
    /// claimed it first.
    pub(super) fn abandon(&self) -> bool {
        self.state
            .compare_exchange(
                CLAIM_OPEN,
                CLAIM_ABANDONED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Whether neither the job nor the attempt has it yet.
    pub(super) fn is_open(&self) -> bool {
        self.state.load(Ordering::Acquire) == CLAIM_OPEN
    }

    /// A claim whose job, once claimed, waits while `held` holds `true`.
    #[cfg(feature = "test-hooks")]
    pub(super) fn held_by(held: tokio::sync::watch::Receiver<bool>) -> Self {
        Self {
            held: Some(held),
            ..Self::default()
        }
    }

    /// Tests: `open`, `claimed` or `abandoned`.
    #[cfg(feature = "test-hooks")]
    pub(super) fn word(&self) -> &'static str {
        match self.state.load(Ordering::Acquire) {
            CLAIM_CLAIMED => "claimed",
            CLAIM_ABANDONED => "abandoned",
            _ => "open",
        }
    }

    /// Tests: a claimed job waits here while its hold holds `true`.
    #[cfg(feature = "test-hooks")]
    pub(super) async fn gate(&self) {
        if let Some(held) = &self.held {
            let mut held = held.clone();
            let _ = held.wait_for(|h| !*h).await;
        }
    }
}

/// A fresh token per attempt.
pub(super) static ATTEMPTS: AtomicU64 = AtomicU64::new(1);

/// What a take job did.
#[derive(Debug)]
pub(super) enum Taken {
    /// This node holds the actor now.
    Held,
    /// Another node holds it.
    HeldBy(String),
    /// No such actor.
    NoSuchActor,
    /// Refused or failed (draining, secrets blocked, the bucket, the
    /// alarm unreadable).
    Refused(String),
}

/// How a move ended, for its caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum MoveEnd {
    /// The target holds the actor.
    Moved,
    /// Another node took it first: the move is moot.
    Elsewhere,
    /// Not done for a cause of this node's (a socket reopened or still
    /// closing, the release pending, the actor not held here any more, the
    /// job past its wait): tried again later; the target is not to blame.
    Busy,
    /// Not done because the target refused the take or did not answer:
    /// `asked`, the process of it that was sent the take ([`Cluster::take`]).
    Refused { asked: Option<String> },
    /// Not done because the target found no such actor: deleted meanwhile
    /// (ADR 0057, failure cases). The target is not to blame.
    Gone,
    /// Not done because the target answered `503`, or refused this node's
    /// handshake, for the take's retries: alive, not ready. Backed off,
    /// not suspected.
    Unavailable { asked: Option<String> },
}

impl MoveEnd {
    /// Whether an operator's request is finished.
    fn finished(&self) -> bool {
        matches!(self, Self::Moved | Self::Elsewhere)
    }
}

/// What a move job did.
#[derive(Debug)]
enum MoveOut {
    /// Released; the actor's committed alarm, if any.
    Released { alarm: Option<u64> },
    /// The release failed: the lease expires on its own.
    Expiring,
    /// A socket is open or closing, or the alarm could not be read: tried
    /// again later, the lease kept.
    Busy,
    /// A socket was still reserved: the job closed `closed` accepted
    /// since the attempt's last look, counted with the attempt's own. As
    /// [`Self::Busy`] otherwise.
    Closing { closed: u64 },
    /// The actor held no lease here.
    NotHeld,
    /// The attempt was abandoned before the job ran, or, after the flush,
    /// the move is no longer wanted ([`wanted`]) or the target can no
    /// longer take actors: the lease kept.
    Kept,
}

impl ActorState {
    /// The take job (ADR 0017): forget learned owners, check the actor
    /// exists, acquire and restore, arm the committed alarm.
    pub(super) async fn take(&mut self) -> Taken {
        self.owner_hint = None;
        match self.exists().await {
            Ok(true) => {}
            Ok(false) => return Taken::NoSuchActor,
            Err(e) => return Taken::Refused(e),
        }
        match self.ensure_owner().await {
            Ok(()) => {}
            Err(OwnershipError::NotOwner { owner, .. }) => return Taken::HeldBy(owner),
            Err(OwnershipError::Elsewhere { .. }) => {
                return Taken::Refused("this node is draining or moving the actor".into());
            }
            Err(
                OwnershipError::Unavailable(e)
                | OwnershipError::Refused(e)
                | OwnershipError::Broken(e),
            ) => {
                return Taken::Refused(e);
            }
        }
        // Held now. An alarm that cannot be read is not dropped: the old
        // owner keeps its registration and asks again.
        match self.alarm_from_database().await {
            Ok(Some(at)) => self.alarms.set_if_earlier(self.address.clone(), at),
            Ok(None) => {}
            Err(e) => return Taken::Refused(format!("reading the alarm: {e}")),
        }
        self.still_held()
    }

    /// What a take answers after its reads: `held` only under a lease still
    /// valid. One that lapsed while the alarm was read ended the hold with
    /// it, and the sender, told `held`, would drop the actor's alarm and the
    /// move's request for an actor nobody holds.
    fn still_held(&self) -> Taken {
        if self.cluster.is_none() || self.held.as_ref().is_some_and(Held::is_valid) {
            Taken::Held
        } else {
            Taken::Refused("the lease ran out while the actor's alarm was read".into())
        }
    }

    /// Arms the committed alarm for a path that may start no instance (the
    /// WebSocket upgrade's ownership probe): otherwise only an event's
    /// finish arms it, and it would wait for the sweep. As the sweep arms
    /// one, it never displaces a delivery in flight, an admission backoff,
    /// or an earlier time; after a failed delivery, nor its retry backoff
    /// (the longest one is the horizon then). One that cannot be read is
    /// left to the sweep.
    pub(super) async fn arm_committed_alarm(&mut self) {
        match self.alarm_from_database().await {
            // After a failed delivery, with the longest backoff as the
            // horizon, as the sweep arms one: the backoff stands. Otherwise
            // none: a later registration (one left from an earlier tenure,
            // say) must not hold back the earlier committed time.
            Ok(Some(at)) => {
                let horizon = if self.alarm_failures > 0 {
                    self.limits.retry_max
                } else {
                    std::time::Duration::ZERO
                };
                self.alarms.sweep(self.address.clone(), at, horizon);
            }
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "reading the alarm failed; the sweep delivers it");
            }
        }
    }

    /// The committed alarm, read from the open instance or the restored
    /// database without instantiating the component.
    pub(super) async fn alarm_from_database(&mut self) -> Result<Option<u64>, String> {
        if let Some(live) = self.live.as_mut() {
            return match with_db(&mut live.store, |db| db.alarm()).await {
                Ok(Ok(at)) => Ok(at),
                Ok(Err(e)) => Err(e.to_string()),
                Err(e) => Err(e.to_string()),
            };
        }
        // Never opened again under a batched hold that lost it (#812).
        self.refuse_lost_database()?;
        let db = match self.db.take() {
            Some(db) => db,
            None => {
                let storage = self.storage.clone();
                let a = self.address.clone();
                let residency = self.residency.clone();
                let opened = tokio::task::spawn_blocking(move || {
                    if !storage.db_path(a.class(), a.name()).exists() {
                        return Ok(None);
                    }
                    storage
                        .open(a.class(), a.name())
                        .map(|db| Some(residency.retain(db)))
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())??;
                match opened {
                    Some(db) => db,
                    None => return Ok(None), // no database: no alarm
                }
            }
        };
        let work = super::host::Unrun::new(db);
        let ran = tokio::task::spawn_blocking(move || {
            let mut db = work.run();
            let read = db.alarm();
            (db, read)
        })
        .await;
        let (db, read) = match ran {
            Ok(ran) => ran,
            // The connection went with the work: a batched hold that lost
            // it is given up now, not left for a later open (#812).
            Err(e) => {
                self.refuse_lost_database()?;
                return Err(e.to_string());
            }
        };
        self.db = Some(db);
        read.map_err(|e| e.to_string())
    }

    /// The move job: [`Self::move_out`], then, whichever way it ended,
    /// `keep` (the actor's resident pin) handed to its slots if one of them
    /// is closing or pending (`Sockets::keep_closing`). The job holds the
    /// pin from its queueing to here, so it cannot lapse in between.
    async fn move_job(
        &mut self,
        target: String,
        key: String,
        token: u64,
        active: Active,
        claim: Arc<Claim>,
        keep: Keep,
    ) -> MoveOut {
        let out = self
            .move_out(target, key, token, active, &claim, Arc::clone(&keep))
            .await;
        self.sockets.keep_closing(&self.address, &keep);
        out
    }

    /// The owner's move job: after the queued events, record the move and
    /// release the lease (the drain's hand-over steps). It claims its
    /// attempt first ([`Claim`]): from there the attempt waits for it.
    async fn move_out(
        &mut self,
        target: String,
        key: String,
        token: u64,
        active: Active,
        claim: &Claim,
        keep: Keep,
    ) -> MoveOut {
        let current = active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
            .copied();
        if current != Some(token) || !claim.claim() {
            return MoveOut::Kept;
        }
        #[cfg(feature = "test-hooks")]
        claim.gate().await;
        if self.sockets.reserved_by(&self.address) > 0 {
            // The slots keep the actor pinned while one closes.
            let (closed, _) = self.sockets.close_accepted_keeping(
                &self.address,
                1012,
                "actor moving; reconnect",
                &keep,
            );
            return MoveOut::Closing {
                closed: u64::try_from(closed).unwrap_or(u64::MAX),
            };
        }
        if !self.held.as_ref().is_some_and(Held::is_valid) {
            self.drop_hold(self.invalid_hold_reason());
            return MoveOut::NotHeld;
        }
        // A batched hold flushes first, within 20 s, and the move is
        // recorded after it (ADR 0034, section 6): past it the move is
        // tried again; on a failure the hold is given up.
        match self
            .flush_to_barrier(Some(tokio::time::Instant::now() + drain::HAND_OVER_FLUSH))
            .await
        {
            Some(Barrier::Flushed) if self.batched_replica().is_none() => {}
            // A tenure with a witness past the deadline still has a backlog
            // (ADR 0046): busy, as a batched hold is.
            None if self.batched_replica().is_none() && !self.peer_held() => {}
            Some(Barrier::Flushed) => self.end_capture_at_barrier().await,
            Some(Barrier::GaveUp(reason)) => {
                self.drop_hold(reason);
                return MoveOut::NotHeld;
            }
            None => return MoveOut::Busy,
        }
        let Ok(alarm) = self.alarm_from_database().await else {
            return MoveOut::Busy; // read again on the next attempt
        };
        // An operator's request is read once more, last thing: its sockets'
        // closes, the queue and the flush can each take 30 s, and a request
        // replaced meanwhile must not send the actor on (ADR 0017, amendment
        // of 2026-12-24).
        if let Some(cluster) = &self.cluster
            && !key.starts_with(REBALANCE)
            && !cluster.move_still_stands(&key).await
        {
            return MoveOut::Kept;
        }
        // The release cannot be undone, and the attempt last looked before
        // queuing this job, up to the queue's wait and the flush ago: a
        // node that drains since (its hand-over moves the actor), an
        // operator's request withdrawn since (#856), or a target that can
        // no longer take actors, keeps it here, held, rather than leave it
        // unowned until its next event (issue #848).
        if self
            .cluster
            .as_ref()
            .is_none_or(|c| !wanted(c, &key) || !c.can_take(&target))
        {
            return MoveOut::Kept;
        }
        let until_ms =
            now_ms().saturating_add(u64::try_from(MOVE_DEADLINE.as_millis()).unwrap_or(u64::MAX));
        // Recorded before the release: from here every event goes to the
        // target, on this state or any rebuilt one.
        self.moves
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(self.address.clone(), drain::Move { target, until_ms });
        self.live = None;
        self.db = None;
        // A strict hold whose snapshot is still uploading past the
        // deadline is moved anyway: that upload sends no request it has
        // not started (#472).
        self.cancel_periodic_upload();
        let Some(hold) = self.held.take() else {
            self.end_move();
            return MoveOut::NotHeld;
        };
        let barrier = hold.barrier();
        // Up to a lease attempt for a rewrite under way, two for the
        // witness gate's reads, then 1 s of tries (`LeaseHold::release`):
        // the attempt, which claimed this job, waits for all of it.
        match hold.release(barrier).returned().await {
            LeaseReturn::Released | LeaseReturn::Superseded => MoveOut::Released { alarm },
            LeaseReturn::Pending => {
                self.end_move();
                MoveOut::Expiring
            }
        }
    }

    /// Forgets this actor's move under way.
    fn end_move(&self) {
        self.moves
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.address);
    }
}

impl ActorService {
    /// A node asked this one to take `address` (a verified, single-use node
    /// call whose signature covers the marker; ADR 0017).
    pub(super) async fn accept_take(
        &self,
        address: &ActorAddress,
        body: &[u8],
    ) -> Response<HyperOutgoingBody> {
        let Some(tenant) = parse_take(body) else {
            return text_response(StatusCode::BAD_REQUEST, "malformed take\n");
        };
        if tenant != address.tenant() {
            return text_response(StatusCode::FORBIDDEN, "not this node's tenant\n");
        }
        // Draining or stopping (issue #484): a node that will hand the
        // actor over or release it at its stop does not take it first.
        if self
            .inner
            .cluster
            .as_ref()
            .is_some_and(|c| !c.takes_actors())
        {
            #[cfg(feature = "test-hooks")]
            self.inner.rebalance.note_take_refused();
            return crate::cluster::unavailable(
                "this node is draining or stopping; it takes no actor\n",
            );
        }
        #[cfg(feature = "test-hooks")]
        self.inner.rebalance.note_take_call();
        match self.take_here(address).await {
            Taken::Held => text_response(StatusCode::OK, crate::cluster::TAKE_HELD),
            Taken::HeldBy(holder) => {
                let mut r = text_response(StatusCode::CONFLICT, "held by another node\n");
                if let Ok(v) = hyper::header::HeaderValue::from_str(&holder) {
                    r.headers_mut().insert(HOLDER, v);
                }
                r
            }
            Taken::NoSuchActor => text_response(StatusCode::NOT_FOUND, "no such actor\n"),
            Taken::Refused(why) => {
                #[cfg(feature = "test-hooks")]
                self.inner.rebalance.note_take_refused();
                // At info: the sender retries a `503` for the take's time,
                // and why this node could not take is what an operator
                // reading a slow move needs.
                tracing::info!(app = %crate::logging::named(&self.inner.app_name), actor = %crate::logging::actor(address), %why, "take refused; the sender retries");
                crate::cluster::unavailable("cannot take the actor now; retry\n")
            }
        }
    }

    /// Runs the take job for `address` on this node.
    pub(super) async fn take_here(&self, address: &ActorAddress) -> Taken {
        #[cfg(feature = "test-hooks")]
        self.inner.rebalance.take_gate().await;
        // Busy for the rebalance from before the job can acquire the
        // actor until the job has recorded the take. The job carries the
        // mark: an accepted job runs on when this call is cancelled.
        let taking = self.inner.rebalance.mark_taking(address);
        self.inner.forget_owner(address);
        let inner = Arc::clone(&self.inner);
        let job = self.inner.mailboxes.submit_wait(
            address,
            ADMISSION_WAIT,
            move |state: &mut ActorState| {
                Box::pin(async move {
                    let taken = state.take().await;
                    // Acquired through a take call (an operator's move,
                    // or a move or cold socket whose sender saw another
                    // home): unless this node is its home in its own
                    // view, it stays a while before a rebalance moves it
                    // again (ADR 0040, section 14, rule 7), a take whose
                    // alarm read failed after the acquisition included.
                    let holds = state.held.as_ref().is_some_and(Held::is_valid);
                    if stays(&taken, holds) && !inner.is_home_here(&state.address) {
                        inner.rebalance.taken(&state.address);
                    }
                    drop(taking);
                    taken
                })
            },
        );
        let taken = match job.await {
            Ok(taken) => taken,
            Err(e) => Taken::Refused(e.to_string()),
        };
        // Nothing to keep for an actor that does not exist (a mistyped
        // name), or that another node holds.
        if matches!(taken, Taken::NoSuchActor | Taken::HeldBy(_)) {
            self.inner.mailboxes.hibernate(address);
        }
        taken
    }
}

/// Whether a take job that answered `taken` arms the stay, `holds` telling
/// whether the actor's state holds a valid lease after it: one held, or
/// one refused after its acquisition (its alarm unreadable), which this
/// node keeps until it releases the actor; neither once the lease lapsed
/// (during the alarm read, say).
fn stays(taken: &Taken, holds: bool) -> bool {
    match taken {
        Taken::Held | Taken::Refused(_) => holds,
        Taken::HeldBy(_) | Taken::NoSuchActor => false,
    }
}

/// While the node is not draining: starts acting on the move requests that
/// concern it (ADR 0017), each in its own task, so a slow move never holds
/// up the drain loop. Requests being acted on are in `active`.
pub(super) async fn moves_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    active: &Active,
    awaiting: &Awaiting,
) {
    if !awaiting.rooms().is_empty() && !awaiting.looking.swap(true, Ordering::AcqRel) {
        let (inner, cluster, awaiting) =
            (Arc::clone(inner), Arc::clone(cluster), Arc::clone(awaiting));
        tokio::spawn(async move {
            look_at_awaiting(&inner, &cluster, &awaiting).await;
            awaiting.looking.store(false, Ordering::Release);
        });
    }
    // One move per actor: the newest key counts, the others are deleted
    // (on a tie, the one listed first, as older nodes keep it). Only this
    // app's moves are listed (under its root, ADR 0022).
    let newest = cluster.prune_moves().await;
    for intent in newest {
        // By actor and target, whatever the request's id: a request
        // asked again while its move is under way joins that move.
        let key = intent.slot();
        let token = ATTEMPTS.fetch_add(1, Ordering::Relaxed);
        {
            let mut active = active.lock().unwrap_or_else(|p| p.into_inner());
            if active.contains_key(&key) || active.len() >= MOVES_PARALLEL {
                continue; // under way, or enough at once: a later pass
            }
            active.insert(key.clone(), token);
        }
        // Unlisted when the task ends, however it ends.
        let entry = ActiveEntry::listed(active, key, token);
        let (inner, cluster, active, awaiting) = (
            Arc::clone(inner),
            Arc::clone(cluster),
            Arc::clone(active),
            Arc::clone(awaiting),
        );
        tokio::spawn(async move {
            let _entry = entry;
            move_one(&inner, &cluster, &active, &awaiting, &intent, token).await;
        });
    }
}

/// Acts on one move request, as its actor's owner or as its target.
async fn move_one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    active: &Active,
    awaiting: &Awaiting,
    intent: &MoveIntent,
    token: u64,
) {
    let Ok(address) = ActorAddress::new(&intent.tenant, &intent.class, &intent.name) else {
        cluster.delete_move(intent).await;
        return;
    };
    // A class this node does not serve (yet): left to the nodes that do.
    if !read(&inner.classes).contains_key(address.class()) {
        return;
    }
    let service = ActorService {
        inner: Arc::clone(inner),
    };
    // The target: take the actor unless another node holds it. A mailbox
    // here is not proof of holding it (a request forwarded during the move
    // may be waiting to acquire), so the take job decides; it returns at
    // once if this node already holds the lease.
    if intent.target == cluster.node_id {
        match cluster.other_owner(&address).await {
            Ok(None) => {}
            _ => return, // held elsewhere (that owner acts), or unknown
        }
        if !cluster.move_stands(intent).await {
            return;
        }
        match service.take_here(&address).await {
            Taken::Held => {
                tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "move: this node holds the actor");
                cluster.delete_move(intent).await;
            }
            Taken::NoSuchActor => {
                tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "move: no such actor; dropped");
                cluster.delete_move(intent).await;
            }
            Taken::HeldBy(_) | Taken::Refused(_) => {}
        }
        return;
    }
    // The owner: for an actor resident here, or parked here (ADR 0024).
    if !inner.mailboxes.contains(&address) {
        // Parked (ADR 0024): the target refuses a record naming this live
        // node, so this node moves it, as a resident one: record the move
        // (from here every event, the sockets' close events included, goes
        // to the target), release the record, close the sockets with 1012,
        // then ask the target to take it.
        if cluster.is_parked(&address) {
            // The target and this node looked at last: the read before it
            // takes as long as the bucket does.
            if cluster.move_stands(intent).await
                && cluster.takes_actors()
                && cluster.can_take(&intent.target)
                && move_parked(inner, cluster, awaiting, &intent.target, &address)
                    .await
                    .0
                    .finished()
            {
                cluster.delete_move(intent).await;
            }
        } else if !awaiting.rooms().contains_key(&address) {
            // Neither resident nor parked, and not looked at by the pass
            // already: sockets left here after a parked record's release
            // are closed once another node holds the room.
            look_after_release(inner, cluster, &address).await;
        }
        return;
    }
    // A target that cannot take actors now (down, draining, not seen yet,
    // another app, an older version): the request stays, tried on later
    // passes until it expires.
    if !cluster.can_take(&intent.target) {
        tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), target = %intent.target, "move: the target cannot take actors now");
        return;
    }
    // Read before anything is closed or released: this node may have come
    // to hold the actor by a later request than the one it listed.
    if !cluster.move_stands(intent).await {
        return;
    }
    if move_resident(
        inner,
        cluster,
        active,
        &intent.target,
        intent.slot(),
        &address,
        token,
    )
    .await
    .0
    .finished()
    {
        cluster.delete_move(intent).await;
    }
}

/// The owner's side of a move of a parked room (ADR 0024). Whether the
/// request is finished; `false` keeps it for a later pass.
///
/// The move is recorded first, so every event from here on goes to the
/// target; then the parked record is released. Only a release that landed
/// (or found the record no longer this hold's) lets the sockets close and
/// the target take the room. A release left pending keeps the sockets and
/// the request: the target would find the record still naming this node,
/// and the move would be reported done while nothing moved. So does a
/// release that found the record naming this node at a later generation (a
/// wake whose write landed unanswered, which its resolver releases): the
/// room is still this node's. Either way the room is then [`Awaiting`]:
/// once the target takes it, its sockets here close. Nothing parked
/// any more (an event woke the room since the caller looked) keeps the
/// request too: the room is resident again, and a later pass moves it as
/// such.
pub(super) async fn move_parked(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    awaiting: &Awaiting,
    target: &str,
    address: &ActorAddress,
) -> (MoveEnd, u64) {
    // Marked closing until the move ends: an upgrade relayed back here
    // meanwhile is refused with `503`, `Retry-After: 1`.
    let _closing = inner.rebalance.mark_closing(address);
    let until_ms =
        now_ms().saturating_add(u64::try_from(MOVE_DEADLINE.as_millis()).unwrap_or(u64::MAX));
    let recorded = drain::Move {
        target: target.to_owned(),
        until_ms,
    };
    // One move of a room at a time: another (an operator's beside a
    // rebalance's, or to another target) found the same parked record. Its
    // events go to that move's target, which takes the room, until it ends.
    if !recorded.begin(&inner.moves, address) {
        tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "move: another move of the parked actor is under way; tried again later");
        return (MoveEnd::Busy, 0);
    }
    let end_move = || recorded.end(&inner.moves, address);
    let wait = || {
        end_move();
        let until =
            now_ms().saturating_add(u64::try_from(AWAITING_LIMIT.as_millis()).unwrap_or(u64::MAX));
        awaiting.rooms().insert(address.clone(), until);
    };
    match cluster.release_parked(address, "move").await {
        Some(LeaseReturn::Released) => {}
        // Not this hold's record any more; but one naming this node at a
        // later generation (or unread) means the room is still this node's.
        Some(LeaseReturn::Superseded) => match cluster.names_this_instance(address).await {
            Ok(false) => {}
            again => {
                wait();
                tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, names_this_node = ?again.ok(), "move: the parked record moved on, still naming this node or unread; the move waits");
                return (MoveEnd::Busy, 0);
            }
        },
        Some(LeaseReturn::Pending) => {
            wait();
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "move: the parked record's release is pending; the move waits");
            return (MoveEnd::Busy, 0);
        }
        None => {
            end_move();
            return (MoveEnd::Busy, 0);
        }
    }
    let closed = inner
        .sockets
        .close_owner(address, 1012, "actor moving; reconnect");
    crate::metrics::owner_closes("move", closed);
    let closed = u64::try_from(closed).unwrap_or(u64::MAX);
    let (answer, asked) = cluster.take(target, address).await;
    end_move();
    (parked_end(cluster, target, address, answer, asked), closed)
}

/// How a parked room's move to `target` ended, from the take's answer and
/// the process `asked`.
pub(super) fn parked_end(
    cluster: &Cluster,
    target: &str,
    address: &ActorAddress,
    answer: TakeAnswer,
    asked: Option<String>,
) -> MoveEnd {
    match answer {
        TakeAnswer::Held => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "moved (parked)");
            MoveEnd::Moved
        }
        TakeAnswer::HeldBy(holder) if holder == target => MoveEnd::Moved,
        // Another node won the race after the release: the move is moot.
        // This node named as holder means the release had not landed yet
        // for the target's read, or this node took the room back: not done.
        TakeAnswer::HeldBy(holder) if holder != cluster.node_id => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %holder, %target, "move: held after the release");
            MoveEnd::Elsewhere
        }
        TakeAnswer::HeldBy(_) => MoveEnd::Busy,
        TakeAnswer::Unavailable(_) => MoveEnd::Unavailable { asked },
        TakeAnswer::NoSuchActor => MoveEnd::Gone,
        TakeAnswer::Failed(_) => MoveEnd::Refused { asked },
    }
}

/// What a look at a room left with sockets after its parked record's
/// release found.
#[derive(Debug, PartialEq, Eq)]
enum Look {
    /// Nothing more to do here: its sockets are gone or closed now, or
    /// the room is this node's again (parked or held).
    Finished,
    /// The record names nobody or this node, or could not be read: look
    /// again on the next pass.
    Waiting,
}

/// A room neither resident nor parked here, after its parked record's
/// release ([`Awaiting`]): closes its sockets with 1012 once its record
/// names another live node, as the owner sweep would, without waiting for
/// it. Local checks first, so a room without sockets here costs no read.
async fn look_after_release(
    inner: &ServiceInner,
    cluster: &Cluster,
    address: &ActorAddress,
) -> Look {
    // As the owner sweep: a mailbox here without the hold (a request
    // forwarded, waiting) does not make the room this node's.
    let ours = |address| cluster.is_parked(address) || cluster.holds_here(address);
    if !inner.sockets.has_open(address) || ours(address) || !cluster.node_lease_valid() {
        return Look::Finished;
    }
    let owner =
        match tokio::time::timeout(AWAITING_READ_TIMEOUT, cluster.other_owner(address)).await {
            Ok(Ok(Some(owner))) => owner,
            Ok(Ok(None) | Err(_)) | Err(_) => return Look::Waiting,
        };
    // Taken back here meanwhile: the sockets are where they belong.
    if ours(address) {
        return Look::Finished;
    }
    let closed = inner
        .sockets
        .close_owner(address, 1012, "actor moving; reconnect");
    if closed > 0 {
        tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %owner, sockets = closed, "move: closed the sockets of a room another node took");
        crate::metrics::owner_closes("move", closed);
    }
    Look::Finished
}

/// Every move pass: looks at each [`Awaiting`] room, [`MOVES_PARALLEL`] at
/// once, and forgets those finished or past their limit.
async fn look_at_awaiting(inner: &ServiceInner, cluster: &Cluster, awaiting: &Awaiting) {
    let rooms: Vec<(ActorAddress, u64)> = awaiting
        .rooms()
        .iter()
        .map(|(a, until)| (a.clone(), *until))
        .collect();
    futures_util::StreamExt::for_each_concurrent(
        futures_util::stream::iter(rooms),
        MOVES_PARALLEL,
        |(address, until)| async move {
            if now_ms() < until
                && look_after_release(inner, cluster, &address).await == Look::Waiting
            {
                return;
            }
            let mut awaiting = awaiting.rooms();
            // Unless a later move put it back meanwhile.
            if awaiting.get(&address) == Some(&until) {
                awaiting.remove(&address);
            }
        },
    )
    .await;
}

/// How a wait for an actor's closing sockets ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Closes {
    /// No socket of the actor is reserved any more.
    Done,
    /// None finished closing for the close wait plus the stall bound.
    Stalled,
    /// Called off: the node no longer drains, or the move is no longer
    /// wanted. The attempt ends as it would have, without its job.
    CalledOff,
}

/// Closes `address`'s sockets with 1012 and waits until none is left
/// reserved (ADR 0040, section 14), closing each tick the ones accepted
/// since: a socket registered just before the closing mark is still
/// pending when the first ones close (not listed yet), and is closed once
/// it is accepted. A closed socket keeps its slot until its client answers
/// the close (or the node's close wait drops it) and its close event has
/// run, one at a time in the actor's mailbox: a crowd's close events can
/// take longer than any fixed bound on a loaded node. So it gives up only
/// once no slot was freed for the close wait plus `stall`
/// ([`wait_for_closes`]), or once `go_on` says the attempt is no longer
/// wanted. Giving up earlier, while they still finish, would end the
/// attempt `busy` and drop its closing mark: the clients it just closed
/// would reopen their sockets here, and the next attempt would close them
/// a second time. The actor's slots are handed `keep`, its resident pin
/// ([`pin_held`]), for as long as one of them is closing or pending:
/// however the wait ends, a close event arriving late still runs here,
/// with the hold.
/// How many it closed, and how the wait ended.
pub(super) async fn close_sockets_and_wait(
    inner: &ServiceInner,
    address: &ActorAddress,
    keep: &Keep,
    stall: Duration,
    go_on: impl Fn() -> bool,
) -> (u64, Closes) {
    let mut closed = 0u64;
    let ended = wait_for_closes(
        inner.close_wait.saturating_add(stall),
        || {
            let (now, reserved) = inner.sockets.close_accepted_keeping(
                address,
                1012,
                "actor moving; reconnect",
                keep,
            );
            closed = closed.saturating_add(u64::try_from(now).unwrap_or(u64::MAX));
            reserved
        },
        go_on,
    )
    .await;
    (closed, ended)
}

/// Pins `address` resident for a move's or a drain's hand-over (ADR 0040,
/// section 14): from here until every socket slot closing during the
/// attempt is removed, the idle timeout or an eviction would drop the
/// state, release its hold (a closing socket does not park it), and leave
/// a late close event no lease to run under, or the move's target holding
/// the actor. The pin keeps it, its events still running: the attempt
/// holds it until its job is queued, the actor's slots while one of them
/// is closing or pending (`Sockets::close_accepted_keeping`). The drop path, evictions
/// and the pool are unchanged once it goes. A job then checks the actor holds its lease on
/// its state (it cancels a drop step already under way); a lapsed or lost
/// hold is dropped there, as the move's or the hand-over's job would. On
/// anything but [`Pinned::Held`], nothing was closed.
pub(super) async fn pin_held(inner: &ServiceInner, address: &ActorAddress) -> Pinned {
    let Some((pin, held)) = look_held(inner, address) else {
        return Pinned::Gone;
    };
    match tokio::time::timeout(MOVE_WAIT, held).await {
        Ok(held) => Pinned::of(pin, held),
        Err(_) => Pinned::Gone,
    }
}

/// [`pin_held`]'s pin, and its look, queued already: whether the actor holds
/// its lease, once the events before it ran. `None`: not resident.
pub(super) fn look_held(
    inner: &ServiceInner,
    address: &ActorAddress,
) -> Option<(
    wasmkeep_runtime::ResidentPin,
    impl Future<Output = Result<bool, MailboxError>> + Send + 'static,
)> {
    let pin = inner.mailboxes.pin(address)?;
    let held = inner
        .mailboxes
        .submit_if_resident(address, |state: &mut ActorState| {
            Box::pin(async move {
                if state.held.as_ref().is_some_and(Held::is_valid) {
                    return true;
                }
                if state.held.is_some() {
                    let reason = state.invalid_hold_reason();
                    state.drop_hold(reason);
                }
                false
            })
        });
    Some((pin, held))
}

/// What [`pin_held`] found.
pub(super) enum Pinned {
    /// Resident and held: pinned until this, and every closing socket slot
    /// given a clone of it, is dropped.
    Held(Arc<wasmkeep_runtime::ResidentPin>),
    /// Resident, holding no valid lease (a lapsed hold was dropped).
    NotHeld,
    /// Not resident, or busy past the move's wait.
    Gone,
}

impl Pinned {
    /// What a look ([`look_held`]) answered.
    pub(super) fn of(pin: wasmkeep_runtime::ResidentPin, held: Result<bool, MailboxError>) -> Self {
        match held {
            Ok(true) => Self::Held(Arc::new(pin)),
            Ok(false) => Self::NotHeld,
            Err(_) => Self::Gone,
        }
    }
}

/// Queues a move's or a hand-over's `job` on `address`, a job that claims
/// its attempt ([`Claim`]) as it starts, the attempt holding `keep` (the
/// actor's resident pin) until the job's result is known. `wait` covers
/// the job's queueing and its start only. Not started within it, the
/// attempt abandons the claim and gets `None` (the job, if it runs later,
/// does nothing, and still holds its copy of the pin until then); claimed
/// by then, it waits for the job's result, however long the job runs.
/// Queued, the job holds its own copy until it ends and leaves it to the
/// actor's slots still closing or pending. A job refused (a full mailbox)
/// or never run (the state gone) drops its copy unused, so the attempt
/// leaves its own to those slots instead, and gets `None`.
pub(super) async fn submit_claimed<T: Send + 'static>(
    mailboxes: &Mailboxes<ActorState>,
    sockets: &Sockets,
    address: &ActorAddress,
    keep: Keep,
    wait: Duration,
    claim: &Claim,
    job: impl for<'a> FnOnce(&'a mut ActorState) -> BoxFuture<'a, T> + Send + 'static,
) -> Option<T> {
    let job = mailboxes.submit_if_resident(address, job);
    tokio::pin!(job);
    let ended = match tokio::time::timeout(wait, &mut job).await {
        Ok(ended) => ended,
        Err(_) if claim.abandon() => return None,
        // Claimed: its release, if it gets there, is reported.
        Err(_) => job.await,
    };
    match ended {
        Ok(outcome) => Some(outcome),
        Err(_) => {
            sockets.keep_closing(address, &keep);
            None
        }
    }
}

/// The loop of [`close_sockets_and_wait`]: every 20 ms, `tick` closes what
/// was accepted since and says how many sockets are still reserved. Ends
/// once none is, once `go_on` is false, or once the count has not fallen
/// below its lowest for `limit`. Finite: each new lowest is smaller, so
/// with N sockets it waits at most N + 1 times `limit`.
async fn wait_for_closes(
    limit: Duration,
    mut tick: impl FnMut() -> usize,
    go_on: impl Fn() -> bool,
) -> Closes {
    let (mut fewest, mut freed_at) = (usize::MAX, tokio::time::Instant::now());
    loop {
        let reserved = tick();
        if reserved == 0 {
            return Closes::Done;
        }
        if !go_on() {
            return Closes::CalledOff;
        }
        if reserved < fewest {
            (fewest, freed_at) = (reserved, tokio::time::Instant::now());
        } else if freed_at.elapsed() >= limit {
            return Closes::Stalled;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A move's wait for its closing sockets ([`wait_for_closes`]) that
/// outlasts its target blinking (ADR 0040, section 14, amendment of
/// 2026-12-04). The wait is called off once `go_on` (the move is still
/// wanted) or `target_ok` (the target can take actors) is false. Called
/// off with only the target missing, once `closed_any` says sockets were
/// closed, the move keeps waiting, marked closing, within one window of
/// `window` from that first call-off: every 20 ms, until the target is
/// back, then closes again what was accepted since and waits on as
/// before. Each later blink within the window does the same, each wait
/// for the target lasting at least one 20 ms poll, so a target that flaps
/// cannot spin it. It ends called off if the target is not back by the
/// window's end, and, from the first call-off on, as soon as `worth` (the
/// move is still wanted and can still happen) is false, in a wait for the
/// target or for the sockets, or when those end. `waiting` and `back` are
/// told each time it starts waiting for the target and each time the
/// target is back.
#[allow(clippy::too_many_arguments)]
async fn wait_for_closes_through_blinks(
    limit: Duration,
    window: Duration,
    mut tick: impl FnMut() -> usize,
    go_on: impl Fn() -> bool,
    target_ok: impl Fn() -> bool,
    worth: impl Fn() -> bool,
    closed_any: impl Fn() -> bool,
    mut waiting: impl FnMut(),
    mut back: impl FnMut(),
) -> Closes {
    let mut until: Option<tokio::time::Instant> = None;
    loop {
        let recovering = until.is_some();
        let mut ended = wait_for_closes(limit, &mut tick, || {
            go_on() && target_ok() && (!recovering || worth())
        })
        .await;
        // Nothing left to close (from the first look, for an actor with no
        // socket) is done only while the move may still go on: otherwise
        // it is called off as the wait would have been, the window kept
        // for a move that closed sockets (ADR 0057, section 6).
        if ended == Closes::Done && !(go_on() && target_ok()) {
            ended = Closes::CalledOff;
        }
        if recovering && !worth() {
            return Closes::CalledOff;
        }
        if ended != Closes::CalledOff || !closed_any() || !worth() {
            return ended;
        }
        let until = *until.get_or_insert_with(|| tokio::time::Instant::now() + window);
        waiting();
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if !worth() || tokio::time::Instant::now() >= until {
                return Closes::CalledOff;
            }
            if target_ok() {
                break;
            }
        }
        back();
    }
}

/// Whether the move of `key` is still wanted: this node does not drain (its
/// hand-over moves the actor then) nor stop (it releases the actor then, and
/// may be gone before the target answered the take), and an operator's move still has a
/// request to its target. A `rebalance/` key has none to withdraw.
fn wanted(cluster: &Cluster, key: &str) -> bool {
    cluster.takes_actors()
        && (key.starts_with(REBALANCE) || cluster.moves().iter().any(|m| m.slot() == key))
}

/// The owner's side of a move. Whether the request is finished (done, or
/// another node won); `false` keeps it for a later pass. `key` is the
/// operator's request's slot ([`MoveIntent::slot`]: any request to this
/// target keeps the move wanted), or a `rebalance/` key.
pub(super) async fn move_resident(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    active: &Active,
    target: &str,
    key: String,
    address: &ActorAddress,
    token: u64,
) -> (MoveEnd, u64) {
    // Marked closing until the release (ADR 0040, section 14): a client
    // reconnecting at once, perhaps relayed back by a node that still names
    // this one, is refused with `503`, `Retry-After: 1`, instead of
    // reopening a socket the move job would find. Once released, the move
    // is recorded and upgrades here are relayed to the target.
    let closing = inner.rebalance.mark_closing(address);
    // Sockets first: their close events run here, with the lease. Called
    // off if the move is no longer wanted: the node drains (its hand-over
    // moves the actor), the target can no longer take it, or an operator's
    // request was withdrawn.
    let pin = match pin_held(inner, address).await {
        Pinned::Held(pin) => pin,
        Pinned::NotHeld => {
            tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "move: the actor holds no valid lease here; tried again later");
            return (MoveEnd::Busy, 0);
        }
        Pinned::Gone => {
            tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "move: the actor is not resident, or busy past the wait; tried again later");
            return (MoveEnd::Busy, 0);
        }
    };
    let still_moving = || wanted(cluster, &key);
    // While it waits for its target: still wanted, and still possible (the
    // actor held here under a valid node lease, the node not stopping, the
    // app not deleted).
    let worth = || {
        still_moving()
            && cluster.holds_here(address)
            && !inner.shutting_down.load(Ordering::Acquire)
            && !inner.tombstone_seen.load(Ordering::Acquire)
    };
    // The actor's slots keep the pin while one is closing or pending, so a
    // close event runs on this state, under the hold, however the attempt
    // ends (ADR 0040, section 14).
    let keep: Keep = pin;
    // A target that can take no actors for a moment (a late heartbeat, a
    // suspicion, a drain asked and withdrawn) once sockets were closed does
    // not call the move off: dropping the mark would let the clients just
    // closed reopen their sockets here, and the next attempt would close
    // them again (a third time after a drain's hand-over). The move keeps
    // its mark and its pin within one window from the first such call-off:
    // the heartbeat horizon (by when a suspicion ends and a dead node has
    // left the view), or the stall bound if longer.
    let window = Duration::from_millis(cluster.heartbeat_horizon()).max(SOCKETS_CLOSE_WAIT);
    // Counted by the closing tick, read by the others: an atomic, as the
    // future must be `Send`.
    let closed = AtomicU64::new(0);
    let count = || closed.load(Ordering::Relaxed);
    let ended = wait_for_closes_through_blinks(
        inner.close_wait.saturating_add(SOCKETS_CLOSE_WAIT),
        window,
        || {
            let (now, reserved) = inner.sockets.close_accepted_keeping(
                address,
                1012,
                "actor moving; reconnect",
                &keep,
            );
            closed.fetch_add(u64::try_from(now).unwrap_or(u64::MAX), Ordering::Relaxed);
            reserved
        },
        still_moving,
        || cluster.can_take(target),
        worth,
        || count() > 0,
        || {
            #[cfg(feature = "test-hooks")]
            inner.rebalance.note_target_wait();
            tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, closed = count(), "move: its target can take no actors for now; waiting for it");
        },
        || {
            #[cfg(feature = "test-hooks")]
            inner.rebalance.note_target_back();
            tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, closed = count(), "move: its target is back; the move goes on");
        },
    )
    .await;
    let closed = count();
    if ended == Closes::CalledOff {
        tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, closed, "move: called off while its sockets closed");
        return (MoveEnd::Busy, closed);
    }
    // The job's release cannot be undone: still wanted, and the target
    // still able to take actors, as the wait last saw them (ADR 0057,
    // section 6).
    if !(still_moving() && cluster.can_take(target)) {
        tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, closed, "move: called off before its job");
        return (MoveEnd::Busy, closed);
    }
    #[cfg(feature = "test-hooks")]
    let claim = Arc::new(Claim::held_by(inner.rebalance.move_jobs_held()));
    #[cfg(not(feature = "test-hooks"))]
    let claim = Arc::new(Claim::default());
    let (to, active_job, job_claim, job_keep) = (
        target.to_owned(),
        Arc::clone(active),
        Arc::clone(&claim),
        Arc::clone(&keep),
    );
    // Not started within the wait, this attempt is abandoned, so the job,
    // if it runs later, does nothing. Started, it is waited for: a job
    // that released the actor is always followed by the take.
    let Some(outcome) = submit_claimed(
        &inner.mailboxes,
        &inner.sockets,
        address,
        keep,
        MOVE_WAIT,
        &claim,
        move |state: &mut ActorState| {
            Box::pin(state.move_job(to, key, token, active_job, job_claim, job_keep))
        },
    )
    .await
    else {
        return (MoveEnd::Busy, closed);
    };
    drop(closing);
    let alarm = match outcome {
        MoveOut::Released { alarm } => alarm,
        MoveOut::Expiring => {
            tracing::warn!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), "move: the release is pending (retried in the background); the move is tried again later");
            return (MoveEnd::Busy, closed);
        }
        // Closed by the job: counted once, with the attempt's.
        MoveOut::Closing { closed: by_job } => {
            return (MoveEnd::Busy, closed.saturating_add(by_job));
        }
        MoveOut::Busy | MoveOut::NotHeld | MoveOut::Kept => return (MoveEnd::Busy, closed),
    };
    let (answer, asked) = cluster.take(target, address).await;
    let done = match &answer {
        TakeAnswer::Held => true,
        TakeAnswer::HeldBy(holder) => holder.as_str() == target,
        TakeAnswer::NoSuchActor | TakeAnswer::Failed(_) | TakeAnswer::Unavailable(_) => false,
    };
    if !done {
        // Events stop going to the target: the next one claims the actor
        // as usual (here, or wherever it lands).
        inner
            .moves
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(address);
    }
    // The stub goes either way. After a success the lease names the
    // target, so this node forwards to it.
    inner.mailboxes.hibernate(address);
    if done {
        cluster.snapshot_waits.forget(address);
    }
    match answer {
        TakeAnswer::Held => {}
        TakeAnswer::HeldBy(holder) if holder == target => {}
        TakeAnswer::HeldBy(holder) => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %holder, %target, "move: another node took the actor first");
            return (MoveEnd::Elsewhere, closed);
        }
        TakeAnswer::Unavailable(_) => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, ?answer, "move: the target asked to retry, or refused the handshake, for the take's whole time; tried again later");
            return (MoveEnd::Unavailable { asked }, closed);
        }
        TakeAnswer::NoSuchActor => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "move: the target found no such actor (deleted meanwhile)");
            return (MoveEnd::Gone, closed);
        }
        TakeAnswer::Failed(_) => {
            tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, ?answer, "move: the target did not take the actor; tried again later");
            return (MoveEnd::Refused { asked }, closed);
        }
    }
    inner
        .moves
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(address);
    if let Some(at) = alarm {
        inner.alarms.clear_if(address.clone(), at);
    }
    tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, "moved");
    (MoveEnd::Moved, closed)
}

#[cfg(test)]
mod close_wait_tests;

#[cfg(test)]
pub(super) mod closing_slot_tests;

#[cfg(test)]
mod claim_tests;

#[cfg(test)]
mod active_tests;

#[cfg(test)]
mod stay_tests;

#[cfg(test)]
mod withdrawn_tests;

#[cfg(test)]
mod lapse_tests;
