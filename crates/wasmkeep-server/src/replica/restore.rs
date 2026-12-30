//! Restoring an actor's database from the bucket: the plan, the bounded reads
//! and the limits they share, and the listings a restore uses.
//!
//! The reads and the listings are the replica's one reader and one lister
//! ([`bucket`]) under a restore's rules: [`bounded_get`] and
//! [`list_listed`].

use crate::metrics::{RestorePart, restore_part};

use super::*;
use crate::cluster::sealing::NotOpened;
use wasmkeep_storage::files::MadeWay;
use wasmkeep_storage::files::sidecar::Sidecar;

/// The encoded bytes of the segments a restore replays after its snapshot,
/// from the listing's sizes: what a batched hold counts toward a snapshot
/// by bytes when it is acquired again (ADR 0034, section 7).
pub(super) fn history_bytes(
    plan: &wasmkeep_cluster::replication::Plan,
    keys: &[String],
    sizes: &std::collections::HashMap<String, u64>,
) -> u64 {
    let wanted: std::collections::HashSet<SegmentId> = plan.segments.iter().copied().collect();
    keys.iter()
        .filter(|k| {
            Listing::from_keys([k.as_str()])
                .segments
                .first()
                .is_some_and(|s| wanted.contains(&s.id))
        })
        .map(|k| sizes.get(k).copied().unwrap_or(0))
        .fold(0, u64::saturating_add)
}

/// The keys of `plan`'s objects among those `listed`, in the order they are
/// applied.
pub(super) fn plan_keys(plan: &Plan, listed: &[String]) -> Result<Vec<String>, ReplicaError> {
    let mut keys = Vec::with_capacity(plan.segments.len() + 1);
    if let Some(id) = plan.snapshot {
        keys.push(snapshot_key(id));
    }
    if !plan.segments.is_empty() {
        let listed: std::collections::HashMap<SegmentId, &String> = listed
            .iter()
            .filter_map(|k| {
                let l = Listing::from_keys([k.as_str()]);
                l.segments.first().map(|s| (s.id, k))
            })
            .collect();
        for id in &plan.segments {
            let key = listed
                .get(id)
                .ok_or_else(|| ReplicaError::Restore(format!("segment {id:?} vanished")))?;
            keys.push((*key).clone());
        }
    }
    Ok(keys)
}

/// A restore's reads are bounded, so one request the bucket leaves hanging
/// cannot hold a takeover (one held a restore for 19.8 s in the
/// real-bucket soak, under the client's 30 s per-request timeout). A read
/// is given up when the bucket goes this long without answering: no
/// headers, no next chunk of a body, no next page of a listing. A segment
/// answered in 82 ms at the median and 1.7 s at worst next to the bucket;
/// the margin leaves the client's own retries on throttling some room. An
/// object's read is also given up once it has taken this long plus a
/// second per started megabyte of the object, from its request, however it
/// keeps moving (the 12-hour soak: a restore of 55 objects took 56 s, each
/// read slow and none silent for 5 s).
pub(super) const READ_IDLE: std::time::Duration = std::time::Duration::from_secs(5);
/// A restore reads up to this many objects ahead of the one it applies
/// (each on a task of its own), and up to [`READ_AHEAD_BYTES`] of them by
/// the listing's sizes: one slow route no longer makes a chain's reads add
/// up. Always at least one, however large.
pub(super) const READ_AHEAD: usize = 8;
pub(super) const READ_AHEAD_BYTES: u64 = 32 << 20;
/// One node's restores together read at most this many objects at once,
/// and hold at most [`RESTORE_READ_MIB`] of them: one kill starts a
/// takeover of every actor its node held, each restore reading ahead, and
/// before read-ahead each read one object at a time. A read waits for its
/// slot, then for its megabytes (by the listing's size, at least one, at
/// most all), before its time starts. Process-wide.
pub(super) const RESTORE_READS: usize = 32;
pub(super) const RESTORE_READ_MIB: u32 = 256;
/// The listed bytes of the restore reads under way on this node (permits
/// count whole megabytes; a read's time counts bytes). Each restore's own
/// part ([`OwnInFlight`]) changes under the same lock, so the two are
/// always read as one: a restore alone on the node sees exactly its own
/// bytes here.
pub(super) static RESTORE_READ_IN_FLIGHT: std::sync::Mutex<u64> = std::sync::Mutex::new(0);

/// One restore's part of [`RESTORE_READ_IN_FLIGHT`].
pub(super) type OwnInFlight = Arc<std::sync::atomic::AtomicU64>;

/// The bytes in flight on the node, and those of them that are `restore`'s.
fn in_flight(restore: &OwnInFlight) -> (u64, u64) {
    let node = RESTORE_READ_IN_FLIGHT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    (*node, restore.load(std::sync::atomic::Ordering::Relaxed))
}

/// Counts a read's bytes in [`RESTORE_READ_IN_FLIGHT`], and in its
/// restore's part of it, while it lives.
pub(super) struct InFlightBytes(u64, OwnInFlight);

impl InFlightBytes {
    pub(super) fn new(bytes: u64, restore: &OwnInFlight) -> Self {
        let mut node = RESTORE_READ_IN_FLIGHT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *node = node.saturating_add(bytes);
        restore.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        Self(bytes, Arc::clone(restore))
    }
}

impl Drop for InFlightBytes {
    fn drop(&mut self) {
        let mut node = RESTORE_READ_IN_FLIGHT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *node = node.saturating_sub(self.0);
        self.1
            .fetch_sub(self.0, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The started megabytes of `bytes`, saturating at `u32::MAX`: what the
/// per-megabyte time and permit allowances count.
pub(crate) fn started_mib(bytes: impl TryInto<u64>) -> u32 {
    u32::try_from(bytes.try_into().unwrap_or(u64::MAX).div_ceil(1 << 20)).unwrap_or(u32::MAX)
}

/// The limit of one try of a read: [`READ_IDLE`] plus a second per
/// started megabyte of `bytes`, the bytes read over the same link
/// alongside it, its own included.
fn read_limit(bytes: u64) -> std::time::Duration {
    let megabytes = started_mib(bytes);
    READ_IDLE.saturating_add(std::time::Duration::from_secs(1).saturating_mul(megabytes))
}

/// The time one read has, shared by the read ([`bounded_get`]) and by the
/// restore that waits for it, so the two never disagree.
///
/// A try's limit is [`read_limit`] of the most bytes seen in flight
/// alongside it: what its restore had ahead when it was asked for, or the
/// node's bytes in flight if more, looked at when the read starts, at
/// every wait for the body, and when its restore looks at its deadline.
/// Those bytes are either its own restore's or other restores'. The limit
/// the same try would have with no other restore on the node is
/// [`read_limit`] of the most of its own restore's bytes seen; the
/// difference, whole seconds, is what the other restores' bytes added:
/// the read's *lift*. It is exactly zero for a restore alone on the node.
pub(super) struct ReadTime {
    /// Its restore's bytes in flight; `None` for a read outside a restore,
    /// whose time counts `ahead` alone.
    restore: Option<OwnInFlight>,
    /// The most bytes seen in flight alongside it, and the most of its own
    /// restore's: never under `ahead`, the listed bytes its restore was
    /// reading ahead when it was asked for, its own included.
    all: std::sync::atomic::AtomicU64,
    own: std::sync::atomic::AtomicU64,
    /// The lifts of the tries that ended, in ms.
    ended: std::sync::atomic::AtomicU64,
}

impl ReadTime {
    pub(super) fn new(ahead: u64, restore: Option<OwnInFlight>) -> Self {
        Self {
            restore,
            all: ahead.into(),
            own: ahead.into(),
            ended: 0.into(),
        }
    }

    /// Looks at the bytes in flight now: the current try's limit, and its
    /// lift.
    pub(super) fn look(&self) -> (std::time::Duration, std::time::Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        let (node, own) = self.restore.as_ref().map_or((0, 0), in_flight);
        let all = self.all.fetch_max(node, Relaxed).max(node);
        let own = self.own.fetch_max(own, Relaxed).max(own);
        let limit = read_limit(all);
        (limit, limit.saturating_sub(read_limit(own)))
    }

    /// A try ended and another follows: its lift stays counted.
    pub(super) fn next_try(&self) {
        let lift = u64::try_from(self.look().1.as_millis()).unwrap_or(u64::MAX);
        self.ended
            .fetch_add(lift, std::sync::atomic::Ordering::Relaxed);
    }

    /// The lifts of its tries so far, the current one included.
    pub(super) fn lifted(&self) -> std::time::Duration {
        let ended = self.ended.load(std::sync::atomic::Ordering::Relaxed);
        std::time::Duration::from_millis(ended).saturating_add(self.look().1)
    }
}

/// A read's place under the node's limits on reads: one of
/// [`RESTORE_READS`], its megabytes of [`RESTORE_READ_MIB`], and its
/// bytes counted in flight. Held while the bucket is asked and answers,
/// and given up for the pause before a resend ([`READ_PAUSE`]): a read
/// that only waits keeps no other restore's read waiting, and its bytes,
/// which nobody is reading, add nothing to the other reads' limits. A
/// read keeps nothing of a failed try's answer while it is without its
/// megabytes, which are what bounds the memory of the node's reads.
pub(super) struct Turn {
    /// The app reading (`tenant/app`), for its share of the limits.
    app: Arc<str>,
    megabytes: u32,
    counted: u64,
    restore: OwnInFlight,
    /// Whether the read has its place, for the restore that waits for
    /// it: waiting for a place is not the restore's time.
    has: tokio::sync::watch::Sender<bool>,
    /// Its app's shares of the slots and megabytes (taken first, given
    /// back last), the slot, the megabytes, and its bytes in flight.
    #[allow(clippy::type_complexity)]
    held: Option<(
        crate::shares::SharePermit,
        crate::shares::SharePermit,
        tokio::sync::SemaphorePermit<'static>,
        tokio::sync::SemaphorePermit<'static>,
        InFlightBytes,
    )>,
}

impl Turn {
    /// The place of a read of `size` listed bytes, not taken yet.
    pub(super) fn new(
        size: u64,
        restore: OwnInFlight,
        has: tokio::sync::watch::Sender<bool>,
        app: Arc<str>,
    ) -> Self {
        // One read takes at most a read-ahead's worth: a larger object
        // would take the whole budget, and the fair semaphore would hold
        // every other restore behind it. Its bytes are counted as its
        // permits are, or one large object would lift every read's limit
        // past any bound.
        Self {
            app,
            megabytes: started_mib(size).clamp(1, RESTORE_READ_ONE_MIB),
            counted: size.min(u64::from(RESTORE_READ_ONE_MIB) << 20),
            restore,
            has,
            held: None,
        }
    }

    /// Waits for its place: a slot, then its megabytes.
    pub(super) async fn take(&mut self) -> Result<(), ReplicaError> {
        self.has.send_replace(false);
        // Its app's shares first (ADR 0038, section 8): an app that fills
        // its own never keeps another's read from its slots.
        let slot_share = RESTORE_SLOT_SHARES.acquire(&self.app, 1).await;
        let bytes_share = RESTORE_BYTE_SHARES
            .acquire(&self.app, u64::from(self.megabytes))
            .await;
        // Never closed: a failed acquire would be a bug.
        let (Ok(slot), Ok(bytes)) = (
            RESTORE_READ_SLOTS.acquire().await,
            RESTORE_READ_BYTES.acquire_many(self.megabytes).await,
        ) else {
            return Err(ReplicaError::Local("restore read limit closed".into()));
        };
        // Its time counts every byte read alongside it on this node,
        // other restores' included, as it is while the read lasts (reads
        // that join later count too).
        let counted = InFlightBytes::new(self.counted, &self.restore);
        self.held = Some((slot_share, bytes_share, slot, bytes, counted));
        self.has.send_replace(true);
        Ok(())
    }

    /// Pauses for `pause` without its place, then waits for one again.
    /// The pause is the restore's time, as the failed try was; the wait
    /// for a place after it is not, as the first was not.
    async fn pause(&mut self, pause: std::time::Duration) -> Result<(), ReplicaError> {
        self.held = None;
        #[cfg(test)]
        let paused = PAUSE_GATE.enter();
        tokio::time::sleep(pause).await;
        #[cfg(test)]
        {
            PAUSE_GATE.passed().await;
            drop(paused);
        }
        self.take().await
    }
}

/// The reads pausing without their place ([`Turn::pause`]), and a gate a
/// test closes to hold them there past their pause: a test that acts
/// while reads pause does not race the pause's timer. Process-wide, as
/// the limits are; nextest runs each test in a process of its own.
#[cfg(test)]
pub(super) struct PauseGate {
    pausing: std::sync::atomic::AtomicUsize,
    closed: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
pub(super) static PAUSE_GATE: PauseGate = PauseGate {
    pausing: std::sync::atomic::AtomicUsize::new(0),
    closed: std::sync::atomic::AtomicBool::new(false),
};

#[cfg(test)]
impl PauseGate {
    /// Holds reads that end their pause until [`PauseGate::open`].
    pub(super) fn close(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn open(&self) {
        self.closed
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// The reads pausing (or held at the gate) now.
    pub(super) fn pausing(&self) -> usize {
        self.pausing.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A read pausing until the guard is dropped (its pause over, or the
    /// read cancelled).
    fn enter(&'static self) -> impl Drop {
        struct Paused(&'static PauseGate);
        impl Drop for Paused {
            fn drop(&mut self) {
                self.0
                    .pausing
                    .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        self.pausing
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Paused(self)
    }

    async fn passed(&self) {
        while self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

/// The most of [`RESTORE_READ_MIB`] one read takes, however large its object.
const RESTORE_READ_ONE_MIB: u32 = (READ_AHEAD_BYTES >> 20) as u32;
pub(super) static RESTORE_READ_SLOTS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(RESTORE_READS);
pub(super) static RESTORE_READ_BYTES: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(RESTORE_READ_MIB as usize);
/// [`RESTORE_READ_SLOTS`] and [`RESTORE_READ_BYTES`] divided between the
/// apps a process serves (ADR 0038, section 8), checked before them.
pub(crate) static RESTORE_SLOT_SHARES: std::sync::LazyLock<Arc<crate::shares::Shares>> =
    std::sync::LazyLock::new(|| Arc::new(crate::shares::Shares::new(RESTORE_READS as u64)));
pub(crate) static RESTORE_BYTE_SHARES: std::sync::LazyLock<Arc<crate::shares::Shares>> =
    std::sync::LazyLock::new(|| Arc::new(crate::shares::Shares::new(u64::from(RESTORE_READ_MIB))));
/// Attempts per read before the restore fails (the next event restores
/// again, from a fresh listing).
pub(super) const READ_ATTEMPTS: u32 = 3;

/// A read the bucket refuses with an error a resend may get past (a 5xx
/// or a reset connection once the client's own retries are spent, a body
/// cut half-way) is sent again after this pause, doubled each time, and
/// counts among the read's [`READ_ATTEMPTS`]: a GET changes nothing, so
/// sending it again is always safe. The read gives up its place under
/// the node's limits on reads while it pauses ([`Turn`]). Without a
/// resend one such answer among a chain's reads failed the whole restore
/// and the event that woke the actor.
pub(super) const READ_PAUSE: std::time::Duration = std::time::Duration::from_millis(500);

/// A restore's reads together (every object, every resend) end within
/// one deadline, as an upload does: each read above is bounded, but a
/// chain of reads that each stay under their limit added up without one
/// (three tries of 5 s or more per object), while every caller of the
/// actor waited behind it.
///
/// The rule. A restore has a time *allowed*, sized from what it restores
/// ([`restore_time`]):
///
/// - this much whatever is restored: six [`READ_IDLE`]s, 30 s, the wait
///   of a caller whose wait is bounded at all (`wall_per_event`,
///   `FORWARD_TIMEOUT`). Restores of up to 63 segments took 1 to 6 s next
///   to a real bucket, and 17.5 s at worst with 19 of them sharing the
///   node (`docs/benchmarks.md`);
/// - [`RESTORE_PER_MIB`] per started megabyte of the objects' listed
///   sizes, the rate below which a single read is given up as too slow
///   when nothing is read alongside it: a database of 1 GiB has 17
///   minutes more;
/// - [`RESTORE_PER_AHEAD`] per [`READ_AHEAD`] objects, for a chain grown
///   long because its periodic snapshots failed: eight reads side by
///   side, each answered in 82 ms at the median and 1.7 s at worst next
///   to the bucket.
///
/// Against it counts the time the restore waits for the bucket to give
/// it the object it applies next, less, for each object, that read's
/// lift ([`ReadTime`]): the seconds the bytes of *other* restores in
/// flight on the node added to the limits of its tries, and never more
/// than the restore waited for that object. The restore is ended when
/// what counts passes what is allowed.
///
/// The lift is why the allowed time can be sized from the restore's own
/// bytes while a read's limit counts every byte in flight on the node
/// (a second per megabyte, up to [`RESTORE_READ_MIB`]): after a kill one
/// node restores every actor it takes over at once over one link, and 32
/// actors of 8 MiB each then give every read 261 s where each restore is
/// allowed 39 s. Without the lift every one of them was ended at 39 s
/// with each read inside its limit, nothing was kept, and the callers
/// that tried again met the same end together. With it, what a read
/// takes past the limit it would have with no other restore on the node
/// is never counted: the time counted for an object is at most what its
/// tries are allowed alone (three of [`READ_IDLE`] plus a second per
/// megabyte of the restore's own bytes ahead, and the pauses), so other
/// restores' bytes never end a restore. A restore alone on the node has
/// no lift at all, and slow reads that add up end it as before.
///
/// The worst case. Bytes in flight on the node never pass
/// [`RESTORE_READ_MIB`] megabytes (a read counts for at most
/// [`RESTORE_READ_ONE_MIB`], as its permits do), so a try's lift is at
/// most 256 s and an object's, three tries, 768 s. The waits that count
/// (for the bucket to give the next object, the read having its place)
/// therefore end within the allowed time plus 768 s per object read:
/// reached only while other restores keep 256 MiB in flight and every
/// one of its reads uses three tries to the end of their lifted limits.
/// That is no more than the reads' own bounds give, which is what bounded
/// such a restore before there was a deadline; on a node restoring
/// nothing else it is the allowed time exactly. A bucket that never
/// answers ends a restore sooner than either: a read is given up after
/// three silences of [`READ_IDLE`], 15 s, whatever is in flight.
///
/// Not counted at all, since nothing above sizes it:
///
/// - the listing, whose length is not known before it ends: it keeps
///   its own rule ([`list_with`]: given up when no key comes for
///   [`READ_IDLE`], never while pages keep coming), so its time follows
///   the pages listed;
/// - the time a read waits for the node's shared limit on reads
///   ([`RESTORE_READS`], [`RESTORE_READ_MIB`]) before it is even asked
///   for, as it is not in a read's own time, or waits for it again after
///   the pause before a resend ([`Turn`]; the pause itself counts). The
///   queue always moves, since every read holding a place in it is
///   bounded; while it lasts, the deadline does not bound what a caller
///   waits;
/// - checking the local file, creating the file the database is built
///   in, applying an object to it or putting the finished database in
///   place: local work, sized by the database and not by the compressed
///   bytes read, and never cut. The reads ahead go on meanwhile.
pub(crate) const RESTORE_BUDGET: std::time::Duration = READ_IDLE.saturating_mul(6);
pub(super) const RESTORE_PER_MIB: std::time::Duration = std::time::Duration::from_secs(1);
pub(super) const RESTORE_PER_AHEAD: std::time::Duration = std::time::Duration::from_secs(1);

/// The time a restore's reads are allowed, counted from `budget`: see
/// [`RESTORE_BUDGET`].
pub(super) fn restore_time(
    budget: std::time::Duration,
    objects: usize,
    bytes: u64,
) -> std::time::Duration {
    let megabytes = started_mib(bytes);
    let rounds = u32::try_from(objects.div_ceil(READ_AHEAD)).unwrap_or(u32::MAX);
    budget
        .saturating_add(RESTORE_PER_MIB.saturating_mul(megabytes))
        .saturating_add(RESTORE_PER_AHEAD.saturating_mul(rounds))
}

/// How much longer than its history's reads a restore waits for the bucket
/// to say whether it holds the file being replaced
/// ([`Replica::checksum_after`]). Past it, the file is set aside.
const PROOF_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// How long discovery of a recorded head may take, all listings and
/// back-offs included (ADR 0035, section 3).
const DISCOVERY: std::time::Duration = std::time::Duration::from_secs(15);

/// A restore of an acquired actor ([`Replica::restore`]) that takes longer
/// than this ends with a WARN instead of an INFO line (issue #579). It is
/// one [`READ_IDLE`]: a small actor restores from a healthy bucket well
/// under a second, and an activation this long has spent a third of the
/// discovery deadline ([`DISCOVERY`]) and of a lease's ttl plus grace (15 s
/// at the defaults) acknowledging nothing. Judged when the restore ends:
/// nothing waits on it.
pub(crate) const SLOW_RESTORE: std::time::Duration = READ_IDLE;

/// A store id as logs print it.
pub(super) fn store_hex(store: &wasmkeep_cluster::recorded_head::StoreId) -> String {
    store.0.iter().map(|b| format!("{b:02x}")).collect()
}

/// The line [`Replica::restore`] starts with: the actor, the hold's
/// generation, where it restores from (the bucket, after the witness store
/// of a tail its record carries, if any) and the witness the record names
/// for this tenure.
fn log_restore_start(app: &str, address: &ActorAddress, generation: u64, lease: &LeaseView) {
    let peers = lease.peers();
    let witness = peers.as_ref().and_then(|p| p.witness.as_ref()).map_or_else(
        || "none".to_owned(),
        |w| format!("{}/{}", w.node.as_str(), store_hex(&w.store)),
    );
    let tail = peers
        .as_ref()
        .and_then(|p| p.tail.as_ref().filter(|_| !p.tail_resolved));
    let (app, actor) = (crate::logging::named(app), crate::logging::actor(address));
    let witness = crate::logging::text(witness);
    match tail {
        Some(tail) => {
            tracing::info!(app = %app, actor = %actor, generation, source = "witness store, then bucket", tail_witness = %crate::logging::text(tail.node.as_str()), tail_store = %store_hex(&tail.store), tail_generation = tail.generation, witness = %witness, "restoring the acquired actor before it serves")
        }
        None => {
            tracing::info!(app = %app, actor = %actor, generation, source = "bucket", witness = %witness, "restoring the acquired actor before it serves")
        }
    }
}

/// The line [`Replica::restore`] ends with, however it ends: its duration
/// and, restored, the head and the segments after its snapshot. A WARN
/// from [`SLOW_RESTORE`] on.
pub(super) fn log_restore_end(
    app: &str,
    address: &ActorAddress,
    generation: u64,
    restored: &Result<Replica, ReplicaError>,
    elapsed: std::time::Duration,
) {
    let (app, actor) = (crate::logging::named(app), crate::logging::actor(address));
    let slow = elapsed >= SLOW_RESTORE;
    match restored {
        Ok(replica) => {
            let (head, segments) = (replica.head, replica.since_snapshot);
            if slow {
                crate::traces::warn!(app = %app, actor = %actor, generation, head = ?head, segments, elapsed = ?elapsed, threshold = ?SLOW_RESTORE, "restored the acquired actor slowly: it acknowledged nothing meanwhile");
            } else {
                tracing::info!(app = %app, actor = %actor, generation, head = ?head, segments, elapsed = ?elapsed, "restored the acquired actor");
            }
        }
        Err(e) => {
            if slow {
                crate::traces::warn!(app = %app, actor = %actor, generation, error = %e, elapsed = ?elapsed, threshold = ?SLOW_RESTORE, "the acquired actor's restore ended without activating it, slowly");
            } else {
                tracing::info!(app = %app, actor = %actor, generation, error = %e, elapsed = ?elapsed, "the acquired actor's restore ended without activating it");
            }
        }
    }
}

/// A restore whose plan met an object that the app takes no more (ADR 0051, section 7):
/// in the clear once the app takes only encrypted ones, or under a data key below the
/// oldest accepted. `--finish` found none, so it came later: from a machine whose clock
/// stood still, or from somebody who may write to the bucket. It is not opened and never
/// deleted here. The restore plans without it if nothing acknowledged can be in it:
///
/// - what is left is one whole chain, and proves the recorded head, as any plan must;
/// - and what is left out is not past its end, unless the last holder recorded where its
///   acknowledged writes ended. After a crash the recorded head is the one of before, and
///   the last object there may hold a write that a client was told is kept.
#[derive(Default)]
pub(super) struct Without {
    /// All of them that the last listing showed, relative to the actor's folder.
    keys: Vec<String>,
}

impl Without {
    #[cfg(test)]
    pub(super) fn of(key: String) -> Self {
        Self { keys: vec![key] }
    }

    /// Takes them out of `listed`, each object looked at by its first bytes.
    async fn take_out(
        &mut self,
        cluster: &Cluster,
        listed: &mut Vec<(String, object_store::ObjectMeta)>,
    ) -> Result<(), ReplicaError> {
        use futures_util::{StreamExt as _, TryStreamExt as _};
        let sealing = cluster.sealing();
        let looks: Vec<_> = listed
            .iter()
            .map(|(key, meta)| async move {
                let look = sealing.takes_no_more(cluster.store.as_ref(), &meta.location, meta.size);
                match tokio::time::timeout(READ_IDLE, look).await {
                    Ok(Ok(no_more)) => Ok(no_more.then(|| key.clone())),
                    Ok(Err(e)) => Err(ReplicaError::Bucket(e.to_string())),
                    Err(_) => Err(ReplicaError::Bucket(format!("{key}: no answer"))),
                }
            })
            .collect();
        let looked = futures_util::stream::iter(looks).buffered(READ_AHEAD);
        let looked: Vec<Option<String>> = looked.try_collect().await?;
        self.keys = looked.into_iter().flatten().collect();
        listed.retain(|(key, _)| !self.keys.contains(key));
        Ok(())
    }

    /// Why an acknowledged write may be in what `plan` leaves out; `None`: it cannot, once
    /// the plan has proven `floor`.
    pub(super) fn may_be_needed(
        &self,
        plan: &Plan,
        floor: Option<&Requirement>,
    ) -> Option<&'static str> {
        let head = plan.head();
        if head == EMPTY {
            return Some("nothing else of its history is there");
        }
        let needed = wasmkeep_cluster::local_heads::may_be_needed(&self.positions(), head, floor);
        needed.then_some(
            "it is the last of its history, and the node that held the actor last did not record \
             where its acknowledged writes end. If what it holds may be lost, move it away once \
             it is copied: the actor then opens with the rest",
        )
    }

    fn positions(&self) -> Vec<SegmentId> {
        let left = Listing::from_keys(self.keys.iter().map(String::as_str));
        let segments = left.segments.iter().map(|s| s.id);
        segments.chain(left.snapshots.iter().copied()).collect()
    }

    /// Whether the segment at `floor` itself is left out. Not of a snapshot there: the
    /// segment may only not be listed yet.
    fn has(&self, floor: Option<&Requirement>) -> bool {
        let left = Listing::from_keys(self.keys.iter().map(String::as_str));
        floor.is_some_and(|floor| {
            left.segments.iter().any(|s| {
                matches!(floor.head, Position::Known { generation, txid, .. }
                    if (generation, txid) == (s.id.generation, s.id.txid))
            })
        })
    }

    /// Says what became of it.
    fn end(
        self,
        cluster: &Cluster,
        address: &ActorAddress,
        restored: Result<Replica, ReplicaError>,
    ) -> Result<Replica, ReplicaError> {
        let labels = cluster.sealing().labels();
        let (app, actor) = (crate::logging::app(address), crate::logging::actor(address));
        let left_out = &self.keys;
        if left_out.is_empty() {
            // Looked for in vain: something else is wrong.
            return restored;
        }
        let named = |key: &String| format!("{}/{key}", cluster.history_key(address));
        let mut objects: Vec<String> = left_out.iter().take(3).map(named).collect();
        if left_out.len() > objects.len() {
            objects.push(format!("{} more", left_out.len() - objects.len()));
        }
        let objects = objects.join(", ");
        match restored {
            Ok(replica) => {
                crate::metrics::left_out(labels, left_out.len() as u64);
                tracing::warn!(app = %app, actor = %actor, ?left_out, head = ?replica.head, "objects that the app takes no more were left out of an actor's restore: the rest is whole and has every acknowledged write. They stay where they are until a collection removes them; `wasmkeep cluster verify` names them");
                Ok(replica)
            }
            // What is missing may only not be listed yet: later, and no damage.
            Err(ReplicaError::Visibility(why)) => Err(ReplicaError::Visibility(format!(
                "{why}. Left out, since the app takes them no more: {objects}. If this lasts, one \
                 of them is needed: copy each to a safe place; a backup of the app has the actor \
                 as it was before"
            ))),
            Err(
                ReplicaError::Restore(why)
                | ReplicaError::MissingLink(why)
                | ReplicaError::TakenNoMore(why),
            ) => {
                tracing::error!(app = %app, actor = %actor, ?left_out, "an actor stays closed: an object that the app takes no more may hold an acknowledged write");
                Err(ReplicaError::Restore(format!(
                    "the app takes these objects no more, in the clear or under a retired data \
                     key, and one may hold an acknowledged write, so the actor stays closed: \
                     {objects}. Without them: {why}. First copy each to a safe place. A backup of \
                     the app has the actor as it was before"
                )))
            }
            Err(e) => Err(e),
        }
    }
}

/// What the ownership record says of the history, where it decides ([ADR 0068]).
///
/// [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md
#[derive(Debug, Default)]
pub(super) struct ByRecord {
    /// The gate is open.
    open: bool,
    /// The head it carries, with its stamp; `None` where the gate is shut, or it carries
    /// none.
    recorded: Option<Requirement>,
    /// How many objects the last listing showed that it leaves out.
    left_out: usize,
}

impl ByRecord {
    /// Takes them out of `listed`, before anything else looks at an object.
    fn take_out(&mut self, listed: &mut Vec<(String, object_store::ObjectMeta)>) {
        let keys = |listing: &Listing| {
            let segments = listing.segments.iter().map(segment_key);
            let snapshots = listing.snapshots.iter().map(|id| snapshot_key(*id));
            segments
                .chain(snapshots)
                .collect::<std::collections::HashSet<_>>()
        };
        let mut listing = Listing::from_keys(listed.iter().map(|(key, _)| key.as_str()));
        let mut gone = keys(&listing);
        self.left_out = ancestry::leave_out(&mut listing, self.recorded.as_ref());
        if self.left_out == 0 {
            return;
        }
        for kept in keys(&listing) {
            gone.remove(&kept);
        }
        listed.retain(|(key, _)| !gone.contains(key));
    }

    /// Says what was left out of a restore that ended well.
    fn end(&self, cluster: &Cluster, address: &ActorAddress, head: SegmentId) {
        if self.left_out == 0 {
            return;
        }
        crate::metrics::late_objects(cluster.sealing().labels(), self.left_out as u64);
        tracing::info!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(address), objects = self.left_out, ?head, "objects of earlier holds were left out of an actor's restore: they are not of the history that its ownership record names. Uploads that landed after their hold had ended, never acknowledged");
    }
}

/// The pauses between the at most ten listings of that discovery (ms).
const RELIST_MS: [u64; 9] = [100, 200, 400, 800, 1_600, 1_600, 1_600, 1_600, 1_600];

/// The listings of one discovery so far.
#[derive(Debug)]
pub(super) struct Listings {
    /// How many had another one after them.
    pub(super) attempt: usize,
    /// Whether every one showed a link missing: only all ten that the bound allows, each
    /// so, make it a corruption.
    pub(super) all_missing: bool,
}

impl Listings {
    /// None: at the begin, and once what the plan is made from changed. What those before
    /// showed was of another plan. The deadline stays.
    pub(super) const NONE: Self = Self {
        attempt: 0,
        all_missing: true,
    };

    pub(super) fn saw(&mut self, missing: bool) {
        self.all_missing &= missing;
    }

    /// The pause before the next one (ms); `None`: that was the tenth.
    pub(super) fn pause(&self) -> Option<u64> {
        RELIST_MS.get(self.attempt).copied()
    }
}

/// What a discovery that used all ten listings reports: a link every one
/// of them showed missing is a corruption (500); otherwise a retryable
/// refusal (503) (ADR 0035, S6).
fn gave_up(why: String, missing_link: bool) -> ReplicaError {
    if missing_link {
        ReplicaError::Restore(format!(
            "{why}, still after the discovery bound: the history is incomplete"
        ))
    } else {
        ReplicaError::Visibility(why)
    }
}

/// Whether the bucket holds anything for the actor: it was created (and
/// perhaps deleted since: a delete leaves an empty snapshot). One listing
/// request, read no further than its first key; no lease needed.
pub(crate) async fn exists_in_bucket(
    cluster: &Cluster,
    address: &ActorAddress,
) -> Result<bool, ReplicaError> {
    use futures_util::TryStreamExt;
    let prefix = cluster.history_key(address);
    let base = StorePath::from(prefix);
    let mut listing = cluster.store.list(Some(&base));
    listing
        .try_next()
        .await
        .map(|first| first.is_some())
        .map_err(|e| ReplicaError::Bucket(e.to_string()))
}

/// The highest generation `address`'s keys in the bucket carry (its
/// segments, their parents and its snapshots; 0 for none): an actor's
/// first ownership record goes above it (ADR 0020, section 6).
pub(crate) async fn highest_generation_in_bucket(
    cluster: &Cluster,
    address: &ActorAddress,
) -> Result<u64, ReplicaError> {
    let prefix = format!("{}/", cluster.history_key(address));
    let keys = list_with(&cluster.store, &prefix, Some(READ_IDLE)).await?;
    Ok(Listing::from_keys(keys.iter().map(String::as_str)).highest_generation())
}

/// Removes a file when dropped, unless taken out first.
struct RemoveOnDrop(Option<PathBuf>);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// The largest object read whole for that answer, in an app that may be
/// encrypted: one that takes longer than [`PROOF_WAIT`] is downloaded for
/// nothing, at every return.
const PROOF_WHOLE_MAX: u64 = 8 << 20;

/// Whether the bucket is asked for the checksum an object of `size` bytes
/// ends with: `whole`, only if it is small enough to be read whole.
pub(super) fn worth_asking(whole: bool, size: u64) -> bool {
    !whole || size <= PROOF_WHOLE_MAX
}

/// The object at the position the file a restore replaces claims to be at
/// ([`Replica::claimed_below`]).
struct Claimed {
    at: SegmentId,
    key: String,
    /// Its listed size.
    size: u64,
}

/// An object of a restore, in the order they are applied.
enum Next {
    /// Its read in flight.
    Asked(Reading),
    /// Read early, with its room until it was applied.
    Kept(String, super::early::Kept),
}

/// A restore's read in flight.
struct Reading {
    key: String,
    /// Its listed size.
    size: u64,
    /// Whether it has its place under the node's limits on reads
    /// ([`Turn`]).
    has_turn: tokio::sync::watch::Receiver<bool>,
    /// Its time, as the read counts it.
    time: Arc<ReadTime>,
    task: AbortOnDrop<Result<bytes::Bytes, ReplicaError>>,
}

/// A task aborted when dropped (a restore that ends early, or is cut).
#[derive(Debug)]
pub(super) struct AbortOnDrop<T>(pub(super) tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Reads one object for a restore, giving up an attempt when the bucket
/// is silent for [`READ_IDLE`] (no headers, or no next chunk), up to
/// [`READ_ATTEMPTS`] times. An attempt given up is dropped whole: nothing
/// of it is applied, and the next attempt reads the object again. An
/// attempt the bucket refuses, or whose body breaks, is sent again too,
/// after a pause ([`READ_PAUSE`]) during which `turn`, the read's place
/// under the node's limits, is given up, unless no resend would change the
/// answer ([`definite`]: the object is gone, say, collected since the
/// listing, and the next restore lists again). Objects
/// larger than `max_object` are refused before their body is read.
/// An attempt is also given up once it has taken [`READ_IDLE`] plus a
/// second per started megabyte of the bytes read over the same link
/// alongside it, this object's included: the most `time` has seen,
/// looked at again at every wait, so a read served last among them still
/// has its time ([`ReadTime`]). `listed` is the size
/// the listing gave: an object of another size is not the one the plan
/// names, and is refused before its body is read (the read-ahead's memory
/// bound counts listed sizes). A body is as long as its answer declared:
/// one that ends short of it, or goes past it (no more of it is read
/// then), is an attempt given up, sent again at once: a broken transfer,
/// not a history that cannot be restored.
///
/// These are a restore's rules ([`RestoreRead`]) for the replica's one
/// reader ([`bucket::read`]); the request is unconditional.
pub(super) async fn bounded_get(
    store: &Arc<dyn ObjectStore>,
    location: &StorePath,
    max_object: u64,
    cap: u64,
    listed: Option<u64>,
    time: &ReadTime,
    turn: Option<&mut Turn>,
) -> Result<bytes::Bytes, ReplicaError> {
    let rules = RestoreRead {
        location,
        max_object,
        cap,
        listed,
        time,
        turn,
        expected: false,
        shown: None,
        pause: READ_PAUSE,
        last: String::new(),
    };
    bucket::read(store.as_ref(), location, rules).await
}

/// Reads the object at `location` that a listing showed as `listed`, before its
/// actor is taken over ([`super::early`]): [`bounded_get`] of that size, ended
/// also if the answer says that the object was modified at another second, or gives
/// another `ETag`, or none: what is kept under the listing's names is what it named.
pub(super) async fn early_get(
    store: &Arc<dyn ObjectStore>,
    location: &StorePath,
    listed: &object_store::ObjectMeta,
    time: &ReadTime,
) -> Result<bytes::Bytes, ReplicaError> {
    let rules = RestoreRead {
        location,
        max_object: listed.size,
        cap: listed.size,
        listed: Some(listed.size),
        time,
        turn: None,
        expected: false,
        shown: Some(listed),
        pause: READ_PAUSE,
        last: String::new(),
    };
    bucket::read(store.as_ref(), location, rules).await
}

/// Reads back the object at `location`, where an upload expects the
/// `len` bytes it sent: [`bounded_get`] for a read with no place under
/// the node's limits, whose time counts its own bytes alone, except that
/// a body longer than its answer declared ends the read
/// ([`ReplicaError::Restore`], as an object of another size does): more
/// bytes than the upload sent are not its bytes, however often they are
/// read.
pub(super) async fn get_expected(
    store: &Arc<dyn ObjectStore>,
    location: &StorePath,
    len: u64,
) -> Result<bytes::Bytes, ReplicaError> {
    let time = ReadTime::new(len, None);
    let rules = RestoreRead {
        location,
        max_object: len,
        cap: len,
        listed: Some(len),
        time: &time,
        turn: None,
        expected: true,
        shown: None,
        pause: READ_PAUSE,
        last: String::new(),
    };
    bucket::read(store.as_ref(), location, rules).await
}

/// The `ETag` of an object, without the quotes that a listing or an answer may put
/// around it. `None`: it has none.
fn tag(meta: &object_store::ObjectMeta) -> Option<&str> {
    let tag = meta.e_tag.as_deref()?.trim_matches('"');
    (!tag.is_empty()).then_some(tag)
}

/// A restore's rules for a read ([`bounded_get`]).
struct RestoreRead<'a> {
    location: &'a StorePath,
    max_object: u64,
    cap: u64,
    listed: Option<u64>,
    time: &'a ReadTime,
    turn: Option<&'a mut Turn>,
    /// A read-back ([`get_expected`]): a body longer than declared ends
    /// the read.
    expected: bool,
    /// An early read ([`early_get`]): the object as the listing showed it.
    shown: Option<&'a object_store::ObjectMeta>,
    /// The pause before the next resend of a refused attempt: twice as
    /// long each time.
    pause: std::time::Duration,
    /// Why the last attempt failed.
    last: String,
}

impl bucket::ReadRules for RestoreRead<'_> {
    type Error = ReplicaError;

    fn options(&self) -> object_store::GetOptions {
        object_store::GetOptions::default()
    }

    fn next_try(&mut self) {
        self.time.next_try();
    }

    fn limit(&self) -> std::time::Duration {
        self.time.look().0
    }

    fn ends(&self, refusal: &object_store::Error, _: bucket::Phase) -> Option<ReplicaError> {
        definite(refusal).then(|| ReplicaError::Bucket(refusal.to_string()))
    }

    fn accept(&self, answered: &object_store::ObjectMeta) -> Result<(), ReplicaError> {
        let (location, size) = (self.location, answered.size);
        // A second is all that an answer's header says of the time.
        if self.shown.is_some_and(|shown| {
            shown.last_modified.timestamp() != answered.last_modified.timestamp()
                || tag(shown).is_none()
                || tag(shown) != tag(answered)
        }) {
            return Err(ReplicaError::Restore(format!(
                "{location}: not the object that was listed"
            )));
        }
        if let Some(listed) = self.listed
            && size != listed
        {
            return Err(ReplicaError::Restore(format!(
                "{location}: {size} bytes, where the listing said {listed}"
            )));
        }
        if size > self.max_object {
            return Err(ReplicaError::Restore(format!(
                "{location}: {size} bytes, more than a database under the {}-byte cap can need",
                self.cap
            )));
        }
        Ok(())
    }

    fn too_long(&self, size: u64) -> Option<ReplicaError> {
        self.expected.then(|| {
            ReplicaError::Restore(format!(
                "{}: a body longer than the {size} bytes it declared",
                self.location
            ))
        })
    }

    async fn failed(&mut self, fault: bucket::Fault, more: bool) -> Result<(), ReplicaError> {
        let location = self.location;
        self.last = match fault {
            // A failure a resend may get past: an attempt used, then a
            // pause, without its place under the node's limits on reads
            // if it has one ([`Turn`]).
            bucket::Fault::Refused(e) => {
                if more {
                    tracing::info!(object = %location, reason = %e, "a restore's read failed; sending it again");
                    match self.turn.as_deref_mut() {
                        Some(turn) => turn.pause(self.pause).await?,
                        None => tokio::time::sleep(self.pause).await,
                    }
                    self.pause = self.pause.saturating_mul(2);
                }
                e.to_string()
            }
            bucket::Fault::NoAnswer => {
                let last = format!("no answer within {READ_IDLE:?}");
                tracing::info!(object = %location, reason = %last, "a restore's read stalled; sending it again");
                last
            }
            bucket::Fault::Waited {
                read,
                size,
                limit,
                spent: true,
                ..
            } => {
                let last = format!("read too slowly ({read} of {size} bytes in {limit:?})");
                tracing::info!(object = %location, reason = %last, "a restore's read was too slow; sending it again");
                last
            }
            bucket::Fault::Waited { read, size, .. } => {
                let last = format!("body stalled after {read} of {size} bytes");
                tracing::info!(object = %location, reason = %last, "a restore's read stalled; sending it again");
                last
            }
            bucket::Fault::Short { read, size } => {
                let last = format!("body ended after {read} of {size} bytes");
                tracing::info!(object = %location, reason = %last, "a restore's read ended short; sending it again");
                last
            }
            bucket::Fault::Long { size } => {
                let last = format!("a body longer than the {size} bytes it declared");
                tracing::info!(object = %location, reason = %last, "a restore's read went past its size; sending it again");
                last
            }
        };
        Ok(())
    }

    fn gave_up(self) -> ReplicaError {
        let (location, last) = (self.location, self.last);
        tracing::warn!(object = %location, reason = %last, "a restore's read kept failing");
        ReplicaError::Bucket(format!("{location}: {last}, {READ_ATTEMPTS} times"))
    }
}

/// Keys under `prefix`, relative to it; with `idle`, giving up an attempt when the bucket is
/// silent that long (no next key: a page of up to 1,000 is one request),
/// up to [`READ_ATTEMPTS`] times. A long history lists slowly but is
/// never cut while pages keep coming.
pub(super) async fn list_with(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    idle: Option<std::time::Duration>,
) -> Result<Vec<String>, ReplicaError> {
    Ok(list_listed(store, prefix, idle)
        .await?
        .into_iter()
        .map(|(key, _)| key)
        .collect())
}

/// [`list_with`], with what the listing said of each object (its exact
/// location, its size, its last-modified time), in the order listed: the
/// replica's one lister ([`bucket::list`]) for those that hold or are
/// taking the actor's lease (a restore, the listing that seeds a first
/// generation, a collection pass), and for idle-sweep discovery. An empty
/// prefix names no actor and lists nothing: what a collection pass lists,
/// it may delete.
pub(crate) async fn list_listed(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    idle: Option<std::time::Duration>,
) -> Result<Vec<(String, object_store::ObjectMeta)>, ReplicaError> {
    if prefix.trim_end_matches('/').is_empty() {
        return Ok(Vec::new());
    }
    let limits = restore_limits(idle, None);
    let listed = bucket::list(store.as_ref(), prefix, limits).await;
    listed.map_err(|e| not_listed(prefix, e))
}

/// [`list_listed`] for a takeover and its restore, whose caller waits: the same
/// objects, a long history in parts side by side ([`bucket::list_history`]).
pub(super) async fn list_to_restore(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Vec<bucket::Listed>, ReplicaError> {
    if prefix.trim_end_matches('/').is_empty() {
        return Ok(Vec::new());
    }
    let limits = restore_limits(Some(READ_IDLE), None);
    let listed = bucket::list_history(store.as_ref(), prefix, limits).await;
    listed.map_err(|e| not_listed(prefix, e))
}

/// What a restore will most likely start from and replay, for reads that decide
/// nothing: every snapshot, and the segments from the newest owner's newest snapshot
/// on. Two requests, however long the history kept is. Each part refused past `max`
/// objects.
pub(super) async fn list_likely(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    max: usize,
) -> Result<Vec<bucket::Listed>, ReplicaError> {
    let limits = restore_limits(Some(READ_IDLE), Some(max));
    let snapshots = bucket::list(store.as_ref(), &format!("{prefix}snapshot/"), limits).await;
    let mut listed = snapshots.map_err(|e| not_listed(prefix, e))?;
    for (key, _) in &mut listed {
        key.insert_str(0, "snapshot/");
    }
    let keys: Vec<&str> = listed.iter().map(|(key, _)| key.as_str()).collect();
    let from = wasmkeep_cluster::listing::likely_start(&keys);
    let from = from.as_deref().unwrap_or("wal/");
    let segments = bucket::list_after(store.as_ref(), prefix, from, limits).await;
    listed.extend(segments.map_err(|e| not_listed(prefix, e))?);
    Ok(listed)
}

fn restore_limits(idle: Option<std::time::Duration>, max: Option<usize>) -> bucket::ListLimits {
    bucket::ListLimits {
        idle,
        max,
        log: true,
    }
}

fn not_listed(prefix: &str, e: bucket::ListError) -> ReplicaError {
    match e {
        bucket::ListError::Refused(e) => ReplicaError::Bucket(e.to_string()),
        bucket::ListError::Over(max) => {
            ReplicaError::Bucket(format!("{prefix}: more than {max} objects listed"))
        }
        bucket::ListError::Stalled { idle, attempts } => ReplicaError::Bucket(format!(
            "{prefix}: the listing stalled ({idle:?} without a key), {attempts} times"
        )),
    }
}

impl Replica {
    /// Prepares the actor's local database for generation `generation`:
    /// restores the bucket's current chain unless the local file is already
    /// at its head. The database must be closed.
    ///
    /// Its reads end within one deadline ([`RESTORE_BUDGET`]). The
    /// database is built beside the local file, so a restore that fails
    /// before it is complete (a read, the deadline, a history that cannot
    /// be restored, an error writing the file being built) leaves the
    /// local file and its sidecar as they were, and removes what it was
    /// building. A complete one is put in place in three local steps: the
    /// file that was there is cleared away with its sidecar (removed if it
    /// is an exact copy of a position of the history it replays from, such
    /// as an earlier holder's file of an actor that moved on, and set
    /// aside as `<db>.replaced.<n>` otherwise: [`on_history`],
    /// [`wasmkeep_storage::ActorFiles::make_way`]), the new file's sidecar
    /// is written, the new file is renamed in and the directory fsynced. A
    /// restore that fails in one of these (a local disk error) has
    /// changed the local files: the old file is gone or at
    /// `<db>.replaced.<n>`, and either no file is in place (a sidecar alone
    /// vouches for nothing) or the new one is, complete and vouched for by
    /// its sidecar, as after a restore that succeeded. The next restore
    /// starts again from a fresh listing and trusts a local file only as
    /// any restore does ([`Self::local_is_at`], [`on_history`]); with no
    /// file in place, the copy set aside before stays. A failed restore is
    /// counted in
    /// `wasmkeep_restore_failures_total`.
    ///
    /// Logged at INFO once when it starts (the actor, the hold's
    /// generation, where it restores from and the witness its record
    /// names) and once when it ends, however it ends, with its duration;
    /// the end is a WARN past [`SLOW_RESTORE`] (issue #579). Nothing is
    /// logged per object, and nothing changes what it reads or when.
    pub(crate) async fn restore(
        cluster: &Cluster,
        address: &ActorAddress,
        lease: LeaseView,
        generation: u64,
        db_path: PathBuf,
        max_db_bytes: u64,
    ) -> Result<Self, ReplicaError> {
        let started = std::time::Instant::now();
        log_restore_start(cluster.serves(), address, generation, &lease);
        let mut restored =
            Self::restore_activation(cluster, address, lease, generation, db_path, max_db_bytes)
                .await;
        // By the head as the bucket has it, before this hold writes.
        if let Ok(replica) = &mut restored
            && let Some(app) = cluster.restored_to.get()
            && !replica.needs_snapshot
            && app.left(replica.head.generation)
        {
            replica.put_back = Some(app.mark());
        }
        log_restore_end(
            cluster.serves(),
            address,
            generation,
            &restored,
            started.elapsed(),
        );
        if restored.is_ok() {
            restore_part(RestorePart::Whole, started);
        }
        restored
    }

    /// [`Self::restore`], unlogged.
    async fn restore_activation(
        cluster: &Cluster,
        address: &ActorAddress,
        lease: LeaseView,
        generation: u64,
        db_path: PathBuf,
        max_db_bytes: u64,
    ) -> Result<Self, ReplicaError> {
        // ADR 0035, section 3: the floor the hold inherited (an app that
        // writes the recorded-head format) must be proven by the selected
        // chain; a listing that does not show it is listed again, at most
        // ten times within the discovery deadline, then refused.
        let (floor, key) = lease.floor();
        // Asked once for the hold: its tail's resolution, its restore and whether it must be
        // anchored before it tells anything go by one answer.
        let read = match lease.may_be_of_an_open_gate() {
            true => cluster.history_by_record_now().await,
            false => cluster.history_by_record().await,
        };
        let mut by_record = match read {
            Ok(open) => {
                if open {
                    lease.goes_by_record();
                }
                ByRecord {
                    open,
                    recorded: floor.filter(|_| open),
                    left_out: 0,
                }
            }
            Err(why) => {
                crate::metrics::inc(&crate::metrics::METRICS.restore_failures);
                return Err(ReplicaError::Bucket(format!(
                    "whether the app's nodes go by the ownership record alone: {why}"
                )));
            }
        };
        // ADR 0046, rule 2: a tail the record carries is resolved first;
        // the restore must then list what the resolution saw.
        let resolving = std::time::Instant::now();
        let tail = lease
            .peers()
            .is_some_and(|p| p.tail.is_some() && !p.tail_resolved);
        let resolved = Self::resolve_tail(cluster, address, &lease, by_record.recorded).await;
        if tail {
            restore_part(RestorePart::Tail, resolving);
        }
        let reach = match resolved {
            Ok(reach) => reach,
            Err(e) => {
                if let (ReplicaError::Witness(_), Some(key)) = (&e, &key) {
                    cluster.pending.witness_wait(key);
                }
                crate::metrics::inc(&crate::metrics::METRICS.restore_failures);
                return Err(e);
            }
        };
        let deadline = tokio::time::Instant::now() + DISCOVERY;
        let mut listings = Listings::NONE;
        let started = std::time::Instant::now();
        // Once the plan met an object that the app takes no more, or could not be made:
        // what is left out of it since.
        let mut without: Option<Without> = None;
        let restored = loop {
            let tried = Self::restore_within(
                cluster,
                address,
                lease.clone(),
                generation,
                db_path.clone(),
                max_db_bytes,
                floor.as_ref(),
                reach,
                &mut by_record,
                without.as_mut(),
            )
            .await;
            listings.saw(matches!(tried, Err(ReplicaError::MissingLink(_))));
            match tried {
                // One was met; or such a one, which nobody read yet, may be why the plan
                // fails: a segment has no parent, or one of a hold in between hides the head.
                Err(
                    ReplicaError::TakenNoMore(_)
                    | ReplicaError::Visibility(_)
                    | ReplicaError::MissingLink(_),
                ) if without.is_none() && cluster.sealing().looks_first() => {
                    without = Some(Without::default());
                    listings = Listings::NONE;
                }
                Err(ReplicaError::Visibility(why) | ReplicaError::MissingLink(why))
                    if let Some(ms) = listings.pause() =>
                {
                    // The hold ended: late, whatever the listing showed.
                    if !lease.is_valid() {
                        break Err(ReplicaError::Late);
                    }
                    let pause = jittered(std::time::Duration::from_millis(ms));
                    // The deadline, spent before the ten listings: nothing
                    // proven either way, retryable.
                    if tokio::time::Instant::now() + pause >= deadline {
                        break Err(ReplicaError::Visibility(why));
                    }
                    listings.attempt += 1;
                    tokio::time::sleep(pause).await;
                }
                // The tenth listing.
                Err(ReplicaError::MissingLink(why)) => {
                    break Err(gave_up(why, listings.all_missing));
                }
                Err(ReplicaError::Visibility(why)) => break Err(ReplicaError::Visibility(why)),
                other => break other,
            }
        };
        let restored = match without {
            Some(without) => without.end(cluster, address, restored),
            None => restored,
        };
        if let (Err(ReplicaError::Visibility(why)), Some(key)) = (&restored, &key) {
            cluster.pending.refused(key);
            tracing::warn!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(address), generation, required = ?floor, attempts = listings.attempt + 1, elapsed = ?started.elapsed(), reason = %why, "refused to activate: the recorded head is not visible");
        }
        let restored = restored.and_then(|mut replica| {
            // The verified head goes into the hold cell, under its
            // lock and validity check, before activation (ADR 0035,
            // section 2): a hold that lapsed meanwhile is late.
            replica
                .lease
                .verify(replica.verified_head())
                .map_err(|_| ReplicaError::Late)?;
            // ADR 0046, rule 3: its tail resolved and its restore verified,
            // the hold's release drops the tail.
            if reach.is_some() {
                replica
                    .lease
                    .tail_resolved()
                    .map_err(|_| ReplicaError::Late)?;
                cluster.owner_tails.forget(address);
            }
            replica.must_anchor = by_record.open && replica.lease.must_anchor(replica.head);
            Ok(replica)
        });
        if let Ok(replica) = &restored {
            by_record.end(cluster, address, replica.head);
            if let Some(key) = &key {
                cluster.pending.clear_cooldown(key);
            }
        }
        if restored.is_err() {
            crate::metrics::inc(&crate::metrics::METRICS.restore_failures);
        }
        restored
    }

    // The two floors (ADR 0035's and the tail's reach, ADR 0046) are
    // judged at different points of the listing's proof.
    #[allow(clippy::too_many_arguments)]
    async fn restore_within(
        cluster: &Cluster,
        address: &ActorAddress,
        lease: LeaseView,
        generation: u64,
        db_path: PathBuf,
        max_db_bytes: u64,
        floor: Option<&Requirement>,
        reach: Option<wasmkeep_cluster::witness::Position>,
        by_record: &mut ByRecord,
        mut without: Option<&mut Without>,
    ) -> Result<Self, ReplicaError> {
        let store = Arc::clone(&cluster.store);
        let prefix = format!("{}/", cluster.history_key(address));
        let listing = std::time::Instant::now();
        let mut listed = list_to_restore(&store, &prefix).await?;
        restore_part(RestorePart::List, listing);
        // Before the look of an encrypted app: what is not of the history needs no key.
        by_record.take_out(&mut listed);
        if let Some(without) = without.as_deref_mut() {
            without.take_out(cluster, &mut listed).await?;
        }
        let keys: Vec<String> = listed.iter().map(|(k, _)| k.clone()).collect();
        let sizes: std::collections::HashMap<String, u64> = listed
            .iter()
            .map(|(key, meta)| (key.clone(), meta.size))
            .collect();
        let listing = Listing::from_keys(keys.iter().map(String::as_str));
        let plan = plan_restore(&listing).map_err(|e| match e {
            // ADR 0035, section 3: with a recorded floor to reach, a missing
            // link is a listing behind its writes, listed again; without
            // one, as before.
            wasmkeep_cluster::replication::PlanError::Missing { .. }
                if floor.is_some_and(|f| matches!(f.head, Position::Known { .. })) =>
            {
                ReplicaError::MissingLink(e.to_string())
            }
            // Once more without what the app takes no more ([`Without`]).
            wasmkeep_cluster::replication::PlanError::Missing { .. }
                if without.is_none() && cluster.sealing().looks_first() =>
            {
                ReplicaError::MissingLink(e.to_string())
            }
            e => ReplicaError::Restore(e.to_string()),
        })?;
        if let Some(without) = without.as_deref()
            && let Some(why) = without.may_be_needed(&plan, floor)
        {
            return Err(ReplicaError::Restore(why.into()));
        }
        // ADR 0046: a listing behind what the tail's resolution saw (its
        // uploads, or the head that covered it) is listed again.
        if let Some(top) = reach {
            let head = plan.head();
            let at = wasmkeep_cluster::witness::Position {
                generation: head.generation,
                txid: head.txid,
            };
            if !wasmkeep_cluster::takeover::reaches(at, top) {
                return Err(ReplicaError::Visibility(format!(
                    "the listing's chain ends at {head:?}, behind the witness's tail uploaded up \
                     to {top:?}"
                )));
            }
        }
        // ADR 0035, section 3: what the listing alone proves of the floor,
        // before any local file is used or changed.
        let chain: Vec<(SegmentId, Option<u64>)> = plan
            .snapshot
            .into_iter()
            .chain(plan.segments.iter().copied())
            .map(|id| (id, None))
            .collect();
        let mut structural = prove(floor, &chain);
        // Review M1: a snapshot above an exact floor hides it from the
        // plan; the listing proves descent if it shows the floor and the
        // links from the plan's base down to it. Or the holder that set the floor
        // collected it, and left a snapshot of its own past it. Nothing below the
        // base is replayed, so the later checks have no floor left to see.
        let mut floor = floor;
        if structural == Proof::Missing
            && let Some(base) = plan.snapshot
            && (linked_back(floor, base, &listing)
                || collected_by_its_holder(floor, base, &listing))
        {
            structural = Proof::Proven;
            floor = None;
        }
        if structural == Proof::Missing {
            // No later listing changes that.
            if without.as_deref().is_some_and(|without| without.has(floor)) {
                return Err(ReplicaError::Restore(
                    "the history does not reach the recorded end of the acknowledged writes".into(),
                ));
            }
            return Err(ReplicaError::Visibility(format!(
                "the listing's chain ends at {:?} and shows neither {:?} nor what was built on it",
                plan.head(),
                floor.map(|f| f.head)
            )));
        }
        let mut replica = Self {
            store,
            sealing: Arc::clone(cluster.sealing()),
            prefix,
            generation,
            lease,
            head: plan.head(),
            since_snapshot: plan.segments.len() as u64,
            address: address.clone(),
            app: Arc::from(cluster.serves()),
            snapshot_waits: Arc::clone(&cluster.snapshot_waits),
            periodic_flights: Arc::clone(&cluster.periodic_flights),
            snapshot_failures: 0,
            snapshot_retry_at: 0,
            snapshot_retry_after: tokio::time::Instant::now(),
            snapshot_retry_min: cluster.snapshot_retry_min,
            db_path,
            needs_snapshot: plan.head() == EMPTY,
            must_anchor: false,
            put_back: None,
            checksum: DbChecksum::default(),
            max_db_bytes,
            failed: None,
            in_flight: None,
            batched: batched::Uploads::default(),
            upload_idle: UPLOAD_IDLE,
            peer: None,
        };
        replica.batched.bytes_since_snapshot = history_bytes(&plan, &keys, &sizes);
        replica.resume_snapshot_wait();
        if plan.head() == EMPTY {
            // Nothing in the bucket yet: the local database (possibly from
            // before the node joined a cluster) becomes the first snapshot.
            // Once the app's upgrade floor is at 0.15, an empty history may
            // be a removed actor's (ADR 0054, section 4): a local file is
            // set aside, never adopted. A replicated database can lack its
            // sidecar (written without an fsync on every upload, and only
            // after it lands), so no file is told apart by it.
            replica.empty_history_set_aside(cluster).await?;
            return Ok(replica);
        }
        if let Some(sum) = replica.local_is_at(&plan).await {
            // The local file is at the chain's head: it proves an exact
            // floor only there (an earlier exact floor needs the replay).
            let at_head = vec![(plan.head(), Some(sum.value()))];
            let usable = match structural {
                Proof::NeedsReplay => match prove(floor, &at_head) {
                    Proof::Proven => true,
                    // A file changed outside replication proves nothing of
                    // the bucket (ADR 0035, S4): set aside, as the download
                    // installs its result; the replay judges the history.
                    Proof::Conflict => {
                        tracing::warn!(prefix = %crate::logging::text(&replica.prefix), head = ?plan.head(), "the local database at the recorded head has another checksum; downloading instead");
                        false
                    }
                    Proof::Missing | Proof::NeedsReplay => false,
                },
                _ => true,
            };
            if usable {
                tracing::debug!(prefix = %crate::logging::text(&replica.prefix), head = ?plan.head(), "local database is current");
                replica.checksum = sum;
                return Ok(replica);
            }
        }
        let below = replica.claimed_below(&plan, &listing, &sizes).await;
        let reading = std::time::Instant::now();
        replica.checksum = replica
            .download(&plan, &keys, &sizes, &listed, cluster, floor, below)
            .await?;
        restore_part(RestorePart::Read, reading);
        Ok(replica)
    }

    /// Over an empty history, with the app's upgrade floor at 0.15 or
    /// later (ADR 0054, section 4): any local database of the actor is set
    /// aside as a copy (`<name>.db.replaced.<n>`), so a node that held the
    /// actor before its delete never publishes its old file again after
    /// the record and history were removed. The floor is read only when a
    /// file is there; without an answer nothing is adopted or moved, and
    /// the restore is retried.
    async fn empty_history_set_aside(&self, cluster: &Cluster) -> Result<(), ReplicaError> {
        let path = self.db_path.clone();
        let there = {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                let files = wasmkeep_storage::ActorFiles::new(&path);
                [path.clone(), files.with(wasmkeep_storage::files::WAL)]
                    .iter()
                    .any(|p| std::fs::symlink_metadata(p).is_ok())
            })
            .await
            .map_err(|e| ReplicaError::Local(e.to_string()))?
        };
        if !there {
            return Ok(());
        }
        match cluster.reclaim_floor().await {
            Ok((false, _)) => Ok(()),
            Ok((true, _)) => {
                tokio::task::spawn_blocking(move || {
                    wasmkeep_storage::ActorFiles::new(&path).set_aside()
                })
                .await
                .map_err(|e| ReplicaError::Local(e.to_string()))?
                .map_err(|e| ReplicaError::Local(e.to_string()))?;
                tracing::info!(prefix = %crate::logging::text(&self.prefix), "set aside a local database over an empty history: the actor may have been removed (ADR 0054)");
                Ok(())
            }
            Err(why) => Err(ReplicaError::Bucket(format!(
                "reading the app's generation floor before using a local database over an empty history: {why}"
            ))),
        }
    }

    /// Whether the local file is exactly the plan's head: the sidecar names
    /// it, no WAL is pending, and the file's checksum matches.
    async fn local_is_at(&self, plan: &Plan) -> Option<DbChecksum> {
        let path = self.db_path.clone();
        let head = plan.head();
        tokio::task::spawn_blocking(move || {
            wasmkeep_storage::local_is_at(&path, head.generation, head.txid)
        })
        .await
        .ok()
        .flatten()
    }

    /// The position the local file claims, if this restore replays nothing
    /// of it although the history was built on it: it is below the snapshot
    /// the plan starts from, still listed, and the snapshot links back to it.
    /// That is where the file of nearly every actor that comes back is: one
    /// that slept after a write elsewhere has a snapshot at its head (ADR
    /// 0042). With the key of its object, which says the checksum the file
    /// must have. `None` too if that object is not [`worth_asking`].
    async fn claimed_below(
        &self,
        plan: &Plan,
        listing: &Listing,
        sizes: &std::collections::HashMap<String, u64>,
    ) -> Option<Claimed> {
        let base = plan.snapshot?;
        let path = self.db_path.clone();
        let at = tokio::task::spawn_blocking(move || {
            wasmkeep_storage::claimed(&wasmkeep_storage::ActorFiles::new(path))
        })
        .await
        .ok()??;
        let at = SegmentId {
            generation: at.generation,
            txid: at.txid,
        };
        if at.txid >= base.txid || !wasmkeep_cluster::local_heads::descends(base, at, listing) {
            return None;
        }
        // The first upload is a snapshot, with no segment.
        let key = match listing.segments.iter().find(|s| s.id == at) {
            Some(segment) => wasmkeep_cluster::replication::segment_key(segment),
            None if listing.snapshots.contains(&at) => snapshot_key(at),
            None => return None,
        };
        let size = *sizes.get(&key)?;
        worth_asking(self.sealing.on(), size).then_some(Claimed { at, key, size })
    }

    /// The database checksum after the object at `location`, as the object
    /// says it: its last bytes, or the whole object in an app that may be
    /// encrypted.
    async fn checksum_after(
        store: Arc<dyn ObjectStore>,
        (sealing, epoch): (Arc<crate::cluster::sealing::Sealing>, u64),
        address: ActorAddress,
        Claimed { at, key, size }: Claimed,
        location: StorePath,
        max_object: u64,
        mut turn: Turn,
    ) -> Result<u64, ReplicaError> {
        if !sealing.on() {
            let trailer = wasmkeep_storage::ltx::TRAILER_SIZE as u64;
            let range = size.saturating_sub(trailer)..size;
            let last = store
                .get_range(&location, range)
                .await
                .map_err(|e| ReplicaError::Bucket(e.to_string()))?;
            return last
                .first_chunk::<8>()
                .map(|post_apply| u64::from_be_bytes(*post_apply))
                .ok_or_else(|| ReplicaError::Restore(format!("{key}: cut short")));
        }
        turn.take().await?;
        let limit = max_object.saturating_add(crate::sealed::OVERHEAD as u64);
        let time = ReadTime::new(size, None);
        let bytes = bounded_get(
            &store,
            &location,
            limit,
            max_object,
            Some(size),
            &time,
            Some(&mut turn),
        )
        .await?;
        let name = || sealing.name_of(&address, &key);
        let opening = sealing
            .prepare(epoch, name, &location, &bytes, max_object)
            .await?;
        let snapshot = key.starts_with("snapshot/");
        tokio::task::spawn_blocking(move || {
            let (ltx, _) = opening.open(bytes)?;
            history::check_object(&ltx, at, snapshot)
                .map(|(_, after)| after)
                .map_err(|e| ReplicaError::Restore(format!("{key}: {e}")))
        })
        .await
        .map_err(|e| ReplicaError::Local(e.to_string()))?
    }

    // Keys from `list` are in the store's encoding and go through
    // `StorePath::from` again here, which is only right because segment and
    // snapshot keys contain nothing it escapes (`[0-9a-f-./]`).
    //
    // Applied one object at a time, in order, straight into the file, then
    // dropped; read up to [`READ_AHEAD`] objects and [`READ_AHEAD_BYTES`]
    // ahead (always at least one). Memory stays at the read-ahead's
    // compressed objects and one page, however long the chain or large the
    // database (a chain of highly compressible segments once decoded to
    // many times the database size).
    //
    // `listed` is the listing the plan was made from: the segment keys come
    // from it, not from a second listing.
    //
    // `below`: what the file this restore replaces claims to be
    // ([`Self::claimed_below`]), read alongside the last objects.
    #[allow(clippy::too_many_arguments)]
    async fn download(
        &mut self,
        plan: &Plan,
        listed: &[String],
        sizes: &std::collections::HashMap<String, u64>,
        metas: &[(String, object_store::ObjectMeta)],
        cluster: &Cluster,
        floor: Option<&Requirement>,
        mut below: Option<Claimed>,
    ) -> Result<DbChecksum, ReplicaError> {
        // Each object's position, and the database checksum after it once
        // applied: the replay's proof of an exact floor (ADR 0035).
        let mut chain: Vec<(SegmentId, Option<u64>)> = plan
            .snapshot
            .into_iter()
            .chain(plan.segments.iter().copied())
            .map(|id| (id, None))
            .collect();
        let mut applied_objects = 0usize;
        let keys = plan_keys(plan, listed)?;
        // What was read while the last owner was only suspected dead: each
        // object stands in for its read if this listing shows the very same
        // one, and decides nothing (ADR 0007, amendment of 2026-12-24).
        let mut early = cluster.early_reads.take(&self.address);
        let metas: std::collections::HashMap<&str, &object_store::ObjectMeta> = if early.is_some() {
            metas
                .iter()
                .map(|(key, meta)| (key.as_str(), meta))
                .collect()
        } else {
            std::collections::HashMap::new()
        };

        // The time its reads are allowed; the deadline is moved back,
        // below, by what does not count against it ([`RESTORE_BUDGET`]).
        let allowed = restore_time(
            cluster.restore_budget,
            keys.len(),
            keys.iter()
                .map(|key| sizes.get(key).copied().unwrap_or(0))
                .fold(0, u64::saturating_add),
        );
        let objects = keys.len();
        // What other restores' bytes added to its reads' limits, so far.
        let mut lifted = std::time::Duration::ZERO;
        let in_flight: OwnInFlight = Arc::default();

        let path = self.db_path.clone();
        let tmp = wasmkeep_storage::ActorFiles::new(&path).restore_file();
        // Removed on every way out but success (errors, a cancelled event).
        let mut cleanup = RemoveOnDrop(Some(tmp.clone()));
        // Twice the node's cap: the bound is against hostile chains, while
        // an honest database may exceed this node's cap (the cap lowered
        // since, a node configured differently, a pre-cluster database).
        let max = self.max_db_bytes.saturating_mul(2).max(64 * 1024);
        // An object larger than this cannot hold such a database: LTX adds
        // a few bytes per page to incompressible data.
        let max_object = max.saturating_add(max / 16).saturating_add(1 << 20);
        let mut restorer = {
            let (path, tmp) = (path.clone(), tmp.clone());
            tokio::task::spawn_blocking(move || {
                // A node that never ran this actor has no directory for it
                // yet. The actor made it durable up to the data directory
                // before the restore (`Storage::prepare_dir`); this only
                // covers callers that did not.
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir).map_err(|e| ReplicaError::Local(e.to_string()))?;
                }
                let _ = std::fs::remove_file(&tmp);
                wasmkeep_storage::wal::Restorer::create(&tmp, max)
                    .map_err(|e| ReplicaError::Restore(e.to_string()))
            })
            .await
            .map_err(|e| ReplicaError::Local(e.to_string()))??
        };
        // Its clock starts here, with its first read: creating the file
        // above is local work, not a wait for the bucket.
        let mut deadline = tokio::time::Instant::now() + allowed;
        // Asks the bucket for one object, `ahead` the bytes read ahead with it.
        let ask = |key: String, ahead: u64| {
            let listed = sizes.get(&key).copied();
            let size = listed.unwrap_or(0);
            let store = Arc::clone(&self.store);
            let location = StorePath::from(format!("{}{key}", self.prefix));
            // Its time counts every byte read alongside it.
            let time = Arc::new(ReadTime::new(ahead, Some(Arc::clone(&in_flight))));
            let (has, has_turn) = tokio::sync::watch::channel(false);
            let its_time = Arc::clone(&time);
            let mut turn = Turn::new(size, Arc::clone(&in_flight), has, Arc::clone(&self.app));
            let task = tokio::spawn(async move {
                turn.take().await?;
                let read = std::time::Instant::now();
                // A sealed one is that much longer than its LTX file,
                // which is held to the limit once it is known to be one.
                let got = bounded_get(
                    &store,
                    &location,
                    max_object.saturating_add(crate::sealed::OVERHEAD as u64),
                    max,
                    listed,
                    &its_time,
                    Some(&mut turn),
                )
                .await;
                crate::metrics::METRICS
                    .restore_read_seconds
                    .observe(read.elapsed());
                got
            });
            Reading {
                key,
                size,
                has_turn,
                time,
                task: AbortOnDrop(task),
            }
        };
        // The last segment of a chain is never one read early: no checksum
        // after it would tell that it is another one from the same state. It is
        // asked for now, while the early objects are applied.
        // It counts among the reads ahead from here on.
        let mut last = None;
        let mut ahead = 0u64;
        // Those of `reading`, and `last`, that are read from the bucket: what was
        // read early is counted where it is kept.
        let mut asked = 0usize;
        if let Some(early) = early.as_mut()
            && !plan.segments.is_empty()
            && let Some(key) = keys.last()
        {
            early.leave(key);
            ahead = sizes.get(key).copied().unwrap_or(0);
            asked = 1;
            last = Some(ask(key.clone(), ahead));
        }
        // Reads on tasks of their own, so they go on while an object is
        // applied; aborted if the restore ends early.
        let mut pending = keys.into_iter().peekable();
        let mut reading: std::collections::VecDeque<Next> = std::collections::VecDeque::new();
        let mut proof = None;
        loop {
            while let Some(key) = pending.peek() {
                let listed = sizes.get(key).copied();
                let size = listed.unwrap_or(0);
                if let Some(asked_first) = last.take_if(|last| last.key == *key) {
                    pending.next();
                    reading.push_back(Next::Asked(asked_first));
                    continue;
                }
                let there = metas
                    .get(key.as_str())
                    .filter(|meta| meta.size <= max_object)
                    .and_then(|meta| early.as_mut()?.take(key, meta));
                if let Some(kept) = there {
                    reading.push_back(Next::Kept(pending.next().unwrap_or_default(), kept));
                    continue;
                }
                // Always at least one, whatever its size and the last one's.
                if asked > 0
                    && !reading.is_empty()
                    && (asked >= READ_AHEAD || ahead.saturating_add(size) > READ_AHEAD_BYTES)
                {
                    break;
                }
                let key = pending.next().unwrap_or_default();
                ahead = ahead.saturating_add(size);
                asked += 1;
                reading.push_back(Next::Asked(ask(key, ahead)));
            }
            // Once every read of the history is asked for: it takes no place
            // before one of them, and is one of the reads ahead too. The last
            // turn of this loop has none under way, so it is always begun.
            // Only an app that may be encrypted has the object read whole.
            let whole = cluster.sealing().on();
            let room = |claimed: &mut Claimed| {
                let bytes = if whole { claimed.size } else { 0 };
                let ahead = ahead.saturating_add(bytes);
                asked == 0 || (asked < READ_AHEAD && ahead <= READ_AHEAD_BYTES)
            };
            if pending.peek().is_none()
                && let Some(claimed) = below.take_if(room)
            {
                let at = claimed.at;
                let (has, _) = tokio::sync::watch::channel(false);
                let turn = Turn::new(
                    claimed.size,
                    Arc::clone(&in_flight),
                    has,
                    Arc::clone(&self.app),
                );
                let location = StorePath::from(format!("{}{}", self.prefix, claimed.key));
                let read = Self::checksum_after(
                    Arc::clone(&self.store),
                    (Arc::clone(cluster.sealing()), cluster.lease_epoch()),
                    self.address.clone(),
                    claimed,
                    location,
                    max_object,
                    turn,
                );
                proof = Some((at, AbortOnDrop(tokio::spawn(read))));
            }
            let (key, bytes, kept) = match reading.pop_front() {
                None => break,
                Some(Next::Kept(key, mut kept)) => (key, kept.bytes(), Some(kept)),
                Some(Next::Asked(read)) => {
                    let Reading {
                        key,
                        size,
                        mut has_turn,
                        time,
                        mut task,
                    } = read;
                    // What it waits for this object, its read having its place.
                    let mut waited = std::time::Duration::ZERO;
                    asked = asked.saturating_sub(1);
                    // The read ended, or is about to: its place says no more.
                    let mut ended = false;
                    let read = loop {
                        // Waiting for the node's limit on reads is not the
                        // restore's time ([`RESTORE_BUDGET`]): before the read is
                        // asked for, or again after the pause before a resend
                        // ([`Turn`]). An error means the task ended, which the
                        // wait below reports.
                        if !ended {
                            let queued = tokio::time::Instant::now();
                            ended = has_turn.wait_for(|has| *has).await.is_err();
                            deadline += queued.elapsed();
                        }
                        // The deadline is looked at here only, waiting for the
                        // bucket: never while an object is applied or the file
                        // put in place (whose time is not counted either, below).
                        // What other restores' bytes have added to this read's
                        // limits does not count: looked at again when the time is
                        // up, as it grows while the read lasts. The reads still
                        // under way are aborted as `reading` is dropped.
                        let since = tokio::time::Instant::now();
                        let until = deadline + time.lifted();
                        let lost = async { has_turn.wait_for(|has| !*has).await.is_err() };
                        let read = tokio::select! {
                            biased;
                            read = &mut task.0 => Some(read),
                            over = lost, if !ended => {
                                ended = over;
                                None
                            }
                            () = tokio::time::sleep_until(until) => None,
                        };
                        waited = waited.saturating_add(since.elapsed());
                        if let Some(read) = read {
                            break read;
                        }
                        if deadline + time.lifted() <= tokio::time::Instant::now() {
                            let lifted = lifted.saturating_add(time.lifted());
                            tracing::warn!(prefix = %crate::logging::text(&self.prefix), object = %key, ?allowed, ?lifted, objects, "a restore ran out of time");
                            return Err(ReplicaError::Bucket(format!(
                                "{}: the restore ran out of time ({allowed:?} for {objects} objects, {lifted:?} for other restores' reads) reading {key}",
                                self.prefix
                            )));
                        }
                    };
                    // Never more than it waited for this object: a read that
                    // was quick leaves nothing for the next ones.
                    let lift = time.lifted().min(waited);
                    deadline += lift;
                    lifted = lifted.saturating_add(lift);
                    let bytes = read.map_err(|e| ReplicaError::Local(e.to_string()))??;
                    ahead = ahead.saturating_sub(size);
                    (key, bytes, None)
                }
            };
            let applying = tokio::time::Instant::now();
            // Opened as the object this actor's plan asks for, whatever answered
            // (ADR 0051). Only a sealed object may have to wait for the bucket
            // here, for a key.
            let path = StorePath::from(format!("{}{key}", self.prefix));
            let sealing = cluster.sealing();
            let name = || sealing.name_of(&self.address, &key);
            let opening = sealing
                .prepare(cluster.lease_epoch(), name, &path, &bytes, max_object)
                .await
                .map_err(|e| match e {
                    NotOpened::TakenNoMore(why) => ReplicaError::TakenNoMore(why),
                    e => e.into(),
                })?;
            let number = opening.number();
            let applied = tokio::task::spawn_blocking(move || {
                let (ltx, put_back) = opening.open(bytes)?;
                if put_back {
                    return Ok((restorer, true));
                }
                restorer
                    .apply(&ltx)
                    .map(|()| (restorer, false))
                    .map_err(|e| ReplicaError::Restore(format!("{key}: {e}")))
            })
            .await
            .map_err(|e| ReplicaError::Local(e.to_string()))?;
            let (applied, put_back) = applied?;
            if put_back {
                return Err(sealing.put_back(&path, number).into());
            }
            restorer = applied;
            if let Some(slot) = chain.get_mut(applied_objects) {
                slot.1 = Some(restorer.checksum().value());
            }
            applied_objects += 1;
            deadline += applying.elapsed();
            // Its bytes are in the file: now its room is free.
            drop(kept);
        }
        // Proven before anything is installed: a replay that does not
        // reach the floor is discarded.
        match prove(floor, &chain) {
            Proof::Proven => {}
            Proof::Conflict => {
                return Err(ReplicaError::Restore(
                    "the history at the recorded head has another checksum".into(),
                ));
            }
            Proof::Missing | Proof::NeedsReplay => {
                return Err(ReplicaError::Visibility(
                    "the replayed chain does not reach the recorded head".into(),
                ));
            }
        }
        // Of the replaced file only: without an answer it is set aside.
        if let Some((at, mut read)) = proof {
            match tokio::time::timeout(PROOF_WAIT, &mut read.0).await {
                Ok(Ok(Ok(sum))) => chain.push((at, Some(sum))),
                Ok(Ok(Err(e))) => {
                    tracing::info!(prefix = %crate::logging::text(&self.prefix), ?at, error = %e, "the bucket did not say whether it holds the local file being replaced")
                }
                Ok(Err(_)) | Err(_) => {
                    tracing::info!(prefix = %crate::logging::text(&self.prefix), ?at, "the bucket did not say in time whether it holds the local file being replaced")
                }
            }
        }
        let head = plan.head();
        let (sum, made_way) = tokio::task::spawn_blocking(move || {
            let sum = restorer
                .finish()
                .map_err(|e| ReplicaError::Restore(e.to_string()))?;
            let made_way = wasmkeep_storage::ActorFiles::new(&path)
                .make_way(|at| on_history(&chain, at))
                .map_err(|e| ReplicaError::Local(e.to_string()))?;
            // The sidecar first, fsynced: a crash before the rename leaves
            // no file for it to vouch for, and one after leaves the new
            // file vouched for (an exact copy of the history), which the
            // next restore can remove rather than keep as a copy.
            write_sidecar(&path, head, sum, super::AckedBy::Bucket, true)?;
            std::fs::rename(&tmp, &path).map_err(|e| ReplicaError::Local(e.to_string()))?;
            wasmkeep_storage::files::sync_parent(&path)
                .map_err(|e| ReplicaError::Local(e.to_string()))?;
            Ok::<_, ReplicaError>((sum, made_way))
        })
        .await
        .map_err(|e| ReplicaError::Local(e.to_string()))??;
        cleanup.0 = None; // renamed into place
        match made_way {
            MadeWay::Nothing => {}
            MadeWay::Removed => {
                tracing::info!(prefix = %crate::logging::text(&self.prefix), "removed an earlier copy of the bucket's history from local disk")
            }
            MadeWay::SetAside => {
                tracing::info!(prefix = %crate::logging::text(&self.prefix), file = %self.db_path.display(), "set aside the local database it replaced, as it may hold data the bucket does not: beside it, its name ending in .replaced and a number")
            }
        }
        tracing::info!(prefix = %crate::logging::text(&self.prefix), head = ?plan.head(), segments = plan.segments.len(), "restored from the bucket");
        Ok(sum)
    }
}

/// Whether the bucket's history, as `chain` (the position of each object
/// replayed, and of the one [`Replica::claimed_below`] found below them, and
/// the database checksum after it), holds the position a local file's
/// sidecar records, with the same checksum: the file then holds nothing the
/// bucket does not hold, so a restore removes it rather than setting it
/// aside. A position that is only lower than the chain's proves nothing (a
/// bucket restored from an earlier point has another history below its
/// start), so such a file is set aside, as is any other.
pub(super) fn on_history(chain: &[(SegmentId, Option<u64>)], at: &Sidecar) -> bool {
    chain.iter().any(|(id, sum)| {
        (id.generation, id.txid) == (at.generation, at.txid) && *sum == Some(at.checksum)
    })
}

impl From<NotOpened> for ReplicaError {
    fn from(e: NotOpened) -> Self {
        match e {
            // As an LTX file whose checksum is wrong: never "no object".
            NotOpened::Corrupt(why) | NotOpened::TakenNoMore(why) => Self::Restore(why),
            NotOpened::NoKey(why) | NotOpened::Refused(why) => Self::Keys(why),
            NotOpened::Bucket(why) => Self::Bucket(why),
        }
    }
}
