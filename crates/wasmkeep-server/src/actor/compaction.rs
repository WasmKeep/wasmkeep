//! The idle pass ([ADR 0042](../../../../docs/adr/0042-compacting-an-idle-actors-history.md),
//! section 3): one retention window after a hold that wrote released an
//! actor, the node that released it takes the record again, only if it is
//! still the one that release wrote, and deletes the history the idle
//! snapshot made unnecessary.
//!
//! A release that lands remembers the actor here
//! ([`Cluster::note_idle_release`]): its record key, the generation
//! released, the version the release wrote, and when it is due (release +
//! retention window + clock skew bound). The queue is in memory, keyed by
//! actor, a later release replacing an earlier one; a release that did not
//! write, or any acquisition here, forgets the actor. It is bounded
//! ([`QUEUE_MAX`]): a full queue refuses a new actor, counted in
//! `wasmkeep_idle_passes_dropped_total`. A loop takes what is due as soon as
//! one of its [`PASSES_AT_ONCE`] slots is free, each a job in the actor's
//! mailbox that runs no guest code ([`ActorState::idle_pass`]):
//!
//! 1. skipped if the actor is resident, held, parked or has a socket here,
//!    if the node drains or moves it, if its class has an idle limit or is
//!    not deployed, if the record is not the remembered version (one read),
//!    or if the app is deleted, restoring or of another incarnation (its
//!    markers read). A node behind the deployed version, an app gate not yet
//!    checked, a bucket that did not answer and a node at its resident
//!    limit put the entry back a few seconds later, a few times
//!    ([`RETRY_AFTER`], [`RETRIES`]);
//! 2. the record acquired with `Owners::acquire_unchanged` on the
//!    remembered version (a wake since, an expiry, a move, an app delete
//!    or a whole-app restore changed it: dropped);
//! 3. the released generation `g` read from the new hold (its generation
//!    less one), and the app's markers read again: a recreated or restored
//!    app, or one deleted or restoring, compacts nothing (the incarnation
//!    check, below);
//! 4. one listing, and the deletes of
//!    [`idle_collectable`](wasmkeep_cluster::replication::idle_collectable)`(listing, g)`
//!    older than the window, in batches, the new hold's lease checked
//!    before each ([`Collector::collect_idle`](crate::replica::Collector::collect_idle)),
//!    and the pass's stop too: past [`PASS_DEADLINE`], an event waiting in
//!    the mailbox behind the job, or a drain begun, it deletes no more;
//! 5. the release, which keeps the requirement the hold inherited (it is
//!    never verified) and the idle origin. Then the job's empty state is
//!    let go, unless an event that came after it holds the actor.
//!
//! Nothing is restored, activated or uploaded.
//!
//! **An erase owed by a delete.** Every delete, its erase finished or not
//! ([`Queue::owe_erase`]), makes the delete's own release queue its pass
//! due once an upload given up on before it can no longer land
//! (`late_landing`, past the clock skew bound) and at a zero window
//! ([`Entry::erase`]), also for a class with an idle limit, only while
//! that release's head is still the snapshot at the reset ([ADR 0028](../../../../docs/adr/0028-actors-that-end.md),
//! section 3, step 6). The stub the delete left resident does not make
//! that pass skip (the job checks it), and an actor in use puts it back as
//! a passing obstacle does. For a class without an idle limit, that second
//! erase, once done, also arms the pass the delete's release would
//! otherwise have had a retention window after it ([`Entry::again_ms`],
//! #520): queued by the second erase's own release, as a continuation, for
//! the same generation and at a zero window, so an upload landing between
//! the two is erased too.
//!
//! **A pass stopped at its deadline continues.** What it did not delete
//! is queued again ([`CONTINUE_AFTER`] later) as a continuation: the
//! entry the pass's own release leaves, with the version that release
//! wrote and its generation, and the writer's generation `g` the first
//! pass compacted for. The continuation acquires that record unchanged
//! (any acquisition since, a write above all, changed it: `changed`,
//! dropped), so every hold after `g` was one of this node's passes, which
//! upload nothing, and the snapshot of `g` still has no other uploader.
//! It deletes for `g` with the same rule, window and bounds. A chain ends
//! when a pass finishes (`done`), after [`FRUITLESS_MAX`] passes in a row
//! that deleted nothing, or after [`CONTINUATIONS_MAX`] passes (`stopped`).
//! A pass stopped by a waiting event, a drain or its hold's end is not
//! continued (`stopped`): the event's hold or the drain decides what comes
//! next. One entry per actor and the spacing keep a giant history to one
//! of the node's slots at a time, behind every entry due before it.
//!
//! A pass whose release does not land within a second leaves its
//! continuation armed ([`Queue::detach`]): the release, retried in the
//! background, queues it when it lands with its version, and the pass is
//! counted then (`continued`). A release that comes back `Superseded`, in
//! the pass or in the background, reads the record back once: naming
//! nobody at the hold's generation, it is that release, landed with its
//! answer lost, handled as a release that landed, and the chain continues
//! on the version read ([`Cluster::superseded_release`]). Any other
//! record, a read with no answer, a lapse of this node's lease, or any
//! acquisition of the actor here clears it (`stopped`), so no armed entry
//! outlives the record its release would have written.
//!
//! For a first pass the entry is only a hint of when to try: what it
//! deletes rests on the record and the listing it reads itself. A
//! continuation's `g` comes from this node's memory of its own pass; the
//! record it acquires unchanged is what proves no other hold came since.
//!
//! **The incarnation.** After `app delete` and `deploy --recreate`,
//! generations start again at 1, and on S3 a version 1 released record at
//! the same generation has the same bytes, so the same `ETag`: the version
//! check alone cannot tell the recreated app's record from the remembered
//! one. The pass therefore compares the app's epoch (the `recreated` and
//! `restored` markers, as the blob sweep does, ADR 0030) with the one this
//! runtime started with, before its acquisition (so nothing is written)
//! and again under its hold (what the deletes rest on), and compacts
//! nothing on a difference. A node that sees the app's tombstone also
//! drops its whole queue.

use std::collections::{BTreeSet, HashMap};

use object_store::ObjectStoreExt as _;

use super::*;
use crate::cluster::{LeaseReturn, RECORD_CHANGED};
use crate::replica::{Collector, IdleCollected};
use wasmkeep_cluster::lease::Version;
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::SegmentId;
use wasmkeep_cluster::state_root::Family;

/// Entries the queue keeps at most; then a new actor is refused.
pub(crate) const QUEUE_MAX: usize = 100_000;

/// Passes a node runs at once (as idle expiry's
/// [`PARALLEL`](wasmkeep_cluster::expiry::PARALLEL)).
pub(crate) const PASSES_AT_ONCE: usize = 4;

/// How long the loop waits for one pass's job (the events queued before
/// it, an acquisition, a listing, the deletes and a release). Its slot is
/// kept until the job ends, whatever this wait.
const PASS_WAIT: Duration = Duration::from_secs(60);

/// How long a pass deletes, from its acquisition: then it stops, and what
/// is left is continued by another pass ([`CONTINUE_AFTER`] later). Its
/// first batch is sent whatever the listing took, so every pass gets on.
const PASS_DEADLINE: Duration = Duration::from_secs(5);

/// When a pass stopped at its deadline is continued: the same spacing
/// for every continuation, so a history of any length keeps one slot
/// at most about half the time, behind the entries due before it.
pub(crate) const CONTINUE_AFTER: Duration = Duration::from_secs(5);

/// Passes of a chain in a row that deleted nothing (the bucket failed each
/// time) after which it is given up.
pub(crate) const FRUITLESS_MAX: u32 = 3;

/// Passes of one chain at most (about 100,000 objects at one batch a
/// pass); then what is left waits for the actor's next write and rest.
pub(crate) const CONTINUATIONS_MAX: u32 = 1_000;

/// Attempts at a pass's listing and deletes inside its hold, with doubling
/// waits from one second, while the hold is valid and the pass not stopped.
const PASS_ATTEMPTS: u32 = 3;

/// When a pass that met a passing obstacle is tried again.
pub(crate) const RETRY_AFTER: Duration = Duration::from_secs(5);

/// How many times an entry is put back for a passing obstacle.
pub(crate) const RETRIES: u32 = 3;

/// The longest the loop sleeps between looks at the queue.
const TICK_MAX: Duration = Duration::from_secs(5);

/// One actor to compact: what its release left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    /// The ownership record's key.
    pub(crate) key: String,
    /// The generation the release kept: the writer's, or for a
    /// continuation the previous pass's hold.
    pub(crate) generation: u64,
    /// The generation whose snapshot the pass compacts from: the writer's
    /// (`generation` itself, except for a continuation).
    pub(crate) snapshot_generation: u64,
    /// The version the release wrote.
    pub(crate) version: Version,
    /// When the release landed (Unix ms): the idle origin the pass's
    /// acquisition gives a version 2 record that carries none.
    pub(crate) released_ms: u64,
    /// When the pass is due (Unix ms).
    pub(crate) due_ms: u64,
    /// Times it was put back for a passing obstacle.
    pub(crate) attempts: u32,
    /// Passes of this chain before this one (0: the first pass).
    pub(crate) continued: u32,
    /// Passes of this chain in a row, before this one, that stopped at
    /// the deadline having deleted nothing.
    pub(crate) fruitless: u32,
    /// The release of a delete (ADR 0028, section 3, step 6): the pass is
    /// due `late_landing` after it and deletes at a zero window, as the
    /// erase did, once more, or finishes it ([`Queue::owe_erase`]).
    pub(crate) erase: bool,
    /// For a delete's second erase ([`Self::erase`]) of a class without an
    /// idle limit: when the ordinary pass of the delete's release would
    /// have been due (Unix ms), a retention window after it. The second
    /// erase, once done, arms one more erase then, on its own release's
    /// record (#520). `None` for any other pass.
    pub(crate) again_ms: Option<u64>,
    /// Owed to the pass that seals old history again (ADR 0051, section 7): it runs
    /// whatever the class's idle limit and `--no-idle-compaction` say, and of a class
    /// that is not deployed any more, or the older objects would stay for good. The
    /// actor, since the record's key does not tell a long name.
    pub(crate) reseal: Option<ActorAddress>,
}

impl Entry {
    /// A bucket read can recover only a first pass, never a continuation.
    pub(crate) fn first_pass(
        key: String,
        generation: u64,
        version: Version,
        released_ms: u64,
        now: u64,
    ) -> Self {
        let entry = Self {
            key,
            generation,
            snapshot_generation: generation,
            version,
            released_ms,
            due_ms: now,
            attempts: 0,
            continued: 0,
            fruitless: 0,
            erase: false,
            again_ms: None,
            reseal: None,
        };
        assert_eq!(entry.generation, entry.snapshot_generation);
        assert_eq!(entry.continued, 0);
        entry
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PushAbsent {
    Queued,
    Present,
    Full,
}

/// A continuation armed by a pass for its own release
/// ([`Queue::arm`], [`Queue::continue_from`]).
#[derive(Debug)]
enum Continuing {
    /// The pass's hold's generation, and its next entry (version,
    /// generation and due time filled in when the release lands).
    /// `detached`: the pass's release came back pending and the pass
    /// ended without counting itself; whatever ends this entry (its
    /// release landing in the background, or its clearing) counts it,
    /// unless `counted`: the pass was counted already (a second erase
    /// that armed the erase owed a window after a delete, #520).
    Armed {
        hold_generation: u64,
        next: Entry,
        detached: bool,
        counted: bool,
    },
    /// The release landed: whether the queue took the next entry.
    Queued(bool),
}

/// Counts a pass whose release was retried in the background, once its
/// continuation was queued (`continued`) or could not be (`stopped`).
fn count_detached(key: &str, continued: bool) {
    if continued {
        tracing::debug!(key = %crate::logging::text(key), "idle pass: its release landed in the background, continued later");
    } else {
        tracing::debug!(key = %crate::logging::text(key), "idle pass: its release, retried in the background, did not land with its version: not continued");
    }
    crate::metrics::idle_compaction(if continued { "continued" } else { "stopped" });
}

/// The idle passes due on this node, by record key.
#[derive(Debug, Default)]
pub(crate) struct Queue {
    inner: std::sync::Mutex<QueueInner>,
    /// Tests: while set, the loop takes nothing.
    paused: std::sync::atomic::AtomicBool,
    /// Wakes the loop: an entry added, a pass's slot given back.
    changed: tokio::sync::Notify,
    /// The continuations armed by passes now releasing, by record key.
    continuing: std::sync::Mutex<HashMap<String, Continuing>>,
    /// Tests: a pass's deletes in batches of `.0`, and its deadline after
    /// `.1` batches.
    limit: std::sync::Mutex<Option<(usize, usize)>>,
    /// Erases owed by deletes (every delete owes one), by record key: the
    /// position of the snapshot at the reset ([`Self::owe_erase`]).
    owed: std::sync::Mutex<HashMap<String, SegmentId>>,
    /// The holds that sealed an actor's history again, by record key: the
    /// generation of each, and the actor ([`Self::owe_reseal`]).
    resealed: std::sync::Mutex<HashMap<String, (u64, ActorAddress)>>,
}

#[derive(Debug, Default)]
struct QueueInner {
    by_key: HashMap<String, Entry>,
    by_due: BTreeSet<(u64, String)>,
}

impl QueueInner {
    fn remove(&mut self, key: &str) -> Option<Entry> {
        let old = self.by_key.remove(key)?;
        self.by_due.remove(&(old.due_ms, old.key.clone()));
        Some(old)
    }
}

impl Queue {
    fn lock(&self) -> std::sync::MutexGuard<'_, QueueInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Adds `entry`, replacing one of the same key. A full queue refuses
    /// a new actor (`false`, counted): the entries already there are
    /// older and closer to running.
    pub(crate) fn push(&self, entry: Entry) -> bool {
        {
            let mut q = self.lock();
            let replaced = q.remove(&entry.key).is_some();
            if !replaced && q.by_key.len() >= QUEUE_MAX {
                drop(q);
                crate::metrics::inc(&crate::metrics::METRICS.idle_passes_dropped);
                return false;
            }
            q.by_due.insert((entry.due_ms, entry.key.clone()));
            q.by_key.insert(entry.key.clone(), entry);
        }
        self.changed.notify_one();
        true
    }

    /// A delete of `key` erased its history (or tried to: its attempts ran
    /// out, or it was cut at its budget). Owed by every delete, since an
    /// upload given up on before it may land after its erase: the release
    /// of the hold that deleted, if it lands with its acknowledged head
    /// still at `snapshot` (the snapshot at the reset: nothing written
    /// since), queues the actor's pass at a zero window
    /// ([`Entry::erase`]), due once such an upload can no longer land
    /// (`late_landing`, past the clock skew bound), instead of one a
    /// retention window later. Also for a class with an idle limit.
    /// Bounded as the queue is; forgotten by any acquisition here. The
    /// newest reset owed wins: an older delete's erase that gives up later
    /// never replaces it.
    pub(crate) fn owe_erase(&self, key: &str, snapshot: SegmentId) {
        let mut owed = self.owed.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(have) = owed.get_mut(key) {
            // The newest reset wins: an older delete's erase giving up
            // later never replaces a newer one's.
            if (snapshot.generation, snapshot.txid) > (have.generation, have.txid) {
                *have = snapshot;
            }
            return;
        }
        if owed.len() >= QUEUE_MAX {
            drop(owed);
            crate::metrics::inc(&crate::metrics::METRICS.idle_passes_dropped);
            return;
        }
        owed.insert(key.to_owned(), snapshot);
    }

    /// Whether the release of `hold` finishes an erase owed for it: the
    /// owed entry of its key is taken either way, unless a later hold owes
    /// it (#724: this release handled late, its answer slow or read back).
    pub(crate) fn take_owed(&self, hold: &Hold) -> bool {
        let snapshot = {
            let mut owed = self.owed.lock().unwrap_or_else(|p| p.into_inner());
            match owed.get(&hold.key) {
                Some(s) if s.generation <= hold.generation => owed.remove(&hold.key),
                _ => None,
            }
        };
        let Some(snapshot) = snapshot else {
            return false;
        };
        snapshot.generation == hold.generation
            && matches!(
                hold.head.acknowledged,
                Some(Position::Known { generation, txid, .. })
                    if generation == snapshot.generation && txid == snapshot.txid
            )
    }

    /// The hold of `key` at `generation` seals the actor's history again: the entry
    /// that its release queues is let through ([`Entry::reseal`]).
    pub(crate) fn owe_reseal(&self, key: &str, generation: u64, address: &ActorAddress) {
        let mut resealed = self.resealed.lock().unwrap_or_else(|p| p.into_inner());
        if resealed.len() < QUEUE_MAX || resealed.contains_key(key) {
            resealed.insert(key.to_owned(), (generation, address.clone()));
        }
    }

    fn take_resealed(&self, hold: &Hold) -> Option<ActorAddress> {
        let mut resealed = self.resealed.lock().unwrap_or_else(|p| p.into_inner());
        // One of a later hold stays: this release is handled late.
        if resealed.get(&hold.key)?.0 > hold.generation {
            return None;
        }
        let (generation, address) = resealed.remove(&hold.key)?;
        (generation == hold.generation).then_some(address)
    }

    /// Queues `entry`, whose older objects are owed to the pass over old history, or
    /// lets the one through that is there. Not while a pass of the actor releases.
    pub(crate) fn push_reseal(&self, entry: Entry, address: &ActorAddress) -> PushAbsent {
        let entry = Entry {
            reseal: Some(address.clone()),
            ..entry
        };
        let key = entry.key.clone();
        let pushed = self.push_absent(entry);
        if pushed == PushAbsent::Present
            && let Some(there) = self.lock().by_key.get_mut(&key)
        {
            there.reseal = Some(address.clone());
        }
        pushed
    }

    /// How many entries wait for the pass over old history.
    pub(crate) fn reseals(&self) -> usize {
        self.lock()
            .by_key
            .values()
            .filter(|e| e.reseal.is_some())
            .count()
    }

    /// Forgets every entry that `--no-idle-compaction` holds back.
    fn keep_reseals(&self) {
        let mut q = self.lock();
        let gone = |e: &&Entry| e.reseal.is_none();
        let keys: Vec<String> = q
            .by_key
            .values()
            .filter(gone)
            .map(|e| e.key.clone())
            .collect();
        for key in keys {
            q.remove(&key);
        }
    }

    /// Recovery must not overwrite a release or an armed continuation.
    pub(crate) fn push_absent(&self, entry: Entry) -> PushAbsent {
        // Same lock order as continue_at: continuation, then queue.
        let continuing = self.continuing();
        let mut q = self.lock();
        if continuing.contains_key(&entry.key) || q.by_key.contains_key(&entry.key) {
            return PushAbsent::Present;
        }
        if q.by_key.len() >= QUEUE_MAX {
            return PushAbsent::Full;
        }
        q.by_due.insert((entry.due_ms, entry.key.clone()));
        q.by_key.insert(entry.key.clone(), entry);
        drop(q);
        drop(continuing);
        self.changed.notify_one();
        PushAbsent::Queued
    }

    /// Forgets `key`'s entry, if any: the actor was acquired here, or
    /// released by a hold that wrote nothing, so the version remembered is
    /// gone.
    pub(crate) fn remove(&self, key: &str) {
        self.lock().remove(key);
    }

    /// Takes up to `most` entries due at `now_ms`, due first. `reseals`: only those of
    /// the pass over old history, on a node that runs no other (`--no-idle-compaction`).
    pub(crate) fn take_due(&self, now_ms: u64, most: usize, reseals: bool) -> Vec<Entry> {
        let mut q = self.lock();
        let due = q.by_due.iter().take_while(|(due, _)| *due <= now_ms);
        let wanted = due.filter(|(_, key)| {
            let entry = q.by_key.get(key);
            !reseals || entry.is_some_and(|entry| entry.reseal.is_some())
        });
        let keys: Vec<String> = wanted.take(most).map(|(_, key)| key.clone()).collect();
        keys.iter().filter_map(|key| q.remove(key)).collect()
    }

    /// When the next entry is due (Unix ms), if any.
    fn next_due(&self) -> Option<u64> {
        self.lock().by_due.first().map(|(due, _)| *due)
    }

    /// Forgets every entry (the app's tombstone was seen, or compaction is
    /// off).
    pub(crate) fn clear(&self) {
        {
            let mut q = self.lock();
            q.by_key.clear();
            q.by_due.clear();
        }
        self.owed.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.resealed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.end_all_armed();
    }

    /// An acquisition of `key` here: the version any entry of it
    /// remembered is gone, and so is the record any pass's release still
    /// retried in the background would have written (ADR 0042).
    pub(crate) fn acquired(&self, key: &str) {
        // Cleared first: a background release landing in between then
        // finds nothing armed, or has queued an entry `remove` forgets.
        self.end_armed(key, None);
        self.remove(key);
        self.owed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(key);
    }

    /// Whether an erase is owed for `key` (tests).
    #[cfg(test)]
    pub(crate) fn owes(&self, key: &str) -> bool {
        self.owed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(key)
    }

    /// How many entries wait (tests).
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().by_key.len()
    }

    /// The entries waiting, due first (tests).
    pub(crate) fn entries(&self) -> Vec<Entry> {
        let q = self.lock();
        q.by_due
            .iter()
            .filter_map(|(_, k)| q.by_key.get(k).cloned())
            .collect()
    }

    /// Tests: stops (or lets again) the loop taking entries.
    pub(crate) fn pause(&self, paused: bool) {
        self.paused
            .store(paused, std::sync::atomic::Ordering::SeqCst);
        self.changed.notify_one();
    }

    fn is_paused(&self) -> bool {
        self.paused.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A pass of `next.key` under a hold of `hold_generation` stopped at
    /// its deadline: its release, if it lands with its version, queues
    /// `next`.
    pub(crate) fn arm(&self, hold_generation: u64, next: Entry) {
        self.arm_counted(hold_generation, next, false);
    }

    /// [`Self::arm`]; `counted`: the pass that arms it is counted already,
    /// whatever its release does.
    fn arm_counted(&self, hold_generation: u64, next: Entry, counted: bool) {
        self.continuing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                next.key.clone(),
                Continuing::Armed {
                    hold_generation,
                    next,
                    detached: false,
                    counted,
                },
            );
    }

    fn continuing(&self) -> std::sync::MutexGuard<'_, HashMap<String, Continuing>> {
        self.continuing.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A release of `hold` that wrote nothing landed, with `version` (its
    /// own conditional write's answer): if it is the hold of a pass that
    /// armed a continuation, that entry is queued, on this version and
    /// generation. A pass whose release was retried in the background is
    /// counted here: `Some(queued)`.
    fn continue_from(&self, hold: &Hold, version: Version, now_ms: u64) -> Option<bool> {
        self.continue_at(&hold.key, hold.generation, version, now_ms, false)
    }

    /// [`Self::continue_from`] for the hold of `key` at `generation`; with
    /// `forget`, the actor's queued entry is first forgotten, only if the
    /// continuation is armed for that hold (checked under the same lock).
    fn continue_at(
        &self,
        key: &str,
        generation: u64,
        version: Version,
        now_ms: u64,
        forget: bool,
    ) -> Option<bool> {
        let mut continuing = self.continuing();
        let Some(Continuing::Armed {
            hold_generation,
            next,
            detached,
            counted,
        }) = continuing.get(key)
        else {
            return None;
        };
        if *hold_generation != generation {
            return None;
        }
        if forget {
            self.remove(key);
        }
        let (detached, counted) = (*detached, *counted);
        let mut next = next.clone();
        next.generation = generation;
        next.version = version;
        // A continuation is due shortly (its entry's own due time has
        // passed); the erase owed a window after a delete keeps its later
        // one.
        next.due_ms = next
            .due_ms
            .max(now_ms.saturating_add(u64::try_from(CONTINUE_AFTER.as_millis()).unwrap_or(0)));
        let queued = self.push(next);
        if detached {
            continuing.remove(key);
            drop(continuing);
            if !counted {
                count_detached(key, queued);
            }
            return Some(queued);
        }
        continuing.insert(key.to_owned(), Continuing::Queued(queued));
        None
    }

    /// Whether a continuation is armed for the hold of `key` at
    /// `generation` (tests).
    #[cfg(test)]
    pub(crate) fn armed_for(&self, key: &str, generation: u64) -> bool {
        matches!(
            self.continuing().get(key),
            Some(Continuing::Armed { hold_generation, .. }) if *hold_generation == generation
        )
    }

    /// Ends `key`'s continuation once its pass released (or its release
    /// was superseded): whether the next pass is queued.
    fn disarm(&self, key: &str) -> bool {
        matches!(
            self.continuing().remove(key),
            Some(Continuing::Queued(true))
        )
    }

    /// The release of the pass under a hold of `hold_generation` came back
    /// pending: retried in the background. If its release already landed
    /// there (or the entry was cleared), whether the next pass is queued,
    /// as [`Self::disarm`]. Otherwise `None`: the entry stays armed, for
    /// the background release to queue when it lands with its version
    /// ([`Self::continue_from`]), or for a superseded release, a lapse or
    /// an acquisition of the key to clear ([`Self::end_armed`]); either
    /// counts the pass.
    pub(crate) fn detach(&self, key: &str, hold_generation: u64) -> Option<bool> {
        let mut continuing = self.continuing();
        match continuing.get_mut(key) {
            Some(Continuing::Armed {
                hold_generation: armed,
                detached,
                ..
            }) if *armed == hold_generation => {
                *detached = true;
                None
            }
            Some(Continuing::Queued(queued)) => {
                let queued = *queued;
                continuing.remove(key);
                Some(queued)
            }
            Some(Continuing::Armed { .. }) | None => Some(false),
        }
    }

    /// Clears `key`'s armed continuation (of the hold of `generation`, or
    /// any): its release was superseded, the release wrote no version, or
    /// the key was acquired here. A continuation already queued is left
    /// to the queue. Whether a pass detached from it was counted
    /// (`stopped`).
    pub(crate) fn end_armed(&self, key: &str, generation: Option<u64>) -> bool {
        let mut continuing = self.continuing();
        let Some(Continuing::Armed {
            hold_generation,
            detached,
            counted,
            ..
        }) = continuing.get(key)
        else {
            return false;
        };
        if generation.is_some_and(|g| g != *hold_generation) {
            return false;
        }
        let detached = *detached && !*counted;
        continuing.remove(key);
        drop(continuing);
        if detached {
            count_detached(key, false);
        }
        detached
    }

    /// Clears every armed continuation: this node's lease lapsed or ended,
    /// or the queue was cleared. How many passes detached from them were
    /// counted (`stopped`).
    pub(crate) fn end_all_armed(&self) -> usize {
        let mut ended = Vec::new();
        self.continuing().retain(|key, c| match c {
            Continuing::Armed {
                detached, counted, ..
            } => {
                if *detached && !*counted {
                    ended.push(key.clone());
                }
                false
            }
            Continuing::Queued(_) => true,
        });
        for key in &ended {
            count_detached(key, false);
        }
        ended.len()
    }

    /// Whether `key` has an armed continuation (tests).
    #[cfg(test)]
    pub(crate) fn armed(&self, key: &str) -> bool {
        matches!(self.continuing().get(key), Some(Continuing::Armed { .. }))
    }

    /// Tests: deletes in batches of `.0`, and each pass's deadline after
    /// `.1` batches (`None`: as built).
    pub(crate) fn limit(&self, limit: Option<(usize, usize)>) {
        *self.limit.lock().unwrap_or_else(|p| p.into_inner()) = limit;
    }

    fn limits(&self) -> Option<(usize, usize)> {
        *self.limit.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// Whether a hold that ended wrote history: its acknowledged head is a
/// position of its own generation (only a segment it uploaded puts one
/// there). A hold that only read, and the idle pass's own hold, did not:
/// their release queues nothing, except the continuation a pass stopped
/// at its deadline arms for its own release ([`Queue::arm`]).
pub(crate) fn wrote(hold: &Hold) -> bool {
    matches!(
        hold.head.acknowledged,
        Some(Position::Known { generation, .. }) if generation == hold.generation
    )
}

/// Why the app's markers stop a pass ([`Cluster::fresh_app_epoch`]).
pub(super) enum Markers {
    /// Deleted or restoring: the entry is dropped.
    Gone(String),
    /// Not read (the bucket did not answer): tried again later.
    Unread(String),
}

impl Cluster {
    /// A release of `hold` landed with `written` its answer's version.
    /// With idle compaction on, a hold that wrote is remembered for its
    /// idle pass; one that did not write makes this node forget any entry
    /// of the actor (the version it remembered is gone). A pass's own
    /// release (it wrote nothing) queues the continuation that pass armed,
    /// if any, whether the release landed in the pass or later in the
    /// background; one that cannot (no version, compaction off, the app
    /// refused) clears it.
    ///
    /// `read_back`: the release came back `Superseded` and the record read
    /// back afterwards proved it landed, its answer lost (#718,
    /// [`Cluster::superseded_release`]). Then the actor's entry is
    /// forgotten only while this hold's continuation is still armed, under
    /// the same lock: an acquisition here since (a writer's entry queued
    /// after it) cleared it, and that entry stays.
    pub(crate) fn note_idle_release(&self, hold: &Hold, written: Option<Version>, read_back: bool) {
        let erase = self.idle_passes.take_owed(hold);
        let reseal = self.idle_passes.take_resealed(hold);
        let Some(version) = written else {
            self.idle_passes.end_armed(&hold.key, Some(hold.generation));
            return;
        };
        if !wrote(hold) {
            if !read_back {
                self.idle_passes.remove(&hold.key);
            }
            // With compaction off, only a pass over old history armed one.
            if self.app_refusal().is_none() {
                if read_back {
                    self.idle_passes.continue_at(
                        &hold.key,
                        hold.generation,
                        version,
                        now_ms(),
                        true,
                    );
                } else {
                    self.idle_passes.continue_from(hold, version, now_ms());
                }
            } else {
                self.idle_passes.end_armed(&hold.key, Some(hold.generation));
            }
            return;
        }
        if !(self.idle_compaction || reseal.is_some()) || self.app_refusal().is_some() {
            return;
        }
        let now = now_ms();
        // A delete's erase, owed by every delete: due once the bucket's
        // clock is surely past every object it would have deleted, and
        // once an upload given up on before the delete can no longer land.
        let window = if erase {
            u64::try_from(self.late_landing.as_millis()).unwrap_or(u64::MAX)
        } else {
            u64::try_from(self.history_retention.as_millis()).unwrap_or(u64::MAX)
        };
        let skew = self.lease_config.max_skew_ms();
        let wait = window.saturating_add(skew);
        // The ordinary pass this release would have had, kept beside the
        // second erase (#520): one more erase a retention window after the
        // release, armed by the second erase once done. Not needed when
        // the window is no longer than the second erase's delay.
        let again_ms = (erase && self.history_retention > self.late_landing).then(|| {
            now.saturating_add(
                u64::try_from(self.history_retention.as_millis())
                    .unwrap_or(u64::MAX)
                    .saturating_add(skew),
            )
        });
        self.idle_passes.push(Entry {
            key: hold.key.clone(),
            generation: hold.generation,
            snapshot_generation: hold.generation,
            version,
            released_ms: now,
            due_ms: now.saturating_add(wait),
            attempts: 0,
            continued: 0,
            fruitless: 0,
            erase,
            again_ms,
            reseal,
        });
    }

    /// Whether the app is neither deleted nor restoring, from its markers
    /// read now (`Err`: why not, or no answer).
    pub(crate) async fn app_markers_open(&self) -> Result<(), String> {
        match self.fresh_app_epoch().await {
            Ok(_) => Ok(()),
            Err(Markers::Gone(why) | Markers::Unread(why)) => Err(why),
        }
    }

    /// Why [`Self::app_epoch_is`] refuses an app recreated or restored
    /// since this node started.
    pub(crate) const OTHER_EPOCH: &'static str =
        "the app was recreated or restored since this node started";

    /// Whether the app is neither deleted nor restoring and still at
    /// `epoch`, this runtime's, from its markers read now (`Err`: why not,
    /// or no answer): the reclaim of removed actors' local files (ADR 0054,
    /// amendment 25) asks it, as the idle pass does.
    pub(crate) async fn app_epoch_is(&self, epoch: &str) -> Result<(), String> {
        match self.fresh_app_epoch().await {
            Ok(fresh) if fresh == epoch => Ok(()),
            Ok(_) => Err(Self::OTHER_EPOCH.into()),
            Err(Markers::Gone(why) | Markers::Unread(why)) => Err(why),
        }
    }

    /// The app's epoch as its markers give it now, read again from the
    /// bucket (ADR 0030, section 2: `recreated` and `restored`), or why the
    /// pass compacts nothing: the app has a tombstone or is restoring, or
    /// the bucket did not answer.
    pub(super) async fn fresh_app_epoch(&self) -> Result<String, Markers> {
        let root = self.state_root();
        let mut bodies = Vec::new();
        for marker in ["deleted", "restoring", "recreated", "restored"] {
            let path = object_store::path::Path::from(format!(
                "{}apps/{}/{}/{marker}",
                root.prefix(),
                root.tenant(),
                root.app()
            ));
            let read = tokio::time::timeout(self.lease_attempt, async {
                match self.store.get(&path).await {
                    Ok(got) => got.bytes().await.map(|b| Some(b.to_vec())),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(e) => Err(e),
                }
            })
            .await;
            let body: Option<Vec<u8>> = match read {
                Ok(Ok(body)) => body,
                Ok(Err(e)) => {
                    return Err(Markers::Unread(format!(
                        "reading the app's {marker} marker: {e}"
                    )));
                }
                Err(_) => {
                    return Err(Markers::Unread(format!(
                        "reading the app's {marker} marker: no answer"
                    )));
                }
            };
            if body.is_some() && matches!(marker, "deleted" | "restoring") {
                return Err(Markers::Gone(format!(
                    "the app is {}",
                    if marker == "deleted" {
                        "deleted"
                    } else {
                        "restoring"
                    }
                )));
            }
            bodies.push(body);
        }
        Ok(crate::blobs::epoch(
            bodies[2].as_deref(),
            bodies[3].as_deref(),
        ))
    }

    /// Whether this node holds `address` for an idle pass now (such a hold
    /// is not the actor in use: placement does not count it).
    pub(crate) fn idle_pass_holds(&self, address: &ActorAddress) -> bool {
        let key = self.owner_key(address);
        self.idle_pass_keys
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&*key)
    }

    /// Whether this node holds `address` for its events: [`Self::holds_here`]
    /// less an idle pass's hold. What placement asks of a companion.
    pub(crate) fn holds_for_events(&self, address: &ActorAddress) -> bool {
        self.holds_here(address) && !self.idle_pass_holds(address)
    }
}

/// The key of a hold an idle pass has, registered while it lasts.
struct PassHold<'a> {
    cluster: &'a Cluster,
    key: String,
}

impl<'a> PassHold<'a> {
    fn new(cluster: &'a Cluster, key: String) -> Self {
        cluster
            .idle_pass_keys
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.clone());
        Self { cluster, key }
    }
}

impl Drop for PassHold<'_> {
    fn drop(&mut self) {
        self.cluster
            .idle_pass_keys
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key);
    }
}

/// Why a pass stopped before deleting all it could.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// Its deadline ([`PASS_DEADLINE`]): continued, within the bounds.
    Deadline,
    /// A bucket failure under a still-valid hold: a fruitless continuation.
    Failure,
    /// An event waits behind its job: that event's hold comes next.
    Waiting,
    /// The node drains, or stops.
    Drain,
    /// Its hold's lease ended.
    Lease,
}

impl Stop {
    fn text(self) -> &'static str {
        match self {
            Self::Deadline => "its deadline",
            Self::Failure => "a bucket failure",
            Self::Waiting => "an event waiting",
            Self::Drain => "a drain",
            Self::Lease => "its hold ending",
        }
    }
}

/// What an idle pass did, a label of `wasmkeep_idle_compactions_total`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Compacted {
    /// Compacted: `deleted` objects gone (0 if the history was already
    /// as compact as the window allows), nothing old enough left.
    Done { deleted: usize },
    /// Stopped at its deadline with `left` objects old enough still to
    /// delete, and the next pass queued (on its own release's record,
    /// [`CONTINUE_AFTER`] later).
    Continued { deleted: usize, left: usize },
    /// Stopped at its deadline with `left` objects old enough still to
    /// delete, its continuation armed, and its release left to the
    /// background: not counted here. When that release lands with its
    /// version it queues the next pass and counts this one `continued`;
    /// superseded, or cleared first by a lapse or an acquisition of the
    /// key here, it counts `stopped` ([`Queue::detach`]).
    Deferred { deleted: usize, left: usize },
    /// Stopped with `left` objects old enough still to delete, and not
    /// continued: stopped by an event, a drain or its hold's end, the
    /// chain's bounds reached, or the continuation not queued.
    Stopped {
        deleted: usize,
        left: usize,
        why: String,
    },
    /// The record is not the one the release wrote: dropped.
    Changed,
    /// No snapshot of the released generation with its segment.
    Nothing,
    /// Not compacted, and why.
    Refused(String),
    /// A passing obstacle, and why: the entry is put back a few seconds
    /// later, a few times, then counted refused.
    Retry(String),
    /// The actor was in use on this node.
    Busy,
}

impl Compacted {
    /// Its label, `None` for a pass counted later ([`Self::Deferred`]).
    fn label(&self) -> Option<&'static str> {
        Some(match self {
            Self::Deferred { .. } => return None,
            Self::Done { .. } => "done",
            Self::Continued { .. } => "continued",
            Self::Stopped { .. } => "stopped",
            Self::Changed => "changed",
            Self::Nothing => "nothing",
            Self::Refused(_) | Self::Retry(_) => "refused",
            Self::Busy => "busy",
        })
    }
}

/// Whether an event waits behind the pass's job, asked from inside it.
type Waiting = Arc<dyn Fn() -> bool + Send + Sync>;

impl ActorState {
    /// The idle pass's job (ADR 0042, section 3): acquire the actor only
    /// if its record is still the version `entry` remembers, check the
    /// app's incarnation against `app_epoch`, compact, release. Runs no
    /// guest code, restores nothing, uploads nothing; the hold it takes is
    /// never this state's (`self.held` stays empty), so no event runs
    /// under it, and an event queued behind the job finds the actor
    /// released and acquires as usual. `waiting` says whether one is
    /// queued: the deletes then stop.
    pub(super) async fn idle_pass(
        &mut self,
        entry: Entry,
        app_epoch: String,
        waiting: Waiting,
    ) -> Compacted {
        let Some(cluster) = self.cluster.clone() else {
            return Compacted::Refused("not in a cluster".into());
        };
        // Held or running here: in use. Never taken as the pass's hold.
        if self.held.is_some() || self.live.is_some() {
            return Compacted::Busy;
        }
        if cluster.is_parked(&self.address) || self.sockets.reserved_by(&self.address) > 0 {
            return Compacted::Busy;
        }
        if self.moving_target().is_some() || cluster.draining() {
            return Compacted::Refused("this node is draining or moving the actor".into());
        }
        self.owner_hint = None;
        // An app deleted, restoring or of another incarnation: skipped
        // before anything is written (section 3, step 1). Checked again
        // under the hold, which is what the deletes rest on.
        if let Some(refused) = other_incarnation(&cluster, &app_epoch).await {
            return refused;
        }
        let hold = match LeaseHold::acquire_with(
            &cluster,
            &self.address,
            Some((&entry.version.0, entry.released_ms)),
        )
        .await
        {
            Ok(hold) => hold,
            Err(OwnershipError::Refused(why)) if why == RECORD_CHANGED => {
                return Compacted::Changed;
            }
            Err(OwnershipError::NotOwner { .. }) => return Compacted::Changed,
            Err(OwnershipError::Unavailable(e)) => return Compacted::Retry(e),
            Err(OwnershipError::Refused(e) | OwnershipError::Broken(e)) => {
                return Compacted::Refused(e);
            }
            Err(OwnershipError::Elsewhere { .. }) => {
                return Compacted::Refused("this node is draining or moving the actor".into());
            }
        };
        let registered = PassHold::new(&cluster, cluster.owner_key(&self.address).into());
        let (outcome, stop) = compact_under(
            &cluster,
            &self.address,
            &hold,
            &entry,
            &app_epoch,
            Arc::clone(&waiting),
        )
        .await;
        drop(registered);
        // Stopped at its deadline: the rest is for a continuation, which
        // this hold's release queues if it lands with its version.
        let mut bound = None;
        let mut armed = None;
        if let (
            Compacted::Stopped { deleted, .. },
            Some(Stop::Deadline | Stop::Failure),
            Some(generation),
        ) = (&outcome, stop, hold.generation())
            && hold.view().is_valid()
            && !cluster.draining()
            && !waiting()
        {
            let fruitless = if *deleted == 0 {
                entry.fruitless + 1
            } else {
                0
            };
            if fruitless >= FRUITLESS_MAX {
                bound = Some("passes in a row deleted nothing");
            } else if entry.continued + 1 >= CONTINUATIONS_MAX {
                bound = Some("the chain's last pass");
            } else {
                cluster.idle_passes.arm(
                    generation,
                    Entry {
                        continued: entry.continued + 1,
                        fruitless,
                        attempts: 0,
                        ..entry.clone()
                    },
                );
                armed = Some(generation);
            }
        }
        // A delete's second erase, done: the erase owed a window after the
        // delete (#520), on this hold's release, for the same generation.
        // This pass is counted `done` now, whatever its release does.
        if let (Compacted::Done { .. }, Some(due_ms), Some(generation), None) =
            (&outcome, entry.again_ms, hold.generation(), armed)
            && entry.erase
            && hold.view().is_valid()
            && !cluster.draining()
            && !waiting()
        {
            cluster.idle_passes.arm_counted(
                generation,
                Entry {
                    due_ms,
                    again_ms: None,
                    attempts: 0,
                    continued: 0,
                    fruitless: 0,
                    ..entry.clone()
                },
                true,
            );
            armed = Some(generation);
        }
        // Unverified: it releases with the requirement it inherited, and
        // with the idle origin its acquisition carried. In an app that goes
        // by its records the stamp moves on to this hold, if its listing
        // ends where the hold before it left the history (ADR 0068).
        let returned = hold.release().await;
        let key = cluster.owner_key(&self.address);
        // Superseded in the pass: a try cut off at its bound may have
        // landed, its answer lost, and a later try conflicted with it. The
        // release read the record back: landed, it came back `Released`
        // with the continuation queued on the version read; otherwise the
        // continuation is already cleared (`Cluster::superseded_release`).
        // Left to the background: the continuation stays armed for that
        // release to queue when it lands with its version, which counts
        // the pass then (unless it already landed, or was cleared).
        let queued = match (returned, armed) {
            (LeaseReturn::Pending, Some(generation)) => {
                cluster.idle_passes.detach(&key, generation)
            }
            _ => Some(cluster.idle_passes.disarm(&key)),
        };
        match outcome {
            Compacted::Stopped { deleted, left, .. } if queued.is_none() => {
                Compacted::Deferred { deleted, left }
            }
            Compacted::Stopped { deleted, left, .. } if queued == Some(true) => {
                Compacted::Continued { deleted, left }
            }
            Compacted::Stopped { deleted, left, why } => Compacted::Stopped {
                deleted,
                left,
                why: match (stop, bound) {
                    (_, Some(bound)) => format!("{why}; not continued: {bound}"),
                    (Some(Stop::Deadline | Stop::Failure), None) => format!(
                        "{why}; not continued: the release did not land with its version (superseded, \
                         a lapse, the actor acquired here), or the queue is full"
                    ),
                    _ => why,
                },
            },
            outcome => outcome,
        }
    }
}

/// Why the pass compacts nothing of the app now, if it does not: its
/// markers, read again, give another epoch than `app_epoch` (this
/// runtime's: the app was recreated or restored since), or it is deleted
/// or restoring (refused), or the bucket did not answer (tried again).
async fn other_incarnation(cluster: &Cluster, app_epoch: &str) -> Option<Compacted> {
    match cluster.fresh_app_epoch().await {
        Ok(fresh) if fresh == app_epoch => None,
        Ok(_) => Some(Compacted::Refused(
            "the app was recreated or restored since this node started".into(),
        )),
        Err(Markers::Gone(why)) => Some(Compacted::Refused(why)),
        Err(Markers::Unread(why)) => Some(Compacted::Retry(why)),
    }
}

/// The pass's work under its own hold `hold` of `address`, and why a
/// pass that stopped did.
async fn compact_under(
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    hold: &LeaseHold,
    entry: &Entry,
    app_epoch: &str,
    waiting: Waiting,
) -> (Compacted, Option<Stop>) {
    // The released generation, from the record this hold replaced
    // (every acquisition writes generation + 1). The entry's own must
    // agree: an equal version with another generation is another
    // record (another incarnation's, whose `ETag` is the same).
    let Some(generation) = hold.generation().and_then(|g| g.checked_sub(1)) else {
        return (
            Compacted::Refused("the hold ended before the pass began".into()),
            None,
        );
    };
    if generation != entry.generation {
        return (Compacted::Changed, None);
    }
    // The incarnation: this runtime's epoch, read again now that the
    // pass holds the actor. A recreated or restored app compacts
    // nothing of what this node remembered.
    if let Some(refused) = other_incarnation(cluster, app_epoch).await {
        return match refused {
            Compacted::Retry(why) => failed_under(cluster, hold, &waiting, why),
            refused => (refused, None),
        };
    }
    // What its release may say of the history (ADR 0068). Not known: it keeps the stamp.
    if cluster.history_by_record().await == Ok(true) {
        hold.view().goes_by_record();
    }
    let deadline = std::time::Instant::now() + PASS_DEADLINE;
    let limits = cluster.idle_passes.limits();
    let batch = limits.map_or(crate::replica::COLLECT_BATCH, |(batch, _)| batch);
    let stopping = Arc::clone(cluster);
    let reason = Arc::new(std::sync::Mutex::new(None::<Stop>));
    let said = Arc::clone(&reason);
    let batches = std::sync::atomic::AtomicUsize::new(0);
    // Asked before each batch, and before another attempt (`batch` false):
    // an event or a drain first (neither is continued), then the deadline
    // (or the tests' batch budget). The pass's first batch is not held to
    // the deadline: a listing that alone outlasts it would leave every
    // pass of the chain without a delete.
    let event_waiting = Arc::clone(&waiting);
    let yields = move || {
        if event_waiting() {
            Some(Stop::Waiting)
        } else if stopping.draining() || stopping.stop_deadline().is_some() {
            Some(Stop::Drain)
        } else {
            None
        }
    };
    // And while a batch has no answer, which can take minutes: its deletes do no harm
    // however late they land, so nobody is kept waiting for them.
    let (yields_now, why_now) = (yields.clone(), Arc::clone(&reason));
    let let_go = move || {
        let why = yields_now();
        if why.is_some() {
            *why_now.lock().unwrap_or_else(|p| p.into_inner()) = why;
        }
        why.is_some()
    };
    let begun = std::sync::atomic::AtomicBool::new(false);
    let stop = move |batch: bool| {
        let first = batch && !begun.load(std::sync::atomic::Ordering::SeqCst);
        let why = if let Some(why) = yields() {
            Some(why)
        } else if (!first && std::time::Instant::now() >= deadline)
            || limits
                .is_some_and(|(_, most)| batches.load(std::sync::atomic::Ordering::SeqCst) >= most)
        {
            Some(Stop::Deadline)
        } else {
            batches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if batch {
                begun.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            None
        };
        if why.is_some() {
            *said.lock().unwrap_or_else(|p| p.into_inner()) = why;
        }
        why.is_some()
    };
    // The writer's generation: the released one for a first pass, the one
    // the chain began with for a continuation.
    let collector = Collector::idle(cluster, address, entry.snapshot_generation, hold.view());
    // A delete's erase owed to this pass deletes as the erase would have.
    let retention = if entry.erase {
        Duration::ZERO
    } else {
        cluster.history_retention
    };
    let mut wait = Duration::from_secs(1);
    for attempt in 1..=PASS_ATTEMPTS {
        match collector
            .collect_idle(retention, batch, &|| stop(true), &let_go)
            .await
        {
            Ok(IdleCollected::NoSnapshot) => return (Compacted::Nothing, None),
            Ok(IdleCollected::Collected {
                deleted, left: 0, ..
            }) => {
                return (Compacted::Done { deleted }, None);
            }
            Ok(IdleCollected::Collected {
                deleted,
                left,
                stopped,
                ..
            }) => {
                let said = *reason.lock().unwrap_or_else(|p| p.into_inner());
                // Not stopped, and some left: the lease ended first.
                let why = said.filter(|_| stopped).unwrap_or(Stop::Lease);
                return (
                    Compacted::Stopped {
                        deleted,
                        left,
                        why: format!("stopped by {}", why.text()),
                    },
                    Some(why),
                );
            }
            Err(e) => {
                crate::metrics::inc(&crate::metrics::METRICS.history_collect_failures);
                if attempt == PASS_ATTEMPTS || !collector.lease_valid() || stop(false) {
                    return failed_under(cluster, hold, &waiting, e.to_string());
                }
                tokio::time::sleep(wait).await;
                wait *= 2;
            }
        }
    }
    (Compacted::Refused("no attempt left".into()), None)
}

/// Failures under a hold must not retry the version the acquisition
/// already replaced. Continue only while that hold still excludes wakes.
fn failed_under(
    cluster: &Cluster,
    hold: &LeaseHold,
    waiting: &Waiting,
    why: String,
) -> (Compacted, Option<Stop>) {
    let stop = if !hold.view().is_valid() {
        Stop::Lease
    } else if waiting() {
        Stop::Waiting
    } else if cluster.draining() {
        Stop::Drain
    } else {
        Stop::Failure
    };
    (
        Compacted::Stopped {
            deleted: 0,
            left: 0,
            why,
        },
        Some(stop),
    )
}

/// The actor an ownership record key names, if it can be told (a name
/// shortened with a hash cannot: never compacted).
pub(super) fn address_of(
    inner: &ServiceInner,
    cluster: &Cluster,
    key: &str,
) -> Option<ActorAddress> {
    let base = cluster.state_root().key(Family::Owners, "");
    let (class, encoded) = key.strip_prefix(&*base)?.split_once('/')?;
    let name = wasmkeep_storage::decode_segment(encoded)?;
    ActorAddress::new(&inner.tenant, class, &name).ok()
}

/// One of the loop's [`PASSES_AT_ONCE`] slots, held until the pass's job
/// ends (not only the loop's wait for it); giving it back wakes the loop.
struct Slot {
    _permit: tokio::sync::OwnedSemaphorePermit,
    cluster: Arc<Cluster>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.cluster.idle_passes.changed.notify_one();
    }
}

/// Takes due entries whenever a slot is free and runs each one's pass.
/// `app_epoch` is the epoch this runtime started with. Wakes when an entry
/// is added, a slot is given back, or the next entry comes due (at most
/// every [`TICK_MAX`]). Runs until the service is dropped or stops.
pub(super) async fn compaction_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: Arc<Cluster>,
    app_epoch: String,
) {
    let slots = Arc::new(tokio::sync::Semaphore::new(PASSES_AT_ONCE));
    loop {
        {
            let Some(inner) = service.upgrade() else {
                return;
            };
            if inner.mailboxes.is_closed() {
                return;
            }
            if !cluster.idle_compaction {
                cluster.idle_passes.keep_reseals();
            }
            if !cluster.idle_passes.is_paused() {
                while let Ok(permit) = Arc::clone(&slots).try_acquire_owned() {
                    let Some(entry) = cluster
                        .idle_passes
                        .take_due(now_ms(), 1, !cluster.idle_compaction)
                        .pop()
                    else {
                        break;
                    };
                    let slot = Slot {
                        _permit: permit,
                        cluster: Arc::clone(&cluster),
                    };
                    let (inner, cluster, epoch) =
                        (Arc::clone(&inner), Arc::clone(&cluster), app_epoch.clone());
                    tokio::spawn(async move {
                        let outcome = pass_one(&inner, &cluster, entry.clone(), epoch, slot).await;
                        settle(&cluster, entry, outcome);
                    });
                }
            }
        }
        // Until something changes, or the next entry comes due.
        let wait = cluster
            .idle_passes
            .next_due()
            .map_or(TICK_MAX, |due| {
                Duration::from_millis(due.saturating_sub(now_ms()).max(10))
            })
            .min(TICK_MAX);
        tokio::select! {
            () = cluster.idle_passes.changed.notified() => {}
            () = tokio::time::sleep(wait) => {}
        }
    }
}

fn retry_after(attempts: u32) -> Duration {
    RETRY_AFTER.saturating_mul(6_u32.saturating_pow(attempts))
}

/// Counts a pass's outcome, or puts its entry back for a passing obstacle
/// while it has tries left.
fn settle(cluster: &Cluster, mut entry: Entry, outcome: Compacted) {
    // A delete's erase is not given up for an actor in use here: an event
    // that acquires it forgets the entry, and the version check drops it.
    let why = match &outcome {
        Compacted::Retry(why) => Some(why.as_str()),
        Compacted::Busy if entry.erase => Some("in use on this node"),
        _ => None,
    };
    if let Some(why) = why
        && entry.attempts < RETRIES
    {
        tracing::debug!(key = %crate::logging::text(&entry.key), %why, "idle pass: tried again later");
        entry.due_ms = now_ms().saturating_add(
            u64::try_from(retry_after(entry.attempts).as_millis()).unwrap_or(u64::MAX),
        );
        entry.attempts += 1;
        cluster.idle_passes.push(entry);
        return;
    }
    if let Some(label) = outcome.label() {
        crate::metrics::idle_compaction(label);
    }
}

/// One entry: its job in the actor's mailbox, unless it is skipped first.
/// `slot` is given back when the job ends, or when it is not submitted.
async fn pass_one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    entry: Entry,
    app_epoch: String,
    slot: Slot,
) -> Compacted {
    if !cluster.idle_compaction && entry.reseal.is_none() {
        return Compacted::Refused("idle compaction is off on this node".into());
    }
    let known = entry.reseal.clone();
    let Some(address) = known.or_else(|| address_of(inner, cluster, &entry.key)) else {
        return Compacted::Refused("not an actor address that can be told back".into());
    };
    // ADR 0042, constraint 8: the pass rewrites the record twice, and an
    // idle expiry judges by the record's last-modified time. A version 1
    // record carries no idle origin; a version 2 one does, but the node
    // that collects reads it only for actors it refused or judged itself.
    // Either way the pass would restart the actor's idle clock: a class
    // with an idle limit is never compacted. A delete's erase is the
    // exception: its actor is empty, and nothing is left to expire.
    let limited = inner
        .expiry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(address.class());
    // So is what the pass over old history owes: its hold carries the origin.
    if !entry.erase && entry.reseal.is_none() && limited {
        return Compacted::Refused("the class has an idle limit".into());
    }
    // The erase owed a window after a delete is for a class without an
    // idle limit: with one, idle expiry's visits are the retry (#520).
    let mut entry = entry;
    if limited {
        entry.again_ms = None;
    }
    let deployed = read(&inner.classes).contains_key(address.class());
    if !deployed && entry.reseal.is_none() {
        return Compacted::Refused("the class is not deployed".into());
    }
    let _codeless = (!deployed).then(|| inner.codeless.admit(&address));
    if cluster.draining() {
        return Compacted::Refused("this node is draining".into());
    }
    // As idle expiry: no pass under rules the node could not apply (a
    // deploy it is behind on), nor before the app's gate was checked;
    // both pass.
    if inner
        .deploy_behind
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return Compacted::Retry("this node is behind the deployed version".into());
    }
    if cluster.app_unchecked() {
        return Compacted::Retry("the app's tombstone is not checked yet".into());
    }
    if let Some(why) = cluster.app_refusal() {
        return Compacted::Refused(why.into());
    }
    // A delete's erase is owed right after its release, while the stub it
    // left is often still resident: the job checks that stub itself (held
    // or running: busy).
    if (inner.mailboxes.contains(&address) && !entry.erase)
        || cluster.holds_here(&address)
        || cluster.is_parked(&address)
        || inner.sockets.has_open(&address)
    {
        return Compacted::Busy;
    }
    // A stale entry costs one read, not a resident slot.
    match current_version(cluster, &entry.key).await {
        Ok(Some(now)) if crate::cluster::same_version(&now, &entry.version.0) => {}
        Ok(_) => return Compacted::Changed,
        Err(why) => return Compacted::Retry(why),
    }
    // Admitted without evicting anyone: a node at its resident limit
    // tries again later.
    let share = inner.mailboxes.resident_share();
    if share.residents >= share.cap || share.process >= share.limit {
        return Compacted::Retry("this node is at its resident limit".into());
    }
    let waiting: Waiting = {
        let (weak, address) = (Arc::downgrade(inner), address.clone());
        Arc::new(move || {
            weak.upgrade()
                .is_some_and(|i| i.mailboxes.waiting(&address) > 0)
        })
    };
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(async move {
                    let _slot = slot;
                    state.idle_pass(entry, app_epoch, waiting).await
                })
            });
    let outcome = match tokio::time::timeout(PASS_WAIT, job).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(e)) => Compacted::Refused(e.to_string()),
        Err(_) => Compacted::Refused("the idle pass did not finish in time".into()),
    };
    match &outcome {
        Compacted::Done { deleted } => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), deleted, "idle history compacted");
        }
        Compacted::Continued { deleted, left } => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), deleted, left, "idle pass stopped at its deadline: continued later");
        }
        Compacted::Deferred { deleted, left } => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), deleted, left, "idle pass stopped at its deadline: its release is retried in the background, continued once it lands");
        }
        Compacted::Stopped { deleted, left, why } => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), deleted, left, %why, "idle pass stopped: not continued");
        }
        Compacted::Refused(why) | Compacted::Retry(why) => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), %why, "idle pass: not compacted");
        }
        Compacted::Changed | Compacted::Nothing | Compacted::Busy => {}
    }
    // The job's state let go, unless an event that came after it holds the
    // actor now: asked in a job of its own, behind any such event.
    if outcome != Compacted::Busy {
        let weak = Arc::downgrade(inner);
        let _ = inner
            .mailboxes
            .submit_if_resident(&address, move |state: &mut ActorState| {
                Box::pin(async move {
                    if state.held.is_none()
                        && state.live.is_none()
                        && let Some(inner) = weak.upgrade()
                    {
                        inner.mailboxes.hibernate(&state.address);
                    }
                })
            })
            .await;
    }
    outcome
}

/// The record's version now (one read of its metadata), `None` without a
/// record.
async fn current_version(cluster: &Cluster, key: &str) -> Result<Option<String>, String> {
    let path = cluster.location(key);
    match tokio::time::timeout(cluster.lease_attempt, cluster.store.head(&path)).await {
        Ok(Ok(meta)) => Ok(Some(format!(
            "{}\n{}",
            meta.e_tag.unwrap_or_default(),
            meta.version.unwrap_or_default()
        ))),
        Ok(Err(object_store::Error::NotFound { .. })) => Ok(None),
        Ok(Err(e)) => Err(format!("reading the ownership record: {e}")),
        Err(_) => Err("reading the ownership record: no answer".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &str, due_ms: u64) -> Entry {
        Entry {
            key: key.into(),
            generation: 1,
            snapshot_generation: 1,
            version: Version(format!("v-{key}")),
            released_ms: due_ms,
            due_ms,
            attempts: 0,
            continued: 0,
            fruitless: 0,
            erase: false,
            again_ms: None,
            reseal: None,
        }
    }

    #[test]
    fn the_queue_takes_what_is_due_first_and_keeps_one_per_actor() {
        let q = Queue::default();
        q.push(entry("b", 20));
        q.push(entry("a", 10));
        q.push(entry("c", 30));
        // A later release of `a` replaces its entry.
        q.push(entry("a", 25));
        assert_eq!(q.len(), 3);
        assert_eq!(q.next_due(), Some(20));
        assert!(q.take_due(19, 10, false).is_empty());
        let keys = |v: Vec<Entry>| v.into_iter().map(|e| e.key).collect::<Vec<_>>();
        assert_eq!(keys(q.take_due(30, 2, false)), ["b", "a"]);
        q.remove("c");
        assert!(q.take_due(30, 2, false).is_empty());
        assert_eq!(q.len(), 0);
    }

    /// A node with `--no-idle-compaction` runs what the pass over old history owes, and
    /// nothing else, whatever is in the queue and due before it.
    #[test]
    fn with_compaction_off_only_what_the_pass_over_old_history_owes_is_taken() {
        let q = Queue::default();
        q.push(entry("ordinary", 10));
        let owed = ActorAddress::new("t", "c", "owed").unwrap();
        q.push_reseal(entry("owed", 20), &owed);
        q.push(entry("another", 15));
        let keys = |v: Vec<Entry>| v.into_iter().map(|e| e.key).collect::<Vec<_>>();
        assert_eq!(keys(q.take_due(30, 9, true)), ["owed"]);
        assert_eq!(keys(q.take_due(30, 9, true)), [""; 0]);
        assert_eq!(keys(q.take_due(30, 9, false)), ["ordinary", "another"]);
    }

    #[test]
    fn push_absent_preserves_releases_and_armed_continuations() {
        let q = Queue::default();
        let mut released = entry("released", 50);
        released.attempts = 2;
        q.push(released.clone());
        assert_eq!(q.push_absent(entry("released", 0)), PushAbsent::Present);
        assert_eq!(q.entries(), vec![released]);
        q.arm(2, entry("armed", 10));
        assert_eq!(q.push_absent(entry("armed", 0)), PushAbsent::Present);
        assert!(q.armed_for("armed", 2));
        assert_eq!(q.len(), 1);
        assert_eq!(q.push_absent(entry("new", 0)), PushAbsent::Queued);
    }

    #[test]
    fn pre_acquisition_retries_back_off_five_thirty_and_one_eighty_seconds() {
        assert_eq!(
            (0..RETRIES).map(retry_after).collect::<Vec<_>>(),
            [5, 30, 180].map(Duration::from_secs)
        );
    }

    #[tokio::test]
    async fn a_busy_pass_without_acquisition_is_recovered_by_the_next_sweep() {
        use super::super::idle_sweep::{
            Sweep,
            tests::{fixture, released},
        };
        let (_dir, service, cluster) = fixture();
        let key = released(&cluster, "busy").await;
        let now = now_ms() + 3_600_000;
        let mut sweep = Sweep::default();
        sweep.round(&service.inner, &cluster, now).await;
        let entry = cluster.idle_passes.take_due(now, 1, false).pop().unwrap();
        let address = ActorAddress::new("default", "t", "busy").unwrap();
        let (end, stopped) = tokio::sync::oneshot::channel();
        let job = service.inner.mailboxes.submit(&address, |_| {
            Box::pin(async move {
                let _ = stopped.await;
            })
        });
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let outcome = pass_one(
            &service.inner,
            &cluster,
            entry.clone(),
            String::new(),
            Slot {
                _permit: slots.acquire_owned().await.unwrap(),
                cluster: Arc::clone(&cluster),
            },
        )
        .await;
        assert_eq!(outcome, Compacted::Busy);
        settle(&cluster, entry, outcome);
        end.send(()).unwrap();
        job.await.unwrap();
        service.inner.mailboxes.hibernate(&address);
        tokio::time::timeout(Duration::from_secs(2), async {
            while service.inner.mailboxes.contains(&address) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(cluster.idle_passes.entries().is_empty());
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.entries()[0].key, key);
    }

    fn hold(key: &str, generation: u64) -> Hold {
        Hold {
            key: key.into(),
            generation,
            version: Version(format!("held-{generation}")),
            previous: None,
            died_at_ms: None,
            head: Default::default(),
        }
    }

    /// The hold of `key` at `generation`, its acknowledged head at `txid`.
    fn hold_at(key: &str, generation: u64, txid: u64) -> Hold {
        let mut hold = hold(key, generation);
        hold.head.acknowledged = Some(Position::Known {
            generation,
            txid,
            checksum: 1,
        });
        hold
    }

    /// An erase owed after a delete is finished by that hold's release
    /// only while its head is still the snapshot at the reset: a write
    /// since keeps the ordinary window for what it wrote. Any acquisition
    /// forgets it, and it is taken once.
    #[test]
    fn an_owed_erase_is_taken_only_by_the_deleting_holds_release_at_its_snapshot() {
        let q = Queue::default();
        let at = SegmentId {
            generation: 4,
            txid: 9,
        };
        q.owe_erase("k", at);
        assert!(q.take_owed(&hold_at("k", 4, 9)));
        assert!(!q.take_owed(&hold_at("k", 4, 9)), "taken once");
        q.owe_erase("k", at);
        assert!(!q.take_owed(&hold_at("k", 4, 10)), "written since");
        q.owe_erase("k", at);
        assert!(!q.take_owed(&hold_at("k", 5, 9)), "another hold");
        q.owe_erase("k", at);
        assert!(!q.take_owed(&hold("k", 4)), "unverified head");
        q.owe_erase("k", at);
        q.acquired("k");
        assert!(!q.take_owed(&hold_at("k", 4, 9)), "acquired since");
        // A newer delete's erase owed, then an older one's giving up: the
        // newer one stays owed.
        q.owe_erase("k", at);
        q.owe_erase(
            "k",
            SegmentId {
                generation: 4,
                txid: 5,
            },
        );
        assert!(q.take_owed(&hold_at("k", 4, 9)), "the newest reset stays");
    }

    /// #724, item 3: the release of an earlier hold, handled after a later
    /// hold of the same actor owed its erase (its answer late, or read
    /// back), leaves the later one's owed erase for its own release.
    #[test]
    fn an_earlier_holds_release_leaves_a_later_holds_owed_erase() {
        let q = Queue::default();
        q.owe_erase(
            "k",
            SegmentId {
                generation: 5,
                txid: 9,
            },
        );
        assert!(!q.take_owed(&hold_at("k", 4, 9)), "another hold");
        assert!(q.owes("k"), "taken by an earlier hold's release");
        assert!(q.take_owed(&hold_at("k", 5, 9)));
    }

    #[test]
    fn an_armed_continuation_is_queued_only_by_its_own_holds_release() {
        let q = Queue::default();
        let next = Entry {
            continued: 1,
            ..entry("k", 0)
        };
        // Another hold's release (another generation): nothing queued, and
        // the pass that armed it learns it was not.
        q.arm(7, next.clone());
        q.continue_from(&hold("k", 8), Version("v8".into()), 1_000);
        assert_eq!(q.len(), 0);
        assert!(!q.disarm("k"));
        // Its own release: queued on the version and generation it wrote,
        // for the writer's generation, `CONTINUE_AFTER` later.
        q.arm(7, next.clone());
        q.continue_from(&hold("k", 7), Version("v7".into()), 1_000);
        assert!(q.disarm("k"));
        let queued = q.entries();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            (
                queued[0].generation,
                queued[0].snapshot_generation,
                queued[0].version.0.as_str(),
                queued[0].due_ms,
                queued[0].continued
            ),
            (7, 1, "v7", 1_000 + CONTINUE_AFTER.as_millis() as u64, 1)
        );
        // Disarmed: a release landing later (in the background) queues
        // nothing more, and a release with nothing armed neither.
        q.clear();
        q.continue_from(&hold("k", 7), Version("v7".into()), 2_000);
        assert_eq!(q.len(), 0);
        assert!(!q.disarm("k"));
    }

    /// The erase owed a window after a delete (#520), armed by a second
    /// erase that was counted `done`: queued by that pass's own release
    /// at its own due time (not `CONTINUE_AFTER` later), never by another
    /// hold's, and never counted again, whether its release landed in the
    /// pass, in the background, or not at all.
    #[test]
    fn the_erase_owed_a_window_after_a_delete_keeps_its_due_time() {
        let q = Queue::default();
        let again = Entry {
            erase: true,
            ..entry("k", 50_000)
        };
        let counts = continued_stopped();
        q.arm_counted(7, again.clone(), true);
        q.continue_from(&hold("k", 8), Version("v8".into()), 1_000);
        assert_eq!(q.len(), 0, "another hold's release queues nothing");
        q.continue_from(&hold("k", 7), Version("v7".into()), 1_000);
        assert!(q.disarm("k"));
        let queued = q.entries();
        assert_eq!(
            (
                queued[0].generation,
                queued[0].snapshot_generation,
                queued[0].version.0.as_str(),
                queued[0].due_ms,
                queued[0].erase,
                queued[0].again_ms,
            ),
            (7, 1, "v7", 50_000, true, None)
        );
        // Released in the background, landed or cleared: not counted.
        q.clear();
        q.arm_counted(7, again.clone(), true);
        assert_eq!(q.detach("k", 7), None);
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 1_000),
            Some(true)
        );
        q.clear();
        q.arm_counted(7, again.clone(), true);
        assert_eq!(q.detach("k", 7), None);
        assert!(!q.end_armed("k", Some(7)));
        q.arm_counted(7, again, true);
        assert_eq!(q.detach("k", 7), None);
        assert_eq!(q.end_all_armed(), 0);
        assert_eq!(continued_stopped(), counts);
    }

    fn counted(outcome: &str) -> u64 {
        crate::metrics::METRICS
            .idle_compactions
            .get(&[("outcome", outcome)])
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn continued_stopped() -> (u64, u64) {
        (counted("continued"), counted("stopped"))
    }

    /// A pass whose release came back pending: its continuation stays
    /// armed, and the background release landing queues it, on the
    /// version it wrote and its hold's generation, counting the pass
    /// `continued` there and only there.
    #[test]
    fn a_release_pending_then_landed_queues_the_continuation() {
        let q = Queue::default();
        let next = Entry {
            continued: 1,
            ..entry("k", 0)
        };
        q.arm(7, next);
        let (continued, stopped) = continued_stopped();
        assert_eq!(q.detach("k", 7), None, "deferred");
        assert!(q.armed("k"));
        assert_eq!(continued_stopped(), (continued, stopped));
        // Another hold's release (another generation) queues nothing.
        assert_eq!(
            q.continue_from(&hold("k", 8), Version("v8".into()), 1_000),
            None
        );
        assert_eq!(q.len(), 0);
        assert!(q.armed("k"));
        // Its own, landing in the background.
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 1_000),
            Some(true)
        );
        assert!(!q.armed("k"), "nobody else ends it");
        let queued = q.entries();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            (
                queued[0].generation,
                queued[0].snapshot_generation,
                queued[0].version.0.as_str(),
                queued[0].due_ms,
                queued[0].continued
            ),
            (7, 1, "v7", 1_000 + CONTINUE_AFTER.as_millis() as u64, 1)
        );
        assert_eq!(continued_stopped(), (continued + 1, stopped));
        // Landing again (it cannot, but) queues nothing more.
        q.clear();
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 2_000),
            None
        );
        assert_eq!(q.len(), 0);
    }

    /// A release that landed in the background before the pass learned it
    /// was pending: the pass finds it queued, as for a release that
    /// landed at once, and counts itself.
    #[test]
    fn a_release_landed_before_the_pass_detached_counts_in_the_pass() {
        let q = Queue::default();
        q.arm(7, entry("k", 0));
        let counts = continued_stopped();
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 1_000),
            None
        );
        assert_eq!(q.detach("k", 7), Some(true));
        assert_eq!(q.len(), 1);
        assert_eq!(continued_stopped(), counts, "the pass counts it");
        // Cleared before the pass detached: not continued.
        q.arm(9, entry("j", 0));
        assert!(
            !q.end_armed("j", Some(9)),
            "not detached: the pass counts it"
        );
        assert_eq!(q.detach("j", 9), Some(false));
        // Nothing armed at all.
        assert_eq!(q.detach("i", 3), Some(false));
        assert_eq!(continued_stopped(), counts);
    }

    /// A continuation queued from a record read back forgets the actor's
    /// entry only while it is still armed for that hold: an acquisition
    /// here in between (which cleared it) keeps the entry a writer's
    /// release queued since.
    #[test]
    fn a_read_back_forgets_the_actor_entry_only_while_armed() {
        let q = Queue::default();
        q.arm(7, entry("k", 0));
        assert_eq!(q.detach("k", 7), None);
        q.acquired("k");
        q.push(entry("k", 5));
        assert_eq!(
            q.continue_at("k", 7, Version("v7".into()), 1_000, true),
            None
        );
        assert_eq!(q.entries(), [entry("k", 5)], "the writer's entry stays");
        // Still armed: the stale entry is replaced by the continuation.
        q.arm(7, entry("j", 0));
        q.push(entry("j", 5));
        assert_eq!(q.detach("j", 7), None);
        assert_eq!(
            q.continue_at("j", 7, Version("v7".into()), 1_000, true),
            Some(true)
        );
        let j: Vec<Entry> = q.entries().into_iter().filter(|e| e.key == "j").collect();
        assert_eq!(j.len(), 1);
        assert_eq!((j[0].generation, j[0].version.0.as_str()), (7, "v7"));
    }

    /// Pending, then superseded: the armed entry is cleared (only for its
    /// own hold's generation), nothing is queued, the pass counts
    /// `stopped`.
    #[test]
    fn a_release_pending_then_superseded_clears_the_continuation() {
        let q = Queue::default();
        q.arm(7, entry("k", 0));
        assert_eq!(q.detach("k", 7), None);
        let (continued, stopped) = continued_stopped();
        assert!(!q.end_armed("k", Some(8)), "another hold's");
        assert!(q.armed("k"));
        assert!(q.end_armed("k", Some(7)));
        assert!(!q.armed("k"));
        assert_eq!(continued_stopped(), (continued, stopped + 1));
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 1_000),
            None
        );
        assert_eq!(q.len(), 0);
        assert!(!q.end_armed("k", Some(7)), "counted once");
        assert_eq!(continued_stopped(), (continued, stopped + 1));
    }

    /// Pending, then an acquisition of the key here: cleared, whatever
    /// generation armed it, along with any entry of the key; a
    /// continuation already queued and not yet collected by its pass is
    /// the queue's (the acquisition removed its entry).
    #[test]
    fn a_release_pending_then_an_acquisition_clears_the_continuation() {
        let q = Queue::default();
        q.arm(7, entry("k", 0));
        assert_eq!(q.detach("k", 7), None);
        q.push(entry("k", 5));
        let (continued, stopped) = continued_stopped();
        q.acquired("k");
        assert!(!q.armed("k"));
        assert_eq!(q.len(), 0);
        assert_eq!(continued_stopped(), (continued, stopped + 1));
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 1_000),
            None
        );
        assert_eq!(q.len(), 0);
    }

    /// A lapse clears every armed continuation, counting only the passes
    /// detached from theirs (the others count themselves, `stopped`).
    #[test]
    fn a_lapse_clears_every_armed_continuation() {
        let q = Queue::default();
        q.arm(7, entry("k", 0));
        q.arm(3, entry("j", 0));
        assert_eq!(q.detach("k", 7), None);
        let (continued, stopped) = continued_stopped();
        assert_eq!(q.end_all_armed(), 1);
        assert!(!q.armed("k") && !q.armed("j"));
        assert_eq!(continued_stopped(), (continued, stopped + 1));
        assert_eq!(q.detach("j", 3), Some(false));
        assert_eq!(
            q.continue_from(&hold("k", 7), Version("v7".into()), 1_000),
            None
        );
        assert_eq!(q.len(), 0);
    }

    #[test]
    fn a_continuation_the_full_queue_refuses_is_said_not_queued() {
        let q = Queue::default();
        for i in 0..QUEUE_MAX as u64 {
            assert!(q.push(entry(&format!("k{i}"), 1_000 + i)));
        }
        q.arm(2, entry("new", 0));
        q.continue_from(&hold("new", 2), Version("v2".into()), 1_000);
        assert!(!q.disarm("new"), "refused, so not continued");
        assert_eq!(q.len(), QUEUE_MAX);
        // Its release landing in the background: counted `stopped` there.
        q.arm(2, entry("late", 0));
        assert_eq!(q.detach("late", 2), None);
        let (continued, stopped) = continued_stopped();
        assert_eq!(
            q.continue_from(&hold("late", 2), Version("v2".into()), 1_000),
            Some(false)
        );
        assert!(!q.armed("late"));
        assert_eq!(continued_stopped(), (continued, stopped + 1));
    }

    #[test]
    fn a_full_queue_refuses_a_new_actor_and_keeps_the_older_entries() {
        let q = Queue::default();
        for i in 0..QUEUE_MAX as u64 {
            assert!(q.push(entry(&format!("k{i}"), 1_000 + i)));
        }
        let dropped = crate::metrics::METRICS
            .idle_passes_dropped
            .load(std::sync::atomic::Ordering::Relaxed);
        assert!(!q.push(entry("new", 5_000_000)), "refused");
        assert_eq!(
            crate::metrics::METRICS
                .idle_passes_dropped
                .load(std::sync::atomic::Ordering::Relaxed),
            dropped + 1
        );
        assert_eq!(q.len(), QUEUE_MAX);
        // An actor already there is still replaced.
        assert!(q.push(entry("k0", 2_000_000)));
        let first = q.take_due(u64::MAX, 1, false);
        assert_eq!(first[0].key, "k1", "k0 moved behind the others");
        q.clear();
        assert_eq!(q.len(), 0);
    }
}
