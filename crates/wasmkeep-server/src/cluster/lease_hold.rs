//! This node's hold on an actor (ADR 0020): its ownership record
//! `owners/<tenant>/<class>/<name>`, written when the actor changes hands.
//! A hold is valid while it exists here and this node's lease is valid,
//! without renewals; it ends with a release (hibernation, a drain, a move,
//! a clean stop) that names nobody in the record.
//!
//! Releases that fail or whose outcome is unknown, and acquisitions whose
//! outcome is unknown, wait in this node's set of pending releases
//! ([`Pending`]), retried in the background while the node lease is valid.
//! One lock per actor orders an acquisition and the resolution of an
//! unresolved acquire of the same actor.
//!
//! A hold whose actor hibernates with sockets open on this node is parked
//! instead (ADR 0024): it stops acting, and its record keeps naming this
//! node until a wake acquires it again (at a new generation) or the last
//! socket, a drain, a move, a lapse or a clean stop releases it.

use std::sync::Weak;
use std::sync::atomic::{AtomicUsize, Ordering};

use wasmkeep_cluster::app_format::{self, AppFormat};
use wasmkeep_cluster::hold_cell::{self, Late};
pub(super) use wasmkeep_cluster::holds::PendingEntry;
use wasmkeep_cluster::holds::{Parked, Retried, Validity};
use wasmkeep_cluster::local_heads::{LocalHeads, Requirement};
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, Naming, ReleaseAnswer, Released, Rewritten, WITNESS_FORMAT_TTL_MS,
};
use wasmkeep_cluster::recorded_head::Position;

use super::*;

/// One hold's state: the record hold while this node keeps it.
type Cell = Arc<Mutex<Option<Hold>>>;

/// This node's lease validity, shared with every hold (see
/// [`LeaseView::is_valid`]): `wasmkeep_cluster::holds::Validity` (until when
/// the lease is valid, and the epoch a lapse moves), in a watch channel so
/// waiters learn of every change. One value: a read never sees a new
/// validity with an old epoch.
#[derive(Debug)]
pub(crate) struct NodeValidity(tokio::sync::watch::Sender<Validity>);

impl NodeValidity {
    pub(crate) fn new() -> Self {
        Self(tokio::sync::watch::Sender::new(Validity::default()))
    }

    /// The validity as of now.
    pub(crate) fn get(&self) -> Validity {
        *self.0.borrow()
    }

    /// For how long the lease is valid yet (ms), by the clock that ends it first.
    pub(crate) fn left_ms(&self) -> u64 {
        self.get().left_ms(now())
    }

    /// Until when the lease is valid (ms, this node's wall clock).
    #[cfg(test)]
    pub(crate) fn until(&self) -> Option<u64> {
        self.get().until.map(|until| until.wall_ms)
    }

    /// The current epoch: a hold acquired now records it.
    pub(crate) fn epoch(&self) -> u64 {
        self.get().epoch
    }

    /// Whether the lease is valid now.
    pub(crate) fn valid(&self) -> bool {
        self.get().valid(now())
    }

    /// Whether a hold acquired in `epoch` may act now.
    pub(crate) fn valid_in(&self, epoch: u64) -> bool {
        self.get().valid_in(epoch, now())
    }

    /// Records a lease write's outcome ([`Validity::publish`]); `true` if
    /// the lease had run out since, and every hold must end.
    pub(crate) fn publish(&self, until: Option<Until>) -> bool {
        let now = now();
        let mut lapsed = false;
        self.0.send_modify(|v| lapsed = v.publish(until, now));
        lapsed
    }

    /// Makes the lease invalid at once, for every hold so far.
    pub(crate) fn invalidate(&self) {
        self.0.send_modify(Validity::invalidate);
    }

    /// `request`, given up (`None`) as soon as the lease of `epoch`, the one
    /// it was decided under, is not valid any more. For a DELETE that goes on
    /// behind its actor: the bucket's client sends one again after an error,
    /// for minutes, and a restore of the whole app, which waits only for what
    /// a node sent under its lease, may write the same key again.
    pub(crate) async fn while_valid<T>(
        &self,
        epoch: u64,
        request: impl Future<Output = T>,
    ) -> Option<T> {
        let mut changes = self.subscribe();
        let mut request = std::pin::pin!(request);
        loop {
            // Marked seen before the check, as in `LeaseHold::expiry`.
            let left = changes.borrow_and_update().left_ms(now());
            if !self.valid_in(epoch) {
                return None;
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
            tokio::select! {
                done = going => return done,
                () = tokio::time::sleep(Duration::from_millis(left)) => {}
                changed = changes.changed() => {
                    if changed.is_err() {
                        return None;
                    }
                }
            }
        }
    }

    /// Wakes on every change.
    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<Validity> {
        self.0.subscribe()
    }

    /// Sets the validity directly (tests).
    #[cfg(test)]
    pub(crate) fn set_until(&self, until_ms: Option<u64>) {
        let now = now();
        let until = until_ms.map(|wall_ms| Until {
            wall_ms,
            steady_ms: (now.steady_ms.saturating_add(wall_ms)).saturating_sub(now.wall_ms),
        });
        self.0.send_modify(|v| v.until = until);
    }

    /// Moves the epoch alone (tests).
    #[cfg(test)]
    pub(crate) fn bump_epoch(&self) {
        self.0.send_modify(|v| v.epoch = v.epoch.wrapping_add(1));
    }
}

/// This node's pending releases and unresolved acquires, its live holds,
/// and its lock per actor.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    entries: Mutex<Vec<PendingEntry>>,
    /// Live holds by record key.
    holds: Mutex<HashMap<String, Cell>>,
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Releases sent and not answered yet.
    in_flight: Arc<AtomicUsize>,
    /// Acquisitions that may write a record without a head, until their hold is registered.
    taken_without_head: Arc<AtomicUsize>,
    /// Holds parked by hibernations with sockets open (ADR 0024), each
    /// with its actor's address. Locked after `holds` and `entries`, never
    /// before.
    parked: Mutex<Parked<ActorAddress>>,
    /// The heads ended holds froze, by key (ADR 0035, section 2).
    /// Locked after `holds`, never before, and never with `entries` or
    /// `parked` held.
    local: Mutex<LocalHeads>,
    /// The app's ownership format as last read, and the lease epoch it
    /// was read in (ADR 0035, section 5): read again in each new epoch.
    format: Mutex<Option<(u64, AppFormat)>>,
    /// Per actor key, successive visibility refusals and until when the
    /// next cycle waits (ADR 0035, section 3). Kept until a verified
    /// activation on this node or swept once the entry has aged
    /// [`COOLDOWN_KEPT`] after its last step ended (issue #484, item 4).
    cooldowns: Mutex<Cooldowns>,
}

/// Past this many actors with a cooldown, a refusal of a new one first
/// drops the entries whose last step ended more than [`COOLDOWN_KEPT`]
/// ago (issue #484, item 4). An entry still cooling down, or ended less
/// than that ago, is never dropped, whatever the count.
pub(crate) const COOLDOWNS_MAX: usize = 10_000;

/// How long to keep an entry after its last step ends. A refusal
/// within this margin keeps its
/// backoff step. Twice the longest step's base (30 s; with its jitter, up
/// to 36 s), so the margin is more than the step itself.
pub(crate) const COOLDOWN_KEPT: Duration = Duration::from_secs(60);

/// At most one sweep of the cooldowns this often: past
/// [`COOLDOWNS_MAX`] entries all still cooling (an incident refusing
/// more actors than that within a minute), the map is not swept on every
/// refusal, and is swept again once they are done.
pub(crate) const COOLDOWN_SWEEP_EVERY: Duration = Duration::from_secs(5);

/// The cooldowns of [`Pending`], and when the next sweep may run.
#[derive(Debug, Default)]
struct Cooldowns {
    by_key: HashMap<String, (u32, tokio::time::Instant, Cooldown)>,
    next_sweep: Option<tokio::time::Instant>,
}

impl Cooldowns {
    fn sweep(&mut self, now: tokio::time::Instant) {
        if self.by_key.is_empty() || self.next_sweep.is_some_and(|at| now < at) {
            return;
        }
        // Forgetting a refusal resets backoff and makes was_refused false.
        // Expiry then uses the record's last write as the idle origin,
        // which can delay expiry but never bring it forward (#484).
        self.by_key
            .retain(|_, (_, until, _)| *until + COOLDOWN_KEPT > now);
        self.next_sweep = Some(now + COOLDOWN_SWEEP_EVERY);
    }
}

/// Why an actor's acquisitions wait ([`Pending::cooldown`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cooldown {
    /// Its recorded head was not visible in the bucket (ADR 0035).
    Visibility,
    /// Its witness's store did not answer, or answered as another store
    /// (ADR 0046).
    Witness,
}

/// Records the parked set's size moving from `before` to `after` in the
/// `wasmkeep_parked_records` gauge (shared by every node of a process).
fn parked_moved(before: usize, after: usize) {
    let m = &crate::metrics::METRICS.parked_records;
    if after > before {
        m.fetch_add(
            u64::try_from(after - before).unwrap_or(0),
            Ordering::Relaxed,
        );
    } else if before > after {
        m.fetch_sub(
            u64::try_from(before - after).unwrap_or(0),
            Ordering::Relaxed,
        );
    }
}

impl Pending {
    /// Adds an entry; an unresolved acquire of the same write already
    /// there is kept once ([`wasmkeep_cluster::holds::add`]).
    pub(super) fn push(&self, entry: PendingEntry) {
        wasmkeep_cluster::holds::add(
            &mut self.entries.lock().unwrap_or_else(|p| p.into_inner()),
            entry,
        );
    }

    /// Whether no release or acquire waits for its outcome, none is in
    /// flight, and no record is parked (ADR 0024: a drain is drained, and a
    /// clean stop's releases done, only with none left).
    pub(crate) fn is_empty(&self) -> bool {
        self.none_left(|_| true)
    }

    /// Whether no entry that `counts` is in the set, no record is parked and
    /// nothing is in flight, at one moment. Whoever takes something out of
    /// the set or the parked records is counted in flight from before, and
    /// until it has put back what is left: so the count is read last, with
    /// both locked. Read before, a pass that begins in between has taken the
    /// entries by the time they are looked for.
    fn none_left(&self, counts: impl Fn(&PendingEntry) -> bool) -> bool {
        let entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        let parked = self.parked();
        !entries.iter().any(counts)
            && parked.is_empty()
            && self.in_flight.load(Ordering::SeqCst) == 0
    }

    /// Takes every entry out for a pass, which puts back those that stay
    /// before it drops the count.
    fn take_entries(&self) -> (InFlight, Vec<PendingEntry>) {
        let pass = InFlight::start(&self.in_flight);
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        (pass, std::mem::take(&mut *entries))
    }

    /// Whether no release waits for its outcome or is in flight, and no
    /// record is parked: what a clean stop waits for before it writes the
    /// node lease `released`. Unresolved acquires are not waited for: that
    /// write frees a record one of them left naming this node, landed or
    /// still to land, as it frees one whose release did not land.
    fn releases_empty(&self) -> bool {
        self.none_left(|e| !matches!(e, PendingEntry::Unresolved { .. }))
    }

    /// Runs `act` with the live set locked: it is given how many releases are
    /// in flight (tests).
    #[cfg(test)]
    pub(super) fn with_live_set_locked<T>(&self, act: impl FnOnce(&AtomicUsize) -> T) -> T {
        let _holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        act(&self.in_flight)
    }

    /// Whether a release or an unresolved acquire waits in the set.
    pub(super) fn has_entries(&self) -> bool {
        !self
            .entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    fn local(&self) -> std::sync::MutexGuard<'_, LocalHeads> {
        self.local.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The preparation of an acquisition of `key` at `attempted` (ADR
    /// 0035, section 2), after its authoritative read found `record`:
    /// refused while a live hold of the actor remains here (it is ending:
    /// its frozen head is not registered yet); otherwise the local
    /// evidence it carries, if any, reserved until the acquisition
    /// finishes.
    fn prepare(
        &self,
        key: &str,
        record: Option<&OwnerRecord>,
        attempted: u64,
        node: &str,
        instance: &str,
    ) -> Result<Option<(Requirement, u64)>, AcquireError> {
        let holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        if holds
            .get(key)
            .is_some_and(|c| c.lock().unwrap_or_else(|p| p.into_inner()).is_some())
        {
            return Err(AcquireError::LocalHold);
        }
        let mut local = self.local();
        // With the generation of the hold that froze it: `Owners` combines
        // it with the record's own by lineage.
        Ok(local
            .prepare(key, record, attempted, node, instance)
            .zip(local.get(key).map(|e| e.generation)))
    }

    /// Whether `key` is cooling down after visibility refusals (ADR 0035,
    /// section 3): how long until its next cycle may start.
    pub(crate) fn cooldown(&self, key: &str) -> Option<(Duration, Cooldown)> {
        let cooldowns = self.cooldowns.lock().unwrap_or_else(|p| p.into_inner());
        let (_, until, why) = cooldowns.by_key.get(key)?;
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        (!left.is_zero()).then_some((left, *why))
    }

    /// A visibility refusal of `key`: the next cycle waits 1, 2, 4, 8, 16,
    /// then 30 s, with up to 20 percent more.
    pub(crate) fn refused(&self, key: &str) {
        self.cool_down(key, Cooldown::Visibility);
    }

    /// A takeover of `key` that waits for its witness's store (ADR 0046):
    /// the same steps as a visibility refusal.
    pub(crate) fn witness_wait(&self, key: &str) {
        self.cool_down(key, Cooldown::Witness);
    }

    /// Age out finished entries even when no further refusal arrives.
    pub(crate) fn sweep_cooldowns(&self) {
        self.cooldowns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sweep(tokio::time::Instant::now());
    }

    fn cool_down(&self, key: &str, why: Cooldown) {
        const STEPS: [u64; 6] = [1, 2, 4, 8, 16, 30];
        let mut cooldowns = self.cooldowns.lock().unwrap_or_else(|p| p.into_inner());
        let cooldowns = &mut *cooldowns;
        let now = tokio::time::Instant::now();
        if cooldowns.by_key.len() >= COOLDOWNS_MAX && !cooldowns.by_key.contains_key(key) {
            cooldowns.sweep(now);
        }
        let entry =
            cooldowns
                .by_key
                .entry(key.to_owned())
                .or_insert((0, tokio::time::Instant::now(), why));
        let step = STEPS[usize::try_from(entry.0)
            .unwrap_or(usize::MAX)
            .min(STEPS.len() - 1)];
        entry.0 = entry.0.saturating_add(1);
        entry.1 = tokio::time::Instant::now() + crate::replica::jittered(Duration::from_secs(step));
        entry.2 = why;
    }

    /// Whether `key` was refused for visibility since its last verified
    /// activation (its record may carry an earlier idle origin).
    pub(crate) fn was_refused(&self, key: &str) -> bool {
        self.cooldowns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_key
            .contains_key(key)
    }

    /// A verified activation of `key`: its cooldown ends.
    pub(crate) fn clear_cooldown(&self, key: &str) {
        self.cooldowns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_key
            .remove(key);
    }

    /// How many actors have a cooldown entry (tests).
    #[cfg(test)]
    pub(crate) fn cooldowns_len(&self) -> usize {
        self.cooldowns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_key
            .len()
    }

    /// A release of `hold` landed: its frozen head's entry ends, once no
    /// acquisition that read it is unfinished.
    fn release_landed(&self, hold: &Hold) {
        self.local().released(&hold.key, hold.generation);
    }

    /// The acquisition of `key` at `attempted` finished without a hold.
    fn acquisition_finished(&self, key: &str, attempted: u64) {
        self.local().finished(key, attempted);
    }

    /// The local evidence of `key` (tests).
    #[cfg(test)]
    pub(crate) fn local_head(&self, key: &str) -> Option<Requirement> {
        self.local().get(key).map(|e| e.requirement)
    }

    fn parked(&self) -> std::sync::MutexGuard<'_, Parked<ActorAddress>> {
        self.parked.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Moves the hold in `cell` from the live set to the parked set in one
    /// step, under the live set's lock, if `valid` says it may still act
    /// (ADR 0024, section 1): the key is never in neither set, so a lapse
    /// ending every hold, or the resolver, cannot miss it. Returns what to
    /// release instead: the hold, if it may not act any more, or a hold
    /// parked earlier for the same key.
    fn park(
        &self,
        key: &str,
        cell: &Cell,
        address: ActorAddress,
        valid: impl Fn() -> bool,
    ) -> Option<Hold> {
        let mut holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        let hold = hold_cell::end(cell);
        if let Some(hold) = &hold {
            self.local().register(hold);
        }
        if holds.get(key).is_some_and(|c| Arc::ptr_eq(c, cell)) {
            holds.remove(key);
        }
        let hold = hold?;
        if !valid() {
            return Some(hold);
        }
        let mut parked = self.parked();
        let before = parked.len();
        let earlier = parked.park(hold, address);
        parked_moved(before, parked.len());
        earlier
    }

    /// A wake's outcome for `key` (ADR 0024, section 2): drops the parked
    /// hold if the acquisition may have moved the record. The generation of
    /// the one dropped, if one was.
    fn after_wake(&self, key: &str, acquired: &Result<Hold, AcquireError>) -> Option<u64> {
        let mut parked = self.parked();
        let before = parked.len();
        let dropped = parked.after_wake(key, acquired);
        parked_moved(before, parked.len());
        dropped.map(|(hold, _)| hold.generation)
    }

    /// The generation of a parked hold of `key` that ended with its
    /// witness's backlog empty (ADR 0046): its wake gives no tail.
    fn parked_drained(&self, key: &str) -> Option<u64> {
        self.parked()
            .iter()
            .find(|(h, _)| {
                h.key == key
                    && h.head.peers.drained
                    && h.head.peers.witness.is_some()
                    && h.head.peers.tail.is_none()
            })
            .map(|(h, _)| h.generation)
    }

    /// Takes the parked hold of `key` out (at `generation`, if given).
    fn take_parked(&self, key: &str, generation: Option<u64>) -> Option<Hold> {
        let mut parked = self.parked();
        let before = parked.len();
        let taken = match generation {
            Some(g) => parked.take_at(key, g),
            None => parked.take(key),
        };
        parked_moved(before, parked.len());
        taken.map(|(hold, _)| hold)
    }

    /// Whether a hold of `key` is held here at `generation`, live or
    /// parked: what the resolver of an unresolved acquire asks. A live hold
    /// counts at any generation (ADR 0020); a parked one only at its own
    /// (ADR 0024, section 3).
    fn held_at(&self, key: &str, generation: u64) -> bool {
        self.holds(key) || self.parked().holds_at(key, generation)
    }

    /// Actors whose lock has a handle somewhere (tests).
    #[cfg(test)]
    pub(crate) fn locks_in_use(&self) -> usize {
        self.locks.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// The lock of the actor whose record is `key` (ADR 0020, section 3):
    /// an acquisition and the resolver of an unresolved acquire take it
    /// for their whole read and write. Its map entry goes when its last
    /// handle does, so the map holds only locks in use.
    pub(super) fn lock_of(&self, key: &str) -> ActorLock<'_> {
        let mut locks = self.locks.lock().unwrap_or_else(|p| p.into_inner());
        let lock = Arc::clone(locks.entry(key.to_owned()).or_default());
        ActorLock {
            pending: self,
            key: key.to_owned(),
            lock,
        }
    }

    /// The actor's lock, taken for the release of a hold that is dropped,
    /// if nobody has it: the actor's next acquisition here then waits for
    /// that release ([`LeaseHold`]'s drop).
    fn lock_for_release(cluster: &Arc<Cluster>, key: &str) -> Option<ReleaseLock> {
        let mut locks = cluster
            .pending
            .locks
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let lock = Arc::clone(locks.entry(key.to_owned()).or_default());
        // Free, so in the map for this alone, or for handles that have not
        // asked yet. Not free: its handle takes the entry out.
        let taken = Arc::clone(&lock).try_lock_owned().ok()?;
        Some(ReleaseLock {
            cluster: Arc::clone(cluster),
            key: key.to_owned(),
            lock,
            taken: Some(taken),
        })
    }

    /// Lets one handle of the lock of `key` go, and its map entry if it was
    /// the last.
    fn let_go(&self, key: &str, lock: &mut Arc<tokio::sync::Mutex<()>>) {
        // Under the map's lock, as every new handle is made: the count read
        // here cannot change before the entry goes.
        let mut locks = self.locks.lock().unwrap_or_else(|p| p.into_inner());
        // This handle's reference is let go here too, under the same lock
        // (a placeholder takes its place), so two handles dropped at once
        // cannot both see the other still there.
        let lock = std::mem::take(lock);
        // The map's and this one: no other handle.
        if Arc::strong_count(&lock) == 2 {
            locks.remove(key);
        }
        drop(lock);
        drop(locks);
    }

    fn register(&self, key: &str, cell: &Cell) {
        self.holds
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.to_owned(), Arc::clone(cell));
    }

    /// Freezes `cell` and removes it from the live set in one step under
    /// the live set's lock (the order [`Self::end_all`] and [`Self::park`]
    /// use): the hold, its head frozen, if it was still there.
    fn take_out(&self, key: &str, cell: &Cell) -> Option<Hold> {
        let mut holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        let hold = hold_cell::end(cell);
        if let Some(hold) = &hold {
            self.local().register(hold);
        }
        if holds.get(key).is_some_and(|c| Arc::ptr_eq(c, cell)) {
            holds.remove(key);
        }
        hold
    }

    /// The heads of `key`'s pending releases and parked hold, as frozen
    /// when each ended (tests of ADR 0035, section 2).
    #[cfg(test)]
    pub(crate) fn frozen_heads(&self, key: &str) -> Vec<Option<Position>> {
        let mut heads: Vec<Option<Position>> = self
            .entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(|e| match e {
                PendingEntry::Release(hold) if hold.key == key => Some(hold.head.acknowledged),
                _ => None,
            })
            .collect();
        heads.extend(
            self.parked()
                .iter()
                .filter(|(hold, _)| hold.key == key)
                .map(|(hold, _)| hold.head.acknowledged),
        );
        heads
    }

    /// Whether a record that this process wrote and that carries no head is still its own:
    /// of a live hold or one about to be, a parked one, or one whose release has not landed.
    fn any_without_head(&self) -> bool {
        // Before the live ones: it is among them by the time that it is not counted here.
        if self.taken_without_head.load(Ordering::SeqCst) > 0 {
            return true;
        }
        let live = {
            let holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
            holds.values().any(without_head)
        };
        live || self.parked().iter().any(|(hold, _)| !hold.head.recorded)
            || self
                .entries
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .any(|e| matches!(e, PendingEntry::Release(hold) if !hold.head.recorded))
    }

    /// Whether this node holds the actor whose record is `key`, live or parked, by a record
    /// that carries no head.
    fn is_without_head(&self, key: &str) -> bool {
        let holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        holds.get(key).is_some_and(without_head)
            || self
                .parked()
                .iter()
                .any(|(hold, _)| hold.key == key && !hold.head.recorded)
    }

    fn is_live_without_head(&self, key: &str) -> bool {
        let holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        holds.get(key).is_some_and(without_head)
    }

    /// Whether this node holds the actor whose record is `key`.
    fn holds(&self, key: &str) -> bool {
        self.holds
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(key)
            .is_some_and(|c| c.lock().unwrap_or_else(|p| p.into_inner()).is_some())
    }

    /// Ends every hold at once: each becomes a pending release if
    /// `release`, and is dropped otherwise (a lost lease: the fence or the
    /// other process frees the records; a clean stop: `released` does).
    ///
    /// Each cell is frozen (its hold, acknowledged head included, taken out
    /// under the cell's lock, ADR 0035 section 2) and its release queued
    /// while the live set's lock is still held: a hold is never out of the
    /// live set before it is frozen and in the pending set. Lock order: the
    /// live set, then a cell, then the pending set; an acknowledgement
    /// takes only its cell.
    pub(super) fn end_all(&self, release: bool) {
        // Until what it takes out of the parked set is in the pending one.
        let _in_flight = InFlight::start(&self.in_flight);
        let mut holds = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        for (_, cell) in holds.drain() {
            if let Some(hold) = hold_cell::end(&cell) {
                self.local().register(&hold);
                if release {
                    self.push(PendingEntry::Release(hold));
                }
            }
        }
        // Parked records too (ADR 0024, section 3), under the live set's
        // lock as parking takes it: a park cannot land after this.
        let parked = {
            let mut parked = self.parked();
            let before = parked.len();
            let all = parked.take_all();
            parked_moved(before, 0);
            all
        };
        drop(holds);
        if release && !parked.is_empty() {
            crate::metrics::parked_released("lapse", parked.len());
        }
        for (hold, _) in parked {
            if release {
                self.push(PendingEntry::Release(hold));
            }
        }
    }
}

/// Releases that landed while this node's lease was not valid (ADR 0020,
/// section 1, amendment of 2026-11-14), on this node: another node may
/// have taken those actors at once, without a fence. Every one is counted
/// (here and in `wasmkeep_releases_after_lapse_total`); the first after
/// the lease was last valid is logged, and how many followed it is logged
/// once the lease is valid again, so a lapse that closes many sockets
/// logs two lines, not one per actor.
#[derive(Debug, Default)]
pub(crate) struct InvalidReleases {
    /// Since this node started.
    total: AtomicUsize,
    /// Since the lease was last found valid again.
    since_valid: AtomicUsize,
}

impl InvalidReleases {
    /// Counts one; whether it is the first since the lease was last valid
    /// (the one to log).
    pub(crate) fn count(&self) -> bool {
        self.total.fetch_add(1, Ordering::SeqCst);
        self.since_valid.fetch_add(1, Ordering::SeqCst) == 0
    }

    /// The lease is valid again: how many were counted since it was last
    /// (the count starts again).
    pub(crate) fn valid_again(&self) -> usize {
        self.since_valid.swap(0, Ordering::SeqCst)
    }

    /// How many since this node started (tests: the metric is shared by
    /// every node of a process).
    #[cfg(test)]
    pub(crate) fn total(&self) -> usize {
        self.total.load(Ordering::SeqCst)
    }
}

/// A handle on one actor's lock ([`Pending::lock_of`]).
pub(super) struct ActorLock<'a> {
    pending: &'a Pending,
    key: String,
    lock: Arc<tokio::sync::Mutex<()>>,
}

impl ActorLock<'_> {
    /// Waits for the lock and takes it.
    pub(super) async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lock.lock().await
    }
}

impl Drop for ActorLock<'_> {
    fn drop(&mut self) {
        self.pending.let_go(&self.key, &mut self.lock);
    }
}

/// An actor's lock taken for a release ([`Pending::lock_for_release`]), free
/// again when this is dropped.
struct ReleaseLock {
    cluster: Arc<Cluster>,
    key: String,
    lock: Arc<tokio::sync::Mutex<()>>,
    taken: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for ReleaseLock {
    fn drop(&mut self) {
        // The guard is a reference to the lock too: before the count.
        self.taken = None;
        self.cluster.pending.let_go(&self.key, &mut self.lock);
    }
}

/// Counts one release in flight until dropped (also if its task is
/// cancelled).
struct InFlight(Arc<AtomicUsize>);

impl InFlight {
    fn start(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(count))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Why an idle expiry's acquisition was refused (ADR 0028): the record is
/// not the one the listing showed (a wake rewrote it), or names a holder.
/// Nothing was written; the actor is not expired.
pub(crate) const RECORD_CHANGED: &str = "the ownership record changed since the listing";

/// Whether the record version `read` (an `ETag`, then a version id, as
/// `object_store.rs` encodes them) is `remembered`: the same `ETag` and,
/// where both carry a version id (a versioned bucket), the same id. An
/// expiry's listing gives the `ETag` alone, which is then all compared.
pub(crate) fn same_version(read: &str, remembered: &str) -> bool {
    let (read_tag, read_id) = read.split_once('\n').unwrap_or((read, ""));
    let (tag, id) = remembered.split_once('\n').unwrap_or((remembered, ""));
    wasmkeep_cluster::expiry::etag(read_tag) == wasmkeep_cluster::expiry::etag(tag)
        && (read_id.is_empty() || id.is_empty() || read_id == id)
}

/// This node's hold on one actor, released when dropped (hibernation).
pub(crate) struct LeaseHold {
    cell: Cell,
    epoch: u64,
    key: RelativeKey,
    cluster: Arc<Cluster>,
}

impl LeaseHold {
    /// [`Self::acquire_with`], as an event acquires (tests).
    #[cfg(test)]
    pub(crate) async fn acquire(
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
    ) -> Result<Self, OwnershipError> {
        Self::acquire_with(cluster, address, None).await
    }

    /// Acquires the actor's ownership record (ADR 0020, section 3).
    /// `NotOwner` carries the node that holds it. Waits for the node id
    /// check and the node lease's first write.
    ///
    /// With `listed`, for an idle expiry (ADR 0028, section 4) when
    /// `listed` is the record's `ETag` as the listing of `owners/` showed
    /// it: the record is taken only if it names nobody and is still that
    /// version (`Owners::acquire_unchanged`); otherwise
    /// [`OwnershipError::Changed`].
    pub(crate) async fn acquire_with(
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
        listed: Option<(&str, u64)>,
    ) -> Result<Self, OwnershipError> {
        Self::acquire_for(cluster, address, listed, false).await
    }

    /// [`Self::acquire_with`], for an actor whose class acknowledges on a
    /// witness when `peer_held` (ADR 0046): an acquisition whose new
    /// record carries no tail names the witness chosen for it
    /// ([`Cluster::choose_witness`]) while the gate of `wasmkeep-owner 3`
    /// is open. An idle expiry names none.
    pub(crate) async fn acquire_for(
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
        listed: Option<(&str, u64)>,
        peer_held: bool,
    ) -> Result<Self, OwnershipError> {
        cluster.identity().await.map_err(OwnershipError::Refused)?;
        let key = cluster.owner_key(address);
        let lock = cluster.pending.lock_of(&key);
        // From the read until the hold is registered (or the failure
        // recorded): the resolver takes the same lock.
        let _locked = lock.lock().await;
        // Read before the lease is asked: a lapse after this makes the
        // hold invalid from the start, and the write is not sent (the
        // question right before it is asked in this epoch).
        let epoch = cluster.validity.epoch();
        // An app deleted (its tombstone seen), or not checked for one since
        // this node's lease was last valid: no actor is acquired (ADR 0028,
        // section 5). Asked after the epoch is read: a lapse re-arms the
        // check before it publishes the new epoch, so an acquisition either
        // sees the check due or holds an epoch that is no longer valid.
        if let Some(why) = cluster.app_refusal() {
            return Err(OwnershipError::Refused(why.into()));
        }
        // Side by side: neither waits for the other's answer.
        let (format, ()) =
            tokio::try_join!(cluster.format_gate(epoch), cluster.sealing_gate(epoch))?;
        // The setting may be read again before the record is written, or after that and before
        // the hold is registered.
        let _without_head = (format == AppFormat::Version1)
            .then(|| InFlight::start(&cluster.pending.taken_without_head));
        if let Some((left, why)) = cluster.pending.cooldown(&key) {
            let what = match why {
                Cooldown::Visibility => "the actor's recorded head was not visible in the bucket",
                Cooldown::Witness => {
                    "the actor waits for the witness that may hold its last acknowledged writes \
                     (a node that stopped); `wasmkeep actor accept-loss` gives them up"
                }
            };
            return Err(OwnershipError::Unavailable(format!(
                "{what}; retry in {} s",
                left.as_secs().max(1)
            )));
        }
        // The restore needs it: asked beside the record's read and its write, not after them.
        cluster.history_gate_ahead();
        // ADR 0046: for a class that acknowledges on a witness, the gate of
        // version 3 is read here (a strict one reads nothing more). No witness
        // is named yet: the view may still list a node that stopped, and a
        // tenure lost before its restore finished would leave a takeover a
        // tail on that node's store. The holder names it once its restore is
        // verified and that store answered (amendment of 2026-12-14).
        if peer_held && listed.is_none() {
            cluster.witness_gate(false).await;
        }
        let naming = Naming {
            witness: None,
            drained_own: cluster.pending.parked_drained(&key),
        };
        // A record that carries a pointer, refused while the gate looked
        // closed: the gate read again, at most once, and tried again.
        let mut gate_read = false;
        // A stale removal's mark met (ADR 0054, section 4): finished here,
        // at most once, then the acquisition tried again.
        let mut finished = false;
        let acquired = loop {
            // ADR 0035, section 2: after the authoritative read, before the
            // write, this process's local evidence goes into the attempt.
            let mut reserved = None;
            let prepare = |record: Option<&OwnerRecord>, attempted: u64| {
                let carried = cluster.pending.prepare(
                    &key,
                    record,
                    attempted,
                    cluster.owners.node(),
                    cluster.owners.instance(),
                )?;
                reserved = carried.map(|_| attempted);
                Ok(carried)
            };
            let acquired = match listed {
                None => {
                    cluster
                        .owners
                        .acquire_naming(
                            &key,
                            || cluster.validity.valid_in(epoch),
                            async || cluster.seed_generation(address).await,
                            prepare,
                            naming,
                        )
                        .await
                }
                Some((listed, idle_origin_ms)) => {
                    cluster
                        .owners
                        .acquire_unchanged_prepared(
                            &key,
                            |v| same_version(&v.0, listed),
                            Some(idle_origin_ms),
                            || cluster.validity.valid_in(epoch),
                            prepare,
                        )
                        .await
                }
            };
            // Its reservation, if it carries any evidence, ends now unless
            // a hold inherits it (below) or its write is unresolved (the
            // resolver ends it).
            if let Some(attempted) = reserved
                && !matches!(acquired, Ok(_) | Err(AcquireError::Unresolved { .. }))
            {
                cluster.pending.acquisition_finished(&key, attempted);
            }
            if matches!(acquired, Err(AcquireError::WitnessFormat))
                && !gate_read
                && listed.is_none()
            {
                gate_read = true;
                if cluster.witness_gate(true).await {
                    continue;
                }
            }
            if let Err(AcquireError::Removing { mark, version }) = &acquired
                && !finished
                && listed.is_none()
                && mark.stale(now_ms(), &cluster.lease_config)
            {
                finished = true;
                if cluster.finish_removal(address, *mark, version).await {
                    continue;
                }
            }
            break acquired;
        };
        // A parked hold of this actor (ADR 0024): dropped if this write may
        // have moved the record. In flight from before that until a write
        // without an answer is in the pending set.
        let _in_flight = InFlight::start(&cluster.pending.in_flight);
        if let Some(parked) = cluster.pending.after_wake(&key, &acquired) {
            cluster.owners.ended(&key, parked);
            if acquired.is_ok() {
                crate::metrics::inc(&crate::metrics::METRICS.parked_wakes);
            }
        }
        match acquired {
            Ok(hold) => {
                if let Some(previous) = &hold.previous {
                    crate::metrics::inc(&crate::metrics::METRICS.failovers);
                    if let Some(written_at) = hold.died_at_ms {
                        cluster.takeover_step(crate::metrics::TakeoverStep::Taken, written_at);
                    }
                    tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), from = %previous, generation = hold.generation, "took over an actor whose node stopped");
                }
                let generation = hold.generation;
                // Any acquisition here: the version an idle pass remembered
                // is gone, and so is the record a pass's release still
                // retried in the background would write (ADR 0042).
                cluster.idle_passes.acquired(&key);
                // A name its record's key cannot tell back is kept for the
                // entry its release may write (#610).
                cluster.note_acquired_name(&key, generation, address);
                // The write landed: the new hold carries the local evidence
                // now, or proved it another incarnation's. Told before the
                // hold is registered, so that one ended at once (a lapse)
                // leaves its own.
                cluster.pending.local().transferred(&key);
                let cell = Arc::new(Mutex::new(Some(hold)));
                cluster.pending.register(&key, &cell);
                Ok(Self {
                    cell,
                    epoch,
                    key,
                    cluster: Arc::clone(cluster),
                })
            }
            Err(AcquireError::Held { node, .. }) => Err(OwnershipError::NotOwner {
                owner: node,
                until_ms: now_ms().saturating_add(cluster.lease_config.ttl_ms()),
            }),
            Err(e @ AcquireError::Unresolved { .. }) => {
                if let Some(entry) = PendingEntry::unresolved(&cluster.owners, &key, &e) {
                    cluster.pending.push(entry);
                }
                Err(OwnershipError::Unavailable(
                    "the ownership record's write has no answer; retry".into(),
                ))
            }
            Err(AcquireError::LeaseInvalid) => Err(OwnershipError::Unavailable(
                "this node's lease is not valid".into(),
            )),
            Err(AcquireError::Corrupt) => Err(OwnershipError::Broken(
                "the ownership record or a node lease is unreadable".into(),
            )),
            // ADR 0035, section 5: a record in the recorded-head format on
            // an app this node does not write it for. Never overwritten.
            Err(AcquireError::LocalHold) => Err(OwnershipError::Unavailable(
                "this node is still ending its previous hold of the actor; retry".into(),
            )),
            Err(AcquireError::FormatMismatch) => {
                // The setting may have been enabled since it was read:
                // read again before the next acquisition. Not if another
                // acquisition has read it so since.
                cluster.forget_version_1();
                Err(OwnershipError::Unavailable(
                    "the ownership record is in the recorded-head format (wasmkeep-owner 2), \
                     which this node had not seen the app enable: reading the setting again"
                        .into(),
                ))
            }
            // ADR 0046, rule 7: a record that points at a witness, and the
            // gate of its version closed. Never rewritten without it.
            Err(AcquireError::WitnessFormat) => Err(OwnershipError::Unavailable(
                "the ownership record carries a witness or a tail (wasmkeep-owner 3), and this \
                 app may not write that version now (its upgrade floor, or a live node without \
                 `witness`): not rewritten without it"
                    .into(),
            )),
            Err(AcquireError::Unavailable) => Err(OwnershipError::Unavailable(
                "the bucket did not answer".into(),
            )),
            Err(AcquireError::StaleRead { node }) => Err(OwnershipError::Unavailable(format!(
                "every read of node {node}'s lease returned a body older than one this node \
                 read before (a stale read): not judged, retrying later"
            ))),
            Err(AcquireError::StaleRecord) => {
                tracing::warn!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), "a stale read of an ownership record: the bucket returned one older than this node's last hold of the actor, which is not supported (`wasmkeep cluster diagnose` checks for it); nothing taken, to be tried again");
                Err(OwnershipError::Unavailable(
                    "the bucket returned an ownership record older than this node's last hold \
                     of the actor (a stale read): not judged, retry"
                        .into(),
                ))
            }
            // Only an expiry's acquisition gives it (ADR 0028).
            Err(AcquireError::Changed) => Err(OwnershipError::Refused(RECORD_CHANGED.into())),
            // ADR 0054: a removal under way, or one left that this node
            // could not finish now.
            Err(AcquireError::Removing { .. }) => Err(OwnershipError::Unavailable(
                "the actor's ownership record is being removed (an ended actor); retry".into(),
            )),
        }
    }

    /// A cheap handle that answers "is the hold still valid" for code
    /// that does not own the hold (the replicator).
    pub(crate) fn view(&self) -> LeaseView {
        LeaseView {
            cell: Arc::clone(&self.cell),
            epoch: self.epoch,
            validity: Arc::clone(&self.cluster.validity),
        }
    }

    /// Keeps `origin_ms` as the record's idle origin at this hold's
    /// release (ADR 0030, decision 8): a hold that judged a sweep record
    /// ran no code, and must not make an idle actor look active. Only a
    /// record in the recorded-head format carries it. What comes after on
    /// the same hold ends it ([`Self::used`]).
    pub(crate) fn keep_idle_since(&self, origin_ms: u64) {
        if let Some(hold) = self.cell.lock().unwrap_or_else(|p| p.into_inner()).as_mut() {
            hold.head.idle_since_ms = Some(origin_ms);
        }
    }

    /// Something else than a judgement is about to run on this hold: its
    /// release begins a new idle period, whatever origin a judgement kept.
    /// A verified activation does the same (`hold_cell::verify`), but only
    /// once, and before the judgement.
    pub(crate) fn used(&self) {
        let kept = self
            .cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
            .and_then(|hold| hold.head.idle_since_ms.take());
        if kept.is_some() {
            self.cluster
                .judged
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&*self.key);
        }
    }

    /// Whether its release would carry an idle origin from before it.
    pub(crate) fn keeps_idle_since(&self) -> bool {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|hold| hold.head.idle_since_ms.is_some())
    }

    /// The generation this node holds, while it holds it.
    pub(crate) fn generation(&self) -> Option<u64> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|h| h.generation)
    }

    /// Whether this node may act as the actor's owner right now.
    pub(crate) fn is_valid(&self) -> bool {
        self.view().is_valid()
    }

    /// Resolves once this node may no longer act as the owner: its lease
    /// ran out, was lost or made invalid, or the hold ended.
    /// The node's clean stop reaching its deadline (ADR 0034, section 10).
    pub(crate) fn stop_reached(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.cluster.stop_reached()
    }

    /// The node's clean stop deadline, if one began.
    pub(crate) fn stop_deadline(&self) -> Option<tokio::time::Instant> {
        self.cluster.stop_deadline()
    }

    pub(crate) fn expiry(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let view = self.view();
        let cluster = Arc::clone(&self.cluster);
        let expired = async move {
            let mut changes = view.validity.subscribe();
            loop {
                // Marked seen before the check: a change landing after it
                // wakes the wait below at once, never a renewal later.
                let left = changes.borrow_and_update().left_ms(now());
                if !view.is_valid() {
                    return;
                }
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_millis(left)) => {}
                    changed = changes.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
        };
        async move {
            // Another process found running with this node id ends it too.
            tokio::select! {
                () = expired => {}
                _ = cluster.identity_lost() => {}
            }
        }
    }

    /// Parks the hold (ADR 0024): its actor hibernates with sockets open
    /// on this node. It stops acting at once, and its record keeps naming
    /// this node, unwritten. A hold that may no longer act is released as
    /// a drop would.
    pub(crate) fn park(self, address: &ActorAddress) {
        let validity = Arc::clone(&self.cluster.validity);
        let epoch = self.epoch;
        // In flight from before the hold leaves the live set: the node never
        // reads as having nothing pending while a release is still due.
        let in_flight = InFlight::start(&self.cluster.pending.in_flight);
        let release = self
            .cluster
            .pending
            .park(&self.key, &self.cell, address.clone(), || {
                validity.valid_in(epoch)
            });
        if let Some(hold) = release {
            let cluster = Arc::clone(&self.cluster);
            tokio::spawn(async move {
                let _in_flight = in_flight;
                cluster.release_or_park(hold).await;
            });
        }
        // Dropped with an empty cell: sends nothing.
    }

    /// Ends the hold for a removal (ADR 0054, section 4): taken out of its
    /// cell, so this node stops acting as the actor's owner and no upload
    /// of it is acknowledged any more, with no release sent. Gives the
    /// hold and the lease epoch it was acquired in; the removal then
    /// writes its mark over the hold's version, or hands the hold back
    /// ([`Cluster::release_taken`]). Not counted in flight meanwhile: the
    /// removal is a job of the actor's own mailbox, and a node with a mailbox
    /// left is not drained.
    pub(crate) fn take_for_removal(self) -> Option<(Hold, u64)> {
        let hold = self.take()?;
        let epoch = self.epoch;
        drop(self); // finds no hold: sends nothing
        Some((hold, epoch))
    }

    /// Takes the hold out: this node stops acting as owner before any
    /// release is sent.
    /// The hold comes out with its acknowledged head frozen (ADR 0035,
    /// section 2), under the live set's lock, then the cell's.
    fn take(&self) -> Option<Hold> {
        self.cluster.pending.take_out(&self.key, &self.cell)
    }
}

/// A hold that is dropped (its upload failed or was cut, its lease lapsed)
/// is released in the background, under the actor's lock for at most
/// [`Cluster::release_attempt`]. The actor's next event is acquired at once,
/// and its acquisition takes that lock: without it, it read the record just
/// before this release landed, conflicted with it, could not tell its own
/// write settled, and answered `503`. A release that does not land in that
/// time goes on without the lock, as one whose lock another has.
///
/// The acquisition takes the head it must reach from the record that release
/// wrote. In an app whose records carry none, it takes it from what this node
/// keeps of the hold ([`RELEASED_HEAD_KEPT`]).
impl Drop for LeaseHold {
    fn drop(&mut self) {
        // In flight from before it leaves the live set, as in `park`. A
        // drain could not have met the gap through a mailbox: it counts the
        // mailboxes first, and one drops its state, this hold with it, before
        // it leaves them. A hold that outlives its mailbox has only this.
        let in_flight = InFlight::start(&self.cluster.pending.in_flight);
        // Before it leaves the live set: no acquisition meets it gone and its
        // release not begun.
        let lock = Pending::lock_for_release(&self.cluster, &self.key);
        let Some(hold) = self.take() else {
            return;
        };
        let cluster = Arc::clone(&self.cluster);
        tokio::spawn(async move {
            let _in_flight = in_flight;
            if !cluster.owners.recorded_head() {
                cluster.keep_head(&hold);
            }
            let Some(lock) = lock else {
                cluster.release_or_park(hold).await;
                return;
            };
            // No rewrite of the hold is being sent: it would have the lock.
            let release = cluster.release_or_keep(hold);
            tokio::pin!(release);
            let landed = tokio::time::timeout(cluster.release_attempt(), &mut release).await;
            drop(lock);
            if landed.is_err() {
                release.await;
            }
        });
    }
}

/// What the safeguard re-read of a parked record found
/// ([`Cluster::drop_parked_if_stale`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Recheck {
    /// Read: kept, or dropped if no longer this hold's.
    Read,
    /// The record cannot be decoded: kept.
    Unreadable,
    /// The bucket did not answer: kept.
    Unanswered,
}

/// What handing an actor back did (ADR 0014, 0020).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseReturn {
    /// Released: another node may take it at once.
    Released,
    /// Not ours any more (lost, taken over or already released).
    Superseded,
    /// The release did not land: it is pending, retried in the background;
    /// the actor is free once it lands, or when this node stops or is
    /// fenced.
    Pending,
}

/// How long the gate of `wasmkeep-owner 3` is trusted as last read
/// ([`Cluster::witness_gate`]): as long as `Owners` lets a record that
/// carries a pointer be written on that read ([`WITNESS_FORMAT_TTL_MS`]).
const WITNESS_GATE_TTL: Duration = Duration::from_millis(WITNESS_FORMAT_TTL_MS);

/// How long this node keeps the head of a hold that was dropped, in an app
/// whose records carry none: the actor's next event comes at once, or when a
/// client that was told to retry does.
const RELEASED_HEAD_KEPT: Duration = Duration::from_secs(30);

/// How long a release is tried before it is left to the background.
const RELEASE_TRIES: Duration = Duration::from_secs(1);

/// Passes in a row whose read back of a superseded release finds the
/// record unreadable before it is given up as superseded (#718). A read
/// with no answer leaves the release pending, sent again as any other.
const READ_BACK_TRIES: u32 = 10;

/// What reading back a release that came back `Superseded` found
/// ([`Cluster::superseded_release`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadBack {
    /// The record names nobody at the hold's generation: this release,
    /// landed with its answer lost; handled as landed.
    Landed,
    /// Any other record, a removal's mark or none: superseded.
    Superseded,
    /// An unreadable record: nothing done; read again.
    Unread,
}

/// Pending entries a pass tries at once.
const PENDING_CONCURRENCY: usize = 32;

/// What one try of a pending entry in a pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tried {
    Ended,
    /// Refused, unanswered, or not tried (the lease invalid, the pass
    /// throttled).
    Refused,
    /// An unresolved acquire still waiting for its unchanged record.
    Waiting,
}

/// What a pass over the pending set did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Pass {
    /// Some entry ended.
    pub(super) ended: bool,
    /// Some entry was refused, unanswered, or not tried.
    pub(super) refused: bool,
}

impl LeaseHold {
    /// Releases the hold now, leaving it pending if its tries fail. Unlike
    /// dropping the hold, the caller knows when another node may take the
    /// actor. It returns within three lease attempts plus 1 s: up to one
    /// lease attempt waiting for a rewrite of the record under way
    /// (`Cluster::after_rewrite`), up to two for the witness gate's reads
    /// when the hold must keep a pointer ([`Cluster::witness_gate`]), then
    /// 1 s of tries ([`RELEASE_TRIES`], the last one ending about then).
    ///
    /// `Pending`, and nothing written, once this node's lease was replaced
    /// (as [`Cluster::send_release`]), also if that ended the hold first.
    pub(crate) async fn release(self) -> LeaseReturn {
        // In flight from before it leaves the live set, as in `park`.
        let _in_flight = InFlight::start(&self.cluster.pending.in_flight);
        let Some(hold) = self.take() else {
            return if self.cluster.identity_taken() {
                LeaseReturn::Pending
            } else {
                LeaseReturn::Superseded
            };
        };
        let cluster = Arc::clone(&self.cluster);
        drop(self); // finds no hold: sends nothing
        cluster.after_rewrite(&hold).await;
        cluster.gate_for_release(&hold).await;
        let deadline = tokio::time::Instant::now() + RELEASE_TRIES;
        loop {
            if cluster.identity_taken() {
                cluster.pending.push(PendingEntry::Release(hold));
                return LeaseReturn::Pending;
            }
            // The last try ends by the deadline too.
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let bound = cluster
                .release_attempt()
                .min(left.max(Duration::from_millis(50)));
            let invalid = !cluster.node_lease_valid();
            let answer = tokio::time::timeout(bound, cluster.release_now(&hold))
                .await
                .unwrap_or(ReleaseAnswer::PENDING);
            let (sent, written) = (answer.released, answer.written);
            if invalid && sent == Released::Released {
                cluster.released_after_lapse(&hold.key);
            }
            match sent {
                Released::Released => {
                    cluster.release_landed(&hold, written);
                    return LeaseReturn::Released;
                }
                // A try cut off at its bound may have landed, its answer
                // lost, and this one conflicted with it (#718), judged on
                // the conflict's own read (#724). An unreadable record:
                // left to the background, which reads again.
                Released::Superseded => match cluster.superseded_release(&hold, answer.read_back) {
                    ReadBack::Landed => {
                        if invalid {
                            cluster.released_after_lapse(&hold.key);
                        }
                        return LeaseReturn::Released;
                    }
                    ReadBack::Superseded => return LeaseReturn::Superseded,
                    ReadBack::Unread => {
                        cluster.pending.push(PendingEntry::Release(hold));
                        return LeaseReturn::Pending;
                    }
                },
                Released::Pending | Released::Unchanged
                    if tokio::time::Instant::now() >= deadline =>
                {
                    tracing::warn!(key = %crate::logging::text(&hold.key), "releasing an actor failed; retried in the background");
                    cluster.pending.push(PendingEntry::Release(hold));
                    return LeaseReturn::Pending;
                }
                Released::Pending | Released::Unchanged => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }
}

/// How many actors [`Cluster::note_judged`] keeps, and how many answers about them.
const JUDGED_MAX: usize = 100_000;

/// Whether the live hold in `cell` wrote a record that carries no head.
fn without_head(cell: &Cell) -> bool {
    let hold = cell.lock().unwrap_or_else(|p| p.into_inner());
    hold.as_ref().is_some_and(|hold| !hold.head.recorded)
}

impl Cluster {
    /// Reads the app's ownership-format setting again once `marker` (`control/changed`, as
    /// just read) is another than after the last read of it: the switch of a running app
    /// (ADR 0068, section 7). Only a node that knows it as not enabled, whose version goes by
    /// the records: it goes one way. A read without an answer is tried again next time.
    pub(super) async fn follow_format(
        &self,
        marker: Option<&Option<Vec<u8>>>,
        with: &mut Option<Option<Vec<u8>>>,
    ) {
        let Some(marker) = marker.filter(|now| with.as_ref() != Some(*now)) else {
            return;
        };
        // Not known: a read of it failed, or an acquisition met a record with a head. One that
        // has taken nothing without a head reads it before it takes anything.
        let behind = match self.format_known() {
            Some(AppFormat::RecordedHead) => false,
            Some(AppFormat::Version1) => true,
            None => self.holds_without_head(),
        };
        if !self.may_switch() || !behind {
            return;
        }
        self.forget_version_1();
        match self.format_gate(self.validity.epoch()).await {
            Ok(_) => *with = Some(marker.clone()),
            Err(e) => {
                tracing::debug!(error = ?e, "reading the app's ownership-format setting again failed; tried again");
            }
        }
    }

    /// This build switches while it runs: from the release that goes by the records on.
    pub(crate) fn may_switch(&self) -> bool {
        let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        self.own_minor.as_ref().is_ok_and(|this| *this >= release)
    }

    /// The setting as last read, in whichever epoch.
    fn format_known(&self) -> Option<AppFormat> {
        let format = self.pending.format.lock();
        format.unwrap_or_else(|p| p.into_inner()).map(|(_, f)| f)
    }

    fn forget_version_1(&self) {
        self.pending
            .format
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take_if(|(_, format)| *format == AppFormat::Version1);
    }

    /// Whether this node read that the app's records carry a head, and may have taken
    /// actors before it did.
    pub(crate) fn has_switched(&self) -> bool {
        self.may_switch() && self.format_known() == Some(AppFormat::RecordedHead)
    }

    /// Whether a record that this process wrote without a head is still its own.
    pub(crate) fn holds_without_head(&self) -> bool {
        self.pending.any_without_head()
    }

    /// The same of one actor's live hold.
    pub(crate) fn holds_live_without_head(&self, address: &ActorAddress) -> bool {
        self.pending.is_live_without_head(&self.owner_key(address))
    }

    /// The actors whose parked record carries no head.
    pub(crate) fn parked_without_head(&self) -> Vec<ActorAddress> {
        let parked = self.pending.parked();
        let without = parked.iter().filter(|(hold, _)| !hold.head.recorded);
        without.map(|(_, address)| address.clone()).collect()
    }

    /// The same of one actor, live or parked.
    pub(crate) fn is_without_head(&self, address: &ActorAddress) -> bool {
        self.pending.is_without_head(&self.owner_key(address))
    }

    /// Whether nothing keeps this node from going by the ownership records alone, as its
    /// heartbeat says: it does not know the setting as not enabled, and has nothing that it
    /// took without a head. One that has not read it yet reads it before it takes anything.
    pub(super) fn records_heads_alone(&self) -> bool {
        self.format_known() != Some(AppFormat::Version1) && !self.holds_without_head()
    }

    /// The app's ownership-format setting (ADR 0035, section 5), read
    /// once per lease epoch (so again after a lapse), before any
    /// acquisition. Absent: version 1, as before. Enabled: version 2
    /// records, and the acquirer gate. Unreadable: refused. Unanswered:
    /// retry.
    async fn format_gate(&self, epoch: u64) -> Result<AppFormat, OwnershipError> {
        let cached = *self
            .pending
            .format
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some((_, format)) = cached.filter(|(e, _)| *e == epoch) {
            return Ok(format);
        }
        let key = StorePath::from(app_format::key_of(&self.root));
        let read = tokio::time::timeout(self.lease_attempt, async {
            match self.store.get(&key).await {
                Ok(got) => got.bytes().await.map(Some),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await;
        let body = match read {
            Ok(Ok(body)) => body,
            Ok(Err(e)) => {
                // A fixed text for each kind of failure: the sweep warns
                // again when it changes.
                return Err(OwnershipError::Unavailable(format!(
                    "reading the app's ownership-format setting: {}",
                    crate::secret_store::bucket_description(&e)
                )));
            }
            Err(_) => {
                return Err(OwnershipError::Unavailable(
                    "reading the app's ownership-format setting: no answer".into(),
                ));
            }
        };
        let format = app_format::decode(body.as_deref())
            .map_err(|e| OwnershipError::Broken(e.to_string()))?;
        let mut kept = self
            .pending
            .format
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        // Reads are not made one at a time: one that a lapse overtook may
        // answer after a read of the new epoch did, and would put its older
        // answer over that one. Asked under the lock: an answer of a later
        // epoch is kept after this one, never before.
        if self.validity.epoch() != epoch {
            return Err(OwnershipError::Unavailable(
                "this node's lease lapsed while it read the app's ownership-format setting".into(),
            ));
        }
        // In one epoch too, the answers may come in another order than the
        // questions. The setting goes one way: an answer from before it was
        // enabled never replaces one from after.
        let format = match *kept {
            Some((e, AppFormat::RecordedHead)) if e == epoch => AppFormat::RecordedHead,
            _ => format,
        };
        *kept = Some((epoch, format));
        // Enabled: acquisitions and releases write version 2, and every
        // activation proves the recorded floor (ADR 0035, sections 1-3).
        // Set with the answer it follows, under the same lock.
        self.owners
            .set_recorded_head(format == AppFormat::RecordedHead);
        Ok(format)
    }

    /// Whether an acquisition made now would write the recorded head: what
    /// the sweep of deleted actors' files asks before it judges an actor
    /// nobody holds (ADR 0030, section 5). The gate's own answer, so as old
    /// as the lease epoch at most, and an error where an acquisition would
    /// be refused. Never [`Owners::recorded_head`] alone: that is false
    /// until a first acquisition, and after a lapse still says what the
    /// epoch before read.
    pub(crate) async fn records_heads(&self) -> Result<bool, OwnershipError> {
        let format = self.format_gate(self.validity.epoch()).await?;
        Ok(format == AppFormat::RecordedHead)
    }

    /// Whether the gate of `wasmkeep-owner 3` is open for this app (ADR
    /// 0046, rule 7): this node announces `witness`, the app writes the
    /// recorded-head format, its upgrade floor is at the row's version, and
    /// every live node of it announces `witness`
    /// ([`wasmkeep_cluster::upgrade::gate`]). Read at most every
    /// [`WITNESS_GATE_TTL`] unless `again`; a read without an answer keeps
    /// what was last read. [`Owners::witness_format_read`] follows it.
    ///
    /// Several reads may be under way at once. Each answer is dated from
    /// before its read was sent, and one whose question is older than the
    /// answer kept is dropped: the answer is then the one kept.
    pub(crate) async fn witness_gate(&self, again: bool) -> bool {
        let cached = *self.witness_gate.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((at, open)) = cached
            && !again
            && at.elapsed() < WITNESS_GATE_TTL
        {
            return open;
        }
        // Before the read: what it answers was true no later than this.
        let asked = (tokio::time::Instant::now(), self.owners.steady_ms());
        let Some(open) = self.read_witness_gate().await else {
            return self.owners.witness_format();
        };
        let mut kept = self.witness_gate.lock().unwrap_or_else(|p| p.into_inner());
        match *kept {
            Some((at, newer)) if at > asked.0 => newer,
            _ if self.owners.witness_format_read(open, asked.1) => {
                *kept = Some((asked.0, open));
                open
            }
            // Another reader of the gate (a test's) set a later word there.
            _ => self.owners.witness_format(),
        }
    }

    /// Before a release that must keep a pointer (ADR 0046, rule 7): the
    /// gate read again if it reads closed as last read, or that read is
    /// older than [`WITNESS_FORMAT_TTL_MS`]: the release is then written in
    /// version 3 or stays pending, never on a stale "open". A release that
    /// keeps none reads nothing.
    async fn gate_for_release(&self, hold: &Hold) {
        if !self.owners.witness_format()
            && hold
                .head
                .peers
                .released_tail(hold.generation)
                .ok()
                .flatten()
                .is_some()
        {
            self.witness_gate(false).await;
        }
    }

    /// Before a release of a hold that was writing its record again when
    /// it ended (ADR 0046, the holder's second write): that write is sent
    /// under the actor's lock, and the release waits for the lock, at most
    /// one lease attempt, so that a record has one writer at a time. The
    /// lock is not kept: the write is over, or outlived the wait. Either
    /// way the release then finds what the rewrite did (a conflict on the
    /// hold's version, and exactly the attempted bytes: sent again on
    /// their version). A hold with no attempt sent waits for nothing.
    /// Never called by a release that holds the actor's lock itself (a
    /// parked record's): no rewrite is being sent while it does.
    async fn after_rewrite(&self, hold: &Hold) {
        if !hold.head.peers.rewrite.is_some_and(|a| a.sent) {
            return;
        }
        let lock = self.pending.lock_of(&hold.key);
        let _ = tokio::time::timeout(self.lease_attempt, lock.lock()).await;
    }

    /// [`Self::witness_gate`]'s read: `None` without an answer.
    async fn read_witness_gate(&self) -> Option<bool> {
        if !self.witness_enabled() || !self.owners.recorded_head() {
            return Some(false);
        }
        let floor = match self.read_floor().await {
            FloorRead::Allowed(floor) => floor,
            FloorRead::Refused(_) => return Some(false),
            FloorRead::NoAnswer(_) => return None,
        };
        let listed = tokio::time::timeout(
            self.lease_attempt,
            wasmkeep_cluster::upgrade::list_nodes(&self.control_keys),
        )
        .await
        .ok()?
        .ok()?;
        let now = now_ms();
        let live = listed.nodes.iter().filter(|n| {
            wasmkeep_cluster::membership::serves(n, &self.serves)
                && wasmkeep_cluster::membership::is_live(n, now, self.heartbeat_horizon_ms)
        });
        let format = wasmkeep_cluster::upgrade::format("wasmkeep-owner 3")?;
        Some(wasmkeep_cluster::upgrade::gate(format, Ok(floor), live).is_ok())
    }

    /// The nodes a tenure of this node may name as its witness (ADR 0046,
    /// section 3.2), each with the store id it publishes: the peers it may
    /// send to that serve the app, announce `witness`, publish a store id and
    /// a cluster listener, and are not draining or suspected.
    pub(super) fn witness_candidates(&self) -> Vec<(String, wasmkeep_cluster::witness::StoreId)> {
        let eligible = self.eligible_peers();
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        eligible
            .iter()
            .filter_map(|id| {
                let p = peers.get(id)?;
                (p.can_witness && p.tls.is_some())
                    .then_some(())
                    .and(p.witness_store)
                    .map(|store| (id.clone(), store))
            })
            .collect()
    }

    /// Whether `node`'s witness store answers an open now: it announces
    /// `witness` in this node's view.
    pub(crate) fn opens_earlier(&self, node: &str) -> bool {
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        peers.get(node).is_some_and(|p| p.can_witness)
    }

    /// Whether this node tends its tenures (ADR 0046, the holder's second
    /// write): it announces `witness`, and the app has the recorded head.
    pub(crate) fn tends(&self) -> bool {
        self.witness_enabled() && self.owners.may_rewrite(false)
    }

    /// Whether a level may come back now: [`Self::tends`], and the gate of
    /// `wasmkeep-owner 3` reads open (read again if its last read is old).
    pub(crate) async fn may_resume(&self) -> bool {
        self.witness_gate(false).await && self.owners.may_rewrite(true)
    }

    /// Writes a hold's record a second time, at its generation (ADR 0046,
    /// the holder's second write), for `request`:
    ///
    /// 1. the store to name is chosen as at an acquisition, the stores
    ///    this tenure named before and the one it leaves left out; none for
    ///    a tail to drop or a witness that is gone with no other;
    /// 2. under the actor's lock, which an acquisition and the resolver
    ///    take, and under the backlog's (`request.settled`), the hold
    ///    records its attempt, with its acknowledged head;
    /// 3. the new store is told where the bucket is and answers under the
    ///    id about to be named (an attempt whose store does not answer is
    ///    forgotten: nothing was sent);
    /// 4. the record is written, conditionally on the hold's version.
    ///
    /// A hold that already carries an attempt sends it again, unchanged.
    /// Nothing is acknowledged on the new store by this call: the level
    /// starts once the hold took the record.
    pub(crate) async fn rewrite_hold(
        self: &Arc<Self>,
        request: crate::replica::Rewrite,
    ) -> crate::replica::Outcome {
        use crate::replica::{Outcome, Why};
        use wasmkeep_cluster::hold_cell::NoRewrite;
        let crate::replica::Rewrite {
            address,
            lease,
            why,
            settled,
        } = request;
        let Some(peers) = lease.peers() else {
            return Outcome::Not;
        };
        if !self.tends() {
            return Outcome::Not;
        }
        let gate = self.witness_gate(false).await && self.owners.may_rewrite(true);
        let valid = || lease.validity.valid_in(lease.epoch);
        let mut to = peers.rewrite.and_then(|a| a.witness);
        let resend = peers.rewrite.is_some();
        if !resend {
            let leaving = match why {
                Why::Gone | Why::Leaving | Why::Silent => peers.witness.map(|w| w.store),
                Why::Tail | Why::Unnamed => None,
            };
            let candidate = gate
                .then(|| {
                    crate::cluster::witness_actor(&address)?;
                    // The hold has not ended.
                    Self::open_position(&lease)?;
                    let candidates = self.witness_candidates();
                    wasmkeep_cluster::takeover::choose_witness_again(
                        &encode_address(&address),
                        &self.node_id,
                        candidates.iter().map(|(n, s)| (n.as_str(), *s)),
                        &peers.named,
                        leaving,
                    )
                })
                .flatten();
            to = match (why, candidate) {
                (_, Some(witness)) => Some(witness),
                // Nothing to gain by writing "no witness" over a record
                // that names none, nor over a witness that is only silent:
                // it most often comes back.
                (Why::Unnamed | Why::Silent, None) => return Outcome::Not,
                (Why::Tail | Why::Gone | Why::Leaving, None) => None,
            };
        }
        let key = self.owner_key(&address);
        let lock = self.pending.lock_of(&key);
        let _locked = lock.lock().await;
        if !resend {
            let first: crate::replica::FirstStep = {
                let (cluster, lease) = (Arc::clone(self), lease.clone());
                Arc::new(move || {
                    cluster.owners.rewriting(
                        &lease.cell,
                        || lease.validity.valid_in(lease.epoch),
                        to,
                    )
                })
            };
            match settled(first).await {
                Ok(_) => {}
                Err(NoRewrite::Spent) => return Outcome::Spent,
                Err(_) => return Outcome::Not,
            }
            if let Some(witness) = to {
                match self.open_for(&lease, &address, witness).await {
                    Ok(Opened::Answered) => {}
                    // Its node no longer announces `witness` (it was started
                    // again without it while this waited for the lock or the
                    // backlog): nothing was sent, so nothing counts against
                    // that store, and the attempt is forgotten. The tenure
                    // asks again at the pace of `Not`, and that choice,
                    // over the view then, leaves the store out: with no
                    // other candidate it does what it does with none. A
                    // store that did not answer is forgotten the same way.
                    Ok(Opened::NotAsked) | Err(_) => {
                        hold_cell::rewrite_dropped(&lease.cell);
                        return Outcome::Not;
                    }
                }
            }
        }
        let sent =
            tokio::time::timeout(self.lease_attempt, self.owners.rewrite(&lease.cell, valid))
                .await
                .unwrap_or(Rewritten::Unresolved);
        let named = if to.is_some() { "witness" } else { "none" };
        let app = crate::logging::named(self.serves());
        let actor = crate::logging::actor(&address);
        match sent {
            Rewritten::Written => {
                crate::metrics::witness_rewrite(why.as_str(), named, "written");
                tracing::info!(app = %app, actor = %actor, why = why.as_str(), witness = to.map(|w| w.node.as_str().to_owned()).as_deref().unwrap_or("-"), "wrote the actor's ownership record again, at its generation: it names another witness, or none");
                Outcome::Written
            }
            Rewritten::Superseded => {
                crate::metrics::witness_rewrite(why.as_str(), named, "conflict");
                Outcome::Superseded
            }
            Rewritten::Unresolved => {
                if !resend {
                    crate::metrics::witness_rewrite(why.as_str(), named, "unresolved");
                    tracing::warn!(app = %app, actor = %actor, why = why.as_str(), "the second write of the actor's ownership record has no answer: sent again until it is known; its writes wait for the bucket meanwhile");
                }
                Outcome::Unresolved
            }
            // Nothing was sent (this node's lease, the gate): an attempt
            // never sent is forgotten, one sent before stays unresolved.
            Rewritten::NotSent => {
                if hold_cell::rewrite_dropped(&lease.cell) {
                    Outcome::Not
                } else {
                    Outcome::Unresolved
                }
            }
        }
    }

    /// Anchors what the hold `lease` restored (ADR 0068, section 3): writes its record once
    /// more, with the head that it verified and its own generation as the stamp, or finds
    /// that a second write of it that names a witness did so. Asked before any guest code
    /// runs in the hold. Sent at most twice, each for a lease attempt: the same bytes on
    /// the same version, so a first one that landed with its answer lost is found, or fails
    /// the second.
    ///
    /// # Errors
    /// Why the hold may run nothing. The write may have landed, or may still: the hold's
    /// release is conditional on the version that the hold knows, and finds it
    /// ([`Owners::release`]). It then stamps the same head with the same generation, so
    /// what landed is never taken back.
    pub(crate) async fn anchor_hold(
        &self,
        address: &ActorAddress,
        lease: &LeaseView,
    ) -> Result<(), String> {
        let key = self.owner_key(address);
        let lock = self.pending.lock_of(&key);
        let _locked = lock.lock().await;
        let valid = || lease.validity.valid_in(lease.epoch);
        let mut last = Rewritten::NotSent;
        for _ in 0..2 {
            // Under the lock, so that no other write of this record is on its way from
            // here: one before this may have ended either way.
            match lease.anchored() {
                None => return Err("the hold ended".into()),
                Some(true) => break,
                Some(false) => {}
            }
            // One recorded and never sent, by a call cut before it, may name a store that
            // was not asked: it goes. One that was sent stays.
            hold_cell::rewrite_dropped(&lease.cell);
            match self.owners.anchoring(&lease.cell, valid) {
                // The attempt before, still without an answer: sent again as it is.
                Ok(_) | Err(hold_cell::NoRewrite::Unresolved) => {}
                Err(why) => return Err(format!("its record cannot be written now: {why:?}")),
            }
            let sent = self.owners.rewrite(&lease.cell, valid);
            last = tokio::time::timeout(self.lease_attempt, sent)
                .await
                .unwrap_or(Rewritten::Unresolved);
            match last {
                Rewritten::Written | Rewritten::Unresolved => {}
                Rewritten::Superseded => return Err("another node holds the actor".into()),
                Rewritten::NotSent => {
                    hold_cell::rewrite_dropped(&lease.cell);
                    return Err("nothing was sent: this node may not write it now".into());
                }
            }
        }
        // After the answer, not before it: the hold may have ended, or this node's lease
        // run out, while it was awaited.
        if lease.anchored() != Some(true) {
            return Err(format!("its record was not written: {last:?}"));
        }
        lease
            .acknowledge(None)
            .map_err(|_| "the hold ended while its record was written".to_owned())
    }

    /// The hold's generation, and where the bucket is for it as an open
    /// tells a store: its acknowledged head (a position of an earlier
    /// generation, or none, while nothing of its own has landed). `None`:
    /// the hold ended.
    fn open_position(lease: &LeaseView) -> Option<(u64, wasmkeep_cluster::witness::Position)> {
        use wasmkeep_cluster::witness::Position as At;
        let cell = lease.cell.lock().unwrap_or_else(|p| p.into_inner());
        let hold = cell.as_ref()?;
        let at = match hold.head.acknowledged {
            Some(Position::Known {
                generation, txid, ..
            }) => At { generation, txid },
            _ => At::default(),
        };
        Some((hold.generation, at))
    }

    /// Tells `witness`'s store where the bucket is for the hold's tenure,
    /// answered under its id within a second: asked before a record names
    /// that store. The candidates were chosen by `witness` before the
    /// waits for the actor's lock and the backlog; the word is read again
    /// here, on the live view, against the position this call sends:
    /// [`Opened::NotAsked`] if it no longer allows it, with nothing sent.
    async fn open_for(
        &self,
        lease: &LeaseView,
        address: &ActorAddress,
        witness: wasmkeep_cluster::recorded_head::Witness,
    ) -> Result<Opened, wasmkeep_cluster::takeover::Silence> {
        use wasmkeep_cluster::takeover::Silence;
        let gone = || Silence::NoAnswer("the hold ended".into());
        let actor = crate::cluster::witness_actor(address).ok_or_else(gone)?;
        let (generation, at) = Self::open_position(lease).ok_or_else(gone)?;
        if !wasmkeep_cluster::takeover::opens(
            generation,
            at,
            self.opens_earlier(witness.node.as_str()),
        ) {
            return Ok(Opened::NotAsked);
        }
        self.witness_landed(
            witness.node.as_str(),
            wasmkeep_cluster::witness::StoreId(witness.store.0),
            &actor,
            generation,
            at,
            self.witness_patience.answer,
        )
        .await
        .map(|()| Opened::Answered)
    }

    /// A sweep judgement released `address` carrying its idle origin: the
    /// next expiry passes read it back (bounded; forgotten past 100,000).
    pub(crate) fn note_judged(&self, address: &ActorAddress) {
        let key = self.owner_key(address);
        let mut judged = self.judged.lock().unwrap_or_else(|p| p.into_inner());
        if judged.len() >= JUDGED_MAX {
            judged.clear();
        }
        judged.insert(key.into());
    }

    /// The idle origin an actor's version 2 record carries (`idle-since`,
    /// ADR 0035), for an idle expiry pass: read only for actors this node
    /// refused, whose refused cycles rewrote the record, and once for each
    /// `version` of it (the listing's `ETag`). `None`: none, unreadable, or
    /// not refused here.
    pub(crate) async fn carried_idle_since(
        &self,
        address: &ActorAddress,
        version: &str,
    ) -> Option<u64> {
        if !self.owners.recorded_head() {
            return None;
        }
        let key = self.owner_key(address);
        let judged = self
            .judged
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&*key);
        if !self.pending.was_refused(&key) && !judged {
            return None;
        }
        let carried = || self.carried.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((_, since)) = carried().get(&*key).filter(|(of, _)| of == version) {
            return *since;
        }
        let (read, of) = tokio::time::timeout(self.lease_attempt, async {
            let got = self.store.get(&self.location(&key)).await?;
            let of = got.meta.e_tag.clone();
            Ok::<_, object_store::Error>((got.bytes().await?, of))
        })
        .await
        .ok()?
        .ok()?;
        let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&read)?;
        let since = record.recorded.and_then(|recorded| recorded.idle_since_ms);
        // Another version than was listed, or none that could be told: read again.
        if !version.is_empty() && of.as_deref() == Some(version) {
            let mut carried = carried();
            if carried.len() >= JUDGED_MAX {
                carried.clear();
            }
            carried.insert(key.into(), (version.to_owned(), since));
        }
        since
    }

    /// The generation of `address`'s parked hold if its wake gives no tail
    /// ([`Pending::parked_drained`]). Tests.
    #[cfg(test)]
    pub(crate) fn parked_drained_of(&self, address: &ActorAddress) -> Option<u64> {
        self.pending.parked_drained(&self.owner_key(address))
    }

    /// The ownership record of an actor (ADR 0020). The name is encoded
    /// like the database file name, so any actor name is a safe key.
    pub(crate) fn owner_key(&self, address: &ActorAddress) -> RelativeKey {
        self.assert_mine(address);
        self.record_key(
            address.class(),
            &wasmkeep_storage::encode_segment(address.name()),
        )
    }

    /// The ownership record of `class`'s actor whose record segment is
    /// `record` (as an entry of the ended index spells it): its
    /// [`Self::owner_key`], with no name needed (#702).
    pub(crate) fn record_key(&self, class: &str, record: &str) -> RelativeKey {
        self.root.key(Family::Owners, &format!("{class}/{record}"))
    }

    /// Where the object of `key`, relative to the bucket prefix, is in the
    /// bucket, for a request this node sends to its store itself: the one
    /// place that puts the prefix on such a key.
    pub(crate) fn location(&self, key: &str) -> StorePath {
        StorePath::from(self.root.whole(key))
    }

    /// The first generation of an actor's first ownership record: above
    /// every generation its keys carry and above the app's generation
    /// floor (ADR 0045, section 2, as built in 0.11), so no hold reuses
    /// one. The listing of its keys and the floor's GET; no per-actor
    /// marker under `leases/` is read or written. An app that holds
    /// nothing gets its floor, `markers none`, here, at the first
    /// acquisition that needs it: this node's lease is valid and the app's
    /// fences checked, so no whole-app restore runs beside it.
    ///
    /// Fails closed, whatever version this node reports: a floor that does
    /// not say `markers none`, or none with state under the app, gives no
    /// seed, since a marker left under the app may carry a generation
    /// nothing else does, until `wasmkeep cluster markers clean` (0.14's) folds it.
    async fn seed_generation(&self, address: &ActorAddress) -> Result<u64, AcquireError> {
        use wasmkeep_cluster::generation_floor::{self, SeedError};
        let keys = crate::replica::highest_generation_in_bucket(self, address)
            .await
            .map_err(|_| AcquireError::Unavailable)?;
        let seed = match generation_floor::seed(&self.control_keys, &self.root, keys).await {
            Ok(seed) => seed,
            Err(SeedError::Unavailable(_)) => return Err(AcquireError::Unavailable),
            Err(SeedError::Fenced) => return Err(AcquireError::Unavailable),
            Err(e) => {
                tracing::warn!(
                    actor = %address,
                    "{e}: its first ownership record is not written"
                );
                return Err(AcquireError::Corrupt);
            }
        };
        seed.checked_add(1).ok_or(AcquireError::Corrupt)
    }

    /// [`wasmkeep_cluster::holds::retry`], bounded by an attempt timeout (no
    /// answer: still pending). Background passes keep the full attempt: a
    /// release sent again after one that landed unanswered needs a write
    /// and a read, and a slow entry holds up one slot, not the pass.
    async fn retry_bounded(
        &self,
        entry: PendingEntry,
        held_here: impl Fn(&str, u64) -> bool,
    ) -> Retried {
        let again = entry.clone();
        tokio::time::timeout(
            self.lease_attempt,
            wasmkeep_cluster::holds::retry(&self.owners, entry, held_here),
        )
        .await
        .unwrap_or(Retried::Pending(again))
    }

    /// How long a release made in the foreground (hibernation, a
    /// hand-over, a hold dropped) waits: a lease attempt, at most a
    /// second. One that does not land is parked and retried in the
    /// background, with the full attempt.
    pub(super) fn release_attempt(&self) -> Duration {
        self.lease_attempt.min(Duration::from_secs(1))
    }

    /// One try at the release of `hold`. What a hold that ran nothing may say of the history
    /// is asked last, right before the write: this node's lease must be the one it was
    /// acquired in, without a lapse since (ADR 0068, section 4).
    async fn release_now(&self, hold: &Hold) -> ReleaseAnswer {
        let since = hold.head.by_record.since;
        let stands = || since.is_none_or(|epoch| self.validity.valid_in(epoch));
        self.owners.release_answer_if(hold, stands).await
    }

    /// One release, bounded by [`Self::release_attempt`]. One sent while
    /// this node's lease is not valid, with a hold in hand, is counted if
    /// it lands (ADR 0020, section 1, amendment of 2026-11-14): sent
    /// before the lease task saw a lapse (it ends every hold into the
    /// pending releases, which wait for a valid lease, only at the end of
    /// its next attempt), between its publishing the lapse and its ending
    /// the holds (the lapse hook closing sockets runs in between), or for
    /// a hold registered after that (an acquisition asked before the
    /// lapse, its write landing after).
    ///
    /// Not sent once this node's lease was replaced by another writer: a
    /// lost lease releases nothing (section 1), and the fence, or the next
    /// process of this id, frees the record. Its reason is published before
    /// anything ends by it, so whatever follows from the loss finds it here.
    /// The release stays pending, for good: this process stops.
    async fn send_release(&self, hold: &Hold) -> Released {
        self.gate_for_release(hold).await;
        if self.identity_taken() {
            return Released::Pending;
        }
        let invalid = !self.node_lease_valid();
        let answer = tokio::time::timeout(self.release_attempt(), self.release_now(hold))
            .await
            .unwrap_or(ReleaseAnswer::PENDING);
        let (sent, written) = (answer.released, answer.written);
        if invalid && sent == Released::Released {
            self.released_after_lapse(&hold.key);
        }
        if sent == Released::Released {
            self.release_landed(hold, written);
        }
        // Read back by the conflict's own read (#724): this release,
        // landed with its answer lost (#718), or another hold's record
        // now, and this one's long name goes (#702); an unreadable record,
        // pending, read again in the background.
        if sent == Released::Superseded {
            return match self.superseded_release(hold, answer.read_back) {
                ReadBack::Landed => {
                    if invalid {
                        self.released_after_lapse(&hold.key);
                    }
                    Released::Released
                }
                ReadBack::Superseded => Released::Superseded,
                ReadBack::Unread => Released::Pending,
            };
        }
        sent
    }

    /// A release of `hold` came back `Superseded`: the record no longer
    /// is the version the hold knew. It is judged on the read the release
    /// made after its conflict (`read`, #724: no second read is sent).
    /// Naming nobody at the hold's generation, it is this release, landed
    /// with its answer lost: a try cut off at its bound that landed, then
    /// a try sent again that conflicted with it (ADR 0054, amendment 24;
    /// #718). Within one incarnation of the app only this instance writes
    /// that state ([`wasmkeep_cluster::node_lease::Owners::released_at`]):
    /// another node's acquisition writes a higher generation, and a
    /// removal its mark. (An app deleted and recreated while the release
    /// is pending, which may be long on a slow bucket, starts again at low
    /// generations: what this handling queues is then a hint, an entry the
    /// removal judges again under its own hold, and a pass that checks the
    /// app's incarnation before it deletes anything.) It is then handled
    /// as a release that landed, on the version read: an ended-shaped
    /// actor's entry is queued, a delete's second erase is owed, and an
    /// idle pass's continuation armed for the hold is queued; only the
    /// frozen head's local entry stays ([`Self::landed`]). Any other
    /// record, a mark or none is superseded, as before: the hold's kept
    /// name goes (#702), and a continuation armed for it is cleared. An
    /// unreadable record (or no read) does nothing: the caller keeps the
    /// release pending, read again.
    fn superseded_release(
        &self,
        hold: &Hold,
        read: Option<wasmkeep_cluster::node_lease::ReadBack>,
    ) -> ReadBack {
        use wasmkeep_cluster::node_lease::ReadBack as Read;
        match read {
            Some(Read::ReleasedAt(version)) => {
                self.read_back_done(&hold.key);
                tracing::info!(key = %crate::logging::text(&hold.key), generation = hold.generation, "a release came back superseded, and the record read back shows it landed with its answer lost: handled as released");
                self.landed(hold, Some(version), true);
                ReadBack::Landed
            }
            Some(Read::Other) => {
                self.read_back_done(&hold.key);
                self.release_superseded(hold);
                ReadBack::Superseded
            }
            Some(Read::Unreadable) | None => ReadBack::Unread,
        }
    }

    /// A release of `hold` that did not land, as far as this node can
    /// tell: its long name goes (#702), and a continuation armed for it
    /// is cleared.
    fn release_superseded(&self, hold: &Hold) {
        self.forget_acquired_name(&hold.key, hold.generation);
        self.idle_passes.end_armed(&hold.key, Some(hold.generation));
    }

    /// A release of `hold` landed, `written` the version its answer gave:
    /// its frozen head's entry ends, and a hold that wrote is remembered
    /// for its idle pass (ADR 0042, section 3).
    fn release_landed(&self, hold: &Hold, written: Option<wasmkeep_cluster::lease::Version>) {
        self.landed(hold, written, false);
    }

    /// [`Self::release_landed`]; `read_back`: its version was read back
    /// after the release came back `Superseded`
    /// ([`Self::superseded_release`]). Then the frozen head's local entry
    /// stays, as for a superseded release (ADR 0035, section 2): the
    /// record read back names nobody at the hold's generation, but the
    /// resolver of an unresolved acquire of this instance at that
    /// generation may have written it, with the head that acquisition
    /// recorded rather than the one this hold froze. What follows needs
    /// only "released at this generation"; the local floor needs the
    /// head, so it is kept.
    fn landed(
        &self,
        hold: &Hold,
        written: Option<wasmkeep_cluster::lease::Version>,
        read_back: bool,
    ) {
        if !read_back {
            self.pending.release_landed(hold);
        }
        self.ended_after_release(hold);
        self.expired_deleted.released(hold, written.as_ref());
        self.expired_alarmed.released(hold, written.as_ref());
        self.note_idle_release(hold, written, read_back);
    }

    /// A release that landed while this node's lease was not valid:
    /// another node may take the actor at once, without the fence.
    /// Counted here, since the record it leaves names nobody, and the
    /// node that takes it sees an ordinary released actor; logged for the
    /// first since the lease was last valid ([`InvalidReleases`]).
    fn released_after_lapse(&self, key: &str) {
        crate::metrics::inc(&crate::metrics::METRICS.releases_after_lapse);
        if self.invalid_releases.count() {
            tracing::warn!(
                key,
                "released an actor after this node's lease ran out: another node may take it \
                 now; any more until the lease is valid again are counted, and logged then"
            );
        }
    }

    /// This node's lease is valid again: logs how many actors were
    /// released while it was not, if more than the one already logged.
    pub(super) fn lease_valid_again(&self) {
        let n = self.invalid_releases.valid_again();
        if n > 1 {
            tracing::warn!(
                released = n,
                "released actors after this node's lease ran out, the first logged above; \
                 its lease is valid again"
            );
        }
    }

    /// Releases a hold a removal took out and did not end
    /// ([`LeaseHold::take_for_removal`]), in the background, as dropping
    /// it would have.
    pub(crate) fn release_taken(self: &Arc<Self>, hold: Hold) {
        let cluster = Arc::clone(self);
        let in_flight = InFlight::start(&cluster.pending.in_flight);
        tokio::spawn(async move {
            let _in_flight = in_flight;
            cluster.release_or_park(hold).await;
        });
    }

    /// A hold a removal ended with its mark (ADR 0054, section 4): its
    /// local evidence ends, as after a release that landed. The record is
    /// the mark, then absent: nothing is acknowledged for that history.
    pub(crate) fn removal_ended(&self, hold: &Hold) {
        self.owners.ended(&hold.key, hold.generation);
        self.pending.release_landed(hold);
        self.forget_acquired_name(&hold.key, hold.generation);
    }

    /// Keeps the head `hold` froze for [`RELEASED_HEAD_KEPT`], whatever its
    /// release does meanwhile.
    fn keep_head(self: &Arc<Self>, hold: &Hold) {
        let (key, generation) = (hold.key.clone(), hold.generation);
        self.pending.local().keep(&key, generation);
        let cluster = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::time::sleep(RELEASED_HEAD_KEPT).await;
            if let Some(cluster) = cluster.upgrade() {
                cluster.pending.acquisition_finished(&key, generation);
            }
        });
    }

    /// Sends a release once; if it did not land, it waits in the pending
    /// set.
    async fn release_or_park(&self, hold: Hold) -> LeaseReturn {
        self.after_rewrite(&hold).await;
        self.release_or_keep(hold).await
    }

    /// [`Self::release_or_park`] for a caller that holds the actor's lock
    /// (a parked record's release): no rewrite of the hold is being sent,
    /// so there is none to wait for.
    async fn release_or_keep(&self, hold: Hold) -> LeaseReturn {
        match self.send_release(&hold).await {
            Released::Released => LeaseReturn::Released,
            Released::Superseded => LeaseReturn::Superseded,
            Released::Pending | Released::Unchanged => {
                self.pending.push(PendingEntry::Release(hold));
                LeaseReturn::Pending
            }
        }
    }

    /// Where to send a request for `address`: the node its record names,
    /// if that is another node whose named process this node's view shows
    /// live; `None` to try here (ADR 0020, section 3). A hint only.
    pub(crate) async fn other_owner(
        &self,
        address: &ActorAddress,
    ) -> Result<Option<String>, AcquireError> {
        let key = self.owner_key(address);
        self.owners
            .other_owner(&key, |node, instance| {
                self.peers
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(node)
                    .is_some_and(|p| p.instance.as_deref() == Some(instance))
            })
            .await
    }

    /// [`Self::other_owner`]'s read in three answers (ADR 0041, section
    /// 1): only `Nobody` may lead to a placement.
    pub(crate) async fn route(
        &self,
        address: &ActorAddress,
    ) -> Result<wasmkeep_cluster::node_lease::Route, AcquireError> {
        let key = self.owner_key(address);
        self.owners
            .route(&key, |node, instance| {
                self.peers
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(node)
                    .is_some_and(|p| p.instance.as_deref() == Some(instance))
            })
            .await
    }

    /// Whether `address`'s record names this process, at any generation
    /// (one read; ADR 0024, section 3).
    pub(crate) async fn names_this_instance(
        &self,
        address: &ActorAddress,
    ) -> Result<bool, AcquireError> {
        self.owners
            .names_this_instance(&self.owner_key(address))
            .await
    }

    /// Whether this node last found that `address` waits for its witness.
    pub(crate) fn waits_for_witness(&self, address: &ActorAddress) -> bool {
        self.pending
            .cooldown(&self.owner_key(address))
            .is_some_and(|(_, why)| why == Cooldown::Witness)
    }

    /// Local observations only. Include a hold even during a lapse, a
    /// parked hold, an acquisition or release using the actor lock, and a
    /// frozen head whose release has yet to land.
    pub(crate) fn local_copy_in_use(&self, address: &ActorAddress) -> bool {
        let key = self.owner_key(address);
        self.pending.holds(&key)
            || self.pending.parked().contains(&key)
            || self.pending.local().get(&key).is_some()
            || self
                .pending
                .locks
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(&*key)
    }

    /// Whether this node holds `address` now, with its lease valid: a
    /// resident actor that acquired it. One that hibernated released it.
    pub(crate) fn holds_here(&self, address: &ActorAddress) -> bool {
        self.node_lease_valid() && self.pending.holds(&self.owner_key(address))
    }

    /// Whether this node keeps `address`'s record parked (ADR 0024).
    pub(crate) fn is_parked(&self, address: &ActorAddress) -> bool {
        self.pending.parked().contains(&self.owner_key(address))
    }

    /// The actors whose record this node keeps parked, each with the
    /// parked generation.
    pub(crate) fn parked(&self) -> Vec<(ActorAddress, u64)> {
        self.pending
            .parked()
            .iter()
            .map(|(hold, address)| (address.clone(), hold.generation))
            .collect()
    }

    /// Releases `address`'s parked record, if it has one, under its
    /// actor's lock (a wake takes it too), and counts it for `reason`; a
    /// release that does not land waits in the pending set. Counted as in
    /// flight from before the parked set is touched: the node never reads
    /// as having nothing pending in between. What the release did, or
    /// `None` if nothing was parked (never parked, or a wake took it).
    pub(crate) async fn release_parked(
        &self,
        address: &ActorAddress,
        reason: &str,
    ) -> Option<LeaseReturn> {
        let key = self.owner_key(address);
        let _in_flight = InFlight::start(&self.pending.in_flight);
        let lock = self.pending.lock_of(&key);
        let _locked = lock.lock().await;
        let hold = self.pending.take_parked(&key, None)?;
        crate::metrics::parked_released(reason, 1);
        tracing::debug!(app = %crate::logging::named(&self.serves), actor = %crate::logging::actor(address), reason, "released a parked record");
        Some(self.release_or_keep(hold).await)
    }

    /// Releases every parked record (a drain, a clean stop).
    pub(crate) async fn release_all_parked(&self, reason: &str) {
        let all = self.parked();
        futures_util::StreamExt::for_each_concurrent(
            futures_util::stream::iter(all),
            PENDING_CONCURRENCY,
            |(address, _)| async move {
                let _ = self.release_parked(&address, reason).await;
            },
        )
        .await;
    }

    /// The safeguard re-read of a parked record (ADR 0024, section 5): if
    /// the record no longer names this instance at the parked generation,
    /// the entry is dropped (nothing to release: the record is not this
    /// hold's any more). A failed read drops nothing; a record that cannot
    /// be decoded neither (it proves nothing).
    pub(crate) async fn drop_parked_if_stale(
        &self,
        address: &ActorAddress,
        generation: u64,
    ) -> Recheck {
        let key = self.owner_key(address);
        let lock = self.pending.lock_of(&key);
        let _locked = lock.lock().await;
        if !self.pending.parked().holds_at(&key, generation) {
            return Recheck::Read;
        }
        match self.owners.still_names_this(&key, generation).await {
            Ok(false) => {
                // Nothing to release: the record is not this node's.
                self.owners.ended(&key, generation);
                if self.pending.take_parked(&key, Some(generation)).is_some() {
                    tracing::warn!(app = %crate::logging::named(&self.serves), actor = %crate::logging::actor(address), generation, "a parked record no longer names this node; forgotten");
                }
                Recheck::Read
            }
            Ok(true) => Recheck::Read,
            Err(AcquireError::Corrupt) => Recheck::Unreadable,
            Err(_) => Recheck::Unanswered,
        }
    }

    /// After an unresolved acquire of `key` at `tried` ended (the caller
    /// holds the actor's lock): a hold parked at an earlier generation is
    /// forgotten if the record no longer names it (the unresolved wake
    /// landed, and the resolver released it, ADR 0024 section 3). Kept if
    /// it still does (the write never landed) or the read fails: the
    /// safeguard re-read and the last socket's release handle the rest.
    async fn forget_parked_behind(&self, key: &str, tried: u64) {
        let Some(parked) = self.pending.parked().generation(key) else {
            return;
        };
        if parked >= tried {
            return;
        }
        let read = tokio::time::timeout(
            self.lease_attempt,
            self.owners.still_names_this(key, parked),
        )
        .await;
        if matches!(read, Ok(Ok(false))) {
            // Nothing to release: the record is not at that generation.
            self.owners.ended(key, parked);
            let _ = self.pending.take_parked(key, Some(parked));
            tracing::info!(
                key,
                parked,
                "a parked record was superseded by a wake that landed unanswered; forgotten"
            );
        }
    }

    /// Whether no release or acquire of this node waits for its outcome.
    pub(crate) fn nothing_pending(&self) -> bool {
        self.pending.is_empty()
    }

    /// Waits until no release is pending or in flight, or `limit` passes.
    /// A node shutting down calls it after its actors stopped, so the
    /// releases reach the bucket before it writes `released` (which frees
    /// what an unresolved acquire may have left: those are not waited for,
    /// [`Pending::releases_empty`]). `false` at once if some are and this
    /// node's lease was replaced: none is sent any more.
    pub(crate) async fn releases_done(&self, limit: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        while !self.pending.releases_empty() {
            if self.identity_taken() || tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }

    /// One pass over the pending set: each release sent again, each
    /// unresolved acquire read (under its actor's lock) and released if it
    /// landed and no hold of it exists here, kept while its record is
    /// unchanged and its wait lasts. Nothing while this node's lease is
    /// not valid.
    /// Whether some entry ended (landed, or found superseded), and whether
    /// some was refused or not tried.
    pub(super) async fn retry_pending(&self) -> Pass {
        if !self.node_lease_valid()
            || self
                .pending
                .entries
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty()
        {
            return Pass {
                ended: false,
                refused: true,
            };
        }
        // In flight for the whole pass: the entries are out of the set while
        // they are tried, and the set must not read as empty meanwhile (a
        // drain would report drained, a clean stop go on).
        let (_pass, entries) = self.pending.take_entries();
        // A release that must keep a pointer is written only in version 3
        // (ADR 0046, rule 7): with the gate as last read closed, it is read
        // again (bounded) before such a release is tried. Never for a
        // release that keeps none, so no other app reads anything more.
        if !self.owners.witness_format()
            && entries.iter().any(|e| {
                matches!(e, PendingEntry::Release(h)
                    if h.head.peers.released_tail(h.generation).ok().flatten().is_some())
            })
        {
            self.witness_gate(false).await;
        }
        // Up to PENDING_CONCURRENCY entries at once: after a lapse a node
        // may hold thousands, and one at a time over a slow bucket a pass
        // would take minutes (a drain could not report drained meanwhile,
        // nor a shutdown's releases finish).
        //
        // A bucket that refuses or throttles leaves every entry pending:
        // after PENDING_CONCURRENCY such outcomes in a row with none ended,
        // the pass starts no more (the rest go back), so it does not send
        // thousands of writes to a refusing bucket, beside the node lease's
        // own renewals. The loop's back-off then spaces the passes.
        use futures_util::StreamExt as _;
        let refused_in_a_row = AtomicUsize::new(0);
        let refused_in_a_row = &refused_in_a_row;
        let outcomes: Vec<Tried> = futures_util::stream::iter(entries)
            .map(|entry| async move {
                if !self.node_lease_valid()
                    || refused_in_a_row.load(Ordering::SeqCst) >= PENDING_CONCURRENCY
                {
                    self.pending.push(entry);
                    return Tried::Refused;
                }
                let retried = match entry {
                    // As `holds::retry` does, keeping apart a release that
                    // landed (its frozen head's entry ends) from one
                    // superseded (it stays, ADR 0035 section 2); a
                    // superseded one is read back first (#718).
                    PendingEntry::Release(hold) => {
                        self.after_rewrite(&hold).await;
                        // As in `send_release`.
                        if self.identity_taken() {
                            self.pending.push(PendingEntry::Release(hold));
                            return Tried::Refused;
                        }
                        let answer = tokio::time::timeout(
                            self.lease_attempt,
                            self.owners.release_answer(&hold),
                        )
                        .await
                        .unwrap_or(ReleaseAnswer::PENDING);
                        let (sent, written) = (answer.released, answer.written);
                        match sent {
                            Released::Released => {
                                self.release_landed(&hold, written);
                                Retried::Ended
                            }
                            // Not this hold's record any more, unless it
                            // is this release, landed with its answer lost
                            // (a try cut off at its bound, sent again):
                            // read back, it is handled as landed on the
                            // version read; otherwise a continuation an
                            // idle pass armed for it is cleared (ADR 0042,
                            // ADR 0054 amendment 24).
                            // A record read back unreadable keeps the
                            // release pending, read again on the next
                            // passes, up to READ_BACK_TRIES in a row.
                            Released::Superseded => {
                                match self.superseded_release(&hold, answer.read_back) {
                                    ReadBack::Landed | ReadBack::Superseded => Retried::Ended,
                                    ReadBack::Unread
                                        if self.read_back_unanswered(&hold.key, hold.generation)
                                            < READ_BACK_TRIES =>
                                    {
                                        Retried::Pending(PendingEntry::Release(hold))
                                    }
                                    ReadBack::Unread => {
                                        self.read_back_done(&hold.key);
                                        tracing::info!(key = %crate::logging::text(&hold.key), generation = hold.generation, tries = READ_BACK_TRIES, "a release came back superseded and the record read back was unreadable: given up as superseded; its ended entry, if any, is written by idle expiry");
                                        self.owners.ended(&hold.key, hold.generation);
                                        self.release_superseded(&hold);
                                        Retried::Ended
                                    }
                                }
                            }
                            Released::Pending | Released::Unchanged => {
                                Retried::Pending(PendingEntry::Release(hold))
                            }
                        }
                    }
                    entry @ PendingEntry::Unresolved { .. } => {
                        let lock = self.pending.lock_of(entry.key());
                        let _locked = lock.lock().await;
                        // As in `send_release`.
                        if self.identity_taken() {
                            self.pending.push(entry);
                            return Tried::Refused;
                        }
                        let (key, tried) = match &entry {
                            PendingEntry::Unresolved {
                                key, generation, ..
                            } => (key.clone(), *generation),
                            PendingEntry::Release(_) => unreachable!("matched above"),
                        };
                        let retried = self
                            .retry_bounded(entry, |key, generation| {
                                self.pending.held_at(key, generation)
                            })
                            .await;
                        if matches!(retried, Retried::Ended | Retried::Behind) {
                            self.pending.acquisition_finished(&key, tried);
                            self.forget_parked_behind(&key, tried).await;
                        }
                        retried
                    }
                };
                match retried {
                    Retried::Pending(entry) => {
                        self.pending.push(entry);
                        refused_in_a_row.fetch_add(1, Ordering::SeqCst);
                        Tried::Refused
                    }
                    // The bucket answered a read: not a refusal, though the
                    // entry stays (its record unchanged, its wait not
                    // over). Nor proof that writes go through: the count of
                    // refusals in a row is left as it is.
                    Retried::Waiting(entry) => {
                        self.pending.push(entry);
                        Tried::Waiting
                    }
                    Retried::Ended => {
                        refused_in_a_row.store(0, Ordering::SeqCst);
                        Tried::Ended
                    }
                    // Nothing was asked: the count is left as it is.
                    Retried::Behind => Tried::Ended,
                }
            })
            .buffer_unordered(PENDING_CONCURRENCY)
            .collect()
            .await;
        Pass {
            ended: outcomes.contains(&Tried::Ended),
            refused: outcomes.contains(&Tried::Refused),
        }
    }
}

/// Retries the pending set every quarter second, backing off to every 4 s
/// while passes end nothing and some entry is refused (the bucket
/// refusing, ADR 0020 section 3), until the cluster is dropped. A pass
/// whose entries only wait (unresolved acquires whose record has not
/// changed) runs again a second later: they are read again often enough,
/// and a release added meanwhile waits a second at most.
pub(super) async fn pending_loop(cluster: Weak<Cluster>) {
    const FIRST: Duration = Duration::from_millis(250);
    const WAITING: Duration = Duration::from_secs(1);
    const MOST: Duration = Duration::from_secs(4);
    let mut wait = FIRST;
    loop {
        tokio::time::sleep(wait).await;
        let Some(c) = cluster.upgrade() else {
            return;
        };
        let pass = c.retry_pending().await;
        // Parked records are not entries to retry: a node with one parked
        // for days must still try a new entry within a quarter second.
        wait = if pass.ended || !c.pending.has_entries() {
            FIRST
        } else if !pass.refused {
            WAITING
        } else {
            (wait * 2).min(MOST)
        };
    }
}

/// What an open asked before a second write of a record did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opened {
    /// The store answered under the id about to be named.
    Answered,
    /// Not sent: the position is of an earlier generation and the store's
    /// node no longer announces `witness`.
    NotAsked,
}

/// Whether a hold is still valid, without owning it.
#[derive(Debug, Clone)]
pub(crate) struct LeaseView {
    cell: Cell,
    epoch: u64,
    validity: Arc<NodeValidity>,
}

impl LeaseView {
    /// A view that is always valid (tests of code that takes one).
    #[cfg(test)]
    pub(crate) fn always_valid(generation: u64) -> Self {
        let validity = NodeValidity::new();
        let _ = validity.publish(Some(now().plus(u64::MAX)));
        Self {
            cell: Arc::new(Mutex::new(Some(Hold {
                key: "owners/test".into(),
                generation,
                version: wasmkeep_cluster::lease::Version(String::new()),
                previous: None,
                died_at_ms: None,
                // Verified at the explicit pre-history position.
                head: wasmkeep_cluster::hold_cell::HoldHead {
                    acknowledged: Some(wasmkeep_cluster::recorded_head::Position::Empty),
                    ..Default::default()
                },
            }))),
            epoch: 0,
            validity: Arc::new(validity),
        }
    }

    /// A view valid until the returned validity is invalidated (tests of
    /// what a lapse during an operation does).
    #[cfg(test)]
    pub(crate) fn lapsable(generation: u64) -> (Self, Arc<NodeValidity>) {
        let view = Self::always_valid(generation);
        let validity = Arc::clone(&view.validity);
        (view, validity)
    }

    /// The acknowledgement critical section (ADR 0035, section 2): under
    /// the hold cell's lock, the hold must still be here and valid in its
    /// epoch; then `advance`, if given, becomes its acknowledged head.
    /// `None` only checks (a periodic snapshot, the snapshot after a
    /// reset). Refused: [`ReplicaError::Late`](crate::replica::ReplicaError).
    pub(crate) fn acknowledge(&self, advance: Option<Position>) -> Result<(), Late> {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::acknowledge(&self.cell, || validity.valid_in(epoch), advance)
    }

    /// The witness answered for segment `txid` of `backlog` (ADR 0046),
    /// asked under the backlog's naming number `naming`: decided with the
    /// hold's validity read under its cell's lock, after the round trip
    /// ([`Queue::answered_under`](wasmkeep_cluster::backlog::Queue::answered_under)).
    /// An answer asked before the level ended and came back is not this
    /// level's. The caller holds the backlog's lock, taken before the
    /// cell's.
    pub(crate) fn answered_under<T>(
        &self,
        backlog: &mut wasmkeep_cluster::backlog::Queue<T>,
        naming: u64,
        txid: u64,
        reply: wasmkeep_cluster::witness::WitnessReply,
        elapsed: Duration,
        now_ms: u64,
    ) -> wasmkeep_cluster::witness::Decision {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.answered_under(
            naming,
            &self.cell,
            || validity.valid_in(epoch),
            txid,
            reply,
            elapsed,
            now_ms,
        )
    }

    /// The level of `backlog` comes back on the store the hold's record
    /// names, which was just told the bucket holds the tenure up to `told`
    /// ([`Queue::resume`](wasmkeep_cluster::backlog::Queue::resume)).
    pub(crate) fn resume<T>(
        &self,
        backlog: &mut wasmkeep_cluster::backlog::Queue<T>,
        told: Option<u64>,
    ) -> Result<u64, wasmkeep_cluster::backlog::NotNow> {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.resume(&self.cell, || validity.valid_in(epoch), told)
    }

    /// The level of `backlog` starts on the store a rewritten record names
    /// ([`Queue::renamed`](wasmkeep_cluster::backlog::Queue::renamed)).
    pub(crate) fn renamed<T>(
        &self,
        backlog: &mut wasmkeep_cluster::backlog::Queue<T>,
    ) -> Result<u64, wasmkeep_cluster::backlog::NotNow> {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.renamed(&self.cell, || validity.valid_in(epoch))
    }

    /// Segment `txid` of `backlog` judged again after the backlog changed
    /// ([`Queue::recheck`](wasmkeep_cluster::backlog::Queue::recheck)).
    pub(crate) fn recheck<T>(
        &self,
        backlog: &mut wasmkeep_cluster::backlog::Queue<T>,
        txid: u64,
        now_ms: u64,
    ) -> wasmkeep_cluster::witness::Decision {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.recheck(&self.cell, || validity.valid_in(epoch), txid, now_ms)
    }

    /// The bucket holds segment `txid` of `backlog`, its oldest
    /// ([`Queue::landed`](wasmkeep_cluster::backlog::Queue::landed)).
    pub(crate) fn landed<T>(
        &self,
        backlog: &mut wasmkeep_cluster::backlog::Queue<T>,
        txid: u64,
    ) -> Option<Result<wasmkeep_cluster::backlog::Landed<T>, Late>> {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.landed(&self.cell, || validity.valid_in(epoch), txid)
    }

    /// Marks a hold that names a witness drained (ADR 0046, rule 5): one
    /// whose tenure acknowledges at the bucket only, never on the witness.
    pub(crate) fn drained_strict(&self) {
        let _ = hold_cell::drained(&self.cell);
    }

    /// Marks the hold drained if `backlog` is empty (ADR 0046, rule 5).
    pub(crate) fn drained_if_empty<T>(&self, backlog: &wasmkeep_cluster::backlog::Queue<T>) {
        backlog.drained_if_empty(&self.cell);
    }

    /// The hold's record is of the recorded-head format (tests of a
    /// second write, which needs it).
    #[cfg(test)]
    pub(crate) fn set_recorded(&self) {
        if let Some(hold) = self.cell.lock().unwrap_or_else(|p| p.into_inner()).as_mut() {
            hold.head.recorded = true;
        }
    }

    /// Names `witness` as this hold's (ADR 0046, section 3.2), in the hold
    /// only: a stand-in for the acquisition that writes it into the record,
    /// so that tests can run a tenure with a witness before a node picks
    /// one. Refused (false) for a hold that carries a tail (rule 4) or
    /// that ended.
    #[cfg(test)]
    pub(crate) fn name_witness(&self, witness: wasmkeep_cluster::recorded_head::Witness) -> bool {
        let mut cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        match cell.as_mut() {
            Some(hold) if hold.head.peers.tail.is_none() => {
                hold.head.peers.witness = Some(witness);
                // As an acquisition naming it: nothing is on it yet.
                hold.head.peers.drained = true;
                true
            }
            _ => false,
        }
    }

    /// The hold resolved its tail (ADR 0046, rule 2): under its cell's lock
    /// and validity check. Late once the hold ended or lapsed.
    pub(crate) fn tail_resolved(&self) -> Result<(), Late> {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::resolved(&self.cell, || validity.valid_in(epoch))
    }

    /// The witness and the tail the hold carries (ADR 0046), while it
    /// lives.
    pub(crate) fn peers(&self) -> Option<hold_cell::Peers> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|h| h.head.peers)
    }

    /// After a successful restore: the verified head, set under the cell's
    /// lock and validity check before activation.
    pub(crate) fn verify(&self, position: Position) -> Result<(), Late> {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::verify(&self.cell, || validity.valid_in(epoch), position)
    }

    /// The hold's acknowledged head while it lives (`None`: ended, or not
    /// verified yet).
    pub(crate) fn acknowledged_head(&self) -> Option<Position> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|h| h.head.acknowledged)
    }

    /// What the hold's restore must reach before activation (ADR 0035,
    /// section 3): its inherited requirement, in an app that writes the
    /// recorded-head format (`None` otherwise), and its record's key.
    pub(crate) fn floor(&self) -> (Option<Requirement>, Option<String>) {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        let Some(hold) = cell.as_ref() else {
            return (None, None);
        };
        (
            hold.head.inherited.filter(|_| hold.head.recorded),
            Some(hold.key.clone()),
        )
    }

    /// Whether the hold may tell a history that ends at `end` only once it is anchored (ADR
    /// 0068, section 2), in an app whose nodes go by the record. False for a hold that
    /// ended: whatever follows finds that.
    pub(crate) fn must_anchor(&self, end: wasmkeep_cluster::replication::SegmentId) -> bool {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref()
            .is_some_and(|hold| hold.head.recorded && !hold.is_settled(end))
    }

    /// The app goes by its records, as this hold finds before it restores or lists
    /// ([`hold_cell::goes_by_record`]).
    pub(crate) fn goes_by_record(&self) {
        hold_cell::goes_by_record(&self.cell, self.epoch);
    }

    /// Whether the record that it acquired may be of an open gate
    /// ([`HoldHead::may_be_of_an_open_gate`](hold_cell::HoldHead::may_be_of_an_open_gate)).
    pub(crate) fn may_be_of_an_open_gate(&self) -> bool {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref()
            .is_some_and(|hold| hold.head.may_be_of_an_open_gate())
    }

    /// Whether it found that the app does.
    pub(crate) fn by_record(&self) -> bool {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref()
            .is_some_and(|hold| hold.head.by_record.since.is_some())
    }

    /// Has its release say that what it restored is the actor's history, and whether it will
    /// ([`hold_cell::prove`]).
    pub(crate) fn prove(&self) -> bool {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::prove(&self.cell, || validity.valid_in(epoch))
    }

    /// The hold goes on to run the actor ([`hold_cell::activated`]).
    pub(crate) fn activated(&self) {
        hold_cell::activated(&self.cell);
    }

    /// An object of the hold's own goes to the history ([`hold_cell::sending`]).
    pub(crate) fn sending(&self) {
        hold_cell::sending(&self.cell);
    }

    /// What became of one is known ([`hold_cell::answered`]).
    pub(crate) fn answered(&self) {
        hold_cell::answered(&self.cell);
    }

    /// What an idle pass's own listing says of the stamp it found
    /// ([`hold_cell::passes_on`]).
    pub(crate) fn passes_on(&self, listing: &wasmkeep_cluster::replication::Listing) {
        hold_cell::passes_on(&self.cell, listing);
    }

    /// Whether the hold's record is known to carry its own stamp; `None` once it ended.
    pub(crate) fn anchored(&self) -> Option<bool> {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref().map(|hold| hold.head.anchored)
    }

    /// The requirement the hold inherited at acquisition (tests).
    #[cfg(test)]
    pub(crate) fn inherited(&self) -> Option<wasmkeep_cluster::local_heads::Requirement> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|h| h.head.inherited)
    }

    /// [`NodeValidity::while_valid`]. Not whether the hold is still here:
    /// what its holder decided may still be sent once it let the actor go.
    pub(crate) async fn while_valid<T>(&self, request: impl Future<Output = T>) -> Option<T> {
        self.validity.while_valid(self.epoch, request).await
    }

    /// The epoch of this node's lease that the hold was acquired in.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether this node may still act as the owner: the hold exists here
    /// and this node's lease is valid, without a lapse since the hold was
    /// acquired.
    pub(crate) fn is_valid(&self) -> bool {
        self.validity.valid_in(self.epoch)
            && self
                .cell
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some()
    }
}

/// Why this node may not run an event for an actor.
#[derive(Debug)]
pub(crate) enum OwnershipError {
    /// Another node holds the actor; retry it there until about `until_ms`.
    NotOwner {
        /// The holder's node id.
        owner: String,
        /// Until when to send to it without asking the bucket again.
        until_ms: u64,
    },
    /// Not now: the bucket did not answer, this node's lease is not valid,
    /// a write's outcome is unknown, the actor's previous connection is
    /// still closing. Answered 503 with `Retry-After`.
    Unavailable(String),
    /// Something a retry will not fix: an unreadable ownership record or
    /// node lease, a history that cannot be restored, local file trouble.
    /// Answered 500.
    Broken(String),
    /// This node may not run the actor now and no peer can take it: it
    /// cannot open the app's secrets (ADR 0016). Answered 503.
    Refused(String),
    /// This node is draining and does not claim: send the event to `peer`,
    /// which claims for itself (ADR 0014).
    Elsewhere {
        /// The chosen peer's node id.
        peer: String,
    },
}

#[cfg(test)]
mod pending_tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    /// Whoever asks while a pass takes the only entry must not find nothing
    /// pending: here the pass begins and takes it after the question was
    /// asked, and before the set could be looked at.
    #[test]
    fn a_pass_that_begins_during_the_question_is_seen() {
        let pending = Arc::new(Pending::default());
        pending.push(PendingEntry::Unresolved {
            key: "owners/x".into(),
            generation: 1,
            before: None,
            until_steady_ms: 0,
        });
        let mut entries = pending.entries.lock().unwrap();
        let asked = std::thread::spawn({
            let pending = Arc::clone(&pending);
            move || pending.is_empty()
        });
        // Time to read whatever it reads before the set.
        std::thread::sleep(Duration::from_millis(200));
        let pass = InFlight::start(&pending.in_flight);
        let taken = std::mem::take(&mut *entries);
        drop(entries);
        assert!(!asked.join().unwrap(), "empty, with {} taken", taken.len());
        drop(pass);
        assert!(pending.is_empty());
    }

    /// An entry is in the set or with a pass that has taken it, at any
    /// moment: whoever asks meanwhile must not find nothing pending.
    #[test]
    fn nothing_is_never_pending_while_passes_take_an_entry_and_put_it_back() {
        let pending = Arc::new(Pending::default());
        pending.push(PendingEntry::Unresolved {
            key: "owners/x".into(),
            generation: 1,
            before: None,
            until_steady_ms: 0,
        });
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let passes = std::thread::spawn({
            let (pending, stop) = (Arc::clone(&pending), Arc::clone(&stop));
            move || {
                while !stop.load(Ordering::SeqCst) {
                    let (_pass, entries) = pending.take_entries();
                    for entry in entries {
                        pending.push(entry);
                    }
                }
            }
        });
        let empty = (0..200_000).filter(|_| pending.is_empty()).count();
        stop.store(true, Ordering::SeqCst);
        passes.join().unwrap();
        assert_eq!(empty, 0, "read as empty with an entry pending");
    }
}

#[cfg(test)]
mod anchor_tests {
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use wasmkeep_cluster::replication::SegmentId;

    use super::*;

    /// ADR 0068, section 3: the write of the anchor is confirmed, but while its answer was
    /// awaited the hold ended, or this node's lease did. The hold runs nothing, though the
    /// record has its stamp.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_confirmed_anchor_of_a_hold_that_is_over_activates_nothing() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Meanwhile {
            Nothing,
            HoldEnds,
            LeaseEnds,
        }
        for meanwhile in [
            Meanwhile::Nothing,
            Meanwhile::HoldEnds,
            Meanwhile::LeaseEnds,
        ] {
            let slow = Arc::new(ThrottledStore::new(
                InMemory::new(),
                ThrottleConfig::default(),
            ));
            let store: Arc<dyn ObjectStore> = slow.clone();
            let format = StorePath::from(app_format::key("", "t", "default"));
            let body = app_format::ENABLED_BODY.to_vec();
            store.put(&format, body.into()).await.unwrap();
            let mut config = ClusterConfig::over_one_client("a", "http://a", store.clone());
            config.app = "t/default".into();
            config.lease = LeaseConfig::new(3_000, 200, 500, 100).unwrap();
            config.heartbeat = Duration::from_millis(500);
            let node = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
            node.identity().await.unwrap();
            while !node.node_lease_valid() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let x = ActorAddress::new("t", "c", "x").unwrap();
            // Its third hold, on what the first wrote: no record names that end.
            for _ in 0..2 {
                let before = LeaseHold::acquire(&node, &x).await.unwrap();
                assert_eq!(before.release().await, LeaseReturn::Released);
            }
            let hold = LeaseHold::acquire(&node, &x).await.unwrap();
            let view = hold.view();
            view.verify(Position::Known {
                generation: 1,
                txid: 2,
                checksum: 7,
            })
            .unwrap();
            assert!(view.must_anchor(SegmentId {
                generation: 1,
                txid: 2
            }));
            // A second write that was recorded, and cut before anything was sent.
            node.owners.set_witness_format(true);
            let witness = wasmkeep_cluster::recorded_head::Witness {
                node: wasmkeep_cluster::recorded_head::NodeName::new("w").unwrap(),
                store: wasmkeep_cluster::recorded_head::StoreId([3; 16]),
            };
            let cut = node.owners.rewriting(&view.cell, || true, Some(witness));
            cut.unwrap();
            slow.config_mut(|c| c.wait_put_per_call = Duration::from_millis(600));
            let anchor = node.anchor_hold(&x, &view);
            let ends = async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                match meanwhile {
                    Meanwhile::Nothing => {}
                    Meanwhile::HoldEnds => {
                        hold_cell::end(&view.cell).unwrap();
                    }
                    Meanwhile::LeaseEnds => {
                        let _ = view.validity.publish(None);
                    }
                }
            };
            let (anchored, ()) = tokio::join!(anchor, ends);
            assert_eq!(
                anchored.is_ok(),
                meanwhile == Meanwhile::Nothing,
                "{meanwhile:?}: {anchored:?}"
            );
            let key = node.location(&node.owner_key(&x));
            let body = store.get(&key).await.unwrap().bytes().await.unwrap();
            let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap();
            assert_eq!(record.witness(), None);
            assert_eq!(record.recorded.unwrap().set_at, record.generation);
        }
    }
}
