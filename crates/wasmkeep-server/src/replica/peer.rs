//! The owner's side of a tenure with a witness ([ADR 0046]): a write
//! acknowledged once another node holds it.
//!
//! A hold whose tenure names a witness, in a class that uses the level,
//! ships each segment twice, in order: appended to the witness, and queued
//! for the bucket, which its uploader task sends one at a time, as a
//! strict hold would. The write is acknowledged at the witness's answer
//! when the answer is "held", the backlog counting the segment is within
//! 4 MiB and 2 s, and the hold is still valid, read under the hold cell's
//! lock after the round trip; otherwise it waits until the backlog is back
//! within the bounds or its own segment has landed, whichever comes first
//! (that is the strict acknowledgement). The rules themselves are
//! `wasmkeep_cluster::backlog`, which the simulation drives too.
//!
//! - The hold's acknowledged head, and so its recorded head (ADR 0035),
//!   moves at the acknowledgement: at the witness's answer for a write the
//!   witness holds.
//! - A witness that does not answer within a second, or answers with an
//!   error, ends the level for the tenure: every later write waits for the
//!   bucket. "No room" keeps the level: that write waits, the next asks
//!   again.
//! - When the bucket holds a segment the witness held, the witness is told
//!   (`landed`) in the background, never at a write's expense (after the
//!   level ended too, so that it drops what it held). One that reached the
//!   bucket without the
//!   witness ("no room", a segment larger than the backlog's bound, which
//!   is never sent, a reset or a first snapshot) leaves the witness's head
//!   behind: its landing is owed, and told before the next append.
//! - Once the level ended there is no next append: a landing still owed is
//!   told in the background like the others, since the witness may hold a
//!   segment whose answer came late or never. When the hold ends, the last
//!   landing of the tenure is told once more, for the ones that were lost:
//!   a witness told nothing keeps those bytes, and they count against what
//!   it may hold.
//! - Once the backlog is empty the hold is marked drained: its release then
//!   names neither the witness nor a tail (rule 5). A hold that ends with a
//!   backlog releases its witness as a tail at its own generation.
//! - A failed upload stops the uploads for good: replication has failed,
//!   the actor is given up, and the backlog stays on the witness for the
//!   takeover to carry to the bucket.
//! - A hold whose release names its witness as a tail leaves the acknowledged
//!   writes of its backlog, or that there are none, to the node
//!   ([`WitnessCalls::keep`]): its own takeover uploads them if the witness is
//!   dead by then (`cluster::owner_tails`).
//! - `storage.flush`, a reset, the snapshot after it, an idle one and
//!   `delete-self-durable` wait for an empty backlog first
//!   ([`Replica::drain_backlog`]): their meaning does not change. A periodic
//!   snapshot does not: under steady writes the backlog is never empty at an
//!   event's end. It is copied there, and sent once the bucket has the segment
//!   at its position ([`Replica::start_periodic_snapshot`]).
//!
//! - A level that ended comes back (ADR 0046, the holder's second write).
//!   Each tenure of the level has a task that tends it ([`tend`]): once
//!   the backlog is empty it asks the store the record names where the
//!   bucket is told ([`WitnessCalls::open`]) and, answered under the same
//!   id, turns the level on again with no record write (a resume); when
//!   that store is gone, leaving or silent for too long, or the tenure
//!   was acquired with a tail it resolved or with no witness, it asks
//!   the node to write the record again ([`WitnessCalls::rewrite`]), and
//!   starts the level on the store the record then names. Never with a
//!   backlog, never while a rewrite is unresolved, and only once the app's
//!   upgrade floor allows it ([`WitnessCalls::tends`]).
//!   A tenure that has landed nothing of its own generation yet tells a
//!   store a position of an earlier generation: it resumes on, or names,
//!   only a store whose node announces `witness` now
//!   (`wasmkeep_cluster::takeover::opens`).
//!
//! The witness's calls are behind [`WitnessCalls`]: the node's client is
//! `cluster::witness_client`, tests use doubles. The witness is named in
//! the record at acquisition (`LeaseHold::acquire_for`), and the takeover
//! that resolves a tail is `replica::takeover`. A tenure whose record names
//! a witness it does not start on (the level refused) is strict, and
//! drained at every acknowledgement ([`Replica::bucket_acknowledged`]).
//!
//! [ADR 0046]: ../../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::sync::Mutex as SyncMutex;
use std::time::Duration;

use futures_util::future::BoxFuture;
use wasmkeep_cluster::backlog::Queue;
use wasmkeep_cluster::hold_cell::{Attempt, NoRewrite};
use wasmkeep_cluster::recorded_head::{StoreId, Witness};
use wasmkeep_cluster::witness::{self as wire, Answer, Decision, Patience, WitnessReply};

use super::*;

/// The witness's two calls the owner makes (ADR 0046): `append` a segment,
/// and tell it a position `landed` in the bucket. An `Err` is an error
/// answer or no answer at all; the caller bounds each call by
/// [`Patience::answer`].
pub(crate) trait WitnessCalls: Send + Sync + std::fmt::Debug {
    /// Whether `witness` takes a landing told outside the level (after the
    /// level ended, at the end of the hold): its node announces `witness`
    /// now.
    fn takes_late_landings(&self, witness: Witness) -> bool;
    /// Whether `witness`'s store answers an open at a position of an
    /// earlier generation than the tenure's: its node announces `witness`
    /// now. Read at each try, never kept: a node may be started again
    /// without it.
    fn opens_earlier(&self, witness: Witness) -> bool;
    /// Asks `witness` to hold `append`.
    fn append(
        &self,
        witness: Witness,
        append: WitnessAppend,
    ) -> BoxFuture<'static, Result<Answer, String>>;
    /// Tells `witness` the bucket holds `actor`'s tenure `generation` up
    /// to `at`.
    fn landed(
        &self,
        witness: Witness,
        actor: String,
        generation: u64,
        at: wire::Position,
    ) -> BoxFuture<'static, Result<(), String>>;
    /// How patient this node is with a witness, and with the bucket behind it.
    fn patience(&self) -> Patience {
        Patience::default()
    }
    /// Keeps what a hold that ended had acknowledged on its witness and not
    /// landed (`cluster::owner_tails`). Nothing by default.
    fn keep(&self, frozen: Frozen) {
        let _ = frozen;
    }
    /// Whether this node tends its tenures at all (ADR 0046, the holder's
    /// second write): the app's upgrade floor was read at the release
    /// that adds it. Below it a tenure keeps the level it started with,
    /// as the release before does.
    fn tends(&self) -> bool {
        false
    }
    /// Whether a level may come back now: [`Self::tends`], and the gate of
    /// `wasmkeep-owner 3` reads open.
    fn may_resume(&self) -> BoxFuture<'static, bool> {
        Box::pin(async { false })
    }
    /// What this node's view says of the store `witness` names.
    fn standing(&self, witness: Witness) -> Standing {
        let _ = witness;
        Standing::Here
    }
    /// Tells `witness` where the bucket is for `actor`'s tenure
    /// `generation` (`at` may be of an earlier generation, for a tenure
    /// that has landed nothing yet) and waits for its answer under its
    /// id: what a holder asks before its level comes back there. It
    /// creates nothing on a store that does not know the tenure.
    fn open(
        &self,
        witness: Witness,
        actor: String,
        generation: u64,
        at: wire::Position,
    ) -> BoxFuture<'static, Result<(), Unopened>> {
        let told = self.landed(witness, actor, generation, at);
        Box::pin(async move { told.await.map_err(|_| Unopened::Silent) })
    }
    /// Writes the hold's record again, for `request` (the node's part:
    /// the gate, the choice of the store, the actor's lock, the write).
    fn rewrite(&self, request: Rewrite) -> BoxFuture<'static, Outcome> {
        let _ = request;
        Box::pin(async { Outcome::Not })
    }
}

/// What a node's view says of the store a record names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    /// Its node is there, announces `witness`, publishes that store id,
    /// says `serving` and is not asked to drain.
    Here,
    /// Its node publishes another store id: an empty or replaced data
    /// directory.
    OtherStore,
    /// Its node is in the view and is asked to drain, or withholds the
    /// word.
    Leaving,
    /// Its node is not in the view, or says `draining` unasked (its
    /// process stops): stopped, restarting, or gone. Told apart from
    /// leaving only by how long it lasts ([`SILENT_FOR`]).
    Away,
}

/// Why a store did not take an open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unopened {
    /// Another store answered under its node.
    OtherStore,
    /// No answer, or an error.
    Silent,
}

/// Why a hold writes its record again, as
/// `wasmkeep_witness_rewrites_total` labels it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Why {
    /// It acquired with a tail, resolved it, and its restore is verified.
    Tail,
    /// It acquired with no witness.
    Unnamed,
    /// Its witness's node answers as another store.
    Gone,
    /// Its witness's node is asked to drain (or says `drained` or
    /// `stuck`), withholds the word, or has been away for
    /// [`SILENT_FOR`].
    Leaving,
    /// Its witness has not answered for [`SILENT_FOR`].
    Silent,
}

impl Why {
    /// The label's value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Tail => "tail",
            Self::Unnamed => "unnamed",
            Self::Gone => "gone",
            Self::Leaving => "leaving",
            Self::Silent => "silent",
        }
    }
}

/// The first step of a rewrite, run under the backlog's lock once the
/// backlog allows it: what [`Rewrite::settled`] is given.
pub(crate) type FirstStep = Arc<dyn Fn() -> Result<Attempt, NoRewrite> + Send + Sync>;

/// What a tenure asks of its node to write its record again.
#[derive(Clone)]
pub(crate) struct Rewrite {
    /// The actor.
    pub(crate) address: ActorAddress,
    /// Its hold.
    pub(crate) lease: LeaseView,
    /// Why.
    pub(crate) why: Why,
    /// Runs the first step under the backlog's lock, with no await
    /// between the backlog's check (the level off, every segment queued in
    /// the bucket) and the hold recording its attempt. It waits a little
    /// for such a moment: a busy actor's backlog is empty between two
    /// writes only.
    #[allow(clippy::type_complexity)]
    pub(crate) settled: Arc<
        dyn Fn(FirstStep) -> BoxFuture<'static, Result<Attempt, NoRewrite>> + Send + Sync + 'static,
    >,
}

impl std::fmt::Debug for Rewrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rewrite")
            .field("address", &self.address)
            .field("why", &self.why)
            .finish_non_exhaustive()
    }
}

/// What a rewrite did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The record is the new one, and the hold took it.
    Written,
    /// Not known: the same write is sent again.
    Unresolved,
    /// The record is another holder's: the hold is over.
    Superseded,
    /// The tenure has no value left to write.
    Spent,
    /// Nothing was written: the gate, no store to name, a store that did
    /// not answer, a backlog.
    Not,
}

/// How long a witness may be silent before another is named in its place.
pub(crate) const SILENT_FOR: Duration = Duration::from_secs(120);
/// The shortest time between two rewrites of one tenure.
const REWRITE_EVERY: Duration = Duration::from_secs(300);
/// From the start of a tenure to its first rewrite, unless its record
/// names no store at the start: that one names the store at once, and
/// the pace counts from it as from an acquisition (#581). Unit tests do
/// not wait ten seconds for it.
const REWRITE_FIRST: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });
/// A resume is tried 1, 2, 4, 8 and 16 s after the level ended, then at
/// this pace.
const RESUME_PACE: Duration = Duration::from_secs(30);
/// A level that ended sooner than this after a resume doubles the wait
/// before the next one, up to [`REWRITE_EVERY`]; one that lasted this
/// long resets it.
const LEVEL_SETTLED: Duration = Duration::from_secs(60);
/// How often a tenure is looked at while its level is off.
const TEND_EVERY: Duration = Duration::from_secs(1);
/// And while its level is on, when nothing says it ended: only its
/// witness's standing can have changed. Unit tests do not wait for it.
const LEVEL_ON_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });

/// A tenure's level (ADR 0046): its witness and the calls that reach it.
/// Fixed for the hold, set when it is acquired.
#[derive(Debug, Clone)]
pub(crate) struct PeerLevel {
    /// The witness the hold's record names.
    pub(crate) witness: Witness,
    /// How the owner reaches it.
    pub(crate) calls: Arc<dyn WitnessCalls>,
}

/// What a segment of the backlog keeps until it lands: its object, the one the
/// witness was asked to hold, and its charge on the node's upload budget.
struct Queued {
    object: HistoryObject,
    segment: Segment,
    _permit: BudgetPermit,
}

/// The backlog of a hold that ended, cut after its last acknowledged write.
#[derive(Debug)]
pub(crate) struct Frozen {
    pub(crate) address: ActorAddress,
    /// The actor as the witness names it.
    actor: String,
    witness: Witness,
    generation: u64,
    /// The last segment of the tenure that the bucket is known to hold.
    landed: Option<u64>,
    segments: Vec<(Segment, HistoryObject)>,
    /// The witness was asked to hold a later segment, which was not
    /// acknowledged: it may hold it.
    more: bool,
}

impl Frozen {
    /// Whether nothing acknowledged was missing from the bucket.
    pub(crate) fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.segments.iter().map(|(_, object)| object.len()).sum()
    }

    /// The same, as a takeover takes it, in the runtime `life`.
    pub(crate) fn kept(self, life: String) -> wasmkeep_cluster::owner_tail::Kept {
        let tail = wasmkeep_cluster::recorded_head::Tail {
            node: self.witness.node,
            store: self.witness.store,
            generation: self.generation,
        };
        let entries = self.segments.iter().map(|(segment, object)| {
            let (at, parent) = positions(segment);
            object.append(self.actor.clone(), at, parent).into_wire()
        });
        let entries = entries.collect();
        wasmkeep_cluster::owner_tail::Kept::new(tail, life, self.landed, entries)
            .with_more(self.more)
    }
}

/// Where `segment` stands, and what it follows, as a witness is told.
fn positions(segment: &Segment) -> (wire::Position, wire::Position) {
    let parent = wire::Position {
        generation: segment.parent_generation,
        txid: segment.id.txid.saturating_sub(1),
    };
    (wire_position(segment.id), parent)
}

impl std::fmt::Debug for Queued {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queued")
            .field("object", &self.object)
            .finish_non_exhaustive()
    }
}

/// What the replica and its uploader share.
#[derive(Debug)]
struct Shared {
    /// Taken before the hold cell's lock, never across an await.
    queue: SyncMutex<Queue<Queued>>,
    /// Bumped at every change the waiters care for: a segment queued, one
    /// landed, the uploads stopped.
    changed: watch::Sender<u64>,
    /// The origin of the backlog's clock.
    base: tokio::time::Instant,
    /// Whether the witness was asked to hold anything in this tenure.
    asked: std::sync::atomic::AtomicBool,
    /// The last segment the witness was asked to hold.
    last_asked: std::sync::atomic::AtomicU64,
    /// Whether a landing at or past [`Self::last_asked`] was told after
    /// the level ended: the witness holds nothing later, so the landings
    /// that follow are not told.
    late_told: std::sync::atomic::AtomicBool,
    /// The landings to tell, one call at a time.
    telling: Arc<Telling>,
    /// The store the level appends to: the witness the hold's record
    /// names, once the level started on it. `None`: a tenure that names
    /// none (yet).
    witness: SyncMutex<Option<Witness>>,
    /// The tenure has no value left to write in its record.
    spent: std::sync::atomic::AtomicBool,
    /// The record carried a tail when the tenure started, not dropped yet.
    tail: std::sync::atomic::AtomicBool,
    /// Told when an answer of the witness ended the level: the task that
    /// tends the tenure looks at it then, not at every write.
    ended: tokio::sync::Notify,
}

impl Shared {
    fn queue(&self) -> std::sync::MutexGuard<'_, Queue<Queued>> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.base.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn bump(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    fn witness(&self) -> Option<Witness> {
        *self
            .witness
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Runs `then` under the backlog's lock, now and again at each change
    /// of the backlog, until it gives an answer or `within` has passed
    /// (`None`). A tenure whose level is off has an empty backlog between
    /// two writes: this is how the moment is caught.
    async fn when<R>(
        &self,
        within: Duration,
        mut then: impl FnMut(&mut Queue<Queued>) -> Option<R>,
    ) -> Option<R> {
        let mut changes = self.changed.subscribe();
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if let Some(answer) = then(&mut self.queue()) {
                return Some(answer);
            }
            match tokio::time::timeout_at(deadline, changes.changed()).await {
                Ok(Ok(())) => {}
                _ => return None,
            }
        }
    }

    /// The level starts on `witness` (or the tenure names none): nothing
    /// was asked of that store yet.
    fn set_witness(&self, witness: Option<Witness>) {
        use std::sync::atomic::Ordering::Relaxed;
        *self
            .witness
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = witness;
        self.asked.store(false, Relaxed);
        self.last_asked.store(0, Relaxed);
        self.late_told.store(false, Relaxed);
    }

    /// Why the tenure is strict now, or `None` at the level.
    fn strict(&self) -> Option<&'static str> {
        use std::sync::atomic::Ordering::Relaxed;
        let queue = self.queue();
        let off = queue.level_ended() || queue.stopped().is_some();
        drop(queue);
        if !off {
            return None;
        }
        Some(if self.witness().is_some() {
            if self.spent.load(Relaxed) {
                "spent"
            } else {
                "ended"
            }
        } else if self.tail.load(Relaxed) {
            "tail"
        } else if self.spent.load(Relaxed) {
            "spent"
        } else {
            "unnamed"
        })
    }
}

/// Every live backlog of this process, for the gauges.
static BACKLOGS: SyncMutex<Vec<std::sync::Weak<Shared>>> = SyncMutex::new(Vec::new());

/// Pushes `entry`, first pruning the entries whose value is gone when the
/// vector is full (amortized): a node whose metrics are never scraped
/// keeps only its live entries and a bounded slack (#473), where only the
/// gauges' own pass pruned before.
fn push_pruned<T>(all: &mut Vec<std::sync::Weak<T>>, entry: std::sync::Weak<T>) {
    if all.len() == all.capacity() {
        all.retain(|w| w.strong_count() > 0);
    }
    all.push(entry);
}

/// The largest backlog of one actor in bytes, and the oldest segment's age
/// in ms among them (ADR 0046's amendment: per node, the highest among its
/// actors).
pub(crate) fn backlog_gauges() -> (usize, u64) {
    let mut all = BACKLOGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    all.retain(|w| w.strong_count() > 0);
    all.iter()
        .filter_map(std::sync::Weak::upgrade)
        .fold((0, 0), |(bytes, age), shared| {
            let now = shared.now_ms();
            let b = shared.queue().bounds(now);
            (
                bytes.max(b.bytes),
                age.max(u64::try_from(b.oldest_age.as_millis()).unwrap_or(u64::MAX)),
            )
        })
}

/// Why a tenure of a `peer-held` class is strict, as the gauge's `reason`
/// labels it: `unnamed` (its record names no witness: the gate of
/// `wasmkeep-owner 3` closed, no peer could be the witness, or this node
/// withholds the word), `tail` (it carried a tail: rule 4), `refused` (its
/// record names a witness the level did not start on), `ended` (the
/// witness failed or went silent, or the uploads stopped, during the
/// tenure), `spent` (the level is off and the tenure has no value left to
/// write in its record: it named every store it may, and "no witness"). A
/// tenure that is tended moves between them, and to the level, as its
/// record is written again or its level comes back.
const STRICT_REASONS: [&str; 5] = ["unnamed", "tail", "refused", "ended", "spent"];

/// One resident tenure, for `wasmkeep_witness_tenures`: made when the hold
/// is restored, kept by the hold, gone with it. Nothing on a write's path
/// touches it; the gauge reads the backlog's state at scrape time.
#[derive(Debug)]
pub(crate) struct TenureMark {
    /// The app's labels and the class's.
    labels: String,
    /// Whether the hold runs a `peer-held` class's mode now (a deploy can
    /// switch a strict hold's mode).
    peer_held: std::sync::atomic::AtomicBool,
    /// The level's backlog, if the level started.
    backlog: Option<std::sync::Weak<Shared>>,
    /// Why it is strict from the start, if the level did not start.
    strict: &'static str,
}

impl TenureMark {
    /// The hold now runs a `peer-held` class's mode, or no longer does.
    pub(crate) fn set_peer_held(&self, peer_held: bool) {
        self.peer_held
            .store(peer_held, std::sync::atomic::Ordering::Relaxed);
    }

    /// `None` if not counted; else its level and, if strict, why.
    fn level(&self) -> Option<Option<&'static str>> {
        if !self.peer_held.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let Some(backlog) = &self.backlog else {
            return Some(Some(self.strict));
        };
        // A level whose backlog is gone with its hold: not resident.
        let shared = backlog.upgrade()?;
        Some(shared.strict())
    }
}

/// Every resident tenure of this process, and the classes counted so far
/// (each keeps its series at 0 once it has none).
static TENURES: SyncMutex<(
    Vec<std::sync::Weak<TenureMark>>,
    std::collections::BTreeSet<String>,
)> = SyncMutex::new((Vec::new(), std::collections::BTreeSet::new()));

/// `wasmkeep_witness_tenures`: per app and class counted so far, the
/// resident tenures at the level (`level="peer"`) and those strict, by
/// reason (`level="strict"`), as rendered labels and counts. Read at
/// scrape time: each backlog's lock is taken briefly, as the backlog's
/// gauges take it.
pub(crate) fn tenure_gauges() -> Vec<(String, u64)> {
    let mut counts: std::collections::BTreeMap<(String, Option<&'static str>), u64> =
        std::collections::BTreeMap::new();
    let marks: Vec<Arc<TenureMark>> = {
        let mut all = TENURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        all.0.retain(|w| w.strong_count() > 0);
        all.0.iter().filter_map(std::sync::Weak::upgrade).collect()
    };
    let mut seen = Vec::new();
    for mark in &marks {
        if let Some(level) = mark.level() {
            seen.push(mark.labels.clone());
            *counts.entry((mark.labels.clone(), level)).or_default() += 1;
        }
    }
    let classes = {
        let mut all = TENURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        all.1.extend(seen);
        all.1.clone()
    };
    let mut out = Vec::new();
    for class in classes {
        let n = |level| counts.get(&(class.clone(), level)).copied().unwrap_or(0);
        out.push((format!("{class},level=\"peer\""), n(None)));
        for reason in STRICT_REASONS {
            out.push((
                format!("{class},level=\"strict\",reason=\"{reason}\""),
                n(Some(reason)),
            ));
        }
    }
    out
}

/// A replica's level: the backlog and its uploader task, which ends with
/// it (no upload outlives the hold that started it).
#[derive(Debug)]
pub(super) struct Peer {
    /// How the owner reaches a witness.
    calls: Arc<dyn WitnessCalls>,
    address: ActorAddress,
    /// The actor as the witness names it: its history prefix.
    actor: String,
    /// The tenure's generation.
    generation: u64,
    shared: Arc<Shared>,
    uploader: tokio::task::JoinHandle<()>,
    /// The task that brings the level back, if the node tends.
    tender: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.uploader.abort();
        if let Some(tender) = &self.tender {
            tender.abort();
        }
        self.freeze();
        // The end of the hold: the last landing told once more. A `landed`
        // is best effort, and one that was lost left bytes on the witness
        // that nothing else of this tenure will drop.
        if !self.shared.asked.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let Some(txid) = self.shared.queue().bucket_head() else {
            return;
        };
        let Some(witness) = self.shared.witness() else {
            return;
        };
        if self.calls.takes_late_landings(witness) && tokio::runtime::Handle::try_current().is_ok()
        {
            tell_landed(
                &self.shared,
                &self.calls,
                witness,
                &self.actor,
                self.generation,
                txid,
            );
        }
    }
}

/// Tells the witness a landing it is owed once the level ended: only a
/// witness that takes one, and only until a landing at or past the last
/// segment it was asked to hold has been told (it holds nothing later, and
/// every later write of the tenure would otherwise cost it a call).
fn tell_late(
    shared: &Shared,
    calls: &Arc<dyn WitnessCalls>,
    actor: &str,
    generation: u64,
    txid: u64,
) {
    use std::sync::atomic::Ordering::Relaxed;
    let Some(witness) = shared.witness() else {
        return;
    };
    if shared.late_told.load(Relaxed) || !calls.takes_late_landings(witness) {
        return;
    }
    if txid >= shared.last_asked.load(Relaxed) {
        shared.late_told.store(true, Relaxed);
    }
    tell_landed(shared, calls, witness, actor, generation, txid);
}

/// The landings of a tenure not told yet: the last of each store, and whether a
/// [`Teller`] is at work.
#[derive(Debug, Default)]
pub(super) struct Telling(SyncMutex<(Vec<(Witness, u64)>, bool)>);

impl Telling {
    fn due(&self) -> std::sync::MutexGuard<'_, (Vec<(Witness, u64)>, bool)> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Adds a landing. Who is to tell it, unless somebody is at work already.
    pub(super) fn add(self: &Arc<Self>, witness: Witness, txid: u64) -> Option<Teller> {
        let mut due = self.due();
        match due.0.iter_mut().find(|(of, _)| *of == witness) {
            Some((_, last)) => *last = txid.max(*last),
            None => due.0.push((witness, txid)),
        }
        (!std::mem::replace(&mut due.1, true)).then(|| Teller(Some(Arc::clone(self))))
    }
}

/// Landing calls to one witness at once, of every actor of this process. The witness does
/// them one after the other anyway, and each takes a connection of its cluster port, which
/// has 1,024 for all nodes ([`crate::fds::CLUSTER_CONNECTIONS`]).
pub(super) const LANDINGS_AT_ONCE: usize = 32;

/// The turns of each witness, by its store: one for the apps of a node, as its port is.
static LANDINGS: SyncMutex<Vec<(StoreId, std::sync::Weak<tokio::sync::Semaphore>)>> =
    SyncMutex::new(Vec::new());

/// The turns of `store`, which live as long as somebody waits for one or has one.
pub(super) fn landing_turns(store: StoreId) -> Arc<tokio::sync::Semaphore> {
    let mut all = LANDINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let known = all.iter().find(|(of, _)| *of == store);
    if let Some(turns) = known.and_then(|(_, turns)| turns.upgrade()) {
        return turns;
    }
    all.retain(|(_, turns)| turns.strong_count() > 0);
    let turns = Arc::new(tokio::sync::Semaphore::new(LANDINGS_AT_ONCE));
    all.push((store, Arc::downgrade(&turns)));
    turns
}

/// Tells the landings of a tenure, one after the other: there is one at a time. If it is
/// cut before the last, or panics, the next landing makes another.
pub(super) struct Teller(Option<Arc<Telling>>);

impl Teller {
    /// Of which store the next landing is: only this one takes any away, so it stays so.
    /// `None` once there is none, and then this one is done.
    fn whose(&mut self) -> Option<Witness> {
        let mut due = self.0.as_ref()?.due();
        if let Some((witness, _)) = due.0.first() {
            return Some(*witness);
        }
        // Under the lock: whoever adds one from now on finds nobody at work.
        due.1 = false;
        drop(due);
        self.0 = None;
        None
    }

    /// Tells what there is, until there is nothing. Waits for a turn first and looks then
    /// what to tell: what lands meanwhile is in it.
    ///
    /// The wait has no limit of its own, and needs none: whoever has a turn makes one call,
    /// which ends within [`Patience::answer`], also if the witness is silent, gone or
    /// replaced, or this node has stopped; and turns are given in the order asked. A
    /// landing given up instead would be the last of an actor that writes no more, and its
    /// witness would keep the bytes for hours (the sweep: an hour, then 16 tenures every
    /// ten minutes).
    pub(super) async fn tell(
        mut self,
        calls: Arc<dyn WitnessCalls>,
        actor: String,
        generation: u64,
    ) {
        while let Some(of) = self.whose() {
            let _turn = landing_turns(of.store).acquire_owned().await;
            let Some((witness, txid)) = self.next() else {
                return;
            };
            let told = calls.landed(
                witness,
                actor.clone(),
                generation,
                wire::Position { generation, txid },
            );
            if let Ok(Err(e)) | Err(e) = tokio::time::timeout(calls.patience().answer, told)
                .await
                .map_err(|_| "no answer".to_owned())
            {
                tracing::debug!(error = %crate::logging::text(&e), "telling the witness a segment landed failed");
            }
        }
    }

    /// The next landing to tell; `None` once there is none, and then this one is done.
    pub(super) fn next(&mut self) -> Option<(Witness, u64)> {
        self.whose()?;
        Some(self.0.as_ref()?.due().0.remove(0))
    }
}

impl Drop for Teller {
    fn drop(&mut self) {
        if let Some(telling) = &self.0 {
            telling.due().1 = false;
        }
    }
}

/// Tells the witness, in the background, that the bucket holds the tenure
/// up to `txid`. Best effort: a witness that misses it keeps the bytes
/// until the next one, the end of the hold, or a takeover that seals them.
///
/// One call at a time: what lands during it is told after it, and then the last alone,
/// since it says all that the ones before do. After a bucket that was away every segment
/// of every actor lands at once, and a call for each took every connection that the
/// witness's port has (#1130). For the same reason only [`LANDINGS_AT_ONCE`] actors of
/// this process tell one witness at a time. Nothing waits for any of this: no write, and
/// no end of a hold.
fn tell_landed(
    shared: &Shared,
    calls: &Arc<dyn WitnessCalls>,
    witness: Witness,
    actor: &str,
    generation: u64,
    txid: u64,
) {
    if let Some(teller) = shared.telling.add(witness, txid) {
        tokio::spawn(teller.tell(Arc::clone(calls), actor.to_owned(), generation));
    }
}

fn wire_position(id: SegmentId) -> wire::Position {
    wire::Position {
        generation: id.generation,
        txid: id.txid,
    }
}

impl Peer {
    /// The backlog of a tenure that acknowledges on `witness`, or, with
    /// none, of a strict tenure this node tends: its level is off until
    /// its record names a witness.
    fn start(
        calls: Arc<dyn WitnessCalls>,
        witness: Option<Witness>,
        actor: String,
        target: UploadTarget,
        generation: u64,
        address: &ActorAddress,
    ) -> Self {
        let (changed, _) = watch::channel(0);
        let mut queue = Queue::new().with_patience(calls.patience());
        if witness.is_none() {
            queue.end_level();
        }
        let tail = target.lease.peers().is_some_and(|p| p.tail.is_some());
        let shared = Arc::new(Shared {
            queue: SyncMutex::new(queue),
            changed,
            base: tokio::time::Instant::now(),
            asked: std::sync::atomic::AtomicBool::new(false),
            last_asked: std::sync::atomic::AtomicU64::new(0),
            late_told: std::sync::atomic::AtomicBool::new(false),
            telling: Arc::default(),
            witness: SyncMutex::new(witness),
            spent: std::sync::atomic::AtomicBool::new(false),
            tail: std::sync::atomic::AtomicBool::new(tail),
            ended: tokio::sync::Notify::new(),
        });
        push_pruned(
            &mut BACKLOGS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            Arc::downgrade(&shared),
        );
        let tender = calls.tends().then(|| {
            tokio::spawn(tend(Tended {
                shared: Arc::clone(&shared),
                calls: Arc::clone(&calls),
                lease: target.lease.clone(),
                address: address.clone(),
                actor: actor.clone(),
                generation,
            }))
        });
        let uploader = tokio::spawn(upload(
            Arc::clone(&shared),
            target,
            Arc::clone(&calls),
            actor.clone(),
            generation,
        ));
        Self {
            calls,
            address: address.clone(),
            actor,
            generation,
            shared,
            uploader,
            tender,
        }
    }

    /// The hold ended (its lease goes first): what it acknowledged on its
    /// witness and the bucket was not known to have is kept, and the rest of
    /// the backlog goes, with its share of the upload budget.
    ///
    /// Kept whenever the release names the witness as a tail (rule 5), so too if
    /// that is nothing: then only this says that the bucket has every write that
    /// was acknowledged.
    fn freeze(&self) {
        let (leaves_tail, (landed, queued), more) = {
            let mut queue = self.shared.queue();
            let tail = queue.leaves_tail();
            let frozen = queue.freeze("the hold ended");
            (tail, frozen, queue.leaves_more())
        };
        self.shared.bump();
        let Some(witness) = self.shared.witness().filter(|_| leaves_tail) else {
            return;
        };
        self.calls.keep(Frozen {
            address: self.address.clone(),
            actor: self.actor.clone(),
            witness,
            generation: self.generation,
            landed,
            segments: queued.into_iter().map(|q| (q.segment, q.object)).collect(),
            more,
        });
    }

    /// Why the uploads stopped, if they did.
    fn stopped(&self) -> Option<String> {
        self.shared.queue().stopped().map(str::to_owned)
    }

    fn is_empty(&self) -> bool {
        self.shared.queue().is_empty()
    }

    /// Marks the hold drained if nothing is queued.
    pub(super) fn drained_if_empty(&self, lease: &LeaseView) {
        lease.drained_if_empty(&mut self.shared.queue());
    }

    /// Queues `segment`, asks the witness to hold it, and waits for its
    /// acknowledgement: at the witness's answer, or at its landing. Which
    /// of the two.
    async fn hold(
        &self,
        lease: &LeaseView,
        segment: Segment,
        object: HistoryObject,
        position: Position,
        permit: BudgetPermit,
    ) -> Result<AckedBy, ReplicaError> {
        let txid = segment.id.txid;
        let (at, parent) = positions(&segment);
        let append = object.append(self.actor.clone(), at, parent);
        // Subscribed before anything can change: no landing is missed.
        let mut changes = self.shared.changed.subscribe();
        // A segment the witness could never hold within the level is not
        // sent: it waits for the bucket, as after "no room".
        let fits = object.len() <= wire::ACTOR_BYTES;
        let (ended, owed, late, naming, witness) = {
            let mut queue = self.shared.queue();
            if let Some(reason) = queue.stopped() {
                return Err(ReplicaError::Bucket(reason.to_owned()));
            }
            let len = object.len();
            let now = self.shared.now_ms();
            queue.push(
                txid,
                position,
                len,
                now,
                Queued {
                    object,
                    segment,
                    _permit: permit,
                },
            );
            // The store the level is on, and the number it was asked
            // under, read with the level: an answer that comes back after
            // the level ended and came back is not one of the new level.
            let witness = self.shared.witness();
            let ended = queue.level_ended() || witness.is_none();
            let owed = if ended || !fits {
                None
            } else {
                queue.take_owed()
            };
            // Said with the segment queued: a hold that ends from here on
            // knows that its witness may hold it.
            if !ended && fits {
                queue.asking(txid);
            }
            (
                ended,
                owed,
                queue.take_owed_after_end(),
                queue.naming(),
                witness,
            )
        };
        self.shared.bump();
        // Owed when the level ended (the answer that ended it came after
        // that landing): no append will carry it.
        if let Some(at) = late {
            tell_late(&self.shared, &self.calls, &self.actor, self.generation, at);
        }
        let (reply, elapsed) = if ended {
            (WitnessReply::Pending, Duration::ZERO)
        } else if let (false, Some(witness)) = (!fits, witness) {
            self.shared
                .asked
                .store(true, std::sync::atomic::Ordering::Relaxed);
            self.shared
                .last_asked
                .store(txid, std::sync::atomic::Ordering::Relaxed);
            let asked = tokio::time::Instant::now();
            let answer = tokio::time::timeout(self.calls.patience().answer, async {
                // A segment that reached the bucket without the witness
                // first: its head must be this append's parent.
                if let Some(at) = owed {
                    self.calls
                        .landed(
                            witness,
                            self.actor.clone(),
                            segment.id.generation,
                            wire::Position {
                                generation: segment.id.generation,
                                txid: at,
                            },
                        )
                        .await
                        .map_err(|e| format!("telling it a segment landed: {e}"))?;
                }
                self.calls.append(witness, append).await
            })
            .await;
            let reply = match answer {
                Ok(Ok(Answer::Held)) => WitnessReply::Held,
                Ok(Ok(Answer::NoRoom)) => WitnessReply::NoRoom,
                Ok(Err(e)) => {
                    tracing::warn!(actor = %crate::logging::text(&self.actor), witness = %witness.node.as_str(), error = %crate::logging::text(&e), "the witness answered with an error; writes wait for the bucket until the level comes back");
                    WitnessReply::Failed
                }
                Err(_) => {
                    tracing::warn!(actor = %crate::logging::text(&self.actor), witness = %witness.node.as_str(), "the witness did not answer within a second; writes wait for the bucket until the level comes back");
                    WitnessReply::Pending
                }
            };
            (reply, asked.elapsed())
        } else {
            (WitnessReply::NoRoom, Duration::ZERO)
        };
        let (mut decision, late) = {
            let mut queue = self.shared.queue();
            let now = self.shared.now_ms();
            let decision = lease.answered_under(&mut queue, naming, txid, reply, elapsed, now);
            if !ended && queue.level_ended() {
                self.shared.ended.notify_one();
            }
            (decision, queue.take_owed_after_end())
        };
        // This answer ended the level after its segment landed (or with an
        // earlier landing owed): told now, since no append will carry it.
        if let Some(at) = late {
            tell_late(&self.shared, &self.calls, &self.actor, self.generation, at);
        }
        // Held by the witness, yet past the backlog's bounds: it waits for
        // the bucket (the amendment's counted wait).
        if reply == WitnessReply::Held && decision == Decision::Wait {
            crate::metrics::inc(&crate::metrics::METRICS.witness_backlog_waits);
        }
        loop {
            match decision {
                Decision::PeerHeld => return Ok(AckedBy::Witness),
                Decision::Bucket => return Ok(AckedBy::Bucket),
                Decision::Invalid => return Err(ReplicaError::Late),
                Decision::Wait => {}
            }
            if let Some(reason) = self.stopped() {
                return Err(ReplicaError::Bucket(reason));
            }
            if changes.changed().await.is_err() {
                return Err(ReplicaError::Local("the backlog's uploader ended".into()));
            }
            decision = {
                let mut queue = self.shared.queue();
                let now = self.shared.now_ms();
                lease.recheck(&mut queue, txid, now)
            };
        }
    }

    /// Resolves once the bucket has this tenure's segment `txid`, `true`: by
    /// what landed, never by the acknowledged head, which moves at the witness's
    /// answer. `false` once the uploads stopped, or the hold ended first. Holds
    /// nothing of the hold.
    fn lands(&self, txid: u64) -> BoxFuture<'static, bool> {
        let shared = Arc::downgrade(&self.shared);
        let mut changes = self.shared.changed.subscribe();
        Box::pin(async move {
            loop {
                {
                    let Some(shared) = shared.upgrade() else {
                        return false;
                    };
                    let queue = shared.queue();
                    if queue.stopped().is_some() {
                        return false;
                    }
                    if queue.bucket_head().is_some_and(|landed| landed >= txid) {
                        return true;
                    }
                }
                if changes.changed().await.is_err() {
                    return false;
                }
            }
        })
    }

    /// Waits, by `deadline`, for the bucket to hold every segment queued:
    /// `Ok(true)` then, `Ok(false)` past the deadline, an error if the
    /// uploads stopped.
    async fn drain(&self, deadline: Option<tokio::time::Instant>) -> Result<bool, ReplicaError> {
        let mut changes = self.shared.changed.subscribe();
        loop {
            {
                let queue = self.shared.queue();
                if let Some(reason) = queue.stopped() {
                    return Err(ReplicaError::Bucket(reason.to_owned()));
                }
                if queue.is_empty() {
                    return Ok(true);
                }
            }
            let changed = match deadline {
                Some(at) => match tokio::time::timeout_at(at, changes.changed()).await {
                    Ok(changed) => changed,
                    Err(_) => return Ok(false),
                },
                None => changes.changed().await,
            };
            if changed.is_err() {
                return Err(ReplicaError::Local("the backlog's uploader ended".into()));
            }
        }
    }
}

/// The uploader: the oldest segment of the backlog, one at a time, under
/// the same bounds as a strict upload; on its landing the backlog drops it
/// (acknowledging it if nothing did yet) and the witness is told. The
/// first failure stops it for good.
///
/// So a tenure's segments land in order, which the witness store's sweep
/// rests on (ADR 0046, amendment of 2026-12-12; #621): it drops what a
/// tenure holds up to its last segment held once the bucket returns that
/// one. An uploader that could land segment k before an earlier held
/// segment j (in parallel, or skipping a failure) would let the sweep drop
/// j's only copy.
async fn upload(
    shared: Arc<Shared>,
    target: UploadTarget,
    calls: Arc<dyn WitnessCalls>,
    actor: String,
    generation: u64,
) {
    let mut changes = shared.changed.subscribe();
    loop {
        let next = {
            let queue = shared.queue();
            if queue.stopped().is_some() {
                return;
            }
            queue.front().map(|(txid, q)| (txid, q.object.clone()))
        };
        let Some((txid, object)) = next else {
            if changes.changed().await.is_err() {
                return;
            }
            continue;
        };
        // A check, not an advance: the backlog decides what the landing
        // acknowledges, under its own lock.
        let sent = target.put_bounded(object, "segment", None).await;
        let outcome = match sent {
            Err(e) => Err(e.to_string()),
            Ok(()) => {
                let mut queue = shared.queue();
                // Told of a segment the witness held, in the background
                // (after the level ended too: it holds the bytes until
                // told); one it did not hold is owed before the next
                // append, or told now if the level ended (its answer may
                // have been late: the witness may hold it all the same).
                match target.lease.landed(&mut queue, txid) {
                    Some(Ok(landed)) => Ok((landed.held, queue.take_owed_after_end())),
                    Some(Err(_)) => Err(ReplicaError::Late.to_string()),
                    None => Err(format!("segment {txid} landed out of order")),
                }
            }
        };
        let tell = match outcome {
            Ok(tell) => tell,
            Err(reason) => {
                tracing::warn!(prefix = %crate::logging::text(&target.prefix), txid, %reason, "an upload of the backlog failed: replication stops, the witness keeps the backlog");
                shared.queue().stop(reason);
                shared.bump();
                return;
            }
        };
        shared.bump();
        match (tell, shared.witness()) {
            ((true, _), Some(witness)) => {
                tell_landed(&shared, &calls, witness, &actor, generation, txid)
            }
            ((false, Some(at)), _) => tell_late(&shared, &calls, &actor, generation, at),
            _ => {}
        }
    }
}

/// What the task that tends a tenure works on.
struct Tended {
    shared: Arc<Shared>,
    calls: Arc<dyn WitnessCalls>,
    lease: LeaseView,
    address: ActorAddress,
    actor: String,
    generation: u64,
}

impl Tended {
    /// The hold's record names a store the level is not on (a rewrite
    /// that landed), or names none: the level follows the record. On a
    /// store the record names, the level starts only with every segment
    /// queued in the bucket; the store it leaves is told the tenure's
    /// last landing once more.
    async fn follow(&self, named: Option<Witness>) -> bool {
        use wasmkeep_cluster::backlog::NotNow;
        let on = self.shared.witness();
        if on == named {
            return true;
        }
        let asked = self.shared.asked.load(std::sync::atomic::Ordering::Relaxed);
        let followed = self
            .shared
            .when(TEND_EVERY, |queue| {
                let last = queue.bucket_head();
                match named {
                    Some(_) => match self.lease.renamed(queue) {
                        Ok(_) => {}
                        Err(NotNow::Backlog) => return None,
                        Err(_) => return Some(None),
                    },
                    None => queue.end_level(),
                }
                self.shared.set_witness(named);
                Some(Some(last))
            })
            .await
            .flatten();
        let Some(last) = followed else {
            return false;
        };
        if let (Some(old), Some(txid)) = (on, last)
            && asked
            && self.calls.takes_late_landings(old)
        {
            tell_landed(
                &self.shared,
                &self.calls,
                old,
                &self.actor,
                self.generation,
                txid,
            );
        }
        self.shared.bump();
        if let Some(witness) = named {
            tracing::info!(actor = %crate::logging::text(&self.actor), witness = %witness.node.as_str(), generation = self.generation, "the actor's record names another witness: writes are acknowledged on it from now");
        }
        true
    }

    /// Where the bucket is, for an open: the tenure's last landing, or
    /// the head the hold was restored at.
    fn bucket_head(&self, told: Option<u64>) -> Option<wire::Position> {
        use wasmkeep_cluster::recorded_head::Position as Head;
        let at = match told {
            Some(txid) => wire::Position {
                generation: self.generation,
                txid,
            },
            None => match self.lease.acknowledged_head()? {
                Head::Known {
                    generation, txid, ..
                } => wire::Position { generation, txid },
                _ => wire::Position::default(),
            },
        };
        Some(at)
    }

    /// One try at bringing the level back on `witness`, which the record
    /// names: the store is told where the bucket is, and if nothing moved
    /// meanwhile the level is on again. `Err` says how the store failed.
    async fn resume(&self, witness: Witness) -> Result<bool, Unopened> {
        use wasmkeep_cluster::backlog::NotNow;
        let mut resumed = false;
        // A write that lands between the store being told and the level
        // coming back moves the bucket's head: the store is told again.
        for _ in 0..4 {
            let Some(told) = self
                .shared
                .when(TEND_EVERY, |queue| {
                    queue.settled().then(|| queue.bucket_head())
                })
                .await
            else {
                return Ok(false);
            };
            let Some(at) = self.bucket_head(told) else {
                return Ok(false);
            };
            // A tenure that has landed nothing of its own generation yet
            // asks only a store that answers such a position: one of
            // 0.13.0 would refuse it, and be taken for silent. Not asked,
            // nothing counted: it stays strict until a write of its own
            // generation lands, or the store's node announces the word.
            if !wasmkeep_cluster::takeover::opens(
                self.generation,
                at,
                self.calls.opens_earlier(witness),
            ) {
                return Ok(false);
            }
            let opened = self
                .calls
                .open(witness, self.actor.clone(), self.generation, at);
            match tokio::time::timeout(self.calls.patience().answer, opened).await {
                Ok(Ok(())) => {}
                Ok(Err(why)) => return Err(why),
                Err(_) => return Err(Unopened::Silent),
            }
            let back = {
                let mut queue = self.shared.queue();
                let back = self.lease.resume(&mut queue, told);
                if back.is_ok() {
                    self.shared.set_witness(Some(witness));
                }
                back
            };
            match back {
                Ok(_) => {
                    resumed = true;
                    break;
                }
                Err(NotNow::Moved | NotNow::Backlog) => {}
                Err(_) => return Ok(false),
            }
        }
        if resumed {
            self.shared.bump();
            crate::metrics::inc(&crate::metrics::METRICS.witness_resumes);
            tracing::info!(actor = %crate::logging::text(&self.actor), witness = %witness.node.as_str(), generation = self.generation, "the witness answers again: writes are acknowledged on it again, with no release");
        }
        Ok(resumed)
    }

    fn request(&self, why: Why) -> Rewrite {
        let shared = Arc::clone(&self.shared);
        Rewrite {
            address: self.address.clone(),
            lease: self.lease.clone(),
            why,
            settled: Arc::new(move |first| {
                use wasmkeep_cluster::backlog::NotNow;
                let shared = Arc::clone(&shared);
                Box::pin(async move {
                    shared
                        .when(2 * TEND_EVERY, |queue| match queue.rewritable() {
                            Ok(()) => Some(first()),
                            Err(NotNow::Backlog) => None,
                            Err(_) => Some(Err(NoRewrite::Backlog)),
                        })
                        .await
                        .unwrap_or(Err(NoRewrite::Backlog))
                })
            }),
        }
    }
}

/// Tends one tenure for as long as its hold lives (see the module
/// documentation): the level follows the record, a level that ended comes
/// back on the store the record names, and the record is written again
/// when that store is gone, leaving or silent for too long, or names none
/// that it could.
async fn tend(t: Tended) {
    use tokio::time::Instant;
    let started = Instant::now();
    // A record that names no store and carries no tail at the start (a
    // `peer-held` acquisition on a node that tends names none, #581): its
    // first rewrite names the witness the acquisition would have, once the
    // restore is verified, with no wait; and the next one may follow it as
    // one may follow an acquisition, not five minutes later.
    let mut unnamed_start = t
        .lease
        .peers()
        .is_some_and(|p| p.witness.is_none() && p.tail.is_none());
    // The pace of rewrites, and of resumes.
    let mut rewrite_after = if unnamed_start {
        started
    } else {
        started + REWRITE_FIRST
    };
    let mut resend_wait = TEND_EVERY;
    let mut resend_at = started;
    let mut ended_at: Option<Instant> = None;
    let mut tries = 0u32;
    let mut flap = TEND_EVERY;
    let mut resumed_at: Option<Instant> = None;
    let mut settled = true;
    let mut silent_since: Option<Instant> = None;
    let mut why_sent = Why::Leaving;
    let mut level_on = false;
    loop {
        if level_on {
            // Nothing to do until an answer ends the level, or its
            // witness's standing changes.
            tokio::select! {
                () = t.shared.ended.notified() => {}
                () = tokio::time::sleep(LEVEL_ON_EVERY) => {}
            }
        } else {
            tokio::time::sleep(TEND_EVERY).await;
        }
        level_on = false;
        let Some(peers) = t.lease.peers() else {
            return;
        };
        if t.shared.queue().stopped().is_some() {
            return;
        }
        t.shared
            .tail
            .store(peers.tail.is_some(), std::sync::atomic::Ordering::Relaxed);
        let now = Instant::now();
        // A rewrite without an answer: the same write again, until it is
        // known to have landed or the record is another holder's. Nothing
        // else meanwhile.
        if peers.rewrite.is_some() {
            if now < resend_at {
                continue;
            }
            match t.calls.rewrite(t.request(why_sent)).await {
                Outcome::Superseded => return superseded(&t),
                Outcome::Written => resend_wait = TEND_EVERY,
                _ => {
                    resend_wait = (resend_wait * 2).min(RESUME_PACE);
                    resend_at = now + resend_wait;
                }
            }
            continue;
        }
        if !t.follow(peers.witness).await {
            continue;
        }
        let level_off = t.shared.queue().level_ended();
        let mut trigger = None;
        match peers.witness {
            Some(witness) if !level_off => {
                ended_at = None;
                tries = 0;
                silent_since = None;
                if resumed_at.is_some_and(|at| now - at >= LEVEL_SETTLED) && !settled {
                    settled = true;
                    flap = TEND_EVERY;
                }
                // A witness that is leaving, or whose node answers as
                // another store: no more is asked of it. One whose node is
                // away keeps the level: out of the view, it fails an
                // append by itself; still in it while its process stops,
                // it answers "no room" until its ports close (the stop's
                // grace bounds that), and the wait below starts once the
                // level has ended.
                match t.calls.standing(witness) {
                    Standing::Leaving | Standing::OtherStore => {
                        t.shared.queue().end_level();
                        t.shared.bump();
                    }
                    Standing::Here | Standing::Away => level_on = true,
                }
            }
            Some(witness) => {
                let since = *ended_at.get_or_insert_with(|| {
                    // Ended soon after it came back: a witness that flaps
                    // is asked less often.
                    if resumed_at.is_some_and(|at| now - at < LEVEL_SETTLED) {
                        flap = (flap * 2).min(REWRITE_EVERY);
                    }
                    now
                });
                match t.calls.standing(witness) {
                    Standing::OtherStore => trigger = Some(Why::Gone),
                    Standing::Leaving => trigger = Some(Why::Leaving),
                    // Not in the view, or saying `draining` unasked (its
                    // process stops): a node that restarts is back within
                    // seconds, and the level resumes on it. Only one that
                    // stays away, counted from when the level ended, is
                    // left for another.
                    Standing::Away => {
                        let away = *silent_since.get_or_insert(since);
                        if now - away >= SILENT_FOR {
                            trigger = Some(Why::Leaving);
                        }
                    }
                    Standing::Here => {
                        let wait = if tries < 5 {
                            Duration::from_secs(1 << tries)
                        } else {
                            RESUME_PACE
                        }
                        .max(flap);
                        let due = since + wait;
                        if now >= due && t.calls.may_resume().await {
                            match t.resume(witness).await {
                                Ok(true) => {
                                    resumed_at = Some(Instant::now());
                                    settled = false;
                                    continue;
                                }
                                // Not asked, or something moved: at the next
                                // look.
                                Ok(false) => {}
                                Err(Unopened::OtherStore) => trigger = Some(Why::Gone),
                                Err(Unopened::Silent) => {
                                    tries += 1;
                                    ended_at = Some(Instant::now());
                                    let silent = *silent_since.get_or_insert(since);
                                    if now - silent >= SILENT_FOR {
                                        trigger = Some(Why::Silent);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            None if peers.tail.is_some() => {
                if peers.tail_resolved {
                    trigger = Some(Why::Tail);
                }
            }
            None => trigger = Some(Why::Unnamed),
        }
        let Some(why) = trigger else {
            continue;
        };
        if now < rewrite_after {
            continue;
        }
        why_sent = why;
        let pace = if unnamed_start && why == Why::Unnamed {
            REWRITE_FIRST
        } else {
            REWRITE_EVERY
        };
        let outcome = t.calls.rewrite(t.request(why)).await;
        if matches!(outcome, Outcome::Written | Outcome::Unresolved) {
            unnamed_start = false;
        }
        match outcome {
            Outcome::Written => {
                rewrite_after = Instant::now() + pace;
                ended_at = None;
                tries = 0;
                silent_since = None;
                t.shared
                    .spent
                    .store(false, std::sync::atomic::Ordering::Relaxed);
            }
            Outcome::Unresolved => {
                rewrite_after = Instant::now() + pace;
                resend_wait = TEND_EVERY;
                resend_at = Instant::now() + resend_wait;
            }
            Outcome::Superseded => return superseded(&t),
            // Counted as spent, and asked again at the pace of rewrites:
            // a node that joins later is a store it has not named.
            Outcome::Spent => {
                rewrite_after = Instant::now() + REWRITE_EVERY;
                if !t
                    .shared
                    .spent
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::info!(actor = %crate::logging::text(&t.actor), generation = t.generation, "this tenure has no value left to write in its ownership record (each store is named once, and \"no witness\" once): it stays as it is, and resumes if the store it names answers again");
                }
            }
            // Not now (the gate, no store to name, one that did not
            // answer, a backlog): asked again, not at every look.
            Outcome::Not => rewrite_after = Instant::now() + REWRITE_FIRST,
        }
    }
}

/// The record is another holder's: nothing more is uploaded for this
/// tenure, and its actor is given up at its next boundary.
fn superseded(t: &Tended) {
    tracing::warn!(actor = %crate::logging::text(&t.actor), generation = t.generation, "the actor's ownership record names another holder: this hold is over");
    t.shared
        .queue()
        .stop("the ownership record names another holder");
    t.shared.bump();
}

impl Replica {
    /// Starts the level for this hold (ADR 0046) with `level`'s witness:
    /// right after the restore, before anything is shipped. Refused (and
    /// the tenure stays strict) unless the hold names that witness and
    /// carries no tail (rule 4), or if it was started already.
    pub(crate) fn start_peer_held(&mut self, level: PeerLevel) -> bool {
        let named = self
            .lease
            .peers()
            .is_some_and(|p| p.tail.is_none() && p.witness == Some(level.witness));
        if !named || self.peer.is_some() || self.in_flight.is_some() {
            return false;
        }
        // Its name on the witness, relative to the app (the witness puts
        // the signed app in front); none valid: a strict tenure.
        let Some(actor) = crate::cluster::witness_actor(&self.address) else {
            return false;
        };
        let peer = Peer::start(
            level.calls,
            Some(level.witness),
            actor,
            self.target(),
            self.generation,
            &self.address,
        );
        // Nothing queued yet: a release now names no witness.
        peer.drained_if_empty(&self.lease);
        self.peer = Some(peer);
        true
    }

    /// Starts the backlog of a tenure whose record names no witness, on a
    /// node that tends its tenures (ADR 0046, the holder's second write):
    /// its writes wait for the bucket, as a strict tenure's, until its
    /// record is written again naming a witness, and the level starts
    /// then. Refused (and the tenure is strict for good, as before) below
    /// the floor that allows it, for a hold that names a witness, or if
    /// a backlog was started already.
    pub(crate) fn start_tended(&mut self, calls: Arc<dyn WitnessCalls>) -> bool {
        let unnamed = self.lease.peers().is_some_and(|p| p.witness.is_none());
        if !unnamed || self.peer.is_some() || self.in_flight.is_some() || !calls.tends() {
            return false;
        }
        let Some(actor) = crate::cluster::witness_actor(&self.address) else {
            return false;
        };
        self.peer = Some(Peer::start(
            calls,
            None,
            actor,
            self.target(),
            self.generation,
            &self.address,
        ));
        true
    }

    /// The mark of this tenure for `wasmkeep_witness_tenures`, under the
    /// app's labels `app` and its class, counted while `peer_held` (the
    /// hold runs a `peer-held` class's mode): at the level if it started,
    /// else strict for the reason its record gives. Made once the level
    /// is settled, right after the restore; the hold keeps it.
    pub(crate) fn tenure_mark(&self, app: &str, peer_held: bool) -> Arc<TenureMark> {
        let strict = match self.lease.peers() {
            _ if self.peer.is_some() => "",
            Some(p) if p.tail.is_some() => "tail",
            Some(p) if p.witness.is_some() => "refused",
            _ => "unnamed",
        };
        let mark = Arc::new(TenureMark {
            labels: crate::metrics::labels_in(app, &[("class", self.address.class())]),
            peer_held: std::sync::atomic::AtomicBool::new(peer_held),
            backlog: self.peer.as_ref().map(|p| Arc::downgrade(&p.shared)),
            strict,
        });
        let mut all = TENURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Pruned here too, amortized, so that a node never scraped keeps
        // only its live tenures and a bounded slack.
        push_pruned(&mut all.0, Arc::downgrade(&mark));
        drop(all);
        mark
    }

    /// Uploads to `store` from now on (tests: a bucket held still).
    #[cfg(test)]
    pub(crate) fn use_store(&mut self, store: Arc<dyn ObjectStore>) {
        self.store = store;
    }

    /// After a write the bucket acknowledged alone, at `at` (a reset, a
    /// first snapshot): with the level, the witness is owed that landing
    /// before the next append, and the hold is drained if its backlog is
    /// empty; without it (a tenure whose record names a witness it never
    /// started on), it is drained, since nothing of it is on the witness
    /// (rule 5).
    pub(crate) fn bucket_acknowledged(&self, at: Option<SegmentId>) {
        match &self.peer {
            Some(peer) => {
                if let Some(at) = at.filter(|a| a.generation == self.generation) {
                    peer.shared.queue().bypassed(at.txid);
                }
                peer.drained_if_empty(&self.lease);
            }
            None => self.lease.drained_strict(),
        }
    }

    /// Whether this hold queues its segments for the bucket ([`Peer`]): its
    /// periodic snapshots then upload off the mailbox, each once the segment at
    /// its position landed.
    pub(crate) fn has_backlog(&self) -> bool {
        self.peer.is_some()
    }

    /// A wait for the segment at `at` to be in the bucket ([`Peer::lands`]);
    /// `None` without a backlog, or for a head of an earlier hold: it is there.
    pub(super) fn lands(&self, at: SegmentId) -> Option<BoxFuture<'static, bool>> {
        let peer = self.peer.as_ref()?;
        (at.generation == self.generation).then(|| peer.lands(at.txid))
    }

    /// Whether the bucket holds every write this hold acknowledged.
    pub(crate) fn backlog_empty(&self) -> bool {
        self.peer.as_ref().is_none_or(Peer::is_empty)
    }

    /// Takes a stop of the backlog's uploads into `failed`: the actor is
    /// then given up at its next boundary.
    pub(crate) fn settle_peer(&mut self) {
        if let Some(reason) = self.peer.as_ref().and_then(Peer::stopped) {
            self.fail(reason);
        }
    }

    /// Waits, by `deadline`, for an empty backlog: `Ok(true)` with every
    /// acknowledged write in the bucket (at once without a witness),
    /// `Ok(false)` past the deadline, an error (replication stopped) if an
    /// upload failed.
    pub(crate) async fn drain_backlog(
        &mut self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<bool, ReplicaError> {
        let Some(peer) = &self.peer else {
            return Ok(true);
        };
        let drained = peer.drain(deadline).await;
        if let Err(e) = &drained {
            self.fail(e.to_string());
        }
        drained
    }

    /// [`Self::ship`] at this level: the segment queued for the bucket and
    /// appended to the witness, acknowledged as the module says.
    pub(super) async fn ship_peer(&mut self, changes: &Changes) -> Result<(), ReplicaError> {
        let (segment, object) = self.segment_for(changes).await?;
        let len = u64::try_from(object.len()).unwrap_or(u64::MAX);
        let permit = crate::actor::reserve_upload(&self.app, len).await?;
        let position = position_of(segment.id, changes.post_apply);
        // As an inline upload: failed until acknowledged, so a write cut
        // half-way stops replication.
        self.fail(INTERRUPTED);
        self.in_flight = Some(segment.id);
        let Some(peer) = &self.peer else {
            return Err(ReplicaError::Local("no witness".into()));
        };
        let held = peer
            .hold(&self.lease, segment, object, position, permit)
            .await;
        self.in_flight = None;
        let by = match held {
            Ok(by) => by,
            Err(e) => {
                self.fail(e.to_string());
                return Err(e);
            }
        };
        self.shipped(segment.id, changes.post_apply, by).await
    }
}

#[cfg(test)]
mod prune_tests {
    use std::sync::Arc;

    use super::push_pruned;

    /// #473 (1): every start pushes one entry; with the values gone, the
    /// registry stays bounded by the live ones and a slack, scraped or
    /// not.
    #[test]
    fn a_registry_never_scraped_stays_bounded() {
        let mut all = Vec::new();
        let live: Vec<Arc<u32>> = (0..3).map(Arc::new).collect();
        for value in &live {
            push_pruned(&mut all, Arc::downgrade(value));
        }
        for n in 0..100_000 {
            let gone = Arc::new(n);
            push_pruned(&mut all, Arc::downgrade(&gone));
        }
        assert!(all.len() <= 64, "{} entries kept", all.len());
        assert!(all.capacity() <= 128, "capacity {}", all.capacity());
        assert_eq!(all.iter().filter(|w| w.strong_count() > 0).count(), 3);
    }
}
