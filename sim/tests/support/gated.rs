//! Two actors of a `gated` class (ADR 0067), on three nodes with real node leases, a bucket
//! behind a simulated network, and callers that keep all that they were told.
//!
//! What is the server's own code here: the node lease, its lapses, fences and pending releases
//! ([`LeaseNode`]), the ownership record behind it, whether a hold may act, the
//! acknowledgement under the hold's cell ([`hold_cell`]), the choice of what a restore reads
//! ([`plan_restore`]), whether an earlier hold can still change the end of the history
//! ([`settled`]), the keys, and the alarm index's entries. What the server does not have yet
//! is written here: the [`Gate`], the upload task that also captures, and the order in which an
//! actor ends. They are the parts to take over from here, and then this model has to call them.
//!
//! An actor's database is the list of the rows ever written to it, a delete's reset among them.
//! So an answer is the list as the event saw it, and "is it in the history" and "which came
//! first" are questions about prefixes.
//!
//! Not in it: snapshots and their collection, WAL frames and checksums, a checkpoint, sockets,
//! files and connectors (they flush in place, as a call does), a witness.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use madsim::net::NetSim;
use madsim::runtime::Handle;
use madsim::task::{NodeId, spawn_local};
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::alarm_index::{self, Entry};
use wasmkeep_cluster::blob_sweep::{QUIET_MS, settled};
use wasmkeep_cluster::hold_cell::{self, HoldHead};
use wasmkeep_cluster::lease::{Bucket, LeaseConfig, Version};
use wasmkeep_cluster::node_lease::Hold as RecordHold;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{
    EMPTY, Listing, Segment, SegmentId, plan_restore, segment_key,
};
use wasmkeep_sim::driver::Env;
use wasmkeep_sim::node::{Breaks, Held, LeaseNode, NodeBuckets, NodeSetup};
use wasmkeep_sim::rng::Rng;

use crate::bucket::{self, CutWrites, EpBucket, Faults, Store, bucket_node_with};
use crate::runtime::Runtime;

const NODES: usize = 3;
const ACTORS: usize = 2;
const CALLERS: usize = 6;
const EPOCH_MS: u64 = 1_000_000;
/// One upload's budget, for the alarm's entry and for the segment each: past it the hold is
/// given up, and the request may still land.
const UPLOAD_MS: u64 = 400;
/// Answers one actor holds before it starts no other event.
const MAX_HELD: usize = 4;
/// Pieces of one body in the gate before the guest waits in its write.
const MAX_PIECES: usize = 2;
/// The age of the oldest commit not captured at which no other event starts (ADR 0034).
const MAX_UNSENT_MS: u64 = 500;
/// How long a move waits for its barrier before it answers "busy", and a stop before it fails
/// what is left.
const MOVE_MS: u64 = 1_000;
const STOP_MS: u64 = 250;
/// A call from an actor gives up after this: longer than the two uploads an answer can wait
/// for, so one that is still held by then waits for something else.
const CALL_MS: u64 = SETTLE_MS + 300;
/// A caller's patience.
const CALLER_MS: u64 = 5_000;
/// The most that an answer may wait: for the upload in flight, and for its own.
const SETTLE_MS: u64 = 2 * (2 * UPLOAD_MS) + 100;
/// Between the end of the upload that frees an answer and its leaving: this model's own steps.
const SLACK_MS: u64 = 5;
/// When the uploads of three holds in a row land, each after its budget: the first one just
/// after the second hold restored, the second one while the third hold serves what the first
/// one left, the last one not before a fourth has restored.
const LATE_MS: [u64; 3] = [UPLOAD_MS + 150, 2 * UPLOAD_MS + 300, 4 * UPLOAD_MS];
/// How long the callers go on, and the faults with them.
const RUN_MS: u64 = 9_000;

/// The protocol as designed, or with one rule broken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Switch {
    Safe,
    /// An answer leaves at its commit.
    SentAtCommit,
    /// The answers of events that only read are not held.
    ReadsNotHeld,
    /// The gate opens when a segment is captured.
    OpenAtCapture,
    /// An upload that ended after its hold opens the gate too.
    LateUploadOpens,
    /// A call leaves without a flush in front of it.
    CallWithoutFlush,
    /// A piece of a body leaves with the position of the head.
    PieceAtHead,
    /// `flush` answers at the commit, as `exec-durable` does.
    FlushIsCommit,
    /// The gate is the actor's, and outlives its holds.
    GateOfTheActor,
    /// A hold goes on until its release was answered.
    ReleasedFirst,
    /// An outcome is applied when the actor's next event ends.
    SettledByTheNextEvent,
    /// `delete-self` is answered at the end of its event, before the reset.
    DeleteBeforeReset,
    // Beyond the ten of ADR 0067.
    /// Only the gate closes after the release, not the hold: what a lapse does.
    GateClosedLast,
    /// What was restored counts as durable, whoever wrote it.
    RestoredIsDurable,
    /// A capture waits for the running event, as before ADR 0067.
    CaptureBetweenEvents,
    /// The same, and a call leaves without a flush.
    NoFlushAndCaptureBetweenEvents,
    /// A held answer that fails is said to have not run.
    FailedAsNotRun,
}

/// What a check found. The first five are ADR 0067's, in its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Violation {
    /// 1. Somebody was told what the history does not have.
    ToldAndLost,
    /// 2. What was told has no order that fits when it was asked and answered.
    NoOrder,
    /// 3. An answer settled twice, never, or later than its upload.
    NotSettled,
    /// 4. "Unknown" with a healthy bucket and nothing but clean ends.
    UnknownWhenHealthy,
    /// 5. A caller waited for an answer that its actor kept past every upload.
    Standstill,
    /// A write ran twice, after "not run".
    RanTwice,
    /// A segment does not continue what its parent left.
    BrokenChain,
    /// The restored alarm is not in the index.
    AlarmNotListed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Write,
    Reset,
    /// Due at this time, set by a hold of this generation.
    Alarm {
        due: u64,
        generation: u64,
    },
    Fired,
    /// A hold's own first segment, where nothing else was written.
    Anchor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Row {
    id: u64,
    kind: Kind,
}

/// A database, or what somebody was told of it.
type Rows = Arc<Vec<Row>>;

fn encode(base: &[Row], rows: &[Row]) -> Vec<u8> {
    let mut body = format!("{}.{}", base.len(), base.last().map_or(0, |r| r.id));
    for r in rows {
        let kind = match r.kind {
            Kind::Write => "w".to_owned(),
            Kind::Reset => "r".to_owned(),
            Kind::Alarm { due, generation } => format!("a.{due}.{generation}"),
            Kind::Fired => "f".to_owned(),
            Kind::Anchor => "n".to_owned(),
        };
        body.push_str(&format!(" {}.{kind}", r.id));
    }
    body.into_bytes()
}

/// Applies a segment's body to `rows`; `None` if it was cut from another database.
fn apply(rows: &mut Vec<Row>, body: &str) -> Option<()> {
    let mut words = body.split(' ');
    let (len, last) = words.next()?.split_once('.')?;
    if len.parse() != Ok(rows.len()) || last.parse() != Ok(rows.last().map_or(0, |r| r.id)) {
        return None;
    }
    for word in words {
        let mut parts = word.split('.');
        let id = parts.next()?.parse().ok()?;
        let kind = match parts.next()? {
            "w" => Kind::Write,
            "r" => Kind::Reset,
            "a" => Kind::Alarm {
                due: parts.next()?.parse().ok()?,
                generation: parts.next()?.parse().ok()?,
            },
            "f" => Kind::Fired,
            _ => Kind::Anchor,
        };
        rows.push(Row { id, kind });
    }
    Some(())
}

/// The alarm that a database has, as its index entry.
fn alarm(rows: &[Row]) -> Option<Entry> {
    rows.iter().rev().find_map(|r| match r.kind {
        Kind::Alarm { due, generation } => Some(Some(
            Entry::owned(due, generation, format!("{:x}", r.id)).unwrap(),
        )),
        Kind::Fired | Kind::Reset => Some(None),
        Kind::Write | Kind::Anchor => None,
    })?
}

fn prefix(actor: usize) -> String {
    format!("actors/t/c/{actor}/")
}

fn record(actor: usize) -> String {
    format!("owners/t/c/{actor}")
}

fn entries(actor: usize) -> String {
    format!("alarms/{actor}/")
}

/// Restores `actor` from `objects` (key and body) by the server's plan.
fn restore(actor: usize, objects: &[(String, String)]) -> Result<(SegmentId, Vec<Row>), Violation> {
    let prefix = prefix(actor);
    let bodies: HashMap<&str, &str> = objects
        .iter()
        .filter_map(|(k, b)| Some((k.strip_prefix(&prefix)?, b.as_str())))
        .collect();
    let listing = Listing::from_keys(bodies.keys().copied());
    let plan = plan_restore(&listing).map_err(|_| Violation::BrokenChain)?;
    let mut rows = Vec::new();
    for id in &plan.segments {
        let segment = listing.segments.iter().find(|s| s.id == *id).unwrap();
        apply(&mut rows, bodies[segment_key(segment).as_str()]).ok_or(Violation::BrokenChain)?;
    }
    Ok((plan.head(), rows))
}

/// Where a history ends, as the hold's cell keeps it. The model has no checksums.
fn position(head: SegmentId) -> Position {
    if head == EMPTY {
        Position::Empty
    } else {
        Position::Known {
            generation: head.generation,
            txid: head.txid,
            checksum: 0,
        }
    }
}

fn is_prefix(short: &[Row], long: &[Row]) -> bool {
    long.get(..short.len()) == Some(short)
}

/// Where a capture, an upload and a settlement can be cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// A commit is marked and not captured.
    Marked,
    /// The segment is cut, its alarm's entry is on its way.
    Entry,
    /// The segment is on its way.
    Sent,
    /// The bucket has it, and its answer is on its way.
    Applied,
    /// It is acknowledged, and what it frees has not left yet.
    Acknowledged,
}

const PHASES: [Phase; 5] = [
    Phase::Marked,
    Phase::Entry,
    Phase::Sent,
    Phase::Applied,
    Phase::Acknowledged,
];

/// One fault that waits for its moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Aim {
    /// The process dies.
    Kill(Phase),
    /// The hold ends as at a lapse: it lives no more and its release is sent; the actor is told
    /// nothing.
    End(Phase),
    /// The same one step before an upload's answer is taken, in the same step, or right after.
    EndBeside(Side),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Before,
    Same,
    After,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
    Move,
    Sleep,
}

/// How often each order occurred. [`Counts::missing`] names those that never did.
#[derive(Debug, Clone, Default)]
pub(crate) struct Counts(BTreeMap<String, u64>);

impl Counts {
    fn add(&mut self, what: impl Into<String>, n: u64) {
        if n > 0 {
            *self.0.entry(what.into()).or_default() += n;
        }
    }

    fn join(&mut self, other: &Self) {
        for (what, n) in &other.0 {
            self.add(what.as_str(), *n);
        }
    }

    pub(crate) fn of(&self, what: &str) -> u64 {
        self.0.get(what).copied().unwrap_or(0)
    }

    /// The orders of ADR 0067 that did not occur, by its numbers.
    pub(crate) fn missing(&self) -> Vec<String> {
        let mut wanted: Vec<String> = Vec::new();
        for side in ["before", "same step", "after"] {
            for held in ["one held", "several held", "below", "above"] {
                wanted.push(format!("1: upload ends {side}, {held}"));
            }
        }
        for what in [
            "2: retaken on the node, old upload under way",
            "3: read between two commits, one segment",
            "3: read between two commits, two segments",
            "4: long event while its predecessors land",
            "5: commits after the answer",
            "5: body goes on past its durable head",
            "7: delete, full gate",
            "7: move, full gate",
            "7: sleep, full gate",
            "7: stop, full gate",
            "7: stop past its deadline, answers held",
            "8: B's next event calls A, its answer to A held",
            "9: alarm fired before its setting is durable, and called out",
            // Not in the record's first list: see `RestoredIsDurable`.
            "uploads of three holds in a row, all late",
        ] {
            wanted.push(what.to_owned());
        }
        for phase in PHASES {
            for how in ["crash", "lapse"] {
                wanted.push(format!("6: {how} at {phase:?}"));
            }
        }
        wanted.retain(|w| self.of(w) == 0);
        wanted
    }
}

/// Something that somebody outside the actor learned of its database.
#[derive(Debug, Clone)]
struct Told {
    actor: usize,
    asked: u64,
    told: u64,
    rows: Rows,
    how: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Read,
    /// `slow`: the request's body comes in that long. `after`: commits once the answer is set.
    Write {
        slow: u64,
        after: u64,
    },
    /// An answer whose body goes on, with a commit before each piece.
    Stream {
        pieces: usize,
    },
    /// Writes, flushes, and says so in the log.
    Log,
    /// Writes, calls the other actor, writes again.
    Call(Callee),
    /// Writes and answers; the actor's next event calls the other one.
    Poke,
    SetAlarm {
        ms: u64,
    },
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Callee {
    Write,
    Read,
    Poke,
}

/// What came of one piece of an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Sent,
    Unknown,
}

/// The connection an answer goes back on.
#[derive(Debug, Default)]
struct Line {
    /// The pieces that arrived, the head first.
    pieces: Vec<Rows>,
    /// All of it arrived.
    done: bool,
    /// The host said that nobody knows.
    unknown: bool,
    /// The host said that it did not run.
    not_run: bool,
    /// When the guest set its answer.
    set_at: Option<u64>,
}

type Reply = Arc<Mutex<Line>>;

#[derive(Debug, Clone)]
struct Request {
    /// Its rows have numbers from here on.
    first_row: u64,
    op: Op,
    /// What a calling actor sends of itself: who, its rows, when its event began.
    carries: Option<(usize, Rows, u64)>,
    reply: Reply,
}

#[derive(Debug, Clone)]
enum Item {
    Ask(Request),
    Do(Control),
}

#[derive(Debug, Default)]
struct Shared {
    /// By node and actor.
    inbox: Vec<Vec<VecDeque<Item>>>,
    /// The number of the process that runs on each node.
    up: Vec<Option<u64>>,
    processes: u64,
    /// Nodes whose process ended and was not started again yet.
    gone: Vec<bool>,
    ids: Vec<NodeId>,
    /// Where each actor was opened last.
    resident: Vec<Option<usize>>,
    /// Answers in the gate of each actor.
    held_now: Vec<usize>,
    rows_given: u64,
    holds: u64,
    aim: Option<Aim>,
    /// The actor whose next uploads are late, and which of [`LATE_MS`] comes next.
    in_a_row: Option<(usize, usize)>,
    /// Nodes asked to stop cleanly.
    stop: Vec<bool>,
    told: Vec<Told>,
    violations: BTreeSet<Violation>,
    notes: Vec<String>,
    counts: Counts,
    /// When each hold could act no more.
    ends: HashMap<u64, u64>,
    /// Each upload that was answered: its hold, when, and how many answers of that hold were held
    /// below its end and above it.
    answered: Vec<(u64, u64, usize, usize)>,
    /// Every segment sent: from which node, of which actor, its key.
    sent: Vec<(usize, usize, String)>,
    /// Keys on their way when their node took the actor again.
    under_way: Vec<String>,
}

struct World {
    s: Mutex<Shared>,
    start: Instant,
    rule: Switch,
    healthy: bool,
    store: Store,
}

impl World {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.s.lock().unwrap()
    }

    fn now(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.start.elapsed().as_millis()).unwrap()
    }

    fn found(&self, v: Violation, note: impl FnOnce() -> String) {
        let note = format!("{}: {v:?}: {}", self.now(), note());
        let mut s = self.lock();
        s.violations.insert(v);
        s.notes.push(note);
    }

    fn count(&self, what: impl Into<String>) {
        self.lock().counts.add(what, 1);
    }

    fn tell(&self, actor: usize, rows: &Rows, asked: u64, how: &'static str) {
        let told = self.now();
        self.lock().told.push(Told {
            actor,
            asked,
            told,
            rows: Arc::clone(rows),
            how,
        });
    }

    /// Numbers for the rows of one request.
    fn rows(&self) -> u64 {
        let mut s = self.lock();
        s.rows_given += 100;
        s.rows_given
    }

    fn up(&self, node: usize) -> Option<u64> {
        self.lock().up[node]
    }

    /// A process ended: its queues with it.
    fn down(&self, node: usize) {
        let mut s = self.lock();
        s.up[node] = None;
        s.gone[node] = true;
        s.stop[node] = false;
        for a in 0..ACTORS {
            s.inbox[node][a].clear();
            if s.resident[a] == Some(node) {
                s.resident[a] = None;
                s.held_now[a] = 0;
            }
        }
    }

    fn stored(&self, key: &str) -> bool {
        self.store.lock().unwrap().contains_key(key)
    }
}

/// Between here and there.
async fn hop() {
    sleep(Duration::from_millis(1 + madsim::rand::random::<u64>() % 3)).await;
}

async fn step() {
    sleep(Duration::from_millis(1)).await;
}

/// What an ask came to.
enum Got {
    Answer,
    Unknown,
    /// No answer in time, on this connection.
    Late(Reply),
}

/// Asks `actor`, as a caller or another actor does: at the node that has it, or at any. All that
/// arrives is noted. "Not run" is asked again, as a peer does.
async fn ask(
    w: &World,
    actor: usize,
    op: Op,
    carries: Option<(usize, Rows, u64)>,
    patience: u64,
) -> Got {
    let asked = w.now();
    let first_row = w.rows();
    let mut reply = Reply::default();
    loop {
        if w.now() > asked + patience {
            return Got::Late(reply);
        }
        let node = {
            let s = w.lock();
            let live: Vec<usize> = (0..NODES)
                .filter(|n| s.up[*n].is_some() && !s.stop[*n])
                .collect();
            // Now and then by an old route.
            match s.resident[actor] {
                Some(n) if !s.stop[n] && madsim::rand::random::<u64>() % 100 < 85 => Some(n),
                _ if live.is_empty() => None,
                _ => Some(live[madsim::rand::random::<usize>() % live.len()]),
            }
        };
        let Some((node, process)) = node.and_then(|n| Some((n, w.up(n)?))) else {
            sleep(Duration::from_millis(20)).await;
            continue;
        };
        hop().await;
        reply = Reply::default();
        w.lock().inbox[node][actor].push_back(Item::Ask(Request {
            first_row,
            op,
            carries: carries.clone(),
            reply: Arc::clone(&reply),
        }));
        let mut heard = 0;
        loop {
            hop().await;
            let open = w.up(node) == Some(process);
            let (new, done, unknown, not_run) = {
                let l = reply.lock().unwrap();
                (l.pieces[heard..].to_vec(), l.done, l.unknown, l.not_run)
            };
            heard += new.len();
            for rows in &new {
                w.tell(actor, rows, asked, "an answer");
            }
            if done {
                return Got::Answer;
            }
            if not_run {
                break;
            }
            if unknown || !open {
                return Got::Unknown;
            }
            if w.now() > asked + patience {
                return Got::Late(reply);
            }
        }
        sleep(Duration::from_millis(
            10 + madsim::rand::random::<u64>() % 20,
        ))
        .await;
    }
}

/// What stands between an actor and all that hears of it: how far its database is durable, and
/// whether more may become so.
#[derive(Debug, Default)]
struct Gate {
    open_to: Cell<usize>,
    closed: Cell<bool>,
}

impl Gate {
    fn open(&self, position: usize) {
        self.open_to.set(self.open_to.get().max(position));
    }

    fn close(&self) {
        self.closed.set(true);
    }

    /// What becomes of something at `position`, if that is known. What is durable goes out, also
    /// after the hold: the next owner has it.
    fn settle(&self, position: usize) -> Option<Verdict> {
        if position <= self.open_to.get() {
            Some(Verdict::Sent)
        } else if self.closed.get() {
            Some(Verdict::Unknown)
        } else {
            None
        }
    }
}

/// The hold ended while the guest waited: its event is cut.
struct Cut;

#[derive(Debug, Clone)]
struct InGate {
    number: u64,
    position: usize,
    reply: Reply,
    /// The actor it goes to, if one asked.
    to: Option<usize>,
}

type Lease = LeaseNode<CutWrites, NodeClock>;

/// One process.
struct Process {
    w: Arc<World>,
    index: usize,
    lease: Lease,
    bucket: EpBucket,
    /// For [`Switch::GateOfTheActor`].
    gates: RefCell<HashMap<usize, Rc<Gate>>>,
    /// Actors that left for a stop.
    left: Cell<usize>,
}

/// One hold of an actor, and what is open under it.
struct Hold {
    p: Rc<Process>,
    actor: usize,
    /// Of all holds of the run.
    number: u64,
    held: Held,
    cell: Mutex<Option<RecordHold>>,
    /// The database.
    rows: RefCell<Vec<Row>>,
    /// The last boundary.
    marked: Cell<usize>,
    /// The end of the last segment that was cut, its position and its alarm's entry.
    captured: Cell<usize>,
    head: Cell<SegmentId>,
    listed: RefCell<Option<Entry>>,
    /// When the oldest boundary that is not captured was marked.
    oldest: Cell<Option<u64>>,
    gate: Rc<Gate>,
    /// For [`Switch::SettledByTheNextEvent`].
    landed: Cell<usize>,
    in_gate: RefCell<Vec<InGate>>,
    /// Positions that reads left at, until they are captured.
    reads: RefCell<Vec<usize>>,
    /// Each acknowledged upload: how far, and when.
    landings: RefCell<Vec<(usize, u64)>>,
    ended: Cell<Option<u64>>,
    /// Since when an event runs.
    running: Cell<Option<u64>>,
    /// Rows of the running event have numbers from here on.
    next_row: Cell<u64>,
    /// `delete-self` was called: the answer that waits for it, and the reset's row.
    deleting: RefCell<Option<(Reply, u64)>>,
}

impl Hold {
    fn w(&self) -> &World {
        &self.p.w
    }

    fn rule(&self) -> Switch {
        self.p.w.rule
    }

    /// The server's own question, asked where the server asks it.
    fn may_act(&self) -> bool {
        self.p.lease.may_act(&self.held)
    }

    fn list(&self) -> Rows {
        Arc::new(self.rows.borrow().clone())
    }

    fn exec(&self, kind: Kind) {
        let id = self.next_row.get();
        self.next_row.set(id + 1);
        self.rows.borrow_mut().push(Row { id, kind });
    }

    /// Marks a boundary where the database is now.
    fn mark(&self) -> usize {
        let at = self.rows.borrow().len();
        if at > self.marked.get() {
            self.marked.set(at);
            if self.oldest.get().is_none() {
                self.oldest.set(Some(self.w().now()));
            }
        }
        self.marked.get()
    }

    /// Waits in the guest: cut as soon as the hold is known to have ended.
    async fn wait(&self, ms: u64) -> Result<(), Cut> {
        let until = self.w().now() + ms;
        while self.w().now() < until {
            step().await;
            if self.ended.get().is_some() {
                return Err(Cut);
            }
        }
        Ok(())
    }

    /// Waits until the bucket has all that was committed.
    async fn flushed(&self) -> Result<(), Cut> {
        let at = self.mark();
        loop {
            if self.gate.open_to.get() >= at {
                return Ok(());
            }
            if self.ended.get().is_some() {
                return Err(Cut);
            }
            step().await;
        }
    }

    /// The guest's `flush`.
    async fn flush(&self) -> Result<(), Cut> {
        if self.rule() == Switch::FlushIsCommit {
            self.mark();
            return Ok(());
        }
        self.flushed().await
    }

    /// In front of all that leaves and is not an answer.
    async fn before_leaving(&self) -> Result<(), Cut> {
        match self.rule() {
            Switch::CallWithoutFlush | Switch::NoFlushAndCaptureBetweenEvents => {
                self.mark();
                Ok(())
            }
            _ => self.flushed().await,
        }
    }

    /// The guest gives the host a piece of its answer: it goes to the gate with its position.
    fn put(self: &Rc<Self>, reply: &Reply, piece: Piece) {
        let position = piece.position.unwrap_or_else(|| self.mark());
        let taken = self.w().now();
        let number = {
            let mut s = self.p.w.lock();
            s.holds += 1;
            s.holds
        };
        if piece.index == 0 {
            reply.lock().unwrap().set_at = Some(taken);
        }
        let to = piece.to;
        self.in_gate.borrow_mut().push(InGate {
            number,
            position,
            reply: Arc::clone(reply),
            to,
        });
        self.tell_held();
        if piece.read && position > self.captured.get() {
            self.reads.borrow_mut().push(position);
        }
        let (h, reply) = (Rc::clone(self), Arc::clone(reply));
        spawn_local(async move {
            let verdict = loop {
                let now = match h.rule() {
                    Switch::SentAtCommit => Some(Verdict::Sent),
                    Switch::ReadsNotHeld if piece.read => Some(Verdict::Sent),
                    _ => h.gate.settle(position),
                };
                // The pieces of one body leave in order, and it breaks off once.
                let turn = {
                    let l = reply.lock().unwrap();
                    l.pieces.len() == piece.index || l.unknown || l.not_run
                };
                if let Some(v) = now
                    && turn
                {
                    break v;
                }
                step().await;
            };
            h.settle(&reply, &piece, position, taken, verdict);
            h.in_gate.borrow_mut().retain(|g| g.number != number);
            h.tell_held();
        });
    }

    fn tell_held(&self) {
        let mut s = self.p.w.lock();
        if s.resident[self.actor] == Some(self.p.index) {
            s.held_now[self.actor] = self.in_gate.borrow().len();
        }
    }

    fn settle(&self, reply: &Reply, piece: &Piece, position: usize, taken: u64, v: Verdict) {
        let w = self.w();
        let now = w.now();
        // Check 3: when the answer could go, and the most that it may ever wait.
        let freed = self
            .landings
            .borrow()
            .iter()
            .find(|(to, _)| *to >= position)
            .map(|(_, at)| *at)
            .into_iter()
            .chain(self.ended.get())
            .min()
            .map_or(taken, |at| at.max(taken));
        if now > freed + SLACK_MS || now > taken + SETTLE_MS {
            w.found(Violation::NotSettled, || {
                format!(
                    "hold {}: an answer of {taken} at {position} settled at {now}, free at {freed}",
                    self.number
                )
            });
        }
        let mut l = reply.lock().unwrap();
        if l.done || (l.unknown && v != Verdict::Unknown) {
            let note = format!(
                "hold {}: piece {} at {position} settled again, {v:?}, open to {}, {:?}",
                self.number,
                piece.index,
                self.gate.open_to.get(),
                (l.done, l.unknown, l.not_run, l.pieces.len())
            );
            drop(l);
            w.found(Violation::NotSettled, || note);
            return;
        }
        match v {
            Verdict::Sent => {
                l.pieces.push(Arc::clone(&piece.rows));
                l.done = piece.last;
            }
            Verdict::Unknown if w.rule == Switch::FailedAsNotRun => {
                l.not_run = true;
            }
            Verdict::Unknown => {
                l.unknown = true;
                drop(l);
                if w.healthy {
                    w.found(Violation::UnknownWhenHealthy, || {
                        format!("hold {}: an answer at {position} failed", self.number)
                    });
                }
            }
        }
    }

    /// Runs the event of `r`.
    async fn event(self: &Rc<Self>, r: &Request) {
        let w = self.w();
        let began = w.now();
        self.running.set(Some(began));
        self.next_row.set(r.first_row);
        if let Some((from, rows, asked)) = &r.carries {
            w.tell(*from, rows, *asked, "a call");
        }
        let to = r.carries.as_ref().map(|(from, _, _)| *from);
        if self.guest(r, to, began).await.is_err() {
            // The hold is gone: what the guest had not given is unknown, for what it had
            // committed may be in the history.
            // A body breaks off after the pieces that are still in the gate.
            let (h, reply) = (Rc::clone(self), Arc::clone(&r.reply));
            spawn_local(async move {
                let in_gate = |h: &Hold| {
                    let held = h.in_gate.borrow();
                    held.iter().any(|g| Arc::ptr_eq(&g.reply, &reply))
                };
                while in_gate(&h) {
                    step().await;
                }
                let mut l = reply.lock().unwrap();
                if !l.done {
                    l.unknown = true;
                }
            });
        }
        self.mark();
        self.running.set(None);
        if self.landed.get() > 0 {
            self.gate.open(self.landed.get());
        }
    }

    async fn guest(self: &Rc<Self>, r: &Request, to: Option<usize>, began: u64) -> Result<(), Cut> {
        let w = self.w();
        let whole = |read| Piece {
            index: 0,
            last: true,
            read,
            to,
            rows: self.list(),
            position: None,
        };
        match r.op {
            Op::Read => self.put(&r.reply, whole(true)),
            Op::Write { slow, after } => {
                self.wait(slow).await?;
                self.exec(Kind::Write);
                self.put(&r.reply, whole(false));
                for _ in 0..after {
                    self.wait(15).await?;
                    self.exec(Kind::Write);
                    self.mark();
                    w.count("5: commits after the answer");
                }
            }
            Op::Stream { pieces } => {
                self.exec(Kind::Write);
                let at_head = self.mark();
                for index in 0..=pieces {
                    if index > 0 {
                        self.wait(40).await?;
                        self.exec(Kind::Write);
                        // The guest waits in its write.
                        while self.in_gate.borrow().len() >= MAX_HELD + MAX_PIECES {
                            self.wait(1).await?;
                        }
                        if self.gate.open_to.get() >= at_head {
                            w.count("5: body goes on past its durable head");
                        }
                    }
                    self.mark();
                    self.put(
                        &r.reply,
                        Piece {
                            index,
                            last: index == pieces,
                            position: (self.rule() == Switch::PieceAtHead).then_some(at_head),
                            ..whole(false)
                        },
                    );
                }
            }
            Op::Log => {
                self.exec(Kind::Write);
                self.flush().await?;
                // `flush` said that the bucket has it, and a line in the log waits for nothing.
                w.tell(self.actor, &self.list(), began, "the log");
                self.put(&r.reply, whole(false));
            }
            Op::Call(callee) => {
                self.exec(Kind::Write);
                self.call(callee, began).await?;
                self.exec(Kind::Write);
                self.put(&r.reply, whole(false));
            }
            Op::Poke => {
                self.exec(Kind::Write);
                self.put(&r.reply, whole(false));
                // As if somebody had asked for it just before.
                let follow = Request {
                    first_row: w.rows(),
                    op: Op::Call(Callee::Write),
                    carries: None,
                    reply: Reply::default(),
                };
                w.lock().inbox[self.p.index][self.actor].push_front(Item::Ask(follow));
            }
            Op::SetAlarm { ms } => {
                self.exec(Kind::Alarm {
                    due: w.now() + ms,
                    generation: self.held.generation,
                });
                self.put(&r.reply, whole(false));
            }
            Op::Delete => {
                self.exec(Kind::Write);
                let reset = self.next_row.get();
                if self.rule() == Switch::DeleteBeforeReset {
                    let mut said = self.rows.borrow().clone();
                    said.push(Row {
                        id: reset,
                        kind: Kind::Reset,
                    });
                    self.put(
                        &r.reply,
                        Piece {
                            rows: Arc::new(said),
                            ..whole(false)
                        },
                    );
                }
                *self.deleting.borrow_mut() = Some((Arc::clone(&r.reply), reset));
            }
        }
        Ok(())
    }

    /// The guest calls the other actor, and waits.
    async fn call(&self, callee: Callee, began: u64) -> Result<(), Cut> {
        let w = self.w();
        let other = 1 - self.actor;
        if self.in_gate.borrow().iter().any(|g| g.to == Some(other)) {
            w.count("8: B's next event calls A, its answer to A held");
        }
        self.before_leaving().await?;
        let op = match callee {
            Callee::Write => Op::Write { slow: 0, after: 0 },
            Callee::Read => Op::Read,
            Callee::Poke => Op::Poke,
        };
        let carries = Some((self.actor, self.list(), began));
        if let Got::Late(reply) = ask(w, other, op, carries, CALL_MS).await {
            // Check 5: the other actor may be busy, as in a strict class. It may not have
            // answered long ago, and keep it.
            let l = reply.lock().unwrap();
            if let Some(at) = l.set_at
                && !l.unknown
                && l.pieces.is_empty()
                && w.up(self.p.index).is_some()
                && w.now() > at + SETTLE_MS
            {
                drop(l);
                w.found(Violation::Standstill, || {
                    format!(
                        "actor {} waits for {other}, which answered at {at}",
                        self.actor
                    )
                });
            } else {
                w.count("calls given up as in a strict class");
            }
        }
        if self.ended.get().is_some() {
            return Err(Cut);
        }
        Ok(())
    }

    /// Before an event starts: room in the gate, and no commit that waits too long.
    async fn room(&self) {
        let full = || {
            self.in_gate.borrow().len() >= MAX_HELD
                || self
                    .oldest
                    .get()
                    .is_some_and(|at| self.w().now() >= at + MAX_UNSENT_MS)
        };
        if full() {
            self.w().count("events that waited for room");
        }
        while full() && self.ended.get().is_none() {
            step().await;
        }
    }

    fn full(&self) -> bool {
        self.in_gate.borrow().len() + 1 >= MAX_HELD
    }

    /// The reset that `delete-self` asked for, after its event.
    async fn reset(self: &Rc<Self>) {
        let Some((reply, row)) = self.deleting.borrow_mut().take() else {
            return;
        };
        if self.full() {
            self.w().count("7: delete, full gate");
        }
        if self.flushed().await.is_err() {
            if self.rule() != Switch::DeleteBeforeReset {
                let mut l = reply.lock().unwrap();
                l.set_at = Some(self.w().now());
                l.unknown = true;
            }
            return;
        }
        self.next_row.set(row);
        self.exec(Kind::Reset);
        self.mark();
        if self.rule() != Switch::DeleteBeforeReset {
            self.put(
                &reply,
                Piece {
                    index: 0,
                    last: true,
                    read: false,
                    to: None,
                    rows: self.list(),
                    position: None,
                },
            );
        }
        let _ = self.flushed().await;
    }

    /// The end of a hold. The order is G4's: it can acknowledge no more; its running event is
    /// cut and its gate closes, which fails what is held; it is released.
    async fn give_up(&self) {
        let _ = hold_cell::end(&self.cell);
        if self.rule() == Switch::GateClosedLast {
            let _ = self.p.lease.release(&self.held).await;
            sleep(Duration::from_millis(100)).await;
        }
        if self.ended.get().is_none() {
            self.ended.set(Some(self.w().now()));
        }
        if self.rule() != Switch::GateOfTheActor {
            self.gate.close();
        }
        let _ = self.p.lease.release(&self.held).await;
    }

    /// Lets the actor go at a barrier; `false` if it stays, for want of one in time.
    async fn leave(&self, why: &'static str, within: u64, or_fail: bool) -> bool {
        let w = self.w();
        if self.full() {
            w.count(format!("7: {why}, full gate"));
        }
        let at = self.mark();
        let until = w.now() + within;
        while self.gate.open_to.get() < at && self.ended.get().is_none() {
            if w.now() >= until {
                if !or_fail {
                    w.count("moves that found the bucket slow");
                    return false;
                }
                if !self.in_gate.borrow().is_empty() {
                    w.count(format!("7: {why} past its deadline, answers held"));
                }
                break;
            }
            step().await;
        }
        if self.rule() == Switch::ReleasedFirst && self.ended.get().is_none() {
            // The release is sent, and the actor goes on until it is answered.
            return false;
        }
        self.give_up().await;
        true
    }

    /// Whether the aimed fault for `phase` strikes here. A crash never returns.
    async fn strike(self: &Rc<Self>, phase: Phase) {
        let aim = self.w().lock().aim;
        let how = match aim {
            Some(Aim::Kill(p)) if p == phase => "crash",
            Some(Aim::End(p)) if p == phase => "lapse",
            _ => return,
        };
        {
            let mut s = self.w().lock();
            s.aim = None;
            s.counts.add(format!("6: {how} at {phase:?}"), 1);
        }
        if how == "crash" {
            self.p.die().await;
        }
        self.lapse();
    }

    /// The hold ends as at a lapse.
    fn lapse(self: &Rc<Self>) {
        let h = Rc::clone(self);
        spawn_local(async move {
            let _ = h.p.lease.release(&h.held).await;
        });
    }

    /// Watches one request on its way, for the faults aimed at it.
    fn watch(self: &Rc<Self>, key: String, back: Rc<Cell<bool>>) {
        let h = Rc::clone(self);
        spawn_local(async move {
            while !back.get() {
                let phase = if h.w().stored(&key) {
                    Phase::Applied
                } else {
                    Phase::Sent
                };
                h.strike(phase).await;
                step().await;
            }
        });
    }

    /// The upload task: captures when nothing is in flight, uploads, acknowledges, and opens the
    /// gate, whatever event runs.
    async fn uploads(self: Rc<Self>) {
        let w = Arc::clone(&self.p.w);
        loop {
            step().await;
            if self.ended.get().is_some() {
                return;
            }
            if !self.may_act() {
                return self.give_up().await;
            }
            let (from, to) = (self.captured.get(), self.marked.get());
            if from == to {
                continue;
            }
            if self.running.get().is_some()
                && matches!(
                    self.rule(),
                    Switch::CaptureBetweenEvents | Switch::NoFlushAndCaptureBetweenEvents
                )
            {
                continue;
            }
            self.strike(Phase::Marked).await;
            let answered = self.upload(from, to).await;
            if self.rule() == Switch::LateUploadOpens && answered {
                self.gate.open(to);
            }
            let position = position(self.head.get());
            let acknowledged = answered
                && hold_cell::acknowledge(&self.cell, || self.may_act(), Some(position)).is_ok();
            if answered {
                let held = self.in_gate.borrow();
                let below = held.iter().filter(|g| g.position <= to).count();
                let above = held.len() - below;
                w.lock().answered.push((self.number, w.now(), below, above));
                if acknowledged
                    && below > 0
                    && self.running.get().is_some_and(|at| w.now() > at + 100)
                {
                    w.count("4: long event while its predecessors land");
                }
            }
            if !acknowledged {
                return self.give_up().await;
            }
            self.landings.borrow_mut().push((to, w.now()));
            if self.rule() == Switch::SettledByTheNextEvent && self.running.get().is_some() {
                self.landed.set(to);
            } else {
                self.gate.open(to);
            }
            self.strike(Phase::Acknowledged).await;
        }
    }

    /// Cuts the segment from `from` to `to` in one step and sends it; whether the bucket
    /// answered that it has it.
    async fn upload(self: &Rc<Self>, from: usize, to: usize) -> bool {
        let w = self.w();
        let (body, entry) = {
            let rows = self.rows.borrow();
            (encode(&rows[..from], &rows[from..to]), alarm(&rows[..to]))
        };
        let segment = Segment {
            id: SegmentId {
                generation: self.held.generation,
                txid: self.head.get().txid + 1,
            },
            parent_generation: self.head.get().generation,
        };
        self.captured.set(to);
        self.head.set(segment.id);
        self.oldest.set(None);
        self.reads.borrow_mut().retain(|at| {
            // A read with a commit of others before it, not durable then, and one after it.
            if *at < to {
                w.count("3: read between two commits, one segment");
            } else {
                let h = Rc::clone(self);
                spawn_local(async move {
                    while h.captured.get() == to && h.ended.get().is_none() {
                        step().await;
                    }
                    if h.captured.get() > to {
                        h.w().count("3: read between two commits, two segments");
                    }
                });
            }
            false
        });
        if self.rule() == Switch::OpenAtCapture {
            self.gate.open(to);
        }
        let due = entry.as_ref().map(|e| e.at);
        let publish = alarm_index::needs_publish(self.listed.borrow().as_ref(), due);
        if publish && let Some(entry) = &entry {
            let key = format!(
                "{}{}",
                entries(self.actor),
                alarm_index::key_tail("c", "x", entry)
            );
            self.strike(Phase::Entry).await;
            if self.p.bucket.create(&key, Vec::new()).await.is_err() {
                return false;
            }
        }
        if publish {
            *self.listed.borrow_mut() = entry;
        }
        let key = format!("{}{}", prefix(self.actor), segment_key(&segment));
        let late = {
            let mut s = w.lock();
            let in_turn = s.in_a_row.filter(|(actor, _)| *actor == self.actor);
            if let Some((actor, turn)) = in_turn {
                s.in_a_row = (turn + 1 < LATE_MS.len()).then_some((actor, turn + 1));
                if turn + 1 == LATE_MS.len() {
                    s.counts.add("uploads of three holds in a row, all late", 1);
                }
            }
            in_turn.map(|(_, turn)| LATE_MS[turn])
        };
        if let Some(ms) = late {
            bucket::delay_next(&key, ms);
        } else if w.healthy || madsim::rand::random::<u64>() % 100 < 88 {
            bucket::delay_next(&key, 20 + madsim::rand::random::<u64>() % 80);
        }
        w.lock().sent.push((self.p.index, self.actor, key.clone()));
        let back = Rc::new(Cell::new(false));
        self.watch(key.clone(), Rc::clone(&back));
        let answered = self.p.bucket.create(&key, body).await.is_ok();
        back.set(true);
        let beside = {
            let mut s = w.lock();
            match s.aim {
                Some(Aim::EndBeside(side)) if answered => {
                    s.aim = None;
                    Some(side)
                }
                _ => None,
            }
        };
        match beside {
            Some(Side::Before) => {
                self.lapse();
                sleep(Duration::from_millis(2)).await;
            }
            Some(Side::Same) => {
                self.lapse();
                madsim::task::yield_now().await;
            }
            Some(Side::After) => {
                let h = Rc::clone(self);
                spawn_local(async move {
                    sleep(Duration::from_millis(2)).await;
                    h.lapse();
                });
            }
            None => {}
        }
        answered
    }
}

struct Piece {
    index: usize,
    last: bool,
    read: bool,
    to: Option<usize>,
    rows: Rows,
    /// `None`: where the database is when the host takes it.
    position: Option<usize>,
}

impl Process {
    /// The process ends here.
    async fn die(&self) {
        let id = self.w.lock().ids[self.index];
        self.w.down(self.index);
        Handle::current().kill(id);
        std::future::pending::<()>().await;
    }

    /// Takes the actor and restores it.
    async fn open(self: &Rc<Self>, actor: usize) -> Option<Rc<Hold>> {
        let w = &self.w;
        let held = self.lease.acquire(&record(actor), 1).await.ok()?;
        let Ok(objects) = self.bucket.list(&prefix(actor)).await else {
            let _ = self.lease.release(&held).await;
            return None;
        };
        let (head, rows) = match restore(actor, &objects) {
            Ok(restored) => restored,
            Err(v) => {
                w.found(v, || {
                    format!("actor {actor}, generation {}", held.generation)
                });
                return None;
            }
        };
        // The hold's side of the record: its head is all that is asked of it here.
        let cell = Mutex::new(Some(RecordHold {
            key: held.key.clone(),
            generation: held.generation,
            version: Version(String::new()),
            previous: None,
            died_at_ms: None,
            head: HoldHead::default(),
        }));
        if hold_cell::verify(&cell, || self.lease.may_act(&held), position(head)).is_err() {
            let _ = self.lease.release(&held).await;
            return None;
        }
        let gate = if w.rule == Switch::GateOfTheActor {
            Rc::clone(self.gates.borrow_mut().entry(actor).or_default())
        } else {
            Rc::default()
        };
        // What was restored is durable only if no upload of a hold in between can still take the
        // end of the history from it.
        let anchored =
            rows.is_empty() || settled(Some(head.generation), held.generation - 1, None, QUIET_MS);
        if anchored || w.rule == Switch::RestoredIsDurable {
            gate.open(rows.len());
        }
        let number = {
            let mut s = w.lock();
            s.holds += 1;
            s.resident[actor] = Some(self.index);
            s.held_now[actor] = 0;
            let mine = s.sent.iter().filter(|t| (t.0, t.1) == (self.index, actor));
            let missing: Vec<String> = mine
                .filter(|t| !w.stored(&t.2))
                .map(|t| t.2.clone())
                .collect();
            s.under_way.extend(missing);
            s.holds
        };
        let len = rows.len();
        let h = Rc::new(Hold {
            p: Rc::clone(self),
            actor,
            number,
            cell,
            listed: RefCell::new(alarm(&rows)),
            rows: RefCell::new(rows),
            marked: Cell::new(len),
            captured: Cell::new(len),
            head: Cell::new(head),
            oldest: Cell::new(None),
            gate,
            landed: Cell::new(0),
            in_gate: RefCell::default(),
            reads: RefCell::default(),
            landings: RefCell::default(),
            ended: Cell::new(None),
            running: Cell::new(None),
            next_row: Cell::new(w.rows()),
            deleting: RefCell::new(None),
            held,
        });
        if !anchored && w.rule != Switch::RestoredIsDurable {
            w.count("holds that wrote first of all");
            h.exec(Kind::Anchor);
            h.mark();
        }
        spawn_local(Rc::clone(&h).uploads());
        // Only looks.
        let looking = Rc::clone(&h);
        spawn_local(async move {
            while looking.may_act() {
                step().await;
            }
            let now = looking.w().now();
            looking.w().lock().ends.insert(looking.number, now);
        });
        Some(h)
    }

    /// The actor's mailbox: one thing at a time.
    async fn actor(self: Rc<Self>, actor: usize) {
        let w = Arc::clone(&self.w);
        let mut open: Option<Rc<Hold>> = None;
        loop {
            step().await;
            if let Some(h) = &open
                && (h.ended.get().is_some() || !h.may_act())
            {
                h.give_up().await;
                let mut s = w.lock();
                if s.resident[actor] == Some(self.index) {
                    s.resident[actor] = None;
                }
                drop(s);
                open = None;
            }
            if w.lock().stop[self.index] {
                if let Some(h) = open.take() {
                    h.leave("stop", STOP_MS, true).await;
                }
                self.left.set(self.left.get() + 1);
                // It takes nothing more.
                loop {
                    let queued = std::mem::take(&mut w.lock().inbox[self.index][actor]);
                    for item in queued {
                        if let Item::Ask(r) = item {
                            r.reply.lock().unwrap().not_run = true;
                        }
                    }
                    step().await;
                }
            }
            if let Some(h) = &open {
                let due = alarm(&h.rows.borrow()).is_some_and(|e| e.at <= w.now());
                if due {
                    h.room().await;
                    self.fire(h).await;
                    continue;
                }
            }
            let Some(item) = w.lock().inbox[self.index][actor].pop_front() else {
                continue;
            };
            match item {
                Item::Do(control) => {
                    let Some(h) = open.take() else { continue };
                    let why = match control {
                        Control::Move => "move",
                        Control::Sleep => "sleep",
                    };
                    if w.rule == Switch::ReleasedFirst {
                        bucket::late_reply_next("REPLACE", &record(actor), 150);
                    }
                    if h.leave(why, MOVE_MS, false).await {
                        let mut s = w.lock();
                        if s.resident[actor] == Some(self.index) {
                            s.resident[actor] = None;
                        }
                    } else {
                        if w.rule == Switch::ReleasedFirst {
                            h.lapse();
                        }
                        open = Some(h);
                    }
                }
                Item::Ask(r) => {
                    if open.is_none() {
                        open = self.open(actor).await;
                    }
                    let Some(h) = &open else {
                        r.reply.lock().unwrap().not_run = true;
                        continue;
                    };
                    h.room().await;
                    if h.ended.get().is_some() || !h.may_act() {
                        r.reply.lock().unwrap().not_run = true;
                        continue;
                    }
                    h.event(&r).await;
                    h.reset().await;
                }
            }
        }
    }

    /// The alarm's event: takes the alarm, and tells the other actor.
    async fn fire(&self, h: &Rc<Hold>) {
        if h.ended.get().is_some() || !h.may_act() {
            return;
        }
        let w = &self.w;
        let early = {
            let rows = h.rows.borrow();
            let set = rows
                .iter()
                .rposition(|r| matches!(r.kind, Kind::Alarm { .. }));
            set.is_some_and(|at| at + 1 > h.gate.open_to.get())
        };
        let began = w.now();
        h.running.set(Some(began));
        h.next_row.set(w.rows());
        h.exec(Kind::Fired);
        h.mark();
        if early {
            w.count("9: alarm fired before its setting is durable, and called out");
        }
        let _ = h.call(Callee::Write, began).await;
        h.mark();
        h.running.set(None);
        if h.landed.get() > 0 {
            h.gate.open(h.landed.get());
        }
    }
}

#[derive(Clone, Copy)]
struct NodeClock {
    start: Instant,
    skew_ms: i64,
}

impl wasmkeep_cluster::lease::Clock for NodeClock {
    fn now_ms(&self) -> u64 {
        SimEnv(self.start)
            .global_ms()
            .saturating_add_signed(self.skew_ms)
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms() + wasmkeep_sim::driver::machine_start_ms()
    }
}

#[derive(Clone, Copy)]
struct SimEnv(Instant);

impl Env for SimEnv {
    fn global_ms(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }

    async fn sleep_ms(&self, ms: u64) {
        sleep(Duration::from_millis(ms)).await;
    }
}

/// A process from its start check to its end.
async fn process(w: Arc<World>, index: usize, cut: Arc<AtomicBool>, skew_ms: i64) {
    let config = LeaseConfig::new(1_000, 500, 200, 300).unwrap();
    let clock = NodeClock {
        start: w.start,
        skew_ms,
    };
    let env = SimEnv(w.start);
    let attempt = Duration::from_millis((config.ttl_ms() - config.safety_ms()) / 3);
    let name = |i: usize| format!("n{i}");
    let (lease, task) = loop {
        let instance = format!("{:08x}", madsim::rand::random::<u32>());
        let last = w.rule == Switch::ReleasedFirst;
        let setup = NodeSetup {
            id: name(index),
            peers: (0..NODES).filter(|p| *p != index).map(name).collect(),
            nodes_prefix: "nodes/".to_owned(),
            config,
            attempt_ms: u64::try_from(attempt.as_millis()).unwrap(),
            breaks: Breaks {
                release_before_stop: last,
                ..Breaks::default()
            },
        };
        let client =
            async |ms: Duration| CutWrites::uncut(EpBucket::connect_with_timeout(ms).await);
        let buckets = NodeBuckets {
            lease: CutWrites {
                inner: EpBucket::connect_with_timeout(attempt).await,
                cut: Arc::clone(&cut),
            },
            task_records: client(attempt).await,
            peers: client(attempt).await,
            records: client(attempt).await,
        };
        let body = format!("n{index}\n").into_bytes();
        match LeaseNode::try_start(setup, &instance, clock, buckets, body, &env).await {
            Some(started) => break started,
            None => sleep(Duration::from_millis(200)).await,
        }
    };
    spawn_local(task.run(env));
    let p = Rc::new(Process {
        w: Arc::clone(&w),
        index,
        lease,
        bucket: EpBucket::connect_with_timeout(Duration::from_millis(UPLOAD_MS)).await,
        gates: RefCell::default(),
        left: Cell::new(0),
    });
    {
        let mut s = w.lock();
        s.processes += 1;
        s.up[index] = Some(s.processes);
    }
    for actor in 0..ACTORS {
        spawn_local(Rc::clone(&p).actor(actor));
    }
    loop {
        step().await;
        if p.lease.lost() {
            w.count("processes that lost their lease");
            p.die().await;
        }
        if p.left.get() == ACTORS {
            // What the barrier freed is on its way out.
            p.lease.clean_stop(&env).await;
            sleep(Duration::from_millis(5)).await;
            p.die().await;
        }
    }
}

/// One caller: asks, waits, asks again.
async fn caller(w: Arc<World>, until: u64) {
    while w.now() < until {
        let actor = usize::from(madsim::rand::random::<u64>() % 100 >= 75);
        let any = |n: u64| madsim::rand::random::<u64>() % n;
        let op = match any(100) {
            0..=24 => Op::Read,
            25..=59 => Op::Write { slow: 0, after: 0 },
            60..=63 => Op::Write {
                slow: 200 + any(1_200),
                after: 0,
            },
            64..=70 => Op::Write {
                slow: 0,
                after: 1 + any(3),
            },
            71..=77 => Op::Stream { pieces: 3 },
            78..=82 => Op::Log,
            83..=86 => Op::Call(Callee::Write),
            87..=88 => Op::Call(Callee::Read),
            89..=91 => Op::Call(Callee::Poke),
            92..=96 => Op::SetAlarm { ms: any(60) },
            _ => Op::Delete,
        };
        match ask(&w, actor, op, None, CALLER_MS).await {
            Got::Answer => w.count("answers"),
            Got::Unknown => w.count("unknown"),
            Got::Late(_) => w.count("callers that gave up"),
        }
        sleep(Duration::from_millis(any(40))).await;
    }
}

/// What came of one seed.
pub(crate) struct Outcome {
    pub(crate) violations: BTreeSet<Violation>,
    pub(crate) notes: Vec<String>,
    pub(crate) counts: Counts,
}

/// One run: every fourth seed with a healthy bucket and clean ends only.
pub(crate) fn run(seed: u64, rule: Switch) -> Outcome {
    bucket::clear_delays();
    let healthy = seed.is_multiple_of(4);
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let store = Store::default();
        let w = Arc::new(World {
            s: Mutex::new(Shared {
                inbox: vec![vec![VecDeque::new(); ACTORS]; NODES],
                up: vec![None; NODES],
                gone: vec![false; NODES],
                resident: vec![None; ACTORS],
                held_now: vec![0; ACTORS],
                stop: vec![false; NODES],
                ..Shared::default()
            }),
            start: Instant::now(),
            rule,
            healthy,
            store: Arc::clone(&store),
        });
        let handle = Handle::current();
        let mut rng = Rng::new(seed ^ 0x6A7E_D067);
        let served = Arc::clone(&store);
        let faults = Faults {
            slow_one_in: if healthy { 0 } else { 12 },
            late_reply_one_in: if healthy { 0 } else { 25 },
        };
        let bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(move || bucket_node_with(Arc::clone(&served), faults))
            .build();
        let cuts: Vec<Arc<AtomicBool>> = (0..NODES).map(|_| Arc::default()).collect();
        for (i, cut) in cuts.iter().enumerate() {
            let skew_ms = i64::try_from(rng.below(601)).unwrap() - 300;
            let (world, cut) = (Arc::clone(&w), Arc::clone(cut));
            let node = handle
                .create_node()
                .name(format!("n{i}"))
                .ip(format!("10.0.1.{}", i + 1).parse().unwrap())
                .init(move || process(Arc::clone(&world), i, Arc::clone(&cut), skew_ms))
                .build();
            w.lock().ids.push(node.id());
        }
        // Each node came up once. One that ended since is started again below.
        let starting = |s: &Shared| (0..NODES).any(|n| s.up[n].is_none() && !s.gone[n]);
        while starting(&w.lock()) {
            assert!(
                w.now() < EPOCH_MS + 60_000,
                "seed {seed}: a node does not start"
            );
            step().await;
        }
        let until = w.now() + RUN_MS;
        let callers: Vec<_> = (0..CALLERS)
            .map(|_| spawn_local(caller(Arc::clone(&w), until)))
            .collect();
        faults_until(&w, &handle, &mut rng, &cuts, bucket.id(), until).await;
        // A quiet end: every caller has its answer or gave up, and what was under way landed.
        bucket::calm(true);
        for c in callers {
            c.await.unwrap();
        }
        sleep(Duration::from_millis(3_000)).await;
        // An alarm or a call may have put its answer in a gate just now. It has the time that
        // every answer has, and no more.
        let last = w.now() + SETTLE_MS + SLACK_MS;
        let held = |s: &Shared| s.held_now.iter().any(|n| *n > 0);
        while w.now() < last && held(&w.lock()) {
            step().await;
        }
        judge(&w);
        let mut s = w.lock();
        Outcome {
            violations: std::mem::take(&mut s.violations),
            notes: std::mem::take(&mut s.notes),
            counts: std::mem::take(&mut s.counts),
        }
    })
}

/// The faults of a run, then their end.
async fn faults_until(
    w: &Arc<World>,
    handle: &Handle,
    rng: &mut Rng,
    cuts: &[Arc<AtomicBool>],
    bucket: NodeId,
    until: u64,
) {
    let net = NetSim::current();
    let ids = w.lock().ids.clone();
    let mut back: Vec<(usize, u64)> = Vec::new();
    let mut uncut: Vec<(usize, u64)> = Vec::new();
    let mut unclog: Vec<(usize, u64)> = Vec::new();
    // A move, a sleep or a stop that waits for a full gate.
    let mut when_full: Option<u64> = None;
    let mut now = w.now();
    while now < until || !(back.is_empty() && uncut.is_empty() && unclog.is_empty()) {
        sleep(Duration::from_millis(5)).await;
        now = w.now();
        for i in 0..NODES {
            // Whatever ended it, its supervisor starts it again.
            if std::mem::take(&mut w.lock().gone[i]) {
                back.push((i, now + 200 + rng.below(800)));
            }
        }
        back.retain(|(i, at)| {
            if *at <= now {
                handle.restart(ids[*i]);
            }
            *at > now
        });
        for (i, at) in &uncut {
            if *at <= now {
                cuts[*i].store(false, Ordering::SeqCst);
            }
        }
        uncut.retain(|(_, at)| *at > now);
        for (i, at) in &unclog {
            if *at <= now {
                net.unclog_link(ids[*i], bucket);
                net.unclog_link(bucket, ids[*i]);
            }
        }
        unclog.retain(|(_, at)| *at > now);
        if now >= until {
            w.lock().aim = None;
            continue;
        }
        let i = usize::try_from(rng.below(NODES as u64)).unwrap();
        if let Some(what) = when_full {
            let mut s = w.lock();
            let full = (0..ACTORS).find(|a| s.held_now[*a] + 1 >= MAX_HELD);
            if let Some((a, n)) = full.and_then(|a| Some((a, s.resident[a]?))) {
                match what {
                    0 => s.inbox[n][a].push_front(Item::Do(Control::Move)),
                    1 => s.inbox[n][a].push_front(Item::Do(Control::Sleep)),
                    _ => s.stop[n] = s.up[n].is_some(),
                }
                when_full = None;
            }
        } else if rng.below(120) == 0 {
            when_full = Some(rng.below(3));
        }
        if w.healthy {
            continue;
        }
        if w.lock().aim.is_none() && rng.below(60) == 0 {
            let phase = PHASES[usize::try_from(rng.below(5)).unwrap()];
            w.lock().aim = Some(match rng.below(7) {
                0 | 1 => Aim::Kill(phase),
                2 | 3 => Aim::End(phase),
                4 => Aim::EndBeside(Side::Before),
                5 => Aim::EndBeside(Side::Same),
                _ => Aim::EndBeside(Side::After),
            });
        }
        if w.lock().in_a_row.is_none() && rng.below(500) == 0 {
            let actor = usize::try_from(rng.below(ACTORS as u64)).unwrap();
            w.lock().in_a_row = Some((actor, 0));
        }
        match rng.below(800) {
            0 if w.up(i).is_some() => {
                w.down(i);
                handle.kill(ids[i]);
            }
            1..=3 if !uncut.iter().any(|(n, _)| *n == i) => {
                cuts[i].store(true, Ordering::SeqCst);
                uncut.push((i, now + 300 + rng.below(1_300)));
            }
            4 if !unclog.iter().any(|(n, _)| *n == i) => {
                net.clog_link(ids[i], bucket);
                net.clog_link(bucket, ids[i]);
                unclog.push((i, now + 200 + rng.below(3_000)));
            }
            _ => {}
        }
    }
    let mut s = w.lock();
    (s.aim, s.in_a_row) = (None, None);
}

/// The checks that need the whole run.
fn judge(w: &World) {
    let objects: Vec<(String, String)> = w
        .store
        .lock()
        .unwrap()
        .iter()
        .map(|(k, (b, _))| (k.clone(), String::from_utf8_lossy(b).into_owned()))
        .collect();
    let told = std::mem::take(&mut w.lock().told);
    for actor in 0..ACTORS {
        let (_, last) = match restore(actor, &objects) {
            Ok(restored) => restored,
            Err(v) => {
                w.found(v, || format!("actor {actor}, at the end"));
                continue;
            }
        };
        let mut told: Vec<&Told> = told.iter().filter(|t| t.actor == actor).collect();
        // 1.
        for t in &told {
            if !is_prefix(&t.rows, &last) {
                w.found(Violation::ToldAndLost, || {
                    format!(
                        "actor {actor}: {} of {} rows, told at {}",
                        t.how,
                        t.rows.len(),
                        t.told
                    )
                });
            }
        }
        // 2. Of two lists one continues the other (it is enough to ask neighbours by length) ...
        told.sort_by_key(|t| t.rows.len());
        for pair in told.windows(2) {
            if !is_prefix(&pair[0].rows, &pair[1].rows) {
                w.found(Violation::NoOrder, || {
                    format!(
                        "actor {actor}: told two histories, at {} and {}",
                        pair[0].told, pair[1].told
                    )
                });
            }
        }
        // ... and what was asked after somebody was told is no older than that.
        let mut by_told = told.clone();
        by_told.sort_by_key(|t| t.told);
        told.sort_by_key(|t| t.asked);
        let (mut newest, mut next) = (0, 0);
        for t in told {
            while next < by_told.len() && by_told[next].told < t.asked {
                newest = newest.max(by_told[next].rows.len());
                next += 1;
            }
            if t.rows.len() < newest {
                w.found(Violation::NoOrder, || {
                    format!(
                        "actor {actor}: {} of {} rows, asked at {} after {newest} were told",
                        t.how,
                        t.rows.len(),
                        t.asked
                    )
                });
            }
        }
        let mut seen = BTreeSet::new();
        if let Some(twice) = last.iter().find(|r| !seen.insert(r.id)) {
            w.found(Violation::RanTwice, || {
                format!("actor {actor}: row {}", twice.id)
            });
        }
        if let Some(e) = alarm(&last) {
            let listed = objects.iter().any(|(k, _)| {
                k.strip_prefix(&entries(actor))
                    .and_then(alarm_index::parse_listed)
                    .is_some_and(|l| l.entry.at == e.at)
            });
            if !listed {
                w.found(Violation::AlarmNotListed, || {
                    format!("actor {actor}: due {}", e.at)
                });
            }
        }
    }
    let mut s = w.lock();
    let s = &mut *s;
    for n in 0..NODES {
        for a in 0..ACTORS {
            if s.up[n].is_some() && s.resident[a] == Some(n) && s.held_now[a] > 0 {
                s.violations.insert(Violation::NotSettled);
                s.notes.push(format!(
                    "actor {a}: {} answers held for ever",
                    s.held_now[a]
                ));
            }
        }
    }
    let known: BTreeSet<&str> = objects.iter().map(|(k, _)| k.as_str()).collect();
    let landed = s.under_way.iter().filter(|k| known.contains(k.as_str()));
    let landed = u64::try_from(landed.count()).unwrap();
    s.counts
        .add("2: retaken on the node, old upload under way", landed);
    for (hold, at, below, above) in &s.answered {
        let Some(end) = s.ends.get(hold) else {
            continue;
        };
        let side = match at.cmp(end) {
            std::cmp::Ordering::Less if end - at <= 3 => "before",
            std::cmp::Ordering::Equal => "same step",
            std::cmp::Ordering::Greater => "after",
            std::cmp::Ordering::Less => continue,
        };
        for (what, yes) in [
            ("one held", below + above == 1),
            ("several held", below + above > 1),
            ("below", *below > 0),
            ("above", *above > 0),
        ] {
            s.counts
                .add(format!("1: upload ends {side}, {what}"), u64::from(yes));
        }
    }
}

/// Runs the protocol as designed on every seed: no check fails, and every order occurred.
pub(crate) fn safe(rule: Switch) -> Counts {
    let mut counts = Counts::default();
    for seed in 0..wasmkeep_sim::seeds() {
        let o = run(seed, rule);
        assert!(
            o.violations.is_empty(),
            "seed {seed}: {:?}\n{}",
            o.violations,
            o.notes.join("\n")
        );
        counts.join(&o.counts);
    }
    counts
}

/// Runs a broken rule until the named check finds it.
pub(crate) fn caught(rule: Switch, by: Violation) {
    let seeds = wasmkeep_sim::seeds();
    let mut others = BTreeSet::new();
    for seed in 0..seeds {
        let o = run(seed, rule);
        if o.violations.contains(&by) {
            println!("{rule:?}: {by:?} at seed {seed}, with {:?}", o.violations);
            return;
        }
        others.extend(o.violations);
    }
    panic!("{rule:?}: not found by {by:?} in {seeds} seeds (others: {others:?})");
}
