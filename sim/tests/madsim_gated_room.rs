//! ADR 0067, amendment "Room for held answers": a bound on what the gates
//! of one process hold, and an order of waits in which nothing waits for
//! good. Run with RUSTFLAGS='--cfg madsim' WASMKEEP_SIM_SEEDS=200 cargo test
//! -p wasmkeep-sim --locked --test madsim_gated_room --target-dir target/madsim.
//!
//! **A model of the rule, not of the code.** It has its own room, its own
//! actors and its own bucket, written from the amendment; nothing of the
//! server is linked into it. A green run says that the rule holds under the
//! orders it tries, not that the server follows the rule.
//!
//! One process, twelve actors of a gated class. Sizes are in units (think of
//! a kibibyte), and small, so that the room is full most of the time.
//!
//! What it has: requests that read, write, flush, trap, delete their actor,
//! run long, call one actor or several; alarms and drains, which answer
//! nobody; callers that read at once, slowly, through another node, stop
//! reading, or leave; a bucket that stops for a minute and comes back.
//!
//! What it checks, at every step:
//! - **the bound**: what the carriers hold in truth (counted apart from
//!   the room's own books) never passes the process's room, and no answer
//!   holds more than it has room for;
//! - **no answer before its write**: a piece is handed over only once the
//!   bucket has its commit, or its actor's reset;
//! - **everything ends**: once the callers stop asking, every request has
//!   its outcome and the room is empty. Nothing in the model gives up
//!   after a time, but a body whose reader takes nothing for 30 s, which is
//!   the rule's own. So an order that stands still is found as one.
//!
//! What it leaves out: a failed upload and a hold that ends (every held
//! answer fails at once and its room comes back, `madsim_gated` has them);
//! transactions; an event cut by its time limit; two chains of calls that
//! cross (A calls B while B calls A, in two chains: that ends at the
//! caller's deadline in every mode, so calls go from a lower actor to a
//! higher one here, and a call back into the chain is refused as the
//! server refuses it).

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use madsim::task::spawn_local;
use madsim::time::{Instant, sleep};
use wasmkeep_sim::rng::Rng;

const ACTORS: usize = 12;
const CALLERS: usize = 30;
/// What the gates of the process hold at most.
const PROCESS: u64 = 40;
/// What one actor's gate holds at most, and how many answers.
const ACTOR: u64 = 24;
const ANSWERS: usize = 6;
/// What an event has before it starts, and while it runs: room for a small
/// answer, or for the host's words if it fails. It gives it back where it
/// calls another actor, and takes one again where it answers.
const PLACE: u64 = 4;
/// The largest head. Larger than a place.
const HEAD: u64 = 7;
/// One frame of a body, and what a body may have in the gate.
const FRAME: u64 = 2;
const BODY: u64 = 8;
/// The host's words for an event that failed.
const WORDS: u64 = 1;
/// How long a backlog that may go waits for its reader.
const READER: Duration = Duration::from_secs(30);
/// How long the callers ask, and when a run that has not ended stands still.
const ASKING: Duration = Duration::from_secs(15);
const HORIZON: Duration = Duration::from_secs(3_600);

/// The rule, or one way to get it wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    Chosen,
    /// As built in 0.32: nothing is reserved. An answer is counted when it
    /// is there, and the actor's next event waits while a limit is reached.
    /// An event that deletes its actor does not wait.
    LookedAtAfterwards,
    /// The wait for room stands at the event's end, before the reset of an
    /// event that deleted its actor.
    DeleteWaitsBeforeItsReset,
    /// An event keeps its place while it waits for the actor it called.
    CallKeepsItsPlace,
    /// A head larger than its place waits for the difference, and keeps
    /// the place meanwhile.
    GrowthKeepsItsPlace,
    /// A body that may go waits for its reader without end.
    ReaderWithoutEnd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Violation {
    /// The carriers hold more than the process's room.
    OverTheBound,
    /// An answer holds more than it has room for.
    NotCounted,
    /// Room was waited for by somebody that held some.
    HoldsAndWaits,
    /// A piece left before the bucket had what it rests on.
    ToldEarly,
    /// Something had not ended an hour after the callers stopped.
    Standstill,
    /// Everything ended, and the room is not empty.
    Leaked,
}

/// What the callers ask for, in percent; the rest are plain writes.
#[derive(Debug, Clone, Copy)]
struct Mix {
    reads: u64,
    calls: u64,
    deletes: u64,
    traps: u64,
    long: u64,
    /// Heads of 5 to 7 only, and bodies of 3 frames at least.
    large: bool,
    /// No bodies.
    bare: bool,
    /// Readers that stop reading, in percent of the callers.
    stuck: u64,
}

const DRAWN: Mix = Mix {
    reads: 12,
    calls: 22,
    deletes: 12,
    traps: 5,
    long: 2,
    large: false,
    bare: false,
    stuck: 6,
};
const DELETES: Mix = Mix {
    reads: 0,
    calls: 0,
    deletes: 85,
    traps: 0,
    long: 0,
    large: true,
    bare: true,
    stuck: 0,
};
const CALLS: Mix = Mix {
    reads: 0,
    calls: 90,
    deletes: 0,
    traps: 0,
    long: 0,
    large: false,
    bare: false,
    stuck: 0,
};
const LARGE: Mix = Mix {
    reads: 30,
    calls: 0,
    deletes: 0,
    traps: 0,
    long: 0,
    large: true,
    bare: false,
    stuck: 0,
};
const STUCK: Mix = Mix {
    reads: 30,
    calls: 0,
    deletes: 0,
    traps: 0,
    long: 0,
    large: true,
    bare: false,
    stuck: 60,
};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    Read,
    Write,
    /// A write, and a `flush` before the answer.
    Flush,
    /// Runs for up to a minute before it answers: a request whose body
    /// stopped on its way.
    Long,
    Delete,
    Trap,
    /// A call to each of these, at once.
    Call(Vec<usize>),
    /// A call to an actor that waits in this chain.
    Back,
    /// No caller, no answer.
    Alarm,
    /// A flush between two events, as a sleep, a drain and a move make.
    Drain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    /// Takes each piece when it may go: a client on a good line, and an
    /// actor that called.
    AtOnce,
    /// Through another node: a few milliseconds for each frame.
    Forwarded,
    Slow,
    /// Takes the head, and this many frames, then nothing more.
    Stops(u32),
    /// Is gone after this many milliseconds.
    Leaves(u64),
    Nobody,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Whole,
    /// The host's words for an event that failed.
    Failed,
    BrokenOff,
    Left,
}

/// A caller's side of one request.
struct Conn {
    reader: Reader,
    left: Cell<bool>,
    head: Cell<bool>,
    /// The reader asks for the next frame.
    wants: Cell<bool>,
    taken: Cell<u32>,
    end: Cell<Option<End>>,
}

struct Ask {
    kind: Kind,
    conn: Rc<Conn>,
    /// The actors that wait for this event, the first caller first.
    chain: Vec<usize>,
    /// One of several calls made at once.
    many: bool,
}

/// Where a piece stands in its actor's writes.
#[derive(Debug, Clone, Copy)]
enum At {
    Commit(u64),
    /// After the event asked for the delete: the reset of that number.
    Reset(u64),
}

struct Piece {
    units: u64,
    at: At,
    head: bool,
}

/// One event's answer: its room, and what its carrier holds.
struct Answer {
    actor: usize,
    conn: Rc<Conn>,
    /// Room it has in the gate.
    room: Cell<u64>,
    /// What its carrier holds in truth, and how much of that is body.
    held: Cell<u64>,
    body: Cell<u64>,
    pieces: RefCell<VecDeque<Piece>>,
    /// Its event runs, and does not wait for another actor.
    runs: Cell<bool>,
    ended: Cell<bool>,
    /// Dropped: the caller left, or the body broke off.
    gone: Cell<bool>,
    counted: Cell<bool>,
    failed: Cell<bool>,
}

impl Answer {
    fn new(actor: usize, conn: &Rc<Conn>) -> Self {
        Self {
            actor,
            conn: Rc::clone(conn),
            room: Cell::new(0),
            held: Cell::new(0),
            body: Cell::new(0),
            pieces: RefCell::new(VecDeque::new()),
            runs: Cell::new(true),
            ended: Cell::new(false),
            gone: Cell::new(false),
            counted: Cell::new(false),
            failed: Cell::new(false),
        }
    }
}

#[derive(Default)]
struct Actor {
    inbox: RefCell<VecDeque<Ask>>,
    busy: Cell<bool>,
    written: Cell<u64>,
    marked: Cell<u64>,
    durable: Cell<u64>,
    deletes: Cell<u64>,
    resets: Cell<u64>,
    /// Where its event stands, for the note of a run that stood still.
    stands: Cell<&'static str>,
}

impl Actor {
    fn open(&self, at: At) -> bool {
        match at {
            At::Commit(n) => self.durable.get() >= n,
            At::Reset(n) => self.resets.get() >= n,
        }
    }

    fn commit(&self) {
        self.written.set(self.written.get() + 1);
    }

    /// A boundary where the database stands: its upload may begin.
    fn mark(&self, w: &World) {
        self.marked.set(self.written.get());
        w.moved();
    }
}

struct World {
    rule: Rule,
    mix: Mix,
    start: Instant,
    rng: RefCell<Rng>,
    actors: Vec<Actor>,
    /// The room's books: of the process, of each actor, and who waits for
    /// the process's, in the order they asked.
    used: Cell<u64>,
    by_actor: RefCell<Vec<u64>>,
    answers: RefCell<Vec<usize>>,
    line: RefCell<VecDeque<u64>>,
    tickets: Cell<u64>,
    /// What the carriers hold in truth.
    memory: Cell<u64>,
    peak: Cell<u64>,
    stopped: Cell<bool>,
    long_running: Cell<u64>,
    deletes_held: Cell<u64>,
    /// Requests without an outcome, carriers and tasks that live.
    open: Cell<u64>,
    carriers: Cell<u64>,
    tasks: Cell<u64>,
    over: Cell<bool>,
    wakers: RefCell<Vec<Waker>>,
    moves: Cell<u64>,
    counts: RefCell<BTreeMap<&'static str, u64>>,
    violations: RefCell<BTreeSet<Violation>>,
    notes: RefCell<Vec<String>>,
}

type W = Rc<World>;

impl World {
    fn ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap()
    }

    fn below(&self, n: u64) -> u64 {
        self.rng.borrow_mut().below(n)
    }

    fn between(&self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    fn chance(&self, percent: u64) -> bool {
        self.rng.borrow_mut().chance(percent)
    }

    fn count(&self, what: &'static str) {
        *self.counts.borrow_mut().entry(what).or_default() += 1;
    }

    fn found(&self, v: Violation, note: impl FnOnce() -> String) {
        if self.violations.borrow_mut().insert(v) {
            let note = format!("{} ms: {v:?}: {}", self.ms(), note());
            self.notes.borrow_mut().push(note);
        }
    }

    /// Something changed: whoever waits looks again.
    fn moved(&self) {
        self.moves.set(self.moves.get() + 1);
        for waker in self.wakers.take() {
            waker.wake();
        }
    }

    /// Waits until `ready`. `None`: the run is over.
    async fn until(&self, mut ready: impl FnMut() -> bool) -> Option<()> {
        std::future::poll_fn(|cx| {
            if self.over.get() {
                return Poll::Ready(None);
            }
            if ready() {
                return Poll::Ready(Some(()));
            }
            self.wakers.borrow_mut().push(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Waits until something changed.
    async fn change(&self) -> Option<()> {
        let seen = self.moves.get();
        self.until(|| self.moves.get() != seen).await
    }

    async fn pause(&self, ms: u64) -> Option<()> {
        sleep(Duration::from_millis(ms)).await;
        (!self.over.get()).then_some(())
    }

    fn spawn(self: &Rc<Self>, task: impl Future<Output = Option<()>> + 'static) {
        self.tasks.set(self.tasks.get() + 1);
        let w = Rc::clone(self);
        spawn_local(async move {
            let _ = task.await;
            w.tasks.set(w.tasks.get() - 1);
        });
    }

    /// Wakes whoever waits, after `after`: for a wait that ends with time.
    fn wake_after(self: &Rc<Self>, after: Duration) {
        let w = Rc::clone(self);
        self.spawn(async move {
            sleep(after).await;
            w.moved();
            Some(())
        });
    }

    fn reserves(&self) -> bool {
        self.rule != Rule::LookedAtAfterwards
    }

    /// Whether no event could take a place now.
    fn full(&self) -> bool {
        self.used.get() + PLACE > PROCESS
    }

    /// Room for `units` more, for `answer`: waits for it, first in its
    /// actor's gate, then in the process's, in the order asked. Says whether
    /// it waited.
    async fn place(&self, answer: &Answer, units: u64) -> Option<bool> {
        let a = answer.actor;
        if answer.room.get() > 0 && self.rule != Rule::GrowthKeepsItsPlace {
            self.found(Violation::HoldsAndWaits, || {
                format!("actor {a} asks for {units} and has {}", answer.room.get())
            });
        }
        let mut waited = false;
        let own = || {
            self.by_actor.borrow()[a] + units <= ACTOR
                && (answer.counted.get() || self.answers.borrow()[a] < ANSWERS)
        };
        if !own() {
            waited = true;
            self.count("an event waited for its actor's own room");
            self.until(own).await?;
        }
        self.by_actor.borrow_mut()[a] += units;
        if !answer.counted.replace(true) {
            self.answers.borrow_mut()[a] += 1;
        }
        let ticket = self.tickets.get();
        self.tickets.set(ticket + 1);
        self.line.borrow_mut().push_back(ticket);
        let mine =
            || self.line.borrow().front() == Some(&ticket) && self.used.get() + units <= PROCESS;
        if !mine() {
            waited = true;
            if self.stopped.get() {
                self.count("an event waited for room while the bucket stood still");
            }
            if self.long_running.get() > 0 {
                self.count("an event waited for room while a long event kept its place");
            }
            if self.deletes_held.get() > 0 {
                self.count("an event waited for room while a delete's answer waited for its reset");
            }
            if self.until(mine).await.is_none() {
                self.line.borrow_mut().retain(|t| *t != ticket);
                return None;
            }
        }
        self.line.borrow_mut().pop_front();
        self.used.set(self.used.get() + units);
        answer.room.set(answer.room.get() + units);
        if self.used.get() == PROCESS {
            self.count("the process's room was full to the last unit");
        }
        self.moved();
        Some(waited)
    }

    /// `units` more for `answer` if they are free now, and nobody waits.
    fn grow(&self, answer: &Answer, units: u64) -> bool {
        let a = answer.actor;
        let free = self.line.borrow().is_empty()
            && self.by_actor.borrow()[a] + units <= ACTOR
            && self.used.get() + units <= PROCESS;
        if free {
            self.take_unasked(answer, units);
        }
        free
    }

    /// Counts `units` for `answer` without looking.
    fn take_unasked(&self, answer: &Answer, units: u64) {
        let a = answer.actor;
        self.by_actor.borrow_mut()[a] += units;
        self.used.set(self.used.get() + units);
        answer.room.set(answer.room.get() + units);
        if !answer.counted.replace(true) {
            self.answers.borrow_mut()[a] += 1;
        }
    }

    fn give(&self, answer: &Answer, units: u64) {
        if units == 0 {
            return;
        }
        let a = answer.actor;
        self.by_actor.borrow_mut()[a] -= units;
        self.used.set(self.used.get() - units);
        answer.room.set(answer.room.get() - units);
        self.moved();
    }

    /// Gives back what `answer` has and does not need: while its event runs
    /// it keeps a place at least, afterwards what its carrier holds.
    fn settle(&self, answer: &Answer) {
        let keeps = if answer.gone.get() {
            0
        } else if self.reserves() && answer.runs.get() {
            answer.held.get().max(PLACE)
        } else {
            answer.held.get()
        };
        self.give(answer, answer.room.get().saturating_sub(keeps));
    }

    /// The carrier takes a piece from the guest.
    fn taken(&self, answer: &Answer, units: u64, at: At, head: bool) {
        if !self.reserves() {
            self.take_unasked(answer, units);
        }
        answer.held.set(answer.held.get() + units);
        if !head {
            answer.body.set(answer.body.get() + units);
        }
        answer
            .pieces
            .borrow_mut()
            .push_back(Piece { units, at, head });
        self.memory.set(self.memory.get() + units);
        self.peak.set(self.peak.get().max(self.memory.get()));
        if self.memory.get() > PROCESS {
            self.found(Violation::OverTheBound, || {
                format!("{} held, the room is {PROCESS}", self.memory.get())
            });
        }
        if answer.held.get() > answer.room.get() {
            self.found(Violation::NotCounted, || {
                format!(
                    "actor {}: {} held in a room of {}",
                    answer.actor,
                    answer.held.get(),
                    answer.room.get()
                )
            });
        }
        self.moved();
    }

    /// The answer is over, whole or not: what it held and its room go.
    fn let_go(&self, answer: &Answer) {
        answer.gone.set(true);
        self.memory.set(self.memory.get() - answer.held.get());
        answer.held.set(0);
        answer.body.set(0);
        answer.pieces.borrow_mut().clear();
        self.give(answer, answer.room.get());
        if answer.counted.replace(false) {
            self.answers.borrow_mut()[answer.actor] -= 1;
        }
        self.moved();
    }

    fn finish(&self, conn: &Conn, end: End) {
        if conn.end.get().is_none() {
            conn.end.set(Some(end));
            self.open.set(self.open.get() - 1);
            self.moved();
        }
    }

    fn ask(self: &Rc<Self>, to: usize, kind: Kind, reader: Reader, chain: Vec<usize>) -> Rc<Conn> {
        let conn = Rc::new(Conn {
            reader,
            left: Cell::new(false),
            head: Cell::new(false),
            wants: Cell::new(false),
            taken: Cell::new(0),
            end: Cell::new(None),
        });
        self.open.set(self.open.get() + 1);
        if !matches!(reader, Reader::AtOnce | Reader::Nobody) {
            self.spawn(reads(Rc::clone(self), Rc::clone(&conn)));
        }
        self.actors[to].inbox.borrow_mut().push_back(Ask {
            kind,
            conn: Rc::clone(&conn),
            chain,
            many: false,
        });
        self.moved();
        conn
    }

    /// What an event does: drawn for a caller outside, or for an actor
    /// that is called (`chain`).
    fn draws(&self, actor: usize, chain: &[usize]) -> Kind {
        let mix = self.mix;
        let n = self.below(100);
        let mut upto = mix.reads;
        if n < upto {
            return Kind::Read;
        }
        upto += mix.calls;
        if n < upto {
            if !chain.is_empty() && self.chance(25) {
                return Kind::Back;
            }
            let higher = ACTORS - 1 - actor;
            if higher == 0 || chain.len() >= 2 {
                return Kind::Write;
            }
            let several = if self.chance(30) { 3 } else { 1 };
            let mut to = BTreeSet::new();
            for _ in 0..several {
                to.insert(actor + 1 + usize::try_from(self.below(higher as u64)).unwrap());
            }
            return Kind::Call(to.into_iter().collect());
        }
        upto += mix.deletes;
        if n < upto {
            return Kind::Delete;
        }
        upto += mix.traps;
        if n < upto {
            return Kind::Trap;
        }
        upto += mix.long;
        if n < upto {
            return Kind::Long;
        }
        if self.chance(15) {
            Kind::Flush
        } else {
            Kind::Write
        }
    }
}

/// A caller that does not take each piece at once.
async fn reads(w: W, conn: Rc<Conn>) -> Option<()> {
    if let Reader::Leaves(ms) = conn.reader {
        w.pause(ms).await?;
        if conn.end.get().is_none() {
            conn.left.set(true);
            w.finish(&conn, End::Left);
        }
        return Some(());
    }
    w.until(|| conn.head.get() || conn.end.get().is_some())
        .await?;
    loop {
        if conn.end.get().is_some() {
            return Some(());
        }
        match conn.reader {
            Reader::Forwarded => w.pause(w.between(2, 30)).await?,
            Reader::Slow => w.pause(w.between(500, 4_000)).await?,
            Reader::Stops(after) if conn.taken.get() >= after => {
                return w.until(|| conn.end.get().is_some()).await;
            }
            _ => w.pause(w.between(5, 200)).await?,
        }
        conn.wants.set(true);
        w.moved();
        w.until(|| !conn.wants.get() || conn.end.get().is_some())
            .await?;
    }
}

/// The task that carries one answer to its caller: each piece once the
/// bucket has what it rests on, in order.
async fn carries(w: W, answer: Rc<Answer>) -> Option<()> {
    let done = carried(&w, &answer).await;
    w.carriers.set(w.carriers.get() - 1);
    w.moved();
    done
}

async fn carried(w: &W, answer: &Answer) -> Option<()> {
    let conn = &answer.conn;
    let actor = &w.actors[answer.actor];
    // Since when the backlog may go and waits for its reader.
    let mut since: Option<Instant> = None;
    loop {
        if answer.gone.get() {
            return Some(());
        }
        if conn.left.get() {
            if answer.held.get() > 0 {
                w.count("a caller left with its answer held: its room came back");
            }
            w.let_go(answer);
            return Some(());
        }
        let front = answer
            .pieces
            .borrow()
            .front()
            .map(|p| (p.units, p.at, p.head));
        let Some((units, at, head)) = front else {
            if answer.ended.get() {
                let end = if answer.failed.get() {
                    End::Failed
                } else {
                    End::Whole
                };
                if end == End::Whole && conn.reader == Reader::Slow && conn.taken.get() > 0 {
                    w.count("a slow reader took a whole body");
                }
                if end == End::Whole && conn.reader == Reader::Forwarded && conn.taken.get() > 0 {
                    w.count("a caller on another node took a body frame by frame");
                }
                w.let_go(answer);
                w.finish(conn, end);
                return Some(());
            }
            since = None;
            w.change().await?;
            continue;
        };
        if !actor.open(at) {
            since = None;
            w.change().await?;
            continue;
        }
        if head || conn.reader == Reader::AtOnce || conn.wants.get() {
            if !actor.open(at) {
                w.found(Violation::ToldEarly, || {
                    format!("{at:?} of {}", answer.actor)
                });
            }
            answer.pieces.borrow_mut().pop_front();
            answer.held.set(answer.held.get() - units);
            w.memory.set(w.memory.get() - units);
            if head {
                conn.head.set(true);
            } else {
                answer.body.set(answer.body.get() - units);
                conn.taken.set(conn.taken.get() + 1);
                conn.wants.set(false);
            }
            // It took something: its time starts again.
            since = None;
            w.settle(answer);
            w.moved();
            continue;
        }
        let waits = *since.get_or_insert_with(|| {
            w.wake_after(READER);
            Instant::now()
        });
        if w.rule != Rule::ReaderWithoutEnd && waits.elapsed() >= READER {
            w.count("a reader left a body for 30 s: it broke off, and its room came back");
            w.let_go(answer);
            w.finish(conn, End::BrokenOff);
            return Some(());
        }
        if !w.line.borrow().is_empty() {
            w.count("a reader held room that others waited for");
        }
        w.change().await?;
    }
}

fn carry(w: &W, answer: &Rc<Answer>) {
    w.carriers.set(w.carriers.get() + 1);
    w.spawn(carries(Rc::clone(w), Rc::clone(answer)));
}

/// An actor's mailbox: one event at a time.
async fn runs(w: W, a: usize) -> Option<()> {
    let actor = &w.actors[a];
    loop {
        w.until(|| !actor.inbox.borrow().is_empty()).await?;
        let ask = actor.inbox.borrow_mut().pop_front().unwrap();
        actor.busy.set(true);
        let done = event(&w, a, ask).await;
        actor.busy.set(false);
        w.moved();
        done?;
    }
}

async fn event(w: &W, a: usize, ask: Ask) -> Option<()> {
    let actor = &w.actors[a];
    let conn = ask.conn;
    match ask.kind {
        Kind::Alarm => {
            if w.full() {
                w.count("an alarm ran while the room was full: it answers nobody");
            }
            w.pause(w.between(1, 10)).await?;
            actor.commit();
            actor.mark(w);
            w.finish(&conn, End::Whole);
            return Some(());
        }
        Kind::Drain => {
            if w.answers.borrow()[a] > 0 {
                w.count("a drain found answers held");
            }
            actor.mark(w);
            let to = actor.marked.get();
            w.until(|| actor.durable.get() >= to).await?;
            w.finish(&conn, End::Whole);
            return Some(());
        }
        _ => {}
    }
    if conn.left.get() {
        w.count("a caller left before its event ran");
        return Some(());
    }
    let answer = Rc::new(Answer::new(a, &conn));
    // 1. A place, before anything of the event runs.
    actor.stands.set("waits for its place");
    if w.reserves() && w.place(&answer, PLACE).await? {
        w.count("an event waited for its place before it started");
        if !ask.chain.is_empty() {
            w.count("a called actor waited for a place while its caller waited for it");
        }
        if ask.many {
            w.count("one of several calls made at once waited for a place");
        }
    }
    // 2. The event.
    actor.stands.set("runs");
    let long = ask.kind == Kind::Long;
    if long {
        w.long_running.set(w.long_running.get() + 1);
        w.pause(w.between(5_000, 60_000)).await?;
        w.long_running.set(w.long_running.get() - 1);
    } else {
        w.pause(w.between(1, 20)).await?;
    }
    if ask.kind != Kind::Read {
        actor.commit();
    }
    let mut at = At::Commit(actor.written.get());
    match &ask.kind {
        Kind::Flush => {
            if w.answers.borrow()[a] > 1 {
                w.count("a flush inside an event while its actor held answers");
            }
            actor.mark(w);
            let to = actor.marked.get();
            w.until(|| actor.durable.get() >= to).await?;
        }
        Kind::Delete => {
            actor.deletes.set(actor.deletes.get() + 1);
            at = At::Reset(actor.deletes.get());
        }
        Kind::Back => {
            // An actor that waits in this chain cannot be called: refused
            // before anything leaves.
            w.count("a call back into its own chain was refused");
        }
        Kind::Call(to) => {
            // A flush in front of the call, as every way out has.
            actor.stands.set("waits for the actors it called");
            actor.mark(w);
            let flushed = actor.marked.get();
            w.until(|| actor.durable.get() >= flushed).await?;
            if w.reserves() && w.rule != Rule::CallKeepsItsPlace {
                answer.runs.set(false);
                w.give(&answer, answer.room.get());
            }
            let mut chain = ask.chain.clone();
            chain.push(a);
            let mut asked = Vec::new();
            for target in to {
                let kind = w.draws(*target, &chain);
                let called = w.ask(*target, kind, Reader::AtOnce, chain.clone());
                if to.len() > 1
                    && let Some(last) = w.actors[*target].inbox.borrow_mut().back_mut()
                {
                    last.many = true;
                }
                asked.push(called);
            }
            w.until(|| asked.iter().all(|c| c.end.get().is_some()))
                .await?;
            // It runs on without a place: it takes one again where it
            // answers.
            answer.runs.set(true);
            actor.commit();
            at = At::Commit(actor.written.get());
        }
        _ => {}
    }
    // 3. The answer.
    actor.stands.set("answers");
    let called = matches!(ask.kind, Kind::Call(_));
    if ask.kind == Kind::Trap || (called && w.chance(10)) {
        answer.failed.set(true);
        if w.reserves() && answer.room.get() < WORDS {
            // It had called out, and has no place: the host's words wait
            // for one after the event, which holds none.
            if w.place(&answer, PLACE).await? {
                w.count("the words for an event that failed after its call waited for a place");
            }
        } else if w.full() {
            w.count("the words for an event that failed had their place in a full room");
        }
        actor.mark(w);
        w.taken(&answer, WORDS, at, true);
        carry(w, &answer);
    } else {
        let head = if w.mix.large {
            w.between(5, HEAD)
        } else if w.chance(25) {
            w.between(PLACE + 1, HEAD)
        } else {
            w.between(1, PLACE)
        };
        // Room for the head, and a place at least while the event runs.
        let wants = head.max(PLACE);
        if w.reserves() && answer.room.get() < wants {
            let has = answer.room.get();
            if w.grow(&answer, wants - has) {
                w.count(if has == 0 {
                    "an event that had called took a place again at once"
                } else {
                    "a head larger than its place grew at once"
                });
            } else if w.rule == Rule::GrowthKeepsItsPlace && has > 0 {
                w.place(&answer, wants - has).await?;
            } else {
                w.give(&answer, has);
                w.place(&answer, wants).await?;
                w.count(if has == 0 {
                    "an event that had called waited for room for its answer"
                } else {
                    "a head gave its place back and waited for room"
                });
            }
        }
        actor.mark(w);
        w.taken(&answer, head, at, true);
        carry(w, &answer);
        let frames = if w.mix.bare {
            0
        } else if w.mix.large {
            w.between(3, 6)
        } else if w.chance(40) {
            0
        } else {
            w.between(1, 6)
        };
        for _ in 0..frames {
            w.pause(w.between(1, 4)).await?;
            if matches!(at, At::Commit(_)) && w.chance(30) {
                // A commit after the answer: the frames after it rest on it.
                actor.commit();
                at = At::Commit(actor.written.get());
            }
            if !frame(w, &answer, at).await? {
                break;
            }
            actor.mark(w);
        }
    }
    // 4. The event's end.
    actor.stands.set("ends");
    answer.ended.set(true);
    answer.runs.set(false);
    actor.mark(w);
    w.settle(&answer);
    w.moved();
    let deletes = ask.kind == Kind::Delete;
    match w.rule {
        // As built: a look at what is held, and not for a delete.
        Rule::LookedAtAfterwards if !deletes => {
            w.until(|| {
                w.answers.borrow()[a] < ANSWERS
                    && w.by_actor.borrow()[a] < ACTOR
                    && w.used.get() < PROCESS
            })
            .await?;
        }
        // The next event's place is waited for here, in the line, and a
        // delete's reset comes after it.
        Rule::DeleteWaitsBeforeItsReset => {
            let next = Answer::new(a, &conn);
            next.counted.set(true);
            w.place(&next, PLACE).await?;
            w.give(&next, PLACE);
        }
        _ => {}
    }
    if deletes {
        // The reset: a flush of all before it, then its record. The
        // answer waits for it, and it waits for no room.
        let held = !answer.gone.get() && answer.held.get() > 0;
        if held {
            w.deletes_held.set(w.deletes_held.get() + 1);
        }
        let to = actor.marked.get();
        let reset = async {
            w.until(|| actor.durable.get() >= to).await?;
            w.pause(w.between(5, 100)).await?;
            w.until(|| !w.stopped.get()).await
        }
        .await;
        if held {
            w.deletes_held.set(w.deletes_held.get() - 1);
        }
        reset?;
        actor.resets.set(actor.deletes.get());
        w.moved();
    }
    Some(())
}

/// The guest writes one frame, and the carrier reads it once it has room
/// for it. `false`: the body is over, the write failed.
async fn frame(w: &W, answer: &Answer, at: At) -> Option<bool> {
    let mut stood = false;
    loop {
        if answer.gone.get() {
            return Some(false);
        }
        if !w.reserves() {
            // As built: read on while the body is under its limit.
            if answer.body.get() < BODY {
                break;
            }
        } else {
            let limit = answer.body.get() + FRAME > BODY;
            if !limit && (answer.room.get() - answer.held.get() >= FRAME || w.grow(answer, FRAME)) {
                break;
            }
            if matches!(at, At::Reset(_)) {
                // It waits for the reset, which comes after the event's
                // end, which cannot come while the guest waits in its
                // write: refused at once.
                w.count("a body behind its own delete that found no room was refused at once");
                w.let_go(answer);
                w.finish(&answer.conn, End::BrokenOff);
                return Some(false);
            }
            if !std::mem::replace(&mut stood, true) {
                w.count(if limit {
                    "a body stood at its own limit, the guest in its write"
                } else {
                    "a frame waited for room, the guest in its write"
                });
            }
        }
        w.change().await?;
    }
    w.taken(answer, FRAME, at, false);
    Some(true)
}

/// The upload task of one actor: what is marked goes up, one segment at a
/// time, and the gate opens where it ends.
async fn uploads(w: W, a: usize) -> Option<()> {
    let actor = &w.actors[a];
    loop {
        w.until(|| actor.marked.get() > actor.durable.get()).await?;
        let to = actor.marked.get();
        w.pause(w.between(5, 200)).await?;
        w.until(|| !w.stopped.get()).await?;
        actor.durable.set(to);
        w.moved();
    }
}

/// The bucket stops for a minute, once or twice, and comes back.
async fn bucket(w: W) -> Option<()> {
    for _ in 0..w.between(1, 2) {
        w.pause(w.between(1_000, 12_000)).await?;
        w.stopped.set(true);
        w.pause(60_000).await?;
        w.stopped.set(false);
        w.moved();
    }
    Some(())
}

async fn caller(w: W) -> Option<()> {
    while w.start.elapsed() < ASKING {
        let to = usize::try_from(w.below(ACTORS as u64)).unwrap();
        let conn = match w.below(100) {
            0..=3 => w.ask(to, Kind::Alarm, Reader::Nobody, Vec::new()),
            4..=5 => w.ask(to, Kind::Drain, Reader::Nobody, Vec::new()),
            _ => {
                let n = w.below(100);
                let reader = if n < w.mix.stuck {
                    Reader::Stops(u32::try_from(w.below(3)).unwrap())
                } else if n < w.mix.stuck + 8 {
                    Reader::Leaves(w.between(0, 400))
                } else if n < w.mix.stuck + 20 {
                    Reader::Slow
                } else if n < w.mix.stuck + 35 {
                    Reader::Forwarded
                } else {
                    Reader::AtOnce
                };
                w.ask(to, w.draws(to, &[]), reader, Vec::new())
            }
        };
        w.until(|| conn.end.get().is_some()).await?;
        w.pause(w.between(0, 300)).await?;
    }
    Some(())
}

struct Outcome {
    violations: BTreeSet<Violation>,
    counts: BTreeMap<&'static str, u64>,
    notes: Vec<String>,
    peak: u64,
}

fn run(seed: u64, rule: Rule, mix: Mix) -> Outcome {
    let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let w: W = Rc::new(World {
            rule,
            mix,
            start: Instant::now(),
            rng: RefCell::new(Rng::new(seed)),
            actors: (0..ACTORS).map(|_| Actor::default()).collect(),
            used: Cell::new(0),
            by_actor: RefCell::new(vec![0; ACTORS]),
            answers: RefCell::new(vec![0; ACTORS]),
            line: RefCell::new(VecDeque::new()),
            tickets: Cell::new(0),
            memory: Cell::new(0),
            peak: Cell::new(0),
            stopped: Cell::new(false),
            long_running: Cell::new(0),
            deletes_held: Cell::new(0),
            open: Cell::new(0),
            carriers: Cell::new(0),
            tasks: Cell::new(0),
            over: Cell::new(false),
            wakers: RefCell::new(Vec::new()),
            moves: Cell::new(0),
            counts: RefCell::new(BTreeMap::new()),
            violations: RefCell::new(BTreeSet::new()),
            notes: RefCell::new(Vec::new()),
        });
        for a in 0..ACTORS {
            w.spawn(runs(Rc::clone(&w), a));
            w.spawn(uploads(Rc::clone(&w), a));
        }
        w.spawn(bucket(Rc::clone(&w)));
        for _ in 0..CALLERS {
            w.spawn(caller(Rc::clone(&w)));
        }
        sleep(ASKING).await;
        let quiet = || {
            w.open.get() == 0
                && w.carriers.get() == 0
                && w.actors
                    .iter()
                    .all(|a| !a.busy.get() && a.inbox.borrow().is_empty())
        };
        while !quiet() && w.start.elapsed() < HORIZON {
            sleep(Duration::from_secs(1)).await;
        }
        if !quiet() {
            w.found(Violation::Standstill, || {
                let stand: Vec<String> = w
                    .actors
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| a.busy.get())
                    .map(|(n, a)| format!("{n} {}", a.stands.get()))
                    .collect();
                format!(
                    "{} requests without an outcome, {} of {PROCESS} taken, {} wait for room, \
                     {} carriers; actors: {}",
                    w.open.get(),
                    w.used.get(),
                    w.line.borrow().len(),
                    w.carriers.get(),
                    stand.join(", ")
                )
            });
        } else if w.used.get() != 0
            || w.memory.get() != 0
            || w.by_actor.borrow().iter().any(|n| *n != 0)
            || w.answers.borrow().iter().any(|n| *n != 0)
        {
            w.found(Violation::Leaked, || {
                format!("{} taken, {} held", w.used.get(), w.memory.get())
            });
        }
        w.over.set(true);
        w.moved();
        while w.tasks.get() != 0 {
            sleep(Duration::from_secs(1)).await;
            w.moved();
        }
        Outcome {
            violations: w.violations.take(),
            counts: w.counts.take(),
            notes: w.notes.take(),
            peak: w.peak.get(),
        }
    })
}

/// The rule holds under `mix` on each of `seeds`. Gives what occurred.
fn holds(mix: Mix, seeds: u64) -> (BTreeMap<&'static str, u64>, u64) {
    let mut counts = BTreeMap::new();
    let mut peak = 0;
    for seed in 0..seeds {
        let o = run(seed, Rule::Chosen, mix);
        assert!(
            o.violations.is_empty(),
            "seed {seed}: {:?}\n{}",
            o.violations,
            o.notes.join("\n")
        );
        for (what, n) in o.counts {
            *counts.entry(what).or_default() += n;
        }
        peak = peak.max(o.peak);
    }
    (counts, peak)
}

/// `rule` is found by `by` under `mix`, where the chosen rule holds.
fn caught(rule: Rule, mix: Mix, by: Violation) {
    let seeds = wasmkeep_sim::seeds();
    let mut others = BTreeSet::new();
    for seed in 0..seeds {
        let o = run(seed, rule, mix);
        if o.violations.contains(&by) {
            println!(
                "{rule:?}: {by:?} at seed {seed} (peak {} of {PROCESS}): {}",
                o.peak,
                o.notes.join("; ")
            );
            return;
        }
        others.extend(o.violations);
    }
    panic!("{rule:?}: not found by {by:?} in {seeds} seeds (others: {others:?})");
}

/// The orders the rule is for. Each must occur, or the run proved less
/// than it says.
const ORDERS: [&str; 27] = [
    "an event waited for its place before it started",
    "an event waited for its actor's own room",
    "a head larger than its place grew at once",
    "a head gave its place back and waited for room",
    "a frame waited for room, the guest in its write",
    "a body stood at its own limit, the guest in its write",
    "an event waited for room while a delete's answer waited for its reset",
    "a body behind its own delete that found no room was refused at once",
    "a called actor waited for a place while its caller waited for it",
    "one of several calls made at once waited for a place",
    "an event that had called took a place again at once",
    "an event that had called waited for room for its answer",
    "the words for an event that failed after its call waited for a place",
    "a call back into its own chain was refused",
    "a slow reader took a whole body",
    "a caller on another node took a body frame by frame",
    "a reader left a body for 30 s: it broke off, and its room came back",
    "a reader held room that others waited for",
    "a caller left with its answer held: its room came back",
    "a caller left before its event ran",
    "an event waited for room while the bucket stood still",
    "an event waited for room while a long event kept its place",
    "a flush inside an event while its actor held answers",
    "a drain found answers held",
    "an alarm ran while the room was full: it answers nobody",
    "the words for an event that failed had their place in a full room",
    "the process's room was full to the last unit",
];

#[test]
fn the_bound_holds_everything_ends_and_every_order_occurs() {
    let (counts, peak) = holds(DRAWN, wasmkeep_sim::seeds());
    println!("peak {peak} of {PROCESS}\n{counts:#?}");
    let missing: Vec<&str> = ORDERS
        .into_iter()
        .filter(|order| !counts.contains_key(order))
        .collect();
    assert_eq!(missing, Vec::<&str>::new(), "{counts:#?}");
    assert_eq!(peak, PROCESS, "the room was never held to its last unit");
}

/// The mixes under which the broken rules are found: the chosen rule holds
/// under each, so what finds them is the rule and not the load. A quarter
/// of the seeds for each of the four.
#[test]
fn the_bound_holds_under_each_load_that_finds_a_broken_rule() {
    for mix in [DELETES, CALLS, LARGE, STUCK] {
        let (_, peak) = holds(mix, wasmkeep_sim::seeds().div_ceil(4));
        println!("{mix:?}: peak {peak} of {PROCESS}");
    }
}

#[test]
fn room_looked_at_only_afterwards() {
    caught(Rule::LookedAtAfterwards, DRAWN, Violation::OverTheBound);
}

#[test]
fn a_delete_that_waits_for_room_before_its_reset() {
    caught(
        Rule::DeleteWaitsBeforeItsReset,
        DELETES,
        Violation::Standstill,
    );
}

#[test]
fn a_call_that_keeps_its_place_while_its_callee_waits_for_one() {
    caught(Rule::CallKeepsItsPlace, CALLS, Violation::Standstill);
}

#[test]
fn a_head_that_keeps_its_place_while_it_waits_for_more() {
    caught(Rule::GrowthKeepsItsPlace, LARGE, Violation::Standstill);
}

#[test]
fn a_reader_that_is_waited_for_without_end() {
    caught(Rule::ReaderWithoutEnd, STUCK, Violation::Standstill);
}
