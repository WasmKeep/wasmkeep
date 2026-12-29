//! ADR 0063, section 8: the three steps by which an app that is there encrypts its files, with
//! what can come between them. There is no way back after the second.
//!
//! The rules are the real ones: the line and its steps (`sealed_state::Current`), what a node
//! does by it (`sealed_state::files::Stand`), what a node knows of it and says in its lease
//! (`standing::Standing`, `SealedState`), and when nobody goes by the step before
//! (`sealed_state::Quiet`). Around them is modelled: the bucket, the clocks, node leases, nodes
//! that hear of a step late or never, that are cut off, stand still, or stop and come back on
//! their old disk; files that are written, deleted and read, links and uploads that take as long as
//! they may; the pass over the files from before; and the operator's commands, request by request,
//! each of which can be slow, stand still for hours, be cut off, or lose its answer. Beside them the
//! whole app is restored, or deleted and created again, and its data key rotated.
//!
//! What must hold:
//!
//! - after the last step no file is in the clear, and at no step is there one that no node opens;
//! - nobody is given the bytes of an encrypted file for the file;
//! - a link that whoever reads the bucket can make opens no encrypted file, and none is stored
//!   as one by it; no link to the bucket is good once a file can be encrypted;
//! - a link that a node gave out is good until it ends.
//!
//! One look and what follows it without a request in between are one moment here: a process that
//! stands still exactly there is not modelled, nor a machine whose clock stands still. What a step
//! asks of the nodes and of the kept secrets key is left out.
//!
//! Each mutant leaves one precaution out, and is caught.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::node_lease::NodeState;
use wasmkeep_cluster::sealed_state::files::{Begins, Reads, Stand, Stores};
use wasmkeep_cluster::sealed_state::standing::{
    Answer, Found, Marked, Node, Peers, Since, Standing,
};
use wasmkeep_cluster::sealed_state::{
    Current, FILES_QUIET_MS, FilesUse, Follows, LATE_MS, LeaseSeen, OfFiles, Quiet, SealedState,
    Turn, Use,
};
use wasmkeep_sim::rng::Rng;

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

const TICK: u64 = 5_000;
const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
/// The last tick of a run that did not get to its end.
const RUN: u64 = 9_000;
/// How long a run goes on after the last step.
const AFTER: u64 = 2 * HOUR;
/// Of the app's files, and of what one can hold.
const NAMES: u64 = 4;
const CONTENTS: u64 = 3;
/// What nodes take each other's clocks to differ by.
const SKEW: u64 = 5_000;
const SAFETY: u64 = 5_000;
/// How long a step acts under the lock of a restore, from before it asked for it, and how long after
/// that what it had sent may land. The bounds of `restore-lock`.
const HOLDS: u64 = 20_000;
const LANDS: u64 = 40_000;

const CLEAR: &str = "a file is in the clear after the last step";
const NOBODY: &str = "there is a file that no node opens";
const BYTES: &str = "somebody was given the bytes of an encrypted file for the file";
const BUCKET: &str = "a link to the bucket gives the bytes of an encrypted file";
const OPENS: &str = "a link that whoever reads the bucket can make opens an encrypted file";
const STORES: &str = "a file was encrypted for a link that whoever reads the bucket can make";
const STOPPED: &str = "a link that was given out stopped before its end";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutation {
    None,
    /// The next step does not wait.
    NoHour,
    /// Nobody asks the nodes whether they go by the step.
    NoQuiet,
    /// A small file that was to be written in the clear is, however long that takes.
    NotAskedAgain,
    /// The same of a large one, whose parts take hours.
    LargeNotAskedAgain,
    /// One that begins as an encrypted one is stored at step 1.
    MarkedStored,
    /// Step 2 does not look at the files.
    NoLook,
    /// A file that turns out to be encrypted is not read by the line of now.
    NotReadAnew,
    /// A link of the first form is not judged again once the file was opened.
    NoSecondLook,
    /// An upload by one is not judged again once its body is there.
    NoSecondLookAtUploads,
    /// A node signs as before until files are encrypted.
    SignsAsBefore,
    /// One that lost its lease signs as before.
    SignsAsBeforeWithoutALease,
    /// Step 1 made again is the same line as the first time.
    SecondTimeTheSame,
    /// A step does not look for a restore, before it has the lock and under it.
    RestoreUnseen,
    /// A step reads which files are the app's after it looked for a restore, and asks that no more.
    EpochReadLate,
    /// A step writes without the lock.
    NoLock,
    /// A step writes under the lock however late it is.
    LockOutlasted,
    /// A restore brings a file that begins as an encrypted one into an app that has such.
    MarkedRestored,
}

/// How an object of a file begins, and is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    Plain,
    /// In the clear, and it begins as an encrypted one.
    Marked,
    /// Encrypted, under this number.
    Sealed(u64),
}

impl Form {
    fn begins(self) -> Begins {
        match self {
            Self::Plain => Begins::Plain,
            Self::Marked => Begins::Unknown,
            Self::Sealed(number) => Begins::Sealed(number),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Object {
    form: Form,
    content: u64,
    /// One in the clear is named by its content; no two encrypted ones have one name.
    etag: u64,
}

/// A request that writes a file.
#[derive(Debug, Clone, Copy)]
struct Write {
    name: u64,
    epoch: u64,
    form: Form,
    content: u64,
    /// The pass over old files: over that version alone.
    only: Option<u64>,
    /// How many steps there had been when it began.
    began: usize,
}

/// A file that a process has not sent yet, or an upload whose body is on its way.
#[derive(Debug, Clone, Copy)]
struct Pending {
    write: Write,
    /// When its last request is sent, or its body is there.
    at: u64,
    /// It is an upload by a link of the first form that is not decided yet.
    upload: bool,
    /// It goes in parts.
    large: bool,
}

#[derive(Debug, Clone, Copy)]
struct Link {
    name: u64,
    epoch: u64,
    /// By the clock of who made it: the bucket's, or any node's.
    expires: u64,
    to_bucket: bool,
    /// Signed under a secrets key.
    sealed_form: bool,
    /// Not by a node.
    forged: bool,
    /// By a node without a lease that knew of no step: nobody waits for it.
    unheard: bool,
}

/// A node's lease in the bucket.
#[derive(Debug, Clone)]
struct Lease {
    instance: String,
    state: NodeState,
    modified: u64,
    said: String,
}

struct Process {
    token: String,
    standing: Standing<&'static str>,
    held: BTreeSet<u64>,
    /// Its lease epoch, and until when that is good for it, by true time.
    epoch: u64,
    valid: u64,
    /// The epoch of the app's files that it serves.
    files: u64,
    /// The line of an answer that is on its way, and the lease epoch of who asked.
    reading: Option<(u64, u64, Current)>,
    pending: Vec<Pending>,
    /// The steps that it heard of.
    heard: usize,
}

#[derive(Default)]
struct Machine {
    runs: Option<Process>,
    /// How far its clock is ahead.
    ahead: u64,
    paused: u64,
    /// Nothing of it reaches the bucket until then.
    cut_off: u64,
    /// What it reads of the line does not reach it until then.
    deaf: u64,
    kept: Option<Current>,
    lease: Option<Lease>,
    /// It does not start before that many steps.
    away: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Links,
    GiveUp,
    Seal,
    Finish,
}

/// The next request of a command.
#[derive(Debug, Clone)]
enum Stage {
    Read,
    /// The nodes are asked.
    Nodes(Box<Quiet>),
    /// The bucket's time is.
    Time,
    Note(u64),
    /// The hour is waited for.
    Hour,
    /// How the app stands before the files are looked at.
    Before(VecDeque<Ask>),
    Look(VecDeque<u64>),
    /// The same, before each time that it asks for the lock.
    Again(VecDeque<Ask>, Watch),
    Lock(Watch),
    /// It has it, until then: once more.
    Under(VecDeque<Ask>, u64),
    Step(u64),
}

/// A request by which a step sees a restore of the whole app, or another command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ask {
    /// How many ended.
    Ended,
    /// Which files are the app's.
    Marker,
    /// Whether one holds the app.
    Fence,
    Line,
}

/// What came of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Asked {
    /// Another request is not sent yet.
    Goes,
    All,
    /// The files are to be looked at anew.
    Other,
    Refused,
}

/// The lock of a restore of the whole app, held by one or by a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Lock {
    /// No two have one.
    holder: u64,
    of_a_step: bool,
}

/// The lock of a step as somebody who waits for it saw it first, and when.
type Watch = Option<(u64, u64)>;

struct Command {
    kind: Kind,
    stage: Stage,
    at: u64,
    line: Current,
    /// How the app stood before its files were looked at.
    ended: u64,
    epoch: u64,
    /// How often they were.
    looks: usize,
    lock: Option<Lock>,
    /// It is switched off once it wrote its step.
    stops: bool,
}

/// What a run is led to, once: chance alone comes there in few of thousands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lead {
    None,
    /// A command stands still right before it notes the moment of step 1, and that step is given
    /// up and made again.
    Overtaken,
    /// A restore begins after the last look for one before a step that cannot be taken back.
    Restored,
    /// One begins right after such a step looked for it first, and is given up while it prepares.
    GivenUp,
}

/// What came of a conditional write of the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Put {
    Done,
    Moved,
    /// No answer came. It may land.
    Unknown,
}

#[derive(Debug, Clone)]
enum Copying {
    Check,
    Lock(Watch),
    Fence,
    /// The app gets another epoch: none of its files is one of that.
    Marker,
    /// What was there is kept, for the undo.
    Prepares,
    /// The epoch of before is put back.
    PutsBack,
    Lifts,
    Stands,
    Files(VecDeque<(u64, Form)>),
    Ended,
    Last,
    Open,
}

struct Restoring {
    stage: Copying,
    at: u64,
    brings: Vec<(u64, Form)>,
    stood: Option<Current>,
    gives_up: bool,
}

/// Runs in which each was reached, or how often it was.
#[derive(Debug, Default, Clone, Copy)]
struct Seen {
    finished: usize,
    heard_late: usize,
    never_heard: usize,
    returned: usize,
    woken: usize,
    began_before: [usize; 3],
    given_up_late: usize,
    restored: [usize; 4],
    recreated: [usize; 4],
    rotated: usize,
    cut: [usize; 3],
    note_cut: [usize; 2],
    unanswered: usize,
    stood_still: usize,
    given_up: usize,
    again: usize,
    open_taken: usize,
    open_refused: usize,
    upload_refused: usize,
    marked_refused: usize,
    anew: usize,
    old_sealed: usize,
    files_left: usize,
    step_saw_restore: usize,
    restore_saw_step: usize,
    step_waited: usize,
    restore_waited: usize,
    lock_refused: usize,
    lock_taken_over: usize,
    lock_too_late: usize,
    looked_again: usize,
    line_moved: usize,
    restore_given_up: usize,
    restore_refused: usize,
    without_a_lease: usize,
}

/// What a step asks before each time that it asks for the lock, and under it.
const AGAIN: [Ask; 3] = [Ask::Fence, Ask::Ended, Ask::Marker];
const UNDER: [Ask; 4] = [Ask::Fence, Ask::Ended, Ask::Marker, Ask::Line];

const NODE: Node = Node {
    asks: true,
    serves: true,
    serves_files: true,
    stale_ms: MINUTE,
};

/// How many steps a line has behind it.
fn steps(line: &Current) -> usize {
    match line.files.map(|files| files.used) {
        None => usize::from(line.turn.links.is_some()),
        Some(FilesUse::Sealed) => 2,
        Some(FilesUse::SealedOnly) => 3,
    }
}

/// What a line has a node take, whatever is known of when.
fn takes(line: Current) -> Current {
    Current {
        turn: Turn::default(),
        ..line
    }
}

struct World {
    mutation: Mutation,
    rng: Rng,
    now: u64,
    lease: LeaseConfig,
    machines: Vec<Machine>,
    line: Current,
    /// When the line last came to that many steps.
    since: [u64; 4],
    files: BTreeMap<u64, Object>,
    epoch: u64,
    epochs: u64,
    /// Those of the epoch before, while a restore prepares.
    aside: Option<(u64, BTreeMap<u64, Object>)>,
    /// A restore holds the app, and how many ended.
    fence: bool,
    restored: u64,
    lock: Option<Lock>,
    flying: Vec<(u64, Write)>,
    lines: Vec<(u64, Current, Current)>,
    links: Vec<Link>,
    commands: Vec<Command>,
    /// Commands that are to begin then, and whether each stops once it wrote its step.
    planned: Vec<(u64, Kind, bool)>,
    leads: Lead,
    restoring: Option<Restoring>,
    /// A restore was left half-way: somebody comes back to it then.
    mends: Option<u64>,
    drawn: u64,
    processes: u64,
    violation: Option<&'static str>,
    seen: Seen,
}

impl World {
    fn new(seed: u64, mutation: Mutation) -> Self {
        let mut rng = Rng::new(seed);
        let leads = match rng.below(10) {
            0..=2 => Lead::Overtaken,
            3..=4 => Lead::Restored,
            5..=6 => Lead::GivenUp,
            _ => Lead::None,
        };
        let mut machines: Vec<Machine> = Vec::new();
        for _ in 0..3 {
            machines.push(Machine {
                ahead: rng.below(SKEW + 1),
                ..Machine::default()
            });
        }
        let line = Current {
            number: 3,
            oldest: 1,
            used: Use::Sealed,
            files: None,
            turn: Turn::default(),
        };
        let mut world = Self {
            mutation,
            rng,
            now: 0,
            lease: LeaseConfig::new(30_000, 15_000, SAFETY, SKEW).unwrap(),
            machines,
            line,
            since: [0; 4],
            files: BTreeMap::new(),
            epoch: 0,
            epochs: 0,
            aside: None,
            fence: false,
            restored: 0,
            lock: None,
            flying: Vec::new(),
            lines: Vec::new(),
            links: Vec::new(),
            commands: Vec::new(),
            planned: Vec::new(),
            leads,
            restoring: None,
            mends: None,
            drawn: 1_000,
            processes: 0,
            violation: None,
            seen: Seen::default(),
        };
        for node in 0..3 {
            world.starts(node);
        }
        world
    }

    fn violate(&mut self, what: &'static str) {
        self.violation.get_or_insert(what);
    }

    fn steps(&self) -> usize {
        steps(&self.line)
    }

    /// Mostly at once; now and then minutes, and seldom hours.
    fn a_while(&mut self) -> u64 {
        match self.rng.below(100) {
            0..=89 => self.rng.below(3) * TICK,
            90..=96 => self.rng.below(10) * MINUTE,
            _ => {
                self.seen.stood_still += 1;
                self.rng.below(5 * 60) * MINUTE
            }
        }
    }

    fn put_line(&mut self, line: Current) {
        let (before, now) = (self.steps(), steps(&line));
        if now != before {
            self.since[now] = self.now;
            self.seen.again += usize::from(before == 0 && now == 1 && self.seen.given_up > 0);
            self.seen.given_up += usize::from(now < before);
        }
        self.line = line;
    }

    // The nodes.

    fn starts(&mut self, node: usize) {
        self.processes += 1;
        let mut standing = Standing::new(NODE);
        standing.saw_before(self.machines[node].kept);
        standing.mark();
        let (epoch, files) = (self.processes * 1_000, self.epoch);
        self.machines[node].runs = Some(Process {
            token: format!("p{}", self.processes),
            standing,
            held: BTreeSet::new(),
            epoch,
            valid: 0,
            files,
            reading: None,
            pending: Vec::new(),
            heard: 0,
        });
    }

    fn ends(&mut self, node: usize, released: bool) {
        let (now, steps) = (self.now, self.steps());
        let machine = &mut self.machines[node];
        let Some(process) = machine.runs.take() else {
            return;
        };
        self.seen.never_heard += usize::from(process.heard < steps);
        if let Some(lease) = machine.lease.as_mut().filter(|_| released) {
            (lease.state, lease.modified) = (NodeState::Released, now);
        }
    }

    fn is_leased(&self, node: usize) -> bool {
        let process = self.machines[node].runs.as_ref();
        process.is_some_and(|process| self.now < process.valid)
    }

    /// Writes its lease, with what it says of the line. A lapse begins an epoch.
    fn renews(&mut self, node: usize) {
        let (now, leased) = (self.now, self.is_leased(node));
        let lasts = self.lease.ttl_ms() - SAFETY;
        let machine = &mut self.machines[node];
        if machine.cut_off > now {
            return;
        }
        let Some(process) = machine.runs.as_mut() else {
            return;
        };
        if !leased {
            process.epoch += 1;
        }
        process.valid = now + lasts;
        let held = process.held.iter().copied().collect();
        machine.lease = Some(Lease {
            instance: process.token.clone(),
            state: NodeState::Live,
            modified: now,
            said: process.standing.says(held, Some(process.epoch)).line(),
        });
    }

    fn settles(&mut self, node: usize, epoch: u64, line: Current) {
        let (now, begun) = (self.now, self.since[steps(&line)]);
        let machine = &mut self.machines[node];
        let process = machine.runs.as_mut().unwrap();
        let answer = Answer {
            line: Found::Line(line, Ok(())),
            floor: Marked::Sealed,
            peers: Peers {
                since: Since::Asked,
                ..Peers::default()
            },
            there: None,
        };
        let verdict = process.standing.judge(epoch, answer);
        machine.kept = verdict.checked().or(machine.kept);
        process.standing.settle(epoch, now, now, verdict);
        process.held.insert(line.number);
        if steps(&line) > process.heard {
            process.heard = steps(&line);
            self.seen.heard_late += usize::from(now > begun + 10 * MINUTE);
        }
    }

    /// The bucket is asked, and answers. `false`: it is not reached.
    fn reads_line(&mut self, node: usize) -> bool {
        let now = self.now;
        let line = self.line;
        let machine = &mut self.machines[node];
        if machine.cut_off > now
            || machine.deaf > now
            || now >= machine.runs.as_ref().unwrap().valid
        {
            return false;
        }
        let process = machine.runs.as_mut().unwrap();
        process.reading = None;
        let epoch = process.epoch;
        self.settles(node, epoch, line);
        true
    }

    /// `ClusterFiles::stand` in the server. `None`: nobody can say now.
    fn stand(&mut self, node: usize) -> Option<Stand> {
        let leased = self.is_leased(node);
        let process = self.machines[node].runs.as_ref()?;
        if let Some(line) = process.standing.files()
            && line.is_none_or(|line| line.files.is_none())
        {
            if !leased {
                self.seen.without_a_lease += 1;
                return Some(Stand::of(line, false));
            }
            if process.standing.is_of(process.epoch) && process.standing.reason().is_none() {
                return Some(Stand::of(line, true));
            }
        }
        if !leased || !process.standing.is_of(process.epoch) && !self.reads_line(node) {
            return None;
        }
        let process = self.machines[node].runs.as_ref()?;
        let served = process.standing.reason().is_none();
        let line = process.standing.line().filter(|_| served)?;
        Some(Stand::of(Some(line), true))
    }

    /// The stand by an answer of the bucket after now.
    fn stand_anew(&mut self, node: usize) -> Option<Stand> {
        if self.is_leased(node) && !self.reads_line(node) {
            return None;
        }
        self.stand(node)
    }

    /// What `node` makes of the file `name`. `None`: it is not there, or nobody can say.
    fn reads(&mut self, node: usize, name: u64) -> Option<(Object, Reads)> {
        let object = *self.files.get(&name)?;
        let mut anew = false;
        loop {
            let stand = match anew {
                false => self.stand(node)?,
                true => self.stand_anew(node)?,
            };
            let reads = stand.reads(object.form.begins(), anew);
            if reads != Reads::Anew {
                if reads == Reads::AsItIs && matches!(object.form, Form::Sealed(_)) {
                    self.violate(BYTES);
                }
                return Some((object, reads));
            }
            if self.mutation == Mutation::NotReadAnew {
                if matches!(object.form, Form::Sealed(_)) {
                    self.violate(BYTES);
                }
                return None;
            }
            self.seen.anew += 1;
            anew = true;
        }
    }

    /// How a file that begins so is stored by `node` now; `None`: not at all.
    fn stores(&mut self, node: usize, marked: bool) -> Option<Form> {
        match self.stand(node)?.stores(marked) {
            Stores::InTheClear if marked => Some(Form::Marked),
            Stores::InTheClear => Some(Form::Plain),
            Stores::Under(number) => Some(Form::Sealed(number)),
            Stores::Marked if self.mutation == Mutation::MarkedStored => Some(Form::Marked),
            Stores::Marked => {
                self.seen.marked_refused += 1;
                None
            }
            Stores::NotNow => None,
        }
    }

    fn writes(&mut self, node: usize) {
        let marked = self.rng.chance(12);
        let Some(form) = self.stores(node, marked) else {
            return;
        };
        let write = Write {
            name: self.rng.below(NAMES),
            epoch: self.machines[node].runs.as_ref().unwrap().files,
            form,
            content: self.rng.below(CONTENTS),
            only: None,
            began: self.steps(),
        };
        // A large one takes as long as its parts do.
        let large = self.rng.chance(20);
        let at = match large {
            true => self.now + self.rng.below(3 * HOUR),
            false => self.now + self.rng.below(4) * TICK,
        };
        self.pend(node, write, at, (false, large));
    }

    fn pend(&mut self, node: usize, write: Write, at: u64, (upload, large): (bool, bool)) {
        let process = self.machines[node].runs.as_mut().unwrap();
        process.pending.push(Pending {
            write,
            at,
            upload,
            large,
        });
    }

    /// The last requests that are due are sent. Right before one in the clear the node asks once
    /// more: it may have taken hours to come here, or have stood still.
    fn sends(&mut self, node: usize) {
        let now = self.now;
        let process = self.machines[node].runs.as_mut().unwrap();
        let due: Vec<_> = process.pending.extract_if(.., |p| p.at <= now).collect();
        for Pending {
            mut write,
            upload,
            large,
            ..
        } in due
        {
            let marked = write.form == Form::Marked;
            if upload {
                let skips = self.mutation == Mutation::NoSecondLookAtUploads;
                let takes = self.stand(node).map(|stand| stand.links().takes_open());
                if !skips && takes != Some(true) {
                    self.seen.upload_refused += 1;
                    continue;
                }
                let Some(form) = self.stores(node, marked) else {
                    continue;
                };
                if matches!(form, Form::Sealed(_)) {
                    self.violate(STORES);
                }
                write.form = form;
            } else if matches!(write.form, Form::Plain | Form::Marked)
                && self.mutation
                    != match large {
                        true => Mutation::LargeNotAskedAgain,
                        false => Mutation::NotAskedAgain,
                    }
                && self.stores(node, marked) != Some(write.form)
            {
                self.seen.given_up_late += usize::from(self.steps() > write.began);
                continue;
            }
            if self.machines[node].cut_off <= now {
                let lands = now + self.rng.below(LATE_MS);
                self.flying.push((lands, write));
            }
        }
    }

    /// The pass over the files from before.
    fn seals_old(&mut self, node: usize) {
        if !self.is_leased(node) {
            return;
        }
        let machine = &self.machines[node];
        let process = machine.runs.as_ref().unwrap();
        let (epoch, clock) = (process.files, self.now + machine.ahead);
        let line = process.standing.line();
        let skew = self.lease.max_skew_ms();
        let due = line.is_some_and(|line| line.seals_old_files(clock, FILES_QUIET_MS, skew));
        let Some(line) = line.filter(|_| due && epoch == self.epoch) else {
            return;
        };
        let plain = self.files.iter().find(|(_, o)| o.form == Form::Plain);
        let Some((&name, &object)) = plain else {
            return;
        };
        self.seen.old_sealed += 1;
        let write = Write {
            name,
            epoch,
            form: Form::Sealed(line.number),
            content: object.content,
            only: Some(object.etag),
            began: self.steps(),
        };
        let at = self.now + self.rng.below(60) * TICK;
        self.pend(node, write, at, (false, false));
    }

    fn lands(&mut self, write: Write) {
        let Some(files) = self.under(write.epoch) else {
            return;
        };
        let there = files.get(&write.name).map(|object| object.etag);
        if write.only.is_some() && there != write.only {
            return;
        }
        let steps = self.steps();
        if write.only.is_none() {
            for before in write.began..steps {
                self.seen.began_before[before] += 1;
            }
        }
        let object = self.object(write.form, write.content);
        if let Some(files) = self.under(write.epoch) {
            files.insert(write.name, object);
        }
    }

    /// The files of that epoch, if there are any.
    fn under(&mut self, epoch: u64) -> Option<&mut BTreeMap<u64, Object>> {
        if epoch == self.epoch {
            return Some(&mut self.files);
        }
        let aside = self.aside.as_mut().filter(|(before, _)| *before == epoch);
        aside.map(|(_, files)| files)
    }

    fn object(&mut self, form: Form, content: u64) -> Object {
        let etag = match form {
            Form::Plain => content,
            Form::Marked => 100 + content,
            Form::Sealed(_) => {
                self.drawn += 1;
                self.drawn
            }
        };
        Object {
            form,
            content,
            etag,
        }
    }

    // Links.

    fn signs(&mut self, node: usize) {
        let Some(stand) = self.stand(node) else {
            return;
        };
        let to_bucket = stand.leads_to_the_bucket() && self.rng.chance(50);
        let mut sealed_form = stand.links().signs_sealed();
        match self.mutation {
            Mutation::SignsAsBefore => sealed_form = matches!(stand, Stand::Encrypted { .. }),
            Mutation::SignsAsBeforeWithoutALease => {
                sealed_form &= !matches!(stand, Stand::Looks { sure: false, .. });
            }
            _ => {}
        }
        let machine = &self.machines[node];
        let link = Link {
            name: self.rng.below(NAMES),
            epoch: machine.runs.as_ref().unwrap().files,
            expires: self.now + machine.ahead + HOUR,
            to_bucket,
            sealed_form,
            forged: false,
            unheard: matches!(
                stand,
                Stand::Looks {
                    sure: false,
                    links: false
                }
            ),
        };
        self.links.push(link);
    }

    /// Somebody who reads the bucket makes one.
    fn forges(&mut self) {
        self.links.push(Link {
            name: self.rng.below(NAMES),
            epoch: self.epoch,
            expires: self.now + HOUR,
            to_bucket: false,
            sealed_form: false,
            forged: true,
            unheard: false,
        });
    }

    fn follows(&mut self, node: usize, link: Link) {
        if link.to_bucket {
            let object = self.files.get(&link.name);
            let sealed = object.is_some_and(|object| matches!(object.form, Form::Sealed(_)));
            if self.now < link.expires && link.epoch == self.epoch && sealed {
                self.violate(BUCKET);
            }
            return;
        }
        let ahead = self.machines[node].ahead;
        let serves = self.machines[node].runs.as_ref().unwrap().files;
        if self.now + ahead >= link.expires || link.epoch != serves {
            return;
        }
        if link.sealed_form {
            self.reads(node, link.name);
            return;
        }
        if !self.takes_open(node, link) {
            return;
        }
        if self.rng.chance(40) {
            let marked = self.rng.chance(12);
            let write = Write {
                name: link.name,
                epoch: serves,
                form: if marked { Form::Marked } else { Form::Plain },
                content: self.rng.below(CONTENTS),
                only: None,
                began: self.steps(),
            };
            // The body may take until the link's end, and an hour.
            let left = link.expires + HOUR - self.now;
            let at = self.now + self.rng.below(left);
            self.pend(node, write, at, (true, false));
            return;
        }
        let read = self.reads(node, link.name);
        if self.mutation != Mutation::NoSecondLook && !self.takes_open(node, link) {
            return;
        }
        if read.is_some_and(|(_, reads)| matches!(reads, Reads::Opened { .. })) {
            self.violate(OPENS);
        }
        self.seen.open_taken += usize::from(read.is_some() && self.steps() > 0);
    }

    fn takes_open(&mut self, node: usize, link: Link) -> bool {
        match self.stand(node).map(|stand| stand.links().takes_open()) {
            Some(false) => {
                self.seen.open_refused += 1;
                if !link.forged && !link.unheard {
                    self.violate(STOPPED);
                }
                false
            }
            Some(true) => true,
            None => false,
        }
    }

    // The operator.

    /// A write of the line on the condition that it is `from`. A command can be cut off right
    /// after it sent that, or get no answer. Then it may land for as long as `within`.
    fn puts_line(&mut self, from: Current, to: Current, within: u64) -> (Put, bool) {
        let how = self.rng.below(100);
        if how < 75 {
            if self.line != from {
                return (Put::Moved, false);
            }
            self.put_line(to);
            return (Put::Done, how < 5);
        }
        // Lost, or it lands later.
        if how < 95 {
            let lands = self.now + self.rng.below(within);
            self.lines.push((lands, from, to));
        }
        self.seen.unanswered += 1;
        (Put::Unknown, how.is_multiple_of(2))
    }

    /// Asks for the lock. `None`: a restore holds it. `false`: a step does, or may still do
    /// something under it.
    fn takes_lock(&mut self, watch: &mut Watch, of_a_step: bool) -> Option<bool> {
        match self.lock {
            Some(lock) if !lock.of_a_step => return None,
            Some(lock) => match *watch {
                Some((holder, since)) if holder == lock.holder => {
                    if self.now < since + HOLDS + LANDS {
                        return Some(false);
                    }
                    self.seen.lock_taken_over += 1;
                }
                _ => {
                    *watch = Some((lock.holder, self.now));
                    return Some(false);
                }
            },
            None => {}
        }
        self.drawn += 1;
        self.lock = Some(Lock {
            holder: self.drawn,
            of_a_step,
        });
        Some(true)
    }

    fn begins(&mut self, kind: Kind, stops: bool) {
        self.commands.push(Command {
            kind,
            stage: Stage::Read,
            at: self.now,
            line: self.line,
            ended: 0,
            epoch: 0,
            looks: 0,
            lock: None,
            stops,
        });
    }

    fn begins_a_command(&mut self) {
        let kind = match self.steps() {
            0 => Kind::Links,
            1 if self.rng.chance(8) => Kind::GiveUp,
            1 => Kind::Seal,
            2 => Kind::Finish,
            _ => return,
        };
        self.begins(kind, false);
    }

    fn quiet(&self, line: Current) -> Stage {
        let follows = match line.files {
            Some(_) => Follows::Files,
            None => Follows::Links,
        };
        Stage::Nodes(Box::new(Quiet::of(follows, &self.lease)))
    }

    /// Whether every process goes by the step, or is gone.
    fn all_follow(&self, quiet: &mut Quiet) -> bool {
        let said = self.machines.iter().map(|machine| {
            let lease = machine.lease.as_ref()?;
            Some((lease, SealedState::parse(&lease.said)?))
        });
        let said: Vec<_> = said.collect();
        let names = ["a", "b", "c"];
        let leases = said.iter().zip(names).filter_map(|(said, node)| {
            let (lease, said) = said.as_ref()?;
            Some(LeaseSeen {
                node,
                instance: &lease.instance,
                state: lease.state,
                modified_ms: lease.modified,
                said: Some(said),
            })
        });
        quiet.look(self.now, leases).is_empty()
    }

    fn names(&mut self) -> VecDeque<u64> {
        let first = self.rng.below(NAMES);
        (0..NAMES).map(|n| (first + n) % NAMES).collect()
    }

    /// One request of a command. `None`: it ended, or was cut off.
    fn goes_on(&mut self, mut command: Command) -> Option<Command> {
        let line = command.line;
        command.stage = match std::mem::replace(&mut command.stage, Stage::Read) {
            Stage::Read => {
                let line = self.line;
                command.line = line;
                match (command.kind, steps(&line)) {
                    (Kind::Links, 0) => Stage::Look(self.names()),
                    (Kind::GiveUp, 1) => Stage::Step(u64::MAX),
                    (Kind::Links | Kind::Seal, 1) | (Kind::Seal | Kind::Finish, 2) => {
                        let noted = line.turn.since.is_some();
                        match command.kind {
                            Kind::Seal if steps(&line) == 1 && noted => Stage::Hour,
                            Kind::Finish if noted => Stage::Hour,
                            _ if noted => return None,
                            _ => self.quiet(line),
                        }
                    }
                    _ => return None,
                }
            }
            Stage::Nodes(mut quiet) => {
                if self.mutation == Mutation::NoQuiet || self.all_follow(&mut quiet) {
                    Stage::Time
                } else if self.rng.chance(1) {
                    // It is run again later.
                    return None;
                } else {
                    command.at = self.now + 2 * TICK;
                    command.stage = Stage::Nodes(quiet);
                    return Some(command);
                }
            }
            Stage::Time => {
                command.stage = Stage::Note(self.now);
                let alone = self.commands.is_empty() && steps(&line) == 1;
                if self.leads == Lead::Overtaken && alone {
                    self.leads = Lead::None;
                    command.at = self.now + (20 + self.rng.below(60)) * MINUTE;
                    let again = self.now + (2 + self.rng.below(15)) * MINUTE;
                    self.planned = vec![
                        (self.now + TICK, Kind::GiveUp, false),
                        (again, Kind::Links, true),
                        (command.at + 2 * TICK, Kind::Seal, false),
                    ];
                }
                return Some(command);
            }
            Stage::Note(since) => {
                let since = Some(since);
                let turn = Turn { since, ..line.turn };
                let to = Current { turn, ..line };
                let (put, cut) = self.puts_line(line, to, LATE_MS);
                self.seen.note_cut[steps(&line) - 1] += usize::from(cut);
                if cut || put != Put::Done {
                    return None;
                }
                command.line = to;
                match (command.kind, steps(&to)) {
                    (Kind::Seal, 1) | (Kind::Finish, 2) => Stage::Hour,
                    // Of the step that it made, or found made.
                    _ => return None,
                }
            }
            Stage::Hour => {
                let skew = self.lease.max_skew_ms();
                let left = match self.mutation {
                    Mutation::NoHour => 0,
                    _ => line.files_wait_ms(self.now, FILES_QUIET_MS, skew),
                };
                if left > 0 {
                    if self.rng.chance(50) {
                        return None;
                    }
                    command.at = self.now + left;
                    return Some(command);
                }
                self.before()
            }
            Stage::Before(mut asks) => match self.asks(&mut command, &mut asks, true) {
                Asked::Goes => Stage::Before(asks),
                Asked::All => {
                    command.looks += 1;
                    Stage::Look(self.names())
                }
                Asked::Other | Asked::Refused => return None,
            },
            Stage::Look(mut names) => {
                let blind = command.kind == Kind::Seal && self.mutation == Mutation::NoLook;
                let Some(name) = names.pop_front().filter(|_| !blind) else {
                    command.stage = match command.kind {
                        Kind::Links => Stage::Step(u64::MAX),
                        _ => Stage::Again(AGAIN.into(), None),
                    };
                    return Some(command);
                };
                // The first step reads the epoch right then, and nobody relies on it.
                let epoch = match command.kind {
                    Kind::Links => self.epoch,
                    _ => command.epoch,
                };
                let there = self
                    .under(epoch)
                    .and_then(|files| files.get(&name).copied());
                let form = there.map(|object| object.form);
                let left = match form {
                    Some(Form::Marked) => true,
                    Some(Form::Plain) => command.kind == Kind::Finish,
                    Some(Form::Sealed(_)) | None => false,
                };
                if left {
                    self.seen.files_left += 1;
                    // The app deletes it, or writes it again.
                    if form == Some(Form::Marked) {
                        self.under(epoch).unwrap().remove(&name);
                    }
                    return None;
                }
                Stage::Look(names)
            }
            Stage::Again(mut asks, watch) => match self.asks(&mut command, &mut asks, false) {
                Asked::Goes => Stage::Again(asks, watch),
                Asked::All => Stage::Lock(watch),
                Asked::Other if command.looks < 3 => self.before(),
                Asked::Other | Asked::Refused => return None,
            },
            Stage::Lock(mut watch) => {
                let until = self.now + HOLDS;
                if self.mutation == Mutation::NoLock {
                    Stage::Under(UNDER.into(), until)
                } else {
                    match self.takes_lock(&mut watch, true) {
                        None => {
                            self.seen.lock_refused += 1;
                            return None;
                        }
                        Some(false) => {
                            self.seen.step_waited += 1;
                            command.at = self.now + TICK;
                            command.stage = Stage::Again(AGAIN.into(), watch);
                            return Some(command);
                        }
                        Some(true) => {
                            command.lock = self.lock;
                            Stage::Under(UNDER.into(), until)
                        }
                    }
                }
            }
            Stage::Under(mut asks, until) => {
                if self.is_too_late(until) {
                    return None;
                }
                match self.asks(&mut command, &mut asks, false) {
                    Asked::Goes => {
                        command.stage = Stage::Under(asks, until);
                        return Some(command);
                    }
                    Asked::All => {}
                    // Nothing was sent.
                    other => {
                        self.lets_go(command.lock.take());
                        if other == Asked::Refused || command.looks >= 3 {
                            return None;
                        }
                        command.stage = self.before();
                        return Some(command);
                    }
                }
                if self.leads == Lead::Restored && self.restoring.is_none() && !self.fence {
                    self.leads = Lead::None;
                    self.begins_a_restore();
                    command.at = self.now + self.rng.below(60) * TICK;
                    command.stage = Stage::Step(until);
                    return Some(command);
                }
                Stage::Step(until)
            }
            Stage::Step(until) => {
                if self.is_too_late(until) {
                    return None;
                }
                let to = match command.kind {
                    Kind::GiveUp => line.with_files(None, None),
                    _ => {
                        let same = self.mutation == Mutation::SecondTimeTheSame;
                        let now = if same { 0 } else { self.now };
                        line.next_of_files(now).unwrap()
                    }
                };
                let within = if command.lock.is_some() {
                    LANDS
                } else {
                    LATE_MS
                };
                let (put, cut) = self.puts_line(line, to, within);
                if command.kind == Kind::GiveUp {
                    return None;
                }
                self.seen.cut[steps(&line)] += usize::from(cut);
                // Without an answer it may land all the same: the lock stays.
                if cut || put != Put::Done {
                    return None;
                }
                self.lets_go(command.lock.take());
                if command.stops || command.kind == Kind::Finish {
                    return None;
                }
                command.line = to;
                self.quiet(to)
            }
        };
        Some(command)
    }

    /// What a step reads of the app before its files.
    fn before(&self) -> Stage {
        let asks = match self.mutation {
            Mutation::EpochReadLate => [Ask::Ended, Ask::Fence, Ask::Marker],
            _ => [Ask::Ended, Ask::Marker, Ask::Fence],
        };
        Stage::Before(asks.into())
    }

    /// Some of `asks`, each one request. `first`: what is found is what the rest is compared with.
    fn asks(&mut self, command: &mut Command, asks: &mut VecDeque<Ask>, first: bool) -> Asked {
        let blind = !first && self.mutation == Mutation::RestoreUnseen;
        while let Some(ask) = asks.pop_front() {
            match ask {
                Ask::Ended if first => command.ended = self.restored,
                Ask::Marker if first => command.epoch = self.epoch,
                Ask::Line if self.line != command.line => {
                    self.seen.line_moved += 1;
                    return Asked::Refused;
                }
                Ask::Fence if self.fence && !blind => {
                    self.seen.step_saw_restore += 1;
                    return Asked::Refused;
                }
                Ask::Ended | Ask::Marker if !blind => {
                    let late = self.mutation == Mutation::EpochReadLate;
                    let same = match ask {
                        Ask::Ended => self.restored == command.ended,
                        _ => late || self.epoch == command.epoch,
                    };
                    if !same {
                        self.seen.looked_again += 1;
                        return Asked::Other;
                    }
                }
                Ask::Fence if first && self.leads == Lead::GivenUp && self.is_free() => {
                    self.leads = Lead::None;
                    self.begins_a_restore();
                    let restore = self.restoring.as_mut().unwrap();
                    (restore.gives_up, restore.brings) = (true, Vec::new());
                    command.at = self.now + self.rng.below(10) * TICK;
                    return match asks.is_empty() {
                        true => Asked::All,
                        false => Asked::Goes,
                    };
                }
                _ => {}
            }
            if self.rng.chance(20) && !asks.is_empty() {
                return Asked::Goes;
            }
        }
        Asked::All
    }

    fn is_free(&self) -> bool {
        self.restoring.is_none() && !self.fence && self.mends.is_none()
    }

    fn is_too_late(&mut self, until: u64) -> bool {
        let waits = [Mutation::NoLock, Mutation::LockOutlasted];
        let late = self.now >= until && !waits.contains(&self.mutation);
        self.seen.lock_too_late += usize::from(late);
        late
    }

    fn lets_go(&mut self, lock: Option<Lock>) {
        if lock.is_some() && self.lock == lock {
            self.lock = None;
        }
    }

    fn commands_go_on(&mut self) {
        for _ in 0..self.commands.len() {
            let command = self.commands.remove(0);
            if command.at > self.now {
                self.commands.push(command);
                continue;
            }
            let asked = command.at;
            let Some(mut command) = self.goes_on(command) else {
                continue;
            };
            if command.at == asked {
                command.at = self.now + self.a_while();
            }
            // Its machine is switched off.
            if !self.rng.chance(1) {
                self.commands.push(command);
            }
        }
    }

    // What comes between.

    fn begins_a_restore(&mut self) {
        // A backup from before the app encrypted files, or one from now.
        let old = self.line.files.is_none() || self.rng.chance(50);
        let mut brings = Vec::new();
        for name in 0..NAMES {
            let form = match self.rng.below(10) {
                0..=2 => continue,
                _ if !old => Form::Sealed(self.line.number),
                3 => Form::Marked,
                _ => Form::Plain,
            };
            brings.push((name, form));
        }
        self.restoring = Some(Restoring {
            stage: Copying::Check,
            at: self.now,
            brings,
            stood: None,
            gives_up: self.rng.chance(20),
        });
    }

    /// Whether the app takes what a restore brings.
    fn takes_all(&self, brings: &[(u64, Form)]) -> bool {
        let files = self.line.files;
        brings.iter().all(|(_, form)| match form {
            Form::Plain => files.is_none_or(|files| files.used == FilesUse::Sealed),
            Form::Marked => {
                files.is_none()
                    || self.mutation == Mutation::MarkedRestored
                        && files.is_some_and(|files| files.used == FilesUse::Sealed)
            }
            Form::Sealed(number) => files.is_some_and(|files| *number >= files.oldest),
        })
    }

    fn restore_goes_on(&mut self) {
        let Some(mut restore) = self.restoring.take() else {
            return;
        };
        if restore.at > self.now {
            self.restoring = Some(restore);
            return;
        }
        let leaves = |world: &mut Self| {
            let later = world.now + world.rng.below(60) * MINUTE;
            // Whoever comes back to it takes its lock away first.
            let holds = world.lock.is_some_and(|lock| !lock.of_a_step);
            world.mends = (world.fence || holds).then_some(later);
        };
        restore.stage = match restore.stage {
            Copying::Check => {
                if !self.takes_all(&restore.brings) {
                    self.seen.restore_refused += 1;
                    return leaves(self);
                }
                Copying::Lock(None)
            }
            Copying::Lock(mut watch) => {
                if self.takes_lock(&mut watch, false) == Some(false) {
                    self.seen.restore_waited += 1;
                    restore.at = self.now + TICK;
                    restore.stage = Copying::Lock(watch);
                    self.restoring = Some(restore);
                    return;
                }
                Copying::Fence
            }
            Copying::Fence => {
                // Of one that was left half-way nothing is kept any more once it was begun.
                if !self.fence {
                    self.aside = Some((self.epoch, BTreeMap::new()));
                }
                self.fence = true;
                Copying::Marker
            }
            Copying::Marker => {
                self.epochs += 1;
                let files = std::mem::take(&mut self.files);
                if let Some((before, aside)) = self.aside.as_mut()
                    && *before == self.epoch
                {
                    *aside = files;
                }
                self.epoch = self.epochs;
                Copying::Prepares
            }
            Copying::Prepares => {
                restore.at = self.now + self.rng.below(30) * TICK;
                let gives_up = restore.gives_up && self.aside.is_some();
                restore.stage = match gives_up {
                    true => Copying::PutsBack,
                    false => Copying::Stands,
                };
                self.restoring = Some(restore);
                return;
            }
            Copying::PutsBack => {
                (self.epoch, self.files) = self.aside.take().unwrap();
                Copying::Lifts
            }
            Copying::Lifts => {
                self.fence = false;
                self.lock = None;
                self.seen.restore_given_up += 1;
                return;
            }
            Copying::Stands => {
                if !self.takes_all(&restore.brings) {
                    self.seen.restore_refused += 1;
                    return leaves(self);
                }
                restore.stood = Some(self.line);
                self.aside = None;
                Copying::Files(restore.brings.iter().copied().collect())
            }
            Copying::Files(mut files) => match files.pop_front() {
                Some((name, form)) => {
                    let content = self.rng.below(CONTENTS);
                    let object = self.object(form, content);
                    self.files.insert(name, object);
                    Copying::Files(files)
                }
                None => Copying::Ended,
            },
            Copying::Ended => {
                self.restored += 1;
                Copying::Last
            }
            Copying::Last => {
                if takes(self.line) != takes(restore.stood.unwrap()) {
                    self.seen.restore_saw_step += 1;
                    return leaves(self);
                }
                Copying::Open
            }
            Copying::Open => {
                self.fence = false;
                self.lock = None;
                self.seen.restored[self.steps()] += 1;
                return;
            }
        };
        if self.rng.chance(2) {
            return leaves(self);
        }
        restore.at = self.now + self.a_while();
        self.restoring = Some(restore);
    }

    /// The app is deleted, and created again under another data key.
    fn recreates(&mut self) {
        self.seen.recreated[self.steps()] += 1;
        for node in 0..3 {
            self.ends(node, true);
        }
        self.epochs += 1;
        self.epoch = self.epochs;
        self.files.clear();
        let number = self.line.number + 1;
        let line = Current {
            number,
            oldest: number,
            files: self.line.files.map(|files| OfFiles {
                oldest: number,
                ..files
            }),
            ..self.line
        };
        self.put_line(line);
    }

    fn comes_between(&mut self) {
        if self.mends.is_some_and(|at| at <= self.now) {
            self.mends = None;
            self.lock = self.lock.filter(|lock| lock.of_a_step);
            self.begins_a_restore();
        }
        let free = self.is_free();
        match self.rng.below(16_000) {
            0..=6 if free => self.begins_a_restore(),
            7..=9 if free => self.recreates(),
            10..=11 => {
                self.seen.rotated += 1;
                self.put_line(Current {
                    number: self.line.number + 1,
                    ..self.line
                });
            }
            _ => {}
        }
    }

    /// Faults of `node`. Whether it runs now.
    fn is_there(&mut self, node: usize) -> bool {
        let (now, steps) = (self.now, self.steps());
        if self.machines[node].away > steps {
            return false;
        }
        if self.machines[node].runs.is_none() {
            if self.rng.chance(5) {
                self.seen.returned += usize::from(self.machines[node].away == 3);
                self.machines[node].away = 0;
                self.starts(node);
            }
            return false;
        }
        if self.machines[node].paused > now {
            return false;
        }
        if self.machines[node].paused > 0 {
            self.machines[node].paused = 0;
            let process = self.machines[node].runs.as_ref().unwrap();
            self.seen.woken += usize::from(steps == 3 && process.heard == 0);
        }
        let hours = self.rng.below(5) * HOUR + self.rng.below(60) * MINUTE;
        let machine = &mut self.machines[node];
        match self.rng.below(4_000) {
            0..=3 => self.ends(node, true),
            4..=7 => self.ends(node, false),
            8..=11 => machine.paused = now + hours,
            12..=15 => machine.cut_off = now + hours / 2,
            16..=19 => machine.deaf = now + hours / 2,
            // Before the first step, to come back after the last.
            20..=26 if steps == 0 => {
                machine.away = 3;
                self.ends(node, false);
            }
            27..=31 if steps == 0 => machine.paused = now + 5 * HOUR + hours,
            _ => {}
        }
        self.machines[node].runs.is_some() && self.machines[node].paused <= now
    }

    fn runs(&mut self, node: usize) {
        if !self.is_there(node) {
            return;
        }
        // Whatever comes first for one that stood still.
        if self.rng.chance(50) {
            self.renews(node);
        }
        let now = self.now;
        let process = self.machines[node].runs.as_mut().unwrap();
        if let Some((_, epoch, line)) = process.reading.take_if(|(at, ..)| *at <= now) {
            self.settles(node, epoch, line);
        }
        self.sends(node);
        self.renews(node);
        let (leased, line) = (self.is_leased(node), self.line);
        let later = self.now + self.rng.below(6) * TICK;
        let asks = self.rng.chance(10);
        let machine = &mut self.machines[node];
        let process = machine.runs.as_mut().unwrap();
        let heard = leased && machine.cut_off <= now && machine.deaf <= now;
        if asks && heard && process.reading.is_none() {
            process.reading = Some((later, process.epoch, line));
        }
        // A restore holds the app, or it serves the one from before.
        if self.fence {
            return;
        }
        process.files = self.epoch;
        // Right after a step most depends on who heard of it.
        let soon = self.now < self.since[self.steps()] + 2 * MINUTE;
        for _ in 0..if soon { 8 } else { 2 } {
            let name = self.rng.below(NAMES);
            match self.rng.below(20) {
                0..=2 => self.writes(node),
                3..=4 => {
                    self.reads(node, name);
                }
                5 => {
                    self.files.remove(&name);
                }
                6..=7 => self.signs(node),
                8 => {
                    self.forges();
                    let link = *self.links.last().unwrap();
                    self.follows(node, link);
                }
                9..=13 if !self.links.is_empty() => {
                    let one = self.rng.below(self.links.len() as u64) as usize;
                    let link = self.links[one];
                    self.follows(node, link);
                }
                14..=15 => self.seals_old(node),
                _ => {}
            }
        }
    }

    /// By the bucket alone, while nobody restores the app.
    fn judges(&mut self) {
        if self.fence {
            return;
        }
        let stand = Stand::of(Some(self.line), true);
        let forms: Vec<_> = self.files.values().map(|object| object.form).collect();
        for form in forms {
            let opens = match (stand.reads(form.begins(), true), form) {
                (Reads::Refused, _) => {
                    self.violate(CLEAR);
                    continue;
                }
                (Reads::AsItIs, Form::Plain | Form::Marked) => true,
                (Reads::Opened { oldest }, Form::Sealed(number)) => {
                    (oldest..=self.line.number).contains(&number)
                }
                _ => false,
            };
            if !opens {
                self.violate(NOBODY);
            }
        }
    }

    fn tick(&mut self) {
        self.now += TICK;
        let now = self.now;
        let landed: Vec<_> = self.flying.extract_if(.., |(at, _)| *at <= now).collect();
        for (_, write) in landed {
            self.lands(write);
        }
        let landed: Vec<_> = self.lines.extract_if(.., |(at, ..)| *at <= now).collect();
        for (_, from, to) in landed {
            if self.line == from {
                self.put_line(to);
            }
        }
        self.links.retain(|link| link.expires + SKEW > now);
        let first = self.rng.below(3) as usize;
        for node in 0..3 {
            self.runs((first + node) % 3);
        }
        self.comes_between();
        self.restore_goes_on();
        // Two people can be at it.
        let due: Vec<_> = self.planned.extract_if(.., |(at, ..)| *at <= now).collect();
        for (_, kind, stops) in due {
            self.begins(kind, stops);
        }
        let most = if self.leads == Lead::Overtaken { 1 } else { 2 };
        if self.commands.len() < most && self.planned.is_empty() && self.rng.chance(2) {
            self.begins_a_command();
        }
        self.commands_go_on();
        self.judges();
    }
}

fn run(seed: u64, mutation: Mutation) -> World {
    let mut world = World::new(seed, mutation);
    for _ in 0..RUN {
        world.tick();
        let over = world.steps() == 3 && world.now > world.since[3] + AFTER;
        if world.violation.is_some() || over && world.machines.iter().all(|m| m.paused == 0) {
            break;
        }
    }
    world.seen.finished += usize::from(world.steps() == 3);
    world
}

fn runs(seeds: std::ops::Range<u64>, mutation: Mutation) -> Vec<(u64, Option<&'static str>, Seen)> {
    const THREADS: u64 = 4;
    let part = |first: u64, seeds: std::ops::Range<u64>| {
        let seeds = seeds.clone().skip(first as usize).step_by(THREADS as usize);
        let ends = seeds.map(|seed| {
            let world = run(seed, mutation);
            (seed, world.violation, world.seen)
        });
        ends.collect::<Vec<_>>()
    };
    std::thread::scope(|scope| {
        let parts: Vec<_> = (0..THREADS)
            .map(|first| {
                let seeds = seeds.clone();
                scope.spawn(move || part(first, seeds))
            })
            .collect();
        let ends = parts.into_iter().flat_map(|part| part.join().unwrap());
        ends.collect()
    })
}

#[test]
fn no_file_is_lost_or_left_in_the_clear_and_no_old_link_opens_one() {
    // Fewer do not reach all that is counted below.
    let ends = runs(0..seeds().max(200), Mutation::None);
    let wrong: Vec<_> = ends
        .iter()
        .filter_map(|(seed, violation, _)| Some((*seed, (*violation)?)))
        .collect();
    let total =
        |count: fn(&Seen) -> usize| ends.iter().map(|(.., seen)| count(seen)).sum::<usize>();
    let reached = [
        ("the last step", total(|s| s.finished)),
        ("a step heard late", total(|s| s.heard_late)),
        ("a step never heard", total(|s| s.never_heard)),
        ("back on an old disk", total(|s| s.returned)),
        ("woken after all", total(|s| s.woken)),
        ("a write from before 1", total(|s| s.began_before[0])),
        ("a write from before 2", total(|s| s.began_before[1])),
        ("a write from before 3", total(|s| s.began_before[2])),
        ("a write given up", total(|s| s.given_up_late)),
        ("restored before 1", total(|s| s.restored[0])),
        ("restored before 2", total(|s| s.restored[1])),
        ("restored before 3", total(|s| s.restored[2])),
        ("restored after 3", total(|s| s.restored[3])),
        ("recreated before 1", total(|s| s.recreated[0])),
        ("recreated before 2", total(|s| s.recreated[1])),
        ("recreated before 3", total(|s| s.recreated[2])),
        ("recreated after 3", total(|s| s.recreated[3])),
        ("rotated", total(|s| s.rotated)),
        ("step 1 cut off", total(|s| s.cut[0])),
        ("step 2 cut off", total(|s| s.cut[1])),
        ("step 3 cut off", total(|s| s.cut[2])),
        ("the note of 1 cut off", total(|s| s.note_cut[0])),
        ("the note of 2 cut off", total(|s| s.note_cut[1])),
        ("no answer", total(|s| s.unanswered)),
        ("a command that stands still", total(|s| s.stood_still)),
        ("given up", total(|s| s.given_up)),
        ("step 1 again", total(|s| s.again)),
        ("an open link taken after 1", total(|s| s.open_taken)),
        ("an open link refused", total(|s| s.open_refused)),
        ("an upload refused at its end", total(|s| s.upload_refused)),
        ("a marked file refused", total(|s| s.marked_refused)),
        ("read anew", total(|s| s.anew)),
        ("an old file sealed", total(|s| s.old_sealed)),
        ("files left", total(|s| s.files_left)),
        ("a step saw a restore", total(|s| s.step_saw_restore)),
        ("a restore saw another line", total(|s| s.restore_saw_step)),
        ("a step waited for a lock", total(|s| s.step_waited)),
        ("a restore waited for one", total(|s| s.restore_waited)),
        ("a lock of a restore", total(|s| s.lock_refused)),
        ("a lock taken over", total(|s| s.lock_taken_over)),
        ("too late under a lock", total(|s| s.lock_too_late)),
        ("files looked at again", total(|s| s.looked_again)),
        ("another line under a lock", total(|s| s.line_moved)),
        ("a restore given up", total(|s| s.restore_given_up)),
        ("a restore refused", total(|s| s.restore_refused)),
        ("a node without a lease", total(|s| s.without_a_lease)),
    ];
    assert!(
        wrong.is_empty(),
        "{} by seed: {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(20)]
    );
    let never: Vec<_> = reached.iter().filter(|(_, count)| *count == 0).collect();
    assert!(never.is_empty(), "never reached: {never:?}");
}

/// A precaution that is left out is missed, by what it is there for. The rarest is found by a few
/// in a thousand seeds.
#[test]
fn each_precaution_is_needed() {
    use Mutation as M;
    for (mutation, finds) in [
        (M::NoHour, &[STOPPED, BUCKET][..]),
        (M::NoQuiet, &[STOPPED, BUCKET, NOBODY]),
        (M::NotAskedAgain, &[CLEAR, NOBODY]),
        (M::LargeNotAskedAgain, &[CLEAR, NOBODY]),
        (M::MarkedStored, &[NOBODY]),
        (M::NoLook, &[NOBODY]),
        (M::NotReadAnew, &[BYTES]),
        (M::NoSecondLook, &[OPENS]),
        (M::NoSecondLookAtUploads, &[STORES]),
        (M::SignsAsBefore, &[STOPPED]),
        (M::SignsAsBeforeWithoutALease, &[STOPPED]),
        (M::SecondTimeTheSame, &[STOPPED, BUCKET, NOBODY]),
        (M::RestoreUnseen, &[CLEAR, NOBODY]),
        (M::EpochReadLate, &[CLEAR, NOBODY]),
        (M::NoLock, &[CLEAR, NOBODY]),
        (M::LockOutlasted, &[CLEAR, NOBODY]),
        (M::MarkedRestored, &[NOBODY]),
    ] {
        const PART: u64 = 200;
        let found = (0..30).find_map(|part| {
            let ends = runs(part * PART..(part + 1) * PART, mutation);
            ends.into_iter()
                .find_map(|(seed, what, _)| Some((seed, what?)))
        });
        let (seed, what) = found.unwrap_or_else(|| panic!("{mutation:?} is not missed"));
        assert!(finds.contains(&what), "{mutation:?}, seed {seed}: {what}");
    }
}
