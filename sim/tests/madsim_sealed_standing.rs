//! ADR 0051, sections 8 and 9: what a node makes of what it reads of an app's encryption,
//! in whatever order it comes. The real type (`sealed_state::standing::Standing`) on three
//! nodes, against a bucket whose `state-keys/current` moves forward, is put back, is lost,
//! is forged or may not be read.
//!
//! Modelled: the bucket, the operator who encrypts the app and rotates its key, the leases,
//! restarts with and without the data directory, the heartbeats that say which line a node
//! checked, and the sealed objects that a restore meets. A read takes time: the bucket is
//! asked, things happen, then the answer is settled.
//!
//! - Once the app is encrypted, and every process of then has followed, no object in the clear
//!   is written: judged by the bucket alone.
//! - Once the app is encrypted, no node that was told so makes anything in the clear: by a
//!   line that it read, by the app's floor where the line is absent or denied or says that the
//!   app is not encrypted, by what it
//!   kept, by a live node, or by a sealed object that it met.
//! - No node serves the app beside a line that is behind the furthest that it, or a live
//!   node, checked.
//! - A node that begins a lease epoch writes under no older number than the line had then,
//!   or not at all, whether it may read it or not, unless an older line was put back since and nobody had checked the
//!   later one.
//! - A denied read alone never has an app refused that never was encrypted.
//! - Once all is put right, one read has every node serve the app again, as it stands.
//!
//! The mutants, each a node that leaves one of its questions out, are caught.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;

use wasmkeep_cluster::sealed_state::standing::{
    Answer, Found, KeyFault, Marked, Node, Reason, Standing, Verdict, Writes,
};
use wasmkeep_cluster::sealed_state::{Current, Use};
use wasmkeep_sim::rng::Rng;

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

const RUN: u64 = 4_000;
/// How long a node goes on beside a key that is gone.
const STALE: u64 = 30;

const CLEAR: &str = "a node that was told makes objects in the clear";
const PLAIN: &str = "an object in the clear is written after the app was encrypted";
const BEHIND: &str = "the app is served beside a line that went back";
const OLD: &str = "a node writes under an older number than its epoch began with";
const DENIED: &str = "a denied read refuses an app that never was encrypted";
const FOR_GOOD: &str = "a node does not serve the app again";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutation {
    None,
    /// "Denied" is taken for "not there".
    DeniedIsAbsent,
    /// The app's floor is not asked.
    NoFloor,
    /// What live nodes saw is not asked.
    NoPeers,
    /// What the data directory kept is not read.
    NothingKept,
    /// The sealed object that was met is forgotten at the next read.
    ObjectForgotten,
    /// The bucket is asked once for each process, not for each lease epoch.
    AskedOnce,
    /// A live node that once saw the line bears it out, whether it serves the app or not.
    DiskBelieved,
    /// A line that says "not encrypted" is believed, whatever the floor said.
    LineBelieved,
}

/// What there is of the line, to somebody who may read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shown {
    /// The true one.
    True,
    /// An earlier one.
    Back(Option<Current>),
    /// One that no key of the app made.
    Forged(Current),
}

/// An answer that is on its way.
struct Reading {
    /// It comes then, of a read in this epoch that began then.
    at: u64,
    epoch: u64,
    began: u64,
    answer: Answer<&'static str>,
    /// Whether it tells that the app is, or may be, encrypted.
    told: bool,
    /// What the live nodes had checked, asked or not.
    peers: Vec<(Current, String)>,
    /// The lines by which another node served the app in the clear just then, and rightly.
    vouched: Vec<Current>,
}

struct Process {
    standing: Standing<&'static str>,
    /// The app's floor was marked when it began: it read that before anything else.
    marked: bool,
    /// It checked a line itself, and holds its key.
    checked: bool,
    /// And nobody told it since how the app stands: a line that says "encrypted", or a live
    /// node that serves the app in the clear by the line that it read. One that only says
    /// that it saw that line, on its old disk, tells nothing.
    blind: bool,
    epoch: u64,
    /// The line when that epoch began, if the bucket had it.
    began_with: Option<Current>,
    /// Its last read told it that the app is encrypted: what the bucket said, whatever a
    /// mutant made of it.
    told: bool,
    /// The sealed object that it met.
    met: Option<u64>,
    /// A read that is under way: when it is settled, with what, and whether that tells it
    /// so.
    reading: Option<Reading>,
}

struct Machine {
    /// `None`: stopped.
    runs: Option<Process>,
    /// The furthest line that its data directory has.
    kept: Option<Current>,
    epochs: u64,
    /// Its credentials do not reach the app's keys, nor, now and then, the floor.
    denied: bool,
    floor_denied: bool,
    /// The secrets key it was given does not open the app's.
    lacks: bool,
}

struct World {
    mutation: Mutation,
    rng: Rng,
    now: u64,
    machines: Vec<Machine>,
    /// Every line there was, the true one last.
    lines: Vec<Current>,
    shown: Shown,
    marked: bool,
    key_missing: bool,
    /// Sealed objects of the history, by number; one of another app.
    objects: BTreeSet<u64>,
    stray: bool,
    /// This run never encrypts the app.
    never: bool,
    /// Somebody took the mark off the floor of an encrypted app, with an older line put back:
    /// what stays open. A node that never saw the app then serves it in the clear, until it
    /// meets a sealed object.
    robbed: bool,
    /// The app is encrypted, and every process that ran then has followed: `state seal` ended.
    converted: bool,
    violation: Option<&'static str>,
    seen: Seen,
}

#[derive(Debug, Default)]
struct Seen {
    sealed: usize,
    rotated: usize,
    back: usize,
    refused: usize,
    met: usize,
    denied: usize,
    kept: usize,
    peers: usize,
    healed: usize,
    half_way: usize,
    given_up: usize,
    robbed: usize,
}

fn is_sealed(line: &Current) -> bool {
    line.used > Use::Unused
}

/// Whether an answer says that the app is encrypted, or that it may be.
fn tells(answer: &Answer<&'static str>) -> bool {
    let line = match &answer.line {
        Found::Line(line, key) => is_sealed(line) && !matches!(key, Err(KeyFault::Forged(_))),
        Found::Absent | Found::NoKey | Found::Denied(_) => answer.floor == Some(Marked::Sealed),
        Found::Broken(_) => false,
    };
    line || answer.peers.iter().any(|(line, _)| is_sealed(line))
}

const NODE: Node = Node {
    asks: true,
    serves: true,
    stale_ms: STALE,
};

impl World {
    fn new(seed: u64, mutation: Mutation) -> Self {
        let mut rng = Rng::new(seed);
        let never = rng.chance(30);
        let machine = || Machine {
            runs: None,
            kept: None,
            epochs: 0,
            denied: false,
            floor_denied: false,
            lacks: false,
        };
        Self {
            mutation,
            rng,
            now: 0,
            machines: (0..3).map(|_| machine()).collect(),
            lines: Vec::new(),
            shown: Shown::True,
            marked: false,
            key_missing: false,
            objects: BTreeSet::new(),
            stray: false,
            never,
            robbed: false,
            converted: false,
            violation: None,
            seen: Seen::default(),
        }
    }

    fn truth(&self) -> Option<Current> {
        self.lines.last().copied()
    }

    fn is_sealed(&self) -> bool {
        self.truth().is_some_and(|line| line.used > Use::Unused)
    }

    fn violate(&mut self, what: &'static str) {
        self.violation.get_or_insert(what);
    }

    /// What the live nodes but `not` say that they checked.
    fn peers(&self, not: usize) -> Vec<(Current, String)> {
        let nodes = self.machines.iter().enumerate();
        let nodes = nodes.filter(|(n, _)| *n != not);
        nodes
            .filter_map(|(n, m)| Some((m.runs.as_ref()?.standing.furthest()?, n.to_string())))
            .collect()
    }

    /// The bucket's answer to `node` as of now.
    fn answer(&self, node: usize, mutation: Mutation) -> Answer<&'static str> {
        let machine = &self.machines[node];
        let process = machine.runs.as_ref().unwrap();
        let there = match process.standing.met() {
            Some(Reason::Met { number, .. }) => {
                let stays = self.stray && *number == u64::MAX || self.objects.contains(number);
                Some(stays && mutation != Mutation::ObjectForgotten)
            }
            _ => None,
        };
        let line = self.line(node, mutation);
        let floor = if mutation == Mutation::NoFloor {
            None
        } else if let Found::Line(line, _) = &line {
            // Of a line that says "not encrypted", what the node read at its start.
            let half_way = line.used == Use::Unused && process.marked && self.marked;
            (half_way && mutation != Mutation::LineBelieved).then_some(Marked::Sealed)
        } else if machine.denied && machine.floor_denied {
            Some(Marked::Unclear)
        } else if self.marked {
            Some(Marked::Sealed)
        } else {
            Some(Marked::Never)
        };
        let peers = match mutation {
            Mutation::NoPeers => Vec::new(),
            _ => self.peers(node),
        };
        // As a heartbeat says it: what the process checked itself, and only while it serves.
        let others = self.machines.iter().enumerate().filter(|(n, _)| *n != node);
        let serving = others.filter_map(|(_, machine)| {
            let process = machine.runs.as_ref()?;
            let standing = &process.standing;
            let serves = standing.reason().is_none() && standing.denied().is_none();
            let word = match mutation {
                Mutation::DiskBelieved => true,
                _ => serves && process.checked,
            };
            word.then(|| standing.furthest()).flatten()
        });
        Answer {
            line,
            floor,
            peers,
            serving: serving.collect(),
            there,
        }
    }

    fn line(&self, node: usize, mutation: Mutation) -> Found<&'static str> {
        let machine = &self.machines[node];
        if machine.denied {
            return match mutation {
                Mutation::DeniedIsAbsent => Found::Absent,
                _ => Found::Denied("denied"),
            };
        }
        let of = |line: Option<Current>| match line {
            None => Found::Absent,
            Some(line) if machine.lacks => {
                let (number, under) = (line.number, vec!["other".to_owned()]);
                Found::Line(line, Err(KeyFault::OtherSecrets { number, under }))
            }
            Some(line) if self.key_missing && Some(line) == self.truth() => {
                Found::Line(line, Err(KeyFault::Missing("missing")))
            }
            Some(line) => Found::Line(line, Ok(())),
        };
        match self.shown {
            Shown::True => of(self.truth()),
            Shown::Back(line) => of(line),
            Shown::Forged(line) => Found::Line(line, Err(KeyFault::Forged("forged"))),
        }
    }

    /// `node` asks the bucket, and has the answer some time later.
    fn asks(&mut self, node: usize) {
        let answer = self.answer(node, self.mutation);
        let right = self.answer(node, Mutation::None);
        // The mark is gone: nobody encrypts the app any more, and the node forgets it.
        let marked = self.marked;
        let others = self.machines.iter().enumerate().filter(|(n, _)| *n != node);
        let vouched = others.filter_map(|(_, machine)| {
            let process = machine.runs.as_ref()?;
            let serves = !process.blind && process.standing.writes() == Writes::Plain;
            serves.then(|| process.standing.furthest()).flatten()
        });
        let vouched = vouched.collect();
        let takes = self.rng.below(4);
        let now = self.now;
        let process = self.machines[node].runs.as_mut().unwrap();
        process.marked &= marked;
        process.blind &= marked;
        process.reading = Some(Reading {
            at: now + takes,
            epoch: process.epoch,
            began: now,
            answer,
            told: tells(&right),
            peers: right.peers,
            vouched,
        });
    }

    fn settles(&mut self, node: usize) {
        let now = self.now;
        let sealed = self.is_sealed();
        let machine = &mut self.machines[node];
        let process = machine.runs.as_mut().unwrap();
        let due = process.reading.take_if(|reading| reading.at <= now);
        let Some(reading) = due else {
            return;
        };
        let Reading {
            epoch,
            began,
            answer,
            told,
            peers,
            vouched,
            ..
        } = reading;
        process.told = told;
        if let Found::Line(line, key) = &answer.line {
            let alike = vouched.contains(line);
            let sealed = is_sealed(line) && !matches!(key, Err(KeyFault::Forged(_)));
            process.blind &= !(alike || sealed);
        }
        self.seen.denied += usize::from(matches!(answer.line, Found::Denied(_)));
        self.seen.peers += answer.peers.len();
        // What it must not be served beside.
        let shown = match &answer.line {
            Found::Line(line, _) => Some(Some(*line)),
            Found::Absent => Some(None),
            _ => None,
        };
        let furthest = process.standing.furthest().into_iter().chain(machine.kept);
        let furthest: Vec<Current> = furthest
            .chain(peers.iter().map(|(line, _)| *line))
            .collect();
        let behind = shown.is_some_and(|line| {
            let mut furthest = furthest.iter();
            furthest.any(|seen| line.is_none_or(|line| line.is_behind(seen)))
        });
        let only_denied = matches!(answer.line, Found::Denied(_))
            && answer.floor == Some(Marked::Never)
            && process.standing.reason().is_none()
            && process.standing.waiting().is_none();
        let verdict: Verdict<&'static str> = process.standing.judge(epoch, answer);
        if let Some(line) = verdict.checked() {
            process.checked = true;
            self.seen.kept += usize::from(machine.kept != Some(line));
            machine.kept = Some(line);
        }
        process.standing.settle(epoch, began, now, verdict);
        let refused = process.standing.reason().is_some();
        self.seen.refused += usize::from(refused);
        let half_way = process.standing.reason() == Some(&Reason::HalfWay);
        self.seen.half_way += usize::from(half_way);
        if behind && !refused {
            self.violate(BEHIND);
        }
        if only_denied && refused && !sealed && furthest.iter().all(|line| !is_sealed(line)) {
            self.violate(DENIED);
        }
    }

    /// `node` acquires an actor, restores it and writes.
    fn works(&mut self, node: usize) {
        let once = self.mutation == Mutation::AskedOnce;
        let process = self.machines[node].runs.as_mut().unwrap();
        let known =
            process.standing.is_of(process.epoch) || (once && process.standing.epoch().is_some());
        if process.reading.is_some() {
            return;
        }
        if !known {
            return self.asks(node);
        }
        // Its history has a sealed object that the line does not explain.
        let line = process.standing.line();
        let unexplained = |number: &u64| line.is_none_or(|line| *number > line.number);
        let object = if self.stray && self.rng.chance(20) {
            Some(u64::MAX)
        } else if self.rng.chance(50) {
            self.objects.iter().copied().find(unexplained)
        } else {
            // Another actor's, with none of these.
            None
        };
        let process = self.machines[node].runs.as_mut().unwrap();
        if let Some(number) = object {
            // Whoever meets one asks once more, and refuses the app if that does not
            // explain it. Here the refusal comes first, which is no less strict.
            if process.standing.reason().is_none() {
                self.seen.met += 1;
                process.met = Some(number);
                process.standing.meets(Reason::Met {
                    path: String::new(),
                    number,
                    id: String::new(),
                    above: false,
                });
            }
            return self.asks(node);
        }
        let process = self.machines[node].runs.as_ref().unwrap();
        let began_with = process.began_with;
        // What it knows, or would without the mutation: by its last read, by what it or its
        // data directory saw, by the object that it met and that is still there.
        let met = process
            .met
            .is_some_and(|n| self.objects.contains(&n) && unexplained(&n));
        let saw = process.standing.furthest().or(self.machines[node].kept);
        // One that began with a marked floor may write in the clear only by the word of a node
        // that ran the app before.
        let told = process.told || met || saw.is_some_and(|line| is_sealed(&line)) || process.blind;
        match process.standing.writes() {
            Writes::Plain => {
                // By what is in the bucket alone, whatever anybody knew.
                if self.converted {
                    self.violate(PLAIN);
                }
                if self.is_sealed() && told {
                    self.violate(CLEAR);
                }
                if began_with.is_some_and(|line| line.used > Use::Unused) {
                    self.violate(OLD);
                }
            }
            Writes::Under(number) => {
                let refused = process.standing.reason().is_some();
                let old = began_with.is_some_and(|line| number < line.number);
                if old && !refused {
                    self.violate(OLD);
                }
                self.objects.insert(number);
            }
            Writes::Not(_) => {}
        }
    }

    fn starts(&mut self, node: usize) {
        let kept = self.machines[node].kept;
        let mut standing = Standing::new(NODE);
        if self.mutation != Mutation::NothingKept {
            standing.saw_before(kept);
        }
        self.machines[node].runs = Some(Process {
            standing,
            marked: self.marked,
            blind: self.marked,
            checked: false,
            epoch: 0,
            began_with: None,
            told: false,
            met: None,
            reading: None,
        });
        self.begins(node);
    }

    /// A lease epoch begins: what was known before does not count.
    fn begins(&mut self, node: usize) {
        let truth = self.truth();
        let whole = self.shown == Shown::True;
        let machine = &mut self.machines[node];
        machine.epochs += 1;
        let process = machine.runs.as_mut().unwrap();
        process.epoch = machine.epochs;
        process.reading = None;
        process.began_with = truth.filter(|_| whole);
    }

    /// Whoever encrypts the app and rotates its key: nothing beside a line that is not the
    /// true one, nor beside a node that could not follow.
    fn operator(&mut self) {
        if self.never || self.shown != Shown::True || self.key_missing {
            return;
        }
        let ready = self.machines.iter().all(|machine| {
            let may = !machine.denied && !machine.lacks;
            machine.runs.as_ref().is_none_or(|process| {
                let reason = process.standing.reason();
                let ready = reason.is_none_or(|reason| *reason == Reason::HalfWay);
                may && process.standing.epoch().is_some() && ready
            })
        });
        let next = match self.truth() {
            None => Current {
                number: 0,
                oldest: 0,
                used: Use::Unused,
            },
            Some(line) if line.used == Use::Unused => {
                if !ready {
                    return;
                }
                // The mark first, and then the nodes are asked again.
                if !self.marked {
                    self.marked = true;
                    return;
                }
                // Or it is given up, as nothing is encrypted yet.
                if self.rng.chance(30) {
                    self.marked = false;
                    self.seen.given_up += 1;
                    return;
                }
                self.seen.sealed += 1;
                Current {
                    used: Use::Sealed,
                    ..line
                }
            }
            Some(line) => {
                self.seen.rotated += 1;
                Current {
                    number: line.number + 1,
                    ..line
                }
            }
        };
        self.lines.push(next);
    }

    /// Somebody writes to the bucket who should not, or somebody puts it right.
    fn bucket(&mut self) {
        self.shown = match self.rng.below(4) {
            0 if self.lines.len() > 1 => {
                self.seen.back += 1;
                let at = self.rng.below(self.lines.len() as u64 - 1) as usize;
                Shown::Back(Some(self.lines[at]))
            }
            1 if !self.lines.is_empty() => {
                self.seen.back += 1;
                Shown::Back(None)
            }
            2 => Shown::Forged(Current {
                number: self.rng.below(3),
                oldest: 0,
                used: Use::Sealed,
            }),
            _ => Shown::True,
        };
        if matches!(self.shown, Shown::Back(_)) && self.is_sealed() && self.rng.chance(30) {
            (self.robbed, self.marked) = (true, false);
            self.seen.robbed += 1;
        }
        self.gives_back();
        if self.shown != Shown::True {
            // What a node may read now is not what its epoch began with.
            for machine in &mut self.machines {
                if let Some(process) = &mut machine.runs {
                    process.began_with = None;
                }
            }
        }
    }

    /// Whoever puts the true line back puts the mark back too.
    fn gives_back(&mut self) {
        if self.shown == Shown::True && std::mem::take(&mut self.robbed) {
            self.marked = true;
        }
    }

    fn tick(&mut self) {
        self.now += 1;
        for node in 0..3 {
            if self.machines[node].runs.is_none() {
                if self.rng.chance(5) {
                    self.starts(node);
                }
                continue;
            }
            self.settles(node);
            match self.rng.below(400) {
                0..=2 => self.machines[node].runs = None,
                // With an empty data directory.
                3 => {
                    self.machines[node].runs = None;
                    self.machines[node].kept = None;
                }
                4..=9 => self.begins(node),
                10..=59 => {
                    let process = self.machines[node].runs.as_ref().unwrap();
                    if process.reading.is_none() {
                        self.asks(node);
                    }
                }
                60..=179 => self.works(node),
                _ => {}
            }
        }
        let follows = |machine: &Machine| {
            let under = |p: &Process| matches!(p.standing.writes(), Writes::Under(_));
            machine.runs.as_ref().is_none_or(under)
        };
        let follow = self.is_sealed() && self.machines.iter().all(follows);
        self.converted = !self.robbed && (self.converted || follow);
        let node = self.rng.below(3) as usize;
        match self.rng.below(1_000) {
            0..=9 => self.operator(),
            10..=13 => self.bucket(),
            14..=30 => {
                self.shown = Shown::True;
                self.gives_back();
            }
            31..=33 => self.machines[node].denied = true,
            34..=43 => self.machines[node].denied = false,
            44..=46 => self.machines[node].floor_denied = true,
            47..=56 => self.machines[node].floor_denied = false,
            57..=58 => self.machines[node].lacks = true,
            59..=70 => self.machines[node].lacks = false,
            71..=72 => self.key_missing = true,
            73..=82 => self.key_missing = false,
            83 => self.stray = true,
            84..=90 => self.stray = false,
            91..=92 => self.heals(),
            _ => {}
        }
    }

    /// Everything is put right, and each node asks once: as whoever repairs it sees.
    fn heals(&mut self) {
        self.shown = Shown::True;
        self.gives_back();
        (self.key_missing, self.stray) = (false, false);
        // Whoever was stopped between the mark and the line goes on.
        if self.marked && !self.is_sealed() {
            let line = self.truth().unwrap();
            let used = Use::Sealed;
            self.lines.push(Current { used, ..line });
        }
        for machine in &mut self.machines {
            (machine.denied, machine.floor_denied, machine.lacks) = (false, false, false);
        }
        for node in 0..3 {
            let answer = match &mut self.machines[node].runs {
                None => continue,
                Some(process) => {
                    process.reading = None;
                    self.answer(node, Mutation::None)
                }
            };
            let (now, truth) = (self.now, self.truth());
            let process = self.machines[node].runs.as_mut().unwrap();
            let verdict = process.standing.judge(process.epoch, answer);
            process.standing.settle(process.epoch, now, now, verdict);
            let expected = truth.filter(|line| line.used > Use::Unused);
            (process.told, process.met) = (expected.is_some(), None);
            let writes = process.standing.writes();
            let right = match expected {
                None => writes == Writes::Plain,
                Some(line) => writes == Writes::Under(line.number),
            };
            if process.standing.reason().is_some() || !right {
                self.violate(FOR_GOOD);
            }
            self.seen.healed += 1;
        }
    }
}

fn run(seed: u64, mutation: Mutation) -> World {
    let mut world = World::new(seed, mutation);
    while world.now < RUN && world.violation.is_none() {
        world.tick();
    }
    if world.violation.is_none() {
        world.heals();
    }
    world
}

#[test]
fn a_node_that_was_told_makes_nothing_in_the_clear_and_serves_nothing_that_went_back() {
    let mut all = Seen::default();
    for seed in 0..seeds() {
        let world = run(seed, Mutation::None);
        assert_eq!(world.violation, None, "seed {seed}");
        let seen = world.seen;
        all.sealed += seen.sealed;
        all.rotated += seen.rotated;
        all.back += seen.back;
        all.refused += seen.refused;
        all.met += seen.met;
        all.denied += seen.denied;
        all.kept += seen.kept;
        all.peers += seen.peers;
        all.healed += seen.healed;
        all.half_way += seen.half_way;
        all.given_up += seen.given_up;
        all.robbed += seen.robbed;
    }
    let reached = [
        all.sealed,
        all.rotated,
        all.back,
        all.refused,
        all.met,
        all.denied,
        all.kept,
        all.peers,
        all.healed,
        all.half_way,
        all.given_up,
        all.robbed,
    ];
    assert!(reached.iter().all(|n| *n > 0), "{all:?}");
}

fn caught(mutation: Mutation, violation: &str) {
    caught_within(seeds(), mutation, violation);
}

fn caught_within(seeds: u64, mutation: Mutation, violation: &str) {
    let found: BTreeSet<_> = (0..seeds)
        .filter_map(|seed| run(seed, mutation).violation)
        .collect();
    assert!(found.contains(violation), "{mutation:?}: {found:?}");
}

#[test]
fn a_node_that_takes_denied_for_absent_is_caught() {
    caught(Mutation::DeniedIsAbsent, PLAIN);
}

#[test]
fn a_node_that_does_not_ask_the_floor_is_caught() {
    caught(Mutation::NoFloor, CLEAR);
}

#[test]
fn a_node_that_does_not_ask_the_live_ones_is_caught() {
    caught(Mutation::NoPeers, BEHIND);
}

#[test]
fn a_node_that_forgets_what_it_saw_is_caught() {
    caught(Mutation::NothingKept, BEHIND);
}

#[test]
fn a_node_that_forgets_the_object_it_met_is_caught() {
    // Rare: 22 of the first 20,000 seeds show it, the first of them 1754.
    caught_within(seeds().max(3_000), Mutation::ObjectForgotten, CLEAR);
}

#[test]
fn a_node_that_takes_what_another_kept_for_its_word_is_caught() {
    caught(Mutation::DiskBelieved, CLEAR);
}

#[test]
fn a_node_that_believes_a_line_against_the_floor_is_caught() {
    caught(Mutation::LineBelieved, CLEAR);
}

#[test]
fn a_node_that_asks_once_for_each_process_is_caught() {
    caught(Mutation::AskedOnce, OLD);
}
