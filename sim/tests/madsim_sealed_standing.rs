//! ADR 0051, sections 8 and 9: what a node makes of what it reads of an app's encryption,
//! in whatever order it comes. The real type (`sealed_state::standing::Standing`) on three
//! nodes, against a bucket whose `state-keys/current` moves forward, is put back, is lost,
//! is forged or may not be read.
//!
//! Modelled: the bucket, the operator who encrypts the app and rotates its key, the leases,
//! restarts with and without the data directory, processes that stand still and wake, the
//! heartbeats that say which line a node checked, how old they are when a node goes by them,
//! and the sealed objects that a restore meets. A read takes time: the bucket is asked, things
//! happen, then the answer is settled.
//!
//! - Once the app is encrypted, and every process of then has followed, no object in the clear
//!   is written: judged by the bucket alone.
//! - Once the app is encrypted, no node that was told so makes anything in the clear: by a
//!   line that it read, by the app's floor where the line is absent or denied or says that the
//!   app is not encrypted, by what it
//!   kept, by a live node, at the moment on at which it reads that, or by a sealed object that
//!   it met.
//! - No node serves the app beside a line that is behind the furthest that it, or a live
//!   node, checked.
//! - A node that begins a lease epoch writes under no older number than the line had then,
//!   or not at all, whether it may read it or not, unless an older line was put back since and nobody had checked the
//!   later one.
//! - A denied read alone never has an app refused that never was encrypted, nor at once one
//!   that a node serves encrypted.
//! - Once all is put right, one read has every node serve the app again, as it stands.
//!
//! The mutants, each a node that leaves one of its questions out, are caught.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;

use wasmkeep_cluster::sealed_state::standing::{
    Answer, Found, KeyFault, Marked, Node, Peers, Reason, Since, Standing, Verdict, Writes,
    is_renewed,
};
use wasmkeep_cluster::sealed_state::{Current, HALF_WAY, SealedState, Use};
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
/// How often a node writes its heartbeat, and for how long one is believed.
const BEAT: u64 = 5;
const BELIEVED: u64 = 25;
/// Every so many heartbeats it lists all nodes; at the others it reads those that it knows.
const LISTS_EVERY: u64 = 10;

const CLEAR: &str = "a node that was told makes objects in the clear";
const PLAIN: &str = "an object in the clear is written after the app was encrypted";
const BEHIND: &str = "the app is served beside a line that went back";
const OLD: &str = "a node writes under an older number than its epoch began with";
const DENIED: &str = "a denied read refuses an app that never was encrypted";
const AT_ONCE: &str = "one denied read has a node refuse an app that it serves encrypted";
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
    /// A new lease epoch goes by what was heard of the others before it.
    OldWords,
    /// The same only where the app's floor has no mark: as in 0.23.1.
    OldWordsUnmarked,
    /// It goes by the nodes that it knows, once it read each: one that took another's place
    /// is not among them.
    KnownNodesOnly,
    /// What is heard counts at the next look only.
    HeardLater,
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
    /// The bucket denied it, whatever a mutant made of that.
    denied: bool,
    /// The other nodes were heard anew for it.
    anew: bool,
    /// What the live nodes said that they had checked, asked or not.
    peers: Vec<(Current, String)>,
}

/// What a run is led to, since chance alone comes there once in thousands of runs: a node is
/// away for the whole conversion, and comes back on its old disk once an older line was put
/// back and every other node was replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Story {
    None,
    /// Node 0 is to check the first line, and to stop then.
    ToLeave,
    /// It is away until the app is converted.
    Away,
    /// All started again beside the older line; until then nobody mends anything.
    Back(u64),
    /// Node 0 is to run the app in the clear, and to stand still then.
    ToPause,
    /// It stands still until the app is converted.
    Paused,
    /// It woke beside the older line, and beside nodes that saw the later one. At that time
    /// they are replaced by nodes with an empty disk.
    Woken(u64),
    /// It wakes then, beside the older line, and knows nothing newer of the others than from
    /// before it stood still.
    Wakes(u64),
}

/// A node's heartbeat in the bucket, which outlives the process that wrote it.
#[derive(Debug, Clone)]
struct Beat {
    /// The node's name.
    name: u64,
    process: String,
    at: u64,
    /// The line of it that is about the app's encryption, as text.
    text: String,
}

/// The last heartbeat of another node that a process read.
#[derive(Debug, Clone)]
struct Heard {
    beat: Beat,
    renewed: bool,
}

/// The secrets key that a node was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Given {
    /// The one that the app's data keys are wrapped under.
    Right,
    Another,
    None,
    /// The right one, and the copy that it opens is damaged.
    Damaged,
}

struct Process {
    standing: Standing<&'static str>,
    /// The app's floor was marked when it began: it read that before anything else.
    marked: bool,
    /// The numbers of the data keys that it opened.
    held: BTreeSet<u64>,
    /// Its token, and what it heard of the others.
    token: String,
    /// The names of the nodes that it knows, by the last listing: between two it reads those.
    knows: BTreeSet<u64>,
    /// The lease epochs in which it last read their heartbeats, and listed all.
    heard_in: Option<u64>,
    listed_in: Option<u64>,
    /// When it listed all, a node was live that saw the app encrypted.
    knew_then: bool,
    /// It wrote in the clear once, whatever became of that.
    ran: bool,
    /// It had a sign that somebody encrypts the app: a mark, or it refused the app.
    had_a_sign: bool,
    heard: Vec<Option<Heard>>,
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
    /// The node that runs here: another one after it was replaced.
    name: u64,
    /// `None`: stopped.
    runs: Option<Process>,
    /// Its process stands still until then, and its clock does not.
    paused: u64,
    /// The furthest line that its data directory has.
    kept: Option<Current>,
    epochs: u64,
    /// Its credentials do not reach the app's keys, nor, now and then, the floor.
    denied: bool,
    floor_denied: bool,
    given: Given,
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
    /// Somebody took the mark off the floor of an encrypted app, with an older line put back.
    robbed: bool,
    /// A node began beside an older line when nobody was live that saw the app encrypted, and
    /// it ran the app before or the mark was gone too: what stays open.
    forgotten: bool,
    /// `state seal` ended: the app is encrypted, and the heartbeat of every node that may
    /// live said that it encrypts all that it writes.
    converted: bool,
    story: Story,
    /// By node, as the bucket has them.
    beats: Vec<Option<Beat>>,
    processes: u64,
    /// The names that were given.
    names: u64,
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
    converted: usize,
    vouched: usize,
    no_key: usize,
    told: usize,
    woken: usize,
    anew: usize,
}

fn is_sealed(line: &Current) -> bool {
    line.used > Use::Unused
}

/// Whether an answer says that the app is encrypted, or that it may be.
fn tells(answer: &Answer<&'static str>) -> bool {
    let line = match &answer.line {
        Found::Line(line, key) => is_sealed(line) && !matches!(key, Err(KeyFault::Forged(_))),
        Found::Absent | Found::NoKey | Found::Denied(_) => answer.floor == Marked::Sealed,
        Found::Broken(_) => false,
    };
    line || answer.peers.seen.iter().any(|(line, _)| is_sealed(line))
}

const NODE: Node = Node {
    asks: true,
    serves: true,
    serves_files: true,
    stale_ms: STALE,
};

impl World {
    fn new(seed: u64, mutation: Mutation) -> Self {
        let mut rng = Rng::new(seed);
        let never = rng.chance(30);
        let story = match rng.below(10) {
            _ if never => Story::None,
            0..=2 => Story::ToLeave,
            3..=5 => Story::ToPause,
            _ => Story::None,
        };
        let machine = |name| Machine {
            name,
            runs: None,
            paused: 0,
            kept: None,
            epochs: 0,
            denied: false,
            floor_denied: false,
            given: Given::Right,
        };
        Self {
            mutation,
            rng,
            now: 0,
            machines: (0..3).map(machine).collect(),
            lines: Vec::new(),
            shown: Shown::True,
            marked: false,
            key_missing: false,
            objects: BTreeSet::new(),
            stray: false,
            never,
            robbed: false,
            forgotten: false,
            converted: false,
            story,
            beats: vec![None; 3],
            processes: 0,
            names: 3,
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

    /// `node` writes its heartbeat.
    fn beats(&mut self, node: usize) {
        let process = self.machines[node].runs.as_ref().unwrap();
        let said = SealedState {
            seals: match process.standing.writes() {
                Writes::Under(number) => Some(number),
                Writes::Plain | Writes::Not(_) => None,
            },
            ..process
                .standing
                .says(process.held.iter().copied().collect(), Some(process.epoch))
        };
        self.beats[node] = Some(Beat {
            name: self.machines[node].name,
            process: process.token.clone(),
            at: self.now,
            text: said.line(),
        });
    }

    /// `node` reads the heartbeats of the others: of all that there are, or of those that it
    /// knows.
    fn hears(&mut self, node: usize, all: bool) {
        let beats = self.beats.clone();
        let somebody_knows = self.somebody_knows();
        let process = self.machines[node].runs.as_mut().unwrap();
        if all {
            process.knows = beats.iter().flatten().map(|beat| beat.name).collect();
            process.listed_in = Some(process.epoch);
            process.knew_then = somebody_knows;
        }
        for (other, beat) in beats.into_iter().enumerate() {
            let known = |beat: &Beat| other != node && process.knows.contains(&beat.name);
            let Some(beat) = beat.filter(known) else {
                continue;
            };
            let before = process.heard[other].as_ref();
            let before = before.map(|h| (Some(h.beat.process.as_str()), h.beat.at, h.renewed));
            let renewed = is_renewed(before, (Some(&beat.process), beat.at));
            process.heard[other] = Some(Heard { beat, renewed });
        }
        process.heard_in = Some(process.epoch);
        if !matches!(self.mutation, Mutation::HeardLater | Mutation::NoPeers) {
            let seen = self.peers(node, self.mutation).seen;
            let process = self.machines[node].runs.as_mut().unwrap();
            process.standing.hears(&seen);
        }
    }

    /// The heartbeats of nodes that may live, by the bucket.
    fn live(&self) -> Vec<SealedState> {
        let beats = self.beats.iter().flatten();
        let live = beats.filter(|beat| beat.at + BELIEVED > self.now);
        live.map(|beat| SealedState::parse(&beat.text).unwrap())
            .collect()
    }

    /// Whether a node that may live says that it saw the app encrypted.
    fn somebody_knows(&self) -> bool {
        self.live().iter().any(|said| {
            let line = said.seen.as_ref().and_then(Current::seen);
            line.is_some_and(|line| is_sealed(&line))
        })
    }

    /// What `node` believes of the others.
    fn peers(&self, node: usize, mutation: Mutation) -> Peers {
        if mutation == Mutation::NoPeers {
            return Peers::default();
        }
        let process = self.machines[node].runs.as_ref().unwrap();
        let live = process.heard.iter().filter_map(|heard| {
            let heard = heard.as_ref()?;
            let state = SealedState::parse(&heard.beat.text).unwrap();
            let believed = heard.beat.at + BELIEVED > self.now;
            believed.then(|| (heard.beat.name.to_string(), state, heard.renewed))
        });
        let live: Vec<_> = live.collect();
        let said = live
            .iter()
            .map(|(id, state, renewed)| (id.as_str(), state, *renewed));
        let mut peers = Peers::of(said);
        if mutation == Mutation::DiskBelieved {
            peers.serving = peers.seen.iter().map(|(line, _)| *line).collect();
        }
        peers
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
        // Of a line that was read, what the node read at its start; of a denied one, now. And
        // now too of one that says that the app is not encrypted, in a new lease epoch.
        let now = match self.marked {
            true => Marked::Sealed,
            false => Marked::Never,
        };
        let marked = match &line {
            Found::Denied(_) if machine.floor_denied => Marked::Unclear,
            Found::Denied(_) if self.marked => Marked::Sealed,
            Found::Denied(_) => Marked::Never,
            _ if process.marked && self.marked => Marked::Sealed,
            Found::Absent | Found::NoKey if !process.standing.given_in(process.epoch) => now,
            Found::Line(line, _)
                if line.used == Use::Unused && !process.standing.given_in(process.epoch) =>
            {
                now
            }
            _ => Marked::Never,
        };
        let unused = matches!(&line, Found::Line(line, _) if line.used == Use::Unused);
        let floor = match mutation {
            Mutation::NoFloor => Marked::Never,
            Mutation::LineBelieved if unused => Marked::Never,
            _ => marked,
        };
        Answer {
            line,
            floor,
            peers: self.peers(node, mutation),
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
            Some(line) => {
                let missing = self.key_missing && Some(line) == self.truth();
                let key = match machine.given {
                    // It asks for no key of an app that is not encrypted.
                    Given::None if line.used == Use::Unused => Err(KeyFault::NoSecrets("none")),
                    _ if missing => Err(KeyFault::Missing("missing")),
                    Given::Another | Given::None => Err(KeyFault::OtherSecrets {
                        number: line.number,
                        under: vec!["00000000000000ff".to_owned()],
                    }),
                    Given::Damaged => Err(KeyFault::Broken("damaged")),
                    Given::Right => Ok(()),
                };
                Found::Line(line, key)
            }
        };
        match self.shown {
            Shown::True => of(self.truth()),
            Shown::Back(line) => of(line),
            Shown::Forged(line) => Found::Line(line, Err(KeyFault::Forged("forged"))),
        }
    }

    /// `node` asks the bucket, and has the answer some time later.
    fn asks(&mut self, node: usize) {
        self.asks_again(node, false);
    }

    /// `anew`: it heard the others right before, all that there are.
    fn asks_again(&mut self, node: usize, anew: bool) {
        let mut answer = self.answer(node, self.mutation);
        let right = self.answer(node, Mutation::None);
        let process = self.machines[node].runs.as_ref().unwrap();
        answer.peers.since = match self.mutation {
            _ if anew => Since::Asked,
            Mutation::OldWords => Since::Asked,
            Mutation::OldWordsUnmarked => Since::Lease,
            Mutation::KnownNodesOnly if process.heard_in == Some(process.epoch) => Since::Lease,
            _ if process.listed_in == Some(process.epoch) => Since::Lease,
            _ => Since::Unknown,
        };
        // What stays open: no node is live that saw the app encrypted, and what is in the bucket
        // says that it is not. A node that begins then goes by that, or by what it ran before,
        // and others take its word, until one starts whose disk knows better. "Is live": in the
        // bucket when this node lists all, in this lease epoch, or for this look.
        let known = match process.listed_in == Some(process.epoch) && !anew {
            true if !process.had_a_sign => process.knew_then,
            _ => self.somebody_knows(),
        };
        let begins = !process.standing.given_in(process.epoch);
        // With the mark there, one that never ran the app has to refuse it all the same.
        let goes_by_it = !self.marked || process.ran;
        if begins && goes_by_it && self.shown != Shown::True && !known {
            self.forgotten = true;
        }
        // The mark is gone: nobody encrypts the app any more, and the node forgets it.
        let marked = self.marked;
        let takes = self.rng.below(4);
        let now = self.now;
        let process = self.machines[node].runs.as_mut().unwrap();
        if process.marked && !marked {
            process.standing.unmark();
        }
        process.marked &= marked;
        process.reading = Some(Reading {
            at: now + takes,
            epoch: process.epoch,
            began: now,
            answer,
            told: tells(&right),
            denied: matches!(right.line, Found::Denied(_)),
            anew,
            peers: right.peers.seen,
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
            denied,
            anew,
            ..
        } = reading;
        process.told = told;
        self.seen.denied += usize::from(matches!(answer.line, Found::Denied(_)));
        self.seen.peers += answer.peers.seen.len();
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
        // It goes on for a while, by what it knows.
        let goes_on = denied
            && process.standing.line().is_some()
            && process.standing.reason().is_none()
            && process.standing.waiting().is_none()
            && process.standing.epoch() == Some(epoch);
        let only_denied = matches!(answer.line, Found::Denied(_))
            && answer.floor == Marked::Never
            && process.standing.reason().is_none()
            && process.standing.waiting().is_none();
        let opened = match &answer.line {
            Found::Line(line, Ok(())) => Some(line.number),
            _ => None,
        };
        let unused = matches!(&answer.line, Found::Line(line, _) if line.used == Use::Unused);
        let no_key = unused && opened.is_none() && process.marked;
        self.seen.no_key += usize::from(no_key);
        let alone = unused && process.marked && process.standing.writes() != Writes::Plain;
        let verdict: Verdict<&'static str> = process.standing.judge(epoch, answer);
        if let Some(needs) = verdict.unheard() {
            assert!(!anew, "it heard them");
            let all = self.mutation != Mutation::KnownNodesOnly || needs == Since::Asked;
            self.hears(node, all);
            self.seen.anew += 1;
            return self.asks_again(node, all);
        }
        // As a node keeps the keys that it opened: also of a line that it does not believe.
        let holds = verdict.checked().is_some() || verdict.is_half_way();
        process.held.extend(opened.filter(|_| holds));
        if let Some(line) = verdict.checked() {
            self.seen.kept += usize::from(machine.kept != Some(line));
            machine.kept = Some(line);
        }
        process.standing.settle(epoch, began, now, verdict);
        process.ran |= process.standing.writes() == Writes::Plain;
        let refused = process.standing.reason().is_some();
        process.had_a_sign |= refused;
        self.seen.refused += usize::from(refused);
        let half_way = process.standing.reason() == Some(&Reason::HalfWay);
        self.seen.half_way += usize::from(half_way);
        let let_in = alone && process.standing.writes() == Writes::Plain;
        self.seen.vouched += usize::from(let_in);
        if goes_on && refused {
            self.violate(AT_ONCE);
        }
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
        if !known || process.standing.must_look() {
            return self.asks(node);
        }
        // Its history has a sealed object that the line does not explain.
        let line = process.standing.line();
        let unexplained = |number: &u64| line.is_none_or(|line| *number > line.number);
        // Right after it woke it is asked for new actors.
        let new = node == 0 && matches!(self.story, Story::Woken(_));
        let object = if self.stray && self.rng.chance(20) {
            Some(u64::MAX)
        } else if self.rng.chance(50) && !new {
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
        let heard = self.peers(node, Mutation::None).seen;
        let heard = heard.iter().any(|(line, _)| is_sealed(line));
        let told = process.told || met || heard || saw.is_some_and(|line| is_sealed(&line));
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
        if self.marked {
            standing.mark();
        }
        self.processes += 1;
        self.machines[node].runs = Some(Process {
            standing,
            marked: self.marked,
            held: BTreeSet::new(),
            token: self.processes.to_string(),
            knows: BTreeSet::new(),
            heard_in: None,
            listed_in: None,
            knew_then: false,
            ran: false,
            had_a_sign: self.marked,
            heard: vec![None; 3],
            epoch: 0,
            began_with: None,
            told: false,
            met: None,
            reading: None,
        });
        // Its lease is there before it serves anything.
        self.hears(node, true);
        self.begins(node);
    }

    /// A lease epoch begins: what was known before does not count. The lease is written first,
    /// with the heartbeat that is in it, so whoever encrypts the app waits for this node from
    /// then on.
    fn begins(&mut self, node: usize) {
        let truth = self.truth();
        let whole = self.shown == Shown::True;
        let machine = &mut self.machines[node];
        machine.epochs += 1;
        let process = machine.runs.as_mut().unwrap();
        process.epoch = machine.epochs;
        process.reading = None;
        process.began_with = truth.filter(|_| whole);
        self.beats(node);
    }

    /// Whoever encrypts the app and rotates its key: nothing beside a line that is not the
    /// true one, nor beside a node that could not follow.
    fn operator(&mut self) {
        if self.never || self.shown != Shown::True || self.key_missing {
            return;
        }
        // By the heartbeats, as the command has them.
        let ready = self.live().iter().all(|said| {
            let refuses = said.refused.as_ref().is_some_and(|word| word != HALF_WAY);
            !refuses && said.unread.is_none() && said.keys.contains(&0)
        });
        let next = match self.truth() {
            None => Current {
                number: 0,
                oldest: 0,
                used: Use::Unused,
                files: None,
                turn: wasmkeep_cluster::sealed_state::Turn::default(),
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
                files: None,
                turn: wasmkeep_cluster::sealed_state::Turn::default(),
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
        if self.shown == Shown::True {
            self.marked |= std::mem::take(&mut self.robbed);
            self.forgotten = false;
        }
    }

    /// The node's place is taken by one with an empty disk, as a rule under another name.
    fn replaces(&mut self, node: usize) {
        let other = self.rng.chance(75);
        let machine = &mut self.machines[node];
        (machine.runs, machine.kept) = (None, None);
        if other {
            machine.name = self.names;
            self.names += 1;
        }
    }

    fn runs_in_the_clear(&self, node: usize) -> bool {
        let process = self.machines[node].runs.as_ref();
        process.is_some_and(|process| {
            let line = process.standing.furthest();
            line.is_some() && process.standing.writes() == Writes::Plain
        })
    }

    /// A process that stood still goes on. Its lease is over, so a new epoch begins.
    fn wakes(&mut self, node: usize) {
        self.machines[node].paused = 0;
        if self.machines[node].runs.is_none() {
            return;
        }
        // It may write before it reads anything of the others.
        if self.rng.chance(25) {
            self.hears(node, false);
        }
        self.begins(node);
    }

    /// Leads the run on. Whether it leaves the bucket and the nodes' rights as they are.
    fn tells_its_story(&mut self) -> bool {
        let unused = |line: &Current| line.used == Use::Unused;
        match self.story {
            Story::ToLeave if self.machines[0].kept.as_ref().is_some_and(unused) => {
                self.machines[0].runs = None;
                self.story = Story::Away;
            }
            Story::Away if self.converted && self.shown == Shown::True => {
                let first = self.lines.iter().copied().find(unused);
                self.shown = Shown::Back(first);
                for machine in &mut self.machines {
                    let given = [Given::Right, Given::Right, Given::None, Given::Damaged];
                    machine.runs = None;
                    machine.denied = false;
                    machine.given = given[self.rng.below(4) as usize];
                }
                (self.machines[1].kept, self.machines[2].kept) = (None, None);
                self.seen.told += 1;
                self.story = Story::Back(self.now + 400);
            }
            Story::Back(until) if self.now >= until => self.story = Story::None,
            Story::ToPause if self.runs_in_the_clear(0) && !self.marked => {
                self.machines[0].paused = u64::MAX;
                // Every node that it knows may be another one by the time it wakes.
                if self.rng.chance(50) {
                    self.replaces(1);
                    self.replaces(2);
                }
                self.story = Story::Paused;
            }
            Story::Paused if self.converted && self.shown == Shown::True => {
                let first = self.lines.iter().copied().find(unused);
                self.shown = Shown::Back(first);
                // With the floor, as a restore of the app's whole prefix puts it back, or not.
                if self.rng.chance(50) {
                    (self.robbed, self.marked) = (true, false);
                    self.seen.robbed += 1;
                }
                self.story = Story::Wakes(self.now + self.rng.below(2 * BEAT));
            }
            Story::Wakes(at) if self.now >= at => {
                self.wakes(0);
                for machine in &mut self.machines {
                    (machine.denied, machine.given) = (false, Given::Right);
                }
                self.seen.woken += 1;
                self.story = Story::Woken(self.now + 60);
            }
            Story::Woken(until) if self.now >= until => {
                self.replaces(1);
                self.replaces(2);
                self.story = Story::Back(self.now + 300);
            }
            _ => {}
        }
        matches!(
            self.story,
            Story::Back(_) | Story::Woken(_) | Story::Wakes(_)
        )
    }

    fn tick(&mut self) {
        self.now += 1;
        let led = self.tells_its_story();
        for node in 0..3 {
            if self.machines[node].runs.is_none() {
                let away = node == 0 && self.story == Story::Away;
                if !away && self.rng.chance(5) {
                    self.starts(node);
                }
                continue;
            }
            if self.machines[node].paused > self.now {
                continue;
            }
            if self.machines[node].paused > 0 {
                self.wakes(node);
            }
            self.settles(node);
            // Right after it woke it has much to do.
            if node == 0 && matches!(self.story, Story::Woken(until) if self.now + 50 < until) {
                self.works(node);
            }
            match self.rng.below(400) {
                0..=2 => self.machines[node].runs = None,
                // With an empty data directory.
                3 => self.replaces(node),
                4..=9 => self.begins(node),
                // For longer than its lease lasts, or not.
                180 => self.machines[node].paused = self.now + self.rng.below(4 * BELIEVED),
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
        for node in 0..3 {
            let goes = self.machines[node].runs.is_some() && self.machines[node].paused <= self.now;
            if goes && (self.now + node as u64).is_multiple_of(BEAT) {
                self.beats(node);
                let listing = (self.now / BEAT).is_multiple_of(LISTS_EVERY);
                self.hears(node, listing);
            }
        }
        let number = self.truth().map_or(0, |line| line.number);
        let follows = |said: &SealedState| said.seals.is_some_and(|n| n >= number);
        let follow = self.is_sealed() && self.live().iter().all(follows);
        self.seen.converted += usize::from(follow && !self.converted);
        self.converted = !self.forgotten && (self.converted || follow);
        let node = self.rng.below(3) as usize;
        match self.rng.below(1_000) {
            _ if led => {}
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
            57..=60 => {
                let given = [Given::Another, Given::None, Given::None, Given::Damaged];
                self.machines[node].given = given[self.rng.below(4) as usize];
            }
            61..=70 => self.machines[node].given = Given::Right,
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
            machine.paused = 0;
            (machine.denied, machine.floor_denied) = (false, false);
            machine.given = Given::Right;
        }
        for node in 0..3 {
            match &mut self.machines[node].runs {
                None => continue,
                Some(process) => process.reading = None,
            }
            self.hears(node, true);
            let mut answer = self.answer(node, Mutation::None);
            answer.peers.since = Since::Asked;
            let (now, truth) = (self.now, self.truth());
            let process = self.machines[node].runs.as_mut().unwrap();
            let verdict = process.standing.judge(process.epoch, answer);
            process.standing.settle(process.epoch, now, now, verdict);
            process.ran |= process.standing.writes() == Writes::Plain;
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

/// How the runs of these seeds ended, on every core: nothing in them is shared.
fn runs(seeds: u64, mutation: Mutation) -> Vec<(u64, Option<&'static str>, Seen)> {
    let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get) as u64;
    let part = |first: u64| {
        let seeds = (first..seeds).step_by(cores as usize);
        let ends = seeds.map(|seed| {
            let world = run(seed, mutation);
            (seed, world.violation, world.seen)
        });
        ends.collect::<Vec<_>>()
    };
    std::thread::scope(|scope| {
        let parts: Vec<_> = (0..cores)
            .map(|first| scope.spawn(move || part(first)))
            .collect();
        let ends = parts.into_iter().flat_map(|part| part.join().unwrap());
        ends.collect()
    })
}

#[test]
fn a_node_that_was_told_makes_nothing_in_the_clear_and_serves_nothing_that_went_back() {
    let mut all = Seen::default();
    // What it was found by once was one seed of 20,000: also where the other simulations take
    // a few, this takes more. They are short.
    let ends = runs(seeds().max(2_000), Mutation::None);
    let wrong = ends
        .iter()
        .filter_map(|(seed, violation, _)| Some((*seed, (*violation)?)));
    let wrong: Vec<_> = wrong.collect();
    assert!(wrong.is_empty(), "by seed: {wrong:?}");
    for (.., seen) in ends {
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
        all.converted += seen.converted;
        all.vouched += seen.vouched;
        all.no_key += seen.no_key;
        all.told += seen.told;
        all.woken += seen.woken;
        all.anew += seen.anew;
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
        all.converted,
        all.vouched,
        all.no_key,
        all.told,
        all.woken,
        all.anew,
    ];
    assert!(reached.iter().all(|n| *n > 0), "{all:?}");
}

fn caught(mutation: Mutation, violation: &str) {
    caught_within(seeds(), mutation, violation);
}

fn caught_within(seeds: u64, mutation: Mutation, violation: &str) {
    let mut found: std::collections::BTreeMap<_, u64> = std::collections::BTreeMap::new();
    for violation in runs(seeds, mutation)
        .into_iter()
        .filter_map(|(_, found, _)| found)
    {
        *found.entry(violation).or_default() += 1;
    }
    println!("{mutation:?}: {found:?} of {seeds}");
    assert!(found.contains_key(violation), "{mutation:?}: {found:?}");
}

#[test]
fn a_node_that_takes_denied_for_absent_is_caught() {
    caught(Mutation::DeniedIsAbsent, AT_ONCE);
}

#[test]
fn a_node_that_does_not_ask_the_floor_is_caught() {
    caught(Mutation::NoFloor, PLAIN);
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
    // About 100 of 1,000 seeds show it.
    caught_within(seeds().max(1_000), Mutation::ObjectForgotten, CLEAR);
}

#[test]
fn a_node_that_takes_what_another_kept_for_its_word_is_caught() {
    caught(Mutation::DiskBelieved, PLAIN);
}

#[test]
fn a_node_that_believes_a_line_against_the_floor_is_caught() {
    caught(Mutation::LineBelieved, PLAIN);
}

#[test]
fn a_node_that_goes_by_what_it_heard_before_its_lease_is_caught() {
    // About 25 of 1,000 seeds show it.
    caught_within(seeds().max(1_000), Mutation::OldWords, PLAIN);
}

#[test]
fn a_node_that_does_so_where_the_mark_is_gone_too_is_caught() {
    // About 10 of 1,000 seeds show it.
    caught_within(seeds().max(1_000), Mutation::OldWordsUnmarked, PLAIN);
}

#[test]
fn a_node_that_reads_only_the_nodes_that_it_knows_is_caught() {
    caught_within(seeds().max(1_000), Mutation::KnownNodesOnly, PLAIN);
}

#[test]
fn a_node_that_minds_what_it_hears_at_its_next_look_only_is_caught() {
    // About 20 of 1,000 seeds show it.
    caught_within(seeds().max(1_000), Mutation::HeardLater, CLEAR);
}

#[test]
fn a_node_that_asks_once_for_each_process_is_caught() {
    caught(Mutation::AskedOnce, OLD);
}
