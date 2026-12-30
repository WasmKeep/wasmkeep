//! An app that gets the recorded head while its nodes serve (ADR 0068, section 7), and the
//! idle pass that proves a sleeping actor's history and stamps it: `settled.rs`'s one actor,
//! on three nodes.
//!
//! A node goes by what it last read of the setting and of the gate, however old that is: a
//! read that fails leaves "shut" standing. So one server's hold is of one of three kinds: it
//! writes records without a head, with one but as the released server does, or it goes by the
//! record. A hold keeps its kind to its end.
//!
//! The question about the gate is sent while a hold still acquires, or by another hold, and
//! its answer comes later ([`Move::Ask`], [`Move::Look`]): it says what was so when it was
//! sent, whatever happened since.
//!
//! What the page promises is asked only of what goes by the record: that what such a hold
//! told, and what a tool said is certain, stays. Of every hold: that what it wrote and was
//! acknowledged stays, and at the end the actor opens.

use super::*;

pub(crate) const NODES: usize = 3;

/// One step of a run on several nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Move {
    /// A step of this node.
    On(usize, Step),
    /// The setting is written. The upgrade floor is there already.
    Publish,
    /// The node reads the setting, ends the hold that it took without it, and says so.
    Notice(usize),
    /// The node sends its question about the gate.
    Ask(usize),
    /// The answer reaches it: of what was so at the question, or now if it sent none.
    Look(usize),
    /// The node dies. Its lease is over, and it says nothing any more.
    Kill(usize),
    /// It starts again, having read the setting.
    Start(usize),
    /// It starts again, having read the setting before it was written.
    StartsLate(usize),
    /// The idle pass takes a sleeping actor, restores its history to look at it, and stops.
    Prove(usize),
    /// It stamps what it proved, and releases, if nobody has taken the actor since.
    Stamp(usize),
}

/// What is broken, to see that the model finds it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Fault {
    #[default]
    None,
    /// The gate is taken as open once the setting is there, whoever has not said so.
    OpensAtOnce,
    /// A server that writes no head writes over a record that has one.
    WritesOver,
    /// The pass proves the history before it takes the actor, of whatever version.
    ProvesBefore,
}

/// Requests of the passes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Cost {
    pub(crate) lists: u64,
    pub(crate) gets: u64,
    pub(crate) puts: u64,
    /// Actors that a pass stamped.
    pub(crate) stamped: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Node {
    up: bool,
    /// It writes records with a head, and has said so.
    with_head: bool,
    /// The gate as it last read it.
    open: bool,
    /// What the answer to its question will say, if one is under way.
    asked: Option<bool>,
}

/// A pass that has proven a history and not stamped it.
struct Proving {
    node: usize,
    generation: u64,
    before: Record,
    end: SegmentId,
}

struct Fleet {
    world: World,
    nodes: [Node; NODES],
    published: bool,
    /// The record is of the version that carries a head.
    second_version: bool,
    /// The node of the hold that opened, and its kind.
    opened_by: Option<(usize, Rule, bool)>,
    proving: Option<Proving>,
    fault: Fault,
    cost: Cost,
}

impl Fleet {
    fn gate(&self) -> bool {
        let said = self.nodes.iter().all(|n| !n.up || n.with_head);
        self.published && (said || self.fault == Fault::OpensAtOnce)
    }

    fn kind(&self, node: usize) -> (Rule, bool) {
        match self.nodes[node] {
            Node {
                with_head: true,
                open: true,
                ..
            } => (Rule::Designed, true),
            Node { with_head, .. } => (Rule::Released, with_head),
        }
    }

    /// The next steps are those of a server of this kind.
    fn as_kind(&mut self, (rule, with_head): (Rule, bool)) {
        self.world.rule = rule;
        self.world.setting.recorded = with_head;
    }

    /// The stamp is what the record's head says, and nothing else is kept of it.
    fn wrote(&mut self) {
        let with_head = self.world.setting.recorded;
        if let Some(record) = &mut self.world.record {
            if !with_head {
                record.head = None;
            }
            let stamp = record.head.as_ref().and_then(ancestry::Stamp::of);
            record.word = stamp.map(|s| (s.hold, s.end));
        }
        self.second_version |= with_head;
    }

    /// Whether this step takes the actor, or writes its record.
    fn acquires(step: Step) -> bool {
        matches!(
            step,
            Step::Hold(..)
                | Step::Open
                | Step::Fumble
                | Step::Pass
                | Step::ExpireEmpty(_)
                | Step::AcceptLoss
        )
    }

    fn on(&mut self, node: usize, step: Step) {
        // What is no node's: the bucket's, a tool's.
        match step {
            Step::Land | Step::Writes(_) | Step::Quiet => return self.world.step(step),
            Step::Reader | Step::Stage => {
                // It reads the gate itself, and what it says while that is shut is as before.
                if self.gate() {
                    self.as_kind((Rule::Designed, true));
                    self.world.step(step);
                }
                return;
            }
            _ => {}
        }
        if !self.nodes[node].up {
            return;
        }
        if let Step::Resume(..) = step {
            let Some((_, rule, with_head)) = self.opened_by.filter(|(by, ..)| *by == node) else {
                return;
            };
            self.opened_by = None;
            self.as_kind((rule, with_head));
            self.world.step(step);
            return self.wrote();
        }
        // `accept-loss` is a command: it reads the gate itself.
        let kind = match step {
            Step::AcceptLoss if self.gate() => (Rule::Designed, true),
            _ => self.kind(node),
        };
        if Self::acquires(step) {
            // A server without heads does not touch a record that has one.
            if self.second_version && !kind.1 && self.fault != Fault::WritesOver {
                return;
            }
            // No other kind names a witness.
            if !kind.1 && matches!(step, Step::Hold(Events::NamesWitness, _)) {
                return;
            }
        }
        let was = self.world.record.as_ref().map(|r| r.generation);
        self.as_kind(kind);
        self.world.step(step);
        let now = self.world.record.as_ref().map(|r| r.generation);
        if was != now {
            self.taken();
            self.wrote();
        }
        if self.world.opened.is_some() && step == Step::Open {
            self.opened_by = Some((node, kind.0, kind.1));
        }
    }

    /// Somebody took the actor: whoever had it is over.
    fn taken(&mut self) {
        self.opened_by = None;
        if self.fault != Fault::ProvesBefore {
            self.proving = None;
        }
    }

    /// The hold that `node` has not finished ends; `releases`: in order.
    fn ends(&mut self, node: usize, releases: bool) {
        if self.proving.as_ref().is_some_and(|p| p.node == node)
            && let Some(p) = self.proving.take()
            && releases
        {
            self.as_kind((Rule::Designed, true));
            self.world.release_as_it_was(p.generation, &p.before);
            self.wrote();
        }
        if let Some((_, rule, with_head)) = self.opened_by.filter(|(by, ..)| *by == node) {
            self.opened_by = None;
            if let Some(opened) = self.world.opened.take()
                && releases
            {
                self.as_kind((rule, with_head));
                let (generation, before) = (opened.generation, &opened.before);
                self.world.release_as_it_was(generation, before);
                self.wrote();
            }
        }
    }

    fn prove(&mut self, node: usize) {
        if !self.nodes[node].up || self.kind(node).0 != Rule::Designed {
            return;
        }
        // Nobody has it: it sleeps, or its node is gone.
        if self.opened_by.is_some() || self.proving.is_some() || self.world.failing.is_some() {
            return;
        }
        let Some(record) = self.world.record.clone() else {
            return;
        };
        self.cost.gets += 1;
        // The record alone says that it was stamped by who had it last.
        let last = record
            .word
            .is_some_and(|(hold, _)| hold == record.generation);
        if (last && !record.held) || record.tail {
            return;
        }
        self.as_kind((Rule::Designed, true));
        if self.fault == Fault::ProvesBefore {
            if let Restored::Yes(end, _) = self.world.restore(record.head.as_ref()) {
                self.proving = Some(Proving {
                    node,
                    generation: record.generation,
                    before: record,
                    end,
                });
            }
            return;
        }
        let (generation, before) = self.world.acquire();
        self.wrote();
        let found = self.world.restore(before.head.as_ref());
        self.cost.puts += 1;
        self.cost.lists += 1;
        self.cost.gets += 1;
        match found {
            Restored::Yes(end, _) if end != EMPTY => {
                self.proving = Some(Proving {
                    node,
                    generation,
                    before,
                    end,
                });
            }
            _ => {
                self.world.release_as_it_was(generation, &before);
                if let Some(record) = &mut self.world.record {
                    record.tail = before.tail;
                }
            }
        }
        self.wrote();
    }

    fn stamp(&mut self, node: usize) {
        let Some(p) = self.proving.take_if(|p| p.node == node) else {
            return;
        };
        self.cost.puts += 1;
        self.cost.stamped += 1;
        self.as_kind((Rule::Designed, true));
        let generation = match self.fault {
            Fault::ProvesBefore => self.world.acquire().0,
            _ => p.generation,
        };
        let said = Some(requirement((generation, p.end)));
        self.world.release(generation, said, None);
        self.wrote();
    }

    fn go(&mut self, m: Move) {
        match m {
            Move::On(node, step) => self.on(node, step),
            Move::Publish => self.published = true,
            Move::Notice(n) => {
                if self.nodes[n].up && self.published && !self.nodes[n].with_head {
                    self.ends(n, true);
                    self.nodes[n].with_head = true;
                }
            }
            Move::Ask(n) => {
                let open = self.gate();
                let node = &mut self.nodes[n];
                // Nobody asks beside a question under way, nor without heads.
                if node.up && node.with_head {
                    node.asked.get_or_insert(open);
                }
            }
            Move::Look(n) => {
                let now = self.gate();
                let node = &mut self.nodes[n];
                let open = node.asked.take().unwrap_or(now);
                node.open |= open && node.up && node.with_head;
            }
            Move::Kill(n) => {
                self.ends(n, false);
                self.nodes[n] = Node::default();
            }
            Move::Start(n) => {
                if !self.nodes[n].up {
                    self.nodes[n] = Node {
                        up: true,
                        with_head: self.published,
                        ..Node::default()
                    };
                }
            }
            Move::StartsLate(n) => {
                if !self.nodes[n].up {
                    self.nodes[n] = Node {
                        up: true,
                        ..Node::default()
                    };
                }
            }
            Move::Prove(n) => self.prove(n),
            Move::Stamp(n) => self.stamp(n),
        }
    }
}

/// Runs `moves` on three nodes. `with_head`: the app has the recorded head from the start,
/// and only the gate is shut.
pub(crate) fn run_switched(
    setting: Setting,
    fault: Fault,
    with_head: bool,
    moves: &[Move],
) -> (Outcome, Cost) {
    let node = Node {
        up: true,
        with_head,
        ..Node::default()
    };
    let mut fleet = Fleet {
        world: World::new(Rule::Released, setting),
        nodes: [node; NODES],
        published: with_head,
        second_version: false,
        opened_by: None,
        proving: None,
        fault,
        cost: Cost::default(),
    };
    fleet.world.several = true;
    for m in moves {
        fleet.go(*m);
    }
    fleet.as_kind((Rule::Designed, true));
    (fleet.world.judge(), fleet.cost)
}

/// Moves drawn from `seed`.
pub(crate) fn drawn_switched(seed: u64) -> (Setting, bool, Vec<Move>) {
    let mut rng = Rng::new(seed ^ 0x5157_1c4e_d000);
    let (setting, steps) = drawn(seed);
    let with_head = rng.chance(40);
    let mut moves = Vec::new();
    for step in steps {
        let n = rng.below(NODES as u64) as usize;
        match rng.below(16) {
            0 => moves.push(Move::Publish),
            1..=2 => moves.push(Move::Notice(n)),
            3 => moves.push(Move::Look(n)),
            4 => moves.push(Move::Ask(n)),
            5 => moves.push(Move::Kill(n)),
            6 if rng.chance(30) => moves.push(Move::StartsLate(n)),
            6 => moves.push(Move::Start(n)),
            7..=10 => {
                moves.push(Move::Prove(n));
                match rng.below(6) {
                    0 => moves.push(Move::On(n, Step::Land)),
                    1 => moves.push(Move::On((n + 1) % NODES, step)),
                    _ => {}
                }
                moves.push(Move::Stamp(n));
            }
            _ => {}
        }
        let n = rng.below(NODES as u64) as usize;
        // Whoever opened goes on, more often than not.
        moves.push(Move::On(n, step));
        if step == Step::Open && rng.chance(60) {
            if rng.chance(50) {
                moves.push(Move::On(n, Step::Land));
            }
            moves.push(Move::On(n, Step::Resume(Events::Read, Ending::Dies)));
        }
    }
    (setting, with_head, moves)
}
