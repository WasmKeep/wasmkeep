//! ADR 0057: moving running actors by load. A model of the server's pass
//! around the real pure rule (`rebalance::by_load::decide`), with the
//! record's numbers (300 s above, 300 s resident, 600 s rest, one start per
//! 3 s, two in flight, a 3 s heartbeat, fresh for three periods and usable
//! for the trigger for five, the away bound of ten minutes). Three to five
//! nodes; one of them holds every busy actor at the start (cell L1's
//! shape). Heartbeats are written late now and then (up to two periods),
//! and each node's reads of them fail for up to five periods at a time, so
//! each node reads its peers' loads late and at its own moments. Meanwhile
//! actors wake and hibernate, the wake-ups going mostly to one node that
//! changes every few minutes, so fills drift; a node drains and restarts,
//! or dies and comes back; peers are suspected for a few seconds at random;
//! 1 % of takes fail; an event arrives between the look and the move one
//! time in twenty. Then the cluster goes quiet with its fills fixed.
//!
//! Properties, numbered as the record's Tests section:
//!
//! 2. Direction: every move started leaves a node above `m` and names a
//!    target that, on a fresh load, stays at or under `m` and at 80 % of
//!    the sender's fill with the actor, in the sender's view; and without
//!    the actors whose moves are under way, the sender is still above `m`.
//!    Mutations: freshness ignored; the actors under way counted as the
//!    sender's, with moves of 10 to 20 s (two are then in flight at once).
//! 3. Rest: no actor is moved by load again from the node a move by load
//!    took it to within the rest time (it oscillates, or is handed on along
//!    a chain). Mutation: the rest time removed: the actor oscillates.
//! 4. No move starts under a pause, nor before 300 s above in the mover's
//!    own view. Mutation: the time above removed.
//! 5. Pace: never more than 20 moves by load started in a minute on a node,
//!    never more than two in flight.
//! 6. Overshoot: a target passes `m` by at most `(3 + 2)(N - 1)` residents
//!    through moves by load (residents above `m` that arrived by a move by
//!    load since it was last at or under `m`). Mutation: `k` ignored, so no
//!    share, with the pace and the two in flight removed (`k` ignored alone,
//!    or with only the pace removed, does not fail it: one
//!    start per 3 s and two in flight bound the overshoot by themselves).
//! 7. Once quiet, within the record's time, no node above `m` is more than
//!    25 % above a node under it (plus `N - 2` residents for the shares'
//!    rounding), and no move starts at the end. With a node joining `N - 1`
//!    equal ones, `N` from 2 to 8, the joiner is filled to the band.
//!    Mutation (property 9): a suspected peer taken as a pause, which,
//!    with peers suspected at random, keeps the count from ever reaching
//!    300 s.
//! 8. Spread classes are never chosen, nor an actor in an event.
//!
//! Not here: property 1 (one holder), which the node-lease simulation
//! covers for the move sequence; property 10 and the two apps sharing a
//! pool (see the record's "As built").
//! RUSTFLAGS='--cfg madsim' cargo test -j 4 -p wasmkeep-sim
//!   --test madsim_load_moves --target-dir target/madsim
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use madsim::runtime::Runtime;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;
use wasmkeep_cluster::membership::{DrainState, Load};
use wasmkeep_cluster::placement::RoomLoad;
use wasmkeep_cluster::rebalance::by_load::{
    self, Budget, Held, Local, Peer, Settings, Trigger, above, cluster_fill,
};
use wasmkeep_cluster::rebalance::{self, IN_FLIGHT, SOCKETS_PER_PERIOD};
use wasmkeep_sim::rng::Rng;

const NAMES: [&str; 8] = ["a", "b", "c", "d", "e", "f", "g", "h"];
const VERSION: &str = "0.17.0";
const PERIOD: u64 = 3;
/// A heartbeat older than this is not live.
const HORIZON: u64 = 9;
const FRESH: u64 = 3 * PERIOD;
const USABLE: u64 = by_load::TRIGGER_PERIODS as u64 * PERIOD;
const AWAY: u64 = 600;
const ABOVE: u64 = 300;
const REST: u64 = 600;
const CAP: u64 = 100;
const ACTORS: usize = 120;
/// Drift and faults stop here; the cluster is then quiet, its fills fixed.
const STABLE_AT: u64 = 2400;

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mutation {
    None,
    NoRest,
    NoAbove,
    Stale,
    NoK,
    SuspicionPause,
    /// The real rule, with moves that take 10 to 20 s.
    SlowMoves,
    /// The same moves, the actors under way counted as the sender's.
    LeavingCounted,
}

impl Mutation {
    /// The rule is the real one: nothing may fail.
    fn real(self) -> bool {
        matches!(self, Self::None | Self::SlowMoves)
    }

    fn slow(self) -> bool {
        matches!(self, Self::NoK | Self::SlowMoves | Self::LeavingCounted)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Serving,
    Draining,
    /// Stopped (its lease released) or dead (silent).
    Down,
}

#[derive(Clone, Copy, Debug)]
struct Write {
    id: u64,
    at: u64,
    actors: u64,
    state: State,
    /// A release: not live from the moment it is read.
    released: bool,
    epoch: u64,
}

#[derive(Clone, Copy, Debug)]
struct Seen {
    write: Write,
    first_seen: u64,
    /// Since when this reader has seen it serving, this process.
    serving_since: Option<u64>,
}

struct Node {
    state: State,
    epoch: u64,
    writes: Vec<Write>,
    next_write: u64,
    /// When a stopped node starts again.
    back_at: Option<u64>,
    // What it reads of the others.
    view: Vec<Option<Seen>>,
    next_read: u64,
    reads_fail_until: u64,
    last_read: u64,
    // Its pass.
    trigger: Trigger,
    last_start: Option<u64>,
    taken: HashMap<usize, u64>,
    k: HashMap<usize, (u64, u64)>,
    suspect: HashMap<usize, u64>,
    in_flight: usize,
    sockets_left: i64,
    pass_due: bool,
    // The oracle's.
    starts: VecDeque<u64>,
    above_run: Option<u64>,
    unknown_run: Option<u64>,
}

struct Actor {
    key: String,
    holder: Option<usize>,
    resident_since: u64,
    /// Never hibernates.
    hot: bool,
    fixed: bool,
    sockets: u64,
    moving: bool,
    backoff_until: u64,
    /// The node a move by load took it to, and when; cleared when it
    /// changes holder any other way.
    by_load: Option<(usize, u64)>,
    /// The node the last move by load took it from.
    came_from: Option<usize>,
}

struct Flight {
    actor: usize,
    from: usize,
    to: usize,
    land_at: u64,
    outcome: Outcome,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Moved,
    Failed,
    Busy,
}

struct World {
    now: u64,
    nodes: Vec<Node>,
    actors: Vec<Actor>,
    flights: Vec<Flight>,
    /// The node most wake-ups go to now.
    hot_node: usize,
    mutation: Mutation,
    quiet: bool,
    failures: u64,
    /// Load moves landed on each node since it was last at or under `m`.
    arrivals: Vec<u64>,
    max_overshoot: u64,
    violations: Vec<(u8, String)>,
    /// Moves started, and actors moved by load again within the rest time.
    started: u64,
    again: u64,
    /// Of those, moved straight back to the node they came from.
    returns: u64,
}

fn settings(mutation: Mutation) -> Settings {
    let mut s = Settings::default();
    if mutation == Mutation::NoRest {
        s.rest = Duration::ZERO;
    }
    if mutation == Mutation::NoAbove {
        s.above_for = Duration::ZERO;
    }
    if mutation == Mutation::NoK {
        s.start_every = Duration::ZERO;
    }
    s
}

fn fill(actors: u64, cap: u64) -> u64 {
    (actors * 1000).checked_div(cap).unwrap_or(1000)
}

impl World {
    fn n(&self) -> usize {
        self.nodes.len()
    }

    fn residents(&self, n: usize) -> u64 {
        self.actors.iter().filter(|a| a.holder == Some(n)).count() as u64
    }

    fn up(&self) -> Vec<usize> {
        (0..self.n())
            .filter(|n| self.nodes[*n].state != State::Down)
            .collect()
    }

    fn write(&mut self, n: usize, released: bool) {
        let actors = self.residents(n);
        let node = &mut self.nodes[n];
        let id = node.writes.last().map_or(0, |w| w.id) + 1;
        node.writes.push(Write {
            id,
            at: self.now,
            actors,
            state: node.state,
            released,
            epoch: node.epoch,
        });
        if node.writes.len() > 8 {
            node.writes.remove(0);
        }
    }

    /// Node `o` lists the heartbeats: it sees each node's newest write
    /// written `lag` seconds ago or more (a reading that arrives late),
    /// never one older than it saw.
    fn read(&mut self, o: usize, lag: u64) {
        self.nodes[o].last_read = self.now;
        for n in 0..self.n() {
            if n == o {
                continue;
            }
            let Some(w) = self.nodes[n]
                .writes
                .iter()
                .rev()
                .find(|w| w.at + lag <= self.now)
                .copied()
            else {
                continue;
            };
            let before = self.nodes[o].view[n];
            let older = before.is_some_and(|s| {
                s.write.epoch > w.epoch || (s.write.epoch == w.epoch && s.write.id >= w.id)
            });
            if older {
                continue;
            }
            let serving_since = match (w.state, before) {
                (State::Serving, Some(b))
                    if b.write.epoch == w.epoch && b.serving_since.is_some() =>
                {
                    b.serving_since
                }
                (State::Serving, _) => Some(self.now),
                _ => None,
            };
            self.nodes[o].view[n] = Some(Seen {
                write: w,
                first_seen: self.now,
                serving_since,
            });
        }
    }

    /// A node is live in `o`'s view while its last write read was not a
    /// release and is younger than the horizon (with a reading's lag) as of
    /// `o`'s last read: a read that fails keeps the view, its loads going
    /// stale (ADR 0041, section 3).
    fn live_in(&self, o: usize, n: usize) -> Option<Seen> {
        let s = self.nodes[o].view[n]?;
        (!s.write.released && s.write.at + HORIZON + PERIOD > self.nodes[o].last_read).then_some(s)
    }

    fn room_load(actors: u64) -> RoomLoad {
        RoomLoad {
            load: Load {
                actors,
                ..Load::default()
            },
            actor_room: Some(CAP.saturating_sub(actors)),
            socket_room: Some(1000),
        }
    }

    fn pass(&mut self, o: usize, rng: &mut Rng) {
        if self.nodes[o].state == State::Down {
            return;
        }
        let now = self.now;
        let n_all = self.n();
        let peers_idx: Vec<usize> = (0..n_all)
            .filter(|n| *n != o && self.live_in(o, *n).is_some())
            .collect();
        let away: Vec<(&str, Duration)> = (0..n_all)
            .filter(|n| *n != o && !peers_idx.contains(n))
            .filter_map(|n| {
                let s = self.nodes[o].view[n]?;
                Some((
                    NAMES[n],
                    Duration::from_secs(now.saturating_sub(s.write.at)),
                ))
            })
            .collect();
        let me = &self.nodes[o];
        let mut peers: Vec<Peer<'static>> = Vec::new();
        for &n in &peers_idx {
            let s = self.live_in(o, n).unwrap();
            let age = now - s.first_seen;
            let load = Self::room_load(s.write.actors);
            let suspected = me.suspect.get(&n).is_some_and(|u| *u > now);
            let drain = match s.write.state {
                State::Serving => DrainState::Serving,
                _ => DrainState::Draining,
            };
            let fresh = if self.mutation == Mutation::Stale {
                true
            } else {
                age < FRESH
            };
            peers.push(Peer {
                node: rebalance::Peer {
                    node: NAMES[n],
                    version: VERSION,
                    drain: Some(drain),
                    drain_requested: s.write.state == State::Draining
                        || (self.mutation == Mutation::SuspicionPause && suspected),
                    reachable: true,
                    serving_for: s
                        .serving_since
                        .map(|t| Duration::from_secs(now.saturating_sub(t))),
                    can_take: true,
                    load: fresh.then_some(load),
                    failed: suspected,
                },
                usable: (age < USABLE).then_some(load),
                word: true,
                sent: if self.mutation == Mutation::NoK {
                    0
                } else {
                    me.k.get(&n)
                        .filter(|(id, _)| *id == s.write.id)
                        .map_or(0, |(_, k)| *k)
                },
                claims: &[],
            });
        }
        let actors = self.residents(o);
        let mut in_event = Vec::new();
        let mut held: Vec<Held<'_>> = Vec::new();
        for (i, a) in self.actors.iter().enumerate() {
            if a.holder != Some(o) {
                continue;
            }
            let ev = !self.quiet && rng.chance(5);
            if ev {
                in_event.push(i);
            }
            held.push(Held {
                key: &a.key,
                resident_for: Duration::from_secs(now.saturating_sub(a.resident_since)),
                taken: me.taken.get(&i).map(|t| Duration::from_secs(now - t)),
                fixed: a.fixed,
                busy: a.moving || a.backoff_until > now,
                in_event: ev,
                sockets: a.sockets,
                pools: &[],
            });
        }
        let moving = self
            .actors
            .iter()
            .filter(|a| a.holder == Some(o) && a.moving)
            .count() as u64;
        let local = Local {
            node: rebalance::Local {
                node: NAMES[o],
                version: VERSION,
                on: true,
                draining: me.state == State::Draining,
                lease_valid: true,
                away: &away,
            },
            actors,
            actor_room: Some(CAP.saturating_sub(actors)),
            leaving: if matches!(self.mutation, Mutation::NoK | Mutation::LeavingCounted) {
                0
            } else {
                moving
            },
            homing: false,
        };
        let budget = Budget {
            in_flight: if self.mutation == Mutation::NoK {
                0
            } else {
                me.in_flight
            },
            in_flight_max: if self.mutation == Mutation::NoK {
                100
            } else {
                IN_FLIGHT
            },
            sockets_left: me.sockets_left,
            since_start: me.last_start.map(|t| Duration::from_secs(now - t)),
        };
        let mut trigger = me.trigger;
        let verdict = by_load::decide(
            local,
            &peers,
            &held,
            budget,
            &mut trigger,
            Duration::from_secs(now),
            rebalance::Settings::for_period(Duration::from_secs(PERIOD)),
            settings(self.mutation),
        );
        let start = verdict.start.map(|m| (m.key.to_owned(), m.target));
        let (s, m) = (verdict.s, verdict.m);
        drop(held);
        // The oracle's own count of the time above, in the same view.
        let paused_view = me.state == State::Draining
            || peers
                .iter()
                .any(|p| p.node.drain != Some(DrainState::Serving) || p.node.drain_requested)
            || away.iter().any(|(_, ago)| ago.as_secs() < AWAY);
        let usable: Option<Vec<(u64, u64)>> = peers
            .iter()
            .map(|p| p.usable.map(|l| (l.load.actors, l.actor_room.unwrap())))
            .collect();
        let node = &mut self.nodes[o];
        node.trigger = trigger;
        if paused_view {
            node.above_run = None;
            node.unknown_run = None;
        } else if let Some(loads) = usable {
            node.unknown_run = None;
            let mm = cluster_fill((actors, CAP.saturating_sub(actors)), &loads);
            let ss = fill(actors, CAP);
            let up = above(ss, mm, loads.iter().map(|(a, r)| fill(*a, a + r)));
            if up {
                node.above_run.get_or_insert(now);
            } else {
                node.above_run = None;
            }
        } else {
            let since = *node.unknown_run.get_or_insert(now);
            if now - since >= 60 {
                node.above_run = None;
            }
        }
        let Some((key, target)) = start else {
            return;
        };
        let i = self.actors.iter().position(|a| a.key == key).unwrap();
        let t = NAMES.iter().position(|x| *x == target).unwrap();
        self.started += 1;
        // 4. Under no pause, after 300 s above.
        let node = &self.nodes[o];
        if paused_view {
            self.violations
                .push((4, format!("{now}: {} started under a pause", NAMES[o])));
        }
        if node.above_run.is_none_or(|t0| now - t0 < ABOVE) {
            self.violations.push((
                4,
                format!(
                    "{now}: {} started {:?} s above",
                    NAMES[o],
                    node.above_run.map(|t0| now - t0)
                ),
            ));
        }
        // 2. Direction, on a fresh load.
        let (s, m) = (s.unwrap(), m.unwrap());
        let seen = self.live_in(o, t).unwrap();
        let k = node
            .k
            .get(&t)
            .filter(|(id, _)| *id == seen.write.id)
            .map_or(0, |(_, k)| *k);
        let g = m.min(s * 4 / 5);
        let ta = seen.write.actors;
        if self.mutation != Mutation::NoK && fill(actors - moving, CAP) <= m {
            self.violations.push((
                2,
                format!(
                    "{now}: {} gives at {actors} residents, {moving} of them leaving (m {m})",
                    NAMES[o]
                ),
            ));
        }
        if s <= m || now - seen.first_seen >= FRESH || (ta + k + 1) * 1000 > g * CAP {
            self.violations.push((
                2,
                format!(
                    "{now}: {} at {s} (m {m}) to {target} at {ta}+{k} seen {} s ago",
                    NAMES[o],
                    now - seen.first_seen
                ),
            ));
        }
        // 8. Never fixed, never in an event.
        if self.actors[i].fixed || in_event.contains(&i) {
            self.violations.push((8, format!("{now}: {key} chosen")));
        }
        // 3. Not again within the rest time from where a move by load took it.
        if let Some((at_node, at)) = self.actors[i].by_load
            && at_node == o
            && now - at < REST
        {
            self.again += 1;
            if self.actors[i].came_from == Some(t) {
                self.returns += 1;
            }
            self.violations.push((
                3,
                format!(
                    "{now}: {key} moved again from {} {} s after a move brought it",
                    NAMES[o],
                    now - at
                ),
            ));
        }
        // 5. Pace.
        let node = &mut self.nodes[o];
        node.starts.push_back(now);
        while node.starts.front().is_some_and(|t| now - t >= 60) {
            node.starts.pop_front();
        }
        if node.starts.len() > 20 {
            self.violations.push((
                5,
                format!(
                    "{now}: {} started {} in a minute",
                    NAMES[o],
                    node.starts.len()
                ),
            ));
        }
        node.in_flight += 1;
        if node.in_flight > IN_FLIGHT {
            self.violations.push((
                5,
                format!("{now}: {} has {} in flight", NAMES[o], node.in_flight),
            ));
        }
        node.last_start = Some(now);
        node.sockets_left -= i64::try_from(self.actors[i].sockets).unwrap();
        let e = node.k.entry(t).or_insert((seen.write.id, 0));
        if e.0 != seen.write.id {
            *e = (seen.write.id, 0);
        }
        e.1 += 1;
        self.actors[i].moving = true;
        let outcome = if rng.below(100) == 0 {
            Outcome::Failed
        } else if !self.quiet && rng.chance(5) {
            Outcome::Busy
        } else {
            Outcome::Moved
        };
        self.flights.push(Flight {
            actor: i,
            from: o,
            to: t,
            land_at: now
                + if self.mutation.slow() {
                    10 + rng.below(11)
                } else {
                    1 + rng.below(2)
                },
            outcome,
        });
    }

    fn land(&mut self) {
        let now = self.now;
        let (due, rest): (Vec<Flight>, Vec<Flight>) =
            self.flights.drain(..).partition(|f| f.land_at <= now);
        self.flights = rest;
        for f in due {
            let a = &mut self.actors[f.actor];
            a.moving = false;
            let from = &mut self.nodes[f.from];
            from.in_flight = from.in_flight.saturating_sub(1);
            from.pass_due = true;
            if a.holder != Some(f.from) {
                continue; // released meanwhile (a drain, a death)
            }
            let target_up = self.nodes[f.to].state == State::Serving;
            match f.outcome {
                Outcome::Busy => a.backoff_until = now + 10,
                Outcome::Failed => {
                    a.holder = None;
                    a.by_load = None;
                    self.failures += 1;
                    self.nodes[f.from].suspect.insert(f.to, now + HORIZON);
                }
                Outcome::Moved if !target_up => {
                    a.holder = None;
                    a.by_load = None;
                    self.nodes[f.from].suspect.insert(f.to, now + HORIZON);
                }
                Outcome::Moved => {
                    a.holder = Some(f.to);
                    a.resident_since = now;
                    a.by_load = Some((f.to, now));
                    a.came_from = Some(f.from);
                    self.nodes[f.to].taken.insert(f.actor, now);
                    self.arrivals[f.to] += 1;
                }
            }
        }
        self.overshoot();
    }

    /// 6. Residents above `m` brought by moves by load.
    fn overshoot(&mut self) {
        let up = self.up();
        let total: u64 = up.iter().map(|n| self.residents(*n)).sum();
        let cap = CAP * up.len() as u64;
        if cap == 0 {
            return;
        }
        let bound = 5 * (up.len() as u64).saturating_sub(1);
        for (n, name) in NAMES.iter().enumerate().take(self.n()) {
            let r = self.residents(n);
            // Residents above the cluster's fill, exactly.
            let excess = (r * cap).saturating_sub(total * CAP).div_ceil(cap);
            if excess == 0 || !up.contains(&n) {
                self.arrivals[n] = 0;
                continue;
            }
            let over = excess.min(self.arrivals[n]);
            self.max_overshoot = self.max_overshoot.max(over);
            if over > bound {
                self.violations
                    .push((6, format!("{}: {name} is {over} over m by moves", self.now)));
            }
        }
    }

    /// Where a wake-up lands: the hot node most of the time.
    fn landing(&self, rng: &mut Rng) -> Option<usize> {
        let serving: Vec<usize> = (0..self.n())
            .filter(|n| self.nodes[*n].state == State::Serving)
            .collect();
        if serving.is_empty() {
            return None;
        }
        if serving.contains(&self.hot_node) && rng.chance(75) {
            return Some(self.hot_node);
        }
        Some(serving[rng.below(serving.len() as u64) as usize])
    }

    fn wake(&mut self, i: usize, rng: &mut Rng) {
        let Some(n) = self.landing(rng) else { return };
        if self.residents(n) >= CAP {
            return;
        }
        let a = &mut self.actors[i];
        a.holder = Some(n);
        a.resident_since = self.now;
        a.by_load = None;
    }

    /// Node `n` drains: its actors go to its peers (a drain's own choice,
    /// which reads no load), then it stops.
    fn drain(&mut self, n: usize, rng: &mut Rng) {
        self.nodes[n].state = State::Draining;
        self.write(n, false);
        for i in 0..self.actors.len() {
            if self.actors[i].holder == Some(n) {
                let others: Vec<usize> = (0..self.n())
                    .filter(|x| {
                        *x != n
                            && self.nodes[*x].state == State::Serving
                            && self.residents(*x) < CAP
                    })
                    .collect();
                let to =
                    (!others.is_empty()).then(|| others[rng.below(others.len() as u64) as usize]);
                let a = &mut self.actors[i];
                a.holder = to;
                a.resident_since = self.now;
                a.by_load = None;
            }
        }
    }

    fn stop(&mut self, n: usize, released: bool, back_in: u64) {
        for a in &mut self.actors {
            if a.holder == Some(n) {
                a.holder = None;
                a.by_load = None;
            }
        }
        if released {
            self.write(n, true);
        }
        let node = &mut self.nodes[n];
        node.state = State::Down;
        node.back_at = Some(self.now + back_in);
    }

    fn restart(&mut self, n: usize) {
        let count = self.n();
        let node = &mut self.nodes[n];
        node.state = State::Serving;
        node.epoch += 1;
        node.back_at = None;
        node.view = vec![None; count];
        node.trigger = Trigger::default();
        node.last_start = None;
        node.taken.clear();
        node.k.clear();
        node.suspect.clear();
        node.above_run = None;
        node.unknown_run = None;
        node.next_read = self.now;
        node.last_read = self.now;
        self.write(n, false);
    }

    /// Property 7: whether the band is reached. No node above `m` is more
    /// than 25 % above a node under it, plus `N - 2` residents for the shares'
    /// rounding, unless the rule is at rest for it: every node under `m`
    /// is within `N - 1` residents of the most it may be sent (`t`, itself
    /// rounded down), so every share is 0.
    fn uneven(&self) -> Option<String> {
        let up = self.up();
        let total: u64 = up.iter().map(|n| self.residents(*n)).sum();
        let m = fill(total, CAP * up.len() as u64);
        let n = up.len() as u64;
        let under: Vec<usize> = up
            .iter()
            .copied()
            .filter(|y| fill(self.residents(*y), CAP) < m)
            .collect();
        for &x in &up {
            let fx = fill(self.residents(x), CAP);
            if fx < by_load::FLOOR || fx <= m {
                continue;
            }
            let t = m.min(fx * 4 / 5) * CAP / 1000;
            let at_rest = under
                .iter()
                .all(|y| t.saturating_sub(self.residents(*y)) < n.saturating_sub(1).max(1));
            for &y in &under {
                let fy = fill(self.residents(y) + n.saturating_sub(2), CAP);
                if fx * 4 > fy * 5 && !at_rest {
                    let counts: Vec<u64> = up.iter().map(|n| self.residents(*n)).collect();
                    return Some(format!(
                        "{} at {fx} against {} at {fy} (m {m}): {counts:?}",
                        NAMES[x], NAMES[y]
                    ));
                }
            }
        }
        None
    }

    /// The most residents a node holds above `m` (rounded down).
    fn above_m(&self) -> u64 {
        let up = self.up();
        let total: u64 = up.iter().map(|n| self.residents(*n)).sum();
        let n = up.len() as u64;
        up.iter()
            .map(|x| (self.residents(*x) * n).saturating_sub(total) / n.max(1))
            .max()
            .unwrap_or(0)
    }
}

fn node(count: usize) -> Node {
    Node {
        state: State::Serving,
        epoch: 0,
        writes: Vec::new(),
        next_write: 0,
        back_at: None,
        view: vec![None; count],
        next_read: 0,
        reads_fail_until: 0,
        last_read: 0,
        trigger: Trigger::default(),
        last_start: None,
        taken: HashMap::new(),
        k: HashMap::new(),
        suspect: HashMap::new(),
        in_flight: 0,
        sockets_left: SOCKETS_PER_PERIOD,
        pass_due: false,
        starts: VecDeque::new(),
        above_run: None,
        unknown_run: None,
    }
}

/// The time property 7 allows once quiet: the time above, the rest of the
/// actors moved last, and every actor moved at one start per 3 s, with
/// failures' backoffs.
fn bound() -> u64 {
    ABOVE + REST + ACTORS as u64 * 3 + 120
}

struct Report {
    violations: Vec<(u8, String)>,
    started: u64,
    again: u64,
    returns: u64,
    max_overshoot: u64,
    above_m: u64,
}

fn schedule(seed: u64, mutation: Mutation) -> Report {
    let mut rng = Rng::new(seed);
    let count = 3 + rng.below(3) as usize;
    let actors = (0..ACTORS)
        .map(|k| {
            let fixed = k % 12 == 11;
            let big = k % 12 == 10;
            let drift = !fixed && !big && k % 2 == 0;
            Actor {
                key: if fixed {
                    format!("t/app/edge/r.e{k}")
                } else {
                    format!("t/app/counter/c{k:03}")
                },
                holder: (!drift).then_some(0),
                resident_since: 0,
                hot: !drift,
                fixed,
                sockets: if big {
                    150
                } else if rng.chance(70) {
                    0
                } else {
                    1 + rng.below(20)
                },
                moving: false,
                backoff_until: 0,
                by_load: None,
                came_from: None,
            }
        })
        .collect();
    let mut w = World {
        now: 1000,
        nodes: (0..count).map(|_| node(count)).collect(),
        actors,
        flights: Vec::new(),
        hot_node: 0,
        mutation,
        quiet: false,
        failures: 0,
        arrivals: vec![0; count],
        max_overshoot: 0,
        violations: Vec::new(),
        started: 0,
        again: 0,
        returns: 0,
    };
    for n in 0..count {
        w.nodes[n].next_write = w.now + n as u64 % PERIOD;
        w.nodes[n].next_read = w.now + (n as u64 + 1) % PERIOD;
    }
    // At most one restart and one death, early: each pauses every node for
    // the away bound.
    let restart_at = rng.chance(40).then(|| w.now + 60 + rng.below(540));
    let death_at = rng.chance(20).then(|| w.now + 60 + rng.below(540));
    let (restart_node, death_node) = (
        1 + rng.below(count as u64 - 1) as usize,
        rng.below(count as u64) as usize,
    );
    let stable = w.now + STABLE_AT;
    let end = stable + bound();
    let mut last_quiet_start = None;
    while w.now <= end {
        w.now += 1;
        let now = w.now;
        if now == stable {
            w.quiet = true;
        }
        // Faults.
        if !w.quiet {
            if Some(now) == restart_at && w.nodes[restart_node].state == State::Serving {
                w.drain(restart_node, &mut rng);
            }
            if restart_at.is_some_and(|t| now == t + 5)
                && w.nodes[restart_node].state == State::Draining
            {
                let back = 30 + rng.below(30);
                w.stop(restart_node, true, back);
            }
            if Some(now) == death_at && w.nodes[death_node].state == State::Serving {
                let back = 60 + rng.below(60);
                w.stop(death_node, false, back);
            }
            if rng.below(240) == 0 {
                w.hot_node = rng.below(count as u64) as usize;
            }
        }
        // Random suspicions, quiet or not: a forward failed, a socket
        // relayed to a node that went away.
        for o in 0..count {
            if rng.below(60) == 0 {
                let p = rng.below(count as u64) as usize;
                if p != o {
                    w.nodes[o].suspect.insert(p, now + HORIZON);
                }
            }
        }
        for n in 0..count {
            if w.nodes[n].back_at.is_some_and(|t| t <= now) {
                w.restart(n);
            }
        }
        // Heartbeats: written every period, sometimes up to two late.
        for n in 0..count {
            if w.nodes[n].state != State::Down && w.nodes[n].next_write <= now {
                w.write(n, false);
                let late = if !w.quiet && rng.chance(10) {
                    rng.below(2 * PERIOD)
                } else {
                    0
                };
                w.nodes[n].next_write = now + PERIOD + late;
            }
        }
        // Reads: every period, failing for up to five periods at a time.
        for o in 0..count {
            if w.nodes[o].state == State::Down || w.nodes[o].next_read > now {
                continue;
            }
            w.nodes[o].next_read = now + PERIOD;
            if now < w.nodes[o].reads_fail_until {
                continue;
            }
            if !w.quiet && rng.chance(5) {
                w.nodes[o].reads_fail_until = now + PERIOD * (1 + rng.below(5));
                continue;
            }
            let lag = if !w.quiet && rng.chance(20) {
                1 + rng.below(PERIOD)
            } else {
                0
            };
            w.read(o, lag);
        }
        // Each period: the socket budget refills.
        if now.is_multiple_of(PERIOD) {
            for n in &mut w.nodes {
                n.sockets_left = rebalance::Budget {
                    in_flight: 0,
                    sockets_left: n.sockets_left,
                }
                .refilled(SOCKETS_PER_PERIOD)
                .sockets_left;
            }
        }
        w.land();
        // Drift: idle actors hibernate, events wake them where they land.
        for i in 0..w.actors.len() {
            let a = &w.actors[i];
            if a.moving {
                continue;
            }
            match a.holder {
                Some(_) if !w.quiet && !a.hot && rng.below(120) == 0 => {
                    let a = &mut w.actors[i];
                    a.holder = None;
                    a.by_load = None;
                }
                None if a.hot || (!w.quiet && rng.below(30) == 0) => w.wake(i, &mut rng),
                _ => {}
            }
        }
        for o in 0..count {
            let due = (now + o as u64).is_multiple_of(PERIOD)
                || w.nodes[o].pass_due
                || mutation == Mutation::NoK;
            w.nodes[o].pass_due = false;
            if due {
                let before = w.started;
                w.pass(o, &mut rng);
                if w.quiet && w.started > before {
                    last_quiet_start = Some(now);
                }
            }
        }
    }
    if let Some(why) = w.uneven() {
        w.violations
            .push((7, format!("{} s after quiet: {why}", bound())));
    }
    if last_quiet_start.is_some_and(|t| end - t < 60) {
        w.violations.push((
            7,
            format!(
                "a move started {} s before the end",
                end - last_quiet_start.unwrap()
            ),
        ));
    }
    Report {
        above_m: w.above_m(),
        violations: w.violations,
        started: w.started,
        again: w.again,
        returns: w.returns,
        max_overshoot: w.max_overshoot,
    }
}

/// Runs every seed with `mutation`: each one's violations are of the
/// properties `allowed` only, and with a mutation, property `must` fails
/// on at least one seed. Returns the seeds that failed `must`, the moves
/// started and the actors moved again within the rest time, over all seeds.
fn run(mutation: Mutation, allowed: &[u8], must: u8) -> (usize, u64, u64, u64) {
    let (mut failed, mut started, mut again, mut over) = (0, 0, 0, 0);
    let (mut returns, mut above_m) = (0, 0);
    for seed in 0..seeds() {
        Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            let r = schedule(seed, mutation);
            if mutation.real() {
                assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
            }
            assert!(
                r.violations.iter().all(|(p, _)| allowed.contains(p)),
                "seed {seed}: {:?}",
                &r.violations[..r.violations.len().min(5)]
            );
            failed += usize::from(r.violations.iter().any(|(p, _)| *p == must));
            started += r.started;
            again += r.again;
            returns += r.returns;
            over = over.max(r.max_overshoot);
            above_m = above_m.max(r.above_m);
        });
    }
    println!(
        "{mutation:?}: {failed} of {} seeds failed property {must}; {started} moves started, \
         {again} moved again within the rest time ({returns} straight back), overshoot at most \
         {over}, at the end a node at most {above_m} residents above m",
        seeds()
    );
    if !mutation.real() {
        assert!(failed > 0, "{mutation:?} never failed property {must}");
    }
    (failed, started, again, over)
}

#[test]
fn moves_by_load_keep_direction_rest_pace_and_reach_the_band() {
    let (_, started, again, _) = run(Mutation::None, &[], 0);
    assert!(started > 0, "nothing ever moved");
    assert_eq!(again, 0);
}

/// The same with moves of 10 to 20 s, so that two are often in flight: a
/// node gives only what it holds above `m` without them.
#[test]
fn slow_moves_by_load_never_take_a_sender_under_the_mean() {
    let (_, started, again, _) = run(Mutation::SlowMoves, &[], 0);
    assert!(started > 0, "nothing ever moved");
    assert_eq!(again, 0);
}

#[test]
fn counting_the_actors_under_way_gives_too_many() {
    run(Mutation::LeavingCounted, &[2, 3, 7], 2);
}

/// The oscillating mutant: without the rest time, an actor a move brought
/// is moved again within 600 s, back or on along a chain, while the real
/// rule never moves one again within it.
#[test]
fn without_the_rest_time_actors_oscillate() {
    let (_, _, again, _) = run(Mutation::NoRest, &[3, 7], 3);
    assert!(again > 0);
}

#[test]
fn without_the_time_above_moves_start_too_soon() {
    run(Mutation::NoAbove, &[2, 3, 4, 6, 7], 4);
}

#[test]
fn ignoring_freshness_fails_direction() {
    run(Mutation::Stale, &[2, 6, 7], 2);
}

/// `k` ignored (so the share never runs out), with the pace and the two in
/// flight removed, a pass every second and moves that take 10 to 20 s (a
/// slow restore): the senders overshoot. `k` ignored alone does not, nor
/// with only the pace removed: the rule starts one move a pass, and one
/// start per 3 s with two in flight bound the overshoot to `(3 + 2)(N - 1)`
/// by themselves.
#[test]
fn ignoring_k_without_the_pace_or_the_in_flight_limit_overshoots() {
    run(Mutation::NoK, &[2, 3, 5, 6, 7], 6);
}

#[test]
fn a_suspected_peer_taken_as_a_pause_never_reaches_the_band() {
    run(Mutation::SuspicionPause, &[7], 7);
}

/// A node joins `N - 1` equal ones at 600: it is filled to the band, for
/// `N` from 2 to 8, within the time above plus the moves at one per 3 s
/// per node, and then nothing moves.
#[test]
fn a_joiner_is_filled_to_the_band() {
    for count in 2..=8usize {
        let per = 60usize;
        let actors = (0..per * (count - 1))
            .map(|k| Actor {
                key: format!("t/app/counter/j{k:04}"),
                holder: Some(k / per),
                resident_since: 0,
                hot: true,
                fixed: false,
                sockets: 0,
                moving: false,
                backoff_until: 0,
                by_load: None,
                came_from: None,
            })
            .collect();
        let mut w = World {
            now: 1000,
            nodes: (0..count).map(|_| node(count)).collect(),
            actors,
            flights: Vec::new(),
            hot_node: 0,
            mutation: Mutation::None,
            quiet: true,
            failures: 0,
            arrivals: vec![0; count],
            max_overshoot: 0,
            violations: Vec::new(),
            started: 0,
            again: 0,
            returns: 0,
        };
        let mut rng = Rng::new(count as u64);
        let end = w.now + ABOVE + 600;
        let mut last = None;
        while w.now <= end {
            w.now += 1;
            let now = w.now;
            for n in 0..count {
                if w.nodes[n].next_write <= now {
                    w.write(n, false);
                    w.nodes[n].next_write = now + PERIOD;
                }
                if w.nodes[n].next_read <= now {
                    w.read(n, 0);
                    w.nodes[n].next_read = now + PERIOD;
                }
            }
            w.land();
            for i in 0..w.actors.len() {
                if w.actors[i].holder.is_none() && !w.actors[i].moving {
                    w.wake(i, &mut rng);
                }
            }
            for o in 0..count {
                if (now + o as u64).is_multiple_of(PERIOD) || w.nodes[o].pass_due {
                    w.nodes[o].pass_due = false;
                    let before = w.started;
                    w.pass(o, &mut rng);
                    if w.started > before {
                        last = Some(now);
                    }
                }
            }
        }
        // Failed takes put an actor back on whichever node wakes it.
        assert!(
            w.violations.iter().all(|(p, _)| *p == 6),
            "N {count}: {:?}",
            w.violations
        );
        assert_eq!(w.uneven(), None, "N {count}");
        assert!(
            last.is_some_and(|t| end - t >= 60),
            "N {count}: still moving at {last:?}"
        );
        let joiner = w.residents(count - 1);
        println!("N {count}: the joiner holds {joiner}, {} moves", w.started);
        assert!(joiner > 0);
    }
}
