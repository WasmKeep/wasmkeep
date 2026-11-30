//! A bounded interleaving model of ADR 0045 as built in 0.11 (the
//! generation floor of an app, and nodes that no longer read per-actor
//! markers): every interleaving, from a small start finalized at 0.10
//! with markers left from before, of
//!
//! - first acquisitions on nodes of 0.10 (they read the marker unless they
//!   read `markers none`, then the generation floor) and of 0.11 (they
//!   start only on a floor that says `markers none`, then read the
//!   generation floor alone and fail closed on anything else);
//! - an actor's delete and recreate;
//! - `cluster markers clean`, run more than once, each run stopping at any
//!   step (between two of its deletes included) and the next one starting
//!   over;
//! - whole-app restores in place, step by step with their journal, each
//!   stopping at any step and resumed, while a cleanup runs beside them
//!   (nodes are stopped by the restore's fence, and start again after it).
//!
//! The decisions are the crate's own (`wasmkeep_cluster::generation_floor`:
//! the floor's merge, `markers_cleaned`, `seed_from`, the cleanup's
//! judgement and its raise); 0.10's seed, which the crate no longer holds,
//! is written here as 0.10 makes it. The steps between them are the reads
//! and writes the server and the CLI make, one bucket request each, in
//! their order.
//!
//! Checked at every ownership record written: its generation is above
//! every generation the actor's history ever carried, deleted history
//! included (ADR 0045, Context). Each mutation must be caught.
#![allow(dead_code)] // each including suite runs its own scenarios

use std::collections::HashSet;

use wasmkeep_cluster::generation_floor::{
    self as gf, CleanPlan, GenerationFloor, Leftover, Markers,
};

/// A rule broken on purpose; the model must catch each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Mutation {
    None,
    /// The cleanup deletes the markers before it raises the floor.
    DeleteBeforeRaise,
    /// The cleanup writes `markers none` before it raises the floor.
    NoneBeforeRaise,
    /// A node of 0.11 starts and seeds whatever the floor says.
    IgnoreKept,
    /// A restore in place does not read the generation floor it clears.
    RestoreForgetsFloor,
    /// A resumed restore collects the seeds again from what is left
    /// instead of reading its journal.
    ResumeRecollects,
    /// A restore skips a listed marker gone at its read, instead of
    /// failing the run.
    SkipVanished,
}

/// One actor's objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
struct Actor {
    marker: Option<u64>,
    record: Option<u64>,
    /// The highest generation its history keys carry now (0: none).
    keys: u64,
    /// The highest generation its history ever carried.
    ever: u64,
    /// The head generation of the backup a restore copies (0: none).
    plan: u64,
}

/// A node's version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Version {
    /// 0.10 at the floor 0.10: reads the marker, then the floor.
    V10,
    /// 0.11: the floor alone, only under `markers none`.
    V11,
}

/// One step of a node's program.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Task {
    /// An acquisition of actor `n`.
    Acquire(usize),
    /// Actor `n` deletes itself: its history goes, its record stays (ADR
    /// 0028). Only once this node holds it.
    Delete(usize),
}

/// Where an acquisition is, and what it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
struct Acq {
    pc: u8,
    keys: u64,
    marker: Option<u64>,
    floor: (u64, bool),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Node {
    version: Version,
    tasks: Vec<Task>,
    next: usize,
    acq: Option<Acq>,
    /// A node of 0.11 passed its start check (one of 0.10 always has).
    started: bool,
    /// A node of 0.10 read `markers none`.
    markers_none: bool,
    /// The actors it holds.
    holds: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Clean {
    pc: u8,
    floor: (u64, bool),
    listed: Vec<usize>,
    judged: Vec<(usize, u64, Option<u64>)>,
    /// Deletes done.
    deleted: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Phase {
    Prepare,
    Clear,
    Copy,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Restore {
    phase: Phase,
    pc: u8,
    /// Its listing of the state: the floor, and per actor (marker,
    /// record) listed.
    listed_floor: bool,
    listed: Vec<(bool, bool)>,
    /// What the collection read so far: per actor, and the floor.
    collected: Vec<u64>,
    read_floor: Option<u64>,
    /// The journal: the seeds (each with its one added) and the target's
    /// own floor, once saved.
    journal: Option<(Vec<u64>, Option<u64>)>,
    /// Stopped once and resumed.
    resumed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    floor: (u64, bool),
    actors: Vec<Actor>,
    nodes: Vec<Node>,
    clean: Option<Clean>,
    cleans: u8,
    restore: Option<Restore>,
    restores: u8,
    crashes: u8,
}

/// An actor at the start: marker, record, keys, ever, plan.
pub(crate) type ActorStart = (Option<u64>, Option<u64>, u64, u64, u64);

/// What a scenario starts from: an app finalized at 0.10.
#[derive(Debug, Clone)]
pub(crate) struct Start {
    /// (generation, markers none).
    pub(crate) floor: (u64, bool),
    /// Per actor: marker, record, keys, ever, plan.
    pub(crate) actors: Vec<ActorStart>,
    pub(crate) nodes: Vec<(Version, Vec<Task>)>,
    /// Runs of `cluster markers clean` allowed.
    pub(crate) cleans: u8,
    /// Restores in place allowed.
    pub(crate) restores: u8,
    /// Restore runs that may stop and be resumed.
    pub(crate) crashes: u8,
}

/// What every interleaving of a scenario reached.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Reached {
    pub(crate) states: usize,
    pub(crate) records: usize,
    /// Records written by a node of 0.11.
    pub(crate) by_v11: usize,
    /// First records seeded from the generation floor alone (the floor
    /// above the keys).
    pub(crate) from_floor: usize,
    /// Records written after the actor deleted itself.
    pub(crate) recreated: usize,
    /// Markers deleted by a cleanup that were the only carrier.
    pub(crate) folded: usize,
    /// Cleanup runs stopped, and stopped between two deletes.
    pub(crate) clean_stops: usize,
    pub(crate) interrupted_deletes: usize,
    /// Cleanup runs that ended.
    pub(crate) cleans_done: usize,
    /// First acquisitions a node of 0.11 refused (floor not `none`).
    pub(crate) refused: usize,
    pub(crate) restored: usize,
    /// Restores that stopped and were resumed to the end.
    pub(crate) resumed: usize,
    /// Cleanup steps taken while a restore ran.
    pub(crate) overlaps: usize,
}

/// Broken: a record at `generation` for an actor whose history carried
/// `ever`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reused {
    pub(crate) generation: u64,
    pub(crate) ever: u64,
}

fn to_floor((generation, none): (u64, bool)) -> GenerationFloor {
    GenerationFloor {
        generation,
        markers: if none { Markers::None } else { Markers::Kept },
    }
}

fn of_floor(f: GenerationFloor) -> (u64, bool) {
    (f.generation, f.markers == Markers::None)
}

/// [`gf::raise`] on the model's floor.
fn raise(n: &mut State, to: GenerationFloor) {
    n.floor = of_floor(to_floor(n.floor).max(to));
}

/// Explores every interleaving of `start` under `mutation`.
///
/// # Errors
/// The first reused generation found.
pub(crate) fn explore(start: &Start, mutation: Mutation) -> Result<Reached, Reused> {
    let state = State {
        floor: start.floor,
        actors: start
            .actors
            .iter()
            .map(|&(marker, record, keys, ever, plan)| Actor {
                marker,
                record,
                keys,
                ever,
                plan,
            })
            .collect(),
        nodes: start
            .nodes
            .iter()
            .map(|(version, tasks)| Node {
                version: *version,
                tasks: tasks.clone(),
                next: 0,
                acq: None,
                started: *version == Version::V10,
                markers_none: false,
                holds: Vec::new(),
            })
            .collect(),
        clean: None,
        cleans: start.cleans,
        restore: None,
        restores: start.restores,
        crashes: start.crashes,
    };
    let mut seen = HashSet::new();
    let mut reached = Reached::default();
    let mut stack = vec![state];
    while let Some(s) = stack.pop() {
        if !seen.insert(s.clone()) {
            continue;
        }
        reached.states += 1;
        for next in successors(&s, mutation, &mut reached)? {
            stack.push(next);
        }
    }
    Ok(reached)
}

fn successors(s: &State, m: Mutation, r: &mut Reached) -> Result<Vec<State>, Reused> {
    let mut out = Vec::new();
    // The restore's fence: no node runs while it does.
    if s.restore.is_none() {
        for i in 0..s.nodes.len() {
            if let Some(next) = node_step(s, i, m, r)? {
                out.push(next);
            }
        }
    }
    out.extend(clean_steps(s, m, r));
    out.extend(restore_steps(s, m, r));
    Ok(out)
}

/// Writes actor `x`'s record at `generation`, checked.
fn record(n: &mut State, x: usize, generation: u64, r: &mut Reached) -> Result<(), Reused> {
    let a = &mut n.actors[x];
    if generation <= a.ever {
        return Err(Reused {
            generation,
            ever: a.ever,
        });
    }
    a.record = Some(generation);
    // The holder writes its history at its generation.
    a.keys = generation;
    a.ever = generation;
    r.records += 1;
    Ok(())
}

fn node_step(s: &State, i: usize, m: Mutation, r: &mut Reached) -> Result<Option<State>, Reused> {
    let node = &s.nodes[i];
    let mut n = s.clone();
    // The start check of 0.11: the generation floor, read once.
    if !node.started {
        if gf::markers_cleaned(to_floor(s.floor)) || m == Mutation::IgnoreKept {
            n.nodes[i].started = true;
            return Ok(Some(n));
        }
        return Ok(None);
    }
    let Some(&task) = node.tasks.get(node.next) else {
        return Ok(None);
    };
    match task {
        Task::Delete(x) => {
            if node.holds.contains(&x) {
                n.actors[x].keys = 0;
            }
            n.nodes[i].next += 1;
            Ok(Some(n))
        }
        Task::Acquire(x) => {
            let mut acq = node.acq.unwrap_or_default();
            let finish = |n: &mut State| {
                n.nodes[i].acq = None;
                n.nodes[i].next += 1;
            };
            let v11 = node.version == Version::V11;
            match (acq.pc, v11) {
                // The record: one there is acquired from (generation + 1).
                (0, _) => {
                    if let Some(rec) = s.actors[x].record {
                        let deleted = s.actors[x].keys == 0;
                        record(&mut n, x, rec + 1, r)?;
                        if deleted {
                            r.recreated += 1;
                        }
                        if !n.nodes[i].holds.contains(&x) {
                            n.nodes[i].holds.push(x);
                        }
                        finish(&mut n);
                        return Ok(Some(n));
                    }
                    acq.pc = 1;
                }
                // The listing of its keys.
                (1, _) => {
                    acq.keys = s.actors[x].keys;
                    acq.pc = 2;
                }
                // 0.10 only: the marker, unless it read `markers none`.
                (2, false) => {
                    if !node.markers_none {
                        acq.marker = s.actors[x].marker;
                    }
                    acq.pc = 3;
                }
                // The generation floor (0.11 reads nothing before it).
                (2, true) | (3, false) => {
                    acq.floor = s.floor;
                    acq.pc = 4;
                }
                // The decision, and the record's create.
                _ => {
                    let floor = to_floor(acq.floor);
                    let seed = if v11 {
                        let decided = if m == Mutation::IgnoreKept {
                            Some(acq.keys.max(floor.generation))
                        } else {
                            gf::seed_from(floor, acq.keys)
                        };
                        let Some(seed) = decided else {
                            r.refused += 1;
                            finish(&mut n);
                            return Ok(Some(n));
                        };
                        seed
                    } else {
                        // 0.10 at the floor (ADR 0045, section 2, step 5).
                        if floor.markers == Markers::None {
                            n.nodes[i].markers_none = true;
                        }
                        acq.keys.max(acq.marker.unwrap_or(0)).max(floor.generation)
                    };
                    if acq.marker.is_none() && floor.generation > acq.keys {
                        r.from_floor += 1;
                    }
                    if s.actors[x].record.is_some() {
                        // Another node created it meanwhile.
                        finish(&mut n);
                        return Ok(Some(n));
                    }
                    record(&mut n, x, seed + 1, r)?;
                    if v11 {
                        r.by_v11 += 1;
                    }
                    n.nodes[i].holds.push(x);
                    finish(&mut n);
                    return Ok(Some(n));
                }
            }
            n.nodes[i].acq = Some(acq);
            Ok(Some(n))
        }
    }
}

fn plan(c: &Clean) -> CleanPlan {
    CleanPlan {
        floor_key: String::new(),
        floor: to_floor(c.floor),
        leftovers: c
            .judged
            .iter()
            .map(|&(x, g, rec)| gf::judge(x.to_string(), g, rec))
            .collect(),
    }
}

fn clean_raise(n: &mut State, c: &Clean) {
    if let Some(to) = plan(c).raise_to() {
        raise(
            n,
            GenerationFloor {
                generation: to,
                markers: Markers::Kept,
            },
        );
    }
}

/// The `k`-th delete of the run.
fn clean_delete(n: &mut State, c: &Clean, k: usize, r: &mut Reached) {
    let l = &plan(c).leftovers[k];
    let (Leftover::Carried { key, .. } | Leftover::Folded { key, .. }) = l;
    let x: usize = key.parse().unwrap();
    n.actors[x].marker = None;
    if matches!(l, Leftover::Folded { .. }) {
        r.folded += 1;
    }
}

fn clean_steps(s: &State, m: Mutation, r: &mut Reached) -> Vec<State> {
    let Some(c) = &s.clean else {
        if s.cleans == 0 {
            return Vec::new();
        }
        // A run starts.
        let mut n = s.clone();
        n.cleans -= 1;
        n.clean = Some(Clean {
            pc: 0,
            floor: (0, false),
            listed: Vec::new(),
            judged: Vec::new(),
            deleted: 0,
        });
        return vec![n];
    };
    if s.restore.is_some() {
        r.overlaps += 1;
    }
    let mut out = Vec::new();
    // The run stops here; the next one starts over.
    {
        let mut n = s.clone();
        n.clean = None;
        r.clean_stops += 1;
        if c.deleted > 0 && c.deleted < c.judged.len() {
            r.interrupted_deletes += 1;
        }
        out.push(n);
    }
    let mut n = s.clone();
    let mut c = c.clone();
    let deletes = c.judged.len();
    match c.pc {
        // The generation floor's read.
        0 => {
            c.floor = s.floor;
            c.pc = 1;
        }
        // The listing of `leases/`.
        1 => {
            c.listed = (0..s.actors.len())
                .filter(|&x| s.actors[x].marker.is_some())
                .collect();
            c.pc = 2;
        }
        // Each marker, then its record (one step: the record is read
        // after the marker). One deleted since the listing carries nothing.
        2 => {
            if let Some(x) = c.listed.pop() {
                if let Some(g) = s.actors[x].marker {
                    c.judged.push((x, g, s.actors[x].record));
                }
            } else {
                c.pc = 3;
            }
        }
        // The raise, before any delete.
        3 => {
            match m {
                Mutation::DeleteBeforeRaise => {}
                Mutation::NoneBeforeRaise => raise(&mut n, gf::EMPTY),
                _ => clean_raise(&mut n, &c),
            }
            c.pc = 4;
        }
        // One delete per step.
        4 if c.deleted < deletes => {
            clean_delete(&mut n, &c, c.deleted, r);
            c.deleted += 1;
        }
        4 => {
            if m == Mutation::DeleteBeforeRaise {
                clean_raise(&mut n, &c);
            }
            c.pc = 5;
        }
        // The listing after the deletes: empty, `markers none`.
        _ => {
            if n.actors.iter().all(|a| a.marker.is_none()) {
                raise(&mut n, gf::EMPTY);
            }
            n.clean = None;
            r.cleans_done += 1;
            out.push(n);
            return out;
        }
    }
    n.clean = Some(c);
    out.push(n);
    out
}

fn restore_steps(s: &State, m: Mutation, r: &mut Reached) -> Vec<State> {
    let Some(rs) = &s.restore else {
        // A restore starts at a quiet point: no acquisition in flight.
        let quiet = s.nodes.iter().all(|n| n.acq.is_none());
        if s.restores == 0 || !quiet {
            return Vec::new();
        }
        let mut n = s.clone();
        n.restores -= 1;
        n.restore = Some(Restore {
            phase: Phase::Prepare,
            pc: 0,
            listed_floor: false,
            listed: Vec::new(),
            collected: Vec::new(),
            read_floor: None,
            journal: None,
            resumed: false,
        });
        return vec![n];
    };
    let mut out = Vec::new();
    // The run stops here, and is run again: its journal, once saved,
    // carries the seeds.
    if s.crashes > 0 {
        let mut n = s.clone();
        n.crashes -= 1;
        let mut again = rs.clone();
        again.resumed = true;
        again.pc = 0;
        if again.journal.is_none() || m == Mutation::ResumeRecollects {
            again.phase = Phase::Prepare;
            again.journal = None;
            again.collected.clear();
            again.read_floor = None;
        }
        n.restore = Some(again);
        out.push(n);
    }
    let actors = s.actors.len();
    let mut n = s.clone();
    let mut rs = rs.clone();
    match rs.phase {
        Phase::Prepare => {
            let pc = usize::from(rs.pc);
            if pc == 0 {
                // One listing of the state: the history keys name their
                // generations; the floor, the markers and the records are
                // read after it, in its order (the floor first).
                rs.listed_floor = s.floor != (0, false);
                rs.listed = s
                    .actors
                    .iter()
                    .map(|a| (a.marker.is_some(), a.record.is_some()))
                    .collect();
                rs.collected = s.actors.iter().map(|a| a.keys).collect();
                rs.read_floor = None;
            } else if pc == 1 {
                if rs.listed_floor && m != Mutation::RestoreForgetsFloor {
                    rs.read_floor = Some(s.floor.0);
                }
            } else if pc - 2 < actors {
                let x = pc - 2;
                let (marker, rec) = rs.listed[x];
                if marker {
                    match s.actors[x].marker {
                        Some(g) => rs.collected[x] = rs.collected[x].max(g),
                        // Listed and gone: the read fails the run, which
                        // is run again.
                        None if m != Mutation::SkipVanished => {
                            rs.pc = 0;
                            n.restore = Some(rs);
                            out.push(n);
                            return out;
                        }
                        None => {}
                    }
                }
                if rec && let Some(g) = s.actors[x].record {
                    rs.collected[x] = rs.collected[x].max(g);
                }
            } else {
                // The journal: each seed with its one added.
                let seeds = (0..actors)
                    .map(|x| rs.collected[x].max(s.actors[x].plan) + 1)
                    .collect();
                rs.journal = Some((seeds, rs.read_floor));
                rs.phase = Phase::Clear;
                rs.pc = 0;
                n.restore = Some(rs);
                out.push(n);
                return out;
            }
            rs.pc += 1;
        }
        Phase::Clear => {
            let pc = usize::from(rs.pc);
            if pc < actors {
                let a = &mut n.actors[pc];
                a.marker = None;
                a.record = None;
                a.keys = 0;
            } else if pc == actors {
                n.floor = (0, false);
            } else {
                // Listed again: anything written meanwhile (a cleanup's
                // floor) is deleted again.
                let empty = n.floor == (0, false) && n.actors.iter().all(|a| a.marker.is_none());
                if empty {
                    rs.phase = Phase::Copy;
                }
                rs.pc = 0;
                n.restore = Some(rs);
                out.push(n);
                return out;
            }
            rs.pc += 1;
        }
        Phase::Copy => {
            if rs.pc == 0 {
                for a in &mut n.actors {
                    a.keys = a.plan;
                    a.ever = a.ever.max(a.plan);
                }
                rs.pc = 1;
            } else {
                // The one generation floor: the highest seed, above the
                // target's own floor; `none` when `leases/` lists empty.
                let (seeds, kept) = rs.journal.clone().unwrap();
                let mut generation = seeds.iter().copied().max().unwrap_or(0);
                if let Some(k) = kept {
                    generation = generation.max(k + 1);
                }
                let none = n.actors.iter().all(|a| a.marker.is_none());
                raise(&mut n, to_floor((generation, none)));
                n.restore = None;
                r.restored += 1;
                if rs.resumed {
                    r.resumed += 1;
                }
                // The nodes start again: a node of 0.11 checks the floor
                // anew, one of 0.10 reads markers until it reads `none`.
                for node in &mut n.nodes {
                    node.started = node.version == Version::V10;
                    node.markers_none = false;
                    node.holds.clear();
                }
                out.push(n);
                return out;
            }
        }
    }
    n.restore = Some(rs);
    out.push(n);
    out
}
