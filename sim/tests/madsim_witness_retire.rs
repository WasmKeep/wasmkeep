//! ADR 0046: when a witness store forgets a tenure. One actor over several
//! tenures on one store, the real store imported by path: tenures that end
//! cleanly or not, takeovers that seal with a listing behind the bucket and
//! stop before they resolve, landings told or lost, late appends of ended
//! tenures, restarts, and retirements between any two steps.
//!
//! Also: a tenure its record named that wrote nothing and ended uncleanly
//! (its takeover's seal is the store's first sight of it), and the app
//! deleted and created again, its generations starting over, the store
//! forgetting what it held of the earlier app.
//!
//! Also: sweeps (the amendment of 2026-12-12) between any two steps, with
//! no age at all, a judgment and its drop apart: a tenure's history is read
//! from the bucket (its last segment held, and a listing), at the judgment
//! or at the drop, and the owner may append, land, be taken over or
//! followed by a later tenure (or the app created again) in between. A
//! drop may go in steps of a segment or two (#620), each step judged again,
//! with anything else between two steps. The store's safety must not rest
//! on the node's age.
//!
//! Also, in some runs (the amendment of 2026-12-15):
//! - a writer that lands a later segment before an earlier one (#621): the
//!   bucket's chain then ends below the gap until the earlier one lands;
//! - snapshots at the owner's landed head, and their collection at once
//!   (no retention window): every segment and snapshot below one, or of an
//!   earlier generation, goes, but the segment at it (#622: what a
//!   collection took, the store keeps);
//! - a loss accepted: a tail given up, its writes held only on the store
//!   with it, and the next tenure starting from the bucket's chain.
//!
//! And in every run the actor's ownership record (the amendment of
//! 2026-12-23): acquired, released, carrying a tail, written by an accepted
//! loss, removed with an ended actor (ADR 0054, the app's generation floor
//! raised first; other actors' removals raise it too), read as garbage at
//! times, gone with a deleted app. A sweep reads it with the history, at the
//! judgment or at the drop, and the real `takeover::tenure_over` and `removed_over`
//! judge it.
//!
//! - Every restore covers every acknowledged write, whatever was retired
//!   or swept.
//! - A sweep drops no segment the bucket never held, but those an accepted
//!   loss gave up.
//! - Once the actor's last tenure is released, a sweep empties the store,
//!   with no landing told and whatever was collected (#622).
//! - Once every landing is told, the store keeps one tenure of the actor at
//!   most, and no byte.
//! - An actor's newest tenure is never refused an append.
//!
//! Not modelled here: the owner's side (`madsim_witness`, its third part),
//! and the node's directories, which the node's own tests remove and
//! reopen.
//!
//! The mutants run the same seeds as the real store.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[allow(dead_code, unreachable_pub)]
#[path = "support/witness.rs"]
mod support;
#[allow(dead_code, unreachable_pub)]
#[path = "../../crates/wasmkeep-cluster/src/witness.rs"]
mod witness;

use std::collections::{BTreeMap, BTreeSet};
use support::*;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::{self as rh, NodeName, RecordedHead};
use wasmkeep_cluster::takeover::{removed_over, tenure_over};
use wasmkeep_sim::rng::Rng;
use witness::*;

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

const NEVER_HELD: &str = "a sweep dropped a segment the bucket never held";
const LEFT: &str = "a sweep left bytes of a tenure that is over";
const NO_SEAL: &str = "a takeover could not seal its tail";

#[derive(Debug, Default)]
struct Outcome {
    violation: Option<&'static str>,
    retired: usize,
    behind: usize,
    late_refused: usize,
    interrupted: usize,
    restarts: usize,
    recreated: usize,
    unwritten: usize,
    swept: usize,
    stepped: usize,
    kept: usize,
    overtaken: usize,
    unordered: usize,
    collected: usize,
    losses: usize,
    removed: usize,
}

/// What a sweep read of the bucket: the bytes under the last segment's
/// key, the keys listed, and whether the record showed the tenure over.
type Read = (Option<Vec<u8>>, BTreeSet<String>, bool);

/// How a sweep judges the ownership record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ByRecord {
    /// `tenure_over`, the real rule.
    Real,
    /// Not read: the history alone (0.16 to 0.18.0).
    Unread,
    /// Mutant: a later tenure, whatever tail its record carries.
    AnyTail,
    /// Mutant: the tenure's own record counts while it is held.
    StillHeld,
    /// Mutant: a record that cannot be read is taken for a removed one.
    UnreadIsRemoved,
}

struct World {
    store: Store<MemoryDisk>,
    disk: MemoryDisk,
    mutation: Mutation,
    rng: Rng,
    /// What the amendment of 2026-12-15 added draws from its own stream,
    /// so the runs the steps above make keep theirs.
    extra: Rng,
    /// The bucket's segments, by transaction and generation.
    bucket: BTreeMap<(u64, u64), Append>,
    /// The bucket's snapshots.
    snapshots: BTreeSet<Position>,
    /// Every segment the bucket held at some point, by generation and
    /// transaction: a collection removes none of them from here.
    ever: BTreeSet<(u64, u64)>,
    /// The actor's ownership record.
    record: Option<OwnerRecord>,
    by_record: ByRecord,
    /// The app's generation floor.
    floor: u64,
    /// The segments an accepted loss gave up: held on the store alone, by
    /// generation and transaction.
    given_up: BTreeSet<(u64, u64)>,
    acknowledged: BTreeSet<u64>,
    /// The last segment each tenure that named the store asked it to hold.
    last: BTreeMap<u64, Position>,
    /// The tenures a takeover sealed.
    sealed: BTreeSet<u64>,
    /// The newest transaction any tenure wrote.
    txid: u64,
    /// Sweeps judged and not dropped yet (or dropped in part): the tenure
    /// as judged, and what the bucket showed if it was read then.
    pending: Vec<(Held, Option<Read>)>,
    /// What this run does besides: lands out of order, collects, accepts
    /// losses.
    unordered: bool,
    collecting: bool,
    losing: bool,
    out: Outcome,
}

fn key(a: &Append) -> String {
    format!(
        "wal/{:016x}-{:016x}-{:016x}.ltx",
        a.segment.txid, a.generation, a.parent.generation
    )
}

fn snapshot_key(p: Position) -> String {
    format!("snapshot/{:016x}-{:016x}.ltx", p.txid, p.generation)
}

impl World {
    /// Where a restore or a takeover's listing ends: from the newest
    /// snapshot (or the empty database), the segments that follow one
    /// another, up to the first gap.
    fn head(&self) -> Position {
        let mut chain = self
            .snapshots
            .iter()
            .max_by_key(|p| (p.txid, p.generation))
            .copied()
            .unwrap_or_default();
        for a in self.bucket.range((chain.txid + 1, 0)..).map(|(_, a)| a) {
            if a.parent == chain {
                chain = a.segment;
            }
        }
        chain
    }

    fn land(&mut self, a: Append) {
        self.ever.insert((a.generation, a.segment.txid));
        self.bucket.insert((a.segment.txid, a.generation), a);
    }

    /// The owner of `generation` snapshots its landed head, and collects
    /// at once what is below it.
    fn collect(&mut self, generation: u64) {
        if !self.collecting || !self.extra.chance(30) {
            return;
        }
        let at = self.head();
        if at.generation != generation {
            return;
        }
        self.snapshots.insert(at);
        let below = |p: Position| (p.txid < at.txid || p.generation < at.generation) && p != at;
        self.bucket.retain(|_, a| !below(a.segment));
        self.snapshots.retain(|p| !below(*p));
        self.out.collected += 1;
    }

    /// The record as a tenure or a takeover at `generation` writes it.
    fn write_record(&mut self, generation: u64, held: bool, tail: Option<u64>) {
        let node = NodeName::new("w").unwrap();
        let store = rh::StoreId(ID.0);
        self.record = Some(OwnerRecord {
            holder: held.then(|| ("a".to_owned(), format!("i{generation}"))),
            generation,
            recorded: Some(RecordedHead {
                witness: (held && tail.is_none()).then_some(rh::Witness { node, store }),
                tail: tail.map(|generation| rh::Tail {
                    node,
                    store,
                    generation,
                }),
                ..RecordedHead::UNKNOWN
            }),
        });
    }

    /// Whether the record shows tenure `generation` over, as this run's
    /// sweeps judge it.
    fn over(&mut self, generation: u64) -> bool {
        if self.by_record == ByRecord::Unread {
            return false;
        }
        let unreadable = self.extra.chance(10);
        if unreadable && self.by_record != ByRecord::UnreadIsRemoved {
            return false;
        }
        let Some(record) = self.record.as_ref().filter(|_| !unreadable) else {
            return removed_over(self.floor, generation);
        };
        match self.by_record {
            ByRecord::Real | ByRecord::UnreadIsRemoved => tenure_over(record, generation),
            ByRecord::Unread => false,
            ByRecord::AnyTail => record.generation > generation,
            ByRecord::StillHeld => record.generation >= generation && record.tail().is_none(),
        }
    }

    fn segment(&mut self, generation: u64, parent: Position) -> Append {
        self.txid += 1;
        Append {
            actor: ACTOR.into(),
            generation,
            segment: Position {
                generation,
                txid: self.txid,
            },
            parent,
            bytes: self.txid.to_be_bytes().to_vec(),
        }
    }

    /// Whether this run judges as the real store and the real rule do.
    fn real(&self) -> bool {
        self.mutation == Mutation::None
            && matches!(self.by_record, ByRecord::Real | ByRecord::Unread)
    }

    fn violate(&mut self, what: &'static str) {
        self.out.violation.get_or_insert(what);
    }

    /// What can happen between any two steps: a retirement, a restart, a
    /// late append of a tenure that is over.
    fn between(&mut self) {
        // Over, and known so by the store: sealed, or below a later tenure
        // that named it.
        let newest = self.last.keys().next_back().copied().unwrap_or(0);
        let over: Vec<u64> = self
            .last
            .keys()
            .copied()
            .filter(|g| self.sealed.contains(g) || *g < newest)
            .collect();
        self.sweep();
        if self.rng.chance(40) {
            while self.store.retire().unwrap().is_some() {
                self.out.retired += 1;
            }
        }
        if self.rng.chance(10) {
            // Judgments are the process's: gone with it.
            self.pending.clear();
            self.disk.crash();
            self.store = Store::open(self.disk.clone(), OTHER_ID, STORE_BYTES).unwrap();
            self.store.mutate(self.mutation);
            self.out.restarts += 1;
        }
        if self.rng.chance(30)
            && let Some(&generation) = over.get(self.rng.below(over.len().max(1) as u64) as usize)
            && let Some(&parent) = self.last.get(&generation)
        {
            // Of a tenure that ended: its owner's hold is over, so nothing
            // acknowledges it, and the bucket never takes it.
            let late = Append {
                actor: ACTOR.into(),
                generation,
                segment: Position {
                    generation,
                    txid: parent.txid + 1,
                },
                parent,
                bytes: vec![0xee; 8],
            };
            match self.store.append(ID, late) {
                Err(Error::Sealed) => self.out.late_refused += 1,
                Ok(_) => {}
                // The real store refuses it as sealed, nothing else. A
                // mutant may have lost what refuses it (the newest tenure,
                // its seal), take it, then sweep it and refuse its replay
                // (`Conflict`): its violation is looked for elsewhere.
                Err(e) => assert_ne!(
                    self.mutation,
                    Mutation::None,
                    "unexpected late append: {e:?}"
                ),
            }
        }
    }

    /// What the bucket shows of `held`'s history: the bytes under its last
    /// segment's key, and every key listed.
    fn read(&mut self, held: &Held) -> Read {
        let last = self
            .bucket
            .get(&(held.segment.txid, held.generation))
            .filter(|a| a.segment == held.segment && a.parent == held.parent)
            .map(|a| a.bytes.clone());
        let keys = self
            .bucket
            .values()
            .map(key)
            .chain(self.snapshots.iter().map(|p| snapshot_key(*p)))
            .collect();
        (last, keys, self.over(held.generation))
    }

    /// The segments the store holds of tenure `generation`.
    fn holds(&self, generation: u64) -> BTreeSet<(u64, u64)> {
        self.store
            .entries()
            .filter(|a| a.generation == generation)
            .map(|a| (a.generation, a.segment.txid))
            .collect()
    }

    /// A sweep: a tenure judged, its bucket read now or at the drop; or
    /// a judgment of before dropped now, in one call or in steps.
    fn sweep(&mut self) {
        if self.rng.chance(30) {
            let held: Vec<Held> = self.store.held().collect();
            if let Some(h) = held.get(self.rng.below(held.len().max(1) as u64) as usize) {
                let h = h.clone();
                let read = self.rng.chance(50).then(|| self.read(&h));
                self.pending.push((h, read));
            }
        }
        if self.rng.chance(40) && !self.pending.is_empty() {
            let i = self.rng.below(self.pending.len() as u64) as usize;
            let (h, read) = self.pending.swap_remove(i);
            let read = read.unwrap_or_else(|| self.read(&h));
            let most = if self.extra.chance(50) {
                1 + self.extra.below(2) as usize
            } else {
                usize::MAX
            };
            let before = self.holds(h.generation);
            let shown = Shown {
                last: read.0.as_deref(),
                keys: &read.1,
                over: read.2,
            };
            let swept = self.store.sweep(&h, shown, most);
            let after = self.holds(h.generation);
            if before
                .difference(&after)
                .any(|p| !self.ever.contains(p) && !self.given_up.contains(p))
            {
                self.violate(NEVER_HELD);
            }
            match swept {
                Ok(Swept::Dropped(_)) => self.out.swept += 1,
                // The next step, with anything between.
                Ok(Swept::More(_)) => {
                    self.out.stepped += 1;
                    self.pending.push((h, Some(read)));
                }
                Ok(Swept::NotCovered) => self.out.kept += 1,
                Ok(Swept::Gone) => self.out.overtaken += 1,
                Err(e) => panic!("a sweep failed: {e:?}"),
            }
        }
    }

    /// A landing told. The real store takes every one of them.
    fn told(&mut self, generation: u64, at: Position) {
        let taken = self.store.landed(ID, ACTOR, generation, at);
        assert!(
            taken.is_ok() || !self.real(),
            "a landing refused: {taken:?}"
        );
    }

    /// A restore at `head`: it must cover every acknowledged write.
    fn restore(&mut self, head: Position) {
        if self.acknowledged.iter().any(|txid| *txid > head.txid) {
            self.violate("a restore behind acknowledged writes");
        }
    }
}

fn simulate(seed: u64, mutation: Mutation) -> Outcome {
    simulate_judging(seed, mutation, ByRecord::Real)
}

fn simulate_judging(seed: u64, mutation: Mutation, by_record: ByRecord) -> Outcome {
    let disk = MemoryDisk::default();
    let mut store = Store::open(disk.clone(), ID, STORE_BYTES).unwrap();
    store.mutate(mutation);
    let mut extra = Rng::new(seed ^ 0x0046_1215);
    let (unordered, collecting, losing) = (extra.chance(50), extra.chance(50), extra.chance(50));
    let mut w = World {
        store,
        disk,
        mutation,
        rng: Rng::new(seed ^ 0x0046_0008),
        extra,
        bucket: BTreeMap::new(),
        snapshots: BTreeSet::new(),
        ever: BTreeSet::new(),
        record: None,
        by_record,
        floor: 0,
        given_up: BTreeSet::new(),
        acknowledged: BTreeSet::new(),
        last: BTreeMap::new(),
        sealed: BTreeSet::new(),
        txid: 0,
        pending: Vec::new(),
        unordered,
        collecting,
        losing,
        out: Outcome::default(),
    };
    // The record's pointer to an earlier tenure.
    let mut tail: Option<u64> = None;
    // A listing a takeover may still be served: the head before the last
    // takeover's uploads.
    let mut stale: Option<Position> = None;
    let tenures = 4 + w.rng.below(5);
    let mut generation = 0;
    for _ in 0..tenures {
        generation += 1;
        w.between();
        if tail.is_none() && generation > 1 && w.rng.chance(12) {
            // The app deleted and created again: an empty bucket, and
            // generations that start over. Its nodes forget what their
            // stores held of the earlier app before they serve the new one.
            // A sweep may have judged and read a tenure of the earlier app
            // just before: its steps come after, on the new one's store.
            let held: Vec<Held> = w.store.held().collect();
            if let Some(h) = held.last()
                && w.extra.chance(50)
            {
                let h = h.clone();
                let read = w.read(&h);
                w.pending.push((h, Some(read)));
            }
            while w.store.forget("tenant/app/").unwrap().is_some() {}
            w.bucket.clear();
            w.snapshots.clear();
            w.ever.clear();
            w.record = None;
            w.floor = 0;
            w.given_up.clear();
            w.acknowledged.clear();
            w.last.clear();
            w.sealed.clear();
            stale = None;
            w.txid = 0;
            generation = 1;
            w.out.recreated += 1;
        }
        if tail.is_none() && generation > 1 && w.extra.chance(15) {
            // The actor ended and was removed: the floor raised to its
            // record's generation, its record and its history gone. Back
            // later, it starts above the floor, from nothing.
            w.floor = w.floor.max(generation - 1);
            w.record = None;
            w.bucket.clear();
            w.snapshots.clear();
            w.acknowledged.clear();
            w.txid = 0;
            stale = None;
            w.out.removed += 1;
            w.between();
        }
        if w.extra.chance(20) {
            // Another actor of the app was removed.
            w.floor = w.floor.max(generation + w.extra.below(4));
        }
        if let Some(of) = tail
            && w.losing
            && w.extra.chance(35)
        {
            // `accept-loss`: the record's pointer given up, one generation
            // up. What the tail's tenure held only on the store is lost;
            // the next tenure starts from the bucket's chain, and writes
            // on from there (its transactions after that head).
            let head = w.head();
            w.acknowledged.retain(|txid| *txid <= head.txid);
            w.txid = head.txid;
            stale = None;
            tail = None;
            w.write_record(generation, false, None);
            // The history alone tells no accepted loss: a sweep that does
            // not read the record may not drop what one gave up.
            if w.by_record != ByRecord::Unread {
                let lost: Vec<_> = w.holds(of).difference(&w.ever).copied().collect();
                w.given_up.extend(lost);
            }
            generation += 1;
            w.out.losses += 1;
        }
        w.write_record(generation, true, tail);
        if let Some(of) = tail {
            // The takeover's record is written, and it has not sealed yet
            // (its witness does not answer): sweeps in between.
            while w.extra.chance(50) {
                w.sweep();
            }
            // Rule 2: resolve the tail before the restore. Rule 4: this
            // tenure names no witness.
            let mut listed = match stale.take() {
                Some(head) if w.rng.chance(50) => head,
                _ => w.head(),
            };
            let sealed = match w.store.seal(ID, ACTOR, of, listed) {
                Err(Error::Gap) => {
                    w.out.behind += 1;
                    listed = w.head();
                    w.store.seal(ID, ACTOR, of, listed)
                }
                answer => answer,
            };
            let Ok(held) = sealed else {
                w.violate(NO_SEAL);
                break;
            };
            w.sealed.insert(of);
            stale = Some(listed);
            let mut head = listed;
            // Checked before anything is uploaded: one chain on the head
            // listed. The real store never answers anything else; a taker
            // that got something else uploads nothing and waits.
            let mut chain = listed;
            let one_chain = held.iter().all(|a| {
                let follows = a.parent == chain;
                chain = a.segment;
                follows
            });
            if !one_chain {
                assert_ne!(
                    mutation,
                    Mutation::None,
                    "seed {seed}: the tail is one chain"
                );
                continue;
            }
            for a in held {
                head = a.segment;
                w.land(a);
            }
            if w.rng.chance(70) {
                let at = Position {
                    generation: of,
                    txid: head.txid,
                };
                if head.generation == of {
                    w.told(of, at);
                }
            }
            w.between();
            if w.rng.chance(30) {
                // Stopped before it resolved: the next tenure carries the
                // tail (rule 3).
                w.out.interrupted += 1;
                continue;
            }
            w.restore(head);
            tail = None;
            // Its own writes, at the bucket alone.
            for _ in 0..w.rng.below(3) {
                let a = w.segment(generation, w.head());
                w.acknowledged.insert(a.segment.txid);
                w.land(a);
            }
            w.collect(generation);
            w.write_record(generation, false, None);
            continue;
        }
        w.restore(w.head());
        stale = None;
        let mut head = w.head();
        let mut backlog: Vec<Append> = Vec::new();
        for _ in 0..w.rng.below(5) {
            let a = w.segment(generation, head);
            match w.store.append(ID, a.clone()) {
                Ok(Answer::Held) => {}
                // Only a broken store refuses its actor's newest tenure:
                // the level ends there, and the write is not acknowledged.
                answer => {
                    assert_ne!(mutation, Mutation::None, "seed {seed}: {answer:?}");
                    w.violate("an actor's newest tenure was refused an append");
                    w.txid -= 1;
                    break;
                }
            }
            head = a.segment;
            w.last.insert(generation, head);
            w.acknowledged.insert(a.segment.txid);
            backlog.push(a);
            // The uploader, in order; a landing told, or lost. Or a writer
            // that lands the next segment before the first (#621), telling
            // nothing.
            while w.rng.chance(50) && !backlog.is_empty() {
                if w.unordered && backlog.len() > 1 && w.extra.chance(50) {
                    let early = backlog.remove(1);
                    w.land(early);
                    w.out.unordered += 1;
                    continue;
                }
                let landed = backlog.remove(0);
                let at = landed.segment;
                w.land(landed);
                if w.rng.chance(60) {
                    w.told(generation, at);
                }
            }
            w.collect(generation);
            w.between();
        }
        if !w.last.contains_key(&generation) {
            // Named in the record, nothing written: nothing on the store.
            // Ended uncleanly, it is still the next acquisition's tail,
            // and that takeover's seal is the store's first sight of it.
            if w.rng.chance(30) {
                tail = Some(generation);
                w.out.unwritten += 1;
            } else {
                w.write_record(generation, false, None);
            }
            continue;
        }
        if w.rng.chance(60) {
            // A clean end: the backlog lands first, and the release names
            // neither field (rule 5).
            for a in backlog.drain(..) {
                w.land(a);
            }
            if w.rng.chance(60) {
                w.told(generation, head);
            }
            w.collect(generation);
            w.write_record(generation, false, None);
        } else {
            // An unclean end: the next acquisition carries it as its tail
            // (rule 1).
            tail = Some(generation);
        }
    }
    // Every landing is told at last; a tail still carried is resolved.
    if w.out.violation.is_none()
        && let Some(of) = tail
    {
        let listed = w.head();
        match w.store.seal(ID, ACTOR, of, listed) {
            Ok(held) => {
                w.sealed.insert(of);
                let mut head = listed;
                for a in held {
                    if a.segment.txid > head.txid {
                        head = a.segment;
                        w.land(a);
                    }
                }
                w.restore(head);
            }
            Err(_) => w.violate(NO_SEAL),
        }
    }
    // The last takeover released: with no landing told, a sweep of each
    // tenure left empties the store, whatever a compaction collected.
    w.write_record(generation + 1, false, None);
    if w.out.violation.is_none() && w.extra.chance(50) {
        for h in w.store.held().collect::<Vec<_>>() {
            let mut read = w.read(&h);
            // At last, a record that reads.
            read.2 |= w.by_record != ByRecord::Unread;
            let shown = Shown {
                last: read.0.as_deref(),
                keys: &read.1,
                over: read.2,
            };
            let _ = w.store.sweep(&h, shown, usize::MAX);
        }
        if w.store.bytes() > 0 {
            w.violate(LEFT);
        }
    }
    let told: Vec<(u64, Position)> = w.last.iter().map(|(g, at)| (*g, *at)).collect();
    for (generation, at) in told {
        let _ = w.store.landed(ID, ACTOR, generation, at);
    }
    while w.store.retire().unwrap().is_some() {
        w.out.retired += 1;
    }
    if w.out.violation.is_none() && (w.store.tenures() > 1 || w.store.bytes() > 0) {
        w.violate("a tenure that is over stays on the store");
    }
    w.out
}

#[test]
fn a_store_forgets_only_tenures_that_are_over() {
    let mut total = Outcome::default();
    for seed in 0..seeds() {
        let out = simulate(seed, Mutation::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.swept += out.swept;
        total.stepped += out.stepped;
        total.kept += out.kept;
        total.overtaken += out.overtaken;
        total.retired += out.retired;
        total.behind += out.behind;
        total.late_refused += out.late_refused;
        total.interrupted += out.interrupted;
        total.restarts += out.restarts;
        total.recreated += out.recreated;
        total.unwritten += out.unwritten;
        total.unordered += out.unordered;
        total.collected += out.collected;
        total.losses += out.losses;
        total.removed += out.removed;
    }
    let t = &total;
    assert!(
        t.retired > 0
            && t.behind > 0
            && t.late_refused > 0
            && t.interrupted > 0
            && t.restarts > 0
            && t.recreated > 0
            && t.unwritten > 0
            && t.swept > 0
            && t.stepped > 0
            && t.kept > 0
            && t.overtaken > 0
            && t.unordered > 0
            && t.collected > 0
            && t.losses > 0
            && t.removed > 0,
        "{t:?}"
    );
    eprintln!(
        "safe: {} seeds; {} tenures retired, {} seals behind, {} late appends refused, {} takeovers interrupted, {} restarts, {} apps created again, {} unclean tenures that wrote nothing, {} sweeps dropped bytes ({} steps left more), {} kept them, {} were overtaken; {} segments landed early, {} collections, {} losses accepted, {} actors removed",
        seeds(),
        t.retired,
        t.behind,
        t.late_refused,
        t.interrupted,
        t.restarts,
        t.recreated,
        t.unwritten,
        t.swept,
        t.stepped,
        t.kept,
        t.overtaken,
        t.unordered,
        t.collected,
        t.losses,
        t.removed
    );
}

/// `expected`: the violations that count as the mutant caught.
fn caught(mutation: Mutation, expected: &[&'static str]) {
    caught_judging(mutation, ByRecord::Real, expected);
}

fn caught_judging(mutation: Mutation, by_record: ByRecord, expected: &[&'static str]) {
    let mut first = None;
    let mut count = 0;
    for seed in 0..seeds() {
        if let Some(found) = simulate_judging(seed, mutation, by_record).violation
            && expected.contains(&found)
        {
            first.get_or_insert((seed, found));
            count += 1;
        }
    }
    assert!(count > 0, "{mutation:?} {by_record:?} was never caught");
    let (seed, found) = first.unwrap();
    eprintln!(
        "{mutation:?} {by_record:?}: {count}/{} seeds caught, first seed {seed}: {found}",
        seeds()
    );
}

/// A sealed tenure that holds nothing is still what tells a takeover its
/// listing is behind: retired while it is its actor's newest, a seal at a
/// stale head is answered "nothing above it".
#[test]
fn retiring_an_actors_newest_tenure_is_caught() {
    caught(
        Mutation::RetireNewest,
        &["a restore behind acknowledged writes"],
    );
}

/// A tenure that is over takes no append: one taken after its files went
/// would bring it back for good.
#[test]
fn an_append_to_a_tenure_that_is_over_is_caught() {
    caught(
        Mutation::AppendToPassed,
        &["a tenure that is over stays on the store"],
    );
}

/// An app created again starts its generations over: with its old tenures
/// left on the store, its first appends are below them and refused.
#[test]
fn keeping_the_tenures_of_an_app_created_again_is_caught() {
    caught(
        Mutation::ForgetKeeps,
        &["an actor's newest tenure was refused an append"],
    );
}

/// A sweep that drops a tenure's bytes without the bucket returning its
/// segment (an empty or unread history taken as covering it): the store's
/// landing mark is then past anything the bucket holds, and a takeover can
/// never seal the tail (it would wait for `accept-loss`, giving up writes
/// that were acknowledged).
#[test]
fn a_sweep_without_the_bucket_is_caught() {
    caught(Mutation::SweepWithoutBucket, &[NEVER_HELD, NO_SEAL]);
}

/// A sweep that drops everything held at the drop, not only up to the
/// segment the bucket returned: what an owner appended since goes, and a
/// takeover can never seal the tail.
#[test]
fn a_sweep_past_the_segment_judged_is_caught() {
    caught(Mutation::SweepAll, &[NEVER_HELD, NO_SEAL]);
}

/// #621: a sweep that judges on the last segment alone, with a writer that
/// landed it before an earlier one: the earlier one goes, and a takeover
/// whose listing ends at the gap is told "behind" for good.
#[test]
fn a_sweep_on_the_last_segment_alone_is_caught() {
    caught(Mutation::SweepUnlisted, &[NEVER_HELD, NO_SEAL]);
}

/// #622: a later generation's head in the listing taken as coverage (rule
/// 6), with no record read. It also follows an accepted loss, where the
/// bucket never held what the store holds, and the listing does not say so.
#[test]
fn a_later_generation_taken_as_coverage_is_caught() {
    caught_judging(
        Mutation::SweepLaterGeneration,
        ByRecord::Unread,
        &[NEVER_HELD],
    );
}

/// #622: judged on the history alone, a tenure whose segments a later
/// compaction collected stays on the store for good.
#[test]
fn a_sweep_that_reads_no_record_leaves_what_was_collected() {
    caught_judging(Mutation::None, ByRecord::Unread, &[LEFT]);
}

/// A later tenure is not enough: its record may still carry the tail of
/// the one judged, whose bytes its takeover has yet to seal.
#[test]
fn a_record_judged_without_its_tail_is_caught() {
    caught_judging(Mutation::None, ByRecord::AnyTail, &[NEVER_HELD, NO_SEAL]);
}

/// A record that cannot be read is not an absent one: its tail may be owed,
/// and the floor above it another actor's.
#[test]
fn an_unreadable_record_taken_as_removed_is_caught() {
    caught_judging(
        Mutation::None,
        ByRecord::UnreadIsRemoved,
        &[NEVER_HELD, NO_SEAL],
    );
}

/// A tenure's own record, held, says nothing of what it has yet to land.
#[test]
fn a_tenure_still_held_taken_as_over_is_caught() {
    caught_judging(Mutation::None, ByRecord::StillHeld, &[NEVER_HELD, NO_SEAL]);
}

/// #620, one schedule: a sweep judged and read, one step dropped; then the
/// app deleted and created again (the store forgets the tenure, and the new
/// app's tenure of the same name holds the same transactions, none of them
/// landed in its empty bucket); then the next step on the old judgment.
/// What it drops the bucket never held, unless the step judges again.
fn created_again_between_two_steps(mutation: Mutation) -> Option<&'static str> {
    let mut store = Store::open(MemoryDisk::default(), ID, STORE_BYTES).unwrap();
    store.mutate(mutation);
    let segment = |txid: u64| Append {
        actor: ACTOR.into(),
        generation: 1,
        segment: Position {
            generation: 1,
            txid,
        },
        parent: Position {
            generation: u64::from(txid > 1),
            txid: txid - 1,
        },
        bytes: txid.to_be_bytes().to_vec(),
    };
    let held_txids = |store: &Store<MemoryDisk>| -> BTreeSet<u64> {
        store.entries().map(|a| a.segment.txid).collect()
    };
    // The earlier app: three segments, landed, the landings lost.
    for txid in 1..=3 {
        store.append(ID, segment(txid)).unwrap();
    }
    let judged = store.held().next().unwrap();
    let keys: BTreeSet<String> = (1..=3).map(|txid| key(&segment(txid))).collect();
    let last = segment(3).bytes;
    let shown = Shown {
        last: Some(&last),
        keys: &keys,
        over: false,
    };
    assert_eq!(store.sweep(&judged, shown, 1), Ok(Swept::More(8)));
    // The app created again: nothing of the new one in the bucket.
    while store.forget("tenant/app/").unwrap().is_some() {}
    for txid in 1..=3 {
        store.append(ID, segment(txid)).unwrap();
    }
    let before = held_txids(&store);
    let _ = store.sweep(&judged, shown, 1);
    (held_txids(&store) != before).then_some(NEVER_HELD)
}

#[test]
fn a_step_after_the_app_was_created_again_drops_nothing() {
    assert_eq!(created_again_between_two_steps(Mutation::None), None);
}

/// A step that does not judge again whether the tenure is still the one
/// judged ([`Mutation::SweepUnchecked`]).
#[test]
fn a_step_that_does_not_judge_again_is_caught() {
    assert_eq!(
        created_again_between_two_steps(Mutation::SweepUnchecked),
        Some(NEVER_HELD)
    );
    eprintln!("SweepUnchecked: caught by its schedule: {NEVER_HELD}");
}
