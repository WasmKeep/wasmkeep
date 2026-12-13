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
//! no age at all, a judgment and its drop apart: a tenure's last segment
//! held is read from the bucket, at the judgment or at the drop, and the
//! owner may append, land, be taken over or followed by a later tenure (or
//! the app created again) in between. The store's safety must not rest on
//! the node's age.
//!
//! - Every restore covers every acknowledged write, whatever was retired
//!   or swept.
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
use wasmkeep_sim::rng::Rng;
use witness::*;

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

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
    kept: usize,
    overtaken: usize,
}

struct World {
    store: Store<MemoryDisk>,
    disk: MemoryDisk,
    mutation: Mutation,
    rng: Rng,
    /// The bucket's chain: each segment by its transaction.
    bucket: BTreeMap<u64, Append>,
    acknowledged: BTreeSet<u64>,
    /// The last segment each tenure that named the store asked it to hold.
    last: BTreeMap<u64, Position>,
    /// The tenures a takeover sealed.
    sealed: BTreeSet<u64>,
    /// The newest transaction any tenure wrote.
    txid: u64,
    /// Sweeps judged and not dropped yet: the tenure as judged, and what
    /// the bucket returned if it was read then.
    pending: Vec<(Held, Option<Option<Vec<u8>>>)>,
    out: Outcome,
}

impl World {
    fn head(&self) -> Position {
        self.bucket
            .last_key_value()
            .map_or(Position::default(), |(_, a)| a.segment)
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

    /// What the bucket returns under the key of `held`'s last segment.
    fn read(&self, held: &Held) -> Option<Vec<u8>> {
        self.bucket
            .get(&held.segment.txid)
            .filter(|a| a.segment == held.segment && a.parent == held.parent)
            .map(|a| a.bytes.clone())
    }

    /// A sweep: a tenure judged, its bucket read now or at the drop; or
    /// a judgment of before dropped now.
    fn sweep(&mut self) {
        if self.rng.chance(30) {
            let held: Vec<Held> = self.store.held().collect();
            if let Some(h) = held.get(self.rng.below(held.len().max(1) as u64) as usize) {
                let read = self.rng.chance(50).then(|| self.read(h));
                self.pending.push((h.clone(), read));
            }
        }
        if self.rng.chance(40) && !self.pending.is_empty() {
            let i = self.rng.below(self.pending.len() as u64) as usize;
            let (h, read) = self.pending.swap_remove(i);
            let read = read.unwrap_or_else(|| self.read(&h));
            match self.store.sweep(&h, read.as_deref()) {
                Ok(Swept::Dropped(_)) => self.out.swept += 1,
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
            taken.is_ok() || self.mutation != Mutation::None,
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
    let disk = MemoryDisk::default();
    let mut store = Store::open(disk.clone(), ID, STORE_BYTES).unwrap();
    store.mutate(mutation);
    let mut w = World {
        store,
        disk,
        mutation,
        rng: Rng::new(seed ^ 0x0046_0008),
        bucket: BTreeMap::new(),
        acknowledged: BTreeSet::new(),
        last: BTreeMap::new(),
        sealed: BTreeSet::new(),
        txid: 0,
        pending: Vec::new(),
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
            while w.store.forget("tenant/app/").unwrap().is_some() {}
            w.bucket.clear();
            w.acknowledged.clear();
            w.last.clear();
            w.sealed.clear();
            stale = None;
            w.txid = 0;
            generation = 1;
            w.out.recreated += 1;
        }
        if let Some(of) = tail {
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
                w.violate("a takeover could not seal its tail");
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
                w.bucket.insert(a.segment.txid, a);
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
                w.bucket.insert(a.segment.txid, a);
            }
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
            // The uploader, in order; a landing told, or lost.
            while w.rng.chance(50) && !backlog.is_empty() {
                let landed = backlog.remove(0);
                let at = landed.segment;
                w.bucket.insert(at.txid, landed);
                if w.rng.chance(60) {
                    w.told(generation, at);
                }
            }
            w.between();
        }
        if !w.last.contains_key(&generation) {
            // Named in the record, nothing written: nothing on the store.
            // Ended uncleanly, it is still the next acquisition's tail,
            // and that takeover's seal is the store's first sight of it.
            if w.rng.chance(30) {
                tail = Some(generation);
                w.out.unwritten += 1;
            }
            continue;
        }
        if w.rng.chance(60) {
            // A clean end: the backlog lands first, and the release names
            // neither field (rule 5).
            for a in backlog.drain(..) {
                w.bucket.insert(a.segment.txid, a);
            }
            if w.rng.chance(60) {
                w.told(generation, head);
            }
        } else {
            // An unclean end: the next acquisition carries it as its tail
            // (rule 1).
            tail = Some(generation);
        }
    }
    // Every landing is told at last; a tail still carried is resolved.
    if let Some(of) = tail {
        let listed = w.head();
        match w.store.seal(ID, ACTOR, of, listed) {
            Ok(held) => {
                w.sealed.insert(of);
                let mut head = listed;
                for a in held {
                    if a.segment.txid > head.txid {
                        head = a.segment;
                        w.bucket.insert(a.segment.txid, a);
                    }
                }
                w.restore(head);
            }
            Err(_) => w.violate("a takeover could not seal its tail"),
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
    let (mut retired, mut behind, mut late, mut interrupted, mut restarts) = (0, 0, 0, 0, 0);
    let (mut recreated, mut unwritten) = (0, 0);
    let (mut swept, mut kept, mut overtaken) = (0, 0, 0);
    for seed in 0..seeds() {
        let out = simulate(seed, Mutation::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        swept += out.swept;
        kept += out.kept;
        overtaken += out.overtaken;
        retired += out.retired;
        behind += out.behind;
        late += out.late_refused;
        interrupted += out.interrupted;
        restarts += out.restarts;
        recreated += out.recreated;
        unwritten += out.unwritten;
    }
    assert!(
        retired > 0
            && behind > 0
            && late > 0
            && interrupted > 0
            && restarts > 0
            && recreated > 0
            && unwritten > 0
            && swept > 0
            && kept > 0
            && overtaken > 0,
        "retired {retired}, behind {behind}, late {late}, interrupted {interrupted}, restarts {restarts}, recreated {recreated}, unwritten {unwritten}, swept {swept}, kept {kept}, overtaken {overtaken}"
    );
    eprintln!(
        "safe: {} seeds; {retired} tenures retired, {behind} seals behind, {late} late appends refused, {interrupted} takeovers interrupted, {restarts} restarts, {recreated} apps created again, {unwritten} unclean tenures that wrote nothing, {swept} sweeps dropped bytes, {kept} kept them, {overtaken} were overtaken",
        seeds()
    );
}

fn caught(mutation: Mutation, expected: &'static str) {
    let mut first = None;
    let mut count = 0;
    for seed in 0..seeds() {
        if simulate(seed, mutation).violation == Some(expected) {
            first.get_or_insert(seed);
            count += 1;
        }
    }
    assert!(count > 0, "{mutation:?} was never caught");
    eprintln!(
        "{mutation:?}: {count}/{} seeds caught, first seed {}: {expected}",
        seeds(),
        first.unwrap()
    );
}

/// A sealed tenure that holds nothing is still what tells a takeover its
/// listing is behind: retired while it is its actor's newest, a seal at a
/// stale head is answered "nothing above it".
#[test]
fn retiring_an_actors_newest_tenure_is_caught() {
    caught(
        Mutation::RetireNewest,
        "a restore behind acknowledged writes",
    );
}

/// A tenure that is over takes no append: one taken after its files went
/// would bring it back for good.
#[test]
fn an_append_to_a_tenure_that_is_over_is_caught() {
    caught(
        Mutation::AppendToPassed,
        "a tenure that is over stays on the store",
    );
}

/// An app created again starts its generations over: with its old tenures
/// left on the store, its first appends are below them and refused.
#[test]
fn keeping_the_tenures_of_an_app_created_again_is_caught() {
    caught(
        Mutation::ForgetKeeps,
        "an actor's newest tenure was refused an append",
    );
}

/// A sweep that drops a tenure's bytes without the bucket returning its
/// segment (an empty or unread history taken as covering it): the store's
/// landing mark is then past anything the bucket holds, and a takeover can
/// never seal the tail (it would wait for `accept-loss`, giving up writes
/// that were acknowledged).
#[test]
fn a_sweep_without_the_bucket_is_caught() {
    caught(
        Mutation::SweepWithoutBucket,
        "a takeover could not seal its tail",
    );
}

/// A sweep that drops everything held at the drop, not only up to the
/// segment the bucket returned: what an owner appended since goes, and a
/// takeover can never seal the tail.
#[test]
fn a_sweep_past_the_segment_judged_is_caught() {
    caught(Mutation::SweepAll, "a takeover could not seal its tail");
}
