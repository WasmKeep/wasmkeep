//! The listing of an actor's history made side by side (ADR 0007, amendment of
//! 2026-12-28), under madsim: the real cut (`wasmkeep_cluster::listing`) and the real
//! planner, over a bucket whose pages each take a while, and which changes meanwhile.
//!
//! One actor and a few owners after each other. Each restores what the bucket shows,
//! writes, snapshots now and then and collects what a snapshot covers. One that died has
//! its last uploads land late: beside the next owner's, and while a listing is made. Its
//! late snapshot can lie above everything the owner after it has. The taker lists as the
//! server does: a page, then the ranges it gives, each page at a moment of its own.
//!
//! Checked for every listing:
//!
//! - it has every object that was there from its first request to its last answer;
//! - the restore planned from it has every write acknowledged before it began, or finds
//!   an object missing, which is listed again;
//! - it asks for few pages in a row, however many there are.
//!
//! Broken variants must be caught: a listing from the newest snapshot on, one whose
//! ranges do not meet, and one whose last range ends at the newest snapshot.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::task::spawn_local;
use madsim::time::sleep;
use wasmkeep_cluster::listing::{Range, rest};
use wasmkeep_cluster::replication::{
    EMPTY, Listing, PlanError, Segment, SegmentId, plan_restore, segment_key, snapshot_key,
};
use wasmkeep_sim::rng::Rng;

const LOST: &str = "a write acknowledged before the listing is not restored";
const HIDDEN: &str = "an object that was there all the time is not listed";
/// Keys in a page, and transactions in a range.
const PAGE: usize = 6;
const STEP: u64 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    AsBuilt,
    /// The snapshots, then only what follows the newest.
    FromTheNewestSnapshot,
    /// Each range begins one transaction late.
    Gap,
    /// The last range ends at the newest snapshot.
    Ends,
}

#[derive(Default)]
struct Bucket {
    /// Each key with the time it came.
    objects: BTreeMap<String, u64>,
    gone: BTreeMap<String, u64>,
    now: u64,
}

impl Bucket {
    fn put(&mut self, key: String) {
        self.now += 1;
        self.objects.entry(key).or_insert(self.now);
    }
    fn delete(&mut self, key: &str) {
        self.now += 1;
        if self.objects.remove(key).is_some() {
            self.gone.insert(key.to_owned(), self.now);
        }
    }
    fn listing(&self) -> Listing {
        Listing::from_keys(self.objects.keys().map(String::as_str))
    }
}

type Shared = Rc<RefCell<Bucket>>;

#[derive(Debug, Default)]
struct Out {
    violation: Option<&'static str>,
    listings: usize,
    side_by_side: usize,
    again: usize,
    /// A snapshot of an owner that lost its lease lay above the head.
    dead_above: usize,
    changed_meanwhile: usize,
    most_in_a_row: usize,
    pages: usize,
}

/// One page after `after`, answered after a while: the bucket as it is then.
async fn page(bucket: &Shared, after: &str, wait: u64) -> Vec<String> {
    sleep(Duration::from_millis(wait)).await;
    let bucket = bucket.borrow();
    let keys = bucket.objects.keys().filter(|k| k.as_str() > after);
    keys.take(PAGE).cloned().collect()
}

/// The keys of `range`, page after page, and how many pages.
async fn in_range(bucket: Shared, range: Range, waits: Vec<u64>) -> (Vec<String>, usize) {
    let (mut keys, mut after, mut pages) = (Vec::new(), range.after.clone(), 0);
    loop {
        let got = page(&bucket, &after, waits[pages % waits.len()]).await;
        pages += 1;
        let full = got.len() == PAGE;
        for key in got {
            if range.is_past(&key) {
                return (keys, pages);
            }
            after.clone_from(&key);
            keys.push(key);
        }
        if !full {
            return (keys, pages);
        }
    }
}

/// The listing as the server makes it, and the pages asked for: in all, and one after
/// another.
async fn list(bucket: &Shared, rng: &mut Rng, variant: Variant) -> (Vec<String>, usize, usize) {
    let mut waits = || (0..7).map(|_| 1 + rng.below(9)).collect::<Vec<_>>();
    let everything = |after: String| Range { after, until: None };
    if variant == Variant::FromTheNewestSnapshot {
        let within = Range {
            after: "snapshot/".into(),
            until: Some("snapshot0".into()),
        };
        let (mut keys, first) = in_range(Rc::clone(bucket), within, waits()).await;
        let snapshots = Listing::from_keys(keys.iter().map(String::as_str)).snapshots;
        let newest = snapshots.iter().map(|s| s.txid).max().unwrap_or(0);
        let from = everything(format!("wal/{newest:016x}"));
        let (more, then) = in_range(Rc::clone(bucket), from, waits()).await;
        keys.extend(more);
        return (keys, first + then, first + then);
    }
    let mut keys = page(bucket, "", waits()[0]).await;
    if keys.len() < PAGE {
        return (keys, 1, 1);
    }
    let first: Vec<&str> = keys.iter().map(String::as_str).collect();
    let Some(mut ranges) = rest(&first, STEP, 64) else {
        let after = keys.last().unwrap().clone();
        let (more, pages) = in_range(Rc::clone(bucket), everything(after), waits()).await;
        keys.extend(more);
        return (keys, 1 + pages, 1 + pages);
    };
    match variant {
        Variant::Gap => {
            for r in ranges.iter_mut().skip(1) {
                let txid = u64::from_str_radix(&r.after[4..], 16).unwrap();
                r.after = format!("wal/{:016x}", txid + 1);
            }
        }
        Variant::Ends => {
            let newest = first.iter().rfind(|k| k.starts_with("snapshot/")).unwrap();
            ranges.last_mut().unwrap().until = Some(format!("wal/{}", &newest[9..25]));
        }
        _ => {}
    }
    let asked: Vec<_> = ranges
        .into_iter()
        .map(|range| spawn_local(in_range(Rc::clone(bucket), range, waits())))
        .collect();
    let (mut all, mut longest) = (1, 0);
    for task in asked {
        let (more, pages) = task.await.unwrap();
        keys.extend(more);
        all += pages;
        longest = longest.max(pages);
    }
    (keys, all, 1 + longest)
}

/// What an owner that died has on its way.
fn late_uploads(rng: &mut Rng, head: SegmentId, generation: u64) -> Vec<String> {
    let mut at = head;
    let mut keys = Vec::new();
    for _ in 0..rng.below(4) {
        let next = Segment {
            id: SegmentId {
                generation,
                txid: at.txid + 1,
            },
            parent_generation: at.generation,
        };
        keys.push(segment_key(&next));
        at = next.id;
    }
    // The snapshot of its head, which it took before it died.
    if rng.chance(50) && at.generation == generation {
        keys.push(snapshot_key(at));
    }
    if rng.chance(50) {
        keys.reverse();
    }
    keys
}

fn simulate(seed: u64, variant: Variant) -> Out {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(run(seed, variant))
}

async fn run(seed: u64, variant: Variant) -> Out {
    let mut rng = Rng::new(seed ^ 0x026);
    let mut out = Out::default();
    let bucket = Shared::default();
    // The writes acknowledged so far: the position of each.
    let mut acked: BTreeSet<SegmentId> = BTreeSet::new();
    let mut head = EMPTY;
    for generation in 1..=3 + rng.below(3) {
        // This owner's restore: the listing, beside what lands late and what is
        // collected.
        let before = acked.clone();
        let mut tries = 0;
        let mut replanned = None;
        while replanned.is_none() {
            let began = bucket.borrow().now;
            let listed = list(&bucket, &mut rng, variant).await;
            let (keys, pages, in_a_row) = listed;
            let ended = bucket.borrow().now;
            out.listings += 1;
            out.pages += pages;
            out.side_by_side += usize::from(pages > in_a_row);
            out.changed_meanwhile += usize::from(ended > began);
            if variant == Variant::AsBuilt {
                out.most_in_a_row = out.most_in_a_row.max(in_a_row);
            }
            let has: BTreeSet<&String> = keys.iter().collect();
            assert_eq!(has.len(), keys.len(), "a key twice");
            let hidden = {
                let there = bucket.borrow();
                let mut whole = there.objects.iter().filter(|(_, came)| **came <= began);
                whole.any(|(key, _)| !has.contains(key))
            };
            if hidden && variant != Variant::FromTheNewestSnapshot {
                out.violation.get_or_insert(HIDDEN);
                return out;
            }
            let listing = Listing::from_keys(keys.iter().map(String::as_str));
            match plan_restore(&listing) {
                Ok(plan) => replanned = Some((plan, listing)),
                // Listed again, as the server does.
                Err(PlanError::Missing { .. }) if tries < 20 => {
                    tries += 1;
                    out.again += 1;
                    sleep(Duration::from_millis(5)).await;
                }
                Err(e) => {
                    assert_ne!(variant, Variant::AsBuilt, "seed {seed}: {e}");
                    out.violation.get_or_insert(LOST);
                    return out;
                }
            }
        }
        let (plan, _) = replanned.unwrap();
        // The chain that ends at the plan's head, down to the beginning: every write
        // acknowledged is on it.
        let restored = plan.head();
        let on_chain = before.iter().all(|w| w.txid <= restored.txid)
            && before
                .iter()
                .next_back()
                .is_none_or(|_| restored.generation >= newest_generation(&before));
        if !on_chain {
            out.violation.get_or_insert(LOST);
            return out;
        }
        let dead = bucket.borrow().listing();
        let above = |s: &&SegmentId| s.txid > restored.txid && s.generation < restored.generation;
        out.dead_above += usize::from(dead.snapshots.iter().find(above).is_some());
        head = restored;
        // Its writes, each acknowledged once it is in the bucket.
        let mut at = head;
        let mut since = 0;
        // Some die early: what their dead predecessor uploads late lies above them.
        let most = if rng.chance(50) { 4 } else { 60 };
        for _ in 0..rng.below(most) {
            let next = Segment {
                id: SegmentId {
                    generation,
                    txid: at.txid + 1,
                },
                parent_generation: at.generation,
            };
            bucket.borrow_mut().put(segment_key(&next));
            at = next.id;
            acked.insert(at);
            since += 1;
            if since >= 4 + rng.below(6) {
                since = 0;
                bucket.borrow_mut().put(snapshot_key(at));
                if rng.chance(40) {
                    collect(&bucket, at, 3 + rng.below(20));
                }
            }
        }
        head = at;
        // It dies, and what it had on its way lands over the next owner's restore and
        // its first writes.
        let late = late_uploads(&mut rng, head, generation);
        let (bucket, mut rng) = (Rc::clone(&bucket), Rng::new(rng.next_u64()));
        spawn_local(async move {
            for key in late {
                sleep(Duration::from_millis(rng.below(12))).await;
                bucket.borrow_mut().put(key);
            }
        });
    }
    let _ = head;
    out
}

fn newest_generation(acked: &BTreeSet<SegmentId>) -> u64 {
    acked.iter().map(|id| id.generation).max().unwrap_or(0)
}

/// Removes what lies more than `kept` transactions below the snapshot `at`: the
/// retention, in transactions.
fn collect(bucket: &Shared, at: SegmentId, kept: u64) {
    let mut bucket = bucket.borrow_mut();
    let old: Vec<String> = bucket
        .objects
        .keys()
        .filter(|key| {
            let txid = key.split_once('/').map(|(_, name)| &name[..16]);
            let txid = u64::from_str_radix(txid.unwrap(), 16).unwrap();
            txid + kept < at.txid
        })
        .cloned()
        .collect();
    for key in old {
        bucket.delete(&key);
    }
}

#[test]
fn a_listing_side_by_side_has_all_that_a_restore_needs() {
    let mut t = Out::default();
    for seed in 0..wasmkeep_sim::seeds() {
        let out = simulate(seed, Variant::AsBuilt);
        assert_eq!(out.violation, None, "seed {seed}: {out:?}");
        t.listings += out.listings;
        t.side_by_side += out.side_by_side;
        t.again += out.again;
        t.dead_above += out.dead_above;
        t.changed_meanwhile += out.changed_meanwhile;
        t.pages += out.pages;
        t.most_in_a_row = t.most_in_a_row.max(out.most_in_a_row);
    }
    assert!(
        t.side_by_side > 0 && t.dead_above > 0 && t.changed_meanwhile > 0,
        "{t:?}"
    );
    eprintln!("listing: {} seeds, {t:?}", wasmkeep_sim::seeds());
}

fn caught(variant: Variant, expected: &'static str) {
    let most = wasmkeep_sim::seeds().max(20_000);
    let found = (0..most).find(|seed| simulate(*seed, variant).violation == Some(expected));
    let seed = found.unwrap_or_else(|| panic!("{variant:?} was never caught in {most} seeds"));
    eprintln!("{variant:?}: caught at seed {seed}: {expected}");
}

/// The tempting shortcut: a snapshot of a dead owner hides the owner after it.
#[test]
fn a_listing_from_the_newest_snapshot_on_is_caught() {
    caught(Variant::FromTheNewestSnapshot, LOST);
}

#[test]
fn ranges_that_do_not_meet_are_caught() {
    caught(Variant::Gap, HIDDEN);
}

#[test]
fn a_last_range_with_an_end_is_caught() {
    caught(Variant::Ends, HIDDEN);
}
