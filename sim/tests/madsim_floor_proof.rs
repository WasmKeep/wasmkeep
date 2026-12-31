//! ADR 0035, section 3, simulation case 8: what proves a recorded floor.
//! Each seed builds an actor's true history (segments and snapshots over
//! several generations, a frozen head H stamped `set-at`, collection
//! below the newest snapshot now and then), plus stale branches a writer
//! that skipped the check could have left at or below the stamp (the
//! lagging-listing fork), and unrelated larger transaction ids there.
//! The listing then hides a seeded subset of keys (pages out of order or
//! late, the latest snapshot, links). The real planner
//! (`replication::plan_restore`) selects a chain, the real `prove` judges
//! it with the checksums a replay would find. Where the rule is right, that is
//! the server's own judgement (`tenure::judge`, `Judged::replayed`), and the
//! discovery below is the server's too (`tenure::Restores`).
//!
//! Also the interleaving of review M1: an upload that landed after H
//! froze and a snapshot at it hide H from the plan; the listing's links
//! from the base down to H prove it (`linked_back`), as the server does.
//!
//! And a holder that set H as a floor and went on (ADR 0046, W7), on half the
//! seeds: its snapshots let its own collections (the real `collectable`) delete
//! H, with no later generation to prove it (`collected_by_its_holder`). One of
//! 0.18.4 and before refused such an actor for good.
//!
//! Checked: `prove` says proven only if the selected chain is on the true
//! history and reaches H (exactly, with H's checksum, or through a true
//! descendant in a generation above the stamp); with nothing hidden it
//! always proves. Broken variants must be caught: comparing against the
//! head's generation instead of the stamp, and accepting a larger txid; and of the
//! last proof: not asking it, taking a snapshot of the stamp's generation at or
//! below H, one of a generation below the stamp, or one that is listed but not on
//! the chain. It rests on one line per generation: a second writer in the stamp's
//! must break it, and so must a generation given again to an actor created anew
//! after its removal, of whose first life a late upload was left.
//!
//! On some seeds the object at H is damaged: a chain that reads it is never
//! proven. A last proof that asked for less, any object of the stamp's generation
//! past H, must be caught where it is asked over that conflict, or before the
//! replay that finds it. As built it cannot be: a base past H leaves H off the
//! chain. That the segment at the base is listed changes no verdict here (a
//! snapshot of the stamp's holder past H is on the true history with or without
//! it); a unit test of `local_heads` holds it.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::convert::Infallible;

use wasmkeep_cluster::hold_cell::HoldHead;
use wasmkeep_cluster::lease::{Clock, Version};
use wasmkeep_cluster::local_heads::{
    Proof, Requirement, collected_by_its_holder, linked_back, prove,
};
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::recorded_head::{Completeness, Position};
use wasmkeep_cluster::replication::{
    Listing, Segment, SegmentId, collectable, plan_restore, segment_key, snapshot_key,
};
use wasmkeep_cluster::tenure::{self, Asked, NotRestored, RestoreFault, Restores};
use wasmkeep_sim::rng::Rng;

#[path = "support/restores.rs"]
mod restores;
use restores::{Names, held};

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

/// The checksum after an object: the true history's, or a branch's own.
fn sum(id: SegmentId, branch: u64) -> u64 {
    (id.generation << 32) ^ id.txid ^ (branch << 48)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Breaks {
    None,
    HeadGeneration,
    LargerTxid,
    /// The last proof is not asked, as up to 0.18.4.
    NotCollected,
    /// It takes a base of the stamp's generation wherever it is.
    AtOrBelow,
    /// It takes a base of any generation up to the stamp's.
    BelowStamp,
    /// It takes any listed snapshot, on the chain or not.
    OffChain,
    /// It takes any object of the stamp's generation past the floor, also when
    /// the chain is in conflict with it.
    OverConflict,
    /// The same, asked before the replay, which then checks no floor.
    BeforeReplay,
    /// The rule is right, and the stamp's generation has a second writer.
    SecondWriter,
    /// The rule is right, and the actor was removed and created again in
    /// generations that it had before.
    GenerationReused,
}

/// The last proof, or a broken one.
fn collected(breaks: Breaks, floor: &Requirement, base: SegmentId, listing: &Listing) -> bool {
    let Position::Known { txid, .. } = floor.head else {
        return false;
    };
    let shown = |id: SegmentId| listing.segments.iter().any(|s| s.id == id);
    match breaks {
        Breaks::NotCollected => false,
        Breaks::AtOrBelow => base.generation == floor.set_at && shown(base),
        Breaks::BelowStamp => base.generation <= floor.set_at && base.txid > txid && shown(base),
        Breaks::OffChain => listing
            .snapshots
            .iter()
            .any(|s| s.generation == floor.set_at && s.txid > txid),
        _ => collected_by_its_holder(Some(floor), base, listing),
    }
}

impl Breaks {
    /// The rule itself is right: the server's own code decides.
    fn as_the_server(self) -> bool {
        matches!(
            self,
            Self::None | Self::SecondWriter | Self::GenerationReused
        )
    }
}

/// What the server's restore makes of `listing` and of what it replays.
fn judged(
    floor: &Requirement,
    listing: &Listing,
    replayed: impl Fn(SegmentId) -> u64,
) -> Result<(), NotRestored<Infallible>> {
    let judged = tenure::judge(listing, Some(floor), Asked::default())?;
    if judged.floor.is_none()
        && let Some(base) = judged.plan.snapshot
    {
        let linked = linked_back(Some(floor), base, listing);
        let by = if linked { &LINKED } else { &COLLECTED };
        by.with(|n| n.set(n.get() + 1));
    }
    let ids = judged.chain.iter().map(|(id, _)| *id);
    judged.replayed(&ids.map(|id| (id, Some(replayed(id)))).collect())
}

/// A broken rule.
fn judge(breaks: Breaks, floor: &Requirement, chain: &[(SegmentId, Option<u64>)]) -> Proof {
    match breaks {
        Breaks::None
        | Breaks::NotCollected
        | Breaks::AtOrBelow
        | Breaks::BelowStamp
        | Breaks::OffChain
        | Breaks::OverConflict
        | Breaks::BeforeReplay
        | Breaks::SecondWriter
        | Breaks::GenerationReused => prove(Some(floor), chain),
        Breaks::HeadGeneration => {
            let Position::Known { generation, .. } = floor.head else {
                return Proof::Proven;
            };
            let moved = Requirement {
                set_at: generation,
                ..*floor
            };
            prove(Some(&moved), chain)
        }
        Breaks::LargerTxid => {
            let Position::Known { txid, .. } = floor.head else {
                return Proof::Proven;
            };
            if chain.iter().any(|(id, _)| id.txid >= txid) {
                Proof::Proven
            } else {
                prove(Some(floor), chain)
            }
        }
    }
}

struct World {
    /// Every key, and which branch it belongs to (0: the true history).
    keys: BTreeMap<String, u64>,
    /// The true history's objects by position.
    truth: BTreeMap<SegmentId, ()>,
    floor: Requirement,
    /// True objects above the stamp (descendants of H).
    above: Vec<SegmentId>,
    /// The object at H does not hold what was written.
    damaged: bool,
}

fn world(rng: &mut Rng, more: &mut Rng, breaks: Breaks) -> World {
    let second_writer = breaks == Breaks::SecondWriter;
    let reused = breaks == Breaks::GenerationReused;
    // The actor had an earlier life, of generation 1, then removed: the app's
    // generation floor makes this one begin above it.
    let again = reused || more.chance(25);
    let before = u64::from(again);
    let mut keys = BTreeMap::new();
    let mut truth = BTreeMap::new();
    let mut txid = 0u64;
    let mut parent_gen = 0u64;
    let gens = 2 + rng.below(4);
    let mut floor = None;
    let mut above = Vec::new();
    let h_hold = before + 1 + rng.below(gens);
    // Often the last holds up to H's wrote nothing: H is of an older generation
    // than its stamp.
    let wrote = if rng.chance(50) {
        before + 1 + rng.below(h_hold - before)
    } else {
        before + gens
    };
    for g in before + 1..=before + gens {
        // A hold that may write nothing (it froze its inherited head).
        let writes = if g == before + 1 {
            1 + rng.below(4)
        } else if g > wrote && g <= h_hold {
            0
        } else {
            rng.below(4)
        };
        for _ in 0..writes {
            txid += 1;
            let id = SegmentId {
                generation: g,
                txid,
            };
            keys.insert(
                segment_key(&Segment {
                    id,
                    parent_generation: parent_gen,
                }),
                0,
            );
            truth.insert(id, ());
            parent_gen = g;
            if rng.chance(15) {
                keys.insert(snapshot_key(id), 0);
            }
        }
        if g == h_hold {
            // H: this hold's last acknowledged position, stamped with a
            // later generation if the next holds wrote nothing yet.
            let head = truth.keys().next_back().copied().unwrap();
            floor = Some((head, g));
            // Or as acknowledged so far, by a holder that goes on, snapshots
            // and collects below its snapshot.
            if rng.chance(50) {
                for n in 0..1 + rng.below(4) {
                    txid += 1;
                    let id = SegmentId {
                        generation: g,
                        txid,
                    };
                    let segment = Segment {
                        id,
                        parent_generation: parent_gen,
                    };
                    keys.insert(segment_key(&segment), 0);
                    truth.insert(id, ());
                    parent_gen = g;
                    if n > 0 || rng.chance(50) {
                        keys.insert(snapshot_key(id), 0);
                        let listing = Listing::from_keys(keys.keys().map(String::as_str));
                        for gone in collectable(&listing, g, id) {
                            keys.remove(&gone);
                        }
                    }
                }
            }
        }
    }
    let (head, hold) = floor.unwrap();
    // The stamp: the hold that froze H, or a later one that inherited H
    // without writing (it re-froze it unchanged).
    let set_at = hold;
    // Review M1: an upload that landed after H froze (of the hold that wrote
    // H, at H + 1), and the next owner's snapshot there, written without a new
    // segment: the snapshot hides H from the plan.
    if truth.keys().next_back() == Some(&head) && rng.chance(35) {
        let late = SegmentId {
            generation: head.generation,
            txid: head.txid + 1,
        };
        keys.insert(
            segment_key(&Segment {
                id: late,
                parent_generation: head.generation,
            }),
            0,
        );
        keys.insert(snapshot_key(late), 0);
        truth.insert(late, ());
    }
    for id in truth.keys() {
        if id.generation > set_at {
            above.push(*id);
        }
    }
    // Stale branches below the stamp: forked from below H (a
    // writer that restored an older head), with larger txids too, and now and
    // then a snapshot. In the stamp's own generation only with a second writer
    // there: its holder verified H, or wrote it, and one generation writes one
    // line.
    for _ in 0..rng.below(3) {
        // Often between H's own generation and the stamp: the holds that
        // inherited H without writing, where only the stamp tells a
        // stale branch from a descendant.
        let g = if second_writer {
            set_at
        } else if set_at == before + 1 {
            break; // nothing below it
        } else if rng.chance(60) && set_at > head.generation {
            head.generation + rng.below(set_at - head.generation)
        } else {
            before + 1 + rng.below(set_at - before - 1)
        };
        let from = rng.below(head.txid);
        let mut pg = truth
            .keys()
            .find(|id| id.txid == from)
            .map_or(0, |id| id.generation);
        let len = 1 + rng.below(6);
        for t in from + 1..=from + len {
            let id = SegmentId {
                generation: g,
                txid: t,
            };
            if truth.contains_key(&id) {
                break;
            }
            keys.insert(
                segment_key(&Segment {
                    id,
                    parent_generation: pg,
                }),
                1,
            );
            if rng.chance(20) {
                keys.insert(snapshot_key(id), 1);
            }
            pg = g;
        }
    }
    // What landed late of the earlier life, once its keys were deleted: a
    // segment and the snapshot at it, past H by their transaction.
    let left = SegmentId {
        generation: if reused { set_at } else { 1 },
        txid: head.txid + 1 + more.below(8),
    };
    if again && !truth.contains_key(&left) {
        let segment = Segment {
            id: left,
            parent_generation: left.generation,
        };
        keys.insert(segment_key(&segment), 1);
        keys.insert(snapshot_key(left), 1);
    }
    World {
        damaged: more.chance(15),
        keys,
        truth,
        floor: Requirement {
            head: Position::Known {
                generation: head.generation,
                txid: head.txid,
                checksum: sum(head, 0),
            },
            set_at,
            completeness: Completeness::Complete,
            in_bucket: None,
        },
        above,
    }
}

/// One seed: `Some(why)` if the rule accepted a chain that does not
/// reach H, or refused a complete listing.
fn run(seed: u64, breaks: Breaks) -> Option<String> {
    let mut rng = Rng::new(seed ^ 0x0008);
    let w = world(&mut rng, &mut Rng::new(seed ^ 0x0054_0035), breaks);
    let Position::Known {
        generation: hg,
        txid: ht,
        ..
    } = w.floor.head
    else {
        unreachable!()
    };
    let h = SegmentId {
        generation: hg,
        txid: ht,
    };
    for hide in [false, true, true, true, true, true, true] {
        let listed: Vec<&String> = w.keys.keys().filter(|_| !hide || !rng.chance(30)).collect();
        let listing = Listing::from_keys(listed.iter().map(|k| k.as_str()));
        let Ok(plan) = plan_restore(&listing) else {
            continue; // a missing link: listed again, never activated
        };
        let ids: Vec<SegmentId> = plan.snapshot.into_iter().chain(plan.segments).collect();
        // A replay finds each object's own checksum.
        let branch_of =
            |id: &SegmentId| u64::from(!w.truth.contains_key(id) || (w.damaged && *id == h));
        let replayed: Vec<(SegmentId, Option<u64>)> = ids
            .iter()
            .map(|id| (*id, Some(sum(*id, branch_of(id)))))
            .collect();
        let on_truth = ids.iter().all(|id| w.truth.contains_key(id));
        // The true history is one chain: a true base past H descends from it.
        let base_past_h = plan
            .snapshot
            .is_some_and(|b| w.truth.contains_key(&b) && b.txid > h.txid);
        let conflict = w.damaged && ids.contains(&h);
        let reaches = on_truth
            && !conflict
            && (ids.contains(&h) || ids.iter().any(|id| w.above.contains(id)) || base_past_h);
        let of = |id| sum(id, branch_of(&id));
        let mut verdict = if breaks.as_the_server() {
            match judged(&w.floor, &listing, of) {
                Ok(()) => Proof::Proven,
                Err(NotRestored::Incomplete(_)) => Proof::Conflict,
                Err(_) => Proof::Missing,
            }
        } else {
            judge(breaks, &w.floor, &replayed)
        };
        if conflict && verdict == Proof::Conflict {
            CONFLICTS.with(|n| n.set(n.get() + 1));
        }
        let past = |id: &SegmentId| id.generation == w.floor.set_at && id.txid > h.txid;
        let asked = match breaks {
            Breaks::OverConflict => verdict == Proof::Conflict,
            Breaks::BeforeReplay => {
                let listed: Vec<_> = ids.iter().map(|id| (*id, None)).collect();
                prove(Some(&w.floor), &listed) == Proof::NeedsReplay
            }
            _ => false,
        };
        if asked && ids.iter().any(past) {
            verdict = Proof::Proven;
        }
        // The server's fallback, for a broken rule: the base links back to a
        // listed floor.
        if !breaks.as_the_server()
            && verdict == Proof::Missing
            && let Some(base) = plan.snapshot
            && (linked_back(Some(&w.floor), base, &listing)
                || collected(breaks, &w.floor, base, &listing))
        {
            verdict = Proof::Proven;
        }
        if verdict == Proof::Proven && !reaches {
            return Some(format!("proved {h:?} from {ids:?} (hidden: {hide})"));
        }
        let refuses = matches!(breaks, Breaks::None | Breaks::NotCollected);
        if !hide && refuses && verdict != Proof::Proven && on_truth && !conflict {
            // A complete listing whose chain is the true one always proves.
            return Some(format!("refused a complete listing {ids:?}"));
        }
    }
    None
}

thread_local! {
    /// Floors proven by the base linking back to them (review M1).
    static LINKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Floors proven by what their own holder left of them.
    static COLLECTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Chains refused for a damaged object at H.
    static CONFLICTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[test]
fn only_exact_ancestry_or_a_later_generation_proves_the_floor() {
    LINKED.with(|n| n.set(0));
    for seed in 0..seeds() {
        if let Some(why) = run(seed, Breaks::None) {
            panic!("seed {seed}: {why}");
        }
    }
    let linked = LINKED.with(std::cell::Cell::get);
    eprintln!(
        "{} seeds: {linked} floors proven through the listing below the base",
        seeds()
    );
    assert!(linked >= (seeds() / 20).max(1), "linked {linked}");
    let collected = COLLECTED.with(std::cell::Cell::get);
    eprintln!("{collected} through the snapshot their holder left");
    assert!(collected >= (seeds() / 20).max(1), "collected {collected}");
    let conflicts = CONFLICTS.with(std::cell::Cell::get);
    eprintln!("{conflicts} chains refused at a damaged head");
    assert!(conflicts >= (seeds() / 40).max(1), "conflicts {conflicts}");
}

#[test]
fn broken_floor_rules_are_caught() {
    // The stale branch must be the selected chain: a narrow event, over at
    // least 2,000 seeds (pure computation).
    let seeds = seeds().max(2_000);
    let floor = seeds / 400;
    for breaks in [
        Breaks::HeadGeneration,
        Breaks::LargerTxid,
        Breaks::NotCollected,
        Breaks::AtOrBelow,
        Breaks::BelowStamp,
        Breaks::OffChain,
        Breaks::OverConflict,
        Breaks::BeforeReplay,
        Breaks::SecondWriter,
        Breaks::GenerationReused,
    ] {
        let caught = (0..seeds).filter(|&s| run(s, breaks).is_some()).count() as u64;
        eprintln!("{breaks:?}: caught on {caught} of {seeds} seeds");
        assert!(
            caught >= floor,
            "{breaks:?}: caught on {caught}, want {floor}"
        );
    }
}

// Cases 1, 9 and 19. The discovery is the server's; its cooldown is a model of
// cluster/lease_hold.rs. In particular it DOES NOT invent an outer timeout:
// a stream with pages below the idle limit can exceed 15 s (as-built (c)).

#[derive(Debug, PartialEq, Eq)]
enum DiscoveryResult {
    Active,
    Visibility,
    Broken,
    Cancelled,
}

#[derive(Clone, Copy)]
struct SimClock;

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        1_000_000
    }

    fn steady_ms(&self) -> u64 {
        1_000_000
    }
}

async fn discover(
    seed: u64,
    visible_at: u64,
    page_ms: u64,
    cancel_at: Option<u64>,
    fault: RestoreFault,
) -> (DiscoveryResult, usize, u64) {
    use madsim::time::{Instant, sleep, timeout};
    use std::time::Duration;
    let start = Instant::now();
    let elapsed = || u64::try_from(start.elapsed().as_millis()).unwrap();
    let h = SegmentId {
        generation: 3,
        txid: 20,
    };
    let floor = Requirement {
        head: Position::Known {
            generation: 3,
            txid: 20,
            checksum: sum(h, 0),
        },
        set_at: 4,
        completeness: Completeness::Complete,
        in_bucket: None,
    };
    let hold = Hold {
        key: "owners/t/c/a".into(),
        generation: 5,
        version: Version(String::new()),
        previous: None,
        died_at_ms: None,
        head: HoldHead {
            recorded: true,
            inherited: Some(floor),
            ..HoldHead::default()
        },
    };
    let view = held(hold, SimClock);
    let mut on = Names {
        lists: async || {
            // Two streamed pages, each within the 5 s idle rule.
            for _ in 0..2 {
                sleep(Duration::from_millis(page_ms)).await;
            }
            if elapsed() >= visible_at {
                vec![snapshot_key(h)]
            } else if seed.is_multiple_of(2) {
                Vec::new() // apparently empty, including snapshots
            } else {
                vec![snapshot_key(SegmentId {
                    generation: 3,
                    txid: 19,
                })]
            }
        },
        sum: |id| sum(id, 0),
        rng: Rng::new(seed),
        listings: 0,
        gate: None,
    };
    let result = {
        let restores = Restores::of(&view).with_fault(fault);
        let bound = Duration::from_millis(cancel_at.unwrap_or(1_000_000));
        match timeout(bound, restores.restore(&mut on)).await {
            Ok(Ok(_)) => DiscoveryResult::Active,
            Ok(Err(NotRestored::NotVisible(_))) => DiscoveryResult::Visibility,
            Ok(Err(why)) => {
                assert!(matches!(why, NotRestored::Incomplete(_)), "{why:?}");
                DiscoveryResult::Broken
            }
            Err(_) => DiscoveryResult::Cancelled,
        }
    };
    let knows = view.acknowledged_head().is_some();
    assert_eq!(knows, result == DiscoveryResult::Active, "{result:?}");
    (result, on.listings, elapsed())
}

#[test]
fn delayed_handover_discovery_and_broken_variants() {
    for seed in 0..seeds() {
        madsim::runtime::Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            // Each release site has the same frozen bucket requirement.
            for site in ["move", "hibernate", "drain", "stop"] {
                let (result, attempts, ms) =
                    discover(seed, 5000, 1, None, RestoreFault::None).await;
                assert_eq!(result, DiscoveryResult::Active, "{site} seed {seed}");
                assert!((2..=10).contains(&attempts) && (5000..15000).contains(&ms));
                let (result, attempts, _) =
                    discover(seed, u64::MAX, 1, None, RestoreFault::None).await;
                assert_eq!(result, DiscoveryResult::Visibility, "{site}");
                assert_eq!(attempts, 10, "all nine delays exercised");
            }
            assert_eq!(
                discover(seed, 5000, 1, None, RestoreFault::SkipsFloor)
                    .await
                    .0,
                DiscoveryResult::Active,
                "mutant activates before H is visible"
            );
            let slow = discover(seed, u64::MAX, 4000, None, RestoreFault::None).await;
            assert_eq!(slow.0, DiscoveryResult::Visibility);
            assert_eq!(slow.1, 2);
            assert!(
                slow.2 > 15000,
                "documented stream deadline deviation exercised"
            );
            let broken = discover(seed, u64::MAX, 4000, None, RestoreFault::BudgetAnew).await;
            assert_eq!(
                broken.1, 10,
                "resetting retry budget is caught by the two-attempt oracle"
            );
            assert!(broken.2 > slow.2);
            assert_eq!(
                discover(seed, u64::MAX, 1, None, RestoreFault::NotVisibleIsDamage)
                    .await
                    .0,
                DiscoveryResult::Broken,
                "mutant misclassifies visibility refusal"
            );
            for cancellation in [1, 150, 700, 3000] {
                assert_eq!(
                    discover(seed, u64::MAX, 1, Some(cancellation), RestoreFault::None)
                        .await
                        .0,
                    DiscoveryResult::Cancelled
                );
            }
        });
    }
}

// Case 19: admission state belongs to the node, surviving actor eviction.
// Coalesced contenders never acquire, list or refresh the idle origin.
fn refusal_storm(seed: u64, reset_cooldown: bool, refresh_idle: bool) -> (u64, u64, bool) {
    let mut rng = Rng::new(seed);
    let mut until = 0;
    let mut cycles = 0;
    let mut idle = 17;
    let mut active = false;
    let steps = [1000, 2000, 4000, 8000, 16000, 30000];
    // 5 ingress routes at every tick; eviction between ticks deliberately
    // retains these node-owned fields. Floor becomes visible after 90 s.
    for now in (0..180_000).step_by(50) {
        for _route in ["request", "alarm", "move", "delete", "expiry"] {
            if active {
                break;
            }
            if reset_cooldown {
                until = now;
            }
            if now < until {
                continue;
            }
            if now >= 90_000 {
                active = true;
                break;
            }
            let delay = steps[usize::try_from(cycles).unwrap().min(5)];
            cycles += 1; // one acquisition, <= 10 listings, one resolver entry
            if refresh_idle {
                idle = now;
            }
            until = now + delay + rng.below(delay / 5 + 1);
        }
    }
    (cycles, idle, active)
}

#[test]
fn eviction_and_all_ingress_routes_share_refusal_cooldown() {
    for seed in 0..seeds() {
        let (cycles, idle, active) = refusal_storm(seed, false, false);
        assert!((6..=8).contains(&cycles), "seed {seed}: {cycles} cycles");
        assert_eq!(idle, 17);
        assert!(
            active,
            "reveal must restore progress, including eligible expiry"
        );
        assert!(
            refusal_storm(seed, true, false).0 > 8,
            "cooldown-reset mutant escaped"
        );
        assert_ne!(
            refusal_storm(seed, false, true).1,
            17,
            "idle-refresh mutant escaped"
        );
    }
}

// Case 9, cancellation at blocking boundaries, runs on the server's own
// restore instead (`a_cancelled_restore_gives_back_its_places_and_its_reads_stop`
// in the server's replica tests): this crate cannot reach that code, and a
// model task aborted here would check the runtime, not discovery.

// ADR 0042, Tests, "Other sims": after an idle pass, an acquirer proves
// the recorded head at its exact position. Each seed writes an actor's
// history over several generations (periodic snapshots now and then),
// the last writer's hold acknowledging its head H through the real hold
// cell (`hold_cell::verify`, `acknowledge`, `end`) and releasing with
// what it froze (`Requirement::frozen`, `Requirement::stored`, encoded
// and decoded as a version 2 record, as `Owners::release_written` writes
// it). An idle snapshot is taken at H (or, on some seeds, none: the
// threshold was not met, and the pass compacts from a periodic snapshot
// of H's generation below H, with segments after it). The pass acquires
// the released record (one generation up), inherits its requirement
// (`combine` of its node's local evidence and the record), lists, applies
// `idle_collectable` with the released generation, deletes, and releases
// unverified: it freezes what it inherited. On some seeds the pass stops
// early, as the server's at its deadline, and is continued: up to three
// more passes, each acquiring the record the previous one released (one
// generation up again), inheriting from it, and deleting for the
// writer's generation, the last one finishing. Sometimes a late segment
// of an earlier generation lands after the passes (a slow upload of an
// older owner, ADR 0012's reason for keeping the segment at P).
//
// An acquirer on another node then reads the last pass's record
// (`Requirement::of_record`), lists, plans with the real planner and
// judges with the real `prove`. Checked: the record still requires H,
// complete, stamped by H's writer; the plan's head is H; and the proof is
// the exact one (H on the chain with H's checksum), never "a generation
// above the stamp" nor `linked_back`. Mutations, each caught on some
// seed: the pass also deletes the segment at P, or `S`, or a segment
// between `S` and H; the idle snapshot holds another position's
// database; the pass's release drops what it inherited.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PassBreak {
    None,
    DropSegmentAtP,
    DropSnapshot,
    DropBetween,
    StaleSnapshot,
    ForgetInherited,
}

/// One seed: `Err(why)` if the acquirer did not prove H exactly; `Ok` with
/// whether the passes deleted anything, whether `S` was below H, and how
/// many passes ran.
fn proof_after_a_pass(seed: u64, breaks: PassBreak) -> Result<(bool, bool, u64), String> {
    use std::sync::Mutex;
    use wasmkeep_cluster::hold_cell::{self, HoldHead};
    use wasmkeep_cluster::lease::Version;
    use wasmkeep_cluster::local_heads::combine;
    use wasmkeep_cluster::node_lease::{Hold, OwnerRecord};
    use wasmkeep_cluster::replication::idle_collectable;
    let mut rng = Rng::new(seed ^ 0x0042_0035);
    // The history: (key, checksum after it); snapshots hold the database
    // at their position.
    let mut keys: BTreeMap<String, u64> = BTreeMap::new();
    let mut txid = 0u64;
    let mut parent = 0u64;
    let gens = 1 + rng.below(4);
    let mut since_snapshot = 0;
    for g in 1..=gens {
        let writes = 1 + rng.below(9);
        for _ in 0..writes {
            txid += 1;
            let id = SegmentId {
                generation: g,
                txid,
            };
            keys.insert(
                segment_key(&Segment {
                    id,
                    parent_generation: parent,
                }),
                sum(id, 0),
            );
            parent = g;
            since_snapshot += 1;
            if since_snapshot == 5 || rng.chance(10) {
                keys.insert(snapshot_key(id), sum(id, 0));
                since_snapshot = 0;
            }
        }
    }
    let head = SegmentId {
        generation: gens,
        txid,
    };
    let at = |id: SegmentId| Position::Known {
        generation: id.generation,
        txid: id.txid,
        checksum: sum(id, 0),
    };
    // The writer's hold: verified at its restore, its last upload
    // acknowledged, then ended and released (version 2).
    let cell = Mutex::new(Some(Hold {
        key: "owners/t/c/a".into(),
        generation: gens,
        version: Version("v1".into()),
        previous: None,
        died_at_ms: None,
        head: HoldHead {
            recorded: true,
            ..HoldHead::default()
        },
    }));
    hold_cell::verify(&cell, || true, Position::Empty).unwrap();
    hold_cell::acknowledge(&cell, || true, Some(at(head))).unwrap();
    let writer = hold_cell::end(&cell).unwrap();
    let writer_floor = Requirement::frozen(&writer).unwrap();
    let released = OwnerRecord {
        holder: None,
        generation: gens,
        recorded: Some(Requirement::stored(Some(writer_floor), false, None)),
    };
    let released = OwnerRecord::decode(&released.encode()).expect("a valid record");
    // The idle snapshot at H, unless the threshold was not met (one seed
    // in three) or one is there already.
    let below = rng.chance(33)
        && keys.keys().any(|k| {
            Listing::from_keys([k.as_str()])
                .snapshots
                .first()
                .is_some_and(|s| s.generation == gens && s.txid < head.txid)
        });
    if !below {
        let body = if breaks == PassBreak::StaleSnapshot {
            sum(
                SegmentId {
                    generation: gens,
                    txid: head.txid - 1,
                },
                0,
            )
        } else {
            sum(head, 0)
        };
        keys.insert(snapshot_key(head), body);
    }
    // The passes: one, or on some seeds a chain stopped early and
    // continued (drawn apart from `rng`, so the seeds keep their
    // histories).
    let mut chain_rng = Rng::new(seed ^ 0x0042_c0de);
    let passes = if chain_rng.chance(50) {
        2 + chain_rng.below(3)
    } else {
        1
    };
    let (mut record, mut local) = (released.clone(), Some((writer_floor, gens)));
    let (mut deleted, mut chosen, mut ran) = (false, None, 0);
    for n in 1..=passes {
        // One generation up, unchanged record, its requirement inherited
        // from its node's local evidence (the previous hold's frozen head)
        // and the record.
        let inherited = combine(
            local,
            Requirement::of_record(&record).map(|r| (r, record.generation)),
        );
        let pass = Hold {
            key: "owners/t/c/a".into(),
            generation: record.generation + 1,
            version: Version(format!("v{}", n + 1)),
            previous: None,
            died_at_ms: None,
            head: HoldHead {
                inherited,
                recorded: true,
                ..HoldHead::default()
            },
        };
        // For the writer's generation, whichever pass of the chain.
        let listing = Listing::from_keys(keys.keys().map(String::as_str));
        let Some((s, mut gone)) = idle_collectable(&listing, gens) else {
            if n == 1 {
                return Err("no snapshot of the writer's generation".into());
            }
            // A continuation finding nothing (a mutation deleted `S`)
            // releases nothing new, as the server's `nothing`: the
            // acquirer judges what is left.
            break;
        };
        if chosen.is_some_and(|c| c != s) {
            return Err(format!("pass {n} chose {s:?}, not {chosen:?}"));
        }
        chosen = Some(s);
        let boundary = |id: SegmentId| {
            listing
                .segments
                .iter()
                .find(|seg| seg.id == id)
                .map(segment_key)
        };
        // A mutation in the last pass: a continuation, on a chain.
        if n == passes {
            match breaks {
                PassBreak::DropSegmentAtP => gone.extend(boundary(s)),
                PassBreak::DropSnapshot => gone.push(snapshot_key(s)),
                PassBreak::DropBetween if s.txid < head.txid => {
                    gone.extend(boundary(SegmentId {
                        generation: gens,
                        txid: s.txid + 1,
                    }));
                }
                _ => {}
            }
        }
        // Stopped early but for the last: half, from the end (where a
        // mutation's extra key is).
        let take = if n < passes {
            gone.len().div_ceil(2)
        } else {
            gone.len()
        };
        for key in gone.iter().rev().take(take) {
            deleted = true;
            keys.remove(key);
        }
        // Released unverified: it freezes what it inherited.
        let frozen = if breaks == PassBreak::ForgetInherited {
            None
        } else {
            Requirement::frozen(&pass)
        };
        let after = OwnerRecord {
            holder: None,
            generation: pass.generation,
            recorded: Some(Requirement::stored(frozen, false, None)),
        };
        record = OwnerRecord::decode(&after.encode()).expect("a valid record");
        local = frozen.map(|f| (f, pass.generation));
        ran += 1;
    }
    let s = chosen.expect("one pass ran");
    let after = record;
    if after.generation != gens + ran {
        return Err(format!("the last pass's record at {}", after.generation));
    }
    // A late segment of an earlier generation, landing after the pass.
    if gens > 1 && rng.chance(40) {
        let late = SegmentId {
            generation: gens - 1,
            txid: head.txid + 1,
        };
        keys.insert(
            segment_key(&Segment {
                id: late,
                parent_generation: gens - 1,
            }),
            sum(late, 1),
        );
    }
    // The acquirer: the record's requirement, the plan, the proof.
    let floor = Requirement::of_record(&after).ok_or("the pass's record lost the head")?;
    if floor.head != at(head)
        || floor.set_at != gens
        || floor.completeness != Completeness::Complete
    {
        return Err(format!("the pass's record requires {floor:?}"));
    }
    let listing = Listing::from_keys(keys.keys().map(String::as_str));
    let plan = plan_restore(&listing).map_err(|e| format!("plan: {e:?}"))?;
    if plan.head() != head {
        return Err(format!("planned {:?}, not {head:?}", plan.head()));
    }
    let chain: Vec<(SegmentId, Option<u64>)> = plan
        .snapshot
        .map(|s| (s, keys[&snapshot_key(s)]))
        .into_iter()
        .chain(plan.segments.iter().map(|id| {
            let key = listing
                .segments
                .iter()
                .find(|seg| seg.id == *id)
                .map(segment_key)
                .unwrap();
            (*id, keys[&key])
        }))
        .map(|(id, sum)| (id, Some(sum)))
        .collect();
    let verdict = prove(Some(&floor), &chain);
    if verdict != Proof::Proven {
        return Err(format!("proof {verdict:?} over {chain:?}"));
    }
    // And by the exact branch: nothing above the stamp to prove it
    // otherwise, H on the chain with its checksum.
    if chain.iter().any(|(id, _)| id.generation > floor.set_at) {
        return Err("a generation above the stamp".into());
    }
    if !chain.contains(&(head, Some(sum(head, 0)))) {
        return Err(format!("H not on the chain with its checksum: {chain:?}"));
    }
    Ok((deleted, s.txid < head.txid, ran))
}

#[test]
fn after_an_idle_pass_an_acquirer_proves_the_recorded_head_exactly() {
    let (mut deleted, mut below, mut chains) = (0, 0, 0);
    for seed in 0..seeds() {
        let (d, b, passes) = proof_after_a_pass(seed, PassBreak::None)
            .unwrap_or_else(|why| panic!("seed {seed}: {why}"));
        deleted += u64::from(d);
        below += u64::from(b);
        chains += u64::from(passes > 1 && d);
    }
    eprintln!(
        "{} seeds: an exact proof after every pass; {deleted} passes deleted, {below} from a \
         snapshot below the head, {chains} over a chain of 2 to 4 passes",
        seeds()
    );
    assert!(
        deleted >= seeds() / 2 && below >= seeds() / 10 && chains >= seeds() / 4,
        "deleted {deleted}, below {below}, chains {chains}"
    );
}

#[test]
fn a_broken_idle_pass_fails_the_recorded_head_proof() {
    for breaks in [
        PassBreak::DropSegmentAtP,
        PassBreak::DropSnapshot,
        PassBreak::DropBetween,
        PassBreak::StaleSnapshot,
        PassBreak::ForgetInherited,
    ] {
        let mut first = None;
        let mut caught = 0;
        for seed in 0..seeds() {
            if let Err(why) = proof_after_a_pass(seed, breaks) {
                first.get_or_insert((seed, why));
                caught += 1;
            }
        }
        eprintln!(
            "{breaks:?}: caught on {caught} of {} seeds, first {first:?}",
            seeds()
        );
        assert!(caught > 0, "{breaks:?} not caught");
    }
}
