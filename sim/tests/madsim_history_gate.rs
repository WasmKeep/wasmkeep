//! ADR 0068, section 6, under madsim: the gate as each node knows it, while an upgrade is
//! finalized. A node reads the gate at its own time and goes by that answer for ten seconds,
//! so at one moment one node knows it as open and another as shut, and a "shut" can be
//! behind what is so.
//!
//! One actor, three nodes, and the order of the ADR's first fault. Two holds from before the
//! gate opened die with an upload under way, the second built without the first. The first
//! upload lands. The gate opens. The fourth hold restores what landed, and tells it. The
//! second upload lands: it is of a later hold than the first, so a restore by the listing
//! alone takes it. The fifth hold is on any of the three nodes, at any time.
//!
//! The restore is the server's (`wasmkeep_cluster::tenure::Restores`), with what it leaves
//! out, what it proves and whether the hold must anchor. What is written here: the record
//! that the fourth hold leaves, by the two rules of ADR 0068 that write a stamp (an anchor,
//! and the release of a hold that verified its head).
//!
//! Checked: what a hold told by the record is what the next hold opens with. A node that
//! went by a "shut" from before the gate opened told as the released server does, and
//! promises no more than that one; its record cannot be of an open gate, so it asks nobody.
//!
//! A node that uses such a "shut" for a record that may be of an open gate must be caught.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::rc::Rc;
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::sleep;
use wasmkeep_cluster::hold_cell::HoldHead;
use wasmkeep_cluster::lease::{Clock, Version};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::recorded_head::{Completeness, Position};
use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};
use wasmkeep_cluster::tenure::Restores;
use wasmkeep_sim::rng::Rng;

#[path = "support/restores.rs"]
mod restores;
use restores::{GATE_TTL_MS, Gate, GateFault, Names, NodeGate, held};

const NODES: usize = 3;

thread_local! {
    static START: std::cell::Cell<Option<madsim::time::Instant>> =
        const { std::cell::Cell::new(None) };
}

fn now_ms() -> u64 {
    let start = START.with(std::cell::Cell::get).expect("started");
    1_000_000 + u64::try_from(start.elapsed().as_millis()).unwrap()
}

#[derive(Clone, Copy)]
struct SimClock;

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        now_ms()
    }

    fn steady_ms(&self) -> u64 {
        now_ms()
    }
}

fn sum(id: SegmentId) -> u64 {
    (id.generation << 32) ^ id.txid
}

fn at(id: SegmentId) -> Position {
    Position::Known {
        generation: id.generation,
        txid: id.txid,
        checksum: sum(id),
    }
}

/// What the first hold left, and released with its stamp.
const BASE: SegmentId = SegmentId {
    generation: 1,
    txid: 1,
};

/// The write of hold `generation` on [`BASE`]: its position, and its key.
fn write_of(generation: u64) -> (SegmentId, String) {
    let id = SegmentId {
        generation,
        txid: 2,
    };
    let segment = Segment {
        id,
        parent_generation: BASE.generation,
    };
    (id, segment_key(&segment))
}

/// The record's head and stamp, as the next acquisition inherits them.
#[derive(Debug, Clone, Copy)]
struct Record {
    head: SegmentId,
    stamp: u64,
}

fn hold(generation: u64, record: Record) -> Hold {
    Hold {
        key: "owners/t/c/a".into(),
        generation,
        version: Version(String::new()),
        previous: None,
        died_at_ms: None,
        head: HoldHead {
            recorded: true,
            inherited: Some(Requirement {
                head: at(record.head),
                set_at: record.stamp,
                completeness: Completeness::Complete,
                in_bucket: None,
            }),
            ..HoldHead::default()
        },
    }
}

/// What a hold did.
struct Opened {
    /// Where its restore ended, if it opened the actor.
    head: Option<Position>,
    /// It went by the record.
    by_record: bool,
    must_anchor: bool,
    left_out: usize,
}

/// Hold `generation` restores on a node that knows the gate as `gate`, `keys` being listed.
async fn restore(generation: u64, record: Record, keys: &[String], gate: &mut NodeGate) -> Opened {
    let view = held(hold(generation, record), SimClock);
    let mut on = Names {
        lists: async || keys.to_vec(),
        sum,
        rng: Rng::new(generation),
        listings: 0,
        gate: None,
    };
    std::mem::swap(
        on.gate
            .insert(NodeGate::new(&Rc::new(Gate::default()), now_ms, 0)),
        gate,
    );
    let restored = Restores::of(&view).restore(&mut on).await;
    std::mem::swap(on.gate.as_mut().unwrap(), gate);
    Opened {
        head: restored.as_ref().ok().and(view.acknowledged_head()),
        by_record: view.by_record(),
        must_anchor: restored.as_ref().is_ok_and(|r| r.must_anchor),
        left_out: restored.map_or(0, |r| r.left_out),
    }
}

/// What a run showed.
#[derive(Debug, Default)]
struct Seen {
    /// The fourth hold went by the record, and what it told was not what the fifth opened
    /// with, or the fifth opened nothing.
    told_and_lost: bool,
    /// The fourth hold went by the record.
    by_record: bool,
    /// The fourth hold went by a "shut" that was behind, and told as the released server.
    behind: bool,
    /// The fifth hold read the gate again for its record.
    asked_again: bool,
    /// The two nodes of the fourth and the fifth hold knew the gate differently when the
    /// fourth one restored.
    differed: bool,
}

async fn run(seed: u64, fault: GateFault) -> Seen {
    START.with(|s| s.set(Some(madsim::time::Instant::now())));
    let mut rng = Rng::new(seed);
    let gate = Rc::new(Gate::default());
    let mut nodes: Vec<NodeGate> = (0..NODES)
        .map(|_| NodeGate::new(&gate, now_ms, 20 + rng.below(200)).with_fault(fault))
        .collect();
    let early: Vec<bool> = (0..NODES).map(|_| rng.chance(50)).collect();
    // Some read the gate while the upgrade is not finalized.
    for (node, early) in nodes.iter_mut().zip(&early) {
        if *early {
            node.read().await;
        }
    }
    gate.open();
    for (node, early) in nodes.iter_mut().zip(&early) {
        if !*early && rng.chance(70) {
            node.read().await;
        }
    }
    let (fourth, fifth) = (rng.below(3) as usize, rng.below(3) as usize);
    let (first_write, first_key) = write_of(2);
    let (_, second_key) = write_of(3);
    let listed = [snapshot_key(BASE), first_key];
    let released = Record {
        head: BASE,
        stamp: 1,
    };
    sleep(Duration::from_millis(rng.below(GATE_TTL_MS + 2_000))).await;
    let mut seen = Seen {
        differed: early[fourth] != early[fifth],
        ..Seen::default()
    };
    let behind = nodes[fourth].behind;
    let opened = restore(4, released, &listed, &mut nodes[fourth]).await;
    assert_eq!(opened.head, Some(at(first_write)), "seed {seed}");
    assert_eq!(opened.left_out, 0, "seed {seed}");
    assert_eq!(opened.must_anchor, opened.by_record, "seed {seed}");
    seen.by_record = opened.by_record;
    seen.behind = nodes[fourth].behind > behind;
    // By the record it anchors before it tells. The other way it tells at once, and its
    // record names what it verified only if it ends with a release.
    let record = if opened.by_record || rng.chance(50) {
        Record {
            head: first_write,
            stamp: 4,
        }
    } else {
        released
    };
    // The upload of the third hold lands.
    let listed = [listed[0].clone(), listed[1].clone(), second_key];
    sleep(Duration::from_millis(rng.below(GATE_TTL_MS + 2_000))).await;
    let asked = nodes[fifth].asked_again;
    let next = restore(5, record, &listed, &mut nodes[fifth]).await;
    seen.asked_again = nodes[fifth].asked_again > asked;
    seen.told_and_lost = opened.by_record && next.head != opened.head;
    seen
}

fn all(fault: GateFault) -> Vec<Seen> {
    (0..wasmkeep_sim::seeds())
        .map(|seed| {
            Runtime::with_seed_and_config(seed, Default::default()).block_on(run(seed, fault))
        })
        .collect()
}

#[test]
fn what_is_told_by_the_record_stays_whatever_each_node_knows_of_the_gate() {
    let seen = all(GateFault::None);
    let count = |what: fn(&Seen) -> bool| seen.iter().filter(|s| what(s)).count();
    let lost = seen.iter().position(|s| s.told_and_lost);
    assert_eq!(
        lost, None,
        "told by the record, and not kept: seed {lost:?}"
    );
    let floor = (seen.len() / 20).max(1);
    for (what, n) in [
        ("holds that went by the record", count(|s| s.by_record)),
        ("holds behind an open gate", count(|s| s.behind)),
        ("holds that read the gate again", count(|s| s.asked_again)),
        ("pairs of nodes that differed", count(|s| s.differed)),
    ] {
        eprintln!("{n} {what}, of {} seeds", seen.len());
        assert!(n >= floor, "{what}: {n}, want {floor}");
    }
}

#[test]
fn a_shut_from_before_the_question_is_caught() {
    let seen = all(GateFault::KeepsShut);
    let caught = seen.iter().filter(|s| s.told_and_lost).count();
    eprintln!("caught on {caught} of {} seeds", seen.len());
    assert!(caught >= (seen.len() / 40).max(1), "caught on {caught}");
}
