//! ADR 0046 and ADR 0043, section 7: two protocol versions side by side.
//! Three nodes, each with its minor version as a value (`0.11` or `0.12`),
//! serve one actor of one app through the real `Owners`, while a seeded
//! schedule rolls them up under writes, brings one back down and up again
//! before the finalize, finalizes, and tries to return an old node after
//! it. Starts, the finalize and the writer's format go through the real
//! `upgrade::gate`, `skew`, `floor_from_below`, `assess`, `finalize_check`
//! and `app_format::floor::allows`.
//!
//! A `0.11` node reads ownership records of version 1 and 2 only (its
//! decoder refuses version 3, which it would treat as corrupt) and
//! announces no `witness`. A `0.12` node announces `witness` unless its
//! configuration withholds it: this simulation is the stand-in for the
//! slice that announces the word. A `0.12` node opens its `Owners` to
//! version 3 only when the gate of `wasmkeep-owner 3` passes, and then names
//! a witness for its tenure (the stand-in for that slice's acquisition);
//! its tenure ends drained (neither field), with a backlog (a tail is
//! released) or not at all (the record keeps naming the witness).
//!
//! Invariants: a `0.11` node never meets a version 3 record while it can
//! serve; no version 3 record is written while the gate is closed; a node
//! whose gate is closed never rewrites a version 3 record without its
//! pointer. Mutation that must fail: a `0.12` node that opens its `Owners`
//! without asking the gate.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::sleep;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::hold_cell::{self, Peers};
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, NodeLeaseObject, NodeState, OwnerRecord, Owners, Released,
};
use wasmkeep_cluster::recorded_head::{self as rh, OWNER_HEADER_V3};
use wasmkeep_cluster::upgrade::{self, Finalize};
use wasmkeep_sim::rng::Rng;

pub use wasmkeep_cluster::witness;
use witness::{Append, Position, Store, StoreId, codec::Message};
#[allow(dead_code)]
#[path = "support/witness.rs"]
pub mod witness_disk;

const APP: &str = "acme/shop";
const KEY: &str = "owners/acme/shop/counter/a";
const EPOCH_MS: u64 = 1_000_000;
const HORIZON_MS: u64 = 60_000;
const OLD: Minor = Minor {
    major: 0,
    minor: 11,
};
const NEW: Minor = Minor {
    major: 0,
    minor: 12,
};

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

thread_local! {
    static START: Cell<Option<madsim::time::Instant>> = const { Cell::new(None) };
}

#[derive(Clone, Copy)]
struct SimClock;
impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        let start = START.with(Cell::get).expect("started");
        EPOCH_MS + u64::try_from(start.elapsed().as_millis()).unwrap_or(0)
    }
}

/// Key -> (body, version).
type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;

/// An in-process bucket: each request takes 0..10 ms of madsim time.
#[derive(Clone)]
struct Mem {
    objects: Objects,
    rng: Arc<Mutex<Rng>>,
}
impl Mem {
    fn put(&self, key: &str, body: Vec<u8>) -> Version {
        let mut o = self.objects.lock().unwrap();
        let v = o.values().map(|(_, v)| *v).max().unwrap_or(0) + 1;
        o.insert(key.to_owned(), (body, v));
        Version(v.to_string())
    }
    fn body(&self) -> Option<Vec<u8>> {
        self.objects
            .lock()
            .unwrap()
            .get(KEY)
            .map(|(b, _)| b.clone())
    }
    fn record(&self) -> Option<OwnerRecord> {
        self.body()
            .map(|b| OwnerRecord::decode(&b).expect("every record written decodes"))
    }
    /// `node`'s process `instance` holds its node lease: a record naming
    /// any other instance of it is free at once.
    fn lease(&self, node: &str, instance: &str) {
        let body = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: SimClock.now_ms(),
        }
        .encode();
        self.put(&format!("nodes/{node}"), body);
    }
    async fn pause(&self) {
        let ms = self.rng.lock().unwrap().below(10);
        sleep(Duration::from_millis(ms)).await;
    }
}
impl Bucket for Mem {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.pause().await;
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|(b, v)| (b.clone(), Version(v.to_string()))))
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.pause().await;
        if self.objects.lock().unwrap().contains_key(key) {
            return Err(BucketError::Conflict);
        }
        Ok(self.put(key, body))
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.pause().await;
        let found = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|(_, v)| v.to_string());
        if found.as_deref() != Some(expected.0.as_str()) {
            return Err(BucketError::Conflict);
        }
        Ok(self.put(key, body))
    }
}

/// The ownership decoder of a `0.11` node, frozen at its header test:
/// versions 1 and 2 only.
fn decodes_at_0_11(body: &[u8]) -> bool {
    std::str::from_utf8(body)
        .ok()
        .and_then(|t| t.lines().next())
        .is_some_and(|h| h == "wasmkeep-owner 1" || h == "wasmkeep-owner 2")
}

fn is_v3(body: &[u8]) -> bool {
    body.starts_with(OWNER_HEADER_V3.as_bytes())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Broken {
    None,
    /// A `0.12` node opens version 3 without asking the gate.
    GateIgnored,
    CallGateIgnored,
}

struct Slot {
    id: &'static str,
    version: Minor,
    live: bool,
    withheld: bool,
    instance: u32,
    owners: Owners<Mem, SimClock>,
    witness: Store<witness_disk::MemoryDisk>,
    /// The hold this process still has (its tenure not ended).
    hold: Option<Hold>,
}

impl Slot {
    /// A 0.11 binary has no witness route or body reader. Later nodes
    /// use the real codec and store, but only while announcing the word.
    fn receive_witness(&mut self, body: &[u8]) -> Result<Message, ()> {
        if self.version < NEW || self.withheld {
            return Err(());
        }
        let message = Message::decode(body).map_err(|_| ())?;
        let reply = match message {
            Message::Append { store, append } => {
                match self.witness.append(store, append).map_err(|_| ())? {
                    witness::Answer::Held => Message::Held { store },
                    witness::Answer::NoRoom => Message::NoRoom { store },
                }
            }
            Message::Seal {
                store,
                actor,
                generation,
                head,
            } => Message::Tail {
                store,
                entries: self
                    .witness
                    .seal(store, &actor, generation, head)
                    .map_err(|_| ())?,
            },
            Message::Landed {
                store,
                actor,
                generation,
                head,
            } => {
                self.witness
                    .landed(store, &actor, generation, head)
                    .map_err(|_| ())?;
                Message::LandedOk { store }
            }
            _ => return Err(()),
        };
        Message::decode(&reply.encode().map_err(|_| ())?).map_err(|_| ())
    }

    fn instance_name(&self) -> String {
        format!("{}-{}", self.id, self.instance)
    }
    fn words(&self) -> &'static str {
        if self.version >= NEW && !self.withheld {
            "take front recorded-head genfloor witness"
        } else {
            "take front recorded-head genfloor"
        }
    }
    fn info(&self, now: u64) -> NodeInfo {
        let state = if self.live { "live" } else { "released" };
        let body = format!(
            "wasmkeep-node 3\n{state} beef\n{now}\n{id}\nhttp://{id}\n{version}.0\n{APP}\n\n\nserving\n\n{words}\n",
            id = self.id,
            version = self.version,
            words = self.words(),
        );
        NodeInfo::decode(body.as_bytes()).expect("a heartbeat")
    }
}

#[derive(Debug, Default)]
struct Outcome {
    violation: Option<&'static str>,
    served_old: usize,
    served_new: usize,
    v3_written: usize,
    tails_released: usize,
    refused_closed: usize,
    finalized: bool,
    old_returns_refused: usize,
    downgrades: usize,
    witness_calls: usize,
    old_body_refusals: usize,
}

struct World {
    mem: Mem,
    slots: Vec<Slot>,
    floor: Option<Minor>,
    broken: Broken,
    out: Outcome,
}

fn owners(mem: &Mem, node: &str, instance: &str) -> Owners<Mem, SimClock> {
    let o = Owners::new(
        mem.clone(),
        SimClock,
        node,
        instance,
        "nodes/",
        LeaseConfig::default_safe(),
    );
    o.set_recorded_head(true);
    o
}

impl World {
    fn live_infos(&self, but: Option<usize>) -> Vec<NodeInfo> {
        let now = SimClock.now_ms();
        self.slots
            .iter()
            .enumerate()
            .filter(|(i, s)| s.live && Some(*i) != but)
            .map(|(_, s)| s.info(now))
            .collect()
    }

    fn gate_open(&self) -> bool {
        let row = upgrade::format(OWNER_HEADER_V3).expect("version 3 has a row");
        let live = self.live_infos(None);
        upgrade::gate(row, Ok(self.floor), live.iter()).is_ok()
    }

    fn witness_calls(&mut self, writer: usize, generation: u64) {
        let live = self.live_infos(None);
        let gate = upgrade::gate(
            upgrade::format("wasmkeep-witness 1").unwrap(),
            Ok(self.floor),
            live.iter(),
        )
        .is_ok();
        let candidate = self.slots.iter().position(|s| {
            s.live
                && s.id != self.slots[writer].id
                && (self.broken == Broken::CallGateIgnored || s.info(SimClock.now_ms()).can_witness)
        });
        if !(gate || self.broken == Broken::CallGateIgnored) {
            return;
        }
        let Some(peer) = candidate else {
            return;
        };
        if !gate || self.slots[peer].version < NEW || self.slots[peer].withheld {
            self.out.violation.get_or_insert(
                "a witness body sent with the gate closed or to a node without the word",
            );
            return;
        }
        let store = self.slots[peer].witness.id();
        let actor = format!("counter/{}-{generation}", self.slots[writer].id);
        let append = Append {
            actor: actor.clone(),
            generation,
            segment: Position {
                generation,
                txid: 1,
            },
            parent: Position::default(),
            bytes: vec![1, 2, 3],
        };
        let body = Message::Append {
            store,
            append: append.clone(),
        }
        .encode()
        .unwrap();
        assert_eq!(
            self.slots[peer].receive_witness(&body),
            Ok(Message::Held { store })
        );
        assert_eq!(
            self.slots[peer].receive_witness(&body),
            Ok(Message::Held { store })
        );
        let seal = Message::Seal {
            store,
            actor: actor.clone(),
            generation,
            head: Position::default(),
        }
        .encode()
        .unwrap();
        assert_eq!(
            self.slots[peer].receive_witness(&seal),
            Ok(Message::Tail {
                store,
                entries: vec![append.clone()]
            })
        );
        let landed = Message::Landed {
            store,
            actor,
            generation,
            head: append.segment,
        }
        .encode()
        .unwrap();
        assert_eq!(
            self.slots[peer].receive_witness(&landed),
            Ok(Message::LandedOk { store })
        );
        self.out.witness_calls += 3;
    }

    /// While a version 3 record exists, no node that cannot read it is
    /// live.
    fn check(&mut self) {
        let Some(body) = self.mem.body() else {
            return;
        };
        if is_v3(&body) && self.slots.iter().any(|s| s.live && s.version == OLD) {
            self.out
                .violation
                .get_or_insert("a version 3 record beside a live 0.11 node");
        }
    }

    /// A start of slot `i` at `version`, through the real checks.
    fn start(&mut self, i: usize, version: Minor, withheld: bool) -> bool {
        let live = self.live_infos(Some(i));
        if floor::allows(self.floor, version).is_err() || !upgrade::skew(version, &live).is_empty()
        {
            return false;
        }
        let at_this: Vec<&str> = live
            .iter()
            .filter(|n| Minor::of_node_version(&n.version) == Some(version))
            .map(|n| n.id.as_str())
            .collect();
        if upgrade::floor_from_below(self.floor, version, true, &at_this).is_err() {
            return false;
        }
        let slot = &mut self.slots[i];
        slot.version = version;
        slot.withheld = withheld;
        slot.instance += 1;
        slot.live = true;
        slot.hold = None;
        slot.owners = owners(&self.mem, slot.id, &slot.instance_name());
        self.mem.lease(slot.id, &slot.instance_name());
        true
    }

    /// Slot `i` stops: cleanly (its hold released first) or not.
    async fn stop(&mut self, i: usize, clean: bool) {
        if clean && let Some(hold) = self.slots[i].hold.take() {
            let _ = self.slots[i].owners.release(&hold).await;
        }
        let slot = &mut self.slots[i];
        slot.live = false;
        slot.hold = None;
        // Its process is gone: what names it is free.
        self.mem
            .lease(slot.id, &format!("{}-stopped", slot.instance_name()));
    }

    fn finalize(&mut self) {
        let now = SimClock.now_ms();
        let nodes: Vec<NodeInfo> = self.slots.iter().map(|s| s.info(now)).collect();
        let status = upgrade::assess(APP, Ok(self.floor), &nodes, now, HORIZON_MS);
        if let Ok(Finalize::Raise(_, to)) = upgrade::finalize_check(NEW, &status, &[]) {
            self.floor = Some(to);
            self.out.finalized = true;
        }
    }

    /// Slot `i` serves the actor: acquires, writes, ends its tenure.
    async fn serve(&mut self, i: usize, rng: &mut Rng) {
        let version = self.slots[i].version;
        if version == OLD {
            // Whatever it does next starts with a read of the record.
            if let Some(body) = self.mem.body()
                && !decodes_at_0_11(&body)
            {
                self.out
                    .violation
                    .get_or_insert("a 0.11 node met a version 3 record while it could serve");
                return;
            }
        } else {
            let open = self.broken == Broken::GateIgnored || self.gate_open();
            self.slots[i].owners.set_witness_format(open);
        }
        let before = self.mem.body();
        let open = self.slots[i].owners.witness_format();
        let acquired = self.slots[i]
            .owners
            .acquire(KEY, || true, async || Ok(1))
            .await;
        let after = self.mem.body();
        if after != before && after.as_deref().is_some_and(is_v3) && !open {
            self.out
                .violation
                .get_or_insert("a version 3 record written with the gate closed");
        }
        let mut hold = match acquired {
            Ok(hold) => hold,
            Err(AcquireError::WitnessFormat) => {
                // Rule 7: refused, nothing written.
                assert_eq!(after, before);
                self.out.refused_closed += 1;
                return;
            }
            Err(AcquireError::Held { .. }) => return,
            Err(e) => panic!("acquire: {e:?}"),
        };
        self.witness_calls(i, hold.generation);
        if version == OLD {
            self.out.served_old += 1;
        } else {
            self.out.served_new += 1;
        }
        // The tail it carries is resolved before it serves; that tenure
        // names no witness of its own (rule 4).
        let carried = hold.head.peers.tail.is_some();
        if carried {
            let cell = Mutex::new(Some(hold));
            hold_cell::resolved(&cell, || true).unwrap();
            hold = hold_cell::end(&cell).unwrap();
        }
        // A tenure names a witness only with the gate open: another live
        // node that announces the word.
        let witness = self
            .slots
            .iter()
            .filter(|s| s.live && s.id != self.slots[i].id && s.version == NEW && !s.withheld)
            .map(|s| s.id)
            .next();
        if open
            && !carried
            && let Some(node) = witness
        {
            let record = self.mem.record().unwrap();
            let named = OwnerRecord {
                recorded: Some(rh::RecordedHead {
                    witness: Some(rh::Witness {
                        node: rh::NodeName::new(node).unwrap(),
                        store: rh::StoreId([9; 16]),
                    }),
                    ..record.recorded.unwrap()
                }),
                ..record
            };
            hold.version = self
                .mem
                .replace(KEY, named.encode(), &hold.version)
                .await
                .unwrap();
            hold.head.peers = Peers {
                witness: named.witness().copied(),
                ..Peers::default()
            };
            self.out.v3_written += 1;
        }
        sleep(Duration::from_millis(1 + rng.below(5))).await;
        match rng.below(3) {
            0 => {
                // Drained: neither field.
                let cell = Mutex::new(Some(hold));
                hold_cell::drained(&cell).unwrap();
                let hold = hold_cell::end(&cell).unwrap();
                assert_eq!(
                    self.slots[i].owners.release(&hold).await,
                    Released::Released
                );
            }
            1 => {
                // A backlog: a witness becomes a tail, if the gate is
                // still open; else the release waits.
                let kept = hold.head.peers.witness.is_some();
                let released = self.slots[i].owners.release(&hold).await;
                if released == Released::Released && kept {
                    self.out.tails_released += 1;
                }
                if released == Released::Pending {
                    self.slots[i].hold = Some(hold);
                }
            }
            _ => self.slots[i].hold = Some(hold),
        }
        let written = self.mem.body();
        if written != after && written.as_deref().is_some_and(is_v3) && !open {
            self.out
                .violation
                .get_or_insert("a version 3 record written with the gate closed");
        }
    }
}

fn simulate(seed: u64, broken: Broken) -> Outcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let mut rng = Rng::new(seed ^ 0x2046);
        let mem = Mem {
            objects: Arc::default(),
            rng: Arc::new(Mutex::new(Rng::new(seed ^ 0x2047))),
        };
        let slots = ["n1", "n2", "n3"]
            .into_iter()
            .map(|id| Slot {
                id,
                version: OLD,
                live: true,
                withheld: false,
                instance: 0,
                owners: owners(&mem, id, &format!("{id}-0")),
                hold: None,
                witness: Store::open(
                    witness_disk::MemoryDisk::default(),
                    StoreId([9; 16]),
                    witness::STORE_BYTES,
                )
                .unwrap(),
            })
            .collect();
        let mut w = World {
            mem: mem.clone(),
            slots,
            floor: Some(OLD),
            broken,
            out: Outcome::default(),
        };
        for s in &w.slots {
            mem.lease(s.id, &s.instance_name());
        }
        // Body-reader probe only: never a send. Every old binary refuses
        // even a valid body, because its route is unknown.
        let probe = Message::Seal {
            store: StoreId([9; 16]),
            actor: "counter/probe".into(),
            generation: 1,
            head: Position::default(),
        }
        .encode()
        .unwrap();
        for slot in &mut w.slots {
            assert!(slot.receive_witness(&probe).is_err());
            w.out.old_body_refusals += 1;
        }
        let steps = 20 + rng.below(30);
        for _ in 0..steps {
            sleep(Duration::from_millis(1 + rng.below(20))).await;
            let i = rng.below(3) as usize;
            match rng.below(10) {
                // Writes, most of the time.
                0..=4 => {
                    if w.slots[i].live {
                        w.serve(i, &mut rng).await;
                    }
                }
                // Rolling up: a node of 0.11 restarted on 0.12, its word
                // perhaps withheld.
                5 | 6 => {
                    if w.slots[i].version == OLD {
                        let clean = rng.chance(70);
                        w.stop(i, clean).await;
                        let withheld = rng.chance(10);
                        if !w.start(i, NEW, withheld) {
                            assert!(w.start(i, OLD, false), "back on its own version");
                        }
                    }
                }
                // One node back down and up again, or an old node returning
                // after the finalize: the real start checks decide.
                7 => {
                    if w.slots[i].version == NEW {
                        let clean = rng.chance(70);
                        w.stop(i, clean).await;
                        if w.start(i, OLD, false) {
                            w.out.downgrades += 1;
                        } else {
                            w.out.old_returns_refused += 1;
                            assert!(w.start(i, NEW, false), "back on its own version");
                        }
                    }
                }
                8 => w.finalize(),
                // A crash and a restart on the same version; a node of
                // 0.12 may come back with its word withheld (or given).
                _ => {
                    if w.slots[i].live {
                        let version = w.slots[i].version;
                        let withheld = version == NEW && rng.chance(25);
                        w.stop(i, false).await;
                        assert!(w.start(i, version, withheld), "restart in place");
                    }
                }
            }
            w.check();
            if w.out.violation.is_some() {
                break;
            }
        }
        // Every node rolled up and finalized: the gate opens and the
        // schedule ends with writes.
        for i in 0..3 {
            if w.slots[i].version == OLD {
                w.stop(i, true).await;
                assert!(w.start(i, NEW, false), "rolled up");
            }
        }
        w.finalize();
        // The next minor still speaks witness 1 beside 0.12. It can join
        // only after all 0.11 nodes have gone, through the real skew check.
        if w.floor == Some(NEW) && rng.chance(50) {
            w.stop(2, true).await;
            assert!(w.start(
                2,
                Minor {
                    major: 0,
                    minor: 13
                },
                false
            ));
        }
        for _ in 0..6 {
            let i = rng.below(3) as usize;
            w.serve(i, &mut rng).await;
            w.check();
        }
        // An old node returning after the finalize is refused.
        let i = rng.below(3) as usize;
        w.stop(i, true).await;
        if w.start(i, OLD, false) {
            w.out
                .violation
                .get_or_insert("a 0.11 node started over the finalized floor");
        } else {
            w.out.old_returns_refused += 1;
        }
        w.check();
        w.out
    })
}

#[test]
fn an_old_node_never_meets_a_version_3_record() {
    let count = seeds();
    let (mut old, mut new, mut v3, mut tails, mut refused, mut finalized) = (0, 0, 0, 0, 0, 0);
    let (mut returns, mut downgrades, mut calls, mut old_refusals) = (0, 0, 0, 0);
    for seed in 0..count {
        let out = simulate(seed, Broken::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        old += out.served_old;
        new += out.served_new;
        v3 += out.v3_written;
        tails += out.tails_released;
        refused += out.refused_closed;
        finalized += usize::from(out.finalized);
        returns += out.old_returns_refused;
        downgrades += out.downgrades;
        calls += out.witness_calls;
        old_refusals += out.old_body_refusals;
    }
    assert!(old > 0 && new > 0 && v3 > 0 && tails > 0 && finalized > 0 && returns > 0);
    assert!(downgrades > 0 && refused > 0);
    assert!(calls > 0 && old_refusals == count as usize * 3);
    eprintln!("witness calls: {calls}; old body reader refusals: {old_refusals}");
    eprintln!(
        "two versions: {count} seeds; served by 0.11 {old}, by 0.12 {new}; {v3} tenures named a witness, {tails} releases kept a tail; {refused} acquisitions refused with the gate closed; finalized in {finalized}; {downgrades} nodes back down before the finalize, {returns} old returns refused"
    );
}

#[test]
fn a_gate_ignored_is_caught() {
    let mut caught = BTreeSet::new();
    let mut first = None;
    for seed in 0..seeds() {
        let out = simulate(seed, Broken::GateIgnored);
        if let Some(v) = out.violation {
            first.get_or_insert(seed);
            caught.insert(v);
        }
    }
    assert!(!caught.is_empty(), "GateIgnored was never caught");
    eprintln!(
        "GateIgnored: caught from seed {}: {caught:?}",
        first.unwrap()
    );
}

#[test]
fn sending_a_witness_body_before_the_gate_is_caught() {
    let mut caught = 0;
    for seed in 0..seeds() {
        caught += usize::from(simulate(seed, Broken::CallGateIgnored).violation.is_some());
    }
    assert!(caught > 0);
    eprintln!("CallGateIgnored: caught in {caught} seeds");
}
