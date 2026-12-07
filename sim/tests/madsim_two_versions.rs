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
//! configuration withholds it. A `0.12` node opens its `Owners` to version
//! 3 only when the gate of `wasmkeep-owner 3` passes, and then names the
//! witness of its tenure by the real choice (`takeover::choose_witness`)
//! at its acquisition. Its writes go to that witness through the real
//! codec and store, and land in a model bucket; its tenure ends drained
//! (neither field), with a backlog (a tail is released) or not at all (the
//! record keeps naming the witness). A hold whose record carries a tail
//! resolves it with the real `takeover::resolve` over witness bodies, or
//! waits (and releases keeping it) while that node is down or refuses.
//!
//! The class uses the level only once a version marks it `peer-held`: the
//! schedule deploys one (manifest format 9) through the real
//! `upgrade::peer_held`, which refuses it beside a live node without
//! `witness`, below the floor and on an app that writes version 1 records,
//! and sometimes deploys the class back to strict. A node may still run
//! the version before for a while (it follows the app's deploys).
//!
//! Invariants: a `0.11` node never meets a version 3 record while it can
//! serve; no version 3 record is written while the gate is closed; a node
//! whose gate is closed never rewrites a version 3 record without its
//! pointer; no manifest 9 is written while the floor is below `0.12` or a
//! live node lacks the word, and none is current beside a live `0.11` node;
//! no acknowledged write is missing from a served state.
//! Mutations that must fail: a `0.12` node that opens its `Owners` without
//! asking the gate, one that sends a witness body without it, and a deploy
//! that writes manifest 9 without asking `upgrade::peer_held`.
//!
//! A second, smaller schedule ([`rewrite_simulate`]) runs `0.12` beside
//! `0.13` for the holder's second write of its record (ADR 0046): a `0.12`
//! node never writes its record twice and reads every record a `0.13`
//! node writes (versions 1 to 3, nothing added); a `0.13` node writes its
//! record again only once its `Owners` was told a floor at `0.13`, which
//! the real `takeover::may_rewrite` decides. Invariant: no record is
//! written a second time by its holder before the upgrade is finalized.
//! Mutation that must fail: a node that does not ask the floor.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::sleep;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, Naming, NodeLeaseObject, NodeState, Owners, OwnersFault, Released,
    Rewritten, WITNESS_FORMAT_TTL_MS,
};
use wasmkeep_cluster::recorded_head::{self as rh, OWNER_HEADER_V3};
use wasmkeep_cluster::replication::{self as rp, Listing, plan_restore};
use wasmkeep_cluster::takeover;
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
    /// `Owners` trusts the gate as last read however long ago it was read.
    StaleGate,
    /// A deploy of a `peer-held` class written without asking
    /// `upgrade::peer_held`.
    DeployGateIgnored,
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
    /// When it last read the gate (as the node caches it).
    gate_read: Option<u64>,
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
        // The words a deploy of manifest 9 needs besides `witness`: every
        // node of 0.11 announces them.
        if self.version >= NEW && !self.withheld {
            "take front ends flush rate_limits assets apart recorded-head genfloor witness"
        } else {
            "take front ends flush rate_limits assets apart recorded-head genfloor"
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
    resolved: usize,
    waits: usize,
    acknowledged: usize,
    deploys: usize,
    deploys_refused: usize,
    rollbacks: usize,
}

struct World {
    mem: Mem,
    slots: Vec<Slot>,
    floor: Option<Minor>,
    broken: Broken,
    out: Outcome,
    /// The bucket's history of the actor: every object, and the chain a
    /// restore selects.
    objects: BTreeMap<(u64, u64), (Position, Vec<u8>)>,
    chain: Vec<(u64, u64)>,
    /// Every write acknowledged so far, by any node.
    acknowledged: BTreeSet<(u64, u64)>,
    /// Since when the gate has been closed (madsim clock), if it is.
    closed_since: Option<u64>,
    /// The current version marks the class `peer-held` (manifest 9).
    peer_held: bool,
    /// A version that marked it has been current: a node that has not
    /// followed a deploy back to strict may still run it.
    ever_peer_held: bool,
}

/// The actor's name on a witness.
const ACTOR: &str = "counter/a";

/// A resolution's view: the bucket and the witness calls, as bodies, to
/// the node the tail names (no answer from a node that is not live).
struct Calls<'a> {
    world: &'a mut World,
}
impl takeover::TailCalls for Calls<'_> {
    async fn listing(&mut self) -> Result<Listing, String> {
        Ok(self.world.listing())
    }
    async fn seal(
        &mut self,
        tail: &rh::Tail,
        head: Position,
    ) -> Result<takeover::Sealed, takeover::Silence> {
        let store = takeover::store_of(tail);
        let body = Message::Seal {
            store,
            actor: ACTOR.into(),
            generation: tail.generation,
            head,
        }
        .encode()
        .unwrap();
        let slot = self.world.slot_of(tail.node.as_str())?;
        match self.world.slots[slot].receive_witness(&body) {
            Ok(answer) => takeover::sealed(answer, store),
            Err(()) => Err(takeover::Silence::Failed("refused".into())),
        }
    }
    async fn upload(&mut self, append: &Append) -> Result<(), String> {
        self.world.upload(append);
        Ok(())
    }
    async fn landed(&mut self, tail: &rh::Tail, at: Position) -> Result<(), takeover::Silence> {
        let store = takeover::store_of(tail);
        let body = Message::Landed {
            store,
            actor: ACTOR.into(),
            generation: tail.generation,
            head: at,
        }
        .encode()
        .unwrap();
        let slot = self.world.slot_of(tail.node.as_str())?;
        self.world.slots[slot]
            .receive_witness(&body)
            .map(|_| ())
            .map_err(|()| takeover::Silence::Failed("refused".into()))
    }
}

fn owners(mem: &Mem, node: &str, instance: &str, broken: Broken) -> Owners<Mem, SimClock> {
    let fault = if broken == Broken::StaleGate {
        OwnersFault::FormatNeverStale
    } else {
        OwnersFault::None
    };
    let o = Owners::new(
        mem.clone(),
        SimClock,
        node,
        instance,
        "nodes/",
        LeaseConfig::default_safe(),
    )
    .with_fault(fault);
    o.set_recorded_head(true);
    o
}

impl World {
    /// The live slot of node `id`.
    fn slot_of(&self, id: &str) -> Result<usize, takeover::Silence> {
        self.slots
            .iter()
            .position(|s| s.id == id && s.live)
            .ok_or_else(|| takeover::Silence::NoAnswer(format!("{id} is not live")))
    }

    /// A create-only upload; the chain follows the objects as far as they
    /// link.
    fn upload(&mut self, a: &Append) {
        let key = (a.segment.generation, a.segment.txid);
        if let Some((_, found)) = self.objects.get(&key) {
            assert_eq!(found, &a.bytes, "same bytes under the same key");
        } else {
            self.objects.insert(key, (a.parent, a.bytes.clone()));
        }
        // The chain the real planner selects.
        self.chain = plan_restore(&self.listing())
            .expect("one history")
            .segments
            .iter()
            .map(|s| (s.generation, s.txid))
            .collect();
    }

    /// A listing of the actor's history.
    fn listing(&self) -> Listing {
        Listing {
            segments: self
                .objects
                .iter()
                .map(|(&(generation, txid), (parent, _))| rp::Segment {
                    id: rp::SegmentId { generation, txid },
                    parent_generation: parent.generation,
                })
                .collect(),
            snapshots: vec![],
        }
    }

    /// Slot `i` reads the gate as a node does: at most every
    /// [`WITNESS_FORMAT_TTL_MS`] unless `again`, and `Owners` follows it.
    fn read_gate(&mut self, i: usize, again: bool) {
        let now = SimClock.now_ms();
        if !again
            && self.slots[i]
                .gate_read
                .is_some_and(|at| now - at < WITNESS_FORMAT_TTL_MS)
        {
            return;
        }
        let open = self.broken == Broken::GateIgnored || self.gate_open();
        self.slots[i].owners.set_witness_format(open);
        self.slots[i].gate_read = Some(now);
    }

    /// The gate's state changed: when it closed, if it is closed.
    fn track_gate(&mut self) {
        let open = self.gate_open();
        match (open, self.closed_since) {
            (true, _) => self.closed_since = None,
            (false, None) => self.closed_since = Some(SimClock.now_ms()),
            (false, Some(_)) => {}
        }
    }

    /// After a write of the record: a version 3 record is never written
    /// once the gate has been closed for longer than a read of it stands.
    fn check_written(&mut self, before: &Option<Vec<u8>>) {
        let after = self.mem.body();
        if &after != before
            && after.as_deref().is_some_and(is_v3)
            && self
                .closed_since
                .is_some_and(|c| SimClock.now_ms() - c >= WITNESS_FORMAT_TTL_MS)
        {
            self.out
                .violation
                .get_or_insert("a version 3 record written on a stale read of a closed gate");
        }
    }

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
        if self.peer_held && self.slots.iter().any(|s| s.live && s.version == OLD) {
            self.out
                .violation
                .get_or_insert("manifest 9 current beside a live 0.11 node");
        }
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
        slot.owners = owners(&self.mem, slot.id, &slot.instance_name(), self.broken);
        slot.gate_read = None;
        self.mem.lease(slot.id, &slot.instance_name());
        self.track_gate();
        true
    }

    /// Slot `i` stops: cleanly (its hold released first) or not.
    async fn stop(&mut self, i: usize, clean: bool) {
        if clean && let Some(hold) = self.slots[i].hold.take() {
            // As a node: a release that must keep a pointer reads the gate
            // again if it reads closed (or stale) as last read.
            if !self.slots[i].owners.witness_format()
                && hold
                    .head
                    .peers
                    .released_tail(hold.generation)
                    .ok()
                    .flatten()
                    .is_some()
            {
                self.read_gate(i, false);
            }
            let before = self.mem.body();
            let _ = self.slots[i].owners.release(&hold).await;
            self.check_written(&before);
        }
        let slot = &mut self.slots[i];
        slot.live = false;
        slot.hold = None;
        // Its process is gone: what names it is free.
        self.mem
            .lease(slot.id, &format!("{}-stopped", slot.instance_name()));
        self.track_gate();
    }

    /// A deploy of the class as `peer-held` (manifest 9), through the real
    /// refusal, on the app's recorded-head format: the invariant is stated
    /// at the write, since a node that starts later with its word withheld
    /// is legitimate (its gate closes, and the class acknowledges at the
    /// bucket).
    fn deploy_peer_held(&mut self) {
        let live = self.live_infos(None);
        let allowed = upgrade::peer_held(
            Ok(self.floor),
            live.iter(),
            Ok(wasmkeep_cluster::app_format::AppFormat::RecordedHead),
        )
        .is_ok();
        if !(allowed || self.broken == Broken::DeployGateIgnored) {
            self.out.deploys_refused += 1;
            return;
        }
        let wordless = live.iter().any(|n| !n.can_witness);
        if floor::in_force(self.floor) < NEW || wordless {
            self.out.violation.get_or_insert(
                "manifest 9 written while the floor is below 0.12 or a live node lacks the word",
            );
        }
        self.peer_held = true;
        self.ever_peer_held = true;
        self.out.deploys += 1;
    }

    /// The class deployed back to strict (any manifest reads it).
    fn deploy_strict(&mut self) {
        if self.peer_held {
            self.peer_held = false;
            self.out.rollbacks += 1;
        }
    }

    fn finalize(&mut self) {
        let now = SimClock.now_ms();
        let nodes: Vec<NodeInfo> = self.slots.iter().map(|s| s.info(now)).collect();
        let status = upgrade::assess(APP, Ok(self.floor), &nodes, now, HORIZON_MS);
        if let Ok(Finalize::Raise(_, to)) = upgrade::finalize_check(NEW, &status, &[]) {
            self.floor = Some(to);
            self.out.finalized = true;
        }
        self.track_gate();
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
        }
        // A class that uses the level reads the gate (at most every
        // TTL, as the node caches it); a strict one reads nothing more
        // and uses the gate as last read. The class uses it only on a node
        // that runs a version marking it `peer-held`: most nodes follow a
        // deploy at once, one may still run the version before.
        let peer_class = if self.peer_held {
            rng.chance(85)
        } else {
            self.ever_peer_held && rng.chance(15)
        };
        if version != OLD && peer_class {
            self.read_gate(i, false);
        }
        let before = self.mem.body();
        let open = self.slots[i].owners.witness_format();
        // The witness of the new tenure: the real choice over the live
        // nodes that announce the word and publish a store, this one left
        // out (written only beside no tail, with the gate open).
        let now = SimClock.now_ms();
        let candidates: Vec<(&'static str, witness::StoreId)> = self
            .slots
            .iter()
            .filter(|s| s.live && s.info(now).can_witness)
            .map(|s| (s.id, s.witness.id()))
            .collect();
        let chosen = takeover::choose_witness("acme/counter/a", self.slots[i].id, candidates);
        let naming = Naming {
            witness: chosen.filter(|_| peer_class),
            drained_own: None,
        };
        let mut acquired = self.slots[i]
            .owners
            .acquire_naming(KEY, || true, async || Ok(1), |_, _| Ok(None), naming)
            .await;
        // Refused for a carried pointer with the gate looking closed: read
        // again, at most once, and tried again (as the node does).
        if matches!(acquired, Err(AcquireError::WitnessFormat)) && version != OLD {
            self.read_gate(i, true);
            if self.slots[i].owners.witness_format() {
                acquired = self.slots[i]
                    .owners
                    .acquire_naming(KEY, || true, async || Ok(1), |_, _| Ok(None), naming)
                    .await;
            }
        }
        self.check_written(&before);
        let open = open || self.slots[i].owners.witness_format();
        let after = self.mem.body();
        if after != before && after.as_deref().is_some_and(is_v3) && !open {
            self.out
                .violation
                .get_or_insert("a version 3 record written with the gate closed");
        }
        let hold = match acquired {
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
        let generation = hold.generation;
        self.witness_calls(i, generation);
        // The tail it carries is resolved before it serves, with the real
        // steps over the real witness calls; that tenure names no witness
        // of its own (rule 4).
        let cell = Mutex::new(Some(hold));
        let carried = cell
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|h| h.head.peers.tail);
        if let Some(tail) = carried {
            let resolved = takeover::resolve(&tail, ACTOR, &mut Calls { world: self }, || {
                hold_cell::resolved(&cell, || true)
            })
            .await;
            match resolved {
                Ok(_) => self.out.resolved += 1,
                Err(_) => {
                    // Its store is not live, or refuses (its node withholds
                    // the word): the takeover waits, and the release keeps
                    // the tail (rule 3).
                    self.out.waits += 1;
                    let hold = hold_cell::end(&cell).unwrap();
                    let before = self.mem.body();
                    let released = self.slots[i].owners.release(&hold).await;
                    self.check_written(&before);
                    if released == Released::Pending {
                        self.slots[i].hold = Some(hold);
                    }
                    return;
                }
            }
        }
        // Served: every acknowledged write is in the bucket.
        if self.acknowledged.iter().any(|k| !self.chain.contains(k)) {
            self.out
                .violation
                .get_or_insert("an acknowledged write is missing from a served state");
            return;
        }
        if version == OLD {
            self.out.served_old += 1;
        } else {
            self.out.served_new += 1;
        }
        let named = cell
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|h| h.head.peers.witness);
        if named.is_some() {
            self.out.v3_written += 1;
        }
        // Writes: on the witness when the tenure names one and it holds
        // them, else at the bucket.
        let writes = 1 + rng.below(4);
        let mut backlog = Vec::new();
        for _ in 0..writes {
            sleep(Duration::from_millis(1 + rng.below(3))).await;
            let (g, t) = self.chain.last().copied().unwrap_or((0, 0));
            let parent = Position {
                generation: g,
                txid: t,
            };
            let parent = backlog.last().map_or(parent, |a: &Append| a.segment);
            let append = Append {
                actor: ACTOR.into(),
                generation,
                segment: Position {
                    generation,
                    txid: parent.txid + 1,
                },
                parent,
                bytes: (parent.txid + 1).to_be_bytes().to_vec(),
            };
            let held = named.and_then(|w| {
                let slot = self.slots.iter().position(|s| s.id == w.node.as_str())?;
                let store = witness::StoreId(w.store.0);
                let body = Message::Append {
                    store,
                    append: append.clone(),
                }
                .encode()
                .unwrap();
                (self.slots[slot].live
                    && self.slots[slot].receive_witness(&body) == Ok(Message::Held { store }))
                .then_some(())
            });
            if held.is_some() {
                hold_cell::acknowledge_on_witness(&cell, || true, None).unwrap();
                backlog.push(append.clone());
            } else {
                // Strict: what the witness held so far lands first.
                for a in std::mem::take(&mut backlog) {
                    self.upload(&a);
                }
                self.upload(&append);
            }
            self.acknowledged
                .insert((append.segment.generation, append.segment.txid));
        }
        // Some of the backlog lands now, in order, and the witness is told.
        let landing = match rng.below(3) {
            0 => backlog.len(),
            _ => rng.below(backlog.len() as u64 + 1) as usize,
        };
        let rest = backlog.split_off(landing);
        for a in &backlog {
            self.upload(a);
        }
        if let (Some(w), Some(last)) = (named, backlog.last())
            && let Some(slot) = self.slots.iter().position(|s| s.id == w.node.as_str())
        {
            let store = witness::StoreId(w.store.0);
            let body = Message::Landed {
                store,
                actor: ACTOR.into(),
                generation,
                head: last.segment,
            }
            .encode()
            .unwrap();
            if self.slots[slot].live {
                let _ = self.slots[slot].receive_witness(&body);
            }
        }
        let hold = hold_cell::end(&cell).unwrap();
        match (rng.below(3), rest.is_empty()) {
            (0, true) => {
                // Drained: neither field.
                let cell = Mutex::new(Some(hold));
                hold_cell::drained(&cell).unwrap();
                let hold = hold_cell::end(&cell).unwrap();
                let released = self.slots[i].owners.release(&hold).await;
                if released == Released::Pending {
                    self.slots[i].hold = Some(hold);
                }
            }
            (0 | 1, _) => {
                // A backlog: a witness becomes a tail, if the gate is
                // still open; else the release waits.
                let kept = hold.head.peers.witness.is_some() && !rest.is_empty();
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
        self.check_written(&after);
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
            .zip(1u8..)
            .map(|(id, n)| Slot {
                id,
                version: OLD,
                live: true,
                withheld: false,
                instance: 0,
                owners: owners(&mem, id, &format!("{id}-0"), broken),
                gate_read: None,
                hold: None,
                witness: Store::open(
                    witness_disk::MemoryDisk::default(),
                    StoreId([n; 16]),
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
            objects: BTreeMap::new(),
            chain: Vec::new(),
            acknowledged: BTreeSet::new(),
            closed_since: None,
            peer_held: false,
            ever_peer_held: false,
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
            // Now and then a long pause: a gate read goes stale.
            let pause = if rng.chance(10) {
                WITNESS_FORMAT_TTL_MS / 2 + rng.below(WITNESS_FORMAT_TTL_MS)
            } else {
                1 + rng.below(20)
            };
            sleep(Duration::from_millis(pause)).await;
            w.track_gate();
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
                // The finalize, or a deploy of the class: as `peer-held`
                // (refused until the gate is open), or back to strict.
                8 => match rng.below(4) {
                    0 | 1 => w.finalize(),
                    2 => w.deploy_peer_held(),
                    _ => {
                        if rng.chance(30) {
                            w.deploy_strict();
                        } else {
                            w.deploy_peer_held();
                        }
                    }
                },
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
            w.track_gate();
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
        // Before the finalize, with every node new: refused on the floor.
        if floor::in_force(w.floor) < NEW && !w.peer_held {
            let refused = w.out.deploys_refused;
            w.deploy_peer_held();
            if w.broken == Broken::None && w.out.deploys_refused == refused {
                w.out
                    .violation
                    .get_or_insert("manifest 9 accepted before the finalize");
            }
        }
        w.finalize();
        // The deploy of the class, now that the floor allows it: accepted
        // unless a live node withholds its word.
        w.deploy_peer_held();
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
        // The class deployed back to strict, then `peer-held` again: a node
        // that has not followed yet still uses the level for a while.
        if rng.chance(35) {
            w.deploy_strict();
            for _ in 0..3 {
                let i = rng.below(3) as usize;
                w.serve(i, &mut rng).await;
                w.check();
            }
            w.deploy_peer_held();
            let i = rng.below(3) as usize;
            w.serve(i, &mut rng).await;
            w.check();
        }
        // A node restarts with its word withheld once the gate opened, and
        // a long pause follows: every read of the gate is stale by then,
        // and a record that must keep a pointer is not written on one.
        if w.floor == Some(NEW) && rng.chance(60) {
            let j = rng.below(3) as usize;
            let version = w.slots[j].version;
            w.stop(j, false).await;
            assert!(w.start(j, version, true), "restart in place");
            sleep(Duration::from_millis(
                WITNESS_FORMAT_TTL_MS + rng.below(WITNESS_FORMAT_TTL_MS / 2),
            ))
            .await;
            for _ in 0..4 {
                let i = rng.below(3) as usize;
                if rng.chance(60) {
                    w.serve(i, &mut rng).await;
                } else if i != j {
                    let version = w.slots[i].version;
                    w.stop(i, true).await;
                    assert!(w.start(i, version, false), "restart in place");
                }
                w.check();
            }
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
        w.out.acknowledged = w.acknowledged.len();
        w.out
    })
}

#[test]
fn an_old_node_never_meets_a_version_3_record() {
    let count = seeds();
    let (mut old, mut new, mut v3, mut tails, mut refused, mut finalized) = (0, 0, 0, 0, 0, 0);
    let (mut returns, mut downgrades, mut calls, mut old_refusals) = (0, 0, 0, 0);
    let (mut resolved, mut waits, mut acknowledged) = (0, 0, 0);
    let (mut deploys, mut deploys_refused, mut rollbacks) = (0, 0, 0);
    for seed in 0..count {
        let out = simulate(seed, Broken::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        deploys += out.deploys;
        deploys_refused += out.deploys_refused;
        rollbacks += out.rollbacks;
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
        resolved += out.resolved;
        waits += out.waits;
        acknowledged += out.acknowledged;
    }
    assert!(old > 0 && new > 0 && v3 > 0 && tails > 0 && finalized > 0 && returns > 0);
    assert!(downgrades > 0 && refused > 0);
    assert!(calls > 0 && old_refusals == count as usize * 3);
    assert!(resolved > 0 && acknowledged > 0);
    assert!(deploys > 0 && deploys_refused > 0 && rollbacks > 0);
    eprintln!(
        "peer-held deploys: {deploys} accepted, {deploys_refused} refused, {rollbacks} back to strict"
    );
    eprintln!("witness calls: {calls}; old body reader refusals: {old_refusals}");
    eprintln!(
        "{acknowledged} writes acknowledged, none lost; {resolved} tails resolved, {waits} takeovers waited for a store"
    );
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

/// `Owners` that trusts the gate as last read however long ago: a release
/// or a strict class's acquisition writes version 3 on a read of a gate
/// that has been closed since for longer than a read stands.
#[test]
fn a_stale_gate_read_is_caught() {
    let mut caught = 0;
    let mut first = None;
    for seed in 0..seeds() {
        let out = simulate(seed, Broken::StaleGate);
        if out.violation == Some("a version 3 record written on a stale read of a closed gate") {
            first.get_or_insert(seed);
            caught += 1;
        }
    }
    assert!(caught > 0, "StaleGate was never caught");
    eprintln!(
        "StaleGate: caught in {caught} seeds, first {}",
        first.unwrap()
    );
}

/// A deploy that writes manifest 9 without asking `upgrade::peer_held`:
/// beside a live 0.11 node, or below the floor.
#[test]
fn a_deploy_that_skips_the_gate_is_caught() {
    let mut caught = 0;
    let mut first = None;
    for seed in 0..seeds() {
        let out = simulate(seed, Broken::DeployGateIgnored);
        if out.violation.is_some_and(|v| v.contains("manifest 9")) {
            first.get_or_insert(seed);
            caught += 1;
        }
    }
    assert!(caught > 0, "DeployGateIgnored was never caught");
    eprintln!(
        "DeployGateIgnored: caught in {caught} seeds, first {}",
        first.unwrap()
    );
}

// ---------------------------------------------------------------------
// `0.12` beside `0.13`: a holder that writes its record a second time.
// ---------------------------------------------------------------------

const V12: Minor = Minor {
    major: 0,
    minor: 12,
};
const V13: Minor = Minor {
    major: 0,
    minor: 13,
};

const REWRITTEN_EARLY: &str = "a record rewritten by its holder before the upgrade was finalized";
const OLD_REWROTE: &str = "a 0.12 node wrote its record a second time";
const UNREADABLE: &str = "a record a 0.12 node cannot read";

#[derive(Debug, Default)]
struct RewriteOutcome {
    violation: Option<&'static str>,
    /// Second writes of a record by its holder, all after the finalize.
    rewrites: usize,
    /// A `0.13` holder that asked, and was refused below the floor.
    refused_below: usize,
    /// Tenures held by a `0.12` node, which never asks.
    old_tenures: usize,
    finalized: bool,
    old_returns_refused: usize,
    downgrades: usize,
}

/// A tenure: its holder's slot, its `Owners` and its hold's cell.
type Tenure = (usize, Owners<Mem, SimClock>, Mutex<Option<Hold>>);

/// A heartbeat of node `id` at `version`, announcing `witness`.
fn heartbeat(id: &str, version: Minor, live: bool, now: u64) -> NodeInfo {
    let state = if live { "live" } else { "released" };
    let body = format!(
        "wasmkeep-node 3\n{state} beef\n{now}\n{id}\nhttp://{id}\n{version}.0\n{APP}\n\n\nserving\n\ntake front ends flush rate_limits assets apart recorded-head genfloor witness\n",
    );
    NodeInfo::decode(body.as_bytes()).expect("a heartbeat")
}

/// Three nodes at `0.12` roll up to `0.13` under one actor's tenures, one
/// may come back down before the finalize, and the upgrade is finalized.
/// Starts and the finalize go through the real `floor::allows`, `skew`,
/// `assess` and `finalize_check`. A `0.12` node holds a tenure as that
/// release does: it never writes its record twice. A `0.13` node does only
/// when the real `takeover::may_rewrite` says so, over the app's floor and
/// the real gate of `wasmkeep-owner 3`; with `below_floor` it does not ask.
fn rewrite_simulate(seed: u64, below_floor: bool) -> RewriteOutcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let mut rng = Rng::new(seed ^ 0x0d13);
        let mem = Mem {
            objects: Arc::default(),
            rng: Arc::new(Mutex::new(Rng::new(seed ^ 0x0613))),
        };
        let ids = ["a", "b", "c"];
        let mut versions = [V12; 3];
        let mut floor = Some(V12);
        let mut out = RewriteOutcome::default();
        let mut instance = 0u32;
        let store = |n: u8| rh::StoreId([n; 16]);
        let named = |node: &str, n: u8| rh::Witness {
            node: rh::NodeName::new(node).unwrap(),
            store: store(n),
        };
        for id in ids {
            mem.lease(id, &format!("{id}-0"));
        }
        // The holder and its tenure, if one is held.
        let mut held: Option<Tenure> = None;
        for _ in 0..40 {
            sleep(Duration::from_millis(rng.below(400))).await;
            let now = SimClock.now_ms();
            let infos: Vec<NodeInfo> = ids
                .iter()
                .zip(versions)
                .map(|(id, v)| heartbeat(id, v, true, now))
                .collect();
            let row = upgrade::format(OWNER_HEADER_V3).expect("version 3 has a row");
            let gate = upgrade::gate(row, Ok(floor), infos.iter()).is_ok();
            match rng.below(10) {
                // A node restarts at the other version, if it may.
                0 | 1 => {
                    let i = rng.below(3) as usize;
                    if held.as_ref().is_some_and(|(h, _, _)| *h == i) {
                        continue;
                    }
                    let to = if versions[i] == V12 { V13 } else { V12 };
                    let others: Vec<&NodeInfo> = infos
                        .iter()
                        .enumerate()
                        .filter(|(n, _)| *n != i)
                        .map(|(_, info)| info)
                        .collect();
                    if floor::allows(floor, to).is_err()
                        || !upgrade::skew(to, others.iter().copied()).is_empty()
                    {
                        out.old_returns_refused += usize::from(to == V12);
                        continue;
                    }
                    out.downgrades += usize::from(to == V12);
                    versions[i] = to;
                }
                2 => {
                    let status = upgrade::assess(APP, Ok(floor), &infos, now, HORIZON_MS);
                    if let Ok(Finalize::Raise(_, to)) = upgrade::finalize_check(V13, &status, &[]) {
                        floor = Some(to);
                        out.finalized = true;
                    }
                }
                // A node takes the actor, naming the next node's store.
                3 | 4 if held.is_none() => {
                    let i = rng.below(3) as usize;
                    instance += 1;
                    let name = format!("{}-{instance}", ids[i]);
                    mem.lease(ids[i], &name);
                    let o = owners(&mem, ids[i], &name, Broken::None);
                    o.set_witness_format(gate);
                    let witness = gate.then(|| named(ids[(i + 1) % 3], (i + 1) as u8 % 3 + 1));
                    let Ok(hold) = o
                        .acquire_naming(
                            KEY,
                            || true,
                            async || Ok(1),
                            |_, _| Ok(None),
                            Naming {
                                witness,
                                drained_own: None,
                            },
                        )
                        .await
                    else {
                        continue;
                    };
                    let cell = Mutex::new(Some(hold));
                    hold_cell::verify(&cell, || true, rh::Position::Empty).unwrap();
                    out.old_tenures += usize::from(versions[i] == V12);
                    held = Some((i, o, cell));
                }
                // The holder's witness is gone: it would name another, or
                // none.
                5..=7 => {
                    let Some((i, o, cell)) = &held else {
                        continue;
                    };
                    // A 0.12 node has no such step.
                    if versions[*i] == V12 {
                        continue;
                    }
                    // A node reads the floor and the gate before it asks;
                    // the broken one tells its `Owners` a floor it did not
                    // read.
                    o.set_witness_format(gate);
                    o.set_floor(if below_floor { Some(V13) } else { floor });
                    if !o.may_rewrite(true) {
                        assert!(!takeover::may_rewrite(floor, gate));
                        out.refused_below += 1;
                        continue;
                    }
                    let before = mem.body();
                    let other = named(ids[(*i + 2) % 3], (*i + 2) as u8 % 3 + 1);
                    let began = o
                        .rewriting(cell, || true, Some(other))
                        .or_else(|_| o.rewriting(cell, || true, None));
                    if began.is_err() {
                        continue;
                    }
                    if o.rewrite(cell, || true).await != Rewritten::Written {
                        continue;
                    }
                    assert_ne!(mem.body(), before, "a second write of the record");
                    out.rewrites += 1;
                    if floor::in_force(floor) < V13 {
                        out.violation.get_or_insert(REWRITTEN_EARLY);
                    }
                    if versions[*i] == V12 {
                        out.violation.get_or_insert(OLD_REWROTE);
                    }
                }
                // The tenure ends cleanly.
                8 => {
                    if let Some((_, o, cell)) = held.take() {
                        let hold = hold_cell::end(&cell).unwrap();
                        o.set_witness_format(gate);
                        assert_eq!(o.release(&hold).await, Released::Released);
                    }
                }
                _ => {}
            }
            // Whatever the record is, a 0.12 node reads it: versions 1 to
            // 3, and nothing a second write adds.
            if let Some(body) = mem.body()
                && wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).is_none()
            {
                out.violation.get_or_insert(UNREADABLE);
            }
        }
        out
    })
}

#[test]
fn a_holder_rewrites_only_above_the_floor() {
    let count = seeds();
    let mut total = RewriteOutcome::default();
    let mut finalized = 0;
    for seed in 0..count {
        let out = rewrite_simulate(seed, false);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.rewrites += out.rewrites;
        total.refused_below += out.refused_below;
        total.old_tenures += out.old_tenures;
        total.old_returns_refused += out.old_returns_refused;
        total.downgrades += out.downgrades;
        finalized += usize::from(out.finalized);
    }
    assert!(
        total.rewrites > 0
            && total.refused_below > 0
            && total.old_tenures > 0
            && total.old_returns_refused > 0
            && total.downgrades > 0
            && finalized > 0,
        "{total:?}, finalized in {finalized}"
    );
    eprintln!(
        "0.12 beside 0.13: {count} seeds; {} second writes of a record, all after the finalize; {} refused below the floor; {} tenures of a 0.12 node; finalized in {finalized}",
        total.rewrites, total.refused_below, total.old_tenures
    );
}

#[test]
fn a_rewrite_below_the_floor_is_caught() {
    let caught = (0..seeds())
        .filter(|&seed| rewrite_simulate(seed, true).violation == Some(REWRITTEN_EARLY))
        .count();
    assert!(
        caught > 0,
        "a holder that does not ask the floor was never caught"
    );
}
