//! ADR 0046: one actor, owner, witness, model bucket and taker. Seeded
//! delivery schedules run on madsim time and drive the real inert store and
//! codec, imported by path.
//!
//! The first part has a deliberately small ownership model: verified
//! holds require the named store and upload the sealed chain before
//! serving. Every served state must contain all acknowledged bytes unless
//! both the owner and store were lost and the model explicitly accepted that
//! loss. Additional invariants check the acknowledgement's durable copy and
//! seal fencing, even when the lease check independently prevents
//! acknowledgement.
//!
//! The second part ([`owners_simulate`]) runs the ownership side on the
//! real `wasmkeep_cluster::node_lease::Owners` and `hold_cell`, over an
//! in-process bucket: a takeover that is itself interrupted, twice in a
//! row; a release written with a backlog on the witness; and the same
//! process acquiring its own actor again. Until a node picks witnesses,
//! the owner's tenure names its witness through a stand-in write of the
//! record, as that acquisition will. A hold whose record carries a tail
//! seals the named store at the tail's generation, uploads what it returns
//! and only then serves; every other hold serves the bucket.
//!
//! All mutants run the same seed range as the safe implementation.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[allow(dead_code, unreachable_pub)]
#[path = "support/witness.rs"]
mod support;
#[allow(dead_code, unreachable_pub)]
#[path = "../../crates/wasmkeep-cluster/src/witness.rs"]
mod witness;

use madsim::runtime::Runtime;
use madsim::time::sleep;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use support::*;
use wasmkeep_sim::rng::Rng;
use witness::codec::Message;
use witness::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Broken {
    None,
    AckBeforeAnswer,
    AppendAfterSeal,
    RestoreBeforeTail,
    HeldBeforeSync,
    WrongStoreEmpty,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Case {
    Takeover,
    WitnessTakesOver,
    Restart,
    Replaced,
    BothLost,
    DiskFailure,
    NoRoom,
    Silent,
}
const CASES: [Case; 8] = [
    Case::Takeover,
    Case::WitnessTakesOver,
    Case::Restart,
    Case::Replaced,
    Case::BothLost,
    Case::DiskFailure,
    Case::NoRoom,
    Case::Silent,
];
#[derive(Debug, Clone, Copy)]
enum Event {
    Send(u64),
    Receive(u64),
    Reply(u64),
    Upload(u64),
    Lapse,
    Restart,
    Replace,
    Take,
    LateAppend,
    Return,
}
#[derive(Debug, Default)]
struct Outcome {
    violation: Option<&'static str>,
    acknowledged: usize,
    served: bool,
    waited: bool,
    no_room: bool,
    disk_failed: bool,
    late_refused: bool,
    invalid_reply: bool,
    loss_accepted: bool,
}

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}
fn wire(message: Message) -> Message {
    Message::decode(&message.encode().unwrap()).unwrap()
}
fn store_mutation(broken: Broken) -> Mutation {
    match broken {
        Broken::AppendAfterSeal => Mutation::AppendAfterSeal,
        Broken::HeldBeforeSync => Mutation::HeldBeforeSync,
        _ => Mutation::None,
    }
}

struct Model {
    store: Store<MemoryDisk>,
    disk: MemoryDisk,
    owner: Owner,
    committed: BTreeSet<u64>,
    replies: BTreeMap<u64, WitnessReply>,
    acknowledged: BTreeMap<u64, Vec<u8>>,
    bucket: BTreeMap<u64, Vec<u8>>,
    valid: bool,
    owner_lost: bool,
    store_lost: bool,
    silent: bool,
    sealed: bool,
    broken: Broken,
    out: Outcome,
}
impl Model {
    fn head(&self) -> Position {
        position(self.bucket.last_key_value().map_or(0, |(n, _)| *n))
    }
    fn upload(&mut self, a: &Append) -> bool {
        if let Some(bytes) = self.bucket.get(&a.segment.txid) {
            assert_eq!(bytes, &a.bytes);
            return true;
        }
        if self.head() != a.parent {
            return false;
        }
        self.bucket.insert(a.segment.txid, a.bytes.clone());
        true
    }
    fn acknowledge(&mut self, n: u64, now: u64) {
        if !self.committed.contains(&n) {
            return;
        }
        let reply = self
            .replies
            .get(&n)
            .copied()
            .unwrap_or(WitnessReply::Pending);
        let oldest = self
            .committed
            .iter()
            .find(|n| !self.bucket.contains_key(n))
            .copied();
        let backlog = Backlog {
            bytes: self
                .committed
                .iter()
                .filter(|n| !self.bucket.contains_key(n))
                .count()
                * 8,
            oldest_age: Duration::from_millis(oldest.map_or(0, |n| now.saturating_sub(n * 50))),
        };
        let decision = self.owner.decide(
            reply,
            Duration::from_millis(now.saturating_sub(n * 50)),
            self.valid,
            backlog,
            self.bucket.contains_key(&n),
        );
        if decision == Decision::Invalid {
            self.out.invalid_reply = true;
        }
        if matches!(decision, Decision::PeerHeld | Decision::Bucket)
            || (self.broken == Broken::AckBeforeAnswer && self.valid)
        {
            self.acknowledged.insert(n, append(n).bytes);
            if decision != Decision::Bucket && reply != WitnessReply::Held {
                self.out
                    .violation
                    .get_or_insert("acknowledgement before witness answer");
            }
            let persisted = self
                .disk
                .0
                .lock()
                .unwrap()
                .durable
                .iter()
                .any(|(key, bytes)| key.contains("/wal/") && *bytes == append(n).bytes);
            if !persisted && !self.bucket.contains_key(&n) {
                self.out
                    .violation
                    .get_or_insert("held acknowledgement without fsynced bytes");
            }
        }
    }
    fn verify(&mut self, accepted_loss: bool) {
        self.out.served = true;
        for (n, bytes) in &self.acknowledged {
            if self.bucket.get(n) != Some(bytes) && !accepted_loss {
                self.out
                    .violation
                    .get_or_insert("verified hold served without acknowledged tail");
            }
        }
    }
    fn take(&mut self) {
        if self.silent {
            self.out.waited = true;
            return;
        }
        let expected = if self.broken == Broken::WrongStoreEmpty {
            self.store.id()
        } else {
            ID
        };
        let request = wire(Message::Seal {
            store: expected,
            actor: ACTOR.into(),
            generation: 1,
            head: self.head(),
        });
        let Message::Seal {
            store,
            actor,
            generation,
            head,
        } = request
        else {
            unreachable!()
        };
        match self.store.seal(store, &actor, generation, head) {
            Err(Error::WrongStore | Error::Poisoned | Error::Gap) => {
                self.out.waited = true;
            }
            Err(e) => panic!("unexpected seal error: {e:?}"),
            Ok(tail) => {
                self.sealed = true;
                let response = wire(Message::Tail {
                    store: self.store.id(),
                    entries: tail,
                });
                let Message::Tail { store, entries } = response else {
                    unreachable!()
                };
                if store != ID && self.broken != Broken::WrongStoreEmpty {
                    self.out.waited = true;
                    return;
                }
                if store != ID {
                    self.out
                        .violation
                        .get_or_insert("empty tail accepted from another store id");
                }
                if self.broken == Broken::RestoreBeforeTail {
                    self.verify(false);
                }
                for a in entries {
                    if !self.upload(&a) {
                        self.out
                            .violation
                            .get_or_insert("sealed tail is not a contiguous chain");
                        return;
                    }
                    self.store.landed(store, ACTOR, 1, a.segment).unwrap();
                }
                self.verify(false);
            }
        }
    }
}

fn simulate(seed: u64, broken: Broken) -> Outcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        let case = CASES[seed as usize % CASES.len()];
        let mut rng = Rng::new(seed ^ 0x0046);
        let count = 3 + rng.below(10);
        let lapse = count * 50 + rng.below(45);
        let take = lapse + 2 + rng.below(20);
        let capacity = if case == Case::NoRoom { 8 } else { STORE_BYTES };
        let disk = MemoryDisk::default();
        let mut store = Store::open(disk.clone(), ID, capacity).unwrap();
        store.mutate(store_mutation(broken));
        let mut m = Model {
            store,
            disk,
            owner: Owner::default(),
            committed: BTreeSet::new(),
            replies: BTreeMap::new(),
            acknowledged: BTreeMap::new(),
            bucket: BTreeMap::new(),
            valid: true,
            owner_lost: false,
            store_lost: false,
            silent: false,
            sealed: false,
            broken,
            out: Outcome::default(),
        };
        let mut events = Vec::new();
        let mut schedule = |at, event| events.push((at, rng.next_u64(), event));
        // Delayed bucket requests have already been sent: some can still land
        // after the owner dies. They preserve the uploader's segment order.
        for n in 1..=count {
            schedule(n * 50, Event::Send(n));
        }
        for n in 1..=count {
            let receive = n * 50 + 1 + rng.below(35);
            events.push((receive, rng.next_u64(), Event::Receive(n)));
            events.push((receive + 1 + rng.below(35), rng.next_u64(), Event::Reply(n)));
            let upload = n * 50 + if seed.is_multiple_of(3) { 40 } else { 300 };
            events.push((upload, rng.next_u64(), Event::Upload(n)));
        }
        events.push((lapse, rng.next_u64(), Event::Lapse));
        events.push((take, rng.next_u64(), Event::Take));
        events.push((take + 1, rng.next_u64(), Event::LateAppend));
        // Restart after writes have been answered, before sealing. Disk-failure
        // cases also recover; the owner remains strict after the error.
        if matches!(case, Case::Restart | Case::DiskFailure) {
            events.push((lapse + 1, 0, Event::Restart));
        }
        if matches!(case, Case::Replaced | Case::BothLost) {
            events.push((lapse + 1, 0, Event::Replace));
        }
        if case == Case::Silent {
            events.push((take + 100, 0, Event::Return));
        }
        events.sort_by_key(|(at, tie, _)| (*at, *tie));
        let mut time = 0;
        for (now, _, event) in events {
            sleep(Duration::from_millis(now - time)).await;
            time = now;
            match event {
                Event::Send(n) if m.valid => {
                    m.committed.insert(n);
                    if broken == Broken::AckBeforeAnswer {
                        m.acknowledge(n, now);
                    }
                }
                Event::Receive(n) if m.committed.contains(&n) && !m.silent => {
                    // The replaced disk belongs to another identity; old calls
                    // cannot be mistaken for appends to the fresh store.
                    if case == Case::DiskFailure && n == 2 {
                        m.disk.fail(2, rng.chance(50));
                    }
                    let request = wire(Message::Append {
                        store: ID,
                        append: append(n),
                    });
                    let Message::Append { store, append } = request else {
                        unreachable!()
                    };
                    let reply = match m.store.append(store, append) {
                        Ok(Answer::Held) => {
                            assert!(matches!(
                                wire(Message::Held { store: ID }),
                                Message::Held { .. }
                            ));
                            WitnessReply::Held
                        }
                        Ok(Answer::NoRoom) => {
                            m.out.no_room = true;
                            assert!(matches!(
                                wire(Message::NoRoom { store: ID }),
                                Message::NoRoom { .. }
                            ));
                            WitnessReply::NoRoom
                        }
                        Err(Error::Disk | Error::Poisoned) => {
                            m.out.disk_failed = true;
                            WitnessReply::Failed
                        }
                        Err(Error::Sealed | Error::Gap | Error::WrongStore | Error::Conflict) => {
                            WitnessReply::Failed
                        }
                        Err(e) => panic!("unexpected append error: {e:?}"),
                    };
                    m.replies.insert(n, reply);
                }
                Event::Reply(n) => {
                    m.acknowledge(n, now);
                }
                Event::Upload(n) if m.committed.contains(&n) => {
                    // Both lost: pending writes can disappear with their hosts.
                    if !(m.owner_lost && m.store_lost) && m.upload(&append(n)) {
                        let message = wire(Message::Landed {
                            store: ID,
                            actor: ACTOR.into(),
                            generation: 1,
                            head: position(n),
                        });
                        let Message::Landed {
                            store,
                            actor,
                            generation,
                            head,
                        } = message
                        else {
                            unreachable!()
                        };
                        let _ = m.store.landed(store, &actor, generation, head);
                        if m.valid {
                            m.acknowledge(n, now);
                        }
                    }
                }
                Event::Lapse => {
                    m.valid = false;
                    // In Replaced, the owner remains alive and drains: loss of
                    // the store alone cannot erase the acknowledged bytes.
                    m.owner_lost = case != Case::Replaced;
                    if case == Case::Silent {
                        m.silent = true;
                    }
                }
                Event::Restart => {
                    m.disk.crash();
                    m.store = Store::open(m.disk.clone(), OTHER_ID, capacity).unwrap();
                    assert_eq!(m.store.id(), ID);
                    m.store.mutate(store_mutation(broken));
                }
                Event::Replace => {
                    m.store_lost = true;
                    m.disk = MemoryDisk::default();
                    m.store = Store::open(m.disk.clone(), OTHER_ID, capacity).unwrap();
                    m.store.mutate(store_mutation(broken));
                }
                Event::Take => {
                    m.take();
                }
                Event::LateAppend if m.sealed => {
                    let head = position(count);
                    let a = Append {
                        parent: head,
                        ..append(count + 1)
                    };
                    match m.store.append(ID, a) {
                        Ok(Answer::Held) => {
                            m.out.violation.get_or_insert("append accepted after seal");
                        }
                        Err(Error::Sealed | Error::WrongStore) => {
                            m.out.late_refused = true;
                        }
                        Err(Error::Gap) | Ok(Answer::NoRoom) => {}
                        result => panic!("unexpected late append: {result:?}"),
                    }
                    assert_eq!(
                        m.owner.decide(
                            WitnessReply::Held,
                            Duration::ZERO,
                            m.valid,
                            Backlog {
                                bytes: 8,
                                oldest_age: Duration::ZERO
                            },
                            false
                        ),
                        Decision::Invalid
                    );
                }
                Event::Return => {
                    m.silent = false;
                    m.take();
                }
                _ => {}
            }
        }
        if case == Case::BothLost {
            assert!(m.owner_lost && m.store_lost);
            m.out.loss_accepted = true;
            m.verify(true);
        } else if case == Case::Replaced {
            // The identity mismatch still blocks takeover even when the
            // surviving owner's drain has reached the bucket.
            for (n, bytes) in &m.acknowledged {
                assert_eq!(m.bucket.get(n), Some(bytes));
            }
            if broken != Broken::WrongStoreEmpty {
                assert!(!m.out.served);
            }
        } else if !m.out.served {
            m.take();
        }
        m.out.acknowledged = m.acknowledged.len();
        m.out
    })
}

#[test]
fn acknowledged_bytes_survive_the_next_verified_hold() {
    let count = seeds();
    assert!(count >= CASES.len() as u64);
    let mut cases = BTreeSet::new();
    let mut acknowledged = 0;
    let (
        mut served,
        mut waited,
        mut no_room,
        mut disk_failed,
        mut late_refused,
        mut invalid_reply,
        mut accepted_loss,
    ) = (0, 0, 0, 0, 0, 0, 0);
    for seed in 0..count {
        let out = simulate(seed, Broken::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        cases.insert(CASES[seed as usize % CASES.len()]);
        acknowledged += out.acknowledged;
        served += usize::from(out.served);
        waited += usize::from(out.waited);
        no_room += usize::from(out.no_room);
        disk_failed += usize::from(out.disk_failed);
        late_refused += usize::from(out.late_refused);
        invalid_reply += usize::from(out.invalid_reply);
        accepted_loss += usize::from(out.loss_accepted);
    }
    assert_eq!(cases.len(), CASES.len());
    assert!(
        acknowledged > 0
            && served > 0
            && waited > 0
            && no_room > 0
            && disk_failed > 0
            && late_refused > 0
            && invalid_reply > 0
            && accepted_loss > 0
    );
    eprintln!(
        "safe: {count} seeds, {acknowledged} acknowledgements; served {served}, waited {waited}, no room {no_room}, disk failures {disk_failed}, late appends fenced {late_refused}, invalid replies {invalid_reply}, explicit double-loss acceptance {accepted_loss}"
    );
}

fn caught(broken: Broken, expected: &'static str) {
    let mut first = None;
    let mut count = 0;
    for seed in 0..seeds() {
        let out = simulate(seed, broken);
        if out.violation == Some(expected) {
            first.get_or_insert(seed);
            count += 1;
        }
    }
    assert!(count > 0, "{broken:?} was never caught");
    eprintln!(
        "{broken:?}: {count}/{} seeds caught, first seed {}: {expected}",
        seeds(),
        first.unwrap()
    );
}
#[test]
fn acknowledgement_before_answer_is_caught() {
    caught(
        Broken::AckBeforeAnswer,
        "acknowledgement before witness answer",
    );
}
#[test]
fn append_after_seal_is_caught() {
    caught(Broken::AppendAfterSeal, "append accepted after seal");
}
#[test]
fn restore_before_uploading_tail_is_caught() {
    caught(
        Broken::RestoreBeforeTail,
        "verified hold served without acknowledged tail",
    );
}
#[test]
fn held_before_fsync_is_caught() {
    caught(
        Broken::HeldBeforeSync,
        "held acknowledgement without fsynced bytes",
    );
}
#[test]
fn another_store_empty_answer_is_caught() {
    caught(
        Broken::WrongStoreEmpty,
        "empty tail accepted from another store id",
    );
}

// ---------------------------------------------------------------------
// The real `Owners`.
// ---------------------------------------------------------------------

use std::cell::Cell;
use std::sync::{Arc, Mutex};
use wasmkeep_cluster::hold_cell::{self, Peers};
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::node_lease::{
    Hold, NodeLeaseObject, NodeState, OwnerRecord, Owners, OwnersFault, Released,
};
use wasmkeep_cluster::recorded_head as rh;

const KEY: &str = "owners/tenant/app/counter/a";
const EPOCH_MS: u64 = 1_000_000;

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

/// An in-process bucket for records and node leases: each request takes
/// 0..10 ms of madsim time.
#[derive(Clone)]
struct Mem {
    objects: Objects,
    rng: Arc<Mutex<Rng>>,
}
impl Mem {
    fn new(seed: u64) -> Self {
        Self {
            objects: Arc::default(),
            rng: Arc::new(Mutex::new(Rng::new(seed ^ 0x0346))),
        }
    }
    async fn pause(&self) {
        let ms = self.rng.lock().unwrap().below(10);
        sleep(Duration::from_millis(ms)).await;
    }
    fn put(&self, key: &str, body: Vec<u8>) -> Version {
        let mut o = self.objects.lock().unwrap();
        let v = o.values().map(|(_, v)| *v).max().unwrap_or(0) + 1;
        o.insert(key.to_owned(), (body, v));
        Version(v.to_string())
    }
    fn record(&self) -> Option<OwnerRecord> {
        self.objects
            .lock()
            .unwrap()
            .get(KEY)
            .map(|(b, _)| OwnerRecord::decode(b).expect("every record written decodes"))
    }
    /// `node`'s process is replaced (a restart under a new instance): every
    /// record naming its old instance is free at once.
    fn restarted(&self, node: &str, instance: &str) {
        let body = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: SimClock.now_ms(),
        }
        .encode();
        self.put(&format!("nodes/{node}"), body);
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OwnersCase {
    /// The owner stops; two takers in a row stop between their
    /// acquisition and their upload; a third resolves.
    TakersStop,
    /// The owner's hold ends with a backlog on the witness (its uploads
    /// failed), and its release is written later.
    ReleaseWithBacklog,
    /// The owner's hold ends drained, and it releases cleanly.
    ReleaseDrained,
    /// The same process acquires its own actor again.
    SameProcess,
}
const OWNERS_CASES: [OwnersCase; 4] = [
    OwnersCase::TakersStop,
    OwnersCase::ReleaseWithBacklog,
    OwnersCase::ReleaseDrained,
    OwnersCase::SameProcess,
];

#[derive(Debug, Default)]
struct OwnersOutcome {
    violation: Option<&'static str>,
    /// A record lost its pointer while acknowledged writes were missing
    /// from the bucket (reported apart: the mutation must be caught by the
    /// served state).
    pointer_dropped: bool,
    acknowledged: usize,
    above_bucket: usize,
    resolved: usize,
    stopped_takers: usize,
    tails_released: usize,
}

struct World {
    mem: Mem,
    store: Store<MemoryDisk>,
    bucket: BTreeMap<u64, Vec<u8>>,
    acknowledged: BTreeMap<u64, Vec<u8>>,
    out: OwnersOutcome,
}
impl World {
    fn head(&self) -> Position {
        position(self.bucket.last_key_value().map_or(0, |(n, _)| *n))
    }
    fn upload(&mut self, a: &Append) -> bool {
        if let Some(bytes) = self.bucket.get(&a.segment.txid) {
            assert_eq!(bytes, &a.bytes, "same bytes under the same key");
            return true;
        }
        if self.head() != a.parent {
            return false;
        }
        self.bucket.insert(a.segment.txid, a.bytes.clone());
        true
    }
    fn missing(&self) -> bool {
        self.acknowledged
            .keys()
            .any(|n| !self.bucket.contains_key(n))
    }
    /// After every write of the record: while acknowledged writes are
    /// missing from the bucket, it names the witness or keeps the tail.
    fn check_record(&mut self) {
        if self.missing() && !self.mem.record().is_some_and(|r| r.carries()) {
            self.out.pointer_dropped = true;
        }
    }
    fn serve(&mut self) {
        if self.missing() {
            self.out
                .violation
                .get_or_insert("verified hold served without acknowledged tail");
        }
    }
    /// What a hold does before it restores (ADR 0046, rule 2): with a tail,
    /// seal that store at the tail's generation, upload what it returns
    /// above the bucket's head, tell it they landed, mark the hold
    /// resolved. `upload_all`: false stops after the seal (the gap of the
    /// amendment). Returns whether it resolved, or had nothing to resolve.
    fn resolve(&mut self, cell: &Mutex<Option<Hold>>, upload_all: bool) -> bool {
        let tail = cell
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|h| h.head.peers.tail);
        let Some(tail) = tail else {
            return true;
        };
        let store = StoreId(tail.store.0);
        let entries = match self.store.seal(store, ACTOR, tail.generation, self.head()) {
            Ok(entries) => entries,
            Err(e) => panic!("seal refused: {e:?}"),
        };
        if !upload_all {
            return false;
        }
        for a in entries {
            if !self.upload(&a) {
                self.out
                    .violation
                    .get_or_insert("sealed tail is not a contiguous chain");
                return false;
            }
            self.store
                .landed(store, ACTOR, tail.generation, a.segment)
                .unwrap();
        }
        hold_cell::resolved(cell, || true).unwrap();
        self.out.resolved += 1;
        true
    }
}

fn owners(mem: &Mem, node: &str, instance: &str, fault: OwnersFault) -> Owners<Mem, SimClock> {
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
    o.set_witness_format(true);
    o
}

fn witness_ref() -> rh::Witness {
    rh::Witness {
        node: rh::NodeName::new("w").unwrap(),
        store: rh::StoreId(ID.0),
    }
}

async fn acquire(o: &Owners<Mem, SimClock>, world: &mut World) -> Hold {
    let hold = o
        .acquire(KEY, || true, async || Ok(1))
        .await
        .expect("the record is free");
    world.check_record();
    hold
}

fn owners_simulate(seed: u64, fault: OwnersFault) -> OwnersOutcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let case = OWNERS_CASES[seed as usize % OWNERS_CASES.len()];
        let mut rng = Rng::new(seed ^ 0x3046);
        let mem = Mem::new(seed);
        let disk = MemoryDisk::default();
        let mut world = World {
            mem: mem.clone(),
            store: Store::open(disk, ID, STORE_BYTES).unwrap(),
            bucket: BTreeMap::new(),
            acknowledged: BTreeMap::new(),
            out: OwnersOutcome::default(),
        };
        let a = owners(&mem, "a", "i1", fault);

        // The owner's tenure: acquired at generation 1, then naming its
        // witness (a stand-in for the acquisition that will pick one).
        let mut hold = acquire(&a, &mut world).await;
        assert_eq!(hold.generation, 1);
        assert_eq!(hold.head.peers, Peers::default());
        let named = OwnerRecord {
            recorded: Some(rh::RecordedHead {
                witness: Some(witness_ref()),
                ..mem.record().unwrap().recorded.unwrap()
            }),
            ..mem.record().unwrap()
        };
        hold.version = mem
            .replace(KEY, named.encode(), &hold.version)
            .await
            .unwrap();
        hold.head.peers.witness = Some(witness_ref());
        let cell = Mutex::new(Some(hold));

        // Writes: each appended to the witness, acknowledged at its answer;
        // uploads in order, some of them before the hold ends.
        let count = 2 + rng.below(8);
        let uploaded = match case {
            OwnersCase::ReleaseDrained => count,
            OwnersCase::ReleaseWithBacklog => rng.below(count),
            _ => rng.below(count + 1),
        };
        for n in 1..=count {
            sleep(Duration::from_millis(1 + rng.below(5))).await;
            let reply = match world.store.append(ID, append(n)) {
                Ok(Answer::Held) => WitnessReply::Held,
                other => panic!("append {n}: {other:?}"),
            };
            let decision = Owner::default().decide(
                reply,
                Duration::from_millis(1),
                true,
                Backlog {
                    bytes: 8 * n as usize,
                    oldest_age: Duration::ZERO,
                },
                false,
            );
            assert_eq!(decision, Decision::PeerHeld);
            hold_cell::acknowledge(&cell, || true, None).unwrap();
            world.acknowledged.insert(n, append(n).bytes);
        }
        for n in 1..=uploaded {
            assert!(world.upload(&append(n)));
            world.store.landed(ID, ACTOR, 1, position(n)).unwrap();
        }
        world.out.acknowledged = world.acknowledged.len();
        world.out.above_bucket = (count - uploaded) as usize;
        // Some of the owner's uploads were already sent: they land later,
        // at any point of what follows.
        let mut late: Vec<u64> = ((uploaded + 1)..=count)
            .take(rng.below(count - uploaded + 1) as usize)
            .collect();
        late.reverse();
        let mut land_late = |world: &mut World, rng: &mut Rng| {
            if rng.chance(50)
                && let Some(n) = late.pop()
            {
                assert!(world.upload(&append(n)));
            }
        };

        match case {
            OwnersCase::TakersStop => {
                // The owner stops: no release.
                drop(hold_cell::end(&cell));
                mem.restarted("a", "i9");
                land_late(&mut world, &mut rng);
                // Two takers stop between their acquisition and their
                // upload, one of them perhaps after its seal.
                for (node, instance) in [("b", "j1"), ("c", "k1")] {
                    let t = owners(&mem, node, instance, fault);
                    let held = acquire(&t, &mut world).await;
                    let cell = Mutex::new(Some(held));
                    if rng.chance(50) {
                        world.resolve(&cell, false);
                    }
                    drop(hold_cell::end(&cell));
                    mem.restarted(node, &format!("{instance}-again"));
                    world.out.stopped_takers += 1;
                    land_late(&mut world, &mut rng);
                }
                let t = owners(&mem, "d", "l1", fault);
                let held = acquire(&t, &mut world).await;
                let cell = Mutex::new(Some(held));
                if world.resolve(&cell, true) {
                    world.serve();
                }
                let held = hold_cell::end(&cell).unwrap();
                assert_eq!(t.release(&held).await, Released::Released);
                world.check_record();
                assert!(
                    !mem.record().unwrap().carries() || fault != OwnersFault::None,
                    "a resolved hold releases neither field"
                );
            }
            OwnersCase::ReleaseWithBacklog | OwnersCase::ReleaseDrained => {
                if case == OwnersCase::ReleaseDrained {
                    hold_cell::drained(&cell).unwrap();
                }
                let ended = hold_cell::end(&cell).unwrap();
                land_late(&mut world, &mut rng);
                // Written later (ADR 0020: no release while invalid).
                sleep(Duration::from_millis(rng.below(20))).await;
                assert_eq!(a.release(&ended).await, Released::Released);
                world.check_record();
                let released = mem.record().unwrap();
                assert_eq!(released.holder, None);
                assert_eq!(released.witness(), None);
                match case {
                    OwnersCase::ReleaseDrained => assert!(!released.carries()),
                    _ => {
                        let tail = released.tail().expect("a backlog keeps a tail");
                        assert_eq!((tail.generation, tail.node.as_str()), (1, "w"));
                        world.out.tails_released += 1;
                    }
                }
                land_late(&mut world, &mut rng);
                let t = owners(&mem, "b", "j1", fault);
                let held = acquire(&t, &mut world).await;
                let cell = Mutex::new(Some(held));
                if world.resolve(&cell, true) {
                    world.serve();
                }
            }
            OwnersCase::SameProcess => {
                // The hold ended unreleased (its upload failed); the same
                // process acquires its actor again.
                drop(hold_cell::end(&cell));
                land_late(&mut world, &mut rng);
                let held = acquire(&a, &mut world).await;
                assert_eq!(held.generation, 2);
                assert_eq!(held.previous, None);
                let cell = Mutex::new(Some(held));
                if world.resolve(&cell, true) {
                    world.serve();
                }
            }
        }
        world.out
    })
}

#[test]
fn the_real_owners_never_lose_a_pointer_to_acknowledged_writes() {
    let count = seeds();
    let mut cases = BTreeSet::new();
    let (mut acknowledged, mut above, mut resolved, mut stopped, mut tails) = (0, 0, 0, 0, 0);
    for seed in 0..count {
        let out = owners_simulate(seed, OwnersFault::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        assert!(!out.pointer_dropped, "seed {seed}: {out:?}");
        cases.insert(OWNERS_CASES[seed as usize % OWNERS_CASES.len()]);
        acknowledged += out.acknowledged;
        above += out.above_bucket;
        resolved += out.resolved;
        stopped += out.stopped_takers;
        tails += out.tails_released;
    }
    assert_eq!(cases.len(), OWNERS_CASES.len());
    assert!(acknowledged > 0 && above > 0 && resolved > 0 && stopped > 0 && tails > 0);
    eprintln!(
        "owners: {count} seeds, {acknowledged} acknowledgements, {above} above the bucket when the hold ended; {resolved} tails resolved, {stopped} takers stopped before their upload, {tails} releases kept a tail"
    );
}

#[test]
fn an_acquisition_that_does_not_copy_the_tail_is_caught() {
    let expected = "verified hold served without acknowledged tail";
    let mut first = None;
    let mut count = 0;
    for seed in 0..seeds() {
        let out = owners_simulate(seed, OwnersFault::AcquireDropsTail);
        if out.violation == Some(expected) {
            first.get_or_insert(seed);
            count += 1;
        }
    }
    assert!(count > 0, "AcquireDropsTail was never caught");
    eprintln!(
        "AcquireDropsTail: {count}/{} seeds caught, first seed {}: {expected}",
        seeds(),
        first.unwrap()
    );
}

// ---------------------------------------------------------------------
// The owner's side: the real backlog rules.
// ---------------------------------------------------------------------

use wasmkeep_cluster::backlog::{Fault, Queue};
use wasmkeep_cluster::witness as cw;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PeerCase {
    /// The hold flushes its backlog and releases (a clean release, a
    /// drain's hand-over, a move, a clean stop).
    CleanRelease,
    /// The hold parks: it flushes first; one that cannot flush is given up
    /// and released later instead.
    Park,
    /// The bucket stalls, the lease runs out, or an upload fails: the hold
    /// ends with its backlog, and its release is written later.
    Failed,
    /// The hold ends with its backlog and the same process acquires its
    /// actor again.
    SameProcess,
    /// An upload fails after its write was acknowledged on the witness.
    FailedUploadAfterAck,
}
const PEER_CASES: [PeerCase; 5] = [
    PeerCase::CleanRelease,
    PeerCase::Park,
    PeerCase::Failed,
    PeerCase::SameProcess,
    PeerCase::FailedUploadAfterAck,
];

const COMPLETE_WITH_BACKLOG: &str =
    "a release named neither the witness nor a tail with acknowledged writes above the bucket";
const FROZE_LESS: &str = "a release froze less than was acknowledged";
const SERVED_SHORT: &str = "verified hold served without acknowledged tail";

#[derive(Debug, Default)]
struct PeerOutcome {
    violation: Option<&'static str>,
    acknowledged_on_witness: usize,
    acknowledged_at_landing: usize,
    waited_at_bound: usize,
    no_room: usize,
    level_ended: usize,
    invalid: usize,
    upload_failed: usize,
    above_bucket_at_end: usize,
    clean_releases: usize,
    tails_released: usize,
    resolved: usize,
}

fn known(txid: u64) -> rh::Position {
    rh::Position::Known {
        generation: 1,
        txid,
        checksum: txid * 7,
    }
}

/// One tenure with a witness, on the real backlog rules, `Owners` and
/// hold cell: writes appended to the real store and acknowledged at its
/// answer, uploads in order, then one end of the hold, then the next
/// verified hold.
fn peer_simulate(seed: u64, fault: Fault) -> PeerOutcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let case = PEER_CASES[seed as usize % PEER_CASES.len()];
        let mut rng = Rng::new(seed ^ 0x5046);
        let mem = Mem::new(seed);
        // A small store on some seeds: "no room" answered for real.
        let capacity = if rng.chance(25) { 24 } else { STORE_BYTES };
        let mut world = World {
            mem: mem.clone(),
            store: Store::open(MemoryDisk::default(), ID, capacity).unwrap(),
            bucket: BTreeMap::new(),
            acknowledged: BTreeMap::new(),
            out: OwnersOutcome::default(),
        };
        let mut out = PeerOutcome::default();
        let a = owners(&mem, "a", "i1", OwnersFault::None);
        let mut hold = acquire(&a, &mut world).await;
        let named = OwnerRecord {
            recorded: Some(rh::RecordedHead {
                witness: Some(witness_ref()),
                ..mem.record().unwrap().recorded.unwrap()
            }),
            ..mem.record().unwrap()
        };
        hold.version = mem
            .replace(KEY, named.encode(), &hold.version)
            .await
            .unwrap();
        hold.head.peers.witness = Some(witness_ref());
        let cell = Mutex::new(Some(hold));
        hold_cell::verify(&cell, || true, rh::Position::Empty).unwrap();
        let mut queue: Queue<()> = Queue::new().with_fault(fault);
        queue.drained_if_empty(&cell);

        let valid = Cell::new(true);
        let count = 2 + rng.below(10);
        // What each segment counts for in the backlog: on some seeds a
        // megabyte, so the 4 MiB bound is met.
        let weight = if rng.chance(30) { 1 << 20 } else { 8 };
        // Where the bucket stops answering (the hold then ends with what
        // is left), and the upload that fails.
        let stall_at = match case {
            PeerCase::CleanRelease | PeerCase::FailedUploadAfterAck => u64::MAX,
            PeerCase::Park if rng.chance(50) => u64::MAX,
            _ => rng.below(count + 1),
        };
        let lapse_at = (case == PeerCase::Failed && rng.chance(40)).then(|| 1 + rng.below(count));
        let mut fail_next_upload = false;
        let mut uploaded = 0u64;
        let mut last_acknowledged = 0u64;

        // One upload of the oldest segment, unless the bucket stalls.
        let upload = |world: &mut World,
                      queue: &mut Queue<()>,
                      out: &mut PeerOutcome,
                      fail: &mut bool,
                      uploaded: &mut u64,
                      valid: bool|
         -> bool {
            let Some((txid, ())) = queue.front().map(|(t, p)| (t, *p)) else {
                return false;
            };
            if queue.stopped().is_some() || *uploaded >= stall_at {
                return false;
            }
            if *fail {
                *fail = false;
                queue.stop("an upload failed");
                out.upload_failed += 1;
                return false;
            }
            assert!(world.upload(&append(txid)), "uploads are in order");
            *uploaded += 1;
            match queue.landed(&cell, || valid, txid) {
                Some(Ok(l)) => {
                    if l.acknowledged {
                        out.acknowledged_at_landing += 1;
                    }
                }
                Some(Err(_)) => queue.stop("landed after the lease ran out"),
                None => panic!("landed out of order"),
            }
            // The witness is told; it may hold nothing of a tenure it
            // answered no room for.
            let _ = world.store.landed(ID, ACTOR, 1, position(txid));
            true
        };

        'writes: for n in 1..=count {
            sleep(Duration::from_millis(rng.below(800))).await;
            if queue.stopped().is_some() {
                break;
            }
            if lapse_at == Some(n) {
                valid.set(false);
            }
            let now = SimClock.now_ms();
            queue.push(n, known(n), weight, now, ());
            let ended = queue.level_ended();
            let (reply, elapsed) = if ended {
                (cw::WitnessReply::Pending, Duration::ZERO)
            } else {
                match rng.below(20) {
                    // No answer within a second: the witness may or may
                    // not hold it.
                    0 => {
                        if rng.chance(50) {
                            let _ = world.store.append(ID, append(n));
                        }
                        (cw::WitnessReply::Pending, Duration::from_millis(1_001))
                    }
                    1 => (cw::WitnessReply::Failed, Duration::from_millis(3)),
                    _ => {
                        let ms = Duration::from_millis(rng.below(50));
                        match world.store.append(ID, append(n)) {
                            Ok(Answer::Held) => (cw::WitnessReply::Held, ms),
                            Ok(Answer::NoRoom) => {
                                out.no_room += 1;
                                (cw::WitnessReply::NoRoom, ms)
                            }
                            Err(_) => (cw::WitnessReply::Failed, ms),
                        }
                    }
                }
            };
            sleep(elapsed.min(Duration::from_millis(1_001))).await;
            let now = SimClock.now_ms();
            let mut decision = queue.answered(&cell, || valid.get(), n, reply, elapsed, now);
            if queue.level_ended() && !ended {
                out.level_ended += 1;
            }
            let mut waited = false;
            loop {
                match decision {
                    cw::Decision::PeerHeld => {
                        out.acknowledged_on_witness += 1;
                        break;
                    }
                    cw::Decision::Bucket => break,
                    cw::Decision::Invalid => {
                        out.invalid += 1;
                        break 'writes;
                    }
                    cw::Decision::Wait => {
                        if reply == cw::WitnessReply::Held && !waited {
                            out.waited_at_bound += 1;
                        }
                        waited = true;
                        // The write waits for an upload.
                        sleep(Duration::from_millis(1 + rng.below(30))).await;
                        if !upload(
                            &mut world,
                            &mut queue,
                            &mut out,
                            &mut fail_next_upload,
                            &mut uploaded,
                            valid.get(),
                        ) {
                            // The bucket stalls or failed: the write is
                            // never acknowledged, and the hold ends.
                            break 'writes;
                        }
                        let now = SimClock.now_ms();
                        decision = queue.recheck(&cell, || valid.get(), n, now);
                    }
                }
            }
            if matches!(decision, cw::Decision::PeerHeld | cw::Decision::Bucket) {
                world.acknowledged.insert(n, append(n).bytes);
                last_acknowledged = n;
                if case == PeerCase::FailedUploadAfterAck && !queue.is_empty() {
                    fail_next_upload = true;
                }
            }
            // Uploads behind the writes.
            for _ in 0..rng.below(3) {
                upload(
                    &mut world,
                    &mut queue,
                    &mut out,
                    &mut fail_next_upload,
                    &mut uploaded,
                    valid.get(),
                );
            }
        }

        // A clean end, and a park that can, flush first.
        let flushes = matches!(case, PeerCase::CleanRelease | PeerCase::Park);
        if flushes {
            while upload(
                &mut world,
                &mut queue,
                &mut out,
                &mut fail_next_upload,
                &mut uploaded,
                valid.get(),
            ) {}
        }
        let flushed = queue.is_empty() && queue.stopped().is_none();
        out.above_bucket_at_end = world
            .acknowledged
            .keys()
            .filter(|n| !world.bucket.contains_key(n))
            .count();

        // After every release written: what it names, and what it froze.
        let check = |world: &World, out: &mut PeerOutcome| {
            let record = mem.record().unwrap();
            if record.holder.is_some() {
                return;
            }
            if !record.carries() && world.missing() {
                out.violation.get_or_insert(COMPLETE_WITH_BACKLOG);
            }
            if let Some(h) = &record.recorded
                && h.completeness == rh::Completeness::Complete
            {
                let frozen = match h.head {
                    rh::Position::Known { txid, .. } => txid,
                    _ => 0,
                };
                if frozen < last_acknowledged {
                    out.violation.get_or_insert(FROZE_LESS);
                }
            }
        };

        let other;
        let taker = match case {
            PeerCase::SameProcess => {
                drop(hold_cell::end(&cell));
                &a
            }
            _ => {
                let ended = hold_cell::end(&cell).unwrap();
                if !flushes || !flushed {
                    // No release while invalid (ADR 0020): written later.
                    sleep(Duration::from_millis(rng.below(50))).await;
                }
                assert_eq!(a.release(&ended).await, Released::Released);
                check(&world, &mut out);
                let released = mem.record().unwrap();
                if released.carries() {
                    out.tails_released += 1;
                } else {
                    out.clean_releases += 1;
                }
                other = owners(&mem, "b", "j1", OwnersFault::None);
                &other
            }
        };
        let held = acquire(taker, &mut world).await;
        let cell = Mutex::new(Some(held));
        if world.resolve(&cell, true) {
            if world.out.resolved > 0 {
                out.resolved += 1;
            }
            if world.missing() {
                out.violation.get_or_insert(SERVED_SHORT);
            }
        }
        if let Some(v) = world.out.violation {
            out.violation.get_or_insert(v);
        }
        out
    })
}

#[test]
fn every_end_of_a_hold_with_a_witness_keeps_what_was_acknowledged() {
    let count = seeds();
    let mut cases = BTreeSet::new();
    let mut total = PeerOutcome::default();
    for seed in 0..count {
        let out = peer_simulate(seed, Fault::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        cases.insert(PEER_CASES[seed as usize % PEER_CASES.len()]);
        total.acknowledged_on_witness += out.acknowledged_on_witness;
        total.acknowledged_at_landing += out.acknowledged_at_landing;
        total.waited_at_bound += out.waited_at_bound;
        total.no_room += out.no_room;
        total.level_ended += out.level_ended;
        total.invalid += out.invalid;
        total.upload_failed += out.upload_failed;
        total.above_bucket_at_end += out.above_bucket_at_end;
        total.clean_releases += out.clean_releases;
        total.tails_released += out.tails_released;
        total.resolved += out.resolved;
    }
    assert_eq!(cases.len(), PEER_CASES.len());
    assert!(total.acknowledged_on_witness > 0);
    assert!(total.acknowledged_at_landing > 0);
    assert!(total.above_bucket_at_end > 0);
    assert!(total.clean_releases > 0 && total.tails_released > 0);
    assert!(total.upload_failed > 0 && total.resolved > 0);
    assert!(total.waited_at_bound > 0 && total.no_room > 0 && total.level_ended > 0);
    eprintln!("owner's side: {count} seeds, {total:?}");
}

fn peer_caught(fault: Fault, expected: &'static str) {
    let mut first = None;
    let mut count = 0;
    for seed in 0..seeds() {
        if peer_simulate(seed, fault).violation == Some(expected) {
            first.get_or_insert(seed);
            count += 1;
        }
    }
    assert!(count > 0, "{fault:?} was never caught");
    eprintln!(
        "{fault:?}: {count}/{} seeds caught, first seed {}: {expected}",
        seeds(),
        first.unwrap()
    );
}

#[test]
fn a_complete_release_with_a_backlog_is_caught() {
    peer_caught(Fault::CompleteWithBacklog, COMPLETE_WITH_BACKLOG);
}

#[test]
fn a_head_advanced_at_landing_only_is_caught() {
    peer_caught(Fault::HeadAtLanding, FROZE_LESS);
}
