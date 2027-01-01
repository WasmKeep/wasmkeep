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
//! process acquiring its own actor again. The owner's tenure names its
//! witness by the real choice and acquisition. A hold whose record carries
//! a tail seals the named store at the tail's generation, uploads what it
//! returns and only then serves; every other hold serves the bucket.
//!
//! The third part ([`peer_simulate`]) is the owner's side on the real
//! backlog rules. The fourth ([`take_simulate`]) is the takeover on the
//! real `wasmkeep_cluster::takeover`: the witness as the taker, two takers
//! at once, the old owner's late uploads landing beside the taker's, a
//! store silent then back, the loss accepted by the operator's write, a
//! taker stopped half-way through its uploads, a tail covered by a later
//! generation (rule 6), and a parked hold woken by its own process.
//!
//! The fifth part ([`rewrite_simulate`]) is the holder's second write of
//! its record and a level that comes back, on the real `Owners`, hold
//! cell, backlog and store: the rewrite racing a takeover and a seal, the
//! owner stopped on each side of the record write, a reader holding the
//! record of before, an answer lost and a release during and beside the
//! attempt, a
//! resume with calls of before it arriving after, a tail resolved and
//! dropped, and witnesses that flap. Its record bucket has versions that
//! are a function of the bytes and lets a write land late; its listings
//! can be behind the bucket; a taker proves the head its record carries
//! with the real `local_heads::prove`.
//!
//! The sixth ([`tail_simulate`]) is an owner that lives without its witness.
//! The seventh (`support/witness_older.rs`) is a witness whose disk is put back
//! from an older copy, found out by its beat.
//!
//! All mutants run the same seed range as the safe implementation.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/witness_older.rs"]
mod older;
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
    wasmkeep_sim::seeds()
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
                        Err(Error::Disk(_) | Error::Poisoned) => {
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
use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::node_lease::{
    Hold, Naming, NodeLeaseObject, NodeState, OwnerRecord, Owners, OwnersFault, Released,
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

    fn steady_ms(&self) -> u64 {
        self.now_ms()
    }
}

/// Key -> (body, version). The version is a function of the body alone,
/// as an entity tag can be: the same bytes written again have the version
/// they had before.
type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;

/// The version of `body`: FNV-1a over its bytes.
fn etag(body: &[u8]) -> u64 {
    body.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// How the bucket treats the next conditional replace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Delivery {
    /// Applied and answered.
    #[default]
    Prompt,
    /// Applied and answered, and a copy of the same request (the client's
    /// first try, which its retry overtook) is still in flight.
    Twin,
    /// Applied; the answer is lost.
    ReplyLost,
    /// Not applied when the client gives up on it: still in flight.
    Abandoned,
}

/// A replace still in flight: it is judged when it lands.
#[derive(Debug, Clone)]
struct InFlight {
    key: String,
    body: Vec<u8>,
    expected: u64,
}

/// An in-process bucket for records and node leases: each request takes
/// 0..10 ms of madsim time. A conditional write is judged on the version
/// of the object when it lands, and a version is a function of the bytes
/// ([`etag`]). A replace may leave a copy in flight ([`Delivery`]), which
/// lands when the schedule says so ([`Mem::land_late`]) or never.
#[derive(Clone)]
struct Mem {
    objects: Objects,
    rng: Arc<Mutex<Rng>>,
    next: Arc<Mutex<Delivery>>,
    in_flight: Arc<Mutex<Vec<InFlight>>>,
    stall: Arc<Mutex<Option<(String, u64)>>>,
    /// The next replace takes this much longer to be judged (ms).
    slow: Arc<Mutex<u64>>,
    /// Replaces being sent now, and whether two ever were at once.
    sending: Arc<Mutex<(u32, bool)>>,
}
impl Mem {
    fn new(seed: u64) -> Self {
        Self {
            objects: Arc::default(),
            rng: Arc::new(Mutex::new(Rng::new(seed ^ 0x0346))),
            next: Arc::default(),
            in_flight: Arc::default(),
            stall: Arc::default(),
            slow: Arc::default(),
            sending: Arc::default(),
        }
    }
    async fn pause(&self) {
        let ms = self.rng.lock().unwrap().below(10);
        sleep(Duration::from_millis(ms)).await;
    }
    fn put(&self, key: &str, body: Vec<u8>) -> Version {
        let v = etag(&body);
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_owned(), (body, v));
        Version(v.to_string())
    }
    fn record(&self) -> Option<OwnerRecord> {
        self.objects
            .lock()
            .unwrap()
            .get(KEY)
            .map(|(b, _)| OwnerRecord::decode(b).expect("every record written decodes"))
    }
    /// The next conditional replace is delivered as `delivery`.
    fn deliver_next(&self, delivery: Delivery) {
        *self.next.lock().unwrap() = delivery;
    }
    /// The next read of `key` is answered `ms` late, with what the object
    /// was when it was read: a reader that holds bytes of before.
    fn stall_next_get(&self, key: &str, ms: u64) {
        *self.stall.lock().unwrap() = Some((key.to_owned(), ms));
    }
    /// The next replace is judged `ms` later: a write that is in flight
    /// for a while before its answer.
    fn slow_next_replace(&self, ms: u64) {
        *self.slow.lock().unwrap() = ms;
    }
    /// Whether two replaces were ever being sent at once.
    fn overlapped(&self) -> bool {
        self.sending.lock().unwrap().1
    }
    /// The replaces still in flight.
    fn in_flight(&self) -> usize {
        self.in_flight.lock().unwrap().len()
    }
    /// A replace judged as it lands: applied only if the object's version
    /// is the one it names.
    fn land(&self, key: &str, body: Vec<u8>, expected: u64) -> Result<Version, BucketError> {
        let found = self.objects.lock().unwrap().get(key).map(|(_, v)| *v);
        if found != Some(expected) {
            return Err(BucketError::Conflict);
        }
        Ok(self.put(key, body))
    }
    /// Every replace still in flight lands now, in the order sent: how
    /// many were applied.
    fn land_late(&self) -> usize {
        let late = std::mem::take(&mut *self.in_flight.lock().unwrap());
        late.into_iter()
            .filter(|w| self.land(&w.key, w.body.clone(), w.expected).is_ok())
            .count()
    }
    /// Every replace still in flight is lost for good.
    fn drop_late(&self) {
        self.in_flight.lock().unwrap().clear();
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
        let read = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|(b, v)| (b.clone(), Version(v.to_string())));
        let stall = {
            let mut stall = self.stall.lock().unwrap();
            match stall.as_ref() {
                Some((k, _)) if k == key => stall.take().map(|(_, ms)| ms),
                _ => None,
            }
        };
        if let Some(ms) = stall {
            sleep(Duration::from_millis(ms)).await;
        }
        Ok(read)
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
        {
            let mut sending = self.sending.lock().unwrap();
            sending.1 |= sending.0 > 0;
            sending.0 += 1;
        }
        self.pause().await;
        let slow = std::mem::take(&mut *self.slow.lock().unwrap());
        if slow > 0 {
            sleep(Duration::from_millis(slow)).await;
        }
        self.sending.lock().unwrap().0 -= 1;
        let Ok(expected) = expected.0.parse::<u64>() else {
            return Err(BucketError::Conflict);
        };
        let delivery = std::mem::take(&mut *self.next.lock().unwrap());
        let flying = InFlight {
            key: key.to_owned(),
            body: body.clone(),
            expected,
        };
        match delivery {
            Delivery::Prompt => self.land(key, body, expected),
            Delivery::Twin => {
                let landed = self.land(key, body, expected);
                self.in_flight.lock().unwrap().push(flying);
                landed
            }
            Delivery::ReplyLost => {
                let _ = self.land(key, body, expected);
                Err(BucketError::Unavailable("the answer was lost".into()))
            }
            Delivery::Abandoned => {
                self.in_flight.lock().unwrap().push(flying);
                Err(BucketError::Unavailable("no answer in time".into()))
            }
        }
    }
}

/// The bucket model can show the hazard the holder's second record write
/// must avoid: with versions that are a function of the bytes, a write
/// conditioned on bytes that came back lands on them, however late.
#[test]
fn the_model_bucket_lets_a_late_write_land_on_bytes_that_came_back() {
    Runtime::with_seed_and_config(1, Default::default()).block_on(async {
        let mem = Mem::new(1);
        let (a, b) = (b"names A".to_vec(), b"names B".to_vec());
        let at_a = mem.create("k", a.clone()).await.unwrap();
        // The first try of A to B stays in flight; its retry lands.
        mem.deliver_next(Delivery::Twin);
        let at_b = mem.replace("k", b.clone(), &at_a).await.unwrap();
        assert_eq!(mem.in_flight(), 1);
        // B to A: the bytes of the first record, and its version.
        assert_eq!(mem.replace("k", a.clone(), &at_b).await.unwrap(), at_a);
        // The copy in flight was conditioned on those bytes: it lands.
        assert_eq!(mem.land_late(), 1);
        assert_eq!(mem.get("k").await.unwrap().unwrap().0, b);

        // On bytes that never come back it never lands.
        let c = b"names C".to_vec();
        mem.deliver_next(Delivery::Twin);
        let at_c = mem.replace("k", c.clone(), &at_b).await.unwrap();
        mem.replace("k", b"names D".to_vec(), &at_c).await.unwrap();
        assert_eq!(mem.land_late(), 0);

        // An abandoned write lands late if nothing changed, and its answer
        // was an error; a lost reply's write landed at once.
        let mem = Mem::new(2);
        let at_a = mem.create("k", a.clone()).await.unwrap();
        mem.deliver_next(Delivery::Abandoned);
        assert!(mem.replace("k", b.clone(), &at_a).await.is_err());
        assert_eq!(mem.get("k").await.unwrap().unwrap().0, a);
        assert_eq!(mem.land_late(), 1);
        assert_eq!(mem.get("k").await.unwrap().unwrap().0, b);
        mem.deliver_next(Delivery::ReplyLost);
        assert!(mem.replace("k", c.clone(), &at_b).await.is_err());
        assert_eq!(mem.get("k").await.unwrap().unwrap().0, c);
        // And one that is lost for good never lands.
        mem.deliver_next(Delivery::Abandoned);
        assert!(
            mem.replace("k", a.clone(), &Version(etag(&c).to_string()))
                .await
                .is_err()
        );
        mem.drop_late();
        assert_eq!((mem.in_flight(), mem.land_late()), (0, 0));
        assert_eq!(mem.get("k").await.unwrap().unwrap().0, c);
    });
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

/// `o`, the gate (open throughout here) just read again, as a node reads
/// it before a write that must carry a pointer when its last read is older
/// than [`wasmkeep_cluster::node_lease::WITNESS_FORMAT_TTL_MS`].
fn fresh(o: &Owners<Mem, SimClock>) -> &Owners<Mem, SimClock> {
    o.set_witness_format(true);
    o
}

/// The witness of a tenure `owner` acquires: the real choice over the
/// nodes that announce `witness` (here `w`, with store [`ID`], and the
/// owner itself).
fn chosen_witness(owner: &str) -> Option<rh::Witness> {
    wasmkeep_cluster::takeover::choose_witness(
        "tenant/counter/a",
        owner,
        [(owner, cw_store(OTHER_ID)), ("w", cw_store(ID))],
    )
}

fn cw_store(id: StoreId) -> wasmkeep_cluster::witness::StoreId {
    wasmkeep_cluster::witness::StoreId(id.0)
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

        // The owner's tenure: acquired at generation 1, naming its witness
        // in the record (the real choice and acquisition).
        let hold = a
            .acquire_naming(
                KEY,
                || true,
                async || Ok(1),
                |_, _| Ok(None),
                Naming {
                    witness: chosen_witness("a"),
                    drained_own: None,
                },
            )
            .await
            .expect("the record is free");
        assert_eq!(hold.generation, 1);
        assert_eq!(hold.head.peers.witness, Some(witness_ref()));
        assert_eq!(mem.record().unwrap().witness(), Some(&witness_ref()));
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
            hold_cell::acknowledge_on_witness(&cell, || true, None).unwrap();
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
                assert_eq!(fresh(&t).release(&held).await, Released::Released);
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
                assert_eq!(fresh(&a).release(&ended).await, Released::Released);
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
    /// A reset mid-tenure: on an empty backlog, its segment goes to the
    /// bucket alone; the witness is owed its landing before the next
    /// append, and the level goes on.
    Reset,
}
const PEER_CASES: [PeerCase; 6] = [
    PeerCase::CleanRelease,
    PeerCase::Park,
    PeerCase::Failed,
    PeerCase::SameProcess,
    PeerCase::FailedUploadAfterAck,
    PeerCase::Reset,
];

const COMPLETE_WITH_BACKLOG: &str =
    "a release named neither the witness nor a tail with acknowledged writes above the bucket";
const FROZE_LESS: &str = "a release froze less than was acknowledged";
const SERVED_SHORT: &str = "verified hold served without acknowledged tail";
const GAP: &str = "the witness refused an append it was owed a landing for";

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
    resets: usize,
    owed_told: usize,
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
        let hold = a
            .acquire_naming(
                KEY,
                || true,
                async || Ok(1),
                |_, _| Ok(None),
                Naming {
                    witness: chosen_witness("a"),
                    drained_own: None,
                },
            )
            .await
            .expect("the record is free");
        world.check_record();
        assert_eq!(hold.head.peers.witness, Some(witness_ref()));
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
            PeerCase::CleanRelease | PeerCase::FailedUploadAfterAck | PeerCase::Reset => u64::MAX,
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
                    // A segment it held is told when it can be (after the
                    // level ended too); one it did not hold is owed before
                    // the next append.
                    if l.held && world.mem.rng.lock().unwrap().chance(70) {
                        let _ = world.store.landed(ID, ACTOR, 1, position(txid));
                    }
                }
                Some(Err(_)) => queue.stop("landed after the lease ran out"),
                None => panic!("landed out of order"),
            }
            true
        };
        let reset_at = (case == PeerCase::Reset).then(|| 1 + rng.below(count));

        'writes: for n in 1..=count {
            sleep(Duration::from_millis(rng.below(800))).await;
            if queue.stopped().is_some() {
                break;
            }
            if lapse_at == Some(n) {
                valid.set(false);
            }
            if reset_at == Some(n) {
                // A reset: the backlog flushed first, then its segment to
                // the bucket alone, acknowledged there.
                while upload(
                    &mut world,
                    &mut queue,
                    &mut out,
                    &mut fail_next_upload,
                    &mut uploaded,
                    valid.get(),
                ) {}
                if !queue.is_empty() || queue.stopped().is_some() {
                    break;
                }
                assert!(world.upload(&append(n)), "uploads are in order");
                uploaded += 1;
                if hold_cell::acknowledge(&cell, || valid.get(), Some(known(n))).is_err() {
                    out.invalid += 1;
                    break;
                }
                queue.bypassed(n);
                queue.drained_if_empty(&cell);
                world.acknowledged.insert(n, append(n).bytes);
                last_acknowledged = n;
                out.resets += 1;
                continue;
            }
            let now = SimClock.now_ms();
            queue.push(n, known(n), weight, now, ());
            let ended = queue.level_ended();
            // What the witness is owed goes first.
            let told = match queue.take_owed().filter(|_| !ended) {
                Some(t) => {
                    out.owed_told += 1;
                    world.store.landed(ID, ACTOR, 1, position(t)).is_ok()
                }
                None => true,
            };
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
                    _ if !told => (cw::WitnessReply::Failed, Duration::from_millis(3)),
                    _ => {
                        let ms = Duration::from_millis(rng.below(50));
                        match world.store.append(ID, append(n)) {
                            Ok(Answer::Held) => (cw::WitnessReply::Held, ms),
                            Ok(Answer::NoRoom) => {
                                out.no_room += 1;
                                (cw::WitnessReply::NoRoom, ms)
                            }
                            Err(Error::Gap) => {
                                out.violation.get_or_insert(GAP);
                                (cw::WitnessReply::Failed, ms)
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
                assert_eq!(fresh(&a).release(&ended).await, Released::Released);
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
        total.resets += out.resets;
        total.owed_told += out.owed_told;
    }
    assert_eq!(cases.len(), PEER_CASES.len());
    assert!(total.resets > 0 && total.owed_told > 0, "{total:?}");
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

/// The witness never told, before the next append, of a segment that
/// reached the bucket without it (after "no room", or a reset): it refuses
/// the append, and the level ends.
#[test]
fn an_owed_landing_never_told_is_caught() {
    peer_caught(Fault::OwedDropped, GAP);
}

// ---------------------------------------------------------------------
// The takeover: the real choice, resolution and acceptance of a loss.
// ---------------------------------------------------------------------

use std::sync::atomic::{AtomicBool, Ordering};
use wasmkeep_cluster::replication::{self as rp, Listing, plan_restore};
use wasmkeep_cluster::takeover::{
    self, Fault as TakeoverFault, Loss, Resolved, TailCalls, Unresolved,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum TakeCase {
    /// The witness itself takes the actor over: it seals its own store.
    WitnessTakes,
    /// Two takers at once: the first's process is replaced while it
    /// resolves, and the second resolves beside it.
    TwoTakers,
    /// The old owner's uploads in flight land while the taker resolves.
    LateUploads,
    /// The store does not answer: the taker waits and releases keeping the
    /// tail; the store comes back and the next taker resolves.
    SilentThenBack,
    /// The owner and the store are both lost (the node back with another
    /// disk): the takeover waits until an operator accepts the loss.
    LossAccepted,
    /// A taker stops half-way through uploading the sealed tail; the next
    /// one resolves.
    StopsMidUpload,
    /// A taker resolves, serves and writes at its generation, then stops;
    /// its store is lost, and the next taker is covered (rule 6).
    CoveredBySuccessor,
    /// The owner's hold is parked (its record unwritten) and woken by the
    /// same process: drained, it names a witness again and carries no
    /// tail; with a backlog, rule 1.
    ParkedWake,
    /// The owner of generation 1 lapsed with a segment in flight; the
    /// owner of generation 2 restored below it, wrote on its witness and
    /// was lost; the late segment lands, and the chain a restore selects
    /// ends there. On some seeds a first taker seals and stops before the
    /// late segment lands.
    LateEarlierGeneration,
    /// A taker resolves (the store told its tail landed), the store
    /// restarts, and the taker stops before its restore.
    RestartAfterLanded,
    /// The owner writes segments of megabytes: the store holds what one
    /// tenure may, answers "no room" past it (those writes go to the
    /// bucket, and the store is told before the next append), and the
    /// seal's answer stays readable.
    LargeTenure,
    /// The store is down; a taker waits and releases; the operator accepts
    /// the loss while the next taker retries (the store back on some
    /// seeds).
    LossRacesRetry,
    /// A hold names its witness and its restore fails before anything is
    /// acknowledged there: its release names neither field.
    ReleasedUnused,
    /// The store's disk fails at the seal: it refuses (poisoned) until it
    /// is reopened; the taker waits, and the next resolves.
    PoisonedStore,
}
const TAKE_CASES: [TakeCase; 14] = [
    TakeCase::WitnessTakes,
    TakeCase::TwoTakers,
    TakeCase::LateUploads,
    TakeCase::SilentThenBack,
    TakeCase::LossAccepted,
    TakeCase::StopsMidUpload,
    TakeCase::CoveredBySuccessor,
    TakeCase::ParkedWake,
    TakeCase::LateEarlierGeneration,
    TakeCase::RestartAfterLanded,
    TakeCase::LargeTenure,
    TakeCase::LossRacesRetry,
    TakeCase::ReleasedUnused,
    TakeCase::PoisonedStore,
];

/// A deliberately broken takeover, store or acquisition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutant {
    None,
    /// A fault of the real resolution or of its reading of an answer.
    Takeover(TakeoverFault),
    /// The restore after a resolution takes its first listing, without
    /// listing again until it reaches what the resolution saw.
    NoReach,
    /// The hold is marked resolved inside the resolution, before its
    /// restore is verified.
    ResolvedEarly,
    /// The store's seal at a head of an earlier generation is always
    /// "behind" (as before a late segment of an earlier generation was
    /// handled).
    EarlierHeadIsBehind,
    /// The store holds a tenure without bound.
    NoTenureCap,
    /// A hold acquired naming a witness starts undrained.
    NamedUndrained,
    /// A sweep takes a tenure as over once a later one is in the record,
    /// whatever tail it carries.
    OverByGeneration,
    /// What the owner kept lacks its last acknowledged segment.
    KeptShort,
    /// Nothing is kept of a hold that owes nothing, though its record names
    /// the witness.
    NothingSaid,
    /// What the owner kept has its unacknowledged writes too.
    KeptWhole,
    /// What the owner kept in an earlier life of the app is taken.
    OtherLife,
    /// The actor runs before its record let go of a tail whose witness may
    /// hold more than what was taken in its place.
    RunsFirst,
}
impl Mutant {
    fn over(self, record: &OwnerRecord, generation: u64) -> bool {
        match self {
            Self::OverByGeneration => record.generation > generation,
            _ => takeover::tenure_over(record, generation),
        }
    }
    fn takeover(self) -> TakeoverFault {
        match self {
            Self::Takeover(f) => f,
            _ => TakeoverFault::None,
        }
    }
    fn store(self) -> Mutation {
        match self {
            Self::EarlierHeadIsBehind => Mutation::EarlierHeadIsBehind,
            Self::NoTenureCap => Mutation::NoTenureCap,
            _ => Mutation::None,
        }
    }
    fn owners(self) -> OwnersFault {
        match self {
            Self::NamedUndrained => OwnersFault::NamedUndrained,
            _ => OwnersFault::None,
        }
    }
}

#[derive(Debug, Default)]
struct TakeOutcome {
    violation: Option<&'static str>,
    acknowledged: usize,
    above_bucket: usize,
    uploaded: usize,
    covered: usize,
    waits: usize,
    late_landed: usize,
    concurrent: usize,
    losses_accepted: usize,
    judged_owed: usize,
    drained_wakes: usize,
    complete_heads: usize,
    lagged_listings: usize,
    late_earlier: usize,
    restarted_after_landed: usize,
    no_room: usize,
    raced_losses: usize,
    unused_released: usize,
    poisoned_waits: usize,
}

const POINTER_DROPPED: &str = "a record lost its pointer to acknowledged writes";
const OVER_TOO_EARLY: &str = "a tenure with acknowledged writes above the bucket is judged over";

/// The invariant of a store's sweep (the amendment of 2026-12-23), on the
/// record the real `Owners` wrote: for every acknowledged write that no
/// restore of the bucket would reach, the tenure that acknowledged it is
/// not over, so no store drops it. How many it judged, `None` if one was.
fn none_over(
    record: Option<&OwnerRecord>,
    history: &History,
    acknowledged: &BTreeSet<(u64, u64)>,
    over: impl Fn(&OwnerRecord, u64) -> bool,
) -> Option<usize> {
    let chain = History::chain(&history.listing_at(u64::MAX)).unwrap_or_default();
    let mut judged = 0;
    for (generation, _) in acknowledged.iter().filter(|k| !history.holds(&chain, **k)) {
        if record.is_some_and(|r| over(r, *generation)) {
            return None;
        }
        judged += 1;
    }
    Some(judged)
}
const STUCK: &str = "a takeover cannot resolve a tail its store answers for";
const ANSWER_TOO_LARGE: &str = "a seal's answer is larger than an answer is read";
const UNUSED_POINTER: &str = "a hold that acknowledged nothing on its witness released a pointer";
/// Listings a restore tries before it gives up (its hold then keeps its
/// tail and releases).
const RESTORE_LISTINGS: usize = 3;
/// Takeovers tried, each after the last released, before an actor is
/// judged stuck.
const ATTEMPTS: usize = 8;

fn now_ms() -> u64 {
    SimClock.now_ms()
}

/// The bucket's actor history: every object, and when a listing first
/// shows it. A takeover's uploads of a sealed tail may be listed late
/// (each no earlier than the one before); the rest are listed at once. And
/// the snapshots its owner took, listed at once too.
#[derive(Debug, Default)]
struct History {
    objects: BTreeMap<(u64, u64), (cw::Position, Vec<u8>, u64)>,
    snapshots: BTreeSet<(u64, u64)>,
}
impl History {
    fn listing_at(&self, now: u64) -> Listing {
        Listing {
            segments: self
                .objects
                .iter()
                .filter(|(_, (_, _, visible))| *visible <= now)
                .map(|(&(generation, txid), (parent, _, _))| rp::Segment {
                    id: rp::SegmentId { generation, txid },
                    parent_generation: parent.generation,
                })
                .collect(),
            snapshots: self
                .snapshots
                .iter()
                .map(|&(generation, txid)| rp::SegmentId { generation, txid })
                .collect(),
        }
    }
    /// The chain the real planner selects from `listing`, the snapshot it
    /// starts from first, or none.
    fn chain(listing: &Listing) -> Option<Vec<(u64, u64)>> {
        let plan = plan_restore(listing).ok()?;
        let ids = plan.snapshot.iter().chain(&plan.segments);
        Some(ids.map(|s| (s.generation, s.txid)).collect())
    }
    /// Whether a restore of `chain` holds what was written at `at`: it is on
    /// it, or below the snapshot it starts from, in that one's generation.
    fn holds(&self, chain: &[(u64, u64)], at: (u64, u64)) -> bool {
        let base = chain.first().filter(|base| self.snapshots.contains(base));
        chain.contains(&at) || base.is_some_and(|b| b.0 == at.0 && at.1 <= b.1)
    }
    /// Whether each snapshot's own segment is listed: it landed first, and a
    /// collection keeps it.
    fn snapshots_have_their_segments(&self) -> bool {
        let listed = |at| self.objects.contains_key(at);
        self.snapshots.iter().all(listed)
    }
    /// A snapshot at `at` by the holder of its generation, and its collection
    /// of what that makes unneeded (the real rule).
    fn snapshot_and_collect(&mut self, at: Position) {
        self.snapshots.insert((at.generation, at.txid));
        let listing = self.listing_at(u64::MAX);
        let id = rp::SegmentId {
            generation: at.generation,
            txid: at.txid,
        };
        let gone = rp::collectable(&listing, at.generation, id);
        for snapshot in &listing.snapshots {
            if gone.contains(&rp::snapshot_key(*snapshot)) {
                self.snapshots.remove(&(snapshot.generation, snapshot.txid));
            }
        }
        for segment in &listing.segments {
            if gone.contains(&rp::segment_key(segment)) {
                self.objects
                    .remove(&(segment.id.generation, segment.id.txid));
            }
        }
    }
    /// Whether the chain a restore of everything uploaded selects holds
    /// every one of `acknowledged`.
    fn holds_all(&self, acknowledged: &BTreeSet<(u64, u64)>) -> bool {
        let chain = Self::chain(&self.listing_at(u64::MAX)).unwrap_or_default();
        acknowledged.iter().all(|k| self.holds(&chain, *k))
    }
    /// A create-only upload: the same bytes under a key already there are
    /// ours.
    fn upload(&mut self, segment: cw::Position, parent: cw::Position, bytes: &[u8], visible: u64) {
        let key = (segment.generation, segment.txid);
        if let Some((found_parent, found, _)) = self.objects.get(&key) {
            assert_eq!(found, bytes, "same bytes under the same key");
            assert_eq!(found_parent, &parent);
        } else {
            self.objects.insert(key, (parent, bytes.to_vec(), visible));
        }
    }
}

struct TakeState {
    store: Store<MemoryDisk>,
    disk: MemoryDisk,
    store_up: bool,
    history: History,
    rng: Rng,
    /// How far behind a takeover's uploads a listing may be, in ms.
    lag: u64,
    last_visible: u64,
    mutant: Mutant,
    /// What the process that owned the tenure kept, while that process is the
    /// one that takes over.
    kept: Option<Kept>,
    /// The life of the app that this is.
    life: String,
    /// The record, for a read before what was kept is uploaded.
    records: Option<Mem>,
    /// The operator accepts the loss right after the taker's next listing.
    accept_at_listing: bool,
    /// The next resolution's first listing is of this earlier moment.
    listing_of: Option<u64>,
}
impl TakeState {
    /// When a listing first shows a takeover's upload made now.
    fn visible(&mut self) -> u64 {
        let at = (now_ms() + self.rng.below(self.lag + 1)).max(self.last_visible);
        self.last_visible = at;
        at
    }
    /// An upload by an owner, listed at once.
    fn upload(&mut self, a: &Append) {
        let a = to_cw(a);
        self.history.upload(a.segment, a.parent, &a.bytes, now_ms());
    }
    /// An upload by an owner that listings show late, as they may any
    /// object: the bucket holds it from now, a listing only from the
    /// returned time.
    fn upload_lagged(&mut self, a: &Append) -> u64 {
        let visible = self.visible();
        let a = to_cw(a);
        self.history.upload(a.segment, a.parent, &a.bytes, visible);
        visible
    }
    /// The store's node restarts: what its disk holds, reopened.
    fn restart(&mut self) {
        self.disk.crash();
        let id = self.store.id();
        self.store = open_store(self.disk.clone(), id, self.mutant);
    }
}

fn open_store(disk: MemoryDisk, id: StoreId, mutant: Mutant) -> Store<MemoryDisk> {
    let mut store = Store::open(disk, id, STORE_BYTES).unwrap();
    store.mutate(mutant.store());
    store
}

fn to_cw(a: &Append) -> cw::Append {
    cw::Append {
        actor: a.actor.clone(),
        generation: a.generation,
        segment: cw::Position {
            generation: a.segment.generation,
            txid: a.segment.txid,
        },
        parent: cw::Position {
            generation: a.parent.generation,
            txid: a.parent.txid,
        },
        bytes: a.bytes.clone(),
    }
}

fn from_cw(p: cw::Position) -> Position {
    Position {
        generation: p.generation,
        txid: p.txid,
    }
}

/// A segment of generation `generation` at `txid` on `parent`, `len`
/// bytes (at least the position's own eight).
fn seg(generation: u64, txid: u64, parent: Position, len: usize) -> Append {
    let mut bytes = vec![generation as u8; len.max(9)];
    bytes[1..9].copy_from_slice(&txid.to_be_bytes());
    Append {
        actor: ACTOR.into(),
        generation,
        segment: Position { generation, txid },
        parent,
        bytes,
    }
}

/// The model's listings can be behind the bucket for an owner's upload
/// too: the object is there, and a listing shows it only later.
#[test]
fn the_model_listing_can_be_behind_an_owners_upload() {
    Runtime::with_seed_and_config(1, Default::default()).block_on(async {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let disk = MemoryDisk::default();
        let mut state = TakeState {
            store: open_store(disk.clone(), ID, Mutant::None),
            disk,
            store_up: true,
            history: History::default(),
            rng: Rng::new(7),
            lag: 500,
            last_visible: now_ms() + 200,
            mutant: Mutant::None,
            kept: None,
            life: String::new(),
            records: None,
            accept_at_listing: false,
            listing_of: None,
        };
        let first = seg(1, 1, Position::default(), 9);
        state.upload(&first);
        let second = seg(1, 2, first.segment, 9);
        let visible = state.upload_lagged(&second);
        assert!(visible > now_ms());
        let chain = |s: &TakeState| History::chain(&s.history.listing_at(now_ms())).unwrap();
        assert_eq!(chain(&state), vec![(1, 1)]);
        assert!(state.history.holds_all(&BTreeSet::from([(1, 2)])));
        sleep(Duration::from_millis(visible - now_ms())).await;
        assert_eq!(chain(&state), vec![(1, 1), (1, 2)]);
    });
}

/// One taker's view of the bucket and the store.
struct Calls<'a> {
    state: &'a Mutex<TakeState>,
    out: &'a Mutex<TakeOutcome>,
    /// Its hold may still act.
    valid: Arc<AtomicBool>,
    /// Uploads it makes before it stops (`None`: all).
    stop_after: Option<usize>,
    uploads: usize,
}
impl Calls<'_> {
    async fn pause(&self) {
        let ms = self.state.lock().unwrap().rng.below(4);
        sleep(Duration::from_millis(ms)).await;
    }
}
impl TailCalls for Calls<'_> {
    async fn listing(&mut self) -> Result<Listing, String> {
        self.pause().await;
        let listing = {
            let mut s = self.state.lock().unwrap();
            let at = s.listing_of.take().unwrap_or_else(now_ms);
            s.history.listing_at(at)
        };
        let records = {
            let mut s = self.state.lock().unwrap();
            let accept = std::mem::take(&mut s.accept_at_listing);
            s.records.clone().filter(|_| accept)
        };
        if let Some(records) = records {
            // The evidence says that the holder is gone; it believes itself
            // valid (its clock went back).
            let given = takeover::accept_loss(&records, KEY, |_| true, async |_, _| Ok(true)).await;
            assert!(matches!(given, Ok(Loss::Accepted(_))), "{given:?}");
            self.out.lock().unwrap().losses_accepted += 1;
        }
        Ok(listing)
    }
    fn kept(&mut self, tail: &rh::Tail, head: cw::Position) -> Option<(takeover::Sealed, bool)> {
        let s = self.state.lock().unwrap();
        let life = |k: &Kept| s.mutant == Mutant::OtherLife || k.is_of(tail, &s.life);
        let kept = s.kept.as_ref().filter(|k| life(k));
        kept.map(|k| (k.above(head), k.more()))
    }
    async fn carried(&mut self, tail: &rh::Tail) -> Result<bool, String> {
        self.pause().await;
        let records = self.state.lock().unwrap().records.clone();
        let record = records.and_then(|r| r.record());
        Ok(record.is_some_and(|r| r.tail() == Some(tail)))
    }
    async fn seal(
        &mut self,
        tail: &rh::Tail,
        head: cw::Position,
    ) -> Result<takeover::Sealed, takeover::Silence> {
        self.pause().await;
        let mut s = self.state.lock().unwrap();
        if !s.store_up {
            return Err(takeover::Silence::NoAnswer("down".into()));
        }
        // The store's answer, as its node sends it, and read as the
        // takeover reads it.
        let id = s.store.id();
        let answer =
            match s
                .store
                .seal(StoreId(tail.store.0), ACTOR, tail.generation, from_cw(head))
            {
                Ok(entries) => Message::Tail { store: id, entries },
                Err(_) => Message::Failed { store: id },
            };
        let mutant = s.mutant;
        drop(s);
        // An answer the codec cannot frame is never sent (the node answers
        // with an error), and one past the limit is never read.
        let bytes = answer.encode().unwrap_or_default();
        if bytes.is_empty() || bytes.len() > codec::ANSWER_BYTES {
            self.out
                .lock()
                .unwrap()
                .violation
                .get_or_insert(ANSWER_TOO_LARGE);
            return Err(takeover::Silence::NoAnswer(
                "an answer too large to read".into(),
            ));
        }
        let answer = cw::codec::Message::decode(&bytes).unwrap();
        takeover::sealed_with(answer, cw::StoreId(tail.store.0), mutant.takeover())
    }
    async fn upload(&mut self, a: &cw::Append) -> Result<(), String> {
        self.pause().await;
        if self.stop_after.is_some_and(|n| self.uploads >= n) {
            return Err("the taker stopped".into());
        }
        self.uploads += 1;
        // The PUT lands whatever the hold; the hold's validity is checked
        // after it, as `put_bounded` does.
        let mut s = self.state.lock().unwrap();
        let visible = s.visible();
        s.history.upload(a.segment, a.parent, &a.bytes, visible);
        if self.valid.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err("the hold lapsed".into())
        }
    }
    async fn landed(&mut self, tail: &rh::Tail, at: cw::Position) -> Result<(), takeover::Silence> {
        self.pause().await;
        let mut s = self.state.lock().unwrap();
        if !s.store_up {
            return Err(takeover::Silence::NoAnswer("down".into()));
        }
        s.store
            .landed(StoreId(tail.store.0), ACTOR, tail.generation, from_cw(at))
            .map_err(|e| takeover::Silence::Failed(format!("{e:?}")))
    }
}

/// A taker's hold resolves its tail with the real steps (checked, not
/// marked: the node marks it resolved once its restore is verified), then
/// restores from a new listing that must reach what the resolution saw
/// ([`takeover::reaches`]); verified, it is marked resolved, and serves.
/// A restore that never reaches it fails: the hold keeps its tail.
///
/// `Ok(true)`: it took what its own process kept in the place of a witness that
/// may hold more ([`Resolved::Uploaded`]). The actor runs only once the record
/// let go of the tail ([`Take::writes_first`]).
async fn resolve_and_serve(
    state: &Mutex<TakeState>,
    cell: &Mutex<Option<Hold>>,
    valid: &Arc<AtomicBool>,
    stop_after: Option<usize>,
    out: &Mutex<TakeOutcome>,
    acknowledged: &BTreeSet<(u64, u64)>,
    loss_accepted: &AtomicBool,
) -> Result<bool, Unresolved> {
    let peers = cell.lock().unwrap().as_ref().map(|h| h.head.peers);
    let Some(peers) = peers else {
        return Err(Unresolved::Late);
    };
    let mutant = state.lock().unwrap().mutant;
    let mut reach = None;
    let mut more = false;
    if let Some(tail) = peers.tail.filter(|_| !peers.tail_resolved) {
        let mut calls = Calls {
            state,
            out,
            valid: Arc::clone(valid),
            stop_after,
            uploads: 0,
        };
        let v = Arc::clone(valid);
        let resolved = takeover::resolve_with(
            &tail,
            ACTOR,
            &mut calls,
            || {
                if mutant == Mutant::ResolvedEarly {
                    hold_cell::resolved(cell, || v.load(Ordering::SeqCst))
                } else {
                    hold_cell::acknowledge(cell, || v.load(Ordering::SeqCst), None)
                }
            },
            mutant.takeover(),
        )
        .await;
        match resolved {
            Ok(Resolved::Covered { head }) => {
                out.lock().unwrap().covered += 1;
                reach = Some(head);
            }
            Ok(Resolved::Uploaded {
                count,
                top,
                more: left,
                ..
            }) => {
                out.lock().unwrap().uploaded += count;
                reach = Some(top);
                more = left;
            }
            Err(e) => return Err(e),
        }
    }
    // The restore lists after the uploads.
    let mut restored = None;
    for _ in 0..RESTORE_LISTINGS {
        let ms = 1 + state.lock().unwrap().rng.below(3);
        sleep(Duration::from_millis(ms)).await;
        let listing = state.lock().unwrap().history.listing_at(now_ms());
        let Some(chain) = History::chain(&listing) else {
            continue;
        };
        let (generation, txid) = chain.last().copied().unwrap_or((0, 0));
        let head = cw::Position { generation, txid };
        if mutant == Mutant::NoReach || reach.is_none_or(|top| takeover::reaches(head, top)) {
            restored = Some(chain);
            break;
        }
        out.lock().unwrap().lagged_listings += 1;
    }
    let Some(chain) = restored else {
        return Err(Unresolved::Behind);
    };
    let v = || valid.load(Ordering::SeqCst);
    hold_cell::verify(cell, v, rh::Position::Empty).map_err(|_| Unresolved::Late)?;
    hold_cell::resolved(cell, v).map_err(|_| Unresolved::Late)?;
    if !loss_accepted.load(Ordering::SeqCst) && acknowledged.iter().any(|k| !chain.contains(k)) {
        out.lock().unwrap().violation.get_or_insert(SERVED_SHORT);
    }
    Ok(more)
}

/// A taker's acquisition: rule 1 carries the tail, rule 4 names no witness.
async fn take(o: &Owners<Mem, SimClock>) -> Hold {
    let hold = fresh(o)
        .acquire(KEY, || true, async || Ok(1))
        .await
        .unwrap();
    assert!(
        hold.head.peers.tail.is_some(),
        "rule 1: the tail is carried"
    );
    assert_eq!(hold.head.peers.witness, None, "rule 4");
    hold
}

/// What one schedule shares.
struct Take {
    mem: Mem,
    state: Arc<Mutex<TakeState>>,
    out: Arc<Mutex<TakeOutcome>>,
    acknowledged: BTreeSet<(u64, u64)>,
    loss_accepted: Arc<AtomicBool>,
}
impl Take {
    fn violation(&self, v: &'static str) {
        self.out.lock().unwrap().violation.get_or_insert(v);
    }
    /// After every write of the record: while acknowledged writes are
    /// missing from the bucket, it names the witness or keeps the tail.
    fn check_record(&self) {
        if self.loss_accepted.load(Ordering::SeqCst) {
            return;
        }
        let state = self.state.lock().unwrap();
        let record = self.mem.record();
        match none_over(
            record.as_ref(),
            &state.history,
            &self.acknowledged,
            |r, g| state.mutant.over(r, g),
        ) {
            Some(judged) => self.out.lock().unwrap().judged_owed += judged,
            None => self.violation(OVER_TOO_EARLY),
        }
        let holds = state.history.holds_all(&self.acknowledged);
        drop(state);
        if !holds && !self.mem.record().is_some_and(|r| r.carries()) {
            self.violation(POINTER_DROPPED);
        }
    }
    /// The pause before the next takeover: as short as none, or past the
    /// listings' lag.
    async fn pause_after_wait(&self) {
        let ms = {
            let mut s = self.state.lock().unwrap();
            let most = s.lag + 10;
            s.rng.below(most)
        };
        sleep(Duration::from_millis(ms)).await;
    }
    /// Takeovers by `node`'s process `instance` until one serves: each
    /// that cannot resolve or restore releases keeping its tail (rule 3),
    /// and the next tries after the listings caught up. `Ok(generation)`
    /// of the hold that served, which `release`s it; `Err` if none did.
    async fn settle(
        &self,
        node: &str,
        instance: &str,
        release: bool,
    ) -> Result<(u64, Owners<Mem, SimClock>, Mutex<Option<Hold>>), Unresolved> {
        let t = owners(&self.mem, node, instance, OwnersFault::None);
        let mut last = Unresolved::Late;
        for _ in 0..ATTEMPTS {
            let hold = match fresh(&t).acquire(KEY, || true, async || Ok(1)).await {
                Ok(hold) => hold,
                Err(_) => {
                    // Another taker holds it, or its write raced ours.
                    self.pause_after_wait().await;
                    continue;
                }
            };
            self.check_record();
            assert_eq!(hold.head.peers.witness, None, "rule 4");
            let generation = hold.generation;
            let cell = Mutex::new(Some(hold));
            let valid = Arc::new(AtomicBool::new(true));
            let served = resolve_and_serve(
                &self.state,
                &cell,
                &valid,
                None,
                &self.out,
                &self.acknowledged,
                &self.loss_accepted,
            )
            .await;
            let served = match served {
                Ok(more) if self.runs(&t, &cell, more, true).await => Ok(()),
                // Its record was not written: the actor does not run.
                Ok(_) => Err(Unresolved::Late),
                Err(e) => Err(e),
            };
            match served {
                Ok(()) => {
                    if release {
                        let held = hold_cell::end(&cell).unwrap();
                        assert_eq!(fresh(&t).release(&held).await, Released::Released);
                        self.check_record();
                    }
                    return Ok((generation, t, cell));
                }
                Err(e) => {
                    self.out.lock().unwrap().waits += 1;
                    let held = hold_cell::end(&cell).unwrap();
                    assert_eq!(fresh(&t).release(&held).await, Released::Released);
                    self.check_record();
                    last = e;
                    self.pause_after_wait().await;
                }
            }
        }
        Err(last)
    }
    /// Whether the actor of the hold in `cell` may run, its restore verified:
    /// at once, unless it took what its process kept in the place of a witness
    /// that may hold `more`. Then only once its record let go of the tail.
    /// `alone`: nobody else writes to the bucket meanwhile.
    async fn runs(
        &self,
        t: &Owners<Mem, SimClock>,
        cell: &Mutex<Option<Hold>>,
        more: bool,
        alone: bool,
    ) -> bool {
        let first = self.state.lock().unwrap().mutant == Mutant::RunsFirst;
        !more || first || self.writes_first(t, cell, alone).await
    }
    /// The hold in `cell` writes its record anew before its actor runs, as a
    /// node does ([`wasmkeep_cluster::tenure::Anchors::anchor`]): the real
    /// second write, twice at most, the same bytes on the same version. The
    /// bucket may lose the answer, or leave a copy on its way (`alone`: the
    /// model has one such fault for whoever writes next). Whether the record
    /// is known to be written.
    async fn writes_first(
        &self,
        t: &Owners<Mem, SimClock>,
        cell: &Mutex<Option<Hold>>,
        alone: bool,
    ) -> bool {
        for _ in 0..2 {
            match fresh(t).anchoring(cell, || true) {
                Ok(_) | Err(NoRewrite::Unresolved) => {}
                Err(_) => return false,
            }
            let delivery = match self.state.lock().unwrap().rng.below(8) {
                0 if alone => Delivery::ReplyLost,
                1 if alone => Delivery::Abandoned,
                2 if alone => Delivery::Twin,
                _ => Delivery::Prompt,
            };
            self.mem.deliver_next(delivery);
            let sent = fresh(t).rewrite(cell, || true).await;
            if alone {
                self.mem.deliver_next(Delivery::Prompt);
            }
            self.check_record();
            match sent {
                Rewritten::Written => {
                    let record = self.mem.record();
                    assert!(record.is_some_and(|r| !r.carries()), "it carries a pointer");
                    return true;
                }
                Rewritten::Unresolved => {}
                Rewritten::Superseded | Rewritten::NotSent => return false,
            }
        }
        false
    }
    /// [`Self::settle`], which must serve: a takeover that never resolves a
    /// tail its store answers for is stuck (a violation for a mutant, a
    /// failure of the real code).
    async fn settled(&self, node: &str, instance: &str) -> bool {
        match self.settle(node, instance, true).await {
            Ok(_) => true,
            Err(e) => {
                let up = self.state.lock().unwrap().store_up;
                if self.state.lock().unwrap().mutant == Mutant::None {
                    assert!(!up, "stuck with the store up: {e:?}");
                } else if up {
                    self.violation(STUCK);
                }
                false
            }
        }
    }
}

fn take_simulate(seed: u64, mutant: Mutant) -> TakeOutcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let case = TAKE_CASES[seed as usize % TAKE_CASES.len()];
        let mut rng = Rng::new(seed ^ 0x6046);
        let lag = if rng.chance(75) { rng.below(80) } else { 0 };
        let mem = Mem::new(seed);
        let disk = MemoryDisk::default();
        let state = Arc::new(Mutex::new(TakeState {
            store: open_store(disk.clone(), ID, mutant),
            disk,
            store_up: true,
            history: History::default(),
            rng: Rng::new(seed ^ 0x7046),
            lag,
            last_visible: 0,
            mutant,
            kept: None,
            life: "first".into(),
            records: None,
            accept_at_listing: false,
            listing_of: None,
        }));
        let mut x = Take {
            mem: mem.clone(),
            state: Arc::clone(&state),
            out: Arc::new(Mutex::new(TakeOutcome::default())),
            acknowledged: BTreeSet::new(),
            loss_accepted: Arc::new(AtomicBool::new(false)),
        };
        if case == TakeCase::LateEarlierGeneration {
            late_earlier_generation(&mut x, &mut rng, mutant).await;
            return std::mem::take(&mut *x.out.lock().unwrap());
        }

        // The owner's tenure at generation 1, naming its witness.
        let a = owners(&mem, "a", "i1", mutant.owners());
        let hold = a
            .acquire_naming(
                KEY,
                || true,
                async || Ok(1),
                |_, _| Ok(None),
                Naming {
                    witness: chosen_witness("a"),
                    drained_own: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(hold.head.peers.witness, Some(witness_ref()));
        if case == TakeCase::ReleasedUnused {
            // Its restore failed: the hold ends and is released at once.
            let ended = hold;
            assert_eq!(fresh(&a).release(&ended).await, Released::Released);
            if mem.record().unwrap().carries() {
                x.violation(UNUSED_POINTER);
            }
            x.out.lock().unwrap().unused_released += 1;
            return std::mem::take(&mut *x.out.lock().unwrap());
        }
        let owner = Mutex::new(Some(hold));
        let count = if case == TakeCase::LargeTenure {
            5 + rng.below(2)
        } else {
            2 + rng.below(8)
        };
        let mut segs: BTreeMap<u64, Append> = BTreeMap::new();
        // Segments already in the bucket (written strict after "no room").
        let mut in_bucket = 0;
        for n in 1..=count {
            sleep(Duration::from_millis(1 + rng.below(3))).await;
            let len = if case == TakeCase::LargeTenure {
                (3 << 20) + rng.below(1 << 20) as usize
            } else {
                8
            };
            let a = seg(1, n, position(n - 1), len);
            segs.insert(n, a.clone());
            let held = state.lock().unwrap().store.append(ID, a.clone());
            match held {
                Ok(Answer::Held) => {
                    hold_cell::acknowledge_on_witness(&owner, || true, None).unwrap();
                }
                Ok(Answer::NoRoom) => {
                    // Acknowledged at the bucket: what was held lands
                    // first, in order, and the store is told (owed before
                    // the next append).
                    let mut s = state.lock().unwrap();
                    for m in (in_bucket + 1)..=n {
                        s.upload(&segs[&m]);
                    }
                    s.store.landed(ID, ACTOR, 1, position(n)).unwrap();
                    in_bucket = n;
                    x.out.lock().unwrap().no_room += 1;
                }
                other => panic!("append {n}: {other:?}"),
            }
            x.acknowledged.insert((1, n));
        }
        // The owner uploads some, in order; some more are in flight.
        let uploaded = if case == TakeCase::ParkedWake && rng.chance(60) {
            count
        } else if case == TakeCase::LargeTenure {
            in_bucket
        } else {
            in_bucket + rng.below(count - in_bucket + 1)
        };
        {
            let mut s = state.lock().unwrap();
            for n in (in_bucket + 1)..=uploaded {
                s.upload(&segs[&n]);
                s.store.landed(ID, ACTOR, 1, position(n)).unwrap();
            }
        }
        let late: Vec<u64> = ((uploaded + 1)..=count)
            .take(rng.below(count - uploaded + 1) as usize)
            .collect();
        {
            let mut o = x.out.lock().unwrap();
            o.acknowledged = x.acknowledged.len();
            o.above_bucket = (count - uploaded) as usize;
        }
        if case == TakeCase::ParkedWake {
            // Drained once every write landed (as the uploader marks it),
            // then parked: out of the cell, its record unwritten.
            if uploaded == count {
                hold_cell::drained(&owner).unwrap();
            }
            let parked = hold_cell::end(&owner).unwrap();
            let drained = parked.head.peers.drained;
            let woken = a
                .acquire_naming(
                    KEY,
                    || true,
                    async || Ok(1),
                    |_, _| Ok(None),
                    Naming {
                        witness: chosen_witness("a"),
                        drained_own: drained.then_some(parked.generation),
                    },
                )
                .await
                .unwrap();
            assert_eq!(woken.head.peers.tail.is_none(), drained);
            assert_eq!(woken.head.peers.witness.is_some(), drained);
            if drained {
                x.out.lock().unwrap().drained_wakes += 1;
            }
            // A wake with a backlog: the writes still in flight land (in
            // order, as the uploader sends them, one at a time); the same
            // process resolves its own witness.
            let landed = uploaded + rng.below(count - uploaded + 1);
            for n in (uploaded + 1)..=landed {
                state.lock().unwrap().upload(&segs[&n]);
            }
            let cell = Mutex::new(Some(woken));
            let valid = Arc::new(AtomicBool::new(true));
            let served = resolve_and_serve(
                &state,
                &cell,
                &valid,
                None,
                &x.out,
                &x.acknowledged,
                &x.loss_accepted,
            )
            .await;
            if served.is_err() {
                // Its restore was behind the listings: released keeping
                // its tail, and woken again.
                let held = hold_cell::end(&cell).unwrap();
                assert_eq!(fresh(&a).release(&held).await, Released::Released);
                x.check_record();
                x.pause_after_wait().await;
                x.settled("a", "i1").await;
            }
            x.check_record();
            return std::mem::take(&mut *x.out.lock().unwrap());
        }
        // The owner stops: no release. Or, before a loss accepted on some
        // seeds, its hold ends verified with a backlog and its release is
        // written: a complete recorded head the bucket lacks, beside the
        // tail (what accepting the loss must clear too).
        let complete_head = case == TakeCase::LossAccepted && rng.chance(50);
        if complete_head {
            hold_cell::verify(&owner, || true, rh::Position::Empty).unwrap();
            hold_cell::acknowledge_on_witness(
                &owner,
                || true,
                Some(rh::Position::Known {
                    generation: 1,
                    txid: count,
                    checksum: count * 7,
                }),
            )
            .unwrap();
            let ended = hold_cell::end(&owner).unwrap();
            assert_eq!(fresh(&a).release(&ended).await, Released::Released);
            let released = mem.record().unwrap();
            assert!(released.tail().is_some());
            assert!(matches!(
                released.recorded.unwrap().head,
                rh::Position::Known { .. }
            ));
            x.out.lock().unwrap().complete_heads += 1;
        } else {
            drop(hold_cell::end(&owner));
        }
        mem.restarted("a", "i9");
        // Its late uploads land while what follows runs (LateUploads), or
        // before it (every other case, on some seeds).
        let mut landing = Some({
            let state = Arc::clone(&state);
            let out = Arc::clone(&x.out);
            let spread = if case == TakeCase::LateUploads { 20 } else { 2 };
            let late: Vec<Append> = late.iter().map(|n| segs[n].clone()).collect();
            madsim::task::spawn(async move {
                for a in late {
                    let ms = state.lock().unwrap().rng.below(spread);
                    sleep(Duration::from_millis(ms)).await;
                    state.lock().unwrap().upload(&a);
                    out.lock().unwrap().late_landed += 1;
                }
            })
        });
        if case != TakeCase::LateUploads
            && let Some(landing) = landing.take()
        {
            landing.await.unwrap();
        }

        let taker = |node: &str, instance: &str| owners(&mem, node, instance, OwnersFault::None);
        match case {
            TakeCase::ParkedWake | TakeCase::LateEarlierGeneration | TakeCase::ReleasedUnused => {
                unreachable!("returned above")
            }
            TakeCase::WitnessTakes | TakeCase::LateUploads | TakeCase::LargeTenure => {
                let node = if case == TakeCase::WitnessTakes {
                    "w"
                } else {
                    "b"
                };
                if x.settled(node, "j1").await {
                    assert!(
                        mutant != Mutant::None || !mem.record().unwrap().carries(),
                        "a resolved hold releases neither"
                    );
                }
            }
            TakeCase::TwoTakers => {
                let t1 = taker("b", "j1");
                let cell1 = Arc::new(Mutex::new(Some(take(&t1).await)));
                let valid1 = Arc::new(AtomicBool::new(true));
                let first = {
                    let (state, cell1, valid1, out, loss) = (
                        Arc::clone(&state),
                        Arc::clone(&cell1),
                        Arc::clone(&valid1),
                        Arc::clone(&x.out),
                        Arc::clone(&x.loss_accepted),
                    );
                    let acknowledged = x.acknowledged.clone();
                    madsim::task::spawn(async move {
                        resolve_and_serve(&state, &cell1, &valid1, None, &out, &acknowledged, &loss)
                            .await
                    })
                };
                // Its process is replaced while it resolves.
                sleep(Duration::from_millis(rng.below(6))).await;
                valid1.store(false, Ordering::SeqCst);
                mem.restarted("b", "j1-again");
                x.out.lock().unwrap().concurrent += 1;
                x.settled("c", "k1").await;
                let _ = first.await.unwrap();
            }
            TakeCase::SilentThenBack | TakeCase::LossAccepted | TakeCase::PoisonedStore => {
                match case {
                    TakeCase::SilentThenBack => state.lock().unwrap().store_up = false,
                    // The witness's node back with another disk.
                    TakeCase::LossAccepted => {
                        state.lock().unwrap().store =
                            open_store(MemoryDisk::default(), OTHER_ID, mutant)
                    }
                    // Its disk fails at the seal's mark (the file's sync).
                    _ => state.lock().unwrap().disk.fail(2, false),
                }
                let t = taker("b", "j1");
                let cell = Mutex::new(Some(take(&t).await));
                let valid = Arc::new(AtomicBool::new(true));
                let waited = resolve_and_serve(
                    &state,
                    &cell,
                    &valid,
                    None,
                    &x.out,
                    &x.acknowledged,
                    &x.loss_accepted,
                )
                .await;
                let expected = match case {
                    TakeCase::PoisonedStore => matches!(waited, Err(Unresolved::Behind)),
                    _ => matches!(waited, Err(Unresolved::Silent(_))),
                };
                if expected {
                    x.out.lock().unwrap().waits += 1;
                    if case == TakeCase::PoisonedStore {
                        x.out.lock().unwrap().poisoned_waits += 1;
                    }
                    // Released keeping the tail (rule 3).
                    let held = hold_cell::end(&cell).unwrap();
                    assert_eq!(fresh(&t).release(&held).await, Released::Released);
                    assert!(mem.record().unwrap().tail().is_some());
                    x.check_record();
                    match case {
                        TakeCase::SilentThenBack => state.lock().unwrap().store_up = true,
                        TakeCase::PoisonedStore => state.lock().unwrap().restart(),
                        _ => {
                            // The operator accepts the loss.
                            let before = mem.record().unwrap();
                            let given =
                                takeover::accept_loss(&mem, KEY, |_| true, async |_, _| Ok(true))
                                    .await
                                    .unwrap();
                            assert!(matches!(given, Loss::Accepted(_)), "{given:?}");
                            let after = mem.record().unwrap();
                            assert_eq!(after.holder, None);
                            assert_eq!(after.generation, before.generation + 1);
                            assert_eq!(after.recorded, Some(rh::RecordedHead::UNKNOWN));
                            x.loss_accepted.store(true, Ordering::SeqCst);
                            x.out.lock().unwrap().losses_accepted += 1;
                            // No recorded head left to wait for (ADR 0035).
                            let t = taker("c", "k0");
                            let hold = fresh(&t)
                                .acquire(KEY, || true, async || Ok(1))
                                .await
                                .unwrap();
                            assert!(hold.head.peers.tail.is_none());
                            assert!(
                                hold.head
                                    .inherited
                                    .is_none_or(|r| !matches!(r.head, rh::Position::Known { .. })),
                                "{:?}",
                                hold.head.inherited
                            );
                            assert_eq!(fresh(&t).release(&hold).await, Released::Released);
                        }
                    }
                    x.settled("c", "k1").await;
                } else {
                    // A mutant served it, or answered otherwise.
                    assert!(mutant != Mutant::None, "{waited:?}");
                }
            }
            TakeCase::StopsMidUpload => {
                let t = taker("b", "j1");
                let cell = Mutex::new(Some(take(&t).await));
                let valid = Arc::new(AtomicBool::new(true));
                let stop = rng.below(count - uploaded + 1) as usize;
                let stopped = resolve_and_serve(
                    &state,
                    &cell,
                    &valid,
                    Some(stop),
                    &x.out,
                    &x.acknowledged,
                    &x.loss_accepted,
                )
                .await;
                if stopped.is_err() {
                    // It stops: no release.
                    drop(hold_cell::end(&cell));
                    mem.restarted("b", "j1-again");
                    x.check_record();
                    x.settled("c", "k1").await;
                }
            }
            TakeCase::RestartAfterLanded => {
                // The taker resolves (the store is told its tail landed),
                // the store restarts, and the taker stops before its
                // restore.
                let t = taker("b", "j1");
                let cell = Mutex::new(Some(take(&t).await));
                let tail = cell
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|h| h.head.peers.tail)
                    .unwrap();
                let mut calls = Calls {
                    state: &state,
                    out: &x.out,
                    valid: Arc::new(AtomicBool::new(true)),
                    stop_after: None,
                    uploads: 0,
                };
                let resolved = takeover::resolve_with(
                    &tail,
                    ACTOR,
                    &mut calls,
                    || hold_cell::acknowledge(&cell, || true, None),
                    mutant.takeover(),
                )
                .await;
                if resolved.is_ok() {
                    x.out.lock().unwrap().restarted_after_landed += 1;
                }
                state.lock().unwrap().restart();
                drop(hold_cell::end(&cell));
                mem.restarted("b", "j1-again");
                x.check_record();
                x.settled("c", "k1").await;
            }
            TakeCase::LossRacesRetry => {
                state.lock().unwrap().store_up = false;
                let t = taker("b", "j1");
                let cell = Mutex::new(Some(take(&t).await));
                let valid = Arc::new(AtomicBool::new(true));
                let waited = resolve_and_serve(
                    &state,
                    &cell,
                    &valid,
                    None,
                    &x.out,
                    &x.acknowledged,
                    &x.loss_accepted,
                )
                .await;
                if !matches!(waited, Err(Unresolved::Silent(_))) {
                    // Only a mutant serves without its store.
                    assert!(mutant != Mutant::None, "{waited:?}");
                    return std::mem::take(&mut *x.out.lock().unwrap());
                }
                let held = hold_cell::end(&cell).unwrap();
                assert_eq!(fresh(&t).release(&held).await, Released::Released);
                x.check_record();
                let back = rng.chance(50);
                if back {
                    state.lock().unwrap().store_up = true;
                }
                // The operator accepts the loss, again until it lands or
                // the actor serves, while the next taker retries: the
                // holder `c` is free only by the evidence an acquisition
                // needs, which it never is while it runs.
                let served = Arc::new(AtomicBool::new(false));
                let operator = {
                    let (mem, loss, served, out) = (
                        mem.clone(),
                        Arc::clone(&x.loss_accepted),
                        Arc::clone(&served),
                        Arc::clone(&x.out),
                    );
                    let delay = rng.below(15);
                    madsim::task::spawn(async move {
                        sleep(Duration::from_millis(delay)).await;
                        for _ in 0..20 {
                            if served.load(Ordering::SeqCst) {
                                return;
                            }
                            let given = takeover::accept_loss(
                                &mem,
                                KEY,
                                |_| true,
                                async |node, _| Ok(node != "c"),
                            )
                            .await
                            .unwrap();
                            if matches!(given, Loss::Accepted(_)) {
                                loss.store(true, Ordering::SeqCst);
                                out.lock().unwrap().losses_accepted += 1;
                                return;
                            }
                            sleep(Duration::from_millis(3)).await;
                        }
                    })
                };
                x.out.lock().unwrap().raced_losses += 1;
                let settled = x.settle("c", "k1", true).await;
                served.store(settled.is_ok(), Ordering::SeqCst);
                operator.await.unwrap();
                if settled.is_err() {
                    let loss = x.loss_accepted.load(Ordering::SeqCst);
                    // Down for good and the loss not accepted: it waits.
                    assert!(
                        mutant != Mutant::None || !back,
                        "never served (loss accepted {loss}): {:?}",
                        settled.err()
                    );
                    if back && mutant != Mutant::None {
                        x.violation(STUCK);
                    }
                }
            }
            TakeCase::CoveredBySuccessor => {
                let Ok((generation, t, cell)) = x.settle("b", "j1", false).await else {
                    if mutant == Mutant::None {
                        panic!("the first taker never served");
                    }
                    x.violation(STUCK);
                    return std::mem::take(&mut *x.out.lock().unwrap());
                };
                // It writes at its own generation, then stops unreleased.
                {
                    let mut s = state.lock().unwrap();
                    let chain = History::chain(&s.history.listing_at(u64::MAX)).unwrap_or_default();
                    let (g, txid) = chain.last().copied().unwrap_or((0, 0));
                    let parent = Position {
                        generation: g,
                        txid,
                    };
                    let a = seg(generation, txid + 1, parent, 8);
                    s.upload(&a);
                    x.acknowledged.insert((generation, txid + 1));
                }
                drop(hold_cell::end(&cell));
                drop(t);
                mem.restarted("b", "j1-again");
                // Its witness's store is lost: rule 6 must not need it.
                state.lock().unwrap().store_up = false;
                let before = x.out.lock().unwrap().covered;
                if x.settle("c", "k1", true).await.is_err() {
                    if mutant == Mutant::None {
                        panic!("never covered");
                    }
                } else {
                    assert!(mutant != Mutant::None || x.out.lock().unwrap().covered > before);
                }
            }
        }
        if let Some(landing) = landing {
            landing.await.unwrap();
        }
        // Whatever ran, no record dropped a pointer while acknowledged
        // writes were missing (unless the loss was accepted).
        x.check_record();
        std::mem::take(&mut *x.out.lock().unwrap())
    })
}

/// [`TakeCase::LateEarlierGeneration`].
async fn late_earlier_generation(x: &mut Take, rng: &mut Rng, mutant: Mutant) {
    let state = Arc::clone(&x.state);
    // Generation 1, strict: its writes in the bucket, one more in flight.
    let a0 = owners(&x.mem, "a0", "i0", OwnersFault::None);
    let first = fresh(&a0)
        .acquire(KEY, || true, async || Ok(1))
        .await
        .unwrap();
    assert_eq!(first.generation, 1);
    let k = 1 + rng.below(6);
    {
        let mut s = state.lock().unwrap();
        for n in 1..=k {
            s.upload(&seg(1, n, position(n - 1), 8));
            x.acknowledged.insert((1, n));
        }
    }
    let late = seg(1, k + 1, position(k), 8);
    // It lapses, its upload still in flight.
    drop(first);
    x.mem.restarted("a0", "i0-again");
    // Generation 2 restores at (1, k), names its witness and writes on it.
    let a = owners(&x.mem, "a", "i1", mutant.owners());
    let hold = a
        .acquire_naming(
            KEY,
            || true,
            async || Ok(1),
            |_, _| Ok(None),
            Naming {
                witness: chosen_witness("a"),
                drained_own: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(hold.generation, 2);
    assert_eq!(hold.head.peers.witness, Some(witness_ref()));
    let owner = Mutex::new(Some(hold));
    let writes = rng.below(4);
    let mut parent = position(k);
    let mut held = Vec::new();
    for t in (k + 1)..=(k + writes) {
        let a2 = seg(2, t, parent, 8);
        let answer = state.lock().unwrap().store.append(ID, a2.clone());
        assert_eq!(answer, Ok(Answer::Held));
        hold_cell::acknowledge_on_witness(&owner, || true, None).unwrap();
        x.acknowledged.insert((2, t));
        parent = a2.segment;
        held.push(a2);
    }
    // Some of them landed, on some seeds.
    let landed = if rng.chance(30) {
        rng.below(held.len() as u64 + 1) as usize
    } else {
        0
    };
    {
        let mut s = state.lock().unwrap();
        for a2 in &held[..landed] {
            s.upload(a2);
            s.store.landed(ID, ACTOR, 2, a2.segment).unwrap();
        }
    }
    {
        let mut o = x.out.lock().unwrap();
        o.acknowledged = x.acknowledged.len();
        o.above_bucket = held.len() - landed;
        o.late_earlier += 1;
    }
    // Its node is lost before the rest land.
    drop(hold_cell::end(&owner));
    x.mem.restarted("a", "i9");
    // A first taker on some seeds seals and stops before uploading,
    // before the late segment lands.
    let late_first = rng.chance(50);
    if !late_first {
        let t = owners(&x.mem, "b", "j1", OwnersFault::None);
        let cell = Mutex::new(Some(take(&t).await));
        let valid = Arc::new(AtomicBool::new(true));
        let _ = resolve_and_serve(
            &state,
            &cell,
            &valid,
            Some(0),
            &x.out,
            &x.acknowledged,
            &x.loss_accepted,
        )
        .await;
        drop(hold_cell::end(&cell));
        x.mem.restarted("b", "j1-again");
        x.check_record();
    }
    // The late segment lands, now or while the next taker resolves.
    let landing = {
        let state = Arc::clone(&state);
        let out = Arc::clone(&x.out);
        let delay = if late_first { 0 } else { rng.below(10) };
        madsim::task::spawn(async move {
            sleep(Duration::from_millis(delay)).await;
            state.lock().unwrap().upload(&late);
            out.lock().unwrap().late_landed += 1;
        })
    };
    let landing = if late_first {
        landing.await.unwrap();
        None
    } else {
        Some(landing)
    };
    x.settled("c", "k1").await;
    if let Some(landing) = landing {
        landing.await.unwrap();
    }
    x.check_record();
}

#[test]
fn every_takeover_keeps_what_was_acknowledged_or_waits() {
    let count = seeds();
    let mut cases = BTreeSet::new();
    let mut total = TakeOutcome::default();
    for seed in 0..count {
        let out = take_simulate(seed, Mutant::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        cases.insert(TAKE_CASES[seed as usize % TAKE_CASES.len()]);
        total.acknowledged += out.acknowledged;
        total.above_bucket += out.above_bucket;
        total.uploaded += out.uploaded;
        total.covered += out.covered;
        total.waits += out.waits;
        total.late_landed += out.late_landed;
        total.concurrent += out.concurrent;
        total.losses_accepted += out.losses_accepted;
        total.judged_owed += out.judged_owed;
        total.drained_wakes += out.drained_wakes;
        total.complete_heads += out.complete_heads;
        total.lagged_listings += out.lagged_listings;
        total.late_earlier += out.late_earlier;
        total.restarted_after_landed += out.restarted_after_landed;
        total.no_room += out.no_room;
        total.raced_losses += out.raced_losses;
        total.unused_released += out.unused_released;
        total.poisoned_waits += out.poisoned_waits;
    }
    assert_eq!(cases.len(), TAKE_CASES.len());
    assert!(
        total.uploaded > 0
            && total.covered > 0
            && total.waits > 0
            && total.late_landed > 0
            && total.concurrent > 0
            && total.losses_accepted > 0
            && total.judged_owed > 0
            && total.drained_wakes > 0
            && total.complete_heads > 0
            && total.lagged_listings > 0
            && total.late_earlier > 0
            && total.restarted_after_landed > 0
            && total.no_room > 0
            && total.raced_losses > 0
            && total.unused_released > 0
            && total.poisoned_waits > 0,
        "{total:?}"
    );
    eprintln!("takeovers: {count} seeds, {total:?}");
}

fn take_caught(mutant: Mutant, expected: &'static str) {
    let mut first = None;
    let mut count = 0;
    for seed in 0..seeds() {
        if take_simulate(seed, mutant).violation == Some(expected) {
            first.get_or_insert(seed);
            count += 1;
        }
    }
    assert!(count > 0, "{mutant:?} was never caught");
    eprintln!(
        "{mutant:?}: {count}/{} seeds caught, first seed {}: {expected}",
        seeds(),
        first.unwrap()
    );
}

/// #622: a sweep that takes a later tenure in the record as enough drops
/// what that record's tail still owes.
#[test]
fn a_tenure_over_whatever_the_tail_is_caught() {
    take_caught(Mutant::OverByGeneration, OVER_TOO_EARLY);
}

#[test]
fn rule_6_at_the_tails_own_generation_is_caught() {
    take_caught(
        Mutant::Takeover(TakeoverFault::CoveredAtItsGeneration),
        SERVED_SHORT,
    );
}

/// The store drops what it was told landed: a taker that stops before its
/// uploads leaves the next one a store that refuses the bucket's head as
/// behind (the store's own check), so the actor waits for ever, or, had
/// the store not checked, serves short.
#[test]
fn telling_the_store_before_uploading_is_caught() {
    take_caught(Mutant::Takeover(TakeoverFault::LandedFirst), STUCK);
}

/// A refusal by the named store (a poisoned disk) read as an empty tail.
#[test]
fn a_refusal_read_as_an_empty_tail_is_caught() {
    take_caught(Mutant::Takeover(TakeoverFault::FailedAsEmpty), SERVED_SHORT);
}

/// A restore that does not list again until it reaches what the
/// resolution uploaded serves a listing behind it.
#[test]
fn a_restore_that_does_not_reach_the_tail_is_caught() {
    take_caught(Mutant::NoReach, SERVED_SHORT);
}

/// A hold marked resolved before its restore is verified: one whose
/// restore then fails releases without its tail, and the next restores a
/// listing behind the uploads.
#[test]
fn a_tail_marked_resolved_before_verify_is_caught() {
    take_caught(Mutant::ResolvedEarly, SERVED_SHORT);
}

/// The store's seal as it was: a head of an earlier generation (a late
/// segment of the generation the tenure restored from) is always behind,
/// and the actor waits for ever.
#[test]
fn a_late_segment_of_an_earlier_generation_is_caught() {
    take_caught(Mutant::EarlierHeadIsBehind, STUCK);
}

/// A store that holds a tenure without bound answers a seal no node can
/// read.
#[test]
fn a_tenure_without_bound_is_caught() {
    take_caught(Mutant::NoTenureCap, ANSWER_TOO_LARGE);
}

/// A hold acquired naming a witness that starts undrained releases a
/// pointer when its restore fails.
#[test]
fn an_undrained_named_hold_is_caught() {
    take_caught(Mutant::NamedUndrained, UNUSED_POINTER);
}

// ---------------------------------------------------------------------
// The holder's second write of its record, and a level that comes back.
// ---------------------------------------------------------------------

use wasmkeep_cluster::backlog::NotNow;
use wasmkeep_cluster::hold_cell::NoRewrite;
use wasmkeep_cluster::local_heads::{self, Proof};
use wasmkeep_cluster::node_lease::{AcquireError, Rewritten};

/// The second store, on node `v`.
const ID_B: StoreId = StoreId([3; 16]);
/// The store of `w` once its data directory was replaced.
const ID_C: StoreId = StoreId([4; 16]);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RwCase {
    /// The level ends, the backlog empties, and the level comes back on
    /// the same store, with calls of before it arriving after.
    Resume,
    /// A taker reads the record on either side of the rewrite's landing.
    TakeoverRace,
    /// A taker that acquired over the old record seals the old store while
    /// the holder's open and its write are in flight.
    SealRace,
    /// The owner stops between the record write and the first append on
    /// the new store; the taker has no local evidence and its listings are
    /// behind the bucket.
    KillAfterRecord,
    /// The owner stops after its last landing and before the rewrite.
    KillBeforeRecord,
    /// A taker and an operator hold the old bytes across two rewrites.
    StaleRead,
    /// The tenure's witnesses flap: one store, another, the first again.
    Flap,
    /// The rewrite's answer is lost, or the write is given up on and lands
    /// late or never.
    LostReply,
    /// The hold ends while its rewrite is unresolved, and is released.
    ReleaseDuringAttempt,
    /// A hold that carried a tail resolved it and drops it; the owner
    /// stops before, during or after that rewrite.
    TailDropped,
    /// The level ends with segments queued: no rewrite until they landed.
    BacklogLeft,
    /// The hold ends while its rewrite is being sent: its release waits
    /// for that write, then finds what it wrote.
    ReleaseRacesRewrite,
    /// A `peer-held` tenure acquired while the view still lists a node
    /// that stopped (#579): the store that node had is replaced, and the
    /// owner stops before its restore is verified, after it and before its
    /// record names a store, or after naming one and acknowledging on it.
    NamedAfterRestore,
    /// A tenure acquired with no witness (#581) names one after its
    /// restore, the first try of that write still in flight; that store
    /// leaves with no other to name, and the tenure writes "no witness"
    /// (#681). Another store is named, the first try again in flight, and
    /// leaves too with nothing acknowledged since: a second "no witness"
    /// would have the bytes of the first, so the tenure is spent. The late
    /// copies land, or not, on whatever the record is; the owner stops and
    /// the takeover seals the store the record names, still there.
    NoneOnceAfterNaming,
    /// A takeover tenure inherits a known head from a released record
    /// (#684): its acquired record names no witness, with the inherited
    /// `set-at`. It names a store after its restore, the first try of that
    /// write still in flight, and that store leaves with nothing
    /// acknowledged: the "no witness" it writes then carries the acquired
    /// record's head, so `set-at` (the generation) is the only line that
    /// differs from the acquired record. The late copy never lands on it.
    TakenOverNoneOnce,
    /// A tenure names its witness after its first writes, and its record says how
    /// far it had got. It goes on, snapshots, and collects the object at that
    /// head. Its last writes are on the witness only, one of them perhaps landed
    /// by its owner after all, when it stops.
    CollectedHead,
    /// A tenure writes on without its backlog ever being empty, and copies its
    /// database for a snapshot at its head, which only the witness has yet. The
    /// snapshot is sent once the segment there landed, others queued behind it,
    /// and collects below it. The owner stops at any point of that.
    SteadyWrites,
}
/// The cases [`rewrite_simulate`] picks from by seed. The case of #579
/// runs on its own seeds ([`rewrite_simulate_in`]), so that adding it left
/// every other case on the seeds it had.
const RW_CASES: [RwCase; 12] = [
    RwCase::Resume,
    RwCase::TakeoverRace,
    RwCase::SealRace,
    RwCase::KillAfterRecord,
    RwCase::KillBeforeRecord,
    RwCase::StaleRead,
    RwCase::Flap,
    RwCase::LostReply,
    RwCase::ReleaseDuringAttempt,
    RwCase::TailDropped,
    RwCase::BacklogLeft,
    RwCase::ReleaseRacesRewrite,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RwMutant {
    None,
    /// A record is written again with segments still queued.
    BacklogLeft,
    /// A taker's acquisition is not conditional on the record it read.
    AcquireUnconditional,
    /// The level is on from the open, before the record names the store.
    LevelAtOpen,
    /// A tenure names a store it named before.
    NamedAgain,
    /// Telling a store where the bucket is creates the tenure there.
    OpenCreates,
    /// The rewritten record keeps the head its hold inherited.
    KeepsHead,
    /// The level comes back on the old store while a rewrite is
    /// unresolved.
    LevelWhileUnresolved,
    /// An answer asked before a resume is taken as one of the new level.
    NamingUnchecked,
    /// A release on a version its hold's own rewrite replaced.
    StaleRelease,
    /// A release sent while its hold's rewrite is still being sent.
    ReleaseDoesNotWait,
    /// A tenure writes "no witness" a second time.
    NoneAgain,
    /// A `peer-held` acquisition names its witness in the record it
    /// writes, before its restore.
    NamedAtAcquisition,
    /// A rewritten record keeps the `set-at` its tenure acquired with.
    KeepsSetAt,
    /// A taker that finds the recorded head proven asks no store for the tail.
    HeadForTail,
    /// A snapshot is sent once its position is acknowledged, on the witness, as
    /// if that said that the bucket has it.
    SnapshotAtAcknowledged,
}
impl RwMutant {
    fn owner(self) -> OwnersFault {
        match self {
            Self::BacklogLeft => OwnersFault::RewriteWithBacklog,
            Self::NamedAgain => OwnersFault::NamesAgain,
            Self::NoneAgain => OwnersFault::NoneAgain,
            Self::KeepsHead => OwnersFault::RewriteKeepsHead,
            Self::StaleRelease => OwnersFault::ReleaseIgnoresAttempt,
            _ => OwnersFault::None,
        }
    }
    fn taker(self) -> OwnersFault {
        match self {
            Self::AcquireUnconditional => OwnersFault::AcquireUnconditional,
            Self::KeepsSetAt => OwnersFault::RewriteKeepsSetAt,
            _ => OwnersFault::None,
        }
    }
    fn queue(self) -> Fault {
        match self {
            Self::BacklogLeft => Fault::WithBacklog,
            Self::LevelAtOpen | Self::LevelWhileUnresolved => Fault::LevelDuringAttempt,
            Self::NamingUnchecked => Fault::NamingUnchecked,
            _ => Fault::None,
        }
    }
    fn store(self) -> Mutation {
        match self {
            Self::OpenCreates => Mutation::LandedCreates,
            _ => Mutation::None,
        }
    }
}

const STALE_ENDED: &str = "an answer asked before a resume ended the level that came back";
const NEVER_RELEASED: &str = "a record names a hold that ended, for good";
const STALE_LANDED: &str = "a write conditioned on a record of before landed";
const SNAPSHOT_ALONE: &str = "a snapshot is in the bucket without the segment at its position";
const TWO_WRITERS: &str = "a release was sent while its hold's rewrite was being sent";

#[derive(Debug, Default)]
struct RwOut {
    violation: Option<&'static str>,
    acknowledged: usize,
    /// Rewrites known to have landed, naming a witness and naming none.
    written: usize,
    written_none: usize,
    unresolved: usize,
    superseded: usize,
    resumes: usize,
    /// Refusals of the real rules.
    spent: usize,
    backlog_refused: usize,
    moved: usize,
    early_level_refused: usize,
    unresolved_level_refused: usize,
    /// Writes in flight that landed late, and that never could.
    late_landed: usize,
    late_dead: usize,
    lagged_listings: usize,
    behind_waits: usize,
    adopted: usize,
    stale_answers: usize,
    late_appends_refused: usize,
    /// A taker's conditional write that met a record written since.
    raced: usize,
    stale_refused: usize,
    served: usize,
    served_from_new: usize,
    tails_dropped: usize,
    /// Releases that waited for their hold's rewrite, and found it landed.
    waited: usize,
    /// Takeovers of a tenure lost before it named a store: no tail.
    unnamed_taken: usize,
    /// Recorded heads proven by what their collector left.
    collected: usize,
    /// Snapshots sent with segments queued behind theirs.
    snapshots_behind: usize,
}

/// The stores and the actor's history.
struct RwState {
    stores: Vec<(StoreId, Store<MemoryDisk>, bool)>,
    history: History,
    rng: Rng,
    lag: u64,
    last_visible: u64,
}
impl RwState {
    fn store(&mut self, id: StoreId) -> Option<&mut Store<MemoryDisk>> {
        self.stores
            .iter_mut()
            .find(|(i, _, up)| *i == id && *up)
            .map(|(_, s, _)| s)
    }
    fn tenures(&self, id: StoreId) -> usize {
        self.stores
            .iter()
            .find(|(i, _, _)| *i == id)
            .map_or(0, |(_, s, _)| s.tenures())
    }
    fn set_up(&mut self, id: StoreId, up: bool) {
        if let Some(s) = self.stores.iter_mut().find(|(i, _, _)| *i == id) {
            s.2 = up;
        }
    }
    /// When a listing first shows an upload made now, if it lags.
    fn visible(&mut self) -> u64 {
        let at = (now_ms() + self.rng.below(self.lag + 1)).max(self.last_visible);
        self.last_visible = at;
        at
    }
    fn upload(&mut self, a: &Append, lagged: bool) {
        let visible = if lagged { self.visible() } else { now_ms() };
        let a = to_cw(a);
        self.history.upload(a.segment, a.parent, &a.bytes, visible);
    }
}

fn witness_at(node: &str, id: StoreId) -> rh::Witness {
    rh::Witness {
        node: rh::NodeName::new(node).unwrap(),
        store: rh::StoreId(id.0),
    }
}

/// The position of a segment as a recorded head names it.
fn recorded(generation: u64, txid: u64) -> rh::Position {
    if txid == 0 {
        rh::Position::Empty
    } else {
        rh::Position::Known {
            generation,
            txid,
            checksum: txid * 7,
        }
    }
}

/// One taker's view of the bucket and the stores.
struct RwCalls {
    state: Arc<Mutex<RwState>>,
    valid: bool,
}
impl RwCalls {
    async fn pause(&self) {
        let ms = self.state.lock().unwrap().rng.below(4);
        sleep(Duration::from_millis(ms)).await;
    }
}
impl TailCalls for RwCalls {
    async fn listing(&mut self) -> Result<Listing, String> {
        self.pause().await;
        Ok(self.state.lock().unwrap().history.listing_at(now_ms()))
    }
    async fn seal(
        &mut self,
        tail: &rh::Tail,
        head: cw::Position,
    ) -> Result<takeover::Sealed, takeover::Silence> {
        self.pause().await;
        let id = StoreId(tail.store.0);
        let mut s = self.state.lock().unwrap();
        let Some(store) = s.store(id) else {
            return Err(takeover::Silence::NoAnswer("down".into()));
        };
        let answer = match store.seal(id, ACTOR, tail.generation, from_cw(head)) {
            Ok(entries) => Message::Tail { store: id, entries },
            Err(_) => Message::Failed { store: id },
        };
        drop(s);
        let bytes = answer.encode().unwrap();
        let answer = cw::codec::Message::decode(&bytes).unwrap();
        takeover::sealed(answer, cw::StoreId(tail.store.0))
    }
    async fn upload(&mut self, a: &cw::Append) -> Result<(), String> {
        self.pause().await;
        let mut s = self.state.lock().unwrap();
        let visible = s.visible();
        s.history.upload(a.segment, a.parent, &a.bytes, visible);
        if self.valid {
            Ok(())
        } else {
            Err("the hold lapsed".into())
        }
    }
    async fn landed(&mut self, tail: &rh::Tail, at: cw::Position) -> Result<(), takeover::Silence> {
        self.pause().await;
        let id = StoreId(tail.store.0);
        let mut s = self.state.lock().unwrap();
        let Some(store) = s.store(id) else {
            return Err(takeover::Silence::NoAnswer("down".into()));
        };
        store
            .landed(id, ACTOR, tail.generation, from_cw(at))
            .map_err(|e| takeover::Silence::Failed(format!("{e:?}")))
    }
}

/// What a schedule shares.
#[derive(Clone)]
struct Rw {
    mem: Mem,
    state: Arc<Mutex<RwState>>,
    out: Arc<Mutex<RwOut>>,
    acknowledged: Arc<Mutex<BTreeSet<(u64, u64)>>>,
    mutant: RwMutant,
}
impl Rw {
    fn violation(&self, v: &'static str) {
        self.out.lock().unwrap().violation.get_or_insert(v);
    }
    /// No tenure with acknowledged writes above the bucket is over
    /// ([`none_over`]).
    fn check_over(&self) {
        let state = self.state.lock().unwrap();
        let acknowledged = self.acknowledged.lock().unwrap();
        let record = self.mem.record();
        if none_over(
            record.as_ref(),
            &state.history,
            &acknowledged,
            takeover::tenure_over,
        )
        .is_none()
        {
            self.violation(OVER_TOO_EARLY);
        }
    }
    fn count(&self, f: impl FnOnce(&mut RwOut)) {
        f(&mut self.out.lock().unwrap());
    }
    fn ack(&self, generation: u64, txid: u64) {
        if self.acknowledged.lock().unwrap().insert((generation, txid)) {
            self.count(|o| o.acknowledged += 1);
        }
    }
    /// Every write still in flight lands now, or is refused for good.
    fn land_late(&self) -> usize {
        let flying = self.mem.in_flight();
        let landed = self.mem.land_late();
        self.count(|o| {
            o.late_landed += landed;
            o.late_dead += flying - landed;
        });
        landed
    }
    /// The record is still the one the holder wrote last: no late copy of
    /// an earlier write of its tenure landed on it.
    async fn record_is_the_holders(&self, h: &Holder) {
        self.check_over();
        let version = h
            .cell
            .lock()
            .unwrap()
            .as_ref()
            .map(|hold| hold.version.clone());
        let found = self.mem.get(KEY).await.unwrap().map(|(_, v)| v);
        if version.is_some() && found != version {
            self.violation(STALE_LANDED);
        }
    }
    /// A taker's acquisition: a conditional write that met a record
    /// written since its read is unresolved, its resolver finds the record
    /// is not its own, and the next attempt reads again.
    async fn acquire(&self, t: &Owners<Mem, SimClock>) -> Option<Hold> {
        for _ in 0..ATTEMPTS {
            match fresh(t).acquire(KEY, || true, async || Ok(1)).await {
                Ok(hold) => {
                    self.check_over();
                    return Some(hold);
                }
                Err(AcquireError::Unresolved { generation, before }) => {
                    self.count(|o| o.raced += 1);
                    let _ = fresh(t)
                        .resolve(KEY, generation, before.as_deref(), false)
                        .await;
                }
                Err(_) => {}
            }
            let ms = self.state.lock().unwrap().rng.below(6);
            sleep(Duration::from_millis(ms)).await;
        }
        None
    }
    /// One taker's hold: its tail resolved with the real steps, then a
    /// restore from a new listing that must reach what the resolution saw
    /// and prove the requirement the hold inherited from the record (the
    /// real proof: its exact position, or a later generation). The head
    /// it verified, or why it could not serve.
    async fn restore(&self, cell: &Mutex<Option<Hold>>) -> Result<rh::Position, Unresolved> {
        let (peers, inherited) = {
            let guard = cell.lock().unwrap();
            let hold = guard.as_ref().ok_or(Unresolved::Late)?;
            (hold.head.peers, hold.head.inherited)
        };
        let mut reach = None;
        // The mutant's look: a floor that the bucket proves already.
        let skips = self.mutant == RwMutant::HeadForTail && {
            let listing = self.state.lock().unwrap().history.listing_at(now_ms());
            let plan = plan_restore(&listing).ok().and_then(|p| p.snapshot);
            plan.is_some_and(|base| {
                local_heads::collected_by_its_holder(inherited.as_ref(), base, &listing)
            })
        };
        let owed = peers.tail.filter(|_| !peers.tail_resolved && !skips);
        if let Some(tail) = owed {
            let mut calls = RwCalls {
                state: Arc::clone(&self.state),
                valid: true,
            };
            let resolved = takeover::resolve(&tail, ACTOR, &mut calls, || {
                hold_cell::acknowledge(cell, || true, None)
            })
            .await;
            reach = Some(match resolved {
                Ok(Resolved::Covered { head }) => head,
                Ok(Resolved::Uploaded { top, .. }) => top,
                Err(e) => return Err(e),
            });
        }
        for _ in 0..RESTORE_LISTINGS {
            let ms = 1 + self.state.lock().unwrap().rng.below(3);
            sleep(Duration::from_millis(ms)).await;
            let listing = self.state.lock().unwrap().history.listing_at(now_ms());
            let Some(chain) = History::chain(&listing) else {
                continue;
            };
            let (generation, txid) = chain.last().copied().unwrap_or((0, 0));
            let head = cw::Position { generation, txid };
            let replayed: Vec<_> = chain
                .iter()
                .map(|&(generation, txid)| (rp::SegmentId { generation, txid }, Some(txid * 7)))
                .collect();
            let verdict = local_heads::prove(inherited.as_ref(), &replayed);
            // As the server: only over a chain that proved nothing.
            let collected = verdict == Proof::Missing
                && listing.snapshots.iter().any(|&base| {
                    chain.first() == Some(&(base.generation, base.txid))
                        && local_heads::collected_by_its_holder(inherited.as_ref(), base, &listing)
                });
            self.count(|o| o.collected += usize::from(collected));
            let proven = verdict == Proof::Proven || collected;
            if proven && reach.is_none_or(|top| takeover::reaches(head, top)) {
                let at = recorded(generation, txid);
                hold_cell::verify(cell, || true, at).map_err(|_| Unresolved::Late)?;
                hold_cell::resolved(cell, || true).map_err(|_| Unresolved::Late)?;
                let acknowledged = self.acknowledged.lock().unwrap().clone();
                let state = self.state.lock().unwrap();
                let short = |k: &(u64, u64)| !state.history.holds(&chain, *k);
                if acknowledged.iter().any(short) {
                    self.violation(SERVED_SHORT);
                }
                return Ok(at);
            }
            self.count(|o| o.lagged_listings += 1);
        }
        Err(Unresolved::Behind)
    }
    /// Takeovers by `node`'s process `instance` until one serves: each
    /// that cannot resolve or restore releases (keeping its tail, and the
    /// requirement it inherited) and the next tries later. The hold that
    /// served, in its cell; `None` if none did.
    async fn take_over(
        &self,
        node: &str,
        instance: &str,
    ) -> Option<(Owners<Mem, SimClock>, Mutex<Option<Hold>>, rh::Position)> {
        let t = owners(&self.mem, node, instance, self.mutant.taker());
        for _ in 0..ATTEMPTS {
            let hold = self.acquire(&t).await?;
            let from_new = hold
                .head
                .peers
                .tail
                .is_some_and(|tail| tail.store.0 == ID_B.0);
            let cell = Mutex::new(Some(hold));
            match self.restore(&cell).await {
                Ok(head) => {
                    self.count(|o| {
                        o.served += 1;
                        o.served_from_new += usize::from(from_new);
                    });
                    return Some((t, cell, head));
                }
                Err(_) => {
                    self.count(|o| o.behind_waits += 1);
                    let held = hold_cell::end(&cell).unwrap();
                    assert_eq!(fresh(&t).release(&held).await, Released::Released);
                    self.check_over();
                    let ms = {
                        let mut s = self.state.lock().unwrap();
                        let most = s.lag + 10;
                        s.rng.below(most)
                    };
                    sleep(Duration::from_millis(ms)).await;
                }
            }
        }
        None
    }
    /// [`Self::take_over`], which must serve while the stores answer.
    async fn taken_over(&self, node: &str, instance: &str) -> bool {
        let served = self.take_over(node, instance).await.is_some();
        if !served {
            if self.mutant == RwMutant::None {
                panic!("a takeover never served, with every store up");
            }
            self.violation(STUCK);
        }
        served
    }
}

/// A holder's tenure: the real `Owners`, hold cell and backlog rules.
struct Holder {
    o: Owners<Mem, SimClock>,
    cell: Mutex<Option<Hold>>,
    queue: Queue<Append>,
    generation: u64,
    /// The last segment written, or what the tenure was restored at.
    head: Position,
    /// What the tenure was restored at.
    base: Position,
    /// The store the level appends to.
    target: Option<StoreId>,
    /// Whether the owner's uploads are listed late.
    lagged: bool,
}
impl Holder {
    /// The first tenure of the actor, by `a`'s process `i1`, naming
    /// `witness`, its restore verified.
    async fn first(x: &Rw, witness: Option<rh::Witness>) -> Self {
        Self::acquired(x, witness, true).await
    }
    /// [`Self::first`], its restore verified only if `verified`.
    async fn acquired(x: &Rw, witness: Option<rh::Witness>, verified: bool) -> Self {
        let o = owners(&x.mem, "a", "i1", x.mutant.owner());
        let hold = o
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
            .expect("the record is free");
        assert_eq!(hold.head.peers.witness, witness);
        let cell = Mutex::new(Some(hold));
        if verified {
            hold_cell::verify(&cell, || true, rh::Position::Empty).unwrap();
        }
        let mut held = Self {
            o,
            cell,
            queue: Queue::new().with_fault(x.mutant.queue()),
            generation: 1,
            head: Position::default(),
            base: Position::default(),
            target: witness.map(|w| StoreId(w.store.0)),
            lagged: false,
        };
        if witness.is_none() {
            held.queue.end_level();
        }
        held.queue.drained_if_empty(&held.cell);
        held
    }
    /// A tenure that took the actor over and serves it, strict.
    fn strict(
        x: &Rw,
        o: Owners<Mem, SimClock>,
        cell: Mutex<Option<Hold>>,
        head: rh::Position,
    ) -> Self {
        let generation = cell.lock().unwrap().as_ref().unwrap().generation;
        let head = match head {
            rh::Position::Known {
                generation, txid, ..
            } => Position { generation, txid },
            _ => Position::default(),
        };
        let mut queue = Queue::new().with_fault(x.mutant.queue());
        queue.end_level();
        Self {
            o,
            cell,
            queue,
            generation,
            head,
            base: head,
            target: None,
            lagged: false,
        }
    }
    fn peers(&self) -> hold_cell::Peers {
        self.cell.lock().unwrap().as_ref().unwrap().head.peers
    }
    fn tell(&self, x: &Rw, txid: u64) {
        let Some(id) = self.target else {
            return;
        };
        let at = Position {
            generation: self.generation,
            txid,
        };
        if let Some(store) = x.state.lock().unwrap().store(id) {
            let _ = store.landed(id, ACTOR, self.generation, at);
        }
    }
    /// One write: queued, sent to the witness while the level lasts, and
    /// acknowledged as the backlog decides. The segment, and what the
    /// witness was asked under.
    fn write(&mut self, x: &Rw) -> (Append, u64) {
        let txid = self.head.txid + 1;
        let a = seg(self.generation, txid, self.head, 9);
        self.head = a.segment;
        let now = now_ms();
        self.queue
            .push(txid, recorded(self.generation, txid), 9, now, a.clone());
        let naming = self.queue.naming();
        let mut reply = cw::WitnessReply::Pending;
        let mut elapsed = Duration::ZERO;
        if !self.queue.level_ended()
            && let Some(id) = self.target
        {
            let owed = self.queue.take_owed();
            let mut s = x.state.lock().unwrap();
            match s.store(id) {
                Some(store) => {
                    if let Some(t) = owed {
                        let at = Position {
                            generation: self.generation,
                            txid: t,
                        };
                        let _ = store.landed(id, ACTOR, self.generation, at);
                    }
                    reply = match store.append(id, a.clone()) {
                        Ok(Answer::Held) => cw::WitnessReply::Held,
                        Ok(Answer::NoRoom) => cw::WitnessReply::NoRoom,
                        Err(_) => cw::WitnessReply::Failed,
                    };
                }
                // No answer within the wait: the level ends.
                None => elapsed = cw::ANSWER_WAIT,
            }
        }
        let decision =
            self.queue
                .answered_under(naming, &self.cell, || true, txid, reply, elapsed, now);
        if decision == cw::Decision::PeerHeld {
            x.ack(self.generation, txid);
        }
        (a, naming)
    }
    /// The oldest segment queued reaches the bucket.
    fn upload(&mut self, x: &Rw) -> bool {
        let Some((txid, a)) = self.queue.front().map(|(t, a)| (t, a.clone())) else {
            return false;
        };
        x.state.lock().unwrap().upload(&a, self.lagged);
        match self.queue.landed(&self.cell, || true, txid) {
            Some(Ok(landed)) => {
                if landed.acknowledged {
                    x.ack(self.generation, txid);
                }
                if landed.held {
                    self.tell(x, txid);
                }
            }
            Some(Err(_)) => {}
            None => panic!("landed out of order"),
        }
        if let Some(owed) = self.queue.take_owed_after_end() {
            self.tell(x, owed);
        }
        true
    }
    fn drain(&mut self, x: &Rw) {
        while self.upload(x) {}
    }
    /// `count` writes, each uploaded at once unless `keep` says to leave
    /// the last ones queued.
    fn writes(&mut self, x: &Rw, count: u64, keep: u64) {
        for n in 0..count {
            self.write(x);
            if n + keep < count {
                self.drain(x);
            }
        }
    }
    /// The level ends: its witness answers an append with an error. That
    /// write waits for the bucket.
    fn level_ends(&mut self, x: &Rw) {
        let Some(id) = self.target else {
            return;
        };
        x.state.lock().unwrap().set_up(id, false);
        self.write(x);
        x.state.lock().unwrap().set_up(id, true);
        assert!(self.queue.level_ended());
    }
    /// Where the bucket is, as the holder tells a store: the tenure's
    /// last landing, or what it was restored at.
    fn bucket_head(&self) -> (Position, Option<u64>) {
        let told = self.queue.bucket_head();
        let at = told.map_or(self.base, |txid| Position {
            generation: self.generation,
            txid,
        });
        (at, told)
    }
    /// Tells store `id` where the bucket is. What it was told, if it
    /// answered.
    fn open(&self, x: &Rw, id: StoreId) -> Option<Option<u64>> {
        let (at, told) = self.bucket_head();
        let mut s = x.state.lock().unwrap();
        let store = s.store(id)?;
        store
            .landed(id, ACTOR, self.generation, at)
            .is_ok()
            .then_some(told)
    }
    /// The level comes back on the store the record names.
    fn resume(&mut self, x: &Rw) -> Result<u64, NotNow> {
        let id = StoreId(self.peers().witness.ok_or(NotNow::Late)?.store.0);
        let told = self.open(x, id).ok_or(NotNow::Late)?;
        let naming = self.queue.resume(&self.cell, || true, told)?;
        self.target = Some(id);
        x.count(|o| o.resumes += 1);
        Ok(naming)
    }
    /// The first step of a rewrite naming `witness`: the backlog's rule,
    /// then the hold's.
    fn begin(&mut self, x: &Rw, witness: Option<rh::Witness>) -> Result<(), NoRewrite> {
        if let Err(why) = self.queue.rewritable() {
            assert_ne!(why, NotNow::LevelOn, "a rewrite with the level on");
            x.count(|o| o.backlog_refused += 1);
            return Err(NoRewrite::Backlog);
        }
        match fresh(&self.o).rewriting(&self.cell, || true, witness) {
            Ok(_) => Ok(()),
            Err(why) => {
                if why == NoRewrite::Spent {
                    x.count(|o| o.spent += 1);
                }
                Err(why)
            }
        }
    }
    /// Sends the attempt, delivered as `delivery`. Once it is known to
    /// have landed the level starts on the store it names.
    async fn send(&mut self, x: &Rw, delivery: Delivery) -> Rewritten {
        x.mem.deliver_next(delivery);
        let sent = fresh(&self.o).rewrite(&self.cell, || true).await;
        x.mem.deliver_next(Delivery::Prompt);
        match sent {
            Rewritten::Written => {
                let witness = self.peers().witness;
                x.count(|o| {
                    o.written += usize::from(witness.is_some());
                    o.written_none += usize::from(witness.is_none());
                });
                self.target = witness.map(|w| StoreId(w.store.0));
                if witness.is_some() {
                    self.queue
                        .renamed(&self.cell, || true)
                        .expect("a confirmed rewrite starts its level");
                }
            }
            Rewritten::Unresolved => x.count(|o| o.unresolved += 1),
            Rewritten::Superseded => x.count(|o| o.superseded += 1),
            Rewritten::NotSent => {}
        }
        sent
    }
    /// A whole rewrite to `witness`: begun, the store opened, sent.
    /// `None`: refused, or its store did not answer.
    async fn rewrite(
        &mut self,
        x: &Rw,
        witness: Option<rh::Witness>,
        delivery: Delivery,
    ) -> Option<Rewritten> {
        self.begin(x, witness).ok()?;
        if let Some(w) = witness
            && self.open(x, StoreId(w.store.0)).is_none()
        {
            assert!(hold_cell::rewrite_dropped(&self.cell));
            return None;
        }
        Some(self.send(x, delivery).await)
    }
    /// The owner's process stops: its node is back under another instance,
    /// and its record is free.
    fn stop(&self, x: &Rw) {
        let node = self.o.node().to_owned();
        x.mem
            .restarted(&node, &format!("{}-gone", self.o.instance()));
    }
}

fn rewrite_simulate(seed: u64, mutant: RwMutant) -> RwOut {
    rewrite_simulate_in(seed, mutant, RW_CASES[seed as usize % RW_CASES.len()])
}

fn rewrite_simulate_in(seed: u64, mutant: RwMutant, case: RwCase) -> RwOut {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let mut rng = Rng::new(seed ^ 0x0d13);
        let open = |id: StoreId| {
            let mut store = Store::open(MemoryDisk::default(), id, STORE_BYTES).unwrap();
            store.mutate(mutant.store());
            (id, store, true)
        };
        let x = Rw {
            mem: Mem::new(seed),
            state: Arc::new(Mutex::new(RwState {
                stores: vec![open(ID), open(ID_B)],
                history: History::default(),
                rng: Rng::new(seed ^ 0x0a51),
                lag: 0,
                last_visible: 0,
            })),
            out: Arc::default(),
            acknowledged: Arc::default(),
            mutant,
        };
        x.mem.restarted("a", "i1");
        x.mem.restarted("b", "j1");
        x.mem.restarted("p", "i0");
        let a_ref = witness_at("w", ID);
        let b_ref = witness_at("v", ID_B);

        match case {
            RwCase::Resume => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                // The level ends at a write whose append is still on its
                // way: it reaches the store, and is answered, only after
                // the level came back.
                x.state.lock().unwrap().set_up(ID, false);
                let (late, asked_under) = h.write(&x);
                x.state.lock().unwrap().set_up(ID, true);
                assert!(h.queue.level_ended());
                h.writes(&x, rng.below(3), 0);
                h.drain(&x);
                // A write between telling the store and the level coming
                // back moves the bucket's head: the store is told again.
                if rng.chance(40) && mutant == RwMutant::None {
                    let told = h.open(&x, ID).unwrap();
                    h.write(&x);
                    assert_eq!(h.queue.resume(&h.cell, || true, told), Err(NotNow::Backlog));
                    h.drain(&x);
                    assert_eq!(h.queue.resume(&h.cell, || true, told), Err(NotNow::Moved));
                    x.count(|o| o.moved += 1);
                }
                h.resume(&x).expect("the level comes back");
                // The append of before: at or below what the store was told
                // landed.
                if let Some(store) = x.state.lock().unwrap().store(ID) {
                    assert!(store.append(ID, late.clone()).is_err());
                    x.count(|o| o.late_appends_refused += 1);
                }
                // Its answer, an error: of an earlier naming.
                h.queue.answered_under(
                    asked_under,
                    &h.cell,
                    || true,
                    late.segment.txid,
                    cw::WitnessReply::Failed,
                    Duration::ZERO,
                    now_ms(),
                );
                x.count(|o| o.stale_answers += 1);
                if h.queue.level_ended() {
                    x.violation(STALE_ENDED);
                }
                // A landing told before the resume, arriving now.
                h.tell(&x, late.segment.txid);
                let kept = 1 + rng.below(2);
                h.writes(&x, kept + rng.below(2), kept);
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
            RwCase::TakeoverRace => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                if rng.chance(50) {
                    // The rewrite is given up on, the owner stops, and the
                    // write lands while a taker acquires.
                    assert_eq!(
                        h.rewrite(&x, Some(b_ref), Delivery::Abandoned).await,
                        Some(Rewritten::Unresolved)
                    );
                    h.stop(&x);
                    let landing = {
                        let x = x.clone();
                        let delay = rng.below(30);
                        madsim::task::spawn(async move {
                            sleep(Duration::from_millis(delay)).await;
                            x.land_late();
                        })
                    };
                    x.taken_over("b", "j1").await;
                    landing.await.unwrap();
                } else {
                    // A taker read the old record; the rewrite lands and is
                    // confirmed, writes are acknowledged on the new store,
                    // and the owner stops: all before the taker goes on.
                    x.mem.stall_next_get(KEY, 400);
                    let taking = {
                        let x = x.clone();
                        madsim::task::spawn(async move { x.taken_over("b", "j1").await })
                    };
                    sleep(Duration::from_millis(15)).await;
                    assert_eq!(
                        h.rewrite(&x, Some(b_ref), Delivery::Prompt).await,
                        Some(Rewritten::Written)
                    );
                    let kept = 1 + rng.below(2);
                    h.writes(&x, kept, kept);
                    h.stop(&x);
                    taking.await.unwrap();
                }
            }
            RwCase::SealRace => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                h.begin(&x, Some(b_ref)).unwrap();
                h.open(&x, ID_B).unwrap();
                if mutant == RwMutant::None {
                    assert_eq!(x.state.lock().unwrap().tenures(ID_B), 0);
                }
                // The record does not name the new store yet: no level on
                // it, and a write waits for the bucket.
                if mutant != RwMutant::LevelWhileUnresolved {
                    match h.queue.renamed(&h.cell, || true) {
                        Ok(_) => h.target = Some(ID_B),
                        Err(why) => {
                            assert_eq!(why, NotNow::Unresolved);
                            x.count(|o| o.early_level_refused += 1);
                        }
                    }
                }
                h.write(&x);
                h.stop(&x);
                // A taker acquires over the old record and seals the old
                // store; the holder's write is sent only then.
                let served = x.take_over("b", "j1").await;
                let sent = h.send(&x, Delivery::Prompt).await;
                if mutant == RwMutant::None {
                    assert!(served.is_some());
                    assert_eq!(sent, Rewritten::Superseded);
                    // The old store is sealed: nothing more is held there.
                    let late = seg(1, h.head.txid + 1, h.head, 9);
                    let mut s = x.state.lock().unwrap();
                    assert!(s.store(ID).unwrap().append(ID, late).is_err());
                }
            }
            RwCase::KillAfterRecord | RwCase::KillBeforeRecord => {
                {
                    let mut s = x.state.lock().unwrap();
                    s.lag = 200 + rng.below(600);
                }
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.lagged = true;
                h.writes(&x, 2 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                if case == RwCase::KillAfterRecord {
                    let to = if rng.chance(70) { Some(b_ref) } else { None };
                    assert_eq!(
                        h.rewrite(&x, to, Delivery::Prompt).await,
                        Some(Rewritten::Written)
                    );
                    // Nothing reaches the new store before the owner stops.
                    if mutant == RwMutant::None {
                        assert_eq!(x.state.lock().unwrap().tenures(ID_B), 0);
                    }
                } else if rng.chance(50) {
                    // Begun and the store told, nothing sent; or given up
                    // on and never landing.
                    h.begin(&x, Some(b_ref)).unwrap();
                    h.open(&x, ID_B).unwrap();
                    if rng.chance(50) {
                        h.send(&x, Delivery::Abandoned).await;
                        x.mem.drop_late();
                    }
                }
                h.stop(&x);
                // The taker has no evidence of its own, and lists at once.
                x.taken_over("b", "j1").await;
            }
            RwCase::StaleRead => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                // A taker's read of the old record, and the record it would
                // write over it.
                let (old, version) = x.mem.get(KEY).await.unwrap().unwrap();
                let old = OwnerRecord::decode(&old).unwrap();
                let stale = OwnerRecord {
                    holder: Some(("b".into(), "j1".into())),
                    generation: old.generation + 1,
                    recorded: Some(rh::RecordedHead {
                        tail: wasmkeep_cluster::node_lease::acquired_tail(Some(&old)),
                        ..rh::RecordedHead::UNKNOWN
                    }),
                };
                // An operator's read of it, held across both rewrites.
                x.mem.stall_next_get(KEY, 300);
                let accepting = {
                    let mem = x.mem.clone();
                    madsim::task::spawn(async move {
                        takeover::accept_loss(&mem, KEY, |_| true, async |_, _| Ok(true)).await
                    })
                };
                sleep(Duration::from_millis(15)).await;
                assert_eq!(
                    h.rewrite(&x, Some(b_ref), Delivery::Prompt).await,
                    Some(Rewritten::Written)
                );
                for round in 0..2 {
                    if x.mem.replace(KEY, stale.encode(), &version).await.is_ok() {
                        x.violation(STALE_LANDED);
                    } else {
                        x.count(|o| o.stale_refused += 1);
                    }
                    if round == 0 {
                        h.level_ends(&x);
                        h.drain(&x);
                        assert_eq!(
                            h.rewrite(&x, None, Delivery::Prompt).await,
                            Some(Rewritten::Written)
                        );
                    }
                }
                match accepting.await.unwrap() {
                    Ok(Loss::Changed) => x.count(|o| o.stale_refused += 1),
                    other => {
                        assert_ne!(mutant, RwMutant::None, "{other:?}");
                        x.violation(STALE_LANDED);
                    }
                }
                h.writes(&x, 1, 0);
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
            RwCase::Flap => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                // To the second store, then back to the first, with no
                // write acknowledged in between: a record of this tenure
                // would be written twice.
                assert_eq!(
                    h.rewrite(&x, Some(b_ref), Delivery::Prompt).await,
                    Some(Rewritten::Written)
                );
                h.queue.end_level();
                let back = h.rewrite(&x, Some(a_ref), Delivery::Prompt).await;
                if back.is_none() {
                    // The real rule: the tenure stays as it is, and its
                    // level comes back on the store it names.
                    h.resume(&x).unwrap();
                } else {
                    // The first try of the next rewrite stays in flight
                    // while its retry lands; then the first store again,
                    // under the bytes that try was conditioned on.
                    h.queue.end_level();
                    h.rewrite(&x, Some(b_ref), Delivery::Twin).await;
                    h.queue.end_level();
                    h.rewrite(&x, Some(a_ref), Delivery::Prompt).await;
                }
                let kept = 1 + rng.below(2);
                h.writes(&x, kept, kept);
                x.land_late();
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
            RwCase::LostReply => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                if rng.chance(30) {
                    // Landed, its answer lost: read back as this write.
                    assert_eq!(
                        h.rewrite(&x, Some(b_ref), Delivery::ReplyLost).await,
                        Some(Rewritten::Written)
                    );
                } else {
                    assert_eq!(
                        h.rewrite(&x, Some(b_ref), Delivery::Abandoned).await,
                        Some(Rewritten::Unresolved)
                    );
                    // The record may be either: no level on the old store,
                    // however long the wait.
                    sleep(Duration::from_millis(40_000)).await;
                    if mutant != RwMutant::LevelAtOpen {
                        match h.resume(&x) {
                            Ok(_) => {}
                            Err(why) => {
                                assert_eq!(why, NotNow::Unresolved);
                                x.count(|o| o.unresolved_level_refused += 1);
                            }
                        }
                    }
                    let kept = 1 + rng.below(2);
                    h.writes(&x, kept, kept);
                    let first = rng.chance(50);
                    if first {
                        x.land_late();
                    }
                    if mutant == RwMutant::None {
                        // Sent again, the same bytes on the same condition:
                        // whichever copy lands first is the write.
                        h.drain(&x);
                        assert_eq!(h.send(&x, Delivery::Prompt).await, Rewritten::Written);
                        if !first {
                            assert_eq!(x.land_late(), 0);
                        }
                    }
                }
                let kept = 1 + rng.below(2);
                h.writes(&x, kept, kept);
                x.land_late();
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
            RwCase::ReleaseDuringAttempt => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                let to = if rng.chance(70) { Some(b_ref) } else { None };
                assert_eq!(
                    h.rewrite(&x, to, Delivery::Abandoned).await,
                    Some(Rewritten::Unresolved)
                );
                let first = rng.chance(60);
                if first {
                    assert_eq!(x.land_late(), 1);
                }
                // The hold ends, the attempt in it, and is released.
                let held = hold_cell::end(&h.cell).unwrap();
                let mut released = Released::Pending;
                for _ in 0..ATTEMPTS {
                    released = fresh(&h.o).release(&held).await;
                    if released != Released::Pending {
                        break;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
                if released != Released::Released {
                    assert_ne!(mutant, RwMutant::None, "{released:?}");
                    x.violation(NEVER_RELEASED);
                }
                if first {
                    x.count(|o| o.adopted += 1);
                } else {
                    assert_eq!(x.land_late(), 0);
                }
                let record = x.mem.record().unwrap();
                if mutant == RwMutant::None {
                    assert!(record.holder.is_none() && !record.carries(), "{record:?}");
                }
                x.taken_over("b", "j1").await;
            }
            RwCase::TailDropped => {
                // An earlier owner stops with writes on its witness only.
                let mut p = {
                    let o = owners(&x.mem, "p", "i0", OwnersFault::None);
                    let mut h = Holder::first(&x, None).await;
                    // `first` acquired as `a`: release it, and acquire as
                    // the earlier owner naming the first store.
                    let held = hold_cell::end(&h.cell).unwrap();
                    assert_eq!(fresh(&h.o).release(&held).await, Released::Released);
                    let hold = o
                        .acquire_naming(
                            KEY,
                            || true,
                            async || Ok(1),
                            |_, _| Ok(None),
                            Naming {
                                witness: Some(a_ref),
                                drained_own: None,
                            },
                        )
                        .await
                        .unwrap();
                    h.generation = hold.generation;
                    h.cell = Mutex::new(Some(hold));
                    hold_cell::verify(&h.cell, || true, rh::Position::Empty).unwrap();
                    h.queue = Queue::new().with_fault(mutant.queue());
                    h.queue.drained_if_empty(&h.cell);
                    h.target = Some(ID);
                    h.o = o;
                    h
                };
                let kept = 1 + rng.below(2);
                p.writes(&x, kept + rng.below(2), kept);
                p.stop(&x);
                // The next owner resolves the tail and serves.
                let Some((o, cell, head)) = x.take_over("a", "i1").await else {
                    panic!("the tail's store answers");
                };
                let mut h = Holder::strict(&x, o, cell, head);
                assert!(h.peers().tail.is_some() && h.peers().tail_resolved);
                // It drops the tail: for the store that held it, the other
                // one, or none.
                let to = match rng.below(3) {
                    0 => Some(a_ref),
                    1 => Some(b_ref),
                    _ => None,
                };
                match rng.below(3) {
                    0 => {
                        // Stopped before the record write: the store was
                        // told, and holds no tenure of this generation.
                        h.begin(&x, to).unwrap();
                        if let Some(w) = to {
                            h.open(&x, StoreId(w.store.0)).unwrap();
                        }
                    }
                    1 => {
                        // During: the write lands late, or never.
                        h.writes(&x, rng.below(2), 0);
                        assert_eq!(
                            h.rewrite(&x, to, Delivery::Abandoned).await,
                            Some(Rewritten::Unresolved)
                        );
                        if rng.chance(50) {
                            x.land_late();
                        } else {
                            x.mem.drop_late();
                        }
                    }
                    _ => {
                        h.writes(&x, rng.below(2), 0);
                        assert_eq!(
                            h.rewrite(&x, to, Delivery::Prompt).await,
                            Some(Rewritten::Written)
                        );
                        x.count(|o| o.tails_dropped += 1);
                        let kept = rng.below(3);
                        h.writes(&x, kept + rng.below(2), kept);
                    }
                }
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
            RwCase::BacklogLeft => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                // Acknowledged on the witness, not in the bucket yet.
                let kept = 1 + rng.below(2);
                h.writes(&x, kept, kept);
                h.queue.end_level();
                let rewritten = h.rewrite(&x, Some(b_ref), Delivery::Prompt).await;
                if mutant == RwMutant::None {
                    assert_eq!(rewritten, None);
                    // Once they landed, it may.
                    h.drain(&x);
                    assert_eq!(
                        h.rewrite(&x, Some(b_ref), Delivery::Prompt).await,
                        Some(Rewritten::Written)
                    );
                    let kept = 1 + rng.below(2);
                    h.writes(&x, kept, kept);
                }
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
            RwCase::ReleaseRacesRewrite => {
                let mut h = Holder::first(&x, Some(a_ref)).await;
                h.writes(&x, 1 + rng.below(3), 0);
                h.level_ends(&x);
                h.drain(&x);
                let to = if rng.chance(70) { Some(b_ref) } else { None };
                h.begin(&x, to).unwrap();
                if to.is_some() {
                    h.open(&x, ID_B).unwrap();
                }
                // The write is sent, and is a while in flight, as the node
                // sends it: under the actor's lock, which the task holds
                // until the write is judged.
                let cell = Arc::new(Mutex::new(h.cell.lock().unwrap().take()));
                x.mem.slow_next_replace(20 + rng.below(40));
                let sending = {
                    let (x, cell) = (x.clone(), Arc::clone(&cell));
                    madsim::task::spawn(async move {
                        let o = owners(&x.mem, "a", "i1", x.mutant.owner());
                        o.rewrite(&cell, || true).await
                    })
                };
                sleep(Duration::from_millis(1 + rng.below(8))).await;
                // The hold ends meanwhile, the attempt in it, marked sent.
                let held = hold_cell::end(&cell).unwrap();
                assert!(held.head.peers.rewrite.is_some_and(|a| a.sent));
                // Its release waits for the write being sent (the lock):
                // one writer of a record at a time.
                let mut sending = Some(sending);
                if mutant != RwMutant::ReleaseDoesNotWait {
                    assert_eq!(sending.take().unwrap().await.unwrap(), Rewritten::Written);
                    x.count(|o| o.waited += 1);
                }
                let mut released = Released::Pending;
                for _ in 0..ATTEMPTS {
                    released = fresh(&h.o).release(&held).await;
                    if released != Released::Pending {
                        break;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
                if let Some(sending) = sending {
                    sending.await.unwrap();
                }
                if x.mem.overlapped() {
                    x.violation(TWO_WRITERS);
                }
                // Either way the record names nobody and keeps no pointer:
                // nothing was acknowledged on a witness since the attempt.
                let record = x.mem.record().unwrap();
                if released != Released::Released || record.holder.is_some() || record.carries() {
                    assert_ne!(mutant, RwMutant::None, "{released:?} {record:?}");
                    x.violation(NEVER_RELEASED);
                }
                x.taken_over("b", "j1").await;
            }
            RwCase::TakenOverNoneOnce => {
                // A first tenure acknowledges at the bucket and is
                // released: its record has a known head, no witness and no
                // tail.
                let mut first = Holder::first(&x, None).await;
                first.writes(&x, 1 + rng.below(3), 0);
                first.drain(&x);
                let ended = hold_cell::end(&first.cell).unwrap();
                assert_eq!(fresh(&first.o).release(&ended).await, Released::Released);
                // Taken over: the acquisition inherits that head, set in
                // generation 1, and names no witness.
                let (t, cell, head) = x
                    .take_over("b", "j1")
                    .await
                    .expect("the bucket holds every segment");
                assert!(matches!(head, rh::Position::Known { .. }), "{head:?}");
                let acquired = x.mem.get(KEY).await.unwrap().unwrap().0;
                let mut h = Holder::strict(&x, t, cell, head);
                {
                    let hold = h.cell.lock().unwrap();
                    let hold = hold.as_ref().unwrap();
                    assert_eq!(hold.generation, 2);
                    assert_eq!(hold.head.inherited.map(|r| r.set_at), Some(1));
                    assert_eq!(hold.head.peers.witness, None);
                    assert!(
                        !hold.head.peers.named.has(None),
                        "the acquired record is not the tenure's \"no witness\""
                    );
                }
                // Named after the restore; the first try of that write is
                // still in flight, conditioned on the acquired record.
                assert_eq!(
                    h.rewrite(&x, Some(a_ref), Delivery::Twin).await,
                    Some(Rewritten::Written)
                );
                // The store leaves with nothing acknowledged: "no witness",
                // at the head the tenure acquired with.
                h.queue.end_level();
                h.drain(&x);
                assert_eq!(
                    h.rewrite(&x, None, Delivery::Prompt).await,
                    Some(Rewritten::Written)
                );
                let rewritten = x.mem.get(KEY).await.unwrap().unwrap().0;
                let lines = |b: &[u8]| -> Vec<String> {
                    String::from_utf8(b.to_vec())
                        .unwrap()
                        .lines()
                        .map(str::to_owned)
                        .collect()
                };
                let (before, after) = (lines(&acquired), lines(&rewritten));
                assert_eq!(before.len(), after.len(), "{before:?} {after:?}");
                let differing: Vec<_> = before.iter().zip(&after).filter(|(b, a)| b != a).collect();
                if mutant == RwMutant::None {
                    // The critical byte case: one line apart.
                    assert_eq!(differing.len(), 1, "{before:?} {after:?}");
                    assert!(differing[0].0.starts_with("set-at "), "{differing:?}");
                    assert_eq!(differing[0].1, "set-at 2", "{differing:?}");
                }
                // The late copy of the first rewrite never lands on it.
                x.land_late();
                x.record_is_the_holders(&h).await;
                // Strict from here: writes wait for the bucket.
                let kept = rng.below(2);
                h.writes(&x, kept + rng.below(2), kept);
                h.stop(&x);
                x.taken_over("a", "i1").await;
            }
            RwCase::NoneOnceAfterNaming => {
                let mut h = Holder::first(&x, None).await;
                assert!(
                    !h.peers().named.has(None),
                    "the acquired record is not the tenure's \"no witness\""
                );
                // Named after the restore; the first try of that write is
                // still in flight, conditioned on the acquired record.
                assert_eq!(
                    h.rewrite(&x, Some(b_ref), Delivery::Twin).await,
                    Some(Rewritten::Written)
                );
                h.writes(&x, rng.below(3), 0);
                // Its only peer leaves: "no witness", once.
                h.queue.end_level();
                h.drain(&x);
                assert_eq!(
                    h.rewrite(&x, None, Delivery::Prompt).await,
                    Some(Rewritten::Written)
                );
                // The late copy of the first rewrite never lands on it.
                if rng.chance(50) {
                    x.land_late();
                    x.record_is_the_holders(&h).await;
                }
                // Another store is named, its first try in flight on the
                // "no witness" record, and leaves too, with nothing
                // acknowledged since.
                assert_eq!(
                    h.rewrite(&x, Some(a_ref), Delivery::Twin).await,
                    Some(Rewritten::Written)
                );
                h.queue.end_level();
                if h.rewrite(&x, None, Delivery::Prompt).await.is_none() {
                    assert_eq!(h.peers().witness, Some(a_ref));
                }
                x.land_late();
                x.record_is_the_holders(&h).await;
                // Strict from here: writes wait for the bucket.
                let kept = rng.below(2);
                h.writes(&x, kept + rng.below(2), kept);
                h.stop(&x);
                // The store the record names is still there: the takeover
                // seals it and serves every acknowledged write.
                x.taken_over("b", "j1").await;
            }
            RwCase::SteadyWrites => {
                let mut h = Holder::first(&x, None).await;
                h.writes(&x, 1, 0);
                assert_eq!(
                    h.rewrite(&x, Some(a_ref), Delivery::Prompt).await,
                    Some(Rewritten::Written)
                );
                h.writes(&x, 2, 2);
                let mut copied = None;
                for _ in 0..4 + rng.below(12) {
                    // At an event's end: its own segment is queued.
                    h.write(&x);
                    if copied.is_none() && rng.chance(40) {
                        copied = Some(h.head);
                    }
                    // The bucket keeps pace, and is never ahead.
                    while h.queue.len() > 1 + rng.below(3) as usize {
                        h.upload(&x);
                    }
                    let at = copied.filter(|at| {
                        mutant == RwMutant::SnapshotAtAcknowledged
                            || h.queue
                                .bucket_head()
                                .is_some_and(|landed| landed >= at.txid)
                    });
                    if let Some(at) = at {
                        copied = None;
                        let behind = !h.queue.is_empty();
                        x.count(|o| o.snapshots_behind += usize::from(behind));
                        x.state.lock().unwrap().history.snapshot_and_collect(at);
                    }
                    if !x
                        .state
                        .lock()
                        .unwrap()
                        .history
                        .snapshots_have_their_segments()
                    {
                        x.violation(SNAPSHOT_ALONE);
                    }
                    x.check_over();
                }
                h.stop(&x);
                x.state.lock().unwrap().lag = rng.below(30);
                x.taken_over("b", "j1").await;
            }
            RwCase::CollectedHead => {
                let mut h = Holder::first(&x, None).await;
                h.writes(&x, 1 + rng.below(3), 0);
                assert_eq!(
                    h.rewrite(&x, Some(a_ref), Delivery::Prompt).await,
                    Some(Rewritten::Written)
                );
                h.writes(&x, 1 + rng.below(4), 0);
                x.state.lock().unwrap().history.snapshot_and_collect(h.head);
                h.writes(&x, rng.below(3), 0);
                // Its last writes: on the witness, and queued.
                let kept = 1 + rng.below(3);
                h.writes(&x, kept, kept);
                h.stop(&x);
                // The first of them lands all the same, sent before the end:
                // the taker's upload of the tail finds it there.
                if rng.chance(50) {
                    let (_, late) = h.queue.front().unwrap();
                    let late = late.clone();
                    x.state.lock().unwrap().upload(&late, false);
                }
                x.state.lock().unwrap().lag = rng.below(30);
                x.taken_over("b", "j1").await;
            }
            RwCase::NamedAfterRestore => {
                // `w` stops, and `a` acquires while its view still lists
                // it: the real choice over that view gives `w`'s store. The
                // record names none.
                let chosen = || {
                    takeover::choose_witness(
                        "tenant/counter/a",
                        "a",
                        [("w", cw_store(ID)), ("a", cw_store(ID_B))],
                    )
                };
                assert_eq!(chosen(), Some(a_ref));
                let named = if mutant == RwMutant::NamedAtAcquisition {
                    chosen()
                } else {
                    None
                };
                let step = rng.below(3);
                let mut h = Holder::acquired(&x, named, step > 0).await;
                // `w`'s data directory is replaced (a lost disk): its node
                // comes back as another store. Before the holder names one,
                // or (last step) sometimes after.
                let replace = |x: &Rw| {
                    let mut s = x.state.lock().unwrap();
                    s.set_up(ID, false);
                    s.stores.push(open(ID_C));
                };
                let early = step < 2 || rng.chance(60);
                if early {
                    replace(&x);
                }
                if step == 2 {
                    // Restored, the record written again naming the store
                    // chosen now, over the stores there are, the level on
                    // it from then, and writes acknowledged on it only.
                    if !h.queue.level_ended() {
                        h.queue.end_level();
                    }
                    let w_store = if early { ID_C } else { ID };
                    let to = takeover::choose_witness_again(
                        "tenant/counter/a",
                        "a",
                        [("w", cw_store(w_store)), ("v", cw_store(ID_B))],
                        &h.peers().named,
                        None,
                    );
                    let to = to.map(|w| witness_at(w.node.as_str(), StoreId(w.store.0)));
                    assert!(to.is_some());
                    assert_eq!(
                        h.rewrite(&x, to, Delivery::Prompt).await,
                        Some(Rewritten::Written)
                    );
                    let kept = 1 + rng.below(2);
                    h.writes(&x, kept + rng.below(2), kept);
                    if !early && to.is_some_and(|w| w.store.0 != ID.0) {
                        replace(&x);
                    }
                } else {
                    // Stopped before its restore is verified, or after it
                    // and before its record names a store: nothing was
                    // acknowledged, and nothing should be waited for.
                    let record = x.mem.record().unwrap();
                    if record.witness().is_none() && !record.carries() {
                        x.count(|o| o.unnamed_taken += 1);
                    }
                }
                h.stop(&x);
                x.taken_over("b", "j1").await;
            }
        }
        std::mem::take(&mut *x.out.lock().unwrap())
    })
}

#[test]
fn every_rewrite_keeps_what_was_acknowledged_or_waits() {
    let count = seeds();
    let mut cases = BTreeMap::new();
    let mut total = RwOut::default();
    for seed in 0..count {
        let out = rewrite_simulate(seed, RwMutant::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        *cases
            .entry(RW_CASES[seed as usize % RW_CASES.len()])
            .or_insert(0u64) += 1;
        total.acknowledged += out.acknowledged;
        total.written += out.written;
        total.written_none += out.written_none;
        total.unresolved += out.unresolved;
        total.superseded += out.superseded;
        total.resumes += out.resumes;
        total.spent += out.spent;
        total.backlog_refused += out.backlog_refused;
        total.moved += out.moved;
        total.early_level_refused += out.early_level_refused;
        total.unresolved_level_refused += out.unresolved_level_refused;
        total.late_landed += out.late_landed;
        total.late_dead += out.late_dead;
        total.lagged_listings += out.lagged_listings;
        total.behind_waits += out.behind_waits;
        total.adopted += out.adopted;
        total.stale_answers += out.stale_answers;
        total.late_appends_refused += out.late_appends_refused;
        total.raced += out.raced;
        total.stale_refused += out.stale_refused;
        total.served += out.served;
        total.served_from_new += out.served_from_new;
        total.tails_dropped += out.tails_dropped;
        total.waited += out.waited;
    }
    // Every case ran, each on its share of the seeds, and each event the
    // cases are about happened: the test cannot pass empty.
    assert_eq!(cases.len(), RW_CASES.len());
    let share = count / RW_CASES.len() as u64;
    assert!(cases.values().all(|n| *n >= share), "{cases:?}");
    assert!(
        total.acknowledged > 0
            && total.written > 0
            && total.written_none > 0
            && total.unresolved > 0
            && total.superseded > 0
            && total.resumes > 0
            && total.spent > 0
            && total.backlog_refused > 0
            && total.moved > 0
            && total.early_level_refused > 0
            && total.unresolved_level_refused > 0
            && total.late_landed > 0
            && total.late_dead > 0
            && total.lagged_listings > 0
            && total.behind_waits > 0
            && total.adopted > 0
            && total.stale_answers > 0
            && total.late_appends_refused > 0
            && total.raced > 0
            && total.stale_refused > 0
            && total.served_from_new > 0
            && total.tails_dropped > 0
            && total.waited > 0
            && total.served as u64 >= count,
        "{total:?}"
    );
    println!("{total:?}");
}

/// `mutant` must be caught as `expected` in the case written for it: a
/// mutation caught only elsewhere is caught by accident.
fn rewrite_caught(mutant: RwMutant, expected: &'static str, case: RwCase) {
    let mut caught = BTreeMap::new();
    for seed in 0..seeds() {
        let out = rewrite_simulate(seed, mutant);
        if out.violation == Some(expected) {
            let case = RW_CASES[seed as usize % RW_CASES.len()];
            // The bytes of a record came back, and the copy of a write
            // conditioned on them, still in flight, landed: nothing else
            // makes a store named twice lose a write.
            if mutant == RwMutant::NamedAgain && case == RwCase::Flap {
                assert!(out.late_landed > 0, "seed {seed}: {out:?}");
            }
            *caught.entry(case).or_insert(0u64) += 1;
        }
    }
    println!("{mutant:?}: {caught:?}");
    assert!(
        caught.contains_key(&case),
        "{mutant:?} was never caught in {case:?} as: {expected} ({caught:?})"
    );
}

/// The record then names a store that holds nothing of the tenure, with
/// a head (the tenure's acknowledged one) the bucket does not reach: the
/// takeover waits for writes only the store it left holds, and never
/// serves.
#[test]
fn a_rewrite_with_a_backlog_left_is_caught() {
    rewrite_caught(RwMutant::BacklogLeft, STUCK, RwCase::BacklogLeft);
}

#[test]
fn an_acquisition_not_conditional_on_the_record_read_is_caught() {
    rewrite_caught(
        RwMutant::AcquireUnconditional,
        SERVED_SHORT,
        RwCase::TakeoverRace,
    );
}

#[test]
fn an_acknowledgement_before_the_record_names_the_store_is_caught() {
    rewrite_caught(RwMutant::LevelAtOpen, SERVED_SHORT, RwCase::SealRace);
}

/// One store, another, the first again: the bytes of a record of the
/// tenure come back, and a copy of a write conditioned on them, still in
/// flight, lands and names the other store.
#[test]
fn a_store_named_again_in_one_tenure_is_caught() {
    rewrite_caught(RwMutant::NamedAgain, SERVED_SHORT, RwCase::Flap);
}

#[test]
fn an_open_that_creates_a_tenure_is_caught() {
    rewrite_caught(RwMutant::OpenCreates, STUCK, RwCase::TailDropped);
}

#[test]
fn a_rewrite_that_keeps_the_inherited_head_is_caught() {
    rewrite_caught(RwMutant::KeepsHead, SERVED_SHORT, RwCase::KillAfterRecord);
}

#[test]
fn an_acknowledgement_during_an_unresolved_rewrite_is_caught() {
    rewrite_caught(
        RwMutant::LevelWhileUnresolved,
        SERVED_SHORT,
        RwCase::LostReply,
    );
}

#[test]
fn an_answer_of_an_earlier_naming_is_caught() {
    rewrite_caught(RwMutant::NamingUnchecked, STALE_ENDED, RwCase::Resume);
}

#[test]
fn a_release_on_a_stale_version_is_caught() {
    rewrite_caught(
        RwMutant::StaleRelease,
        NEVER_RELEASED,
        RwCase::ReleaseDuringAttempt,
    );
}

/// The node sends a hold's rewrite under the actor's lock, and the hold's
/// release waits for it: the release is never sent beside it.
#[test]
fn a_release_beside_its_holds_rewrite_is_caught() {
    rewrite_caught(
        RwMutant::ReleaseDoesNotWait,
        TWO_WRITERS,
        RwCase::ReleaseRacesRewrite,
    );
}

/// #579: a `peer-held` tenure that named its witness at acquisition, from a
/// view that still listed a node that had stopped, and was lost before its
/// restore finished, leaves a takeover a tail on that node's store, which
/// was replaced since: the takeover never serves, with nothing
/// acknowledged at stake.
#[test]
fn a_witness_named_at_acquisition_is_caught() {
    let caught = (0..seeds())
        .filter(|&seed| {
            rewrite_simulate_in(
                seed,
                RwMutant::NamedAtAcquisition,
                RwCase::NamedAfterRestore,
            )
            .violation
                == Some(STUCK)
        })
        .count();
    println!("NamedAtAcquisition: caught on {caught} seeds");
    // Two of the case's three steps stop the owner before its record names
    // a store: caught on about half the seeds or more (130 of 200).
    assert!(
        caught * 2 >= seeds() as usize,
        "a witness named at acquisition was caught on {caught} seeds only"
    );
}

/// #579: a `peer-held` tenure acquired while the view still lists a node
/// that stopped, that node's store replaced, its owner lost before, at or
/// after the rewrite that names its witness: every takeover serves what
/// was acknowledged, with no loss accepted.
#[test]
fn a_tenure_lost_around_its_naming_is_taken_over() {
    let mut total = RwOut::default();
    for seed in 0..seeds() {
        let out = rewrite_simulate_in(seed, RwMutant::None, RwCase::NamedAfterRestore);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.acknowledged += out.acknowledged;
        total.written += out.written;
        total.served += out.served;
        total.unnamed_taken += out.unnamed_taken;
    }
    assert!(
        total.acknowledged > 0
            && total.written > 0
            && total.unnamed_taken > 0
            && total.served as u64 >= seeds(),
        "{total:?}"
    );
    println!("{total:?}");
}

/// #681: a tenure acquired with no witness names one after its restore,
/// and may write "no witness" once when that store leaves with no other to
/// name; a second time it is spent and keeps naming its store, which the
/// takeover then seals. No late copy of the tenure's earlier writes lands
/// on its record.
#[test]
fn a_tenure_named_after_its_restore_writes_no_witness_once() {
    let mut total = RwOut::default();
    for seed in 0..seeds() {
        let out = rewrite_simulate_in(seed, RwMutant::None, RwCase::NoneOnceAfterNaming);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.written_none += out.written_none;
        total.spent += out.spent;
        total.served += out.served;
        total.late_dead += out.late_dead;
    }
    assert!(
        total.written_none as u64 == seeds()
            && total.spent as u64 == seeds()
            && total.served as u64 >= seeds()
            && total.late_dead > 0,
        "{total:?}"
    );
    println!("{total:?}");
}

/// Two rewritten "no witness" records of one tenure, with nothing
/// acknowledged between them, carry the same bytes: the late copy of the
/// write conditioned on the first lands on the second.
#[test]
fn a_second_no_witness_is_caught() {
    let caught = (0..seeds())
        .filter(|&seed| {
            rewrite_simulate_in(seed, RwMutant::NoneAgain, RwCase::NoneOnceAfterNaming).violation
                == Some(STALE_LANDED)
        })
        .count();
    println!("NoneAgain: caught on {caught} seeds");
    // The case lands every late copy before its last check, so the mutant
    // is caught on every seed (200 of 200, 2,000 of 2,000): a twentieth
    // of margin, not half (#684).
    assert!(
        caught * 20 >= seeds() as usize * 19,
        "a second \"no witness\" was caught on {caught} seeds only"
    );
}

/// #684: a takeover tenure that inherited a known head names a store after
/// its restore, which leaves with nothing acknowledged. Its "no witness"
/// differs from the record it acquired with in `set-at` alone; the late
/// copy of its first rewrite, conditioned on that record, never lands on
/// it, and the next takeover serves every acknowledged write.
#[test]
fn a_taken_over_tenure_writes_no_witness_set_at_its_generation() {
    let mut total = RwOut::default();
    for seed in 0..seeds() {
        let out = rewrite_simulate_in(seed, RwMutant::None, RwCase::TakenOverNoneOnce);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.acknowledged += out.acknowledged;
        total.written += out.written;
        total.written_none += out.written_none;
        total.served += out.served;
        total.late_dead += out.late_dead;
    }
    assert!(
        total.acknowledged > 0
            && total.written as u64 == seeds()
            && total.written_none as u64 == seeds()
            && total.served as u64 >= 2 * seeds()
            && total.late_dead as u64 >= seeds(),
        "{total:?}"
    );
    println!("{total:?}");
}

/// A rewrite that keeps the acquired `set-at` writes, as its "no witness",
/// the very bytes the tenure acquired with: the late copy of the write
/// conditioned on them lands on it, every time.
#[test]
fn a_rewrite_that_keeps_the_acquired_set_at_is_caught() {
    let caught = (0..seeds())
        .filter(|&seed| {
            rewrite_simulate_in(seed, RwMutant::KeepsSetAt, RwCase::TakenOverNoneOnce).violation
                == Some(STALE_LANDED)
        })
        .count();
    println!("KeepsSetAt: caught on {caught} seeds");
    assert_eq!(
        caught as u64,
        seeds(),
        "a rewrite keeping the acquired set-at was caught on {caught} seeds only"
    );
}

/// The head a tenure's record names was collected by that tenure: what it left
/// proves it, and its last writes, on its witness only, are uploaded first all the
/// same.
#[test]
fn a_tenure_that_collected_its_recorded_head_is_taken_over_whole() {
    let mut total = RwOut::default();
    for seed in 0..seeds() {
        let out = rewrite_simulate_in(seed, RwMutant::None, RwCase::CollectedHead);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.acknowledged += out.acknowledged;
        total.collected += out.collected;
        total.served += out.served;
        total.served_from_new += out.served_from_new;
    }
    println!("{total:?}");
    assert!(
        total.acknowledged > 0
            && total.collected as u64 >= seeds()
            && total.served as u64 >= seeds(),
        "{total:?}"
    );
}

/// The proof is of the recorded head, never of the tail: a taker that takes one
/// for the other serves without what only the witness holds.
#[test]
fn a_collected_head_taken_for_the_tail_is_caught() {
    let caught = (0..seeds())
        .filter(|&seed| {
            rewrite_simulate_in(seed, RwMutant::HeadForTail, RwCase::CollectedHead).violation
                == Some(SERVED_SHORT)
        })
        .count();
    println!("HeadForTail: caught on {caught} seeds");
    // One kept write that landed after all leaves nothing to miss: a sixth.
    assert!(caught * 2 >= seeds() as usize, "caught on {caught} seeds");
}

/// ADR 0046, amendment of 2026-12-24: a tenure whose backlog is never empty is
/// snapshotted and collected all the same, and every takeover serves what it
/// acknowledged.
#[test]
fn a_tenure_under_steady_writes_is_snapshotted_and_taken_over_whole() {
    let mut total = RwOut::default();
    for seed in 0..seeds() {
        let out = rewrite_simulate_in(seed, RwMutant::None, RwCase::SteadyWrites);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.acknowledged += out.acknowledged;
        total.snapshots_behind += out.snapshots_behind;
        total.collected += out.collected;
        total.served += out.served;
    }
    println!("{total:?}");
    assert!(
        total.snapshots_behind as u64 >= seeds()
            && total.collected as u64 >= seeds() / 2
            && total.served as u64 >= seeds(),
        "{total:?}"
    );
}

/// The acknowledged head moves at the witness's answer: a snapshot sent by it is
/// in the bucket before the segment at its position.
#[test]
fn a_snapshot_sent_at_the_acknowledged_head_is_caught() {
    let mutant = RwMutant::SnapshotAtAcknowledged;
    let caught = (0..seeds())
        .filter(|&seed| {
            rewrite_simulate_in(seed, mutant, RwCase::SteadyWrites).violation
                == Some(SNAPSHOT_ALONE)
        })
        .count();
    println!("SnapshotAtAcknowledged: caught on {caught} seeds");
    assert!(caught * 2 >= seeds() as usize, "caught on {caught} seeds");
}

// ---------------------------------------------------------------------
// The owner lives and its witness is dead: what it kept of the tenure.
// ---------------------------------------------------------------------

use wasmkeep_cluster::owner_tail::Kept;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum TailCase {
    /// The witness is dead; the owner takes its own actor again.
    OwnerAgain,
    /// Another node tries first, more than once, and waits for the witness:
    /// the record goes up a generation at each try and keeps the tail.
    OthersFirst,
    /// Another node resolved the tail from the witness, wrote strictly and
    /// died with the tail still in its record; then the witness died.
    ServedSince,
    /// As before, and the owner's first listing is of a moment before that
    /// node had the actor; the witness alive or dead.
    ServedSinceUnlisted,
    /// Another node stopped half-way through its uploads; then the witness
    /// died.
    StoppedMidUpload,
    /// The operator accepts the loss while the owner resolves.
    LossAcceptedMeanwhile,
    /// The operator accepted the loss before the owner tries.
    LossAcceptedBefore,
    /// The app was deleted and created again: the same actor, generation,
    /// store and positions, other bytes.
    NextLife,
    /// The owner takes its actor again, runs it, and dies before a write of
    /// its own is in the bucket. The witness is back, and another node takes
    /// the actor: on some seeds while the owner still believes that it holds
    /// it.
    RunsAndDies,
}
const TAIL_CASES: [TailCase; 10] = [
    TailCase::OwnerAgain,
    TailCase::OthersFirst,
    TailCase::ServedSince,
    TailCase::ServedSinceUnlisted,
    TailCase::StoppedMidUpload,
    TailCase::LossAcceptedMeanwhile,
    TailCase::LossAcceptedBefore,
    TailCase::NextLife,
    // Twice as often: few of its schedules have all that it is about.
    TailCase::RunsAndDies,
    TailCase::RunsAndDies,
];

#[derive(Debug, Default)]
struct TailOutcome {
    violation: Option<&'static str>,
    from_kept: usize,
    covered: usize,
    waits: usize,
    cut: usize,
    nothing_kept: usize,
    nothing_owed: usize,
    late_landed: usize,
    moved: usize,
    /// Holds that wrote their record anew before their actor ran.
    written_first: usize,
    /// Holds that took what was kept and ran with the tail in their record:
    /// their witness held nothing more.
    ran_at_once: usize,
    /// Holds that another node took the actor from before they ran.
    not_run: usize,
}
const TOLD_OTHERWISE: &str = "a write came back that the actor's run since did not have";
const SURFACED: &str = "a write answered with an error came back from what was kept";
const GIVEN_UP_BACK: &str = "a write whose loss was accepted came back";
const OTHER_BYTES: &str = "the bytes of another life of the app are in the history";
const DOWN: &str = "the actor waits though its owner has every write";

fn tail_simulate(seed: u64, mutant: Mutant) -> TailOutcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        let case = TAIL_CASES[seed as usize % TAIL_CASES.len()];
        let mut rng = Rng::new(seed ^ 0x9146);
        let lag = if rng.chance(75) { rng.below(60) } else { 0 };
        let mem = Mem::new(seed);
        let disk = MemoryDisk::default();
        let state = Arc::new(Mutex::new(TakeState {
            store: open_store(disk.clone(), ID, mutant),
            disk,
            store_up: true,
            history: History::default(),
            rng: Rng::new(seed ^ 0xa146),
            lag,
            last_visible: 0,
            mutant,
            kept: None,
            life: "first".into(),
            records: Some(mem.clone()),
            accept_at_listing: false,
            listing_of: None,
        }));
        let mut out = TailOutcome::default();
        let mut x = Take {
            mem: mem.clone(),
            state: Arc::clone(&state),
            out: Arc::new(Mutex::new(TakeOutcome::default())),
            acknowledged: BTreeSet::new(),
            loss_accepted: Arc::new(AtomicBool::new(false)),
        };

        // The owner's tenure, on the real backlog rules.
        let a = owners(&mem, "a", "i1", OwnersFault::None);
        let naming = || Naming {
            witness: chosen_witness("a"),
            drained_own: None,
        };
        let hold = a
            .acquire_naming(KEY, || true, async || Ok(1), |_, _| Ok(None), naming())
            .await
            .unwrap();
        let cell = Mutex::new(Some(hold));
        hold_cell::verify(&cell, || true, rh::Position::Empty).unwrap();
        let fault = match mutant {
            Mutant::KeptWhole => Fault::FreezeWhole,
            _ => Fault::None,
        };
        let mut queue: Queue<cw::Append> = Queue::new().with_fault(fault);
        let count = 2 + rng.below(6);
        let mut segs = BTreeMap::new();
        for n in 1..=count {
            sleep(Duration::from_millis(1 + rng.below(3))).await;
            let s = seg(1, n, position(n - 1), 8);
            segs.insert(n, s.clone());
            queue.push(n, known(n), 8, now_ms(), to_cw(&s));
            let held = state.lock().unwrap().store.append(ID, s);
            assert_eq!(held, Ok(Answer::Held));
            let reply = cw::WitnessReply::Held;
            let answered = queue.answered(&cell, || true, n, reply, Duration::ZERO, now_ms());
            assert_eq!(answered, cw::Decision::PeerHeld);
            x.acknowledged.insert((1, n));
        }
        // The bucket takes some, the owner told of all but, on some seeds,
        // the last; then it answers no more.
        // A last write that nobody acknowledged: not asked for, asked with no
        // answer, or held by the witness and its answer lost. Sent before the
        // bucket took those, or after.
        let last = rng.chance(70);
        let sent_first = rng.chance(50);
        let in_store = rng.chance(50);
        let send_last = |queue: &mut Queue<cw::Append>, segs: &mut BTreeMap<u64, _>| {
            let n = count + 1;
            let s = seg(1, n, position(n - 1), 8);
            segs.insert(n, s.clone());
            queue.push(n, known(n), 8, now_ms(), to_cw(&s));
            // Asked for it, whatever became of the question.
            if in_store || seed.is_multiple_of(3) {
                queue.asking(n);
            }
            if in_store {
                let _ = state.lock().unwrap().store.append(ID, s);
            }
            let reply = cw::WitnessReply::Pending;
            queue.answered(&cell, || true, n, reply, Duration::from_secs(1), now_ms());
        };
        if last && sent_first {
            send_last(&mut queue, &mut segs);
        }
        let landed = if rng.chance(30) {
            count
        } else {
            rng.below(count + 1)
        };
        let mut told_late = false;
        for n in 1..=landed {
            state.lock().unwrap().upload(&segs[&n]);
            if n == landed && rng.chance(50) {
                // Told once the hold ended, or never.
                told_late = rng.chance(50);
            } else {
                assert!(queue.landed(&cell, || true, n).unwrap().is_ok());
                let mut s = state.lock().unwrap();
                s.store.landed(ID, ACTOR, 1, position(n)).unwrap();
            }
        }
        if last && !sent_first {
            send_last(&mut queue, &mut segs);
        }
        let unacknowledged = last.then_some(count + 1);
        // Given up: the hold ends, then its queue is taken, then its release.
        let ended = hold_cell::end(&cell).unwrap();
        if told_late {
            let _ = queue.landed(&cell, || true, landed).unwrap();
        }
        let (told, mut entries) = queue.freeze("given up");
        let nothing = entries.is_empty() || mutant == Mutant::KeptWhole;
        out.cut += usize::from(unacknowledged.is_some());
        if mutant == Mutant::KeptShort {
            entries.pop();
        }
        assert_eq!(fresh(&a).release(&ended).await, Released::Released);
        x.check_record();
        let tail = mem.record().unwrap().tail().copied();
        assert_eq!(queue.leaves_tail(), tail.is_some(), "what the release says");
        let Some(tail) = tail else {
            assert!(nothing, "acknowledged writes kept, and no tail");
            out.nothing_kept += 1;
            return out;
        };
        let kept = Kept::new(tail, "first".into(), told, entries).with_more(queue.leaves_more());
        assert!(!in_store || unacknowledged.is_none() || kept.more());
        out.nothing_owed += usize::from(kept.is_empty());
        let kept = (mutant != Mutant::NothingSaid || !kept.is_empty()).then_some(kept);
        // The upload under way when it was given up, landing later or never.
        let front = told.unwrap_or(0) + 1;
        let late = (rng.chance(40) && front <= count).then(|| {
            let (state, late, wait) = (Arc::clone(&state), segs[&front].clone(), rng.below(40));
            madsim::task::spawn(async move {
                sleep(Duration::from_millis(wait)).await;
                state.lock().unwrap().upload(&late);
            })
        });

        let taker = |node: &str, instance: &str| owners(&mem, node, instance, OwnersFault::None);
        let down = |s: &Mutex<TakeState>| s.lock().unwrap().store_up = false;
        match case {
            TailCase::OwnerAgain | TailCase::LossAcceptedMeanwhile | TailCase::RunsAndDies => {
                down(&state)
            }
            TailCase::OthersFirst => {
                down(&state);
                for _ in 0..1 + rng.below(3) {
                    let t = taker("b", "j1");
                    let cell = Mutex::new(Some(take(&t).await));
                    let valid = Arc::new(AtomicBool::new(true));
                    let (acknowledged, loss) = (&x.acknowledged, &x.loss_accepted);
                    let waited =
                        resolve_and_serve(&state, &cell, &valid, None, &x.out, acknowledged, loss)
                            .await;
                    assert!(matches!(waited, Err(Unresolved::Silent(_))), "{waited:?}");
                    let held = hold_cell::end(&cell).unwrap();
                    assert_eq!(fresh(&t).release(&held).await, Released::Released);
                    out.waits += 1;
                }
            }
            TailCase::ServedSince | TailCase::ServedSinceUnlisted => {
                let before = now_ms();
                sleep(Duration::from_millis(1)).await;
                let (generation, t, cell) = x.settle("b", "j1", false).await.unwrap();
                {
                    let mut s = state.lock().unwrap();
                    let chain = History::chain(&s.history.listing_at(u64::MAX)).unwrap();
                    let &(g, txid) = chain.last().unwrap();
                    let parent = Position {
                        generation: g,
                        txid,
                    };
                    let written = seg(generation, txid + 1, parent, 8);
                    s.upload(&written);
                    x.acknowledged.insert((generation, txid + 1));
                }
                // It dies as it is: its record still carries the tail.
                drop(hold_cell::end(&cell));
                drop(t);
                mem.restarted("b", "j1-again");
                assert_eq!(mem.record().unwrap().tail(), Some(&tail));
                if case == TailCase::ServedSince || rng.chance(50) {
                    down(&state);
                }
                if case == TailCase::ServedSinceUnlisted {
                    state.lock().unwrap().listing_of = Some(before);
                }
            }
            TailCase::StoppedMidUpload => {
                let t = taker("b", "j1");
                let cell = Mutex::new(Some(take(&t).await));
                let valid = Arc::new(AtomicBool::new(true));
                let stop = Some(rng.below(3) as usize);
                let (acknowledged, loss) = (&x.acknowledged, &x.loss_accepted);
                let _ = resolve_and_serve(&state, &cell, &valid, stop, &x.out, acknowledged, loss)
                    .await;
                drop(hold_cell::end(&cell));
                mem.restarted("b", "j1-again");
                down(&state);
            }
            TailCase::LossAcceptedBefore => {
                down(&state);
                let given = takeover::accept_loss(&mem, KEY, |_| true, async |_, _| Ok(true)).await;
                assert!(matches!(given, Ok(Loss::Accepted(_))), "{given:?}");
                x.loss_accepted.store(true, Ordering::SeqCst);
            }
            TailCase::NextLife => {
                // The same numbers again, other bytes: the tail in the record is
                // one of the second life, whose store died too.
                if let Some(late) = late {
                    late.await.unwrap();
                }
                {
                    let mut s = state.lock().unwrap();
                    s.life = "second".into();
                    s.history = History::default();
                    for n in 1..=landed {
                        let other = seg(1, n, position(n - 1), 16);
                        s.upload(&other);
                    }
                    s.store_up = false;
                    s.kept = kept;
                }
                let t = taker("a", "i1");
                let cell = Mutex::new(Some(take(&t).await));
                let valid = Arc::new(AtomicBool::new(true));
                x.loss_accepted.store(true, Ordering::SeqCst);
                let none = BTreeSet::new();
                let loss = &x.loss_accepted;
                let waited =
                    resolve_and_serve(&state, &cell, &valid, None, &x.out, &none, loss).await;
                let s = state.lock().unwrap();
                if s.history
                    .objects
                    .values()
                    .any(|(_, bytes, _)| bytes.len() < 16)
                {
                    out.violation = Some(OTHER_BYTES);
                } else if mutant == Mutant::None {
                    assert!(matches!(waited, Err(Unresolved::Silent(_))), "{waited:?}");
                }
                out.waits += 1;
                return out;
            }
        }

        // The owner takes its actor again, as often as it needs.
        {
            let mut s = state.lock().unwrap();
            s.kept = kept;
            s.accept_at_listing = case == TailCase::LossAcceptedMeanwhile;
        }
        let uploaded = x.out.lock().unwrap().uploaded;
        let covered = x.out.lock().unwrap().covered;
        let known_to_bucket = |x: &Take| {
            let s = x.state.lock().unwrap();
            s.history.objects.keys().copied().collect::<BTreeSet<_>>()
        };
        if case == TailCase::LossAcceptedMeanwhile {
            let before = known_to_bucket(&x);
            let t = taker("a", "i1");
            let cell = Mutex::new(Some(take(&t).await));
            let valid = Arc::new(AtomicBool::new(true));
            x.loss_accepted.store(true, Ordering::SeqCst);
            let (acknowledged, loss) = (&x.acknowledged, &x.loss_accepted);
            let resolved =
                resolve_and_serve(&state, &cell, &valid, None, &x.out, acknowledged, loss).await;
            if mutant == Mutant::None {
                assert!(matches!(resolved, Err(Unresolved::Moved)), "{resolved:?}");
                out.moved += 1;
            }
            // Its own upload of before may land; no other may appear.
            let front = (1, front);
            if known_to_bucket(&x)
                .difference(&before)
                .any(|at| *at != front)
            {
                out.violation = Some(GIVEN_UP_BACK);
            }
            return out;
        }
        if case == TailCase::RunsAndDies {
            // What the actor had when it ran, if it did.
            let mut ran = None;
            let raced = rng.chance(40);
            let t = taker("a", "i1");
            let other = || Take {
                mem: mem.clone(),
                state: Arc::clone(&state),
                out: Arc::clone(&x.out),
                acknowledged: x.acknowledged.clone(),
                loss_accepted: Arc::clone(&x.loss_accepted),
            };
            let takes = |b: Take| async move { b.settle("b", "j1", true).await.is_ok() };
            let mut taker_b = None;
            for _ in 0..ATTEMPTS {
                let Ok(hold) = fresh(&t).acquire(KEY, || true, async || Ok(1)).await else {
                    break;
                };
                x.check_record();
                let cell = Mutex::new(Some(hold));
                let valid = Arc::new(AtomicBool::new(true));
                let (acknowledged, loss) = (&x.acknowledged, &x.loss_accepted);
                let restored =
                    resolve_and_serve(&state, &cell, &valid, None, &x.out, acknowledged, loss)
                        .await;
                let Ok(more) = restored else {
                    // A listing behind its uploads: given up, and again.
                    let held = hold_cell::end(&cell).unwrap();
                    assert_eq!(fresh(&t).release(&held).await, Released::Released);
                    x.check_record();
                    x.pause_after_wait().await;
                    continue;
                };
                if raced {
                    // The others take the owner for dead, and its witness is back:
                    // one of them takes the actor while the owner goes on.
                    mem.restarted("a", "i2");
                    state.lock().unwrap().store_up = true;
                    taker_b = Some(madsim::task::spawn(takes(other())));
                    sleep(Duration::from_millis(rng.below(40))).await;
                }
                let wrote = more && mutant != Mutant::RunsFirst;
                if x.runs(&t, &cell, more, !raced).await {
                    ran = Some(known_to_bucket(&x));
                    out.written_first += usize::from(wrote);
                    out.ran_at_once += usize::from(!more);
                    // It dies as it is, on some seeds right after its record.
                    sleep(Duration::from_millis(rng.below(4))).await;
                    drop(hold_cell::end(&cell));
                    break;
                }
                out.not_run += 1;
                let held = hold_cell::end(&cell).unwrap();
                if raced {
                    break;
                }
                // The bucket gave no answer that counts: given up, and again.
                let _ = fresh(&t).release(&held).await;
                x.check_record();
            }
            let taken = match taker_b {
                Some(taker_b) => taker_b.await.unwrap(),
                None => {
                    mem.restarted("a", "i2");
                    state.lock().unwrap().store_up = true;
                    takes(other()).await
                }
            };
            assert!(taken || mutant != Mutant::None, "the store is up");
            if let Some(late) = late {
                late.await.unwrap();
            }
            mem.land_late();
            x.check_record();
            out.violation = out.violation.or(x.out.lock().unwrap().violation);
            let back = |n| known_to_bucket(&x).contains(&(1, n));
            if let (Some(ran), Some(n)) = (ran, unacknowledged)
                && !ran.contains(&(1, n))
                && back(n)
            {
                out.violation.get_or_insert(TOLD_OTHERWISE);
            }
            return out;
        }
        let served = x.settle("a", "i1", true).await;
        if let Some(late) = late {
            late.await.unwrap();
            out.late_landed += 1;
        }
        let took = x.out.lock().unwrap();
        out.violation = out.violation.or(took.violation);
        out.from_kept += took.uploaded - uploaded;
        out.covered += took.covered - covered;
        drop(took);
        if served.is_err() {
            assert!(mutant != Mutant::None, "{case:?}: {:?}", served.err());
            out.violation.get_or_insert(DOWN);
            return out;
        }
        if case == TailCase::LossAcceptedBefore {
            return out;
        }
        x.check_record();
        // Only from the witness, or by its own late upload, may a write come
        // back that was not acknowledged.
        let from_witness = matches!(
            case,
            TailCase::ServedSince | TailCase::ServedSinceUnlisted | TailCase::StoppedMidUpload
        );
        if let Some(n) = unacknowledged
            && !from_witness
            && front <= count
            && known_to_bucket(&x).contains(&(1, n))
        {
            out.violation.get_or_insert(SURFACED);
        }
        out.violation = out.violation.or(x.out.lock().unwrap().violation);
        out
    })
}

#[test]
fn an_owner_that_lives_serves_without_its_witness_and_nothing_given_up() {
    let count = seeds();
    let mut total = TailOutcome::default();
    for seed in 0..count {
        let out = tail_simulate(seed, Mutant::None);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        total.from_kept += out.from_kept;
        total.covered += out.covered;
        total.waits += out.waits;
        total.cut += out.cut;
        total.nothing_kept += out.nothing_kept;
        total.nothing_owed += out.nothing_owed;
        total.late_landed += out.late_landed;
        total.moved += out.moved;
        total.written_first += out.written_first;
        total.ran_at_once += out.ran_at_once;
        total.not_run += out.not_run;
    }
    assert!(
        total.from_kept > 0
            && total.covered > 0
            && total.waits > 0
            && total.cut > 0
            && total.nothing_kept > 0
            && total.nothing_owed > 0
            && total.late_landed > 0
            && total.moved > 0
            && total.written_first > 0
            && total.ran_at_once > 0
            && total.not_run > 0,
        "{total:?}"
    );
    eprintln!("owner tails: {count} seeds, {total:?}");
}

fn tail_caught(mutant: Mutant, expected: &'static str) {
    let caught: Vec<u64> = (0..seeds())
        .filter(|seed| tail_simulate(*seed, mutant).violation == Some(expected))
        .collect();
    assert!(!caught.is_empty(), "{mutant:?} was never caught");
    eprintln!(
        "{mutant:?}: {}/{} seeds caught, first seed {}: {expected}",
        caught.len(),
        seeds(),
        caught[0]
    );
}

/// Kept without its last acknowledged segment, the actor is served short.
#[test]
fn a_queue_that_is_not_whole_is_caught() {
    tail_caught(Mutant::KeptShort, SERVED_SHORT);
}

/// Not kept since it is empty, the actor waits for a witness that owes nothing.
#[test]
fn a_hold_that_owes_nothing_and_does_not_say_so_is_caught() {
    tail_caught(Mutant::NothingSaid, DOWN);
}

/// Kept with what was not acknowledged, a write answered with an error comes
/// back.
#[test]
fn a_queue_that_is_not_cut_is_caught() {
    tail_caught(Mutant::KeptWhole, SURFACED);
}

/// Run before its record let go of the tail, the actor does not have a write
/// that the next node brings from the witness: a read said no, and later yes.
#[test]
fn an_actor_run_before_its_record_let_go_of_the_tail_is_caught() {
    tail_caught(Mutant::RunsFirst, TOLD_OTHERWISE);
}

/// Looked at before rule 6: the owner cannot serve what a later owner wrote.
#[test]
fn a_queue_looked_at_before_rule_6_is_caught() {
    tail_caught(Mutant::Takeover(TakeoverFault::KeptBeforeCovered), DOWN);
}

/// Uploaded without a second look at the record: writes given up come back.
#[test]
fn a_queue_used_after_the_loss_was_accepted_is_caught() {
    tail_caught(
        Mutant::Takeover(TakeoverFault::KeptUnchecked),
        GIVEN_UP_BACK,
    );
}

/// Taken in the app's next life, where the same numbers mean other bytes.
#[test]
fn a_queue_of_another_life_is_caught() {
    tail_caught(Mutant::OtherLife, OTHER_BYTES);
}
