//! ADR 0046 W2: one actor, owner, witness, model bucket and taker. Seeded
//! delivery schedules run on madsim time and drive the real inert store and
//! codec, imported by path so no node library changes in this slice.
//!
//! The ownership and bucket models are deliberately small: verified holds
//! require the named store and upload the sealed chain before serving. They
//! are not the production Owners (W3) or the node integration (W4-W6).
//! Every served state must contain all acknowledged bytes unless both the
//! owner and store were lost and the model explicitly accepted that loss.
//! Additional invariants check the acknowledgement's durable copy and seal
//! fencing, even when the lease check independently prevents acknowledgement.
//!
//! All five mutants run the same seed range as the safe implementation.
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
