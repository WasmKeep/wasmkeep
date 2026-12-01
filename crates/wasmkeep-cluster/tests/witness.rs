//! W2 only: compile the future module without adding it to the node library.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[allow(dead_code, unreachable_pub)]
#[path = "../../../sim/tests/support/witness.rs"]
mod support;
#[allow(dead_code, unreachable_pub)]
#[path = "../src/witness.rs"]
mod witness;

use std::time::Duration;
use support::*;
use witness::codec::Message;
use witness::*;

fn open(disk: MemoryDisk) -> Store<MemoryDisk> {
    Store::open(disk, ID, STORE_BYTES).unwrap()
}

#[test]
fn append_is_durable_idempotent_and_chain_checked() {
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    assert_eq!(s.append(ID, append(1)), Ok(Answer::Held));
    let mut id_bytes = b"wasmkeep-witness-store 1\n".to_vec();
    id_bytes.extend(ID.0);
    assert_eq!(disk.0.lock().unwrap().durable["id"], id_bytes);
    let events = disk.0.lock().unwrap().events.clone();
    assert_eq!(events.len(), 9); // id, base, segment: write, file sync, directory sync
    for chunk in events.as_chunks::<3>().0 {
        assert!(chunk[0].starts_with("write "));
        assert!(chunk[1].starts_with("file "));
        assert_eq!(chunk[2], "directory");
    }
    assert_eq!(s.append(ID, append(1)), Ok(Answer::Held));
    assert_eq!(s.bytes(), 8);
    assert_eq!(disk.0.lock().unwrap().events, events);
    let mut conflict = append(1);
    conflict.bytes.push(1);
    assert_eq!(s.append(ID, conflict), Err(Error::Conflict));
    assert_eq!(s.append(ID, append(3)), Err(Error::Gap));
    s.append(ID, append(2)).unwrap();
    drop(s);
    disk.crash();
    let mut s = open(disk);
    assert_eq!(s.bytes(), 16);
    assert_eq!(
        s.seal(ID, ACTOR, 1, position(0)).unwrap(),
        vec![append(1), append(2)]
    );
}

#[test]
fn sealed_generation_survives_restart_and_even_fences_first_append() {
    for populated in [false, true] {
        let disk = MemoryDisk::default();
        let mut s = open(disk.clone());
        if populated {
            s.append(ID, append(1)).unwrap();
        }
        let tail = s.seal(ID, ACTOR, 1, position(0)).unwrap();
        assert_eq!(s.seal(ID, ACTOR, 1, position(0)).unwrap(), tail);
        drop(s);
        disk.crash();
        let mut s = open(disk);
        assert_eq!(s.seal(ID, ACTOR, 1, position(0)).unwrap(), tail);
        assert_eq!(s.append(ID, append(1)), Err(Error::Sealed));
    }
}

#[test]
fn landed_frees_capacity_and_isolates_actor_and_generation() {
    let disk = MemoryDisk::default();
    let mut s = Store::open(disk.clone(), ID, 16).unwrap();
    s.append(ID, append(1)).unwrap();
    let mut other = append(1);
    other.actor = "other/app/counter/a".into();
    s.append(ID, other.clone()).unwrap();
    assert_eq!(s.append(ID, append(2)), Ok(Answer::NoRoom));
    assert_eq!(
        s.landed(
            ID,
            ACTOR,
            1,
            Position {
                generation: 2,
                txid: 1
            }
        ),
        Err(Error::Invalid)
    );
    s.landed(ID, ACTOR, 1, position(1)).unwrap();
    s.landed(ID, ACTOR, 1, position(1)).unwrap();
    assert_eq!(s.append(ID, append(1)), Err(Error::Conflict));
    assert_eq!(s.append(ID, append(2)), Ok(Answer::Held));
    drop(s);
    disk.crash();
    let mut s = open(disk);
    assert_eq!(s.bytes(), 16);
    assert_eq!(s.seal(ID, ACTOR, 1, position(0)), Err(Error::Gap));
    assert_eq!(s.seal(ID, ACTOR, 1, position(1)).unwrap(), vec![append(2)]);
    assert_eq!(
        s.seal(ID, &other.actor, 1, position(0)).unwrap(),
        vec![other]
    );
    let mut next = append(3);
    next.generation = 2;
    next.segment.generation = 2;
    assert_eq!(s.append(ID, next.clone()), Ok(Answer::Held));
    assert_eq!(s.seal(ID, ACTOR, 2, position(2)).unwrap(), vec![next]);
}

#[test]
fn a_replaced_store_is_never_evidence_of_an_empty_tail() {
    let disk = MemoryDisk::default();
    let s = open(disk.clone());
    drop(s);
    disk.crash();
    let mut s = Store::open(disk, OTHER_ID, STORE_BYTES).unwrap();
    assert_eq!(s.id(), ID);
    assert_eq!(s.append(OTHER_ID, append(1)), Err(Error::WrongStore));
    let mut replacement = Store::open(MemoryDisk::default(), OTHER_ID, STORE_BYTES).unwrap();
    assert_eq!(
        replacement.seal(ID, ACTOR, 1, position(0)),
        Err(Error::WrongStore)
    );
    assert_eq!(
        replacement.landed(ID, ACTOR, 1, position(1)),
        Err(Error::WrongStore)
    );
}

#[test]
fn disk_failure_at_every_append_barrier_poisons_until_restart() {
    for after in [false, true] {
        for call in 1..=6 {
            let disk = MemoryDisk::default();
            let mut s = open(disk.clone());
            disk.fail(call, after);
            assert_eq!(s.append(ID, append(1)), Err(Error::Disk));
            assert_eq!(s.append(ID, append(1)), Err(Error::Poisoned));
            assert_eq!(s.seal(ID, ACTOR, 1, position(0)), Err(Error::Poisoned));
            assert_eq!(s.landed(ID, ACTOR, 1, position(1)), Err(Error::Poisoned));
            drop(s);
            disk.crash();
            let mut s = open(disk);
            assert_eq!(s.append(ID, append(1)), Ok(Answer::Held));
        }
    }
}

#[test]
fn id_is_durable_before_any_answer_and_never_recreated_over_files() {
    for after in [false, true] {
        for call in 1..=3 {
            let disk = MemoryDisk::default();
            disk.fail(call, after);
            assert!(Store::open(disk.clone(), ID, STORE_BYTES).is_err());
            disk.crash();
            let s = Store::open(disk, OTHER_ID, STORE_BYTES).unwrap();
            assert_eq!(s.id(), if call == 3 && after { ID } else { OTHER_ID });
        }
    }
    let disk = MemoryDisk::default();
    disk.0
        .lock()
        .unwrap()
        .durable
        .insert("stray".into(), vec![1]);
    assert!(matches!(
        Store::open(disk, ID, STORE_BYTES),
        Err(Error::Corrupt)
    ));
}

#[test]
fn failed_seals_and_interrupted_deletion_recover_without_losing_tail() {
    for after in [false, true] {
        for call in 1..=3 {
            let disk = MemoryDisk::default();
            let mut s = open(disk.clone());
            s.append(ID, append(1)).unwrap();
            disk.fail(call, after);
            assert_eq!(s.seal(ID, ACTOR, 1, position(0)), Err(Error::Disk));
            assert_eq!(s.append(ID, append(2)), Err(Error::Poisoned));
            drop(s);
            disk.crash();
            let mut s = open(disk);
            assert_eq!(s.seal(ID, ACTOR, 1, position(0)).unwrap(), vec![append(1)]);
        }
        for call in 1..=7 {
            let disk = MemoryDisk::default();
            let mut s = open(disk.clone());
            s.append(ID, append(1)).unwrap();
            s.append(ID, append(2)).unwrap();
            disk.fail(call, after);
            assert_eq!(s.landed(ID, ACTOR, 1, position(2)), Err(Error::Disk));
            drop(s);
            disk.crash();
            let mut s = open(disk.clone());
            // Both bytes were already uploaded before the landed notification.
            assert!(s.seal(ID, ACTOR, 1, position(2)).unwrap().is_empty());
            s.landed(ID, ACTOR, 1, position(2)).unwrap();
            assert_eq!(s.bytes(), 0);
            assert!(
                !disk
                    .0
                    .lock()
                    .unwrap()
                    .durable
                    .keys()
                    .any(|k| k.contains("/wal/"))
            );
        }
    }
}

#[test]
fn malformed_disk_and_invalid_requests_fail_closed() {
    for (key, bytes) in [
        ("id", vec![1]),
        ("bad", vec![]),
        ("a@0000000000000001/base", b"not a position".to_vec()),
        (
            "a@0000000000000001/wal/0000000000000001-0000000000000001-0000000000000000.ltx",
            vec![1],
        ),
    ] {
        let disk = MemoryDisk::default();
        drop(open(disk.clone()));
        disk.0.lock().unwrap().durable.insert(key.into(), bytes);
        assert!(matches!(
            Store::open(disk, ID, STORE_BYTES),
            Err(Error::Corrupt)
        ));
    }
    let mut s = open(MemoryDisk::default());
    for actor in ["", "..", "a/../b", "/a", "a//b", "a@b", "a\nb"] {
        let mut a = append(1);
        a.actor = actor.into();
        assert_eq!(s.append(ID, a), Err(Error::Invalid));
    }
    let mut a = append(1);
    a.bytes.clear();
    assert_eq!(s.append(ID, a), Err(Error::Invalid));
    let mut a = append(1);
    a.parent.txid = u64::MAX;
    assert_eq!(s.append(ID, a), Err(Error::Invalid));
}

#[test]
fn owner_checks_answer_validity_bounds_and_permanent_fallback() {
    let within = Backlog {
        bytes: ACTOR_BYTES,
        oldest_age: BACKLOG_AGE,
    };
    let instant = Duration::ZERO;
    let mut o = Owner::default();
    assert_eq!(
        o.decide(WitnessReply::Pending, instant, true, within, false),
        Decision::Wait
    );
    assert_eq!(
        o.decide(WitnessReply::Held, ANSWER_WAIT, true, within, false),
        Decision::PeerHeld
    );
    assert_eq!(
        o.decide(WitnessReply::Held, instant, false, within, false),
        Decision::Invalid
    );
    assert_eq!(
        o.decide(WitnessReply::Held, instant, false, within, true),
        Decision::Invalid
    );
    for exceeded in [
        Backlog {
            bytes: ACTOR_BYTES + 1,
            ..within
        },
        Backlog {
            oldest_age: BACKLOG_AGE + Duration::from_nanos(1),
            ..within
        },
    ] {
        assert_eq!(
            o.decide(WitnessReply::Held, instant, true, exceeded, false),
            Decision::Wait
        );
        assert_eq!(
            o.decide(WitnessReply::Held, instant, true, exceeded, true),
            Decision::Bucket
        );
    }
    assert_eq!(
        o.decide(WitnessReply::NoRoom, instant, true, within, false),
        Decision::Wait
    );
    assert!(!o.ended());
    assert_eq!(
        o.decide(WitnessReply::Held, instant, true, within, false),
        Decision::PeerHeld
    );
    for (reply, elapsed) in [
        (WitnessReply::Failed, instant),
        (WitnessReply::Pending, ANSWER_WAIT),
        (WitnessReply::Held, ANSWER_WAIT + Duration::from_nanos(1)),
    ] {
        let mut o = Owner::default();
        assert_eq!(
            o.decide(reply, elapsed, true, within, false),
            Decision::Wait
        );
        assert!(o.ended());
        assert_eq!(
            o.decide(WitnessReply::Held, instant, true, within, false),
            Decision::Wait
        );
        assert_eq!(
            o.decide(WitnessReply::Held, instant, true, within, true),
            Decision::Bucket
        );
    }
}

#[test]
fn codec_golden_roundtrips_all_messages_and_rejects_truncation_or_trailing_bytes() {
    let mut golden = b"wasmkeep-witness 1\n".to_vec();
    golden.push(4);
    golden.extend(ID.0);
    assert_eq!(Message::Held { store: ID }.encode().unwrap(), golden);
    let messages = vec![
        Message::Append {
            store: ID,
            append: append(1),
        },
        Message::Landed {
            store: ID,
            actor: ACTOR.into(),
            generation: 1,
            head: position(1),
        },
        Message::Seal {
            store: ID,
            actor: ACTOR.into(),
            generation: 1,
            head: position(0),
        },
        Message::Held { store: ID },
        Message::NoRoom { store: ID },
        Message::LandedOk { store: ID },
        Message::Failed { store: ID },
        Message::Tail {
            store: ID,
            entries: vec![],
        },
        Message::Tail {
            store: ID,
            entries: vec![append(1), append(2)],
        },
    ];
    for message in messages {
        let bytes = message.encode().unwrap();
        assert_eq!(Message::decode(&bytes).unwrap(), message);
        for end in 0..bytes.len() {
            assert!(
                Message::decode(&bytes[..end]).is_err(),
                "{message:?}, {end}"
            );
        }
        let mut extra = bytes;
        extra.push(0);
        assert!(Message::decode(&extra).is_err());
    }
    golden[17] = b'2';
    assert!(Message::decode(&golden).is_err());
    assert!(Message::decode(b"wasmkeep-witness 2\n").is_err());
    assert!(
        Message::Tail {
            store: ID,
            entries: vec![append(2), append(1)]
        }
        .encode()
        .is_err()
    );
    let mut invalid = Message::Tail {
        store: ID,
        entries: vec![],
    }
    .encode()
    .unwrap();
    let len = invalid.len();
    invalid[len - 4..].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(Message::decode(&invalid).is_err());
}

#[test]
fn no_room_can_resume_after_bucket_progress_beyond_the_held_head() {
    let disk = MemoryDisk::default();
    let mut s = Store::open(disk.clone(), ID, 8).unwrap();
    assert_eq!(s.append(ID, append(1)), Ok(Answer::Held));
    assert_eq!(s.append(ID, append(2)), Ok(Answer::NoRoom));
    // Both segments reach the bucket, including the one the store refused.
    s.landed(ID, ACTOR, 1, position(2)).unwrap();
    drop(s);
    disk.crash();
    let mut s = Store::open(disk, ID, 8).unwrap();
    assert_eq!(s.bytes(), 0);
    assert_eq!(s.append(ID, append(3)), Ok(Answer::Held));
    assert_eq!(s.seal(ID, ACTOR, 1, position(2)).unwrap(), vec![append(3)]);
    // A verified bucket head can also cover a refused segment before the
    // corresponding landed notification has arrived.
    let mut s = Store::open(MemoryDisk::default(), ID, 8).unwrap();
    s.append(ID, append(1)).unwrap();
    assert_eq!(s.append(ID, append(2)), Ok(Answer::NoRoom));
    assert!(s.seal(ID, ACTOR, 1, position(2)).unwrap().is_empty());
    assert_eq!(s.append(ID, append(2)), Err(Error::Sealed));
}

#[test]
fn append_codec_matches_independent_golden_bytes() {
    let a = Append {
        actor: "a".into(),
        generation: 1,
        segment: Position {
            generation: 1,
            txid: 1,
        },
        parent: Position::default(),
        bytes: vec![0, 255, 10],
    };
    let mut golden = b"wasmkeep-witness 1\n".to_vec();
    golden.push(1);
    golden.extend([1; 16]);
    golden.extend([0, 1, b'a']);
    for number in [1u64, 1, 1, 0, 0] {
        golden.extend(number.to_be_bytes());
    }
    golden.extend([0, 0, 0, 3, 0, 255, 10]);
    let message = Message::Append {
        store: ID,
        append: a,
    };
    assert_eq!(message.encode().unwrap(), golden);
    assert_eq!(Message::decode(&golden).unwrap(), message);
}
