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

fn encode(generation: u64, txid: u64) -> Vec<u8> {
    format!("{generation:016x} {txid:016x}\n").into_bytes()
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

/// A failed sync poisons the store until it is reopened. A failed stage
/// (calls 1 and 4: the base's and the segment's writes) installs nothing:
/// that append fails, and the store goes on.
#[test]
fn disk_failure_at_every_append_barrier_poisons_until_restart() {
    for after in [false, true] {
        for call in 1..=6 {
            let disk = MemoryDisk::default();
            let mut s = open(disk.clone());
            disk.fail(call, after);
            assert_eq!(s.append(ID, append(1)), Err(Error::Disk("injected".into())));
            if call == 1 || call == 4 {
                assert_eq!(s.append(ID, append(1)), Ok(Answer::Held));
                assert_eq!(s.seal(ID, ACTOR, 1, position(0)).unwrap(), vec![append(1)]);
                continue;
            }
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
            assert_eq!(
                s.seal(ID, ACTOR, 1, position(0)),
                Err(Error::Disk("injected".into()))
            );
            if call == 1 {
                // The seal's mark was not staged: nothing installed, and
                // the seal asked again fences the tenure.
                assert_eq!(s.seal(ID, ACTOR, 1, position(0)).unwrap(), vec![append(1)]);
                assert_eq!(s.append(ID, append(2)), Err(Error::Sealed));
                continue;
            }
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
            assert_eq!(
                s.landed(ID, ACTOR, 1, position(2)),
                Err(Error::Disk("injected".into()))
            );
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
        (
            "tenures/a@0000000000000001/base",
            b"not a position".to_vec(),
        ),
        (
            "tenures/a@0000000000000001/wal/0000000000000001-0000000000000001-0000000000000000.ltx",
            vec![1],
        ),
        // A tenure outside the tenures' directory.
        ("a@0000000000000001/base", encode(0, 0)),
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

fn segment(generation: u64, txid: u64, parent: Position, len: usize) -> Append {
    Append {
        actor: ACTOR.into(),
        generation,
        segment: Position { generation, txid },
        parent,
        bytes: vec![txid as u8; len],
    }
}

/// The owner of generation 1 lapsed with segment 9 in flight; generation 2
/// restored at (1, 8), appended (2, 9) and was lost before it landed; then
/// (1, 9) landed late, and the chain a restore selects ends there. The
/// seal at that head returns the tenure above its base, (1, 8). Before,
/// it answered `Gap` (read as "behind") for ever.
#[test]
fn a_seal_at_a_late_segment_of_an_earlier_generation_returns_the_tenure() {
    let late = Position {
        generation: 1,
        txid: 9,
    };
    let base = Position {
        generation: 1,
        txid: 8,
    };
    for mutated in [false, true] {
        let disk = MemoryDisk::default();
        let mut s = open(disk.clone());
        if mutated {
            s.mutate(Mutation::EarlierHeadIsBehind);
        }
        let first = segment(2, 9, base, 8);
        let second = segment(2, 10, first.segment, 8);
        s.append(ID, first.clone()).unwrap();
        s.append(ID, second.clone()).unwrap();
        let sealed = s.seal(ID, ACTOR, 2, late);
        if mutated {
            assert_eq!(sealed, Err(Error::Gap), "the seal as it was");
            continue;
        }
        assert_eq!(sealed, Ok(vec![first.clone(), second.clone()]));
        // Asked again, and after a restart: the same answer.
        assert_eq!(
            s.seal(ID, ACTOR, 2, late),
            Ok(vec![first.clone(), second.clone()])
        );
        drop(s);
        disk.crash();
        let mut s = open(disk);
        assert_eq!(
            s.seal(ID, ACTOR, 2, late),
            Ok(vec![first.clone(), second.clone()])
        );
        // Once a segment of the tenure is known landed, a head of an
        // earlier generation is a listing behind the bucket.
        s.landed(ID, ACTOR, 2, first.segment).unwrap();
        assert_eq!(s.seal(ID, ACTOR, 2, late), Err(Error::Gap));
        assert_eq!(
            s.seal(ID, ACTOR, 2, first.segment),
            Ok(vec![second.clone()])
        );
    }
    // A taker sealed a tenure the store never saw, at the base, and
    // stopped; the late segment landed after: the next seal answers again.
    let mut s = open(MemoryDisk::default());
    assert_eq!(s.seal(ID, ACTOR, 2, base), Ok(vec![]));
    assert_eq!(s.seal(ID, ACTOR, 2, late), Ok(vec![]));
}

fn landed_key(generation: u64) -> String {
    format!("tenures/{ACTOR}@{generation:016x}/landed")
}

/// A landing at or below the tenure's base drops nothing, since nothing
/// the store holds is there, and is not stored: its base already covers
/// it. Before, a landing at the base's txid in the tenure's generation
/// was stored as the `landed` file, and the next open refused the whole
/// store. The honest path: a taker seals generation 2 at a late segment
/// of generation 1, (1, 9), then the lapsed owner of generation 2 tells
/// the landing it owes of its own first segment, (2, 9).
#[test]
fn a_landing_at_the_tenures_base_is_not_stored() {
    let late = Position {
        generation: 1,
        txid: 9,
    };
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    assert_eq!(s.seal(ID, ACTOR, 2, late), Ok(vec![]));
    let at = |txid| Position {
        generation: 2,
        txid,
    };
    assert_eq!(s.landed(ID, ACTOR, 2, at(9)), Ok(()));
    drop(s);
    disk.crash();
    let mut s = Store::open(disk.clone(), ID, STORE_BYTES).expect("the store opens again");
    assert!(s.landings_at_base().is_empty());
    assert!(!disk.0.lock().unwrap().durable.contains_key(&landed_key(2)));
    assert_eq!(s.seal(ID, ACTOR, 2, late), Ok(vec![]));
    // Below the base too: nothing held there, nothing stored.
    assert_eq!(s.landed(ID, ACTOR, 2, at(8)), Ok(()));
    assert!(!disk.0.lock().unwrap().durable.contains_key(&landed_key(2)));

    // With a segment held above the base, (1, 8): the landing at the base
    // keeps it, and a seal at a late head still returns the tenure.
    let base = Position {
        generation: 1,
        txid: 8,
    };
    let first = segment(2, 9, base, 8);
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    s.append(ID, first.clone()).unwrap();
    assert_eq!(
        s.landed(
            ID,
            ACTOR,
            2,
            Position {
                generation: 2,
                txid: 8
            }
        ),
        Ok(())
    );
    assert!(!disk.0.lock().unwrap().durable.contains_key(&landed_key(2)));
    assert_eq!(s.bytes(), 8);
    drop(s);
    disk.crash();
    let mut s = Store::open(disk, ID, STORE_BYTES).expect("the store opens again");
    assert_eq!(s.bytes(), 8);
    assert_eq!(s.seal(ID, ACTOR, 2, late), Ok(vec![first]));
}

fn base_key(generation: u64) -> String {
    format!("tenures/{ACTOR}@{generation:016x}/base")
}

fn insert(disk: &MemoryDisk, key: String, bytes: Vec<u8>) {
    disk.0.lock().unwrap().durable.insert(key, bytes);
}

fn has(disk: &MemoryDisk, key: &str) -> bool {
    disk.0.lock().unwrap().durable.contains_key(key)
}

/// A store a 0.12.0 node already wrote with a landing at its tenure's base
/// opens as if that landing was never told, and the file is removed, so it
/// is logged once and a 0.12.0 node rolled back to opens the store too.
#[test]
fn a_landing_at_the_base_written_before_opens() {
    let base = Position {
        generation: 1,
        txid: 8,
    };
    let late = Position {
        generation: 1,
        txid: 9,
    };
    // Held segments chained on the base: the landing is not needed.
    let first = segment(2, 9, base, 8);
    let second = segment(2, 10, first.segment, 8);
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    s.append(ID, first.clone()).unwrap();
    s.append(ID, second.clone()).unwrap();
    drop(s);
    disk.crash();
    insert(&disk, landed_key(2), encode(2, 8));
    let mut s = Store::open(disk.clone(), ID, STORE_BYTES).expect("the store opens");
    assert_eq!(s.landings_at_base(), [(ACTOR.to_owned(), 2)]);
    assert!(!has(&disk, &landed_key(2)), "the landing is removed");
    assert_eq!(s.bytes(), 16);
    assert_eq!(
        s.seal(ID, ACTOR, 2, late),
        Ok(vec![first.clone(), second.clone()])
    );
    drop(s);
    disk.crash();
    let mut s = Store::open(disk.clone(), ID, STORE_BYTES).expect("the store opens");
    assert!(s.landings_at_base().is_empty());
    assert_eq!(
        s.seal(ID, ACTOR, 2, late),
        Ok(vec![first.clone(), second.clone()])
    );
    s.landed(ID, ACTOR, 2, first.segment).unwrap();
    assert_eq!(disk.0.lock().unwrap().durable[&landed_key(2)], encode(2, 9));
    drop(s);
    disk.crash();
    let mut s = open(disk.clone());
    assert_eq!(s.seal(ID, ACTOR, 2, first.segment), Ok(vec![second]));

    // A tenure the store knows only from a seal, its base the late head:
    // nothing held, and no later landing would ever replace the file.
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    s.seal(ID, ACTOR, 2, late).unwrap();
    drop(s);
    disk.crash();
    insert(&disk, landed_key(2), encode(2, 9));
    let mut s = Store::open(disk.clone(), ID, STORE_BYTES).expect("the store opens");
    assert_eq!(s.landings_at_base(), [(ACTOR.to_owned(), 2)]);
    assert!(!has(&disk, &landed_key(2)), "the landing is removed");
    assert_eq!(s.seal(ID, ACTOR, 2, late), Ok(vec![]));
    drop(s);
    disk.crash();
    let s = Store::open(disk, ID, STORE_BYTES).expect("the store opens");
    assert!(s.landings_at_base().is_empty());
}

/// A seal's base was durable, its mark not (a crash or a failed stage
/// between them), so the tenure stayed open; 0.12.0 then stored the owed
/// landing at the base's txid, and the owner's next append chained on it.
/// That landing is kept as the start of the chain held.
#[test]
fn a_held_segment_on_a_landing_at_the_base_written_before_opens() {
    let disk = MemoryDisk::default();
    drop(open(disk.clone()));
    let at = Position {
        generation: 2,
        txid: 9,
    };
    let next = segment(2, 10, at, 8);
    insert(&disk, base_key(2), encode(1, 9));
    insert(&disk, landed_key(2), encode(2, 9));
    insert(
        &disk,
        format!(
            "tenures/{ACTOR}@{:016x}/wal/{:016x}-{:016x}-{:016x}.ltx",
            2, 10, 2, 2
        ),
        next.bytes.clone(),
    );
    for _ in 0..2 {
        let mut s = Store::open(disk.clone(), ID, STORE_BYTES).expect("the store opens");
        assert_eq!(s.landings_at_base(), [(ACTOR.to_owned(), 2)]);
        assert!(has(&disk, &landed_key(2)), "the held segment needs it");
        assert_eq!(s.bytes(), 8);
        assert_eq!(s.seal(ID, ACTOR, 2, at), Ok(vec![next.clone()]));
        drop(s);
        disk.crash();
    }
}

/// Only what 0.12.0 could store is tolerated: a landing at the txid of a
/// base of an earlier generation. Any other landing at or below the base
/// is still corrupt.
#[test]
fn other_landings_at_or_below_the_base_are_still_corrupt() {
    for (base, landed) in [
        // Below the base.
        (encode(1, 9), encode(2, 8)),
        // At a base of the tenure's own generation.
        (encode(2, 9), encode(2, 9)),
        // Below a base of the tenure's own generation.
        (encode(2, 9), encode(2, 8)),
    ] {
        let disk = MemoryDisk::default();
        drop(open(disk.clone()));
        insert(&disk, base_key(2), base);
        insert(&disk, landed_key(2), landed);
        assert!(matches!(
            Store::open(disk, ID, STORE_BYTES),
            Err(Error::Corrupt)
        ));
    }
}

/// After a landing above the base, one at or below the base is answered
/// as done (it was `Invalid` before this change) and changes nothing; one
/// above the base but behind what was told is still `Invalid`.
#[test]
fn landings_behind_what_was_told() {
    let base = Position {
        generation: 1,
        txid: 8,
    };
    let first = segment(2, 9, base, 8);
    let second = segment(2, 10, first.segment, 8);
    let third = segment(2, 11, second.segment, 8);
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    for a in [&first, &second, &third] {
        s.append(ID, a.clone()).unwrap();
    }
    s.landed(ID, ACTOR, 2, second.segment).unwrap();
    let at = |txid| Position {
        generation: 2,
        txid,
    };
    assert_eq!(s.landed(ID, ACTOR, 2, at(9)), Err(Error::Invalid));
    assert_eq!(s.landed(ID, ACTOR, 2, at(8)), Ok(()));
    assert_eq!(s.landed(ID, ACTOR, 2, at(7)), Ok(()));
    assert_eq!(
        disk.0.lock().unwrap().durable[&landed_key(2)],
        encode(2, 10)
    );
    assert_eq!(s.seal(ID, ACTOR, 2, second.segment), Ok(vec![third]));
}

/// What the store holds of one tenure is bounded, so a seal's answer is
/// always readable: a segment larger than an actor's backlog bound, or one
/// past the tenure's bytes or segments, is "no room".
#[test]
fn the_largest_tail_fits_the_answer_limit() {
    let mut s = open(MemoryDisk::default());
    let mut parent = position(0);
    let oversize = segment(1, 1, parent, ACTOR_BYTES + 1);
    assert_eq!(s.append(ID, oversize), Ok(Answer::NoRoom));
    let mut held = Vec::new();
    for txid in 1.. {
        let a = segment(1, txid, parent, ACTOR_BYTES);
        match s.append(ID, a.clone()).unwrap() {
            Answer::Held => {
                parent = a.segment;
                held.push(a);
            }
            Answer::NoRoom => break,
        }
    }
    assert_eq!(held.len(), TENURE_BYTES / ACTOR_BYTES);
    let tail = s.seal(ID, ACTOR, 1, position(0)).unwrap();
    assert_eq!(tail, held);
    let answer = Message::Tail {
        store: ID,
        entries: tail,
    }
    .encode()
    .unwrap();
    assert!(answer.len() <= codec::ANSWER_BYTES, "{}", answer.len());
    // As many segments as a tenure takes, each one byte, under the
    // longest name: the framing counts too.
    let actor = format!(
        "{}/{}/{}",
        "c".repeat(200),
        "n".repeat(200),
        "m".repeat(110)
    );
    assert!(actor_valid(&actor));
    let mut s = open(MemoryDisk::default());
    let mut parent = position(0);
    let mut held = Vec::new();
    for txid in 1.. {
        let a = Append {
            actor: actor.clone(),
            ..segment(1, txid, parent, 1)
        };
        match s.append(ID, a.clone()).unwrap() {
            Answer::Held => {
                parent = a.segment;
                held.push(a);
            }
            Answer::NoRoom => break,
        }
    }
    assert_eq!(held.len(), TENURE_ENTRIES);
    let answer = Message::Tail {
        store: ID,
        entries: s.seal(ID, &actor, 1, position(0)).unwrap(),
    }
    .encode()
    .unwrap();
    assert!(answer.len() <= codec::ANSWER_BYTES, "{}", answer.len());
    // The largest call is an append of the largest segment.
    let request = Message::Append {
        store: ID,
        append: Append {
            actor,
            ..segment(1, 1, position(0), ACTOR_BYTES)
        },
    }
    .encode()
    .unwrap();
    assert!(request.len() <= codec::REQUEST_BYTES);
}

/// Tenures live under their own directory: a tenant named like the store's
/// own files is an actor like any other, and a name component longer than
/// a file name can be is refused, not written.
#[test]
fn an_actor_never_meets_the_stores_own_files() {
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    let mut a = append(1);
    a.actor = "id/shop/counter/a".into();
    assert_eq!(s.append(ID, a.clone()), Ok(Answer::Held));
    assert!(
        disk.0
            .lock()
            .unwrap()
            .durable
            .keys()
            .all(|k| k == "id" || k.starts_with("tenures/")),
    );
    drop(s);
    disk.crash();
    let mut s = open(disk);
    assert_eq!(s.seal(ID, "id/shop/counter/a", 1, position(0)), Ok(vec![a]));
    let mut long = append(1);
    long.actor = format!("t/shop/counter/{}", "x".repeat(COMPONENT_BYTES + 1));
    assert_eq!(s.append(ID, long), Err(Error::Invalid));
}

/// A holder tells a store where the bucket is before its record names
/// that store, and before it has landed anything of its own generation:
/// a position of an earlier generation. Answered as done, and nothing is
/// stored: a tenure appears on a store only at an append or a seal, so
/// being told creates none, and passes none of the actor's earlier
/// tenures.
#[test]
fn a_landing_of_an_earlier_generation_opens_nothing() {
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    let before = |disk: &MemoryDisk| disk.0.lock().unwrap().durable.clone();
    // An earlier tenure of the actor, with a segment the bucket lacks.
    let held = segment(1, 1, Position::default(), 9);
    assert_eq!(s.append(ID, held.clone()), Ok(Answer::Held));
    let files = before(&disk);
    // A hold at generation 3, restored at that segment, tells the store.
    assert_eq!(s.landed(ID, ACTOR, 3, held.segment), Ok(()));
    // And one restored at nothing.
    assert_eq!(s.landed(ID, ACTOR, 3, Position::default()), Ok(()));
    assert_eq!(s.tenures(), 1);
    assert_eq!(before(&disk), files);
    // The earlier tenure is not passed: its seal still returns what it
    // holds.
    assert_eq!(
        s.seal(ID, ACTOR, 1, Position::default()).unwrap(),
        vec![held.clone()]
    );
    // A position of a later generation than the tenure's is still refused.
    let later = Position {
        generation: 4,
        txid: 2,
    };
    assert_eq!(s.landed(ID, ACTOR, 3, later), Err(Error::Invalid));
    // Once the store holds a segment of the tenure, a position of an
    // earlier generation is not one of its chain.
    let first = segment(3, 2, held.segment, 9);
    assert_eq!(s.append(ID, first.clone()), Ok(Answer::Held));
    assert_eq!(s.landed(ID, ACTOR, 3, held.segment), Err(Error::Invalid));
    // Landed, the tenure holds nothing: told again, done, nothing stored.
    s.landed(ID, ACTOR, 3, first.segment).unwrap();
    let files = before(&disk);
    assert_eq!(s.landed(ID, ACTOR, 3, held.segment), Ok(()));
    assert_eq!(before(&disk), files);
}

/// The disk is full: it takes no file any more, but has kept room for some.
fn full(disk: &MemoryDisk, kept: bool) {
    let mut d = disk.0.lock().unwrap();
    d.free = Some(0);
    d.kept = kept;
}

/// On a full disk a landing is written and frees what it covers. No new segment is held until
/// room for the next landing was put aside again, and one that is held already is so still.
#[test]
fn a_landing_on_a_full_disk_frees_it() {
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    for txid in 1..=5 {
        s.append(ID, append(txid)).unwrap();
    }
    full(&disk, true);
    // Never for a segment: it would take the room that frees more.
    assert!(matches!(s.append(ID, append(6)), Err(Error::Disk(_))));
    assert!(disk.0.lock().unwrap().kept);
    assert_eq!(s.append(ID, append(5)), Ok(Answer::Held));
    s.landed(ID, ACTOR, 1, position(4)).unwrap();
    assert_eq!(s.bytes(), 8);
    let free = {
        let d = disk.0.lock().unwrap();
        assert!(!d.kept);
        d.free.unwrap()
    };
    assert_eq!(free, KEPT - 1 + 4);
    // Room for one, but none kept: not held, and the one before still is.
    disk.0.lock().unwrap().free = Some(2);
    assert_eq!(s.append(ID, append(6)), Ok(Answer::NoRoom));
    assert_eq!(s.append(ID, append(5)), Ok(Answer::Held));
    disk.0.lock().unwrap().free = Some(3 * KEPT);
    assert_eq!(s.append(ID, append(6)), Ok(Answer::Held));
    assert!(disk.0.lock().unwrap().kept);
    drop(s);
    disk.crash();
    let mut s = open(disk);
    let tail = s.seal(ID, ACTOR, 1, position(4)).unwrap();
    assert_eq!(tail, [append(5), append(6)]);
}

/// So is a seal, of a tenure it knows and of one it never saw, which takes two files: it
/// gives the tail, and refuses a late first append, after a restart too.
#[test]
fn a_seal_on_a_full_disk_gives_the_tail() {
    for known in [true, false] {
        let disk = MemoryDisk::default();
        let mut s = open(disk.clone());
        if known {
            s.append(ID, append(1)).unwrap();
        }
        full(&disk, true);
        let tail = s.seal(ID, ACTOR, 1, position(0)).unwrap();
        assert_eq!(tail.len(), usize::from(known));
        drop(s);
        disk.crash();
        let mut s = open(disk);
        assert_eq!(s.seal(ID, ACTOR, 1, position(0)).unwrap(), tail);
        assert_eq!(s.append(ID, append(1)), Err(Error::Sealed));
    }
}

/// With nothing kept, or where somebody else took it, both fail and nothing is lost: what
/// is held stays, no empty tail is given, and both go on once there is room.
#[test]
fn a_full_disk_with_nothing_kept_loses_nothing() {
    let disk = MemoryDisk::default();
    let mut s = open(disk.clone());
    s.append(ID, append(1)).unwrap();
    full(&disk, false);
    assert!(s.landed(ID, ACTOR, 1, position(1)).is_err());
    assert!(s.seal(ID, ACTOR, 1, position(0)).is_err());
    assert!(s.seal(ID, "tenant/app/counter/b", 1, position(0)).is_err());
    assert_eq!(s.bytes(), 8);
    disk.0.lock().unwrap().free = Some(9);
    let tail = s.seal(ID, ACTOR, 1, position(0)).unwrap();
    assert_eq!(tail, [append(1)]);
}
