//! When a witness store forgets a tenure (ADR 0046): the store itself, over
//! the crashable disk the simulations use.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[allow(dead_code, unreachable_pub)]
#[path = "../../../sim/tests/support/witness.rs"]
mod support;
#[allow(dead_code, unreachable_pub)]
#[path = "../src/witness.rs"]
mod witness;

use support::*;
use witness::*;

fn open(disk: &MemoryDisk) -> Store<MemoryDisk> {
    Store::open(disk.clone(), ID, STORE_BYTES).unwrap()
}

/// Segment `txid` of tenure `generation`, on a parent of `parent_generation`.
fn segment(generation: u64, txid: u64, parent_generation: u64) -> Append {
    Append {
        actor: ACTOR.into(),
        generation,
        segment: Position { generation, txid },
        parent: Position {
            generation: if txid == 1 { 0 } else { parent_generation },
            txid: txid - 1,
        },
        bytes: txid.to_be_bytes().to_vec(),
    }
}

fn at(generation: u64, txid: u64) -> Position {
    Position { generation, txid }
}

fn files_of(disk: &MemoryDisk, generation: u64) -> Vec<String> {
    let tenure = format!("@{generation:016x}/");
    let image = disk.0.lock().unwrap();
    image
        .durable
        .keys()
        .filter(|k| k.contains(&tenure))
        .cloned()
        .collect()
}

/// A tenure that holds nothing is removed, files and all, once a later
/// tenure of its actor is on the store; before the change it stayed for
/// good, and every start read it.
#[test]
fn a_tenure_below_a_later_one_is_retired_once_it_holds_nothing() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    s.append(ID, segment(1, 2, 1)).unwrap();
    s.landed(ID, ACTOR, 1, at(1, 2)).unwrap();
    // Its actor's newest tenure: kept, whatever it holds.
    assert_eq!((s.retirable(), s.retire()), (0, Ok(None)));
    s.append(ID, segment(2, 3, 1)).unwrap();
    assert_eq!(s.retirable(), 1);
    assert_eq!(s.retire(), Ok(Some((ACTOR.to_owned(), 1))));
    assert_eq!((s.retirable(), s.tenures()), (0, 1));
    assert_eq!(files_of(&disk, 1), Vec::<String>::new());
    // Gone for good, and the later tenure is untouched.
    drop(s);
    disk.crash();
    let mut s = open(&disk);
    assert_eq!((s.retirable(), s.tenures(), s.bytes()), (0, 1, 8));
    assert_eq!(
        s.seal(ID, ACTOR, 2, at(1, 2)).unwrap(),
        vec![segment(2, 3, 1)]
    );
}

/// A sealed tenure is retired the same way: its base, its landing and its
/// seal all go.
#[test]
fn a_sealed_tenure_is_retired_once_a_later_one_passes_it() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    assert_eq!(
        s.seal(ID, ACTOR, 1, at(0, 0)).unwrap(),
        vec![segment(1, 1, 0)]
    );
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    assert_eq!(files_of(&disk, 1).len(), 3);
    assert_eq!(s.retire(), Ok(None));
    s.append(ID, segment(3, 2, 1)).unwrap();
    assert_eq!(s.retire(), Ok(Some((ACTOR.to_owned(), 1))));
    assert_eq!(files_of(&disk, 1), Vec::<String>::new());
}

/// What a tenure still holds is never removed by a retirement: the tenure
/// stays, its seal still returns it, and it goes once its landing is told.
#[test]
fn a_tenure_that_holds_bytes_is_kept_until_they_land() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    s.append(ID, segment(2, 2, 1)).unwrap();
    assert_eq!((s.retirable(), s.retire()), (0, Ok(None)));
    assert_eq!(
        s.seal(ID, ACTOR, 1, at(0, 0)).unwrap(),
        vec![segment(1, 1, 0)]
    );
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    assert_eq!(s.retire(), Ok(Some((ACTOR.to_owned(), 1))));
    assert_eq!((s.tenures(), s.bytes()), (1, 8));
}

/// A tenure that is over takes nothing more, with its files or without: an
/// append is refused, a seal of a retired one is "behind" (never "nothing
/// held above this head"), and a landing is answered as done. None of them
/// brings the tenure back.
#[test]
fn a_tenure_that_is_over_takes_no_append_and_answers_no_seal() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    s.append(ID, segment(4, 2, 1)).unwrap();
    // Below the newest, files still here.
    assert_eq!(s.append(ID, segment(1, 2, 1)), Err(Error::Sealed));
    // Never seen by this store, below the newest.
    assert_eq!(s.append(ID, segment(3, 3, 3)), Err(Error::Sealed));
    assert_eq!(s.seal(ID, ACTOR, 3, at(1, 1)), Err(Error::Gap));
    s.retire().unwrap();
    assert_eq!(s.append(ID, segment(1, 2, 1)), Err(Error::Sealed));
    assert_eq!(s.seal(ID, ACTOR, 1, at(0, 0)), Err(Error::Gap));
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 1)), Err(Error::Gap));
    assert_eq!(s.landed(ID, ACTOR, 1, at(1, 1)), Ok(()));
    assert_eq!(s.tenures(), 1);
    assert_eq!(files_of(&disk, 1), Vec::<String>::new());
    assert_eq!(files_of(&disk, 3), Vec::<String>::new());
    // Another actor's tenures are its own.
    let mut other = segment(1, 1, 0);
    other.actor = "tenant/app/counter/b".into();
    assert_eq!(s.append(ID, other), Ok(Answer::Held));
}

/// An actor's newest tenure is kept though it is sealed and holds nothing:
/// it is what tells a takeover whose listing is behind the bucket so, and
/// what refuses a late append.
#[test]
fn an_actors_newest_tenure_is_kept_sealed_and_empty() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    s.seal(ID, ACTOR, 1, at(0, 0)).unwrap();
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    assert_eq!((s.retirable(), s.retire()), (0, Ok(None)));
    drop(s);
    disk.crash();
    let mut s = open(&disk);
    assert_eq!((s.retirable(), s.retire()), (0, Ok(None)));
    assert_eq!(s.seal(ID, ACTOR, 1, at(0, 0)), Err(Error::Gap));
    assert_eq!(s.append(ID, segment(1, 2, 1)), Err(Error::Sealed));
}

/// A store written before tenures were retired opens, and retires what a
/// later tenure had passed.
#[test]
fn a_start_retires_the_tenures_an_earlier_version_left() {
    let disk = MemoryDisk::default();
    {
        let mut image = disk.0.lock().unwrap();
        let mut id = b"wasmkeep-witness-store 1\n".to_vec();
        id.extend(ID.0);
        image.durable.insert("id".into(), id);
        let position = |g: u64, t: u64| format!("{g:016x} {t:016x}\n").into_bytes();
        for generation in 1..=5_u64 {
            let prefix = format!("tenures/{ACTOR}@{generation:016x}");
            image.durable.insert(
                format!("{prefix}/base"),
                position(generation - 1, generation - 1),
            );
            image
                .durable
                .insert(format!("{prefix}/landed"), position(generation, generation));
            if generation % 2 == 0 {
                image.durable.insert(format!("{prefix}/sealed"), Vec::new());
            }
        }
    }
    let mut s = open(&disk);
    assert_eq!((s.tenures(), s.retirable()), (5, 4));
    let mut retired = Vec::new();
    while let Some((_, generation)) = s.retire().unwrap() {
        retired.push(generation);
    }
    assert_eq!(retired, [1, 2, 3, 4]);
    let left = disk.0.lock().unwrap().durable.len();
    assert_eq!(left, 3, "the id, and the newest tenure's base and landing");
}

/// A retirement cut at any step, before or after the step reached the
/// disk, leaves the store at work: the tenure is over and takes no write,
/// so nothing else depends on which of its files are left. The next start
/// opens the store and finishes.
#[test]
fn a_retirement_cut_short_at_any_step_is_finished_by_the_next_start() {
    // landed, sealed and base: a removal and a directory sync each.
    for call in 1..=6 {
        for after in [false, true] {
            let disk = MemoryDisk::default();
            let mut s = open(&disk);
            s.append(ID, segment(1, 1, 0)).unwrap();
            s.seal(ID, ACTOR, 1, at(0, 0)).unwrap();
            s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
            s.append(ID, segment(2, 2, 1)).unwrap();
            disk.fail(call, after);
            assert_eq!(
                s.retire(),
                Err(Error::Disk("injected".into())),
                "call {call}"
            );
            // Not tried again by this process, and nothing else is stopped.
            assert_eq!(s.retire(), Ok(None));
            assert_eq!(s.append(ID, segment(2, 3, 2)), Ok(Answer::Held));
            // Whatever is left of the tenure takes no write and answers
            // no seal.
            assert_eq!(s.landed(ID, ACTOR, 1, at(1, 1)), Ok(()));
            assert_eq!(s.seal(ID, ACTOR, 1, at(1, 1)), Err(Error::Gap));
            assert_eq!(s.append(ID, segment(1, 2, 1)), Err(Error::Sealed));
            drop(s);
            disk.crash();
            let mut s = open(&disk);
            // The step that failed may have reached the disk all the same,
            // with a later sync of the store's.
            while s.retire().unwrap().is_some() {}
            assert_eq!(s.tenures(), 1, "call {call} after {after}");
            assert_eq!(files_of(&disk, 1), Vec::<String>::new());
            assert_eq!(s.bytes(), 16);
            assert_eq!(s.append(ID, segment(2, 4, 2)), Ok(Answer::Held));
        }
    }
}

/// A seal of a tenure that is over and holds nothing is "behind" with its
/// files still there too: a removal cut after the landing mark went would
/// otherwise answer from the base, as if nothing had landed.
#[test]
fn a_seal_of_an_over_and_empty_tenure_is_behind_before_it_is_retired() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    s.append(ID, segment(2, 2, 1)).unwrap();
    assert_eq!(s.retirable(), 1);
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 1)), Err(Error::Gap));
    assert_eq!(s.seal(ID, ACTOR, 1, at(0, 0)), Err(Error::Gap));
    assert_eq!(files_of(&disk, 1).len(), 2, "nothing was written to it");
}

/// An app deleted, or created again: its generations start over. Its
/// tenures are forgotten with what they hold, another app's are not, and
/// the new app's first tenure is held. Left there, the old tenures refused
/// every append below their generation and answered its seals "behind".
#[test]
fn an_apps_tenures_are_forgotten_so_its_generations_can_start_over() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(7, 1, 0)).unwrap();
    s.append(ID, segment(7, 2, 7)).unwrap();
    s.seal(ID, ACTOR, 7, at(0, 0)).unwrap();
    s.append(ID, segment(9, 3, 7)).unwrap();
    s.landed(ID, ACTOR, 9, at(9, 3)).unwrap();
    let mut other = segment(1, 1, 0);
    other.actor = "tenant/app2/counter/a".into();
    s.append(ID, other.clone()).unwrap();
    // The generation went down: refused while the old tenures are there.
    assert_eq!(s.append(ID, segment(1, 1, 0)), Err(Error::Sealed));
    assert_eq!(s.seal(ID, ACTOR, 1, at(0, 0)), Err(Error::Gap));
    let mut forgotten = Vec::new();
    while let Some((_, generation)) = s.forget("tenant/app/").unwrap() {
        forgotten.push(generation);
    }
    assert_eq!(forgotten, [7, 9]);
    assert_eq!((s.tenures(), s.bytes(), s.retirable()), (1, 8, 0));
    assert_eq!(s.append(ID, segment(1, 1, 0)), Ok(Answer::Held));
    assert_eq!(
        s.seal(ID, ACTOR, 1, at(0, 0)).unwrap(),
        vec![segment(1, 1, 0)]
    );
    drop(s);
    disk.crash();
    let mut s = open(&disk);
    assert_eq!((s.tenures(), s.bytes()), (2, 16));
    assert!(s.holds(&other));
    assert_eq!(files_of(&disk, 7), Vec::<String>::new());
    assert_eq!(files_of(&disk, 9), Vec::<String>::new());
    assert_eq!(s.forget("tenant/app2/").unwrap().map(|k| k.1), Some(1));
}

/// Forgetting cut at any step leaves a store that opens, and the next
/// pass finishes.
#[test]
fn forgetting_cut_short_at_any_step_is_finished_after_a_restart() {
    // Two segments, the seal and the base: a removal and a sync each.
    for call in 1..=8 {
        for after in [false, true] {
            let disk = MemoryDisk::default();
            let mut s = open(&disk);
            s.append(ID, segment(7, 1, 0)).unwrap();
            s.append(ID, segment(7, 2, 7)).unwrap();
            s.seal(ID, ACTOR, 7, at(0, 0)).unwrap();
            disk.fail(call, after);
            assert_eq!(
                s.forget("tenant/app/"),
                Err(Error::Disk("injected".into())),
                "call {call}"
            );
            drop(s);
            disk.crash();
            let mut s = open(&disk);
            while s.forget("tenant/app/").unwrap().is_some() {}
            assert_eq!((s.tenures(), s.bytes()), (0, 0), "call {call} {after}");
            assert_eq!(files_of(&disk, 7), Vec::<String>::new());
            assert_eq!(s.append(ID, segment(1, 1, 0)), Ok(Answer::Held));
        }
    }
}

/// The replay of a held append is found by its key.
#[test]
fn a_held_segment_is_found_by_its_key() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 0)).unwrap();
    assert!(s.holds(&segment(1, 1, 0)));
    let mut other = segment(1, 1, 0);
    other.bytes = vec![9];
    assert!(!s.holds(&other));
    assert!(!s.holds(&segment(1, 2, 1)));
    assert!(!s.holds(&segment(2, 1, 0)));
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    assert!(!s.holds(&segment(1, 1, 0)));
}
