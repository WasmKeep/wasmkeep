//! The witness store's sweep (ADR 0046, amendment of 2026-12-12): a
//! tenure's bytes go only once the bucket returns its last segment held,
//! with the same bytes, and only up to that segment. The store itself, over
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

/// The one tenure of `generation` the store holds bytes of.
fn held(s: &Store<MemoryDisk>, generation: u64) -> Held {
    s.held()
        .find(|h| h.generation == generation)
        .unwrap_or_else(|| panic!("tenure {generation} holds nothing"))
}

/// The bucket returning segment `txid` as its owner uploaded it.
fn uploaded(txid: u64) -> Vec<u8> {
    txid.to_be_bytes().to_vec()
}

/// The issue's case: the owner's last landing was never told. Once the
/// bucket returns the last segment held, everything held goes; the tenure,
/// its actor's newest, stays with its landing mark there.
#[test]
fn a_tenure_whose_last_segment_is_in_the_bucket_is_emptied_and_kept() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    for txid in 1..=3 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    assert_eq!(
        (judged.segment, judged.parent, judged.len, judged.bytes),
        (at(1, 3), at(1, 2), 8, 24)
    );
    assert_eq!(
        judged.key(),
        "wal/0000000000000003-0000000000000001-0000000000000001.ltx",
        "the key the owner's upload names the segment by"
    );
    // The same text as the uploaders' own key (#621).
    let uploaded_as =
        wasmkeep_cluster::replication::segment_key(&wasmkeep_cluster::replication::Segment {
            id: wasmkeep_cluster::replication::SegmentId {
                txid: 3,
                generation: 1,
            },
            parent_generation: 1,
        });
    assert_eq!(judged.key(), uploaded_as);
    assert_eq!(s.sweep(&judged, Some(&uploaded(3))), Ok(Swept::Dropped(24)));
    assert_eq!((s.bytes(), s.held().count(), s.tenures()), (0, 0, 1));
    // Its actor's newest: not retired, and what it says survives a start.
    assert_eq!(s.retirable(), 0);
    drop(s);
    disk.crash();
    let mut s = open(&disk);
    assert_eq!((s.bytes(), s.tenures()), (0, 1));
    // A takeover with a listing behind the segment is told it is behind,
    // never "nothing above your head".
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 2)), Err(Error::Gap));
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 3)), Ok(Vec::new()));
}

/// No answer, a segment not there (a history never written, or removed
/// whole), or other bytes under its key: nothing is dropped.
#[test]
fn a_tenure_the_bucket_does_not_show_covered_keeps_its_bytes() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 1)).unwrap();
    s.append(ID, segment(1, 2, 1)).unwrap();
    let judged = held(&s, 1);
    assert_eq!(s.sweep(&judged, None), Ok(Swept::NotCovered));
    assert_eq!(s.sweep(&judged, Some(b"other")), Ok(Swept::NotCovered));
    assert_eq!(s.sweep(&judged, Some(&uploaded(1))), Ok(Swept::NotCovered));
    assert_eq!(s.sweep(&judged, Some(&[])), Ok(Swept::NotCovered));
    assert_eq!(s.bytes(), 16);
    // What a takeover seals is all there.
    assert_eq!(
        s.seal(ID, ACTOR, 1, at(0, 0)).unwrap(),
        vec![segment(1, 1, 1), segment(1, 2, 1)]
    );
}

/// The owner came back between the judgment and the drop: only what is
/// at or below the segment the bucket returned goes, and the owner goes
/// on appending on its head.
#[test]
fn a_segment_appended_after_the_judgment_is_kept() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 1)).unwrap();
    s.append(ID, segment(1, 2, 1)).unwrap();
    let judged = held(&s, 1);
    assert_eq!(
        s.append(ID, segment(1, 3, 1)),
        Ok(Answer::Held),
        "the owner calls again"
    );
    assert_eq!(s.sweep(&judged, Some(&uploaded(2))), Ok(Swept::Dropped(16)));
    assert_eq!(s.bytes(), 8);
    assert_eq!(s.append(ID, segment(1, 4, 1)), Ok(Answer::Held));
    assert_eq!(
        s.seal(ID, ACTOR, 1, at(1, 2)).unwrap(),
        vec![segment(1, 3, 1), segment(1, 4, 1)]
    );
}

/// The landing came after all, or a takeover sealed and told it, or the
/// tenure was forgotten and its name used again (an app created again):
/// the judgment is about a segment no longer held, or another tenure.
#[test]
fn a_judgment_overtaken_by_a_landing_or_another_tenure_does_nothing() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 1)).unwrap();
    let judged = held(&s, 1);
    s.landed(ID, ACTOR, 1, at(1, 1)).unwrap();
    assert_eq!(s.sweep(&judged, Some(&uploaded(1))), Ok(Swept::Gone));
    // Forgotten, then the same name, generation and segment held again.
    s.append(ID, segment(1, 2, 1)).unwrap();
    let judged = held(&s, 1);
    while s.forget("tenant/").unwrap().is_some() {}
    s.append(ID, segment(1, 1, 1)).unwrap();
    s.append(ID, segment(1, 2, 1)).unwrap();
    assert_eq!(s.sweep(&judged, Some(&uploaded(2))), Ok(Swept::Gone));
    assert_eq!(s.bytes(), 16);
}

/// A tenure below a later one of its actor that still held bytes (its
/// landing lost) is emptied by the sweep, and then retired.
#[test]
fn an_earlier_tenure_emptied_by_a_sweep_is_retired() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 1)).unwrap();
    s.append(ID, segment(2, 2, 1)).unwrap();
    assert_eq!(s.retirable(), 0, "it holds bytes");
    let judged = held(&s, 1);
    assert_eq!(s.sweep(&judged, Some(&uploaded(1))), Ok(Swept::Dropped(8)));
    assert_eq!(s.retirable(), 1);
    assert_eq!(s.retire(), Ok(Some((ACTOR.to_owned(), 1))));
    assert_eq!((s.tenures(), s.bytes()), (1, 8));
}

/// A sealed tenure whose takeover uploaded the tail but never told the
/// landing is swept the same way, and stays sealed.
#[test]
fn a_sealed_tenure_is_swept_and_stays_sealed() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.append(ID, segment(1, 1, 1)).unwrap();
    s.seal(ID, ACTOR, 1, at(0, 0)).unwrap();
    let judged = held(&s, 1);
    assert_eq!(s.sweep(&judged, Some(&uploaded(1))), Ok(Swept::Dropped(8)));
    assert_eq!(s.append(ID, segment(1, 2, 1)), Err(Error::Sealed));
    assert_eq!(s.seal(ID, ACTOR, 1, at(0, 0)), Err(Error::Gap));
}

/// A sweep cut at any step of its disk leaves a store that opens holding
/// all of the tenure or none of it up to the segment, and a poisoned
/// store sweeps nothing.
#[test]
fn a_sweep_cut_short_at_any_step_leaves_one_chain() {
    // The landing mark (write, file, directory), then two segments
    // (a removal and a directory sync each).
    for call in 1..=7 {
        for after in [false, true] {
            let disk = MemoryDisk::default();
            let mut s = open(&disk);
            s.append(ID, segment(1, 1, 1)).unwrap();
            s.append(ID, segment(1, 2, 1)).unwrap();
            let judged = held(&s, 1);
            disk.fail(call, after);
            assert_eq!(
                s.sweep(&judged, Some(&uploaded(2))),
                Err(Error::Disk),
                "call {call}"
            );
            // A landing mark the disk could not stage fails that call
            // only; any later step poisons the store until it reopens.
            let again = s.sweep(&judged, Some(&uploaded(2)));
            if call == 1 {
                assert_eq!(again, Ok(Swept::Dropped(16)));
                continue;
            }
            assert_eq!(again, Err(Error::Poisoned), "call {call}");
            drop(s);
            disk.crash();
            let mut s = open(&disk);
            let left = s.bytes();
            assert!(left == 0 || left == 16, "call {call} after {after}: {left}");
            if left == 16 {
                let judged = held(&s, 1);
                assert_eq!(s.sweep(&judged, Some(&uploaded(2))), Ok(Swept::Dropped(16)));
            }
            assert_eq!(s.append(ID, segment(1, 3, 1)), Ok(Answer::Held));
        }
    }
}
