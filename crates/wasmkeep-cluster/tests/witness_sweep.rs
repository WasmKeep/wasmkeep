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

use std::collections::BTreeSet;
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

/// A segment's key in the history, as its uploaders name it.
fn key(a: &Append) -> String {
    format!(
        "wal/{:016x}-{:016x}-{:016x}.ltx",
        a.segment.txid, a.generation, a.parent.generation
    )
}

/// A snapshot's key in the history.
fn snapshot(generation: u64, txid: u64) -> String {
    format!("snapshot/{txid:016x}-{generation:016x}.ltx")
}

/// What an in-order bucket lists of tenure `generation`: its segments
/// `1..=upto`.
fn in_order(generation: u64, upto: u64) -> BTreeSet<String> {
    (1..=upto)
        .map(|txid| key(&segment(generation, txid, generation)))
        .collect()
}

/// A sweep of `judged`, the bucket returning `last` under its key and
/// listing every segment up to it, in one call.
fn sweep(s: &mut Store<MemoryDisk>, judged: &Held, last: Option<&[u8]>) -> Result<Swept, Error> {
    let keys = in_order(judged.generation, judged.segment.txid);
    s.sweep(
        judged,
        Shown {
            last,
            keys: &keys,
            over: false,
        },
        usize::MAX,
    )
}

/// #620: a sweep allowed `most` segments a call drops that many, with a
/// landing mark at the last one dropped, and says there is more. Between
/// two calls the tenure is what a landing told there leaves: the owner may
/// append, a takeover seals behind the mark is told so, and a crash keeps
/// the mark. Each call judges again from the start.
#[test]
fn a_sweep_drops_in_bounded_steps_each_a_landing() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    for txid in 1..=5 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    assert_eq!(judged.first, at(1, 1));
    assert_eq!(judged.first_key(), "wal/0000000000000001");
    let keys = in_order(1, 5);
    let last = uploaded(5);
    let shown = Shown {
        last: Some(&last),
        keys: &keys,
        over: false,
    };
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::More(16)));
    assert_eq!(s.bytes(), 24);
    assert_eq!(held(&s, 1).first, at(1, 3));
    // Between two steps: the owner came back, and appends on its head.
    assert_eq!(s.append(ID, segment(1, 6, 1)), Ok(Answer::Held));
    // A takeover whose listing is behind the mark is told so; one at the
    // mark gets everything above it.
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 1)), Err(Error::Gap));
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::More(16)));
    assert_eq!(s.bytes(), 16);
    // A crash between two steps keeps the mark at 4.
    drop(s);
    disk.crash();
    let mut s = open(&disk);
    assert_eq!((s.bytes(), held(&s, 1).first), (16, at(1, 5)));
    // The last step: up to the segment judged, never the append above it.
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::Dropped(8)));
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::Gone));
    let judged = held(&s, 1);
    assert_eq!((judged.first, judged.segment), (at(1, 6), at(1, 6)));
    // Judged again once the bucket lists 6 too.
    let keys = in_order(1, 6);
    let last = uploaded(6);
    let shown = Shown {
        last: Some(&last),
        keys: &keys,
        over: false,
    };
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::Dropped(8)));
    assert_eq!(s.bytes(), 0);
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 6)), Ok(Vec::new()));
}

/// #620: a step that finds the tenure changed under it stops there. A
/// landing told past the segment judged leaves nothing to drop; an app
/// created again (a tenure of the same name forgotten and known again)
/// is another tenure, never dropped on the first one's judgment.
#[test]
fn a_step_after_the_tenure_changed_drops_nothing_more() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    for txid in 1..=4 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    let keys = in_order(1, 4);
    let last = uploaded(4);
    let shown = Shown {
        last: Some(&last),
        keys: &keys,
        over: false,
    };
    assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::More(8)));
    while s.forget("tenant/").unwrap().is_some() {}
    for txid in 1..=4 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::Gone));
    assert_eq!(s.bytes(), 32);
    let judged = held(&s, 1);
    assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::More(8)));
    s.landed(ID, ACTOR, 1, at(1, 4)).unwrap();
    assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::Gone));
    assert_eq!(s.bytes(), 0);
}

/// The mutant of a step that does not judge again ([`Mutation::SweepUnchecked`]):
/// the app created again, its new tenure (same name, generation and
/// transactions, nothing of it in the bucket yet) loses its bytes to the
/// earlier tenure's judgment. What the test above guards against.
#[test]
fn a_step_that_does_not_judge_again_drops_another_tenures_bytes() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    s.mutate(Mutation::SweepUnchecked);
    for txid in 1..=2 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    let keys = in_order(1, 2);
    let last = uploaded(2);
    let shown = Shown {
        last: Some(&last),
        keys: &keys,
        over: false,
    };
    assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::More(8)));
    while s.forget("tenant/").unwrap().is_some() {}
    for txid in 1..=2 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    assert_ne!(s.sweep(&judged, shown, 1), Ok(Swept::Gone));
    assert!(s.bytes() < 16, "the new tenure lost bytes");
}

/// #621: the bucket returns the last segment held, but does not list an
/// earlier one (a writer that landed a later segment first). Dropping on
/// the last alone would leave a landing mark past a segment the bucket
/// never held, and a takeover that lists the chain up to the gap would be
/// told "behind" until the loss is accepted. Kept, whole.
#[test]
fn a_tenure_whose_earlier_segment_the_bucket_does_not_list_is_kept() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    for txid in 1..=3 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    let mut keys = in_order(1, 3);
    keys.remove(&key(&segment(1, 2, 1)));
    let last = uploaded(3);
    let shown = Shown {
        last: Some(&last),
        keys: &keys,
        over: false,
    };
    assert_eq!(s.sweep(&judged, shown, usize::MAX), Ok(Swept::NotCovered));
    assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::NotCovered));
    assert_eq!(s.bytes(), 24);
    // The takeover listing the chain up to the gap seals there, and
    // uploads the rest.
    assert_eq!(
        s.seal(ID, ACTOR, 1, at(1, 1)).unwrap(),
        vec![segment(1, 2, 1), segment(1, 3, 1)]
    );
}

/// A snapshot shows no segment (#622 stays open). A snapshot of the
/// tenure's own generation above its segments, with its own segment
/// listed, would show a restore never needs them, but only within one
/// lineage: a whole-app restore writes an archive's keys with their
/// generations unchanged and leaves the stores their tenures, so a foreign
/// snapshot of the same generation can sit above segments this tenure
/// never landed. Kept, whether earlier segments or the last one are
/// missing, and whatever generation the snapshot is of.
#[test]
fn a_snapshot_above_missing_segments_shows_nothing() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    for txid in 2..=5 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    let last = uploaded(5);
    let cases: [(Option<&[u8]>, BTreeSet<String>); 4] = [
        // Earlier segments missing under a snapshot at 4, its segment listed.
        (
            Some(&last),
            [
                key(&segment(1, 4, 1)),
                key(&segment(1, 5, 1)),
                snapshot(1, 4),
            ]
            .into(),
        ),
        // All of them missing under a snapshot of the same generation above.
        (None, [key(&segment(1, 6, 1)), snapshot(1, 6)].into()),
        // A later generation's.
        (None, [key(&segment(2, 6, 2)), snapshot(2, 6)].into()),
        // Other bytes under the last segment's key.
        (Some(b"other"), in_order(1, 5)),
    ];
    for (last, keys) in &cases {
        let shown = Shown {
            last: *last,
            keys,
            over: false,
        };
        assert_eq!(s.sweep(&judged, shown, usize::MAX), Ok(Swept::NotCovered));
        assert_eq!(s.sweep(&judged, shown, 1), Ok(Swept::NotCovered));
    }
    assert_eq!(s.bytes(), 32);
    // What a takeover seals is all there.
    assert_eq!(s.seal(ID, ACTOR, 1, at(1, 1)).unwrap().len(), 4);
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
    assert_eq!(
        sweep(&mut s, &judged, Some(&uploaded(3))),
        Ok(Swept::Dropped(24))
    );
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
    assert_eq!(sweep(&mut s, &judged, None), Ok(Swept::NotCovered));
    assert_eq!(
        sweep(&mut s, &judged, Some(b"other")),
        Ok(Swept::NotCovered)
    );
    assert_eq!(
        sweep(&mut s, &judged, Some(&uploaded(1))),
        Ok(Swept::NotCovered)
    );
    assert_eq!(sweep(&mut s, &judged, Some(&[])), Ok(Swept::NotCovered));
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
    assert_eq!(
        sweep(&mut s, &judged, Some(&uploaded(2))),
        Ok(Swept::Dropped(16))
    );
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
    assert_eq!(sweep(&mut s, &judged, Some(&uploaded(1))), Ok(Swept::Gone));
    // Forgotten, then the same name, generation and segment held again.
    s.append(ID, segment(1, 2, 1)).unwrap();
    let judged = held(&s, 1);
    while s.forget("tenant/").unwrap().is_some() {}
    s.append(ID, segment(1, 1, 1)).unwrap();
    s.append(ID, segment(1, 2, 1)).unwrap();
    assert_eq!(sweep(&mut s, &judged, Some(&uploaded(2))), Ok(Swept::Gone));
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
    assert_eq!(
        sweep(&mut s, &judged, Some(&uploaded(1))),
        Ok(Swept::Dropped(8))
    );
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
    assert_eq!(
        sweep(&mut s, &judged, Some(&uploaded(1))),
        Ok(Swept::Dropped(8))
    );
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
                sweep(&mut s, &judged, Some(&uploaded(2))),
                Err(Error::Disk("injected".into())),
                "call {call}"
            );
            // A landing mark the disk could not stage fails that call
            // only; any later step poisons the store until it reopens.
            let again = sweep(&mut s, &judged, Some(&uploaded(2)));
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
                assert_eq!(
                    sweep(&mut s, &judged, Some(&uploaded(2))),
                    Ok(Swept::Dropped(16))
                );
            }
            assert_eq!(s.append(ID, segment(1, 3, 1)), Ok(Answer::Held));
        }
    }
}

/// #620: a sweep in steps of one segment, cut at any disk step of any of
/// them, leaves a store that opens holding a suffix of the tenure on one
/// chain, its landing mark at a segment the bucket showed.
#[test]
fn a_sweep_in_steps_cut_short_at_any_step_leaves_one_chain() {
    // Each step: the landing mark (write, file, directory), then one
    // segment (a removal and a directory sync).
    for call in 1..=10 {
        for after in [false, true] {
            let disk = MemoryDisk::default();
            let mut s = open(&disk);
            s.append(ID, segment(1, 1, 1)).unwrap();
            s.append(ID, segment(1, 2, 1)).unwrap();
            let judged = held(&s, 1);
            let keys = in_order(1, 2);
            let last = uploaded(2);
            let shown = Shown {
                last: Some(&last),
                keys: &keys,
                over: false,
            };
            disk.fail(call, after);
            let failed = loop {
                match s.sweep(&judged, shown, 1) {
                    Ok(Swept::More(8)) => {}
                    Err(e) => break e,
                    other => panic!("call {call} after {after}: {other:?}"),
                }
            };
            assert_eq!(
                failed,
                Error::Disk("injected".into()),
                "call {call} after {after}"
            );
            drop(s);
            disk.crash();
            let mut s = open(&disk);
            let left = s.bytes();
            assert!(
                [0, 8, 16].contains(&left),
                "call {call} after {after}: {left}"
            );
            if left > 0 {
                let judged = held(&s, 1);
                assert_eq!(judged.segment, at(1, 2));
                let expected = if left == 16 {
                    Swept::More(8)
                } else {
                    Swept::Dropped(8)
                };
                assert_eq!(s.sweep(&judged, shown, 1), Ok(expected));
            }
            assert_eq!(s.append(ID, segment(1, 3, 1)), Ok(Answer::Held));
        }
    }
}

/// #622: the actor's record shows the tenure over, and a later
/// generation's compaction left nothing of it in the bucket: everything
/// held up to the segment judged goes, in steps, and nothing above it. The
/// step judges the tenure again like any other.
#[test]
fn a_tenure_its_record_shows_over_is_emptied_whatever_the_bucket_lists() {
    let disk = MemoryDisk::default();
    let mut s = open(&disk);
    for txid in 1..=3 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    let judged = held(&s, 1);
    let collected: BTreeSet<String> = [snapshot(2, 9)].into();
    let mut shown = Shown {
        last: None,
        keys: &collected,
        over: false,
    };
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::NotCovered));
    shown.over = true;
    s.append(ID, segment(1, 4, 1)).unwrap();
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::More(16)));
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::Dropped(8)));
    assert_eq!(held(&s, 1).segment, at(1, 4), "above the judgment: kept");
    // Known again since under the same name (an app created again): the
    // old judgment drops nothing of it.
    let judged = held(&s, 1);
    while s.forget("tenant/app/").unwrap().is_some() {}
    for txid in 1..=4 {
        s.append(ID, segment(1, txid, 1)).unwrap();
    }
    assert_eq!(s.sweep(&judged, shown, 2), Ok(Swept::Gone));
    assert_eq!(s.bytes(), 32);
}

/// The same sweep cut at each disk step: the store opens holding a suffix
/// of the tenure on one chain, and the next sweep finishes it.
#[test]
fn a_sweep_of_a_tenure_that_is_over_cut_at_any_step_leaves_one_chain() {
    for call in 1..=10 {
        for after in [false, true] {
            let disk = MemoryDisk::default();
            let mut s = open(&disk);
            s.append(ID, segment(1, 1, 1)).unwrap();
            s.append(ID, segment(1, 2, 1)).unwrap();
            let judged = held(&s, 1);
            let shown = Shown {
                last: None,
                keys: &BTreeSet::new(),
                over: true,
            };
            disk.fail(call, after);
            while let Ok(swept) = s.sweep(&judged, shown, 1) {
                assert_eq!(swept, Swept::More(8), "call {call} after {after}");
            }
            drop(s);
            disk.crash();
            let mut s = open(&disk);
            let left = s.bytes();
            assert!([0, 8, 16].contains(&left), "call {call} after {after}");
            if left > 0 {
                let judged = held(&s, 1);
                assert_eq!(judged.segment, at(1, 2));
                assert_eq!(
                    s.sweep(&judged, shown, usize::MAX),
                    Ok(Swept::Dropped(left))
                );
            }
            assert_eq!(s.bytes(), 0);
        }
    }
}
