use super::*;
use crate::hold_cell::{HoldHead, Peers};
use crate::lease::Version;
use crate::recorded_head::{NodeName, StoreId, Witness};
use crate::witness::{ACTOR_BYTES, ANSWER_WAIT};

fn cell() -> Mutex<Option<Hold>> {
    Mutex::new(Some(Hold {
        key: "owners/x".into(),
        generation: 3,
        version: Version("v".into()),
        previous: None,
        died_at_ms: None,
        head: HoldHead {
            acknowledged: Some(Position::Empty),
            peers: Peers {
                witness: Some(Witness {
                    node: NodeName::new("w").unwrap(),
                    store: StoreId([1; 16]),
                }),
                ..Peers::default()
            },
            ..HoldHead::default()
        },
    }))
}

fn at(txid: u64) -> Position {
    Position::Known {
        generation: 3,
        txid,
        checksum: txid * 7,
    }
}

fn head(c: &Mutex<Option<Hold>>) -> (Option<Position>, bool) {
    let g = c.lock().unwrap();
    let h = g.as_ref().unwrap();
    (h.head.acknowledged, h.head.peers.drained)
}

#[test]
fn held_is_acknowledged_at_the_answer_and_drained_at_the_last_landing() {
    let c = cell();
    let mut q = Queue::new();
    q.drained_if_empty(&c);
    assert_eq!(head(&c), (Some(Position::Empty), true));
    q.push(1, at(1), 10, 0, ());
    let ms = Duration::from_millis(5);
    assert_eq!(
        q.answered(&c, || true, 1, WitnessReply::Held, ms, 5),
        Decision::PeerHeld
    );
    // The head moved at the answer; the witness may hold it alone.
    assert_eq!(head(&c), (Some(at(1)), false));
    q.push(2, at(2), 10, 6, ());
    assert_eq!(
        q.answered(&c, || true, 2, WitnessReply::Held, ms, 8),
        Decision::PeerHeld
    );
    let landed = q.landed(&c, || true, 1).unwrap().unwrap();
    assert!(!landed.acknowledged && !landed.empty);
    assert_eq!(head(&c), (Some(at(2)), false));
    // Only the oldest lands.
    assert!(q.landed(&c, || true, 3).is_none());
    let landed = q.landed(&c, || true, 2).unwrap().unwrap();
    assert!(landed.empty);
    // Landing never moves the head back.
    assert_eq!(head(&c), (Some(at(2)), true));
}

/// Validity is read under the cell's lock when the answer is judged,
/// not when the witness was asked.
#[test]
fn an_answer_after_the_lease_ran_out_is_not_an_acknowledgement() {
    let c = cell();
    let mut q = Queue::new();
    q.push(1, at(1), 10, 0, ());
    let d = q.answered(&c, || false, 1, WitnessReply::Held, Duration::ZERO, 0);
    assert_eq!(d, Decision::Invalid);
    assert_eq!(head(&c).0, Some(Position::Empty));
    // Nor once the hold ended.
    let ended = hold_cell::end(&c).unwrap();
    assert_eq!(ended.head.acknowledged, Some(Position::Empty));
    assert_eq!(
        q.recheck(&c, || true, 1, 0),
        Decision::Invalid,
        "an ended hold acknowledges nothing"
    );
    // Its landing is the bucket's, unacknowledged: the write too.
    assert!(matches!(q.landed(&c, || true, 1), Some(Err(Late))));
    assert!(q.is_empty());
    assert_eq!(q.recheck(&c, || true, 1, 0), Decision::Invalid);
    let d = q.answered(&c, || true, 1, WitnessReply::Held, Duration::ZERO, 0);
    assert_eq!(d, Decision::Invalid);
}

#[test]
fn no_room_and_a_silent_witness_wait_for_the_bucket() {
    let c = cell();
    let mut q = Queue::new();
    q.push(1, at(1), 10, 0, ());
    let d = q.answered(&c, || true, 1, WitnessReply::NoRoom, Duration::ZERO, 0);
    assert_eq!(d, Decision::Wait);
    assert!(!q.level_ended(), "no room keeps the level");
    assert_eq!(q.recheck(&c, || true, 1, 0), Decision::Wait);
    let landed = q.landed(&c, || true, 1).unwrap().unwrap();
    assert!(landed.acknowledged && landed.empty);
    assert_eq!(head(&c), (Some(at(1)), true));
    // A missing answer ends the level: later writes wait too.
    q.push(2, at(2), 10, 0, ());
    let late = ANSWER_WAIT + Duration::from_millis(1);
    assert_eq!(
        q.answered(&c, || true, 2, WitnessReply::Pending, late, 0),
        Decision::Wait
    );
    assert!(q.level_ended());
    q.push(3, at(3), 10, 0, ());
    let d = q.answered(&c, || true, 3, WitnessReply::Held, Duration::ZERO, 0);
    assert_eq!(d, Decision::Wait);
    // A landing first: the answer finds it acknowledged already.
    let _ = q.landed(&c, || true, 2).unwrap().unwrap();
    let _ = q.landed(&c, || true, 3).unwrap().unwrap();
    let d = q.answered(&c, || true, 3, WitnessReply::Held, Duration::ZERO, 0);
    assert_eq!(d, Decision::Bucket);
    assert_eq!(head(&c), (Some(at(3)), true));
    // A silence after the landing still ends the level.
    let mut q = Queue::new();
    q.push(1, at(4), 10, 0, ());
    let _ = q.landed(&c, || true, 1).unwrap().unwrap();
    let d = q.answered(&c, || true, 1, WitnessReply::Pending, late, 0);
    assert_eq!(d, Decision::Bucket);
    assert!(q.level_ended());
}

/// 4 MiB and 2 s, counting the write's own segment; a wait at the
/// bound ends when the backlog shrinks.
#[test]
fn the_bounds_hold_a_write_until_the_backlog_shrinks() {
    let c = cell();
    let mut q = Queue::new();
    let mib = 1 << 20;
    for txid in 1..=4 {
        q.push(txid, at(txid), mib, 0, ());
        let d = q.answered(&c, || true, txid, WitnessReply::Held, Duration::ZERO, 0);
        assert_eq!(d, Decision::PeerHeld);
    }
    assert_eq!(q.bounds(0).bytes, ACTOR_BYTES);
    q.push(5, at(5), 1, 0, ());
    let d = q.answered(&c, || true, 5, WitnessReply::Held, Duration::ZERO, 0);
    assert_eq!(d, Decision::Wait);
    assert_eq!(head(&c).0, Some(at(4)));
    let _ = q.landed(&c, || true, 1).unwrap().unwrap();
    assert_eq!(q.recheck(&c, || true, 5, 1), Decision::PeerHeld);
    assert_eq!(head(&c).0, Some(at(5)));
    // The age of the oldest segment.
    let mut q = Queue::new();
    let c = cell();
    q.push(1, at(1), 1, 0, ());
    assert_eq!(
        q.answered(&c, || true, 1, WitnessReply::Held, Duration::ZERO, 2_000),
        Decision::PeerHeld
    );
    q.push(2, at(2), 1, 2_001, ());
    assert_eq!(
        q.answered(&c, || true, 2, WitnessReply::Held, Duration::ZERO, 2_001),
        Decision::Wait
    );
    let _ = q.landed(&c, || true, 1).unwrap().unwrap();
    assert_eq!(q.recheck(&c, || true, 2, 2_002), Decision::PeerHeld);
}

/// A release with a backlog keeps the witness as a tail (rule 5).
#[test]
fn a_hold_that_ends_with_a_backlog_keeps_its_witness() {
    let c = cell();
    let mut q = Queue::new();
    q.drained_if_empty(&c);
    q.push(1, at(1), 10, 0, ());
    q.answered(&c, || true, 1, WitnessReply::Held, Duration::ZERO, 0);
    let ended = hold_cell::end(&c).unwrap();
    assert!(!ended.head.peers.drained);
    assert_eq!(ended.head.acknowledged, Some(at(1)));
    let tail = ended.head.peers.released_tail(3).unwrap().unwrap();
    assert_eq!(tail.generation, 3);
}

/// A segment that landed before its answer, and whose answer then came
/// too late: the level ended, so no append will carry the landing the
/// witness is owed. It is still owed, and taken to be told in the
/// background; while the level lasts it waits for the next append.
#[test]
fn a_landing_owed_when_the_level_ended_is_still_told() {
    let c = cell();
    let mut q = Queue::new();
    q.push(1, at(1), 10, 0, ());
    let landed = q.landed(&c, || true, 1).unwrap().unwrap();
    assert!(!landed.held);
    assert_eq!(q.take_owed_after_end(), None, "the level lasts");
    let late = ANSWER_WAIT + Duration::from_millis(1);
    q.answered(&c, || true, 1, WitnessReply::Held, late, 0);
    assert!(q.level_ended());
    assert_eq!(q.take_owed_after_end(), Some(1));
    assert_eq!(q.take_owed_after_end(), None);
    // After the level ended: owed at each landing the witness did not
    // answer "held" for.
    q.push(2, at(2), 10, 0, ());
    q.landed(&c, || true, 2).unwrap().unwrap();
    q.bypassed(3);
    assert_eq!(q.take_owed_after_end(), Some(3));
}

/// The newest segment the bucket holds of the tenure, for the end of
/// the hold: landings and writes acknowledged by the bucket alone.
#[test]
fn the_bucket_head_follows_landings_and_bypasses() {
    let c = cell();
    let mut q = Queue::new();
    assert_eq!(q.bucket_head(), None);
    q.push(1, at(1), 10, 0, ());
    q.push(2, at(2), 10, 0, ());
    assert_eq!(q.bucket_head(), None);
    q.landed(&c, || true, 1).unwrap().unwrap();
    assert_eq!(q.bucket_head(), Some(1));
    q.landed(&c, || true, 2).unwrap().unwrap();
    q.bypassed(3);
    assert_eq!(q.bucket_head(), Some(3));
}

/// A level that ended comes back only with every segment in the
/// bucket, the store told where the bucket is now, and no rewrite of
/// the record unresolved; an answer asked before it came back neither
/// acknowledges nor ends it.
#[test]
fn a_reopened_level_ignores_answers_of_before() {
    let c = cell();
    let mut q = Queue::new();
    let ms = Duration::from_millis(5);
    assert_eq!(q.resume(&c, || true, None), Err(NotNow::LevelOn));
    assert_eq!(q.rewritable(), Err(NotNow::LevelOn));
    q.push(1, at(1), 10, 0, ());
    let before = q.naming();
    // No answer in time: the level ends, the write waits.
    assert_eq!(
        q.answered_under(
            before,
            &c,
            || true,
            1,
            WitnessReply::Pending,
            ANSWER_WAIT,
            5
        ),
        Decision::Wait
    );
    assert!(q.level_ended());
    assert_eq!(q.resume(&c, || true, None), Err(NotNow::Backlog));
    assert_eq!(q.rewritable(), Err(NotNow::Backlog));
    assert!(q.landed(&c, || true, 1).unwrap().unwrap().acknowledged);
    assert_eq!(q.rewritable(), Ok(()));
    // The store was told a head the bucket has passed, or none.
    assert_eq!(q.resume(&c, || true, None), Err(NotNow::Moved));
    // A hold that is no longer valid, or is writing its record again.
    assert_eq!(q.resume(&c, || false, Some(1)), Err(NotNow::Late));
    let attempt = crate::hold_cell::Attempt {
        witness: None,
        head: at(1),
        idle_since_ms: None,
        loss_accepted: None,
        anchors: false,
        sent: true,
    };
    c.lock().unwrap().as_mut().unwrap().head.peers.rewrite = Some(attempt);
    assert_eq!(q.resume(&c, || true, Some(1)), Err(NotNow::Unresolved));
    assert_eq!(q.renamed(&c, || true), Err(NotNow::Unresolved));
    c.lock().unwrap().as_mut().unwrap().head.peers.rewrite = None;
    let after = q.resume(&c, || true, Some(1)).unwrap();
    assert_ne!(after, before);
    assert!(!q.level_ended());
    // The answer of before, an error: dropped.
    assert_eq!(
        q.answered_under(before, &c, || true, 1, WitnessReply::Failed, ms, 9),
        Decision::Bucket
    );
    assert!(!q.level_ended());
    // A write of the level that came back.
    q.push(2, at(2), 10, 10, ());
    assert_eq!(
        q.answered_under(after, &c, || true, 2, WitnessReply::Held, ms, 15),
        Decision::PeerHeld
    );
    assert_eq!(head(&c), (Some(at(2)), false));
    // A stale "held" for a segment still queued acknowledges nothing.
    q.push(3, at(3), 10, 16, ());
    assert_eq!(
        q.answered_under(before, &c, || true, 3, WitnessReply::Held, ms, 20),
        Decision::Wait
    );
    assert_eq!(head(&c), (Some(at(2)), false));
    // Ended on purpose (its witness is leaving): as any end.
    q.end_level();
    assert!(q.level_ended());
    assert_eq!(q.rewritable(), Err(NotNow::Backlog));
}

/// What is kept of a hold that ended is cut after the last write that was
/// acknowledged on the witness: not the one it held past the bounds, nor the
/// ones it refused, did not answer for, or was not asked about. The payloads
/// of those go, and nothing is queued any more.
#[test]
fn a_frozen_queue_has_the_acknowledged_writes_only() {
    use std::rc::Rc;
    let ms = Duration::from_millis(5);
    let token = Rc::new(());
    let refused = [
        Some((WitnessReply::Held, 2_100)),
        Some((WitnessReply::NoRoom, 5)),
        Some((WitnessReply::Pending, 5)),
        Some((WitnessReply::Failed, 5)),
        None,
    ];
    for last in refused {
        let c = cell();
        let mut q = Queue::new();
        for n in 1..=3 {
            q.push(n, at(n), 10, 0, (n, Rc::clone(&token)));
            q.answered(&c, || true, n, WitnessReply::Held, ms, 5);
        }
        let _ = q.landed(&c, || true, 1).unwrap().unwrap();
        q.push(4, at(4), 10, 5, (4, Rc::clone(&token)));
        if let Some((reply, now)) = last {
            q.asking(4);
            let decision = q.answered(&c, || true, 4, reply, ms, now);
            assert_eq!(decision, Decision::Wait, "{last:?}");
        }
        q.push(5, at(5), 10, 6, (5, Rc::clone(&token)));
        assert!(!q.leaves_more(), "the hold has not ended");
        let (landed, kept) = q.freeze("given up");
        // The witness may hold the fourth only if it was asked for it.
        assert_eq!(q.leaves_more(), last.is_some(), "{last:?}");
        assert_eq!(landed, Some(1));
        let txids: Vec<u64> = kept.iter().map(|(n, _)| *n).collect();
        assert_eq!(txids, [2, 3], "{last:?}");
        assert_eq!(Rc::strong_count(&token), 3);
        assert_eq!((q.len(), q.stopped()), (0, Some("given up")));
        // An upload under way when the hold ended.
        assert!(q.landed(&c, || true, 2).is_none());
    }
}

/// What is kept goes by what the release says: it names the witness from an
/// acknowledgement there until the queue is empty in a hold that lasts. A landing
/// after the end changes nothing, nor does a segment that only waits.
#[test]
fn a_tail_is_left_exactly_when_the_release_names_one() {
    let ms = Duration::from_millis(5);
    let named = |c: &Mutex<Option<Hold>>| {
        let hold = hold_cell::end(c).unwrap();
        !hold.head.peers.drained
    };
    // Never acknowledged on the witness.
    let c = cell();
    let mut q = Queue::new();
    q.drained_if_empty(&c);
    q.push(1, at(1), 10, 0, ());
    let waits = q.answered(&c, || true, 1, WitnessReply::NoRoom, ms, 5);
    assert_eq!(waits, Decision::Wait);
    assert!(!q.leaves_tail());
    assert!(!named(&c));
    // The acknowledged one lands, in the hold or after it, with or without one
    // behind it that waits.
    for (ended_first, one_waits) in [(false, false), (false, true), (true, false), (true, true)] {
        let c = cell();
        let mut q = Queue::new();
        q.drained_if_empty(&c);
        q.push(1, at(1), 10, 0, ());
        let held = q.answered(&c, || true, 1, WitnessReply::Held, ms, 5);
        assert_eq!(held, Decision::PeerHeld);
        assert!(q.leaves_tail());
        if one_waits {
            q.push(2, at(2), 10, 5, ());
        }
        let names = if ended_first {
            let names = named(&c);
            let _ = q.landed(&c, || true, 1).unwrap();
            names
        } else {
            let _ = q.landed(&c, || true, 1).unwrap();
            named(&c)
        };
        assert_eq!(names, ended_first || one_waits);
        assert_eq!(q.leaves_tail(), names, "{ended_first} {one_waits}");
        assert_eq!(q.freeze("given up"), (Some(1), Vec::new()));
        assert_eq!(q.leaves_tail(), names);
    }
}
