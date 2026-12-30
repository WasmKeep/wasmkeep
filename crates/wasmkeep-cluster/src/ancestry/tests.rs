use super::*;
use crate::recorded_head::Completeness;
use crate::replication::{Segment, segment_key, snapshot_key};

fn id(generation: u64, txid: u64) -> SegmentId {
    SegmentId { generation, txid }
}

fn known(generation: u64, txid: u64) -> Position {
    Position::Known {
        generation,
        txid,
        checksum: 7,
    }
}

/// The record says: hold `hold` took `head`.
fn says(head: Position, hold: u64) -> Requirement {
    Requirement {
        in_bucket: None,
        head,
        set_at: hold,
        completeness: Completeness::Complete,
    }
}

fn stamp(hold: u64, end: SegmentId) -> Option<Stamp> {
    Some(Stamp { hold, end })
}

/// Snapshots at `snapshots`, and segments `(generation, txid, parent generation)`.
fn listing(snapshots: &[(u64, u64)], segments: &[(u64, u64, u64)]) -> Listing {
    let snapshots = snapshots.iter().map(|&(g, t)| snapshot_key(id(g, t)));
    let segments = segments.iter().map(|&(g, t, parent_generation)| {
        segment_key(&Segment {
            id: id(g, t),
            parent_generation,
        })
    });
    let keys: Vec<String> = snapshots.chain(segments).collect();
    Listing::from_keys(keys.iter().map(String::as_str))
}

/// Where the history ends and how much was left out.
fn ends(listing: &Listing, recorded: Option<&Requirement>) -> (SegmentId, usize) {
    let decided = decide(listing.clone(), recorded).unwrap();
    (decided.plan.head(), decided.left_out)
}

#[test]
fn a_late_upload_beside_the_recorded_head_is_left_out() {
    // Holds 1 and 2 died with (1,3) and (2,3) on their way, both on (1,2); hold 3 read
    // the first, and recorded it.
    let both = listing(&[(1, 1)], &[(1, 2, 1), (1, 3, 1), (2, 3, 1)]);
    assert_eq!(ends(&both, None), (id(2, 3), 0));
    assert_eq!(
        ends(&both, Some(&says(known(1, 3), 3))),
        (id(1, 3), 1),
        "the later hold's upload is on the branch left out"
    );
    // What is left is planned as ever, and is what the planner alone makes of it.
    let decided = decide(both, Some(&says(known(1, 3), 3))).unwrap();
    assert_eq!(decided.plan, plan_restore(&decided.listing).unwrap());
    assert_eq!(decided.listing, listing(&[(1, 1)], &[(1, 2, 1), (1, 3, 1)]));
}

#[test]
fn what_the_stamps_own_hold_and_later_ones_wrote_stays() {
    // Hold 3 stamped (1,2), then wrote on it; hold 5 wrote on that.
    let recorded = says(known(1, 2), 3);
    let on = listing(&[(1, 1)], &[(1, 2, 1), (2, 3, 1), (3, 3, 1)]);
    assert_eq!(ends(&on, Some(&recorded)), (id(3, 3), 1));
    let later = listing(&[(1, 1)], &[(1, 2, 1), (3, 3, 1), (5, 4, 3)]);
    assert_eq!(ends(&later, Some(&recorded)), (id(5, 4), 0));
}

/// A hold that did not go by the record took the late upload, which goes on from the recorded
/// head, wrote on it, and died: its write was acknowledged, and the stamp is of before.
#[test]
fn a_late_upload_that_a_later_hold_built_on_is_the_history() {
    let listed = listing(&[], &[(1, 1, 0), (1, 2, 1), (3, 3, 1)]);
    let says = says(known(1, 1), 2);
    assert_eq!(ends(&listed, Some(&says)), (id(3, 3), 0));
    // Over any number of steps, and whoever the last one is of.
    let listed = listing(
        &[],
        &[(1, 1, 0), (1, 2, 1), (3, 3, 1), (3, 4, 3), (5, 5, 3)],
    );
    assert_eq!(ends(&listed, Some(&says)), (id(5, 5), 0));
}

/// Another late upload on the branch that was built on, which nobody went on from: left out,
/// whether it is beside what was built on or above it.
#[test]
fn what_landed_late_on_a_branch_that_was_built_on_is_left_out() {
    let says = says(known(1, 1), 3);
    let listed = listing(
        &[],
        &[
            (1, 1, 0),
            (1, 2, 1),
            (1, 3, 1),
            (1, 4, 1),
            (2, 2, 1),
            (4, 3, 1),
        ],
    );
    let decided = decide(listed, Some(&says)).unwrap();
    assert_eq!((decided.plan.head(), decided.left_out), (id(4, 3), 3));
    assert_eq!(
        decided.listing,
        listing(&[], &[(1, 1, 0), (1, 2, 1), (4, 3, 1)])
    );
}

/// What was built on is there as a snapshot only: what went on from it still needs it.
#[test]
fn a_snapshot_that_a_later_hold_built_on_is_the_history() {
    let says = says(known(1, 1), 2);
    let listed = listing(&[(1, 1), (1, 2)], &[(3, 3, 1)]);
    let decided = decide(listed.clone(), Some(&says)).unwrap();
    assert_eq!((decided.plan.head(), decided.left_out), (id(3, 3), 0));
    assert_eq!(decided.plan.snapshot, Some(id(1, 2)));
    assert_eq!(decided.listing, listed);
}

#[test]
fn a_late_reset_does_not_hide_a_first_snapshot() {
    // An idle expiry of an empty history: its reset (1,1) lands after hold 2's snapshot.
    let late = listing(&[(2, 1)], &[(1, 1, 0)]);
    assert_eq!(ends(&late, None), (id(1, 1), 0));
    assert_eq!(ends(&late, Some(&says(known(2, 1), 2))), (id(2, 1), 1));
}

#[test]
fn a_late_upload_without_its_parent_is_no_missing_link() {
    let late = listing(&[(2, 2)], &[(3, 2, 1)]);
    assert_eq!(
        decide(late.clone(), None).unwrap_err(),
        PlanError::Missing { missing: id(1, 1) }
    );
    assert_eq!(ends(&late, Some(&says(known(2, 2), 5))), (id(2, 2), 1));
}

#[test]
fn a_late_snapshot_beside_the_chain_is_left_out_too() {
    let late = listing(&[(1, 1), (2, 3)], &[(1, 2, 1), (1, 3, 1), (2, 3, 1)]);
    assert_eq!(ends(&late, Some(&says(known(1, 3), 3))), (id(1, 3), 2));
}

#[test]
fn nothing_is_left_out_of_a_listing_that_does_not_show_the_recorded_head() {
    // The head itself, or a link to it, is not listed yet: ADR 0035's proof decides.
    let recorded = says(known(1, 3), 3);
    let behind = listing(&[(1, 1)], &[(1, 2, 1), (2, 3, 1)]);
    assert_eq!(ends(&behind, Some(&recorded)), (id(2, 3), 0));
    let gap = listing(&[], &[(1, 3, 1), (2, 1, 0)]);
    assert_eq!(ends(&gap, Some(&recorded)), (id(2, 1), 0));
    // Below a snapshot on the chain a collection took the rest: that is no gap.
    let collected = listing(&[(1, 3)], &[(1, 3, 1), (2, 3, 1)]);
    assert_eq!(ends(&collected, Some(&recorded)), (id(1, 3), 1));
}

#[test]
fn a_head_that_is_not_known_leaves_nothing_out_and_an_empty_one_everything_below() {
    let late = listing(&[], &[(1, 1, 0)]);
    let unknown = Requirement {
        head: Position::Unknown,
        ..says(known(1, 1), 3)
    };
    assert_eq!(ends(&late, Some(&unknown)), (id(1, 1), 0));
    assert_eq!(ends(&late, Some(&says(Position::Empty, 2))), (EMPTY, 1));
    assert_eq!(ends(&late, Some(&says(Position::Empty, 1))), (id(1, 1), 0));
}

#[test]
fn two_objects_at_one_position_of_the_chain_are_refused_as_before() {
    let twice = listing(&[(1, 1), (2, 1)], &[(3, 2, 1), (3, 2, 2)]);
    let refused = Err(PlanError::Duplicate { at: id(3, 2) });
    assert_eq!(decide(twice.clone(), None), refused);
    assert_eq!(decide(twice, Some(&says(known(3, 2), 4))), refused);
}

#[test]
fn a_hold_is_settled_by_the_hold_just_before_it_only() {
    // It wrote the end, or it named it.
    assert!(is_settled(id(4, 9), 5, None, true));
    assert!(is_settled(id(2, 9), 5, stamp(4, id(2, 9)), true));
    // An older hold did, or it named another end.
    assert!(!is_settled(id(3, 9), 5, None, true));
    assert!(!is_settled(id(3, 9), 5, stamp(3, id(3, 9)), true));
    assert!(!is_settled(id(3, 9), 5, stamp(4, id(2, 9)), true));
    // An empty history has nobody's end, unless nobody was there before.
    assert!(is_settled(EMPTY, 1, None, false));
    assert!(!is_settled(EMPTY, 1, None, true));
    assert!(!is_settled(EMPTY, 5, stamp(4, EMPTY), true));
}

#[test]
fn a_reader_is_certified_by_the_record_and_never_by_the_hold_before() {
    assert!(is_certified(id(2, 9), 7, stamp(4, id(2, 9))));
    assert!(is_certified(id(7, 9), 7, None));
    // The holder of 7 has listed and not yet said what it took.
    assert!(!is_certified(id(6, 9), 7, stamp(5, id(5, 8))));
    assert!(!is_certified(id(6, 9), 7, None));
    assert!(!is_certified(EMPTY, 0, None));
    assert!(is_certified(EMPTY, 3, stamp(3, EMPTY)));
}

#[test]
fn a_records_head_says_who_took_what() {
    assert_eq!(Stamp::of(&says(known(2, 9), 4)), stamp(4, id(2, 9)));
    assert_eq!(Stamp::of(&says(Position::Empty, 4)), stamp(4, EMPTY));
    assert_eq!(Stamp::of(&says(Position::Unknown, 4)), None);
}
