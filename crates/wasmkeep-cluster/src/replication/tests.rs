#![allow(clippy::unwrap_used)] // test code

use super::*;

#[test]
fn the_highest_generation_counts_parents_and_snapshots() {
    assert_eq!(Listing::default().highest_generation(), 0);
    let listing = Listing::from_keys([
        "wal/0000000000000001-0000000000000003-0000000000000002.ltx",
        "wal/0000000000000002-0000000000000004-0000000000000003.ltx",
        "snapshot/0000000000000002-0000000000000007.ltx",
        "wal/garbage.ltx",
    ]);
    assert_eq!(listing.highest_generation(), 7);
    let parent_only = Listing {
        segments: vec![Segment {
            id: SegmentId {
                generation: 2,
                txid: 1,
            },
            parent_generation: 9,
        }],
        snapshots: Vec::new(),
    };
    assert_eq!(parent_only.highest_generation(), 9);
}

fn id(generation: u64, txid: u64) -> SegmentId {
    SegmentId { generation, txid }
}

/// `(generation, txid, parent generation)`
fn listing(segments: &[(u64, u64, u64)], snapshots: &[(u64, u64)]) -> Listing {
    Listing {
        segments: segments
            .iter()
            .map(|&(g, t, p)| Segment {
                id: id(g, t),
                parent_generation: p,
            })
            .collect(),
        snapshots: snapshots.iter().map(|&(g, t)| id(g, t)).collect(),
    }
}

#[test]
fn an_empty_prefix_is_a_new_actor() {
    assert_eq!(plan_restore(&Listing::default()).unwrap(), Plan::default());
    assert_eq!(Plan::default().head(), EMPTY);
}

#[test]
fn one_owner_restores_from_its_newest_snapshot() {
    let l = listing(&[(1, 1, 0), (1, 2, 1), (1, 3, 1), (1, 4, 1)], &[(1, 2)]);
    let plan = plan_restore(&l).unwrap();
    assert_eq!(plan.snapshot, Some(id(1, 2)));
    assert_eq!(plan.segments, vec![id(1, 3), id(1, 4)]);
    assert_eq!(plan.head(), id(1, 4));
}

#[test]
fn late_uploads_of_a_stale_owner_are_not_on_the_chain() {
    // Generation 1 wrote 1..=3; generation 2 restored to 3 and wrote 4
    // and 5; then generation 1's late upload of 4 and a snapshot at 4
    // land.
    let l = listing(
        &[
            (1, 1, 0),
            (1, 2, 1),
            (1, 3, 1),
            (2, 4, 1),
            (2, 5, 2),
            (1, 4, 1),
        ],
        &[(1, 4)],
    );
    let plan = plan_restore(&l).unwrap();
    assert_eq!(plan.snapshot, None, "the stale snapshot is off the chain");
    assert_eq!(
        plan.segments,
        vec![id(1, 1), id(1, 2), id(1, 3), id(2, 4), id(2, 5)]
    );
}

#[test]
fn a_late_upload_nobody_built_on_is_a_late_commit() {
    // Generation 2 restored to 3 and wrote nothing; generation 1's late
    // upload of 4 extends the history it restored, so it is kept.
    let l = listing(&[(1, 1, 0), (1, 2, 1), (1, 3, 1), (1, 4, 1)], &[]);
    assert_eq!(plan_restore(&l).unwrap().head(), id(1, 4));
}

#[test]
fn two_segments_at_one_position_are_refused() {
    // Create-only is per key, and a segment key names its parent
    // generation: two keys can share one (generation, txid), which the
    // planner, `linked_back` and the replay all index by. Refused,
    // whichever one the chain would reach.
    let l = listing(
        &[(1, 1, 0), (1, 2, 1), (2, 2, 1), (2, 3, 1), (2, 3, 2)],
        &[],
    );
    assert_eq!(
        plan_restore(&l),
        Err(PlanError::Duplicate { at: id(2, 3) }),
        "a listing with two segments at (2, 3) was planned"
    );
    let l = listing(&[(1, 1, 0), (2, 2, 1), (2, 2, 0)], &[(2, 2)]);
    assert_eq!(plan_restore(&l), Err(PlanError::Duplicate { at: id(2, 2) }));
    // One key listed twice (pages overlapping) is one object.
    let l = listing(&[(1, 1, 0), (1, 2, 1), (1, 2, 1)], &[]);
    assert_eq!(plan_restore(&l).unwrap().head(), id(1, 2));
}

#[test]
fn a_missing_link_is_an_error_not_a_rollback() {
    let l = listing(&[(1, 1, 0), (2, 3, 1)], &[]);
    assert_eq!(
        plan_restore(&l),
        Err(PlanError::Missing { missing: id(1, 2) })
    );
}

#[test]
fn a_snapshot_alone_is_a_head() {
    let l = listing(&[], &[(3, 7)]);
    let plan = plan_restore(&l).unwrap();
    assert_eq!((plan.snapshot, plan.head()), (Some(id(3, 7)), id(3, 7)));
}

#[test]
fn keys_round_trip() {
    let seg = Segment {
        id: id(3, 0x2a),
        parent_generation: 2,
    };
    let keys = [
        segment_key(&seg),
        snapshot_key(id(3, 1)),
        "wal/garbage.ltx".to_owned(),
        "wal/0000000000000000-0000000000000001-0000000000000000.ltx".to_owned(),
        "other".to_owned(),
    ];
    let l = Listing::from_keys(keys.iter().map(String::as_str));
    assert_eq!(l, listing(&[(3, 0x2a, 2)], &[(3, 1)]));
    assert_eq!(
        segment_key(&seg),
        "wal/000000000000002a-0000000000000003-0000000000000002.ltx"
    );
}

/// The keys of `listing`, minus what `collectable` returned.
fn collected(listing: &Listing, owner: u64, snapshot: SegmentId) -> (Listing, Vec<String>) {
    let gone = collectable(listing, owner, snapshot);
    let keys: Vec<String> = listing
        .segments
        .iter()
        .map(segment_key)
        .chain(listing.snapshots.iter().map(|&s| snapshot_key(s)))
        .filter(|k| !gone.contains(k))
        .collect();
    (Listing::from_keys(keys.iter().map(String::as_str)), gone)
}

fn chain(generation: u64, from: u64, to: u64, first_parent: u64) -> Vec<(u64, u64, u64)> {
    (from..=to)
        .map(|t| {
            (
                generation,
                t,
                if t == from { first_parent } else { generation },
            )
        })
        .collect()
}

#[test]
fn collection_keeps_the_snapshot_the_segment_under_it_and_what_follows() {
    let segments = chain(1, 1, 10, 0);
    let before = listing(&segments, &[(1, 5), (1, 8)]);
    let (after, gone) = collected(&before, 1, id(1, 8));
    assert_eq!(
        gone.len(),
        7 + 1,
        "segments 1 to 7 and the snapshot at 5: {gone:?}"
    );
    assert_eq!(after.snapshots, vec![id(1, 8)]);
    let kept: Vec<u64> = after.segments.iter().map(|s| s.id.txid).collect();
    assert_eq!(kept, vec![8, 9, 10]);
    let (plan, was) = (
        plan_restore(&after).unwrap(),
        plan_restore(&before).unwrap(),
    );
    assert_eq!(plan.head(), was.head());
    assert_eq!(
        plan,
        Plan {
            snapshot: Some(id(1, 8)),
            segments: vec![id(1, 9), id(1, 10)]
        }
    );
}

#[test]
fn collection_removes_earlier_generations_whatever_their_txid() {
    // Generation 1 wrote 1 to 4; generation 2 restored it and wrote 5 to
    // 9; generation 1's late upload of 5 landed (a stale branch), and an
    // old snapshot of generation 1 at 6 too.
    let mut segments = chain(1, 1, 4, 0);
    segments.extend(chain(2, 5, 9, 1));
    segments.push((1, 5, 1));
    let before = listing(&segments, &[(1, 6), (2, 8)]);
    let (after, _) = collected(&before, 2, id(2, 8));
    assert!(
        after
            .segments
            .iter()
            .all(|s| s.id.generation == 2 && s.id.txid >= 8)
    );
    assert_eq!(after.snapshots, vec![id(2, 8)]);
    assert_eq!(plan_restore(&after).unwrap().head(), id(2, 9));
}

#[test]
fn a_late_segment_of_an_earlier_generation_after_collection_does_not_become_the_head() {
    let mut segments = chain(1, 1, 3, 0);
    segments.extend(chain(2, 4, 6, 1));
    let before = listing(&segments, &[(2, 6)]);
    let (mut after, _) = collected(&before, 2, id(2, 6));
    // Only the snapshot and the segment at its position are left; a
    // late upload of generation 1, built on its own 3, lands now.
    assert_eq!(after.segments.len(), 1);
    after.segments.push(Segment {
        id: id(1, 4),
        parent_generation: 1,
    });
    assert_eq!(
        plan_restore(&after).unwrap(),
        Plan {
            snapshot: Some(id(2, 6)),
            segments: vec![]
        }
    );
    // Without the segment at P, the late segment would be the head, and
    // its parent is gone.
    after.segments.retain(|s| s.id != id(2, 6));
    assert!(matches!(
        plan_restore(&after),
        Err(PlanError::Missing { .. })
    ));
}

#[test]
fn nothing_is_collectable_after_a_snapshot_that_is_not_the_owners() {
    // A snapshot at the previous owner's head (taken right after a
    // restore, before this owner wrote anything).
    let before = listing(&chain(1, 1, 70, 0), &[(1, 70)]);
    assert!(collectable(&before, 2, id(1, 70)).is_empty());
}

#[test]
fn nothing_is_collectable_without_the_snapshot_or_the_segment_at_its_position() {
    let segments = chain(1, 1, 10, 0);
    let without_snapshot = listing(&segments, &[]);
    assert!(collectable(&without_snapshot, 1, id(1, 8)).is_empty());
    let mut short = segments.clone();
    short.retain(|&(_, t, _)| t != 8);
    let without_segment = listing(&short, &[(1, 8)]);
    assert!(collectable(&without_segment, 1, id(1, 8)).is_empty());
}

#[test]
fn a_delete_read_back_is_the_state_only_once_the_reader_uploads() {
    // ADR 0028, a delete request listed again. Generation 1 wrote 1 to
    // 5; generation 2's reset at 6 is in flight when its hold lapses.
    // Generation 3 restores to (1, 5) and uploads 6 on top of it, in
    // flight too, and lapses. 2's reset lands; generation 4 restores
    // it and finds the delete carried out.
    let mut segments = chain(1, 1, 5, 0);
    segments.push((2, 6, 1));
    let read = plan_restore(&listing(&segments, &[])).unwrap();
    assert_eq!(read.head(), id(2, 6), "4 reads the reset");
    // Then 3's upload lands, built on the data the reset removed: it
    // becomes the history, the reset off the chain. Acknowledging the
    // delete on that read alone would let the data come back.
    let mut late = segments.clone();
    late.push((3, 6, 1));
    assert_eq!(plan_restore(&listing(&late, &[])).unwrap().head(), id(3, 6));
    // With the fence, 4 first uploads on the reset: whatever lands
    // later, the history goes through the delete.
    let mut fenced = segments;
    fenced.push((4, 7, 2));
    fenced.push((3, 6, 1));
    let plan = plan_restore(&listing(&fenced, &[])).unwrap();
    assert_eq!(plan.head(), id(4, 7));
    assert!(plan.segments.contains(&id(2, 6)), "{plan:?}");
}

#[test]
fn a_deleted_actor_collects_down_to_its_reset_and_snapshot() {
    // A delete is a reset segment (here 11, generation 2); the owner then
    // snapshots the empty database at its position.
    let mut segments = chain(1, 1, 6, 0);
    segments.extend(chain(2, 7, 11, 1));
    let before = listing(&segments, &[(1, 5)]);
    let mut with_snapshot = before.clone();
    with_snapshot.snapshots.push(id(2, 11));
    let (after, _) = collected(&with_snapshot, 2, id(2, 11));
    assert_eq!(after.segments.len() + after.snapshots.len(), 2);
    assert_eq!(plan_restore(&after).unwrap().head(), id(2, 11));
}

#[test]
fn collecting_after_a_snapshot_at_the_previous_owners_head_would_break_a_restore() {
    // ADR 0012, condition 2 (the review's interleaving). Generation 1
    // wrote 1 to 6; its upload of 7 is held. Generation 2 restores to 6
    // and uploads 7 on top of it, also held; its lease runs out. 1's 7
    // lands. Generation 3 restores to (1, 7) and, having restored many
    // segments, snapshots there without writing.
    let mut segments = chain(1, 1, 7, 0);
    let before = listing(&segments, &[(1, 7)]);
    // With the guard (the owner is generation 3): nothing to collect.
    assert!(collectable(&before, 3, id(1, 7)).is_empty());
    // Without it, collecting from (1, 7) deletes 1 to 6.
    let (mut after, gone) = collected(&before, 1, id(1, 7));
    assert_eq!(gone.len(), 6);
    // Then generation 2's upload lands: a legal late commit, the head
    // (generation 2 is the highest with a segment), built on (1, 6).
    after.segments.push(Segment {
        id: id(2, 7),
        parent_generation: 1,
    });
    assert!(matches!(
        plan_restore(&after),
        Err(PlanError::Missing { missing }) if missing == id(1, 6)
    ));
    // Without collection, that late commit restores.
    segments.push((2, 7, 1));
    let uncollected = listing(&segments, &[(1, 7)]);
    assert_eq!(plan_restore(&uncollected).unwrap().head(), id(2, 7));
}

/// `listing` without `gone`.
fn without(listing: &Listing, gone: &[String]) -> Listing {
    let keys: Vec<String> = listing
        .segments
        .iter()
        .map(segment_key)
        .chain(listing.snapshots.iter().map(|&s| snapshot_key(s)))
        .filter(|k| !gone.contains(k))
        .collect();
    Listing::from_keys(keys.iter().map(String::as_str))
}

/// The key of the object `plan_restore` takes as the head: the newest
/// segment of the highest generation, or the newest snapshot if there
/// is no segment (what the change feed compares, with the position).
fn head_key(listing: &Listing) -> Option<String> {
    match listing
        .segments
        .iter()
        .max_by_key(|s| (s.id.generation, s.id.txid))
    {
        Some(s) => Some(segment_key(s)),
        None => listing
            .snapshots
            .iter()
            .max_by_key(|s| (s.generation, s.txid))
            .map(|&s| snapshot_key(s)),
    }
}

#[test]
fn an_idle_pass_keeps_the_snapshot_at_the_head_and_the_segment_under_it() {
    // Generation 1 wrote 1 to 4 (a periodic snapshot at 3); generation
    // 2 restored it and wrote 5 to 12 (a periodic snapshot at 8, then
    // its idle snapshot at 12) and released. Leftovers of generation 1
    // landed late: a segment at 5 on its own 4, a snapshot at 4.
    let mut segments = chain(1, 1, 4, 0);
    segments.extend(chain(2, 5, 12, 1));
    segments.push((1, 5, 1));
    let before = listing(&segments, &[(1, 3), (1, 4), (2, 8), (2, 12)]);
    let (snapshot, gone) = idle_collectable(&before, 2).unwrap();
    assert_eq!(snapshot, id(2, 12));
    let after = without(&before, &gone);
    assert_eq!(after, listing(&[(2, 12, 2)], &[(2, 12)]), "{gone:?}");
    assert_eq!(gone.len(), segments.len() - 1 + 3);
    // The head and the head object are the ones before, and the plan
    // is the snapshot alone: no gap.
    let (was, plan) = (
        plan_restore(&before).unwrap(),
        plan_restore(&after).unwrap(),
    );
    assert_eq!(plan.head(), was.head());
    assert_eq!(head_key(&after), head_key(&before));
    assert_eq!(
        plan,
        Plan {
            snapshot: Some(id(2, 12)),
            segments: vec![]
        }
    );
    // Run again on what it left: the same snapshot, nothing to delete.
    assert_eq!(idle_collectable(&after, 2), Some((id(2, 12), vec![])));
}

#[test]
fn an_idle_pass_needs_a_snapshot_of_the_released_generation() {
    // Generation 1 wrote 1 to 7; generation 3 restored it, snapshotted
    // at 1's head without writing, and released. A snapshot of
    // generation 2 at 5 is off the chain. Nothing is of generation 3.
    let before = listing(&chain(1, 1, 7, 0), &[(1, 7), (2, 5)]);
    assert_eq!(idle_collectable(&before, 3), None);
    // Nor with no snapshot at all.
    assert_eq!(idle_collectable(&listing(&chain(3, 1, 4, 0), &[]), 3), None);
}

#[test]
fn an_idle_pass_needs_the_segment_under_its_snapshot() {
    // Generation 2's snapshot at 6 is listed without its segment (not a
    // shape the server leaves: a listing taken while something else
    // deleted): not chosen.
    let segments = chain(2, 1, 5, 0);
    let alone = listing(&segments, &[(2, 6)]);
    assert_eq!(idle_collectable(&alone, 2), None);
    // An older snapshot of that generation with its segment is chosen
    // instead, and everything from it up is kept.
    let both = listing(&segments, &[(2, 3), (2, 6)]);
    let (snapshot, gone) = idle_collectable(&both, 2).unwrap();
    assert_eq!(snapshot, id(2, 3));
    let after = without(&both, &gone);
    let kept: Vec<u64> = after.segments.iter().map(|s| s.id.txid).collect();
    assert_eq!(kept, vec![3, 4, 5]);
    assert_eq!(after.snapshots, vec![id(2, 3), id(2, 6)]);
}

#[test]
fn an_idle_pass_leaves_a_later_generations_objects_alone() {
    // Generation 2 wrote 1 to 6, snapshotted at 6 and released.
    // Generation 3 then woke it (the record changed, which the pass's
    // unchanged acquisition excludes; scripted here) and wrote 7 and 8
    // on 2's head, with a snapshot at 8. Built on `P`, every object of
    // a later generation is above its txid, and none is deleted.
    let mut segments = chain(2, 1, 6, 0);
    segments.extend(chain(3, 7, 8, 2));
    let before = listing(&segments, &[(2, 4), (2, 6), (3, 8)]);
    let (snapshot, gone) = idle_collectable(&before, 2).unwrap();
    assert_eq!(snapshot, id(2, 6));
    let after = without(&before, &gone);
    let kept: Vec<(u64, u64)> = after
        .segments
        .iter()
        .map(|s| (s.id.generation, s.id.txid))
        .collect();
    assert_eq!(kept, vec![(2, 6), (3, 7), (3, 8)], "{gone:?}");
    assert_eq!(after.snapshots, vec![id(2, 6), id(3, 8)]);
    assert_eq!(plan_restore(&after).unwrap().head(), id(3, 8));
}

#[test]
fn an_idle_pass_from_any_snapshot_at_the_head_would_break_a_restore() {
    // ADR 0012, condition 2, then a release. Generation 1 wrote 1 to 6;
    // its upload of 7 is held. Generation 2 restores to 6 and uploads 7
    // on top of it, also held; its hold ends. 1's 7 lands. Generation 3
    // restores to (1, 7), snapshots there without writing (a read-only
    // wake that restored many segments), and hibernates: the record
    // says generation 3, released.
    let before = listing(&chain(1, 1, 7, 0), &[(1, 7)]);
    // The rule, with the released generation: nothing to do.
    assert_eq!(idle_collectable(&before, 3), None);
    // The unsafe choice: any snapshot at the head, whoever's.
    let head = plan_restore(&before).unwrap().head();
    assert!(before.snapshots.contains(&head));
    let gone = collectable(&before, head.generation, head);
    assert_eq!(gone.len(), 6);
    let late = Segment {
        id: id(2, 7),
        parent_generation: 1,
    };
    // Then generation 2's upload lands: a legal late commit, the head,
    // built on (1, 6), which is gone.
    let mut after = without(&before, &gone);
    after.segments.push(late);
    assert_eq!(
        plan_restore(&after),
        Err(PlanError::Missing { missing: id(1, 6) })
    );
    // Without the pass, that late commit restores.
    let mut untouched = before;
    untouched.segments.push(late);
    assert_eq!(plan_restore(&untouched).unwrap().head(), id(2, 7));
}

/// ADR 0051, section 7: below which snapshot a holder that wrote nothing deletes.
#[test]
fn a_holder_deletes_below_the_snapshot_of_the_hold_right_before_its_own_alone() {
    let before = listing(&chain(1, 1, 7, 0), &[(1, 7)]);
    let gone = |own, generation, txid| {
        let found = holder_collectable(&before, own, id(generation, txid));
        found.map(|(snapshot, gone)| (snapshot, gone.len()))
    };
    // Its own, once it wrote; the one before it, that it restored.
    assert_eq!(gone(1, 1, 7), Some((id(1, 7), 6)));
    assert_eq!(gone(2, 1, 7), Some((id(1, 7), 6)));
    // A hold was in between: its upload may still come, on (1, 6).
    assert_eq!(gone(3, 1, 7), None);
    // One that landed after the restore: what this hold writes next follows (1, 6).
    assert_eq!(gone(2, 1, 6), None);
    let (_, below) = idle_collectable(&before, 1).unwrap();
    let mut after = without(&before, &below);
    after.segments.push(Segment {
        id: id(2, 7),
        parent_generation: 1,
    });
    assert_eq!(
        plan_restore(&after),
        Err(PlanError::Missing { missing: id(1, 6) })
    );
}
