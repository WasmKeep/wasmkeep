use super::*;
use crate::hold_cell::HoldHead;
use crate::lease::Version;

fn at(generation: u64, txid: u64) -> Position {
    Position::Known {
        generation,
        txid,
        checksum: txid,
    }
}

fn hold(generation: u64, acknowledged: Option<Position>, inherited: Option<Requirement>) -> Hold {
    Hold {
        key: "owners/x".into(),
        generation,
        version: Version("v".into()),
        previous: None,
        head: HoldHead {
            acknowledged,
            inherited,
            ..HoldHead::default()
        },
    }
}

fn record(holder: Option<(&str, &str)>, generation: u64) -> OwnerRecord {
    OwnerRecord {
        holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
        generation,
        recorded: None,
    }
}

#[test]
fn a_verified_hold_freezes_a_complete_head_stamped_with_its_generation() {
    let h = hold(5, Some(at(4, 9)), None);
    assert_eq!(
        Requirement::frozen(&h),
        Some(Requirement {
            head: at(4, 9),
            set_at: 5,
            completeness: Completeness::Complete,
        })
    );
    // Unverified: what it inherited, stamp unchanged; or nothing.
    let inherited = Requirement {
        head: at(4, 9),
        set_at: 5,
        completeness: Completeness::Complete,
    };
    assert_eq!(
        Requirement::frozen(&hold(7, None, Some(inherited))),
        Some(inherited)
    );
    assert_eq!(Requirement::frozen(&hold(7, None, None)), None);
}

/// The heart of case 2: a re-acquire while the release of H is still
/// queued, in flight or pending, with the record still at H's
/// generation, carries H.
#[test]
fn a_re_acquire_carries_the_frozen_head() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(5, Some(at(5, 12)), None));
    let carried = heads.prepare(
        "owners/x",
        Some(&record(Some(("a", "i1")), 5)),
        6,
        "a",
        "i1",
    );
    assert_eq!(carried.map(|r| r.head), Some(at(5, 12)));
    // Released already, at the same generation: still carried.
    let carried = heads.prepare("owners/x", Some(&record(None, 5)), 6, "a", "i1");
    assert_eq!(carried.map(|r| r.head), Some(at(5, 12)));
    // Transferred to the hold of generation 6: the entry is its.
    heads.transferred("owners/x", 6);
    assert!(heads.is_empty());
}

/// Review S2: an absent record (the app deleted and recreated, or
/// replaced by a whole-app restore, which removes every record) drops
/// the entry: its history is gone, and a floor kept from it would
/// refuse the actor forever.
#[test]
fn an_absent_record_drops_local_evidence() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(5, Some(at(5, 12)), None));
    assert!(heads.prepare("owners/x", None, 1, "a", "i1").is_none());
    assert!(heads.is_empty());
}

/// Case 16: another holder at a higher generation, or a release there
/// this process never tried, retires the entry; a record naming this
/// process, or a release at a generation it tried (its own unresolved
/// acquisition), does not.
#[test]
fn only_a_remote_successor_retires_local_evidence() {
    let fresh = || {
        let mut heads = LocalHeads::default();
        heads.register(&hold(5, Some(at(5, 12)), None));
        heads
    };
    let mut heads = fresh();
    assert!(
        heads
            .prepare(
                "owners/x",
                Some(&record(Some(("b", "i2")), 6)),
                7,
                "a",
                "i1"
            )
            .is_none()
    );
    let mut heads = fresh();
    assert!(
        heads
            .prepare("owners/x", Some(&record(None, 6)), 7, "a", "i1")
            .is_none()
    );
    // Another instance of this node is another process.
    let mut heads = fresh();
    assert!(
        heads
            .prepare(
                "owners/x",
                Some(&record(Some(("a", "i0")), 6)),
                7,
                "a",
                "i1"
            )
            .is_none()
    );
    // This process at a higher generation: kept.
    let mut heads = fresh();
    assert!(
        heads
            .prepare(
                "owners/x",
                Some(&record(Some(("a", "i1")), 6)),
                7,
                "a",
                "i1"
            )
            .is_some()
    );
    // Its own attempt at 6, released by the resolver: kept.
    let mut heads = fresh();
    assert!(
        heads
            .prepare("owners/x", Some(&record(None, 5)), 6, "a", "i1")
            .is_some()
    );
    assert!(
        heads
            .prepare("owners/x", Some(&record(None, 6)), 7, "a", "i1")
            .is_some()
    );
    // Same or lower generation, another holder: kept.
    let mut heads = fresh();
    assert!(
        heads
            .prepare(
                "owners/x",
                Some(&record(Some(("b", "i2")), 5)),
                6,
                "a",
                "i1"
            )
            .is_some()
    );
}

/// A record below the entry's generation was written by another
/// incarnation of the key (the app deleted and created again between
/// two reads, its record gone and written anew): its history is not
/// the entry's, so the entry is retired, whoever the record names, and
/// the acquisition carries nothing of it (neither its floor nor its
/// `set-at`, which would be at or above the new generation).
#[test]
fn a_record_below_the_entrys_generation_retires_it() {
    for holder in [None, Some(("b", "i2")), Some(("a", "i1"))] {
        let mut heads = LocalHeads::default();
        heads.register(&hold(7, Some(at(7, 12)), None));
        assert!(
            heads
                .prepare("owners/x", Some(&record(holder, 2)), 3, "a", "i1")
                .is_none(),
            "{holder:?}"
        );
        assert!(heads.is_empty(), "{holder:?}");
    }
}

/// A reserved entry (an acquisition that read it is unfinished) is
/// retired by a record below its generation too, as by a remote
/// successor: the unfinished acquisition's later end, and the old
/// hold's release landing, leave nothing behind.
#[test]
fn a_reserved_entry_is_retired_by_a_record_below_it() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(7, Some(at(7, 12)), None));
    let mine = record(Some(("a", "i1")), 7);
    assert!(
        heads
            .prepare("owners/x", Some(&mine), 8, "a", "i1")
            .is_some()
    );
    assert_eq!(heads.get("owners/x").map(|e| e.reserved), Some(1));
    assert!(
        heads
            .prepare("owners/x", Some(&record(None, 2)), 3, "a", "i1")
            .is_none()
    );
    assert!(heads.is_empty());
    heads.finished("owners/x");
    heads.released("owners/x", 7);
    assert!(heads.is_empty());
}

/// After the retire, the new incarnation's hold registers its own
/// entry (an entry of a higher generation would have kept it out), and
/// the next acquisition carries that one, set below its generation.
#[test]
fn the_new_incarnations_hold_registers_after_the_retire() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(7, Some(at(7, 12)), None));
    assert!(
        heads
            .prepare("owners/x", Some(&record(None, 2)), 3, "a", "i1")
            .is_none()
    );
    heads.register(&hold(3, Some(at(3, 4)), None));
    assert_eq!(heads.get("owners/x").map(|e| e.generation), Some(3));
    let carried = heads.prepare(
        "owners/x",
        Some(&record(Some(("a", "i1")), 3)),
        4,
        "a",
        "i1",
    );
    assert_eq!(carried.map(|r| (r.head, r.set_at)), Some((at(3, 4), 3)));
    // The old hold's release landing late does not touch it.
    heads.released("owners/x", 7);
    assert_eq!(heads.get("owners/x").map(|e| e.generation), Some(3));
}

/// A release that lands while an acquisition that read the entry is
/// unfinished (its write unanswered) keeps the entry until it ends.
#[test]
fn a_reserved_entry_outlives_its_release() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(5, Some(at(5, 12)), None));
    let mine = record(Some(("a", "i1")), 5);
    assert!(
        heads
            .prepare("owners/x", Some(&mine), 6, "a", "i1")
            .is_some()
    );
    heads.released("owners/x", 5);
    assert_eq!(heads.len(), 1, "reserved");
    assert!(
        heads
            .prepare("owners/x", Some(&record(None, 5)), 6, "a", "i1")
            .is_some()
    );
    heads.finished("owners/x");
    assert_eq!(heads.len(), 1, "one reservation left");
    heads.finished("owners/x");
    assert!(heads.is_empty());
}

/// Case 8: only the exact position with its checksum, or a selected-
/// chain object in a generation above the stamp, proves the floor.
#[test]
fn only_exact_ancestry_or_a_later_generation_proves_a_floor() {
    use crate::replication::SegmentId;
    let id = |generation, txid| SegmentId { generation, txid };
    let floor = Requirement {
        head: at(4, 10),
        set_at: 5,
        completeness: Completeness::Complete,
    };
    let f = Some(&floor);
    assert_eq!(prove(None, &[]), Proof::Proven);
    assert_eq!(prove(f, &[]), Proof::Missing, "an empty listing");
    // Exact: needs the replayed checksum, which must match.
    assert_eq!(prove(f, &[(id(4, 10), None)]), Proof::NeedsReplay);
    assert_eq!(prove(f, &[(id(4, 10), Some(10))]), Proof::Proven);
    assert_eq!(prove(f, &[(id(4, 10), Some(11))]), Proof::Conflict);
    // A larger txid in the floor's own generations proves nothing.
    assert_eq!(
        prove(f, &[(id(4, 9), None), (id(5, 40), None)]),
        Proof::Missing
    );
    // Above the stamp, on the chain: proven even after collection.
    assert_eq!(prove(f, &[(id(6, 70), None)]), Proof::Proven);
    // Unknown or empty floors need nothing.
    let empty = Requirement {
        head: Position::Empty,
        ..floor
    };
    assert_eq!(prove(Some(&empty), &[]), Proof::Proven);
}

/// Review M1: a snapshot above an exact floor hides it from the plan;
/// the listing still shows the floor and the links up to the snapshot.
#[test]
fn a_snapshot_above_a_listed_floor_links_back_to_it() {
    use crate::replication::{
        Listing, Segment, SegmentId, plan_restore, segment_key, snapshot_key,
    };
    let id = |generation, txid| SegmentId { generation, txid };
    let seg = |g, t, pg| {
        segment_key(&Segment {
            id: id(g, t),
            parent_generation: pg,
        })
    };
    let floor = Requirement {
        head: at(5, 3),
        set_at: 5,
        completeness: Completeness::Complete,
    };
    // H = (5, 3); a late (5, 4) landed after it froze; the next owner
    // snapshotted at (5, 4) without writing.
    let keys = [
        seg(5, 1, 0),
        seg(5, 2, 5),
        seg(5, 3, 5),
        seg(5, 4, 5),
        snapshot_key(id(5, 4)),
    ];
    let listing = Listing::from_keys(keys.iter().map(String::as_str));
    let plan = plan_restore(&listing).unwrap();
    assert_eq!(plan.snapshot, Some(id(5, 4)));
    let chain: Vec<_> = plan.snapshot.into_iter().map(|i| (i, None)).collect();
    assert_eq!(
        prove(Some(&floor), &chain),
        Proof::Missing,
        "the plan alone"
    );
    assert!(linked_back(Some(&floor), id(5, 4), &listing));
    // Not when the floor is not listed, or a link is missing.
    let no_floor = Listing::from_keys(
        [seg(5, 4, 5), snapshot_key(id(5, 4))]
            .iter()
            .map(String::as_str),
    );
    assert!(!linked_back(Some(&floor), id(5, 4), &no_floor));
    let gap = [seg(5, 3, 5), snapshot_key(id(5, 5))];
    let gap = Listing::from_keys(gap.iter().map(String::as_str));
    assert!(!linked_back(Some(&floor), id(5, 5), &gap));
    // Nor through another branch: (5, 4) built on generation 4's 3.
    let fork = [seg(5, 3, 5), seg(5, 4, 4), snapshot_key(id(5, 4))];
    let fork = Listing::from_keys(fork.iter().map(String::as_str));
    assert!(!linked_back(Some(&floor), id(5, 4), &fork));
    // A floor above the base is never linked back to.
    assert!(!linked_back(Some(&floor), id(5, 2), &listing));
}

#[test]
fn combining_follows_the_later_hold_of_the_lineage() {
    let r = |txid| Requirement {
        head: at(4, txid),
        set_at: 4,
        completeness: Completeness::Complete,
    };
    assert_eq!(combine(Some((r(10), 6)), Some((r(5), 5))), Some(r(10)));
    assert_eq!(combine(Some((r(10), 5)), Some((r(12), 7))), Some(r(12)));
    assert_eq!(combine(Some((r(10), 6)), Some((r(5), 6))), Some(r(10)));
    assert_eq!(combine(None, Some((r(5), 5))), Some(r(5)));
    assert_eq!(combine(None, None), None);
}

#[test]
fn a_landed_release_ends_only_its_own_entry() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(5, Some(at(5, 12)), None));
    heads.released("owners/x", 4);
    assert_eq!(heads.len(), 1);
    heads.released("owners/x", 5);
    assert!(heads.is_empty());
    // An older hold ending late keeps the later entry.
    heads.register(&hold(7, Some(at(7, 20)), None));
    heads.register(&hold(5, Some(at(5, 12)), None));
    assert_eq!(heads.get("owners/x").unwrap().generation, 7);
    // An unverified hold with nothing inherited registers nothing.
    let mut heads = LocalHeads::default();
    heads.register(&hold(5, None, None));
    assert!(heads.is_empty());
}
