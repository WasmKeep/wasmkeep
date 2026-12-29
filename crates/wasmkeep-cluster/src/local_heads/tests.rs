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
        died_at_ms: None,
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

/// ADR 0068, section 4, in an app that goes by its records: a hold that ended before it ran
/// the actor keeps the head, the stamp and the tail that it found, but for three that know
/// more, and none of these with an object of its own that may still land, or once the lease
/// it did that in is over.
#[test]
fn a_hold_that_told_nothing_says_only_what_it_proved() {
    use crate::hold_cell::{ByRecord, Peers};
    use crate::recorded_head::{NodeName, StoreId, Tail};
    let found = |set_at| {
        Some(Requirement {
            head: at(4, 9),
            set_at,
            completeness: Completeness::Complete,
        })
    };
    let ran_nothing = |acknowledged, set_at| {
        let mut h = hold(7, Some(acknowledged), found(set_at));
        h.head.by_record.since = Some(1);
        h
    };
    let own = |h: &Hold| {
        Some(Requirement {
            head: h.head.acknowledged.unwrap(),
            set_at: 7,
            completeness: Completeness::Complete,
        })
    };
    let tail = Tail {
        node: NodeName::new("w").unwrap(),
        store: StoreId([1; 16]),
        generation: 5,
    };
    let left = |h: &Hold, stands| {
        let says = Requirement::released(h, stands);
        (says, h.head.released_tail(says.as_ref(), 7).unwrap())
    };

    // Whatever it verified, by an older stamp or by one that names another end.
    for h in [ran_nothing(at(4, 9), 5), ran_nothing(at(5, 12), 6)] {
        assert_eq!(left(&h, true), (h.head.inherited, None));
        assert_eq!(Requirement::frozen(&h), h.head.inherited);
    }

    let wrote = ran_nothing(at(7, 10), 5);
    let mut brought = ran_nothing(at(5, 12), 4);
    brought.head.peers = Peers {
        tail: Some(tail),
        tail_resolved: true,
        ..Peers::default()
    };
    let moves_on = ran_nothing(at(4, 9), 6);
    for h in [wrote, brought.clone(), moves_on] {
        assert_eq!(left(&h, true), (own(&h), None));
        assert_eq!(Requirement::frozen(&h), own(&h));
        let kept = (h.head.inherited, h.head.peers.tail);
        assert_eq!(left(&h, false), kept, "its lease is over");
        let mut sent = h.clone();
        sent.head.by_record.unconfirmed = 1;
        assert_eq!(left(&sent, true), kept, "one of its own may still land");
        assert_eq!(Requirement::frozen(&sent), h.head.inherited);
        // One that ran the actor, one whose record says so already, and an app that does
        // not go by its records: always its own word.
        sent.head.by_record.activated = true;
        assert_eq!(left(&sent, false), (own(&h), None));
        sent.head.by_record.activated = false;
        sent.head.anchored = true;
        assert_eq!(left(&sent, false), (own(&h), None));
        sent.head.anchored = false;
        sent.head.by_record = ByRecord::default();
        assert_eq!(left(&sent, false), (own(&h), None));
    }

    // A tail that is not resolved stays, and the stamp of the hold just before with it.
    let mut waits = ran_nothing(at(4, 9), 6);
    waits.head.peers.tail = Some(tail);
    assert_eq!(left(&waits, true), (found(6), Some(tail)));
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
    heads.transferred("owners/x");
    assert!(heads.is_empty());
}

/// Review S2: an absent record (the app deleted and recreated, or
/// replaced by a whole-app restore, which removes every record) carries
/// nothing: the entry's history is gone, and a floor kept from it would
/// refuse the actor forever. The entry goes once that acquisition's write
/// lands, not before: a stale read shows no record either (#800).
#[test]
fn an_absent_record_carries_nothing_and_its_acquisition_drops_the_entry() {
    let mut heads = LocalHeads::default();
    heads.register(&hold(5, Some(at(5, 12)), None));
    assert!(heads.prepare("owners/x", None, 1, "a", "i1").is_none());
    assert_eq!(heads.get("owners/x").map(|e| e.generation), Some(5));
    heads.transferred("owners/x");
    assert!(heads.is_empty());
}

/// Case 16: another holder at the entry's generation or above, or a release
/// above it that this process never tried, retires the entry; a record naming this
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
    // Another holder at the entry's own generation (#800): this process
    // wrote that one, so this is another incarnation's record.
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
            .is_none()
    );
    assert!(heads.is_empty());
}

/// A record below the entry's generation (another incarnation's, or a
/// stale read): whoever it names, the acquisition carries nothing of the
/// entry, neither its floor nor its `set-at`, which would be at or above
/// the new generation. The entry stays: the next acquisition, reading the
/// current record, carries it (#800).
#[test]
fn a_record_below_the_entrys_generation_carries_nothing_and_keeps_it() {
    for holder in [None, Some(("b", "i2")), Some(("a", "i1"))] {
        let mut heads = LocalHeads::default();
        heads.register(&hold(7, Some(at(7, 12)), None));
        let stale = record(holder, 2);
        assert!(
            heads
                .prepare("owners/x", Some(&stale), 3, "a", "i1")
                .is_none(),
            "{holder:?}"
        );
        // Its write never lands.
        heads.finished("owners/x", 3);
        let current = record(Some(("a", "i1")), 7);
        let carried = heads.prepare("owners/x", Some(&current), 8, "a", "i1");
        assert_eq!(carried.map(|r| r.head), Some(at(7, 12)), "{holder:?}");
    }
}

/// A write that lands over a record below the entry proves the entry
/// another incarnation's, at whatever generation it lands: the entry goes,
/// reserved or not, and what is left of the earlier incarnation (an
/// unfinished acquisition, the old hold's release) changes nothing of the
/// new hold's entry.
#[test]
fn a_landed_acquisition_drops_the_entry_of_another_incarnation() {
    for (below, landed) in [(2, 3), (6, 7)] {
        let mut heads = LocalHeads::default();
        heads.register(&hold(7, Some(at(7, 12)), None));
        let mine = record(Some(("a", "i1")), 7);
        assert!(
            heads
                .prepare("owners/x", Some(&mine), 8, "a", "i1")
                .is_some()
        );
        assert!(
            heads
                .prepare("owners/x", Some(&record(None, below)), landed, "a", "i1")
                .is_none()
        );
        heads.transferred("owners/x");
        assert!(heads.is_empty());
        // The new hold ends: its own entry, carried by the next one.
        heads.register(&hold(landed, Some(at(landed, 4)), None));
        let theirs = record(Some(("a", "i1")), landed);
        let carried = heads.prepare("owners/x", Some(&theirs), landed + 1, "a", "i1");
        assert_eq!(
            carried.map(|r| (r.head, r.set_at)),
            Some((at(landed, 4), landed))
        );
        // Its release lands while it is reserved: only the end of its own
        // acquisition drops it, not that of the earlier entry's.
        heads.released("owners/x", landed);
        assert_eq!(heads.len(), 1);
        if landed + 1 != 8 {
            heads.finished("owners/x", 8);
            assert_eq!(heads.len(), 1, "the earlier entry's reservation");
        }
        heads.finished("owners/x", landed + 1);
        assert!(heads.is_empty());
    }
}

/// An entry kept past a release that wrote no head is carried by the next
/// acquisition, and goes when it is kept no more; another node's hold since
/// retires it at once.
#[test]
fn a_kept_entry_outlives_a_release_that_wrote_no_head() {
    let freed = record(None, 5);
    let start = || {
        let mut heads = LocalHeads::default();
        heads.register(&hold(5, Some(at(5, 12)), None));
        heads.keep("owners/x", 4);
        heads.keep("owners/x", 5);
        heads.released("owners/x", 5);
        heads
    };
    let mut heads = start();
    let carried = heads.prepare("owners/x", Some(&freed), 6, "a", "i1");
    assert_eq!(carried.map(|r| r.head), Some(at(5, 12)));
    heads.finished("owners/x", 6);
    assert_eq!(heads.len(), 1, "an acquisition that failed takes nothing");
    heads.finished("owners/x", 5);
    assert!(heads.is_empty());

    let mut heads = start();
    let carried = heads.prepare("owners/x", Some(&record(None, 7)), 8, "a", "i1");
    assert_eq!(carried, None, "another node held it since");
    assert!(heads.is_empty());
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
    heads.finished("owners/x", 6);
    assert_eq!(heads.len(), 1, "one reservation left");
    heads.finished("owners/x", 6);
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

/// The holder that set the floor went on, and its collection deleted the head:
/// the snapshot it left proves it, and nothing that resembles it does.
#[test]
fn a_floor_its_own_holder_collected_is_proven_by_what_it_left() {
    use crate::replication::{
        Listing, Segment, SegmentId, collectable, plan_restore, segment_key, snapshot_key,
    };
    let id = |generation, txid| SegmentId { generation, txid };
    let seg = |g, t, pg| {
        segment_key(&Segment {
            id: id(g, t),
            parent_generation: pg,
        })
    };
    let floor = |generation, txid, set_at| Requirement {
        head: at(generation, txid),
        set_at,
        completeness: Completeness::LowerBound,
    };
    let list = |keys: &[String]| Listing::from_keys(keys.iter().map(String::as_str));
    // Generation 1 wrote 1 and 2, said so in its record, and wrote up to 6; its
    // snapshot at 5 let it collect the rest.
    let mut keys: Vec<String> = (1..=6).map(|t| seg(1, t, u64::from(t > 1))).collect();
    keys.push(snapshot_key(id(1, 5)));
    let gone = collectable(&list(&keys), 1, id(1, 5));
    keys.retain(|key| !gone.contains(key));
    let left = list(&keys);
    let plan = plan_restore(&left).unwrap();
    let chain: Vec<_> = plan
        .snapshot
        .into_iter()
        .chain(plan.segments.iter().copied())
        .map(|i| (i, None))
        .collect();
    let base = plan.snapshot.unwrap();
    let f = floor(1, 2, 1);
    assert_eq!(prove(Some(&f), &chain), Proof::Missing);
    assert!(!linked_back(Some(&f), base, &left), "its links went too");
    assert!(collected_by_its_holder(Some(&f), base, &left));
    // A snapshot at the floor or below it says nothing of it.
    assert!(!collected_by_its_holder(Some(&floor(1, 5, 1)), base, &left));
    assert!(!collected_by_its_holder(Some(&floor(1, 6, 1)), base, &left));
    // Generation 2 set the floor at its own (2, 5): generation 1's snapshot at
    // the late (1, 5) or past it hides an acknowledged write. Nor did
    // generation 1 set a floor of generation 1 that generation 2 stamped.
    assert!(!collected_by_its_holder(Some(&floor(2, 4, 2)), base, &left));
    assert!(!collected_by_its_holder(Some(&floor(1, 2, 2)), base, &left));
    // A collection keeps the segment at its snapshot: without it, a listing
    // behind.
    keys.retain(|key| *key != seg(1, 5, 1));
    assert!(!collected_by_its_holder(Some(&f), base, &list(&keys)));
    // The head on the chain with another checksum stays a conflict: the
    // fallback is not asked, and a base past the floor never has it on the chain.
    let conflict = [(id(1, 2), Some(11)), (id(1, 3), None)];
    assert_eq!(prove(Some(&f), &conflict), Proof::Conflict);
    assert!(!collected_by_its_holder(Some(&f), id(1, 2), &left));
    assert!(!collected_by_its_holder(None, base, &left));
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
