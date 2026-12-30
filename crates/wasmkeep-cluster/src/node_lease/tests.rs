use super::*;

/// Equal dates describe a normal crossing only for the same instance's
/// live/fenced bodies. A superseded instance can have that date too.
#[test]
fn lease_read_reports_distinguish_a_fence_crossing_from_stale_bodies() {
    let c = cfg();
    let live = |instance: &str, written_at_ms| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(instance.into()),
        written_at_ms,
    };
    let held = NodeLeaseObject {
        state: NodeState::Fenced,
        ..live("i2", 21_000)
    };
    for (read, reason) in [
        (live("i2", 21_000), BehindReason::FenceCrossing),
        (live("i2", 20_000), BehindReason::OlderOrSuperseded),
        (live("i1", 21_000), BehindReason::OlderOrSuperseded),
    ] {
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&events);
        let reads = NewestReads::new().with_report(move |e| seen.lock().unwrap().push(e.clone()));
        // i2 writing again confirms that i1 was superseded, before the fence.
        reads.observe("b", &live("i1", 1_000), &c);
        reads.observe("b", &live("i2", 20_000), &c);
        reads.observe("b", &live("i2", 21_000), &c);
        reads.observe("b", &held, &c);
        assert!(reads.behind("b", &read, 30_000, &c));
        assert_eq!(reads.newest("b"), Some(held.clone()));
        assert_eq!(reads.behind_count(), 1);
        assert_eq!(
            *events.lock().unwrap(),
            [ReadEvent::Behind {
                node: "b".into(),
                held_ms: 21_000,
                read_ms: read.written_at_ms,
                reason,
            }]
        );
    }
}

/// The word of a complete stop counts in a `released` body of the instance it names,
/// and nowhere else; a reader finds everything else where it was.
#[test]
fn only_the_released_body_of_its_own_instance_says_the_stop_was_complete() {
    let payload = "a\nhttp://a\n0.19.0\nt/a\n\n\nstopping\nsecrets\ntake front\nload x\n";
    let marked = stopped_complete(payload.as_bytes(), "beef");
    assert_eq!(
        String::from_utf8(marked.clone()).unwrap(),
        payload.replace("take front", "take front complete=beef")
    );
    let body = |state, instance: &str, payload: &[u8]| {
        NodeLeaseObject {
            state,
            instance: Some(instance.to_owned()),
            written_at_ms: 7,
        }
        .encode_with(payload)
    };
    let released = body(NodeState::Released, "beef", &marked);
    assert!(is_stopped_complete(&released));
    // Read as before: three lines, and the words after them.
    let o = NodeLeaseObject::decode(&released).unwrap();
    assert_eq!(
        (o.state, o.instance.as_deref(), o.written_at_ms),
        (NodeState::Released, Some("beef"), 7)
    );
    for not in [
        body(NodeState::Released, "beef", payload.as_bytes()),
        body(NodeState::Released, "cafe", &marked),
        body(NodeState::Live, "beef", &marked),
        // A fence carries the payload on.
        body(NodeState::Fenced, "beef", tail(&released)),
        body(NodeState::Released, "beef", b""),
        b"wasmkeep-node 2\n".to_vec(),
    ] {
        assert!(!is_stopped_complete(&not), "{not:?}");
    }
    // A payload without that line stays as it is.
    assert_eq!(stopped_complete(b"a\nb\n", "beef"), b"a\nb\n");
}

fn cfg() -> LeaseConfig {
    LeaseConfig::default_safe()
}

#[test]
fn node_lease_objects_round_trip() {
    for o in [
        NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("ab12".into()),
            written_at_ms: 42,
        },
        NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 7,
        },
    ] {
        assert_eq!(NodeLeaseObject::decode(&o.encode()), Some(o));
    }
    assert_eq!(NodeLeaseObject::decode(b"wasmkeep-node 2\nx\n"), None);
}

/// A write whose condition failed over another writer's object says
/// which writer it found.
#[test]
fn a_lost_lease_says_what_replaced_it() {
    use crate::lease::tests::{At, Mem, run};
    let fenced = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("i1".into()),
        written_at_ms: 1,
    }
    .encode();
    let released = NodeLeaseObject {
        state: NodeState::Released,
        instance: Some("i1".into()),
        written_at_ms: 1,
    }
    .encode();
    let twin = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i2".into()),
        written_at_ms: 1,
    }
    .encode();
    let cases: [(Option<&[u8]>, LostCause); 6] = [
        (Some(&fenced), LostCause::Fenced),
        (Some(&released), LostCause::Released),
        (Some(&twin), LostCause::OtherProcess),
        (None, LostCause::Deleted),
        (
            Some(b"wasmkeep-node 2\na\nhttp://a\n0.0.0\n1\nt/\n"),
            LostCause::Unreadable,
        ),
        (Some(b"garbage"), LostCause::Unreadable),
    ];
    for (body, cause) in cases {
        let mem = Mem::default();
        let t = std::cell::Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(lease.start(None)).unwrap();
        mem.overwrite("nodes/a", body);
        assert_eq!(run(lease.renew()), Err(NodeLeaseError::Lost(cause)));
    }
    // A start whose condition fails says the same.
    let mem = Mem::default();
    let t = std::cell::Cell::new(1_000);
    mem.overwrite("nodes/a", Some(&twin));
    let (_, stale) = run((&mem).get("nodes/a")).unwrap().unwrap();
    mem.overwrite("nodes/a", Some(&fenced));
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    assert_eq!(
        run(lease.start(Some(&stale))),
        Err(NodeLeaseError::Lost(LostCause::Fenced))
    );
    // And a lease never written has nothing to renew.
    assert_eq!(
        run(lease.renew()),
        Err(NodeLeaseError::Lost(LostCause::NotHeld))
    );
}

#[test]
fn owner_records_round_trip() {
    for r in [
        OwnerRecord {
            holder: Some(("a".into(), "i1".into())),
            generation: 3,
            recorded: None,
        },
        OwnerRecord {
            holder: None,
            generation: 9,
            recorded: None,
        },
    ] {
        assert_eq!(OwnerRecord::decode(&r.encode()), Some(r));
    }
}

/// #684: an acquisition record not set below its generation, which no
/// acquisition writes, is reported before debug builds assert, and a
/// release build falls back to counting it as the tenure's "no
/// witness". One set below, or with no recorded head, is not reported.
#[test]
fn an_acquisition_not_set_below_its_generation_is_reported() {
    use crate::lease::tests::{At, Mem};
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::Mutex;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let seen: Arc<Mutex<Vec<OwnersEvent>>> = Arc::default();
    let into = Arc::clone(&seen);
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg())
        .with_report(move |e| into.lock().unwrap().push(e.clone()));
    let record = |set_at: Option<u64>| OwnerRecord {
        holder: Some(("a".into(), "i1".into())),
        generation: 5,
        recorded: set_at.map(|set_at| RecordedHead {
            set_at,
            ..RecordedHead::UNKNOWN
        }),
    };
    assert!(a.set_below("owners/x", &record(Some(0))));
    assert!(a.set_below("owners/x", &record(Some(4))));
    assert!(!a.set_below("owners/x", &record(None)));
    assert!(seen.lock().unwrap().is_empty());
    let at = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        a.set_below("owners/x", &record(Some(5)))
    }));
    // Debug builds assert after reporting; a release build falls back.
    assert_eq!(at.is_err(), cfg!(debug_assertions), "{at:?}");
    if let Ok(below) = at {
        assert!(!below);
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [OwnersEvent::AcquiredNotSetBelow {
            key: "owners/x".into(),
            generation: 5,
            set_at: 5,
        }]
    );
}

#[test]
fn the_lease_writes_carry_the_payload_and_a_fence_keeps_it() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let payload = b"a\nhttp://a:1\n0.1.0\n".to_vec();
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    lease.set_payload(payload.clone());
    run(lease.start(None)).unwrap();
    let body = run((&mem).get("nodes/a")).unwrap().unwrap().0;
    assert_eq!(&body[body.len() - payload.len()..], &payload[..]);
    assert_eq!(tail(&body), &payload[..]);
    let o = NodeLeaseObject::decode(&body).unwrap();
    assert_eq!((o.state, o.written_at_ms), (NodeState::Live, 1_000));

    // A fence changes the state line only.
    t.set(1_000 + 15_001);
    let f = run(fence(&&mem, &At(&t), &cfg(), "nodes/a", "i1", 1_000));
    assert_eq!(f, Fence::Fenced);
    let fenced = run((&mem).get("nodes/a")).unwrap().unwrap().0;
    assert_eq!(tail(&fenced), &payload[..]);
    assert_eq!(
        NodeLeaseObject::decode(&fenced).unwrap(),
        NodeLeaseObject {
            state: NodeState::Fenced,
            ..o
        }
    );

    // A release keeps it too.
    let mut b = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    b.set_payload(payload.clone());
    run(b.start(None)).unwrap();
    run(b.release()).unwrap();
    let released = run((&mem).get("nodes/b")).unwrap().unwrap().0;
    assert_eq!(tail(&released), &payload[..]);
    assert_eq!(
        NodeLeaseObject::decode(&released).unwrap().state,
        NodeState::Released
    );
}

#[test]
fn without_a_payload_the_body_is_the_three_lease_lines() {
    let o = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i1".into()),
        written_at_ms: 5,
    };
    assert_eq!(o.encode(), b"wasmkeep-node 3\nlive i1\n5\n");
    assert_eq!(tail(&o.encode()), b"");
}

#[test]
fn a_node_is_fenced_only_after_a_full_watch_of_an_unchanged_object() {
    // Window: 10 s / 3 + 2 s = 5.333 s. The watched objects were all
    // written long before `B`, so they are stale by ttl plus grace
    // throughout; the watch alone decides here.
    const B: u64 = 20_000;
    let mut w = FenceWatch::new(&cfg(), 2_000);
    let window = 5_333;
    // Never before this node's own lease is valid.
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    w.own_lease(Some(Now::default().plus(B + 1_000_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    assert!(!w.observe("a", "i1", 100, Now::both(B + (window - 1))));
    assert!(w.observe("a", "i1", 100, Now::both(B + (window))));
    // It stays watched: seen again unchanged, it is due again.
    assert!(w.observe("a", "i1", 100, Now::both(B + (window + 1))));

    // A new write restarts the watch, and so does another instance.
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(B + 1_000_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    assert!(!w.observe("a", "i1", 200, Now::both(B + (window))));
    assert!(!w.observe("a", "i2", 200, Now::both(B + (2 * window))));
    assert!(w.observe("a", "i2", 200, Now::both(B + (3 * window))));

    // A lapse of this node's lease: the wait counts from its renewal,
    // however long the other object has been watched.
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(B + 1_000_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    w.own_lease(None, Now::both(B + 10_000));
    assert!(!w.observe("a", "i1", 100, Now::both(B + 10_000)));
    w.own_lease(
        Some(Now::default().plus(B + 1_000_000)),
        Now::both(B + 20_000),
    );
    assert!(!w.observe("a", "i1", 100, Now::both(B + (20_000 + window - 1))));
    assert!(w.observe("a", "i1", 100, Now::both(B + (20_000 + window))));

    // A lapse that starts and ends inside one renewal: the lease ran
    // out at 8 s, and the next acknowledgement is seen at 9 s. Seen
    // valid before and after, it is still a lapse: the wait restarts.
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(B + 8_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    w.own_lease(Some(Now::default().plus(B + 17_000)), Now::both(B + 9_000));
    assert!(!w.observe("a", "i1", 100, Now::both(B + 9_000)));
    assert!(!w.observe("a", "i1", 100, Now::both(B + (9_000 + window - 1))));
    assert!(w.observe("a", "i1", 100, Now::both(B + (9_000 + window))));
    // A renewal acknowledged in time is not a lapse.
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(B + 8_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    w.own_lease(Some(Now::default().plus(B + 11_000)), Now::both(B + 3_000));
    assert!(w.observe("a", "i1", 100, Now::both(B + (window))));
    // Past its validity with no new acknowledgement: invalid.
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(B + 8_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    w.own_lease(Some(Now::default().plus(B + 8_000)), Now::both(B + 8_000));
    assert!(!w.observe("a", "i1", 100, Now::both(B + 8_000)));

    // Watches are per node.
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(B + 1_000_000)), Now::both(B));
    assert!(!w.observe("a", "i1", 100, Now::both(B)));
    assert!(!w.observe("b", "i9", 100, Now::both(B)));
    assert!(w.observe("a", "i1", 100, Now::both(B + (window))));
    w.forget("b");
    assert!(!w.observe("b", "i9", 100, Now::both(B + (window))));
}

/// The watch is never ready before the watched object's `written_at`
/// plus ttl and grace has passed on this clock: `fence` would refuse
/// then, and the watch would start over each time, delaying every
/// fence by a window (review B1). Waiting keeps the watch.
#[test]
fn the_watch_is_never_ready_before_the_object_is_stale() {
    let window = 5_333;
    let stale = cfg().ttl_ms() + cfg().grace_ms(); // 15 s
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(1_000_000)), Now::both(0));
    // Last written at 1 s, first seen at 1 s.
    assert!(!w.observe("a", "i1", 1_000, Now::both(1_000)));
    // The window has passed, the object is not stale yet: not ready,
    // and still watched.
    assert!(!w.observe("a", "i1", 1_000, Now::both(1_000 + window)));
    assert!(!w.observe("a", "i1", 1_000, Now::both(1_000 + stale)));
    // Past its written_at plus ttl and grace: ready at once, with no
    // second window.
    assert!(w.observe("a", "i1", 1_000, Now::both(1_000 + stale + 1)));
}

/// Between two readings a node is ripe at the moment that a reading would find it due,
/// not before; with its turn on top; once; and never without this node's own lease, or
/// before a window of it.
#[test]
fn a_watched_node_is_ripe_when_its_lease_and_grace_end() {
    let stale = cfg().ttl_ms() + cfg().grace_ms();
    let window = 5_333;
    let at_once = |_: &str| 0;
    let mut w = FenceWatch::new(&cfg(), 2_000);
    assert_eq!(
        w.next_ripe_in(Now::both(0), at_once),
        None,
        "no lease of its own"
    );
    w.own_lease(Some(Now::default().plus(1_000_000)), Now::both(0));
    // Nobody watched: one seen now needs a window at least.
    assert_eq!(w.next_ripe_in(Now::both(500), at_once), Some(window));
    assert!(!w.observe("a", "i1", 1_000, Now::both(1_000)));
    assert!(
        !w.observe("a", "i1", 1_000, Now::both(12_000)),
        "seen again, unchanged"
    );
    assert!(!w.observe("b", "i2", 3_000, Now::both(12_000)));
    let ripe = 1_000 + stale + 1;
    assert_eq!(
        w.next_ripe_in(Now::both(12_000), at_once),
        Some(ripe - 12_000)
    );
    assert_eq!(w.take_ripe(Now::both(ripe - 1), at_once), []);
    let turn = |node: &str| if node == "a" { 40 } else { 0 };
    assert_eq!(
        w.next_ripe_in(Now::both(12_000), turn),
        Some(ripe + 40 - 12_000)
    );
    assert_eq!(w.take_ripe(Now::both(ripe + 39), turn), []);
    let due = w.take_ripe(Now::both(ripe + 40), turn);
    assert_eq!(due, [("a".to_owned(), "i1".to_owned(), 1_000)]);
    assert_eq!(
        w.take_ripe(Now::both(ripe + 40), turn),
        [],
        "once between two readings"
    );
    // Seen for less than a window: b waits for that, though its lease is over.
    assert_eq!(w.watched(), 2, "a stays watched");
    assert_eq!(w.take_ripe(Now::both(3_000 + stale), at_once), []);
    // A lapse of this node's own: a window from its lease's return.
    w.own_lease(None, Now::both(18_000));
    assert_eq!(w.next_ripe_in(Now::both(18_001), at_once), None);
    assert_eq!(w.take_ripe(Now::both(30_000), at_once), []);
    w.own_lease(Some(Now::default().plus(1_000_000)), Now::both(30_000));
    assert_eq!(w.take_ripe(Now::both(30_000 + window - 1), at_once), []);
    // Both: the wait began again for a too.
    assert_eq!(w.take_ripe(Now::both(30_000 + window), at_once).len(), 2);
}

/// The watch is a time of this node: a wall clock that somebody sets forward ends none, and
/// one set back holds none up for longer than the dead node's date asks.
#[test]
fn a_wall_clock_that_is_set_ends_no_watch() {
    let window = 5_333;
    let stale = cfg().ttl_ms() + cfg().grace_ms();
    let at = |wall_ms, steady_ms| Now { wall_ms, steady_ms };
    let long = at(0, 0).plus(u64::MAX / 2);
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(long), at(100_000, 0));
    assert!(!w.observe("a", "i1", 99_000, at(100_000, 1_000)));
    // An hour forward: long past the date, and watched for a second.
    let forward = 100_000 + 3_600_000;
    assert!(!w.observe("a", "i1", 99_000, at(forward, 2_000)));
    assert_eq!(
        w.next_ripe_in(at(forward, 2_000), |_| 0),
        Some(window - 1_000)
    );
    assert!(w.observe("a", "i1", 99_000, at(forward, 1_000 + window)));
    // Back: the date is another node's, so it is waited for.
    assert!(!w.observe("a", "i1", 99_000, at(100_000, 10_000)));
    assert!(!w.observe("a", "i1", 99_000, at(99_000 + stale, 90_000)));
    assert!(w.observe("a", "i1", 99_000, at(99_000 + stale + 1, 90_000)));
}

/// A lease lasts from the send of its write by the steady clock too, also for a write
/// that landed without its answer and was adopted later.
#[test]
fn a_lease_counts_from_the_send_by_the_steady_clock_too() {
    use crate::lease::tests::{Mem, run};
    use std::cell::Cell;
    struct Two<'a>(&'a Cell<u64>, &'a Cell<u64>);
    impl Clock for Two<'_> {
        fn now_ms(&self) -> u64 {
            self.0.get()
        }
        fn steady_ms(&self) -> u64 {
            self.1.get()
        }
    }
    let mem = Mem::default();
    let (wall, steady) = (Cell::new(100_000), Cell::new(7_000));
    let mut lease = NodeLease::new(&mem, Two(&wall, &steady), "nodes/a", "i1", cfg());
    run(lease.start(None)).unwrap();
    let valid_for = cfg().ttl_ms() - cfg().safety_ms();
    let until = |wall_ms: u64, steady_ms: u64| Some(Now { wall_ms, steady_ms }.plus(valid_for));
    assert_eq!(lease.valid_until(), until(100_000, 7_000));
    // Somebody sets the clock back by a minute, and no write lands from then on.
    wall.set(40_000);
    steady.set(7_000 + valid_for - 1);
    assert!(lease.is_valid());
    steady.set(7_000 + valid_for);
    assert!(!lease.is_valid(), "longer than it may by a clock set back");
}

/// A clock set back by just the time between two writes gives both one date. If neither
/// was answered, nothing tells which of them landed, so the lease counts from the first.
#[test]
fn two_writes_of_one_date_count_from_the_first() {
    use crate::lease::tests::{Mem, run};
    use std::cell::Cell;
    struct Two<'a>(&'a Cell<u64>, &'a Cell<u64>);
    impl Clock for Two<'_> {
        fn now_ms(&self) -> u64 {
            self.0.get()
        }
        fn steady_ms(&self) -> u64 {
            self.1.get()
        }
    }
    let mem = Mem::default();
    let (wall, steady) = (Cell::new(100_000), Cell::new(7_000));
    let mut lease = NodeLease::new(&mem, Two(&wall, &steady), "nodes/a", "i1", cfg());
    run(lease.start(None)).unwrap();
    // The first lands, and its answer is lost.
    wall.set(102_000);
    steady.set(9_000);
    mem.lose_next_reply.set(true);
    run(lease.renew()).unwrap_err();
    // Two seconds later the clock is set back by two. The next one is refused, since the
    // version moved, and finds a write of its own, of this very date.
    steady.set(11_000);
    run(lease.renew()).unwrap();
    let valid_for = cfg().ttl_ms() - cfg().safety_ms();
    let until = lease.valid_until().unwrap();
    assert_eq!(
        (until.wall_ms, until.steady_ms),
        (102_000 + valid_for, 9_000 + valid_for)
    );
}

/// The turns of a hundred deaths at once lie apart, for one survivor and for all of
/// them; those of three nodes are short.
#[test]
fn the_turns_to_fence_lie_apart() {
    for (me, node) in [("a", "b"), ("a", "c"), ("b", "c"), ("c", "a")] {
        assert!(fence_turn_ms(me, node, 2) < 100);
    }
    assert_eq!(fence_turn_ms("a", "b", 0), 0);
    let most_at_once = |turns: Vec<u64>| {
        let mut slots = [0_u32; 10];
        for turn in turns {
            slots[usize::try_from(turn).unwrap() / 100] += 1;
        }
        slots.into_iter().max().unwrap()
    };
    let deaths = (0..100).map(|n| fence_turn_ms("a", &format!("rack-{n}"), 200));
    assert!(most_at_once(deaths.collect()) < 25);
    let survivors = (0..100).map(|n| fence_turn_ms(&format!("rack-{n}"), "a", 200));
    assert!(most_at_once(survivors.collect()) < 25);
}

/// `wasmkeep cluster fence`: over a live object (fields kept), creating
/// one when absent, nothing over a fence or an old format.
#[test]
fn an_operator_fences_a_node_or_its_missing_object() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(5_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    lease.set_payload(b"a\nhttp://a\n".to_vec());
    run(lease.start(None)).unwrap();
    t.set(9_000);
    assert_eq!(
        run(operator_fence(
            &&mem,
            &At(&t),
            "nodes/a",
            FenceCreate::by_client(1_000)
        )),
        Ok(OperatorFence::Fenced {
            written_at_ms: 5_000,
            instance: Some("i1".into()),
            created: false
        })
    );
    let (body, _) = run((&mem).get("nodes/a")).unwrap().unwrap();
    assert_eq!(tail(&body), b"a\nhttp://a\n");
    // The node's next write fails: lost.
    assert_eq!(
        run(lease.renew()),
        Err(NodeLeaseError::Lost(LostCause::Fenced))
    );
    // Again: already fenced, nothing written.
    assert_eq!(
        run(operator_fence(
            &&mem,
            &At(&t),
            "nodes/a",
            FenceCreate::by_client(1_000)
        )),
        Ok(OperatorFence::NotLive {
            state: NodeState::Fenced,
            written_at_ms: 5_000
        })
    );
    // Absent: created at the operator's clock dated ahead, naming no
    // instance.
    assert_eq!(
        run(operator_fence(
            &&mem,
            &At(&t),
            "nodes/b",
            FenceCreate::by_client(1_000)
        )),
        Ok(OperatorFence::Fenced {
            written_at_ms: 10_000,
            instance: None,
            created: true
        })
    );
    // A clock behind the bucket's: the created fence moves up, never down;
    // a node's own fence is left alone.
    assert_eq!(run(raise_created_fence(&&mem, "nodes/b", 12_000)), Ok(true));
    assert_eq!(
        run(raise_created_fence(&&mem, "nodes/b", 11_000)),
        Ok(false)
    );
    let (body, _) = run((&mem).get("nodes/b")).unwrap().unwrap();
    assert_eq!(
        NodeLeaseObject::decode(&body).unwrap().written_at_ms,
        12_000
    );
    assert_eq!(
        run(raise_created_fence(&&mem, "nodes/a", 99_000)),
        Ok(false)
    );
    // An old format: refused.
    run((&mem).create("nodes/c", b"wasmkeep-node 2\nc\nhttp://c\n".to_vec())).unwrap();
    assert_eq!(
        run(operator_fence(
            &&mem,
            &At(&t),
            "nodes/c",
            FenceCreate::by_client(1_000)
        )),
        Ok(OperatorFence::Unreadable)
    );
}

/// The first generation is computed only for an absent record (seeding
/// it may cost a listing); an acquisition from a fenced node names
/// that node as the previous holder, one from nobody names none.
#[test]
fn the_first_generation_is_asked_only_for_a_new_record() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(la.start(None)).unwrap();
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lb.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    let asked = Cell::new(0);
    let seed = async || {
        asked.set(asked.get() + 1);
        Ok(41)
    };
    let hold = run(a.acquire("owners/x", || true, seed)).unwrap();
    assert_eq!(
        (hold.generation, asked.get(), hold.previous.clone()),
        (41, 1, None)
    );
    assert_eq!(run(a.release(&hold)), Released::Released);
    let again = run(a.acquire("owners/x", || true, async || panic!("asked again"))).unwrap();
    assert_eq!((again.generation, again.previous.clone()), (42, None));
    // A seed that fails writes nothing.
    assert_eq!(
        run(a.acquire("owners/y", || true, async || Err(AcquireError::Unavailable))),
        Err(AcquireError::Unavailable)
    );
    assert_eq!(run(b.other_owner("owners/y", |_, _| true)), Ok(None));
    // a is fenced (its written_at, 1 000, plus ttl and grace passed):
    // b takes x over, and the hold says from whom.
    t.set(1_000 + cfg().ttl_ms() + cfg().grace_ms() + 1);
    let key = "nodes/a";
    assert_eq!(
        run(fence(&&mem, &At(&t), &cfg(), key, "i1", 1_000)),
        Fence::Fenced
    );
    run(lb.renew()).unwrap();
    let taken = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(
        (taken.generation, taken.previous),
        (43, Some("a".to_owned()))
    );
}

/// An idle expiry's acquisition (ADR 0028, section 4) takes the record
/// only as the listing showed it: released, at that version. A wake
/// since the listing (an acquire, or an acquire and its release), a
/// record naming a holder (this process too) or no record at all
/// writes nothing.
#[test]
fn an_expiry_acquires_only_the_record_the_listing_showed() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(la.start(None)).unwrap();
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lb.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    let version_of = |key: &str| run((&mem).get(key)).unwrap().unwrap().1;
    // Absent: nothing to expire, nothing created.
    assert_eq!(
        run(b.acquire_unchanged("owners/x", |_| true, || true)),
        Err(AcquireError::Changed)
    );
    assert!(run((&mem).get("owners/x")).unwrap().is_none());
    // Held by a (live): never taken, not even when the version matches.
    let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    let listed = version_of("owners/x");
    assert_eq!(
        run(b.acquire_unchanged("owners/x", |v| *v == listed, || true)),
        Err(AcquireError::Changed)
    );
    assert_eq!(
        run(a.acquire_unchanged("owners/x", |v| *v == listed, || true)),
        Err(AcquireError::Changed),
        "this process's own hold"
    );
    // Released: the listing's version, taken at the next generation.
    assert_eq!(run(a.release(&hold)), Released::Released);
    let listed = version_of("owners/x");
    // A wake after the listing (acquire then release): the record
    // names nobody again, at another version: refused.
    let wake = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(run(a.release(&wake)), Released::Released);
    assert_eq!(
        run(b.acquire_unchanged("owners/x", |v| *v == listed, || true)),
        Err(AcquireError::Changed)
    );
    // Listed again: taken, and the waker's next acquire finds b.
    let listed = version_of("owners/x");
    assert_eq!(
        run(b.acquire_unchanged("owners/x", |v| *v == listed, || false)),
        Err(AcquireError::LeaseInvalid)
    );
    let expired = run(b.acquire_unchanged("owners/x", |v| *v == listed, || true)).unwrap();
    assert_eq!(
        (expired.generation, expired.previous),
        (wake.generation + 1, None)
    );
    assert!(matches!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::Held { .. })
    ));
}

/// The idle pass's memory (ADR 0042, section 3): a release gives the
/// version it wrote, which is the record's version until anything
/// rewrites it, so an acquisition unchanged on it takes the record,
/// and on a stale one does not. A release that does not land gives
/// none.
#[test]
fn a_release_gives_the_version_it_wrote() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(la.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let version_of = |key: &str| run((&mem).get(key)).unwrap().unwrap().1;
    let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    let (released, written) = run(a.release_written(&hold));
    assert_eq!(released, Released::Released);
    assert_eq!(written, Some(version_of("owners/x")));
    // Released again: the record moved on, nothing written.
    assert_eq!(run(a.release_written(&hold)), (Released::Superseded, None));
    let written = written.unwrap();
    let pass = run(a.acquire_unchanged("owners/x", |v| *v == written, || true)).unwrap();
    assert_eq!(pass.generation, hold.generation + 1);
    assert_eq!(run(a.release(&pass)), Released::Released);
    assert_eq!(
        run(a.acquire_unchanged("owners/x", |v| *v == written, || true)),
        Err(AcquireError::Changed),
        "the pass's own release changed the record"
    );
}

/// #724: a release that conflicts is judged on the read it made after
/// the conflict, given back with its answer: a record naming nobody
/// at the hold's generation (this release, landed with its answer
/// lost) gives its version; another record, none, or a body that is
/// not a record, superseded; no answer, pending.
#[test]
fn a_superseded_release_gives_back_what_its_read_found() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(la.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let key = "owners/x";
    let hold = run(a.acquire(key, || true, async || Ok(1))).unwrap();
    let answer = run(a.release_answer(&hold));
    assert_eq!(answer.released, Released::Released);
    assert_eq!(answer.read_back, None);
    let written = answer.written.unwrap();
    // Sent again: it conflicts with itself, and its read shows it.
    let answer = run(a.release_answer(&hold));
    assert_eq!(
        (answer.released, answer.written, answer.read_back),
        (
            Released::Superseded,
            None,
            Some(ReadBack::ReleasedAt(written.clone()))
        )
    );
    // Another hold's record (this node's, a generation up).
    let next = run(a.acquire_unchanged(key, |v| *v == written, || true)).unwrap();
    assert_eq!(next.generation, hold.generation + 1);
    let answer = run(a.release_answer(&hold));
    assert_eq!(
        (answer.released, answer.read_back),
        (Released::Superseded, Some(ReadBack::Other))
    );
    // Released a generation up: not this release.
    assert_eq!(run(a.release(&next)), Released::Released);
    assert_eq!(
        run(a.release_answer(&hold)).read_back,
        Some(ReadBack::Other)
    );
    mem.overwrite(
        key,
        Some(b"wasmkeep-owner moved\nstate/t/default/owners/x\n"),
    );
    assert_eq!(
        run(a.release_answer(&hold)).read_back,
        Some(ReadBack::Unreadable)
    );
    mem.overwrite(key, None);
    assert_eq!(
        run(a.release_answer(&hold)).read_back,
        Some(ReadBack::Other)
    );
    mem.fail_get_after.set(Some(0));
    assert_eq!(run(a.release_answer(&hold)), ReleaseAnswer::PENDING);
}

/// ADR 0042: the read-back after a superseded release. Only a record
/// naming nobody at the generation asked gives its version; a holder,
/// another generation or no record give none; a body that is not a
/// record (the migration's tombstone), or no answer, is an error.
#[test]
fn released_at_gives_the_version_only_of_a_record_naming_nobody_there() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let key = "owners/x";
    let put = |holder: Option<(&str, &str)>, generation| {
        let record = OwnerRecord {
            holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
            generation,
            recorded: None,
        };
        mem.overwrite(key, Some(&record.encode()));
    };
    assert_eq!(run(a.released_at(key, 5)), Ok(None), "no record");
    put(Some(("a", "i1")), 5);
    assert_eq!(run(a.released_at(key, 5)), Ok(None), "held at 5");
    put(None, 5);
    let version = run((&mem).get(key)).unwrap().unwrap().1;
    assert_eq!(run(a.released_at(key, 5)), Ok(Some(version)));
    assert_eq!(run(a.released_at(key, 6)), Ok(None), "asked at 6");
    assert_eq!(run(a.released_at(key, 4)), Ok(None), "asked at 4");
    put(None, 4);
    assert_eq!(run(a.released_at(key, 5)), Ok(None), "nobody at 4");
    put(None, 6);
    assert_eq!(run(a.released_at(key, 5)), Ok(None), "nobody at 6");
    mem.overwrite(
        key,
        Some(b"wasmkeep-owner moved\nstate/t/default/owners/x\n"),
    );
    assert_eq!(run(a.released_at(key, 5)), Err(AcquireError::Corrupt));
    mem.fail_get_after.set(Some(0));
    assert_eq!(run(a.released_at(key, 5)), Err(AcquireError::Unavailable));
}

/// A write that landed with a failure reported (its reply lost, or a
/// client retry meeting the landed write: S3's 409 then 412) is read
/// back: the record names this process at the generation tried, so
/// the acquisition holds it, with a version that works (it releases).
/// Whether a record names this process, at any generation (a move of a
/// parked room asks after a release found the record moved on), and
/// the parked re-read: an undecodable record is an error for both,
/// never an answer.
#[test]
fn a_record_names_this_process_at_any_generation() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let record = |holder: Option<(&str, &str)>, generation| {
        OwnerRecord {
            holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
            generation,
            recorded: None,
        }
        .encode()
    };
    assert_eq!(run(a.names_this_instance("owners/x")), Ok(false));
    for (holder, names) in [
        (Some(("a", "i1")), true),
        (Some(("a", "i0")), false),
        (Some(("b", "i2")), false),
        (None, false),
    ] {
        mem.overwrite("owners/x", Some(&record(holder, 7)));
        assert_eq!(
            run(a.names_this_instance("owners/x")),
            Ok(names),
            "{holder:?}"
        );
    }
    // At another generation than the one asked: still this process,
    // but not the parked hold.
    mem.overwrite("owners/x", Some(&record(Some(("a", "i1")), 7)));
    assert_eq!(run(a.still_names_this("owners/x", 7)), Ok(true));
    assert_eq!(run(a.still_names_this("owners/x", 6)), Ok(false));
    assert_eq!(run(a.still_names_this("owners/y", 6)), Ok(false));
    mem.overwrite("owners/x", Some(b"junk"));
    assert_eq!(
        run(a.names_this_instance("owners/x")),
        Err(AcquireError::Corrupt)
    );
    assert_eq!(
        run(a.still_names_this("owners/x", 7)),
        Err(AcquireError::Corrupt)
    );
    assert_eq!(
        run(a.other_owner("owners/x", |_, _| true)),
        Err(AcquireError::Corrupt)
    );
}

#[test]
fn an_acquire_whose_write_landed_unanswered_holds_it() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(lease.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    // A create (no record yet) reported as a conflict.
    mem.conflict_after_landing.set(true);
    let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert!(!mem.conflict_after_landing.get(), "the fault fired");
    assert_eq!(hold.generation, 1);
    assert_eq!(run(a.release(&hold)), Released::Released);
    // A replace reported as a conflict, then one whose reply is lost.
    for fault in [&mem.conflict_after_landing, &mem.lose_next_reply] {
        fault.set(true);
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert!(!fault.get(), "the fault fired");
        assert_eq!(run(a.release(&hold)), Released::Released);
    }
}

/// The resolver of an acquisition whose write went unanswered, after a later
/// acquisition took the very generation it tried and its hold ended: that
/// hold's release says what it acknowledged, and the resolver leaves the
/// record to it. Once it has landed, or was given up, there is nothing to
/// leave.
#[test]
fn the_resolver_leaves_the_record_to_a_later_holds_release() {
    use crate::hold_cell::HoldHead;
    use crate::lease::tests::{At, Mem, run};
    use crate::recorded_head::Position;
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let owners = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    owners.set_recorded_head(true);
    let record = || {
        let (body, _) = run((&mem).get("owners/x")).unwrap().unwrap();
        OwnerRecord::decode(&body).unwrap()
    };
    let mut hold = run(owners.acquire("owners/x", || true, async || Ok(1))).unwrap();
    let head = Position::Known {
        generation: 1,
        txid: 9,
        checksum: 9,
    };
    hold.head = HoldHead {
        acknowledged: Some(head),
        ..hold.head
    };
    // Its release not sent yet, then sent and unanswered.
    for sent in [false, true] {
        if sent {
            mem.refuse_next_write.set(true);
            assert_eq!(run(owners.release(&hold)), Released::Pending);
        }
        assert_eq!(
            run(owners.resolve("owners/x", 1, None, true)),
            Released::Superseded,
            "sent: {sent}"
        );
        assert!(record().holder.is_some(), "left to the hold's release");
    }
    assert_eq!(run(owners.release(&hold)), Released::Released);
    assert_eq!(record().recorded.map(|r| r.head), Some(head));
    assert_eq!(
        run(owners.resolve("owners/x", 1, None, true)),
        Released::Superseded
    );
    // Given up: the resolver may release what still names this process.
    let next = run(owners.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(
        run(owners.resolve("owners/x", 2, None, true)),
        Released::Superseded
    );
    owners.ended("owners/x", next.generation);
    assert_eq!(
        run(owners.resolve("owners/x", 2, None, true)),
        Released::Released
    );
}

/// #800: an acquisition that read the record one generation back while this
/// process's hold there has ended, its release unanswered. Its write
/// conflicts, and the record read back is byte for byte what it tried: the
/// ended hold's, not its own write, whatever that hold froze. The same for a
/// release the resolver sent, of a write no hold was given for. Once the
/// record is known to have moved, nothing is kept.
#[test]
fn the_record_of_an_ended_hold_is_never_a_later_attempts_write() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let owners = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let acquire = || run(owners.acquire("owners/x", || true, async || Ok(1)));
    let nobody = |generation| {
        OwnerRecord {
            holder: None,
            generation,
            recorded: None,
        }
        .encode()
    };
    let stale = |generation| {
        *mem.serve_stale.borrow_mut() = Some(("owners/x".into(), nobody(generation), 1));
    };
    let first = acquire().unwrap();
    assert_eq!(run(owners.release(&first)), Released::Released);
    assert!(owners.own().is_empty(), "released: known to have moved");
    // Held at 2 and ended, its release not sent yet; then sent, and
    // unanswered.
    let ended = acquire().unwrap();
    for sent in [false, true] {
        if sent {
            mem.refuse_next_write.set(true);
            assert_eq!(run(owners.release(&ended)), Released::Pending);
        }
        stale(1);
        assert_eq!(acquire(), Err(AcquireError::StaleRecord), "sent: {sent}");
    }
    // A current read takes it at the next generation, and the ended hold's
    // release changes nothing.
    let next = acquire().unwrap();
    assert_eq!(next.generation, 3);
    assert_eq!(run(owners.release(&ended)), Released::Superseded);
    assert_eq!(owners.own().get("owners/x").map(|o| o.generation), Some(3));
    assert_eq!(run(owners.release(&next)), Released::Released);
    // A write that landed unanswered, and no hold given: the resolver's
    // release of it is unanswered too.
    mem.lose_next_reply.set(true);
    mem.fail_get_after.set(Some(1));
    assert!(matches!(
        acquire(),
        Err(AcquireError::Unresolved { generation: 4, .. })
    ));
    mem.refuse_next_write.set(true);
    assert_eq!(
        run(owners.resolve("owners/x", 4, None, true)),
        Released::Pending
    );
    stale(3);
    assert_eq!(acquire(), Err(AcquireError::StaleRecord));
    assert_eq!(
        run(owners.resolve("owners/x", 4, None, true)),
        Released::Released
    );
    assert!(owners.own().is_empty());
    // This attempt's own write, its answer lost, is still its own.
    mem.conflict_after_landing.set(true);
    assert_eq!(acquire().unwrap().generation, 5);
}

/// A write that met another live holder's record lost a race: the
/// acquisition names that holder (to forward to), not an unresolved
/// write. The record naming this node at another generation, or
/// nobody, is not this write: still unresolved.
#[test]
fn an_acquire_that_lost_the_race_names_the_winner() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(la.start(None)).unwrap();
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lb.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let record = |holder: Option<(&str, &str)>, generation| {
        OwnerRecord {
            holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
            generation,
            recorded: None,
        }
        .encode()
    };
    // On a create, and on a replace.
    for seeded in [false, true] {
        let key = if seeded { "owners/r" } else { "owners/c" };
        if seeded {
            mem.overwrite(key, Some(&record(None, 4)));
        }
        *mem.steal_next.borrow_mut() = Some((key.into(), record(Some(("b", "i2")), 5)));
        assert_eq!(
            run(a.acquire(key, || true, async || Ok(5))),
            Err(AcquireError::Held {
                node: "b".into(),
                instance: "i2".into()
            })
        );
    }
    // This node at another generation, or nobody: not this write.
    for other in [record(Some(("a", "i1")), 9), record(None, 9)] {
        mem.overwrite("owners/n", Some(&record(None, 4)));
        *mem.steal_next.borrow_mut() = Some(("owners/n".into(), other));
        assert_eq!(
            run(a.acquire("owners/n", || true, async || Ok(1))),
            Err(AcquireError::Unresolved {
                generation: 5,
                before: Some(Box::new(OwnerRecord {
                    holder: None,
                    generation: 4,
                    recorded: None,
                })),
            })
        );
    }
}

/// The read-back's other ways out, each still an unresolved acquire:
/// the record unchanged since the read before the write (the write
/// may still be in flight and land), even when its holder's lease
/// stopped freeing it meanwhile; a rival that its own lease frees; a
/// failed read of the record, or of the rival's lease.
#[test]
fn a_read_back_that_settles_nothing_stays_unresolved() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(la.start(None)).unwrap();
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lb.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let record = |holder: (&str, &str), generation| {
        OwnerRecord {
            holder: Some((holder.0.to_owned(), holder.1.to_owned())),
            generation,
            recorded: None,
        }
        .encode()
    };
    // Each carries the record its write was conditioned on.
    let unresolved = |holder: Option<(&str, &str)>| {
        Err(AcquireError::Unresolved {
            generation: 5,
            before: Some(Box::new(OwnerRecord {
                holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                generation: 4,
                recorded: None,
            })),
        })
    };
    // b's older instance i1 holds it (freed by b's live lease as i2);
    // the write does not land, and b's lease is rewritten released
    // meanwhile: the same record no longer reads as free, yet it is
    // the one the write was conditioned on, not a rival's.
    let released = NodeLeaseObject {
        state: NodeState::Released,
        instance: Some("i2".into()),
        written_at_ms: 1_000,
    }
    .encode();
    mem.overwrite("owners/u", Some(&record(("b", "i1"), 4)));
    mem.refuse_next_write.set(true);
    *mem.steal_next.borrow_mut() = Some(("nodes/b".into(), released));
    assert_eq!(
        run(a.acquire("owners/u", || true, async || Ok(1))),
        unresolved(Some(("b", "i1")))
    );
    // A rival its own lease frees (b restarted as i3; the rival is i2).
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i3", cfg());
    mem.overwrite("nodes/b", None);
    run(lb.start(None)).unwrap();
    mem.overwrite(
        "owners/f",
        Some(
            &OwnerRecord {
                holder: None,
                generation: 4,
                recorded: None,
            }
            .encode(),
        ),
    );
    *mem.steal_next.borrow_mut() = Some(("owners/f".into(), record(("b", "i2"), 5)));
    assert_eq!(
        run(a.acquire("owners/f", || true, async || Ok(1))),
        unresolved(None)
    );
    // A failed read of the record (the second read), then of the
    // rival's lease (the third).
    for after in [1, 2] {
        let key = format!("owners/g{after}");
        mem.overwrite(
            &key,
            Some(
                &OwnerRecord {
                    holder: None,
                    generation: 4,
                    recorded: None,
                }
                .encode(),
            ),
        );
        *mem.steal_next.borrow_mut() = Some((key.clone(), record(("b", "i3"), 5)));
        mem.fail_get_after.set(Some(after));
        assert_eq!(
            run(a.acquire(&key, || true, async || Ok(1))),
            unresolved(None),
            "{after}"
        );
        assert_eq!(mem.fail_get_after.get(), None, "the read failed");
    }
}

#[test]
fn routing_reads_the_record_and_trusts_only_a_live_holder() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(lease.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    let anyone = |_: &str, _: &str| true;
    assert_eq!(run(b.other_owner("owners/x", anyone)), Ok(None));
    let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    // Another node, live in the view: forward there.
    assert_eq!(
        run(b.other_owner("owners/x", |n, i| n == "a" && i == "i1")),
        Ok(Some("a".into()))
    );
    // Not live in the view (gone, fenced, or restarted as i9): here.
    assert_eq!(run(b.other_owner("owners/x", |_, i| i == "i9")), Ok(None));
    // This node itself: here.
    assert_eq!(run(a.other_owner("owners/x", anyone)), Ok(None));
    // Released: nobody, here.
    assert_eq!(run(a.release(&hold)), Released::Released);
    assert_eq!(run(b.other_owner("owners/x", anyone)), Ok(None));
}

/// ADR 0041, section 1: the same single read answers who holds the
/// actor in three ways; only "nobody" (no record, or a released one)
/// may lead to a placement. A record naming any node, live or not,
/// this one included, is "named".
#[test]
fn routing_tells_nobody_from_a_named_holder() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(lease.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    let anyone = |_: &str, _: &str| true;
    assert_eq!(run(b.route("owners/x", anyone)), Ok(Route::Nobody));
    let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(
        run(b.route("owners/x", |n, i| n == "a" && i == "i1")),
        Ok(Route::Owner("a".into()))
    );
    // Not live in the view: named, so never placed (a takeover).
    assert_eq!(run(b.route("owners/x", |_, i| i == "i9")), Ok(Route::Named));
    // This node's own hold: named.
    assert_eq!(run(a.route("owners/x", anyone)), Ok(Route::Named));
    assert_eq!(run(a.release(&hold)), Released::Released);
    // Released: nobody.
    assert_eq!(run(b.route("owners/x", anyone)), Ok(Route::Nobody));
    // `other_owner` is the same read, two ways.
    assert_eq!(run(b.other_owner("owners/x", anyone)), Ok(None));
}

#[test]
fn what_frees_a_record() {
    let c = cfg();
    let live = |i: &str| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(i.into()),
        written_at_ms: 1_000,
    };
    let fenced = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("i1".into()),
        written_at_ms: 1_000,
    };
    // Absent or old-format: never.
    assert!(!frees("i1", None, u64::MAX, &c));
    // Live, this instance: held; another instance: free at once.
    assert!(!frees("i1", Some(&live("i1")), u64::MAX, &c));
    assert!(frees("i1", Some(&live("i2")), 0, &c));
    // Fenced or released: only after written_at + ttl + grace.
    assert!(!frees("i1", Some(&fenced), 1_000 + 15_000, &c));
    assert!(frees("i1", Some(&fenced), 1_000 + 15_001, &c));
}

#[test]
fn which_body_of_a_lease_is_older() {
    let body = |state, i: Option<&str>, at| NodeLeaseObject {
        state,
        instance: i.map(str::to_owned),
        written_at_ms: at,
    };
    let live = |i, at| body(NodeState::Live, Some(i), at);
    // Twice the default skew allowed.
    let tg = fence_window_ms(&cfg());
    assert_eq!(tg, 2_000);
    let older = |a: &NodeLeaseObject, b: &NodeLeaseObject| older_than(a, b, tg);
    // Dated earlier, across instances or between two live bodies.
    assert!(older(&live("i1", 1_000), &live("i1", 1_001)));
    assert!(older(
        &body(NodeState::Released, Some("i1"), 1_000),
        &live("i2", 1_001)
    ));
    assert!(!older(&live("i1", 1_001), &live("i1", 1_000)));
    for end in [NodeState::Fenced, NodeState::Released] {
        // The same instance: its fence or release keeps the date of the
        // last live body it replaced, so it is newer than a live body
        // dated the same or earlier; a live body dated after it was
        // written after it (an instance that broke the rule that it
        // never writes `live` after its end) and is newer.
        for at in [999, 1_000] {
            assert!(older(&live("i1", at), &body(end, Some("i1"), 1_000)));
            assert!(!older(&body(end, Some("i1"), 1_000), &live("i1", at)));
        }
        assert!(older(&body(end, Some("i1"), 1_000), &live("i1", 1_001)));
        assert!(!older(&live("i1", 1_001), &body(end, Some("i1"), 1_000)));
        // Another instance's, dated the same: not ordered either way.
        assert!(!older(&live("i2", 1_000), &body(end, Some("i1"), 1_000)));
        assert!(!older(&body(end, Some("i1"), 1_000), &live("i2", 1_000)));
    }
    // Two ends of one instance: by date.
    assert!(older(
        &body(NodeState::Released, Some("i1"), 1_000),
        &body(NodeState::Fenced, Some("i1"), 1_001)
    ));
    // The same body is not older than itself.
    assert!(!older(&live("i1", 1_000), &live("i1", 1_000)));
    // A fence an operator created over a deleted object (no instance):
    // newer than every named body, live or ended, dated less than twice
    // the skew after it (a predecessor on a clock ahead), older than one
    // dated that much after it or more (a successor), whatever the
    // instance.
    let created = body(NodeState::Fenced, None, 100_000);
    for state in [NodeState::Live, NodeState::Fenced, NodeState::Released] {
        for at in [99_000, 100_000, 101_000, 100_000 + tg - 1] {
            assert!(older(&body(state, Some("i1"), at), &created));
            assert!(!older(&created, &body(state, Some("i1"), at)));
        }
        for at in [100_000 + tg, 100_000 + tg + 1] {
            assert!(older(&created, &body(state, Some("i2"), at)));
            assert!(!older(&body(state, Some("i2"), at), &created));
        }
    }
    // Two created fences (one raised to a later date): by date.
    assert!(older(&created, &body(NodeState::Fenced, None, 100_001)));
    assert!(!older(&body(NodeState::Fenced, None, 100_001), &created));
}

#[test]
fn the_newest_reads_only_move_forward() {
    let live = |i: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(i.into()),
        written_at_ms: at,
    };
    // ttl plus grace (the unpin window): 15 s.
    let c = cfg();
    let reads = NewestReads::new();
    assert!(!reads.behind("b", &live("i1", 1_000), 0, &c));
    assert!(!reads.behind("b", &live("i2", 2_000), 0, &c));
    // An earlier body is behind, and leaves the newest as it was.
    assert!(reads.behind("b", &live("i1", 1_000), 10, &c));
    reads.observe("b", &live("i1", 1_500), &c);
    assert_eq!(reads.newest("b"), Some(live("i2", 2_000)));
    assert_eq!(reads.behind_count(), 1);
    // Per node.
    assert!(!reads.behind("c", &live("i1", 1_000), 10, &c));
    // Off: nothing held, nothing behind.
    let off = NewestReads::off();
    off.observe("b", &live("i2", 2_000), &c);
    assert!(!off.behind("b", &live("i1", 1_000), 0, &c));
    assert_eq!(off.newest("b"), None);
}

/// The newest held never pins a node for ever: a body dated far ahead
/// (a clock that ran ahead) holds back older bodies only while they
/// have not persisted for the window with no read confirming it; then
/// the older body replaces it, reported. The window counts from the
/// first behind read of a continuous run, each behind read within ttl
/// (10 s) of the one before: a gap with no reads at all (an outage)
/// neither shortens it nor counts toward it, and a behind read after a
/// gap longer than ttl starts it again; a confirming read ends it; a
/// clock that steps back counts it from the step.
#[test]
fn a_body_dated_ahead_holds_the_newest_for_a_window_only() {
    let live = |i: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(i.into()),
        written_at_ms: at,
    };
    // ttl plus grace (the unpin window): 15 s.
    let c = cfg();
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = std::sync::Arc::clone(&events);
    let reads = NewestReads::new().with_report(move |e| seen.lock().unwrap().push(e.clone()));
    // k, on a clock an hour ahead, then dead; m, its successor.
    reads.observe("b", &live("k", 3_600_000), &c);
    // A minute with no read, then a behind read: the window starts now.
    assert!(reads.behind("b", &live("m", 61_000), 61_000, &c));
    // A read confirming k ends it.
    reads.observe("b", &live("k", 3_600_000), &c);
    assert!(reads.behind("b", &live("m", 80_000), 80_000, &c));
    // Each behind read within ttl (10 s) of the one before: one run.
    assert!(reads.behind("b", &live("m", 87_000), 87_000, &c));
    assert!(reads.behind("b", &live("m", 94_000), 94_999, &c));
    // Behind for 15 s with no confirming read: m's body replaces it.
    assert!(!reads.behind("b", &live("m", 95_000), 95_000, &c));
    assert_eq!(reads.newest("b"), Some(live("m", 95_000)));
    assert!(events.lock().unwrap().contains(&ReadEvent::Unpinned {
        node: "b".into(),
        held_ms: 3_600_000,
        read_ms: 95_000,
        held_created: false,
        read_created: false,
    }));
    // The reader's clock steps back: the window counts from the step,
    // and the newest older body read before it is kept: unpinned onto
    // it, the body read then is still behind. (x, dated ahead, replaced
    // m, so its successor y is read; m's bodies stay older than y's.)
    reads.observe("b", &live("x", 9_000_000), &c);
    assert!(reads.behind("b", &live("y", 99_000), 99_000, &c));
    assert!(reads.behind("b", &live("y", 50_000), 50_000, &c));
    assert!(reads.behind("b", &live("y", 57_000), 57_000, &c));
    assert!(reads.behind("b", &live("y", 64_000), 64_999, &c));
    assert!(reads.behind("b", &live("y", 65_000), 65_000, &c));
    assert_eq!(reads.newest("b"), Some(live("y", 99_000)));
    assert!(!reads.behind("b", &live("y", 99_000), 65_100, &c));
    assert!(reads.behind("b", &live("m", 60_000), 66_000, &c));
    assert!(reads.behind("b", &live("m", 60_000), 90_000, &c));
}

/// A created fence held as the newest, then deleted before its date
/// (ADR 0020, amendment of 2026-11-30 (4), the reader narrowed): the node
/// starts over the absence, its bodies dated before the fence, so
/// older; a stale replica serves an older created fence. Once the
/// window has passed, the newest held is replaced by the newest older
/// body read since its last confirmation, by any read (the node's own
/// live body, read by a heartbeat round before the window began), not
/// by the stale fence read at that moment, which stays behind and
/// frees nothing. Unpinned onto the read body (the rule before, which
/// readers of 0.10.1 and before keep), the stale fence frees the record that node
/// holds.
#[test]
fn an_unpin_goes_onto_the_newest_older_body_read() {
    let created = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let live = |at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i".into()),
        written_at_ms: at,
    };
    // ttl plus grace (the unpin window): 15 s; the fence's window 2 s.
    let c = cfg();
    for fault in [ReadFault::None, ReadFault::UnpinOntoRead] {
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&events);
        let reads = NewestReads::with_fault(fault)
            .with_report(move |e| seen.lock().unwrap().push(e.clone()));
        reads.observe("b", &created(100_000), &c);
        // The node's body, dated before the fence, read by a heartbeat
        // round before any judging read: older, kept as a body to
        // unpin onto; no window starts.
        reads.observe("b", &live(99_500), &c);
        assert_eq!(reads.newest("b"), Some(created(100_000)));
        // A judging read served an earlier body of the node: refused,
        // and the window starts.
        assert!(reads.behind("b", &live(99_000), 110_000, &c));
        // A stale replica's older created fence: refused.
        assert!(reads.behind("b", &created(50_000), 120_000, &c));
        // The window has passed.
        let behind = reads.behind("b", &created(50_000), 125_000, &c);
        let newest = reads.newest("b").unwrap();
        let unpinned = events.lock().unwrap().iter().any(|e| {
            matches!(
                e,
                ReadEvent::Unpinned {
                    held_ms: 100_000,
                    held_created: true,
                    ..
                }
            )
        });
        assert!(unpinned, "{fault:?}");
        if fault == ReadFault::None {
            assert!(behind, "the stale fence stays behind");
            assert_eq!(newest, live(99_500));
            assert!(events.lock().unwrap().contains(&ReadEvent::Unpinned {
                node: "b".into(),
                held_ms: 100_000,
                read_ms: 99_500,
                held_created: true,
                read_created: false,
            }));
            // The node's body is judged as read, and frees nothing.
            assert!(!reads.behind("b", &live(99_500), 125_100, &c));
            assert!(!frees("i", Some(&newest), 125_100, &c));
            // The stale fence read again starts a window of its own.
            assert!(reads.behind("b", &created(50_000), 139_000, &c));
            assert!(reads.behind("b", &created(50_000), 139_999, &c));
        } else {
            // The rule before: the stale fence is judged, and frees the
            // record the node's live process holds.
            assert!(!behind);
            assert_eq!(newest, created(50_000));
            assert!(frees("i", Some(&newest), 125_000, &c));
        }
    }
}

/// A superseded body is never kept to unpin onto (ADR 0020, amendment of
/// 2026-11-30 (4)): i1, succeeded by i2 and i2 then read writing again,
/// is read mid-window with an end dated after i2's older bodies, the
/// newest of them by date; the unpin goes onto i2's newest older body
/// read, and i1's end stays behind.
#[test]
fn a_superseded_body_is_never_kept_to_unpin_onto() {
    let body = |state, i: &str, at| NodeLeaseObject {
        state,
        instance: Some(i.into()),
        written_at_ms: at,
    };
    let live = |i, at| body(NodeState::Live, i, at);
    let c = cfg();
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = std::sync::Arc::clone(&events);
    let reads = NewestReads::new().with_report(move |e| seen.lock().unwrap().push(e.clone()));
    reads.observe("b", &live("i1", 10_000), &c);
    reads.observe("b", &live("i2", 20_000), &c);
    // i2 read writing again: i1 is superseded.
    reads.observe("b", &live("i2", 21_000), &c);
    let ended = body(NodeState::Fenced, "i1", 20_500);
    assert!(older_than(&live("i2", 15_000), &ended, fence_window_ms(&c)));
    assert!(reads.behind("b", &live("i2", 15_000), 30_000, &c));
    // Behind, and not kept, by a judging read or any other read.
    assert!(reads.behind("b", &ended, 35_000, &c));
    reads.observe("b", &ended, &c);
    assert!(reads.behind("b", &live("i2", 15_000), 40_000, &c));
    // The window has passed: onto i2's body read, not i1's end.
    assert!(reads.behind("b", &live("i2", 14_000), 45_000, &c));
    assert_eq!(reads.newest("b"), Some(live("i2", 15_000)));
    assert!(events.lock().unwrap().contains(&ReadEvent::Unpinned {
        node: "b".into(),
        held_ms: 21_000,
        read_ms: 15_000,
        held_created: false,
        read_created: false,
    }));
    assert!(reads.behind("b", &ended, 45_100, &c));
}

/// The body read at an unpin, of another instance than the body
/// unpinned onto, is recorded as replaced (ADR 0020, amendment of
/// 2026-11-30 (4)): once that instance is read writing again, the other
/// is superseded, as 0.10.1 supersedes it after unpinning onto it. A
/// created fence F held; p's body read by a heartbeat round; q's older
/// bodies judged through the window, the unpin goes onto p; p read
/// writing again; then q's end, dated after p's body, is behind and
/// frees nothing.
#[test]
fn the_body_read_at_an_unpin_is_recorded_as_replaced() {
    let created = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let body = |state, i: &str, at| NodeLeaseObject {
        state,
        instance: Some(i.into()),
        written_at_ms: at,
    };
    let live = |i, at| body(NodeState::Live, i, at);
    let c = cfg();
    let reads = NewestReads::new();
    reads.observe("b", &created(200_000), &c);
    reads.observe("b", &live("p", 150_000), &c);
    assert!(reads.behind("b", &live("q", 140_000), 151_000, &c));
    assert!(reads.behind("b", &live("q", 140_000), 159_000, &c));
    assert!(reads.behind("b", &live("q", 140_000), 166_000, &c));
    assert_eq!(reads.newest("b"), Some(live("p", 150_000)));
    reads.observe("b", &live("p", 167_000), &c);
    let ended = body(NodeState::Fenced, "q", 168_000);
    assert!(reads.behind("b", &ended, 168_500, &c));
    assert_eq!(reads.newest("b"), Some(live("p", 167_000)));
    let newest = reads.newest("b").unwrap();
    assert!(!frees("p", Some(&newest), 184_000, &c));
}

/// A named body dated beyond the reader's clock plus twice the skew is
/// never unpinned onto (ADR 0020, amendment of 2026-11-30 (4)): x, on a
/// clock that ran ahead, held; a heartbeat round reads an earlier stale
/// body of x, still dated ahead; y's bodies judged through the window.
/// The unpin goes onto y's body and displaces x, as in 0.10.1, so a
/// stale read of x's newest body stays behind.
#[test]
fn a_body_dated_ahead_is_never_unpinned_onto() {
    let live = |i: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(i.into()),
        written_at_ms: at,
    };
    let c = cfg();
    let reads = NewestReads::new();
    reads.observe_at("b", &live("x", 9_000_000), Some(99_000), &c);
    reads.observe_at("b", &live("x", 8_999_000), Some(99_500), &c);
    for at in [100_000, 108_000] {
        assert!(reads.behind_at("b", &live("y", at), at, Some(at), &c));
    }
    assert!(!reads.behind_at("b", &live("y", 115_000), 115_000, Some(115_000), &c));
    assert_eq!(reads.newest("b"), Some(live("y", 115_000)));
    assert!(reads.behind_at("b", &live("x", 9_000_000), 116_000, Some(116_000), &c));
    assert_eq!(reads.newest("b"), Some(live("y", 115_000)));
}

/// The body read at an unpin, refused against the body unpinned onto,
/// and of the instance this unpin displaced dated beyond the reader's
/// clock plus twice the skew, is behind and neither kept nor starts a
/// run (ADR 0020, amendment of 2026-11-30 (4)), as 0.10.1 holds such a
/// body back. k held, a created fence F older than it kept; the
/// reader's clock then reads earlier, and k's older bodies, dated ahead
/// of it, are judged through the window: the unpin goes onto F and
/// displaces k. An older created fence F0 read after it starts a run of
/// its own, at its first read.
#[test]
fn a_displaced_body_read_at_the_unpin_starts_no_run() {
    let created = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let live = |i: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(i.into()),
        written_at_ms: at,
    };
    let c = cfg();
    let reads = NewestReads::new();
    reads.observe_at("b", &live("k", 100_000), Some(100_000), &c);
    reads.observe_at("b", &created(90_000), Some(100_000), &c);
    let k = live("k", 85_000);
    for at in [200_000, 208_000] {
        assert!(reads.behind_at("b", &k, at, Some(50_000), &c));
    }
    assert!(reads.behind_at("b", &k, 215_000, Some(50_000), &c));
    assert_eq!(reads.newest("b"), Some(created(90_000)));
    // No run was started by k's body: F0's first read starts one.
    let f0 = created(10_000);
    assert!(reads.behind_at("b", &f0, 222_000, Some(57_000), &c));
    assert!(reads.behind_at("b", &f0, 230_000, Some(65_000), &c));
    assert_eq!(reads.newest("b"), Some(created(90_000)));
}

/// What the unpin rule adds over the rule of 0.10.1, the continuous run
/// kept on both sides (ADR 0020, amendment of 2026-11-30 (4)): a created
/// fence F held; j's current bodies judged behind; at the read that
/// opens the window, a stale earlier fence F'. 0.10.1 unpins onto F' and
/// frees j's record; the rule unpins onto j's newest body read, and F'
/// stays behind.
#[test]
fn the_unpin_rule_over_the_rule_of_0_10_1() {
    let created = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let live = |at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("j".into()),
        written_at_ms: at,
    };
    let c = cfg();
    for fault in [ReadFault::None, ReadFault::UnpinOntoReadInRun] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &created(140_000), &c);
        assert!(reads.behind("b", &live(110_000), 110_000, &c));
        assert!(reads.behind("b", &live(118_000), 118_000, &c));
        let behind = reads.behind("b", &created(50_000), 125_000, &c);
        let newest = reads.newest("b").unwrap();
        if fault == ReadFault::None {
            assert!(behind);
            assert_eq!(newest, live(118_000));
            assert!(!frees("j", Some(&newest), 125_000, &c));
        } else {
            assert!(!behind);
            assert_eq!(newest, created(50_000));
            assert!(frees("j", Some(&newest), 125_000, &c));
        }
    }
}

/// The same, with the stale created fence dated just before the node's
/// live body (98 s, the body 99.5 s): within the fence's window, so
/// `older_than` ranks the fence above the body. Read in either order,
/// the live body is kept to unpin onto, and the stale fence is refused
/// against it (dated before a named body held), so it frees nothing
/// while any read of the node returns a current body. A reader that
/// reads only the stale fence for a second whole window judges it then:
/// the limit the rule keeps. With the rule before, it frees at the
/// first unpin.
#[test]
fn a_stale_fence_dated_just_before_a_live_body_is_refused_against_it() {
    let created = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let live = |at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i".into()),
        written_at_ms: at,
    };
    let c = cfg();
    let stale = created(98_000);
    assert!(older_than(&live(99_500), &stale, fence_window_ms(&c)));
    for live_first in [true, false] {
        for fault in [ReadFault::None, ReadFault::UnpinOntoRead] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &created(100_000), &c);
            // The window starts at 110 s either way.
            if live_first {
                reads.observe("b", &live(99_500), &c);
                assert!(reads.behind("b", &stale, 110_000, &c));
            } else {
                assert!(reads.behind("b", &stale, 110_000, &c));
                reads.observe("b", &live(99_500), &c);
            }
            // Behind reads within ttl of each other: one run.
            assert!(reads.behind("b", &stale, 118_000, &c));
            let at = 125_000;
            let behind = reads.behind("b", &stale, at, &c);
            let newest = reads.newest("b").unwrap();
            if fault == ReadFault::UnpinOntoRead {
                assert!(!behind, "live first {live_first}");
                assert_eq!(newest, stale);
                assert!(frees("i", Some(&newest), at, &c));
                continue;
            }
            assert!(behind, "live first {live_first}");
            assert_eq!(newest, live(99_500), "live first {live_first}");
            // Refused again on every read, by date against the live body.
            assert!(reads.behind("b", &stale, 130_000, &c));
            // A current read of the node confirms it; the stale fence is
            // still refused, for as long as current reads come.
            assert!(!reads.behind("b", &live(99_700), 131_000, &c));
            for t in (132_000..200_000).step_by(5_000) {
                assert!(reads.behind("b", &stale, t, &c));
                reads.observe("b", &live(99_700), &c);
            }
            // Then only the stale fence, for a whole window: judged.
            assert!(reads.behind("b", &stale, 200_000, &c));
            assert!(reads.behind("b", &stale, 207_000, &c));
            assert!(!reads.behind("b", &stale, 215_000, &c));
            assert_eq!(reads.newest("b"), Some(stale.clone()));
        }
    }
}

/// A deleted lease answers absent between stale reads of its old
/// bodies: each absent answer is current, so the window starts again
/// and the old bodies never replace the newest held, however long it
/// lasts. Without absent answers they do, after the window.
#[test]
fn an_absent_lease_keeps_the_newest_pinned() {
    let body = |state, at| NodeLeaseObject {
        state,
        instance: Some("k".into()),
        written_at_ms: at,
    };
    let c = cfg();
    for fault in [ReadFault::None, ReadFault::AbsentKeepsWindow] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &body(NodeState::Fenced, 10_000), &c);
        for at in (20_000..60_000).step_by(1_000) {
            let stale = reads.behind("b", &body(NodeState::Live, 9_000), at, &c);
            reads.absent("b");
            if fault == ReadFault::None {
                assert!(stale, "{at}: an old body judged");
            }
        }
        let held = reads.newest("b").unwrap().state;
        assert_eq!(
            held == NodeState::Fenced,
            fault == ReadFault::None,
            "{fault:?}"
        );
    }
}

/// One renewal's fate in [`renewals_keep_the_lease`].
#[derive(Clone, Copy)]
enum Fate {
    /// Answered just before its attempt ends.
    Slow,
    /// No answer, and it did not land.
    TimesOut,
    /// It landed; its answer did not come.
    LandsAnswerLost,
}

/// Runs a node lease written at 0 through `fates`, one renewal each,
/// sent when `next` says (written_at, sent, now, failed), each attempt
/// `attempt_ms` long: whether the lease stayed valid throughout (no
/// send, and no answer, at or after the validity of the write before).
fn renewals_keep_the_lease(
    attempt_ms: u64,
    next: impl Fn(Option<u64>, u64, u64, bool) -> u64,
    fates: &[Fate],
) -> bool {
    renewals_keep_the_lease_from(0, attempt_ms, next, fates)
}

/// [`renewals_keep_the_lease`] after a first write sent at 0 and
/// answered at `first_ms`.
fn renewals_keep_the_lease_from(
    first_ms: u64,
    attempt_ms: u64,
    next: impl Fn(Option<u64>, u64, u64, bool) -> u64,
    fates: &[Fate],
) -> bool {
    use crate::lease::tests::{At, Mem, run};
    let mem = Mem::default();
    let t = std::cell::Cell::new(0);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    assert_eq!(run(lease.start(None)), Ok(()));
    t.set(first_ms);
    let mut at = next(lease.written_at_ms(), 0, first_ms, false);
    for fate in fates {
        let valid = lease.valid_until_ms().unwrap();
        if at >= valid {
            return false;
        }
        t.set(at);
        let failed = match fate {
            Fate::Slow => {
                assert_eq!(run(lease.renew()), Ok(()));
                t.set(at + attempt_ms - 1);
                false
            }
            Fate::TimesOut => {
                mem.refuse_next_write.set(true);
                assert!(run(lease.renew()).is_err());
                t.set(at + attempt_ms);
                true
            }
            Fate::LandsAnswerLost => {
                mem.lose_next_reply.set(true);
                assert!(run(lease.renew()).is_err());
                t.set(at + attempt_ms);
                true
            }
        };
        if !failed && t.get() >= valid {
            return false;
        }
        at = next(lease.written_at_ms(), at, t.get(), failed);
    }
    true
}

/// ADR 0020, section 5, amendment of 2026-11-27: a renewal that times
/// out is followed by one that may take its whole attempt, before the
/// lease runs out. Spaced a period after each send (3 s, attempts of
/// 2.67 s), the retry went at 6 s and could be answered at 8.67 s,
/// past the 8 s of validity: one timeout, then the lease ran out.
#[test]
fn a_timeout_then_a_slow_retry_keeps_the_lease() {
    let c = cfg();
    let r = Renewals::new(&c, 3_000);
    assert_eq!((r.spacing_ms, r.attempt_ms), (2_000, 2_000));
    let valid = c.ttl_ms() - c.safety_ms();
    assert!(r.spacing_ms + 2 * r.attempt_ms < valid);
    let fates = [
        Fate::TimesOut,
        Fate::Slow,
        Fate::Slow,
        Fate::TimesOut,
        Fate::Slow,
    ];
    assert!(renewals_keep_the_lease(
        r.attempt_ms,
        |w, s, n, f| r.next_ms(w, s, n, f),
        &fates
    ));
    // The schedule before: a period after each send.
    let before = |_: Option<u64>, sent: u64, _: u64, _: bool| sent + 3_000;
    assert!(!renewals_keep_the_lease(valid / 3, before, &fates));
}

/// A renewal that landed with its answer lost is adopted by the next
/// one's conflict, at its own, older date: the next renewal goes at
/// once, so a slow one after it still lands in time. Spaced a period
/// after each send, the adopted date left the next slow renewal
/// answered after the lease ran out.
#[test]
fn a_timeout_then_a_conflict_that_adopts_keeps_the_lease() {
    let c = cfg();
    let r = Renewals::new(&c, 3_000);
    let fates = [Fate::LandsAnswerLost, Fate::Slow, Fate::Slow, Fate::Slow];
    assert!(renewals_keep_the_lease(
        r.attempt_ms,
        |w, s, n, f| r.next_ms(w, s, n, f),
        &fates
    ));
    let valid = c.ttl_ms() - c.safety_ms();
    let before = |_: Option<u64>, sent: u64, _: u64, _: bool| sent + 3_000;
    assert!(!renewals_keep_the_lease(valid / 3, before, &fates));
    // Adopted: due at once, not a spacing after the send.
    assert_eq!(r.next_ms(Some(2_000), 4_000, 4_100, false), 4_100);
    // A quick error: a quarter of a spacing after its send.
    assert_eq!(r.next_ms(Some(0), 2_000, 2_010, true), 2_500);
    // A timeout: at once.
    assert_eq!(r.next_ms(Some(0), 2_000, 4_000, true), 4_000);
    // The spacing is never above a heartbeat period.
    assert_eq!(Renewals::new(&c, 500).spacing_ms, 500);
    // A clock stepped back 60 s since the last write: still a spacing
    // from now, not 62 s.
    assert_eq!(r.next_ms(Some(100_000), 100_000, 40_000, false), 42_000);
    assert_eq!(r.next_ms(Some(100_000), 100_000, 40_000, true), 42_000);
    // A spacing of a few ms still waits after a quick error.
    let tiny = Renewals::new(&c, 3);
    assert_eq!(tiny.next_ms(Some(0), 10, 10, true), 11);
}

/// A slow first write, answered 2.6 s after its send: the first
/// renewal is due at once (a spacing after the write's date has
/// passed), and a timeout then a slow retry still keep the lease.
#[test]
fn a_slow_first_write_then_a_timeout_keeps_the_lease() {
    let r = Renewals::new(&cfg(), 3_000);
    assert_eq!(r.next_ms(Some(0), 0, 2_600, false), 2_600);
    let fates = [Fate::TimesOut, Fate::Slow, Fate::Slow];
    assert!(renewals_keep_the_lease_from(
        2_600,
        r.attempt_ms,
        |w, s, n, f| r.next_ms(w, s, n, f),
        &fates
    ));
    // Spaced a period after the send, as before: the first renewal at
    // 3 s, its timeout at 5.67 s, the retry answered after 8 s.
    let before = |_: Option<u64>, sent: u64, _: u64, _: bool| sent + 3_000;
    assert!(!renewals_keep_the_lease_from(2_600, 2_666, before, &fates));
}

/// The last renewal that fits before the lease runs out may take the
/// rest of the validity; the others a quarter of `ttl - safety`.
#[test]
fn the_last_attempt_that_fits_runs_to_the_end_of_the_validity() {
    let r = Renewals::new(&cfg(), 3_000);
    assert_eq!(r.attempt_for(None, 0), 2_000);
    assert_eq!(r.attempt_for(Some(8_000), 2_000), 2_000);
    assert_eq!(r.attempt_for(Some(8_000), 4_000), 2_000);
    // At 4.5 s, 3.5 s left: no whole attempt after this one.
    assert_eq!(r.attempt_for(Some(8_000), 4_500), 3_500);
    assert_eq!(r.attempt_for(Some(8_000), 6_000), 2_000);
    assert_eq!(r.attempt_for(Some(8_000), 7_500), 2_000);
}

/// A conflict whose re-read shows this process's own write, but not a
/// newer one than held (the same date under another version): no
/// progress, so a failure. The validity stays the held one's and the
/// next write is conditioned on what is stored, which then lands.
#[test]
fn an_adopted_write_that_is_not_newer_is_a_failure() {
    use crate::lease::tests::{At, Mem, run};
    let mem = Mem::default();
    let t = std::cell::Cell::new(1_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    assert_eq!(run(lease.start(None)), Ok(()));
    let valid = lease.valid_until_ms();
    // The stored object rewritten with this process's own body, at the
    // date already held.
    let same = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i1".into()),
        written_at_ms: 1_000,
    }
    .encode();
    *mem.steal_next.borrow_mut() = Some(("nodes/a".into(), same));
    t.set(3_000);
    assert_eq!(
        run(lease.renew()),
        Err(NodeLeaseError::NotNewer(NotNewer::Older {
            found_ms: 1_000,
            held_ms: 1_000
        }))
    );
    assert_eq!(lease.valid_until_ms(), valid);
    assert_eq!(lease.written_at_ms(), Some(1_000));
    // Progress again: the next write lands on the stored version.
    t.set(3_500);
    assert_eq!(run(lease.renew()), Ok(()));
    assert_eq!(lease.written_at_ms(), Some(3_500));
    // A write that landed late, newer than held, is progress.
    mem.lose_next_reply.set(true);
    t.set(5_000);
    assert!(run(lease.renew()).is_err());
    t.set(6_000);
    assert_eq!(run(lease.renew()), Ok(()));
    assert_eq!(lease.written_at_ms(), Some(5_000));
}

/// Every way a renewal's condition fails over this process's own lease,
/// each forced. No order extends the lease beyond the date of a write
/// that landed, and none hides a fence for more than one write.
#[test]
fn a_refused_renewal_never_extends_the_lease_on_a_guess() {
    use crate::lease::tests::{At, Mem, run};
    let valid_for = cfg().ttl_ms() - cfg().safety_ms();
    let live = |at| {
        NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i1".into()),
            written_at_ms: at,
        }
        .encode()
    };
    let t = std::cell::Cell::new(1_000);
    let started = |mem| {
        t.set(1_000);
        let mut lease = NodeLease::new(mem, At(&t), "nodes/a", "i1", cfg());
        assert_eq!(run(lease.start(None)), Ok(()));
        assert!(!lease.adopted());
        lease
    };
    let older = |found_ms| {
        Err(NodeLeaseError::NotNewer(NotNewer::Older {
            found_ms,
            held_ms: 1_000,
        }))
    };

    // The answer of the first try is lost; the retry finds it.
    let mem = Mem::default();
    let mut lease = started(&mem);
    mem.lose_next_reply.set(true);
    t.set(3_000);
    assert!(matches!(
        run(lease.renew()),
        Err(NodeLeaseError::Unavailable(_))
    ));
    assert_eq!(lease.valid_until_ms(), Some(1_000 + valid_for));
    t.set(5_000);
    assert_eq!(run(lease.renew()), Ok(()));
    assert!(lease.adopted());
    assert_eq!(lease.valid_until_ms(), Some(3_000 + valid_for));
    t.set(5_100);
    assert_eq!(run(lease.renew()), Ok(()));
    assert!(!lease.adopted());

    // Refused though nothing changed: the next write lands.
    let mem = Mem::default();
    let mut lease = started(&mem);
    mem.refuse_unchanged.set(true);
    t.set(3_000);
    assert_eq!(
        run(lease.renew()),
        Err(NodeLeaseError::NotNewer(NotNewer::Unchanged))
    );
    assert_eq!(lease.valid_until_ms(), Some(1_000 + valid_for));
    t.set(3_500);
    assert_eq!(run(lease.renew()), Ok(()));
    assert_eq!(lease.valid_until_ms(), Some(3_500 + valid_for));

    // It landed, was reported as a conflict, and the re-read is behind.
    let mem = Mem::default();
    let mut lease = started(&mem);
    mem.conflict_after_landing.set(true);
    *mem.serve_stale.borrow_mut() = Some(("nodes/a".into(), live(1_000), 1));
    t.set(3_000);
    assert_eq!(run(lease.renew()), older(1_000));
    assert_eq!(lease.valid_until_ms(), Some(1_000 + valid_for));
    t.set(3_500);
    assert_eq!(run(lease.renew()), Ok(()));
    assert!(lease.adopted());
    assert_eq!(lease.valid_until_ms(), Some(3_000 + valid_for));

    // A fence behind such a read: the lease lasts no longer for it, and
    // the next write finds the fence.
    let mem = Mem::default();
    let mut lease = started(&mem);
    let fenced = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("i1".into()),
        written_at_ms: 1_000,
    };
    mem.overwrite("nodes/a", Some(&fenced.encode()));
    *mem.serve_stale.borrow_mut() = Some(("nodes/a".into(), live(1_000), 1));
    t.set(3_000);
    assert_eq!(run(lease.renew()), older(1_000));
    assert_eq!(lease.valid_until_ms(), Some(1_000 + valid_for));
    t.set(3_500);
    assert_eq!(
        run(lease.renew()),
        Err(NodeLeaseError::Lost(LostCause::Fenced))
    );
    assert_eq!(lease.valid_until_ms(), None);

    // The clock went back before a write that landed without its answer.
    let mem = Mem::default();
    let mut lease = started(&mem);
    mem.lose_next_reply.set(true);
    t.set(400);
    assert!(run(lease.renew()).is_err());
    t.set(900);
    assert_eq!(run(lease.renew()), older(400));
    assert_eq!(lease.valid_until_ms(), Some(1_000 + valid_for));
    t.set(950);
    assert_eq!(run(lease.renew()), Ok(()));
    assert_eq!(lease.valid_until_ms(), Some(950 + valid_for));

    // A second process with this id is never taken for this one.
    let mem = Mem::default();
    let mut lease = started(&mem);
    let twin = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i2".into()),
        written_at_ms: 900,
    };
    mem.overwrite("nodes/a", Some(&twin.encode()));
    t.set(3_000);
    assert_eq!(
        run(lease.renew()),
        Err(NodeLeaseError::Lost(LostCause::OtherProcess))
    );
}

/// ADR 0020, amendment of 2026-11-27: a lease answering absent between
/// stale reads of an older body is not dropped from the table, however
/// long that goes on (each body, older ones too, starts the absence
/// again), so a record naming the current instance is never judged on
/// the older body: b runs as i2 and holds the actor; reads alternate
/// absent and i1's last live body for more than ttl plus grace; then
/// a judging read of i1's body is still behind.
#[test]
fn absent_answers_between_stale_bodies_never_drop_the_newest() {
    let c = cfg();
    let body = |instance: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let reads = NewestReads::new();
    reads.observe("b", &body("i2", 50_000), &c);
    let window = c.ttl_ms() + c.grace_ms();
    let mut at = 60_000;
    while at < 60_000 + 3 * window {
        reads.gone_at("b", at, &c);
        assert!(reads.behind("b", &body("i1", 40_000), at + 500, &c));
        at += 1_000;
    }
    assert_eq!(reads.newest("b").unwrap().instance.as_deref(), Some("i2"));
    // The record naming i2, judged on i1's stale live body: behind,
    // read again, never free.
    assert!(reads.behind("b", &body("i1", 40_000), at, &c));
    // A listing that shows the key starts the absence again too.
    reads.gone_at("b", at, &c);
    reads.listed(|n| n == "b", at + window - 1, &c);
    reads.gone_at("b", at + window, &c);
    assert!(reads.newest("b").is_some());
    // A whole window of absent answers keeps it too: i1's body stays
    // behind.
    reads.gone_at("b", at + 2 * window, &c);
    assert!(reads.behind("b", &body("i1", 40_000), at + 2 * window, &c));
}

/// A clean stop whose `released` write meets a conflict, the stored
/// object being this process's own write, no newer than the one held:
/// the release is tried again over it, and lands.
#[test]
fn a_release_over_its_own_write_no_newer_lands() {
    use crate::lease::tests::{At, Mem, run};
    let mem = Mem::default();
    let t = std::cell::Cell::new(1_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    assert_eq!(run(lease.start(None)), Ok(()));
    let same = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i1".into()),
        written_at_ms: 1_000,
    }
    .encode();
    *mem.steal_next.borrow_mut() = Some(("nodes/a".into(), same));
    assert_eq!(run(lease.release()), Ok(()));
    let (body, _) = run((&mem).get("nodes/a")).unwrap().unwrap();
    assert_eq!(
        NodeLeaseObject::decode(&body).unwrap().state,
        NodeState::Released
    );
}

/// The wait of a start that met a removal is the client's request
/// budget plus ttl and grace.
#[test]
fn a_start_after_a_removal_waits_out_the_clients_budget() {
    assert_eq!(after_removal_wait_ms(&cfg(), UNRESOLVED_WAIT_MS), 45_000);
    assert!(after_removal_wait_ms(&cfg(), 0) > forget_delete_bound_ms(&cfg()));
}

/// The unpin window never makes a body of an instance already
/// succeeded the newest (seed 10239 of the stale-reads simulation):
/// b ran as i1 (fenced), then i2; i1's `fenced` body read behind
/// continuously for the window (every 5 s) is still behind. The same
/// instance's older bodies still unpin (a clock stepped back).
#[test]
fn a_superseded_instance_is_never_unpinned() {
    let c = cfg();
    let window = c.ttl_ms() + c.grace_ms();
    let body = |state, instance: &str, at| NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let fenced_i1 = body(NodeState::Fenced, "i1", 1_000);
    for (fault, held) in [
        (ReadFault::None, true),
        (ReadFault::UnpinsSuperseded, false),
    ] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &fenced_i1, &c);
        reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
        // i2 read writing again: i1 is succeeded.
        reads.observe("b", &body(NodeState::Live, "i2", 21_000), &c);
        for at in (30_000..30_000 + window).step_by(5_000) {
            assert!(reads.behind("b", &fenced_i1, at, &c), "{fault:?} {at}");
        }
        assert_eq!(
            reads.behind("b", &fenced_i1, 30_000 + window, &c),
            held,
            "{fault:?}"
        );
    }
    let reads = NewestReads::new();
    reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
    let back = body(NodeState::Live, "i2", 18_000);
    for at in (30_000..30_000 + window).step_by(5_000) {
        assert!(reads.behind("b", &back, at, &c));
    }
    assert!(!reads.behind("b", &back, 30_000 + window, &c));
    assert_eq!(reads.newest("b"), Some(back));
}

/// An instance that wrote `live` after its own end (a node of 0.10.0 or
/// before, or the unanswered create over a fence deleted out of band):
/// a reader that read the later `live` body holds it, and a stale read
/// of the earlier end of that instance is behind, read again, never
/// judged at once (it went through the unpin window like any body).
/// A true end, dated as the last `live` body it replaced, is judged.
#[test]
fn an_end_before_a_later_live_body_of_its_instance_is_behind() {
    let c = cfg();
    let body = |state, at| NodeLeaseObject {
        state,
        instance: Some("i".into()),
        written_at_ms: at,
    };
    for end in [NodeState::Fenced, NodeState::Released] {
        // Held the end, then read the instance live again.
        let reads = NewestReads::new();
        reads.observe("b", &body(end, 10_000), &c);
        assert!(!reads.behind("b", &body(NodeState::Live, 30_000), 31_000, &c));
        assert_eq!(reads.newest("b"), Some(body(NodeState::Live, 30_000)));
        assert!(reads.behind("b", &body(end, 10_000), 32_000, &c), "{end:?}");
        // Held the later live body only.
        let reads = NewestReads::new();
        reads.observe("b", &body(NodeState::Live, 30_000), &c);
        assert!(reads.behind("b", &body(end, 10_000), 31_000, &c), "{end:?}");
        // The true end of the live body held: judged.
        assert!(
            !reads.behind("b", &body(end, 30_000), 32_000, &c),
            "{end:?}"
        );
        assert_eq!(reads.newest("b"), Some(body(end, 30_000)));
    }
}

/// A fence an operator created over a deleted object, held and then
/// replaced by a node's `live` body, is superseded: read behind
/// continuously for the window, it stays behind, so it never frees the
/// records of the process that replaced it. With `FencesNotSuperseded`
/// (the rule before) it is unpinned. A created fence with another date
/// (a later fence, or one never held) still unpins after the window.
#[test]
fn a_created_fence_replaced_is_never_unpinned() {
    let c = cfg();
    let window = c.ttl_ms() + c.grace_ms();
    let fence = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let live = |at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i2".into()),
        written_at_ms: at,
    };
    for (fault, held) in [
        (ReadFault::None, true),
        (ReadFault::FencesNotSuperseded, false),
    ] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &fence(1_000), &c);
        reads.observe("b", &live(20_000), &c);
        // i2 read writing again: the fence is succeeded.
        reads.observe("b", &live(21_000), &c);
        assert_eq!(reads.newest("b"), Some(live(21_000)));
        for at in (30_000..30_000 + window).step_by(5_000) {
            assert!(reads.behind("b", &fence(1_000), at, &c), "{fault:?} {at}");
        }
        assert_eq!(
            reads.behind("b", &fence(1_000), 30_000 + window, &c),
            held,
            "{fault:?}"
        );
        assert_eq!(reads.newest("b") == Some(live(21_000)), held, "{fault:?}");
    }
    let reads = NewestReads::new();
    reads.observe("b", &fence(1_000), &c);
    reads.observe("b", &live(20_000), &c);
    reads.observe("b", &live(21_000), &c);
    for at in (30_000..30_000 + window).step_by(5_000) {
        assert!(reads.behind("b", &fence(2_000), at, &c), "{at}");
    }
    assert!(!reads.behind("b", &fence(2_000), 30_000 + window, &c));
}

/// A superseded body read behind neither starts nor extends the run of
/// behind reads: a lagging replica serves i1 (succeeded by i2) at 30,
/// 35 and 40 s, then i2's earlier `fenced` body at 45 s. That body is
/// behind (the run starts with it), not unpinned at once by a run the
/// superseded reads opened, which judged it and freed i2's records.
#[test]
fn a_superseded_read_never_runs_the_window() {
    let c = cfg();
    let body = |state, instance: &str, at| NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let reads = NewestReads::new();
    reads.observe("b", &body(NodeState::Live, "i1", 1_000), &c);
    reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
    reads.observe("b", &body(NodeState::Live, "i2", 21_000), &c);
    for at in [30_000, 35_000, 40_000] {
        assert!(reads.behind("b", &body(NodeState::Live, "i1", 1_000), at, &c));
    }
    assert!(reads.behind("b", &body(NodeState::Fenced, "i2", 10_000), 45_000, &c));
    assert_eq!(reads.newest("b"), Some(body(NodeState::Live, "i2", 21_000)));
}

/// An instance replaced by a newer one is succeeded only once that one
/// is read writing again: i1, then i2 read once. Until i2 writes again,
/// i1's body dated after i2's replaces it by date (as in 0.10.0); once
/// it has, that body is behind whatever its date.
#[test]
fn a_replaced_instance_is_superseded_once_its_successor_writes_again() {
    let c = cfg();
    let live = |instance: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    for (confirmed, behind) in [(false, false), (true, true)] {
        let reads = NewestReads::new();
        reads.observe("b", &live("i1", 1_000), &c);
        reads.observe("b", &live("i2", 20_000), &c);
        if confirmed {
            reads.observe("b", &live("i2", 21_000), &c);
        }
        assert_eq!(
            reads.behind("b", &live("i1", 50_000), 30_000, &c),
            behind,
            "{confirmed}"
        );
    }
}

/// A stale body that replaced the running instance by its date, never
/// held and never read writing again, never buries it: b runs as i2,
/// and one stale read serves a predecessor p's body dated ahead, at 50
/// s. It replaces i2's by date (as in 0.10.0); i2's later bodies are
/// behind until their dates pass it, then i2 takes the entry back. The
/// same with a created fence dated ahead.
#[test]
fn a_stale_body_dated_ahead_never_buries_the_running_instance() {
    let c = cfg();
    let live = |instance: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let reads = NewestReads::new();
    reads.observe("b", &live("i2", 20_000), &c);
    assert!(!reads.behind("b", &live("p", 50_000), 30_000, &c));
    for at in [31_000, 36_000, 41_000] {
        assert!(reads.behind("b", &live("i2", at), at, &c), "{at}");
    }
    assert!(!reads.behind("b", &live("i2", 50_001), 50_001, &c));
    assert_eq!(reads.newest("b"), Some(live("i2", 50_001)));
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: 40_000,
    };
    let reads = NewestReads::new();
    reads.observe("b", &live("j", 20_000), &c);
    assert!(!reads.behind("b", &fence, 30_000, &c));
    assert!(!reads.behind("b", &live("j", 42_001), 42_001, &c));
    assert_eq!(reads.newest("b"), Some(live("j", 42_001)));
}

/// Only a `live` body of the holder dated after the one held confirms
/// it: a lagging replica replays a crashed predecessor p, `live(p)`
/// dated after the running i2's body, then `fenced(p)` with the same
/// date (a fence keeps it). Newer by the order, the fence is not p
/// writing again, so i2 is not superseded and takes the entry back
/// once its dates pass p's.
#[test]
fn a_fence_of_the_holder_never_confirms_it() {
    let c = cfg();
    let body = |state, instance: &str, at| NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let reads = NewestReads::new();
    reads.observe_at("b", &body(NodeState::Live, "i2", 49_000), Some(49_000), &c);
    let live_p = body(NodeState::Live, "p", 50_000);
    assert!(!reads.behind_at("b", &live_p, 49_500, Some(49_500), &c));
    let fenced_p = body(NodeState::Fenced, "p", 50_000);
    assert!(!reads.behind_at("b", &fenced_p, 49_600, Some(49_600), &c));
    let current = body(NodeState::Live, "i2", 50_001);
    assert!(!reads.behind_at("b", &current, 50_001, Some(50_001), &c));
    assert_eq!(reads.newest("b"), Some(current));
}

/// After an unpin to a stale body, the running instance takes the entry
/// back at its first current read dated after that body, whatever stale
/// reads come between (a replica stale one read in three): b runs as
/// i2, a never-held predecessor i0's `released` body is unpinned after
/// the window (the continuous-stale limit), then reads alternate
/// between i0's body and i2's current one.
#[test]
fn a_displaced_instance_takes_the_entry_back_at_its_first_current_read() {
    let c = cfg();
    let window = c.ttl_ms() + c.grace_ms();
    let body = |state, instance: &str, at| NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let i0 = body(NodeState::Released, "i0", 1_000);
    let reads = NewestReads::new();
    reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
    for at in (30_000..30_000 + window).step_by(5_000) {
        assert!(reads.behind("b", &i0, at, &c), "{at}");
    }
    assert!(!reads.behind("b", &i0, 30_000 + window, &c));
    assert!(!reads.behind("b", &i0, 46_000, &c));
    let current = body(NodeState::Live, "i2", 46_500);
    assert!(!reads.behind("b", &current, 46_500, &c));
    assert_eq!(reads.newest("b"), Some(current));
    assert!(reads.behind("b", &i0, 47_000, &c));
}

/// An instance an unpin displaced, dated ahead of the reader's clock, is
/// held back: b ran as k on a clock 50 s ahead, then as m; m's bodies,
/// read behind for the window, unpin it. A stale body of k, still dated
/// beyond the reader's clock plus the skew, is behind and never takes
/// the entry back by its date (nor does it start the run); once m is
/// read writing again with a date past k's, k is succeeded.
#[test]
fn a_displaced_body_dated_ahead_is_held_back() {
    let c = cfg();
    let window = c.ttl_ms() + c.grace_ms();
    let live = |instance: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let k = live("k", 100_000);
    let reads = NewestReads::new();
    reads.observe_at("b", &k, Some(50_000), &c);
    for at in (50_000..50_000 + window).step_by(5_000) {
        assert!(
            reads.behind_at("b", &live("m", at), at, Some(at), &c),
            "{at}"
        );
    }
    let at = 50_000 + window;
    let unpinned = live("m", at);
    assert!(!reads.behind_at("b", &unpinned, at, Some(at), &c));
    for at in [66_000, 67_000, 68_000] {
        assert!(reads.behind_at("b", &k, at, Some(at), &c), "{at}");
    }
    assert_eq!(reads.newest("b"), Some(unpinned));
    reads.observe_at("b", &live("m", 100_500), Some(100_500), &c);
    assert!(reads.behind_at("b", &k, 101_000, Some(101_000), &c));
    assert_eq!(reads.newest("b"), Some(live("m", 100_500)));
}

/// A created fence dated at or before one that a node's body replaced is
/// superseded too: b's lease was fenced over a missing object at 1 s,
/// that fence raised (or created again) at 3 s, then b started again as
/// i2. The fence of 1 s, served continuously for the window, stays
/// behind. Matched by exact date, only the fence of 3 s was superseded
/// and that of 1 s was unpinned, freeing i2's records.
#[test]
fn an_earlier_created_fence_than_one_replaced_is_superseded() {
    let c = cfg();
    let window = c.ttl_ms() + c.grace_ms();
    let fence = |at| NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: at,
    };
    let reads = NewestReads::new();
    reads.observe("b", &fence(1_000), &c);
    reads.observe("b", &fence(3_000), &c);
    reads.observe(
        "b",
        &NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i2".into()),
            written_at_ms: 20_000,
        },
        &c,
    );
    // i2 read writing again: the fences before it are succeeded.
    reads.observe(
        "b",
        &NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i2".into()),
            written_at_ms: 21_000,
        },
        &c,
    );
    for at in (30_000..=30_000 + window).step_by(5_000) {
        assert!(reads.behind("b", &fence(1_000), at, &c), "{at}");
    }
}

/// A body of an instance already succeeded is behind whatever its
/// date: b ran as i1, then as i2; i1's body dated after i2's (i1's clock
/// ran ahead, or was corrected back on i2) never becomes the newest
/// again, through a judging read or a heartbeat's, and confirms
/// nothing. With `UnpinsSuperseded` (the superseded instances ignored)
/// it replaces i2's at once.
#[test]
fn a_superseded_body_dated_later_stays_behind() {
    let c = cfg();
    let live = |instance: &str, at| NodeLeaseObject {
        state: NodeState::Live,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    let fenced_i1 = NodeLeaseObject {
        state: NodeState::Fenced,
        ..live("i1", 50_000)
    };
    for (fault, held) in [
        (ReadFault::None, true),
        (ReadFault::UnpinsSuperseded, false),
    ] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &live("i1", 1_000), &c);
        reads.observe("b", &live("i2", 20_000), &c);
        reads.observe("b", &live("i2", 21_000), &c);
        assert_eq!(reads.behind("b", &fenced_i1, 30_000, &c), held, "{fault:?}");
        reads.observe("b", &live("i1", 60_000), &c);
        assert_eq!(
            reads.newest("b") == Some(live("i2", 21_000)),
            held,
            "{fault:?}"
        );
    }
    // A superseded body read between behind reads of a successor's
    // older body confirms nothing: that run still unpins.
    let reads = NewestReads::new();
    reads.observe("b", &live("i1", 1_000), &c);
    reads.observe("b", &live("i2", 20_000), &c);
    reads.observe("b", &live("i2", 21_000), &c);
    let back = live("i2", 18_000);
    for at in (30_000..45_000).step_by(5_000) {
        assert!(reads.behind("b", &back, at, &c));
        reads.observe("b", &live("i1", 90_000), &c);
    }
    assert!(!reads.behind("b", &back, 45_000, &c));
    assert_eq!(reads.newest("b"), Some(back));
}

/// The unpin window opens only after a continuous run of behind reads
/// (seed 10239 of the stale-reads simulation, for any body): behind
/// reads more than ttl apart start it again each time, so stale reads
/// around outages with no reads never unpin the newest held, however
/// long ago the first was. A body not superseded (a created fence, no
/// instance) so the gap is what holds it; with `UnpinAcrossGap` (the
/// window counted from the first read) the first read past the window
/// unpins it. A
/// run with each read within ttl of the one before still unpins.
#[test]
fn behind_reads_across_a_gap_never_unpin() {
    let c = cfg();
    let (ttl, window) = (c.ttl_ms(), c.ttl_ms() + c.grace_ms());
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: 1_000,
    };
    let live = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i1".into()),
        written_at_ms: 100_000,
    };
    for fault in [ReadFault::None, ReadFault::UnpinAcrossGap] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &live, &c);
        let mut at = 200_000;
        assert!(reads.behind("b", &fence, at, &c));
        for _ in 0..10 {
            at += ttl + 1;
            let behind = reads.behind("b", &fence, at, &c);
            if fault == ReadFault::None {
                assert!(behind, "{at}: unpinned across a gap");
            } else if at - 200_000 >= window {
                assert!(!behind, "{at}: kept with the window counted across gaps");
                break;
            }
        }
        assert_eq!(
            reads.newest("b") == Some(live.clone()),
            fault == ReadFault::None,
            "{fault:?}"
        );
    }
    let reads = NewestReads::new();
    reads.observe("b", &live, &c);
    for at in (200_000..200_000 + window).step_by(usize::try_from(ttl).unwrap()) {
        assert!(reads.behind("b", &fence, at, &c), "{at}");
    }
    assert!(!reads.behind("b", &fence, 200_000 + window, &c));
    assert_eq!(reads.newest("b"), Some(fence));
}

/// A lease gone for the unpin window, every answer saying so, is kept
/// in the table: its node's predecessor bodies stay behind once a new
/// process of the id writes it again (seed 10077 of the stale-reads
/// simulation: b's i1 fenced, its lease deleted out of band, absent for
/// the window, b restarted as i2 and acquired, then i1's `live` body
/// served stale freed i2's record). No gone entry is ever dropped.
#[test]
fn a_lease_gone_for_the_window_is_kept() {
    let c = cfg();
    let window = c.ttl_ms() + c.grace_ms();
    let body = |state, instance: &str, at| NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: at,
    };
    for (fault, kept) in [(ReadFault::None, true), (ReadFault::GoneDropped, false)] {
        let reads = NewestReads::with_fault(fault);
        reads.observe("b", &body(NodeState::Fenced, "i1", 10_000), &c);
        reads.gone_at("b", 20_000, &c);
        reads.gone_at("b", 20_000 + window, &c);
        assert_eq!(reads.newest("b").is_some(), kept, "{fault:?}");
        // i1's earlier live body, served stale after b restarted.
        assert_eq!(
            reads.behind(
                "b",
                &body(NodeState::Live, "i1", 9_000),
                20_000 + window,
                &c
            ),
            kept,
            "{fault:?}"
        );
    }
    // The same body read again during the absence starts it again.
    let reads = NewestReads::new();
    reads.observe("keep", &body(NodeState::Released, "k", 10_000), &c);
    reads.listed(|n| n != "keep", 100_000, &c);
    reads.observe("keep", &body(NodeState::Released, "k", 10_000), &c);
    reads.listed(|n| n != "keep", 100_000 + window, &c);
    assert!(reads.newest("keep").is_some());
    // Remembering nothing, it drops nothing either.
    let off = NewestReads::off();
    off.gone_at("b", 0, &c);
    assert!(off.is_empty());
}

#[test]
fn only_crossings_exhaust_the_same_reads_without_reporting_a_stale_bucket() {
    use crate::lease::tests::{At, Mem, run};
    use std::sync::{Arc, Mutex};
    let mem = Mem::default();
    let t = std::cell::Cell::new(100_000);
    let held = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("i".into()),
        written_at_ms: 90_000,
    };
    let live = NodeLeaseObject {
        state: NodeState::Live,
        ..held.clone()
    };
    let older = NodeLeaseObject {
        written_at_ms: live.written_at_ms - 1,
        ..live.clone()
    };
    mem.overwrite("nodes/b", Some(&live.encode()));
    for old_reads in 0..=BEHIND_READS {
        if old_reads != 0 {
            *mem.serve_stale.borrow_mut() =
                Some(("nodes/b".into(), older.encode(), old_reads as u32));
        }
        let events = Arc::new(Mutex::new(Vec::new()));
        let seen = events.clone();
        let reads = NewestReads::new().with_report(move |e| seen.lock().unwrap().push(e.clone()));
        reads.observe("b", &held, &cfg());
        let owners =
            Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg()).with_reads(Arc::new(reads));
        assert!(matches!(run(owners.read_lease("b")), LeaseRead::Stale));
        assert_eq!(owners.reads().newest("b"), Some(held.clone()));
        let events = events.lock().unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, ReadEvent::Behind { .. }))
                .count(),
            BEHIND_READS
        );
        assert_eq!(
            events.contains(&ReadEvent::Exhausted { node: "b".into() }),
            old_reads != 0
        );
    }
}

/// A stale read of a predecessor's body never frees a record its
/// current instance holds, once this process has read that instance's
/// lease: b's i1 stopped cleanly long ago, b runs as i2 and holds the
/// actor, and the bucket serves i1's `released` body to a's next reads.
/// Read again, then refused as a stale read while it stays stale; held
/// by i2 once a read is current.
#[test]
fn a_stale_read_of_a_predecessor_frees_nothing() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(100_000);
    let old = NodeLeaseObject {
        state: NodeState::Released,
        instance: Some("i1".into()),
        written_at_ms: 1_000,
    }
    .encode();
    mem.overwrite("nodes/b", Some(&old));
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
    run(lb.start(Some(&v))).unwrap();
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(hold.generation, 1);
    let reads = std::sync::Arc::new(NewestReads::new());
    let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
    // a's heartbeat reads saw b live as i2.
    let current = NodeLeaseObject::decode(&run((&mem).get("nodes/b")).unwrap().unwrap().0).unwrap();
    reads.observe("b", &current, &cfg());
    // Stale on every read: refused, nothing written.
    *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), BEHIND_READS as u32));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::StaleRead { node: "b".into() })
    );
    assert_eq!(reads.behind_count(), BEHIND_READS as u64);
    // Stale once: read again, and the current body says b holds it.
    *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), 1));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::Held {
            node: "b".into(),
            instance: "i2".into()
        })
    );
    // Every read stale, with the exhausted read judged anyway: freed.
    let judging = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(
        std::sync::Arc::new(NewestReads::with_fault(ReadFault::ExhaustedJudged)),
    );
    judging.reads().observe("b", &current, &cfg());
    *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), BEHIND_READS as u32));
    assert_eq!(
        run(judging.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
        Ok(2),
        "judging an exhausted read takes the record b holds"
    );
    // Without the table (the rule before), one stale read frees it.
    let trusting = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg())
        .with_reads(std::sync::Arc::new(NewestReads::off()));
    *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), 1));
    assert_eq!(
        run(trusting.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
        Ok(3),
        "the unfixed rule takes the record a holds"
    );
}

/// The run of behind reads is timed on the table's monotonic clock, not
/// the reader's wall clock: a's wall clock jumps ahead 9 s twice
/// between judgements a moment apart, and the stale `released` body of
/// b's predecessor stays behind (the window has not run), so it frees
/// nothing. Timed on the wall clock, the jumps ran the window, and that
/// body, judged, freed the record b holds.
#[test]
fn a_wall_clock_jump_never_opens_the_unpin_window() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mem = Mem::default();
    let t = Cell::new(100_000);
    let old = NodeLeaseObject {
        state: NodeState::Released,
        instance: Some("i1".into()),
        written_at_ms: 1_000,
    }
    .encode();
    mem.overwrite("nodes/b", Some(&old));
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
    run(lb.start(Some(&v))).unwrap();
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    assert_eq!(
        run(b.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
        Ok(1)
    );
    let mono = std::sync::Arc::new(AtomicU64::new(7_000));
    let source = std::sync::Arc::clone(&mono);
    let reads = std::sync::Arc::new(
        NewestReads::new().with_monotonic(move || source.load(Ordering::Relaxed)),
    );
    let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
    let current = NodeLeaseObject::decode(&run((&mem).get("nodes/b")).unwrap().unwrap().0).unwrap();
    reads.observe("b", &current, &cfg());
    for jump in [0, 9_000, 9_000, 9_000] {
        t.set(t.get() + jump);
        mono.fetch_add(100, Ordering::Relaxed);
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), BEHIND_READS as u32));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::StaleRead { node: "b".into() }),
            "wall clock {}",
            t.get()
        );
    }
    assert_eq!(reads.newest("b"), Some(current));
}

/// An operator deleted b's lease while b ran as i1 on a clock ahead,
/// and `cluster fence` created a fence dated by a clock behind it, so
/// before i1's last `live` body. b then runs as i2 and holds the actor,
/// and the bucket serves i1's `live` body to a once more. The created
/// fence is newer than every body of a named instance dated less than
/// twice the skew after it, so i1's body is behind and frees nothing
/// (judged by date alone, the fence was behind and i1's body the
/// newest, and that stale read took the record i2 held).
#[test]
fn a_created_fence_is_newer_than_the_bodies_before_it() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(100_500);
    let i1 = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i1".into()),
        written_at_ms: 101_000,
    };
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: 100_000,
    };
    mem.overwrite("nodes/b", Some(&i1.encode()));
    mem.overwrite(
        "owners/x",
        Some(
            &OwnerRecord {
                holder: Some(("b".into(), "i1".into())),
                generation: 1,
                recorded: None,
            }
            .encode(),
        ),
    );
    let reads = std::sync::Arc::new(NewestReads::new());
    let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
    // a's heartbeat reads saw i1 live.
    reads.observe("b", &i1, &cfg());
    // Deleted, and the fence created: current, so judged (not yet free).
    mem.overwrite("nodes/b", Some(&fence.encode()));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::Held {
            node: "b".into(),
            instance: "i1".into()
        })
    );
    assert_eq!(reads.newest("b"), Some(fence.clone()));
    assert_eq!(reads.behind_count(), 0);
    // b starts as i2 at the earliest its start check allows (twice the
    // skew after the fence, on its clock), and takes the actor.
    t.set(102_000);
    let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lb.start(Some(&v))).unwrap();
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(hold.generation, 2);
    // i1's body served once more: behind the fence, read again, and the
    // current body says i2 holds the actor.
    t.set(102_100);
    *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), i1.encode(), 1));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::Held {
            node: "b".into(),
            instance: "i2".into()
        })
    );
    assert_eq!(reads.behind_count(), 1);
}

/// What the window leaves to a successor that starts soon after a
/// created fence (review of the window's first form, ttl plus grace):
/// a pins b's fence (100 s), and b starts as i2 without waiting for
/// the fence's date, as a node of 0.8.0 may when the fence lands near
/// the end of its start check (at 101 s, inside the window), or at the
/// earliest a node of this version starts (102 s). b takes the actor and
/// renews at 114 s. At 116 s, past the fence's ttl plus grace, a's
/// current read and then the fence served again both leave the record
/// to i2, either way. Under a window of ttl plus grace, the renewed body
/// was behind the fence and the fence then took the record.
#[test]
fn a_successor_soon_after_a_created_fence_keeps_its_record() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: 100_000,
    };
    for start in [101_000, 102_000] {
        let mem = Mem::default();
        let t = Cell::new(100_500);
        mem.overwrite("nodes/b", Some(&fence.encode()));
        let reads = std::sync::Arc::new(NewestReads::new());
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        reads.observe("b", &fence, &cfg());
        t.set(start);
        let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(Some(&v))).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(hold.generation, 1);
        t.set(114_000);
        run(lb.renew()).unwrap();
        t.set(116_000);
        assert!(lb.is_valid());
        let held = Err(AcquireError::Held {
            node: "b".into(),
            instance: "i2".into(),
        });
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            held,
            "start {start}: the current body"
        );
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), fence.encode(), 1));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            held,
            "start {start}: the fence served again"
        );
    }
}

/// The limit of the window in a cluster with nodes of 0.8.0 (ADR 0020,
/// amendment on lease reads): a node of 0.8.0 whose start check ends
/// right after a fence lands over its deleted lease may date its first
/// body inside the window (101 s for a fence at 100 s). A reader whose
/// last read of b is that body takes it for a stale read and keeps the
/// fence; once the fence's ttl plus grace has passed, the fence served
/// again frees the record b holds. A node of this version dates its
/// first body past the window (102 s), and the same reads leave the
/// record to b.
#[test]
fn a_start_inside_the_fence_window_is_not_closed() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: 100_000,
    };
    for (start, freed) in [(101_000, true), (102_000, false)] {
        let mem = Mem::default();
        let t = Cell::new(100_500);
        mem.overwrite("nodes/b", Some(&fence.encode()));
        let reads = std::sync::Arc::new(NewestReads::new());
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        reads.observe("b", &fence, &cfg());
        t.set(start);
        let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(Some(&v))).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        // a reads b's first body, and nothing of b after it.
        t.set(start + 100);
        let first = run((&mem).get("nodes/b")).unwrap().unwrap().0;
        let first = NodeLeaseObject::decode(&first).unwrap();
        assert_eq!(reads.behind("b", &first, t.get(), &cfg()), freed);
        // b renews; past the fence's ttl plus grace, the fence again.
        t.set(114_000);
        run(lb.renew()).unwrap();
        t.set(116_000);
        assert!(lb.is_valid());
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), fence.encode(), 1));
        let got = run(a.acquire("owners/x", || true, async || Ok(1)));
        if freed {
            assert_eq!(got.map(|h| h.generation), Ok(2), "the limit");
        } else {
            assert_eq!(
                got,
                Err(AcquireError::Held {
                    node: "b".into(),
                    instance: "i2".into()
                })
            );
        }
    }
}

/// A created fence that lands late (ADR 0020, amendment of
/// 2026-11-28): the operator's create, sent at 100 s, is still in
/// flight (a bucket retrying it after a 5xx) when b starts at 108 s over
/// no object and takes the actor. Then b's lease is deleted out of band,
/// and the create lands at 109 s: `If-None-Match: *` cannot tell that
/// absence from the one it was sent for. `operator_fence` dated it
/// ahead by as long as its create may take to land, so at 115.5 s,
/// while b's lease is valid until 116 s, it frees nothing; the record
/// is free once that date is ttl plus grace old.
#[test]
fn a_created_fence_landing_late_frees_nothing_early() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    // The body the operator's create carries, as sent at 100 s.
    let sent = Mem::default();
    let t = Cell::new(100_000);
    assert!(matches!(
        run(operator_fence(
            &&sent,
            &At(&t),
            "nodes/b",
            FenceCreate::by_client(CREATED_FENCE_AHEAD_MS)
        )),
        Ok(OperatorFence::Fenced { created: true, .. })
    ));
    let fence = run((&sent).get("nodes/b")).unwrap().unwrap().0;
    let mem = Mem::default();
    t.set(108_000);
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "ib", cfg());
    run(lb.start(None)).unwrap();
    let b = Owners::new(&mem, At(&t), "b", "ib", "nodes/", cfg());
    let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(hold.generation, 1);
    // Deleted out of band; the create lands at 109 s.
    t.set(109_000);
    mem.overwrite("nodes/b", None);
    mem.overwrite("nodes/b", Some(&fence));
    t.set(115_500);
    assert_eq!(lb.valid_until_ms(), Some(116_000));
    let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg());
    let held = Err(AcquireError::Held {
        node: "b".into(),
        instance: "ib".into(),
    });
    assert_eq!(run(a.acquire("owners/x", || true, async || Ok(1))), held);
    // Held until the fence's date is ttl plus grace old, free after.
    let free =
        NodeLeaseObject::decode(&fence).unwrap().written_at_ms + cfg().ttl_ms() + cfg().grace_ms();
    t.set(free);
    assert_eq!(run(a.acquire("owners/x", || true, async || Ok(1))), held);
    t.set(free + 1);
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
        Ok(2)
    );
}

/// Why a created fence's date is never moved back once it is dated
/// ahead (ADR 0020, amendment of 2026-11-28): a reads the fence dated
/// 140 s; were it then moved back to the bucket's time (101 s), b's
/// next process could start over it at 116.1 s and take the actor, and
/// a, served the first version again past 155 s, would free that
/// record while b's lease is valid. `raise_created_fence` only moves a
/// date forward.
#[test]
fn a_created_fence_is_never_moved_back() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(100_000);
    run(operator_fence(
        &&mem,
        &At(&t),
        "nodes/b",
        FenceCreate::by_client(CREATED_FENCE_AHEAD_MS),
    ))
    .unwrap();
    let ahead = run((&mem).get("nodes/b")).unwrap().unwrap().0;
    assert_eq!(
        NodeLeaseObject::decode(&ahead).unwrap().written_at_ms,
        140_000
    );
    assert_eq!(
        run(raise_created_fence(&&mem, "nodes/b", 101_000)),
        Ok(false)
    );
    let reads = std::sync::Arc::new(NewestReads::new());
    let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
    reads.observe("b", &NodeLeaseObject::decode(&ahead).unwrap(), &cfg());
    // Moved back by hand, as a settle to the bucket's time would.
    let back = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: None,
        written_at_ms: 101_000,
    };
    mem.overwrite("nodes/b", Some(&back.encode()));
    t.set(116_100);
    let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
    let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lb.start(Some(&v))).unwrap();
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
    t.set(150_000);
    run(lb.renew()).unwrap();
    t.set(155_100);
    assert!(lb.is_valid());
    *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), ahead, 1));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
        Ok(2),
        "moved back, the fence frees a running process's record"
    );
}

/// A bucket whose creates never answer (a client still retrying),
/// over `Mem` otherwise.
struct ParkedCreates<'a>(&'a crate::lease::tests::Mem);

impl Bucket for ParkedCreates<'_> {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.0.get(key).await
    }
    async fn create(&self, _key: &str, _body: Vec<u8>) -> Result<Version, BucketError> {
        std::future::pending().await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.0.replace(key, body, expected).await
    }
}

/// Only the create is bounded: a create still parked when its timer
/// fires is given up (`Unavailable`, the timer asked for the bound, and
/// nothing written after), while a fence over a live lease is not given
/// up by that timer.
#[test]
fn only_the_create_of_an_operator_fence_is_given_up() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(100_000);
    let asked = Cell::new(None);
    let create = FenceCreate::bounded(OPERATOR_FENCE_BOUND_MS, |ms| {
        asked.set(Some(ms));
        std::future::ready(())
    });
    assert_eq!(create.ahead_ms(), CREATED_FENCE_AHEAD_MS);
    let parked = ParkedCreates(&mem);
    assert!(matches!(
        run(operator_fence(&parked, &At(&t), "nodes/b", create)),
        Err(BucketError::Unavailable(_))
    ));
    assert_eq!(asked.get(), Some(OPERATOR_FENCE_BOUND_MS));
    assert_eq!(run((&mem).get("nodes/b")), Ok(None));
    // Over a live lease: fenced, though the same timer fires at once.
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(lease.start(None)).unwrap();
    let create = FenceCreate::bounded(OPERATOR_FENCE_BOUND_MS, |_| std::future::ready(()));
    assert_eq!(
        run(operator_fence(&parked, &At(&t), "nodes/a", create)),
        Ok(OperatorFence::Fenced {
            written_at_ms: 100_000,
            instance: Some("i1".into()),
            created: false
        })
    );
}

/// An operator's clock behind the bucket's is detected once the
/// fence's last-modified time is more than the skew (1 s) after the
/// clock that dated it (its date less the date ahead); the figure adds
/// the second of resolution, an upper bound. The bucket's time a fence
/// is raised to is its last-modified time plus a second and the skew.
#[test]
fn an_operator_clock_behind_is_detected_past_the_skew() {
    let c = cfg();
    let ahead = CREATED_FENCE_AHEAD_MS;
    assert_eq!(bucket_time_ms(100_000, &c), 102_000);
    // Read at the bucket's time: nothing.
    assert_eq!(
        operator_clock_behind_ms(102_000 + ahead, ahead, 100_000, &c),
        None
    );
    // Last modified 1 s after the clock read: within the skew.
    assert_eq!(
        operator_clock_behind_ms(99_000 + ahead, ahead, 100_000, &c),
        None
    );
    // 1.001 s and 18 s after: detected, up to a second more.
    assert_eq!(
        operator_clock_behind_ms(98_999 + ahead, ahead, 100_000, &c),
        Some(2_001)
    );
    assert_eq!(
        operator_clock_behind_ms(82_000 + ahead, ahead, 100_000, &c),
        Some(19_000)
    );
    // Ahead: nothing.
    assert_eq!(
        operator_clock_behind_ms(150_000 + ahead, ahead, 100_000, &c),
        None
    );
}

/// The create's timer ends at its bound by the monotonic sleep alone
/// when the wall clock keeps pace; after a suspend (the wall clock past
/// the bound, the sleep not), within one step of the resume; and a wall
/// clock stepped back does not make it later than the monotonic bound.
#[test]
fn a_create_is_given_up_by_the_wall_clock_after_a_suspend() {
    use crate::lease::tests::{At, run};
    use std::cell::Cell;
    let wall = Cell::new(100_000);
    let slept = Cell::new(0);
    // Each sleep advances the wall clock by `pace(step)`.
    let timer = |pace: &dyn Fn(u64) -> u64| {
        wall.set(100_000);
        slept.set(0);
        run(give_up_after(OPERATOR_FENCE_BOUND_MS, At(&wall), |step| {
            assert!(step <= GIVE_UP_STEP_MS);
            slept.set(slept.get() + step);
            wall.set(wall.get() + pace(step));
            std::future::ready(())
        }));
        (slept.get(), wall.get())
    };
    // In pace: the whole bound, by the sleep.
    assert_eq!(timer(&|s| s), (OPERATOR_FENCE_BOUND_MS, 110_000));
    // Suspended for a minute during the third step: it ends there.
    let n = Cell::new(0);
    let suspended = |s| {
        n.set(n.get() + 1);
        if n.get() == 3 { s + 60_000 } else { s }
    };
    assert_eq!(timer(&suspended), (3 * GIVE_UP_STEP_MS, 160_300));
    // The wall clock stands still (stepped back at each sleep): the
    // monotonic bound still ends it.
    assert_eq!(timer(&|_| 0).0, OPERATOR_FENCE_BOUND_MS);
}

/// b's clock steps back while it runs as i2, then b is fenced: the
/// fence keeps i2's last date, earlier than a live body a read before
/// the step. Dated before the body held, the fence cannot be told from
/// a stale read of an end that i2 wrote `live` after (ADR 0020,
/// amendment of 2026-11-30 (3)), so it is behind until behind reads ran
/// continuously for the unpin window (ttl plus grace); then it is
/// unpinned, judged, and the record b held frees, its date long past.
#[test]
fn a_fence_after_a_clock_step_back_frees_after_ttl_and_grace() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(50_000);
    let body = |state, at| NodeLeaseObject {
        state,
        instance: Some("i2".into()),
        written_at_ms: at,
    };
    mem.overwrite(
        "owners/x",
        Some(
            &OwnerRecord {
                holder: Some(("b".into(), "i2".into())),
                generation: 3,
                recorded: None,
            }
            .encode(),
        ),
    );
    // a's monotonic clock, kept with its wall clock here.
    let mono = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(50_000));
    let source = std::sync::Arc::clone(&mono);
    let reads = std::sync::Arc::new(
        NewestReads::new()
            .with_monotonic(move || source.load(std::sync::atomic::Ordering::Relaxed)),
    );
    let set = |at| {
        t.set(at);
        mono.store(at, std::sync::atomic::Ordering::Relaxed);
    };
    let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
    // a read b live as i2 at 50 s; b's clock then went back 20 s.
    reads.observe("b", &body(NodeState::Live, 50_000), &cfg());
    mem.overwrite("nodes/b", Some(&body(NodeState::Live, 30_000).encode()));
    set(52_000);
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::StaleRead { node: "b".into() }),
        "a live body of i2 dated before one read is not judged"
    );
    // Fenced over that body: it keeps 30 s. Behind for the window,
    // read every 5 s.
    mem.overwrite("nodes/b", Some(&body(NodeState::Fenced, 30_000).encode()));
    for at in [53_000, 58_000, 63_000] {
        set(at);
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::StaleRead { node: "b".into() }),
            "{at}"
        );
    }
    set(68_000);
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
        Ok(4)
    );
}

/// The read back after a failed acquisition write judges the rival's
/// lease as the acquisition does: a rival b as i3 took the record, a
/// read b live as i3, and the bucket serves b's earlier `live` body as
/// i2 once. Read again: the race is lost to i3 (`Held`). Judged as read
/// (the fault), the stale body frees i3's record and the acquire stays
/// unresolved instead.
#[test]
fn the_read_back_never_judges_a_stale_body() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(100_000);
    let live = |i: &str, at| {
        NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(i.into()),
            written_at_ms: at,
        }
        .encode()
    };
    let record = |holder: Option<(&str, &str)>, generation| {
        OwnerRecord {
            holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
            generation,
            recorded: None,
        }
        .encode()
    };
    mem.overwrite("nodes/b", Some(&live("i3", 99_000)));
    for (fault, want) in [
        (
            ReadFault::None,
            Err(AcquireError::Held {
                node: "b".into(),
                instance: "i3".into(),
            }),
        ),
        (
            ReadFault::ReadBackUnchecked,
            Err(AcquireError::Unresolved {
                generation: 5,
                before: Some(Box::new(OwnerRecord {
                    holder: None,
                    generation: 4,
                    recorded: None,
                })),
            }),
        ),
    ] {
        let reads = std::sync::Arc::new(NewestReads::with_fault(fault));
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        reads.observe(
            "b",
            &NodeLeaseObject::decode(&live("i3", 99_000)).unwrap(),
            &cfg(),
        );
        mem.overwrite("owners/r", Some(&record(None, 4)));
        *mem.steal_next.borrow_mut() = Some(("owners/r".into(), record(Some(("b", "i3")), 5)));
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), live("i2", 90_000), 1));
        assert_eq!(
            run(a.acquire("owners/r", || true, async || Ok(1))),
            want,
            "{fault:?}"
        );
    }
}

/// A version 2 record (ADR 0035) is read everywhere a version 1 record
/// is, but a node whose app has not enabled the format never writes
/// over one: acquisition (either path) refuses with a format mismatch,
/// and a release or a resolution over it writes nothing.
#[test]
fn a_version_2_record_is_read_but_never_written_over() {
    use crate::lease::tests::{At, Mem, run};
    use crate::recorded_head::{Completeness, Position, RecordedHead};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let mut lease = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
    run(lease.start(None)).unwrap();
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let recorded = RecordedHead {
        in_bucket: None,
        loss_accepted: None,
        head: Position::Known {
            generation: 4,
            txid: 9,
            checksum: 0xfeed,
        },
        set_at: 5,
        completeness: Completeness::Complete,
        idle_since_ms: None,
        witness: None,
        tail: None,
    };
    let released = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(recorded),
    };
    let read = |k: &str| run((&mem).get(k)).unwrap().unwrap();

    mem.overwrite("owners/x", Some(&released.encode()));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::FormatMismatch)
    );
    let (_, version) = read("owners/x");
    assert_eq!(
        run(a.acquire_unchanged("owners/x", |v| v == &version, || true)),
        Err(AcquireError::FormatMismatch)
    );
    assert_eq!(read("owners/x").0, released.encode());

    // Held by this very process in version 2 (which this binary never
    // writes): routing and the read helpers see it; a release or a
    // resolution never replaces it with version 1 bytes.
    let mine = OwnerRecord {
        holder: Some(("a".into(), "i1".into())),
        generation: 6,
        recorded: Some(RecordedHead {
            completeness: Completeness::LowerBound,
            ..recorded
        }),
    };
    mem.overwrite("owners/x", Some(&mine.encode()));
    let (_, version) = read("owners/x");
    assert_eq!(run(a.still_names_this("owners/x", 6)), Ok(true));
    assert_eq!(run(a.names_this_instance("owners/x")), Ok(true));
    let hold = Hold {
        key: "owners/x".into(),
        generation: 6,
        version,
        previous: None,
        died_at_ms: None,
        head: Default::default(),
    };
    let _ = hold;
    assert_eq!(
        run(a.resolve("owners/x", 6, None, false)),
        Released::Pending
    );
    assert_eq!(read("owners/x").0, mine.encode());

    // Another live node's version 2 record routes there.
    let theirs = OwnerRecord {
        holder: Some(("b".into(), "i2".into())),
        generation: 7,
        recorded: mine.recorded,
    };
    mem.overwrite("owners/x", Some(&theirs.encode()));
    assert_eq!(
        run(a.other_owner("owners/x", |n, i| n == "b" && i == "i2")),
        Ok(Some("b".into()))
    );
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::FormatMismatch)
    );
    // A migration tombstone is unreadable: never acquired.
    mem.overwrite("owners/x", Some(b"wasmkeep-owner moved\np2/\n"));
    assert_eq!(
        run(a.acquire("owners/x", || true, async || Ok(1))),
        Err(AcquireError::Corrupt)
    );
}

/// A version 2 record whose fields would not decode (a stamp above its
/// generation, here) is never written: refused, nothing sent.
#[test]
fn an_invalid_version_2_record_is_never_written() {
    use crate::lease::tests::{At, Mem, run};
    use crate::local_heads::Requirement;
    use crate::recorded_head::{Completeness, Position};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    a.set_recorded_head(true);
    let bad = Requirement {
        in_bucket: None,
        head: Position::Known {
            generation: 9,
            txid: 3,
            checksum: 1,
        },
        set_at: 99,
        completeness: Completeness::Complete,
    };
    let got = run(a.acquire_prepared(
        "owners/x",
        || true,
        async || Ok(1),
        |_, _| Ok(Some((bad, 1))),
    ));
    assert_eq!(got, Err(AcquireError::Corrupt));
    assert!(
        run((&mem).get("owners/x")).unwrap().is_none(),
        "nothing written"
    );
}

/// Review of S3 (M1): an idle origin is carried only from a released
/// record. A record held by a node that crashed after activating the
/// actor (verified, writes served) still carries the origin its own
/// acquisition took; the takeover must not carry it on, or a recently
/// active actor would be expired as idle.
#[test]
fn an_idle_origin_is_carried_only_from_a_released_record() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
    let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
    for o in [&a, &b] {
        o.set_recorded_head(true);
    }
    let idle = |k: &str| {
        OwnerRecord::decode(&run((&mem).get(k)).unwrap().unwrap().0)
            .unwrap()
            .recorded
            .and_then(|r| r.idle_since_ms)
    };
    // A refused expiry left the origin in a released record.
    let released = OwnerRecord {
        holder: None,
        generation: 3,
        recorded: Some(RecordedHead {
            idle_since_ms: Some(1_234),
            ..RecordedHead::UNKNOWN
        }),
    };
    mem.overwrite("owners/x", Some(&released.encode()));
    // B takes it (carried: the record was released), activates, and
    // crashes holding it.
    run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(idle("owners/x"), Some(1_234));
    let fenced = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("i2".into()),
        written_at_ms: 0,
    };
    mem.overwrite("nodes/b", Some(&fenced.encode()));
    t.set(100_000);
    // The takeover over B's held record carries no origin.
    let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
    assert_eq!(idle("owners/x"), None);
    assert_eq!(hold.head.idle_since_ms, None);
    assert_eq!(run(a.release(&hold)), Released::Released);
    assert_eq!(idle("owners/x"), None, "released without the stale origin");
}

/// The mark of `cluster forget` (ADR 0043): exactly its two lines, and
/// never read as a node lease, a heartbeat or a lost lease's unknown
/// object.
#[test]
fn a_forgotten_mark_is_exact_or_not_one() {
    let mark = encode_forgotten(1_700_000_000_123);
    assert_eq!(mark, b"wasmkeep-node-forgotten 1\n1700000000123\n");
    assert_eq!(forgotten(&mark), Some(1_700_000_000_123));
    assert_eq!(forgotten(&encode_forgotten(0)), Some(0));
    for other in [
        &b""[..],
        b"wasmkeep-node-forgotten 1\n",
        b"wasmkeep-node-forgotten 1\n\n",
        b"wasmkeep-node-forgotten 1\n12",
        b"wasmkeep-node-forgotten 1\n12\n\n",
        b"wasmkeep-node-forgotten 1\r\n12\r\n",
        b"wasmkeep-node-forgotten 1\n012\n",
        b"wasmkeep-node-forgotten 1\n+12\n",
        b"wasmkeep-node-forgotten 1\n12 \n",
        b"wasmkeep-node-forgotten 1\n12\nmore\n",
        b"wasmkeep-node-forgotten 2\n12\n",
        b"wasmkeep-node-forgotten 10\n12\n",
        b"wasmkeep-node 3\nreleased i1\n12\n",
        b"\xff\xfe",
    ] {
        assert_eq!(
            forgotten(other),
            None,
            "{:?}",
            String::from_utf8_lossy(other)
        );
    }
    // Not a lease, in any reader of one.
    assert_eq!(NodeLeaseObject::decode(&mark), None);
    assert_eq!(crate::membership::NodeInfo::decode(&mark), None);
    assert!(tail(&mark).is_empty());
    assert_eq!(LostCause::of(Some(&mark)), LostCause::Forgotten);
    // And a lease is not a mark.
    let released = NodeLeaseObject {
        state: NodeState::Released,
        instance: Some("i1".into()),
        written_at_ms: 12,
    };
    assert_eq!(forgotten(&released.encode()), None);
    assert_eq!(LostCause::of(Some(&released.encode())), LostCause::Released);
}

/// A node's lease writes are conditional, so none lands over the mark:
/// a first write conditioned on the released lease the start check
/// read fails once `cluster forget` replaced it, and says why. A fence
/// does not write over it either.
#[test]
fn a_node_never_writes_over_a_forgotten_mark() {
    use crate::lease::tests::{At, Mem, run};
    let mem = Mem::default();
    let t = std::cell::Cell::new(100_000);
    let mut old = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
    run(old.start(None)).unwrap();
    run(old.release()).unwrap();
    let (_, released) = run((&mem).get("nodes/a")).unwrap().unwrap();
    // `cluster forget` is half-way: the mark is written, not deleted.
    let mark = encode_forgotten(100_500);
    run((&mem).replace("nodes/a", mark.clone(), &released)).unwrap();
    let mut new = NodeLease::new(&mem, At(&t), "nodes/a", "i2", cfg());
    assert_eq!(
        run(new.start(Some(&released))),
        Err(NodeLeaseError::Lost(LostCause::Forgotten))
    );
    assert_eq!(
        run(new.start(None)),
        Err(NodeLeaseError::Lost(LostCause::Forgotten))
    );
    assert!(!new.is_valid());
    assert_eq!(
        run(operator_fence(
            &&mem,
            &At(&t),
            "nodes/a",
            FenceCreate::by_client(1_000)
        )),
        Ok(OperatorFence::Forgotten)
    );
    assert_eq!(
        run(fence(&&mem, &At(&t), &cfg(), "nodes/a", "i1", 100_000)),
        Fence::NotLive
    );
    assert_eq!(
        run(raise_created_fence(&&mem, "nodes/a", 999_000)),
        Ok(false)
    );
    assert_eq!(run((&mem).get("nodes/a")).unwrap().unwrap().0, mark);
    // Once the command deleted it, the node creates its lease.
    mem.overwrite("nodes/a", None);
    assert_eq!(run(new.start(None)), Ok(()));
    assert!(new.is_valid());
}

#[cfg(feature = "object-store")]
mod forget {
    use super::*;
    use crate::control::Keys as _;
    use crate::object_store::ObjectStoreBucket;

    fn bucket() -> ObjectStoreBucket {
        ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "wk",
        )
    }

    /// A timer that never ends: the delete is waited for.
    fn never() -> std::future::Pending<()> {
        std::future::pending()
    }

    /// A remover held between its read and its delete: the delete is
    /// sent only once `gate` opens.
    struct Held(ObjectStoreBucket, std::sync::Arc<tokio::sync::Notify>);

    impl Bucket for Held {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            self.0.get(key).await
        }
        async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
            self.0.create(key, body).await
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            self.0.replace(key, body, expected).await
        }
    }

    impl crate::control::Keys for Held {
        async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
            self.0.list_keys(prefix).await
        }
        async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
            self.0.put_empty(key).await
        }
        async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
            self.0.put_body(key, body).await
        }
        async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
            self.0.get_body(key).await
        }
        async fn delete(&self, key: &str) -> Result<(), BucketError> {
            self.1.notified().await;
            crate::control::Keys::delete(&self.0, key).await
        }
    }

    /// Two removers end one mark that stayed (ADR 0020, amendment of
    /// 2026-11-27). The first is held between its read of the mark and
    /// its delete; the second deletes it, and a node starting under
    /// that id creates its lease. The first one's deadline, taken
    /// before its read, has passed by the time it could send its
    /// delete: it sends nothing, and the node keeps its lease. A
    /// remover that reads after the node wrote, or finds another mark
    /// than the one it selected, deletes nothing.
    #[tokio::test]
    async fn a_held_remover_never_deletes_a_lease_written_after_the_mark() {
        let b = bucket();
        let mark = b.create("nodes/a", encode_forgotten(5)).await.unwrap();
        let gate = std::sync::Arc::new(tokio::sync::Notify::new());
        let held = Held(b.clone(), std::sync::Arc::clone(&gate));
        let (deadline, passed) = tokio::sync::oneshot::channel::<()>();
        let first = {
            let mark = mark.clone();
            tokio::spawn(async move {
                let give_up = async move {
                    let _ = passed.await;
                };
                forget_finish_mark(&held, "nodes/a", Some(&mark), give_up).await
            })
        };
        // The first remover has read the mark and waits to send.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            forget_finish_mark(&b, "nodes/a", Some(&mark), never()).await,
            Ok(Forgot::Removed)
        );
        let live = lease(NodeState::Live, "i2");
        b.create("nodes/a", live.clone()).await.unwrap();
        // Its deadline passes, and it could now send its delete.
        gate.notify_one();
        deadline.send(()).unwrap();
        assert_eq!(first.await.unwrap(), Ok(Forgot::Unfinished));
        assert_eq!(b.get("nodes/a").await.unwrap().unwrap().0, live);
        // A remover reading after the node wrote: nothing deleted.
        assert_eq!(
            forget_finish_mark(&b, "nodes/a", Some(&mark), never()).await,
            Ok(Forgot::Changed)
        );
        // Another mark than the one selected: nothing deleted.
        b.put_body("nodes/c", encode_forgotten(7)).await.unwrap();
        let (_, selected) = b.get("nodes/c").await.unwrap().unwrap();
        b.put_body("nodes/c", encode_forgotten(8)).await.unwrap();
        assert_eq!(
            forget_finish_mark(&b, "nodes/c", Some(&selected), never()).await,
            Ok(Forgot::Changed)
        );
        assert!(b.get("nodes/c").await.unwrap().is_some());
    }

    /// A bucket whose DELETE gets no answer: a client that keeps
    /// sending it again.
    struct NoDelete(ObjectStoreBucket);

    impl Bucket for NoDelete {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            self.0.get(key).await
        }
        async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
            self.0.create(key, body).await
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            self.0.replace(key, body, expected).await
        }
    }

    impl crate::control::Keys for NoDelete {
        async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
            self.0.list_keys(prefix).await
        }
        async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
            self.0.put_empty(key).await
        }
        async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
            self.0.put_body(key, body).await
        }
        async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
            self.0.get_body(key).await
        }
        async fn delete(&self, _key: &str) -> Result<(), BucketError> {
            std::future::pending().await
        }
    }

    /// The mark's delete is bounded: one that gets no answer before
    /// the timer ends is given up (no retry lands much later, on a
    /// lease a node created meanwhile), the mark stays, and the next
    /// run reads the key first. A timer that has already ended sends
    /// no request at all.
    #[tokio::test]
    async fn a_delete_of_the_mark_that_gets_no_answer_is_given_up() {
        let cfg = LeaseConfig::default_safe();
        let bound = forget_delete_bound_ms(&cfg);
        assert_eq!(bound, 10_000);
        assert!(bound < cfg.ttl_ms() + cfg.grace_ms());
        let b = NoDelete(bucket());
        let version =
            b.0.create("nodes/a", lease(NodeState::Released, "i1"))
                .await
                .unwrap();
        let ended = std::future::ready(());
        assert_eq!(
            forget_released(&b, "nodes/a", &version, 99, ended).await,
            Ok(Forgot::Unfinished)
        );
        let (body, _) = b.0.get("nodes/a").await.unwrap().unwrap();
        assert_eq!(forgotten(&body), Some(99));
        assert_eq!(
            forget_finish(&b, "nodes/a", std::future::ready(())).await,
            Ok(Forgot::Unfinished)
        );
        assert!(b.0.get("nodes/a").await.unwrap().is_some());
        // A deadline already passed sends nothing, even to a bucket
        // that answers; before it, removed.
        assert_eq!(
            forget_finish(&b.0, "nodes/a", std::future::ready(())).await,
            Ok(Forgot::Unfinished)
        );
        assert!(b.0.get("nodes/a").await.unwrap().is_some());
        assert_eq!(
            forget_finish(&b.0, "nodes/a", never()).await,
            Ok(Forgot::Removed)
        );
        assert_eq!(b.0.get("nodes/a").await, Ok(None));
    }

    fn lease(state: NodeState, instance: &str) -> Vec<u8> {
        NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: 12,
        }
        .encode_with(b"a\nhttp://a\n0.9.0\nacme/shop\n")
    }

    /// The removal is the mark, written only over the version that
    /// was checked, then the delete.
    #[tokio::test]
    async fn forget_removes_the_released_lease_it_checked() {
        let b = bucket();
        let version = b
            .create("nodes/a", lease(NodeState::Released, "i1"))
            .await
            .unwrap();
        assert_eq!(
            forget_released(&b, "nodes/a", &version, 99, never()).await,
            Ok(Forgot::Removed)
        );
        assert_eq!(b.get("nodes/a").await, Ok(None));
        // Again, over nothing: the condition fails, nothing is created.
        assert_eq!(
            forget_released(&b, "nodes/a", &version, 99, never()).await,
            Ok(Forgot::Changed)
        );
        assert_eq!(b.get("nodes/a").await, Ok(None));
    }

    /// A process that started under the id after the lease was
    /// checked wrote its own over it: the mark's condition fails, and
    /// its lease stays. Before the mark, the delete removed it.
    #[tokio::test]
    async fn forget_leaves_a_lease_written_since_it_was_checked() {
        let b = bucket();
        let checked = b
            .create("nodes/a", lease(NodeState::Released, "i1"))
            .await
            .unwrap();
        let live = lease(NodeState::Live, "i2");
        b.replace("nodes/a", live.clone(), &checked).await.unwrap();
        assert_eq!(
            forget_released(&b, "nodes/a", &checked, 99, never()).await,
            Ok(Forgot::Changed)
        );
        assert_eq!(b.get("nodes/a").await.unwrap().unwrap().0, live);
        // Nor does the end of an unfinished removal touch a lease.
        assert_eq!(
            forget_finish(&b, "nodes/a", never()).await,
            Ok(Forgot::Changed)
        );
        assert_eq!(b.get("nodes/a").await.unwrap().unwrap().0, live);
    }

    /// A run that wrote the mark and stopped there is ended by the
    /// next one.
    #[tokio::test]
    async fn forget_ends_a_removal_that_did_not_finish() {
        let b = bucket();
        assert_eq!(
            forget_finish(&b, "nodes/a", never()).await,
            Ok(Forgot::Changed)
        );
        b.put_body("nodes/a", encode_forgotten(99)).await.unwrap();
        assert_eq!(
            forget_finish(&b, "nodes/a", never()).await,
            Ok(Forgot::Removed)
        );
        assert_eq!(b.get("nodes/a").await, Ok(None));
    }
}

/// ADR 0046's second amendment, inside `Owners`. Fixtures: node
/// `b` is live as instance `i2`, so a record naming `b`/`old` is free
/// at once; `w` is a witness's node.
mod peers {
    use super::*;
    use crate::hold_cell::{self, Peers};
    use crate::lease::tests::{At, Mem, run};
    use crate::recorded_head::{Position, StoreId, Witness};
    use std::cell::Cell;
    use std::sync::Mutex;

    const STORE: StoreId = StoreId([7; 16]);

    fn witness() -> Witness {
        Witness {
            node: crate::recorded_head::NodeName::new("w").unwrap(),
            store: STORE,
        }
    }

    fn tail(generation: u64) -> Tail {
        Tail {
            node: crate::recorded_head::NodeName::new("w").unwrap(),
            store: STORE,
            generation,
        }
    }

    fn record(
        holder: Option<(&str, &str)>,
        generation: u64,
        witness: Option<Witness>,
        tail: Option<Tail>,
    ) -> OwnerRecord {
        OwnerRecord {
            holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
            generation,
            recorded: Some(RecordedHead {
                witness,
                tail,
                ..RecordedHead::UNKNOWN
            }),
        }
    }

    fn read(mem: &Mem) -> OwnerRecord {
        OwnerRecord::decode(&run(mem.get("owners/x")).unwrap().unwrap().0).unwrap()
    }

    fn bytes(mem: &Mem) -> Vec<u8> {
        run(mem.get("owners/x")).unwrap().unwrap().0
    }

    /// `a`, with the recorded head and the gate of version 3 open,
    /// beside a live `b` (instance `i2`).
    fn setup<'a>(mem: &'a Mem, t: &'a Cell<u64>) -> Owners<&'a Mem, At<'a>> {
        let mut lease = NodeLease::new(mem, At(t), "nodes/b", "i2", cfg());
        run(lease.start(None)).unwrap();
        let a = Owners::new(mem, At(t), "a", "i1", "nodes/", cfg());
        a.set_recorded_head(true);
        a.set_witness_format(true);
        a
    }

    /// Reads of the gate are not made one at a time. The answer to a question
    /// asked earlier, arriving later, does not replace the answer to a later
    /// one; and an answer stands from its question, not from its arrival.
    #[test]
    fn the_gate_keeps_the_answer_to_the_latest_question() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        // Asked at 2 000: every node announces `witness`. Slow to answer.
        // Asked at 3 000, answered at 4 000: one no longer does.
        t.set(4_000);
        assert!(a.witness_format_read(false, 3_000));
        t.set(5_000);
        assert!(!a.witness_format_read(true, 2_000), "an older answer kept");
        assert!(!a.witness_format(), "open again by an answer from before");
        // An answer that took 4 s stands for what is left of its 10 s.
        t.set(9_000);
        assert!(a.witness_format_read(true, 5_000));
        t.set(5_000 + WITNESS_FORMAT_TTL_MS - 1);
        assert!(a.witness_format());
        t.set(5_000 + WITNESS_FORMAT_TTL_MS);
        assert!(!a.witness_format(), "dated from its arrival");
    }

    /// A second write that names a witness needs the gate of version 3 open;
    /// any needs the recorded head.
    #[test]
    fn nothing_is_rewritten_while_the_gate_is_closed() {
        use crate::hold_cell::NoRewrite;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let cell = held(&a);
        let before = bytes(&mem);
        a.set_witness_format(false);
        let named = a.rewriting(&cell, || true, Some(other()));
        assert_eq!(named, Err(NoRewrite::Gate));
        a.set_recorded_head(false);
        a.set_witness_format(true);
        for to in [Some(other()), None] {
            assert_eq!(a.rewriting(&cell, || true, to), Err(NoRewrite::Gate));
        }
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::NotSent);
        assert_eq!(bytes(&mem), before);
        a.set_recorded_head(true);
        a.rewriting(&cell, || true, Some(other())).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
    }

    #[test]
    fn acquiring_turns_a_held_witness_into_a_tail_and_copies_a_tail() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        // Rule 1: a held record that names a witness, freed.
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("b", "old")), 4, Some(witness()), None).encode()),
        );
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(hold.generation, 5);
        assert_eq!(hold.previous.as_deref(), Some("b"));
        assert_eq!(read(&mem).tail(), Some(&tail(4)));
        assert_eq!(read(&mem).witness(), None);
        assert_eq!(hold.head.peers.tail, Some(tail(4)));
        assert_eq!(hold.head.peers.witness, None);
        assert!(!hold.head.peers.tail_resolved);
        // The taker stops before resolving, twice: each acquisition
        // copies the tail unchanged, generation included.
        for (holder, generation) in [(("b", "old"), 6), (("a", "i1"), 7)] {
            let before = read(&mem);
            mem.overwrite(
                "owners/x",
                Some(
                    &OwnerRecord {
                        holder: Some((holder.0.into(), holder.1.into())),
                        ..before
                    }
                    .encode(),
                ),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(hold.generation, generation);
            assert_eq!(read(&mem).tail(), Some(&tail(4)));
            assert_eq!(hold.head.peers.tail, Some(tail(4)));
        }
        // A released record that keeps a tail: copied too.
        mem.overwrite(
            "owners/x",
            Some(&record(None, 9, None, Some(tail(9))).encode()),
        );
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(read(&mem).tail(), Some(&tail(9)));
        assert_eq!(hold.head.peers.tail, Some(tail(9)));
    }

    fn named(a: &Owners<&Mem, At<'_>>, naming: Naming) -> Result<Hold, AcquireError> {
        run(a.acquire_naming("owners/x", || true, async || Ok(1), |_, _| Ok(None), naming))
    }

    /// The gate as last read stands for [`WITNESS_FORMAT_TTL_MS`]: past
    /// it, a release that must keep a pointer stays pending and an
    /// acquisition that must carry one is refused, until the gate is
    /// read again. An "open" never goes stale without bound.
    #[test]
    fn the_gate_read_open_goes_stale() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        assert!(a.witness_format());
        mem.overwrite(
            "owners/x",
            Some(&record(None, 9, None, Some(tail(9))).encode()),
        );
        t.set(1_000 + WITNESS_FORMAT_TTL_MS - 1);
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        t.set(1_000 + WITNESS_FORMAT_TTL_MS);
        assert!(!a.witness_format(), "stale");
        let before = bytes(&mem);
        assert_eq!(run(a.release(&hold)), Released::Pending);
        assert_eq!(bytes(&mem), before, "nothing written on a stale read");
        a.set_witness_format(true);
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert_eq!(read(&mem).tail(), Some(&tail(9)));
        t.set(t.get() + WITNESS_FORMAT_TTL_MS);
        assert!(matches!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::WitnessFormat)
        ));
    }

    /// A hold acquired naming a witness starts drained: ended before
    /// anything is acknowledged there (its restore failed), its release
    /// names neither field.
    #[test]
    fn a_hold_naming_a_witness_starts_drained() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let hold = named(
            &a,
            Naming {
                witness: Some(witness()),
                drained_own: None,
            },
        )
        .unwrap();
        assert!(hold.head.peers.drained);
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert!(!read(&mem).carries());
    }

    /// Section 3.2 and rule 4: an acquisition whose new record carries
    /// no tail names the witness chosen for it, in version 3, while
    /// the gate is open; beside a tail, with the gate closed or for
    /// this very node, it names none.
    #[test]
    fn an_acquisition_names_its_witness_only_beside_no_tail() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let naming = Naming {
            witness: Some(witness()),
            drained_own: None,
        };
        // An actor's first record.
        let hold = named(&a, naming).unwrap();
        assert_eq!(hold.head.peers.witness, Some(witness()));
        assert_eq!(read(&mem).witness(), Some(&witness()));
        assert!(bytes(&mem).starts_with(OWNER_HEADER_V3.as_bytes()));
        // Released drained: neither field, and the next names it again.
        let mut ended = hold;
        ended.head.peers.drained = true;
        assert_eq!(run(a.release(&ended)), Released::Released);
        assert!(!read(&mem).carries());
        let hold = named(&a, naming).unwrap();
        assert_eq!(read(&mem).witness(), Some(&witness()));
        // A freed held record with no pointer names one too.
        drop(hold);
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("b", "old")), 9, None, None).encode()),
        );
        assert_eq!(
            named(&a, naming).unwrap().head.peers.witness,
            Some(witness())
        );
        // Beside a tail: none (rule 4).
        mem.overwrite(
            "owners/x",
            Some(&record(None, 12, None, Some(tail(11))).encode()),
        );
        let hold = named(&a, naming).unwrap();
        assert_eq!(hold.head.peers.witness, None);
        assert_eq!(hold.head.peers.tail, Some(tail(11)));
        assert_eq!(read(&mem).witness(), None);
        // The gate closed: a strict tenure, in version 2.
        mem.overwrite("owners/x", Some(&record(None, 20, None, None).encode()));
        a.set_witness_format(false);
        let hold = named(&a, naming).unwrap();
        assert_eq!(hold.head.peers.witness, None);
        assert!(bytes(&mem).starts_with(OWNER_HEADER_V2.as_bytes()));
        a.set_witness_format(true);
        // This node as its own witness: none.
        mem.overwrite("owners/x", Some(&record(None, 30, None, None).encode()));
        let own = Naming {
            witness: Some(Witness {
                node: crate::recorded_head::NodeName::new("a").unwrap(),
                store: STORE,
            }),
            drained_own: None,
        };
        assert_eq!(named(&a, own).unwrap().head.peers.witness, None);
        // An idle expiry names none.
        mem.overwrite("owners/x", Some(&record(None, 40, None, None).encode()));
        let v = run((&mem).get("owners/x")).unwrap().unwrap().1;
        let hold = run(a.acquire_unchanged("owners/x", |x| x == &v, || true)).unwrap();
        assert_eq!(hold.head.peers.witness, None);
    }

    /// A parked hold of this process that ended drained: a record that
    /// still names this very process at exactly its generation gives no
    /// tail, and the wake names a witness again. Any other record
    /// follows rule 1.
    #[test]
    fn a_drained_parked_hold_wakes_with_a_witness() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let wake = |g| Naming {
            witness: Some(witness()),
            drained_own: Some(g),
        };
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("a", "i1")), 6, Some(witness()), None).encode()),
        );
        let hold = named(&a, wake(6)).unwrap();
        assert_eq!(hold.head.peers.tail, None);
        assert_eq!(hold.head.peers.witness, Some(witness()));
        assert_eq!(read(&mem).generation, 7);
        // Another generation, another instance, or a tail there: rule 1.
        for (holder, g, w, tl, at) in [
            (("a", "i1"), 8, Some(witness()), None, 7),
            (("b", "old"), 8, Some(witness()), None, 8),
            (("a", "i1"), 8, None, Some(tail(5)), 8),
        ] {
            mem.overwrite("owners/x", Some(&record(Some(holder), g, w, tl).encode()));
            let hold = named(&a, wake(at)).unwrap();
            assert!(hold.head.peers.tail.is_some(), "{holder:?} {g} {at}");
            assert_eq!(hold.head.peers.witness, None);
        }
    }

    /// Rule 5's last sentence: this very process acquiring a record
    /// that names it and a witness follows rule 1.
    #[test]
    fn the_same_process_acquiring_again_follows_rule_1() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("a", "i1")), 4, Some(witness()), None).encode()),
        );
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(hold.previous, None);
        assert_eq!(read(&mem).tail(), Some(&tail(4)));
    }

    /// Rule 7: a record that must carry a pointer is written in
    /// version 3 or not at all.
    #[test]
    fn a_pointer_is_never_dropped_by_a_closed_gate() {
        for held in [false, true] {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let r = if held {
                record(Some(("b", "old")), 4, Some(witness()), None)
            } else {
                record(None, 4, None, Some(tail(3)))
            };
            mem.overwrite("owners/x", Some(&r.encode()));
            a.set_witness_format(false);
            assert_eq!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                Err(AcquireError::WitnessFormat)
            );
            a.set_recorded_head(false);
            assert_eq!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                Err(AcquireError::FormatMismatch)
            );
            assert_eq!(bytes(&mem), r.encode(), "nothing written");
        }
    }

    /// An idle expiry never takes a record that points at a witness.
    #[test]
    fn an_expiry_never_takes_a_record_with_a_pointer() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let r = record(None, 4, None, Some(tail(4)));
        mem.overwrite("owners/x", Some(&r.encode()));
        let (_, version) = run((&mem).get("owners/x")).unwrap().unwrap();
        assert_eq!(
            run(a.acquire_unchanged("owners/x", |v| v == &version, || true)),
            Err(AcquireError::Changed)
        );
        assert_eq!(bytes(&mem), r.encode());
    }

    /// Rules 3 and 5 on release.
    #[test]
    fn a_release_keeps_a_pointer_until_the_hold_says_otherwise() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        // A tail, unresolved: kept.
        mem.overwrite(
            "owners/x",
            Some(&record(None, 4, None, Some(tail(3))).encode()),
        );
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert_eq!(read(&mem).tail(), Some(&tail(3)));
        assert_eq!(read(&mem).holder, None);
        // Resolved: dropped, and the record is version 2 again.
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let cell = Mutex::new(Some(hold));
        hold_cell::resolved(&cell, || true).unwrap();
        let hold = hold_cell::end(&cell).unwrap();
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert!(bytes(&mem).starts_with(b"wasmkeep-owner 2\n"));
        assert!(!read(&mem).carries());
        // Resolution refused on an invalid lease: kept.
        mem.overwrite(
            "owners/x",
            Some(&record(None, 9, None, Some(tail(8))).encode()),
        );
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let cell = Mutex::new(Some(hold));
        assert_eq!(hold_cell::resolved(&cell, || false), Err(hold_cell::Late));
        let hold = hold_cell::end(&cell).unwrap();
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert_eq!(read(&mem).tail(), Some(&tail(8)));

        // A tenure with a witness (named here by hand: nothing picks
        // one yet), its backlog
        // not drained: the release turns it into a tail at its own
        // generation; drained, neither field.
        for drained in [false, true] {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("a", "i1")), 6, Some(witness()), None).encode()),
            );
            let (_, version) = run((&mem).get("owners/x")).unwrap().unwrap();
            let hold = Hold {
                key: "owners/x".into(),
                generation: 6,
                version,
                previous: None,
                died_at_ms: None,
                head: HoldHead {
                    recorded: true,
                    peers: Peers {
                        witness: Some(witness()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
            let cell = Mutex::new(Some(hold));
            if drained {
                hold_cell::drained(&cell).unwrap();
            }
            let hold = hold_cell::end(&cell).unwrap();
            // The gate closed meanwhile: not written in version 2.
            if !drained {
                a.set_witness_format(false);
                assert_eq!(run(a.release(&hold)), Released::Pending);
                assert_eq!(read(&mem).holder.map(|h| h.0).as_deref(), Some("a"));
                a.set_witness_format(true);
            }
            assert_eq!(run(a.release(&hold)), Released::Released);
            let after = read(&mem);
            assert_eq!(after.holder, None);
            assert_eq!(after.witness(), None);
            assert_eq!(after.tail().copied(), (!drained).then(|| tail(6)));
        }
    }

    /// A hold that would keep both a tail and a witness (which rule 4
    /// forbids) writes nothing.
    #[test]
    fn a_release_that_would_need_a_list_is_never_written() {
        let peers = Peers {
            witness: Some(witness()),
            tail: Some(tail(3)),
            ..Default::default()
        };
        assert_eq!(peers.released_tail(5), Err(hold_cell::BothKept));
        let resolved = Peers {
            tail_resolved: true,
            ..peers
        };
        assert_eq!(resolved.released_tail(5), Ok(Some(tail(5))));
        let drained = Peers {
            drained: true,
            ..peers
        };
        assert_eq!(drained.released_tail(5), Ok(Some(tail(3))));
        assert_eq!(Peers::default().released_tail(5), Ok(None));
    }

    /// The resolver of an unresolved acquire whose write landed keeps
    /// the tail its bytes carried.
    #[test]
    fn a_resolution_keeps_the_tail_of_the_landed_attempt() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("a", "i1")), 5, None, Some(tail(4))).encode()),
        );
        assert_eq!(
            run(a.resolve("owners/x", 5, None, false)),
            Released::Released
        );
        let after = read(&mem);
        assert_eq!(after.holder, None);
        assert_eq!(after.tail(), Some(&tail(4)));
        // Its witness is kept as a tail at its generation: a hold at
        // that generation may have acknowledged on it.
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("a", "i1")), 7, Some(witness()), None).encode()),
        );
        assert_eq!(
            run(a.resolve("owners/x", 7, None, false)),
            Released::Released
        );
        assert_eq!(read(&mem).tail(), Some(&tail(7)));
        assert_eq!(read(&mem).witness(), None);
        // The gate closed: nothing written.
        mem.overwrite(
            "owners/x",
            Some(&record(Some(("a", "i1")), 9, None, Some(tail(4))).encode()),
        );
        a.set_witness_format(false);
        assert_eq!(
            run(a.resolve("owners/x", 9, None, false)),
            Released::Pending
        );
        assert_eq!(read(&mem).generation, 9);
        assert!(read(&mem).holder.is_some());
    }

    /// Opening the gate changes no byte where no pointer is involved:
    /// version 1 and version 2 records are written exactly as before.
    #[test]
    fn records_without_a_pointer_keep_their_bytes() {
        for (head, witness_format) in [(false, false), (false, true), (true, false), (true, true)] {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            a.set_recorded_head(head);
            a.set_witness_format(witness_format);
            let hold = run(a.acquire("owners/x", || true, async || Ok(3))).unwrap();
            let acquired: &[u8] = if head {
                b"wasmkeep-owner 2\na i1\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
            } else {
                b"wasmkeep-owner 1\na i1\n3\n"
            };
            assert_eq!(bytes(&mem), acquired);
            assert_eq!(run(a.release(&hold)), Released::Released);
            let released: &[u8] = if head {
                b"wasmkeep-owner 2\n- -\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
            } else {
                b"wasmkeep-owner 1\n- -\n3\n"
            };
            assert_eq!(bytes(&mem), released);
            // And over a version 1 or 2 record named by a stopped node.
            mem.overwrite(
                "owners/x",
                Some(if head {
                    b"wasmkeep-owner 2\nb old\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
                } else {
                    b"wasmkeep-owner 1\nb old\n3\n"
                }),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            let taken: &[u8] = if head {
                b"wasmkeep-owner 2\na i1\n4\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
            } else {
                b"wasmkeep-owner 1\na i1\n4\n"
            };
            assert_eq!(bytes(&mem), taken);
            assert_eq!(
                hold.head.peers,
                Peers {
                    named: hold_cell::Named::acquired(None, None, head),
                    ..Peers::default()
                }
            );
        }
    }

    #[test]
    fn the_acquired_tail_follows_rule_1() {
        assert_eq!(acquired_tail(None), None);
        let held_witness = record(Some(("b", "i")), 4, Some(witness()), None);
        assert_eq!(acquired_tail(Some(&held_witness)), Some(tail(4)));
        let held_tail = record(Some(("b", "i")), 4, None, Some(tail(2)));
        assert_eq!(acquired_tail(Some(&held_tail)), Some(tail(2)));
        let released_tail = record(None, 4, None, Some(tail(4)));
        assert_eq!(acquired_tail(Some(&released_tail)), Some(tail(4)));
        let plain = record(Some(("b", "i")), 4, None, None);
        assert_eq!(acquired_tail(Some(&plain)), None);
    }

    fn other() -> Witness {
        Witness {
            node: crate::recorded_head::NodeName::new("v").unwrap(),
            store: StoreId([9; 16]),
        }
    }

    /// A verified hold of `a` naming [`witness`], in its cell.
    fn held(a: &Owners<&Mem, At<'_>>) -> Mutex<Option<Hold>> {
        let hold = named(
            a,
            Naming {
                witness: Some(witness()),
                drained_own: None,
            },
        )
        .unwrap();
        let cell = Mutex::new(Some(hold));
        hold_cell::verify(&cell, || true, Position::Empty).unwrap();
        cell
    }

    fn version(mem: &Mem) -> Version {
        run(mem.get("owners/x")).unwrap().unwrap().1
    }

    /// The holder's second write is one conditional write on the
    /// hold's own version, at its generation: a reader of the record
    /// of before fails its condition once it landed, and it fails its
    /// own once another holder's write landed.
    #[test]
    fn a_rewrite_is_conditional_on_the_holds_version() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let cell = held(&a);
        let (before, generation) = (version(&mem), read(&mem).generation);
        a.rewriting(&cell, || true, Some(other())).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        let after = read(&mem);
        assert_eq!(after.generation, generation);
        assert_eq!(after.witness(), Some(&other()));
        assert_eq!(after.tail(), None);
        {
            let guard = cell.lock().unwrap();
            let hold = guard.as_ref().unwrap();
            assert_eq!(hold.version, version(&mem));
            assert_eq!(hold.head.peers.witness, Some(other()));
            assert!(hold.head.peers.drained && hold.head.peers.rewrite.is_none());
        }
        // A takeover decided on the record of before: its write fails.
        let taken = record(
            Some(("b", "i2")),
            generation + 1,
            None,
            Some(tail(generation)),
        );
        assert_eq!(
            run((&mem).replace("owners/x", taken.encode(), &before)),
            Err(BucketError::Conflict)
        );
        // Another holder's record landed first: the rewrite fails its
        // condition, and the hold is over.
        a.rewriting(&cell, || true, None).unwrap();
        mem.overwrite("owners/x", Some(&taken.encode()));
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Superseded);
        assert_eq!(read(&mem), taken);
    }

    /// A tenure names each store at most once and "no witness" at
    /// most once, the record it acquired with included: no record of
    /// one tenure is written twice.
    #[test]
    fn a_tenure_never_writes_a_record_twice() {
        use crate::hold_cell::NoRewrite;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let cell = held(&a);
        assert_eq!(
            a.rewriting(&cell, || true, Some(witness())),
            Err(NoRewrite::Same)
        );
        a.rewriting(&cell, || true, Some(other())).unwrap();
        // One attempt at a time.
        assert_eq!(
            a.rewriting(&cell, || true, None),
            Err(NoRewrite::Unresolved)
        );
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        // Back to the store it acquired with: never.
        assert_eq!(
            a.rewriting(&cell, || true, Some(witness())),
            Err(NoRewrite::Spent)
        );
        a.rewriting(&cell, || true, None).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        assert!(!read(&mem).carries());
        for again in [Some(witness()), Some(other())] {
            assert_eq!(a.rewriting(&cell, || true, again), Err(NoRewrite::Spent));
        }
        assert_eq!(a.rewriting(&cell, || true, None), Err(NoRewrite::Same));
        // An attempt nothing was sent for is forgotten, pointer and all:
        // the store it would have named may be named later.
        let third = Witness {
            node: crate::recorded_head::NodeName::new("u").unwrap(),
            store: StoreId([5; 16]),
        };
        a.rewriting(&cell, || true, Some(third)).unwrap();
        assert!(hold_cell::rewrite_dropped(&cell));
        a.rewriting(&cell, || true, Some(third)).unwrap();
        // Once sent, it is not: the record may be it.
        assert_eq!(run(a.rewrite(&cell, || false)), Rewritten::NotSent);
        assert!(hold_cell::rewrite_dropped(&cell));
        a.rewriting(&cell, || true, Some(third)).unwrap();
        hold_cell::rewrite_sending(&cell, || true).unwrap();
        assert!(!hold_cell::rewrite_dropped(&cell));
        // A node never names itself, and names nothing with the gate
        // closed.
        let cell = held_again(&a, &mem);
        let own = Witness {
            node: crate::recorded_head::NodeName::new("a").unwrap(),
            store: StoreId([4; 16]),
        };
        assert_eq!(a.rewriting(&cell, || true, Some(own)), Err(NoRewrite::Gate));
        a.set_witness_format(false);
        assert_eq!(
            a.rewriting(&cell, || true, Some(other())),
            Err(NoRewrite::Gate)
        );
        a.rewriting(&cell, || true, None).unwrap();
    }

    /// The record freed (as if its holder's process was replaced) and
    /// acquired again by `a`, naming [`witness`].
    fn held_again(a: &Owners<&Mem, At<'_>>, mem: &Mem) -> Mutex<Option<Hold>> {
        let generation = read(mem).generation;
        mem.overwrite(
            "owners/x",
            Some(&record(None, generation, None, None).encode()),
        );
        held(a)
    }

    /// The rewritten record carries the tenure's acknowledged head, as
    /// a lower bound set at the tenure's generation: the store it
    /// leaves was the only other one to know how far the tenure got.
    #[test]
    fn a_rewrite_records_the_acknowledged_head() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let cell = held(&a);
        let generation = read(&mem).generation;
        let head = Position::Known {
            generation,
            txid: 5,
            checksum: 35,
        };
        hold_cell::acknowledge(&cell, || true, Some(head)).unwrap();
        let attempt = a.rewriting(&cell, || true, Some(other())).unwrap();
        assert_eq!(attempt.head, head);
        // Acknowledged at the bucket since: the attempt is unchanged,
        // and so are the bytes sent.
        let later = Position::Known {
            generation,
            txid: 6,
            checksum: 42,
        };
        hold_cell::acknowledge(&cell, || true, Some(later)).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        let recorded = read(&mem).recorded.unwrap();
        assert_eq!(recorded.head, head);
        assert_eq!(recorded.set_at, generation);
        assert_eq!(
            recorded.completeness,
            crate::recorded_head::Completeness::LowerBound
        );
        // A takeover inherits it.
        let record = read(&mem);
        assert_eq!(
            Requirement::of_record(&record),
            Some(Requirement {
                in_bucket: None,
                head,
                set_at: generation,
                completeness: crate::recorded_head::Completeness::LowerBound,
            })
        );
        // An unverified hold has no head to record.
        let cell = Mutex::new(hold_cell::end(&cell).map(|mut hold| {
            hold.head.acknowledged = None;
            hold
        }));
        assert_eq!(
            a.rewriting(&cell, || true, None),
            Err(crate::hold_cell::NoRewrite::NotReady)
        );
    }

    /// ADR 0068, section 3: the anchor is one second write to no witness, with the head as
    /// verified and the hold's own generation as the stamp, also over a record that names
    /// none already. It is the one of its tenure, so no record of the tenure is written
    /// twice; a witness is named after it as before.
    #[test]
    fn a_hold_is_anchored_once_and_never_writes_a_record_twice() {
        use crate::hold_cell::NoRewrite;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let head = Position::Known {
            generation: 1,
            txid: 2,
            checksum: 7,
        };
        let acquire = || run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let first = acquire();
        assert!(first.head.first_record && !first.head.anchored);
        assert_eq!(run(a.release(&first)), Released::Released);
        let second = acquire();
        assert!(!second.head.first_record, "over the record of the first");
        let generation = second.generation;
        let cell = Mutex::new(Some(second));
        let anchored = || cell.lock().unwrap().as_ref().unwrap().head.anchored;
        assert_eq!(a.anchoring(&cell, || true), Err(NoRewrite::NotReady));
        hold_cell::verify(&cell, || true, head).unwrap();
        assert_eq!(a.anchoring(&cell, || false), Err(NoRewrite::Late));
        let mut written = vec![bytes(&mem)];
        assert_eq!(a.anchoring(&cell, || true).unwrap().head, head);
        assert_eq!(a.anchoring(&cell, || true), Err(NoRewrite::Unresolved));
        assert!(!anchored(), "only once it is known to have landed");
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        assert!(anchored());
        written.push(bytes(&mem));
        let recorded = read(&mem).recorded.unwrap();
        assert_eq!((recorded.head, recorded.set_at), (head, generation));
        assert_eq!((recorded.witness, recorded.tail), (None, None));
        assert_eq!(a.anchoring(&cell, || true), Err(NoRewrite::Spent));
        a.rewriting(&cell, || true, Some(other())).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        written.push(bytes(&mem));
        assert_eq!(a.rewriting(&cell, || true, None), Err(NoRewrite::Spent));
        let distinct: std::collections::BTreeSet<_> = written.iter().collect();
        assert_eq!(distinct.len(), written.len());
        // Naming a witness first anchors the hold too.
        let ended = hold_cell::end(&cell).unwrap();
        assert_eq!(run(a.release(&ended)), Released::Released);
        let cell = Mutex::new(Some(acquire()));
        hold_cell::verify(&cell, || true, head).unwrap();
        a.rewriting(&cell, || true, Some(other())).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        assert!(cell.lock().unwrap().as_ref().unwrap().head.anchored);
        // One that carries a tail: once that is resolved, and the tail goes.
        mem.overwrite(
            "owners/x",
            Some(&record(None, 9, None, Some(tail(9))).encode()),
        );
        let cell = Mutex::new(Some(acquire()));
        hold_cell::verify(&cell, || true, head).unwrap();
        assert_eq!(a.anchoring(&cell, || true), Err(NoRewrite::NotReady));
        hold_cell::resolved(&cell, || true).unwrap();
        a.anchoring(&cell, || true).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        assert_eq!(read(&mem).tail(), None);
        assert_eq!(read(&mem).recorded.unwrap().set_at, 10);
    }

    /// The anchor of a hold that names a witness goes on naming it, whatever is acknowledged
    /// there meanwhile: the next hold finds it (ADR 0046, rule 1).
    #[test]
    fn an_anchor_keeps_the_witness_of_its_hold() {
        use crate::hold_cell::NoRewrite;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let head = |txid| Position::Known {
            generation: 1,
            txid,
            checksum: 7,
        };
        let cell = held(&a);
        let generation = read(&mem).generation;
        let bytes = read(&mem).encode();
        hold_cell::verify(&cell, || true, head(2)).unwrap();
        // The record names a witness already: no gate has to be open for one that still does.
        a.set_witness_format(false);
        a.anchoring(&cell, || true).unwrap();
        // Acknowledged there while the record is on its way.
        hold_cell::acknowledge_on_witness(&cell, || true, Some(head(3))).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        a.set_witness_format(true);
        let anchored = read(&mem);
        assert_ne!(anchored.encode(), bytes);
        assert_eq!(anchored.witness(), Some(&witness()));
        let recorded = anchored.recorded.unwrap();
        assert_eq!((recorded.head, recorded.set_at), (head(2), generation));
        let again = |to| a.rewriting(&cell, || true, to);
        assert_eq!(again(None), Err(NoRewrite::Backlog));
        hold_cell::drained(&cell).unwrap();
        assert_eq!(a.anchoring(&cell, || true), Err(NoRewrite::Spent));
        assert_eq!(again(Some(witness())), Err(NoRewrite::Same));
        hold_cell::acknowledge_on_witness(&cell, || true, Some(head(4))).unwrap();
        // Its process dies: the next hold carries the tail.
        let ended = hold_cell::end(&cell).unwrap();
        let kept = ended.head.peers.released_tail(generation);
        assert_eq!(kept, Ok(Some(tail(generation))));
        run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(read(&mem).tail(), Some(&tail(generation)));
    }

    /// An anchor that names nobody is not the tenure's one "no witness": that one is
    /// allowed as soon as the head it carries is another, so the bytes are too.
    #[test]
    fn an_anchored_tenure_may_still_leave_its_witness_once() {
        use crate::hold_cell::NoRewrite;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let head = |txid| Position::Known {
            generation: 1,
            txid,
            checksum: 7,
        };
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let cell = Mutex::new(Some(hold));
        hold_cell::verify(&cell, || true, head(2)).unwrap();
        let mut written = std::collections::BTreeSet::from([read(&mem).encode()]);
        // One that nothing was sent for leaves nothing behind.
        a.anchoring(&cell, || true).unwrap();
        assert!(hold_cell::rewrite_dropped(&cell));
        a.anchoring(&cell, || true).unwrap();
        let mut lands = || {
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            assert!(written.insert(read(&mem).encode()), "written twice");
        };
        lands();
        let naming = |to| a.rewriting(&cell, || true, to);
        naming(Some(other())).unwrap();
        lands();
        assert_eq!(naming(None), Err(NoRewrite::Spent), "the anchor's bytes");
        hold_cell::acknowledge(&cell, || true, Some(head(3))).unwrap();
        naming(None).unwrap();
        lands();
        naming(Some(witness())).unwrap();
        lands();
        hold_cell::acknowledge(&cell, || true, Some(head(4))).unwrap();
        assert_eq!(naming(None), Err(NoRewrite::Spent), "once");
    }

    /// An accepted loss stays in the record through everybody who writes one, whatever else
    /// changes in it: a hold taken over nobody and over a dead one, its anchor, a naming, a
    /// "no witness", its release (verified, or not), an idle pass, and the release of an
    /// acquisition that nobody knew had landed.
    #[test]
    fn every_writer_of_a_record_carries_an_accepted_loss() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let head = |txid| Position::Known {
            generation: 1,
            txid,
            checksum: 7,
        };
        let lost = |holder: Option<(&str, &str)>, generation, loss_accepted| {
            let holder = holder.map(|(n, i)| (n.to_owned(), i.to_owned()));
            let recorded = crate::recorded_head::RecordedHead {
                head: head(2),
                set_at: 4,
                loss_accepted,
                ..crate::recorded_head::RecordedHead::UNKNOWN
            };
            OwnerRecord {
                holder,
                generation,
                recorded: Some(recorded),
            }
            .encode()
        };
        for loss in [None, Some(3)] {
            let mut seen = Vec::new();
            let mut carried = |writer: &'static str| {
                assert_eq!(read(&mem).recorded.unwrap().loss_accepted, loss, "{writer}");
                seen.push((writer, read(&mem).encode()));
            };
            let acquire = || run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            // Of the process before the one that has that node's lease.
            mem.overwrite("owners/x", Some(&lost(Some(("b", "i1")), 5, loss)));
            acquire();
            carried("an acquisition over a dead holder");
            mem.overwrite("owners/x", Some(&lost(None, 6, loss)));
            let cell = Mutex::new(Some(acquire()));
            carried("an acquisition");
            hold_cell::verify(&cell, || true, head(2)).unwrap();
            let writes = || assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            a.anchoring(&cell, || true).unwrap();
            writes();
            carried("an anchor");
            a.rewriting(&cell, || true, Some(other())).unwrap();
            writes();
            carried("a naming");
            hold_cell::acknowledge(&cell, || true, Some(head(3))).unwrap();
            a.rewriting(&cell, || true, None).unwrap();
            writes();
            carried("a \"no witness\"");
            let ended = hold_cell::end(&cell).unwrap();
            assert_eq!(run(a.release(&ended)), Released::Released);
            carried("a release");
            assert_eq!(run(a.release(&acquire())), Released::Released);
            carried("a release that verified nothing");
            let pass = run(a.acquire_unchanged("owners/x", |_| true, || true)).unwrap();
            carried("an idle pass");
            assert_eq!(run(a.release(&pass)), Released::Released);
            carried("an idle pass's release");
            mem.overwrite("owners/x", Some(&lost(Some(("a", "i1")), 20, loss)));
            let resolved = run(a.resolve("owners/x", 20, None, false));
            assert_eq!(resolved, Released::Released);
            carried("a resolver");
            let all: std::collections::BTreeSet<_> = seen.iter().map(|(_, body)| body).collect();
            assert_eq!(all.len(), seen.len(), "each wrote a record of its own");
        }
    }

    /// What the bucket has of a head that only a witness may have alone stays in the record
    /// with the tail, through everybody who writes it, and goes with the tail.
    #[test]
    fn every_writer_of_a_tail_carries_what_the_bucket_has() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let head = |generation, txid| Position::Known {
            generation,
            txid,
            checksum: 7,
        };
        let said = || {
            let recorded = read(&mem).recorded.unwrap();
            (recorded.head, recorded.set_at, recorded.in_bucket)
        };
        let acquire = || run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        for its_release_lands in [true, false] {
            let before = OwnerRecord {
                holder: None,
                generation: 6,
                recorded: Some(crate::recorded_head::RecordedHead {
                    head: head(1, 11),
                    set_at: 6,
                    ..crate::recorded_head::RecordedHead::UNKNOWN
                }),
            };
            mem.overwrite("owners/x", Some(&before.encode()));
            // Hold 7 tells (1,11), and its witness alone has (7,12).
            let cell = Mutex::new(Some(acquire()));
            hold_cell::goes_by_record(&cell, 1);
            hold_cell::verify(&cell, || true, head(1, 11)).unwrap();
            hold_cell::activated(&cell);
            a.rewriting(&cell, || true, Some(witness())).unwrap();
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            assert_eq!(said(), (head(1, 11), 7, None));
            hold_cell::acknowledge_on_witness(&cell, || true, Some(head(7, 12))).unwrap();
            let ended = hold_cell::end(&cell).unwrap();
            let left = (head(7, 12), 7, Some(head(1, 11)));
            let next = if its_release_lands {
                assert_eq!(run(a.release(&ended)), Released::Released);
                assert_eq!((said(), read(&mem).tail()), (left, Some(&tail(7))));
                acquire()
            } else {
                // What this process keeps of it, over its own record.
                let kept = Requirement::frozen(&ended).unwrap();
                let prepare = |_: Option<&OwnerRecord>, _| Ok(Some((kept, 7)));
                run(a.acquire_prepared("owners/x", || true, async || Ok(1), prepare)).unwrap()
            };
            assert_eq!((said(), read(&mem).tail()), (left, Some(&tail(7))));
            // The witness is silent: nothing was verified.
            assert_eq!(run(a.release(&next)), Released::Released);
            assert_eq!((said(), read(&mem).tail()), (left, Some(&tail(7))));
            let mut lost = read(&mem);
            lost.generation = 20;
            lost.holder = Some(("a".into(), "i1".into()));
            // As a held record says it.
            let recorded = lost.recorded.as_mut().unwrap();
            recorded.completeness = crate::recorded_head::Completeness::LowerBound;
            mem.overwrite("owners/x", Some(&lost.encode()));
            let resolved = run(a.resolve("owners/x", 20, None, false));
            assert_eq!(resolved, Released::Released);
            assert_eq!((said(), read(&mem).tail()), (left, Some(&tail(7))));
            // It answers: what it had is in the bucket, and the hold ends before it runs.
            let cell = Mutex::new(Some(acquire()));
            hold_cell::goes_by_record(&cell, 1);
            hold_cell::resolved(&cell, || true).unwrap();
            hold_cell::verify(&cell, || true, head(7, 12)).unwrap();
            hold_cell::sending(&cell);
            let brought = hold_cell::end(&cell).unwrap();
            assert_eq!(run(a.release(&brought)), Released::Released);
            assert_eq!(said(), (head(7, 12), 7, None));
            assert_eq!(read(&mem).tail(), None);
        }
    }

    /// An anchor that landed while its hold did not know is not taken back: the release
    /// finds it, and stamps the same head with the same generation. So does what this
    /// process keeps of the hold. One that landed as the hold ended anchors nobody.
    #[test]
    fn a_landed_anchor_is_never_taken_back() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let head = Position::Known {
            generation: 1,
            txid: 2,
            checksum: 7,
        };
        let stamped = Requirement {
            in_bucket: None,
            head,
            set_at: 4,
            completeness: crate::recorded_head::Completeness::Complete,
        };
        let inherited = crate::recorded_head::RecordedHead {
            head: Position::Empty,
            set_at: 2,
            ..crate::recorded_head::RecordedHead::UNKNOWN
        };
        for hold_ended in [false, true] {
            mem.overwrite(
                "owners/x",
                Some(
                    &OwnerRecord {
                        holder: None,
                        generation: 3,
                        recorded: Some(inherited),
                    }
                    .encode(),
                ),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(read(&mem).recorded.unwrap().set_at, 2);
            let cell = Mutex::new(Some(hold));
            hold_cell::verify(&cell, || true, head).unwrap();
            a.anchoring(&cell, || true).unwrap();
            let ended = if hold_ended {
                let ended = hold_cell::rewrite_sending(&cell, || true).unwrap();
                assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
                ended
            } else {
                // Neither the answer nor the read after it.
                mem.lose_next_reply.set(true);
                mem.fail_get_after.set(Some(0));
                assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Unresolved);
                let ended = hold_cell::end(&cell).unwrap();
                assert!(!ended.head.anchored);
                ended
            };
            assert_eq!(read(&mem).recorded.unwrap().set_at, 4, "it landed");
            assert_eq!(Requirement::frozen(&ended), Some(stamped));
            assert_eq!(run(a.release(&ended)), Released::Released);
            let released = read(&mem);
            assert_eq!(released.holder, None);
            assert_eq!(Requirement::of_record(&released), Some(stamped));
        }
    }

    /// Which hold must be anchored, from what its acquisition found.
    #[test]
    fn a_hold_is_settled_by_the_record_it_was_acquired_over() {
        use crate::replication::{EMPTY, SegmentId};
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let acquire = || run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let at = |generation, txid| SegmentId { generation, txid };
        let new = acquire();
        assert!(new.is_settled(EMPTY), "an actor that never had a record");
        // Put there by a restore of the app, for one.
        assert!(!new.is_settled(at(7, 2)));
        let lost = acquire();
        assert!(!lost.is_settled(EMPTY), "a hold was lost before this one");
        assert!(lost.is_settled(at(1, 2)), "the hold before wrote it");
        assert!(!lost.is_settled(at(7, 2)));
        let recorded = crate::recorded_head::RecordedHead {
            head: Position::Known {
                generation: 1,
                txid: 2,
                checksum: 7,
            },
            set_at: 5,
            ..crate::recorded_head::RecordedHead::UNKNOWN
        };
        for (generation, settled) in [(5, true), (6, false)] {
            let before = OwnerRecord {
                holder: None,
                generation,
                recorded: Some(recorded),
            };
            mem.overwrite("owners/x", Some(&before.encode()));
            let hold = acquire();
            assert_eq!(hold.is_settled(at(1, 2)), settled, "stamped by 5");
            assert!(!hold.is_settled(at(1, 3)), "another end");
            assert!(!hold.is_settled(EMPTY));
        }
    }

    /// A rewrite that landed with its hold not knowing: the hold's
    /// release meets a conflict on the version it has, finds exactly
    /// the bytes it was writing, and is sent again on their version.
    #[test]
    fn a_release_adopts_a_rewrite_whose_answer_was_lost() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = setup(&mem, &t);
        let cell = held(&a);
        let generation = read(&mem).generation;
        a.rewriting(&cell, || true, Some(other())).unwrap();
        // The hold as it leaves its cell while the write is in flight.
        let ended = hold_cell::rewrite_sending(&cell, || true).unwrap();
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        assert_ne!(ended.version, version(&mem));
        assert_eq!(run(a.release(&ended)), Released::Released);
        let released = read(&mem);
        assert_eq!(
            (released.holder.clone(), released.generation),
            (None, generation)
        );
        assert!(!released.carries());
        // Released first, the write then finds another record: it
        // never lands, and the release needs no second try.
        let cell = held(&a);
        a.rewriting(&cell, || true, Some(other())).unwrap();
        let ended = hold_cell::rewrite_sending(&cell, || true).unwrap();
        assert_eq!(run(a.release(&ended)), Released::Released);
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Superseded);
        // A read back that finds the attempt confirms it: the answer of
        // the write itself was lost.
        let cell = held(&a);
        a.rewriting(&cell, || true, Some(other())).unwrap();
        mem.lose_next_reply.set(true);
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        assert_eq!(read(&mem).witness(), Some(&other()));
        // One whose record is still its hold's of before is not
        // resolved, and is sent again as it was.
        let cell = held_again(&a, &mem);
        a.rewriting(&cell, || true, Some(other())).unwrap();
        mem.refuse_next_write.set(true);
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Unresolved);
        assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
    }
}

/// A fence whose conditional write is refused reads the lease once more: an end of the
/// very lease it looked at, or no object, is not a node that lives.
#[test]
fn a_fence_refused_over_an_end_of_the_same_lease_is_not_called_alive() {
    use crate::lease::tests::{At, Mem, run};
    use std::cell::Cell;
    let body = |state, instance: &str, written_at_ms| {
        NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms,
        }
        .encode()
    };
    let stale = 1_000 + cfg().ttl_ms() + cfg().grace_ms() + 1;
    let looked = |arrange: &dyn Fn(&Mem)| {
        let mem = Mem::default();
        mem.overwrite("nodes/a", Some(&body(NodeState::Live, "i1", 1_000)));
        arrange(&mem);
        let t = Cell::new(stale);
        run(fence(&&mem, &At(&t), &cfg(), "nodes/a", "i1", 1_000))
    };
    let between = |other: Vec<u8>| {
        move |mem: &Mem| *mem.steal_next.borrow_mut() = Some(("nodes/a".to_owned(), other.clone()))
    };
    // Another survivor's fence, or this lease's own release, landed between the read and
    // the write.
    for state in [NodeState::Fenced, NodeState::Released] {
        let found = looked(&between(body(state, "i1", 1_000)));
        assert_eq!(found, Fence::NotLive, "{state:?}");
    }
    // The bucket client sent this fence a second time after its first try landed.
    let found = looked(&|mem: &Mem| mem.conflict_after_landing.set(true));
    assert_eq!(found, Fence::NotLive, "its own write");
    // The node wrote, another process took the id, or an end of another date: not this lease's end.
    for other in [
        body(NodeState::Live, "i1", 9_000),
        body(NodeState::Live, "i2", 1_000),
        body(NodeState::Fenced, "i2", 1_000),
        body(NodeState::Released, "i1", 9_000),
        b"something else".to_vec(),
    ] {
        let found = looked(&between(other.clone()));
        assert_eq!(found, Fence::Alive, "{}", String::from_utf8_lossy(&other));
    }
    // No answer to the second read: nothing is known.
    let found = looked(&|mem: &Mem| {
        *mem.steal_next.borrow_mut() =
            Some(("nodes/a".to_owned(), body(NodeState::Fenced, "i1", 1_000)));
        mem.fail_get_after.set(Some(1));
    });
    assert_eq!(found, Fence::Unavailable);
}

/// An attempt that got no answer, or that was dropped before it was sent, does not start
/// the watch over: the next reading of the unchanged lease finds it due at once, and
/// between two readings it is taken up once only. A lapse of this node's own lease still
/// starts the wait over.
#[test]
fn a_fence_without_an_answer_keeps_the_watch() {
    let stale = cfg().ttl_ms() + cfg().grace_ms();
    let window = 5_333;
    let at_once = |_: &str| 0;
    let mut w = FenceWatch::new(&cfg(), 2_000);
    w.own_lease(Some(Now::default().plus(1_000_000)), Now::both(0));
    assert!(!w.observe("a", "i1", 1_000, Now::both(1_000)));
    let ripe = 1_000 + stale + 1;
    // Between two readings: once, and nothing more to wait for.
    assert_eq!(w.take_ripe(Now::both(ripe), at_once).len(), 1);
    assert_eq!(w.take_ripe(Now::both(ripe + 1), at_once), []);
    assert_eq!(w.next_ripe_in(Now::both(ripe + 1), at_once), Some(window));
    // The next reading shows the same lease: due at once, not a window later.
    assert!(w.observe("a", "i1", 1_000, Now::both(ripe + 2_000)));
    // And the one after it, if that attempt had no answer either.
    assert!(w.observe("a", "i1", 1_000, Now::both(ripe + 5_000)));
    // A reading arms the look between two readings again, once.
    assert_eq!(w.take_ripe(Now::both(ripe + 5_001), at_once).len(), 1);
    assert_eq!(w.take_ripe(Now::both(ripe + 5_002), at_once), []);
    // A lapse of this node's own lease: a window from its return, as for any node.
    w.own_lease(None, Now::both(ripe + 6_000));
    assert!(!w.observe("a", "i1", 1_000, Now::both(ripe + 6_000)));
    w.own_lease(
        Some(Now::default().plus(1_000_000)),
        Now::both(ripe + 7_000),
    );
    assert!(!w.observe("a", "i1", 1_000, Now::both(ripe + 7_000 + window - 1)));
    assert_eq!(
        w.take_ripe(Now::both(ripe + 7_000 + window - 1), at_once),
        []
    );
    assert_eq!(
        w.take_ripe(Now::both(ripe + 7_000 + window), at_once).len(),
        1
    );
    // A node that wrote is watched from that reading on.
    assert!(!w.observe("a", "i1", 50_000, Now::both(60_000)));
    assert!(!w.observe("a", "i1", 50_000, Now::both(60_000 + window - 1)));
}
