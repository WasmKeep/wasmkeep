use super::*;
use crate::membership::Load;

const S: Duration = Duration::from_secs(1);
const MIN5: Duration = Duration::from_secs(300);

fn rsettings() -> super::super::Settings {
    super::super::Settings::for_period(Duration::from_secs(3))
}
fn local(actors: u64, cap: u64) -> Local<'static> {
    Local {
        node: super::super::Local {
            node: "a",
            version: "0.17.0",
            on: true,
            draining: false,
            lease_valid: true,
            away: &[],
        },
        actors,
        actor_room: Some(cap - actors),
        leaving: 0,
        homing: false,
    }
}
fn room(actors: u64, cap: u64) -> RoomLoad {
    RoomLoad {
        load: Load {
            actors,
            ..Load::default()
        },
        actor_room: Some(cap - actors),
        socket_room: Some(1000),
    }
}
fn peer(node: &'static str, actors: u64, cap: u64) -> Peer<'static> {
    Peer {
        node: super::super::Peer {
            node,
            version: "0.17.0",
            drain: Some(DrainState::Serving),
            drain_requested: false,
            reachable: true,
            serving_for: Some(S * 600),
            can_take: true,
            load: Some(room(actors, cap)),
            failed: false,
        },
        usable: Some(room(actors, cap)),
        word: true,
        sent: 0,
        claims: &[],
    }
}
fn held(key: &'static str) -> Held<'static> {
    Held {
        key,
        resident_for: S * 600,
        taken: None,
        fixed: false,
        busy: false,
        in_event: false,
        sockets: 0,
        pools: &[],
    }
}
fn budget() -> Budget {
    Budget {
        in_flight: 0,
        in_flight_max: super::super::IN_FLIGHT,
        sockets_left: super::super::SOCKETS_PER_PERIOD,
        since_start: None,
    }
}
/// One pass at `now` with a trigger already above since 0.
fn run_at(
    l: Local<'static>,
    peers: &[Peer<'static>],
    held: &[Held<'static>],
    b: Budget,
    now: Duration,
) -> Verdict<'static> {
    let mut t = Trigger::default();
    let _ = decide(
        l,
        peers,
        held,
        b,
        &mut t,
        Duration::ZERO,
        rsettings(),
        Settings::default(),
    );
    decide(
        l,
        peers,
        held,
        b,
        &mut t,
        now,
        rsettings(),
        Settings::default(),
    )
}
fn run(l: Local<'static>, peers: &[Peer<'static>], held: &[Held<'static>]) -> Verdict<'static> {
    run_at(l, peers, held, budget(), MIN5)
}

#[test]
fn the_floor_the_mean_and_the_margin_at_their_integer_edges() {
    // Floor: 199 never, 200 may.
    assert!(!above(199, 0, [0]));
    assert!(above(200, 0, [0]));
    // Above the mean, strictly.
    assert!(!above(500, 500, [0]));
    assert!(above(501, 500, [0]));
    // The margin: s*4 > c*5. 500 vs 400: 2000 > 2000 is false.
    assert!(!above(500, 450, [400]));
    assert!(above(501, 450, [400]));
    // Against any one peer, the lightest decides.
    assert!(above(600, 500, [590, 100]));
    assert!(!above(600, 500, [590, 480]));
}

#[test]
fn the_cluster_fill_weighs_unequal_capacities() {
    // 900 of 1000 and 100 of 100: 1000 / 1100.
    assert_eq!(cluster_fill((900, 100), &[(100, 0)]), 909);
    // Rounded down.
    assert_eq!(cluster_fill((1, 2), &[]), 333);
    assert_eq!(cluster_fill((0, 0), &[]), 1000);
    // N - 1 equal nodes and an empty joiner: (N-1)/N of their fill.
    for n in 2u64..=8 {
        let peers: Vec<(u64, u64)> = (0..n - 2).map(|_| (600, 400)).collect();
        let mut all = peers.clone();
        all.push((0, 1000));
        assert_eq!(cluster_fill((600, 400), &all), 600 * (n - 1) / n);
        // Every full node is above against the joiner, whatever N.
        assert!(above(600, 600 * (n - 1) / n, [0]));
    }
}

#[test]
fn the_estimate_and_the_share_round_down_and_a_share_of_zero_moves_nothing() {
    // g 500 of a 1000 target at 400, N = 2: t 500, share 100.
    assert_eq!(room_for_one(400, 600, 0, 500, 2), (true, true));
    assert_eq!(room_for_one(400, 600, 99, 500, 2), (true, true));
    assert_eq!(room_for_one(400, 600, 100, 500, 2), (false, false));
    // N = 3: the share is half the gap.
    assert_eq!(room_for_one(400, 600, 49, 500, 3), (true, true));
    assert_eq!(room_for_one(400, 600, 50, 500, 3), (true, false));
    // A gap under N - 1 residents: fits, share 0.
    assert_eq!(room_for_one(499, 501, 0, 500, 3), (true, false));
    // At g already: neither.
    assert_eq!(room_for_one(500, 500, 0, 500, 2), (false, false));
}

#[test]
fn a_full_node_moves_its_actors_to_the_light_peer_after_five_minutes() {
    let l = local(600, 1000);
    let peers = [peer("b", 600, 1000), peer("c", 0, 1000)];
    let v = run(l, &peers, &[held("t/a/k/x")]);
    assert_eq!((v.s, v.m), (Some(600), Some(400)));
    assert_eq!(v.paused, None);
    assert_eq!(v.start.map(|m| m.target), Some("c"));
    // Before the 300 s: above, nothing started.
    let v = run_at(l, &peers, &[held("t/a/k/x")], budget(), MIN5 - S);
    assert_eq!(v.above_for, Some(MIN5 - S));
    assert_eq!(v.start, None);
}

#[test]
fn the_time_above_is_broken_by_one_look_not_above_and_kept_through_a_late_heartbeat() {
    let l = local(600, 1000);
    let peers = [peer("b", 0, 1000)];
    let (rs, ls) = (rsettings(), Settings::default());
    let mut t = Trigger::default();
    let held = [held("t/a/k/x")];
    decide(l, &peers, &held, budget(), &mut t, Duration::ZERO, rs, ls);
    // A peer's heartbeat late, still usable, its fresh load gone: the
    // count goes on (no target, though).
    let mut late = peers;
    late[0].node.load = None;
    let v = decide(l, &late, &held, budget(), &mut t, S * 200, rs, ls);
    assert_eq!(v.above_for, Some(S * 200));
    // A suspected peer: no pause, no new count.
    let mut sus = peers;
    sus[0].node.failed = true;
    let v = decide(l, &sus, &held, budget(), &mut t, S * 300, rs, ls);
    assert_eq!(
        (v.paused, v.start, v.kept.as_slice()),
        (None, None, &[Kept::NoTarget][..])
    );
    let v = decide(l, &peers, &held, budget(), &mut t, S * 301, rs, ls);
    assert!(v.start.is_some());
    // One look not above starts it again.
    let even = [peer("b", 600, 1000)];
    let v = decide(l, &even, &held, budget(), &mut t, S * 302, rs, ls);
    assert_eq!(v.above_for, None);
    let v = decide(l, &peers, &held, budget(), &mut t, S * 303, rs, ls);
    assert_eq!((v.above_for, v.start), (Some(Duration::ZERO), None));
}

#[test]
fn unknown_pauses_and_restarts_the_count_only_after_sixty_seconds() {
    let l = local(600, 1000);
    let peers = [peer("b", 0, 1000)];
    let mut stale = peers;
    stale[0].usable = None;
    let (rs, ls) = (rsettings(), Settings::default());
    let held = [held("t/a/k/x")];
    let mut t = Trigger::default();
    decide(l, &peers, &held, budget(), &mut t, Duration::ZERO, rs, ls);
    let v = decide(l, &stale, &held, budget(), &mut t, S * 100, rs, ls);
    assert_eq!(v.paused, Some(Pause::Unknown));
    let v = decide(l, &stale, &held, budget(), &mut t, S * 159, rs, ls);
    assert_eq!(v.above_for, Some(S * 159));
    let v = decide(l, &peers, &held, budget(), &mut t, S * 300, rs, ls);
    assert!(v.start.is_some(), "59 s unknown kept the count");
    // 60 s unknown: started again.
    let mut t = Trigger::default();
    decide(l, &peers, &held, budget(), &mut t, Duration::ZERO, rs, ls);
    decide(l, &stale, &held, budget(), &mut t, S * 100, rs, ls);
    decide(l, &stale, &held, budget(), &mut t, S * 160, rs, ls);
    let v = decide(l, &peers, &held, budget(), &mut t, S * 300, rs, ls);
    assert_eq!((v.above_for, v.start), (Some(Duration::ZERO), None));
    // No room of its own: unknown too.
    let mut l2 = l;
    l2.actor_room = None;
    assert_eq!(run(l2, &peers, &held).paused, Some(Pause::Unknown));
}

#[test]
fn each_rebalance_pause_restarts_the_count_and_homing_does_not() {
    let peers = [peer("b", 0, 1000)];
    let held = [held("t/a/k/x")];
    let (rs, ls) = (rsettings(), Settings::default());
    static AWAY: [(&str, Duration); 1] = [("c", Duration::from_secs(5))];
    type Change = fn(&mut Local<'static>, &mut Peer<'static>);
    let cases: [(&str, Change); 5] = [
        ("off", |l, _| l.node.on = false),
        ("draining", |_, p| p.node.drain_requested = true),
        ("not_serving", |_, p| {
            p.node.drain = Some(DrainState::Draining)
        }),
        ("versions", |_, p| p.node.version = "0.16.1"),
        ("lease", |l, _| l.node.lease_valid = false),
    ];
    for (word, change) in cases {
        let (mut l, mut p) = (local(600, 1000), peers[0]);
        change(&mut l, &mut p);
        let mut t = Trigger::default();
        decide(
            local(600, 1000),
            &peers,
            &held,
            budget(),
            &mut t,
            Duration::ZERO,
            rs,
            ls,
        );
        let v = decide(l, &[p], &held, budget(), &mut t, S * 200, rs, ls);
        assert_eq!(v.paused.map(Pause::as_str), Some(word));
        let v = decide(
            local(600, 1000),
            &peers,
            &held,
            budget(),
            &mut t,
            S * 400,
            rs,
            ls,
        );
        assert_eq!(
            (v.above_for, v.start),
            (Some(Duration::ZERO), None),
            "{word}"
        );
    }
    // A node stopped a moment ago.
    let mut l = local(600, 1000);
    l.node.away = &AWAY;
    let v = run(l, &peers, &held);
    assert_eq!(v.paused.map(Pause::as_str), Some("not_serving"));
    // Homing: paused, the count kept.
    let mut t = Trigger::default();
    decide(
        local(600, 1000),
        &peers,
        &held,
        budget(),
        &mut t,
        Duration::ZERO,
        rs,
        ls,
    );
    let mut l = local(600, 1000);
    l.homing = true;
    let v = decide(l, &peers, &held, budget(), &mut t, S * 400, rs, ls);
    assert_eq!((v.paused, v.start), (Some(Pause::Homing), None));
    let v = decide(
        local(600, 1000),
        &peers,
        &held,
        budget(),
        &mut t,
        S * 401,
        rs,
        ls,
    );
    assert!(v.start.is_some());
}

#[test]
fn each_condition_on_the_actor() {
    let l = local(600, 1000);
    let peers = [peer("b", 0, 1000)];
    let one = |h: Held<'static>| {
        let v = run(l, &peers, &[h]);
        v.start.map(|m| m.target).ok_or(v.kept)
    };
    assert_eq!(one(held("k")), Ok("b"));
    let mut h = held("k");
    h.fixed = true;
    assert_eq!(
        one(h),
        Err(vec![]),
        "a spread or kept-apart class is never looked at"
    );
    let mut h = held("k");
    h.busy = true;
    assert_eq!(one(h), Err(vec![Kept::Held]));
    let mut h = held("k");
    h.in_event = true;
    assert_eq!(one(h), Err(vec![Kept::Event]));
    let mut h = held("k");
    h.resident_for = MIN5 - Duration::from_millis(1);
    assert_eq!(one(h), Err(vec![Kept::Young]));
    h.resident_for = MIN5;
    assert_eq!(one(h), Ok("b"));
    let mut h = held("k");
    h.taken = Some(REST - Duration::from_millis(1));
    assert_eq!(one(h), Err(vec![Kept::Rest]));
    h.taken = Some(REST);
    assert_eq!(one(h), Ok("b"));
    let mut h = held("k");
    h.sockets = 101;
    assert_eq!(one(h), Err(vec![Kept::Sockets]));
    h.sockets = 100;
    assert_eq!(one(h), Ok("b"));
}

#[test]
fn each_condition_on_the_target() {
    let l = local(600, 1000);
    let one = |p: Peer<'static>| {
        let v = run(l, &[p, peer("c", 600, 1000)], &[held("k")]);
        v.start.map(|m| m.target).ok_or(v.kept)
    };
    assert_eq!(one(peer("b", 0, 1000)), Ok("b"));
    let changes: [fn(&mut Peer<'static>); 8] = [
        |p| p.word = false,
        |p| p.node.reachable = false,
        |p| p.node.can_take = false,
        |p| p.node.serving_for = Some(Duration::from_secs(8)),
        |p| p.node.failed = true,
        |p| p.node.load = None,
        |p| {
            p.node.load = Some(RoomLoad {
                socket_room: Some(0),
                ..room(0, 1000)
            })
        },
        |p| p.node.load = Some(room(1000, 1000)),
    ];
    for (i, change) in changes.into_iter().enumerate() {
        let mut p = peer("b", 0, 1000);
        change(&mut p);
        assert_eq!(one(p), Err(vec![Kept::NoTarget]), "change {i}");
    }
}

#[test]
fn a_target_stays_at_or_under_the_mean_and_eighty_percent_with_k() {
    // s 600, peers b at 600, c at 0: m 400, g min(400, 480) = 400; c
    // of 1000 takes up to 400, its share over N = 3 is 200.
    let l = local(600, 1000);
    let mut c = peer("c", 0, 1000);
    c.sent = 199;
    let v = run(l, &[peer("b", 600, 1000), c], &[held("k")]);
    assert_eq!(v.start.map(|m| m.target), Some("c"));
    c.sent = 200;
    let v = run(l, &[peer("b", 600, 1000), c], &[held("k")]);
    assert_eq!((v.start, v.kept.as_slice()), (None, &[Kept::Share][..]));
    // A peer at 399 of 1000 when g is 400, N = 2: fits one, share 0.
    let l = local(401, 1000);
    let v = run(l, &[peer("b", 399, 1000)], &[held("k")]);
    assert_eq!(v.m, Some(400));
    assert!(!above(401, 400, [399]));
    assert_eq!(v.start, None);
}

#[test]
fn the_node_limits_on_the_clock() {
    let l = local(600, 1000);
    let peers = [peer("b", 0, 1000)];
    let h = [held("k")];
    let mut b = budget();
    b.since_start = Some(START_EVERY - Duration::from_millis(1));
    let v = run_at(l, &peers, &h, b, MIN5);
    assert_eq!((v.start, v.kept.as_slice()), (None, &[Kept::Rate][..]));
    b.since_start = Some(START_EVERY);
    assert!(run_at(l, &peers, &h, b, MIN5).start.is_some());
    let mut b = budget();
    b.in_flight = 2;
    assert_eq!(run_at(l, &peers, &h, b, MIN5).kept, vec![Kept::InFlight]);
    let mut b = budget();
    b.sockets_left = 0;
    assert_eq!(run_at(l, &peers, &h, b, MIN5).kept, vec![Kept::Sockets]);
    // Run many times within 3 s after a start: one start in all.
    let mut t = Trigger::default();
    let (rs, ls) = (rsettings(), Settings::default());
    decide(l, &peers, &h, budget(), &mut t, Duration::ZERO, rs, ls);
    let mut last: Option<Duration> = None;
    let mut starts = 0;
    for ms in (300_000..309_000).step_by(100) {
        let now = Duration::from_millis(ms);
        let b = Budget {
            since_start: last.map(|l| now - l),
            ..budget()
        };
        if decide(l, &peers, &h, b, &mut t, now, rs, ls)
            .start
            .is_some()
        {
            starts += 1;
            last = Some(now);
        }
    }
    assert_eq!(starts, 3, "9 s, one start per 3 s");
}

#[test]
fn no_socket_first_then_by_socket_count_then_by_address() {
    let l = local(600, 1000);
    let peers = [peer("b", 0, 1000)];
    let mut x = held("t/a/k/a");
    x.sockets = 3;
    let mut y = held("t/a/k/b");
    y.sockets = 1;
    let z = held("t/a/k/z");
    let v = run(l, &peers, &[x, y, z]);
    assert_eq!(v.start.map(|m| m.key), Some("t/a/k/z"));
    let v = run(l, &peers, &[x, y]);
    assert_eq!(v.start.map(|m| m.key), Some("t/a/k/b"));
    let mut x2 = x;
    x2.sockets = 1;
    let v = run(l, &peers, &[y, x2]);
    assert_eq!(v.start.map(|m| m.key), Some("t/a/k/a"));
}

#[test]
fn a_pool_with_a_total_needs_a_claim_on_the_target() {
    let l = local(600, 1000);
    let pools: &'static [&'static str] = &["db"];
    let mut h = held("k");
    h.pools = pools;
    let v = run(l, &[peer("b", 0, 1000)], &[h]);
    assert_eq!((v.start, v.kept.as_slice()), (None, &[Kept::Pool][..]));
    let zero: &'static [(&'static str, u32)] = &[("db", 0)];
    let mut b = peer("b", 0, 1000);
    b.claims = zero;
    assert_eq!(run(l, &[b], &[h]).kept, vec![Kept::Pool]);
    let one: &'static [(&'static str, u32)] = &[("db", 1)];
    b.claims = one;
    assert_eq!(run(l, &[b], &[h]).start.map(|m| m.target), Some("b"));
    // A class with no such binding goes anywhere.
    assert!(run(l, &[peer("b", 0, 1000)], &[held("k")]).start.is_some());
}

#[test]
fn the_target_is_placements_choice_among_the_two_highest_weights() {
    let l = local(800, 1000);
    let peers = [
        peer("b", 100, 1000),
        peer("c", 200, 1000),
        peer("d", 0, 1000),
    ];
    for k in 0..100 {
        let key: &'static str = Box::leak(format!("t/a/k/x{k}").into_boxed_str());
        let v = run(l, &peers, &[held(key)]);
        let to = v.start.unwrap().target;
        let mut top: Vec<&str> = vec!["b", "c", "d"];
        top.sort_by_key(|n| std::cmp::Reverse((weight(key, n), *n)));
        top.truncate(2);
        let fill = |n: &str| match n {
            "b" => 100,
            "c" => 200,
            _ => 0,
        };
        let want = *top.iter().min_by_key(|n| fill(n)).unwrap();
        assert_eq!(to, want, "{key}");
    }
}

#[test]
fn a_node_at_or_under_the_mean_never_gives() {
    let l = local(300, 1000);
    let v = run(l, &[peer("b", 900, 1000), peer("c", 0, 1000)], &[held("k")]);
    assert_eq!((v.above_for, v.start), (None, None));
}

/// Five, four and none of twelve each: three each at rest. The node of
/// four has one to give, and once that move is under way it has none,
/// though the actor is still among its residents; the node of five has two.
#[test]
fn an_actor_being_given_away_is_not_given_for() {
    let start = |actors, leaving, peers: &[Peer<'static>]| {
        let mut l = local(actors, 12);
        l.leaving = leaving;
        let v = run(l, peers, &[held("k")]);
        // The time above does not depend on the moves under way.
        assert_eq!(v.above_for, Some(MIN5));
        (v.start.is_some(), v.kept)
    };
    let of_b = [peer("a", 5, 12), peer("c", 0, 12)];
    assert_eq!(start(4, 0, &of_b), (true, vec![]));
    assert_eq!(start(4, 1, &of_b), (false, vec![Kept::InFlight]));
    let of_a = [peer("b", 4, 12), peer("c", 0, 12)];
    assert_eq!(start(5, 1, &of_a), (true, vec![]));
    assert_eq!(start(5, 2, &of_a), (false, vec![Kept::InFlight]));
}
