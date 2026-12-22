use super::*;
use crate::membership::Load;

const S: Duration = Duration::from_secs(1);

fn settings() -> Settings {
    Settings::for_period(Duration::from_secs(3))
}
fn local() -> Local<'static> {
    Local {
        node: "a",
        version: "0.10.0",
        on: true,
        draining: false,
        lease_valid: true,
        away: &[],
    }
}
fn room(sockets: u64, socket_room: u64, actor_room: u64) -> RoomLoad {
    RoomLoad {
        load: Load {
            actors: 10,
            sockets,
            ..Load::default()
        },
        actor_room: Some(actor_room),
        socket_room: Some(socket_room),
    }
}
fn peer(node: &'static str) -> Peer<'static> {
    Peer {
        node,
        version: "0.10.0",
        drain: Some(DrainState::Serving),
        drain_requested: false,
        reachable: true,
        serving_for: Some(S * 60),
        can_take: true,
        load: Some(room(0, 1000, 100)),
        failed: false,
    }
}
fn held(key: &'static str) -> Held<'static> {
    Held {
        key,
        taken: None,
        busy: false,
        sockets: 10,
    }
}
fn budget() -> Budget {
    Budget {
        in_flight: 0,
        sockets_left: SOCKETS_PER_PERIOD,
    }
}
/// The first edge name whose home over a, b and c is `node`.
fn edge_of(node: &str) -> &'static str {
    (1..)
        .map(|k| -> &'static str { Box::leak(format!("t/a/edge/r.e{k}").into_boxed_str()) })
        .find(|k| home("a", &["b", "c"], k).unwrap_or("a") == node)
        .unwrap()
}
fn run(peers: &[Peer<'static>], held: &[Held<'static>]) -> Verdict<'static> {
    decide(local(), peers, held, budget(), settings())
}
fn one(peers: &[Peer<'static>], h: Held<'static>) -> Result<&'static str, Skip> {
    let v = run(peers, &[h]);
    assert_eq!(v.paused, None);
    assert_eq!(v.misplaced, 1);
    match (v.moves.first(), v.skipped.first()) {
        (Some(m), None) => Ok(m.target),
        (None, Some((_, why))) => Err(*why),
        other => panic!("{other:?}"),
    }
}

#[test]
fn home_is_the_rendezvous_choice_and_only_a_leavers_actors_change() {
    let keys: Vec<String> = (0..300).map(|k| format!("t/a/edge/r.e{k}")).collect();
    let all = ["b", "c", "d"];
    for k in &keys {
        let with = home("a", &all, k);
        let without = home("a", &["b", "d"], k);
        if with != Some("c") {
            assert_eq!(with, without, "{k}: not c's, so unchanged");
        } else {
            assert_ne!(without, Some("c"));
        }
    }
    // The same answer as the wake-up's spread choice.
    for k in &keys {
        assert_eq!(home("a", &all, k), crate::placement::spread("a", &all, k));
    }
    assert_eq!(home("a", &[], "t/a/edge/x"), None);
}

#[test]
fn minor_reads_release_build_and_prerelease_versions() {
    assert_eq!(minor("0.10.0"), Some((0, 10)));
    assert_eq!(minor("0.10.3+0123456789ab"), Some((0, 10)));
    assert_eq!(minor("0.10.0-rc.1"), Some((0, 10)));
    assert_eq!(minor("1.2"), Some((1, 2)));
    assert_eq!(minor("dev"), None);
    assert_eq!(minor("0"), None);
}

#[test]
fn an_actor_whose_home_is_a_settled_peer_with_room_moves() {
    let e = edge_of("b");
    assert_eq!(one(&[peer("b"), peer("c")], held(e)), Ok("b"));
    // At home: nothing to do, nothing counted.
    let v = run(&[peer("b"), peer("c")], &[held(edge_of("a"))]);
    assert_eq!((v.misplaced, v.moves.len(), v.skipped.len()), (0, 0, 0));
}

#[test]
fn the_settle_delay_counts_to_the_edge() {
    let e = edge_of("b");
    let mut b = peer("b");
    b.serving_for = Some(Duration::from_millis(8_900));
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::Settling));
    b.serving_for = Some(S * 9);
    assert_eq!(one(&[b, peer("c")], held(e)), Ok("b"));
    // A peer that does not answer take calls is never a target.
    b.can_take = false;
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::Settling));
}

#[test]
fn a_patch_apart_moves_and_a_minor_apart_pauses() {
    let e = edge_of("b");
    let mut b = peer("b");
    b.version = "0.10.1+abcdef012345";
    assert_eq!(one(&[b, peer("c")], held(e)), Ok("b"));
    b.version = "0.9.0";
    let v = run(&[b, peer("c")], &[held(e)]);
    assert_eq!(v.paused, Some(Pause::Versions));
    assert_eq!((v.misplaced, v.moves.len()), (1, 0));
    b.version = "unknown";
    assert_eq!(
        run(&[b, peer("c")], &[held(e)]).paused,
        Some(Pause::Versions)
    );
}

#[test]
fn a_node_stopped_within_the_away_bound_pauses_every_node() {
    let e = edge_of("b");
    let away = settings().away;
    let mut l = local();
    // Stopped (released) a moment ago, its drain request withdrawn:
    // it is not a live peer, yet it may be restarting.
    let stopped = [("c", Duration::from_secs(2))];
    l.away = &stopped;
    let v = decide(l, &[peer("b")], &[held(e)], budget(), settings());
    assert_eq!(v.paused, Some(Pause::NotServing));
    assert_eq!(v.misplaced, 1, "counted while paused");
    let just = [("c", away - Duration::from_millis(1))];
    l.away = &just;
    let v = decide(l, &[peer("b")], &[held(e)], budget(), settings());
    assert_eq!(v.paused, Some(Pause::NotServing));
    // Past the bound it no longer counts: a node gone for good does
    // not stall the pass.
    let gone = [("c", away)];
    l.away = &gone;
    let v = decide(l, &[peer("b")], &[held(e)], budget(), settings());
    assert_eq!((v.paused, v.moves.len()), (None, 1));
    assert!(AWAY >= Duration::from_secs(300), "longer than a restart");
}

#[test]
fn a_drain_or_a_node_not_serving_pauses_every_node() {
    let e = edge_of("b");
    let mut c = peer("c");
    c.drain_requested = true;
    let v = run(&[peer("b"), c], &[held(e)]);
    assert_eq!(v.paused, Some(Pause::Draining));
    assert_eq!(v.misplaced, 1, "counted while paused");
    for state in [DrainState::Draining, DrainState::Drained, DrainState::Stuck] {
        let mut c = peer("c");
        c.drain = Some(state);
        c.serving_for = None;
        assert_eq!(
            run(&[peer("b"), c], &[held(e)]).paused,
            Some(Pause::NotServing)
        );
    }
    let mut c = peer("c");
    c.drain = None;
    assert_eq!(
        run(&[peer("b"), c], &[held(e)]).paused,
        Some(Pause::NotServing)
    );
    let mut l = local();
    l.draining = true;
    let v = decide(l, &[peer("b"), peer("c")], &[held(e)], budget(), settings());
    assert_eq!(v.paused, Some(Pause::Draining));
    let mut l = local();
    l.on = false;
    let v = decide(l, &[peer("b"), peer("c")], &[held(e)], budget(), settings());
    assert_eq!(v.paused, Some(Pause::Off));
    let mut l = local();
    l.lease_valid = false;
    let v = decide(l, &[peer("b"), peer("c")], &[held(e)], budget(), settings());
    assert_eq!(v.paused, Some(Pause::Lease));
}

#[test]
fn a_home_without_room_is_skipped_not_replaced() {
    let e = edge_of("b");
    let mut b = peer("b");
    b.load = Some(room(0, 1000, 0));
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::NoRoom));
    // Socket fill 799 moves, 800 does not.
    b.load = Some(room(799, 201, 100));
    assert_eq!(one(&[b, peer("c")], held(e)), Ok("b"));
    b.load = Some(room(800, 200, 100));
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::NoRoom));
    // No fresh load, or a load without room fields.
    b.load = None;
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::NoRoom));
    b.load = Some(RoomLoad {
        actor_room: None,
        ..room(0, 1000, 100)
    });
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::NoRoom));
    // A failed move to it: skipped, still its home.
    let mut b = peer("b");
    b.failed = true;
    assert_eq!(one(&[b, peer("c")], held(e)), Err(Skip::Failed));
}

#[test]
fn an_actor_taken_by_a_take_stays_a_minute_and_a_wake_up_has_no_wait() {
    let e = edge_of("b");
    let mut h = held(e);
    h.taken = Some(S * 59);
    assert_eq!(one(&[peer("b"), peer("c")], h), Err(Skip::Stay));
    h.taken = Some(S * 60);
    assert_eq!(one(&[peer("b"), peer("c")], h), Ok("b"));
    // Acquired by a wake-up, a takeover or a drain's hand-over.
    h.taken = None;
    assert_eq!(one(&[peer("b"), peer("c")], h), Ok("b"));
    h.busy = true;
    assert_eq!(one(&[peer("b"), peer("c")], h), Err(Skip::Busy));
}

#[test]
fn the_budget_bounds_moves_in_flight_and_sockets() {
    let keys: Vec<&'static str> = (1..)
        .map(|k| -> &'static str { Box::leak(format!("t/a/edge/r.e{k}").into_boxed_str()) })
        .filter(|k| home("a", &["b", "c"], k).is_some())
        .take(5)
        .collect();
    let hs: Vec<Held<'static>> = keys.iter().map(|k| held(k)).collect();
    let peers = [peer("b"), peer("c")];
    let v = decide(local(), &peers, &hs, budget(), settings());
    assert_eq!(v.moves.len(), 2, "two in flight");
    assert_eq!(v.skipped.len(), 3);
    assert!(v.skipped.iter().all(|(_, s)| *s == Skip::Budget));
    // In the order of the addresses.
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(v.moves[0].key, sorted[0]);
    // One in flight already: one more.
    let one_left = Budget {
        in_flight: 1,
        ..budget()
    };
    assert_eq!(
        decide(local(), &peers, &hs, one_left, settings())
            .moves
            .len(),
        1
    );
    // The period's sockets used up, or in deficit: none.
    for left in [0, -200] {
        let b = Budget {
            in_flight: 0,
            sockets_left: left,
        };
        assert!(decide(local(), &peers, &hs, b, settings()).moves.is_empty());
    }
    // A move may go over: the first actor holds more than is left.
    let mut big = hs.clone();
    for h in &mut big {
        h.sockets = 400;
    }
    let b = Budget {
        in_flight: 0,
        sockets_left: 300,
    };
    assert_eq!(decide(local(), &peers, &big, b, settings()).moves.len(), 1);
    // A deficit carries into the next period's refill.
    let deficit = Budget {
        in_flight: 0,
        sockets_left: -100,
    };
    assert_eq!(deficit.refilled(500).sockets_left, 400);
    assert_eq!(budget().refilled(500).sockets_left, 500);
}

#[test]
fn moves_always_raise_the_actors_weight() {
    // From any holder, the move goes to the highest weight of the set,
    // the holder included: no cycle.
    let nodes = ["a", "b", "c", "d"];
    for k in 0..200 {
        let key = format!("t/a/edge/r.e{k}");
        for here in nodes {
            let set: Vec<&str> = nodes.iter().copied().filter(|n| *n != here).collect();
            if let Some(to) = home(here, &set, &key) {
                assert!(crate::placement::weight(&key, to) > crate::placement::weight(&key, here));
            }
        }
    }
}

#[test]
fn a_suspected_or_failed_peer_keeps_its_actors_home() {
    // The home set keeps a peer a move to failed: its actors wait,
    // they are not sent to a second choice.
    let e = edge_of("b");
    let mut b = peer("b");
    b.failed = true;
    let v = run(&[b, peer("c")], &[held(e)]);
    assert!(v.moves.is_empty());
    // An unreachable peer is out of the set, as for a wake-up.
    let mut b = peer("b");
    b.reachable = false;
    let v = run(&[b, peer("c")], &[held(e)]);
    assert!(v.moves.iter().all(|m| m.target != "b"));
}
