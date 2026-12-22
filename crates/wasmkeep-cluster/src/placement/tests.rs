use super::*;
const PERIOD: Duration = Duration::from_secs(3);
fn load(actors: u64, room: u64) -> RoomLoad {
    RoomLoad {
        load: Load {
            actors,
            ..Load::default()
        },
        actor_room: Some(room),
        socket_room: Some(100),
    }
}
fn local(actors: u64) -> Local<'static> {
    Local {
        node: "self",
        app: "app",
        place: true,
        load: load(actors, 1000 - actors),
    }
}
fn peer(node: &'static str, actors: u64) -> Peer<'static> {
    Peer {
        node,
        app: "app",
        live: true,
        drain: Some(DrainState::Serving),
        drain_requested: false,
        suspected: false,
        reachable: true,
        place: true,
        load: Some(load(actors, 1000 - actors)),
        heartbeat: "h1",
        age: Duration::ZERO,
        backoff_remaining: Duration::ZERO,
        accepted_age: None,
    }
}
fn run(actors: u64, peers: &[Peer<'static>]) -> Decision<'static> {
    decide(
        local(actors),
        peers,
        "tenant/class/actor",
        PERIOD,
        &Budget::default(),
    )
}
fn forward(node: &'static str) -> Decision<'static> {
    Decision::Forward {
        node,
        reason: Reason::Lighter,
    }
}

#[test]
fn rooms_count_the_cap_the_floor_and_the_full_process() {
    // Alone (floor 0, limit = cap, process = actors): the cap's gap.
    assert_eq!(actor_room(30, 100, 0, 100, 30), 70);
    // Its own cap binds first, whatever the process has free.
    assert_eq!(actor_room(40, 50, 0, 1000, 40), 10);
    // A full process: no room above the floor...
    assert_eq!(actor_room(10, 100, 25, 100, 100), 15);
    assert_eq!(actor_room(30, 100, 25, 100, 100), 0);
    // ...but its floor still counts, capped by its own max.
    assert_eq!(actor_room(0, 10, 25, 100, 100), 10);
    // Another app holds most of the pool: what is left of it.
    assert_eq!(actor_room(5, 100, 0, 100, 90), 10);
    // At or above the cap (a lowered limit): 0, never negative.
    assert_eq!(actor_room(120, 100, 0, 100, 120), 0);
    assert_eq!(actor_room(u64::MAX, u64::MAX, 0, u64::MAX, u64::MAX), 0);
    // Sockets: the app's ceiling and the process's.
    assert_eq!(socket_room(100, 10, 1000, 500), 90);
    assert_eq!(socket_room(100, 10, 1000, 950), 50);
    assert_eq!(socket_room(100, 100, 1000, 100), 0);
    assert_eq!(socket_room(100, 10, 1000, 2000), 0);
    // Fills, rounded down; no room at all is full.
    assert_eq!(fill(30, 70), 300);
    assert_eq!(fill(1, 2), 333);
    assert_eq!(fill(0, 0), 1000);
    assert_eq!(fill(5, 0), 1000);
    assert_eq!(fill(0, 10), 0);
    assert_eq!(fill(u64::MAX, u64::MAX), 500);
    // The view's load turns into the decision's input as published.
    let load = Load {
        actors: 3,
        actor_room: Some(7),
        socket_room: None,
        ..Load::default()
    };
    let room = RoomLoad::from(load);
    assert_eq!((room.actor_room, room.socket_room), (Some(7), None));
}

#[test]
fn floor_and_strict_integer_band() {
    assert_eq!(run(199, &[peer("a", 0)]), Decision::Keep(Reason::Floor));
    assert_eq!(run(200, &[peer("a", 0)]), forward("a"));
    assert_eq!(run(500, &[peer("a", 400)]), Decision::Keep(Reason::Band));
    assert_eq!(run(501, &[peer("a", 400)]), Decision::Keep(Reason::Budget));
    assert_eq!(run(500, &[peer("a", 399)]), forward("a"));
    assert_eq!(run(500, &[peer("a", 401)]), Decision::Keep(Reason::Band));
}
#[test]
fn arrival_uses_live_capacity_verified_fill_and_wide_arithmetic() {
    assert_eq!(
        receive(load(39, 61), 500, true, None, PERIOD),
        Arrival::Accept
    );
    assert_eq!(
        receive(load(40, 60), 500, true, None, PERIOD),
        Arrival::Capacity
    );
    assert_eq!(
        receive(load(0, 1), 200, true, None, PERIOD),
        Arrival::Capacity
    );
    assert_eq!(
        receive(load(0, 0), 1000, true, None, PERIOD),
        Arrival::Capacity
    );
    assert_eq!(
        receive(load(u64::MAX, u64::MAX), 1000, true, None, PERIOD),
        Arrival::Accept
    );
    for s in [0, 199, 1001, u64::MAX] {
        assert_eq!(
            receive(load(0, 100), s, true, None, PERIOD),
            Arrival::InvalidMark
        );
    }
    assert_eq!(
        receive(load(0, 100), 500, false, None, PERIOD),
        Arrival::InvalidMark
    );
    let mut unknown = load(0, 100);
    unknown.actor_room = None;
    assert_eq!(receive(unknown, 500, true, None, PERIOD), Arrival::Capacity);
}

#[test]
fn no_return_filters_before_rendezvous_and_expires_at_three_periods() {
    let mut peers = [peer("a", 0), peer("b", 0), peer("c", 0), peer("d", 0)];
    let before = PERIOD * 3 - Duration::from_nanos(1);
    peers[2].accepted_age = Some(before);
    peers[3].accepted_age = Some(before);
    assert_eq!(
        decide(local(900), &peers, "k", PERIOD, &Budget::default()),
        forward("b")
    );
    peers[2].accepted_age = Some(PERIOD * 3);
    assert_eq!(
        decide(local(900), &peers, "k", PERIOD, &Budget::default()),
        forward("c")
    );
    assert_eq!(
        receive(load(0, 100), 500, true, Some(before), PERIOD),
        Arrival::NoReturn
    );
    assert_eq!(
        receive(load(0, 100), 500, true, Some(PERIOD * 3), PERIOD),
        Arrival::Accept
    );
}

#[test]
fn empty_self_and_disabled() {
    assert_eq!(run(900, &[]), Decision::Keep(Reason::NoCandidate));
    assert_eq!(
        run(900, &[peer("self", 0)]),
        Decision::Keep(Reason::NoCandidate)
    );
    let mut me = local(900);
    me.place = false;
    assert_eq!(
        decide(me, &[peer("a", 0)], "k", PERIOD, &Budget::default()),
        Decision::Keep(Reason::Disabled)
    );
}
#[test]
fn every_candidate_gate_and_missing_room_field() {
    for gate in 0..12 {
        let mut p = peer("a", 0);
        match gate {
            0 => p.app = "other",
            1 => p.live = false,
            2 => p.drain = None,
            3 => p.drain = Some(DrainState::Draining),
            4 => p.drain_requested = true,
            5 => p.suspected = true,
            6 => p.reachable = false,
            7 => p.place = false,
            8 => p.load = None,
            9 => p.load.as_mut().unwrap().actor_room = None,
            10 => p.load.as_mut().unwrap().socket_room = None,
            _ => p.backoff_remaining = Duration::from_nanos(1),
        }
        assert_eq!(
            run(900, &[p]),
            Decision::Keep(Reason::NoCandidate),
            "gate {gate}"
        );
    }
}
#[test]
fn freshness_is_three_periods_since_first_local_observation() {
    let mut p = peer("a", 0);
    p.age = Duration::from_secs(9) - Duration::from_nanos(1);
    assert_eq!(run(900, &[p]), forward("a"));
    p.age = Duration::from_secs(9);
    assert_eq!(run(900, &[p]), Decision::Keep(Reason::NoCandidate));
    p.age = Duration::from_secs(100);
    assert_eq!(run(900, &[p]), Decision::Keep(Reason::NoCandidate));
}
#[test]
fn sockets_skip_at_800_and_zero_capacity_is_full() {
    let mut p = peer("a", 0);
    p.load.as_mut().unwrap().load.sockets = 799;
    p.load.as_mut().unwrap().socket_room = Some(201);
    assert_eq!(run(900, &[p]), forward("a"));
    p.load.as_mut().unwrap().load.sockets = 800;
    p.load.as_mut().unwrap().socket_room = Some(200);
    assert_eq!(run(900, &[p]), Decision::Keep(Reason::NoCandidate));
    p.load.as_mut().unwrap().load.sockets = 0;
    p.load.as_mut().unwrap().socket_room = Some(0);
    assert_eq!(run(900, &[p]), Decision::Keep(Reason::NoCandidate));
    assert_eq!(
        run(
            900,
            &[Peer {
                load: Some(load(0, 0)),
                ..peer("a", 0)
            }]
        ),
        Decision::Keep(Reason::Band)
    );
}
/// Nodes replaced one after another, each under a new id: only the
/// credit of those still kept stays, whatever the history.
#[test]
fn budget_forgets_nodes_no_longer_kept() {
    let mut budget = Budget::default();
    for i in 0..50 {
        let node = format!("n{i}");
        budget.charge(&node, "h1");
        budget.retain(|n| n == node);
        assert_eq!(budget.len(), 1);
        assert_eq!(budget.sent(&node, "h1"), 1);
    }
    budget.retain(|_| false);
    assert!(budget.is_empty());
}

#[test]
fn budget_is_per_sender_per_peer_heartbeat_and_counts_all_place_nodes() {
    let mut budget = Budget::default();
    let peers = [
        peer("a", 0),
        Peer {
            reachable: false,
            ..peer("b", 0)
        },
        Peer {
            place: false,
            ..peer("old", 0)
        },
    ];
    // s=500, t=400, N=3 (unreachable still announces), budget=200.
    for _ in 0..200 {
        assert_eq!(
            decide(local(500), &peers, "k", PERIOD, &budget),
            forward("a")
        );
        budget.charge("a", "h1");
    }
    assert_eq!(
        decide(local(500), &peers, "k", PERIOD, &budget),
        Decision::Keep(Reason::Budget)
    );
    assert_eq!(
        decide(local(500), &peers, "k", PERIOD, &Budget::default()),
        forward("a")
    );
    let mut new = peers;
    new[0].heartbeat = "h2";
    assert_eq!(decide(local(500), &new, "k", PERIOD, &budget), forward("a"));
    budget.charge("a", "h2");
    assert_eq!(budget.sent("a", "h2"), 1);
    assert_eq!(budget.sent("b", "h1"), 0);
}
#[test]
fn estimated_fill_includes_credit_and_zero_share_keeps() {
    let mut budget = Budget::default();
    let peers = [peer("a", 399)];
    budget.charge("a", "h1");
    assert_eq!(
        decide(local(500), &peers, "k", PERIOD, &budget),
        Decision::Keep(Reason::Band)
    );
    let tiny = [Peer {
        load: Some(load(0, 1)),
        ..peer("a", 0)
    }];
    assert_eq!(
        decide(local(200), &tiny, "k", PERIOD, &Budget::default()),
        Decision::Keep(Reason::Budget)
    );
}
#[test]
fn top_two_rendezvous_then_lighter_then_weight_tie_break() {
    // Golden ordering for key k from cluster.rs's FNV-1a/SplitMix64:
    // c=17456704261063364620, d=11920790254621522076,
    // b=11900083111828364613, a=2473509447625721475.
    assert_eq!(weight("k", "a"), 2_473_509_447_625_721_475);
    assert_eq!(weight("k", "b"), 11_900_083_111_828_364_613);
    assert_eq!(weight("k", "c"), 17_456_704_261_063_364_620);
    assert_eq!(weight("k", "d"), 11_920_790_254_621_522_076);
    let mut peers = [peer("a", 0), peer("b", 0), peer("c", 300), peer("d", 300)];
    let choose = |p: &[Peer<'static>]| decide(local(900), p, "k", PERIOD, &Budget::default());
    assert_eq!(choose(&peers), forward("c"));
    peers.reverse();
    assert_eq!(choose(&peers), forward("c"));
    peers[0].load = Some(load(299, 701)); // d is lighter
    assert_eq!(choose(&peers), forward("d"));
    peers[0].place = false;
    peers[1].place = false; // filter BEFORE selecting the top two
    assert_eq!(choose(&peers), forward("b"));
    // Same eligible set gives same choice regardless of sender identity.
    let mut me = local(900);
    me.node = "another-sender";
    assert_eq!(
        decide(me, &peers, "k", PERIOD, &Budget::default()),
        choose(&peers)
    );
}
#[test]
fn exhausted_chosen_candidate_does_not_try_second() {
    let peers = [peer("a", 0), peer("b", 300)];
    let mut budget = Budget::default();
    for _ in 0..200 {
        budget.charge("a", "h1");
    }
    assert_eq!(
        decide(local(500), &peers, "k", PERIOD, &budget),
        Decision::Keep(Reason::Budget)
    );
}
#[test]
fn rates_and_sender_sockets_are_not_resident_pressure() {
    let peers = [peer("a", 0)];
    let mut me = local(199);
    me.load.load.sockets = u64::MAX;
    me.load.load.events_per_min = Some(u64::MAX);
    me.load.load.front_per_min = Some(u64::MAX);
    assert_eq!(
        decide(me, &peers, "k", PERIOD, &Budget::default()),
        Decision::Keep(Reason::Floor)
    );
    me.load = load(u64::MAX, u64::MAX);
    assert_eq!(
        decide(me, &peers, "k", PERIOD, &Budget::default()),
        forward("a")
    );
    // Wide intermediates: actors+room and actors*1000 both exceed u64.
    let huge = [Peer {
        load: Some(load(u64::MAX, u64::MAX)),
        ..peer("a", 0)
    }];
    assert_eq!(
        decide(local(900), &huge, "k", PERIOD, &Budget::default()),
        forward("a")
    );
}

#[test]
fn the_room_and_its_pusher_are_apart_by_default_both_ways() {
    let classes = ["directory", "edge", "pusher", "relay", "room"];
    assert_eq!(companion(&classes, "pusher"), Some("room"));
    assert_eq!(companion(&classes, "room"), Some("pusher"));
    assert_eq!(companion(&classes, "edge"), None);
    // Only with both classes in the version.
    assert_eq!(companion(&["room", "edge"], "room"), None);
    assert_eq!(companion(&["pusher"], "pusher"), None);
}

#[test]
fn apart_sends_only_when_the_companion_is_here_and_never_refuses() {
    let key = "default/pusher/lobby";
    // Not held here: wake here, as without the rule.
    assert_eq!(apart(false, &["a", "b"], key), None);
    // Held here: the rendezvous choice among the eligible peers, the
    // same one on every node and on every try.
    let chosen = apart(true, &["a", "b"], key).unwrap();
    assert_eq!(chosen, best(key, ["b", "a"].into_iter()).unwrap());
    assert_eq!(apart(true, &["b", "a"], key), Some(chosen));
    // One node alive, or every peer excluded: wake here (fallback).
    assert_eq!(apart(true, &[], key), None);
}

#[test]
fn a_drain_avoids_the_companions_node_unless_it_is_the_only_one() {
    let key = "default/pusher/lobby";
    for avoid in ["a", "b", "c"] {
        let chosen = peer_apart(&["a", "b", "c"], key, &[avoid]).unwrap();
        assert_ne!(chosen, avoid);
    }
    assert_eq!(peer_apart(&["a", "b", "c"], key, &["a", "b"]), Some("c"));
    // Without a companion's node, the plain rendezvous choice.
    assert_eq!(
        peer_apart(&["a", "b", "c"], key, &[]),
        best(key, ["a", "b", "c"].into_iter())
    );
    // Every peer holds a companion: still taken, by the plain choice.
    assert_eq!(peer_apart(&["a"], key, &["a"]), Some("a"));
    assert_eq!(peer_apart(&[], key, &["a"]), None);
}

fn asked(apart: &[(&str, &str)], spread: &[(&str, bool)]) -> Asked {
    Asked {
        apart: apart
            .iter()
            .map(|(c, o)| ((*c).to_owned(), (*o).to_owned()))
            .collect(),
        spread: spread
            .iter()
            .map(|(c, on)| ((*c).to_owned(), *on))
            .collect(),
    }
}

#[test]
fn nothing_asked_is_the_built_in_rules() {
    let none = Asked::default();
    assert!(none.is_empty());
    for classes in [
        &["directory", "edge", "pusher", "relay", "room"][..],
        &["room", "edge"],
        &["feed", "fan"],
    ] {
        for class in classes {
            assert_eq!(
                none.companion(classes, class).as_deref(),
                companion(classes, class)
            );
            assert_eq!(none.spreads(classes, class), spreads(classes, class));
        }
    }
}

#[test]
fn an_apart_entry_names_a_pair_of_the_apps_own_classes() {
    let classes = ["fan", "feed", "leaf", "pusher", "room"];
    // One entry, both ways; the built-in pair still holds beside it.
    let named = asked(&[("fan", "feed")], &[]);
    assert_eq!(named.companion(&classes, "fan").as_deref(), Some("feed"));
    assert_eq!(named.companion(&classes, "feed").as_deref(), Some("fan"));
    assert_eq!(named.companion(&classes, "leaf"), None);
    assert_eq!(named.companion(&classes, "pusher").as_deref(), Some("room"));
    assert_eq!(named.companion(&classes, "room").as_deref(), Some("pusher"));
    // `-` on either class of the built-in pair turns it off for both.
    for off in ["pusher", "room"] {
        let off = asked(&[(off, APART_NONE)], &[]);
        assert_eq!(off.companion(&classes, "pusher"), None);
        assert_eq!(off.companion(&classes, "room"), None);
    }
    // An entry for one of them, or naming one, replaces it for both.
    for other in [
        asked(&[("pusher", "feed")], &[]),
        asked(&[("feed", "pusher")], &[]),
    ] {
        assert_eq!(other.companion(&classes, "pusher").as_deref(), Some("feed"));
        assert_eq!(other.companion(&classes, "feed").as_deref(), Some("pusher"));
        assert_eq!(other.companion(&classes, "room"), None);
    }
    // A class the version lacks names nothing.
    let gone = asked(&[("fan", "gone")], &[]);
    assert_eq!(gone.companion(&classes, "fan"), None);
    assert_eq!(gone.companion(&["fan", "feed"], "feed"), None);
}

#[test]
fn a_spread_entry_is_for_any_class_and_turns_the_built_in_one_off() {
    let classes = ["edge", "leaf", "pusher", "room"];
    let said = asked(&[], &[("leaf", true), ("edge", false)]);
    assert!(said.spreads(&classes, "leaf"));
    assert!(!said.spreads(&classes, "edge"));
    assert!(!said.spreads(&classes, "room"));
    // Without the room and its pusher too, and only for a class of
    // the version.
    assert!(said.spreads(&["leaf"], "leaf"));
    assert!(!said.spreads(&["edge"], "leaf"));
}

#[test]
fn entries_are_checked_against_the_versions_classes() {
    let classes = ["fan", "feed", "leaf", "room"];
    let has = |c: &str| classes.contains(&c);
    for ok in [
        asked(&[("fan", "feed")], &[("leaf", true)]),
        // The same pair said from both sides.
        asked(&[("fan", "feed"), ("feed", "fan")], &[]),
        asked(&[("fan", APART_NONE), ("room", "leaf")], &[("fan", false)]),
    ] {
        assert_eq!(ok.check(has), Ok(()), "{ok:?}");
    }
    for (bad, class, why) in [
        (asked(&[("fan", "fan")], &[]), "fan", "not another class"),
        (asked(&[("fan", "gone")], &[]), "fan", "not another class"),
        (asked(&[("gone", "fan")], &[]), "gone", "does not have"),
        (asked(&[], &[("gone", true)]), "gone", "does not have"),
        // One companion per class.
        (
            asked(&[("fan", "room"), ("feed", "room")], &[]),
            "feed",
            "one class at most",
        ),
        (
            asked(&[("fan", "feed"), ("feed", "leaf")], &[]),
            "feed",
            "one class at most",
        ),
        (
            asked(&[("fan", "feed"), ("feed", APART_NONE)], &[]),
            "feed",
            "apart from no class",
        ),
    ] {
        let (at, said) = bad.check(has).unwrap_err();
        assert_eq!(at, class, "{bad:?}");
        assert!(said.contains(why), "{bad:?}: {said}");
    }
    // One rule for a class: not spread and kept apart, by an entry on
    // it, by one that names it, or by the built-in pair.
    let both = ["fan", "feed", "pusher", "room"];
    for (bad, class) in [
        (asked(&[("fan", "feed")], &[("fan", true)]), "fan"),
        (asked(&[("fan", "feed")], &[("feed", true)]), "feed"),
        (asked(&[], &[("room", true)]), "room"),
    ] {
        let (at, said) = bad.check(|c| both.contains(&c)).unwrap_err();
        assert_eq!(at, class, "{bad:?}");
        assert!(said.contains("one of the two rules"), "{bad:?}: {said}");
    }
    for ok in [
        asked(&[("fan", "feed")], &[("fan", false)]),
        asked(&[("room", APART_NONE)], &[("room", true)]),
    ] {
        assert_eq!(ok.check(|c| both.contains(&c)), Ok(()), "{ok:?}");
    }
    // The built-in edge, paired by an entry: kept apart, not spread.
    let edge = asked(&[("edge", "fan")], &[]);
    let with_edge = ["edge", "fan", "pusher", "room"];
    assert!(spreads(&with_edge, "edge"));
    assert!(!edge.spreads(&with_edge, "edge"));
    assert_eq!(edge.companion(&with_edge, "edge").as_deref(), Some("fan"));
    // What a deploy keeps when a class goes.
    let all = asked(
        &[("fan", "feed"), ("leaf", APART_NONE), ("room", "leaf")],
        &[("leaf", true), ("fan", false)],
    );
    assert_eq!(
        all.kept(|c| c != "feed"),
        asked(
            &[("leaf", APART_NONE), ("room", "leaf")],
            &[("leaf", true), ("fan", false)]
        )
    );
    assert_eq!(
        all.kept(|c| c != "leaf"),
        asked(&[("fan", "feed")], &[("fan", false)])
    );
}

#[test]
fn only_the_sdks_edge_spreads_and_only_beside_the_room_and_its_pusher() {
    let classes = ["directory", "edge", "pusher", "relay", "room"];
    assert!(spreads(&classes, "edge"));
    for class in ["room", "pusher", "relay", "directory"] {
        assert!(!spreads(&classes, class), "{class}");
    }
    // An app's own class named edge, without the broadcast pair.
    assert!(!spreads(&["edge", "room"], "edge"));
    assert!(!spreads(&["edge", "pusher"], "edge"));
    assert!(!spreads(&["edge"], "edge"));
    // The pair without an edge class: nothing spreads.
    assert!(!spreads(&["pusher", "room"], "edge"));
}

#[test]
fn spread_is_one_choice_over_every_live_node_whichever_node_wakes_it() {
    let nodes = ["a", "b", "c"];
    let mut on = std::collections::BTreeSet::new();
    for k in 1..=12 {
        let key = format!("default/edge/lobby.e{k}");
        let target = best(&key, nodes.into_iter()).unwrap();
        on.insert(target);
        for here in nodes {
            let eligible: Vec<&str> = nodes.into_iter().filter(|n| *n != here).collect();
            let sent = spread(here, &eligible, &key);
            // Woken on its choice: here. Elsewhere: sent to it, from
            // every node alike.
            assert_eq!(sent.unwrap_or(here), target, "{key} from {here}");
            assert_eq!(sent.is_none(), here == target);
        }
    }
    // A room's edges land on more than one node.
    assert!(on.len() >= 2, "{on:?}");
}

#[test]
fn spread_wakes_here_with_no_peer_and_skips_excluded_peers() {
    let key = "default/edge/lobby.e1";
    // One node alive, or every peer draining or suspected: here.
    assert_eq!(spread("a", &[], key), None);
    // A peer excluded (draining, suspected) is never chosen: the choice
    // is made over the others and this node.
    for excluded in ["b", "c"] {
        let eligible: Vec<&str> = ["b", "c"].into_iter().filter(|p| *p != excluded).collect();
        assert_ne!(spread("a", &eligible, key), Some(excluded));
        assert_eq!(
            spread("a", &eligible, key).unwrap_or("a"),
            best(key, eligible.iter().copied().chain(["a"])).unwrap()
        );
    }
}
