use super::*;
use crate::app_format::floor::Unknown;

const NOW: u64 = 1_700_000_000_000;
const HORIZON: u64 = 10_000;

fn v(major: u32, minor: u32) -> Minor {
    Minor { major, minor }
}

/// A heartbeat of `id` for `acme/shop` at `version`, in `state` (`live`,
/// `released`, `fenced`), announcing `words`.
fn node_body(id: &str, version: &str, state: &str, words: &str) -> Vec<u8> {
    node_body_of("acme/shop", id, version, state, words)
}

fn node_body_of(app: &str, id: &str, version: &str, state: &str, words: &str) -> Vec<u8> {
    format!(
        "wasmkeep-node 3\n{state} beef\n{NOW}\n{id}\nhttp://{id}\n{version}\n{app}\n\n\nserving\n\n{words}\n"
    )
    .into_bytes()
}

fn node(id: &str, version: &str, state: &str, words: &str) -> NodeInfo {
    NodeInfo::decode(&node_body(id, version, state, words)).unwrap()
}

fn live(id: &str, version: &str) -> NodeInfo {
    node(id, version, "live", "take front")
}

/// `minor`'s first patch, as a node writes it.
fn patch(minor: Minor) -> String {
    format!("{minor}.0")
}

#[test]
fn this_build_has_a_minor_version() {
    assert_eq!(
        Minor::of_node_version(crate::VERSION),
        Some(this_minor().unwrap())
    );
    assert_eq!(
        Minor::of_version(crate::version_tests::RELEASE),
        Some(this_minor().unwrap())
    );
}

/// ADR 0046: a version with a `peer-held` class (manifest 9) is refused
/// beside a live node without `witness` (named), then on an app that writes
/// version 1 records, each naming what to do; accepted once both hold.
#[test]
fn a_peer_held_deploy_names_what_blocks_it() {
    use crate::app_format::AppFormat;
    let nine = manifest_format(9).unwrap();
    assert_eq!(nine.since, v(0, 12));
    let every = "take front ends flush rate_limits assets apart recorded-head";
    let new = node("new", "0.12.0", "live", &format!("{every} witness"));
    let quiet = node("quiet", "0.12.0", "live", every);
    let rh = Ok(AppFormat::RecordedHead);
    // A node without the word: no cluster listener, or the word withheld.
    let e = peer_held(Ok(Some(v(0, 12))), [&new, &quiet], rh.clone()).unwrap_err();
    let text = e.to_string();
    assert!(
        text.contains("quiet (0.12.0)")
            && text.contains("cluster listener")
            && text.contains("--no-witness"),
        "{text}"
    );
    // Version 1 records: `app format --enable`.
    let e = peer_held(Ok(Some(v(0, 12))), [&new], Ok(AppFormat::Version1)).unwrap_err();
    assert_eq!(e, PeerHeldBlocked::Version1);
    assert!(
        e.to_string().contains("wasmkeep app format --enable"),
        "{e}"
    );
    let e = peer_held(
        Ok(Some(v(0, 12))),
        [&new],
        Err(crate::app_format::Unknown { len: 3 }),
    )
    .unwrap_err();
    assert_eq!(e, PeerHeldBlocked::FormatUnreadable { len: 3 });
    assert!(matches!(
        peer_held(Err(Unknown { len: 1 }), [&new], rh.clone()),
        Err(PeerHeldBlocked::Gate(Blocked::FloorUnreadable { len: 1 }))
    ));
    assert_eq!(peer_held(Ok(Some(v(0, 12))), [&new], rh.clone()), Ok(()));
    assert_eq!(peer_held(Ok(Some(v(0, 13))), [&new], rh), Ok(()));
}

/// ADR 0051, section 9: this build seals state, from the release on that every form of it
/// is gated on. That number stays: an app is sealed only above it.
#[test]
fn state_is_sealed_from_one_release_on() {
    const { assert!(STATE_SEALING_BUILT) };
    assert_eq!(STATE_SEALING_RELEASE, v(0, 22));
    for form in ["wasmkeep-sealed 1", "wasmkeep-state-key 1"] {
        assert_eq!(format(form).unwrap().since, STATE_SEALING_RELEASE);
    }
}

/// ADR 0043, section 5: a node of N beside N-2, N-1, N, N+1 and N+2,
/// another major version, and a version line that does not parse. Run for
/// this build's version and for others, so the next version bump keeps it.
#[test]
fn a_version_runs_beside_the_one_before_and_the_one_after() {
    for this in [this_minor().unwrap(), v(0, 9), v(0, 10), v(1, 3)] {
        let at = |minor: u32| patch(v(this.major, minor));
        for (other, ok) in [
            (at(this.minor - 2), false),
            (at(this.minor - 1), true),
            (at(this.minor), true),
            (format!("{}+0a1b2c3d4e5f", at(this.minor)), true),
            (at(this.minor + 1), true),
            (at(this.minor + 2), false),
            (patch(v(this.major + 1, this.minor)), false),
            ("1".to_owned(), false),
            ("0.9".to_owned(), false),
            (String::new(), false),
        ] {
            let found = skew(this, [&live("old", &other)]);
            assert_eq!(found.is_empty(), ok, "{this} beside {other:?}: {found:?}");
            if let Some(why) = found.first() {
                assert!(why.contains("`old`"), "names the node: {why}");
                assert!(why.contains(&format!("`{other}`")), "and its line: {why}");
            }
        }
        // Each offender is named.
        let (low, high) = (at(this.minor - 2), at(this.minor + 2));
        let nodes = [
            live("a", &low),
            live("b", &at(this.minor)),
            live("c", &high),
        ];
        let found = skew(this, &nodes);
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found[0].contains("`a`") && found[1].contains("`c`"));
    }
    let why = &skew(v(0, 9), [&live("n1", "0.7.3")])[0];
    assert_eq!(
        why,
        "node `n1` runs `0.7.3`; this version (0.9) runs only beside 0.8 to 0.10. Upgrade one \
         minor version at a time, or stop every node and start them all on one version"
    );
}

/// The registered nodes of `acme/shop` as a start or a command judges them.
fn judged(nodes: &[NodeInfo], now_ms: u64) -> Vec<NodeVersion> {
    assess("acme/shop", Ok(None), nodes, now_ms, HORIZON).nodes
}

/// Section 3: with every other node stopped for sure, a node starts over any floor from the
/// oldest on, whatever its nodes last ran: also over an upgrade that was never finalized (a
/// floor of 0.27, nodes that last ran 0.28).
#[test]
fn an_app_whose_nodes_all_stopped_starts_from_the_oldest_floor_on() {
    let this = v(0, 29);
    let later = NOW + 60_000;
    let stopped = |version: &str| {
        judged(
            &[
                node("a", version, "released", "take"),
                node("b", version, "fenced", "take"),
            ],
            later,
        )
    };
    for minor in floor::OLDEST.minor..=30 {
        for ran in ["0.19.1", "0.27.0", "0.28.0", "0.29.0"] {
            let got = starts_over(Some(v(0, minor)), this, true, &stopped(ran));
            assert_eq!(got, Ok(()), "floor 0.{minor}, last ran {ran}");
        }
        // The only node, started again in its place.
        assert_eq!(starts_over(Some(v(0, minor)), this, true, &[]), Ok(()));
    }
    // Below the oldest, and over a major version, nothing is assumed.
    for (floor, this, way) in [
        (Some(v(0, 18)), this, "Start it once on 0.19"),
        (None, this, "Start it once on 0.19"),
        (Some(v(0, 29)), v(1, 0), "with a release of 0.x"),
    ] {
        let why = starts_over(floor, this, true, &stopped("0.18.0")).unwrap_err();
        assert!(why.contains(way), "{why}");
        // No node ever registered: nothing ran the app.
        assert_eq!(starts_over(floor, this, false, &[]), Ok(()));
    }
}

/// Section 3: over a floor of N-1 or N a node older than that is there only if it read the floor
/// before the raise. Out of sight it may come back, and `skew` does not see it.
#[test]
fn a_node_older_than_the_floor_that_is_out_of_sight_refuses_a_start() {
    let this = v(0, 29);
    let gone = |version: &str, state: &str, floor: u32| {
        let nodes = judged(&[node("gone", version, state, "take")], NOW + HORIZON + 1);
        starts_over(Some(v(0, floor)), this, true, &nodes)
    };
    for floor in [28, 29] {
        let why = gone("0.27.0", "live", floor).unwrap_err();
        assert!(
            why.contains("gone (0.27.0)") && why.contains("`wasmkeep cluster fence <id>`"),
            "{why}"
        );
        assert_eq!(gone("0.27.0", "released", floor), Ok(()));
        // The other node of a rolling upgrade.
        for version in ["0.28.0", "0.29.0", "0.30.0"] {
            assert_eq!(gone(version, "live", floor), Ok(()), "{version}");
        }
    }
}

/// Section 3: a floor more than one minor version below, and a node that runs: only nodes of
/// this version may. Each other one is named, with both ways on.
#[test]
fn a_floor_far_below_is_no_start_beside_a_node_of_another_version() {
    let this = v(0, 29);
    let beside = |version: &str, floor: u32| {
        let nodes = judged(
            &[
                node("same", "0.29.1", "live", "take"),
                node("other", version, "live", "take"),
            ],
            NOW,
        );
        starts_over(Some(v(0, floor)), this, true, &nodes)
    };
    assert_eq!(beside("0.29.0", 27), Ok(()));
    for version in ["0.27.0", "0.28.0", "0.30.0", "nine"] {
        let why = beside(version, 27).unwrap_err();
        assert!(
            why.contains("upgrade floor is 0.27")
                && why.contains(&format!("other ({version})"))
                && !why.contains("same")
                && why.contains("stop every node"),
            "{why}"
        );
        // One below: the skew check alone answers.
        assert_eq!(beside(version, 28), Ok(()), "{version}");
    }
    let why = beside("0.28.0", 27).unwrap_err();
    assert!(
        why.contains("`wasmkeep cluster upgrade finalize` with the `wasmkeep` of 0.28"),
        "{why}"
    );
}

/// Section 3: stale is not stopped. A node of another version whose lease was neither released
/// nor fenced for long enough may still act, and may come back: named, with the fence.
#[test]
fn a_floor_far_below_is_no_start_while_an_older_node_may_still_act() {
    let (this, floor) = (v(0, 29), Some(v(0, 27)));
    let at = |version: &str, state: &str, after_ms: u64| {
        let nodes = judged(&[node("gone", version, state, "take")], NOW + after_ms);
        starts_over(floor, this, true, &nodes)
    };
    for (version, state, after) in [
        ("0.27.0", "live", HORIZON + 1),
        ("0.27.0", "live", 86_400_000),
        ("0.28.0", "live", 86_400_000),
        ("0.27.0", "fenced", 1_000),
    ] {
        let why = at(version, state, after).unwrap_err();
        assert!(
            why.contains(&format!("gone ({version})"))
                && why.contains("`wasmkeep cluster fence <id>`"),
            "{why}"
        );
    }
    assert_eq!(at("0.27.0", "fenced", 15_000), Ok(()));
    assert_eq!(at("0.27.0", "released", 0), Ok(()));
    // One of this version that crashed is any crashed node: its actors wait for its lease.
    assert_eq!(at("0.29.0", "live", 86_400_000), Ok(()));
}

/// Section 2: a gated format needs both halves, the floor and every live
/// node's words. Every pair, a live node without the word above the
/// floor included.
#[test]
fn a_gate_needs_the_floor_and_every_live_word() {
    let new = Format {
        name: "wasmkeep-next 1",
        since: v(0, 9),
        rule: Rule::Gate(&["place", "traces"]),
        unknown: "",
    };
    let with = node("a", "0.9.0", "live", "take traces place");
    let without_word = node("b", "0.9.0", "live", "take traces");
    let all = [with.clone()];
    let one_lacks = [with.clone(), without_word.clone()];
    let none: [NodeInfo; 0] = [];
    let floors: [Result<Option<Minor>, Unknown>; 4] = [
        Ok(None),
        Ok(Some(v(0, 8))),
        Ok(Some(v(0, 9))),
        Ok(Some(v(0, 10))),
    ];
    for floor in floors {
        let low = floor::in_force(floor.clone().unwrap()) < v(0, 9);
        for nodes in [&all[..], &one_lacks[..], &none[..]] {
            let got = gate(&new, floor.clone(), nodes);
            let lacking = nodes.len() == 2;
            match (low, lacking) {
                // The floor is named first: finalize comes before words.
                (true, _) => assert_eq!(
                    got,
                    Err(Blocked::Floor {
                        format: "wasmkeep-next 1",
                        needs: v(0, 9),
                        floor: v(0, 8),
                    })
                ),
                (false, true) => assert_eq!(
                    got,
                    Err(Blocked::Nodes {
                        format: "wasmkeep-next 1",
                        word: "place",
                        nodes: vec!["b".to_owned()],
                    })
                ),
                (false, false) => assert_eq!(got, Ok(())),
            }
        }
    }
    // A format gated on the floor alone has no word to keep it from a
    // live older node (one that started while the floor was written): its
    // version does. One whose version does not parse blocks too.
    let floor_only = Format {
        name: "wasmkeep-next 2",
        since: v(0, 9),
        rule: Rule::Gate(&[]),
        unknown: "",
    };
    let late = node("late", "0.8.1", "live", "take traces place");
    let odd = node("odd", "nine", "live", "take traces place");
    assert_eq!(gate(&floor_only, Ok(Some(v(0, 9))), &all[..]), Ok(()));
    let blocked = gate(&floor_only, Ok(Some(v(0, 9))), [&with, &late, &odd]).unwrap_err();
    assert_eq!(
        blocked,
        Blocked::OlderNodes {
            format: "wasmkeep-next 2",
            needs: v(0, 9),
            nodes: vec!["late (0.8.1)".to_owned(), "odd (nine)".to_owned()],
        }
    );
    assert!(blocked.to_string().contains("late (0.8.1)"), "{blocked}");
    // The same for a format with words: the older node is named for its
    // version before its words.
    assert!(matches!(
        gate(&new, Ok(Some(v(0, 9))), [&with, &late]),
        Err(Blocked::OlderNodes { .. })
    ));
    // An unreadable floor: nothing gated is written.
    assert_eq!(
        gate(&new, Err(Unknown { len: 7 }), &all[..]),
        Err(Blocked::FloorUnreadable { len: 7 })
    );
    let why = gate(&new, Ok(None), &all[..]).unwrap_err().to_string();
    assert!(why.contains("finalize") && why.contains("0.9"), "{why}");
    let why = gate(&new, Ok(Some(v(0, 9))), &one_lacks[..])
        .unwrap_err()
        .to_string();
    assert_eq!(
        why,
        "wasmkeep-next 1 needs `place` on every live node; without it: b. Such a node is not \
         ready yet, or runs without a setting or a key that this needs: wait until it is ready, \
         restart it with what is missing, or stop it; then try again"
    );
}

/// Sections 3 and 5, the CLI: a writer refuses under a floor above its
/// version, an unreadable floor, and a live node outside its range.
#[test]
fn a_writer_older_than_the_cluster_is_refused() {
    let nodes = [live("a", "0.9.0")];
    assert_eq!(writer(v(0, 9), Ok(None), &nodes), Ok(()));
    assert_eq!(writer(v(0, 9), Ok(Some(v(0, 9))), &nodes), Ok(()));
    assert_eq!(writer(v(0, 8), Ok(None), &nodes), Ok(()));
    let why = writer(v(0, 8), Ok(Some(v(0, 9))), &nodes).unwrap_err();
    assert!(why.contains("older than the cluster"), "{why}");
    assert!(why.contains("0.9") && why.contains("0.8"), "{why}");
    let why = writer(v(0, 9), Err(Unknown { len: 3 }), &nodes).unwrap_err();
    assert!(why.contains("unreadable (3 bytes)"), "{why}");
    let why = writer(v(0, 11), Ok(Some(v(0, 9))), &nodes).unwrap_err();
    assert!(why.contains("node `a` runs `0.9.0`"), "{why}");
    // Each refusal says which `wasmkeep` may write instead.
    assert!(
        why.ends_with(
            "Use a `wasmkeep` within one minor version of every live node, and not older than \
             the app's upgrade floor"
        ),
        "{why}"
    );
    let why = writer(v(0, 8), Ok(Some(v(0, 9))), &nodes).unwrap_err();
    assert!(
        why.ends_with(
            "Use a `wasmkeep` of 0.9 or later, within one minor version of every live node"
        ),
        "{why}"
    );
}

fn status(floor: Result<Option<Minor>, Unknown>, nodes: &[NodeInfo]) -> AppUpgrade {
    assess("acme/shop", floor, nodes, NOW, HORIZON)
}

/// Section 4: one state per app, from the floor and the live nodes.
#[test]
fn an_upgrade_has_one_state() {
    let a8 = live("a", "0.8.1");
    let b8 = live("b", "0.8.1");
    let a9 = live("a", "0.9.0");
    let b9 = live("b", "0.9.2+0a1b2c3d4e5f");
    let stopped8 = node("gone", "0.8.1", "released", "take");
    let other_app = {
        let mut n = live("x", "0.3.0");
        n.app = "acme/blog".to_owned();
        n
    };

    let s = status(Ok(None), &[a8.clone(), b8.clone(), other_app.clone()]);
    assert_eq!(s.state, State::OneVersion);
    assert_eq!(s.nodes.len(), 2, "another app's node is not this app's");
    assert_eq!(s.floor_text(), "none (0.8)");
    assert!(s.blocks.is_empty());
    assert_eq!(s.state.exit_code(), 0);

    let s = status(Ok(None), &[a9.clone(), b8.clone(), stopped8.clone()]);
    assert_eq!(s.state, State::Mixed);
    assert_eq!(s.blocks, ["b"], "the older live node blocks a finalize");
    assert_eq!(s.detail, "b (0.8.1) on 0.8, a (0.9.0) on 0.9");
    assert_eq!(s.state.exit_code(), 3);

    let s = status(Ok(None), &[a9.clone(), b9.clone(), stopped8.clone()]);
    assert_eq!(s.state, State::FinalizePending);
    assert!(s.blocks.is_empty(), "a stopped older node blocks nothing");
    assert!(s.detail.contains("finalize"), "{}", s.detail);
    assert_eq!(s.state.exit_code(), 3);
    assert_eq!(
        s.line(),
        format!(
            "acme/shop: floor none (0.8), finalize pending: {}",
            s.detail
        )
    );

    let s = status(Ok(Some(v(0, 9))), &[a9.clone(), b9.clone()]);
    assert_eq!(s.state, State::OneVersion);
    assert_eq!(s.floor_text(), "0.9");

    let s = status(Ok(Some(v(0, 9))), std::slice::from_ref(&stopped8));
    assert_eq!(s.state, State::NoLiveNode);
    assert_eq!(s.state.exit_code(), 3);

    // Something the skew check refuses, named.
    let s = status(Ok(None), &[live("a", "0.10.0"), b8.clone()]);
    assert_eq!(s.state, State::Refused);
    assert!(s.detail.contains("b (0.8.1)") && s.detail.contains("a (0.10.0)"));
    assert_eq!(s.state.exit_code(), 1);
    let s = status(Ok(None), &[a9.clone(), live("odd", "nine")]);
    assert_eq!(s.state, State::Refused);
    assert!(s.detail.contains("odd (nine)"), "{}", s.detail);
    assert_eq!(s.blocks, ["odd"]);
    let s = status(Err(Unknown { len: 5 }), std::slice::from_ref(&a9));
    assert_eq!(s.state, State::Refused);
    assert_eq!(s.floor_text(), "unreadable (5 bytes)");
    assert_eq!(s.floor_in_force(), None);
}

/// ADR 0043, "Not settled" 7, as decided: a live node below the floor is
/// a state of its own. It is what a node that got no answer on its second
/// floor read and keeps checking looks like once the floor is above it,
/// and what a node that passed that read before the floor was written
/// looks like; the bucket does not tell them apart, so the state names
/// both and points at the node's readiness.
#[test]
fn a_live_node_below_the_floor_is_named_apart() {
    let s = status(
        Ok(Some(v(0, 9))),
        &[live("a", "0.9.0"), live("late", "0.8.1")],
    );
    assert_eq!(s.state, State::BelowFloor);
    assert_eq!(s.state.as_str(), "node below the floor");
    assert_eq!(s.state.exit_code(), 1);
    assert_eq!(s.blocks, ["late"]);
    assert!(
        s.detail
            .starts_with("late (0.8.1) live below the floor 0.9")
    );
    assert!(
        s.detail.contains("got no answer on its floor read")
            && s.detail.contains("keeps checking without serving")
            && s.detail.contains("readiness"),
        "{}",
        s.detail
    );
    // Before the floor is written the same node is an older live node:
    // the app is mixed, and it blocks the finalize.
    let s = status(Ok(None), &[live("a", "0.9.0"), live("late", "0.8.1")]);
    assert_eq!(s.state, State::Mixed);
    assert_eq!(s.blocks, ["late"]);
    // Alone under the floor too.
    let s = status(Ok(Some(v(0, 9))), &[live("late", "0.8.1")]);
    assert_eq!(s.state, State::BelowFloor);
}

/// Section 4, steps 1 to 3: each precondition of a finalize.
#[test]
fn finalize_is_refused_for_each_precondition() {
    let a9 = live("a", "0.9.0");
    let b9 = live("b", "0.9.1");
    let check =
        |target, floor, nodes: &[NodeInfo]| finalize_check(target, &status(floor, nodes), &[]);
    let both = [a9.clone(), b9.clone()];
    assert_eq!(
        check(v(0, 9), Ok(None), &both),
        Ok(Finalize::Raise(None, v(0, 9)))
    );
    assert_eq!(
        check(v(0, 9), Ok(Some(v(0, 8))), &both),
        Ok(Finalize::Raise(Some(v(0, 8)), v(0, 9)))
    );
    // Already there: idempotent, whatever is live.
    assert_eq!(
        check(v(0, 9), Ok(Some(v(0, 9))), &[]),
        Ok(Finalize::Already(v(0, 9)))
    );
    // An older live node, named with its version.
    let mixed = [a9.clone(), live("old", "0.8.1"), live("older", "0.8.0")];
    let refused = check(v(0, 9), Ok(None), &mixed).unwrap_err();
    assert_eq!(
        refused,
        FinalizeRefusal::OlderLive {
            target: v(0, 9),
            nodes: "old (0.8.1), older (0.8.0)".to_owned(),
        }
    );
    assert_eq!(
        refused.to_string(),
        "live nodes are older than 0.9: old (0.8.1), older (0.8.0). Upgrade or stop each of \
         them, then finalize"
    );
    // One whose version does not parse counts as older.
    assert!(matches!(
        check(v(0, 9), Ok(None), &[a9.clone(), live("odd", "nine")]),
        Err(FinalizeRefusal::OlderLive { nodes, .. }) if nodes == "odd (nine)"
    ));
    // A newer live node: that version's CLI finalizes.
    let refused = check(v(0, 9), Ok(None), &[a9.clone(), live("new", "0.10.0")]).unwrap_err();
    assert!(
        matches!(&refused, FinalizeRefusal::NewerLive { nodes, .. } if nodes == "new (0.10.0)")
    );
    assert!(refused.to_string().contains("that version's `wasmkeep`"));
    // No live node and a stopped older one: the offline finalize is
    // refused (see `the_offline_finalize_needs_every_lease_stopped_at_the_target`).
    assert!(matches!(
        check(v(0, 9), Ok(None), &[node("gone", "0.8.1", "released", "")]),
        Err(FinalizeRefusal::OlderStopped { .. })
    ));
    // An older lease still `live` but stale is not a stopped node: it
    // may be cut off or slow, and still act. Refused, naming the fence;
    // fenced or released, it is stopped for sure.
    let stale = |state: &str| {
        let mut n = node("cut", "0.8.1", state, "take");
        n.written_at_ms = NOW - 3_600_000;
        n
    };
    let refused = check(v(0, 9), Ok(None), &[a9.clone(), stale("live")]).unwrap_err();
    assert_eq!(
        refused,
        FinalizeRefusal::OlderNotStopped {
            target: v(0, 9),
            nodes: "cut (0.8.1)".to_owned(),
            ids: "cut".to_owned(),
        }
    );
    assert!(
        refused
            .to_string()
            .contains("run `wasmkeep cluster fence <id>` for each (cut)"),
        "{refused}"
    );
    let s = status(Ok(None), &[a9.clone(), stale("live")]);
    assert_eq!(s.state, State::FinalizePending);
    assert_eq!(s.blocks, ["cut"], "it blocks the finalize all the same");
    for stopped in ["fenced", "released"] {
        assert_eq!(
            check(v(0, 9), Ok(None), &[a9.clone(), stale(stopped)]),
            Ok(Finalize::Raise(None, v(0, 9))),
            "{stopped}"
        );
    }
    // A fence proves a stop only once it is a lease's ttl plus grace
    // (15 s) past the node's last write: until then the fenced process
    // may still act. A release is a clean stop at once.
    let fenced_at = |ago: u64| {
        let mut n = node("cut", "0.8.1", "fenced", "take");
        n.written_at_ms = NOW - ago;
        n
    };
    assert!(matches!(
        check(v(0, 9), Ok(None), &[a9.clone(), fenced_at(14_999)]),
        Err(FinalizeRefusal::OlderNotStopped { .. })
    ));
    assert_eq!(
        check(v(0, 9), Ok(None), &[a9.clone(), fenced_at(15_000)]),
        Ok(Finalize::Raise(None, v(0, 9)))
    );
    assert_eq!(
        check(
            v(0, 9),
            Ok(None),
            &[a9.clone(), node("gone", "0.8.1", "released", "take")]
        ),
        Ok(Finalize::Raise(None, v(0, 9)))
    );
    // The floor above this CLI, and an unreadable one.
    assert_eq!(
        check(v(0, 9), Ok(Some(v(0, 10))), &both),
        Err(FinalizeRefusal::FloorAbove {
            floor: v(0, 10),
            target: v(0, 9)
        })
    );
    assert_eq!(
        check(v(0, 9), Err(Unknown { len: 4 }), &both),
        Err(FinalizeRefusal::Unreadable { len: 4 })
    );
}

/// Section 4, the offline finalize (decided on 2026-11-27, was "Not
/// settled" 10): with no node of the app live, accepted only when the
/// app has registered leases, every one stopped for sure and naming the
/// target or a later version, and no object under `nodes/` fails to
/// decode.
#[test]
fn the_offline_finalize_needs_every_lease_stopped_at_the_target() {
    let check = |floor, nodes: &[NodeInfo], unread: &[&str]| {
        finalize_check(v(0, 9), &status(floor, nodes), unread)
    };
    let released = |id: &str, version: &str| node(id, version, "released", "take");
    let fenced = |id: &str, version: &str, ago: u64| {
        let mut n = node(id, version, "fenced", "take");
        n.written_at_ms = NOW - ago;
        n
    };
    // Every lease released or fenced, at 0.9 or later: raised, from no
    // record or from an older one.
    let stopped = [
        released("a", "0.9.0"),
        fenced("b", "0.9.2", 60_000),
        released("c", "0.10.0"),
    ];
    assert_eq!(
        check(Ok(None), &stopped, &[]),
        Ok(Finalize::Raise(None, v(0, 9)))
    );
    assert_eq!(
        check(Ok(Some(v(0, 8))), &stopped, &[]),
        Ok(Finalize::Raise(Some(v(0, 8)), v(0, 9)))
    );
    // One lease of 0.8, released: the app may last have run there.
    let older = [released("a", "0.9.0"), released("old", "0.8.1")];
    let refused = check(Ok(None), &older, &[]).unwrap_err();
    assert_eq!(
        refused,
        FinalizeRefusal::OlderStopped {
            target: v(0, 9),
            nodes: "old (0.8.1)".to_owned(),
            released: "old".to_owned(),
            fenced: String::new(),
        }
    );
    // Released: `cluster forget` removes it, and the message says so.
    let text = refused.to_string();
    assert_eq!(
        text,
        "no node of this app is live, and stopped nodes name a version older than 0.9: old \
         (0.8.1). Without a live node, every lease of the app must name 0.9 or a later version. \
         Released (old): start the app once on 0.9 (a node started under its id replaces its \
         lease), then finalize; or, for a node that will not serve the app again, remove its \
         lease with `wasmkeep cluster forget <id>`. Or delete the app."
    );
    // Fenced: `cluster forget` refuses a fenced lease, so the message
    // names a live node of the target, or a node under that id.
    let fenced_old = [released("a", "0.9.0"), fenced("cut", "0.8.1", 60_000)];
    let refused = check(Ok(None), &fenced_old, &[]).unwrap_err();
    assert!(matches!(
        &refused,
        FinalizeRefusal::OlderStopped { released, fenced, .. }
            if released.is_empty() && fenced == "cut"
    ));
    let text = refused.to_string();
    assert!(
        text.contains(
            "Fenced (cut), which `cluster forget` does not remove: start a node of the app on 0.9 \
             and finalize while it is live, or start a node of 0.9 under that id to replace its \
             lease."
        ) && !text.contains("Released (")
            && text.ends_with(" Or delete the app."),
        "{text}"
    );
    // Both: one way out each.
    let both = [released("old", "0.8.1"), fenced("cut", "0.8.0", 60_000)];
    let text = check(Ok(None), &both, &[]).unwrap_err().to_string();
    assert!(
        text.contains("old (0.8.1), cut (0.8.0)")
            && text.contains("Released (old)")
            && text.contains("Fenced (cut)"),
        "{text}"
    );
    // One whose version does not parse counts as older.
    assert!(matches!(
        check(Ok(None), &[released("odd", "nine")], &[]),
        Err(FinalizeRefusal::OlderStopped { nodes, .. }) if nodes == "odd (nine)"
    ));
    // An object under `nodes/` that does not decode: refused, named.
    let refused = check(Ok(None), &stopped, &["nodes/x"]).unwrap_err();
    assert_eq!(
        refused,
        FinalizeRefusal::Undecodable {
            target: v(0, 9),
            keys: "nodes/x".to_owned(),
        }
    );
    assert!(
        refused.to_string().contains("delete each object"),
        "{refused}"
    );
    // Beside a live node, the undecodable object is not this rule's.
    assert_eq!(
        check(Ok(None), &[live("a", "0.9.0")], &["nodes/x"]),
        Ok(Finalize::Raise(None, v(0, 9)))
    );
    // A lease of 0.9 still `live` but stale, or fenced too recently, is
    // no proof of a stop: refused, naming the fence.
    let mut stale = node("cut", "0.9.0", "live", "take");
    stale.written_at_ms = NOW - 3_600_000;
    for running in [stale, fenced("cut", "0.9.0", 14_999)] {
        let refused = check(Ok(None), &[released("a", "0.9.0"), running], &[]).unwrap_err();
        assert_eq!(
            refused,
            FinalizeRefusal::NotStopped {
                nodes: "cut (0.9.0)".to_owned(),
                ids: "cut".to_owned(),
            }
        );
        assert!(
            refused
                .to_string()
                .contains("cluster fence <id>` for each (cut)")
        );
    }
    // An older stale lease keeps its own refusal.
    let mut old_stale = node("cut", "0.8.1", "live", "take");
    old_stale.written_at_ms = NOW - 3_600_000;
    assert!(matches!(
        check(Ok(None), &[released("a", "0.9.0"), old_stale], &[]),
        Err(FinalizeRefusal::OlderNotStopped { .. })
    ));
    // No lease at all (an app named that never ran here): nothing proves
    // its version.
    assert_eq!(
        check(Ok(None), &[], &[]),
        Err(FinalizeRefusal::NoNode { target: v(0, 9) })
    );
    // Already finalized: idempotent, whatever is registered.
    assert_eq!(
        check(Ok(Some(v(0, 9))), &older, &["nodes/x"]),
        Ok(Finalize::Already(v(0, 9)))
    );
}

/// Section 5: an object under `nodes/` that does not decode cannot be
/// judged by its fields; rewritten between two listings, a node this
/// version cannot read is running.
#[test]
fn an_unread_node_object_rewritten_between_listings_is_running() {
    let unread = |body: &str| Listed {
        nodes: vec![live("a", "0.9.0")],
        unread: vec![("nodes/x".to_owned(), body.as_bytes().to_vec())],
    };
    let first = unread("wasmkeep-node 4\nlive\n1\n");
    assert!(
        unread("wasmkeep-node 4\nlive\n1\n")
            .rewritten(&first)
            .is_empty()
    );
    assert_eq!(
        unread("wasmkeep-node 4\nlive\n2\n").rewritten(&first),
        ["nodes/x"]
    );
    // One that appeared meanwhile was written meanwhile.
    assert_eq!(first.rewritten(&Listed::default()), ["nodes/x"]);
    // It counts as a registered node of any app.
    assert!(first.registered("acme/blog", "self"));
    assert!(first.registered("acme/shop", "self"));
    assert!(!Listed::default().registered("acme/shop", "self"));
    let own = Listed {
        nodes: vec![live("a", "0.9.0")],
        unread: Vec::new(),
    };
    assert!(!own.registered("acme/shop", "a"), "its own lease left out");
    // At a start, its own earlier lease is left out only at its own
    // version or a later one: restarted in place on a newer binary, the
    // node is not the first node of a new app.
    assert!(!own.registered_at_start("acme/shop", "a", v(0, 9)));
    assert!(!own.registered_at_start("acme/shop", "a", v(0, 8)));
    assert!(own.registered_at_start("acme/shop", "a", v(0, 10)));
    assert!(own.registered_at_start("acme/shop", "b", v(0, 9)));
    let odd = Listed {
        nodes: vec![live("a", "nine")],
        unread: Vec::new(),
    };
    assert!(odd.registered_at_start("acme/shop", "a", v(0, 9)));
    assert!(!own.registered("acme/blog", "b"), "another app's node");
}

#[cfg(feature = "object-store")]
mod bucket {
    use super::*;
    use crate::control::Keys as _;
    use crate::object_store::ObjectStoreBucket;

    fn bucket() -> ObjectStoreBucket {
        ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "wk",
        )
    }

    async fn floor_of(bucket: &ObjectStoreBucket) -> Option<Minor> {
        let body = bucket.get_body("formats/acme/shop/floor").await.unwrap();
        floor::decode(body.as_deref()).unwrap()
    }

    async fn put(bucket: &ObjectStoreBucket, id: &str, version: &str, state: &str) {
        bucket
            .put_body(
                &format!("nodes/{id}"),
                node_body(id, version, state, "take front"),
            )
            .await
            .unwrap();
    }

    /// ADR 0068, section 6. A node of the version before, whose lease lands after the first
    /// listing of `finalize` and which read the floor before it was written, is live beside it.
    /// The floor stays, and the gate is shut until that node is gone.
    #[tokio::test]
    async fn a_node_that_passed_before_the_floor_was_written_keeps_the_gate_shut() {
        let since = HISTORY_BY_RECORD_RELEASE;
        let (before, older) = (since.previous().unwrap(), "late");
        let b = bucket();
        let put = async |id: &str, version: Minor, state: &str, words: &str| {
            let body = node_body(id, &patch(version), state, words);
            b.put_body(&format!("nodes/{id}"), body).await.unwrap();
        };
        floor::raise(&b, "formats/acme/shop/floor", before)
            .await
            .unwrap();
        put("new", since, "live", crate::ancestry::WORD).await;
        let gate_now = async || {
            let listed = list_nodes(&b).await.unwrap();
            let live = listed.nodes.iter();
            let live = live.filter(|n| crate::membership::is_live(n, NOW, HORIZON));
            history_by_record(Ok(floor_of(&b).await), live)
        };
        assert!(matches!(gate_now().await, Err(Blocked::Floor { .. })));
        let raised = finalize_write(&b, "acme", "shop", since, NOW, HORIZON).await;
        assert_eq!(raised, Ok(Finalize::Raise(Some(before), since)));
        put(older, before, "live", "witness").await;
        let seen = finalize_confirm(&b, "acme", "shop", since, NOW, HORIZON).await;
        assert_eq!(seen.unwrap().late.len(), 1);
        assert!(matches!(gate_now().await, Err(Blocked::OlderNodes { .. })));
        put(older, before, "released", "witness").await;
        assert_eq!(gate_now().await, Ok(()));
    }

    /// Section 4: refused while a live node is older (nothing written),
    /// accepted once it stopped, idempotent after, and the second listing
    /// names a stopped older node without failing.
    #[tokio::test]
    async fn finalize_writes_the_floor_once_every_live_node_runs_it() {
        let b = bucket();
        put(&b, "a", "0.9.0", "live").await;
        put(&b, "old", "0.8.1", "live").await;
        let run = async || finalize_write(&b, "acme", "shop", v(0, 9), NOW, HORIZON).await;
        assert!(matches!(
            run().await,
            Err(FinalizeRefusal::OlderLive { nodes, .. }) if nodes == "old (0.8.1)"
        ));
        assert_eq!(floor_of(&b).await, None, "a refusal writes nothing");
        put(&b, "old", "0.8.1", "released").await;
        assert_eq!(run().await, Ok(Finalize::Raise(None, v(0, 9))));
        assert_eq!(floor_of(&b).await, Some(v(0, 9)));
        let seen = finalize_confirm(&b, "acme", "shop", v(0, 9), NOW, HORIZON)
            .await
            .unwrap();
        assert!(seen.late.is_empty());
        assert_eq!(seen.stopped_older.len(), 1);
        assert_eq!(seen.stopped_older[0].id, "old");
        // Again: nothing to do, and nothing live is needed for that.
        put(&b, "a", "0.9.0", "released").await;
        assert_eq!(run().await, Ok(Finalize::Already(v(0, 9))));
        // An older CLI finds the floor above it.
        assert_eq!(
            finalize_write(&b, "acme", "shop", v(0, 8), NOW, HORIZON).await,
            Err(FinalizeRefusal::FloorAbove {
                floor: v(0, 9),
                target: v(0, 8)
            })
        );
        // Another app on the prefix has its own floor.
        assert_eq!(
            read_status(&b, "acme", "blog", NOW, HORIZON)
                .await
                .unwrap()
                .floor,
            Ok(None)
        );
        assert_eq!(apps_with_nodes(&b).await.unwrap(), ["acme/shop"]);
    }

    /// The listing after the write reads the objects that do not decode
    /// too: one that appeared between the two listings is reported, and
    /// the floor stays.
    #[tokio::test]
    async fn the_second_listing_reports_an_object_that_does_not_decode() {
        let b = bucket();
        put(&b, "a", "0.9.0", "released").await;
        assert_eq!(
            finalize_write(&b, "acme", "shop", v(0, 9), NOW, HORIZON).await,
            Ok(Finalize::Raise(None, v(0, 9)))
        );
        b.put_body("nodes/junk", b"wasmkeep-node 9\n".to_vec())
            .await
            .unwrap();
        let seen = finalize_confirm(&b, "acme", "shop", v(0, 9), NOW, HORIZON)
            .await
            .unwrap();
        assert_eq!(seen.unread, ["nodes/junk"]);
        assert!(seen.late.is_empty());
        assert_eq!(floor_of(&b).await, Some(v(0, 9)), "the floor stays");
    }

    /// The offline finalize against a bucket: an undecodable object under
    /// `nodes/` refuses it, written or planned; once deleted, the floor is
    /// raised with every lease released at the target. An older lease
    /// refuses it.
    #[tokio::test]
    async fn the_offline_finalize_reads_the_whole_listing() {
        let b = bucket();
        put(&b, "a", "0.9.0", "released").await;
        put(&b, "b", "0.9.0", "released").await;
        b.put_body("nodes/junk", b"junk".to_vec()).await.unwrap();
        let plan = async || finalize_plan(&b, "acme", "shop", v(0, 9), NOW, HORIZON).await;
        let run = async || finalize_write(&b, "acme", "shop", v(0, 9), NOW, HORIZON).await;
        assert!(matches!(
            plan().await,
            Err(FinalizeRefusal::Undecodable { keys, .. }) if keys == "nodes/junk"
        ));
        assert!(matches!(
            run().await,
            Err(FinalizeRefusal::Undecodable { .. })
        ));
        assert_eq!(floor_of(&b).await, None, "a refusal writes nothing");
        b.delete("nodes/junk").await.unwrap();
        put(&b, "old", "0.8.1", "released").await;
        assert!(matches!(
            run().await,
            Err(FinalizeRefusal::OlderStopped { nodes, .. }) if nodes == "old (0.8.1)"
        ));
        assert_eq!(floor_of(&b).await, None);
        b.delete("nodes/old").await.unwrap();
        assert_eq!(plan().await, Ok(Finalize::Raise(None, v(0, 9))));
        assert_eq!(floor_of(&b).await, None, "a plan writes nothing");
        assert_eq!(run().await, Ok(Finalize::Raise(None, v(0, 9))));
        assert_eq!(floor_of(&b).await, Some(v(0, 9)));
        let seen = finalize_confirm(&b, "acme", "shop", v(0, 9), NOW, HORIZON)
            .await
            .unwrap();
        assert_eq!(seen, Confirmed::default());
    }

    /// Section 8, phase 5, second outcome: an old node whose first lease
    /// write lands after the first listing and whose floor reads came
    /// before the write is live at the second listing. It is reported,
    /// and the floor stays.
    #[tokio::test]
    async fn the_second_listing_finds_a_node_that_started_meanwhile() {
        let b = bucket();
        put(&b, "a", "0.9.0", "live").await;
        assert_eq!(
            finalize_write(&b, "acme", "shop", v(0, 9), NOW, HORIZON).await,
            Ok(Finalize::Raise(None, v(0, 9)))
        );
        // The old node's lease, written directly: it never saw the floor.
        put(&b, "late", "0.8.1", "live").await;
        let seen = finalize_confirm(&b, "acme", "shop", v(0, 9), NOW, HORIZON)
            .await
            .unwrap();
        assert_eq!(seen.late.len(), 1);
        assert_eq!(
            (seen.late[0].id.as_str(), seen.late[0].version.as_str()),
            ("late", "0.8.1")
        );
        assert_eq!(floor_of(&b).await, Some(v(0, 9)), "the floor stays");
        let s = read_status(&b, "acme", "shop", NOW, HORIZON).await.unwrap();
        assert_eq!(s.state, State::BelowFloor);
        // Stopped: nothing is late any more.
        put(&b, "late", "0.8.1", "released").await;
        let seen = finalize_confirm(&b, "acme", "shop", v(0, 9), NOW, HORIZON)
            .await
            .unwrap();
        assert!(seen.late.is_empty());
    }

    async fn born(
        b: &ObjectStoreBucket,
        by: FirstWriter<'_>,
        this: Minor,
    ) -> Result<Born, crate::lease::BucketError> {
        born_finalized(b, "acme", "shop", by, this, NOW, HORIZON).await
    }

    /// ADR 0068, section 7: with a floor from which nodes go by the ownership records, those
    /// carry a head from the first on. Not below it, nor in an app that has its floor.
    #[tokio::test]
    async fn a_fresh_app_is_born_with_recorded_heads() {
        let since = HISTORY_BY_RECORD_RELEASE;
        let key = crate::app_format::key("", "acme", "shop");
        for by in [FirstWriter::Node("a"), FirstWriter::Deploy] {
            for (this, has) in [(since, true), (since.previous().unwrap(), false)] {
                let b = bucket();
                assert_eq!(born(&b, by, this).await, Ok(Born::Created(this)));
                let there = b.get(&key).await.unwrap().map(|(body, _)| body);
                assert_eq!(
                    there.as_deref(),
                    has.then_some(crate::app_format::ENABLED_BODY)
                );
                let later = born(&b, by, since).await;
                assert_eq!(later, Ok(Born::HasFloor));
                assert_eq!(b.get(&key).await.unwrap().is_some(), has);
            }
        }
    }

    /// Section 3: an app that never ran is born finalized at its first
    /// writer's version, whatever floor below 0.19 an older version left it;
    /// a second writer finds the floor.
    #[tokio::test]
    async fn a_fresh_app_is_born_finalized() {
        for by in [FirstWriter::Node("a"), FirstWriter::Deploy] {
            for left in [None, Some(v(0, 9)), Some(v(0, 18))] {
                let b = bucket();
                if let Some(left) = left {
                    b.put_body("formats/acme/shop/floor", floor::encode(left))
                        .await
                        .unwrap();
                }
                // Another app's node, deploy and state do not make this one
                // old (a live older node of it would hold the floor down:
                // below). Nor do secrets set before the first deploy, the
                // uploads of a deploy that never finished, and a deploy.
                b.put_body(
                    "nodes/x",
                    node_body_of("acme/blog", "x", "0.18.1", "released", "take"),
                )
                .await
                .unwrap();
                for key in [
                    "apps/acme/shop2/current",
                    "state/acme/blog/owners/c/n",
                    "apps/acme/shop/secrets/current",
                    "apps/acme/shop/0123456789abcdef/manifest",
                    "apps/acme/shop/current",
                ] {
                    b.put_body(key, b"x".to_vec()).await.unwrap();
                }
                assert_eq!(
                    born(&b, by, v(0, 20)).await,
                    Ok(Born::Created(v(0, 20))),
                    "{by:?} {left:?}"
                );
                assert_eq!(floor_of(&b).await, Some(v(0, 20)));
                assert_eq!(
                    born(&b, FirstWriter::Node("b"), v(0, 21)).await,
                    Ok(Born::HasFloor)
                );
                assert_eq!(floor_of(&b).await, Some(v(0, 20)), "never raised here");
            }
        }
        // A record this version cannot read is left to its reader; one that
        // says that the app was encrypted goes on saying it.
        let b = bucket();
        let key = "formats/acme/shop/floor";
        b.put_body(key, b"9\n".to_vec()).await.unwrap();
        let junk = born(&b, FirstWriter::Deploy, v(0, 20)).await;
        assert_eq!(junk, Ok(Born::HasFloor));
        let record = |floor| floor::Record {
            sealed: true,
            ..floor::Record::plain(floor)
        };
        b.put_body(key, floor::encode_record(record(v(0, 18))))
            .await
            .unwrap();
        born(&b, FirstWriter::Deploy, v(0, 20)).await.unwrap();
        let (body, _) = b.get(key).await.unwrap().unwrap();
        assert_eq!(
            floor::decode_record(Some(&body)),
            Ok(Some(record(v(0, 20))))
        );
    }

    /// Section 5: an app below 0.19 with state or a registered node is not
    /// taken over, by nobody; and nothing is written. "No node registered" is
    /// no proof of a fresh app ("Not settled" 8): one whose node leases were
    /// all removed with `cluster forget` still has its state. Nor is a node
    /// restarted in place on a newer binary the first node of a new app.
    #[tokio::test]
    async fn an_app_below_the_oldest_floor_is_not_taken_over() {
        const FENCED: &str = "wasmkeep-node 3\nfenced beef\n1\na\nhttp://a\n0.17.0\nacme/shop\n\n\nserving\n\ntake\n";
        for left in [None, Some(v(0, 9)), Some(v(0, 17)), Some(v(0, 18))] {
            for (key, body, says) in [
                (
                    "state/acme/shop/owners/room/lobby",
                    "x",
                    "actors in the bucket",
                ),
                (
                    "state/acme/shop/actors/room/lobby/wal/0000000000000001",
                    "x",
                    "actors in the bucket",
                ),
                // A registered node, live or not; its own earlier lease at an
                // older version; an object that does not decode, which cannot
                // be shown to belong to another app.
                ("nodes/a", FENCED, "registered nodes (a;"),
                ("nodes/z", "wasmkeep-node 4\n", "cannot read (nodes/z)"),
            ] {
                for by in [
                    FirstWriter::Node("a"),
                    FirstWriter::Node("b"),
                    FirstWriter::Deploy,
                ] {
                    let b = bucket();
                    b.put_body(key, body.into()).await.unwrap();
                    if let Some(left) = left {
                        b.put_body("formats/acme/shop/floor", floor::encode(left))
                            .await
                            .unwrap();
                    }
                    let Ok(Born::TooOld(why)) = born(&b, by, v(0, 20)).await else {
                        panic!("{key} {by:?} {left:?}");
                    };
                    let at = left.map_or("not set".into(), |f| f.to_string());
                    // 0.19 refuses a floor below 0.18 beside a registered node.
                    let how = if key == "nodes/a" && left != Some(v(0, 18)) {
                        "Go through each minor version in turn, up to 0.19"
                    } else {
                        "Start it once on 0.19"
                    };
                    assert!(
                        why.contains(says)
                            && why.contains(&format!("upgrade floor is {at} "))
                            && why.contains(how)
                            && why.contains("cluster upgrade finalize"),
                        "{why}"
                    );
                    assert_eq!(floor_of(&b).await, left, "{key}");
                    // At 0.19 the same app is any app.
                    let old = too_old(&b, "acme", "shop", Some(v(0, 19))).await;
                    assert_eq!(old.unwrap().too_old, None);
                }
            }
        }
        // Served by 0.19 and never finalized: finalize alone is left to do.
        let b = bucket();
        b.put_body("nodes/a", FENCED.replace("0.17.0", "0.19.1").into())
            .await
            .unwrap();
        let old = too_old(&b, "acme", "shop", Some(v(0, 9))).await.unwrap();
        let why = old.too_old.unwrap();
        assert!(why.contains("A node of 0.19 has served it: run"), "{why}");
        // A deleted app: its tombstone answers.
        let b = bucket();
        b.put_body("apps/acme/shop/deleted", b"x".to_vec())
            .await
            .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Deploy, v(0, 20)).await,
            Ok(Born::Deleted)
        );
        // What is under a node's own id and does not decode is its start
        // check's to watch.
        let b = bucket();
        b.put_body("nodes/a", b"wasmkeep-node 4\n".to_vec())
            .await
            .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 20)).await,
            Ok(Born::Created(v(0, 20)))
        );
        // At its own version, a node's earlier lease is only its own.
        let b = bucket();
        put(&b, "a", "0.20.1", "released").await;
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 20)).await,
            Ok(Born::Created(v(0, 20)))
        );
        // An operator's fence over no object names no node.
        let b = bucket();
        let fence = crate::node_lease::NodeLeaseObject {
            state: crate::node_lease::NodeState::Fenced,
            instance: None,
            written_at_ms: NOW,
        };
        b.put_body("nodes/f", fence.encode()).await.unwrap();
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 20)).await,
            Ok(Born::Created(v(0, 20)))
        );
    }

    /// The floor is read before the nodes and the state: an app whose first node
    /// raised it in between, then wrote its lease and an actor, is not taken for
    /// an old one.
    #[tokio::test]
    async fn an_app_born_while_it_is_looked_at_is_not_too_old() {
        let b = bucket();
        put(&b, "first", "0.20.0", "live").await;
        b.put_body("state/acme/shop/owners/room/lobby", b"x".to_vec())
            .await
            .unwrap();
        let listed = list_nodes(&b).await.unwrap();
        let looked = async || holds(&b, "acme/shop", None, &listed, None).await.unwrap();
        assert!(looked().await.too_old.is_some());
        b.put_body("formats/acme/shop/floor", floor::encode(v(0, 20)))
            .await
            .unwrap();
        let born = Age {
            floor: Some(v(0, 20)),
            too_old: None,
        };
        assert_eq!(looked().await, born, "with the floor it has now");
    }

    /// Section 3: the first writer of a fresh app must not shut the prefix's
    /// live nodes out of it. It gives the app the lower of its own version and
    /// the lowest live version under the prefix (of every app: the new app has
    /// no node yet), and never one below the oldest floor.
    #[tokio::test]
    async fn a_first_writer_shuts_out_no_live_node_this_version_runs_beside() {
        for (own, versions, want) in [
            // No node live under the prefix: the writer's own version.
            (v(0, 21), &[][..], v(0, 21)),
            // Nodes one minor version behind it: their version.
            (v(0, 21), &["0.20.0", "0.21.0", "0.20.3"], v(0, 20)),
            // Nodes ahead of it: its own.
            (v(0, 20), &["0.21.0"], v(0, 20)),
            // Below the oldest floor, or not to be compared: the oldest.
            (v(0, 20), &["0.18.6", "0.20.0"], v(0, 19)),
            (v(0, 20), &["nine"], v(0, 19)),
        ] {
            let b = bucket();
            for (i, version) in versions.iter().enumerate() {
                let id = format!("n{i}");
                b.put_body(
                    &format!("nodes/{id}"),
                    node_body_of("acme/blog", &id, version, "live", "take"),
                )
                .await
                .unwrap();
            }
            // A stopped node of an old version is not live: it does not count.
            b.put_body(
                "nodes/gone",
                node_body_of("acme/blog", "gone", "0.18.1", "released", "take"),
            )
            .await
            .unwrap();
            for by in [FirstWriter::Deploy, FirstWriter::Node("s1")] {
                assert_eq!(born(&b, by, own).await, Ok(Born::Created(want)));
                assert_eq!(floor_of(&b).await, Some(want), "{versions:?}");
                b.delete("formats/acme/shop/floor").await.unwrap();
            }
        }
    }

    /// Section 3, "A restore": the target ends on the higher of its floor and
    /// the backup's, whatever the nodes of other apps under the prefix run,
    /// never from a `wasmkeep` older than the backup's floor, and never below
    /// the oldest floor.
    #[test]
    fn a_restore_ends_on_the_higher_floor_and_on_the_oldest_at_least() {
        let none: [&NodeInfo; 0] = [];
        let at = |version: &str| live("n", version);
        let plan = |existing, archived, live: &[&NodeInfo]| {
            restore_floor(v(0, 21), Ok(existing), archived, live.iter().copied())
        };
        let old = [None, Some(v(0, 9)), Some(v(0, 18))];
        for archived in old {
            for existing in old {
                // Both too low: the floor of a first deploy.
                let to = |live: &[&NodeInfo]| plan(existing, archived, live);
                assert_eq!(to(&none), Ok(Some(v(0, 21))));
                assert_eq!(to(&[&at("0.20.1")]), Ok(Some(v(0, 20))));
                assert_eq!(to(&[&at("0.18.6")]), Ok(Some(v(0, 19))));
                assert_eq!(to(&[&at("junk")]), Ok(Some(v(0, 19))));
            }
            // The target's is enough: nothing to write.
            assert_eq!(plan(Some(v(0, 19)), archived, &none), Ok(None));
        }
        // The backup's, not this version's, whatever nodes are live.
        for existing in old {
            let to = plan(existing, Some(v(0, 20)), &[&at("0.18.6")]);
            assert_eq!(to, Ok(Some(v(0, 20))));
        }
        assert_eq!(
            plan(Some(v(0, 19)), Some(v(0, 20)), &none),
            Ok(Some(v(0, 20)))
        );
        assert_eq!(plan(Some(v(0, 21)), Some(v(0, 20)), &none), Ok(None));
        // Never above the `wasmkeep` that restores.
        let e = plan(None, Some(v(0, 22)), &none).unwrap_err();
        assert!(e.contains("older than the app in the backup"), "{e}");
        // Unreadable: nothing is planned.
        let e = restore_floor(v(0, 21), Err(floor::Unknown { len: 3 }), None, none).unwrap_err();
        assert!(e.contains("unreadable (3 bytes)"), "{e}");
        // The nodes that the floor keeps out of the app are named.
        let other = |id: &str, version: &str| {
            NodeInfo::decode(&node_body_of("acme/blog", id, version, "live", "take")).unwrap()
        };
        let (blog, junk, new) = (
            other("x", "0.18.6"),
            other("y", "junk"),
            other("z", "0.19.0"),
        );
        assert_eq!(
            shut_out(v(0, 19), "acme/shop", [&blog, &junk, &at("0.18.6"), &new]),
            ["x (acme/blog, 0.18.6)", "y (acme/blog, junk)"]
        );
    }

    /// The restore's write: conditional and only upward. Its listing,
    /// before and after: the app's older nodes, those not stopped for
    /// sure apart from those that are.
    #[tokio::test]
    async fn a_restore_raises_the_floor_and_lists_the_apps_older_nodes() {
        let b = bucket();
        let raise = async |to| restore_raise(&b, "acme", "shop", to).await;
        let older = async |floor| {
            older_nodes(&b, "acme/shop", floor, "", NOW, HORIZON)
                .await
                .unwrap()
        };
        put(&b, "gone", "0.8.1", "released").await;
        b.put_body(
            "nodes/x",
            node_body_of("acme/blog", "x", "0.8.1", "live", "take"),
        )
        .await
        .unwrap();
        assert_eq!(
            older(v(0, 9)).await,
            Older {
                not_stopped: None,
                stopped: Some("gone (0.8.1)".to_owned()),
            },
            "another app's node is not this app's"
        );
        assert_eq!(raise(v(0, 9)).await, Ok(()));
        assert_eq!(floor_of(&b).await, Some(v(0, 9)));
        // Never lowered.
        assert_eq!(raise(v(0, 8)).await, Ok(()));
        assert_eq!(floor_of(&b).await, Some(v(0, 9)));
        // An older node that started meanwhile is not stopped for sure.
        // A retired header does not decode and is left to the skew check.
        put(&b, "late", "0.9.2", "live").await;
        b.put_body(
            "nodes/old",
            b"wasmkeep-node 2\nold\nhttp://old\n0.7.0\n1\nacme/shop\n".to_vec(),
        )
        .await
        .unwrap();
        assert_eq!(raise(v(0, 10)).await, Ok(()));
        let found = older(v(0, 10)).await;
        let named = found.not_stopped.unwrap();
        assert!(
            named.contains("late (0.9.2)") && !named.contains("old (0.7.0)"),
            "{named}"
        );
        assert_eq!(found.stopped.as_deref(), Some("gone (0.8.1)"));
        // Unreadable: refused.
        b.put_body("formats/acme/shop/floor", b"9\n".to_vec())
            .await
            .unwrap();
        assert!(matches!(
            raise(v(0, 11)).await,
            Err(floor::RaiseError::Unreadable { len: 2, .. })
        ));
    }
}

/// Every `.rs` file under `crates/`, with its path.
fn sources() -> Vec<(std::path::PathBuf, String)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<(std::path::PathBuf, String)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_some_and(|n| n != "target") {
                    walk(&path, out);
                }
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                out.push((path, text));
            }
        }
    }
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_owned();
    let mut out = Vec::new();
    walk(&crates, &mut out);
    assert!(out.len() > 100, "found the workspace's crates");
    out
}

/// The part of a source file that ships: not a test file, and nothing
/// from its test module on (their fixtures spell headers no version
/// writes, to show they are refused).
fn shipped(path: &std::path::Path, text: &str) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    let test_file = name == "tests.rs"
        || name.ends_with("_tests.rs")
        || path
            .components()
            .any(|c| c.as_os_str() == "tests" || c.as_os_str() == "benches");
    if test_file {
        return None;
    }
    // An inline test module (`mod tests {`) ends the shipped part; the
    // declaration of a test file (`mod tests;`) does not: shipped code
    // may follow it.
    let marker = "#[cfg(test)]\nmod ";
    let mut from = 0;
    while let Some(at) = text[from..].find(marker) {
        let at = from + at;
        let line = text[at + marker.len()..].lines().next().unwrap_or_default();
        if line.trim_end().ends_with('{') {
            return Some(text[..at].to_owned());
        }
        from = at + marker.len();
    }
    Some(text.to_owned())
}

#[test]
fn only_an_inline_test_module_ends_the_shipped_part() {
    let path = std::path::Path::new("crates/x/src/lib.rs");
    let text = "a\n#[cfg(test)]\nmod x_tests;\nb \"wasmkeep-b 1\"\n#[cfg(test)]\nmod tests {\n\"wasmkeep-c 2\"\n}\n";
    let shipped_part = shipped(path, text).unwrap();
    assert_eq!(headers(&shipped_part), ["wasmkeep-b 1"]);
    assert_eq!(
        shipped(std::path::Path::new("crates/x/src/tests.rs"), text),
        None
    );
    assert_eq!(
        shipped(std::path::Path::new("crates/x/tests/cluster/a.rs"), text),
        None
    );
}

/// Every `wasmkeep-<name> <n>` and `wasmkeep-<name> v<n>` in `text`.
fn headers(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("wasmkeep-") {
        let tail = &rest[at..];
        let name_end = "wasmkeep-".len()
            + tail["wasmkeep-".len()..]
                .find(|c: char| !(c.is_ascii_lowercase() || c == '-'))
                .unwrap_or(0);
        rest = &tail[name_end.max(1)..];
        let Some(number) = tail[name_end..].strip_prefix(' ') else {
            continue;
        };
        let digits = number.strip_prefix('v').unwrap_or(number);
        let len = digits
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(digits.len());
        // `wasmkeep-node 3`, not a version (`wasmkeep-cli 0.9.0`).
        if len == 0 || digits[len..].starts_with('.') {
            continue;
        }
        let header_len = name_end + 1 + (number.len() - digits.len()) + len;
        found.push(tail[..header_len].to_owned());
    }
    found
}

#[test]
fn the_scan_finds_headers_and_nothing_else() {
    assert_eq!(
        headers(
            "a \"wasmkeep-node 3\\n\" b wasmkeep-call v4\n wasmkeep-cli 0.9.0 wasmkeep-manifest {} wasmkeep-owner 12, wasmkeep-node.toml wasmkeep-x"
        ),
        ["wasmkeep-node 3", "wasmkeep-call v4", "wasmkeep-owner 12"]
    );
}

/// ADR 0043, section 2: the gate table is a test. A header constant in
/// the crates without a row in [`FORMATS`] fails here: add the row, with
/// the version that introduces it and its word, and gate its writer.
#[test]
fn every_format_constant_has_a_row_in_the_gate_table() {
    let sources = sources();
    let mut missing = std::collections::BTreeSet::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut all = String::new();
    for (path, text) in &sources {
        all.push_str(text);
        let Some(text) = shipped(path, text) else {
            continue;
        };
        for header in headers(&text) {
            if format(&header).is_none() {
                missing.insert(format!("{header} ({})", path.display()));
            }
            seen.insert(header);
        }
    }
    assert!(
        missing.is_empty(),
        "format constants with no row in wasmkeep_cluster::upgrade::FORMATS (ADR 0043, \
         section 2): {missing:#?}"
    );
    // The manifest's writer formats its number: 1 to 12 are its decoder's.
    for number in 1..=12 {
        assert!(seen.contains(&format!("wasmkeep-manifest {number}")));
    }
    for row in FORMATS {
        // No row outlives its format.
        if row.name.starts_with("wasmkeep-") {
            assert!(all.contains(row.name), "{} is in no source", row.name);
        }
        // Its test of the unknown case exists.
        assert!(
            all.contains(&format!("fn {}(", row.unknown)),
            "{}: no test named {}",
            row.name,
            row.unknown
        );
        // No format is newer than the next minor version (a format of
        // the next one lands before the release bumps the version, and is
        // written only by a build that reports it, or needs no gate: the
        // previous version reads past it), and its words are ones a node
        // can announce. A backup run of a sealed app has no gate of its own: there is
        // none before an app is sealed, which has one.
        let this = this_minor().unwrap().max(v(0, 9));
        let of_sealed = row.since == STATE_SEALING_RELEASE
            && match row.name {
                "wasmkeep-sealed 1" | "wasmkeep-state-key 1" => matches!(row.rule, Rule::Gate(_)),
                "backup run format 3" => row.rule == Rule::CliOnly,
                "wasmkeep-was-restored 1" => row.rule == Rule::Extend,
                _ => false,
            };
        // Operator history is independent of every node and backup layout.
        let history =
            row.name == "wasmkeep-change 1" && row.rule == Rule::CliOnly && row.since == v(0, 25);
        assert!(
            row.since <= this
                || ((of_sealed || history) && row.since == this.next())
                || (row.since == this.next()
                    && matches!(row.rule, Rule::Gate(_) | Rule::Extend | Rule::Local)),
            "{}: only a gated, extended or local format of the next minor version may land \
             before the bump",
            row.name
        );
        if let Rule::Gate(words) = row.rule {
            for word in words {
                assert!(
                    node("n", "0.9.0", "live", word).announces(word),
                    "{}: no node announces `{word}`",
                    row.name
                );
            }
        }
    }
    let mut names: Vec<&str> = FORMATS.iter().map(|f| f.name).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), FORMATS.len(), "one row per format");
}

/// An actor database's format key is never gated: a 0.13 node reads past
/// it, and an older floor or node blocks nothing.
#[test]
fn the_actor_database_format_is_not_gated() {
    let row = format("actor database format 1").expect("the key has a row");
    assert_eq!(row.rule, Rule::Extend);
    assert_eq!(row.since, v(0, 14));
    let old = live("a", "0.13.1");
    for floor in [Ok(None), Ok(Some(v(0, 12))), Err(Unknown { len: 3 })] {
        assert_eq!(gate(row, floor, [&old]), Ok(()));
    }
}

/// The data directory's marker is local: no floor and no word gate it,
/// since no other node ever reads it, and the table says so.
#[test]
fn the_data_directory_marker_is_local_and_never_gated() {
    let row = format("wasmkeep-data 1").expect("the marker has a row");
    assert_eq!(row.rule, Rule::Local);
    assert_eq!(row.since, v(0, 12));
    let old = live("a", "0.11.0");
    let unreadable = Err(Unknown { len: 3 });
    for floor in [Ok(None), Ok(Some(v(0, 10))), unreadable] {
        assert_eq!(gate(row, floor, [&old]), Ok(()));
    }
}

/// The decoders of this crate, each given its own header with a later
/// number: none reads it as the form it knows.
#[test]
fn a_later_header_is_never_read_as_a_known_one() {
    use crate::actor_restore::Request;
    use crate::node_lease::{NodeLeaseObject, OwnerRecord, decode_marker};
    /// `body` with the number on its first line replaced by `to`.
    fn renumbered(body: &[u8], to: &str) -> Vec<u8> {
        let text = std::str::from_utf8(body).unwrap();
        let (first, rest) = text.split_once('\n').unwrap();
        let (name, _) = first.rsplit_once(' ').unwrap();
        format!("{name} {to}\n{rest}").into_bytes()
    }
    let request = Request {
        source: "backup run-1 4:8".into(),
        size: 1234,
        page_size: 4096,
        checksum: 123,
        if_head: None,
        app: None,
        origin: None,
        hold: None,
        moment: None,
    };
    let of_app = Request {
        app: Some("6e340b9cffb37a98".into()),
        ..request.clone()
    };
    let end = crate::replication::SegmentId {
        generation: 4,
        txid: 8,
    };
    let of_origin = Request {
        origin: Some(crate::actor_restore::Origin { end, checksum: 7 }),
        ..of_app.clone()
    };
    type Reads = fn(&[u8]) -> bool;
    let cases: [(&str, Vec<u8>, Reads); 13] = [
        (
            "wasmkeep-node-forgotten 1",
            crate::node_lease::encode_forgotten(42),
            |b| crate::node_lease::forgotten(b).is_some(),
        ),
        ("wasmkeep-node 3", node_body("a", "0.9.0", "live", "take"), |b| {
            NodeInfo::decode(b).is_some()
        }),
        ("wasmkeep-node 3", node_body("a", "0.9.0", "live", "take"), |b| {
            NodeLeaseObject::decode(b).is_some()
        }),
        ("wasmkeep-owner 1", b"wasmkeep-owner 1\na i1\n3\n".to_vec(), |b| {
            OwnerRecord::decode(b).is_some()
        }),
        (
            "wasmkeep-owner 2",
            b"wasmkeep-owner 2\n- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n"
                .to_vec(),
            |b| OwnerRecord::decode(b).is_some(),
        ),
        (
            "wasmkeep-owner 3",
            b"wasmkeep-owner 3\nn i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\nwitness -\ntail w 0123456789abcdef0123456789abcdef 41\n"
                .to_vec(),
            |b| OwnerRecord::decode(b).is_some(),
        ),
        ("wasmkeep-lease 2", b"wasmkeep-lease 2\n4\n".to_vec(), |b| {
            decode_marker(b).is_some()
        }),
        (
            "wasmkeep-blob-sweep 1",
            b"wasmkeep-blob-sweep 1\npending\n6e340b9cffb37a98\nn\n".to_vec(),
            |b| crate::blob_sweep::Record::decode(b).is_some(),
        ),
        ("wasmkeep-restore 3", request.encode(), |b| {
            Request::decode(b).is_some()
        }),
        ("wasmkeep-restore 4", of_app.encode(), |b| {
            Request::decode(b).is_some()
        }),
        ("wasmkeep-restore 5", of_origin.encode(), |b| {
            Request::decode(b).is_some()
        }),
        (
            "wasmkeep-restore-state 1",
            crate::restore_state::State::Claimed {
                generation: 1,
                node: "a".into(),
            }
            .encode(),
            |b| crate::restore_state::State::decode(b).is_some(),
        ),
        (
            "wasmkeep-recorded-head 1",
            crate::app_format::ENABLED_BODY.to_vec(),
            |b| crate::app_format::decode(Some(b)) == Ok(crate::app_format::AppFormat::RecordedHead),
        ),
    ];
    for (header, body, reads) in cases {
        assert!(body.starts_with(header.as_bytes()), "{header}");
        assert!(format(header).is_some(), "{header} has a row");
        assert!(reads(&body), "{header}: its own form is read");
        for later in ["9", "10", "99"] {
            assert!(
                !reads(&renumbered(&body, later)),
                "{header} read with the number {later}"
            );
        }
    }
}

/// The mark of `cluster forget` (ADR 0043) in a listing of the nodes: not
/// a node, and not an object this version cannot read. So it registers
/// no node for any app, is never "rewritten by a version this one cannot
/// read", and an app's state does not count it.
#[cfg(feature = "object-store")]
mod forgotten {
    use super::*;
    use crate::control::Keys as _;
    use crate::node_lease::encode_forgotten;
    use crate::object_store::ObjectStoreBucket;

    fn bucket() -> ObjectStoreBucket {
        ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "wk",
        )
    }

    async fn put(bucket: &ObjectStoreBucket, key: &str, body: Vec<u8>) {
        bucket.put_body(key, body).await.unwrap();
    }

    #[tokio::test]
    async fn a_forgotten_mark_is_no_node_and_no_unread_object() {
        let b = bucket();
        put(&b, "nodes/a", node_body("a", "0.9.0", "live", "take")).await;
        let before = list_nodes(&b).await.unwrap();
        put(&b, "nodes/b", encode_forgotten(NOW)).await;
        put(&b, "nodes/junk", b"junk".to_vec()).await;
        let listed = list_nodes(&b).await.unwrap();
        let ids: Vec<&str> = listed.nodes.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, ["a"]);
        // Junk is unread; the mark is not.
        let unread: Vec<&str> = listed.unread.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(unread, ["nodes/junk"]);
        assert_eq!(listed.rewritten(&before), ["nodes/junk"]);
        // Alone, the mark registers nothing and is no rewritten object.
        b.delete("nodes/junk").await.unwrap();
        b.delete("nodes/a").await.unwrap();
        let alone = list_nodes(&b).await.unwrap();
        assert_eq!(alone, Listed::default());
        assert!(!alone.registered("acme/shop", "x"));
        assert!(!alone.registered_at_start("acme/shop", "b", v(0, 9)));
        assert!(alone.rewritten(&Listed::default()).is_empty());
        // The mark written over a lease between two listings: the lease
        // is gone from the second, and nothing reads as rewritten.
        put(&b, "nodes/b", node_body("b", "0.9.0", "released", "take")).await;
        let first = list_nodes(&b).await.unwrap();
        put(&b, "nodes/b", encode_forgotten(NOW)).await;
        let second = list_nodes(&b).await.unwrap();
        assert!(second.nodes.is_empty() && second.rewritten(&first).is_empty());
    }

    /// `cluster status` and `cluster upgrade status` read the nodes
    /// through `all_heartbeats`, `finalize` through `list_nodes`: a mark is
    /// no node of the app, nor an object that does not decode, in either.
    #[tokio::test]
    async fn an_apps_upgrade_state_does_not_count_a_forgotten_mark() {
        let b = bucket();
        put(&b, "nodes/a", node_body("a", "0.9.0", "live", "take")).await;
        put(&b, "nodes/b", encode_forgotten(NOW)).await;
        assert_eq!(apps_with_nodes(&b).await.unwrap(), ["acme/shop"]);
        let status = read_status(&b, "acme", "shop", NOW, HORIZON).await.unwrap();
        let ids: Vec<&str> = status.nodes.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, ["a"]);
        // Finalized by the one live node, the mark in the way of nothing.
        assert_eq!(
            finalize_write(&b, "acme", "shop", v(0, 9), NOW, HORIZON).await,
            Ok(Finalize::Raise(None, v(0, 9)))
        );
        let confirmed = finalize_confirm(&b, "acme", "shop", v(0, 9), NOW, HORIZON)
            .await
            .unwrap();
        assert_eq!(confirmed, Confirmed::default());
        // A fresh app beside it is still one that never ran.
        b.delete("nodes/a").await.unwrap();
        assert!(!list_nodes(&b).await.unwrap().registered("acme/blog", "n"));
    }
}

/// Ownership record version 3 (ADR 0046): written only once the app's
/// floor is at 0.12 and every live node announces `witness` and
/// `recorded-head`. Its gate decides whether a tenure may name a new
/// witness; the record's own writer refuses to carry one otherwise.
#[test]
fn version_3_records_are_gated_on_the_floor_and_witness() {
    let row = format("wasmkeep-owner 3").expect("version 3 has a row");
    assert_eq!(row.since, v(0, 12));
    assert_eq!(row.rule, Rule::Gate(&["witness"]));
    assert_eq!(row.name, crate::recorded_head::OWNER_HEADER_V3);
    let new = node("a", "0.12.0", "live", "take witness recorded-head");
    let no_witness = node("b", "0.12.0", "live", "take recorded-head");
    let old = node("d", "0.11.0", "live", "take recorded-head");
    for floor in [Ok(None), Ok(Some(v(0, 11)))] {
        assert!(matches!(
            gate(row, floor, [&new]),
            Err(Blocked::Floor { .. })
        ));
    }
    assert!(matches!(
        gate(row, Ok(Some(v(0, 12))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        gate(row, Ok(Some(v(0, 12))), [&new, &no_witness]),
        Err(Blocked::Nodes { word: "witness", ref nodes, .. }) if nodes == &["b".to_owned()]
    ));
    assert!(matches!(
        gate(row, Err(Unknown { len: 3 }), [&new]),
        Err(Blocked::FloorUnreadable { len: 3 })
    ));
    assert_eq!(gate(row, Ok(Some(v(0, 12))), [&new]), Ok(()));
}

#[test]
fn witness_calls_require_the_floor_and_every_live_nodes_word() {
    let row = format("wasmkeep-witness 1").unwrap();
    assert_eq!(row.rule, Rule::Gate(&["witness"]));
    assert_eq!(row.since, v(0, 12));
    let new = node("a", "0.12.0", "live", "witness");
    let old = node("b", "0.11.0", "live", "take");
    let blind = node("c", "0.12.0", "live", "take");
    assert!(gate(row, Ok(Some(v(0, 11))), [&new]).is_err());
    assert!(gate(row, Ok(Some(v(0, 12))), [&new, &old]).is_err());
    assert!(gate(row, Ok(Some(v(0, 12))), [&new, &blind]).is_err());
    assert_eq!(gate(row, Ok(Some(v(0, 12))), [&new]), Ok(()));
    let local = format("wasmkeep-witness-store 1").unwrap();
    assert_eq!(local.rule, Rule::Local);
    assert_eq!(local.since, v(0, 12));
}

#[test]
fn manifest_11_needs_the_floor_and_every_node_to_run_jobs() {
    let eleven = manifest_format(11).unwrap();
    let ready = node("ready", "0.26.0", "live", "jobs");
    let preview = node("preview", "0.26.0", "live", "witness");
    let old = node("old", "0.25.0", "live", "jobs");
    let floor = Ok(Some(v(0, 26)));
    assert!(matches!(
        gate(eleven, Ok(Some(v(0, 25))), [&ready]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        gate(eleven, floor.clone(), [&old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(gate(eleven, floor.clone(), [&ready, &preview]),
        Err(Blocked::Nodes { word: "jobs", nodes, .. }) if nodes == ["preview"]));
    gate(eleven, floor, [&ready]).unwrap();
}

/// ADR 0067, "Beside 0.26": a version with a `gated` class is written only
/// behind the floor of the release that has the mode, and while every live
/// node says `gated`.
#[test]
fn manifest_12_needs_the_floor_and_every_node_to_say_gated() {
    let twelve = manifest_format(12).unwrap();
    assert_eq!(twelve.since, v(0, 31));
    let ready = node("ready", "0.31.0", "live", "gated jobs");
    let silent = node("silent", "0.31.0", "live", "jobs");
    // 0.30 shipped without the mode: a node of it blocks, whatever it says.
    let old = node("old", "0.30.0", "live", "gated");
    let floor = Ok(Some(v(0, 31)));
    assert!(matches!(
        gate(twelve, Ok(Some(v(0, 30))), [&ready]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        gate(twelve, floor.clone(), [&old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(gate(twelve, floor.clone(), [&ready, &silent]),
        Err(Blocked::Nodes { word: "gated", nodes, .. }) if nodes == ["silent"]));
    gate(twelve, floor, [&ready]).unwrap();
}

/// A `gated` class needs records with a head: without, its holds run
/// `strict`, where a plain write's answer does not wait for the bucket.
#[test]
fn a_gated_deploy_names_the_records_that_block_it() {
    use crate::app_format::{AppFormat, Unknown};
    assert_eq!(gated(&Ok(AppFormat::RecordedHead)), Ok(()));
    let e = gated(&Ok(AppFormat::Version1)).unwrap_err().to_string();
    assert!(
        e.contains("gated") && e.contains("wasmkeep app format --enable"),
        "{e}"
    );
    let e = gated(&Err(Unknown { len: 3 })).unwrap_err().to_string();
    assert!(
        e.contains("gated") && e.contains("unreadable (3 bytes)"),
        "{e}"
    );
}

/// A node that is new enough and does not say a word: the refusal says what to do about it,
/// and in words that are true of each word that a format needs.
#[test]
fn a_word_that_a_node_does_not_say_is_refused_with_what_to_do() {
    let mut seen = std::collections::BTreeSet::new();
    for row in FORMATS {
        let Rule::Gate(words) = row.rule else {
            continue;
        };
        for word in words {
            seen.insert(*word);
            let silent = node("silent", &patch(row.since), "live", "take");
            let said = gate(row, Ok(Some(row.since)), [&silent])
                .unwrap_err()
                .to_string();
            assert!(
                said.contains(&format!("`{word}`"))
                    && said.contains("silent")
                    && said.contains("restart it with what is missing, or stop it"),
                "{said}"
            );
        }
    }
    let words = [
        "gated",
        "history-by-record",
        "jobs",
        "sealed-state",
        "witness",
    ];
    assert_eq!(seen.into_iter().collect::<Vec<_>>(), words);
}

/// ADR 0068, section 6. The app's floor is asked, and every live node: one below the floor
/// that is still there, having passed its checks before the floor was written, and one that
/// does not say the word.
#[test]
fn a_history_is_by_its_record_only_with_the_floor_and_every_live_nodes_word() {
    let since = HISTORY_BY_RECORD_RELEASE;
    let before = since.previous().unwrap();
    let word = crate::ancestry::WORD;
    let new = node("new", &patch(since), "live", word);
    let next = node("next", &patch(since.next()), "live", word);
    let older = node("older", &patch(before), "live", "witness sealed-state");
    let silent = node("silent", &patch(since), "live", "witness");
    for floor in [None, Some(before)] {
        assert!(matches!(
            history_by_record(Ok(floor), [&new]),
            Err(Blocked::Floor { needs, .. }) if needs == since
        ));
    }
    let floor = || Ok(Some(since));
    assert!(matches!(
        history_by_record(floor(), [&new, &older]),
        Err(Blocked::OlderNodes { nodes, .. }) if nodes == [format!("older ({})", patch(before))]
    ));
    assert!(matches!(
        history_by_record(floor(), [&new, &silent]),
        Err(Blocked::Nodes { word: found, nodes, .. }) if found == word && nodes == ["silent"]
    ));
    assert!(matches!(
        history_by_record(Err(Unknown { len: 3 }), [&new]),
        Err(Blocked::FloorUnreadable { len: 3 })
    ));
    assert_eq!(history_by_record(floor(), [&new, &next]), Ok(()));
    assert_eq!(history_by_record(Ok(Some(since.next())), [&next]), Ok(()));
}

#[test]
fn assets_three_needs_the_floor_and_live_readers_but_no_word() {
    let row = format("wasmkeep-assets 3").unwrap();
    assert_eq!(row.since, v(0, 30));
    assert_eq!(row.rule, Rule::Gate(&[]));
    let old = node("old", "0.29.0", "live", "assets");
    let new = node("new", "0.30.0", "live", "");
    assert!(matches!(
        gate(row, Ok(Some(v(0, 29))), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        gate(row, Ok(Some(v(0, 30))), [&old]),
        Err(Blocked::OlderNodes { .. })
    ));
    gate(row, Ok(Some(v(0, 30))), [&new]).unwrap();
}
