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
/// beside a live node without `witness` (named, whatever the floor), then
/// below the floor, then on an app that writes version 1 records, each
/// naming what to do; accepted once all three hold.
#[test]
fn a_peer_held_deploy_names_what_blocks_it() {
    use crate::app_format::AppFormat;
    let nine = manifest_format(9).unwrap();
    assert_eq!(nine.since, PEER_HELD_SINCE);
    assert_eq!(nine.since, v(0, 12));
    let every = "take front ends flush rate_limits assets apart recorded-head";
    let new = node("new", "0.12.0", "live", &format!("{every} witness"));
    let old = node("old", "0.11.0", "live", every);
    let quiet = node("quiet", "0.12.0", "live", every);
    let rh = Ok(AppFormat::RecordedHead);
    // Beside a 0.11 node: named before the floor, which cannot be 0.12.
    let e = peer_held(Ok(Some(v(0, 11))), [&new, &old], rh.clone()).unwrap_err();
    assert_eq!(
        e,
        PeerHeldBlocked::Nodes {
            older: vec!["old (0.11.0)".into()],
            quiet: vec![],
        }
    );
    let text = e.to_string();
    assert!(
        text.contains("old (0.11.0)") && text.contains("Upgrade each to 0.12"),
        "{text}"
    );
    // A node of this version without the word: no cluster listener, or
    // the word withheld.
    let e = peer_held(Ok(Some(v(0, 12))), [&new, &quiet], rh.clone()).unwrap_err();
    let text = e.to_string();
    assert!(
        text.contains("quiet (0.12.0)")
            && text.contains("cluster listener")
            && text.contains("--no-witness"),
        "{text}"
    );
    // Every node new, not finalized: the floor and the finalize.
    for floor in [None, Some(v(0, 11))] {
        let e = peer_held(Ok(floor), [&new], rh.clone()).unwrap_err();
        assert!(
            matches!(e, PeerHeldBlocked::Floor { needs, .. } if needs == v(0, 12)),
            "{e}"
        );
        assert!(e.to_string().contains("cluster upgrade finalize"), "{e}");
    }
    // Finalized, version 1 records: `app format --enable`.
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
    // The rest of the gate: another word of manifest 9.
    let apartless = node(
        "apartless",
        "0.12.0",
        "live",
        "take front ends flush rate_limits assets recorded-head witness",
    );
    assert!(matches!(
        peer_held(Ok(Some(v(0, 12))), [&new, &apartless], rh.clone()),
        Err(PeerHeldBlocked::Gate(Blocked::Nodes { word: "apart", .. }))
    ));
    assert!(matches!(
        peer_held(Err(Unknown { len: 1 }), [&new], rh.clone()),
        Err(PeerHeldBlocked::Gate(Blocked::FloorUnreadable { len: 1 }))
    ));
    assert_eq!(peer_held(Ok(Some(v(0, 12))), [&new], rh.clone()), Ok(()));
    assert_eq!(peer_held(Ok(Some(v(0, 13))), [&new], rh), Ok(()));
}

/// ADR 0032, section 15: manifest 10 has its row, since the version of
/// the word `connect`, gated on it and the words of manifest 8, never on
/// `witness`; the `_connection` scope has its own row on the same word.
#[test]
fn manifest_10_and_the_connection_scope_have_their_rows() {
    let ten = manifest_format(10).unwrap();
    assert_eq!(ten.since, CONNECT_SINCE);
    assert_eq!(ten.since, v(0, 13));
    let Rule::Gate(words) = ten.rule else {
        panic!("manifest 10 is gated");
    };
    assert_eq!(words[0], "connect");
    assert!(!words.contains(&"witness"), "{words:?}");
    let Rule::Gate(eight) = manifest_format(8).unwrap().rule else {
        panic!("manifest 8 is gated");
    };
    assert_eq!(&words[1..], eight);
    let scope = format("secrets scope _connection").unwrap();
    assert_eq!(*scope, CONNECTION_SECRETS);
    assert_eq!(scope.since, CONNECT_SINCE);
    assert_eq!(scope.rule, Rule::Gate(&["connect"]));
}

/// A build without the connector names a release that is still to come,
/// so a build of that release without it fails here until the name moves.
#[test]
fn a_build_without_the_connector_names_a_later_release() {
    if !CONNECTIONS_BUILT {
        assert!(CONNECTIONS_RELEASE > this_minor().unwrap());
    }
    assert!(CONNECTIONS_RELEASE >= CONNECT_SINCE);
}

/// ADR 0051, section 9: a build that does not seal state names a release that
/// is still to come, the one both forms are gated on. Held against the
/// workspace's version, not `this_minor()`: these tests run as the next minor
/// release too (scripts/next-release-suites.sh), which that name may be until
/// the release itself is prepared.
#[test]
fn a_build_that_does_not_seal_state_names_a_later_release() {
    if !STATE_SEALING_BUILT {
        let workspace = Minor::of_version(env!("CARGO_PKG_VERSION")).unwrap();
        assert!(STATE_SEALING_RELEASE > workspace);
    }
    for form in ["wasmkeep-sealed 1", "wasmkeep-state-key 1"] {
        assert_eq!(format(form).unwrap().since, STATE_SEALING_RELEASE);
    }
}

/// ADR 0032, section 15: a version with a connection, a set's first
/// `_connection` entry and an import of the package are refused beside a
/// live node without `connect` (named, a node of 0.12 and one of 0.13
/// built without the connector alike, whatever the floor), then by a
/// `wasmkeep` without the connector (naming the release that carries it),
/// then below the floor, then on the rest of manifest 10's gate; accepted
/// once all hold. A node without `witness` does not block.
#[test]
fn a_connections_write_names_what_blocks_it() {
    let every = "take front ends flush rate_limits assets apart recorded-head";
    let new = node("new", "0.13.0", "live", &format!("{every} witness connect"));
    let unwitnessed = node("nowit", "0.13.0", "live", &format!("{every} connect"));
    let old = node("old", "0.12.1", "live", &format!("{every} witness"));
    let quiet = node("quiet", "0.13.0", "live", &format!("{every} witness"));
    for what in [
        ConnectionUse::Deploy,
        ConnectionUse::Secrets,
        ConnectionUse::Import,
    ] {
        // Beside a 0.12 node: named before the floor, which cannot be 0.13.
        let e = connections(what, true, "0.13.0", Ok(Some(v(0, 12))), [&new, &old]).unwrap_err();
        assert_eq!(
            e,
            ConnectionsBlocked::Nodes {
                what,
                older: vec!["old (0.12.1)".into()],
                quiet: vec![],
            }
        );
        let text = e.to_string();
        assert!(
            text.contains("old (0.12.1)")
                && text.contains("Upgrade each to 0.13")
                && text.contains("`connect`"),
            "{text}"
        );
        // A node of 0.13 built without the connector: named, with the
        // release that carries it.
        let e = connections(what, true, "0.13.0", Ok(Some(v(0, 13))), [&new, &quiet]).unwrap_err();
        let text = e.to_string();
        assert!(
            text.contains("quiet (0.13.0)")
                && text.contains(&format!("arrive with WasmKeep {CONNECTIONS_RELEASE}")),
            "{text}"
        );
        // Every node announces it, and this `wasmkeep` lacks the connector.
        let e = connections(what, false, "0.13.0", Ok(Some(v(0, 13))), [&new]).unwrap_err();
        assert_eq!(
            e,
            ConnectionsBlocked::NotBuilt {
                what,
                this: "0.13.0",
                release: CONNECTIONS_RELEASE,
            }
        );
        assert!(
            e.to_string()
                .contains(&format!("arrive with WasmKeep {CONNECTIONS_RELEASE}")),
            "{e}"
        );
        // Every node new, not finalized: the floor and the finalize.
        for floor in [None, Some(v(0, 12))] {
            let e = connections(what, true, "0.13.0", Ok(floor), [&new]).unwrap_err();
            assert!(
                matches!(e, ConnectionsBlocked::Floor { needs, .. } if needs == v(0, 13)),
                "{e}"
            );
            assert!(e.to_string().contains("cluster upgrade finalize"), "{e}");
        }
        assert!(matches!(
            connections(what, true, "0.13.0", Err(Unknown { len: 2 }), [&new]),
            Err(ConnectionsBlocked::Gate(Blocked::FloorUnreadable {
                len: 2
            }))
        ));
        // Finalized: accepted, a node without `witness` included.
        assert_eq!(
            connections(
                what,
                true,
                "0.13.0",
                Ok(Some(v(0, 13))),
                [&new, &unwitnessed]
            ),
            Ok(())
        );
        assert_eq!(
            connections(what, true, "0.14.0", Ok(Some(v(0, 14))), [&new]),
            Ok(())
        );
    }
    // The rest of the deploy's gate: a word of manifest 8.
    let apartless = node(
        "apartless",
        "0.13.0",
        "live",
        "take front ends flush rate_limits assets connect",
    );
    assert!(matches!(
        connections(
            ConnectionUse::Deploy,
            true,
            "0.13.0",
            Ok(Some(v(0, 13))),
            [&new, &apartless]
        ),
        Err(ConnectionsBlocked::Gate(Blocked::Nodes {
            word: "apart",
            ..
        }))
    ));
    // The scope needs `connect` alone.
    assert_eq!(
        connections(
            ConnectionUse::Secrets,
            true,
            "0.13.0",
            Ok(Some(v(0, 13))),
            [&new, &apartless]
        ),
        Ok(())
    );
}

/// ADR 0032, section 15: a secrets write is refused only when the set
/// gains its first `_connection` entry; a set that had one, and a set
/// without one, are written as before.
#[test]
fn only_a_sets_first_connection_entry_is_gated() {
    let old = node("old", "0.12.1", "live", "take front");
    let floor = Ok(Some(v(0, 12)));
    assert_eq!(
        connection_secrets(false, false, false, "0.13.0", floor.clone(), [&old]),
        Ok(())
    );
    assert_eq!(
        connection_secrets(true, true, false, "0.13.0", floor.clone(), [&old]),
        Ok(())
    );
    assert!(matches!(
        connection_secrets(false, true, true, "0.13.0", floor, [&old]),
        Err(ConnectionsBlocked::Nodes {
            what: ConnectionUse::Secrets,
            ..
        })
    ));
    assert!(matches!(
        connection_secrets(false, true, false, "0.13.0", Ok(Some(v(0, 13))), []),
        Err(ConnectionsBlocked::NotBuilt {
            what: ConnectionUse::Secrets,
            ..
        })
    ));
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
         minor version at a time"
    );
}

/// Section 3: a node of N refuses an app with registered nodes whose
/// floor is below N-1. With no record, that stops 0.10 and passes 0.9.
#[test]
fn a_floor_below_the_previous_version_stops_a_start() {
    assert!(floor_from_below(None, v(0, 8), true, &[]).is_ok());
    assert!(floor_from_below(None, v(0, 9), true, &[]).is_ok());
    let why = floor_from_below(None, v(0, 10), true, &[]).unwrap_err();
    assert!(
        why.contains("0.8") && why.contains("0.9") && why.contains("0.10"),
        "{why}"
    );
    assert!(why.contains("finalize"), "{why}");
    assert!(floor_from_below(Some(v(0, 9)), v(0, 10), true, &[]).is_ok());
    assert!(floor_from_below(Some(v(0, 10)), v(0, 10), true, &[]).is_ok());
    assert!(floor_from_below(Some(v(0, 9)), v(0, 11), true, &[]).is_err());
    // Above the binary: the floor's own check answers (`floor::allows`).
    assert!(floor_from_below(Some(v(0, 12)), v(0, 10), true, &[]).is_ok());
    // No node ever registered: nothing ran the app.
    assert!(floor_from_below(None, v(0, 10), false, &[]).is_ok());
    // Another major version below.
    assert!(floor_from_below(Some(v(0, 12)), v(1, 0), true, &[]).is_err());
}

/// Section 3, an app with state, no floor record and no registered node:
/// its first node of 0.10 starts, and the next one is refused while a node
/// of 0.10 is live. The way out is `finalize` with 0.10, which the
/// refusal names, not the way down through 0.9.
#[test]
fn a_refusal_beside_a_live_node_of_this_version_names_finalize() {
    let why = floor_from_below(None, v(0, 10), true, &["a", "b"]).unwrap_err();
    assert!(
        why.contains("no upgrade floor record")
            && why.contains("`a`, `b`")
            && why.contains("`wasmkeep cluster upgrade finalize` with this version's")
            && why.contains("record the floor at 0.10"),
        "{why}"
    );
    assert!(
        !why.contains("bring every node to") && !why.contains("never finalized"),
        "{why}"
    );
    // A record below the previous version says so.
    let why = floor_from_below(Some(v(0, 8)), v(0, 10), true, &["a"]).unwrap_err();
    assert!(why.contains("upgrade floor at 0.8"), "{why}");
    // Where the start passes, it still passes.
    assert!(floor_from_below(Some(v(0, 9)), v(0, 10), true, &["a"]).is_ok());
    assert!(floor_from_below(None, v(0, 10), false, &["a"]).is_ok());
}

/// Section 5, "A skipped minor version": with no floor record, the
/// registered leases say what last ran the app. A node of N starts when
/// one of them names N-1 or later, and its own earlier lease does not
/// name less; a stopped node's stale lease beside those is no skip.
#[test]
fn a_skipped_minor_version_is_refused_by_the_leases_left() {
    let stopped = |id: &str, version: &str| node(id, version, "released", "take");
    let check = |this: Minor, id: &str, nodes: &[NodeInfo]| skipped_minor(None, this, id, nodes);
    let nine = v(0, 9);

    // Every node stopped on 0.7, one fenced: refused, naming the newest.
    let old = [
        stopped("a", "0.7.4"),
        node("b", "0.7.5", "fenced", "take"),
        stopped("c", "0.6.0"),
    ];
    let why = check(nine, "d", &old).unwrap_err();
    assert!(
        why.contains("node `b` last ran `0.7.5`")
            && why.contains("no registered node of this app ran 0.8")
            && why.contains("this binary is 0.9")
            && why.contains("install the last release of 0.8 on every node")
            && !why.contains("cluster forget"),
        "{why}"
    );
    // Restarted in place under one of their ids: refused too.
    assert!(check(nine, "a", &old).is_err());
    assert!(check(nine, "b", &old).is_err());

    // Stopped on 0.8, any patch, or already on 0.9 or later: allowed.
    for version in ["0.8.0", "0.8.1", "0.9.0", "0.10.0"] {
        let nodes = [stopped("a", version), stopped("b", version)];
        assert!(check(nine, "a", &nodes).is_ok(), "{version}");
        assert!(check(nine, "c", &nodes).is_ok(), "{version}");
    }
    // A fresh app, and one whose leases were all forgotten.
    assert!(check(nine, "a", &[]).is_ok());

    // A lease a retired node left on 0.7 beside nodes that ran 0.8.
    let mixed = [stopped("gone", "0.7.4"), stopped("b", "0.8.1")];
    assert!(check(nine, "a", &mixed).is_ok());
    assert!(check(nine, "b", &mixed).is_ok());
    // This node's own earlier lease, released on 0.7: stopped, and
    // restarted over a minor. The ways out are this node's, not "every
    // node", and `cluster forget` removes a released lease.
    let why = check(nine, "gone", &mixed).unwrap_err();
    assert!(
        why.contains("node `gone` last ran `0.7.4`")
            && why.contains("this node did not run 0.8")
            && why.contains("Install the last release of 0.8 on this node and start it once")
            && why.contains("under a new node id")
            && why.contains("`wasmkeep cluster forget gone`")
            && !why.contains("every node"),
        "{why}"
    );
    // Fenced on 0.7 (it crashed; no command removes a fenced lease) and
    // replaced under its id once the others ran 0.8: it starts. With no
    // node that ran 0.8, the app is what is refused.
    let crashed = [
        node("gone", "0.7.4", "fenced", "take"),
        stopped("b", "0.9.0"),
    ];
    assert!(check(nine, "gone", &crashed).is_ok());
    assert_eq!(
        ran_below_previous(nine, &crashed)
            .iter()
            .map(|n| n.id.as_str())
            .collect::<Vec<_>>(),
        ["gone"]
    );
    assert!(ran_below_previous(nine, &crashed[1..]).is_empty());
    let why = check(nine, "gone", &crashed[..1]).unwrap_err();
    assert!(
        why.contains("no registered node of this app ran 0.8"),
        "{why}"
    );

    // A version line that does not parse is older than any version.
    let why = check(nine, "a", &[stopped("x", "nine")]).unwrap_err();
    assert!(why.contains("cannot read (`nine`"), "{why}");
    // With a floor record, the floor answers; and so it does above 0.9,
    // where no record already refuses (`floor_from_below`).
    assert!(skipped_minor(Some(nine), nine, "d", &old).is_ok());
    assert!(skipped_minor(Some(v(0, 8)), nine, "d", &old).is_ok());
    assert!(floor_from_below(None, v(0, 10), true, &[]).is_err());
    // The first minor of a major version has none before it here.
    assert!(check(v(1, 0), "d", &old).is_ok());
    // Another major version below.
    assert!(check(v(1, 1), "d", &[stopped("a", "0.12.0")]).is_err());
}

/// Section 2: a gated format needs both halves, the floor and every live
/// node's words. Every pair, a live node without the word above the
/// floor included.
#[test]
fn a_gate_needs_the_floor_and_every_live_word() {
    let new = Format {
        name: "wasmkeep-next 1",
        since: v(0, 9),
        rule: Rule::Gate(&["place", "front"]),
        unknown: "",
    };
    let with = node("a", "0.9.0", "live", "take front place");
    let without_word = node("b", "0.9.0", "live", "take front");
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
    let late = node("late", "0.8.1", "live", "take front place");
    let odd = node("odd", "nine", "live", "take front place");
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
        "wasmkeep-next 1 needs `place` on every live node; without it: b"
    );

    // A format 0.8.1 writes keeps its live words alone: every floor is at
    // or above it, a missing one included.
    let seven = manifest_format(7).unwrap();
    let old = node("old", "0.8.1", "live", "take front ends flush rate_limits");
    assert_eq!(
        gate(seven, Ok(None), [&old]),
        Err(Blocked::Nodes {
            format: "wasmkeep-manifest 7",
            word: "assets",
            nodes: vec!["old".to_owned()],
        })
    );
    let able = node(
        "n",
        "0.8.1",
        "live",
        "take front ends flush rate_limits assets",
    );
    assert_eq!(gate(seven, Ok(None), [&able]), Ok(()));
    // Manifest 8 is the first format behind the floor (the per-class
    // placement keys): refused under a floor below 0.9, beside a live
    // node of 0.8.1, and beside a node of 0.9 that does not announce
    // `apart`; written once all three hold.
    let eight = manifest_format(8).unwrap();
    assert_eq!(eight.since, v(0, 9));
    let every = "take front ends flush rate_limits assets";
    let new = node("new", "0.9.0", "live", &format!("{every} apart"));
    let wordless = node("wordless", "0.9.0", "live", every);
    for floor in [None, Some(v(0, 8))] {
        assert_eq!(
            gate(eight, Ok(floor), [&new]),
            Err(Blocked::Floor {
                format: "wasmkeep-manifest 8",
                needs: v(0, 9),
                floor: v(0, 8),
            })
        );
    }
    assert_eq!(
        gate(eight, Ok(Some(v(0, 9))), [&new, &able]),
        Err(Blocked::OlderNodes {
            format: "wasmkeep-manifest 8",
            needs: v(0, 9),
            nodes: vec!["n (0.8.1)".to_owned()],
        })
    );
    assert_eq!(
        gate(eight, Ok(Some(v(0, 9))), [&new, &wordless]),
        Err(Blocked::Nodes {
            format: "wasmkeep-manifest 8",
            word: "apart",
            nodes: vec!["wordless".to_owned()],
        })
    );
    assert_eq!(gate(eight, Ok(Some(v(0, 9))), [&new]), Ok(()));
    assert_eq!(gate(eight, Ok(Some(v(0, 10))), [&new]), Ok(()));
    // The words of a manifest number are named highest first.
    let bare = node("bare", "0.8.1", "live", "take");
    let Err(Blocked::Nodes { word, .. }) = gate(manifest_format(5).unwrap(), Ok(None), [&bare])
    else {
        unreachable!()
    };
    assert_eq!(word, "flush");
    // What is frozen or extended has no gate.
    for name in [
        "wasmkeep-node 3",
        "wasmkeep-blob-usage 1",
        "wasmkeep-call v4",
    ] {
        assert_eq!(
            gate(format(name).unwrap(), Err(Unknown { len: 1 }), [&bare]),
            Ok(())
        );
    }
    assert_eq!(
        without(&["actor-restore", "blobs"], [&able, &bare]),
        ["n", "bare"]
    );
    assert_eq!(without(&["take"], [&able, &bare]), Vec::<String>::new());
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

    /// Section 3: an app that never ran is born finalized at its first
    /// node's version; a second writer finds the floor.
    #[tokio::test]
    async fn a_fresh_app_is_born_finalized() {
        let b = bucket();
        // Another app's node, deploy and state do not make this one old
        // (a live older node of it would hold the floor down: below).
        b.put_body(
            "nodes/x",
            node_body_of("acme/blog", "x", "0.8.1", "released", "take"),
        )
        .await
        .unwrap();
        b.put_body("apps/acme/shop2/current", b"v 1 3\n".to_vec())
            .await
            .unwrap();
        // Secrets set before the first deploy, the uploads of a deploy
        // that never finished, and for a node the deploy itself: with
        // `serve --app` a node always starts after one.
        for key in [
            "apps/acme/shop/secrets/current",
            "apps/acme/shop/0123456789abcdef/manifest",
            "apps/acme/shop/current",
        ] {
            b.put_body(key, b"x".to_vec()).await.unwrap();
        }
        b.put_body("state/acme/blog/owners/c/n", b"x".to_vec())
            .await
            .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 9)).await,
            Ok(Born::Created(v(0, 9)))
        );
        assert_eq!(floor_of(&b).await, Some(v(0, 9)));
        assert_eq!(
            born(&b, FirstWriter::Node("b"), v(0, 10)).await,
            Ok(Born::HasFloor)
        );
        assert_eq!(floor_of(&b).await, Some(v(0, 9)), "never raised here");
    }

    /// ADR 0043, "Not settled" 8, as decided: "no node registered" is not
    /// proof of a fresh app. One whose node leases were all removed with
    /// `cluster forget` still has its state, and gets no floor: its way
    /// back ends only with a `finalize`. Nor is a node restarted in place
    /// on a newer binary the first node of a new app.
    #[tokio::test]
    async fn a_forgotten_app_is_not_born_finalized() {
        for (key, why) in [
            ("apps/acme/shop/deleted", "it was deleted"),
            ("state/acme/shop/owners/room/lobby", "it has state"),
            (
                "state/acme/shop/actors/room/lobby/wal/0000000000000001",
                "it has state",
            ),
        ] {
            for by in [FirstWriter::Node("a"), FirstWriter::Deploy] {
                let b = bucket();
                b.put_body(key, b"x".to_vec()).await.unwrap();
                assert_eq!(
                    born(&b, by, v(0, 9)).await,
                    Ok(Born::NotFresh(why)),
                    "{key} {by:?}"
                );
                assert_eq!(floor_of(&b).await, None, "{key}");
            }
        }
        // A deploy: the app ran, for a deploy; a node ignores it.
        let b = bucket();
        b.put_body("apps/acme/shop/current", b"x".to_vec())
            .await
            .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Deploy, v(0, 9)).await,
            Ok(Born::NotFresh("it has a deploy"))
        );
        // A registered node, live or not.
        let b = bucket();
        put(&b, "a", "0.8.1", "released").await;
        for by in [FirstWriter::Node("b"), FirstWriter::Deploy] {
            assert_eq!(
                born(&b, by, v(0, 9)).await,
                Ok(Born::NotFresh("a node is registered for it"))
            );
        }
        // Its own earlier lease at an older version: restarted in place
        // from 0.8.1 to 0.9, it creates no floor.
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 9)).await,
            Ok(Born::NotFresh("a node is registered for it"))
        );
        assert_eq!(floor_of(&b).await, None);
        // At its own version, its earlier lease is only its own.
        let b = bucket();
        put(&b, "a", "0.9.1", "released").await;
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 9)).await,
            Ok(Born::Created(v(0, 9)))
        );
        // An object under nodes/ that does not decode: it cannot be shown
        // to belong to another app.
        let b = bucket();
        b.put_body("nodes/z", b"wasmkeep-node 4\n".to_vec())
            .await
            .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Node("a"), v(0, 9)).await,
            Ok(Born::NotFresh("a node is registered for it"))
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
            born(&b, FirstWriter::Node("a"), v(0, 9)).await,
            Ok(Born::Created(v(0, 9)))
        );
    }

    /// Section 3: the first deploy of a fresh app must not shut the
    /// prefix's live nodes out of it. It creates the lower of its own
    /// version and the lowest live version under the prefix (of every
    /// app: the new app has no node yet), and nothing when that is not
    /// above what no record means or a live version does not parse. A
    /// node that starts later creates the floor the deploy left out.
    #[tokio::test]
    async fn a_first_deploy_never_shuts_out_the_live_nodes() {
        let lower = async |cli: Minor, versions: &[&str]| {
            let b = bucket();
            for (i, version) in versions.iter().enumerate() {
                b.put_body(
                    &format!("nodes/n{i}"),
                    node_body_of("acme/blog", &format!("n{i}"), version, "live", "take"),
                )
                .await
                .unwrap();
            }
            let got = born(&b, FirstWriter::Deploy, cli).await.unwrap();
            (got, floor_of(&b).await, b)
        };
        // No node live under the prefix: the CLI's own version.
        let (got, floor, _) = lower(v(0, 9), &[]).await;
        assert_eq!((got, floor), (Born::Created(v(0, 9)), Some(v(0, 9))));
        // Nodes one minor version behind the CLI: their version.
        let (got, floor, _) = lower(v(0, 10), &["0.9.0", "0.10.0", "0.9.3"]).await;
        assert_eq!((got, floor), (Born::Created(v(0, 9)), Some(v(0, 9))));
        // Nodes ahead of the CLI: the CLI's.
        let (got, floor, _) = lower(v(0, 9), &["0.10.0"]).await;
        assert_eq!((got, floor), (Born::Created(v(0, 9)), Some(v(0, 9))));
        // Nodes of 0.8.1 under a 0.9 CLI: 0.8 is what no record means,
        // so nothing is written, and those nodes start into the new app.
        let (got, floor, b) = lower(v(0, 9), &["0.9.0", "0.8.1"]).await;
        assert!(matches!(got, Born::NotFresh(_)), "{got:?}");
        assert_eq!(floor, None);
        // The deploy lands. Once the 0.8.1 node is gone, the first node
        // of the app, of 0.9, creates the floor the deploy left out,
        // whatever the deploy.
        b.put_body("apps/acme/shop/current", b"x".to_vec())
            .await
            .unwrap();
        b.put_body(
            "nodes/n1",
            node_body_of("acme/blog", "n1", "0.9.0", "live", "take"),
        )
        .await
        .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Node("s1"), v(0, 9)).await,
            Ok(Born::Created(v(0, 9)))
        );
        // The scenario of the review, whole: nodes of 0.8.1 serve another
        // app; a 0.9 `wasmkeep` deploys a new app (no floor, rightly);
        // the first node restarted for it runs 0.9. It must not create a
        // floor above the lowest live version, or the 0.8.1 nodes still
        // to be moved to the new app would be shut out for good.
        let (got, floor, b) = lower(v(0, 9), &["0.8.1", "0.8.1"]).await;
        assert!(matches!(got, Born::NotFresh(_)), "{got:?}");
        assert_eq!(floor, None);
        b.put_body("apps/acme/shop/current", b"x".to_vec())
            .await
            .unwrap();
        let first = born(&b, FirstWriter::Node("s1"), v(0, 9)).await.unwrap();
        assert!(matches!(first, Born::NotFresh(_)), "{first:?}");
        assert_eq!(floor_of(&b).await, None, "no floor above 0.8");
        // Its own live lease (a restart within the horizon) is not
        // another node; the 0.8.1 nodes still are.
        put(&b, "s1", "0.9.0", "live").await;
        let again = born(&b, FirstWriter::Node("s1"), v(0, 9)).await.unwrap();
        assert!(matches!(again, Born::NotFresh(_)), "{again:?}");
        // One version later, beside nodes of 0.9: the floor is 0.9, not
        // the starting node's 0.10.
        let (_, _, b) = lower(v(0, 10), &["0.8.1"]).await;
        b.put_body(
            "nodes/n0",
            node_body_of("acme/blog", "n0", "0.9.0", "live", "take"),
        )
        .await
        .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Node("s1"), v(0, 10)).await,
            Ok(Born::Created(v(0, 9)))
        );
        assert_eq!(floor_of(&b).await, Some(v(0, 9)));
        // A live version that does not parse: nothing.
        let (got, floor, _) = lower(v(0, 10), &["0.9.0", "nine"]).await;
        assert!(matches!(got, Born::NotFresh(_)), "{got:?}");
        assert_eq!(floor, None);
        // A stopped node of an old version is not live: it does not count.
        let b = bucket();
        b.put_body(
            "nodes/gone",
            node_body_of("acme/blog", "gone", "0.8.1", "released", "take"),
        )
        .await
        .unwrap();
        assert_eq!(
            born(&b, FirstWriter::Deploy, v(0, 9)).await,
            Ok(Born::Created(v(0, 9)))
        );

        // The rule alone.
        let at = |version: &str| live("n", version);
        assert_eq!(deploy_floor(v(0, 8), []), Some(v(0, 8)));
        assert_eq!(deploy_floor(v(0, 8), [&at("0.8.1")]), None);
        assert_eq!(deploy_floor(v(0, 9), [&at("0.8.1")]), None);
        assert_eq!(
            deploy_floor(v(0, 11), [&at("0.10.0"), &at("0.9.0")]),
            Some(v(0, 9))
        );
        assert_eq!(deploy_floor(v(0, 9), [&at("0.10.0")]), Some(v(0, 9)));
        assert_eq!(deploy_floor(v(0, 10), [&at("0.10.0"), &at("")]), None);
    }

    /// Section 3, "A restore": the target ends on the higher of its floor
    /// and the backup's, whatever the nodes of other apps under the
    /// prefix run, and never from a `wasmkeep` older than the backup's
    /// floor; a backup without a floor writes one only for a manifest
    /// that needs it, as a first deploy would.
    #[test]
    fn a_restore_keeps_the_higher_floor_and_is_never_below_the_backups() {
        use RestoreFloor::{CreateIfNew, Keep, Raise};
        let at = |version: &str| live("n", version);
        let eight = manifest_format(8).unwrap();
        let none: [&NodeInfo; 0] = [];
        let plan = |this, existing, archived, needs, live: &[&NodeInfo]| {
            restore_floor(this, Ok(existing), archived, needs, live.iter().copied())
        };
        // No floor anywhere, nothing that needs one: as before 0.9.
        assert_eq!(plan(v(0, 9), None, None, None, &none), Ok(Keep));
        assert_eq!(
            plan(
                v(0, 9),
                None,
                None,
                Some(manifest_format(7).unwrap()),
                &none
            ),
            Ok(Keep)
        );
        assert_eq!(plan(v(0, 9), None, None, None, &[&at("0.8.1")]), Ok(Keep));
        // The backup's floor, whatever the restoring version above it.
        for this in [v(0, 9), v(0, 10)] {
            assert_eq!(
                plan(this, None, Some(v(0, 9)), Some(eight), &none),
                Ok(Raise(v(0, 9)))
            );
        }
        assert_eq!(
            plan(v(0, 9), Some(v(0, 8)), Some(v(0, 9)), None, &[&at("0.9.3")]),
            Ok(Raise(v(0, 9)))
        );
        // The higher of the two: the target's is kept when it is.
        for existing in [v(0, 9), v(0, 10)] {
            assert_eq!(
                plan(
                    v(0, 10),
                    Some(existing),
                    Some(v(0, 9)),
                    Some(eight),
                    &[&at("0.8.1")]
                ),
                Ok(Keep),
                "nothing to write, so no live node is asked"
            );
        }
        // The floor is the app's: raised whatever the nodes of other apps
        // under the prefix run. Those it keeps out of the app are named.
        let blog =
            NodeInfo::decode(&node_body_of("acme/blog", "x", "0.8.1", "live", "take")).unwrap();
        let junk =
            NodeInfo::decode(&node_body_of("acme/blog", "y", "junk", "live", "take")).unwrap();
        let own = at("0.8.1");
        let new =
            NodeInfo::decode(&node_body_of("acme/blog", "z", "0.9.0", "live", "take")).unwrap();
        assert_eq!(
            plan(v(0, 9), None, Some(v(0, 9)), None, &[&blog, &junk]),
            Ok(Raise(v(0, 9)))
        );
        assert_eq!(
            shut_out(v(0, 9), "acme/shop", [&blog, &junk, &own, &new]),
            ["x (acme/blog, 0.8.1)", "y (acme/blog, junk)"]
        );
        // Never above the `wasmkeep` that restores.
        let e = plan(v(0, 8), None, Some(v(0, 9)), None, &none).unwrap_err();
        assert!(e.contains("older than the app in the backup"), "{e}");
        // No floor in the backup, and a manifest that needs one.
        assert_eq!(
            plan(v(0, 9), None, None, Some(eight), &none),
            Ok(CreateIfNew(v(0, 9)))
        );
        assert_eq!(
            plan(v(0, 10), None, None, Some(eight), &[&at("0.9.0")]),
            Ok(CreateIfNew(v(0, 9)))
        );
        assert_eq!(
            plan(v(0, 9), Some(v(0, 9)), None, Some(eight), &none),
            Ok(Keep)
        );
        let e = plan(v(0, 9), None, None, Some(eight), &[&at("0.8.1")]).unwrap_err();
        assert!(e.contains("n (acme/shop, 0.8.1)"), "{e}");
        let e = plan(v(0, 8), None, None, Some(eight), &none).unwrap_err();
        assert!(e.contains("this `wasmkeep` is 0.8"), "{e}");
        // A floor that exists and is too low is not the restore's to raise.
        let e = plan(v(0, 9), Some(v(0, 8)), None, Some(eight), &none).unwrap_err();
        assert!(e.contains("cluster upgrade finalize"), "{e}");
        // Unreadable: nothing is planned.
        let e = restore_floor(
            v(0, 9),
            Err(floor::Unknown { len: 3 }),
            Some(v(0, 9)),
            None,
            none,
        )
        .unwrap_err();
        assert!(e.contains("unreadable (3 bytes)"), "{e}");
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
    // The manifest's writer formats its number: 1 to 10 are its decoder's.
    for number in 1..=10 {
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
        // can announce. A sealed form may name a later release still, and
        // so may a backup run of a sealed app: no build writes one before
        // `STATE_SEALING_BUILT`.
        let this = this_minor().unwrap().max(v(0, 9));
        let unbuilt = !STATE_SEALING_BUILT
            && match row.name {
                "wasmkeep-sealed 1" | "wasmkeep-state-key 1" => matches!(row.rule, Rule::Gate(_)),
                "backup run format 3" => row.rule == Rule::CliOnly,
                _ => false,
            };
        assert!(
            row.since <= this
                || unbuilt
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
        hold: None,
        moment: None,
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
        ("wasmkeep-restore 1", renumbered(&request.encode(), "1"), |b| {
            Request::decode(b).is_some()
        }),
        ("wasmkeep-restore 2", renumbered(&request.encode(), "2"), |b| {
            Request::decode(b).is_some()
        }),
        ("wasmkeep-restore 3", request.encode(), |b| {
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

    /// The mark is written only where every node that can start knows it:
    /// the app's floor at 0.9 or later, and no live node of the app
    /// older. Before the finalize, `forget` deletes as it did.
    #[tokio::test]
    async fn the_forgotten_mark_waits_for_the_finalize() {
        let b = bucket();
        put(&b, "nodes/a", node_body("a", "0.9.0", "live", "take")).await;
        put(
            &b,
            "nodes/gone",
            node_body("gone", "0.9.0", "released", "take"),
        )
        .await;
        let gate = async || forget_gate(&b, "acme/shop", NOW, HORIZON).await.unwrap();
        // No floor record: 0.8, a node of 0.8.1 may still start.
        let blocked = gate().await.unwrap_err();
        assert_eq!(
            blocked,
            Blocked::Floor {
                format: "wasmkeep-node-forgotten 1",
                needs: v(0, 9),
                floor: v(0, 8),
            }
        );
        assert!(blocked.to_string().contains("cluster upgrade finalize"));
        // Finalized at 0.9: allowed.
        floor::raise(&b, "formats/acme/shop/floor", v(0, 9))
            .await
            .unwrap();
        assert_eq!(gate().await, Ok(()));
        // A live node of the app that passed its floor read before the
        // finalize: not while it is live.
        put(&b, "nodes/old", node_body("old", "0.8.1", "live", "take")).await;
        assert!(matches!(
            gate().await,
            Err(Blocked::OlderNodes { nodes, .. }) if nodes == ["old (0.8.1)"]
        ));
        // Stopped, it no longer blocks; another app's older node never did.
        put(
            &b,
            "nodes/old",
            node_body("old", "0.8.1", "released", "take"),
        )
        .await;
        put(
            &b,
            "nodes/other",
            node_body_of("acme/blog", "other", "0.8.1", "live", "take"),
        )
        .await;
        assert_eq!(gate().await, Ok(()));
        // An unreadable floor: no mark.
        put(&b, "formats/acme/shop/floor", b"junk".to_vec()).await;
        assert_eq!(gate().await, Err(Blocked::FloorUnreadable { len: 4 }));
        // An app nobody finalized, on the same prefix: its own floor.
        assert!(matches!(
            forget_gate(&b, "acme/blog", NOW, HORIZON).await.unwrap(),
            Err(Blocked::Floor { .. })
        ));
    }
}

/// ADR 0045, section 5: the generation floor is written only at the floor
/// 0.10, with every live node at 0.10 or later announcing `genfloor`.
#[test]
fn the_generation_floor_is_gated_on_the_floor_and_genfloor() {
    let row = format("wasmkeep-generation-floor 1").unwrap();
    assert_eq!(*row, GENERATION_FLOOR);
    let new = node("a", "0.10.0", "live", "take genfloor");
    let blind = node("b", "0.10.0", "live", "take");
    let old = node("c", "0.9.0", "live", "take genfloor");
    assert!(matches!(
        gate(row, Ok(Some(v(0, 9))), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        gate(row, Ok(None), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        gate(row, Ok(Some(v(0, 10))), [&new, &blind]),
        Err(Blocked::Nodes { word: "genfloor", ref nodes, .. }) if nodes == &["b".to_owned()]
    ));
    assert!(matches!(
        gate(row, Ok(Some(v(0, 10))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        gate(row, Err(Unknown { len: 3 }), [&new]),
        Err(Blocked::FloorUnreadable { len: 3 })
    ));
    assert_eq!(gate(row, Ok(Some(v(0, 10))), [&new]), Ok(()));
    assert_eq!(
        gate(row, Ok(Some(v(0, 10))), std::iter::empty::<&NodeInfo>()),
        Ok(())
    );
}

/// Ownership record version 3 (ADR 0046): written only once the app's
/// floor is at 0.12 and every live node announces `witness` and
/// `recorded-head`. Its gate decides whether a tenure may name a new
/// witness; the record's own writer refuses to carry one otherwise.
#[test]
fn version_3_records_are_gated_on_the_floor_witness_and_recorded_head() {
    let row = format("wasmkeep-owner 3").expect("version 3 has a row");
    assert_eq!(row.since, v(0, 12));
    assert_eq!(row.rule, Rule::Gate(&["witness", "recorded-head"]));
    assert_eq!(row.name, crate::recorded_head::OWNER_HEADER_V3);
    let new = node("a", "0.12.0", "live", "take witness recorded-head");
    let no_witness = node("b", "0.12.0", "live", "take recorded-head");
    let no_head = node("c", "0.12.0", "live", "take witness");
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
        gate(row, Ok(Some(v(0, 12))), [&new, &no_head]),
        Err(Blocked::Nodes { word: "recorded-head", ref nodes, .. }) if nodes == &["c".to_owned()]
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

/// A restore's refusal names what the gated manifest carries.
#[test]
fn a_restore_refusal_names_what_its_manifest_carries() {
    for (number, carries) in [
        (8, "apart-from or spread"),
        (9, "`peer-held` class"),
        (10, "a connection"),
    ] {
        let needs = FORMATS
            .iter()
            .find(|f| f.name == format!("wasmkeep-manifest {number}"))
            .unwrap();
        let e = restore_floor(
            v(0, 13),
            Ok(Some(v(0, 7))),
            None,
            Some(needs),
            std::iter::empty::<&NodeInfo>(),
        )
        .unwrap_err();
        assert!(
            e.contains(&format!("wasmkeep-manifest {number} (")) && e.contains(carries),
            "{e}"
        );
    }
}

/// ADR 0032, section 4: a Redis connection, or a component importing
/// `wasmkeep:connect/redis`, needs the floor at 0.14 and every live node
/// at 0.14 announcing `connect-redis`; a node of 0.13 (which refuses the
/// kind) or one without the word blocks it, as does a floor of 0.13.
#[test]
fn a_redis_connection_needs_the_floor_and_the_word() {
    let full = "take front ends flush rate_limits assets apart connect connect-redis";
    let new = node("new", "0.14.0", "live", full);
    let old = node(
        "old",
        "0.13.1",
        "live",
        "take front ends flush rate_limits assets apart connect",
    );
    let quiet = node(
        "quiet",
        "0.14.0",
        "live",
        "take front ends flush rate_limits assets apart connect",
    );
    assert_eq!(connect_redis(Ok(Some(v(0, 14))), [&new]), Ok(()));
    assert!(matches!(
        connect_redis(Ok(Some(v(0, 13))), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        connect_redis(Ok(Some(v(0, 14))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    // Beside an older node, the node is named before the floor.
    assert!(matches!(
        connect_redis(Ok(Some(v(0, 13))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        connect_redis(Ok(Some(v(0, 14))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect-redis",
            ..
        })
    ));
    let e = connect_redis(Ok(Some(v(0, 13))), [&new])
        .unwrap_err()
        .to_string();
    assert!(e.contains("finalize"), "{e}");
}

/// ADR 0032, section 9 as amended for 0.15: a secrets write that gives a
/// connection a URL with several hosts needs the floor at 0.15 and every
/// live node at 0.15 announcing `connect`. A node of 0.14 (whose parser
/// refuses the URL) is named before the floor; a write that adds no such
/// URL is never asked.
#[test]
fn a_url_with_several_hosts_needs_the_floor_at_0_15() {
    let words = "take front ends flush rate_limits assets apart connect connect-redis";
    let new = node("new", "0.15.0", "live", words);
    let old = node("old", "0.14.1", "live", words);
    let quiet = node(
        "quiet",
        "0.15.0",
        "live",
        "take front ends flush rate_limits assets apart",
    );
    assert_eq!(connection_hosts(true, Ok(Some(v(0, 15))), [&new]), Ok(()));
    let e = connection_hosts(true, Ok(Some(v(0, 14))), [&new]).unwrap_err();
    assert!(matches!(e, Blocked::Floor { .. }), "{e}");
    let e = e.to_string();
    assert!(
        e.contains("connection url hosts") && e.contains("0.15") && e.contains("finalize"),
        "{e}"
    );
    // Beside an older node, the node is named before the floor.
    for floor in [v(0, 14), v(0, 15)] {
        let e = connection_hosts(true, Ok(Some(floor)), [&new, &old]).unwrap_err();
        assert!(matches!(e, Blocked::OlderNodes { .. }), "{e}");
        assert!(e.to_string().contains("old (0.14.1)"), "{e}");
    }
    assert!(matches!(
        connection_hosts(true, Ok(Some(v(0, 15))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect",
            ..
        })
    ));
    assert!(matches!(
        connection_hosts(true, Err(Unknown { len: 3 }), [&new]),
        Err(Blocked::FloorUnreadable { .. })
    ));
    // Nothing is asked of a write without such a URL.
    for floor in [Ok(Some(v(0, 13))), Err(Unknown { len: 3 })] {
        assert_eq!(connection_hosts(false, floor, [&old]), Ok(()));
    }
    assert_eq!(
        format("connection url hosts").map(|r| r.since),
        Some(CONNECTION_HOSTS_SINCE)
    );
}

/// ADR 0032, section 3 (0.15): a version whose connection line carries
/// `read-only` or `pooler` needs the floor at 0.15 and every live node at
/// 0.15 announcing `connect`; a node of 0.14 (which refuses the manifest
/// whole) is named before the floor; a version without them is never
/// asked.
#[test]
fn connection_keys_need_the_floor_at_0_15() {
    let words = "take front ends flush rate_limits assets apart connect connect-redis";
    let new = node("new", "0.15.0", "live", words);
    let old = node("old", "0.14.1", "live", words);
    let quiet = node(
        "quiet",
        "0.15.0",
        "live",
        "take front ends flush rate_limits assets apart",
    );
    assert_eq!(connection_keys(true, Ok(Some(v(0, 15))), [&new]), Ok(()));
    let e = connection_keys(true, Ok(Some(v(0, 14))), [&new]).unwrap_err();
    assert!(matches!(e, Blocked::Floor { .. }), "{e}");
    assert!(e.to_string().contains("connection keys"), "{e}");
    for floor in [v(0, 14), v(0, 15)] {
        let e = connection_keys(true, Ok(Some(floor)), [&new, &old]).unwrap_err();
        assert!(matches!(e, Blocked::OlderNodes { .. }), "{e}");
        assert!(e.to_string().contains("old (0.14.1)"), "{e}");
    }
    assert!(matches!(
        connection_keys(true, Ok(Some(v(0, 15))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect",
            ..
        })
    ));
    for floor in [Ok(Some(v(0, 13))), Err(Unknown { len: 3 })] {
        assert_eq!(connection_keys(false, floor, [&old]), Ok(()));
    }
    assert_eq!(
        format("connection keys").map(|r| r.since),
        Some(CONNECTION_KEYS_SINCE)
    );
}

/// ADR 0055, section 10: a binding with `pool-total` needs the floor at
/// 0.16 and every live node at 0.16 announcing `pool-total`; a node of
/// 0.15 is named before the floor; a version without one is never asked.
#[test]
fn a_pool_total_needs_the_floor_at_0_16_and_every_node_keeping_claims() {
    let words = "take front ends flush rate_limits assets apart connect pool-total";
    let new = node("new", "0.16.0", "live", words);
    let old = node(
        "old",
        "0.15.1",
        "live",
        "take front ends flush rate_limits assets apart connect",
    );
    let quiet = node(
        "quiet",
        "0.16.0",
        "live",
        "take front ends flush rate_limits assets apart connect",
    );
    assert_eq!(connection_total(true, Ok(Some(v(0, 16))), [&new]), Ok(()));
    let e = connection_total(true, Ok(Some(v(0, 15))), [&new]).unwrap_err();
    assert!(matches!(e, Blocked::Floor { .. }), "{e}");
    assert!(e.to_string().contains("connection total"), "{e}");
    for floor in [v(0, 15), v(0, 16)] {
        let e = connection_total(true, Ok(Some(floor)), [&new, &old]).unwrap_err();
        assert!(matches!(e, Blocked::OlderNodes { .. }), "{e}");
        assert!(e.to_string().contains("old (0.15.1)"), "{e}");
    }
    assert!(matches!(
        connection_total(true, Ok(Some(v(0, 16))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "pool-total",
            ..
        })
    ));
    for floor in [Ok(Some(v(0, 15))), Err(Unknown { len: 3 })] {
        assert_eq!(connection_total(false, floor, [&old]), Ok(()));
    }
    assert_eq!(
        format("connection total").map(|r| r.since),
        Some(CONNECTION_TOTAL_SINCE)
    );
}

/// #627: a binding with `allow-connection` needs the floor at 0.16 and
/// every live node at 0.16 announcing `connect`; a node of 0.15 is named
/// before the floor; a version without one is never asked.
#[test]
fn allow_connection_needs_the_floor_at_0_16() {
    let words = "take front ends flush rate_limits assets apart connect";
    let new = node("new", "0.16.0", "live", words);
    let old = node("old", "0.15.1", "live", words);
    let quiet = node(
        "quiet",
        "0.16.0",
        "live",
        "take front ends flush rate_limits assets apart",
    );
    assert_eq!(connection_allow(true, Ok(Some(v(0, 16))), [&new]), Ok(()));
    let e = connection_allow(true, Ok(Some(v(0, 15))), [&new]).unwrap_err();
    assert!(matches!(e, Blocked::Floor { .. }), "{e}");
    assert!(e.to_string().contains("connection allow"), "{e}");
    for floor in [v(0, 15), v(0, 16)] {
        let e = connection_allow(true, Ok(Some(floor)), [&new, &old]).unwrap_err();
        assert!(matches!(e, Blocked::OlderNodes { .. }), "{e}");
        assert!(e.to_string().contains("old (0.15.1)"), "{e}");
    }
    assert!(matches!(
        connection_allow(true, Ok(Some(v(0, 16))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect",
            ..
        })
    ));
    for floor in [Ok(Some(v(0, 15))), Err(Unknown { len: 3 })] {
        assert_eq!(connection_allow(false, floor, [&old]), Ok(()));
    }
    assert_eq!(
        format("connection allow").map(|r| r.since),
        Some(CONNECTION_ALLOW_SINCE)
    );
}

/// ADR 0032, section 4: a MySQL connection, or a component importing
/// `wasmkeep:connect/mysql`, needs the floor at 0.15 and every live node
/// at 0.15 announcing `connect-mysql`; a node of 0.14 (which refuses the
/// kind) or one without the word blocks it, as does a floor of 0.14.
#[test]
fn a_mysql_connection_needs_the_floor_and_the_word() {
    let full = "take front ends flush rate_limits assets apart connect connect-redis connect-mysql";
    let new = node("new", "0.15.0", "live", full);
    let old = node(
        "old",
        "0.14.1",
        "live",
        "take front ends flush rate_limits assets apart connect connect-redis",
    );
    let quiet = node(
        "quiet",
        "0.15.0",
        "live",
        "take front ends flush rate_limits assets apart connect connect-redis",
    );
    assert_eq!(connect_mysql(Ok(Some(v(0, 15))), [&new]), Ok(()));
    assert!(matches!(
        connect_mysql(Ok(Some(v(0, 14))), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        connect_mysql(Ok(Some(v(0, 15))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        connect_mysql(Ok(Some(v(0, 14))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        connect_mysql(Ok(Some(v(0, 15))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect-mysql",
            ..
        })
    ));
    let e = connect_mysql(Ok(Some(v(0, 14))), [&new])
        .unwrap_err()
        .to_string();
    assert!(e.contains("finalize"), "{e}");
}

/// ADR 0032, section 4: a NATS connection, or a component importing
/// `wasmkeep:connect/nats`, needs the floor at 0.15 and every live node at
/// 0.15 announcing `connect-nats`; a node of 0.14 (which refuses the kind)
/// or one without the word blocks it, as does a floor of 0.14.
#[test]
fn a_nats_connection_needs_the_floor_and_the_word() {
    let full = "take front ends flush rate_limits assets apart connect connect-redis connect-mysql connect-nats";
    let new = node("new", "0.15.0", "live", full);
    let old = node(
        "old",
        "0.14.1",
        "live",
        "take front ends flush rate_limits assets apart connect connect-redis",
    );
    let quiet = node(
        "quiet",
        "0.15.0",
        "live",
        "take front ends flush rate_limits assets apart connect connect-redis connect-mysql",
    );
    assert_eq!(connect_nats(Ok(Some(v(0, 15))), [&new]), Ok(()));
    assert!(matches!(
        connect_nats(Ok(Some(v(0, 14))), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        connect_nats(Ok(Some(v(0, 15))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        connect_nats(Ok(Some(v(0, 15))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect-nats",
            ..
        })
    ));
    let e = connect_nats(Ok(Some(v(0, 14))), [&new])
        .unwrap_err()
        .to_string();
    assert!(e.contains("finalize"), "{e}");
}

/// ADR 0032, section 6: a component importing
/// `wasmkeep:connect/postgres-transactions` needs the floor at 0.15 and
/// every live node at 0.15 announcing `connect-postgres-transactions`; a
/// node of 0.14 (which cannot link it) or one without the word blocks it,
/// as does a floor of 0.14.
#[test]
fn a_postgres_transactions_import_needs_the_floor_and_the_word() {
    let full = "take front ends flush rate_limits assets apart connect connect-redis connect-mysql connect-nats connect-postgres-transactions";
    let new = node("new", "0.15.0", "live", full);
    let old = node(
        "old",
        "0.14.1",
        "live",
        "take front ends flush rate_limits assets apart connect connect-redis",
    );
    let quiet = node(
        "quiet",
        "0.15.0",
        "live",
        "take front ends flush rate_limits assets apart connect connect-redis connect-mysql connect-nats",
    );
    assert_eq!(
        connect_postgres_transactions(Ok(Some(v(0, 15))), [&new]),
        Ok(())
    );
    assert!(matches!(
        connect_postgres_transactions(Ok(Some(v(0, 14))), [&new]),
        Err(Blocked::Floor { .. })
    ));
    assert!(matches!(
        connect_postgres_transactions(Ok(Some(v(0, 15))), [&new, &old]),
        Err(Blocked::OlderNodes { .. })
    ));
    assert!(matches!(
        connect_postgres_transactions(Ok(Some(v(0, 15))), [&new, &quiet]),
        Err(Blocked::Nodes {
            word: "connect-postgres-transactions",
            ..
        })
    ));
    let e = connect_postgres_transactions(Ok(Some(v(0, 14))), [&new])
        .unwrap_err()
        .to_string();
    assert!(e.contains("finalize"), "{e}");
}

/// A move request with an id (ADR 0017, amendment of 2026-12-10) is
/// written only once the app's floor is at 0.14 and no live node is
/// older: a node of 0.13 skips its key and never expires it.
#[test]
fn move_request_ids_are_gated_on_the_floor_at_0_14() {
    let row = format("keys: move request ids").unwrap();
    assert_eq!(*row, MOVE_REQUEST_IDS);
    let new = node("a", "0.14.0", "live", "take");
    let old = node("b", "0.13.1", "live", "take");
    for floor in [Ok(None), Ok(Some(v(0, 13)))] {
        assert!(matches!(
            gate(row, floor, [&new]),
            Err(Blocked::Floor { .. })
        ));
    }
    assert!(matches!(
        gate(row, Ok(Some(v(0, 14))), [&new, &old]),
        Err(Blocked::OlderNodes { ref nodes, .. }) if nodes.len() == 1
    ));
    assert!(matches!(
        gate(row, Err(Unknown { len: 3 }), [&new]),
        Err(Blocked::FloorUnreadable { len: 3 })
    ));
    assert_eq!(gate(row, Ok(Some(v(0, 14))), [&new]), Ok(()));
}

/// An assets index with `protected` lines (#487) is written only once the
/// app's floor is at 0.14 and no live node is older: a node of 0.13
/// refuses the index, and the version with it.
#[test]
fn protected_asset_names_are_gated_on_the_floor_at_0_14() {
    let row = format("wasmkeep-assets 2").unwrap();
    assert_eq!(*row, ASSETS_PROTECTED);
    let new = node("a", "0.14.0", "live", "assets");
    let old = node("b", "0.13.1", "live", "assets");
    let wordless = node("c", "0.14.0", "live", "take");
    for floor in [Ok(None), Ok(Some(v(0, 13)))] {
        assert!(matches!(
            gate(row, floor, [&new]),
            Err(Blocked::Floor { .. })
        ));
    }
    assert!(matches!(
        gate(row, Ok(Some(v(0, 14))), [&new, &old]),
        Err(Blocked::OlderNodes { ref nodes, .. }) if nodes.len() == 1
    ));
    assert!(matches!(
        gate(row, Ok(Some(v(0, 14))), [&new, &wordless]),
        Err(Blocked::Nodes { word: "assets", .. })
    ));
    assert_eq!(gate(row, Ok(Some(v(0, 14))), [&new]), Ok(()));
}

/// The change marker's row: new in 0.17, behind the floor, no word. A
/// node relies on it only from the floor 0.17, which no writer older than
/// 0.17 may write under: below it (no record, 0.16), a node reads the six
/// keys every period, so a 0.16 CLI's delete is seen as before.
#[test]
fn a_node_relies_on_the_change_marker_only_from_its_floor() {
    let row = format("keys: app change marker").expect("the marker has a row");
    assert_eq!(*row, APP_CHANGE_MARKER);
    assert_eq!(row.rule, Rule::Gate(&[]));
    assert_eq!(row.since, v(0, 17));
    assert_eq!(row.since, crate::app_changed::SINCE);
    for floor in [None, Some(v(0, 8)), Some(v(0, 16))] {
        assert!(!crate::app_changed::in_force(floor), "{floor:?}");
    }
    assert!(crate::app_changed::in_force(Some(v(0, 17))));
    // The floor 0.17 shuts out a writer of 0.16: what the reader relies on.
    let none = std::iter::empty::<&NodeInfo>;
    assert!(writer(v(0, 16), Ok(Some(v(0, 17))), none()).is_err());
    assert!(writer(v(0, 17), Ok(Some(v(0, 17))), none()).is_ok());
}
