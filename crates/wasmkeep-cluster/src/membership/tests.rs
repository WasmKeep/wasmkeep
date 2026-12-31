use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::task::{Context, Poll, Waker};

use super::*;

#[derive(Default)]
struct Mem(RefCell<BTreeMap<String, Vec<u8>>>);

/// ADR 0020, amendment of 2026-11-20: a peer whose trust would end
/// before the next round of reads could land is read again early,
/// `lead` before its trust ends (at once if that passed); peers with
/// room are left to the round.
#[test]
fn a_trust_about_to_end_before_the_next_round_lands_is_read_early() {
    let (now, next, lead) = (100_000, 103_000, 2_670);
    // A healthy bucket: every trust ends well after the next round.
    assert_eq!(
        early_reads([("b", 107_500), ("c", 105_700)], now, next, lead),
        None
    );
    // One whose trust ends before `next + lead`: read `lead` ahead.
    assert_eq!(
        early_reads([("b", 107_500), ("c", 105_000)], now, next, lead),
        Some((102_330, vec!["c"]))
    );
    // Already within `lead` of its end, or past it: at once. Every peer
    // due before the round is read with the earliest.
    assert_eq!(
        early_reads(
            [("b", 101_000), ("c", 105_000), ("d", 99_000)],
            now,
            next,
            lead
        ),
        Some((now, vec!["b", "c", "d"]))
    );
}

/// The clamp at first sight (ADR 0020, amendment of 2026-11-20): a
/// heartbeat dated ahead of this clock counts as written when this
/// node first read it, never later, and reading it again does not move
/// that.
#[test]
fn a_heartbeat_dated_ahead_counts_from_its_first_read() {
    let mut seen = FirstSeen::default();
    assert_eq!(seen.written_at("b", 5_000, 1_000), 1_000);
    assert_eq!(seen.written_at("b", 5_000, 3_000), 1_000);
    // Not ahead: its own date.
    assert_eq!(seen.written_at("c", 900, 1_000), 900);
    // A new write is a new first sight.
    assert_eq!(seen.written_at("b", 6_000, 4_000), 4_000);
    assert_eq!(seen.written_at("b", 3_500, 4_100), 3_500);
    // Nodes no longer read are forgotten.
    seen.retain(|id| id == "c");
    assert_eq!(seen.written_at("b", 6_000, 9_000), 6_000);
}

impl Directory for &Mem {
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.0.borrow_mut().insert(key.into(), body);
        Ok(())
    }
    async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Ok(self
            .0
            .borrow()
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
    async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Ok(keys
            .iter()
            .filter_map(|k| Some((k.clone(), self.0.borrow().get(k)?.clone())))
            .collect())
    }
}

struct At<'a>(&'a Cell<u64>);
impl Clock for At<'_> {
    fn now_ms(&self) -> u64 {
        self.0.get()
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms()
    }
}

fn run<F: Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => unreachable!("in-memory futures never suspend"),
    }
}

#[test]
fn reading_the_known_nodes_gives_what_a_listing_gives_for_them() {
    let mem = Mem::default();
    let t = Cell::new(10_000);
    let a = Membership::new(&mem, At(&t), "node-a", "10.0.0.1:7443", 3_000, 500).unwrap();
    let b = Membership::new(&mem, At(&t), "node-b", "10.0.0.2:7443", 3_000, 500).unwrap();
    run(a.heartbeat()).unwrap();
    run(b.heartbeat()).unwrap();
    let listed = run(a.heartbeats()).unwrap();
    let ids = ["node-b".to_owned(), "node-a".to_owned(), "gone".to_owned()];
    // Sorted, the gone one left out, the bodies the same.
    assert_eq!(run(heartbeats_of(&a.directory, &ids)).unwrap(), listed);
    // A node it does not know is not read.
    assert_eq!(
        run(heartbeats_of(&a.directory, &ids[1..2])).unwrap(),
        listed[..1].to_vec()
    );
}

#[test]
fn nodes_appear_and_expire() {
    let mem = Mem::default();
    let (ta, tb) = (Cell::new(1_000), Cell::new(1_000));
    let a = Membership::new(&mem, At(&ta), "node-a", "10.0.0.1:7443", 3_000, 500).unwrap();
    let b = Membership::new(&mem, At(&tb), "node-b", "10.0.0.2:7443", 3_000, 500).unwrap();
    run(a.heartbeat()).unwrap();
    run(b.heartbeat()).unwrap();
    let ids = |m: &Membership<&Mem, At<'_>>| {
        run(m.live_nodes())
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&a), ["node-a", "node-b"]);
    assert_eq!(run(a.live_nodes()).unwrap()[1].address, "10.0.0.2:7443");

    // b stops; a keeps beating. After ttl + skew, b is gone.
    ta.set(1_000 + 3_500);
    run(a.heartbeat()).unwrap();
    assert_eq!(ids(&a), ["node-a", "node-b"]);
    ta.set(1_000 + 3_501);
    assert_eq!(ids(&a), ["node-a"]);
}

#[test]
fn junk_under_the_prefix_is_ignored() {
    let mem = Mem::default();
    let t = Cell::new(0);
    mem.0
        .borrow_mut()
        .insert("nodes/garbage".into(), b"not a heartbeat".to_vec());
    let a = Membership::new(&mem, At(&t), "a", "x:1", 3_000, 0).unwrap();
    run(a.heartbeat()).unwrap();
    assert_eq!(run(a.live_nodes()).unwrap().len(), 1);
}

#[test]
fn a_heartbeat_under_another_key_cannot_pose_as_a_node() {
    // `nodes/x` claiming to be node `a` (to receive calls meant for a),
    // and one with an invalid id: both ignored.
    let mem = Mem::default();
    let t = Cell::new(0);
    let a = Membership::new(&mem, At(&t), "a", "real:1", 3_000, 0).unwrap();
    run(a.heartbeat()).unwrap();
    let forged = NodeInfo {
        clock_ms: None,
        id: "a".into(),
        address: "attacker:1".into(),
        version: "0".into(),
        written_at_ms: 0,
        app: String::new(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: Some(DrainState::Serving),
        reads_secrets: false,
        instance: Some("test".into()),
        lease: Some(NodeState::Live),
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_run_jobs: false,
        can_gate: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        process: None,
    };
    mem.0.borrow_mut().insert("nodes/x".into(), forged.encode());
    mem.0
        .borrow_mut()
        .insert("nodes/x/a".into(), forged.encode());
    let bad_id = NodeInfo {
        id: "Not Valid".into(),
        ..forged.clone()
    };
    mem.0
        .borrow_mut()
        .insert("nodes/Not Valid".into(), bad_id.encode());
    let live = run(a.live_nodes()).unwrap();
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0].address, "real:1");
}

#[test]
fn retired_heartbeat_headers_do_not_decode() {
    for body in [
        b"wasmkeep-node 1\na\nhttp://a\n0.1.0\n5\n".as_slice(),
        b"wasmkeep-node 2\na\nhttp://a\n0.3.0\n5\nt/a\n".as_slice(),
    ] {
        assert_eq!(NodeInfo::decode(body), None);
    }
}

fn tls_node() -> NodeInfo {
    NodeInfo {
        clock_ms: None,
        id: "a".into(),
        address: "http://10.0.0.1:8080".into(),
        version: "1".into(),
        written_at_ms: 5,
        app: "acme/shop".into(),
        cluster_address: Some("https://10.0.0.1:8443".into()),
        tls_pins: vec![[0xab; 32], [0x01; 32]],
        drain: Some(DrainState::Serving),
        reads_secrets: false,
        instance: Some("test".into()),
        lease: Some(NodeState::Live),
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_run_jobs: false,
        can_gate: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        process: None,
    }
}

#[test]
fn line_10_says_the_node_reads_secrets_and_older_readers_ignore_it() {
    let node = NodeInfo {
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: Some(DrainState::Serving),
        reads_secrets: true,
        ..tls_node()
    };
    let body = node.encode();
    let said = format!("\n\n\nserving\nsecrets\n{}\n", MULTI_APP);
    assert!(body.ends_with(said.as_bytes()), "{body:?}");
    assert_eq!(NodeInfo::decode(&body), Some(node.clone()));
    // Without line 10 (a node from before ADR 0016).
    let older = NodeInfo {
        reads_secrets: false,
        ..node
    };
    assert!(!NodeInfo::decode(&older.encode()).unwrap().reads_secrets);
    // Real heartbeats say it.
    let mem = Mem::default();
    let t = Cell::new(0);
    let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
    run(a.heartbeat()).unwrap();
    assert!(run(a.live_nodes()).unwrap()[0].reads_secrets);
}

#[test]
fn a_heartbeat_without_a_readable_drain_line_predates_draining() {
    let base = "wasmkeep-node 3\nlive test\n5\na\nhttp://x:1\n1\nt/\n";
    for body in [
        base.to_owned(),
        format!("{base}\n\n"),
        format!("{base}\n\nleaving\n"),
        format!("{base}\n\nDraining\n"),
    ] {
        let info = NodeInfo::decode(body.as_bytes()).unwrap();
        assert_eq!(info.drain, None, "{body:?}");
    }
}

#[test]
fn a_node_publishes_its_drain_state() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
    run(a.heartbeat()).unwrap();
    assert_eq!(
        run(a.live_nodes()).unwrap()[0].drain,
        Some(DrainState::Serving)
    );
    a.set_drain_state(DrainState::Stuck);
    run(a.heartbeat()).unwrap();
    assert_eq!(
        run(a.live_nodes()).unwrap()[0].drain,
        Some(DrainState::Stuck)
    );
}

#[test]
fn malformed_tls_lines_are_dropped() {
    let base = "wasmkeep-node 3\nlive test\n5\na\nhttp://x:1\n1\nt/\n";
    let pin = "ab".repeat(32);
    let cases = [
        // (line 7, line 8, address kept, pins kept)
        ("http://x:2", pin.as_str(), false, 1),
        ("https://x:2 y", pin.as_str(), false, 1),
        ("https://", pin.as_str(), false, 1),
        ("https://x:2", &pin[..63], true, 0),
        ("https://x:2", &"AB".repeat(32), true, 0),
        ("https://x:2", &format!("{pin} {pin} {pin}"), true, 0),
        ("https://x:2", &format!("{pin}  {pin}"), true, 0),
        ("https://x:2", &format!("{pin} {pin}"), true, 2),
    ];
    for (address, pins, address_kept, pins_kept) in cases {
        let body = format!("{base}{address}\n{pins}\n");
        let info = NodeInfo::decode(body.as_bytes()).unwrap();
        assert_eq!(info.cluster_address.is_some(), address_kept, "{body:?}");
        assert_eq!(info.tls_pins.len(), pins_kept, "{body:?}");
    }
}

#[test]
fn pins_count_only_under_the_nodes_own_key() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let a = Membership::new(&mem, At(&t), "a", "http://real:1", 3_000, 0)
        .unwrap()
        .with_cluster_tls("https://real:2", vec![[7; 32]]);
    run(a.heartbeat()).unwrap();
    // Another key claiming to be a, with the attacker's pin.
    let forged = NodeInfo {
        tls_pins: vec![[9; 32]],
        cluster_address: Some("https://attacker:2".into()),
        ..run(a.live_nodes()).unwrap()[0].clone()
    };
    mem.0.borrow_mut().insert("nodes/x".into(), forged.encode());
    let live = run(a.live_nodes()).unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].tls_pins, vec![[7; 32]]);
    assert_eq!(live[0].cluster_address.as_deref(), Some("https://real:2"));
}

/// A node lease with `node`'s payload, as `NodeLease` writes it.
fn format3(node: &NodeInfo, state: NodeState, instance: &str) -> Vec<u8> {
    NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: node.written_at_ms,
    }
    .encode_with(&node.payload())
}

#[test]
fn a_node_lease_is_a_heartbeat_both_decoders_read() {
    let node = NodeInfo {
        drain: Some(DrainState::Draining),
        reads_secrets: true,
        // Ignored by the payload: the lease line names the process.
        instance: Some("dead".into()),
        ..tls_node()
    };
    let body = format3(&node, NodeState::Live, "beef");
    let read = NodeInfo::decode(&body).unwrap();
    assert_eq!(
        read,
        NodeInfo {
            instance: Some("beef".into()),
            lease: Some(NodeState::Live),
            ..node.clone()
        }
    );
    let o = NodeLeaseObject::decode(&body).unwrap();
    assert_eq!(o.instance.as_deref(), Some("beef"));
    assert_eq!(o.written_at_ms, node.written_at_ms);
    assert_eq!(crate::node_lease::tail(&body), &node.payload()[..]);
}

#[test]
fn a_released_or_fenced_node_is_not_live_whatever_its_age() {
    let node = tls_node();
    for (state, live) in [
        (NodeState::Live, true),
        (NodeState::Released, false),
        (NodeState::Fenced, false),
    ] {
        let read = NodeInfo::decode(&format3(&node, state, "beef")).unwrap();
        assert_eq!(
            is_live(&read, node.written_at_ms, 10_000),
            live,
            "{state:?}"
        );
    }
}

#[test]
fn the_listing_reads_node_leases_and_skips_a_bare_fence() {
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Membership::new(&mem, At(&t), "a", "http://a:1", 3_000, 0)
        .unwrap()
        .with_instance("beef");
    let info = NodeInfo {
        written_at_ms: 1_000,
        ..a.info()
    };
    mem.0
        .borrow_mut()
        .insert("nodes/a".into(), format3(&info, NodeState::Live, "beef"));
    // An operator's fence over an absent object has no payload: it
    // frees records (`node_lease::frees`) but names no address.
    mem.0.borrow_mut().insert(
        "nodes/b".into(),
        NodeLeaseObject {
            state: NodeState::Fenced,
            instance: Some("test".into()),
            written_at_ms: 900,
        }
        .encode(),
    );
    let all = run(a.heartbeats()).unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].id, "a");
    assert_eq!(all[0].instance.as_deref(), Some("beef"));
    assert_eq!(run(a.live_nodes()).unwrap().len(), 1);
    // What the lease task writes after the lease lines.
    assert_eq!(a.lease_payload(), info.payload());
}

/// Format 3's decoder before payload line 10, frozen: what a node of
/// the version before it runs. It reads 9 payload lines, no more.
fn decode_before_load(body: &[u8]) -> Option<NodeInfo> {
    let lease = NodeLeaseObject::decode(body)?;
    let text = std::str::from_utf8(crate::node_lease::tail(body)).ok()?;
    let mut lines = text.lines();
    let id = lines.next()?.to_owned();
    let address = lines.next()?.to_owned();
    let version = lines.next()?.to_owned();
    let app = lines.next()?.to_owned();
    let cluster_address = lines.next().and_then(cluster_address);
    let tls_pins = lines.next().map(pins).unwrap_or_default();
    let drain = lines.next().and_then(DrainState::parse);
    let reads_secrets = lines.next() == Some("secrets");
    lines.next();
    Some(NodeInfo {
        clock_ms: None,
        id,
        address,
        version,
        written_at_ms: lease.written_at_ms,
        app,
        cluster_address,
        tls_pins,
        drain,
        reads_secrets,
        instance: lease.instance,
        lease: Some(lease.state),
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_run_jobs: false,
        can_gate: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        process: None,
    })
}

fn loaded_node() -> NodeInfo {
    NodeInfo {
        drain: Some(DrainState::Serving),
        reads_secrets: true,
        load: Some(Load {
            actors: 12,
            sockets: 3,
            events_per_min: Some(840),
            front_per_min: Some(90),
            actor_room: None,
            socket_room: None,
            misplaced: None,
            above: None,
        }),
        ..tls_node()
    }
}

#[test]
fn payload_line_10_carries_the_load_and_older_readers_ignore_it() {
    let node = loaded_node();
    let payload = String::from_utf8(node.payload()).unwrap();
    let lines: Vec<&str> = payload.lines().collect();
    assert_eq!(lines.len(), 10, "{payload}");
    assert_eq!(lines[8], MULTI_APP);
    assert_eq!(
        lines[9],
        "load actors=12 sockets=3 events_per_min=840 front_per_min=90"
    );
    let body = format3(&node, NodeState::Live, "beef");
    let read = NodeInfo::decode(&body).unwrap();
    assert_eq!(read.load, node.load);
    // A node of the version before reads every other field as before.
    assert_eq!(
        decode_before_load(&body),
        Some(NodeInfo {
            load: None,
            ..read.clone()
        })
    );
    // Unknown yet: `-`.
    let early = NodeInfo {
        load: Some(Load {
            events_per_min: None,
            front_per_min: None,
            ..node.load.unwrap()
        }),
        ..node.clone()
    };
    assert!(
        String::from_utf8(early.payload())
            .unwrap()
            .ends_with("\nload actors=12 sockets=3 events_per_min=- front_per_min=-\n")
    );
    let read = NodeInfo::decode(&format3(&early, NodeState::Live, "beef")).unwrap();
    assert_eq!(read.load, early.load);
    // No load yet: the 9 lines as before, byte for byte.
    let none = NodeInfo { load: None, ..node };
    assert_eq!(
        String::from_utf8(none.payload()).unwrap().lines().count(),
        9
    );
    let said = format!("\nsecrets\n{}\n", MULTI_APP);
    assert!(none.payload().ends_with(said.as_bytes()));
}

/// What a node says on line 11, word for word: no setting withholds `multi-app`, which a
/// process of 0.19 with several apps asks every node of the prefix for.
#[test]
fn a_node_says_the_word_that_a_process_of_0_19_asks_for() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let line = |m: &Membership<&Mem, At<'_>>| {
        let payload = String::from_utf8(m.lease_payload()).unwrap();
        payload.lines().nth(8).unwrap().to_owned()
    };
    let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
    // Whatever version these tests run as.
    let a = a.with_version("0.27.3");
    assert_eq!(line(&a), "multi-app");
    a.set_witness_enabled(true);
    assert_eq!(line(&a), "multi-app witness");
    let read = NodeInfo::decode(&a.info().encode()).unwrap();
    assert_eq!(read.capabilities().collect::<Vec<_>>(), ["witness"]);
}

/// ADR 0068, section 6: the word is said from its release on, by a pre-release of it too,
/// and is read back; a node from before writes of itself what it always did.
#[test]
fn a_node_says_that_it_goes_by_the_record_from_its_release_on() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let release = crate::upgrade::HISTORY_BY_RECORD_RELEASE;
    let before = release.previous().unwrap();
    for (version, says) in [
        (format!("{before}.9"), false),
        (format!("{before}.9+0123456789ab"), false),
        (format!("{release}.0"), true),
        (format!("{release}.0-rc1"), true),
        (format!("{}.0+0123456789ab", release.next()), true),
        ("next".to_owned(), false),
    ] {
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let a = a.with_version(&version);
        let read = NodeInfo::decode(&a.info().encode()).unwrap();
        assert_eq!(read.announces(crate::ancestry::WORD), says, "{version}");
    }
}

/// ADR 0067: the word `gated` is said from the mode's release on, and read back.
#[test]
fn a_node_says_that_it_gates_from_the_modes_release_on() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let release = crate::upgrade::GATED_RELEASE;
    let before = release.previous().unwrap();
    for (version, says) in [
        (format!("{before}.9"), false),
        (format!("{release}.0"), true),
        (format!("{release}.0-rc1"), true),
        (format!("{}.2", release.next()), true),
        ("next".to_owned(), false),
    ] {
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let a = a.with_version(&version);
        let read = NodeInfo::decode(&a.info().encode()).unwrap();
        assert_eq!(read.announces(GATED_WORD), says, "{version}");
        assert_eq!(read.can_gate, says, "{version}");
    }
}

/// ADR 0038: a node says its process's id, when it has one; one that is no id
/// is ignored.
#[test]
fn the_process_is_announced() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let membership = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0)
        .unwrap()
        .with_process("edge-1");
    let decoded = NodeInfo::decode(&format3(&membership.info(), NodeState::Live, "beef")).unwrap();
    assert_eq!(decoded.process.as_deref(), Some("edge-1"));
    let plain = Membership::new(&mem, At(&t), "b", "http://x:1", 3_000, 0).unwrap();
    let decoded = NodeInfo::decode(&format3(&plain.info(), NodeState::Live, "beef")).unwrap();
    assert_eq!(decoded.process, None);
    let words = NodeInfo::words(Some("take process=Bad_Id multi-app"));
    assert_eq!(words.process, None);
    let words = NodeInfo::words(Some("take process=edge-2"));
    assert_eq!(words.process.as_deref(), Some("edge-2"));
}

#[test]
fn a_payload_without_line_10_has_no_load() {
    // A node of the version before: 9 payload lines.
    let body = "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake\n";
    let read = NodeInfo::decode(body.as_bytes()).unwrap();
    assert_eq!(read.drain, Some(DrainState::Serving));
    assert_eq!(read.load, None);
}

#[test]
fn a_malformed_load_line_is_ignored() {
    let base = "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake\n";
    let read = |line: &str| {
        let info = NodeInfo::decode(format!("{base}{line}\n").as_bytes()).unwrap();
        // The other fields are unaffected.
        assert_eq!(info.drain, Some(DrainState::Serving), "{line}");
        info.load
    };
    for bad in [
        "",
        "load",
        "loads actors=1 sockets=2",
        "load actors=1",
        "load sockets=2",
        "load actors=-1 sockets=2",
        "load actors=+1 sockets=2",
        "load actors=1 sockets=x",
        "load actors=- sockets=2",
        "load actors=1 sockets=2 events_per_min=lots",
        "load actors=1 sockets=2 events_per_min=",
        "load actors=1 actors=2 sockets=2",
        "load actors=99999999999999999999 sockets=2",
        "actors=1 sockets=2",
    ] {
        assert_eq!(read(bad), None, "{bad:?}");
    }
    let ok = |actors, sockets, events_per_min| {
        Some(Load {
            actors,
            sockets,
            events_per_min,
            front_per_min: None,
            actor_room: None,
            socket_room: None,
            misplaced: None,
            above: None,
        })
    };
    assert_eq!(read("load actors=1 sockets=2"), ok(1, 2, None));
    assert_eq!(
        read("load sockets=2 actors=1 events_per_min=7"),
        ok(1, 2, Some(7))
    );
    // Front requests, and a line from before them (no key): unknown.
    assert_eq!(
        read("load actors=1 sockets=2 events_per_min=7 front_per_min=30"),
        Some(Load {
            front_per_min: Some(30),
            ..ok(1, 2, Some(7)).unwrap()
        })
    );
    assert_eq!(
        read("load actors=1 sockets=2 events_per_min=7 front_per_min=-"),
        ok(1, 2, Some(7))
    );
    for bad in [
        "load actors=1 sockets=2 front_per_min=lots",
        "load actors=1 sockets=2 front_per_min=1 front_per_min=2",
    ] {
        assert_eq!(read(bad), None, "{bad:?}");
    }
    // A later version's keys and words are skipped.
    assert_eq!(
        read("load actors=1 sockets=2 events_per_min=- queued=4 busy"),
        ok(1, 2, None)
    );
}

/// `Load::parse` of 0.5.x and of 0.6 before placement, verbatim but
/// for its result (the four fields it knew): frozen, so a change to the
/// line that an older reader cannot read fails here (ADR 0041,
/// section 2).
fn frozen_parse_before_rooms(line: &str) -> Option<(u64, u64, Option<u64>, Option<u64>)> {
    let mut words = line.split_whitespace();
    if words.next()? != "load" {
        return None;
    }
    let (mut actors, mut sockets, mut events, mut front) = (None, None, None, None);
    for word in words {
        let Some((key, value)) = word.split_once('=') else {
            continue;
        };
        let slot = match key {
            "actors" => &mut actors,
            "sockets" => &mut sockets,
            "events_per_min" => &mut events,
            "front_per_min" => &mut front,
            _ => continue,
        };
        if slot.is_some() {
            return None;
        }
        let rate = key == "events_per_min" || key == "front_per_min";
        *slot = Some(if rate && value == "-" {
            None
        } else {
            Some(number(value)?)
        });
    }
    Some((actors??, sockets??, events.flatten(), front.flatten()))
}

/// The load line as a 0.9 reader parses it (rooms, no `misplaced`):
/// unknown keys skipped. Frozen; never update it.
fn frozen_parse_0_9(line: &str) -> Option<(u64, u64, Option<u64>, Option<u64>)> {
    let mut words = line.split_whitespace();
    if words.next()? != "load" {
        return None;
    }
    let (mut actors, mut sockets, mut ar, mut sr) = (None, None, None, None);
    for word in words {
        let Some((key, value)) = word.split_once('=') else {
            continue;
        };
        let slot = match key {
            "actors" => &mut actors,
            "sockets" => &mut sockets,
            "actor_room" => &mut ar,
            "socket_room" => &mut sr,
            "events_per_min" | "front_per_min" => continue,
            _ => continue,
        };
        if slot.is_some() {
            return None;
        }
        *slot = Some(number(value)?);
    }
    Some((actors?, sockets?, ar, sr))
}

#[test]
fn the_load_line_carries_misplaced_and_older_readers_skip_it() {
    let load = Load {
        actors: 5,
        sockets: 70,
        events_per_min: None,
        front_per_min: None,
        actor_room: Some(95),
        socket_room: Some(930),
        misplaced: Some(3),
        above: None,
    };
    let line = load.line();
    assert_eq!(
        line,
        "load actors=5 sockets=70 events_per_min=- front_per_min=- actor_room=95 socket_room=930 misplaced=3"
    );
    assert_eq!(Load::parse(&line), Some(load));
    assert_eq!(frozen_parse_0_9(&line), Some((5, 70, Some(95), Some(930))));
    assert_eq!(frozen_parse_before_rooms(&line), Some((5, 70, None, None)));
    // A node of an earlier version writes none: unknown, not 0.
    let old = "load actors=1 sockets=2 actor_room=3 socket_room=4";
    assert_eq!(Load::parse(old).map(|l| l.misplaced), Some(None));
    for bad in [
        "load actors=1 sockets=2 misplaced=x",
        "load actors=1 sockets=2 misplaced=1 misplaced=2",
    ] {
        assert_eq!(Load::parse(bad), None, "{bad:?}");
    }
}

/// ADR 0057, section 10: `above=<seconds|->` after the other keys,
/// written only by a node with moves by load on; older readers skip
/// it, and the word `load-moves` is a capability word like the others.
#[test]
fn the_load_line_carries_above_and_older_readers_skip_it() {
    let mut load = Load {
        actors: 5,
        sockets: 0,
        events_per_min: None,
        front_per_min: None,
        actor_room: Some(95),
        socket_room: Some(930),
        misplaced: Some(0),
        above: Some(Some(312)),
    };
    let line = load.line();
    assert_eq!(
        line,
        "load actors=5 sockets=0 events_per_min=- front_per_min=- actor_room=95 socket_room=930 misplaced=0 above=312"
    );
    assert_eq!(Load::parse(&line), Some(load));
    assert_eq!(frozen_parse_0_9(&line), Some((5, 0, Some(95), Some(930))));
    load.above = Some(None);
    assert!(load.line().ends_with(" above=-"));
    assert_eq!(Load::parse(&load.line()), Some(load));
    load.above = None;
    assert!(!load.line().contains("above"));
    assert_eq!(Load::parse(&load.line()).unwrap().above, None);
    assert_eq!(Load::parse("load actors=1 sockets=2 above=x"), None);
    assert_eq!(Load::parse("load actors=1 sockets=2 above=1 above=2"), None);
    assert!(NodeInfo::words(Some("take place load-moves")).can_load_moves);
    assert!(!NodeInfo::words(Some("take place")).can_load_moves);
    let on = NodeInfo {
        can_load_moves: true,
        ..loaded_node()
    };
    assert!(on.announces(crate::rebalance::by_load::WORD));
    assert!(!loaded_node().announces(crate::rebalance::by_load::WORD));
}

#[test]
fn the_load_line_carries_the_rooms_and_older_readers_skip_them() {
    let load = Load {
        actors: 12,
        sockets: 3,
        events_per_min: Some(840),
        front_per_min: None,
        actor_room: Some(88),
        socket_room: Some(997),
        misplaced: None,
        above: None,
    };
    let line = load.line();
    assert_eq!(
        line,
        "load actors=12 sockets=3 events_per_min=840 front_per_min=- actor_room=88 socket_room=997"
    );
    assert_eq!(Load::parse(&line), Some(load));
    // A reader of 0.5.x, or of 0.6 before placement, reads the rest.
    assert_eq!(
        frozen_parse_before_rooms(&line),
        Some((12, 3, Some(840), None))
    );
    // Through the whole heartbeat too: line 10 as written.
    let node = NodeInfo {
        load: Some(load),
        can_place: true,
        can_witness: false,
        can_wasi3: false,
        can_run_jobs: false,
        can_gate: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        ..loaded_node()
    };
    let body = format3(&node, NodeState::Live, "beef");
    let read = NodeInfo::decode(&body).unwrap();
    assert_eq!(read.load, Some(load));
    assert!(read.can_place);
    let payload = String::from_utf8(node.payload()).unwrap();
    let line10 = payload.lines().nth(9).unwrap();
    assert_eq!(
        frozen_parse_before_rooms(line10),
        Some((12, 3, Some(840), None))
    );
    assert_eq!(
        decode_before_load(&body).map(|n| n.id),
        Some(read.id.clone())
    );
    // Without rooms (a node of an earlier version): none read.
    let old = "load actors=1 sockets=2 events_per_min=- front_per_min=-";
    assert_eq!(
        Load::parse(old).map(|l| (l.actor_room, l.socket_room)),
        Some((None, None))
    );
    // Rooms are counts; one repeated or malformed spoils the line.
    for bad in [
        "load actors=1 sockets=2 actor_room=-",
        "load actors=1 sockets=2 actor_room=x",
        "load actors=1 sockets=2 socket_room=1 socket_room=2",
        "load actors=1 sockets=2 actor_room=-1",
    ] {
        assert_eq!(Load::parse(bad), None, "{bad:?}");
    }
    // One room alone is read as given.
    assert_eq!(
        Load::parse("load actors=1 sockets=2 actor_room=5").map(|l| l.actor_room),
        Some(Some(5))
    );
    // `wasi3` (ADR 0048): read like the others, announced only by a
    // node whose operator opted in, and unknown to older readers.
    assert!(NodeInfo::words(Some("take wasi3")).can_wasi3);
    assert!(!NodeInfo::words(Some("take traces")).can_wasi3);
    assert!(!loaded_node().announces("wasi3"));
    let opted_in = NodeInfo {
        can_wasi3: true,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        ..loaded_node()
    };
    assert!(opted_in.announces("wasi3"));
    assert!(
        NodeInfo::words(Some(&opted_in.capabilities().collect::<Vec<_>>().join(" "))).can_wasi3
    );
    // `place` is a capability word like the others, off by default.
    assert!(NodeInfo::words(Some("take place")).can_place);
    assert!(!NodeInfo::words(Some("take")).can_place);

    assert!(node.capabilities().any(|w| w == "place"));
    assert!(!loaded_node().capabilities().any(|w| w == "place"));
    // `traces` likewise: announced only with tracing on, last on the
    // line, and unknown to a reader that predates it.
    assert!(NodeInfo::words(Some("take traces")).can_trace);
    assert!(!NodeInfo::words(Some("take apart")).can_trace);
    let traced = NodeInfo {
        can_trace: true,
        ..loaded_node()
    };
    assert_eq!(traced.capabilities().last(), Some("traces"));
    assert!(!loaded_node().announces("traces"));
}

#[test]
fn a_node_publishes_its_load_once_set() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
    assert_eq!(a.load(), None);
    assert_eq!(
        String::from_utf8(a.lease_payload())
            .unwrap()
            .lines()
            .count(),
        9
    );
    let load = Load {
        actors: 2,
        sockets: 1,
        events_per_min: None,
        front_per_min: None,
        actor_room: None,
        socket_room: None,
        misplaced: None,
        above: None,
    };
    a.set_load(load);
    let body = format3(
        &NodeInfo::decode(&format3(&a.info(), NodeState::Live, "beef")).unwrap(),
        NodeState::Live,
        "beef",
    );
    assert_eq!(NodeInfo::decode(&body).unwrap().load, Some(load));
    assert!(
        a.lease_payload()
            .ends_with(b"\nload actors=2 sockets=1 events_per_min=- front_per_min=-\n")
    );
}

/// With a source, each payload reads the load as it is built, with the
/// drain state of the same moment: a takeover shows at the next lease
/// write, and `drained` never comes with actors sampled before it.
#[test]
fn a_load_source_is_read_when_each_payload_is_built() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mem = Mem::default();
    let t = Cell::new(0);
    let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
    let actors = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&actors);
    a.set_load_source(Box::new(move || Load {
        actors: seen.load(Ordering::SeqCst),
        sockets: 0,
        events_per_min: None,
        front_per_min: None,
        actor_room: None,
        socket_room: None,
        misplaced: None,
        above: None,
    }));
    let line = |a: &Membership<&Mem, At<'_>>| {
        String::from_utf8(a.lease_payload())
            .unwrap()
            .lines()
            .last()
            .unwrap()
            .to_owned()
    };
    assert_eq!(
        line(&a),
        "load actors=0 sockets=0 events_per_min=- front_per_min=-"
    );
    // An actor taken over: the very next payload has it.
    actors.store(1, Ordering::SeqCst);
    assert_eq!(
        line(&a),
        "load actors=1 sockets=0 events_per_min=- front_per_min=-"
    );
    // Handed over, then drained: both in the next payload.
    actors.store(0, Ordering::SeqCst);
    a.set_drain_state(DrainState::Drained);
    let info = NodeInfo::decode(&format3(&a.info(), NodeState::Live, "beef")).unwrap();
    assert_eq!(info.drain, Some(DrainState::Drained));
    assert_eq!(info.load.map(|l| l.actors), Some(0));
    assert_eq!(a.load().map(|l| l.actors), Some(0), "the last read kept");
}

#[test]
fn node_ids_are_checked() {
    for ok in ["a", "node-1", &"x".repeat(64)] {
        assert!(validate_node_id(ok).is_ok(), "{ok}");
    }
    for bad in ["", "Node", "a/b", "a b", &"x".repeat(65)] {
        assert!(validate_node_id(bad).is_err(), "{bad}");
    }
}

/// The mark `cluster forget` leaves while it removes a released lease
/// (ADR 0043) is not a node: no listing and no read by key gives one
/// for it.
#[test]
fn a_forgotten_mark_is_not_a_node() {
    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Membership::new(&mem, At(&t), "a", "x:1", 3_000, 0).unwrap();
    run(a.heartbeat()).unwrap();
    mem.0
        .borrow_mut()
        .insert("nodes/b".into(), crate::node_lease::encode_forgotten(900));
    let ids = |nodes: Vec<NodeInfo>| nodes.into_iter().map(|n| n.id).collect::<Vec<_>>();
    assert_eq!(ids(run(a.live_nodes()).unwrap()), ["a"]);
    assert_eq!(ids(run(a.heartbeats()).unwrap()), ["a"]);
    assert_eq!(ids(run(all_heartbeats(&&mem)).unwrap()), ["a"]);
    assert_eq!(
        ids(run(heartbeats_of(&&mem, &["a".to_owned(), "b".to_owned()])).unwrap()),
        ["a"]
    );
}
#[test]
fn an_0_11_heartbeat_reader_ignores_the_appended_store_keys() {
    let mut node = tls_node();
    node.load = Some(Load::default());
    let old_body = format3(&node, NodeState::Live, "beef");
    let id = crate::witness::StoreId([0xab; 16]);
    node.witness_store = Some(id);
    // And the words of 0.25 (#1046), which a node of 0.23 skips as this one does.
    let mark = "7:000000000000beef".parse().unwrap();
    node.witness_says = crate::witness::beat::Says {
        beat: Some(mark),
        past: vec![crate::witness::beat::Said {
            store: id,
            beat: mark,
        }],
        older: vec![id],
    };
    // And one of 0.26, which both skip.
    node.https_ends = Some(1_803_902_400);
    let body = format3(&node, NodeState::Live, "beef");
    assert_eq!(
        NodeInfo::decode(&body).unwrap().witness_says,
        node.witness_says
    );
    assert_eq!(NodeInfo::decode(&body).unwrap().https_ends, node.https_ends);
    // Whoever fences the node, or releases it, leaves them in its lease.
    let words = crate::node_lease::tail(&body);
    let words = crate::node_lease::stopped_complete(words, "beef");
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("beef".into()),
        written_at_ms: 9,
    }
    .encode_with(&words);
    assert_eq!(
        NodeInfo::decode(&fence).unwrap().witness_says,
        node.witness_says
    );
    assert_eq!(
        NodeInfo::decode(&body).unwrap().witness_store,
        node.witness_store
    );
    assert!(!NodeInfo::decode(&body).unwrap().can_witness);
    // Frozen 0.11 payload reader: the lease, eight fixed fields,
    // its known capability words/keys, and the load line. It reads
    // past every unknown word without interpreting it.
    let old = |bytes: &[u8]| {
        let lease = NodeLeaseObject::decode(bytes).unwrap();
        let tail = std::str::from_utf8(crate::node_lease::tail(bytes)).unwrap();
        let mut lines = tail.lines();
        let fields: Vec<String> = lines.by_ref().take(8).map(str::to_owned).collect();
        let words: Vec<String> = lines
            .next()
            .unwrap()
            .split_whitespace()
            .filter(|word| {
                matches!(
                    *word,
                    "take"
                        | "front"
                        | "handoff"
                        | "ends"
                        | "flush"
                        | "rate_limits"
                        | "assets"
                        | "blobs"
                        | "restore"
                        | "actor-restore"
                        | "recorded-head"
                        | "multi-app"
                        | "place"
                        | "apart"
                        | "genfloor"
                        | "traces"
                ) || word.starts_with("process=")
            })
            .map(str::to_owned)
            .collect();
        let load = lines.next().and_then(Load::parse);
        (lease, fields, words, load)
    };
    assert_eq!(old(&body), old(&old_body));
    let bad = String::from_utf8(body)
        .unwrap()
        .replace(&"ab".repeat(16), "junk");
    assert_eq!(
        NodeInfo::decode(bad.as_bytes()).unwrap().witness_store,
        None
    );
}

/// ADR 0051, section 9: the word and the line of an encrypted app read back; a
/// reader of 0.18, which takes the load from the line after the capability words
/// and stops, reads the rest of the heartbeat as before, with or without a load.
/// A node that says nothing of it writes the heartbeat it always did.
#[test]
fn an_0_18_heartbeat_reader_passes_over_what_a_node_says_of_an_encrypted_app() {
    let sealed = SealedState {
        secrets: vec!["00112233445566aa".into()],
        keys: vec![0, 1],
        ..SealedState::default()
    };
    // Frozen 0.18 payload reader, of the words that existed by then.
    let old = |bytes: &[u8]| {
        let tail = std::str::from_utf8(crate::node_lease::tail(bytes)).unwrap();
        let mut lines = tail.lines();
        let fields: Vec<String> = lines.by_ref().take(8).map(str::to_owned).collect();
        let words = lines.next().unwrap().split_whitespace();
        let words: Vec<String> = words
            .filter(|word| *word != "sealed-state")
            .map(str::to_owned)
            .collect();
        (fields, words, lines.next().and_then(Load::parse))
    };
    for load in [None, Some(Load::default())] {
        let mut node = tls_node();
        node.load = load;
        let before = format3(&node, NodeState::Live, "beef");
        node.can_sealed_state = true;
        node.sealed_state = Some(sealed.clone());
        let body = format3(&node, NodeState::Live, "beef");
        assert_eq!(old(&body), old(&before));
        let read = NodeInfo::decode(&body).unwrap();
        assert!(read.announces("sealed-state"));
        assert_eq!((read.load, read.sealed_state), (load, Some(sealed.clone())));
        let read = NodeInfo::decode(&before).unwrap();
        assert_eq!((read.can_sealed_state, read.sealed_state), (false, None));
        // A line that is not one says nothing, and spoils nothing.
        let bad = String::from_utf8(body)
            .unwrap()
            .replace("keys=0,1", "keys=x");
        let read = NodeInfo::decode(bad.as_bytes()).unwrap();
        assert_eq!((read.load, read.sealed_state), (load, None));
    }

    let mem = Mem::default();
    let t = Cell::new(1_000);
    let a = Membership::new(&mem, At(&t), "a", "x:1", 3_000, 0).unwrap();
    let before = a.lease_payload();
    a.set_sealed_source(Box::new(|| (false, None)));
    assert_eq!(a.lease_payload(), before);
}

#[test]
fn this_node_never_claims_to_run_jobs() {
    let mem = Mem::default();
    let t = Cell::new(0);
    let m = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
    assert!(!m.info().announces("jobs"));
    let payload = String::from_utf8(m.lease_payload()).unwrap();
    assert!(!payload.split_whitespace().any(|word| word == "jobs"));
}

/// How far a node's clock is from the bucket's, said and read, also negative; a node of
/// before says nothing, and what does not read is nothing.
#[test]
fn a_heartbeat_says_how_far_its_clock_is_from_the_buckets() {
    let node = NodeInfo {
        clock_ms: Some(-4_321),
        ..tls_node()
    };
    let text = String::from_utf8(node.payload()).unwrap();
    assert!(
        text.lines().nth(8).unwrap().contains(" clock=-4321"),
        "{text}"
    );
    let read = |text: &str| {
        let body = format!("wasmkeep-node 3\nlive i\n5\n{text}");
        NodeInfo::decode(body.as_bytes()).unwrap().clock_ms
    };
    assert_eq!(read(&text), Some(-4_321));
    assert_eq!(read(&text.replace(" clock=-4321", "")), None);
    assert_eq!(read(&text.replace("clock=-4321", "clock=soon")), None);
}

#[test]
fn jobs_payload_follows_service_readiness_and_defaults_to_unsupported() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let mem = Mem::default();
    let now = Cell::new(1_000);
    let member = Membership::new(&mem, At(&now), "a", "http://a:1", 3_000, 0).unwrap();
    let published = || {
        let mut body = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("test".into()),
            written_at_ms: now.get(),
        }
        .encode();
        body.extend(member.lease_payload());
        NodeInfo::decode(&body).unwrap().can_run_jobs
    };
    assert!(
        !published(),
        "generic membership cannot advertise from a build constant"
    );
    let ready = Arc::new(AtomicBool::new(false));
    let source = Arc::clone(&ready);
    member.set_jobs_source(Box::new(move || source.load(Ordering::Acquire)));
    assert!(!published());
    ready.store(true, Ordering::Release);
    assert!(published());
    ready.store(false, Ordering::Release);
    assert!(
        !published(),
        "a stopped service withdraws jobs from its next payload"
    );
    member.set_jobs_source(Box::new(|| true));
    assert!(
        !published(),
        "a second source cannot replace the service lifecycle"
    );
}
