//! Placement at wake-up between nodes (ADR 0041): a node clearly fuller
//! than another sends the wake-up of an actor nobody holds there, once,
//! and that node acquires it; every row of the hop's table (section 6)
//! against a peer this test plays; upgrades never placed; a node that
//! joins fills from the others' wake-ups without anything moving back.

use std::sync::Mutex;

use super::*;

/// A node of class `t` with placement on and `resident` slots.
async fn placing_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    resident: usize,
) -> Node {
    placing_node_with(id, data, store, resident, true).await
}

async fn placing_node_with(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    resident: usize,
    placement: bool,
) -> Node {
    placing_node_full(id, data, store, resident, placement, &["t"], None).await
}

/// `classes` served; `view_every`: this node's heartbeat period (how often
/// it reads the others' heartbeats), the harness's 100 ms if `None`.
async fn placing_node_full(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    resident: usize,
    placement: bool,
    classes: &[&str],
    view_every: Option<Duration>,
) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(600),
        classes,
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config: &mut ActorConfig| {
            config.mailbox.max_resident = resident;
            let cluster = config.cluster.as_mut().unwrap();
            cluster.placement = placement;
            if let Some(every) = view_every {
                // A lease that allows a 3 s period. A node whose heartbeat
                // is written that rarely is fenced by a peer with the
                // harness's 1 s lease: both take this one.
                if every > Duration::from_millis(100) {
                    cluster.heartbeat = every;
                }
                cluster.lease = LeaseConfig::new(9_000, 200, 200, 100).unwrap();
            }
        },
    )
    .await
}

/// The value of one series of this process's metrics page (0 if absent).
fn metric(series: &str) -> u64 {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    page.lines()
        .find_map(|l| l.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0)
}

const APP: &str = r#"tenant="default",app="default""#;

/// Wakes `t/<name>` on `node` and returns the reply.
async fn wake(node: &Node, name: &str) -> Reply {
    send(node.addr, "GET", &format!("/actor/t/{name}/fired"), "").await
}

/// What the peer this test plays answers a placed hop.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Answer {
    /// `503` with `x-wasmkeep-placed: refused`.
    Refuse = 0,
    /// `200`, served by it.
    Serve = 1,
    /// Reads the hop, then closes the connection without an answer.
    Drop = 2,
    /// `503` with `x-wasmkeep-owner-seen`: another node owns the actor.
    Moved = 3,
    /// `503` answered by its actor, which sets that header itself.
    Forged = 4,
}

/// A peer of `default/default` that only this test runs: its heartbeat
/// written every 100 ms, announcing `place` with room for 100 residents,
/// and an HTTP listener that records every actor hop it reads, with when
/// it read it.
struct FakePeer {
    hops: Arc<Mutex<Vec<(std::time::Instant, String)>>>,
    answer: Arc<AtomicU8>,
    /// What it answers the next hops, one each, before `answer`.
    next: Arc<Mutex<std::collections::VecDeque<Answer>>>,
    /// Locked by a test: hops are read and not answered meanwhile.
    gate: Arc<tokio::sync::Mutex<()>>,
    /// Its listener's address, which its heartbeats name.
    addr: SocketAddr,
    serve: tokio::task::JoinHandle<()>,
    beat: tokio::task::JoinHandle<()>,
}

impl Drop for FakePeer {
    fn drop(&mut self) {
        self.serve.abort();
        self.beat.abort();
    }
}

impl FakePeer {
    fn set(&self, answer: Answer) {
        self.answer.store(answer as u8, Ordering::SeqCst);
    }

    fn hops(&self) -> Vec<String> {
        self.hops
            .lock()
            .unwrap()
            .iter()
            .map(|(_, head)| head.clone())
            .collect()
    }

    /// When hop `i` was read.
    fn hop_at(&self, i: usize) -> std::time::Instant {
        self.hops.lock().unwrap()[i].0
    }
}

/// The heartbeats of the peer the test plays.
fn beat(store: &Arc<dyn ObjectStore>, addr: SocketAddr) -> tokio::task::JoinHandle<()> {
    let store = Arc::clone(store);
    tokio::spawn(async move {
        use object_store::ObjectStoreExt as _;
        let words = "take front handoff ends flush rate_limits restore actor-restore \
                     recorded-head multi-app assets blobs place apart";
        loop {
            let body = format!(
                "wasmkeep-node 3\nlive f00d\n{}\nfake\nhttp://{addr}\n{}\ndefault/default\n\n\nserving\n\n{words}\n\
                 load actors=0 sockets=0 events_per_min=- front_per_min=- actor_room=100 socket_room=100\n",
                now_ms(),
                wasmkeep_cluster::VERSION,
            );
            let _ = store
                .put(
                    &object_store::path::Path::from("nodes/fake"),
                    object_store::PutPayload::from(body),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
}

async fn fake_peer(store: &Arc<dyn ObjectStore>, answer: Answer) -> FakePeer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hops = Arc::new(Mutex::new(Vec::new()));
    let answer = Arc::new(AtomicU8::new(answer as u8));
    let next = Arc::new(Mutex::new(std::collections::VecDeque::new()));
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let open = Arc::clone(&gate);
    let (seen, mode) = (Arc::clone(&hops), Arc::clone(&answer));
    let first: Arc<Mutex<std::collections::VecDeque<Answer>>> = Arc::clone(&next);
    let serve = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let (seen, mode) = (Arc::clone(&seen), Arc::clone(&mode));
            let (first, open) = (Arc::clone(&first), Arc::clone(&open));
            tokio::spawn(async move {
                let mut buf = Vec::new();
                loop {
                    // One request: its head, then its declared body.
                    let head_end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        let mut chunk = [0u8; 4096];
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let length: usize = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + length {
                        let mut chunk = [0u8; 4096];
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    buf.drain(..head_end + length);
                    let hop = head
                        .split(' ')
                        .nth(1)
                        .is_some_and(|p| p.starts_with("/actor/"));
                    if !hop {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                            .await;
                        continue;
                    }
                    seen.lock().unwrap().push((std::time::Instant::now(), head));
                    drop(open.lock().await);
                    let first = first.lock().unwrap().pop_front();
                    let answer = first.map_or_else(|| mode.load(Ordering::SeqCst), |a| a as u8);
                    let reply: &[u8] = match answer {
                        0 => b"HTTP/1.1 503 Service Unavailable\r\nx-wasmkeep-placed: refused\r\ncontent-length: 0\r\n\r\n",
                        1 => b"HTTP/1.1 200 OK\r\nx-wasmkeep-node: fake\r\ncontent-length: 2\r\n\r\nok",
                        3 => b"HTTP/1.1 503 Service Unavailable\r\nretry-after: 1\r\nx-wasmkeep-owner-seen: other\r\ncontent-length: 0\r\n\r\n",
                        4 => b"HTTP/1.1 503 Service Unavailable\r\nx-wasmkeep-node: fake\r\nx-wasmkeep-owner-seen: other\r\ncontent-length: 0\r\n\r\n",
                        _ => return,
                    };
                    if socket.write_all(reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    // A real node of this version, the first of a fresh app, creates its
    // upgrade floor at start (ADR 0043, section 3); without it a node of
    // 0.10 or later finds a registered node and no floor (read as 0.8),
    // and is refused. Created only when absent, as that node does.
    {
        use wasmkeep_cluster::app_format::floor;
        let _ = store
            .put_opts(
                &object_store::path::Path::from(floor::key("", "default", "default")),
                floor::encode(wasmkeep_cluster::upgrade::this_minor().unwrap()).into(),
                object_store::PutMode::Create.into(),
            )
            .await;
    }
    FakePeer {
        hops,
        answer,
        next,
        gate,
        addr,
        serve,
        beat: beat(store, addr),
    }
}

/// Wakes fresh actors `<prefix>0`, `<prefix>1`... on `node` until the
/// fake peer reads one more hop than `before`: that wake's name and reply.
async fn wake_until_hop(
    node: &Node,
    fake: &FakePeer,
    prefix: &str,
    before: usize,
) -> (String, Reply) {
    for i in 0..60 {
        let name = format!("{prefix}{i}");
        let reply = wake(node, &name).await;
        if fake.hops().len() > before {
            return (name, reply);
        }
        assert_eq!(reply.status, 200, "{name}: {}", reply.head);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no placed hop reached the peer");
}

/// The value of header `name` in a recorded request head.
fn header_of<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

/// Section 6, row by row, against a peer this test plays: a refusal runs
/// the event here and backs the peer off; an answer is returned and sets
/// the owner hint; an ambiguous failure answers 503 and does not run it
/// here. The hop carries the signed mark and the sender.
#[tokio::test(flavor = "multi_thread")]
async fn each_answer_to_a_placed_hop_is_handled_as_the_table_says() {
    // The peer has no cluster listener: plain HTTP only.
    if over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = placing_node("a", data.path(), &store, 10).await;
    // Under the floor with no peer: kept, wherever the fills go.
    for name in ["x0", "x1", "x2"] {
        let r = wake(&a, name).await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "{}",
            r.head
        );
    }
    let fake = fake_peer(&store, Answer::Refuse).await;

    // Refused: run here, by the ordinary path, and the peer backed off.
    let (refused, reply) = wake_until_hop(&a, &fake, "r", 0).await;
    // Backed off for a heartbeat horizon: the next wake stays, unsent. It
    // goes at once, before the checks below: a node that reaches it only
    // once the horizon has passed (a loaded runner) may send it, as the
    // table says, so the count is checked only for a wake that was over
    // (its placement decided) within the horizon of the refusal. A
    // refused wake-up itself is never sent again, whenever this runs.
    let kept = wake(&a, "kept-0").await;
    let kept_by = std::time::Instant::now();
    assert_eq!((kept.status, kept.node.as_deref()), (200, Some("a")));
    let hops = fake.hops();
    let horizon = Duration::from_millis(wasmkeep_server::heartbeat_horizon_ms(
        Duration::from_millis(100),
        &LeaseConfig::new(1_000, 200, 200, 100).unwrap(),
    ));
    if kept_by < fake.hop_at(0) + horizon {
        assert_eq!(hops.len(), 1, "sent while backed off: {hops:#?}");
    }
    let refused_path = format!("/actor/t/{refused}/");
    assert_eq!(
        hops.iter()
            .filter(|h| h
                .split(' ')
                .nth(1)
                .is_some_and(|p| p.starts_with(&refused_path)))
            .count(),
        1,
        "the refused wake-up sent twice: {hops:#?}"
    );
    assert_eq!(
        (reply.status, reply.node.as_deref()),
        (200, Some("a")),
        "{}",
        reply.head
    );
    assert_eq!(lease_holder(&store, &refused).await.as_deref(), Some("a"));
    let hop = &fake.hops()[0];
    let fill: u64 = header_of(hop, "x-wasmkeep-placed")
        .unwrap()
        .parse()
        .unwrap();
    assert!((300..=1000).contains(&fill), "{hop}");
    assert!(header_of(hop, "x-wasmkeep-admitted").is_some(), "{hop}");
    assert!(
        header_of(hop, "x-wasmkeep-sender")
            .unwrap()
            .starts_with("a "),
        "{hop}"
    );
    assert_eq!(header_of(hop, "x-wasmkeep-forwarded"), Some("1"), "{hop}");

    // Answered: returned as it is, and the next request follows the hint.
    fake.set(Answer::Serve);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = fake.hops().len();
    let (served, reply) = wake_until_hop(&a, &fake, "s", before).await;
    assert_eq!(
        (reply.status, reply.node.as_deref()),
        (200, Some("fake")),
        "{}",
        reply.head
    );
    assert_eq!(reply.body, "ok");
    assert_eq!(lease_holder(&store, &served).await, None);
    let again = wake(&a, &served).await;
    assert_eq!(again.node.as_deref(), Some("fake"));
    let hops = fake.hops();
    let followed = hops.last().unwrap();
    assert!(
        followed.contains(&format!("/actor/t/{served}/fired")),
        "{followed}"
    );
    // An ordinary forward now: no mark.
    assert_eq!(header_of(followed, "x-wasmkeep-placed"), None, "{followed}");

    // Ambiguous (read, then the connection dropped): 503, not run here,
    // and the outcome unknown (it may have run there): no `Retry-After`.
    fake.set(Answer::Drop);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = fake.hops().len();
    let (dropped, reply) = wake_until_hop(&a, &fake, "d", before).await;
    assert_eq!(reply.status, 503, "{}", reply.head);
    assert_eq!(reply.retry_after, None, "{}", reply.head);
    assert_eq!(
        reply.header("x-wasmkeep-outcome").as_deref(),
        Some("unknown"),
        "{}",
        reply.head
    );
    assert_eq!(lease_holder(&store, &dropped).await, None);

    // A client's mark, with the forwarded mark: handled as that forward
    // is (here, never forwarded again), and never counted as placed. Here
    // means run, or refused by this node's own admission when its ten
    // slots are full: every wake above that was not placed stays
    // resident, and a loaded runner needs more of them to see one placed.
    fake.set(Answer::Serve);
    let r = send(
        a.addr,
        "GET",
        "/actor/t/forged/fired",
        "x-wasmkeep-placed: 900\r\nx-wasmkeep-forwarded: 1\r\nx-wasmkeep-app: default/default\r\n",
    )
    .await;
    let full = r.status == 503 && r.body.trim() == "actor capacity unavailable";
    assert!(
        full || (r.status, r.node.as_deref()) == (200, Some("a")),
        "{}{}",
        r.head,
        r.body
    );
    assert_eq!(r.header("x-wasmkeep-placed"), None);
    assert!(!fake.hops().iter().any(|h| h.contains("/actor/t/forged/")));
}

/// Section 1: an upgrade is never placed, while a request for another
/// actor at the same moment is; an `actors.call` is placed, and runs here
/// after a refusal (section 6).
#[tokio::test(flavor = "multi_thread")]
async fn upgrades_are_never_placed_and_calls_are() {
    if over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The fake peer announces no `genfloor`: no node creates the app's
    // generation floor beside it (ADR 0045), so the test gives it one.
    markers_cleaned(&store, "default", "default").await;
    let data = tempfile::tempdir().unwrap();
    // The peer first, so a's first listing finds it. The process's
    // resident limit (14 with the tests' 16 instances): x0, the caller
    // below, stays resident.
    let fake = fake_peer(&store, Answer::Serve).await;
    let a = placing_node("a", data.path(), &store, usize::MAX).await;
    settle().await;
    // Under the floor (2 of 14 is 142): kept.
    for name in ["x0", "x1", "x2"] {
        assert_eq!(wake(&a, name).await.node.as_deref(), Some("a"));
    }
    // The peer is in a's view and fresh once a request is placed there.
    let _ = wake_until_hop(&a, &fake, "p", 0).await;
    let before = fake.hops().len();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(upgrade_status(a.addr, "/actor/t/socket").await, 101);
    assert_eq!(lease_holder(&store, "socket").await.as_deref(), Some("a"));
    assert_eq!(fake.hops().len(), before, "an upgrade was sent to the peer");

    // A call from x0 to an actor nobody holds: placed, the mark signed in
    // the call's own signature.
    let before = fake.hops().len();
    let r = send(a.addr, "POST", "/actor/t/x0/call?to=t%2Fcallee", "").await;
    assert_eq!(r.status, 200, "{}", r.head);
    let hops = fake.hops();
    assert_eq!(hops.len(), before + 1, "{}", r.body);
    let call = hops.last().unwrap();
    assert!(call.contains("/actor/t/callee/fired"), "{call}");
    assert!(header_of(call, "x-wasmkeep-internal").is_some(), "{call}");
    assert!(header_of(call, "x-wasmkeep-placed").is_some(), "{call}");
    assert!(header_of(call, "x-wasmkeep-chain").is_some(), "{call}");
    assert_eq!(lease_holder(&store, "callee").await, None);

    // Refused: the call runs here.
    fake.set(Answer::Refuse);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = fake.hops().len();
    let r = send(a.addr, "POST", "/actor/t/x0/call?to=t%2Fcallee2", "").await;
    assert_eq!(r.status, 200, "{}", r.head);
    assert_eq!(fake.hops().len(), before + 1);
    assert_eq!(lease_holder(&store, "callee2").await.as_deref(), Some("a"));
}

/// Sections 5 and 9: between two real nodes, the fuller one places a
/// cold actor on the lighter one, which acquires it and is then reached
/// through the owner hint; a node with placement off receives nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_fuller_node_places_a_cold_actor_on_a_lighter_node() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = placing_node("a", dirs.0.path(), &store, 10).await;
    let b = placing_node("b", dirs.1.path(), &store, 10).await;
    settle().await;
    let mut placed = None;
    for i in 0..9 {
        let name = format!("w{i}");
        let r = wake(&a, &name).await;
        assert_eq!(r.status, 200, "{name}: {}", r.head);
        // Under the floor (0 and 1 of 10): kept.
        if i < 2 {
            assert_eq!(r.node.as_deref(), Some("a"), "{name}");
        }
        if r.node.as_deref() == Some("b") {
            placed = Some(name);
            break;
        }
    }
    let placed = placed.expect("nothing was placed on b");
    assert_eq!(lease_holder(&store, &placed).await.as_deref(), Some("b"));
    // b took it as a placed event (its mark checked), not as a plain
    // forward; a counted it as placed (both nodes share this process's
    // metrics: nextest runs each test alone).
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let count = |series: &str| -> u64 {
        page.lines()
            .find_map(|l| l.strip_prefix(series)?.trim().parse().ok())
            .unwrap_or(0)
    };
    assert_eq!(
        count(
            r#"wasmkeep_placements_received_total{tenant="default",app="default",outcome="acquired"}"#
        ),
        1,
        "{page}"
    );
    assert_eq!(
        count(
            r#"wasmkeep_placements_total{tenant="default",app="default",kind="request",outcome="placed"}"#
        ),
        1,
        "{page}"
    );
    // The next request for it goes to b, and b runs it (no second hop).
    let r = wake(&a, &placed).await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("b")));
    drop(b);

    // b2 with placement off: never a candidate.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = placing_node("a", dirs.0.path(), &store, 10).await;
    let _b = placing_node_with("b", dirs.1.path(), &store, 10, false).await;
    settle().await;
    for i in 0..8 {
        let r = wake(&a, &format!("k{i}")).await;
        assert_eq!((r.status, r.node.as_deref()), (200, Some("a")), "k{i}");
    }
}

/// "How a joining node fills": two loaded nodes, a third joins empty. The
/// others' cold wake-ups fill it, within the arrival bound, and nothing
/// placed moves again: every actor stays with the node that took it.
#[tokio::test(flavor = "multi_thread")]
async fn a_joining_node_fills_from_wake_ups_without_flapping() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    // a alone takes its five; then b takes its five, a being fuller.
    let a = placing_node("a", dirs[0].path(), &store, 10).await;
    for i in 0..5 {
        assert_eq!(wake(&a, &format!("a{i}")).await.node.as_deref(), Some("a"));
    }
    let b = placing_node("b", dirs[1].path(), &store, 10).await;
    settle().await;
    for i in 0..5 {
        assert_eq!(wake(&b, &format!("b{i}")).await.node.as_deref(), Some("b"));
    }
    let c = placing_node("c", dirs[2].path(), &store, 10).await;
    settle().await;
    let mut ran = Vec::new();
    for i in 0..8 {
        let (node, name) = if i % 2 == 0 {
            (&a, format!("n{i}"))
        } else {
            (&b, format!("n{i}"))
        };
        let r = wake(node, &name).await;
        assert_eq!(r.status, 200, "{name}: {}", r.head);
        ran.push((name, r.node.unwrap()));
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let on_c = ran.iter().filter(|(_, n)| n == "c").count();
    assert!(on_c >= 1, "c took nothing: {ran:?}");
    // The arrival bound for the fullest sender (9 of 10: t = 7).
    assert!(on_c <= 7, "{ran:?}");
    settle().await;
    for (name, node) in &ran {
        assert_eq!(
            lease_holder(&store, name).await.as_deref(),
            Some(node.as_str()),
            "{name}"
        );
        // Asked again on either sender: the same node answers.
        let r = wake(&a, name).await;
        assert_eq!(r.node.as_deref(), Some(node.as_str()), "{name}");
    }
    for i in 0..5 {
        assert_eq!(
            lease_holder(&store, &format!("a{i}")).await.as_deref(),
            Some("a")
        );
        assert_eq!(
            lease_holder(&store, &format!("b{i}")).await.as_deref(),
            Some("b")
        );
    }
    drop(c);
}

/// Review item 1: a placed wake-up for a class the receiver does not serve
/// yet (a deploy adding it on its way) is refused with the mark, and the
/// sender, which serves the class, runs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_class_the_receiver_lacks_runs_on_the_sender() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = placing_node_full("a", dirs.0.path(), &store, 10, true, &["t", "u"], None).await;
    let b = placing_node_full("b", dirs.1.path(), &store, 10, true, &["t"], None).await;
    settle().await;
    let refused = |o| {
        metric(&format!(
            r#"wasmkeep_placements_total{{{APP},kind="request",outcome="{o}"}}"#
        ))
    };
    for i in 0..30 {
        let r = send(a.addr, "GET", &format!("/actor/u/z{i}/fired"), "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "z{i}: {}",
            r.head
        );
        if refused("refused") > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(refused("refused") >= 1, "never placed on b");
    assert_eq!(refused("placed"), 0);
    drop(b);
}

/// A real receiver's live count refuses a hop its advertised load did not
/// show coming (`fuller`), and the sender runs the request or `actors.call`.
async fn fuller_then_run_here(call: bool) {
    if over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let every = Duration::from_secs(3);
    let a_bucket = Arc::new(Flaky::new(Arc::clone(&store), Arc::default()));
    let a_store: Arc<dyn ObjectStore> = a_bucket.clone();
    let a = placing_node_full("a", dirs.0.path(), &a_store, 10, true, &["t"], Some(every)).await;
    for i in 0..9 {
        assert_eq!(wake(&a, &format!("a{i}")).await.node.as_deref(), Some("a"));
    }
    // Exercise delayed discovery without CPU load or a startup-phase guess:
    // no listing, and no read of b's object by key (b's hello asks for one).
    a_bucket.fail_node_list.store(true, Ordering::SeqCst);
    *a_bucket.fail_gets_of.lock().unwrap() = Some("nodes/b".to_owned());
    let b_bucket = Arc::new(Flaky::new(Arc::clone(&store), Arc::default()));
    let b_store: Arc<dyn ObjectStore> = b_bucket.clone();
    let b = placing_node_full(
        "b",
        dirs.1.path(),
        &b_store,
        10,
        true,
        &["t"],
        Some(Duration::from_millis(100)),
    )
    .await;
    assert_eq!(wake(&b, "b0").await.node.as_deref(), Some("b"));
    // Keep a real published load (0 or 1 resident), but renew the heartbeat
    // normally. Even a refresh during the fills below must not reveal them:
    // the test is about the receiver checking live, not advertised, capacity.
    use object_store::ObjectStoreExt as _;
    let body = store
        .get(&"nodes/b".into())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let body = std::str::from_utf8(&body).unwrap();
    let load = body.lines().find(|line| line.starts_with("load ")).unwrap();
    *b_bucket.frozen_node_load.lock().unwrap() = Some(load.to_owned());
    let advertised = wasmkeep_cluster::membership::NodeInfo::decode(body.as_bytes())
        .unwrap()
        .load
        .unwrap();
    assert!(advertised.actors <= 1);
    assert_eq!(advertised.actor_room, Some(10 - advertised.actors));
    // b0 has an owner, so this probe never places or changes a's load. Until
    // discovery succeeds a cannot route to b. Its first successful forward
    // proves it installed b's fresh heartbeat, including the load above.
    let probe = wake(&a, "b0").await;
    assert_eq!(
        probe.status, 503,
        "discovery was meant to be held: {}",
        probe.head
    );
    a_bucket.fail_node_list.store(false, Ordering::SeqCst);
    *a_bucket.fail_gets_of.lock().unwrap() = None;
    eventually(
        "a's fresh view routes to b with its advertised load",
        async || {
            let r = wake(&a, "b0").await;
            r.status == 200 && r.node.as_deref() == Some("b")
        },
    )
    .await;
    for i in 1..7 {
        assert_eq!(wake(&b, &format!("b{i}")).await.node.as_deref(), Some("b"));
    }
    let fuller = || {
        metric(&format!(
            r#"wasmkeep_placements_received_total{{{APP},outcome="fuller"}}"#
        ))
    };
    let kind = if call { "call" } else { "request" };
    let refused = || {
        metric(&format!(
            r#"wasmkeep_placements_total{{{APP},kind="{kind}",outcome="refused"}}"#
        ))
    };
    // a at 9 of 10 (900), b seen at 0 or 1: t = 7, positive share, sent;
    // b holds 7, so the actor would put it at 8, above 7: refused.
    let r = if call {
        send(a.addr, "POST", "/actor/t/a0/call?to=t%2Fz", "").await
    } else {
        wake(&a, "z").await
    };
    assert_eq!(
        r.status,
        200,
        "{}: {} (fuller {}, refused {})",
        r.head,
        r.body,
        fuller(),
        refused()
    );
    assert_eq!((fuller(), refused()), (1, 1));
    if !call {
        assert_eq!(r.node.as_deref(), Some("a"));
    }
    assert_eq!(lease_holder(&store, "z").await.as_deref(), Some("a"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_the_receiver_finds_fuller_runs_here() {
    fuller_then_run_here(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_the_receiver_finds_fuller_runs_here() {
    fuller_then_run_here(true).await;
}

/// A wake-up that would be placed reads its body into memory before
/// anything runs; a body that never comes is given up after a deadline,
/// and the request is answered and its connection closed, so it holds no
/// connection slot. A kept wake-up streams as ever and is answered at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_placed_wake_up_whose_body_never_comes_releases_its_connection() {
    // The peer has no cluster listener: plain HTTP only.
    if over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = placing_node("a", data.path(), &store, 10).await;
    // Over the floor: wake-ups are placed once a lighter peer is seen.
    for name in ["x0", "x1", "x2"] {
        assert_eq!(wake(&a, name).await.status, 200);
    }
    let fake = fake_peer(&store, Answer::Serve).await;
    wake_until_hop(&a, &fake, "w", 0).await;
    // Past the time a peer that just took one is left alone.
    settle().await;
    for i in 0..60 {
        let name = format!("s{i}");
        let mut tcp = TcpStream::connect(a.addr).await.unwrap();
        let head =
            format!("POST /actor/t/{name}/fired HTTP/1.1\r\nHost: t\r\nContent-Length: 1\r\n\r\n");
        tcp.write_all(head.as_bytes()).await.unwrap();
        // The answer's head, whichever way it went: a kept wake-up is
        // answered by the actor without reading the body, a placed one
        // once the body is given up.
        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(45), async {
            while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
                let mut chunk = [0u8; 1024];
                match tcp.read(&mut chunk).await.unwrap() {
                    0 => break,
                    n => raw.extend_from_slice(&chunk[..n]),
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name}: not answered"));
        let text = String::from_utf8_lossy(&raw).to_string();
        if text.starts_with("HTTP/1.1 200") {
            continue;
        }
        assert!(text.starts_with("HTTP/1.1 400"), "{name}: {text}");
        // And the connection closes: it holds no slot.
        tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut raw))
            .await
            .unwrap_or_else(|_| panic!("{name}: answered but not closed"))
            .unwrap();
        assert_eq!(fake.hops().len(), 1, "a body never sent was placed");
        return;
    }
    panic!("no wake-up would be placed");
}

/// A WebSocket upgrade for an actor not in memory on a node at its
/// resident limit, asked again while the node answers that it has no
/// room yet. Admission waits 250 ms for an idle actor to hibernate and
/// close its resources (its snapshot is uploaded first), then answers 503
/// `actor capacity unavailable` with `Retry-After: 1`: the client is
/// meant to ask again, and the slot on its way back is not doubled by
/// another eviction meanwhile. Keep the successful socket alive so its
/// actor continues to occupy the admitted slot.
async fn upgrade_once_there_is_room(
    addr: SocketAddr,
    path: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>> {
    let started = std::time::Instant::now();
    loop {
        let (status, body) =
            match tokio_tungstenite::connect_async(format!("ws://{addr}{path}")).await {
                Ok((socket, _)) => return socket,
                Err(tokio_tungstenite::tungstenite::Error::Http(r)) => (
                    r.status().as_u16(),
                    String::from_utf8_lossy(r.body().as_deref().unwrap_or_default()).into_owned(),
                ),
                Err(e) => panic!("{path}: {e}"),
            };
        let no_room_yet = status == 503 && body == "actor capacity unavailable\n";
        assert!(
            no_room_yet && started.elapsed() <= Duration::from_secs(10),
            "{path}: {status}: {body}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Keep a fixture's alarms out of routing until its preconditions hold.
/// Releasing on drop also covers a failed assertion while building it.
struct HeldAlarms<'a>(&'a ActorService);

impl<'a> HeldAlarms<'a> {
    fn new(service: &'a ActorService) -> Self {
        service.hold_alarms_for_tests(true);
        Self(service)
    }
}

impl Drop for HeldAlarms<'_> {
    fn drop(&mut self) {
        self.0.hold_alarms_for_tests(false);
    }
}

/// Review item 7: an alarm due for an actor not in memory on a full node
/// is delivered as alarms are (ADR 0009), never placed, while a lighter
/// node announcing `place` is there. Release the real alarm delivery only
/// once the socket holds an actor's slot and that actor's indexed alarm
/// remains due.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_on_a_full_node_is_never_placed() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = placing_node("a", dirs.0.path(), &store, 3).await;
    // a fills before b is there: nothing of this is placed.
    for name in ["x", "f1", "f2"] {
        assert_eq!(wake(&a, name).await.node.as_deref(), Some("a"));
    }
    let b = placing_node("b", dirs.1.path(), &store, 10).await;
    settle().await;
    // Hold both the original timer and any delivery discovered by b's
    // sweep. The alarm is already due, so fixture setup has no time budget
    // to race. All three actors are still resident on a: no placed wake-up.
    let a_alarms = HeldAlarms::new(&a.service);
    let _b_alarms = HeldAlarms::new(&b.service);
    // Each of the three gets one: the node evicts the least recently active
    // of those idle at that instant, and skips one still finishing work
    // after its answer, so the test must not assume which one goes.
    let due = epoch_ms().saturating_sub(1);
    let names = ["x", "f1", "f2"];
    for name in names {
        let path = format!("/actor/t/{name}/alarm?at={due}");
        let r = send(a.addr, "POST", &path, "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "{name}: {}",
            r.body
        );
    }
    // A WebSocket (never placed) takes the slot of one of them.
    let _socket = upgrade_once_there_is_room(a.addr, "/actor/t/f3").await;
    let mut evicted = Vec::new();
    eventually("one actor was evicted", async || {
        evicted.clear();
        for name in names {
            if lease_holder(&store, name).await.is_none() {
                evicted.push(name);
            }
        }
        !evicted.is_empty()
    })
    .await;
    let [gone] = evicted[..] else {
        panic!("the socket took one slot, but these left: {evicted:?}");
    };
    assert!(
        !index_entries_for(&store, gone).await.is_empty(),
        "{gone}'s alarm is still due"
    );
    for name in names.into_iter().filter(|n| *n != gone).chain(["f3"]) {
        assert_eq!(lease_holder(&store, name).await.as_deref(), Some("a"));
    }
    // Only a may deliver now; b cannot win the index sweep while the
    // tested full-node path is in progress. The socket stays alive.
    drop(a_alarms);
    eventually("the alarm was delivered", async || {
        index_entries_for(&store, gone).await.is_empty()
    })
    .await;
    let placed: u64 = ["request", "call"]
        .iter()
        .flat_map(|k| ["placed", "refused", "unsent", "failed"].map(move |o| (k, o)))
        .map(|(k, o)| {
            metric(&format!(
                r#"wasmkeep_placements_total{{{APP},kind="{k}",outcome="{o}"}}"#
            ))
        })
        .sum();
    assert_eq!(placed, 0, "something was placed");
    // Check the guest's persisted result only after the placement counts:
    // this diagnostic request must not influence what those counts prove.
    let fired = wake(&a, gone).await;
    assert_eq!(fired.status, 200, "{}", fired.body);
    assert_eq!(fired.body.trim(), "1", "the guest handled its alarm");
}

/// A placed request that panicked on its receiver after its durable
/// write (a host bug, the mailbox answering `Gone`) may have run there:
/// the client gets a 500 with the outcome unknown, the receiver never
/// marks it as not run, and its sender never runs it a second time.
#[tokio::test(flavor = "multi_thread")]
async fn a_placed_request_that_panicked_is_not_run_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = placing_node("a", dirs.0.path(), &store, 10).await;
    let b = placing_node("b", dirs.1.path(), &store, 10).await;
    settle().await;
    b.service.panic_next_request_for_tests();
    let mut panicked = None;
    for i in 0..9 {
        let name = format!("p{i}");
        let r = send(a.addr, "POST", &format!("/actor/t/{name}/durable"), "").await;
        if r.status == 200 && r.node.as_deref() == Some("a") {
            assert_eq!(r.body.trim(), "1", "{name}");
            continue;
        }
        panicked = Some((name, r));
        break;
    }
    let (name, r) = panicked.expect("nothing was placed on b");
    assert!(
        !b.service.request_panic_pending_for_tests(),
        "b never ran the request: {}",
        r.head
    );
    assert_eq!(r.status, 500, "{}: {}", r.head, r.body);
    assert_eq!(
        r.header("x-wasmkeep-outcome").as_deref(),
        Some("unknown"),
        "{}",
        r.head
    );
    assert_eq!(r.header("x-wasmkeep-placed"), None, "{}", r.head);
    // b took it as placed and did not mark it as not run; a did not run
    // it after a refusal (both nodes share this process's metrics).
    let received = |o: &str| {
        metric(&format!(
            r#"wasmkeep_placements_received_total{{{APP},outcome="{o}"}}"#
        ))
    };
    let sent = |o: &str| {
        metric(&format!(
            r#"wasmkeep_placements_total{{{APP},kind="request",outcome="{o}"}}"#
        ))
    };
    assert_eq!((received("acquired"), received("refused")), (1, 0));
    assert_eq!((sent("placed"), sent("refused")), (1, 0));
    // Its one write landed, once (the panic dropped b's hold of it).
    assert_eq!(super::deletes::read(a.addr, &name).await, "1");
}

/// A node that is sent a wake-up, and remembers an owner of the actor that is
/// one no more, takes it all the same: by the record, which names nobody.
/// It used to refuse, and the actor woke on the full node.
#[tokio::test(flavor = "multi_thread")]
async fn a_placed_wake_up_is_taken_past_an_owner_remembered_where_it_lands() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = placing_node("a", dirs.0.path(), &store, 1).await;
    let b = placing_node("b", dirs.1.path(), &store, 100).await;
    settle().await;
    // a's only slot.
    let r = send(a.addr, "GET", "/actor/t/w/plain", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    // Beside the mailboxes of b, then in the actor's own state there.
    for (name, in_state) in [("beside", false), ("inside", true)] {
        settle().await;
        let hint = b.service.hint_owner_for_tests("t", name, "a", in_state);
        let mailbox = hint.await;
        assert_eq!(mailbox.is_some(), in_state);
        let r = send(a.addr, "GET", &format!("/actor/t/{name}/plain"), "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("b")),
            "{name}: {}{}",
            r.head,
            r.body
        );
    }
}

/// While a placed event is on its way to a peer that will refuse it, the
/// node and a mailbox another event left there learn an owner of the actor
/// that has let go of it by the time of the refusal. The event is routed by
/// the record, which names nobody: it runs here, and is not sent to that
/// former owner.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_placement_passes_over_an_owner_learned_meanwhile() {
    if over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&store, "default", "default").await;
    let data = tempfile::tempdir().unwrap();
    let fake = fake_peer(&store, Answer::Serve).await;
    let a = placing_node("a", data.path(), &store, usize::MAX).await;
    settle().await;
    for name in ["x0", "x1", "x2"] {
        assert_eq!(wake(&a, name).await.node.as_deref(), Some("a"));
    }
    for (name, method, path) in [
        ("asked", "GET", "/actor/t/asked/plain"),
        (
            "called",
            "POST",
            "/actor/t/x0/call?to=t%2Fcalled&path=%2Fplain",
        ),
    ] {
        // Past the backoff of a refusal before: the peer is chosen.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = wake_until_hop(&a, &fake, name, fake.hops().len()).await;
        let before = fake.hops().len();
        fake.next.lock().unwrap().push_back(Answer::Refuse);
        let gate = fake.gate.lock().await;
        let addr = a.addr;
        let reply = tokio::spawn(async move { send(addr, method, path, "").await });
        eventually("the event is placed", async || fake.hops().len() > before).await;
        let hint = |in_state| a.service.hint_owner_for_tests("t", name, "fake", in_state);
        let _mailbox = hint(true).await.expect("a mailbox");
        assert!(hint(false).await.is_none());
        drop(gate);
        let r = reply.await.unwrap();
        assert_eq!(r.status, 200, "{name}: {}{}", r.head, r.body);
        assert_eq!(
            fake.hops().len(),
            before + 1,
            "{name}: sent to a former owner"
        );
        assert_eq!(
            lease_holder(&store, name).await.as_deref(),
            Some("a"),
            "{name}"
        );
    }
}

/// Node a and a peer the test plays, `t/x`'s record naming that peer.
async fn a_beside_an_owner_the_test_plays(
    answer: Answer,
    classes: &[&str],
    adjust: impl FnOnce(&mut ActorConfig),
) -> (Node, FakePeer, Arc<dyn ObjectStore>, tempfile::TempDir) {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let wall = Duration::from_secs(30);
    let idle = Duration::from_secs(600);
    let wasm = test_actor_wasm();
    let a = node_configured(
        "a",
        data.path(),
        &store,
        idle,
        classes,
        wasm,
        wall,
        "",
        adjust,
    )
    .await;
    let fake = fake_peer(&store, answer).await;
    // State written before the app's first actor: its floor first.
    markers_cleaned(&store, "default", "default").await;
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: Some(("fake".to_owned(), "f00d".to_owned())),
        generation: 5,
        recorded: None,
    };
    let key = object_store::path::Path::from(test_key(Family::Owners, "t/x"));
    store.put(&key, record.encode().into()).await.unwrap();
    eventually("a reaches the peer", async || {
        a.service.reaches_node("fake")
    })
    .await;
    (a, fake, store, data)
}

/// An event a peer refuses for another owner is sent a second time and no
/// more, a request or a call: a peer that goes on refusing gets two, and the
/// caller the refusal. A refusal the peer's actor made up is its answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_for_another_owner_is_followed_once() {
    if over_tls() {
        return;
    }
    let classes = ["t"];
    let (a, fake, _store, _data) =
        a_beside_an_owner_the_test_plays(Answer::Moved, &classes, |_| {}).await;
    let ask = async || send(a.addr, "GET", "/actor/t/x/plain", "").await;
    let call = "/actor/t/y/call?to=t/x&path=%2Fplain";

    let r = ask().await;
    assert_eq!(r.status, 503, "{}", r.head);
    assert_eq!(fake.hops().len(), 2, "a request");
    let r = send(a.addr, "POST", call, "").await;
    assert!(r.body.starts_with("503:"), "{}", r.body);
    assert_eq!(fake.hops().len(), 4, "a call");

    // The second time it is served.
    fake.set(Answer::Serve);
    fake.next.lock().unwrap().push_back(Answer::Moved);
    let r = ask().await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("fake")));
    assert_eq!(fake.hops().len(), 6);

    fake.set(Answer::Forged);
    let r = ask().await;
    assert_eq!((r.status, r.node.as_deref()), (503, Some("fake")));
    assert_eq!(fake.hops().len(), 7, "an actor's own answer");
    let r = send(a.addr, "POST", call, "").await;
    assert!(r.body.starts_with("503:"), "{}", r.body);
    assert_eq!(fake.hops().len(), 8, "to a call too");
}

/// A request kept for a takeover, whose owner turns out to be alive, is sent
/// to it once: if that node refuses it for another owner, the client gets the
/// 503, since the wait has had its time.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_was_kept_is_not_sent_again_after_a_refusal() {
    if over_tls() {
        return;
    }
    let (a, mut fake, store, _data) =
        a_beside_an_owner_the_test_plays(Answer::Moved, &["t"], |config| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.failover_wait = Some(Duration::from_secs(20));
            // Out of the view long before it may be fenced.
            cluster.lease = LeaseConfig::new(12_000, 500, 1_000, 100).unwrap();
        })
        .await;
    fake.beat.abort();
    eventually("the peer leaves the view", async || {
        !a.service.reaches_node("fake")
    })
    .await;
    // The listing that dropped it may be the first with its last heartbeat: it
    // is then taken for late, not dead, and sent to until the next one.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let addr = a.addr;
    let kept = tokio::spawn(async move { send(addr, "GET", "/actor/t/x/plain", "").await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!kept.is_finished(), "not kept");
    assert_eq!(fake.hops().len(), 0);
    fake.beat = beat(&store, fake.addr);
    let r = kept.await.unwrap();
    assert_eq!(r.status, 503, "{}{}", r.head, r.body);
    assert_eq!(fake.hops().len(), 1, "sent again");
    // One that was not kept is.
    let r = send(a.addr, "GET", "/actor/t/x/plain", "").await;
    assert_eq!(r.status, 503, "{}{}", r.head, r.body);
    assert_eq!(fake.hops().len(), 3);
}

/// A former owner refuses a call for another owner, which lets go of the
/// actor before the record is read again: nobody holds it then, and a room's
/// edge still wakes on its home, not where the call came from (ADR 0040,
/// section 14).
#[tokio::test(flavor = "multi_thread")]
async fn a_call_refused_for_an_owner_that_let_go_still_wakes_an_edge_at_home() {
    if over_tls() {
        return;
    }
    let classes = ["room", "pusher", "edge"];
    let (a, fake, store, _data) =
        a_beside_an_owner_the_test_plays(Answer::Moved, &classes, |_| {}).await;
    let data_b = tempfile::tempdir().unwrap();
    let b = placing_node_full("b", data_b.path(), &store, 100, true, &classes, None).await;
    settle().await;
    let r = send_runnable(b.addr, "GET", "/actor/pusher/other/plain", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    let edge = (1..)
        .map(|k| format!("lobby.e{k}"))
        .find(|e| super::spread::choice(e, &["a", "b", "fake"]) == "b")
        .unwrap();
    let hint = a.service.hint_owner_for_tests("edge", &edge, "fake", false);
    assert!(hint.await.is_none());
    let call = format!("/actor/pusher/lobby/call?to=edge/{edge}&path=%2Fdurable");
    let r = send(a.addr, "POST", &call, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.head);
    assert_eq!(fake.hops().len(), 1);
    let at = super::holder(&store, "edge", &edge).await;
    assert_eq!(at.as_deref(), Some("b"), "woken away from its home");
    drop((a, b));
}

/// A request charged on this node, then sent apart from its companion and
/// refused there, runs here without being charged again: the client's quota
/// is one an hour. It came this way because its former owner refused it.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_comes_back_from_a_peer_is_charged_once() {
    use wasmkeep_server::apps::limits::Policy;
    if over_tls() {
        return;
    }
    let classes = ["room", "pusher"];
    let (a, fake, _store, _data) =
        a_beside_an_owner_the_test_plays(Answer::Refuse, &classes, |config| {
            let quota = Policy::parse("/*", "header", Some("x-client-id"), "1/h", 1).unwrap();
            config.limits = [("ingress".into(), quota)].into();
        })
        .await;
    // The companion, here: a pusher wakes apart from its room.
    let r = send(
        a.addr,
        "GET",
        "/actor/room/lobby/plain",
        "x-client-id: room\r\n",
    )
    .await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    let hint = a
        .service
        .hint_owner_for_tests("pusher", "lobby", "fake", false);
    assert!(hint.await.is_none());
    let before = fake.hops().len();
    fake.next.lock().unwrap().push_back(Answer::Moved);
    let client = "x-client-id: one\r\n";
    let r = send(a.addr, "GET", "/actor/pusher/lobby/plain", client).await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    assert_eq!(
        fake.hops().len(),
        before + 2,
        "the former owner, then the peer it was sent apart to"
    );
    let r = send(a.addr, "GET", "/actor/pusher/lobby/plain", client).await;
    assert_eq!(r.status, 429, "it was charged");
}
