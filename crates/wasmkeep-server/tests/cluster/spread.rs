//! A big room's edges spread over the live nodes (ADR 0040, amendment of
//! 2026-11-22): in a version with the classes `room`, `pusher` and
//! `edge`, a wake-up of an edge nobody holds goes to the rendezvous choice
//! for the edge's address over the live nodes, the waking node included,
//! once; with no peer it wakes where it lands. Off with placement.
//!
//! Since the amendment of 2026-11-26, that choice is the edge's home: a
//! node holding an edge whose home is another node moves it there once
//! the cluster is quiet and the home has served for the settle delay
//! (`--no-rebalance` turns that off), and a socket for an edge nobody
//! holds has its home take it first.

use super::*;

#[path = "spread/late_opens.rs"]
mod late_opens;

/// A node serving the broadcast SDKs' default class names (the test actor
/// for each), with an instance pool of 128: placement's floor (a fifth of
/// the residents it allows) is then far above the actors of these tests,
/// even with a stub for each edge of a `call-many` being woken, so the
/// load rule moves nothing and only the rules for a big room do. `adjust`
/// changes the rest.
async fn room_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    start_node_pooled(
        id,
        data,
        store,
        Duration::from_secs(600),
        &["room", "pusher", "edge"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        adjust,
        false,
        128,
    )
    .await
    .0
}

/// The node `class/name`'s ownership record names, if any.
async fn holder(store: &Arc<dyn ObjectStore>, class: &str, name: &str) -> Option<String> {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, &format!("{class}/{name}")));
    let body = store.get(&key).await.ok()?.bytes().await.ok()?;
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)?
        .holder
        .map(|(node, _)| node)
}

/// `cluster.rs::rendezvous`: where a spread edge is predicted to wake.
fn weight(key: &str, node: &str) -> u64 {
    let mut h = key
        .bytes()
        .chain([0])
        .chain(node.bytes())
        .fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        });
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

fn rendezvous(key: &str, nodes: &[&str]) -> String {
    nodes
        .iter()
        .copied()
        .max_by_key(|n| (weight(key, n), *n))
        .unwrap()
        .to_owned()
}

/// Where `edge/<name>` is predicted to wake, over `nodes`.
pub(super) fn choice(name: &str, nodes: &[&str]) -> String {
    rendezvous(&format!("default/edge/{name}"), nodes)
}

/// The node the pusher `pusher/lobby` wakes on when a, holding its room,
/// wakes it: the rendezvous choice over b and c (ADR 0041, amendment).
fn pusher_node() -> &'static str {
    if rendezvous("default/pusher/lobby", &["b", "c"]) == "b" {
        "b"
    } else {
        "c"
    }
}

/// The first edge name whose choice over the three nodes is `node`,
/// skipping `skip`.
fn edge_on(node: &str, skip: &[&str]) -> String {
    (1..)
        .map(|k| format!("lobby.e{k}"))
        .find(|e| !skip.contains(&e.as_str()) && choice(e, &["a", "b", "c"]) == node)
        .unwrap()
}

/// The count of one series of this process's metrics page (0 if absent).
fn metric(series: &str) -> u64 {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    page.lines()
        .find_map(|l| l.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0)
}

const SENT: &str =
    r#"wasmkeep_placement_spread_total{tenant="default",app="default",outcome="sent"}"#;
const PLACED: &str =
    r#"wasmkeep_placements_total{tenant="default",app="default",kind="call",outcome="placed"}"#;

/// The room's edges `lobby.e1` to `lobby.e12`, as the SDK names them.
fn edges() -> Vec<String> {
    (1..=12).map(|k| format!("lobby.e{k}")).collect()
}

/// One `call-many` from the pusher to every edge, sent through `via`: each
/// edge's `durable` count, which must be `count` (the edge ran each call
/// once, on one node).
async fn push(via: &Node, edges: &[String], count: u64) {
    let to: Vec<String> = edges.iter().map(|e| format!("edge/{e}")).collect();
    let path = format!(
        "/actor/pusher/lobby/call-many?to={}&path=%2Fdurable",
        to.join(",")
    );
    let r = send_reachable(via.addr, "POST", &path, "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let want = vec![format!("200:{count}"); edges.len()].join(" | ");
    assert_eq!(r.body.trim(), want);
}

/// One call from the pusher to `edge/<name>`, through `via`: its answer.
async fn call(via: &Node, name: &str) -> String {
    let path = format!("/actor/pusher/lobby/call?to=edge/{name}&path=%2Fdurable");
    let r = send_reachable(via.addr, "POST", &path, "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    r.body.trim().to_owned()
}

/// Three nodes, `adjust` for each by id, every one serving; the room woken
/// on a and its pusher, kept apart, on [`pusher_node`].
async fn three(
    store: &Arc<dyn ObjectStore>,
    dirs: &[tempfile::TempDir],
    adjust: impl Fn(&str, &mut ActorConfig),
) -> [Node; 3] {
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(dirs) {
        nodes.push(room_node(id, dir.path(), store, |config| adjust(id, config)).await);
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(store, id, "serving").await;
    }
    // Where the pusher wakes is chosen among the nodes that a sees.
    eventually("every node sees the others", async || all_seen()).await;
    settle().await;
    let a = &nodes[0];
    let r = send_reachable(a.addr, "GET", "/actor/room/lobby/fired", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    let r = send_reachable(a.addr, "GET", "/actor/pusher/lobby/fired", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some(pusher_node())),
        "{}",
        r.body
    );
    nodes.try_into().ok().unwrap()
}

/// Three nodes, default placement. The room wakes on a and its pusher on
/// a peer (kept apart); one `call-many` of the pusher wakes twelve edges,
/// each on the rendezvous choice over the three nodes, the pusher's own
/// node included. The edges end on every node, none moves on the next
/// calls from any node, and when a node drains (a rolling restart's step)
/// its edges, released, wake where the pusher's next push sends them: the
/// choice over the two others.
#[tokio::test(flavor = "multi_thread")]
async fn a_rooms_edges_wake_spread_and_stay_put() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = three(&store, &dirs, |_, _| {}).await;
    let pusher = pusher_node();

    let edges = edges();
    let predicted: Vec<String> = edges.iter().map(|e| choice(e, &["a", "b", "c"])).collect();
    // The names cover every case: an edge whose choice is the pusher's own
    // node (woken where it is called), the room's node, and the third.
    for node in ["a", "b", "c"] {
        assert!(predicted.iter().any(|p| p == node), "{predicted:?}");
    }
    let (sent, placed) = (metric(SENT), metric(PLACED));
    push(&a, &edges, 1).await;
    let away = predicted.iter().filter(|p| *p != pusher).count() as u64;
    let mut held = Vec::new();
    for e in &edges {
        held.push(holder(&store, "edge", e).await.unwrap());
    }
    assert_eq!(held, predicted, "the pusher on {pusher}");
    assert_eq!(metric(SENT) - sent, away, "one hop per edge woken away");
    assert_eq!(metric(PLACED), placed, "the load rule placed none");

    // None bounces: the pusher's next calls, and requests from every node,
    // reach each edge where it is, and nothing is spread again.
    let sent = metric(SENT);
    push(&a, &edges, 2).await;
    push(&b, &edges, 3).await;
    for node in [&a, &b, &c] {
        for (e, at) in edges.iter().zip(&held) {
            let r = send_reachable(node.addr, "GET", &format!("/actor/edge/{e}/durable"), "").await;
            assert_eq!((r.status, r.body.trim()), (200, "3"), "{e}");
            assert_eq!(r.node.as_deref(), Some(at.as_str()), "{e}");
        }
    }
    assert_eq!(metric(SENT), sent, "a held edge is never spread");
    for (e, at) in edges.iter().zip(&held) {
        assert_eq!(holder(&store, "edge", e).await.as_ref(), Some(at), "{e}");
    }

    // A rolling restart's step: the node that holds neither the room nor
    // the pusher drains. A drain releases each edge's record and hands it
    // to nobody; the first event after decides where it wakes. Here that
    // is the pusher's next push (no client reconnects in this test), so
    // each released edge wakes on the choice over the two other nodes,
    // even on a node that still holds an owner hint naming the drained
    // one (the GETs above, under a second old). The others stay.
    let third = ["b", "c"].into_iter().find(|n| *n != pusher).unwrap();
    drain(&store, third).await;
    wait_drain_line(&store, third, "drained").await;
    for e in &edges {
        // A call reaching the drained node before its release answers
        // "retry", as a round's failed child does.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while call(&a, e).await != "200:4" {
            assert!(std::time::Instant::now() < deadline, "{e}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    for (e, before) in edges.iter().zip(&held) {
        let now = holder(&store, "edge", e).await.unwrap();
        let want = if before == third {
            choice(e, &["a", pusher])
        } else {
            before.clone()
        };
        assert_eq!(now, want, "{e}: was on {before}");
    }
    assert_eq!(holder(&store, "room", "lobby").await.as_deref(), Some("a"));
}

/// The receiver of a spread hop still holds an owner hint (one second,
/// `HINT_MS`) naming the node that held the edge until just now. It reads
/// the record again instead of answering "ownership is changing": the
/// edge wakes there, and its sender suspects nothing (the next edge whose
/// choice is that node goes there too).
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_owner_hint_on_the_chosen_node_neither_refuses_nor_suspects_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let pusher = pusher_node();
    let third = if pusher == "b" { "c" } else { "b" };
    // The third node's actors hibernate soon after their last event.
    // Rebalancing off: the edge stays where the outside request woke it.
    let [a, b, c] = three(&store, &dirs, |id, config| {
        no_rebalance(config);
        if id == third {
            config.mailbox.idle_timeout = Duration::from_millis(200);
        }
    })
    .await;
    let on_third = if third == "b" { &b } else { &c };
    let edge = edge_on("a", &[]);
    let next = edge_on("a", &[edge.as_str()]);

    // The edge wakes on the third node (a request from outside is not
    // spread), then a learns from the record that the third node holds it.
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(on_third.addr, "GET", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some(third)),
        "{}",
        r.body
    );
    let r = send_reachable(a.addr, "GET", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some(third)),
        "{}",
        r.body
    );
    let learned = std::time::Instant::now();
    // It hibernates there, its record released, within a's hint.
    while holder(&store, "edge", &edge).await.is_some() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        learned.elapsed() < Duration::from_millis(900),
        "released after a's hint expired: the test proves nothing"
    );
    // The pusher's call: spread to a, which holds the stale hint.
    assert_eq!(call(&a, &edge).await, "200:1");
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("a"));
    // a was not suspected: the next edge whose choice is a goes there.
    assert_eq!(call(&a, &next).await, "200:1");
    assert_eq!(holder(&store, "edge", &next).await.as_deref(), Some("a"));
}

/// The chosen node does not run the edge's wake-up: it has no resident
/// slot (one, busy). Its host answers `503` before the actor, so the edge
/// runs where it was called, the pusher's node, once.
#[tokio::test(flavor = "multi_thread")]
async fn an_edge_its_chosen_node_does_not_run_runs_where_it_is_called_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let pusher = pusher_node();
    let third = if pusher == "b" { "c" } else { "b" };
    let [a, b, c] = three(&store, &dirs, |id, config| {
        no_rebalance(config);
        if id == third {
            config.mailbox.max_resident = 1;
        }
    })
    .await;
    let on_third = if third == "b" { &b } else { &c };
    // Its one slot, busy for a while.
    let addr = on_third.addr;
    let busy =
        tokio::spawn(async move { send(addr, "POST", "/actor/room/busy/sleep?ms=5000", "").await });
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while holder(&store, "room", "busy").await.is_none() {
        assert!(std::time::Instant::now() < deadline, "never busy");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let edge = edge_on(third, &[]);
    let sent = metric(SENT);
    assert_eq!(call(&a, &edge).await, "200:1", "ran once");
    assert_eq!(metric(SENT) - sent, 1, "sent to its choice first");
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some(pusher));
    let r = busy.await.unwrap();
    assert_eq!(r.status, 200, "{}", r.body);
}

/// The fallback: with one node alive, every edge wakes there, never
/// refused. And nodes with placement off (`--no-placement`) wake each edge
/// where it is called, on three nodes.
#[tokio::test(flavor = "multi_thread")]
async fn alone_or_turned_off_the_edges_wake_where_they_are_called() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let a = room_node("a", da.path(), &store, |_| {}).await;
    wait_drain_line(&store, "a", "serving").await;
    let edges = edges();
    push(&a, &edges, 1).await;
    for e in &edges {
        assert_eq!(holder(&store, "edge", e).await.as_deref(), Some("a"), "{e}");
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = room_node("a", dirs[0].path(), &store, no_placement).await;
    let _b = room_node("b", dirs[1].path(), &store, no_placement).await;
    let _c = room_node("c", dirs[2].path(), &store, no_placement).await;
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let sent = metric(SENT);
    push(&a, &edges, 1).await;
    for e in &edges {
        assert_eq!(holder(&store, "edge", e).await.as_deref(), Some("a"), "{e}");
    }
    assert_eq!(metric(SENT), sent);
}

const MOVED: &str =
    r#"wasmkeep_rebalance_moves_total{tenant="default",app="default",outcome="moved"}"#;
const HOME: &str =
    r#"wasmkeep_placement_spread_total{tenant="default",app="default",outcome="home"}"#;

/// Waits until every edge of `edges` is held by its home over `nodes`.
async fn all_home(
    store: &Arc<dyn ObjectStore>,
    edges: &[String],
    nodes: &[&str],
    within: Duration,
) {
    let deadline = std::time::Instant::now() + within;
    loop {
        let mut away = Vec::new();
        for e in edges {
            let at = holder(store, "edge", e).await;
            let home = choice(e, nodes);
            if at.as_deref() != Some(home.as_str()) {
                away.push(format!("{e} on {at:?}, home {home}"));
            }
        }
        if away.is_empty() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "not home: {away:?}; moves moved {}, busy {}, taken elsewhere {}, failed {}",
            metric(MOVED),
            metric(BUSY),
            metric(ELSEWHERE),
            metric(MOVE_FAILED)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A client of `edge/<name>` that connects through `addr` and connects
/// again whenever its socket closes, until told to stop; `connected`
/// counts the clients connected now. Its answer: how many times it was
/// closed with 1012 ("reconnect").
fn reconnecting(
    addr: SocketAddr,
    name: String,
    connected: Arc<AtomicUsize>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<u32> {
    tokio::spawn(async move {
        use futures_util::StreamExt;
        use tokio_tungstenite::tungstenite::Message;
        let mut stop = stop;
        let mut closes = 0;
        let url = format!("ws://{addr}/actor/edge/{name}");
        loop {
            if *stop.borrow() {
                return closes;
            }
            let Ok((mut ws, _)) = tokio_tungstenite::connect_async(&url).await else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            connected.fetch_add(1, Ordering::SeqCst);
            let stopped = loop {
                tokio::select! {
                    _ = stop.changed() => break true,
                    msg = ws.next() => match msg {
                        Some(Ok(Message::Close(frame))) => {
                            if frame.is_some_and(|f| u16::from(f.code) == 1012) {
                                closes += 1;
                            }
                            // Answered, as a client does: read on until the
                            // close handshake ends.
                            while let Some(Ok(_)) = ws.next().await {}
                            break false;
                        }
                        Some(Ok(_)) => {}
                        _ => break false,
                    },
                }
            };
            drop(ws);
            connected.fetch_sub(1, Ordering::SeqCst);
            if stopped {
                return closes;
            }
            // A client's backoff before it reconnects.
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
}

/// A rolling restart's step, with a client on every edge (ADR 0040,
/// section 14, amendment of 2026-11-26): the node that holds neither the
/// room nor the pusher drains, is stopped and starts again. No rebalance
/// move starts while it drains; once it serves again, every edge is back
/// on its home over the three nodes, each client was closed with 1012 at
/// most twice (by the drain, then by the move home), and the edges'
/// counts went on without a gap.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_nodes_edges_return_home_and_nothing_moves_while_it_drains() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let pusher = pusher_node();
    let third = if pusher == "b" { "c" } else { "b" };
    let [a, b, c] = three(&store, &dirs, |_, _| {}).await;
    let (kept, gone) = if third == "b" { (c, b) } else { (b, c) };
    let edges = edges();
    let all = ["a", "b", "c"];
    push(&a, &edges, 1).await;
    all_home(&store, &edges, &all, Duration::from_secs(5)).await;
    assert!(edges.iter().any(|e| choice(e, &all) == third));
    let connected = Arc::new(AtomicUsize::new(0));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let clients: Vec<_> = edges
        .iter()
        .map(|e| reconnecting(a.addr, e.clone(), Arc::clone(&connected), stop_rx.clone()))
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while connected.load(Ordering::SeqCst) < edges.len() {
        assert!(
            std::time::Instant::now() < deadline,
            "clients never connected"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let moved = metric(MOVED);
    drain(&store, third).await;
    wait_drain_line(&store, third, "drained").await;
    push(&a, &edges, 2).await;
    let two = ["a", pusher];
    all_home(&store, &edges, &two, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        metric(MOVED),
        moved,
        "no rebalance move while a node drains"
    );

    // Stopped, then back as a new process with the same id.
    let dir = if third == "b" { &dirs[1] } else { &dirs[2] };
    stop_listening(gone).await;
    {
        use object_store::ObjectStoreExt as _;
        store
            .delete(&object_store::path::Path::from(format!(
                "control/drain/{third}"
            )))
            .await
            .unwrap();
    }
    announce_intent(&store).await;
    let back = room_node(third, dir.path(), &store, |_| {}).await;
    wait_drain_line(&store, third, "serving").await;
    all_home(&store, &edges, &all, Duration::from_secs(20)).await;
    assert!(metric(MOVED) > moved, "moved by the rebalance");
    push(&a, &edges, 3).await;
    stop_tx.send(true).unwrap();
    for (e, client) in edges.iter().zip(clients) {
        let closes = client.await.unwrap();
        assert!(closes <= 2, "{e}: closed {closes} times with 1012");
    }
    drop((kept, back));
}

/// A socket for an edge nobody holds, landing on a node that is not its
/// home (ADR 0040, section 14, amendment of 2026-11-26): its home takes the
/// edge first and the socket is relayed there. With rebalancing off it
/// wakes the edge where it lands, as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_for_an_edge_nobody_holds_wakes_it_at_its_home() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    for on in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let [a, b, c] = three(&store, &dirs, |_, config| {
            config.mailbox.idle_timeout = Duration::from_millis(200);
            if !on {
                no_rebalance(config);
            }
        })
        .await;
        // The edge exists (a room creates its edges before any socket
        // reaches them), woken on its home, then hibernated: nobody holds
        // it.
        let edge = edge_on("b", &[]);
        let path = format!("/actor/edge/{edge}/durable");
        let r = send_reachable(b.addr, "POST", &path, "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("b")),
            "{}",
            r.body
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while holder(&store, "edge", &edge).await.is_some() {
            assert!(std::time::Instant::now() < deadline, "never released");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let home = metric(HOME);
        let url = format!("ws://{}/actor/edge/{edge}", c.addr);
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        ws.send(Message::text("hi")).await.unwrap();
        let echoed = loop {
            match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => break t.to_string(),
                Ok(Some(Ok(_))) => {}
                other => panic!("no echo: {other:?}"),
            }
        };
        assert_eq!(echoed, "hi");
        let want = if on { "b" } else { "c" };
        assert_eq!(
            holder(&store, "edge", &edge).await.as_deref(),
            Some(want),
            "rebalance {on}"
        );
        assert_eq!(metric(HOME) - home, u64::from(on));
        drop((a, b, c, ws));
    }
}

/// An edge woken away from its home (a request from outside wakes it
/// where it lands) is moved there once its home has been serving for the
/// settle delay, its state with it; with `--no-rebalance`, or with
/// placement off, it stays.
#[tokio::test(flavor = "multi_thread")]
async fn an_edge_away_from_home_moves_there_unless_rebalancing_is_off() {
    type Adjust = fn(&mut ActorConfig);
    let cases: [(&str, Adjust); 3] = [
        ("on", |_| {}),
        ("--no-rebalance", no_rebalance),
        ("--no-placement", no_placement),
    ];
    for (case, adjust) in cases {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let mut nodes = Vec::new();
        for (id, dir) in ["a", "b", "c"].into_iter().zip(&dirs) {
            nodes.push(room_node(id, dir.path(), &store, adjust).await);
        }
        for id in ["a", "b", "c"] {
            wait_drain_line(&store, id, "serving").await;
        }
        settle().await;
        let edge = edge_on("b", &[]);
        let path = format!("/actor/edge/{edge}/durable");
        let r = send_reachable(nodes[2].addr, "POST", &path, "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("c")),
            "{case}: {}",
            r.body
        );
        if case == "on" {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while holder(&store, "edge", &edge).await.as_deref() != Some("b") {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{case}: never moved home"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // Its state came with it.
            let r = send_reachable(nodes[0].addr, "GET", &path, "").await;
            assert_eq!(
                (r.status, r.node.as_deref(), r.body.trim()),
                (200, Some("b"), "1"),
                "{case}"
            );
        } else {
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(
                holder(&store, "edge", &edge).await.as_deref(),
                Some("c"),
                "{case}"
            );
        }
    }
}

/// An operator's move of an edge off its home (ADR 0017) is undone by the
/// rebalance, but only once the actor has stayed `stay` after its take.
#[tokio::test(flavor = "multi_thread")]
async fn an_operators_move_off_home_is_undone_after_the_stay() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,wasmkeep_server::actor=debug")
        .with_test_writer()
        .try_init();
    let stay = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = three(&store, &dirs, |_, config| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.rebalance_settings = Some(wasmkeep_cluster::rebalance::Settings {
            stay,
            ..wasmkeep_cluster::rebalance::Settings::for_period(cluster.heartbeat)
        });
    })
    .await;
    let edge = edge_on("b", &[]);
    let r = send_reachable(a.addr, "POST", &format!("/actor/edge/{edge}/durable"), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    all_home(
        &store,
        std::slice::from_ref(&edge),
        &["a", "b", "c"],
        Duration::from_secs(5),
    )
    .await;
    let request = request_move_of(&store, "edge", &edge, "c").await;
    let asked = std::time::Instant::now();
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() == Some("c") {
            break;
        }
        if asked.elapsed() >= Duration::from_secs(10) {
            use object_store::ObjectStoreExt as _;
            let listed = store.head(&request).await.is_ok();
            panic!(
                "the operator's move never landed in {:?}: on {at:?}, request listed {listed}, \
                 moved {}, busy {}",
                asked.elapsed(),
                metric(MOVED),
                metric(BUSY)
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let moved = std::time::Instant::now();
    while holder(&store, "edge", &edge).await.as_deref() != Some("b") {
        assert!(
            moved.elapsed() < stay + Duration::from_secs(10),
            "never moved back home"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        moved.elapsed() >= stay - Duration::from_millis(300),
        "moved back before its stay: {:?}",
        moved.elapsed()
    );
    drop((a, b, c));
}

/// A node's view of the bucket that, once `armed`, holds the first read of
/// `name`'s history after its ownership record names `node` until the test
/// opens `gate`: the restore of a take that has acquired the actor, so the
/// actor is held there while the take job has not ended. With
/// `hide_requests`, it never lists a request to move `name`: the node's
/// cache of the move requests lagging the owner's, as when the owner acts
/// on a request before this node's next listing. Armed or not, it notes
/// each write of `name`'s ownership record that landed: which node it
/// names, and when.
struct GatedRestore {
    inner: Arc<dyn ObjectStore>,
    node: &'static str,
    name: String,
    hide_requests: bool,
    armed: AtomicBool,
    acquired: AtomicBool,
    reads: AtomicUsize,
    /// Set once the held read is waiting at the gate.
    entered: Arc<AtomicBool>,
    gate: Arc<tokio::sync::Semaphore>,
    /// The writes of `name`'s ownership record that landed through this
    /// view: the node each names, and when it landed.
    owner_writes: std::sync::Mutex<Vec<(Option<String>, std::time::Instant)>>,
}

impl GatedRestore {
    fn over(
        inner: &Arc<dyn ObjectStore>,
        node: &'static str,
        name: &str,
        hide_requests: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            node,
            name: name.to_owned(),
            hide_requests,
            armed: AtomicBool::new(false),
            acquired: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            entered: Arc::default(),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            owner_writes: std::sync::Mutex::default(),
        })
    }

    /// When the first write through this view of `name`'s ownership record
    /// naming `node` landed after `after`, if one did.
    fn named_after(&self, node: &str, after: std::time::Instant) -> Option<std::time::Instant> {
        self.owner_writes
            .lock()
            .unwrap()
            .iter()
            .find(|(n, at)| n.as_deref() == Some(node) && *at > after)
            .map(|(_, at)| *at)
    }

    /// Whether this read is the one to hold.
    fn holds(&self, location: &str) -> bool {
        location.contains("/actors/")
            && location.contains(&format!("/{}/", self.name))
            && self.acquired.load(Ordering::SeqCst)
            && self.reads.fetch_add(1, Ordering::SeqCst) == 0
    }

    /// Waits at the gate, then lets every later read through.
    async fn wait(entered: &AtomicBool, gate: &tokio::sync::Semaphore) {
        entered.store(true, Ordering::SeqCst);
        gate.acquire().await.unwrap().forget();
    }

    /// Opens the gate.
    fn open(&self) {
        self.gate.add_permits(1);
    }

    /// Waits until the held read is at the gate.
    async fn wait_entered(&self) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !self.entered.load(Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < deadline,
                "the take's restore never reached the gate"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// `listed`, held at the gate if `prefix` is the one to hold, without
    /// the move requests for `name` if they are hidden.
    fn listing(
        &self,
        prefix: Option<&object_store::path::Path>,
        listed: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::ObjectMeta>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        let request = (self.hide_requests && self.armed.load(Ordering::SeqCst))
            .then(|| format!("/moves/edge/{}/", hex(&self.name)));
        let listed = listed
            .filter(move |m| {
                let hidden = matches!((m, &request), (Ok(m), Some(r)) if m.location.as_ref().contains(r.as_str()));
                std::future::ready(!hidden)
            })
            .boxed();
        if prefix.is_some_and(|p| self.holds(&format!("{}/", p.as_ref()))) {
            let (entered, gate) = (Arc::clone(&self.entered), Arc::clone(&self.gate));
            futures_util::stream::once(async move {
                Self::wait(&entered, &gate).await;
                listed
            })
            .flatten()
            .boxed()
        } else {
            listed
        }
    }
}

/// `name`'s bytes in lowercase hex, as a move request's key names it.
fn hex(name: &str) -> String {
    name.bytes().map(|b| format!("{b:02x}")).collect()
}

impl std::fmt::Display for GatedRestore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GatedRestore({})", self.inner)
    }
}

impl std::fmt::Debug for GatedRestore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GatedRestore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedRestore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let record = location.as_ref().contains("/owners/")
            && location.as_ref().ends_with(&format!("/{}", self.name));
        let named = record.then(|| {
            let body: Vec<u8> = (&payload).into_iter().flat_map(|b| b.to_vec()).collect();
            wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)
                .and_then(|r| r.holder)
                .map(|(n, _)| n)
        });
        if self.armed.load(Ordering::SeqCst)
            && named
                .as_ref()
                .is_some_and(|n| n.as_deref() == Some(self.node))
        {
            self.acquired.store(true, Ordering::SeqCst);
        }
        let put = self.inner.put_opts(location, payload, opts).await;
        if let (Ok(_), Some(named)) = (&put, named) {
            self.owner_writes
                .lock()
                .unwrap()
                .push((named, std::time::Instant::now()));
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if self.holds(location.as_ref()) {
            Self::wait(&self.entered, &self.gate).await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.listing(prefix, self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.listing(prefix, self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        if prefix.is_some_and(|p| self.holds(&format!("{}/", p.as_ref()))) {
            Self::wait(&self.entered, &self.gate).await;
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Settings with a rebalance stay of `stay`.
fn with_stay(stay: Duration) -> impl Fn(&mut ActorConfig) + Copy {
    move |config: &mut ActorConfig| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.rebalance_settings = Some(wasmkeep_cluster::rebalance::Settings {
            stay,
            ..wasmkeep_cluster::rebalance::Settings::for_period(cluster.heartbeat)
        });
    }
}

/// Waits until c has recorded the take of `edge/<name>`: when it did.
async fn take_recorded(c: &Node, name: &str) -> std::time::Instant {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(ago) = c.service.rebalance_taken_ago("edge", name) {
            return std::time::Instant::now() - ago;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "c never recorded the take"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Waits until `edge/<name>` is back home on b: asserts it stayed on c at
/// least `stay` after `taken`, the take's end, up to the moment b's write
/// of the ownership record naming b landed (`on_b`, b's view of the
/// bucket: b writes the record that names it), not when the test saw it.
/// No slack is needed for the rebalance: a pass moves the actor only once
/// the take is `stay` old by its own clock (`tick` keeps a take while
/// younger), and b's write comes after that. 20 ms covers only `taken`
/// itself, which is read from the take's age after it, one `Instant` read
/// later.
async fn stays_then_home(
    store: &Arc<dyn ObjectStore>,
    on_b: &GatedRestore,
    name: &str,
    stay: Duration,
    taken: std::time::Instant,
) {
    while holder(store, "edge", name).await.as_deref() != Some("b") {
        assert!(
            taken.elapsed() < stay + Duration::from_secs(10),
            "never moved back home"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let home = on_b
        .named_after("b", taken)
        .expect("b's write naming it, after the take, was not seen");
    let stayed = home - taken;
    assert!(
        stayed + Duration::from_millis(20) >= stay,
        "moved back before its stay: b's record landed {stayed:?} after the take ended"
    );
}

/// An operator's move off home is not undone by a rebalance pass on the
/// target that runs while the take holds the actor but has not ended: the
/// target's restore is held at a gate until a pass has found the actor
/// held there, and the target has not listed the request (its cache of
/// the requests lagging), so the request does not make the actor busy
/// there. The actor stays `stay` on the target after the take ends, then
/// moves home.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_during_a_takes_restore_leaves_the_actor_its_stay() {
    let stay = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let edge = edge_on("b", &[]);
    let on_c = GatedRestore::over(&store, "c", &edge, true);
    let c_store: Arc<dyn ObjectStore> = on_c.clone();
    let on_b = GatedRestore::over(&store, "b", &edge, false);
    let b_store: Arc<dyn ObjectStore> = on_b.clone();
    let a = room_node("a", dirs[0].path(), &store, with_stay(stay)).await;
    let b = room_node("b", dirs[1].path(), &b_store, with_stay(stay)).await;
    let c = room_node("c", dirs[2].path(), &c_store, with_stay(stay)).await;
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let r = send_reachable(a.addr, "POST", &format!("/actor/edge/{edge}/durable"), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    all_home(
        &store,
        std::slice::from_ref(&edge),
        &["a", "b", "c"],
        Duration::from_secs(5),
    )
    .await;
    on_c.armed.store(true, Ordering::SeqCst);
    request_move_of(&store, "edge", &edge, "c").await;
    on_c.wait_entered().await;
    // Two passes of c that found the actor held, while its take waits:
    // the second one started after the actor was held.
    let passes = c.service.rebalance_passes_holding();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while c.service.rebalance_passes_holding() < passes + 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "no rebalance pass of c found the actor held"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    on_c.open();
    let taken = take_recorded(&c, &edge).await;
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("c"));
    stays_then_home(&store, &on_b, &edge, stay, taken).await;
    drop((a, b, c));
}

/// A take call cancelled once its job is accepted (the caller gone, the
/// job running on) still records the take when the job ends: the actor it
/// acquired stays `stay` before the rebalance moves it home, and no pass
/// moves it while the job runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_take_cancelled_after_its_job_started_still_leaves_the_actor_its_stay() {
    let stay = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let edge = edge_on("b", &[]);
    let on_c = GatedRestore::over(&store, "c", &edge, false);
    let c_store: Arc<dyn ObjectStore> = on_c.clone();
    let on_b = GatedRestore::over(&store, "b", &edge, false);
    let b_store: Arc<dyn ObjectStore> = on_b.clone();
    let a = room_node("a", dirs[0].path(), &store, with_stay(stay)).await;
    // b lets the edge go once idle, so nobody holds it when c takes it.
    let b = room_node("b", dirs[1].path(), &b_store, |config| {
        with_stay(stay)(config);
        config.mailbox.idle_timeout = Duration::from_millis(300);
    })
    .await;
    let c = room_node("c", dirs[2].path(), &c_store, with_stay(stay)).await;
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let r = send_reachable(b.addr, "POST", &format!("/actor/edge/{edge}/durable"), "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while holder(&store, "edge", &edge).await.is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "b never let the edge go"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    on_c.armed.store(true, Ordering::SeqCst);
    let service = c.service.clone();
    let name = edge.clone();
    let call = tokio::spawn(async move { service.take_for_tests("edge", &name).await });
    on_c.wait_entered().await;
    // The job is running (its restore waits at the gate): the call is
    // cancelled, the job runs on.
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    let passes = c.service.rebalance_passes_holding();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while c.service.rebalance_passes_holding() < passes + 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "no rebalance pass of c found the actor held"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    on_c.open();
    let taken = take_recorded(&c, &edge).await;
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("c"));
    stays_then_home(&store, &on_b, &edge, stay, taken).await;
    drop((a, b, c));
}

/// A pseudo-random delay in [0, 2 s), as ADR 0040's reconnecting client
/// draws its first one (rule 5), from `seed` and the attempt.
fn jitter(seed: u64, attempt: u64) -> Duration {
    let mut z = seed
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(attempt.wrapping_mul(0xBF58_476D_1CE4_E5B9));
    z = (z ^ (z >> 30)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    Duration::from_millis(z % 2000)
}

/// How long a client waits before a connection, from its seed and the
/// attempt.
type Delay = fn(u64, u64) -> Duration;

/// A client that reconnects 1 ms after a close or a refused upgrade,
/// with no backoff: the worst a client can do to a move.
fn at_once(_seed: u64, _attempt: u64) -> Duration {
    Duration::from_millis(1)
}

/// A client of `edge/<name>` through `addr` that waits `delay(seed,
/// attempt)` before every connection, the first included, and so after
/// every close or refused upgrade; `connected` counts the clients
/// connected now. Its answer: how many times it was closed with 1012.
fn crowd_client(
    addr: SocketAddr,
    name: String,
    seed: u64,
    delay: Delay,
    connected: Arc<AtomicUsize>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<u32> {
    crowd_client_seen(addr, name, seed, delay, connected, stop, Arc::default())
}

/// What a crowd client has seen so far: its connections opened, and the
/// times it was closed with 1012 (counted as each close frame is read,
/// before it reconnects).
#[derive(Default)]
struct Seen {
    opens: std::sync::atomic::AtomicU32,
    closes: std::sync::atomic::AtomicU32,
}

/// [`crowd_client`], counting into `seen` as it goes.
fn crowd_client_seen(
    addr: SocketAddr,
    name: String,
    seed: u64,
    delay: Delay,
    connected: Arc<AtomicUsize>,
    stop: tokio::sync::watch::Receiver<bool>,
    seen: Arc<Seen>,
) -> tokio::task::JoinHandle<u32> {
    tokio::spawn(async move {
        use futures_util::StreamExt;
        use tokio_tungstenite::tungstenite::Message;
        let mut stop = stop;
        let (mut closes, mut attempt) = (0, 0);
        let url = format!("ws://{addr}/actor/edge/{name}");
        loop {
            attempt += 1;
            tokio::time::sleep(delay(seed, attempt)).await;
            if *stop.borrow() {
                return closes;
            }
            let Ok((mut ws, _)) = tokio_tungstenite::connect_async(&url).await else {
                continue;
            };
            seen.opens.fetch_add(1, Ordering::SeqCst);
            connected.fetch_add(1, Ordering::SeqCst);
            let stopped = loop {
                tokio::select! {
                    _ = stop.changed() => break true,
                    msg = ws.next() => match msg {
                        Some(Ok(Message::Close(frame))) => {
                            if frame.is_some_and(|f| u16::from(f.code) == 1012) {
                                closes += 1;
                                seen.closes.fetch_add(1, Ordering::SeqCst);
                            }
                            while let Some(Ok(_)) = ws.next().await {}
                            break false;
                        }
                        Some(Ok(_)) => {}
                        _ => break false,
                    },
                }
            };
            drop(ws);
            connected.fetch_sub(1, Ordering::SeqCst);
            if stopped {
                return closes;
            }
        }
    })
}

const BUSY: &str =
    r#"wasmkeep_rebalance_moves_total{tenant="default",app="default",outcome="busy"}"#;

/// An edge away from its home with 30 clients, connected through another
/// node and reconnecting after a random [0, 2 s) wait (ADR 0040, section
/// 7, rule 5), is moved home while they come back: an upgrade that reaches
/// its old node while the move closes its sockets is refused with `503`
/// and tried again, so the move is not held up by sockets reopening behind
/// it. It ends home, every client connected again, each closed with 1012
/// at most twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_crowded_edge_moves_home_while_its_clients_reconnect_at_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Its home is not a target for 6 s: the clients connect first.
    let [a, b, c] = three(&store, &dirs, |_, config| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.rebalance_settings = Some(wasmkeep_cluster::rebalance::Settings {
            settle: Duration::from_secs(6),
            ..wasmkeep_cluster::rebalance::Settings::for_period(cluster.heartbeat)
        });
    })
    .await;
    let edge = edge_on("b", &[]);
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(c.addr, "POST", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    let (moved, busy) = (metric(MOVED), metric(BUSY));
    let connected = Arc::new(AtomicUsize::new(0));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let clients: Vec<_> = (0..30)
        .map(|k| {
            crowd_client(
                a.addr,
                edge.clone(),
                k,
                jitter,
                Arc::clone(&connected),
                stop_rx.clone(),
            )
        })
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while holder(&store, "edge", &edge).await.as_deref() != Some("b") {
        assert!(std::time::Instant::now() < deadline, "never moved home");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while connected.load(Ordering::SeqCst) < 30 {
        assert!(
            std::time::Instant::now() < deadline,
            "{} of 30 clients connected again",
            connected.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(metric(MOVED) > moved, "moved by the rebalance");
    assert!(
        metric(BUSY) - busy <= 1,
        "the move was held up by reopened sockets {} times",
        metric(BUSY) - busy
    );
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("b"));
    stop_tx.send(true).unwrap();
    for client in clients {
        let closes = client.await.unwrap();
        assert!(closes <= 2, "closed {closes} times with 1012");
    }
    drop((a, b, c));
}

/// An edge away from its home that hibernated with a socket open keeps its
/// record parked on its node (ADR 0024); the pass moves it as a parked
/// room: the record released, the socket closed with 1012, the home taking
/// it. The client reconnects, through the old node, to the home.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_edge_with_a_socket_moves_home() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // c's residents hibernate soon after their last event, and the home
    // is not a target for 4 s: the edge parks on c first.
    let [a, b, c] = three(&store, &dirs, |id, config| {
        if id == "c" {
            config.mailbox.idle_timeout = Duration::from_millis(200);
        }
        let cluster = config.cluster.as_mut().unwrap();
        cluster.rebalance_settings = Some(wasmkeep_cluster::rebalance::Settings {
            settle: Duration::from_secs(4),
            ..wasmkeep_cluster::rebalance::Settings::for_period(cluster.heartbeat)
        });
    })
    .await;
    let edge = edge_on("b", &[]);
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(c.addr, "POST", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    // A socket on c, where it is held (relayed upgrades included).
    let url = format!("ws://{}/actor/edge/{edge}", c.addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let parked_moves = {
        let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
        page.lines()
            .find_map(|l| {
                l.strip_prefix(r#"wasmkeep_websocket_owner_closes_total{reason="move"}"#)?
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .unwrap_or(0)
    };
    let closed = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(Ok(msg)) = ws.next().await {
            if let Message::Close(frame) = msg {
                return frame.map(|f| u16::from(f.code));
            }
        }
        None
    })
    .await
    .expect("closed by the move in time");
    assert_eq!(closed, Some(1012));
    // The sockets close before the take: it lands a moment later.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while holder(&store, "edge", &edge).await.as_deref() != Some("b") {
        assert!(std::time::Instant::now() < deadline, "never taken home");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let after = {
        let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
        page.lines()
            .find_map(|l| {
                l.strip_prefix(r#"wasmkeep_websocket_owner_closes_total{reason="move"}"#)?
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .unwrap_or(0)
    };
    assert!(after > parked_moves, "closed as a parked room's move");
    // Reconnected through c, it reaches the edge on b. Until c sees the
    // move end it answers 503 "actor moving; reconnect", as a client is
    // told to retry; do as one would.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut ws = loop {
        match tokio_tungstenite::connect_async(&url).await {
            Ok((ws, _)) => break ws,
            Err(tokio_tungstenite::tungstenite::Error::Http(r)) if r.status() == 503 => {
                assert!(std::time::Instant::now() < deadline, "still moving: {r:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("reconnect failed: {e:?}"),
        }
    };
    ws.send(Message::text("back")).await.unwrap();
    let echoed = loop {
        match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => break t.to_string(),
            Ok(Some(Ok(_))) => {}
            other => panic!("no echo: {other:?}"),
        }
    };
    assert_eq!(echoed, "back");
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("b"));
    drop((a, b, c, ws));
}

/// The ways the crowds below reconnect: at once, and after ADR 0040's
/// rule 5 delay.
const CROWDS: [(&str, Delay); 2] = [("1 ms", at_once), ("[0, 2 s)", jitter)];

/// 30 clients on each of `edges` through `via`, `delay` before each
/// connection; waits until all are connected.
async fn crowd(
    via: SocketAddr,
    edges: &[String],
    delay: Delay,
    connected: &Arc<AtomicUsize>,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<u32>> {
    let clients: Vec<_> = edges
        .iter()
        .flat_map(|e| std::iter::repeat_n(e, 30))
        .zip(0_u64..)
        .map(|(e, seed)| {
            crowd_client(
                via,
                e.clone(),
                seed,
                delay,
                Arc::clone(connected),
                stop.clone(),
            )
        })
        .collect();
    wait_connected(connected, clients.len(), "at first").await;
    clients
}

/// Waits until `want` clients are connected.
async fn wait_connected(connected: &AtomicUsize, want: usize, when: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while connected.load(Ordering::SeqCst) < want {
        assert!(
            std::time::Instant::now() < deadline,
            "{} of {want} clients connected {when}",
            connected.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Two edges whose home is c, woken there (through c).
async fn two_edges_on_c(c: &Node) -> Vec<String> {
    let first = edge_on("c", &[]);
    let edges = vec![first.clone(), edge_on("c", &[first.as_str()])];
    for e in &edges {
        let r = send_reachable(c.addr, "POST", &format!("/actor/edge/{e}/durable"), "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("c")),
            "{}",
            r.body
        );
    }
    edges
}

/// A drain's hand-over closes an actor's sockets as a move does, and gets
/// the same closing mark (ADR 0040, section 14): two edges on c, each with
/// 30 clients connected through a that reconnect at once (1 ms) or after
/// rule 5's random [0, 2 s), and c drains. Without the mark, upgrades
/// relayed back to c reopen sockets behind each hand-over, which then
/// finds them and waits for the next pass, again and again. With it, c is
/// `drained` within 15 s, every client is connected again, both edges are
/// then held elsewhere, and each client was closed with 1012 at most twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_hands_over_crowded_edges_whose_clients_reconnect_at_once() {
    use object_store::ObjectStoreExt as _;
    for (case, delay) in CROWDS {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let [a, b, c] = three(&store, &dirs, |_, _| {}).await;
        let edges = two_edges_on_c(&c).await;
        let connected = Arc::new(AtomicUsize::new(0));
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let clients = crowd(a.addr, &edges, delay, &connected, &stop_rx).await;

        let started = std::time::Instant::now();
        drain(&store, "c").await;
        let key = object_store::path::Path::from("nodes/c");
        loop {
            let body = store.get(&key).await.unwrap().bytes().await.unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            if drain_line(&body) == Some("drained") {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(15),
                "{case}: c not drained after {:?}: {:?}",
                started.elapsed(),
                drain_line(&body)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Released by c; woken elsewhere by the clients coming back.
        wait_connected(&connected, clients.len(), "after the drain").await;
        for e in &edges {
            let at = holder(&store, "edge", e).await;
            assert!(
                at.as_deref().is_some_and(|n| n != "c"),
                "{case}: {e} on {at:?}"
            );
        }
        stop_tx.send(true).unwrap();
        for client in clients {
            let closes = client.await.unwrap();
            assert!(closes <= 2, "{case}: closed {closes} times with 1012");
        }
        drop((a, b, c));
    }
}

/// An operator's move (ADR 0017) closes an actor's sockets as a rebalance
/// move does, and gets the same closing mark: two edges on c, each with
/// 30 clients connected through b that reconnect at once (1 ms) or after
/// rule 5's random [0, 2 s), are moved to b. Without the mark, upgrades
/// relayed back to c reopen sockets behind each move, whose job finds them
/// and gives up until a later pass, again and again. With it, both land on
/// b within 15 s, every client is connected again and each was closed with
/// 1012 at most twice. Rebalancing is off, so b keeps them.
///
/// The clients go through the target: between c's release and b's take,
/// an event landing on another node wakes the actor there (ADR 0017: the
/// move is then moot), and that node moves it on only if it still sees
/// the request.
#[tokio::test(flavor = "multi_thread")]
async fn an_operators_move_of_crowded_edges_whose_clients_reconnect_at_once() {
    for (case, delay) in CROWDS {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let [a, b, c] = three(&store, &dirs, |_, config| no_rebalance(config)).await;
        let edges = two_edges_on_c(&c).await;
        let connected = Arc::new(AtomicUsize::new(0));
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let clients = crowd(b.addr, &edges, delay, &connected, &stop_rx).await;

        let started = std::time::Instant::now();
        for e in &edges {
            request_move_of(&store, "edge", e, "b").await;
        }
        for e in &edges {
            loop {
                let at = holder(&store, "edge", e).await;
                if at.as_deref() == Some("b") {
                    break;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(15),
                    "{case}: {e} not moved to b after {:?}: on {at:?}",
                    started.elapsed()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        wait_connected(&connected, clients.len(), "after the move").await;
        stop_tx.send(true).unwrap();
        for client in clients {
            let closes = client.await.unwrap();
            assert!(closes <= 2, "{case}: closed {closes} times with 1012");
        }
        for e in &edges {
            assert_eq!(
                holder(&store, "edge", e).await.as_deref(),
                Some("b"),
                "{case}"
            );
        }
        drop((a, b, c));
    }
}

/// A move, and a drain's hand-over, wait for every socket they closed to
/// finish closing (ADR 0040, section 14: the move keeps waiting while any
/// socket of the actor is reserved), and so close each socket once: an
/// edge on c with 30 clients connected through b that reconnect at once,
/// and one client connected to c that never answers a close frame, whose
/// slot c keeps for its close wait (8 s here, past the 5 s a move used to
/// wait). An operator's move to b, or c's drain, ends once that slot is
/// freed: each of the 30 clients is closed with 1012 exactly once and is
/// connected again, to b. Before, the attempt gave up at 5 s with the slot
/// still reserved and dropped its closing mark, the 30 clients reopened
/// their sockets on c, and the next attempt closed them all a second time.
///
/// The idle timeout (3 s) is shorter than the close wait: the crowd's
/// close events done, the actor is idle while the silent socket still
/// closes, and it stays resident until that socket's close event has run
/// under its hold (the edge counts 31 closes). Dropped at its idle
/// timeout, it would release its hold, and that close event would find no
/// lease on a draining node, or the move's target holding the actor.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_or_drain_waits_for_a_slow_close_and_closes_each_socket_once() {
    const CLOSE_WAIT: Duration = Duration::from_secs(8);
    const IDLE: Duration = Duration::from_secs(3);
    const CLIENTS: usize = 30;
    for case in ["move", "drain"] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let [a, b, c] = three(&store, &dirs, |_, config| {
            no_rebalance(config);
            heard_for_longer(config);
            config.websocket_close_wait = CLOSE_WAIT;
            config.mailbox.idle_timeout = IDLE;
        })
        .await;
        let edge = edge_on("c", &[]);
        let durable = format!("/actor/edge/{edge}/durable");
        let r = send_reachable(c.addr, "POST", &durable, "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("c")),
            "{case}: {}",
            r.body
        );
        let connected = Arc::new(AtomicUsize::new(0));
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let seen: Vec<Arc<Seen>> = (0..CLIENTS).map(|_| Arc::default()).collect();
        let clients: Vec<_> = seen
            .iter()
            .zip(0_u64..)
            .map(|(s, seed)| {
                crowd_client_seen(
                    b.addr,
                    edge.clone(),
                    seed,
                    at_once,
                    Arc::clone(&connected),
                    stop_rx.clone(),
                    Arc::clone(s),
                )
            })
            .collect();
        wait_connected(&connected, CLIENTS, "at first").await;
        // Never read, so never answers the close: c drops it at its close
        // wait.
        let (silent, _) =
            tokio_tungstenite::connect_async(format!("ws://{}/actor/edge/{edge}", c.addr))
                .await
                .unwrap();
        // Resident on c when the move or the drain starts (its sockets
        // open, an idle timeout would have parked it).
        let r = send_reachable(c.addr, "POST", &durable, "").await;
        assert_eq!(r.status, 200, "{case}: {}", r.body);

        let started = std::time::Instant::now();
        if case == "move" {
            request_move_of(&store, "edge", &edge, "b").await;
        } else {
            drain(&store, "c").await;
        }
        // Every client closed once and connected again, through b to the
        // actor on b; nothing left on c, the silent socket's slot included.
        loop {
            let reconnected = seen.iter().all(|s| {
                s.closes.load(Ordering::SeqCst) >= 1 && s.opens.load(Ordering::SeqCst) >= 2
            });
            let at = holder(&store, "edge", &edge).await;
            if reconnected
                && connected.load(Ordering::SeqCst) == CLIENTS
                && at.as_deref() == Some("b")
                && b.service.websockets() == CLIENTS
                && c.service.websockets() == 0
            {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{case}: after {:?}: on {at:?}, {} connected, {} sockets on b, {} on c, \
                 closes {:?}",
                started.elapsed(),
                connected.load(Ordering::SeqCst),
                b.service.websockets(),
                c.service.websockets(),
                seen.iter()
                    .map(|s| s.closes.load(Ordering::SeqCst))
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let r = send_reachable(b.addr, "POST", &format!("/actor/edge/{edge}/ws-closed"), "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, (CLIENTS + 1).to_string().as_str()),
            "{case}: close events run on c"
        );
        stop_tx.send(true).unwrap();
        for client in clients {
            let closes = client.await.unwrap();
            assert_eq!(closes, 1, "{case}: closed {closes} times with 1012");
        }
        drop((silent, a, b, c));
    }
}

/// A drain's hand-over called off while a socket it closed is still
/// closing leaves that socket's slot keeping the actor resident (ADR 0040,
/// section 14): an edge on c with one client that never answers a close
/// frame (close wait 10 s, idle timeout 3 s). c drains, the hand-over
/// closes the socket, c is undrained a moment later (the wait is called
/// off), and past the idle timeout the edge is still held on c. c drains
/// again before the close wait ends: the slot goes at the close wait, its
/// close event runs on c under the hold, and the edge is handed over. Had
/// the actor been dropped at its idle timeout, its hold released, that
/// close event would find no lease on the draining node and be lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_hand_over_called_off_leaves_its_closing_socket_keeping_the_actor() {
    const CLOSE_WAIT: Duration = Duration::from_secs(10);
    const IDLE: Duration = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = three(&store, &dirs, |_, config| {
        no_rebalance(config);
        config.websocket_close_wait = CLOSE_WAIT;
        config.mailbox.idle_timeout = IDLE;
    })
    .await;
    let edge = edge_on("c", &[]);
    let durable = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(c.addr, "POST", &durable, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    // Never read, so never answers the close.
    let (silent, _) =
        tokio_tungstenite::connect_async(format!("ws://{}/actor/edge/{edge}", c.addr))
            .await
            .unwrap();
    // Resident on c, not parked, when the drain starts.
    let r = send_reachable(c.addr, "POST", &durable, "").await;
    assert_eq!(r.status, 200, "{}", r.body);

    drain(&store, "c").await;
    wait_drain_line(&store, "c", "draining").await;
    let closed = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(800)).await;
    undrain(&store, "c").await;
    wait_drain_line(&store, "c", "serving").await;
    // Past the idle timeout, well before the close wait.
    tokio::time::sleep(IDLE + Duration::from_millis(1500)).await;
    assert!(
        closed.elapsed() < CLOSE_WAIT - Duration::from_secs(2),
        "too slow to judge: {:?}",
        closed.elapsed()
    );
    assert_eq!(c.service.websockets(), 1, "the slot went early");
    assert_eq!(
        holder(&store, "edge", &edge).await.as_deref(),
        Some("c"),
        "dropped at its idle timeout while its socket closes"
    );
    drain(&store, "c").await;
    let started = std::time::Instant::now();
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() != Some("c") && c.service.websockets() == 0 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "still on c after {:?}: {at:?}, {} sockets",
            started.elapsed(),
            c.service.websockets()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r = send_reachable(b.addr, "POST", &format!("/actor/edge/{edge}/ws-closed"), "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the closing socket's event ran on c"
    );
    drop((silent, a, b, c));
}

/// A move whose target stops being a target for a moment, twice, after
/// the move closed its sockets goes on each time the target is back,
/// without closing its clients again (ADR 0040, section 14): an edge on c
/// with 30 clients connected to c that reconnect at once (refused while
/// the move marks the edge closing, relayed to b after it), and one more
/// that never answers a close frame, which keeps the move waiting for its
/// slot (close wait 10 s). An operator's move to b closes the 30; b is
/// then asked to drain, and undrained once c's move is seen waiting for
/// it, then again once the move saw it back: both blinks within the
/// move's window (5 s here). The move ends on b with each of the 30
/// closed with 1012 once. Before, the move was called off at the first
/// blink and dropped its closing mark: the 30 reopened their sockets on c,
/// and the next attempt closed them a second time (with a drain's
/// hand-over before it, a third: the rejoin under a crowd); recovering
/// from one blink only, it was called off at the second.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_whose_target_blinks_after_its_sockets_closed_closes_each_client_once() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,wasmkeep_server::actor=debug,wasmkeep_server::cluster=info")
        .with_test_writer()
        .try_init();
    const CLOSE_WAIT: Duration = Duration::from_secs(10);
    const CLIENTS: usize = 30;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = three(&store, &dirs, |_, config| {
        no_rebalance(config);
        heard_for_longer(config);
        config.websocket_close_wait = CLOSE_WAIT;
    })
    .await;
    let edge = edge_on("c", &[]);
    let durable = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(c.addr, "POST", &durable, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    let connected = Arc::new(AtomicUsize::new(0));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let seen: Vec<Arc<Seen>> = (0..CLIENTS).map(|_| Arc::default()).collect();
    let clients: Vec<_> = seen
        .iter()
        .zip(0_u64..)
        .map(|(s, seed)| {
            crowd_client_seen(
                c.addr,
                edge.clone(),
                seed,
                at_once,
                Arc::clone(&connected),
                stop_rx.clone(),
                Arc::clone(s),
            )
        })
        .collect();
    wait_connected(&connected, CLIENTS, "at first").await;
    // Never read, so never answers the close: the move waits for its slot.
    let (silent, _) =
        tokio_tungstenite::connect_async(format!("ws://{}/actor/edge/{edge}", c.addr))
            .await
            .unwrap();
    let r = send_reachable(c.addr, "POST", &durable, "").await;
    assert_eq!(r.status, 200, "{}", r.body);

    let started = std::time::Instant::now();
    request_move_of(&store, "edge", &edge, "b").await;
    // The move closed the 30; the silent socket keeps it waiting.
    while !seen.iter().all(|s| s.closes.load(Ordering::SeqCst) >= 1) {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the move did not close the clients"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        holder(&store, "edge", &edge).await.as_deref(),
        Some("c"),
        "moved before its silent socket closed"
    );
    // b is no target for a moment, twice: each time until c's move is
    // seen waiting for it, then until the move saw it back.
    let (waits, backs) = c.service.move_target_waits();
    let mut first = None;
    for blink in 1..=2 {
        drain(&store, "b").await;
        assert!(
            wait_until(
                || c.service.move_target_waits().0 >= waits + blink,
                Duration::from_secs(3),
            )
            .await,
            "blink {blink}: c's move never waited for b: {:?}, from {:?}",
            c.service.move_target_waits(),
            (waits, backs)
        );
        first.get_or_insert_with(std::time::Instant::now);
        undrain(&store, "b").await;
        assert!(
            wait_until(
                || c.service.move_target_waits().1 >= backs + blink,
                Duration::from_secs(3),
            )
            .await,
            "blink {blink}: c's move never saw b back: {:?}, from {:?}",
            c.service.move_target_waits(),
            (waits, backs)
        );
    }
    let both = first.map(|f| f.elapsed()).unwrap_or_default();
    let blinked = c.service.move_target_waits();
    loop {
        let reconnected = seen.iter().all(|s| s.opens.load(Ordering::SeqCst) >= 2);
        let at = holder(&store, "edge", &edge).await;
        if reconnected
            && connected.load(Ordering::SeqCst) == CLIENTS
            && at.as_deref() == Some("b")
            && b.service.websockets() == CLIENTS
            && c.service.websockets() == 0
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "after {:?}: on {at:?}, {} connected, {} sockets on b, {} on c, closes {:?}",
            started.elapsed(),
            connected.load(Ordering::SeqCst),
            b.service.websockets(),
            c.service.websockets(),
            seen.iter()
                .map(|s| s.closes.load(Ordering::SeqCst))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop_tx.send(true).unwrap();
    for client in clients {
        let closes = client.await.unwrap();
        assert_eq!(closes, 1, "closed {closes} times with 1012");
    }
    // Both blinks seen by the move, within its window: it went on twice.
    assert!(
        blinked.0 >= waits + 2 && blinked.1 >= backs + 2,
        "the move's waits for b, and b seen back: {blinked:?}, from {:?}",
        (waits, backs)
    );
    assert!(
        both < Duration::from_millis(4500),
        "too slow to judge: both blinks in {both:?}"
    );
    drop((silent, a, b, c));
}

/// Waits up to `limit` until `done`: whether it was.
async fn wait_until(done: impl Fn() -> bool, limit: Duration) -> bool {
    let deadline = std::time::Instant::now() + limit;
    while !done() {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

/// The first edge name whose home over `all` is `home` and over `rest`
/// is `then`.
fn edge_homed(all: &[&str], home: &str, rest: &[&str], then: &str) -> String {
    (1..)
        .map(|k| format!("lobby.e{k}"))
        .find(|e| choice(e, all) == home && choice(e, rest) == then)
        .unwrap()
}

/// The body of `key` in `store`, if any.
async fn body_of(store: &Arc<dyn ObjectStore>, key: &str) -> Option<String> {
    use object_store::ObjectStoreExt as _;
    match store.get(&object_store::path::Path::from(key)).await {
        Ok(got) => Some(String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

/// Removes `id`'s drain request, as `cluster undrain` does.
async fn undrain(store: &Arc<dyn ObjectStore>, id: &str) {
    use object_store::ObjectStoreExt as _;
    store
        .delete(&object_store::path::Path::from(format!(
            "control/drain/{id}"
        )))
        .await
        .unwrap();
    announce_intent(store).await;
}

/// Three room nodes, `settings` for the rebalance if given, every one
/// serving.
async fn three_with(
    store: &Arc<dyn ObjectStore>,
    dirs: &[tempfile::TempDir],
    settings: Option<fn(Duration) -> wasmkeep_cluster::rebalance::Settings>,
) -> Vec<Node> {
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(dirs) {
        nodes.push(
            room_node(id, dir.path(), store, |config| {
                if let Some(settings) = settings {
                    let cluster = config.cluster.as_mut().unwrap();
                    cluster.rebalance_settings = Some(settings(cluster.heartbeat));
                }
            })
            .await,
        );
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(store, id, "serving").await;
    }
    settle().await;
    nodes
}

/// Drains a, then wakes `edge` on b (a request from outside wakes it
/// where it lands), stops a and withdraws its drain while it is down, as
/// the upgrading page's step does.
async fn edge_on_b_while_a_stops(store: &Arc<dyn ObjectStore>, nodes: &mut Vec<Node>, edge: &str) {
    drain(store, "a").await;
    wait_drain_line(store, "a", "drained").await;
    // b's own view must show it too, not only the bucket: a pass of b's
    // that still reads a as serving would move the edge home to a, which
    // is about to stop (b reads heartbeats once a period, and was seen
    // one behind here in about one run in six).
    let started = std::time::Instant::now();
    while nodes[1]
        .service
        .peer_seen_for_tests("a")
        .is_none_or(|(_, serving, _)| serving)
    {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "b never saw a drained"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(nodes[1].addr, "POST", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    stop_listening(nodes.remove(0)).await;
    undrain(store, "a").await;
}

/// A rolling upgrade's step, one node at a time (ADR 0040, section 14,
/// amendment of 2026-11-28): drain, stop, withdraw the drain while the
/// node is stopped, start. An edge woken on b while a drains, whose home
/// over b and c is c, stays on b while a is stopped (a node of the app
/// stopped within the away bound pauses every pass, drain request or
/// not), and moves once, straight to a, when a serves again.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_moves_while_a_stopped_node_may_come_back() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,wasmkeep_server::actor=debug")
        .with_test_writer()
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = three_with(&store, &dirs, None).await;
    let edge = edge_homed(&["a", "b", "c"], "a", &["b", "c"], "c");
    let moved = metric(MOVED);
    edge_on_b_while_a_stops(&store, &mut nodes, &edge).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        holder(&store, "edge", &edge).await.as_deref(),
        Some("b"),
        "moved while a node of the app was stopped"
    );
    assert_eq!(metric(MOVED), moved);

    let back = room_node("a", dirs[0].path(), &store, |_| {}).await;
    wait_drain_line(&store, "a", "serving").await;
    all_home(
        &store,
        std::slice::from_ref(&edge),
        &["a", "b", "c"],
        Duration::from_secs(10),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(metric(MOVED), moved + 1, "moved once, to its home");
    drop((back, nodes));
}

/// The view refresh in which a stopped node is live again publishes its
/// two halves at once: a pass never reads the node gone from the nodes
/// listed but not live yet not among the live peers, which paused
/// nothing, so the edge, whose home over b and c is c, moved there and
/// stayed (a take's stay) instead of moving once, straight to a. b runs a
/// pass inside the refresh, where it has worked out the new view.
#[tokio::test(flavor = "multi_thread")]
async fn no_pass_reads_a_returning_node_half_published() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,wasmkeep_server::actor=debug")
        .with_test_writer()
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = three_with(&store, &dirs, None).await;
    let edge = edge_homed(&["a", "b", "c"], "a", &["b", "c"], "c");
    let moved = metric(MOVED);
    edge_on_b_while_a_stops(&store, &mut nodes, &edge).await;
    // a was removed: nodes[0] is b.
    let b = &nodes[0];
    tokio::time::sleep(Duration::from_secs(1)).await;
    b.service.pass_in_view_gap_for_tests("a");
    let back = room_node("a", dirs[0].path(), &store, |_| {}).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while b.service.view_gap_passes_for_tests() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "b never saw a come back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A move that pass started ends within milliseconds. A later pass may
    // move the edge to a once a settled, never to c.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_ne!(
        holder(&store, "edge", &edge).await.as_deref(),
        Some("c"),
        "moved by a pass in the gap of b's view refresh"
    );
    wait_drain_line(&store, "a", "serving").await;
    all_home(
        &store,
        std::slice::from_ref(&edge),
        &["a", "b", "c"],
        Duration::from_secs(10),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(metric(MOVED), moved + 1, "moved once, to its home");
    drop((back, nodes));
}

/// A node stopped for good pauses the rebalance only for the away bound
/// (ADR 0040, section 14, amendment of 2026-11-28): past it, an edge away
/// from its home over the nodes left moves there, and none ends there
/// within the bound.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_gone_for_good_pauses_the_rebalance_only_for_the_away_bound() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,wasmkeep_server::actor=debug")
        .with_test_writer()
        .try_init();
    const AWAY: Duration = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = three_with(
        &store,
        &dirs,
        Some(|period| wasmkeep_cluster::rebalance::Settings {
            away: AWAY,
            ..wasmkeep_cluster::rebalance::Settings::for_period(period)
        }),
    )
    .await;
    let edge = edge_homed(&["a", "b", "c"], "a", &["b", "c"], "c");
    let failed = metric(MOVE_FAILED);
    edge_on_b_while_a_stops(&store, &mut nodes, &edge).await;
    let stopped = std::time::Instant::now();
    let deadline = stopped + AWAY + Duration::from_secs(10);
    let mut woken = false;
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() == Some("c") {
            break;
        }
        // b's view of a can still show it serving for a moment after a
        // stopped and its drain was withdrawn: b's pass then moves the
        // edge to a as a's listener closes. The take fails, and the move,
        // which released the edge first, leaves it with no holder until
        // its next event (ADR 0040, section 14: the pass acts only on held
        // actors). An event reaching another node wakes it at its home over
        // the nodes then serving, c. (One reaching b wakes it on b, where
        // the move left its mailbox, and the pass then moves it to c.) So
        // once the bound has passed, with no event of the test before it,
        // one event through c must run it there.
        if !woken && at.is_none() && metric(MOVE_FAILED) > failed {
            let bound =
                released_at_ms(&store, "a").await + u64::try_from(AWAY.as_millis()).unwrap();
            while now_ms() < bound {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            woken = true;
            if holder(&store, "edge", &edge).await.is_some() {
                continue; // held again: the loop judges where
            }
            let path = format!("/actor/edge/{edge}/durable");
            let r = send_reachable(nodes[1].addr, "POST", &path, "").await;
            assert_eq!(
                (r.status, r.node.as_deref()),
                (200, Some("c")),
                "the event after a failed move: {}",
                r.body
            );
            continue;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "never moved home in {:?}: on {at:?}; moves moved {}, busy {}, taken elsewhere {}, \
             failed {}",
            stopped.elapsed(),
            metric(MOVED),
            metric(BUSY),
            metric(ELSEWHERE),
            metric(MOVE_FAILED)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let seen_ms = now_ms();
    // The bound counts from the last write of a's node lease (its last
    // heartbeat; a release keeps that date), not from when the test saw a
    // stop: that write came before the drop, and the drop, the wait for
    // the port to close and the undrain take what a loaded runner gives
    // them. Read after the move: a released lease is not written again,
    // so this is the date every node judged a by. Same machine, same wall
    // clock: no margin.
    let written_at = released_at_ms(&store, "a").await;
    assert!(
        seen_ms >= written_at + u64::try_from(AWAY.as_millis()).unwrap(),
        "on c within the away bound: {} ms after a's last lease write",
        seen_ms.saturating_sub(written_at)
    );
    drop(nodes);
}

/// The date of `id`'s last node lease write, once its lease reads
/// `released`: a stopped node writes it no more, so every node judges it
/// by that date.
async fn released_at_ms(store: &Arc<dyn ObjectStore>, id: &str) -> u64 {
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let lease = body_of(store, &format!("nodes/{id}"))
            .await
            .unwrap_or_else(|| panic!("{id}'s lease is still listed"));
        let lease = NodeLeaseObject::decode(lease.as_bytes()).unwrap();
        if lease.state == NodeState::Released {
            return lease.written_at_ms;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{id}'s lease never released: {:?}",
            lease.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const MOVE_FAILED: &str =
    r#"wasmkeep_rebalance_moves_total{tenant="default",app="default",outcome="failed"}"#;
const ELSEWHERE: &str =
    r#"wasmkeep_rebalance_moves_total{tenant="default",app="default",outcome="taken_elsewhere"}"#;
const HOME_FAILED: &str =
    r#"wasmkeep_placement_spread_total{tenant="default",app="default",outcome="home_failed"}"#;

/// How many of a's heartbeat writes its drain may take in
/// [`a_rejoined_home_takes_its_crowded_edges_at_the_first_try`]. The
/// drain closes 240 sockets, and each close event runs on a, one at a
/// time per edge, before the hand-over (that is what `drained` waits for).
/// Meanwhile the 240 clients reconnect every millisecond, ignoring the
/// `Retry-After: 1` of the `503` they get: thousands of relayed upgrades a
/// second, all in this one process. With the CPU to spare the drain takes
/// a fraction of a second; held to one core it took about 5 s, its
/// reserved sockets falling steadily (some 15 close events a second per
/// edge, no socket left open), and once past the 50 writes
/// [`DRAIN_LINE_WRITES`] allows. Heartbeats keep their pace under that
/// load, the close events do not: the bound is the CPU, not a stuck drain.
const CROWDED_DRAIN_WRITES: usize = 300;

/// A rolling upgrade's step under a crowd (ADR 0040, section 14,
/// amendment of 2026-11-28): edges whose home is a, each with clients
/// connected through b and through c that reconnect at once; a drains, is
/// stopped, its drain withdrawn while it is down, and it starts again.
/// Once a serves, its edges go home with no take refused or failed (no
/// target backed off or suspected), none woken on a third node in a
/// move's gap (no move ends `taken_elsewhere`), no move ended `busy` and
/// no take answered `503` (a take sent again after a handshake that a refused
/// is counted in neither, unless refused throughout), every client connected
/// again and closed with 1012 at most twice (the drain, the move home).
#[tokio::test(flavor = "multi_thread")]
async fn a_rejoined_home_takes_its_crowded_edges_at_the_first_try() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,wasmkeep_server::actor=debug")
        .with_test_writer()
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = three_with(&store, &dirs, None).await;
    let mut edges: Vec<String> = Vec::new();
    for _ in 0..4 {
        let skip: Vec<&str> = edges.iter().map(String::as_str).collect();
        let e = edge_on("a", &skip);
        edges.push(e);
    }
    for e in &edges {
        let r = send_reachable(
            nodes[0].addr,
            "POST",
            &format!("/actor/edge/{e}/durable"),
            "",
        )
        .await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "{}",
            r.body
        );
    }
    let connected = Arc::new(AtomicUsize::new(0));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mut clients = crowd(nodes[1].addr, &edges, at_once, &connected, &stop_rx).await;
    clients.extend(crowd(nodes[2].addr, &edges, at_once, &connected, &stop_rx).await);
    let want = clients.len();
    wait_connected(&connected, want, "at first").await;

    drain(&store, "a").await;
    wait_drain_line_within(&store, "a", "drained", CROWDED_DRAIN_WRITES).await;
    wait_connected(&connected, want, "after the drain").await;
    stop_listening(nodes.remove(0)).await;
    undrain(&store, "a").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (failed, elsewhere, home_failed, busy) = (
        metric(MOVE_FAILED),
        metric(ELSEWHERE),
        metric(HOME_FAILED),
        metric(BUSY),
    );
    // Back on a bucket whose history reads are slow, as a real one is: a
    // restore takes a while, and the takes and relayed sockets that reach
    // a at once queue behind it.
    let slow = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    ));
    slow.delay_wal_get_ms.store(400, Ordering::SeqCst);
    let seen_by_a: Arc<dyn ObjectStore> = slow;
    let back = room_node("a", dirs[0].path(), &seen_by_a, |_| {}).await;
    wait_drain_line(&store, "a", "serving").await;
    all_home(&store, &edges, &["a", "b", "c"], Duration::from_secs(20)).await;
    wait_connected(&connected, want, "after the moves home").await;
    assert_eq!(
        (
            metric(MOVE_FAILED) - failed,
            metric(ELSEWHERE) - elsewhere,
            metric(HOME_FAILED) - home_failed
        ),
        (0, 0, 0),
        "moves failed, moves taken elsewhere, cold takes failed"
    );
    // No move ended busy (an actor busy on its node, or a target that
    // asked for a retry or refused the handshake for the take's whole
    // time), and a answered no take `503`, which its sender would have
    // sent again. A take a refused at the handshake (it did not yet see
    // its sender's heartbeat live) is sent again too, and counted in
    // neither unless refused throughout.
    assert_eq!(
        (metric(BUSY) - busy, back.service.takes_refused_for_tests()),
        (0, 0),
        "moves ended busy, takes a answered 503"
    );
    stop_tx.send(true).unwrap();
    for client in clients {
        let closes = client.await.unwrap();
        assert!(closes <= 2, "closed {closes} times with 1012");
    }
    drop((back, nodes));
}

/// An operator's move of an edge to a node that is neither its node nor
/// its home (ADR 0040, section 14, amendment of 2026-11-28), with clients
/// connected through the moving node that reconnect at once: an upgrade
/// that lands there during the move follows the move to its target, and
/// does not ask the edge's home to take it. The edge ends on the target.
#[tokio::test(flavor = "multi_thread")]
async fn an_operators_move_off_home_is_not_raced_by_sockets_on_its_node() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // No rebalance move for the length of the test.
    let nodes = three_with(&store, &dirs, Some(nothing_moves)).await;
    let edge = edge_on("a", &[]);
    let r = send_reachable(
        nodes[2].addr,
        "POST",
        &format!("/actor/edge/{edge}/durable"),
        "",
    )
    .await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    let connected = Arc::new(AtomicUsize::new(0));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let edges = vec![edge.clone()];
    let clients = crowd(nodes[2].addr, &edges, at_once, &connected, &stop_rx).await;
    request_move_of(&store, "edge", &edge, "b").await;
    let started = std::time::Instant::now();
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() == Some("b") {
            break;
        }
        assert_ne!(
            at.as_deref(),
            Some("a"),
            "taken by its home in the move's gap"
        );
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "not moved to b: on {at:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_connected(&connected, clients.len(), "after the move").await;
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("b"));
    stop_tx.send(true).unwrap();
    for client in clients {
        client.await.unwrap();
    }
    drop(nodes);
}

/// A node's lease dated ahead (its clock ran fast) and released pauses
/// the rebalance only for the away bound from when the nodes first read
/// it, not for the skew as well (issue #348): an edge away from its home
/// moves there within the bound and some slack, where a lease an hour
/// ahead held it for that hour. The lease is that of a node `z` the nodes
/// never saw live, written straight as released: a released lease is not
/// read again by key, so its first body is the one they judge.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_nodes_lease_dated_ahead_pauses_the_rebalance_only_for_the_away_bound() {
    use object_store::ObjectStoreExt as _;
    const AWAY: Duration = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = three_with(
        &store,
        &dirs,
        Some(|period| wasmkeep_cluster::rebalance::Settings {
            away: AWAY,
            ..wasmkeep_cluster::rebalance::Settings::for_period(period)
        }),
    )
    .await;
    // z: c's heartbeat, released under another instance, an hour ahead.
    let body = body_of(&store, "nodes/c").await.unwrap();
    let mut lines: Vec<String> = body.lines().map(str::to_owned).collect();
    lines[1] = "released 00000000000000ff".to_owned();
    lines[2] = (now_ms() + 3_600_000).to_string();
    assert_eq!(lines[3], "c", "{body}");
    lines[3] = "z".to_owned();
    store
        .put(
            &object_store::path::Path::from("nodes/z"),
            format!("{}\n", lines.join("\n")).into(),
        )
        .await
        .unwrap();
    // Once both a and b list it (a listing, not a read by key, finds it).
    let listed = std::time::Instant::now() + Duration::from_secs(30);
    while !nodes[..2]
        .iter()
        .all(|n| n.service.away_nodes_for_tests().contains(&"z".to_owned()))
    {
        assert!(std::time::Instant::now() < listed, "z never listed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ahead = std::time::Instant::now();
    // An edge whose home is a, woken on b.
    let edge = edge_on("a", &[]);
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(nodes[1].addr, "POST", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    // The bound from the first read of z's lease, a settle delay, and
    // slack for a loaded runner: far short of the hour.
    let deadline = ahead + AWAY + Duration::from_secs(20);
    while holder(&store, "edge", &edge).await.as_deref() != Some("a") {
        assert!(
            std::time::Instant::now() < deadline,
            "never moved home in {:?}: paused by a lease dated ahead",
            ahead.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(nodes);
}

/// A stopping node takes no actor (issue #484): from its stop signal on
/// its heartbeats say `draining` and it answers a peer's take `503`, so
/// neither a take sent to it nor an operator's move to it hands it an
/// actor it would release at its stop. The edge never lands on it.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_node_takes_no_actor_and_says_so() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = three_with(&store, &dirs, Some(nothing_moves)).await;
    let edge = edge_on("a", &[]);
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(nodes[2].addr, "POST", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    // b's stop signal: its listener stays up, as during the stop's grace.
    nodes[1].service.begin_shutdown();
    wait_drain_line(&store, "b", "draining").await;
    // A take call that reaches b anyway (sent before its heartbeat was
    // read) is answered 503 to the end: `Unavailable`, not a take of an
    // edge c holds (`HeldBy("c")`) as before.
    let answer = nodes[2]
        .service
        .send_take_for_tests("b", "edge", &edge, Duration::from_millis(600))
        .await;
    assert!(answer.starts_with("Unavailable"), "{answer}");
    assert!(nodes[1].service.takes_refused_for_tests() > 0);
    // An operator's move to it: c does not hand the edge to a node whose
    // heartbeat says draining, and b would refuse it.
    request_move_of(&store, "edge", &edge, "b").await;
    let until = std::time::Instant::now() + Duration::from_secs(4);
    while std::time::Instant::now() < until {
        assert_ne!(
            holder(&store, "edge", &edge).await.as_deref(),
            Some("b"),
            "taken by a stopping node"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // b listed `control/` since (the move request announced a change): its
    // heartbeat still says `draining`, not `serving` as when the listing
    // reset the state of a node not asked to drain.
    let line = body_of(&store, "nodes/b").await.unwrap();
    assert!(line.lines().any(|l| l == "draining"), "{line}");
    drop(nodes);
}

/// Rebalance settings under which nothing moves for the length of a test.
fn nothing_moves(period: Duration) -> wasmkeep_cluster::rebalance::Settings {
    wasmkeep_cluster::rebalance::Settings {
        settle: Duration::from_secs(600),
        ..wasmkeep_cluster::rebalance::Settings::for_period(period)
    }
}

/// [`an_operators_move_off_home_is_not_raced_by_sockets_on_its_node`],
/// step by step: the target's take is slow (its reads of ownership records
/// wait 2 s each, a slow runner or bucket at its worst), so the moving
/// node's record names nobody for that long, and upgrades reach the
/// moving node one after another in that gap. The first follows the move
/// to the target and sends the stub it left on the moving node away; each
/// later one finds no mailbox there and reads a record that names nobody.
/// Each still follows the move (it is this node's, recorded before its
/// release), and the home never takes the edge: its node writes no
/// ownership record.
#[tokio::test(flavor = "multi_thread")]
async fn upgrades_in_the_gap_of_a_move_to_a_slow_target_follow_the_move() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let flaky = || {
        Arc::new(Flaky::new(
            Arc::clone(&store),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ))
    };
    // a's ownership writes are counted: it takes the edge only if it
    // writes one, however briefly it then holds it.
    let (watched, slow) = (flaky(), flaky());
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&watched) as Arc<dyn ObjectStore>;
    let seen_by_b: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(&dirs) {
        let seen = match id {
            "a" => &seen_by_a,
            "b" => &seen_by_b,
            _ => &store,
        };
        nodes.push(
            room_node(id, dir.path(), seen, |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.rebalance_settings = Some(nothing_moves(cluster.heartbeat));
            })
            .await,
        );
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let edge = edge_on("a", &[]);
    let r = send_reachable(
        nodes[2].addr,
        "POST",
        &format!("/actor/edge/{edge}/durable"),
        "",
    )
    .await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("c")),
        "{}",
        r.body
    );
    let a_wrote = watched.owner_puts.load(Ordering::SeqCst);
    slow.delay_lease_get_ms.store(2_000, Ordering::SeqCst);
    request_move_of(&store, "edge", &edge, "b").await;
    // The gap: c released the edge, b's take has not landed.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while holder(&store, "edge", &edge).await.is_some() {
        assert!(std::time::Instant::now() < deadline, "never released by c");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Upgrades through c, one after another while the gap lasts. Each is
    // given up (the client gone) once c has had time to pass it on: c's
    // part is local, and the relay then waits on b's slow reads.
    let url = format!("ws://{}/actor/edge/{edge}", nodes[2].addr);
    let mut sent = 0;
    while holder(&store, "edge", &edge).await.is_none() && sent < 5 {
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            tokio_tungstenite::connect_async(&url),
        )
        .await;
        sent += 1;
    }
    assert!(sent >= 2, "the gap closed after {sent} upgrades");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() == Some("b") {
            break;
        }
        assert_ne!(
            at.as_deref(),
            Some("a"),
            "taken by its home in the move's gap"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "not moved to b: on {at:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    slow.delay_lease_get_ms.store(0, Ordering::SeqCst);
    assert_eq!(
        watched.owner_puts.load(Ordering::SeqCst),
        a_wrote,
        "taken by its home in the move's gap: a wrote an ownership record"
    );
    drop(nodes);
}

/// A move home whose clients reconnect through a third node, in the gap
/// between the owner's release and the target's take (ADR 0040, section
/// 14: one take runs per actor at a time, and the sockets reconnecting to
/// one cold edge wait for its answer). The edge is homed on a and held on
/// b; an operator's move sends it home. a's take calls are held, so the
/// gap stays open: b has released the edge, and the first socket through c
/// finds nobody holding it and asks a to take it. Then c stops choosing a
/// for a while (a suspicion, as after a relay a did not answer; a late
/// heartbeat does the same), and a second socket reaches c. It waits for
/// the take under way instead of waking the edge on c: the edge ends on a,
/// and c never writes its ownership record. Before, the second socket
/// woke it on c, b's take found it held there, and the move ended
/// `taken_elsewhere`.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_through_a_third_node_in_a_moves_gap_waits_for_the_take_under_way() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // c's ownership writes are counted: it takes the edge only if it
    // writes one, however briefly it then holds it.
    let watched = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    ));
    let seen_by_c: Arc<dyn ObjectStore> = Arc::clone(&watched) as Arc<dyn ObjectStore>;
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(&dirs) {
        let seen = if id == "c" { &seen_by_c } else { &store };
        nodes.push(
            room_node(id, dir.path(), seen, |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.rebalance_settings = Some(nothing_moves(cluster.heartbeat));
            })
            .await,
        );
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let edge = edge_on("a", &[]);
    let r = send_reachable(
        nodes[1].addr,
        "POST",
        &format!("/actor/edge/{edge}/durable"),
        "",
    )
    .await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    let (a, c) = (&nodes[0], &nodes[2]);
    a.service.hold_takes_for_tests(true);
    request_move_of(&store, "edge", &edge, "a").await;
    // The gap: b released the edge, and its take waits on a.
    assert!(
        wait_until(
            || a.service.takes_held_for_tests() >= 1,
            Duration::from_secs(15)
        )
        .await,
        "b's take never reached a"
    );
    assert_eq!(
        holder(&store, "edge", &edge).await,
        None,
        "not released by b"
    );
    let c_wrote = watched.owner_puts.load(Ordering::SeqCst);
    let url = format!("ws://{}/actor/edge/{edge}", c.addr);
    let open = |url: String| {
        tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_secs(20),
                tokio_tungstenite::connect_async(url),
            )
            .await
            .map(|r| r.map(|(socket, _)| socket))
        })
    };
    // The first socket through c asks the edge's home to take it.
    let first = open(url.clone());
    assert!(
        wait_until(
            || a.service.takes_held_for_tests() >= 2,
            Duration::from_secs(10)
        )
        .await,
        "c's cold take never reached a"
    );
    // c leaves a out for a while; a second socket reaches c meanwhile.
    c.service.suspect_for_tests("a");
    let joins = c.service.cold_joins_for_tests();
    let second = open(url);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while c.service.cold_joins_for_tests() == joins && std::time::Instant::now() < deadline {
        assert_ne!(
            holder(&store, "edge", &edge).await.as_deref(),
            Some("c"),
            "woken on c, the relaying node, while its take on a was under way"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        c.service.cold_joins_for_tests() > joins,
        "the second socket did not wait for c's take under way"
    );
    a.service.hold_takes_for_tests(false);
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() == Some("a") {
            break;
        }
        assert_ne!(at.as_deref(), Some("c"), "taken by c in the move's gap");
        assert!(
            std::time::Instant::now() < deadline,
            "not moved to a: on {at:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for socket in [first, second] {
        let socket = socket.await.unwrap();
        assert!(
            matches!(socket, Ok(Ok(_))),
            "a socket through c did not connect: {socket:?}"
        );
    }
    assert_eq!(
        watched.owner_puts.load(Ordering::SeqCst),
        c_wrote,
        "woken on c in the move's gap: c wrote an ownership record"
    );
    drop(nodes);
}

/// Three nodes that no rebalance pass of theirs moves anything on, whose
/// heartbeats stay live for 2.3 s: longer than their load counts as fresh
/// (three periods, 300 ms). With a's and c's buckets.
async fn three_live_past_their_load(
    store: &Arc<dyn ObjectStore>,
    dirs: &[tempfile::TempDir],
) -> (Vec<Node>, Arc<Flaky>, Arc<Flaky>) {
    three_live_past_their_load_with(store, dirs, |_, _| {}).await
}

/// [`three_live_past_their_load`], with `adjust` for each node by id.
async fn three_live_past_their_load_with(
    store: &Arc<dyn ObjectStore>,
    dirs: &[tempfile::TempDir],
    adjust: impl Fn(&str, &mut ActorConfig),
) -> (Vec<Node>, Arc<Flaky>, Arc<Flaky>) {
    // c wakes an edge while it reads no heartbeat. In an app that goes by its ownership
    // records it would not, once it cannot tell whether every node does.
    super::without_heads(store).await;
    let flaky = || Arc::new(Flaky::new(Arc::clone(store), Arc::default()));
    let (of_a, of_c) = (flaky(), flaky());
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(dirs) {
        let seen: Arc<dyn ObjectStore> = match id {
            "a" => of_a.clone(),
            "c" => of_c.clone(),
            _ => Arc::clone(store),
        };
        nodes.push(
            room_node(id, dir.path(), &seen, |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.rebalance_settings = Some(nothing_moves(cluster.heartbeat));
                cluster.lease = LeaseConfig::new(1_000, 4_000, 200, 2_000).unwrap();
                adjust(id, config);
            })
            .await,
        );
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(store, id, "serving").await;
    }
    settle().await;
    (nodes, of_a, of_c)
}

/// Asks `node` for `edge` by a plain request, which node `id` answers (it
/// wakes the edge if nobody holds it).
async fn asked_on(node: &Node, id: &str, edge: &str) {
    let path = format!("/actor/edge/{edge}/durable");
    let r = send_reachable(node.addr, "POST", &path, "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some(id)), "{}", r.body);
}

/// Moves `edge` to a, whose take calls are held, and returns once its
/// owner released it and its take waits on a: the gap of the move.
async fn open_a_moves_gap(store: &Arc<dyn ObjectStore>, a: &Node, edge: &str) {
    let held = a.service.takes_held_for_tests();
    a.service.hold_takes_for_tests(true);
    request_move_of(store, "edge", edge, "a").await;
    assert!(
        wait_until(
            || a.service.takes_held_for_tests() > held,
            Duration::from_secs(15)
        )
        .await,
        "the move's take never reached a"
    );
    assert_eq!(holder(store, "edge", edge).await, None, "not released");
}

/// A socket opened to `edge` through `node`, in a task of its own.
fn socket_through(
    node: &Node,
    edge: &str,
) -> tokio::task::JoinHandle<Result<(), tokio_tungstenite::tungstenite::Error>> {
    let url = format!("ws://{}/actor/edge/{edge}", node.addr);
    tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(20),
            tokio_tungstenite::connect_async(url),
        )
        .await
        .expect("a socket neither opened nor refused")
        .map(drop)
    })
}

/// Waits until c asked a to take `edge`, `asked` take calls having
/// reached a before; fails if c wakes it instead.
async fn c_asks_a(store: &Arc<dyn ObjectStore>, a: &Node, edge: &str, asked: u64, why: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while a.service.takes_held_for_tests() == asked {
        assert_ne!(
            holder(store, "edge", edge).await.as_deref(),
            Some("c"),
            "woken on c: {why}"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "c's take never reached a"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Waits until a's load, as c last read it, is too old to count as fresh,
/// a still in c's view, serving.
async fn as_load_grows_old(c: &Node) {
    let old = || {
        c.service
            .peer_seen_for_tests("a")
            .is_some_and(|(_, serving, fresh)| serving && !fresh)
    };
    assert!(
        wait_until(old, Duration::from_secs(2)).await,
        "c never saw a serving with an old load"
    );
}

/// b lets an idle actor go soon ([`left_by_b`]).
fn b_lets_go_soon(id: &str, config: &mut ActorConfig) {
    if id == "b" {
        config.mailbox.idle_timeout = Duration::from_millis(200);
    }
}

/// Wakes `edge` on b and waits until b, idle, released it: the edge exists
/// and nobody holds it. No move of it was asked for: the request of one
/// stands until the move ends, and whichever node holds the edge meanwhile
/// acts on it, whatever that node thinks of the target's load.
async fn left_by_b(store: &Arc<dyn ObjectStore>, b: &Node, edge: &str) {
    asked_on(b, "b", edge).await;
    eventually("b released the edge", async || {
        holder(store, "edge", edge).await.is_none()
    })
    .await;
}

/// Opens a socket through c to `edge`, which nobody holds and nobody asked
/// to move ([`left_by_b`]): c wakes the edge itself, and a, whose takes are
/// held, gets no take call from it, not even one that fails.
async fn c_wakes_it_unasked(store: &Arc<dyn ObjectStore>, a: &Node, c: &Node, edge: &str) {
    a.service.hold_takes_for_tests(true);
    let (asked, failed) = (a.service.takes_held_for_tests(), metric(HOME_FAILED));
    socket_through(c, edge).await.unwrap().unwrap();
    assert_eq!(holder(store, "edge", edge).await.as_deref(), Some("c"));
    assert_eq!(
        (a.service.takes_held_for_tests(), metric(HOME_FAILED)),
        (asked, failed),
        "c asked a"
    );
    a.service.hold_takes_for_tests(false);
}

/// A home whose last heartbeat, still live, is older than its load counts
/// as fresh is asked all the same to take an edge nobody holds (ADR 0040,
/// section 14, amendment of 2026-12-23). b moves the edge home to a, whose
/// takes are held; c, which cannot read a's heartbeat for a while, gets a
/// socket for it in that gap. It asks a: the edge ends there and c writes
/// no ownership record. Before, a's old load read as no room: c woke the
/// edge, and b's move ended `taken_elsewhere`.
#[tokio::test(flavor = "multi_thread")]
async fn a_home_whose_load_is_old_is_still_asked_in_a_moves_gap() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, watched) = three_live_past_their_load(&store, &dirs).await;
    let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
    let edge = edge_on("a", &[]);
    asked_on(b, "b", &edge).await;
    open_a_moves_gap(&store, a, &edge).await;

    *watched.fail_gets_of.lock().unwrap() = Some("nodes/a".to_owned());
    as_load_grows_old(c).await;
    let c_wrote = watched.owner_puts.load(Ordering::SeqCst);
    let asked = a.service.takes_held_for_tests();
    let socket = socket_through(c, &edge);
    c_asks_a(&store, a, &edge, asked, "a's load is old, a is live").await;
    *watched.fail_gets_of.lock().unwrap() = None;
    a.service.hold_takes_for_tests(false);
    socket.await.unwrap().unwrap();
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("a"));
    assert_eq!(
        watched.owner_puts.load(Ordering::SeqCst),
        c_wrote,
        "c wrote an ownership record"
    );
    drop(nodes);
}

/// A node that refuses a relayed upgrade because the record names another
/// owner is not suspected for it (ADR 0040, section 14, amendment of
/// 2026-12-23), as it is not for a request. c moves an edge home to a, and
/// b takes it in the gap; a socket through c follows the move to a, which
/// answers `503`. Then a socket for another edge, in the gap of its move
/// from b to a, reaches c, which still asks a to take it. Before, c
/// suspected a and woke that edge itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_home_that_saw_another_owner_is_not_suspected_by_a_relayed_upgrade() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, watched) = three_live_past_their_load(&store, &dirs).await;
    let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
    let next = edge_on("a", &[]);
    let edge = edge_on("a", &[&next]);
    asked_on(b, "b", &next).await;
    asked_on(c, "c", &edge).await;
    open_a_moves_gap(&store, a, &next).await;
    open_a_moves_gap(&store, a, &edge).await;
    // The move's request still stands, and b, the edge's holder now, acts
    // on it: held before it releases the edge.
    b.service.hold_move_jobs_for_tests(true);
    asked_on(b, "b", &edge).await;

    let refused = socket_through(c, &edge).await.unwrap();
    let Err(tokio_tungstenite::tungstenite::Error::Http(answer)) = refused else {
        panic!("not refused by a, which reads b as the owner: {refused:?}");
    };
    assert_eq!(answer.status().as_u16(), 503);
    assert!(
        !answer.headers().contains_key("x-wasmkeep-owner-seen"),
        "the nodes' mark reached the client: {answer:?}"
    );

    let c_wrote = watched.owner_puts.load(Ordering::SeqCst);
    let asked = a.service.takes_held_for_tests();
    let socket = socket_through(c, &next);
    c_asks_a(&store, a, &next, asked, "it suspects a, which answered").await;
    a.service.hold_takes_for_tests(false);
    socket.await.unwrap().unwrap();
    assert_eq!(holder(&store, "edge", &next).await.as_deref(), Some("a"));
    assert_eq!(
        watched.owner_puts.load(Ordering::SeqCst),
        c_wrote,
        "c wrote an ownership record"
    );
    b.service.hold_move_jobs_for_tests(false);
    drop(nodes);
}

/// An old load line that shows no room is no reason to ask: the home was
/// full when it was last read (ADR 0040, section 14, amendment of
/// 2026-12-23). c wakes the edge itself, as from a fresh one.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_home_is_not_asked_from_an_old_load() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, of_a, of_c) = three_live_past_their_load_with(&store, &dirs, b_lets_go_soon).await;
    let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
    let edge = edge_on("a", &[]);
    left_by_b(&store, b, &edge).await;
    *of_a.frozen_node_load.lock().unwrap() = Some(
        "load actors=128 sockets=0 events_per_min=- front_per_min=- actor_room=0 \
         socket_room=50000"
            .to_owned(),
    );
    let full = || c.service.last_load_has_room_for_tests("a") == Some(false);
    assert!(
        wait_until(full, Duration::from_secs(10)).await,
        "c never read a full"
    );
    *of_c.fail_gets_of.lock().unwrap() = Some("nodes/a".to_owned());
    as_load_grows_old(c).await;
    c_wakes_it_unasked(&store, a, c, &edge).await;
    drop(nodes);
}

/// A home past its heartbeat's horizon, which may be dead, is not asked,
/// though c still shows it with a load that had room: no read of any
/// heartbeat and no listing lands on c, so its view is not refreshed (ADR
/// 0040, section 14, amendment of 2026-12-23). c wakes the edge itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_home_past_its_horizon_in_a_view_not_refreshed_is_not_asked() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, of_c) = three_live_past_their_load_with(&store, &dirs, b_lets_go_soon).await;
    let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
    let edge = edge_on("a", &[]);
    left_by_b(&store, b, &edge).await;
    of_c.fail_node_list.store(true, Ordering::SeqCst);
    of_c.fail_node_gets.store(true, Ordering::SeqCst);
    assert!(
        wait_until(|| !c.service.reaches_node("a"), Duration::from_secs(10)).await,
        "a's heartbeat never expired on c"
    );
    assert_eq!(
        (
            c.service
                .peer_seen_for_tests("a")
                .map(|(_, serving, fresh)| (serving, fresh)),
            c.service.last_load_has_room_for_tests("a")
        ),
        (Some((true, false)), Some(true)),
        "c's view of a: serving, its load fresh; with room"
    );
    c_wakes_it_unasked(&store, a, c, &edge).await;
    drop(nodes);
}

/// A move's target is judged by its heartbeat's own horizon, not only by
/// the mover's view, which keeps a silent node while no read lands (ADR
/// 0017, amendment of 2026-12-23). An operator asks for an edge held on c to
/// move to a while c, in whose view a still serves, has read no heartbeat of
/// a's within its horizon: c keeps the edge, which takes sockets, and a gets
/// no take call. Once c reads a again, the standing request is done. Before,
/// c refused the edge's sockets and released it to a node perhaps dead.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_waits_for_a_target_past_its_horizon() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, of_c) = three_live_past_their_load(&store, &dirs).await;
    let (a, c) = (&nodes[0], &nodes[2]);
    let edge = edge_on("a", &[]);
    asked_on(c, "c", &edge).await;
    of_c.fail_node_list.store(true, Ordering::SeqCst);
    of_c.fail_node_gets.store(true, Ordering::SeqCst);
    assert!(
        wait_until(|| !c.service.reaches_node("a"), Duration::from_secs(10)).await,
        "a's heartbeat never expired on c"
    );
    assert!(
        c.service
            .peer_seen_for_tests("a")
            .is_some_and(|(_, serving, _)| serving),
        "a left c's view"
    );
    // A move c started would stay marked: its job is held.
    c.service.hold_move_jobs_for_tests(true);
    a.service.hold_takes_for_tests(true);
    let asked = a.service.takes_held_for_tests();
    request_move_of(&store, "edge", &edge, "a").await;
    let moving = || c.service.marked_closing_for_tests("edge", &edge);
    let passes = c.service.rebalance_passes_holding();
    let looked = || moving() || c.service.rebalance_passes_holding() >= passes + 15;
    assert!(
        wait_until(looked, Duration::from_secs(20)).await,
        "c made no pass"
    );
    assert!(!moving(), "c moves the edge to a node it may have lost");
    socket_through(c, &edge).await.unwrap().unwrap();
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("c"));
    assert_eq!(a.service.takes_held_for_tests(), asked, "c asked a");

    c.service.hold_move_jobs_for_tests(false);
    a.service.hold_takes_for_tests(false);
    of_c.fail_node_list.store(false, Ordering::SeqCst);
    of_c.fail_node_gets.store(false, Ordering::SeqCst);
    eventually("c moved the edge once it read a again", async || {
        holder(&store, "edge", &edge).await.as_deref() == Some("a")
    })
    .await;
    drop(nodes);
}

/// A move request is read again before it is acted on (ADR 0017, amendment
/// of 2026-12-24). An operator moves an edge from c to b, then on to a. a
/// listed the first request, and no listing lands on it since: it still has
/// that request when the edge arrives, reads that it ended and forgets it.
/// The edge stays on a. Before, a moved it back to b, where it stayed: the
/// later request was done and deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_ended_does_not_take_the_actor_back() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, of_a, _) = three_live_past_their_load(&store, &dirs).await;
    let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
    let edge = edge_on("a", &[]);
    asked_on(c, "c", &edge).await;
    // b's take waits, so the first request stands until a listed it.
    b.service.hold_takes_for_tests(true);
    let first = request_move_of(&store, "edge", &edge, "b").await;
    let listed = || a.service.moves_listed_for_tests() == ["b"];
    assert!(
        wait_until(listed, Duration::from_secs(10)).await,
        "a never listed the first request"
    );
    // No listing of the requests lands on a from now on, the one it makes
    // every 20 periods included.
    *of_a.delay_lists_of.lock().unwrap() = Some(("/moves".to_owned(), Duration::from_secs(600)));
    b.service.hold_takes_for_tests(false);
    eventually("the first move ended", async || {
        store.head(&first).await.is_err()
            && holder(&store, "edge", &edge).await.as_deref() == Some("b")
    })
    .await;
    assert!(listed(), "a no longer has the first request");
    let second = request_move_of(&store, "edge", &edge, "a").await;
    eventually("the second move ended", async || {
        store.head(&second).await.is_err()
    })
    .await;
    // Only the read of its key makes a forget it.
    eventually("a acted on the first request, or forgot it", async || {
        a.service.moves_listed_for_tests().is_empty()
            || holder(&store, "edge", &edge).await.as_deref() != Some("a")
    })
    .await;
    // And a pass later the edge is still there.
    let passes = a.service.rebalance_passes_holding();
    eventually("a made its passes, or lost the edge", async || {
        a.service.rebalance_passes_holding() >= passes + 2
            || holder(&store, "edge", &edge).await.as_deref() != Some("a")
    })
    .await;
    assert_eq!(holder(&store, "edge", &edge).await.as_deref(), Some("a"));
    drop(nodes);
}

/// A node that got an event from another node never refuses it on the word
/// of a hint (ADR 0040, amendments of 2026-11-22 and 2026-12-23). c moves
/// an edge home to a, which still remembers c as its owner: beside the
/// mailboxes, or in the edge's own state, whose mailbox is kept from going.
/// A socket, or a request, that follows the move to a finds the record read
/// again, naming nobody, and runs there. Before, the socket was refused
/// from either hint, and the request from the state's.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_that_follows_a_move_is_not_refused_from_a_stale_hint() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, of_a, _) = three_live_past_their_load(&store, &dirs).await;
    let (a, c) = (&nodes[0], &nodes[2]);
    let mut edges: Vec<String> = Vec::new();
    for (socket, in_state) in [(true, false), (true, true), (false, false), (false, true)] {
        let case = format!("socket: {socket}, hint in the state: {in_state}");
        let skip: Vec<&str> = edges.iter().map(String::as_str).collect();
        let edge = edge_on("a", &skip);
        asked_on(c, "c", &edge).await;
        open_a_moves_gap(&store, a, &edge).await;
        let kept = a
            .service
            .hint_owner_for_tests("edge", &edge, "c", in_state)
            .await;
        assert_eq!(kept.is_some(), in_state, "{case}: no mailbox to keep");
        let reads = of_a.lease_gets.load(Ordering::SeqCst);
        if socket {
            let opened = socket_through(c, &edge).await.unwrap();
            assert!(opened.is_ok(), "{case}: {opened:?}");
        } else {
            asked_on(c, "a", &edge).await;
        }
        assert!(
            of_a.lease_gets.load(Ordering::SeqCst) > reads,
            "{case}: a did not read the record"
        );
        assert_eq!(
            holder(&store, "edge", &edge).await.as_deref(),
            Some("a"),
            "{case}"
        );
        drop(kept);
        a.service.hold_takes_for_tests(false);
        edges.push(edge);
    }
    drop(nodes);
}

/// A doubt about a node (a suspicion, a target backed off after a failed
/// take) concerns the instance that failed (ADR 0040, section 14,
/// amendment of 2026-12-05). c doubts a, the home of two edges held on b.
/// While a runs the same instance, a socket through c in the gap of a
/// move home finds the home not askable and wakes the edge on c at once
/// (a wake-up is never refused). Once a restarted and c reads its new
/// instance serving, a socket through c in the same gap, with no take
/// under way, asks a to take the edge: c writes no ownership record and
/// the edge ends on a. Before, the doubt outlived the restart and the
/// socket woke the edge on c.
#[tokio::test(flavor = "multi_thread")]
async fn a_doubt_about_a_home_ends_when_it_restarts_as_another_instance() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let watched = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    ));
    let seen_by_c: Arc<dyn ObjectStore> = Arc::clone(&watched) as Arc<dyn ObjectStore>;
    let adjust = |config: &mut ActorConfig| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.rebalance_settings = Some(nothing_moves(cluster.heartbeat));
    };
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(&dirs) {
        let seen = if id == "c" { &seen_by_c } else { &store };
        nodes.push(room_node(id, dir.path(), seen, adjust).await);
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let control = edge_on("a", &[]);
    let edge = edge_on("a", &[&control]);
    for e in [&control, &edge] {
        let r = send_reachable(
            nodes[1].addr,
            "POST",
            &format!("/actor/edge/{e}/durable"),
            "",
        )
        .await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("b")),
            "{}",
            r.body
        );
    }
    let instance_before = nodes[2].service.peer_seen_for_tests("a").unwrap().0;
    assert!(instance_before.is_some(), "c reads no instance for a");
    nodes[2].service.doubt_for_tests("a");

    // The same instance: the socket through c wakes the edge there.
    nodes[0].service.hold_takes_for_tests(true);
    let control_move = request_move_of(&store, "edge", &control, "a").await;
    assert!(
        wait_until(
            || nodes[0].service.takes_held_for_tests() >= 1,
            Duration::from_secs(15)
        )
        .await,
        "b's take of the control edge never reached a"
    );
    let c_addr = nodes[2].addr;
    let url = move |name: &str| format!("ws://{c_addr}/actor/edge/{name}");
    let socket = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(url(&control)),
    )
    .await;
    assert!(matches!(socket, Ok(Ok(_))), "{socket:?}");
    assert_eq!(
        holder(&store, "edge", &control).await.as_deref(),
        Some("c"),
        "the control edge was not woken on c, which doubts a"
    );
    assert_eq!(
        nodes[0].service.takes_held_for_tests(),
        1,
        "c asked a, which it doubts"
    );
    drop(socket);
    nodes[0].service.hold_takes_for_tests(false);
    // b's move of the control edge ends (c holds it) before a drains.
    // Otherwise a draining a refuses the held take, b keeps the request,
    // and c, the control edge's holder, acts on it once a restarted: its
    // take lands in the gap below in place of b's (issue #742).
    {
        use object_store::ObjectStoreExt as _;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while store.head(&control_move).await.is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "b's move of the control edge never ended: on {:?}",
                holder(&store, "edge", &control).await
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    assert_eq!(
        holder(&store, "edge", &control).await.as_deref(),
        Some("c"),
        "the control edge left c"
    );

    // a restarts: another instance, which c reads serving with its load.
    drain(&store, "a").await;
    wait_drain_line(&store, "a", "drained").await;
    stop_listening(nodes.remove(0)).await;
    undrain(&store, "a").await;
    let a = room_node("a", dirs[0].path(), &store, adjust).await;
    wait_drain_line(&store, "a", "serving").await;
    let c = &nodes[1];
    assert!(
        wait_until(
            || c.service
                .peer_seen_for_tests("a")
                .is_some_and(|(instance, serving, load)| {
                    instance.is_some() && instance != instance_before && serving && load
                }),
            Duration::from_secs(20)
        )
        .await,
        "c never read a's new instance serving with a load line"
    );

    // The gap of the move home, and one socket through c, no take under
    // way: c asks a.
    a.service.hold_takes_for_tests(true);
    request_move_of(&store, "edge", &edge, "a").await;
    assert!(
        wait_until(
            || a.service.takes_held_for_tests() >= 1,
            Duration::from_secs(15)
        )
        .await,
        "b's take never reached a"
    );
    assert_eq!(
        holder(&store, "edge", &edge).await,
        None,
        "not released by b"
    );
    let c_wrote = watched.owner_puts.load(Ordering::SeqCst);
    let open = {
        let url = url(&edge);
        tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_secs(20),
                tokio_tungstenite::connect_async(url),
            )
            .await
            .map(|r| r.map(|(socket, _)| socket))
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while a.service.takes_held_for_tests() < 2 {
        assert_ne!(
            holder(&store, "edge", &edge).await.as_deref(),
            Some("c"),
            "woken on c, whose doubt about a outlived a's restart"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "c's cold take never reached a"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    a.service.hold_takes_for_tests(false);
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let at = holder(&store, "edge", &edge).await;
        if at.as_deref() == Some("a") {
            break;
        }
        assert_ne!(at.as_deref(), Some("c"), "taken by c in the move's gap");
        assert!(
            std::time::Instant::now() < deadline,
            "not moved to a: on {at:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let socket = open.await.unwrap();
    assert!(
        matches!(socket, Ok(Ok(_))),
        "the socket through c did not connect: {socket:?}"
    );
    assert_eq!(
        watched.owner_puts.load(Ordering::SeqCst),
        c_wrote,
        "woken on c in the move's gap: c wrote an ownership record"
    );
    drop((a, nodes));
}
