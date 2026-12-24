//! A socket whose upgrade found its actor on the node, and that opens there
//! only after the actor left (ADR 0040, section 14, amendment of
//! 2026-12-23): refused before its `101` as any socket of a moving actor,
//! `503` with `Retry-After: 1`, whatever took the actor away.

use super::*;
use tokio_tungstenite::tungstenite;

/// What a client of such a socket gets.
const RECONNECT: &str = "503, retry after 1: actor moving; reconnect";

/// Opens a socket to `edge` through `node` in a task of its own, and says
/// what its client sees: the refusal, or, once it is open, its close.
fn client_through(node: &Node, edge: &str) -> tokio::task::JoinHandle<String> {
    use futures_util::StreamExt as _;
    let url = format!("ws://{}/actor/edge/{edge}", node.addr);
    tokio::spawn(async move {
        let seen = async {
            let mut ws = match tokio_tungstenite::connect_async(url).await {
                Ok((ws, _)) => ws,
                Err(tungstenite::Error::Http(answer)) => {
                    let after = answer.headers().get("retry-after");
                    let body = answer.body().clone().unwrap_or_default();
                    return format!(
                        "{}, retry after {}: {}",
                        answer.status().as_u16(),
                        after.map_or("-", |v| v.to_str().unwrap()),
                        String::from_utf8_lossy(&body).trim()
                    );
                }
                Err(e) => return format!("failed: {e}"),
            };
            loop {
                match ws.next().await {
                    Some(Ok(tungstenite::Message::Close(Some(f)))) => {
                        return format!("101, then closed {}: {}", u16::from(f.code), f.reason);
                    }
                    Some(Ok(_)) => {}
                    other => return format!("101, then {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(30), seen)
            .await
            .unwrap_or_else(|_| "nothing in 30 s".to_owned())
    })
}

/// Three nodes on which nothing moves by itself, whose leases last through a
/// test machine that stops for seconds. With the second the other tests' leases
/// last, a node that took an actor lets it go again after such a pause, and a
/// test that looks at the record now and then never sees that it had it.
async fn three_that_keep_their_leases(
    store: &Arc<dyn ObjectStore>,
    dirs: &[tempfile::TempDir],
) -> Vec<Node> {
    // Together: each waits at its start for as long as a lease lasts.
    let start = |(id, dir): (&'static str, &tempfile::TempDir)| {
        let (store, dir) = (Arc::clone(store), dir.path().to_owned());
        async move {
            room_node(id, &dir, &store, |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.lease = LeaseConfig::new(6_000, 200, 200, 100).unwrap();
                cluster.rebalance_settings = Some(nothing_moves(cluster.heartbeat));
            })
            .await
        }
    };
    let nodes = ["a", "b", "c"].into_iter().zip(dirs).map(start);
    let nodes = futures_util::future::join_all(nodes).await;
    for id in ["a", "b", "c"] {
        wait_drain_line(store, id, "serving").await;
    }
    settle().await;
    nodes
}

/// Two edges held on b, and a client of each whose socket waits on b, past
/// the check that b owns the edge: one opened on b, one relayed by c.
async fn two_wait_on_b(
    b: &Node,
    c: &Node,
    edges: &[String; 2],
) -> [tokio::task::JoinHandle<String>; 2] {
    for edge in edges {
        asked_on(b, "b", edge).await;
    }
    b.service.hold_opens_for_tests(true);
    let clients = [client_through(b, &edges[0]), client_through(c, &edges[1])];
    assert!(
        wait_until(
            || b.service.opens_held_for_tests() >= 2,
            Duration::from_secs(15)
        )
        .await,
        "the sockets never reached b's open"
    );
    clients
}

/// Lets the sockets waiting on b go on: each client is told to reconnect.
async fn both_are_told_to_reconnect(b: &Node, clients: [tokio::task::JoinHandle<String>; 2]) {
    b.service.hold_opens_for_tests(false);
    let [here, relayed] = clients;
    assert_eq!(
        [here.await.unwrap(), relayed.await.unwrap()],
        [RECONNECT, RECONNECT],
        "[opened on b, relayed by c]"
    );
}

/// The same clients, reconnecting where they first came, are served, by a
/// node that is not b.
async fn both_reconnect(store: &Arc<dyn ObjectStore>, b: &Node, c: &Node, edges: &[String; 2]) {
    for (node, edge) in [b, c].into_iter().zip(edges) {
        eventually("the client reconnected", async || {
            socket_through(node, edge).await.unwrap().is_ok()
        })
        .await;
        let at = holder(store, "edge", edge).await;
        assert!(at.is_some() && at.as_deref() != Some("b"), "on {at:?}");
    }
}

/// Two edges whose home is a.
fn homed_on_a() -> [String; 2] {
    let first = edge_on("a", &[]);
    let second = edge_on("a", &[&first]);
    [first, second]
}

/// Whether neither edge's record names b.
async fn both_left_b(store: &Arc<dyn ObjectStore>, edges: &[String; 2]) -> bool {
    holder(store, "edge", &edges[0]).await.as_deref() != Some("b")
        && holder(store, "edge", &edges[1]).await.as_deref() != Some("b")
}

/// An operator's move, before its target took the edge and after.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_that_opens_after_a_move_released_its_actor_is_told_to_reconnect() {
    for in_gap in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes = three_that_keep_their_leases(&store, &dirs).await;
        let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
        let edges = homed_on_a();
        let clients = two_wait_on_b(b, c, &edges).await;
        if in_gap {
            for edge in &edges {
                open_a_moves_gap(&store, a, edge).await;
            }
        } else {
            for edge in &edges {
                request_move_of(&store, "edge", edge, "a").await;
            }
            eventually("a took both edges", async || {
                holder(&store, "edge", &edges[0]).await.as_deref() == Some("a")
                    && holder(&store, "edge", &edges[1]).await.as_deref() == Some("a")
            })
            .await;
        }
        both_are_told_to_reconnect(b, clients).await;
        a.service.hold_takes_for_tests(false);
        both_reconnect(&store, b, c, &edges).await;
        drop(nodes);
    }
}

/// A drain's hand-over.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_that_opens_after_a_drain_released_its_actor_is_told_to_reconnect() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = three_that_keep_their_leases(&store, &dirs).await;
    let (b, c) = (&nodes[1], &nodes[2]);
    let edges = homed_on_a();
    let clients = two_wait_on_b(b, c, &edges).await;
    drain(&store, "b").await;
    eventually("b released both edges", async || {
        both_left_b(&store, &edges).await
    })
    .await;
    both_are_told_to_reconnect(b, clients).await;
    both_reconnect(&store, b, c, &edges).await;
    drop(nodes);
}

/// The rebalance, once the edges' home joins.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_that_opens_after_a_rebalance_moved_its_actor_is_told_to_reconnect() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let b = room_node("b", dirs[1].path(), &store, |_| {}).await;
    let c = room_node("c", dirs[2].path(), &store, |_| {}).await;
    for id in ["b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    // At home on b until a joins.
    let mut names = (1..)
        .map(|k| format!("lobby.e{k}"))
        .filter(|e| choice(e, &["a", "b", "c"]) == "a" && choice(e, &["b", "c"]) == "b");
    let edges = [names.next().unwrap(), names.next().unwrap()];
    let clients = two_wait_on_b(&b, &c, &edges).await;
    let a = room_node("a", dirs[0].path(), &store, |_| {}).await;
    eventually("the edges moved home to a", async || {
        holder(&store, "edge", &edges[0]).await.as_deref() == Some("a")
            && holder(&store, "edge", &edges[1]).await.as_deref() == Some("a")
    })
    .await;
    both_are_told_to_reconnect(&b, clients).await;
    both_reconnect(&store, &b, &c, &edges).await;
    drop((a, b, c));
}

/// The node that relayed such a socket along a move does not take its
/// target, from which the actor moved on, for a failed one.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_its_actor_moved_on_from_is_not_suspected_by_a_relayed_upgrade() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = three_that_keep_their_leases(&store, &dirs).await;
    let (b, c) = (&nodes[1], &nodes[2]);
    let edge = edge_on("a", &[]);
    asked_on(c, "c", &edge).await;
    // In the gap of a move from c to b, a socket through c follows it to b.
    b.service.hold_opens_for_tests(true);
    b.service.hold_takes_for_tests(true);
    request_move_of(&store, "edge", &edge, "b").await;
    assert!(
        wait_until(
            || b.service.takes_held_for_tests() >= 1,
            Duration::from_secs(15)
        )
        .await,
        "the move's take never reached b"
    );
    let client = client_through(c, &edge);
    assert!(
        wait_until(
            || b.service.opens_held_for_tests() >= 1,
            Duration::from_secs(8)
        )
        .await,
        "the socket did not follow the move to b"
    );
    b.service.hold_takes_for_tests(false);
    request_move_of(&store, "edge", &edge, "a").await;
    eventually("b moved the edge on to a", async || {
        holder(&store, "edge", &edge).await.as_deref() == Some("a")
    })
    .await;
    assert_eq!(c.service.doubts_for_tests("b"), (false, false));
    b.service.hold_opens_for_tests(false);
    assert_eq!(client.await.unwrap(), RECONNECT);
    assert_eq!(
        c.service.doubts_for_tests("b"),
        (false, false),
        "c doubts b, which answered"
    );
    drop(nodes);
}

/// The node's lease lapses between the two checks (its bucket stops
/// answering), and the second finds nobody can say who owns the actor: `503`
/// as the first check answers, not a socket closed for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_that_opens_after_its_nodes_lease_lapsed_is_told_to_retry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let down = Arc::new(AtomicBool::new(false));
    let seen: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&store), Arc::clone(&down)));
    let node = room_node("b", dir.path(), &seen, |_| {}).await;
    wait_drain_line(&store, "b", "serving").await;
    asked_on(&node, "b", "lobby.e1").await;
    node.service.hold_opens_for_tests(true);
    let client = client_through(&node, "lobby.e1");
    assert!(
        wait_until(
            || node.service.opens_held_for_tests() >= 1,
            Duration::from_secs(15)
        )
        .await,
        "the socket never reached its open"
    );
    down.store(true, Ordering::SeqCst);
    eventually("the lease lapsed", async || {
        let r = send(node.addr, "GET", "/actor/edge/lobby.e1/fired", "").await;
        r.status == 503
    })
    .await;
    node.service.hold_opens_for_tests(false);
    assert_eq!(
        client.await.unwrap(),
        "503, retry after 1: actor unavailable"
    );
    down.store(false, Ordering::SeqCst);
    eventually("the client reconnected", async || {
        socket_through(&node, "lobby.e1").await.unwrap().is_ok()
    })
    .await;
    drop(node);
}

/// A node's lease runs out while it holds an idle actor: nobody holds it then,
/// and no event looks at it. A move asked for it meanwhile, or after, is
/// carried out all the same, by its target.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_of_an_actor_whose_nodes_lease_ran_out_is_carried_out() {
    leases_run_out();
    let asked = async |while_cut: bool| {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let down = Arc::new(AtomicBool::new(false));
        let cut: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&store), Arc::clone(&down)));
        let still = |config: &mut ActorConfig| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.rebalance_settings = Some(nothing_moves(cluster.heartbeat));
        };
        let a = room_node("a", dirs[0].path(), &cut, still).await;
        let b = room_node("b", dirs[1].path(), &store, |config| {
            still(config);
            // It keeps the actor once it has it.
            let cluster = config.cluster.as_mut().unwrap();
            cluster.lease = LeaseConfig::new(6_000, 200, 200, 100).unwrap();
        })
        .await;
        for id in ["a", "b"] {
            wait_drain_line(&store, id, "serving").await;
        }
        settle().await;
        let edge = edge_on("a", &[]);
        asked_on(&a, "a", &edge).await;
        down.store(true, Ordering::SeqCst);
        // Its lease lasts 0.8 s from its last write.
        tokio::time::sleep(Duration::from_secs(1)).await;
        if while_cut {
            request_move_of(&store, "edge", &edge, "b").await;
        }
        down.store(false, Ordering::SeqCst);
        if !while_cut {
            request_move_of(&store, "edge", &edge, "b").await;
        }
        eventually("b took the actor", async || {
            holder(&store, "edge", &edge).await.as_deref() == Some("b")
        })
        .await;
        drop((a, b));
    };
    tokio::join!(asked(false), asked(true));
}
