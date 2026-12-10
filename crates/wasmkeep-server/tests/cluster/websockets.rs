//! WebSocket upgrades reach the owner whichever node the client connects to.

use super::*;

/// The WebSocket upgrade's ownership probe acquires and restores an actor
/// with no instance started. A client that hangs up while the probe runs
/// leaves it so, and the committed alarm must still be armed here: it used
/// to wait for the sweep (review). Node a sets the alarm and dies without
/// handing it over; once a is fenced, an upgrade to b is abandoned while
/// its probe is held at the ownership read, and the alarm fires on b with
/// no socket opened, no other request to the actor, and the sweep an hour
/// away.
///
/// The cancellation is synchronized, not raced: the test used to drop each
/// connection right after writing it and retry every 200 ms until b held
/// the actor, then required that before the alarm's time. A connection
/// closed that early often never reaches the upgrade handler at all, and
/// under load the retries ate the margin before the alarm.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_upgrade_that_takes_an_actor_arms_its_alarm() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let seen_by_b = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let b_store: Arc<dyn ObjectStore> = seen_by_b.clone();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let wall = Duration::from_secs(30);
    // Beyond nextest's whole-test timeout: the sweep cannot rescue a missing arm.
    let slow_sweep = |c: &mut ActorConfig| {
        c.cluster.as_mut().unwrap().alarm_sweep = Duration::from_secs(3_600);
    };
    let wasm = test_actor_wasm();
    let a = node_configured(
        "a",
        da.path(),
        &seen_by_a,
        idle,
        &["t"],
        wasm,
        wall,
        "",
        slow_sweep,
    )
    .await;
    let b = node_configured(
        "b",
        db.path(),
        &b_store,
        idle,
        &["t"],
        wasm,
        wall,
        "",
        slow_sweep,
    )
    .await;
    settle().await;
    let due = now_ms() + 6_000;
    let r = send(a.addr, "POST", &format!("/actor/t/al/alarm?at={due}"), "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    settle().await;
    // Killed: nothing more reaches the bucket, then it serves nothing.
    down.store(true, Ordering::SeqCst);
    stop_listening(a).await;
    // b fences a once a's lease is stale (about 2 s with these timings).
    let started = std::time::Instant::now();
    loop {
        let body = shared
            .get(&object_store::path::Path::from("nodes/a"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        if String::from_utf8_lossy(&body)
            .lines()
            .nth(1)
            .is_some_and(|l| l.starts_with("fenced"))
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a was never fenced"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // ttl plus grace after a's last write: the record is free for b.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(
        !index_entries_for(&shared, "al").await.is_empty(),
        "a must leave its committed alarm pending"
    );
    // The cold routing hint reads the owner first; the second read belongs
    // to the mailbox's ownership probe. Keep that job blocked while Hyper
    // observes the disconnect and drops the request waiting for its answer.
    // The upgrade is served on a connection of its own, as b's listener
    // does, so the test sees Hyper end it before the probe goes on.
    let (release, released) = oneshot::channel();
    *seen_by_b.lease_get_release.lock().unwrap() = Some(released);
    let reads = seen_by_b.lease_gets.load(Ordering::SeqCst);
    seen_by_b
        .hold_lease_get_at
        .store(reads + 2, Ordering::SeqCst);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = b.service.clone();
    let connection = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        hyper::server::conn::http1::Builder::new()
            .serve_connection(
                hyper_util::rt::TokioIo::new(stream),
                hyper::service::service_fn(move |req| {
                    let service = service.clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(service.upgrade("t", "al", req).await)
                    }
                }),
            )
            .with_upgrades()
            .await
    });
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            b"GET /actor/t/al HTTP/1.1\r\nHost: t\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !seen_by_b.lease_held.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the upgrade never reached the ownership probe");
    drop(stream);
    let _ = tokio::time::timeout(Duration::from_secs(10), connection)
        .await
        .expect("Hyper did not cancel the abandoned request")
        .unwrap();
    release.send(()).unwrap();
    let released = now_ms();

    // Only bucket observations until delivery is committed: even GET /fired
    // could instantiate the actor and arm an otherwise forgotten alarm.
    // The alarm may already be due on a loaded machine; the probe must arm
    // it either way. The sweep is an hour away, so only the probe's arm can
    // deliver it, and on time: from its time, or from the release if that
    // came later, as the old test asked from the alarm's time.
    wait_unindexed(&shared, "al", Duration::from_secs(15)).await;
    let late = now_ms().saturating_sub(due.max(released));
    assert!(
        late < 800,
        "the alarm was delivered {late} ms late: armed late, or not by the probe"
    );
    assert_eq!(lease_holder(&shared, "al").await.as_deref(), Some("b"));
    let r = send(b.addr, "GET", "/actor/t/al/fired", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "1"),
        "the abandoned probe did not deliver the alarm"
    );
    let r = send(b.addr, "GET", "/actor/t/al/opened", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "none"),
        "no socket event may arm the alarm"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn websockets_reach_the_room_whichever_node_they_connect_to() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &store, idle, "chat", chat_wasm()).await;
    let b = node_with("b", db.path(), &store, idle, "chat", chat_wasm()).await;
    settle().await;

    async fn next(
        ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
    ) -> String {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => return t.to_string(),
                Ok(Some(Ok(Message::Close(f)))) => panic!("closed: {f:?}"),
                Ok(Some(Ok(_))) => {}
                other => panic!("no message: {other:?}"),
            }
        }
    }

    // alice connects to a, which takes the room; bob connects to b, which
    // relays his socket to a. Both are in the same room.
    let (mut alice, _) = connect_async(format!("ws://{}/actor/chat/lobby", a.addr))
        .await
        .unwrap();
    assert_eq!(next(&mut alice).await, "* someone joined #lobby (1 online)");
    let (mut bob, _) = connect_async(format!("ws://{}/actor/chat/lobby", b.addr))
        .await
        .unwrap();
    assert_eq!(next(&mut alice).await, "* someone joined #lobby (2 online)");
    assert_eq!(next(&mut bob).await, "* someone joined #lobby (2 online)");

    bob.send(Message::text("bob: hi from b")).await.unwrap();
    assert_eq!(next(&mut alice).await, "bob: hi from b");
    assert_eq!(next(&mut bob).await, "bob: hi from b");
    alice.send(Message::text("alice: hi from a")).await.unwrap();
    assert_eq!(next(&mut bob).await, "alice: hi from a");
}

#[tokio::test(flavor = "multi_thread")]
async fn awkward_names_reach_their_room_from_any_node() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &store, idle, "chat", chat_wasm()).await;
    let b = node_with("b", db.path(), &store, idle, "chat", chat_wasm()).await;
    settle().await;
    for name in awkward_names() {
        let enc = url_encode(&name);
        let (mut on_a, _) = connect_async(format!("ws://{}/actor/chat/{enc}", a.addr))
            .await
            .unwrap_or_else(|e| panic!("{name:?}: {e}"));
        let (mut on_b, _) = connect_async(format!("ws://{}/actor/chat/{enc}", b.addr))
            .await
            .unwrap_or_else(|e| panic!("{name:?}: {e}"));
        on_b.send(Message::text("hi")).await.unwrap();
        // a's client sees joins, then the message relayed from b.
        let mut seen = Vec::new();
        while !seen.iter().any(|t: &String| t == "hi") {
            match tokio::time::timeout(Duration::from_secs(5), on_a.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => seen.push(t.to_string()),
                other => panic!("{name:?}: {other:?} after {seen:?}"),
            }
        }
    }
}

pub(super) type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// A chat client of room `lobby` on the node at `addr`, past its join
/// message.
pub(super) async fn join_lobby(addr: SocketAddr) -> Client {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/chat/lobby"))
        .await
        .unwrap();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) if t.contains("joined") => return ws,
            Ok(Some(Ok(_))) => {}
            other => panic!("no join message: {other:?}"),
        }
    }
}

/// The close code and reason `ws` gets within `within`, reading past any
/// message; panics if it gets none. Reads on until the connection ends, so
/// the client's answer to the close goes out, as a browser's does.
pub(super) async fn closed_within(ws: &mut Client, within: Duration) -> (u16, String) {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    let deadline = tokio::time::Instant::now() + within;
    let closed = loop {
        match tokio::time::timeout_at(deadline, ws.next()).await {
            Ok(Some(Ok(Message::Close(Some(f))))) => {
                break (u16::from(f.code), f.reason.to_string());
            }
            Ok(Some(Ok(Message::Close(None)))) => break (1005, String::new()),
            Ok(Some(Ok(_))) => {}
            Ok(other) => panic!("the socket ended without a close frame: {other:?}"),
            Err(_) => panic!("not closed within {within:?}"),
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(_)) = ws.next().await {}
    })
    .await;
    closed
}

/// Whether `ws` stays open, with nothing but messages, for `for_`.
pub(super) async fn stays_open(ws: &mut Client, for_: Duration) {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    let deadline = tokio::time::Instant::now() + for_;
    loop {
        match tokio::time::timeout_at(deadline, ws.next()).await {
            Err(_) => return,
            Ok(Some(Ok(Message::Text(_) | Message::Ping(_) | Message::Pong(_)))) => {}
            other => panic!("closed: {other:?}"),
        }
    }
}

/// The node the ownership record of `chat/<name>` names, if any.
pub(super) async fn chat_holder(store: &Arc<dyn ObjectStore>, name: &str) -> Option<String> {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, &format!("chat/{name}")));
    let body = match store.get(&key).await {
        Ok(r) => String::from_utf8(r.bytes().await.unwrap().to_vec()).unwrap(),
        Err(object_store::Error::NotFound { .. }) => return None,
        Err(e) => panic!("{e}"),
    };
    let node = body.lines().nth(1)?.split(' ').next()?.to_owned();
    (node != "-").then_some(node)
}

/// Room `lobby` hibernated on `a` with its sockets open: no instance
/// left, its record kept naming `a` (ADR 0024, parked).
pub(super) async fn lobby_parked(store: &Arc<dyn ObjectStore>, a: &Node) {
    eventually("the lobby hibernated on a, its record kept", async || {
        a.service.resident() == 0 && chat_holder(store, "lobby").await.as_deref() == Some("a")
    })
    .await;
}

/// The lobby's record made to name nobody behind its node's back, at a
/// higher generation: a fault ADR 0024 does not expect (a parked record
/// that no longer matches), so that another node can take the room while
/// its sockets stay on the first.
async fn release_lobby_behind(store: &Arc<dyn ObjectStore>) {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, "chat/lobby"));
    let body = String::from_utf8(
        store
            .get(&key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let generation: u64 = body.lines().nth(2).unwrap().parse().unwrap();
    let released = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation: generation + 1,
        recorded: None,
    };
    store.put(&key, released.encode().into()).await.unwrap();
}

/// b takes the lobby with a plain request, and holds it.
async fn b_takes_lobby(store: &Arc<dyn ObjectStore>, b: &Node) {
    let r = send_reachable(b.addr, "GET", "/actor/chat/lobby/", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    assert_eq!(chat_holder(store, "lobby").await.as_deref(), Some("b"));
}

/// A room that hibernated with sockets open on a, then taken by b, has
/// sockets on the wrong node. The first one to send finds a no longer
/// owns the room, and every socket of the room on a closes with 1012, not
/// only that one: a client that only listens would otherwise stay
/// connected to a room that no longer broadcasts to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_room_taken_by_another_node_closes_all_its_sockets_on_the_first_message() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wasm = chat_wasm();
    let wall = Duration::from_secs(30);
    // a parks the room soon; b keeps what it takes. The sweep never runs
    // here, so only the first message can close the listener.
    let no_sweep = |c: &mut ActorConfig| {
        c.cluster.as_mut().unwrap().socket_sweep = Duration::from_secs(600);
    };
    let idle = Duration::from_millis(300);
    let a = node_configured(
        "a",
        da.path(),
        &store,
        idle,
        &["chat"],
        wasm,
        wall,
        "",
        no_sweep,
    )
    .await;
    let long = Duration::from_secs(30);
    let b = node_configured(
        "b",
        db.path(),
        &store,
        long,
        &["chat"],
        wasm,
        wall,
        "",
        no_sweep,
    )
    .await;
    settle().await;
    let mut talker = join_lobby(a.addr).await;
    let mut listener = join_lobby(a.addr).await;
    lobby_parked(&store, &a).await;
    release_lobby_behind(&store).await;
    b_takes_lobby(&store, &b).await;
    talker.send(Message::text("anyone?")).await.unwrap();
    assert_eq!(
        closed_within(&mut talker, Duration::from_secs(5)).await.0,
        1012
    );
    assert_eq!(
        closed_within(&mut listener, Duration::from_secs(5)).await.0,
        1012,
        "the listening client stayed on a"
    );
}

/// Serves this test process's metrics, and returns where.
async fn metrics_page() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve_metrics(
        listener,
        None,
        std::future::pending(),
    ));
    addr
}

/// Ownership records the owner sweeps of this process read so far.
async fn sweep_reads(metrics: SocketAddr) -> u64 {
    let (status, page) = get_raw(metrics, "/metrics").await;
    assert_eq!(status, 200);
    page.lines()
        .find_map(|l| l.strip_prefix("wasmkeep_websocket_sweep_reads_total "))
        .unwrap_or_else(|| panic!("no sweep reads in\n{page}"))
        .trim()
        .parse()
        .unwrap()
}

/// A client that only listens never sends a frame, so no event finds its
/// room gone: the owner sweep reads the record of each room with sockets
/// and no hold here, and closes them with 1012 once another node holds
/// it. A parked room (ADR 0024) is read only on one pass in ten, as a
/// safeguard: here its record is released behind a's back, a fault, and
/// b takes the room. A parked room that nobody took keeps its sockets.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_sweep_closes_a_listening_client_of_a_room_taken_elsewhere() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wasm = chat_wasm();
    let wall = Duration::from_secs(30);
    let quick_sweep = |c: &mut ActorConfig| {
        c.cluster.as_mut().unwrap().socket_sweep = Duration::from_millis(200);
    };
    let idle = Duration::from_millis(300);
    let a = node_configured(
        "a",
        da.path(),
        &store,
        idle,
        &["chat"],
        wasm,
        wall,
        "",
        quick_sweep,
    )
    .await;
    let long = Duration::from_secs(30);
    let b = node_with("b", db.path(), &store, long, "chat", wasm).await;
    settle().await;
    let mut listener = join_lobby(a.addr).await;
    lobby_parked(&store, &a).await;
    // Several sweeps read the record of a parked room nobody took: it
    // stays open. (Only a sweeps often; b's sweep runs once a minute.)
    let metrics = metrics_page().await;
    let start = sweep_reads(metrics).await;
    eventually("a swept the parked room twice", async || {
        sweep_reads(metrics).await >= start + 2
    })
    .await;
    stays_open(&mut listener, Duration::from_millis(100)).await;
    release_lobby_behind(&store).await;
    b_takes_lobby(&store, &b).await;
    let (code, reason) = closed_within(&mut listener, Duration::from_secs(5)).await;
    assert_eq!(code, 1012, "{reason}");
    eventually("a forgot the socket", async || a.service.websockets() == 0).await;
}

/// A node whose lease runs out (the bucket out of reach for longer than
/// ttl minus safety) may no longer own anything: its sockets close with
/// 1012 when the validity ends, without waiting for the bucket to answer
/// again (it never does here).
#[tokio::test(flavor = "multi_thread")]
async fn a_lapsed_node_lease_closes_its_sockets() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let da = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &seen_by_a, idle, "chat", chat_wasm()).await;
    settle().await;
    let mut client = join_lobby(a.addr).await;
    down.store(true, Ordering::SeqCst);
    // Valid for ttl minus safety (800 ms here) after the last write.
    let (code, reason) = closed_within(&mut client, Duration::from_secs(5)).await;
    assert_eq!((code, reason.as_str()), (1012, "node lost its lease"));
}

/// `nodes/<id>` as written now (empty before its first write).
async fn heartbeat_body(store: &Arc<dyn ObjectStore>, id: &str) -> String {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(format!("nodes/{id}"));
    match store.get(&key).await {
        Ok(r) => String::from_utf8(r.bytes().await.unwrap().to_vec()).unwrap(),
        Err(object_store::Error::NotFound { .. }) => String::new(),
        Err(e) => panic!("{e}"),
    }
}

/// Waits until `nodes/<id>` was written `n` more times, and returns it.
async fn heartbeats(store: &Arc<dyn ObjectStore>, id: &str, n: usize) -> String {
    let mut last = heartbeat_body(store, id).await;
    for _ in 0..n {
        let before = last.clone();
        eventually("another heartbeat", async || {
            last = heartbeat_body(store, id).await;
            last != before
        })
        .await;
    }
    last
}

/// A draining node hands over its resident actors; a room that hibernated
/// with its sockets open is not resident, so its sockets used to stay
/// open, and the node reported `drained` while it still held them. Now
/// the drain closes them with 1012 and counts them until they are gone.
/// A client that never answers the close, and keeps pinging, holds its
/// socket only for the close wait: the node reports `draining` meanwhile,
/// then `drained`.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_closes_the_sockets_of_a_hibernated_room() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wasm = chat_wasm();
    let close_wait = Duration::from_secs(2);
    let a = node_configured(
        "a",
        da.path(),
        &store,
        Duration::from_millis(300),
        &["chat"],
        wasm,
        Duration::from_secs(30),
        "",
        |c: &mut ActorConfig| c.websocket_close_wait = close_wait,
    )
    .await;
    let _b = node_with(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        "chat",
        wasm,
    )
    .await;
    settle().await;
    let client = join_lobby(a.addr).await;
    lobby_parked(&store, &a).await;
    // The client never reads the close (so never answers it), and pings.
    let (mut tx, mut rx) = client.split();
    let pinger = tokio::spawn(async move {
        while tx.send(Message::Ping(Vec::new().into())).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    drain(&store, "a").await;
    // The parked record is released at once (ADR 0024), before the socket
    // is gone: no record names a draining node for a room it gives up.
    eventually("the drain released the parked lobby", async || {
        chat_holder(&store, "lobby").await.is_none()
    })
    .await;
    // Several drain passes: the socket is closing, still here, counted.
    let body = heartbeats(&store, "a", 3).await;
    assert_eq!(a.service.websockets(), 1, "the socket went early");
    assert_eq!(drain_line(&body), Some("draining"), "{body}");
    // Past the close wait it is dropped, pings or not.
    eventually("a forgot the socket", async || a.service.websockets() == 0).await;
    pinger.abort();
    wait_drain_line(&store, "a", "drained").await;
    let code = loop {
        match tokio::time::timeout(Duration::from_secs(5), rx.next()).await {
            Ok(Some(Ok(Message::Close(Some(f))))) => break u16::from(f.code),
            Ok(Some(Ok(_))) => {}
            other => panic!("no close frame: {other:?}"),
        }
    };
    assert_eq!(code, 1012);
}

/// The next text message `ws` gets within 5 s, past pings.
async fn next_text(ws: &mut Client) -> String {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    loop {
        match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => return t.to_string(),
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {}
            other => panic!("no message: {other:?}"),
        }
    }
}

/// ADR 0024: a room that hibernated with its sockets open on a keeps its
/// record, so a request reaching it through b is relayed to a and wakes
/// it there (each time, at a new generation): the socket stays open and
/// the room still answers it. Once the last socket closes, the record
/// names nobody: here the close event wakes the room, which then
/// hibernates with no socket and releases its record as any actor does
/// (the parked record's own release, when the close event cannot run, is
/// `a_parked_record_is_released_when_its_last_socket_goes`).
#[tokio::test(flavor = "multi_thread")]
async fn a_room_with_open_sockets_wakes_on_their_node() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wasm = chat_wasm();
    let a = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_millis(300),
        "chat",
        wasm,
    )
    .await;
    let b = node_with(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        "chat",
        wasm,
    )
    .await;
    settle().await;
    let mut client = join_lobby(a.addr).await;
    for round in 0..2 {
        lobby_parked(&store, &a).await;
        let parked_at = chat_generation(&store, "lobby").await;
        let r = send_reachable(b.addr, "GET", "/actor/chat/lobby/", "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "round {round}: {}",
            r.body
        );
        assert_eq!(chat_holder(&store, "lobby").await.as_deref(), Some("a"));
        assert!(
            chat_generation(&store, "lobby").await > parked_at,
            "round {round}: woken without a new generation"
        );
        client
            .send(Message::text(format!("still here {round}")))
            .await
            .unwrap();
        assert_eq!(next_text(&mut client).await, format!("still here {round}"));
    }
    assert_eq!(b.service.resident(), 0, "b ran the room");
    // The last socket goes: released, then free for any node.
    client.close(None).await.unwrap();
    eventually("a released the lobby after its last socket", async || {
        a.service.websockets() == 0 && chat_holder(&store, "lobby").await.is_none()
    })
    .await;
}

/// The generation of the ownership record of `chat/<name>`.
async fn chat_generation(store: &Arc<dyn ObjectStore>, name: &str) -> u64 {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, &format!("chat/{name}")));
    let body = String::from_utf8(
        store
            .get(&key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    body.lines().nth(2).unwrap().parse().unwrap()
}

/// Parked records this process released for `reason` so far.
async fn parked_releases(metrics: SocketAddr, reason: &str) -> u64 {
    let (status, page) = get_raw(metrics, "/metrics").await;
    assert_eq!(status, 200);
    let series = format!("wasmkeep_parked_releases_total{{reason=\"{reason}\"}} ");
    page.lines()
        .find_map(|l| l.strip_prefix(&series))
        .map_or(0, |v| v.trim().parse().unwrap())
}

/// ADR 0024: when the room's last socket goes and its close event cannot
/// run (here the event's wake cannot write the record), the freed slot
/// still releases the parked record: no record is left naming a node for
/// a room with no socket there. The release waits while the bucket
/// refuses it, and lands once it accepts.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_record_is_released_when_its_last_socket_goes() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky_a = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = flaky_a.clone();
    let da = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        da.path(),
        &seen_by_a,
        Duration::from_millis(300),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        |c: &mut ActorConfig| c.cluster.as_mut().unwrap().socket_sweep = Duration::from_secs(600),
    )
    .await;
    settle().await;
    let metrics = metrics_page().await;
    let client = join_lobby(a.addr).await;
    lobby_parked(&shared, &a).await;
    let before = parked_releases(metrics, "last_socket").await;
    flaky_a.fail_owner_puts.store(true, Ordering::SeqCst);
    drop(client);
    eventually("a forgot the socket", async || a.service.websockets() == 0).await;
    eventually("the freed slot released the parked record", async || {
        parked_releases(metrics, "last_socket").await > before
    })
    .await;
    assert_eq!(
        chat_holder(&shared, "lobby").await.as_deref(),
        Some("a"),
        "released though the bucket refused it"
    );
    flaky_a.fail_owner_puts.store(false, Ordering::SeqCst);
    eventually("the release landed", async || {
        chat_holder(&shared, "lobby").await.is_none()
    })
    .await;
}

/// ADR 0017 and 0024: a move of a parked room waits while the parked
/// record's release does not land. Before, the move closed the sockets
/// and asked the target to take the room anyway; the target found the
/// record still naming this node and answered that this node holds it,
/// which the move took for done: the request was deleted and nothing
/// moved. Once the bucket accepts the release, the target takes the room,
/// and the sockets left on this node close with 1012 at once, not at the
/// owner sweep (here every 10 minutes) or the next frame.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_room_moves_only_once_its_release_lands() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky_a = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = flaky_a.clone();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let no_sweep =
        |c: &mut ActorConfig| c.cluster.as_mut().unwrap().socket_sweep = Duration::from_secs(600);
    let a = node_configured(
        "a",
        da.path(),
        &seen_by_a,
        Duration::from_millis(300),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        no_sweep,
    )
    .await;
    let _b = node_configured(
        "b",
        db.path(),
        &shared,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        no_sweep,
    )
    .await;
    wait_drain_line(&shared, "b", "serving").await;
    settle().await;
    let mut client = join_lobby(a.addr).await;
    lobby_parked(&shared, &a).await;
    flaky_a.fail_owner_puts.store(true, Ordering::SeqCst);
    let key = request_move_of(&shared, "chat", "lobby", "b").await;
    // Several move passes while the release cannot land: the socket stays.
    stays_open(&mut client, Duration::from_secs(4)).await;
    assert!(
        shared.head(&key).await.is_ok(),
        "the move was reported done while its release had not landed"
    );
    assert_eq!(chat_holder(&shared, "lobby").await.as_deref(), Some("a"));
    flaky_a.fail_owner_puts.store(false, Ordering::SeqCst);
    eventually("the move request is deleted", async || {
        matches!(
            shared.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        )
    })
    .await;
    assert_eq!(chat_holder(&shared, "lobby").await.as_deref(), Some("b"));
    let (code, reason) = closed_within(&mut client, Duration::from_secs(5)).await;
    assert_eq!((code, reason.as_str()), (1012, "actor moving; reconnect"));
}

/// The lobby's record made to name the same holder at a higher
/// generation behind its node's back: a wake of that node whose write
/// landed unanswered (ADR 0024, section 3), which its resolver releases
/// later.
async fn bump_lobby_behind(store: &Arc<dyn ObjectStore>) {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, "chat/lobby"));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    let mut record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap();
    assert!(record.holder.is_some());
    record.generation += 1;
    store.put(&key, record.encode().into()).await.unwrap();
}

/// ADR 0017 and 0024: a parked record whose release finds the record
/// naming this node at a later generation (a wake whose write landed
/// unanswered) is not this hold's any more, but the room is still this
/// node's. Before, the move took that for released: it closed the sockets
/// and asked the target, which answered that this node holds the room.
/// Now the sockets and the request stay while the record names this
/// node; once it is released (by the resolver; here behind the node's
/// back), the target takes the room and the sockets close with 1012.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_room_whose_record_names_its_node_again_keeps_its_sockets() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let no_sweep =
        |c: &mut ActorConfig| c.cluster.as_mut().unwrap().socket_sweep = Duration::from_secs(600);
    let a = node_configured(
        "a",
        da.path(),
        &shared,
        Duration::from_millis(300),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        no_sweep,
    )
    .await;
    let _b = node_configured(
        "b",
        db.path(),
        &shared,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        no_sweep,
    )
    .await;
    wait_drain_line(&shared, "b", "serving").await;
    settle().await;
    let mut client = join_lobby(a.addr).await;
    lobby_parked(&shared, &a).await;
    bump_lobby_behind(&shared).await;
    let key = request_move_of(&shared, "chat", "lobby", "b").await;
    stays_open(&mut client, Duration::from_secs(4)).await;
    assert!(
        shared.head(&key).await.is_ok(),
        "the move was reported done while the record names a"
    );
    assert_eq!(chat_holder(&shared, "lobby").await.as_deref(), Some("a"));
    release_lobby_behind(&shared).await;
    eventually("the move request is deleted", async || {
        matches!(
            shared.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        )
    })
    .await;
    assert_eq!(chat_holder(&shared, "lobby").await.as_deref(), Some("b"));
    let (code, reason) = closed_within(&mut client, Duration::from_secs(5)).await;
    assert_eq!((code, reason.as_str()), (1012, "actor moving; reconnect"));
}

/// ADR 0024: a lapse closes the sockets of a parked room and puts its
/// record into the pending releases (counted as `lapse`); the sockets'
/// freed slots do not also release it as `last_socket` (a second write
/// each, a burst after a lapse with many rooms).
#[tokio::test(flavor = "multi_thread")]
async fn a_lapse_releases_a_parked_record_once() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let da = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        da.path(),
        &seen_by_a,
        Duration::from_millis(300),
        "chat",
        chat_wasm(),
    )
    .await;
    settle().await;
    let metrics = metrics_page().await;
    let mut client = join_lobby(a.addr).await;
    lobby_parked(&shared, &a).await;
    let last_socket = parked_releases(metrics, "last_socket").await;
    down.store(true, Ordering::SeqCst);
    let (code, reason) = closed_within(&mut client, Duration::from_secs(5)).await;
    assert_eq!((code, reason.as_str()), (1012, "node lost its lease"));
    eventually("a forgot the socket", async || a.service.websockets() == 0).await;
    eventually("the lapse released the parked record", async || {
        parked_releases(metrics, "lapse").await > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        parked_releases(metrics, "last_socket").await,
        last_socket,
        "the freed slot released it too"
    );
}

/// An operator delete (ADR 0028) of a room parked with its sockets open
/// on a: a closes them with 1000 (not 1012, which would bring the client
/// straight back to recreate the room), wakes it and deletes it.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_delete_closes_a_parked_rooms_sockets_with_1000() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wasm = chat_wasm();
    let a = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_millis(300),
        "chat",
        wasm,
    )
    .await;
    let _b = node_with(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        "chat",
        wasm,
    )
    .await;
    settle().await;
    let mut client = join_lobby(a.addr).await;
    lobby_parked(&store, &a).await;
    let key = request_delete_of(&store, "chat", "lobby").await;
    let (code, reason) = closed_within(&mut client, Duration::from_secs(10)).await;
    assert_eq!((code, reason.as_str()), (1000, "actor deleted"));
    eventually("the request done", async || {
        use object_store::ObjectStoreExt as _;
        matches!(
            store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        )
    })
    .await;
}

/// Idle expiry (ADR 0028, section 4) of a class whose room is parked on a
/// with a socket open: the record names a, so it is never expired, and
/// the socket stays open, however long past the limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_room_with_a_socket_never_expires() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let expiring = |config: &mut ActorConfig| {
        config
            .expire_after_idle
            .insert("chat".into(), Duration::from_secs(1));
        config.cluster.as_mut().unwrap().expiry_every = Duration::from_millis(300);
    };
    let wasm = chat_wasm();
    let a = node_configured(
        "a",
        da.path(),
        &store,
        Duration::from_millis(300),
        &["chat"],
        wasm,
        Duration::from_secs(30),
        "",
        expiring,
    )
    .await;
    let _b = node_configured(
        "b",
        db.path(),
        &store,
        Duration::from_millis(300),
        &["chat"],
        wasm,
        Duration::from_secs(30),
        "",
        expiring,
    )
    .await;
    settle().await;
    let mut client = join_lobby(a.addr).await;
    lobby_parked(&store, &a).await;
    stays_open(&mut client, Duration::from_secs(4)).await;
    assert_eq!(chat_holder(&store, "lobby").await.as_deref(), Some("a"));
}

/// Both the owner and a relay reserve before 101; close and TCP abort
/// return the process slot so another upgrade can be admitted.
#[tokio::test(flavor = "multi_thread")]
async fn socket_caps_refuse_and_release_local_and_relay_sessions() {
    use futures_util::StreamExt;
    use tokio_tungstenite::{connect_async, tungstenite::Error};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let make = |limit| {
        move |c: &mut ActorConfig| {
            c.websocket_close_wait = Duration::from_millis(500);
            c.socket_limits.per_actor = 2;
            c.socket_budget = wasmkeep_server::SocketBudget::new(limit, limit);
        }
    };
    let a = node_configured(
        "a",
        da.path(),
        &store,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        make(2),
    )
    .await;
    let b = node_configured(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        make(1),
    )
    .await;
    settle().await;
    let url = |addr| format!("ws://{addr}/actor/chat/capped");
    let (mut owner, _) = connect_async(url(a.addr)).await.unwrap();
    let (relay, _) = connect_async(url(b.addr)).await.unwrap();
    assert_eq!(b.service.socket_sessions(), 1);
    for addr in [a.addr, b.addr] {
        match connect_async(url(addr)).await.unwrap_err() {
            Error::Http(r) => {
                assert_eq!(r.status(), 503);
                assert!(r.headers().contains_key("retry-after"));
            }
            e => panic!("expected HTTP capacity refusal: {e}"),
        }
    }
    drop(relay);
    eventually("relay abort releases its permit", async || {
        b.service.socket_sessions() == 0
    })
    .await;
    eventually("owner drops aborted relay", async || {
        a.service.socket_sessions() == 1
    })
    .await;
    owner.close(None).await.unwrap();
    while let Some(Ok(_)) = owner.next().await {}
    eventually("close releases owner permit", async || {
        a.service.socket_sessions() == 0
    })
    .await;
    let (again, _) = connect_async(url(b.addr)).await.unwrap();
    drain(&store, "a").await;
    // Keep the client open and idle: it never acknowledges the owner close.
    eventually("owner finishes closing its transport", async || {
        a.service.socket_sessions() == 0
    })
    .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while b.service.socket_sessions() != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("owner EOF must promptly release the idle ingress permit");
    drop(again);
}

#[tokio::test(flavor = "multi_thread")]
async fn socket_caps_release_when_relay_owner_refuses() {
    use tokio_tungstenite::{connect_async, tungstenite::Error};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_configured(
        "a",
        da.path(),
        &store,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            c.socket_limits.per_actor = 0;
        },
    )
    .await;
    // Establish ownership without a socket.
    send(a.addr, "GET", "/actor/chat/refused", "").await;
    let b = node_configured(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            c.socket_budget = wasmkeep_server::SocketBudget::new(1, 1);
        },
    )
    .await;
    settle().await;
    for _ in 0..2 {
        match connect_async(format!("ws://{}/actor/chat/refused", b.addr))
            .await
            .unwrap_err()
        {
            Error::Http(r) => assert_eq!(r.status(), 503),
            e => panic!("expected refusal: {e}"),
        }
        assert_eq!(b.service.socket_sessions(), 0);
        assert_eq!(a.service.socket_sessions(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn socket_caps_release_after_owner_connect_failure() {
    use tokio_tungstenite::connect_async;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, proxy) = node_behind_proxy("a", da.path(), &store, "chat", chat_wasm()).await;
    let b = node_configured(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        &["chat"],
        chat_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            c.socket_budget = wasmkeep_server::SocketBudget::new(1, 1);
        },
    )
    .await;
    settle().await;
    let (owner, _) = connect_async(format!("ws://{}/actor/chat/offline", a.addr))
        .await
        .unwrap();
    drop(owner);
    eventually("owner transport closed", async || {
        a.service.socket_sessions() == 0
    })
    .await;
    proxy.refuse_connections().await;
    let failed = connect_async(format!("ws://{}/actor/chat/offline", b.addr)).await;
    assert!(failed.is_err(), "the owner listener is stopped");
    assert_eq!(b.service.socket_sessions(), 0);
    assert_eq!(a.service.socket_sessions(), 0);
}

/// An upgrade relayed to the actor's node while its mailbox is full is
/// answered as before, `503` with `Retry-After: 1`, and the node marks it
/// for the relaying node only (#481, ADR 0040, amendment of 2026-12-09):
/// the mark that keeps that node from suspecting it never reaches the
/// client.
#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_upgrade_to_a_full_mailbox_is_marked_for_the_relay_only() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let wall = Duration::from_secs(30);
    let wasm = test_actor_wasm();
    let a = node_configured("a", da.path(), &store, idle, &["t"], wasm, wall, "", |_| {}).await;
    let b = node_configured("b", db.path(), &store, idle, &["t"], wasm, wall, "", |c| {
        c.mailbox.queue_capacity = 1;
    })
    .await;
    settle().await;
    let r = send(b.addr, "POST", "/actor/t/busy/sleep?ms=1", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    // One event holds the actor, one more fills its queue.
    let held = tokio::spawn(send(b.addr, "POST", "/actor/t/busy/sleep?ms=3000", ""));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let queued = tokio::spawn(send(b.addr, "POST", "/actor/t/busy/sleep?ms=1", ""));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r = send(
        a.addr,
        "GET",
        "/actor/t/busy/ws",
        "Upgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n",
    )
    .await;
    assert_eq!(
        (r.status, r.body.as_str(), r.retry_after.as_deref()),
        (503, "actor unavailable\n", Some("1")),
        "{}",
        r.head
    );
    assert!(
        r.header("x-wasmkeep-actor-busy").is_none(),
        "the relay's mark reached the client: {}",
        r.head
    );
    assert_eq!(held.await.unwrap().status, 200);
    assert_eq!(queued.await.unwrap().status, 200);
}

/// A draining node relays an upgrade to the peer it chooses, whose
/// mailbox for that actor is full (#481): the client gets `503` with
/// `Retry-After: 1` and no mark, and the draining node does not suspect
/// the peer, so the next actor it sends on still goes there. b's queue is
/// filled while the actor's record is still free: its first request holds
/// in the ownership read, a second waits behind it.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_mailbox_behind_a_relayed_upgrade_never_suspects_the_peer() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let seen_by_b = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let b_store: Arc<dyn ObjectStore> = seen_by_b.clone();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let wall = Duration::from_secs(30);
    let wasm = test_actor_wasm();
    let a = node_configured(
        "a",
        da.path(),
        &shared,
        idle,
        &["t"],
        wasm,
        wall,
        "",
        |_| {},
    )
    .await;
    let b = node_configured(
        "b",
        db.path(),
        &b_store,
        idle,
        &["t"],
        wasm,
        wall,
        "",
        |c| {
            c.mailbox.queue_capacity = 1;
        },
    )
    .await;
    settle().await;
    // The hint's read first, then the mailbox's ownership read: held.
    let (release, released) = oneshot::channel();
    *seen_by_b.lease_get_release.lock().unwrap() = Some(released);
    let reads = seen_by_b.lease_gets.load(Ordering::SeqCst);
    seen_by_b
        .hold_lease_get_at
        .store(reads + 2, Ordering::SeqCst);
    let held = tokio::spawn(send(b.addr, "POST", "/actor/t/x/sleep?ms=1", ""));
    eventually("b holds the ownership read", async || {
        seen_by_b.lease_held.load(Ordering::SeqCst)
    })
    .await;
    let queued = tokio::spawn(send(b.addr, "POST", "/actor/t/x/sleep?ms=1", ""));
    tokio::time::sleep(Duration::from_millis(300)).await;
    drain(&shared, "a").await;
    let r = send(
        a.addr,
        "GET",
        "/actor/t/x/ws",
        "Upgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n",
    )
    .await;
    assert_eq!(
        (r.status, r.body.as_str(), r.retry_after.as_deref()),
        (503, "actor unavailable\n", Some("1")),
        "{}",
        r.head
    );
    assert!(
        r.header("x-wasmkeep-actor-busy").is_none(),
        "the relay's mark reached the client: {}",
        r.head
    );
    release.send(()).unwrap();
    assert_eq!(held.await.unwrap().status, 200);
    assert_eq!(queued.await.unwrap().status, 200);
    // Not suspected: b is still a's choice. A suspected peer would leave
    // a no eligible one, and a would wake the actor itself.
    let r = send(a.addr, "POST", "/actor/t/fresh/sleep?ms=1", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
}
