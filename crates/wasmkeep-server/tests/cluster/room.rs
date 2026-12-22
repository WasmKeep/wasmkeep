//! R2: the SDK room itself loses unsent batched rows on takeover. The HTTP
//! front reconnects using the position returned before the failed upload.
use super::*;
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_reconnect_announces_unsent_numbers_void() {
    let wasm = guests::build_guest("../wasmkeep-sdk/tests/room-guest", "room_guest");
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(shared.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let da = tempfile::tempdir().unwrap();
    let db = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        da.path(),
        &seen,
        Duration::from_secs(30),
        &["t"],
        &wasm,
        Duration::from_secs(30),
        "",
        |c| {
            c.batched.insert("t".into());
            c.max_unsent_age = Duration::from_secs(5);
            // No alarm sweep on a. The room's push alarm runs after uploads
            // are held, and its index entry is retired only once the segment
            // that cleared it lands. A sweep (from 1.2 s past the entry, 3.6 s
            // as anyone's) delivers it as a stale hint, and clearing that
            // flushes to a barrier first: the room waits out an upload budget
            // (21 s), and a publish queued behind it times out.
            c.cluster.as_mut().unwrap().alarm_sweep = Duration::from_secs(60);
        },
    )
    .await;
    let b = node_with("b", db.path(), &shared, Duration::from_secs(30), "t", &wasm).await;
    settle().await;
    // The cold-start epoch is durable before we obstruct uploads. No messages yet.
    let warm = send(a.addr, "GET", "/actor/t/front/warm", "").await;
    assert_eq!((warm.status, warm.body.trim()), (200, "1.0"));
    let kept = send(a.addr, "GET", "/actor/t/front/publish", "").await;
    assert_eq!((kept.status, kept.body.trim()), (200, "1.1"));
    let flushed = send(a.addr, "GET", "/actor/t/room/flush", "").await;
    assert_eq!((flushed.status, flushed.body.trim()), (200, "ok"));
    // Freeze the upload, rather than racing a timed delay. These messages have
    // been numbered and answered but cannot reach the bucket.
    flaky.hold_wal_puts.send_replace(true);
    let first_lost = send(a.addr, "GET", "/actor/t/front/publish", "").await;
    assert_eq!((first_lost.status, first_lost.body.trim()), (200, "1.2"));
    let published = send(a.addr, "GET", "/actor/t/front/publish", "").await;
    assert_eq!((published.status, published.body.trim()), (200, "1.3"));
    tokio::time::timeout(Duration::from_secs(5), async {
        while flaky.held_wal_puts.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    flaky.down.store(true, Ordering::SeqCst);
    // The old owner is fenced by the real cluster; the new owner restores only
    // uploaded history. Do not gracefully stop/flush the old owner.
    let path = format!(
        "/actor/t/reconnecting-front/reconnect?after={}",
        published.body.trim()
    );
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(b.addr, &path).await;
        // Before its lease expires, the old node can still answer a forwarded
        // read from memory. Only a newer epoch proves the room was restored.
        if r.status == 200 && !r.body.starts_with("head=1.") {
            assert_eq!(r.body.trim(), "head=2.1 lost=2.1 reset=false messages=0");
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "reconnect: {} {}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let reused = send(b.addr, "GET", "/actor/t/reconnecting-front/publish", "").await;
    assert_eq!((reused.status, reused.body.trim()), (200, "2.2"));
}

/// A node of the scaling room's app (`tests/guests/room-scaling` for its
/// actors, the `-front` guest for the rest), in the cluster sharing
/// `store`, with placement and the rebalance on, as by default; an actor
/// idle for `idle` hibernates.
async fn scaling_room_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    wasm: &[u8],
    front: &[u8],
    idle: Duration,
) -> Node {
    const CLASSES: [&str; 5] = ["room", "pusher", "edge", "directory", "relay"];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 64,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    let front =
        wasmkeep_server::HttpComponent::new(runtime.clone(), &guests::compile(&runtime, front))
            .unwrap();
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = idle;
    for class in CLASSES {
        config.access.set(class, wasmkeep_server::Access::Internal);
    }
    let mut cluster = super::cluster_config(id, advertised(addr), Arc::clone(store));
    cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.alarm_sweep = Duration::from_millis(200);
    cluster.failover_wait = Some(Duration::ZERO);
    config.cluster = Some(cluster);
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    let service = ActorService::new(
        runtime,
        config,
        CLASSES
            .into_iter()
            .map(|c| (c.to_owned(), component.clone(), wasm.to_vec()))
            .collect(),
    )
    .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(
        listener,
        cluster_port,
        wasmkeep_server::App {
            front: Some(front),
            actors: Some(service.clone()),
        },
        async {
            let _ = stopped.await;
        },
    );
    let serving = Serving::new(stop, Some(served), id, data, &service);
    let _ = service.node_id_checked().await;
    Node {
        addr,
        service,
        _stop: serving,
        cluster: cluster_addr,
    }
}

/// The node the ownership record of the actor `address` (`edge/<name>`,
/// as the pusher names its children, or `pusher/<name>`) names, if any.
async fn holder_of(store: &Arc<dyn ObjectStore>, address: &str) -> Option<String> {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, address));
    let body = store.get(&key).await.ok()?.bytes().await.ok()?;
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)?
        .holder
        .map(|(node, _)| node)
}

/// `wasmkeep_sdk::directory::point`: where a client id falls in the room's
/// space (FNV-1a, then fmix64).
fn point(key: &str) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in key.bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

/// A deterministic draw in `[0, bound)`, for a client's waits.
fn draw(seed: u64, attempt: u64, bound: u64) -> u64 {
    let mut z = seed
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(attempt.wrapping_mul(0xBF58_476D_1CE4_E5B9));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    (z ^ (z >> 31)) % bound.max(1)
}

/// What a room client went through.
#[derive(Default)]
struct Joined {
    /// It holds a socket its edge said `ready` on.
    ready: AtomicBool,
    /// Opens refused with `full` (403).
    full: AtomicUsize,
    /// Sockets its edge closed with 4801 (`moved`: a range change or a
    /// drain, ADR 0040, section 6).
    moved: AtomicUsize,
}

/// A client of the room `small` through `addr`, which behaves as the
/// SDK's (ADR 0040, section 6): after a close it waits a random [0, 2 s)
/// and joins again; after a refused or failed join it backs off, a random
/// wait up to 250 ms doubled per failure, 2 s at most (shorter than the
/// SDK's 30 s, so the time to ready measures the room, not this client).
async fn room_client(
    addr: SocketAddr,
    id: String,
    p: Arc<Joined>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::tungstenite::{Error, Message};
    let seed = point(&id);
    let mut failures = 0u32;
    let mut attempt = 0u64;
    loop {
        if *stop.borrow() {
            return;
        }
        attempt += 1;
        let url = format!("ws://{addr}/r6/join?room=small&c={id}&n=0");
        let wait = match tokio_tungstenite::connect_async(url).await {
            Ok((mut ws, _)) => {
                failures = 0;
                loop {
                    tokio::select! {
                        _ = stop.changed() => {
                            let _ = ws.close(None).await;
                            return;
                        }
                        f = ws.next() => match f {
                            Some(Ok(Message::Text(s))) if s.contains("\"t\":\"ready\"") => {
                                p.ready.store(true, Ordering::SeqCst);
                            }
                            Some(Ok(Message::Close(Some(c)))) if u16::from(c.code) == 4801 => {
                                p.moved.fetch_add(1, Ordering::SeqCst);
                                break;
                            }
                            Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                            Some(Ok(_)) => {}
                        }
                    }
                }
                p.ready.store(false, Ordering::SeqCst);
                draw(seed, attempt, 2000)
            }
            Err(e) => {
                if let Error::Http(r) = &e
                    && r.status() == 403
                    && r.body()
                        .as_deref()
                        .is_some_and(|b| String::from_utf8_lossy(b).trim() == "full")
                {
                    p.full.fetch_add(1, Ordering::SeqCst);
                }
                failures = failures.saturating_add(1);
                draw(seed, attempt, (250u64 << failures.min(3)).min(2000))
            }
        };
        tokio::select! {
            _ = stop.changed() => return,
            () = tokio::time::sleep(Duration::from_millis(wait)) => {}
        }
    }
}

/// What the test sees of the pusher's children while it waits.
struct Watch {
    /// The children once the group stood at four edges.
    first: Vec<String>,
    /// The fewest children seen since.
    fewest: usize,
    /// Children of `first` seen gone (merged into a neighbour).
    gone: std::collections::BTreeSet<String>,
    /// Children seen that `first` did not have (split off).
    new: std::collections::BTreeSet<String>,
}

impl Watch {
    /// One look at the pusher's children, and one publish, so the pusher
    /// keeps running rounds (each with its scale pass) at its 20 ms clock.
    async fn look(&mut self, addr: SocketAddr) {
        let r = send(addr, "GET", "/r6/children?room=small", "").await;
        if r.status == 200 && !self.first.is_empty() {
            let now: Vec<String> = r.body.trim().split(',').map(str::to_owned).collect();
            self.fewest = self.fewest.min(now.len());
            for c in &self.first {
                if !now.contains(c) {
                    self.gone.insert(c.clone());
                }
            }
            for c in now {
                if !self.first.contains(&c) {
                    self.new.insert(c);
                }
            }
        }
        let _ = send(addr, "GET", "/r6/publish?room=small", "").await;
    }
    /// Looks until every client is ready, or `within` passed: how long it
    /// took, `None` if they never were.
    async fn until_ready(
        &mut self,
        addr: SocketAddr,
        clients: &[Arc<Joined>],
        within: Duration,
    ) -> Option<Duration> {
        let started = std::time::Instant::now();
        while started.elapsed() < within {
            if clients.iter().all(|p| p.ready.load(Ordering::SeqCst)) {
                return Some(started.elapsed());
            }
            self.look(addr).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        None
    }
}

/// The pusher's children, by name, through `addr`; none before its first
/// scale state (the test route then fails).
async fn children(addr: SocketAddr) -> Vec<String> {
    let r = send(addr, "GET", "/r6/children?room=small", "").await;
    if r.status != 200 {
        return Vec::new();
    }
    r.body.trim().split(',').map(str::to_owned).collect()
}

/// One client of [`four_edges`]: its id, the quarter of the space its
/// point falls in, what it went through, and how to make it leave.
struct RoomClient {
    quarter: usize,
    joined: Arc<Joined>,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl RoomClient {
    /// Closes its socket (a client that leaves) and waits for it.
    async fn leave(self) {
        let _ = self.stop.send(true);
        self.task.await.unwrap();
    }
}

/// The scaling room's cluster of [`four_edges`].
struct FourEdges {
    nodes: Vec<Node>,
    store: Arc<dyn ObjectStore>,
    _dirs: Vec<tempfile::TempDir>,
    via: SocketAddr,
    clients: Vec<RoomClient>,
    watch: Watch,
}

/// Three nodes of the scaling room's app; the room `small` (edge capacity
/// 15) with a scale window of `window_ms`, and 32 clients through the
/// first node, chosen to stand eight on each quarter of the space: once
/// every client is ready the group stands at four edges of eight (53 %),
/// one a quarter, with no operation under way. The nodes hibernate an
/// actor idle for `idle`.
async fn four_edges(window_ms: u64, idle: Duration) -> FourEdges {
    let wasm = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let front = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    for (id, dir) in ["a", "b", "c"].into_iter().zip(&dirs) {
        nodes.push(scaling_room_node(id, dir.path(), &store, &wasm, &front, idle).await);
    }
    for id in ["a", "b", "c"] {
        wait_drain_line(&store, id, "serving").await;
    }
    settle().await;
    let via = nodes[0].addr;
    // The room, then its pusher (kept apart from it), and the window.
    let r = send_reachable(via, "GET", "/r6/history?room=small&n=0", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let path = format!("/r6/hysteresis?room=small&ms={window_ms}");
    let r = send_reachable(via, "GET", &path, "").await;
    assert_eq!(r.status, 200, "{}", r.body);

    // Client ids by quarter of the space: eight in each.
    let mut quarters: [Vec<String>; 4] = Default::default();
    for i in 0.. {
        let id = format!("client{i}");
        let q = usize::try_from(point(&id) >> 62).unwrap();
        if quarters[q].len() < 8 {
            quarters[q].push(id);
        }
        if quarters.iter().map(Vec::len).sum::<usize>() == 32 {
            break;
        }
    }
    let mut clients: Vec<RoomClient> = Vec::new();
    let join = |q: usize, ids: &[String], clients: &mut Vec<RoomClient>| {
        for id in ids {
            let joined = Arc::new(Joined::default());
            let (stop, stop_rx) = tokio::sync::watch::channel(false);
            let task = tokio::spawn(room_client(via, id.clone(), Arc::clone(&joined), stop_rx));
            clients.push(RoomClient {
                quarter: q,
                joined,
                stop,
                task,
            });
        }
    };
    let ready = |clients: &[RoomClient]| {
        clients
            .iter()
            .all(|c| c.joined.ready.load(Ordering::SeqCst))
    };
    let mut watch = Watch {
        first: Vec::new(),
        fewest: usize::MAX,
        gone: Default::default(),
        new: Default::default(),
    };
    // Twelve clients, three a quarter: the first edge splits at 80 % and
    // each half holds six (40 %).
    for (q, ids) in quarters.iter().enumerate() {
        join(q, &ids[..3], &mut clients);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while children(via).await.len() < 2 || !ready(&clients) {
        assert!(std::time::Instant::now() < deadline, "no first split");
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The other twenty: each half splits on the way to 16.
    for (q, ids) in quarters.iter().enumerate() {
        join(q, &ids[3..], &mut clients);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let op = send(via, "GET", "/r6/op?room=small", "").await;
        if children(via).await.len() == 4
            && op.status == 200
            && op.body.trim().is_empty()
            && ready(&clients)
        {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "no four edges");
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    FourEdges {
        nodes,
        store,
        _dirs: dirs,
        via,
        clients,
        watch,
    }
}

/// The room's scale pass under a drain (ADR 0040, section 7, amendment of
/// 2026-11-28). The room `small` (edge capacity 15) with a scale window of
/// 12 s, and 32 clients chosen to stand eight on each of its four edges
/// (53 %). Two neighbours merged hold 16, one more than an edge takes.
/// The node holding most of the edges drains, then
/// takes them back once its drain is withdrawn (the rebalance moves them
/// home). Each wave closes their sockets (1012) and their clients come
/// back within a few seconds: the edges answer low counts meanwhile, for
/// far less than the window. No edge is merged (nor split), no client is
/// refused `full`, and every client is ready again within 10 s of the
/// drain's end and of the last move home.
///
/// Before the amendment the scale pass merged on one low count, and a
/// merge could follow a merge at once: the edges merged in a cascade, the
/// merged edge refused the clients coming back with `full`, and no split
/// was allowed for the window after the last merge.
#[tokio::test(flavor = "multi_thread")]
async fn room_drain_under_connected_clients_merges_no_edge() {
    const WINDOW_MS: u64 = 12_000;
    let FourEdges {
        nodes,
        store,
        _dirs,
        via,
        clients: room,
        mut watch,
    } = four_edges(WINDOW_MS, Duration::from_secs(600)).await;
    let clients: Vec<Arc<Joined>> = room.iter().map(|c| Arc::clone(&c.joined)).collect();
    // Past the window since the last split: from then on a merge is not
    // barred by it.
    watch.first = children(via).await;
    watch.fewest = watch.first.len();
    let settled = std::time::Instant::now();
    while settled.elapsed() < Duration::from_millis(WINDOW_MS + 2000) {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        watch.gone.is_empty() && watch.new.is_empty(),
        "the group changed before the drain: {:?} gone, {:?} new",
        watch.gone,
        watch.new
    );
    let mut homes = Vec::new();
    for e in &watch.first {
        homes.push(
            holder_of(&store, e)
                .await
                .expect("an edge without a holder"),
        );
    }
    let target = ["a", "b", "c"]
        .into_iter()
        .max_by_key(|n| homes.iter().filter(|h| h == n).count())
        .unwrap();
    assert!(
        target != "a" && homes.iter().filter(|h| *h == target).count() >= 2,
        "the clients' node holds most edges, or no node holds two: {homes:?}"
    );
    // The pusher stays where it is through the drain (its node does not
    // drain, and these nodes keep an idle actor ten minutes): one instance
    // judges every round on the windows it holds in memory, not on windows
    // read back after a wake.
    let pusher = holder_of(&store, "pusher/small").await;
    eprintln!("edges on {homes:?}, the pusher on {pusher:?}; {target} drains");
    assert!(
        pusher.as_deref().is_some_and(|p| p != target),
        "the pusher is on the node that drains: {pusher:?}"
    );
    let full_before: usize = clients.iter().map(|p| p.full.load(Ordering::SeqCst)).sum();

    drain(&store, target).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        use object_store::ObjectStoreExt as _;
        let key = object_store::path::Path::from(format!("nodes/{target}"));
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        if drain_line(&String::from_utf8_lossy(&body)) == Some("drained") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{target} never drained"
        );
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after_drain = watch
        .until_ready(via, &clients, Duration::from_secs(30))
        .await;

    // The drain withdrawn (`cluster undrain`): the rebalance moves the
    // edges home.
    {
        use object_store::ObjectStoreExt as _;
        let marker = object_store::path::Path::from(format!("control/drain/{target}"));
        store.delete(&marker).await.unwrap();
        announce_intent(&store).await;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut home = false;
    while !home && std::time::Instant::now() < deadline {
        home = true;
        for (e, h) in watch.first.iter().zip(&homes) {
            if holder_of(&store, e).await.as_ref() != Some(h) {
                home = false;
            }
        }
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after_moves = watch
        .until_ready(via, &clients, Duration::from_secs(30))
        .await;
    // A whole window more (and the sixteenth of it a window's counts are
    // kept by): a merge judged on a window that holds a dip would have
    // begun by now.
    let tail = std::time::Instant::now();
    while tail.elapsed() < Duration::from_millis(WINDOW_MS + WINDOW_MS / 16 + 2000) {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let full = clients
        .iter()
        .map(|p| p.full.load(Ordering::SeqCst))
        .sum::<usize>()
        - full_before;
    for c in room {
        c.leave().await;
    }
    let report = format!(
        "edges {} at first, {} at fewest; merged {:?}, split off {:?}; {full} opens refused \
         with full; ready {after_drain:?} after the drain of {target}, {after_moves:?} after \
         the moves home (all home: {home}); the pusher on {pusher:?}, then {:?}",
        watch.first.len(),
        watch.fewest,
        watch.gone,
        watch.new,
        holder_of(&store, "pusher/small").await,
    );
    eprintln!("{report}");
    assert!(home, "the edges never went home: {report}");
    assert_eq!(watch.fewest, watch.first.len(), "{report}");
    assert!(watch.gone.is_empty() && watch.new.is_empty(), "{report}");
    assert_eq!(full, 0, "{report}");
    for ready in [after_drain, after_moves] {
        assert!(
            ready.is_some_and(|d| d <= Duration::from_secs(10)),
            "{report}"
        );
    }
    drop(nodes);
}

/// Edges that keep connected clients after a large leave are not merged
/// (ADR 0040, section 7, amendment of 2026-12-14). The room `small` (edge
/// capacity 15) at four edges of eight clients, with a scale window of
/// 6 s; then 24 clients leave, six an edge, and each edge keeps two
/// (13 %, below the 30 % a merge looks for). Over two windows and more,
/// with publishes so the pusher judges a round every 20 ms, no edge is
/// merged and no remaining client is closed. Then the two clients of the
/// last quarter leave too: their edge, now empty, is merged within the
/// windows that follow, and still no remaining client is closed.
///
/// Before the amendment the scale pass merged one edge a window into its
/// neighbour, and the edge that drained closed its clients with 4801
/// (`moved`): they came back up to 2 s later, a window or more after the
/// leave, though no node joined, left or moved an edge.
#[tokio::test(flavor = "multi_thread")]
async fn room_edges_that_keep_clients_after_a_large_leave_are_not_merged() {
    const WINDOW_MS: u64 = 6_000;
    let FourEdges {
        nodes,
        store: _store,
        _dirs,
        via,
        clients,
        mut watch,
    } = four_edges(WINDOW_MS, Duration::from_secs(600)).await;
    // Past the window since the last split, as nothing would merge before.
    watch.first = children(via).await;
    watch.fewest = watch.first.len();
    let settled = std::time::Instant::now();
    while settled.elapsed() < Duration::from_millis(WINDOW_MS + 2000) {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        watch.gone.is_empty() && watch.new.is_empty(),
        "the group changed before the leave: {:?} gone, {:?} new",
        watch.gone,
        watch.new
    );

    // The leave: six of each quarter's eight. The closes counted from here
    // on (the splits that made the four edges closed some with 4801).
    let mut kept: [usize; 4] = [0; 4];
    let mut stay = Vec::new();
    for c in clients {
        if kept[c.quarter] < 2 {
            kept[c.quarter] += 1;
            c.joined.moved.store(0, Ordering::SeqCst);
            stay.push(c);
        } else {
            c.leave().await;
        }
    }
    let moved = |stay: &[RoomClient]| -> usize {
        stay.iter()
            .map(|c| c.joined.moved.load(Ordering::SeqCst))
            .sum()
    };
    let report = |watch: &Watch, stay: &[RoomClient]| {
        format!(
            "edges {:?} at first, {} at fewest; merged {:?}, split off {:?}; {} closes with \
             4801 among the {} clients left",
            watch.first,
            watch.fewest,
            watch.gone,
            watch.new,
            moved(stay),
            stay.len()
        )
    };
    // Two windows, and the sixteenth of one a window's counts are kept by,
    // and some: a merge of the edges left low would have begun by now (at
    // most one a window), and the first would be done.
    let hold = std::time::Instant::now();
    while hold.elapsed() < Duration::from_millis(2 * WINDOW_MS + WINDOW_MS / 16 + 3000) {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("after the leave: {}", report(&watch, &stay));
    assert!(
        watch.gone.is_empty() && watch.new.is_empty(),
        "an edge with clients was merged: {}",
        report(&watch, &stay)
    );
    assert_eq!(moved(&stay), 0, "{}", report(&watch, &stay));

    // The last quarter empties: its edge is merged once its window shows
    // it empty, and the edge that takes its range closes no one.
    let mut rest = Vec::new();
    for c in stay {
        if c.quarter == 3 {
            c.leave().await;
        } else {
            rest.push(c);
        }
    }
    let deadline = std::time::Instant::now() + Duration::from_millis(3 * WINDOW_MS + 10_000);
    while watch.gone.is_empty() && std::time::Instant::now() < deadline {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The merge's last steps (the drain, then the end) a little after.
    let tail = std::time::Instant::now();
    while tail.elapsed() < Duration::from_secs(3) {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let ready = rest.iter().all(|c| c.joined.ready.load(Ordering::SeqCst));
    eprintln!("after the last quarter left: {}", report(&watch, &rest));
    assert_eq!(watch.gone.len(), 1, "{}", report(&watch, &rest));
    assert_eq!(moved(&rest), 0, "{}", report(&watch, &rest));
    assert!(ready, "{}", report(&watch, &rest));
    for c in rest {
        c.leave().await;
    }
    drop(nodes);
}

/// A merge into a neighbour that hibernated since its clients opened
/// closes none of them (ADR 0040, section 7, amendment of 2026-12-14). The
/// room `small` at four edges of eight clients, with a scale window of
/// 6 s, on nodes that hibernate an actor idle for 3 s; the eight clients
/// of the last quarter leave, then the room stays quiet (no publish) long
/// enough for every edge to hibernate. Publishes then resume: the empty
/// edge merges into its one neighbour, whose range widens to take its
/// range, and none of the neighbour's eight clients is closed.
///
/// An edge knows a socket's point only in memory, from its open; a
/// hibernation keeps the socket but not its point. Before the amendment
/// the neighbour's `range` read every socket as unknown and closed all
/// of them with 4801.
#[tokio::test(flavor = "multi_thread")]
async fn room_a_merge_into_a_neighbour_that_hibernated_closes_none_of_its_clients() {
    const WINDOW_MS: u64 = 6_000;
    const IDLE: Duration = Duration::from_secs(3);
    let FourEdges {
        nodes,
        store: _store,
        _dirs,
        via,
        clients,
        mut watch,
    } = four_edges(WINDOW_MS, IDLE).await;
    watch.first = children(via).await;
    watch.fewest = watch.first.len();
    // The last quarter leaves; the closes are counted from here on.
    let mut stay = Vec::new();
    for c in clients {
        if c.quarter == 3 {
            c.leave().await;
        } else {
            c.joined.moved.store(0, Ordering::SeqCst);
            stay.push(c);
        }
    }
    // Quiet: no publish, no look, so every edge (its sockets kept open,
    // its clients silent) hibernates.
    tokio::time::sleep(IDLE * 3).await;
    let moved = |stay: &[RoomClient]| -> usize {
        stay.iter()
            .map(|c| c.joined.moved.load(Ordering::SeqCst))
            .sum()
    };
    let quiet = moved(&stay);
    // Publishes again: the empty edge's window fills, and it merges.
    let deadline = std::time::Instant::now() + Duration::from_millis(4 * WINDOW_MS + 15_000);
    while watch.gone.is_empty() && std::time::Instant::now() < deadline {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The merge's last steps (the drain, then the end) a little after.
    let tail = std::time::Instant::now();
    while tail.elapsed() < Duration::from_secs(3) {
        watch.look(via).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let report = format!(
        "edges {:?} at first; merged {:?}, split off {:?}; {} closes with 4801 among the {} \
         clients left ({quiet} while quiet)",
        watch.first,
        watch.gone,
        watch.new,
        moved(&stay),
        stay.len()
    );
    eprintln!("{report}");
    assert_eq!(watch.gone.len(), 1, "{report}");
    assert!(watch.new.is_empty(), "{report}");
    assert_eq!(moved(&stay), 0, "{report}");
    for c in stay {
        c.leave().await;
    }
    drop(nodes);
}
