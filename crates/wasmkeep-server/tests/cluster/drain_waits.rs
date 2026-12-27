//! A drain's hand-over and the events queued before its job (#856): an
//! actor with a backlog still drains, an attempt given up is tried again,
//! and a job that started keeps its actor marked closing.

use super::*;
use tokio::task::JoinSet;

/// Node `id` serving class `t`, its events allowed two minutes: placement
/// off, so what this file wakes on a node stays there.
async fn drain_node(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(600),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(120),
        "",
        no_placement,
    )
    .await
}

/// Nodes a and b; a holds `t/x`, one durable write done.
async fn pair(
    store: &Arc<dyn ObjectStore>,
    dirs: &(tempfile::TempDir, tempfile::TempDir),
) -> (Node, Node) {
    let a = drain_node("a", dirs.0.path(), store).await;
    let b = drain_node("b", dirs.1.path(), store).await;
    wait_drain_line(store, "b", "serving").await;
    eventually("mutual discovery", async || all_seen()).await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("a"), "1")
    );
    (a, b)
}

/// How many jobs wait behind the one `t/x` runs on `node`.
fn waiting(node: &Node) -> usize {
    node.service.jobs_waiting_for_tests("t", "x")
}

fn starts() -> u64 {
    let series = r#"wasmkeep_mailbox_wait_seconds_count{tenant="default",app="default",class="t"}"#;
    wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default())
        .lines()
        .find_map(|l| l.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0)
}

/// Sends `t/x` an event of `ms` through `addr`: the node that ran it.
fn event(events: &mut JoinSet<String>, addr: SocketAddr, ms: u64) -> tokio::task::AbortHandle {
    event_of(events, addr, "x", ms)
}

/// [`event`], for `t/<name>`.
fn event_of(
    events: &mut JoinSet<String>,
    addr: SocketAddr,
    name: &str,
    ms: u64,
) -> tokio::task::AbortHandle {
    let name = name.to_owned();
    events.spawn(async move {
        let req = format!(
            "POST /actor/t/{name}/sleep?ms={ms} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let r = tokio::time::timeout(Duration::from_secs(110), try_exchange_unbounded(addr, &req))
            .await
            .expect("the event was never answered")
            .unwrap();
        assert_eq!((r.status, r.body.trim()), (200, "slept"));
        r.node.unwrap_or_default()
    })
}

/// `t/x` busy with an event of `first` ms, a's drain asked, its look at
/// the actor queued behind that event, and an event of `second` ms behind
/// the look: the hand-over's job is queued behind the second event.
async fn drain_behind(
    store: &Arc<dyn ObjectStore>,
    a: &Node,
    events: &mut JoinSet<String>,
    first: u64,
    second: u64,
) {
    let before = starts();
    event(events, a.addr, first);
    eventually("the first event started", async || starts() > before).await;
    drain(store, "a").await;
    eventually("the drain's look is queued", async || waiting(a) == 1).await;
    event(events, a.addr, second);
    eventually("the second event is queued", async || waiting(a) == 2).await;
}

/// a's drain withdrawn.
async fn undrain(store: &Arc<dyn ObjectStore>) {
    use object_store::ObjectStoreExt as _;
    let marker = object_store::path::Path::from("control/drain/a");
    store.delete(&marker).await.unwrap();
    announce_intent(store).await;
}

/// The write `pair` made is on b, and b runs the actor.
async fn on_b(store: &Arc<dyn ObjectStore>, b: &Node) {
    let r = send(b.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "2")
    );
    assert_eq!(lease_holder(store, "x").await.as_deref(), Some("b"));
}

/// An actor whose backlog stays around 30 s drains: the attempt's look ran
/// in time, and its job then finds 36 s of events before it, with more
/// behind. It waits for its turn, and what is queued behind it runs on the
/// peer. Before, the attempt was given up at 30 s and the next one
/// started over at the back of the queue, for as long as events came.
#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_around_the_wait_still_drains() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    drain_behind(&store, &a, &mut events, 8_000, 36_000).await;
    let ran = events.join_next().await.unwrap().unwrap();
    assert_eq!(ran, "a");
    eventually("only the hand-over's job waits", async || {
        a.service.hand_over_attempts_for_tests() == ["open"] && waiting(&a) == 1
    })
    .await;
    // The backlog goes on: an event queued behind the job.
    let behind = event(&mut events, a.addr, 100);
    eventually("an event is queued behind the job", async || {
        waiting(&a) == 2
    })
    .await;
    let ran = events.join_next().await.unwrap().unwrap();
    assert_eq!(ran, "a", "the event before the job");
    assert!(!behind.is_finished());
    let ran = events.join_next().await.unwrap().unwrap();
    assert_eq!(
        ran,
        "b",
        "a kept the actor (attempts {:?})",
        a.service.hand_over_attempts_for_tests()
    );
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert_eq!(a.service.hand_over_attempts_for_tests(), ["claimed"]);
    on_b(&store, &b).await;
}

/// An actor with more than 30 s of events before every look drains too
/// (#923): events of 33 s, the next always sent before the last ends. The
/// look and then the job keep their place in the queue; the log names the
/// actor once. Before, each look was given up at 30 s, and the next one
/// queued behind the events sent since.
#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_past_every_wait_still_drains() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    drain_behind(&store, &a, &mut events, 33_000, 33_000).await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    // The look ran, after 33 s: the job waits, alone. An event sent sooner
    // could be queued before it.
    eventually("only the hand-over's job waits", async || {
        a.service.hand_over_attempts_for_tests() == ["open"] && waiting(&a) == 1
    })
    .await;
    event(&mut events, a.addr, 100);
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    let ran = events.join_next().await.unwrap().unwrap();
    assert_eq!(
        ran,
        "b",
        "a kept the actor (attempts {:?})",
        a.service.hand_over_attempts_for_tests()
    );
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert_eq!(a.service.hand_over_attempts_for_tests(), ["claimed"]);
    assert_eq!(a.service.hand_overs_named_for_tests(), ["x"]);
    on_b(&store, &b).await;
}

/// Slow actors do not hold up the others: 24 with a long event running,
/// more than the drain's 16 places, and eight idle ones. The idle ones are
/// handed over while every one of the 24 events still runs. Then the 24
/// looks run, each with another event behind it, and all 24 jobs wait at
/// once: they give their places back too.
#[tokio::test(flavor = "multi_thread")]
async fn slow_actors_leave_the_drains_places_to_the_others() {
    const SLOW: usize = 24;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // Room for every actor's instance at once.
    let (a, _) = start_node_pooled(
        "a",
        dirs.0.path(),
        &store,
        Duration::from_secs(600),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(120),
        "",
        no_placement,
        false,
        64,
    )
    .await;
    let _b = drain_node("b", dirs.1.path(), &store).await;
    a.service
        .set_hand_over_place_for_tests(Duration::from_secs(1));
    wait_drain_line(&store, "b", "serving").await;
    eventually("mutual discovery", async || all_seen()).await;
    let quick: Vec<String> = (0..8).map(|i| format!("quick{i}")).collect();
    for name in &quick {
        let r = send(a.addr, "POST", &format!("/actor/t/{name}/durable"), "").await;
        assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    }
    let before = starts();
    let mut events = JoinSet::new();
    let slow = |events: &mut JoinSet<String>, ms| {
        for i in 0..SLOW {
            event_of(events, a.addr, &format!("slow{i}"), ms);
        }
    };
    slow(&mut events, 20_000);
    eventually("the slow events run", async || {
        starts() >= before + SLOW as u64
    })
    .await;
    slow(&mut events, 8_000);
    drain(&store, "a").await;
    eventually("the idle actors left", async || {
        a.service.resident() == SLOW
    })
    .await;
    assert!(events.try_join_next().is_none(), "a slow event ended first");
    let of_quick = quick.len();
    assert_eq!(
        a.service.hand_over_attempts_for_tests(),
        vec!["claimed"; of_quick]
    );
    // The second events were queued before the looks, so each look runs
    // after both; one more each, behind every look, keeps the jobs waiting.
    eventually("every look is queued", async || {
        (0..SLOW).all(|i| {
            let name = format!("slow{i}");
            a.service.jobs_waiting_for_tests("t", &name) == 2
        })
    })
    .await;
    slow(&mut events, 12_000);
    for _ in 0..2 * SLOW {
        assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    }
    eventually("every job waits at once", async || {
        let attempts = a.service.hand_over_attempts_for_tests();
        attempts.iter().filter(|w| **w == "open").count() == SLOW
    })
    .await;
    while let Some(ran) = events.join_next().await {
        assert_eq!(ran.unwrap(), "a");
    }
    wait_drain_line_within(&store, "a", "drained", 400).await;
}

/// Jobs that started keep their places however long they run (a slow
/// bucket): of 20 idle actors, 16 are being released, and the others wait
/// for one of them to end.
#[tokio::test(flavor = "multi_thread")]
async fn a_started_job_keeps_its_place_to_its_end() {
    let place = Duration::from_secs(3);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, _) = start_node_pooled(
        "a",
        dirs.0.path(),
        &store,
        Duration::from_secs(600),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(120),
        "",
        no_placement,
        false,
        64,
    )
    .await;
    let _b = drain_node("b", dirs.1.path(), &store).await;
    a.service.set_hand_over_place_for_tests(place);
    a.service.hold_move_jobs_for_tests(true);
    wait_drain_line(&store, "b", "serving").await;
    eventually("mutual discovery", async || all_seen()).await;
    for i in 0..20 {
        let r = send(a.addr, "POST", &format!("/actor/t/x{i}/durable"), "").await;
        assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    }
    drain(&store, "a").await;
    eventually("16 jobs started", async || {
        a.service.hand_over_attempts_for_tests() == vec!["claimed"; 16]
    })
    .await;
    let started = std::time::Instant::now();
    while started.elapsed() < place * 3 {
        assert_eq!(a.service.hand_over_attempts_for_tests().len(), 16);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    a.service.hold_move_jobs_for_tests(false);
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert_eq!(
        a.service.hand_over_attempts_for_tests(),
        vec!["claimed"; 20]
    );
}

/// `t/x` busy with one event of `ms` on a, and a's drain waiting for its
/// look behind it, past the time it keeps its place.
async fn slow_look(store: &Arc<dyn ObjectStore>, a: &Node, events: &mut JoinSet<String>, ms: u64) {
    let before = starts();
    event(events, a.addr, ms);
    eventually("the event started", async || starts() > before).await;
    drain(store, "a").await;
    eventually("the look waits", async || {
        waiting(a) == 1 && a.service.hand_overs_under_way_for_tests() == 1
    })
    .await;
    // No socket was closed yet: the actor still takes them.
    assert!(!a.service.marked_closing_for_tests("t", "x"));
}

/// A drain withdrawn while a look waits ends the hand-over then, while the
/// event before it still runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_drain_ends_a_waiting_look() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, _b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    slow_look(&store, &a, &mut events, 15_000).await;
    undrain(&store).await;
    eventually("the hand-over ended", async || {
        a.service.hand_overs_under_way_for_tests() == 0
    })
    .await;
    assert!(events.try_join_next().is_none(), "the event ended first");
    assert!(!a.service.marked_closing_for_tests("t", "x"));
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    assert!(a.service.hand_over_attempts_for_tests().is_empty());
}

/// A node stopped while a look waits: the hand-over ends then, and the
/// stop releases the actor, its acknowledged write on the peer.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_a_waiting_look() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    slow_look(&store, &a, &mut events, 8_000).await;
    let service = a.service.clone();
    let stop = tokio::spawn(async move { service.shutdown(Duration::from_secs(20)).await });
    eventually("the hand-over ended", async || {
        a.service.hand_overs_under_way_for_tests() == 0
    })
    .await;
    assert!(events.try_join_next().is_none(), "the event ended first");
    stop.await.unwrap();
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    assert_eq!(lease_holder(&store, "x").await, None);
    on_b(&store, &b).await;
}

/// A lease lost while a look waits: the actor is never marked closing, the
/// look finds it is not held here and lets it go, and the node drains.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_lease_ends_a_waiting_look() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&store), Arc::clone(&down)));
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = drain_node("a", dirs.0.path(), &seen_by_a).await;
    let b = drain_node("b", dirs.1.path(), &store).await;
    wait_drain_line(&store, "b", "serving").await;
    eventually("mutual discovery", async || all_seen()).await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    // The event is cut or answers, by when the lease lapses under it.
    let before = starts();
    let addr = a.addr;
    let event = tokio::spawn(async move {
        let req = "POST /actor/t/x/sleep?ms=15000 HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        try_exchange_unbounded(addr, req).await
    });
    eventually("the event started", async || starts() > before).await;
    drain(&store, "a").await;
    eventually("the look waits", async || {
        a.service.hand_overs_under_way_for_tests() == 1
    })
    .await;
    down.store(true, Ordering::SeqCst);
    // Cut as its lease lapses.
    let _ = event.await.unwrap();
    assert!(!a.service.marked_closing_for_tests("t", "x"));
    down.store(false, Ordering::SeqCst);
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert!(a.service.hand_over_attempts_for_tests().is_empty());
    let r = send(b.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
}

/// An actor deleted while a look waits behind the delete: there is nothing
/// to hand over, and the node drains.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_before_a_waiting_look_leaves_nothing_to_hand_over() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    let before = starts();
    event(&mut events, a.addr, 8_000);
    eventually("the event started", async || starts() > before).await;
    let key = request_delete_of(&store, "t", "x").await;
    eventually("the delete waits", async || waiting(&a) == 1).await;
    drain(&store, "a").await;
    eventually("the look waits behind it", async || waiting(&a) == 2).await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert!(!a.service.marked_closing_for_tests("t", "x"));
    eventually("the delete is done", async || {
        matches!(
            store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        )
    })
    .await;
    // Not ended without a delete: then there would be nothing to come back.
    let done = object_store::path::Path::from(format!("{key}.done"));
    store.head(&done).await.expect("it ended, but not as done");
    let r = send(b.addr, "GET", "/actor/t/x/durable", "").await;
    assert_ne!(r.body.trim(), "1", "the deleted actor's data is back");
}

/// An attempt given up before its job started leaves the actor on the
/// draining node, held, and a later one hands it over: the node reaches
/// `drained`, and no write is lost. Here the drain is withdrawn, then
/// asked again, all while one event runs.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_hand_over_is_tried_again_until_drained() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    drain_behind(&store, &a, &mut events, 4_000, 20_000).await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    eventually("the hand-over's job is queued", async || {
        a.service.hand_over_attempts_for_tests() == ["open"]
    })
    .await;
    undrain(&store).await;
    eventually("the first attempt is given up", async || {
        a.service.hand_over_attempts_for_tests() == ["abandoned"]
    })
    .await;
    // Its job is still queued, and the actor still a's.
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    wait_drain_line(&store, "a", "serving").await;
    drain(&store, "a").await;
    eventually("a new look waits behind that job", async || {
        waiting(&a) == 2
    })
    .await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert_eq!(
        a.service.hand_over_attempts_for_tests(),
        ["abandoned", "claimed"]
    );
    assert_eq!(lease_holder(&store, "x").await, None);
    on_b(&store, &b).await;
}

/// A hand-over's job that started, and runs past the time it keeps its
/// place (a slow flush or release), is waited for with the actor still marked closing: a
/// client that connects meanwhile is told to come back in a second, never
/// given a socket the next pass would close. No other attempt starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_claimed_hand_over_keeps_its_actor_closing_past_its_place() {
    use tokio_tungstenite::tungstenite::Error;
    let place = Duration::from_secs(2);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    a.service.set_hand_over_place_for_tests(place);
    a.service.hold_move_jobs_for_tests(true);
    drain(&store, "a").await;
    eventually("the job started", async || {
        a.service.hand_over_attempts_for_tests().last() == Some(&"claimed")
    })
    .await;
    let attempts = a.service.hand_over_attempts_for_tests().len();
    let url = format!("ws://{}/actor/t/x", a.addr);
    let claimed = std::time::Instant::now();
    let mut refused = 0;
    while claimed.elapsed() < place * 3 {
        // Unmarked, the upgrade would wait behind the job.
        let answer = tokio::time::timeout(
            Duration::from_secs(20),
            tokio_tungstenite::connect_async(&url),
        );
        match answer.await.expect("the upgrade was let in to wait") {
            Err(Error::Http(r)) => {
                let after = r.headers().get("retry-after").map(|v| v.to_str().unwrap());
                assert_eq!((r.status().as_u16(), after), (503, Some("1")));
                refused += 1;
            }
            other => panic!("{:?} after the claim: {other:?}", claimed.elapsed()),
        }
        // The same attempt: another would queue its look behind the job.
        assert_eq!(waiting(&a), 0, "another attempt looks at the actor");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(refused > 1);
    assert_eq!(a.service.hand_over_attempts_for_tests().len(), attempts);
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    a.service.hold_move_jobs_for_tests(false);
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert_eq!(a.service.hand_over_attempts_for_tests().len(), attempts);
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    assert_eq!(b.service.websockets(), 1);
    drop(socket);
    on_b(&store, &b).await;
}

/// A drain withdrawn while a hand-over's job is queued ends the attempt
/// then, not when its turn comes: the actor stays, takes sockets again, and
/// the job does nothing when its turn comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_drain_ends_a_queued_hand_over_and_keeps_the_actor() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, _b) = pair(&store, &dirs).await;
    let mut events = JoinSet::new();
    drain_behind(&store, &a, &mut events, 4_000, 15_000).await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    eventually("the hand-over's job is queued", async || {
        a.service.hand_over_attempts_for_tests() == ["open"]
    })
    .await;
    undrain(&store).await;
    eventually("the attempt is given up", async || {
        a.service.hand_over_attempts_for_tests() == ["abandoned"]
    })
    .await;
    wait_drain_line(&store, "a", "serving").await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/x", a.addr))
        .await
        .unwrap();
    assert_eq!(a.service.websockets(), 1);
    drop(socket);
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("a"), "2")
    );
    assert_eq!(a.service.hand_over_attempts_for_tests(), ["abandoned"]);
}

/// Events of four seconds, and SQL that ends at no budget of its own
/// before: only the event's end stops an endless statement early.
fn slow_sql(config: &mut ActorConfig) {
    no_placement(config);
    config.storage.max_sql_cpu_per_event = Duration::from_secs(60);
}

/// `t/x` leaves `a` while an event of it runs an endless statement: at the
/// event's end, not at the statement's own limit, four seconds after it
/// began. `leave` asks for the drain or the move.
async fn leaves_when_the_event_ends(leave: impl AsyncFnOnce(&Arc<dyn ObjectStore>)) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut nodes = Vec::new();
    for (id, dir) in [("a", dirs.0.path()), ("b", dirs.1.path())] {
        nodes.push(
            node_configured(
                id,
                dir,
                &store,
                Duration::from_secs(600),
                &["t"],
                test_actor_wasm(),
                Duration::from_secs(4),
                "",
                slow_sql,
            )
            .await,
        );
    }
    wait_drain_line(&store, "b", "serving").await;
    eventually("mutual discovery", async || all_seen()).await;
    let r = send(nodes[0].addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));

    // The guest waits for its body: the statement begins three seconds
    // into the event.
    let sql = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) \
               SELECT sum(x) FROM c";
    let started = std::time::Instant::now();
    let mut stream = TcpStream::connect(nodes[0].addr).await.unwrap();
    let head = format!(
        "POST /actor/t/x/sql HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        sql.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    stream.write_all(sql.as_bytes()).await.unwrap();
    leave(&store).await;
    eventually("a gives the actor up", async || {
        lease_holder(&store, "x").await.as_deref() != Some("a")
    })
    .await;
    let took = started.elapsed();
    assert!(
        took > Duration::from_millis(3_500) && took < Duration::from_millis(6_500),
        "handed over after {took:?}"
    );
    let r = send_reachable(nodes[1].addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "1")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drain_waits_for_the_event_not_for_its_statement() {
    leaves_when_the_event_ends(async |store| drain(store, "a").await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_waits_for_the_event_not_for_its_statement() {
    leaves_when_the_event_ends(async |store| {
        request_move(store, "x", "b").await;
    })
    .await;
}
