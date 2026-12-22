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
    events.spawn(async move {
        let req = format!(
            "POST /actor/t/x/sleep?ms={ms} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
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
/// within its wait, and its job then finds 36 s of events before it, with
/// more behind. It waits for its turn, and what is queued behind it runs
/// on the peer. Before, the attempt was given up at 30 s and the next one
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

/// An attempt given up before its job started leaves the actor on the
/// draining node, held, and a later pass hands it over: the node reaches
/// `drained`, and no write is lost.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_hand_over_is_tried_again_until_drained() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    a.service
        .set_hand_over_wait_for_tests(Duration::from_millis(500));
    let mut events = JoinSet::new();
    drain_behind(&store, &a, &mut events, 4_000, 15_000).await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    eventually("the first attempt is given up", async || {
        a.service.hand_over_attempts_for_tests().first() == Some(&"abandoned")
    })
    .await;
    // Its job is still queued, and the actor still a's.
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    eventually(
        "the next pass queued its look behind that job",
        async || waiting(&a) == 2,
    )
    .await;
    assert_eq!(events.join_next().await.unwrap().unwrap(), "a");
    wait_drain_line_within(&store, "a", "drained", 400).await;
    let attempts = a.service.hand_over_attempts_for_tests();
    // On a loaded machine a later attempt can be given up too.
    assert!(attempts.len() >= 2, "{attempts:?}");
    assert_eq!(
        attempts.iter().position(|w| *w == "claimed"),
        Some(attempts.len() - 1),
        "{attempts:?}"
    );
    assert_eq!(lease_holder(&store, "x").await, None);
    on_b(&store, &b).await;
}

/// A hand-over's job that started, and runs past the attempt's wait (a slow
/// flush or release), is waited for with the actor still marked closing: a
/// client that connects meanwhile is told to come back in a second, never
/// given a socket the next pass would close. No other attempt starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_claimed_hand_over_keeps_its_actor_closing_past_the_wait() {
    use tokio_tungstenite::tungstenite::Error;
    let wait = Duration::from_secs(2);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = pair(&store, &dirs).await;
    a.service.set_hand_over_wait_for_tests(wait);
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
    while claimed.elapsed() < wait * 3 {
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
/// then, not at its wait's end: the actor stays, takes sockets again, and
/// the job does nothing when its turn comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_drain_ends_a_queued_hand_over_and_keeps_the_actor() {
    use object_store::ObjectStoreExt as _;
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
    let marker = object_store::path::Path::from("control/drain/a");
    store.delete(&marker).await.unwrap();
    announce_intent(&store).await;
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
