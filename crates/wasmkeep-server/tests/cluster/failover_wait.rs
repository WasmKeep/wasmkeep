//! A request for a dead node's actor is kept until a survivor took the
//! actor over, instead of answered 503 at once: only a GET or HEAD without
//! a body, or a WebSocket upgrade, from outside, and never past its
//! deadline.

use super::*;

/// The wait these tests ask for: well past what a takeover takes with the
/// tests' timing (ttl 1 s, grace 200 ms, a fence within about 2 s of the
/// owner's last write), on a loaded machine too.
const KEPT: Duration = Duration::from_secs(10);

/// A lease period plus grace, with the tests' timing (ms): how long after
/// its node's last lease write an actor may be taken at the earliest.
const FREE_AFTER_MS: u64 = 1_200;

const NOT_REACHABLE: &str = "the actor's node is not reachable; retry";

/// Node a, which the test kills, and node b, which clients reach. Each
/// sees the bucket through its own `Flaky`.
struct Duo {
    a: Option<Node>,
    b: Node,
    fa: Arc<Flaky>,
    fb: Arc<Flaky>,
    shared: Arc<dyn ObjectStore>,
    /// What b reaches a through, if the test asked for one.
    proxy: Option<PeerProxy>,
    metrics: SocketAddr,
    _dirs: [tempfile::TempDir; 2],
}

async fn duo(wait: Duration, max: usize) -> Duo {
    duo_with(wait, max, "t", test_actor_wasm(), false).await
}

/// `proxied`: b reaches a through a [`PeerProxy`].
async fn duo_with(wait: Duration, max: usize, class: &str, wasm: &[u8], proxied: bool) -> Duo {
    let lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    duo_leased(wait, max, class, wasm, proxied, lease).await
}

async fn duo_leased(
    wait: Duration,
    max: usize,
    class: &str,
    wasm: &[u8],
    proxied: bool,
    lease: LeaseConfig,
) -> Duo {
    duo_on(
        Arc::new(InMemory::new()),
        wait,
        max,
        class,
        wasm,
        proxied,
        lease,
    )
    .await
}

async fn duo_on(
    shared: Arc<dyn ObjectStore>,
    wait: Duration,
    max: usize,
    class: &str,
    wasm: &[u8],
    proxied: bool,
    lease: LeaseConfig,
) -> Duo {
    let flaky = || {
        Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ))
    };
    let (fa, fb) = (flaky(), flaky());
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let start = async |id: &str, store: Arc<dyn ObjectStore>, dir: &Path, proxied: bool| {
        start_node(
            id,
            dir,
            &store,
            Duration::from_secs(30),
            &[class],
            wasm,
            Duration::from_secs(30),
            "",
            |c| {
                let cluster = c.cluster.as_mut().unwrap();
                cluster.lease = lease;
                cluster.failover_wait = Some(wait);
                cluster.failover_wait_max = max;
            },
            proxied,
        )
        .await
    };
    let (a, proxy) = start(
        "a",
        Arc::clone(&fa) as Arc<dyn ObjectStore>,
        dirs[0].path(),
        proxied,
    )
    .await;
    let (b, _) = start(
        "b",
        Arc::clone(&fb) as Arc<dyn ObjectStore>,
        dirs[1].path(),
        false,
    )
    .await;
    settle().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve_metrics(
        listener,
        None,
        std::future::pending(),
    ));
    Duo {
        a: Some(a),
        b,
        fa,
        fb,
        shared,
        proxy,
        metrics,
        _dirs: dirs,
    }
}

impl Duo {
    fn a(&self) -> SocketAddr {
        self.a.as_ref().unwrap().addr
    }

    /// Kills a: nothing more of it reaches the bucket (no release of its
    /// actors, no `released` lease), then its ports refuse connections.
    async fn kill_a(&mut self) {
        self.fa.down.store(true, Ordering::SeqCst);
        stop_listening(self.a.take().unwrap()).await;
    }

    /// Waits until a left b's view: a POST, which is never kept, is
    /// answered that a is not reachable.
    async fn a_left_the_view(&self, path: &str) {
        let started = std::time::Instant::now();
        loop {
            let r = send(self.b.addr, "POST", path, "").await;
            if r.status == 503 && r.body.trim() == NOT_REACHABLE {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "a never left b's view (last: {} {})",
                r.status,
                r.body.trim()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Whether b can fence a: while it cannot, a's actors are never free.
    fn b_can_fence_a(&self, can: bool) {
        *self.fb.fail_puts_of.lock().unwrap() = (!can).then(|| "nodes/a".to_owned());
    }

    /// When a last wrote its lease (ms), as the bucket has it.
    async fn a_last_wrote_ms(&self) -> u64 {
        use object_store::ObjectStoreExt as _;
        let body = self
            .shared
            .get(&object_store::path::Path::from("nodes/a"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&body)
            .unwrap()
            .written_at_ms
    }

    async fn metric(&self, line: &str) -> u64 {
        let (_, page) = get_raw(self.metrics, "/metrics").await;
        page.lines()
            .find_map(|l| l.strip_prefix(line)?.strip_prefix(' '))
            .map_or(0, |v| v.trim().parse().unwrap())
    }

    /// Requests kept so far whose wait ended with `outcome`.
    async fn waits(&self, kind: &str, outcome: &str) -> u64 {
        self.metric(&format!(
            "wasmkeep_failover_waits_total{{kind=\"{kind}\",outcome=\"{outcome}\"}}"
        ))
        .await
    }

    /// Waits until b keeps `n` requests now.
    async fn keeps(&self, n: usize) {
        let started = std::time::Instant::now();
        while self.b.service.kept_requests_for_tests() != n {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "b keeps {} requests, not {n}; how the others ended: {:?}",
                self.b.service.kept_requests_for_tests(),
                self.ended().await
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// How the waits so far ended: the series of the metric that are not 0.
    async fn ended(&self) -> Vec<String> {
        let (_, page) = get_raw(self.metrics, "/metrics").await;
        page.lines()
            .filter(|l| l.starts_with("wasmkeep_failover_waits_total{") && !l.ends_with(" 0"))
            .map(str::to_owned)
            .collect()
    }

    /// Requests kept so far, however their wait ended.
    async fn kept(&self) -> u64 {
        let (_, page) = get_raw(self.metrics, "/metrics").await;
        page.lines()
            .filter(|l| l.starts_with("wasmkeep_failover_waits_total{"))
            .filter(|l| !l.contains("outcome=\"over_cap\""))
            .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
            .sum()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_get_for_a_dead_nodes_actor_waits_and_is_served() {
    leases_run_out();
    let mut d = duo(KEPT, 100).await;
    let r = send(d.a(), "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    d.kill_a().await;
    d.a_left_the_view("/actor/t/x/durable").await;
    let last_write = d.a_last_wrote_ms().await;

    // One GET, never sent again: kept until b took x over.
    let r = send(d.b.addr, "GET", "/actor/t/x/durable", "").await;
    let answered = now_ms();
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "1"),
        "kept and served with the committed write"
    );
    // The takeover itself came no sooner than the lease allows: a lease
    // period plus grace after a's last write.
    assert!(
        answered > last_write + FREE_AFTER_MS,
        "served {} ms after a's last lease write",
        answered - last_write
    );
    assert_eq!(d.waits("request", "served").await, 1);
    assert_eq!(d.kept().await, 1);
    assert_eq!(d.metric("wasmkeep_failovers_total").await, 1);
    assert_eq!(d.metric("wasmkeep_node_fences_total").await, 1);
}

/// Before a left b's view, b only learns that a is gone when a connection
/// to it fails: the request that finds out gets the 503 as ever (it may
/// have been sent), and the ones after it are kept.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_refused_connection_later_requests_are_kept() {
    let mut d = duo(KEPT, 100).await;
    let r = send(d.a(), "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    d.kill_a().await;

    let mut found_out = 0;
    let r = loop {
        let r = send(d.b.addr, "GET", "/actor/t/x/durable", "").await;
        if r.status == 200 {
            break r;
        }
        // Only the requests that find a's ports closed: never "a is not
        // reachable", which is what a request gets once a left the view,
        // without the wait.
        assert_eq!(
            (r.status, r.body.trim(), r.retry_after.as_deref()),
            (503, "the actor's node did not answer; retry", Some("1")),
        );
        found_out += 1;
        assert!(found_out <= 3, "{found_out} requests were not kept");
    };
    assert_eq!((r.node.as_deref(), r.body.trim()), (Some("b"), "1"));
    assert_eq!(d.waits("request", "served").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upgrade_for_a_dead_nodes_actor_waits_and_opens_on_the_new_owner() {
    use futures_util::StreamExt;
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message;

    let mut d = duo_with(KEPT, 100, "chat", chat_wasm(), false).await;
    let (mut alice, _) = connect_async(format!("ws://{}/actor/chat/lobby", d.a()))
        .await
        .unwrap();
    assert!(matches!(alice.next().await, Some(Ok(Message::Text(_)))));
    assert_eq!(
        lease_holder_of(&d.shared, "chat", "lobby").await.as_deref(),
        Some("a")
    );
    d.kill_a().await;
    // Until a left b's view (an upgrade that finds a's ports closed gets
    // the 503 as ever).
    d.a_left_the_view("/actor/chat/lobby").await;
    let last_write = d.a_last_wrote_ms().await;

    // One upgrade, never sent again: 101 once b took the room over.
    let (mut bob, response) = connect_async(format!("ws://{}/actor/chat/lobby", d.b.addr))
        .await
        .expect("the upgrade was kept and accepted");
    assert_eq!(response.status().as_u16(), 101);
    assert!(now_ms() > last_write + FREE_AFTER_MS);
    // The socket lives on b: its `on-websocket-open` ran there.
    match tokio::time::timeout(Duration::from_secs(5), bob.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => {
            assert_eq!(t.to_string(), "* someone joined #lobby (1 online)");
        }
        other => panic!("no message from the room on b: {other:?}"),
    }
    assert_eq!(
        lease_holder_of(&d.shared, "chat", "lobby").await.as_deref(),
        Some("b")
    );
    assert_eq!(d.waits("websocket", "served").await, 1);
}

/// The node an actor's ownership record names.
async fn lease_holder_of(store: &Arc<dyn ObjectStore>, class: &str, name: &str) -> Option<String> {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, &format!("{class}/{name}")));
    let body = store.get(&key).await.ok()?.bytes().await.ok()?;
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)?
        .holder
        .map(|(node, _)| node)
}

/// What is not kept is answered at once, with the wait on as with it off:
/// a POST, a GET with a body, a request another node forwarded, and an
/// actor's call. b cannot fence a here, so a's actors are never free and
/// every answer is the one for a dead node.
async fn unkept_requests_get_todays_answer_at_once(wait: Duration) {
    let mut d = duo(wait, 100).await;
    let r = send(d.a(), "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    let r = send(d.b.addr, "POST", "/actor/t/caller/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    d.b_can_fence_a(false);
    d.kill_a().await;
    d.a_left_the_view("/actor/t/x/durable").await;

    let at_once = async |what: &str, req: String| {
        let started = std::time::Instant::now();
        let r = exchange(d.b.addr, &req).await;
        let took = started.elapsed();
        assert!(took < Duration::from_secs(1), "{what}: kept for {took:?}");
        (r.status, r.body.trim().to_owned(), r.retry_after)
    };
    let request = |method: &str, path: &str, extra: &str| {
        format!("{method} {path} HTTP/1.1\r\nHost: t\r\n{extra}Connection: close\r\n\r\n")
    };
    let unavailable = |text: &str| (503, text.to_owned(), Some("1".to_owned()));
    let x = "/actor/t/x/durable";
    assert_eq!(
        at_once("POST", request("POST", x, "Content-Length: 0\r\n")).await,
        unavailable(NOT_REACHABLE)
    );
    assert_eq!(
        at_once("DELETE", request("DELETE", x, "")).await,
        unavailable(NOT_REACHABLE)
    );
    assert_eq!(
        at_once(
            "GET with a body",
            request("GET", x, "Content-Length: 3\r\n") + "abc"
        )
        .await,
        unavailable(NOT_REACHABLE)
    );
    assert_eq!(
        at_once(
            "forwarded GET",
            request(
                "GET",
                x,
                "x-wasmkeep-forwarded: 1\r\nx-wasmkeep-app: default/default\r\n"
            )
        )
        .await,
        unavailable("actor ownership is changing; retry")
    );
    // The calling actor runs on b and gets the call's error: that a is
    // not reachable, or, between nodes over TLS, that the heartbeat naming
    // a's address expired.
    let call = "/actor/t/caller/call?to=t/x&path=%2Fdurable";
    let (status, body, _) = at_once("call", request("POST", call, "Content-Length: 0\r\n")).await;
    assert!(
        status == 200 && body.starts_with("failed:node a"),
        "{status} {body}"
    );
    if wait.is_zero() {
        // And the requests the wait would keep.
        assert_eq!(
            at_once("GET", request("GET", x, "")).await,
            unavailable(NOT_REACHABLE)
        );
        assert_eq!(upgrade_status(d.b.addr, "/actor/t/x").await, 503);
    }
    assert_eq!(d.kept().await, 0, "nothing was kept");
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_bodies_calls_and_forwarded_requests_are_not_kept() {
    unkept_requests_get_todays_answer_at_once(KEPT).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_the_wait_off_every_request_is_answered_at_once() {
    unkept_requests_get_todays_answer_at_once(Duration::ZERO).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_wait_ends_at_its_deadline_with_the_same_503() {
    // Past the moment a's actors could be free (1.2 s after its last
    // write), so the request is kept; b cannot fence a, so they never are.
    let wait = Duration::from_secs(2);
    let mut d = duo(wait, 100).await;
    let r = send(d.a(), "GET", "/actor/t/x/visit", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    d.b_can_fence_a(false);
    d.kill_a().await;
    d.a_left_the_view("/actor/t/x/durable").await;

    // The deadline is the node's wall clock in whole milliseconds: the
    // time the request arrived, truncated, plus the wait; the wait ends
    // once that clock, truncated too, reaches it. Measured on the same
    // clock from before the send, the answer comes no sooner than the
    // wait. A monotonic clock may read up to a millisecond less, from the
    // truncation of the arrival.
    let sent_ms = now_ms();
    let started = std::time::Instant::now();
    let r = send(d.b.addr, "GET", "/actor/t/x/visit", "").await;
    let took = started.elapsed();
    let took_ms = now_ms() - sent_ms;
    assert_eq!(
        (r.status, r.body.trim(), r.retry_after.as_deref()),
        (503, NOT_REACHABLE, Some("1")),
        "what a request for a dead node's actor gets without the wait"
    );
    let wait_ms = u64::try_from(wait.as_millis()).unwrap();
    assert!(
        took_ms >= wait_ms,
        "answered {took_ms} ms after it was sent (wall clock), before its {wait_ms} ms deadline ({took:?} monotonic)"
    );
    assert!(
        took < wait + Duration::from_secs(2),
        "answered after {took:?}, long past its deadline"
    );
    assert_eq!(d.waits("request", "expired").await, 1);
    // It never ran: once b has the actor, the count is the one a left.
    d.b_can_fence_a(true);
    let r = send(d.b.addr, "GET", "/actor/t/x/visit", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "2")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_leaves_while_its_request_is_kept_is_never_run() {
    let mut d = duo(KEPT, 100).await;
    let r = send(d.a(), "GET", "/actor/t/x/visit", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    d.b_can_fence_a(false);
    d.kill_a().await;
    d.a_left_the_view("/actor/t/x/durable").await;

    // A GET that would count a visit, kept; its client hangs up.
    let mut stream = TcpStream::connect(d.b.addr).await.unwrap();
    stream
        .write_all(b"GET /actor/t/x/visit HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(d.kept().await, 0, "still kept: no wait has ended");
    drop(stream);
    eventually("the kept request is dropped", async || {
        d.waits("request", "left").await == 1
    })
    .await;

    // b takes x over for the next request: one visit more than a counted,
    // not two.
    d.b_can_fence_a(true);
    let r = send(d.b.addr, "GET", "/actor/t/x/visit", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "2"),
        "the abandoned request ran"
    );
    assert_eq!(
        d.metric("wasmkeep_events_total{tenant=\"default\",app=\"default\",class=\"t\",kind=\"request\",outcome=\"ok\"}")
            .await,
        2,
        "a's visit and b's: no event for the request whose client left"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_over_the_cap_get_the_503_at_once() {
    // One place on b.
    let mut d = duo(KEPT, 1).await;
    for name in ["x", "y"] {
        let r = send(d.a(), "POST", &format!("/actor/t/{name}/durable"), "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "{}",
            r.body
        );
    }
    d.b_can_fence_a(false);
    d.kill_a().await;
    d.a_left_the_view("/actor/t/x/durable").await;

    let b = d.b.addr;
    let kept = tokio::spawn(async move { send(b, "GET", "/actor/t/x/durable", "").await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let started = std::time::Instant::now();
    let r = send(d.b.addr, "GET", "/actor/t/y/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.retry_after.as_deref()),
        (503, NOT_REACHABLE, Some("1"))
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(d.waits("request", "over_cap").await, 1);

    // The one that had the place is served.
    d.b_can_fence_a(true);
    let r = kept.await.unwrap();
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "1")
    );
}

/// A node that is alive and only slow to answer is not waited out, and
/// loses nothing: the request goes to it as ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_owner_that_is_only_slow_is_not_treated_as_dead() {
    let d = duo(KEPT, 100).await;
    let a = d.a();
    let r = send(a, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    let generation = owner_record(&d.shared, "x").await.unwrap().1;

    // x is busy for 1.5 s, longer than a lease period plus grace.
    let busy = tokio::spawn(async move { send(a, "POST", "/actor/t/x/sleep?ms=1500", "").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = std::time::Instant::now();
    let r = send(d.b.addr, "GET", "/actor/t/x/slept", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("a"), "1"),
        "forwarded to a, and answered behind its event"
    );
    assert!(started.elapsed() >= Duration::from_millis(1_000));
    assert_eq!(busy.await.unwrap().status, 200);
    assert_eq!(d.kept().await, 0, "nothing was kept");
    assert_eq!(d.metric("wasmkeep_node_fences_total").await, 0);
    assert_eq!(
        owner_record(&d.shared, "x").await.unwrap(),
        (Some("a".to_owned()), generation),
        "a still holds x, never taken over"
    );
}

/// A node that is alive, and renews its lease, but refuses this node's
/// connections: the requests after the one that found it out are kept only
/// until its next lease write shows it alive, then answered as without
/// the wait. Nobody waits out the bound, and nobody takes its actors.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_that_is_alive_but_refuses_connections_is_not_waited_out() {
    const DID_NOT_ANSWER: &str = "the actor's node did not answer; retry";
    let d = duo_with(KEPT, 100, "t", test_actor_wasm(), true).await;
    let r = send(d.a(), "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    let generation = owner_record(&d.shared, "x").await.unwrap().1;
    d.proxy.as_ref().unwrap().refuse_connections().await;

    // The first GET finds the refusal out and marks a; one after it is
    // kept, until b lists a lease write of a later than the refusal. Each
    // gets the answer of a refused connection, long before the wait's
    // bound.
    let mut asked = 0;
    while d.waits("request", "owner_alive").await == 0 {
        asked += 1;
        assert!(asked <= 20, "no request was kept and then released");
        let started = std::time::Instant::now();
        let r = send(d.b.addr, "GET", "/actor/t/x/durable", "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.retry_after.as_deref()),
            (503, DID_NOT_ANSWER, Some("1")),
        );
        assert!(
            started.elapsed() < KEPT / 2,
            "a live owner was waited for {:?}",
            started.elapsed()
        );
    }
    assert!(
        asked >= 2,
        "the request that found the refusal out was kept"
    );
    for outcome in ["served", "forwarded", "expired", "answered_other"] {
        assert_eq!(d.waits("request", outcome).await, 0, "{outcome}");
    }

    // a lost nothing: it still holds x at the same generation, was never
    // fenced, and serves what reaches it.
    assert_eq!(d.metric("wasmkeep_node_fences_total").await, 0);
    assert_eq!(d.metric("wasmkeep_failovers_total").await, 0);
    assert_eq!(
        owner_record(&d.shared, "x").await.unwrap(),
        (Some("a".to_owned()), generation),
        "a still holds x, never taken over"
    );
    let r = send(d.a(), "GET", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("a"), "1")
    );
}

/// A node an operator fenced is waited for like a dead one: its actors are
/// free a lease period plus grace after its last lease write.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_nodes_actor_is_waited_for() {
    let d = duo(KEPT, 100).await;
    let r = send(d.a(), "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    // As `wasmkeep cluster fence a` does.
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&d.shared), "");
    wasmkeep_cluster::node_lease::operator_fence(
        &bucket,
        &WallClock,
        "nodes/a",
        wasmkeep_cluster::node_lease::FenceCreate::by_client(
            wasmkeep_cluster::node_lease::CREATED_FENCE_AHEAD_MS,
        ),
    )
    .await
    .unwrap();
    let last_write = d.a_last_wrote_ms().await;
    // b lists the fence.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let r = send(d.b.addr, "GET", "/actor/t/x/durable", "").await;
    let answered = now_ms();
    assert_eq!(
        (r.status, r.node.as_deref(), r.body.trim()),
        (200, Some("b"), "1")
    );
    assert!(
        answered > last_write + FREE_AFTER_MS,
        "served {} ms after a's last lease write",
        answered - last_write
    );
    assert_eq!(d.waits("request", "served").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn held_upgrade_does_not_reserve_a_socket_session() {
    use tokio_tungstenite::connect_async;
    let mut d = duo_with(KEPT, 100, "chat", chat_wasm(), false).await;
    let (alice, _) = connect_async(format!("ws://{}/actor/chat/lobby", d.a()))
        .await
        .unwrap();
    d.b_can_fence_a(false);
    d.kill_a().await;
    d.a_left_the_view("/actor/chat/lobby").await;
    let addr = d.b.addr;
    let upgrade =
        tokio::spawn(async move { connect_async(format!("ws://{addr}/actor/chat/lobby")).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!upgrade.is_finished(), "upgrade must still be held");
    assert_eq!(
        d.b.service.socket_sessions(),
        0,
        "held upgrades have no transport"
    );
    upgrade.abort();
    let _ = upgrade.await;
    drop(alice);
}

/// A kept request asks for its actor again by a read of the record, which the
/// bucket holds here; then the node stops. The wait ends with its own answer
/// and is counted as ended by the stop, and the actor is not taken. A try that
/// went on until that read is given up would go to the mailbox next, and get
/// another answer. The time is not the proof (`Ticket::route`'s unit test has
/// it): the limit below only stops a test that hangs.
///
/// `remembered`: another request asked b for the actor right before, so this one is
/// kept by what b remembers of the owner, and reads the record for the first time when it
/// asks again.
async fn a_kept_try_ends_with_the_node(upgrade: bool, remembered: bool) {
    // A read is given up after 1.5 s.
    let lease = LeaseConfig::new(5_000, 500, 500, 100).unwrap();
    let wait = Duration::from_secs(25);
    let mut d = duo_leased(wait, 100, "t", test_actor_wasm(), false, lease).await;
    let r = send(d.a(), "GET", "/actor/t/x/visit", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    // Nothing frees x, so no kept request asks for it again, until the read is held.
    d.b_can_fence_a(false);
    d.kill_a().await;
    d.a_left_the_view("/actor/t/x/durable").await;

    let head = if upgrade {
        "GET /actor/t/x HTTP/1.1\r\nHost: t\r\nUpgrade: websocket\r\n\
         Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    } else {
        "GET /actor/t/x/visit HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
    };
    let b = d.b.addr;
    let ask = || tokio::spawn(async move { exchange(b, head).await });
    if remembered {
        let first = ask();
        d.keeps(1).await;
        first.abort();
        d.keeps(0).await;
    }
    let mut kept = ask();
    d.keeps(1).await;
    let (entered, asked_again) = oneshot::channel();
    let (release, held) = oneshot::channel();
    *d.fb.hold_next_get_of.lock().unwrap() = Some(HeldRequest {
        key: test_key(Family::Owners, "t/x"),
        entered,
        release: held,
    });
    d.b_can_fence_a(true);
    tokio::select! {
        asked = asked_again => asked.unwrap(),
        r = &mut kept => {
            let r = r.unwrap();
            let how = d.ended().await;
            panic!("ended before it asked again: {} {} {how:?}", r.status, r.body.trim());
        }
        () = tokio::time::sleep(Duration::from_secs(20)) => panic!("never asked for again"),
    }
    let kind = if upgrade { "websocket" } else { "request" };
    assert_eq!(d.waits(kind, "shutdown").await, 0);
    let stopped = std::time::Instant::now();
    drop(d.b._stop.stop.take());
    let r = kept.await.unwrap();
    let took = stopped.elapsed();
    assert_eq!(
        (r.status, r.body.trim(), r.retry_after.as_deref()),
        (503, NOT_REACHABLE, Some("1")),
        "after {took:?}"
    );
    assert!(took < Duration::from_secs(5), "after {took:?}");
    assert_eq!(d.waits(kind, "shutdown").await, 1);
    assert_eq!(
        lease_holder(&d.shared, "x").await.as_deref(),
        Some("a"),
        "b took it all the same"
    );
    let _ = release.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_requests_try_ends_with_the_node() {
    a_kept_try_ends_with_the_node(false, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_try_of_a_request_kept_by_a_remembered_owner_ends_with_the_node() {
    a_kept_try_ends_with_the_node(false, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_upgrades_try_ends_with_the_node() {
    a_kept_try_ends_with_the_node(true, false).await;
}

/// `wasmkeep_early_objects_total` for `outcome`, all nodes of this process.
pub(super) async fn early_objects(metrics: SocketAddr, outcome: &str) -> u64 {
    let page = get_raw(metrics, "/metrics").await.1;
    let series = format!("wasmkeep_early_objects_total{{outcome=\"{outcome}\"}} ");
    let line = page.lines().find_map(|l| l.strip_prefix(&series));
    line.unwrap().trim().parse().unwrap()
}

/// Five durable writes on a, which then dies; a write asked of b until it is
/// acknowledged, though none is ever kept: `meanwhile` runs once b has read
/// the whole history early (the snapshot and the segments).
async fn written_after_the_death(duo: &mut Duo, meanwhile: impl AsyncFnOnce(&Duo)) {
    let path = "/actor/t/early/durable";
    for _ in 0..5 {
        let r = send(duo.a(), "POST", path, "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    // All but the last segment.
    let objects = actor_keys(&duo.shared, "early").await.len() as u64 - 1;
    duo.kill_a().await;
    let started = std::time::Instant::now();
    let mut meanwhile = Some(meanwhile);
    loop {
        let r = send(duo.b.addr, "POST", path, "").await;
        if r.status == 200 {
            assert_eq!(r.body.trim(), "6", "a write was lost or made twice");
            assert!(meanwhile.is_none(), "taken before it was read early");
            return;
        }
        assert_eq!(r.status, 503, "{}", r.body);
        if early_objects(duo.metrics, "read").await >= objects
            && let Some(meanwhile) = meanwhile.take()
        {
            meanwhile(duo).await;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "never taken");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A write is refused at once while its actor's node is suspected dead, and
/// that alone has the history read: the restore then uses what was read.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_uses_the_history_read_while_its_owner_was_suspected() {
    let lease = LeaseConfig::new(3_000, 500, 500, 100).unwrap();
    let mut duo = duo_leased(KEPT, 100, "t", test_actor_wasm(), false, lease).await;
    written_after_the_death(&mut duo, async |_| {}).await;
    let (read, used) = (
        early_objects(duo.metrics, "read").await,
        early_objects(duo.metrics, "used").await,
    );
    assert_eq!(used, read, "of {read} objects read early");
    // The last segment alone was read by the restore.
    let page = get_raw(duo.metrics, "/metrics").await.1;
    let read = page
        .lines()
        .find_map(|l| l.strip_prefix("wasmkeep_restore_read_seconds_count "));
    assert_eq!(read.unwrap().trim(), "1");
}

/// An actor whose history has 10,000 objects more, of a dead owner's branch, with
/// snapshots above everything the last owner wrote: the restore, which lists them all
/// in parts, finds the acknowledged writes.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_history_is_restored_whole() {
    taken_over_with_a_long_history(Arc::new(InMemory::new()), 10_000).await;
}

/// The same through a real S3 API, whose pages the parts of the listing begin and end
/// in. `cargo nextest` with `--no-capture` prints what the listing took.
#[tokio::test(flavor = "multi_thread")]
async fn s3_a_long_history_is_restored_whole() {
    s3::run("long-history", async |store| {
        // Fewer than below: the S3 server of the tests is one process, and lists slowly.
        taken_over_with_a_long_history(store, 6_000).await;
    })
    .await;
}

/// The takeover from `store`, whose listings take long enough for their parts to be asked
/// for side by side.
async fn taken_over_with_a_long_history(store: Arc<dyn ObjectStore>, more: u64) {
    // Keep the restore error when a slow S3 fixture misses the takeover
    // deadline; aggregate metrics also include the deliberately stopped owner.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            "wasmkeep_server::replica::restore=info,wasmkeep_server::actor::state=warn",
        )
        .with_test_writer()
        .try_init();
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let far = ThrottleConfig {
        wait_list_per_call: Duration::from_millis(150),
        ..Default::default()
    };
    let shared: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(store, far));
    let (shared, log) = listings::Counted::over(&shared);
    use object_store::ObjectStoreExt as _;
    let lease = LeaseConfig::new(3_000, 500, 500, 100).unwrap();
    let mut duo = duo_on(shared, KEPT, 100, "t", test_actor_wasm(), false, lease).await;
    let path = "/actor/t/early/durable";
    for _ in 0..5 {
        // A slow bucket and these short leases: refused before it ran, it may be sent again.
        let r = send_runnable(duo.a(), "POST", path, "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let history = test_key(Family::History, "t/early");
    let mut keys = Vec::new();
    for txid in 1_000..1_000 + more {
        // A position of its own for each, below every real generation.
        keys.push(format!("wal/{txid:016x}-{:016x}-{:016x}.ltx", 0, 0));
        if txid.is_multiple_of(100) {
            keys.push(format!("snapshot/{txid:016x}-{:016x}.ltx", 0));
        }
    }
    let put = async |key: String| {
        let key = object_store::path::Path::from(format!("{history}/{key}"));
        duo.shared.put(&key, "x".into()).await.unwrap();
    };
    // Populate history without flooding the same S3 server that renews
    // these live nodes' three-second leases. This tests restore, not load.
    futures_util::StreamExt::for_each_concurrent(futures_util::stream::iter(keys), 8, put).await;
    let ready = tokio::time::timeout(
        Duration::from_secs(3),
        get_raw(duo.b.addr, "/_wasmkeep/ready"),
    )
    .await
    .expect("survivor readiness did not answer after history setup");
    assert_eq!(
        ready.0,
        200,
        "history setup left the survivor unready: {}; {}",
        ready.1,
        history_takeover_state(&duo).await
    );
    let before = log.len();
    duo.kill_a().await;
    let started = std::time::Instant::now();
    loop {
        let r = send(duo.b.addr, "POST", path, "").await;
        if r.status == 200 {
            assert_eq!(r.body.trim(), "6", "a write was lost or made twice");
            break;
        }
        assert_eq!(r.status, 503, "{}", r.body);
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "never taken; last response: {}; {}",
            r.body,
            history_takeover_state(&duo).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Of this history alone: a node lists the heartbeats and more meanwhile.
    let requests = log.since(before);
    let of_history = |r: &&listings::Logged| {
        r.op == listings::Op::List && r.key.starts_with(&history.to_string())
    };
    let listings = requests.iter().filter(of_history).count();
    // What the metric says beside the same listing page after page.
    let started = std::time::Instant::now();
    let keys = actor_keys(&duo.shared, "early").await.len();
    let serial = started.elapsed();
    let page = get_raw(duo.metrics, "/metrics").await.1;
    let of_list = |l: &&str| l.contains("part=\"list\"") && !l.contains("_bucket");
    let listing: Vec<_> = page.lines().filter(of_list).collect();
    eprintln!("{keys} keys: {serial:?} page after page; {listing:?}");
    let bounds = page.lines().filter(|l| l.contains("part=\"list\",le="));
    eprintln!("{}", bounds.collect::<Vec<_>>().join("\n"));
    eprintln!("{listings} listings of the history");
    assert!(
        listings > 5,
        "{listings} listings of the history: not in parts"
    );
}

/// Bounded evidence for a failed fixture or takeover, before cleanup
/// removes the bucket state. Successful runs need no extra polling.
async fn history_takeover_state(duo: &Duo) -> String {
    let evidence = async {
        let (ready, owner, metrics) = tokio::join!(
            get_raw(duo.b.addr, "/_wasmkeep/ready"),
            lease_holder_of(&duo.shared, "t", "early"),
            get_raw(duo.metrics, "/metrics"),
        );
        let metrics: Vec<_> = metrics
            .1
            .lines()
            .filter(|line| {
                line.starts_with("wasmkeep_node_lease_failures_total")
                    || line.starts_with("wasmkeep_restore_failures_total")
                    || line.starts_with("wasmkeep_restore_part_seconds_sum")
                    || line.starts_with("wasmkeep_takeover_seconds_count")
            })
            .collect();
        format!(
            "readiness {ready:?}; owner {owner:?}; {}",
            metrics.join("; ")
        )
    };
    tokio::time::timeout(Duration::from_secs(3), evidence)
        .await
        .unwrap_or_else(|_| "takeover diagnostics timed out".into())
}

/// Objects written again under their keys since they were read early: the
/// listing of the restore shows it, and none of those read early is used.
#[tokio::test(flavor = "multi_thread")]
async fn an_object_that_changed_since_it_was_read_early_is_read_again() {
    use object_store::ObjectStoreExt as _;
    let lease = LeaseConfig::new(3_000, 500, 500, 100).unwrap();
    let mut duo = duo_leased(KEPT, 100, "t", test_actor_wasm(), false, lease).await;
    written_after_the_death(&mut duo, async |duo| {
        for key in actor_keys(&duo.shared, "early").await {
            let key = object_store::path::Path::from(key);
            let bytes = duo.shared.get(&key).await.unwrap().bytes().await.unwrap();
            duo.shared.put(&key, bytes.into()).await.unwrap();
        }
    })
    .await;
    assert_eq!(early_objects(duo.metrics, "used").await, 0);
    assert!(early_objects(duo.metrics, "dropped").await > 0);
}
