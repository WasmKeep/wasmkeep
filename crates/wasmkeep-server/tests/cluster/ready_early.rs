//! Over TLS a node is ready as soon as every live peer trusts its new
//! certificate, and after a period and a half at the latest (ADR 0011,
//! amendment of 2026-12-24).
use super::*;

/// A heartbeat period long enough to tell "at once" from "after the wait" on a
/// loaded machine.
const PERIOD: Duration = Duration::from_secs(2);
const WAIT: Duration = Duration::from_secs(3);

fn slow_pace(config: &mut ActorConfig) {
    let cluster = config.cluster.as_mut().unwrap();
    cluster.heartbeat = PERIOD;
    cluster.lease = LeaseConfig::new(6_000, 500, 500, 100).unwrap();
}

async fn paced(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    let n = node_configured(
        id,
        data,
        store,
        Duration::from_secs(60),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(5),
        "",
        slow_pace,
    )
    .await;
    // `node_configured` leaves a refused start to the test: none here is.
    n.service.node_id_checked().await.unwrap();
    n
}

fn now() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    u64::try_from(since.unwrap().as_millis()).unwrap()
}

/// The node's first heartbeat, by its own date: `node_configured` returns right
/// after it landed, a period before the next.
async fn first_heartbeat(store: &Arc<dyn ObjectStore>, id: &str) -> u64 {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(format!("nodes/{id}"));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    text.lines().nth(2).unwrap().parse().unwrap()
}

/// How long after its first heartbeat `node` was ready.
async fn ready_after(node: &Node, first: u64) -> Duration {
    let deadline = tokio::time::Instant::now() + WAIT * 5;
    while send(node.addr, "GET", "/_wasmkeep/ready", "").await.status != 200 {
        assert!(tokio::time::Instant::now() < deadline, "never ready");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Duration::from_millis(now().saturating_sub(first))
}

/// Keeps a live heartbeat of a node `x` of this app that this test does not run,
/// until the test ends: a real node's that stopped, at addresses where nobody listens, with a
/// cluster listener if `tls`.
async fn silent_peer(store: &Arc<dyn ObjectStore>, tls: bool) {
    use object_store::ObjectStoreExt as _;
    let lines: Vec<String> = {
        let dir = tempfile::tempdir().unwrap();
        let x = node_configured(
            "x",
            dir.path(),
            store,
            Duration::from_secs(60),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(5),
            "",
            |_| {},
        )
        .await;
        let key = object_store::path::Path::from("nodes/x");
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        stop_listening(x).await;
        after_stopped(dir.path()).await;
        text.lines().map(str::to_owned).collect()
    };
    assert!(lines[7].starts_with("https://"), "{lines:?}");
    let store = Arc::clone(store);
    let write = async move || {
        let mut lines = lines.clone();
        lines[2] = now().to_string();
        lines[7] = if tls { "https://127.0.0.1:9" } else { "" }.to_owned();
        if !tls {
            lines[8].clear();
        }
        let body = lines.join("\n") + "\n";
        let key = object_store::path::Path::from("nodes/x");
        store.put(&key, body.into_bytes().into()).await.unwrap();
    };
    write().await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            write().await;
        }
    });
}

/// A node of three restarts: it is ready well before the wait is over, and from
/// that moment every peer takes its calls and reaches it, although its
/// certificate is new.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_node_is_ready_once_its_peers_trust_its_new_certificate() {
    if !over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let (a, b, c) = tokio::join!(
        paced("a", dirs[0].path(), &store),
        paced("b", dirs[1].path(), &store),
        paced("c", dirs[2].path(), &store),
    );
    for n in [&a, &b, &c] {
        let first = now();
        ready_after(n, first).await;
    }
    for (n, actor) in [(&b, "on-b"), (&c, "on-c")] {
        let r = send_runnable(n.addr, "GET", &format!("/actor/t/{actor}/fired"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    stop_listening(a).await;
    after_stopped(dirs[0].path()).await;

    let a = paced("a", dirs[0].path(), &store).await;
    let first = first_heartbeat(&store, "a").await;
    let took = ready_after(&a, first).await;
    // Every way at once, once each: nothing is retried.
    let r = send(a.addr, "GET", "/actor/t/on-a/fired", "").await;
    assert_eq!(r.status, 200, "a's own: {}", r.body);
    let (b_a, c_a, a_b, a_c) = tokio::join!(
        send(b.addr, "GET", "/actor/t/on-a/fired", ""),
        send(c.addr, "GET", "/actor/t/on-a/fired", ""),
        send(a.addr, "GET", "/actor/t/on-b/fired", ""),
        send(a.addr, "GET", "/actor/t/on-c/fired", ""),
    );
    for (way, r) in [
        ("b to a", b_a),
        ("c to a", c_a),
        ("a to b", a_b),
        ("a to c", a_c),
    ] {
        assert_eq!(r.status, 200, "{way}: {}", r.body);
    }
    assert!(
        took < WAIT / 2,
        "ready only {took:?} after its first heartbeat"
    );
}

/// A bucket whose first listing of `nodes/` after a node's first write there fails
/// (`fails`), or whose every read of `nodes/` is late (`late`).
#[derive(Debug)]
struct Nodes {
    inner: Arc<dyn ObjectStore>,
    fails: bool,
    late: Duration,
    /// Set by the first write under `nodes/`, cleared by the listing that fails.
    armed: std::sync::atomic::AtomicBool,
    failed: std::sync::atomic::AtomicUsize,
}

impl Nodes {
    fn new(inner: &Arc<dyn ObjectStore>, fails: bool, late: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            fails,
            late,
            armed: std::sync::atomic::AtomicBool::new(false),
            failed: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl std::fmt::Display for Nodes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Nodes({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Nodes {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use std::sync::atomic::Ordering::SeqCst;
        let put = self.inner.put_opts(p, b, o).await;
        if self.fails && p.as_ref().starts_with("nodes/") && self.failed.load(SeqCst) == 0 {
            self.armed.store(true, SeqCst);
        }
        put
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if p.as_ref().starts_with("nodes/") {
            tokio::time::sleep(self.late).await;
        }
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        use std::sync::atomic::Ordering::SeqCst;
        let nodes = p.is_some_and(|p| p.as_ref().trim_end_matches('/') == "nodes");
        if nodes && self.armed.swap(false, SeqCst) {
            self.failed.fetch_add(1, SeqCst);
            return futures_util::stream::once(async {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "the listing fails".into(),
                })
            })
            .boxed();
        }
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

/// The view after a listing that failed comes from reads by key and shows nobody:
/// it does not make the node ready.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_first_listing_failed_does_not_pass_for_one_alone() {
    if !over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    silent_peer(&store, true).await;
    let failing = Nodes::new(&store, true, Duration::ZERO);
    let bucket: Arc<dyn ObjectStore> = Arc::clone(&failing) as _;
    let dir = tempfile::tempdir().unwrap();
    let a = paced("a", dir.path(), &bucket).await;
    let first = first_heartbeat(&store, "a").await;
    let took = ready_after(&a, first).await;
    assert_eq!(failing.failed.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(took >= WAIT, "ready after {took:?}");
}

/// A client's request with a body, forwarded to a peer that has not read this
/// node's certificate yet (here its reads are late, as those of a node that is just
/// starting): it waits for the peer and runs there, where it was answered 503.
#[tokio::test(flavor = "multi_thread")]
async fn a_forward_waits_until_the_peer_trusts_this_node() {
    if !over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let late: Arc<dyn ObjectStore> = Nodes::new(&store, false, Duration::from_millis(400));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let b = paced("b", db.path(), &late).await;
    let r = send_runnable(b.addr, "GET", "/actor/t/on-b/fired", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let a = paced("a", da.path(), &store).await;
    let request = "POST /actor/t/on-b/fired HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n\
                   Connection: close\r\n\r\nhello";
    // Until a has b in its view; nothing was sent to it before.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut first = exchange(a.addr, request).await;
    while not_in_view(&first) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(2)).await;
        first = exchange(a.addr, request).await;
    }
    assert_eq!(first.status, 200, "{}", first.body);
    assert_eq!(first.node.as_deref(), Some("b"));
}

/// Three nodes started together, first over an empty bucket and then again over the
/// leases they released: through each, from the moment it says it is ready, every
/// actor that a node already holds answers.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_started_together_refuse_nothing_once_ready() {
    if !over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    for round in 0..2 {
        let (a, b, c) = tokio::join!(
            paced("a", dirs[0].path(), &store),
            paced("b", dirs[1].path(), &store),
            paced("c", dirs[2].path(), &store),
        );
        // The actors known to be held, each written down once it answered.
        let held = std::sync::Mutex::new(Vec::<String>::new());
        let through = async |id: &str, n: &Node| {
            ready_after(n, now()).await;
            let own = format!("/actor/t/{id}-{round}/fired");
            let r = send(n.addr, "GET", &own, "").await;
            assert_eq!(r.status, 200, "round {round}, {id}'s first: {}", r.body);
            held.lock().unwrap().push(own);
            let began = tokio::time::Instant::now();
            let mut reached = std::collections::BTreeSet::new();
            while began.elapsed() < PERIOD || reached.len() < 3 {
                assert!(began.elapsed() < WAIT * 5, "{id} reached only {reached:?}");
                let known = held.lock().unwrap().clone();
                for path in known {
                    let r = send(n.addr, "GET", &path, "").await;
                    assert_eq!(r.status, 200, "round {round}, {path} by {id}: {}", r.body);
                    reached.insert(path);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::join!(through("a", &a), through("b", &b), through("c", &c));
        for (n, dir) in [a, b, c].into_iter().zip(&dirs) {
            stop_listening(n).await;
            after_stopped(dir.path()).await;
        }
    }
}

/// No live peer, but one that stopped a moment ago: a whole cluster may be starting
/// again, so a heartbeat period passes first, and no more.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_peers_all_stopped_lately_waits_one_period() {
    if !over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let b = paced("b", db.path(), &store).await;
    stop_listening(b).await;
    after_stopped(db.path()).await;
    let a = paced("a", da.path(), &store).await;
    let first = first_heartbeat(&store, "a").await;
    let took = ready_after(&a, first).await;
    assert!(took >= PERIOD, "ready after {took:?}");
    assert!(took < WAIT, "ready only after {took:?}");
}

/// Alone by a listing made after its first heartbeat: nobody to wait for.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_alone_is_ready_at_once() {
    if !over_tls() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = paced("a", dir.path(), &store).await;
    let first = first_heartbeat(&store, "a").await;
    let took = ready_after(&a, first).await;
    assert!(took < WAIT / 2, "ready only after {took:?}");
}

/// Beside a live peer that never takes the hello, and beside one without a
/// cluster listener, the wait is what it was: not before it, and no longer.
#[tokio::test(flavor = "multi_thread")]
async fn beside_a_peer_that_does_not_answer_a_node_waits_as_before() {
    if !over_tls() {
        return;
    }
    for tls in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        silent_peer(&store, tls).await;
        let dir = tempfile::tempdir().unwrap();
        let a = paced("a", dir.path(), &store).await;
        let first = first_heartbeat(&store, "a").await;
        let took = ready_after(&a, first).await;
        // The first heartbeat is dated just before it lands.
        assert!(
            took >= WAIT,
            "ready after {took:?}, beside one with a listener: {tls}"
        );
        assert!(
            took < WAIT * 2,
            "ready only after {took:?}, beside one with a listener: {tls}"
        );
    }
}

/// A node that starts at once, over the lease of a stop long ago, beside a live peer: from
/// the moment it says that it is ready it takes that peer's calls. It refuses those dated
/// before its start plus the clock skew allowed (3 s here, so that the start itself is much
/// shorter), since the process before it may have run them.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_says_it_is_ready_takes_its_peers_calls() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let start = async |id: &str, dir: &Path| {
        let left = format!(
            "wasmkeep-node 3\nreleased beef\n{}\n{id}\nhttp://{id}\n0.0.0\nt/\n\n\nserving\n\n\n",
            now() - 3_600_000
        );
        let key = object_store::path::Path::from(format!("nodes/{id}"));
        store.put(&key, left.into_bytes().into()).await.unwrap();
        let node = node_configured(
            id,
            dir,
            &store,
            Duration::from_secs(60),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(5),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.heartbeat = PERIOD;
                cluster.lease = LeaseConfig::new(9_000, 5_000, 2_000, 3_000).unwrap();
            },
        )
        .await;
        node.service.node_id_checked().await.unwrap();
        node
    };
    let b = start("b", dirs[1].path()).await;
    ready_after(&b, now()).await;
    let r = send_runnable(b.addr, "GET", "/actor/t/caller/fired", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // b takes a's hello from here on: over TLS, a's own calls depend on that.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let a = start("a", dirs[0].path()).await;
    ready_after(&a, now()).await;
    let r = send(a.addr, "POST", "/actor/t/on-a/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    // Whatever else b may still say of a node it has just met, not this.
    let call = "/actor/t/caller/call?to=t/on-a&path=%2Fdurable";
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let r = send(b.addr, "POST", call, "").await;
        assert!(!r.body.contains("before this node started"), "{}", r.body);
        if r.status == 200 && r.body.trim().ends_with('2') {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{}", r.body);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
