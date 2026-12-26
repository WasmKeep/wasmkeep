//! A node started again right after a complete stop waits for nothing (ADR 0020,
//! amendment of 2026-12-24); after any other stop it waits as before.
use super::*;
use wasmkeep_server::{FirstRead, first_lease_read};

/// The lease's ttl plus grace here: long enough to tell on a loaded machine.
const LAPSE: Duration = Duration::from_millis(6_500);

async fn paced(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    let n = started(id, data, store, || None).await;
    n.service.node_id_checked().await.unwrap();
    n
}

/// A node whose start check may still run, after the first read that `early` gives.
async fn started(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    early: impl FnOnce() -> Option<Arc<FirstRead>>,
) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(60),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(5),
        "",
        |config| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.heartbeat = Duration::from_secs(2);
            cluster.lease = LeaseConfig::new(6_000, 500, 500, 100).unwrap();
            // These stores send nothing again by themselves.
            cluster.attempts = Some(wasmkeep_server::settle::Settle::new());
            cluster.first_read = early();
        },
    )
    .await
}

/// Reads the lease of node id `a` ahead of its start, as `serve` does while it compiles.
async fn read_ahead(store: &Arc<dyn ObjectStore>) -> Option<Arc<FirstRead>> {
    let early = first_lease_read(Arc::clone(store), String::new(), "a".to_owned()).await;
    assert!(early.is_some());
    early
}

async fn lease(store: &Arc<dyn ObjectStore>, id: &str) -> String {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(format!("nodes/{id}"));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

/// Stops `node`, starts it again at once, and says how long that took, stop included.
async fn again(
    node: Node,
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    meanwhile: impl AsyncFnOnce(),
) -> (Node, Duration) {
    let began = std::time::Instant::now();
    stop_listening(node).await;
    after_stopped(data).await;
    meanwhile().await;
    let node = paced(id, data, store).await;
    (node, began.elapsed())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_started_again_after_a_complete_stop_does_not_wait() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let (mut a, b) = tokio::join!(
        paced("a", dirs[0].path(), &store),
        paced("b", dirs[1].path(), &store),
    );
    settle().await;
    for round in 0..3 {
        // An actor of its own with a write each time, then one more over it at once.
        let path = format!("/actor/t/x-{round}/durable");
        let r = send_runnable(a.addr, "POST", &path, "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        let took;
        (a, took) = again(a, "a", dirs[0].path(), &store, async || {
            let body = lease(&store, "a").await;
            assert!(body.starts_with("wasmkeep-node 3\nreleased "), "{body}");
            assert!(body.contains(" complete="), "{body}");
        })
        .await;
        assert!(took < LAPSE / 2, "round {round}: {took:?}");
        // Never in the lease of a running node.
        assert!(!lease(&store, "a").await.contains("complete="));
        let r = send_runnable(a.addr, "POST", &path, "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    drop((a, b));
}

/// A lease that does not say that the stop was complete, as a node of 0.18 leaves it.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_stop_that_was_not_complete_a_node_waits_as_before() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = paced("a", dir.path(), &store).await;
    let (a, took) = again(a, "a", dir.path(), &store, async || {
        let body = lease(&store, "a").await;
        let without: Vec<String> = body
            .lines()
            .map(|line| {
                let words = line.split(' ').filter(|w| !w.starts_with("complete="));
                words.collect::<Vec<_>>().join(" ")
            })
            .collect();
        let key = object_store::path::Path::from("nodes/a");
        let without = without.join("\n") + "\n";
        assert_ne!(without, body);
        store.put(&key, without.into_bytes().into()).await.unwrap();
    })
    .await;
    // Its last write was up to a period before the stop.
    assert!(took > LAPSE - Duration::from_millis(2_500), "{took:?}");
    drop(a);
}

/// Where the directory cannot be locked, nothing tells that the process before is out of
/// it: the word alone is not enough.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_lock_on_its_directory_a_node_waits_as_before() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".locks"), "a file in the way").unwrap();
    let a = paced("a", dir.path(), &store).await;
    let (_a, took) = again(a, "a", dir.path(), &store, async || {
        assert!(lease(&store, "a").await.contains(" complete="));
    })
    .await;
    assert!(took > LAPSE - Duration::from_millis(2_500), "{took:?}");
}

/// A bucket whose writes of segments hang while `hang` is set, whose DELETEs of an actor's
/// history hang while `hang_deletes` is (`hung` counts them), and which looks for what is
/// read only `reads_after` ms after it was asked.
#[derive(Debug)]
pub(super) struct Hangs {
    inner: Arc<dyn ObjectStore>,
    hang: std::sync::atomic::AtomicBool,
    hang_deletes: Arc<std::sync::atomic::AtomicBool>,
    hung: Arc<std::sync::atomic::AtomicU32>,
    pub(super) reads_after: std::sync::atomic::AtomicU64,
}

impl Hangs {
    pub(super) fn over(store: &Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(store),
            hang: false.into(),
            hang_deletes: Arc::default(),
            hung: Arc::default(),
            reads_after: 0.into(),
        })
    }
}

impl std::fmt::Display for Hangs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hangs({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Hangs {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        while p.as_ref().contains("/wal/") && self.hang.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.inner.put_opts(p, b, o).await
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
        let after = self.reads_after.load(std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(after)).await;
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        use futures_util::StreamExt as _;
        let (hang, hung) = (Arc::clone(&self.hang_deletes), Arc::clone(&self.hung));
        let keys = p.then(move |key| {
            let hangs = hang.load(std::sync::atomic::Ordering::SeqCst)
                && key.as_ref().is_ok_and(|k| k.as_ref().contains("/actors/"));
            let hung = Arc::clone(&hung);
            async move {
                if hangs {
                    hung.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    std::future::pending::<()>().await;
                }
                key
            }
        });
        self.inner.delete_stream(keys.boxed())
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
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

/// A stop whose upload does not end in time releases the lease, as it always did, and
/// does not say that it was complete.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_with_an_upload_under_way_does_not_say_it_was_complete() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let hangs = Hangs::over(&store);
    let bucket: Arc<dyn ObjectStore> = Arc::clone(&hangs) as _;
    let dir = tempfile::tempdir().unwrap();
    let a = paced("a", dir.path(), &bucket).await;
    let r = send_runnable(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    hangs.hang.store(true, std::sync::atomic::Ordering::SeqCst);
    let addr = a.addr;
    let _write = tokio::spawn(async move { send(addr, "POST", "/actor/t/x/durable", "").await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop_listening(a).await;
    after_stopped(dir.path()).await;
    let body = lease(&store, "a").await;
    assert!(body.starts_with("wasmkeep-node 3\nreleased "), "{body}");
    assert!(!body.contains("complete="), "{body}");
}

/// A clean-up of an actor's history whose DELETE never gets an answer costs a stop neither
/// time nor the word: its keys are written by nobody again, and read by nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_does_not_wait_for_a_clean_up_and_is_complete_without_it() {
    for idle_pass in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hangs = Hangs::over(&store);
        let bucket: Arc<dyn ObjectStore> = Arc::clone(&hangs) as _;
        let dir = tempfile::tempdir().unwrap();
        let idle = Duration::from_millis(if idle_pass { 200 } else { 60_000 });
        let a = node_configured(
            "a",
            dir.path(),
            &bucket,
            idle,
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(5),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.heartbeat = Duration::from_secs(2);
                cluster.lease = LeaseConfig::new(6_000, 500, 500, 100).unwrap();
                cluster.attempts = Some(wasmkeep_server::settle::Settle::new());
                cluster.idle_compaction = idle_pass;
                cluster.history_retention = Duration::from_millis(500);
            },
        )
        .await;
        a.service.node_id_checked().await.unwrap();
        for _ in 0..3 {
            let r = send_runnable(a.addr, "POST", "/actor/t/x/durable", "").await;
            assert_eq!(r.status, 200, "{}", r.body);
        }
        hangs
            .hang_deletes
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if !idle_pass {
            // The erase after a delete.
            let r = send_runnable(a.addr, "POST", "/actor/t/x/delete", "").await;
            assert_eq!(r.status, 200, "{}", r.body);
        }
        eventually("a clean-up hangs", async || {
            hangs.hung.load(std::sync::atomic::Ordering::SeqCst) > 0
        })
        .await;
        let began = std::time::Instant::now();
        a.service.shutdown(Duration::from_secs(10)).await;
        let took = began.elapsed();
        assert!(took < Duration::from_secs(4), "{idle_pass}: {took:?}");
        let body = lease(&store, "a").await;
        assert!(body.starts_with("wasmkeep-node 3\nreleased "), "{body}");
        assert!(body.contains(" complete="), "{idle_pass}: {body}");
        stop_listening(a).await;
    }
}

/// Another process under the id of a running node, on a directory of its own, whose first
/// read hangs for longer than a lease lasts: it finds a lease renewed a moment ago, and
/// takes nothing from the node that runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_read_that_hangs_takes_no_running_nodes_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = paced("a", dirs[0].path(), &store).await;
    let slow = Hangs::over(&store);
    let ms = u64::try_from(LAPSE.as_millis()).unwrap() + 500;
    slow.reads_after
        .store(ms, std::sync::atomic::Ordering::SeqCst);
    let slow: Arc<dyn ObjectStore> = slow;
    let other = started("a", dirs[1].path(), &store, || {
        // Right before the check begins, not before what the test's start compiles.
        let now = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| now.block_on(read_ahead(&slow)))
    })
    .await;
    let refused = other.service.node_id_checked().await.unwrap_err();
    assert!(refused.contains("changed (advertised at"), "{refused}");
    let r = send_runnable(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
}

/// A node that is started while the one before still runs, and only compiles while that one
/// renews its lease and stops: it waits for what a stop that was not complete left, and for
/// nothing after a complete one.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_after_the_first_read_is_waited_for_as_one_before_it() {
    for complete in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hangs = Hangs::over(&store);
        let bucket: Arc<dyn ObjectStore> = Arc::clone(&hangs) as _;
        let dir = tempfile::tempdir().unwrap();
        let a = paced("a", dir.path(), &bucket).await;
        let early = read_ahead(&store).await;
        // As long as the whole wait of that first read.
        tokio::time::sleep(LAPSE).await;
        let addr = a.addr;
        hangs
            .hang
            .store(!complete, std::sync::atomic::Ordering::SeqCst);
        let write = tokio::spawn(async move { send(addr, "POST", "/actor/t/x/durable", "").await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        stop_listening(a).await;
        after_stopped(dir.path()).await;
        let body = lease(&store, "a").await;
        assert!(body.starts_with("wasmkeep-node 3\nreleased "), "{body}");
        assert_eq!(body.contains(" complete="), complete, "{body}");
        let written: u64 = body.lines().nth(2).unwrap().parse().unwrap();
        let a = started("a", dir.path(), &store, || early).await;
        a.service.node_id_checked().await.unwrap();
        let now = std::time::UNIX_EPOCH.elapsed().unwrap();
        let since = now.saturating_sub(Duration::from_millis(written));
        assert_eq!(since < LAPSE, complete, "{since:?}");
        write.abort();
    }
}
