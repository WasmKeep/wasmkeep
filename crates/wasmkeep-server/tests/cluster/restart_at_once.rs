//! A node started again right after a complete stop waits for nothing (ADR 0020,
//! amendment of 2026-12-24); after any other stop it waits as before.
use super::*;

/// The lease's ttl plus grace here: long enough to tell on a loaded machine.
const LAPSE: Duration = Duration::from_millis(6_500);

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
        |config| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.heartbeat = Duration::from_secs(2);
            cluster.lease = LeaseConfig::new(6_000, 500, 500, 100).unwrap();
        },
    )
    .await;
    n.service.node_id_checked().await.unwrap();
    n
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

/// A bucket whose writes of segments hang while `hang` is set.
#[derive(Debug)]
struct Hangs {
    inner: Arc<dyn ObjectStore>,
    hang: std::sync::atomic::AtomicBool,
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
    let hangs = Arc::new(Hangs {
        inner: Arc::clone(&store),
        hang: false.into(),
    });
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
