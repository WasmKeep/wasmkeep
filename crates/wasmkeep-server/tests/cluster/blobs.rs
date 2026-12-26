//! Files of actors and of the front (ADR 0030, slice B1) on a cluster: the
//! calls of `wasmkeep:actor/blobs` reach the bucket under the app's root and
//! epoch, each caller in its own namespace, from whichever node runs it.

use super::*;
use object_store::ObjectStoreExt as _;

fn blob_actor_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/blob-actor", "blob_actor"))
}

pub(crate) fn blob_actor() -> &'static [u8] {
    blob_actor_wasm()
}

pub(crate) fn test_front() -> &'static [u8] {
    front_wasm()
}

fn front_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-front", "test_front"))
}

/// A node serving class `blob` (the blob test actor) and the test front,
/// in the cluster sharing `store`.
async fn blob_node(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    blob_node_with(Some((id, store)), data).await
}

/// [`blob_node_with`], or with `None` a node alone.
async fn blob_node_with(cluster: Option<(&str, &Arc<dyn ObjectStore>)>, data: &Path) -> Node {
    class_node(cluster, data, "blob", blob_actor_wasm()).await
}

/// A node serving `class` from `wasm` and the test front; with `None`
/// alone: no bucket, its files on its own disk.
async fn class_node(
    cluster: Option<(&str, &Arc<dyn ObjectStore>)>,
    data: &Path,
    class: &str,
    wasm: &[u8],
) -> Node {
    class_node_with(cluster, data, class, wasm, |_| {}).await
}

/// [`class_node`], its configuration changed by `configure` last.
pub(super) async fn class_node_with(
    cluster: Option<(&str, &Arc<dyn ObjectStore>)>,
    data: &Path,
    class: &str,
    wasm: &[u8],
    configure: impl FnOnce(&mut ActorConfig),
) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        // Ten times the default: writing a file of 17 MiB takes StarlingMonkey 10 to
        // 20 ms of it on a fast machine, and a busy runner went past the 50.
        cpu_budget: Duration::from_millis(500),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    // Node links name this node: from configuration, never a request.
    config.blob_links.base = Some(format!("http://{addr}"));
    if let Some((id, store)) = cluster {
        let mut cluster = super::cluster_config(id, advertised(addr), Arc::clone(store));
        cluster.lease = node_lease();
        cluster.heartbeat = Duration::from_millis(100);
        cluster.failover_wait = Some(Duration::ZERO);
        config.cluster = Some(cluster);
    }
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    configure(&mut config);
    let service = ActorService::new(
        runtime.clone(),
        config,
        vec![(class.into(), component, wasm.to_vec())],
    )
    .unwrap();
    let component = guests::compile(&runtime, front_wasm());
    let front = wasmkeep_server::HttpComponent::new(runtime.clone(), &component)
        .unwrap()
        .with_max_requests(wasmkeep_server::fds::default_front_requests(16));
    let app = wasmkeep_server::App {
        front: Some(front),
        actors: Some(service.clone()),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let stopped = async {
        let _ = stopped.await;
    };
    let served = match cluster_port {
        Some(cluster) => tokio::spawn(wasmkeep_server::serve_with_cluster_listener(
            listener,
            cluster,
            app,
            stopped,
            wasmkeep_server::ServeLimits::default(),
        )),
        None => tokio::spawn(wasmkeep_server::serve(listener, app, stopped)),
    };
    let serving = match cluster {
        Some((id, _)) => Serving::new(stop, Some(served), id, data, &service),
        None => Serving::alone(stop, served, data),
    };
    let _ = service.node_id_checked().await;
    Node {
        addr,
        service,
        _stop: serving,
        cluster: cluster_addr,
    }
}

/// `method path` with `headers` (whole lines) and `body`, sent again while
/// the actor's node is not in view or cannot run it yet (refusals made
/// before the actor's code runs).
async fn call(addr: SocketAddr, method: &str, path: &str, headers: &str, body: &[u8]) -> Reply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        req.extend_from_slice(body);
        let reply = exchange_bytes(addr, &req).await;
        let refused = not_in_view(&reply)
            || (reply.status == 503
                && reply.body.trim() == "this node cannot run the actor now; retry");
        if !refused || tokio::time::Instant::now() >= deadline {
            return reply;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn exchange_bytes(addr: SocketAddr, req: &[u8]) -> Reply {
    exchange_on(TcpStream::connect(addr).await.unwrap(), req).await
}

/// [`exchange_bytes`] from the local address `from` (another loopback
/// address: another client to an `ip` rate-limit key).
async fn exchange_from(from: std::net::IpAddr, addr: SocketAddr, req: &[u8]) -> Reply {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(SocketAddr::new(from, 0)).unwrap();
    exchange_on(socket.connect(addr).await.unwrap(), req).await
}

async fn exchange_on(mut stream: TcpStream, req: &[u8]) -> Reply {
    stream.write_all(req).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let chunked = head.lines().any(|l| {
        l.to_ascii_lowercase()
            .starts_with("transfer-encoding: chunked")
    });
    let header = |name: &str| {
        head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
        })
    };
    Reply {
        status,
        node: header("x-wasmkeep-node"),
        retry_after: header("retry-after"),
        head: head.to_owned(),
        body: if chunked {
            dechunk(body)
        } else {
            body.to_owned()
        },
    }
}

/// The ETag in a `put` answer, `ok ETAG SIZE TYPE`.
fn etag_of(reply: &Reply) -> String {
    let words: Vec<&str> = reply.body.split_whitespace().collect();
    assert_eq!(words.first(), Some(&"ok"), "{}", reply.body);
    words[1].to_owned()
}

fn listed(reply: &Reply) -> (Vec<String>, String) {
    assert_eq!(reply.status, 200, "{}", reply.body);
    let mut keys = Vec::new();
    let mut next = String::new();
    for line in reply.body.lines() {
        match line.strip_prefix("next=") {
            Some(n) => next = n.to_owned(),
            None => keys.push(line.split(' ').next().unwrap().to_owned()),
        }
    }
    (keys, next)
}

const A: &str = "/actor/blob/alice";

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_keeps_files_in_the_bucket_with_conditions_and_listings() {
    an_actor_keeps_files_in_the_bucket_with_conditions_and_listings_on(Arc::new(InMemory::new()))
        .await;
}

async fn an_actor_keeps_files_in_the_bucket_with_conditions_and_listings_on(
    store: Arc<dyn ObjectStore>,
) {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = blob_node("a", d1.path(), &store).await;
    let b = blob_node("b", d2.path(), &store).await;
    settle().await;

    let put = call(
        a.addr,
        "PUT",
        &format!("{A}/b/photos/1.txt?type=text/plain"),
        "If-None-Match: *\r\n",
        b"hello",
    )
    .await;
    assert_eq!(put.status, 200, "{}", put.body);
    let first = etag_of(&put);
    // Read from either node: the owner runs it, the files are the bucket's.
    for node in [&a, &b] {
        let r = call(node.addr, "GET", &format!("{A}/b/photos/1.txt"), "", b"").await;
        assert_eq!((r.status, r.body.as_str()), (200, "hello"));
        let r = call(node.addr, "GET", &format!("{A}/head/photos/1.txt"), "", b"").await;
        assert_eq!(r.body, format!("5 text/plain {first}"));
    }
    // Each condition.
    let r = call(
        a.addr,
        "PUT",
        &format!("{A}/b/photos/1.txt"),
        "If-None-Match: *\r\n",
        b"x",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (409, "err:conflict"));
    let r = call(
        a.addr,
        "PUT",
        &format!("{A}/b/photos/1.txt"),
        "If-Match: \"other\"\r\n",
        b"x",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (409, "err:conflict"));
    let r = call(
        a.addr,
        "PUT",
        &format!("{A}/b/photos/1.txt"),
        &format!("If-Match: {first}\r\n"),
        b"second",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_ne!(etag_of(&r), first);
    let r = call(b.addr, "GET", &format!("{A}/b/photos/1.txt"), "", b"").await;
    assert_eq!(r.body, "second");
    let r = call(a.addr, "PUT", &format!("{A}/b/photos/1.txt"), "", b"third").await;
    assert_eq!(r.status, 200, "{}", r.body);

    // Listings by prefix and by page.
    for k in ["photos/2.txt", "photos/3.txt", "docs/a", "photo"] {
        let r = call(a.addr, "PUT", &format!("{A}/b/{k}"), "", k.as_bytes()).await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let r = call(b.addr, "GET", &format!("{A}/list?prefix=photos/"), "", b"").await;
    assert_eq!(
        listed(&r),
        (
            vec![
                "photos/1.txt".into(),
                "photos/2.txt".into(),
                "photos/3.txt".into()
            ],
            "-".into()
        )
    );
    let r = call(b.addr, "GET", &format!("{A}/list?prefix=photo"), "", b"").await;
    assert_eq!(listed(&r).0.len(), 4);
    let r = call(a.addr, "GET", &format!("{A}/list?limit=2"), "", b"").await;
    assert_eq!(
        listed(&r),
        (vec!["docs/a".into(), "photo".into()], "photo".into())
    );
    let r = call(
        a.addr,
        "GET",
        &format!("{A}/list?limit=2&after=photo"),
        "",
        b"",
    )
    .await;
    assert_eq!(
        listed(&r),
        (
            vec!["photos/1.txt".into(), "photos/2.txt".into()],
            "photos/2.txt".into()
        )
    );
    let r = call(
        a.addr,
        "GET",
        &format!("{A}/list?limit=2&after=photos/2.txt"),
        "",
        b"",
    )
    .await;
    assert_eq!(listed(&r), (vec!["photos/3.txt".into()], "-".into()));

    // Delete, twice.
    for _ in 0..2 {
        let r = call(b.addr, "DELETE", &format!("{A}/b/docs/a"), "", b"").await;
        assert_eq!((r.status, r.body.as_str()), (200, "ok"));
    }
    let r = call(a.addr, "GET", &format!("{A}/b/docs/a"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (404, "none"));

    // Keys outside the alphabet or the segment rule never reach the bucket.
    for key in ["a//b", "..", "a/../b", "%2E%2E"] {
        let r = call(a.addr, "PUT", &format!("{A}/b/{key}"), "", b"x").await;
        assert_eq!(r.status, 400, "{key}: {}", r.body);
        assert!(r.body.starts_with("err:invalid-key:"), "{}", r.body);
    }

    // Where they are: the app's root, the default epoch, the hashed name,
    // the incarnation the actor drew at its creation.
    let keys = bucket_keys(&store).await;
    let epoch = wasmkeep_server::blobs::epoch(None, None);
    let id = sha256_hex(b"alice");
    let life = incarnations(&store, "alice").await.remove(0);
    assert!(wasmkeep_cluster::blob_sweep::is_incarnation(&life) && life != "0");
    let root = format!("state/default/default/blobs/{epoch}/blob/{id}/{life}/");
    let files: Vec<&String> = keys.iter().filter(|k| k.contains("/blobs/")).collect();
    assert_eq!(files.len(), 4, "{files:?}");
    assert!(files.iter().all(|k| k.starts_with(&root)), "{files:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn whole_file_calls_stop_at_16_mib_and_streams_go_further() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = blob_node("a", d.path(), &store).await;
    settle().await;
    let n: u64 = 16 * 1024 * 1024 + 10;
    let r = call(
        a.addr,
        "POST",
        &format!("{A}/stream/big?n={n}&chunk=1048576"),
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.clone()), (200, format!("ok {n}")));
    let r = call(a.addr, "GET", &format!("{A}/b/big"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (413, "err:too-large"));
    let sum = |range: std::ops::Range<u64>| range.map(|i| i % 251).sum::<u64>();
    let r = call(a.addr, "GET", &format!("{A}/stream/big"), "", b"").await;
    assert_eq!(r.body, format!("size={n} read={n} sum={}", sum(0..n)));
    let r = call(
        a.addr,
        "GET",
        &format!("{A}/stream/big?start=1000&len=5000"),
        "",
        b"",
    )
    .await;
    assert_eq!(
        r.body,
        format!("size={n} read=5000 sum={}", sum(1000..6000))
    );
    let r = call(a.addr, "GET", &format!("{A}/head/big"), "", b"").await;
    assert!(
        r.body
            .starts_with(&format!("{n} application/octet-stream ")),
        "{}",
        r.body
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_and_actors_each_see_only_their_own_files() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = blob_node("a", d1.path(), &store).await;
    let b = blob_node("b", d2.path(), &store).await;
    settle().await;
    // The same key in four namespaces: the front (on either node: its
    // requests run where they land), and three actors.
    let writers = [
        (a.addr, "/b/k".to_owned(), "front"),
        (a.addr, "/actor/blob/alice/b/k".to_owned(), "alice"),
        (b.addr, "/actor/blob/bob/b/k".to_owned(), "bob"),
        (b.addr, "/actor/blob/al%20ice/b/k".to_owned(), "spaced"),
    ];
    for (addr, path, body) in &writers {
        let r = call(*addr, "PUT", path, "", body.as_bytes()).await;
        assert_eq!(r.status, 200, "{path}: {}", r.body);
    }
    for (_, path, body) in &writers {
        for node in [&a, &b] {
            let r = call(node.addr, "GET", path, "", b"").await;
            assert_eq!((r.status, r.body.as_str()), (200, *body), "{path}");
        }
        let list = path.replace("/b/k", "/list");
        let r = call(a.addr, "GET", &list, "", b"").await;
        assert_eq!(listed(&r), (vec!["k".into()], "-".into()), "{list}");
    }
    // The front's namespace is its own, never a class.
    let keys = bucket_keys(&store).await;
    let epoch = wasmkeep_server::blobs::epoch(None, None);
    assert!(
        keys.contains(&format!(
            "state/default/default/blobs/{epoch}/_front/main/0/k"
        )),
        "{keys:?}"
    );
    assert_eq!(keys.iter().filter(|k| k.contains("/blobs/")).count(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_epoch_follows_the_apps_markers() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
    let local = wasmkeep_server::local_app_dir(d.path(), "acme", "shop");
    let none = app.prepare_local(&local).await.unwrap();
    assert_eq!(none, wasmkeep_server::blobs::epoch(None, None));
    for (marker, body) in [("recreated", "r1"), ("restored", "s1")] {
        store
            .put(
                &object_store::path::Path::from(format!("apps/acme/shop/{marker}")),
                body.as_bytes().to_vec().into(),
            )
            .await
            .unwrap();
    }
    let both = app.prepare_local(&local).await.unwrap();
    assert_eq!(
        both,
        wasmkeep_server::blobs::epoch(Some(b"r1"), Some(b"s1"))
    );
    assert_ne!(both, none);
    // Read again, the same markers give the same epoch.
    assert_eq!(app.prepare_local(&local).await.unwrap(), both);
}

/// Writes outside a request: from `on-init` and `on-alarm`, on `node`.
async fn writes_without_a_request(node: &Node) {
    let r = call(node.addr, "GET", "/actor/blob/init-x/b/from-init", "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "from-init"));
    let r = call(node.addr, "POST", "/actor/blob/alarmed/alarm", "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "set"));
    eventually("on-alarm wrote its file", async || {
        let r = call(
            node.addr,
            "GET",
            "/actor/blob/alarmed/b/from-alarm",
            "",
            b"",
        )
        .await;
        r.status == 200 && r.body == "from-alarm"
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_writes_from_on_init_and_on_alarm() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = blob_node("a", d.path(), &store).await;
    settle().await;
    writes_without_a_request(&a).await;
}

/// A node without a bucket keeps files on its own disk, under the app's
/// folder, and finds them again when it starts again.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_alone_keeps_files_on_its_disk_across_a_restart() {
    if over_tls() {
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let node = blob_node_with(None, d.path()).await;
    writes_without_a_request(&node).await;
    for (path, body) in [("/actor/blob/alice/b/k", "alice"), ("/b/k", "front")] {
        let r = call(
            node.addr,
            "PUT",
            path,
            "If-None-Match: *\r\n",
            body.as_bytes(),
        )
        .await;
        assert_eq!(r.status, 200, "{path}: {}", r.body);
        let r = call(node.addr, "PUT", path, "If-None-Match: *\r\n", b"again").await;
        assert_eq!(r.status, 409, "{path}: {}", r.body);
    }
    let r = call(
        node.addr,
        "POST",
        "/actor/blob/alice/stream/s?n=300000",
        "",
        b"",
    )
    .await;
    assert_eq!(r.body, "ok 300000");
    stop_listening(node).await;

    let node = blob_node_with(None, d.path()).await;
    for (path, body) in [("/actor/blob/alice/b/k", "alice"), ("/b/k", "front")] {
        let r = call(node.addr, "GET", path, "", b"").await;
        assert_eq!((r.status, r.body.as_str()), (200, body), "{path}");
    }
    let r = call(node.addr, "GET", "/actor/blob/alice/list", "", b"").await;
    assert_eq!(listed(&r), (vec!["k".into(), "s".into()], "-".into()));
    let sum: u64 = (0..300_000u64).map(|i| i % 251).sum();
    let r = call(node.addr, "GET", "/actor/blob/alice/stream/s", "", b"").await;
    assert_eq!(r.body, format!("size=300000 read=300000 sum={sum}"));
    // On disk under the app's folder and epoch, by namespace; no file is
    // named after a key.
    let epoch = wasmkeep_server::blobs::epoch(None, None);
    let actor = wasmkeep_server::local_app_dir(d.path(), "default", "default")
        .join("blobs")
        .join(&epoch)
        .join("blob")
        .join(sha256_hex(b"alice"));
    // One incarnation, the one the actor's database names.
    let incarnations: Vec<_> = std::fs::read_dir(&actor).unwrap().flatten().collect();
    assert_eq!(incarnations.len(), 1);
    let dir = incarnations[0].path();
    assert!(dir.join("index.db").exists(), "{}", dir.display());
    let files: Vec<_> = std::fs::read_dir(dir.join("f")).unwrap().collect();
    assert_eq!(files.len(), 2);
    assert!(
        walk(d.path())
            .iter()
            .all(|p| p.file_name().is_none_or(|n| n != "k" && n != "s"))
    );
}

fn files_rust_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/files-rust", "files_rust"))
}

/// A guest of another language, built beforehand (its build.sh, or `npm run
/// build` and `npm run build:starlingmonkey` in tests/guests/files-ts); with
/// `WASMKEEP_REQUIRE_LANGS=1` a missing one fails instead of being skipped.
fn files_wasm(file: &str) -> Option<Vec<u8>> {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(file);
    skips::built(&path)
}

const INVALID_KEY: &str = "err:invalid-key: an empty segment";
const NOT_ALLOWED: &str = "err:not-allowed: application/octet-stream is not shown inline: only images, audio, video and plain text";

/// The largest file of [`sdk_contract`]'s node.
const SMALL_LIMIT: u64 = 17 * 1024 * 1024;

/// What an SDK's streams do against the host, the same in each SDK: a file
/// larger than one call takes, written and read in parts; a range; what is not
/// finished, and the limits; and what is still open when its event ends.
async fn parts_contract(node: &Node) {
    let big = 16 * 1024 * 1024 + 7;
    let ended = "err:unavailable: the file ended early: a reader works only within the event that opened it";
    let write = |n: u64, part: u64| format!("/parts/big?n={n}&part={part}");
    for (method, path, condition, status, want) in [
        ("GET", "/parts/big".to_owned(), "", 404, "none".to_owned()),
        ("POST", write(300_000, 7_000) + "&then=abandon", "", 200, "abandoned".into()),
        ("GET", "/info/big".into(), "", 404, "none".into()),
        ("POST", write(SMALL_LIMIT + 1, 65_536), "", 413, "err:too-large".into()),
        ("GET", "/info/big".into(), "", 404, "none".into()),
        ("POST", write(big, 1_000_000), "", 200, format!("ok {big}")),
        ("GET", "/files/big".into(), "", 413, "err:too-large".into()),
        ("GET", "/parts/big?part=65536".into(), "", 200, format!("{big} {big} good")),
        (
            "GET",
            "/parts/big?part=5000&start=100&len=70000".into(),
            "",
            200,
            format!("{big} 70000 good"),
        ),
        (
            "GET",
            format!("/parts/big?part=5000&start={}", big - 10),
            "",
            200,
            format!("{big} 10 good"),
        ),
        (
            "GET",
            format!("/parts/big?start={}", big + 1),
            "",
            403,
            format!("err:not-allowed: the range starts at {}, past the end of a file of {big} bytes", big + 1),
        ),
        ("POST", write(10, 10), "If-None-Match: *\r\n", 409, "err:conflict".into()),
        ("GET", "/info/big".into(), "", 200, format!("{big} application/octet-stream")),
        (
            "GET",
            "/many/big".into(),
            "",
            200,
            "16 err:not-allowed: at most 16 read streams open at once: read one to its end or drop it first 1".into(),
        ),
        // Open when its event ends: closed, and never taken for the end of the
        // file, or for the file.
        ("GET", "/parts/big?part=1000&then=leave".into(), "", 200, "left".into()),
        ("GET", "/left/read".into(), "", 503, ended.into()),
        ("POST", write(300_000, 7_000) + "&then=leave", "", 200, "left".into()),
        ("GET", "/left/write".into(), "", 403, "err:not-allowed: the upload is closed".into()),
        ("GET", "/info/big".into(), "", 200, format!("{big} application/octet-stream")),
        // An empty file is a file.
        ("POST", "/parts/none?n=0".into(), "", 200, "ok 0".into()),
        ("GET", "/parts/none".into(), "", 200, "0 0 good".into()),
        ("GET", "/parts/a//b".into(), "", 400, INVALID_KEY.into()),
        ("POST", "/parts/a//b?n=1".into(), "", 400, INVALID_KEY.into()),
    ] {
        let r = call(node.addr, method, &format!("/actor/files/parts{path}"), condition, b"").await;
        assert_eq!((r.status, r.body), (status, want), "{method} {path}");
    }
}

/// What an SDK's files calls do against the host, the same in each SDK:
/// conditions, types, a paged listing over several pages, deletes, key
/// refusals and links, each refusal with one text.
async fn sdk_contract(wasm: &[u8]) -> (Node, tempfile::TempDir) {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    // Less than the default, for a file past it.
    let small = |c: &mut ActorConfig| c.max_blob_bytes = SMALL_LIMIT;
    let node = class_node_with(Some(("a", &store)), d.path(), "files", wasm, small).await;
    let f = |p: &str| format!("/actor/files/alice{p}");
    let r = call(
        node.addr,
        "PUT",
        &f("/files/photos/1.txt?type=text/plain"),
        "If-None-Match: *\r\n",
        b"hello",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let etag = etag_of(&r);
    assert!(r.body.ends_with(" 5 text/plain"), "{}", r.body);
    let r = call(
        node.addr,
        "PUT",
        &f("/files/photos/1.txt"),
        "If-None-Match: *\r\n",
        b"x",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (409, "err:conflict"));
    let r = call(
        node.addr,
        "PUT",
        &f("/files/photos/1.txt"),
        "If-Match: \"no\"\r\n",
        b"x",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (409, "err:conflict"));
    let r = call(
        node.addr,
        "PUT",
        &f("/files/photos/1.txt?type=text/plain"),
        &format!("If-Match: {etag}\r\n"),
        b"hello!",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(node.addr, "GET", &f("/files/photos/1.txt"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "hello!"));
    let r = call(node.addr, "GET", &f("/info/photos/1.txt"), "", b"").await;
    assert_eq!(r.body, "6 text/plain");
    for k in [
        "photos/2.txt",
        "photos/3.txt",
        "photos/4.txt",
        "photos/5.txt",
        "docs/a",
    ] {
        let r = call(
            node.addr,
            "PUT",
            &f(&format!("/files/{k}")),
            "",
            k.as_bytes(),
        )
        .await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    // The iterator over pages of two.
    let r = call(node.addr, "GET", &f("/all?prefix=photos/&page=2"), "", b"").await;
    assert_eq!(
        r.body,
        "photos/1.txt\nphotos/2.txt\nphotos/3.txt\nphotos/4.txt\nphotos/5.txt"
    );
    let r = call(node.addr, "GET", &f("/all"), "", b"").await;
    assert_eq!(r.body.lines().count(), 6);
    let r = call(
        node.addr,
        "GET",
        &f("/page?prefix=photos/&limit=2"),
        "",
        b"",
    )
    .await;
    assert_eq!(r.body, "photos/1.txt\nphotos/2.txt\nnext=photos/2.txt");
    let r = call(
        node.addr,
        "GET",
        &f("/page?prefix=photos/&limit=2&after=photos/4.txt"),
        "",
        b"",
    )
    .await;
    assert_eq!(r.body, "photos/5.txt\nnext=-");
    let r = call(node.addr, "DELETE", &f("/files/docs/a"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "ok"));
    let r = call(node.addr, "GET", &f("/files/docs/a"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (404, "none"));
    let r = call(node.addr, "GET", &f("/info/docs/a"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (404, "none"));
    let r = call(node.addr, "PUT", &f("/files/a//b"), "", b"x").await;
    assert_eq!((r.status, r.body.as_str()), (400, INVALID_KEY));
    // Links: a download of a file there, and an upload of a new one.
    for link in ["/link/photos/1.txt", "/upload-link/u/1"] {
        let r = call(node.addr, "GET", &f(link), "", b"").await;
        assert_eq!(r.status, 200, "{link}: {}", r.body);
        link_path(&node, r.body.trim());
    }
    let r = call(node.addr, "GET", &f("/link/a//b"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (400, INVALID_KEY));
    let r = call(node.addr, "GET", &f("/link/photos/1.txt?inline"), "", b"").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(node.addr, "GET", &f("/link/photos/2.txt?inline"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (403, NOT_ALLOWED));
    // A bucket that answers with an error: not known to have happened, and
    // so not `conflict`, with a condition or without one.
    faulty.fail_files.store(true, Ordering::SeqCst);
    for condition in ["", "If-None-Match: *\r\n", "If-Match: \"no\"\r\n"] {
        let r = call(node.addr, "PUT", &f("/files/new"), condition, b"x").await;
        assert_eq!(r.status, 503, "{condition}{}", r.body);
        assert!(r.body.starts_with("err:unavailable: "), "{}", r.body);
    }
    faulty.fail_files.store(false, Ordering::SeqCst);
    let r = call(
        node.addr,
        "PUT",
        &f("/files/new"),
        "If-None-Match: *\r\n",
        b"",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(node.addr, "GET", &f("/files/new"), "", b"").await;
    assert_eq!(
        (r.status, r.body.as_str()),
        (200, ""),
        "an empty file is a file"
    );
    parts_contract(&node).await;
    (node, d)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rust_sdk_keeps_files_and_streams_them() {
    let (node, _data) = sdk_contract(files_rust_wasm()).await;
    let f = |p: &str| format!("/actor/files/alice{p}");
    let n: u64 = 16 * 1024 * 1024 + 7;
    let r = call(
        node.addr,
        "POST",
        &f(&format!("/stream/big?n={n}")),
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.clone()), (200, format!("ok {n}")));
    let r = call(node.addr, "GET", &f("/files/big"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (413, "err:too-large"));
    let sum = |range: std::ops::Range<u64>| range.map(|i| i % 251).sum::<u64>();
    let r = call(node.addr, "GET", &f("/stream/big"), "", b"").await;
    assert_eq!(r.body, format!("read={n} sum={}", sum(0..n)));
    let r = call(
        node.addr,
        "GET",
        &f("/stream/big?start=100&len=70000"),
        "",
        b"",
    )
    .await;
    assert_eq!(r.body, format!("read=70000 sum={}", sum(100..70_100)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_write_left_open_goes_when_its_event_ends() {
    if over_tls() {
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let node = class_node(None, d.path(), "files", files_rust_wasm()).await;
    let spooled = || {
        walk(d.path())
            .into_iter()
            .filter(|p| p.parent().and_then(|p| p.file_name()) == Some("tmp".as_ref()))
            .count()
    };
    let r = call(
        node.addr,
        "POST",
        "/actor/files/alice/stream/open?n=300000&leave=1",
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (200, "left"));
    // Gone once the event ended (the answer may arrive just before), not
    // at the actor's next event.
    for _ in 0..250 {
        if spooled() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        spooled(),
        0,
        "the open write's spool file outlived its event"
    );
    let r = call(node.addr, "GET", "/actor/files/alice/info/open", "", b"").await;
    assert_eq!(r.status, 404, "{}", r.body);
}

/// `on-init` run by an alarm's delivery leaves a streamed write open, then
/// clears the alarm (`then` = `clear`) or moves it later (`later`): the
/// delivery ends there, without `on-alarm` or any `finish`. Init's event
/// still ends: the write's spool file goes then, not at the actor's next
/// event.
async fn init_leaves_a_write_open_then(then: &str) {
    if over_tls() {
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let wasm = files_rust_wasm();
    let node = class_node(None, d.path(), "files", wasm).await;
    let under = |dir: &str| {
        walk(d.path())
            .into_iter()
            .filter(|p| p.iter().any(|c| c == "blobs"))
            .filter(|p| p.parent().and_then(|p| p.file_name()) == Some(dir.as_ref()))
            .count()
    };
    // A new version (same code, a custom section appended): its `on-init`
    // runs in the alarm's delivery. Compiled before the alarm is set, so
    // the alarm cannot run on the old version.
    let mut v2 = wasm.to_vec();
    v2.extend_from_slice(b"\x00\x0a\x07versionv2");
    let component = guests::compile(node.service.runtime(), &v2);
    let r = call(
        node.addr,
        "POST",
        &format!("/actor/files/bob/init-open?n=300000&then={then}&alarm=2000"),
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (200, "armed"));
    node.service
        .replace_class("files", &component, &v2)
        .unwrap();
    // No event reaches the actor until the assertions: any would end
    // init's streams itself. Init's last file says it has run.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while under("f") == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{then}: on-init did not run"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Well within the idle timeout (30 s), which would end them too.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while under("tmp") > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        under("tmp"),
        0,
        "{then}: the write init left open outlived its event"
    );
    // The delivery took the clear/postpone return.
    let r = call(node.addr, "GET", "/actor/files/bob/alarm", "", b"").await;
    let alarm = if then == "clear" { "none" } else { "set" };
    assert_eq!((r.status, r.body.as_str()), (200, alarm));
    let r = call(node.addr, "GET", "/actor/files/bob/info/init-open", "", b"").await;
    assert_eq!(r.status, 404, "{}", r.body);
    let r = call(
        node.addr,
        "GET",
        "/actor/files/bob/files/init-done",
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (200, "done"));
}

#[tokio::test(flavor = "multi_thread")]
async fn init_that_clears_the_alarm_ends_its_open_write() {
    init_leaves_a_write_open_then("clear").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn init_that_postpones_the_alarm_ends_its_open_write() {
    init_leaves_a_write_open_then("later").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_typescript_sdk_keeps_files_on_quickjs() {
    sdk_contract_of("files-ts/files.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_typescript_sdk_keeps_files_on_starlingmonkey() {
    sdk_contract_of("files-ts/files-starlingmonkey.wasm").await;
}

/// [`sdk_contract`] of a guest of another language, if it is built.
async fn sdk_contract_of(file: &str) {
    if let Some(wasm) = files_wasm(file) {
        sdk_contract(&wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_python_sdk_keeps_files() {
    sdk_contract_of("py-fetch/py_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_go_sdk_keeps_files() {
    sdk_contract_of("go-fetch/go_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_go_sdk_keeps_files_on_go_standard() {
    sdk_contract_of("go-fetch/go_fetch-std.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_c_sdk_keeps_files() {
    sdk_contract_of("c-fetch/c_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_zig_sdk_keeps_files() {
    sdk_contract_of("zig-fetch/zig_fetch.wasm").await;
}

/// The path of a node link made for `node`, checked to start with its
/// configured base.
fn link_path(node: &Node, url: &str) -> String {
    let base = format!("http://{}", node.addr);
    let path = url
        .strip_prefix(&base)
        .unwrap_or_else(|| panic!("{url} is not under {base}"));
    assert!(path.starts_with("/_wasmkeep/blobs/v1/"), "{path}");
    path.to_owned()
}

async fn make_link(node: &Node, query: &str) -> String {
    // A forged Host never reaches a link.
    let r = call(
        node.addr,
        "GET",
        &format!("{A}{query}"),
        "Host: evil.example\r\n",
        b"",
    )
    .await;
    assert_eq!(r.status, 200, "{query}: {}", r.body);
    let url = r
        .body
        .split_whitespace()
        .find(|w| w.starts_with("http"))
        .unwrap()
        .to_owned();
    link_path(node, &url)
}

#[tokio::test(flavor = "multi_thread")]
async fn download_links_serve_the_file_with_the_headers_of_section_8() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = blob_node("a", d1.path(), &store).await;
    let b = blob_node("b", d2.path(), &store).await;
    settle().await;
    for (key, ty, body) in [
        ("doc.html", "text/html", "<script>alert(1)</script>"),
        ("pic.png", "image/png", "PNG"),
        ("pic.svg", "image/svg+xml", "<svg/>"),
    ] {
        let r = call(
            a.addr,
            "PUT",
            &format!("{A}/b/{key}?type={ty}"),
            "",
            body.as_bytes(),
        )
        .await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    // An attachment: always bytes, under the name asked for.
    let path = make_link(&a, "/link/doc.html?name=report.html").await;
    for node in [&a, &b] {
        let r = call(node.addr, "GET", &path, "", b"").await;
        assert_eq!(
            (r.status, r.body.as_str()),
            (200, "<script>alert(1)</script>")
        );
        for (name, want) in [
            ("content-type", "application/octet-stream"),
            ("x-content-type-options", "nosniff"),
            ("content-security-policy", "sandbox; default-src 'none'"),
            ("cross-origin-resource-policy", "same-origin"),
        ] {
            assert_eq!(r.header(name).as_deref(), Some(want), "{name}");
        }
        assert_eq!(
            r.header("content-disposition").as_deref(),
            Some("attachment; filename=\"report.html\"; filename*=UTF-8''report.html")
        );
        let cache = r.header("cache-control").unwrap();
        assert!(
            cache.starts_with("private, max-age=") && !cache.ends_with("=0"),
            "{cache}"
        );
    }
    // Inline: an image, with its type; never HTML or SVG.
    let path = make_link(&a, "/link/pic.png?inline").await;
    let r = call(b.addr, "GET", &path, "", b"").await;
    assert_eq!(r.status, 200);
    assert_eq!(r.header("content-type").as_deref(), Some("image/png"));
    assert_eq!(r.header("content-disposition").as_deref(), Some("inline"));
    for key in ["doc.html", "pic.svg"] {
        let r = call(a.addr, "GET", &format!("{A}/link/{key}?inline"), "", b"").await;
        assert_eq!(r.status, 403, "{key}: {}", r.body);
        assert!(r.body.starts_with("err:not-allowed:"), "{}", r.body);
    }
    // GET only.
    for method in ["HEAD", "PUT", "POST", "DELETE"] {
        let r = call(a.addr, method, &path, "", b"").await;
        assert_eq!(r.status, 405, "{method}");
    }
    // A changed token, a query, or another path is refused.
    let mut tampered = path.clone().into_bytes();
    let last = tampered.len() - 1;
    tampered[last] = if tampered[last] == b'A' { b'B' } else { b'A' };
    let tampered = String::from_utf8(tampered).unwrap();
    for bad in [
        tampered.as_str(),
        &format!("{path}?x=1"),
        "/_wasmkeep/blobs/v1/",
        "/_wasmkeep/blobs/v1/abc",
    ] {
        let r = call(a.addr, "GET", bad, "", b"").await;
        assert_eq!(r.status, 403, "{bad}: {}", r.body);
    }
    // Expired.
    let path = make_link(&a, "/link/pic.png?secs=1").await;
    assert_eq!(call(a.addr, "GET", &path, "", b"").await.status, 200);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let r = call(a.addr, "GET", &path, "", b"").await;
    assert_eq!(
        (r.status, r.body.as_str()),
        (403, "this link has expired\n")
    );
    // Bounds on a link's life.
    for secs in [0, 3_601] {
        let r = call(
            a.addr,
            "GET",
            &format!("{A}/link/pic.png?secs={secs}"),
            "",
            b"",
        )
        .await;
        assert_eq!(r.status, 403, "{secs}");
    }
    // A link to the file is the file's: deleted, it is gone.
    let path = make_link(&a, "/link/pic.png").await;
    call(a.addr, "DELETE", &format!("{A}/b/pic.png"), "", b"").await;
    assert_eq!(call(b.addr, "GET", &path, "", b"").await.status, 404);
}

/// A node link is held to the app's ingress rules like any client
/// request (#485): the reserved path answers before the usual admission,
/// so it is charged on its own, before storage is read, and no node
/// header a client sends exempts it.
#[tokio::test(flavor = "multi_thread")]
async fn node_links_are_charged_to_the_ingress_rules() {
    let data = tempfile::tempdir().unwrap();
    let a = class_node_with(None, data.path(), "blob", blob_actor_wasm(), |config| {
        config.limits = [(
            "files".to_owned(),
            wasmkeep_server::apps::limits::Policy::parse(
                "GET /_wasmkeep/blobs/*",
                "ip",
                None,
                "1/h",
                1,
            )
            .unwrap(),
        )]
        .into();
    })
    .await;
    let r = call(
        a.addr,
        "PUT",
        &format!("{A}/b/pic.png?type=image/png"),
        "",
        b"PNG",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let path = make_link(&a, "/link/pic.png").await;
    let r = call(a.addr, "GET", &path, "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "PNG"));
    for forged in [
        "",
        "x-wasmkeep-forwarded: 1\r\nx-wasmkeep-app: default/default\r\n",
        "x-wasmkeep-admitted: 127.0.0.1\r\n",
    ] {
        let r = call(a.addr, "GET", &path, forged, b"").await;
        assert_eq!(r.status, 429, "{forged:?}: {}", r.body);
        assert!(r.header("retry-after").is_some(), "{forged:?}");
    }
}

/// An upload link is charged before it takes the body, and each client
/// address has its own budget (#485).
#[tokio::test(flavor = "multi_thread")]
async fn node_link_uploads_are_charged_per_client_address() {
    let data = tempfile::tempdir().unwrap();
    let a = class_node_with(None, data.path(), "blob", blob_actor_wasm(), |config| {
        config.limits = [(
            "files".to_owned(),
            wasmkeep_server::apps::limits::Policy::parse(
                "/_wasmkeep/blobs/*",
                "ip",
                None,
                "1/h",
                1,
            )
            .unwrap(),
        )]
        .into();
    })
    .await;
    let put = |path: &str| {
        format!(
            "PUT {path} HTTP/1.1\r\nHost: t\r\nContent-Type: image/png\r\n\
             Content-Length: 5\r\nConnection: close\r\n\r\nPNGxy"
        )
        .into_bytes()
    };
    let first = make_link(&a, "/upload-link/up/1?size=5&type=image/png").await;
    let second = make_link(&a, "/upload-link/up/2?size=5&type=image/png").await;
    let third = make_link(&a, "/upload-link/up/3?size=5&type=image/png").await;
    let one: std::net::IpAddr = "127.0.0.1".parse().unwrap();
    let other: std::net::IpAddr = "127.0.0.2".parse().unwrap();
    let r = exchange_from(one, a.addr, &put(&first)).await;
    assert_eq!(r.status, 201, "{}", r.body);
    // Spent: refused before the upload is taken.
    let r = exchange_from(one, a.addr, &put(&second)).await;
    assert_eq!(r.status, 429, "{}", r.body);
    let r = call(a.addr, "GET", &format!("{A}/head/up/2"), "", b"").await;
    assert!(!r.body.starts_with("5 image/png "), "{}", r.body);
    // Another client has its own budget. macOS configures no loopback
    // address but 127.0.0.1, so binding 127.0.0.2 fails there (#531): that
    // half runs on Linux only.
    if cfg!(target_os = "macos") {
        return;
    }
    let r = exchange_from(other, a.addr, &put(&third)).await;
    assert_eq!(r.status, 201, "{}", r.body);
}

async fn put_raw(addr: SocketAddr, path: &str, headers: &str, body: &[u8]) -> Reply {
    let mut req = format!("PUT {path} HTTP/1.1\r\nHost: t\r\n{headers}Connection: close\r\n\r\n")
        .into_bytes();
    req.extend_from_slice(body);
    exchange_bytes(addr, &req).await
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_links_create_one_file_of_the_size_and_type_allowed() {
    upload_links_create_one_file_of_the_size_and_type_allowed_on(Arc::new(InMemory::new())).await;
}

async fn upload_links_create_one_file_of_the_size_and_type_allowed_on(store: Arc<dyn ObjectStore>) {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = blob_node("a", d1.path(), &store).await;
    let b = blob_node("b", d2.path(), &store).await;
    settle().await;
    let r = call(
        a.addr,
        "GET",
        &format!("{A}/upload-link/up/1?size=5&type=image/png"),
        "",
        b"",
    )
    .await;
    assert!(r.body.starts_with("PUT http://"), "{}", r.body);
    assert!(r.body.ends_with(" 1"), "one header to send: {}", r.body);
    let path = make_link(&a, "/upload-link/up/1?size=5&type=image/png").await;
    // Refused before the body: another size, another type, none, chunked.
    for (headers, body) in [
        (
            "Content-Type: image/png\r\nContent-Length: 4\r\n",
            &b"PNGx"[..],
        ),
        (
            "Content-Type: image/png\r\nContent-Length: 6\r\n",
            b"PNGxyz",
        ),
        ("Content-Type: text/html\r\nContent-Length: 5\r\n", b"PNGxy"),
        ("Content-Length: 5\r\n", b"PNGxy"),
        (
            "Content-Type: image/png\r\nTransfer-Encoding: chunked\r\n",
            b"5\r\nPNGxy\r\n0\r\n\r\n",
        ),
    ] {
        let r = put_raw(b.addr, &path, headers, body).await;
        assert_eq!(r.status, 400, "{headers:?}: {}", r.body);
    }
    // GET is not what the link allows.
    assert_eq!(call(a.addr, "GET", &path, "", b"").await.status, 405);
    // The right one lands, on any node of the app, once.
    let ok = "Content-Type: image/png\r\nContent-Length: 5\r\n";
    let r = put_raw(b.addr, &path, ok, b"PNGxy").await;
    assert_eq!(r.status, 201, "{}", r.body);
    let r = put_raw(a.addr, &path, ok, b"PNGxy").await;
    assert_eq!(r.status, 412, "{}", r.body);
    let r = call(a.addr, "GET", &format!("{A}/head/up/1"), "", b"").await;
    assert!(r.body.starts_with("5 image/png "), "{}", r.body);
    // Not single-use: deleted, the key can be created again by the link.
    call(a.addr, "DELETE", &format!("{A}/b/up/1"), "", b"").await;
    assert_eq!(put_raw(a.addr, &path, ok, b"PNGxy").await.status, 201);
    // Past its expiry.
    let path = make_link(&a, "/upload-link/up/2?size=1&type=text/plain&secs=1").await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let r = put_raw(
        a.addr,
        &path,
        "Content-Type: text/plain\r\nContent-Length: 1\r\n",
        b"x",
    )
    .await;
    assert_eq!(r.status, 403, "{}", r.body);
    // What a link may allow: a checked type, a size within the limit.
    let r = call(
        a.addr,
        "GET",
        &format!("{A}/upload-link/up/3?size=1&type=bad"),
        "",
        b"",
    )
    .await;
    assert_eq!(r.status, 403, "{}", r.body);
    let big = 16 * 1024 * 1024 + 1;
    let r = call(
        a.addr,
        "GET",
        &format!("{A}/upload-link/up/3?size={big}&type=image/png"),
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (413, "err:too-large"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_links_its_own_files_and_an_actors_token_names_the_actors() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = blob_node("a", d.path(), &store).await;
    settle().await;
    call(a.addr, "PUT", "/b/k", "", b"front").await;
    call(a.addr, "PUT", &format!("{A}/b/k"), "", b"actor").await;
    let r = call(a.addr, "GET", "/link/k", "", b"").await;
    let front = link_path(&a, r.body.trim());
    let actor = make_link(&a, "/link/k").await;
    assert_eq!(call(a.addr, "GET", &front, "", b"").await.body, "front");
    assert_eq!(call(a.addr, "GET", &actor, "", b"").await.body, "actor");
}

/// The keys under `blobs/` and `blob-sweeps/` of the implicit app.
async fn file_keys(store: &Arc<dyn ObjectStore>) -> (Vec<String>, Vec<String>) {
    let keys = bucket_keys(store).await;
    let files = keys
        .iter()
        .filter(|k| k.contains("/blobs/"))
        .cloned()
        .collect();
    let records = keys
        .iter()
        .filter(|k| k.contains("/blob-sweeps/"))
        .cloned()
        .collect();
    (files, records)
}

/// After a delete of `name` (by `how`), the next actor at the address
/// finds none of the old files, the old ones go, and a link to one fails.
async fn a_delete_ends_the_files(how: &str) {
    a_delete_ends_the_files_on(how, Arc::new(InMemory::new())).await;
}

async fn a_delete_ends_the_files_on(how: &str, store: Arc<dyn ObjectStore>) {
    let d = tempfile::tempdir().unwrap();
    let a = blob_node("a", d.path(), &store).await;
    settle().await;
    let n = "/actor/blob/doomed";
    for k in ["k", "dir/k2"] {
        let r = call(a.addr, "PUT", &format!("{n}/b/{k}"), "", b"old").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let r = call(a.addr, "GET", &format!("{n}/link/k"), "", b"").await;
    let link = link_path(&a, r.body.trim());
    assert_eq!(call(a.addr, "GET", &link, "", b"").await.status, 200);
    match how {
        "delete-self" => {
            let r = call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
            assert_eq!(r.body, "deleted");
        }
        "delete-self-durable" => {
            let r = call(a.addr, "POST", &format!("{n}/delete-durable"), "", b"").await;
            // Nothing is written by the deleted actor after its delete.
            assert_eq!(r.body, "deleted refused");
        }
        "operator" => {
            request_delete_of(&store, "blob", "doomed").await;
        }
        _ => unreachable!(),
    }
    // The next actor at the address starts in another namespace.
    eventually("the next actor lists none of the old files", async || {
        let r = call(a.addr, "GET", &format!("{n}/list"), "", b"").await;
        r.status == 200 && r.body == "next=-"
    })
    .await;
    let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (404, "none"));
    // And the old files go, with any link to them.
    eventually("the old files are swept", async || {
        file_keys(&store).await.0.is_empty()
    })
    .await;
    assert_eq!(call(a.addr, "GET", &link, "", b"").await.status, 404);
    let (_, records) = file_keys(&store).await;
    assert_eq!(records.len(), 1, "one record, swept: {records:?}");
    let body = store
        .get(&object_store::path::Path::from(records[0].as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nswept\n"),
        "{body:?}"
    );
    // The new actor's own files are its own.
    let r = call(a.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
    assert_eq!(r.status, 200);
    assert_eq!(
        call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await.body,
        "new"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_self_ends_the_actors_files() {
    a_delete_ends_the_files("delete-self").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_self_durable_ends_the_actors_files() {
    a_delete_ends_the_files("delete-self-durable").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_delete_ends_the_actors_files() {
    a_delete_ends_the_files("operator").await;
}

/// A bucket that refuses, on demand, writes of the actors' history (a
/// reset or segment that fails), rewrites of sweep records after their
/// first write, writes of node leases, writes of files, and reads of the app's record format.
/// It counts those reads, and the sweep's passes (each lists the sweep records once).
#[derive(Debug, Default)]
struct Faulty {
    inner: Arc<InMemory>,
    fail_history: AtomicBool,
    fail_record_rewrites: AtomicBool,
    fail_leases: AtomicBool,
    fail_files: AtomicBool,
    fail_setting: AtomicBool,
    /// Deletes of files fail, each counted.
    fail_removals: AtomicBool,
    removals: std::sync::atomic::AtomicUsize,
    /// Deletes stay on their way, their callers waiting; whoever set it lands them.
    park_removals: AtomicBool,
    parked: Arc<std::sync::Mutex<Vec<Removal>>>,
    /// A read of the ownership record of `ghost` waits, each counted.
    hold_ghost: AtomicBool,
    ghost_reads: std::sync::atomic::AtomicUsize,
    setting_reads: std::sync::atomic::AtomicUsize,
    passes: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Display for Faulty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Faulty")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use object_store::ObjectStoreExt as _;
        let key = location.as_ref();
        let refuse = (self.fail_history.load(Ordering::SeqCst) && key.contains("/actors/"))
            || (self.fail_leases.load(Ordering::SeqCst) && key.starts_with("nodes/"))
            || (self.fail_files.load(Ordering::SeqCst) && key.contains("/blobs/"))
            || (self.fail_record_rewrites.load(Ordering::SeqCst)
                && key.contains("/blob-sweeps/")
                && self.inner.head(location).await.is_ok());
        if refuse {
            return Err(object_store::Error::Generic {
                store: "Faulty",
                source: "refused".into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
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
        if location.as_ref().ends_with("/recorded-head") {
            self.setting_reads.fetch_add(1, Ordering::SeqCst);
            if self.fail_setting.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "Faulty",
                    source: "refused".into(),
                });
            }
        }
        if location.as_ref().ends_with("/owners/blob/ghost") {
            self.ghost_reads.fetch_add(1, Ordering::SeqCst);
            while self.hold_ghost.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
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
        use futures_util::StreamExt as _;
        let only = wasmkeep_server::settle::condition();
        if self.park_removals.load(Ordering::SeqCst) {
            let parked = Arc::clone(&self.parked);
            return locations
                .then(move |path| {
                    parked.lock().unwrap().push((path.unwrap(), only.clone()));
                    std::future::pending()
                })
                .boxed();
        }
        if only.is_some() {
            let inner = Arc::clone(&self.inner);
            return locations
                .then(move |path| {
                    let (inner, only) = (Arc::clone(&inner), only.clone());
                    async move { remove(&inner, (path?, only)).await }
                })
                .boxed();
        }
        if !self.fail_removals.load(Ordering::SeqCst) {
            return self.inner.delete_stream(locations);
        }
        // Only files are deleted while this is on, in the tests that use it.
        self.removals.fetch_add(1, Ordering::SeqCst);
        locations
            .map(|_| {
                Err(object_store::Error::Generic {
                    store: "Faulty",
                    source: "refused".into(),
                })
            })
            .boxed()
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        if prefix.is_some_and(|p| p.as_ref().ends_with("/blob-sweeps")) {
            self.passes.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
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

/// A node whose sweep pass runs every 100 ms and acts at ages of
/// 300 ms (judging), 600 ms (the second listing) and 900 ms (the last).
async fn sweeping_node(data: &Path, store: &Arc<dyn ObjectStore>, batched: bool) -> Node {
    sweeping_node_judging_at(data, store, batched, 300).await
}

/// [`sweeping_node`], judging `pending` records at `judge_after` ms.
async fn sweeping_node_judging_at(
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    batched: bool,
    judge_after: u64,
) -> Node {
    class_node_with(Some(("a", store)), data, "blob", blob_actor_wasm(), |c| {
        let cluster = c.cluster.as_mut().unwrap();
        cluster.blob_sweep_every = Duration::from_millis(100);
        cluster.blob_epochs_every = Duration::from_millis(100);
        cluster.blob_sweep_ages = wasmkeep_cluster::blob_sweep::Ages {
            judge_after,
            relist_after: 600,
            last_after: 900,
            age_out: 3_000,
            quiet: 100,
        };
        if batched {
            c.batched.insert("blob".into());
        }
    })
    .await
}

async fn record_body(store: &Arc<dyn ObjectStore>) -> Option<String> {
    let (_, records) = file_keys(store).await;
    let key = records.first()?;
    let body = store
        .get(&object_store::path::Path::from(key.as_str()))
        .await
        .ok()?
        .bytes()
        .await
        .ok()?;
    Some(String::from_utf8_lossy(&body).into_owned())
}

/// A `pending` record of the incarnation the actor still has (a delete
/// that never happened): judged from a fenced restore, dropped, and no
/// file is touched; in a strict class and in a batched one.
#[tokio::test(flavor = "multi_thread")]
async fn a_pending_record_of_the_live_incarnation_is_dropped_and_keeps_every_file() {
    for batched in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let d = tempfile::tempdir().unwrap();
        let a = sweeping_node(d.path(), &store, batched).await;
        settle().await;
        let n = "/actor/blob/kept";
        call(a.addr, "PUT", &format!("{n}/b/k"), "", b"mine").await;
        // A judgement needs the actor's history in the bucket (the fence).
        assert_eq!(
            call(a.addr, "POST", &format!("{n}/touch"), "", b"")
                .await
                .body,
            "touched"
        );
        let id = sha256_hex(b"kept");
        let live = incarnations(&store, "kept").await.remove(0);
        assert_ne!(live, "0");
        let record = wasmkeep_cluster::blob_sweep::Record {
            state: wasmkeep_cluster::blob_sweep::State::Pending,
            epoch: wasmkeep_server::blobs::epoch(None, None),
            name: "kept".into(),
        };
        store
            .put(
                &object_store::path::Path::from(format!(
                    "state/default/default/blob-sweeps/blob/{id}/{live}"
                )),
                record.encode().into_bytes().into(),
            )
            .await
            .unwrap();
        eventually("the record is dropped", async || {
            file_keys(&store).await.1.is_empty()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (files, _) = file_keys(&store).await;
        assert_eq!(files.len(), 1, "batched {batched}: {files:?}");
        let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
        assert_eq!(
            (r.status, r.body.as_str()),
            (200, "mine"),
            "batched {batched}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_left_pending_is_judged_deleted_and_swept_then_listed_twice() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let a = sweeping_node(d.path(), &store, false).await;
    settle().await;
    let n = "/actor/blob/gone";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
    // The reset lands; the record is never rewritten `swept`.
    faulty.fail_record_rewrites.store(true, Ordering::SeqCst);
    call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
    eventually("the next actor starts empty", async || {
        call(a.addr, "GET", &format!("{n}/list"), "", b"")
            .await
            .body
            == "next=-"
    })
    .await;
    assert!(record_body(&store).await.unwrap().contains("\npending\n"));
    assert_eq!(file_keys(&store).await.0.len(), 1, "not swept yet");
    faulty.fail_record_rewrites.store(false, Ordering::SeqCst);
    // Judged deleted: swept.
    eventually("the old files are swept", async || {
        file_keys(&store).await.0.is_empty()
    })
    .await;
    // A late upload under the old incarnation is removed by the next
    // listing; then the record goes.
    let (_, records) = file_keys(&store).await;
    let old = records[0].replace(
        "/blob-sweeps/",
        &format!("/blobs/{}/", wasmkeep_server::blobs::epoch(None, None)),
    );
    store
        .put(
            &object_store::path::Path::from(format!("{old}/late")),
            b"late".to_vec().into(),
        )
        .await
        .unwrap();
    eventually(
        "the late file is removed and the record dropped",
        async || {
            let (files, records) = file_keys(&store).await;
            files.is_empty() && records.is_empty()
        },
    )
    .await;
    // The new actor's file was never touched.
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await.body,
        "new"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batched_delete_whose_flush_fails_writes_no_record() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let a = sweeping_node(d.path(), &store, true).await;
    settle().await;
    let n = "/actor/blob/batched";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"mine").await;
    faulty.fail_history.store(true, Ordering::SeqCst);
    // A plain write that cannot be sent: the delete's flush fails, once
    // its upload budget (about 21 s) runs out.
    assert_eq!(
        call(a.addr, "POST", &format!("{n}/touch"), "", b"")
            .await
            .body,
        "touched"
    );
    call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
    tokio::time::sleep(Duration::from_secs(25)).await;
    assert!(
        file_keys(&store).await.1.is_empty(),
        "no record: nothing was decided"
    );
    faulty.fail_history.store(false, Ordering::SeqCst);
    let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "mine"));
}

#[tokio::test(flavor = "multi_thread")]
async fn other_epochs_files_go_unless_this_runtime_is_stale() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = sweeping_node(d.path(), &store, false).await;
    settle().await;
    call(a.addr, "PUT", &format!("{A}/b/k"), "", b"mine").await;
    let old =
        object_store::path::Path::from("state/default/default/blobs/00000000000000ee/blob/x/0/k");
    store.put(&old, b"old".to_vec().into()).await.unwrap();
    eventually("the other epoch's file goes", async || {
        store.head(&old).await.is_err()
    })
    .await;
    assert_eq!(
        call(a.addr, "GET", &format!("{A}/b/k"), "", b"").await.body,
        "mine"
    );
    // The markers moved: this runtime is stale, and removes nothing.
    store
        .put(
            &object_store::path::Path::from("apps/default/default/restored"),
            b"r".to_vec().into(),
        )
        .await
        .unwrap();
    store.put(&old, b"old".to_vec().into()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(
        store.head(&old).await.is_ok(),
        "a stale runtime removes no epoch"
    );
    assert_eq!(file_keys(&store).await.0.len(), 2);
}

/// Judging a record runs no code and leaves the actor's idle age as it
/// found it (ADR 0030, decision 8): an idle actor with a `pending` record
/// judged late still expires on schedule, by its own idle origin.
#[tokio::test(flavor = "multi_thread")]
async fn judging_a_record_leaves_an_idle_actor_to_expire_on_schedule() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store
        .put(
            &object_store::path::Path::from(wasmkeep_cluster::app_format::key(
                "", "default", "default",
            )),
            wasmkeep_cluster::app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let d = tempfile::tempdir().unwrap();
    let limit = Duration::from_secs(4);
    let a = class_node_with(
        Some(("a", &store)),
        d.path(),
        "blob",
        blob_actor_wasm(),
        |c| {
            c.mailbox.idle_timeout = Duration::from_millis(200);
            c.expire_after_idle.insert("blob".into(), limit);
            let cluster = c.cluster.as_mut().unwrap();
            cluster.expiry_every = Duration::from_millis(300);
            cluster.blob_sweep_every = Duration::from_millis(100);
            cluster.blob_sweep_ages = wasmkeep_cluster::blob_sweep::Ages {
                judge_after: 2_000,
                relist_after: 60_000,
                last_after: 60_000,
                age_out: 120_000,
                quiet: 100,
            };
        },
    )
    .await;
    settle().await;
    let n = "/actor/blob/sleepy";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"mine").await;
    // A judgement needs the actor's history in the bucket (the fence).
    assert_eq!(
        call(a.addr, "POST", &format!("{n}/touch"), "", b"")
            .await
            .body,
        "touched"
    );
    let id = sha256_hex(b"sleepy");
    let live = incarnations(&store, "sleepy").await.remove(0);
    assert_ne!(live, "0");
    let record = wasmkeep_cluster::blob_sweep::Record {
        state: wasmkeep_cluster::blob_sweep::State::Pending,
        epoch: wasmkeep_server::blobs::epoch(None, None),
        name: "sleepy".into(),
    };
    let idle_from = std::time::Instant::now();
    store
        .put(
            &object_store::path::Path::from(format!(
                "state/default/default/blob-sweeps/blob/{id}/{live}"
            )),
            record.encode().into_bytes().into(),
        )
        .await
        .unwrap();
    // Judged about 2 s in (not deleted: the record goes, the file stays).
    eventually("the record is judged", async || {
        file_keys(&store).await.1.is_empty()
    })
    .await;
    assert_eq!(file_keys(&store).await.0.len(), 1);
    // Expired by its own origin (about 5 s: the limit, the skew and a
    // second), not that long after the judging (7 s at least).
    let deadline = idle_from + Duration::from_millis(6_500);
    loop {
        if file_keys(&store).await.0.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the judging hold made the idle actor look active"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Without a bucket the actor's database names its incarnation: a delete
/// removes the files, the next actor draws another incarnation, and files
/// of any other incarnation left by a crash between the two are removed
/// when the actor starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_alone_ends_a_deleted_actors_files() {
    if over_tls() {
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let node = blob_node_with(None, d.path()).await;
    let n = "/actor/blob/local";
    call(node.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
    let actor_dir = wasmkeep_server::local_app_dir(d.path(), "default", "default")
        .join("blobs")
        .join(wasmkeep_server::blobs::epoch(None, None))
        .join("blob")
        .join(sha256_hex(b"local"));
    let incarnations = || {
        std::fs::read_dir(&actor_dir)
            .map(|r| {
                r.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    let first = incarnations();
    assert_eq!(first.len(), 1, "{first:?}");
    assert_ne!(first[0], "0", "a node alone draws its first incarnation");
    for how in ["/delete", "/delete-durable"] {
        call(node.addr, "POST", &format!("{n}{how}"), "", b"").await;
        let r = call(node.addr, "GET", &format!("{n}/list"), "", b"").await;
        assert_eq!(r.body, "next=-", "{how}");
        call(node.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
        let now = incarnations();
        assert_eq!(now.len(), 1, "{how}: {now:?}");
        assert!(!first.contains(&now[0]));
    }
    // A crash left another incarnation's files: gone at the next start.
    let stray = actor_dir.join("0123456789abcdef").join("f");
    std::fs::create_dir_all(&stray).unwrap();
    std::fs::write(stray.join("x"), b"stray").unwrap();
    stop_listening(node).await;
    let node = blob_node_with(None, d.path()).await;
    assert_eq!(
        call(node.addr, "GET", &format!("{n}/b/k"), "", b"")
            .await
            .body,
        "new"
    );
    assert_eq!(incarnations().len(), 1);
}

/// A record for the incarnation the actor is at (the review's scenario: a
/// node without `blobs` reset it to `0`, then files came back under `0`):
/// every listing judges first, and the live files stay; the record goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_swept_record_of_the_live_incarnation_never_removes_its_files() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = sweeping_node(d.path(), &store, false).await;
    settle().await;
    let n = "/actor/blob/back";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"live").await;
    // History in the bucket, for the judgement's fence.
    assert_eq!(
        call(a.addr, "POST", &format!("{n}/touch"), "", b"")
            .await
            .body,
        "touched"
    );
    let id = sha256_hex(b"back");
    let live = incarnations(&store, "back").await.remove(0);
    assert_ne!(live, "0");
    for state in [
        wasmkeep_cluster::blob_sweep::State::Swept,
        wasmkeep_cluster::blob_sweep::State::Listed,
    ] {
        let record = wasmkeep_cluster::blob_sweep::Record {
            state,
            epoch: wasmkeep_server::blobs::epoch(None, None),
            name: "back".into(),
        };
        store
            .put(
                &object_store::path::Path::from(format!(
                    "state/default/default/blob-sweeps/blob/{id}/{live}"
                )),
                record.encode().into_bytes().into(),
            )
            .await
            .unwrap();
        eventually("the record is judged and dropped", async || {
            file_keys(&store).await.1.is_empty()
        })
        .await;
        assert_eq!(
            file_keys(&store).await.0.len(),
            1,
            "{state:?}: the live file stays"
        );
        let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
        assert_eq!((r.status, r.body.as_str()), (200, "live"));
    }
}

/// Without the recorded-head format, judging would rewrite an idle
/// actor's record (its idle age): such an actor is not acquired to judge
/// while no file is at stake, and its record ages out (decision 8).
#[tokio::test(flavor = "multi_thread")]
async fn without_the_recorded_head_an_idle_actor_with_no_file_there_is_not_acquired() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = class_node_with(
        Some(("a", &store)),
        d.path(),
        "blob",
        blob_actor_wasm(),
        |c| {
            c.mailbox.idle_timeout = Duration::from_millis(200);
            let cluster = c.cluster.as_mut().unwrap();
            cluster.blob_sweep_every = Duration::from_millis(100);
            cluster.blob_sweep_ages = wasmkeep_cluster::blob_sweep::Ages {
                judge_after: 300,
                relist_after: 60_000,
                last_after: 60_000,
                age_out: 2_000,
                quiet: 100,
            };
        },
    )
    .await;
    settle().await;
    let n = "/actor/blob/idle";
    assert_eq!(
        call(a.addr, "POST", &format!("{n}/touch"), "", b"")
            .await
            .body,
        "touched"
    );
    // Hibernated: its record names nobody. Waited for, not timed: on a slow
    // machine the release came after a fixed pause, and its write was taken
    // for an acquisition by the sweep.
    eventually("the actor is released", async || {
        owner_record(&store, "idle")
            .await
            .split(|b| *b == b'\n')
            .nth(1)
            .is_some_and(|holder| holder.starts_with(b"- "))
    })
    .await;
    let owner = object_store::path::Path::from("state/default/default/owners/blob/idle");
    let before = store.head(&owner).await.unwrap().last_modified;
    let id = sha256_hex(b"idle");
    let live = super::restore::actor_meta(&store, "blob", "idle", "blob_incarnation").await;
    let live = live.unwrap();
    assert_ne!(live, "0");
    let record = wasmkeep_cluster::blob_sweep::Record {
        state: wasmkeep_cluster::blob_sweep::State::Pending,
        epoch: wasmkeep_server::blobs::epoch(None, None),
        name: "idle".into(),
    };
    store
        .put(
            &object_store::path::Path::from(format!(
                "state/default/default/blob-sweeps/blob/{id}/{live}"
            )),
            record.encode().into_bytes().into(),
        )
        .await
        .unwrap();
    eventually("the record ages out", async || {
        file_keys(&store).await.1.is_empty()
    })
    .await;
    assert_eq!(
        store.head(&owner).await.unwrap().last_modified,
        before,
        "never acquired"
    );
}

/// A node of a bucket's cluster whose app may store `limit` bytes; with
/// `counts`, it is the one that counts (the collecting node), every 100 ms.
async fn quota_node(id: &str, data: &Path, store: &Arc<dyn ObjectStore>, limit: u64) -> Node {
    class_node_with(Some((id, store)), data, "blob", blob_actor_wasm(), |c| {
        c.max_app_blob_bytes = Some(limit);
        let cluster = c.cluster.as_mut().unwrap();
        cluster.blob_sweep_every = Duration::from_millis(100);
        cluster.blob_epochs_every = Duration::from_millis(100);
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn over_the_apps_limit_writes_and_upload_links_are_refused_until_a_count_is_under_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = quota_node("a", d1.path(), &store, 10).await;
    let b = quota_node("b", d2.path(), &store, 10).await;
    settle().await;
    // Over the limit at once: nothing refuses it until a count says so.
    let r = call(a.addr, "PUT", &format!("{A}/b/big"), "", &[7u8; 12]).await;
    assert_eq!(r.status, 200, "{}", r.body);
    for node in [&a, &b] {
        eventually("the count reaches every node", async || {
            let r = call(node.addr, "PUT", "/actor/blob/bob/b/x", "", b"1").await;
            (r.status, r.body.as_str()) == (507, "err:quota-exceeded")
        })
        .await;
    }
    let r = call(
        b.addr,
        "GET",
        &format!("{A}/upload-link/up/1?size=1&type=image/png"),
        "",
        b"",
    )
    .await;
    assert_eq!((r.status, r.body.as_str()), (507, "err:quota-exceeded"));
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let stored: Vec<&str> = page
        .lines()
        .filter(|l| l.starts_with("wasmkeep_blob_"))
        .collect();
    assert!(
        // 12, and bob's one byte if it was written before the first count.
        stored
            .iter()
            .any(|l| l.starts_with("wasmkeep_blob_stored_bytes{")
                && l.rsplit(' ').next().and_then(|n| n.parse::<u64>().ok()) >= Some(12)),
        "{stored:#?}"
    );
    // Reads and deletes are never refused; the next count frees writes.
    let r = call(a.addr, "GET", &format!("{A}/b/big"), "", b"").await;
    assert_eq!(r.status, 200);
    let r = call(b.addr, "DELETE", &format!("{A}/b/big"), "", b"").await;
    assert_eq!(r.status, 200, "{}", r.body);
    for node in [&a, &b] {
        eventually("writes accepted again after a count", async || {
            call(node.addr, "PUT", "/actor/blob/bob/b/x", "", b"1")
                .await
                .status
                == 200
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_blobs() {
    super::s3::run(
        "blobs",
        an_actor_keeps_files_in_the_bucket_with_conditions_and_listings_on,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_blob_links_and_sweep() {
    super::s3::run("blob-sweep", async |store| {
        a_delete_ends_the_files_on("delete-self-durable", store).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_blob_upload_links() {
    super::s3::run(
        "blob-upload-links",
        upload_links_create_one_file_of_the_size_and_type_allowed_on,
    )
    .await;
}

/// A node of an app with recorded heads, whose actors hibernate after
/// 200 ms: a sweep record is judged 2 s after its last write, when nobody
/// holds its actor, and ages out at `age_out` ms.
async fn idle_sweeping_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    age_out: u64,
) -> Node {
    idle_sweeping_node_quiet(id, data, store, idle, age_out, 100).await
}

/// [`idle_sweeping_node`], where a delete with a hold after the one that
/// recorded it is judged only `quiet` ms after the last hold's release.
async fn idle_sweeping_node_quiet(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    age_out: u64,
    quiet: u64,
) -> Node {
    enable_recorded_heads(store).await;
    idle_sweeping_node_with(id, data, store, idle, age_out, quiet, |_| {}).await
}

/// What `wasmkeep app format --enable` writes.
async fn enable_recorded_heads(store: &Arc<dyn ObjectStore>) {
    let setting = wasmkeep_cluster::app_format::key("", "default", "default");
    let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    store
        .put(&object_store::path::Path::from(setting), enabled.into())
        .await
        .unwrap();
}

/// [`idle_sweeping_node_quiet`], of an app in the format the bucket says.
async fn idle_sweeping_node_with(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    age_out: u64,
    quiet: u64,
    adjust: impl FnOnce(&mut wasmkeep_server::ClusterConfig),
) -> Node {
    class_node_with(Some((id, store)), data, "blob", blob_actor_wasm(), |c| {
        c.mailbox.idle_timeout = idle;
        let cluster = c.cluster.as_mut().unwrap();
        adjust(cluster);
        cluster.blob_sweep_every = Duration::from_millis(100);
        cluster.blob_sweep_ages = wasmkeep_cluster::blob_sweep::Ages {
            judge_after: 2_000,
            relist_after: 2_000,
            last_after: 2_000,
            age_out,
            quiet,
        };
    })
    .await
}

async fn owner_record(store: &Arc<dyn ObjectStore>, name: &str) -> bytes::Bytes {
    use object_store::ObjectStoreExt as _;
    let key = format!("state/default/default/owners/blob/{name}");
    let key = object_store::path::Path::from(key);
    store.get(&key).await.unwrap().bytes().await.unwrap()
}

/// Writes a sweep record of the incarnation `name` has its files at.
async fn put_record(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    state: wasmkeep_cluster::blob_sweep::State,
) {
    let live = incarnations(store, name).await;
    assert_eq!(live.len(), 1, "{live:?}");
    put_record_at(store, name, &live[0], state).await;
}

async fn put_record_at(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    incarnation: &str,
    state: wasmkeep_cluster::blob_sweep::State,
) {
    use object_store::ObjectStoreExt as _;
    let record = wasmkeep_cluster::blob_sweep::Record {
        state,
        epoch: wasmkeep_server::blobs::epoch(None, None),
        name: name.into(),
    };
    let id = sha256_hex(name.as_bytes());
    let key = format!("state/default/default/blob-sweeps/blob/{id}/{incarnation}");
    store
        .put(
            &object_store::path::Path::from(key),
            record.encode().into_bytes().into(),
        )
        .await
        .unwrap();
}

/// The files a delete left (its removal failed, or its node stopped) go
/// although nobody holds the actor: the pass reads its ownership record,
/// takes it, and judges from its database. What was written at the address
/// since is of another incarnation, and stays; so do the files of an actor
/// that was not deleted. `before` is an actor from before 0.17.6, whose
/// deleted life was at `0`.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_nobody_holds_is_swept_and_its_next_life_is_not() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    seed_without_incarnation(&store, "before", true).await;
    let d = tempfile::tempdir().unwrap();
    let a = idle_sweeping_node("a", d.path(), &store, Duration::from_millis(200), 60_000).await;
    settle().await;
    faulty.fail_record_rewrites.store(true, Ordering::SeqCst);
    for name in ["gone", "reborn", "before"] {
        let n = format!("/actor/blob/{name}");
        call(a.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
        let lives = incarnations(&store, name).await;
        assert_eq!(lives == ["0"], name == "before", "{name}: {lives:?}");
        call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
        eventually("the next life is empty", async || {
            call(a.addr, "GET", &format!("{n}/list"), "", b"")
                .await
                .body
                == "next=-"
        })
        .await;
    }
    let reborn = "/actor/blob/reborn";
    call(a.addr, "PUT", &format!("{reborn}/b/k"), "", b"new").await;
    call(a.addr, "POST", &format!("{reborn}/touch"), "", b"").await;
    let kept = "/actor/blob/kept";
    call(a.addr, "PUT", &format!("{kept}/b/k"), "", b"mine").await;
    call(a.addr, "POST", &format!("{kept}/touch"), "", b"").await;
    put_record(&store, "kept", wasmkeep_cluster::blob_sweep::State::Pending).await;
    assert_eq!(file_keys(&store).await.0.len(), 5, "nothing swept yet");
    eventually("every actor hibernates", async || {
        for name in ["gone", "reborn", "before", "kept"] {
            if super::holder(&store, "blob", name).await.is_some() {
                return false;
            }
        }
        true
    })
    .await;
    assert_eq!(file_keys(&store).await.0.len(), 5, "judged only later");
    faulty.fail_record_rewrites.store(false, Ordering::SeqCst);
    let left = format!("/blob/{}/", sha256_hex(b"kept"));
    eventually("the three old lives' files go", async || {
        let (files, _) = file_keys(&store).await;
        files.len() == 2 && files.iter().any(|k| k.contains(&left))
    })
    .await;
    // Listed again, then a last time: every record goes, no other file.
    eventually("every record goes", async || {
        file_keys(&store).await.1.is_empty()
    })
    .await;
    assert_eq!(file_keys(&store).await.0.len(), 2);
    for (n, body) in [(reborn, "new"), (kept, "mine")] {
        let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
        assert_eq!((r.status, r.body.as_str()), (200, body), "{n}");
    }
}

/// Leaves in the bucket, with no node running: two deleted actors whose
/// files are still there, and `kept`, a live one with a file and a sweep
/// record of a delete that never happened. Every one of them idle. The node
/// that left them runs until after `then`, and sweeps nothing: a node of a
/// higher id, if one runs, begins to when it stops.
async fn left_to_sweep(faulty: &Arc<Faulty>, then: impl AsyncFnOnce()) {
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    // Its own first pass would come a minute after its start.
    let first = class_node_with(
        Some(("a", &store)),
        d.path(),
        "blob",
        blob_actor_wasm(),
        |c| c.mailbox.idle_timeout = Duration::from_millis(200),
    )
    .await;
    settle().await;
    faulty.fail_record_rewrites.store(true, Ordering::SeqCst);
    for name in ["gone", "gone2"] {
        let n = format!("/actor/blob/{name}");
        call(first.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
        call(first.addr, "POST", &format!("{n}/delete"), "", b"").await;
        eventually("the next life is empty", async || {
            call(first.addr, "GET", &format!("{n}/list"), "", b"")
                .await
                .body
                == "next=-"
        })
        .await;
    }
    let n = "/actor/blob/kept";
    call(first.addr, "PUT", &format!("{n}/b/k"), "", b"mine").await;
    call(first.addr, "POST", &format!("{n}/touch"), "", b"").await;
    put_record(&store, "kept", wasmkeep_cluster::blob_sweep::State::Pending).await;
    for name in ["gone", "gone2", "kept"] {
        eventually("nobody holds it", async || {
            super::holder(&store, "blob", name).await.is_none()
        })
        .await;
    }
    then().await;
    stop_listening(first).await;
    faulty.fail_record_rewrites.store(false, Ordering::SeqCst);
    let (files, records) = file_keys(&store).await;
    assert_eq!((files.len(), records.len()), (3, 3), "nothing swept yet");
}

/// The ownership records [`left_to_sweep`] left: a judgement of an idle
/// actor takes it, which writes its record.
async fn owners_left(store: &Arc<dyn ObjectStore>) -> Vec<bytes::Bytes> {
    let mut all = Vec::new();
    for name in ["gone", "gone2", "kept"] {
        all.push(owner_record(store, name).await);
    }
    all
}

/// Every sweep record goes, with the deleted actors' files and no other.
async fn all_swept(store: &Arc<dyn ObjectStore>) {
    let kept = format!("/blob/{}/", sha256_hex(b"kept"));
    eventually("the deleted actors' files go", async || {
        let (files, _) = file_keys(store).await;
        files.len() <= 1
    })
    .await;
    eventually("every record goes", async || {
        file_keys(store).await.1.is_empty()
    })
    .await;
    let (files, _) = file_keys(store).await;
    assert!(files.len() == 1 && files[0].contains(&kept), "{files:?}");
}

/// Waits for `n` more passes of the sweep.
async fn more_passes(faulty: &Faulty, n: usize) {
    let until = faulty.passes.load(Ordering::SeqCst) + n;
    eventually("the sweep passes", async || {
        faulty.passes.load(Ordering::SeqCst) >= until
    })
    .await;
}

/// A node that has taken no actor since it started sweeps what a delete
/// left (#913): it asks for the app's record format itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_took_no_actor_sweeps_what_a_delete_left() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    enable_recorded_heads(&store).await;
    left_to_sweep(&faulty, async || {}).await;
    let d = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let _b = idle_sweeping_node("b", d.path(), &store, idle, 60_000).await;
    all_swept(&store).await;
}

/// Why the sweeping node cannot tell the app's record format.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Unknown {
    /// The setting does not answer.
    Unanswered,
    /// The same, on a node that read it before its lease lapsed.
    UnansweredSinceALapse,
    /// A live node of the app does not announce `recorded-head`.
    OlderNode,
}

/// The heartbeat of a node of 0.4.2, written every 100 ms.
async fn older_node(store: &Arc<dyn ObjectStore>) -> tokio::task::JoinHandle<()> {
    async fn beat(store: &Arc<dyn ObjectStore>) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let body = format!(
            "wasmkeep-node 3\nlive beef\n{now}\nold\nhttp://127.0.0.1:1\n0.4.2\n\
             default/default\n\n\nserving\n\ntake front\n"
        );
        store
            .put(&"nodes/old".into(), body.into_bytes().into())
            .await
            .unwrap();
    }
    beat(store).await;
    let store = Arc::clone(store);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            beat(&store).await;
        }
    })
}

/// While the sweeping node cannot tell that the app is served in the
/// recorded-head format, it takes no idle actor to judge it, and asks once
/// a pass, however many records are due. It judges once it can tell.
async fn nothing_is_judged_while(why: Unknown) {
    let log = tempfile::NamedTempFile::new().unwrap();
    let to = log.reopen().unwrap();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || to.try_clone().unwrap())
        .init();
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let b = idle_sweeping_node("b", d.path(), &store, idle, 60_000).await;
    settle().await;
    if why == Unknown::UnansweredSinceALapse {
        call(b.addr, "GET", "/actor/blob/other/list", "", b"").await;
        eventually("nobody holds it", async || {
            super::holder(&store, "blob", "other").await.is_none()
        })
        .await;
        assert!(faulty.setting_reads.load(Ordering::SeqCst) > 0);
        // Longer than its lease, of a second.
        faulty.fail_leases.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        faulty.fail_leases.store(false, Ordering::SeqCst);
    }
    let mut old = None;
    left_to_sweep(&faulty, async || {
        if why == Unknown::OlderNode {
            old = Some(older_node(&store).await);
        } else {
            faulty.fail_setting.store(true, Ordering::SeqCst);
        }
    })
    .await;
    let before = owners_left(&store).await;
    let already = faulty.setting_reads.load(Ordering::SeqCst);
    eventually(
        "the records are due, and the format asked for",
        async || faulty.setting_reads.load(Ordering::SeqCst) >= already + 5,
    )
    .await;
    // One a pass and no more: more would be one for each of the three.
    let reads = faulty.setting_reads.load(Ordering::SeqCst);
    let passes = faulty.passes.load(Ordering::SeqCst);
    more_passes(&faulty, 10).await;
    let reads = faulty.setting_reads.load(Ordering::SeqCst) - reads;
    let passes = faulty.passes.load(Ordering::SeqCst) - passes;
    assert!(reads <= passes + 1, "{reads} reads in {passes} passes");
    // Each reason told once in a lease epoch, however many epochs a loaded
    // machine has: every line says its epoch, and none comes twice.
    let log = std::fs::read_to_string(log.path()).unwrap();
    let told: Vec<&str> = log
        .lines()
        .filter_map(|l| l.split_once("the app's record format is not known"))
        .map(|(_, why)| why)
        .collect();
    assert!(told.iter().all(|why| why.contains("lease_epoch=")));
    let once: std::collections::HashSet<_> = told.iter().collect();
    assert!(!told.is_empty() && once.len() == told.len(), "{told:#?}");
    assert_eq!(owners_left(&store).await, before, "{why:?}: an actor taken");
    let (files, records) = file_keys(&store).await;
    assert_eq!((files.len(), records.len()), (3, 3), "{why:?}");
    faulty.fail_setting.store(false, Ordering::SeqCst);
    if let Some(old) = old {
        old.abort();
        let _ = old.await;
        store.delete(&"nodes/old".into()).await.unwrap();
    }
    all_swept(&store).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_idle_actor_is_judged_while_the_format_setting_does_not_answer() {
    nothing_is_judged_while(Unknown::Unanswered).await;
}

/// What the node read before the lapse is not used either.
#[tokio::test(flavor = "multi_thread")]
async fn no_idle_actor_is_judged_after_a_lapse_until_the_format_setting_answers() {
    leases_run_out();
    nothing_is_judged_while(Unknown::UnansweredSinceALapse).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_idle_actor_is_judged_beside_a_node_without_recorded_heads() {
    nothing_is_judged_while(Unknown::OlderNode).await;
}

/// An ended actor's record and history are removed after a day, and an
/// actor a node before 0.17.6 created at the address after that is at the
/// first incarnation again. A record an earlier life left there, whatever
/// its state, never takes the new one's files, held or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_of_an_earlier_life_at_the_same_incarnation_keeps_an_idle_actors_files() {
    use wasmkeep_cluster::blob_sweep::State;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    seed_without_incarnation(&store, "again", true).await;
    let d = tempfile::tempdir().unwrap();
    let a = idle_sweeping_node("a", d.path(), &store, Duration::from_millis(200), 60_000).await;
    settle().await;
    let n = "/actor/blob/again";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"live").await;
    call(a.addr, "POST", &format!("{n}/touch"), "", b"").await;
    assert_eq!(incarnations(&store, "again").await, ["0"]);
    for state in [State::Pending, State::Swept, State::Listed] {
        put_record_at(&store, "again", "0", state).await;
        eventually("nobody holds it", async || {
            super::holder(&store, "blob", "again").await.is_none()
        })
        .await;
        let before = owner_record(&store, "again").await;
        eventually("the record is judged and dropped", async || {
            file_keys(&store).await.1.is_empty()
        })
        .await;
        assert_ne!(
            owner_record(&store, "again").await,
            before,
            "{state:?}: taken to be judged, not aged out"
        );
        assert_eq!(file_keys(&store).await.0.len(), 1, "{state:?}");
    }
    assert_eq!(
        call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await.body,
        "live"
    );
}

/// The record of an actor another node holds is not judged: its ownership
/// record names that node, nothing is taken from it and no file is touched,
/// however long. The record stays as long as files are there, since nothing
/// else names them, and is judged once the actor is free.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_of_an_actor_another_node_holds_waits_for_it() {
    let log = logged();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // a, the lowest id, sweeps; b holds the actor throughout.
    let held = Duration::from_secs(60);
    let _a = idle_sweeping_node("a", da.path(), &store, held, 4_000).await;
    let b = idle_sweeping_node("b", db.path(), &store, held, 4_000).await;
    settle().await;
    let mut name = None;
    for i in 0..50 {
        let n = format!("held{i}");
        call(b.addr, "PUT", &format!("/actor/blob/{n}/b/k"), "", b"mine").await;
        call(b.addr, "POST", &format!("/actor/blob/{n}/touch"), "", b"").await;
        if super::holder(&store, "blob", &n).await.as_deref() == Some("b") {
            name = Some(n);
            break;
        }
    }
    let name = name.expect("b holds one of fifty actors");
    let files = file_keys(&store).await.0.len();
    let before = owner_record(&store, &name).await;
    put_record(&store, &name, wasmkeep_cluster::blob_sweep::State::Pending).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(file_keys(&store).await.1.len(), 1, "due, and not judged");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (now, records) = file_keys(&store).await;
    assert_eq!((now.len(), records.len()), (files, 1), "past its age");
    assert_eq!(owner_record(&store, &name).await, before);
    let log = std::fs::read_to_string(log.path()).unwrap();
    let told = log.lines().filter(|l| l.contains("still there after 25"));
    assert_eq!(told.count(), 1, "told once: {log}");
    stop_listening(b).await;
    eventually("judged once nobody holds it", async || {
        file_keys(&store).await.1.is_empty()
    })
    .await;
    assert_eq!(file_keys(&store).await.0.len(), files, "its own files");
}

/// A bucket with everything `store` has and `keep` takes.
async fn copied(
    store: &Arc<dyn ObjectStore>,
    into: &Arc<dyn ObjectStore>,
    keep: impl Fn(&str) -> bool,
) {
    use object_store::ObjectStoreExt as _;
    for key in bucket_keys(store).await {
        if keep(&key) {
            let key = object_store::path::Path::from(key);
            let bytes = store.get(&key).await.unwrap().bytes().await.unwrap();
            into.put(&key, bytes.into()).await.unwrap();
        }
    }
}

/// A delete whose hold lapsed, and a hold that restored the actor before
/// the delete's reset landed, wrote, and lapsed too. The reset is in the
/// bucket when the delete is judged; the other hold's segment lands after,
/// above it, and the actor is back where it was. Its files are there: the
/// judgement waited.
///
/// The bucket is put together from two copies of the actor: one deletes it
/// at the next generation, the other writes it at the one after.
#[tokio::test(flavor = "multi_thread")]
async fn rows_landing_above_a_delete_find_their_files() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let idle = Duration::from_millis(200);
    let memory = || -> Arc<dyn ObjectStore> { Arc::new(InMemory::new()) };
    let (base, deleted, written, store) = (memory(), memory(), memory(), memory());
    let n = "/actor/blob/late";
    let free = async |store: &Arc<dyn ObjectStore>| {
        eventually("nobody holds it", async || {
            super::holder(store, "blob", "late").await.is_none()
        })
        .await;
    };
    // No node of a copy takes the first's lease, nor its own listing.
    let actor = |key: &str| !key.starts_with("nodes/");
    let on = async |store: &Arc<dyn ObjectStore>, id: &str, calls: &[(&str, &str)]| {
        let d = tempfile::tempdir().unwrap();
        let node = idle_sweeping_node(id, d.path(), store, idle, 60_000).await;
        settle().await;
        for (method, path) in calls {
            let r = call(node.addr, method, &format!("{n}{path}"), "", b"mine").await;
            assert_eq!(r.status, 200, "{method} {path}: {}", r.body);
            free(store).await;
        }
        stop_listening(node).await;
    };
    on(&base, "a", &[("PUT", "/b/k"), ("POST", "/touch")]).await;
    copied(&base, &deleted, actor).await;
    copied(&base, &written, actor).await;
    copied(&base, &store, actor).await;
    on(&deleted, "b", &[("POST", "/delete")]).await;
    // A hold that writes nothing takes the delete's generation.
    on(
        &written,
        "c",
        &[("GET", "/list"), ("PUT", "/b/k2"), ("POST", "/touch")],
    )
    .await;
    let before = bucket_keys(&base).await;
    let history = |key: &str| {
        (key.contains("/wal/") || key.contains("/snapshot/")) && !before.iter().any(|k| k == key)
    };
    let segments: Vec<String> = bucket_keys(&written)
        .await
        .into_iter()
        .filter(|k| history(k))
        .collect();
    assert!(!segments.is_empty(), "the other hold wrote");
    // The reset has landed; the segment has not. Its files have.
    copied(&deleted, &store, history).await;
    copied(&written, &store, |k| k.contains("/blobs/")).await;
    let key = object_store::path::Path::from("state/default/default/owners/blob/late");
    let last = owner_record(&written, "late").await;
    let mut record = OwnerRecord::decode(&last).unwrap();
    record.recorded = OwnerRecord::decode(&owner_record(&base, "late").await)
        .unwrap()
        .recorded;
    store.put(&key, record.encode().into()).await.unwrap();
    let files = file_keys(&store).await.0.len();
    assert_eq!(files, 2);

    let d = tempfile::tempdir().unwrap();
    let node = idle_sweeping_node_quiet("d", d.path(), &store, idle, 60_000, 6_000).await;
    settle().await;
    store.put(&key, record.encode().into()).await.unwrap();
    put_record(&store, "late", wasmkeep_cluster::blob_sweep::State::Pending).await;
    // Judged after 2 s, were it judged at once.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let (now, records) = file_keys(&store).await;
    assert_eq!((now.len(), records.len()), (files, 1), "it waits");
    copied(&written, &store, |k| segments.iter().any(|s| s == k)).await;
    eventually("the record is judged and dropped", async || {
        file_keys(&store).await.1.is_empty()
    })
    .await;
    assert_eq!(file_keys(&store).await.0.len(), files, "no file is gone");
    for k in ["k", "k2"] {
        let r = call(node.addr, "GET", &format!("{n}/b/{k}"), "", b"").await;
        assert_eq!((r.status, r.body.as_str()), (200, "mine"), "{k}");
    }
}

/// An actor created again and in use never leaves its record quiet. Its
/// own writes end the history, so what its deleted life left goes all the
/// same.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_in_use_since_its_delete_does_not_put_the_sweep_off() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let a = idle_sweeping_node_quiet("a", d.path(), &store, idle, 60_000, 50_000).await;
    settle().await;
    faulty.fail_record_rewrites.store(true, Ordering::SeqCst);
    let n = "/actor/blob/busy";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
    call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
    eventually("the next life is empty", async || {
        call(a.addr, "GET", &format!("{n}/list"), "", b"")
            .await
            .body
            == "next=-"
    })
    .await;
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
    assert_eq!(file_keys(&store).await.0.len(), 2, "nothing swept yet");
    faulty.fail_record_rewrites.store(false, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while file_keys(&store).await.0.len() > 1 {
        assert!(started.elapsed() < Duration::from_secs(20), "put off");
        call(a.addr, "POST", &format!("{n}/touch"), "", b"").await;
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "new"));
}

/// The incarnation folders under which `name` has files, as listed.
async fn incarnations(store: &Arc<dyn ObjectStore>, name: &str) -> Vec<String> {
    let id = format!("/{}/", sha256_hex(name.as_bytes()));
    let (files, _) = file_keys(store).await;
    let mut found: Vec<String> = files
        .iter()
        .filter_map(|k| k.split_once(&id)?.1.split('/').next())
        .map(str::to_owned)
        .collect();
    found.dedup();
    found
}

async fn put_file(store: &Arc<dyn ObjectStore>, name: &str, incarnation: &str, key: &str) {
    use object_store::ObjectStoreExt as _;
    let (epoch, id) = (
        wasmkeep_server::blobs::epoch(None, None),
        sha256_hex(name.as_bytes()),
    );
    let key = format!("state/default/default/blobs/{epoch}/blob/{id}/{incarnation}/{key}");
    store
        .put(&object_store::path::Path::from(key), b"old".to_vec().into())
        .await
        .unwrap();
}

/// A deleted actor's record and history go a day after its last write (a
/// second here), and with them the incarnation its delete drew. An actor
/// created at the address after that sees no file of the earlier ones: not
/// an upload that landed late, nor one left at the first incarnation, `0`,
/// by an actor from before 0.17.6.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_created_after_a_removal_reads_no_file_of_an_earlier_life() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let a = class_node_with(
        Some(("a", &store)),
        d.path(),
        "blob",
        blob_actor_wasm(),
        |c| {
            c.mailbox.idle_timeout = Duration::from_millis(200);
            let cluster = c.cluster.as_mut().unwrap();
            cluster.expiry_every = Duration::from_millis(300);
            cluster.late_landing = Duration::from_secs(1);
            cluster.ended_record_age = Duration::from_secs(1);
        },
    )
    .await;
    settle().await;
    let n = "/actor/blob/name";
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
    let first = incarnations(&store, "name").await.remove(0);
    call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
    let owner = object_store::path::Path::from("state/default/default/owners/blob/name");
    eventually("the ended actor's record is removed", async || {
        store.head(&owner).await.is_err()
    })
    .await;
    assert_eq!(file_keys(&store).await.0.len(), 0);
    put_file(&store, "name", &first, "late").await;
    put_file(&store, "name", "0", "before").await;
    let list = call(a.addr, "GET", &format!("{n}/list"), "", b"").await;
    assert_eq!((list.status, list.body.as_str()), (200, "next=-"));
    for key in ["late", "before"] {
        let r = call(a.addr, "GET", &format!("{n}/b/{key}"), "", b"").await;
        assert_eq!(r.status, 404, "{key}: {}", r.body);
    }
    // Its own files are its own.
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
    let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "new"));
    let lives = incarnations(&store, "name").await;
    assert_eq!(lives.iter().filter(|i| **i != "0").count(), 2, "{lives:?}");
}

/// The incarnation is in the bucket before `on-init` runs: one that writes
/// a file, then fails or traps, finds that file again the next time, on
/// another node too.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_on_init_that_fails_keeps_its_incarnation() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for (i, name) in ["init-fails", "init-traps"].into_iter().enumerate() {
        let mut seen = Vec::new();
        for attempt in 0..2 {
            let d = tempfile::tempdir().unwrap();
            let id = format!("n{i}{attempt}");
            let node = blob_node(&id, d.path(), &store).await;
            settle().await;
            for _ in 0..2 {
                let r = send(node.addr, "GET", &format!("/actor/blob/{name}/list"), "").await;
                assert!(r.status >= 500, "{name}: {} {}", r.status, r.body);
            }
            seen.push(incarnations(&store, name).await);
            stop_listening(node).await;
        }
        assert_eq!(seen[0].len(), 1, "{name}: {seen:?}");
        assert_eq!(seen[0], seen[1], "{name}");
        assert_ne!(seen[0][0], "0", "{name}");
    }
}

/// An actor as a node before 0.17.6 left it, with a file `k`: it has
/// history and names no incarnation. `initialised`: its `on-init` finished.
async fn seed_without_incarnation(store: &Arc<dyn ObjectStore>, name: &str, initialised: bool) {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
    let seed = tempfile::tempdir().unwrap();
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(seed.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let mut db = storage.open("blob", name).unwrap();
    if initialised {
        db.set_meta("init_version", "an earlier one").unwrap();
    }
    db.start_capture().unwrap();
    let ltx = db.snapshot().unwrap().to_ltx(1, 1, 1).unwrap();
    let at = SegmentId {
        generation: 1,
        txid: 1,
    };
    let key = super::test_key(
        Family::History,
        &format!("blob/{name}/{}", snapshot_key(at)),
    );
    super::markers_cleaned(store, "default", "default").await;
    store
        .put(&object_store::path::Path::from(key), ltx.into())
        .await
        .unwrap();
    put_file(store, name, "0", "k").await;
}

/// An actor from before 0.17.6 names no incarnation and has history: it
/// stays at `0`, where its files are, and a sweep record of `0`, whatever
/// its state, finds it there.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_with_history_and_no_incarnation_stays_at_the_first() {
    use wasmkeep_cluster::blob_sweep::State;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for (name, initialised) in [("done", true), ("failed", false)] {
        seed_without_incarnation(&store, name, initialised).await;
    }
    let d = tempfile::tempdir().unwrap();
    let a = sweeping_node(d.path(), &store, false).await;
    settle().await;
    for name in ["done", "failed"] {
        let n = format!("/actor/blob/{name}");
        for state in [State::Pending, State::Swept, State::Listed] {
            let r = call(a.addr, "GET", &format!("{n}/b/k"), "", b"").await;
            assert_eq!((r.status, r.body.as_str()), (200, "old"), "{name}");
            put_record_at(&store, name, "0", state).await;
            eventually("the record is dropped", async || {
                file_keys(&store).await.1.is_empty()
            })
            .await;
            assert_eq!(incarnations(&store, name).await, ["0"], "{name} {state:?}");
        }
        // Its delete starts another, and takes the files of `0`.
        call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
        eventually("the files go", async || {
            incarnations(&store, name).await.is_empty()
        })
        .await;
        call(a.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
        assert_ne!(incarnations(&store, name).await, ["0"]);
    }
}

/// An actor of a class without files has its incarnation too: a version of
/// the class that imports them finds it, and never an earlier life's.
#[tokio::test(flavor = "multi_thread")]
async fn a_class_that_gains_files_puts_them_under_the_incarnation_its_actors_have() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let without = super::test_actor_wasm();
    let a = class_node(Some(("a", &store)), d.path(), "blob", without).await;
    settle().await;
    let r = call(a.addr, "GET", "/actor/blob/grown/inits", "", b"").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    let meta =
        async || super::restore::actor_meta(&store, "blob", "grown", "blob_incarnation").await;
    let drawn = meta().await.expect("drawn at its creation");
    stop_listening(a).await;
    put_file(&store, "grown", "0", "before").await;
    let a = class_node(Some(("a", &store)), d.path(), "blob", blob_actor_wasm()).await;
    settle().await;
    let n = "/actor/blob/grown";
    let list = call(a.addr, "GET", &format!("{n}/list"), "", b"").await;
    assert_eq!((list.status, list.body.as_str()), (200, "next=-"));
    call(a.addr, "PUT", &format!("{n}/b/k"), "", b"new").await;
    assert_eq!(meta().await, Some(drawn.clone()));
    assert!(incarnations(&store, "grown").await.contains(&drawn));
}

/// A pass acts on so many records at most (one here). A record that waits
/// (a hold wrote nothing after the one that wrote the head, and its
/// release is recent) takes no place in it: one listed after it that is
/// ready is judged meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_that_waits_leaves_its_place_in_the_pass() {
    use wasmkeep_cluster::blob_sweep::{Ages, State};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d = tempfile::tempdir().unwrap();
    let setting = wasmkeep_cluster::app_format::key("", "default", "default");
    let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    object_store::ObjectStoreExt::put(
        &store,
        &object_store::path::Path::from(setting),
        enabled.into(),
    )
    .await
    .unwrap();
    let a = class_node_with(
        Some(("a", &store)),
        d.path(),
        "blob",
        blob_actor_wasm(),
        |c| {
            c.mailbox.idle_timeout = Duration::from_millis(200);
            let cluster = c.cluster.as_mut().unwrap();
            cluster.blob_sweep_every = Duration::from_millis(100);
            cluster.blob_sweep_per_pass = 1;
            cluster.blob_sweep_ages = Ages {
                judge_after: 1_000,
                relist_after: 1_000,
                last_after: 1_000,
                age_out: 120_000,
                quiet: 60_000,
            };
        },
    )
    .await;
    settle().await;
    // Records are listed by the hash of the name: the one that waits first.
    let mut names = ["one", "two"];
    names.sort_by_key(|n| sha256_hex(n.as_bytes()));
    let [waits, ready] = names;
    for name in names {
        let n = format!("/actor/blob/{name}");
        call(a.addr, "PUT", &format!("{n}/b/k"), "", b"mine").await;
        call(a.addr, "POST", &format!("{n}/touch"), "", b"").await;
    }
    let free = async |name: &str| {
        eventually("nobody holds it", async || {
            super::holder(&store, "blob", name).await.is_none()
        })
        .await;
    };
    free(waits).await;
    // A hold that only reads.
    call(a.addr, "GET", &format!("/actor/blob/{waits}/list"), "", b"").await;
    free(waits).await;
    free(ready).await;
    for name in names {
        put_record(&store, name, State::Pending).await;
    }
    let key = |name: &str| format!("/{}/", sha256_hex(name.as_bytes()));
    eventually("the ready record is judged and dropped", async || {
        let records = file_keys(&store).await.1;
        !records.iter().any(|k| k.contains(&key(ready)))
    })
    .await;
    let records = file_keys(&store).await.1;
    assert!(records.iter().any(|k| k.contains(&key(waits))), "it waits");
}

/// What the log says from here on, in a process with one test.
fn logged() -> tempfile::NamedTempFile {
    let log = tempfile::NamedTempFile::new().unwrap();
    let to = log.reopen().unwrap();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || to.try_clone().unwrap())
        .init();
    log
}

/// The three ways an actor is deleted while it runs or sleeps.
const DELETES: [&str; 3] = ["self", "durable", "operator"];

/// Puts a file `k` for each of [`DELETES`] and deletes the actor that way,
/// in a bucket with `records` sweep records before.
async fn delete_each_way(addr: SocketAddr, store: &Arc<dyn ObjectStore>, records: usize) {
    for how in DELETES {
        let n = format!("/actor/blob/{how}");
        let r = call(addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
        assert_eq!(r.status, 200, "{}", r.body);
        call(addr, "POST", &format!("{n}/touch"), "", b"").await;
        match how {
            "self" => {
                call(addr, "POST", &format!("{n}/delete"), "", b"").await;
            }
            "durable" => {
                call(addr, "POST", &format!("{n}/delete-durable"), "", b"").await;
            }
            _ => {
                request_delete_of(store, "blob", how).await;
            }
        }
    }
    eventually("each delete left its record", async || {
        file_keys(store).await.1.len() == records + DELETES.len()
    })
    .await;
}

/// The files a delete could not remove itself (the bucket refused, or the
/// node stopped) go with the first listing in an app without the
/// recorded-head format, as an app is unless its operator enabled it: an
/// actor nobody holds is taken to judge it when it left files. Before 0.19.3
/// it never was, and the record was dropped after 25 hours, the files
/// left with nothing naming them.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_delete_left_goes_in_an_app_without_recorded_heads() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let a = idle_sweeping_node_with("a", d.path(), &store, idle, 6_000, 100, |_| {}).await;
    settle().await;
    let kept = "/actor/blob/kept";
    call(a.addr, "PUT", &format!("{kept}/b/k"), "", b"mine").await;
    call(a.addr, "POST", &format!("{kept}/touch"), "", b"").await;
    put_record(&store, "kept", wasmkeep_cluster::blob_sweep::State::Pending).await;
    faulty.fail_record_rewrites.store(true, Ordering::SeqCst);
    let left = async || {
        file_keys(&store)
            .await
            .0
            .iter()
            .filter(|k| !k.contains(&sha256_hex(b"kept")))
            .count()
    };
    delete_each_way(a.addr, &store, 1).await;
    assert_eq!(left().await, DELETES.len(), "no delete removed its file");
    tokio::time::sleep(Duration::from_millis(500)).await;
    faulty.fail_record_rewrites.store(false, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !file_keys(&store).await.1.is_empty() {
        assert!(started.elapsed() < Duration::from_secs(30), "records stay");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(left().await, 0, "files stay with no record naming them");
    let r = call(a.addr, "GET", &format!("{kept}/b/k"), "", b"").await;
    assert_eq!((r.status, r.body.as_str()), (200, "mine"));
}

/// A deleted actor's record and history are removed (ADR 0054) before the
/// last listing of its files: what an upload link landed meanwhile goes
/// all the same. Nobody is at any earlier incarnation there: the next
/// actor at the address draws its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_file_of_an_actor_removed_since_goes() {
    use object_store::ObjectStoreExt as _;
    for heads in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        if heads {
            enable_recorded_heads(&store).await;
        }
        let d = tempfile::tempdir().unwrap();
        let idle = Duration::from_millis(200);
        let a = class_node_with(
            Some(("a", &store)),
            d.path(),
            "blob",
            blob_actor_wasm(),
            |c| {
                c.mailbox.idle_timeout = idle;
                let cluster = c.cluster.as_mut().unwrap();
                cluster.expiry_every = Duration::from_millis(300);
                cluster.late_landing = Duration::from_millis(500);
                cluster.ended_record_age = Duration::from_secs(1);
                cluster.blob_sweep_every = Duration::from_millis(100);
                cluster.blob_sweep_ages = wasmkeep_cluster::blob_sweep::Ages {
                    judge_after: 8_000,
                    relist_after: 8_000,
                    last_after: 1_000,
                    age_out: 9_000,
                    quiet: 100,
                };
            },
        )
        .await;
        settle().await;
        let n = "/actor/blob/gone";
        call(a.addr, "PUT", &format!("{n}/b/k"), "", b"old").await;
        let old = incarnations(&store, "gone").await.remove(0);
        call(a.addr, "POST", &format!("{n}/delete"), "", b"").await;
        let owner = object_store::path::Path::from("state/default/default/owners/blob/gone");
        eventually("the ended actor is removed", async || {
            store.head(&owner).await.is_err()
        })
        .await;
        let (files, records) = file_keys(&store).await;
        assert_eq!((files.len(), records.len()), (0, 1), "removed before due");
        put_file(&store, "gone", &old, "late").await;
        let started = std::time::Instant::now();
        while !file_keys(&store).await.1.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(30), "it stays");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(file_keys(&store).await.0.is_empty(), "heads {heads}: left");
        assert!(store.head(&owner).await.is_err(), "nothing was taken");
    }
}

/// A delete that removed its files itself leaves nothing to judge: the two
/// listings find the folder empty, take no actor and say nothing, whether
/// the app records heads or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_that_left_nothing_is_checked_without_taking_the_actor() {
    let log = logged();
    for heads in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        if heads {
            enable_recorded_heads(&store).await;
        }
        let d = tempfile::tempdir().unwrap();
        let idle = Duration::from_millis(200);
        let a = idle_sweeping_node_with("a", d.path(), &store, idle, 6_000, 100, |_| {}).await;
        settle().await;
        delete_each_way(a.addr, &store, 0).await;
        eventually("the deletes removed the files", async || {
            file_keys(&store).await.0.is_empty()
        })
        .await;
        for how in DELETES {
            eventually("nobody holds it", async || {
                super::holder(&store, "blob", how).await.is_none()
            })
            .await;
        }
        let mut before = Vec::new();
        for how in DELETES {
            before.push(owner_record(&store, how).await);
        }
        let started = std::time::Instant::now();
        while !file_keys(&store).await.1.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(30), "records stay");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for (how, before) in DELETES.into_iter().zip(before) {
            let after = owner_record(&store, how).await;
            assert_eq!(after, before, "heads {heads}: {how} was taken");
        }
        stop_listening(a).await;
    }
    let log = std::fs::read_to_string(log.path()).unwrap();
    let told: Vec<_> = log.lines().filter(|l| l.contains("blob sweep")).collect();
    assert!(told.is_empty(), "{told:#?}");
}

/// An actor with no ownership record and no history is judged deleted by a
/// node whose lease is valid, and by no other: here it runs out while the
/// record is read. `ghost` is such an actor, removed since it ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_lease_ran_out_judges_no_removed_actor() {
    leases_run_out();
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let _a = idle_sweeping_node("a", d.path(), &store, idle, 60_000).await;
    settle().await;
    let old = "0123456789abcdef";
    faulty.hold_ghost.store(true, Ordering::SeqCst);
    put_file(&store, "ghost", old, "late").await;
    let swept = wasmkeep_cluster::blob_sweep::State::Swept;
    put_record_at(&store, "ghost", old, swept).await;
    eventually("the sweep reads its ownership record", async || {
        faulty.ghost_reads.load(Ordering::SeqCst) > 0
    })
    .await;
    // Longer than its lease, of a second.
    faulty.fail_leases.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    faulty.hold_ghost.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (files, records) = file_keys(&store).await;
    assert_eq!((files.len(), records.len()), (1, 1), "without a lease");
    faulty.fail_leases.store(false, Ordering::SeqCst);
    eventually("the file goes", async || {
        file_keys(&store).await.0.is_empty()
    })
    .await;
}

/// A removal the bucket refuses is tried again after the quiet time (half an
/// hour), not at each pass. An idle actor that was taken waits that long in
/// any case, for its last hold (`blob_sweep::settled`); one removed since,
/// as here, or held on this node, has nothing else to wait for.
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_that_failed_is_not_tried_again_at_once() {
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = faulty.clone();
    let d = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let _a = idle_sweeping_node_quiet("a", d.path(), &store, idle, 60_000, 4_000).await;
    settle().await;
    let old = "0123456789abcdef";
    faulty.fail_removals.store(true, Ordering::SeqCst);
    put_file(&store, "ghost", old, "late").await;
    let swept = wasmkeep_cluster::blob_sweep::State::Swept;
    put_record_at(&store, "ghost", old, swept).await;
    let tries = || faulty.removals.load(Ordering::SeqCst);
    eventually("the sweep tries", async || tries() > 0).await;
    more_passes(&faulty, 15).await;
    assert_eq!(tries(), 1, "tried again at once");
    assert_eq!(file_keys(&store).await.0.len(), 1);
    faulty.fail_removals.store(false, Ordering::SeqCst);
    eventually("the file goes once it is tried again", async || {
        file_keys(&store).await.0.is_empty()
    })
    .await;
}

/// A DELETE as a node sends it, with its condition.
type Removal = (
    object_store::path::Path,
    Option<wasmkeep_server::settle::Only>,
);

/// What an S3 bucket makes of it.
async fn remove(
    bucket: &InMemory,
    (path, only): Removal,
) -> object_store::Result<object_store::path::Path> {
    use object_store::ObjectStoreExt as _;
    if let Some(wasmkeep_server::settle::Only::IfMatch(etag)) = only
        && bucket.head(&path).await?.e_tag != Some(etag)
    {
        return Err(object_store::Error::Precondition {
            path: path.to_string(),
            source: "another version is there".into(),
        });
    }
    bucket.delete(&path).await?;
    Ok(path)
}

/// An event is cut at its time limit with a file's DELETE on the way. The next event writes
/// the file, on the same node or (`moved`) on another one, and is acknowledged. Then the
/// DELETE lands.
async fn a_delete_of_a_cut_event_lands_late(moved: bool) {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let faulty = Arc::new(Faulty::default());
    let store: Arc<dyn ObjectStore> = Arc::clone(&faulty) as _;
    let files = wasmkeep_server::blobs::FileRequests::new(Arc::clone(&store), Arc::clone(&store));
    let configure = |c: &mut ActorConfig| {
        c.wall_per_event = Duration::from_secs(2);
        c.cluster.as_mut().unwrap().file_requests = Some(files.clone());
    };
    let a = class_node_with(
        Some(("a", &store)),
        d1.path(),
        "blob",
        blob_actor_wasm(),
        configure,
    )
    .await;
    settle().await;
    let file = format!("{A}/b/f");
    let put = call(a.addr, "PUT", &file, "", b"old").await;
    assert_eq!(put.status, 200, "{}", put.body);

    faulty.park_removals.store(true, Ordering::SeqCst);
    let cut = call(a.addr, "DELETE", &file, "", b"").await;
    assert!(cut.status >= 500, "{} {}", cut.status, cut.body);
    faulty.park_removals.store(false, Ordering::SeqCst);
    let mut parked = std::mem::take(&mut *faulty.parked.lock().unwrap());
    assert_eq!(parked.len(), 1, "{parked:?}");
    let late = parked.remove(0);

    let node = if moved {
        super::stop_listening(a).await;
        blob_node("b", d2.path(), &store).await
    } else {
        a
    };
    let put = call(node.addr, "PUT", &file, "", b"new").await;
    // On the same node it waits for the first to end, and then says to try again; on
    // another one nobody knows of it.
    assert_eq!(put.status == 200, moved, "{} {}", put.status, put.body);
    if moved {
        let landed = remove(&faulty.inner, late).await;
        assert!(landed.is_err(), "the bucket took it");
        let there = call(node.addr, "GET", &file, "", b"").await;
        assert_eq!((there.status, there.body.as_str()), (200, "new"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_of_a_cut_event_takes_no_later_file_on_the_same_node() {
    a_delete_of_a_cut_event_lands_late(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_of_a_cut_event_takes_no_later_file_after_a_move() {
    a_delete_of_a_cut_event_lands_late(true).await;
}
