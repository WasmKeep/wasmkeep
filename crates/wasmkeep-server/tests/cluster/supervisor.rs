//! One app through the supervisor (ADR 0038, slice M2): the process owns
//! the listeners, the shutdown, the listing of `nodes/`, the trust table
//! and the clients to other nodes; it serves exactly one app, which
//! behaves as a node did before. A tombstone or a verdict on its node id
//! still ends the process with the reason (a non-zero exit).

use super::*;
use wasmkeep_server::apps::DeleteApp;
use wasmkeep_server::{Listeners, NodeProcess, Supervisor};

/// A node `id` served through a supervisor of its own, with `classes`
/// (`None`: `default/shop` as `serve --app` serves it, following its
/// deploys). Returns the node and what the supervisor returned.
async fn supervised(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    app: bool,
) -> (
    Node,
    tokio::task::JoinHandle<Result<Option<String>, wasmkeep_server::Error>>,
) {
    let limits = wasmkeep_server::ServeLimits::default();
    supervised_with(id, data, store, app, true, limits).await
}

/// [`supervised`]; without its follower if not `follows`, so that nothing ever looks for the
/// app's tombstone.
async fn supervised_with(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    app: bool,
    follows: bool,
    limits: wasmkeep_server::ServeLimits,
) -> (
    Node,
    tokio::task::JoinHandle<Result<Option<String>, wasmkeep_server::Error>>,
) {
    let listener = wasmkeep_server::bind_port(([127, 0, 0, 1], 0).into()).unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let supervisor = Supervisor::new();
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = Duration::from_secs(30);
    let mut cluster = super::cluster_config(id, advertised(addr), Arc::clone(store));
    cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.failover_wait = Some(Duration::ZERO);
    cluster.process = Some(supervisor.process());
    let mut follow = None;
    let classes = if app {
        let app = AppRef::new(Arc::clone(store), "", "default", "shop");
        app.prepare_local(&wasmkeep_server::local_app_dir(data, "default", "shop"))
            .await
            .unwrap();
        let current = app.current().await.unwrap().expect("something is deployed");
        let version = app.version(&current.version).await.unwrap();
        config.access = version.access;
        cluster.app = "default/shop".to_owned();
        cluster.follows_app = true;
        follow = Some((app, current.seq));
        version
            .classes
            .into_iter()
            .map(|(name, bytes)| (name, runtime.compile(&bytes).unwrap(), bytes))
            .collect()
    } else {
        let component = runtime.compile(counter_wasm()).unwrap();
        vec![("counter".to_owned(), component, counter_wasm().to_vec())]
    };
    config.cluster = Some(cluster);
    let cluster_port = cluster_socket(&mut config);
    let cluster_addr = cluster_port.as_ref().map(|s| s.local_addr().unwrap());
    let service = ActorService::new(runtime, config, classes).unwrap();
    if let Some((app, seq)) = follow {
        service.set_deploy_seq(seq);
        if follows {
            tokio::spawn(app.follow(service.clone(), Duration::from_millis(200)));
        }
    }
    let (stop, stopped) = oneshot::channel::<()>();
    let stopped = Arc::new(tokio::sync::Mutex::new(Some(stopped)));
    let app = wasmkeep_server::App {
        front: None,
        actors: Some(service.clone()),
    };
    let served = tokio::spawn(async move {
        supervisor
            .serve(
                Listeners {
                    public: listener,
                    cluster: cluster_port,
                    metrics: None,
                    metrics_hosts: Vec::new(),
                    edge: wasmkeep_server::Edge::default(),
                },
                app,
                move || {
                    let stopped = Arc::clone(&stopped);
                    async move {
                        if let Some(rx) = stopped.lock().await.take() {
                            let _ = rx.await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }
                },
                limits,
            )
            .await
    });
    let serving = Serving::new(stop, None, id, data, &service);
    let _ = service.node_id_checked().await;
    (
        Node {
            addr,
            service,
            _stop: serving,
            cluster: cluster_addr,
        },
        served,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn nodes_served_through_a_supervisor_answer_as_before() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, _) = supervised("a", da.path(), &store, false).await;
    let (b, _) = supervised("b", db.path(), &store, false).await;
    settle().await;
    let r = send_reachable(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    let owner = r.node.clone().unwrap();
    // The other node forwards to the owner, over the process's clients.
    let r = send_reachable(b.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    assert_eq!(r.node.as_deref(), Some(owner.as_str()));
}

/// `default/shop`, deployed with the test actor as class `t`.
async fn shop_deployed(store: &Arc<dyn ObjectStore>) {
    AppRef::new(Arc::clone(store), "", "default", "shop")
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap();
}

/// The answer to the first request that `addr` takes.
async fn first_answer(addr: SocketAddr) -> Reply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(addr).await.is_err() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{addr} never listens"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    send(addr, "POST", "/actor/t/x/durable", "").await
}

/// `serve --app`: the public port listens once the node has looked for the app's tombstone,
/// so the first client is served (here each read of the bucket takes 0.1 s).
#[tokio::test(flavor = "multi_thread")]
async fn the_first_client_of_one_deployed_app_is_served() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shop_deployed(&store).await;
    let slow = super::restart_at_once::Hangs::over(&store);
    slow.reads_after
        .store(100, std::sync::atomic::Ordering::SeqCst);
    let slow: Arc<dyn ObjectStore> = slow;
    let d = tempfile::tempdir().unwrap();
    let (a, _) = supervised("a", d.path(), &slow, true).await;
    let r = first_answer(a.addr).await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// A look that does not end keeps the port closed for the bound only: then it answers as
/// before, that the actor cannot run yet.
#[tokio::test(flavor = "multi_thread")]
async fn a_look_for_the_tombstone_that_does_not_end_is_waited_for_no_longer_than_the_bound() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shop_deployed(&store).await;
    let d = tempfile::tempdir().unwrap();
    let limits = wasmkeep_server::ServeLimits {
        start_together: Duration::from_secs(3),
        ..wasmkeep_server::ServeLimits::default()
    };
    let (a, _) = supervised_with("a", d.path(), &store, true, false, limits).await;
    let r = first_answer(a.addr).await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert_eq!(r.retry_after.as_deref(), Some("1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_process_takes_several_apps_and_each_node_id_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let process = NodeProcess::new();
    let build = |id: &str, app: &str| {
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 16,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let component = runtime.compile(counter_wasm()).unwrap();
        let mut config = ActorConfig::new(da.path().join(id));
        let mut cluster = super::cluster_config(id, "http://127.0.0.1:9", Arc::clone(&store));
        cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
        cluster.heartbeat = Duration::from_millis(100);
        cluster.process = Some(Arc::clone(&process));
        config.cluster = Some(cluster);
        config.app = app.to_owned();
        ActorService::new(
            runtime,
            config,
            vec![("counter".to_owned(), component, counter_wasm().to_vec())],
        )
    };
    let shop = build("shop-1", "shop").unwrap();
    assert_eq!(process.serves().as_deref(), Some("shop-1"));
    // A second app joins the process (ADR 0038, M5).
    let _blog = build("blog-1", "blog").unwrap();
    assert_eq!(process.serving(), ["blog-1", "shop-1"]);
    // One node id once.
    let e = build("shop-1", "shop").unwrap_err().to_string();
    assert!(e.contains("already runs in this process"), "{e}");
    shop.node_id_checked().await.unwrap();
}

/// Issue #815: a runtime whose start check is refused (another process
/// still runs with its node id) frees its place in the process once its
/// start guard is dropped, as a failed start drops it, so a retry in the
/// same process starts as soon as the other process has released the id,
/// not "already runs in this process" until every background task of
/// the refused runtime has noticed it is gone (up to the expiry pass's
/// 10 minutes).
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_start_frees_its_place_for_the_next_try() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let other = node("a", da.path(), &store, Duration::from_secs(30)).await;
    other.service.node_id_checked().await.unwrap();
    settle().await;
    let process = NodeProcess::new();
    let build = || {
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 16,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let component = runtime.compile(counter_wasm()).unwrap();
        let config = {
            let mut config = ActorConfig::new(db.path());
            let mut cluster = super::cluster_config("a", "http://127.0.0.1:9", Arc::clone(&store));
            cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
            cluster.heartbeat = Duration::from_millis(100);
            cluster.process = Some(Arc::clone(&process));
            config.cluster = Some(cluster);
            config
        };
        ActorService::new(
            runtime,
            config,
            vec![("counter".to_owned(), component, counter_wasm().to_vec())],
        )
    };
    let refused = build().unwrap();
    let starting = refused.starting();
    let why = refused.node_id_checked().await.unwrap_err();
    assert!(
        why.starts_with("another process wrote this node's lease while it started: "),
        "{why}"
    );
    // As a failed start does: the runtime and its guard dropped.
    drop((starting, refused));
    // Its place is freed while the other process still runs.
    let freed = tokio::time::timeout(Duration::from_secs(5), async {
        while !process.serving().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        freed.is_ok(),
        "still in the process: {:?}",
        process.serving()
    );
    // The other process stops cleanly, releasing the id.
    other.service.shutdown(Duration::from_secs(2)).await;
    drop(other);
    // The next try takes the place at once, and starts.
    let again = build().unwrap_or_else(|e| panic!("the retry was refused: {e}"));
    again.node_id_checked().await.unwrap();
    assert_eq!(process.serving(), ["a"]);
}

/// Issue #815: a start that fails after its start check passed (as when
/// `older_nodes` refuses), its node lease live and renewed: dropping its
/// guard releases that lease (`released`, so the next start need not
/// watch it for a ttl, nor take it for a twin) and frees its place; the
/// next try in the process starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_failed_after_its_check_releases_its_lease_and_place() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let process = NodeProcess::new();
    let build = || {
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 16,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let component = runtime.compile(counter_wasm()).unwrap();
        let mut config = ActorConfig::new(data.path());
        let mut cluster = super::cluster_config("a", "http://127.0.0.1:9", Arc::clone(&store));
        cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
        cluster.heartbeat = Duration::from_millis(100);
        cluster.process = Some(Arc::clone(&process));
        config.cluster = Some(cluster);
        ActorService::new(
            runtime,
            config,
            vec![("counter".to_owned(), component, counter_wasm().to_vec())],
        )
    };
    let failed = build().unwrap();
    let starting = failed.starting();
    failed.node_id_checked().await.unwrap();
    // Live: its lease is written and renewed.
    let key = object_store::path::Path::from("nodes/a");
    let state = async || {
        let body = store.get(&key).await.ok()?.bytes().await.ok()?;
        wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&body).map(|l| l.state)
    };
    assert_eq!(
        state().await,
        Some(wasmkeep_cluster::node_lease::NodeState::Live)
    );
    // A later step of the start fails.
    drop((starting, failed));
    let freed = tokio::time::timeout(Duration::from_secs(10), async {
        while !process.serving().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        freed.is_ok(),
        "still in the process: {:?}",
        process.serving()
    );
    assert_eq!(
        state().await,
        Some(wasmkeep_cluster::node_lease::NodeState::Released)
    );
    let again = build().unwrap_or_else(|e| panic!("the retry was refused: {e}"));
    again.node_id_checked().await.unwrap();
    assert_eq!(process.serving(), ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_the_supervisor_without_a_reason() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let (a, served) = supervised("a", da.path(), &store, false).await;
    let r = send_reachable(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!(r.status, 200);
    drop(a);
    let ended = tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .expect("the supervisor never stopped")
        .unwrap();
    assert_eq!(ended.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twin_ends_the_supervisor_with_the_reason() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let (a, served) = supervised("a", da.path(), &store, false).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    // As in `node_leases.rs`: another process's heartbeat for this id.
    let twin = format!(
        "wasmkeep-node 3\nlive feedface\n{}\na\nhttp://127.0.0.1:1\n0\ndefault/\n\n\nserving\n\ntake\n",
        now_ms()
    );
    store
        .put(
            &object_store::path::Path::from("nodes/a"),
            twin.into_bytes().into(),
        )
        .await
        .unwrap();
    let why = tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .expect("the twin never ended the supervisor")
        .unwrap()
        .unwrap()
        .expect("a reason, for a non-zero exit");
    assert!(
        why.starts_with("another process runs with this node id: "),
        "{why}"
    );
    drop(a);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tombstone_ends_the_supervisor_with_the_reason() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    super::app_delete::deploy(&store).await.unwrap();
    let da = tempfile::tempdir().unwrap();
    let (a, served) = supervised("a", da.path(), &store, true).await;
    settle().await;
    let done = wasmkeep_server::apps::delete_app(
        Arc::clone(&store),
        "",
        "default",
        "shop",
        &DeleteApp {
            resume: None,
            wait: Duration::from_secs(30),
            force: false,
            who: "test".into(),
            late: Duration::from_secs(1),
        },
        &mut |_| {},
        Duration::from_millis(100),
        Duration::from_millis(300),
    )
    .await
    .unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    let why = tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .expect("the tombstone never ended the supervisor")
        .unwrap()
        .unwrap()
        .expect("a reason, for a non-zero exit");
    assert!(why.contains("the app was deleted"), "{why}");
    drop(a);
}
