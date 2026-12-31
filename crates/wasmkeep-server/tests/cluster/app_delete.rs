//! Deleting an app (ADR 0028, section 5): the tombstone first; the app's
//! nodes stop serving it (sockets closed with 1001, events refused, their
//! node lease released, their local files removed); once none is live,
//! everything under its two prefixes but the tombstone goes; deploys and
//! starts refuse it from then on; `--recreate` reuses the name, and a node
//! that kept files from before the delete removes them before it serves.

use super::deletes::{read, write};
use super::websockets::{closed_within, join_lobby};
use super::*;
use object_store::ObjectStoreExt as _;
use wasmkeep_server::apps::{DeleteApp, DeployError};

const TENANT: &str = "default";
const APP: &str = "shop";

pub(super) fn app_ref(store: &Arc<dyn ObjectStore>) -> AppRef {
    AppRef::new(Arc::clone(store), "", TENANT, APP)
}

pub(super) async fn deploy(store: &Arc<dyn ObjectStore>) -> Result<(), DeployError> {
    deploy_as(store, None).await
}

/// [`deploy`] by a `wasmkeep` of minor version `version` (this build's if
/// `None`): a first deploy creates the app's upgrade floor at the
/// writer's version (ADR 0043, section 3).
pub(super) async fn deploy_as(
    store: &Arc<dyn ObjectStore>,
    version: Option<wasmkeep_cluster::app_format::floor::Minor>,
) -> Result<(), DeployError> {
    let app = app_ref(store);
    let app = match version {
        Some(minor) => app.as_version(minor),
        None => app,
    };
    app.deploy(
        &deploy_runtime(),
        vec![
            ("t".to_owned(), test_actor_wasm().to_vec()),
            ("chat".to_owned(), chat_wasm().to_vec()),
            ("blob".to_owned(), super::blobs::blob_actor().to_vec()),
        ],
    )
    .await
    .map(drop)
}

/// A node serving `default/shop` as `serve --app` does: its local files
/// prepared against the bucket first (refused for a deleted app), then
/// the deployed version, following the app every 200 ms. With the task
/// that follows it: a node stopped for good has none.
pub(super) async fn app_node_following(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
) -> Result<(Node, tokio::task::JoinHandle<()>), DeployError> {
    app_node_following_as(id, data, store, None).await
}

/// [`app_node_following`], the node standing for `node_version` when given
/// (as `ClusterConfig::version` lets a test say), not this build's.
pub(super) async fn app_node_following_as(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    node_version: Option<&str>,
) -> Result<(Node, tokio::task::JoinHandle<()>), DeployError> {
    app_node_adjusted(id, data, store, |cluster| {
        cluster.version = node_version.map(str::to_owned);
    })
    .await
}

/// [`app_node_following`], with a last change to its cluster's settings.
pub(super) async fn app_node_adjusted(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    adjust: impl FnOnce(&mut wasmkeep_server::ClusterConfig),
) -> Result<(Node, tokio::task::JoinHandle<()>), DeployError> {
    Box::pin(app_node_configured(id, data, store, |config| {
        adjust(config.cluster.as_mut().unwrap());
    }))
    .await
}

/// The same versioned startup, with a fixture adjustment before construction.
/// In particular, a backup can prepare pending work with alarms disabled.
pub(super) async fn app_node_configured(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Result<(Node, tokio::task::JoinHandle<()>), DeployError> {
    let app = app_ref(store);
    app.prepare_local(&wasmkeep_server::local_app_dir(data, TENANT, APP))
        .await?;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let current = app.current().await?.expect("something is deployed");
    let loaded = app.deployed_version(current).await?;
    let snapshot = loaded.startup_snapshot();
    let version = loaded.version;
    let cache = wasmkeep_runtime::ComponentCache::new(
        runtime.clone(),
        Path::new(env!("CARGO_TARGET_TMPDIR")).join("components"),
    )
    .unwrap();
    let classes = version
        .classes
        .into_iter()
        .map(|(name, bytes)| (name, cache.get_or_compile(&bytes).unwrap(), bytes))
        .collect();
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    config.access = version.access;
    config.config = version.config;
    config.requires = version.requires;
    config.batched = version.batched;
    config.peer_held = version.peer_held;
    config.connections = version.connections;
    config.placing = version.placing;
    config.limits = version.limits;
    config.assets = version.assets;
    config.expire_after_idle = version
        .expire
        .into_iter()
        .map(|(class, seconds)| (class, Duration::from_secs(seconds)))
        .collect();
    if let Some(front) = version.front {
        config.front = Some(wasmkeep_server::DeployedFront {
            component: cache.get_or_compile(&front.wasm).unwrap(),
            config: front.config,
            requires: front.requires,
        });
    }
    config.component_cache = Some(cache);
    config.mailbox.idle_timeout = Duration::from_secs(30);
    config.blob_links.base = Some(format!("http://{addr}"));
    let mut cluster = super::cluster_config(id, advertised(addr), Arc::clone(store));
    cluster.lease = node_lease();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.failover_wait = Some(Duration::ZERO);
    cluster.app = format!("{TENANT}/{APP}");
    cluster.follows_app = true;
    config.cluster = Some(cluster);
    adjust(&mut config);
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    // Boxed: the configuration is large, and so is every future of a test
    // that would hold it.
    let service = Box::pin(ActorService::new_deployed(
        runtime, config, classes, snapshot,
    ))
    .await
    .unwrap();
    let follow = tokio::spawn(app.follow(service.clone(), Duration::from_millis(200)));
    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(listener, cluster_port, service.clone(), async {
        let _ = stopped.await;
    });
    let serving = Serving::new(stop, Some(served), id, data, &service);
    let _ = service.node_id_checked().await;
    Ok((
        Node {
            addr,
            service,
            _stop: serving,
            cluster: cluster_addr,
        },
        follow,
    ))
}

async fn app_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
) -> Result<Node, DeployError> {
    Ok(app_node_following(id, data, store).await?.0)
}

fn ask() -> DeleteApp {
    DeleteApp {
        resume: None,
        wait: Duration::from_secs(30),
        force: false,
        who: "test".into(),
        late: Duration::from_secs(1),
    }
}

pub(super) async fn delete(store: &Arc<dyn ObjectStore>) -> Result<String, DeployError> {
    wasmkeep_server::apps::delete_app(
        Arc::clone(store),
        "",
        TENANT,
        APP,
        &ask(),
        &mut |_| {},
        Duration::from_millis(100),
        Duration::from_millis(300),
    )
    .await
}

/// `app.recreate(late)`, again every 100 ms while it is refused as too
/// soon (its wait counts the bucket stamps' resolution too), for at most
/// 10 s.
pub(super) async fn recreate_when_quiet(app: &AppRef, late: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match app.recreate(late).await {
            Err(DeployError::Refused(m))
                if m.contains("may still land") && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => return other.unwrap(),
        }
    }
}

/// The app gets a data key, as `state seal` draws it before it encrypts anything, and the mark
/// of a secrets key that was given up. All that is there for it.
async fn plant_state_keys(store: &Arc<dyn ObjectStore>) -> Vec<(String, Vec<u8>)> {
    let key = wasmkeep_server::secrets::SecretsKey::generate().unwrap();
    let app = wasmkeep_server::state_keys::StateKeys::new(Arc::clone(store), "", "default", "shop");
    app.first(std::slice::from_ref(&key)).await.unwrap();
    let retired = "formats/default/shop/state-keys-retired/0123456789abcdef";
    store.put(&retired.into(), "x".into()).await.unwrap();
    let keys = state_keys(store).await;
    // Its reservation, its one wrapped copy, `current` and that mark.
    assert_eq!(keys.len(), 4, "{keys:?}");
    keys
}

pub(super) async fn state_keys(store: &Arc<dyn ObjectStore>) -> Vec<(String, Vec<u8>)> {
    use futures_util::StreamExt as _;
    let mut keys = Vec::new();
    let mut listed = store.list(Some(&"formats/default/shop".into()));
    while let Some(meta) = listed.next().await {
        let at = meta.unwrap().location;
        if at.as_ref().contains("/state-keys") {
            let body = store.get(&at).await.unwrap().bytes().await.unwrap();
            keys.push((at.to_string(), body.to_vec()));
        }
    }
    keys.sort();
    keys
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_an_app_stops_its_nodes_removes_its_data_and_refuses_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    // The app has a data key and is not encrypted: nodes without a secrets key serve it, and
    // no step below removes one of these: a backup of the app could still be restored.
    let data_keys = plant_state_keys(&store).await;
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    // c writes an actor, then stops with its files on disk.
    let (c, follows) = app_node_following("c", dirs[2].path(), &store)
        .await
        .unwrap();
    assert_eq!(read(c.addr, "y").await, "0");
    let r = send(c.addr, "POST", "/actor/t/y/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    follows.abort();
    drop(c);
    let a = app_node("a", dirs[0].path(), &store).await.unwrap();
    let b = app_node("b", dirs[1].path(), &store).await.unwrap();
    settle().await;
    assert_eq!(read(a.addr, "x").await, "0");
    write(a.addr, "x", 3).await;
    // A sealed secrets set goes with the app (a stand-in object).
    store
        .put(
            &object_store::path::Path::from("apps/default/shop/secrets/0000000000000001"),
            b"sealed".to_vec().into(),
        )
        .await
        .unwrap();
    let mut client = join_lobby(b.addr).await;

    let done = delete(&store).await.unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    // The nodes stopped: the socket closed with 1001, events refused, the
    // service says why.
    let (code, reason) = closed_within(&mut client, Duration::from_secs(10)).await;
    assert_eq!((code, reason.as_str()), (1001, "app deleted"));
    for node in [&a, &b] {
        tokio::time::timeout(Duration::from_secs(5), node.service.app_deleted())
            .await
            .expect("the node never stopped for the deleted app");
        let r = send(node.addr, "GET", "/actor/t/x/durable", "").await;
        assert_eq!(r.status, 503, "{}", r.body);
    }
    assert_eq!(state_keys(&store).await, data_keys);
    // Everything of the app is gone but the tombstone: histories, records,
    // versions, secrets; and the nodes' local files.
    let app = app_ref(&store);
    assert_eq!(app.app_keys().await.unwrap(), Vec::<String>::new());
    assert!(app.tombstone().await.unwrap().is_some());
    for dir in &dirs[..2] {
        assert!(
            !wasmkeep_server::local_app_dir(dir.path(), TENANT, APP).exists(),
            "local files left in {}",
            dir.path().display()
        );
    }
    // Refused from now on: a deploy, a rollback, a node's start (which
    // removes its local files of the app).
    assert!(matches!(deploy(&store).await, Err(DeployError::Deleted(_))));
    assert!(matches!(
        app.rollback(false).await,
        Err(DeployError::Deleted(_))
    ));
    let other = tempfile::tempdir().unwrap();
    let local = wasmkeep_server::local_app_dir(other.path(), TENANT, APP);
    std::fs::create_dir_all(&local).unwrap();
    assert!(matches!(
        app.prepare_local(&local).await,
        Err(DeployError::Deleted(_))
    ));
    assert!(!local.exists());
    // Run again: it finishes (nothing left), the tombstone kept.
    assert!(delete(&store).await.is_ok());
    assert!(app.tombstone().await.unwrap().is_some());

    // --recreate: the tombstone goes once nothing else is left; the name
    // deploys anew. c, whose files are from before the delete, removes them
    // before it serves: y starts empty.
    let too_soon = app.recreate(Duration::from_secs(600)).await;
    assert!(
        matches!(&too_soon, Err(DeployError::Refused(m)) if m.contains("may still land")),
        "{too_soon:?}"
    );
    let late = Duration::from_millis(500);
    assert!(recreate_when_quiet(&app, late).await);
    assert!(app.tombstone().await.unwrap().is_none());
    assert!(
        !app.recreate(late).await.unwrap(),
        "nothing to recreate twice"
    );
    deploy(&store).await.unwrap();
    assert!(wasmkeep_server::local_app_dir(dirs[2].path(), TENANT, APP).exists());
    let c = app_node("c", dirs[2].path(), &store).await.unwrap();
    assert_eq!(
        read(c.addr, "y").await,
        "0",
        "a deleted actor came back from a disk"
    );
    assert_eq!(read(c.addr, "x").await, "0");
    assert_eq!(state_keys(&store).await, data_keys);
}

/// An app below the oldest floor (ADR 0043, section 5) is not taken over, and
/// can be deleted, and created again: the old floor, or none, stays under
/// `formats/`, and leases of its old nodes too, and `--recreate` raises the one
/// so that the others do not keep a node of this version from starting.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_too_old_to_start_is_deleted_and_created_again() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let floor_key: object_store::path::Path = format!("formats/{TENANT}/{APP}/floor").into();
    for (left, leases) in [(None, false), (None, true), (Some(17), true)] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        deploy(&store).await.unwrap();
        match left {
            Some(minor) => {
                let floor = floor::encode(Minor { major: 0, minor });
                store.put(&floor_key, floor.into()).await.unwrap();
            }
            None => store.delete(&floor_key).await.unwrap(),
        }
        let state = format!("state/{TENANT}/{APP}/owners/t/x").into();
        store.put(&state, b"x".to_vec().into()).await.unwrap();
        if leases {
            let lease = format!(
                "wasmkeep-node 3\nreleased beef\n1000\ngone\nhttp://127.0.0.1:9\n0.17.6\n{TENANT}/{APP}\n\n\nserving\n\ntake ends\n"
            );
            let at = "nodes/gone".into();
            store.put(&at, lease.into_bytes().into()).await.unwrap();
        }
        // Not served, and not deployed to.
        let dir = tempfile::tempdir().unwrap();
        let (old, follow) = app_node_following("n", dir.path(), &store).await.unwrap();
        let why = old.service.node_id_checked().await.unwrap_err();
        assert!(why.contains("from 0.19 on"), "{why}");
        assert!(store.head(&"nodes/n".into()).await.is_err());
        follow.abort();
        drop(old);
        let e = deploy(&store).await.unwrap_err();
        assert!(e.to_string().contains("from 0.19 on"), "{e}");

        delete(&store).await.unwrap();
        let app = app_ref(&store);
        assert!(recreate_when_quiet(&app, Duration::from_millis(500)).await);
        let raised = store.get(&floor_key).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            &raised[..],
            floor::encode(super::floor_before()),
            "{left:?} {leases}"
        );
        // The nodes that are kept out by it are named.
        let kept_out = app.left_below_the_floor().await.unwrap();
        assert_eq!(kept_out.is_some_and(|k| k.contains("gone")), leases);
        // Nobody writes a floor twice, nor lowers one.
        assert!(!app.recreate(Duration::ZERO).await.unwrap());
        deploy(&store).await.unwrap();
        let new = app_node("n", dir.path(), &store).await.unwrap();
        new.service.node_id_checked().await.unwrap();
        settle().await;
        assert_eq!(read(new.addr, "x").await, "0");
    }
}

/// `--recreate` removes the tombstone through the client that repeats no request: a
/// repeat of one that took effect would remove the tombstone of a later `app delete`. Here
/// that client opens another bucket, so the tombstone stays in this one.
#[tokio::test]
async fn recreate_removes_the_tombstone_with_one_request() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    delete(&store).await.unwrap();
    let once = app_ref(&store).with_collector_store(Arc::new(InMemory::new()));
    assert!(recreate_when_quiet(&once, Duration::from_millis(500)).await);
    assert!(app_ref(&store).tombstone().await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn recreate_is_refused_while_data_is_left() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let app = app_ref(&store);
    assert!(app.write_tombstone("x").await.unwrap());
    assert!(!app.write_tombstone("y").await.unwrap(), "created twice");
    // A tombstone with the versions still there: not recreated.
    assert!(app.recreate(Duration::ZERO).await.is_err());
    assert!(app.tombstone().await.unwrap().is_some());
    // No such app: nothing written.
    let none = AppRef::new(Arc::clone(&store), "", TENANT, "none");
    let refused = wasmkeep_server::apps::delete_app(
        Arc::clone(&store),
        "",
        TENANT,
        "none",
        &ask(),
        &mut |_| {},
        Duration::from_millis(100),
        Duration::from_millis(100),
    )
    .await;
    assert!(
        matches!(&refused, Err(DeployError::Refused(m)) if m.contains("no such app")),
        "{refused:?}"
    );
    assert!(none.tombstone().await.unwrap().is_none());
    // A live node of a version that may ignore tombstones: refused before the
    // tombstone.
    let other = AppRef::new(Arc::clone(&store), "", TENANT, "other");
    other
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap();
    let old = format!(
        "wasmkeep-node 3\nlive test\n{0}\nn\nhttp://127.0.0.1:9\n0.3.0\ndefault/other\n",
        now_ms()
    );
    store
        .put(
            &object_store::path::Path::from("nodes/n"),
            old.into_bytes().into(),
        )
        .await
        .unwrap();
    let refused = wasmkeep_server::apps::delete_app(
        Arc::clone(&store),
        "",
        TENANT,
        "other",
        &ask(),
        &mut |_| {},
        Duration::from_millis(100),
        Duration::from_millis(100),
    )
    .await;
    assert!(
        matches!(&refused, Err(DeployError::Refused(m)) if m.contains("runs only beside")),
        "{refused:?}"
    );
    assert!(other.tombstone().await.unwrap().is_none());
}

/// A node cut off from the bucket while its app is deleted (paused, say),
/// past the horizon at which it no longer counts as live: the command
/// fences its node lease before it removes anything, so once the node is
/// back it can never renew, and it writes nothing into the deleted app.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_cut_off_through_the_delete_never_writes_again() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&shared).await.unwrap();
    let down = Arc::new(AtomicBool::new(false));
    let flaky: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let dir = tempfile::tempdir().unwrap();
    let a = app_node("a", dir.path(), &flaky).await.unwrap();
    assert_eq!(read(a.addr, "x").await, "0");
    write(a.addr, "x", 2).await;
    down.store(true, Ordering::SeqCst);
    let mut said = Vec::new();
    let done = wasmkeep_server::apps::delete_app(
        Arc::clone(&shared),
        "",
        TENANT,
        APP,
        &ask(),
        &mut |l| said.push(l),
        Duration::from_millis(200),
        Duration::from_millis(300),
    )
    .await
    .unwrap();
    assert!(done.starts_with("Deleted"), "{done}");
    assert!(said.iter().any(|l| l.contains("fenced node a")), "{said:?}");
    // Back: its lease is fenced, so it never acts again; nothing of the app
    // comes back, whatever it is sent.
    down.store(false, Ordering::SeqCst);
    for _ in 0..10 {
        let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
        assert_ne!(r.status, 200, "a fenced node ran an event: {}", r.body);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert_eq!(
        app_ref(&shared).app_keys().await.unwrap(),
        Vec::<String>::new()
    );
}

/// ADR 0035, sections 5 and 6: an app's ownership-format setting lives
/// outside its two prefixes, so neither a delete nor `--recreate` removes
/// or rewrites it: a recreated app keeps the format its name had.
#[tokio::test]
async fn delete_and_recreate_keep_the_app_format_setting() {
    use wasmkeep_cluster::app_format;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let setting = object_store::path::Path::from(app_format::key("", TENANT, APP));
    store
        .put(&setting, app_format::ENABLED_BODY.to_vec().into())
        .await
        .unwrap();
    let app = app_ref(&store);
    assert!(
        !app.app_keys()
            .await
            .unwrap()
            .iter()
            .any(|k| k.contains("formats/")),
        "not one of the app's keys"
    );
    delete(&store).await.unwrap();
    assert!(recreate_when_quiet(&app, Duration::from_millis(500)).await);
    let body = store.get(&setting).await.unwrap().bytes().await.unwrap();
    assert_eq!(&body[..], app_format::ENABLED_BODY);
}

/// A seen tombstone refuses every node link (ADR 0030, section 4), and
/// the command says when to run the listings that remove late uploads.
#[tokio::test(flavor = "multi_thread")]
async fn a_tombstone_refuses_every_node_link() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &store).await.unwrap();
    settle().await;
    let r = send_runnable(a.addr, "PUT", "/actor/blob/x/b/k", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = send_runnable(a.addr, "GET", "/actor/blob/x/link/k", "").await;
    let url = r.body.trim().to_owned();
    let path = url
        .strip_prefix(&format!("http://{}", a.addr))
        .unwrap()
        .to_owned();
    assert_eq!(send(a.addr, "GET", &path, "").await.status, 200);
    let refused = async {
        eventually(
            "the link is refused once the tombstone is seen",
            async || match try_send(a.addr, "GET", &path, "").await {
                Ok(r) => r.status != 200,
                Err(_) => true,
            },
        )
        .await;
        if let Ok(r) = try_send(a.addr, "GET", &path, "").await {
            assert!(matches!(r.status, 403 | 503), "{} {}", r.status, r.body);
        }
    };
    let (done, ()) = tokio::join!(delete(&store), refused);
    let done = done.unwrap();
    assert!(done.contains("--resume "), "{done}");
    assert!(done.contains("in 60 min"), "{done}");
}

/// A bucket that lands a node lease's `released` write, then answers it
/// only once `open` is set: the node stays between its release, which
/// lets `app delete` remove the app's data, and the end of its stop.
#[derive(Debug)]
struct HeldRelease {
    inner: Arc<dyn ObjectStore>,
    held: AtomicBool,
    open: tokio::sync::watch::Sender<bool>,
}

impl std::fmt::Display for HeldRelease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "held-release")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldRelease {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let body: Vec<u8> = (&b).into_iter().flat_map(|c| c.to_vec()).collect();
        let released = wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&body)
            .is_some_and(|l| l.state == wasmkeep_cluster::node_lease::NodeState::Released);
        let put = self.inner.put_opts(p, b, o).await;
        if released && put.is_ok() {
            self.held.store(true, Ordering::SeqCst);
            let _ = self.open.subscribe().wait_for(|o| *o).await;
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

/// ADR 0030, section 4: a node that has seen the app's tombstone refuses
/// every node link from then on, not only once its stop is over. The stop
/// releases the node lease, `app delete` then removes the app's files, and
/// the rest of the stop can still run: a link used meanwhile was honoured
/// (a download answered `404 no such file`, an upload was taken).
#[tokio::test(flavor = "multi_thread")]
async fn a_link_is_refused_while_the_node_stops_for_the_tombstone() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&inner).await.unwrap();
    let held = Arc::new(HeldRelease {
        inner: Arc::clone(&inner),
        held: AtomicBool::new(false),
        open: tokio::sync::watch::Sender::new(false),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&held) as Arc<dyn ObjectStore>;
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &store).await.unwrap();
    settle().await;
    let r = send_runnable(a.addr, "PUT", "/actor/blob/x/b/k", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = send_runnable(a.addr, "GET", "/actor/blob/x/link/k", "").await;
    let url = r.body.trim().to_owned();
    let path = url
        .strip_prefix(&format!("http://{}", a.addr))
        .unwrap()
        .to_owned();
    assert_eq!(send(a.addr, "GET", &path, "").await.status, 200);
    let between = async {
        eventually(
            "the node lease is released and the file removed",
            async || {
                held.held.load(Ordering::SeqCst)
                    && !app_ref(&inner)
                        .app_keys()
                        .await
                        .unwrap()
                        .iter()
                        .any(|k| k.contains("/blobs/"))
            },
        )
        .await;
        let r = send(a.addr, "GET", &path, "").await;
        let stopped = tokio::time::timeout(Duration::ZERO, a.service.app_deleted())
            .await
            .is_ok();
        held.open.send_replace(true);
        (r, stopped)
    };
    let (done, (r, stopped)) = tokio::join!(delete(&inner), between);
    assert!(
        !stopped,
        "the node's stop was over: the test proves nothing"
    );
    assert_eq!(r.status, 403, "{}", r.body);
    let done = done.unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
}

/// Actor names that `encode_segment` escapes (`:`, a space, `%`, `/`,
/// uppercase, `~`), as the directory and broadcast-group actors of big
/// rooms have: written as `bg%3Alobby`, a node's key goes through
/// `Path::from`, which escapes the `%` again, so the bucket holds
/// `bg%253Alobby`. Hand-made keys use that same spelling; two actors are
/// written by a node to show it is the one nodes use.
async fn escaped_actors(store: &Arc<dyn ObjectStore>) {
    for (class, name) in [
        ("directory", "bg:lobby"),
        ("t", "directory/bg:lobby"),
        ("t", "room 1"),
        ("t", "a%b"),
    ] {
        let encoded = wasmkeep_storage::encode_segment(name);
        for key in [
            format!(
                "state/{TENANT}/{APP}/actors/{class}/{encoded}/snapshot/0000000000000001-0000000000000001.ltx"
            ),
            format!("state/{TENANT}/{APP}/owners/{class}/{encoded}"),
        ] {
            store
                .put(&object_store::path::Path::from(key), b"x".to_vec().into())
                .await
                .unwrap();
        }
    }
    assert_listed(
        store,
        &[
            "/actors/directory/bg%253Alobby/",
            "/owners/directory/bg%253Alobby",
            "/actors/t/directory%252Fbg%253Alobby/",
            "/actors/t/room%25201/",
            "/actors/t/a%2525b/",
        ],
    )
    .await;
}

/// Asserts the app's listing has a key containing each of `spelled`.
async fn assert_listed(store: &Arc<dyn ObjectStore>, spelled: &[&str]) {
    let listed = app_ref(store).app_keys().await.unwrap();
    for spelled in spelled {
        assert!(
            listed.iter().any(|k| k.contains(spelled)),
            "no key with {spelled} in {listed:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_an_app_removes_actors_whose_names_are_escaped() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let a = app_node("a", dir.path(), &store).await.unwrap();
    settle().await;
    for name in ["bg:lobby", "Room~1"] {
        assert_eq!(read(a.addr, name).await, "0");
        write(a.addr, name, 2).await;
    }
    escaped_actors(&store).await;
    assert_listed(
        &store,
        &["/actors/t/bg%253Alobby/", "/actors/t/%2552oom%257E1/"],
    )
    .await;

    let done = delete(&store).await.unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    let app = app_ref(&store);
    assert_eq!(app.app_keys().await.unwrap(), Vec::<String>::new());
    assert!(app.tombstone().await.unwrap().is_some());
}

/// A bucket a delete gave up on (its tombstone written, the escaped keys
/// left): `--resume` removes them, with no migration of the keys.
#[tokio::test(flavor = "multi_thread")]
async fn resuming_an_app_delete_removes_escaped_keys_left_behind() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    escaped_actors(&store).await;
    let app = app_ref(&store);
    let id = wasmkeep_cluster::control::new_request_id();
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    assert!(
        app.write_tombstone(&format!(
            "wasmkeep-app-deleted 1\nby test\nat {at}\nid {id}\n"
        ))
        .await
        .unwrap()
    );

    let done = wasmkeep_server::apps::delete_app(
        Arc::clone(&store),
        "",
        TENANT,
        APP,
        &DeleteApp {
            resume: Some(id.clone()),
            ..ask()
        },
        &mut |_| {},
        Duration::from_millis(100),
        Duration::from_millis(300),
    )
    .await
    .unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    assert_eq!(app.app_keys().await.unwrap(), Vec::<String>::new());
}

/// Counts the listed keys read before the tombstone is written.
#[derive(Debug)]
struct ListedBeforeTombstone {
    inner: Arc<dyn ObjectStore>,
    listed: Arc<AtomicUsize>,
    at_tombstone: std::sync::Mutex<Option<usize>>,
}

impl std::fmt::Display for ListedBeforeTombstone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "listed-before-tombstone")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ListedBeforeTombstone {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if p.as_ref().ends_with("/deleted") {
            self.at_tombstone
                .lock()
                .unwrap()
                .get_or_insert(self.listed.load(Ordering::SeqCst));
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
        use futures_util::StreamExt as _;
        let listed = Arc::clone(&self.listed);
        self.inner
            .list(p)
            .inspect(move |_| {
                listed.fetch_add(1, Ordering::SeqCst);
            })
            .boxed()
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

/// A bucket in which something happens at a chosen moment of a command.
#[derive(Debug)]
struct Meanwhile {
    inner: Arc<dyn ObjectStore>,
    /// A `deploy --recreate` and its first objects, right before the first
    /// listing of the app's state that finds the app deleted.
    recreate_at_listing: bool,
    /// An `app delete` that begins a round, right before `--recreate` writes
    /// its marker.
    delete_at_recreated: bool,
    done: Arc<std::sync::atomic::AtomicBool>,
}

const NEW_OBJECTS: [&str; 2] = ["apps/default/shop/current", "state/default/shop/owners/c/n"];

impl std::fmt::Display for Meanwhile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "meanwhile")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Meanwhile {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.delete_at_recreated
            && p.as_ref().ends_with("/recreated")
            && !self.done.swap(true, Ordering::SeqCst)
        {
            // Stamps are whole seconds on a real bucket; here the body differs.
            app_ref(&self.inner).begin_round().await.unwrap();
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
        use futures_util::StreamExt as _;
        let state = p.is_some_and(|p| p.as_ref() == format!("state/{TENANT}/{APP}"));
        if !(self.recreate_at_listing && state) {
            return self.inner.list(p);
        }
        let (inner, done, p) = (Arc::clone(&self.inner), Arc::clone(&self.done), p.cloned());
        futures_util::stream::once(async move {
            let tombstone = format!("apps/{TENANT}/{APP}/deleted").into();
            let deleted = inner.get(&tombstone).await.ok();
            if let Some(deleted) = deleted
                && !done.swap(true, Ordering::SeqCst)
            {
                // What `--recreate` does once the app is empty, and a deploy after it.
                let body = deleted.bytes().await.unwrap();
                let recreated = format!("apps/{TENANT}/{APP}/recreated").into();
                inner.put(&recreated, body.into()).await.unwrap();
                inner.delete(&tombstone).await.unwrap();
                for key in NEW_OBJECTS {
                    inner
                        .put(&key.into(), b"new".to_vec().into())
                        .await
                        .unwrap();
                }
            }
            inner.list(p.as_ref())
        })
        .flatten()
        .boxed()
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

/// An `app delete` and a `deploy --recreate` at the same moment: the delete
/// has read the tombstone, the app is created again and takes its first
/// objects, and the delete lists. It removed them, and the marker that the
/// new app's nodes compare their files with. Now it reads the tombstone once
/// more right before it deletes, and leaves `recreated` alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_leaves_alone_an_app_created_again_before_its_listing() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&inner).await.unwrap();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let store: Arc<dyn ObjectStore> = Arc::new(Meanwhile {
        inner: Arc::clone(&inner),
        recreate_at_listing: true,
        delete_at_recreated: false,
        done: Arc::clone(&done),
    });
    let stopped = delete(&store).await.unwrap_err().to_string();
    assert!(stopped.contains("incarnation changed"), "{stopped}");
    assert!(done.load(Ordering::SeqCst));
    let app = app_ref(&inner);
    assert!(app.tombstone().await.unwrap().is_none());
    assert!(app.was_recreated().await.unwrap());
    for key in NEW_OBJECTS {
        let body = inner.get(&key.into()).await.unwrap().bytes().await.unwrap();
        assert_eq!(body.as_ref(), b"new", "{key}");
    }
}

/// `deploy --recreate` waits out the mark that an `app delete` writes
/// before each round of its deletes, as it waits out the tombstone; and
/// it looks at the mark once more before it takes the
/// tombstone away.
#[tokio::test(flavor = "multi_thread")]
async fn a_recreate_waits_for_a_delete_that_is_at_work() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&inner).await.unwrap();
    delete(&inner).await.unwrap();
    let app = app_ref(&inner);
    // The tombstone is old enough; a round of another `app delete` begins.
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    app.begin_round().await.unwrap();
    let too_soon = app.recreate(Duration::from_secs(2)).await.unwrap_err();
    assert!(
        too_soon.to_string().contains("may still land"),
        "{too_soon}"
    );

    // And one that begins after the wait was over, before the tombstone goes.
    let store: Arc<dyn ObjectStore> = Arc::new(Meanwhile {
        inner: Arc::clone(&inner),
        recreate_at_listing: false,
        delete_at_recreated: true,
        done: Arc::default(),
    });
    let at_work = app_ref(&store).recreate(Duration::ZERO).await.unwrap_err();
    assert!(at_work.to_string().contains("is at work"), "{at_work}");
    assert!(app.tombstone().await.unwrap().is_some());
    assert!(app.recreate(Duration::ZERO).await.unwrap());
}

/// The tombstone is written before the app's keys are listed, not after:
/// an app with a long history has hundreds of thousands of keys, and
/// listing them all first held the tombstone back for minutes on a real
/// bucket, its nodes serving the app meanwhile. Its `at` is when it was
/// written.
#[tokio::test(flavor = "multi_thread")]
async fn the_tombstone_is_written_before_the_apps_keys_are_listed() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&inner).await.unwrap();
    // A long history: 3,000 objects under the app's state prefix.
    for i in 0..3_000 {
        inner
            .put(
                &format!("state/{TENANT}/{APP}/actors/t/x/wal/{i:016}.ltx").into(),
                b"x".to_vec().into(),
            )
            .await
            .unwrap();
    }
    let store = Arc::new(ListedBeforeTombstone {
        inner: Arc::clone(&inner),
        listed: Arc::new(AtomicUsize::new(0)),
        at_tombstone: std::sync::Mutex::new(None),
    });
    let before = now_ms();
    let done = wasmkeep_server::apps::delete_app(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        "",
        TENANT,
        APP,
        &ask(),
        &mut |_| {},
        Duration::from_millis(100),
        Duration::from_millis(300),
    )
    .await
    .unwrap();
    assert!(done.starts_with("Deleted"), "{done}");
    let listed = store
        .at_tombstone
        .lock()
        .unwrap()
        .expect("no tombstone written");
    assert!(
        listed <= 10,
        "{listed} keys listed before the tombstone was written"
    );
    let body = app_ref(&inner).tombstone().await.unwrap().unwrap();
    let at: u64 = body
        .lines()
        .find_map(|l| l.strip_prefix("at "))
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        at >= before,
        "the tombstone's `at` is before the command ran"
    );
}

/// The store nodes read through: the manifest of the version
/// [`break_deploys`] names never answers, as in a bucket outage of that
/// key alone.
pub(super) fn outage_of_the_next_manifest(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(super::ingress_limits::ManifestOutage(
        Arc::clone(store),
        "/future/manifest",
    ))
}

/// Puts a `current` naming a version whose manifest a node reading through
/// [`outage_of_the_next_manifest`] cannot read: every deploy check of that
/// node fails from then with a bucket error (it stays ready, serving the
/// version it has), and its follower backs off, doubling its wait.
pub(super) async fn break_deploys(store: &Arc<dyn ObjectStore>, tenant: &str, app: &str) {
    let app_ref = AppRef::new(Arc::clone(store), "", tenant, app);
    let current = app_ref.current().await.unwrap().unwrap();
    store
        .put(
            &format!("apps/{tenant}/{app}/current").into(),
            format!("future {} 3\n", current.seq + 1)
                .into_bytes()
                .into(),
        )
        .await
        .unwrap();
    // Its nodes read `current` again once this has changed.
    app_ref.announce_change().await.unwrap();
}

/// How often each key of the bucket was read ([`super::change_marker::Watched`]).
pub(super) type Reads = std::sync::Mutex<std::collections::BTreeMap<String, usize>>;

/// Waits until a node whose deploys fail ([`break_deploys`]) backs off, and looks for the
/// tombstone meanwhile: five times between two of its full checks, which read `current`, once
/// two of them have failed. Counted in its reads, not in seconds: a machine that stands still
/// makes no difference.
pub(super) async fn looks_while_it_backs_off(reads: &Reads) {
    use super::change_marker::reads_of;
    let started = std::time::Instant::now();
    let failed_twice = reads_of(reads, "current") + 2;
    let (mut looks, mut checks) = (0, 0);
    loop {
        let (looked, checked) = (reads_of(reads, "deleted"), reads_of(reads, "current"));
        if checked < failed_twice || checked != checks {
            (looks, checks) = (looked, checked);
        } else if looked >= looks + 5 {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "no looks for the tombstone between two checks for a new deploy"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Writes the app's tombstone, and waits until the node has stopped serving the app: its next
/// look finds it, and the stop reads it once more.
pub(super) async fn stops_at_its_next_look(
    store: &Arc<dyn ObjectStore>,
    service: &ActorService,
    reads: &Reads,
) {
    use super::change_marker::reads_of;
    assert!(app_ref(store).write_tombstone("test").await.unwrap());
    // Counted from here: it may have looked any number of times before the write was made.
    let before = reads_of(reads, "deleted");
    tokio::time::timeout(Duration::from_secs(60), service.app_deleted())
        .await
        .expect("the node did not stop at the tombstone");
    let looks = reads_of(reads, "deleted") - before;
    assert!(looks <= 3, "seen after {looks} looks only");
}

/// ADR 0028, section 5: the tombstone is checked every period even while
/// the node backs off from a deploy it cannot apply (a backoff that grows
/// to 300 s): the node stops serving the app within a few periods, not at
/// its next full deploy check.
#[tokio::test(flavor = "multi_thread")]
async fn a_tombstone_is_seen_within_a_few_periods_while_deploys_fail() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (watched, reads, _) =
        super::change_marker::Watched::over(&outage_of_the_next_manifest(&store));
    let (a, _follows) = app_node_following("a", dir.path(), &watched).await.unwrap();
    settle().await;
    assert_eq!(read(a.addr, "x").await, "0");
    break_deploys(&store, TENANT, APP).await;
    looks_while_it_backs_off(&reads).await;
    // It keeps serving the version it has.
    assert_eq!(read(a.addr, "x").await, "0");
    stops_at_its_next_look(&store, &a.service, &reads).await;
    let r = send(a.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 503, "{}", r.body);
}

/// #563: a collection that runs while `app delete` waits for the app's
/// nodes (the tombstone written, `current` still there) sends no delete
/// of a version directory. Once the delete is done, `--recreate` and a
/// first deploy of the same components by a `wasmkeep` before 0.19 (#578)
/// make the app's first version id again, and a delete sent after the
/// tombstone could land on it: a
/// bucket client may still deliver a request until its timeout, and
/// `--recreate` waits that long only from the tombstone. The bucket holds
/// the collector's first such delete until the recreated version is
/// current, then lands it; the version `current` names must be whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_collection_beside_a_delete_leaves_the_recreated_version_whole() {
    let gate = Arc::new(Gate::default());
    let store: Arc<dyn ObjectStore> = Arc::new(HeldVersionDelete {
        inner: Arc::new(InMemory::new()),
        gate: Arc::clone(&gate),
    });
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let code = |i: usize| {
        if i.is_multiple_of(2) {
            counter_wasm().to_vec()
        } else {
            test_actor_wasm().to_vec()
        }
    };
    // Seven versions in a line: the first, beyond the current one and the
    // five before it, is the lineage rule's to collect.
    let first = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    for i in 1..7 {
        app.deploy(&rt, vec![("c".into(), code(i))]).await.unwrap();
    }
    // `app delete` has written its tombstone and waits for the app's nodes
    // to stop: nothing is removed yet.
    let tombstone = format!(
        "wasmkeep-app-deleted 1\nby test\nat {}\nid 0123456789abcdef0123456789abcdef\n",
        now_ms()
    );
    assert!(app.write_tombstone(&tombstone).await.unwrap());
    gate.armed.store(true, Ordering::SeqCst);
    let mut collector = tokio::spawn({
        let app = app_ref(&store);
        async move {
            app.collect_versions(wasmkeep_server::apps::KEEP_PREVIOUS, Duration::ZERO)
                .await
        }
    });
    let sent = tokio::select! {
        () = gate.reached.notified() => true,
        done = &mut collector => {
            done.unwrap().unwrap();
            // It sent none: `app delete`'s own deletes are not held.
            gate.armed.store(false, Ordering::SeqCst);
            false
        }
    };
    // The delete finishes, the name is used again, and the components
    // deployed first are deployed again (they made the first version id
    // again before #578).
    let done = delete(&store).await.unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    assert!(app.recreate(Duration::ZERO).await.unwrap());
    let again = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    assert_ne!(again.version, first.version, "an id of its own (#578)");
    assert!(!sent, "a delete was sent after the tombstone");
    // The held delete lands now, and the pass goes on if it does.
    gate.open.send_replace(true);
    if sent {
        let _ = collector.await.unwrap();
    }
    let current = app.current().await.unwrap().unwrap();
    assert_eq!(current.version, again.version);
    for key in ["manifest", "c.wasm"] {
        let path = object_store::path::Path::from(format!(
            "apps/{TENANT}/{APP}/{}/{key}",
            current.version
        ));
        assert!(
            store.head(&path).await.is_ok(),
            "{key} of the current version is gone (the collector sent a delete after the \
             tombstone: {sent})"
        );
    }
}

/// #577 (A): a collection's delete answered 503 is sent again only by the
/// pass, behind a fresh read of the app, never by its bucket client. The
/// collector's client (`AppRef::with_collector_store`) holds the answer to
/// its first version delete while `app delete` runs, `--recreate` reuses
/// the name and the same components are deployed, then answers 503. A
/// client that resent it would delete an object of the version `current`
/// names, had a `wasmkeep` before 0.19 deployed it (#578); the pass reads the app again, finds it
/// recreated, and sends nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn a_collection_delete_answered_503_is_not_resent_on_the_recreated_app() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let gate = Arc::new(Gate::default());
    gate.unavailable.store(true, Ordering::SeqCst);
    let deletes: Arc<dyn ObjectStore> = Arc::new(HeldVersionDelete {
        inner: Arc::clone(&store),
        gate: Arc::clone(&gate),
    });
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let code = |i: usize| {
        if i.is_multiple_of(2) {
            counter_wasm().to_vec()
        } else {
            test_actor_wasm().to_vec()
        }
    };
    let first = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    for i in 1..7 {
        app.deploy(&rt, vec![("c".into(), code(i))]).await.unwrap();
    }
    gate.armed.store(true, Ordering::SeqCst);
    let collector = tokio::spawn({
        let app = app_ref(&store).with_collector_store(deletes);
        async move {
            app.collect_versions(wasmkeep_server::apps::KEEP_PREVIOUS, Duration::ZERO)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
        .await
        .expect("the pass sends its first version delete");
    let done = delete(&store).await.unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    assert!(recreate_when_quiet(&app, Duration::ZERO).await);
    let again = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    assert_ne!(again.version, first.version, "an id of its own (#578)");
    // Answered 503 now.
    gate.open.send_replace(true);
    assert_eq!(collector.await.unwrap().unwrap(), 0);
    assert_eq!(
        gate.sent.load(Ordering::SeqCst),
        1,
        "a delete was sent again"
    );
    let current = app.current().await.unwrap().unwrap();
    assert_eq!(current.version, again.version);
    for key in ["manifest", "c.wasm"] {
        let path = object_store::path::Path::from(format!(
            "apps/{TENANT}/{APP}/{}/{key}",
            current.version
        ));
        assert!(
            store.head(&path).await.is_ok(),
            "{key} of the current version is gone"
        );
    }
}

/// #577 (B): `--recreate` judges its wait on the bucket's clock, never on
/// its own machine's. Here the recreating machine's clock is 60 s ahead of
/// the bucket's (and of the deleting machine's, which wrote the
/// tombstone's `at`): the bucket's stamps are 60 s behind this process's
/// clock. A collection sent its first version delete before the tombstone
/// was written, and the bucket holds it for 1 s, well within `late`.
/// Judged on the local clock, the tombstone looks a minute old, the
/// recreate goes ahead at once, and the held delete lands after it: on the
/// new app's first version, had a `wasmkeep` before 0.19 deployed it (#578).
#[tokio::test(flavor = "multi_thread")]
async fn a_recreate_on_a_clock_ahead_waits_for_a_delete_sent_before_the_tombstone() {
    const AHEAD: Duration = Duration::from_secs(60);
    let gate = Arc::new(Gate::default());
    let store: Arc<dyn ObjectStore> = Arc::new(StampsBehind {
        inner: Arc::new(HeldVersionDelete {
            inner: Arc::new(InMemory::new()),
            gate: Arc::clone(&gate),
        }),
        behind: AHEAD,
    });
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let code = |i: usize| {
        if i.is_multiple_of(2) {
            counter_wasm().to_vec()
        } else {
            test_actor_wasm().to_vec()
        }
    };
    let first = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    for i in 1..7 {
        app.deploy(&rt, vec![("c".into(), code(i))]).await.unwrap();
    }
    // The collection sends its first delete of the first version before
    // any tombstone: the bucket holds it.
    gate.armed.store(true, Ordering::SeqCst);
    let collector = tokio::spawn({
        let app = app_ref(&store);
        async move {
            app.collect_versions(wasmkeep_server::apps::KEEP_PREVIOUS, Duration::ZERO)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
        .await
        .expect("the collection sends a delete of the first version");
    // `app delete`, by a machine whose clock agrees with the bucket's.
    let behind = u64::try_from(AHEAD.as_millis()).unwrap();
    let tombstone = format!(
        "wasmkeep-app-deleted 1\nby test\nat {}\nid 0123456789abcdef0123456789abcdef\n",
        now_ms() - behind
    );
    assert!(app.write_tombstone(&tombstone).await.unwrap());
    let done = delete(&store).await.unwrap();
    assert!(done.starts_with("Deleted default/shop"), "{done}");
    // The held delete lands 1 s from now.
    let opener = tokio::spawn({
        let gate = Arc::clone(&gate);
        async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            gate.open.send_replace(true);
        }
    });
    let late = Duration::from_secs(5);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut refused = 0;
    loop {
        match app.recreate(late).await {
            Ok(true) => break,
            Err(DeployError::Refused(m))
                if m.contains("may still land") && tokio::time::Instant::now() < deadline =>
            {
                refused += 1;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            other => panic!("{other:?}"),
        }
    }
    // The held delete had landed by the time the recreate went ahead.
    assert!(*gate.open.borrow(), "--recreate did not wait it out");
    // Refused first: the tombstone is seconds old on the bucket's clock.
    assert!(refused > 0, "--recreate went ahead at once");
    let again = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    assert_ne!(again.version, first.version, "an id of its own (#578)");
    opener.await.unwrap();
    let _ = collector.await.unwrap();
    let current = app.current().await.unwrap().unwrap();
    assert_eq!(current.version, again.version);
    for key in ["manifest", "c.wasm"] {
        let path = object_store::path::Path::from(format!(
            "apps/{TENANT}/{APP}/{}/{key}",
            current.version
        ));
        assert!(
            store.head(&path).await.is_ok(),
            "{key} of the current version is gone (the recreate was refused {refused} times)"
        );
    }
}

/// #578: a delete sent for the deleted app, by a collection or by `app
/// delete` itself, may land at any time after its name is used again: the
/// same components get another version id, so none of it is the new app's.
/// Here nothing is waited out (`late` is zero), and the held delete lands
/// after the new app's first deploy, or before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_of_the_deleted_app_never_lands_on_the_recreated_one() {
    let rt = deploy_runtime();
    let code = |i: usize| {
        if i.is_multiple_of(2) {
            counter_wasm().to_vec()
        } else {
            test_actor_wasm().to_vec()
        }
    };
    for lands_first in [false, true] {
        let gate = Arc::new(Gate::default());
        let store: Arc<dyn ObjectStore> = Arc::new(HeldVersionDelete {
            inner: Arc::new(InMemory::new()),
            gate: Arc::clone(&gate),
        });
        let app = app_ref(&store);
        let first = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
        for i in 1..7 {
            app.deploy(&rt, vec![("c".into(), code(i))]).await.unwrap();
        }
        gate.armed.store(true, Ordering::SeqCst);
        let collector = tokio::spawn({
            let app = app_ref(&store);
            async move {
                app.collect_versions(wasmkeep_server::apps::KEEP_PREVIOUS, Duration::ZERO)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
            .await
            .expect("the pass sends its first version delete");
        delete(&store).await.unwrap();
        assert!(app.recreate(Duration::ZERO).await.unwrap());
        let mut collector = Some(collector);
        if lands_first {
            gate.open.send_replace(true);
            let _ = collector.take().unwrap().await.unwrap();
        }
        let again = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
        gate.open.send_replace(true);
        if let Some(collector) = collector {
            let _ = collector.await.unwrap();
        }
        whole(&app, &again.version).await;
        assert_ne!(again.version, first.version);
        // The same components again change nothing, as ever.
        let same = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
        assert_eq!(same, again);
    }
}

/// That every object the version `id` names is there.
async fn whole(app: &AppRef, id: &str) {
    let manifest = app.manifest(id).await.unwrap();
    let missing = app.missing_objects(id, &manifest).await.unwrap();
    assert!(missing.is_empty(), "{missing:?}");
}

/// #578: a first deploy held while the app is deleted and created again.
/// Held before its switch, it is refused, and leaves nothing current. Held
/// in its write of `current`, which the bucket then takes, since neither
/// app has one: the version is written again under another id, so a delete
/// that `app delete` sent for the first one, landing last, takes nothing of
/// what `current` names.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_deploy_held_across_a_recreate_leaves_no_broken_version() {
    for held_at in ["manifest", "current"] {
        let gate = Arc::new(Gate::default());
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::new(HeldVersionDelete {
            inner: Arc::clone(&inner),
            gate: Arc::clone(&gate),
        });
        let app = app_ref(&inner);
        *gate.hold_put.lock().unwrap() = Some(held_at);
        let early = tokio::spawn({
            let app = app_ref(&store);
            async move {
                app.deploy(
                    &deploy_runtime(),
                    vec![("c".into(), counter_wasm().to_vec())],
                )
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(60), gate.reached.notified())
            .await
            .expect("the deploy reaches its write");
        let written = app.app_keys().await.unwrap();
        assert!(app.write_tombstone("test").await.unwrap());
        app.delete_keys(&written).await.unwrap();
        assert!(app.recreate(Duration::ZERO).await.unwrap());
        gate.open.send_replace(true);
        let early = early.await.unwrap();
        if held_at == "manifest" {
            assert!(matches!(early, Err(DeployError::Conflict)), "{early:?}");
            assert_eq!(app.current().await.unwrap(), None);
            continue;
        }
        let current = early.unwrap();
        assert_eq!(app.current().await.unwrap(), Some(current.clone()));
        // Sent for the app that went, landing now.
        for key in written {
            let _ = inner.delete(&key.into()).await;
        }
        whole(&app, &current.version).await;
    }
}

/// A bucket whose clock is `behind` this process's: every `Last-Modified`
/// it reports is that much earlier than the local time of the write.
#[derive(Debug)]
struct StampsBehind {
    inner: Arc<dyn ObjectStore>,
    behind: Duration,
}

impl std::fmt::Display for StampsBehind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stamps-behind")
    }
}

#[async_trait::async_trait]
impl ObjectStore for StampsBehind {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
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
        let mut got = self.inner.get_opts(p, o).await?;
        got.meta.last_modified -= self.behind;
        Ok(got)
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        let behind = self.behind;
        self.inner
            .list(p)
            .map(move |m| {
                m.map(|mut m| {
                    m.last_modified -= behind;
                    m
                })
            })
            .boxed()
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        let mut listed = self.inner.list_with_delimiter(p).await?;
        for m in &mut listed.objects {
            m.last_modified -= self.behind;
        }
        Ok(listed)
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

/// When [`HeldVersionDelete`] holds a delete.
#[derive(Debug, Default)]
struct Gate {
    armed: AtomicBool,
    reached: tokio::sync::Notify,
    open: tokio::sync::watch::Sender<bool>,
    /// The held delete is then answered 503 and not applied.
    unavailable: AtomicBool,
    /// Deletes of objects in version directories sent.
    sent: AtomicUsize,
    /// Holds the first write of a key that ends in this instead, before
    /// it is applied.
    hold_put: std::sync::Mutex<Option<&'static str>>,
}

/// A bucket that, once `armed`, holds the first delete of an object in a
/// version directory until `open` is set, then lands it: a delete sent
/// that lands late.
#[derive(Debug)]
struct HeldVersionDelete {
    inner: Arc<dyn ObjectStore>,
    gate: Arc<Gate>,
}

impl std::fmt::Display for HeldVersionDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "held-version-delete")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldVersionDelete {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let hold = {
            let mut hold = self.gate.hold_put.lock().unwrap();
            let hit = hold.is_some_and(|end| p.as_ref().ends_with(end));
            if hit {
                *hold = None;
            }
            hit
        };
        if hold {
            self.gate.reached.notify_one();
            let _ = self.gate.open.subscribe().wait_for(|o| *o).await;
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
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        use futures_util::StreamExt as _;
        let inner = Arc::clone(&self.inner);
        let gate = Arc::clone(&self.gate);
        paths
            .then(move |p| {
                let (inner, gate) = (Arc::clone(&inner), Arc::clone(&gate));
                async move {
                    let p = p?;
                    let in_version = p
                        .as_ref()
                        .strip_prefix(&format!("apps/{TENANT}/{APP}/"))
                        .and_then(|rest| rest.split_once('/'))
                        .is_some_and(|(dir, _)| dir.len() == 16);
                    if in_version {
                        gate.sent.fetch_add(1, Ordering::SeqCst);
                    }
                    if in_version && gate.armed.swap(false, Ordering::SeqCst) {
                        gate.reached.notify_one();
                        let _ = gate.open.subscribe().wait_for(|o| *o).await;
                        if gate.unavailable.load(Ordering::SeqCst) {
                            return Err(object_store::Error::Generic {
                                store: "held-version-delete",
                                source: "503 Service Unavailable".into(),
                            });
                        }
                    }
                    inner.delete(&p).await?;
                    Ok(p)
                }
            })
            .boxed()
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

/// #563, the writer's side: a delete sent before a deploy writes
/// `current` and landing right after it (the bucket lands it inside the
/// write of `current`) takes an object of the version just made current.
/// The deploy finds it gone and writes it again, from what it holds:
/// the manifest, or a component.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_writes_again_what_a_late_delete_took_from_its_version() {
    for file in ["manifest", "c.wasm"] {
        let lands = Arc::new(LandsOnCurrent::default());
        let store: Arc<dyn ObjectStore> = Arc::new(DeleteOnCurrent {
            inner: Arc::new(InMemory::new()),
            lands: Arc::clone(&lands),
        });
        let app = app_ref(&store);
        let rt = deploy_runtime();
        app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
            .await
            .unwrap();
        *lands.file.lock().unwrap() = Some(file.to_owned());
        let next = app
            .deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
            .await
            .unwrap();
        assert!(lands.file.lock().unwrap().is_none(), "the delete landed");
        for key in ["manifest", "c.wasm"] {
            let path = object_store::path::Path::from(format!(
                "apps/{TENANT}/{APP}/{}/{key}",
                next.version
            ));
            assert!(store.head(&path).await.is_ok(), "{file}: {key} is gone");
        }
        let manifest = app.manifest(&next.version).await.unwrap();
        assert_eq!(
            app.missing_objects(&next.version, &manifest).await.unwrap(),
            Vec::<String>::new()
        );
    }
}

/// #563, #578, for a rollback: an object of the version it wrote that goes
/// right after the write of `current` is copied again from the version it
/// went back to; one that was gone there before fails the rollback, which
/// changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_copies_again_what_a_late_delete_took_or_changes_nothing() {
    let lands = Arc::new(LandsOnCurrent::default());
    let store: Arc<dyn ObjectStore> = Arc::new(DeleteOnCurrent {
        inner: Arc::new(InMemory::new()),
        lands: Arc::clone(&lands),
    });
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let first = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    app.deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    *lands.file.lock().unwrap() = Some("c.wasm".to_owned());
    let back = app.rollback(false).await.unwrap();
    assert!(lands.file.lock().unwrap().is_none(), "the delete landed");
    assert_eq!(back.copy_of.as_ref(), Some(&first.version));
    whole(&app, &back.current.version).await;

    let next = app
        .deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    let key = format!("apps/{TENANT}/{APP}/{}/c.wasm", back.current.version);
    store.delete(&key.into()).await.unwrap();
    let refused = app.rollback(false).await;
    assert!(
        matches!(&refused, Err(e) if e.to_string().contains("c.wasm")),
        "{refused:?}"
    );
    assert_eq!(app.current().await.unwrap(), Some(next));
}

/// #577 (C): a deploy of what is already current checks that version's
/// objects too, as a deploy that writes `current` does: a component a
/// late delete took from the current version is written again from the
/// bytes the deploy was given.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_of_the_current_version_writes_again_what_a_late_delete_took() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let classes = || {
        vec![
            ("c".to_owned(), counter_wasm().to_vec()),
            ("d".to_owned(), test_actor_wasm().to_vec()),
        ]
    };
    let first = app.deploy(&rt, classes()).await.unwrap();
    let component =
        object_store::path::Path::from(format!("apps/{TENANT}/{APP}/{}/c.wasm", first.version));
    store.delete(&component).await.unwrap();
    let again = app.deploy(&rt, classes()).await.unwrap();
    assert_eq!(
        (&again.version, again.seq),
        (&first.version, first.seq),
        "nothing new deployed"
    );
    assert!(store.head(&component).await.is_ok(), "c.wasm is gone");
    let manifest = app.manifest(&first.version).await.unwrap();
    assert_eq!(
        app.missing_objects(&first.version, &manifest)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
}

/// #577 (C), a component the deploy was not given: kept from the
/// current version, it has no copy of it, so it fails and names it,
/// never reports the version as deployed.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_of_the_current_version_names_a_missing_component_it_was_not_given() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let first = app
        .deploy(&rt, vec![("c".to_owned(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let component =
        object_store::path::Path::from(format!("apps/{TENANT}/{APP}/{}/c.wasm", first.version));
    store.delete(&component).await.unwrap();
    // No classes given: the current ones are kept.
    let kept = app
        .deploy_changes(&rt, wasmkeep_server::apps::Changes::default())
        .await;
    assert!(
        matches!(&kept, Err(DeployError::Bucket(m)) if m.contains("c.wasm")
            && m.contains(&first.version)),
        "{:?}",
        kept.map(|d| d.unchanged)
    );
}

/// #577 (C), from its review: a class given twice is refused. The
/// manifest would name the last bytes and the bucket keep the first
/// (each upload is create-only), and a repair would not know which.
#[tokio::test(flavor = "multi_thread")]
async fn a_class_given_twice_is_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_ref(&store);
    let rt = deploy_runtime();
    let twice = vec![
        ("c".to_owned(), counter_wasm().to_vec()),
        ("c".to_owned(), test_actor_wasm().to_vec()),
    ];
    let refused = app.deploy(&rt, twice).await;
    assert!(
        matches!(&refused, Err(DeployError::Invalid(c, why)) if c == "c" && why.contains("twice")),
        "{refused:?}"
    );
    assert!(app.current().await.unwrap().is_none(), "nothing deployed");
}
/// What [`DeleteOnCurrent`] deletes: `file` of the version the next
/// write of `current` names, once.
#[derive(Debug, Default)]
struct LandsOnCurrent {
    file: std::sync::Mutex<Option<String>>,
}

/// A bucket that, once told a file, deletes that file of the version a
/// write of `current` names right after the write: a delete sent before,
/// landing late.
#[derive(Debug)]
struct DeleteOnCurrent {
    inner: Arc<dyn ObjectStore>,
    lands: Arc<LandsOnCurrent>,
}

impl std::fmt::Display for DeleteOnCurrent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "delete-on-current")
    }
}

#[async_trait::async_trait]
impl ObjectStore for DeleteOnCurrent {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let body: Vec<u8> = (&b).into_iter().flat_map(|c| c.to_vec()).collect();
        let put = self.inner.put_opts(p, b, o).await?;
        if p.as_ref() == format!("apps/{TENANT}/{APP}/current")
            && let Some(current) = wasmkeep_server::apps::Current::parse(&body)
        {
            let file = self.lands.file.lock().unwrap().take();
            if let Some(file) = file {
                let victim = object_store::path::Path::from(format!(
                    "apps/{TENANT}/{APP}/{}/{file}",
                    current.version
                ));
                self.inner.delete(&victim).await?;
            }
        }
        Ok(put)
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
