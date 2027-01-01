//! Two nodes sharing one bucket: each actor runs on the node holding its
//! lease, and requests reaching the other node are forwarded there.
//!
//! The suite runs twice: as is (plain HTTP between nodes), and from
//! `cluster_over_tls.rs` with every node behind a cluster listener (mutual
//! TLS, ADR 0011) and a plain address nobody listens on, so every relay
//! and call between nodes must go over TLS.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use object_store::ObjectStore;
use object_store::memory::InMemory;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
pub(crate) use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::AppRef;
use wasmkeep_server::{ActorConfig, ActorService, ClusterTlsConfig, LeaseConfig};

pub(crate) use prefixed::cluster_config;

/// The key `tail` of `family` in the state root of the implicit app
/// `default/default`, where these nodes keep their actors (ADR 0022),
/// relative to the bucket prefix.
pub(crate) fn test_key(family: Family, tail: &str) -> String {
    StateRoot::new("", "default", "default").bucket_key(family, tail)
}

/// The node `class/name`'s ownership record names, if any.
async fn holder(store: &Arc<dyn ObjectStore>, class: &str, name: &str) -> Option<String> {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, &format!("{class}/{name}")));
    let body = store.get(&key).await.ok()?.bytes().await.ok()?;
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)?
        .holder
        .map(|(node, _)| node)
}

/// Gives app `tenant/app` the generation floor `markers none` (ADR 0045) and,
/// without one, the upgrade floor of the version before ([`floor_before`]), as an app that
/// ran and was finalized: for a test that puts state under an app, or a node,
/// before a node of this version starts in it.
pub(crate) async fn markers_cleaned(store: &Arc<dyn ObjectStore>, tenant: &str, app: &str) {
    use object_store::ObjectStoreExt as _;
    store
        .put(
            &object_store::path::Path::from(wasmkeep_cluster::generation_floor::key(
                &StateRoot::new("", tenant, app),
            )),
            wasmkeep_cluster::generation_floor::EMPTY.encode().into(),
        )
        .await
        .unwrap();
    finalized(store, tenant, app).await;
}

/// The upgrade floor of an app that the version before this one finalized: the lowest
/// that a node of this version starts on beside another. From the version, never a
/// literal: the suites also run as the next versions (scripts/next-release-suites.sh).
pub(crate) fn floor_before() -> wasmkeep_cluster::app_format::floor::Minor {
    use wasmkeep_cluster::app_format::floor::OLDEST;
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    this.previous().map_or(OLDEST, |before| before.max(OLDEST))
}

/// The upgrade floor alone.
pub(crate) async fn finalized(store: &Arc<dyn ObjectStore>, tenant: &str, app: &str) {
    use wasmkeep_cluster::app_format::floor;
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let key = floor::relative_key(tenant, app);
    floor::raise(&bucket, &key, floor_before()).await.unwrap();
}

/// The folder, relative to a node's data directory, of the databases of
/// class `class` of the implicit app `default/default`.
pub(crate) fn test_dir(class: &str) -> std::path::PathBuf {
    StateRoot::new("", "default", "default")
        .local(wasmkeep_storage::encode_segment)
        .join(class)
}

#[path = "../support/guests.rs"]
mod guests;
#[path = "../support/skips.rs"]
mod skips;

// The tests, by theme; this file keeps what they share.
#[path = "alarm_early.rs"]
mod alarm_early;
#[path = "alarms.rs"]
mod alarms;
#[path = "apart.rs"]
mod apart;
#[path = "apart_from.rs"]
mod apart_from;
#[path = "app_delete.rs"]
mod app_delete;
#[path = "apps.rs"]
mod apps;
mod asks;
#[path = "assets.rs"]
mod assets;
#[path = "batched.rs"]
mod batched;
#[path = "blobs.rs"]
mod blobs;
#[path = "bucket.rs"]
mod bucket;
#[path = "change_marker.rs"]
mod change_marker;
#[path = "channels.rs"]
mod channels;
#[path = "connect.rs"]
mod connect;
#[path = "data_home.rs"]
mod data_home;
#[path = "deletes.rs"]
mod deletes;
#[path = "deploys.rs"]
mod deploys;
#[path = "directory_note.rs"]
mod directory_note;
#[path = "drain_waits.rs"]
mod drain_waits;
#[path = "draining.rs"]
mod draining;
#[path = "durable_writes.rs"]
mod durable_writes;
#[path = "expiry.rs"]
mod expiry;
#[path = "export.rs"]
mod export;
#[path = "failover.rs"]
mod failover;
#[path = "failover_wait.rs"]
mod failover_wait;
#[path = "flush.rs"]
mod flush;
#[path = "front.rs"]
mod front;
#[path = "front_deploys.rs"]
mod front_deploys;
#[path = "front_sockets.rs"]
mod front_sockets;
#[path = "gated.rs"]
mod gated;
mod gated_ends;
mod gated_out;
mod gated_recipients;
mod gated_room;
#[path = "generation_floor.rs"]
mod generation_floor;
#[path = "golden_trace.rs"]
mod golden_trace;
#[path = "https.rs"]
mod https;
#[path = "idle_pass.rs"]
mod idle_pass;
#[path = "incarnations.rs"]
mod incarnations;
mod ingress_limits;
#[path = "judging.rs"]
mod judging;
#[path = "legacy_layout.rs"]
mod legacy_layout;
#[path = "listings.rs"]
mod listings;
#[path = "load_moves.rs"]
mod load_moves;
#[path = "local_copies.rs"]
mod local_copies;
#[path = "node_leases.rs"]
mod node_leases;
#[path = "placement.rs"]
mod placement;
#[path = "pool_total.rs"]
mod pool_total;
#[path = "prefixed.rs"]
mod prefixed;
#[path = "project_file.rs"]
mod project_file;
#[path = "readiness.rs"]
mod readiness;
#[path = "ready_early.rs"]
mod ready_early;
#[path = "recorded_head.rs"]
mod recorded_head;
#[path = "removal.rs"]
mod removal;
#[path = "resealing.rs"]
mod resealing;
#[path = "restart_at_once.rs"]
mod restart_at_once;
mod restore;
mod scheduled_jobs;
// ADR 0058, section 1.2: a restored actor waits before it runs again.
mod restore_wait;
mod room;
#[path = "room_versions.rs"]
mod room_versions;
#[path = "routing.rs"]
mod routing;
// Seals an app's history as the CLI's tests do.
#[path = "../../../wasmkeep-cli/tests/support/sealed_app.rs"]
mod sealed_app;
// `flush` and the durable delete of every SDK, on two nodes.
mod saved_langs;
#[path = "sealed_state.rs"]
mod sealed_state;
#[path = "shard_restored.rs"]
mod shard_restored;
#[path = "shard_target.rs"]
mod shard_target;
#[path = "signed_calls.rs"]
mod signed_calls;
#[path = "slow_bucket.rs"]
mod slow_bucket;
#[path = "snapshots.rs"]
mod snapshots;
#[path = "spread.rs"]
mod spread;
#[path = "supervisor.rs"]
mod supervisor;
#[path = "traces.rs"]
mod traces;
#[path = "two_apps.rs"]
mod two_apps;
#[path = "upgrade.rs"]
mod upgrade;
#[path = "verify.rs"]
mod verify;
#[path = "websockets.rs"]
mod websockets;
#[path = "whole_app_restore.rs"]
mod whole_app_restore;
#[path = "witness_takeover.rs"]
mod witness_takeover;
#[path = "writes_deploys.rs"]
mod writes_deploys;

fn counter_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("../../examples/counter", "counter"))
}

fn test_actor_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"))
}

/// Whether this copy of the suite runs between nodes over mutual TLS: this
/// file is compiled a second time as a module of `cluster_over_tls.rs`.
pub(crate) fn over_tls() -> bool {
    module_path!().starts_with("cluster_over_tls")
}

/// The plain address a node publishes for clients at `addr`: over TLS, one
/// where nothing listens (port 9 is discard), so that a peer reaching it
/// in plaintext fails the test.
fn advertised(addr: SocketAddr) -> String {
    if over_tls() {
        "http://127.0.0.1:9".to_owned()
    } else {
        format!("http://{addr}")
    }
}

/// Over TLS: binds a cluster listener and configures `config`'s cluster to
/// publish it.
async fn cluster_listener(config: &mut ActorConfig) -> Option<TcpListener> {
    let cluster = config.cluster.as_mut().filter(|_| over_tls())?;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let advertise = format!("https://{}", listener.local_addr().unwrap());
    cluster.cluster_tls = Some(ClusterTlsConfig::new(advertise));
    Some(listener)
}

/// [`cluster_listener`] as a bound socket not listening yet, for a
/// supervisor's [`wasmkeep_server::Listeners`].
fn cluster_socket(config: &mut ActorConfig) -> Option<tokio::net::TcpSocket> {
    let cluster = config.cluster.as_mut().filter(|_| over_tls())?;
    let socket = wasmkeep_server::bind_port(([127, 0, 0, 1], 0).into()).unwrap();
    let advertise = format!("https://{}", socket.local_addr().unwrap());
    cluster.cluster_tls = Some(ClusterTlsConfig::new(advertise));
    Some(socket)
}

/// Serves `service` on `listener`, and on its cluster listener if it has
/// one, until `stop` resolves.
fn spawn_serve(
    listener: TcpListener,
    cluster: Option<TcpListener>,
    service: impl Into<wasmkeep_server::App> + Send + 'static,
    stop: impl std::future::Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>> {
    match cluster {
        Some(cluster) => tokio::spawn(wasmkeep_server::serve_with_cluster_listener(
            listener,
            cluster,
            service,
            stop,
            wasmkeep_server::ServeLimits::default(),
        )),
        None => tokio::spawn(wasmkeep_server::serve(listener, service, stop)),
    }
}

struct Node {
    addr: SocketAddr,
    service: ActorService,
    _stop: Serving,
    /// The cluster listener's address when peers talk over TLS (a port
    /// of its own); `None` when they use `addr`.
    cluster: Option<SocketAddr>,
}

/// A node's server: the signal that stops it, and its task. Dropped (the
/// node stopped or killed), it signals the stop and leaves the task to
/// end in the background, as a killed process's last requests would; a
/// node started again on the same data directory first waits for it
/// ([`after_stopped`]), so the two never run side by side.
struct Serving {
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>>,
    data: std::path::PathBuf,
    /// What [`settle`] looks at while the node lives (a node in a cluster).
    _seen: Option<Arc<(String, ActorService)>>,
}

type ServerTask = tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>;

/// The nodes this test started, for [`settle`]: gone once their node is
/// dropped. Shared by every task and thread of the test, as a node moves
/// between them; nextest runs each test in a process of its own, so this
/// is the test's alone.
static STARTED: std::sync::Mutex<Vec<std::sync::Weak<(String, ActorService)>>> =
    std::sync::Mutex::new(Vec::new());
/// The servers of the nodes this test dropped, by data directory, until a
/// node started again there has waited for them; shared like [`STARTED`].
static STOPPING: std::sync::Mutex<Vec<(std::path::PathBuf, ServerTask)>> =
    std::sync::Mutex::new(Vec::new());

/// A registry above, whatever a test that panicked holding it left.
fn registry<T>(r: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    r.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Serving {
    /// The server of node `id` on `data`, `task` serving `service`,
    /// stopped by `stop`.
    fn new(
        stop: oneshot::Sender<()>,
        task: Option<ServerTask>,
        id: &str,
        data: &Path,
        service: &ActorService,
    ) -> Self {
        let seen = Arc::new((id.to_owned(), service.clone()));
        let mut started = registry(&STARTED);
        started.retain(|n| n.strong_count() > 0);
        started.push(Arc::downgrade(&seen));
        drop(started);
        Self {
            stop: Some(stop),
            task,
            data: data.to_owned(),
            _seen: Some(seen),
        }
    }

    /// The server of a node outside any cluster, which [`settle`] ignores.
    fn alone(stop: oneshot::Sender<()>, task: ServerTask, data: &Path) -> Self {
        Self {
            stop: Some(stop),
            task: Some(task),
            data: data.to_owned(),
            _seen: None,
        }
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(task) = self.task.take() {
            let data = std::mem::take(&mut self.data);
            registry(&STOPPING).push((data, task));
        }
    }
}

/// Waits (30 s at most) until every server this test stopped on `data`
/// has ended: its connections, and the actors it stopped and released.
/// Called before a node starts on `data`.
async fn after_stopped(data: &Path) {
    let tasks: Vec<ServerTask> = {
        let mut stopping = registry(&STOPPING);
        let (here, others) = std::mem::take(&mut *stopping)
            .into_iter()
            .partition(|(d, _)| d == data);
        *stopping = others;
        here.into_iter().map(|(_, task)| task).collect()
    };
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("a stopped node's server still runs on the data directory after 30 s")
            .expect("the stopped node's server task")
            .expect("the stopped node's server");
    }
}

/// Makes `data`, of a node that ran alone, that of one that has joined a cluster with a
/// version before 0.19, which took it as it was: no mark, and the spool of a cluster's node.
fn joined_before_0_19(data: &Path) {
    let local = wasmkeep_server::local_app_dir(data, "default", "default");
    let _ = std::fs::remove_file(local.join(".served"));
    std::fs::create_dir_all(local.join(".blob-spool")).unwrap();
}

/// How many servers stopped on `data` a node started there would still
/// wait for ([`after_stopped`]).
fn stopping_on(data: &Path) -> usize {
    registry(&STOPPING)
        .iter()
        .filter(|(d, _)| d == data)
        .count()
}

/// Whether [`settle`] looks at node `id`.
fn settles(id: &str) -> bool {
    registry(&STARTED)
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .any(|n| n.0 == id)
}

/// A node started and stopped on tasks other than the test's own (on
/// other threads, here): [`settle`] still looks at it while it lives, and
/// the node started again on its data directory, on the test's task,
/// still waits for its server's end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_stopped_on_another_task_is_waited_for_where_it_starts_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let data = dir.path().to_owned();
    let a = {
        let (data, store) = (data.clone(), Arc::clone(&store));
        tokio::spawn(async move { node("a", &data, &store, idle).await })
            .await
            .unwrap()
    };
    assert!(settles("a"), "a node started on another task is settled");
    tokio::spawn(async move { drop(a) }).await.unwrap();
    assert!(!settles("a"), "a stopped node is not settled");
    assert_eq!(stopping_on(&data), 1, "the server stopped on another task");
    let again = node("a", &data, &store, idle).await;
    assert_eq!(stopping_on(&data), 0, "the restart waited for it");
    drop(again);
}

/// The address `listener` is bound to, if there is one.
fn listening_on(listener: &Option<TcpListener>) -> Option<SocketAddr> {
    listener.as_ref().map(|l| l.local_addr().unwrap())
}

/// Starts a node `id` on a fresh port, in the cluster sharing `store`.
async fn node(id: &str, data: &Path, store: &Arc<dyn ObjectStore>, idle: Duration) -> Node {
    node_with(id, data, store, idle, "counter", counter_wasm()).await
}

async fn node_with(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    class: &str,
    wasm: &[u8],
) -> Node {
    node_full(id, data, store, idle, class, wasm, Duration::from_secs(30)).await
}

async fn node_full(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    class: &str,
    wasm: &[u8],
    wall: Duration,
) -> Node {
    node_prefixed(id, data, store, idle, class, wasm, wall, "").await
}

/// Like `node_full`, the cluster under `prefix` in the bucket.
#[allow(clippy::too_many_arguments)]
async fn node_prefixed(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    class: &str,
    wasm: &[u8],
    wall: Duration,
    prefix: &str,
) -> Node {
    node_configured(id, data, store, idle, &[class], wasm, wall, prefix, |_| {}).await
}

/// Like `node_prefixed`, with a last change to the configuration.
#[allow(clippy::too_many_arguments)]
async fn node_configured(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    classes: &[&str],
    wasm: &[u8],
    wall: Duration,
    prefix: &str,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    start_node(
        id, data, store, idle, classes, wasm, wall, prefix, adjust, false,
    )
    .await
    .0
}

/// Set by [`leases_run_out`].
static LEASES_RUN_OUT: AtomicBool = AtomicBool::new(false);

/// First thing in a test in which a node's lease runs out, or that measures
/// its time: the leases of its nodes last 1 s ([`node_lease`]). For the whole
/// process, which runs one test (nextest).
fn leases_run_out() {
    LEASES_RUN_OUT.store(true, Ordering::SeqCst);
}

/// The lease of a test's nodes: 3 s, valid for 2.8 s after its last write. A
/// test machine that stops for a second or two then changes nothing of who
/// holds what. With 1 s ([`leases_run_out`]) such a stop ends every hold, and
/// a test that is about something else fails now and then.
///
/// It says nothing of heartbeats: a node goes out of its peers' view after
/// 400 ms of silence, and a request to it is refused before it is sent. Use
/// [`send_reachable`] for one that must reach another node.
fn node_lease() -> LeaseConfig {
    let ttl_ms = if LEASES_RUN_OUT.load(Ordering::SeqCst) {
        1_000
    } else {
        3_000
    };
    LeaseConfig::new(ttl_ms, 200, 200, 100).unwrap()
}

/// A node's heartbeats live for 2.3 s, not 400 ms: longer than a busy runner
/// stands still, which then puts nobody out of view. For a test that needs a
/// peer there at a moment that it does not choose: an alarm handed over when it
/// is due, or a move, which waits 5 s in all for a target that it no longer
/// hears of, however often, and then closes the clients again.
fn heard_for_longer(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().lease = LeaseConfig::new(3_000, 4_000, 200, 2_000).unwrap();
}

/// Watches for stops of the test's process (a busy or frozen machine), for a
/// test that is about moments: one that a stop spoiled judges nothing, and
/// says so, rather than blame the node.
struct Stops {
    start: std::time::Instant,
    /// The last look, and the longest time between two, in ms.
    seen: Arc<(std::sync::atomic::AtomicU64, std::sync::atomic::AtomicU64)>,
}

impl Stops {
    /// Watches from now on, until dropped.
    fn watch() -> Self {
        let start = std::time::Instant::now();
        let seen = Arc::new(Default::default());
        let looks = Arc::downgrade(&seen);
        std::thread::spawn(move || {
            while let Some(seen) = looks.upgrade() {
                Self::look(start, &seen);
                drop(seen);
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        Self { start, seen }
    }

    fn look(
        start: std::time::Instant,
        (last, longest): &(std::sync::atomic::AtomicU64, std::sync::atomic::AtomicU64),
    ) {
        let now = u64::try_from(start.elapsed().as_millis()).unwrap();
        let before = last.fetch_max(now, Ordering::SeqCst);
        longest.fetch_max(now.saturating_sub(before), Ordering::SeqCst);
    }

    /// The longest stop so far, in ms: 5 or so on a machine that never did.
    fn longest_ms(&self) -> u64 {
        Self::look(self.start, &self.seen);
        self.seen.1.load(Ordering::SeqCst)
    }
}

/// All that nodes left under `data` is this account's alone, whatever `data`
/// itself lets others do: a node gives the rights as it creates each file.
#[cfg(unix)]
fn all_private(data: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    fn open_under(dir: &Path, found: &mut Vec<String>) -> usize {
        let mut seen = 0;
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            // One that a running node removed since.
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            seen += 1;
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                found.push(format!("{mode:o} {}", path.display()));
            }
            if meta.is_dir() {
                seen += open_under(&path, found);
            }
        }
        seen
    }
    let mut found = Vec::new();
    assert!(open_under(data, &mut found) > 2, "nothing there");
    assert!(found.is_empty(), "open to others:\n{}", found.join("\n"));
    // Says nothing where the umask closes every file by itself.
    let probe = data.join("probe");
    std::fs::write(&probe, b"").unwrap();
    let mode = std::fs::metadata(&probe).unwrap().permissions().mode();
    std::fs::remove_file(probe).unwrap();
    if mode & 0o077 == 0 {
        eprintln!("this umask closes every file: not checked");
    }
}
#[cfg(not(unix))]
fn all_private(_: &Path) {}

/// Placement at wake-up off (ADR 0041): for a test that fills a node past
/// a fifth of its room and says in advance where each actor wakes.
fn no_placement(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().placement = false;
}

/// Spread actors are not moved home (`serve --no-rebalance`).
fn no_rebalance(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().rebalance = false;
}

/// Like `node_with`, with placement at wake-up off ([`no_placement`]).
async fn node_unplaced(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    class: &str,
    wasm: &[u8],
) -> Node {
    node_configured(
        id,
        data,
        store,
        idle,
        &[class],
        wasm,
        Duration::from_secs(30),
        "",
        no_placement,
    )
    .await
}

/// Like `node_with`, with other nodes reaching it through a TCP proxy that
/// counts the connections they open (over TLS, each one a handshake).
async fn node_counting_peers(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    class: &str,
    wasm: &[u8],
) -> (Node, Arc<AtomicUsize>) {
    let (node, proxy) = node_behind_proxy(id, data, store, class, wasm).await;
    (node, proxy.accepted)
}

/// Like `node_with`, with other nodes reaching it through a [`PeerProxy`].
async fn node_behind_proxy(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    class: &str,
    wasm: &[u8],
) -> (Node, PeerProxy) {
    let (node, proxy) = start_node(
        id,
        data,
        store,
        Duration::from_secs(30),
        &[class],
        wasm,
        Duration::from_secs(30),
        "",
        |_| {},
        true,
    )
    .await;
    (node, proxy.unwrap())
}

/// What a [`PeerProxy`] does with the next bytes a peer sends: the first
/// chunk it reads, after the mode is set, on any of its connections. Two
/// assumptions the tests using a fault mode must meet, since the proxy
/// cannot see where a request starts or ends (over TLS it cannot read it
/// at all):
/// - one chunk: the fault takes effect at that first read, taken to be
///   the start of the request the test sends next. A request that arrives
///   in several reads is still handled whole (see each mode); bytes of an
///   earlier request still on their way would take the fault instead.
/// - one peer: the mode is one value for every connection, whichever node
///   opened it. With a second peer, or anything else a peer sends on its
///   own (a call, an alarm handed over), the fault can land on another
///   request than the one the test meant.
const PROXY_PASS: u8 = 0;
/// Closes the connection at that chunk without passing it on: the node
/// behind never sees the request, nor whatever of it was still to come.
const PROXY_SWALLOW: u8 = 1;
/// Passes that chunk and all the peer sends after it on to the node, so a
/// request split across reads still reaches it whole, and passes nothing
/// back: the peer's side is closed at the first bytes of the answer. The
/// node behind runs the request, and its answer is lost.
const PROXY_CUT_ANSWER: u8 = 2;

/// A TCP proxy in front of a node's port for its peers, which the test
/// controls. It never reads what it carries, so it works over TLS too.
struct PeerProxy {
    /// How many connections it accepted (over TLS, each one a handshake).
    accepted: Arc<AtomicUsize>,
    /// What happens to the next bytes a peer sends: one of the `PROXY_`
    /// constants, back to [`PROXY_PASS`] once it happened.
    next: Arc<AtomicU8>,
    /// Bumped to close every connection open now.
    close: tokio::sync::watch::Sender<u64>,
    /// How many connections it carries now (one it is still closing
    /// counts).
    open: Arc<AtomicUsize>,
    /// Where it listens.
    addr: SocketAddr,
    /// Set to stop listening: connections to it are refused from then on.
    refuse: tokio::sync::watch::Sender<bool>,
}

impl PeerProxy {
    /// Closes every connection open now, both sides, as the node behind
    /// does to one it kept idle too long. Nothing a peer sends from then on
    /// is passed on; the proxy then waits (a bounded time) for the peer to
    /// close its side too.
    fn close_connections(&self) {
        self.close.send_modify(|n| *n += 1);
    }

    /// Stops listening and closes every connection: from now on a peer's
    /// connection to the node behind is refused, as by a firewall or a
    /// listener that is gone, while the node itself runs on.
    ///
    /// It returns once every peer closed its side of the connections it
    /// had, so a peer's pool no longer holds one: its next request needs a
    /// new connection, and that is refused at connect, before any of the
    /// request is written. Without that wait a request sent at once could
    /// still go out on a pooled connection the peer had not yet seen
    /// closed, which it rightly cannot tell from one the owner read (an
    /// answer of unknown outcome, not the refusal the tests mean). The
    /// peer's pool drops the entry when its connection's task ends, which
    /// is when that task closes the socket, so the window left between the
    /// two is the end of one task, not a timing guess.
    async fn refuse_connections(&self) {
        self.refuse.send_replace(true);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(self.addr).await.is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "the proxy at {} still accepts connections",
                self.addr
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.close_connections();
        while self.open.load(Ordering::SeqCst) > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "a peer of the proxy at {} kept a connection open",
                self.addr
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The next bytes a peer sends are dropped and their connection closed.
    fn swallow_next_request(&self) {
        self.next.store(PROXY_SWALLOW, Ordering::SeqCst);
    }

    /// The next bytes a peer sends reach the node; the peer's side of the
    /// connection is closed before the answer.
    fn cut_next_answer(&self) {
        self.next.store(PROXY_CUT_ANSWER, Ordering::SeqCst);
    }
}

/// Listens on a fresh port and pipes every connection to `target`.
async fn peer_proxy(target: SocketAddr) -> (SocketAddr, PeerProxy) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let open = Arc::new(AtomicUsize::new(0));
    let next = Arc::new(AtomicU8::new(PROXY_PASS));
    let (close, closed) = tokio::sync::watch::channel(0u64);
    let (refuse, mut refused) = tokio::sync::watch::channel(false);
    let (count, mode, live) = (Arc::clone(&accepted), Arc::clone(&next), Arc::clone(&open));
    tokio::spawn(async move {
        loop {
            let inbound = tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((inbound, _)) => inbound,
                    Err(_) => break,
                },
                // Dropping the listener is what refuses connections.
                Ok(()) = refused.changed() => break,
            };
            count.fetch_add(1, Ordering::SeqCst);
            let open = OpenConnection::new(&live);
            let (mode, mut closed) = (Arc::clone(&mode), closed.clone());
            closed.mark_unchanged();
            tokio::spawn(async move {
                let _open = open;
                let mut inbound = inbound;
                let Ok(outbound) = TcpStream::connect(target).await else {
                    return;
                };
                tokio::select! {
                    // A close asked for wins over bytes that arrive with
                    // it: those are never passed on.
                    biased;
                    Ok(()) = closed.changed() => {}
                    () = proxy_pipe(&mut inbound, outbound, &mode) => return,
                }
                // Closed: the node's side at once, then the peer's, and
                // wait for the peer to close its own (it does as soon as
                // it sees the end), dropping whatever it still sends.
                let _ = inbound.shutdown().await;
                let mut sink = vec![0u8; 16 << 10];
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    while matches!(inbound.read(&mut sink).await, Ok(1..)) {}
                })
                .await;
            });
        }
    });
    (
        addr,
        PeerProxy {
            accepted,
            next,
            close,
            open,
            addr,
            refuse,
        },
    )
}

/// Counts one connection of a [`PeerProxy`] as open while it lives.
struct OpenConnection(Arc<AtomicUsize>);

impl OpenConnection {
    fn new(open: &Arc<AtomicUsize>) -> Self {
        open.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(open))
    }
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Carries bytes both ways until either side closes, or `mode` says to
/// drop the peer's next bytes or the answer to them.
async fn proxy_pipe(inbound: &mut TcpStream, mut outbound: TcpStream, mode: &AtomicU8) {
    let (mut from_peer, mut from_node) = (vec![0u8; 16 << 10], vec![0u8; 16 << 10]);
    // Set by `PROXY_CUT_ANSWER`: nothing more goes back to the peer.
    let mut cut_answer = false;
    loop {
        tokio::select! {
            n = inbound.read(&mut from_peer) => {
                let Ok(n @ 1..) = n else { break };
                if !cut_answer {
                    match mode.swap(PROXY_PASS, Ordering::SeqCst) {
                        PROXY_SWALLOW => return,
                        PROXY_CUT_ANSWER => cut_answer = true,
                        _ => {}
                    }
                }
                if outbound.write_all(&from_peer[..n]).await.is_err() {
                    return;
                }
            }
            n = outbound.read(&mut from_node) => {
                let Ok(n @ 1..) = n else { return };
                if cut_answer {
                    break;
                }
                if inbound.write_all(&from_node[..n]).await.is_err() {
                    return;
                }
            }
        }
    }
    if cut_answer {
        // The node behind read its request whole and answers; the peer's
        // side closes, and nobody hears the rest of the answer.
        let _ = inbound.shutdown().await;
        while matches!(outbound.read(&mut from_node).await, Ok(1..)) {}
    }
}

/// [`PROXY_CUT_ANSWER`] on a request the proxy reads in two chunks: the
/// node behind gets both, and the peer gets none of the answer.
#[tokio::test]
async fn the_proxy_cutting_an_answer_still_passes_a_split_request_whole() {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (addr, proxy) = peer_proxy(node.local_addr().unwrap()).await;
    let node = tokio::spawn(async move {
        let (mut stream, _) = node.accept().await.unwrap();
        let mut request = [0u8; 8];
        stream.read_exact(&mut request).await.unwrap();
        stream.write_all(b"answer").await.unwrap();
        request
    });
    let mut peer = TcpStream::connect(addr).await.unwrap();
    proxy.cut_next_answer();
    peer.write_all(b"requ").await.unwrap();
    // Long enough for the proxy to read the first half on its own.
    tokio::time::sleep(Duration::from_millis(100)).await;
    peer.write_all(b"est!").await.unwrap();
    let request = tokio::time::timeout(Duration::from_secs(5), node)
        .await
        .expect("the second half reaches the node");
    assert_eq!(&request.unwrap(), b"request!");
    let mut answer = Vec::new();
    let _ = peer.read_to_end(&mut answer).await;
    assert_eq!(answer, b"", "the answer was cut");
}

#[allow(clippy::too_many_arguments)]
async fn start_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    classes: &[&str],
    wasm: &[u8],
    wall: Duration,
    prefix: &str,
    adjust: impl FnOnce(&mut ActorConfig),
    count_peers: bool,
) -> (Node, Option<PeerProxy>) {
    start_node_pooled(
        id,
        data,
        store,
        idle,
        classes,
        wasm,
        wall,
        prefix,
        adjust,
        count_peers,
        INSTANCES.load(Ordering::SeqCst),
    )
    .await
}

/// The instance pool of a test's nodes, unless the test says otherwise: set
/// before its first node, for the whole process, as [`leases_run_out`].
static INSTANCES: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(16);

/// [`start_node`] with an instance pool of `instances` (16 there): room
/// for more residents below placement's floor (a fifth of them).
#[allow(clippy::too_many_arguments)]
async fn start_node_pooled(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    classes: &[&str],
    wasm: &[u8],
    wall: Duration,
    prefix: &str,
    adjust: impl FnOnce(&mut ActorConfig),
    count_peers: bool,
    instances: u32,
) -> (Node, Option<PeerProxy>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: instances,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(wasm).unwrap();
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = idle;
    config.wall_per_event = wall;
    let mut cluster = cluster_config(id, advertised(addr), Arc::clone(store));
    if !prefix.is_empty() {
        // A test of its own prefix, which names its keys whole.
        cluster.store = Arc::clone(store);
        cluster.store_once = Arc::clone(store);
        cluster.prefix = prefix.to_owned();
    }
    // Short timings so takeover is quick; same machine, so no real skew.
    cluster.lease = node_lease();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.alarm_sweep = Duration::from_millis(200);
    // The removal of released leases (ADR 0020, amendment of 2026-11-27)
    // stays on, at the production pace in heartbeat periods or slower: at
    // these timings its round would come every 12 periods, a listing of
    // `nodes/` each, which the cadence test counts. A test that needs it
    // sooner asks.
    cluster.lease_removal_every = Some(Duration::from_secs(30));
    // A start that met a removal watches the absent key the client's
    // request budget longer: scaled to these timings.
    cluster.after_removal_wait = Some(Duration::from_millis(2_500));
    // Nor does a restored actor, but in the tests of it (`restore_wait.rs`).
    cluster.restore_wait = Some(Duration::ZERO);
    // Off unless a test asks (`failover_wait.rs`): every other test sees
    // the answer a node gives at once.
    cluster.failover_wait = Some(Duration::ZERO);
    // Placement at wake-up (ADR 0041) stays on, the product's default: a
    // test that fills a node past a fifth of its room and says in advance
    // where each actor wakes turns it off.
    config.cluster = Some(cluster);
    adjust(&mut config);
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    let accepted = if count_peers {
        let target = cluster_port
            .as_ref()
            .map_or(addr, |l| l.local_addr().unwrap());
        let (proxy, accepted) = peer_proxy(target).await;
        let cluster = config.cluster.as_mut().unwrap();
        match cluster.cluster_tls.as_mut() {
            Some(tls) => tls.advertise = format!("https://{proxy}"),
            None => cluster.advertise = format!("http://{proxy}"),
        }
        Some(accepted)
    } else {
        None
    };
    let classes = classes
        .iter()
        .map(|c| ((*c).to_owned(), component.clone(), wasm.to_vec()))
        .collect();
    let service = ActorService::new(runtime, config, classes).unwrap();

    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(listener, cluster_port, service.clone(), async {
        let _ = stopped.await;
    });
    // The start check (ttl plus grace, ADR 0020) and the first node lease
    // write, before the test goes on: a test that then cuts the bucket
    // would otherwise hold the check back. A twin's refusal is the test's
    // to see.
    let _ = service.node_id_checked().await;
    (
        Node {
            addr,
            _stop: Serving::new(stop, Some(served), id, data, &service),
            service,
            cluster: cluster_addr,
        },
        accepted,
    )
}

struct Reply {
    status: u16,
    node: Option<String>,
    retry_after: Option<String>,
    /// The status line and headers.
    head: String,
    body: String,
}

impl Reply {
    /// The first header `name` (any case), trimmed.
    fn header(&self, name: &str) -> Option<String> {
        self.head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
        })
    }
}

async fn send(addr: SocketAddr, method: &str, path: &str, extra: &str) -> Reply {
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n{extra}Connection: close\r\n\r\n"
    );
    exchange(addr, &req).await
}

/// [`send`], sent again (for up to 5 s) while the reply says the actor's
/// node was not in this node's view. A peer drops out of the view when its
/// heartbeat is older than the horizon (three heartbeats plus the allowed
/// skew: 400 ms in these tests), which a stalled heartbeat writer or lister
/// on a loaded machine can cause. Only the two failures that happen before
/// anything is sent to the owner are retried: a forward refused with
/// "the actor's node is not reachable" (503), and a `/call` whose
/// `Cluster::call` failed with "node X is not reachable", which the test
/// actor answers as `failed:...` (the calling actor ran an event; the
/// callee did not). Never broaden this to other 503s: "did not answer" can
/// follow a request the owner processed.
async fn send_reachable(addr: SocketAddr, method: &str, path: &str, extra: &str) -> Reply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let reply = send(addr, method, path, extra).await;
        if !not_in_view(&reply) || tokio::time::Instant::now() >= deadline {
            return reply;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// [`send`], sent again (for up to 10 s) while the node refuses the event
/// before running it: "this node cannot run the actor now; retry" (503).
/// A node whose own lease lapsed takes no actor until its next lease write
/// lands (ADR 0020); a stall past the tests' 1 s ttl causes that, such as
/// a debug build compiling a new deploy on a loaded machine. Every such
/// refusal is sent before the actor's handler runs, so a retried write is
/// not applied twice. Only for a node expected to run the actor: where
/// the refusal is the expected answer, use [`send`].
async fn send_runnable(addr: SocketAddr, method: &str, path: &str, extra: &str) -> Reply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let reply = send(addr, method, path, extra).await;
        let refused =
            reply.status == 503 && reply.body.trim() == "this node cannot run the actor now; retry";
        if !refused || tokio::time::Instant::now() >= deadline {
            return reply;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn not_in_view(reply: &Reply) -> bool {
    let body = reply.body.trim();
    (reply.status == 503 && body == "the actor's node is not reachable; retry")
        || (reply.status == 200
            && body.starts_with("failed:node ")
            && body.ends_with(" is not reachable"))
}

/// [`send`], or why no reply came: the connection failed or closed before
/// a whole head arrived. Only for a request that may be sent again (a
/// read), polled until it is answered: no reply says nothing about the
/// actor, and the request may still have run.
async fn try_send(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra: &str,
) -> Result<Reply, String> {
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n{extra}Connection: close\r\n\r\n"
    );
    try_exchange(addr, &req).await
}

/// A GET polled until it is served (a takeover, a restore): [`try_send`],
/// with no reply at all (a connection closed under load) read as status 0
/// from no node, the reason in the body. No poll takes that for served, so
/// it asks again, and its assertions stay what they were. Only for a read
/// a test sends again until it matches.
async fn poll_get(addr: SocketAddr, path: &str) -> Reply {
    try_send(addr, "GET", path, "")
        .await
        .unwrap_or_else(|e| Reply {
            status: 0,
            node: None,
            retry_after: None,
            head: String::new(),
            body: e,
        })
}

/// Sends a raw request (which must close the connection) and reads the reply.
async fn exchange(addr: SocketAddr, req: &str) -> Reply {
    try_exchange(addr, req).await.unwrap_or_else(|e| {
        let line = req.lines().next().unwrap_or_default();
        panic!("{addr}, {line}: {e}")
    })
}

/// How long one exchange may take, from connecting to the reply's end:
/// past every answer a node gives in these tests (a takeover, a restore,
/// a failover wait), short of the runner's own limit on a hung test.
const EXCHANGE_LIMIT: Duration = Duration::from_secs(60);

/// [`exchange`], or why no reply came, within [`EXCHANGE_LIMIT`].
async fn try_exchange(addr: SocketAddr, req: &str) -> Result<Reply, String> {
    tokio::time::timeout(EXCHANGE_LIMIT, try_exchange_unbounded(addr, req))
        .await
        .unwrap_or_else(|_| Err(format!("no whole reply within {EXCHANGE_LIMIT:?}")))
}

async fn try_exchange_unbounded(addr: SocketAddr, req: &str) -> Result<Reply, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connecting: {e}"))?;
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("writing the request: {e}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .await
        .map_err(|e| format!("reading the reply: {e}"))?;
    if raw.is_empty() {
        return Err("the connection closed without a reply".to_owned());
    }
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no whole head in the reply: {raw:?}"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("no status in the reply: {head:?}"))?;
    let node = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("x-wasmkeep-node")
            .then(|| v.trim().to_owned())
    });
    let retry_after = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("retry-after")
            .then(|| v.trim().to_owned())
    });
    let chunked = head.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("transfer-encoding") && value.trim() == "chunked"
        })
    });
    Ok(Reply {
        status,
        node,
        retry_after,
        head: head.to_owned(),
        body: if chunked {
            dechunk(body)
        } else {
            body.to_owned()
        },
    })
}

/// A connection closed without a reply is an error the caller sees, not
/// a panic in the helper.
#[tokio::test]
async fn a_connection_closed_without_a_reply_is_reported() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            // The whole request first: closed with some of it unread, the
            // connection would be reset, and the client's read fail.
            let mut seen = Vec::new();
            let mut chunk = [0u8; 1024];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => seen.extend_from_slice(&chunk[..n]),
                }
            }
            drop(socket);
        }
    });
    let got = try_send(addr, "GET", "/actor/t/x/durable", "").await;
    assert!(
        got.as_ref().is_err_and(|e| e.contains("without a reply")),
        "{:?}",
        got.map(|r| r.status)
    );
}

fn dechunk(body: &str) -> String {
    let mut out = String::new();
    let mut rest = body;
    while let Some((size, tail)) = rest.split_once("\r\n") {
        let Ok(n) = usize::from_str_radix(size.trim(), 16) else {
            return body.to_owned();
        };
        if n == 0 {
            break;
        }
        out.push_str(&tail[..n]);
        rest = &tail[n + 2..];
    }
    out
}

/// Waits until the nodes this test started and still runs have seen each
/// other's heartbeat, as each node's view shows: at least the 400 ms that
/// three heartbeats take in these timings (some tests also count on that
/// time for an upload to land), and longer on a loaded machine, up to 3 s.
/// Nodes that cannot see each other (separate clusters) just take the 3 s.
async fn settle() {
    let started = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(400)).await;
    while started.elapsed() < Duration::from_secs(3) && !all_seen() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether every live node this test started sees every other one.
fn all_seen() -> bool {
    let nodes: Vec<_> = registry(&STARTED)
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .collect();
    nodes.iter().all(|seer| {
        nodes
            .iter()
            .filter(|peer| peer.0 != seer.0)
            .all(|peer| seer.1.peer_seen_for_tests(&peer.0).is_some())
    })
}

/// Stops `node` and waits until its port refuses connections: dropping
/// it only signals the server, which a loaded machine (the full test
/// suite) can let accept a request or two more. A node started again on
/// its data directory waits for the server's end ([`after_stopped`]).
///
/// A witness keeps both ports bound while the owners it holds bytes for
/// land them (`drain_witness`): until each such tenure has gone quiet,
/// 3 s after its owner's last call (a stop took 3.7 s on an idle
/// machine), and at most the server's 10 s shutdown grace. So the bound
/// is that grace and 5 s more for a loaded machine.
async fn stop_listening(node: Node) {
    /// The server's shutdown grace, which bounds a witness's drain.
    const WITNESS_DRAIN: Duration = Duration::from_secs(10);
    // Over TLS, peers reach the node on its cluster port, which closes
    // apart from the public one: wait for both, or a peer can still be
    // served by the stopped node once.
    let addrs: Vec<SocketAddr> = std::iter::once(node.addr).chain(node.cluster).collect();
    drop(node);
    let deadline = std::time::Instant::now() + WITNESS_DRAIN + Duration::from_secs(5);
    for addr in addrs {
        while tokio::net::TcpStream::connect(addr).await.is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "{addr} still accepts connections"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Gives the forwarding node's pool time to take back the connection a
/// response just finished on. It goes back from a background task, which a
/// loaded machine (the full test suite) can run late.
async fn pooled() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

async fn durable_write_survives_failover(name: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=debug")
        .with_test_writer()
        .try_init();
    let path = format!("/actor/t/{name}/durable");
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &seen_by_a, idle, "t", test_actor_wasm()).await;
    let b = node_with("b", db.path(), &shared, idle, "t", test_actor_wasm()).await;
    settle().await;

    for expected in ["1", "2"] {
        let r = send(a.addr, "POST", &path, "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, expected, Some("a"))
        );
    }
    // a is cut off from the bucket right after acknowledging: it can no
    // longer renew, so after ttl + grace b may take the actor over.
    down.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let r = loop {
        let r = poll_get(b.addr, &path).await;
        if r.node.as_deref() == Some("b") || started.elapsed() > Duration::from_secs(10) {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(r.node.as_deref(), Some("b"), "b took over");
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "2"),
        "both acknowledged writes survived"
    );
    eprintln!("failover took {:?}", started.elapsed());
}

#[derive(Debug)]
struct HeldListing {
    prefix: String,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// One request of an exact key, held until released.
#[derive(Debug)]
struct HeldRequest {
    key: String,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// Holds the request in `slot` if it is of `location`; it goes on once
/// released, whatever became of its node's bucket meanwhile.
async fn hold_request(
    slot: &std::sync::Mutex<Option<HeldRequest>>,
    location: &object_store::path::Path,
) {
    let held = {
        let mut slot = slot.lock().unwrap();
        slot.take_if(|held| held.key == location.as_ref())
    };
    if let Some(held) = held {
        let _ = held.entered.send(());
        let _ = held.release.await;
    }
}

#[derive(Debug)]
struct HeldAlarmDelete {
    entered: oneshot::Sender<object_store::path::Path>,
    release: oneshot::Receiver<()>,
}

/// A bucket that can be cut off, as seen from one node.
#[derive(Debug)]
struct Flaky {
    /// History objects aged past retention in collection regressions.
    aged_history: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// The object of this key is listed as last modified this long ago.
    listed_aged: Arc<std::sync::Mutex<Option<(String, Duration)>>>,
    inner: Arc<dyn ObjectStore>,
    down: Arc<AtomicBool>,
    /// Hold only the advertised load constant while leases keep renewing.
    /// Placement tests use this to separate observed from live capacity.
    frozen_node_load: std::sync::Mutex<Option<String>>,
    /// Fail this many segment (`/wal/`) uploads.
    fail_wal: Arc<std::sync::atomic::AtomicU32>,
    /// Segments that may still land; every later one fails.
    wal_left: Arc<std::sync::atomic::AtomicU32>,
    /// Delay segment uploads by this many ms (applied before writing).
    delay_wal_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Hold WAL uploads until the test releases them, without a timed sleep.
    hold_wal_puts: tokio::sync::watch::Sender<bool>,
    held_wal_puts: Arc<AtomicUsize>,
    /// The next this-many segment uploads are never answered, and go on
    /// without whoever sent them: each lands once `land_stranded` is set,
    /// also after the event that sent it was cut and its request dropped.
    strand_wal_puts: AtomicUsize,
    /// But for this many before them.
    strand_wal_after: AtomicUsize,
    /// The next write of this key is stranded too, and lands as the store takes it.
    strand_put_of: std::sync::Mutex<Option<String>>,
    /// The word that the restore request of this key is done is refused.
    fail_done_of: std::sync::Mutex<Option<String>>,
    land_stranded: tokio::sync::watch::Sender<bool>,
    /// The next this-many snapshot uploads likewise.
    strand_snapshot_puts: AtomicUsize,
    /// Stranded uploads the bucket took.
    stranded_landed: Arc<AtomicUsize>,
    /// Delay alarm index entry uploads (`alarms/`) by this many ms.
    delay_alarm_puts_ms: Arc<std::sync::atomic::AtomicU64>,
    /// The next this-many segment (`/wal/`) reads never answer: a request
    /// the bucket accepted and then left hanging.
    hang_wal_gets: Arc<std::sync::atomic::AtomicU32>,
    /// The next this-many segment (`/wal/`) reads are refused at once with
    /// an error a resend gets past (a 5xx, a reset connection).
    fail_wal_gets: Arc<std::sync::atomic::AtomicU32>,
    /// While set, no read of an actor's history (`/wal/` or `/snapshot/`)
    /// answers.
    hang_history_gets: Arc<AtomicBool>,
    /// Reads of actors' history (`/wal/` and `/snapshot/`) asked for,
    /// answered or not.
    history_gets: Arc<std::sync::atomic::AtomicU32>,
    /// Every segment (`/wal/`) read waits this many ms before answering: a
    /// slow bucket, each request answered in time but late.
    delay_wal_get_ms: Arc<std::sync::atomic::AtomicU64>,
    /// The next this-many segment reads answer at once, then send their
    /// body in 20 pieces a second apart: slow, never silent for 5 s.
    trickle_wal_gets: Arc<std::sync::atomic::AtomicU32>,
    /// Segment reads waiting out `delay_wal_get_ms` now, and the most at once.
    wal_gets_now: Arc<std::sync::atomic::AtomicU32>,
    wal_gets_peak: Arc<std::sync::atomic::AtomicU32>,
    /// The first this-many delayed segment reads each wait (10 s at most)
    /// until all of them are in flight: a barrier only reads made side by
    /// side pass. `wal_gets_met` turns true when they all were.
    meet_wal_gets: Arc<std::sync::atomic::AtomicU32>,
    wal_gets_arrived: tokio::sync::watch::Sender<u32>,
    wal_gets_met: Arc<AtomicBool>,
    /// Segment reads, per key: how many times each was read.
    wal_gets: Arc<std::sync::Mutex<std::collections::HashMap<String, u32>>>,
    /// Every conditional write is applied as a plain overwrite: a store
    /// that accepts `If-None-Match` and `If-Match` and ignores them.
    ignore_conditions: Arc<AtomicBool>,
    /// Alarm-index deletes are acknowledged at once but held back until
    /// `release` turns true: a DELETE that lands late, after a retry or a
    /// slow network. `held` and `applied` count them.
    hold_alarm_deletes: Arc<AtomicBool>,
    /// Every alarm-index delete waits this many ms before it is sent: the
    /// caller's request is still open meanwhile (unlike `hold_alarm_deletes`).
    delay_alarm_deletes_ms: Arc<std::sync::atomic::AtomicU64>,
    /// While true, no alarm-index delete is answered: `alarm_deletes_sent`
    /// counts those that were sent.
    block_alarm_deletes: tokio::sync::watch::Sender<bool>,
    alarm_deletes_sent: Arc<AtomicUsize>,
    /// Hold one alarm-entry DELETE until released, without acknowledging it.
    hold_next_alarm_delete: Arc<std::sync::Mutex<Option<HeldAlarmDelete>>>,
    held: Arc<std::sync::atomic::AtomicU32>,
    applied: Arc<std::sync::atomic::AtomicU32>,
    release: tokio::sync::watch::Sender<bool>,
    /// Reads of ownership records (`owners/...`).
    lease_gets: Arc<std::sync::atomic::AtomicU32>,
    /// Hold the lease read that brings `lease_gets` to this count (0:
    /// none) for 800 ms; `lease_held` is set while it waits.
    hold_lease_get_at: Arc<std::sync::atomic::AtomicU32>,
    lease_held: Arc<AtomicBool>,
    /// If set, the selected ownership read waits for this signal instead of 800 ms.
    lease_get_release: std::sync::Mutex<Option<oneshot::Receiver<()>>>,
    /// Listings of `control/` fail while set; everything else works.
    fail_control_list: Arc<AtomicBool>,
    /// The next listing of exactly this prefix fails (a 5xx a later
    /// listing gets past); taken back to `None` when it does.
    fail_next_list_of: Arc<std::sync::Mutex<Option<String>>>,
    /// Hold one exact listing, before the bucket sees it or its answer.
    hold_next_list_of: std::sync::Mutex<Option<HeldListing>>,
    /// Hold one read, or one write, of an exact key.
    hold_next_get_of: std::sync::Mutex<Option<HeldRequest>>,
    hold_next_put_of: std::sync::Mutex<Option<HeldRequest>>,
    /// Fail membership reads without disrupting lease renewal or actor writes.
    fail_node_list: Arc<AtomicBool>,
    /// Every read of a lease object waits this many ms first.
    delay_lease_get_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Every read and listing of heartbeats (`nodes/`) waits this many ms
    /// first: a slow bucket, as seen from this node only.
    delay_node_gets_ms: Arc<std::sync::atomic::AtomicU64>,
    /// While set, reads of `control/changed` never answer.
    hang_control_changed: Arc<AtomicBool>,
    /// Every listing of `nodes/` waits this many ms first (reads of each
    /// object do not): a slow LIST.
    delay_node_lists_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Listings of a prefix containing this text wait this long first.
    delay_lists_of: std::sync::Mutex<Option<(String, Duration)>>,
    /// Reads of this key fail while set (`nodes/b`: this node cannot read
    /// b's heartbeat by key, as after a hello).
    fail_gets_of: Arc<std::sync::Mutex<Option<String>>>,
    /// Every read of a heartbeat (`nodes/...`) by key fails while set.
    fail_node_gets: Arc<AtomicBool>,
    /// Writes of ownership records (`owners/...`) fail while set.
    fail_owner_puts: Arc<AtomicBool>,
    /// What becomes of an ownership record written once more by its holder with its own
    /// generation as the stamp and no witness: the anchor of ADR 0068. `Lost`: it lands
    /// with no answer, and this node reads the record no more ([`Self::fail_gets_of`]).
    anchors: std::sync::Mutex<Option<Anchors>>,
    /// Writes of ownership records (`owners/...`) sent, landed or not.
    owner_puts: Arc<std::sync::atomic::AtomicU32>,
    /// Releases of ownership records (a record naming nobody) fail
    /// while set; acquisitions go through.
    fail_owner_releases: Arc<AtomicBool>,
    /// The next this-many releases of ownership records land, and answer
    /// an error at once: a reply lost.
    lost_owner_release_replies: Arc<std::sync::atomic::AtomicU32>,
    /// The next this-many releases of ownership records land, and answer
    /// 1,500 ms later: after the sender's one-second try gave up.
    slow_owner_release_replies: Arc<std::sync::atomic::AtomicU32>,
    /// The next this-many segment (`/wal/`) uploads never answer and are
    /// not applied: a PUT the bucket left hanging.
    hang_wal_puts: Arc<std::sync::atomic::AtomicU32>,
    /// The next this-many `released` writes of a node lease fail.
    fail_released: Arc<std::sync::atomic::AtomicU32>,
    /// Writes of this key fail while set (`nodes/a`: this node cannot
    /// fence a).
    fail_puts_of: Arc<std::sync::Mutex<Option<String>>>,
    /// The next this-many writes of keys under this prefix fail, not
    /// applied.
    fail_puts_under: Arc<std::sync::Mutex<Option<(String, u32)>>>,
    /// The next this-many snapshot (`/snapshot/`) uploads never answer and
    /// are not applied.
    hang_snapshot_puts: Arc<std::sync::atomic::AtomicU32>,
    /// The next this-many snapshot (`/snapshot/`) uploads fail at once,
    /// not applied.
    fail_snapshot_puts: Arc<std::sync::atomic::AtomicU32>,
    /// The next this-many snapshot (`/snapshot/`) uploads never answer,
    /// and are applied 8 s later: after their sender gave them up.
    late_snapshot_puts: Arc<std::sync::atomic::AtomicU32>,
    /// While set, snapshot (`/snapshot/`) uploads wait, counted in
    /// `snapshot_puts_held`, and go on (and land) once it is cleared.
    hold_snapshot_puts: Arc<AtomicBool>,
    snapshot_puts_held: Arc<std::sync::atomic::AtomicU32>,
    /// Releases of ownership records (a record naming nobody) land at
    /// once and are answered this many ms later (0: at once). Each one
    /// held counts in `releases_held`, and `release_held_until_ms` says
    /// until when (wall clock, ms) the last one's answer waits.
    hold_release_replies_ms: Arc<std::sync::atomic::AtomicU64>,
    releases_held: Arc<std::sync::atomic::AtomicU32>,
    release_held_until_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Deletes of delete requests (`.../deletes/...`, ADR 0028) fail
    /// while set.
    fail_request_deletes: Arc<AtomicBool>,
    /// Deletes of actor-restore requests (`.../restores/<..>/<id>`, no
    /// suffix) made while no outcome of theirs existed: an operator would
    /// read such a request as dropped.
    restore_requests_ended_without_outcome: Arc<std::sync::atomic::AtomicU32>,
    /// Keep operator deletes pending while another replacement commits.
    hide_delete_requests: Arc<AtomicBool>,
    /// Deletes of history objects (`/wal/`, `/snapshot/`) sent while set
    /// never answer and are not applied; `history_deletes_hung` counts them.
    hang_history_deletes: Arc<AtomicBool>,
    history_deletes_hung: Arc<std::sync::atomic::AtomicU32>,
    /// Listings of ownership records (`.../owners/...`, an idle-expiry
    /// pass, ADR 0028) are taken, then handed back only this many ms later.
    delay_owner_lists_ms: Arc<std::sync::atomic::AtomicU64>,
    /// When each listing of ownership records was taken (ms since the
    /// epoch, this machine's clock), and how many were handed back.
    owner_lists_taken: Arc<std::sync::Mutex<Vec<u64>>>,
    owner_lists_done: Arc<std::sync::atomic::AtomicU32>,
}

/// See [`Flaky::anchors`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Anchors {
    Refused,
    Lost,
}

fn is_anchor(body: &[u8]) -> bool {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    OwnerRecord::decode(body).is_some_and(|record| {
        let stamped = record.recorded.as_ref().map(|r| r.set_at) == Some(record.generation);
        record.holder.is_some() && stamped && record.witness().is_none()
    })
}

impl Flaky {
    fn new(inner: Arc<dyn ObjectStore>, down: Arc<AtomicBool>) -> Self {
        Self {
            delay_alarm_deletes_ms: Arc::default(),
            block_alarm_deletes: tokio::sync::watch::channel(false).0,
            alarm_deletes_sent: Arc::default(),
            hold_next_alarm_delete: Arc::default(),
            frozen_node_load: std::sync::Mutex::default(),
            lease_gets: Arc::default(),
            hold_lease_get_at: Arc::default(),
            lease_held: Arc::default(),
            lease_get_release: std::sync::Mutex::default(),
            fail_control_list: Arc::default(),
            fail_next_list_of: Arc::default(),
            hold_next_list_of: std::sync::Mutex::new(None),
            hold_next_get_of: std::sync::Mutex::new(None),
            hold_next_put_of: std::sync::Mutex::new(None),
            fail_node_list: Arc::default(),
            delay_lease_get_ms: Arc::default(),
            delay_node_gets_ms: Arc::default(),
            hang_control_changed: Arc::default(),
            delay_node_lists_ms: Arc::default(),
            delay_lists_of: std::sync::Mutex::default(),
            fail_gets_of: Arc::default(),
            fail_node_gets: Arc::default(),
            fail_owner_puts: Arc::default(),
            anchors: std::sync::Mutex::default(),
            owner_puts: Arc::default(),
            fail_owner_releases: Arc::default(),
            lost_owner_release_replies: Arc::default(),
            slow_owner_release_replies: Arc::default(),
            hang_wal_puts: Arc::default(),
            hang_history_deletes: Arc::default(),
            history_deletes_hung: Arc::default(),
            fail_released: Arc::default(),
            fail_puts_of: Arc::default(),
            fail_puts_under: Arc::default(),
            hang_snapshot_puts: Arc::default(),
            fail_snapshot_puts: Arc::default(),
            late_snapshot_puts: Arc::default(),
            hold_snapshot_puts: Arc::default(),
            snapshot_puts_held: Arc::default(),
            hold_release_replies_ms: Arc::default(),
            releases_held: Arc::default(),
            release_held_until_ms: Arc::default(),
            fail_request_deletes: Arc::default(),
            restore_requests_ended_without_outcome: Arc::default(),
            hide_delete_requests: Arc::default(),
            delay_owner_lists_ms: Arc::default(),
            owner_lists_taken: Arc::default(),
            owner_lists_done: Arc::default(),
            aged_history: Arc::default(),
            listed_aged: Arc::default(),
            inner,
            down,
            fail_wal: Arc::default(),
            wal_left: Arc::new(u32::MAX.into()),
            delay_wal_ms: Arc::default(),
            hold_wal_puts: tokio::sync::watch::channel(false).0,
            held_wal_puts: Arc::default(),
            strand_wal_puts: AtomicUsize::new(0),
            strand_snapshot_puts: AtomicUsize::new(0),
            strand_wal_after: AtomicUsize::new(0),
            strand_put_of: std::sync::Mutex::default(),
            fail_done_of: std::sync::Mutex::default(),
            land_stranded: tokio::sync::watch::channel(false).0,
            stranded_landed: Arc::default(),
            delay_alarm_puts_ms: Arc::default(),
            hang_wal_gets: Arc::default(),
            fail_wal_gets: Arc::default(),
            hang_history_gets: Arc::default(),
            history_gets: Arc::default(),
            delay_wal_get_ms: Arc::default(),
            trickle_wal_gets: Arc::default(),
            wal_gets: Arc::default(),
            wal_gets_now: Arc::default(),
            wal_gets_peak: Arc::default(),
            meet_wal_gets: Arc::default(),
            wal_gets_arrived: tokio::sync::watch::channel(0).0,
            wal_gets_met: Arc::default(),
            ignore_conditions: Arc::default(),
            hold_alarm_deletes: Arc::default(),
            held: Arc::default(),
            applied: Arc::default(),
            release: tokio::sync::watch::channel(false).0,
        }
    }

    /// Lets the held alarm-index deletes land, and waits until all have.
    async fn release_held_deletes(&self) {
        self.release.send_replace(true);
        let started = std::time::Instant::now();
        while self.applied.load(Ordering::SeqCst) < self.held.load(Ordering::SeqCst) {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "held deletes never landed"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits until `n` alarm-index deletes are being held.
    async fn wait_held(&self, n: u32) {
        let started = std::time::Instant::now();
        while self.held.load(Ordering::SeqCst) < n {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "only {} of {n} deletes were held",
                self.held.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl std::fmt::Display for Flaky {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Flaky({})", self.inner)
    }
}

mod flaky_listing_tests;

/// A read counted in `now` (and the most at once in `peak`) while it
/// lives: a read cancelled half-way is not counted on.
struct Counted<'a>(&'a std::sync::atomic::AtomicU32);

impl<'a> Counted<'a> {
    fn new(now: &'a std::sync::atomic::AtomicU32, peak: &std::sync::atomic::AtomicU32) -> Self {
        let at = now.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(at, Ordering::SeqCst);
        Self(now)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A delayed segment read cancelled half-way is no longer counted: the
/// peak of reads at once counts reads in flight, not abandoned ones.
#[tokio::test]
async fn a_cancelled_delayed_read_is_not_counted_in_flight() {
    use object_store::ObjectStoreExt as _;
    let flaky = Flaky::new(Arc::new(InMemory::new()), Arc::default());
    let at = object_store::path::Path::from("actors/t/c/a/wal/1");
    flaky.inner.put(&at, vec![1u8].into()).await.unwrap();
    flaky.delay_wal_get_ms.store(60_000, Ordering::SeqCst);
    let read = tokio::time::timeout(Duration::from_millis(100), flaky.get(&at)).await;
    assert!(read.is_err(), "the read was cancelled");
    assert_eq!(flaky.wal_gets_peak.load(Ordering::SeqCst), 1);
    assert_eq!(flaky.wal_gets_now.load(Ordering::SeqCst), 0);
}

impl Flaky {
    /// Holds each of the first `meet_wal_gets` delayed segment reads until
    /// all of them are in flight, 10 s at most.
    async fn meet_wal_gets(&self) {
        let meet = self.meet_wal_gets.load(Ordering::SeqCst);
        if meet == 0 {
            return;
        }
        let mut arrived = 0;
        self.wal_gets_arrived.send_modify(|n| {
            *n += 1;
            arrived = *n;
        });
        if arrived > meet {
            return;
        }
        let mut seen = self.wal_gets_arrived.subscribe();
        let met = tokio::time::timeout(Duration::from_secs(10), seen.wait_for(|n| *n >= meet))
            .await
            .is_ok();
        // Met only if they are all still in flight now: a read that gave up
        // waiting has left, and a later one arriving is no overlap.
        if met && self.wal_gets_now.load(Ordering::SeqCst) >= meet {
            self.wal_gets_met.store(true, Ordering::SeqCst);
        }
    }

    fn check(&self) -> object_store::Result<()> {
        if self.down.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "bucket unreachable".into(),
            });
        }
        Ok(())
    }
}

impl Flaky {
    fn listed(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        // Forward a range to the real store: the trait's default filters a full
        // listing, making each parallel range read all its preceding pages again.
        fn list(
            inner: &dyn ObjectStore,
            prefix: Option<&object_store::path::Path>,
            offset: Option<&object_store::path::Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            match offset {
                Some(offset) => inner.list_with_offset(prefix, offset),
                None => inner.list(prefix),
            }
        }
        let held = {
            let mut held = self.hold_next_list_of.lock().unwrap();
            if held
                .as_ref()
                .is_some_and(|held| prefix.is_some_and(|prefix| prefix.as_ref() == held.prefix))
            {
                held.take()
            } else {
                None
            }
        };
        if let Some(HeldListing {
            entered, release, ..
        }) = held
        {
            let (inner, prefix, offset) =
                (Arc::clone(&self.inner), prefix.cloned(), offset.cloned());
            return futures_util::stream::once(async move {
                let _ = entered.send(());
                let _ = release.await;
                list(inner.as_ref(), prefix.as_ref(), offset.as_ref())
            })
            .flatten()
            .boxed();
        }
        let slow = self
            .delay_lists_of
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(of, _)| prefix.is_some_and(|p| p.as_ref().contains(of)))
            .map(|(_, delay)| *delay);
        if let Some(delay) = slow {
            let listing = list(self.inner.as_ref(), prefix, offset);
            return futures_util::stream::once(async move {
                tokio::time::sleep(delay).await;
                listing
            })
            .flatten()
            .boxed();
        }
        let control = prefix.is_some_and(|p| p.as_ref().starts_with("control"));
        let armed = {
            let mut armed = self.fail_next_list_of.lock().unwrap();
            let hit = armed.is_some() && armed.as_deref() == prefix.map(|p| p.as_ref());
            if hit {
                *armed = None;
            }
            hit
        };
        if armed
            || (control && self.fail_control_list.load(Ordering::SeqCst))
            || (prefix.is_some_and(|p| p.as_ref() == "nodes")
                && self.fail_node_list.load(Ordering::SeqCst))
        {
            return futures_util::stream::once(async {
                Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "listing failed".into(),
                })
            })
            .boxed();
        }
        if prefix.is_some_and(|p| p.as_ref() == "nodes") {
            let delay = self
                .delay_node_gets_ms
                .load(Ordering::SeqCst)
                .max(self.delay_node_lists_ms.load(Ordering::SeqCst));
            if delay > 0 {
                let listing = list(self.inner.as_ref(), prefix, offset);
                return futures_util::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    listing
                })
                .flatten()
                .boxed();
            }
        }
        if prefix.is_some_and(|p| p.as_ref().contains("/owners/")) {
            let delay = self.delay_owner_lists_ms.load(Ordering::SeqCst);
            let (taken, done) = (
                Arc::clone(&self.owner_lists_taken),
                Arc::clone(&self.owner_lists_done),
            );
            let listing = list(self.inner.as_ref(), prefix, offset);
            return futures_util::stream::once(async move {
                let listed: Vec<_> = listing.collect().await;
                taken.lock().unwrap().push(now_ms());
                tokio::time::sleep(Duration::from_millis(delay)).await;
                done.fetch_add(1, Ordering::SeqCst);
                futures_util::stream::iter(listed)
            })
            .flatten()
            .boxed();
        }
        let hidden = self.hide_delete_requests.load(Ordering::SeqCst);
        let aged = self.aged_history.clone();
        let listed_aged = self.listed_aged.clone();
        list(self.inner.as_ref(), prefix, offset)
            .filter(move |meta| {
                futures_util::future::ready(
                    !hidden
                        || !meta
                            .as_ref()
                            .is_ok_and(|m| m.location.as_ref().contains("/deletes/")),
                )
            })
            .map(move |meta| {
                meta.map(|mut meta| {
                    if let Some((key, age)) = &*listed_aged.lock().unwrap()
                        && key == meta.location.as_ref()
                    {
                        meta.last_modified = (std::time::SystemTime::now() - *age).into();
                    }
                    if aged.lock().unwrap().contains(meta.location.as_ref()) {
                        meta.last_modified =
                            (std::time::SystemTime::now() - Duration::from_secs(7200)).into();
                    }
                    meta
                })
            })
            .boxed()
    }
}

#[async_trait::async_trait]
impl ObjectStore for Flaky {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        mut opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.check()?;
        let payload = if location.as_ref().starts_with("nodes/") {
            let frozen = self.frozen_node_load.lock().unwrap();
            if let Some(load) = frozen.as_ref() {
                let body = String::from_utf8(bytes::Bytes::from(payload).to_vec()).unwrap();
                object_store::PutPayload::from(
                    body.split('\n')
                        .map(|line| {
                            if line.starts_with("load ") {
                                load.as_str()
                            } else {
                                line
                            }
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                )
            } else {
                payload
            }
        } else {
            payload
        };
        if location.as_ref().starts_with("nodes/")
            && self.fail_released.load(Ordering::SeqCst) > 0
            && String::from_utf8_lossy(&bytes::Bytes::from(payload.clone())).contains("\nreleased ")
        {
            self.fail_released.fetch_sub(1, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "release refused".into(),
            });
        }
        if let Some((prefix, left)) = self.fail_puts_under.lock().unwrap().as_mut()
            && *left > 0
            && location.as_ref().starts_with(prefix.as_str())
        {
            *left -= 1;
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "write refused".into(),
            });
        }
        hold_request(&self.hold_next_put_of, location).await;
        if self.fail_puts_of.lock().unwrap().as_deref() == Some(location.as_ref()) {
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "write refused".into(),
            });
        }
        if location.as_ref().starts_with(&test_key(Family::Owners, ""))
            && self.fail_owner_releases.load(Ordering::SeqCst)
            && String::from_utf8_lossy(&bytes::Bytes::from(payload.clone()))
                .lines()
                .nth(1)
                .is_some_and(|holder| holder.split(' ').next() == Some("-"))
        {
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "ownership record release failed".into(),
            });
        }
        if location.as_ref().starts_with(&test_key(Family::Owners, ""))
            && String::from_utf8_lossy(&bytes::Bytes::from(payload.clone()))
                .lines()
                .nth(1)
                .is_some_and(|holder| holder.split(' ').next() == Some("-"))
        {
            let lost = self
                .lost_owner_release_replies
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            let slow = !lost
                && self
                    .slow_owner_release_replies
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
            if lost || slow {
                // Landed in the bucket, wherever the answer goes.
                let (inner, location) = (Arc::clone(&self.inner), location.clone());
                let landed =
                    tokio::spawn(async move { inner.put_opts(&location, payload, opts).await })
                        .await
                        .expect("the release's write task");
                landed?;
                if slow {
                    tokio::time::sleep(Duration::from_millis(1_500)).await;
                }
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "ownership record release: reply lost".into(),
                });
            }
        }
        if location.as_ref().starts_with(&test_key(Family::Owners, "")) {
            self.owner_puts.fetch_add(1, Ordering::SeqCst);
        }
        if location.as_ref().starts_with(&test_key(Family::Owners, ""))
            && self.fail_owner_puts.load(Ordering::SeqCst)
        {
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "ownership record write failed".into(),
            });
        }
        let anchors = *self.anchors.lock().unwrap();
        if let Some(how) = anchors
            && location.as_ref().starts_with(&test_key(Family::Owners, ""))
            && is_anchor(&bytes::Bytes::from(payload.clone()))
        {
            if how == Anchors::Lost {
                self.inner.put_opts(location, payload, opts).await?;
                *self.fail_gets_of.lock().unwrap() = Some(location.to_string());
            }
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "anchor: no answer".into(),
            });
        }
        if self.ignore_conditions.load(Ordering::SeqCst) {
            opts.mode = object_store::PutMode::Overwrite;
        }
        if location.as_ref().contains("/wal/")
            && self
                .hang_wal_puts
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            std::future::pending::<()>().await;
        }
        if location.as_ref().contains("/snapshot/") {
            if self.hold_snapshot_puts.load(Ordering::SeqCst) {
                self.snapshot_puts_held.fetch_add(1, Ordering::SeqCst);
                while self.hold_snapshot_puts.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            if self
                .late_snapshot_puts
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                // On a task of its own: the sender drops this call when
                // it gives the upload up.
                let (inner, location) = (Arc::clone(&self.inner), location.clone());
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(8)).await;
                    let _ = inner.put_opts(&location, payload, opts).await;
                });
                std::future::pending::<()>().await;
                unreachable!();
            }
            if self
                .hang_snapshot_puts
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                std::future::pending::<()>().await;
            }
            if self
                .fail_snapshot_puts
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "snapshot upload failed".into(),
                });
            }
        }
        if location.as_ref().starts_with(&test_key(Family::Alarms, "")) {
            let delay = self.delay_alarm_puts_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
        }
        let one = |of: &std::sync::Mutex<Option<String>>, suffix: &str| {
            let of = of.lock().unwrap();
            let key = of.as_ref().map(|key| format!("{key}{suffix}"));
            key.as_deref() == Some(location.as_ref())
        };
        if one(&self.fail_done_of, ".state")
            && String::from_utf8_lossy(&bytes::Bytes::from(payload.clone())).contains("\ndone\n")
        {
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "write refused".into(),
            });
        }
        if one(&self.strand_put_of, "") {
            self.strand_put_of.lock().unwrap().take();
            let (inner, location) = (Arc::clone(&self.inner), location.clone());
            let mut land = self.land_stranded.subscribe();
            let landed = Arc::clone(&self.stranded_landed);
            tokio::spawn(async move {
                let _ = land.wait_for(|land| *land).await;
                let _ = inner.put_opts(&location, payload, opts).await;
                landed.fetch_add(1, Ordering::SeqCst);
            });
            return std::future::pending().await;
        }
        let spared = location.as_ref().contains("/wal/")
            && self.strand_wal_puts.load(Ordering::SeqCst) > 0
            && self
                .strand_wal_after
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
        let strand = match location.as_ref() {
            at if at.contains("/wal/") => Some(&self.strand_wal_puts),
            at if at.contains("/snapshot/") => Some(&self.strand_snapshot_puts),
            _ => None,
        };
        if !spared
            && strand.is_some_and(|left| {
                left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            })
        {
            let (inner, location) = (Arc::clone(&self.inner), location.clone());
            let mut land = self.land_stranded.subscribe();
            let landed = Arc::clone(&self.stranded_landed);
            tokio::spawn(async move {
                let _ = land.wait_for(|land| *land).await;
                let _ = inner.put_opts(&location, payload, opts).await;
                landed.fetch_add(1, Ordering::SeqCst);
            });
            return std::future::pending().await;
        }
        if location.as_ref().contains("/wal/") {
            let mut hold = self.hold_wal_puts.subscribe();
            if *hold.borrow() {
                self.held_wal_puts.fetch_add(1, Ordering::SeqCst);
                let _ = hold.wait_for(|held| !*held).await;
            }
            let delay = self.delay_wal_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            let left = self.wal_left.load(Ordering::SeqCst);
            if left == 0 {
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "upload failed".into(),
                });
            }
            if left < u32::MAX {
                self.wal_left.store(left - 1, Ordering::SeqCst);
            }
            // Tests set this before the upload they target; no races.
            let failing = self.fail_wal.load(Ordering::SeqCst) > 0;
            if failing {
                self.fail_wal.fetch_sub(1, Ordering::SeqCst);
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "upload failed".into(),
                });
            }
        }
        let hold_reply = self.hold_release_replies_ms.load(Ordering::SeqCst);
        if hold_reply > 0
            && location.as_ref().starts_with(&test_key(Family::Owners, ""))
            && String::from_utf8_lossy(&bytes::Bytes::from(payload.clone()))
                .lines()
                .nth(1)
                .is_some_and(|holder| holder.split(' ').next() == Some("-"))
        {
            let landed = self.inner.put_opts(location, payload, opts).await;
            let now = u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap();
            self.release_held_until_ms
                .store(now + hold_reply, Ordering::SeqCst);
            self.releases_held.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(hold_reply)).await;
            return landed;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.check()?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.check()?;
        let failed = self.fail_gets_of.lock().unwrap().as_deref() == Some(location.as_ref())
            || (location.as_ref().starts_with("nodes/")
                && self.fail_node_gets.load(Ordering::SeqCst));
        if failed {
            return Err(object_store::Error::Generic {
                store: "flaky",
                source: "read refused".into(),
            });
        }
        if location.as_ref().starts_with("nodes/") {
            let delay = self.delay_node_gets_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
        }
        if location.as_ref().ends_with("control/changed")
            && self.hang_control_changed.load(Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }
        if location.as_ref().contains("/wal/") || location.as_ref().contains("/snapshot/") {
            self.history_gets.fetch_add(1, Ordering::SeqCst);
            if self.hang_history_gets.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
        }
        if location.as_ref().contains("/wal/")
            && self
                .hang_wal_gets
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            std::future::pending::<()>().await;
        }
        if location.as_ref().contains("/wal/") {
            *self
                .wal_gets
                .lock()
                .unwrap()
                .entry(location.to_string())
                .or_default() += 1;
            if self
                .fail_wal_gets
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "read failed".into(),
                });
            }
            let delay = self.delay_wal_get_ms.load(Ordering::SeqCst);
            if delay > 0 {
                // Counted while it waits, a read cancelled meanwhile (a
                // restore that gave it up) included.
                let _counted = Counted::new(&self.wal_gets_now, &self.wal_gets_peak);
                self.meet_wal_gets().await;
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if self
                .trickle_wal_gets
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                let got = self.inner.get_opts(location, options).await?;
                let (meta, range, attributes) =
                    (got.meta.clone(), got.range.clone(), got.attributes.clone());
                let extensions = got.extensions.clone();
                let body = got.bytes().await?;
                let piece = body.len().div_ceil(20).max(1);
                let pieces: Vec<bytes::Bytes> = body
                    .chunks(piece)
                    .map(bytes::Bytes::copy_from_slice)
                    .collect();
                let stream =
                    futures_util::stream::unfold(pieces.into_iter(), |mut rest| async move {
                        let next = rest.next()?;
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        Some((Ok(next), rest))
                    });
                return Ok(object_store::GetResult {
                    payload: object_store::GetResultPayload::Stream(Box::pin(stream)),
                    meta,
                    range,
                    attributes,
                    extensions,
                });
            }
        }
        if location.as_ref().starts_with(&test_key(Family::Owners, "")) {
            // Counted as it is sent: one given up during the delay is too.
            let n = self.lease_gets.fetch_add(1, Ordering::SeqCst) + 1;
            let delay = self.delay_lease_get_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if n == self.hold_lease_get_at.load(Ordering::SeqCst) {
                self.lease_held.store(true, Ordering::SeqCst);
                let release = self.lease_get_release.lock().unwrap().take();
                if let Some(release) = release {
                    let _ = release.await;
                } else {
                    tokio::time::sleep(Duration::from_millis(800)).await;
                }
                self.lease_held.store(false, Ordering::SeqCst);
            }
        }
        hold_request(&self.hold_next_get_of, location).await;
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
        let refuse = Arc::clone(&self.fail_request_deletes);
        let hang = Arc::clone(&self.hang_history_deletes);
        let hung = Arc::clone(&self.history_deletes_hung);
        let delay = Arc::clone(&self.delay_alarm_deletes_ms);
        let next_alarm_delete = Arc::clone(&self.hold_next_alarm_delete);
        let (block, sent) = (
            self.block_alarm_deletes.subscribe(),
            Arc::clone(&self.alarm_deletes_sent),
        );
        let unannounced = Arc::clone(&self.restore_requests_ended_without_outcome);
        let (inner, hold, held, applied, release) = (
            Arc::clone(&self.inner),
            Arc::clone(&self.hold_alarm_deletes),
            Arc::clone(&self.held),
            Arc::clone(&self.applied),
            self.release.subscribe(),
        );
        locations
            .then(move |location| {
                let refuse = Arc::clone(&refuse);
                let hang = hang.load(Ordering::SeqCst);
                let hung = Arc::clone(&hung);
                let delay = delay.load(Ordering::SeqCst);
                let next_alarm_delete = Arc::clone(&next_alarm_delete);
                let (mut block, sent) = (block.clone(), Arc::clone(&sent));
                let unannounced = Arc::clone(&unannounced);
                let (inner, hold, held, applied, mut release) = (
                    Arc::clone(&inner),
                    Arc::clone(&hold),
                    Arc::clone(&held),
                    Arc::clone(&applied),
                    release.clone(),
                );
                async move {
                    let path = location?;
                    let held_delete = if path.as_ref().starts_with(&test_key(Family::Alarms, "")) {
                        next_alarm_delete.lock().unwrap().take()
                    } else {
                        None
                    };
                    if let Some(HeldAlarmDelete { entered, release }) = held_delete {
                        let _ = entered.send(path.clone());
                        let _ = release.await;
                    }
                    if hang
                        && (path.as_ref().contains("/wal/") || path.as_ref().contains("/snapshot/"))
                    {
                        hung.fetch_add(1, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                    }
                    if path.as_ref().starts_with(&test_key(Family::Alarms, "")) {
                        sent.fetch_add(1, Ordering::SeqCst);
                        let _ = block.wait_for(|blocked| !*blocked).await;
                        if delay > 0 {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        }
                    }
                    if refuse.load(Ordering::SeqCst)
                        && (path.as_ref().contains("/deletes/")
                            || path.as_ref().contains("/restores/"))
                    {
                        return Err(object_store::Error::Generic {
                            store: "flaky",
                            source: "delete refused".into(),
                        });
                    }
                    if path.as_ref().contains("/restores/")
                        && path.filename().is_some_and(|name| !name.contains('.'))
                    {
                        let mut announced = false;
                        announced |= restore::restore_ended(&inner, path.as_ref())
                            .await
                            .is_some();
                        if !announced {
                            unannounced.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    let one = |p: object_store::path::Path| {
                        futures_util::stream::once(async move { Ok(p) }).boxed()
                    };
                    if hold.load(Ordering::SeqCst)
                        && path.as_ref().starts_with(&test_key(Family::Alarms, ""))
                    {
                        held.fetch_add(1, Ordering::SeqCst);
                        let late = path.clone();
                        tokio::spawn(async move {
                            let _ = release.wait_for(|go| *go).await;
                            let _ = inner.delete_stream(one(late)).next().await;
                            applied.fetch_add(1, Ordering::SeqCst);
                        });
                        return Ok(path);
                    }
                    match inner.delete_stream(one(path.clone())).next().await {
                        Some(r) => r,
                        None => Ok(path),
                    }
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.listed(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.listed(prefix, Some(offset))
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.check()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.check()?;
        self.inner.copy_opts(from, to, options).await
    }
}

/// The drain state of a heartbeat: line 9, or line 10 in format 3 (the
/// node lease's three lines, then the heartbeat's fields, ADR 0020).
fn drain_line(body: &str) -> Option<&str> {
    let line = if body.starts_with("wasmkeep-node 3\n") {
        9
    } else {
        8
    };
    body.lines().nth(line)
}

/// How many of a node's own heartbeat writes [`wait_drain_line`] waits
/// for. The node reads `control/` once per heartbeat period (100 ms in
/// these tests), its drain pass runs once per period, and every node lease
/// write (as often) carries the drain line it has: a drain marker reaches
/// the heartbeat within about three writes. Fifty is what the earlier 5 s
/// allowed at that cadence, for the callers that wait on a hand-over too.
const DRAIN_LINE_WRITES: usize = 50;

/// Wall time [`wait_drain_line`] gives up after even if the node wrote
/// fewer heartbeats than that: one that stopped writing altogether.
const DRAIN_LINE_BACKSTOP: Duration = Duration::from_secs(60);

/// The drain line of `id`'s heartbeat in `store`, once it reads `want`:
/// within [`DRAIN_LINE_WRITES`] of the node's heartbeat writes, counted as
/// the bodies change, rather than a wall-clock time. A loaded machine
/// can stall the whole process for seconds (the node's tasks with it),
/// and the first write after the stall still has the old line: that is
/// not the node being late.
async fn wait_drain_line(store: &Arc<dyn ObjectStore>, id: &str, want: &str) {
    wait_drain_line_within(store, id, want, DRAIN_LINE_WRITES).await;
}

/// [`wait_drain_line`] within `max_writes` of the node's heartbeat writes,
/// for a drain whose hand-overs run many events first.
async fn wait_drain_line_within(
    store: &Arc<dyn ObjectStore>,
    id: &str,
    want: &str,
    max_writes: usize,
) {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(format!("nodes/{id}"));
    let started = std::time::Instant::now();
    // Each write has a new `written_at`, so a new body.
    let mut last = None;
    let mut writes = 0;
    loop {
        // Not written yet counts as not yet.
        let body = match store.get(&key).await {
            Ok(r) => String::from_utf8(r.bytes().await.unwrap().to_vec()).unwrap(),
            Err(object_store::Error::NotFound { .. }) => String::new(),
            Err(e) => panic!("{e}"),
        };
        if drain_line(&body) == Some(want) {
            return;
        }
        if last.as_ref() != Some(&body) {
            if last.is_some() {
                writes += 1;
            }
            last = Some(body);
        }
        assert!(
            writes < max_writes && started.elapsed() < DRAIN_LINE_BACKSTOP,
            "{id}'s drain line never read {want:?}: {:?} after {writes} heartbeat writes in {:?}; \
             last heartbeat: {:?}",
            last.as_deref().and_then(drain_line),
            started.elapsed(),
            last.as_deref().unwrap_or_default(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The node holding actor `t/<name>`, if one does: its ownership record
/// (ADR 0020).
async fn lease_holder(store: &Arc<dyn ObjectStore>, name: &str) -> Option<String> {
    let (holder, _) = owner_record(store, name).await?;
    holder
}

/// Actor `t/<name>`'s ownership record: the node it names (none once
/// released) and its generation; `None` if there is none.
async fn owner_record(store: &Arc<dyn ObjectStore>, name: &str) -> Option<(Option<String>, u64)> {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(test_key(Family::Owners, &format!("t/{name}")));
    let body = match store.get(&key).await {
        Ok(r) => r.bytes().await.unwrap(),
        Err(object_store::Error::NotFound { .. }) => return None,
        Err(e) => panic!("{e}"),
    };
    let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)
        .unwrap_or_else(|| panic!("{}", String::from_utf8_lossy(&body)));
    Some((record.holder.map(|(node, _)| node), record.generation))
}

/// default/default as an app that was finalized and not switched: its ownership records carry
/// no head (ADR 0068, section 7), whichever version runs these tests. Before its first node.
async fn without_heads(store: &Arc<dyn ObjectStore>) {
    without_heads_in(store, "default", "default").await;
}

/// The same of another app.
async fn without_heads_in(store: &Arc<dyn ObjectStore>, tenant: &str, app: &str) {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::app_format::floor;
    let floor = floor::encode(wasmkeep_cluster::upgrade::this_minor().unwrap());
    let key = floor::relative_key(tenant, app).into();
    store.put(&key, floor.into()).await.unwrap();
}

/// Asks `id` to drain and waits until its heartbeat says so (`draining`,
/// or already `drained` or `stuck`).
async fn drain(store: &Arc<dyn ObjectStore>, id: &str) {
    use object_store::ObjectStoreExt as _;
    let marker = object_store::path::Path::from(format!("control/drain/{id}"));
    store.put(&marker, Vec::new().into()).await.unwrap();
    announce_intent(store).await;
    let key = object_store::path::Path::from(format!("nodes/{id}"));
    let started = std::time::Instant::now();
    loop {
        let body = match store.get(&key).await {
            Ok(r) => String::from_utf8(r.bytes().await.unwrap().to_vec()).unwrap(),
            Err(object_store::Error::NotFound { .. }) => String::new(),
            Err(e) => panic!("{e}"),
        };
        if matches!(drain_line(&body), Some("draining" | "drained" | "stuck")) {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{id} never drained: {body:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// Writes a move request for actor `t/<name>` to `target` (ADR 0017).
async fn request_move(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    target: &str,
) -> object_store::path::Path {
    request_move_of(store, "t", name, target).await
}

/// Asks for actor `class/name` to move to `target` (`wasmkeep actor
/// move`): the request's key.
async fn request_move_of(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
    target: &str,
) -> object_store::path::Path {
    let key = wasmkeep_cluster::control::checked_move_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        class,
        name,
        target,
    )
    .unwrap();
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    wasmkeep_cluster::control::write_move(&keys, &key)
        .await
        .unwrap();
    announce_intent(store).await;
    object_store::path::Path::from(key)
}

/// Asks for actor `class/name` to be deleted (`wasmkeep actor delete`,
/// ADR 0028): the request's key.
async fn request_delete_of(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
) -> object_store::path::Path {
    use object_store::ObjectStoreExt as _;
    let key = wasmkeep_cluster::control::checked_delete_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        class,
        name,
        &wasmkeep_cluster::control::new_ordered_request_id(),
    )
    .unwrap();
    let path = object_store::path::Path::from(key);
    store.put(&path, Vec::new().into()).await.unwrap();
    announce_intent(store).await;
    path
}

/// Rewrites `control/changed` as `cluster drain`, `undrain`, `actor
/// move` and `actor delete` do after their intent (ADR 0014, amendment of 2026-11-14): nodes
/// list the intents at their next period.
async fn announce_intent(store: &Arc<dyn ObjectStore>) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let token = format!("test {} {}", now_ms(), N.fetch_add(1, Ordering::Relaxed));
    wasmkeep_cluster::control::announce(&keys, &token)
        .await
        .unwrap();
}

/// Waits (30 s at most, for a runner that is busy) until `cond` holds, a check that
/// never ends included.
async fn eventually(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match tokio::time::timeout_at(deadline, cond()).await {
            Ok(true) => return,
            Ok(false) => {}
            Err(_) => panic!("never: {what} (a check still running at the deadline)"),
        }
        assert!(tokio::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Two nodes; a reaches the bucket through a `Flaky` the test controls.
struct Pair {
    a: Node,
    b: Node,
    flaky: Arc<Flaky>,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
}

async fn pair(wall: Duration, idle: Duration) -> Pair {
    pair_of(test_actor_wasm(), wall, idle).await
}

/// [`pair`], of another component.
async fn pair_of(wasm: &[u8], wall: Duration, idle: Duration) -> Pair {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_full("a", dirs.0.path(), &seen_by_a, idle, "t", wasm, wall).await;
    let b = node_full("b", dirs.1.path(), &shared, idle, "t", wasm, wall).await;
    settle().await;
    Pair {
        a,
        b,
        flaky,
        _dirs: dirs,
    }
}

/// a hands the actor over (hibernating, or cut off from the bucket so its
/// lease runs out); b must restore it.
async fn b_restores(p: &Pair) -> Reply {
    tokio::time::sleep(Duration::from_millis(600)).await;
    p.flaky.down.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(p.b.addr, "/actor/t/x/durable").await;
        if r.node.as_deref() == Some("b") || started.elapsed() > Duration::from_secs(10) {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The status a WebSocket upgrade was answered with (101 if accepted).
async fn upgrade_status(addr: SocketAddr, path: &str) -> u16 {
    match tokio_tungstenite::connect_async(format!("ws://{addr}{path}")).await {
        Ok(_) => 101,
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => r.status().as_u16(),
        Err(e) => panic!("{path}: {e}"),
    }
}

/// [`upgrade_status`], tried again (for up to 5 s) while it is 503: on a
/// node that does not own the actor, an upgrade is forwarded, and refused
/// with 503 while the owner is out of this node's view (see
/// [`send_reachable`]). For tests that expect another status.
async fn upgrade_status_reachable(addr: SocketAddr, path: &str) -> u16 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = upgrade_status(addr, path).await;
        if status != 503 || tokio::time::Instant::now() >= deadline {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn bucket_keys(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    use futures_util::TryStreamExt;
    store
        .list(None)
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else {
            out.push(path);
        }
    }
    out
}

/// Two nodes running the test actor; `x` lives on a, `y` on b.
async fn x_on_a_y_on_b() -> Pair {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.node.as_deref(), Some("a"));
    let r = send(p.b.addr, "POST", "/actor/t/y/durable", "").await;
    assert_eq!(r.node.as_deref(), Some("b"));
    p
}

fn chat_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("../../examples/chat-room", "chat_room"))
}

/// A node serving whatever is deployed for app `default/shop`, checking for
/// new deploys every `follow` (or when an actor needs a newer one).
async fn node_app(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    follow: Duration,
) -> (Node, ActorService) {
    node_app_leased(id, data, store, idle, follow, node_lease()).await
}

/// [`node_app`] under `lease`: a test whose uploads outlast the usual lease
/// gives it room, so a stalled runner does not lapse its hold.
async fn node_app_leased(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    follow: Duration,
    lease: LeaseConfig,
) -> (Node, ActorService) {
    node_app_adjusted(id, data, store, idle, follow, lease, |_| {}).await
}

/// [`node_app_leased`], with `adjust` applied to its configuration last.
async fn node_app_adjusted(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    follow: Duration,
    lease: LeaseConfig,
    adjust: impl FnOnce(&mut ActorConfig),
) -> (Node, ActorService) {
    let app = AppRef::new(Arc::clone(store), "", "default", "shop");
    let current = app.current().await.unwrap().expect("something is deployed");
    node_app_at(
        id,
        data,
        store,
        idle,
        follow,
        lease,
        adjust,
        current,
        |_| {},
    )
    .await
}

/// [`node_app_adjusted`], started with the deploy that `current` names: the
/// one a node read before it compiled, whatever the bucket has by now.
#[allow(clippy::too_many_arguments)]
async fn node_app_at(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    follow: Duration,
    lease: LeaseConfig,
    adjust: impl FnOnce(&mut ActorConfig),
    current: wasmkeep_server::apps::Current,
    started: impl FnOnce(&ActorService),
) -> (Node, ActorService) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let app = AppRef::new(Arc::clone(store), "", "default", "shop");
    // As `serve --app` starts: the version's classes, rules and values.
    let version = app.version(&current.version).await.unwrap();
    let classes = version
        .classes
        .into_iter()
        .map(|(name, bytes)| (name, runtime.compile(&bytes).unwrap(), bytes))
        .collect();
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    config.access = version.access;
    config.config = version.config;
    // As `serve --app` does: the classes the version makes batched, and
    // what it asks of placement.
    config.batched = version.batched;
    config.placing = version.placing;
    config.mailbox.idle_timeout = idle;
    let mut cluster = cluster_config(id, advertised(addr), Arc::clone(store));
    cluster.lease = lease;
    cluster.heartbeat = Duration::from_millis(100);
    cluster.failover_wait = Some(Duration::ZERO);
    config.cluster = Some(cluster);
    adjust(&mut config);
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    let service = ActorService::new(runtime, config, classes).unwrap();
    service.set_deploy_seq(current.seq);
    // As `serve --app`: what else follows the app is there before its deploys are.
    started(&service);
    tokio::spawn(app.follow(service.clone(), follow));
    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(listener, cluster_port, service.clone(), async {
        let _ = stopped.await;
    });
    // The start check (ttl plus grace, ADR 0020) and the first node lease
    // write, before the test goes on: a test that then cuts the bucket
    // would otherwise hold the check back. A twin's refusal is the test's
    // to see.
    let _ = service.node_id_checked().await;
    (
        Node {
            addr,
            service: service.clone(),
            _stop: Serving::new(stop, Some(served), id, data, &service),
            cluster: cluster_addr,
        },
        service,
    )
}

fn deploy_runtime() -> Runtime {
    Runtime::new(&RuntimeConfig::default()).unwrap()
}

async fn never_runs_older_code(fault_first: bool) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_millis(200);
    // a follows deploys quickly; b would take a minute.
    let (a, a_service) = node_app("a", da.path(), &store, idle, Duration::from_millis(100)).await;
    let (b, b_service) = node_app("b", db.path(), &store, idle, Duration::from_secs(60)).await;
    settle().await;

    app.deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    runs_deploy(&a_service, 2).await;
    // Through `send_runnable` until x hibernates: the compile just before
    // can stall the process past a's lease, which a refuses for a moment.
    if fault_first {
        wasmkeep_storage::faults::fail_next("set_meta:deploy_seq");
        let r = send_runnable(a.addr, "GET", "/actor/c/x/durable", "").await;
        assert_eq!(
            r.status, 500,
            "the injected fault fails the event: {}",
            r.body
        );
    }
    // Only v2 (the test actor) answers `GET /durable` with 0 at first.
    let r = send_runnable(a.addr, "GET", "/actor/c/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "0"), "a runs v2");
    let r = send_runnable(a.addr, "POST", "/actor/c/x/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("a"))
    );

    // x hibernates on a; b, still on v1, takes it over. It must not run v1
    // on data v2 already ran on: it refuses, and updates at once. Wait for
    // the hibernation itself rather than a fixed time (slow under load),
    // then for the lease release that follows it.
    let started = std::time::Instant::now();
    while a_service.resident() > 0 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "x never hibernated on a"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(b_service.deploy_seq(), 1);
    let r = send(b.addr, "GET", "/actor/c/x/durable", "").await;
    // Refused for now (503, retry), not an actor error (review finding D4).
    assert_eq!(
        (r.status, r.retry_after.as_deref()),
        (503, Some("1")),
        "refused rather than running older code: {}",
        r.body
    );

    // b catches up when woken by the refusal, well before its one-minute
    // poll; compiling the new version takes a while in a debug build under
    // load, so allow up to 30 s.
    let started = std::time::Instant::now();
    let r = loop {
        let r = poll_get(b.addr, "/actor/c/x/durable").await;
        if r.status == 200 || started.elapsed() > Duration::from_secs(30) {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("b"))
    );
    assert_eq!(
        b_service.deploy_seq(),
        2,
        "b caught up without waiting a minute"
    );
    // A route only v2 has.
    let r = send(b.addr, "POST", "/actor/c/x/durable-twice", "").await;
    assert_eq!(r.body.trim(), "first=ok second=ok", "b runs v2");
}

/// Waits (up to 30 s: compiling is slow in debug builds under load) until
/// the node runs deploy `seq`.
async fn runs_deploy(service: &ActorService, seq: u64) {
    let started = std::time::Instant::now();
    while service.deploy_seq() < seq {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the node never followed deploy {seq}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A node with production-like 10 s leases, whose `serve` task can be
/// awaited after stopping it.
async fn long_lease_node(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
) -> (
    SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(counter_wasm()).unwrap();
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    let mut cluster = cluster_config(id, advertised(addr), Arc::clone(store));
    cluster.lease = LeaseConfig::new(10_000, 1_000, 200, 100).unwrap();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.failover_wait = Some(Duration::ZERO);
    config.cluster = Some(cluster);
    let cluster_port = cluster_listener(&mut config).await;
    let service = ActorService::new(
        runtime,
        config,
        vec![("counter".into(), component, counter_wasm().to_vec())],
    )
    .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(listener, cluster_port, service, async {
        let _ = stopped.await;
    });
    (addr, stop, served)
}

async fn orphaned_alarm_fires(stuck: usize) {
    // a owns "Room 1" (a name the bucket keys escape) with an alarm pending;
    // then a is cut off from the bucket for good. b has never seen the
    // actor, yet the alarm must fire there.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    {
        use object_store::ObjectStoreExt as _;
        for i in 0..stuck {
            let key = test_key(
                Family::Alarms,
                &format!("{:015}/ghost/{:04x}", 1_000_000 + i, i),
            );
            shared
                .put(
                    &object_store::path::Path::from(key),
                    object_store::PutPayload::new(),
                )
                .await
                .unwrap();
        }
        if stuck > 0 {
            // Entries under the app's state make it one that ran, so no
            // node creates its upgrade floor at start (ADR 0043, section
            // 3), and with no record (read as 0.8) the second node of
            // 0.10 or later is refused. The app as a finalize at this
            // version leaves it.
            use wasmkeep_cluster::app_format::floor;
            shared
                .put(
                    &object_store::path::Path::from(floor::key("", "default", "default")),
                    floor::encode(wasmkeep_cluster::upgrade::this_minor().unwrap()).into(),
                )
                .await
                .unwrap();
            markers_cleaned(&shared, "default", "default").await;
        }
    }
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &seen_by_a, idle, "t", test_actor_wasm()).await;
    let b = node_with("b", db.path(), &shared, idle, "t", test_actor_wasm()).await;
    settle().await;

    let r = send(a.addr, "POST", "/actor/t/Room%201/alarm?in=1500", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    // The event that set the alarm replicates (and indexes it) right after
    // its response, like any plain write: let that finish, then cut a off.
    tokio::time::sleep(Duration::from_millis(300)).await;
    down.store(true, Ordering::SeqCst);

    // Due in 1.5 s; overdue once a's lease could have run out (ttl 1 s +
    // grace 200 ms); then the sweep delivers it. Then one request: its
    // event reads the count before anything it does could arm the alarm,
    // so "1" means the alarm had already fired.
    wait_delivered(&shared, &["Room 1"]).await;
    let r = send(b.addr, "GET", "/actor/t/Room%201/fired", "").await;
    assert_eq!(r.node.as_deref(), Some("b"), "b took the actor over");
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the alarm fired on b"
    );
}

/// The bucket's alarm index once `done` holds for it (index updates follow
/// the response, like replication), or as it is after 2 s.
async fn alarm_index(
    store: &Arc<dyn ObjectStore>,
    done: impl Fn(&[String]) -> bool,
) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    let started = std::time::Instant::now();
    loop {
        let listed: Vec<_> = store
            .list(Some(&object_store::path::Path::from(test_key(
                Family::Alarms,
                "",
            ))))
            .try_collect()
            .await
            .unwrap();
        let keys: Vec<String> = listed.into_iter().map(|m| m.location.to_string()).collect();
        if done(&keys) || started.elapsed() > Duration::from_secs(2) {
            return keys;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The generation in `t/x`'s ownership record.
async fn lease_generation_of_x(store: &Arc<dyn ObjectStore>) -> u64 {
    owner_record(store, "x").await.unwrap().1
}

/// Actor names every path that encodes or decodes a name must survive:
/// escaped in file names and bucket keys, percent-encoded in URLs and
/// headers, hashed in file names when long.
fn awkward_names() -> Vec<String> {
    let mut names: Vec<String> = [
        "Alice", "room 1", "50%", "a~b", "a+b", "é漢字", ".dot", "a?b", "a#b", "%41",
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    names.push("L".repeat(256)); // the longest name; hashed in file names
    names
}

/// Percent-encodes a name for a URL path segment or query value.
fn url_encode(name: &str) -> String {
    name.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

fn percent_decode_str(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && let Some(v) = s
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The sender's header line of a call signed by hand, whose signature
/// ends with `mac`: node `node`, bound to that signature as every node
/// binds itself (ADR 0038, section 5). A signed call without it is
/// refused. Over plain HTTP between nodes a sender that is not listed is
/// taken, so a test may name any node id.
fn sender_line(secret: &str, mac: &str, node: &str) -> String {
    let bound = hmac_hex(
        secret.as_bytes(),
        format!("wasmkeep-sender v1\ninternal\n{mac}\n{node}\n").as_bytes(),
    );
    format!("x-wasmkeep-sender: {node} {bound}\r\n")
}

/// HMAC-SHA256, hex, for signing a call the way a node does.
fn hmac_hex(key: &[u8], msg: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut block = [0u8; 64];
    block[..key.len()].copy_from_slice(key);
    let pad = |b: u8| block.iter().map(|k| k ^ b).collect::<Vec<u8>>();
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(msg)
        .finalize();
    let outer = Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize();
    outer.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Status line and body of a plain GET, whatever the framing.
async fn get_raw(addr: SocketAddr, path: &str) -> (u16, String) {
    // A loopback metrics listener answers IP addresses and localhost only.
    let host = if path == "/metrics" { "localhost" } else { "t" };
    get_raw_as(addr, path, host).await
}

/// [`get_raw`] with `host` as the `Host`.
async fn get_raw_as(addr: SocketAddr, path: &str, host: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    (
        status,
        if chunked {
            dechunk(body)
        } else {
            body.to_owned()
        },
    )
}

/// Polls `path` until it answers `status`, for up to 10 s.
async fn wait_for(addr: SocketAddr, path: &str, status: u16) -> String {
    for _ in 0..200 {
        let (s, body) = get_raw(addr, path).await;
        if s == status {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{path} never answered {status}");
}

/// The index entries for actor `t/x` (`78` in hex).
async fn index_entries_for_x(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    index_entries_for(store, "x").await
}

/// The index entries for actor `t/<name>` (full keys, under the state
/// root: `state/default/default/alarms/<at>/...`): legacy (`…/t/<hex>`) and tagged
/// (`…/t.t/<hex>/<tag>`).
async fn index_entries_for(store: &Arc<dyn ObjectStore>, name: &str) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    let listed: Vec<_> = store
        .list(Some(&object_store::path::Path::from(test_key(
            Family::Alarms,
            "",
        ))))
        .try_collect()
        .await
        .unwrap();
    listed
        .into_iter()
        .map(|m| m.location.to_string())
        .filter(|k| {
            let parts: Vec<&str> = k.split('/').collect();
            matches!(parts.get(5), Some(&"t" | &"t.t")) && parts.get(6) == Some(&hex.as_str())
        })
        .collect()
}

/// Whether the index has an entry for `t/x` due at `at`.
async fn indexed_at(store: &Arc<dyn ObjectStore>, at: u128) -> bool {
    let due = format!("{at:015}");
    index_entries_for_x(store)
        .await
        .iter()
        .any(|k| k.split('/').nth(4) == Some(due.as_str()))
}

async fn wait_indexed_at(store: &Arc<dyn ObjectStore>, at: u128) {
    let started = std::time::Instant::now();
    while !indexed_at(store, at).await {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "never indexed at {at}: {:?}",
            index_entries_for_x(store).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn epoch_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

/// Three nodes sharing one bucket: a and b each reach it through their own
/// `Flaky`, c directly.
struct Trio {
    a: Node,
    b: Node,
    c: Node,
    fa: Arc<Flaky>,
    fb: Arc<Flaky>,
    shared: Arc<dyn ObjectStore>,
    _dirs: [tempfile::TempDir; 3],
}

async fn trio() -> Trio {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = || {
        Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ))
    };
    let (fa, fb) = (flaky(), flaky());
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let start = |id: &'static str, store: Arc<dyn ObjectStore>, dir: &Path| {
        let dir = dir.to_owned();
        async move { node_with(id, &dir, &store, idle, "t", test_actor_wasm()).await }
    };
    let a = start("a", Arc::clone(&fa) as Arc<dyn ObjectStore>, dirs[0].path()).await;
    let b = start("b", Arc::clone(&fb) as Arc<dyn ObjectStore>, dirs[1].path()).await;
    let c = start("c", Arc::clone(&shared), dirs[2].path()).await;
    settle().await;
    Trio {
        a,
        b,
        c,
        fa,
        fb,
        shared,
        _dirs: dirs,
    }
}

/// Polls `node` until it serves `t/x` itself (the previous owner was cut
/// off, so its lease runs out).
async fn wait_owns_x(node: &Node, id: &str) {
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(node.addr, "/actor/t/x/durable").await;
        if r.node.as_deref() == Some(id) {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{id} never took x over (last: {} {:?})",
            r.status,
            r.node
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The late delete: a's delete of its own index entry lands late, after b took the
/// actor over and indexed an alarm for the same due time. `clear` or move:
/// how a leaves the alarm behind before handing over. b's entry must
/// survive, and once b is gone too, c (which never ran x) delivers it.
async fn late_delete_after_takeover(clear: bool) {
    let n = trio().await;
    let t = epoch_ms() + 8_000;
    let r = send(n.a.addr, "POST", &format!("/actor/t/x/alarm?at={t}"), "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    wait_indexed_at(&n.shared, t).await;

    // a's next change retires the entry at t: that DELETE is held.
    n.fa.hold_alarm_deletes.store(true, Ordering::SeqCst);
    let r = if clear {
        send(n.a.addr, "DELETE", "/actor/t/x/alarm", "").await
    } else {
        let u = epoch_ms() + 60_000;
        send(n.a.addr, "POST", &format!("/actor/t/x/alarm?at={u}"), "").await
    };
    assert_eq!(r.status, 200);
    n.fa.wait_held(1).await;

    // a is cut off; b takes x over and sets an alarm for the same time.
    n.fa.down.store(true, Ordering::SeqCst);
    wait_owns_x(&n.b, "b").await;
    let r = send(n.b.addr, "POST", &format!("/actor/t/x/alarm?at={t}"), "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("b")));
    // Index updates follow the response; the actor's next event runs once
    // they are done (a's entry at t is still there, its delete held, so
    // the listing alone would not tell).
    let r = send(n.b.addr, "GET", "/actor/t/x/alarm", "").await;
    assert_eq!(
        (r.node.as_deref(), r.body.trim()),
        (Some("b"), t.to_string().as_str())
    );
    wait_indexed_at(&n.shared, t).await;

    // a's old DELETE lands now; b's entry survives it.
    n.fa.release_held_deletes().await;
    assert_eq!(n.fa.applied.load(Ordering::SeqCst), 1, "the delete landed");
    assert!(
        indexed_at(&n.shared, t).await,
        "clear={clear}: the late delete removed b's entry: {:?}",
        index_entries_for_x(&n.shared).await
    );

    // b goes too, before t. c finds the alarm in the index and delivers
    // it. One read, after the fact: any event on c re-arms the alarm in
    // its timer, which would hide a missing entry.
    n.fb.down.store(true, Ordering::SeqCst);
    wait_delivered(&n.shared, &["x"]).await;
    let r = send(n.c.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!(r.node.as_deref(), Some("c"), "c took x over");
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "clear={clear}: the alarm fired on c"
    );
}

/// Waits, up to 15 s, until none of `names` (actors of class `t`) has an
/// index entry left: whichever node delivered their alarms has cleared
/// them. Reads only the bucket, so it cannot arm an alarm itself; the
/// caller then checks what ran (and fails there if nothing did).
async fn wait_delivered(store: &Arc<dyn ObjectStore>, names: &[&str]) {
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(15) {
        let mut left = false;
        for name in names {
            left |= !index_entries_for(store, name).await.is_empty();
        }
        if !left {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Polls until `t/<name>` has no index entry left, for at most `within`.
async fn wait_unindexed(store: &Arc<dyn ObjectStore>, name: &str, within: Duration) {
    let started = std::time::Instant::now();
    loop {
        let left = index_entries_for(store, name).await;
        if left.is_empty() {
            return;
        }
        assert!(started.elapsed() < within, "left in the index: {left:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The keys under `t/<name>`'s state in the bucket.
async fn actor_keys(store: &Arc<dyn ObjectStore>, name: &str) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    let mut keys: Vec<String> = store
        .list(Some(&object_store::path::Path::from(test_key(
            Family::History,
            &format!("t/{name}"),
        ))))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    keys.sort();
    keys
}

/// The snapshot and segment positions `(txid, kind)` in `t/<name>`'s prefix.
async fn history_of(store: &Arc<dyn ObjectStore>, name: &str) -> (Vec<u64>, Vec<u64>) {
    let (mut snapshots, mut segments) = (Vec::new(), Vec::new());
    for key in actor_keys(store, name).await {
        let file = key.rsplit('/').next().unwrap();
        let txid = u64::from_str_radix(&file[..16], 16).unwrap();
        if key.contains("/snapshot/") {
            snapshots.push(txid);
        } else if key.contains("/wal/") {
            segments.push(txid);
        }
    }
    (snapshots, segments)
}

/// Polls until `t/<name>`'s delete is recorded: its history is only the
/// empty database, a snapshot at the reset with the reset's segment. A
/// delete is answered before that (ADR 0028, section 1: `delete-self`'s
/// segment, reset and snapshot; after `delete-self-durable`, the snapshot
/// and the erase), and a copy of the bucket taken in between can list
/// segments the erase removes before they are read.
async fn wait_delete_recorded(store: &Arc<dyn ObjectStore>, name: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (snapshots, segments) = history_of(store, name).await;
        if snapshots.len() == 1 && segments == snapshots {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the delete of {name} is not recorded: {:?}",
            actor_keys(store, name).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A node of class `t` whose history retention is `retention` (ADR 0012).
async fn node_retaining(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    retention: Option<Duration>,
) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config| {
            if let (Some(r), Some(c)) = (retention, config.cluster.as_mut()) {
                c.history_retention = r;
            }
        },
    )
    .await
}

/// The highest generation `t/<name>`'s keys in `store` carry.
async fn highest_key_generation(store: &Arc<dyn ObjectStore>, name: &str) -> u64 {
    use futures_util::TryStreamExt;
    let prefix = object_store::path::Path::from(test_key(Family::History, &format!("t/{name}")));
    let metas: Vec<_> = store.list(Some(&prefix)).try_collect().await.unwrap();
    let keys: Vec<String> = metas
        .iter()
        .filter_map(|m| {
            m.location
                .as_ref()
                .strip_prefix(&format!("{}/", prefix.as_ref()))
                .map(str::to_owned)
        })
        .collect();
    assert!(!keys.is_empty(), "{name} has no keys");
    wasmkeep_cluster::replication::Listing::from_keys(keys.iter().map(String::as_str))
        .highest_generation()
}

/// This machine's clock, for the lease library.
struct WallClock;

impl wasmkeep_cluster::lease::Clock for WallClock {
    fn now_ms(&self) -> u64 {
        now_ms()
    }

    fn steady_ms(&self) -> u64 {
        wasmkeep_cluster::lease::steady_ms()
    }
}

#[path = "feed.rs"]
mod feed;

#[path = "s3.rs"]
mod s3;
