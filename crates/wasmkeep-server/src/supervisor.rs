//! The supervisor of a node process (ADR 0038, section 1): it owns the
//! process's listeners and its shutdown, and the [`NodeProcess`] its apps
//! share the transport through.
//!
//! One app ([`Supervisor::serve`]): its tombstone (ADR 0028) or a verdict
//! on its node id (another process writing it, its lease fenced or
//! released) ends the process as before: `serve` shuts down and returns
//! the reason, and the caller exits non-zero with it.
//!
//! Several apps ([`Supervisor::serve_apps`]): the public port routes by
//! hostname, the cluster port by the signed app; a verdict stops that app's
//! runtime alone, which is started again in place, through the same start
//! check, after a backoff of 1 s doubling to 60 s; a tombstone stops it for
//! good. The process ends only when it is stopped.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpSocket};

use crate::cluster::NodeProcess;
use crate::http::{App, ServeLimits};

/// The process's ports, bound by the caller ([`bind_port`]) and not yet
/// listening: the supervisor listens on them once it can answer, so a
/// starting process refuses connections as a stopped one does, and a
/// client or a balancer tries another node at once. A port in use still
/// fails at the bind, before anything starts.
#[derive(Debug)]
pub struct Listeners {
    /// Client HTTP and WebSockets.
    pub public: TcpSocket,
    /// Node-to-node calls over mutual TLS (ADR 0011), if the app has a
    /// cluster listener.
    pub cluster: Option<TcpSocket>,
    /// The metrics page, if asked for.
    pub metrics: Option<TcpSocket>,
    /// Names the metrics page answers to besides IP addresses and
    /// `localhost` (`--metrics-host`): scrapers that name the node by a
    /// dotted host name.
    pub metrics_hosts: Vec<String>,
}

/// The backlog `tokio::net::TcpListener::bind` passes on Linux and most
/// systems (the standard library's).
const BACKLOG: u32 = 128;

/// A socket bound to `addr`, not listening yet (for [`Listeners`]), with
/// `SO_REUSEADDR` set as `tokio::net::TcpListener::bind` sets it (not on
/// Windows): a restart right after a crash binds its port again. Fails if
/// another socket listens on `addr`; one only bound there (a process
/// started at the same moment) may not stop it, and the second to listen
/// then fails at its listen.
pub fn bind_port(addr: SocketAddr) -> std::io::Result<TcpSocket> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    Ok(socket)
}

/// Listens on a port bound by [`bind_port`], logging it as `what` (at
/// info level on target `wasmkeep`, the line tests and operators wait
/// for).
fn listen(socket: TcpSocket, what: Port) -> Result<TcpListener, crate::Error> {
    let addr = socket.local_addr()?;
    let listener = socket.listen(BACKLOG).map_err(|e| {
        crate::Error::Io(std::io::Error::new(
            e.kind(),
            format!("listening on {addr}: {e}"),
        ))
    })?;
    match what {
        Port::Public => tracing::info!(target: "wasmkeep", "listening on http://{addr}"),
        Port::Metrics => tracing::info!(target: "wasmkeep", "metrics on http://{addr}/metrics"),
        Port::Cluster => tracing::info!(
            target: "wasmkeep",
            "cluster listener on https://{addr} (mutual TLS, other nodes only)"
        ),
    }
    Ok(listener)
}

/// Which port [`listen`] opens.
#[derive(Clone, Copy)]
enum Port {
    Public,
    Metrics,
    Cluster,
}

/// One start of an app runtime: the app, and the tasks that belong to that
/// start (its deploy and secrets followers), aborted when it stops.
#[allow(missing_debug_implementations)]
pub struct Runtime {
    /// What serves the app.
    pub app: App,
    /// Ended with the runtime.
    pub tasks: Vec<tokio::task::JoinHandle<()>>,
}

/// Starts an app runtime: everything a new process would run for it, the
/// start check included (`ActorService::node_id_checked`). Called again for
/// each restart in place.
pub type BuildRuntime =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Runtime, String>> + Send>> + Send + Sync>;

/// One app of a process serving several (ADR 0038, section 4).
#[allow(missing_debug_implementations)]
pub struct AppSpec {
    /// `tenant/app`, as its hops name it (`x-wasmkeep-app`).
    pub name: String,
    /// The hostnames that reach it on the public port, normalized
    /// (lowercase, no port, no trailing dot).
    pub hostnames: Vec<String>,
    /// How to start it.
    pub build: BuildRuntime,
}

/// A node process's supervisor.
#[derive(Debug)]
pub struct Supervisor {
    process: Arc<NodeProcess>,
}

impl Default for Supervisor {
    fn default() -> Self {
        Self::new()
    }
}

/// Owns the metrics listener and ends it before a serving scope returns.
/// Dropping the scope also aborts it, including its connection tasks.
struct MetricsTask {
    stop: tokio::sync::oneshot::Sender<()>,
    tasks: tokio::task::JoinSet<()>,
}

impl MetricsTask {
    fn start(
        listener: Option<TcpListener>,
        metered: crate::http::Metered,
        hosts: Vec<String>,
    ) -> Self {
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let mut tasks = tokio::task::JoinSet::new();
        if let Some(listener) = listener {
            tasks.spawn(async move {
                let _ = crate::http::serve_metrics_of(listener, metered, Arc::from(hosts), async {
                    let _ = stopped.await;
                })
                .await;
            });
        }
        Self { stop, tasks }
    }

    async fn shutdown(mut self) {
        let _ = self.stop.send(());
        while self.tasks.join_next().await.is_some() {}
    }
}

impl Supervisor {
    /// A supervisor for a process serving no app yet.
    pub fn new() -> Self {
        Self {
            process: NodeProcess::new(),
        }
    }

    /// A supervisor for the process named `name` (`[process] id`): its
    /// certificate is named for it.
    pub fn named(name: &str) -> Self {
        Self {
            process: NodeProcess::named(name),
        }
    }

    /// The process its app's cluster joins ([`crate::ClusterConfig::process`]).
    pub fn process(&self) -> Arc<NodeProcess> {
        Arc::clone(&self.process)
    }

    /// Serves `app` on `listeners` until `stop()` resolves (`Ok(None)`),
    /// or until the app is deleted or its node id lost: then shuts down as
    /// for a stop and returns why (`Ok(Some(why))`). The public port listens
    /// once a node that follows its app has looked whether it was deleted
    /// ([`ServeLimits::start_together`] at most). `stop` is called once;
    /// the metrics listener ends with this serving scope.
    pub async fn serve<F>(
        &self,
        listeners: Listeners,
        app: App,
        stop: impl Fn() -> F,
        limits: ServeLimits,
    ) -> Result<Option<String>, crate::Error>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // As with several apps ([`Self::serve_apps`]): a connection is refused until
        // the first request for an actor can be served. At once for a node that
        // follows no app, or has no cluster.
        let (public, waits) = (listeners.public, app.actors.clone());
        let public = async move {
            if let Some(actors) = waits
                && tokio::time::timeout(limits.start_together, actors.app_looked_up())
                    .await
                    .is_err()
            {
                tracing::warn!(
                    "the bucket has not said yet whether the app was deleted; the public port \
                     listens, and answers 503 for its actors until it has"
                );
            }
            listen(public, Port::Public)
        };
        let metrics = listeners
            .metrics
            .map(|m| listen(m, Port::Metrics))
            .transpose()?;
        let cluster = listeners
            .cluster
            .map(|c| listen(c, Port::Cluster))
            .transpose()?;
        let metrics = MetricsTask::start(
            metrics,
            crate::http::Metered::One(app.actors.clone()),
            listeners.metrics_hosts,
        );
        // A second process found running with this node id (both started
        // at the same moment) stops this one too: it takes no more leases,
        // and shuts down like a stop, then returns the reason.
        let lost: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
        let actors = app.actors.clone();
        let lost_reason = Arc::clone(&lost);
        let stopped = stop();
        let shutdown = async move {
            let node_id_lost = async {
                match &actors {
                    Some(a) => a.node_id_lost().await,
                    None => std::future::pending().await,
                }
            };
            let app_deleted = async {
                match &actors {
                    Some(a) => a.app_deleted().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = app_deleted => {
                    let why = "the app was deleted (wasmkeep app delete): this node no longer serves it".to_owned();
                    tracing::error!("shutting down: {why}");
                    *lost_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(why);
                }
                () = stopped => tracing::info!("shutting down"),
                why = node_id_lost => {
                    tracing::error!("shutting down: {why}");
                    *lost_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(why);
                }
            }
        };
        let served = crate::http::serve_one(public, cluster, app, shutdown, limits).await;
        metrics.shutdown().await;
        served?;
        Ok(lost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take())
    }

    /// Serves several apps (`apps`) on `listeners` until `stop()` resolves:
    /// each app's runtime started with its [`AppSpec::build`], restarted in
    /// place after a verdict on its node id, stopped for good by its
    /// tombstone.
    pub async fn serve_apps<F>(
        &self,
        listeners: Listeners,
        apps: Vec<AppSpec>,
        stop: impl Fn() -> F,
        limits: ServeLimits,
    ) -> Result<(), crate::Error>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        use crate::http::apps::{AppTable, SlotState};
        let Listeners {
            public,
            cluster,
            metrics,
            metrics_hosts,
        } = listeners;
        if apps.len() > 1 {
            self.process.serve_several();
        }
        let table = Arc::new(AppTable::new(
            &apps
                .iter()
                .map(|a| (a.name.clone(), a.hostnames.clone()))
                .collect::<Vec<_>>(),
            limits.max_connections,
        ));
        let (stopping_tx, stopping) = tokio::sync::watch::channel(false);
        // The process's front reservations, shared between the apps' fronts
        // (ADR 0038, section 8): sized once the first front is known.
        let fronts: Arc<std::sync::OnceLock<Arc<crate::shares::Shares>>> = Arc::default();
        let front_members: Arc<std::sync::Mutex<Vec<crate::shares::Member>>> = Arc::default();
        // Until a port listens a connection to it is refused (it is bound), as by
        // a stopped process, rather than completed by the kernel and left unread:
        // a client or a balancer tries another node at once, which it does not for
        // a 503. So the public port waits for every app, each to have started or
        // to have failed once; for `start_together` after the first of them at
        // most, so that one that does not start keeps no other away. From then on
        // an app that is not started answers 503, as while its runtime is started
        // again.
        //
        // The cluster port listens with the first app that has started: a peer
        // that names another gets an answer it knows, and nodes that start
        // together wait for each other's.
        let mut runners = Vec::new();
        let mut started = Vec::new();
        let mut tried = tokio::task::JoinSet::new();
        for (spec, slot) in apps.into_iter().zip(table.slots.iter().cloned()) {
            let (first_tx, first_rx) = tokio::sync::oneshot::channel::<Option<App>>();
            let (up_tx, up_rx) = tokio::sync::oneshot::channel::<bool>();
            started.push(up_rx);
            tried.spawn(async move {
                let app = first_rx.await.ok().flatten();
                let _ = up_tx.send(app.is_some());
                if let Some(actors) = app.and_then(|app| app.actors) {
                    actors.app_looked_up().await;
                }
            });
            let index = runners.len();
            runners.push(tokio::spawn(run_app(
                spec,
                slot,
                Arc::clone(&table),
                index,
                limits.front_wall,
                limits.front_reservations,
                Arc::clone(&fronts),
                Arc::clone(&front_members),
                stopping.clone(),
                first_tx,
            )));
        }
        // Or once every first start was tried, if none is ready.
        let mut started: futures_util::stream::FuturesUnordered<_> = started.into_iter().collect();
        while let Some(ready) = futures_util::StreamExt::next(&mut started).await {
            if ready.unwrap_or(false) {
                break;
            }
        }
        let together = tokio::time::Instant::now() + limits.start_together;
        let names = Arc::clone(&table);
        let public = async move {
            let all = async { while tried.join_next().await.is_some() {} };
            if tokio::time::timeout_at(together, all).await.is_err() {
                tracing::warn!(
                    waited_for = %names.not_running().join(", "),
                    "an app has not started yet; the public port listens for the others, and \
                     answers 503 for it"
                );
            }
            listen(public, Port::Public)
        };
        let cluster = cluster.map(|c| listen(c, Port::Cluster)).transpose()?;
        // The metrics page as before: served once the first starts return.
        let metrics = metrics.map(|m| listen(m, Port::Metrics)).transpose()?;
        let cluster = match cluster {
            Some(listener) => {
                let tls = self.process.cluster_tls().ok_or_else(|| {
                    crate::Error::ClusterTls(
                        "no app of this process started with a cluster listener".into(),
                    )
                })?;
                Some(crate::http::ClusterPort {
                    listener,
                    tls: tls.server_config().map_err(crate::Error::ClusterTls)?,
                    pins: Arc::clone(tls.pins()),
                    handshake_timeout: crate::http::CLUSTER_HANDSHAKE_TIMEOUT,
                })
            }
            None => None,
        };
        let metrics = MetricsTask::start(
            metrics,
            crate::http::Metered::Table(Arc::clone(&table)),
            metrics_hosts,
        );
        let shutdown = stop();
        let stopping_on = async move {
            shutdown.await;
            // No runtime is started again from here on.
            let _ = stopping_tx.send(true);
        };
        let served = crate::http::serve_served(
            public,
            cluster,
            crate::http::Served::Table(Arc::clone(&table)),
            stopping_on,
            limits,
        )
        .await;
        metrics.shutdown().await;
        // A runtime stopping after a verdict finishes its stop; the rest
        // return at the stop. Bounded, then aborted.
        let all = futures_util::future::join_all(runners.iter_mut());
        if tokio::time::timeout(crate::http::SHUTDOWN_GRACE * 2, all)
            .await
            .is_err()
        {
            for r in &runners {
                r.abort();
            }
        }
        for slot in &table.slots {
            slot.set(SlotState::Starting);
        }
        served
    }
}

/// The wait before the next start after a verdict, given the current
/// `backoff` and how long the runtime `ran`: back to the first only after a
/// runtime that ran for the longest wait, so repeated verdicts back off.
fn next_wait(ran: std::time::Duration, backoff: std::time::Duration) -> std::time::Duration {
    if ran >= RESTART_MOST {
        RESTART_FIRST
    } else {
        backoff
    }
}

/// The first wait before starting a stopped runtime again, and the most.
const RESTART_FIRST: std::time::Duration = std::time::Duration::from_secs(1);
const RESTART_MOST: std::time::Duration = std::time::Duration::from_secs(60);

/// Runs one app of a process serving several (ADR 0038, section 3):
/// starts it, then waits for a verdict on its node id (it is stopped and
/// started again in place, after a backoff) or its tombstone (stopped for
/// good), until the process stops. `started` is sent once the first try ended:
/// the app, if it is served.
#[allow(clippy::too_many_arguments)] // one runner's state, passed once
async fn run_app(
    spec: AppSpec,
    slot: Arc<crate::http::apps::AppSlot>,
    table: Arc<crate::http::apps::AppTable>,
    index: usize,
    front_wall: std::time::Duration,
    front_reservations: Option<usize>,
    fronts: Arc<std::sync::OnceLock<Arc<crate::shares::Shares>>>,
    front_members: Arc<std::sync::Mutex<Vec<crate::shares::Member>>>,
    mut stopping: tokio::sync::watch::Receiver<bool>,
    started: tokio::sync::oneshot::Sender<Option<App>>,
) {
    use crate::http::apps::SlotState;
    let mut started = Some(started);
    let mut backoff = RESTART_FIRST;
    loop {
        if *stopping.borrow() {
            return;
        }
        let built = (spec.build)().await;
        if built.is_err() {
            // Before the ports listen: on the first page already.
            slot.start_failed();
            if let Some(s) = started.take() {
                let _ = s.send(None);
            }
        }
        let Runtime { mut app, tasks } = match built {
            Ok(r) => r,
            Err(why) => {
                tracing::error!(app = %slot.name, error = %why, retry_in_ms = backoff.as_millis() as u64, "the app's runtime did not start");
                slot.set(SlotState::Starting);
                tokio::select! {
                    () = tokio::time::sleep(backoff) => {}
                    _ = stopping.wait_for(|s| *s) => return,
                }
                backoff = (backoff * 2).min(RESTART_MOST);
                continue;
            }
        };
        let began = tokio::time::Instant::now();
        if let Some(front) = app.front.as_mut() {
            front.wall = front_wall;
            // Its app's share of the process's front reservations: the
            // first front's slots size them (every app's are the same).
            let shares = fronts.get_or_init(|| {
                Arc::new(crate::shares::Shares::new(
                    front_reservations.unwrap_or_else(|| front.max_requests()) as u64,
                ))
            });
            if !front
                .share
                .as_ref()
                .is_some_and(|(s, _)| Arc::ptr_eq(s, shares))
            {
                let mut members = front_members.lock().unwrap_or_else(|p| p.into_inner());
                if !members.iter().any(|m| m.app() == slot.name) {
                    members.push(shares.join(&slot.name));
                }
                front.share = Some((Arc::clone(shares), Arc::from(slot.name.as_str())));
            }
        }
        let Some(actors) = app.actors.clone() else {
            slot.set(SlotState::Running(app.clone()));
            if let Some(s) = started.take() {
                let _ = s.send(Some(app));
            }
            let _ = stopping.wait_for(|s| *s).await;
            return;
        };
        slot.set(SlotState::Running(app.clone()));
        if let Some(s) = started.take() {
            let _ = s.send(Some(app));
        }
        tracing::info!(app = %slot.name, "the app's runtime started");
        let deleted = tokio::select! {
            () = actors.app_deleted() => true,
            why = actors.node_id_lost() => {
                tracing::error!(app = %slot.name, "stopping the app's runtime: {why}");
                false
            }
            _ = stopping.wait_for(|s| *s) => {
                for t in tasks {
                    t.abort();
                }
                return;
            }
        };
        // This runtime alone stops; the process's other apps go on.
        slot.set(if deleted {
            SlotState::Deleted
        } else {
            SlotState::Starting
        });
        for t in tasks {
            t.abort();
        }
        // Not cut by a stop of the process: this runtime's stop completes.
        // Every actor of this runtime ends, its resources closed, before the
        // node id may start again over the same data directory: none of
        // them writes beside the next runtime's. Its node id then leaves
        // the process, whoever still holds the stopped service: the next
        // start may take it.
        {
            use tracing::Instrument as _;
            actors
                .stop_in_place()
                .instrument(tracing::info_span!("stop", app = %slot.name))
                .await;
        }
        drop(actors);
        if deleted {
            tracing::error!(app = %slot.name, "the app was deleted (wasmkeep app delete): this process no longer serves it");
            // Its shares go back to the other apps.
            table.release_app(index);
            front_members
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|m| m.app() != slot.name);
            return;
        }
        backoff = next_wait(began.elapsed(), backoff);
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = stopping.wait_for(|s| *s) => return,
        }
        backoff = (backoff * 2).min(RESTART_MOST);
    }
}

/// The live nodes on the bucket `prefix` that do not announce `multi-app`
/// (ADR 0038, section 10): a process listing a second app refuses to start
/// while any is found.
pub async fn nodes_without_multi_app(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> Result<Vec<String>, String> {
    // The one helper every writer asks (ADR 0043, section 2), over every
    // app's live nodes: the process serves several.
    Ok(crate::apps::Readers::read_prefix(store, prefix)
        .await
        .map_err(|e| match e {
            crate::apps::DeployError::Bucket(e) => e,
            e => e.to_string(),
        })?
        .without_on_prefix(&["multi-app"]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn metrics_end_with_single_and_multi_app_serving_scopes() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        for multi in [false, true] {
            let public = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
            let metrics = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
            let address = metrics.local_addr().unwrap();
            let listeners = Listeners {
                public,
                metrics: Some(metrics),
                cluster: None,
                metrics_hosts: vec![],
            };
            let stop = Arc::new(tokio::sync::Notify::new());
            let stopped = Arc::clone(&stop);
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let called = Arc::clone(&calls);
            let task = tokio::spawn(async move {
                let shutdown = || {
                    called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let stopped = Arc::clone(&stopped);
                    async move { stopped.notified().await }
                };
                let supervisor = Supervisor::new();
                if multi {
                    supervisor
                        .serve_apps(listeners, vec![], shutdown, ServeLimits::default())
                        .await
                } else {
                    supervisor
                        .serve(
                            listeners,
                            App {
                                front: None,
                                actors: None,
                            },
                            shutdown,
                            ServeLimits::default(),
                        )
                        .await
                        .map(|_| ())
                }
            });
            let mut scraper = connected(address).await;
            scraper
                .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), scraper.read_exact(&mut [0]))
                .await
                .unwrap()
                .unwrap();
            stop.notify_one();
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            tokio::time::timeout(Duration::from_secs(5), scraper.read_to_end(&mut Vec::new()))
                .await
                .unwrap()
                .unwrap();
            TcpListener::bind(address).await.unwrap();
        }
    }

    /// A connection to `addr` once it listens (refused until then).
    /// A port bound but not yet listening: Linux refuses a connection to it at
    /// once; macOS lets the connection attempt wait instead (no reply to the
    /// SYN). Either way nothing is accepted, which is what the start order
    /// promises; only Linux is held to the refusal.
    async fn not_served_yet(addr: std::net::SocketAddr) {
        match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::net::TcpStream::connect(addr),
        )
        .await
        {
            Ok(Err(e)) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionRefused, "{addr}"),
            Ok(Ok(_)) => panic!("{addr}: accepted before the first starts returned"),
            Err(_) if cfg!(target_os = "linux") => panic!("{addr}: held, not refused"),
            Err(_) => {}
        }
    }

    async fn connected(addr: SocketAddr) -> tokio::net::TcpStream {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(s) = tokio::net::TcpStream::connect(addr).await {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    /// A process serving several apps refuses connections on its public
    /// and metrics ports while its apps' first starts run, as a stopped
    /// one does (a client tries another node at once), and takes them once
    /// they have returned.
    #[tokio::test]
    async fn serve_apps_refuses_connections_until_the_first_starts_return() {
        let public = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
        let metrics = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
        let addrs = [public.local_addr().unwrap(), metrics.local_addr().unwrap()];
        let listeners = Listeners {
            public,
            metrics: Some(metrics),
            cluster: None,
            metrics_hosts: vec![],
        };
        let (open, held) = tokio::sync::watch::channel(false);
        let build: BuildRuntime = Arc::new(move || {
            let mut held = held.clone();
            Box::pin(async move {
                let _ = held.wait_for(|open| *open).await;
                Ok(Runtime {
                    app: App {
                        front: None,
                        actors: None,
                    },
                    tasks: vec![],
                })
            })
        });
        let apps = vec![AppSpec {
            name: "acme/shop".to_owned(),
            hostnames: vec!["shop.test".to_owned()],
            build,
        }];
        let stop = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::clone(&stop);
        let task = tokio::spawn(async move {
            Supervisor::new()
                .serve_apps(
                    listeners,
                    apps,
                    move || {
                        let stopped = Arc::clone(&stopped);
                        async move { stopped.notified().await }
                    },
                    ServeLimits::default(),
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        for addr in addrs {
            not_served_yet(addr).await;
        }
        open.send(true).unwrap();
        for addr in addrs {
            connected(addr).await;
        }
        stop.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    /// The metrics page has every app of the process from its first scrape,
    /// one whose start failed too: down, with its failed starts counted and
    /// not why, then up once a later try starts it.
    #[tokio::test]
    async fn the_metrics_page_shows_an_app_that_does_not_start() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let public = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
        let metrics = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
        let address = metrics.local_addr().unwrap();
        let listeners = Listeners {
            public,
            metrics: Some(metrics),
            cluster: None,
            metrics_hosts: vec![],
        };
        let fixed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let spec = |name: &str, starts: Arc<std::sync::atomic::AtomicBool>| AppSpec {
            name: name.to_owned(),
            // None: nothing but the page can say it is down.
            hostnames: vec![],
            build: Arc::new(move || {
                let starts = starts.load(std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    if !starts {
                        return Err("zq-reason".to_owned());
                    }
                    Ok(Runtime {
                        app: App {
                            front: None,
                            actors: None,
                        },
                        tasks: vec![],
                    })
                })
            }),
        };
        let apps = vec![
            spec("acme/shop", Arc::clone(&fixed)),
            spec(
                "acme/blog",
                Arc::new(std::sync::atomic::AtomicBool::new(true)),
            ),
        ];
        let stop = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::clone(&stop);
        let task = tokio::spawn(async move {
            Supervisor::new()
                .serve_apps(
                    listeners,
                    apps,
                    move || {
                        let stopped = Arc::clone(&stopped);
                        async move { stopped.notified().await }
                    },
                    ServeLimits::default(),
                )
                .await
        });
        let scrape = async || {
            let mut s = connected(address).await;
            s.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut page = String::new();
            s.read_to_string(&mut page).await.unwrap();
            page
        };
        let has = |page: &str, series: &str, app: &str, value: u32| {
            page.contains(&format!(
                "\n{series}{{tenant=\"acme\",app=\"{app}\"}} {value}\n"
            ))
        };
        let page = scrape().await;
        for (series, app, value) in [
            ("wasmkeep_app_up", "shop", 0),
            ("wasmkeep_app_start_failures_total", "shop", 1),
            ("wasmkeep_app_up", "blog", 1),
            ("wasmkeep_app_start_failures_total", "blog", 0),
        ] {
            assert!(
                has(&page, series, app, value),
                "{series} {app} {value}: {page}"
            );
        }
        assert!(!page.contains("zq-reason"), "{page}");

        fixed.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(10), async {
            while !has(&scrape().await, "wasmkeep_app_up", "shop", 1) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        stop.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_port_another_socket_listens_on_fails_at_the_bind() {
        let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
        bind_port(taken.local_addr().unwrap()).unwrap_err();
    }

    /// Two sockets bound to one port, neither listening yet (two processes
    /// started together): the bind may pass for both, the second listen
    /// fails, with the address.
    #[tokio::test]
    async fn a_second_listen_on_one_port_fails() {
        let first = bind_port(([127, 0, 0, 1], 0).into()).unwrap();
        let addr = first.local_addr().unwrap();
        let Ok(second) = bind_port(addr) else {
            return;
        };
        let _listening = listen(first, Port::Public).unwrap();
        let e = listen(second, Port::Public).unwrap_err();
        assert!(format!("{:?}", e).contains(&addr.to_string()), "{e:?}");
    }

    #[tokio::test]
    async fn dropping_a_metrics_scope_aborts_its_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let metrics = MetricsTask::start(Some(listener), crate::http::Metered::One(None), vec![]);
        // Closing the scope also works before its listener task is polled.
        drop(metrics);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(listener) = TcpListener::bind(address).await {
                    break listener;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn repeated_verdicts_back_off_and_a_long_run_starts_over() {
        assert_eq!(
            next_wait(Duration::from_secs(1), RESTART_FIRST * 4),
            RESTART_FIRST * 4
        );
        assert_eq!(
            next_wait(Duration::from_secs(5), RESTART_FIRST),
            RESTART_FIRST
        );
        assert_eq!(next_wait(RESTART_MOST, RESTART_FIRST * 8), RESTART_FIRST);
    }
}
