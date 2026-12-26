//! The single operations of an actor on a small cluster, and what each asks
//! of the bucket. Shared via `#[path]` by the request ledger
//! (`tests/request_ledger.rs`), which counts, and by the bench of the same
//! operations behind a delay (`benches/operations.rs`), which times.
//!
//! Two nodes in this process share an in-memory bucket, each through a
//! [`Watched`] store that records every request it sends. A request is the
//! operation's own if the node sent it inside the operation's trace (the
//! client marks its request with a `traceparent`, which follows it from node
//! to node, ADR 0044), or if its key is the actor's (what runs after the
//! answer, or for no request: an upload, a release). Everything else is the
//! background: heartbeats, listings, node leases.
//!
//! Requests that wait for each other are told from requests sent together
//! by turns ([`Pace::Turns`]): each of the operation's own requests is held
//! until none has arrived for [`QUIET`], then all those held go at once. One
//! more turn is one more request the operation waited for after the others.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result,
};
use opentelemetry::trace::TraceId;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, Span, SpanData, SpanProcessor};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{
    ActorConfig, ActorService, ClusterConfig, LeaseConfig, bucket_family_for_tests,
};

#[path = "guests.rs"]
mod guests;

/// How long no request of the operation's own must have arrived before the
/// ones held go: far longer than it takes to send the requests of one turn.
const QUIET: Duration = Duration::from_millis(60);

/// How long the operation must have sent nothing for it to be over, what
/// follows its answer included.
const OVER: Duration = Duration::from_millis(600);

/// When the bucket answers.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Pace {
    /// The operation's own requests by turns, the others at once.
    Turns,
    /// Every request after a fixed delay.
    Delay(Duration),
}

/// One request a node sent.
#[derive(Debug, Clone)]
struct Sent {
    node: &'static str,
    operation: &'static str,
    key: String,
    own: bool,
    /// The turn it went in ([`Pace::Turns`]), 0 for the background.
    turn: u32,
    started: Instant,
    ended: Option<Instant>,
}

/// The operation being observed.
#[derive(Debug)]
struct Current {
    trace: TraceId,
    /// `/<class>/<name>`, as every key of an actor holds it but those of
    /// the alarm index.
    actor: String,
    /// `/<class>.t/<name as hex>`, as those do.
    alarms: String,
    /// `/deletes/<class>/<name as hex>`, the requests to delete it, and
    /// `/restores/...`, those to restore it.
    requests: [String; 2],
}

#[derive(Debug)]
struct Log {
    pace: Pace,
    sent: Mutex<Vec<Sent>>,
    current: Mutex<Option<Current>>,
    /// When the last of the operation's own requests arrived.
    arrived: Mutex<Instant>,
    /// The last turn let go.
    turn: watch::Sender<u32>,
    /// [`QUIET`], or longer for a bucket slow to answer ([`slow`]).
    quiet: Mutex<Duration>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Log {
    /// Records a request sent now, until what this returns is dropped: its
    /// answer, or whoever sent it no longer waiting (the read
    /// of a cold address's record is given up after a while).
    fn start(self: &Arc<Self>, node: &'static str, operation: &'static str, key: &str) -> InFlight {
        let traced = TRACED.take();
        let own = lock(&self.current).as_ref().is_some_and(|c| {
            traced == Some(c.trace)
                || of_actor(key, &c.actor)
                || of_actor(key, &c.alarms)
                || c.requests.iter().any(|folder| of_actor(key, folder))
        });
        let turn = if own && matches!(self.pace, Pace::Turns) {
            let mut arrived = lock(&self.arrived);
            *arrived = Instant::now();
            *self.turn.borrow() + 1
        } else {
            0
        };
        let sent = Sent {
            node,
            operation,
            key: key.to_owned(),
            own,
            turn,
            started: Instant::now(),
            ended: None,
        };
        lock(&self.sent).push(sent.clone());
        InFlight {
            sent,
            log: Arc::clone(self),
        }
    }

    /// Holds the request as the pace says.
    async fn hold(&self, sent: &Sent) {
        match self.pace {
            Pace::Delay(delay) if delay.is_zero() => {}
            Pace::Delay(delay) => tokio::time::sleep(delay).await,
            Pace::Turns if sent.own => {
                let mut gone = self.turn.subscribe();
                loop {
                    let quiet = *lock(&self.quiet);
                    let due = *lock(&self.arrived) + quiet;
                    tokio::select! {
                        _ = gone.wait_for(|turn| *turn >= sent.turn) => return,
                        () = tokio::time::sleep_until(due.into()) => {
                            // Under the lock: a request arriving now joins
                            // this turn before it goes, or the next one.
                            let arrived = lock(&self.arrived);
                            if *arrived + quiet <= Instant::now() {
                                self.turn.send_if_modified(|turn| {
                                    let goes = *turn < sent.turn;
                                    *turn = (*turn).max(sent.turn);
                                    goes
                                });
                            }
                        }
                    }
                }
            }
            Pace::Turns => {}
        }
    }

    fn end(&self, ended: &Sent) {
        if let Some(sent) = lock(&self.sent)
            .iter_mut()
            .find(|s| s.started == ended.started && s.key == ended.key && s.ended.is_none())
        {
            sent.ended = Some(Instant::now());
        }
    }

    /// Waits until the operation, answered at `answered`, sends nothing more.
    async fn over(&self, answered: Instant) {
        loop {
            let last = lock(&self.sent)
                .iter()
                .filter(|s| s.own)
                .map(|s| s.ended.unwrap_or_else(Instant::now))
                .fold(answered, Instant::max);
            let left = OVER.saturating_sub(last.elapsed());
            if left.is_zero() {
                return;
            }
            tokio::time::sleep(left).await;
        }
    }
}

/// A request until its end.
struct InFlight {
    sent: Sent,
    log: Arc<Log>,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.log.end(&self.sent);
    }
}

/// Whether `key` is one of the actor's: its record, its history, its ended
/// index entry.
fn of_actor(key: &str, actor: &str) -> bool {
    key.match_indices(actor).any(|(at, _)| {
        let rest = &key[at + actor.len()..];
        rest.is_empty() || rest.starts_with('/')
    })
}

thread_local! {
    /// The trace of the `bucket` span the server just started on this
    /// thread: inside a sampled trace it starts one, then calls the store
    /// below in the same poll, which takes it.
    static TRACED: std::cell::Cell<Option<TraceId>> = const { std::cell::Cell::new(None) };
}

/// Tells the store below which trace a request belongs to; exports nothing.
#[derive(Debug)]
struct Marks;

impl SpanProcessor for Marks {
    fn on_start(&self, span: &mut Span, _: &opentelemetry::Context) {
        if let Some(data) = span.exported_data()
            && data.name == "bucket"
        {
            TRACED.set(Some(data.span_context.trace_id()));
        }
    }
    /// A DELETE's span begins only once it is answered: nothing took its
    /// mark, which the next request on this thread must not.
    fn on_end(&self, span: SpanData) {
        if span.name == "bucket" {
            TRACED.set(None);
        }
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }
}

/// The bucket as one node sees it: every request recorded, and held as the
/// pace says. `down`: the node died, and nothing of it arrives any more.
#[derive(Debug, Clone)]
struct Watched {
    inner: Arc<dyn ObjectStore>,
    node: &'static str,
    log: Arc<Log>,
    down: Arc<AtomicBool>,
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Watched({})", self.inner)
    }
}

impl Watched {
    async fn pass<T>(
        &self,
        operation: &'static str,
        key: &Path,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.alive()?;
        let flight = self.log.start(self.node, operation, key.as_ref());
        self.log.hold(&flight.sent).await;
        self.alive()?;
        request.await
    }

    fn alive(&self) -> Result<()> {
        if self.down.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "the node is dead".into(),
            });
        }
        Ok(())
    }

    fn listing(
        &self,
        prefix: Option<&Path>,
        offset: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let this = self.clone();
        let (prefix, offset) = (prefix.cloned(), offset.cloned());
        let key = prefix.as_ref().map_or("", AsRef::as_ref);
        let flight = self.log.start(self.node, "LIST", key);
        futures_util::stream::once(async move {
            this.log.hold(&flight.sent).await;
            drop(flight);
            match (this.alive(), offset) {
                (Err(e), _) => futures_util::stream::iter([Err(e)]).boxed(),
                (Ok(()), None) => this.inner.list(prefix.as_ref()),
                (Ok(()), Some(after)) => this.inner.list_with_offset(prefix.as_ref(), &after),
            }
        })
        .flatten()
        .boxed()
    }
}

#[async_trait::async_trait]
impl ObjectStore for Watched {
    async fn put_opts(&self, to: &Path, body: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.pass("PUT", to, self.inner.put_opts(to, body, opts))
            .await
    }

    async fn put_multipart_opts(
        &self,
        to: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.pass("MULTIPART", to, self.inner.put_multipart_opts(to, opts))
            .await
    }

    async fn get_opts(&self, from: &Path, opts: GetOptions) -> Result<GetResult> {
        let operation = if opts.head { "HEAD" } else { "GET" };
        self.pass(operation, from, self.inner.get_opts(from, opts))
            .await
    }

    async fn get_ranges(&self, from: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.pass("GET", from, self.inner.get_ranges(from, ranges))
            .await
    }

    /// Each object is counted, as the server's own metric counts them; a
    /// batch is held once, as it is one request.
    fn delete_stream(
        &self,
        keys: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        futures_util::stream::once(async move {
            let keys: Vec<Result<Path>> = keys.collect().await;
            let flights: Vec<InFlight> = keys
                .iter()
                .flatten()
                .map(|key| this.log.start(this.node, "DELETE", key.as_ref()))
                .collect();
            futures_util::future::join_all(flights.iter().map(|f| this.log.hold(&f.sent))).await;
            drop(flights);
            match this.alive() {
                Ok(()) => this
                    .inner
                    .delete_stream(futures_util::stream::iter(keys).boxed()),
                Err(e) => futures_util::stream::iter([Err(e)]).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.listing(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.listing(prefix, Some(offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let key = prefix.cloned().unwrap_or_default();
        self.pass("LIST", &key, self.inner.list_with_delimiter(prefix))
            .await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.pass("COPY", from, self.inner.copy_opts(from, to, options))
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.pass("RENAME", from, self.inner.rename_opts(from, to, options))
            .await
    }
}

/// How often each request was sent (`GET owners`: a read of an ownership
/// record), sorted.
pub(crate) type Counts = std::collections::BTreeMap<String, usize>;

/// What one operation asked of the bucket, and how long it took.
#[derive(Debug, Clone)]
pub(crate) struct Observed {
    pub(crate) operation: &'static str,
    /// How many of its requests it waited for one after the other
    /// ([`Pace::Turns`] only).
    pub(crate) in_sequence: u32,
    /// Its own requests, answered before it was.
    pub(crate) waited: Counts,
    /// Its own requests after its answer: its caller waits for none.
    pub(crate) after: Counts,
    /// Everything else the nodes sent meanwhile.
    pub(crate) background: Counts,
    /// From the request to its whole answer; for an operation nobody asked
    /// for (an actor going to sleep), from its first request to the end of
    /// its last.
    pub(crate) took: Duration,
}

fn counts<'a>(sent: impl Iterator<Item = &'a Sent>) -> Counts {
    let mut counts = Counts::new();
    for s in sent {
        let request = format!("{} {}", s.operation, bucket_family_for_tests(&s.key));
        *counts.entry(request).or_default() += 1;
    }
    counts
}

/// How the nodes of a [`Bed`] run.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    pub(crate) pace: Pace,
    pub(crate) idle: Duration,
    pub(crate) lease: LeaseConfig,
    pub(crate) heartbeat: Duration,
    /// Whether a wake may put an actor on the node with more room (ADR 0041).
    pub(crate) placement: bool,
}

struct Node {
    id: &'static str,
    addr: std::net::SocketAddr,
    service: ActorService,
    /// Dropped to stop it.
    stop: Mutex<Option<oneshot::Sender<()>>>,
    down: Arc<AtomicBool>,
}

/// Two nodes, `a` and `b`, on one bucket.
pub(crate) struct Bed {
    a: Node,
    b: Node,
    store: Arc<dyn ObjectStore>,
    log: Arc<Log>,
    _dirs: [tempfile::TempDir; 2],
}

/// Classes of the test actor: `t` acknowledges as `strict` does, `m` is
/// `batched` (ADR 0034). `chat` is the example room.
const STRICT: &str = "t";
const BATCHED: &str = "m";
const ROOM: &str = "chat";

impl Bed {
    /// Starts both nodes and waits until each has seen the other.
    pub(crate) async fn start(settings: Settings) -> Self {
        Self::start_on(Arc::new(InMemory::new()), settings).await
    }

    /// [`Self::start`] on a bucket that holds something already.
    async fn start_on(store: Arc<dyn ObjectStore>, settings: Settings) -> Self {
        static TRACING: std::sync::Once = std::sync::Once::new();
        // Only what carries this client's `traceparent` is sampled.
        TRACING.call_once(|| {
            let provider = SdkTracerProvider::builder()
                .with_span_processor(Marks)
                .build();
            // Dropping its guard would end the tracing.
            std::mem::forget(wasmkeep_server::traces::install(provider, 0.0, true).unwrap());
        });
        let log = Arc::new(Log {
            pace: settings.pace,
            sent: Mutex::default(),
            current: Mutex::default(),
            arrived: Mutex::new(Instant::now()),
            turn: watch::Sender::new(0),
            quiet: Mutex::new(QUIET),
        });
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let (a, b) = tokio::join!(
            node("a", dirs[0].path(), &store, &log, settings),
            node("b", dirs[1].path(), &store, &log, settings),
        );
        until("each node sees the other", async || {
            a.service.peer_seen_for_tests("b").is_some()
                && b.service.peer_seen_for_tests("a").is_some()
        })
        .await;
        Self {
            a,
            b,
            store,
            log,
            _dirs: dirs,
        }
    }

    /// Runs `operation` of `class/name` and observes it to its end.
    async fn observe<T>(
        &self,
        operation: &'static str,
        (class, name): (&str, &str),
        run: impl AsyncFnOnce(TraceId) -> T,
    ) -> (Observed, T) {
        static TRACES: AtomicUsize = AtomicUsize::new(1);
        let n = TRACES.fetch_add(1, Ordering::Relaxed) as u128;
        let trace = TraceId::from(0x1ed9_e700_0000_0000_u128 + n);
        lock(&self.log.sent).clear();
        self.log.turn.send_replace(0);
        *lock(&self.log.current) = Some(Current {
            trace,
            actor: format!("/{class}/{name}"),
            alarms: format!(
                "/{class}.t/{}",
                wasmkeep_cluster::alarm_index::encode_name(name)
            ),
            requests: ["deletes", "restores"].map(|of| {
                let name = wasmkeep_cluster::alarm_index::encode_name(name);
                format!("/{of}/{class}/{name}")
            }),
        });
        let started = Instant::now();
        let answer = run(trace).await;
        let answered = Instant::now();
        let turns = *self.log.turn.borrow();
        self.log.over(answered).await;
        *lock(&self.log.current) = None;
        let sent = std::mem::take(&mut *lock(&self.log.sent));
        let waited = |s: &Sent| match self.log.pace {
            Pace::Turns => s.turn <= turns,
            Pace::Delay(_) => s.ended.is_some_and(|ended| ended <= answered),
        };
        let own = || sent.iter().filter(|s| s.own);
        // Which request is which, for whoever reads a failure.
        for s in own() {
            let when = if waited(s) { "" } else { ", after the answer" };
            eprintln!(
                "{operation}: {} {} {} (turn {}{when})",
                s.node, s.operation, s.key, s.turn
            );
        }
        let observed = Observed {
            operation,
            in_sequence: turns,
            waited: counts(own().filter(|s| waited(s))),
            after: counts(own().filter(|s| !waited(s))),
            background: counts(sent.iter().filter(|s| !s.own)),
            took: answered - started,
        };
        (observed, answer)
    }

    /// `method path` of an actor, sent to `node`, which `by` answers.
    async fn request(
        &self,
        operation: &'static str,
        (node, by): (&Node, &Node),
        actor: (&str, &str),
        (method, path): (&str, &str),
    ) -> Observed {
        let run = async |trace| send(node, actor, method, path, Some(trace)).await;
        let (observed, by_whom) = self.observe(operation, actor, run).await;
        assert_eq!(by_whom, by.id, "{operation}: answered by another node");
        observed
    }

    /// The node the actor's record names, `None` once released.
    async fn holder(&self, (class, name): (&str, &str)) -> Option<String> {
        let key = StateRoot::new("", "default", "default")
            .bucket_key(Family::Owners, &format!("{class}/{name}"));
        let body = self.store.get(&Path::from(key)).await.unwrap();
        let body = body.bytes().await.unwrap();
        let record = OwnerRecord::decode(&body).expect("an ownership record");
        record.holder.map(|(node, _)| node)
    }

    /// Waits until every actor sleeps, and what they sent for it is over.
    async fn all_asleep(&self) {
        until("every actor sleeps", async || {
            self.a.service.resident() + self.b.service.resident() == 0
        })
        .await;
        tokio::time::sleep(OVER).await;
    }

    /// Observes an actor going to sleep, its idle timeout running and no
    /// other awake: until its record names nobody (`released`), or its node
    /// still.
    async fn sleeps(
        &self,
        operation: &'static str,
        actor: (&str, &str),
        released: bool,
    ) -> Observed {
        let run = async |_| {
            until("the actor sleeps", async || {
                self.a.service.resident() + self.b.service.resident() == 0
                    && self.holder(actor).await.is_none() == released
            })
            .await;
            // Nobody waits for an answer: its end is its last request's.
            self.log.over(Instant::now()).await;
            let sent = lock(&self.log.sent);
            let own = || sent.iter().filter(|s| s.own);
            let first = own().map(|s| s.started).min();
            first.zip(own().filter_map(|s| s.ended).max())
        };
        let (mut observed, span) = self.observe(operation, actor, run).await;
        observed.took = span.map_or(Duration::ZERO, |(from, to)| to - from);
        observed
    }

    /// Node a dies: nothing more of it reaches the bucket and nothing
    /// answers in its place, so its lease runs out as a killed process's
    /// does. Returns once b has fenced it.
    async fn kill_a(&self) {
        self.a.down.store(true, Ordering::SeqCst);
        lock(&self.a.stop).take();
        until("a stopped listening", async || {
            TcpStream::connect(self.a.addr).await.is_err()
        })
        .await;
        until("b fenced a", async || {
            let body = self.store.get(&Path::from("nodes/a")).await.unwrap();
            let body = body.bytes().await.unwrap();
            let body = String::from_utf8_lossy(&body);
            let state = body.lines().nth(1);
            state.is_some_and(|state| state.starts_with("fenced"))
        })
        .await;
    }
}

async fn node(
    id: &'static str,
    data: &std::path::Path,
    store: &Arc<dyn ObjectStore>,
    log: &Arc<Log>,
    settings: Settings,
) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        // Room enough that placement (ADR 0041), on as by default, keeps
        // every actor where it was asked for.
        max_instances: 128,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let test_actor = guests::build_guest("tests/guests/test-actor", "test_actor");
    let chat = guests::build_guest("../../examples/chat-room", "chat_room");
    let compiled = guests::compile(&runtime, &test_actor);
    let room = guests::compile(&runtime, &chat);
    let classes = vec![
        (STRICT.to_owned(), compiled.clone(), test_actor.clone()),
        (BATCHED.to_owned(), compiled, test_actor),
        (ROOM.to_owned(), room, chat),
    ];
    let down = Arc::new(AtomicBool::new(false));
    let watched = Watched {
        inner: Arc::clone(store),
        node: id,
        log: Arc::clone(log),
        down: Arc::clone(&down),
    };
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = settings.idle;
    config.batched.insert(BATCHED.to_owned());
    let mut cluster =
        ClusterConfig::over_one_client(id, format!("http://{addr}"), Arc::new(watched));
    cluster.lease = settings.lease;
    cluster.heartbeat = settings.heartbeat;
    cluster.placement = settings.placement;
    // An actor restore starts without the wait after a node's start.
    cluster.incarnations_settle = Some(Duration::ZERO);
    config.cluster = Some(cluster);
    let service = ActorService::new(runtime, config, classes).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));
    service.node_id_checked().await.unwrap();
    Node {
        id,
        addr,
        service,
        stop: Mutex::new(Some(stop)),
        down,
    }
}

/// Waits (a minute at most) until `cond` holds.
async fn until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !cond().await {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Sends one request of an actor to `node`, in trace `trace`, and reads its
/// whole answer, a 200: the node that answered.
async fn send(
    node: &Node,
    (class, name): (&str, &str),
    method: &str,
    path: &str,
    trace: Option<TraceId>,
) -> String {
    let trace = trace.map_or_else(String::new, |id| {
        format!("traceparent: 00-{id}-00000000000000c1-01\r\n")
    });
    let request = format!(
        "{method} /actor/{class}/{name}{path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n{trace}Connection: close\r\n\r\n"
    );
    let mut stream = TcpStream::connect(node.addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(60), stream.read_to_string(&mut reply))
        .await
        .unwrap_or_else(|_| panic!("{method} {path}: no whole answer in a minute"))
        .unwrap();
    assert!(
        reply.starts_with("HTTP/1.1 200"),
        "{method} {path}: {reply}"
    );
    let by = reply.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case("x-wasmkeep-node")
            .then(|| value.trim().to_owned())
    });
    by.unwrap_or_else(|| panic!("{method} {path}: no node named: {reply}"))
}

const READ: (&str, &str) = ("GET", "/plain");
const WRITE: (&str, &str) = ("POST", "/plain");
const WRITE_DURABLY: (&str, &str) = ("POST", "/durable");

/// The operation [`first`] runs.
pub(crate) const FIRST: &str = "create, the first actor of an app";

/// The first actor of the app, on node a, then one on b: what a node reads
/// once, or the app once, is in the first and in no other operation. To be
/// run on a new bed before anything else.
pub(crate) async fn first(bed: &Bed) -> Observed {
    let (a, b) = (&bed.a, &bed.b);
    let seen = bed.request(FIRST, (a, a), (STRICT, "first"), READ).await;
    send(b, (STRICT, "second"), READ.0, READ.1, None).await;
    tokio::time::sleep(OVER).await;
    seen
}

/// The operations [`awake`] runs.
pub(crate) const AWAKE: [&str; 8] = [
    "create",
    "read, resident",
    "read, forwarded, 2 s after the last",
    "read, forwarded, under 1 s after the last",
    "read, forwarded, one every 0.7 s",
    "write, strict, plain",
    "write, strict, durable",
    "write, batched, plain",
];

/// An actor in use: `name`, new, on node a of a bed whose actors stay
/// awake. A plain write answers once it is committed on the node; a durable
/// one once the bucket has it.
pub(crate) async fn awake(bed: &Bed, name: &str) -> Vec<Observed> {
    let (a, b) = (&bed.a, &bed.b);
    let actor = (STRICT, name);
    let mut seen = vec![
        bed.request(AWAKE[0], (a, a), actor, READ).await,
        bed.request(AWAKE[1], (a, a), actor, READ).await,
    ];
    // How long before the observed read another went the same way.
    let forwarded = async |operation, gap: Duration| {
        send(b, actor, READ.0, READ.1, None).await;
        tokio::time::sleep(gap).await;
        bed.request(operation, (b, a), actor, READ).await
    };
    seen.push(forwarded(AWAKE[2], Duration::from_secs(2)).await);
    // Past what the read before it left b knowing.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    seen.push(forwarded(AWAKE[3], Duration::ZERO).await);
    // The record was read 1.4 s before the observed one, by the first.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    send(b, actor, READ.0, READ.1, None).await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    seen.push(forwarded(AWAKE[4], Duration::from_millis(700)).await);
    seen.push(bed.request(AWAKE[5], (a, a), actor, WRITE).await);
    seen.push(bed.request(AWAKE[6], (a, a), actor, WRITE_DURABLY).await);
    let batched = (BATCHED, name);
    send(a, batched, READ.0, READ.1, None).await;
    tokio::time::sleep(OVER).await;
    seen.push(bed.request(AWAKE[7], (a, a), batched, WRITE).await);
    seen
}

/// The operation [`slow`] runs.
pub(crate) const SLOW: &str = "read, forwarded, the first, bucket 400 ms away";

/// The first read of an actor that b forwards to a, which it never asked for
/// before, while the bucket takes 400 ms for each request: what a node gives
/// up waiting for and asks again shows as one more. By turns only: with a
/// delay, `awake`'s forwarded read shows it.
pub(crate) async fn slow(bed: &Bed, name: &str) -> Observed {
    let actor = (STRICT, name);
    send(&bed.a, actor, READ.0, READ.1, None).await;
    tokio::time::sleep(OVER).await;
    *lock(&bed.log.quiet) = Duration::from_millis(400);
    let seen = bed.request(SLOW, (&bed.b, &bed.a), actor, READ).await;
    *lock(&bed.log.quiet) = QUIET;
    seen
}

/// The operations [`alarms`] runs.
pub(crate) const ALARMS: [&str; 4] = [
    "event that sets its alarm again",
    "read, right after such an event",
    "write, strict, durable, alarm set again",
    "flush, strict, alarm set again",
];

/// A strict actor, `name`, new, on node a, that sets its alarm again and
/// again: each time an hour later, past the window in which its entry in
/// the index is kept (ADR 0009, amendment of 2026-12-18), so that a new one
/// replaces it. The second operation is the wait of the event queued behind
/// the first: what that one still does after its answer.
pub(crate) async fn alarms(bed: &Bed, name: &str) -> Vec<Observed> {
    let a = &bed.a;
    let actor = (STRICT, name);
    let mut hours = 0;
    let mut path = |of: &str| {
        hours += 1;
        format!("{of}={}", 24 * 3_600_000 + hours * 3_600_000)
    };
    send(a, actor, "POST", &path("/alarm?in"), None).await;
    tokio::time::sleep(OVER).await;
    let again = path("/alarm?in");
    let mut seen = vec![
        bed.request(ALARMS[0], (a, a), actor, ("POST", &again))
            .await,
    ];
    let again = path("/alarm?in");
    let behind = async |trace| {
        send(a, actor, "POST", &again, Some(trace)).await;
        send(a, actor, READ.0, READ.1, Some(trace)).await
    };
    seen.push(bed.observe(ALARMS[1], actor, behind).await.0);
    let again = path("/durable?alarm");
    seen.push(
        bed.request(ALARMS[2], (a, a), actor, ("POST", &again))
            .await,
    );
    let again = path("/flush?n=1&alarm");
    seen.push(
        bed.request(ALARMS[3], (a, a), actor, ("POST", &again))
            .await,
    );
    seen
}

/// The operations [`asleep`] runs.
pub(crate) const ASLEEP: [&str; 6] = [
    "sleep, after a write",
    "wake, released, same node",
    "sleep, nothing written",
    "wake, released, other node",
    "sleep, a socket open (parked)",
    "wake, parked",
];

/// An actor that sleeps and wakes: `name`, new, on node a of a bed whose
/// actors go to sleep after a few seconds; then the room `name` there, with
/// a client connected to it.
pub(crate) async fn asleep(bed: &Bed, name: &str) -> Vec<Observed> {
    let (a, b) = (&bed.a, &bed.b);
    let actor = (STRICT, name);
    bed.all_asleep().await;
    send(a, actor, WRITE_DURABLY.0, WRITE_DURABLY.1, None).await;
    let mut seen = vec![
        bed.sleeps(ASLEEP[0], actor, true).await,
        bed.request(ASLEEP[1], (a, a), actor, READ).await,
        bed.sleeps(ASLEEP[2], actor, true).await,
        bed.request(ASLEEP[3], (b, b), actor, READ).await,
    ];
    bed.all_asleep().await;
    let room = (ROOM, name);
    let url = format!("ws://{}/actor/{ROOM}/{name}", a.addr);
    let (client, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    tokio::time::sleep(OVER).await;
    seen.push(bed.sleeps(ASLEEP[4], room, false).await);
    seen.push(bed.request(ASLEEP[5], (a, a), room, ("GET", "/")).await);
    drop(client);
    seen
}

/// The operation [`leftover`] runs.
pub(crate) const LEFTOVER: &str = "sweep, an alarm entry with nothing left";

/// A sweep's delivery of an entry of the alarm index left of an actor that is
/// gone, on a new bed: its record names nobody and it has no history. What each
/// try costs until the entry may be removed (ADR 0009, second amendment of
/// 2026-12-23): reads, and no write.
///
/// The entry is there before the nodes are, due 10 s after: they sweep every
/// 10 s, or once it is theirs, so the first sweep that finds it overdue (by a
/// lease and its grace) comes before it is three times that, when each node
/// would try it.
pub(crate) async fn leftover(settings: Settings) -> Observed {
    let root = StateRoot::new("", "default", "default");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let record = OwnerRecord {
        holder: None,
        generation: 3,
        recorded: None,
    };
    // Without its two floors a node refuses to start in an app that has state.
    let oldest = floor::encode(floor::OLDEST).into();
    let key = Path::from(floor::key("", "default", "default"));
    store.put(&key, oldest).await.unwrap();
    let floor = wasmkeep_cluster::generation_floor::key(&root);
    let body = wasmkeep_cluster::generation_floor::EMPTY.encode().into();
    store.put(&Path::from(floor), body).await.unwrap();
    let owners = root.bucket_key(Family::Owners, &format!("{STRICT}/gone"));
    let body = record.encode().into();
    store.put(&Path::from(owners), body).await.unwrap();
    let due = std::time::SystemTime::now() + Duration::from_secs(10);
    let due = due.duration_since(std::time::UNIX_EPOCH).unwrap();
    let hex = wasmkeep_cluster::alarm_index::encode_name("gone");
    let entry = format!("{:015}/{STRICT}.t/{hex}/{:020}-ab", due.as_millis(), 1);
    let entry = Path::from(root.bucket_key(Family::Alarms, &entry));
    store.put(&entry, PutPayload::new()).await.unwrap();

    let bed = Bed::start_on(store, settings).await;
    let run = async |_| {
        until("a sweep delivers it", async || {
            lock(&bed.log.sent).iter().any(|s| s.own)
        })
        .await;
        // Nobody waits for an answer: its end is its last request's.
        bed.log.over(Instant::now()).await;
    };
    bed.observe(LEFTOVER, (STRICT, "gone"), run).await.0
}

/// The operation [`deleted`] runs.
pub(crate) const DELETE: &str = "delete, asked by an operator, resident";

/// An operator's delete (ADR 0028) of an actor awake on node a, from the
/// request, which is not in it, to what a sends last for it. Nobody waits for
/// an answer: the command reads the request's outcome. Node b is cut off, or
/// it would read who holds the actor at each pass until the request ends.
pub(crate) async fn deleted(bed: &Bed, name: &str) -> Observed {
    use wasmkeep_cluster::control;
    let actor = (STRICT, name);
    send(&bed.a, actor, WRITE_DURABLY.0, WRITE_DURABLY.1, None).await;
    bed.b.down.store(true, Ordering::SeqCst);
    tokio::time::sleep(OVER).await;
    let root = StateRoot::new("", "default", "default");
    let id = control::new_request_id();
    let key = control::checked_delete_key(&root, STRICT, name, &id).unwrap();
    let key = Path::from(key);
    let run = async |_| {
        bed.store.put(&key, PutPayload::new()).await.unwrap();
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(bed.store.clone(), "");
        control::announce(&keys, &id).await.unwrap();
        // Last, a second after the actor's release or so.
        until("its entry in the ended index", async || {
            let sent = lock(&bed.log.sent);
            sent.iter()
                .any(|s| s.own && bucket_family_for_tests(&s.key) == "ended" && s.ended.is_some())
        })
        .await;
        bed.log.over(Instant::now()).await;
    };
    let (seen, ()) = bed.observe(DELETE, actor, run).await;
    // Beside it, its files' sweep.
    asked_by_operator(seen, &["PUT control", "PUT blobs", "LIST blobs"])
}

/// `seen` with those of `requests` that are its own under keys that do not name
/// the actor: the other nodes told that the request ended, and so on.
fn asked_by_operator(mut seen: Observed, requests: &[&str]) -> Observed {
    for request in requests {
        if let Some(n) = seen.background.remove(*request) {
            seen.waited.insert((*request).to_owned(), n);
        }
    }
    // The app's floor, which the node reads again now and then.
    seen.background.remove("GET formats");
    seen
}

/// The operation [`restored`] runs.
pub(crate) const RESTORE: &str = "restore, asked by an operator, resident";

/// An operator's restore (ADR 0033, section 6) of an actor awake on node a, to
/// the state it has, from the request, which is not in it, to the last that
/// follows. As for [`deleted`], nobody waits for an answer, and b is cut off.
pub(crate) async fn restored(bed: &Bed, name: &str) -> Observed {
    use wasmkeep_cluster::{actor_restore, control};
    let actor = (STRICT, name);
    send(&bed.a, actor, WRITE_DURABLY.0, WRITE_DURABLY.1, None).await;
    bed.b.down.store(true, Ordering::SeqCst);
    tokio::time::sleep(OVER).await;
    let root = StateRoot::new("", "default", "default");
    let dir = tempfile::tempdir().unwrap();
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(dir.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let path = storage.db_path(STRICT, name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let address = wasmkeep_runtime::ActorAddress::new("default", STRICT, name).unwrap();
    let head = wasmkeep_server::history::Point::Head;
    let export =
        wasmkeep_server::history::export_raw(&bed.store, &root, &address, head, &path, 1 << 20)
            .await
            .unwrap();
    let mut db = storage.open(STRICT, name).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    let staged = all.to_ltx(1, export.position.txid, export.timestamp_ms);
    let staged = staged.unwrap();
    let request = actor_restore::Request {
        source: "the ledger".into(),
        size: staged.len() as u64,
        page_size: all.page_size,
        checksum: all.post_apply.value(),
        if_head: None,
        hold: None,
        moment: None,
    };
    let id = control::new_request_id();
    let key = control::checked_restore_key(&root, STRICT, name, &id).unwrap();
    let staged_at = Path::from(format!("{key}.ltx"));
    bed.store.put(&staged_at, staged.into()).await.unwrap();
    let run = async |_| {
        let request = request.encode().into();
        bed.store.put(&Path::from(key), request).await.unwrap();
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(bed.store.clone(), "");
        control::announce(&keys, &id).await.unwrap();
        until("the request went", async || {
            bed.store.head(&staged_at).await.is_err()
        })
        .await;
        // Last, a second after the actor's release or so: whether the ended
        // index has an entry of it to clear.
        until("a looked in the ended index", async || {
            let sent = lock(&bed.log.sent);
            sent.iter()
                .any(|s| s.own && bucket_family_for_tests(&s.key) == "ended" && s.ended.is_some())
        })
        .await;
        bed.log.over(Instant::now()).await;
    };
    let (seen, ()) = bed.observe(RESTORE, actor, run).await;
    // The nodes' capabilities and the app's fences, read before it.
    asked_by_operator(seen, &["PUT control", "HEAD apps"])
}

/// The operation [`takeovers`] runs.
pub(crate) const TAKEOVER: &str = "takeover, its node fenced";

/// The first read of each of `names`, written on node a, sent to b once a
/// is dead and fenced: the time a's lease takes to run out is not in it.
pub(crate) async fn takeovers(bed: &Bed, names: &[String]) -> Vec<Observed> {
    for name in names {
        send(
            &bed.a,
            (STRICT, name),
            WRITE_DURABLY.0,
            WRITE_DURABLY.1,
            None,
        )
        .await;
    }
    tokio::time::sleep(OVER).await;
    bed.kill_a().await;
    let mut seen = Vec::new();
    for name in names {
        let to_b = (&bed.b, &bed.b);
        seen.push(bed.request(TAKEOVER, to_b, (STRICT, name), READ).await);
    }
    seen
}

/// Node a dies under `actors` strict actors, each with `writes` segments after
/// its snapshot, and a client an actor that writes to b every 100 ms until it
/// is acknowledged. When b fenced a, and when each actor took a write again,
/// both from the death. `ready` is called right before it.
pub(crate) async fn die_under_load(
    bed: &Bed,
    actors: usize,
    writes: usize,
    ready: impl FnOnce(),
) -> (Duration, Vec<Duration>) {
    let names: Vec<String> = (0..actors).map(|n| format!("loaded{n}")).collect();
    let (method, path) = WRITE_DURABLY;
    futures_util::future::join_all(names.iter().map(async |name| {
        for _ in 0..writes {
            send(&bed.a, (STRICT, name), method, path, None).await;
        }
    }))
    .await;
    tokio::time::sleep(OVER).await;
    ready();
    let died = Instant::now();
    let fenced = async {
        bed.kill_a().await;
        died.elapsed()
    };
    let writable = futures_util::future::join_all(names.iter().map(async |name| {
        while !acknowledged(&bed.b, (STRICT, name), WRITE_DURABLY).await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        died.elapsed()
    }));
    tokio::join!(fenced, writable)
}

/// Whether `node` answers 200 to one request of an actor, whatever goes wrong.
async fn acknowledged(
    node: &Node,
    (class, name): (&str, &str),
    (method, path): (&str, &str),
) -> bool {
    let request = format!(
        "{method} /actor/{class}/{name}{path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let asked = async {
        let mut stream = TcpStream::connect(node.addr).await.ok()?;
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.ok()?;
        Some(reply.starts_with("HTTP/1.1 200"))
    };
    tokio::time::timeout(Duration::from_secs(60), asked).await == Ok(Some(true))
}

/// The history of `name`, a strict actor written on a, read while a's lease
/// runs out and restored on b, from a's death to b's answer: what was asked of
/// it, and how many objects it has. How often its record is read meanwhile
/// depends on the time, and is left out.
pub(crate) async fn restored_from_early_reads(bed: &Bed, name: &str) -> (Counts, usize) {
    let actor = (STRICT, name);
    for _ in 0..4 {
        send(&bed.a, actor, WRITE_DURABLY.0, WRITE_DURABLY.1, None).await;
    }
    tokio::time::sleep(OVER).await;
    let folder = StateRoot::new("", "default", "default")
        .bucket_key(Family::History, &format!("{STRICT}/{name}"));
    let objects = bed.store.list(Some(&Path::from(folder))).count().await;
    let run = async |_| {
        let taken = async {
            while !acknowledged(&bed.b, actor, READ).await {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::join!(bed.kill_a(), taken);
    };
    let (seen, ()) = bed.observe("restored from early reads", actor, run).await;
    let mut asked = seen.waited;
    for (request, n) in seen.after {
        *asked.entry(request).or_default() += n;
    }
    asked.retain(|request, _| {
        request.starts_with("LIST history") || request == "GET wal" || request == "GET snapshot"
    });
    (asked, objects)
}
