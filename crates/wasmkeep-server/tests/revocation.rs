//! Revocation between nodes (ADR 0011): a node stops being trusted within
//! the heartbeat horizon (its heartbeat's ttl, three periods, plus the
//! allowed clock skew) once its heartbeat is deleted, once it stops
//! heartbeating, or once it restarts with a new key; and a node that can no
//! longer list the heartbeats trusts the pins it knew no longer than that.
//!
//! Two real nodes, `a` and `b`, over one in-memory bucket, each with a
//! cluster listener and a plain address nobody listens on (so everything
//! between them goes over mutual TLS). Each test warms up every kind of
//! connection between them in both directions, then makes `a` stop trusting
//! `b` and checks, timing each against the horizon:
//! - `a` stops sending to `b` (its pooled connection is not reused);
//! - `b`'s kept-alive connection to `a`'s cluster port is refused on its
//!   next request, and `b`'s new handshakes with `a` are refused;
//! - a WebSocket `a` relays to `b` is cut on `a`'s side, and one `b`
//!   relays to `a` is cut on `a`'s (the owner's) side;
//! - an `actors.call` in flight between them when trust lapses does not
//!   deliver its response, in either direction, and the next one fails.
//!
//! `b` keeps trusting `a` throughout, so each cut is made by `a`'s own
//! mechanism, never by `b` closing its side.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, ClusterConfig, ClusterTlsConfig, LeaseConfig};

#[path = "support/guests.rs"]
mod guests;

fn test_actor_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"))
}

/// The heartbeat period of the test nodes.
const PERIOD: Duration = Duration::from_millis(100);

/// The heartbeat horizon, as the node computes it: a heartbeat's ttl
/// (three periods) plus the lease config's allowed skew (100 ms below).
const HORIZON: Duration = Duration::from_millis(400);

/// How often an upgraded connection re-checks its peer (the server's
/// `cluster_tls::REVOCATION_CHECK`).
const CHECK: Duration = Duration::from_millis(500);

/// Margin for scheduling on a loaded machine. The measured times are
/// printed (run with `--no-capture`); the bound only catches a mechanism
/// that does not work at all.
const SLACK: Duration = Duration::from_millis(1_500);

/// How long the actor called in flight takes to answer: well after trust
/// lapsed.
const SLOW_CALL_MS: u64 = 2_500;

/// One node's view of the shared bucket, with switches the tests flip:
/// its writes (a node that stops heartbeating is cut off from the bucket),
/// and its listings of the heartbeats.
///
/// These tests are about trust, so `b`'s actors must stay `b`'s: a call to
/// one of them answered by `a`'s own copy would say nothing about whether
/// `a` still trusts `b`. Two things would move them (ADR 0020), and the
/// gate stops both:
/// - a fence: `a` may write one over `b`'s `nodes/b` once the lease ttl
///   plus grace (1.2 s here, well past the 400 ms trust horizon) passed
///   after `b`'s last write. A node never writes another node's lease
///   object through the gate.
/// - `b`'s own release: once `b`'s lease ran out (ttl - safety, 800 ms
///   after its last write), an event reaching one of its actors drops the
///   hold, and the release it sends would free the record at once. While
///   `b` does not beat, none of its writes goes through, as for a node cut
///   off from the bucket.
#[derive(Debug)]
struct Gate {
    inner: Arc<dyn ObjectStore>,
    /// `nodes/<id>`: this node's heartbeat.
    heartbeat: String,
    beats: AtomicBool,
    lists: AtomicBool,
    /// Listings of `nodes/` refused while unset; reads of each node's
    /// object still answered (a store that throttles LIST).
    lists_nodes: AtomicBool,
    /// While `lists` is off, whether by-key reads of the other nodes'
    /// heartbeats still go through (this node's own stays cut).
    reads_peers: AtomicBool,
}

impl Gate {
    fn new(inner: &Arc<dyn ObjectStore>, id: &str) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            heartbeat: format!("nodes/{id}"),
            beats: AtomicBool::new(true),
            lists: AtomicBool::new(true),
            lists_nodes: AtomicBool::new(true),
            reads_peers: AtomicBool::new(false),
        })
    }

    /// Whether a write to `location` goes through: none while this node
    /// does not beat, and never to another node's lease object (a fence).
    /// Every write path asks, conditional or not.
    fn may_write(&self, location: &StorePath) -> object_store::Result<()> {
        let key = location.as_ref();
        if !self.beats.load(Ordering::SeqCst) {
            return Err(Self::refused("write while cut off"));
        }
        if key != self.heartbeat && key.starts_with("nodes/") {
            return Err(Self::refused("another node's lease (a fence)"));
        }
        Ok(())
    }

    fn refused(what: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "gate",
            source: format!("{what} refused by the test").into(),
        }
    }
}

impl std::fmt::Display for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Gate({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Gate {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.may_write(location)?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.may_write(location)?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        // Between listings a node reads the heartbeats it knows one by
        // one (ADR 0020, amendment of 2026-11-14): cut with the listings.
        let key = location.as_ref();
        if key.starts_with("nodes/")
            && !self.lists.load(Ordering::SeqCst)
            && !(self.reads_peers.load(Ordering::SeqCst) && key != self.heartbeat)
        {
            return Err(Self::refused("reading a heartbeat"));
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        let heartbeats = prefix.is_some_and(|p| p.as_ref().starts_with("nodes"));
        if heartbeats
            && !(self.lists.load(Ordering::SeqCst) && self.lists_nodes.load(Ordering::SeqCst))
        {
            return futures_util::stream::once(async { Err(Self::refused("listing")) }).boxed();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.may_write(to)?;
        self.inner.copy_opts(from, to, options).await
    }
}

struct Node {
    addr: SocketAddr,
    gate: Arc<Gate>,
    service: ActorService,
    _stop: oneshot::Sender<()>,
}

impl Node {
    /// Keep the heartbeat out until the first send was refused. A fixed
    /// sleep can end before the request even starts (#643). An expired
    /// lease or a reset can also finish the request without a retry.
    async fn restore_on_retry<T>(&self, request: impl Future<Output = T>) -> (T, bool) {
        tokio::pin!(request);
        tokio::select! {
            () = self.service.retry_wait_for_tests() => {
                self.gate.beats.store(true, Ordering::SeqCst);
                (request.await, true)
            }
            reply = &mut request => {
                self.gate.beats.store(true, Ordering::SeqCst);
                (reply, false)
            }
        }
    }
}

/// A node serving class `t`, with a cluster listener, publishing a plain
/// address where nothing listens: peers reach it over TLS or not at all.
async fn node(id: &str, data: &Path, shared: &Arc<dyn ObjectStore>) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cluster_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(test_actor_wasm()).unwrap();
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = Duration::from_secs(30);
    let gate = Gate::new(shared, id);
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut cluster = ClusterConfig::over_one_client(id, "http://127.0.0.1:9", store);
    // Max skew 100 ms: with the 100 ms period, the horizon is 400 ms.
    cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    cluster.heartbeat = PERIOD;
    cluster.alarm_sweep = Duration::from_millis(200);
    // These tests are about what a node answers at once.
    cluster.failover_wait = Some(Duration::ZERO);
    cluster.cluster_tls = Some(ClusterTlsConfig::new(format!(
        "https://{}",
        cluster_listener.local_addr().unwrap()
    )));
    config.cluster = Some(cluster);
    let service = ActorService::new(
        runtime,
        config,
        vec![("t".into(), component, test_actor_wasm().to_vec())],
    )
    .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(wasmkeep_server::serve_with_cluster_listener(
        listener,
        cluster_listener,
        service.clone(),
        async {
            let _ = stopped.await;
        },
        wasmkeep_server::ServeLimits::default(),
    ));
    // The start check (ttl plus grace, ADR 0020) and the first heartbeat.
    let _ = service.node_id_checked().await;
    Node {
        addr,
        gate,
        service,
        _stop: stop,
    }
}

#[derive(Debug)]
struct Reply {
    status: u16,
    node: Option<String>,
    /// The status line and headers.
    head: String,
    body: String,
}

impl Reply {
    /// The first header `name` (any case), trimmed.
    fn header(&self, name: &str) -> Option<String> {
        self.head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case(name)
                .then(|| v.trim().to_owned())
        })
    }
}

/// A request to a node's public port, on a connection of its own. No
/// `Connection: close`: a node forwards the client's headers, and that one
/// would keep it from pooling its connection to the owner.
async fn send(addr: SocketAddr, method: &str, path: &str) -> Reply {
    send_body(addr, method, path, "").await
}

/// [`send`], with a body.
async fn send_body(addr: SocketAddr, method: &str, path: &str, body: &str) -> Reply {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    // Until the whole response arrived (or the connection ended).
    while !complete(&raw) {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let node = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("x-wasmkeep-node")
            .then(|| v.trim().to_owned())
    });
    let chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let body = if chunked {
        dechunk(body)
    } else {
        body.to_owned()
    };
    Reply {
        status,
        node,
        head: head.to_owned(),
        body: body.trim().to_owned(),
    }
}

/// Whether `raw` holds a whole response: its head, and a body of the
/// length it gives (or chunked, up to the last chunk).
fn complete(raw: &[u8]) -> bool {
    let raw = String::from_utf8_lossy(raw);
    let Some((head, body)) = raw.split_once("\r\n\r\n") else {
        return false;
    };
    let head = head.to_ascii_lowercase();
    if head.contains("transfer-encoding: chunked") {
        return body.starts_with("0\r\n\r\n") || body.contains("\r\n0\r\n\r\n");
    }
    let length = head.lines().find_map(|l| {
        l.strip_prefix("content-length:")
            .and_then(|n| n.trim().parse::<usize>().ok())
    });
    // Neither a length nor chunks: until the connection ends.
    length.is_some_and(|n| body.len() >= n)
}

/// The body of a chunked response, decoded (what arrived of it).
fn dechunk(body: &str) -> String {
    let mut out = String::new();
    let mut rest = body;
    while let Some((size, tail)) = rest.split_once("\r\n") {
        let Ok(n) = usize::from_str_radix(size.trim(), 16) else {
            break;
        };
        if n == 0 || tail.len() < n {
            break;
        }
        out.push_str(&tail[..n]);
        rest = tail.get(n + 2..).unwrap_or_default();
    }
    out
}

/// Polls `check` every 20 ms until it gives something: that, and how long
/// after `since` it first did. Panics past `bound`.
async fn within<T, F, Fut>(
    what: &str,
    since: Instant,
    bound: Duration,
    mut check: F,
) -> (T, Duration)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    loop {
        if let Some(got) = check().await {
            return (got, since.elapsed());
        }
        assert!(
            since.elapsed() <= bound,
            "{what}: not revoked {:?} after the event (bound {bound:?})",
            since.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// How long `a` holds a hop whose sender's heartbeat is not live before
/// it answers 403: the server's `PinSet::sender_wait`, the larger of
/// `cluster_tls::LAPSED_WAIT` (3 s) and two heartbeat periods (200 ms
/// here). The hop does not run meanwhile; it runs only if a heartbeat of
/// the sender's that publishes the connection's pin is read in that time.
const HELD: Duration = Duration::from_secs(3);

/// `b`'s 503 for a request `a` never read: `a` refused `b`'s handshake.
const UNREAD: &str = "the actor's node did not answer; retry";

/// `a`'s 503 on a kept-alive connection whose pin is no longer live.
const NOT_LIVE: &str = "not a live node's certificate";

/// `a`'s 403 for a hop it held ([`HELD`]) and did not let in.
const NOT_THE_SENDER: &str = "the hop's sender does not publish this connection's certificate";

/// `a`'s 503 (outcome unknown) for a request it let in and ran, whose
/// answer it withheld because `b`'s pin lapsed meanwhile.
const WITHHELD: &str =
    "the node's certificate stopped being live during the request; the request may have run";

/// What `a`'s cluster port did with a request `b` passed on to it, read
/// from the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hop {
    /// `a` let it in: it ran, whether `a` answered it or withheld its
    /// answer ([`WITHHELD`]).
    Admitted,
    /// Refused on a kept-alive connection ([`NOT_LIVE`]), which `a` then
    /// closes.
    KeptAlive,
    /// Refused after `a` held it ([`NOT_THE_SENDER`]): `b`'s pin was
    /// still live when `a` checked the connection and no longer when it
    /// checked the sender, a moment later. The connection stays, and its
    /// next request is refused as [`Hop::KeptAlive`].
    Held,
    /// Refused at `b`'s new handshake.
    Handshake,
    /// Known not to have run on `a`, by an answer that does not say how
    /// `a` refused it (a refusal that reached `b` as a lost connection,
    /// say). Only [`Visits`] can tell.
    NotRun,
    /// Anything else: says neither that `a` let it in nor that it refused,
    /// so it may have run.
    Other,
}

impl Hop {
    /// A forwarded request's, from `b`'s answer to the client.
    fn forwarded(r: &Reply) -> Self {
        match (r.status, r.body.as_str()) {
            (200, _) if r.node.as_deref() == Some("a") => Self::Admitted,
            (503, WITHHELD) => Self::Admitted,
            (503, NOT_LIVE) => Self::KeptAlive,
            (403, NOT_THE_SENDER) => Self::Held,
            (503, UNREAD) => Self::Handshake,
            _ => Self::Other,
        }
    }
}

/// Sends `ask` (a request `b` passes on to `a`) again and again, 20 ms
/// apart, until it gives something, and checks `a`'s trust in `b` against
/// `bound` on the way. A request `a` refused, or that is known not to
/// have run, is timed from `since` to the moment it was *sent*, never to
/// the moment its answer came back: `a` may hold a refusal for [`HELD`]
/// ([`Hop::Held`]), and that is how long the refusal takes to arrive, not
/// how long `b` stayed trusted. A request that ran, or may have, is timed
/// to the moment its answer was back, which is no earlier than it ran.
///
/// What is asserted:
/// - `a` lets in nothing of `b`'s whose answer is back later than `bound`
///   after the event (so none it would have held and then run);
/// - the first request `a` refuses was sent within `bound`;
/// - once `a` refused a request, it lets in none sent after it;
/// - no answer back later than `bound` leaves open whether its request
///   ran ([`Hop::Other`]).
///
/// Returns what `ask` gave, and when the request that gave it was sent.
/// Every answer, the last included, must be back `bound + HELD + SLACK`
/// after the event: after its first refusal `a` holds at most one request
/// (the held connection's next one is refused at once), and each later
/// answer is immediate.
async fn until_refused<T, F, Fut>(
    what: &str,
    since: Instant,
    bound: Duration,
    mut ask: F,
) -> (T, Duration)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (Hop, String, Option<T>)>,
{
    let mut refused: Option<Duration> = None;
    loop {
        let sent = since.elapsed();
        let (hop, said, got) = ask().await;
        let back = since.elapsed();
        match hop {
            Hop::Admitted => {
                assert!(
                    refused.is_none(),
                    "{what}: a let in a request b sent {sent:?} after the event, after refusing \
                     one sent {refused:?} after it: {said}"
                );
                assert!(
                    back <= bound,
                    "{what}: not revoked: a let in a request b sent {sent:?} after the event, \
                     answered {back:?} after it (bound {bound:?}): {said}"
                );
            }
            Hop::KeptAlive | Hop::Held | Hop::Handshake => {
                let first = *refused.get_or_insert(sent);
                assert!(
                    first <= bound,
                    "{what}: a's first refusal was of a request b sent {first:?} after the \
                     event (bound {bound:?}): {said}"
                );
            }
            Hop::NotRun => {}
            Hop::Other => assert!(
                back <= bound,
                "{what}: not revoked: a request b sent {sent:?} after the event, answered \
                 {back:?} after it, may have run, its answer neither a's nor a refusal \
                 (bound {bound:?}): {said}"
            ),
        }
        assert!(
            since.elapsed() <= bound + HELD + SLACK,
            "{what}: a refused b (first a request sent {refused:?} after the event) but the \
             answer waited for had not come {:?} after the event; the last: {said}",
            since.elapsed()
        );
        if let Some(got) = got {
            return (got, sent);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A WebSocket to `name` through `relay`'s public port, echoing.
async fn websocket(
    relay: SocketAddr,
    name: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>> {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{relay}/actor/t/{name}"))
        .await
        .unwrap();
    ws.send(Message::text("ping")).await.unwrap();
    let echo = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap();
    assert_eq!(echo.unwrap().unwrap(), Message::text("ping"));
    ws
}

/// Resolves with the time the WebSocket was closed or failed.
fn cut_at(
    mut ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
) -> tokio::task::JoinHandle<Instant> {
    tokio::spawn(async move {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(_)) | Err(_)) | None => return Instant::now(),
                Some(Ok(_)) => {}
            }
        }
    })
}

/// Requests for `on-a` sent through `b` that leave a trace on `a` when
/// they run (`GET /visit` counts itself, durably, and answers the count),
/// so that every answer is compared with what `a` did: an answer of
/// `a`'s carries the count, and after any other `a` is asked itself, by a
/// visit of its own.
#[derive(Default)]
struct Visits {
    /// The visits `a` ran, as last known.
    ran: std::sync::atomic::AtomicU64,
}

impl Visits {
    /// One visit through `b`, for [`until_refused`]: done once `a`
    /// refuses `b`'s handshake. What `a` did with it is read from the
    /// answer and checked against `a`'s count: a request `a` refused, at
    /// once or after holding it, did not run, and one whose answer does
    /// not tell is [`Hop::Admitted`] if it ran and [`Hop::NotRun`] if not.
    async fn ask(&self, a: SocketAddr, b: SocketAddr) -> (Hop, String, Option<()>) {
        let r = send(b, "GET", "/actor/t/on-a/visit").await;
        let said = format!("{} {}", r.status, r.body);
        let before = self.ran.load(Ordering::SeqCst);
        let hop = Hop::forwarded(&r);
        if r.status == 200 && hop == Hop::Admitted {
            let count = r.body.parse::<u64>().expect("a count of visits");
            assert_eq!(count, before + 1, "a's count after one more visit");
            self.ran.store(count, Ordering::SeqCst);
            return (hop, said, None);
        }
        let own = send(a, "GET", "/actor/t/on-a/visit").await;
        assert_eq!(
            (own.status, own.node.as_deref()),
            (200, Some("a")),
            "{}",
            own.body
        );
        let count = own.body.parse::<u64>().expect("a count of visits");
        self.ran.store(count, Ordering::SeqCst);
        // a's own visit, and b's if it ran.
        let ran = match count.checked_sub(before) {
            Some(1) => false,
            Some(2) => true,
            _ => panic!("a counts {count} visits, {before} before b's last one: {said}"),
        };
        let hop = match (hop, ran) {
            (Hop::KeptAlive | Hop::Held | Hop::Handshake, true) => {
                panic!("a ran a request of b's that it refused: {said}")
            }
            (Hop::Admitted, false) => panic!("a ran a request that left no trace: {said}"),
            (Hop::Other | Hop::NotRun, false) => Hop::NotRun,
            (Hop::Other | Hop::NotRun, true) => Hop::Admitted,
            (hop, _) => hop,
        };
        (hop, said, (hop == Hop::Handshake).then_some(()))
    }

    /// At the end of a test, well after the last visit through `b`: `a`
    /// ran none since (one that was still on its way when `a` was last
    /// asked would show here).
    async fn settled(&self, a: SocketAddr) {
        let own = send(a, "GET", "/actor/t/on-a/visit").await;
        assert_eq!(
            (own.status, own.node.as_deref()),
            (200, Some("a")),
            "{}",
            own.body
        );
        let count = own.body.parse::<u64>().expect("a count of visits");
        assert_eq!(
            count,
            self.ran.load(Ordering::SeqCst) + 1,
            "a ran a visit of b's after its answers were compared with its count"
        );
    }
}

/// How many WebSockets `on-a` opened, asked of `a` itself: the guest
/// keeps a row for each (`/sql` answers `ok:` and the number of rows).
async fn opened_on_a(a: SocketAddr) -> usize {
    let r = send_body(a, "POST", "/actor/t/on-a/sql", "SELECT n FROM opened").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    r.body
        .strip_prefix("ok:")
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("a count of rows: {}", r.body))
}

/// An `actors.call` from `caller` (on `via`) to `to`'s `/sleep`, taking
/// [`SLOW_CALL_MS`]: what the caller got (`status:body` or `failed:...`).
fn slow_call(via: SocketAddr, caller: &str, to: &str) -> tokio::task::JoinHandle<String> {
    let path = format!("/actor/t/{caller}/call?to=t/{to}&path=%2Fsleep%3Fms%3D{SLOW_CALL_MS}");
    tokio::spawn(async move { send(via, "POST", &path).await.body })
}

/// How `a` comes to stop trusting `b`.
#[derive(Debug, Clone, Copy)]
enum Revoke {
    /// `b`'s heartbeat is deleted (and `b` cannot write it again): the
    /// node was removed from the cluster.
    Deleted,
    /// `b` can no longer write its heartbeat (cut off from the bucket):
    /// the last one ages out.
    Silent,
    /// `b`'s heartbeat names a new key (it restarted), while the old
    /// process, still holding its connections, keeps running.
    NewKey,
    /// `b` is fine, but `a` can no longer list the heartbeats: what it
    /// knew lapses with the heartbeats it last listed.
    ListingFails,
}

/// Makes `a` stop trusting `b`; returns when the revoking event happened
/// (the deadline runs from there: for a silent `b`, its last heartbeat
/// write), and a task to stop at the end.
async fn revoke(
    how: Revoke,
    store: &Arc<dyn ObjectStore>,
    a: &Node,
    b: &Node,
) -> (Instant, Option<tokio::task::JoinHandle<()>>) {
    let key = StorePath::from("nodes/b");
    match how {
        Revoke::ListingFails => {
            a.gate.lists.store(false, Ordering::SeqCst);
            (Instant::now(), None)
        }
        Revoke::Silent => {
            b.gate.beats.store(false, Ordering::SeqCst);
            // Let a write already past the gate land, then count from the
            // last one that did: a's trust in b runs from its written_at.
            tokio::time::sleep(Duration::from_millis(30)).await;
            (last_written(store, "b").await, None)
        }
        Revoke::Deleted => {
            b.gate.beats.store(false, Ordering::SeqCst);
            // Let a write already past the gate land first.
            tokio::time::sleep(Duration::from_millis(30)).await;
            store.delete(&key).await.unwrap();
            (Instant::now(), None)
        }
        Revoke::NewKey => {
            b.gate.beats.store(false, Ordering::SeqCst);
            // The old process keeps running unaware of the new one: it does
            // not list the heartbeats (seeing another pin at its own
            // address, it would drop its own pools, and the kept-alive
            // connection this test checks on a's side would go unused).
            // It still reads a's heartbeat by key, so it keeps trusting a
            // throughout (the module's premise) instead of its claim on
            // a's address lapsing a few hundred milliseconds later.
            b.gate.reads_peers.store(true, Ordering::SeqCst);
            b.gate.lists.store(false, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(30)).await;
            let old = store.get(&key).await.unwrap().bytes().await.unwrap();
            let old = String::from_utf8(old.to_vec()).unwrap();
            let pin = new_pin();
            let beat = move || {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis()
                    .to_string();
                let mut lines: Vec<&str> = old.lines().collect();
                // Format 3 (ADR 0020): the node lease's three lines (the
                // third is written_at), then the heartbeat's fields: id,
                // address, version, app, cluster address, pins, drain
                // state, reads secrets, take, then the load once known
                // (payload line 10), and how the app's encryption stands once
                // the node has looked.
                assert!(matches!(lines.len(), 12..=14), "{old}");
                lines[2] = &now;
                lines[8] = &pin;
                format!("{}\n", lines.join("\n"))
            };
            store.put(&key, beat().into_bytes().into()).await.unwrap();
            let since = Instant::now();
            let store = Arc::clone(store);
            let writer = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    store.put(&key, beat().into_bytes().into()).await.unwrap();
                }
            });
            (since, Some(writer))
        }
    }
}

/// `nodes/<id>`'s state line and `written_at` (format 3, ADR 0020).
async fn lease_of(store: &Arc<dyn ObjectStore>, id: &str) -> (String, u64) {
    let key = StorePath::from(format!("nodes/{id}"));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    let mut lines = body.lines();
    assert_eq!(lines.next(), Some("wasmkeep-node 3"), "{body}");
    let state = lines.next().unwrap().to_owned();
    let written_at = lines.next().unwrap().parse().unwrap();
    (state, written_at)
}

/// The node `name`'s ownership record names (ADR 0020, section 3), if any.
async fn owner_of(store: &Arc<dyn ObjectStore>, name: &str) -> Option<String> {
    let key = StorePath::from(format!("state/default/default/owners/t/{name}"));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    let holder = body.lines().nth(1).unwrap_or_default();
    holder
        .split_whitespace()
        .next()
        .filter(|node| *node != "-")
        .map(str::to_owned)
}

/// When `id`'s last heartbeat was written, on this process's clock (the
/// nodes share it).
async fn last_written(store: &Arc<dyn ObjectStore>, id: &str) -> Instant {
    let (_, written_at) = lease_of(store, id).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let ago = now.saturating_sub(u128::from(written_at));
    Instant::now() - Duration::from_millis(u64::try_from(ago).unwrap())
}

/// The pin of a fresh key: `b` restarted.
fn new_pin() -> String {
    use sha2::{Digest, Sha256};
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["b.test".to_owned()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    Sha256::digest(cert.der())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The scenario every test runs: see the module docs.
async fn a_stops_trusting_b(how: Revoke) {
    // Shown only when a test fails: which side held a request that ran
    // into the forwarding deadline (seen once on an arm64 runner: 504
    // after 30 s where a refused handshake gives 503 within seconds).
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_env_filter("wasmkeep_server=debug,hyper_util=trace")
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store).await;
    let b = node("b", db.path(), &store).await;

    // Actors on each node: one to request, one to call slowly, one that
    // calls.
    for (n, name) in [
        (&a, "on-a"),
        (&a, "slow-a"),
        (&a, "caller-a"),
        (&b, "on-b"),
        (&b, "slow-b"),
        (&b, "caller-b"),
    ] {
        let r = send(n.addr, "GET", &format!("/actor/t/{name}/fired")).await;
        assert_eq!(r.status, 200, "{name}: {}", r.body);
    }
    // Both nodes reach each other: requests relayed both ways (each node
    // now has a connection to the other in its pool), and calls.
    let started = Instant::now();
    loop {
        let ab = send(a.addr, "GET", "/actor/t/on-b/fired").await;
        let ba = send(b.addr, "GET", "/actor/t/on-a/fired").await;
        if (ab.status, ab.node.as_deref(), ba.status, ba.node.as_deref())
            == (200, Some("b"), 200, Some("a"))
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the nodes never reached each other: {ab:?} {ba:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r = send(
        a.addr,
        "POST",
        "/actor/t/caller-a/call?to=t/on-b&path=/fired",
    )
    .await;
    assert!(r.body.starts_with("200:"), "{}", r.body);
    let r = send(
        b.addr,
        "POST",
        "/actor/t/caller-b/call?to=t/on-a&path=/fired",
    )
    .await;
    assert!(r.body.starts_with("200:"), "{}", r.body);
    // WebSockets relayed both ways.
    let a_relays = cut_at(websocket(a.addr, "on-b").await);
    let b_relays = cut_at(websocket(b.addr, "on-a").await);
    // Calls in flight both ways when trust lapses.
    let a_calls = slow_call(a.addr, "caller-a", "slow-b");
    let b_calls = slow_call(b.addr, "caller-b", "slow-a");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (since, writer) = revoke(how, &store, &a, &b).await;
    let silenced = match how {
        Revoke::Silent => Some(lease_of(&store, "b").await),
        _ => None,
    };
    let bound = HORIZON + SLACK;

    // a no longer sends to b: the connection it pooled is not reused (b
    // would answer on it; it trusts a). The 503 is a's own, made before
    // sending: an answer refused once it came back ("no longer trusted")
    // means the request went out, so polling goes on.
    let (a_addr, b_addr) = (a.addr, b.addr);
    let (refusal, sends) = within("a sending to b", since, bound, move || async move {
        let r = send(a_addr, "GET", "/actor/t/on-b/fired").await;
        let sent = r.status != 503 || r.header("x-wasmkeep-outcome").is_some();
        (!sent).then_some(r.body)
    })
    .await;
    let expected = match how {
        // A new key at b's address: the pool is dropped, and the handshake
        // with the old key fails.
        Revoke::NewKey => "the actor's node did not answer; retry",
        // Gone from the peer list, or its heartbeat expired: not dialled.
        _ => "the actor's node is not reachable; retry",
    };
    assert_eq!(refusal, expected);
    // b's kept-alive connection to a's cluster port: its next request is
    // refused (a's own refusal, passed on by b), and the connection
    // closed...
    // (An answer withheld because trust lapsed while its request ran
    // means the request was admitted: polling goes on. So it does past a
    // request a held and then refused, which leaves the connection open:
    // the refusal looked for is the next one, on that connection.)
    let (first, kept_alive) = until_refused(
        "b's kept-alive connection",
        since,
        bound,
        move || async move {
            let r = send(b_addr, "GET", "/actor/t/on-a/fired").await;
            let hop = Hop::forwarded(&r);
            let on = hop == Hop::Admitted
                || hop == Hop::Held
                || r.header("x-wasmkeep-outcome").is_some();
            (hop, format!("{} {}", r.status, r.body), (!on).then_some(r))
        },
    )
    .await;
    assert_eq!(
        (first.status, first.body.as_str()),
        (503, NOT_LIVE),
        "not refused on the kept-alive connection"
    );
    // ...and b's new handshakes with a are refused (b's own 503, as a
    // refused its certificate).
    let asked = Instant::now();
    let r = send(b.addr, "GET", "/actor/t/on-a/fired").await;
    assert_eq!(
        (r.status, r.body.as_str()),
        (503, UNREAD),
        "a new handshake from b was not refused: answered after {:?}, {:?} after the event; {}",
        asked.elapsed(),
        since.elapsed(),
        r.head
    );
    let handshake = since.elapsed();

    // The WebSocket a relays to b is cut on a's side, the one b relays to
    // a on a's (the owner's) side.
    let ws_bound = bound + CHECK;
    let relay_cut = tokio::time::timeout(ws_bound, a_relays)
        .await
        .expect("the WebSocket a relays to b outlived b's trust")
        .unwrap()
        - since;
    let owner_cut = tokio::time::timeout(ws_bound, b_relays)
        .await
        .expect("the WebSocket b relays to a outlived b's trust")
        .unwrap()
        - since;

    // Each cut is timed from the event, whatever the checks above took.
    for (side, cut) in [("relay", relay_cut), ("owner", owner_cut)] {
        assert!(
            cut <= ws_bound,
            "the WebSocket was cut on the {side} side {cut:?} after the event (bound {ws_bound:?})"
        );
    }

    // Calls in flight: the slow callee answers well after trust lapsed;
    // its answer is not delivered, either way.
    let got = a_calls.await.unwrap();
    assert!(
        got.starts_with("failed:"),
        "a's call to b in flight delivered b's answer: {got}"
    );
    let got = b_calls.await.unwrap();
    assert!(
        !got.starts_with("200:"),
        "a answered b's call in flight: {got}"
    );
    // And the next calls fail.
    let r = send(
        a.addr,
        "POST",
        "/actor/t/caller-a/call?to=t/on-b&path=/fired",
    )
    .await;
    assert!(
        r.body.starts_with("failed:"),
        "a called b: {} ({:?} after the event; on-b's record names {:?})",
        r.body,
        since.elapsed(),
        owner_of(&store, "on-b").await
    );
    let r = send(
        b.addr,
        "POST",
        "/actor/t/caller-b/call?to=t/on-a&path=/fired",
    )
    .await;
    assert!(!r.body.starts_with("200:"), "b called a: {}", r.body);

    // b's actors stayed b's to the end: nothing answered for them but b.
    for name in ["on-b", "slow-b", "caller-b"] {
        assert_eq!(
            owner_of(&store, name).await.as_deref(),
            Some("b"),
            "{name}'s record moved"
        );
    }
    if let Some(silenced) = silenced {
        // Silent to the end: no write of b's reached the bucket past the
        // gate (the times above count from its last one), and a fenced
        // nothing.
        assert_eq!(
            lease_of(&store, "b").await,
            silenced,
            "b's lease changed after its writes were stopped"
        );
    }
    eprintln!(
        "revocation ({how:?}, horizon {HORIZON:?}): a stops sending {sends:?} ({refusal}); \
         b's kept-alive request refused {kept_alive:?}; new handshake refused by {handshake:?}; \
         relayed WebSocket cut {relay_cut:?} (relay side), {owner_cut:?} (owner side)"
    );
    if let Some(w) = writer {
        w.abort();
    }
}

/// A request that ran while trust between its two nodes lapsed: its answer
/// is withheld, by the owner (it no longer trusts the forwarding node) or
/// by the forwarding node (it no longer trusts the owner). Either way the
/// event ran, so the 503 says the outcome is unknown, with no
/// `Retry-After`: a client that retried a write on it would run it twice.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_withheld_after_its_request_ran_says_the_outcome_is_unknown() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store).await;
    let b = node("b", db.path(), &store).await;
    for (n, name) in [(&a, "on-a"), (&b, "on-b")] {
        let r = send(n.addr, "GET", &format!("/actor/t/{name}/slept")).await;
        assert_eq!(r.status, 200, "{name}: {}", r.body);
    }
    let started = Instant::now();
    loop {
        let ab = send(a.addr, "GET", "/actor/t/on-b/slept").await;
        let ba = send(b.addr, "GET", "/actor/t/on-a/slept").await;
        if (ab.status, ab.node.as_deref(), ba.status, ba.node.as_deref())
            == (200, Some("b"), 200, Some("a"))
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the nodes never reached each other: {ab:?} {ba:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let slow = |via: SocketAddr, actor: &'static str| {
        tokio::spawn(
            async move { send(via, "POST", &format!("/actor/t/{actor}/sleep?ms=1500")).await },
        )
    };
    // b forwards to a, which runs it; a forwards to b, which runs it.
    let (to_a, to_b) = (slow(b.addr, "on-a"), slow(a.addr, "on-b"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    revoke(Revoke::ListingFails, &store, &a, &b).await;
    for (what, reply) in [
        ("withheld by the owner", to_a.await.unwrap()),
        ("withheld by the forwarding node", to_b.await.unwrap()),
    ] {
        assert_eq!(
            (
                reply.status,
                reply.header("x-wasmkeep-outcome").as_deref(),
                reply.header("retry-after")
            ),
            (503, Some("unknown"), None),
            "{what}: {reply:?}"
        );
        assert!(
            reply.body.ends_with("the request may have run"),
            "{what}: {reply:?}"
        );
    }
    // Both ran, once.
    for (n, name) in [(&a, "on-a"), (&b, "on-b")] {
        let r = send(n.addr, "GET", &format!("/actor/t/{name}/slept")).await;
        assert_eq!((r.status, r.body.as_str()), (200, "1"), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_heartbeat_revokes_its_node() {
    a_stops_trusting_b(Revoke::Deleted).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_stops_heartbeating_is_revoked_within_the_horizon() {
    a_stops_trusting_b(Revoke::Silent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_restarted_with_a_new_key_revokes_the_old_key() {
    a_stops_trusting_b(Revoke::NewKey).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_cannot_list_heartbeats_trusts_pins_no_longer_than_the_horizon() {
    a_stops_trusting_b(Revoke::ListingFails).await;
}

/// A WebSocket upgrade on `addr`'s public port, on a connection of its
/// own: the response's status and body (the head only, for a 101).
async fn upgrade(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: t\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let switching =
            raw.starts_with(b"HTTP/1.1 101") && raw.windows(4).any(|w| w == b"\r\n\r\n");
        if switching || complete(&raw) {
            break;
        }
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, body.trim().to_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_upgrade_accepted_by_an_owner_no_longer_trusted_is_refused() {
    // `a` relays a client's WebSocket upgrade to `b`, which owns the actor.
    // The actor is busy, so `b` answers late (its admission check runs in
    // the actor's mailbox), with a 101; by then `a` stopped trusting `b`.
    // `a` must not answer the client's upgrade with `b`'s 101: it refuses
    // (checked once before answering; afterwards the relay is cut every
    // 500 ms check).
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store).await;
    let b = node("b", db.path(), &store).await;
    let actor = "/actor/t/busy";
    let r = send(b.addr, "GET", &format!("{actor}/fired")).await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    let started = Instant::now();
    while upgrade(a.addr, &format!("{actor}/ws")).await.0 != 101 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a never relayed an upgrade to b"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let busy = |addr: SocketAddr| {
        tokio::spawn(async move { send(addr, "POST", &format!("{actor}/sleep?ms=1500")).await })
    };

    // While a trusts b: the upgrade waits for the busy actor, then gets b's
    // 101, relayed.
    let slow = busy(b.addr);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let asked = Instant::now();
    let (status, _) = upgrade(a.addr, &format!("{actor}/ws")).await;
    let waited = asked.elapsed();
    assert_eq!(status, 101);
    assert!(
        waited > Duration::from_millis(800),
        "b answered before the busy event ended ({waited:?}): the test would not cover a late 101"
    );
    assert_eq!(slow.await.unwrap().status, 200);

    // The same, with a no longer able to list the heartbeats while the
    // upgrade waits: its trust in b lapses at b's horizon. (Deleting b's
    // heartbeat would now also end b's node lease, and with it the busy
    // event, ADR 0020: trust is what this test is about, so b stays well.)
    let slow = busy(b.addr);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let relayed = tokio::spawn({
        let addr = a.addr;
        async move { upgrade(addr, &format!("{actor}/ws")).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    revoke(Revoke::ListingFails, &store, &a, &b).await;
    let (status, body) = relayed.await.unwrap();
    assert_eq!(slow.await.unwrap().status, 200);
    assert!(
        status == 503 && body.contains("no longer trusted"),
        "a answered with the 101 of a node it no longer trusts: {status} {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_refused_at_the_handshake_is_sent_again_once_the_caller_is_live() {
    // Under load, `b`'s heartbeat ages out in `a`'s view for a moment
    // although `b` is fine. `b`'s first `actors.call` to `a` opens a new
    // connection, and `a` refuses `b`'s certificate. Over TLS 1.3 `b`'s
    // side of the handshake is already done when `a` checks it, so the
    // refusal (a fatal alert) only arrives once `b` has written the request:
    // hyper reports `client error (SendRequest)`, and does not retry. `a`
    // never read the request, so `b` may send it again once its heartbeat
    // is live there; it must not fail the call.
    // Shown only when it fails: where b's call was held when it ran into
    // the event's call deadline (seen once on a hosted runner: `timeout`
    // after about 26 s; a cluster send is bounded only by the 30 s forward
    // timeout, past that deadline, so a send with neither answer nor error
    // would look like this).
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_env_filter("wasmkeep_server=debug,hyper_util=trace")
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store).await;
    let b = node("b", db.path(), &store).await;
    for (n, name, at) in [(&a, "on-a", "a"), (&b, "caller-b", "b")] {
        let r = send(n.addr, "GET", &format!("/actor/t/{name}/fired")).await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some(at)),
            "{name}: {}",
            r.body
        );
    }
    // b reaches a (a forwarded request; b's call pool stays empty).
    let started = Instant::now();
    while send(b.addr, "GET", "/actor/t/on-a/fired")
        .await
        .node
        .as_deref()
        != Some("a")
    {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "b never reached a"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // b's own 503 for one of its actors once its node lease ran out (ttl
    // less safety, ADR 0020: 800 ms after its last write here, twice the
    // trust horizon). Both stages below need a to refuse b while b can
    // still run the caller, a few hundred milliseconds in which a loaded
    // machine, or a refusal a held for `HELD`, leaves no room. Then b says
    // this of itself, which tells nothing about its call to a: b's
    // heartbeat is let through until it is well again, and the stage runs
    // once more, a few times at most. No other answer is tried again.
    const LEASE_OUT: &str = "this node cannot run the actor now; retry";
    const CALL: &str = "/actor/t/caller-b/call?to=t/on-a&path=/fired";
    const TRIES: u32 = 5;
    let b_addr = b.addr;
    let visits = Visits::default();
    let mut tries = 0;
    let took = loop {
        tries += 1;
        // b's heartbeat stops reaching the bucket until a refuses b's
        // handshakes. Each request asked meanwhile is one that leaves a
        // trace on a if it runs: a runs those it lets in and no other,
        // none it refused, held or not.
        b.gate.beats.store(false, Ordering::SeqCst);
        let since = Instant::now();
        let (_, refused) = until_refused("a refusing b", since, HORIZON + SLACK, || {
            visits.ask(a.addr, b_addr)
        })
        .await;

        // The call goes out while a refuses b; b's heartbeat lands right
        // after.
        let asked = Instant::now();
        let (r, retried) = b.restore_on_retry(send(b_addr, "POST", CALL)).await;
        let took = asked.elapsed();
        if r.body.starts_with("200:") {
            assert!(retried, "call succeeded without a refusal");
            break took;
        }
        assert_eq!(
            (r.status, r.body.as_str()),
            (503, LEASE_OUT),
            "b's call to a, try {tries} (a refused a handshake b began {refused:?} after its \
             heartbeat stopped)"
        );
        assert!(
            tries < TRIES,
            "b's node lease ran out before its call {tries} times"
        );
        eprintln!(
            "try {tries}: b's node lease ran out before its call (a refused a handshake b \
             began {refused:?} after its heartbeat stopped); trying again"
        );
        // b is well again once it runs the caller and reaches a; its call
        // pool is still empty (the call above never left b).
        let started = Instant::now();
        loop {
            let own = send(b_addr, "GET", "/actor/t/caller-b/fired").await;
            let ba = send(b_addr, "GET", "/actor/t/on-a/fired").await;
            if (
                own.status,
                own.node.as_deref(),
                ba.status,
                ba.node.as_deref(),
            ) == (200, Some("b"), 200, Some("a"))
            {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "b was not well again: {own:?} {ba:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    // Sent again: after b's heartbeat landed, two periods.
    assert!(
        took >= 2 * PERIOD,
        "answered in {took:?}: the first attempt was not refused, the retry not covered"
    );

    // While b's heartbeat stays out of the bucket, the call fails, and
    // says why. (b's pooled connection to a is refused first, with a's
    // 503; then b handshakes again.)
    const REFUSED: &str =
        "failed:node a refused this node's certificate (this node's heartbeat is not live there)";
    let mut tries = 0;
    loop {
        tries += 1;
        b.gate.beats.store(false, Ordering::SeqCst);
        let since = Instant::now();
        let (body, _) = until_refused(
            "b's calls refused",
            since,
            HORIZON + SLACK,
            move || async move {
                let r = send(b_addr, "POST", CALL).await;
                // What the caller got: a's answer as `status:body`, or
                // why there was none.
                // b's lease ran out: the caller did not run, so no call
                // of its left b.
                let lease_out = r.status == 503 && r.body == LEASE_OUT;
                let hop = match r.body.split_once(':') {
                    Some(("200", _)) | Some(("503", WITHHELD)) => Hop::Admitted,
                    Some(("503", NOT_LIVE)) => Hop::KeptAlive,
                    Some(("403", NOT_THE_SENDER)) => Hop::Held,
                    _ if r.body == REFUSED => Hop::Handshake,
                    _ if lease_out => Hop::NotRun,
                    _ => Hop::Other,
                };
                // a let the call in, and b's pin lapsed while the answer's body was on its
                // way: a cuts it, as it withholds one that has not begun. The call may have
                // run ([`Hop::Other`]), and the next one is refused.
                let cut = r.body.starts_with("failed:reading the response body: ");
                let over = (r.body.starts_with("failed:") && !cut) || lease_out;
                (hop, r.body.clone(), over.then_some(r.body))
            },
        )
        .await;
        if body != LEASE_OUT {
            assert_eq!(body, REFUSED);
            break;
        }
        assert!(
            tries < TRIES,
            "b's node lease ran out before its call failed {tries} times"
        );
        eprintln!("try {tries}: b's node lease ran out before its call failed; trying again");
        b.gate.beats.store(true, Ordering::SeqCst);
        let started = Instant::now();
        loop {
            let r = send(b_addr, "POST", CALL).await;
            if r.body.starts_with("200:") {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "b was not well again: {r:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    visits.settled(a.addr).await;
}

fn upgrade_hop(status: u16, body: &str, waited: Duration) -> Hop {
    match (status, body) {
        // Let in, its 101 withheld if b's pin lapsed while a
        // opened the WebSocket.
        (101, _) | (503, WITHHELD) => Hop::Admitted,
        (403, NOT_THE_SENDER) => Hop::Held,
        // A held 403 leaves the connection open for one more request.
        (503, NOT_LIVE) => Hop::KeptAlive,
        (503, UNREAD) if waited >= 2 * PERIOD => Hop::Handshake,
        // The 503 at once: a refusal b could not recognise, most
        // likely, which the answer does not say.
        _ => Hop::Other,
    }
}

#[test]
fn a_held_upgrade_can_leave_a_connection_for_one_more_refusal() {
    assert_eq!(upgrade_hop(403, NOT_THE_SENDER, HELD), Hop::Held);
    assert_eq!(upgrade_hop(503, NOT_LIVE, Duration::ZERO), Hop::KeptAlive);
    assert_eq!(upgrade_hop(503, UNREAD, Duration::ZERO), Hop::Other);
    assert_eq!(upgrade_hop(503, UNREAD, 2 * PERIOD), Hop::Handshake);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upgrade_refused_at_the_handshake_is_sent_again_once_the_relay_is_live() {
    // As for the call above: `b`'s heartbeat ages out in `a`'s view for a
    // moment, and `b`'s first WebSocket upgrade to `a` opens a new
    // connection on which `a` refuses `b`'s certificate. `a` never read
    // the upgrade, and it has no body, so `b` sends it again once its
    // heartbeat is live there instead of answering the client 503.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store).await;
    let b = node("b", db.path(), &store).await;
    let r = send(a.addr, "GET", "/actor/t/on-a/fired").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    // b reaches a (a forwarded request; b's upgrade pool stays empty, so
    // its first upgrade opens a connection).
    let started = Instant::now();
    while send(b.addr, "GET", "/actor/t/on-a/fired")
        .await
        .node
        .as_deref()
        != Some("a")
    {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "b never reached a"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A refusal usually reaches b as a's alert, or as the upgrade handed
    // back unsent; b then sends the upgrade again. But a drops a refused
    // connection without reading what b wrote on it, and the reset that
    // can follow may reach b in place of the alert: b cannot tell that
    // from a connection lost after a read the upgrade, and answers 503 at
    // once. Both stages below allow for that 503 and try again, within a
    // bound.
    let b_addr = b.addr;
    let visits = Visits::default();
    // The upgrades a let in, as answered: at the end, the WebSockets a
    // opened. And every answer, shown if the two differ.
    let let_in = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let answers = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let mut tries = 0;
    let took = loop {
        tries += 1;
        // b's heartbeat stops reaching the bucket until a refuses b.
        b.gate.beats.store(false, Ordering::SeqCst);
        let since = Instant::now();
        until_refused("a refusing b", since, HORIZON + SLACK, || {
            visits.ask(a.addr, b_addr)
        })
        .await;

        // The upgrade goes out while a refuses b; b's heartbeat lands
        // right after.
        let asked = Instant::now();
        let ((status, body), retried) = b
            .restore_on_retry(upgrade(b_addr, "/actor/t/on-a/ws"))
            .await;
        let took = asked.elapsed();
        answers
            .lock()
            .unwrap()
            .push(format!("{status} {body} after {took:?} (try {tries})"));
        if status == 101 {
            assert!(retried, "upgrade succeeded without a refusal");
            let_in.fetch_add(1, Ordering::SeqCst);
            break took;
        }
        // Anything but the 503 for a refusal b could not recognise fails
        // at once; so does that 503 every time.
        assert_eq!(
            (status, body.as_str()),
            (503, UNREAD),
            "b's upgrade to a, try {tries}"
        );
        assert!(
            tries < 5,
            "b's upgrade to a was answered 503 {tries} times, in {took:?} the last time: \
             not sent again"
        );
        eprintln!("try {tries}: 503 in {took:?}; trying again");
    };
    eprintln!("101 after {took:?}, try {tries}");
    // Sent again: after b's heartbeat landed, two periods.
    assert!(
        took >= 2 * PERIOD,
        "answered in {took:?}: the first attempt was not refused, the retry not covered"
    );

    // While b's heartbeat stays out of the bucket, the client gets the
    // 503, and only once b waited two periods for a heartbeat that did not
    // land. Until a refuses b again the answer is still 101, and a refusal
    // that reached b as a reset is a 503 at once: so each try is timed,
    // and the stage ends on a 503 that took the two periods. (That b then
    // gives up without sending the upgrade again is not seen from here:
    // a would refuse it too.) A connection that carried a WebSocket
    // never goes back to b's pool. But a handshake a
    // accepted just before b's pin lapsed carries an upgrade a then
    // holds and refuses with its 403: timed from when it was sent, like
    // the rest.
    b.gate.beats.store(false, Ordering::SeqCst);
    let since = Instant::now();
    let seen = (Arc::clone(&let_in), Arc::clone(&answers));
    let (waited, at) = until_refused(
        "b's upgrades refused after the wait",
        since,
        HORIZON + SLACK + 2 * PERIOD,
        move || {
            let (let_in, answers) = (Arc::clone(&seen.0), Arc::clone(&seen.1));
            async move {
                let asked = Instant::now();
                let (status, body) = upgrade(b_addr, "/actor/t/on-a/ws").await;
                let waited = asked.elapsed();
                let hop = upgrade_hop(status, &body, waited);
                let said = format!("{status} {body} after {waited:?}");
                if hop == Hop::Admitted {
                    let_in.fetch_add(1, Ordering::SeqCst);
                }
                answers.lock().unwrap().push(said.clone());
                (hop, said, (hop == Hop::Handshake).then_some(waited))
            }
        },
    )
    .await;
    eprintln!("503 after a wait of {waited:?}, {at:?} after b's heartbeat stopped");
    // b's 503 after a wait says a's handshake refused it, and so would a
    // connection lost later: a itself says what it let in. Every
    // WebSocket it opened is one whose upgrade was answered as let in,
    // and it ran no visit since its count was last compared.
    let opened = opened_on_a(a.addr).await;
    let answers = answers.lock().unwrap().clone();
    assert_eq!(
        opened,
        let_in.load(Ordering::SeqCst),
        "the WebSockets a opened, and the upgrades answered as let in: {answers:#?}"
    );
    let withheld = answers.iter().filter(|a| a.contains(WITHHELD)).count();
    eprintln!("a opened {opened} WebSockets, {withheld} of them with the 101 withheld");
    visits.settled(a.addr).await;
}

/// Two nodes as for the take tests below: `on-a` on `a` and `caller-b` on
/// `b`, `b` reaching `a` by forwarded requests only (its call pool, which
/// takes use, stays empty), and `b`'s heartbeat then kept out of the
/// bucket until `a` refuses `b`'s handshakes.
async fn refused_takes(store: &Arc<dyn ObjectStore>, da: &Path, db: &Path) -> (Node, Node, Visits) {
    let a = node("a", da, store).await;
    let b = node("b", db, store).await;
    for (n, name, at) in [(&a, "on-a", "a"), (&b, "caller-b", "b")] {
        let r = send(n.addr, "GET", &format!("/actor/t/{name}/fired")).await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some(at)),
            "{name}: {}",
            r.body
        );
    }
    let started = Instant::now();
    while send(b.addr, "GET", "/actor/t/on-a/fired")
        .await
        .node
        .as_deref()
        != Some("a")
    {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "b never reached a"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(b.service.doubts_for_tests("a"), (false, false));
    let visits = Visits::default();
    b.gate.beats.store(false, Ordering::SeqCst);
    let since = Instant::now();
    let b_addr = b.addr;
    until_refused("a refusing b", since, HORIZON + SLACK, || {
        visits.ask(a.addr, b_addr)
    })
    .await;
    (a, b, visits)
}

/// The pause before a take refused at the handshake or answered `503` is
/// sent again (`TAKE_RETRY_PAUSE`).
const TAKE_RETRY_PAUSE: Duration = Duration::from_millis(250);

/// How long a move's take is sent again after a `503` or a refused
/// handshake (`TAKE_RETRY_FOR`).
const TAKE_RETRY_FOR: Duration = Duration::from_secs(2);

/// The longest a take may be sent again: its 10 s (`TAKE_TIMEOUT`), of
/// which the last second sends no try.
const TAKE_RETRY_MOST: Duration = Duration::from_secs(9);

/// Issue #655: as for the call above, `a` refuses `b`'s handshake for a
/// moment while `b` is fine (`a` restarted, or `b`'s heartbeat aged out
/// in `a`'s view under load), and `b` asks `a` to take an actor, as a
/// move or a cold socket does. `a` never read the take: it is not ready,
/// it did not fail. `b` sends it again, newly signed, as after a `503`,
/// and `a` takes the actor once `b`'s heartbeat is live there; `a` is
/// neither suspected nor backed off. (Before: `Failed`, and `a`
/// suspected and backed off as a move's target.)
#[tokio::test(flavor = "multi_thread")]
async fn a_take_refused_at_the_handshake_is_sent_again_once_the_mover_is_live() {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_env_filter("wasmkeep_server=debug")
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b, visits) = refused_takes(&store, da.path(), db.path()).await;

    // The take goes out while a refuses b; b's heartbeat lands right
    // after.
    let asked = Instant::now();
    let mover = b.service.clone();
    // Retried for as long as a take may be, not a move's 2 s: b's
    // heartbeat must land and a must read it within the retries, which
    // takes a few periods here and can take more than a second on a slow
    // runner. What a move does once its 2 s are out is the next test's.
    let take = tokio::spawn(async move {
        mover
            .move_take_for_tests("a", "t", "on-a", TAKE_RETRY_MOST)
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    b.gate.beats.store(true, Ordering::SeqCst);
    let answer = take.await.unwrap();
    let took = asked.elapsed();
    assert_eq!(
        (answer.as_str(), b.service.doubts_for_tests("a")),
        ("Held", (false, false)),
        "b's take, answered in {took:?}; a suspected, backed off on b"
    );
    // Sent again: the first try was refused.
    assert!(
        took >= TAKE_RETRY_PAUSE,
        "answered in {took:?}: the first try was not refused, the retry not covered"
    );
    let r = send(a.addr, "GET", "/actor/t/on-a/fired").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    visits.settled(a.addr).await;
}

/// Issue #642: the first handshake alone can outlast the retry window.
/// Advance the mover's timer while its take is pending, without aging the
/// wall-clock heartbeats or depending on a slow runner.
#[tokio::test]
async fn a_slow_handshake_refusal_still_gives_the_mover_time_to_retry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b, visits) = refused_takes(&store, da.path(), db.path()).await;

    let take = b
        .service
        .move_take_for_tests("a", "t", "on-a", TAKE_RETRY_FOR);
    tokio::pin!(take);
    tokio::time::pause();
    assert!(futures_util::poll!(&mut take).is_pending());
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();

    // Keep b out through the first refusal, then let a read its heartbeat.
    if let Ok(answer) = tokio::time::timeout(TAKE_RETRY_PAUSE, &mut take).await {
        panic!(
            "take ended before retry: {answer}, doubts: {:?}",
            b.service.doubts_for_tests("a")
        );
    }
    b.gate.beats.store(true, Ordering::SeqCst);
    assert_eq!(take.await, "Held");
    assert_eq!(b.service.doubts_for_tests("a"), (false, false));
    visits.settled(a.addr).await;
}

/// As above, with `b`'s heartbeat kept out of the bucket: every try is
/// refused at the handshake, for the take's retries (about two seconds),
/// and the take ends `Unavailable`. `a` is backed off as a move's target
/// for a heartbeat horizon, not suspected. (Before: `Failed` at the first
/// try, and `a` suspected.)
#[tokio::test(flavor = "multi_thread")]
async fn a_take_refused_at_every_handshake_leaves_its_target_backed_off_not_suspected() {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_env_filter("wasmkeep_server=debug")
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b, visits) = refused_takes(&store, da.path(), db.path()).await;

    let asked = Instant::now();
    let answer = b
        .service
        .move_take_for_tests("a", "t", "on-a", TAKE_RETRY_FOR)
        .await;
    let took = asked.elapsed();
    let doubts = b.service.doubts_for_tests("a");
    b.gate.beats.store(true, Ordering::SeqCst);
    assert!(
        answer.starts_with("Unavailable(")
            && answer.contains("refused this node's certificate")
            && (Duration::from_millis(1_500)..Duration::from_secs(4)).contains(&took)
            && doubts == (false, true),
        "b's take, answered in {took:?} (the take's retries: about 2 s): {answer}; \
         a (suspected, backed off) on b: {doubts:?}"
    );
    visits.settled(a.addr).await;
}

/// ADR 0020, amendment of 2026-11-14: a node trusts a peer's pin on the
/// strength of its latest read of the peer's heartbeat, a listing of
/// `nodes/` or one read of that object, never on when it last listed.
/// With every listing of `nodes/` failing and reads still answered (a
/// store that throttles LIST), `a` keeps reaching `b` over TLS for many
/// horizons and many due listings. Before the fix, a failed scheduled
/// listing was tried again every period instead of the reads, so `a`
/// read nothing and stopped trusting `b` one horizon later.
#[tokio::test(flavor = "multi_thread")]
async fn trust_is_renewed_by_reads_while_listings_fail() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store).await;
    let b = node("b", db.path(), &store).await;
    let r = send(b.addr, "GET", "/actor/t/on-b/fired").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    let started = Instant::now();
    while send(a.addr, "GET", "/actor/t/on-b/fired")
        .await
        .node
        .as_deref()
        != Some("b")
    {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a never reached b"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    a.gate.lists_nodes.store(false, Ordering::SeqCst);
    // Ten horizons, and two listings due (one every ten periods), each
    // failing.
    let until = Instant::now() + 10 * HORIZON;
    while Instant::now() < until {
        let r = send(a.addr, "GET", "/actor/t/on-b/fired").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("b")),
            "a stopped reaching b while only its listings failed: {}",
            r.body
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(b);
}
