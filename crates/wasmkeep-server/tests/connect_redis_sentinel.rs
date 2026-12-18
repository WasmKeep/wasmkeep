//! Redis and Valkey through Sentinel (ADR 0032, section 4): a binding with
//! `mode = "sentinel"` and `master` asks the URL's sentinels for the
//! primary, checks the address they give against the connection policy
//! before it dials it, confirms the primary's role, and moves to a new
//! primary after a failover.
//!
//! Two kinds of tests:
//!
//! - Against scripted sentinels and servers this file starts (always
//!   run): a sentinel naming a primary outside the allowed connections is
//!   refused and the primary never dialled; a replica is not kept; a
//!   `READONLY` answer moves the binding to the primary the sentinels name
//!   next; a sentinel without a password is asked without one; no address
//!   a sentinel gives reaches the guest or a log line.
//! - Against a real primary, its replica and three sentinels, gated on
//!   `WASMKEEP_TEST_REDIS_SENTINEL` (the binding's URL, its hosts the
//!   sentinels) and `WASMKEEP_TEST_REDIS_SENTINEL_MASTER` (the name they
//!   monitor; `scripts/connect-suites.sh` starts them): calls, a failover
//!   under calls with no acknowledged write lost, and a primary outside
//!   the policy refused. They share the servers, and a failover swaps the
//!   roles: nextest runs them one at a time (`.config/nextest.toml`), and
//!   each asks the sentinels which server is the primary.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::{Connection, RedisMode};
use wasmkeep_server::connect::{AllowConnection, ConnectPolicy};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

fn sentinel_mode(master: &str) -> Option<RedisMode> {
    Some(RedisMode::Sentinel {
        master: master.to_owned(),
    })
}

fn connection(mode: Option<RedisMode>) -> Connection {
    Connection {
        kind: "redis".into(),
        pool: 4,
        max_rows: 1000,
        max_bytes: 1 << 20,
        classes: BTreeSet::from(["rd".to_owned()]),
        read_only: false,
        pooler: None,
        mode,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
    }
}

struct Node {
    addr: SocketAddr,
    _service: ActorService,
}

/// A node whose bindings are `(name, url, mode)`, allowing `allow`.
async fn start(
    data: &Path,
    bindings: &[(&str, String, Option<RedisMode>)],
    allow: &[String],
) -> Node {
    start_scoped(data, bindings, allow, &[]).await
}

/// [`start`], every binding narrowed to `scope` (its `allow-connection`,
/// #627) when it is not empty.
async fn start_scoped(
    data: &Path,
    bindings: &[(&str, String, Option<RedisMode>)],
    allow: &[String],
    scope: &[SocketAddr],
) -> Node {
    capture_logs();
    let wasm = guests::build_guest("tests/guests/redis-actor", "redis_actor");
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 64,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let mut config = ActorConfig::new(data);
    config.app = "shop".to_owned();
    config.wall_per_event = Duration::from_secs(30);
    config.connect = ConnectPolicy::allowing(
        allow
            .iter()
            .map(|a| a.parse::<AllowConnection>().unwrap())
            .collect(),
    );
    config.connection_urls = bindings
        .iter()
        .map(|(n, u, _)| ((*n).to_owned(), u.clone()))
        .collect();
    let mut scope: Vec<AllowConnection> = scope
        .iter()
        .map(|a| format!("[{}/32]:{}", a.ip(), a.port()).parse().unwrap())
        .collect();
    scope.sort_by_key(ToString::to_string);
    config.connections = bindings
        .iter()
        .map(|(n, _, m)| {
            (
                (*n).to_owned(),
                Connection {
                    allow_connection: scope.clone(),
                    ..connection(m.clone())
                },
            )
        })
        .collect();
    let service = ActorService::new(runtime, config, vec![("rd".into(), component, wasm)]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop);
    tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));
    Node {
        addr,
        _service: service,
    }
}

/// Everything the node logs, at every level, for the address scan.
fn logs() -> &'static Mutex<Vec<u8>> {
    static LOGS: OnceLock<Mutex<Vec<u8>>> = OnceLock::new();
    LOGS.get_or_init(Mutex::default)
}

struct LogWriter;

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        logs().lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capture_logs() {
    let _ = tracing_subscriber::fmt()
        .with_writer(|| LogWriter)
        .with_env_filter(tracing_subscriber::EnvFilter::new(
            "warn,wasmkeep_server=trace,wasmkeep_runtime=trace,wasmkeep_storage=trace,\
             wasmkeep_cluster=trace,wasmkeep_wit=trace",
        ))
        .with_ansi(false)
        .try_init();
}

/// POSTs `body` to `/actor/rd/NAME/ROUTE`; the answer's body.
async fn post(node: &Node, actor: &str, route: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(node.addr).await.unwrap();
    let req = format!(
        "POST /actor/rd/{actor}/{route} HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut out = String::new();
        let mut rest = body;
        while let Some((size, after)) = rest.split_once("\r\n") {
            let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
            if n == 0 {
                break;
            }
            out.push_str(&after[..n.min(after.len())]);
            rest = after.get(n + 2..).unwrap_or("");
        }
        out
    } else {
        body.to_owned()
    };
    body.trim_end().to_owned()
}

fn lines(cmds: &[Vec<String>]) -> String {
    cmds.iter()
        .map(|c| c.join("\n"))
        .collect::<Vec<_>>()
        .join("\n;;\n")
}

fn words(w: &[&str]) -> Vec<String> {
    w.iter().map(|s| (*s).to_owned()).collect()
}

/// A tag of this test's own, for keys.
fn tag(prefix: &str) -> String {
    format!(
        "{prefix}{}x{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    )
}

/// The address of a server as the guest must never see it.
fn hidden(addr: SocketAddr) -> String {
    format!(":{}", addr.port())
}

fn allow(addrs: &[SocketAddr]) -> Vec<String> {
    addrs
        .iter()
        .map(|a| format!("{}:{}", a.ip(), a.port()))
        .collect()
}

// ---------------------------------------------------------------------
// Scripted sentinels and servers
// ---------------------------------------------------------------------

/// One command from a client, as RESP2 bulk strings; `None` at the end.
async fn command(r: &mut BufReader<TcpStream>) -> Option<Vec<String>> {
    let mut line = String::new();
    if r.read_line(&mut line).await.ok()? == 0 {
        return None;
    }
    let n: usize = line.trim_end().strip_prefix('*')?.parse().ok()?;
    let mut out = Vec::new();
    for _ in 0..n {
        line.clear();
        r.read_line(&mut line).await.ok()?;
        let len: usize = line.trim_end().strip_prefix('$')?.parse().ok()?;
        let mut body = vec![0u8; len + 2];
        r.read_exact(&mut body).await.ok()?;
        out.push(String::from_utf8_lossy(&body[..len]).into_owned());
    }
    Some(out)
}

type Script = Arc<dyn Fn(&[String]) -> String + Send + Sync>;

/// A scripted server on 127.0.0.1: what it answers each command (its
/// script can be replaced), how many connections it accepted, and every
/// command it was sent.
struct Scripted {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    script: Arc<Mutex<Script>>,
    seen: Arc<Mutex<Vec<Vec<String>>>>,
}

impl Scripted {
    fn set(&self, script: impl Fn(&[String]) -> String + Send + Sync + 'static) {
        *self.script.lock().unwrap() = Arc::new(script);
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    fn saw(&self, word: &str) -> bool {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.iter().any(|w| w.eq_ignore_ascii_case(word)))
    }
}

async fn scripted(script: impl Fn(&[String]) -> String + Send + Sync + 'static) -> Scripted {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let script: Arc<Mutex<Script>> = Arc::new(Mutex::new(Arc::new(script)));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (count, s, log) = (
        Arc::clone(&accepted),
        Arc::clone(&script),
        Arc::clone(&seen),
    );
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            let (s, log) = (Arc::clone(&s), Arc::clone(&log));
            tokio::spawn(async move {
                let mut r = BufReader::new(stream);
                while let Some(cmd) = command(&mut r).await {
                    log.lock().unwrap().push(cmd.clone());
                    let answer = Arc::clone(&*s.lock().unwrap());
                    let out = answer(&cmd);
                    if r.get_mut().write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Scripted {
        addr,
        accepted,
        script,
        seen,
    }
}

fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

fn upper(cmd: &[String]) -> Vec<String> {
    cmd.iter().map(|w| w.to_ascii_uppercase()).collect()
}

/// A sentinel that names `primary` for `mymaster` (nil for any other
/// name), and takes any password.
fn sentinel_naming(primary: SocketAddr) -> impl Fn(&[String]) -> String + Send + Sync + 'static {
    move |cmd| {
        let u = upper(cmd);
        match u.first().map(String::as_str) {
            Some("AUTH") => "+OK\r\n".into(),
            Some("PING") => "+PONG\r\n".into(),
            Some("SENTINEL") if u.get(1).map(String::as_str) == Some("GET-MASTER-ADDR-BY-NAME") => {
                if cmd.get(2).map(String::as_str) == Some("mymaster") {
                    format!(
                        "*2\r\n{}{}",
                        bulk(&primary.ip().to_string()),
                        bulk(&primary.port().to_string())
                    )
                } else {
                    "*-1\r\n".into()
                }
            }
            _ => "-ERR unknown command\r\n".into(),
        }
    }
}

/// A data server answering `ROLE` as `role`, `SET` with `set`, and `GET`
/// with `v`.
fn server(role: &'static str, set: &'static str) -> impl Fn(&[String]) -> String + Send + Sync {
    move |cmd| match upper(cmd).first().map(String::as_str) {
        Some("AUTH") => "+OK\r\n".into(),
        Some("PING") => "+PONG\r\n".into(),
        Some("ROLE") => format!("*3\r\n{}:0\r\n*0\r\n", bulk(role)),
        Some("SET") => set.into(),
        Some("GET") => bulk("v"),
        _ => "+OK\r\n".into(),
    }
}

/// Every address a sentinel names is checked before it is dialled: one
/// outside the policy is refused and never dialled, and a second sentinel
/// naming an allowed primary is followed instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_sentinel_naming_a_primary_outside_the_policy_is_refused_and_never_dialled() {
    let outside = scripted(server("master", "+OK\r\n")).await;
    let inside = scripted(server("master", "+OK\r\n")).await;
    let s1 = scripted(sentinel_naming(outside.addr)).await;
    let s2 = scripted(sentinel_naming(inside.addr)).await;
    let dir = tempfile::tempdir().unwrap();
    let node = start(
        dir.path(),
        &[
            // Only `s1`, which names a primary outside the policy.
            (
                "one",
                format!("redis://{}", s1.addr),
                sentinel_mode("mymaster"),
            ),
            // `s1` then `s2`, which names one inside it.
            (
                "two",
                format!("redis://{},{}", s1.addr, s2.addr),
                sentinel_mode("mymaster"),
            ),
        ],
        &allow(&[s1.addr, s2.addr, inside.addr]),
    )
    .await;

    let e = post(&node, "x", "command?b=one", "GET\nk").await;
    assert!(e.contains("NotAllowed") && e.contains("outside"), "{e}");
    let p = post(&node, "x", "pipeline?b=one", "GET\nk\n;;\nGET\nj").await;
    assert!(p.contains("NotAllowed") && p.contains("outside"), "{p}");
    let a = post(&node, "x", "atomic?b=one", "SET\nk\n1").await;
    assert!(a.contains("NotAllowed") && a.contains("outside"), "{a}");
    for answer in [&e, &p, &a] {
        assert!(!answer.contains(&hidden(outside.addr)), "{answer}");
    }
    assert_eq!(outside.accepted(), 0, "the primary outside was dialled");

    let ok = post(&node, "x", "command?b=two", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    assert_eq!(outside.accepted(), 0, "the primary outside was dialled");
    assert!(inside.saw("ROLE"), "the primary's role was not checked");
    // The sentinels get their question only: no data command.
    for s in [&s1, &s2] {
        assert!(!s.saw("GET") && !s.saw("SET"), "a sentinel got a command");
    }
    let logged = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    assert!(
        !logged.contains(&hidden(outside.addr)) && !logged.contains(&hidden(inside.addr)),
        "a primary's port was logged"
    );
}

/// #627: the node's policy admits every server here, but the binding's own
/// `allow-connection` leaves out the primary `s1` names. That primary is
/// never dialled, so it never receives the binding's password, and the
/// call answers `not-allowed` naming the binding and the key, never the
/// address. A sentinel naming one inside the set is followed.
#[tokio::test(flavor = "multi_thread")]
async fn a_primary_outside_the_bindings_allow_connection_never_gets_its_credentials() {
    let outside = scripted(server("master", "+OK\r\n")).await;
    let inside = scripted(server("master", "+OK\r\n")).await;
    let s1 = scripted(sentinel_naming(outside.addr)).await;
    let s2 = scripted(sentinel_naming(inside.addr)).await;
    let dir = tempfile::tempdir().unwrap();
    let node = start_scoped(
        dir.path(),
        &[
            (
                "one",
                format!("redis://:pw@{}", s1.addr),
                sentinel_mode("mymaster"),
            ),
            (
                "two",
                format!("redis://:pw@{},{}", s1.addr, s2.addr),
                sentinel_mode("mymaster"),
            ),
        ],
        // The node opens all four.
        &allow(&[s1.addr, s2.addr, inside.addr, outside.addr]),
        // The bindings, all but `outside`.
        &[s1.addr, s2.addr, inside.addr],
    )
    .await;

    for route in ["command?b=one", "pipeline?b=one", "atomic?b=one"] {
        let e = post(&node, "x", route, "GET\nk").await;
        assert!(
            e.contains("NotAllowed")
                && e.contains("connection one")
                && e.contains("allow-connection"),
            "{route}: {e}"
        );
        assert!(!e.contains(&hidden(outside.addr)), "{e}");
    }
    assert_eq!(
        outside.accepted(),
        0,
        "the primary outside the binding was dialled"
    );
    assert!(!outside.saw("AUTH"));

    let ok = post(&node, "x", "command?b=two", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    assert_eq!(
        outside.accepted(),
        0,
        "the primary outside the binding was dialled"
    );
    let logged = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    assert!(
        !logged.contains(&hidden(outside.addr)),
        "a primary's port was logged"
    );
}

/// #627: a sentinel gets the URL's credentials too, so one outside the
/// binding's own `allow-connection` is never asked, even though the
/// node's policy admits it. With no other sentinel the call answers
/// `not-allowed` naming the binding and the key.
#[tokio::test(flavor = "multi_thread")]
async fn a_sentinel_outside_the_bindings_allow_connection_is_never_asked() {
    let primary = scripted(server("master", "+OK\r\n")).await;
    let s1 = scripted(sentinel_naming(primary.addr)).await;
    let s2 = scripted(sentinel_naming(primary.addr)).await;
    let dir = tempfile::tempdir().unwrap();
    let node = start_scoped(
        dir.path(),
        &[
            (
                "one",
                format!("redis://:pw@{}", s1.addr),
                sentinel_mode("mymaster"),
            ),
            (
                "two",
                format!("redis://:pw@{},{}", s1.addr, s2.addr),
                sentinel_mode("mymaster"),
            ),
        ],
        &allow(&[s1.addr, s2.addr, primary.addr]),
        &[s2.addr, primary.addr],
    )
    .await;

    let e = post(&node, "x", "command?b=one", "GET\nk").await;
    assert!(
        e.contains("NotAllowed") && e.contains("connection one") && e.contains("allow-connection"),
        "{e}"
    );
    assert!(!e.contains(&hidden(s1.addr)), "{e}");
    let ok = post(&node, "x", "command?b=two", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    assert_eq!(s1.accepted(), 0, "a sentinel outside the binding was asked");

    // The sentinel inside the list stops answering: that is no answer,
    // not a refusal, and the primary it named stands through the
    // background questions.
    s2.set(|_| "-ERR busy\r\n".into());
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    let ok = post(&node, "x", "command?b=two", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let ok = post(&node, "x", "command?b=two", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    assert_eq!(s1.accepted(), 0, "a sentinel outside the binding was asked");
}

/// A loopback listener with a full accept queue: a connect to it waits
/// (its SYN dropped, retried a second later) until the queue is emptied.
async fn stalled() -> (SocketAddr, TcpListener, Vec<TcpStream>) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut fillers = Vec::new();
    for _ in 0..16 {
        match tokio::time::timeout(Duration::from_millis(300), TcpStream::connect(addr)).await {
            Ok(Ok(s)) => fillers.push(s),
            _ => break,
        }
    }
    (addr, listener, fillers)
}

/// #627: a sentinel whose connect was under way when the binding's list
/// changed to leave it out never gets the URL's credentials: the socket
/// that opens after is closed unused.
#[tokio::test(flavor = "multi_thread")]
async fn a_sentinel_connect_under_way_when_the_list_changes_sends_no_auth() {
    let primary = scripted(server("master", "+OK\r\n")).await;
    let (stuck, listener, fillers) = stalled().await;
    let dir = tempfile::tempdir().unwrap();
    let node = start_scoped(
        dir.path(),
        &[(
            "one",
            format!("redis://:pw@{stuck}"),
            sentinel_mode("mymaster"),
        )],
        &allow(&[stuck, primary.addr]),
        &[stuck, primary.addr],
    )
    .await;
    let calling = {
        let probe = Node {
            addr: node.addr,
            _service: node._service.clone(),
        };
        tokio::spawn(async move { post(&probe, "x", "command?b=one", "GET\nk").await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut narrowed = connection(sentinel_mode("mymaster"));
    narrowed.allow_connection = vec![
        format!("[{}/32]:{}", primary.addr.ip(), primary.addr.port())
            .parse()
            .unwrap(),
    ];
    node._service
        .apply_connections(std::collections::BTreeMap::from([(
            "one".to_owned(),
            narrowed,
        )]));
    drop(fillers);
    let until = tokio::time::Instant::now() + Duration::from_millis(2_500);
    let mut got = Vec::new();
    while let Ok(Ok((mut s, _))) = tokio::time::timeout_at(until, listener.accept()).await {
        let mut buf = [0u8; 1024];
        if let Ok(Ok(n)) = tokio::time::timeout_at(until, s.read(&mut buf)).await {
            got.extend_from_slice(&buf[..n]);
        }
    }
    assert!(
        got.is_empty(),
        "the sentinel got {:?}",
        String::from_utf8_lossy(&got)
    );
    let _ = calling.await;
}

/// #627: a deploy that narrows a binding revokes what its old pool holds.
/// A background question to the sentinels already under way when the new
/// list applies (the first sentinel silent, so it moves on to the next)
/// never dials a sentinel the new list leaves out.
#[tokio::test(flavor = "multi_thread")]
async fn a_sentinel_question_under_way_stops_at_a_narrowed_list() {
    let primary = scripted(server("master", "+OK\r\n")).await;
    let s1 = scripted(sentinel_naming(primary.addr)).await;
    let s2 = scripted(sentinel_naming(primary.addr)).await;
    let dir = tempfile::tempdir().unwrap();
    let bindings = [(
        "one",
        format!("redis://:pw@{},{}", s1.addr, s2.addr),
        sentinel_mode("mymaster"),
    )];
    let node = start_scoped(
        dir.path(),
        &bindings,
        &allow(&[s1.addr, s2.addr, primary.addr]),
        &[s1.addr, s2.addr, primary.addr],
    )
    .await;
    let ok = post(&node, "x", "command?b=one", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    assert_eq!(s2.accepted(), 0, "s1 answered first");
    // `s1` goes silent; past the refresh period a call starts a question
    // in the background, which waits on `s1` before it tries `s2`.
    s1.set(|_| String::new());
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    let ok = post(&node, "x", "command?b=one", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    // The list narrows to the primary alone: neither sentinel may be
    // dialled any more.
    let mut narrowed = connection(sentinel_mode("mymaster"));
    narrowed.allow_connection = vec![
        format!("[{}/32]:{}", primary.addr.ip(), primary.addr.port())
            .parse()
            .unwrap(),
    ];
    node._service
        .apply_connections(std::collections::BTreeMap::from([(
            "one".to_owned(),
            narrowed,
        )]));
    tokio::time::sleep(Duration::from_millis(4_000)).await;
    assert_eq!(
        s2.accepted(),
        0,
        "the old pool's question dialled a sentinel the new list leaves out"
    );
}

/// A server that is not the primary is not kept: `ROLE` at the handshake,
/// and `READONLY` on a pooled connection, send the binding back to its
/// sentinels, which name the new primary.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_is_never_kept_and_the_sentinels_are_asked_again() {
    let replica = scripted(server("slave", "+OK\r\n")).await;
    let primary = scripted(server("master", "+OK\r\n")).await;
    let next = scripted(server("master", "+OK\r\n")).await;
    let s = scripted(sentinel_naming(replica.addr)).await;
    let dir = tempfile::tempdir().unwrap();
    let node = start(
        dir.path(),
        &[(
            "cache",
            format!("redis://{}", s.addr),
            sentinel_mode("mymaster"),
        )],
        &allow(&[s.addr, replica.addr, primary.addr, next.addr]),
    )
    .await;

    // The sentinel names a replica: no connection is kept, nothing ran.
    let e = post(&node, "x", "command", "SET\nk\n1").await;
    assert!(e.contains("Unavailable"), "{e}");
    assert!(!replica.saw("SET"), "a command reached the replica");

    // The sentinels name the primary: the binding goes there.
    s.set(sentinel_naming(primary.addr));
    let mut answered = String::new();
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        answered = post(&node, "x", "command", "SET\nk\n1").await;
        if answered == "Status(\"OK\")" {
            break;
        }
    }
    assert_eq!(answered, "Status(\"OK\")");
    assert!(!replica.saw("SET"), "a command reached the replica");

    // It becomes a replica under the binding (its role not asked again
    // yet): the write is the server's error (it did not run), the
    // connection is closed, and the next call goes to the primary the
    // sentinels name now.
    primary.set(server(
        "master",
        "-READONLY You can't write against a read only replica.\r\n",
    ));
    s.set(sentinel_naming(next.addr));
    let e = post(&node, "x", "command", "SET\nk\n2").await;
    assert!(e.contains("Server") && e.contains("READONLY"), "{e}");
    let mut answered = String::new();
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        answered = post(&node, "x", "command", "SET\nk\n3").await;
        if answered == "Status(\"OK\")" {
            break;
        }
    }
    assert_eq!(answered, "Status(\"OK\")");
    assert!(next.saw("SET"));
    let before = primary.accepted();
    // Never back to the old one.
    for _ in 0..5 {
        assert_eq!(
            post(&node, "x", "command", "SET\nk\n4").await,
            "Status(\"OK\")"
        );
    }
    assert_eq!(primary.accepted(), before);
}

/// One URL's credentials for the sentinels and the servers; a sentinel
/// that has no password is asked without one. A name the sentinels do
/// not monitor answers `unavailable`.
#[tokio::test(flavor = "multi_thread")]
async fn a_sentinel_without_a_password_is_asked_without_one() {
    let primary = scripted(server("master", "+OK\r\n")).await;
    let named = sentinel_naming(primary.addr);
    let s = scripted(move |cmd| {
        if upper(cmd).first().map(String::as_str) == Some("AUTH") {
            "-ERR AUTH <password> called without any password configured for the default \
             user. Are you sure your configuration is correct?\r\n"
                .into()
        } else {
            named(cmd)
        }
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let node = start(
        dir.path(),
        &[
            (
                "cache",
                format!("redis://:s3cr3t-pw@{}", s.addr),
                sentinel_mode("mymaster"),
            ),
            (
                "other",
                format!("redis://:s3cr3t-pw@{}", s.addr),
                sentinel_mode("another"),
            ),
        ],
        &allow(&[s.addr, primary.addr]),
    )
    .await;
    let ok = post(&node, "x", "command", "GET\nk").await;
    assert_eq!(ok, format!("Bulk({:?})", b"v".to_vec()));
    // The primary got the password.
    assert!(primary.saw("s3cr3t-pw"));
    let e = post(&node, "x", "command?b=other", "GET\nk").await;
    assert!(
        e.contains("Unavailable") && e.contains("no sentinel"),
        "{e}"
    );
    assert!(!e.contains("s3cr3t-pw"));
    let logged = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    assert!(!logged.contains("s3cr3t-pw"), "the password was logged");
}

// ---------------------------------------------------------------------
// Against a real primary, its replica and three sentinels
// ---------------------------------------------------------------------

/// The suite's URL (its hosts the sentinels), the name they monitor, the
/// sentinels' addresses and the password; `None` when not configured.
fn real() -> Option<(String, String, Vec<SocketAddr>, String)> {
    let url = std::env::var("WASMKEEP_TEST_REDIS_SENTINEL").ok()?;
    let master = std::env::var("WASMKEEP_TEST_REDIS_SENTINEL_MASTER").ok()?;
    let rest = url.strip_prefix("redis://").expect("a redis:// URL");
    let (password, hosts) = match rest.rsplit_once('@') {
        Some((auth, hosts)) => (
            auth.rsplit_once(':')
                .map_or(String::new(), |(_, p)| p.to_owned()),
            hosts,
        ),
        None => (String::new(), rest),
    };
    let hosts = hosts.split('/').next().unwrap();
    let sentinels = hosts
        .split(',')
        .map(|h| {
            std::net::ToSocketAddrs::to_socket_addrs(h)
                .unwrap()
                .next()
                .unwrap()
        })
        .collect();
    Some((url, master, sentinels, password))
}

macro_rules! real_or_skip {
    () => {
        match real() {
            Some(c) => c,
            None => {
                eprintln!(
                    "WASMKEEP_TEST_REDIS_SENTINEL and WASMKEEP_TEST_REDIS_SENTINEL_MASTER are \
                     not set: skipped"
                );
                return;
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq)]
enum R {
    S(String),
    I(i64),
    E(String),
    Nil,
    A(Vec<R>),
}

/// One RESP2 reply; `None` when the connection closed first (a failover
/// drops a server's clients).
fn read_r<'a, B: tokio::io::AsyncBufRead + Unpin + Send>(
    r: &'a mut B,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<R>> + Send + 'a>> {
    Box::pin(async move {
        let mut line = String::new();
        r.read_line(&mut line).await.ok()?;
        let line = line.trim_end();
        let (tag, rest) = line.split_at_checked(1)?;
        Some(match tag {
            "+" => R::S(rest.into()),
            "-" => R::E(rest.into()),
            ":" => R::I(rest.parse().unwrap()),
            "$" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return Some(R::Nil);
                }
                let mut body = vec![0u8; usize::try_from(n).unwrap() + 2];
                r.read_exact(&mut body).await.ok()?;
                R::S(String::from_utf8_lossy(&body[..body.len() - 2]).into_owned())
            }
            "*" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return Some(R::Nil);
                }
                let mut out = Vec::new();
                for _ in 0..n {
                    out.push(read_r(r).await?);
                }
                R::A(out)
            }
            _ => panic!("not RESP2: {line}"),
        })
    })
}

/// A connection the server closed before its reply (a failover drops
/// clients) is no reply, never a panic.
#[tokio::test]
async fn a_closed_connection_is_no_reply() {
    assert_eq!(read_r(&mut &b""[..]).await, None);
    assert_eq!(read_r(&mut &b"*2\r\n+OK\r\n"[..]).await, None);
    assert_eq!(
        read_r(&mut &b"*1\r\n+OK\r\n"[..]).await,
        Some(R::A(vec![R::S("OK".into())]))
    );
}

/// One command sent straight to `addr`, after `AUTH` when there is a
/// password; its reply. Bounded: a server that does not answer is an
/// error reply.
async fn resp(addr: SocketAddr, password: &str, args: &[&str]) -> R {
    let asked = async {
        let stream = TcpStream::connect(addr).await.ok()?;
        let mut stream = BufReader::new(stream);
        let mut out = Vec::new();
        let mut send = |args: &[&str]| {
            out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
            for a in args {
                out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
            }
        };
        if !password.is_empty() {
            send(&["AUTH", password]);
        }
        send(args);
        stream.get_mut().write_all(&out).await.ok()?;
        if !password.is_empty() {
            read_r(&mut stream).await?;
        }
        read_r(&mut stream).await
    };
    match tokio::time::timeout(Duration::from_secs(5), asked).await {
        Ok(Some(r)) => r,
        _ => R::E("no answer".into()),
    }
}

/// The primary the first sentinel that answers names.
async fn primary_of(sentinels: &[SocketAddr], password: &str, master: &str) -> SocketAddr {
    for s in sentinels {
        if let R::A(a) = resp(
            *s,
            password,
            &["SENTINEL", "get-master-addr-by-name", master],
        )
        .await
            && let [R::S(host), R::S(port)] = a.as_slice()
        {
            return format!("{host}:{port}").parse().unwrap();
        }
    }
    panic!("no sentinel named the primary");
}

#[tokio::test(flavor = "multi_thread")]
async fn calls_go_to_the_primary_the_sentinels_name() {
    let (url, master, sentinels, password) = real_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = start(
        dir.path(),
        &[("cache", url.clone(), sentinel_mode(&master))],
        &["127.0.0.1".to_owned()],
    )
    .await;
    let t = tag("calls");
    let key = format!("{t}:k");
    assert_eq!(
        post(&node, "a", "command", &format!("SET\n{key}\nv1")).await,
        "Status(\"OK\")"
    );
    let primary = primary_of(&sentinels, &password, &master).await;
    assert_eq!(
        resp(primary, &password, &["GET", &key]).await,
        R::S("v1".into())
    );
    let pipeline = lines(&[
        words(&["INCR", &format!("{t}:n")]),
        words(&["INCR", &format!("{t}:n")]),
        words(&["GET", &key]),
    ]);
    assert_eq!(
        post(&node, "a", "pipeline", &pipeline).await,
        format!("Integer(1)\nInteger(2)\nBulk({:?})", b"v1".to_vec())
    );
    let block = lines(&[
        words(&["SET", &format!("{t}:a"), "1"]),
        words(&["INCR", &format!("{t}:a")]),
    ]);
    assert_eq!(
        post(&node, "a", "atomic", &block).await,
        "Status(\"OK\")\nInteger(2)"
    );
    let logged = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    assert!(
        !logged.contains(&hidden(primary)),
        "the primary's port was logged"
    );
    assert!(
        password.is_empty() || !logged.contains(&password),
        "the password was logged"
    );
}

/// A primary the sentinels name outside the allowed connections (only
/// the sentinels are allowed): refused, never followed.
#[tokio::test(flavor = "multi_thread")]
async fn a_real_primary_outside_the_policy_is_refused() {
    let (url, master, sentinels, password) = real_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = start(
        dir.path(),
        &[("cache", url, sentinel_mode(&master))],
        &allow(&sentinels),
    )
    .await;
    let e = post(&node, "a", "command", "GET\nk").await;
    assert!(e.contains("NotAllowed") && e.contains("outside"), "{e}");
    let primary = primary_of(&sentinels, &password, &master).await;
    assert!(!e.contains(&hidden(primary)), "{e}");
}

/// What a writer saw.
#[derive(Default)]
struct Writes {
    /// The keys whose `SET` was acknowledged, and their values.
    acked: Vec<(String, String)>,
    /// Acknowledged after the sentinels named the new primary.
    acked_after: usize,
}

/// A failover under calls: the old primary's writes paused and its
/// replica caught up, the sentinels told to fail over; the binding moves
/// to the new primary without a restart, and every write it acknowledged
/// is on the new primary. (Sentinel's replication is asynchronous: a
/// write the old primary took after the replica stopped following it
/// would be lost by Redis whatever the client; the pause makes the test
/// about the connector.)
#[tokio::test(flavor = "multi_thread")]
async fn a_failover_under_calls_loses_no_acknowledged_write() {
    let (url, master, sentinels, password) = real_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        start(
            dir.path(),
            &[("cache", url, sentinel_mode(&master))],
            &["127.0.0.1".to_owned()],
        )
        .await,
    );
    let old = primary_of(&sentinels, &password, &master).await;
    let t = tag("failover");
    let stop = Arc::new(AtomicBool::new(false));
    let switched = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..2 {
        let (node, stop, switched, t) = (
            Arc::clone(&node),
            Arc::clone(&stop),
            Arc::clone(&switched),
            t.clone(),
        );
        writers.push(tokio::spawn(async move {
            let mut seen = Writes::default();
            let mut i = 0;
            while !stop.load(Ordering::SeqCst) {
                i += 1;
                let (key, value) = (format!("{t}:{w}:{i}"), format!("v{i}"));
                let after = switched.load(Ordering::SeqCst);
                let answer = post(
                    &node,
                    "w",
                    "command?ms=1000",
                    &format!("SET\n{key}\n{value}"),
                )
                .await;
                if answer == "Status(\"OK\")" {
                    seen.acked.push((key, value));
                    if after {
                        seen.acked_after += 1;
                    }
                    continue;
                }
                assert!(
                    answer.contains("UnknownOutcome")
                        || answer.contains("Unavailable")
                        || answer.contains("Timeout")
                        || (answer.contains("Server") && answer.contains("READONLY")),
                    "{answer}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            seen
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The old primary takes no more writes; its replica catches up.
    assert_eq!(
        resp(old, &password, &["CLIENT", "PAUSE", "20000", "WRITE"]).await,
        R::S("OK".into())
    );
    let mut caught_up = false;
    for _ in 0..100 {
        if let R::A(role) = resp(old, &password, &["ROLE"]).await
            && let [R::S(_), R::I(offset), R::A(replicas)] = role.as_slice()
            && !replicas.is_empty()
            && replicas
                .iter()
                .all(|r| matches!(r, R::A(f) if f.get(2) == Some(&R::S(offset.to_string()))))
        {
            caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(caught_up, "the replica did not catch up");
    assert_eq!(
        resp(sentinels[0], &password, &["SENTINEL", "FAILOVER", &master]).await,
        R::S("OK".into())
    );
    let mut new = old;
    for _ in 0..300 {
        new = primary_of(&sentinels, &password, &master).await;
        if new != old {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_ne!(new, old, "the sentinels did not fail over");
    switched.store(true, Ordering::SeqCst);
    // The binding reaches the new primary without a restart.
    let probe = format!("{t}:probe");
    let mut moved = false;
    for _ in 0..300 {
        if post(
            &node,
            "p",
            "command?ms=1000",
            &format!("SET\n{probe}\nhere"),
        )
        .await
            == "Status(\"OK\")"
            && resp(new, &password, &["GET", &probe]).await == R::S("here".into())
        {
            moved = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(moved, "the binding did not move to the new primary");
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    let mut acked = Vec::new();
    let mut acked_after = 0;
    for w in writers {
        let seen = w.await.unwrap();
        acked.extend(seen.acked);
        acked_after += seen.acked_after;
    }
    // The old primary may already be a replica, its clients killed.
    let _ = resp(old, &password, &["CLIENT", "UNPAUSE"]).await;
    assert!(
        !acked.is_empty() && acked_after > 0,
        "{} acknowledged",
        acked.len()
    );
    for (key, value) in &acked {
        assert_eq!(
            resp(new, &password, &["GET", key]).await,
            R::S(value.clone()),
            "an acknowledged write was lost: {key}"
        );
    }
    // The old primary follows the new one again before the next test.
    for _ in 0..300 {
        if let R::A(role) = resp(old, &password, &["ROLE"]).await
            && role.first() == Some(&R::S("slave".into()))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
