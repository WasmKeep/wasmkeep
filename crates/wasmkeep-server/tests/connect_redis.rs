//! The Redis connector (ADR 0032, section 4) against a real Redis or
//! Valkey: an actor runs a command, a pipeline and an atomic block through
//! a binding, and the pool, the policy and the failure list hold.
//!
//! Gated on `WASMKEEP_TEST_REDIS_URL` (`redis://HOST:PORT` of a scratch
//! server without a password; `scripts/connect-suites.sh` starts one in a
//! container): each test passes without doing anything when it is not
//! set. Each test uses a database index of its own, so tests sharing the
//! server do not meet and the server's client list can be read per test.
//! `WASMKEEP_TEST_REDIS_RESTART`, a shell command that restarts the server
//! on the same address, enables the restart test; without it that test is
//! skipped with a note. The examples' test runs Rust `examples/redis`,
//! built here, and TypeScript `examples/ts-redis`, prebuilt (see its
//! README): a missing TypeScript build is skipped, or fails with
//! `WASMKEEP_REQUIRE_LANGS=1`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::Connection;
use wasmkeep_server::connect::{AllowConnection, ConnectPolicy};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

/// The server's address; `None` when the suite is not configured.
fn server() -> Option<SocketAddr> {
    let url = std::env::var("WASMKEEP_TEST_REDIS_URL").ok()?;
    let rest = url
        .strip_prefix("redis://")
        .expect("WASMKEEP_TEST_REDIS_URL is a redis:// URL");
    let host_port = rest.rsplit('@').next().unwrap().split('/').next().unwrap();
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(host_port)
        .unwrap()
        .collect();
    // The address the server answers on: a name such as `localhost` can
    // resolve to one it does not listen on.
    let addr = addrs
        .iter()
        .copied()
        .find(|a| std::net::TcpStream::connect_timeout(a, Duration::from_secs(2)).is_ok())
        .unwrap_or(addrs[0]);
    // Scripts run only for a user that cannot run `MIGRATE` or `CLUSTER
    // MEET` (#604): the suite's server is a test server, whose `default`
    // user is narrowed so (as an operator would narrow the binding's).
    narrow(addr, "default");
    Some(addr)
}

/// Takes `MIGRATE` and `CLUSTER MEET` from `user`, as the guide asks of a
/// binding's user that runs scripts.
fn narrow(addr: SocketAddr, user: &str) {
    use std::io::{BufRead as _, Write as _};
    let args = ["ACL", "SETUSER", user, "-migrate", "-cluster|meet"];
    let mut out = format!("*{}\r\n", args.len());
    for a in args {
        out.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.write_all(out.as_bytes()).unwrap();
    let mut line = String::new();
    std::io::BufReader::new(s).read_line(&mut line).unwrap();
    assert_eq!(line, "+OK\r\n", "ACL SETUSER {user}");
}

macro_rules! server_or_skip {
    () => {
        match server() {
            Some(s) => s,
            None => {
                eprintln!("WASMKEEP_TEST_REDIS_URL is not set: skipped");
                return;
            }
        }
    };
}

/// The binding's URL for database `db` of the server at `addr`.
fn url(addr: SocketAddr, db: u32) -> String {
    format!("redis://{addr}/{db}")
}

fn connection(pool: u32, max_rows: u64, max_bytes: u64) -> Connection {
    Connection {
        kind: "redis".into(),
        pool,
        max_rows,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes,
        classes: BTreeSet::from(["rd".to_owned()]),
    }
}

struct Node {
    addr: SocketAddr,
    service: ActorService,
}

struct Setup {
    urls: BTreeMap<String, String>,
    connections: BTreeMap<String, Connection>,
    allow: Vec<AllowConnection>,
    wall: Duration,
}

impl Setup {
    fn new(url: &str, allow: SocketAddr) -> Self {
        Self {
            urls: BTreeMap::from([("cache".to_owned(), url.to_owned())]),
            connections: BTreeMap::from([("cache".to_owned(), connection(2, 1000, 1 << 20))]),
            allow: vec![allow.to_string().parse().unwrap()],
            wall: Duration::from_secs(30),
        }
    }

    fn pool(mut self, pool: u32) -> Self {
        self.connections
            .insert("cache".into(), connection(pool, 1000, 1 << 20));
        self
    }

    async fn start(self, data: &Path) -> Node {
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
        config.wall_per_event = self.wall;
        config.connect = ConnectPolicy::allowing(self.allow);
        config.connection_urls = self.urls;
        config.connections = self.connections;
        let service =
            ActorService::new(runtime, config, vec![("rd".into(), component, wasm)]).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        std::mem::forget(stop);
        tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
            let _ = stopped.await;
        }));
        Node { addr, service }
    }
}

/// Everything the node logs, at every level, for the secret scan.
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

/// Every level of WasmKeep's own crates, which hold the URL, and warnings
/// and up of the rest. Not TRACE everywhere: Cranelift and Wasmtime trace
/// every function they compile, which made each test's guest compile take
/// seconds here and past nextest's two minutes on a CI runner.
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

/// One command sent straight to the server, as an observer: its reply as
/// text (`+OK`, `:3`, a bulk's body, `nil`, `-ERR ...`). Arrays are not
/// read; the observer never asks for one.
async fn raw(addr: SocketAddr, db: u32, args: &[&str]) -> String {
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut out = Vec::new();
    for cmd in [
        vec!["SELECT".to_owned(), db.to_string()],
        args.iter().map(|a| (*a).to_owned()).collect(),
    ] {
        out.extend_from_slice(format!("*{}\r\n", cmd.len()).as_bytes());
        for a in &cmd {
            out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
    }
    stream.get_mut().write_all(&out).await.unwrap();
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    // A server busy with a script answers `-BUSY` to both.
    if line != "+OK\r\n" {
        return line.trim_end().to_owned();
    }
    line.clear();
    stream.read_line(&mut line).await.unwrap();
    let line = line.trim_end().to_owned();
    match line.as_bytes().first() {
        Some(b'$') => {
            let n: i64 = line[1..].parse().unwrap();
            if n < 0 {
                return "nil".into();
            }
            let mut body = vec![0u8; usize::try_from(n).unwrap() + 2];
            stream.read_exact(&mut body).await.unwrap();
            String::from_utf8_lossy(&body[..body.len() - 2]).into_owned()
        }
        _ => line,
    }
}

/// The server's clients connected to database `db`.
async fn clients_on(addr: SocketAddr, db: u32) -> usize {
    let list = raw(addr, 0, &["CLIENT", "LIST"]).await;
    list.lines()
        .filter(|l| l.split(' ').any(|f| f == format!("db={db}")))
        .count()
}

async fn eventually(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    for _ in 0..150 {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what}: not reached");
}

/// A key of this test's own.
fn key(prefix: &str) -> String {
    format!(
        "{prefix}:{}:{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    )
}

/// A script that keeps the server busy for ARGV[1] turns of a loop (about
/// 0.3 s for 100 million on a workstation). Not timed with `TIME`: a
/// script inside `MULTI` sees the time stand still.
const SPIN: &str = "for i = 1, tonumber(ARGV[1]) do local x = i end return 1";

fn lines(cmds: &[&[&str]]) -> String {
    cmds.iter()
        .map(|c| c.join("\n"))
        .collect::<Vec<_>>()
        .join("\n;;\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_a_pipeline_and_an_atomic_block_run() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url(addr, 1), addr).start(dir.path()).await;
    let k = key("basic");
    let set = format!("SET\n{k}\nv1\nNX");
    assert_eq!(post(&node, "a", "command", &set).await, "Status(\"OK\")");
    // Keyed: run again, it changes nothing.
    assert_eq!(post(&node, "a", "command", &set).await, "Nil");
    assert_eq!(
        post(&node, "a", "command", &format!("GET\n{k}")).await,
        "Bulk([118, 49])"
    );
    // A server error answers `server`: its first word and the node's text
    // (#808).
    const IN_THE_LOG: &str = "the server's text is in the node's log";
    let e = post(&node, "a", "command", &format!("INCR\n{k}")).await;
    assert_eq!(e, format!("error: Server(\"ERR {IN_THE_LOG}\")"));
    let e = post(&node, "a", "command", &format!("LPUSH\n{k}\nx")).await;
    assert_eq!(
        e,
        format!("error: Server(\"WRONGTYPE wrong kind of value for the command; {IN_THE_LOG}\")")
    );
    // A pipeline with an error in the middle: one result each.
    let n = key("n");
    let piped = post(
        &node,
        "a",
        "pipeline",
        &lines(&[&["INCR", &n], &["INCR", &k], &["INCR", &n]]),
    )
    .await;
    let piped: Vec<&str> = piped.lines().collect();
    assert_eq!(piped[0], "Integer(1)");
    assert_eq!(piped[1], format!("err ERR {IN_THE_LOG}"), "{piped:?}");
    assert_eq!(piped[2], "Integer(2)");
    // An atomic block: run together; a run-time error undoes nothing.
    let block = post(
        &node,
        "a",
        "atomic",
        &lines(&[&["INCR", &n], &["INCR", &k], &["EXPIRE", &n, "60"]]),
    )
    .await;
    let block: Vec<&str> = block.lines().collect();
    assert_eq!(block[0], "Integer(3)");
    assert_eq!(block[1], format!("err ERR {IN_THE_LOG}"), "{block:?}");
    assert_eq!(block[2], "Integer(1)");
    // A command refused while queueing: none of the block runs.
    let refused = post(&node, "a", "atomic", &lines(&[&["INCR", &n], &["SET", &k]])).await;
    assert!(
        refused.contains("NotAllowed")
            && refused.contains(&format!(
                "command 1 was refused while queueing: ERR {IN_THE_LOG}"
            )),
        "{refused}"
    );
    assert_eq!(raw(addr, 1, &["GET", &n]).await, "3");
    // A nested reply: a stream's entries, rebuilt.
    let s = key("stream");
    post(&node, "a", "command", &format!("XADD\n{s}\n1-0\nf\nv")).await;
    post(&node, "a", "command", &format!("XADD\n{s}\n2-0\ng\nw")).await;
    let range = post(&node, "a", "command", &format!("XRANGE\n{s}\n-\n+")).await;
    assert_eq!(
        range,
        "Array([Array([Bulk([49, 45, 48]), Array([Bulk([102]), Bulk([118])])]), \
         Array([Bulk([50, 45, 48]), Array([Bulk([103]), Bulk([119])])])])"
    );
    // A script's table with an error inside.
    let script = post(
        &node,
        "a",
        "command",
        "EVAL\nreturn {1, redis.error_reply('inner'), {'x'}}\n0",
    )
    .await;
    assert_eq!(
        script,
        format!("Array([Integer(1), Error(\"ERR {IN_THE_LOG}\"), Array([Bulk([120])])])")
    );
    // Empty lists answer at once.
    assert_eq!(post(&node, "a", "pipeline", "").await, "");
}

/// #604: a script can call `MIGRATE` (and `CLUSTER MEET`), which make the
/// server connect to an address the guest names. On a server whose
/// binding user may run either, every script and function answers
/// `not-allowed` and is never sent; the rest is served. Once the user's
/// ACL takes both away, the next connection serves scripts.
#[tokio::test(flavor = "multi_thread")]
async fn scripts_run_only_for_a_user_that_cannot_migrate_or_meet() {
    let addr = server_or_skip!();
    for user in ["k2open", "k2narrow"] {
        let set = raw(
            addr,
            0,
            &[
                "ACL", "SETUSER", user, "reset", "on", ">k2-pw", "~*", "&*", "+@all",
            ],
        )
        .await;
        assert_eq!(set, "+OK", "{user}");
    }
    narrow(addr, "k2narrow");
    let k = key("scripted");
    let script = format!("EVAL\nreturn redis.call('SET', KEYS[1], 'ran')\n1\n{k}");
    let dir = tempfile::tempdir().unwrap();
    let open = Setup::new(&format!("redis://k2open:k2-pw@{addr}/4"), addr)
        .start(dir.path())
        .await;
    for (route, body) in [
        ("command", script.clone()),
        ("command", format!("FCALL\nnone\n1\n{k}")),
        (
            "command",
            "evalsha_ro\n0000000000000000000000000000000000000000\n0".to_owned(),
        ),
        (
            "pipeline",
            lines(&[&["GET", &k], &["EVAL", "return 1", "0"]]),
        ),
        (
            "atomic",
            lines(&[&["SET", &k, "x"], &["EVAL", "return 1", "0"]]),
        ),
    ] {
        let e = post(&open, "a", route, &body).await;
        assert!(
            e.contains("NotAllowed") && e.contains("cache") && e.contains("-migrate"),
            "{route} {body}: {e}"
        );
    }
    // Nothing of them was sent: the key was never set.
    assert_eq!(raw(addr, 4, &["GET", &k]).await, "nil");
    // The rest is served.
    assert_eq!(
        post(&open, "a", "command", &format!("SET\n{k}\nplain")).await,
        "Status(\"OK\")"
    );
    let dir = tempfile::tempdir().unwrap();
    let narrow = Setup::new(&format!("redis://k2narrow:k2-pw@{addr}/4"), addr)
        .start(dir.path())
        .await;
    assert_eq!(
        post(&narrow, "a", "command", &script).await,
        "Status(\"OK\")"
    );
    assert_eq!(raw(addr, 4, &["GET", &k]).await, "ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_refused_command_is_refused_before_anything_is_sent() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url(addr, 2), addr).start(dir.path()).await;
    let k = key("refused");
    for cmd in [
        "BLPOP\nk\n0",
        "brpop\nk\n0",
        "BLMOVE\na\nb\nLEFT\nRIGHT\n0",
        "BLMPOP\n0\n1\nk\nLEFT",
        "BRPOPLPUSH\na\nb\n0",
        "BZPOPMIN\nk\n0",
        "BZPOPMAX\nk\n0",
        "BZMPOP\n0\n1\nk\nMIN",
        "XREAD\nBLOCK\n0\nSTREAMS\nk\n$",
        "XREADGROUP\nGROUP\ng\nc\nBLOCK\n0\nSTREAMS\nk\n>",
        "WAIT\n0\n0",
        "WAITAOF\n0\n0\n0",
        "SUBSCRIBE\nc",
        "PSUBSCRIBE\nc*",
        "SSUBSCRIBE\nc",
        "UNSUBSCRIBE",
        "MULTI",
        "EXEC",
        "DISCARD",
        "WATCH\nk",
        "UNWATCH",
        "SELECT\n3",
        "AUTH\nx",
        "HELLO\n3",
        "CLIENT\nREPLY\nOFF",
        "MONITOR",
        "RESET",
        "QUIT",
        "READONLY",
        "READWRITE",
        "ASKING",
        "SYNC",
        "PSYNC\n?\n-1",
        "REPLCONF\nlistening-port\n1",
        "CONFIG\nSET\nmaxmemory\n1",
        "DEBUG\nSLEEP\n1",
        "SHUTDOWN",
        "REPLICAOF\nNO\nONE",
        "SLAVEOF\nNO\nONE",
        "FAILOVER",
        "FLUSHALL",
        "FLUSHDB",
        "SAVE",
        "BGSAVE",
        "BGREWRITEAOF",
        "ACL\nLIST",
        "MODULE\nLIST",
        "CLUSTER\nINFO",
        "SCRIPT\nKILL",
        "FUNCTION\nKILL",
        "SCRIPT\nDEBUG\nYES",
        "SWAPDB\n0\n2",
        "PUBLISH\n__sentinel__:hello\nx",
        "SPUBLISH\n__sentinel__:hello\nx",
        // Names no command can have.
        "PING ",
        "PI\0NG",
        "\"PING\"",
        "P\u{ef}NG",
        "SCRIPT\nEXISTS ",
        "XREAD\nCOUNT\n1\nSTREAMS:\nk\n0",
    ] {
        let e = post(&node, "a", "command", cmd).await;
        assert!(e.contains("NotAllowed"), "{cmd}: {e}");
        // In a pipeline or a block too, beside an allowed command: nothing
        // of the call is sent.
        let piped = post(&node, "a", "pipeline", &format!("SET\n{k}\nx\n;;\n{cmd}")).await;
        assert!(piped.contains("NotAllowed"), "{cmd}: {piped}");
        let block = post(&node, "a", "atomic", &format!("SET\n{k}\nx\n;;\n{cmd}")).await;
        assert!(block.contains("NotAllowed"), "{cmd}: {block}");
    }
    assert_eq!(raw(addr, 2, &["EXISTS", &k]).await, ":0");
    // What looks like a refused one but is not.
    assert_eq!(
        post(&node, "a", "command", "XREAD\nCOUNT\n1\nSTREAMS\nBLOCK\n0").await,
        "Nil"
    );
    let channel = "PUBLISH\nnews\n__sentinel__:hello";
    assert_eq!(post(&node, "a", "command", channel).await, "Integer(0)");
    // Data may hold any byte, and a group may have any name.
    let s = key("st\0ream");
    let group = format!("XGROUP\nCREATE\n{s}\nblock\n$\nMKSTREAM");
    assert_eq!(post(&node, "a", "command", &group).await, "Status(\"OK\")");
    let read = format!("XREADGROUP\nGROUP\nblock\nstreams\nCOUNT\n1\nSTREAMS\n{s}\n>");
    assert_eq!(post(&node, "a", "command", &read).await, "Nil");
    // The server is still there for the next caller.
    assert_eq!(
        post(&node, "a", "command", "PING").await,
        "Status(\"PONG\")"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_never_exceed_the_pool() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        Setup::new(&url(addr, 3), addr)
            .pool(2)
            .start(dir.path())
            .await,
    );
    let stop = Arc::new(AtomicBool::new(false));
    let most = Arc::new(AtomicI64::new(0));
    let sampler = {
        let (stop, most) = (stop.clone(), most.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let n = clients_on(addr, 3).await;
                most.fetch_max(i64::try_from(n).unwrap(), Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    };
    let calls: Vec<_> = (0..16)
        .map(|i| {
            let node = node.clone();
            tokio::spawn(async move {
                post(
                    &node,
                    &format!("w{i}"),
                    "command?ms=3000",
                    &format!("EVAL\n{SPIN}\n0\n40000000"),
                )
                .await
            })
        })
        .collect();
    let mut answers = Vec::new();
    for call in calls {
        answers.push(call.await.unwrap());
    }
    stop.store(true, Ordering::SeqCst);
    sampler.await.unwrap();
    assert!(answers.iter().any(|a| a == "Integer(1)"), "{answers:?}");
    assert!(
        answers
            .iter()
            .all(|a| a == "Integer(1)" || a.contains("pool busy")),
        "{answers:?}"
    );
    let most = most.load(Ordering::SeqCst);
    assert!((1..=2).contains(&most), "{most} connections at once");
    let metrics = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    assert!(
        metrics.contains("kind=\"redis\""),
        "calls are counted with their kind"
    );
}

/// A TCP proxy to `upstream` that forwards everything but cuts both sides
/// at the first `EXEC` the client sends, before forwarding it: the node
/// loses its connection inside an atomic block, after the commands were
/// queued and before `EXEC` reached the server.
async fn cutting_proxy(upstream: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let server = TcpStream::connect(upstream).await.unwrap();
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let down = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut sr, &mut cw).await;
                    cw
                });
                let exec = b"*1\r\n$4\r\nEXEC\r\n";
                let mut seen = Vec::new();
                let mut buf = vec![0u8; 65536];
                while let Ok(n) = cr.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let start = seen.len();
                    seen.extend_from_slice(&buf[..n]);
                    if let Some(at) = seen.windows(exec.len()).position(|w| w == exec) {
                        if at > start {
                            let _ = sw.write_all(&seen[start..at]).await;
                        }
                        // Let the server queue what it got, then cut.
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        break;
                    }
                    if sw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                drop(sw);
                drop(cr);
                down.abort();
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_lost_inside_an_atomic_block_leaves_it_whole_or_absent() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // Cut before `EXEC` reached the server: nothing of the block ran.
    let proxy = cutting_proxy(addr).await;
    let node = Setup::new(&url(proxy, 4), proxy).start(dir.path()).await;
    let (a, b) = (key("cut-a"), key("cut-b"));
    let cut = post(
        &node,
        "x",
        "atomic",
        &lines(&[&["SET", &a, "1"], &["SET", &b, "1"]]),
    )
    .await;
    assert!(
        cut.contains("UnknownOutcome") && cut.contains("whole or not at all"),
        "{cut}"
    );
    assert_eq!(raw(addr, 4, &["EXISTS", &a]).await, ":0");
    assert_eq!(raw(addr, 4, &["EXISTS", &b]).await, ":0");
    // The node's side goes away while the block runs on the server (its
    // event is cut by the call's timeout in the middle of a slow script):
    // the server runs it whole.
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url(addr, 5), addr).start(dir.path()).await;
    // A connection opened first (its handshake and probes): the block's
    // 200 ms are for the block, not for an open on a loaded machine.
    assert_eq!(
        post(&node, "y", "command", "PING").await,
        "Status(\"PONG\")"
    );
    let (a, b) = (key("slow-a"), key("slow-b"));
    let slow = post(
        &node,
        "y",
        "atomic?ms=200",
        &lines(&[
            &["SET", &a, "1"],
            &["EVAL", SPIN, "0", "200000000"],
            &["SET", &b, "1"],
        ]),
    )
    .await;
    assert!(slow.contains("Timeout"), "{slow}");
    eventually("the block ran whole", async || {
        raw(addr, 5, &["EXISTS", &a, &b]).await == ":2"
    })
    .await;
    // The connection was closed, never handed out again: the next call
    // gets a clean one.
    assert_eq!(
        post(&node, "y", "command", "PING").await,
        "Status(\"PONG\")"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_server_restarted_under_load_never_gets_a_reply_mixed_up() {
    let addr = server_or_skip!();
    let Ok(restart) = std::env::var("WASMKEEP_TEST_REDIS_RESTART") else {
        eprintln!("WASMKEEP_TEST_REDIS_RESTART is not set: the restart is skipped");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        Setup::new(&url(addr, 6), addr)
            .pool(4)
            .start(dir.path())
            .await,
    );
    let stop = Arc::new(AtomicBool::new(false));
    let failures = Arc::new(Mutex::new(Vec::<String>::new()));
    let ok = Arc::new(AtomicI64::new(0));
    let workers: Vec<_> = (0..8)
        .map(|w| {
            let (node, stop, failures, ok) =
                (node.clone(), stop.clone(), failures.clone(), ok.clone());
            tokio::spawn(async move {
                let mut i = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    i += 1;
                    let (k, v) = (format!("restart:{w}"), format!("{w}-{i}"));
                    let answer = post(
                        &node,
                        &format!("w{w}"),
                        "pipeline",
                        &lines(&[&["SET", &k, &v], &["GET", &k]]),
                    )
                    .await;
                    let want = format!("Status(\"OK\")\nBulk({:?})", v.as_bytes().to_vec());
                    if answer == want {
                        ok.fetch_add(1, Ordering::SeqCst);
                    } else {
                        failures.lock().unwrap().push(answer);
                    }
                }
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = ok.load(Ordering::SeqCst);
    assert!(before > 0, "the load runs before the restart");
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new("sh")
            .arg("-c")
            .arg(&restart)
            .status()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(status.success(), "the restart command failed");
    // Recovers: calls succeed again soon after.
    let after_restart = ok.load(Ordering::SeqCst);
    eventually("calls succeed again", async || {
        ok.load(Ordering::SeqCst) > after_restart + 20
    })
    .await;
    stop.store(true, Ordering::SeqCst);
    for w in workers {
        w.await.unwrap();
    }
    // Every failure is one of the failure list, never another call's
    // reply: a wrong value would be a connection reused out of step.
    let failures = failures.lock().unwrap();
    for f in failures.iter() {
        let listed = ["Unavailable", "UnknownOutcome", "Timeout", "err LOADING"]
            .iter()
            .any(|w| f.contains(w));
        assert!(listed, "{f}");
        assert!(!f.contains("Bulk"), "a reply out of step: {f}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_url_or_credential_reaches_an_answer_a_metric_or_a_log() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&format!("redis://k2user:k2secretpass@{addr}/7"), addr);
    // A password the server does not want, on another binding.
    setup
        .urls
        .insert("nopass".into(), format!("redis://:k2otherpass@{addr}/7"));
    setup
        .connections
        .insert("nopass".into(), connection(1, 100, 1000));
    // A binding of kind redis whose URL is PostgreSQL's.
    setup.urls.insert(
        "wrongkind".into(),
        "postgres://k2pguser:k2pgsecret@db.example/k2db".into(),
    );
    setup
        .connections
        .insert("wrongkind".into(), connection(1, 100, 1000));
    let node = setup.start(dir.path()).await;
    let auth = post(&node, "a", "command", "PING").await;
    assert!(
        auth.contains("Unavailable(\"the connection could not be opened\")"),
        "{auth}"
    );
    let nopass = post(&node, "a", "command?b=nopass", "PING").await;
    assert!(
        nopass.contains("Unavailable(\"the connection could not be opened\")"),
        "{nopass}"
    );
    let kind = post(&node, "a", "command?b=wrongkind", "PING").await;
    assert!(
        kind.contains("NotAllowed") && kind.contains("not a redis URL"),
        "{kind}"
    );
    // A Redis binding asked for through `postgres`.
    let pg = post(&node, "a", "pg", "").await;
    assert!(
        pg.contains("NotAllowed") && pg.contains("of kind redis, not postgres"),
        "{pg}"
    );
    let metrics = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    assert!(metrics.contains("outcome=\"auth\""), "the cause is counted");
    let logs = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    // The scan reads what the node logged: the failed connects among it.
    assert!(
        logs.contains("connection cache could not be opened (auth)"),
        "{logs}"
    );
    for secret in [
        "k2user",
        "k2secretpass",
        "k2otherpass",
        "k2pguser",
        "k2pgsecret",
        "k2db",
        "db.example",
    ] {
        for (what, text) in [
            ("an answer", &auth),
            ("an answer", &nopass),
            ("an answer", &kind),
            ("an answer", &pg),
            ("the metrics", &metrics),
            ("the logs", &logs),
        ] {
            assert!(!text.contains(secret), "{secret} in {what}: {text}");
        }
        assert!(!format!("{:?}", node.service).contains(secret));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn caps_stop_the_answer_and_the_next_call_gets_a_clean_connection() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url(addr, 8), addr);
    // Ten nodes, a kilobyte.
    setup
        .connections
        .insert("cache".into(), connection(1, 10, 1024));
    let node = setup.start(dir.path()).await;
    let list = key("list");
    let mut push = vec!["RPUSH".to_owned(), list.clone()];
    push.extend((0..20).map(|i| i.to_string()));
    assert_eq!(
        post(&node, "a", "command", &push.join("\n")).await,
        "Integer(20)"
    );
    let e = post(&node, "a", "command", &format!("LRANGE\n{list}\n0\n-1")).await;
    assert_eq!(e, "error: TooLarge");
    let big = key("big");
    let value = "x".repeat(2000);
    let e = post(&node, "a", "command", &format!("SET\n{big}\n{value}")).await;
    assert_eq!(e, "Status(\"OK\")");
    let e = post(&node, "a", "command", &format!("GET\n{big}")).await;
    assert_eq!(e, "error: TooLarge");
    // Within the caps, on the one connection of the pool: in step.
    assert_eq!(
        post(&node, "a", "command", &format!("LRANGE\n{list}\n0\n1")).await,
        "Array([Bulk([48]), Bulk([49])])"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_address_needs_allow_connection() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url(addr, 9), addr);
    setup.allow = Vec::new();
    let closed = setup.start(dir.path()).await;
    let e = post(&closed, "a", "command", "PING").await;
    assert!(
        e.contains("Unavailable(\"the connection could not be opened\")"),
        "{e}"
    );
    // Plain TCP (`redis://`) to an address outside every
    // `--allow-connection` range: refused even where TLS would be allowed.
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new("redis://192.0.2.1:6379", addr);
    setup.allow = Vec::new();
    let public = setup.start(dir.path()).await;
    let e = post(&public, "a", "command", "PING").await;
    assert!(e.contains("Unavailable"), "{e}");
}

/// The example's component in `lang`: Rust `examples/redis` (built here),
/// or TypeScript `examples/ts-redis` prebuilt on one engine (`npm run
/// build` and `npm run build:starlingmonkey` there): a missing one is
/// skipped, or fails with `WASMKEEP_REQUIRE_LANGS=1`.
fn example(lang: &str) -> Option<Vec<u8>> {
    if lang == "rust" {
        return Some(guests::build_guest("../../examples/redis", "redis"));
    }
    let file = match lang {
        "quickjs" => "visits.wasm",
        _ => "visits-starlingmonkey.wasm",
    };
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/ts-redis")
        .join(file);
    match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!(
                "ts-redis: {} not built; skipping (see its README)",
                path.display()
            );
            None
        }
        Err(e) => panic!("ts-redis: {}: {e}", path.display()),
    }
}

/// `examples/redis`, and `examples/ts-redis` on QuickJS and StarlingMonkey:
/// a visit counted once per key, however often it is sent, with the same
/// answers in every language.
#[tokio::test(flavor = "multi_thread")]
async fn the_example_counts_a_visit_once_per_key() {
    let addr = server_or_skip!();
    let mut answers: Vec<(&str, String)> = Vec::new();
    for lang in ["rust", "quickjs", "starlingmonkey"] {
        let Some(wasm) = example(lang) else {
            continue;
        };
        answers.push((lang, example_scenario(addr, wasm).await));
    }
    for (lang, log) in &answers[1..] {
        assert_eq!(
            log, &answers[0].1,
            "{lang} answers differ from {}",
            answers[0].0
        );
    }
}

/// The example's requests on a node of its own, against a page of its own:
/// the status lines and bodies, joined, for comparing languages.
async fn example_scenario(addr: SocketAddr, wasm: Vec<u8>) -> String {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let mut config = ActorConfig::new(dir.path());
    config.app = "visits".to_owned();
    config.connect = ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()]);
    config.connection_urls = BTreeMap::from([("cache".to_owned(), url(addr, 10))]);
    config.connections = BTreeMap::from([(
        "cache".to_owned(),
        Connection {
            kind: "redis".into(),
            pool: 2,
            max_rows: 10_000,
            read_only: false,
            pooler: None,
            mode: None,
            transaction_timeout_ms: None,
            pool_total: None,
            allow_connection: Vec::new(),
            max_bytes: 1 << 20,
            classes: BTreeSet::from(["visits".to_owned()]),
        },
    )]);
    let service =
        ActorService::new(runtime, config, vec![("visits".into(), component, wasm)]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop);
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    let page = key("page").replace(':', "-");
    let send = |method: &'static str, key: Option<&'static str>| {
        let page = page.clone();
        async move {
            let mut stream = TcpStream::connect(node_addr).await.unwrap();
            let header = key.map_or(String::new(), |k| format!("Idempotency-Key: {k}\r\n"));
            let req = format!(
                "{method} /actor/visits/{page}/visits HTTP/1.1\r\nHost: t\r\n{header}Connection: close\r\nContent-Length: 0\r\n\r\n"
            );
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            stream.read_to_end(&mut raw).await.unwrap();
            let raw = String::from_utf8_lossy(&raw).into_owned();
            // The status line and the body: the headers differ by language
            // (a length, or chunks).
            let status = raw.lines().next().unwrap_or("").to_owned();
            let body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b);
            let body = if raw
                .to_ascii_lowercase()
                .contains("transfer-encoding: chunked")
            {
                dechunk(body)
            } else {
                body.to_owned()
            };
            format!("{status}\n{body}")
        }
    };
    let mut log = String::new();
    let first = send("POST", Some("k1")).await;
    assert!(
        first.starts_with("HTTP/1.1 201") && first.contains("counted 1"),
        "{first}"
    );
    log.push_str(&first);
    let again = send("POST", Some("k1")).await;
    assert!(
        again.starts_with("HTTP/1.1 200") && again.contains("already counted 1"),
        "{again}"
    );
    log.push_str(&again);
    let second = send("POST", Some("k2")).await;
    assert!(second.contains("counted 2"), "{second}");
    log.push_str(&second);
    let shown = send("GET", None).await;
    assert!(
        shown.contains("total 2") && shown.contains("k2\nk1"),
        "{shown}"
    );
    log.push_str(&shown);
    let bad = send("POST", Some("not/valid")).await;
    assert!(bad.starts_with("HTTP/1.1 400"), "{bad}");
    log.push_str(&bad);
    let missing = send("POST", None).await;
    assert!(missing.starts_with("HTTP/1.1 400"), "{missing}");
    log.push_str(&missing);
    log
}

/// A chunked body's bytes, as text.
fn dechunk(mut rest: &str) -> String {
    let mut out = String::new();
    while let Some((size, after)) = rest.split_once("\r\n") {
        let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
        if n == 0 {
            break;
        }
        out.push_str(&after[..n.min(after.len())]);
        rest = after.get(n + 2..).unwrap_or("");
    }
    out
}

/// A TCP proxy to `upstream` that forwards both ways, but on a connection
/// whose client has sent `EXEC`, forwards no more of the server's answers:
/// the block reaches the server and runs, and the node waits for answers
/// that never come.
async fn withholding_proxy(upstream: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let server = TcpStream::connect(upstream).await.unwrap();
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let held = Arc::new(AtomicBool::new(false));
                let down = {
                    let held = held.clone();
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 65536];
                        while let Ok(n) = sr.read(&mut buf).await {
                            if n == 0 {
                                break;
                            }
                            if !held.load(Ordering::SeqCst)
                                && cw.write_all(&buf[..n]).await.is_err()
                            {
                                break;
                            }
                        }
                    })
                };
                let exec = b"*1\r\n$4\r\nEXEC\r\n";
                let mut seen = Vec::new();
                let mut buf = vec![0u8; 65536];
                while let Ok(n) = cr.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    seen.extend_from_slice(&buf[..n]);
                    if seen.windows(exec.len()).any(|w| w == exec) {
                        held.store(true, Ordering::SeqCst);
                    }
                    if sw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                drop(sw);
                down.abort();
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_stopped_inside_an_atomic_block_leaves_it_whole_and_frees_its_slot() {
    let addr = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let proxy = withholding_proxy(addr).await;
    // One connection, and an event wall shorter than the call's timeout:
    // the event is stopped while the node waits for `EXEC`'s answer.
    let mut setup = Setup::new(&url(proxy, 11), proxy).pool(1);
    setup.wall = Duration::from_secs(1);
    let node = setup.start(dir.path()).await;
    let (a, b) = (key("stopped-a"), key("stopped-b"));
    let stopped = post(
        &node,
        "x",
        "atomic?ms=5000",
        &lines(&[&["SET", &a, "1"], &["SET", &b, "1"]]),
    )
    .await;
    assert!(!stopped.contains("Status"), "{stopped}");
    // The block reached the server whole: it ran whole.
    eventually("the block ran whole", async || {
        raw(addr, 11, &["EXISTS", &a, &b]).await == ":2"
    })
    .await;
    // The stopped call's connection was closed, never reused, and its slot
    // comes back: the pool's one connection serves the next call (through
    // a new connection, whose answers the proxy forwards).
    let mut next = String::new();
    for _ in 0..50 {
        next = post(&node, "y", "command", "PING").await;
        if next == "Status(\"PONG\")" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(next, "Status(\"PONG\")");
}
