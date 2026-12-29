//! Redis and Valkey cluster mode (ADR 0032, section 4): a binding with
//! `mode = "cluster"` routes each command to its key's primary, splits a
//! pipeline by node, refuses an atomic block over several slots, follows
//! `MOVED` and `ASK`, and checks every node a server names against the
//! connection policy before it dials it.
//!
//! Two kinds of tests:
//!
//! - Against scripted nodes this file starts (always run): a redirect to a
//!   node outside the allowed connections is refused and never dialled, a
//!   redirect to a node the cluster never listed is not followed, and no
//!   address a server names reaches the guest or a log line, in cluster
//!   mode or not (#596).
//! - Against a real cluster of three primaries, gated on
//!   `WASMKEEP_TEST_REDIS_CLUSTER` (`host:port,host:port,...`;
//!   `scripts/connect-suites.sh` starts one): routing, a slot migrated
//!   under calls, and, with `WASMKEEP_TEST_REDIS_CLUSTER_KILL` and
//!   `_START` (commands with `{port}` for the node's port), a primary
//!   killed inside atomic blocks. They share one cluster: nextest runs
//!   them one at a time (`.config/nextest.toml`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeSet, HashMap};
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
#[path = "support/skips.rs"]
mod skips;

/// The cluster's nodes; `None` when the suite is not configured.
fn cluster() -> Option<Vec<SocketAddr>> {
    let list = skips::var("WASMKEEP_TEST_REDIS_CLUSTER")?;
    Some(
        list.split(',')
            .map(|n| {
                std::net::ToSocketAddrs::to_socket_addrs(n)
                    .unwrap()
                    .next()
                    .unwrap()
            })
            .collect(),
    )
}

macro_rules! cluster_or_skip {
    () => {
        match cluster() {
            Some(c) => c,
            None => return,
        }
    };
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
        signed_size: false,
        conditional_writes: false,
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
    allow: &[&str],
) -> Node {
    start_with(data, bindings, allow, None).await
}

/// [`start`], each binding with `pool_total` (ADR 0055).
async fn start_with(
    data: &Path,
    bindings: &[(&str, String, Option<RedisMode>)],
    allow: &[&str],
    pool_total: Option<u32>,
) -> Node {
    start_full(data, bindings, allow, pool_total, &[]).await
}

/// [`start`], each binding narrowed to `scope`, its own
/// `allow-connection` (#627), in its one spelling and order.
async fn start_scoped(
    data: &Path,
    bindings: &[(&str, String, Option<RedisMode>)],
    allow: &[&str],
    scope: &[&str],
) -> Node {
    start_full(data, bindings, allow, None, scope).await
}

async fn start_full(
    data: &Path,
    bindings: &[(&str, String, Option<RedisMode>)],
    allow: &[&str],
    pool_total: Option<u32>,
    scope: &[&str],
) -> Node {
    capture_logs();
    let scope: Vec<AllowConnection> = scope.iter().map(|a| a.parse().unwrap()).collect();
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
    config.connections = bindings
        .iter()
        .map(|(n, _, m)| {
            (
                (*n).to_owned(),
                Connection {
                    pool_total,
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

// ---------------------------------------------------------------------
// An observer speaking RESP2 straight to a node
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum R {
    S(String),
    I(i64),
    E(String),
    Nil,
    A(Vec<R>),
}

impl R {
    fn text(&self) -> String {
        match self {
            Self::S(s) | Self::E(s) => s.clone(),
            Self::I(i) => i.to_string(),
            Self::Nil => "nil".into(),
            Self::A(_) => format!("{self:?}"),
        }
    }
}

/// One RESP2 reply; a connection closed before it is an error reply,
/// never a slicing panic.
fn read_r<'a>(
    r: &'a mut BufReader<TcpStream>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = R> + Send + 'a>> {
    Box::pin(async move {
        let mut line = String::new();
        r.read_line(&mut line).await.unwrap();
        let line = line.trim_end();
        let Some((tag, rest)) = line.split_at_checked(1) else {
            return R::E("connection closed".into());
        };
        match tag {
            "+" => R::S(rest.into()),
            "-" => R::E(rest.into()),
            ":" => R::I(rest.parse().unwrap()),
            "$" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return R::Nil;
                }
                let mut body = vec![0u8; usize::try_from(n).unwrap() + 2];
                r.read_exact(&mut body).await.unwrap();
                R::S(String::from_utf8_lossy(&body[..body.len() - 2]).into_owned())
            }
            "*" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return R::Nil;
                }
                let mut out = Vec::new();
                for _ in 0..n {
                    out.push(read_r(r).await);
                }
                R::A(out)
            }
            _ => panic!("not RESP2: {line}"),
        }
    })
}

/// One command sent straight to the node at `addr`; its reply.
async fn resp(addr: SocketAddr, args: &[&str]) -> R {
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
    }
    stream.get_mut().write_all(&out).await.unwrap();
    read_r(&mut stream).await
}

/// The cluster as `CLUSTER NODES` says: each primary's id, address and
/// slots.
async fn primaries(any: SocketAddr) -> Vec<(String, SocketAddr, Vec<(u16, u16)>)> {
    let R::S(text) = resp(any, &["CLUSTER", "NODES"]).await else {
        panic!("CLUSTER NODES");
    };
    let mut out = Vec::new();
    for line in text.lines() {
        let f: Vec<&str> = line.split(' ').collect();
        if !f[2].contains("master") || f[2].contains("fail") {
            continue;
        }
        let addr: SocketAddr = f[1].split('@').next().unwrap().parse().unwrap();
        let ranges = f[8..]
            .iter()
            .filter(|s| !s.starts_with('['))
            .map(|s| match s.split_once('-') {
                Some((a, b)) => (a.parse().unwrap(), b.parse().unwrap()),
                None => (s.parse().unwrap(), s.parse().unwrap()),
            })
            .collect();
        out.push((f[0].to_owned(), addr, ranges));
    }
    out
}

async fn keyslot(any: SocketAddr, key: &str) -> u16 {
    match resp(any, &["CLUSTER", "KEYSLOT", key]).await {
        R::I(s) => u16::try_from(s).unwrap(),
        other => panic!("{other:?}"),
    }
}

/// The primary holding `slot`: its id and address.
async fn owner(any: SocketAddr, slot: u16) -> (String, SocketAddr) {
    primaries(any)
        .await
        .into_iter()
        .find(|(_, _, r)| r.iter().any(|(a, b)| (*a..=*b).contains(&slot)))
        .map(|(id, addr, _)| (id, addr))
        .expect("an owner")
}

/// The address of a cluster node as the guest must never see it.
fn hidden(addr: SocketAddr) -> String {
    format!(":{}", addr.port())
}

// ---------------------------------------------------------------------
// Against a real cluster
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn commands_go_to_their_slot_and_a_pipeline_comes_back_in_order() {
    let nodes = cluster_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // One seed: the others are learned from the cluster.
    let node = start(
        dir.path(),
        &[(
            "cache",
            format!("redis://{}", nodes[0]),
            Some(RedisMode::Cluster),
        )],
        &["127.0.0.1"],
    )
    .await;
    let t = tag("route");
    let keys: Vec<String> = (0..30).map(|i| format!("{t}:{i}")).collect();
    // Spread over the three primaries.
    let mut owners = BTreeSet::new();
    for k in &keys {
        owners.insert(owner(nodes[0], keyslot(nodes[0], k).await).await.1);
    }
    assert_eq!(owners.len(), 3, "the keys span every primary");

    let sets: Vec<Vec<String>> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| words(&["SET", k, &format!("v{i}")]))
        .collect();
    let answer = post(&node, "a", "pipeline", &lines(&sets)).await;
    assert_eq!(
        answer,
        vec!["Status(\"OK\")"; keys.len()].join("\n"),
        "{answer}"
    );
    let gets: Vec<Vec<String>> = keys.iter().map(|k| words(&["GET", k])).collect();
    let answer = post(&node, "a", "pipeline", &lines(&gets)).await;
    let expected: Vec<String> = (0..keys.len())
        .map(|i| format!("Bulk({:?})", format!("v{i}").into_bytes()))
        .collect();
    assert_eq!(answer, expected.join("\n"));
    // Each on its own primary: a node that does not hold a key answers
    // MOVED to a plain client.
    for (i, k) in keys.iter().enumerate() {
        let (_, at) = owner(nodes[0], keyslot(nodes[0], k).await).await;
        assert_eq!(resp(at, &["GET", k]).await, R::S(format!("v{i}")));
    }
    // One command.
    let one = post(&node, "a", "command", &format!("GET\n{}", keys[7])).await;
    assert_eq!(one, format!("Bulk({:?})", b"v7".to_vec()));

    // An atomic block whose keys share a hash tag runs whole.
    let block = lines(&[
        words(&["SET", &format!("{{{t}}}:a"), "1"]),
        words(&["INCR", &format!("{{{t}}}:a")]),
        words(&["SET", &format!("{{{t}}}:b"), "x"]),
    ]);
    assert_eq!(
        post(&node, "a", "atomic", &block).await,
        "Status(\"OK\")\nInteger(2)\nStatus(\"OK\")"
    );
    // One over two slots is refused before anything is sent.
    let (x, y) = (format!("{t}:x1"), format!("{t}:y2"));
    assert_ne!(keyslot(nodes[0], &x).await, keyslot(nodes[0], &y).await);
    let block = lines(&[words(&["SET", &x, "1"]), words(&["SET", &y, "1"])]);
    let e = post(&node, "a", "atomic", &block).await;
    assert!(e.contains("NotAllowed") && e.contains("one slot"), "{e}");
    for k in [&x, &y] {
        let (_, at) = owner(nodes[0], keyslot(nodes[0], k).await).await;
        assert_eq!(resp(at, &["EXISTS", k]).await, R::I(0));
    }
    // A command that reads one node only, or whose keys the node does not
    // know, is refused.
    let e = post(&node, "a", "command", "KEYS\n*").await;
    assert!(
        e.contains("NotAllowed") && e.contains("cluster mode"),
        "{e}"
    );
    // A keyless command goes to a primary.
    assert_eq!(
        post(&node, "a", "command", "PING").await,
        "Status(\"PONG\")"
    );
    // No node's address in an answer or a log line.
    let logged = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    for n in &nodes[1..] {
        assert!(!logged.contains(&hidden(*n)), "a node's port was logged");
    }
}

/// What the writer saw of one key: increments acknowledged, and those
/// whose outcome is unknown.
#[derive(Default, Clone, Copy)]
struct Seen {
    acked: i64,
    unknown: i64,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_migrated_under_calls_loses_no_acknowledged_command() {
    let nodes = cluster_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        start(
            dir.path(),
            &[(
                "cache",
                format!("redis://{}", nodes[0]),
                Some(RedisMode::Cluster),
            )],
            &["127.0.0.1"],
        )
        .await,
    );
    let t = tag("mig");
    let keys: Vec<String> = (0..20).map(|i| format!("{{{t}}}:{i}")).collect();
    let slot = keyslot(nodes[0], &keys[0]).await;
    let (src_id, src) = owner(nodes[0], slot).await;
    let (dst_id, dst) = primaries(nodes[0])
        .await
        .into_iter()
        .find(|(_, a, _)| *a != src)
        .map(|(id, a, _)| (id, a))
        .unwrap();

    let sets: Vec<Vec<String>> = keys.iter().map(|k| words(&["SET", k, "0"])).collect();
    let answer = post(&node, "w", "pipeline", &lines(&sets)).await;
    assert!(!answer.contains("error"), "{answer}");

    // A writer: one command, then a pipeline of two, in turn.
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(vec![Seen::default(); keys.len()]));
    let calls = Arc::new(AtomicUsize::new(0));
    let writer = {
        let (node, stop, seen, calls, keys) = (
            Arc::clone(&node),
            Arc::clone(&stop),
            Arc::clone(&seen),
            Arc::clone(&calls),
            keys.clone(),
        );
        tokio::spawn(async move {
            let mut n = 0usize;
            while !stop.load(Ordering::SeqCst) {
                n += 1;
                calls.fetch_add(1, Ordering::SeqCst);
                let (i, j) = (n % keys.len(), (n * 7 + 3) % keys.len());
                if n.is_multiple_of(2) {
                    let a =
                        post(&node, "w", "command?ms=3000", &format!("INCR\n{}", keys[i])).await;
                    let mut s = seen.lock().unwrap();
                    if a.starts_with("Integer(") {
                        s[i].acked += 1;
                    } else if !a.contains("Unavailable") {
                        // `unavailable`: it did not run.
                        assert!(a.contains("UnknownOutcome") || a.contains("Timeout"), "{a}");
                        s[i].unknown += 1;
                    }
                } else {
                    let body = lines(&[words(&["INCR", &keys[i]]), words(&["INCR", &keys[j]])]);
                    let a = post(&node, "w", "pipeline?ms=3000", &body).await;
                    let mut s = seen.lock().unwrap();
                    if a.starts_with("error") {
                        if !a.contains("Unavailable") {
                            assert!(a.contains("UnknownOutcome") || a.contains("Timeout"), "{a}");
                            s[i].unknown += 1;
                            s[j].unknown += 1;
                        }
                    } else {
                        let replies: Vec<&str> = a.lines().collect();
                        assert_eq!(replies.len(), 2, "{a}");
                        for (k, r) in [i, j].into_iter().zip(replies) {
                            // A command that kept meeting a moving slot
                            // did not run.
                            if r.starts_with("Integer(") {
                                s[k].acked += 1;
                            } else {
                                assert!(r.contains("TRYAGAIN"), "{r}");
                            }
                        }
                    }
                }
            }
        })
    };

    tokio::time::sleep(Duration::from_millis(300)).await;
    // The slot moves from `src` to `dst` key by key, as `valkey-cli
    // --cluster reshard` does, slowly enough for calls to meet each step.
    let ok = |r: R| assert_eq!(r, R::S("OK".into()));
    ok(resp(
        dst,
        &[
            "CLUSTER",
            "SETSLOT",
            &slot.to_string(),
            "IMPORTING",
            &src_id,
        ],
    )
    .await);
    ok(resp(
        src,
        &[
            "CLUSTER",
            "SETSLOT",
            &slot.to_string(),
            "MIGRATING",
            &dst_id,
        ],
    )
    .await);
    loop {
        let R::A(batch) = resp(src, &["CLUSTER", "GETKEYSINSLOT", &slot.to_string(), "1"]).await
        else {
            panic!("GETKEYSINSLOT");
        };
        let Some(k) = batch.first() else { break };
        let k = k.text();
        let moved = resp(
            src,
            &[
                "MIGRATE",
                &dst.ip().to_string(),
                &dst.port().to_string(),
                &k,
                "0",
                "5000",
            ],
        )
        .await;
        assert!(
            matches!(&moved, R::S(s) if s == "OK" || s == "NOKEY"),
            "{moved:?}"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    for at in primaries(nodes[0]).await.into_iter().map(|(_, a, _)| a) {
        ok(resp(
            at,
            &["CLUSTER", "SETSLOT", &slot.to_string(), "NODE", &dst_id],
        )
        .await);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    writer.await.unwrap();
    assert!(calls.load(Ordering::SeqCst) > 20, "calls met the migration");

    // Every acknowledged increment is on the new owner, and nothing beyond
    // what may have run.
    let seen = seen.lock().unwrap().clone();
    let mut acked = 0;
    for (k, s) in keys.iter().zip(&seen) {
        let value: i64 = resp(dst, &["GET", k]).await.text().parse().unwrap();
        assert!(
            value >= s.acked && value <= s.acked + s.unknown,
            "{k}: {value} on the server, {} acknowledged, {} unknown",
            s.acked,
            s.unknown
        );
        acked += s.acked;
    }
    assert!(acked > 0);
    assert_eq!(owner(nodes[0], slot).await.1, dst);
    // The binding goes on to the new owner.
    let a = post(&node, "w", "command", &format!("GET\n{}", keys[0])).await;
    assert!(a.starts_with("Bulk("), "{a}");
}

fn run(cmd: &str, port: u16) {
    let cmd = cmd.replace("{port}", &port.to_string());
    let status = std::process::Command::new("sh")
        .arg("-c")
        .arg(&cmd)
        .status()
        .unwrap();
    assert!(status.success(), "{cmd}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_primary_killed_inside_atomic_blocks_never_answers_a_part() {
    let nodes = cluster_or_skip!();
    let (Some(kill), Some(restart)) = (
        skips::var("WASMKEEP_TEST_REDIS_CLUSTER_KILL"),
        skips::var("WASMKEEP_TEST_REDIS_CLUSTER_START"),
    ) else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let t = tag("kill");
    let (a, b) = (format!("{{{t}}}:a"), format!("{{{t}}}:b"));
    let slot = keyslot(nodes[0], &a).await;
    let (_, victim) = owner(nodes[0], slot).await;
    // The seed is a node that stays up.
    let seed = *nodes.iter().find(|n| **n != victim).unwrap();
    let node = Arc::new(
        start(
            dir.path(),
            &[("cache", format!("redis://{seed}"), Some(RedisMode::Cluster))],
            &["127.0.0.1"],
        )
        .await,
    );
    let block = lines(&[words(&["INCR", &a]), words(&["INCR", &b])]);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (node, stop, block) = (Arc::clone(&node), Arc::clone(&stop), block.clone());
        tokio::spawn(async move {
            let (mut acked, mut failed) = (0i64, 0usize);
            while !stop.load(Ordering::SeqCst) {
                let answer = post(&node, "k", "atomic?ms=1000", &block).await;
                if answer.starts_with("error") {
                    assert!(
                        answer.contains("UnknownOutcome")
                            || answer.contains("Unavailable")
                            || answer.contains("Timeout"),
                        "{answer}"
                    );
                    failed += 1;
                    continue;
                }
                // The block's result, whole: both incremented together.
                let replies: Vec<&str> = answer.lines().collect();
                assert_eq!(replies.len(), 2, "{answer}");
                assert!(replies[0].starts_with("Integer("), "{answer}");
                assert_eq!(replies[0], replies[1], "{answer}");
                acked += 1;
            }
            (acked, failed)
        })
    };
    tokio::time::sleep(Duration::from_millis(400)).await;
    run(&kill, victim.port());
    tokio::time::sleep(Duration::from_millis(2500)).await;
    run(&restart, victim.port());
    // Back with its slots, and the binding with it.
    let mut back = false;
    for _ in 0..300 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let Ok(Ok(stream)) =
            tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(victim)).await
        else {
            continue;
        };
        drop(stream);
        if let R::S(info) = resp(victim, &["CLUSTER", "INFO"]).await
            && info.contains("cluster_state:ok")
            && post(&node, "probe", "command", &format!("GET\n{a}"))
                .await
                .starts_with("Bulk(")
        {
            back = true;
            break;
        }
    }
    assert!(back, "the killed node did not come back");
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    let (acked, failed) = writer.await.unwrap();
    assert!(failed > 0, "the kill met a block");
    // Never a part: both keys equal, and every acknowledged block counted.
    let va: i64 = resp(victim, &["GET", &a]).await.text().parse().unwrap();
    let vb: i64 = resp(victim, &["GET", &b]).await.text().parse().unwrap();
    assert_eq!(va, vb);
    assert!(va >= acked, "{va} on the server, {acked} acknowledged");
}

// ---------------------------------------------------------------------
// Against scripted nodes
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

/// A scripted node on 127.0.0.1: what it answers each command, and how
/// many connections it accepted.
async fn scripted(
    answer: impl Fn(&[String]) -> String + Send + Sync + 'static,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let answer = Arc::new(answer);
    let count = Arc::clone(&accepted);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            let answer = Arc::clone(&answer);
            tokio::spawn(async move {
                let mut r = BufReader::new(stream);
                while let Some(cmd) = command(&mut r).await {
                    let out = answer(&cmd);
                    if r.get_mut().write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, accepted)
}

/// The connections open to a set of scripted nodes, shared between them:
/// a second handle on each one's socket, to look at it without reading.
#[derive(Default)]
struct Open {
    next: AtomicUsize,
    live: Mutex<HashMap<usize, std::net::TcpStream>>,
}

impl Open {
    /// A connection just accepted: counted with those whose client has not
    /// closed them, and the count returned. One the client closed is not
    /// counted even before its own task reads the end: a node slow to read
    /// it (a loaded runner) would otherwise count a connection the binding
    /// no longer holds while the binding opens the next one in its place.
    fn accepted(&self, stream: TcpStream) -> (usize, TcpStream, usize) {
        let id = self.next.fetch_add(1, Ordering::SeqCst);
        let stream = stream.into_std().unwrap();
        let seen = stream.try_clone().unwrap();
        let stream = TcpStream::from_std(stream).unwrap();
        let mut live = self.live.lock().unwrap();
        live.retain(|_, s| !closed_by_peer(s));
        live.insert(id, seen);
        (id, stream, live.len())
    }

    fn gone(&self, id: usize) {
        self.live.lock().unwrap().remove(&id);
    }
}

/// Whether the client closed `s`: its end is the next thing to read. One
/// with a command still to read is open.
fn closed_by_peer(s: &std::net::TcpStream) -> bool {
    let mut byte = [0u8; 1];
    match s.peek(&mut byte) {
        Ok(0) => true,
        Ok(_) => false,
        Err(e) => e.kind() != std::io::ErrorKind::WouldBlock,
    }
}

/// A scripted cluster node that answers `GET` after `delay`, counting in
/// `open` the connections open to it (and to the others sharing it), and
/// in `most` the most at once. It reads a connection's end late, as a
/// loaded runner may (#694's test read 3 on CI that way): the count must
/// not depend on when.
async fn counting(
    answer: impl Fn(&[String]) -> String + Send + Sync + 'static,
    delay: Duration,
    open: Arc<Open>,
    most: Arc<AtomicUsize>,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let answer = Arc::new(answer);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (id, stream, now) = open.accepted(stream);
            most.fetch_max(now, Ordering::SeqCst);
            let (answer, open) = (Arc::clone(&answer), Arc::clone(&open));
            tokio::spawn(async move {
                let mut r = BufReader::new(stream);
                while let Some(cmd) = command(&mut r).await {
                    if cmd.first().is_some_and(|c| c.eq_ignore_ascii_case("GET")) {
                        tokio::time::sleep(delay).await;
                    }
                    let out = answer(&cmd);
                    if r.get_mut().write_all(out.as_bytes()).await.is_err() {
                        break;
                    }
                }
                // The end read late on purpose.
                tokio::time::sleep(Duration::from_millis(50)).await;
                open.gone(id);
            });
        }
    });
    addr
}

/// ADR 0055, section 9: a cluster binding's connections to all its
/// primaries together stay within the node's bound, here the whole total
/// of a node alone (2, under a `pool` of 4), however the calls spread over
/// the primaries; the calls past it wait or answer `pool busy`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_bindings_primaries_together_stay_inside_the_nodes_claim() {
    let (open, most) = (Arc::new(Open::default()), Arc::new(AtomicUsize::new(0)));
    let both = Arc::new(OnceLock::<(SocketAddr, SocketAddr)>::new());
    let answer = |both: Arc<OnceLock<(SocketAddr, SocketAddr)>>| {
        move |cmd: &[String]| -> String {
            let (a, b) = *both.get().unwrap();
            let upper: Vec<String> = cmd.iter().map(|w| w.to_ascii_uppercase()).collect();
            match upper.first().map(String::as_str) {
                Some("PING") => "+PONG\r\n".into(),
                Some("CLUSTER") => shards(&[(0, 8191, a), (8192, 16383, b)]),
                Some("GET") => bulk("v"),
                _ => "+OK\r\n".into(),
            }
        }
    };
    let delay = Duration::from_millis(300);
    let a = counting(
        answer(Arc::clone(&both)),
        delay,
        Arc::clone(&open),
        Arc::clone(&most),
    )
    .await;
    let b = counting(
        answer(Arc::clone(&both)),
        delay,
        Arc::clone(&open),
        Arc::clone(&most),
    )
    .await;
    both.set((a, b)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        start_with(
            dir.path(),
            &[("cache", format!("redis://{a}"), Some(RedisMode::Cluster))],
            &[
                &format!("127.0.0.1:{}", a.port()),
                &format!("127.0.0.1:{}", b.port()),
            ],
            Some(2),
        )
        .await,
    );
    // `bar` is `a`'s slot (5061), `foo` is `b`'s (12182).
    let calls: Vec<_> = (0..8)
        .map(|i| {
            let node = Arc::clone(&node);
            tokio::spawn(async move {
                let key = if i % 2 == 0 { "bar" } else { "foo" };
                post(&node, &format!("x{i}"), "command", &format!("GET\n{key}")).await
            })
        })
        .collect();
    for call in calls {
        call.await.unwrap();
    }
    assert!(most.load(Ordering::SeqCst) > 0, "no call reached a primary");
    assert!(
        most.load(Ordering::SeqCst) <= 2,
        "{} connections at once to the primaries, above the node's bound of 2",
        most.load(Ordering::SeqCst)
    );
}

fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

/// A `CLUSTER SHARDS` answer: each `(first slot, last slot, primary)`.
fn shards(of: &[(u16, u16, SocketAddr)]) -> String {
    let mut out = format!("*{}\r\n", of.len());
    for (lo, hi, at) in of {
        out.push_str("*4\r\n");
        out.push_str(&bulk("slots"));
        out.push_str(&format!("*2\r\n:{lo}\r\n:{hi}\r\n"));
        out.push_str(&bulk("nodes"));
        out.push_str("*1\r\n*8\r\n");
        out.push_str(&bulk("port"));
        out.push_str(&format!(":{}\r\n", at.port()));
        out.push_str(&bulk("endpoint"));
        out.push_str(&bulk(&at.ip().to_string()));
        out.push_str(&bulk("role"));
        out.push_str(&bulk("master"));
        out.push_str(&bulk("health"));
        out.push_str(&bulk("online"));
    }
    out
}

/// A scripted node whose binding user may (`open`) or may not run
/// `MIGRATE` and `CLUSTER MEET`, in a cluster of `map`: every command it
/// reads goes to `seen`.
async fn acl_node(
    open: bool,
    map: Arc<OnceLock<[SocketAddr; 2]>>,
    seen: Arc<Mutex<Vec<String>>>,
) -> SocketAddr {
    scripted(move |cmd| {
        let [a, b] = *map.get().unwrap();
        let upper: Vec<String> = cmd.iter().map(|w| w.to_ascii_uppercase()).collect();
        seen.lock().unwrap().push(upper.join(" "));
        match upper.first().map(String::as_str) {
            Some("PING") => "+PONG\r\n".into(),
            Some("CLUSTER") if upper.get(1).map(String::as_str) == Some("SHARDS") => {
                shards(&[(0, 8191, a), (8192, 16383, b)])
            }
            Some("MIGRATE") if open => "-NOKEY\r\n".into(),
            Some("MIGRATE") => {
                "-NOPERM User u has no permissions to run the 'migrate' command\r\n".into()
            }
            Some("CLUSTER") if open => "-ERR Port number is out of range\r\n".into(),
            Some("CLUSTER") => {
                "-NOPERM User u has no permissions to run the 'cluster|meet' command\r\n".into()
            }
            Some("EVAL") => ":1\r\n".into(),
            _ => "+OK\r\n".into(),
        }
    })
    .await
    .0
}

/// #604: a pipeline over two primaries whose script goes to a node where
/// the binding user may run `MIGRATE` or `CLUSTER MEET` is refused whole,
/// `not-allowed`, before any part is sent: the `SET` for the other node
/// never reaches it. With both nodes closed, it runs. `bar` hashes to slot
/// 5061 (`a`'s), `foo` to 12182 (`b`'s).
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_pipeline_with_a_script_for_an_open_node_sends_nothing() {
    for b_open in [true, false] {
        let map = Arc::new(OnceLock::<[SocketAddr; 2]>::new());
        let (seen_a, seen_b) = (Arc::default(), Arc::default());
        let a = acl_node(false, Arc::clone(&map), Arc::clone(&seen_a)).await;
        let b = acl_node(b_open, Arc::clone(&map), Arc::clone(&seen_b)).await;
        map.set([a, b]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let node = start(
            dir.path(),
            &[("cache", format!("redis://{a}"), Some(RedisMode::Cluster))],
            &["127.0.0.0/8"],
        )
        .await;
        // The map loads with the first connection: a call before it.
        post(&node, "x", "command", "GET\nbar").await;
        let body = lines(&[
            words(&["SET", "bar", "v"]),
            words(&["EVAL", "return 1", "1", "foo"]),
        ]);
        let answer = post(&node, "x", "pipeline", &body).await;
        let sets = |seen: &Mutex<Vec<String>>| {
            seen.lock()
                .unwrap()
                .iter()
                .filter(|c| c.starts_with("SET ") || c.starts_with("EVAL "))
                .count()
        };
        if b_open {
            assert!(
                answer.contains("NotAllowed") && answer.contains("-migrate"),
                "{answer}"
            );
            assert_eq!(sets(&seen_a), 0, "the SET for a was sent");
            assert_eq!(sets(&seen_b), 0, "the script was sent");
        } else {
            assert!(!answer.contains("NotAllowed"), "{answer}");
            assert_eq!((sets(&seen_a), sets(&seen_b)), (1, 1), "{answer}");
        }
    }
}

/// Every node a server names is checked before it is dialled: a cluster
/// whose node `a` (allowed) lists node `b` (not allowed). `bar` hashes to
/// slot 5061 (`a`'s), `foo` to 12182 (`b`'s), `{bar}2` to `bar`'s.
#[tokio::test(flavor = "multi_thread")]
async fn a_redirect_to_a_node_not_allowed_is_refused_and_never_dialled() {
    let (b, b_accepted) = scripted(|_| "+OK\r\n".into()).await;
    let (c, c_accepted) = scripted(|_| "+OK\r\n".into()).await;
    let a_addr = Arc::new(OnceLock::<SocketAddr>::new());
    let seen_a = Arc::clone(&a_addr);
    let (a, _) = scripted(move |cmd| {
        let a = *seen_a.get().unwrap();
        let upper: Vec<String> = cmd.iter().map(|w| w.to_ascii_uppercase()).collect();
        match upper
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["PING"] => "+PONG\r\n".into(),
            ["CLUSTER", "SHARDS"] => shards(&[(0, 8191, a), (8192, 16383, b)]),
            // A node the cluster never listed: not followed.
            ["GET", "{BAR}2"] => format!("-MOVED 5061 127.0.0.1:{}\r\n", c.port()),
            ["GET", _] => format!("-MOVED 5061 127.0.0.1:{}\r\n", b.port()),
            _ => "+OK\r\n".into(),
        }
    })
    .await;
    a_addr.set(a).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let node = start(
        dir.path(),
        &[
            ("cache", format!("redis://{a}"), Some(RedisMode::Cluster)),
            ("plain", format!("redis://{a}"), None),
        ],
        &[&format!("127.0.0.1:{}", a.port())],
    )
    .await;

    // To a node the cluster never listed: not followed; the call gives up
    // after its rounds, nothing having run.
    let e = post(&node, "x", "command", "GET\n{bar}2").await;
    assert!(
        e.contains("Unavailable") && e.contains("did not run"),
        "{e}"
    );
    // `a` moves the slot to `b`, listed but not allowed: refused.
    let e = post(&node, "x", "command", "GET\nbar").await;
    assert!(e.contains("NotAllowed") && e.contains("outside"), "{e}");
    // A slot `b` holds from the start: refused before any dial.
    let e = post(&node, "x", "command", "GET\nfoo").await;
    assert!(e.contains("NotAllowed") && e.contains("outside"), "{e}");
    let p = post(&node, "x", "pipeline", "GET\nfoo\n;;\nGET\nbar").await;
    assert!(p.contains("NotAllowed") && p.contains("outside"), "{p}");
    for answer in [&e, &p] {
        assert!(
            !answer.contains(&hidden(b)) && !answer.contains(&hidden(c)),
            "{answer}"
        );
    }
    assert_eq!(b_accepted.load(Ordering::SeqCst), 0, "b was dialled");
    assert_eq!(c_accepted.load(Ordering::SeqCst), 0, "c was dialled");

    // #596: outside cluster mode, the redirect reaches the guest as a
    // fixed text, whole or in a pipeline.
    let e = post(&node, "x", "command?b=plain", "GET\nbar").await;
    assert!(
        e.contains("Server") && e.contains("mode = \\\"cluster\\\""),
        "{e}"
    );
    let p = post(&node, "x", "pipeline?b=plain", "GET\nbar\n;;\nSET\nk\nv").await;
    assert!(
        p.contains("mode = \"cluster\"") && p.ends_with("Status(\"OK\")"),
        "{p}"
    );
    for answer in [&e, &p] {
        assert!(
            !answer.contains(&hidden(b)) && !answer.contains("MOVED"),
            "{answer}"
        );
    }
    let logged = String::from_utf8_lossy(&logs().lock().unwrap()).into_owned();
    assert!(
        !logged.contains(&hidden(b)) && !logged.contains(&hidden(c)),
        "a node's port was logged"
    );
}

/// #627: the node opens the whole loopback range, but the binding's own
/// `allow-connection` names node `a` alone. Node `b`, which the cluster
/// lists in `CLUSTER SHARDS` and names in a `MOVED`, is never dialled, so
/// it never receives the binding's password, and the calls answer
/// `not-allowed` naming the binding and the key, never the address. A
/// binding whose URL names `b` itself is refused the same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_outside_the_bindings_allow_connection_never_gets_its_credentials() {
    let (b, b_accepted) = scripted(|_| "+OK\r\n".into()).await;
    let a_addr = Arc::new(OnceLock::<SocketAddr>::new());
    let seen_a = Arc::clone(&a_addr);
    let (a, _) = scripted(move |cmd| {
        let a = *seen_a.get().unwrap();
        let upper: Vec<String> = cmd.iter().map(|w| w.to_ascii_uppercase()).collect();
        match upper
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["PING"] => "+PONG\r\n".into(),
            ["CLUSTER", "SHARDS"] => shards(&[(0, 8191, a), (8192, 16383, b)]),
            ["GET", _] => format!("-MOVED 5061 127.0.0.1:{}\r\n", b.port()),
            _ => "+OK\r\n".into(),
        }
    })
    .await;
    a_addr.set(a).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let node = start_scoped(
        dir.path(),
        &[
            (
                "cache",
                format!("redis://:pw@{a}"),
                Some(RedisMode::Cluster),
            ),
            ("far", format!("redis://:pw@{b}"), Some(RedisMode::Cluster)),
        ],
        &["127.0.0.0/8"],
        &[&format!("[127.0.0.1/32]:{}", a.port())],
    )
    .await;

    // `a` moves the slot to `b`: refused by the binding's set.
    let moved = post(&node, "x", "command?b=cache", "GET\nbar").await;
    // A slot `b` holds from the start: refused before any dial.
    let listed = post(&node, "x", "command?b=cache", "GET\nfoo").await;
    let piped = post(&node, "x", "pipeline?b=cache", "GET\nfoo\n;;\nGET\nbar").await;
    for answer in [&moved, &listed, &piped] {
        assert!(
            answer.contains("NotAllowed")
                && answer.contains("connection cache")
                && answer.contains("allow-connection"),
            "{answer}"
        );
        assert!(!answer.contains(&hidden(b)), "{answer}");
    }
    // A seed outside the set: never dialled either.
    let far = post(&node, "x", "command?b=far", "GET\nfoo").await;
    assert!(
        far.contains("NotAllowed")
            && far.contains("connection far")
            && far.contains("allow-connection"),
        "{far}"
    );
    assert!(!far.contains(&hidden(b)), "{far}");
    assert_eq!(b_accepted.load(Ordering::SeqCst), 0, "b was dialled");
}

/// #662: a cluster binding over three primaries, with a static map and
/// steady calls spread over every primary, keeps its connections. Seen in
/// a test cluster: a binding of `pool = 5` reopened about 70 connections
/// a second with nothing moving. `hello` hashes to slot 866, `bar` to
/// 5061, `foo` to 12182: one key per primary.
///
/// The binding's one bound is shared by every primary: a call to a
/// primary with a connection in use or being opened waits for it, and
/// closes another primary's idle connection to open its own only when its
/// primary has none, or that idle one has sat unused (`connect/pool.rs`,
/// `checkout`).
#[tokio::test(flavor = "multi_thread")]
async fn a_static_cluster_under_steady_calls_keeps_its_connections() {
    let all = Arc::new(OnceLock::<[SocketAddr; 3]>::new());
    let mut nodes = Vec::new();
    for _ in 0..3 {
        let map = Arc::clone(&all);
        nodes.push(
            scripted(move |cmd| {
                let [a, b, c] = *map.get().unwrap();
                let upper: Vec<String> = cmd.iter().map(|w| w.to_ascii_uppercase()).collect();
                match upper
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .as_slice()
                {
                    ["PING"] => "+PONG\r\n".into(),
                    ["CLUSTER", "SHARDS"] => {
                        shards(&[(0, 5000, a), (5001, 10000, b), (10001, 16383, c)])
                    }
                    ["GET", _] => "$1\r\nx\r\n".into(),
                    _ => "+OK\r\n".into(),
                }
            })
            .await,
        );
    }
    all.set([nodes[0].0, nodes[1].0, nodes[2].0]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        start(
            dir.path(),
            &[(
                "cache",
                format!("redis://{}", nodes[0].0),
                Some(RedisMode::Cluster),
            )],
            &["127.0.0.0/8"],
        )
        .await,
    );
    // Warm: each primary has been reached once.
    for key in ["hello", "bar", "foo"] {
        let r = post(&node, "warm", "command", &format!("GET\n{key}")).await;
        assert_eq!(r, "Bulk([120])");
    }
    let warm: usize = nodes.iter().map(|(_, n)| n.load(Ordering::SeqCst)).sum();
    // Twelve actors at once, each 30 calls over the three primaries.
    let started = std::time::Instant::now();
    let mut calls = Vec::new();
    for i in 0..12 {
        let node = Arc::clone(&node);
        calls.push(tokio::spawn(async move {
            for j in 0..30 {
                let key = ["hello", "bar", "foo"][(i + j) % 3];
                let r = post(&node, &format!("x{i}"), "command", &format!("GET\n{key}")).await;
                assert_eq!(r, "Bulk([120])");
            }
        }));
    }
    for c in calls {
        c.await.unwrap();
    }
    let total: usize = nodes.iter().map(|(_, n)| n.load(Ordering::SeqCst)).sum();
    let took = started.elapsed();
    // At most a pool's worth of connections beyond the warm ones: 360
    // calls with nothing moving must not reopen connections call by call.
    // And one for each quarter of a second: on a slow machine the calls
    // take long enough for a primary to leave a connection unused for that
    // time while another's calls wait, and it is then given to them.
    let at_most = 4 + usize::try_from(took.as_millis() / 250).unwrap();
    assert!(
        total - warm <= at_most,
        "{} connections opened for 360 calls in {took:?} ({warm} to warm up)",
        total - warm
    );
}
