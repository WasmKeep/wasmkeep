//! Actor admission returns retryable HTTP responses before opening a database.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

async fn start(data: &Path, max_resident: usize) -> (SocketAddr, oneshot::Sender<()>) {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    let wasm = WASM.get_or_init(|| guests::build_guest("../../examples/counter", "counter"));
    start_with_wasm(data, max_resident, wasm).await
}

async fn start_with_wasm(
    data: &Path,
    max_resident: usize,
    wasm: &[u8],
) -> (SocketAddr, oneshot::Sender<()>) {
    start_ruled(
        data,
        max_resident,
        wasm,
        wasmkeep_server::AccessRules::default(),
    )
    .await
}

async fn start_ruled(
    data: &Path,
    max_resident: usize,
    wasm: &[u8],
    access: wasmkeep_server::AccessRules,
) -> (SocketAddr, oneshot::Sender<()>) {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 64,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(wasm).unwrap();
    let mut config = ActorConfig::new(data);
    config.mailbox.max_resident = max_resident;
    config.mailbox.idle_timeout = Duration::from_secs(600);
    config.access = access;
    let service = ActorService::new(
        runtime,
        config,
        vec![("counter".into(), component, wasm.to_vec())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    (addr, stop)
}

#[derive(Debug)]
struct Reply {
    status: u16,
    retry_after: Option<String>,
    body: String,
}

async fn request(addr: SocketAddr, method: &str, name: &str) -> Reply {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} /actor/counter/{name} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_string(&mut raw))
        .await
        .expect("HTTP request timed out")
        .unwrap();
    let (headers, body) = raw.split_once("\r\n\r\n").expect("HTTP response headers");
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    let retry_after = headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("retry-after")
            .then(|| value.trim().to_owned())
    });
    let chunked = headers.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("transfer-encoding") && value.trim() == "chunked"
        })
    });
    let mut decoded = String::new();
    if chunked {
        let mut rest = body;
        loop {
            let (length, tail) = rest.split_once("\r\n").expect("chunk header");
            let length = usize::from_str_radix(length, 16).unwrap();
            if length == 0 {
                break;
            }
            decoded.push_str(&tail[..length]);
            rest = &tail[length + 2..];
        }
    } else {
        decoded.push_str(body);
    }
    Reply {
        status,
        retry_after,
        body: decoded,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zero_resident_capacity_returns_retryable_503_without_creating_a_database() {
    let data = tempfile::tempdir().unwrap();
    let (addr, _stop) = start(data.path(), 0).await;
    let reply = request(addr, "POST", "rejected").await;
    assert_eq!(reply.status, 503, "{reply:?}");
    assert_eq!(reply.retry_after.as_deref(), Some("1"), "{reply:?}");
    assert!(
        !data
            .path()
            .join("state/default/default/actors/counter/rejected.db")
            .exists(),
        "a rejected admission created an actor database"
    );
}

async fn value(addr: SocketAddr, method: &str, name: &str) -> u64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    for _ in 0..1000 {
        let reply = request(addr, method, name).await;
        match reply.status {
            200 => return reply.body.trim().parse().expect("counter value"),
            503 => {
                assert_eq!(reply.retry_after.as_deref(), Some("1"), "{reply:?}");
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "admission did not recover"
                );
                // Exercise the admission race sooner than the advisory
                // Retry-After delay; only explicit refusals are retried.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            _ => panic!("expected success or a retryable admission refusal: {reply:?}"),
        }
    }
    panic!("bounded admission retries exhausted")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_resident_cap_preserves_state_across_repeated_evictions() {
    let data = tempfile::tempdir().unwrap();
    let (addr, _stop) = start(data.path(), 2).await;
    for expected in 1..=2 {
        for actor in 0..12 {
            assert_eq!(
                value(addr, "POST", &format!("a{actor}")).await,
                expected,
                "actor {actor} after repeated eviction"
            );
        }
    }
    for actor in 0..12 {
        assert_eq!(value(addr, "GET", &format!("a{actor}")).await, 2);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zero_resident_capacity_refuses_websocket_upgrade_before_switching_protocols() {
    let data = tempfile::tempdir().unwrap();
    let (addr, _stop) = start(data.path(), 0).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            b"GET /actor/counter/rejected HTTP/1.1\r\nHost: t\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        )
        .await
        .unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !raw.windows(4).any(|part| part == b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let count = stream.read(&mut chunk).await.unwrap();
            assert_ne!(count, 0, "closed before response headers");
            raw.extend_from_slice(&chunk[..count]);
        }
    })
    .await
    .expect("WebSocket upgrade timed out");
    let reply = String::from_utf8(raw).unwrap();
    assert!(reply.starts_with("HTTP/1.1 503"), "{reply}");
    assert!(
        reply
            .lines()
            .any(|line| line.eq_ignore_ascii_case("retry-after: 1")),
        "{reply}"
    );
    assert!(
        !data
            .path()
            .join("state/default/default/actors/counter/rejected.db")
            .exists()
    );
}

/// A handshake the connection cannot complete is refused before the
/// actor is touched (#486): its open hook would run before the 101, so an
/// HTTP/1.0 upgrade (no upgrade there) or a malformed key must not create
/// or wake the actor.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_websocket_handshake_never_reaches_the_actor() {
    let data = tempfile::tempdir().unwrap();
    let (addr, _stop) = start(data.path(), 2).await;
    let key = "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    let cases = [
        ("http10", "HTTP/1.0", "Connection: Upgrade\r\n", key),
        (
            "short-key",
            "HTTP/1.1",
            "Connection: Upgrade\r\n",
            "Sec-WebSocket-Key: x\r\n",
        ),
        ("no-connection-upgrade", "HTTP/1.1", "", key),
    ];
    for (name, version, connection, key) in cases {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /actor/counter/{name} {version}\r\nHost: t\r\nUpgrade: websocket\r\n{connection}Sec-WebSocket-Version: 13\r\n{key}\r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !raw.windows(4).any(|part| part == b"\r\n\r\n") {
                let mut chunk = [0; 1024];
                let count = stream.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0, "{name}: closed before response headers");
                raw.extend_from_slice(&chunk[..count]);
            }
        })
        .await
        .expect("WebSocket upgrade timed out");
        let reply = String::from_utf8(raw).unwrap();
        assert_eq!(
            reply.split_whitespace().nth(1),
            Some("400"),
            "{name}: {reply}"
        );
        assert!(
            !data
                .path()
                .join(format!("state/default/default/actors/counter/{name}.db"))
                .exists(),
            "{name}: the actor was opened"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_due_alarm_is_delivered_while_new_names_keep_the_node_at_capacity() {
    // Two slots, both kept busy by a steady stream of new names, each of
    // which waits for a slot. An alarm that comes due must get one too, not
    // keep losing the slot its eviction frees to the next new name.
    let test_actor = guests::build_guest("tests/guests/test-actor", "test_actor");
    let data = tempfile::tempdir().unwrap();
    let (addr, _stop) = start_with_wasm(data.path(), 2, &test_actor).await;
    let r = request(addr, "POST", "timer/alarm?in=500").await;
    assert_eq!(r.status, 200, "{}", r.body);

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let traffic: Vec<_> = (0..6)
        .map(|t| {
            let stop = std::sync::Arc::clone(&stop);
            tokio::spawn(async move {
                let mut i = 0;
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    let _ = request(addr, "POST", &format!("cold-{t}-{i}/fired")).await;
                    i += 1;
                }
            })
        })
        .collect();
    // A due alarm waits for a slot like a request (250 ms), behind the
    // callers already waiting, then retries with a backoff whose ceiling
    // starts at 100 ms and doubles to 5 s (docs/build/concepts.md,
    // docs/operate/monitoring.md). Its turn comes within a wait or two; on a slow
    // runner the 250 ms may still run out, so the traffic runs until the
    // alarm has run (read in process, not by a request that would make the
    // actor resident), or for 20 s after it is due: nine tries even at the
    // top of every backoff range. Before #714, the newest waiter took each
    // freed slot, and the alarm could lose wait after wait.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500 + 20_000);
    while alarm_runs_ok() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Read while the traffic still runs: a retry that lands after it
    // stops would find a free slot. The counters are this test's alone
    // because nextest runs each test in its own process.
    let (runs, retries) = (alarm_runs_ok(), alarm_admission_retries());
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    for t in traffic {
        t.await.unwrap();
    }
    assert_eq!(
        runs, 1,
        "the alarm did not run within 20 s of being due \
         ({retries} admission retries)"
    );
    // Served in turn, a due alarm was not refused once in 136 deliveries
    // like this one (one to eight cores, a real disk); when the newest
    // waiter took each slot, about half its tries were refused, up to 16
    // in a row.
    assert!(retries <= 3, "the alarm was refused {retries} times");
    // `/fired` counts successful on-alarm runs, read before anything this
    // request does could arm the alarm again.
    assert_eq!(value(addr, "GET", "timer/fired").await, 1);
}

/// The successful `on-alarm` runs on this process's metrics page (nextest
/// runs each test alone). Read in process: a request to the actor would
/// make it resident, and a delivery to a resident actor needs no slot.
fn alarm_runs_ok() -> u64 {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    page.lines()
        .filter(|l| {
            l.starts_with("wasmkeep_events_total{")
                && l.contains("kind=\"alarm\"")
                && l.contains("outcome=\"ok\"")
        })
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

/// `wasmkeep_alarm_admission_retries_total` on this process's metrics page.
fn alarm_admission_retries() -> u64 {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    page.lines()
        .find_map(|l| l.strip_prefix("wasmkeep_alarm_admission_retries_total "))
        .unwrap_or_else(|| panic!("no alarm admission retries in:\n{page}"))
        .parse()
        .unwrap()
}

/// The status a WebSocket upgrade to `counter/<name>` gets.
async fn upgrade_status(addr: SocketAddr, name: &str) -> u16 {
    handshake_status(addr, &format!("GET /actor/counter/{name} HTTP/1.1\r\nHost: t\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")).await
}

async fn handshake_status(addr: SocketAddr, req: &str) -> u16 {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !raw.windows(4).any(|part| part == b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let count = stream.read(&mut chunk).await.unwrap();
            assert_ne!(count, 0, "closed before response headers");
            raw.extend_from_slice(&chunk[..count]);
        }
    })
    .await
    .expect("WebSocket upgrade timed out");
    let reply = String::from_utf8(raw).unwrap();
    reply.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// `wasmkeep_admission_refused_total{reason="..."}` on the metrics page
/// (this process's: nextest runs each test alone).
fn refused(reason: &str) -> u64 {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let series = format!("wasmkeep_admission_refused_total{{reason=\"{reason}\"}} ");
    page.lines()
        .find_map(|l| l.strip_prefix(&series))
        .unwrap_or_else(|| panic!("no {series}in:\n{page}"))
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn admission_refusals_are_counted_by_reason() {
    // Every reason is on the page from the start, at 0.
    for reason in [
        "access",
        "capacity",
        "overloaded",
        "unavailable",
        "wrong_app",
    ] {
        assert_eq!(refused(reason), 0, "{reason}");
    }
    let data = tempfile::tempdir().unwrap();
    let (full, _stop) = start(data.path(), 0).await;
    assert_eq!(request(full, "POST", "a").await.status, 503);
    assert_eq!(request(full, "GET", "b").await.status, 503);
    assert_eq!(upgrade_status(full, "c").await, 503);
    assert_eq!(refused("capacity"), 3);

    // An internal class refuses outside requests; an `existing` one
    // refuses to create a name from outside.
    let wasm = guests::build_guest("../../examples/counter", "counter");
    let mut rules = wasmkeep_server::AccessRules::default();
    rules.set("counter", wasmkeep_server::Access::Internal);
    let other = tempfile::tempdir().unwrap();
    let (internal, _stop2) = start_ruled(other.path(), 8, &wasm, rules).await;
    assert_eq!(request(internal, "POST", "a").await.status, 403);
    let mut rules = wasmkeep_server::AccessRules::default();
    rules.set("counter", wasmkeep_server::Access::Existing);
    let third = tempfile::tempdir().unwrap();
    let (existing, _stop3) = start_ruled(third.path(), 8, &wasm, rules).await;
    assert_eq!(request(existing, "POST", "nobody").await.status, 404);
    assert_eq!(upgrade_status(internal, "a").await, 403);
    assert_eq!(upgrade_status(existing, "nobody").await, 404);
    assert_eq!(refused("access"), 4);
    assert_eq!(refused("capacity"), 3, "nothing else counted as capacity");
    assert_eq!(refused("overloaded") + refused("unavailable"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn unverified_markers_are_counted_without_a_cluster_even_on_upgrade() {
    let data = tempfile::tempdir().unwrap();
    let (addr, _stop) = start(data.path(), 1).await;
    for headers in [
        "x-wasmkeep-take: 1\r\nConnection: close",
        "x-wasmkeep-alarm-handoff: 1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
    ] {
        let req = format!("GET /actor/counter/x HTTP/1.1\r\nHost: t\r\n{headers}\r\n\r\n");
        assert_eq!(handshake_status(addr, &req).await, 503);
    }
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    assert!(
        page.lines()
            .any(|line| line == "wasmkeep_unverified_markers_refused_total 2")
    );
}
