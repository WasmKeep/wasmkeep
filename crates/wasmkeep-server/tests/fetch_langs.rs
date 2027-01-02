//! Outbound HTTP from the guest SDKs that wrap `wasi:http/outgoing-handler`
//! themselves: the same requests through the Rust SDK's `http::fetch`
//! (tests/guests/test-actor), the Go SDK's `Fetch` (tests/guests/go-fetch,
//! built by its `build.sh`) and the TypeScript SDK's `http.fetch`
//! (tests/guests/ts-fetch, `npm run build` and `npm run
//! build:starlingmonkey` there), the Python SDK's `http.fetch`
//! (tests/guests/py-fetch), the C SDK's `wk_http_fetch` and the Zig SDK's
//! `fetch` over it (tests/guests/c-fetch and zig-fetch), the D SDK's
//! `fetchUrl` and the MoonBit SDK's `fetch_url` (tests/guests/d-fetch and
//! moonbit-fetch; each guest built by its `build.sh`), against a local
//! server, must give the same answers. Each SDK's batch helper
//! (`http::fetch_all`, `FetchAll`, `http.fetchAll` on both engines,
//! `http.fetch_all`, `wk_http_fetch_all`, `fetchAll`) gives those answers
//! too, in order, and keeps its requests open at once: the server sees them
//! in flight together.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::{SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, EgressPolicy};

#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;
#[path = "support/stream_vectors.rs"]
mod stream_vectors;

fn rust_guest() -> Vec<u8> {
    guests::build_guest("tests/guests/test-actor", "test_actor")
}

fn go_guest() -> Option<Vec<u8>> {
    prebuilt("go-fetch", "go_fetch.wasm")
}

fn python_guest() -> Option<Vec<u8>> {
    prebuilt("py-fetch", "py_fetch.wasm")
}

/// Requests the [`server`] has open (from the end of the request head to
/// the end of the answer), and the most it had at once.
#[derive(Default)]
struct InFlight {
    now: AtomicUsize,
    peak: AtomicUsize,
    /// What `/release` gives `/hold`.
    release: tokio::sync::Notify,
}

/// How long `/slow` and `/slow-body` wait.
const SLOW: Duration = Duration::from_millis(500);

/// How long `/hold` waits for a `/release`: under the guests' 5 s timeout.
const HOLD: Duration = Duration::from_secs(2);

/// A prebuilt guest in tests/guests (`dir/file`), if built; with
/// `WASMKEEP_REQUIRE_LANGS` set (CI) a missing build fails instead.
fn prebuilt(dir: &str, file: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(dir)
        .join(file);
    skips::built(&path)
}

/// A plain HTTP server on 127.0.0.1:
/// - `GET /ok`: `200 hello`
/// - `GET /slow`: `200 slow`, after [`SLOW`]
/// - `GET /slow-body`: the head at once, then the body (`slow body`) after
///   [`SLOW`]
/// - `POST /echo`: `201 got N` (N bytes of body received)
/// - `GET /big`: 200 with 10,000 bytes of `y`
/// - `GET /short`: announces 100 bytes, sends 3 and closes
/// - `GET /hold`: `200 released` once a `/release` came (before or after),
///   or `200 alone` after [`HOLD`] without one
/// - `GET /release`: `200 ok`, and lets one `/hold` answer
async fn server() -> SocketAddr {
    server_counting().await.0
}

/// [`server`], and what it has in flight.
async fn server_counting() -> (SocketAddr, Arc<InFlight>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let flight = Arc::new(InFlight::default());
    let counts = Arc::clone(&flight);
    tokio::spawn(async move {
        loop {
            let Ok((mut tcp, _)) = listener.accept().await else {
                return;
            };
            let flight = Arc::clone(&counts);
            tokio::spawn(async move {
                let mut got = Vec::new();
                let mut buf = vec![0; 8192];
                let head_end = loop {
                    if let Some(i) = got.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    match tcp.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => got.extend_from_slice(&buf[..n]),
                    }
                };
                let head = String::from_utf8_lossy(&got[..head_end]).to_ascii_lowercase();
                let length: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                while got.len() < head_end + length {
                    match tcp.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => got.extend_from_slice(&buf[..n]),
                    }
                }
                let path = head.split_whitespace().nth(1).unwrap_or("").to_owned();
                let open = flight.now.fetch_add(1, Ordering::SeqCst) + 1;
                flight.peak.fetch_max(open, Ordering::SeqCst);
                let reply = match path.as_str() {
                    "/events" => {
                        let _ = tcp
                            .write_all(
                                b"HTTP/1.1 203 OK\r\nX-Test: yes\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        for piece in stream_vectors::PIECES {
                            let _ = tcp.write_all(piece).await;
                            // The guests give up after 350 ms without a byte: all of it
                            // takes longer, no gap comes near that on a busy machine.
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        Vec::new()
                    }
                    "/slow" => {
                        tokio::time::sleep(SLOW).await;
                        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow"
                            .to_vec()
                    }
                    "/slow-body" => {
                        let _ = tcp
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\n")
                            .await;
                        let _ = tcp.flush().await;
                        tokio::time::sleep(SLOW).await;
                        b"slow body".to_vec()
                    }
                    "/ok" => {
                        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
                            .to_vec()
                    }
                    "/hold" => {
                        let released = tokio::time::timeout(HOLD, flight.release.notified())
                            .await
                            .is_ok();
                        let body = if released { "released" } else { "alone" };
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .into_bytes()
                    }
                    "/release" => {
                        // A permit kept if no `/hold` waits yet.
                        flight.release.notify_one();
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                            .to_vec()
                    }
                    "/echo" => {
                        let body = format!("got {length}");
                        format!(
                            "HTTP/1.1 201 Created\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .into_bytes()
                    }
                    "/exact" => {
                        let mut r =
                            b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n"
                                .to_vec();
                        r.extend(std::iter::repeat_n(b'y', 4096));
                        r
                    }
                    "/big" => {
                        let mut r =
                            b"HTTP/1.1 200 OK\r\nContent-Length: 10000\r\nConnection: close\r\n\r\n".to_vec();
                        r.extend(std::iter::repeat_n(b'y', 10_000));
                        r
                    }
                    "/short" => {
                        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nabc"
                            .to_vec()
                    }
                    _ => {
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec()
                    }
                };
                let _ = tcp.write_all(&reply).await;
                let _ = tcp.shutdown().await;
                flight.now.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (addr, flight)
}

async fn start(data: &Path, wasm: &[u8], egress: EgressPolicy) -> SocketAddr {
    start_service(data, wasm, egress).await.0
}

/// [`start`], with the service (actors stay resident for a minute).
async fn start_service(
    data: &Path,
    wasm: &[u8],
    egress: EgressPolicy,
) -> (SocketAddr, ActorService) {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        // What an SDK answers, not how fast.
        cpu_budget: Duration::from_secs(1),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    let mut config = ActorConfig::new(data);
    config.egress = egress;
    config.mailbox.idle_timeout = Duration::from_secs(60);
    let service = ActorService::new(
        runtime,
        config,
        vec![("t".into(), component, wasm.to_vec())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop); // serve for the rest of the test process
    tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));
    (addr, service)
}

/// Percent-encodes `s` for a query string.
fn encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The body of a GET of `path` from actor `t/a`, and how long it took.
async fn get_from_guest(addr: SocketAddr, path: &str) -> (String, Duration) {
    let started = Instant::now();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET /actor/t/a{path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let took = started.elapsed();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or(("", ""));
    let cut = wasmkeep_runtime::cpu_budget_exceeded_total();
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "{path}: {head}\n{cut} calls ended by the CPU budget"
    );
    if head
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
            out.push_str(&after[..n]);
            rest = &after[n + 2..];
        }
        return (out, took);
    }
    (body.to_owned(), took)
}

/// The guest's batch of `(send, url)` requests through its SDK's helper
/// (`GET /fetch-all?u=N%20URL&u=...`; with `seq`, one `fetch` after the
/// other instead): one answer per request, in order, as
/// [`fetch_from_guest`] words them; and how long the batch took.
async fn fetch_all_from_guest(
    addr: SocketAddr,
    batch: &[(usize, String)],
    seq: bool,
) -> (Vec<String>, Duration) {
    let mut path = String::from("/fetch-all?");
    if seq {
        path.push_str("seq=1&");
    }
    let items: Vec<String> = batch
        .iter()
        .map(|(send, url)| format!("u={}", encode(&format!("{send} {url}"))))
        .collect();
    path.push_str(&items.join("&"));
    let (body, took) = get_from_guest(addr, &path).await;
    let answers = body
        .split('\n')
        .filter(|l| !l.is_empty())
        .map(str::to_owned)
        .collect();
    (answers, took)
}

/// What the guest's fetch of `url` returned: `STATUS:BODY` or `error: ...`
/// (without the newline the Rust guest ends it with); a POST of `send`
/// bytes when not 0.
async fn fetch_from_guest(addr: SocketAddr, url: &str, send: usize) -> String {
    let encoded: String = url
        .bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /actor/t/a/fetch?url={encoded}&send={send} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or(("", ""));
    if head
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
            out.push_str(&after[..n]);
            rest = &after[n + 2..];
        }
        return out.strip_suffix('\n').unwrap_or(&out).to_owned();
    }
    body.strip_suffix('\n').unwrap_or(body).to_owned()
}

/// An address where connections are refused, on every platform: a port no
/// server is handed. Every test server binds port 0, and the kernel hands
/// out only ports of its ephemeral range (32768 and up on Linux, 49152 and
/// up on macOS), so nothing at all is bound to loopback port 2, and a
/// connection there is refused at once. Port 2 is not one of the Fetch
/// standard's bad ports, so egress lets the request through to be refused.
///
/// Not a port held by a socket bound but never listening: Linux refuses a
/// connection to it, but macOS drops the attempt and it times out. Nor a
/// listener bound and dropped: that frees its port for the next server
/// that asks for one, in this or another test process.
const REFUSING: SocketAddr = SocketAddr::V4(SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 2));

#[tokio::test]
async fn a_refusing_address_stays_refused_while_other_servers_start() {
    assert!(EgressPolicy::default().permits_port(REFUSING.port()));
    // Servers starting, as other tests start theirs: none is handed it.
    let mut others = Vec::new();
    for _ in 0..256 {
        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert_ne!(other.local_addr().unwrap().port(), REFUSING.port());
        others.push(other);
    }
    let started = Instant::now();
    let err = TcpStream::connect(REFUSING).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::ConnectionRefused, "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "refused at once, not timed out: {:?}",
        started.elapsed()
    );
}

/// The answers to the same requests, as one guest gives them.
async fn answers(wasm: &[u8]) -> Vec<String> {
    let server = server().await;
    let dir = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(dir.path(), wasm, local).await;
    let mut out = vec![
        fetch_from_guest(addr, &format!("http://{server}/ok"), 0).await,
        fetch_from_guest(addr, &format!("http://{server}/echo"), 5000).await,
        fetch_from_guest(addr, &format!("http://{server}/big"), 0).await,
        fetch_from_guest(addr, &format!("http://{server}/short"), 0).await,
    ];
    // Nothing listens there: refused, well before the connect timeout.
    let started = Instant::now();
    out.push(fetch_from_guest(addr, &format!("http://{REFUSING}/ok"), 0).await);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "refused, not timed out: {:?} {:?}",
        started.elapsed(),
        out[4]
    );
    out.push(fetch_from_guest(addr, "ftp://example.com/", 0).await);
    // Loopback is not public: refused by the default egress rules.
    let dir = tempfile::tempdir().unwrap();
    let strict = start(dir.path(), wasm, EgressPolicy::default()).await;
    out.push(fetch_from_guest(strict, &format!("http://{server}/ok"), 0).await);
    out
}

fn check(lang: &str, got: &[String]) {
    assert_eq!(got[0], "200:hello", "{lang}");
    assert_eq!(got[1], "201:got 5000", "{lang}");
    assert_eq!(
        got[2],
        format!("200:{}", "y".repeat(4096)),
        "{lang}: kept to the limit"
    );
    assert!(
        got[3].starts_with("error: ") && got[3].contains(": incomplete body:"),
        "{lang}: a body cut short is an error, got {:?}",
        got[3]
    );
    assert!(
        got[4].starts_with("error: "),
        "{lang}: refused, got {:?}",
        got[4]
    );
    assert!(
        got[5].starts_with("error: ") && got[5].contains("unsupported scheme ftp"),
        "{lang}: got {:?}",
        got[5]
    );
    assert!(
        got[6].starts_with("error: "),
        "{lang}: egress refused, got {:?}",
        got[6]
    );
}

async fn outcome(addr: SocketAddr, url: &str, send: usize) -> String {
    let path = format!("/fetch?url={}&send={send}&outcome=1", encode(url));
    get_from_guest(addr, &path).await.0.trim().replace('-', "")
}

// A peer that never reads may still have accepted bytes in its kernel.
// Once it has read even one byte, "no" would be unsafe.
#[tokio::test(flavor = "multi_thread")]
async fn a_close_before_during_and_after_a_post_and_a_stalled_tls_handshake() {
    let dir = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(dir.path(), &rust_guest(), local).await;
    for read in [0, 1, 200_000] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            if read > 0 {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(tcp.read_u8().await.unwrap());
                }
                let mut data = vec![0; read];
                tcp.read_exact(&mut data).await.unwrap();
                assert!(data.iter().all(|&b| b == b'x'));
            }
        });
        let got = outcome(addr, &url, 200_000).await;
        tokio::time::timeout(Duration::from_secs(5), peer)
            .await
            .unwrap()
            .unwrap();
        assert!(
            got == "unknownoutcome maybe" || (read == 0 && got == "unavailable no"),
            "read {read}: {got}"
        );
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        assert_eq!(tcp.read_u8().await.unwrap(), 22); // TLS handshake
        let mut buf = [0; 4096];
        while tcp.read(&mut buf).await.is_ok_and(|n| n > 0) {}
    });
    assert_eq!(outcome(addr, &url, 0).await, "timeout no");
    tokio::time::timeout(Duration::from_secs(5), peer)
        .await
        .unwrap()
        .unwrap();
}

/// The batch helper of one guest: the same answers as one fetch at a time
/// (in order, failures beside successes), and its requests in flight at
/// once, past the host's 16 per actor too (the helper keeps to that many
/// open and starts the rest as they finish).
async fn check_batches(lang: &str, wasm: &[u8]) {
    let (server, _) = server_counting().await;
    let dir = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(dir.path(), wasm, local).await;
    for (url, want) in [
        (format!("http://{server}/big"), "cut"),
        (format!("http://{server}/exact"), "whole"),
        (format!("http://{server}/ok"), "whole"),
        (format!("http://{server}/short"), "unknownoutcome maybe"),
        (format!("http://{REFUSING}/"), "unavailable no"),
        ("http://127.0.0.1:25/".into(), "notallowed no"),
        ("ftp://example.com/".into(), "invalidrequest no"),
    ] {
        assert_eq!(outcome(addr, &url, 0).await, want, "{lang}: {url}");
    }
    for (url, want) in [
        ("http://127.0.0.1:25/", "notallowed no 0"),
        ("ftp://example.com/", "invalidrequest no 0"),
    ] {
        let got = get_from_guest(addr, &format!("/stream?url={}", encode(url)))
            .await
            .0;
        assert_eq!(got.trim().replace('-', ""), want, "{lang}: {url}");
    }
    for (path, want) in [
        ("events", format!("203:yes:{}", stream_vectors::EXPECTED)),
        ("ok", "5".into()),
        ("exact", "4096".into()),
        ("short", "unknownoutcome maybe 3".into()),
        ("big", "toolarge maybe 4096".into()),
        ("slow-body", "timeout maybe 0".into()),
    ] {
        let url = encode(&format!("http://{server}/{path}"));
        let got = get_from_guest(addr, &format!("/stream?url={url}")).await.0;
        assert_eq!(got.trim().replace('-', ""), want, "{lang}: {path}");
    }
    let closed = REFUSING;
    let batch = vec![
        (0, format!("http://{server}/ok")),
        (5000, format!("http://{server}/echo")),
        (0, format!("http://{server}/big")),
        (0, format!("http://{server}/short")),
        (0, format!("http://{closed}/ok")),
        (0, "ftp://example.com/".to_owned()),
    ];
    let (got, _) = fetch_all_from_guest(addr, &batch, false).await;
    assert_eq!(got.len(), 6, "{lang}: {got:?}");
    let mut alone = Vec::new();
    for (send, url) in &batch {
        alone.push(fetch_from_guest(addr, url, *send).await);
    }
    let mut with_refused = got.clone();
    let dir = tempfile::tempdir().unwrap();
    let strict = start(dir.path(), wasm, EgressPolicy::default()).await;
    let (refused, _) =
        fetch_all_from_guest(strict, &[(0, format!("http://{server}/ok"))], false).await;
    with_refused.extend(refused);
    check(&format!("{lang} batch"), &with_refused);
    assert_eq!(got, alone, "{lang}: a batch answers as one fetch at a time");
    let empty = get_from_guest(addr, "/fetch-all").await.0;
    assert_eq!(empty.trim(), "", "{lang}: an empty batch");

    // Four slow answers: open together.
    for path in ["slow", "slow-body"] {
        let (slow, flight) = server_counting().await;
        let four = vec![(0, format!("http://{slow}/{path}")); 4];
        let (got, took) = fetch_all_from_guest(addr, &four, false).await;
        let want = if path == "slow" {
            "200:slow"
        } else {
            "200:slow body"
        };
        assert_eq!(got, vec![want; 4], "{lang} /{path}");
        assert_eq!(
            flight.peak.load(Ordering::SeqCst),
            4,
            "{lang} /{path}: in flight together"
        );
        eprintln!(
            "{lang}: 4 x /{path} ({} ms each) at once: {} ms",
            SLOW.as_millis(),
            took.as_millis()
        );
        // Each body waits too: read in turn, they would take four times as long.
        assert!(took < SLOW * 3, "{lang} /{path}: {took:?}");
    }
    // Twenty: sixteen open at once, then the other four.
    let (slow, flight) = server_counting().await;
    let twenty = vec![(0, format!("http://{slow}/slow")); 20];
    let (got, took) = fetch_all_from_guest(addr, &twenty, false).await;
    assert_eq!(got, vec!["200:slow"; 20], "{lang}");
    assert_eq!(
        flight.peak.load(Ordering::SeqCst),
        16,
        "{lang}: the host's limit per actor"
    );
    eprintln!("{lang}: 20 x /slow at once: {} ms", took.as_millis());
    // Seventeen: fifteen quick ones, one that answers only once the
    // seventeenth has come, then the seventeenth. The held one sends a
    // 50 kB body, written 4 KiB at a time after the quick ones started: by
    // the time it is written they have all answered, so they are all done
    // at the batch's first look, the case where the batch used to wait for
    // the held one (which then answered `alone`). The seventeenth must
    // start in a freed place then.
    let (gate, _) = server_counting().await;
    let mut seventeen = vec![(0, format!("http://{gate}/ok")); 15];
    seventeen.push((50_000, format!("http://{gate}/hold")));
    seventeen.push((0, format!("http://{gate}/release")));
    let (got, _) = fetch_all_from_guest(addr, &seventeen, false).await;
    let mut want = vec!["200:hello"; 15];
    want.extend(["200:released", "200:ok"]);
    assert_eq!(got, want, "{lang}: a freed place is used before waiting");
    // Twenty failures, which come at once (a refused connection): when the
    // batch next looks, the sixteen open requests are done and four are
    // still to start. It must start them, not wait for requests that are gone
    // (waiting on nothing traps the guest).
    refused_batch(lang, addr, closed, 0).await;
}

/// `fetch_all` of twenty requests to `closed`, each sending `send` bytes:
/// twenty `error: ` answers.
async fn refused_batch(lang: &str, addr: SocketAddr, closed: SocketAddr, send: usize) {
    let twenty = vec![(send, format!("http://{closed}/ok")); 20];
    let (got, _) = fetch_all_from_guest(addr, &twenty, false).await;
    assert_eq!(got.len(), 20, "{lang}: {got:?}");
    assert!(
        got.iter().all(|a| a.starts_with("error: ")),
        "{lang}: {got:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rust() {
    check("rust", &answers(&rust_guest()).await);
}

/// A server that answers every request with a head and the first bytes of
/// a body it never finishes, and counts the heads it sent and the
/// connections the client closed.
async fn stalling_server() -> (SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let (heads, count) = (Arc::clone(&served), Arc::clone(&closed));
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let (heads, count) = (Arc::clone(&heads), Arc::clone(&count));
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                    }
                }
                let reply = "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npart";
                if stream.write_all(reply.as_bytes()).await.is_err() {
                    return;
                }
                heads.fetch_add(1, Ordering::SeqCst);
                // Stall: the rest of the body never comes. Wait for the
                // client to hang up.
                while let Ok(n) = stream.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                }
                count.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    (addr, served, closed)
}

/// An actor that keeps its responses in a global past the event, their
/// bodies stalled, does not keep its outbound slots: the event's end cuts
/// those requests (their connections close) and its next event can send
/// again.
#[tokio::test(flavor = "multi_thread")]
async fn responses_kept_past_their_event_give_their_slots_back() {
    let (stalling, _, closed) = stalling_server().await;
    let ok = server().await;
    let data = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(data.path(), &rust_guest(), local).await;
    let n = wasmkeep_server::egress::PER_ACTOR_REQUESTS;
    let url = encode(&format!("http://{stalling}/stall"));
    let (parked, _) = get_from_guest(addr, &format!("/fetch-park?url={url}&n={n}")).await;
    assert_eq!(parked.trim_end(), format!("parked {n}"));
    // The store's whole budget was held by those responses; the event is
    // over, so it is free again.
    assert_eq!(
        fetch_from_guest(addr, &format!("http://{ok}/ok"), 0).await,
        "200:hello"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while closed.load(Ordering::SeqCst) < n {
        assert!(
            Instant::now() < deadline,
            "{} of {n} parked connections closed",
            closed.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `on-init` run by an alarm's delivery parks responses whose bodies a
/// server stalls, then clears the alarm (`then` = `clear`) or moves it
/// later (`later`): the delivery ends there, without running `on-alarm`.
/// Init's event still ends: its requests are cut and the actor's next
/// event can send.
async fn init_parks_then(then: &str) {
    let (stalling, served, closed) = stalling_server().await;
    let ok = server().await;
    let data = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let wasm = rust_guest();
    let (addr, service) = start_service(data.path(), &wasm, local).await;
    let n = wasmkeep_server::egress::PER_ACTOR_REQUESTS;
    // A new version (same code, a custom section appended): its `on-init`
    // runs in the alarm's delivery, the first event after it. Compiled
    // before the alarm is set: a cold compile can outlast it, and the
    // alarm would then run on the old version, without on-init.
    let mut v2 = wasm.clone();
    v2.extend_from_slice(b"\x00\x0a\x07versionv2");
    let component = guests::compile(service.runtime(), &v2);
    let port = stalling.port();
    let (armed, _) = get_from_guest(
        addr,
        &format!("/init-park?port={port}&n={n}&then={then}&alarm=2000"),
    )
    .await;
    assert_eq!(armed.trim_end(), "armed");
    service.replace_class("t", &component, &v2).unwrap();
    // No event reaches the actor before init has parked them all.
    let deadline = Instant::now() + Duration::from_secs(10);
    while served.load(Ordering::SeqCst) < n {
        assert!(
            Instant::now() < deadline,
            "{} of {n} responses parked",
            served.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Then the connections close, as init's event ended.
    let deadline = Instant::now() + Duration::from_secs(3);
    while closed.load(Ordering::SeqCst) < n && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        fetch_from_guest(addr, &format!("http://{ok}/ok"), 0).await,
        "200:hello",
        "{then}: the next event can send"
    );
    assert_eq!(
        closed.load(Ordering::SeqCst),
        n,
        "{then}: connections closed"
    );
    // The delivery took the clear/postpone return: init ran for v2, the
    // alarm handler never did.
    assert_eq!(get_from_guest(addr, "/inits").await.0.trim_end(), "2");
    assert_eq!(get_from_guest(addr, "/attempts").await.0.trim_end(), "0");
    let (alarm, _) = get_from_guest(addr, "/alarm").await;
    if then == "clear" {
        assert_eq!(alarm.trim_end(), "none");
    } else {
        assert_ne!(alarm.trim_end(), "none");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn init_that_clears_the_alarm_ends_its_outbound_requests() {
    init_parks_then("clear").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn init_that_postpones_the_alarm_ends_its_outbound_requests() {
    init_parks_then("later").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_batches() {
    let wasm = rust_guest();
    check_batches("rust", &wasm).await;
    // One `fetch` after the other, for comparison: never two open.
    let (slow, flight) = server_counting().await;
    let dir = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(dir.path(), &wasm, local).await;
    let four = vec![(0, format!("http://{slow}/slow")); 4];
    let (got, took) = fetch_all_from_guest(addr, &four, true).await;
    assert_eq!(got, vec!["200:slow"; 4]);
    assert_eq!(flight.peak.load(Ordering::SeqCst), 1);
    eprintln!(
        "rust: 4 x /slow one after the other: {} ms",
        took.as_millis()
    );
    // The same twenty refusals with 200 kB bodies: writing the bodies takes
    // longer than the refusals, so all sixteen open requests are done at the
    // batch's first look (every time, where the 20 x /slow above and the
    // bodiless twenty only end together on a loaded machine). Left to the
    // Rust guest, whose bodies are cheap to build.
    refused_batch("rust", addr, REFUSING, 200_000).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn go() {
    if let Some(wasm) = go_guest() {
        let go = answers(&wasm).await;
        check("go", &go);
        // Errors are worded by each SDK; the answers that succeed match.
        let rust = answers(&rust_guest()).await;
        assert_eq!(go[..3], rust[..3]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn go_batches() {
    if let Some(wasm) = go_guest() {
        check_batches("go", &wasm).await;
    }
}

/// The same Go guest on standard Go (`build-std.sh` in its directory): the
/// same answers, worded the same, as on TinyGo.
#[tokio::test(flavor = "multi_thread")]
async fn go_standard() {
    if let (Some(std), Some(tinygo)) = (prebuilt("go-fetch", "go_fetch-std.wasm"), go_guest()) {
        let std = answers(&std).await;
        check("go-std", &std);
        // Each run has its own server: its port aside, the words match.
        let unported = |answers: Vec<String>| -> Vec<String> {
            answers.iter().map(|a| without_ports(a)).collect()
        };
        assert_eq!(unported(std), unported(answers(&tinygo).await));
    }
}

/// The Go SDK's alarms (`SetAlarm`, `GetAlarm`, `ClearAlarm`) and its
/// `Alarm` hook, on the go-fetch guest: an alarm fires once and is then
/// no longer pending; a cleared one never fires.
async fn go_alarms(lang: &str, wasm: &[u8]) {
    let data = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(data.path(), wasm, local).await;
    let state = || async { get_from_guest(addr, "/alarm-state").await.0 };
    assert_eq!(state().await, "fired=0 pending=no", "{lang}");
    assert_eq!(get_from_guest(addr, "/alarm-set?in=200").await.0, "set");
    assert_eq!(state().await, "fired=0 pending=yes", "{lang}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let now = state().await;
        if now == "fired=1 pending=no" {
            break;
        }
        assert!(Instant::now() < deadline, "{lang}: {now}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // A cleared alarm does not fire.
    assert_eq!(get_from_guest(addr, "/alarm-set?in=300").await.0, "set");
    assert_eq!(get_from_guest(addr, "/alarm-clear").await.0, "cleared");
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(state().await, "fired=1 pending=no", "{lang}");
}

#[tokio::test(flavor = "multi_thread")]
async fn go_alarm() {
    if let Some(wasm) = go_guest() {
        go_alarms("go", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn go_standard_alarm() {
    if let Some(wasm) = prebuilt("go-fetch", "go_fetch-std.wasm") {
        go_alarms("go-std", &wasm).await;
    }
}

/// `text` with the port of every `127.0.0.1:<port>` left out.
fn without_ports(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("127.0.0.1:") {
        let (before, after) = rest.split_at(at + "127.0.0.1:".len());
        out.push_str(before);
        rest = after.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    out.push_str(rest);
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn go_standard_batches() {
    if let Some(wasm) = prebuilt("go-fetch", "go_fetch-std.wasm") {
        check_batches("go-std", &wasm).await;
    }
}

/// The TypeScript SDK's `http.fetch` and `http.fetchAll`, on one engine:
/// the same answers as Rust's, alone and in a batch.
async fn typescript(lang: &str, file: &str) {
    if let Some(wasm) = prebuilt("ts-fetch", file) {
        let ts = answers(&wasm).await;
        check(lang, &ts);
        let rust = answers(&rust_guest()).await;
        assert_eq!(ts[..3], rust[..3], "{lang}");
        check_batches(lang, &wasm).await;
    }
}

/// A caller that leaves while the actor writes its answer closes the
/// response stream: the actor must not trap on that (a trap discards the
/// instance), so its in-memory count survives.
async fn caller_leaves(file: &str) {
    let Some(wasm) = prebuilt("ts-fetch", file) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &wasm, EgressPolicy::default()).await;
    let get = |path: &'static str| async move {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!("GET /actor/t/a{path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut out = Vec::new();
        s.read_to_end(&mut out).await.unwrap();
        let out = String::from_utf8_lossy(&out).into_owned();
        // The body, plain or as one chunk.
        let body = out.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        body.lines()
            .nth(usize::from(out.to_ascii_lowercase().contains("chunked")))
            .unwrap_or(body)
            .trim()
            .to_owned()
    };
    assert_eq!(get("/count").await, "1");
    for _ in 0..3 {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /actor/t/a/large HTTP/1.1\r\nHost: t\r\n\r\n")
            .await
            .unwrap();
        let mut head = [0u8; 256];
        let n = s.read(&mut head).await.unwrap();
        assert!(head[..n].starts_with(b"HTTP/1.1 200"));
        drop(s);
    }
    assert_eq!(get("/count").await, "2", "the instance was discarded");
    // A thrown value's fields go to the log, never into the answer.
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /actor/t/a/throw HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 500"), "{out}");
    assert!(
        !out.contains("secret-token") && !out.contains("refused"),
        "{out}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_caller_leaves_quickjs() {
    caller_leaves("ts_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_caller_leaves_starlingmonkey() {
    caller_leaves("ts_fetch-starlingmonkey.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_quickjs() {
    typescript("typescript (QuickJS)", "ts_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_starlingmonkey() {
    typescript(
        "typescript (StarlingMonkey)",
        "ts_fetch-starlingmonkey.wasm",
    )
    .await;
}

/// The D SDK's `fetchUrl` (tests/guests/d-fetch, built by its `build.sh`):
/// the same answers as Rust's. It has no batch helper.
#[tokio::test(flavor = "multi_thread")]
async fn d() {
    if let Some(wasm) = prebuilt("d-fetch", "d_fetch.wasm") {
        let d = answers(&wasm).await;
        check("d", &d);
        let rust = answers(&rust_guest()).await;
        assert_eq!(d[..3], rust[..3]);
    }
}

/// The Blood SDK's `fetch` (tests/guests/blood-sdk, built by its
/// `build.sh`).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Blood compiler: its guest's build.sh first; the nightly's Blood job runs it"]
async fn blood() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/guests/blood-sdk/blood_sdk.wasm");
    let wasm = std::fs::read(&path)
        .unwrap_or_else(|e| panic!("{}: {e} (run its build.sh)", path.display()));
    let blood = answers(&wasm).await;
    check("blood", &blood);
    let rust = answers(&rust_guest()).await;
    assert_eq!(blood[..3], rust[..3]);
}

/// The Goose SDK's `try_fetch` (tests/guests/goose-sdk, built by its
/// `build.sh`).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Goose compiler: its guest's build.sh first; the nightly's Goose job runs it"]
async fn goose() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/guests/goose-sdk/goose_sdk.wasm");
    let wasm = std::fs::read(&path)
        .unwrap_or_else(|e| panic!("{}: {e} (run its build.sh)", path.display()));
    let goose = answers(&wasm).await;
    check("goose", &goose);
    let rust = answers(&rust_guest()).await;
    assert_eq!(goose[..3], rust[..3]);
}

/// The MoonBit SDK's `fetch_url` (tests/guests/moonbit-fetch, built by its
/// `build.sh`): the same answers as Rust's. It has no batch helper.
#[tokio::test(flavor = "multi_thread")]
async fn moonbit() {
    if let Some(wasm) = prebuilt("moonbit-fetch", "moonbit_fetch.wasm") {
        let moonbit = answers(&wasm).await;
        check("moonbit", &moonbit);
        let rust = answers(&rust_guest()).await;
        assert_eq!(moonbit[..3], rust[..3]);
    }
}

/// A response whose body stalls after its first bytes: the guest's 5 s
/// timeout between bytes ends it as an incomplete body, an error, and the
/// event still answers.
async fn stalled_body(lang: &str, wasm: &[u8]) {
    let (stalling, served, _) = stalling_server().await;
    let dir = tempfile::tempdir().unwrap();
    let local = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let addr = start(dir.path(), wasm, local).await;
    let started = Instant::now();
    let got = fetch_from_guest(addr, &format!("http://{stalling}/stall"), 0).await;
    let took = started.elapsed();
    assert_eq!(served.load(Ordering::SeqCst), 1, "{lang}");
    assert!(
        got.starts_with("error: ") && got.contains(": incomplete body:"),
        "{lang}: a stalled body is an error, got {got:?}"
    );
    assert!(
        took >= Duration::from_secs(4) && took < Duration::from_secs(15),
        "{lang}: ended by the 5 s timeout, took {took:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_timeout() {
    stalled_body("rust", &rust_guest()).await;
}

/// The Python SDK's `http.fetch` (tests/guests/py-fetch, built by its
/// `build.sh`): the same answers as Rust's.
#[tokio::test(flavor = "multi_thread")]
async fn python() {
    if let Some(wasm) = python_guest() {
        let python = answers(&wasm).await;
        check("python", &python);
        let rust = answers(&rust_guest()).await;
        assert_eq!(python[..3], rust[..3]);
    }
}

/// The Python SDK's `http.fetch_all`.
#[tokio::test(flavor = "multi_thread")]
async fn python_batches() {
    if let Some(wasm) = python_guest() {
        check_batches("python", &wasm).await;
    }
}

/// The Python SDK's timeout: a stalled body ends as Rust's does.
#[tokio::test(flavor = "multi_thread")]
async fn python_timeout() {
    if let Some(wasm) = python_guest() {
        stalled_body("python", &wasm).await;
    }
}

/// The C SDK's `wk_http_fetch` and the Zig SDK's `fetch` over it
/// (tests/guests/c-fetch and zig-fetch, each built by its `build.sh`): the
/// same answers as Rust's, alone, in a batch (`wk_http_fetch_all`,
/// `fetchAll`) and when a body stalls.
async fn c_family(lang: &str, wasm: &[u8]) {
    let got = answers(wasm).await;
    check(lang, &got);
    let rust = answers(&rust_guest()).await;
    assert_eq!(got[..3], rust[..3], "{lang}");
}

#[tokio::test(flavor = "multi_thread")]
async fn c() {
    if let Some(wasm) = prebuilt("c-fetch", "c_fetch.wasm") {
        c_family("c", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn c_batches() {
    if let Some(wasm) = prebuilt("c-fetch", "c_fetch.wasm") {
        check_batches("c", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn c_timeout() {
    if let Some(wasm) = prebuilt("c-fetch", "c_fetch.wasm") {
        stalled_body("c", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zig() {
    if let Some(wasm) = prebuilt("zig-fetch", "zig_fetch.wasm") {
        c_family("zig", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zig_batches() {
    if let Some(wasm) = prebuilt("zig-fetch", "zig_fetch.wasm") {
        check_batches("zig", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zig_timeout() {
    if let Some(wasm) = prebuilt("zig-fetch", "zig_fetch.wasm") {
        stalled_body("zig", &wasm).await;
    }
}
