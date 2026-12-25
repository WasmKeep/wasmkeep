//! The counter contract every supported language must pass (see
//! docs/languages.md): the same black-box test, against the same HTTP API,
//! whatever language the actor is written in.
//!
//! Rust always runs (it is built here). Other languages run when their
//! component has been built (`examples/<lang>-counter`, see each README);
//! with `WASMKEEP_REQUIRE_LANGS=1` (CI) a missing one fails instead of being
//! skipped. Blood and Goose are ignored here and run in nightly jobs of
//! their own (.github/workflows/nightly.yml), where a missing component
//! fails too.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

/// A server on a data directory: its address, its service, and what
/// stops it.
struct Server {
    addr: SocketAddr,
    service: ActorService,
    stop: oneshot::Sender<()>,
    serving: tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
}

impl Server {
    /// Stops the server and waits until it has ended and its actors are
    /// dropped (their databases closed): only then may another server
    /// open the same data directory.
    async fn stop(self) {
        drop(self.stop);
        tokio::time::timeout(Duration::from_secs(30), self.serving)
            .await
            .expect("the server still runs 30 s after its stop")
            .expect("the server task")
            .expect("the server");
        // `serve` stops the actors before it returns.
        assert_eq!(self.service.resident(), 0, "an actor outlived the stop");
    }
}

async fn start(data: &Path, wasm: &[u8]) -> Server {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        // What is asked here is what an SDK answers, not how fast: 2,000 queries in one
        // event take some 10 ms of the budget, and five times as much on a slow runner.
        cpu_budget: Duration::from_secs(1),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = Duration::from_millis(100);
    let service = ActorService::new(
        runtime,
        config,
        vec![("counter".into(), component, wasm.to_vec())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));
    Server {
        addr,
        service,
        stop,
        serving,
    }
}

async fn send(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let status = raw.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    // Plain or one chunk.
    let body = match body.split_once("\r\n") {
        Some((size, rest)) if usize::from_str_radix(size.trim(), 16).is_ok() => {
            rest.split("\r\n").next().unwrap_or("")
        }
        _ => body,
    };
    (status, body.trim().to_owned())
}

/// The contract: GET reads, POST increments, names are separate actors,
/// other methods are refused, and the value survives hibernation and a
/// restart of the server.
async fn counter_contract(lang: &str, wasm: &[u8]) {
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), wasm).await;
    let (addr, service) = (server.addr, server.service.clone());

    assert_eq!(
        send(addr, "GET", "/actor/counter/a").await,
        (200, "0".into()),
        "{lang}: starts at 0"
    );
    assert_eq!(
        send(addr, "POST", "/actor/counter/a").await,
        (200, "1".into()),
        "{lang}: POST"
    );
    assert_eq!(
        send(addr, "POST", "/actor/counter/a").await,
        (200, "2".into()),
        "{lang}: POST"
    );
    assert_eq!(
        send(addr, "GET", "/actor/counter/b").await,
        (200, "0".into()),
        "{lang}: separate actors"
    );
    assert_eq!(
        send(addr, "PUT", "/actor/counter/a").await.0,
        405,
        "{lang}: other methods"
    );

    // Hibernation: the instance leaves memory; the database stays.
    let started = std::time::Instant::now();
    while service.resident() > 0 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{lang}: never hibernated"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        send(addr, "GET", "/actor/counter/a").await,
        (200, "2".into()),
        "{lang}: after hibernation"
    );

    // A restart: a new server on the same data directory, once the old
    // one has ended.
    drop(service);
    server.stop().await;
    let server = start(data.path(), wasm).await;
    let addr = server.addr;
    assert_eq!(
        send(addr, "POST", "/actor/counter/a").await,
        (200, "3".into()),
        "{lang}: after a restart"
    );
}

/// What the small SDKs (sdks/blood, sdks/goose) offer beside the counter: a
/// guest of each answers the same routes (tests/guests/blood-sdk and
/// goose-sdk).
async fn small_sdk_contract(lang: &str, wasm: &[u8]) {
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), wasm).await;
    let addr = server.addr;
    for (path, want) in [
        (
            "values",
            "1 5 true -9007199254740993 1.5 d\u{e9}j\u{e0} vu, plus long que vingt-trois octets 3:255",
        ),
        ("syntax", "syntax"),
        ("durable", "1 refused"),
        ("who", "default/counter/a"),
        ("env", "none"),
        ("many", "2000000"),
        ("alarm", "true"),
    ] {
        let got = send(addr, "GET", &format!("/actor/counter/a/{path}")).await;
        assert_eq!(got, (200, want.into()), "{lang}: /{path}");
    }
    // A failure the app does not catch is logged, not sent to the caller,
    // and the statement that failed left nothing.
    assert_eq!(
        send(addr, "GET", "/actor/counter/a/fails").await,
        (500, "actor error".into()),
        "{lang}: must not expose sdk-test-secret"
    );
    let started = std::time::Instant::now();
    while send(addr, "GET", "/actor/counter/a/fired").await.1 != "1" {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{lang}: the alarm never fired"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A body with a NUL in it, longer than one write, and headers both ways.
    let mut body = vec![b'x'; 100_000];
    body[7] = 0;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /actor/counter/a/echo HTTP/1.1\r\nHost: t\r\nContent-Type: a/b\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(raw[..split].to_vec())
        .unwrap()
        .to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 201"), "{lang}: {head}");
    assert!(head.contains("content-type: a/b"), "{lang}: {head}");
    assert!(head.contains("x-method: post"), "{lang}: {head}");
    // The body, whatever its chunks.
    let echoed = raw[split..].iter().filter(|b| **b == b'x').count();
    assert_eq!(echoed, body.len() - 1, "{lang}: the body");
    assert_eq!(raw[split..].iter().filter(|b| **b == 0).count(), 1);
    server.stop().await;
}

/// Uncaught SDK handler exceptions are logged, never sent to the caller.
/// The Python and MoonBit fixtures throw a secret-bearing error here.
async fn exception_contract(lang: &str, wasm: &[u8]) {
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), wasm).await;
    let addr = server.addr;
    assert_eq!(
        send(addr, "GET", "/actor/counter/a/__test_exception").await,
        (500, "actor error".into()),
        "{lang}: handler exception must not expose sdk-test-secret=do-not-expose"
    );
    assert_eq!(
        send(addr, "GET", "/actor/counter/a").await,
        (200, "0".into()),
        "{lang}: handles another request after the exception"
    );
}

/// A prebuilt component of another language, or `None` to skip.
fn prebuilt(lang: &str, relative: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative);
    match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!(
                "{lang}: {} not built; skipping (see examples/{lang}-counter)",
                path.display()
            );
            None
        }
        Err(e) => panic!("{lang}: {}: {e}", path.display()),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rust() {
    counter_contract(
        "rust",
        &guests::build_guest("../../examples/counter", "counter"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
/// TypeScript on QuickJS, the default engine (`npm run build`).
async fn typescript() {
    if let Some(wasm) = prebuilt("ts", "examples/ts-counter/counter.wasm") {
        counter_contract("typescript", &wasm).await;
    }
}

/// The same TypeScript counter on StarlingMonkey
/// (`npm run build:starlingmonkey`).
#[tokio::test(flavor = "multi_thread")]
async fn typescript_starlingmonkey() {
    if let Some(wasm) = prebuilt("ts", "examples/ts-counter/counter-starlingmonkey.wasm") {
        counter_contract("typescript-starlingmonkey", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn c() {
    if let Some(wasm) = prebuilt("c", "examples/c-counter/counter.wasm") {
        counter_contract("c", &wasm).await;
    }
}

/// A C actor's call stack that overflows ends the event: it does not run over
/// the actor's static data (sdks/c/README.md, the link flags).
#[tokio::test(flavor = "multi_thread")]
async fn c_call_stack() {
    let guest = "crates/wasmkeep-server/tests/guests/c-stack/c_stack.wasm";
    let Some(wasm) = prebuilt("c-stack", guest) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &wasm).await;
    let ask = async |path: &str| send(server.addr, "GET", &format!("/actor/counter/a{path}")).await;
    // No byte of its static data changed, close to the end of its 1 MiB.
    for fits in ["/", "/array?1000", "/deep?900"] {
        assert_eq!(ask(fits).await, (200, "0".into()), "{fits}");
    }
    for too_much in ["/array?1030", "/array?5000", "/deep?1100", "/deep?9000"] {
        assert_eq!(ask(too_much).await.0, 500, "{too_much}");
        assert_eq!(ask("/").await, (200, "0".into()), "after {too_much}");
    }
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn zig() {
    if let Some(wasm) = prebuilt("zig", "examples/zig-counter/counter.wasm") {
        counter_contract("zig", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn python() {
    if let Some(wasm) = prebuilt("py", "examples/py-counter/counter.wasm") {
        exception_contract("python", &wasm).await;
        counter_contract("python", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn go() {
    if let Some(wasm) = prebuilt("go", "examples/go-counter/counter.wasm") {
        counter_contract("go", &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn d() {
    if let Some(wasm) = prebuilt("d", "examples/d-counter/counter.wasm") {
        counter_contract("d", &wasm).await;
    }
}

/// A Goose data stack that outgrows its reservation ends the event, however
/// it does: WebAssembly has no protected page to stop it (sdks/goose/guard.h).
/// The guest's stacks are 1 MiB.
async fn goose_stack_contract(wasm: &[u8]) {
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), wasm).await;
    let addr = server.addr;
    let outgrow = |how: &str, n: u64| format!("/actor/counter/a/outgrow?how={how}&n={n}");
    let too_much = [
        // One element after the other: just past the end, and far past it.
        ("grow", 1_500_000),
        ("grow", 40_000_000),
        // A capacity that is reserved and never written, which steps over
        // any gap; the last one is 2^32 bytes, 0 in a 32-bit address.
        ("reserve", 3_000_000),
        ("reserve", 4_294_967_295),
        ("wide", 536_870_912),
        ("steps", 100),
        ("fixed", 0),
        // Whole slices, and bytes the host gives.
        ("copies", 2),
        ("copies", 100),
        ("given", 1_500_000),
    ];
    for (how, n) in too_much {
        assert_eq!(
            send(addr, "GET", &outgrow(how, n)).await,
            (500, "actor error".into()),
            "{how} {n}"
        );
        // The next event has a new instance and the same database.
        assert_eq!(
            send(addr, "GET", "/actor/counter/a/who").await,
            (200, "default/counter/a".into()),
            "after {how} {n}"
        );
    }
    // What fits passes, close to the end.
    for (how, n, want) in [
        ("grow", 1_000_000, "1000000"),
        ("reserve", 1_000_000, "1"),
        ("wide", 130_000, "1"),
        ("steps", 17, "17"),
        ("copies", 1, "700000"),
        ("given", 1_000_000, "1000000"),
    ] {
        let got = send(addr, "GET", &outgrow(how, n)).await;
        assert_eq!(got, (200, want.into()), "{how} {n}");
    }
    server.stop().await;
}

/// A component a nightly job of its own has built: it must be there.
fn built(relative: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative);
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e} (run its build.sh)", path.display()))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Blood compiler: examples/blood-counter/build.sh first; the nightly's Blood job runs it"]
async fn blood() {
    counter_contract("blood", &built("examples/blood-counter/counter.wasm")).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Blood compiler: its guest's build.sh first; the nightly's Blood job runs it"]
async fn blood_sdk() {
    let wasm = built("crates/wasmkeep-server/tests/guests/blood-sdk/blood_sdk.wasm");
    small_sdk_contract("blood", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Goose compiler: examples/goose-counter/build.sh first; the nightly's Goose job runs it"]
async fn goose() {
    counter_contract("goose", &built("examples/goose-counter/counter.wasm")).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Goose compiler: its guest's build.sh first; the nightly's Goose job runs it"]
async fn goose_sdk() {
    let wasm = built("crates/wasmkeep-server/tests/guests/goose-sdk/goose_sdk.wasm");
    small_sdk_contract("goose", &wasm).await;
    // The program's main runs once per instance, before its first hook: also
    // at a wake, where on-init does not run.
    let data = tempfile::tempdir().unwrap();
    for _ in 0..2 {
        let server = start(data.path(), &wasm).await;
        let starts = send(server.addr, "GET", "/actor/counter/a/starts").await;
        assert_eq!(starts, (200, "1".into()));
        server.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Goose compiler: its guest's build.sh first; the nightly's Goose job runs it"]
async fn goose_stack() {
    let wasm = built("crates/wasmkeep-server/tests/guests/goose-sdk/goose_sdk.wasm");
    goose_stack_contract(&wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn moonbit() {
    if let Some(wasm) = prebuilt("moonbit", "examples/moonbit-counter/counter.wasm") {
        exception_contract("moonbit", &wasm).await;
        counter_contract("moonbit", &wasm).await;
    }
}

/// C# with componentize-dotnet (preview), straight on its bindings.
#[tokio::test(flavor = "multi_thread")]
async fn csharp() {
    if let Some(wasm) = prebuilt("csharp", "examples/csharp-counter/counter.wasm") {
        counter_contract("csharp", &wasm).await;
    }
}

/// Standard Go (not TinyGo) through componentize-go: the Go counter's
/// source, on the Go SDK.
#[tokio::test(flavor = "multi_thread")]
async fn go_standard() {
    if let Some(wasm) = prebuilt("go-std", "examples/go-std-counter/counter.wasm") {
        counter_contract("go-std", &wasm).await;
    }
}
