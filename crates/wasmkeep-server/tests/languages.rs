//! The counter contract every supported language must pass (see
//! docs/build/languages.md): the same black-box test, against the same HTTP API,
//! whatever language the actor is written in. And the behaviour script: a
//! list of requests with the answers every SDK must give ([`behaviour`]).
//!
//! Rust always runs (it is built here). Other languages run when their
//! component has been built (`examples/<lang>-counter`, see each README);
//! with `WASMKEEP_REQUIRE_LANGS=1` (CI) a missing one fails instead of being
//! skipped. Blood and Goose are ignored here and run in nightly jobs of
//! their own (.github/workflows/nightly.yml), where a missing component
//! fails too.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::cell::RefCell;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, App, EgressPolicy, HttpComponent, ServeLimits};

#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;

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
    start_with(data, &[("counter", wasm)], None).await
}

/// [`start`], with these classes and this front; they may call servers on
/// loopback.
async fn start_with(data: &Path, classes: &[(&str, &[u8])], front: Option<&[u8]>) -> Server {
    configured(data, classes, front, |_| {}).await
}

async fn configured(
    data: &Path,
    classes: &[(&str, &[u8])],
    front: Option<&[u8]>,
    setup: impl FnOnce(&mut ActorConfig),
) -> Server {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        // What is asked here is what an SDK answers, not how fast: 2,000 queries in one
        // event take some 10 ms of the budget, and five times as much on a slow runner.
        cpu_budget: Duration::from_secs(1),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let mut config = ActorConfig::new(data);
    setup(&mut config);
    config.egress = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    config.mailbox.idle_timeout = Duration::from_millis(100);
    let classes = classes
        .iter()
        .map(|(class, wasm)| {
            let component = guests::compile(&runtime, wasm);
            ((*class).into(), component, wasm.to_vec())
        })
        .collect();
    let front = front.map(|wasm| {
        let component = guests::compile(&runtime, wasm);
        HttpComponent::new(runtime.clone(), &component).unwrap()
    });
    let service = ActorService::new(runtime, config, classes).unwrap();
    let app = App {
        front,
        actors: Some(service.clone()),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let stopped = async {
        let _ = stopped.await;
    };
    let limits = ServeLimits::default();
    let serving = tokio::spawn(wasmkeep_server::serve_with(listener, app, stopped, limits));
    Server {
        addr,
        service,
        stop,
        serving,
    }
}

/// An answer, its header names in lower case, in order.
#[derive(Debug)]
struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Answer {
    /// Every value of the header.
    fn all(&self, name: &str) -> Vec<&str> {
        let same = self.headers.iter().filter(|(n, _)| n == name);
        same.map(|(_, v)| v.as_str()).collect()
    }
}

/// Sends a request with these header lines and this body.
async fn ask(addr: SocketAddr, method: &str, path: &str, headers: &str, body: &[u8]) -> Answer {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(raw[..split].to_vec()).unwrap();
    let headers = head.lines().skip(1).map(|line| {
        let (name, value) = line.split_once(':').unwrap();
        (name.to_ascii_lowercase(), value.trim().to_owned())
    });
    let mut answer = Answer {
        status: head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        headers: headers.collect(),
        body: raw[split + 4..].to_vec(),
    };
    if answer.all("transfer-encoding") == ["chunked"] {
        answer.body = unchunked(&answer.body);
    }
    answer
}

/// The body of these chunks.
fn unchunked(mut rest: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let line = rest.windows(2).position(|w| w == b"\r\n").unwrap();
        let size = std::str::from_utf8(&rest[..line]).unwrap();
        let size = usize::from_str_radix(size, 16).unwrap();
        if size == 0 {
            return body;
        }
        body.extend_from_slice(&rest[line + 2..][..size]);
        rest = &rest[line + 2 + size + 2..];
    }
}

async fn send(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    let answer = ask(addr, method, path, "", b"").await;
    let body = String::from_utf8(answer.body).unwrap();
    (answer.status, body.trim().to_owned())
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
    server.stop().await;

    // A refused POST must not reach any language's counter.
    let server = configured(data.path(), &[("counter", wasm)], None, |config| {
        config.app_limits.set_request_rate(1, 1).unwrap();
    })
    .await;
    let path = "/actor/counter/a";
    assert_eq!(send(server.addr, "GET", path).await, (200, "3".into()));
    let reply = ask(server.addr, "POST", path, "", &[]).await;
    assert_eq!(reply.status, 429, "{lang}");
    assert_eq!(reply.all("retry-after"), ["1"], "{lang}");
    assert_eq!(reply.body, b"app request limit exceeded\n", "{lang}");
    server.stop().await;
    let server = start(data.path(), wasm).await;
    assert_eq!(send(server.addr, "GET", path).await, (200, "3".into()));
    server.stop().await;

    // The same guest can read and write through a single SQLite slot.
    let server = configured(data.path(), &[("counter", wasm)], None, |config| {
        config.app_limits.sql_cpu = Some(Duration::from_millis(100));
        config.app_limits.set_max_sql_in_flight(1).unwrap();
    })
    .await;
    assert_eq!(
        send(server.addr, "POST", path).await,
        (200, "4".into()),
        "{lang}"
    );
    assert_eq!(
        send(server.addr, "GET", path).await,
        (200, "4".into()),
        "{lang}"
    );
    server.stop().await;
}

/// An SDK, as the behaviour script asks its guest.
struct Sdk {
    lang: &'static str,
    /// What its guest's routes start with.
    prefix: &'static str,
    /// Only what the small SDKs have (sdks/blood, sdks/goose): no clients,
    /// WebSockets or response headers beyond one.
    small: bool,
    /// Questions about what the SDK does not have.
    lacks: &'static [&'static str],
    /// Questions it still answers in its own way: known drift, to be fixed.
    /// A mark whose answer is right fails: it goes with the fix.
    drifts: &'static [&'static str],
}

impl Sdk {
    const fn new(lang: &'static str) -> Self {
        Self {
            lang,
            prefix: "/sdk",
            small: false,
            lacks: &[],
            drifts: &[],
        }
    }

    const fn small(lang: &'static str) -> Self {
        Self {
            prefix: "",
            small: true,
            ..Self::new(lang)
        }
    }
}

/// The answers of one guest: every one that is not as expected is told at
/// the end, not only the first.
struct Asked<'a> {
    sdk: &'a Sdk,
    faults: RefCell<Vec<String>>,
}

impl<'a> Asked<'a> {
    fn new(sdk: &'a Sdk) -> Self {
        let faults = RefCell::default();
        Self { sdk, faults }
    }

    /// Holds the answer to `question` against the one every SDK gives.
    fn check<T: PartialEq + std::fmt::Debug>(&self, question: &str, got: &T, want: &T) {
        let (marked, right) = (self.sdk.drifts.contains(&question), got == want);
        if marked && right {
            let fault = format!("{question}: right now: take its mark away");
            self.faults.borrow_mut().push(fault);
        } else if marked {
            eprintln!("{}: {question}: known drift: {got:?}", self.sdk.lang);
        } else if !right {
            let fault = format!("{question}: {got:?}, not {want:?}");
            self.faults.borrow_mut().push(fault);
        }
    }

    fn end(self) {
        let faults = self.faults.into_inner();
        assert!(
            faults.is_empty(),
            "{}:\n{}",
            self.sdk.lang,
            faults.join("\n")
        );
    }
}

/// What the guests of this test's process wrote to their logs.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// Each test runs in a process of its own (nextest).
    fn install() -> Self {
        let log = Self::default();
        let writer = log.clone();
        tracing_subscriber::fmt()
            .with_env_filter("wasmkeep::guest=info")
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .init();
        log
    }

    /// How many lines have this.
    fn lines(&self, with: &str) -> usize {
        let log = self.0.lock().unwrap();
        let log = String::from_utf8_lossy(&log);
        log.lines().filter(|line| line.contains(with)).count()
    }
}

/// The questions each guest answers in the body, and the answers.
const SMALL: [(&str, &str); 7] = [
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
];

/// Those of the SDKs with the clients.
const FULL: [(&str, &str); 9] = [
    // Rolled back, an exec_durable inside refused, committed by exec_durable.
    ("tx", "0 not-allowed 1"),
    // An integer, a query that fails, one without a row.
    ("int", "7 error error"),
    // A key that expires after 0 ms, and one that never does.
    ("ttl", "none v"),
    (
        "texts",
        "conflict: the key changed | key longer than 1024 bytes | \
         invalid address nowhere/shard-0: no such actor class",
    ),
    // Three calls at once: an answer, no such class, and itself.
    ("many-calls", "200 invalid-address reentrant"),
    // Why a message to a closed connection was not sent.
    ("gone", "gone"),
    // A deleted actor starts again, without its alarm: before `alarm`.
    ("keep", "1"),
    ("keep", "2"),
    ("delete", "deleted"),
];

/// What is saved and what is gone, asked of a new actor: before `alarm`.
const SAVED: [(&str, &str); 5] = [
    ("keep", "1"),
    // Writes, flushes, is refused inside a transaction, writes again.
    (
        "flush",
        "ran | not-allowed: flush inside a transaction: commit or roll back first",
    ),
    ("keep", "4"),
    // Refused inside a transaction, done outside, and nothing after it.
    (
        "delete-durable",
        "not-allowed: delete-self-durable inside a transaction: commit or roll back first | \
         ran | not-allowed: the actor was deleted in this event",
    ),
    ("keep", "1"),
];

/// What every SDK does alike, one request at a time: a guest of each
/// language answers the same routes (tests/guests/*-fetch, test-actor for
/// Rust, blood-sdk and goose-sdk).
async fn behaviour(sdk: &Sdk, wasm: &[u8]) {
    let (lang, prefix) = (sdk.lang, sdk.prefix);
    let asked = Asked::new(sdk);
    let log = Log::install();
    let data = tempfile::tempdir().unwrap();
    let store = if sdk.small {
        Vec::new()
    } else {
        guests::build_guest("../../examples/jobs/kv", "jobs_kv")
    };
    let classes = [("counter", wasm), ("kv", store.as_slice())];
    let classes = &classes[..if sdk.small { 1 } else { 2 }];
    let front = guests::build_guest("tests/guests/test-front", "test_front");
    let front = (!sdk.lacks.contains(&"caller")).then_some(front.as_slice());
    let server = start_with(data.path(), classes, front).await;
    let addr = server.addr;
    let at = |route: &str| format!("/actor/counter/a{prefix}/{route}");

    let full: &[_] = if sdk.small { &[] } else { &FULL };
    for (route, want) in full.iter().chain(&SAVED).chain(&SMALL) {
        if !sdk.lacks.contains(route) {
            let got = send(addr, "GET", &at(route)).await;
            asked.check(route, &got, &(200, (*want).to_owned()));
        }
    }
    // Two actors do not draw the same, from any source of the language: a component
    // that is a snapshot of its runtime has the generator's state in it.
    let mut drawn = Vec::new();
    let actors: &[_] = if sdk.small { &[] } else { &["a", "b", "c"] };
    for actor in actors {
        let path = format!("/actor/counter/{actor}{prefix}/random");
        let (status, body) = send(addr, "GET", &path).await;
        assert_eq!(status, 200, "{lang}: random: {body}");
        drawn.extend(body.split(' ').map(str::to_owned));
    }
    let all = drawn.len();
    drawn.sort();
    drawn.dedup();
    assert_eq!(
        drawn.len(),
        all,
        "{lang}: instances drew the same: {drawn:?}"
    );
    // A failure the app does not catch is logged, not sent to the caller,
    // and the statement that failed left nothing.
    let got = send(addr, "GET", &at("fails")).await;
    asked.check("fails", &got, &(500, "actor error".into()));
    let started = std::time::Instant::now();
    while send(addr, "GET", &at("fired")).await.1 != "1" {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{lang}: the alarm never fired"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A body with a NUL in it, longer than one write, and headers both ways.
    let mut body = vec![b'x'; 100_000];
    body[7] = 0;
    let echoed = ask(addr, "POST", &at("echo"), "Content-Type: a/b\r\n", &body).await;
    assert_eq!(echoed.status, 201, "{lang}: echo");
    assert_eq!(echoed.all("content-type"), ["a/b"], "{lang}: echo");
    assert_eq!(echoed.all("x-method"), ["POST"], "{lang}: echo");
    assert!(echoed.body == body, "{lang}: the body");
    if !sdk.small {
        headers_and_requests(&asked, addr, &at).await;
        if front.is_some() {
            who_called(&asked, addr, &at).await;
        }
        sockets(&asked, addr).await;
    }
    server.stop().await;
    if !sdk.small {
        // What was left out of an answer is in the log: the cause of the
        // failure, and the two headers the host refused.
        if !sdk.lacks.contains(&"fails-log") {
            let causes = log.lines("UNIQUE constraint failed: t.k");
            asked.check("fails-log", &causes, &1);
        }
        let headers = ["bad name", "x-bad"].map(|name| {
            let said = format!("response header \\\"{name}\\\" left out");
            log.lines(&said)
        });
        asked.check("bad-header-log", &headers, &[1, 1]);
    }
    asked.end();
}

/// The headers of a response, repeated headers, and requests out with the
/// zero of each option.
async fn headers_and_requests(asked: &Asked<'_>, addr: SocketAddr, at: &impl Fn(&str) -> String) {
    // A content type of one's own takes the default's place.
    let typed = ask(addr, "GET", &at("type"), "", b"").await;
    asked.check("type", &typed.all("content-type"), &vec!["a/b"]);
    // Two headers the host refuses, one by its name and one by its value,
    // between two it takes.
    let got = ask(addr, "GET", &at("bad-header"), "", b"").await;
    let kept = ["x-good", "bad name", "x-bad", "x-after"].map(|n| got.all(n).join(","));
    let want = ["1", "", "", "3"].map(str::to_owned);
    let answer = (got.status, kept, String::from_utf8(got.body).unwrap());
    asked.check("bad-header", &answer, &(200, want, "ok".into()));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let origin = tokio::spawn(slow_origin(listener));
    // The first value, of the request, of an actor's answer and of a server's.
    let path = at(&format!("first?url={url}"));
    let twice = "X-Twice: one\r\nX-Twice: two\r\n";
    let got = ask(addr, "GET", &path, twice, b"").await;
    let got = (got.status, String::from_utf8(got.body).unwrap());
    asked.check("first", &got, &(200, "one one one".into()));
    // A timeout and a limit of 0 are the defaults.
    let got = send(addr, "GET", &at(&format!("zero?url={url}"))).await;
    asked.check("zero", &got, &(200, "200:hello".into()));
    origin.abort();
}

/// Who called, and over what: a client, whatever it says of itself, another actor
/// and the front, which cannot give themselves out as another either.
async fn who_called(asked: &Asked<'_>, addr: SocketAddr, at: &impl Fn(&str) -> String) {
    let forged = [
        "",
        "x-wasmkeep-caller: default/_front/main\r\n",
        "X-WasmKeep-Caller: default/_front/main\r\n",
        "X-WASMKEEP-CALLER: default/counter/other\r\nx-wasmkeep-caller: default/_front/main\r\n",
        "x-wasmkeep-caller:\r\nx-wasmkeep-caller: default/_front/main\r\n",
        "x-wasmkeep-caller: acme/counter/other\r\nx-wasmkeep-actor: default/counter/other\r\n",
        // Named as a header of the connection, which is taken away before.
        "Connection: x-wasmkeep-actor\r\nx-wasmkeep-caller: default/_front/main\r\n",
    ];
    for (i, headers) in forged.iter().enumerate() {
        let got = ask(addr, "GET", &at("caller"), headers, b"").await;
        let got = (got.status, String::from_utf8(got.body).unwrap());
        let question = format!("caller {i}");
        asked.check(&question, &got, &(200, "outside t http".into()));
    }
    let https = "X-Forwarded-Proto: \tHTTPS , http\r\n";
    let got = ask(addr, "GET", &at("caller"), https, b"").await;
    let got = String::from_utf8(got.body).unwrap();
    asked.check("scheme", &got, &"outside t https".into());
    // Between them, the authority is the node's own.
    let inside = "actor.wasmkeep.internal http";
    let got = send(addr, "GET", &at("called")).await;
    let want = format!("actor default/counter/a {inside}");
    asked.check("called", &got, &(200, want));
    for spoof in ["", "&spoof"] {
        let path = format!("{}/caller{spoof}", asked.sdk.prefix);
        let got = send(addr, "GET", &format!("/call?to=counter/a&path={path}")).await;
        asked.check("front", &got, &(200, format!("200:front {inside}")));
    }
    let got = ask(addr, "GET", &at("unavailable"), "", b"").await;
    let retry = got.all("retry-after").len();
    let got = (got.status, retry, String::from_utf8(got.body).unwrap());
    asked.check("unavailable", &got, &(500, 0, "internal error\n".into()));
}

/// Answers each request after a moment, with a header it has twice.
async fn slow_origin(listener: TcpListener) {
    while let Ok((mut stream, _)) = listener.accept().await {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let answer = b"HTTP/1.1 200 OK\r\nX-Twice: one\r\nX-Twice: two\r\n\
            Content-Length: 5\r\nConnection: close\r\n\r\nhello";
        let _ = stream.write_all(answer).await;
    }
}

/// An actor that only has a hook for messages takes a connection; asked to
/// send to a client that does not read, it learns why that failed.
async fn sockets(asked: &Asked<'_>, addr: SocketAddr) {
    let sdk = asked.sdk;
    let url = format!("ws://{addr}/actor/counter/socket/");
    let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket.send("fill".into()).await.unwrap();
    let path = format!("/actor/counter/socket{}/why", sdk.prefix);
    let mut why = send(addr, "GET", &path).await;
    for _ in 0..100 {
        if why.1 != "nothing" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        why = send(addr, "GET", &path).await;
    }
    asked.check("why", &why, &(200, "backpressure".into()));
    let first = socket.next().await;
    assert!(
        matches!(first, Some(Ok(m)) if m.is_binary()),
        "{}",
        sdk.lang
    );
}

/// An actor without a hook for WebSockets refuses the connection, and says
/// so. The counters have none.
async fn no_websocket(sdk: &Sdk, wasm: &[u8]) {
    let asked = Asked::new(sdk);
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), wasm).await;
    let url = format!("ws://{}/actor/counter/a/", server.addr);
    let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    // Refused in the actor's event: a close, or nothing if it was accepted.
    let answer = tokio::time::timeout(Duration::from_secs(2), socket.next()).await;
    let answer = match answer {
        Ok(Some(Ok(Message::Close(Some(why))))) => format!("{} {}", why.code, why.reason),
        Ok(other) => format!("{other:?}"),
        Err(_) => "accepted".into(),
    };
    let want = "1008 this actor takes no WebSockets".to_owned();
    asked.check("no-websocket", &answer, &want);
    drop(socket);
    server.stop().await;
    asked.end();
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
fn prebuilt(relative: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative);
    skips::built(&path)
}

const RUST: Sdk = Sdk {
    // No helper: a query gives its rows, or its error.
    lacks: &["int"],
    ..Sdk::new("rust")
};
const TYPESCRIPT: Sdk = Sdk {
    lacks: &["int"],
    ..Sdk::new("typescript")
};
const STARLINGMONKEY: Sdk = Sdk {
    lang: "typescript-starlingmonkey",
    ..TYPESCRIPT
};
const PYTHON: Sdk = Sdk {
    lacks: &["int"],
    ..Sdk::new("python")
};
const GO: Sdk = Sdk::new("go");
const GO_STANDARD: Sdk = Sdk {
    lang: "go-std",
    ..GO
};
const C: Sdk = Sdk {
    // No errors that a handler can return: the app ends the event itself.
    lacks: &["fails-log"],
    ..Sdk::new("c")
};
const ZIG: Sdk = Sdk::new("zig");
const D: Sdk = Sdk {
    lacks: &["fails-log", "many-calls", "caller"],
    ..Sdk::new("d")
};
const MOONBIT: Sdk = Sdk {
    lacks: &["many-calls", "caller"],
    ..Sdk::new("moonbit")
};

/// The behaviour script, for the guest at this path, if it is built.
async fn behaviour_of(sdk: &Sdk, guest: &str) {
    let guest = format!("crates/wasmkeep-server/tests/guests/{guest}");
    if let Some(wasm) = prebuilt(&guest) {
        behaviour(sdk, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rust() {
    let wasm = guests::build_guest("../../examples/counter", "counter");
    counter_contract("rust", &wasm).await;
    no_websocket(&RUST, &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_sdk() {
    let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
    behaviour(&RUST, &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
/// TypeScript on QuickJS, the default engine (`npm run build`).
async fn typescript() {
    if let Some(wasm) = prebuilt("examples/ts-counter/counter.wasm") {
        counter_contract("typescript", &wasm).await;
        no_websocket(&TYPESCRIPT, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_sdk() {
    behaviour_of(&TYPESCRIPT, "ts-fetch/ts_fetch.wasm").await;
}

/// The same TypeScript counter on StarlingMonkey
/// (`npm run build:starlingmonkey`).
#[tokio::test(flavor = "multi_thread")]
async fn typescript_starlingmonkey() {
    if let Some(wasm) = prebuilt("examples/ts-counter/counter-starlingmonkey.wasm") {
        counter_contract("typescript-starlingmonkey", &wasm).await;
        no_websocket(&STARLINGMONKEY, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_starlingmonkey_sdk() {
    behaviour_of(&STARLINGMONKEY, "ts-fetch/ts_fetch-starlingmonkey.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn c() {
    if let Some(wasm) = prebuilt("examples/c-counter/counter.wasm") {
        counter_contract("c", &wasm).await;
        no_websocket(&C, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn c_sdk() {
    behaviour_of(&C, "c-fetch/c_fetch.wasm").await;
}

/// In C and Zig a header's value is memory of the SDK: one that was read first is
/// still right after others were, and after who called was asked.
async fn header_values(lang: &str, guest: &str) {
    let guest = format!("crates/wasmkeep-server/tests/guests/{guest}");
    let Some(wasm) = prebuilt(&guest) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &wasm).await;
    // Of one length: what is freed is what the next one gets.
    let headers = "X-One: the-token-of-a-user\r\nX-Two: one-of-that-length!\r\n\
                   X-Forwarded-Proto: https,and-more-here\r\n";
    let path = "/actor/counter/a/sdk/header-values";
    let got = ask(server.addr, "GET", path, headers, b"").await;
    let got = (got.status, String::from_utf8(got.body).unwrap());
    let want = "the-token-of-a-user one-of-that-length! https outside";
    assert_eq!(got, (200, want.into()), "{lang}");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn c_header_values() {
    header_values("c", "c-fetch/c_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn zig_header_values() {
    header_values("zig", "zig-fetch/zig_fetch.wasm").await;
}

/// A C actor's call stack that overflows ends the event: it does not run over
/// the actor's static data (sdks/c/README.md, the link flags).
#[tokio::test(flavor = "multi_thread")]
async fn c_call_stack() {
    let guest = "crates/wasmkeep-server/tests/guests/c-stack/c_stack.wasm";
    let Some(wasm) = prebuilt(guest) else {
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
    if let Some(wasm) = prebuilt("examples/zig-counter/counter.wasm") {
        counter_contract("zig", &wasm).await;
        no_websocket(&ZIG, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zig_sdk() {
    behaviour_of(&ZIG, "zig-fetch/zig_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn python() {
    if let Some(wasm) = prebuilt("examples/py-counter/counter.wasm") {
        exception_contract("python", &wasm).await;
        counter_contract("python", &wasm).await;
        no_websocket(&PYTHON, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn python_sdk() {
    behaviour_of(&PYTHON, "py-fetch/py_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn go() {
    if let Some(wasm) = prebuilt("examples/go-counter/counter.wasm") {
        counter_contract("go", &wasm).await;
        no_websocket(&GO, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn go_sdk() {
    behaviour_of(&GO, "go-fetch/go_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn d() {
    if let Some(wasm) = prebuilt("examples/d-counter/counter.wasm") {
        counter_contract("d", &wasm).await;
        no_websocket(&D, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn d_sdk() {
    behaviour_of(&D, "d-fetch/d_fetch.wasm").await;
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
    behaviour(&Sdk::small("blood"), &wasm).await;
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
    behaviour(&Sdk::small("goose"), &wasm).await;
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
    if let Some(wasm) = prebuilt("examples/moonbit-counter/counter.wasm") {
        exception_contract("moonbit", &wasm).await;
        counter_contract("moonbit", &wasm).await;
        no_websocket(&MOONBIT, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn moonbit_sdk() {
    behaviour_of(&MOONBIT, "moonbit-fetch/moonbit_fetch.wasm").await;
}

/// C# with componentize-dotnet (preview), straight on its bindings.
#[tokio::test(flavor = "multi_thread")]
async fn csharp() {
    if let Some(wasm) = prebuilt("examples/csharp-counter/counter.wasm") {
        counter_contract("csharp", &wasm).await;
    }
}

/// Standard Go (not TinyGo) through componentize-go: the Go counter's
/// source, on the Go SDK.
#[tokio::test(flavor = "multi_thread")]
async fn go_standard() {
    if let Some(wasm) = prebuilt("examples/go-std-counter/counter.wasm") {
        counter_contract("go-std", &wasm).await;
        no_websocket(&GO_STANDARD, &wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn go_standard_sdk() {
    behaviour_of(&GO_STANDARD, "go-fetch/go_fetch-std.wasm").await;
}

#[tokio::test]
async fn no_operator_limits_keep_replies_and_usage() {
    let wasm = guests::build_guest("../../examples/counter", "counter");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &wasm).await;
    let usage = || wasmkeep_server::metrics::usage_snapshot("default", "default")[0];
    // A server is not ready before it has looked at its disk once.
    let begun = std::time::Instant::now();
    while ask(server.addr, "GET", "/_wasmkeep/ready", "", &[])
        .await
        .status
        != 200
    {
        assert!(begun.elapsed() < Duration::from_secs(30), "never ready");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let before = usage();
    for (method, path, status, body) in [
        ("GET", "/_wasmkeep/health", 200, "ok\n"),
        ("GET", "/_wasmkeep/ready", 200, "ready\n"),
        ("POST", "/actor/counter/x", 200, "1\n"),
        ("GET", "/actor/counter/x", 200, "1\n"),
        ("GET", "/missing", 404, "not found\n"),
        ("GET", "/actor/bad", 400, "bad actor path\n"),
    ] {
        let r = ask(server.addr, method, path, "", &[]).await;
        assert_eq!(
            (r.status, r.body.as_slice()),
            (status, body.as_bytes()),
            "{path}"
        );
        assert!(r.all("retry-after").is_empty());
    }
    assert_eq!(usage() - before, 4);
    server.stop().await;
}
