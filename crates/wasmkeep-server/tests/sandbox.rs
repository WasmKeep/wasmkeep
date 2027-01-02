//! The SQL sandbox from inside a real guest: attacks found by the
//! security review (docs/reference/security.md#audits) fail safely, and the node
//! keeps serving.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

async fn start(data: &std::path::Path) -> SocketAddr {
    start_with(data, |config| {
        config.storage.max_statement_time = Duration::from_millis(500);
    })
    .await
}

async fn start_with(data: &std::path::Path, set: impl FnOnce(&mut ActorConfig)) -> SocketAddr {
    start_with_budget(data, RuntimeConfig::default().cpu_budget, set).await
}

/// [`start_with`], each event with so much CPU of its own.
async fn start_with_budget(
    data: &std::path::Path,
    cpu_budget: Duration,
    set: impl FnOnce(&mut ActorConfig),
) -> SocketAddr {
    let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        cpu_budget,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let mut config = ActorConfig::new(data);
    set(&mut config);
    let service = ActorService::new(runtime, config, vec![("t".into(), component, wasm)]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop); // serve for the rest of the test process
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    addr
}

/// The whole answer to `POST /actor/t/<name>/sql<query>` with `sql`.
async fn raw_sql(addr: SocketAddr, name: &str, query: &str, sql: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST /actor/t/{name}/sql{query} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sql}",
        sql.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    raw
}

/// The guest's answer to it, which is to be a 200.
async fn sql(addr: SocketAddr, name: &str, query: &str, sql: &str) -> String {
    let raw = raw_sql(addr, name, query, sql).await;
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
    let body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let body = match body.split_once("\r\n") {
        Some((size, rest)) if usize::from_str_radix(size.trim(), 16).is_ok() => {
            rest.split("\r\n").next().unwrap_or("")
        }
        _ => body,
    };
    body.trim_end().to_owned()
}

/// An event keeps its turn as it waits for something else, and calls an actor
/// that needs one while the only other is in use: it is the caller's that the
/// other takes.
#[tokio::test(flavor = "multi_thread")]
async fn a_called_actor_takes_its_callers_turn() {
    let dir = tempfile::tempdir().unwrap();
    let turns = wasmkeep_storage::LongTurns::new(2);
    let addr = start_with(dir.path(), |config| {
        config.storage.long_turns = turns.clone();
    })
    .await;
    // In a statement for as long as the test runs: nobody else's.
    let _in_use = turns.hold();
    let called = post(addr, "a", "/sql-mix?rounds=1&rows=100000&ms=200&to=t%2Fb");
    let both_held = async {
        while turns.held() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let both = async { tokio::join!(called, both_held) };
    let ((status, answer), ()) = tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("the called actor had no turn");
    assert!(status == 200 && answer.contains("\r\nok"), "{answer}");
}

/// An event that computes for long between two statements waits for nothing:
/// it keeps its turn, though it gives way to others on its thread each
/// millisecond.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_that_computes_between_statements_keeps_its_turn() {
    let dir = tempfile::tempdir().unwrap();
    let turns = wasmkeep_storage::LongTurns::new(1);
    turns.slices_of(Duration::from_secs(3600));
    let of_app = turns.clone();
    let addr = start_with_budget(dir.path(), Duration::from_secs(20), |config| {
        config.storage.long_turns = of_app;
    })
    .await;
    let started = Instant::now();
    let computes = post(addr, "a", "/sql-mix?rounds=1&rows=100000&spin=500000000");
    let in_line = turns.clone();
    let other = async {
        while turns.held() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::task::spawn_blocking(move || drop(in_line.hold()))
            .await
            .unwrap();
        started.elapsed()
    };
    let ((status, answer), given) = tokio::join!(computes, other);
    assert!(status == 200 && answer.contains("\r\nok"), "{answer}");
    let whole = started.elapsed();
    assert!(
        whole > Duration::from_millis(100),
        "too short to tell: {whole:?}"
    );
    assert!(given > whole * 3 / 4, "given after {given:?} of {whole:?}");
}

/// Two events, with the app's only two turns between their statements, each
/// call an actor whose SQL needs one: nothing waits for an event's end.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_that_calls_another_actor_keeps_no_turn_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let addr = start_with(dir.path(), |config| {
        config.storage.long_turns = wasmkeep_storage::LongTurns::new(2);
    })
    .await;
    let started = Instant::now();
    let pairs = [("a", "b"), ("c", "d")].map(|(from, to)| async move {
        let path = format!("/sql-mix?rounds=5&rows=100000&to=t%2F{to}");
        post(addr, from, &path).await
    });
    let [one, two] = pairs;
    let (one, two) = tokio::join!(one, two);
    for (status, answer) in [one, two] {
        assert!(status == 200 && answer.contains("\r\nok"), "{answer}");
    }
    // One wait for an event's end is 30 s.
    assert!(started.elapsed() < Duration::from_secs(15));
}

/// An event that waits for its turn past its wall-clock limit is cut as any
/// other: the caller gets a 500, the write that waited is not there, and the
/// actor answers its next request.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_that_waits_too_long_for_a_turn_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let turns = wasmkeep_storage::LongTurns::new(1);
    let addr = start_with(dir.path(), |config| {
        config.storage.long_turns = turns.clone();
        config.wall_per_event = Duration::from_secs(1);
    })
    .await;
    let created = sql(addr, "w", "?exec", "CREATE TABLE t (x)").await;
    assert!(created.starts_with("ok:"), "{created}");
    let taken = turns.hold();
    let long = "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                WHERE x < 50000) SELECT x FROM c";
    let started = Instant::now();
    let answer = raw_sql(addr, "w", "?exec", long).await;
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(answer.starts_with("HTTP/1.1 500"), "{answer}");
    // As for every event that is cut: what it did before may be there.
    assert!(answer.contains("x-wasmkeep-outcome: unknown"), "{answer}");
    // While no turn is free yet.
    assert_eq!(sql(addr, "w", "", "SELECT x FROM t LIMIT 1").await, "ok:0");
    drop(taken);
    assert_eq!(sql(addr, "w", "?exec", long).await, "ok:50000");
}

#[tokio::test(flavor = "multi_thread")]
async fn hostile_sql_fails_safely_and_the_node_keeps_serving() {
    let dir = tempfile::tempdir().unwrap();
    let addr = start(dir.path()).await;

    // fts3_tokenizer with bound parameters: it used to leak a host pointer,
    // and with two arguments install one the host would then call.
    assert_eq!(
        sql(addr, "a", "", "SELECT fts3_tokenizer('simple')").await,
        "err:SqlErrorKind::NotAllowed"
    );
    assert_eq!(
        sql(addr, "a", "?blob=8", "SELECT fts3_tokenizer('evil', ?1)").await,
        "err:SqlErrorKind::NotAllowed"
    );

    // A statement that never ends is stopped at its deadline, and the
    // actor answers its next request at once.
    let started = Instant::now();
    let runaway =
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";
    assert_eq!(
        sql(addr, "a", "", runaway).await,
        "err:SqlErrorKind::QuotaExceeded"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(sql(addr, "a", "", "SELECT 1").await, "ok:1");

    // A result too big to hold.
    let huge = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT zeroblob(1000000) FROM c";
    assert_eq!(
        sql(addr, "a", "", huge).await,
        "err:SqlErrorKind::QuotaExceeded"
    );

    // Shadowing the host's tables through the temp schema.
    assert_eq!(
        sql(
            addr,
            "a",
            "",
            "CREATE TEMP TABLE x(key TEXT PRIMARY KEY, value TEXT)"
        )
        .await,
        "err:SqlErrorKind::NotAllowed"
    );

    // Other actors on the node were never affected.
    assert_eq!(sql(addr, "b", "", "SELECT 1").await, "ok:1");
}

/// `POST /actor/t/<name><path>`: the status and the body.
async fn post(addr: SocketAddr, name: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST /actor/t/{name}{path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let status = raw
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("no status line in {raw:?}"));
    (status, raw)
}

/// An actor that holds more host resources than its store allows, or
/// builds headers past the size allowed, fails that event and loses its
/// instance (`/memory` counts in the instance's memory: 1 is a new one);
/// the next event runs on a fresh instance. The table already holds the
/// event's own resources, so the passing case leaves a margin.
#[tokio::test(flavor = "multi_thread")]
async fn guest_held_resources_and_header_size_are_capped() {
    use wasmkeep_server::{MAX_GUEST_FIELDS_BYTES, MAX_GUEST_RESOURCES};
    let dir = tempfile::tempdir().unwrap();
    let addr = start(dir.path()).await;
    // The first line of the (chunked) body.
    let memory = |text: &str| {
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        let mut lines = body.split("\r\n");
        let first = lines.next().unwrap_or("");
        let line = if usize::from_str_radix(first.trim(), 16).is_ok() {
            lines.next().unwrap_or("")
        } else {
            first
        };
        line.trim_end().to_owned()
    };

    assert_eq!(memory(&post(addr, "f", "/memory").await.1), "1");
    let under = MAX_GUEST_RESOURCES - 32;
    let (status, text) = post(addr, "f", &format!("/fields?n={under}&bytes=16")).await;
    assert_eq!(status, 200, "{text}");
    assert!(text.contains(&format!("held {under}\n")), "{text}");
    assert_eq!(memory(&post(addr, "f", "/memory").await.1), "2");

    let over = MAX_GUEST_RESOURCES + 1;
    let (status, text) = post(addr, "f", &format!("/fields?n={over}&bytes=16")).await;
    assert_eq!(status, 500, "{text}");
    assert_eq!(memory(&post(addr, "f", "/memory").await.1), "1");

    let (status, text) = post(addr, "f", "/fields?n=1&bytes=16384").await;
    assert_eq!(status, 200, "{text}");
    let path = format!("/fields?n=1&bytes={MAX_GUEST_FIELDS_BYTES}");
    let (status, text) = post(addr, "f", &path).await;
    assert_eq!(status, 500, "{text}");
    assert_eq!(memory(&post(addr, "f", "/memory").await.1), "1");

    // Other actors on the node were never affected.
    assert_eq!(sql(addr, "g", "", "SELECT 1").await, "ok:1");
}

/// What this test process logged.
#[derive(Clone, Default)]
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// An actor that traps on its full resource table gets a log line of its
/// own, as the front does; any other trap does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_resource_table_is_logged_apart_from_other_traps() {
    // Each test runs in its own process (nextest): the subscriber is this
    // test's alone.
    let captured = Captured::default();
    let writer = captured.clone();
    tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn")
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .init();
    let dir = tempfile::tempdir().unwrap();
    let addr = start(dir.path()).await;
    let text = || String::from_utf8_lossy(&captured.0.lock().unwrap()).into_owned();
    let full = "as many host resources as a store allows";

    let path = format!(
        "/fields?n=1&bytes={}",
        wasmkeep_server::MAX_GUEST_FIELDS_BYTES
    );
    assert_eq!(post(addr, "f", &path).await.0, 500);
    assert!(text().contains("guest trapped"), "{}", text());
    assert!(!text().contains(full), "{}", text());

    let over = wasmkeep_server::MAX_GUEST_RESOURCES + 1;
    assert_eq!(
        post(addr, "f", &format!("/fields?n={over}&bytes=16"))
            .await
            .0,
        500
    );
    let line = text()
        .lines()
        .find(|l| l.contains(full))
        .map(str::to_owned)
        .unwrap_or_else(|| panic!("no table-full line in {}", text()));
    assert!(
        line.contains("event=\"fetch\"") || line.contains("event=fetch"),
        "{line}"
    );
    assert!(line.contains("actor="), "{line}");
}

/// One host call is bounded before the host copies it (#474): a storage
/// call past its bound answers `quota-exceeded` and the actor goes on, a
/// call past the host-call limit traps its event, and the host's largest
/// ordinary calls still fit.
#[tokio::test(flavor = "multi_thread")]
async fn one_host_call_is_bounded_before_it_is_copied() {
    let dir = tempfile::tempdir().unwrap();
    // It is about sizes: a slow machine takes more than the default 50 ms of
    // CPU to copy the 16 MiB in and out of a guest.
    let addr = start_with_budget(dir.path(), Duration::from_secs(5), |_| {}).await;
    assert_eq!(
        sql(addr, "big", "", "CREATE TABLE b (x BLOB)").await,
        "ok:0"
    );
    // Two 15 MiB values in one statement (a row each: one row is held to
    // the 16 MiB value cap): under the 32 MiB bound.
    assert_eq!(
        sql(
            addr,
            "big",
            "?blob=15728640&blobs=2&exec",
            "INSERT INTO b (x) VALUES (?1), (?2)"
        )
        .await,
        "ok:2"
    );
    // Three 11 MiB values (33 MiB): refused cleanly, no trap, and the
    // next statement runs.
    assert_eq!(
        sql(
            addr,
            "big",
            "?blob=11534336&blobs=3&exec",
            "INSERT INTO b (x) VALUES (?1), (?2), (?3)"
        )
        .await,
        "err:SqlErrorKind::QuotaExceeded"
    );
    assert_eq!(
        sql(addr, "big", "", "SELECT length(x) FROM b").await,
        "ok:2"
    );
    // `env.get` with a 40 MiB name: past the 36 MiB host-call limit, the
    // event traps (500) and the next one runs on a fresh instance.
    let (status, raw) = post(addr, "env", "/env-long?mb=40").await;
    assert_eq!(status, 500, "{raw}");
    let (status, raw) = post(addr, "env", "/memory").await;
    assert_eq!(status, 200, "{raw}");
    // An `actors.call` with a 16 MiB body still goes through.
    let (status, raw) = post(
        addr,
        "caller",
        &format!("/call?to=t/callee&path=%2Fbody-len&body={}", 16 << 20),
    )
    .await;
    assert_eq!(status, 200, "{raw}");
    assert!(raw.contains(&format!("200:{}", 16 << 20)), "{raw}");
}
