//! The PostgreSQL client of every SDK (ADR 0032) against a real PostgreSQL:
//! one list of questions, asked of a guest in each language (`pg.*` in
//! tests/guests/*-fetch, and tests/guests/pg-actor/src/langs.rs for Rust), and
//! each answer the one Rust gives: the values of every type, both ways, what
//! an error is called and what it means for a retry, a batch that is kept whole
//! or not at all, and a transaction left in each of its ways.
//!
//! Gated on `WASMKEEP_TEST_POSTGRES_URL`, as tests/connect_examples.rs: without
//! it each test passes and does nothing. The guests of the other languages are
//! prebuilt: a missing one is skipped, or fails with `WASMKEEP_REQUIRE_LANGS=1`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::Connection;
use wasmkeep_server::connect::ConnectPolicy;
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

const RETRY: &str = "unavailable - no yes: unavailable: ";
const DUPLICATE: &str = "sql 23505 no no: sql 23505";

/// The questions, in order, and what the answer starts with (the whole of it
/// where it says no server's or node's words): the rest is as Rust gives it.
const QUESTIONS: [(&str, &str); 21] = [
    ("setup", "0"),
    ("insert", "1"),
    ("insert", DUPLICATE),
    ("batch", "1 2"),
    ("batch-fails", "sql 23505 no no: sql 23505 at statement 1: "),
    ("count", "2"),
    (
        "rows",
        "id:20,v:25,n:1700,id:25 / 1 d\u{e9}j\u{e0} 12.50 none / 2 null null none",
    ),
    (
        "values",
        "true | -7 | 123456 | -9000000000 | 1.5 | -2.25 | h\u{e9}llo | 0001feff | -12.50 | \
         a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 | {\"a\": [1, 2]} | 2026-11-14 | 13:05:00.25 | \
         2026-11-14 13:05:00.123456 | 1763125500123456 | 10.0.0.1 | null",
    ),
    ("refused", "not-allowed - no no: not allowed: "),
    ("nowhere", "not-allowed - no no: not allowed: "),
    ("down", RETRY),
    ("late", "timeout - yes no: timeout: the call may have run"),
    (
        "large",
        "too-large - yes no: too large: the statement may have run",
    ),
    // Inserted; a plain call on the binding refused meanwhile; seen inside;
    // and what is there once it ended.
    ("tx-rollback", "1 not-allowed 3 2"),
    ("tx-dropped", "1 not-allowed 3 2"),
    // A statement that fails, what the commit after it says, and the count.
    ("tx-aborted", DUPLICATE),
    ("count", "2"),
    ("tx-commit", "1 not-allowed 3 3"),
    ("count", "3"),
    // Its first insert finds the row there: an error left inside.
    ("tx-commit", DUPLICATE),
    ("count", "3"),
];

/// The test database's URL with `sslmode=disable`, pointed at the address it
/// answers on (`localhost` can name one it does not listen on), and that
/// address: the only one the connection is allowed to.
fn database() -> Option<(String, SocketAddr)> {
    let url = std::env::var("WASMKEEP_TEST_POSTGRES_URL").ok();
    let Some(url) = url.filter(|u| !u.is_empty()) else {
        eprintln!("WASMKEEP_TEST_POSTGRES_URL is not set: skipped");
        return None;
    };
    let (scheme, rest) = url.split_once("://").unwrap();
    let (user, after) = rest.rsplit_once('@').unwrap();
    let (host, path) = after.split_once('/').unwrap();
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(host)
        .unwrap()
        .collect();
    let answers =
        |a: &SocketAddr| std::net::TcpStream::connect_timeout(a, Duration::from_secs(2)).is_ok();
    let addr = addrs.iter().copied().find(answers).unwrap_or(addrs[0]);
    let path = path.split('?').next().unwrap();
    let url = format!("{scheme}://{user}@{addr}/{path}?sslmode=disable");
    Some((url, addr))
}

fn connection() -> Connection {
    Connection {
        kind: "postgres".into(),
        pool: 2,
        max_rows: 100,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes: 1 << 20,
        classes: BTreeSet::from(["pg".to_owned()]),
    }
}

/// A node with the guest as class `pg`: its binding `main` is the database,
/// and `down` a port where nobody listens.
async fn start(data: &Path, wasm: &[u8], url: &str, db: SocketAddr) -> SocketAddr {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    let nobody: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let mut config = ActorConfig::new(data);
    config.app = "langs".into();
    config.wall_per_event = Duration::from_secs(30);
    let allowed = [db, nobody].map(|a| a.to_string().parse().unwrap());
    config.connect = ConnectPolicy::allowing(allowed.into());
    config.connection_urls = BTreeMap::from([
        ("main".to_owned(), url.to_owned()),
        (
            "down".to_owned(),
            url.replace(&db.to_string(), "127.0.0.1:9"),
        ),
    ]);
    config.connections = BTreeMap::from([
        ("main".to_owned(), connection()),
        ("down".to_owned(), connection()),
    ]);
    let class = vec![("pg".into(), component, wasm.to_vec())];
    let service = ActorService::new(runtime, config, class).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve(
        listener,
        service,
        std::future::pending(),
    ));
    addr
}

async fn ask(node: SocketAddr, question: &str, table: &str) -> String {
    let mut stream = TcpStream::connect(node).await.unwrap();
    // HTTP/1.0: an answer without chunks.
    let request = format!("GET /actor/pg/a/pg/{question}?{table} HTTP/1.0\r\nHost: t\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.contains(" 200 "), "{question}: {raw}");
    body.trim_end().to_owned()
}

/// Every answer of a guest, each checked for its start.
async fn transcript(lang: &str, wasm: &[u8]) -> Option<Vec<String>> {
    let (url, db) = database()?;
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), wasm, &url, db).await;
    let table = format!("langs_{}_{}", lang.replace('-', "_"), std::process::id());
    let mut answers = Vec::new();
    for (question, start) in QUESTIONS {
        let answer = ask(node, question, &table).await;
        assert!(
            answer.starts_with(start),
            "{lang}: {question}: {answer:?}, not {start:?}..."
        );
        answers.push(format!("{question}: {}", answer.replace(&table, "TABLE")));
    }
    Some(answers)
}

/// The guest at this path, if it is built, against the Rust one.
async fn like_rust(lang: &str, guest: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(guest);
    let wasm = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!("{lang}: {} not built; skipping", path.display());
            return;
        }
        Err(e) => panic!("{lang}: {}: {e}", path.display()),
    };
    let rust = guests::build_guest("tests/guests/pg-actor", "pg_actor");
    // Each on a node, and with a table, of its own.
    let Some(want) = transcript(&format!("rust_for_{lang}"), &rust).await else {
        return;
    };
    let got = transcript(lang, &wasm).await.unwrap();
    assert_eq!(got, want, "{lang} answers otherwise than Rust");
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript() {
    like_rust("typescript", "ts-fetch/ts_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_starlingmonkey() {
    like_rust("starlingmonkey", "ts-fetch/ts_fetch-starlingmonkey.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn python() {
    like_rust("python", "py-fetch/py_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn go() {
    like_rust("go", "go-fetch/go_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn go_standard() {
    like_rust("go-std", "go-fetch/go_fetch-std.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn c() {
    like_rust("c", "c-fetch/c_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn zig() {
    like_rust("zig", "zig-fetch/zig_fetch.wasm").await;
}
