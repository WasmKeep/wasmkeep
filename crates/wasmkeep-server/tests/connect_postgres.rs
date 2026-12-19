//! The PostgreSQL connector (ADR 0032) against a real PostgreSQL: an actor
//! reads and writes through a binding, and the pool, the policy and the
//! failure list hold.
//!
//! Gated on `WASMKEEP_TEST_POSTGRES_URL` (a superuser of a scratch
//! database; `scripts/connect-suites.sh` starts one in a container): each
//! test passes without doing anything when it is not set. The server is
//! reached over plain TCP on the loopback, so the URL gets
//! `sslmode=disable` and the node `--allow-connection` for its address.
//!
//! With `WASMKEEP_TEST_POSTGRES_POOLER=transaction` the URL names a
//! PgBouncer in transaction mode and every binding says
//! `pooler = "transaction"`: the suite runs through it, and the tests a
//! pooler in transaction mode cannot hold (session state, one session per
//! connection) skip themselves, saying why.
//!
//! The failover test is gated on `WASMKEEP_TEST_POSTGRES_PRIMARY_URL` and
//! `WASMKEEP_TEST_POSTGRES_STANDBY_URL`: a primary and its streaming
//! standby, superuser, which the test promotes (so a pair serves one run).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::Connection;
use wasmkeep_server::connect::{AllowConnection, ConnectPolicy};
use wasmkeep_server::{ActorConfig, ActorService, EgressPolicy};

#[path = "support/guests.rs"]
mod guests;

/// The test database's URL with `sslmode=disable`, and its address; `None`
/// when the suite is not configured.
fn database() -> Option<(String, SocketAddr)> {
    database_at("WASMKEEP_TEST_POSTGRES_URL")
}

/// Whether the suite runs through a pooler in transaction mode.
fn pooler() -> bool {
    std::env::var("WASMKEEP_TEST_POSTGRES_POOLER").is_ok_and(|p| p == "transaction")
}

/// The URL the variable `var` holds, as [`database`] reads it.
fn database_at(var: &str) -> Option<(String, SocketAddr)> {
    let url = std::env::var(var).ok().filter(|u| !u.is_empty())?;
    let url = if url.contains("sslmode=") {
        url
    } else if url.contains('?') {
        format!("{url}&sslmode=disable")
    } else {
        format!("{url}?sslmode=disable")
    };
    // The URL names the address the database answers on, not its host: a
    // host such as `localhost` can resolve to an address the database does
    // not listen on (`::1` first, while it answers on 127.0.0.1 only), and
    // the connection is allowed to this one address alone.
    let (scheme, rest) = url.split_once("://").unwrap();
    let (user, after) = rest.rsplit_once('@').unwrap();
    let host_port = after.split('/').next().unwrap();
    let path = &after[host_port.len()..];
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(host_port)
        .unwrap()
        .collect();
    let addr = addrs
        .iter()
        .copied()
        .find(|a| std::net::TcpStream::connect_timeout(a, Duration::from_secs(2)).is_ok())
        .unwrap_or(addrs[0]);
    Some((format!("{scheme}://{user}@{addr}{path}"), addr))
}

/// `url` with `application_name` set, to find this binding's sessions in
/// `pg_stat_activity`.
fn named(url: &str, name: &str) -> String {
    format!("{url}&application_name={name}")
}

fn connection(pool: u32, max_rows: u64, max_bytes: u64) -> Connection {
    Connection {
        kind: "postgres".into(),
        pool,
        max_rows,
        read_only: false,
        pooler: pooler().then_some(wasmkeep_server::apps::Pooler::Transaction),
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes,
        classes: BTreeSet::from(["pg".to_owned()]),
    }
}

struct Node {
    addr: SocketAddr,
    service: ActorService,
}

struct Setup<'a> {
    urls: BTreeMap<String, String>,
    connections: BTreeMap<String, Connection>,
    allow: Vec<AllowConnection>,
    egress: EgressPolicy,
    wall: Duration,
    app: &'a str,
}

impl<'a> Setup<'a> {
    fn new(url: &str, db: SocketAddr) -> Self {
        Self {
            urls: BTreeMap::from([("main".to_owned(), url.to_owned())]),
            connections: BTreeMap::from([("main".to_owned(), connection(2, 100, 65_536))]),
            allow: vec![db.to_string().parse().unwrap()],
            egress: EgressPolicy::default(),
            wall: Duration::from_secs(30),
            app: "shop",
        }
    }

    fn binding(mut self, name: &str, url: String, c: Connection) -> Self {
        self.urls.insert(name.to_owned(), url);
        self.connections.insert(name.to_owned(), c);
        self
    }

    async fn start(self, data: &Path) -> Node {
        let wasm = guests::build_guest("tests/guests/pg-actor", "pg_actor");
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 32,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let component = runtime.compile(&wasm).unwrap();
        let mut config = ActorConfig::new(data);
        config.app = self.app.to_owned();
        config.wall_per_event = self.wall;
        config.egress = self.egress;
        config.connect = ConnectPolicy::allowing(self.allow);
        config.connection_urls = self.urls;
        config.connections = self.connections;
        let service =
            ActorService::new(runtime, config, vec![("pg".into(), component, wasm)]).unwrap();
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

/// POSTs `body` to `/actor/pg/NAME/ROUTE`; the answer's body.
async fn post(node: &Node, actor: &str, route: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(node.addr).await.unwrap();
    let req = format!(
        "POST /actor/pg/{actor}/{route} HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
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

async fn eventually(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    for _ in 0..100 {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what}: not reached");
}

macro_rules! database_or_skip {
    () => {
        match database() {
            Some(d) => d,
            None => {
                eprintln!("WASMKEEP_TEST_POSTGRES_URL is not set: skipped");
                return;
            }
        }
    };
}

/// Skips a test a pooler in transaction mode cannot hold, saying why.
macro_rules! not_through_a_pooler {
    ($why:literal) => {
        if pooler() {
            eprintln!(concat!(
                "through a pooler in transaction mode: skipped (",
                $why,
                ")"
            ));
            return;
        }
    };
}

/// A table name of this test's own, so tests sharing the database do not
/// meet.
fn table(prefix: &str) -> String {
    format!(
        "{prefix}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn every_value_type_travels_both_ways() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    let row = post(&node, "a", "echo", "").await;
    for want in [
        "Boolean(true)",
        "Int16(-7)",
        "Int32(123456)",
        "Int64(-9000000000)",
        "Float32(1.5)",
        "Float64(-2.25)",
        "Text(\"héllo\")",
        "Bytea([0, 1, 254, 255])",
        "Numeric(\"-12.50\")",
        "Uuid(\"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\")",
        "Json(\"{\\\"a\\\": [1, 2]}\")",
        "Date(\"2026-11-14\")",
        "Time(\"13:05:00.25\")",
        "Timestamp(\"2026-11-14 13:05:00.123456\")",
        "Timestamptz(1763125500123456)",
        "Other((869, \"10.0.0.1\"))",
        "Null",
    ] {
        assert!(row.contains(want), "{want} not in {row}");
    }
    let nulls = post(
        &node,
        "a",
        "query",
        "SELECT NULL::bool, NULL::int8, NULL::text, NULL::bytea, NULL::numeric, NULL::timestamptz, NULL::inet",
    )
    .await;
    assert_eq!(nulls, ["Null"; 7].join(" | "));
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_errors_carry_their_sqlstate_and_a_batch_rolls_back_whole() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    let t = table("uniq");
    let made = post(
        &node,
        "a",
        "exec",
        &format!("CREATE TABLE {t} (id int PRIMARY KEY)"),
    )
    .await;
    assert_eq!(made, "changed 0");
    assert_eq!(
        post(&node, "a", "exec", &format!("INSERT INTO {t} VALUES (1)")).await,
        "changed 1"
    );
    let dup = post(&node, "a", "exec", &format!("INSERT INTO {t} VALUES (1)")).await;
    assert!(dup.contains("sqlstate: \"23505\""), "{dup}");
    // #608: the node's text and no detail, never the server's (which
    // names the key and its value).
    assert!(
        dup.contains("message: \"unique violation (integrity constraint violation)")
            && dup.contains("detail: None")
            && !dup.contains("Key (id)"),
        "{dup}"
    );
    // The third statement fails: nothing of the batch is kept.
    let batch = post(
        &node,
        "a",
        "batch",
        &format!("INSERT INTO {t} VALUES (2)\n;;\nINSERT INTO {t} VALUES (3)\n;;\nINSERT INTO {t} VALUES (1)"),
    )
    .await;
    assert!(
        batch.contains("23505") && batch.contains("statement: Some(2)"),
        "{batch}"
    );
    assert_eq!(
        post(&node, "a", "query", &format!("SELECT count(*) FROM {t}")).await,
        "Int64(1)"
    );
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_that_control_the_transaction_or_the_session_are_refused() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    for sql in ["BEGIN", "SET search_path = public", "LISTEN chan", "COMMIT"] {
        let e = post(&node, "a", "exec", sql).await;
        assert!(e.contains("NotAllowed"), "{sql}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn session_state_never_reaches_the_next_caller() {
    let (url, db) = database_or_skip!();
    not_through_a_pooler!(
        "no DISCARD ALL and no startup parameters: what a call leaves in a server session can \
         reach the next client of that session"
    );
    let dir = tempfile::tempdir().unwrap();
    // One connection, so the next call is on the same session.
    let mut setup = Setup::new(&url, db);
    setup
        .connections
        .insert("main".into(), connection(1, 100, 65_536));
    let node = setup.start(dir.path()).await;
    let pid = post(&node, "a", "query", "SELECT pg_backend_pid()").await;
    // SET LOCAL inside a batch.
    let local = post(
        &node,
        "a",
        "batch",
        "SET LOCAL statement_timeout = 1234\n;;\nROWS SHOW statement_timeout",
    )
    .await;
    assert!(local.contains("1234ms"), "{local}");
    // set_config for the session, which no check of the text can see.
    post(
        &node,
        "b",
        "query",
        "SELECT set_config('statement_timeout', '0', false)",
    )
    .await;
    // A session advisory lock.
    post(&node, "c", "query", "SELECT pg_advisory_lock(4242)").await;
    assert_eq!(
        post(&node, "d", "query", "SELECT pg_backend_pid()").await,
        pid,
        "the same session"
    );
    let timeout = post(&node, "d", "query", "SHOW statement_timeout").await;
    assert_eq!(timeout, "Text(\"31s\")", "back to the startup value");
    assert_eq!(
        post(
            &node,
            "d",
            "query",
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 4242"
        )
        .await,
        "Int64(0)"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn caps_stop_the_answer_while_it_is_read() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db)
        .binding("admin", named(&url, "k2admin"), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    // Past the row cap (100), and past the byte cap (64 KiB).
    let rows = post(&node, "a", "query", "SELECT generate_series(1, 100000)").await;
    assert!(rows.contains("TooLarge"), "{rows}");
    let bytes = post(&node, "a", "query", "SELECT repeat('x', 200000)").await;
    assert!(bytes.contains("TooLarge"), "{bytes}");
    // A statement still streaming when the cap is passed is cancelled.
    let streaming = post(
        &node,
        "a",
        "query",
        "SELECT x, pg_sleep(0.001) /* k2cap */ FROM generate_series(1, 1000000) x",
    )
    .await;
    assert!(streaming.contains("TooLarge"), "{streaming}");
    eventually("the capped statement is gone", async || {
        post(
            &node,
            "q",
            "query?b=admin",
            "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%k2cap%' AND query NOT LIKE '%pg_stat_activity%' AND state = 'active'",
        )
        .await
            == "Int64(0)"
    })
    .await;

    // An INSERT ... RETURNING whose answer is too large: possibly kept
    // alone, never kept in a batch of one (ADR 0032, section 8). Alone, the
    // host stops reading at the cap, closes the connection and sends the
    // cancel while the server may still be sending the row: whether the
    // implicit transaction commits first depends on that race (the server
    // logs "connection to client lost" when it loses), so either count is
    // right, and the statement never runs twice. The count is read once
    // the statement's backend is gone: before, a commit may still come.
    let t = table("big");
    post(&node, "a", "exec", &format!("CREATE TABLE {t} (v text)")).await;
    let alone = post(
        &node,
        "a",
        "query",
        &format!("INSERT INTO {t} VALUES (repeat('y', 200000)) /* k2alone */ RETURNING v"),
    )
    .await;
    assert!(alone.contains("TooLarge"), "{alone}");
    eventually("the capped INSERT's backend is gone", async || {
        post(
            &node,
            "q",
            "query?b=admin",
            "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%k2alone%' AND query NOT LIKE '%pg_stat_activity%'",
        )
        .await
            == "Int64(0)"
    })
    .await;
    let count = format!("SELECT count(*) FROM {t}");
    let kept = post(&node, "a", "query", &count).await;
    assert!(kept == "Int64(0)" || kept == "Int64(1)", "{kept}");
    let batched = post(
        &node,
        "a",
        "batch",
        &format!("ROWS INSERT INTO {t} VALUES (repeat('y', 200000)) RETURNING v"),
    )
    .await;
    assert!(batched.contains("TooLarge"), "{batched}");
    assert_eq!(
        post(&node, "a", "query", &count).await,
        kept,
        "the batch kept its row"
    );
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_cancels_the_statement_and_the_slot_closes_after_it() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db)
        .binding("admin", named(&url, "k2admin"), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    // The 300 ms the statement is given also covers getting a connection,
    // and the pool opens its first one on demand: on a loaded runner that
    // connect alone can outlast them ("no connection in time", #529). One
    // statement first leaves a connection idle, so the timed one is sent
    // at once and it is the statement that times out.
    assert_eq!(post(&node, "a", "query", "SELECT 1").await, "Int32(1)");
    let e = post(
        &node,
        "a",
        "query?ms=300",
        "SELECT pg_sleep(20) /* k2timeout */",
    )
    .await;
    assert!(e.contains("Timeout"), "{e}");
    eventually("the timed-out statement is gone", async || {
        post(
            &node,
            "q",
            "query?b=admin",
            "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%k2timeout%' AND query NOT LIKE '%pg_stat_activity%'",
        )
        .await
            == "Int64(0)"
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_never_exceed_the_pool() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db)
        .binding("busy", named(&url, "k2pool"), connection(2, 100, 65_536))
        .binding("admin", named(&url, "k2admin2"), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    let node = std::sync::Arc::new(node);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let most = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let sampler = {
        let (node, stop, most) = (node.clone(), stop.clone(), most.clone());
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                let n = post(
                    &node,
                    "sampler",
                    "query?b=admin",
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'k2pool'",
                )
                .await;
                if let Some(n) = n
                    .strip_prefix("Int64(")
                    .and_then(|s| s.strip_suffix(')'))
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    most.fetch_max(n, std::sync::atomic::Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let calls: Vec<_> = (0..12)
        .map(|i| {
            let node = node.clone();
            tokio::spawn(async move {
                post(
                    &node,
                    &format!("w{i}"),
                    "query?b=busy",
                    "SELECT pg_sleep(0.3)",
                )
                .await
            })
        })
        .collect();
    let mut answers = Vec::new();
    for call in calls {
        answers.push(call.await.unwrap());
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    sampler.await.unwrap();
    // Some ran; those past the wait got "pool busy"; never more than two
    // sessions at once.
    // `pg_sleep` returns `void` (OID 2278), which has no case.
    let slept = "Other((2278, \"\"))";
    assert!(answers.iter().any(|a| a == slept), "{answers:?}");
    assert!(
        answers
            .iter()
            .all(|a| a == slept || a.contains("pool busy")),
        "{answers:?}"
    );
    let most = most.load(std::sync::atomic::Ordering::SeqCst);
    assert!((1..=2).contains(&most), "{most} sessions at once");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_apps_never_share_a_session() {
    let (url, db) = database_or_skip!();
    not_through_a_pooler!(
        "the pooler lends server sessions per transaction: the backend pid is not a connection's"
    );
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = Setup::new(&url, db);
    a.app = "one";
    let mut b = Setup::new(&url, db);
    b.app = "two";
    let (a, b) = (a.start(a_dir.path()).await, b.start(b_dir.path()).await);
    let pid = "SELECT pg_backend_pid()";
    let a1 = post(&a, "x", "query", pid).await;
    let b1 = post(&b, "x", "query", pid).await;
    let a2 = post(&a, "x", "query", pid).await;
    let b2 = post(&b, "x", "query", pid).await;
    assert_eq!(a1, a2, "app one reuses its session");
    assert_eq!(b1, b2, "app two reuses its session");
    assert_ne!(a1, b1, "same binding name, same URL: not the same session");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_address_needs_allow_connection_and_allow_outbound_never_opens_it() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // The database's range opened to outbound HTTP only.
    let mut setup = Setup::new(&url, db);
    setup.allow = Vec::new();
    setup.egress = EgressPolicy::allowing(vec![db.ip().to_string().parse().unwrap()]);
    let closed = setup.start(dir.path()).await;
    let e = post(&closed, "a", "query", "SELECT 1").await;
    assert!(
        e.contains("Unavailable(\"the connection could not be opened\")"),
        "{e}"
    );
    // The same address opened to connections, on another port only.
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url, db);
    setup.allow = vec![
        format!("{}:{}", db.ip(), db.port().wrapping_add(1))
            .parse()
            .unwrap(),
    ];
    let other_port = setup.start(dir.path()).await;
    let e = post(&other_port, "a", "query", "SELECT 1").await;
    assert!(e.contains("Unavailable"), "{e}");
    // Opened: it works.
    let dir = tempfile::tempdir().unwrap();
    let open = Setup::new(&url, db).start(dir.path()).await;
    assert_eq!(post(&open, "a", "query", "SELECT 1").await, "Int32(1)");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_url_is_in_no_answer_or_metric() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let parts = url.split_once("://").unwrap().1;
    let (userinfo, rest) = parts.rsplit_once('@').unwrap();
    let (user, password) = userinfo.split_once(':').unwrap();
    let database = rest.split('/').nth(1).unwrap().split('?').next().unwrap();
    // A wrong password: authentication fails.
    let wrong = url.replacen(&format!(":{password}@"), ":k2wrongpassword@", 1);
    let node = Setup::new(&wrong, db).start(dir.path()).await;
    let e = post(&node, "a", "query", "SELECT 1").await;
    assert!(
        e.contains("Unavailable(\"the connection could not be opened\")"),
        "{e}"
    );
    let ok_dir = tempfile::tempdir().unwrap();
    let ok = Setup::new(&url, db).start(ok_dir.path()).await;
    let fine = post(&ok, "a", "query", "SELECT 1").await;
    let metrics = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    // The user is checked unless it is `postgres`, which the metrics
    // carry as the kind of every connection.
    let mut secrets = vec!["k2wrongpassword", password, database];
    if user != "postgres" {
        secrets.push(user);
    }
    for secret in secrets {
        assert!(!e.contains(secret), "{secret} in {e}");
        assert!(!fine.contains(secret), "{secret} in {fine}");
        assert!(!metrics.contains(secret), "{secret} in the metrics");
        assert!(!format!("{:?}", node.service).contains(secret));
    }
    assert!(metrics.contains("wasmkeep_connect_connects_total{"));
    // The cause is counted: through a pooler, under the label of the
    // error the pooler answers with, which is its own.
    if !pooler() {
        assert!(metrics.contains("outcome=\"auth\""), "the cause is counted");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_on_a_connection_the_server_closed_runs_once() {
    let (url, db) = database_or_skip!();
    not_through_a_pooler!(
        "an idle client of the pooler holds no server session: there is none of its own to end"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&named(&url, "k2closed"), db);
    setup
        .connections
        .insert("main".into(), connection(1, 100, 65_536));
    let node = setup
        .binding("admin", named(&url, "k2admin3"), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    let t = table("once");
    post(
        &node,
        "a",
        "exec",
        &format!("CREATE TABLE {t} (id serial, v int)"),
    )
    .await;
    // The pooled session is ended by the server while idle.
    let ended = post(
        &node,
        "q",
        "query?b=admin",
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = 'k2closed'",
    )
    .await;
    assert_eq!(ended, "Int64(1)");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let insert = post(
        &node,
        "a",
        "exec",
        &format!("INSERT INTO {t} (v) VALUES (1)"),
    )
    .await;
    assert_eq!(insert, "changed 1");
    assert_eq!(
        post(&node, "a", "query", &format!("SELECT count(*) FROM {t}")).await,
        "Int64(1)"
    );
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_stopped_inside_a_batch_leaves_nothing_of_it() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup =
        Setup::new(&url, db).binding("admin", named(&url, "k2admin4"), connection(1, 100, 65_536));
    setup.wall = Duration::from_secs(2);
    let node = setup.start(dir.path()).await;
    post(
        &node,
        "a",
        "exec",
        "CREATE TABLE IF NOT EXISTS keyed (key text, half text, PRIMARY KEY (key, half))",
    )
    .await;
    let key = table("cut");
    // The batch sleeps 5 s on the server between its two inserts; the
    // event's wall is 2 s, so the event is cut inside the batch.
    let cut = post(&node, "a", &format!("keyed?key={key}&ms=5000"), "").await;
    assert!(!cut.contains("changed"), "{cut}");
    eventually("the batch's session is gone", async || {
        post(
            &node,
            "q",
            "query?b=admin",
            &format!(
                "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%pg_sleep%' AND query NOT LIKE '%pg_stat_activity%'{}",
                // Through a pooler the server session may stay, idle in
                // the pooler's pool, showing its last statement.
                if pooler() { " AND state <> 'idle'" } else { "" }
            ),
        )
        .await
            == "Int64(0)"
    })
    .await;
    // Neither half was kept.
    assert_eq!(
        post(
            &node,
            "q",
            "query?b=admin",
            &format!("SELECT count(*) FROM keyed WHERE key = '{key}'"),
        )
        .await,
        "Int64(0)"
    );
    // Run again in time, keyed: both halves, once.
    let again = post(&node, "b", &format!("keyed?key={key}&ms=10"), "").await;
    assert!(again.contains("changed 1"), "{again}");
    post(&node, "c", &format!("keyed?key={key}&ms=10"), "").await;
    assert_eq!(
        post(
            &node,
            "q",
            "query?b=admin",
            &format!("SELECT count(*) FROM keyed WHERE key = '{key}'"),
        )
        .await,
        "Int64(2)"
    );
}

/// A row of `t` with `id`: whether the binding `b` sees one.
async fn has_row(node: &Node, b: &str, t: &str, id: i64) -> bool {
    let n = post(
        node,
        "check",
        &format!("query?b={b}"),
        &format!("SELECT count(*) FROM {t} WHERE id = {id}"),
    )
    .await;
    assert!(n.starts_with("Int64("), "{b}: {n}");
    n == "Int64(1)"
}

/// `read-only = true`, on the primary itself: `exec` and `batch` are
/// refused before anything is sent, and a write slipped into a `query`
/// is refused by the server, the session being read-only. Through a
/// pooler too (no startup parameter: each call's transaction is made
/// read-only).
#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_binding_never_writes_even_on_a_primary() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut ro = connection(2, 100, 65_536);
    ro.read_only = true;
    let node = Setup::new(&url, db)
        .binding("ro", named(&url, "k2readonly"), ro)
        .start(dir.path())
        .await;
    let t = table("ro");
    post(
        &node,
        "a",
        "exec",
        &format!("CREATE TABLE {t} (id bigint PRIMARY KEY)"),
    )
    .await;
    let e = post(
        &node,
        "a",
        "exec?b=ro",
        &format!("INSERT INTO {t} VALUES (1)"),
    )
    .await;
    assert!(e.contains("NotAllowed") && e.contains("read-only"), "{e}");
    let e = post(
        &node,
        "a",
        "batch?b=ro",
        &format!("INSERT INTO {t} VALUES (2)"),
    )
    .await;
    assert!(e.contains("NotAllowed") && e.contains("read-only"), "{e}");
    // Refused before the connect: the binding opened no session.
    assert_eq!(
        post(
            &node,
            "a",
            "query",
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'k2readonly'",
        )
        .await,
        "Int64(0)"
    );
    for write in [
        format!("INSERT INTO {t} VALUES (3) RETURNING id"),
        format!("WITH w AS (INSERT INTO {t} VALUES (4) RETURNING id) SELECT * FROM w"),
    ] {
        let e = post(&node, "a", "query?b=ro", &write).await;
        assert!(e.contains("sqlstate: \"25006\""), "{write}: {e}");
    }
    assert_eq!(
        post(&node, "a", "query?b=ro", "SHOW transaction_read_only").await,
        "Text(\"on\")"
    );
    // A read works; nothing was written.
    assert_eq!(
        post(
            &node,
            "a",
            "query?b=ro",
            &format!("SELECT count(*) FROM {t}")
        )
        .await,
        "Int64(0)"
    );
    // The guest cannot turn it off for its call.
    let e = post(
        &node,
        "a",
        "query?b=ro",
        "SELECT set_config('transaction_read_only', 'off', true)",
    )
    .await;
    assert!(e.contains("error"), "{e}");
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

/// A TCP relay to one server that the test can cut: every connection
/// through it closed and the port refusing new ones, as a stopped server
/// looks to a client; and open again, on the same port.
struct Relay {
    addr: SocketAddr,
    to: SocketAddr,
    stop: Option<tokio::sync::watch::Sender<bool>>,
}

impl Relay {
    async fn open(to: SocketAddr, at: Option<SocketAddr>) -> Self {
        let listener = TcpListener::bind(at.unwrap_or_else(|| "127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            let mut accept_stop = stopped.clone();
            loop {
                tokio::select! {
                    _ = accept_stop.changed() => return,
                    accepted = listener.accept() => {
                        let Ok((mut client, _)) = accepted else { return };
                        let mut cut = stopped.clone();
                        tokio::spawn(async move {
                            let Ok(mut server) = TcpStream::connect(to).await else { return };
                            tokio::select! {
                                _ = cut.changed() => {}
                                _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                            }
                        });
                    }
                }
            }
        });
        Self {
            addr,
            to,
            stop: Some(stop),
        }
    }

    /// Every connection closed, the port refusing.
    fn cut(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(true);
        }
    }

    /// Open again on the same port.
    async fn reopen(&mut self) {
        let again = Self::open(self.to, Some(self.addr)).await;
        self.stop = again.stop;
    }
}

/// What a write's answer says was done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Said {
    Done,
    /// Refused, by the node or the server: not done.
    NotDone,
    /// `unknown-outcome` or `timeout`: either.
    Unknown,
}

fn said(answer: &str) -> Said {
    if answer == "changed 1" {
        Said::Done
    } else if answer.contains("UnknownOutcome") || answer.contains("Timeout") {
        Said::Unknown
    } else if answer.contains("Unavailable") || answer.contains("sqlstate") {
        Said::NotDone
    } else {
        panic!("an answer outside the failure list: {answer}")
    }
}

/// Writes `t` rows from `first` up through the binding `main`, one at a
/// time, until `stop`: each id and what its answer said.
fn writer(
    node: std::sync::Arc<Node>,
    t: String,
    first: i64,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<Vec<(i64, Said)>> {
    tokio::spawn(async move {
        let mut out = Vec::new();
        let mut id = first;
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let answer = post(
                &node,
                "w",
                "exec",
                &format!("INSERT INTO {t} VALUES ({id})"),
            )
            .await;
            out.push((id, said(&answer)));
            id += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        out
    })
}

/// Waits until `cond` holds, for at most `secs`.
async fn within(secs: u64, what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let until = std::time::Instant::now() + Duration::from_secs(secs);
    while std::time::Instant::now() < until {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("{what}: not within {secs} s");
}

/// Every write that said done is on the old primary or the new one; every
/// one that said not done is on neither.
async fn no_call_reported_done_that_was_not(node: &Node, t: &str, writes: &[(i64, Said)]) {
    for (id, said) in writes {
        let there = has_row(node, "p", t, *id).await || has_row(node, "s", t, *id).await;
        match said {
            Said::Done => assert!(there, "{id} was reported done and is on neither server"),
            Said::NotDone => assert!(!there, "{id} was reported not done and is there"),
            Said::Unknown => {}
        }
    }
}

/// A primary stopped and its standby promoted under calls (ADR 0032,
/// amendment of 2026-12-12): a binding listing both reaches the standby
/// only once it takes writes, answers again without a restart, and no
/// call is reported done that was not. A call cut by the stop answers
/// `unknown-outcome`; one with no host to take it, `unavailable`, with
/// nothing sent. Then the new primary turns read-only
/// (`default_transaction_read_only` and a reload) and the old one comes
/// back: the binding's sessions on the first are closed and its writes go
/// to the second. A `read-only` binding over both prefers the standby.
///
/// The primary is "stopped" by cutting a relay in front of it: to the node
/// it is a stopped server, while the test still reads it to check where
/// each write landed (the standby replicates asynchronously, so a write
/// the primary acknowledged may be missing from the promoted standby:
/// that is the database's to say, not the node's).
#[tokio::test(flavor = "multi_thread")]
async fn a_failover_under_calls_is_followed_without_a_restart() {
    let Some((primary_url, primary)) = database_at("WASMKEEP_TEST_POSTGRES_PRIMARY_URL") else {
        eprintln!("WASMKEEP_TEST_POSTGRES_PRIMARY_URL is not set: skipped");
        return;
    };
    let Some((standby_url, standby)) = database_at("WASMKEEP_TEST_POSTGRES_STANDBY_URL") else {
        eprintln!("WASMKEEP_TEST_POSTGRES_STANDBY_URL is not set: skipped");
        return;
    };
    let mut relay = Relay::open(primary, None).await;
    // `main` and `reader` list the relayed primary and the standby, by the
    // URL's grammar; `p` and `s` reach each server alone.
    let both = |url: &str, first: SocketAddr| {
        url.replacen(&format!("@{primary}/"), &format!("@{first},{standby}/"), 1)
    };
    let main_url = both(&primary_url, relay.addr);
    let reader_url = both(&primary_url, primary);
    assert_ne!(main_url, primary_url);
    let mut reader = connection(2, 100, 65_536);
    reader.read_only = true;
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&main_url, primary)
        .binding("reader", reader_url, reader)
        .binding("p", primary_url.clone(), connection(1, 1000, 65_536))
        .binding("s", standby_url, connection(1, 1000, 65_536));
    setup
        .connections
        .insert("main".into(), connection(4, 100, 65_536));
    setup.allow = vec![
        relay.addr.to_string().parse().unwrap(),
        primary.to_string().parse().unwrap(),
        standby.to_string().parse().unwrap(),
    ];
    let node = std::sync::Arc::new(setup.start(dir.path()).await);
    let t = table("failover");
    assert_eq!(
        post(
            &node,
            "a",
            "exec?b=p",
            &format!("CREATE TABLE {t} (id bigint PRIMARY KEY)"),
        )
        .await,
        "changed 0"
    );
    within(30, "the table replicated", async || {
        post(
            &node,
            "a",
            "query?b=s",
            &format!("SELECT to_regclass('{t}') IS NOT NULL"),
        )
        .await
            == "Boolean(true)"
    })
    .await;

    // Before: `main` writes on the primary, `reader` reads on the standby.
    assert_eq!(
        post(&node, "a", "query", "SELECT pg_is_in_recovery()").await,
        "Boolean(false)"
    );
    assert_eq!(
        post(&node, "a", "query?b=reader", "SELECT pg_is_in_recovery()").await,
        "Boolean(true)"
    );
    let e = post(
        &node,
        "a",
        "exec?b=reader",
        &format!("INSERT INTO {t} VALUES (-1)"),
    )
    .await;
    assert!(e.contains("NotAllowed"), "{e}");

    // Writes under way; a long one in flight when the primary stops.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writes = writer(node.clone(), t.clone(), 1, stop.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let long = {
        let (node, t) = (node.clone(), t.clone());
        tokio::spawn(async move {
            post(
                &node,
                "long",
                "exec?ms=20000",
                &format!("INSERT INTO {t} SELECT 1000000 FROM pg_sleep(3)"),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(700)).await;
    relay.cut();
    let cut = long.await.unwrap();
    assert!(cut.contains("UnknownOutcome"), "a call in flight: {cut}");

    // No host takes writes: `unavailable`, and nothing sent.
    let none = post(
        &node,
        "u",
        "exec",
        &format!("INSERT INTO {t} VALUES (2000000)"),
    )
    .await;
    assert!(none.contains("Unavailable"), "no primary: {none}");
    // A second without a primary, for the writer's calls to meet it too.
    tokio::time::sleep(Duration::from_secs(1)).await;

    // The standby promoted: the binding answers again, without a restart.
    assert_eq!(
        post(&node, "a", "query?b=s", "SELECT pg_promote()").await,
        "Boolean(true)"
    );
    within(40, "a write after the promotion", async || {
        post(&node, "a", "query", "SELECT pg_is_in_recovery()").await == "Boolean(false)"
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let first = writes.await.unwrap();
    let last_done = first
        .iter()
        .rev()
        .find(|(_, s)| *s == Said::Done)
        .map(|(id, _)| *id)
        .unwrap();
    assert!(
        has_row(&node, "s", &t, last_done).await,
        "the last write is on the new primary"
    );
    assert!(
        first.iter().any(|(_, s)| *s == Said::NotDone),
        "some writes found no primary: {first:?}"
    );
    assert!(!has_row(&node, "p", &t, 2_000_000).await);
    assert!(!has_row(&node, "s", &t, 2_000_000).await);
    no_call_reported_done_that_was_not(&node, &t, &first).await;

    // The new primary turns read-only, the old one is back: the sessions
    // on the first are closed (a write refused with 25006, or the status
    // it reports after the reload) and the writes go to the second.
    post(
        &node,
        "a",
        "exec?b=s",
        "ALTER SYSTEM SET default_transaction_read_only = on",
    )
    .await;
    assert_eq!(
        post(&node, "a", "query?b=s", "SELECT pg_reload_conf()").await,
        "Boolean(true)"
    );
    relay.reopen().await;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writes = writer(node.clone(), t.clone(), 3_000_000, stop.clone());
    within(40, "a write on the old primary again", async || {
        post(
            &node,
            "a",
            "query?b=p",
            &format!("SELECT count(*) FROM {t} WHERE id >= 3000000"),
        )
        .await
            != "Int64(0)"
    })
    .await;
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let second = writes.await.unwrap();
    no_call_reported_done_that_was_not(&node, &t, &second).await;
    let (_, last) = second.last().copied().unwrap();
    assert_eq!(last, Said::Done, "{second:?}");
    relay.cut();
}

// Transactions across calls (ADR 0032, section 6), against a real
// PostgreSQL (and, with WASMKEEP_TEST_POSTGRES_POOLER, through PgBouncer in
// transaction mode: a transaction keeps its one server session there).

/// A `/tx` script's answer, one line per step.
async fn tx(node: &Node, actor: &str, query: &str, steps: &[&str]) -> Vec<String> {
    let route = if query.is_empty() {
        "tx".to_owned()
    } else {
        format!("tx?{query}")
    };
    post(node, actor, &route, &steps.join("\n"))
        .await
        .lines()
        .map(str::to_owned)
        .collect()
}

/// Rows of `t` with `id`, as the binding `admin` (outside any transaction)
/// sees them.
async fn count(node: &Node, t: &str, id: i64) -> String {
    post(
        node,
        "counter",
        "query?b=admin",
        &format!("SELECT count(*) FROM {t} WHERE id = {id}"),
    )
    .await
}

/// A node with `main` (pool `pool`, transactions `short` long if set)
/// and `admin` (pool 2), and a table of its own.
async fn tx_node(
    url: &str,
    db: SocketAddr,
    dir: &Path,
    short: Option<u32>,
    pool: u32,
) -> (Node, String) {
    let mut main = connection(pool, 100, 65_536);
    main.transaction_timeout_ms = short;
    let mut setup =
        Setup::new(url, db).binding("admin", url.to_owned(), connection(2, 100, 65_536));
    setup.connections.insert("main".into(), main);
    let node = setup.start(dir).await;
    let t = table("tx");
    post(
        &node,
        "a",
        "exec?b=admin",
        &format!("CREATE TABLE {t} (id bigint PRIMARY KEY)"),
    )
    .await;
    (node, t)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_commits_visibly_and_rolls_back_invisibly() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let (node, t) = tx_node(&url, db, dir.path(), None, 2).await;
    let answers = tx(
        &node,
        "a",
        "p=admin",
        &[
            "begin",
            &format!("exec INSERT INTO {t} VALUES (1)"),
            &format!("query SELECT count(*) FROM {t} WHERE id = 1"),
            // Another session does not see it before the commit.
            &format!(
                "plain INSERT INTO {t} SELECT 100 WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE id = 1)"
            ),
            "commit",
            // Ended: refused, nothing sent.
            &format!("exec INSERT INTO {t} VALUES (2)"),
        ],
    )
    .await;
    assert_eq!(
        answers[..5],
        ["begun", "changed 1", "Int64(1)", "changed 1", "committed"]
    );
    assert!(
        answers[5].contains("NotAllowed") && answers[5].contains("committed"),
        "{answers:?}"
    );
    assert_eq!(count(&node, &t, 1).await, "Int64(1)");
    assert_eq!(count(&node, &t, 2).await, "Int64(0)");
    let answers = tx(
        &node,
        "a",
        "",
        &[
            "begin",
            &format!("exec INSERT INTO {t} VALUES (3)"),
            "rollback",
        ],
    )
    .await;
    assert_eq!(answers, ["begun", "changed 1", "rolled back"]);
    assert_eq!(count(&node, &t, 3).await, "Int64(0)");
    // A SQL error aborts it: the commit keeps nothing, and says so.
    let answers = tx(
        &node,
        "a",
        "",
        &[
            "begin",
            &format!("exec INSERT INTO {t} VALUES (4)"),
            &format!("exec INSERT INTO {t} VALUES (1)"),
            "commit",
        ],
    )
    .await;
    assert!(answers[2].contains("23505"), "{answers:?}");
    assert!(answers[3].contains("25P02"), "{answers:?}");
    assert_eq!(count(&node, &t, 4).await, "Int64(0)");
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

/// Connections `main` opened, as this process's metrics count them.
fn main_connects() -> u64 {
    wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default())
        .lines()
        .filter(|l| {
            l.starts_with("wasmkeep_connect_connects_total{")
                && l.contains("binding=\"main\"")
                && l.contains("outcome=\"ok\"")
        })
        .filter_map(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}

/// #631: a `COMMIT` refused by a deferred constraint keeps nothing and
/// says so (`23503`). Through a pooler in transaction mode the connection
/// is then closed, not reused (no reset there); directly it is reset and
/// reused. Either way the next transaction runs clean.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_refused_by_a_deferred_constraint_keeps_nothing() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let (node, t) = tx_node(&url, db, dir.path(), None, 1).await;
    let parent = format!("{t}_p");
    let child = format!("{t}_c");
    for ddl in [
        format!("CREATE TABLE {parent} (id bigint PRIMARY KEY)"),
        format!(
            "CREATE TABLE {child} (id bigint PRIMARY KEY, p bigint REFERENCES {parent} (id) \
             DEFERRABLE INITIALLY DEFERRED)"
        ),
    ] {
        assert_eq!(post(&node, "a", "exec?b=admin", &ddl).await, "changed 0");
    }
    let answers = tx(
        &node,
        "a",
        "",
        &[
            "begin",
            &format!("exec INSERT INTO {child} VALUES (1, 42)"),
            "commit",
        ],
    )
    .await;
    assert_eq!(answers[..2], ["begun", "changed 1"], "{answers:?}");
    assert!(answers[2].contains("23503"), "{answers:?}");
    let opened = main_connects();
    assert_eq!(opened, 1, "one connection so far");
    let kept = post(
        &node,
        "counter",
        "query?b=admin",
        &format!("SELECT count(*) FROM {child}"),
    )
    .await;
    assert_eq!(kept, "Int64(0)");
    // The next transaction, on the binding's one connection.
    let answers = tx(
        &node,
        "a",
        "",
        &[
            "begin",
            &format!("exec INSERT INTO {parent} VALUES (42)"),
            &format!("exec INSERT INTO {child} VALUES (1, 42)"),
            "commit",
        ],
    )
    .await;
    assert_eq!(
        answers,
        ["begun", "changed 1", "changed 1", "committed"],
        "{answers:?}"
    );
    assert_eq!(
        main_connects(),
        if pooler() { 2 } else { 1 },
        "closed after the refused COMMIT through a pooler, reused directly"
    );
    for drop in [&child, &parent] {
        post(&node, "a", "exec?b=admin", &format!("DROP TABLE {drop}")).await;
    }
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_transaction_or_one_its_event_left_open_is_rolled_back() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let (node, t) = tx_node(&url, db, dir.path(), None, 2).await;
    let dropped = tx(
        &node,
        "a",
        "",
        &["begin", &format!("exec INSERT INTO {t} VALUES (1)"), "drop"],
    )
    .await;
    assert_eq!(dropped, ["begun", "changed 1", "dropped"]);
    assert_eq!(count(&node, &t, 1).await, "Int64(0)");
    // Left open, kept in a global: rolled back when the event ends, and
    // refused in the next event.
    let kept = tx(
        &node,
        "b",
        "",
        &["begin", &format!("exec INSERT INTO {t} VALUES (2)"), "keep"],
    )
    .await;
    assert_eq!(kept, ["begun", "changed 1", "kept"]);
    eventually("rolled back at the event's end", async || {
        count(&node, &t, 2).await == "Int64(0)"
    })
    .await;
    let later = tx(
        &node,
        "b",
        "",
        &[&format!("kept INSERT INTO {t} VALUES (3)")],
    )
    .await;
    assert!(
        later[0].contains("NotAllowed") && later[0].contains("event ended"),
        "{later:?}"
    );
    assert_eq!(count(&node, &t, 3).await, "Int64(0)");
    // The pool is whole: two transactions one after the other, each on
    // the binding's one lendable connection.
    for id in [10, 11] {
        let ok = tx(
            &node,
            "c",
            "",
            &[
                "begin",
                &format!("exec INSERT INTO {t} VALUES ({id})"),
                "commit",
            ],
        )
        .await;
        assert_eq!(ok, ["begun", "changed 1", "committed"]);
    }
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trap_rolls_back_and_frees_the_connection() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let (node, t) = tx_node(&url, db, dir.path(), None, 2).await;
    let trapped = post(
        &node,
        "a",
        "tx",
        &format!("begin\nexec INSERT INTO {t} VALUES (1)\ntrap"),
    )
    .await;
    assert!(!trapped.contains("committed"), "{trapped}");
    eventually("rolled back after the trap", async || {
        count(&node, &t, 1).await == "Int64(0)"
    })
    .await;
    let again = tx(
        &node,
        "a",
        "",
        &[
            "begin",
            &format!("exec INSERT INTO {t} VALUES (2)"),
            "commit",
        ],
    )
    .await;
    assert_eq!(again, ["begun", "changed 1", "committed"]);
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn past_its_timeout_a_transaction_is_rolled_back_and_answers_timeout() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let (node, t) = tx_node(&url, db, dir.path(), Some(1_000), 2).await;
    let answers = tx(
        &node,
        "a",
        "p=admin",
        &[
            "begin",
            &format!("exec INSERT INTO {t} VALUES (1)"),
            "sleep 1500",
            &format!("exec INSERT INTO {t} VALUES (2)"),
            "commit",
        ],
    )
    .await;
    assert_eq!(answers[..3], ["begun", "changed 1", "slept"]);
    assert!(answers[3].contains("Timeout"), "{answers:?}");
    assert!(answers[4].contains("Timeout"), "{answers:?}");
    assert_eq!(count(&node, &t, 1).await, "Int64(0)");
    assert_eq!(count(&node, &t, 2).await, "Int64(0)");
    // A statement running at the deadline is cut there.
    let answers = tx(
        &node,
        "a",
        "",
        &["begin", "query SELECT pg_sleep(5) /* k2txsleep */"],
    )
    .await;
    assert!(answers[1].contains("Timeout"), "{answers:?}");
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_events_never_share_a_transaction() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // A pool of 3: two transactions at once, one connection left.
    let (node, t) = tx_node(&url, db, dir.path(), None, 3).await;
    let wide = std::sync::Arc::new(node);
    let first = {
        let (wide, t) = (wide.clone(), t.clone());
        tokio::spawn(async move {
            tx(
                &wide,
                "a",
                "",
                &[
                    "begin",
                    "query SELECT txid_current()",
                    &format!("exec INSERT INTO {t} VALUES (1)"),
                    "sleep 1000",
                    &format!("query SELECT count(*) FROM {t} WHERE id = 1"),
                    "commit",
                ],
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let second = tx(
        &wide,
        "b",
        "",
        &[
            "begin",
            "query SELECT txid_current()",
            &format!("query SELECT count(*) FROM {t} WHERE id = 1"),
            "commit",
        ],
    )
    .await;
    let first = first.await.unwrap();
    assert_eq!(first[4], "Int64(1)", "its own write: {first:?}");
    assert_eq!(second[2], "Int64(0)", "not the other's: {second:?}");
    assert_ne!(first[1], second[1], "two transactions");
    assert_eq!(first[5], "committed");
    assert_eq!(count(&wide, &t, 1).await, "Int64(1)");
    post(&wide, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn begin_is_refused_on_a_read_only_binding_and_plain_calls_on_its_binding() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut ro = connection(2, 100, 65_536);
    ro.read_only = true;
    let node = Setup::new(&url, db)
        .binding("ro", named(&url, "k2txro"), ro)
        .binding(
            "admin",
            named(&url, "k2txadmin"),
            connection(1, 100, 65_536),
        )
        .start(dir.path())
        .await;
    let refused = tx(&node, "a", "b=ro", &["begin"]).await;
    assert!(
        refused[0].contains("NotAllowed") && refused[0].contains("read-only"),
        "{refused:?}"
    );
    if !pooler() {
        // Nothing was opened for it.
        assert_eq!(
            post(
                &node,
                "q",
                "query?b=admin",
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'k2txro'",
            )
            .await,
            "Int64(0)"
        );
    }
    // A plain call on the binding the event holds a transaction on is
    // refused; on another binding it runs.
    let answers = tx(&node, "a", "p=main", &["begin", "plain SELECT 1", "commit"]).await;
    assert_eq!(answers[0], "begun");
    assert!(
        answers[1].contains("NotAllowed") && answers[1].contains("holds a transaction"),
        "{answers:?}"
    );
    assert_eq!(answers[2], "committed");
    let answers = tx(
        &node,
        "a",
        "p=admin",
        &["begin", "plain SELECT 1", "commit"],
    )
    .await;
    assert_eq!(answers, ["begun", "changed 1", "committed"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_killed_inside_a_transaction_is_an_unknown_outcome_that_kept_nothing() {
    let (url, db) = database_or_skip!();
    not_through_a_pooler!(
        "the pooler answers for the server session it lost: there is no client session to end"
    );
    let dir = tempfile::tempdir().unwrap();
    let (node, t) = tx_node(&url, db, dir.path(), None, 2).await;
    // The transaction's session is ended from outside, mid-way.
    let answers = post(
        &node,
        "a",
        "tx?p=admin",
        &format!(
            "begin\nexec INSERT INTO {t} VALUES (2)\nplain SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE backend_xid IS NOT NULL AND query LIKE '%INSERT INTO {t} VALUES (2)%' AND pid <> pg_backend_pid()\nsleep 200\nexec INSERT INTO {t} VALUES (3)\ncommit"
        ),
    )
    .await;
    let lines: Vec<&str> = answers.lines().collect();
    assert_eq!(lines[..2], ["begun", "changed 1"], "{answers}");
    assert!(lines[4].contains("UnknownOutcome"), "{answers}");
    assert!(lines[5].contains("NotAllowed"), "{answers}");
    assert_eq!(count(&node, &t, 2).await, "Int64(0)");
    assert_eq!(count(&node, &t, 3).await, "Int64(0)");
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

/// A TCP relay to `to` that passes everything, but closes both sides once
/// a client message carrying `COMMIT` has reached the server, before the
/// server's answer: the commit happens, its answer is lost.
async fn commit_cutter(to: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(to).await else {
                    return;
                };
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let (cut, mut cutting) = tokio::sync::watch::channel(false);
                let up = async move {
                    let mut buf = vec![0u8; 65_536];
                    loop {
                        let Ok(n) = cr.read(&mut buf).await else {
                            return;
                        };
                        if n == 0 || sw.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                        if buf[..n].windows(6).any(|w| w == b"COMMIT") {
                            let _ = cut.send(true);
                            // The server has it: let it commit, then close.
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            return;
                        }
                    }
                };
                let down = async move {
                    let mut buf = vec![0u8; 65_536];
                    loop {
                        // The cut first: once COMMIT has gone, no byte of
                        // its answer is passed on, however it races.
                        tokio::select! {
                            biased;
                            _ = cutting.changed() => return,
                            r = sr.read(&mut buf) => {
                                let Ok(n) = r else { return };
                                if n == 0 || cw.write_all(&buf[..n]).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                };
                tokio::join!(up, down);
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_whose_answer_is_lost_is_an_unknown_outcome() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let cutter = commit_cutter(db).await;
    let cut_url = url.replacen(&format!("@{db}/"), &format!("@{cutter}/"), 1);
    assert_ne!(cut_url, url);
    let mut setup = Setup::new(&url, db)
        .binding("admin", url.clone(), connection(2, 100, 65_536))
        .binding("cut", cut_url, connection(2, 100, 65_536));
    setup.allow.push(cutter.to_string().parse().unwrap());
    let node = setup.start(dir.path()).await;
    let t = table("txcut");
    post(
        &node,
        "a",
        "exec?b=admin",
        &format!("CREATE TABLE {t} (id bigint PRIMARY KEY)"),
    )
    .await;
    let answers = tx(
        &node,
        "a",
        "b=cut",
        &[
            "begin",
            &format!("exec INSERT INTO {t} VALUES (1)"),
            "commit",
        ],
    )
    .await;
    assert_eq!(answers[..2], ["begun", "changed 1"]);
    assert!(
        answers[2].contains("UnknownOutcome") && answers[2].contains("may have been kept"),
        "{answers:?}"
    );
    // It was kept: the server had the COMMIT.
    eventually("the commit is visible", async || {
        count(&node, &t, 1).await == "Int64(1)"
    })
    .await;
    post(&node, "a", "exec?b=admin", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_stay_within_the_pool_and_leave_it_a_connection() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // A name of this run's own: a pooler's idle server sessions keep the
    // name of an earlier run, which would count here (whatever the order
    // the suites run in).
    let pool_name = format!(
        "k2txpool{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let node = Setup::new(&url, db)
        .binding("busy", named(&url, &pool_name), connection(3, 100, 65_536))
        .binding(
            "admin",
            named(&url, "k2txadmin2"),
            connection(1, 100, 65_536),
        )
        .start(dir.path())
        .await;
    let node = std::sync::Arc::new(node);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let most = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let sampler = {
        let (node, stop, most) = (node.clone(), stop.clone(), most.clone());
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                let n = post(
                    &node,
                    "sampler",
                    "query?b=admin",
                    &format!("SELECT count(*) FROM pg_stat_activity WHERE application_name = '{pool_name}'"),
                )
                .await;
                if let Some(n) = n
                    .strip_prefix("Int64(")
                    .and_then(|s| s.strip_suffix(')'))
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    most.fetch_max(n, std::sync::atomic::Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    // Six events at once, each holding a transaction for 400 ms: a pool of
    // 3 lends at most 2 at a time; the others wait their second and are
    // refused, `pool busy`.
    let held: Vec<_> = (0..6)
        .map(|i| {
            let node = node.clone();
            tokio::spawn(async move {
                tx(
                    &node,
                    &format!("w{i}"),
                    "b=busy",
                    &["begin", "query SELECT 1", "sleep 400", "commit"],
                )
                .await
            })
        })
        .collect();
    // Meanwhile a call outside transactions still gets the third.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        post(&node, "plain", "query?b=busy", "SELECT 1").await,
        "Int32(1)"
    );
    let mut answers = Vec::new();
    for h in held {
        answers.push(h.await.unwrap());
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    sampler.await.unwrap();
    let done = answers
        .iter()
        .filter(|a| a.last().is_some_and(|l| l == "committed"))
        .count();
    assert!(done >= 2, "{answers:?}");
    assert!(
        answers
            .iter()
            .all(|a| a.last().is_some_and(|l| l == "committed") || a[0].contains("pool busy")),
        "{answers:?}"
    );
    if !pooler() {
        let most = most.load(std::sync::atomic::Ordering::SeqCst);
        assert!((1..=3).contains(&most), "{most} sessions at once");
    }
}
