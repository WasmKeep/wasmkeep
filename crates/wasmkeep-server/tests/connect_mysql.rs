//! The MySQL connector (ADR 0032) against a real MySQL or MariaDB: an
//! actor reads and writes through a binding, and the pool, the policy and
//! the failure list hold.
//!
//! Gated on `WASMKEEP_TEST_MYSQL_URL` (a root of a scratch database;
//! `scripts/connect-suites.sh` starts a MySQL 8.4 in a container, and runs
//! this suite a second time against a MariaDB): each test passes without
//! doing anything when it is not set. The server is reached over plain TCP
//! on the loopback, so the URL gets `ssl-mode=DISABLED` and the node
//! `--allow-connection` for its address. Over plain TCP a
//! `caching_sha2_password` user logs in only through the server's cache,
//! which the script fills with one login over TLS.
//!
//! The failover test is gated on `WASMKEEP_TEST_MYSQL_FIRST_URL` and
//! `WASMKEEP_TEST_MYSQL_SECOND_URL`: two servers of the test's own (it
//! turns them read-only and back), which the script starts.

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

/// The test server's URL with `ssl-mode=DISABLED`, and its address; `None`
/// when the suite is not configured.
fn database() -> Option<(String, SocketAddr)> {
    database_at("WASMKEEP_TEST_MYSQL_URL")
}

/// The URL the variable `var` holds, as [`database`] reads it.
fn database_at(var: &str) -> Option<(String, SocketAddr)> {
    let url = std::env::var(var).ok().filter(|u| !u.is_empty())?;
    let url = if url.contains("ssl-mode=") {
        url
    } else if url.contains('?') {
        format!("{url}&ssl-mode=DISABLED")
    } else {
        format!("{url}?ssl-mode=DISABLED")
    };
    // The URL names the address the server answers on, not its host (a
    // host such as `localhost` can resolve to an address it does not
    // listen on), and the connection is allowed to this one address alone.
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

/// `url` naming the database `db` instead of its own.
fn on_database(url: &str, db: &str) -> String {
    let (head, tail) = url.rsplit_once('/').unwrap();
    let query = tail
        .split_once('?')
        .map_or(String::new(), |(_, q)| format!("?{q}"));
    format!("{head}/{db}{query}")
}

fn connection(pool: u32, max_rows: u64, max_bytes: u64) -> Connection {
    Connection {
        kind: "mysql".into(),
        pool,
        max_rows,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes,
        classes: BTreeSet::from(["my".to_owned()]),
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
        let wasm = guests::build_guest("tests/guests/mysql-actor", "mysql_actor");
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
            ActorService::new(runtime, config, vec![("my".into(), component, wasm)]).unwrap();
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

/// POSTs `body` to `/actor/my/NAME/ROUTE`; the answer's body.
async fn post(node: &Node, actor: &str, route: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(node.addr).await.unwrap();
    let req = format!(
        "POST /actor/my/{actor}/{route} HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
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
    for _ in 0..150 {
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
                eprintln!("WASMKEEP_TEST_MYSQL_URL is not set: skipped");
                return;
            }
        }
    };
}

/// A name of this test's own (a table, a database), so tests sharing the
/// server do not meet.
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

/// The command (`WASMKEEP_TEST_MYSQL_FIRST_ADMIN`) that runs SQL as an
/// administrator of the failover test's first server.
const FIRST_ADMIN: &str = "WASMKEEP_TEST_MYSQL_FIRST_ADMIN";

/// Runs `sql` through the shell command the variable `var` names (the
/// server's own client, as `scripts/connect-suites.sh` gives it: `docker
/// exec -i ... mysql ...`), on its standard input: what a guest may not
/// send (`KILL`, `SET GLOBAL`). Its output, or `None` when `var` is unset;
/// a failed command panics.
fn admin(var: &str, sql: &str) -> Option<String> {
    use std::io::Write as _;
    let command = std::env::var(var).ok().filter(|c| !c.is_empty())?;
    let mut child = std::process::Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(format!("{sql};\n").as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{var}: {sql}");
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// How many statements whose text holds `marker` the server runs now,
/// asked through the binding `b`.
async fn running(node: &Node, b: &str, marker: &str) -> String {
    post(
        node,
        "q",
        &format!("query?b={b}"),
        &format!(
            "SELECT COUNT(*) FROM information_schema.processlist WHERE info LIKE '%{marker}%' \
             AND info NOT LIKE '%processlist%'"
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn every_value_type_travels_both_ways() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    let row = post(&node, "a", "echo", "").await;
    for want in [
        "Int64(-9000000000)",
        "Uint64(18446744073709551615)",
        "Float64(-2.25)",
        "Decimal(\"-12.50\")",
        "Text(\"héllo\")",
        "Bytes([0, 1, 254, 255])",
        "Date(\"2026-11-14\")",
        "Time(\"-838:59:59\")",
        "Datetime(\"2026-11-14T13:05:00.123456\")",
        "Null",
    ] {
        assert!(row.contains(want), "{want} not in {row}");
    }
    // A FLOAT parameter selected back: MySQL widens it to a DOUBLE,
    // MariaDB keeps it (a FLOAT column is a `float32` in both, below).
    assert!(
        row.contains("Float64(1.5)") || row.contains("Float32(1.5)"),
        "{row}"
    );
    // JSON: MySQL answers its own type, MariaDB a text column.
    assert!(
        row.contains("Json(\"{\\\"a\\\": [1, 2]}\")")
            || row.contains("Text(\"{\\\"a\\\": [1, 2]}\")"),
        "{row}"
    );
    // From a table: every column type, and NULL in each.
    let t = table("types");
    let made = post(
        &node,
        "a",
        "exec",
        &format!(
            "CREATE TABLE {t} (a TINYINT, b SMALLINT UNSIGNED, c MEDIUMINT, d INT, \
             e BIGINT UNSIGNED, f YEAR, g BIT(8), h ENUM('x','y'), i BLOB, j TEXT, \
             k TIMESTAMP(3) NULL, l DOUBLE, m DECIMAL(5,1), n FLOAT)"
        ),
    )
    .await;
    assert!(made.starts_with("changed 0"), "{made}");
    post(
        &node,
        "a",
        "exec",
        &format!(
            "INSERT INTO {t} VALUES (-128, 65535, -8388608, 2147483647, 18446744073709551615, \
             2026, b'10100101', 'y', x'00ff', 'ü', '2026-11-14 13:05:00.250', 0.5, -9.5, 1.5), \
             (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
        ),
    )
    .await;
    let rows = post(&node, "a", "query", &format!("SELECT * FROM {t}")).await;
    let (first, second) = rows.split_once('\n').unwrap();
    assert_eq!(
        first,
        "Int64(-128) | Uint64(65535) | Int64(-8388608) | Int64(2147483647) | \
         Uint64(18446744073709551615) | Uint64(2026) | Bytes([165]) | Text(\"y\") | \
         Bytes([0, 255]) | Text(\"ü\") | Datetime(\"2026-11-14T13:05:00.25\") | Float64(0.5) | \
         Decimal(\"-9.5\") | Float32(1.5)"
    );
    assert_eq!(second, ["Null"; 14].join(" | "));
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_errors_carry_their_number_and_sqlstate_and_a_batch_rolls_back_whole() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    let t = table("uniq");
    post(
        &node,
        "a",
        "exec",
        &format!(
            "CREATE TABLE {t} (id INT AUTO_INCREMENT PRIMARY KEY, v INT UNIQUE) ENGINE=InnoDB"
        ),
    )
    .await;
    assert_eq!(
        post(
            &node,
            "a",
            "exec",
            &format!("INSERT INTO {t} (v) VALUES (1)")
        )
        .await,
        "changed 1 id 1"
    );
    let dup = post(
        &node,
        "a",
        "exec",
        &format!("INSERT INTO {t} (v) VALUES (1)"),
    )
    .await;
    assert!(
        dup.contains("code: 1062") && dup.contains("sqlstate: \"23000\""),
        "{dup}"
    );
    // #608: the node's text, never the server's (which quotes the value).
    assert!(
        dup.contains("message: \"duplicate key (integrity constraint violation)")
            && !dup.contains("Duplicate entry"),
        "{dup}"
    );
    // An UPDATE that sets a row to its own value counts it, as PostgreSQL
    // does.
    assert_eq!(
        post(
            &node,
            "a",
            "exec",
            &format!("UPDATE {t} SET v = 1 WHERE v = 1")
        )
        .await,
        "changed 1 id -"
    );
    // The third statement fails: nothing of the batch is kept.
    let batch = post(
        &node,
        "a",
        "batch",
        &format!(
            "INSERT INTO {t} (v) VALUES (2)\n;;\nINSERT INTO {t} (v) VALUES (3)\n;;\nINSERT INTO {t} (v) VALUES (1)"
        ),
    )
    .await;
    assert!(
        batch.contains("1062") && batch.contains("statement: Some(2)"),
        "{batch}"
    );
    assert_eq!(
        post(&node, "a", "query", &format!("SELECT COUNT(*) FROM {t}")).await,
        "Int64(1)"
    );
    // A whole batch is kept, each outcome in order.
    let kept = post(
        &node,
        "a",
        "batch",
        &format!("INSERT INTO {t} (v) VALUES (4)\n;;\nROWS SELECT v FROM {t} ORDER BY v"),
    )
    .await;
    assert!(kept.starts_with("changed 1 id "), "{kept}");
    assert!(kept.ends_with("rows Int64(1) / Int64(4)"), "{kept}");
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_that_control_the_transaction_or_the_session_are_refused() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    for sql in [
        "BEGIN",
        "START TRANSACTION",
        "SET autocommit = 0",
        "SET NAMES latin1",
        "USE mysql",
        "LOCK TABLES t READ",
        "COMMIT",
        "/*!COMMIT*/",
        "SELECT 1; SELECT 2",
        "LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE t",
    ] {
        let e = post(&node, "a", "exec", sql).await;
        assert!(e.contains("NotAllowed"), "{sql}: {e}");
    }
    let e = post(&node, "a", "batch", "CREATE TABLE k2never (a INT)").await;
    assert!(e.contains("NotAllowed") && e.contains("in a batch"), "{e}");
}

/// A MariaDB whose sessions read a backslash as a character
/// (`NO_BACKSLASH_ESCAPES`): one statement at a time, as with any other
/// `sql_mode`, and a backslash is data.
#[tokio::test(flavor = "multi_thread")]
async fn one_statement_at_a_time_without_backslash_escapes() {
    const ADMIN: &str = "WASMKEEP_TEST_MYSQL_ADMIN";
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    let version = post(&node, "a", "query", "SELECT VERSION()").await;
    if !version.contains("MariaDB") {
        eprintln!("not a MariaDB: skipped");
        return;
    }
    // `init_connect` is not run for an administrator: only this test's
    // user gets the mode.
    let user = table("k2mode");
    let made = admin(
        ADMIN,
        &format!(
            "CREATE USER '{user}'@'%' IDENTIFIED BY 'k2pw'; \
             GRANT SELECT ON *.* TO '{user}'@'%'; \
             SET GLOBAL init_connect = \"SET sql_mode = IF(CURRENT_USER() LIKE 'k2mode%', \
             CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES'), @@sql_mode)\""
        ),
    );
    if made.is_none() {
        eprintln!("{ADMIN} is not set: skipped");
        return;
    }
    let (scheme, rest) = url.split_once("://").unwrap();
    let after = rest.rsplit_once('@').unwrap().1;
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&format!("{scheme}://{user}:k2pw@{after}"), db)
        .start(dir.path())
        .await;
    // The mode holds for a session's first call: a refused block opens
    // none, so the query after it has it, and its backslash is data.
    let mut blocks = Vec::new();
    for block in [
        r"IF 1 THEN DO '\'; DO 2; END IF -- '",
        r"IF 1 THEN SELECT '\'; COMMIT; SELECT '\'; END IF",
    ] {
        blocks.push(post(&node, "a", "exec", block).await);
        blocks.push(post(&node, "a", "batch", block).await);
    }
    let row = post(&node, "a", "query", r"SELECT @@sql_mode, '\'").await;
    admin(
        ADMIN,
        &format!("SET GLOBAL init_connect = ''; DROP USER '{user}'@'%'"),
    );
    assert!(
        blocks.iter().all(|b| b.contains("NotAllowed")),
        "{blocks:?}"
    );
    assert!(row.contains("NO_BACKSLASH_ESCAPES"), "{row}");
    assert!(row.ends_with(r#"Text("\\")"#), "{row}");
}

#[tokio::test(flavor = "multi_thread")]
async fn session_state_never_reaches_the_next_caller() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // One connection, so the next call is on the same session.
    let mut setup = Setup::new(&url, db).binding("admin", url.clone(), connection(1, 100, 65_536));
    setup
        .connections
        .insert("main".into(), connection(1, 100, 65_536));
    let node = setup.start(dir.path()).await;
    let id = post(&node, "a", "query", "SELECT CONNECTION_ID()").await;
    // A user variable, a named lock, a temporary table: what no check of
    // the text refuses.
    post(&node, "b", "query", "SELECT @k2var := 42").await;
    assert_eq!(
        post(&node, "c", "query", "SELECT GET_LOCK('k2lock', 0)").await,
        "Int64(1)"
    );
    post(&node, "d", "exec", "CREATE TEMPORARY TABLE k2temp (a INT)").await;
    assert_eq!(
        post(&node, "e", "query", "SELECT CONNECTION_ID()").await,
        id,
        "the same session"
    );
    assert_eq!(post(&node, "e", "query", "SELECT @k2var").await, "Null");
    assert_eq!(
        post(&node, "e", "query?b=admin", "SELECT IS_FREE_LOCK('k2lock')").await,
        "Int64(1)"
    );
    let gone = post(&node, "e", "query", "SELECT * FROM k2temp").await;
    assert!(gone.contains("code: 1146"), "{gone}");
    // The session's settings came back after the reset.
    assert_eq!(
        post(&node, "e", "query", "SELECT @@session.time_zone").await,
        "Text(\"+00:00\")"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn caps_stop_the_answer_while_it_is_read() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db)
        .binding("admin", url.clone(), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    // Past the row cap (100), and past the byte cap (64 KiB).
    let rows = post(
        &node,
        "a",
        "query",
        "WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 500) SELECT n FROM s",
    )
    .await;
    assert!(rows.contains("TooLarge"), "{rows}");
    let bytes = post(&node, "a", "query", "SELECT REPEAT('x', 200000)").await;
    assert!(bytes.contains("TooLarge"), "{bytes}");
    // An answer under both caps still comes whole after them.
    assert_eq!(post(&node, "a", "query", "SELECT 1").await, "Int64(1)");
    // The same row in a batch of one: never kept.
    let t = table("big");
    post(
        &node,
        "a",
        "exec",
        &format!("CREATE TABLE {t} (v LONGTEXT)"),
    )
    .await;
    let batched = post(
        &node,
        "a",
        "batch",
        &format!("INSERT INTO {t} VALUES (REPEAT('y', 200000))\n;;\nROWS SELECT v /* k2capbatch */ FROM {t}"),
    )
    .await;
    assert!(batched.contains("TooLarge"), "{batched}");
    eventually("the batch's statement is gone", async || {
        running(&node, "admin", "k2capbatch").await == "Int64(0)"
    })
    .await;
    assert_eq!(
        post(
            &node,
            "a",
            "query?b=admin",
            &format!("SELECT COUNT(*) FROM {t}")
        )
        .await,
        "Int64(0)",
        "the batch kept its row"
    );
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_kills_the_statement_and_the_slot_closes_after_it() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db)
        .binding("admin", url.clone(), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    // A connection idle first, so the timed statement is sent at once.
    assert_eq!(post(&node, "a", "query", "SELECT 1").await, "Int64(1)");
    let e = post(
        &node,
        "a",
        "query?ms=300",
        "SELECT SLEEP(20) /* k2timeout */",
    )
    .await;
    assert!(e.contains("Timeout"), "{e}");
    eventually("the timed-out statement is killed", async || {
        running(&node, "admin", "k2timeout").await == "Int64(0)"
    })
    .await;
    // The binding works on.
    assert_eq!(post(&node, "a", "query", "SELECT 2").await, "Int64(2)");
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_never_exceed_the_pool() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // The busy binding's sessions are the ones on a database of their own.
    let own = table("k2pool");
    let admin_dir = tempfile::tempdir().unwrap();
    let admin = Setup::new(&url, db).start(admin_dir.path()).await;
    post(&admin, "a", "exec", &format!("CREATE DATABASE {own}")).await;
    let node = Setup::new(&url, db)
        .binding("busy", on_database(&url, &own), connection(2, 100, 65_536))
        .binding("admin", url.clone(), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    let node = std::sync::Arc::new(node);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let most = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let sampler = {
        let (node, stop, most, own) = (node.clone(), stop.clone(), most.clone(), own.clone());
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                let n = post(
                    &node,
                    "sampler",
                    "query?b=admin",
                    &format!(
                        "SELECT COUNT(*) FROM information_schema.processlist WHERE db = '{own}'"
                    ),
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
                post(&node, &format!("w{i}"), "query?b=busy", "SELECT SLEEP(0.3)").await
            })
        })
        .collect();
    let mut answers = Vec::new();
    for call in calls {
        answers.push(call.await.unwrap());
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    sampler.await.unwrap();
    let slept = "Int64(0)";
    assert!(answers.iter().any(|a| a == slept), "{answers:?}");
    assert!(
        answers
            .iter()
            .all(|a| a == slept || a.contains("pool busy")),
        "{answers:?}"
    );
    let most = most.load(std::sync::atomic::Ordering::SeqCst);
    assert!((1..=2).contains(&most), "{most} sessions at once");
    post(&admin, "a", "exec", &format!("DROP DATABASE {own}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_apps_never_share_a_session() {
    let (url, db) = database_or_skip!();
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut a = Setup::new(&url, db);
    a.app = "one";
    let mut b = Setup::new(&url, db);
    b.app = "two";
    let (a, b) = (a.start(a_dir.path()).await, b.start(b_dir.path()).await);
    let id = "SELECT CONNECTION_ID()";
    let a1 = post(&a, "x", "query", id).await;
    let b1 = post(&b, "x", "query", id).await;
    let a2 = post(&a, "x", "query", id).await;
    let b2 = post(&b, "x", "query", id).await;
    assert_eq!(a1, a2, "app one reuses its session");
    assert_eq!(b1, b2, "app two reuses its session");
    assert_ne!(a1, b1, "same binding name, same URL: not the same session");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_address_needs_allow_connection_and_allow_outbound_never_opens_it() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // The server's range opened to outbound HTTP only.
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
    assert_eq!(post(&open, "a", "query", "SELECT 1").await, "Int64(1)");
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
    for secret in ["k2wrongpassword", password, database, user] {
        assert!(!e.contains(secret), "{secret} in {e}");
        assert!(!fine.contains(secret), "{secret} in {fine}");
        assert!(!metrics.contains(secret), "{secret} in the metrics");
        assert!(!format!("{:?}", node.service).contains(secret));
    }
    assert!(metrics.contains("outcome=\"auth\""), "the cause is counted");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_on_a_connection_the_server_closed_runs_once() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url, db);
    setup
        .connections
        .insert("main".into(), connection(1, 100, 65_536));
    let node = setup
        .binding("admin", url.clone(), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    let t = table("once");
    post(
        &node,
        "a",
        "exec",
        &format!("CREATE TABLE {t} (id INT AUTO_INCREMENT PRIMARY KEY, v INT)"),
    )
    .await;
    // The pooled session is ended by the server while idle (`KILL` is
    // refused to a guest: the test's own client sends it).
    let id = post(&node, "a", "query", "SELECT CONNECTION_ID()").await;
    let id = id
        .trim_start_matches("Uint64(")
        .trim_start_matches("Int64(")
        .trim_end_matches(')');
    if admin(
        "WASMKEEP_TEST_MYSQL_ADMIN",
        &format!("KILL CONNECTION {id}"),
    )
    .is_none()
    {
        eprintln!("WASMKEEP_TEST_MYSQL_ADMIN is not set: skipped");
        return;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let insert = post(
        &node,
        "a",
        "exec",
        &format!("INSERT INTO {t} (v) VALUES (1)"),
    )
    .await;
    assert_eq!(insert, "changed 1 id 1");
    assert_eq!(
        post(&node, "a", "query", &format!("SELECT COUNT(*) FROM {t}")).await,
        "Int64(1)"
    );
    post(&node, "a", "exec", &format!("DROP TABLE {t}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_stopped_inside_a_batch_leaves_nothing_of_it() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url, db).binding("admin", url.clone(), connection(1, 100, 65_536));
    setup.wall = Duration::from_secs(2);
    let node = setup.start(dir.path()).await;
    post(
        &node,
        "a",
        "exec",
        "CREATE TABLE IF NOT EXISTS keyed (k VARCHAR(64), half VARCHAR(16), PRIMARY KEY (k, half)) ENGINE=InnoDB",
    )
    .await;
    let key = table("cut");
    // The batch sleeps 5 s on the server between its two inserts; the
    // event's wall is 2 s, so the event is cut inside the batch.
    let cut = post(&node, "a", &format!("keyed?key={key}&ms=5000"), "").await;
    assert!(!cut.contains("changed"), "{cut}");
    eventually("the batch's statement is gone", async || {
        running(&node, "admin", "SLEEP(").await == "Int64(0)"
    })
    .await;
    // Neither half was kept.
    let count = format!("SELECT COUNT(*) FROM keyed WHERE k = '{key}'");
    assert_eq!(post(&node, "q", "query?b=admin", &count).await, "Int64(0)");
    // Run again in time, keyed: both halves, once.
    let again = post(&node, "b", &format!("keyed?key={key}&ms=10"), "").await;
    assert!(again.contains("changed 1"), "{again}");
    post(&node, "c", &format!("keyed?key={key}&ms=10"), "").await;
    assert_eq!(post(&node, "q", "query?b=admin", &count).await, "Int64(2)");
}

/// `read-only = true`: `exec` and `batch` are refused before anything is
/// sent (and before a connection is opened), and a write slipped into a
/// `query` is refused by the server, the session being read-only.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_binding_never_writes() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let own = table("k2ro");
    let mut ro = connection(2, 100, 65_536);
    ro.read_only = true;
    let node = Setup::new(&url, db)
        .binding("ro", on_database(&url, &own), ro)
        .start(dir.path())
        .await;
    post(&node, "a", "exec", &format!("CREATE DATABASE {own}")).await;
    let t = format!("{own}.t");
    post(
        &node,
        "a",
        "exec",
        &format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY)"),
    )
    .await;
    for (route, sql) in [
        ("exec?b=ro", format!("INSERT INTO {t} VALUES (1)")),
        ("batch?b=ro", format!("INSERT INTO {t} VALUES (2)")),
    ] {
        let e = post(&node, "a", route, &sql).await;
        assert!(e.contains("NotAllowed") && e.contains("read-only"), "{e}");
    }
    // Refused before the connect: the binding opened no session.
    assert_eq!(
        post(
            &node,
            "a",
            "query",
            &format!("SELECT COUNT(*) FROM information_schema.processlist WHERE db = '{own}'"),
        )
        .await,
        "Int64(0)"
    );
    let e = post(
        &node,
        "a",
        "query?b=ro",
        &format!("INSERT INTO {t} VALUES (3)"),
    )
    .await;
    assert!(e.contains("code: 1792"), "{e}");
    assert_eq!(
        post(
            &node,
            "a",
            "query?b=ro",
            &format!("SELECT COUNT(*) FROM {t}")
        )
        .await,
        "Int64(0)"
    );
    post(&node, "a", "exec", &format!("DROP DATABASE {own}")).await;
}

/// Two servers of the test's own, a MySQL listed first and a MariaDB
/// second: a binding listing both connects to the first, which takes
/// writes. When the first turns read-only under calls (`super_read_only`,
/// as a demoted primary), the write it refuses is answered as the
/// server's error (nothing was done), and the next goes to the second,
/// without a restart. A `read-only` binding over both prefers the server
/// that takes no writes.
#[tokio::test(flavor = "multi_thread")]
async fn the_binding_follows_the_server_that_takes_writes() {
    let (Some((first, first_at)), Some((second, second_at))) = (
        database_at("WASMKEEP_TEST_MYSQL_FIRST_URL"),
        database_at("WASMKEEP_TEST_MYSQL_SECOND_URL"),
    ) else {
        eprintln!("WASMKEEP_TEST_MYSQL_FIRST_URL and _SECOND_URL are not set: skipped");
        return;
    };
    if std::env::var(FIRST_ADMIN).is_err() {
        eprintln!("{FIRST_ADMIN} is not set: skipped");
        return;
    }
    let host = |url: &str| -> String {
        let after = url.split_once("://").unwrap().1.rsplit_once('@').unwrap().1;
        after.split('/').next().unwrap().to_owned()
    };
    // `user:password@first,second/db?...`
    let both = {
        let (head, rest) = first.split_once("://").unwrap();
        let (cred, after) = rest.rsplit_once('@').unwrap();
        let path = &after[host(&first).len()..];
        format!("{head}://{cred}@{},{}{path}", host(&first), host(&second))
    };
    let dir = tempfile::tempdir().unwrap();
    let mut ro = connection(2, 100, 65_536);
    ro.read_only = true;
    let mut setup = Setup::new(&both, first_at)
        .binding("one", first.clone(), connection(1, 100, 65_536))
        .binding("two", second.clone(), connection(1, 100, 65_536))
        .binding("reads", both.clone(), ro);
    setup.allow.push(second_at.to_string().parse().unwrap());
    let node = setup.start(dir.path()).await;
    let version =
        async |b: &str| post(&node, "q", &format!("query?b={b}"), "SELECT VERSION()").await;
    assert!(
        !version("one").await.contains("MariaDB"),
        "the first is a MySQL"
    );
    assert!(
        version("two").await.contains("MariaDB"),
        "the second is a MariaDB"
    );
    let t = table("k2fo");
    for b in ["one", "two"] {
        post(
            &node,
            "q",
            &format!("exec?b={b}"),
            &format!("CREATE TABLE {t} (id INT PRIMARY KEY)"),
        )
        .await;
    }
    // Both take writes: the first of the list.
    assert_eq!(
        post(&node, "w", "exec", &format!("INSERT INTO {t} VALUES (1)")).await,
        "changed 1 id -"
    );
    assert!(!version("main").await.contains("MariaDB"));
    // The first demoted under the binding's idle session.
    admin(FIRST_ADMIN, "SET GLOBAL super_read_only = 1").unwrap();
    let refused = post(&node, "w", "exec", &format!("INSERT INTO {t} VALUES (2)")).await;
    assert!(refused.contains("code: 1290"), "{refused}");
    let moved = post(&node, "w", "exec", &format!("INSERT INTO {t} VALUES (3)")).await;
    assert_eq!(moved, "changed 1 id -");
    assert!(
        version("main").await.contains("MariaDB"),
        "main is on the second now"
    );
    let count = format!("SELECT COUNT(*) FROM {t}");
    assert_eq!(post(&node, "q", "query?b=one", &count).await, "Int64(1)");
    assert_eq!(post(&node, "q", "query?b=two", &count).await, "Int64(1)");
    // A read-only binding prefers the server that takes no writes.
    assert!(
        !version("reads").await.contains("MariaDB"),
        "reads is on the first"
    );
    admin(
        FIRST_ADMIN,
        "SET GLOBAL super_read_only = 0; SET GLOBAL read_only = 0",
    )
    .unwrap();
    for b in ["one", "two"] {
        post(
            &node,
            "q",
            &format!("exec?b={b}"),
            &format!("DROP TABLE {t}"),
        )
        .await;
    }
}

/// Over plain TCP: a `caching_sha2_password` user the server's cache does
/// not hold yet (never logged in since it was made) is refused, the
/// password never sent; a `mysql_native_password` user logs in (MySQL; a
/// MariaDB's users are all native).
#[tokio::test(flavor = "multi_thread")]
async fn over_plain_tcp_only_the_cache_or_native_log_a_user_in() {
    let (url, db) = database_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, db).start(dir.path()).await;
    if post(&node, "a", "query", "SELECT VERSION()")
        .await
        .contains("MariaDB")
    {
        eprintln!("a MariaDB: no caching_sha2_password user to make: skipped");
        return;
    }
    let (fresh, native) = (table("k2fresh"), table("k2native"));
    let made = admin(
        "WASMKEEP_TEST_MYSQL_ADMIN",
        &format!(
            "CREATE USER '{fresh}'@'%' IDENTIFIED WITH caching_sha2_password BY 'k2pw'; \
             CREATE USER '{native}'@'%' IDENTIFIED WITH mysql_native_password BY 'k2pw'; \
             GRANT SELECT ON connect_test.* TO '{fresh}'@'%', '{native}'@'%'"
        ),
    );
    if made.is_none() {
        eprintln!("WASMKEEP_TEST_MYSQL_ADMIN is not set: skipped");
        return;
    }
    let as_user = |user: &str| {
        let (scheme, rest) = url.split_once("://").unwrap();
        let after = rest.rsplit_once('@').unwrap().1;
        format!("{scheme}://{user}:k2pw@{after}")
    };
    let dir = tempfile::tempdir().unwrap();
    let users = Setup::new(&as_user(&fresh), db)
        .binding("native", as_user(&native), connection(1, 100, 65_536))
        .start(dir.path())
        .await;
    let e = post(&users, "a", "query", "SELECT 1").await;
    assert!(
        e.contains("Unavailable(\"the connection could not be opened\")"),
        "{e}"
    );
    assert_eq!(
        post(&users, "a", "query?b=native", "SELECT 1").await,
        "Int64(1)"
    );
    admin(
        "WASMKEEP_TEST_MYSQL_ADMIN",
        &format!("DROP USER '{fresh}'@'%', '{native}'@'%'"),
    );
}
