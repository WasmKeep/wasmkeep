//! The PostgreSQL connector (ADR 0032) across a node's death: an actor's
//! event runs a keyed `batch`; its node is killed inside the batch (cut off
//! from the bucket, so its lease lapses and the event is stopped); the
//! request runs again on the next owner, and the keyed write lands once.
//!
//! What a kill inside a `batch` leaves: the whole batch or nothing of it.
//! The stopped event drops its call, which closes the connection before
//! `COMMIT` and sends the cancel, so the server rolls the transaction back;
//! a process that dies outright closes the socket the same way. Only a
//! `COMMIT` already sent can be kept, and then all of it: never a part.
//!
//! Gated on `WASMKEEP_TEST_POSTGRES_URL`, as `tests/connect_postgres.rs`.

use super::*;

use std::collections::{BTreeMap, BTreeSet};

/// The test database's URL with `sslmode=disable`, and its address. The
/// URL names that address, not its host: a host such as `localhost` can
/// resolve to an address the database does not listen on (`::1` first,
/// while it answers on 127.0.0.1 only), and the connection is allowed to
/// this one address alone.
fn database() -> Option<(String, SocketAddr)> {
    let url = std::env::var("WASMKEEP_TEST_POSTGRES_URL").ok()?;
    let url = if url.contains("sslmode=") {
        url
    } else if url.contains('?') {
        format!("{url}&sslmode=disable")
    } else {
        format!("{url}?sslmode=disable")
    };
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
        .find(|a| {
            std::net::TcpStream::connect_timeout(a, std::time::Duration::from_secs(2)).is_ok()
        })
        .unwrap_or(addrs[0]);
    Some((format!("{scheme}://{user}@{addr}{path}"), addr))
}

fn pg_actor_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/pg-actor", "pg_actor"))
}

/// The node's connections: `main` for the actor's batches, `admin` for
/// the test's own reads.
fn connections(config: &mut ActorConfig, url: &str, db: SocketAddr) {
    let binding = |pool| wasmkeep_server::apps::Connection {
        kind: "postgres".into(),
        pool,
        max_rows: 100,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes: 65_536,
        classes: BTreeSet::from(["pg".to_owned()]),
    };
    config.connections = BTreeMap::from([
        ("main".to_owned(), binding(2)),
        ("admin".to_owned(), binding(1)),
    ]);
    config.connection_urls = BTreeMap::from([
        ("main".to_owned(), url.to_owned()),
        (
            "admin".to_owned(),
            format!("{url}&application_name=k2clusteradmin"),
        ),
    ]);
    config.connect =
        wasmkeep_server::connect::ConnectPolicy::allowing(vec![db.to_string().parse().unwrap()]);
}

/// POSTs `body` to `path` on `addr`.
async fn post(addr: SocketAddr, path: &str, body: &str) -> Reply {
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    exchange(addr, &req).await
}

/// A scalar from `admin` through `node`, as the guest prints it.
async fn admin(node: &Node, sql: &str) -> String {
    let r = post(node.addr, "/actor/pg/admin-reader/query?b=admin", sql).await;
    r.body.trim().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_killed_inside_a_batch_leaves_it_whole_or_absent_and_the_rerun_lands_once() {
    let Some((url, db)) = database() else {
        eprintln!("WASMKEEP_TEST_POSTGRES_URL is not set: skipped");
        return;
    };
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut nodes = Vec::new();
    let mut flaky = Vec::new();
    let mut dirs = Vec::new();
    for id in ["a", "b"] {
        let f = Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ));
        let store: Arc<dyn ObjectStore> = Arc::clone(&f) as Arc<dyn ObjectStore>;
        let dir = tempfile::tempdir().unwrap();
        let (url, db) = (url.clone(), db);
        let node = node_configured(
            id,
            dir.path(),
            &store,
            Duration::from_secs(30),
            &["pg"],
            pg_actor_wasm(),
            Duration::from_secs(30),
            "",
            move |config| {
                no_placement(config);
                connections(config, &url, db);
            },
        )
        .await;
        nodes.push(node);
        flaky.push(f);
        dirs.push(dir);
    }
    settle().await;
    let (a, b) = (&nodes[0], &nodes[1]);
    let create = "CREATE TABLE IF NOT EXISTS keyed (key text, half text, PRIMARY KEY (key, half))";
    let made = post(b.addr, "/actor/pg/setup/exec", create).await;
    assert_eq!(made.body.trim(), "changed 0", "{}", made.body);
    let key = format!("cluster-{}-{}", std::process::id(), now_ms());

    // The batch on `a`: its first insert, then a 6 s sleep on the server.
    let path = format!("/actor/pg/writer/keyed?key={key}&ms=6000");
    let first = {
        let (addr, path) = (a.addr, path.clone());
        tokio::spawn(async move { try_send(addr, "POST", &path, "").await })
    };
    let sleeping = "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%pg_sleep%' \
         AND query NOT LIKE '%pg_stat_activity%' AND state = 'active'";
    eventually("the batch sleeps on the server", async || {
        admin(b, sleeping).await == "Int64(1)"
    })
    .await;
    // Killed inside the batch: its lease lapses and the event is stopped.
    flaky[0].down.store(true, Ordering::SeqCst);
    eventually("the batch's statement is gone", async || {
        admin(b, sleeping).await == "Int64(0)"
    })
    .await;
    let count = format!("SELECT count(*) FROM keyed WHERE key = '{key}'");
    assert_eq!(admin(b, &count).await, "Int64(0)", "nothing of the batch");
    let _ = first.await;

    // The client runs it again; the next owner serves it once the lease
    // is gone, and runs it again on a retry: keyed, it lands once.
    let rerun = format!("/actor/pg/writer/keyed?key={key}&ms=10");
    let mut answered = String::new();
    for _ in 0..100 {
        let r = send_reachable(b.addr, "POST", &rerun, "").await;
        if r.status == 200 && r.node.as_deref() == Some("b") {
            answered = r.body;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(answered.contains("changed 1"), "{answered}");
    let again = send_reachable(b.addr, "POST", &rerun, "").await;
    assert!(again.body.contains("changed 0"), "{}", again.body);
    assert_eq!(admin(b, &count).await, "Int64(2)", "both halves, once");
    drop(dirs);
}
