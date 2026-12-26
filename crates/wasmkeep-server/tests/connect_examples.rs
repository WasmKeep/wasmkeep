//! The connector's examples (ADR 0032) against a real PostgreSQL: Rust
//! `examples/pg`, and TypeScript `examples/ts-pg` on QuickJS and
//! StarlingMonkey, with the same routes and the same answers byte for byte.
//! An order is placed once per key, whether the client resends it, several
//! copies race, or the connection breaks after `COMMIT` was sent (the
//! example retries the unknown outcome with the same key, and the order
//! still lands once).
//!
//! Gated on `WASMKEEP_TEST_POSTGRES_URL` (`scripts/connect-suites.sh`
//! starts a database): each test passes without doing anything when it is
//! not set. The Rust example is built here; the TypeScript ones are
//! prebuilt (`npm run build` and `npm run build:starlingmonkey` in
//! examples/ts-pg): a missing one is skipped, or fails with
//! `WASMKEEP_REQUIRE_LANGS=1`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::Connection;
use wasmkeep_server::connect::ConnectPolicy;
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

/// The test database's URL with `sslmode=disable`, and its address.
fn database() -> Option<(String, SocketAddr)> {
    let url = std::env::var("WASMKEEP_TEST_POSTGRES_URL").ok()?;
    let url = if url.contains("sslmode=") {
        url
    } else if url.contains('?') {
        format!("{url}&sslmode=disable")
    } else {
        format!("{url}?sslmode=disable")
    };
    let addr = host_port(&url);
    // The URL names that address, not its host: a host such as `localhost`
    // can resolve to an address the database does not listen on (`::1`
    // first, while it answers on 127.0.0.1 only), and the connection is
    // allowed to this one address alone.
    Some((through(&url, addr), addr))
}

/// The address of the URL's host the database answers on (the first one
/// resolved if none does).
fn host_port(url: &str) -> SocketAddr {
    let rest = url.split_once("://").unwrap().1;
    let host_port = rest.rsplit_once('@').unwrap().1.split('/').next().unwrap();
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(host_port)
        .unwrap()
        .collect();
    addrs
        .iter()
        .copied()
        .find(|a| {
            std::net::TcpStream::connect_timeout(a, std::time::Duration::from_secs(2)).is_ok()
        })
        .unwrap_or(addrs[0])
}

/// `url` pointed at `to` instead of its own host and port.
fn through(url: &str, to: SocketAddr) -> String {
    let (scheme, rest) = url.split_once("://").unwrap();
    let (user, after) = rest.rsplit_once('@').unwrap();
    let path = &after[after.find('/').unwrap()..];
    format!("{scheme}://{user}@{to}{path}")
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

/// The example's component in `lang`: Rust (built here), or TypeScript
/// prebuilt on one engine.
fn component(lang: &str) -> Option<Vec<u8>> {
    if lang == "rust" {
        return Some(guests::build_guest("../../examples/pg", "pg"));
    }
    let file = match lang {
        "quickjs" => "orders.wasm",
        _ => "orders-starlingmonkey.wasm",
    };
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/ts-pg")
        .join(file);
    match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!(
                "ts-pg: {} not built; skipping (see its README)",
                path.display()
            );
            None
        }
        Err(e) => panic!("ts-pg: {}: {e}", path.display()),
    }
}

/// A node serving the example as class `orders`, its binding `main` at
/// `url` with `pool` connections, the connection allowed to `allow`.
async fn start(
    data: &std::path::Path,
    wasm: &[u8],
    url: &str,
    allow: SocketAddr,
    pool: u32,
) -> SocketAddr {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 32,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    let mut config = ActorConfig::new(data);
    config.app = "orders".into();
    config.wall_per_event = Duration::from_secs(30);
    config.connect = ConnectPolicy::allowing(vec![allow.to_string().parse().unwrap()]);
    config.connection_urls = BTreeMap::from([("main".to_owned(), url.to_owned())]);
    config.connections = BTreeMap::from([(
        "main".to_owned(),
        Connection {
            kind: "postgres".into(),
            pool,
            max_rows: 10_000,
            read_only: false,
            pooler: None,
            mode: None,
            transaction_timeout_ms: None,
            pool_total: None,
            allow_connection: Vec::new(),
            max_bytes: 1 << 20,
            classes: BTreeSet::from(["orders".to_owned()]),
        },
    )]);
    let service = ActorService::new(
        runtime,
        config,
        vec![("orders".into(), component, wasm.to_vec())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop);
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    addr
}

/// Sends a request to `/actor/orders/<customer><route>`; the status and the
/// body.
async fn send(
    node: SocketAddr,
    method: &str,
    customer: &str,
    route: &str,
    key: Option<&str>,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(node).await.unwrap();
    let key = key.map_or(String::new(), |k| format!("Idempotency-Key: {k}\r\n"));
    let req = format!(
        "{method} /actor/orders/{customer}{route} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n{key}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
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
    (status, body)
}

/// A name of this run's own, so runs sharing the database do not meet.
fn unique(prefix: &str) -> String {
    format!(
        "{prefix}{}x{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    )
}

/// The same requests against every language: the answers, joined, for
/// comparing languages byte for byte.
async fn scenario(node: SocketAddr, customer: &str, run: &str) -> String {
    let mut log = String::new();
    let mut step = |what: &str, (status, body): (u16, String)| {
        // Keys and the customer differ per language: compare the rest.
        let body = body.replace(run, "RUN");
        log.push_str(&format!("{what}: {status} {body}"));
        (status, body)
    };
    let k1 = format!("{run}-1");
    let k2 = format!("{run}-2");
    assert_eq!(
        step(
            "setup",
            send(node, "POST", customer, "/setup", None, "").await
        ),
        (200, "ready\n".into())
    );
    assert_eq!(
        step(
            "place",
            send(node, "POST", customer, "/orders", Some(&k1), "tea").await
        ),
        (201, "placed RUN-1\n".into())
    );
    // The client resends (it lost the answer): the order is not placed again.
    assert_eq!(
        step(
            "resend",
            send(node, "POST", customer, "/orders", Some(&k1), "tea").await
        ),
        (200, "already placed RUN-1\n".into())
    );
    assert_eq!(
        step(
            "reuse",
            send(node, "POST", customer, "/orders", Some(&k1), "cake").await
        ),
        (409, "key RUN-1 was used for another order\n".into())
    );
    assert_eq!(
        step(
            "second",
            send(node, "POST", customer, "/orders", Some(&k2), "cake").await
        )
        .0,
        201
    );
    assert_eq!(
        step(
            "no key",
            send(node, "POST", customer, "/orders", None, "tea").await
        )
        .0,
        400
    );
    // Resends queued on one actor (its events run one at a time): one
    // places the order, the others see it placed. Copies racing at the
    // database are `copies_on_two_nodes_race_and_the_order_lands_once`.
    let k3 = format!("{run}-3");
    let racing: Vec<_> = (0..4)
        .map(|_| {
            let (customer, k3) = (customer.to_owned(), k3.clone());
            tokio::spawn(
                async move { send(node, "POST", &customer, "/orders", Some(&k3), "jam").await },
            )
        })
        .collect();
    let mut statuses = Vec::new();
    for r in racing {
        statuses.push(r.await.unwrap().0);
    }
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 200, 200, 201], "queued resends");
    assert_eq!(
        step(
            "list",
            send(node, "GET", customer, "/orders", None, "").await
        ),
        (200, "RUN-1 tea\nRUN-2 cake\nRUN-3 jam\ntotal 3\n".into())
    );
    log
}

#[tokio::test(flavor = "multi_thread")]
async fn every_language_places_an_order_once_per_key_with_the_same_answers() {
    let (url, db) = database_or_skip!();
    let mut answers: Vec<(&str, String)> = Vec::new();
    for lang in ["rust", "quickjs", "starlingmonkey"] {
        let Some(wasm) = component(lang) else {
            continue;
        };
        let dir = tempfile::tempdir().unwrap();
        let node = start(dir.path(), &wasm, &url, db, 4).await;
        let run = unique(&format!("{lang}-"));
        answers.push((lang, scenario(node, &format!("c-{run}"), &run).await));
    }
    for (lang, log) in &answers[1..] {
        assert_eq!(
            log, &answers[0].1,
            "{lang} answers differ from {}",
            answers[0].0
        );
    }
}

/// A proxy to the database that, once armed, lets one `COMMIT` through and
/// then cuts that connection before its answer reaches the node: the
/// commit lands, and the node sees an unknown outcome. While `refusing`,
/// it closes every new connection before the startup, so a call that needs
/// one is `unavailable`.
struct CutAfterCommit {
    addr: SocketAddr,
    armed: Arc<AtomicBool>,
    refusing: Arc<AtomicBool>,
    cuts: Arc<AtomicUsize>,
}

async fn cut_after_commit(db: SocketAddr) -> CutAfterCommit {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let refusing = Arc::new(AtomicBool::new(false));
    let cuts = Arc::new(AtomicUsize::new(0));
    let (armed2, refusing2, cuts2) = (armed.clone(), refusing.clone(), cuts.clone());
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            if refusing2.load(Ordering::SeqCst) {
                drop(client);
                continue;
            }
            let server = TcpStream::connect(db).await.unwrap();
            let (armed, cuts) = (armed2.clone(), cuts2.clone());
            tokio::spawn(async move {
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let cut = Arc::new(AtomicBool::new(false));
                let cut2 = cut.clone();
                let up = tokio::spawn(async move {
                    let mut buf = vec![0_u8; 64 * 1024];
                    loop {
                        let n = match cr.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        let commit = buf[..n]
                            .windows(6)
                            .any(|w| w.eq_ignore_ascii_case(b"COMMIT"));
                        if sw.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                        if commit && armed.swap(false, Ordering::SeqCst) {
                            cut2.store(true, Ordering::SeqCst);
                            cuts.fetch_add(1, Ordering::SeqCst);
                            // Leave the server side open a moment: it reads the
                            // COMMIT and commits; its answer goes nowhere.
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            return;
                        }
                    }
                });
                let mut buf = vec![0_u8; 64 * 1024];
                loop {
                    let n = match sr.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    if cut.load(Ordering::SeqCst) || cw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                // Dropping the client's half closes the node's connection.
                drop(cw);
                let _ = up.await;
            });
        }
    });
    CutAfterCommit {
        addr,
        armed,
        refusing,
        cuts,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_cut_after_commit_is_retried_with_its_key_and_lands_once() {
    let (url, db) = database_or_skip!();
    for lang in ["rust", "quickjs", "starlingmonkey"] {
        let Some(wasm) = component(lang) else {
            continue;
        };
        let proxy = cut_after_commit(db).await;
        let dir = tempfile::tempdir().unwrap();
        let node = start(dir.path(), &wasm, &through(&url, proxy.addr), proxy.addr, 4).await;
        let run = unique(&format!("cut-{lang}-"));
        let customer = format!("c-{run}");
        assert_eq!(
            send(node, "POST", &customer, "/setup", None, "").await,
            (200, "ready\n".into())
        );
        proxy.armed.store(true, Ordering::SeqCst);
        let (status, body) = send(node, "POST", &customer, "/orders", Some(&run), "tea").await;
        assert_eq!(
            proxy.cuts.load(Ordering::SeqCst),
            1,
            "{lang}: the proxy cut a commit"
        );
        // The first attempt's commit landed (200: the retry found it), or
        // was lost with the connection (201: the retry placed it).
        assert!(
            (status == 200 && body == format!("already placed {run}\n"))
                || (status == 201 && body == format!("placed {run}\n")),
            "{lang}: {status} {body}"
        );
        assert_eq!(
            send(node, "GET", &customer, "/orders", None, "").await,
            (200, format!("{run} tea\ntotal 1\n")),
            "{lang}: once"
        );
    }
}

/// One test for each language: compiling a component takes most of the time.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_stays_unknown_when_the_retry_cannot_connect() {
    unknown_stays_unknown("rust").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_stays_unknown_on_quickjs() {
    unknown_stays_unknown("quickjs").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_stays_unknown_on_starlingmonkey() {
    unknown_stays_unknown("starlingmonkey").await;
}

async fn unknown_stays_unknown(lang: &str) {
    let (url, db) = database_or_skip!();
    let Some(wasm) = component(lang) else {
        return;
    };
    let proxy = cut_after_commit(db).await;
    let dir = tempfile::tempdir().unwrap();
    // One connection: once it is cut, the retry needs a new one.
    let node = start(dir.path(), &wasm, &through(&url, proxy.addr), proxy.addr, 1).await;
    let run = unique(&format!("mixed-{lang}-"));
    let customer = format!("c-{run}");
    assert_eq!(
        send(node, "POST", &customer, "/setup", None, "").await,
        (200, "ready\n".into())
    );
    // The first attempt's COMMIT is cut (unknown outcome), the retry
    // finds no connection (unavailable): the answer must not say that
    // nothing was written.
    proxy.armed.store(true, Ordering::SeqCst);
    proxy.refusing.store(true, Ordering::SeqCst);
    let (status, body) = send(node, "POST", &customer, "/orders", Some(&run), "tea").await;
    assert_eq!(proxy.cuts.load(Ordering::SeqCst), 1, "{lang}: cut");
    assert_eq!(status, 503, "{lang}: {body}");
    assert!(
        body.starts_with("outcome unknown (")
            && body.ends_with("resend with the same Idempotency-Key\n"),
        "{lang}: {body}"
    );
    // The client resends with the same key once the database is back:
    // the order is there once (the cut COMMIT landed) or placed now.
    proxy.refusing.store(false, Ordering::SeqCst);
    let mut resent = (0, String::new());
    for _ in 0..50 {
        resent = send(node, "POST", &customer, "/orders", Some(&run), "tea").await;
        if resent.0 != 503 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        resent == (200, format!("already placed {run}\n"))
            || resent == (201, format!("placed {run}\n")),
        "{lang}: {resent:?}"
    );
    assert_eq!(
        send(node, "GET", &customer, "/orders", None, "").await,
        (200, format!("{run} tea\ntotal 1\n")),
        "{lang}: once"
    );
}

/// A proxy to the database that holds every `COMMIT` while armed, until
/// the test releases it: the first placement's transaction stays open
/// holding its row, so the second placement's insert waits on it inside
/// PostgreSQL, which the test observes before it releases.
struct HoldCommits {
    addr: SocketAddr,
    armed: Arc<AtomicBool>,
    release: Arc<AtomicBool>,
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}

async fn hold_commits(db: SocketAddr) -> HoldCommits {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let (armed2, release2) = (armed.clone(), release.clone());
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let server = TcpStream::connect(db).await.unwrap();
            let (armed, release) = (armed2.clone(), release2.clone());
            tokio::spawn(async move {
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                tokio::spawn(async move {
                    let mut buf = vec![0_u8; 64 * 1024];
                    while let Ok(n) = sr.read(&mut buf).await {
                        if n == 0 || cw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
                let mut buf = vec![0_u8; 64 * 1024];
                loop {
                    let n = match cr.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    let chunk = &buf[..n];
                    if armed.load(Ordering::SeqCst) && contains(chunk, b"COMMIT") {
                        let give_up = std::time::Instant::now() + Duration::from_secs(10);
                        while !release.load(Ordering::SeqCst) && std::time::Instant::now() < give_up
                        {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    if sw.write_all(chunk).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    HoldCommits {
        addr,
        armed,
        release,
    }
}

/// A node serving the connector's test actor (`tests/guests/pg-actor`,
/// class `pg`) on a binding straight to the database: the test's own view
/// of `pg_stat_activity`.
async fn observer(data: &std::path::Path, url: &str, db: SocketAddr) -> SocketAddr {
    let wasm = guests::build_guest("tests/guests/pg-actor", "pg_actor");
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let component = guests::compile(&runtime, &wasm);
    let mut config = ActorConfig::new(data);
    config.app = "observer".into();
    config.connect = ConnectPolicy::allowing(vec![db.to_string().parse().unwrap()]);
    config.connection_urls = BTreeMap::from([("main".to_owned(), url.to_owned())]);
    config.connections = BTreeMap::from([(
        "main".to_owned(),
        Connection {
            kind: "postgres".into(),
            pool: 1,
            max_rows: 100,
            read_only: false,
            pooler: None,
            mode: None,
            transaction_timeout_ms: None,
            pool_total: None,
            allow_connection: Vec::new(),
            max_bytes: 65_536,
            classes: BTreeSet::from(["pg".to_owned()]),
        },
    )]);
    let service = ActorService::new(runtime, config, vec![("pg".into(), component, wasm)]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop);
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    addr
}

/// Runs `sql` (one row, one value) on the observer; its `Debug` form.
async fn observe(node: SocketAddr, sql: &str) -> String {
    let mut stream = TcpStream::connect(node).await.unwrap();
    let req = format!(
        "POST /actor/pg/q/query HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{sql}",
        sql.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    raw.split_once("\r\n\r\n").map_or("", |(_, b)| b).to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn copies_on_two_nodes_race_and_the_order_lands_once() {
    let (url, db) = database_or_skip!();
    let watch = tempfile::tempdir().unwrap();
    let observer = observer(watch.path(), &url, db).await;
    for lang in ["rust", "quickjs", "starlingmonkey"] {
        let Some(wasm) = component(lang) else {
            continue;
        };
        // Two nodes each running the same customer's actor: what an event
        // still running on a node that lost its hold looks like beside its
        // rerun on the next owner (there is no fencing).
        let proxy = hold_commits(db).await;
        let via = through(&url, proxy.addr);
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let nodes = [
            start(a.path(), &wasm, &via, proxy.addr, 4).await,
            start(b.path(), &wasm, &via, proxy.addr, 4).await,
        ];
        let run = unique(&format!("race-{lang}-"));
        let customer = format!("c-{run}");
        assert_eq!(
            send(nodes[0], "POST", &customer, "/setup", None, "").await,
            (200, "ready\n".into())
        );
        for round in 0..3 {
            let key = format!("{run}-{round}");
            proxy.release.store(false, Ordering::SeqCst);
            proxy.armed.store(true, Ordering::SeqCst);
            let copies: Vec<_> = nodes
                .iter()
                .map(|&node| {
                    let (customer, key) = (customer.clone(), key.clone());
                    tokio::spawn(async move {
                        send(node, "POST", &customer, "/orders", Some(&key), "jam").await
                    })
                })
                .collect();
            // One placement's insert waits, inside PostgreSQL, on the other's
            // uncommitted row: the copies overlap in the database.
            let mut blocked = false;
            let mut seen = String::new();
            for _ in 0..200 {
                let waiting = observe(
                    observer,
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
                     AND query LIKE '%INSERT INTO wk_example_orders%' AND pid <> pg_backend_pid()",
                )
                .await;
                seen = waiting.clone();
                // The body may come chunked: look for the value.
                if waiting.contains("Int64(1)") {
                    blocked = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            proxy.release.store(true, Ordering::SeqCst);
            let mut answers = Vec::new();
            for c in copies {
                answers.push(c.await.unwrap());
            }
            proxy.armed.store(false, Ordering::SeqCst);
            assert!(
                blocked,
                "{lang} round {round}: no placement waited on the other's row (last: {seen})"
            );
            answers.sort_unstable();
            assert_eq!(
                answers,
                [
                    (200, format!("already placed {key}\n")),
                    (201, format!("placed {key}\n"))
                ],
                "{lang} round {round}"
            );
        }
        let want = (0..3)
            .map(|r| format!("{run}-{r} jam\n"))
            .collect::<String>()
            + "total 3\n";
        for node in nodes {
            assert_eq!(
                send(node, "GET", &customer, "/orders", None, "").await,
                (200, want.clone()),
                "{lang}"
            );
        }
    }
}
