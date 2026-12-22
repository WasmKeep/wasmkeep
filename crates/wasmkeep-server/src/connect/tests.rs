//! Connector tests that need no PostgreSQL: a scripted server on the
//! loopback, speaking just enough of the protocol for each case, and a
//! resolver the test controls.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_wit::wasmkeep::connect::postgres::{Error, Statement, Value};
use wasmkeep_wit::wasmkeep::connect::types::ConnectError;

use super::policy::{AllowConnection, ConnectFailure, ConnectPolicy};
use super::pool::{Answer, AppConnectors, Work};
use super::{CONNECT_FAILED, Failure};
use crate::apps::Connection;

/// Where in a statement's answer [`Mode::PoolerCrashAt`] cuts it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Step {
    /// In place of `ParseComplete`.
    Parse,
    /// In place of `BindComplete`.
    Bind,
    /// Once parsed and bound, in place of the rows.
    Execute,
    /// Once parsed and bound: an error whose header claims 2 MiB, past
    /// any answer cap, then the close.
    HugeError,
}

/// What the scripted server does once a session started.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// Answers every statement with one text row (`1`), `COMMIT` and
    /// `DISCARD ALL` with their tags.
    Answer,
    /// Reads and never answers.
    Stall,
    /// Closes the connection on the first bytes of a call.
    Cut,
    /// Starts a data row whose header claims 2 GiB, then stalls.
    HugeRow,
    /// Sends small data rows forever.
    EndlessRows,
    /// Asks for a cleartext password.
    Cleartext,
    /// Asks for an MD5 password.
    Md5,
    /// Starts SCRAM, then says the client is authenticated without the
    /// server's proof.
    SaslSkip,
    /// Stalls, and sends no cancel key.
    NoKey,
    /// Answers a batch, then answers its COMMIT with an error past every
    /// cap.
    HugeCommit,
    /// Completes a statement, then sends an error before ReadyForQuery.
    LateError,
    /// Completes a statement, then closes before ReadyForQuery.
    CutAfterComplete,
    /// Answers as `Answer`, after a 300 ms handshake.
    SlowHello,
    /// Reads the startup message, counts it, and never answers it: a
    /// client stays inside its handshake until it gives up.
    HeldHello,
    /// Answers as `Answer`, but closes the connection on a `COMMIT`, once
    /// read: the server has it, the client gets no answer.
    CutAtCommit,
    /// Answers as `Answer`, but never answers a statement's sync inside a
    /// transaction.
    StallInTransaction,
    /// Answers as `Answer`, but refuses a `COMMIT` (a deferred constraint,
    /// a serialization failure): the server rolled the transaction back.
    RefuseCommit,
    /// Answers as `Answer`, but never answers a `COMMIT`, once read: the
    /// server has it, the client hears nothing.
    StallAtCommit,
    /// As PgBouncer when its server session crashed under a call (#665):
    /// `BEGIN` completes, then the first other statement is answered with
    /// the pooler's own error (SQLSTATE 08P01) and the connection closed,
    /// with no `ReadyForQuery`. A `COMMIT` gets the same.
    PoolerCrash,
    /// As `Answer`, but a `COMMIT` gets the pooler's own error and the
    /// connection is closed: the server may have committed.
    PoolerCrashAtCommit,
    /// The pooler's own error, then a close, in place of the answer of the
    /// statement at this place in a sync's pipeline (0: a batch's
    /// `BEGIN`), at the given step. Statements before it are answered.
    PoolerCrashAt(usize, Step),
    /// As `Answer`, but the simple query `BEGIN; SET LOCAL ...` of a
    /// transaction across calls gets the pooler's error and a close.
    PoolerCrashAtBegin,
    /// As `Answer`, but a statement other than `BEGIN` is answered with
    /// SQLSTATE 08P01 at `ERROR`, the session kept (`ReadyForQuery`
    /// follows), as PostgreSQL answers a bind that does not fit.
    ProtocolError,
    /// As `Answer`, but a `ROLLBACK`, once read, is never answered: the
    /// client's wait for it runs to its bound.
    StallAtRollback,
    /// As `Answer`, but `DISCARD ALL`, once read, is never answered.
    StallAtReset,
}

#[derive(Default)]
struct Seen {
    accepted: AtomicUsize,
    open: AtomicUsize,
    most_open: AtomicUsize,
    cancels: AtomicUsize,
    passwords: AtomicUsize,
    /// Every simple query and parsed statement, in order.
    sql: Mutex<Vec<String>>,
    /// Sessions that ended (the client closed or the server cut).
    closed: AtomicUsize,
    /// Startup messages received.
    startups: AtomicUsize,
    /// Messages received after the handshake.
    messages: AtomicUsize,
    /// What a session opened now finds the server to be: [`PRIMARY`],
    /// [`STANDBY`] or [`READ_ONLY`]. A write (`INSERT`) on a server that
    /// is not the primary is refused with SQLSTATE 25006.
    role: AtomicU8,
    /// The server reports no role at startup, as before PostgreSQL 14:
    /// only the role query tells it.
    old: AtomicBool,
    /// Every startup parameter received, by name.
    startup: Mutex<Vec<String>>,
    /// Sessions open when the last cancel request arrived, its own
    /// included.
    open_at_cancel: AtomicUsize,
}

const PRIMARY: u8 = 0;
const STANDBY: u8 = 1;
const READ_ONLY: u8 = 2;

fn parameter_status(name: &str, value: &str) -> Vec<u8> {
    let mut body = cstr(name);
    body.extend(cstr(value));
    msg(b'S', &body)
}

fn sql_error(code: &str) -> Vec<u8> {
    let mut body = vec![b'S'];
    body.extend(cstr("ERROR"));
    body.push(b'C');
    body.extend(cstr(code));
    body.push(b'M');
    body.extend(cstr("refused"));
    body.push(0);
    msg(b'E', &body)
}

/// PgBouncer's own error when the server session it lent was lost: its
/// text names the pooler's state, never the guest's statement.
fn pooler_error() -> Vec<u8> {
    let mut body = vec![b'S'];
    body.extend(cstr("ERROR"));
    body.push(b'C');
    body.extend(cstr("08P01"));
    body.push(b'M');
    body.extend(cstr("server conn crashed?"));
    body.push(0);
    msg(b'E', &body)
}

struct Server {
    addr: SocketAddr,
    seen: Arc<Seen>,
}

async fn server(mode: Mode) -> Server {
    server_on(TcpListener::bind("127.0.0.1:0").await.unwrap(), mode)
}

fn server_on(listener: TcpListener, mode: Mode) -> Server {
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Seen::default());
    let s = Arc::clone(&seen);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let s = Arc::clone(&s);
            // As the node's own sockets: no delayed acknowledgement between a
            // call's small writes.
            let _ = socket.set_nodelay(true);
            tokio::spawn(async move {
                session(socket, mode, &s).await;
            });
        }
    });
    Server { addr, seen }
}

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&(u32::try_from(body.len()).unwrap() + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn ready(status: u8) -> Vec<u8> {
    msg(b'Z', &[status])
}

fn row_description() -> Vec<u8> {
    let mut body = 1u16.to_be_bytes().to_vec();
    body.extend(cstr("x"));
    body.extend(0u32.to_be_bytes());
    body.extend(0u16.to_be_bytes());
    body.extend(25u32.to_be_bytes());
    body.extend((-1i16).to_be_bytes());
    body.extend((-1i32).to_be_bytes());
    body.extend(0i16.to_be_bytes());
    msg(b'T', &body)
}

fn data_row(text: &[u8]) -> Vec<u8> {
    let mut body = 1u16.to_be_bytes().to_vec();
    body.extend((i32::try_from(text.len()).unwrap()).to_be_bytes());
    body.extend_from_slice(text);
    msg(b'D', &body)
}

fn complete(tag: &str) -> Vec<u8> {
    msg(b'C', &cstr(tag))
}

async fn session(mut socket: TcpStream, mode: Mode, seen: &Seen) {
    seen.accepted.fetch_add(1, Ordering::SeqCst);
    let now = seen.open.fetch_add(1, Ordering::SeqCst) + 1;
    seen.most_open.fetch_max(now, Ordering::SeqCst);
    let _ = run_session(&mut socket, mode, seen).await;
    seen.open.fetch_sub(1, Ordering::SeqCst);
    seen.closed.fetch_add(1, Ordering::SeqCst);
}

async fn run_session<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    socket: &mut S,
    mode: Mode,
    seen: &Seen,
) -> std::io::Result<()> {
    let len = socket.read_u32().await? as usize;
    let code = socket.read_u32().await?;
    let mut rest = vec![0u8; len - 8];
    socket.read_exact(&mut rest).await?;
    if code == 80_877_102 {
        seen.open_at_cancel
            .store(seen.open.load(Ordering::SeqCst), Ordering::SeqCst);
        seen.cancels.fetch_add(1, Ordering::SeqCst);
        return Ok(());
    }
    for (i, name) in rest.split(|b| *b == 0).enumerate() {
        if i % 2 == 0 && !name.is_empty() {
            let name = String::from_utf8_lossy(name).into_owned();
            seen.startup.lock().unwrap().push(name);
        }
    }
    match mode {
        Mode::Cleartext => socket.write_all(&msg(b'R', &3u32.to_be_bytes())).await?,
        Mode::Md5 => {
            let mut body = 5u32.to_be_bytes().to_vec();
            body.extend([1, 2, 3, 4]);
            socket.write_all(&msg(b'R', &body)).await?;
        }
        _ => {}
    }
    if mode == Mode::SaslSkip {
        let mut body = 10u32.to_be_bytes().to_vec();
        body.extend(cstr("SCRAM-SHA-256"));
        body.push(0);
        socket.write_all(&msg(b'R', &body)).await?;
        let _ = socket.read_u8().await?;
        let len = socket.read_u32().await? as usize;
        let mut first = vec![0u8; len - 4];
        socket.read_exact(&mut first).await?;
        let mut out = msg(b'R', &0u32.to_be_bytes());
        out.extend(ready(b'I'));
        socket.write_all(&out).await?;
        let mut sink = [0u8; 64];
        while socket.read(&mut sink).await? > 0 {}
        return Ok(());
    }
    if matches!(mode, Mode::Cleartext | Mode::Md5) {
        // Whatever comes back: a password would be a 'p' message.
        let mut first = [0u8; 1];
        if socket.read_exact(&mut first).await.is_ok() && first[0] == b'p' {
            seen.passwords.fetch_add(1, Ordering::SeqCst);
        }
        return Ok(());
    }
    seen.startups.fetch_add(1, Ordering::SeqCst);
    if mode == Mode::SlowHello {
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    if mode == Mode::HeldHello {
        let mut sink = [0u8; 64];
        while socket.read(&mut sink).await? > 0 {}
        return Ok(());
    }
    let mut hello = msg(b'R', &0u32.to_be_bytes());
    let mut key = 7i32.to_be_bytes().to_vec();
    key.extend(11i32.to_be_bytes());
    if mode != Mode::NoKey {
        hello.extend(msg(b'K', &key));
    }
    let role = seen.role.load(Ordering::SeqCst);
    if !seen.old.load(Ordering::SeqCst) {
        let on = |yes: bool| if yes { "on" } else { "off" };
        hello.extend(parameter_status("in_hot_standby", on(role == STANDBY)));
        hello.extend(parameter_status(
            "default_transaction_read_only",
            on(role == READ_ONLY),
        ));
    }
    hello.extend(ready(b'I'));
    socket.write_all(&hello).await?;
    // Statements parsed since the last sync: (sql, described).
    let mut pending: Vec<(String, bool)> = Vec::new();
    let mut in_tx = false;
    loop {
        let tag = socket.read_u8().await?;
        let len = socket.read_u32().await? as usize;
        let mut body = vec![0u8; len - 4];
        socket.read_exact(&mut body).await?;
        seen.messages.fetch_add(1, Ordering::SeqCst);
        match mode {
            Mode::Stall | Mode::NoKey => continue,
            Mode::Cut => return Ok(()),
            _ => {}
        }
        let text = |b: &[u8]| {
            String::from_utf8_lossy(b.split(|c| *c == 0).next().unwrap_or(b)).into_owned()
        };
        match tag {
            b'P' => {
                // The statement name (empty), then the SQL.
                let sql = text(&body[1..]);
                seen.sql.lock().unwrap().push(sql.clone());
                pending.push((sql, false));
            }
            b'D' => {
                if let Some(last) = pending.last_mut() {
                    last.1 = true;
                }
            }
            b'S' => {
                if mode == Mode::StallInTransaction && in_tx {
                    pending.clear();
                    continue;
                }
                let mut out = Vec::new();
                let mut failed = false;
                for (i, (sql, described)) in pending.drain(..).enumerate() {
                    if failed {
                        continue;
                    }
                    if let Mode::PoolerCrashAt(at, step) = mode
                        && at == i
                    {
                        if step != Step::Parse {
                            out.extend(msg(b'1', &[]));
                        }
                        if matches!(step, Step::Execute | Step::HugeError) {
                            out.extend(msg(b'2', &[]));
                        }
                        if step == Step::HugeError {
                            out.push(b'E');
                            out.extend((4u32 + (2 << 20)).to_be_bytes());
                        } else {
                            out.extend(pooler_error());
                        }
                        socket.write_all(&out).await?;
                        return Ok(());
                    }
                    out.extend(msg(b'1', &[]));
                    out.extend(msg(b'2', &[]));
                    if sql == "BEGIN" {
                        in_tx = true;
                        out.extend(complete("BEGIN"));
                        continue;
                    }
                    if mode == Mode::PoolerCrash {
                        out.extend(pooler_error());
                        socket.write_all(&out).await?;
                        return Ok(());
                    }
                    if mode == Mode::ProtocolError {
                        out.extend(sql_error("08P01"));
                        failed = true;
                        continue;
                    }
                    // As now, not as at the hello: a reload or a demotion
                    // reaches the sessions already open.
                    if sql.starts_with("INSERT") && seen.role.load(Ordering::SeqCst) != PRIMARY {
                        out.extend(sql_error("25006"));
                        failed = true;
                        continue;
                    }
                    if described {
                        out.extend(row_description());
                    }
                    match mode {
                        Mode::HugeRow => {
                            let mut head = vec![b'D'];
                            head.extend(0x7fff_ffffu32.to_be_bytes());
                            out.extend(head);
                            socket.write_all(&out).await?;
                            // Nothing more, until the client closes.
                            let mut sink = [0u8; 256];
                            while socket.read(&mut sink).await? > 0 {}
                            return Ok(());
                        }
                        Mode::EndlessRows => {
                            socket.write_all(&out).await?;
                            loop {
                                socket.write_all(&data_row(b"1")).await?;
                            }
                        }
                        _ => {}
                    }
                    out.extend(data_row(b"1"));
                    out.extend(complete("SELECT 1"));
                }
                if mode == Mode::CutAfterComplete {
                    socket.write_all(&out).await?;
                    return Ok(());
                }
                if mode == Mode::LateError {
                    let mut body = vec![b'S'];
                    body.extend(cstr("ERROR"));
                    body.push(b'C');
                    body.extend(cstr("23503"));
                    // A server that reflects the binding's password, as
                    // a compromised one could (#608).
                    body.push(b'M');
                    body.extend(cstr(&format!("deferred password={REFLECTED}")));
                    body.push(b'D');
                    body.extend(cstr(&format!("Key (k)=({REFLECTED}) is not present.")));
                    body.push(0);
                    out.extend(msg(b'E', &body));
                }
                let status = match (in_tx, failed) {
                    (true, true) => b'E',
                    (true, false) => b'T',
                    (false, _) => b'I',
                };
                out.extend(ready(status));
                socket.write_all(&out).await?;
            }
            b'Q' => {
                let sql = text(&body);
                seen.sql.lock().unwrap().push(sql.clone());
                if sql.starts_with("BEGIN;") && mode == Mode::PoolerCrashAtBegin {
                    socket.write_all(&pooler_error()).await?;
                    return Ok(());
                }
                if sql.starts_with("BEGIN;") {
                    in_tx = true;
                    let mut out = complete("BEGIN");
                    out.extend(complete("SET"));
                    out.extend(complete("SET"));
                    out.extend(ready(b'T'));
                    socket.write_all(&out).await?;
                    continue;
                }
                if sql == "ROLLBACK" {
                    in_tx = false;
                    if mode == Mode::StallAtRollback {
                        let mut sink = [0u8; 256];
                        while socket.read(&mut sink).await? > 0 {}
                        return Ok(());
                    }
                }
                if sql == "COMMIT" {
                    in_tx = false;
                    if mode == Mode::CutAtCommit {
                        return Ok(());
                    }
                    if matches!(mode, Mode::PoolerCrash | Mode::PoolerCrashAtCommit) {
                        socket.write_all(&pooler_error()).await?;
                        return Ok(());
                    }
                    if mode == Mode::StallAtCommit {
                        let mut sink = [0u8; 256];
                        while socket.read(&mut sink).await? > 0 {}
                        return Ok(());
                    }
                    if mode == Mode::RefuseCommit {
                        let mut out = sql_error("40001");
                        out.extend(ready(b'I'));
                        socket.write_all(&out).await?;
                        continue;
                    }
                    if mode == Mode::HugeCommit {
                        let mut head = vec![b'E'];
                        head.extend((4u32 + (2 << 20)).to_be_bytes());
                        socket.write_all(&head).await?;
                        let mut sink = [0u8; 256];
                        while socket.read(&mut sink).await? > 0 {}
                        return Ok(());
                    }
                }
                if sql.starts_with("SELECT pg_catalog.pg_is_in_recovery()") {
                    let mut body = 2u16.to_be_bytes().to_vec();
                    for name in ["pg_is_in_recovery", "current_setting"] {
                        body.extend(cstr(name));
                        body.extend(0u32.to_be_bytes());
                        body.extend(0u16.to_be_bytes());
                        body.extend(25u32.to_be_bytes());
                        body.extend((-1i16).to_be_bytes());
                        body.extend((-1i32).to_be_bytes());
                        body.extend(0i16.to_be_bytes());
                    }
                    let mut out = msg(b'T', &body);
                    let mut row = 2u16.to_be_bytes().to_vec();
                    for field in [
                        if role == STANDBY { "t" } else { "f" },
                        if role == PRIMARY { "off" } else { "on" },
                    ] {
                        row.extend(i32::try_from(field.len()).unwrap().to_be_bytes());
                        row.extend(field.as_bytes());
                    }
                    out.extend(msg(b'D', &row));
                    out.extend(complete("SELECT 1"));
                    out.extend(ready(b'I'));
                    socket.write_all(&out).await?;
                    continue;
                }
                if sql == "DISCARD ALL" && mode == Mode::StallAtReset {
                    let mut sink = [0u8; 256];
                    while socket.read(&mut sink).await? > 0 {}
                    return Ok(());
                }
                let mut out = complete(&sql);
                out.extend(ready(b'I'));
                socket.write_all(&out).await?;
            }
            b'X' => return Ok(()),
            _ => {}
        }
    }
}

fn binding(pool: u32, classes: &[&str]) -> Connection {
    Connection {
        kind: "postgres".into(),
        pool,
        max_rows: 10,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes: 4096,
        classes: classes
            .iter()
            .map(|c| (*c).to_owned())
            .collect::<BTreeSet<_>>(),
    }
}

/// `binding(pool, classes)` with a total for the whole cluster.
fn with_total(mut c: Connection, total: u32) -> Connection {
    c.pool_total = Some(total);
    c
}

/// Connectors whose binding `main` has a total, under a cluster's claims
/// (`managed`), or on a node alone.
fn connectors_with_total(
    policy: ConnectPolicy,
    url: &str,
    connection: Connection,
    managed: bool,
) -> Arc<AppConnectors> {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        policy,
        BTreeMap::from([("main".to_owned(), url.to_owned())]),
    );
    if managed {
        c.claims_managed();
    }
    c.set_bindings(BTreeMap::from([("main".to_owned(), connection)]));
    Arc::new(c)
}

fn connectors_for(policy: ConnectPolicy, url: &str, pool: u32) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        policy,
        BTreeMap::from([("main".to_owned(), url.to_owned())]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(pool, &["c"]))]));
    c
}

fn opened(addr: SocketAddr) -> ConnectPolicy {
    ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()])
}

fn plain_url(addr: SocketAddr) -> String {
    format!(
        "postgres://user:pw@{}:{}/db?sslmode=disable",
        addr.ip(),
        addr.port()
    )
}

fn select() -> Work {
    Work::Query(Statement {
        sql: "SELECT 1".into(),
        params: vec![Value::Int32(1)],
        rows: true,
    })
}

fn far() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(20)
}

async fn eventually(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{what}: not reached");
}

#[test]
fn allow_connection_takes_a_range_and_a_port() {
    let a: AllowConnection = "10.0.0.0/8:5432".parse().unwrap();
    assert_eq!(a.to_string(), "[10.0.0.0/8]:5432");
    let b: AllowConnection = "[fd00::/8]:6432".parse().unwrap();
    assert_eq!(b.to_string(), "[fd00::/8]:6432");
    let c: AllowConnection = "fd00::1".parse().unwrap();
    assert_eq!(c.to_string(), "fd00::1/128");
    for bad in [
        "10.0.0.0/8:0",
        "10.0.0.0/8:x",
        "[fd00::/8",
        "host:5432",
        "10.0.0.0/33",
    ] {
        assert!(bad.parse::<AllowConnection>().is_err(), "{bad}");
    }
}

#[test]
fn private_addresses_are_refused_unless_a_range_opens_them() {
    let none = ConnectPolicy::default();
    let db: SocketAddr = "10.1.2.3:5432".parse().unwrap();
    let metadata: SocketAddr = "169.254.169.254:80".parse().unwrap();
    let local: SocketAddr = "127.0.0.1:5432".parse().unwrap();
    let public: SocketAddr = "93.184.216.34:5432".parse().unwrap();
    for addr in [db, metadata, local] {
        assert!(!none.permits(addr, false), "{addr}");
    }
    assert!(none.permits(public, false));
    // Plain TCP only inside an opened range, never to the internet.
    assert!(!none.permits(public, true));
    let open = ConnectPolicy::allowing(vec!["10.1.0.0/16:5432".parse().unwrap()]);
    assert!(open.permits(db, false));
    assert!(open.permits(db, true));
    assert!(!open.permits("10.1.2.3:5433".parse().unwrap(), false));
    assert!(!open.permits(metadata, false));
    // A blocked port of outbound HTTP is blocked here too.
    assert!(!none.permits("93.184.216.34:25".parse().unwrap(), false));
    assert!(
        ConnectPolicy::default()
            .allowing_ports(vec![25])
            .permits("93.184.216.34:25".parse().unwrap(), false)
    );
}

#[tokio::test]
async fn the_allowlist_is_checked_on_the_address_connected_to_after_resolution() {
    let s = server(Mode::Answer).await;
    let port = s.addr.port();
    // A public-looking name that resolves to a private address: refused,
    // and nothing connects (the name is never resolved again by a driver).
    let rebinding = ConnectPolicy::default()
        .resolving_with(move |_, _| Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]));
    let deadline = far();
    assert_eq!(
        rebinding
            .connect("db.example.com", port, false, deadline)
            .await
            .unwrap_err(),
        ConnectFailure::Refused
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
    // Among several answers, only the allowed one is connected to, and it
    // is the address handed back for the cancel request.
    let mixed = opened(s.addr).resolving_with(move |_, _| {
        Ok(vec![
            SocketAddr::from(([169, 254, 169, 254], port)),
            SocketAddr::from(([10, 9, 9, 9], port)),
            SocketAddr::from(([127, 0, 0, 1], port)),
        ])
    });
    let (_stream, checked) = mixed.connect("db.test", port, true, far()).await.unwrap();
    assert_eq!(checked.addr(), s.addr);
    // Each connect resolves and checks again: a name whose answer moves to
    // a private address is refused on the next connect.
    let flips = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&flips);
    let moving = opened(s.addr).resolving_with(move |_, _| {
        let ip = if f.load(Ordering::SeqCst) {
            [10, 0, 0, 1]
        } else {
            [127, 0, 0, 1]
        };
        Ok(vec![SocketAddr::from((ip, port))])
    });
    assert!(moving.connect("db.test", port, true, far()).await.is_ok());
    flips.store(true, Ordering::SeqCst);
    assert_eq!(
        moving
            .connect("db.test", port, true, far())
            .await
            .unwrap_err(),
        ConnectFailure::Refused
    );
}

#[tokio::test]
async fn an_outbound_range_never_opens_a_connection() {
    // `--allow-outbound` is the egress policy's; the connect policy built
    // beside it has no range, so the same address is refused.
    let s = server(Mode::Answer).await;
    let egress = crate::egress::EgressPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    assert!(egress.permits(s.addr.ip()));
    let c = connectors_for(ConnectPolicy::default(), &plain_url(s.addr), 2);
    let e = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert_eq!(e, Failure::Unavailable(CONNECT_FAILED.into()));
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_call_reads_rows_and_resets_the_connection_before_reusing_it() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    for _ in 0..3 {
        let Answer::Rows(rows) = c.call("c", far(), "main", select(), None).await.unwrap() else {
            panic!("rows");
        };
        assert_eq!(
            format!("{:?}", rows.values),
            format!("{:?}", [[Value::Text("1".into())]])
        );
    }
    // One connection, reset after every call.
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
    let sql = s.seen.sql.lock().unwrap().clone();
    assert_eq!(
        sql,
        [
            "SELECT 1",
            "DISCARD ALL",
            "SELECT 1",
            "DISCARD ALL",
            "SELECT 1",
            "DISCARD ALL"
        ]
    );
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
}

#[tokio::test]
async fn a_batch_commits_only_after_its_answers_and_then_resets() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let work = Work::Batch(vec![
        Statement {
            sql: "INSERT INTO t VALUES (1)".into(),
            params: vec![],
            rows: false,
        },
        Statement {
            sql: "SET LOCAL statement_timeout = 100".into(),
            params: vec![],
            rows: false,
        },
    ]);
    let Answer::Batch(outcomes) = c.call("c", far(), "main", work, None).await.unwrap() else {
        panic!("batch");
    };
    assert_eq!(outcomes.len(), 2);
    let sql = s.seen.sql.lock().unwrap().clone();
    assert_eq!(
        sql,
        [
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "SET LOCAL statement_timeout = 100",
            "COMMIT",
            "DISCARD ALL"
        ]
    );
}

#[tokio::test]
async fn refused_statements_and_oversized_requests_send_nothing() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    for sql in [
        "BEGIN",
        "SET search_path = x",
        "LISTEN x",
        "COPY t FROM STDIN",
    ] {
        let work = Work::Exec(Statement {
            sql: sql.into(),
            params: vec![],
            rows: false,
        });
        assert!(matches!(
            c.call("c", far(), "main", work, None).await,
            Err(Failure::NotAllowed(_))
        ));
    }
    let big = Work::Exec(Statement {
        sql: "SELECT $1".into(),
        params: vec![Value::Text("x".repeat(super::pool::MAX_REQUEST))],
        rows: false,
    });
    assert_eq!(
        c.call("c", far(), "main", big, None).await.unwrap_err(),
        Failure::TooLarge
    );
    let many = Work::Batch(
        (0..=super::pool::MAX_STATEMENTS)
            .map(|_| Statement {
                sql: "SELECT 1".into(),
                params: vec![],
                rows: false,
            })
            .collect(),
    );
    assert_eq!(
        c.call("c", far(), "main", many, None).await.unwrap_err(),
        Failure::TooLarge
    );
    // A class not listed, a binding not declared.
    assert!(matches!(
        c.call("other", far(), "main", select(), None).await,
        Err(Failure::NotAllowed(_))
    ));
    assert!(matches!(
        c.call("c", far(), "nope", select(), None).await,
        Err(Failure::NotAllowed(_))
    ));
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn caps_are_enforced_while_reading() {
    // A row whose header claims 2 GiB: refused at its header, at once, not
    // after a timeout, and nothing of it is buffered.
    let s = server(Mode::HugeRow).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let started = std::time::Instant::now();
    let e = c.call("c", far(), "main", select(), Some(10_000)).await;
    assert_eq!(e.unwrap_err(), Failure::TooLarge);
    assert!(started.elapsed() < Duration::from_secs(5));
    // The connection is closed and the cancel sent.
    eventually("cancel after a cap", || {
        s.seen.cancels.load(Ordering::SeqCst) == 1
    })
    .await;
    eventually("closed after a cap", || {
        s.seen.open.load(Ordering::SeqCst) == 0
    })
    .await;

    // Rows that never end stop at the row cap (10 here).
    let s = server(Mode::EndlessRows).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let e = c.call("c", far(), "main", select(), Some(10_000)).await;
    assert_eq!(e.unwrap_err(), Failure::TooLarge);
    eventually("closed after the row cap", || {
        s.seen.open.load(Ordering::SeqCst) == 0
    })
    .await;
}

#[tokio::test]
async fn each_exit_path_answers_as_the_failure_list_says() {
    // Nothing listening: no byte can have left.
    let gone = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = gone.local_addr().unwrap();
    drop(gone);
    let c = connectors_for(opened(addr), &plain_url(addr), 2);
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    // Right after, the binding backs off: unavailable at once.
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );

    // The connection breaks once the call was sent: unknown outcome.
    let s = server(Mode::Cut).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    assert!(matches!(
        c.call("c", far(), "main", select(), None).await,
        Err(Failure::Unknown(_))
    ));

    // No answer in time: timeout, the cancel sent to the checked address,
    // the slot `closing` until it is answered, and the connection never
    // reused.
    let s = server(Mode::Stall).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    assert_eq!(
        c.call("c", far(), "main", select(), Some(200))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    eventually("the cancel", || s.seen.cancels.load(Ordering::SeqCst) == 1).await;
    eventually("closing ends", || c.counts("main") == Some((0, 0, 0))).await;
    let _ = c.call("c", far(), "main", select(), Some(200)).await;
    // Two sessions and two cancel connections: the first session was not
    // reused.
    eventually("a second session and its cancel", || {
        s.seen.cancels.load(Ordering::SeqCst) == 2
    })
    .await;
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 4);

    // A deadline already past: timeout, nothing opened.
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    assert_eq!(
        c.call("c", tokio::time::Instant::now(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_batch_cut_inside_leaves_nothing_committed() {
    // The event is stopped while its batch runs (its wall, its lease, a
    // trap): the call is dropped. The connection closes without COMMIT,
    // so the server rolls the batch back, and the cancel is sent.
    let s = server(Mode::Stall).await;
    let c = Arc::new(connectors_for(opened(s.addr), &plain_url(s.addr), 2));
    let work = Work::Batch(vec![Statement {
        sql: "INSERT INTO t VALUES (1)".into(),
        params: vec![],
        rows: false,
    }]);
    let call = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", work, None).await })
    };
    // The server has the batch's first message: the cut is inside it.
    eventually("the batch sent", || {
        s.seen.messages.load(Ordering::SeqCst) >= 1 && c.counts("main") == Some((0, 1, 0))
    })
    .await;
    call.abort();
    let _ = call.await;
    eventually("the cancel", || s.seen.cancels.load(Ordering::SeqCst) == 1).await;
    eventually("the session closed", || {
        s.seen.closed.load(Ordering::SeqCst) >= 1
    })
    .await;
    assert!(!s.seen.sql.lock().unwrap().iter().any(|q| q == "COMMIT"));
    eventually("the slot freed", || c.counts("main") == Some((0, 0, 0))).await;
}

#[tokio::test]
async fn connections_never_exceed_the_pool() {
    let s = server(Mode::Answer).await;
    let c = Arc::new(connectors_for(opened(s.addr), &plain_url(s.addr), 2));
    let calls: Vec<_> = (0..16)
        .map(|_| {
            let c = Arc::clone(&c);
            tokio::spawn(async move {
                let mut ok = 0;
                for _ in 0..5 {
                    if c.call("c", far(), "main", select(), None).await.is_ok() {
                        ok += 1;
                    }
                }
                ok
            })
        })
        .collect();
    let mut ok = 0;
    for call in calls {
        ok += call.await.unwrap();
    }
    assert!(ok > 0);
    assert!(s.seen.most_open.load(Ordering::SeqCst) <= 2);
    assert!(s.seen.accepted.load(Ordering::SeqCst) <= 2);
}

#[tokio::test]
async fn two_apps_never_share_a_connection() {
    let s = server(Mode::Answer).await;
    let url = plain_url(s.addr);
    let a = connectors_for(opened(s.addr), &url, 2);
    let b = connectors_for(opened(s.addr), &url, 2);
    a.call("c", far(), "main", select(), None).await.unwrap();
    b.call("c", far(), "main", select(), None).await.unwrap();
    a.call("c", far(), "main", select(), None).await.unwrap();
    b.call("c", far(), "main", select(), None).await.unwrap();
    // Same binding name, same URL: one connection each.
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
    assert_eq!(a.counts("main"), Some((1, 0, 0)));
    assert_eq!(b.counts("main"), Some((1, 0, 0)));
}

#[tokio::test]
async fn one_class_cannot_hold_the_whole_pool_it_shares() {
    let s = server(Mode::Stall).await;
    let c = Arc::new(AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opened(s.addr),
        BTreeMap::from([("main".to_owned(), plain_url(s.addr))]),
    ));
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        binding(2, &["c", "d"]),
    )]));
    let first = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(3000)).await })
    };
    eventually("one in use", || c.counts("main") == Some((0, 1, 0))).await;
    // Class c is at pool - 1: its second call waits, then is refused.
    assert_eq!(
        c.call("c", far(), "main", select(), Some(3000))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into())
    );
    first.abort();
}

#[tokio::test]
async fn a_plain_connection_never_gives_a_password_but_to_scram() {
    for mode in [Mode::Cleartext, Mode::Md5] {
        let s = server(mode).await;
        let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
        assert_eq!(
            c.call("c", far(), "main", select(), None)
                .await
                .unwrap_err(),
            Failure::Unavailable(CONNECT_FAILED.into()),
            "{mode:?}"
        );
        eventually("the server saw the end", || {
            s.seen.closed.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(s.seen.passwords.load(Ordering::SeqCst), 0, "{mode:?}");
    }
}

/// The secret [`Mode::LateError`]'s server reflects in its error.
const REFLECTED: &str = "reflected-pw-5e1";

/// #608: a server's error text never reaches the guest, which gets the
/// SQLSTATE and the node's text; the text goes to the node's log, with
/// the app and the binding.
#[tokio::test(flavor = "current_thread")]
async fn a_servers_error_text_goes_to_the_log_not_the_guest() {
    let s = server(Mode::LateError).await;
    // A password the text does not quote: one it quotes is replaced
    // (`the_bindings_password_is_replaced_in_a_logged_server_text`).
    let url = format!(
        "postgres://user:unquoted@{}:{}/db?sslmode=disable",
        s.addr.ip(),
        s.addr.port()
    );
    let c = connectors_for(opened(s.addr), &url, 2);
    let (e, logs) = logged(c.call("c", far(), "main", select(), None)).await;
    let wasmkeep_wit::wasmkeep::connect::postgres::Error::Sql(e) = e.unwrap_err().into_wit() else {
        panic!("not a SQL error");
    };
    assert_eq!(e.sqlstate, "23503");
    assert_eq!(e.detail, None);
    assert_eq!(
        e.message,
        "foreign key violation (integrity constraint violation); the server's text is in the \
         node's log"
    );
    let line = logs
        .lines()
        .find(|l| l.contains("the server answered an error"))
        .unwrap_or_else(|| panic!("no line: {logs}"));
    // Field names may come with colour codes: the values are checked.
    for part in [REFLECTED, "\"23503\"", "\"main\""] {
        assert!(line.contains(part), "{part}: {line}");
    }
    // Nor in the failure's own `Debug`, which a log line could print, nor
    // as `into_connect` passes it (a transaction's own error).
    let f = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert!(!format!("{f:?}").contains(REFLECTED), "{f:?}");
    let e = f.into_connect();
    assert!(!format!("{e:?}").contains(REFLECTED), "{e:?}");
}

/// #608 (review): a server error that quotes the binding's own password
/// (a guest's `SELECT` of it in a cast) has it replaced before the node
/// logs the text.
#[tokio::test]
async fn the_bindings_password_is_replaced_in_a_logged_server_text() {
    let s = server(Mode::LateError).await;
    let url = format!(
        "postgres://user:{REFLECTED}@{}:{}/db?sslmode=disable",
        s.addr.ip(),
        s.addr.port()
    );
    let c = connectors_for(opened(s.addr), &url, 2);
    let (e, logs) = logged(c.call("c", far(), "main", select(), None)).await;
    assert!(e.is_err());
    let line = logs
        .lines()
        .find(|l| l.contains("the server answered an error"))
        .unwrap_or_else(|| panic!("no line: {logs}"));
    assert!(!line.contains(REFLECTED), "{line}");
    assert!(line.contains("deferred password=<password>"), "{line}");
}

/// #608 (review): a transaction's error is checked against the password
/// of the pool it runs on, which a rotation retired, not the binding's
/// new one.
#[tokio::test]
async fn a_retired_pools_error_has_its_own_password_replaced() {
    let s = server(Mode::LateError).await;
    let b = server(Mode::Answer).await;
    let url = |password: &str, addr: SocketAddr| {
        format!(
            "postgres://user:{password}@{}:{}/db?sslmode=disable",
            addr.ip(),
            addr.port()
        )
    };
    let c = sealed_tx(
        "rotated-password",
        opening(&[s.addr, b.addr]),
        &url(REFLECTED, s.addr),
        5_000,
    );
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    c.set_sealed(BTreeMap::from([(
        "main".to_owned(),
        url("the-new-password", b.addr),
    )]));
    // The new pool, on the new URL.
    c.call("c", far(), "main", select(), None).await.unwrap();
    let (e, logs) = logged(tx.run(far(), tx_insert(1), None)).await;
    assert!(e.is_err());
    let line = logs
        .lines()
        .find(|l| l.contains("the server answered an error"))
        .unwrap_or_else(|| panic!("no line: {logs}"));
    assert!(!line.contains(REFLECTED), "{line}");
    assert!(line.contains("deferred password=<password>"), "{line}");
}

/// #608 (review): a guest chooses a server error's text (`SELECT
/// '<4 KiB>'::int`) and one event can fail many calls, so the node's lines
/// of that text are budgeted, per app and per process, with a count of
/// those dropped, and cut at [`crate::guest_log::MAX_LINE`] bytes once
/// escaped.
#[tokio::test(flavor = "current_thread")]
async fn server_error_lines_are_budgeted_and_cut_after_escaping() {
    let clock = crate::guest_log::stop_clock();
    let c = connectors_for(opened(dead(1)), &plain_url(dead(1)), 2);
    // A control character takes six bytes escaped (`\u0001`).
    let f = Failure::Sql(super::PgError::postgres(
        "22P02",
        &"\u{1}".repeat(4000),
        None,
    ));
    let ((), logs) = logged(async {
        for _ in 0..1_000 {
            c.log_server_error(&f, "main");
        }
    })
    .await;
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("the server answered an error"))
        .collect();
    let burst = 2 * super::server_error::APP_RATE as usize;
    assert_eq!(
        lines.len(),
        burst,
        "the stopped clock must not refill the burst"
    );
    for line in &lines {
        let escaped = line.matches("\\u0001").count() * 6;
        assert!(
            escaped > crate::guest_log::MAX_LINE - 12 && escaped <= crate::guest_log::MAX_LINE,
            "{escaped} bytes of escapes"
        );
    }
    // Once the budget refills, the next line says how many were dropped.
    clock.advance(Duration::from_millis(200));
    let ((), logs) = logged(async { c.log_server_error(&f, "main") }).await;
    let dropped = 1_000 - lines.len();
    assert!(
        logs.contains("not logged: over the rate") && logs.contains(&dropped.to_string()),
        "{logs}"
    );
}

/// The binding's password [`reflecting_redis`] quotes in its errors.
const REDIS_PW: &str = "redis-reflected-pw-71c";
/// Text [`reflecting_redis`] quotes besides the password: the operator's.
const REDIS_OTHER: &str = "other-secret-3d9";

/// A Redis that quotes the binding's password, and more, in every error
/// it answers: a whole reply (`GET`), an error inside an array
/// (`LRANGE`), a command refused while queueing (`BAD`) and one failing
/// inside `EXEC` (`GET` again).
fn reflecting_redis(listener: TcpListener) {
    let said = format!("pw={REDIS_PW} host=10.0.0.7 other={REDIS_OTHER}");
    let mut queued: Option<Vec<Vec<u8>>> = None;
    redis_answering(listener, move |args: &[Vec<u8>]| {
        let first = args[0].to_ascii_uppercase();
        let error = |word: &str| format!("-{word} {said}\r\n").into_bytes();
        if let Some(block) = queued.as_mut()
            && first != b"EXEC"
        {
            block.push(first.clone());
            return if first == b"BAD" {
                error("ERR unknown command")
            } else {
                b"+QUEUED\r\n".to_vec()
            };
        }
        match first.as_slice() {
            b"MIGRATE" | b"CLUSTER" => {
                b"-NOPERM User u has no permissions to run the 'migrate' command\r\n".to_vec()
            }
            b"GET" => error("WRONGTYPE"),
            b"LRANGE" => {
                let mut out = b"*2\r\n:1\r\n".to_vec();
                out.extend(error("ERR inner"));
                out
            }
            b"MULTI" => {
                queued = Some(Vec::new());
                b"+OK\r\n".to_vec()
            }
            b"EXEC" => {
                let block = queued.take().unwrap_or_default();
                if block.iter().any(|c| c == b"BAD") {
                    return error("EXECABORT Transaction discarded");
                }
                let mut out = format!("*{}\r\n", block.len()).into_bytes();
                for c in &block {
                    out.extend(if c == b"GET" {
                        error("WRONGTYPE")
                    } else {
                        b"+OK\r\n".to_vec()
                    });
                }
                out
            }
            _ => b"+OK\r\n".to_vec(),
        }
    });
}

/// Connectors whose binding `main` is a Redis at `addr`, with `password`,
/// under caps of `nodes` and `bytes`.
fn redis_connectors(
    app: &str,
    addr: SocketAddr,
    password: &str,
    (nodes, bytes): (u64, u64),
) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", app),
        opened(addr),
        BTreeMap::new(),
    );
    let mut b = binding(2, &["c"]);
    b.kind = "redis".into();
    b.max_rows = nodes;
    b.max_bytes = bytes;
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    let auth = if password.is_empty() {
        String::new()
    } else {
        format!(":{password}@")
    };
    c.set_sealed(BTreeMap::from([(
        "main".to_owned(),
        format!("redis://{auth}{}:{}", addr.ip(), addr.port()),
    )]));
    c
}

fn redis_args(words: &[&str]) -> Vec<Vec<u8>> {
    words.iter().map(|w| w.as_bytes().to_vec()).collect()
}

/// #808: no text a Redis server writes into an error reaches the guest,
/// wherever the error is: `command`'s `server` error, a `pipeline`'s or
/// an `atomic`'s result, an error inside a reply's array, an `atomic`
/// refused while queueing. The guest gets the error's first word and the
/// node's text; the server's text goes to the node's log, the binding's
/// password replaced.
#[tokio::test(flavor = "current_thread")]
async fn a_redis_servers_error_text_goes_to_the_log_not_the_guest() {
    use wasmkeep_wit::wasmkeep::connect::redis as wit_redis;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    reflecting_redis(listener);
    let c = redis_connectors("redis-reflect", addr, REDIS_PW, (100, 1 << 16));
    let clean = |what: &str, text: &str| {
        assert!(
            !text.contains(REDIS_PW) && !text.contains(REDIS_OTHER) && !text.contains("10.0.0.7"),
            "{what}: {text}"
        );
    };
    let run = |work: Work| c.call("c", far(), "main", work, None);
    let (got, logs) = logged(async {
        let command = run(Work::Command(redis_args(&["GET", "k"]))).await;
        let piped = run(Work::Pipeline(vec![
            redis_args(&["GET", "k"]),
            redis_args(&["SET", "k", "v"]),
        ]))
        .await;
        let nested = run(Work::Command(redis_args(&["LRANGE", "k", "0", "-1"]))).await;
        let block = run(Work::Atomic(vec![
            redis_args(&["SET", "k", "v"]),
            redis_args(&["GET", "k"]),
        ]))
        .await;
        let refused = run(Work::Atomic(vec![
            redis_args(&["SET", "k", "v"]),
            redis_args(&["BAD"]),
        ]))
        .await;
        (command, piped, nested, block, refused)
    })
    .await;
    let (command, piped, nested, block, refused) = got;
    // `command`: the `server` error, its word kept.
    let f = command.unwrap_err();
    clean("command's failure", &format!("{f:?}"));
    let wit_redis::Error::Server(e) = f.into_redis() else {
        panic!("not a server error");
    };
    clean("command", &e);
    assert!(e.starts_with("WRONGTYPE "), "{e}");
    assert!(e.ends_with("the server's text is in the node's log"), "{e}");
    // A pipeline's and a block's own results.
    let piped = super::replies(piped.unwrap());
    let e = piped[0].as_ref().unwrap_err();
    clean("pipeline", e);
    assert!(e.starts_with("WRONGTYPE "), "{e}");
    let block = super::replies(block.unwrap());
    let e = block[1].as_ref().unwrap_err();
    clean("atomic", e);
    assert!(e.starts_with("WRONGTYPE "), "{e}");
    // An error inside an array.
    let nested = super::reply(nested.unwrap());
    let Some(wit_redis::Node::Error(e)) = nested.nodes.get(2) else {
        panic!("{nested:?}");
    };
    clean("nested", e);
    assert!(e.starts_with("ERR "), "{e}");
    // A block refused while queueing: the node's text, the word kept.
    let e = format!("{:?}", refused.unwrap_err().into_connect());
    clean("refused block", &e);
    assert!(
        e.contains("NotAllowed") && e.contains("command 1 was refused while queueing: ERR "),
        "{e}"
    );
    // The log has each text, with the app and the binding, the password
    // replaced.
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("the server answered an error"))
        .collect();
    assert_eq!(lines.len(), 5, "{logs}");
    for line in &lines {
        assert!(!line.contains(REDIS_PW), "{line}");
        assert!(
            line.contains("pw=<password>")
                && line.contains(REDIS_OTHER)
                && line.contains("\"main\""),
            "{line}"
        );
    }
    assert!(lines.iter().any(|l| l.contains("WRONGTYPE")), "{logs}");
}

/// #808: a guest chooses much of a Redis error's text (`GET` on a key it
/// filled, a script's `error_reply`) and one pipeline can answer a
/// hundred errors, so the node's lines of it go through the same budget
/// as SQL's: per app and per process, a count of those dropped, each cut
/// at [`crate::guest_log::MAX_LINE`] bytes once escaped.
#[tokio::test(flavor = "current_thread")]
async fn redis_error_lines_go_through_the_log_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // A control character takes six bytes escaped (`\u0001`).
    let text = format!("-ERR {}\r\n", "\u{1}".repeat(4000)).into_bytes();
    redis_answering(listener, move |args: &[Vec<u8>]| {
        if args[0].eq_ignore_ascii_case(b"GET") {
            text.clone()
        } else if args[0].eq_ignore_ascii_case(b"PING") {
            b"+PONG\r\n".to_vec()
        } else {
            b"+OK\r\n".to_vec()
        }
    });
    let c = redis_connectors("redis-budget", addr, "", (1_000, 1 << 20));
    let pipeline = || Work::Pipeline((0..100).map(|_| redis_args(&["GET", "k"])).collect());
    let started = std::time::Instant::now();
    let (answers, logs) = logged(async {
        let mut answers = Vec::new();
        for _ in 0..10 {
            answers.push(c.call("c", far(), "main", pipeline(), None).await);
        }
        answers
    })
    .await;
    for a in answers {
        for r in super::replies(a.unwrap()) {
            let e = r.unwrap_err();
            assert!(!e.contains('\u{1}'), "{e:?}");
        }
    }
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("the server answered an error"))
        .collect();
    // The burst, and what the rate refilled while the calls ran.
    let refilled = started.elapsed().as_secs_f64() * f64::from(super::server_error::APP_RATE);
    let burst = 2 * super::server_error::APP_RATE as usize + refilled.ceil() as usize;
    assert!(
        !lines.is_empty() && lines.len() <= burst + 1,
        "{} lines of 1000",
        lines.len()
    );
    for line in &lines {
        let escaped = line.matches("\\u0001").count() * 6;
        assert!(
            escaped > crate::guest_log::MAX_LINE - 12 && escaped <= crate::guest_log::MAX_LINE,
            "{escaped} bytes of escapes"
        );
    }
    // Once the budget refills, the next line says how many were dropped
    // since the last count: every text is logged or counted.
    std::thread::sleep(Duration::from_millis(200));
    let single = Work::Command(redis_args(&["GET", "k"]));
    let (_, last) = logged(c.call("c", far(), "main", single, None)).await;
    assert!(last.contains("not logged: over the rate"), "{last}");
    let counted: usize = [logs.as_str(), last.as_str()]
        .iter()
        .flat_map(|l| l.lines())
        .filter(|l| l.contains("not logged: over the rate"))
        .map(|l| {
            // `connection main: <n> server error texts not logged` (field
            // names may come with colour codes; the message does not).
            let n = l.split("connection main: ").nth(1).unwrap();
            n.split(' ').next().unwrap().parse::<usize>().unwrap()
        })
        .sum();
    assert_eq!(counted, 1_000 - lines.len(), "{last}");
}

/// Captures what the node logs while `f` runs.
async fn logged<F: std::future::Future>(f: F) -> (F::Output, String) {
    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Buf::default();
    let writer = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let out = f.await;
    drop(guard);
    let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    (out, text)
}

#[tokio::test(flavor = "current_thread")]
async fn the_url_is_in_no_log_line_metric_or_error() {
    const USER: &str = "sentineluser7c1";
    const PASSWORD: &str = "sentinelpass9f2";
    const HOST: &str = "sentinelhost4b8.test";
    const DATABASE: &str = "sentineldb3e5";
    const HOST2: &str = "sentinelalt6d1.test";
    let sentinels = [USER, PASSWORD, HOST, HOST2, DATABASE];
    let mut errors = Vec::new();
    let mut logs = String::new();
    // A name that resolves to an address the policy refuses, one that
    // answers with an authentication the host will not give, and one with
    // a URL the host refuses to open.
    for (mode, opened_range) in [
        (Mode::Answer, false),
        (Mode::Cleartext, true),
        (Mode::Stall, true),
    ] {
        let s = server(mode).await;
        let port = s.addr.port();
        let policy = if opened_range {
            opened(s.addr)
        } else {
            ConnectPolicy::default()
        }
        .resolving_with(move |_, _| Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]));
        let url = format!("postgres://{USER}:{PASSWORD}@{HOST}:{port}/{DATABASE}?sslmode=disable");
        let c = connectors_for(policy, &url, 2);
        let (result, text) = logged(c.call("c", far(), "main", select(), Some(300))).await;
        errors.push(format!("{:?}", result.as_ref().unwrap_err()));
        errors.push(format!("{:?}", result.unwrap_err().into_wit()));
        errors.push(format!("{c:?}"));
        logs.push_str(&text);
    }
    let bad = connectors_for(
        ConnectPolicy::default(),
        &format!("postgres://{USER}:{PASSWORD}@{HOST}/{DATABASE}?options=-c"),
        2,
    );
    let (result, text) = logged(bad.call("c", far(), "main", select(), None)).await;
    errors.push(format!("{:?}", result.unwrap_err()));
    logs.push_str(&text);
    // A list of hosts: the first refuses the connection, the second is
    // refused by the policy. Neither name is told.
    let s = server(Mode::Answer).await;
    let held = closed_port().await;
    let (port, down) = (s.addr.port(), held.port());
    let policy = ConnectPolicy::allowing(vec![format!("127.0.0.1:{down}").parse().unwrap()])
        .resolving_with(move |_, p| Ok(vec![SocketAddr::from(([127, 0, 0, 1], p))]));
    let listed = connectors_for(
        policy,
        &format!(
            "postgres://{USER}:{PASSWORD}@{HOST}:{down},{HOST2}:{port}/{DATABASE}?sslmode=disable"
        ),
        2,
    );
    let (result, text) = logged(listed.call("c", far(), "main", select(), None)).await;
    errors.push(format!("{:?}", result.unwrap_err()));
    errors.push(format!("{listed:?}"));
    logs.push_str(&text);
    let metrics = crate::metrics::render(crate::metrics::Gauges::default());
    for sentinel in sentinels {
        assert!(!logs.contains(sentinel), "{sentinel} logged:\n{logs}");
        assert!(!metrics.contains(sentinel), "{sentinel} in the metrics");
        for e in &errors {
            assert!(!e.contains(sentinel), "{sentinel} in {e}");
        }
    }
    // The failures were seen: logged by binding and cause, counted.
    assert!(
        logs.contains("connection main could not be opened"),
        "{logs}"
    );
    assert!(metrics.contains("wasmkeep_connect_connects_total"));
    let wit = Failure::Unavailable(CONNECT_FAILED.into()).into_wit();
    assert!(matches!(
        wit,
        Error::Connect(ConnectError::Unavailable(m)) if m == CONNECT_FAILED
    ));
}

#[test]
fn leading_separators_and_carriage_returns_do_not_hide_a_keyword() {
    for sql in [
        ";COMMIT",
        " ; COMMIT",
        "--x\rCOMMIT",
        "/* c */;PREPARE TRANSACTION 'orphan'",
        "\"COMMIT\"",
        "\u{a0}COMMIT",
    ] {
        assert!(super::sql::refused(sql, true).is_some(), "{sql:?}");
        assert!(super::sql::refused(sql, false).is_some(), "{sql:?}");
    }
    assert!(super::sql::refused("(SELECT 1)", false).is_none());
    assert!(super::sql::refused("--x\rSELECT 1", false).is_none());
    // Every white space PostgreSQL knows separates words.
    for space in [' ', '\t', '\n', '\r', '\x0b', '\x0c'] {
        for sql in [
            format!("{space}COMMIT"),
            format!("PREPARE{space}TRANSACTION 'a'"),
        ] {
            assert!(super::sql::refused(&sql, true).is_some(), "{sql:?}");
        }
        let sql = format!("{space}SET{space}LOCAL{space}work_mem = '1MB'");
        assert!(super::sql::refused(&sql, true).is_none(), "{sql:?}");
    }
}

#[test]
fn an_opened_range_keeps_the_blocked_ports() {
    let open = ConnectPolicy::allowing(vec!["10.0.0.0/8".parse().unwrap()]);
    assert!(!open.permits("10.0.0.5:25".parse().unwrap(), false));
    assert!(!open.permits("10.0.0.5:25".parse().unwrap(), true));
    assert!(open.permits("10.0.0.5:5432".parse().unwrap(), true));
    let lifted =
        ConnectPolicy::allowing(vec!["10.0.0.0/8".parse().unwrap()]).allowing_ports(vec![25]);
    assert!(lifted.permits("10.0.0.5:25".parse().unwrap(), true));
}

#[tokio::test]
async fn a_scram_exchange_must_end_with_the_servers_proof() {
    let s = server(Mode::SaslSkip).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
}

#[tokio::test]
async fn a_cancel_that_cannot_be_sent_keeps_the_slot_closing() {
    // No cancel key: the slot stays `closing` until the statement's own
    // timeout (here the event's wall, 300 ms, plus a second) has passed.
    let s = server(Mode::NoKey).await;
    let c = connectors_for(
        opened(s.addr).with_max_call(Duration::from_millis(300)),
        &plain_url(s.addr),
        2,
    );
    assert_eq!(
        c.call("c", far(), "main", select(), Some(100))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(c.counts("main"), Some((0, 0, 1)), "still closing");
    eventually("closing ends", || c.counts("main") == Some((0, 0, 0))).await;
}

#[tokio::test]
async fn a_lost_commit_answer_is_an_unknown_outcome_never_too_large() {
    let s = server(Mode::HugeCommit).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let work = Work::Batch(vec![Statement {
        sql: "INSERT INTO t VALUES (1)".into(),
        params: vec![],
        rows: false,
    }]);
    let e = c.call("c", far(), "main", work, None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::Unknown(m) if m.contains("COMMIT")),
        "{e:?}"
    );
}

#[tokio::test]
async fn a_waiter_dropped_while_it_waits_leaves_no_count() {
    let s = server(Mode::Stall).await;
    let c = Arc::new(connectors_for(opened(s.addr), &plain_url(s.addr), 1));
    let holder = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(5000)).await })
    };
    eventually("one in use", || c.counts("main") == Some((0, 1, 0))).await;
    // Four waiters, the most a pool of one takes, dropped while waiting.
    for _ in 0..3 {
        let waiters: Vec<_> = (0..4)
            .map(|_| {
                let c = Arc::clone(&c);
                tokio::spawn(async move { c.call("c", far(), "main", select(), Some(5000)).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(100)).await;
        for w in waiters {
            w.abort();
            let _ = w.await;
        }
    }
    assert_eq!(c.waiting("main"), Some(0));
    holder.abort();
}

#[tokio::test]
async fn a_huge_connect_timeout_does_not_overflow_the_deadline() {
    let s = server(Mode::Answer).await;
    let url = format!("{}&connect_timeout=18446744073709551615", plain_url(s.addr));
    let c = connectors_for(opened(s.addr), &url, 2);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
}

#[tokio::test]
async fn a_dropped_call_is_counted_as_an_unknown_outcome() {
    let s = server(Mode::Stall).await;
    // Labels of its own: other tests count under the shared ones.
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "dropped-call"),
        opened(s.addr),
        BTreeMap::from([("main".to_owned(), plain_url(s.addr))]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(2, &["c"]))]));
    let c = Arc::new(c);
    let call = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), None).await })
    };
    eventually("in use", || c.counts("main") == Some((0, 1, 0))).await;
    call.abort();
    let _ = call.await;
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    assert!(
        page.lines()
            .any(|l| l.starts_with("wasmkeep_connect_calls_total{")
                && l.contains("app=\"dropped-call\"")
                && l.contains("outcome=\"unknown_outcome\"")
                && l.ends_with(" 1")),
        "{page}"
    );
}

#[tokio::test]
async fn closing_slots_count_against_their_class() {
    // A shared pool of two: class c times out twice while its cancels are
    // not answered (no key), so both slots are closing for c; class d still
    // has its slot, and c gets none.
    let s = server(Mode::NoKey).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opened(s.addr).with_max_call(Duration::from_secs(3)),
        BTreeMap::from([("main".to_owned(), plain_url(s.addr))]),
    );
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        binding(2, &["c", "d"]),
    )]));
    assert_eq!(
        c.call("c", far(), "main", select(), Some(100))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(c.counts("main"), Some((0, 0, 1)));
    // Class c is at pool - 1 with its closing slot: refused.
    assert_eq!(
        c.call("c", far(), "main", select(), Some(300))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into())
    );
    // Class d takes the other slot.
    assert_eq!(
        c.call("d", far(), "main", select(), Some(100))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(c.counts("main"), Some((0, 0, 2)));
}

#[tokio::test]
async fn an_app_holds_at_most_its_part_of_the_calls_in_flight() {
    // 256 apps in the process: each holds one call at a time.
    let s = server(Mode::Stall).await;
    let c = Arc::new(connectors_for(
        opened(s.addr).one_of(256),
        &plain_url(s.addr),
        4,
    ));
    let first = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(5000)).await })
    };
    eventually("one in use", || c.counts("main") == Some((0, 1, 0))).await;
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable("node busy".into())
    );
    first.abort();
}

#[tokio::test]
async fn a_single_statement_failing_at_its_implicit_commit_is_an_error() {
    // The completion arrives, then an error before ReadyForQuery (a
    // deferred constraint at the sync): the call fails with it.
    let s = server(Mode::LateError).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let e = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Failure::Sql(sql) if sql.sqlstate == "23503"),
        "{e:?}"
    );
    // The completion arrives, then the connection breaks before
    // ReadyForQuery: the commit's outcome is unknown, never success.
    let s = server(Mode::CutAfterComplete).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let e = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert!(matches!(e, Failure::Unknown(_)), "{e:?}");
}

fn tls_fixture(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/support/tls")
        .join(name)
}

/// A server that accepts TLS with the test CA's `localhost` certificate,
/// then answers as [`Mode::Answer`].
async fn tls_server() -> Server {
    use rustls::pki_types::pem::PemObject as _;
    let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls::pki_types::CertificateDer::pem_file_iter(tls_fixture("localhost.pem"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key =
        rustls::pki_types::PrivateKeyDer::from_pem_file(tls_fixture("localhost.key")).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Seen::default());
    let s = Arc::clone(&seen);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (s, acceptor) = (Arc::clone(&s), acceptor.clone());
            tokio::spawn(async move {
                // SSLRequest: 8 bytes, then 'S'.
                let mut request = [0u8; 8];
                if socket.read_exact(&mut request).await.is_err() {
                    return;
                }
                if socket.write_all(b"S").await.is_err() {
                    return;
                }
                let Ok(mut tls) = acceptor.accept(socket).await else {
                    return;
                };
                s.accepted.fetch_add(1, Ordering::SeqCst);
                let _ = run_session(&mut tls, Mode::Answer, &s).await;
            });
        }
    });
    Server { addr, seen }
}

#[tokio::test]
async fn tls_is_verified_against_the_urls_host_and_the_trusted_roots() {
    let s = tls_server().await;
    let port = s.addr.port();
    let ca = crate::egress::read_ca_file(&tls_fixture("ca.pem")).unwrap();
    let to_loopback = move |_: &str, _: u16| Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]);
    let url = |host: &str| format!("postgres://user:pw@{host}:{port}/db");
    // The certificate's name, the CA trusted: it works.
    let c = connectors_for(
        opened(s.addr)
            .trusting(ca.clone())
            .resolving_with(to_loopback),
        &url("localhost"),
        2,
    );
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    // Another name for the same address: refused.
    let c = connectors_for(
        opened(s.addr).trusting(ca).resolving_with(to_loopback),
        &url("db.test"),
        2,
    );
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    // The CA not trusted: refused.
    let c = connectors_for(
        opened(s.addr).resolving_with(to_loopback),
        &url("localhost"),
        2,
    );
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    assert_eq!(
        s.seen.accepted.load(Ordering::SeqCst),
        1,
        "one handshake passed"
    );
}

#[tokio::test]
async fn a_connect_cut_by_the_callers_deadline_is_not_a_failed_connect() {
    // Class c loops with a 1 ms timeout against a server whose handshake
    // takes 300 ms; the front shares the binding. No backoff: the front
    // is served, and the connection c's calls started went idle.
    let s = server(Mode::SlowHello).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "deadline-cut"),
        opened(s.addr),
        BTreeMap::from([("main".to_owned(), plain_url(s.addr))]),
    );
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        binding(3, &["c", "_front"]),
    )]));
    for _ in 0..5 {
        let e = c
            .call("c", far(), "main", select(), Some(1))
            .await
            .unwrap_err();
        assert!(matches!(e, Failure::Unavailable(_)), "{e:?}");
    }
    assert!(
        c.call("_front", far(), "main", select(), None)
            .await
            .is_ok()
    );
    eventually("the cut connect went idle", || {
        c.counts("main")
            .is_some_and(|(idle, in_use, _)| idle >= 1 && in_use == 0)
    })
    .await;
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    assert!(
        !page.lines().any(|l| l.contains("app=\"deadline-cut\"")
            && l.starts_with("wasmkeep_connect_connects_total{")
            && !l.contains("outcome=\"ok\"")),
        "{page}"
    );
}

#[tokio::test]
async fn rotation_under_load_stays_within_the_bindings_pool() {
    // A pool of 2, sockets to spare. Two calls stall on the first URL and
    // the URL changes: the binding's two slots are still the first
    // generation's, so a call on the second URL waits, and is refused, with
    // nothing opened (#595). Once the first generation's calls end and
    // their slots leave `closing`, the newest URL gets them.
    let s = server(Mode::Stall).await;
    let c = Arc::new(AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opened(s.addr).with_sockets(8),
        BTreeMap::new(),
    ));
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(2, &["c"]))]));
    let url = |name: &str| format!("{}&application_name={name}", plain_url(s.addr));
    let stall = |c: &Arc<AppConnectors>| {
        let c = Arc::clone(c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(10_000)).await })
    };
    c.set_sealed(BTreeMap::from([("main".to_owned(), url("one"))]));
    let first = [stall(&c), stall(&c)];
    eventually("two open", || s.seen.open.load(Ordering::SeqCst) == 2).await;
    c.set_sealed(BTreeMap::from([("main".to_owned(), url("two"))]));
    assert_eq!(
        c.call("c", far(), "main", select(), Some(3_000))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into()),
        "the old generation's slots count"
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2, "nothing opened");
    // A second rotation, and a deploy that changes the pool's size, each
    // a new generation: still the binding's one count.
    c.set_sealed(BTreeMap::from([("main".to_owned(), url("three"))]));
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(3, &["c"]))]));
    let third = stall(&c);
    eventually("one more open", || s.seen.open.load(Ordering::SeqCst) == 3).await;
    assert_eq!(
        c.call("c", far(), "main", select(), Some(3_000))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into()),
        "three in use across the generations"
    );
    // The first generation's calls end: closed, cancelled, and their slots
    // free once the cancels were answered. A call of the newest generation
    // then gets one.
    for call in first {
        call.abort();
        let _ = call.await;
    }
    eventually("the cancels answered", || {
        s.seen.cancels.load(Ordering::SeqCst) == 2
    })
    .await;
    assert_eq!(
        c.call("c", far(), "main", select(), Some(1_500))
            .await
            .unwrap_err(),
        Failure::Timeout,
        "sent on a new connection"
    );
    assert!(
        s.seen.most_open.load(Ordering::SeqCst) <= 4,
        "three, and one cancel at a time: {}",
        s.seen.most_open.load(Ordering::SeqCst)
    );
    third.abort();
}

#[tokio::test]
async fn a_waiter_of_the_new_generation_is_woken_by_the_old_ones_slot() {
    // A pool of 1, its connection stalled on the first URL; the URL
    // changes and a call waits on the new pool. The old call ends within
    // the wait: the waiter takes the freed slot, not `pool busy`.
    let s = server(Mode::Answer).await;
    let c = Arc::new(AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opened(s.addr),
        BTreeMap::new(),
    ));
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(1, &["c"]))]));
    let url = |name: &str| format!("{}&application_name={name}", plain_url(s.addr));
    c.set_sealed(BTreeMap::from([("main".to_owned(), url("one"))]));
    c.call("c", far(), "main", select(), None).await.unwrap();
    // The idle one is closed at the rotation; take the slot with a lend
    // instead, which stays in use until given back.
    let (lent, ..) = c.lend("c", far(), "main", None).await.unwrap();
    c.set_sealed(BTreeMap::from([("main".to_owned(), url("two"))]));
    let waiter = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), None).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    lent.give_back(true);
    assert!(waiter.await.unwrap().is_ok(), "woken by the old slot");
    assert!(s.seen.most_open.load(Ordering::SeqCst) <= 1);
}

#[tokio::test]
async fn a_binding_removed_while_its_calls_run_keeps_their_slots_counted() {
    // The binding leaves the deployed version and comes back while two
    // calls still run on its retired pool: they still count.
    let s = server(Mode::Stall).await;
    let c = Arc::new(connectors_for(opened(s.addr), &plain_url(s.addr), 2));
    let stall = |c: &Arc<AppConnectors>| {
        let c = Arc::clone(c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(10_000)).await })
    };
    let first = [stall(&c), stall(&c)];
    eventually("two open", || s.seen.open.load(Ordering::SeqCst) == 2).await;
    c.set_bindings(BTreeMap::new());
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(2, &["c"]))]));
    assert_eq!(
        c.call("c", far(), "main", select(), Some(3_000))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into()),
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
    for call in first {
        call.abort();
    }
}

/// ADR 0055, section 8: a node whose bound for a binding with a total is 0
/// (no claim confirmed yet, or no part) opens nothing and answers every
/// call and every `begin` at once with `unavailable("no pool share")`.
#[tokio::test]
async fn a_bound_of_0_answers_no_pool_share_and_opens_nothing() {
    let s = server(Mode::Answer).await;
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(4, &["c"]), 8),
        true,
    );
    assert_eq!(c.bound("main"), Some(0), "no claim confirmed at a start");
    let started = std::time::Instant::now();
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable("no pool share".into())
    );
    assert!(started.elapsed() < Duration::from_millis(500), "no wait");
    assert_eq!(
        c.lend("c", far(), "main", None).await.err(),
        Some(Failure::Unavailable("no pool share".into()))
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    assert!(
        page.lines()
            .any(|l| l.starts_with("wasmkeep_connect_no_share_total{")
                && l.contains("tenant=\"t\",app=\"a\",binding=\"main\"")),
        "{page}"
    );
    // A confirmed claim: calls go through.
    c.set_bound("main", 2);
    c.call("c", far(), "main", select(), None).await.unwrap();
}

/// ADR 0055, section 1: the node's bound is its confirmed claim within
/// its ceiling (`pool`); a lowered bound takes effect at once, and the
/// connections in use past it close as their calls end.
#[tokio::test]
async fn the_bound_holds_the_binding_and_a_lowering_closes_as_calls_end() {
    let s = server(Mode::Stall).await;
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(4, &["c"]), 12),
        true,
    );
    c.set_bound("main", 2);
    let stall = |c: &Arc<AppConnectors>| {
        let c = Arc::clone(c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(10_000)).await })
    };
    let first = [stall(&c), stall(&c)];
    eventually("two open", || s.seen.open.load(Ordering::SeqCst) == 2).await;
    assert_eq!(
        c.call("c", far(), "main", select(), Some(3_000))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into()),
        "the bound, not the pool of 4"
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
    assert_eq!(c.held("main"), 2);
    // Lowered under the calls: none is cut, none more opens.
    c.set_bound("main", 1);
    assert_eq!(c.bound("main"), Some(1));
    assert_eq!(c.held("main"), 2, "what is in use stays until it ends");
    for call in first {
        call.abort();
        let _ = call.await;
    }
    eventually("closed down to the bound", || c.held("main") == 0).await;
    assert!(s.seen.most_open.load(Ordering::SeqCst) <= 3);
}

/// ADR 0055, sections 1 and 9: a node outside a cluster has the whole
/// total, within its ceiling.
#[tokio::test]
async fn a_node_alone_has_the_whole_total_within_its_pool() {
    let s = server(Mode::Stall).await;
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(5, &["c"]), 3),
        false,
    );
    assert_eq!(c.bound("main"), Some(3));
    let stall = |c: &Arc<AppConnectors>| {
        let c = Arc::clone(c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), Some(10_000)).await })
    };
    let calls = [stall(&c), stall(&c), stall(&c)];
    eventually("three open", || s.seen.open.load(Ordering::SeqCst) == 3).await;
    assert_eq!(
        c.call("c", far(), "main", select(), Some(3_000))
            .await
            .unwrap_err(),
        Failure::Unavailable("pool busy".into())
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 3);
    for call in calls {
        call.abort();
    }
    // A ceiling below the total caps it.
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(2, &["c"]), 30),
        false,
    );
    assert_eq!(c.bound("main"), Some(2));
}

/// ADR 0055, section 9 and its tests: with a bound of 3, two transactions
/// are lent and a third `begin` is refused; a lowering to 1 during them
/// closes the first at its end and keeps the second idle.
#[tokio::test]
async fn transactions_stay_inside_the_nodes_claim() {
    let s = server(Mode::Answer).await;
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(8, &["c"]), 12),
        true,
    );
    c.set_bound("main", 3);
    let (one, ..) = c.lend("c", far(), "main", None).await.unwrap();
    let (two, ..) = c.lend("c", far(), "main", None).await.unwrap();
    let third = c.lend("c", far(), "main", Some(500)).await.err().unwrap();
    assert!(
        matches!(&third, Failure::Unavailable(why) if why.starts_with("pool busy")),
        "{third:?}"
    );
    // Calls outside transactions keep the bound's last connection.
    c.call("c", far(), "main", select(), None).await.unwrap();
    c.set_bound("main", 1);
    one.give_back(true);
    assert_eq!(
        c.held("main"),
        1,
        "past the lowered bound: closed at its end"
    );
    two.give_back(true);
    assert_eq!(c.counts("main"), Some((1, 0, 0)), "within it: idle");
    assert_eq!(c.held("main"), 1);
}

/// ADR 0055, section 4: a lapsed lease holds a bound of 0 on every binding
/// with a total, and closes its idle connections at once.
#[tokio::test]
async fn a_lapsed_lease_closes_the_pools_of_a_binding_with_a_total() {
    let s = server(Mode::Answer).await;
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(4, &["c"]), 12),
        true,
    );
    c.set_bound("main", 4);
    c.call("c", far(), "main", select(), None).await.unwrap();
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    c.lease_lapsed();
    assert_eq!(c.bound("main"), Some(0));
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
    assert_eq!(c.held("main"), 0);
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable("no pool share".into())
    );
}

/// ADR 0055, section 4: a checkout on a binding with a total verifies the
/// node's lease first, before its lapse is even noticed; a binding without
/// a total does not ask.
#[tokio::test]
async fn a_checkout_verifies_the_lease_first() {
    let s = server(Mode::Answer).await;
    let valid = Arc::new(AtomicBool::new(true));
    let c = connectors_with_total(
        opened(s.addr),
        &plain_url(s.addr),
        with_total(binding(4, &["c"]), 12),
        true,
    );
    let seen = Arc::clone(&valid);
    c.set_lease_check(Arc::new(move || seen.load(Ordering::SeqCst)));
    c.set_bound("main", 4);
    c.call("c", far(), "main", select(), None).await.unwrap();
    valid.store(false, Ordering::SeqCst);
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable("no pool share".into())
    );
    valid.store(true, Ordering::SeqCst);
    c.call("c", far(), "main", select(), None).await.unwrap();
}

/// A deploy that adds a total under a running cluster node: the bound is
/// what it holds now, never above, until the claims task confirms more
/// (ADR 0055, section 6); one that removes it goes back to `pool`.
#[tokio::test]
async fn a_total_added_by_a_deploy_holds_no_more_than_what_is_held() {
    let s = server(Mode::Answer).await;
    let c = connectors_with_total(opened(s.addr), &plain_url(s.addr), binding(4, &["c"]), true);
    assert_eq!(c.bound("main"), None);
    c.call("c", far(), "main", select(), None).await.unwrap();
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        with_total(binding(4, &["c"]), 8),
    )]));
    assert_eq!(c.bound("main"), Some(1), "what it held");
    // The claims task raised it; the total stays across a deploy, and so
    // does the bound.
    assert!(c.set_bound("main", 4));
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        with_total(binding(4, &["c"]), 10),
    )]));
    assert_eq!(c.bound("main"), Some(4), "the claims task's bound stays");
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(4, &["c"]))]));
    assert_eq!(c.bound("main"), None);
    // A bound the claims task computed before that deploy lands on nothing:
    // the binding has no total any more.
    assert!(!c.set_bound("main", 4));
    assert_eq!(c.bound("main"), None);
    c.lease_lapsed();
    assert_eq!(c.bound("main"), None, "a lapse sets no bound on it either");
    // Back with a total, by a deploy or after leaving the version: what it
    // holds now (1 idle), never the bound it had before.
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        with_total(binding(4, &["c"]), 8),
    )]));
    assert_eq!(c.bound("main"), Some(1));
    assert!(c.set_bound("main", 4));
    c.set_bindings(BTreeMap::new());
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        with_total(binding(4, &["c"]), 8),
    )]));
    assert_eq!(
        c.bound("main"),
        Some(0),
        "the pool was retired with the binding: it holds nothing"
    );
}

#[tokio::test]
async fn a_nul_byte_or_a_zero_timeout_sends_nothing() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let nul = Work::Query(Statement {
        sql: "SELECT 1\0".into(),
        params: vec![],
        rows: true,
    });
    assert!(matches!(
        c.call("c", far(), "main", nul, None).await,
        Err(Failure::NotAllowed(_))
    ));
    assert_eq!(
        c.call("c", far(), "main", select(), Some(0))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn no_reserved_socket_means_no_connection_and_a_shared_pool_needs_two() {
    let s = server(Mode::Answer).await;
    // The descriptor budget reserved none: nothing is opened.
    let none = connectors_for(opened(s.addr).with_sockets(0), &plain_url(s.addr), 2);
    assert_eq!(
        none.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable("node busy".into())
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
    // The node's limit makes a shared pool 1: refused, not taken whole.
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opened(s.addr).with_max_per_binding(1),
        BTreeMap::from([("main".to_owned(), plain_url(s.addr))]),
    );
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        binding(4, &["c", "d"]),
    )]));
    assert!(matches!(
        c.call("c", far(), "main", select(), None).await,
        Err(Failure::NotAllowed(_))
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn a_connect_aborted_before_its_first_poll_frees_its_slot_and_its_attempt() {
    // Through the production spawn path, on a binding that is failing (the
    // slot carries its one attempt), aborted before the task ever ran.
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr).with_sockets(4), &plain_url(s.addr), 2);
    let seen = c.abort_a_connect("c", "main", true, None).await;
    assert!(
        seen.attempting_before,
        "the slot held the binding's attempt"
    );
    assert!(!seen.attempting_after, "the attempt is given back");
    assert_eq!(seen.counts, Some((0, 0, 0)));
    assert_eq!((seen.sockets_during, seen.sockets_after), (4, 4));
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0, "never ran");
    assert!(seen.next_checkout, "the next checkout takes the attempt");
    // The binding's next connect is not held back by a lost attempt.
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
}

#[tokio::test]
async fn a_connect_aborted_mid_handshake_returns_its_socket_and_slot() {
    // The server holds the handshake once it has the startup message: the
    // abort happens inside the handshake, not before the TCP connect.
    let s = server(Mode::HeldHello).await;
    let c = connectors_for(opened(s.addr).with_sockets(4), &plain_url(s.addr), 2);
    let startups = &s.seen.startups;
    let in_handshake = || startups.load(Ordering::SeqCst) == 1;
    let seen = c
        .abort_a_connect("c", "main", false, Some(&in_handshake))
        .await;
    assert_eq!(seen.sockets_during, 3, "the handshake held a socket");
    assert_eq!(s.seen.startups.load(Ordering::SeqCst), 1);
    eventually("the server saw the connection close", || {
        s.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(seen.sockets_after, 4, "and gave it back");
    assert_eq!(seen.counts, Some((0, 0, 0)));
    assert!(!seen.attempting_before && !seen.attempting_after);
    assert!(seen.next_checkout);
}

#[tokio::test]
async fn a_backoff_retry_aborted_mid_handshake_gives_back_its_attempt() {
    // The binding is failing: the slot carries its one attempt (the retry
    // after the backoff), and the abort comes inside that retry's handshake.
    let s = server(Mode::HeldHello).await;
    let c = connectors_for(opened(s.addr).with_sockets(4), &plain_url(s.addr), 2);
    let startups = &s.seen.startups;
    let in_handshake = || startups.load(Ordering::SeqCst) == 1;
    let seen = c
        .abort_a_connect("c", "main", true, Some(&in_handshake))
        .await;
    assert!(seen.attempting_before, "the retry held the attempt");
    assert_eq!(seen.sockets_during, 3, "the retry held a socket");
    eventually("the server saw the connection close", || {
        s.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(!seen.attempting_after, "the attempt is given back");
    assert_eq!(seen.sockets_after, 4, "and the socket");
    assert_eq!(seen.counts, Some((0, 0, 0)));
    assert!(seen.next_checkout, "the next retry is not held back");
}

#[test]
fn a_runtime_shut_down_with_a_connect_in_flight_frees_its_slot() {
    // The call and its connect are both dropped when the runtime goes.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (c, addr) = rt.block_on(async {
        let s = server(Mode::HeldHello).await;
        let c = Arc::new(connectors_for(
            opened(s.addr).with_sockets(4),
            &plain_url(s.addr),
            2,
        ));
        let call = {
            let c = Arc::clone(&c);
            tokio::spawn(async move { c.call("c", far(), "main", select(), None).await })
        };
        // In the handshake: the server holds the startup message unanswered,
        // and the slot is taken.
        eventually("in the handshake", || {
            s.seen.startups.load(Ordering::SeqCst) == 1 && c.counts("main") == Some((0, 1, 0))
        })
        .await;
        drop(call);
        (c, s.addr)
    });
    drop(rt);
    let _ = addr;
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
    assert_eq!(c.sockets_available(), 4, "the handshake's socket is back");
}

#[tokio::test]
async fn a_connect_task_that_panics_frees_its_slot_and_its_attempt() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr).with_sockets(4), &plain_url(s.addr), 2);
    let (panicked, before, after, counts) = c.panic_holding_a_slot("c", "main").await;
    assert!(panicked);
    assert!(before, "the slot held the binding's attempt");
    assert!(!after, "the attempt is given back");
    assert_eq!(counts, Some((0, 0, 0)));
    // The binding's next connect is not held back by a lost slot.
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
}

/// A request the connector takes always lifts under the storage call
/// bound (#474), so it never meets the runtime's host-call trap: the
/// request cap charges at least 8 bytes a parameter, the lift at most 40
/// plus the payload. The worst case, empty text parameters up to the
/// request cap, is taken; one more is refused cleanly before anything is
/// sent.
#[test]
fn a_request_under_the_caps_lifts_under_the_call_bound() {
    use super::pool::{MAX_LIFTED, MAX_REQUEST, lifted_bytes};
    let per_statement = MAX_REQUEST / 8 / 10;
    let batch = |extra: usize| {
        Work::Batch(
            (0..10)
                .map(|i| Statement {
                    sql: String::new(),
                    params: vec![
                        Value::Text(String::new());
                        per_statement + usize::from(i == 0) * extra
                    ],
                    rows: false,
                })
                .collect(),
        )
    };
    let fits = batch(0);
    let Work::Batch(statements) = &fits else {
        unreachable!()
    };
    let lifted = lifted_bytes(statements);
    assert!(lifted < MAX_LIFTED, "{lifted}");
    assert!(super::pool::check_request(&fits).is_ok());
    let over = batch(9);
    assert_eq!(super::pool::check_request(&over), Err(Failure::TooLarge));
    // The lifted count alone: a slot per statement and parameter, and the
    // payload.
    let one = [Statement {
        sql: "SELECT $1, $2".into(),
        params: vec![Value::Null, Value::Bytea(vec![0; 10])],
        rows: false,
    }];
    assert_eq!(
        lifted_bytes(&one),
        std::mem::size_of::<Statement>() + 13 + 2 * std::mem::size_of::<Value>() + 10
    );
}

/// A loopback port nothing listens on, held so that a connect to it is
/// refused and no other test (nextest runs them in parallel processes) can
/// take it meanwhile, as one could once a listener that found a free port
/// was dropped. [`Held::listen`] makes it the server that comes back on
/// that port.
///
/// On Linux a socket bound to it and not listening holds it. It sets no
/// `SO_REUSEADDR`, so even a binder that sets it is refused, and it becomes
/// the listener itself. macOS does not refuse a connect to such a socket:
/// it leaves it unanswered, so every call to the port waited out its
/// deadline. There (and on any system but Linux; CI runs Linux and macOS)
/// the port is held by a socket bound to it and connected to a listener of
/// its own. No connect from another socket matches that one, so those
/// connects are refused. The port stays in use for a binder without
/// `SO_REUSEADDR` and, on macOS, for the choice of a free port, which is
/// how other tests bind; a binder that sets `SO_REUSEADDR` and names this
/// very port (`std`'s and tokio's listeners do) may bind beside it, as
/// [`Held::listen`] does. FreeBSD's choice of a free port would not keep
/// it out.
async fn closed_port() -> Held {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    #[cfg(not(target_os = "linux"))]
    let socket = {
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = peer.local_addr().unwrap();
        let (holder, accepted) = tokio::join!(socket.connect(to), peer.accept());
        (holder.unwrap(), accepted.unwrap().0)
    };
    Held(socket)
}

#[cfg(target_os = "linux")]
struct Held(tokio::net::TcpSocket);

/// The connected socket that holds the port, and its peer.
#[cfg(not(target_os = "linux"))]
struct Held((TcpStream, TcpStream));

impl Held {
    #[cfg(target_os = "linux")]
    fn port(&self) -> u16 {
        self.0.local_addr().unwrap().port()
    }

    #[cfg(not(target_os = "linux"))]
    fn port(&self) -> u16 {
        self.0.0.local_addr().unwrap().port()
    }

    /// The server back on the port: no window in which another can take it.
    #[cfg(target_os = "linux")]
    fn listen(self) -> TcpListener {
        self.0.listen(128).unwrap()
    }

    /// The server back on the port, bound beside the connected socket
    /// that holds it (`SO_REUSEADDR` allows that), which then goes: no
    /// window in which another can take it.
    #[cfg(not(target_os = "linux"))]
    fn listen(self) -> TcpListener {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(true).unwrap();
        socket.bind(dead(self.port())).unwrap();
        let listener = socket.listen(128).unwrap();
        drop(self);
        listener
    }
}

/// The port [`closed_port`] holds refuses connects at once (a connect
/// left unanswered would wait out every caller's deadline instead), cannot
/// be taken by a binder without `SO_REUSEADDR` while held (on Linux, not
/// even by one that sets it, as `std`'s and tokio's listeners do), and
/// becomes a listener that accepts on the same port.
#[tokio::test]
async fn a_held_port_refuses_connects_and_nobody_else_can_take_it() {
    let held = closed_port().await;
    let at = dead(held.port());
    let refused = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(at))
        .await
        .expect("a connect to the held port is neither refused nor taken within 2 s");
    assert_eq!(
        refused.unwrap_err().kind(),
        std::io::ErrorKind::ConnectionRefused
    );
    // tokio's socket sets no `SO_REUSEADDR` of its own.
    assert!(tokio::net::TcpSocket::new_v4().unwrap().bind(at).is_err());
    #[cfg(target_os = "linux")]
    {
        assert!(std::net::TcpListener::bind(at).is_err());
        assert!(TcpListener::bind(at).await.is_err());
    }
    let listener = held.listen();
    assert_eq!(listener.local_addr().unwrap(), at);
    let (connected, accepted) = tokio::join!(tokio::net::TcpStream::connect(at), listener.accept());
    connected.unwrap();
    accepted.unwrap();
}

/// ADR 0032, section 9, for a URL of several hosts: every host of the list
/// is resolved and checked before anything connects to it. A host the
/// policy does not open, listed after one that fails, is refused and never
/// reached; opened, it is the one connected to.
#[tokio::test]
async fn every_host_of_a_list_is_checked_before_it_is_connected_to() {
    let s = server(Mode::Answer).await;
    let held = closed_port().await;
    let down = held.port();
    let url = format!(
        "postgres://user:pw@127.0.0.1:{down},127.0.0.1:{}/db?sslmode=disable",
        s.addr.port()
    );
    // Only the first host's port is opened: it refuses the connection,
    // and the second is never connected to.
    let first_only = ConnectPolicy::allowing(vec![format!("127.0.0.1:{down}").parse().unwrap()]);
    let c = connectors_for(first_only, &url, 2);
    let (result, logs) = logged(c.call("c", far(), "main", select(), None)).await;
    assert_eq!(
        result.unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
    // The cause the operator sees is the policy's refusal.
    assert!(logs.contains("refused"), "{logs}");
    eventually("the slot freed", || c.counts("main") == Some((0, 0, 0))).await;
    // The same through a name: a host whose name resolves to an address
    // the policy does not open is refused the same way.
    let port = s.addr.port();
    let named = ConnectPolicy::allowing(vec![format!("127.0.0.1:{down}").parse().unwrap()])
        .resolving_with(move |_, _| Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]));
    let c = connectors_for(
        named,
        &format!("postgres://user:pw@127.0.0.1:{down},db2.test:{port}/db?sslmode=disable"),
        2,
    );
    assert!(c.call("c", far(), "main", select(), None).await.is_err());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
    // Both opened: the first fails, the second answers.
    let both = ConnectPolicy::allowing(vec![
        format!("127.0.0.1:{down}").parse().unwrap(),
        s.addr.to_string().parse().unwrap(),
    ]);
    let c = connectors_for(both, &url, 2);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
    // A private host listed after one that answers is not reached.
    let c = connectors_for(
        opened(s.addr),
        &format!(
            "postgres://user:pw@127.0.0.1:{},10.9.9.9:5432/db?sslmode=disable",
            s.addr.port()
        ),
        2,
    );
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
}

/// A kind that sends each call to the endpoint its statement names
/// (`SELECT <port>` on the loopback), none for port 0: the shape of a
/// cluster's per-shard routing, for the pool's side of it.
struct ByPort;

fn port_of(work: &Work) -> Option<u16> {
    match work {
        Work::Query(s) => s.sql.strip_prefix("SELECT ")?.parse().ok(),
        _ => None,
    }
}

impl super::endpoints::Endpoints for ByPort {
    fn to_try(
        &self,
        _: &crate::secrets::ConnectionUrl,
        work: &Work,
    ) -> Vec<crate::secrets::Endpoint> {
        port_of(work)
            .filter(|p| *p != 0)
            .map(|port| {
                vec![crate::secrets::Endpoint {
                    host: "127.0.0.1".into(),
                    port,
                }]
            })
            .unwrap_or_default()
    }

    fn fit(&self, conn: &super::pool::Conn, work: &Work) -> super::endpoints::Fit {
        if Some(conn.at.port) == port_of(work) {
            super::endpoints::Fit::Use
        } else {
            super::endpoints::Fit::Skip
        }
    }
}

fn by_port(
    _: &crate::secrets::ConnectionUrl,
    _: super::endpoints::Keys,
) -> Box<dyn super::endpoints::Endpoints> {
    Box::new(ByPort)
}

fn to(port: u16) -> Work {
    Work::Query(Statement {
        sql: format!("SELECT {port}"),
        params: Vec::new(),
        rows: true,
    })
}

/// A binding's connections to several endpoints are held under its one
/// `pool` bound: an idle connection serves only the calls its kind says
/// it fits, one that serves other calls is closed (the oldest first) to
/// make room rather than starve a call, and the bound holds under load.
/// An endpoint a kind names is checked by the policy like a listed host.
#[tokio::test]
async fn one_bound_holds_connections_to_several_endpoints() {
    let (a, b, d) = (
        server(Mode::Answer).await,
        server(Mode::Answer).await,
        server(Mode::Answer).await,
    );
    let loopback = || ConnectPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    let c = Arc::new(connectors_for(loopback(), &plain_url(a.addr), 2).steering(by_port));
    let accepted = |s: &Server| s.seen.accepted.load(Ordering::SeqCst);
    let (pa, pb, pd) = (a.addr.port(), b.addr.port(), d.addr.port());
    c.call("c", far(), "main", to(pa), None).await.unwrap();
    // Not full: an idle connection to `a` stays, and `b` gets its own.
    c.call("c", far(), "main", to(pb), None).await.unwrap();
    assert_eq!((accepted(&a), accepted(&b)), (1, 1));
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    // An idle connection to the right endpoint is reused.
    c.call("c", far(), "main", to(pa), None).await.unwrap();
    assert_eq!(accepted(&a), 1);
    // Full of connections to other endpoints: the oldest idle one (to
    // `b`) is closed for the new one; the bound holds.
    c.call("c", far(), "main", to(pd), None).await.unwrap();
    assert_eq!(accepted(&d), 1);
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    eventually("b's connection closed", || {
        b.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    c.call("c", far(), "main", to(pa), None).await.unwrap();
    assert_eq!(accepted(&a), 1);
    // No endpoint for a call: unavailable, nothing opened, no slot kept.
    assert_eq!(
        c.call("c", far(), "main", to(0), None).await.unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    // Under load across the three endpoints, never more than `pool`.
    let done = Arc::new(AtomicBool::new(false));
    let most = Arc::new(AtomicUsize::new(0));
    let sampler = {
        let (c, done, most) = (Arc::clone(&c), Arc::clone(&done), Arc::clone(&most));
        tokio::spawn(async move {
            while !done.load(Ordering::SeqCst) {
                if let Some((idle, in_use, closing)) = c.counts("main") {
                    most.fetch_max(idle + in_use + closing, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    let calls: Vec<_> = (0..12)
        .map(|i| {
            let c = Arc::clone(&c);
            let port = [pa, pb, pd][i % 3];
            tokio::spawn(async move {
                let mut ok = 0;
                for _ in 0..5 {
                    if c.call("c", far(), "main", to(port), None).await.is_ok() {
                        ok += 1;
                    }
                }
                ok
            })
        })
        .collect();
    let mut ok = 0;
    for call in calls {
        ok += call.await.unwrap();
    }
    done.store(true, Ordering::SeqCst);
    sampler.await.unwrap();
    assert!(ok > 0);
    assert!(most.load(Ordering::SeqCst) <= 2, "{most:?}");
    // An endpoint a kind names goes through the policy as a listed host:
    // with only `a` opened, a call routed to `b` reaches nothing.
    let before = accepted(&b);
    let only_a = connectors_for(opened(a.addr), &plain_url(a.addr), 2).steering(by_port);
    assert_eq!(
        only_a
            .call("c", far(), "main", to(pb), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    assert_eq!(accepted(&b), before);
}

/// What a node does with a URL its parser refuses (a node of 0.14 with a
/// URL of several hosts, which the floor keeps from it): the set opens,
/// that binding's calls are refused naming it, and the other bindings
/// serve as before.
#[tokio::test]
async fn a_url_the_node_cannot_read_fails_only_its_bindings_calls() {
    let s = server(Mode::Answer).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opened(s.addr),
        BTreeMap::new(),
    );
    c.set_bindings(BTreeMap::from([
        ("main".to_owned(), binding(2, &["c"])),
        ("other".to_owned(), binding(2, &["c"])),
    ]));
    c.set_sealed(BTreeMap::from([
        ("main".to_owned(), plain_url(s.addr)),
        (
            "other".to_owned(),
            "postgres://zq7user:Zq7Secret@a,b,c,d,e,f,g,h,zq7host/zq7db".to_owned(),
        ),
    ]));
    let e = c
        .call("c", far(), "other", select(), None)
        .await
        .unwrap_err();
    assert_eq!(
        e,
        Failure::NotAllowed("connection other: its URL is refused".into())
    );
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
}

// A binding's own `allow-connection` (#627).

/// `addr` alone, as a binding's `allow-connection` entry.
fn only(addr: SocketAddr) -> AllowConnection {
    format!("[{}/32]:{}", addr.ip(), addr.port())
        .parse()
        .unwrap()
}

/// #627: the node's policy admits both hosts of the URL, the binding's own
/// `allow-connection` only the second. The first is never dialled, so it
/// never receives the password; the calls go to the second. A URL that
/// names only a host outside the set answers `not-allowed` naming the
/// binding and the key, never the address, and opens nothing.
#[tokio::test]
async fn a_host_outside_the_bindings_allow_connection_never_gets_its_password() {
    let outside = server(Mode::Answer).await;
    let inside = server(Mode::Answer).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opening(&[outside.addr, inside.addr]),
        BTreeMap::from([
            ("main".to_owned(), url_of(&[outside.addr, inside.addr])),
            ("far".to_owned(), url_of(&[outside.addr])),
        ]),
    );
    let scoped = Connection {
        allow_connection: vec![only(inside.addr)],
        ..binding(2, &["c"])
    };
    c.set_bindings(BTreeMap::from([
        ("main".to_owned(), scoped.clone()),
        ("far".to_owned(), scoped),
    ]));
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(inside.seen.accepted.load(Ordering::SeqCst), 1);
    let e = c.call("c", far(), "far", select(), None).await.unwrap_err();
    let Failure::NotAllowed(text) = &e else {
        panic!("{e:?}")
    };
    assert!(
        text.contains("connection far") && text.contains("allow-connection"),
        "{text}"
    );
    assert!(!text.contains(&outside.addr.port().to_string()), "{text}");
    // The next call, inside the connect backoff, answers the same.
    let again = c.call("c", far(), "far", select(), None).await.unwrap_err();
    assert_eq!(again, e);
    assert_eq!(outside.seen.accepted.load(Ordering::SeqCst), 0);
    assert_eq!(outside.seen.passwords.load(Ordering::SeqCst), 0);
}

/// #627: a host outside the binding's `allow-connection` beside one inside
/// it that is down is an outage, not a refusal: the call answers
/// `unavailable` as any failed connect does.
#[tokio::test]
async fn a_host_outside_the_list_beside_one_that_is_down_is_an_outage() {
    let outside = server(Mode::Answer).await;
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down = closed.local_addr().unwrap();
    drop(closed);
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opening(&[outside.addr, down]),
        BTreeMap::from([("main".to_owned(), url_of(&[outside.addr, down]))]),
    );
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        Connection {
            allow_connection: vec![only(down)],
            ..binding(2, &["c"])
        },
    )]));
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    assert_eq!(outside.seen.accepted.load(Ordering::SeqCst), 0);
}

/// #627: a deploy that narrows a binding builds a new pool under the new
/// set: its idle connection to a server now outside the set is closed,
/// never reused, and the next call goes only where the set allows.
#[tokio::test]
async fn a_deploy_that_narrows_a_binding_closes_its_connections_outside_the_set() {
    let first = server(Mode::Answer).await;
    let second = server(Mode::Answer).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opening(&[first.addr, second.addr]),
        BTreeMap::from([("main".to_owned(), url_of(&[first.addr, second.addr]))]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(2, &["c"]))]));
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(first.seen.accepted.load(Ordering::SeqCst), 1);
    c.set_bindings(BTreeMap::from([(
        "main".to_owned(),
        Connection {
            allow_connection: vec![only(second.addr)],
            ..binding(2, &["c"])
        },
    )]));
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(second.seen.accepted.load(Ordering::SeqCst), 1);
    assert_eq!(first.seen.accepted.load(Ordering::SeqCst), 1);
    eventually("the connection outside the set closed", || {
        first.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(first.seen.accepted.load(Ordering::SeqCst), 1);
}

// PostgreSQL failover, `read-only` and `pooler` (0.15).

fn url_of(servers: &[SocketAddr]) -> String {
    let hosts: Vec<String> = servers
        .iter()
        .map(|a| format!("{}:{}", a.ip(), a.port()))
        .collect();
    format!("postgres://user:pw@{}/db?sslmode=disable", hosts.join(","))
}

fn opening(addrs: &[SocketAddr]) -> ConnectPolicy {
    ConnectPolicy::allowing(
        addrs
            .iter()
            .map(|a| a.to_string().parse().unwrap())
            .collect(),
    )
}

fn insert() -> Work {
    Work::Exec(Statement {
        sql: "INSERT INTO t VALUES (1)".into(),
        params: Vec::new(),
        rows: false,
    })
}

fn ran(s: &Server, sql: &str) -> usize {
    s.seen
        .sql
        .lock()
        .unwrap()
        .iter()
        .filter(|q| *q == sql)
        .count()
}

/// A binding of `keys` on `url`, one class, a pool of 2.
fn keyed(policy: ConnectPolicy, url: &str, read_only: bool, pooler: bool) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        policy,
        BTreeMap::from([("main".to_owned(), url.to_owned())]),
    );
    let mut b = binding(2, &["c"]);
    b.read_only = read_only;
    b.pooler = pooler.then_some(crate::apps::Pooler::Transaction);
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    c
}

/// libpq's `target_session_attrs=read-write`, judged at the handshake:
/// from the startup parameters PostgreSQL 14 reports, else from one role
/// query. A standby listed first is opened, judged and closed; the call
/// runs on the primary.
#[tokio::test]
async fn a_binding_that_writes_connects_to_the_host_that_takes_writes() {
    for old in [false, true] {
        let standby = server(Mode::Answer).await;
        let primary = server(Mode::Answer).await;
        standby.seen.role.store(STANDBY, Ordering::SeqCst);
        for s in [&standby, &primary] {
            s.seen.old.store(old, Ordering::SeqCst);
        }
        let addrs = [standby.addr, primary.addr];
        let c = connectors_for(opening(&addrs), &url_of(&addrs), 2);
        assert!(
            c.call("c", far(), "main", select(), None).await.is_ok(),
            "{old}"
        );
        assert_eq!(ran(&primary, "SELECT 1"), 1, "{old}");
        assert_eq!(ran(&standby, "SELECT 1"), 0, "{old}");
        eventually("the standby's session closed", || {
            standby.seen.closed.load(Ordering::SeqCst) == 1
        })
        .await;
        // The role query only when the startup did not say.
        let asked = |s: &Server| {
            s.seen
                .sql
                .lock()
                .unwrap()
                .iter()
                .filter(|q| q.starts_with("SELECT pg_catalog.pg_is_in_recovery()"))
                .count()
        };
        assert_eq!(asked(&standby) + asked(&primary), if old { 2 } else { 0 });
        // The next call: the idle session on the primary, no new connect.
        assert!(c.call("c", far(), "main", select(), None).await.is_ok());
        assert_eq!(primary.seen.accepted.load(Ordering::SeqCst), 1);
        assert_eq!(standby.seen.accepted.load(Ordering::SeqCst), 1);
    }
    // No host takes writes: `unavailable`, nothing of the call sent.
    let a = server(Mode::Answer).await;
    let b = server(Mode::Answer).await;
    a.seen.role.store(STANDBY, Ordering::SeqCst);
    b.seen.role.store(READ_ONLY, Ordering::SeqCst);
    let addrs = [a.addr, b.addr];
    let c = connectors_for(opening(&addrs), &url_of(&addrs), 2);
    assert_eq!(
        c.call("c", far(), "main", insert(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    for s in [&a, &b] {
        assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
        assert_eq!(s.seen.messages.load(Ordering::SeqCst), 0);
    }
    eventually("the slot freed", || c.counts("main") == Some((0, 0, 0))).await;
}

/// After a failover the session on the old primary refuses a write
/// (SQLSTATE 25006): the guest gets that error, nothing was done, and the
/// connection is closed, not reused; the next call goes through the hosts
/// again and reaches the new primary, without a restart.
#[tokio::test]
async fn a_session_found_read_only_is_closed_and_the_binding_follows_the_primary() {
    let a = server(Mode::Answer).await;
    let b = server(Mode::Answer).await;
    b.seen.role.store(STANDBY, Ordering::SeqCst);
    let addrs = [a.addr, b.addr];
    let c = connectors_for(opening(&addrs), &url_of(&addrs), 2);
    // Two sessions on `a`, idle.
    let (one, two) = tokio::join!(
        c.call("c", far(), "main", insert(), None),
        c.call("c", far(), "main", insert(), None)
    );
    assert!(matches!(one, Ok(Answer::Changed(_))) && matches!(two, Ok(Answer::Changed(_))));
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    assert_eq!(a.seen.accepted.load(Ordering::SeqCst), 2);
    // The failover: `a` demoted, `b` promoted.
    a.seen.role.store(READ_ONLY, Ordering::SeqCst);
    b.seen.role.store(PRIMARY, Ordering::SeqCst);
    // An idle session on `a` (opened as primary) is taken: the write is
    // refused there, and that is the answer.
    match c.call("c", far(), "main", insert(), None).await {
        Err(Failure::Sql(e)) => assert_eq!(e.sqlstate, "25006"),
        other => panic!("{other:?}"),
    }
    // The next: both sessions on `a` are closed at the checkout, `a` is
    // judged again at a handshake (read-only now) and `b` is taken.
    assert!(matches!(
        c.call("c", far(), "main", insert(), None).await,
        Ok(Answer::Changed(_))
    ));
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    assert_eq!(ran(&b, "INSERT INTO t VALUES (1)"), 1);
    assert_eq!(ran(&a, "INSERT INTO t VALUES (1)"), 3);
    eventually("both sessions on `a` closed", || {
        a.seen.closed.load(Ordering::SeqCst) == 3
    })
    .await;
    // From then on, `b` first: its idle session serves.
    assert!(c.call("c", far(), "main", insert(), None).await.is_ok());
    assert_eq!(ran(&b, "INSERT INTO t VALUES (1)"), 2);
    assert_eq!(a.seen.accepted.load(Ordering::SeqCst), 3);
    assert_eq!(b.seen.accepted.load(Ordering::SeqCst), 1);
}

/// With one host, a session that refused a write as read-only is closed
/// at once: the next call opens a new one (to a name that may now
/// resolve to the new primary).
#[tokio::test]
async fn one_host_closes_a_session_that_refused_a_write() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    assert!(c.call("c", far(), "main", insert(), None).await.is_ok());
    s.seen.role.store(READ_ONLY, Ordering::SeqCst);
    match c.call("c", far(), "main", insert(), None).await {
        Err(Failure::Sql(e)) => assert_eq!(e.sqlstate, "25006"),
        other => panic!("{other:?}"),
    }
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
    // A query is no write: the single host serves it, read-only or not.
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
}

/// A call cut by a failover: `unknown-outcome` once a byte of it left
/// (the primary closed the session under it), `unavailable` when nothing
/// was sent (no host took writes yet).
#[tokio::test]
async fn a_call_cut_by_a_failover_is_unknown_once_sent_and_unavailable_before() {
    let dying = server(Mode::Cut).await;
    let standby = server(Mode::Answer).await;
    standby.seen.role.store(STANDBY, Ordering::SeqCst);
    let addrs = [dying.addr, standby.addr];
    let c = connectors_for(opening(&addrs), &url_of(&addrs), 2);
    assert_eq!(
        c.call("c", far(), "main", insert(), None)
            .await
            .unwrap_err(),
        Failure::Unknown("the connection broke".into())
    );
    assert_eq!(dying.seen.messages.load(Ordering::SeqCst), 1);
    // The primary gone for good, the standby not yet promoted.
    let held = closed_port().await;
    let down = held.port();
    let gone: SocketAddr = format!("127.0.0.1:{down}").parse().unwrap();
    let addrs = [gone, standby.addr];
    let c = connectors_for(opening(&addrs), &url_of(&addrs), 2);
    assert_eq!(
        c.call("c", far(), "main", insert(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable(CONNECT_FAILED.into())
    );
    assert_eq!(standby.seen.messages.load(Ordering::SeqCst), 0);
    assert_eq!(ran(&standby, "INSERT INTO t VALUES (1)"), 0);
}

/// `read-only = true`: `exec` and `batch` are refused before anything is
/// sent or connected; a `query` runs in a read-only transaction, in the
/// same round trip, on a session opened read-only; a standby is preferred.
#[tokio::test]
async fn a_read_only_binding_refuses_writes_before_connecting_and_reads_read_only() {
    let s = server(Mode::Answer).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), true, false);
    for work in [
        insert(),
        Work::Batch(vec![Statement {
            sql: "SELECT 1".into(),
            params: Vec::new(),
            rows: true,
        }]),
        Work::Batch(Vec::new()),
    ] {
        match c.call("c", far(), "main", work, None).await {
            Err(Failure::NotAllowed(why)) => assert!(why.contains("read-only"), "{why}"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(
        *s.seen.sql.lock().unwrap(),
        [
            "SELECT pg_catalog.set_config('transaction_read_only', 'on', true)",
            "SELECT 1",
            "DISCARD ALL",
        ]
    );
    assert!(
        s.seen
            .startup
            .lock()
            .unwrap()
            .contains(&"default_transaction_read_only".to_owned())
    );
    // A write the guest slips into a query, refused by the server as
    // read-only: the expected answer here, the connection kept.
    let sneaky = Work::Query(Statement {
        sql: "INSERT INTO t VALUES (1) RETURNING 1".into(),
        params: Vec::new(),
        rows: true,
    });
    s.seen.role.store(READ_ONLY, Ordering::SeqCst);
    match c.call("c", far(), "main", sneaky, None).await {
        Err(Failure::Sql(e)) => assert_eq!(e.sqlstate, "25006"),
        other => panic!("{other:?}"),
    }
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    // Several hosts: the standby, listed second, is preferred.
    let primary = server(Mode::Answer).await;
    let standby = server(Mode::Answer).await;
    standby.seen.role.store(STANDBY, Ordering::SeqCst);
    let addrs = [primary.addr, standby.addr];
    let c = keyed(opening(&addrs), &url_of(&addrs), true, false);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(ran(&standby, "SELECT 1"), 1);
    assert_eq!(ran(&primary, "SELECT 1"), 0);
    // No standby answers: the primary serves, on the second round.
    let primary = server(Mode::Answer).await;
    let held = closed_port().await;
    let down = held.port();
    let gone: SocketAddr = format!("127.0.0.1:{down}").parse().unwrap();
    let addrs = [primary.addr, gone];
    let c = keyed(opening(&addrs), &url_of(&addrs), true, false);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(ran(&primary, "SELECT 1"), 1);
    assert_eq!(primary.seen.accepted.load(Ordering::SeqCst), 2);
}

/// `pooler = "transaction"`: no `DISCARD ALL` after a call or a batch's
/// `COMMIT`, only the startup parameters PgBouncer passes, the connection
/// reused; with several hosts the role is always asked (a pooler's
/// statuses are not one server's).
#[tokio::test]
async fn a_binding_through_a_pooler_sends_no_reset_and_no_session_parameters() {
    let s = server(Mode::Answer).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    let batch = Work::Batch(vec![Statement {
        sql: "SELECT 2".into(),
        params: Vec::new(),
        rows: true,
    }]);
    assert!(c.call("c", far(), "main", batch, None).await.is_ok());
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1, "reused");
    assert_eq!(
        *s.seen.sql.lock().unwrap(),
        ["SELECT 1", "BEGIN", "SELECT 2", "COMMIT", "SELECT 1"]
    );
    let startup = s.seen.startup.lock().unwrap().clone();
    for kept in [
        "user",
        "database",
        "client_encoding",
        "DateStyle",
        "TimeZone",
    ] {
        assert!(startup.contains(&kept.to_owned()), "{kept}: {startup:?}");
    }
    for left in [
        "statement_timeout",
        "idle_in_transaction_session_timeout",
        "bytea_output",
        "extra_float_digits",
        "IntervalStyle",
    ] {
        assert!(!startup.contains(&left.to_owned()), "{left}: {startup:?}");
    }
    // A read-only binding through a pooler: no startup parameter for it,
    // each call read-only all the same.
    let s = server(Mode::Answer).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), true, true);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(
        *s.seen.sql.lock().unwrap(),
        [
            "SELECT pg_catalog.set_config('transaction_read_only', 'on', true)",
            "SELECT 1",
        ]
    );
    assert!(
        !s.seen
            .startup
            .lock()
            .unwrap()
            .contains(&"default_transaction_read_only".to_owned())
    );
    // Several hosts through poolers: the role query, whatever the
    // statuses say.
    let a = server(Mode::Answer).await;
    let b = server(Mode::Answer).await;
    a.seen.role.store(STANDBY, Ordering::SeqCst);
    let addrs = [a.addr, b.addr];
    let c = keyed(opening(&addrs), &url_of(&addrs), false, true);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(ran(&b, "SELECT 1"), 1);
    for s in [&a, &b] {
        assert!(
            s.seen
                .sql
                .lock()
                .unwrap()
                .iter()
                .any(|q| q.starts_with("SELECT pg_catalog.pg_is_in_recovery()"))
        );
    }
}

/// A deploy that changes `read-only` or `pooler` builds a new pool: its
/// sessions open with the new settings.
#[tokio::test]
async fn a_change_of_keys_builds_a_new_pool() {
    let s = server(Mode::Answer).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, false);
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    let mut b = binding(2, &["c"]);
    b.read_only = true;
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
    assert!(matches!(
        c.call("c", far(), "main", insert(), None).await,
        Err(Failure::NotAllowed(_))
    ));
}

/// Through a pooler, a statement given up on is cancelled while the
/// connection that sent it is still open (a pooler forwards a cancel only
/// for a client still connected), holding a second socket of the node's
/// budget meanwhile; both are given back once the cancel was answered.
#[tokio::test]
async fn through_a_pooler_the_cancel_goes_before_the_close_within_the_socket_budget() {
    let s = server(Mode::Stall).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    let sockets = c.sockets_available();
    assert_eq!(
        c.call("c", far(), "main", select(), Some(100))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    eventually("the cancel sent", || {
        s.seen.cancels.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(
        s.seen.open_at_cancel.load(Ordering::SeqCst),
        2,
        "the stalled session was still open when the cancel came"
    );
    eventually("closing ends", || c.counts("main") == Some((0, 0, 0))).await;
    eventually("the session closed", || {
        s.seen.closed.load(Ordering::SeqCst) == 2
    })
    .await;
    eventually("every socket back", || c.sockets_available() == sockets).await;
}

/// A scripted MySQL server: a native-password login, an OK to every text
/// query but `KILL QUERY` (answered once `release` is set, and counted),
/// a prepared statement of one column, and an execution never answered.
struct MysqlServer {
    addr: SocketAddr,
    kills: Arc<AtomicUsize>,
    release: Arc<AtomicBool>,
    /// The ids `KILL QUERY` named.
    killed: Arc<Mutex<Vec<String>>>,
}

/// The id [`mysql_server`] gives its `n`th session: past 32 bits, so the
/// handshake carries only its low half (#608, item 3).
fn whole_id(n: u32) -> u64 {
    (1u64 << 32) + u64::from(n)
}

async fn my_write(io: &mut TcpStream, seq: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = u32::try_from(payload.len()).unwrap().to_le_bytes();
    let mut out = vec![len[0], len[1], len[2], seq];
    out.extend_from_slice(payload);
    io.write_all(&out).await
}

async fn my_read(io: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut header = [0u8; 4];
    io.read_exact(&mut header).await?;
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut body = vec![0u8; len];
    io.read_exact(&mut body).await?;
    Ok(body)
}

async fn mysql_server() -> MysqlServer {
    mysql_server_cutting(None).await
}

/// [`mysql_server`], closing the session once it read a command whose
/// first byte is `cut` (a stale connection the server already closed, as
/// the next call finds it).
async fn mysql_server_cutting(cut: Option<u8>) -> MysqlServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (kills, release) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let killed = Arc::new(Mutex::new(Vec::new()));
    let (k, r, named) = (
        Arc::clone(&kills),
        Arc::clone(&release),
        Arc::clone(&killed),
    );
    tokio::spawn(async move {
        let mut thread = 0u32;
        while let Ok((mut io, _)) = listener.accept().await {
            thread += 1;
            let (k, r, named) = (Arc::clone(&k), Arc::clone(&r), Arc::clone(&named));
            tokio::spawn(async move {
                // The greeting: protocol 10, a version, the thread id, the
                // nonce, the capabilities (4.1, secure connection, plugin
                // auth), mysql_native_password.
                let caps: u32 = 0x200 | 0x8000 | 0x8_0000 | 0x20_0000 | 0x2000 | 0x1;
                let mut g = vec![10];
                g.extend_from_slice(b"8.4.6\0");
                g.extend_from_slice(&thread.to_le_bytes());
                g.extend_from_slice(b"abcdefgh");
                g.push(0);
                g.extend_from_slice(&(caps as u16).to_le_bytes());
                g.push(45);
                g.extend_from_slice(&2u16.to_le_bytes());
                g.extend_from_slice(&((caps >> 16) as u16).to_le_bytes());
                g.push(21);
                g.extend_from_slice(&[0u8; 10]);
                g.extend_from_slice(b"ijklmnopqrst\0");
                g.extend_from_slice(b"mysql_native_password\0");
                let ok = [0u8, 0, 0, 2, 0, 0, 0];
                if my_write(&mut io, 0, &g).await.is_err() || my_read(&mut io).await.is_err() {
                    return;
                }
                if my_write(&mut io, 2, &ok).await.is_err() {
                    return;
                }
                while let Ok(command) = my_read(&mut io).await {
                    if cut.is_some() && command.first().copied() == cut {
                        return;
                    }
                    match command.first() {
                        Some(0x03) if &command[1..] == b"SELECT CONNECTION_ID()" => {
                            let mut c = Vec::new();
                            for s in ["def", "", "", "", "id", ""] {
                                c.push(u8::try_from(s.len()).unwrap());
                                c.extend_from_slice(s.as_bytes());
                            }
                            c.push(0x0c);
                            c.extend_from_slice(&63u16.to_le_bytes());
                            c.extend_from_slice(&21u32.to_le_bytes());
                            c.push(8);
                            c.extend_from_slice(&[0, 0, 0, 0, 0]);
                            let id = whole_id(thread).to_string();
                            let mut row = vec![u8::try_from(id.len()).unwrap()];
                            row.extend_from_slice(id.as_bytes());
                            let eof = [0xfe, 0, 0, 2, 0];
                            let _ = my_write(&mut io, 1, &[1]).await;
                            let _ = my_write(&mut io, 2, &c).await;
                            let _ = my_write(&mut io, 3, &eof).await;
                            let _ = my_write(&mut io, 4, &row).await;
                            let _ = my_write(&mut io, 5, &eof).await;
                        }
                        Some(0x03) if command[1..].starts_with(b"KILL QUERY") => {
                            named
                                .lock()
                                .unwrap()
                                .push(String::from_utf8_lossy(&command[12..]).into_owned());
                            while !r.load(Ordering::SeqCst) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            k.fetch_add(1, Ordering::SeqCst);
                            let _ = my_write(&mut io, 1, &ok).await;
                        }
                        Some(0x03) => {
                            let _ = my_write(&mut io, 1, &ok).await;
                        }
                        // A statement of one column and no parameter.
                        Some(0x16) => {
                            let mut p = vec![0u8];
                            p.extend_from_slice(&1u32.to_le_bytes());
                            p.extend_from_slice(&1u16.to_le_bytes());
                            p.extend_from_slice(&0u16.to_le_bytes());
                            p.extend_from_slice(&[0, 0, 0]);
                            let mut c = Vec::new();
                            for s in ["def", "", "", "", "n", ""] {
                                c.push(u8::try_from(s.len()).unwrap());
                                c.extend_from_slice(s.as_bytes());
                            }
                            c.push(0x0c);
                            c.extend_from_slice(&63u16.to_le_bytes());
                            c.extend_from_slice(&20u32.to_le_bytes());
                            c.push(8);
                            c.extend_from_slice(&[0, 0, 0, 0, 0]);
                            let _ = my_write(&mut io, 1, &p).await;
                            let _ = my_write(&mut io, 2, &c).await;
                            let _ = my_write(&mut io, 3, &[0xfe, 0, 0, 2, 0]).await;
                        }
                        // The execution: never answered.
                        _ => {}
                    }
                }
            });
        }
    });
    MysqlServer {
        addr,
        kills,
        release,
        killed,
    }
}

/// A MySQL statement given up on is ended with `KILL QUERY` on a second
/// connection, which takes the closed one's socket of the node's budget:
/// one socket held, and the slot `closing`, until the kill is answered;
/// then both are given back.
#[tokio::test]
async fn a_mysql_timeout_kills_the_query_within_the_socket_budget() {
    let s = mysql_server().await;
    let url = format!(
        "mysql://user:pw@{}:{}/db?ssl-mode=DISABLED",
        s.addr.ip(),
        s.addr.port()
    );
    let c = connectors_for(opened(s.addr), &url, 2);
    let mut b = binding(2, &["c"]);
    b.kind = "mysql".into();
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    let sockets = c.sockets_available();
    let query = Work::Mysql(super::mysql::Call::Query(
        wasmkeep_wit::wasmkeep::connect::mysql::Statement {
            sql: "SELECT SLEEP(10)".into(),
            params: Vec::new(),
            rows: true,
        },
    ));
    assert_eq!(
        c.call("c", far(), "main", query, Some(100))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    // The session is closed; its socket stays taken, by the kill's own
    // connection, while the slot is `closing`.
    eventually("closing", || c.counts("main") == Some((0, 0, 1))).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(c.sockets_available(), sockets - 1, "one socket, not two");
    assert_eq!(s.kills.load(Ordering::SeqCst), 0);
    s.release.store(true, Ordering::SeqCst);
    eventually("the kill answered", || s.kills.load(Ordering::SeqCst) == 1).await;
    // The whole id of the first session, not the handshake's low half.
    assert_eq!(*s.killed.lock().unwrap(), [whole_id(1).to_string()]);
    eventually("closing ends", || c.counts("main") == Some((0, 0, 0))).await;
    eventually("every socket back", || c.sockets_available() == sockets).await;
}

// Transactions across calls (ADR 0032, section 6): the state machine,
// against the scripted server.

use super::pg_tx::{EventTransactions, TxHandle, begin};

fn tx_insert(n: i32) -> Statement {
    Statement {
        sql: format!("INSERT INTO t VALUES ({n})"),
        params: Vec::new(),
        rows: false,
    }
}

/// `main` (pool `pool`, transactions `tx_ms` long when set) as an `Arc`,
/// as the hosts hold an app's connectors.
fn tx_connectors(s: &Server, pool: u32, tx_ms: Option<u32>) -> Arc<AppConnectors> {
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), pool);
    let mut b = binding(pool, &["c"]);
    b.transaction_timeout_ms = tx_ms;
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    Arc::new(c)
}

async fn begun(ev: &mut EventTransactions, c: &Arc<AppConnectors>) -> TxHandle {
    begin(ev, Some(Arc::clone(c)), "c", far(), "main", None)
        .await
        .unwrap()
}

/// What the server read after the session opened, `BEGIN; SET LOCAL ...`
/// shortened to `BEGIN`.
fn statements(s: &Server) -> Vec<String> {
    s.seen
        .sql
        .lock()
        .unwrap()
        .iter()
        .map(|q| {
            if q.starts_with("BEGIN;") {
                "BEGIN".to_owned()
            } else {
                q.clone()
            }
        })
        .collect()
}

fn sql(text: &str) -> Statement {
    Statement {
        sql: text.into(),
        params: Vec::new(),
        rows: false,
    }
}

#[tokio::test]
async fn a_transaction_begins_runs_commits_and_gives_its_connection_back_clean() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    // Lent: in use, not idle, until the transaction ends.
    assert_eq!(c.counts("main"), Some((0, 1, 0)));
    tx.run(far(), tx_insert(1), None).await.unwrap();
    // SET LOCAL passes inside it; what controls the transaction does not,
    // and is not sent.
    tx.run(far(), sql("SET LOCAL lock_timeout = 100"), None)
        .await
        .unwrap();
    for refused in ["COMMIT", "SAVEPOINT a", "SET search_path = x", "BEGIN"] {
        let e = tx.run(far(), sql(refused), None).await.unwrap_err();
        assert!(matches!(e, Failure::NotAllowed(_)), "{refused}: {e:?}");
    }
    assert!(tx.is_open(), "a refused statement leaves it open");
    tx.commit(far()).await.unwrap();
    assert_eq!(
        statements(&s),
        [
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "SET LOCAL lock_timeout = 100",
            "COMMIT",
            "DISCARD ALL"
        ]
    );
    let begin_sql = s.seen.sql.lock().unwrap()[0].clone();
    // What is left of its 5 s, and a second.
    let idle: u64 = begin_sql
        .split("idle_in_transaction_session_timeout = ")
        .nth(1)
        .and_then(|v| v.trim().parse().ok())
        .unwrap();
    assert!((5_000..=6_000).contains(&idle), "{begin_sql}");
    assert_eq!(c.counts("main"), Some((1, 0, 0)), "back idle, reset");
    // Ended: every later call says so, and sends nothing.
    let e = tx.run(far(), tx_insert(2), None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("committed")),
        "{e:?}"
    );
    assert!(tx.commit(far()).await.is_err());
    assert!(tx.rollback().await.is_err());
    assert_eq!(statements(&s).len(), 5);
    // The connection serves the next call, on the same session.
    c.call("c", far(), "main", select(), None).await.unwrap();
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rollback_and_drop_roll_back_and_give_the_connection_back() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    let e = tx.run(far(), tx_insert(2), None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("rolled back")),
        "{e:?}"
    );
    // A second transaction in the same event, once the first ended.
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(3), None).await.unwrap();
    ev.forget(&tx);
    tx.dropped().await;
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    assert_eq!(
        statements(&s),
        [
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "ROLLBACK",
            "DISCARD ALL",
            "BEGIN",
            "INSERT INTO t VALUES (3)",
            "ROLLBACK",
            "DISCARD ALL"
        ]
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1, "one session");
}

#[tokio::test]
async fn one_open_transaction_per_event_and_no_plain_call_on_its_binding() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 3, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let e = begin(&mut ev, Some(Arc::clone(&c)), "c", far(), "main", None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("one transaction per event")),
        "{e:?}"
    );
    let e = ev.check_plain_call("main").unwrap_err();
    assert!(matches!(e, Failure::NotAllowed(_)), "{e:?}");
    assert!(ev.check_plain_call("other").is_ok());
    // Another event has its own, on another session.
    let mut other = EventTransactions::default();
    let theirs = begun(&mut other, &c).await;
    assert!(other.check_plain_call("main").is_err());
    assert_eq!(c.counts("main"), Some((0, 2, 0)), "two sessions lent");
    theirs.commit(far()).await.unwrap();
    tx.commit(far()).await.unwrap();
    assert!(ev.check_plain_call("main").is_ok());
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_end_of_the_event_rolls_back_and_a_kept_handle_is_refused() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    ev.end_event();
    // The handle a guest kept in a global, used at once in its next event,
    // before the rollback ran: refused, nothing sent.
    let e = tx.run(far(), tx_insert(2), None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("event ended")),
        "{e:?}"
    );
    assert!(tx.commit(far()).await.is_err());
    eventually("rolled back", || c.counts("main") == Some((1, 0, 0))).await;
    assert_eq!(
        statements(&s)[2..],
        ["ROLLBACK".to_owned(), "DISCARD ALL".to_owned()]
    );
    assert!(ev.check_plain_call("main").is_ok());
}

#[tokio::test]
async fn a_trap_drops_the_host_and_its_connection_closes() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    // A trap drops the store: the event's state and the guest's handles go
    // at once.
    drop(ev);
    drop(tx);
    eventually("given back", || {
        c.counts("main").is_some_and(|(_, in_use, _)| in_use == 0)
    })
    .await;
    // Rolled back (and kept idle) or closed (the server rolls back):
    // never committed.
    let sql = statements(&s);
    assert!(!sql.contains(&"COMMIT".to_owned()), "{sql:?}");
}

#[tokio::test]
async fn the_node_rolls_back_at_the_timeout_and_later_calls_time_out() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, Some(200));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    // The guest does nothing: the node's own timer rolls back.
    eventually("rolled back by the timer", || {
        statements(&s).contains(&"ROLLBACK".to_owned())
    })
    .await;
    eventually("given back", || c.counts("main") == Some((1, 0, 0))).await;
    assert_eq!(
        tx.run(far(), tx_insert(2), None).await.unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(tx.commit(far()).await.unwrap_err(), Failure::Timeout);
    assert!(!statements(&s).contains(&"COMMIT".to_owned()));
    // A statement still running at the deadline is cut there, cancelled.
    let s = server(Mode::StallInTransaction).await;
    let c = tx_connectors(&s, 2, Some(300));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let started = std::time::Instant::now();
    assert_eq!(
        tx.run(far(), tx_insert(1), Some(5_000)).await.unwrap_err(),
        Failure::Timeout
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(
        tx.run(far(), tx_insert(2), None).await.unwrap_err(),
        Failure::Timeout
    );
    eventually("cancelled", || s.seen.cancels.load(Ordering::SeqCst) == 1).await;
}

/// A call on a transaction whose timer is rolling it back answers what a
/// call on an expired one does (`timeout`), not "already in flight".
#[tokio::test]
async fn a_call_during_the_timers_rollback_times_out() {
    let s = server(Mode::StallAtRollback).await;
    let c = tx_connectors(&s, 2, Some(200));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    eventually("the timer's ROLLBACK is in flight", || {
        statements(&s).contains(&"ROLLBACK".to_owned())
    })
    .await;
    // Its answer never comes: the rollback holds the transaction for its
    // wait.
    assert_eq!(
        tx.run(far(), tx_insert(2), None).await.unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(tx.commit(far()).await.unwrap_err(), Failure::Timeout);
    assert_eq!(tx.rollback().await.unwrap_err(), Failure::Timeout);
}

/// The timer can own the next lock turn before it resumes to send
/// ROLLBACK. Calls in that handoff have already passed the deadline.
#[tokio::test]
async fn a_call_while_the_expired_timer_waits_for_the_statement_times_out() {
    let s = server(Mode::StallAtRollback).await;
    let c = tx_connectors(&s, 2, Some(200));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let mut statement = Box::pin(tx.run(far(), tx_insert(1), None));
    assert!(futures_util::poll!(statement.as_mut()).is_pending());
    assert!(matches!(
        tx.rollback().await,
        Err(Failure::NotAllowed(ref why)) if why.contains("in flight")
    ));
    eventually("insert sent", || statements(&s).len() == 2).await;
    // Leave the answered statement unpolled while the timer queues for
    // its lock. Completing it and making the next call do not yield.
    tokio::time::sleep(Duration::from_millis(320)).await;
    statement.await.unwrap();
    assert_eq!(tx.rollback().await, Err(Failure::Timeout));
    assert_eq!(tx.commit(far()).await, Err(Failure::Timeout));
    assert_eq!(
        tx.run(far(), tx_insert(2), None).await.unwrap_err(),
        Failure::Timeout
    );
    eventually("the timer sent ROLLBACK", || {
        statements(&s).contains(&"ROLLBACK".to_owned())
    })
    .await;
    assert_eq!(tx.rollback().await, Err(Failure::Timeout));
}

/// A timer queued behind a COMMIT cannot replace its known outcome.
#[tokio::test]
async fn a_commit_answer_wins_over_the_timer_waiting_for_its_lock() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, Some(200));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let mut commit = Box::pin(tx.commit(far()));
    assert!(futures_util::poll!(commit.as_mut()).is_pending());
    eventually("COMMIT sent", || {
        statements(&s).contains(&"COMMIT".to_owned())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(320)).await;
    commit.await.unwrap();
    let ended = Failure::NotAllowed("the transaction has ended: it was committed".into());
    assert_eq!(tx.rollback().await, Err(ended.clone()));
    assert_eq!(tx.commit(far()).await, Err(ended.clone()));
    assert_eq!(tx.run(far(), tx_insert(1), None).await.unwrap_err(), ended);
    assert!(!statements(&s).contains(&"ROLLBACK".to_owned()));
}

/// The reset after a `COMMIT` that answered is waited for no longer than
/// the call has left: the guest is not held past its deadline for it.
#[tokio::test]
async fn the_reset_after_a_commit_is_bound_by_the_calls_deadline() {
    let s = server(Mode::StallAtReset).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    let started = std::time::Instant::now();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
    // The COMMIT was answered: its outcome is the answer, however the
    // reset fares.
    tx.commit(deadline).await.unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(800),
        "{:?}",
        started.elapsed()
    );
    // The connection whose reset went unanswered is closed, not reused.
    eventually("closed", || c.counts("main") == Some((0, 0, 0))).await;
}

/// `main` on `url` for app `app` (pool 2, transactions `tx_ms` long), as
/// an `Arc`, its URL a secret that a rotation can change.
fn sealed_tx(app: &str, policy: ConnectPolicy, url: &str, tx_ms: u32) -> Arc<AppConnectors> {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", app),
        policy,
        BTreeMap::new(),
    );
    let mut b = binding(2, &["c"]);
    b.transaction_timeout_ms = Some(tx_ms);
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    c.set_sealed(BTreeMap::from([("main".to_owned(), url.to_owned())]));
    Arc::new(c)
}

/// #631: how long each rollback the node sends takes, until its
/// connection is given back or closed, is a histogram per binding.
#[tokio::test]
async fn each_rollback_is_timed() {
    let s = server(Mode::Answer).await;
    let c = sealed_tx("rollback-time", opened(s.addr), &plain_url(s.addr), 200);
    let count = || {
        series(
            "wasmkeep_connect_rollback_seconds_count",
            "rollback-time",
            "binding=\"main\"",
        )
    };
    assert_eq!(count(), None);
    // The guest's own rollback.
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.rollback().await.unwrap();
    assert_eq!(count().as_deref(), Some("1"));
    drop(tx);
    drop(ev);
    // The node's, at the transaction's timeout.
    let mut ev = EventTransactions::default();
    let _tx = begun(&mut ev, &c).await;
    eventually("timed at the timeout", || count().as_deref() == Some("2")).await;
    assert_eq!(c.counts("main"), Some((1, 0, 0)), "given back");
}

/// #631: a pool retired by a new URL takes no new call, but a transaction
/// it lent runs on there, to its commit or, at the latest, its timeout
/// (`transaction-timeout-ms`, at most 10 s) and the rollback's second.
#[tokio::test]
async fn a_transaction_outlives_its_pools_rotation_until_its_timeout() {
    let a = server(Mode::Answer).await;
    let b = server(Mode::Answer).await;
    let c = sealed_tx(
        "rotated-tx",
        opening(&[a.addr, b.addr]),
        &plain_url(a.addr),
        300,
    );
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let started = std::time::Instant::now();
    c.set_sealed(BTreeMap::from([("main".to_owned(), plain_url(b.addr))]));
    // The lent connection, on the old URL's server, still serves it.
    tx.run(far(), tx_insert(1), None).await.unwrap();
    assert!(statements(&a).contains(&"INSERT INTO t VALUES (1)".to_owned()));
    assert!(statements(&b).is_empty(), "{:?}", statements(&b));
    // Left alone, it ends at its timeout, rolled back on the old server.
    eventually("rolled back by the timer", || {
        statements(&a).contains(&"ROLLBACK".to_owned())
    })
    .await;
    // Not before its timeout: the rotation did not end it.
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(250), "{took:?}");
    assert_eq!(
        tx.run(far(), tx_insert(2), None).await.unwrap_err(),
        Failure::Timeout
    );
    drop(tx);
    drop(ev);
    // The next transaction begins on the new URL's server.
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.commit(far()).await.unwrap();
    assert!(statements(&b).contains(&"COMMIT".to_owned()));
    assert!(!statements(&a).contains(&"COMMIT".to_owned()));
}

/// #631: a call of a transaction dropped before it answered (its event
/// cut at its wall time) is counted, as `unknown_outcome`, as a plain
/// call is.
#[tokio::test]
async fn a_transaction_call_dropped_unanswered_is_counted() {
    let s = server(Mode::StallInTransaction).await;
    let c = sealed_tx("tx-dropped", opened(s.addr), &plain_url(s.addr), 5_000);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let calls = |outcome: &str| {
        series(
            "wasmkeep_connect_calls_total",
            "tx-dropped",
            &format!("outcome=\"{outcome}\""),
        )
    };
    assert_eq!(calls("ok").as_deref(), Some("1"), "the begin");
    let cut = tokio::time::timeout(
        Duration::from_millis(100),
        tx.run(far(), tx_insert(1), None),
    )
    .await;
    assert!(cut.is_err(), "the server never answers");
    assert_eq!(calls("unknown_outcome").as_deref(), Some("1"));
}

/// #631: transactions waiting to begin on a binding whose lendable
/// connections are all lent are at most `4 x pool`: the next is refused
/// at once, `pool busy`.
#[tokio::test]
async fn at_most_four_times_the_pool_wait_to_begin() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, Some(10_000));
    // A pool of 2 lends one: held.
    let mut held = EventTransactions::default();
    let _tx = begun(&mut held, &c).await;
    let waiters: Vec<_> = (0..8)
        .map(|_| {
            let c = Arc::clone(&c);
            tokio::spawn(async move {
                let mut ev = EventTransactions::default();
                begin(&mut ev, Some(c), "c", far(), "main", Some(10_000))
                    .await
                    .map(|_| ())
            })
        })
        .collect();
    // The eight queue first (a ninth tried before them would take one's
    // place, and that one would be the refused).
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Then a ninth is refused at once. Should one of the eight not be
    // queued yet, the ninth waits instead: given up after 50 ms (leaving
    // the queue), and tried again.
    let until = std::time::Instant::now() + Duration::from_secs(5);
    let e = loop {
        assert!(std::time::Instant::now() < until, "never refused");
        let mut ev = EventTransactions::default();
        let tried = tokio::time::timeout(
            Duration::from_millis(50),
            begin(
                &mut ev,
                Some(Arc::clone(&c)),
                "c",
                far(),
                "main",
                Some(10_000),
            ),
        )
        .await;
        if let Ok(answer) = tried {
            break answer.err().unwrap();
        }
    };
    assert!(
        matches!(&e, Failure::Unavailable(m) if m.starts_with("pool busy")),
        "{e:?}"
    );
    assert!(
        waiters.iter().all(|w| !w.is_finished()),
        "the eight still wait"
    );
    for w in waiters {
        w.abort();
    }
}

#[tokio::test]
async fn a_lost_commit_answer_is_an_unknown_outcome() {
    let s = server(Mode::CutAtCommit).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    let e = tx.commit(far()).await.unwrap_err();
    assert!(
        matches!(&e, Failure::Unknown(m) if m.contains("may have been kept")),
        "{e:?}"
    );
    eventually("closed", || {
        c.counts("main")
            .is_some_and(|(idle, in_use, _)| idle + in_use == 0)
    })
    .await;
    // A statement whose connection broke: rolled back, and said so.
    let s = server(Mode::CutAfterComplete).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let e = tx.run(far(), tx_insert(1), None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::Unknown(m) if m.contains("rolled back")),
        "{e:?}"
    );
    assert!(tx.commit(far()).await.is_err());
}

/// #638: a `COMMIT` the server refused, and a transaction ended by a
/// broken call, are rollbacks too: counted by their own reasons.
#[tokio::test]
async fn a_refused_commit_and_a_broken_call_count_as_rollbacks() {
    let count = |app: &str, reason: &str| {
        series(
            "wasmkeep_connect_rollbacks_total",
            app,
            &format!("reason=\"{reason}\""),
        )
    };
    let s = server(Mode::RefuseCommit).await;
    let c = Arc::new(sealed_connectors(
        "tx-refused",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    ));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    let e = tx.commit(far()).await.unwrap_err();
    assert!(
        matches!(&e, Failure::Sql(sql) if sql.sqlstate == "40001"),
        "{e:?}"
    );
    assert_eq!(count("tx-refused", "commit_refused").as_deref(), Some("1"));
    // A later call says why it ended.
    let e = tx.commit(far()).await.unwrap_err();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("COMMIT was refused")),
        "{e:?}"
    );
    let s = server(Mode::CutAfterComplete).await;
    let c = Arc::new(sealed_connectors(
        "tx-broken",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    ));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap_err();
    assert_eq!(count("tx-broken", "broken").as_deref(), Some("1"));
}

#[tokio::test]
async fn a_read_only_binding_refuses_begin_before_connecting() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let mut b = binding(2, &["c"]);
    b.read_only = true;
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    let mut ev = EventTransactions::default();
    let e = begin(&mut ev, Some(Arc::new(c)), "c", far(), "main", None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("read-only")),
        "{e:?}"
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0, "nothing opened");
}

#[tokio::test]
async fn transactions_never_take_a_pools_last_connection() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, None);
    let mut one = EventTransactions::default();
    let mut two = EventTransactions::default();
    let tx = begun(&mut one, &c).await;
    // A pool of 2 lends one: a second transaction waits, and is refused.
    let e = begin(&mut two, Some(Arc::clone(&c)), "c", far(), "main", None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&e, Failure::Unavailable(m) if m.contains("pool busy")),
        "{e:?}"
    );
    // Calls outside transactions still get the other connection.
    c.call("c", far(), "main", select(), None).await.unwrap();
    assert!(s.seen.most_open.load(Ordering::SeqCst) <= 2);
    tx.commit(far()).await.unwrap();
    let tx = begun(&mut two, &c).await;
    tx.rollback().await.unwrap();
    // A pool of 1 lends its one connection: other events' plain calls wait
    // for it, within the pool's bound, and are refused at the wait's end.
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 1, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    let e = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Failure::Unavailable(m) if m.contains("pool busy")),
        "{e:?}"
    );
    assert_eq!(s.seen.most_open.load(Ordering::SeqCst), 1);
    tx.commit(far()).await.unwrap();
}

#[tokio::test]
async fn through_a_pooler_a_rolled_back_connection_is_closed_not_reset() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let mut b = binding(2, &["c"]);
    b.pooler = Some(crate::apps::Pooler::Transaction);
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    let c = Arc::new(c);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(c.counts("main"), Some((0, 0, 0)), "closed");
    let tx = begun(&mut ev, &c).await;
    tx.commit(far()).await.unwrap();
    assert_eq!(c.counts("main"), Some((1, 0, 0)), "a commit keeps it");
    assert_eq!(
        statements(&s),
        [
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "ROLLBACK",
            "BEGIN",
            "COMMIT"
        ]
    );
}

// ---------------------------------------------------------------------
// The breaker per binding, and the metrics per binding
// ---------------------------------------------------------------------

use super::breaker::{FIRST_PAUSE, Phase, TRIP_AFTER};

/// `main` of kind `kind` for app `app`, its URL a sealed one (so a test
/// can change it), allowed by `policy`.
fn sealed_connectors(app: &str, kind: &str, policy: ConnectPolicy, url: &str) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", app),
        policy,
        BTreeMap::new(),
    );
    let mut b = binding(5, &["c"]);
    b.kind = kind.into();
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    c.set_sealed(BTreeMap::from([("main".to_owned(), url.to_owned())]));
    c
}

/// Calls `main` until its breaker opens: each answer `unavailable`.
async fn trip(c: &AppConnectors, work: impl Fn() -> Work) {
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while c.breaker("main") != Some(Phase::Open) {
        assert!(
            std::time::Instant::now() < until,
            "the breaker never opened"
        );
        let e = c.call("c", far(), "main", work(), None).await.unwrap_err();
        assert!(matches!(e, Failure::Unavailable(_)), "{e:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Calls `main` until one is answered, within `secs`.
async fn answers_again(c: &AppConnectors, work: impl Fn() -> Work, secs: u64) -> Duration {
    let started = std::time::Instant::now();
    loop {
        if c.call("c", far(), "main", work(), None).await.is_ok() {
            return started.elapsed();
        }
        assert!(
            started.elapsed() < Duration::from_secs(secs),
            "the binding never answered again"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The value of the series `name` for app `app` (and `also`) on the
/// metrics page.
fn series(name: &str, app: &str, also: &str) -> Option<String> {
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    page.lines()
        .find(|l| {
            l.starts_with(&format!("{name}{{"))
                && l.contains(&format!("app=\"{app}\""))
                && l.contains(also)
        })
        .and_then(|l| l.rsplit(' ').next())
        .map(str::to_owned)
}

fn dead(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

/// A binding whose server is down opens its breaker after failed
/// connects, answers `unavailable("breaker open")` at once while open,
/// dialling nothing, and closes again once the server is back on the same
/// address: the probe after the pause reaches it.
#[tokio::test]
async fn a_dead_postgres_opens_the_breaker_and_a_live_one_closes_it() {
    let held = closed_port().await;
    let port = held.port();
    let at = dead(port);
    let c = sealed_connectors("breaker-pg", "postgres", opened(at), &plain_url(at));
    trip(&c, select).await;
    // Open: refused at once, with the breaker's own text (#674).
    let started = std::time::Instant::now();
    let e = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert_eq!(e, Failure::Unavailable("breaker open".into()));
    assert!(started.elapsed() < Duration::from_millis(200));
    assert_eq!(
        series("wasmkeep_connect_breaker_state", "breaker-pg", "").as_deref(),
        Some("1")
    );
    assert_eq!(
        series("wasmkeep_connect_breaker_trips_total", "breaker-pg", "").as_deref(),
        Some("1")
    );
    // The server back on the same port: answered again after the pause.
    let s = server_on(held.listen(), Mode::Answer);
    let waited = answers_again(&c, select, 15).await;
    assert!(waited >= FIRST_PAUSE / 2, "{waited:?}");
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    assert_eq!(
        series("wasmkeep_connect_breaker_state", "breaker-pg", "").as_deref(),
        Some("0")
    );
    assert!(s.seen.accepted.load(Ordering::SeqCst) >= 1);
    assert!(
        series(
            "wasmkeep_connect_errors_total",
            "breaker-pg",
            "error=\"unavailable\""
        )
        .is_some_and(|n| n.parse::<u64>().unwrap() >= u64::from(TRIP_AFTER))
    );
}

/// A scripted Redis: `PING` answers `PONG`, any other command `OK`.
fn redis_on(listener: TcpListener) {
    redis_answering(listener, |args: &[Vec<u8>]| {
        if args[0].eq_ignore_ascii_case(b"PING") {
            b"+PONG\r\n".to_vec()
        } else {
            b"+OK\r\n".to_vec()
        }
    });
}

/// A scripted Redis whose `answer` is given each command's arguments, a
/// fresh one per connection.
fn redis_answering<F>(listener: TcpListener, answer: F)
where
    F: FnMut(&[Vec<u8>]) -> Vec<u8> + Clone + Send + 'static,
{
    use tokio::io::AsyncBufReadExt;
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let mut answer = answer.clone();
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut read = tokio::io::BufReader::new(read);
                loop {
                    let mut line = String::new();
                    if read.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let n: usize = line.trim()[1..].parse().unwrap();
                    let mut args = Vec::with_capacity(n);
                    for _ in 0..n {
                        let mut len = String::new();
                        read.read_line(&mut len).await.unwrap();
                        let len: usize = len.trim()[1..].parse().unwrap();
                        let mut arg = vec![0u8; len + 2];
                        read.read_exact(&mut arg).await.unwrap();
                        arg.truncate(len);
                        args.push(arg);
                    }
                    let reply = answer(&args);
                    if write.write_all(&reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
}

fn set() -> Work {
    Work::Command(vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()])
}

/// The same for Redis, through the same pool path.
#[tokio::test]
async fn a_dead_redis_opens_the_breaker_and_a_live_one_closes_it() {
    let held = closed_port().await;
    let port = held.port();
    let at = dead(port);
    let url = format!("redis://127.0.0.1:{port}");
    let c = sealed_connectors("breaker-redis", "redis", opened(at), &url);
    trip(&c, set).await;
    let e = c.call("c", far(), "main", set(), None).await.unwrap_err();
    assert_eq!(e, Failure::Unavailable("breaker open".into()));
    redis_on(held.listen());
    answers_again(&c, set, 15).await;
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
}

/// A new URL (a rotation) builds a new pool, whose breaker starts closed:
/// the open one of the old URL refuses nothing on the new.
#[tokio::test]
async fn a_new_url_starts_with_a_closed_breaker() {
    let held = closed_port().await;
    let port = held.port();
    let at = dead(port);
    let s = server(Mode::Answer).await;
    let policy = opening(&[at, s.addr]);
    let c = sealed_connectors("breaker-rotation", "postgres", policy, &plain_url(at));
    trip(&c, select).await;
    c.set_sealed(BTreeMap::from([("main".to_owned(), plain_url(s.addr))]));
    assert!(c.call("c", far(), "main", select(), None).await.is_ok());
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    assert_eq!(
        series("wasmkeep_connect_breaker_state", "breaker-rotation", "").as_deref(),
        Some("0")
    );
}

/// Calls sent whose server says nothing back for a second, then time
/// out, count; calls whose own timeout is shorter than that never do, and
/// neither do the server's errors.
#[tokio::test]
async fn silent_timeouts_count_short_ones_and_server_errors_do_not() {
    // Short timeouts on a server that never answers: closed.
    let s = server(Mode::Stall).await;
    let c = sealed_connectors(
        "breaker-short",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    );
    for _ in 0..2 * TRIP_AFTER {
        let e = c
            .call("c", far(), "main", select(), Some(50))
            .await
            .unwrap_err();
        assert!(
            matches!(e, Failure::Timeout | Failure::Unavailable(_)),
            "{e:?}"
        );
    }
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    // Errors the server answers (a write on a read-only server): closed.
    let s = server(Mode::Answer).await;
    s.seen.role.store(READ_ONLY, Ordering::SeqCst);
    let c = sealed_connectors(
        "breaker-sql",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    );
    for _ in 0..2 * TRIP_AFTER {
        let e = c
            .call("c", far(), "main", insert(), None)
            .await
            .unwrap_err();
        assert!(matches!(e, Failure::Sql(_)), "{e:?}");
    }
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    // Cut by the event's deadline, not their own timeout: closed.
    let s = server(Mode::Stall).await;
    let c = sealed_connectors(
        "breaker-event-end",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1_200);
    let calls = (0..TRIP_AFTER).map(|_| c.call("c", deadline, "main", select(), None));
    for e in futures_util::future::join_all(calls).await {
        assert_eq!(e.unwrap_err(), Failure::Timeout);
    }
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    // Silent for longer than a second, five at once: open.
    let s = server(Mode::Stall).await;
    let c = sealed_connectors(
        "breaker-silent",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    );
    let calls = (0..TRIP_AFTER).map(|_| c.call("c", far(), "main", select(), Some(1_200)));
    for e in futures_util::future::join_all(calls).await {
        assert_eq!(e.unwrap_err(), Failure::Timeout);
    }
    assert_eq!(c.breaker("main"), Some(Phase::Open));
    assert_eq!(
        c.call("c", far(), "main", select(), None)
            .await
            .unwrap_err(),
        Failure::Unavailable("breaker open".into())
    );
}

/// A refusal by the connection allowlist is not a server down: however
/// many, the breaker stays closed.
#[tokio::test]
async fn refusals_by_the_allowlist_never_open_the_breaker() {
    let s = server(Mode::Answer).await;
    let c = sealed_connectors(
        "breaker-refused",
        "postgres",
        ConnectPolicy::allowing(Vec::new()),
        &plain_url(s.addr),
    );
    let until = std::time::Instant::now() + Duration::from_millis(3_500);
    while std::time::Instant::now() < until {
        let e = c
            .call("c", far(), "main", select(), None)
            .await
            .unwrap_err();
        assert_eq!(e, Failure::Unavailable(CONNECT_FAILED.into()));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        series(
            "wasmkeep_connect_connects_total",
            "breaker-refused",
            "outcome=\"refused\""
        )
        .is_some_and(|n| n.parse::<u64>().unwrap() >= u64::from(TRIP_AFTER)),
        "enough refused connects to have opened it"
    );
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 0);
}

/// `begin` passes through the breaker as a call does: refused at once
/// while it is open, and through once the binding answers again.
#[tokio::test]
async fn begin_is_refused_while_the_breaker_is_open() {
    let held = closed_port().await;
    let port = held.port();
    let at = dead(port);
    let c = Arc::new(sealed_connectors(
        "breaker-begin",
        "postgres",
        opened(at),
        &plain_url(at),
    ));
    trip(&c, select).await;
    let mut ev = EventTransactions::default();
    let e = begin(&mut ev, Some(Arc::clone(&c)), "c", far(), "main", None)
        .await
        .err()
        .unwrap();
    assert_eq!(e, Failure::Unavailable("breaker open".into()));
    let s = server_on(held.listen(), Mode::Answer);
    answers_again(&c, select, 15).await;
    let tx = begin(&mut ev, Some(Arc::clone(&c)), "c", far(), "main", None)
        .await
        .unwrap();
    tx.commit(far()).await.unwrap();
    assert!(s.seen.accepted.load(Ordering::SeqCst) >= 1);
}

/// A failover the binding followed is counted, by what changed; the
/// binding, never a host, is in the series.
#[tokio::test]
async fn a_primary_change_is_counted() {
    let a = server(Mode::Answer).await;
    let b = server(Mode::Answer).await;
    b.seen.role.store(STANDBY, Ordering::SeqCst);
    let addrs = [a.addr, b.addr];
    let c = sealed_connectors(
        "failover-seen",
        "postgres",
        opening(&addrs),
        &url_of(&addrs),
    );
    assert!(c.call("c", far(), "main", insert(), None).await.is_ok());
    a.seen.role.store(READ_ONLY, Ordering::SeqCst);
    b.seen.role.store(PRIMARY, Ordering::SeqCst);
    let _ = c.call("c", far(), "main", insert(), None).await;
    assert!(c.call("c", far(), "main", insert(), None).await.is_ok());
    assert_eq!(
        series(
            "wasmkeep_connect_failovers_total",
            "failover-seen",
            "change=\"primary\""
        )
        .as_deref(),
        Some("1")
    );
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    for l in page.lines().filter(|l| l.contains("app=\"failover-seen\"")) {
        assert!(!l.contains("127.0.0.1"), "{l}");
    }
    assert_eq!(
        series(
            "wasmkeep_connect_errors_total",
            "failover-seen",
            "error=\"sql\""
        )
        .as_deref(),
        Some("1")
    );
}

/// Lent connections, `begin`'s waits and rollbacks by reason.
#[tokio::test]
async fn transactions_are_counted_lent_waited_for_and_rolled_back_by_reason() {
    let s = server(Mode::Answer).await;
    let c = Arc::new(sealed_connectors(
        "tx-metrics",
        "postgres",
        opened(s.addr),
        &plain_url(s.addr),
    ));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    assert_eq!(
        series("wasmkeep_connect_lent_connections", "tx-metrics", "").as_deref(),
        Some("1")
    );
    tx.rollback().await.unwrap();
    let tx = begun(&mut ev, &c).await;
    ev.forget(&tx);
    tx.dropped().await;
    let _kept = begun(&mut ev, &c).await;
    ev.end_event();
    eventually("the event's transaction rolled back", || {
        series(
            "wasmkeep_connect_rollbacks_total",
            "tx-metrics",
            "reason=\"event_end\"",
        )
        .as_deref()
            == Some("1")
    })
    .await;
    for reason in ["rollback", "dropped"] {
        assert_eq!(
            series(
                "wasmkeep_connect_rollbacks_total",
                "tx-metrics",
                &format!("reason=\"{reason}\"")
            )
            .as_deref(),
            Some("1"),
            "{reason}"
        );
    }
    eventually("every lent connection given back", || {
        series("wasmkeep_connect_lent_connections", "tx-metrics", "").as_deref() == Some("0")
    })
    .await;
    assert_eq!(
        series(
            "wasmkeep_connect_begin_wait_seconds_count",
            "tx-metrics",
            ""
        )
        .as_deref(),
        Some("3")
    );
}

/// #608, item 5: a batch whose `COMMIT` left and got no answer before
/// the call's timeout may have been kept: `unknown-outcome` saying so, as
/// a lost answer does, never a plain `timeout`.
#[tokio::test]
async fn a_commit_unanswered_in_time_is_an_unknown_outcome() {
    let s = server(Mode::StallAtCommit).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let work = Work::Batch(vec![tx_insert(1)]);
    let e = c
        .call("c", far(), "main", work, Some(300))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Failure::Unknown(m) if m.contains("COMMIT") && m.contains("may have been kept")),
        "{e:?}"
    );
    // Before its COMMIT, a timeout is still a timeout.
    let s = server(Mode::Stall).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let work = Work::Batch(vec![tx_insert(1)]);
    assert_eq!(
        c.call("c", far(), "main", work, Some(300))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
}

fn mysql_select() -> Work {
    Work::Mysql(super::mysql::Call::Query(
        wasmkeep_wit::wasmkeep::connect::mysql::Statement {
            sql: "SELECT 1".into(),
            params: Vec::new(),
            rows: true,
        },
    ))
}

fn mysql_connectors(s: &MysqlServer) -> AppConnectors {
    let url = format!(
        "mysql://user:pw@{}:{}/db?ssl-mode=DISABLED",
        s.addr.ip(),
        s.addr.port()
    );
    let c = connectors_for(opened(s.addr), &url, 2);
    let mut b = binding(2, &["c"]);
    b.kind = "mysql".into();
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    c
}

/// #608, item 1: a MySQL connection that breaks at `COM_STMT_PREPARE`
/// (a stale idle connection the server closed) ran nothing of the
/// statement: `unavailable`, safe to retry. One that breaks once the
/// execution left stays `unknown-outcome`.
#[tokio::test]
async fn a_mysql_break_at_the_prepare_is_unavailable_and_after_the_execution_unknown() {
    let s = mysql_server_cutting(Some(0x16)).await;
    let c = mysql_connectors(&s);
    let e = c
        .call("c", far(), "main", mysql_select(), None)
        .await
        .unwrap_err();
    assert!(matches!(&e, Failure::Unavailable(_)), "{e:?}");
    let s = mysql_server_cutting(Some(0x17)).await;
    let c = mysql_connectors(&s);
    let e = c
        .call("c", far(), "main", mysql_select(), None)
        .await
        .unwrap_err();
    assert!(matches!(&e, Failure::Unknown(_)), "{e:?}");
}

/// #637: a half-open breaker's probe is not held back by the pool's
/// connect backoff. One attempt at a time is the breaker's already; the
/// probe after the pause reaches a server back up at once, whatever wait
/// the failed connects built.
#[tokio::test]
async fn a_half_open_probe_does_not_wait_out_the_connect_backoff() {
    let held = closed_port().await;
    let port = held.port();
    let at = dead(port);
    let c = sealed_connectors("probe-backoff", "postgres", opened(at), &plain_url(at));
    trip(&c, select).await;
    // The failed connects' wait, at its longest.
    c.set_backoff("main", Duration::from_secs(10));
    let s = server_on(held.listen(), Mode::Answer);
    let waited = answers_again(&c, select, 15).await;
    assert!(waited < Duration::from_secs(4), "{waited:?}");
    assert_eq!(c.breaker("main"), Some(Phase::Closed));
    assert!(s.seen.accepted.load(Ordering::SeqCst) >= 1);
}

/// #637: the probe skips the backoff once per opening of the breaker. A
/// server back up that refuses the login (a rotated password) gives the
/// breaker no verdict, and the probes after it wait out the backoff: the
/// node never dials and authenticates at the app's call rate.
#[tokio::test]
async fn probes_refused_by_the_login_are_spaced_by_the_backoff() {
    let held = closed_port().await;
    let port = held.port();
    let at = dead(port);
    let c = sealed_connectors("probe-refused", "postgres", opened(at), &plain_url(at));
    trip(&c, select).await;
    // The server back, asking for a password the node never sends in
    // the clear: refused, not a failure the breaker counts.
    let s = server_on(held.listen(), Mode::Cleartext);
    tokio::time::sleep(FIRST_PAUSE + Duration::from_millis(100)).await;
    let until = std::time::Instant::now() + Duration::from_millis(1_500);
    let mut calls = 0;
    while std::time::Instant::now() < until {
        let _ = c.call("c", far(), "main", select(), None).await;
        calls += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let dialled = s.seen.accepted.load(Ordering::SeqCst);
    assert!(
        (1..=3).contains(&dialled),
        "{dialled} logins for {calls} calls in 1.5 s"
    );
}

/// #631: closing the app's pools (its tombstone) ends the transactions
/// they lent: one idle between calls is rolled back at once, its handle
/// answering `not-allowed`; a statement running in one is cut and
/// cancelled. Neither waits for the transaction's timeout.
#[tokio::test]
async fn closing_the_pools_ends_the_transactions_they_lent() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, Some(10_000));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    c.close_all();
    eventually("the lent connection closed", || c.held("main") == 0).await;
    let e = tx.run(far(), tx_insert(2), None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("closed")),
        "{e:?}"
    );
    assert!(!statements(&s).contains(&"COMMIT".to_owned()));
    // A statement in flight: cut, the cancel sent.
    let s = server(Mode::StallInTransaction).await;
    let c = tx_connectors(&s, 2, Some(10_000));
    let mut ev = EventTransactions::default();
    let tx = Arc::new(begun(&mut ev, &c).await);
    let started = std::time::Instant::now();
    let running = {
        let tx = Arc::clone(&tx);
        tokio::spawn(async move { tx.run(far(), tx_insert(1), Some(8_000)).await })
    };
    eventually("the statement sent", || {
        statements(&s).contains(&"INSERT INTO t VALUES (1)".to_owned())
    })
    .await;
    c.close_all();
    let e = running.await.unwrap().unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(4), "{e:?}");
    assert!(
        matches!(&e, Failure::Unknown(m) if m.contains("rolled back")),
        "{e:?}"
    );
    eventually("cancelled", || s.seen.cancels.load(Ordering::SeqCst) == 1).await;
    eventually("closed", || c.held("main") == 0).await;
}

/// #627: a connect under way when a deploy changes the binding's list
/// stops at its next check: the socket that opens after is closed unused,
/// and the server never gets the startup message (the user, the login).
#[tokio::test]
async fn a_connect_under_way_when_the_list_changes_sends_no_credentials() {
    let stuck = super::policy::stall::stalled().await;
    let elsewhere = server(Mode::Answer).await;
    let c = Arc::new(AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        opening(&[stuck.addr, elsewhere.addr]),
        BTreeMap::from([("main".to_owned(), plain_url(stuck.addr))]),
    ));
    let with = |at: SocketAddr| {
        BTreeMap::from([(
            "main".to_owned(),
            Connection {
                allow_connection: vec![only(at)],
                ..binding(2, &["c"])
            },
        )])
    };
    c.set_bindings(with(stuck.addr));
    let calling = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", select(), None).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    c.set_bindings(with(elsewhere.addr));
    let reads = stuck.release(Duration::from_millis(2_500)).await;
    assert!(
        reads.iter().all(Vec::is_empty),
        "a byte reached the server the new list leaves out: {reads:?}"
    );
    assert!(calling.await.unwrap().is_err());
}

/// #627: a deploy that changes a binding's `allow-connection` revokes its
/// old pool at once. A transaction it lent, idle between calls, ends:
/// its connection closed (which rolls it back on the server) without
/// another byte to a server the new list leaves out, its handle
/// answering `not-allowed`. One with a statement running is cut, its
/// call answering `unknown-outcome`, and no cancel is dialled to that
/// server.
#[tokio::test]
async fn narrowing_a_binding_ends_the_transactions_its_old_pool_lent() {
    let elsewhere = server(Mode::Answer).await;
    let narrowed = || {
        let mut b = binding(2, &["c"]);
        b.transaction_timeout_ms = Some(10_000);
        b.allow_connection = vec![only(elsewhere.addr)];
        BTreeMap::from([("main".to_owned(), b)])
    };
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, Some(10_000));
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    c.set_bindings(narrowed());
    let heard = s.seen.messages.load(Ordering::SeqCst);
    eventually("the lent connection closed", || {
        s.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    let e = tx.run(far(), tx_insert(2), None).await.unwrap_err();
    assert!(
        matches!(&e, Failure::NotAllowed(m) if m.contains("allow-connection")),
        "{e:?}"
    );
    assert_eq!(
        s.seen.messages.load(Ordering::SeqCst),
        heard,
        "a byte reached the server after the list left it out"
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
    assert!(!statements(&s).contains(&"COMMIT".to_owned()));

    // A statement in flight: cut, and no cancel to the server left out.
    let s = server(Mode::StallInTransaction).await;
    let c = tx_connectors(&s, 2, Some(10_000));
    let mut ev = EventTransactions::default();
    let tx = Arc::new(begun(&mut ev, &c).await);
    let started = std::time::Instant::now();
    let running = {
        let tx = Arc::clone(&tx);
        tokio::spawn(async move { tx.run(far(), tx_insert(1), Some(8_000)).await })
    };
    eventually("the statement sent", || {
        statements(&s).contains(&"INSERT INTO t VALUES (1)".to_owned())
    })
    .await;
    c.set_bindings(narrowed());
    let e = running.await.unwrap().unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(4), "{e:?}");
    assert!(matches!(&e, Failure::Unknown(_)), "{e:?}");
    eventually("closed", || s.seen.closed.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        s.seen.cancels.load(Ordering::SeqCst),
        0,
        "a cancel was dialled"
    );
    assert_eq!(s.seen.accepted.load(Ordering::SeqCst), 1);
}

/// #662: steady calls spread over several endpoints keep the binding's
/// connections. A call whose endpoint has a connection in use waits for
/// it rather than close another endpoint's idle one for a new connection,
/// so the connections opened stay within the bound however long it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steady_calls_over_several_endpoints_keep_their_connections() {
    let (a, b, d) = (
        server(Mode::Answer).await,
        server(Mode::Answer).await,
        server(Mode::Answer).await,
    );
    let loopback = || ConnectPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    let c = Arc::new(connectors_for(loopback(), &plain_url(a.addr), 4).steering(by_port));
    let ports = [a.addr.port(), b.addr.port(), d.addr.port()];
    // Warm: each endpoint has been reached once. (Twelve first calls at
    // once may open all four for two endpoints, and the third then closes
    // one for its own: an endpoint is never starved.)
    for port in ports {
        c.call("c", far(), "main", to(port), None).await.unwrap();
    }
    let calls: Vec<_> = (0..12)
        .map(|i| {
            let c = Arc::clone(&c);
            tokio::spawn(async move {
                let mut ok = 0;
                for j in 0..30 {
                    let port = ports[(i + j) % 3];
                    // A call that waited out its second answers `pool
                    // busy`: twelve callers share four connections.
                    match c.call("c", far(), "main", to(port), None).await {
                        Ok(_) => ok += 1,
                        Err(e) => assert_eq!(e, Failure::Unavailable("pool busy".into())),
                    }
                }
                ok
            })
        })
        .collect();
    let mut ok = 0;
    for call in calls {
        ok += call.await.unwrap();
    }
    let opened: usize = [&a, &b, &d]
        .iter()
        .map(|s| s.seen.accepted.load(Ordering::SeqCst))
        .sum();
    // Three to warm up, and at most a pool's worth beyond them.
    assert!(
        opened <= 3 + 4,
        "{opened} connections opened for 360 calls ({ok} answered)"
    );
    assert!(ok > 0);
}

/// #662: an endpoint whose idle connection sat unused gives way to a
/// call whose own endpoint's connection is busy, so a load that moves
/// to one endpoint is not left waiting on the others' idle connections.
#[tokio::test]
async fn an_idle_connection_left_unused_gives_way_to_a_busy_endpoint() {
    let (a, b) = (server(Mode::Stall).await, server(Mode::Answer).await);
    let loopback = || ConnectPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    let c = Arc::new(connectors_for(loopback(), &plain_url(a.addr), 2).steering(by_port));
    let (pa, pb) = (a.addr.port(), b.addr.port());
    c.call("c", far(), "main", to(pb), None).await.unwrap();
    let busy = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", to(pa), Some(3_000)).await })
    };
    eventually("a's first connection in use", || {
        a.seen.accepted.load(Ordering::SeqCst) == 1 && c.counts("main") == Some((1, 1, 0))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    // `b`'s connection has sat idle: closed for `a`'s second, whose call
    // is sent (and times out on the stalled server) rather than waiting
    // for `a`'s first.
    assert_eq!(
        c.call("c", far(), "main", to(pa), Some(500))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(a.seen.accepted.load(Ordering::SeqCst), 2);
    eventually("b's connection closed", || {
        b.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(busy.await.unwrap().unwrap_err(), Failure::Timeout);
}

/// #662: a call with a short wait waits for its own endpoint's
/// connection at most half of it, then takes a spare idle connection of
/// another endpoint (one whose endpoint keeps another), however fresh.
#[tokio::test]
async fn a_short_call_waits_half_its_time_then_takes_a_spare_connection() {
    let (a, b) = (server(Mode::Stall).await, server(Mode::Answer).await);
    let loopback = || ConnectPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    let c = Arc::new(connectors_for(loopback(), &plain_url(a.addr), 3).steering(by_port));
    let (pa, pb) = (a.addr.port(), b.addr.port());
    let busy = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.call("c", far(), "main", to(pa), Some(3_000)).await })
    };
    eventually("a's first connection in use", || {
        a.seen.accepted.load(Ordering::SeqCst) == 1
    })
    .await;
    // Two connections to `b`, idle just now.
    let (one, two) = tokio::join!(
        c.call("c", far(), "main", to(pb), None),
        c.call("c", far(), "main", to(pb), None)
    );
    one.unwrap();
    two.unwrap();
    assert_eq!(b.seen.accepted.load(Ordering::SeqCst), 2);
    // 200 ms: `b`'s spare goes after 100 ms, and the call is sent (and
    // times out on the stalled server) rather than answering `pool busy`.
    assert_eq!(
        c.call("c", far(), "main", to(pa), Some(200))
            .await
            .unwrap_err(),
        Failure::Timeout
    );
    assert_eq!(a.seen.accepted.load(Ordering::SeqCst), 2);
    assert_eq!(busy.await.unwrap().unwrap_err(), Failure::Timeout);
}

/// A call to an endpoint whose connects fail closes no other endpoint's
/// idle connection while the backoff holds: it answers at once that the
/// connection could not be opened, and the healthy connections stay.
#[tokio::test]
async fn a_failing_endpoint_closes_no_healthy_connection_while_backing_off() {
    let (a, b) = (server(Mode::Answer).await, server(Mode::Answer).await);
    let held = closed_port().await;
    let dead_port = held.port();
    let loopback = || ConnectPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    let c = Arc::new(connectors_for(loopback(), &plain_url(a.addr), 2).steering(by_port));
    c.call("c", far(), "main", to(a.addr.port()), None)
        .await
        .unwrap();
    c.call("c", far(), "main", to(b.addr.port()), None)
        .await
        .unwrap();
    // The first call to the dead endpoint makes room (it has no
    // connection at all) and its connect fails.
    let e = c.call("c", far(), "main", to(dead_port), None).await;
    assert_eq!(e.unwrap_err(), Failure::Unavailable(CONNECT_FAILED.into()));
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    // The pool full again with healthy connections, once the backoff
    // after that failure passed.
    tokio::time::sleep(Duration::from_millis(200)).await;
    for s in [&a, &b] {
        c.call("c", far(), "main", to(s.addr.port()), None)
            .await
            .unwrap();
    }
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    // In a backoff after failed connects, nothing is closed for it.
    c.set_backoff("main", Duration::from_secs(10));
    for _ in 0..3 {
        let e = c.call("c", far(), "main", to(dead_port), None).await;
        assert_eq!(e.unwrap_err(), Failure::Unavailable(CONNECT_FAILED.into()));
    }
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
}

// ---------------------------------------------------------------------
// A pooler's own errors (#665)
// ---------------------------------------------------------------------

fn crash_batch() -> Work {
    Work::Batch(vec![Statement {
        sql: "INSERT INTO t VALUES (1)".into(),
        params: Vec::new(),
        rows: false,
    }])
}

/// #665: through a pooler, a batch whose server session crashed after its
/// `BEGIN` gets the pooler's own error (08P01) and the connection closes,
/// no `ReadyForQuery` after it. That is a connection cut mid-flight, as on
/// a direct connection: `unknown-outcome` saying the batch was rolled
/// back, never the pooler's error as the batch's `sql`, and the pooler's
/// text is not passed on. A single statement cut so is `unknown-outcome`
/// too: it may have been kept.
#[tokio::test]
async fn a_poolers_own_error_that_ends_the_session_is_an_unknown_outcome() {
    for pooler in [true, false] {
        let s = server(Mode::PoolerCrash).await;
        let c = keyed(opened(s.addr), &plain_url(s.addr), false, pooler);
        match c.call("c", far(), "main", crash_batch(), None).await {
            Err(Failure::Unknown(why)) => {
                assert!(why.contains("before COMMIT was sent"), "{why}");
                assert!(!why.contains("crashed"), "{why}");
            }
            other => panic!("pooler {pooler}: {other:?}"),
        }
        assert_eq!(ran(&s, "COMMIT"), 0);
        match c.call("c", far(), "main", insert(), None).await {
            Err(Failure::Unknown(why)) => assert!(!why.contains("crashed"), "{why}"),
            other => panic!("pooler {pooler}: {other:?}"),
        }
    }
}

/// #665: a `COMMIT` answered by the pooler's own error, the connection
/// then closed, may have been kept: `unknown-outcome`, never `sql`.
#[tokio::test]
async fn a_poolers_own_error_at_commit_is_an_unknown_outcome() {
    let s = server(Mode::PoolerCrashAtCommit).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    match c.call("c", far(), "main", crash_batch(), None).await {
        Err(Failure::Unknown(why)) => {
            assert!(why.contains("may have been kept"), "{why}");
            assert!(!why.contains("crashed"), "{why}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(ran(&s, "COMMIT"), 1);
}

/// #665: an error the server answers with its session still open (a
/// `ReadyForQuery` after it) stays the batch's `sql`, whatever its
/// SQLSTATE: PostgreSQL answers 08P01 itself for a bind that does not fit
/// its statement, and nothing of the batch is kept.
#[tokio::test]
async fn an_error_the_session_survives_stays_the_batchs_sql() {
    let s = server(Mode::ProtocolError).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    match c.call("c", far(), "main", crash_batch(), None).await {
        Err(Failure::Sql(e)) => assert_eq!(e.sqlstate, "08P01"),
        other => panic!("{other:?}"),
    }
    assert_eq!(ran(&s, "COMMIT"), 0);
    let s = server(Mode::Answer).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    s.seen.role.store(READ_ONLY, Ordering::SeqCst);
    match c.call("c", far(), "main", crash_batch(), None).await {
        Err(Failure::Sql(e)) => assert_eq!(e.sqlstate, "25006"),
        other => panic!("{other:?}"),
    }
    assert_eq!(ran(&s, "COMMIT"), 0);
}

fn three_inserts() -> Work {
    Work::Batch((1..=3).map(tx_insert).collect())
}

/// `why` of an `unknown-outcome`, and that it says nothing of the pooler.
fn unknown(e: Result<impl std::fmt::Debug, Failure>, case: &str) -> String {
    match e {
        Err(Failure::Unknown(why)) => {
            assert!(!why.contains("crashed"), "{case}: {why}");
            why
        }
        other => panic!("{case}: {other:?}"),
    }
}

/// #665: the pooler's error-then-close anywhere in a batch before its
/// `COMMIT` (at its `BEGIN`, at a later statement with others still in
/// the pipeline, in place of a statement's parse or bind) is a cut
/// connection: `unknown-outcome`, the batch rolled back, never `sql`.
#[tokio::test]
async fn a_poolers_own_error_anywhere_in_a_batch_is_an_unknown_outcome() {
    for (at, step) in [
        (0, Step::Execute),
        (0, Step::Parse),
        (2, Step::Execute),
        (2, Step::Parse),
        (2, Step::Bind),
        (3, Step::Execute),
    ] {
        let case = format!("statement {at}, {step:?}");
        let s = server(Mode::PoolerCrashAt(at, step)).await;
        let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
        let why = unknown(
            c.call("c", far(), "main", three_inserts(), None).await,
            &case,
        );
        assert!(why.contains("before COMMIT was sent"), "{case}: {why}");
        assert_eq!(ran(&s, "COMMIT"), 0, "{case}");
    }
    // A single statement, at its parse or bind: it may still have run
    // for all the node can tell.
    for step in [Step::Parse, Step::Bind] {
        let s = server(Mode::PoolerCrashAt(0, step)).await;
        let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
        unknown(
            c.call("c", far(), "main", insert(), None).await,
            &format!("{step:?}"),
        );
    }
}

/// #665, Astra's review: an error frame past the answer's cap cannot be
/// read, so whether the session lived through it is not known: a batch
/// cut so is `unknown-outcome` (rolled back, its COMMIT not sent), and a
/// single statement too (it may have run), never `too-large`.
#[tokio::test]
async fn an_error_past_the_answer_cap_is_an_unknown_outcome() {
    let s = server(Mode::PoolerCrashAt(2, Step::HugeError)).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    let why = unknown(
        c.call("c", far(), "main", three_inserts(), None).await,
        "batch",
    );
    assert!(why.contains("before COMMIT was sent"), "{why}");
    let s = server(Mode::PoolerCrashAt(0, Step::HugeError)).await;
    let c = keyed(opened(s.addr), &plain_url(s.addr), false, true);
    unknown(c.call("c", far(), "main", insert(), None).await, "exec");
}

/// #665: in a transaction across calls, the pooler's error-then-close at
/// its `BEGIN`, at a statement (parse or execution) or at its `COMMIT` is
/// `unknown-outcome`, never the pooler's error as `sql`.
#[tokio::test]
async fn a_poolers_own_error_in_a_transaction_across_calls_is_an_unknown_outcome() {
    let s = server(Mode::PoolerCrashAtBegin).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    unknown(
        begin(&mut ev, Some(Arc::clone(&c)), "c", far(), "main", None)
            .await
            .map(|_| ()),
        "begin",
    );
    for step in [Step::Parse, Step::Execute] {
        let s = server(Mode::PoolerCrashAt(0, step)).await;
        let c = tx_connectors(&s, 2, None);
        let mut ev = EventTransactions::default();
        let tx = begun(&mut ev, &c).await;
        let why = unknown(
            tx.run(far(), tx_insert(1), None).await,
            &format!("{step:?}"),
        );
        assert!(why.contains("rolled back"), "{step:?}: {why}");
    }
    let s = server(Mode::PoolerCrashAtCommit).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    let why = unknown(tx.commit(far()).await, "commit");
    assert!(why.contains("may have been kept"), "{why}");
}
