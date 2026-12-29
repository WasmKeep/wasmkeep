//! What the connector tests share: the scripted PostgreSQL server, the
//! bindings and policies they call through, and a held port nothing listens on.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_wit::wasmkeep::connect::postgres::{Statement, Value};

use super::super::pg_tx::{EventTransactions, TxHandle, begin};
use super::super::policy::{AllowConnection, ConnectPolicy};
use super::super::pool::{AppConnectors, Work};
use crate::apps::Connection;

/// Where in a statement's answer [`Mode::PoolerCrashAt`] cuts it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Step {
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
pub(super) enum Mode {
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
    /// Answers as `Answer`, each handshake and each call after these many
    /// milliseconds: a server far away, or a machine short of CPU.
    Slow { hello: u64, answer: u64 },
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
pub(super) struct Seen {
    pub(super) accepted: AtomicUsize,
    pub(super) open: AtomicUsize,
    pub(super) most_open: AtomicUsize,
    pub(super) cancels: AtomicUsize,
    pub(super) passwords: AtomicUsize,
    /// Every simple query and parsed statement, in order.
    pub(super) sql: Mutex<Vec<String>>,
    /// Sessions that ended (the client closed or the server cut).
    pub(super) closed: AtomicUsize,
    /// Startup messages received.
    pub(super) startups: AtomicUsize,
    /// Messages received after the handshake.
    pub(super) messages: AtomicUsize,
    /// What a session opened now finds the server to be: [`PRIMARY`],
    /// [`STANDBY`] or [`READ_ONLY`]. A write (`INSERT`) on a server that
    /// is not the primary is refused with SQLSTATE 25006.
    pub(super) role: AtomicU8,
    /// The server reports no role at startup, as before PostgreSQL 14:
    /// only the role query tells it.
    pub(super) old: AtomicBool,
    /// Every startup parameter received, by name.
    pub(super) startup: Mutex<Vec<String>>,
    /// Sessions open when the last cancel request arrived, its own
    /// included.
    pub(super) open_at_cancel: AtomicUsize,
}

pub(super) const PRIMARY: u8 = 0;

pub(super) const STANDBY: u8 = 1;

pub(super) const READ_ONLY: u8 = 2;

pub(super) fn parameter_status(name: &str, value: &str) -> Vec<u8> {
    let mut body = cstr(name);
    body.extend(cstr(value));
    msg(b'S', &body)
}

pub(super) fn sql_error(code: &str) -> Vec<u8> {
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
pub(super) fn pooler_error() -> Vec<u8> {
    let mut body = vec![b'S'];
    body.extend(cstr("ERROR"));
    body.push(b'C');
    body.extend(cstr("08P01"));
    body.push(b'M');
    body.extend(cstr("server conn crashed?"));
    body.push(0);
    msg(b'E', &body)
}

pub(super) struct Server {
    pub(super) addr: SocketAddr,
    pub(super) seen: Arc<Seen>,
}

pub(super) async fn server(mode: Mode) -> Server {
    server_on(TcpListener::bind("127.0.0.1:0").await.unwrap(), mode)
}

pub(super) fn server_on(listener: TcpListener, mode: Mode) -> Server {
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

pub(super) fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&(u32::try_from(body.len()).unwrap() + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

pub(super) fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

pub(super) fn ready(status: u8) -> Vec<u8> {
    msg(b'Z', &[status])
}

pub(super) fn row_description() -> Vec<u8> {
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

pub(super) fn data_row(text: &[u8]) -> Vec<u8> {
    let mut body = 1u16.to_be_bytes().to_vec();
    body.extend((i32::try_from(text.len()).unwrap()).to_be_bytes());
    body.extend_from_slice(text);
    msg(b'D', &body)
}

pub(super) fn complete(tag: &str) -> Vec<u8> {
    msg(b'C', &cstr(tag))
}

pub(super) async fn session(mut socket: TcpStream, mode: Mode, seen: &Seen) {
    seen.accepted.fetch_add(1, Ordering::SeqCst);
    let now = seen.open.fetch_add(1, Ordering::SeqCst) + 1;
    seen.most_open.fetch_max(now, Ordering::SeqCst);
    let _ = run_session(&mut socket, mode, seen).await;
    seen.open.fetch_sub(1, Ordering::SeqCst);
    seen.closed.fetch_add(1, Ordering::SeqCst);
}

pub(super) async fn run_session<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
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
    if let Mode::Slow { hello, .. } = mode {
        tokio::time::sleep(Duration::from_millis(hello)).await;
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
                if let Mode::Slow { answer, .. } = mode {
                    tokio::time::sleep(Duration::from_millis(answer)).await;
                }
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

pub(in crate::connect) fn binding(pool: u32, classes: &[&str]) -> Connection {
    Connection {
        kind: "postgres".into(),
        pool,
        max_rows: 10,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        signed_size: false,
        conditional_writes: false,
        allow_connection: Vec::new(),
        max_bytes: 4096,
        classes: classes
            .iter()
            .map(|c| (*c).to_owned())
            .collect::<BTreeSet<_>>(),
    }
}

pub(super) fn connectors_for(policy: ConnectPolicy, url: &str, pool: u32) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        policy,
        BTreeMap::from([("main".to_owned(), url.to_owned())]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding(pool, &["c"]))]));
    c
}

pub(super) fn opened(addr: SocketAddr) -> ConnectPolicy {
    ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()])
}

pub(super) fn plain_url(addr: SocketAddr) -> String {
    format!(
        "postgres://user:pw@{}:{}/db?sslmode=disable",
        addr.ip(),
        addr.port()
    )
}

pub(super) fn select() -> Work {
    Work::Query(Statement {
        sql: "SELECT 1".into(),
        params: vec![Value::Int32(1)],
        rows: true,
    })
}

pub(super) fn far() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(20)
}

pub(super) async fn eventually(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{what}: not reached");
}

/// The secret [`Mode::LateError`]'s server reflects in its error.
pub(super) const REFLECTED: &str = "reflected-pw-5e1";

/// Captures what the node logs while `f` runs.
pub(in crate::connect) async fn logged<F: std::future::Future>(f: F) -> (F::Output, String) {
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
pub(super) async fn closed_port() -> Held {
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
pub(super) struct Held(tokio::net::TcpSocket);

/// The connected socket that holds the port, and its peer.
#[cfg(not(target_os = "linux"))]
pub(super) struct Held((TcpStream, TcpStream));

impl Held {
    #[cfg(target_os = "linux")]
    pub(super) fn port(&self) -> u16 {
        self.0.local_addr().unwrap().port()
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn port(&self) -> u16 {
        self.0.0.local_addr().unwrap().port()
    }

    /// The server back on the port: no window in which another can take it.
    #[cfg(target_os = "linux")]
    pub(super) fn listen(self) -> TcpListener {
        self.0.listen(128).unwrap()
    }

    /// The server back on the port, bound beside the connected socket
    /// that holds it (`SO_REUSEADDR` allows that), which then goes: no
    /// window in which another can take it.
    #[cfg(not(target_os = "linux"))]
    pub(super) fn listen(self) -> TcpListener {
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

pub(super) fn to(port: u16) -> Work {
    Work::Query(Statement {
        sql: format!("SELECT {port}"),
        params: Vec::new(),
        rows: true,
    })
}

/// `addr` alone, as a binding's `allow-connection` entry.
pub(super) fn only(addr: SocketAddr) -> AllowConnection {
    format!("[{}/32]:{}", addr.ip(), addr.port())
        .parse()
        .unwrap()
}

pub(super) fn url_of(servers: &[SocketAddr]) -> String {
    let hosts: Vec<String> = servers
        .iter()
        .map(|a| format!("{}:{}", a.ip(), a.port()))
        .collect();
    format!("postgres://user:pw@{}/db?sslmode=disable", hosts.join(","))
}

pub(super) fn opening(addrs: &[SocketAddr]) -> ConnectPolicy {
    ConnectPolicy::allowing(
        addrs
            .iter()
            .map(|a| a.to_string().parse().unwrap())
            .collect(),
    )
}

pub(super) fn insert() -> Work {
    Work::Exec(Statement {
        sql: "INSERT INTO t VALUES (1)".into(),
        params: Vec::new(),
        rows: false,
    })
}

pub(super) fn ran(s: &Server, sql: &str) -> usize {
    s.seen
        .sql
        .lock()
        .unwrap()
        .iter()
        .filter(|q| *q == sql)
        .count()
}

/// A binding of `keys` on `url`, one class, a pool of 2.
pub(super) fn keyed(
    policy: ConnectPolicy,
    url: &str,
    read_only: bool,
    pooler: bool,
) -> AppConnectors {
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

pub(super) fn tx_insert(n: i32) -> Statement {
    Statement {
        sql: format!("INSERT INTO t VALUES ({n})"),
        params: Vec::new(),
        rows: false,
    }
}

/// `main` (pool `pool`, transactions `tx_ms` long when set) as an `Arc`,
/// as the hosts hold an app's connectors.
pub(super) fn tx_connectors(s: &Server, pool: u32, tx_ms: Option<u32>) -> Arc<AppConnectors> {
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), pool);
    let mut b = binding(pool, &["c"]);
    b.transaction_timeout_ms = tx_ms;
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    Arc::new(c)
}

pub(super) async fn begun(ev: &mut EventTransactions, c: &Arc<AppConnectors>) -> TxHandle {
    begin(ev, Some(Arc::clone(c)), "c", far(), "main", None)
        .await
        .unwrap()
}

/// What the server read after the session opened, `BEGIN; SET LOCAL ...`
/// shortened to `BEGIN`.
pub(super) fn statements(s: &Server) -> Vec<String> {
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

pub(super) fn sql(text: &str) -> Statement {
    Statement {
        sql: text.into(),
        params: Vec::new(),
        rows: false,
    }
}

/// `main` on `url` for app `app` (pool 2, transactions `tx_ms` long), as
/// an `Arc`, its URL a secret that a rotation can change.
pub(super) fn sealed_tx(
    app: &str,
    policy: ConnectPolicy,
    url: &str,
    tx_ms: u32,
) -> Arc<AppConnectors> {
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

/// `main` of kind `kind` for app `app`, its URL a sealed one (so a test
/// can change it), allowed by `policy`.
pub(super) fn sealed_connectors(
    app: &str,
    kind: &str,
    policy: ConnectPolicy,
    url: &str,
) -> AppConnectors {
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

/// The value of the series `name` for app `app` (and `also`) on the
/// metrics page.
pub(super) fn series(name: &str, app: &str, also: &str) -> Option<String> {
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

pub(super) fn dead(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

/// A scripted Redis whose `answer` is given each command's arguments, a
/// fresh one per connection.
pub(super) fn redis_answering<F>(listener: TcpListener, answer: F)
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
