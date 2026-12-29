//! A MySQL binding, against a scripted server.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::super::Failure;
use super::super::pool::{AppConnectors, Work};
use super::support::*;

/// A scripted MySQL server: a native-password login, an OK to every text
/// query but `KILL QUERY` (answered once `release` is set, and counted),
/// a prepared statement of one column, and executions stalled by default.
struct MysqlServer {
    addr: SocketAddr,
    state: Arc<SessionScript>,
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

#[derive(Default)]
struct SessionScript {
    answer: AtomicBool,
    read_only: AtomicBool,
    stall_reset: AtomicBool,
    refuse: AtomicBool,
    executions: AtomicUsize,
    commits: AtomicUsize,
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
    let state = Arc::new(SessionScript::default());
    let script = state.clone();
    tokio::spawn(async move {
        let mut thread = 0u32;
        while let Ok((mut io, _)) = listener.accept().await {
            thread += 1;
            let (k, r, named) = (Arc::clone(&k), Arc::clone(&r), Arc::clone(&named));
            let script = script.clone();
            tokio::spawn(async move {
                let mut in_tx = false;
                // A server reads no further while a statement runs.
                let mut busy = false;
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
                    if busy {
                        continue;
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
                        Some(0x03) if command[1..].starts_with(b"SELECT @@global.read_only") => {
                            let flag = if script.read_only.load(Ordering::SeqCst) {
                                b'1'
                            } else {
                                b'0'
                            };
                            let eof = [0xfe, 0, 0, 2, 0];
                            let _ = my_write(&mut io, 1, &[2]).await;
                            let _ = my_write(&mut io, 2, b"one").await;
                            let _ = my_write(&mut io, 3, b"two").await;
                            let _ = my_write(&mut io, 4, &eof).await;
                            let _ = my_write(&mut io, 5, &[1, flag, 1, flag]).await;
                            let _ = my_write(&mut io, 6, &eof).await;
                        }
                        Some(0x03) if &command[1..] == b"START TRANSACTION" => {
                            in_tx = true;
                            let _ = my_write(&mut io, 1, &[0, 0, 0, 3, 0, 0, 0]).await;
                        }
                        Some(0x03) if &command[1..] == b"COMMIT" => {
                            in_tx = false;
                            script.commits.fetch_add(1, Ordering::SeqCst);
                            let _ = my_write(&mut io, 1, &ok).await;
                        }
                        Some(0x17) if script.answer.load(Ordering::SeqCst) => {
                            script.executions.fetch_add(1, Ordering::SeqCst);
                            if script.refuse.load(Ordering::SeqCst) {
                                let _ = my_write(&mut io, 1, b"\xff\x26\x04#23000duplicate").await;
                            } else if in_tx && script.read_only.load(Ordering::SeqCst) {
                                let _ =
                                    my_write(&mut io, 1, b"\xff\x0a\x05#HY000--read-only").await;
                            } else {
                                let mut result = ok;
                                result[3] |= u8::from(in_tx);
                                let _ = my_write(&mut io, 1, &result).await;
                            }
                        }
                        Some(0x1f) if script.stall_reset.load(Ordering::SeqCst) => {
                            while my_read(&mut io).await.is_ok() {}
                            return;
                        }
                        Some(0x1f | 0x03) => {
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
                        Some(0x17) => busy = true,
                        _ => {}
                    }
                }
            });
        }
    });
    MysqlServer {
        addr,
        state,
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
    let query = Work::Mysql(super::super::mysql::Call::Query(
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

fn mysql_insert(batch: bool) -> Work {
    use super::super::mysql::Call;
    let statement = wasmkeep_wit::wasmkeep::connect::mysql::Statement {
        sql: "INSERT INTO t VALUES (1)".into(),
        params: vec![],
        rows: false,
    };
    Work::Mysql(if batch {
        Call::Batch(vec![statement])
    } else {
        Call::Exec(statement)
    })
}

#[tokio::test]
async fn mysql_answers_survive_a_stalled_reset() {
    for batch in [true, false] {
        let s = mysql_server().await;
        s.state.answer.store(true, Ordering::SeqCst);
        s.state.stall_reset.store(true, Ordering::SeqCst);
        let c = mysql_connectors(&s);
        let result = c
            .call("c", far(), "main", mysql_insert(batch), Some(500))
            .await;
        assert_eq!(s.state.commits.load(Ordering::SeqCst), usize::from(batch));
        result.unwrap();
        assert_eq!(c.counts("main"), Some((0, 0, 0)));
    }
    let s = mysql_server().await;
    s.state.answer.store(true, Ordering::SeqCst);
    s.state.refuse.store(true, Ordering::SeqCst);
    s.state.stall_reset.store(true, Ordering::SeqCst);
    let c = mysql_connectors(&s);
    let err = c
        .call("c", far(), "main", mysql_insert(false), Some(500))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Failure::Mysql(ref e) if e.code == 1062),
        "{err:?}"
    );
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
}

#[tokio::test]
async fn a_demoted_mysql_batch_invalidates_the_other_idle_session() {
    let a = mysql_server().await;
    let b = mysql_server().await;
    for server in [&a, &b] {
        server.state.answer.store(true, Ordering::SeqCst);
    }
    b.state.read_only.store(true, Ordering::SeqCst);
    let url = format!("mysql://user:pw@{},{}/db?ssl-mode=DISABLED", a.addr, b.addr);
    let c = connectors_for(opening(&[a.addr, b.addr]), &url, 2);
    let mut config = binding(2, &["c"]);
    config.kind = "mysql".into();
    c.set_bindings(BTreeMap::from([("main".into(), config)]));
    let select = || c.call("c", far(), "main", mysql_select(), None);
    tokio::try_join!(select(), select()).unwrap();
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    assert_eq!(a.state.executions.load(Ordering::SeqCst), 2);
    a.state.read_only.store(true, Ordering::SeqCst);
    b.state.read_only.store(false, Ordering::SeqCst);
    let err = c
        .call("c", far(), "main", mysql_insert(true), None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, Failure::Mysql(ref e) if e.code == 1290),
        "{err:?}"
    );
    select().await.unwrap();
    assert_eq!(a.state.executions.load(Ordering::SeqCst), 3);
    assert_eq!(b.state.executions.load(Ordering::SeqCst), 1);
}

fn mysql_select() -> Work {
    Work::Mysql(super::super::mysql::Call::Query(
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
