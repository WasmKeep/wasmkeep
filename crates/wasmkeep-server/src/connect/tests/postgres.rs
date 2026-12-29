//! Calls on a PostgreSQL binding: rows, batches, caps, login and TLS,
//! and what a call answers however it ends.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use wasmkeep_wit::wasmkeep::connect::postgres::{Statement, Value};

use super::super::pool::{Answer, AppConnectors, Work};
use super::super::{CONNECT_FAILED, Failure};
use super::support::*;

#[tokio::test]
async fn an_expired_checkout_sends_no_statement() {
    let s = server(Mode::Answer).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    let mut call = Box::pin(c.call("c", far(), "main", insert(), Some(50)));
    assert!(futures_util::poll!(call.as_mut()).is_pending());
    eventually("handshake started", || {
        s.seen.startups.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let result = call.await;
    eventually("slot returned", || {
        c.counts("main")
            .is_some_and(|(_, used, closing)| used + closing == 0)
    })
    .await;
    assert_eq!(ran(&s, "INSERT INTO t VALUES (1)"), 0);
    assert!(matches!(result, Err(Failure::Unavailable(_))), "{result:?}");
}

#[tokio::test]
async fn postgres_answers_survive_a_stalled_reset() {
    for work in [Work::Batch(vec![tx_insert(1)]), insert(), select()] {
        let s = server(Mode::StallAtReset).await;
        let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
        let batch = matches!(work, Work::Batch(_));
        let result = c.call("c", far(), "main", work, Some(300)).await.unwrap();
        if batch {
            assert!(matches!(result, Answer::Batch(ref rows) if rows.len() == 1));
            assert_eq!(ran(&s, "COMMIT"), 1);
        }
        assert_eq!(ran(&s, "DISCARD ALL"), 1);
        assert_eq!(c.counts("main"), Some((0, 0, 0)));
    }
    let s = server(Mode::StallAtReset).await;
    let c = connectors_for(opened(s.addr), &plain_url(s.addr), 2);
    s.seen.role.store(READ_ONLY, Ordering::SeqCst);
    let err = c
        .call("c", far(), "main", insert(), Some(300))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Failure::Sql(ref e) if e.sqlstate == "25006"),
        "{err:?}"
    );
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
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
        params: vec![Value::Text("x".repeat(super::super::pool::MAX_REQUEST))],
        rows: false,
    });
    assert_eq!(
        c.call("c", far(), "main", big, None).await.unwrap_err(),
        Failure::TooLarge
    );
    let many = Work::Batch(
        (0..=super::super::pool::MAX_STATEMENTS)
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
        assert!(super::super::sql::refused(sql, true).is_some(), "{sql:?}");
        assert!(super::super::sql::refused(sql, false).is_some(), "{sql:?}");
    }
    assert!(super::super::sql::refused("(SELECT 1)", false).is_none());
    assert!(super::super::sql::refused("--x\rSELECT 1", false).is_none());
    // Every white space PostgreSQL knows separates words.
    for space in [' ', '\t', '\n', '\r', '\x0b', '\x0c'] {
        for sql in [
            format!("{space}COMMIT"),
            format!("PREPARE{space}TRANSACTION 'a'"),
        ] {
            assert!(super::super::sql::refused(&sql, true).is_some(), "{sql:?}");
        }
        let sql = format!("{space}SET{space}LOCAL{space}work_mem = '1MB'");
        assert!(super::super::sql::refused(&sql, true).is_none(), "{sql:?}");
    }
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

/// A request the connector takes always lifts under the storage call
/// bound (#474), so it never meets the runtime's host-call trap: the
/// request cap charges at least 8 bytes a parameter, the lift at most 40
/// plus the payload. The worst case, empty text parameters up to the
/// request cap, is taken; one more is refused cleanly before anything is
/// sent.
#[test]
fn a_request_under_the_caps_lifts_under_the_call_bound() {
    use super::super::pool::{MAX_LIFTED, MAX_REQUEST, lifted_bytes};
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
    assert!(super::super::pool::check_request(&fits).is_ok());
    let over = batch(9);
    assert_eq!(
        super::super::pool::check_request(&over),
        Err(Failure::TooLarge)
    );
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
