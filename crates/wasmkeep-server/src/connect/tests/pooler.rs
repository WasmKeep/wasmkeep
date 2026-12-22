//! A binding through a pooler (`pooler`, 0.15), and a pooler's own errors
//! (#665).

use std::sync::Arc;
use std::sync::atomic::Ordering;

use wasmkeep_wit::wasmkeep::connect::postgres::Statement;

use super::super::Failure;
use super::super::pg_tx::{EventTransactions, begin};
use super::super::pool::Work;
use super::support::*;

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
