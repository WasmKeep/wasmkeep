//! PostgreSQL failover and `read-only` (0.15).

use std::net::SocketAddr;
use std::sync::atomic::Ordering;

use wasmkeep_wit::wasmkeep::connect::postgres::Statement;

use super::super::pool::{Answer, Work};
use super::super::{CONNECT_FAILED, Failure};
use super::support::*;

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

#[tokio::test]
async fn a_demoted_postgres_batch_invalidates_the_other_idle_session() {
    let a = server(Mode::Answer).await;
    let b = server(Mode::Answer).await;
    b.seen.role.store(STANDBY, Ordering::SeqCst);
    let addrs = [a.addr, b.addr];
    let c = connectors_for(opening(&addrs), &url_of(&addrs), 2);
    tokio::try_join!(
        c.call("c", far(), "main", insert(), None),
        c.call("c", far(), "main", insert(), None)
    )
    .unwrap();
    assert_eq!(c.counts("main"), Some((2, 0, 0)));
    a.seen.role.store(READ_ONLY, Ordering::SeqCst);
    b.seen.role.store(PRIMARY, Ordering::SeqCst);
    let batch = Work::Batch(vec![tx_insert(2)]);
    let err = c.call("c", far(), "main", batch, None).await.unwrap_err();
    assert!(
        matches!(err, Failure::Sql(ref e) if e.sqlstate == "25006"),
        "{err:?}"
    );
    c.call("c", far(), "main", select(), None).await.unwrap();
    assert_eq!(ran(&a, "SELECT 1"), 0);
    assert_eq!(ran(&b, "SELECT 1"), 1);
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
    // The binding knows the demotion before choosing a host, so it
    // closes both sessions and goes straight to b without reopening a.
    assert!(matches!(
        c.call("c", far(), "main", insert(), None).await,
        Ok(Answer::Changed(_))
    ));
    assert_eq!(c.counts("main"), Some((1, 0, 0)));
    assert_eq!(ran(&b, "INSERT INTO t VALUES (1)"), 1);
    assert_eq!(ran(&a, "INSERT INTO t VALUES (1)"), 3);
    eventually("both sessions on `a` closed", || {
        a.seen.closed.load(Ordering::SeqCst) == 2
    })
    .await;
    // From then on, `b` first: its idle session serves.
    assert!(c.call("c", far(), "main", insert(), None).await.is_ok());
    assert_eq!(ran(&b, "INSERT INTO t VALUES (1)"), 2);
    assert_eq!(a.seen.accepted.load(Ordering::SeqCst), 2);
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
