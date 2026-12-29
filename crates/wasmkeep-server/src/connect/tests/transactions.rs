//! Transactions across calls (ADR 0032, section 6): the state machine,
//! against the scripted server.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::Failure;
use super::super::pg_tx::{EventTransactions, begin};
use super::support::*;

#[tokio::test]
async fn transaction_lifetime_bounds_checkout_before_begin() {
    let s = server(Mode::SlowHello).await;
    let c = tx_connectors(&s, 2, Some(10));
    let mut ev = EventTransactions::default();
    let started = tokio::time::Instant::now();
    let result = begin(&mut ev, Some(Arc::clone(&c)), "c", far(), "main", None).await;
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "{:?}",
        started.elapsed()
    );
    assert!(matches!(result, Err(Failure::Unavailable(_))));
    eventually("handshake finished idle", || {
        c.counts("main") == Some((1, 0, 0))
    })
    .await;
    assert!(statements(&s).is_empty());
}

#[tokio::test]
async fn an_expired_event_sends_no_commit() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, None);
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    tx.run(far(), tx_insert(1), None).await.unwrap();
    assert_eq!(
        tx.commit(tokio::time::Instant::now()).await,
        Err(Failure::Timeout)
    );
    eventually("uncommitted session closed", || {
        s.seen.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(ran(&s, "COMMIT"), 0);
    assert_eq!(tx.commit(far()).await, Err(Failure::Timeout));
}

#[tokio::test]
async fn expired_transaction_handoff_sends_no_begin() {
    let s = server(Mode::Answer).await;
    let c = tx_connectors(&s, 2, Some(50));
    let mut ev = EventTransactions::default();
    let mut pending = Box::pin(begin(
        &mut ev,
        Some(Arc::clone(&c)),
        "c",
        far(),
        "main",
        None,
    ));
    assert!(futures_util::poll!(pending.as_mut()).is_pending());
    eventually("handshake started", || {
        s.seen.startups.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let result = pending.await;
    assert!(matches!(result, Err(Failure::Unavailable(_))));
    assert!(statements(&s).is_empty());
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
