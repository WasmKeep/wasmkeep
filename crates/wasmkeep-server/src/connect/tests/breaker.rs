//! The breaker per binding, and the metrics per binding.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::net::TcpListener;

use super::super::breaker::{FIRST_PAUSE, Phase, TRIP_AFTER};
use super::super::pg_tx::{EventTransactions, begin};
use super::super::policy::ConnectPolicy;
use super::super::pool::{AppConnectors, Work};
use super::super::{CONNECT_FAILED, Failure};
use super::support::*;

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
