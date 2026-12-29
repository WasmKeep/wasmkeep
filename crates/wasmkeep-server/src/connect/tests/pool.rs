//! The pool's bounds: slots, classes, totals, rotation, aborted connects and
//! several endpoints.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::super::policy::ConnectPolicy;
use super::super::pool::{AppConnectors, Work};
use super::super::{CONNECT_FAILED, Failure};
use super::support::*;
use crate::apps::Connection;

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

impl super::super::endpoints::Endpoints for ByPort {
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

    fn fit(&self, conn: &super::super::pool::Conn, work: &Work) -> super::super::endpoints::Fit {
        if Some(conn.at.port) == port_of(work) {
            super::super::endpoints::Fit::Use
        } else {
            super::super::endpoints::Fit::Skip
        }
    }
}

fn by_port(
    _: &crate::secrets::ConnectionUrl,
    _: super::super::endpoints::Keys,
) -> Box<dyn super::super::endpoints::Endpoints> {
    Box::new(ByPort)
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
    let (ok, took) = twelve_callers(&c, ports, 1).await;
    let opened: usize = [&a, &b, &d]
        .iter()
        .map(|s| s.seen.accepted.load(Ordering::SeqCst))
        .sum();
    // Three to warm up, and at most a pool's worth beyond them.
    assert!(
        opened <= 3 + opened_at_most(4, took),
        "{opened} connections opened for 360 calls in {took:?} ({ok} answered)"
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

/// Twelve callers at once, each with 30 calls over the endpoints of
/// `ports` in turn, `apart` places of it between one caller and the next
/// (0: all begin with the first): how many were answered, and how long all
/// took.
async fn twelve_callers(
    c: &Arc<AppConnectors>,
    ports: [u16; 3],
    apart: usize,
) -> (usize, Duration) {
    let started = std::time::Instant::now();
    let calls: Vec<_> = (0..12)
        .map(|i| {
            let c = Arc::clone(c);
            tokio::spawn(async move {
                let mut ok = 0;
                for j in 0..30 {
                    let port = ports[(i * apart + j) % 3];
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
    (ok, started.elapsed())
}

/// The most connections calls over several endpoints may open in `took`: a
/// pool's worth, and one for each quarter of a second. The pool may give an
/// endpoint whose calls wait a connection that another left unused for that
/// long, which it does when each call is slow.
fn opened_at_most(pool: usize, took: Duration) -> usize {
    pool + usize::try_from(took.as_millis() / 250).unwrap()
}

/// #662: opening a connection takes longer than a call (TLS and a login to
/// a server some way off, or a machine short of CPU), and a burst of calls
/// goes to one endpoint, then to the next. The calls that wait for an
/// endpoint wait for the connection being opened to it. When each opened
/// its own, it closed another endpoint's for room, whose calls then did the
/// same: 50 to 270 connections for these 360 calls, about 65 a second,
/// often until the last call, and all took up to four times as long.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connects_slower_than_calls_do_not_reopen_connections_for_ever() {
    let slow = Mode::Slow {
        hello: 50,
        answer: 5,
    };
    let (a, b, d) = (server(slow).await, server(slow).await, server(slow).await);
    let loopback = ConnectPolicy::allowing(vec!["127.0.0.1/32".parse().unwrap()]);
    let c = Arc::new(connectors_for(loopback, &plain_url(a.addr), 4).steering(by_port));
    let ports = [a.addr.port(), b.addr.port(), d.addr.port()];
    let (ok, took) = twelve_callers(&c, ports, 0).await;
    let opened: usize = [&a, &b, &d]
        .iter()
        .map(|s| s.seen.accepted.load(Ordering::SeqCst))
        .sum();
    // Each endpoint's first burst may take the whole pool once.
    assert!(
        opened <= opened_at_most(3 * 4, took),
        "{opened} connections opened for 360 calls in {took:?} ({ok} answered)"
    );
    assert!(ok > 0);
}
