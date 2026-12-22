//! Which addresses a binding may reach: the node's policy and the
//! binding's own `allow-connection` (#627).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::net::TcpListener;

use super::super::policy::{AllowConnection, ConnectFailure, ConnectPolicy};
use super::super::pool::AppConnectors;
use super::super::{CONNECT_FAILED, Failure};
use super::support::*;
use crate::apps::Connection;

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

/// #627: a connect under way when a deploy changes the binding's list
/// stops at its next check: the socket that opens after is closed unused,
/// and the server never gets the startup message (the user, the login).
#[tokio::test]
async fn a_connect_under_way_when_the_list_changes_sends_no_credentials() {
    let stuck = super::super::policy::stall::stalled().await;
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
