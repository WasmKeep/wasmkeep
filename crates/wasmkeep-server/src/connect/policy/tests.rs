#![allow(clippy::unwrap_used, clippy::panic)]

use super::*;

#[tokio::test]
async fn a_revocation_during_a_connect_stops_at_the_next_address() {
    // #627: the first address does not answer; the policy is revoked
    // while its connect waits. The second address is checked again
    // before it is dialled, and never is (in release builds too).
    let stuck = stall::stalled().await;
    let (next, next_addr) = listener().await;
    let both = [stuck.addr, next_addr];
    let policy = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
        .resolving_with(move |_, _| Ok(both.to_vec()))
        .scoped("main", &[]);
    let dialling = {
        let policy = policy.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(1_200);
            policy.connect("db", 0, true, deadline).await.map(|_| ())
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    policy.revoke();
    assert_eq!(dialling.await.unwrap(), Err(ConnectFailure::Refused));
    assert!(!accepted(&next).await, "the next address was dialled");
    drop(stuck);
}

#[tokio::test]
async fn a_socket_that_opens_after_a_revocation_is_closed_unused() {
    // #627: the connect was under way when the policy was revoked; the
    // socket that opens after is dropped, for a connect and for a
    // checked address dialled again (a cancel, a `KILL QUERY`).
    for through_checked in [false, true] {
        let stuck = stall::stalled().await;
        let policy =
            ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]).scoped("main", &[]);
        let addr = stuck.addr;
        let dialling = {
            let policy = policy.clone();
            tokio::spawn(async move {
                if through_checked {
                    Checked::under(&policy, addr, true).dial().await.map(|_| ())
                } else {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
                    policy
                        .connect("127.0.0.1", addr.port(), true, deadline)
                        .await
                        .map(|_| ())
                }
            })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        policy.revoke();
        let reads = stuck.release(Duration::from_millis(2_500)).await;
        assert_eq!(
            dialling.await.unwrap(),
            Err(ConnectFailure::Refused),
            "checked: {through_checked}"
        );
        assert!(reads.iter().all(Vec::is_empty), "{reads:?}");
    }
}

/// A loopback listener: private, so reachable only through an
/// `--allow-connection` range.
async fn listener() -> (tokio::net::TcpListener, SocketAddr) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    (l, addr)
}

/// Whether `l` accepts a connection within a short while.
async fn accepted(l: &tokio::net::TcpListener) -> bool {
    tokio::time::timeout(Duration::from_millis(200), l.accept())
        .await
        .is_ok()
}

#[tokio::test]
async fn a_checked_address_is_dialled_through_the_policy_again() {
    let (l, addr) = listener().await;
    let open = ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()]);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let (_first, checked) = open
        .connect(&addr.ip().to_string(), addr.port(), true, deadline)
        .await
        .unwrap();
    assert!(accepted(&l).await);
    assert_eq!(checked.addr(), addr);
    assert!(!format!("{checked:?}").contains(&addr.port().to_string()));
    // Allowed: the second connection (a cancel's) reaches the server.
    let _second = checked.dial().await.unwrap();
    assert!(accepted(&l).await);
}

#[tokio::test]
async fn a_dial_the_policy_does_not_permit_opens_no_socket() {
    // #597: a second connection to a server dialled outside the policy
    // would reach whatever address it holds. A private address under a
    // policy without its range, plain TCP to a public address and a
    // blocked port inside an opened range are refused before any
    // socket opens.
    let (l, addr) = listener().await;
    let closed = Checked::under(&ConnectPolicy::default(), addr, false);
    assert_eq!(closed.dial().await.unwrap_err(), ConnectFailure::Refused);
    assert!(!accepted(&l).await);
    let plain_public = Checked::under(
        &ConnectPolicy::default(),
        SocketAddr::from(([1, 1, 1, 1], 5432)),
        true,
    );
    assert_eq!(
        plain_public.dial().await.unwrap_err(),
        ConnectFailure::Refused
    );
    let range: AllowConnection = "127.0.0.0/8".parse().unwrap();
    let blocked = Checked::under(
        &ConnectPolicy::allowing(vec![range]),
        SocketAddr::from(([127, 0, 0, 1], 25)),
        true,
    );
    assert_eq!(blocked.dial().await.unwrap_err(), ConnectFailure::Refused);
}

#[tokio::test]
async fn a_binding_scope_only_narrows_the_node_policy() {
    // #627: the node opens the loopback range; the binding allows one
    // of the two servers in it. The other is refused before any
    // socket opens, and named as the binding's refusal.
    let (inside, inside_addr) = listener().await;
    let (outside, outside_addr) = listener().await;
    let node = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]);
    let scope: AllowConnection = format!("[127.0.0.1/32]:{}", inside_addr.port())
        .parse()
        .unwrap();
    let binding = node.scoped("main", &[scope]);
    assert_eq!(binding.scope_binding(), Some("main"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let e = binding
        .connect("127.0.0.1", outside_addr.port(), true, deadline)
        .await
        .unwrap_err();
    assert_eq!(e, ConnectFailure::OutsideBinding);
    assert_eq!(e.label(), "refused");
    assert!(e.hint().contains("allow-connection"), "{}", e.hint());
    assert!(
        !accepted(&outside).await,
        "a server outside the binding was dialled"
    );
    assert_eq!(
        binding
            .admission("127.0.0.1", outside_addr.port(), true, deadline)
            .await,
        Admission::OutsideBinding
    );
    // The node's own policy still reaches it.
    let _ = node
        .connect("127.0.0.1", outside_addr.port(), true, deadline)
        .await
        .unwrap();
    assert!(accepted(&outside).await);
    // The one inside the binding's set opens, and its second
    // connection (a cancel's) is dialled under the binding again.
    let (_c, checked) = binding
        .connect("127.0.0.1", inside_addr.port(), true, deadline)
        .await
        .unwrap();
    assert!(accepted(&inside).await);
    let _second = checked.dial().await.unwrap();
    assert!(accepted(&inside).await);
    let stray = Checked::under(&binding, outside_addr, true);
    assert_eq!(stray.dial().await.unwrap_err(), ConnectFailure::Refused);
    assert!(!accepted(&outside).await);
    // An empty set narrows nothing.
    assert!(!node.scoped("main", &[]).narrowed());
}

#[tokio::test]
async fn a_binding_scope_never_widens_the_node_policy() {
    // #627: a binding's entry opens no private range, no blocked port
    // and no plain TCP the node refuses: those stay the node's
    // refusal, not the binding's.
    let (l, addr) = listener().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let all: AllowConnection = "0.0.0.0/0".parse().unwrap();
    let closed = ConnectPolicy::default().scoped("main", &[all]);
    let e = closed
        .connect(&addr.ip().to_string(), addr.port(), true, deadline)
        .await
        .unwrap_err();
    assert_eq!(e, ConnectFailure::Refused);
    assert!(!accepted(&l).await);
    assert!(!closed.permits(SocketAddr::from(([1, 1, 1, 1], 5432)), true));
    let opened = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
        .scoped("main", &["127.0.0.0/8".parse().unwrap()]);
    assert!(!opened.permits(SocketAddr::from(([127, 0, 0, 1], 25)), true));
}

#[tokio::test]
async fn a_name_keeps_only_its_addresses_inside_the_binding() {
    // #627: a name that resolves to an address inside the binding's set
    // and one outside it dials only the one inside, whatever the order
    // the resolver gives.
    let (inside, inside_addr) = listener().await;
    let (outside, outside_addr) = listener().await;
    let both = [outside_addr, inside_addr];
    let node = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
        .resolving_with(move |_, _| Ok(both.to_vec()));
    let scope: AllowConnection = format!("[127.0.0.1/32]:{}", inside_addr.port())
        .parse()
        .unwrap();
    let binding = node.scoped("main", &[scope]);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let (_c, checked) = binding.connect("db", 0, true, deadline).await.unwrap();
    assert_eq!(checked.addr(), inside_addr);
    assert!(accepted(&inside).await);
    assert!(!accepted(&outside).await);
    assert_eq!(
        binding.admission("db", 0, true, deadline).await,
        Admission::Admitted
    );
}

#[tokio::test]
async fn a_revoked_policy_and_its_clones_open_nothing() {
    // #627: a pool whose binding's list changed is revoked; whatever
    // holds a clone of its policy (a cancel's checked address, a
    // sentinel question) opens no socket. Another pool's is untouched.
    let (l, addr) = listener().await;
    let node = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]);
    let old = node.scoped("main", &[]);
    let held = old.clone();
    let checked = Checked::under(&old, addr, true);
    let new = node.scoped("main", &[]);
    old.revoke();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    assert!(
        held.connect("127.0.0.1", addr.port(), true, deadline)
            .await
            .is_err()
    );
    assert_eq!(checked.dial().await.unwrap_err(), ConnectFailure::Refused);
    assert!(!accepted(&l).await);
    let _ = new
        .connect("127.0.0.1", addr.port(), true, deadline)
        .await
        .unwrap();
    assert!(accepted(&l).await);
}

#[test]
fn an_entry_has_one_spelling_on_a_manifest_line() {
    for (text, canonical) in [
        ("10.0.0.0/24", true),
        ("[10.0.0.5/32]:6379", true),
        ("[fd00::/8]:5432", true),
        ("fd00::/8", true),
        ("10.0.0.5", false),
        ("10.0.0.5/24", false),
        ("10.0.0.5/32:6379", false),
        ("10.0.0.5:6379", false),
        ("[fd00::1/8]:5432", false),
    ] {
        let entry: AllowConnection = text.parse().unwrap();
        assert_eq!(entry.is_canonical(text), canonical, "{text}");
    }
}

#[tokio::test]
async fn connector_usage_counts_only_bytes_the_socket_took() {
    use std::sync::atomic::Ordering::Relaxed;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (app, size) in [("shop", 3), ("blog", 5)] {
        let usage = crate::metrics::usage::usage("t", app);
        let mut policy = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]);
        policy.usage = Some(Arc::clone(&usage));
        let checked = Checked::under(&policy, "127.0.0.1:5432".parse().unwrap(), true);
        let (socket, mut peer) = tokio::io::duplex(32);
        let (mut socket, _) = Gated::new(socket, &checked);
        socket.write_all(&vec![1; size]).await.unwrap();
        peer.write_all(&vec![2; size + 1]).await.unwrap();
        socket.read_exact(&mut vec![0; size + 1]).await.unwrap();
        assert_eq!(usage.connector.sent.load(Relaxed), size as u64);
        assert_eq!(usage.connector.received.load(Relaxed), size as u64 + 1);
    }
}
