//! What an operator changes by hand (`wasmkeep certificate retry`).

use super::super::bucket::Claim;
use super::super::retry::{Cleared, Replace, Retried, retry};
use super::*;

/// The wait alone.
const WAIT: Replace<'_> = Replace {
    account: None,
    certificate: false,
};

fn by_new(key: &SecretsKey) -> Replace<'_> {
    Replace {
        account: Some(key),
        ..WAIT
    }
}

/// After failures a node waits for a day; told to, it orders within a minute.
#[tokio::test(start_paused = true)]
async fn a_wait_is_cleared_and_nothing_else() {
    let world = World::new();
    let store = world.store();
    assert_eq!(retry(&store, HOST, WAIT).await.unwrap(), Retried::Unknown);
    world.leads_here.store(false, Ordering::SeqCst);
    let node = world.node("a");
    looks_for(&node, 6 * HOUR).await;
    let before = world.order().await;
    assert_eq!((before.failures, node.failures()), (4, 4));
    world.leads_here.store(true, Ordering::SeqCst);
    assert_eq!(node.look().await.outcome, Outcome::TooEarly);

    let Retried::Cleared(done) = retry(&store, HOST, WAIT).await.unwrap() else {
        panic!("not cleared");
    };
    let want = Cleared {
        waited_until_ms: Some(before.not_before_ms),
        failures: 4,
        why: before.why.clone(),
        ..Cleared::default()
    };
    assert_eq!(done, want);
    let after = world.order().await;
    let not_before_ms = after.not_before_ms;
    assert_eq!(
        after,
        Order {
            not_before_ms,
            ..before
        }
    );
    assert_eq!(world.place(node.look().await.outcome).await, 1);
    assert_eq!((world.order().await.why, node.failures()), (None, 0));
}

/// Three in seven days stay three, whatever an operator says.
#[tokio::test(start_paused = true)]
async fn it_does_not_order_more_than_an_authority_gives() {
    let world = World::new();
    world.at.behave(|b| b.issues = Issues::OtherName);
    let (node, store) = (world.node("a"), world.store());
    let mut full = None;
    for _ in 0..200 {
        node.look().await;
        if let Retried::Cleared(done) = retry(&store, HOST, WAIT).await.unwrap() {
            full = full.or(done.full_until_ms);
        }
        seconds(MINUTE).await;
    }
    assert_eq!(world.at.issued().len(), 3);
    let first = world.order().await.asked[0].at_ms;
    let week = u64::try_from(7 * DAY).unwrap() * 1_000;
    assert!(full.unwrap() >= first + week, "{full:?}");
}

/// A node that orders is not disturbed: it would lose what it does.
#[tokio::test(start_paused = true)]
async fn a_node_that_orders_is_left_alone() {
    let world = World::new();
    let gate = Gate::stop(20);
    let node = world.gated("a", &gate);
    let ordering = tokio::spawn(async move { node.look().await });
    gate.reached.notified().await;
    let before = world.order().await;
    let claim: Claim = before.claim.clone().unwrap();
    let good = Replace {
        certificate: true,
        ..WAIT
    };
    for replace in [WAIT, by_new(&world.key), good] {
        let done = retry(&world.store(), HOST, replace).await.unwrap();
        assert_eq!(done, Retried::Held("a".into(), claim.at_ms + 15 * 60_000));
    }
    assert_eq!(world.order().await, before);
    gate.go.notify_one();
    assert_eq!(world.place(ordering.await.unwrap().outcome).await, 1);
    world.is_well("after it").await;
}

/// One that begins to order after the operator's command read how it stands keeps its claim.
#[tokio::test(start_paused = true)]
async fn a_node_that_was_faster_is_left_alone() {
    let world = World::new();
    world.leads_here.store(false, Ordering::SeqCst);
    let first = world.node("a").look().await.outcome;
    assert!(matches!(first, Outcome::Failed(_)), "{first:?}");
    world.leads_here.store(true, Ordering::SeqCst);
    seconds(2 * MINUTE).await;

    let (reads, goes) = <(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>::default();
    let (at_it, on) = (Arc::clone(&reads), Arc::clone(&goes));
    let first = AtomicBool::new(true);
    let bucket = world.bucket.hooked(move |op, at, when| {
        let read = op == Op::Get && when == When::After && at.ends_with("/order");
        let waits = read && first.swap(false, Ordering::SeqCst);
        let (at_it, on) = (Arc::clone(&at_it), Arc::clone(&on));
        async move {
            if waits {
                at_it.notify_one();
                on.notified().await;
            }
            Ok(())
        }
        .boxed()
    });
    let store = store_of(&bucket, &world.key);
    let command = tokio::spawn(async move { retry(&store, HOST, WAIT).await.unwrap() });
    reads.notified().await;
    let gate = Gate::stop(20);
    let node = world.gated("b", &gate);
    let ordering = tokio::spawn(async move { node.look().await });
    gate.reached.notified().await;
    let before = world.order().await;
    assert!(before.claim.is_some());
    goes.notify_one();
    assert_eq!(command.await.unwrap(), Retried::Changed);
    assert_eq!(world.order().await, before);
    gate.go.notify_one();
    assert_eq!(world.place(ordering.await.unwrap().outcome).await, 1);
}

/// The secrets key is lost: neither the account nor the certificate opens. The node says so,
/// and goes on once an operator gave both up.
#[tokio::test(start_paused = true)]
async fn what_a_lost_key_sealed_is_replaced() {
    let mut world = World::new();
    assert_eq!(world.place(world.node("a").look().await.outcome).await, 1);
    let (first, _) = world.served().await.unwrap();
    let store = world.store();
    let opens = retry(&store, HOST, by_new(&world.key)).await.unwrap();
    assert_eq!(opens, Retried::Opens);

    world.key = SecretsKey::generate().unwrap();
    let (node, store) = (world.node("a"), world.store());
    let look = node.look().await;
    let said = world.order().await.why.unwrap();
    assert!(matches!(look.outcome, Outcome::Unknown(_)), "{look:?}");
    assert!(said.contains("--new-account"), "{said}");
    // The wait alone is not what stops it.
    retry(&store, HOST, WAIT).await.unwrap();
    assert!(matches!(node.look().await.outcome, Outcome::Unknown(_)));

    let done = retry(&store, HOST, by_new(&world.key)).await.unwrap();
    let Retried::Cleared(done) = done else {
        panic!("{done:?}");
    };
    assert_eq!((done.new_account, done.given_up), (true, Some(first)));
    assert_eq!(world.place(node.look().await.outcome).await, 2);
    assert_eq!(world.at.accounts(), 2);
    assert_eq!(world.served_place().await, 2);
    let order = world.order().await;
    assert_eq!((order.given_up, order.why), (None, None));
    // Nothing of the old was deleted by hand.
    assert_eq!(
        world
            .names()
            .await
            .iter()
            .filter(|n| n.starts_with("cert/"))
            .count(),
        2
    );
}

/// Only the account does not open: the attempt that finds it says which, and what to do.
#[tokio::test(start_paused = true)]
async fn an_account_that_does_not_open_is_named() {
    let world = World::new();
    let other = SecretsKey::generate().unwrap();
    let theirs = Account {
        directory: directory(),
        key: PrivateKey::new(Zeroizing::new(b"a key of before".to_vec())),
    };
    world
        .store()
        .write_account(&other, &theirs, None)
        .await
        .unwrap()
        .unwrap();
    let node = world.node("a");
    let look = node.look().await;
    let Outcome::Failed(why) = &look.outcome else {
        panic!("{look:?}");
    };
    for says in ["tls/account", other.id(), "--new-account"] {
        assert!(why.contains(says), "{why}");
    }
    assert_eq!(world.at.asked(Step::Directory), 0);
    let done = retry(&world.store(), HOST, by_new(&world.key))
        .await
        .unwrap();
    let Retried::Cleared(done) = done else {
        panic!("{done:?}");
    };
    assert_eq!((done.new_account, done.given_up), (true, None));
    assert_eq!(world.place(node.look().await.outcome).await, 1);
    world.is_well("a new account").await;
}

/// From one real authority to another before the certificate is due, once each node is set to
/// that: ordered once, and the old one is served until then. A trial does not take it.
#[tokio::test(start_paused = true)]
async fn a_good_certificate_is_replaced_when_told_to() {
    const OTHER: &str = "https://ca.other.test/directory";
    let world = World::new();
    assert_eq!(world.place(world.node("a").look().await.outcome).await, 1);
    let (first, _) = world.served().await.unwrap();
    let (other, trial) = (world.another(OTHER), world.another(STAGING));
    let node = world.node_of("a", &other, OTHER);
    retry(&world.store(), HOST, WAIT).await.unwrap();
    assert_eq!(node.look().await.outcome, Outcome::NotDue);

    let good = Replace {
        certificate: true,
        ..WAIT
    };
    let done = retry(&world.store(), HOST, good).await.unwrap();
    let Retried::Cleared(done) = done else {
        panic!("{done:?}");
    };
    assert_eq!((done.given_up, done.new_account), (Some(first), false));
    assert_eq!(world.served_place().await, 1);
    let tries = world.node_of("b", &trial, STAGING);
    assert_eq!(tries.look().await.outcome, Outcome::NotDue);
    assert_eq!(world.place(node.look().await.outcome).await, 2);
    assert_eq!(node.look().await.outcome, Outcome::NotDue);
    let of = world
        .store()
        .certificate(HOST, world.served().await.unwrap().0)
        .await
        .unwrap();
    assert_eq!(
        (of.directory.as_str(), world.order().await.given_up),
        (OTHER, None)
    );
}
