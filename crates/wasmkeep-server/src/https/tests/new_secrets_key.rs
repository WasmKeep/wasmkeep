//! An app's certificates while its secrets key is changed.

use std::sync::Mutex;

use futures_util::FutureExt as _;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::bucket::{
    Account, Certificate, CertificateStore, Order, PrivateKey, TlsError,
    other_apps_with_certificates,
};
use super::hooked_bucket::{Op, Shared, When, lost};
use super::*;
use crate::secrets::SecretsKey;

const HOST: &str = "shop.test";

fn keys() -> [SecretsKey; 2] {
    [(); 2].map(|()| SecretsKey::generate().unwrap())
}

fn of(store: &Arc<dyn ObjectStore>, keys: &[SecretsKey]) -> CertificateStore {
    CertificateStore::new(Arc::clone(store), "p", "acme", "shop", keys.to_vec())
}

fn private(of: &str) -> PrivateKey {
    PrivateKey::new(Zeroizing::new(of.as_bytes().to_vec()))
}

fn account() -> Account {
    Account {
        directory: "https://authority.test/directory".into(),
        key: private("the account's"),
    }
}

fn certificate(n: u64) -> Certificate {
    Certificate {
        directory: "https://authority.test/directory".into(),
        chain: format!("chain {n}"),
        key: private(&format!("the key of {n}")),
    }
}

/// An account, two certificates and a key of an order, sealed with `with`, and some text.
async fn filled(all: &CertificateStore, with: &SecretsKey) {
    all.write_account(with, &account(), None).await.unwrap();
    for n in 1..=2 {
        all.add_certificate(with, HOST, &certificate(n), 0)
            .await
            .unwrap();
    }
    let created = all.create_order_key(with, HOST, "a1", &private("a1")).await;
    assert!(created.unwrap());
    all.make_current(HOST, 2, None).await.unwrap();
    all.write_order(HOST, &Order::default(), None)
        .await
        .unwrap();
    all.create_challenge(HOST, "abcdefghijklmnop", "an answer")
        .await
        .unwrap();
}

/// Each opens as it was, by whoever has the keys of `all`.
async fn is_as_it_was(all: &CertificateStore) {
    assert_eq!(all.account().await.unwrap().unwrap().0, account());
    for n in 1..=2 {
        assert_eq!(all.certificate(HOST, n).await.unwrap(), certificate(n));
    }
    assert_eq!(
        all.order_key(HOST, "a1").await.unwrap(),
        Some(private("a1"))
    );
    assert_eq!(all.current(HOST).await.unwrap().unwrap().0, 2);
}

#[tokio::test]
async fn everything_sealed_is_sealed_again_and_is_the_same() {
    let [old, new] = keys();
    let store = Shared::new(0).plain();
    let both = of(&store, &[old.clone(), new.clone()]);
    filled(&both, &old).await;
    let before: Vec<_> = both.sealed().await.unwrap();
    assert_eq!(
        before,
        [
            "tls/account",
            "tls/shop.test/cert/0000000000000001",
            "tls/shop.test/cert/0000000000000002",
            "tls/shop.test/key/a1",
        ]
    );
    let done = both.seal_again(&new).await.unwrap();
    assert_eq!((done.again, done.already, done.left.len()), (4, 0, 0));
    is_as_it_was(&of(&store, std::slice::from_ref(&new))).await;
    let with_old = of(&store, std::slice::from_ref(&old));
    for name in before {
        let refused = match name.as_str() {
            "tls/account" => with_old.account().await.map(drop),
            "tls/shop.test/key/a1" => with_old.order_key(HOST, "a1").await.map(drop),
            _ => with_old.certificate(HOST, 1).await.map(drop),
        };
        assert!(matches!(refused, Err(TlsError::Sealed(..))), "{name}");
    }
    let done = both.seal_again(&new).await.unwrap();
    assert_eq!((done.again, done.already, done.left.len()), (0, 4, 0));
}

/// Cut at each request, before it is done or after: what is there opens with one of the two
/// keys at every moment, and another run ends it.
#[tokio::test]
async fn a_run_that_is_cut_is_ended_by_the_next() {
    let mut cuts = 0;
    for at in 0usize.. {
        let [old, new] = keys();
        let shared = Shared::new(0);
        let store = shared.plain();
        let both = of(&store, &[old.clone(), new.clone()]);
        filled(&both, &old).await;
        let left = Arc::new(Mutex::new(at));
        let cut = shared.hooked(move |_, _, _| {
            let mut left = left.lock().unwrap();
            // And nothing after it.
            if *left == 0 {
                return std::future::ready(Err(lost())).boxed();
            }
            *left -= 1;
            std::future::ready(Ok(())).boxed()
        });
        let run = of(&cut, &[old.clone(), new.clone()]).seal_again(&new).await;
        is_as_it_was(&both).await;
        let done = both.seal_again(&new).await.unwrap();
        assert!(done.left.is_empty());
        assert_eq!(done.again + done.already, 4);
        is_as_it_was(&of(&store, std::slice::from_ref(&new))).await;
        if run.is_ok() {
            break;
        }
        cuts += 1;
    }
    assert!(cuts > 16, "{cuts}");
}

/// A node that still has the old key first, and writes while this runs: a new certificate
/// after the listing, and an account in place of the one that was just read.
#[tokio::test]
async fn what_a_node_writes_meanwhile_is_sealed_again_too() {
    let [old, new] = keys();
    let shared = Shared::new(0);
    let store = shared.plain();
    let node = of(&store, &[old.clone(), new.clone()]);
    filled(&node, &old).await;
    let other = Account {
        key: private("another account's"),
        ..account()
    };
    let (writes, key, theirs) = (node.clone(), old.clone(), other.clone());
    let once = Arc::new(Mutex::new(true));
    let hooked = shared.hooked(move |op, at, when| {
        let hit = op == Op::Get && at.ends_with("tls/account") && when == When::After;
        if !hit || !std::mem::take(&mut *once.lock().unwrap()) {
            return std::future::ready(Ok(())).boxed();
        }
        let (writes, key, theirs) = (writes.clone(), key.clone(), theirs.clone());
        async move {
            let (_, version) = writes.account().await.unwrap().unwrap();
            let put = writes.write_account(&key, &theirs, Some(version)).await;
            assert!(put.unwrap().is_some());
            writes
                .add_certificate(&key, HOST, &certificate(3), 0)
                .await
                .unwrap();
            Ok(())
        }
        .boxed()
    });
    let run = of(&hooked, &[old.clone(), new.clone()]);
    let done = run.seal_again(&new).await.unwrap();
    assert_eq!((done.again, done.left.len()), (5, 0));
    let with_new = of(&store, std::slice::from_ref(&new));
    assert_eq!(with_new.account().await.unwrap().unwrap().0, other);
    assert_eq!(with_new.certificate(HOST, 3).await.unwrap(), certificate(3));
}

#[tokio::test]
async fn what_no_key_opens_is_left_and_named() {
    let [old, new] = keys();
    let store = Shared::new(0).plain();
    let both = of(&store, &[old.clone(), new.clone()]);
    filled(&both, &old).await;
    let third = SecretsKey::generate().unwrap();
    both.add_certificate(&third, HOST, &certificate(3), 0)
        .await
        .unwrap();
    // Not where this version keeps anything: it can be a later one's.
    let odd = StorePath::from("p/apps/acme/shop/tls/shop.test/next");
    store.put(&odd, "wasmkeep-tls 2\n".into()).await.unwrap();
    let done = both.seal_again(&new).await.unwrap();
    assert_eq!(done.again, 4);
    let left: Vec<_> = done.left.iter().map(ToString::to_string).collect();
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(
        left[0].contains("tls/shop.test/cert/0000000000000003") && left[0].contains(third.id())
    );
    assert!(left[1].contains("tls/shop.test/next"));
}

/// An app that has none costs one listing; and one with secrets is not asked at all when
/// the others are looked for.
#[tokio::test]
async fn an_app_without_certificates_costs_one_listing() {
    let [old, new] = keys();
    let shared = Shared::new(0);
    let plain = shared.plain();
    for at in [
        "acme/bare/current",
        "acme/shop/secrets/current",
        "nuts/tls-only/x",
    ] {
        let at = StorePath::from(format!("p/apps/{at}"));
        plain.put(&at, "x".into()).await.unwrap();
    }
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&asked);
    let store = shared.hooked(move |op, at, when| {
        if when == When::Before {
            seen.lock().unwrap().push((op, at.to_owned()));
        }
        std::future::ready(Ok(())).boxed()
    });
    let all = of(&store, &[old, new.clone()]);
    assert!(all.sealed().await.unwrap().is_empty());
    let one = [(Op::List, "p/apps/acme/shop/tls".to_owned())];
    assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), one);

    let theirs = CertificateStore::new(plain, "p", "nuts", "tls-only", vec![]);
    theirs.write_account(&new, &account(), None).await.unwrap();
    let known = |_: &str, app: &str| app == "shop";
    let others = other_apps_with_certificates(&store, "/p/", known).await;
    assert_eq!(
        others.unwrap(),
        [("nuts".to_owned(), "tls-only".to_owned())]
    );
    let listed = asked.lock().unwrap().clone();
    assert!(
        listed
            .iter()
            .all(|(op, at)| *op == Op::List && !at.contains("shop")),
        "{listed:?}"
    );
}
