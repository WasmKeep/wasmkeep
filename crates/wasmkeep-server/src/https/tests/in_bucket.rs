//! Certificates that are followed in the bucket.

use std::collections::BTreeSet;

use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::bucket::{Certificate, CertificateStore, PrivateKey};
use super::*;
use crate::apps::skewed::Skewed;
use crate::secrets::SecretsKey;

const HOST: &str = "shop.test";
const DAY_MS: u64 = 86_400_000;

/// An app's certificates in a bucket, as who orders them has them.
struct App {
    store: Arc<dyn ObjectStore>,
    key: SecretsKey,
    ours: CertificateStore,
}

impl App {
    fn new() -> Self {
        Self::on(Arc::new(InMemory::new()))
    }

    fn on(store: Arc<dyn ObjectStore>) -> Self {
        let key = SecretsKey::generate().unwrap();
        let ours = certificates_in(&store, &key);
        Self { store, key, ours }
    }

    async fn store(&self, host: &str, (chain, key): &(String, String)) -> u64 {
        let PrivateKeyDer::Pkcs8(key) = PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap()
        else {
            panic!("another form");
        };
        let certificate = Certificate {
            directory: "https://authority.test/directory".into(),
            chain: chain.clone(),
            key: PrivateKey::new(Zeroizing::new(key.secret_pkcs8_der().to_vec())),
        };
        let added = self.ours.add_certificate(&self.key, host, &certificate, 0);
        added.await.unwrap()
    }

    async fn make_current(&self, host: &str, seq: u64) {
        let from = self.ours.current(host).await.unwrap().map(|(_, v)| v);
        let made = self.ours.make_current(host, seq, from).await;
        assert!(made.unwrap().is_some());
    }

    async fn publish(&self, host: &str, pair: &(String, String)) -> u64 {
        let seq = self.store(host, pair).await;
        self.make_current(host, seq).await;
        seq
    }

    /// A node with `files` that follows `hosts` in this bucket.
    fn node(&self, files: &[&Files], hosts: &[&str]) -> Arc<Certificates> {
        self.node_on(&self.store, files, hosts)
    }

    fn node_on(
        &self,
        store: &Arc<dyn ObjectStore>,
        files: &[&Files],
        hosts: &[&str],
    ) -> Arc<Certificates> {
        let theirs = certificates_in(store, &self.key);
        let files = files.iter().map(|f| f.files.clone()).collect();
        let hosts = hosts.iter().map(|h| (theirs.clone(), (*h).to_owned()));
        Arc::new(Certificates::load_and_follow(files, vec![], hosts.collect()).unwrap())
    }
}

fn certificates_in(store: &Arc<dyn ObjectStore>, key: &SecretsKey) -> CertificateStore {
    let keys = vec![key.clone()];
    CertificateStore::new(Arc::clone(store), "prod", "acme", "shop", keys)
}

fn good(host: &str) -> (String, String) {
    made(&[host], (-1, 90))
}

/// The SHA-256 of what a client that asks for `name` gets, and that of a pair.
fn given(all: &Certificates, name: Option<&str>) -> Option<String> {
    let key = all.choose(name)?;
    Some(sha256(&key.cert[0]))
}

fn print_of((chain, _): &(String, String)) -> Option<String> {
    let first = CertificateDer::from_pem_slice(chain.as_bytes()).unwrap();
    Some(sha256(&first))
}

fn sha256(of: &[u8]) -> String {
    let print = crate::cluster_tls::pinning::fingerprint(of);
    print.iter().map(|b| format!("{b:02x}")).collect()
}

#[tokio::test]
async fn a_name_is_served_with_its_current_certificate() {
    let app = App::new();
    let node = app.node(&[], &[HOST, "www.test"]);
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), None);
    assert!(!node.covers(HOST) && node.states().is_empty());

    let (first, next) = (good(HOST), good(HOST));
    // It is stored, and not current yet.
    let seq = app.store(HOST, &first).await;
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), None);
    app.make_current(HOST, seq).await;
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some("Shop.test.")), print_of(&first));
    assert!(node.covers(HOST) && !node.covers("www.test"));
    app.publish(HOST, &next).await;
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), print_of(&next));
    // Somebody went back to the one before.
    app.make_current(HOST, seq).await;
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), print_of(&first));

    // Nobody else is shown it, nor told that it is here.
    for name in [
        None,
        Some("www.test"),
        Some("other.test"),
        Some("a.shop.test"),
    ] {
        assert_eq!(given(&node, name), None, "{name:?}");
    }
    let states = node.states();
    let [state] = states.as_slice() else {
        panic!("{}", states.len());
    };
    assert!(state.name == HOST && !state.refused && state.not_after > now());
}

/// What is not good is not taken, whoever wrote it: the one before is served on.
#[tokio::test]
async fn what_is_not_good_leaves_the_one_before() {
    let app = App::new();
    let first = good(HOST);
    app.publish(HOST, &first).await;
    let node = app.node(&[], &[HOST]);
    node.look_in_bucket().await;

    let whole = good(HOST);
    let half = |text: &str| text[..text.len() / 2].to_owned();
    let der = |body: &str| {
        certificates::pem("CERTIFICATE", body.as_bytes()) // no certificate in it
    };
    for (pair, why) in [
        ((whole.0.clone(), good(HOST).1), "not the key of"),
        (good("other.test"), "not for shop.test"),
        (made(&[HOST], (-90, -1)), "it has expired"),
        (made(&[HOST], (1, 90)), "it is not valid yet"),
        ((half(&whole.0), whole.1.clone()), "not whole"),
        (
            (whole.0.clone() + &der("x"), whole.1.clone()),
            "certificate 2",
        ),
        ((String::new(), whole.1.clone()), "no certificate"),
    ] {
        app.publish(HOST, &pair).await;
        node.look_in_bucket().await;
        assert_eq!(given(&node, Some(HOST)), print_of(&first), "{why}");
        assert!(node.states()[0].refused, "{why}");
        let said = format!("{:?}", node.followed);
        assert!(said.contains(why), "{why}: {said}");
        holds_no_key(&said, &pair.1);
        // Nor does a node that starts then serve it.
        let started = app.node(&[], &[HOST]);
        started.look_in_bucket().await;
        assert_eq!(given(&started, Some(HOST)), None, "{why}");
    }

    // One of another name's, moved here; and one that is not there.
    let theirs = app.publish("www.test", &good("www.test")).await;
    let at = |host: &str, seq: u64| {
        StorePath::from(format!("prod/apps/acme/shop/tls/{host}/cert/{seq:016x}"))
    };
    app.store
        .copy(&at("www.test", theirs), &at(HOST, 0x50))
        .await
        .unwrap();
    for (seq, why) in [(0x50, "Tampered"), (0x60, "missing")] {
        app.make_current(HOST, seq).await;
        node.look_in_bucket().await;
        assert_eq!(given(&node, Some(HOST)), print_of(&first), "{why}");
        assert!(node.states()[0].refused, "{why}");
    }
    let current = StorePath::from("prod/apps/acme/shop/tls/shop.test/current");
    app.store.delete(&current).await.unwrap();
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), print_of(&first));

    app.publish(HOST, &whole).await;
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), print_of(&whole));
    assert!(!node.states()[0].refused);
}

/// By the bucket's clock, not the machine's: a node whose own is wrong takes what the others
/// take.
#[tokio::test]
async fn a_certificate_is_valid_by_the_buckets_clock() {
    for ahead in [true, false] {
        let by = 30 * DAY_MS;
        let app = App::on(if ahead {
            Skewed::ahead(by)
        } else {
            Skewed::behind(by)
        });
        let there = if ahead { 30 } else { -30 };
        // Good by this machine's clock alone, then by the bucket's alone.
        for (from, taken) in [(0, false), (there, true)] {
            let pair = made(&[HOST], (from - 1, from + 1));
            app.publish(HOST, &pair).await;
            let node = app.node(&[], &[HOST]);
            node.look_in_bucket().await;
            let want = print_of(&pair).filter(|_| taken);
            assert_eq!(given(&node, Some(HOST)), want, "{ahead} {from}");
        }
    }
}

/// The clock is a write each time it is read: not one for each look, nor for each name.
#[tokio::test(start_paused = true)]
async fn the_buckets_clock_is_read_once_an_hour() {
    let app = App::on(Skewed::ahead(DAY_MS));
    let read = app.ours.now_ms().await.unwrap();
    let ours = u64::try_from(now()).unwrap() * 1000;
    assert!(read > ours + DAY_MS - 60_000, "{read}");
    tokio::time::sleep(Duration::from_secs(3_000)).await;
    // The machine's clock stood still here: this is the first reading, counted on.
    assert_eq!(app.ours.now_ms().await.unwrap(), read + 3_000_000);
    tokio::time::sleep(Duration::from_secs(601)).await;
    assert!(app.ours.now_ms().await.unwrap() < read + 3_000_000);
}

#[tokio::test]
async fn a_certificate_from_a_file_wins() {
    let app = App::new();
    let (mine, wild) = (good(HOST), good("*.shop.test"));
    let (by_name, by_wildcard) = (Files::of(&mine), Files::of(&wild));
    let (own, www, other) = (good(HOST), good("www.shop.test"), good("other.test"));
    app.publish(HOST, &own).await;
    app.publish("www.shop.test", &www).await;
    app.publish("other.test", &other).await;
    let hosts = [HOST, "www.shop.test", "other.test", "none.test"];
    let node = app.node(&[&by_name, &by_wildcard], &hosts);
    node.look_in_bucket().await;
    for (name, want) in [
        (Some(HOST), print_of(&mine)),
        (Some("www.shop.test"), print_of(&wild)),
        (Some("other.test"), print_of(&other)),
        // No stand-in while it has none.
        (Some("none.test"), None),
        // As without any that is followed.
        (Some("unknown.test"), print_of(&mine)),
        (None, print_of(&mine)),
    ] {
        assert_eq!(given(&node, name), want, "{name:?}");
    }
    let named: BTreeSet<_> = node.states().into_iter().map(|s| s.name).collect();
    assert_eq!(
        named,
        [HOST, "*.shop.test", "other.test"].map(String::from).into()
    );

    // A file may give a name up that the bucket has a good certificate for, and no other.
    let (cert, key) = good("else.test");
    by_wildcard.cert(&cert);
    by_wildcard.key(&key);
    node.look_again();
    assert_eq!(given(&node, Some("www.shop.test")), print_of(&wild));
    let file = Files::of(&good("www.shop.test"));
    let node = app.node(&[&file], &hosts);
    node.look_in_bucket().await;
    file.cert(&cert);
    file.key(&key);
    node.look_again();
    assert_eq!(given(&node, Some("www.shop.test")), print_of(&www));
}

/// Within a minute, and without another handshake or a restart; through a bucket that does
/// not answer for a while too.
#[tokio::test(start_paused = true)]
async fn a_new_one_is_followed_within_a_minute() {
    let app = App::new();
    let first = good(HOST);
    app.publish(HOST, &first).await;
    let slow = ThrottledStore::new(Arc::clone(&app.store), ThrottleConfig::default());
    let slow = Arc::new(slow);
    let theirs = Arc::clone(&slow) as Arc<dyn ObjectStore>;
    let node = app.node_on(&theirs, &[], &[HOST, "www.test"]);
    let mut following = tokio::task::JoinSet::new();
    following.spawn(Arc::clone(&node).follow());
    let later = |s| tokio::time::sleep(Duration::from_secs(s));
    later(1).await;
    assert_eq!(given(&node, Some(HOST)), print_of(&first));
    let next = good(HOST);
    app.publish(HOST, &next).await;
    later(60).await;
    assert_eq!(given(&node, Some(HOST)), print_of(&next));

    let answers_after = |s| slow.config_mut(|c| c.wait_get_per_call = Duration::from_secs(s));
    answers_after(1_000_000);
    let last = good(HOST);
    app.publish(HOST, &last).await;
    later(600).await;
    assert_eq!(given(&node, Some(HOST)), print_of(&next));
    // It could not be read, which says nothing of what is there.
    assert!(!node.states()[0].refused);
    answers_after(0);
    // A look that hangs ends by itself, and the next is a minute later.
    later(91).await;
    assert_eq!(given(&node, Some(HOST)), print_of(&last));
}

/// The node ordered a new one and looked for it at once, while a look that began before was
/// still at the one before: that one ends last, and changes nothing. One that begins later
/// goes back, if that is what the bucket names.
#[tokio::test(start_paused = true)]
async fn a_slow_look_brings_no_older_certificate_back() {
    use super::hooked_bucket::{Op, Shared, When};
    let bucket = Shared::new(0);
    let app = App::on(bucket.plain());
    let (first, next) = (good(HOST), good(HOST));
    let seq = app.publish(HOST, &first).await;

    let (reached, go) = <(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>::default();
    let held = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let of = (Arc::clone(&reached), Arc::clone(&go));
    let slow = bucket.hooked(move |op, at, when| {
        let its = op == Op::Get && when == When::After && at.contains("/cert/");
        let waits = its && held.swap(false, std::sync::atomic::Ordering::SeqCst);
        let (reached, go) = of.clone();
        Box::pin(async move {
            if waits {
                reached.notify_one();
                go.notified().await;
            }
            Ok(())
        })
    });
    let node = app.node_on(&slow, &[], &[HOST]);
    let slow = tokio::spawn({
        let node = Arc::clone(&node);
        async move { node.look_in_bucket().await }
    });
    reached.notified().await;
    app.publish(HOST, &next).await;
    node.look_for(HOST).await;
    assert_eq!(given(&node, Some(HOST)), print_of(&next));
    go.notify_one();
    slow.await.unwrap();
    assert_eq!(given(&node, Some(HOST)), print_of(&next));

    app.make_current(HOST, seq).await;
    node.look_in_bucket().await;
    assert_eq!(given(&node, Some(HOST)), print_of(&first));
}

/// A port opens with what the bucket has, and opens all the same when that does not answer.
#[tokio::test(start_paused = true)]
async fn a_start_waits_for_the_first_look_and_not_for_ever() {
    let app = App::new();
    app.publish(HOST, &good(HOST)).await;
    for (answers_after, there) in [(1, true), (1_000_000, false)] {
        let config = ThrottleConfig {
            wait_get_per_call: Duration::from_secs(answers_after),
            ..ThrottleConfig::default()
        };
        let slow: Arc<dyn ObjectStore> =
            Arc::new(ThrottledStore::new(Arc::clone(&app.store), config));
        let node = app.node_on(&slow, &[], &[HOST]);
        let begun = tokio::time::Instant::now();
        node.first_look().await;
        assert!(begun.elapsed() < Duration::from_secs(11));
        assert_eq!(node.covers(HOST), there);
    }
}

#[tokio::test]
async fn a_name_that_can_have_none_in_the_bucket_stops_the_start() {
    let app = App::new();
    for host in ["localhost", "192.0.2.1", "*.shop.test", "Shop.test"] {
        let followed = vec![(app.ours.clone(), host.to_owned())];
        let e = Certificates::load_and_follow(vec![], vec![], followed).unwrap_err();
        assert!(e.contains(host), "{e}");
    }
}

/// Each new certificate and each reason not to take one is told once, and nothing of a key.
#[tokio::test]
async fn the_log_says_it_once_and_holds_no_key() {
    let logs = Logs::default();
    let _guard = logs.catch();
    let app = App::new();
    let node = app.node(&[], &[HOST]);
    let (first, bad) = (good(HOST), good("other.test"));
    for pair in [&first, &bad] {
        app.publish(HOST, pair).await;
        for _ in 0..3 {
            node.look_in_bucket().await;
        }
    }
    let said = logs.text();
    assert_eq!(said.matches("a new certificate").count(), 1, "{said}");
    assert_eq!(said.matches("it is not for shop.test").count(), 1, "{said}");
    for (_, key) in [&first, &bad] {
        holds_no_key(&said, key);
    }
}
