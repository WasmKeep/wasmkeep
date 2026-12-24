//! Nodes of an app whose state is encrypted in the bucket (ADR 0051): what they
//! open, what they refuse, and what they say of it. No node seals yet, so the
//! tests seal the history that is there, and run the nodes as those of a version
//! that does: what these write goes in the clear, as in an app that is only
//! partly converted.

use super::app_delete::{app_node_adjusted, deploy};
use super::prefixed::{PREFIX, Prefixed};
use super::sealed_app::seal_app;
use super::*;
use futures_util::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::sealed_state::SealedState;
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{StateKeys, Use};
use wasmkeep_server::{ClusterConfig, SealingConfig};

const STALE: Duration = Duration::from_millis(600);

/// As a version that seals, with these secrets keys.
fn seals(secrets: &[SecretsKey]) -> impl FnOnce(&mut ClusterConfig) + use<> {
    let sealing = SealingConfig {
        secrets: secrets.to_vec(),
        on: true,
        serves: true,
        stale_after: STALE,
    };
    move |cluster| cluster.sealing = sealing
}

async fn node_that(
    id: &str,
    data: &tempfile::TempDir,
    store: &Arc<dyn ObjectStore>,
    adjust: impl FnOnce(&mut ClusterConfig),
) -> Node {
    let (idle, wall) = (Duration::from_secs(30), Duration::from_secs(30));
    let adjust = |config: &mut ActorConfig| adjust(config.cluster.as_mut().unwrap());
    let (at, wasm) = (data.path(), test_actor_wasm());
    node_configured(id, at, store, idle, &["t"], wasm, wall, "", adjust).await
}

/// The bucket as a node's configuration names it, prefix included: data keys are
/// bound to it.
fn whole(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(Prefixed(Arc::clone(store)))
}

fn root(app: &str) -> StateRoot {
    StateRoot::new(&format!("{PREFIX}/"), "default", app)
}

/// Runs `x` to `count` on a node of its own, stops it, and seals the history.
async fn sealed_history(
    store: &Arc<dyn ObjectStore>,
    count: u32,
    used: Use,
) -> (SecretsKey, StateKeys) {
    let data = tempfile::tempdir().unwrap();
    let before = node_that("before", &data, store, |_| {}).await;
    for n in 1..=count {
        let r = send(before.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n.to_string().as_str()));
    }
    drop(before);
    after_stopped(data.path()).await;
    let key = SecretsKey::generate().unwrap();
    let keys = seal_app(&whole(store), &root("default"), &key, used).await;
    (key, keys)
}

/// The objects of `t/x`'s history, with their bodies.
async fn history(store: &Arc<dyn ObjectStore>) -> Vec<(StorePath, Vec<u8>)> {
    let folder = StorePath::from(test_key(Family::History, "t/x"));
    let listed: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    let mut all = Vec::new();
    for one in listed {
        let body = store.get(&one.location).await.unwrap();
        all.push((one.location, body.bytes().await.unwrap().to_vec()));
    }
    all
}

async fn info(store: &Arc<dyn ObjectStore>, id: &str) -> NodeInfo {
    let at = StorePath::from(format!("nodes/{id}"));
    let body = store.get(&at).await.unwrap().bytes().await.unwrap();
    NodeInfo::decode(&body).unwrap()
}

async fn said(store: &Arc<dyn ObjectStore>, id: &str) -> Option<SealedState> {
    info(store, id).await.sealed_state
}

/// Waits until node `id` says that it refuses the app for `why` (`None`: that
/// it does not).
async fn says(store: &Arc<dyn ObjectStore>, id: &str, why: Option<&str>) -> SealedState {
    eventually(&format!("{id} says {why:?}"), async || {
        said(store, id)
            .await
            .is_some_and(|s| s.refused.as_deref() == why)
    })
    .await;
    said(store, id).await.unwrap()
}

/// `GET x`, sent again while the node that has it is not there yet.
async fn x_on(node: &Node) -> (String, Option<String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let r = send(node.addr, "GET", "/actor/t/x/durable", "").await;
        if r.status == 200 || tokio::time::Instant::now() > deadline {
            assert_eq!(r.status, 200, "{}", r.body);
            return (r.body.trim().to_owned(), r.node);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// An app sealed while it was stopped: a node opens the history, another takes
/// the actor over when the first is cut off, and hands it to a third when it
/// drains. What was written since is plain, and read with the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_app_is_restored_taken_over_and_moved() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, _) = sealed_history(&store, 3, Use::Sealed).await;
    let sealed = history(&store).await;
    assert!(sealed.iter().all(|(_, body)| body.starts_with(b"WKSEAL")));
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let down = Arc::new(AtomicBool::new(false));
    let cut: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&store), Arc::clone(&down)));
    let keys = std::slice::from_ref(&key);
    let a = node_that("a", &dirs[0], &cut, seals(keys)).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "4"), "{}", r.body);
    assert_eq!(r.node.as_deref(), Some("a"));

    let b = node_that("b", &dirs[1], &store, seals(keys)).await;
    settle().await;
    down.store(true, Ordering::SeqCst);
    // Until its lease runs out, a answers for it.
    eventually("b took x over", async || {
        let r = send(b.addr, "GET", "/actor/t/x/durable", "").await;
        r.status == 200 && r.node.as_deref() == Some("b") && r.body.trim() == "4"
    })
    .await;
    let r = send_runnable(b.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "5"), "{}", r.body);
    drop(a);

    let c = node_that("c", &dirs[2], &store, seals(keys)).await;
    settle().await;
    drain(&store, "b").await;
    wait_drain_line(&store, "b", "drained").await;
    assert_eq!(x_on(&c).await, ("5".into(), Some("c".into())), "moved");
    // At its next heartbeat after it read them.
    eventually("c says what it holds", async || {
        said(&store, "c").await.is_some_and(|s| !s.keys.is_empty())
    })
    .await;
    let line = says(&store, "c", None).await;
    assert_eq!(
        (line.secrets, line.keys),
        (vec![key.id().to_owned()], vec![0])
    );
    assert_eq!(line.seen.unwrap().used, "sealed");
    assert!(info(&store, "c").await.can_sealed_state);
    // Nothing of what was sealed was written over or removed.
    let now = history(&store).await;
    assert!(sealed.iter().all(|object| now.contains(object)));
}

/// A node without the key, which is also one with `--no-secrets`, claims
/// nothing and answers 503; it says which secrets key it lacks, never a key. A
/// node that has it takes the actors, also those asked of the first.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_the_key_claims_nothing_and_names_it() {
    without_the_key(Arc::new(InMemory::new())).await;
}

/// The same through a real S3 API.
#[tokio::test(flavor = "multi_thread")]
async fn s3_a_node_without_the_key_claims_nothing_and_names_it() {
    super::s3::run("sealed-state", without_the_key).await;
}

async fn without_the_key(store: Arc<dyn ObjectStore>) {
    let (key, _) = sealed_history(&store, 2, Use::Sealed).await;
    let before = history(&store).await;
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let none = node_that("none", &dirs[0], &store, seals(&[])).await;
    settle().await;
    // A request and a socket alike are told to come back, and not why: which
    // key a node lacks is its operator's to know.
    let upgrade = "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: \
                   dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n";
    for extra in ["", upgrade, "", upgrade] {
        let r = send(none.addr, "GET", "/actor/t/x/durable", extra).await;
        assert_eq!(r.status, 503, "{}", r.body);
        assert_eq!(r.retry_after.as_deref(), Some("1"));
        for not_said in [key.id(), "encrypted", "state-keys", "lease"] {
            assert!(!r.body.contains(not_said), "{not_said}: {}", r.body);
        }
    }
    let line = says(&store, "none", Some("no-key")).await;
    assert_eq!(line.lacks, [key.id()]);
    assert!(!info(&store, "none").await.can_sealed_state);
    let not_ready = none.service.not_ready();
    assert_eq!(not_ready, Some("cannot serve the app's encrypted state"));
    assert_eq!(holder(&store, "t", "x").await, None);
    assert_eq!(history(&store).await, before);

    let keys = std::slice::from_ref(&key);
    let with = node_that("with", &dirs[1], &store, seals(keys)).await;
    wait_drain_line(&store, "with", "serving").await;
    settle().await;
    assert_eq!(x_on(&none).await, ("2".into(), Some("with".into())));
    assert_eq!(x_on(&with).await.0, "2");
}

/// This version opens and does not seal: it serves no sealed app, whatever key
/// it has, and writes nothing of one.
#[tokio::test(flavor = "multi_thread")]
async fn this_version_writes_nothing_into_a_sealed_app() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, _) = sealed_history(&store, 2, Use::Sealed).await;
    let before = history(&store).await;
    let data = tempfile::tempdir().unwrap();
    let as_built = move |cluster: &mut ClusterConfig| cluster.sealing.secrets = vec![key];
    let node = node_that("now", &data, &store, as_built).await;
    settle().await;
    assert_eq!(said(&store, "now").await, None, "as any node of today");
    for _ in 0..2 {
        let r = send(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!(r.status, 503, "{}", r.body);
        let r = send(node.addr, "POST", "/actor/t/new/durable", "").await;
        assert_eq!(r.status, 503, "{}", r.body);
    }
    says(&store, "now", Some("version")).await;
    assert!(!info(&store, "now").await.can_sealed_state);
    assert_eq!(history(&store).await, before);
}

/// Once the app takes sealed objects only, a plain one put in the place of a
/// sealed one is a corrupt object, and so is one altered or taken from another
/// position: the actor answers 500, nothing is deleted, and the others run.
#[tokio::test(flavor = "multi_thread")]
async fn an_object_that_is_not_the_apps_is_corrupt_and_stays() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let before = node_that("before", &data, &store, |_| {}).await;
    for _ in 0..3 {
        send(before.addr, "POST", "/actor/t/x/durable", "").await;
    }
    drop(before);
    after_stopped(data.path()).await;
    let plain = history(&store).await;
    let key = SecretsKey::generate().unwrap();
    seal_app(&whole(&store), &root("default"), &key, Use::SealedOnly).await;
    let sealed = history(&store).await;
    // The one a restore is sure to read: the newest snapshot, or segment.
    let last = sealed.len() - 1;
    let at = sealed[last].0.clone();
    assert_eq!(plain[last].0, at);
    let mut altered = sealed[last].1.clone();
    altered[100] ^= 1;
    let keys = std::slice::from_ref(&key);
    for (n, bad) in [plain[last].1.clone(), altered, sealed[0].1.clone()]
        .into_iter()
        .enumerate()
    {
        assert_ne!(bad, sealed[last].1);
        store.put(&at, bad.clone().into()).await.unwrap();
        let data = tempfile::tempdir().unwrap();
        let node = node_that(&format!("n{n}"), &data, &store, seals(keys)).await;
        settle().await;
        let r = send(node.addr, "GET", "/actor/t/x/durable", "").await;
        assert_eq!(r.status, 500, "{n}: {}", r.body);
        let r = send(node.addr, "GET", &format!("/actor/t/other{n}/fired"), "").await;
        assert_eq!(r.status, 200, "{n}: {}", r.body);
        assert_eq!(history(&store).await.len(), sealed.len());
        store.put(&at, sealed[last].1.clone().into()).await.unwrap();
        assert_eq!(x_on(&node).await.0, "3", "{n}: put back");
        drop(node);
        after_stopped(data.path()).await;
        // Its plain writes would be refused by the next one.
        for (path, _) in history(&store).await {
            if !sealed.iter().any(|(kept, _)| *kept == path) {
                store.delete(&path).await.unwrap();
            }
        }
        for (path, body) in &sealed {
            store.put(path, body.clone().into()).await.unwrap();
        }
    }
}

/// A node follows the line as it does the app's other keys: at the change
/// marker, and within the fallback when the marker was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_node_follows_the_line_and_its_marker() {
    let _on = wasmkeep_server::apps::change_marker_in_force("default/shop");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    seal_app(&whole(&store), &root("shop"), &key, Use::Sealed).await;
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    let current = StorePath::from("formats/default/shop/state-keys/current");

    let _slow =
        wasmkeep_server::apps::change_marker_fallback("default/shop", Duration::from_secs(3));
    let data = tempfile::tempdir().unwrap();
    let node = app_node_adjusted("a", data.path(), &store, seals(keys)).await;
    let (node, _follows) = node.unwrap();
    says(&store, "a", None).await;
    let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);

    // With its marker: the next number, within a period or two.
    app.rotate(keys, 0).await.unwrap();
    let started = std::time::Instant::now();
    eventually("a opened key 1", async || {
        said(&store, "a").await.is_some_and(|s| s.keys == [0, 1])
    })
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );

    // Without: gone, and nobody was told. The fallback finds out, and the actor
    // that runs is refused too, until the line is back. First whatever the
    // marker's own write still wakes.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let body = store.get(&current).await.unwrap().bytes().await.unwrap();
    store.delete(&current).await.unwrap();
    says(&store, "a", Some("went-back")).await;
    let r = send(node.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 503, "{}", r.body);
    store.put(&current, body.into()).await.unwrap();
    says(&store, "a", None).await;
    let r = send_runnable(node.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// An app that is not sealed: a node of today asks for nothing under
/// `state-keys/`. One of a version that seals asks at its epoch and when the
/// marker moved, and not again at rest, whatever the fallback.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_that_is_not_sealed_is_not_asked_about_at_rest() {
    let _on = wasmkeep_server::apps::change_marker_in_force("default/shop");
    let _often =
        wasmkeep_server::apps::change_marker_fallback("default/shop", Duration::from_millis(300));
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    for built in [false, true] {
        let (store, reads, _) = super::change_marker::Watched::over(&bucket);
        let asked = || {
            let reads = reads.lock().unwrap();
            let of = reads.iter().filter(|(key, _)| key.contains("state-keys"));
            of.map(|(_, n)| n).sum::<usize>()
        };
        let data = tempfile::tempdir().unwrap();
        let adjust = seals(&[]);
        let node = app_node_adjusted("a", data.path(), &store, |cluster| {
            if built {
                adjust(cluster);
            }
        });
        let (node, _follows) = node.await.unwrap();
        settle().await;
        let r = send(node.addr, "GET", "/actor/t/x/fired", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let at_start = asked();
        assert!(at_start <= if built { 3 } else { 0 }, "{at_start}");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(asked(), at_start, "built: {built}");
        let shop = AppRef::new(Arc::clone(&bucket), "", "default", "shop");
        shop.announce_change().await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(asked(), at_start + usize::from(built), "built: {built}");
        assert_eq!(said(&bucket, "a").await.is_some(), built);
        drop(node);
        after_stopped(data.path()).await;
    }
}
