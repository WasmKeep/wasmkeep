//! Nodes of an app whose state is encrypted in the bucket (ADR 0051): what they
//! open, what they write, what they refuse, and what they say of it. No command
//! seals an app yet, so the tests seal the history that is there, and run the
//! nodes as those of a version whose gate is open.

use super::app_delete::{app_node_adjusted, delete, deploy, recreate_when_quiet, state_keys};
use super::prefixed::{PREFIX, Prefixed};
use super::sealed_app::{seal_app, seal_history};
use super::*;
use futures_util::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::sealed_state::SealedState;
use wasmkeep_cluster::upgrade::this_minor;
use wasmkeep_server::sealed::{ObjectName, seal};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{Operator, StateKeys, Use, Wait};
use wasmkeep_server::{ClusterConfig, SealingConfig};

const STALE: Duration = Duration::from_millis(600);

/// As a version that seals, with these secrets keys.
fn seals(secrets: &[SecretsKey]) -> impl FnOnce(&mut ClusterConfig) + use<> {
    let sealing = SealingConfig {
        secrets: secrets.to_vec(),
        on: true,
        serves: true,
        files: true,
        stale_after: STALE,
        ..SealingConfig::default()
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
pub(super) fn whole(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(Prefixed(Arc::clone(store)))
}

pub(super) fn root(app: &str) -> StateRoot {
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

pub(super) async fn said(store: &Arc<dyn ObjectStore>, id: &str) -> Option<SealedState> {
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

/// `GET x`, sent again while the node that has it is not there yet: on a slow machine
/// with an S3 server beside it, that took more than 15 seconds.
async fn x_on(node: &Node) -> (String, Option<String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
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
/// drains. What each of them wrote is sealed too.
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
    assert!(now.len() > sealed.len());
    assert!(now.iter().all(|(_, body)| body.starts_with(b"WKSEAL")));
    for dir in &dirs {
        all_private(dir.path());
    }
}

/// Whatever its class writes and whether its app is encrypted, a start that leaves
/// a transaction open loses that alone: what it had committed is in the bucket with
/// the event's own write, and so is the deploy that the actor ran. A node of an
/// older deploy, which restores the actor, then refuses to run it.
#[tokio::test(flavor = "multi_thread")]
async fn a_good_start_keeps_its_commits_and_its_deploy_in_every_kind_of_class() {
    // Side by side: each waits for leases to run out.
    let kinds = ["strict", "batched", "gated", "encrypted"];
    futures_util::future::join_all(kinds.map(async |kind| {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = match kind {
            "encrypted" => Some(sealed_history(&store, 1, Use::Sealed).await.0),
            _ => None,
        };
        let node = async |id: &str, data: &tempfile::TempDir, seq: u64, sql: &str| {
            let adjust = |config: &mut ActorConfig| {
                config.deploy_seq = seq;
                if !sql.is_empty() {
                    let start = wasmkeep_server::env::parse(&format!("START_SQL={sql}"));
                    config.env.extend("t", start.unwrap());
                }
                match kind {
                    "batched" => drop(config.batched.insert("t".into())),
                    "gated" => drop(config.gated.insert("t".into())),
                    _ => {}
                }
                if let Some(key) = &key {
                    seals(std::slice::from_ref(key))(config.cluster.as_mut().unwrap());
                }
            };
            let idle = Duration::from_secs(30);
            let (at, wasm) = (data.path(), test_actor_wasm());
            node_configured(id, at, &store, idle, &["t"], wasm, idle, "", adjust).await
        };
        let rows = async |node: &Node, sql: &str| {
            let req = format!(
                "POST /actor/t/x/sql HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sql}",
                sql.len()
            );
            let r = exchange(node.addr, &req).await;
            (r.status, r.body.trim().to_owned())
        };
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        let a = node(
            "a",
            &dirs[0],
            7,
            "CREATE TABLE IF NOT EXISTS started (x)|INSERT INTO started VALUES (1)|\
             BEGIN|INSERT INTO started VALUES (2)",
        )
        .await;
        settle().await;
        // One event in all, on one instance.
        let first = rows(&a, "INSERT INTO started VALUES (3) RETURNING x").await;
        assert_eq!(first, (200, "ok:1".into()), "{kind}");
        drop(a);
        after_stopped(dirs[0].path()).await;

        let b = node("b", &dirs[1], 6, "").await;
        settle().await;
        let (status, said) = rows(&b, "SELECT 1").await;
        assert!(status >= 500, "{kind}: an older deploy ran: {said}");
        drop(b);
        after_stopped(dirs[1].path()).await;

        let c = node("c", &dirs[2], 7, "").await;
        settle().await;
        for (x, there) in [(1, 1), (2, 0), (3, 1)] {
            let row = rows(&c, &format!("SELECT x FROM started WHERE x = {x}")).await;
            assert_eq!(row, (200, format!("ok:{there}")), "{kind}: row {x}");
        }
    }))
    .await;
}

/// The history of a sealed app read while its owner is only suspected dead (ADR
/// 0007, amendment of 2026-12-24) stays sealed until the restore opens it, with
/// the keys the app has by then: also when a new data key was drawn in between.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_history_read_early_is_opened_by_the_restore() {
    use super::failover_wait::early_objects;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics = listener.local_addr().unwrap();
    let forever = std::future::pending();
    tokio::spawn(wasmkeep_server::serve_metrics(listener, None, forever));
    let path = "/actor/t/x/durable";
    for rotated in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (key, state_keys) = sealed_history(&store, 3, Use::Sealed).await;
        let sealed = history(&store).await;
        assert!(sealed.iter().all(|(_, body)| body.starts_with(b"WKSEAL")));
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let down = Arc::new(AtomicBool::new(false));
        let cut: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&store), down.clone()));
        let keys = std::slice::from_ref(&key);
        // Time enough between the early read and the takeover.
        let slower = |cluster: &mut ClusterConfig| {
            seals(keys)(cluster);
            cluster.lease = LeaseConfig::new(3_000, 500, 500, 100).unwrap();
            cluster.failover_wait = Some(Duration::from_secs(10));
        };
        let a = node_that("a", &dirs[0], &cut, slower).await;
        let b = node_that("b", &dirs[1], &store, slower).await;
        settle().await;
        // a restores it, and holds it: nothing is written.
        assert_eq!(x_on(&a).await, ("3".into(), Some("a".into())));

        let (read, used) = (
            early_objects(metrics, "read").await,
            early_objects(metrics, "used").await,
        );
        down.store(true, Ordering::SeqCst);
        stop_listening(a).await;
        let mut early = 0;
        let taken = eventually_some(async || {
            let r = send(b.addr, "POST", path, "").await;
            if r.status == 200 {
                return Some(r.body.trim().to_owned());
            }
            assert_eq!(r.status, 503, "{}", r.body);
            let now = early_objects(metrics, "read").await - read;
            if early == 0 && now >= sealed.len() as u64 - 1 {
                early = now;
                if rotated {
                    state_keys.rotate(keys, 0).await.unwrap();
                }
            }
            None
        })
        .await;
        assert_eq!(taken, "4", "rotated: {rotated}");
        assert!(early > 0, "taken before it was read early");
        let used = early_objects(metrics, "used").await - used;
        assert_eq!(used, early, "rotated: {rotated}");
        let now = history(&store).await;
        assert!(sealed.iter().all(|object| now.contains(object)));
    }
}

/// What `ask` gives once it gives something, within 20 s.
async fn eventually_some<T>(mut ask: impl AsyncFnMut() -> Option<T>) -> T {
    let started = std::time::Instant::now();
    loop {
        if let Some(got) = ask().await {
            return got;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "never");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The file of an earlier holder is known for a copy of what the bucket holds
/// by the checksum inside a sealed object, below the snapshot that the restore
/// starts from: an actor that comes back leaves nothing set aside.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_object_says_that_the_bucket_holds_an_earlier_holders_file() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, _) = sealed_history(&store, 1, Use::Sealed).await;
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    // Nodes whose actors sleep after 300 ms, and wake where they are asked.
    let node = async |id: &str, data: &tempfile::TempDir| {
        let (idle, wall) = (Duration::from_millis(300), Duration::from_secs(30));
        let sealing = seals(std::slice::from_ref(&key));
        let adjust = |config: &mut ActorConfig| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.placement = false;
            sealing(cluster);
        };
        let (at, wasm) = (data.path(), test_actor_wasm());
        node_configured(id, at, &store, idle, &["t"], wasm, wall, "", adjust).await
    };
    let (a, b) = (node("a", &dirs[0]).await, node("b", &dirs[1]).await);
    settle().await;
    super::local_copies::works_on(&store, &a, "a", 1).await;
    super::local_copies::works_on(&store, &b, "b", 1).await;

    let files = wasmkeep_storage::ActorFiles::new(dirs[0].path().join(test_dir("t")).join("x.db"));
    let at = wasmkeep_storage::claimed(&files).expect("a kept its file");
    let above = format!("snapshot/{:016x}-", at.txid + 1);
    let now = history(&store).await;
    assert!(
        now.iter().any(|(k, _)| k.as_ref().contains(&above)),
        "{at:?}"
    );
    assert!(now.iter().all(|(_, body)| body.starts_with(b"WKSEAL")));
    assert_eq!(x_on(&a).await, ("3".to_owned(), Some("a".to_owned())));
    assert_eq!(files.copies().unwrap(), []);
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

/// Every object under the app's `actors/`, with its first bytes' form.
async fn forms(store: &Arc<dyn ObjectStore>) -> Vec<(String, bool)> {
    forms_in(store, test_key(Family::History, "").trim_end_matches('/')).await
}

async fn forms_in(store: &Arc<dyn ObjectStore>, folder: &str) -> Vec<(String, bool)> {
    let folder = StorePath::from(folder);
    let listed: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    let mut all = Vec::new();
    for one in listed {
        let body = store.get(&one.location).await.unwrap();
        let sealed = body.bytes().await.unwrap().starts_with(b"WKSEAL\0\x01");
        all.push((one.location.to_string(), sealed));
    }
    all
}

/// A version that may send some of a sealed app's history in the clear serves
/// none of the app, whatever key it has: neither an actor it never saw, asked
/// first, nor one whose history is there. It writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_does_not_seal_everything_writes_nothing_into_a_sealed_app() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, _) = sealed_history(&store, 2, Use::Sealed).await;
    let before = forms(&store).await;
    let data = tempfile::tempdir().unwrap();
    let seals = seals(&[key]);
    let not_all = move |cluster: &mut ClusterConfig| {
        seals(cluster);
        cluster.sealing.serves = false;
    };
    let node = node_that("now", &data, &store, not_all).await;
    settle().await;
    for name in ["new", "x", "new", "x"] {
        let path = format!("/actor/t/{name}/durable");
        let r = send(node.addr, "POST", &path, "").await;
        assert_eq!(r.status, 503, "{name}: {}", r.body);
    }
    says(&store, "now", Some("version")).await;
    assert!(!info(&store, "now").await.can_sealed_state);
    assert_eq!(forms(&store).await, before);
}

/// A build before the release that seals state, given the right key, in an app that a later
/// one sealed. The floor of such an app stops its start; past that one, the
/// line in it or a sealed object does: it serves no actor, also none that it never
/// saw, announces nothing, and writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_whose_gate_is_closed_serves_no_encrypted_app() {
    use wasmkeep_cluster::app_format::floor;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, _) = sealed_history(&store, 2, Use::Sealed).await;
    let before = forms(&store).await;
    let at = StorePath::from("formats/default/default/floor");
    let marked = store.get(&at).await.unwrap().bytes().await.unwrap();
    let record = floor::decode_record(Some(&marked)).unwrap().unwrap();
    assert!(record.sealed);
    // Without the line, a sealed object says it.
    for (id, floor) in [
        ("marked", marked.clone()),
        ("not", floor::encode(record.floor).into()),
    ] {
        store.put(&at, floor.into()).await.unwrap();
        let data = tempfile::tempdir().unwrap();
        let key = key.clone();
        let before_it = move |cluster: &mut ClusterConfig| {
            cluster.sealing.secrets = vec![key];
            (cluster.sealing.on, cluster.sealing.serves) = (false, false);
        };
        let node = node_that(id, &data, &store, before_it).await;
        settle().await;
        let first = if id == "marked" { "new" } else { "x" };
        for name in [first, "x", "new"] {
            let path = format!("/actor/t/{name}/durable");
            let r = send(node.addr, "POST", &path, "").await;
            assert_eq!(r.status, 503, "{id} {name}: {}", r.body);
        }
        says(&store, id, Some("version")).await;
        assert!(!info(&store, id).await.can_sealed_state);
        assert_eq!(forms(&store).await, before);
    }
}

/// Every writer of history there is, in an app that takes sealed objects only,
/// from its first actor on: nothing under its history is in the clear. A writer
/// that is added and not run here fails this test, by its name.
#[tokio::test(flavor = "multi_thread")]
async fn every_writer_of_a_sealed_app_seals() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let app = whole(&store);
    seal_app(&app, &root("default"), &key, Use::SealedOnly).await;
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let node = async |id: &str, data: &tempfile::TempDir| {
        let adjust = seals(keys);
        node_configured(
            id,
            data.path(),
            &store,
            Duration::from_millis(500),
            &["t", "b"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                config.batched.insert("b".into());
                adjust(config.cluster.as_mut().unwrap());
            },
        )
        .await
    };
    let a = node("a", &dirs[0]).await;
    settle().await;
    // A strict class past its periodic snapshot, and a durable delete: the reset
    // and the snapshot after it.
    for n in 1..=66 {
        let r = send_runnable(a.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n.to_string().as_str()));
    }
    send_runnable(a.addr, "POST", "/actor/t/gone/durable", "").await;
    let r = send_runnable(a.addr, "POST", "/actor/t/gone/delete-durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // A batched class, and the snapshot of its sleep.
    for _ in 0..5 {
        let r = send_runnable(a.addr, "POST", "/actor/b/x/plain", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    eventually("asleep", async || a.service.resident() == 0).await;
    let wrote = |node: &Node| {
        let mut wrote = node.service.wrote_sealed();
        wrote.sort_unstable();
        wrote
    };
    // The last one needs a witness, so a cluster listener: `witness_takeover.rs`.
    let mut all = wasmkeep_server::history_writers();
    all.retain(|writer| *writer != "witness tail");
    all.sort_unstable();
    eventually("every writer wrote", async || wrote(&a) == all).await;

    let written = forms(&store).await;
    assert!(written.len() > 70, "{}", written.len());
    assert!(written.iter().all(|(_, sealed)| *sealed), "{written:?}");
    // And all of it opens, on a node that has nothing of it.
    drop(a);
    after_stopped(dirs[0].path()).await;
    let b = node("b", &dirs[1]).await;
    settle().await;
    for (path, count) in [
        ("/actor/t/x/durable", "66"),
        ("/actor/b/x/plain", "5"),
        ("/actor/t/gone/durable", "0"),
    ] {
        let r = send_runnable(b.addr, "GET", path, "").await;
        assert_eq!((r.status, r.body.trim()), (200, count), "{path}");
    }
}

/// A bucket whose credentials may not read `state-keys/`, and may the rest.
#[derive(Debug)]
struct NoRights(Arc<dyn ObjectStore>);

impl std::fmt::Display for NoRights {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NoRights")
    }
}

fn denied(at: &StorePath) -> object_store::Result<()> {
    if at.as_ref().contains("/state-keys") {
        return Err(object_store::Error::PermissionDenied {
            path: at.to_string(),
            source: "403".into(),
        });
    }
    Ok(())
}

#[async_trait::async_trait]
impl ObjectStore for NoRights {
    async fn put_opts(
        &self,
        at: &StorePath,
        body: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        denied(at)?;
        self.0.put_opts(at, body, options).await
    }
    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(at, options).await
    }
    async fn get_opts(
        &self,
        at: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        denied(at)?;
        self.0.get_opts(at, options).await
    }
    fn delete_stream(
        &self,
        at: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.0.delete_stream(at)
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        match prefix.map_or(Ok(()), denied) {
            Ok(()) => self.0.list(prefix),
            Err(e) => futures_util::stream::iter([Err(e)]).boxed(),
        }
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// A bucket in which what node a says cannot be read, while the flag is up.
#[derive(Debug)]
struct Deaf(Arc<dyn ObjectStore>, Arc<AtomicBool>);

impl std::fmt::Display for Deaf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Deaf")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Deaf {
    async fn put_opts(
        &self,
        at: &StorePath,
        body: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(at, body, options).await
    }
    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(at, options).await
    }
    async fn get_opts(
        &self,
        at: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if at.as_ref().ends_with("nodes/a") && self.1.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "deaf",
                source: "temporary read failure".into(),
            });
        }
        self.0.get_opts(at, options).await
    }
    fn delete_stream(
        &self,
        at: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.0.delete_stream(at)
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.0.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// What such a node costs an app that was never sealed: at rest nothing, for a
/// minute, and two reads when the change marker moves.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_the_rights_asks_nothing_at_rest() {
    let _often =
        wasmkeep_server::apps::change_marker_fallback("default/shop", Duration::from_millis(300));
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    let narrow: Arc<dyn ObjectStore> = Arc::new(NoRights(Arc::clone(&bucket)));
    let (store, reads, _) = super::change_marker::Watched::over(&narrow);
    let asked = || {
        let reads = reads.lock().unwrap();
        let of = |what: &str| {
            let of = reads.iter().filter(|(key, _)| key.contains(what));
            of.map(|(_, n)| n).sum::<usize>()
        };
        (of("state-keys"), of("shop/floor"))
    };
    let data = tempfile::tempdir().unwrap();
    let node = app_node_adjusted("a", data.path(), &store, seals(&[])).await;
    let (node, _follows) = node.unwrap();
    let r = send_runnable(node.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let at_start = asked();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(asked(), at_start);
    let shop = AppRef::new(Arc::clone(&bucket), "", "default", "shop");
    shop.announce_change().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(asked(), (at_start.0 + 1, at_start.1 + 1));
}

/// A node whose credentials are those of before there were data keys: it serves
/// an app that was never sealed, and says what it may not read. Once the app is
/// sealed, a fresh one writes nothing of it, not even a new actor.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_the_rights_serves_plain_apps_alone() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let narrow: Arc<dyn ObjectStore> = Arc::new(NoRights(Arc::clone(&store)));
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let data = tempfile::tempdir().unwrap();
    let node = node_that("plain", &data, &narrow, seals(keys)).await;
    settle().await;
    let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    eventually("it says what it may not read", async || {
        let said = said(&store, "plain").await;
        said.is_some_and(|s| s.unread.as_deref() == Some("denied") && s.refused.is_none())
    })
    .await;
    assert!(!info(&store, "plain").await.can_sealed_state);
    assert_eq!(node.service.not_ready(), None);
    drop(node);
    after_stopped(data.path()).await;

    seal_app(&whole(&store), &root("default"), &key, Use::Sealed).await;
    let before = forms(&store).await;
    let data = tempfile::tempdir().unwrap();
    let node = node_that("fresh", &data, &narrow, seals(keys)).await;
    settle().await;
    for actor in ["new", "x"] {
        let path = format!("/actor/t/{actor}/durable");
        let r = send(node.addr, "POST", &path, "").await;
        assert_eq!(r.status, 503, "{actor}: {}", r.body);
    }
    says(&store, "fresh", Some("denied")).await;
    assert_eq!(forms(&store).await, before);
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
        // The next one finds the history as this one did.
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

/// Submits the restore of `t/x` that `stage` holds, `sealed` being what is staged
/// for it. Its key.
async fn submit(
    store: &Arc<dyn ObjectStore>,
    id: &str,
    stage: &(Vec<u8>, wasmkeep_cluster::actor_restore::Request),
    sealed: impl FnOnce(&str, Vec<u8>) -> Vec<u8>,
) -> String {
    let key = wasmkeep_cluster::control::checked_restore_key(
        &StateRoot::new("", "default", "default"),
        "t",
        "x",
        id,
    )
    .unwrap();
    let folder = test_key(Family::Restores, "");
    let tail = format!("{}.ltx", key.strip_prefix(&folder).unwrap());
    let object = sealed(&tail, stage.0.clone());
    let mut request = stage.1.clone();
    request.size = object.len() as u64;
    super::restore::actor_restore_submit(store, "x", id, &(object, request)).await
}

/// `actor restore` in an app whose state is encrypted: the staged object is
/// opened, and what takes the actor's place is sealed. A second node reads it.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_of_a_sealed_app_is_restored_and_stays_sealed() {
    for used in [Use::Sealed, Use::SealedOnly] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (key, keys, stage) = staged_at_two(&store, used).await;
        let secrets = std::slice::from_ref(&key);
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let node = node_that("a", &dirs[0], &store, seals(secrets)).await;
        settle().await;
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "4"), "{}", r.body);
        let data_key = keys.read(secrets, 0).await.unwrap();
        let sealed = |tail: &str, ltx| {
            let name = ObjectName::staged(&root("default"), tail);
            seal(&data_key, &name, ltx).unwrap()
        };
        let request = submit(&store, "0000000000000001", &stage, sealed).await;
        super::restore::actor_restore_outcome(&store, &request, "done").await;
        assert_eq!(x_on(&node).await.0, "2");
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
        drop(node);
        after_stopped(dirs[0].path()).await;
        let written = forms(&store).await;
        assert!(written.iter().all(|(_, sealed)| *sealed), "{written:?}");
        let node = node_that("b", &dirs[1], &store, seals(secrets)).await;
        settle().await;
        assert_eq!(x_on(&node).await.0, "3");
    }
}

/// `t/x` at 3, in an app sealed as `used`; its secrets key, the app's data keys,
/// and the actor as it was at 2, for a restore.
async fn staged_at_two(
    store: &Arc<dyn ObjectStore>,
    used: Use,
) -> (
    SecretsKey,
    StateKeys,
    (Vec<u8>, wasmkeep_cluster::actor_restore::Request),
) {
    let data = tempfile::tempdir().unwrap();
    let before = node_that("before", &data, store, |_| {}).await;
    for _ in 0..2 {
        let r = send(before.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let stage = super::restore::actor_restore_stage(store, "x").await;
    let r = send(before.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
    drop(before);
    after_stopped(data.path()).await;
    let key = SecretsKey::generate().unwrap();
    let keys = seal_app(&whole(store), &root("default"), &key, used).await;
    (key, keys, stage)
}

/// What is staged and is not the request's own object is refused, with the
/// reason, and the actor goes on as it was: one of another request, one altered,
/// one under a data key that does not exist, and a plain one once the app takes
/// sealed objects only. Before that, a plain one is what an older command stages,
/// and is carried out.
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_object_that_is_not_the_requests_is_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys, stage) = staged_at_two(&store, Use::Sealed).await;
    let secrets = std::slice::from_ref(&key);
    let data = tempfile::tempdir().unwrap();
    let node = node_that("a", &data, &store, seals(secrets)).await;
    settle().await;
    assert_eq!(x_on(&node).await.0, "3");
    let data_key = keys.read(secrets, 0).await.unwrap();
    let as_of = |tail: &str, ltx: Vec<u8>| {
        let name = ObjectName::staged(&root("default"), tail);
        seal(&data_key, &name, ltx).unwrap()
    };
    let refused = async |id: &str, said: &str, sealed: &dyn Fn(&str, Vec<u8>) -> Vec<u8>| {
        let request = submit(&store, id, &stage, sealed).await;
        let why = super::restore::actor_restore_outcome(&store, &request, "refused").await;
        assert!(why.contains(said), "{id}: {why}");
        assert_eq!(x_on(&node).await.0, "3", "{id}");
    };
    refused("0000000000000001", "does not open", &|tail, ltx| {
        as_of(&tail.replace("0000000000000001", "0000000000000009"), ltx)
    })
    .await;
    refused("0000000000000002", "does not open", &|tail, ltx| {
        let mut object = as_of(tail, ltx);
        *object.last_mut().unwrap() ^= 1;
        object
    })
    .await;
    refused("0000000000000003", "data key 7", &|tail, ltx| {
        let mut object = as_of(tail, ltx);
        object[15] = 7;
        object
    })
    .await;
    // Of another length than its request says: it is not the one that was staged.
    {
        let id = "000000000000000a";
        let bare = StateRoot::new("", "default", "default");
        let key = wasmkeep_cluster::control::checked_restore_key(&bare, "t", "x", id).unwrap();
        let folder = test_key(Family::Restores, "");
        let tail = format!("{}.ltx", key.strip_prefix(&folder).unwrap());
        let mut request = stage.1.clone();
        let object = as_of(&tail, stage.0.clone());
        request.size = object.len() as u64 + 1;
        let staged = (object, request);
        let request = super::restore::actor_restore_submit(&store, "x", id, &staged).await;
        let why = super::restore::actor_restore_outcome(&store, &request, "refused").await;
        assert!(why.contains("of another size"), "{why}");
    }
    let request = submit(&store, "0000000000000004", &stage, |_, ltx| ltx).await;
    super::restore::actor_restore_outcome(&store, &request, "done").await;
    assert_eq!(x_on(&node).await.0, "2");
    let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);

    let line = |used| wasmkeep_server::state_keys::Current {
        number: 0,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_server::state_keys::Turn::default(),
    };
    keys.advance(secrets, line(Use::Sealed), line(Use::SealedOnly))
        .await
        .unwrap();
    // Without a deploy nothing follows the line: a new epoch reads it.
    drop(node);
    after_stopped(data.path()).await;
    let node = node_that("a", &data, &store, seals(secrets)).await;
    settle().await;
    assert_eq!(x_on(&node).await.0, "3");
    let request = submit(&store, "0000000000000005", &stage, |_, ltx| ltx).await;
    let why = super::restore::actor_restore_outcome(&store, &request, "refused").await;
    assert!(why.contains("only sealed objects"), "{why}");
    assert_eq!(x_on(&node).await.0, "3");
}

/// Staged under one data key and carried out after a rotation: restored while the
/// old number is still accepted, and refused once it is not.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_staged_before_a_rotation_is_done_until_it_finishes() {
    for finished in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (key, keys, stage) = staged_at_two(&store, Use::Sealed).await;
        let secrets = std::slice::from_ref(&key);
        let data_key = keys.read(secrets, 0).await.unwrap();
        let request = submit(&store, "0000000000000001", &stage, |tail, ltx| {
            let name = ObjectName::staged(&root("default"), tail);
            seal(&data_key, &name, ltx).unwrap()
        })
        .await;
        keys.rotate(secrets, 0).await.unwrap();
        if finished {
            let line = |oldest| wasmkeep_server::state_keys::Current {
                number: 1,
                oldest,
                used: Use::Sealed,
                files: None,
                turn: wasmkeep_server::state_keys::Turn::default(),
            };
            // As the end of a rotation finds it: nothing is under the old key.
            let new = keys.read(secrets, 1).await.unwrap();
            let old = std::slice::from_ref(&data_key);
            seal_history(&whole(&store), &root("default"), old, &new).await;
            keys.advance(secrets, line(0), line(1)).await.unwrap();
        }
        let data = tempfile::tempdir().unwrap();
        let node = node_that("a", &data, &store, seals(secrets)).await;
        settle().await;
        let (outcome, value) = if finished {
            ("refused", "3")
        } else {
            ("done", "2")
        };
        let why = super::restore::actor_restore_outcome(&store, &request, outcome).await;
        assert!(!finished || why.contains("takes none below 1"), "{why}");
        assert_eq!(x_on(&node).await.0, value);
    }
}

/// A process that is killed while it restores an actor leaves a database in the
/// clear in its scratch space. The next one removes it before it serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_starts_empties_its_scratch_space() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let scratch = wasmkeep_server::state_dir(&root("default")).scratch;
    let left = data.path().join(scratch).join("restore-0/actors/t");
    std::fs::create_dir_all(&left).unwrap();
    std::fs::write(left.join("x.db"), "a database").unwrap();
    let node = node_that("a", &data, &store, |_| {}).await;
    assert!(!left.exists());
    let r = send(node.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// A node that lacks the app's key applies nothing and ends nothing: the request
/// waits for one that has it.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_the_key_leaves_a_restore_to_another() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys, stage) = staged_at_two(&store, Use::Sealed).await;
    let secrets = std::slice::from_ref(&key);
    let before = history(&store).await;
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let _none = node_that("none", &dirs[0], &store, seals(&[])).await;
    settle().await;
    let data_key = keys.read(secrets, 0).await.unwrap();
    let request = submit(&store, "0000000000000001", &stage, |tail, ltx| {
        let name = ObjectName::staged(&root("default"), tail);
        seal(&data_key, &name, ltx).unwrap()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let is_there = async |key: String| store.head(&StorePath::from(key)).await.is_ok();
    assert!(is_there(request.clone()).await);
    for ended in ["done", "refused", "conflict", "absent"] {
        assert!(!is_there(format!("{request}.{ended}")).await, "{ended}");
    }
    assert_eq!(history(&store).await, before);
    let with = node_that("with", &dirs[1], &store, seals(secrets)).await;
    super::restore::actor_restore_outcome(&store, &request, "done").await;
    assert_eq!(x_on(&with).await.0, "2");
}

/// A node follows the line as it does the app's other keys: at the change
/// marker, and within the fallback when the marker was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_node_follows_the_line_and_its_marker() {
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

/// The app's floor is marked, as `state seal` does it before it writes the line.
async fn mark(store: &Arc<dyn ObjectStore>) {
    let bucket = ObjectStoreBucket::new(whole(store), PREFIX);
    let floor = floor::relative_key("default", "shop");
    let this = this_minor().unwrap();
    floor::raise(&bucket, &floor, this).await.unwrap();
    assert!(floor::mark(&bucket, &floor).await.unwrap());
}

/// The node opened the first data key of an app that is not encrypted yet.
async fn opened(store: &Arc<dyn ObjectStore>, id: &str) {
    eventually("it opened the key", async || {
        said(store, id).await.is_some_and(|s| s.keys == [0])
    })
    .await;
}

/// For some looks at the bucket each of these nodes refuses the app.
async fn stays_shut(nodes: &[&Node]) {
    let until = std::time::Instant::now() + Duration::from_secs(8);
    while std::time::Instant::now() < until {
        for node in nodes {
            let r = send(node.addr, "POST", "/actor/t/x/durable", "").await;
            assert_eq!(r.status, 503, "{}", r.body);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// `state seal` was stopped between the mark in the app's floor and the line, and every node
/// starts again, on its old disk, which knows that line. None of them runs the app, so none
/// bears the line out for another: all refuse it, for as long as it takes. The command goes
/// on beside them, and they serve the app again by themselves. So does one that is alone.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_that_begin_half_way_do_not_bear_each_other_out() {
    for ids in [&["a"][..], &["a", "b"]] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        deploy(&store).await.unwrap();
        let key = SecretsKey::generate().unwrap();
        let keys = std::slice::from_ref(&key);
        let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
        app.first(keys).await.unwrap();
        let format = StorePath::from("formats/default/shop/recorded-head");
        let recorded = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
        store.put(&format, recorded.into()).await.unwrap();
        let data: Vec<_> = ids.iter().map(|_| tempfile::tempdir().unwrap()).collect();
        let start = async || {
            let mut nodes = Vec::new();
            for (id, data) in ids.iter().zip(&data) {
                let node = app_node_adjusted(id, data.path(), &store, seals(keys)).await;
                nodes.push(node.unwrap());
            }
            nodes
        };
        // Each runs the app in the clear, and keeps the line that it checked.
        let ran = Box::pin(start()).await;
        for id in ids {
            opened(&store, id).await;
        }
        let r = send_runnable(ran[0].0.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        drop(ran);
        mark(&store).await;

        let nodes = Box::pin(start()).await;
        for id in ids {
            says(&store, id, Some("half-way")).await;
        }
        stays_shut(&nodes.iter().map(|(node, _)| node).collect::<Vec<_>>()).await;

        let operator = Operator::new(whole(&store), PREFIX, "default", "shop");
        let wait = Wait {
            most: Duration::from_secs(30),
            say: &|_| {},
        };
        let sealed = operator.beside_this_version().seal(keys, &key, wait).await;
        assert_eq!(sealed.unwrap().waiting, Vec::<String>::new());
        for (node, _) in &nodes {
            let r = send_runnable(node.addr, "GET", "/actor/t/x/durable", "").await;
            assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        }
    }
}

/// The nodes are started again one after the other, the app half way: each is let in by one
/// that serves it, which may have been let in so itself. Once none serves it, none does.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_begins_half_way_is_let_in_by_one_that_serves_the_app() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    app.first(keys).await.unwrap();
    let [on_a, on_b] = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let start = async |id: &str, data: &tempfile::TempDir| {
        let node = app_node_adjusted(id, data.path(), &store, seals(keys)).await;
        node.unwrap()
    };
    let write = async |node: &Node, nth: &str| {
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, nth), "{}", r.body);
    };
    let first = start("a", &on_a).await;
    opened(&store, "a").await;
    mark(&store).await;
    let b = start("b", &on_b).await;
    opened(&store, "b").await;
    says(&store, "b", None).await;
    write(&b.0, "1").await;
    drop(first);
    let a = start("a", &on_a).await;
    opened(&store, "a").await;
    says(&store, "a", None).await;
    write(&a.0, "2").await;
    drop((a, b));
    let a = start("a", &on_a).await;
    says(&store, "a", Some("half-way")).await;
    stays_shut(&[&a.0]).await;
}

/// Node b ran the app before it was encrypted, and is cut off from the bucket beyond its lease,
/// as if it stood still: `state seal` does not wait for it. Then an older line is put back, and b
/// comes back, and writes its lease before it has read what a says now: here that cannot be read
/// for a while. It takes no write until it has: a saw the later line.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_was_away_for_the_conversion_writes_nothing_beside_an_older_line() {
    Box::pin(away_for_the_conversion(false)).await;
}

/// The same after the app's whole prefix was put back as it was before: its floor says no more
/// that anybody began to encrypt the app.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_was_away_for_the_conversion_writes_nothing_beside_an_older_floor() {
    Box::pin(away_for_the_conversion(true)).await;
}

async fn away_for_the_conversion(floor_too: bool) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    app.first(keys).await.unwrap();
    let format = StorePath::from("formats/default/shop/recorded-head");
    let recorded = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    store.put(&format, recorded.into()).await.unwrap();
    let away = Arc::new(AtomicBool::new(false));
    let deaf = Arc::new(AtomicBool::new(false));
    let cut_off = Flaky::new(Arc::clone(&store), Arc::clone(&away));
    let seen_by_b: Arc<dyn ObjectStore> = Arc::new(Deaf(Arc::new(cut_off), Arc::clone(&deaf)));
    let [on_a, on_b] = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    // A live node fences one that is silent for long, and that one ends when it comes back. This
    // is the time before, which is a few seconds on real nodes.
    let adjust = seals(keys);
    let a = app_node_adjusted("a", on_a.path(), &store, |cluster| {
        adjust(cluster);
        cluster.lease = LeaseConfig::new(3_000, 60_000, 200, 100).unwrap();
    })
    .await;
    let b = app_node_adjusted("b", on_b.path(), &seen_by_b, seals(keys)).await;
    let ((_a, _follows_a), (b, _follows_b)) = (a.unwrap(), b.unwrap());
    for id in ["a", "b"] {
        opened(&store, id).await;
    }
    let line = StorePath::from("formats/default/shop/state-keys/current");
    let older = store.get(&line).await.unwrap().bytes().await.unwrap();
    let floor = StorePath::from("formats/default/shop/floor");
    let older_floor = store.get(&floor).await.unwrap().bytes().await.unwrap();
    away.store(true, Ordering::SeqCst);
    let operator = Operator::new(whole(&store), PREFIX, "default", "shop");
    let wait = Wait {
        most: Duration::from_secs(30),
        say: &|_| {},
    };
    let sealed = operator.beside_this_version().seal(keys, &key, wait).await;
    assert_eq!(sealed.unwrap().waiting, Vec::<String>::new());
    store.put(&line, older.into()).await.unwrap();
    if floor_too {
        let sealed = store.get(&floor).await.unwrap().bytes().await.unwrap();
        assert_ne!(sealed, older_floor, "it was marked");
        store.put(&floor, older_floor.into()).await.unwrap();
    }
    // It says that it saw the later line, whether it looked at this one or not.
    let seen = said(&store, "a").await.unwrap().seen.unwrap();
    assert_eq!(seen.used, "sealed");

    // Its own lease is over too, and nothing that it heard of a counts any more.
    tokio::time::sleep(Duration::from_secs(4)).await;
    deaf.store(true, Ordering::SeqCst);
    away.store(false, Ordering::SeqCst);
    // Another actor each time, which has no encrypted history to be met. What b does not take
    // it may pass on to a, which encrypts.
    let mut asked = 0;
    let until = std::time::Instant::now() + Duration::from_secs(8);
    while std::time::Instant::now() < until {
        asked += 1;
        if until - std::time::Instant::now() < Duration::from_secs(4) {
            deaf.store(false, Ordering::SeqCst);
        }
        let path = format!("/actor/t/new-{asked}/durable");
        let r = send(b.addr, "POST", &path, "").await;
        let by_a = r.status == 200 && r.node.as_deref() == Some("a");
        assert!(r.status == 503 || by_a, "{path}: {:?} {}", r.node, r.body);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    says(&store, "b", Some("went-back")).await;
    // And nothing in the clear is there.
    let folder = root("shop").base(Family::History);
    for (at, sealed) in forms_in(&store, folder.trim_end_matches('/')).await {
        assert!(sealed, "{at}");
    }
}

/// What `state seal` and `state rotate-key` wait for, as a running node says it: it
/// opened the first key while the app is still in the clear, then that all it writes
/// is sealed, then the same of the next key. An actor writes all the while. With it,
/// how long the node keeps old history, for what the commands say beforehand.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_node_says_each_step_that_a_command_waits_for() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let data = tempfile::tempdir().unwrap();
    let adjust = seals(keys);
    let node = app_node_adjusted("a", data.path(), &store, |cluster| {
        adjust(cluster);
        cluster.history_retention = Duration::from_secs(7_200);
        cluster.idle_compaction = false;
    });
    let (node, _follows) = node.await.unwrap();
    let mut wrote = 0;
    let mut write = async || {
        wrote += 1;
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, wrote.to_string().as_str()),
            "{}",
            r.body
        );
    };
    write().await;
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    let line = |used| wasmkeep_server::state_keys::Current {
        number: 0,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_server::state_keys::Turn::default(),
    };
    let steps: [(&[u64], Option<u64>); 3] = [(&[0], None), (&[0], Some(0)), (&[0, 1], Some(1))];
    for (step, (opened, sealing)) in steps.into_iter().enumerate() {
        match step {
            0 => drop(app.first(keys).await.unwrap()),
            1 => {
                let to = line(Use::Sealed);
                app.advance(keys, line(Use::Unused), to).await.unwrap();
            }
            _ => drop(app.rotate(keys, 0).await.unwrap()),
        }
        // As a waiting command does.
        let told = whole(&store);
        let told = wasmkeep_server::apps::announce_change(told.as_ref(), PREFIX, "default", "shop");
        told.await.unwrap();
        eventually(&format!("step {step}"), async || {
            said(&store, "a")
                .await
                .is_some_and(|s| s.keys == opened && s.seals == sealing)
        })
        .await;
        write().await;
    }
    let said = said(&store, "a").await.unwrap();
    assert_eq!((said.window, said.keeps_idle), (Some(7_200), true));
}

/// An app that is not sealed: a node of before 0.22 asks for nothing under
/// `state-keys/`. One of this version asks at its epoch and when the
/// marker moved, and not again at rest, whatever the fallback.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_that_is_not_sealed_is_not_asked_about_at_rest() {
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
            adjust(cluster);
            (cluster.sealing.on, cluster.sealing.serves) = (built, built);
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

/// The app `default/shop`, as an operator's command names it: under the prefix that its
/// data keys are bound to.
fn shop(store: &Arc<dyn ObjectStore>) -> wasmkeep_server::apps::AppRef {
    wasmkeep_server::apps::AppRef::new(whole(store), PREFIX, "default", "shop")
}

/// Everything under the app's `state/`, with the bodies.
async fn all_state(store: &Arc<dyn ObjectStore>) -> Vec<(StorePath, bytes::Bytes)> {
    let folder = StorePath::from("state/default/shop");
    let listed: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    let mut all = Vec::new();
    for one in listed {
        let body = store.get(&one.location).await.unwrap().bytes().await;
        all.push((one.location, body.unwrap()));
    }
    all
}

/// An encrypted app is deleted, and its name used again. Somebody who kept a copy of the old
/// objects and may write to the bucket puts them back. Nothing of the deleted app opens in the
/// new one (ADR 0051, section 8, rule 1).
#[tokio::test(flavor = "multi_thread")]
async fn nothing_of_a_deleted_app_opens_in_the_one_created_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    app.first(keys).await.unwrap();
    let unused = app.current().await.unwrap().unwrap();
    let sealed = wasmkeep_server::state_keys::Current {
        used: Use::Sealed,
        ..unused
    };
    app.advance(keys, unused, sealed).await.unwrap();

    let data = tempfile::tempdir().unwrap();
    let (node, follows) = app_node_adjusted("old", data.path(), &store, seals(keys))
        .await
        .unwrap();
    for n in 1..=7 {
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n.to_string().as_str()));
    }
    follows.abort();
    drop(node);
    after_stopped(data.path()).await;
    let kept = all_state(&store).await;
    assert!(kept.iter().any(|(_, body)| body.starts_with(b"WKSEAL")));

    delete(&store).await.unwrap();
    assert!(all_state(&store).await.is_empty());
    // Without the secrets key, or with another, nothing changes.
    let before = app.current().await.unwrap().unwrap();
    let other = SecretsKey::generate().unwrap();
    for (given, says) in [
        (Vec::new(), "--recreate --secrets-key FILE"),
        (vec![other], "not under one given"),
    ] {
        let refused = shop(&store).with_secrets_keys(given);
        let refused = refused.recreate(Duration::ZERO).await.unwrap_err();
        assert!(refused.to_string().contains(says), "{refused}");
    }
    assert_eq!(app.current().await.unwrap(), Some(before));
    assert!(shop(&store).tombstone().await.unwrap().is_some());

    let given = shop(&store).with_secrets_keys(keys.to_vec());
    assert!(recreate_when_quiet(&given, Duration::from_millis(500)).await);
    let line = app.current().await.unwrap().unwrap();
    assert_eq!((line.number, line.oldest, line.used), (1, 1, before.used));
    deploy(&store).await.unwrap();
    for (at, body) in kept {
        store.put(&at, body.into()).await.unwrap();
    }

    // A node that never saw the app, and one that knew it under the older line, with the files
    // that it kept.
    let fresh = tempfile::tempdir().unwrap();
    for (n, (id, dir)) in [("new", fresh.path()), ("old", data.path())]
        .into_iter()
        .enumerate()
    {
        let (node, follows) = app_node_adjusted(id, dir, &store, seals(keys))
            .await
            .unwrap();
        settle().await;
        let r = send_runnable(node.addr, "POST", "/actor/t/y/durable", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, (n + 1).to_string().as_str())
        );
        let r = send(node.addr, "GET", "/actor/t/x/durable", "").await;
        assert_eq!(r.status, 500, "{id}: the old app's state: {}", r.body);
        follows.abort();
        drop(node);
        after_stopped(dir).await;
    }
    // What the new app wrote is under the number that is taken.
    let folder = StorePath::from("state/default/shop/actors/t/y");
    let written: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    assert!(!written.is_empty());
    for one in written {
        let body = store.get(&one.location).await.unwrap().bytes().await;
        assert_eq!(body.unwrap()[..16], *b"WKSEAL\0\x01\0\0\0\0\0\0\0\x01");
    }
}

/// Creating an encrypted app again is cut off after its new data key was drawn, before the
/// tombstone went: it is still deleted, and run again it goes to its end. Credentials that
/// may not read the data keys do it for an app that never was encrypted, and for no other.
#[tokio::test]
async fn creating_an_encrypted_app_again_can_be_cut_off_and_needs_to_know() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let late = Duration::from_millis(500);
    let narrow = || {
        let narrow: Arc<dyn ObjectStore> = Arc::new(NoRights(Arc::clone(&store)));
        wasmkeep_server::apps::AppRef::new(whole(&narrow), PREFIX, "default", "shop")
            .with_secrets_keys(keys.to_vec())
    };
    deploy(&store).await.unwrap();
    delete(&store).await.unwrap();
    assert!(recreate_when_quiet(&narrow(), late).await);

    deploy(&store).await.unwrap();
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    app.first(keys).await.unwrap();
    let unused = app.current().await.unwrap().unwrap();
    let line = wasmkeep_server::state_keys::Current {
        used: Use::SealedOnly,
        ..unused
    };
    app.advance(keys, unused, line).await.unwrap();
    delete(&store).await.unwrap();
    let refused = narrow().recreate(Duration::ZERO).await.unwrap_err();
    assert!(refused.to_string().contains("is encrypted"), "{refused}");

    let given = shop(&store).with_secrets_keys(keys.to_vec());
    // It died right after its data key was drawn: that is all there is of it.
    app.rotate(keys, 0).await.unwrap();
    // Its delete goes elsewhere: as when the command dies right before it.
    let cut_off = given.clone();
    let cut_off = cut_off.with_collector_store(Arc::new(Prefixed(Arc::new(InMemory::new()))));
    assert!(recreate_when_quiet(&cut_off, late).await);
    let stands = async || {
        let line = app.current().await.unwrap().unwrap();
        (line.number, line.oldest, line.used)
    };
    assert_eq!(stands().await, (2, 2, Use::SealedOnly));
    assert!(given.tombstone().await.unwrap().is_some());
    assert!(deploy(&store).await.is_err(), "it is still deleted");
    // Run again, it goes on, without another `app delete`: what the first run
    // left, its `recreated`, is written over.
    assert!(recreate_when_quiet(&given, late).await);
    assert!(given.tombstone().await.unwrap().is_none());
    // The data key that was drawn for it is good: no other is drawn.
    assert_eq!(stands().await, (2, 2, Use::SealedOnly));
    deploy(&store).await.unwrap();
    // Deleted once more, it gets another.
    delete(&store).await.unwrap();
    assert!(recreate_when_quiet(&given, late).await);
    assert_eq!(stands().await, (3, 3, Use::SealedOnly));
}

/// A bucket that holds the answer to each listing of one folder, once it has it, until it
/// is let go.
#[derive(Debug)]
struct HeldListing {
    store: Arc<dyn ObjectStore>,
    at: &'static str,
    held: Arc<tokio::sync::Notify>,
    go: Arc<tokio::sync::Notify>,
}

impl std::fmt::Display for HeldListing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldListing")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldListing {
    async fn put_opts(
        &self,
        at: &StorePath,
        body: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.store.put_opts(at, body, options).await
    }
    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.store.put_multipart_opts(at, options).await
    }
    async fn get_opts(
        &self,
        at: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.store.get_opts(at, options).await
    }
    fn delete_stream(
        &self,
        at: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.store.delete_stream(at)
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        let listed = self.store.list(prefix);
        if prefix.is_none_or(|at| !at.as_ref().ends_with(self.at)) {
            return listed;
        }
        let (held, go) = (Arc::clone(&self.held), Arc::clone(&self.go));
        let whole = async move {
            let all: Vec<_> = listed.collect().await;
            held.notify_one();
            go.notified().await;
            futures_util::stream::iter(all)
        };
        futures_util::stream::once(whole).flatten().boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.store.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.store.copy_opts(from, to, options).await
    }
}

/// Encrypts the app `default/shop`, as `state seal` leaves it.
async fn encrypts_state(store: &Arc<dyn ObjectStore>, keys: &[SecretsKey], used: Use) -> StateKeys {
    let app = StateKeys::new(whole(store), PREFIX, "default", "shop");
    app.first(keys).await.unwrap();
    let unused = app.current().await.unwrap().unwrap();
    let line = wasmkeep_server::state_keys::Current { used, ..unused };
    app.advance(keys, unused, line).await.unwrap();
    app
}

/// Two operators create the app again at once. The second one checked, and goes on only when
/// the first is done and the new app has written: it draws no data key, or what the app wrote
/// would never be read again.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_that_is_created_again_by_two_at_once_loses_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    deploy(&store).await.unwrap();
    let app = encrypts_state(&store, keys, Use::Sealed).await;
    delete(&store).await.unwrap();

    let late = Duration::from_millis(500);
    let [held, go] = [(); 2].map(|()| Arc::new(tokio::sync::Notify::new()));
    let slow: Arc<dyn ObjectStore> = Arc::new(HeldListing {
        store: Arc::clone(&store),
        at: "apps/default/shop",
        held: Arc::clone(&held),
        go: Arc::clone(&go),
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let second = shop(&slow).with_secrets_keys(keys.to_vec());
    let second = tokio::spawn(async move { second.recreate(late).await });
    held.notified().await;

    let first = shop(&store).with_secrets_keys(keys.to_vec());
    assert!(recreate_when_quiet(&first, late).await);
    deploy(&store).await.unwrap();
    let write = async |id: &str, count: &str| {
        let data = tempfile::tempdir().unwrap();
        let (node, follows) = app_node_adjusted(id, data.path(), &store, seals(keys))
            .await
            .unwrap();
        settle().await;
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, count), "{}", r.body);
        follows.abort();
        drop(node);
        after_stopped(data.path()).await;
    };
    Box::pin(write("one", "1")).await;
    go.notify_one();
    let ended = second.await.unwrap();
    assert!(matches!(ended, Ok(false)), "{ended:?}");
    let line = app.current().await.unwrap().unwrap();
    assert_eq!((line.number, line.oldest), (1, 1));
    Box::pin(write("two", "2")).await;
}

/// A node that runs through the delete and the new creation of its app never serves the new
/// one: neither one that follows the app, nor one whose follower stands still and whose lease
/// was fenced. So what it knew of the app's data keys counts for nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_never_stopped_does_not_serve_the_app_created_again() {
    for follows_on in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        let keys = std::slice::from_ref(&key);
        deploy(&store).await.unwrap();
        encrypts_state(&store, keys, Use::Sealed).await;
        let data = tempfile::tempdir().unwrap();
        let (node, follows) = app_node_adjusted("kept", data.path(), &store, seals(keys))
            .await
            .unwrap();
        let post = async || {
            let r = send(node.addr, "POST", "/actor/t/x/durable", "").await;
            (r.status, r.body.trim().to_owned())
        };
        eventually("it serves the app", async || post().await.0 == 200).await;
        if !follows_on {
            follows.abort();
        }
        let ask = wasmkeep_server::apps::DeleteApp {
            resume: None,
            wait: Duration::from_secs(2),
            force: true,
            who: "test".into(),
            late: Duration::from_secs(1),
        };
        wasmkeep_server::apps::delete_app(
            Arc::clone(&store),
            "",
            "default",
            "shop",
            &ask,
            &mut |_| {},
            Duration::from_millis(100),
            Duration::from_millis(300),
        )
        .await
        .unwrap();
        let given = shop(&store).with_secrets_keys(keys.to_vec());
        assert!(recreate_when_quiet(&given, Duration::from_millis(500)).await);
        deploy(&store).await.unwrap();
        // Long past a lease.
        for _ in 0..40 {
            let answer = post().await;
            assert_ne!(answer.0, 200, "follows: {follows_on}: {answer:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(all_state(&store).await.is_empty(), "it wrote");
    }
}

/// Somebody puts the line of before the encryption back, before the app is created again: its
/// floor says that it was encrypted. Encrypted once more, it takes nothing of the old one.
#[tokio::test]
async fn a_line_put_back_does_not_hide_that_the_deleted_app_was_encrypted() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let late = Duration::from_millis(500);
    deploy(&store).await.unwrap();
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    app.first(keys).await.unwrap();
    let at = StorePath::from("formats/default/shop/state-keys/current");
    let unused = store.get(&at).await.unwrap().bytes().await.unwrap();
    encrypts_state(&store, keys, Use::Sealed).await;
    delete(&store).await.unwrap();
    store.put(&at, unused.into()).await.unwrap();

    let refused = shop(&store).recreate(Duration::ZERO).await.unwrap_err();
    assert!(
        refused.to_string().contains("--secrets-key FILE"),
        "{refused}"
    );
    let given = shop(&store).with_secrets_keys(keys.to_vec());
    assert!(recreate_when_quiet(&given, late).await);
    let line = app.current().await.unwrap().unwrap();
    assert_eq!((line.number, line.oldest, line.used), (1, 1, Use::Unused));

    // The same with one that says `sealed`, written once more after the delete: as it was after
    // the last time that the app was created again, with all that lay beside it.
    let to = wasmkeep_server::state_keys::Current {
        used: Use::Sealed,
        ..line
    };
    app.advance(keys, line, to).await.unwrap();
    deploy(&store).await.unwrap();
    let kept = state_keys(&store).await;
    delete(&store).await.unwrap();
    for (at, body) in kept {
        store.put(&StorePath::from(at), body.into()).await.unwrap();
    }
    assert!(recreate_when_quiet(&given, late).await);
    let line = app.current().await.unwrap().unwrap();
    assert_eq!((line.number, line.oldest, line.used), (2, 2, Use::Sealed));

    // Without any line, nobody can say what the app takes: its nodes would refuse it.
    deploy(&store).await.unwrap();
    delete(&store).await.unwrap();
    for (at, _) in state_keys(&store).await {
        store.delete(&StorePath::from(at)).await.unwrap();
    }
    let refused = given.recreate(Duration::ZERO).await.unwrap_err();
    assert!(refused.to_string().contains("not there"), "{refused}");
}

/// The release that lets an app begin encrypted, or this build's own once that is a later one: the
/// floor of a new app begins there, and an older `wasmkeep` is refused.
fn release() -> floor::Minor {
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    this.max(wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE)
}

/// The app `default/shop` as the `wasmkeep` of the release that lets an app begin encrypted
/// deploys it, `given` being what it adds.
async fn deploys(
    store: &Arc<dyn ObjectStore>,
    given: impl FnOnce(wasmkeep_server::apps::AppRef) -> wasmkeep_server::apps::AppRef,
) -> Result<(), wasmkeep_server::apps::DeployError> {
    let release = release();
    let app = shop(store).that_seals_files().as_version(release);
    let runtime = super::deploy_runtime();
    let wasm = vec![
        ("t".to_owned(), test_actor_wasm().to_vec()),
        ("blob".to_owned(), super::blobs::blob_actor().to_vec()),
    ];
    given(app).deploy(&runtime, wasm).await.map(drop)
}

/// A node of that release.
fn of_the_release(keys: &[SecretsKey]) -> impl FnOnce(&mut ClusterConfig) + use<> {
    let adjust = seals(keys);
    move |cluster| {
        adjust(cluster);
        let release = release();
        cluster.version = Some(format!("{release}.0"));
    }
}

/// How the app stands, with its files.
async fn stands(app: &StateKeys) -> String {
    app.current().await.unwrap().unwrap().shown()
}

const ENCRYPTED: &str = "0000000000000000 0000000000000000 sealed-only \
                         files=sealed-only:0000000000000000";

/// An app that is encrypted by its first deploy: every object of it that a node ever wrote is, and
/// the app takes no other. A node that cannot serve it refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_is_encrypted_from_its_first_deploy_on() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    let encrypts = |app: wasmkeep_server::apps::AppRef| {
        app.with_secrets_keys(keys.to_vec())
            .that_is_encrypted(Some(key.clone()))
    };
    // Another key than the ones given: before anything is written.
    let other = SecretsKey::generate().unwrap();
    let refused = deploys(&store, |app| encrypts(app).that_is_encrypted(Some(other))).await;
    assert!(refused.unwrap_err().to_string().contains("Nothing changed"));
    assert!(store.list(None).try_next().await.unwrap().is_none());

    deploys(&store, encrypts).await.unwrap();
    assert_eq!(stands(&app).await, ENCRYPTED);
    let data = tempfile::tempdir().unwrap();
    let (node, follows) = app_node_adjusted("a", data.path(), &store, of_the_release(keys))
        .await
        .unwrap();
    settle().await;
    let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let history: Vec<_> = all_state(&store).await;
    let history = history
        .iter()
        .filter(|(at, _)| at.as_ref().contains("/actors/"));
    let sealed: Vec<_> = history
        .map(|(_, body)| body.starts_with(b"WKSEAL"))
        .collect();
    assert!(!sealed.is_empty() && sealed.iter().all(|sealed| *sealed));
    let said = says(&store, "a", None).await;
    assert_eq!(said.seen.unwrap().files.as_deref(), Some("sealed-only:0"));

    // Later deploys may say it again, or not.
    deploys(&store, encrypts).await.unwrap();
    deploys(&store, |app| app).await.unwrap();
    assert_eq!(stands(&app).await, ENCRYPTED);
    follows.abort();
    drop(node);

    // One that encrypts state alone would write files in the clear.
    let data = tempfile::tempdir().unwrap();
    let adjust = of_the_release(keys);
    let (node, _follows) = app_node_adjusted("b", data.path(), &store, |cluster| {
        adjust(cluster);
        cluster.sealing.files = false;
    })
    .await
    .unwrap();
    says(&store, "b", Some("version")).await;
    let r = send(node.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 503, "{}", r.body);
}

/// An app that is there cannot become one, nor one that holds something already; and a deploy that
/// was stopped before the version was published goes on.
#[tokio::test]
async fn only_an_app_that_begins_is_encrypted_with_its_files() {
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let encrypts = |app: wasmkeep_server::apps::AppRef| {
        app.with_secrets_keys(keys.to_vec())
            .that_is_encrypted(Some(key.clone()))
    };
    let said =
        |refused: Result<(), wasmkeep_server::apps::DeployError>| refused.unwrap_err().to_string();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploys(&store, |app| app).await.unwrap();
    let why = said(deploys(&store, encrypts).await);
    assert!(why.contains("there already"), "{why}");
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    assert_eq!(app.current().await.unwrap(), None);

    // Once nothing of it is there, it can.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    let file = StorePath::from("state/default/shop/blobs/x/_front/main/0/a");
    store.put(&file, "x".into()).await.unwrap();
    let why = said(deploys(&store, encrypts).await);
    assert!(why.contains("holds something already"), "{why}");
    store.delete(&file).await.unwrap();

    // Without its keys: with the flags to give.
    let why = said(deploys(&store, |app| app.that_is_encrypted(None)).await);
    assert!(
        why.contains("--secrets-key FILE --key-is-backed-up COPY"),
        "{why}"
    );
    // The version cannot be published, and then it can.
    let version = StorePath::from("apps/default/shop/current");
    deploys(&store, encrypts).await.unwrap();
    assert_eq!(stands(&app).await, ENCRYPTED);
    store.delete(&version).await.unwrap();
    deploys(&store, encrypts).await.unwrap();
    assert_eq!(stands(&app).await, ENCRYPTED, "no other data key is drawn");
    // A later one needs no key.
    deploys(&store, |app| app.that_is_encrypted(None))
        .await
        .unwrap();
}

/// The first deploy dies between publishing its version and its last line. The next one ends it, if
/// it has the key and the version is still that one, and never if another was published first.
#[tokio::test]
async fn a_later_deploy_ends_what_the_first_one_left() {
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let encrypts = |app: wasmkeep_server::apps::AppRef| {
        app.with_secrets_keys(keys.to_vec())
            .that_is_encrypted(Some(key.clone()))
    };
    let line = StorePath::from("formats/default/shop/state-keys/current");
    let begun = " sealed files=sealed:";
    for other in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
        // What its line says before the last step.
        app.first(keys).await.unwrap();
        let unused = app.current().await.unwrap().unwrap();
        let sealed = wasmkeep_server::state_keys::Current {
            used: Use::Sealed,
            files: Some(wasmkeep_server::state_keys::OfFiles {
                used: wasmkeep_server::state_keys::FilesUse::Sealed,
                oldest: 0,
            }),
            ..unused
        };
        let store_ = whole(&store);
        let floors = ObjectStoreBucket::new(store_, format!("{PREFIX}/"));
        let release = release();
        floor::raise(&floors, &floor::relative_key("default", "shop"), release)
            .await
            .unwrap();
        app.advance(keys, unused, sealed).await.unwrap();
        let before = store.get(&line).await.unwrap().bytes().await.unwrap();
        deploys(&store, encrypts).await.unwrap();
        assert_eq!(stands(&app).await, ENCRYPTED);
        store.put(&line, before.into()).await.unwrap();
        if other {
            // As another first deploy would have left it.
            let noted = StorePath::from("formats/default/shop/state-keys/0000000000000000.first");
            store.put(&noted, "another\n".into()).await.unwrap();
        }
        deploys(&store, |app| app).await.unwrap();
        assert!(stands(&app).await.contains(begun), "nobody asked");
        deploys(&store, |app| app.that_is_encrypted(None))
            .await
            .unwrap();
        assert!(stands(&app).await.contains(begun), "no key to end it with");
        // Of an app that another first deploy came to, every file is looked at.
        let file = StorePath::from("state/default/shop/blobs/x/_front/main/0/a");
        if other {
            store.put(&file, "in the clear".into()).await.unwrap();
        }
        deploys(&store, encrypts).await.unwrap();
        assert_eq!(stands(&app).await == ENCRYPTED, !other);
        if other {
            assert!(stands(&app).await.contains(begun), "a file is in the clear");
            store.delete(&file).await.unwrap();
            deploys(&store, encrypts).await.unwrap();
            let line = stands(&app).await;
            assert!(line.contains(" sealed files=sealed-only:"), "{line}");
        }
    }
}

/// Somebody looks at the plan of a deploy that encrypts, and another deploy is done meanwhile, by a
/// `wasmkeep` of before, for nodes of before: nothing of that app changes.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_that_comes_too_late_to_encrypt_changes_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let [held, go] = [(); 2].map(|()| Arc::new(tokio::sync::Notify::new()));
    let slow: Arc<dyn ObjectStore> = Arc::new(HeldListing {
        store: Arc::clone(&store),
        at: "state/default/shop",
        held: Arc::clone(&held),
        go: Arc::clone(&go),
    });
    let late = tokio::spawn(async move {
        let key = SecretsKey::generate().unwrap();
        let given = |app: wasmkeep_server::apps::AppRef| {
            app.with_secrets_keys(vec![key.clone()])
                .that_is_encrypted(Some(key))
        };
        deploys(&slow, given).await
    });
    // The look before the plan is shown.
    held.notified().await;
    deploy(&store).await.unwrap();
    let formats = async || {
        let folder = StorePath::from("formats");
        let listed: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
        let mut all = Vec::new();
        for one in listed {
            let body = store.get(&one.location).await.unwrap().bytes().await;
            all.push((one.location, body.unwrap()));
        }
        all
    };
    let before = formats().await;
    for _ in 0..9 {
        go.notify_one();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ended = late.await.unwrap();
    assert!(
        matches!(ended, Err(wasmkeep_server::apps::DeployError::Conflict)),
        "{ended:?}"
    );
    assert_eq!(formats().await, before);
}

/// An app whose state was encrypted is deleted, and begins again with its files encrypted too. Its
/// new data key has one line, which says so: no authentic line of that key says less.
#[tokio::test]
async fn the_new_life_of_an_encrypted_app_begins_with_its_files() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let encrypts = |app: wasmkeep_server::apps::AppRef| {
        app.with_secrets_keys(keys.to_vec())
            .that_is_encrypted(Some(key.clone()))
    };
    deploy(&store).await.unwrap();
    let app = encrypts_state(&store, keys, Use::Sealed).await;
    delete(&store).await.unwrap();
    let release = release();
    let again = encrypts(shop(&store).that_seals_files().as_version(release));
    assert!(recreate_when_quiet(&again, Duration::from_millis(500)).await);
    let [begun, ends] = ["sealed files=sealed", "sealed-only files=sealed-only"]
        .map(|used| format!("{0:016x} {0:016x} {used}:{0:016x}", 1));
    assert_eq!(stands(&app).await, begun);
    deploys(&store, encrypts).await.unwrap();
    assert_eq!(stands(&app).await, ends);
}

/// Another deploy, which encrypts nothing, publishes its version first: the one that encrypts is
/// refused, and what the nodes of the other wrote in the clear is still read.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_deploy_in_the_clear_at_the_same_time_loses_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    // Held at each look at what the app holds, after it read that there is no version.
    let [held, go] = [(); 2].map(|()| Arc::new(tokio::sync::Notify::new()));
    let encrypts = |store: &Arc<dyn ObjectStore>| {
        let slow: Arc<dyn ObjectStore> = Arc::new(HeldListing {
            store: Arc::clone(store),
            at: "state/default/shop",
            held: Arc::clone(&held),
            go: Arc::clone(&go),
        });
        let key = key.clone();
        tokio::spawn(async move {
            let given = |app: wasmkeep_server::apps::AppRef| {
                app.with_secrets_keys(vec![key.clone()])
                    .that_is_encrypted(Some(key))
            };
            deploys(&slow, given).await
        })
    };
    // The one that comes right before the data key: as many as another such deploy has.
    let line = StorePath::from("formats/default/shop/state-keys/current");
    let another: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut looks = 0;
    let mut deploy = encrypts(&another);
    loop {
        tokio::select! {
            ended = &mut deploy => break ended.unwrap().unwrap(),
            () = held.notified() => {
                looks += usize::from(another.head(&line).await.is_err());
                go.notify_one();
            }
        }
    }
    let encrypts = encrypts(&store);
    for _ in 1..looks {
        held.notified().await;
        go.notify_one();
    }
    held.notified().await;
    deploys(&store, |app| app).await.unwrap();
    let data = tempfile::tempdir().unwrap();
    let (node, _follows) = app_node_adjusted("a", data.path(), &store, of_the_release(keys))
        .await
        .unwrap();
    settle().await;
    let post = async || send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
    let r = post().await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    go.notify_one();
    let ended = encrypts.await.unwrap();
    assert!(
        matches!(ended, Err(wasmkeep_server::apps::DeployError::Conflict)),
        "{ended:?}"
    );
    assert!(stands(&app).await.contains(" sealed files=sealed:"));
    eventually("it encrypts from now on", async || {
        said(&store, "a")
            .await
            .is_some_and(|said| said.seals == Some(0))
    })
    .await;
    let r = post().await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}

/// From end to end: an app is deployed encrypted, a guest writes files, small and in parts, and
/// another node reads them, whole, in part and by a link. In the bucket nothing of it can be read.
#[tokio::test(flavor = "multi_thread")]
async fn files_of_an_encrypted_app_are_written_by_one_node_and_read_by_another() {
    Box::pin(files_end_to_end(Arc::new(InMemory::new()))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_files_of_an_encrypted_app_are_written_by_one_node_and_read_by_another() {
    Box::pin(super::s3::run("encrypted-files", files_end_to_end)).await;
}

async fn files_end_to_end(store: Arc<dyn ObjectStore>) {
    const MARK: &str = "the-patients-name";
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    deploys(&store, |app| {
        app.with_secrets_keys(keys.to_vec())
            .that_is_encrypted(Some(key.clone()))
    })
    .await
    .unwrap();
    let small = MARK.repeat(3);
    // Past what goes in one request; the guest writes `i % 251`.
    let large: usize = 17 << 20;
    let sum = |from: usize, len: usize| (from..from + len).map(|i| i % 251).sum::<usize>();
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let (a, follows) = app_node_adjusted("a", dirs[0].path(), &store, of_the_release(keys))
        .await
        .unwrap();
    settle().await;
    let call = super::blobs::call;
    let r = call(
        a.addr,
        "PUT",
        "/actor/blob/x/b/small?type=text/plain",
        "",
        small.as_bytes(),
    );
    let r = r.await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.ends_with(&format!(" {} text/plain", small.len())),
        "{}",
        r.body
    );
    let path = format!("/actor/blob/x/stream/large?n={large}&chunk=65536");
    let r = call(a.addr, "POST", &path, "", b"").await;
    assert_eq!((r.status, r.body), (200, format!("ok {large}")));
    follows.abort();
    drop(a);
    after_stopped(dirs[0].path()).await;

    let files: Vec<_> = all_state(&store).await;
    let files: Vec<_> = files
        .into_iter()
        .filter(|(at, _)| at.as_ref().contains("/blobs/"))
        .collect();
    assert_eq!(
        files.len(),
        2,
        "{:?}",
        files.iter().map(|f| &f.0).collect::<Vec<_>>()
    );
    for (at, body) in &files {
        assert!(body.starts_with(b"WKSEAL\0\x02"), "{at}");
        assert!(
            !body.windows(MARK.len()).any(|part| part == MARK.as_bytes()),
            "{at}"
        );
    }

    // The data key is changed for good: a file stays under the one that it was sealed with.
    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    let before = app.read(keys, 0).await.unwrap();
    let after = app.rotate(keys, 0).await.unwrap();
    // As the nodes do it with state, and with no file.
    seal_history(&whole(&store), &root("shop"), &[before], &after).await;
    let line = app.current().await.unwrap().unwrap();
    let finished = wasmkeep_server::state_keys::Current { oldest: 1, ..line };
    app.advance(keys, line, finished).await.unwrap();

    let (b, _follows) = app_node_adjusted("b", dirs[1].path(), &store, of_the_release(keys))
        .await
        .unwrap();
    settle().await;
    // On a slow bucket b may say first that it cannot run the actor yet.
    let began = std::time::Instant::now();
    let r = loop {
        let r = call(b.addr, "GET", "/actor/blob/x/b/small", "", b"").await;
        if r.status != 503 || began.elapsed() > Duration::from_secs(30) {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!((r.status, &r.body), (200, &small));
    let whole = (String::new(), 0, large);
    for (query, from, len) in [whole, ("?start=65500&len=100".into(), 65_500, 100)] {
        let path = format!("/actor/blob/x/stream/large{query}");
        let r = call(b.addr, "GET", &path, "", b"").await;
        let read = format!("size={large} read={len} sum={}", sum(from, len));
        assert_eq!((r.status, r.body), (200, read));
    }
    let r = call(b.addr, "GET", "/actor/blob/x/list", "", b"").await;
    let listed = format!("small {} text/plain", small.len());
    assert!(
        r.body.contains(&listed) && r.body.contains(&format!("large {large} ")),
        "{}",
        r.body
    );
    let link = call(b.addr, "GET", "/actor/blob/x/link/small", "", b"").await;
    let path = link.body.trim().strip_prefix(&format!("http://{}", b.addr));
    let r = call(b.addr, "GET", path.expect("a link to the node"), "", b"").await;
    assert_eq!((r.status, &r.body), (200, &small));
}

/// Files that an app had before are encrypted by its nodes while it is served: each step waits for
/// the one before, the first can be taken back, and at the end a file in the clear is none.
#[tokio::test(flavor = "multi_thread")]
async fn the_files_of_an_app_that_is_there_are_encrypted_step_by_step() {
    Box::pin(old_files_end_to_end(Arc::new(InMemory::new()))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_the_files_of_an_app_that_is_there_are_encrypted_step_by_step() {
    Box::pin(super::s3::run("old-files", old_files_end_to_end)).await;
}

async fn old_files_end_to_end(store: Arc<dyn ObjectStore>) {
    use wasmkeep_server::state_keys::OperateError;
    let _often =
        wasmkeep_server::apps::change_marker_fallback("default/shop", Duration::from_millis(300));
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    deploys(&store, |app| app).await.unwrap();
    let recorded = wasmkeep_cluster::app_format::key("", "default", "shop");
    wasmkeep_server::apps::enable_recorded_head(&store, &recorded)
        .await
        .unwrap();
    let hour = Duration::from_secs(2);
    let node = |keys: &[SecretsKey]| {
        let adjust = of_the_release(keys);
        move |cluster: &mut ClusterConfig| {
            adjust(cluster);
            cluster.sealing.files_quiet = hour;
            cluster.sealing.late = Duration::from_millis(300);
            cluster.sealing.reseal_every = Duration::from_millis(500);
        }
    };
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let (a, _follows_a) = app_node_adjusted("a", dirs[0].path(), &store, node(keys))
        .await
        .unwrap();
    let (b, _follows_b) = app_node_adjusted("b", dirs[1].path(), &store, node(keys))
        .await
        .unwrap();
    settle().await;
    let call = super::blobs::call;
    let write = async |at: std::net::SocketAddr, name: &str, body: &[u8]| {
        let path = format!("/actor/blob/{name}/b/file?type=text/plain");
        let r = call(at, "PUT", &path, "", body).await;
        assert_eq!(r.status, 200, "{}", r.body);
    };
    write(a.addr, "x", b"from before").await;
    write(b.addr, "y", b"of another").await;
    let files = async || {
        let all = all_state(&store).await;
        let files = all
            .into_iter()
            .filter(|(at, _)| at.as_ref().contains("/blobs/"));
        files.collect::<Vec<_>>()
    };
    let sealed = async || {
        let files = files().await;
        files
            .iter()
            .filter(|(_, body)| body.starts_with(b"WKSEAL\0\x02"))
            .count()
    };

    let app = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    // The app's floor is this build's version, also once that is a later one.
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let operator_after = |hour| {
        Operator::new(whole(&store), PREFIX, "default", "shop")
            .with_built(this.max(wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE))
            .beside_this_version()
            .with_pace(
                super::node_lease(),
                Duration::from_millis(300),
                Duration::from_millis(50),
            )
            .with_files_quiet(hour)
    };
    let operator = operator_after(hour);
    // It ends as soon as the nodes have said so: 30 s were not enough on a slow machine.
    let wait = |secs| Wait {
        most: Duration::from_secs(secs),
        say: &|_| {},
    };
    // An app whose state is in the clear has no key for a file.
    let none = operator.links(keys, wait(120)).await;
    assert!(matches!(none, Err(OperateError::NotSealed)), "{none:?}");
    operator.seal(keys, &key, wait(120)).await.unwrap();
    let first = operator.seal_files(keys, &key, wait(120)).await;
    assert!(
        matches!(first, Err(OperateError::FilesLinksFirst)),
        "{first:?}"
    );

    let links = operator.links(keys, wait(120)).await.unwrap();
    assert!(!links.already && links.waiting.is_empty() && links.current.turn.since.is_some());
    let shown = links.current.shown();
    assert!(shown.contains(" files=links:") && stands(&app).await == shown);
    assert!(operator.give_links_up(keys).await.unwrap());
    assert!(!operator.give_links_up(keys).await.unwrap());
    assert!(!stands(&app).await.contains("files="));

    operator.links(keys, wait(120)).await.unwrap();
    // Of a whole hour: the short one may be over by now on a slow machine.
    let patient = operator_after(Duration::from_secs(3_600));
    let early = patient.seal_files(keys, &key, wait(0)).await;
    assert!(
        matches!(early, Err(OperateError::FilesTooEarly(_))),
        "{early:?}"
    );
    write(a.addr, "z", b"in between").await;
    assert_eq!((files().await.len(), sealed().await), (3, 0));

    let began = operator.seal_files(keys, &key, wait(120)).await.unwrap();
    assert!(!began.already && began.waiting.is_empty(), "{began:?}");
    assert!(operator.give_links_up(keys).await.is_err());
    write(b.addr, "new", b"encrypted at once").await;
    assert!(sealed().await >= 1);
    eventually("every file is encrypted", async || sealed().await == 4).await;

    // A deploy that asks for it ends only what a first deploy began.
    let encrypts = |app: wasmkeep_server::apps::AppRef| {
        app.with_secrets_keys(keys.to_vec())
            .that_is_encrypted(Some(key.clone()))
    };
    deploys(&store, encrypts).await.unwrap();
    assert!(stands(&app).await.contains(" files=sealed:"));

    let ended = operator.finish_files(keys, &[], wait(120)).await.unwrap();
    assert!(!ended.already);
    assert!(stands(&app).await.contains(" files=sealed-only:"));
    eventually("both nodes know", async || {
        let mut all = true;
        for id in ["a", "b"] {
            let said = said(&store, id).await.and_then(|said| said.seen?.files);
            all &= said.is_some_and(|said| said.starts_with("sealed-only"));
        }
        all
    })
    .await;
    for (name, body) in [
        ("x", "from before"),
        ("y", "of another"),
        ("z", "in between"),
        ("new", "encrypted at once"),
    ] {
        for at in [a.addr, b.addr] {
            let r = call(at, "GET", &format!("/actor/blob/{name}/b/file"), "", b"").await;
            assert_eq!((r.status, r.body.as_str()), (200, body), "{name}");
        }
    }
    // Somebody puts one of before back.
    let (at, _) = &files().await[0];
    store.put(at, "from before".into()).await.unwrap();
    let again = operator.finish_files(keys, &[], wait(0)).await.unwrap();
    assert!(again.already);
    let mut refused = 0;
    for name in ["x", "y", "z", "new"] {
        let r = call(
            a.addr,
            "GET",
            &format!("/actor/blob/{name}/b/file"),
            "",
            b"",
        )
        .await;
        refused += usize::from(r.status != 200);
    }
    assert_eq!(refused, 1);
}
