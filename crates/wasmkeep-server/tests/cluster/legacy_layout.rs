//! What this version keeps of the layout before 0.4.0 (ADR 0022), against
//! real nodes: the refusal alone. `cluster migrate` was removed in 0.9.0
//! (a cluster older than 0.4.0 upgrades through 0.8.x first), and from
//! 0.15 no reader decodes the tombstones it left, so a bucket migrated by
//! 0.8.x is made here by hand, as that command left it: the state under
//! the app's root, a tombstone over each bare ownership record, the
//! tenant's commit. A tenant still in the old layout, or a migration a
//! 0.8.x binary holds, is refused, naming the releases to pass through.

use super::*;
use wasmkeep_cluster::legacy_layout::{COMMIT_PREFIX, LOCK_KEY, StartRefusal, start_check};

/// The first line of a tombstone a 0.8.x migration wrote over a bare
/// ownership record. No reader of this version decodes it.
const TOMBSTONE_HEADER: &str = "wasmkeep-owner moved";
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::store::Store;

fn keys(store: &Arc<dyn ObjectStore>) -> ObjectStoreBucket {
    ObjectStoreBucket::new(Arc::clone(store), "")
}

/// A node's local databases moved back to `<data>/actors/<tenant>`, as a
/// node before 0.4.0 kept them.
fn local_to_bare(data: &Path) {
    let new = data.join("state/default/default/actors");
    if new.exists() {
        std::fs::create_dir_all(data.join("actors")).unwrap();
        std::fs::rename(new, data.join("actors/default")).unwrap();
        std::fs::remove_dir_all(data.join("state")).unwrap();
    }
}

/// A bucket a 0.8.x `cluster migrate` committed, before `--remove-old`
/// (old history and lease markers beside their copies, a tombstone over
/// each old record, one `unowned`): a tombstone is never read as a
/// record, the commit lets the tenant start over all of it, and a node of
/// this version serves every actor from its root (its old local databases
/// go aside). Bare keys without the commit refuse the tenant, naming 0.8.1
/// and each release to pass through up to 0.14, and refuse a deploy too.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_migrated_by_0_8_is_served_and_an_unmigrated_one_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let names = ["x", "Room 1 é"];
    {
        let a = node_with(
            "a",
            data.path(),
            &store,
            Duration::from_secs(60),
            "t",
            test_actor_wasm(),
        )
        .await;
        settle().await;
        for name in names {
            let path = format!("/actor/t/{}/durable", url_encode(name));
            for want in ["1", "2"] {
                let r = send_runnable(a.addr, "POST", &path, "").await;
                assert_eq!((r.status, r.body.trim()), (200, want), "{name}");
            }
        }
        // Every write uploaded before the node goes.
        tokio::time::sleep(Duration::from_millis(500)).await;
        a.service.shutdown(Duration::from_secs(5)).await;
        stop_listening(a).await;
    }
    local_to_bare(data.path());
    let b = keys(&store);
    assert!(!start_check(&b, "default").await.unwrap());

    // As the migration left it: a tombstone over each bare record.
    let rooted = "state/default/default/owners/";
    let records = b.list(&format!("{rooted}t/")).await.unwrap();
    assert_eq!(records.len(), names.len());
    for meta in &records {
        let bare = meta.key.replacen(rooted, "owners/default/", 1);
        let body = format!("{TOMBSTONE_HEADER}\n{}\n", meta.key).into_bytes();
        let (read, _) = wasmkeep_cluster::lease::Bucket::get(&b, &meta.key)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            wasmkeep_cluster::node_lease::OwnerObject::decode(&read),
            Some(wasmkeep_cluster::node_lease::OwnerObject::Record(_))
        ));
        // Not a record, nor anything else: no reader lists bare keys.
        assert_eq!(
            wasmkeep_cluster::node_lease::OwnerObject::decode(&body),
            None
        );
        b.put(&bare, body).await.unwrap();
    }
    // An `unowned` tombstone, where an actor had history and no record.
    let ghost = format!("{rooted}t/ghost");
    let body = format!("{TOMBSTONE_HEADER}\n{ghost}\nnone\n").into_bytes();
    assert_eq!(
        wasmkeep_cluster::node_lease::OwnerObject::decode(&body),
        None
    );
    b.put("owners/default/t/ghost", body).await.unwrap();
    // A bucket before `--remove-old`: the old history and lease markers
    // are still there, beside their copies under the root. The history is
    // what a wrote. The per-actor leases are written by hand, as a node
    // before 0.4.0 left them (expired): a of this version, its app born at
    // an upgrade floor of 0.10 or later, writes no per-actor lease marker
    // (ADR 0045, section 2).
    let mut copies = 0;
    let root = "state/default/default/actors/";
    for meta in b.list(root).await.unwrap() {
        let to = meta.key.replacen(root, "actors/default/", 1);
        b.copy(&meta.key, &to).await.unwrap();
        copies += 1;
    }
    assert!(copies > names.len(), "{copies}");
    for meta in &records {
        let actor = meta.key.strip_prefix(rooted).unwrap();
        let old = b"wasmkeep-lease 1\na\n1\n0\n".to_vec();
        b.put(&format!("leases/default/{actor}"), old.clone())
            .await
            .unwrap();
        b.put(&format!("state/default/default/leases/{actor}"), old)
            .await
            .unwrap();
    }
    // Before the commit: refused, naming the version that migrates.
    match start_check(&b, "default").await {
        Err(e @ StartRefusal::Unmigrated(..)) => {
            let StartRefusal::Unmigrated(tenant, found) = &e else {
                unreachable!()
            };
            assert_eq!(tenant, "default");
            assert!(found.starts_with("actors/default/"), "{found}");
            let why = e.to_string();
            assert!(
                why.contains("0.8.1") && why.contains("0.14") && why.contains("one minor"),
                "{why}"
            );
        }
        other => panic!("{other:?}"),
    }
    let e = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .deploy(
            &deploy_runtime(),
            vec![("c".into(), counter_wasm().to_vec())],
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("0.8.1") && e.contains("cluster migrate") && e.contains("0.14"),
        "{e}"
    );

    b.put(
        &format!("{COMMIT_PREFIX}default"),
        b"wasmkeep-migrated 1\n".to_vec(),
    )
    .await
    .unwrap();
    assert!(start_check(&b, "default").await.unwrap());
    // As `serve` sets it from its start check: the tenant was migrated.
    let c = node_configured(
        "c",
        data.path(),
        &store,
        Duration::from_secs(60),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().migrated = true,
    )
    .await;
    settle().await;
    assert!(data.path().join("actors.pre-0.4/default/t").is_dir());
    for name in names {
        let path = format!("/actor/t/{}/durable", url_encode(name));
        let r = send_runnable(c.addr, "GET", &path, "").await;
        assert_eq!((r.status, r.body.trim()), (200, "2"), "{name}");
        let r = send_runnable(c.addr, "POST", &path, "").await;
        assert_eq!((r.status, r.body.trim()), (200, "3"), "{name}");
    }
    // The tombstones and the old copies stay: nothing here removes them.
    assert_eq!(
        b.list("owners/default/t/").await.unwrap().len(),
        names.len() + 1
    );
    assert!(!b.list("actors/default/t/").await.unwrap().is_empty());
    assert!(!b.list("leases/default/t/").await.unwrap().is_empty());
    drop(c);
}

#[tokio::test(flavor = "multi_thread")]
async fn deploys_and_starts_are_refused_while_a_migration_holds_the_prefix() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let b = keys(&store);
    Store::put(&b, LOCK_KEY, b"wasmkeep-migration 1\nmode apply\n".to_vec())
        .await
        .unwrap();
    assert_eq!(
        start_check(&b, "default").await,
        Err(StartRefusal::InProgress)
    );
    let e = AppRef::new(Arc::clone(&store), "", "acme", "shop")
        .deploy(
            &deploy_runtime(),
            vec![("c".into(), counter_wasm().to_vec())],
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("in progress"), "{e}");
    assert!(
        !bucket_keys(&store)
            .await
            .iter()
            .any(|k| k.starts_with("apps/")),
        "the refused deploy wrote"
    );
}

/// A node joining a bucket with no state of its tenant, with databases of
/// the layout before 0.4.0 from a single-node run: they are the only copy, so
/// the start is refused and they stay where they are; without a cluster they
/// move into the app's root, and are served.
#[tokio::test(flavor = "multi_thread")]
async fn single_node_data_of_before_0_4_does_not_join_a_cluster() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    {
        // Written alone, then laid out as a node before 0.4.0 kept it.
        let alone = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
        let component = runtime.compile(test_actor_wasm()).unwrap();
        let service = ActorService::new(
            runtime,
            ActorConfig::new(alone.path()),
            vec![("t".into(), component, test_actor_wasm().to_vec())],
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        spawn_serve(listener, None, service.clone(), async {
            let _ = stopped.await;
        });
        for want in ["1", "2"] {
            let r = send(addr, "POST", "/actor/t/kept/durable", "").await;
            assert_eq!((r.status, r.body.trim()), (200, want));
        }
        service.shutdown(Duration::from_secs(5)).await;
        drop((stop, service));
        local_to_bare(alone.path());
        std::fs::rename(alone.path().join("actors"), data.path().join("actors")).unwrap();
    }
    let b = keys(&store);
    assert!(!start_check(&b, "default").await.unwrap());
    let why = super::data_home::joins(data.path(), &store).unwrap_err();
    let old = data.path().join("actors/default");
    assert!(why.contains(old.to_str().unwrap()), "{why}");
    assert!(old.join("t").is_dir());
    assert!(!data.path().join("state").exists());
    let alone = super::data_home::node_of(data.path(), &store, true).await;
    assert!(data.path().join(test_dir("t")).is_dir());
    let r = send_runnable(alone.addr, "GET", "/actor/t/kept/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}
