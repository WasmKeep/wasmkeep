//! The layout before 0.4.0 (ADR 0022), against real nodes: a tenant or a data
//! directory still in it is refused, and left as it is. What `cluster migrate`
//! of 0.8.x left beside a migrated tenant's state is no state: it is made here
//! by hand, as that command left it, a tombstone over each bare ownership
//! record, the old copies, the tenant's commit.

use super::*;
use wasmkeep_cluster::legacy_layout::COMMIT_PREFIX;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::store::Store;

/// A tenant with old keys and no commit was never served by a version that
/// this one takes over from: no node of it starts, no deploy into it is taken,
/// and nothing is written. With the commit the same keys are leftovers, for an
/// app that is new there too.
#[tokio::test(flavor = "multi_thread")]
async fn an_unmigrated_tenant_is_refused_and_a_migrated_ones_leftovers_are_not() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let b = ObjectStoreBucket::new(Arc::clone(&store), "");
    for (key, body) in [
        ("actors/default/t/x/snapshot/1-1.ltx", &b"old"[..]),
        ("leases/default/t/x", b"wasmkeep-lease 1\na\n1\n0\n"),
        (
            "owners/default/t/x",
            b"wasmkeep-owner moved\nstate/default/default/owners/t/x\n",
        ),
    ] {
        b.put(key, body.to_vec()).await.unwrap();
    }
    let before = bucket_keys(&store).await;
    let deploy = async || {
        AppRef::new(Arc::clone(&store), "", "default", "shop")
            .deploy(
                &deploy_runtime(),
                vec![("c".into(), counter_wasm().to_vec())],
            )
            .await
    };
    let says = |why: &str| {
        assert!(
            why.contains("layout from before 0.4.0 (actors/default/)")
                && why.contains("Start it once on 0.19"),
            "{why}"
        );
    };
    says(&deploy().await.unwrap_err().to_string());
    let data = tempfile::tempdir().unwrap();
    let start = async |data: &Path| {
        node_with(
            "a",
            data,
            &store,
            Duration::from_secs(60),
            "t",
            test_actor_wasm(),
        )
        .await
    };
    let a = start(data.path()).await;
    says(&a.service.node_id_checked().await.unwrap_err());
    stop_listening(a).await;
    let written: Vec<_> = bucket_keys(&store)
        .await
        .into_iter()
        .filter(|k| !before.contains(k) && !k.starts_with("cluster/"))
        .collect();
    assert!(written.is_empty(), "{written:?}");

    b.put(
        &format!("{COMMIT_PREFIX}default"),
        b"wasmkeep-migrated 1\n".to_vec(),
    )
    .await
    .unwrap();
    deploy().await.unwrap();
    let data = tempfile::tempdir().unwrap();
    let a = start(data.path()).await;
    a.service.node_id_checked().await.unwrap();
    // A new actor: the old copy is nobody's.
    let r = send_runnable(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    for key in before {
        assert!(
            wasmkeep_cluster::lease::Bucket::get(&b, &key)
                .await
                .unwrap()
                .is_some(),
            "{key} stays"
        );
    }
}

/// Databases of the layout before 0.4.0 may be the only copy: no start passes
/// them by, with a cluster or without, and they stay where they are.
#[tokio::test(flavor = "multi_thread")]
async fn a_data_directory_of_before_0_4_refuses_every_start() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let old = data.path().join("actors/default/t");
    std::fs::create_dir_all(&old).unwrap();
    std::fs::write(old.join("kept.db"), b"db").unwrap();
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let component = runtime.compile(test_actor_wasm()).unwrap();
    let alone = ActorService::new(
        runtime,
        ActorConfig::new(data.path()),
        vec![("t".into(), component, test_actor_wasm().to_vec())],
    );
    let alone = alone.map(drop).unwrap_err().to_string();
    let joins = super::data_home::joins(data.path(), &store).unwrap_err();
    for why in [alone, joins] {
        assert!(
            why.contains(data.path().join("actors/default").to_str().unwrap())
                && why.contains("start once on 0.19"),
            "{why}"
        );
    }
    assert_eq!(std::fs::read(old.join("kept.db")).unwrap(), b"db");
    assert!(!data.path().join("state/default/default/actors").exists());
}
