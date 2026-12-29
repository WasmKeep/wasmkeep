//! Gated production startup: selected snapshots, cached platform bytes and
//! service-owned capability publication. No production activation override.
use super::*;
use crate::apps::{AppRef, DeployedVersion};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use sha2::{Digest, Sha256};
use wasmkeep_cluster::{lease::LeaseConfig, membership::NodeInfo};
use wasmkeep_runtime::ComponentCache;

async fn empty_deployment(store: Arc<dyn ObjectStore>) -> DeployedVersion {
    let target = guests::build_guest("tests/guests/job-target", "job_target");
    let manifest = format!(
        "wasmkeep-manifest 2\nclass worker {:x}\naccess worker internal\n",
        Sha256::digest(&target)
    );
    let key = |tail: &str| Path::from(format!("apps/default/default/{tail}"));
    store
        .put(&key("one/worker.wasm"), target.into())
        .await
        .unwrap();
    store
        .put(&key("one/manifest"), manifest.into())
        .await
        .unwrap();
    store
        .put(&key("current"), "one 7 3\n".into())
        .await
        .unwrap();
    let app = AppRef::new(store.clone(), "", "default", "default");
    let selected = app.current().await.unwrap().unwrap();
    // This selected version has no jobs. A newer pointer must not change its
    // sequence or send the loader to an unrelated directory.
    store
        .put(&key("current"), "later 8 3\n".into())
        .await
        .unwrap();
    app.deployed_version(selected).await.unwrap()
}

fn cached_config(dir: &std::path::Path, runtime: &Runtime) -> ActorConfig {
    let mut config = ActorConfig::new(dir);
    config.no_alarms = true;
    config.component_cache = Some(ComponentCache::new(runtime.clone(), dir.join("cache")).unwrap());
    config
}

fn classes(runtime: &Runtime, loaded: &DeployedVersion) -> Vec<(String, Component, Vec<u8>)> {
    loaded
        .version
        .classes
        .iter()
        .map(|(name, bytes)| (name.clone(), guests::compile(runtime, bytes), bytes.clone()))
        .collect()
}

#[tokio::test]
async fn startup_empty_version_installs_before_the_first_job_and_keeps_the_private_class() {
    let loaded = empty_deployment(Arc::new(object_store::memory::InMemory::new())).await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let mut config = cached_config(dir.path(), &runtime);
    config.deploy_seq = 999;
    let cache_path = config
        .component_cache
        .as_ref()
        .unwrap()
        .path_for(super::super::scheduler::component_bytes());
    let svc = ActorService::new_deployed(
        runtime.clone(),
        config,
        classes(&runtime, &loaded),
        loaded.startup_snapshot(),
    )
    .await
    .unwrap();
    assert_eq!(svc.deploy_seq(), 7);
    assert!(svc.inner.job_version().unwrap().manifest.jobs.is_empty());
    assert!(svc.class_names().iter().any(|name| name == CLASS));
    assert!(cache_path.is_file());
    let ready = super::super::scheduler::jobs_source(Arc::downgrade(&svc.inner));
    assert!(ready(), "an empty version still prepares the controller");

    follow(
        &svc,
        version(8, BTreeMap::from([("digest".into(), job("/ok"))])),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !svc
            .inner
            .mailboxes
            .addresses()
            .iter()
            .any(|a| a.class() == CLASS)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("first job must bootstrap without an operator request");
    assert_eq!(
        ask(&svc, "digest", "pause", b"").await["job"]["paused"],
        true
    );
    follow(&svc, version(9, BTreeMap::new()));
    assert!(svc.class_names().iter().any(|name| name == CLASS));
    assert!(
        svc.inner
            .mailboxes
            .addresses()
            .iter()
            .any(|a| a.class() == CLASS)
    );
    assert!(ready(), "last-job removal does not uninstall the protocol");
    svc.shutdown(Duration::from_secs(3)).await;
    assert!(!ready());
    drop(svc);
    assert!(
        !ready(),
        "membership's weak source must not keep a service alive"
    );
}

#[tokio::test]
async fn versioned_startup_installs_jobs_but_unversioned_service_does_not() {
    let loaded = empty_deployment(Arc::new(object_store::memory::InMemory::new())).await;
    let runtime = crate::test_runtime();
    let dir = tempfile::tempdir().unwrap();
    let mut config = cached_config(dir.path(), &runtime);
    let cache_path = config
        .component_cache
        .as_ref()
        .unwrap()
        .path_for(super::super::scheduler::component_bytes());
    config.deploy_seq = 999;
    let svc =
        ActorService::new_deployed(runtime.clone(), config, vec![], loaded.startup_snapshot())
            .await
            .unwrap();
    assert_eq!(svc.deploy_seq(), 7);
    assert!(svc.inner.scheduler.is_some());
    assert!(svc.inner.scheduler_reconcile.is_some());
    assert!(cache_path.is_file());
    assert!(super::super::scheduler::jobs_source(Arc::downgrade(
        &svc.inner
    ))());
    svc.shutdown(Duration::from_secs(3)).await;
    let unversioned = tempfile::tempdir().unwrap();
    let config = cached_config(unversioned.path(), &runtime);
    let cache_path = config
        .component_cache
        .as_ref()
        .unwrap()
        .path_for(super::super::scheduler::component_bytes());
    let svc = ActorService::new(runtime.clone(), config, vec![]).unwrap();
    assert!(svc.inner.scheduler.is_none());
    assert!(svc.inner.scheduler_reconcile.is_none());
    assert!(!cache_path.exists());
    assert!(!super::super::scheduler::jobs_source(Arc::downgrade(
        &svc.inner
    ))());
    svc.shutdown(Duration::from_secs(3)).await;
}

fn node(store: Arc<dyn ObjectStore>, name: &str) -> ClusterConfig {
    let mut node = ClusterConfig::over_one_client(name, "http://127.0.0.1:1", store);
    node.heartbeat = Duration::from_millis(100);
    node.lease = LeaseConfig::new(3_000, 500, 500, 100).unwrap();
    node
}

async fn heartbeat(store: &dyn ObjectStore, key: &str) -> NodeInfo {
    let body = store
        .get(&Path::from(key))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    NodeInfo::decode(&body).unwrap()
}

#[tokio::test]
async fn startup_job_capability_reaches_real_leases_only_for_a_prepared_service() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let loaded = empty_deployment(store.clone()).await;
    let runtime = crate::test_runtime();
    let dir = tempfile::tempdir().unwrap();
    let mut config = cached_config(dir.path(), &runtime);
    config.cluster = Some(node(store.clone(), "ready"));
    let svc =
        ActorService::new_deployed(runtime.clone(), config, vec![], loaded.startup_snapshot())
            .await
            .unwrap();
    svc.node_id_checked().await.unwrap();
    let key = svc.inner.cluster.as_ref().unwrap().node_key();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !heartbeat(&*store, &key).await.can_run_jobs {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a prepared service must publish jobs on a lease renewal");
    svc.begin_shutdown();
    assert!(!super::super::scheduler::jobs_source(Arc::downgrade(
        &svc.inner
    ))());
    svc.shutdown(Duration::from_secs(3)).await;
    assert!(
        !heartbeat(&*store, &key).await.can_run_jobs,
        "the released lease must withdraw jobs"
    );

    let other = tempfile::tempdir().unwrap();
    let mut config = cached_config(other.path(), &runtime);
    config.cluster = Some(node(store.clone(), "plain"));
    let svc = ActorService::new(runtime, config, vec![]).unwrap();
    svc.node_id_checked().await.unwrap();
    let key = svc.inner.cluster.as_ref().unwrap().node_key();
    assert!(!heartbeat(&*store, &key).await.can_run_jobs);
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test]
async fn startup_scheduler_preparation_failure_writes_no_node_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let loaded = empty_deployment(store.clone()).await;
    let before: Vec<_> = store.list(None).try_collect().await.unwrap();
    let runtime = crate::test_runtime();
    let dir = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(dir.path());
    config.cluster = Some(node(store.clone(), "missing-cache"));
    let mut selected = loaded.startup_snapshot();
    selected.manifest =
        Arc::new(version(7, BTreeMap::from([("digest".into(), job("/ok"))])).manifest);
    let result = ActorService::new_deployed(runtime.clone(), config, vec![], selected).await;
    assert!(matches!(result, Err(Error::Config(ref why)) if why.contains("component cache")));
    let mut config = cached_config(dir.path(), &runtime);
    config.cluster = Some(node(store.clone(), "bad-class"));
    let mut bad_classes = classes(&runtime, &loaded);
    bad_classes[0].0 = "_invalid".into();
    let result =
        ActorService::new_deployed(runtime, config, bad_classes, loaded.startup_snapshot()).await;
    assert!(matches!(result, Err(Error::InvalidClass(_, _))));
    let after: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(
        before, after,
        "new fallible preparation must finish before Cluster starts"
    );
}

#[tokio::test]
async fn empty_version_survives_scheduler_preparation_failure_without_advertising_jobs() {
    let loaded = empty_deployment(Arc::new(object_store::memory::InMemory::new())).await;
    let runtime = crate::test_runtime();
    let (logs, _guard) = admission_tests::capture_logs();
    // Malformed Wasm fails compilation. An empty component compiles
    // but does not export the required actor world.
    for bytes in [b"invalid".as_slice(), b"\0asm\x0d\0\x01\0"] {
        let dir = tempfile::tempdir().unwrap();
        let svc = ActorService::from_deployed(
            runtime.clone(),
            cached_config(dir.path(), &runtime),
            classes(&runtime, &loaded),
            loaded.startup_snapshot(),
            Some(bytes),
        )
        .await
        .unwrap();
        assert_eq!(svc.deploy_seq(), 7);
        assert!(svc.class_names().iter().any(|n| n == "worker"));
        assert!(!svc.class_names().iter().any(|n| n == CLASS));
        let advertises = super::super::scheduler::jobs_source(Arc::downgrade(&svc.inner));
        assert!(!advertises());
        assert!(
            deploy(
                &svc,
                &version(8, BTreeMap::from([("digest".into(), job("/ok"))])),
                "worker"
            )
            .is_err()
        );
        assert_eq!(svc.deploy_seq(), 7);
        svc.shutdown(Duration::from_secs(3)).await;
    }
    let warnings = logs.lines("scheduler unavailable");
    assert_eq!(warnings.len(), 2);
    assert!(warnings.iter().all(|s| !s.contains("jobs")), "{warnings:?}");
}
