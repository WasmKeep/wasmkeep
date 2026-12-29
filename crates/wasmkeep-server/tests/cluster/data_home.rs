//! Data that never was in a bucket, and a start with a cluster over it: refused, and
//! nothing there is touched. A node of a cluster goes on, whatever the bucket went through.
use super::*;
use object_store::ObjectStoreExt as _;

/// The folder of `default/default`, what the nodes here serve.
fn folder(data: &Path) -> std::path::PathBuf {
    wasmkeep_server::local_app_dir(data, "default", "default")
}

pub(super) async fn node_of(data: &Path, store: &Arc<dyn ObjectStore>, alone: bool) -> Node {
    node_configured(
        "a",
        data,
        store,
        Duration::from_secs(60),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| {
            if alone {
                config.cluster = None;
            }
        },
    )
    .await
}

async fn writes(node: &Node, times: usize) -> String {
    let mut last = String::new();
    for _ in 0..times {
        let r = send_runnable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        last = r.body.trim().to_owned();
    }
    last
}

async fn ended(node: Node, data: &Path) {
    stop_listening(node).await;
    after_stopped(data).await;
}

/// Every file and directory under `dir`, with what the files hold.
fn all(dir: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut found = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(all(&path));
            found.insert(path, Vec::new());
        } else {
            let body = std::fs::read(&path).unwrap();
            found.insert(path, body);
        }
    }
    found
}

/// A start with a cluster: whether it goes on, or why not.
pub(super) fn joins(data: &Path, store: &Arc<dyn ObjectStore>) -> Result<(), String> {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(test_actor_wasm()).unwrap();
    let mut config = ActorConfig::new(data);
    let mut cluster = cluster_config("a", "http://127.0.0.1:1".to_owned(), Arc::clone(store));
    cluster.lease = node_lease();
    cluster.heartbeat = Duration::from_millis(100);
    config.cluster = Some(cluster);
    let classes = vec![("t".to_owned(), component, test_actor_wasm().to_vec())];
    let started = ActorService::new(runtime, config, classes);
    started.map(|_| ()).map_err(|e| e.to_string())
}

/// What the versions before 0.19 left: the same folder, without the mark.
fn as_before_0_19(data: &Path) {
    let _ = std::fs::remove_file(folder(data).join(".served"));
}

async fn put(store: &Arc<dyn ObjectStore>, marker: &str) {
    let key = object_store::path::Path::from(format!("apps/default/default/{marker}"));
    store.put(&key, marker.to_owned().into()).await.unwrap();
}

/// One node without a cluster, then the same directory with one: with the mark, and as
/// 0.18 left it. Neither the start nor what comes before it touches the folder, also if
/// the bucket has something to say of an app of that name.
#[tokio::test(flavor = "multi_thread")]
async fn data_that_never_was_in_a_bucket_is_refused_and_kept() {
    for marked in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let data = tempfile::tempdir().unwrap();
        let alone = node_of(data.path(), &store, true).await;
        assert_eq!(writes(&alone, 2).await, "2");
        ended(alone, data.path()).await;
        if !marked {
            as_before_0_19(data.path());
        }
        let local = folder(data.path());
        let before = all(&local);
        let why = joins(data.path(), &store).unwrap_err();
        for word in [
            local.to_str().unwrap(),
            "--project",
            "--data-dir",
            "no bucket",
        ] {
            assert!(why.contains(word), "{why}");
        }
        assert_eq!(all(&local), before, "marked: {marked}");
        let app = AppRef::new(Arc::clone(&store), "", "default", "default");
        for marker in ["restored", "recreated", "deleted"] {
            put(&store, marker).await;
            let e = app.prepare_local(&local).await.unwrap_err().to_string();
            assert!(e.contains(local.to_str().unwrap()), "{marker}: {e}");
            assert_eq!(all(&local), before, "{marker}, marked: {marked}");
        }
        // It goes on where it was.
        let alone = node_of(data.path(), &store, true).await;
        assert_eq!(writes(&alone, 1).await, "3");
        ended(alone, data.path()).await;
    }
}

/// A node that always was in its cluster: started again, upgraded from a version that
/// left no mark, from one that kept no spool, and after its app was restored or created
/// again, whose folder then goes as it always did.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_of_a_cluster_goes_on() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let local = folder(data.path());
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "1");
    ended(a, data.path()).await;
    // What an app that is not served here any more left of its files goes with the start.
    let moved = data.path().join("state/acme/moved/.blob-spool");
    std::fs::create_dir_all(&moved).unwrap();
    std::fs::write(moved.join("half"), "a plain file").unwrap();
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "2");
    assert!(moved.exists() && !moved.join("half").exists());
    ended(a, data.path()).await;
    as_before_0_19(data.path());
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "3");
    ended(a, data.path()).await;
    as_before_0_19(data.path());
    std::fs::remove_dir_all(local.join(".blob-spool")).unwrap();
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "4");
    ended(a, data.path()).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "default");
    for (n, marker) in ["restored", "recreated"].into_iter().enumerate() {
        if n > 0 {
            as_before_0_19(data.path());
        }
        assert!(local.join("actors").exists());
        put(&store, marker).await;
        app.prepare_local(&local).await.unwrap();
        assert!(!local.join("actors").exists(), "{marker}");
        let a = node_of(data.path(), &store, false).await;
        assert_eq!(writes(&a, 1).await, (5 + n).to_string());
        ended(a, data.path()).await;
    }
}

/// A node that ran alone and got its bucket with a version before 0.19 goes on, and with
/// it the actors whose data the bucket still lacks. (What such a node left is the spool
/// of a cluster beside the key of one that was alone.)
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_joined_before_0_19_goes_on_with_what_only_it_has() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let alone = node_of(data.path(), &store, true).await;
    assert_eq!(writes(&alone, 2).await, "2");
    ended(alone, data.path()).await;
    joined_before_0_19(data.path());
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "3");
}

/// A cluster's folder served without it since: what was written then is only there.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_left_its_cluster_does_not_come_back_by_itself() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_of(data.path(), &store, false).await;
    writes(&a, 1).await;
    ended(a, data.path()).await;
    let alone = node_of(data.path(), &store, true).await;
    assert_eq!(writes(&alone, 1).await, "2");
    ended(alone, data.path()).await;
    let local = folder(data.path());
    let before = all(&local);
    let why = joins(data.path(), &store).unwrap_err();
    // Not to go on without the cluster: the bucket has the rest.
    for word in ["was a cluster node's", "from the bucket", "--data-dir"] {
        assert!(why.contains(word), "{why}");
    }
    assert!(!why.contains("--project"), "{why}");
    assert_eq!(all(&local), before);
    // As it says: out of the way, and the node has what it had in its cluster.
    std::fs::rename(&local, data.path().join("aside")).unwrap();
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "2");
}

/// A node that ends in the middle of the removal of its folder: nothing of it is left
/// where the next start looks, whatever went first, and what is left goes then.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_that_was_cut_short_is_finished_by_the_next_start() {
    use std::os::unix::fs::PermissionsExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let local = folder(data.path());
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "1");
    ended(a, data.path()).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "default");
    put(&store, "restored").await;
    // Where the databases are, nothing can be removed: it stops there.
    let stuck = data.path().join(test_dir("t"));
    std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o555)).unwrap();
    let cut = app.prepare_local(&local).await;
    assert!(
        !local.join("actors").exists(),
        "{cut:?}: databases in place"
    );
    let beside = || -> Vec<_> {
        let all = std::fs::read_dir(local.parent().unwrap()).unwrap();
        all.map(|e| e.unwrap().path())
            .filter(|p| *p != local)
            .collect()
    };
    // (As root nothing stops it.)
    for left in beside() {
        let stuck = left.join("actors/t");
        std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    app.prepare_local(&local).await.unwrap();
    assert_eq!(beside(), Vec::<std::path::PathBuf>::new());
    let a = node_of(data.path(), &store, false).await;
    assert_eq!(writes(&a, 1).await, "2");
}
