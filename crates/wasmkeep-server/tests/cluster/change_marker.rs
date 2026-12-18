//! One change marker per app (`apps/<t>/<a>/changed`,
//! `wasmkeep_cluster::app_changed`): every writer of `current`, the
//! tombstone, a restore's fence, `recreated`, `restored` or
//! `secrets/current` rewrites it after its object, and fails if it cannot;
//! from the app's floor 0.17 a node reads those keys only when the marker
//! changed, and every minute. The "stops serving within" bounds of
//! `app_delete.rs` are unchanged, and hold on the marker too.
//!
//! This build's minor version is below the marker's floor, so the nodes
//! here are put on the marker by a test hook
//! (`apps::change_marker_in_force`), as a floor of 0.17 would.

use super::app_delete::{A_FEW_PERIODS, app_node_following, deploy};
use super::*;
use object_store::path::Path as StorePath;
use wasmkeep_server::apps::DeployError;

const TENANT: &str = "default";
const APP: &str = "shop";

fn app_ref(store: &Arc<dyn ObjectStore>) -> AppRef {
    AppRef::new(Arc::clone(store), "", TENANT, APP)
}

/// A bucket that counts the reads of each key, and refuses every write
/// of the change marker while `refuse` is set.
#[derive(Debug)]
struct Watched {
    inner: Arc<dyn ObjectStore>,
    reads: Arc<std::sync::Mutex<std::collections::BTreeMap<String, usize>>>,
    refuse: Arc<std::sync::atomic::AtomicBool>,
}

impl Watched {
    #[allow(clippy::type_complexity)]
    fn over(
        inner: &Arc<dyn ObjectStore>,
    ) -> (
        Arc<dyn ObjectStore>,
        Arc<std::sync::Mutex<std::collections::BTreeMap<String, usize>>>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let reads: Arc<std::sync::Mutex<std::collections::BTreeMap<String, usize>>> =
            Arc::default();
        let refuse: Arc<std::sync::atomic::AtomicBool> = Arc::default();
        let store: Arc<dyn ObjectStore> = Arc::new(Self {
            inner: Arc::clone(inner),
            reads: Arc::clone(&reads),
            refuse: Arc::clone(&refuse),
        });
        (store, reads, refuse)
    }
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Watched({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Watched {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if location.as_ref().ends_with("/changed")
            && self.refuse.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(object_store::Error::Generic {
                store: "watched",
                source: "the change marker's write is refused".into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        *self
            .reads
            .lock()
            .unwrap()
            .entry(location.as_ref().to_owned())
            .or_default() += 1;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The reads of `apps/default/shop/<tail>` so far.
fn reads_of(
    reads: &std::sync::Mutex<std::collections::BTreeMap<String, usize>>,
    tail: &str,
) -> usize {
    reads
        .lock()
        .unwrap()
        .get(&format!("apps/{TENANT}/{APP}/{tail}"))
        .copied()
        .unwrap_or(0)
}

/// On the marker, a node at rest reads the marker each period and the
/// app's keys not at all within the minute; a deploy and a delete, each
/// followed by its marker, are seen within a few periods, as below the
/// floor.
#[tokio::test(flavor = "multi_thread")]
async fn on_the_marker_a_node_reads_the_apps_keys_only_when_it_changed() {
    let _on = wasmkeep_server::apps::change_marker_in_force(&format!("{TENANT}/{APP}"));
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    let (store, reads, _) = Watched::over(&bucket);
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &store).await.unwrap();
    settle().await;
    // A period or two for the first full read on the marker.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let (tombstone, fence, current, marker) = (
        reads_of(&reads, "deleted"),
        reads_of(&reads, "restoring"),
        reads_of(&reads, "current"),
        reads_of(&reads, "changed"),
    );
    // Ten periods of 200 ms at rest.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        reads_of(&reads, "deleted"),
        tombstone,
        "the tombstone read at rest"
    );
    assert_eq!(
        reads_of(&reads, "restoring"),
        fence,
        "the fence read at rest"
    );
    assert_eq!(
        reads_of(&reads, "current"),
        current,
        "`current` read at rest"
    );
    assert!(
        reads_of(&reads, "changed") >= marker + 5,
        "the marker is read each period: {} then {}",
        marker,
        reads_of(&reads, "changed")
    );
    // A new version, then its marker: run within a few periods.
    let seq = a.service.deploy_seq();
    app_ref(&bucket)
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    while a.service.deploy_seq() == seq {
        assert!(
            started.elapsed() < A_FEW_PERIODS,
            "the node did not run the new version within a few periods"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The tombstone, then its marker: stopped within a few periods.
    assert!(app_ref(&bucket).write_tombstone("test").await.unwrap());
    tokio::time::timeout(A_FEW_PERIODS, a.service.app_deleted())
        .await
        .expect("the node did not stop within a few periods of the tombstone");
}

/// A delete by a CLI of 0.16, which writes no marker: below the floor
/// 0.17 the node reads the tombstone every period, so it stops within a
/// few periods, as before.
#[tokio::test(flavor = "multi_thread")]
async fn below_the_floor_a_tombstone_with_no_marker_is_seen_within_a_few_periods() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &store).await.unwrap();
    settle().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    store
        .put(
            &StorePath::from(format!("apps/{TENANT}/{APP}/deleted")),
            b"wasmkeep-app-deleted 1\nby 0.16\nat 1\nid 0123456789abcdef0123456789abcdef\n"
                .to_vec()
                .into(),
        )
        .await
        .unwrap();
    tokio::time::timeout(A_FEW_PERIODS, a.service.app_deleted())
        .await
        .expect("the node did not stop within a few periods of the tombstone");
    // The marker there is the deploy's: the delete did not rewrite it.
    assert!(
        store
            .head(&StorePath::from(format!("apps/{TENANT}/{APP}/changed")))
            .await
            .is_ok(),
        "the deploy wrote the marker"
    );
}

/// The marker's write failing fails the command, which says its object
/// was written: a deploy, a rollback, a tombstone.
#[tokio::test(flavor = "multi_thread")]
async fn a_marker_that_cannot_be_written_fails_the_command() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (store, _, refuse) = Watched::over(&bucket);
    deploy(&store).await.unwrap();
    let app = app_ref(&store);
    let before = app.current().await.unwrap().unwrap();
    refuse.store(true, std::sync::atomic::Ordering::SeqCst);
    let e = app
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&e, DeployError::Bucket(m) if m.contains("was switched") && m.contains("change marker")),
        "{e}"
    );
    let now = app.current().await.unwrap().unwrap();
    assert_eq!(now.seq, before.seq + 1, "the switch is done");
    let e = app.rollback(false).await.unwrap_err();
    assert!(e.to_string().contains("change marker"), "{e}");
    let e = app.write_tombstone("test").await.unwrap_err();
    assert!(e.to_string().contains("tombstone is written"), "{e}");
    assert!(app.tombstone().await.unwrap().is_some());
    // Resumed: written then, and `false` (the tombstone was there).
    refuse.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(!app.write_tombstone("test").await.unwrap());
}
