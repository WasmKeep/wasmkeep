//! One change marker per app (`apps/<t>/<a>/changed`,
//! `wasmkeep_cluster::app_changed`): every writer of `current`, the
//! tombstone, a restore's fence, `recreated`, `restored` or
//! `secrets/current` rewrites it after its object, and fails if it cannot;
//! from the app's floor 0.17 a node reads those keys only when the marker
//! changed, and every minute. The "stops serving within" bounds of
//! `app_delete.rs` are unchanged, and hold on the marker too.
//!
//! Tests can force the marker through `apps::change_marker_in_force`,
//! independently of this build's minor version, as a floor of 0.17 would.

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
/// of the change marker while `refuse` is set. A refused write first
/// lands a tombstone with `delete_on_refuse` (an `app delete` meanwhile),
/// and removes the object `lose_on_refuse` names (a collector's delete).
#[derive(Debug)]
pub(super) struct Watched {
    inner: Arc<dyn ObjectStore>,
    reads: Arc<std::sync::Mutex<std::collections::BTreeMap<String, usize>>>,
    refuse: Arc<std::sync::atomic::AtomicBool>,
    delete_on_refuse: bool,
    lose_on_refuse: Arc<std::sync::Mutex<Option<StorePath>>>,
    /// How long each read of `secrets/current` takes.
    secrets_delay: Duration,
}

impl Watched {
    #[allow(clippy::type_complexity)]
    pub(super) fn over(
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
            delete_on_refuse: false,
            lose_on_refuse: Arc::default(),
            secrets_delay: Duration::ZERO,
        });
        (store, reads, refuse)
    }

    /// [`Self::over`], each read of `secrets/current` taking `delay`.
    fn slow_secrets(inner: &Arc<dyn ObjectStore>, delay: Duration) -> Arc<dyn ObjectStore> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            reads: Arc::default(),
            refuse: Arc::default(),
            delete_on_refuse: false,
            lose_on_refuse: Arc::default(),
            secrets_delay: delay,
        })
    }

    /// [`Self::over`], deleting the app at the first refused write.
    fn deleting(
        inner: &Arc<dyn ObjectStore>,
    ) -> (Arc<dyn ObjectStore>, Arc<std::sync::atomic::AtomicBool>) {
        let refuse: Arc<std::sync::atomic::AtomicBool> = Arc::default();
        let store: Arc<dyn ObjectStore> = Arc::new(Self {
            inner: Arc::clone(inner),
            reads: Arc::default(),
            refuse: Arc::clone(&refuse),
            delete_on_refuse: true,
            lose_on_refuse: Arc::default(),
            secrets_delay: Duration::ZERO,
        });
        (store, refuse)
    }

    /// [`Self::over`], removing the object the returned slot names at the
    /// first refused write.
    #[allow(clippy::type_complexity)]
    fn losing(
        inner: &Arc<dyn ObjectStore>,
    ) -> (
        Arc<dyn ObjectStore>,
        Arc<std::sync::atomic::AtomicBool>,
        Arc<std::sync::Mutex<Option<StorePath>>>,
    ) {
        let refuse: Arc<std::sync::atomic::AtomicBool> = Arc::default();
        let lose: Arc<std::sync::Mutex<Option<StorePath>>> = Arc::default();
        let store: Arc<dyn ObjectStore> = Arc::new(Self {
            inner: Arc::clone(inner),
            reads: Arc::default(),
            refuse: Arc::clone(&refuse),
            delete_on_refuse: false,
            lose_on_refuse: Arc::clone(&lose),
            secrets_delay: Duration::ZERO,
        });
        (store, refuse, lose)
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
            if self.delete_on_refuse {
                let tombstone = StorePath::from(format!("apps/{TENANT}/{APP}/deleted"));
                let _ = self
                    .inner
                    .put_opts(
                        &tombstone,
                        b"test".to_vec().into(),
                        object_store::PutMode::Create.into(),
                    )
                    .await;
            }
            let lost = self.lose_on_refuse.lock().unwrap().take();
            if let Some(lost) = lost {
                let _ = object_store::ObjectStoreExt::delete(&self.inner, &lost).await;
            }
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
        if location.as_ref().ends_with("/secrets/current") {
            tokio::time::sleep(self.secrets_delay).await;
        }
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
pub(super) fn reads_of(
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
    // A new version, then its marker: read within a few periods, then run
    // once this node compiled it, which a loaded machine takes longer for.
    let seq = a.service.deploy_seq();
    let current = reads_of(&reads, "current");
    app_ref(&bucket)
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    while reads_of(&reads, "current") == current {
        assert!(
            started.elapsed() < A_FEW_PERIODS,
            "the node did not read the new version within a few periods"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while a.service.deploy_seq() == seq {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the node did not run the new version"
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
    // Deployed by a 0.16 `wasmkeep`: the app's floor is 0.16, whatever
    // this build's version (the suites also run as the next release).
    let v16 = wasmkeep_cluster::app_format::floor::Minor {
        major: 0,
        minor: 16,
    };
    super::app_delete::deploy_as(&store, Some(v16))
        .await
        .unwrap();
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

/// A deploy whose marker write fails still runs its checks after the
/// switch: here a delete that landed meanwhile is reported, not hidden
/// behind the marker's error.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_whose_marker_fails_still_checks_for_a_delete() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (store, refuse) = Watched::deleting(&bucket);
    deploy(&store).await.unwrap();
    refuse.store(true, std::sync::atomic::Ordering::SeqCst);
    let e = app_ref(&store)
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&e, DeployError::Refused(m) if m.contains("was deleted while this deployed")),
        "{e}"
    );
}

/// A rollback whose marker write fails has switched `current` to a copy:
/// an object of the version it went back to that goes right after the
/// switch is not one of the version now current (#578).
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_whose_marker_fails_leaves_a_whole_copy_current() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (store, refuse, lose) = Watched::losing(&bucket);
    deploy(&store).await.unwrap();
    let app = app_ref(&store);
    let first = app.current().await.unwrap().unwrap();
    app.deploy(
        &deploy_runtime(),
        vec![("t".to_owned(), test_actor_wasm().to_vec())],
    )
    .await
    .unwrap();
    let second = app.current().await.unwrap().unwrap();
    // One object of the first version, not its manifest, is removed
    // just after the switch back to it.
    let prefix = StorePath::from(format!("apps/{TENANT}/{APP}/{}/", first.version));
    let objects: Vec<_> = futures_util::TryStreamExt::try_collect(bucket.list(Some(&prefix)))
        .await
        .unwrap();
    let lost = objects
        .iter()
        .find(|o| !o.location.as_ref().ends_with("/manifest"))
        .unwrap();
    *lose.lock().unwrap() = Some(lost.location.clone());
    refuse.store(true, std::sync::atomic::Ordering::SeqCst);
    let e = app.rollback(false).await.unwrap_err();
    assert!(e.to_string().contains("change marker"), "{e}");
    assert!(lose.lock().unwrap().is_none(), "the object went");
    let now = app.current().await.unwrap().unwrap();
    assert!(now.version != second.version && now.version != first.version);
    let manifest = app.manifest(&now.version).await.unwrap();
    let missing = app.missing_objects(&now.version, &manifest).await.unwrap();
    assert!(missing.is_empty(), "{missing:?}");
}

/// While the tombstone stands the marker stays: an `app delete` removes
/// every other key, so a node that read the marker before the delete
/// sees it change (absent to absent would hide the delete until the
/// minute). `deploy --recreate` does not count it as data left.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_app_keeps_its_marker_and_can_be_recreated() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let app = app_ref(&store);
    let marker = StorePath::from(format!("apps/{TENANT}/{APP}/changed"));
    assert!(app.write_tombstone("test").await.unwrap());
    let keys = app.app_keys().await.unwrap();
    assert!(!keys.iter().any(|k| k.ends_with("/changed")), "{keys:?}");
    app.delete_keys(&keys).await.unwrap();
    assert!(!app.has_keys().await.unwrap());
    assert!(
        object_store::ObjectStoreExt::head(&store, &marker)
            .await
            .is_ok(),
        "the marker stays"
    );
    assert!(app.recreate(Duration::ZERO).await.unwrap());
}

/// On the marker, a change written with no marker (a 0.16 writer after
/// the finalize, a marker write that failed) is still seen: by the
/// follower's own fallback, the full read every minute (here shortened).
#[tokio::test(flavor = "multi_thread")]
async fn on_the_marker_a_tombstone_with_no_marker_is_seen_by_the_fallback() {
    let app = format!("{TENANT}/{APP}");
    let _on = wasmkeep_server::apps::change_marker_in_force(&app);
    let fallback = Duration::from_millis(1_500);
    let _every = wasmkeep_server::apps::change_marker_fallback(&app, fallback);
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &bucket).await.unwrap();
    settle().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let tombstone = StorePath::from(format!("apps/{TENANT}/{APP}/deleted"));
    object_store::ObjectStoreExt::put(&bucket, &tombstone, b"test".to_vec().into())
        .await
        .unwrap();
    tokio::time::timeout(fallback + A_FEW_PERIODS, a.service.app_deleted())
        .await
        .expect("the node did not stop within its fallback of the tombstone");
}

fn secrets_of(store: &Arc<dyn ObjectStore>) -> wasmkeep_server::secret_store::SecretStore {
    wasmkeep_server::secret_store::SecretStore::new(Arc::clone(store), "", TENANT, APP)
}

/// On the marker, the secrets follower reads `secrets/current` only
/// after the deploy follower read the app's keys: not at rest, and within
/// a few periods of a change (which writes the marker).
#[tokio::test(flavor = "multi_thread")]
async fn on_the_marker_secrets_are_read_at_a_change_only() {
    use wasmkeep_server::secrets::{SecretSet, SecretsKey};
    let _on = wasmkeep_server::apps::change_marker_in_force(&format!("{TENANT}/{APP}"));
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let set = |value: &'static str| move |s: &mut SecretSet| s.set("t", "TOKEN", value);
    secrets_of(&bucket)
        .change(std::slice::from_ref(&key), &key, set("one"))
        .await
        .unwrap()
        .unwrap();
    let (store, reads, _) = Watched::over(&bucket);
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &store).await.unwrap();
    tokio::spawn(secrets_of(&store).follow(
        a.service.clone(),
        vec![key.clone()],
        None,
        Duration::from_millis(200),
        wasmkeep_server::secret_store::STALE_AFTER,
    ));
    settle().await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let at_rest = reads_of(&reads, "secrets/current");
    assert!(at_rest >= 1, "read once at the start");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        reads_of(&reads, "secrets/current"),
        at_rest,
        "`secrets/current` read at rest"
    );
    secrets_of(&bucket)
        .change(std::slice::from_ref(&key), &key, set("two"))
        .await
        .unwrap()
        .unwrap();
    let started = std::time::Instant::now();
    while reads_of(&reads, "secrets/current") == at_rest {
        assert!(
            started.elapsed() < A_FEW_PERIODS,
            "`secrets/current` not read within a few periods of a change"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// While the deploy follower is held up (here compiling a new version for
/// seconds) it reads no marker: the secrets follower then reads
/// `secrets/current` every period, and a change made meanwhile is read
/// within a few periods, not after the compile.
#[tokio::test(flavor = "multi_thread")]
async fn on_the_marker_secrets_are_read_while_the_deploy_follower_is_held_up() {
    use wasmkeep_server::secrets::{SecretSet, SecretsKey};
    let app = format!("{TENANT}/{APP}");
    let _on = wasmkeep_server::apps::change_marker_in_force(&app);
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let set = |value: &'static str| move |s: &mut SecretSet| s.set("t", "TOKEN", value);
    secrets_of(&bucket)
        .change(std::slice::from_ref(&key), &key, set("one"))
        .await
        .unwrap()
        .unwrap();
    let (store, reads, _) = Watched::over(&bucket);
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &store).await.unwrap();
    tokio::spawn(secrets_of(&store).follow(
        a.service.clone(),
        vec![key.clone()],
        None,
        Duration::from_millis(200),
        wasmkeep_server::secret_store::STALE_AFTER,
    ));
    settle().await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    // A new version the follower takes 8 s to compile.
    let _slow = wasmkeep_server::apps::slow_follower_compiles(&app, Duration::from_secs(8));
    app_ref(&bucket)
        .deploy(
            &deploy_runtime(),
            vec![("t".to_owned(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap();
    // In its compile, past the read of `secrets/current` it allowed.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let before = reads_of(&reads, "secrets/current");
    secrets_of(&bucket)
        .change(std::slice::from_ref(&key), &key, set("two"))
        .await
        .unwrap()
        .unwrap();
    let started = std::time::Instant::now();
    while reads_of(&reads, "secrets/current") == before {
        assert!(
            started.elapsed() < A_FEW_PERIODS,
            "`secrets/current` not read while the deploy follower compiled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `deploy --recreate` is a writer of the tombstone and of `recreated`:
/// a `wasmkeep` below the app's floor is refused before it removes
/// anything (it would write no marker the nodes rely on).
#[tokio::test(flavor = "multi_thread")]
async fn recreate_by_a_writer_below_the_floor_is_refused() {
    use wasmkeep_cluster::app_format::floor;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let app = app_ref(&store);
    assert!(app.write_tombstone("test").await.unwrap());
    app.delete_keys(&app.app_keys().await.unwrap())
        .await
        .unwrap();
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let above = floor::Minor {
        major: this.major,
        minor: this.minor + 1,
    };
    object_store::ObjectStoreExt::put(
        &store,
        &StorePath::from(floor::key("", TENANT, APP)),
        floor::encode(above).into(),
    )
    .await
    .unwrap();
    let e = app.recreate(Duration::ZERO).await.unwrap_err();
    assert!(matches!(e, DeployError::Refused(_)), "{e}");
    assert!(
        app.tombstone().await.unwrap().is_some(),
        "the tombstone stays"
    );
}

/// A secret set, then a deploy that requires it, with the secrets
/// follower's own period far longer than the test: the first event after
/// the node runs the new version must see the value, not refuse for lack
/// of it until the secrets follower's next period. (The deploy follower
/// has the secrets follower read `secrets/current` before it applies the
/// version.)
#[tokio::test(flavor = "multi_thread")]
async fn a_secret_set_before_a_deploy_that_requires_it_is_open_at_the_first_event() {
    use wasmkeep_server::apps::Changes;
    use wasmkeep_server::secrets::{SecretSet, SecretsKey};
    let _on = wasmkeep_server::apps::change_marker_in_force(&format!("{TENANT}/{APP}"));
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&bucket).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (a, _follows) = app_node_following("a", dir.path(), &bucket).await.unwrap();
    // Its reads of `secrets/current` take longer than the deploy follower
    // needs to apply the version: a wake-up alone is not enough.
    let slow = Watched::slow_secrets(&bucket, Duration::from_millis(1_500));
    tokio::spawn(secrets_of(&slow).follow(
        a.service.clone(),
        vec![key.clone()],
        None,
        Duration::from_secs(60),
        wasmkeep_server::secret_store::STALE_AFTER,
    ));
    settle().await;
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    secrets_of(&bucket)
        .change(std::slice::from_ref(&key), &key, |s: &mut SecretSet| {
            s.set("t", "TOKEN", "open")
        })
        .await
        .unwrap()
        .unwrap();
    let deployed = app_ref(&bucket)
        .deploy_changes(
            &deploy_runtime(),
            Changes {
                requires: vec![("t".into(), ["TOKEN".to_owned()].into())],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    let started = std::time::Instant::now();
    while a.service.deploy_seq() != deployed.current.seq {
        // The deploy now waits for a secrets pass (bounded at 2 s) whose
        // read is slowed by 1.5 s here, on top of the follower's period.
        assert!(
            started.elapsed() < A_FEW_PERIODS + Duration::from_secs(6),
            "the node did not run the new version"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let r = send(a.addr, "GET", "/actor/t/x/env?name=TOKEN", "").await;
    assert_eq!(r.status, 200, "{}: {}", r.head, r.body);
    assert!(r.body.starts_with("open"), "{}", r.body);
}
