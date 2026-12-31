#![allow(clippy::unwrap_used)] // test code

use std::collections::BTreeMap;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use super::super::{Current, Manifest};
use super::*;

thread_local! {
    /// How far this thread's wall clock is set ahead ([`wall_now`]): a
    /// suspend, which the monotonic clock does not count.
    pub(super) static WALL_AHEAD: std::cell::Cell<Duration> =
        const { std::cell::Cell::new(Duration::ZERO) };
}

/// A bucket with versions `v0` (oldest) to `v{n-1}` (current), each a
/// manifest naming the one before and a component; plus `orphan`, a
/// version outside the lineage.
async fn lineage(n: usize) -> (Arc<dyn ObjectStore>, AppRef) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
    let put = |key: String, body: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &object_store::path::Path::from(key),
                    PutPayload::from(body.into_bytes()),
                )
                .await
                .unwrap();
        }
    };
    for i in 0..n {
        let manifest = Manifest {
            zones: BTreeMap::new(),
            jobs: BTreeMap::new(),
            job_continuity: BTreeMap::new(),
            assets: None,
            previous: (i > 0).then(|| format!("v{}", i - 1)),
            classes: BTreeMap::from([("counter".into(), format!("{i:02}"))]),
            front: None,
            access: BTreeMap::new(),
            config: BTreeMap::new(),
            requires: BTreeMap::new(),
            expire: BTreeMap::new(),
            batched: std::collections::BTreeSet::new(),
            peer_held: std::collections::BTreeSet::new(),
            gated: std::collections::BTreeSet::new(),
            placing: Default::default(),
            limits: Default::default(),
            connections: BTreeMap::new(),
        };
        put(format!("apps/acme/shop/v{i}/manifest"), manifest.format()).await;
        put(format!("apps/acme/shop/v{i}/counter.wasm"), "wasm".into()).await;
    }
    put(
        "apps/acme/shop/orphan/manifest".into(),
        "wasmkeep-manifest 1\n".into(),
    )
    .await;
    let current = Current {
        version: format!("v{}", n - 1),
        seq: u64::try_from(n).unwrap(),
        marked: false,
        rooted: false,
        trial: None,
    };
    put("apps/acme/shop/current".into(), current.format()).await;
    (store, app)
}

async fn versions(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    let mut keys: Vec<String> = store
        .list(Some(&object_store::path::Path::from("apps/acme/shop")))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    keys.sort();
    keys
}

#[tokio::test]
async fn the_current_version_and_the_ones_before_it_are_kept() {
    let (store, app) = lineage(8).await;
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 2);
    let keys = versions(&store).await;
    // v0 and v1 went, whole; v2 to v7, the orphan and `current` stay.
    assert!(
        !keys
            .iter()
            .any(|k| k.contains("/v0/") || k.contains("/v1/")),
        "{keys:?}"
    );
    for i in 2..8 {
        assert!(
            keys.contains(&format!("apps/acme/shop/v{i}/manifest")),
            "v{i}: {keys:?}"
        );
        assert!(
            keys.contains(&format!("apps/acme/shop/v{i}/counter.wasm")),
            "v{i}: {keys:?}"
        );
    }
    assert!(keys.contains(&"apps/acme/shop/orphan/manifest".to_owned()));
    assert!(keys.contains(&"apps/acme/shop/current".to_owned()));
    // Nothing more to do.
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
}

#[tokio::test]
async fn versions_younger_than_the_window_are_kept() {
    let (store, app) = lineage(8).await;
    let before = versions(&store).await;
    assert_eq!(
        app.collect_versions(5, Duration::from_secs(3600))
            .await
            .unwrap(),
        0
    );
    assert_eq!(versions(&store).await, before);
}

#[tokio::test]
async fn a_short_lineage_and_an_empty_app_collect_nothing() {
    let (store, app) = lineage(4).await;
    let before = versions(&store).await;
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
    assert_eq!(versions(&store).await, before);
    let empty = AppRef::new(Arc::new(InMemory::new()), "", "acme", "none");
    assert_eq!(empty.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
}

#[tokio::test]
async fn the_walk_stops_at_a_version_without_a_manifest() {
    // v3's manifest is gone (a pass stopped half-way, or a hand edit):
    // v0 to v2, behind it, are not reachable and stay.
    let (store, app) = lineage(8).await;
    store
        .delete(&object_store::path::Path::from(
            "apps/acme/shop/v3/manifest",
        ))
        .await
        .unwrap();
    assert_eq!(app.collect_versions(2, Duration::ZERO).await.unwrap(), 2);
    let keys = versions(&store).await;
    // Lineage v7, v6, v5, v4, v3 (no manifest): v4 and v3 beyond the
    // two kept; v3 had no manifest left, its component goes.
    assert!(
        !keys
            .iter()
            .any(|k| k.contains("/v4/") || k.contains("/v3/")),
        "{keys:?}"
    );
    assert!(
        keys.contains(&"apps/acme/shop/v2/manifest".to_owned()),
        "{keys:?}"
    );
}

async fn put(store: &Arc<dyn ObjectStore>, key: &str, body: &str) {
    store
        .put(
            &object_store::path::Path::from(key),
            PutPayload::from(body.as_bytes().to_vec()),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_pass_cut_short_leaves_nothing_reachable_behind() {
    // Oldest first: a pass that stopped right after v0's manifest left
    // v0's component, and v1 still links to v0. The next pass finishes
    // v0 and takes v1; nothing older than v2 is stranded.
    let (store, app) = lineage(8).await;
    store
        .delete(&object_store::path::Path::from(
            "apps/acme/shop/v0/manifest",
        ))
        .await
        .unwrap();
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 2);
    let keys = versions(&store).await;
    assert!(
        !keys
            .iter()
            .any(|k| k.contains("/v0/") || k.contains("/v1/")),
        "{keys:?}"
    );
    assert!(keys.contains(&"apps/acme/shop/v2/manifest".to_owned()));
}

#[tokio::test]
async fn a_previous_that_is_not_a_version_id_ends_the_walk() {
    // A hand-edited manifest naming `/` as previous: following it would
    // address the whole app. The walk stops there instead.
    let (store, app) = lineage(8).await;
    let manifest = Manifest {
        zones: BTreeMap::new(),
        jobs: BTreeMap::new(),
        job_continuity: BTreeMap::new(),
        assets: None,
        previous: Some("/".into()),
        classes: BTreeMap::from([("counter".into(), "01".into())]),
        front: None,
        access: BTreeMap::new(),
        config: BTreeMap::new(),
        requires: BTreeMap::new(),
        expire: BTreeMap::new(),
        batched: std::collections::BTreeSet::new(),
        peer_held: std::collections::BTreeSet::new(),
        gated: std::collections::BTreeSet::new(),
        placing: Default::default(),
        limits: Default::default(),
        connections: BTreeMap::new(),
    };
    put(&store, "apps/acme/shop/v1/manifest", &manifest.format()).await;
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 1);
    let keys = versions(&store).await;
    assert!(
        keys.contains(&"apps/acme/shop/current".to_owned()),
        "{keys:?}"
    );
    for i in 2..8 {
        assert!(
            keys.contains(&format!("apps/acme/shop/v{i}/manifest")),
            "v{i}: {keys:?}"
        );
    }
    assert!(
        keys.contains(&"apps/acme/shop/v0/manifest".to_owned()),
        "unreached: {keys:?}"
    );
}

#[tokio::test]
async fn a_manifest_that_cannot_be_read_is_kept() {
    // Perhaps written by a newer WasmKeep: not deleted, and the walk does
    // not go past it.
    let (store, app) = lineage(8).await;
    put(
        &store,
        "apps/acme/shop/v1/manifest",
        "wasmkeep-manifest 9\n",
    )
    .await;
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
    let keys = versions(&store).await;
    assert!(
        keys.contains(&"apps/acme/shop/v1/manifest".to_owned()),
        "{keys:?}"
    );
    assert!(
        keys.contains(&"apps/acme/shop/v0/manifest".to_owned()),
        "{keys:?}"
    );
}

#[test]
fn only_plain_ids_are_followed() {
    assert!(is_version_id("a6d0b3dd3883b630") && is_version_id("v7"));
    for bad in [
        "secrets",
        "tls",
        "current",
        "changed",
        "",
        "/",
        "a/b",
        "..",
        "A6D0",
        "a b",
        &"a".repeat(65),
    ] {
        assert!(!is_version_id(bad), "{bad:?}");
    }
}

/// A version directory as a deploy writes it: a component, then a
/// manifest naming `previous` (none: the directory of a deploy still
/// uploading, or one that failed before its manifest).
async fn version_dir(store: &Arc<dyn ObjectStore>, id: &str, previous: Option<Option<&str>>) {
    put(store, &format!("apps/acme/shop/{id}/counter.wasm"), "wasm").await;
    if let Some(previous) = previous {
        let manifest = Manifest {
            zones: BTreeMap::new(),
            jobs: BTreeMap::new(),
            job_continuity: BTreeMap::new(),
            assets: None,
            previous: previous.map(str::to_owned),
            classes: BTreeMap::from([("counter".into(), "ff".into())]),
            front: None,
            access: BTreeMap::new(),
            config: BTreeMap::new(),
            requires: BTreeMap::new(),
            expire: BTreeMap::new(),
            batched: std::collections::BTreeSet::new(),
            peer_held: std::collections::BTreeSet::new(),
            gated: std::collections::BTreeSet::new(),
            placing: Default::default(),
            limits: Default::default(),
            connections: BTreeMap::new(),
        };
        put(
            store,
            &format!("apps/acme/shop/{id}/manifest"),
            &manifest.format(),
        )
        .await;
    }
}

fn present(keys: &[String], id: &str) -> bool {
    keys.iter().any(|k| k.contains(&format!("/{id}/")))
}

const ROLLED_BACK: &str = "00000000000000a1";
const OLD_BRANCH: &str = "00000000000000a2";
const UPLOADING: &str = "00000000000000a3";
const FIRST: &str = "00000000000000a4";
const ON_UPLOADING: &str = "00000000000000a5";
const STRANDED: &str = "00000000000000b1";
const ON_STRANDED: &str = "00000000000000b2";
const ON_V0: &str = "00000000000000c1";
/// A version id nothing in the bucket holds any more.
const GONE: &str = "00000000000000ff";

/// The lineage `v0` to `v7` (current), and beside it:
/// - may be current again: the version just rolled back from (a child
///   of `current`), one a rollback stepped back from long ago (a child
///   of `v5`), a directory without a manifest, and a child of it;
/// - can never be: a child of a version long gone and its own child, and,
///   once the lineage rule has removed `v0`, a child of `v0` and a version
///   with no `previous` (a first one, or a rollback's copy of one).
async fn with_orphans() -> (Arc<dyn ObjectStore>, AppRef) {
    let (store, app) = lineage(8).await;
    version_dir(&store, ROLLED_BACK, Some(Some("v7"))).await;
    version_dir(&store, OLD_BRANCH, Some(Some("v5"))).await;
    version_dir(&store, UPLOADING, None).await;
    version_dir(&store, FIRST, Some(None)).await;
    version_dir(&store, ON_UPLOADING, Some(Some(UPLOADING))).await;
    version_dir(&store, STRANDED, Some(Some(GONE))).await;
    version_dir(&store, ON_STRANDED, Some(Some(STRANDED))).await;
    version_dir(&store, ON_V0, Some(Some("v0"))).await;
    (store, app)
}

const MAY_BE_CURRENT: [&str; 4] = [ROLLED_BACK, OLD_BRANCH, UPLOADING, ON_UPLOADING];

/// #483: a directory goes only if it can never be current again: its
/// `previous` is neither in the lineage nor a directory that may be
/// current again. The lineage, `current`, every such directory and
/// anything not shaped like a generated id stay, at any age.
#[tokio::test]
async fn only_versions_that_can_never_be_current_again_go() {
    let (store, app) = with_orphans().await;
    // v0 and v1 by the lineage rule; then ON_V0 (its parent gone with
    // them), FIRST, STRANDED and ON_STRANDED.
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 6);
    let keys = versions(&store).await;
    for gone in ["v0", "v1", ON_V0, FIRST, STRANDED, ON_STRANDED] {
        assert!(!present(&keys, gone), "{gone}: {keys:?}");
    }
    for kept in ["v2", "v5", "v7", "orphan"]
        .into_iter()
        .chain(MAY_BE_CURRENT)
    {
        assert!(present(&keys, kept), "{kept}: {keys:?}");
    }
    assert!(keys.contains(&"apps/acme/shop/current".to_owned()));
    // At any age, nothing more.
    let later = crate::alarm::now_ms_i64() + 30 * 24 * 3_600_000;
    assert_eq!(
        app.collect_orphans_at(Duration::ZERO, later, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(versions(&store).await, keys);
}

#[tokio::test]
async fn versions_outside_the_lineage_younger_than_the_window_stay() {
    let (store, app) = with_orphans().await;
    let before = versions(&store).await;
    let now = crate::alarm::now_ms_i64();
    assert_eq!(
        app.collect_orphans_at(Duration::from_secs(3600), now, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(versions(&store).await, before);
    // Just past it: the two stranded ones. `v0` is still there, so a
    // rollback to it may be under way: FIRST stays.
    assert_eq!(
        app.collect_orphans_at(Duration::from_secs(3600), now + 3_600_000 + 60_000, None)
            .await
            .unwrap(),
        2
    );
}

/// A manifest present but unreadable in the lineage (perhaps from a
/// newer WasmKeep): what lies behind it may be a rollback target, so
/// nothing outside the walk is deleted.
#[tokio::test]
async fn nothing_outside_the_lineage_goes_while_the_lineage_is_unknown() {
    let (store, app) = with_orphans().await;
    put(
        &store,
        "apps/acme/shop/v6/manifest",
        "wasmkeep-manifest 9\n",
    )
    .await;
    let before = versions(&store).await;
    let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
    assert_eq!(
        app.collect_orphans_at(Duration::ZERO, later, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(versions(&store).await, before);
    // The same for a `previous` that is not an id.
    let (store, app) = with_orphans().await;
    let manifest = Manifest {
        previous: Some("/".into()),
        ..app.manifest("v5").await.unwrap()
    };
    put(&store, "apps/acme/shop/v6/manifest", &manifest.format()).await;
    let before = versions(&store).await;
    assert_eq!(
        app.collect_orphans_at(Duration::ZERO, later, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(versions(&store).await, before);
}

/// A bucket whose first delete under the app waits until the test
/// lets it go: the collector paused after its last read of `current`
/// and before a delete. Every delete is recorded.
#[derive(Debug, Default, Clone)]
struct PausedDelete {
    inner: Arc<InMemory>,
    armed: Arc<std::sync::atomic::AtomicBool>,
    reached: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
    deleted: Arc<std::sync::Mutex<Vec<String>>>,
}

impl std::fmt::Display for PausedDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "paused-delete bucket")
    }
}

#[async_trait::async_trait]
impl ObjectStore for PausedDelete {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        // Applied one by one, after the pause if armed.
        let this = self.clone();
        futures_util::StreamExt::boxed(futures_util::StreamExt::then(paths, move |p| {
            let this = this.clone();
            async move {
                let p = p?;
                if this.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    this.reached.notify_one();
                    this.resume.notified().await;
                }
                this.deleted.lock().unwrap().push(p.to_string());
                this.inner.delete(&p).await?;
                Ok(p)
            }
        }))
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

/// The interleaving the collector must survive: it reads `current`,
/// and before its delete, a rollback makes `v5` current and a deploy
/// adopts `v5`'s old child (same content, same `previous`, so the same
/// id: `put_once` finds every object there, the manifest reads back
/// equal) and points `current` at it. The version `current` names is
/// whole afterwards, and the collector never deleted anything of it.
#[tokio::test]
async fn a_rollback_and_an_adopting_deploy_during_the_pass_leave_current_whole() {
    let (fixture, _) = with_orphans().await;
    let paused = PausedDelete::default();
    paused
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for key in versions(&fixture).await {
        let path = object_store::path::Path::from(key);
        let bytes = fixture.get(&path).await.unwrap().bytes().await.unwrap();
        paused.inner.put(&path, bytes.into()).await.unwrap();
    }
    let store: Arc<dyn ObjectStore> = Arc::new(paused.clone());
    let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
    let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
    let collector = tokio::spawn({
        let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
        async move { app.collect_orphans_at(Duration::ZERO, later, None).await }
    });
    // Paused at its first delete, past its last read of `current`
    // (if it deletes nothing, the interleaving runs after it).
    let reached = tokio::time::timeout(Duration::from_secs(5), paused.reached.notified())
        .await
        .is_ok();
    // The rollback to `v5`, then the deploy that adopts OLD_BRANCH.
    let (read, at) = app.read_current().await.unwrap().unwrap();
    app.swap_current(Some(at), "v5", read.seq + 1, None)
        .await
        .unwrap();
    for key in ["counter.wasm", "manifest"] {
        let path = format!("{OLD_BRANCH}/{key}");
        let (bytes, _) = app.get(&path).await.unwrap().expect("adopted object");
        app.put_once(&path, bytes.to_vec()).await.unwrap();
    }
    let (read, at) = app.read_current().await.unwrap().unwrap();
    app.swap_current(Some(at), OLD_BRANCH, read.seq + 1, None)
        .await
        .unwrap();
    paused.resume.notify_one();
    collector.await.unwrap().unwrap();
    // `current` names OLD_BRANCH, and all of it is there.
    let now = app.current().await.unwrap().unwrap();
    assert_eq!(now.version, OLD_BRANCH);
    let manifest = app.manifest(OLD_BRANCH).await.unwrap();
    assert_eq!(manifest.previous.as_deref(), Some("v5"));
    for class in manifest.classes.keys() {
        assert!(
            app.get(&format!("{OLD_BRANCH}/{class}.wasm"))
                .await
                .unwrap()
                .is_some(),
            "{class}.wasm of the current version is gone"
        );
    }
    let deleted = paused.deleted.lock().unwrap().clone();
    assert!(reached, "the pass deleted nothing: {deleted:?}");
    assert!(
        deleted.iter().all(|k| !k.contains(OLD_BRANCH)),
        "{deleted:?}"
    );
}

/// A directory holding anything a deploy does not write directly
/// under it, an orphan whose manifest cannot be read, and an app with
/// nothing deployed: never deleted.
#[tokio::test]
async fn unfamiliar_directories_are_kept() {
    let (store, app) = lineage(3).await;
    version_dir(&store, STRANDED, Some(Some(GONE))).await;
    put(&store, &format!("apps/acme/shop/{STRANDED}/deeper/x"), "x").await;
    version_dir(&store, FIRST, None).await;
    put(
        &store,
        &format!("apps/acme/shop/{FIRST}/manifest"),
        "wasmkeep-manifest 9\n",
    )
    .await;
    let before = versions(&store).await;
    let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
    assert_eq!(
        app.collect_orphans_at(Duration::ZERO, later, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(versions(&store).await, before);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    version_dir(&store, STRANDED, Some(Some(GONE))).await;
    let empty = AppRef::new(Arc::clone(&store), "", "acme", "shop");
    assert_eq!(
        empty
            .collect_orphans_at(Duration::ZERO, later, None)
            .await
            .unwrap(),
        0
    );
    assert!(present(&versions(&store).await, STRANDED));
}

/// #563: the lineage rule reads the app again before each object it
/// deletes, not once per version: a tombstone or a restore fence
/// written while it deletes a version's objects stops it at the next
/// one, and a pass that finds either plans nothing, orphans included.
/// Each larger than a record, as a restore's journal can be: told by
/// its presence, never an error.
#[tokio::test]
async fn a_tombstone_or_a_restore_fence_stops_a_pass_at_its_next_delete() {
    let body = "x".repeat(200_000);
    for marker in ["deleted", "restoring"] {
        let (fixture, _) = lineage(7).await;
        let paused = PausedDelete::default();
        paused
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        for key in versions(&fixture).await {
            let path = object_store::path::Path::from(key);
            let bytes = fixture.get(&path).await.unwrap().bytes().await.unwrap();
            paused.inner.put(&path, bytes.into()).await.unwrap();
        }
        let store: Arc<dyn ObjectStore> = Arc::new(paused.clone());
        let collector = tokio::spawn({
            let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
            async move { app.collect_versions(5, Duration::ZERO).await }
        });
        tokio::time::timeout(Duration::from_secs(5), paused.reached.notified())
            .await
            .expect("the pass deletes v0");
        put(&store, &format!("apps/acme/shop/{marker}"), &body).await;
        paused.resume.notify_one();
        assert_eq!(collector.await.unwrap().unwrap(), 0, "{marker}");
        assert_eq!(
            paused.deleted.lock().unwrap().clone(),
            vec!["apps/acme/shop/v0/manifest".to_owned()],
            "{marker}"
        );
        assert!(
            versions(&store)
                .await
                .contains(&"apps/acme/shop/v0/counter.wasm".to_owned())
        );
        // A pass that starts with the marker there deletes nothing.
        let (store, app) = lineage(7).await;
        version_dir(&store, STRANDED, Some(Some(GONE))).await;
        put(&store, &format!("apps/acme/shop/{marker}"), &body).await;
        let before = versions(&store).await;
        let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
        assert_eq!(
            app.collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, before, "{marker}");
    }
}

/// What [`Faulty`] does to the first delete it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Answered 503 Service Unavailable.
    Unavailable,
    /// Never answered.
    Hangs,
    /// Never answered, and the machine is suspended for a minute
    /// while it is pending: the wall clock moves, the monotonic one
    /// does not.
    HangsAcrossSuspend,
}

/// How long each read of the restore fence takes through [`Faulty`]
/// (paused clock): within [`WATCH_BUDGET`], so that a budget counted
/// from the delete rather than from the read's sending shows.
const READ_TAKES: Duration = Duration::from_millis(1500);

/// The collector's client of a bucket (no retries, as
/// [`AppRef::with_collector_store`] is given): its first delete
/// meets `fault`, after `app delete` has written the app's tombstone
/// if `tombstone`. Every delete sent is recorded, with when it was
/// sent and, if it was given up, when.
#[derive(Debug, Clone)]
struct Faulty {
    inner: Arc<dyn ObjectStore>,
    fault: Arc<std::sync::Mutex<Option<Fault>>>,
    tombstone: bool,
    sent: Arc<std::sync::Mutex<Vec<(String, tokio::time::Instant)>>>,
    given_up: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
}

impl Faulty {
    fn new(inner: &Arc<dyn ObjectStore>, fault: Fault, tombstone: bool) -> Self {
        Self {
            inner: Arc::clone(inner),
            fault: Arc::new(std::sync::Mutex::new(Some(fault))),
            tombstone,
            sent: Arc::default(),
            given_up: Arc::default(),
        }
    }

    fn sent(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|(k, _)| k.clone())
            .collect()
    }
}

impl std::fmt::Display for Faulty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "faulty bucket")
    }
}

/// Records when the delete it is dropped with was given up.
struct OnDrop(Option<Arc<std::sync::Mutex<Option<tokio::time::Instant>>>>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        if let Some(at) = self.0.take() {
            *at.lock().unwrap() = Some(tokio::time::Instant::now());
        }
    }
}

#[async_trait::async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if p.as_ref().ends_with("/restoring") {
            tokio::time::sleep(READ_TAKES).await;
        }
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        let this = self.clone();
        futures_util::StreamExt::boxed(futures_util::StreamExt::then(paths, move |p| {
            let this = this.clone();
            async move {
                let p = p?;
                this.sent
                    .lock()
                    .unwrap()
                    .push((p.to_string(), tokio::time::Instant::now()));
                let fault = this.fault.lock().unwrap().take();
                if fault.is_some() && this.tombstone {
                    put(&this.inner, "apps/acme/shop/deleted", "{}").await;
                }
                match fault {
                    Some(Fault::Unavailable) => Err(object_store::Error::Generic {
                        store: "faulty",
                        source: "503 Service Unavailable".into(),
                    }),
                    Some(fault @ (Fault::Hangs | Fault::HangsAcrossSuspend)) => {
                        let _given_up = OnDrop(Some(Arc::clone(&this.given_up)));
                        if fault == Fault::HangsAcrossSuspend {
                            WALL_AHEAD.with(|a| a.set(a.get() + Duration::from_secs(60)));
                        }
                        std::future::pending().await
                    }
                    None => {
                        this.inner.delete(&p).await?;
                        Ok(p)
                    }
                }
            }
        }))
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

/// The lineage `v0` to `v6`, `v0` beyond the five kept: collected
/// through [`Faulty`], the collector's client, whose first delete
/// meets `fault`.
async fn collect_with(
    fault: Fault,
    tombstone: bool,
) -> (Arc<dyn ObjectStore>, Faulty, Result<usize, DeployError>) {
    let (store, _) = lineage(7).await;
    let faulty = Faulty::new(&store, fault, tombstone);
    let app = AppRef::new(Arc::new(faulty.clone()), "", "acme", "shop")
        .with_collector_store(Arc::new(faulty.clone()));
    let deletes = faulty;
    let result = tokio::time::timeout(
        Duration::from_secs(600),
        app.collect_versions(5, Duration::ZERO),
    )
    .await
    .expect("the pass ends");
    (store, deletes, result)
}

/// #577: a delete answered 503 is not resent by the client (it has no
/// retries) but by the pass, behind a fresh read of the app: a
/// tombstone written before that read stops it, and no second delete
/// is sent. Without the tombstone, the pass sends it again and goes on.
#[tokio::test(start_paused = true)]
async fn a_delete_answered_503_is_sent_again_only_behind_a_fresh_read() {
    let (store, deletes, result) = collect_with(Fault::Unavailable, true).await;
    assert_eq!(result.unwrap(), 0);
    assert_eq!(
        deletes.sent(),
        vec!["apps/acme/shop/v0/manifest".to_owned()]
    );
    assert!(
        versions(&store)
            .await
            .contains(&"apps/acme/shop/v0/manifest".to_owned())
    );

    let (store, deletes, result) = collect_with(Fault::Unavailable, false).await;
    assert_eq!(result.unwrap(), 1);
    assert_eq!(
        deletes.sent(),
        vec![
            "apps/acme/shop/v0/manifest".to_owned(),
            "apps/acme/shop/v0/manifest".to_owned(),
            "apps/acme/shop/v0/counter.wasm".to_owned(),
        ]
    );
    assert!(!present(&versions(&store).await, "v0"));
}

/// #577: a delete with no answer is given up [`DELETE_BUDGET`] after
/// the sending of the read before it, whatever the client's own
/// timeout; like a failed one, it is sent again only behind a fresh
/// read, which a tombstone written meanwhile stops.
#[tokio::test(start_paused = true)]
async fn a_delete_over_its_budget_is_given_up_and_sent_again_only_behind_a_fresh_read() {
    let (store, deletes, result) = collect_with(Fault::Hangs, true).await;
    assert_eq!(result.unwrap(), 0);
    assert_eq!(
        deletes.sent(),
        vec!["apps/acme/shop/v0/manifest".to_owned()]
    );
    let sent = deletes.sent.lock().unwrap()[0].1;
    let given_up = deletes.given_up.lock().unwrap().expect("given up");
    // The read before it was sent `READ_TAKES` before the delete.
    let taken = given_up - sent;
    assert!(
        taken + READ_TAKES <= DELETE_BUDGET + BUDGET_CHECK,
        "{taken:?}"
    );
    assert!(taken + READ_TAKES >= DELETE_BUDGET, "{taken:?}");
    assert!(
        versions(&store)
            .await
            .contains(&"apps/acme/shop/v0/manifest".to_owned())
    );

    let (store, deletes, result) = collect_with(Fault::Hangs, false).await;
    assert_eq!(result.unwrap(), 1);
    assert_eq!(deletes.sent().len(), 3, "{:?}", deletes.sent());
    assert!(!present(&versions(&store).await, "v0"));
}

/// #577: a pending delete is given up by the wall clock too: a suspend
/// while it is pending, which the monotonic clock does not count,
/// spends its budget, and the next check gives it up.
#[tokio::test(start_paused = true)]
async fn a_suspend_while_a_delete_is_pending_gives_it_up() {
    let (_, deletes, result) = collect_with(Fault::HangsAcrossSuspend, true).await;
    assert_eq!(result.unwrap(), 0);
    assert_eq!(
        deletes.sent(),
        vec!["apps/acme/shop/v0/manifest".to_owned()]
    );
    let sent = deletes.sent.lock().unwrap()[0].1;
    let given_up = deletes.given_up.lock().unwrap().expect("given up");
    assert!(given_up - sent <= BUDGET_CHECK, "{:?}", given_up - sent);
}

/// A bucket whose reads of the restore fence set this thread's wall
/// clock a minute ahead, as a suspend of the machine during the read
/// would: the monotonic clock does not see it.
#[derive(Debug, Clone)]
struct Suspends(Arc<dyn ObjectStore>);

impl std::fmt::Display for Suspends {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "suspending bucket")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Suspends {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if p.as_ref().ends_with("/restoring") {
            WALL_AHEAD.with(|a| a.set(a.get() + Duration::from_secs(60)));
        }
        self.0.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.0.delete_stream(paths)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.0.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(a, b, o).await
    }
}

/// #577: a read of the app counts as slow by the wall clock too (the
/// monotonic clock stops across a suspend): no delete follows it.
#[tokio::test]
async fn a_read_slow_by_the_wall_clock_alone_stops_the_pass() {
    let (store, _) = lineage(7).await;
    let before = versions(&store).await;
    let app = AppRef::new(Arc::new(Suspends(Arc::clone(&store))), "", "acme", "shop");
    assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
    assert_eq!(versions(&store).await, before);
}

/// Time since a [`Stamp`] is the longer of the two clocks; a wall
/// clock that went back spends it all. The pass's deadline uses the
/// same rule.
#[test]
fn time_since_counts_the_longer_clock() {
    let (s, m) = (Duration::from_secs(1), Duration::from_millis(1));
    assert_eq!(by_both(s, Some(m)), s);
    assert_eq!(by_both(m, Some(s)), s);
    assert_eq!(by_both(m, None), Duration::MAX);
    let start = Stamp::now();
    assert!(!expired(start));
    WALL_AHEAD.with(|a| a.set(PASS_BUDGET));
    assert!(expired(start));
    assert!(start.elapsed() > SEND_BY);
    WALL_AHEAD.with(|a| a.set(Duration::ZERO));
}

#[test]
fn only_generated_ids_are_collected_outside_the_lineage() {
    assert!(is_generated_id("a6d0b3dd3883b630"));
    for bad in [
        "v7",
        "current",
        "secrets",
        "_assets",
        "deleted",
        "A6D0B3DD3883B630",
        "a6d0b3dd3883b63",
        "a6d0b3dd3883b6300",
        "g6d0b3dd3883b630",
    ] {
        assert!(!is_generated_id(bad), "{bad:?}");
    }
}

#[tokio::test]
async fn collecting_old_versions_keeps_a_previous_versions_job_rules() {
    let (store, app) = lineage(3).await;
    let fixture = include_str!("../../../../../scripts/mixed-version/manifest-11");
    let previous = fixture.replace("class counter", "previous v0\nclass counter");
    put(&store, "apps/acme/shop/v1/manifest", &previous).await;
    assert_eq!(app.collect_versions(1, Duration::ZERO).await.unwrap(), 1);
    assert_eq!(app.manifest("v1").await.unwrap().format(), previous);
}
