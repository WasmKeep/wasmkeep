#![allow(clippy::unwrap_used)]
use super::*;
use crate::apps::{Changes, Manifest};
use crate::assets::{Bundle, Change, Content, File, Index, digest};
use futures_util::{StreamExt, stream::BoxStream};
use object_store::{memory::InMemory, path::Path, *};
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

// The bucket clock is two hours behind the workstation. Per-key ages let
// tests cross retention boundaries without sleeping or changing the host clock.
#[derive(Debug, Default, Clone)]
struct Bucket {
    inner: Arc<InMemory>,
    ages: Arc<Mutex<BTreeMap<Path, Duration>>>,
    pause: Arc<AtomicBool>,
    s3_metadata: Arc<AtomicBool>,
    fail_marker_delete: Arc<AtomicBool>,
    listed: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
    // Holds the pass after its first `_assets/content` delete has landed.
    pause_delete: Arc<AtomicBool>,
    deleted: Arc<Mutex<Vec<Path>>>,
    delete_landed: Arc<tokio::sync::Notify>,
    delete_resume: Arc<tokio::sync::Notify>,
    // Holds the next write of a version's manifest before it lands (`listed`, `resume`).
    pause_manifest: Arc<AtomicBool>,
    // Each read of the restore fence takes 3 s.
    slow_fence_read: Arc<AtomicBool>,
}
impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "test bucket")
    }
}
impl Bucket {
    fn meta(&self, mut m: ObjectMeta) -> ObjectMeta {
        m.last_modified -= Duration::from_secs(7200)
            + self
                .ages
                .lock()
                .unwrap()
                .get(&m.location)
                .copied()
                .unwrap_or_default();
        if self.s3_metadata.load(Ordering::SeqCst) {
            m.last_modified -=
                Duration::from_nanos(u64::from(m.last_modified.timestamp_subsec_nanos()));
            m.last_modified += Duration::from_millis(123);
            m.version = None;
        }
        m
    }
    fn age(&self, key: Path, seconds: u64) {
        self.ages
            .lock()
            .unwrap()
            .insert(key, Duration::from_secs(seconds));
    }
}
#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(&self, p: &Path, b: PutPayload, o: PutOptions) -> Result<PutResult> {
        if p.as_ref().ends_with("/manifest") && self.pause_manifest.swap(false, Ordering::SeqCst) {
            self.listed.notify_one();
            self.resume.notified().await;
        }
        self.ages.lock().unwrap().remove(p);
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> Result<GetResult> {
        let head = o.head;
        if self.slow_fence_read.load(Ordering::SeqCst) && p.as_ref().ends_with("/restoring") {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        let mut r = self.inner.get_opts(p, o).await?;
        r.meta = self.meta(r.meta);
        if head && self.s3_metadata.load(Ordering::SeqCst) {
            r.meta.version = Some("version-id".into());
            r.meta.last_modified = r.meta.last_modified
                - Duration::from_nanos(u64::from(r.meta.last_modified.timestamp_subsec_nanos()));
        }
        Ok(r)
    }
    fn delete_stream(
        &self,
        p: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        p.then(move |p| {
            let this = this.clone();
            async move {
                let p = p?;
                if this.fail_marker_delete.load(Ordering::SeqCst)
                    && p.as_ref().contains("_assets/deploying/")
                {
                    return Err(object_store::Error::Generic {
                        store: "test",
                        source: "marker delete failed".into(),
                    });
                }
                this.inner.delete(&p).await?;
                if p.as_ref().contains("_assets/content/") {
                    this.deleted.lock().unwrap().push(p.clone());
                    if this.pause_delete.swap(false, Ordering::SeqCst) {
                        this.delete_landed.notify_one();
                        this.delete_resume.notified().await;
                    }
                }
                Ok(p)
            }
        })
        .boxed()
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let this = self.clone();
        let pause = p.is_some_and(|p| p.as_ref().ends_with("_assets/content"))
            && self.pause.swap(false, Ordering::SeqCst);
        let stream = self.inner.list(p).map(move |r| r.map(|m| this.meta(m)));
        let this = self.clone();
        stream
            .chain(
                futures_util::stream::once(async move {
                    if pause {
                        this.listed.notify_one();
                        this.resume.notified().await;
                    }
                    None
                })
                .filter_map(std::future::ready),
            )
            .boxed()
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}
fn setup() -> (Arc<Bucket>, AppRef) {
    let store = Arc::new(Bucket::default());
    let app = AppRef::new(store.clone(), "", "acme", "shop");
    (store, app)
}
fn bundle() -> Bundle {
    let hash = digest(b"abc");
    Bundle {
        index: Index {
            files: BTreeMap::from([(
                "a.bin".into(),
                File {
                    content_type: "application/octet-stream".into(),
                    identity: Content {
                        digest: hash.clone(),
                        size: 3,
                    },
                    br: None,
                    gzip: None,
                },
            )]),
            ..Index::default()
        },
        contents: BTreeMap::from([(hash, b"abc".to_vec())]),
    }
}
async fn content(store: &Arc<Bucket>, app: &AppRef, age: u64) -> Path {
    let key = app.path(&format!("_assets/content/{}", digest(b"abc")));
    store.put(&key, b"abc".to_vec().into()).await.unwrap();
    store.age(key.clone(), age);
    key
}
async fn reference(store: &Arc<Bucket>, app: &AppRef, version: &str, current: bool) -> Path {
    let b = bundle();
    let key = app.path(&format!("_assets/index/{}", digest(&b.index.bytes())));
    store.put(&key, b.index.bytes().into()).await.unwrap();
    store.age(key.clone(), 7200);
    let mut m = Manifest::parse("wasmkeep-manifest 1\n").unwrap();
    m.assets = Some(digest(&b.index.bytes()));
    store
        .put(&app.manifest_path(version), m.format().into())
        .await
        .unwrap();
    if current {
        store
            .put(&app.path("current"), format!("{version}\n1\n").into())
            .await
            .unwrap();
    }
    key
}
#[tokio::test]
async fn unused_old_deleted_young_and_unknown_keys_kept() {
    let (s, a) = setup();
    let old = content(&s, &a, 7200).await;
    let unknown = a.path("_assets/content/not-a-digest");
    s.put(&unknown, vec![].into()).await.unwrap();
    s.age(unknown.clone(), 7200);
    assert_eq!(
        a.collect_assets(Duration::from_secs(3600)).await.unwrap(),
        1
    );
    assert!(s.head(&old).await.is_err());
    assert!(s.head(&unknown).await.is_ok());
    let young = content(&s, &a, 0).await;
    assert_eq!(
        a.collect_assets(Duration::from_secs(3600)).await.unwrap(),
        0
    );
    assert!(s.head(&young).await.is_ok());
}
#[tokio::test]
async fn every_version_including_orphan_keeps_index_and_content() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    let i = reference(&s, &a, "orphan", false).await;
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 0);
    assert!(s.head(&c).await.is_ok());
    assert!(s.head(&i).await.is_ok());
}
#[tokio::test]
async fn fresh_deploy_blocks_stale_killed_deploy_does_not() {
    let (s, a) = setup();
    s.s3_metadata.store(true, Ordering::SeqCst);
    let c = content(&s, &a, 7200).await;
    s.pause.store(true, Ordering::SeqCst);
    let ad = a.clone();
    let deploy = tokio::spawn(async move {
        let runtime = crate::test_runtime();
        ad.deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(bundle()),
                ..Changes::default()
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), s.listed.notified())
        .await
        .unwrap();
    let marker = s
        .list(Some(&a.path("_assets/deploying")))
        .try_next()
        .await
        .unwrap()
        .unwrap()
        .location;
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 0);
    assert!(s.head(&c).await.is_ok());
    deploy.abort();
    assert!(deploy.await.unwrap_err().is_cancelled());
    assert!(s.head(&marker).await.is_ok());
    s.age(marker.clone(), 3601);
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 1);
    assert!(s.head(&marker).await.is_err());
}
#[tokio::test]
async fn missing_current_index_stops_other_missing_index_names_nothing() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    let i = reference(&s, &a, "v1", true).await;
    s.delete(&i).await.unwrap();
    assert!(a.collect_assets(Duration::ZERO).await.is_err());
    assert!(s.head(&c).await.is_ok());
    s.delete(&a.path("current")).await.unwrap();
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 1);
}
#[tokio::test]
async fn unknown_manifest_stops_before_deleting_assets() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    s.put(&a.manifest_path("orphan"), "wasmkeep-manifest 99\n".into())
        .await
        .unwrap();
    assert!(a.collect_assets(Duration::ZERO).await.is_err());
    assert!(s.head(&c).await.is_ok());
}
#[tokio::test]
async fn version_collection_uses_bucket_clock_not_two_hours_fast_local_clock() {
    let (s, a) = setup();
    content(&s, &a, 0).await;
    for (v, prev) in [("v0", None), ("v1", Some("v0"))] {
        let mut m = Manifest::parse("wasmkeep-manifest 1\n").unwrap();
        m.previous = prev.map(str::to_owned);
        s.put(&a.manifest_path(v), m.format().into()).await.unwrap();
    }
    s.put(
        &a.path("current"),
        super::super::Current {
            version: "v1".into(),
            seq: 2,
            marked: false,
            rooted: false,
            trial: None,
        }
        .format()
        .into(),
    )
    .await
    .unwrap();
    assert_eq!(
        a.collect_versions(0, Duration::from_secs(3600))
            .await
            .unwrap(),
        0
    );
    assert!(s.head(&a.manifest_path("v0")).await.is_ok());
}
#[tokio::test]
async fn collection_first_forces_deploy_to_wait_then_reupload() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    s.pause.store(true, Ordering::SeqCst);
    let ac = a.clone();
    let collect = tokio::spawn(async move { ac.collect_assets(Duration::ZERO).await });
    tokio::time::timeout(Duration::from_secs(5), s.listed.notified())
        .await
        .unwrap();
    let ad = a.clone();
    let deploy = tokio::spawn(async move {
        let runtime = crate::test_runtime();
        ad.deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(bundle()),
                ..Changes::default()
            },
        )
        .await
    });
    loop {
        if s.list(Some(&a.path("_assets/deploying")))
            .try_next()
            .await
            .unwrap()
            .is_some()
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!deploy.is_finished());
    s.resume.notify_one();
    assert_eq!(collect.await.unwrap().unwrap(), 1);
    let deployed = deploy.await.unwrap().unwrap();
    assert!(s.head(&c).await.is_ok());
    let hash = a
        .manifest(&deployed.current.version)
        .await
        .unwrap()
        .assets
        .unwrap();
    assert!(a.read_assets_index(&hash).await.is_ok());
}
#[tokio::test]
async fn deploy_first_collector_deletes_nothing() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    s.pause.store(true, Ordering::SeqCst);
    let ad = a.clone();
    let deploy = tokio::spawn(async move {
        let runtime = crate::test_runtime();
        ad.deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(bundle()),
                ..Changes::default()
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), s.listed.notified())
        .await
        .unwrap();
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 0);
    s.resume.notify_one();
    deploy.await.unwrap().unwrap();
    assert!(s.head(&c).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn five_minute_deadline_keeps_candidates_and_cleans_marker() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    s.pause.store(true, Ordering::SeqCst);
    let ac = a.clone();
    let task = tokio::spawn(async move { ac.collect_assets(Duration::ZERO).await });
    tokio::time::timeout(Duration::from_secs(5), s.listed.notified())
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(300)).await;
    s.resume.notify_one();
    assert_eq!(task.await.unwrap().unwrap(), 0);
    assert!(s.head(&c).await.is_ok());
    assert!(
        s.list(Some(&a.path("_assets/collecting")))
            .try_next()
            .await
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn unused_index_deleted_but_invalid_referenced_index_stops_collection() {
    let (s, a) = setup();
    let c = content(&s, &a, 7200).await;
    let i = a.path(&format!("_assets/index/{}", digest(b"unused")));
    s.put(&i, b"unused".to_vec().into()).await.unwrap();
    s.age(i.clone(), 7200);
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 2);
    assert!(s.head(&i).await.is_err());
    assert!(s.head(&c).await.is_err());
    let c = content(&s, &a, 7200).await;
    let i = reference(&s, &a, "v1", true).await;
    s.put(&i, b"corrupt".to_vec().into()).await.unwrap();
    assert!(a.collect_assets(Duration::ZERO).await.is_err());
    assert!(s.head(&c).await.is_ok());
}
#[tokio::test]
async fn rollback_missing_index_refused_without_switching_current() {
    let (s, a) = setup();
    let runtime = crate::test_runtime();
    let first = a
        .deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(bundle()),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    a.deploy_changes(
        &runtime,
        Changes {
            assets: Change::Remove,
            ..Changes::default()
        },
    )
    .await
    .unwrap();
    let before = a.current().await.unwrap();
    let hash = a
        .manifest(&first.current.version)
        .await
        .unwrap()
        .assets
        .unwrap();
    s.delete(&a.path(&format!("_assets/index/{hash}")))
        .await
        .unwrap();
    assert!(a.rollback(false).await.is_err());
    assert_eq!(a.current().await.unwrap(), before);
}

/// The manifest of the version a rollback goes back to is taken by a DELETE that lands
/// late, before the rollback's own names the same assets. A collection in between finds
/// nobody that names them: the rollback changes nothing, instead of an app without files.
#[tokio::test]
async fn a_rollback_whose_assets_nobody_named_for_a_while_changes_nothing() {
    for taken in [true, false] {
        let (s, a) = setup();
        let runtime = crate::test_runtime();
        let with = |assets| Changes {
            assets,
            ..Changes::default()
        };
        let first = a.deploy_changes(&runtime, with(Change::Set(bundle())));
        let first = first.await.unwrap().current;
        let second = a.deploy_changes(&runtime, with(Change::Remove)).await;
        let second = second.unwrap().current;
        s.pause_manifest.store(true, Ordering::SeqCst);
        let back = a.clone();
        let rollback = tokio::spawn(async move { back.rollback(false).await });
        tokio::time::timeout(Duration::from_secs(5), s.listed.notified())
            .await
            .unwrap();
        if taken {
            s.delete(&a.manifest_path(&first.version)).await.unwrap();
        }
        let gone = a.collect_assets(Duration::ZERO).await.unwrap();
        assert_eq!(gone, if taken { 2 } else { 0 });
        s.resume.notify_one();
        let done = rollback.await.unwrap();
        let current = a.current().await.unwrap().unwrap();
        if taken {
            let why = done.unwrap_err().to_string();
            assert!(why.contains("`current` was not changed"), "{why}");
            assert_eq!(current, second);
        } else {
            assert_eq!(done.unwrap().current, current);
            let manifest = a.manifest(&current.version).await.unwrap();
            let index = a.read_assets_index(&manifest.assets.unwrap()).await;
            assert!(index.is_ok());
        }
    }
}

#[tokio::test]
async fn assets_are_collected_after_their_last_version_is_collected() {
    let (s, a) = setup();
    let runtime = crate::test_runtime();
    let first = a
        .deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(bundle()),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    a.deploy_changes(
        &runtime,
        Changes {
            assets: Change::Remove,
            ..Changes::default()
        },
    )
    .await
    .unwrap();
    // The version before the current one is kept, even when none is asked
    // for: a rollback under way copies it.
    assert_eq!(a.collect(0, Duration::ZERO).await.unwrap(), (0, 0));
    let (current, read) = a.read_current().await.unwrap().unwrap();
    let mut next = a.manifest(&current.version).await.unwrap();
    next.previous = Some(current.version);
    let id = "00000000000000d1";
    a.put_once(&format!("{id}/manifest"), next.format().into_bytes())
        .await
        .unwrap();
    a.swap_current(Some(read), id, current.seq + 1, None)
        .await
        .unwrap();
    assert_eq!(a.collect(0, Duration::ZERO).await.unwrap(), (1, 2));
    assert!(
        s.head(&a.manifest_path(&first.current.version))
            .await
            .is_err()
    );
    assert!(
        s.list(Some(&a.path("_assets")))
            .try_next()
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn review_s3_head_list_metadata_and_stale_marker() {
    let (s, a) = setup();
    s.s3_metadata.store(true, Ordering::SeqCst);
    let c = content(&s, &a, 7200).await;
    let marker = a.path("_assets/deploying/0123456789abcdef");
    s.put(&marker, vec![].into()).await.unwrap();
    s.age(marker.clone(), 7200);
    let listed = s
        .list(Some(&a.path("_assets/content")))
        .try_next()
        .await
        .unwrap()
        .unwrap();
    let head = s.head(&c).await.unwrap();
    assert_eq!(listed.version, None);
    assert_eq!(head.version.as_deref(), Some("version-id"));
    assert_ne!(listed.last_modified, head.last_modified);
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 1);
    assert!(s.head(&c).await.is_err());
    assert!(s.head(&marker).await.is_err());
}

#[tokio::test]
async fn review_marker_cleanup_failure_is_success_and_collection_explains_skip() {
    let (s, a) = setup();
    s.fail_marker_delete.store(true, Ordering::SeqCst);
    let runtime = crate::test_runtime();
    let deployed = a
        .deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(bundle()),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(a.current().await.unwrap().unwrap(), deployed.current);
    assert_eq!(a.collect(0, Duration::ZERO).await.unwrap(), (0, 0));
}

#[test]
fn review_orphan_manifest_is_named() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "apps::collect::asset_tests::every_version_including_orphan_keeps_index_and_content",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("orphan") && stderr.contains("manifest"),
        "{stderr}"
    );
}

#[test]
fn review_marker_cleanup_warning_and_collection_reason_are_reported() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "apps::collect::asset_tests::review_marker_cleanup_failure_is_success_and_collection_explains_skip", "--nocapture"])
        .output().unwrap();
    assert!(output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("warning: deploy is done"), "{stderr}");
    assert!(
        stderr.contains("assets not collected: a deploy is in progress"),
        "{stderr}"
    );
}

#[tokio::test]
async fn review_recheck_keeps_changed_etag_or_size() {
    let (s, a) = setup();
    let key = content(&s, &a, 7200).await;
    let original = s.head(&key).await.unwrap();
    for change_size in [false, true] {
        let mut candidate = original.clone();
        if change_size {
            candidate.size += 1;
        } else {
            candidate.e_tag = Some("old-etag".into());
        }
        assert_eq!(
            a.delete_candidate(&candidate, super::Stamp::now(), None)
                .await
                .unwrap(),
            Outcome::Kept
        );
        assert!(s.head(&key).await.is_ok());
    }
}

/// #576: like the version rules since #563, the asset pass reads the app
/// (`current`, the tombstone, the restore fence, the restore and recreate
/// markers) right before each delete: a tombstone or a fence written while
/// it deletes stops it at its next delete, and a pass that starts with
/// either plans nothing. Each marker larger than a record, as a restore's
/// journal can be: told by its presence, never an error.
#[tokio::test]
async fn a_tombstone_or_a_restore_fence_stops_an_asset_pass_at_its_next_delete() {
    let body = "x".repeat(200_000);
    for marker in [crate::apps::TOMBSTONE, "restoring"] {
        let (s, a) = setup();
        let mut keys = Vec::new();
        for bytes in [&b"one"[..], b"two", b"three"] {
            let key = a.path(&format!("_assets/content/{}", digest(bytes)));
            s.put(&key, bytes.to_vec().into()).await.unwrap();
            s.age(key.clone(), 7200);
            keys.push(key);
        }
        s.pause_delete.store(true, Ordering::SeqCst);
        let collector = tokio::spawn({
            let a = a.clone();
            async move { a.collect_assets(Duration::from_secs(3600)).await }
        });
        tokio::time::timeout(Duration::from_secs(5), s.delete_landed.notified())
            .await
            .expect("the pass deletes one unused object");
        s.put(&a.path(marker), body.clone().into()).await.unwrap();
        s.delete_resume.notify_one();
        collector.await.unwrap().unwrap();
        assert_eq!(s.deleted.lock().unwrap().len(), 1, "{marker}");
        let mut left = 0;
        for key in &keys {
            left += usize::from(s.head(key).await.is_ok());
        }
        assert_eq!(left, 2, "{marker}");
        // A pass that starts with the marker there deletes nothing and
        // leaves no collecting marker behind.
        assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 0);
        assert_eq!(s.deleted.lock().unwrap().len(), 1, "{marker}");
        let collecting: Vec<_> = s
            .list(Some(&a.path("_assets/collecting")))
            .try_collect()
            .await
            .unwrap();
        assert!(collecting.is_empty(), "{marker}");
    }
}

/// #576 review: a read of the app may have observed it before a tombstone
/// or a fence and still return up to a request timeout later, and the
/// delete after it may land as late again. A read slower than
/// `WATCH_BUDGET` is not followed by a delete: the pass stops.
#[tokio::test(start_paused = true)]
async fn a_slow_read_of_the_app_stops_an_asset_pass_before_its_next_delete() {
    let (s, a) = setup();
    for bytes in [&b"one"[..], b"two", b"three"] {
        let key = a.path(&format!("_assets/content/{}", digest(bytes)));
        s.put(&key, bytes.to_vec().into()).await.unwrap();
        s.age(key, 7200);
    }
    s.pause_delete.store(true, Ordering::SeqCst);
    let collector = tokio::spawn({
        let a = a.clone();
        async move { a.collect_assets(Duration::from_secs(3600)).await }
    });
    s.delete_landed.notified().await;
    s.slow_fence_read.store(true, Ordering::SeqCst);
    s.delete_resume.notify_one();
    collector.await.unwrap().unwrap();
    assert_eq!(s.deleted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn assets_collect_can_read_tzif1() {
    let (s, a) = setup();
    let old = content(&s, &a, 7200).await;
    let text = include_str!("../../../../scripts/mixed-version/manifest-11-tzif1");
    s.put(&a.manifest_path("v1"), text.into()).await.unwrap();
    s.put(&a.path("current"), "v1 1 3\n".into()).await.unwrap();
    assert_eq!(a.collect_assets(Duration::ZERO).await.unwrap(), 1);
    assert!(s.head(&old).await.is_err());
}
