//! Deletes that land late (#578, ADR 0012, amendment of 2026-12-23): a
//! collection's delete that lands at any later time never takes an object
//! of the version `current` names, wherever the collection, a rollback or a
//! deploy stops, and whatever is written again under an old id.
#![allow(clippy::unwrap_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use tokio::task::JoinHandle;

use super::super::{Current, Manifest};
use super::*;

/// One client of the bucket, which holds its request number `at` until
/// [`Self::release`]. A write or a delete is applied by the bucket whatever
/// its sender did meanwhile (gave up, or stopped): it lands late.
#[derive(Debug, Clone)]
struct Client {
    bucket: Arc<InMemory>,
    at: usize,
    sent: Arc<AtomicUsize>,
    reached: Arc<tokio::sync::Notify>,
    open: Arc<tokio::sync::watch::Sender<bool>>,
    /// The first write of `current` lands and is answered with this.
    lost: Arc<std::sync::Mutex<Option<LostAs>>>,
    /// The next reads of an object so many times say that it is absent,
    /// while a listing shows it: a store whose answers lag.
    lags: Arc<std::sync::Mutex<Option<(String, usize)>>>,
}

/// How a write whose answer was lost is answered.
#[derive(Debug, Clone, Copy)]
enum LostAs {
    Error,
    /// The client sent it again, and met itself.
    Conflict,
    /// As an error, once another deploy has replaced it.
    Replaced,
}

impl Client {
    fn new(bucket: &Arc<InMemory>, at: usize) -> Self {
        Self {
            bucket: Arc::clone(bucket),
            at,
            sent: Arc::default(),
            reached: Arc::default(),
            open: Arc::default(),
            lost: Arc::default(),
            lags: Arc::default(),
        }
    }

    fn app(&self) -> AppRef {
        AppRef::new(Arc::new(self.clone()), "", "acme", "shop")
    }

    fn release(&self) {
        self.open.send_replace(true);
    }

    async fn turn(&self) {
        if self.sent.fetch_add(1, Ordering::SeqCst) == self.at {
            self.reached.notify_one();
            let _ = self.open.subscribe().wait_for(|open| *open).await;
        }
    }

    /// Whether `task`, which uses this client, stopped at its request
    /// `at`: `false` once it ended without sending that many.
    async fn held<T>(&self, task: &mut JoinHandle<T>) -> bool {
        tokio::select! {
            biased;
            () = self.reached.notified() => true,
            _ = task => false,
        }
    }
}

impl std::fmt::Display for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "client")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Client {
    async fn put_opts(
        &self,
        p: &Path,
        b: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let (this, p) = (self.clone(), p.clone());
        tokio::spawn(async move {
            this.turn().await;
            let done = this.bucket.put_opts(&p, b, o).await?;
            if !p.as_ref().ends_with("/current") {
                return Ok(done);
            }
            let source = "the answer was lost".into();
            let lost = this.lost.lock().unwrap().take();
            if matches!(lost, Some(LostAs::Replaced)) {
                let other = Client::new(&this.bucket, NEVER).app();
                deploy(&other).await.unwrap();
            }
            match lost {
                None => Ok(done),
                Some(LostAs::Error | LostAs::Replaced) => Err(object_store::Error::Generic {
                    store: "test",
                    source,
                }),
                Some(LostAs::Conflict) => Err(object_store::Error::Precondition {
                    path: p.to_string(),
                    source,
                }),
            }
        })
        .await
        .unwrap()
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.bucket.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.turn().await;
        if let Some((key, left)) = self.lags.lock().unwrap().as_mut()
            && p.as_ref().ends_with(key.as_str())
            && *left > 0
        {
            *left -= 1;
            return Err(object_store::Error::NotFound {
                path: p.to_string(),
                source: "not yet".into(),
            });
        }
        self.bucket.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let this = self.clone();
        paths
            .then(move |p| {
                let this = this.clone();
                async move {
                    let p = p?;
                    tokio::spawn(async move {
                        this.turn().await;
                        this.bucket.delete(&p).await?;
                        Ok(p)
                    })
                    .await
                    .unwrap()
                }
            })
            .boxed()
    }
    fn list(
        &self,
        p: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        let (this, p) = (self.clone(), p.cloned());
        futures_util::stream::once(async move {
            this.turn().await;
            this.bucket.list(p.as_ref())
        })
        .flatten()
        .boxed()
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.turn().await;
        self.bucket.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &Path,
        b: &Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.turn().await;
        self.bucket.copy_opts(a, b, o).await
    }
}

const NEVER: usize = usize::MAX;

/// A bucket with the versions `v0` to `v{n-1}` (current) in a line.
async fn line(n: usize) -> Arc<InMemory> {
    let bucket = Arc::new(InMemory::new());
    let app = Client::new(&bucket, NEVER).app();
    for i in 0..n {
        let previous = i.checked_sub(1).map(|p| format!("v{p}"));
        write_version(&app, &format!("v{i}"), previous).await;
    }
    let current = Current {
        version: format!("v{}", n - 1),
        seq: n as u64,
        marked: true,
        rooted: true,
        trial: None,
    };
    app.put_once("current", current.format().into_bytes())
        .await
        .unwrap();
    bucket
}

/// The objects of the version `id`, each created or found there: also what
/// a write that lands late, or a `wasmkeep` before 0.19, puts back.
async fn write_version(app: &AppRef, id: &str, previous: Option<String>) {
    app.put_once(&format!("{id}/counter.wasm"), b"wasm".to_vec())
        .await
        .unwrap();
    app.put_once(
        &format!("{id}/manifest"),
        manifest(previous).format().into_bytes(),
    )
    .await
    .unwrap();
}

fn manifest(previous: Option<String>) -> Manifest {
    Manifest {
        zones: BTreeMap::new(),
        jobs: BTreeMap::new(),
        job_continuity: BTreeMap::new(),
        assets: None,
        previous,
        classes: BTreeMap::from([("counter".into(), "ff".into())]),
        front: None,
        access: BTreeMap::new(),
        config: BTreeMap::new(),
        requires: BTreeMap::new(),
        expire: BTreeMap::new(),
        batched: Default::default(),
        peer_held: Default::default(),
        gated: std::collections::BTreeSet::new(),
        placing: Default::default(),
        limits: Default::default(),
        connections: BTreeMap::new(),
    }
}

/// A deploy, as `AppRef::publish` does it: a new id, the manifest first,
/// then `current`.
async fn deploy(app: &AppRef) -> Result<(), DeployError> {
    let (current, read) = app.read_current().await?.unwrap();
    let id = wasmkeep_cluster::control::new_request_id();
    let manifest = manifest(Some(current.version));
    app.put_once(&format!("{id}/manifest"), manifest.format().into_bytes())
        .await?;
    app.put_once(&format!("{id}/counter.wasm"), b"wasm".to_vec())
        .await?;
    app.swap_current(Some(read), &id, current.seq + 1, None)
        .await
}

/// That all of the version `current` names is there.
async fn whole(bucket: &Arc<InMemory>, what: &str) {
    let app = Client::new(bucket, NEVER).app();
    let current = app.current().await.unwrap().unwrap().version;
    let manifest = app
        .manifest(&current)
        .await
        .unwrap_or_else(|e| panic!("{what}: current {current}: {e}"));
    let missing = app.missing_objects(&current, &manifest).await.unwrap();
    assert!(missing.is_empty(), "{what}: current {current}: {missing:?}");
}

/// Rolls back `times` times, or until one is refused; returns how many went.
async fn roll_back(bucket: &Arc<InMemory>, times: usize) -> usize {
    let app = Client::new(bucket, NEVER).app();
    for done in 0..times {
        if app.rollback(false).await.is_err() {
            return done;
        }
    }
    times
}

fn collect(client: &Client) -> JoinHandle<Result<usize, DeployError>> {
    let app = client.app();
    tokio::spawn(async move { app.collect_versions(KEEP_PREVIOUS, Duration::ZERO).await })
}

fn rollback(client: &Client) -> JoinHandle<Result<(), DeployError>> {
    let app = client.app();
    tokio::spawn(async move { app.rollback(false).await.map(drop) })
}

/// A collection stopped at each of its requests, with `during` rollbacks
/// while it is stopped and the rest of the six it takes to reach `v0`
/// after it: whether it goes on (its request lands late), or its process
/// is gone and its request lands all the same, `current` always names a
/// whole version. The five versions kept can all be rolled back to, and so
/// can `v0` while it is whole.
#[tokio::test(start_paused = true)]
async fn a_collection_stopped_anywhere_never_breaks_a_version_rolled_back_to() {
    let mut all_six = 0;
    for during in 0..=KEEP_PREVIOUS + 1 {
        for dies in [false, true] {
            for at in 0.. {
                let what = format!("request {at}, {during} rollbacks, dies: {dies}");
                let bucket = line(KEEP_PREVIOUS + 2).await;
                let client = Client::new(&bucket, at);
                let mut collection = collect(&client);
                if !client.held(&mut collection).await {
                    assert!(at > 20, "a pass sends more than {at} requests");
                    break;
                }
                let app = Client::new(&bucket, NEVER).app();
                let whole_v0 = app.manifest("v0").await.is_ok();
                let done = roll_back(&bucket, during).await;
                assert!(done >= during.min(KEEP_PREVIOUS), "{what}: {done}");
                assert!(
                    !whole_v0 || done == during,
                    "{what}: refused a whole version"
                );
                all_six += usize::from(done > KEEP_PREVIOUS);
                whole(&bucket, &what).await;
                if dies {
                    collection.abort();
                }
                client.release();
                let _ = collection.await;
                // What the bucket still held is applied.
                tokio::time::sleep(Duration::from_secs(60)).await;
                whole(&bucket, &what).await;
                roll_back(&bucket, KEEP_PREVIOUS + 1 - done).await;
                whole(&bucket, &what).await;
                let later = collect(&Client::new(&bucket, NEVER)).await;
                later.unwrap().unwrap();
                whole(&bucket, &what).await;
            }
        }
    }
    assert!(all_six > 0);
}

/// The rollback to the oldest version stopped at each of its requests,
/// beside a collection stopped at each of its own, which goes on first. The
/// rollback then goes on, or its process is gone.
#[tokio::test(start_paused = true)]
async fn a_rollback_stopped_anywhere_never_names_a_version_being_collected() {
    let (mut refused, mut went) = (0, 0);
    for collecting_at in 0.. {
        let mut ended = false;
        for (rolling_at, dies) in (0..).flat_map(|at| [(at, false), (at, true)]) {
            let what =
                format!("collection at {collecting_at}, rollback at {rolling_at}, dies: {dies}");
            let bucket = line(KEEP_PREVIOUS + 2).await;
            let collector = Client::new(&bucket, collecting_at);
            let mut collection = collect(&collector);
            if !collector.held(&mut collection).await {
                ended = true;
                break;
            }
            assert_eq!(roll_back(&bucket, KEEP_PREVIOUS).await, KEEP_PREVIOUS);
            let client = Client::new(&bucket, rolling_at);
            let mut last = rollback(&client);
            let held = client.held(&mut last).await;
            collector.release();
            let _ = collection.await.unwrap();
            if !held {
                whole(&bucket, &what).await;
                break;
            }
            // A request it sent lands either way.
            if dies {
                last.abort();
            }
            client.release();
            match last.await {
                Ok(Ok(())) => went += 1,
                Ok(Err(_)) => refused += 1,
                Err(_) => {}
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
            whole(&bucket, &what).await;
        }
        if ended {
            break;
        }
    }
    assert!(went > 0 && refused > 0, "{went} went, {refused} refused");
}

/// A rollback held at any of its requests first, then a collection held at
/// any of its own, then five other rollbacks; the first goes on, then the
/// collection's request lands. So whatever the rollback read, and in
/// whatever order, it read before the collection began.
#[tokio::test(start_paused = true)]
async fn a_rollback_that_read_before_the_collection_began_leaves_current_whole() {
    let mut ran = 0;
    for rolling_at in 0.. {
        let mut rolled = false;
        for collecting_at in 0.. {
            let what = format!("rollback at {rolling_at}, collection at {collecting_at}");
            let bucket = line(KEEP_PREVIOUS + 2).await;
            let first = Client::new(&bucket, rolling_at);
            let mut rollback = rollback(&first);
            if !first.held(&mut rollback).await {
                break;
            }
            rolled = true;
            let collector = Client::new(&bucket, collecting_at);
            let mut collection = collect(&collector);
            let held = collector.held(&mut collection).await;
            roll_back(&bucket, KEEP_PREVIOUS).await;
            first.release();
            let _ = rollback.await.unwrap();
            whole(&bucket, &what).await;
            if !held {
                break;
            }
            collector.release();
            let _ = collection.await;
            tokio::time::sleep(Duration::from_secs(60)).await;
            whole(&bucket, &what).await;
            ran += 1;
        }
        if !rolled {
            break;
        }
    }
    assert!(ran > 500, "{ran}");
}

/// A version written again under its old id, after a collection removed all
/// or some of it (a write of its deploy that lands late, a deploy before
/// 0.19 held for long): six rollbacks reach it, and a delete of it still on
/// its way lands. With one collection, held at each of its requests, or
/// with a second that removed the whole directory meanwhile.
#[tokio::test(start_paused = true)]
async fn a_version_written_again_is_rolled_back_to_as_a_copy() {
    let mut reached = 0;
    for second in [false, true] {
        for at in 0.. {
            let what = format!("request {at}, a second pass: {second}");
            let bucket = line(KEEP_PREVIOUS + 2).await;
            let app = Client::new(&bucket, NEVER).app();
            let client = Client::new(&bucket, at);
            let mut collection = collect(&client);
            if !client.held(&mut collection).await {
                break;
            }
            if second {
                let pass = collect(&Client::new(&bucket, NEVER)).await;
                pass.unwrap().unwrap();
            }
            write_version(&app, "v0", None).await;
            let went = roll_back(&bucket, KEEP_PREVIOUS + 1).await;
            assert_eq!(went, KEEP_PREVIOUS + 1, "{what}");
            reached += 1;
            client.release();
            let _ = collection.await;
            tokio::time::sleep(Duration::from_secs(60)).await;
            whole(&bucket, &what).await;
        }
    }
    assert!(reached > 50, "{reached}");
}

/// A whole collection, orphans included and with no retention, while a
/// rollback is held at each of its requests: it never takes the copy being
/// written, of the app's first version (which names no `previous`) or of
/// another, so the rollback always goes through.
#[tokio::test(start_paused = true)]
async fn a_collection_never_takes_a_copy_being_written() {
    for versions in [2, 3] {
        for at in 0.. {
            let what = format!("{versions} versions, rollback at {at}");
            let bucket = line(versions).await;
            let client = Client::new(&bucket, at);
            let mut rolled = rollback(&client);
            if !client.held(&mut rolled).await {
                assert!(at > 15, "a rollback sends more than {at} requests");
                break;
            }
            let pass = collect(&Client::new(&bucket, NEVER)).await;
            assert_eq!(pass.unwrap().unwrap(), 0, "{what}");
            client.release();
            rolled.await.unwrap().unwrap();
            whole(&bucket, &what).await;
        }
    }
}

/// The version directories with an id shaped like a generated one: here
/// (`line` names its own `v0`, `v1`, …) the copies rollbacks wrote.
async fn copies(bucket: &Arc<InMemory>) -> Vec<String> {
    let app = Client::new(bucket, NEVER).app();
    let listed = bucket.list_with_delimiter(Some(&app.path(""))).await;
    let names = listed.unwrap().common_prefixes;
    names
        .iter()
        .filter_map(|p| p.filename().map(str::to_owned))
        .filter(|id| is_generated_id(id))
        .collect()
}

/// The first request of a pass over `line(n)` whose late landing, after a
/// rollback, removes `key`.
async fn late_delete_of(n: usize, key: &str) -> usize {
    for at in 0.. {
        let bucket = line(n).await;
        let client = Client::new(&bucket, at);
        let mut pass = collect(&client);
        assert!(client.held(&mut pass).await, "no request removes {key}");
        assert_eq!(roll_back(&bucket, 1).await, 1);
        client.release();
        let _ = pass.await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        let app = Client::new(&bucket, NEVER).app();
        if !app.exists(key).await.unwrap() {
            return at;
        }
    }
    unreachable!()
}

/// The version a rollback copies loses its manifest to a delete that an old
/// pass sent, after the rollback read it: nothing in the bucket then tells
/// that the copy may become current. A new pass with no retention, held at
/// each of its requests, does not take it, before the switch or after. From
/// a line whose copied version is the app's first, and from a longer one.
#[tokio::test(start_paused = true)]
async fn a_copy_is_kept_when_the_version_it_copies_loses_its_manifest() {
    for n in [KEEP_PREVIOUS + 2, KEEP_PREVIOUS + 3] {
        let copied = format!("v{}/manifest", n - KEEP_PREVIOUS - 2);
        let old_at = late_delete_of(n, &copied).await;
        let mut ran = 0;
        'rollback: for rolling_at in 0.. {
            for collecting_at in 0.. {
                let what = format!("{n}: rollback at {rolling_at}, pass at {collecting_at}");
                let bucket = line(n).await;
                let old = Client::new(&bucket, old_at);
                let mut old_pass = collect(&old);
                assert!(old.held(&mut old_pass).await);
                assert_eq!(roll_back(&bucket, KEEP_PREVIOUS).await, KEEP_PREVIOUS);
                let before = copies(&bucket).await.len();
                let client = Client::new(&bucket, rolling_at);
                let mut rolled = rollback(&client);
                if !client.held(&mut rolled).await {
                    break 'rollback;
                }
                if copies(&bucket).await.len() == before {
                    break; // the copy is not begun
                }
                old.release();
                let _ = old_pass.await;
                tokio::time::sleep(Duration::from_secs(60)).await;
                let collector = Client::new(&bucket, collecting_at);
                let mut pass = collect(&collector);
                let held = collector.held(&mut pass).await;
                client.release();
                let _ = rolled.await.unwrap();
                whole(&bucket, &what).await;
                if !held {
                    break;
                }
                collector.release();
                let _ = pass.await;
                tokio::time::sleep(Duration::from_secs(60)).await;
                whole(&bucket, &what).await;
                ran += 1;
            }
        }
        assert!(ran > 100, "{ran}");
    }
}

/// At every request of a rollback, a directory it began has its manifest:
/// that is what tells a collection what it was made from, once the rollback
/// stopped.
#[tokio::test(start_paused = true)]
async fn a_copy_begins_with_its_manifest() {
    let mut begun = 0;
    for at in 0.. {
        let bucket = line(3).await;
        let client = Client::new(&bucket, at);
        let mut rolled = rollback(&client);
        if !client.held(&mut rolled).await {
            break;
        }
        let app = Client::new(&bucket, NEVER).app();
        for id in copies(&bucket).await {
            begun += 1;
            let manifest = app.exists(&format!("{id}/manifest")).await.unwrap();
            assert!(manifest, "request {at}: {id} has no manifest");
        }
    }
    assert!(begun > 2, "{begun}");
}

/// An object of the version a rollback copies goes at each of its requests:
/// the rollback makes a whole copy current, or fails and changes nothing.
#[tokio::test(start_paused = true)]
async fn a_rollback_whose_source_loses_an_object_changes_nothing_or_goes_through() {
    for key in ["v1/counter.wasm", "v1/manifest"] {
        let (mut went, mut failed) = (0, 0);
        for at in 0.. {
            let what = format!("{key} gone at request {at}");
            let bucket = line(3).await;
            let app = Client::new(&bucket, NEVER).app();
            let before = app.current().await.unwrap();
            let client = Client::new(&bucket, at);
            let mut rolled = rollback(&client);
            if !client.held(&mut rolled).await {
                break;
            }
            bucket.delete(&app.path(key)).await.unwrap();
            client.release();
            if rolled.await.unwrap().is_ok() {
                went += 1;
            } else {
                failed += 1;
                assert_eq!(app.current().await.unwrap(), before, "{what}");
            }
            whole(&bucket, &what).await;
        }
        assert!(
            went > 0 && failed > 0,
            "{key}: {went} went, {failed} failed"
        );
    }
}

/// The write of `current` lands and its answer is lost, as an error or as a
/// conflict with itself: the rollback reads `current`, finds the version it
/// made, and succeeds. Reported as a failure, it would be run again and go
/// two versions back.
#[tokio::test(start_paused = true)]
async fn a_rollback_whose_switch_landed_unanswered_succeeds() {
    for lost in [LostAs::Error, LostAs::Conflict] {
        let bucket = line(4).await;
        let client = Client::new(&bucket, NEVER);
        *client.lost.lock().unwrap() = Some(lost);
        let app = client.app();
        let back = app.rollback(false).await.unwrap();
        assert_eq!(back.copy_of.as_deref(), Some("v2"), "{lost:?}");
        assert_eq!(app.current().await.unwrap(), Some(back.current));
        whole(&bucket, "after the rollback").await;
    }
}

/// The switch landed unanswered, and another deploy replaced it before the
/// rollback read `current`: it says so, and not that it may still land.
#[tokio::test(start_paused = true)]
async fn a_switch_that_landed_and_was_replaced_is_said_so() {
    let bucket = line(4).await;
    let client = Client::new(&bucket, NEVER);
    *client.lost.lock().unwrap() = Some(LostAs::Replaced);
    let e = client.app().rollback(false).await.unwrap_err().to_string();
    assert!(e.contains("has replaced it since"), "{e}");
    whole(&bucket, "after both").await;
}

/// A switch another deploy won is a conflict, as it always was, not a write
/// that may still land.
#[tokio::test(start_paused = true)]
async fn a_switch_lost_to_another_deploy_is_a_conflict() {
    let mut conflicts = 0;
    for at in 0.. {
        let bucket = line(3).await;
        let client = Client::new(&bucket, at);
        let mut rolled = rollback(&client);
        if !client.held(&mut rolled).await {
            break;
        }
        let app = Client::new(&bucket, NEVER).app();
        deploy(&app).await.unwrap();
        let theirs = app.current().await.unwrap();
        client.release();
        if let Err(e) = rolled.await.unwrap() {
            assert!(matches!(e, DeployError::Conflict), "request {at}: {e}");
            assert_eq!(app.current().await.unwrap(), theirs);
            conflicts += 1;
        }
    }
    assert!(conflicts > 5, "{conflicts}");
}

/// `current` itself has no manifest: what it was made from cannot be told,
/// so nothing outside the lineage goes, whatever its age.
#[tokio::test]
async fn nothing_outside_the_lineage_goes_while_current_has_no_manifest() {
    let bucket = line(3).await;
    let app = Client::new(&bucket, NEVER).app();
    write_version(&app, "00000000000000e1", Some("00000000000000e0".into())).await;
    bucket.delete(&app.path("v2/manifest")).await.unwrap();
    let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
    let gone = app.collect_orphans_at(Duration::ZERO, later, None).await;
    assert_eq!(gone.unwrap(), 0);
    assert!(app.exists("00000000000000e1/manifest").await.unwrap());
}

/// A store whose answers lag says that the current version's manifest is
/// absent. It is not replaced: a listing shows it, and so does a second
/// read.
#[tokio::test(start_paused = true)]
async fn a_manifest_that_a_lagging_store_hides_is_not_lost() {
    use super::super::Changes;
    use super::super::lost::Lost;
    let bucket = line(3).await;
    let client = Client::new(&bucket, NEVER);
    let app = client.app();
    let current = app.current().await.unwrap().unwrap();
    let hide = |times| *client.lags.lock().unwrap() = Some(("v2/manifest".into(), times));
    hide(usize::MAX);
    let error = app.manifest("v2").await.unwrap_err();
    let lost = app.lost(&current, &error).await.unwrap().unwrap();
    assert_eq!(lost, Lost::Manifest);
    let whole_version = Changes {
        classes: Some(vec![("counter".into(), b"wasm".to_vec())]),
        access: vec![("counter".into(), "open".into())],
        ..Changes::default()
    };
    let e = app.check_replaces_lost(&current, &whole_version, &[]).await;
    assert!(e.unwrap_err().to_string().contains("answers lag"));
    hide(0);
    let e = app.still_lost(&current, &error, &lost).await;
    assert!(e.unwrap_err().to_string().contains("answers lag"));
    // Gone for good: lost.
    bucket.delete(&app.path("v2/manifest")).await.unwrap();
    app.check_replaces_lost(&current, &whole_version, &[])
        .await
        .unwrap();
    app.still_lost(&current, &error, &lost).await.unwrap();
}

/// What a rollback or a deploy that stopped anywhere left goes, and so do
/// the versions rolled back from and to, once later deploys have moved the
/// lineage past them: also after a rollback to the app's first version,
/// whose copy names no `previous`.
#[tokio::test(start_paused = true)]
async fn what_a_stopped_command_left_is_collected() {
    for versions in [2, 4] {
        for deploys in [false, true] {
            for at in 0.. {
                let bucket = line(versions).await;
                let client = Client::new(&bucket, at);
                let app = client.app();
                let mut task = if deploys {
                    tokio::spawn(async move { deploy(&app).await })
                } else {
                    rollback(&client)
                };
                let held = client.held(&mut task).await;
                task.abort();
                client.release();
                tokio::time::sleep(Duration::from_secs(60)).await;
                let app = Client::new(&bucket, NEVER).app();
                for _ in 0..KEEP_PREVIOUS + 3 {
                    deploy(&app).await.unwrap();
                    // The ids of `line` are not shaped like generated ones,
                    // which the rule outside the lineage alone takes.
                    let pass = collect(&Client::new(&bucket, NEVER)).await;
                    pass.unwrap().unwrap();
                }
                whole(&bucket, "after the deploys").await;
                let listed = bucket
                    .list_with_delimiter(Some(&app.path("")))
                    .await
                    .unwrap();
                let left: Vec<_> = listed
                    .common_prefixes
                    .iter()
                    .filter_map(|p| p.filename())
                    .filter(|id| is_generated_id(id))
                    .collect();
                assert_eq!(
                    left.len(),
                    KEEP_PREVIOUS + 1,
                    "stopped at {at} ({held}), deploys: {deploys}: {left:?}"
                );
                if !held {
                    break;
                }
            }
        }
    }
}

/// Random rollbacks, deploys and collections, each command held at any of
/// its requests for any time, or gone there, and versions written again
/// under their old ids: at every moment `current` names a whole version.
#[tokio::test(start_paused = true)]
async fn random_deploys_rollbacks_and_collections_leave_current_whole() {
    let mut deepest = 0;
    for seed in 0..400_u64 {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut pick = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            usize::try_from(state >> 33).unwrap() % below
        };
        let bucket = line(KEEP_PREVIOUS + 3).await;
        let app = Client::new(&bucket, NEVER).app();
        let mut seen: Vec<(String, Option<String>)> = Vec::new();
        let mut held: Vec<(Client, tokio::task::AbortHandle)> = Vec::new();
        for step in 0..60 {
            let current = app.current().await.unwrap().unwrap().version;
            let previous = app.manifest(&current).await.unwrap().previous;
            seen.push((current, previous));
            match pick(12) {
                0 | 1 => deploy(&app).await.unwrap(),
                2..=5 => deepest = deepest.max(roll_back(&bucket, 1 + pick(8)).await),
                6 | 7 => {
                    let client = Client::new(&bucket, pick(80));
                    let mut task = collect(&client);
                    if client.held(&mut task).await {
                        held.push((client, task.abort_handle()));
                    }
                }
                8 => {
                    let client = Client::new(&bucket, pick(35));
                    let mut task = rollback(&client);
                    if client.held(&mut task).await {
                        held.push((client, task.abort_handle()));
                    }
                }
                9 => {
                    let client = Client::new(&bucket, pick(4));
                    let app = client.app();
                    let mut task = tokio::spawn(async move { deploy(&app).await });
                    if client.held(&mut task).await {
                        held.push((client, task.abort_handle()));
                    }
                }
                10 => {
                    let (id, previous) = seen[pick(seen.len())].clone();
                    write_version(&app, &id, previous).await;
                }
                _ if held.is_empty() => {}
                _ => {
                    let (client, task) = held.swap_remove(pick(held.len()));
                    if pick(2) == 0 {
                        task.abort();
                    }
                    client.release();
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            }
            whole(&bucket, &format!("seed {seed}, step {step}")).await;
        }
        for (client, _) in held {
            client.release();
            tokio::time::sleep(Duration::from_secs(60)).await;
            whole(&bucket, &format!("seed {seed}, at the end")).await;
        }
    }
    assert!(deepest > KEEP_PREVIOUS, "no walk past the versions kept");
}
