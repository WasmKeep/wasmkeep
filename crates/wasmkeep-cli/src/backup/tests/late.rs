//! Requests that get no answer in time, and what they leave on their way: a
//! slow link, and writes that land late (#934).
use super::parallel::*;
use super::*;
use object_store::client::{HttpError, HttpErrorKind};
use object_store::memory::InMemory;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use wasmkeep_server::settle::Settle;

const LATE: Duration = Duration::from_secs(40);

fn no_answer<T>(kind: HttpErrorKind) -> object_store::Result<T> {
    Err(object_store::Error::Generic {
        store: "test",
        source: Box::new(HttpError::new(kind, std::io::Error::other("no answer"))),
    })
}

/// A bucket where the `nth` mutation (PUT or DELETE) gets no answer and
/// lands `LATE` later, less a millisecond.
#[derive(Debug)]
struct LateStore {
    inner: Store,
    count: AtomicUsize,
    nth: usize,
    /// The client sent it again by itself, and that was answered: the
    /// command hears of it here only.
    again: Option<Arc<Settle>>,
    reached: AtomicBool,
    landed: Arc<AtomicBool>,
    /// The fence was removed while a write before it could still land.
    opened_early: AtomicBool,
    what: Mutex<String>,
}
impl std::fmt::Display for LateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("late bucket")
    }
}
impl LateStore {
    fn new(inner: &Store, nth: usize, again: Option<&Arc<Settle>>) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            count: AtomicUsize::new(0),
            nth,
            again: again.cloned(),
            reached: AtomicBool::new(false),
            landed: Arc::new(AtomicBool::new(false)),
            opened_early: AtomicBool::new(false),
            what: Mutex::default(),
        })
    }

    /// Runs a mutation, or loses it if it is the one: whether to answer it.
    async fn mutate(&self, what: String, write: impl Future<Output = ()> + Send + 'static) -> bool {
        let n = self.count.fetch_add(1, Ordering::SeqCst);
        if n != self.nth {
            let landing =
                self.reached.load(Ordering::SeqCst) && !self.landed.load(Ordering::SeqCst);
            if landing && what == "DELETE apps/acme/shop/restoring" {
                self.opened_early.store(true, Ordering::SeqCst);
            }
            return true;
        }
        self.reached.store(true, Ordering::SeqCst);
        *self.what.lock().unwrap() = what;
        let landed = self.landed.clone();
        tokio::spawn(async move {
            tokio::time::sleep(LATE - Duration::from_millis(1)).await;
            write.await;
            landed.store(true, Ordering::SeqCst);
        });
        let Some(settle) = &self.again else {
            return false;
        };
        // The attempt the client gave up, as its HTTP layer records it.
        let client = object_store::client::HttpClient::new(NoAnswer);
        let client = wasmkeep_server::settle::observe(client, settle.clone());
        let mut request = object_store::client::HttpRequest::new(Vec::new().into());
        *request.method_mut() = "PUT".parse().unwrap();
        client.execute(request).await.unwrap_err();
        true
    }
}
#[derive(Debug)]
struct NoAnswer;
#[async_trait::async_trait]
impl object_store::client::HttpService for NoAnswer {
    async fn call(
        &self,
        _: object_store::client::HttpRequest,
    ) -> Result<object_store::client::HttpResponse, HttpError> {
        Err(HttpError::new(
            HttpErrorKind::Interrupted,
            std::io::Error::other("no answer"),
        ))
    }
}
#[async_trait::async_trait]
impl ObjectStore for LateStore {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let write = {
            let (inner, key) = (self.inner.clone(), key.clone());
            let (payload, opts) = (payload.clone(), opts.clone());
            async move { drop(inner.put_opts(&key, payload, opts).await) }
        };
        if self.mutate(format!("PUT {key}"), write).await {
            self.inner.put_opts(key, payload, opts).await
        } else {
            no_answer(HttpErrorKind::Decode)
        }
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        unreachable!("through Shared")
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unreachable!()
    }
}
/// [`LateStore`] behind an `Arc`, which its deletions outlive.
#[derive(Debug)]
struct Shared(Arc<LateStore>);
impl std::fmt::Display for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
#[async_trait::async_trait]
impl ObjectStore for Shared {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(key, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        key: &Key,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(key, opts).await
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        let store = self.0.clone();
        keys.then(move |key| {
            let store = store.clone();
            async move {
                let key = key?;
                let write = {
                    let (inner, key) = (store.inner.clone(), key.clone());
                    async move { drop(inner.delete(&key).await) }
                };
                if !store.mutate(format!("DELETE {key}"), write).await {
                    return no_answer(HttpErrorKind::Decode);
                }
                store.inner.delete(&key).await?;
                Ok(key)
            }
        })
        .boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, opts).await
    }
}

async fn restore_late(
    args: &Restore,
    archive: &Store,
    target: &Store,
    settle: Arc<Settle>,
) -> anyhow::Result<()> {
    restore::execute_settled(args, archive, "", None, target, "", LATE, settle).await
}

/// Loses each mutation of a restore in turn. One the client sent again by
/// itself (`again`) must leave the restore as if nothing had happened, and
/// be over before the app opens. One that failed must leave a bucket that
/// resumes, aborts or is undone, whenever it lands within its time.
async fn late_everywhere(in_place: bool, then: Then, again: bool, on_archive: bool) {
    let app = App::new().await;
    let live = app.moved_on().await;
    let live = in_place.then_some(&live);
    let whole = reference(&app, live).await;
    let before = match live {
        Some(live) => contents(&dynamic(live)).await,
        None => BTreeMap::new(),
    };
    let mut tried = 0;
    for nth in 0.. {
        let archive = dynamic(&Arc::new(app.archive.fork()));
        let target = dynamic(&Arc::new(live.map_or_else(InMemory::new, |l| l.fork())));
        let settle = Settle::new();
        let lost = if on_archive { &archive } else { &target };
        let late = LateStore::new(lost, nth, again.then_some(&settle));
        let shared: Store = Arc::new(Shared(late.clone()));
        let args = app.args(in_place);
        let result = if on_archive {
            restore_late(&args, &shared, &target, settle).await
        } else {
            restore_late(&args, &archive, &shared, settle).await
        };
        if !late.reached.load(Ordering::SeqCst) {
            result.unwrap();
            break;
        }
        tried += 1;
        let at = format!("mutation {nth}, {}", late.what.lock().unwrap());
        tokio::time::sleep(LATE * 2).await;
        assert!(late.landed.load(Ordering::SeqCst), "{at}");
        assert!(
            !late.opened_early.load(Ordering::SeqCst),
            "{at}: opened early"
        );
        orders_hold(&target, &whole, in_place, &at).await;
        if again {
            result.unwrap_or_else(|e| panic!("{at}: {e:#}"));
            assert_eq!(contents(&target).await, whole, "{at}");
            continue;
        }
        clear_locks(&archive, &target).await;
        let next = match go_on(&app, in_place, then, &target).await {
            Some(next) => next,
            None => continue,
        };
        restore_late(&next, &archive, &target, Settle::new())
            .await
            .unwrap_or_else(|e| panic!("{at}: {e:#}"));
        ended(then, &contents(&target).await, &whole, &before, &at);
    }
    assert!(tried > 8, "{tried}");
}

#[tokio::test(start_paused = true)]
async fn a_write_sent_again_changes_nothing_and_is_over_before_the_app_opens() {
    late_everywhere(false, Then::Resume, true, false).await;
}
#[tokio::test(start_paused = true)]
async fn an_in_place_write_sent_again_changes_nothing_and_is_over_before_the_app_opens() {
    late_everywhere(true, Then::Resume, true, false).await;
}
#[tokio::test(start_paused = true)]
async fn a_lost_write_that_lands_late_leaves_a_restore_to_resume() {
    late_everywhere(false, Then::Resume, false, false).await;
}
#[tokio::test(start_paused = true)]
async fn a_lost_write_that_lands_late_leaves_a_restore_to_abort() {
    late_everywhere(false, Then::Abort, false, false).await;
}
#[tokio::test(start_paused = true)]
async fn a_lost_write_that_lands_late_leaves_an_in_place_restore_to_resume() {
    late_everywhere(true, Then::Resume, false, false).await;
}
#[tokio::test(start_paused = true)]
async fn a_lost_write_that_lands_late_leaves_an_in_place_restore_to_undo() {
    late_everywhere(true, Then::Undo, false, false).await;
}
#[tokio::test(start_paused = true)]
async fn a_lost_archive_write_that_lands_late_leaves_a_restore_to_resume() {
    late_everywhere(true, Then::Resume, false, true).await;
}

/// An uplink the PUTs under way share, each given up after 30 s as the S3
/// client does; one given up does not land.
#[derive(Debug)]
struct Uplink {
    bytes_per_second: u64,
    now: AtomicUsize,
    given_up: AtomicUsize,
}
#[derive(Debug)]
struct SlowStore {
    inner: Store,
    link: Arc<Uplink>,
}
impl std::fmt::Display for SlowStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("bucket on a slow link")
    }
}
impl Uplink {
    async fn send(&self, bytes: u64) -> bool {
        const TICK: Duration = Duration::from_millis(100);
        self.now.fetch_add(1, Ordering::SeqCst);
        let (mut left, mut ticks) = (bytes * 10, 0);
        while left > 0 && ticks < 300 {
            tokio::time::sleep(TICK).await;
            let share = self.bytes_per_second / self.now.load(Ordering::SeqCst) as u64;
            left = left.saturating_sub(share.max(1));
            ticks += 1;
        }
        self.now.fetch_sub(1, Ordering::SeqCst);
        if left > 0 {
            self.given_up.fetch_add(1, Ordering::SeqCst);
        }
        left == 0
    }
}
#[async_trait::async_trait]
impl ObjectStore for SlowStore {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.link.send(payload.content_length() as u64).await {
            self.inner.put_opts(key, payload, opts).await
        } else {
            no_answer(HttpErrorKind::Timeout)
        }
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(keys)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unreachable!()
    }
}

/// On a link where each object passes within 30 s only when it is alone, the
/// restore ends, in place with its undo run too, as one that sends one object
/// at a time does; and it stops trying several.
async fn ends_on_a_slow_link(in_place: bool) {
    const MIB: usize = 1 << 20;
    let source = Arc::new(InMemory::new());
    let app = App::of(source, async |store, storage| {
        for name in ["one", "two", "three"] {
            let mut db = storage.open("counter", name).unwrap();
            db.exec("CREATE TABLE b(b BLOB)", &[]).unwrap();
            db.exec("INSERT INTO b VALUES(randomblob(7340032))", &[])
                .unwrap();
            db.start_capture().unwrap();
            let bytes = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
            let path = format!("state/acme/shop/actors/counter/{name}/{}", segment(1));
            put(store, &path, bytes, false).await.unwrap();
        }
        for n in 0..12u8 {
            // Bytes that differ from file to file, so none is stored once
            // for all.
            let size = if n % 3 == 0 { 8 * MIB } else { 5 * MIB };
            let mut bytes = vec![n; size];
            bytes[..8].copy_from_slice(&u64::from(n).to_be_bytes());
            let name = format!("big{n}");
            put_file(store, &fresh_epoch(), "_front/main/0", &name, &bytes, "a/b").await;
        }
    })
    .await;
    let live = in_place.then(|| app.source.clone());
    let whole = reference(&app, live.as_ref()).await;
    let link = Arc::new(Uplink {
        // 8 MiB in 28 s: two at once already take too long.
        bytes_per_second: 8 * MIB as u64 / 28,
        now: AtomicUsize::new(0),
        given_up: AtomicUsize::new(0),
    });
    let slow = |inner: Store| -> Store {
        Arc::new(SlowStore {
            inner,
            link: link.clone(),
        })
    };
    let target = Arc::new(live.map_or_else(InMemory::new, |l| l.fork()));
    let archive = slow(dynamic(&Arc::new(app.archive.fork())));
    restore_late(
        &app.args(in_place),
        &archive,
        &slow(dynamic(&target)),
        Settle::new(),
    )
    .await
    .unwrap();
    assert_eq!(contents(&dynamic(&target)).await, whole);
    let given_up = link.given_up.load(Ordering::SeqCst);
    assert!((1..=20).contains(&given_up), "{given_up} given up");
}

#[tokio::test(start_paused = true)]
async fn a_restore_ends_on_a_link_that_carries_one_object_at_a_time() {
    ends_on_a_slow_link(false).await;
}
#[tokio::test(start_paused = true)]
async fn an_in_place_restore_ends_on_a_link_that_carries_one_object_at_a_time() {
    ends_on_a_slow_link(true).await;
}

/// The S3 client itself: it gives up a create after its time and does not
/// send it again. The restore does, and ends.
#[tokio::test]
async fn a_put_the_s3_client_gives_up_is_sent_again() {
    let app = App::new().await;
    let whole = reference(&app, None).await;
    let target = s3::S3::start("target", "us-east-1").await;
    target.stall_next_put("state/acme/shop/actors/counter/dave/");
    let settle = Settle::new();
    let mut settings = target.settings();
    settings.push(("AWS_TIMEOUT".into(), "1 second".into()));
    let opened = configured_settled(
        "s3://target",
        &Settings::of(settings),
        None,
        Some(settle.clone()),
    );
    restore::execute_settled(
        &app.args(false),
        &dynamic(&app.archive),
        "",
        None,
        &opened.unwrap().0,
        "",
        Duration::ZERO,
        settle.clone(),
    )
    .await
    .unwrap();
    assert_eq!(settle.timed_out(), 1);
    assert_eq!(contents(&target.store).await, whole);
}

/// Two entries of one file: which one a restore would write last is not
/// said, so neither is written.
#[tokio::test]
async fn a_manifest_that_names_a_file_twice_is_refused() {
    let store: Store = Arc::new(InMemory::new());
    let entry = json!({"rel": "_front/main/0/a", "sha256": digest(b"a"), "size": 1});
    let path = "runs/one/files/acme/shop/00000000";
    for (entries, refused) in [(json!([entry]), false), (json!([entry, entry]), true)] {
        let hash = json_put(&store, path, &entries, true).await.unwrap();
        let app = json!({"run": "one", "app": "acme/shop", "file_count": entries.as_array().unwrap().len(),
            "files": [{"key": path, "sha256": hash}]});
        let read = files::entries(&store, "", &app).await;
        assert_eq!(read.is_err(), refused, "{read:?}");
        if let Err(e) = read {
            assert!(e.to_string().contains("duplicate file"), "{e}");
        }
    }
}

/// `--abort` of a restore that died in its copy, each of its own mutations
/// sent twice (`again`) or lost: the emptied root opens only once no
/// deletion can land on what a node writes there next.
async fn late_abort(again: bool) {
    let app = App::new().await;
    let archive = dynamic(&app.archive);
    let begun = Arc::new(InMemory::new());
    let args = app.args(false);
    let mut stop = 0;
    // A restore dead with some of the deploy written, the last of its steps.
    while !keys_of(&dynamic(&begun))
        .await
        .iter()
        .any(|k| k.ends_with("/v2/manifest"))
    {
        stop += 1;
        let target = dynamic(&begun);
        for path in keys_of(&target).await {
            target.delete(&Key::from(path)).await.unwrap();
        }
        let traffic = Traffic::new(3, Some(stop), None, false);
        assert!(killed(&args, &archive, &target, &traffic).await.unwrap());
    }
    clear_locks(&archive, &dynamic(&begun)).await;
    let mut abort = app.args(false);
    abort.run = None;
    abort.abort = true;
    let mut deletions = 0;
    for nth in 0.. {
        let target = dynamic(&Arc::new(begun.fork()));
        let settle = Settle::new();
        let late = LateStore::new(&target, nth, again.then_some(&settle));
        let shared: Store = Arc::new(Shared(late.clone()));
        let result = restore_late(&abort, &archive, &shared, settle).await;
        if !late.reached.load(Ordering::SeqCst) {
            result.unwrap();
            break;
        }
        let what = late.what.lock().unwrap().clone();
        deletions += usize::from(what.starts_with("DELETE state/"));
        let at = format!("mutation {nth}, {what}");
        assert!(
            !late.opened_early.load(Ordering::SeqCst),
            "{at}: opened early"
        );
        tokio::time::sleep(LATE).await;
        if again {
            result.unwrap_or_else(|e| panic!("{at}: {e:#}"));
        } else {
            clear_locks(&archive, &target).await;
            if go_on(&app, false, Then::Abort, &target).await.is_some() {
                restore_late(&abort, &archive, &target, Settle::new())
                    .await
                    .unwrap_or_else(|e| panic!("{at}: {e:#}"));
            }
        }
        let left = contents(&target).await;
        ended(Then::Abort, &left, &left, &left, &at);
    }
    assert!(deletions > 8, "only {deletions} deletions of state");
}

#[tokio::test(start_paused = true)]
async fn an_abort_whose_deletion_was_sent_again_opens_once_it_can_no_longer_land() {
    late_abort(true).await;
}
#[tokio::test(start_paused = true)]
async fn an_abort_whose_write_was_lost_is_run_again() {
    late_abort(false).await;
}
