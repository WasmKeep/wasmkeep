//! A bucket wrapper that counts requests by operation, key family and
//! outcome for `wasmkeep_bucket_requests_total`. Every bucket access of a node goes
//! through it: leases, heartbeats, the alarm index, replication, restore and
//! the deployed app it follows.
//!
//! One call is one count, under the family of its key (a listing: of its
//! prefix; a copy or rename: of its source), from the fixed set
//! [`FAMILIES`] that the trace spans also use. A listing counts once however many pages the
//! store fetches (S3 returns 1,000 keys per page), and a multipart upload
//! counts once when it starts.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, UploadPart,
};

use crate::metrics::usage::BucketUsage;
use crate::metrics::{METRICS, inc};
use std::sync::atomic::Ordering::Relaxed;

// In BUCKET_OPERATIONS order.
enum Operation {
    Get,
    Head,
    Put,
    Delete,
    List,
    Copy,
    Rename,
    Multipart,
}

#[derive(Debug)]
pub(crate) struct Account {
    roots: [String; 3],
    bucket: Arc<BucketUsage>,
}

impl Account {
    pub(crate) fn new(prefix: &str, tenant: &str, app: &str) -> Arc<Self> {
        let prefix = prefix.trim_matches('/');
        let slash = if prefix.is_empty() { "" } else { "/" };
        Arc::new(Self {
            // usage/ is operator work. Counting a midnight PUT against
            // the app would start another day of work on its own.
            roots: ["apps", "state", "formats"]
                .map(|root| format!("{prefix}{slash}{root}/{tenant}/{app}")),
            bucket: Arc::clone(&crate::metrics::usage::usage(tenant, app).bucket),
        })
    }

    fn owns(&self, key: &str) -> bool {
        self.roots.iter().any(|root| {
            key.strip_prefix(root)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
    }
}

#[derive(Debug, Clone)]
enum Attribution {
    App(Arc<Account>),
    Shared,
    // Some readers (for example, an app's state keys) wrap a store
    // already counted by the cluster. Preserve the old series on both
    // wrappers. Only the innermost wrapper records usage.
    Nested,
}

impl Attribution {
    fn request(&self, key: Option<&Path>, op: Operation) -> Option<&Arc<BucketUsage>> {
        let bucket = match self {
            Self::Nested => return None,
            Self::App(a) if key.is_some_and(|key| a.owns(key.as_ref())) => &a.bucket,
            _ => &METRICS.unattributed,
        };
        inc(&bucket.calls[op as usize]);
        Some(bucket)
    }
}

pub(crate) fn for_app(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> Arc<dyn ObjectStore> {
    counted_with(
        store,
        Arc::default(),
        Some(Account::new(prefix, tenant, app)),
    )
}

/// `store`, with each request counted.
pub(crate) fn counted(store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    counted_with(store, Arc::default(), None)
}

/// [`counted`], its writes noted in `writes`.
pub(crate) fn counted_with(
    store: Arc<dyn ObjectStore>,
    writes: Arc<Writes>,
    account: Option<Arc<Account>>,
) -> Arc<dyn ObjectStore> {
    Arc::new(Counted {
        attribution: account.map_or(Attribution::Shared, Attribution::App),
        inner: store,
        writes,
    })
}

/// Keep the original request and duration series on a reader that
/// wraps an app store. The store underneath already counts usage.
pub(crate) fn nested(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(Counted {
        attribution: Attribution::Nested,
        inner,
        writes: Arc::default(),
    })
}

#[derive(Debug)]
struct Counted {
    attribution: Attribution,
    inner: Arc<dyn ObjectStore>,
    writes: Arc<Writes>,
}

/// The writes of an app's runtime that may still reach the bucket: every PUT, copy,
/// rename and DELETE through its store, whoever sent it. A clean stop asks here
/// whether the process has finished (ADR 0020, amendment of 2026-12-24).
#[derive(Debug, Default)]
pub(crate) struct Writes {
    state: std::sync::Mutex<wasmkeep_cluster::finishing::Unfinished>,
    ended: tokio::sync::Notify,
    /// The key written whatever the state, and not counted: this node's own lease.
    /// Each of its writes is conditional on the one before it, so one that lands
    /// late fails. Another node's lease is a key like any other.
    lease: std::sync::OnceLock<Path>,
}

/// The monotonic clock the writes are counted by (ms).
fn monotonic_ms() -> u64 {
    static START: std::sync::OnceLock<tokio::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(tokio::time::Instant::now);
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

impl Writes {
    fn lock(&self) -> std::sync::MutexGuard<'_, wasmkeep_cluster::finishing::Unfinished> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The node lease is at `key`.
    pub(crate) fn lease_at(&self, key: Path) {
        let _ = self.lease.set(key);
    }

    /// A write to `key` begins: refused once closed.
    fn begin(self: &Arc<Self>, key: &Path) -> Result<Writing> {
        if self.lease.get() == Some(key) {
            return Ok(Writing(None));
        }
        if !self.lock().begin() {
            return Err(object_store::Error::Generic {
                store: "wasmkeep",
                source: "this node is stopping: it writes nothing more".into(),
            });
        }
        Ok(Writing(Some(Arc::clone(self))))
    }

    /// Refuses every write from here on but the node lease's, and waits until none is
    /// under way, until `deadline` at most. True if then nothing this runtime sent can
    /// still land: none is under way, and none of the last 40 s ended
    /// without an answer.
    pub(crate) async fn finished(&self, deadline: tokio::time::Instant) -> bool {
        self.lock().close();
        loop {
            let ended = self.ended.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            let may_land = wasmkeep_cluster::removal::LATE_REQUEST_MS;
            if let Some(finished) = self.lock().finished(monotonic_ms(), may_land) {
                return finished;
            }
            if tokio::time::timeout_at(deadline, ended).await.is_err() {
                return false;
            }
        }
    }
}

/// A write under way. Dropped without [`Self::ended`], its outcome is not known.
#[must_use]
#[derive(Debug)]
struct Writing(Option<Arc<Writes>>);

impl Writing {
    fn end(&mut self, known: bool) {
        let Some(writes) = self.0.take() else {
            return;
        };
        writes.lock().end(known, monotonic_ms());
        writes.ended.notify_waiters();
    }

    /// It ended with `result`, returned as it is.
    fn ended<T>(mut self, result: Result<T>) -> Result<T> {
        self.end(answered(&result));
        result
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.end(false);
    }
}

/// Whether `result` is the bucket's own word on a write: done, or refused.
fn answered<T>(result: &Result<T>) -> bool {
    use object_store::Error as E;
    matches!(
        result,
        Ok(_)
            | Err(E::NotFound { .. }
                | E::AlreadyExists { .. }
                | E::Precondition { .. }
                | E::NotModified { .. }
                | E::PermissionDenied { .. }
                | E::Unauthenticated { .. })
    )
}

/// A multipart upload: under way from its start to the answer of its complete or
/// abort. Given up in between, its outcome is not known.
#[derive(Debug)]
struct Upload {
    bucket: Option<Arc<BucketUsage>>,
    inner: Box<dyn MultipartUpload>,
    writing: Writing,
}

#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if let Some(bucket) = &self.bucket {
            bucket
                .bytes
                .sent
                .fetch_add(data.content_length() as u64, Relaxed);
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await;
        self.writing.end(answered(&result));
        result
    }

    async fn abort(&mut self) -> Result<()> {
        let result = self.inner.abort().await;
        self.writing.end(answered(&result));
        result
    }
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

/// The outcome label. Lost races for a conditional write (`precondition`)
/// and missing objects (`not_found`) are how the lease protocol and the
/// readers work, so they are kept apart from failures (`error`).
fn status<T>(result: &Result<T>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(object_store::Error::NotFound { .. }) => "not_found",
        Err(
            object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotModified { .. },
        ) => "precondition",
        Err(_) => "error",
    }
}

fn count(operation: &str, family: &str, status: &str, took: Duration) {
    inc(&METRICS.bucket_requests.get(&[
        ("operation", operation),
        ("status", status),
        ("family", family),
    ]));
    METRICS
        .bucket_request_seconds
        .get(&[("operation", operation), ("status", status)])
        .observe(took);
}

/// `family` of `wasmkeep_bucket_requests_total` and of the `bucket` trace
/// span: what a key holds. Every value [`key_family`] returns.
pub(crate) const FAMILIES: [&str; 18] = [
    "nodes", "control", "formats", "usage", "apps", "assets", "wal", "snapshot", "history",
    "owners", "leases", "alarms", "moves", "deletes", "restores", "ended", "blobs", "other",
];

/// What a key holds, read at the place the layout puts it: the first
/// segment that is one of the bucket's roots (only the operator's prefix
/// comes before it), then the folder at its fixed depth. A tenant, app,
/// class or actor named like a family is never read as one. A listing's
/// prefix is read the same way, so a listing of a whole root or of no
/// prefix, and a delete that failed before naming its key, are `other`.
pub(crate) fn key_family(key: &str) -> &'static str {
    let mut parts = key.split('/').skip_while(|p| !ROOTS.contains(p));
    match parts.next() {
        Some("nodes") => "nodes",
        // `control/changed`, `control/drain/<node>`: the operator's
        // cluster-wide requests and their change marker.
        Some("control") => "control",
        Some("formats") => "formats",
        Some("usage") => "usage",
        // `apps/<tenant>/<app>/...`: a deploy, or its static assets.
        Some("apps") => match parts.nth(2) {
            Some("_assets") => "assets",
            _ => "apps",
        },
        // `state/<tenant>/<app>/<folder>/...`
        Some("state") => match parts.nth(2) {
            // `actors/<class>/<name>/{wal,snapshot}/...`
            Some("actors") => match parts.nth(2) {
                Some("wal") => "wal",
                Some("snapshot") => "snapshot",
                _ => "history",
            },
            Some("owners") => "owners",
            Some("leases") => "leases",
            Some("alarms") => "alarms",
            Some("moves") => "moves",
            Some("deletes") => "deletes",
            Some("restores") => "restores",
            // The ended index (ADR 0054).
            Some("ended") => "ended",
            // The files, their usage and the records of their sweeps.
            Some("blobs" | "blob-usage" | "blob-sweeps") => "blobs",
            _ => "other",
        },
        _ => "other",
    }
}
const ROOTS: [&str; 6] = ["state", "apps", "nodes", "control", "formats", "usage"];

/// Counts and times the call that began at `started`.
fn record<T>(
    operation: &str,
    family: &'static str,
    started: Instant,
    mut trace: crate::traces::Span,
    result: Result<T>,
) -> Result<T> {
    trace.attribute("outcome", status(&result));
    count(operation, family, status(&result), started.elapsed());
    result
}

/// Counts a listing once: as an error at its first failed item, otherwise
/// as ok when it ends or is dropped.
fn counted_listing<T: Send + 'static>(
    prefix: Option<&Path>,
    trace: crate::traces::Span,
    stream: BoxStream<'static, Result<T>>,
) -> BoxStream<'static, Result<T>> {
    struct Once(
        Option<&'static str>,
        Instant,
        crate::traces::Span,
        &'static str,
    );
    impl Drop for Once {
        fn drop(&mut self) {
            self.2.attribute("outcome", self.0.unwrap_or("ok"));
            count("list", self.3, self.0.unwrap_or("ok"), self.1.elapsed());
        }
    }
    let family = key_family(prefix.map_or("", |p| p.as_ref()));
    let mut once = Once(None, Instant::now(), trace, family);
    stream
        .map(move |item| {
            if once.0.is_none()
                && let Err(_) = &item
            {
                once.0 = Some(status(&item));
            }
            item
        })
        .boxed()
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let writing = self.writes.begin(location)?;
        if let Some(bucket) = self.attribution.request(Some(location), Operation::Put) {
            bucket
                .bytes
                .sent
                .fetch_add(payload.content_length() as u64, Relaxed);
        }
        let started = Instant::now();
        record(
            "put",
            key_family(location.as_ref()),
            started,
            crate::traces::bucket("put", location.as_ref()),
            writing.ended(self.inner.put_opts(location, payload, opts).await),
        )
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let writing = self.writes.begin(location)?;
        let started = Instant::now();
        let bucket = self
            .attribution
            .request(Some(location), Operation::Multipart)
            .cloned();
        let begun = record(
            "multipart",
            key_family(location.as_ref()),
            started,
            crate::traces::bucket("multipart", location.as_ref()),
            self.inner.put_multipart_opts(location, opts).await,
        );
        match begun {
            Ok(inner) => Ok(Box::new(Upload {
                inner,
                writing,
                bucket,
            })),
            // Nothing was begun that could be completed.
            Err(e) => writing.ended(Err(e)),
        }
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let operation = if options.head { "head" } else { "get" };
        let bucket = self.attribution.request(
            Some(location),
            if options.head {
                Operation::Head
            } else {
                Operation::Get
            },
        );
        let started = Instant::now();
        let mut result = record(
            operation,
            key_family(location.as_ref()),
            started,
            crate::traces::bucket(operation, location.as_ref()),
            self.inner.get_opts(location, options).await,
        )?;
        // A GET can be dropped after only part of the object was read.
        // With the optional fs feature a file is not a bucket stream.
        #[allow(irrefutable_let_patterns)]
        if operation == "get"
            && let Some(bucket) = bucket
            && let object_store::GetResultPayload::Stream(stream) = result.payload
        {
            let received = Arc::clone(&bucket.bytes.received);
            result.payload = object_store::GetResultPayload::Stream(
                stream
                    .inspect(move |item| {
                        if let Ok(bytes) = item {
                            received.fetch_add(bytes.len() as u64, Relaxed);
                        }
                    })
                    .boxed(),
            );
        }
        Ok(result)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let started = Instant::now();
        let bucket = self.attribution.request(Some(location), Operation::Get);
        let result = record(
            "get",
            key_family(location.as_ref()),
            started,
            crate::traces::bucket("get", location.as_ref()),
            self.inner.get_ranges(location, ranges).await,
        )?;
        if let Some(bucket) = bucket {
            bucket
                .bytes
                .received
                .fetch_add(result.iter().map(|b| b.len() as u64).sum(), Relaxed);
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        // Each item is timed from the one before it (the first from the
        // call), so a batched delete's time is shared out, not repeated.
        let mut last = Instant::now();
        let context = crate::traces::current();
        // One write for the stream, as its requests carry many keys: under way from here
        // until it ends or is dropped, and known only if every key was answered.
        let mut writing = match self.writes.begin(&Path::default()) {
            Ok(writing) => writing,
            Err(e) => return futures_util::stream::once(async { Err(e) }).boxed(),
        };
        if crate::settle::is_harmless_if_late() {
            writing.end(true);
        }
        let attribution = self.attribution.clone();
        let locations = locations.inspect(move |item| {
            if let Ok(key) = item {
                attribution.request(Some(key), Operation::Delete);
            }
        });
        let delete = |keys| self.inner.delete_stream(keys);
        let ended = move |known| writing.end(known);
        crate::settle::heard_out(locations.boxed(), delete, answered, ended)
            .map(move |r| {
                let started = std::mem::replace(&mut last, Instant::now());
                crate::traces::with_context(context, || {
                    let key = r.as_ref().map_or("", |p| p.as_ref());
                    let trace = crate::traces::bucket_delete(started, key);
                    let family = key_family(key);
                    record("delete", family, started, trace, r)
                })
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.attribution.request(prefix, Operation::List);
        counted_listing(
            prefix,
            crate::traces::bucket("list", prefix.map_or("", |p| p.as_ref())),
            self.inner.list(prefix),
        )
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.attribution.request(prefix, Operation::List);
        counted_listing(
            prefix,
            crate::traces::bucket("list", prefix.map_or("", |p| p.as_ref())),
            self.inner.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let started = Instant::now();
        self.attribution.request(prefix, Operation::List);
        record(
            "list",
            key_family(prefix.map_or("", |p| p.as_ref())),
            started,
            crate::traces::bucket("list", prefix.map_or("", |p| p.as_ref())),
            self.inner.list_with_delimiter(prefix).await,
        )
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let writing = self.writes.begin(to)?;
        let started = Instant::now();
        self.attribution.request(Some(from), Operation::Copy);
        record(
            "copy",
            key_family(from.as_ref()),
            started,
            crate::traces::bucket("copy", from.as_ref()),
            writing.ended(self.inner.copy_opts(from, to, options).await),
        )
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let writing = self.writes.begin(to)?;
        let started = Instant::now();
        self.attribution.request(Some(from), Operation::Rename);
        record(
            "rename",
            key_family(from.as_ref()),
            started,
            crate::traces::bucket("rename", from.as_ref()),
            writing.ended(self.inner.rename_opts(from, to, options).await),
        )
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    const MAY_LAND_FOR: Duration =
        Duration::from_millis(wasmkeep_cluster::removal::LATE_REQUEST_MS);

    /// A bucket whose writes hang while `hang` is set, or end without an answer.
    #[derive(Debug)]
    struct Slow {
        inner: InMemory,
        hang: std::sync::atomic::AtomicBool,
        lose: std::sync::atomic::AtomicBool,
    }

    impl Slow {
        async fn turn(&self) -> Result<()> {
            use std::sync::atomic::Ordering::SeqCst;
            while self.hang.load(SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if self.lose.load(SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "slow",
                    source: "no answer".into(),
                });
            }
            Ok(())
        }
    }

    impl fmt::Display for Slow {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("slow")
        }
    }

    #[async_trait]
    impl ObjectStore for Slow {
        async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
            self.turn().await?;
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &Path,
            o: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
            self.inner.get_opts(l, o).await
        }
        fn delete_stream(
            &self,
            l: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(l)
        }
        fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
            self.turn().await?;
            self.inner.copy_opts(a, b, o).await
        }
    }

    fn slow() -> (Arc<Slow>, Arc<Writes>, Arc<dyn ObjectStore>) {
        let slow = Arc::new(Slow {
            inner: InMemory::new(),
            hang: false.into(),
            lose: false.into(),
        });
        let writes = Arc::<Writes>::default();
        writes.lease_at(Path::from("nodes/a"));
        let store = counted_with(Arc::clone(&slow) as _, Arc::clone(&writes), None);
        (slow, writes, store)
    }

    async fn soon(writes: &Writes) -> bool {
        writes
            .finished(tokio::time::Instant::now() + Duration::from_secs(1))
            .await
    }

    /// Finished once every write was answered; then nothing but the lease is written.
    #[tokio::test(start_paused = true)]
    async fn a_stop_is_finished_when_no_write_may_still_land() {
        use object_store::ObjectStoreExt as _;
        let (_, writes, store) = slow();
        let (k, lease) = (Path::from("k"), Path::from("nodes/a"));
        store.put(&k, "x".into()).await.unwrap();
        let mut upload = store.put_multipart(&Path::from("m")).await.unwrap();
        upload.put_part("x".into()).await.unwrap();
        upload.complete().await.unwrap();
        store.delete(&k).await.unwrap();
        // An answer all the same.
        let create = object_store::PutMode::Create.into();
        store.put(&k, "x".into()).await.unwrap();
        assert!(store.put_opts(&k, "y".into(), create).await.is_err());
        assert!(soon(&writes).await);
        assert!(store.put(&k, "z".into()).await.is_err());
        assert!(store.delete(&k).await.is_err());
        assert!(store.copy(&k, &Path::from("l")).await.is_err());
        assert!(store.put_multipart(&Path::from("n")).await.is_err());
        assert!(
            store
                .put(&Path::from("nodes/b"), "fence".into())
                .await
                .is_err()
        );
        store.put(&lease, "released".into()).await.unwrap();
        assert!(store.get(&k).await.unwrap().bytes().await.unwrap() == "x");
        assert!(soon(&writes).await);
    }

    /// Refuses each DELETE for its condition, as a bucket does that finds another version.
    /// It takes the keys that are there before it answers the first.
    #[derive(Debug)]
    struct Refuses(InMemory);
    impl fmt::Display for Refuses {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Refuses")
        }
    }
    #[async_trait]
    impl ObjectStore for Refuses {
        async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
            self.0.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &Path,
            o: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.0.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
            self.0.get_opts(l, o).await
        }
        fn delete_stream(
            &self,
            l: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            let keys = l.ready_chunks(16).flat_map(futures_util::stream::iter);
            keys.map(|key| {
                Err(object_store::Error::Precondition {
                    path: key?.to_string(),
                    source: "another version".into(),
                })
            })
            .boxed()
        }
        fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.0.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
            self.0.list_with_delimiter(p).await
        }
        async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
            self.0.copy_opts(a, b, o).await
        }
    }

    /// A DELETE that the bucket refused was answered, and a stop after it is complete,
    /// though whoever deletes one key stops listening at the refusal. The first answer of
    /// several says nothing of the others.
    #[tokio::test(start_paused = true)]
    async fn a_refused_delete_was_answered() {
        use object_store::ObjectStoreExt as _;
        for (several, complete) in [(false, true), (true, false)] {
            let writes = Arc::<Writes>::default();
            let settle = crate::settle::Settle::new();
            let refuses = Arc::new(Refuses(InMemory::new()));
            let tracked = crate::settle::tracked(refuses, Arc::clone(&settle));
            let store = counted_with(tracked, Arc::clone(&writes), None);
            if several {
                let keys = ["a", "b"].map(|k| Ok(Path::from(k)));
                let mut deletes = store.delete_stream(futures_util::stream::iter(keys).boxed());
                deletes.next().await.unwrap().unwrap_err();
            } else {
                store.delete(&Path::from("a")).await.unwrap_err();
            }
            let of_a_command = settle.unsettled_ms().is_none();
            assert_eq!(
                (soon(&writes).await, of_a_command),
                (complete, complete),
                "several: {several}"
            );
        }
    }

    /// A key that is an error itself is no key more that was heard of: the one after it is
    /// under way when the stream is dropped.
    #[tokio::test(start_paused = true)]
    async fn a_key_that_is_an_error_answers_for_no_other() {
        let writes = Arc::<Writes>::default();
        let refuses = Arc::new(Refuses(InMemory::new()));
        let store = counted_with(refuses, Arc::clone(&writes), None);
        let denied = object_store::Error::PermissionDenied {
            path: "x".into(),
            source: "not this one".into(),
        };
        let keys = [Ok(Path::from("a")), Err(denied), Ok(Path::from("b"))];
        let mut deletes = store.delete_stream(futures_util::stream::iter(keys).boxed());
        for _ in 0..2 {
            deletes.next().await.unwrap().unwrap_err();
        }
        drop(deletes);
        assert!(!soon(&writes).await, "the last one may still land");
    }

    /// Not while one is under way, nor for 40 s after one that was cut, or that got no
    /// answer.
    #[tokio::test(start_paused = true)]
    async fn a_stop_is_not_finished_while_a_write_may_still_land() {
        use object_store::ObjectStoreExt as _;
        use std::sync::atomic::Ordering::SeqCst;
        let put = |store: &Arc<dyn ObjectStore>| {
            let store = Arc::clone(store);
            tokio::spawn(async move { store.put(&Path::from("k"), "x".into()).await })
        };
        // Under way, then answered in time.
        let (slow_, writes, store) = slow();
        slow_.hang.store(true, SeqCst);
        let hung = put(&store);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!soon(&writes).await);
        slow_.hang.store(false, SeqCst);
        assert!(soon(&writes).await);
        hung.await.unwrap().unwrap();
        // Cut, and lost.
        for cut in [true, false] {
            let (slow_, writes, store) = slow();
            slow_.hang.store(cut, SeqCst);
            slow_.lose.store(!cut, SeqCst);
            let sent = put(&store);
            tokio::time::sleep(Duration::from_millis(50)).await;
            sent.abort();
            let _ = sent.await;
            assert!(!soon(&writes).await, "cut: {cut}");
            tokio::time::sleep(MAY_LAND_FOR - Duration::from_secs(1)).await;
            assert!(!soon(&writes).await, "cut: {cut}");
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(soon(&writes).await, "cut: {cut}");
        }
        // An upload in parts that is neither completed nor aborted.
        let (_, writes, store) = slow();
        let upload = store.put_multipart(&Path::from("m")).await.unwrap();
        assert!(!soon(&writes).await);
        drop(upload);
        assert!(!soon(&writes).await);
        // A stream of deletes that is dropped halfway.
        let (_, writes, store) = slow();
        let keys = futures_util::stream::iter([Ok(Path::from("a")), Ok(Path::from("b"))]);
        let mut deletes = store.delete_stream(keys.boxed());
        let _ = deletes.next().await;
        assert!(!soon(&writes).await);
        drop(deletes);
        assert!(!soon(&writes).await);
    }
    /// Deletes that do no harm however late they land count for nothing, wherever their
    /// stream is dropped. But none begins once the node said that it writes nothing more.
    #[tokio::test(start_paused = true)]
    async fn a_stop_is_finished_beside_deletes_that_are_harmless_if_late() {
        use crate::settle::harmless_if_late;
        let (_, writes, store) = slow();
        let keys = || futures_util::stream::iter(["a", "b"].map(|k| Ok(Path::from(k)))).boxed();
        let halfway = harmless_if_late(async {
            let mut deletes = store.delete_stream(keys());
            let _ = deletes.next().await;
            deletes
        })
        .await;
        assert!(soon(&writes).await);
        drop(halfway);
        assert!(soon(&writes).await);
        let refused = harmless_if_late(async { store.delete_stream(keys()).next().await }).await;
        assert!(matches!(refused, Some(Err(_))), "{refused:?}");
    }

    use object_store::{ObjectStoreExt as _, PutMode};

    use super::*;
    use crate::metrics::{Gauges, render};

    fn line(page: &str, labels: &str) -> u64 {
        let prefix = format!("wasmkeep_bucket_requests_total{{{labels}}} ");
        page.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .map_or(0, |v| v.parse().unwrap())
    }

    #[tokio::test]
    async fn requests_are_counted_by_operation_status_and_family() {
        let store = counted(Arc::new(InMemory::new()));
        let key = Path::from("nodes/a");
        store.put(&key, PutPayload::from("x")).await.unwrap();
        let create = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        assert!(
            store
                .put_opts(&key, PutPayload::from("y"), create)
                .await
                .is_err()
        );
        store.get(&key).await.unwrap();
        store.head(&key).await.unwrap();
        assert!(store.get(&Path::from("control/changed")).await.is_err());
        assert!(
            store
                .get(&Path::from("pre/apps/acme/shop/deleted"))
                .await
                .is_err()
        );
        let listed: Vec<_> = store.list(Some(&Path::from("nodes"))).collect().await;
        assert_eq!(listed.len(), 1);
        store
            .list_with_delimiter(Some(&Path::from("state/acme/shop/moves")))
            .await
            .unwrap();
        store
            .copy(&key, &Path::from("state/acme/shop/owners/c/1"))
            .await
            .unwrap();
        store.delete(&key).await.unwrap();
        let unlabelled: Vec<_> = store.list(None).collect().await;
        assert_eq!(unlabelled.len(), 1);

        let page = render(Gauges::default());
        assert!(
            page.contains("# TYPE wasmkeep_bucket_requests_total counter\n"),
            "{page}"
        );
        for (labels, n) in [
            ("operation=\"put\",status=\"ok\",family=\"nodes\"", 1),
            (
                "operation=\"put\",status=\"precondition\",family=\"nodes\"",
                1,
            ),
            ("operation=\"get\",status=\"ok\",family=\"nodes\"", 1),
            (
                "operation=\"get\",status=\"not_found\",family=\"control\"",
                1,
            ),
            ("operation=\"get\",status=\"not_found\",family=\"apps\"", 1),
            ("operation=\"head\",status=\"ok\",family=\"nodes\"", 1),
            ("operation=\"list\",status=\"ok\",family=\"nodes\"", 1),
            ("operation=\"list\",status=\"ok\",family=\"moves\"", 1),
            ("operation=\"list\",status=\"ok\",family=\"other\"", 1),
            ("operation=\"copy\",status=\"ok\",family=\"nodes\"", 1),
            ("operation=\"delete\",status=\"ok\",family=\"nodes\"", 1),
        ] {
            assert_eq!(line(&page, labels), n, "{labels} in\n{page}");
        }
        // The latency histogram stays by operation and status alone.
        assert!(
            page.contains(
                "wasmkeep_bucket_request_seconds_count{operation=\"get\",status=\"not_found\"} 2"
            ),
            "{page}"
        );
    }

    #[test]
    fn key_family_is_read_at_its_place() {
        for (key, family) in [
            ("state/acme/shop/actors/cart/42/wal/0001.ltx", "wal"),
            (
                "pre/fix/state/acme/shop/actors/cart/42/snapshot/1.ltx",
                "snapshot",
            ),
            ("state/acme/shop/actors/cart/42/head", "history"),
            ("state/acme/shop/owners/cart/42", "owners"),
            ("state/acme/shop/alarms/0001", "alarms"),
            (
                "state/acme/shop/ended/cart/42/00000000000000000007",
                "ended",
            ),
            ("state/acme/shop/blobs/1/abc", "blobs"),
            ("apps/acme/shop/_assets/content/abc", "assets"),
            ("apps/acme/shop/current", "apps"),
            ("nodes/a", "nodes"),
            ("prod/usage/t/a/2026-12-27/n-1", "usage"),
            ("control/changed", "control"),
            ("pre/control/drain/node-b", "control"),
            ("state/acme/shop/blob-usage", "blobs"),
            ("state/acme/shop/blob-sweeps/c/1/2", "blobs"),
            ("formats/acme/shop/recorded-head", "formats"),
            // Names an app chooses, where a family's name would be.
            ("state/wal/owners/actors/snapshot/wal/head", "history"),
            ("state/acme/shop/owners/wal/snapshot", "owners"),
            ("apps/nodes/wal/current", "apps"),
            ("elsewhere/wal/1", "other"),
            ("", "other"),
        ] {
            assert_eq!(key_family(key), family, "{key}");
        }
    }

    #[test]
    fn every_family_is_in_the_fixed_set() {
        for key in [
            "nodes/a",
            "control/x",
            "formats/a",
            "apps/t/a/current",
            "apps/t/a/_assets/x",
            "state/t/a/actors/c/n/wal/1",
            "state/t/a/actors/c/n/snapshot/1",
            "state/t/a/actors/c/n/head",
            "state/t/a/owners/c/n",
            "state/t/a/leases/x",
            "state/t/a/alarms/x",
            "state/t/a/moves/x",
            "state/t/a/deletes/x",
            "state/t/a/restores/x",
            "state/t/a/ended/x",
            "state/t/a/blobs/x",
            "state/t/a/generation-floor",
            "",
        ] {
            assert!(FAMILIES.contains(&key_family(key)), "{key}");
        }
        let mut seen: Vec<_> = FAMILIES.to_vec();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), FAMILIES.len());
    }

    /// Each request's time reaches the page, by operation and status.
    #[tokio::test]
    async fn request_latency_reaches_the_page() {
        let store = counted(Arc::new(InMemory::new()));
        let key = Path::from("lat/b");
        store.put(&key, PutPayload::from("x")).await.unwrap();
        assert!(store.get(&Path::from("lat/missing")).await.is_err());
        let page = render(Gauges::default());
        assert!(
            page.contains("# TYPE wasmkeep_bucket_request_seconds histogram\n"),
            "{page}"
        );
        for want in [
            "wasmkeep_bucket_request_seconds_count{operation=\"put\",status=\"ok\"} 1",
            "wasmkeep_bucket_request_seconds_count{operation=\"get\",status=\"not_found\"} 1",
        ] {
            assert!(page.contains(want), "{want} in\n{page}");
        }
    }
}
