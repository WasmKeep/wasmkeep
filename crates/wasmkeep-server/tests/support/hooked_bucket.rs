//! A bucket in memory that asks its test before and after each request: to count it, to hold
//! it, to refuse it, or to lose its answer. Its clock is the test's: it goes with tokio's.
#![allow(dead_code)] // not all of it in every test crate

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Op {
    Put,
    Get,
    Delete,
    List,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum When {
    Before,
    /// It is done, and an error here loses its answer.
    After,
}

type Hook = dyn Fn(Op, &str, When) -> BoxFuture<'static, Result<()>> + Send + Sync;

/// What the nodes of a test share: the objects, and when each was written.
#[derive(Debug)]
pub(crate) struct Shared {
    objects: InMemory,
    begun: tokio::time::Instant,
    /// Its clock, ahead of this machine's by so many seconds, or behind.
    ahead: AtomicI64,
    written: Mutex<HashMap<Path, Duration>>,
}

impl Shared {
    pub(crate) fn new(ahead: i64) -> Arc<Self> {
        Arc::new(Self {
            objects: InMemory::new(),
            begun: tokio::time::Instant::now(),
            ahead: AtomicI64::new(ahead),
            written: Mutex::default(),
        })
    }

    /// The bucket's time, in seconds since 1970.
    pub(crate) fn now(&self) -> i64 {
        let ours = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        // The machine's clock stands still while the test's runs ahead.
        let at = i64::try_from((ours + self.begun.elapsed()).as_secs()).unwrap();
        at + self.ahead.load(Ordering::SeqCst)
    }

    /// So many seconds pass that this machine, which stood still, does not notice.
    pub(crate) fn passes(&self, seconds: i64) {
        self.ahead.fetch_add(seconds, Ordering::SeqCst);
    }

    /// The way of one node to it.
    pub(crate) fn hooked(
        self: &Arc<Self>,
        hook: impl Fn(Op, &str, When) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    ) -> Arc<dyn ObjectStore> {
        Arc::new(Hooked {
            shared: Arc::clone(self),
            hook: Arc::new(hook),
        })
    }

    pub(crate) fn plain(self: &Arc<Self>) -> Arc<dyn ObjectStore> {
        self.hooked(|_, _, _| Box::pin(std::future::ready(Ok(()))))
    }

    fn dated(&self, mut meta: ObjectMeta) -> ObjectMeta {
        let written = self.written.lock().unwrap();
        meta.last_modified += written.get(&meta.location).copied().unwrap_or_default();
        let ahead = self.ahead.load(Ordering::SeqCst);
        let by = Duration::from_secs(ahead.unsigned_abs());
        if ahead < 0 {
            meta.last_modified -= by;
        } else {
            meta.last_modified += by;
        }
        meta
    }
}

/// No answer came.
pub(crate) fn lost() -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: "no answer".into(),
    }
}

struct Hooked {
    shared: Arc<Shared>,
    hook: Arc<Hook>,
}

impl std::fmt::Debug for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked")
    }
}

impl std::fmt::Display for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Hooked {
    async fn put_opts(&self, at: &Path, body: PutPayload, how: PutOptions) -> Result<PutResult> {
        (self.hook)(Op::Put, at.as_ref(), When::Before).await?;
        let done = self.shared.objects.put_opts(at, body, how).await;
        if done.is_ok() {
            let when = self.shared.begun.elapsed();
            let mut written = self.shared.written.lock().unwrap();
            written.insert(at.clone(), when);
        }
        (self.hook)(Op::Put, at.as_ref(), When::After).await?;
        done
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        how: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.shared.objects.put_multipart_opts(at, how).await
    }

    async fn get_opts(&self, at: &Path, how: GetOptions) -> Result<GetResult> {
        (self.hook)(Op::Get, at.as_ref(), When::Before).await?;
        let got = self.shared.objects.get_opts(at, how).await;
        (self.hook)(Op::Get, at.as_ref(), When::After).await?;
        let mut got = got?;
        got.meta = self.shared.dated(got.meta);
        Ok(got)
    }

    fn delete_stream(
        &self,
        all: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let (shared, hook) = (Arc::clone(&self.shared), Arc::clone(&self.hook));
        all.and_then(move |at| {
            let (shared, hook) = (Arc::clone(&shared), Arc::clone(&hook));
            async move {
                hook(Op::Delete, at.as_ref(), When::Before).await?;
                object_store::ObjectStoreExt::delete(&shared.objects, &at).await?;
                hook(Op::Delete, at.as_ref(), When::After).await?;
                Ok(at)
            }
        })
        .boxed()
    }

    fn list(&self, under: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let (shared, hook) = (Arc::clone(&self.shared), Arc::clone(&self.hook));
        let name = under.map(ToString::to_string).unwrap_or_default();
        let listed = shared.objects.list(under);
        let asked = hook(Op::List, &name, When::Before);
        let whole = hook(Op::List, &name, When::After);
        let begin = futures_util::stream::once(asked).filter_map(|r| async { r.err().map(Err) });
        // An end that fails comes after some of the names.
        let end = futures_util::stream::once(whole).filter_map(|r| async { r.err().map(Err) });
        begin
            .chain(listed.map_ok(move |meta| shared.dated(meta)))
            .chain(end)
            .boxed()
    }

    async fn list_with_delimiter(&self, under: Option<&Path>) -> Result<ListResult> {
        let name = under.map(ToString::to_string).unwrap_or_default();
        (self.hook)(Op::List, &name, When::Before).await?;
        self.shared.objects.list_with_delimiter(under).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, how: CopyOptions) -> Result<()> {
        self.shared.objects.copy_opts(from, to, how).await
    }
}
