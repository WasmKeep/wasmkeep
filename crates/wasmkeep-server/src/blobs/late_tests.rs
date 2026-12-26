//! A file's DELETE, or the last request of a large one, on its way when its event is cut:
//! whenever it lands, it takes nothing from a later write that was acknowledged.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt as _, PutPayload, Result};
use wasmkeep_wit::wasmkeep::actor::blobs::{BlobError, Condition, WriteOptions};
use wasmtime::component::{Resource, ResourceTable};
use wasmtime_wasi::p2::Pollable as _;

use super::host::{Caller, Gate};
use super::{Blobs, DEFAULT_MAX_FILE, Namespace};

type Upload = Arc<tokio::sync::Mutex<Box<dyn MultipartUpload>>>;

/// A request that left the node and has not reached the bucket yet.
#[derive(Debug)]
enum Sent {
    Delete(StorePath),
    Complete(Upload),
}

/// A bucket behind a slow network. While `slow`, a DELETE and the completion of an upload
/// are kept on the way, their caller waiting, until [`Slow::land`]; a caller that gives up
/// does not take them back.
#[derive(Debug, Default)]
struct Slow {
    inner: Arc<InMemory>,
    way: Arc<Way>,
}

#[derive(Debug, Default)]
struct Way {
    slow: std::sync::atomic::AtomicBool,
    sent: Mutex<Vec<Sent>>,
    left: tokio::sync::Notify,
    landed: tokio::sync::Notify,
}

impl Way {
    fn is_slow(&self) -> bool {
        self.slow.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Sends `request`, and waits for it to land.
    async fn send(&self, request: Sent) {
        let landed = self.landed.notified();
        self.sent.lock().unwrap().push(request);
        self.left.notify_one();
        landed.await;
    }
}

impl std::fmt::Display for Slow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("slow")
    }
}

impl Slow {
    fn slow(&self, slow: bool) {
        let ordering = std::sync::atomic::Ordering::SeqCst;
        self.way.slow.store(slow, ordering);
    }

    /// What is on its way reaches the bucket.
    async fn land(&self) {
        let sent = std::mem::take(&mut *self.way.sent.lock().unwrap());
        assert_eq!(sent.len(), 1, "one request was on its way");
        for request in sent {
            // What the bucket makes of it is its answer, which nobody may be reading.
            match request {
                Sent::Delete(path) => drop(self.inner.delete(&path).await),
                Sent::Complete(upload) => drop(upload.lock().await.complete().await),
            }
        }
        self.way.landed.notify_waiters();
    }
}

#[derive(Debug)]
struct SlowUpload {
    inner: Upload,
    way: Arc<Way>,
}

#[async_trait::async_trait]
impl MultipartUpload for SlowUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.inner.try_lock().unwrap().put_part(data)
    }
    async fn complete(&mut self) -> Result<object_store::PutResult> {
        if !self.way.is_slow() {
            return self.inner.lock().await.complete().await;
        }
        self.way.send(Sent::Complete(Arc::clone(&self.inner))).await;
        Ok(object_store::PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }
    async fn abort(&mut self) -> Result<()> {
        self.inner.lock().await.abort().await
    }
}

#[async_trait::async_trait]
impl ObjectStore for Slow {
    async fn put_opts(
        &self,
        path: &StorePath,
        body: PutPayload,
        options: object_store::PutOptions,
    ) -> Result<object_store::PutResult> {
        self.inner.put_opts(path, body, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(path, options).await?;
        Ok(Box::new(SlowUpload {
            inner: Arc::new(tokio::sync::Mutex::new(upload)),
            way: Arc::clone(&self.way),
        }))
    }
    async fn get_opts(
        &self,
        path: &StorePath,
        options: object_store::GetOptions,
    ) -> Result<object_store::GetResult> {
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<StorePath>>,
    ) -> BoxStream<'static, Result<StorePath>> {
        if !self.way.is_slow() {
            return self.inner.delete_stream(paths);
        }
        let way = Arc::clone(&self.way);
        paths
            .then(move |path| {
                let way = Arc::clone(&way);
                async move {
                    let path = path?;
                    way.send(Sent::Delete(path.clone())).await;
                    Ok(path)
                }
            })
            .boxed()
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The files of one node on `store`.
fn node(store: &Arc<Slow>) -> (tempfile::TempDir, Arc<Blobs>) {
    let tmp = tempfile::tempdir().unwrap();
    let blobs = Blobs::on_bucket(
        Arc::clone(store) as _,
        "p/",
        "state/acme/shop/",
        "e1",
        tmp.path().join("spool"),
        DEFAULT_MAX_FILE,
    );
    (tmp, Arc::new(blobs))
}

/// The actor in one of its activations on the node of `blobs`.
fn activation(blobs: &Arc<Blobs>) -> Caller {
    let ns = Namespace::actor("c", "n", "0");
    Caller::new(Some(Arc::clone(blobs)), ns, Gate::Free)
}

fn any() -> WriteOptions {
    WriteOptions {
        content_type: None,
        condition: Condition::Any,
    }
}

/// Writes a file of 17 MiB of `byte`.
async fn write_large(c: &mut Caller, byte: u8) -> std::result::Result<(), BlobError> {
    let mut table = ResourceTable::new();
    let upload = c.open_write(&mut table, "f".into(), any()).await;
    let upload = upload.unwrap()?;
    let borrowed = Resource::new_borrow(upload.rep());
    let body = c.body(&mut table, &borrowed).unwrap()?;
    for _ in 0..17 {
        let stream = table.get_mut(&body).unwrap();
        stream.ready().await;
        stream.write_ready().await.unwrap();
        stream.write(vec![byte; 1 << 20].into()).unwrap();
    }
    table.delete(body).unwrap();
    c.finish(&mut table, upload).await.unwrap().map(drop)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cut {
    Delete,
    LargeWrite,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    SameNode,
    AnotherNode,
}

/// An event is cut with its request on the way, the next one writes `body` to the file,
/// which held `old` before, and the request lands: a second later, while that write may
/// still wait for it.
async fn a_cut_request_lands_late(cut: Cut, then: Then, body: &[u8]) {
    let store = Arc::new(Slow::default());
    let (_a, a) = node(&store);
    let (_b, b) = node(&store);
    let mut first = activation(&a);
    let old = first.put("f".into(), b"old".to_vec(), any()).await;
    old.unwrap();
    store.slow(true);
    {
        let request = async {
            match cut {
                Cut::Delete => first.delete("f".into()).await,
                Cut::LargeWrite => write_large(&mut first, 1).await,
            }
        };
        tokio::select! {
            r = request => panic!("not cut: {r:?}"),
            () = store.way.left.notified() => {}
        }
    }
    drop(first);
    store.slow(false);

    let next = activation(if then == Then::SameNode { &a } else { &b });
    let write = next.put("f".into(), body.to_vec(), any());
    let lands = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        store.land().await;
    };
    let (wrote, ()) = tokio::join!(write, lands);
    // An honest refusal would do; what was acknowledged stays.
    if wrote.is_ok() {
        // As a node reads it that remembers nothing.
        let (_c, c) = node(&store);
        let there = activation(&c).get("f".into()).await;
        // The large one is more than `get` reads whole.
        let there = there.map(|file| file.map(|(_, body)| body));
        assert!(
            matches!(&there, Ok(Some(there)) if there == body),
            "{cut:?}, {then:?}: an acknowledged file is gone, there now: {there:?}"
        );
    }
}

#[tokio::test]
async fn a_cut_delete_takes_no_later_file_on_the_same_node() {
    a_cut_request_lands_late(Cut::Delete, Then::SameNode, b"new").await;
}

#[tokio::test]
async fn a_cut_delete_takes_no_later_file_after_a_move() {
    a_cut_request_lands_late(Cut::Delete, Then::AnotherNode, b"new").await;
}

#[tokio::test]
async fn a_cut_large_write_replaces_no_later_file_on_the_same_node() {
    a_cut_request_lands_late(Cut::LargeWrite, Then::SameNode, b"new").await;
}

#[tokio::test]
async fn a_cut_large_write_replaces_no_later_file_after_a_move() {
    a_cut_request_lands_late(Cut::LargeWrite, Then::AnotherNode, b"new").await;
}

/// The event runs again and writes what was there before: no `ETag` tells the two apart.
#[tokio::test]
async fn a_cut_delete_does_not_take_the_same_content_written_again_on_the_same_node() {
    a_cut_request_lands_late(Cut::Delete, Then::SameNode, b"old").await;
}
