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
use super::{Blobs, DEFAULT_MAX_FILE, FileRequests, Namespace};
use crate::settle::{Only, condition};

mod again;

type Upload = Arc<tokio::sync::Mutex<Box<dyn MultipartUpload>>>;

/// A request that left the node and has not reached the bucket yet.
#[derive(Debug)]
enum Sent {
    Delete(StorePath, Option<Only>),
    Complete(StorePath, Upload, Option<Only>),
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
    /// A PUT takes this long, in milliseconds.
    puts_take: std::sync::atomic::AtomicU64,
    /// The keys of the PUTs, in order.
    puts: Mutex<Vec<String>>,
    /// The bucket takes no notice of a condition on them.
    deaf: std::sync::atomic::AtomicBool,
    /// DELETEs and completions that reached the bucket: how many it did, and refused.
    done: std::sync::atomic::AtomicUsize,
    /// The content each version had: an S3 bucket's `ETag` names no more than that.
    bodies: Mutex<std::collections::HashMap<String, Vec<u8>>>,
    refused: std::sync::atomic::AtomicUsize,
    aborted: std::sync::atomic::AtomicUsize,
    sent: Mutex<Vec<Sent>>,
    left: tokio::sync::Notify,
    landed: tokio::sync::Notify,
    answer: Mutex<Option<Result<()>>>,
}

impl Way {
    fn is_slow(&self) -> bool {
        self.slow.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Sends `request`, and waits for it to land.
    async fn send(&self, request: Sent) -> Result<()> {
        let landed = self.landed.notified();
        self.sent.lock().unwrap().push(request);
        self.left.notify_one();
        landed.await;
        self.answer.lock().unwrap().take().unwrap()
    }

    fn counts(&self) -> [usize; 3] {
        let ordering = std::sync::atomic::Ordering::SeqCst;
        [&self.done, &self.refused, &self.aborted].map(|n| n.load(ordering))
    }
}

/// What the bucket makes of `request`, its condition judged as it lands.
async fn take(inner: &InMemory, way: &Way, request: Sent) -> Result<object_store::PutResult> {
    let ordering = std::sync::atomic::Ordering::SeqCst;
    let (Sent::Delete(path, only) | Sent::Complete(path, _, only)) = &request;
    let there = inner.head(path).await.ok().and_then(|meta| meta.e_tag);
    let holds = match only {
        None => true,
        Some(Only::IfMatch(etag)) => {
            let bodies = way.bodies.lock().unwrap();
            let same =
                |there: &String| bodies.contains_key(etag) && bodies.get(there) == bodies.get(etag);
            there
                .as_ref()
                .is_some_and(|there| there == etag || same(there))
        }
        Some(Only::IfNew) => there.is_none(),
    };
    if !holds && !way.deaf.load(ordering) {
        way.refused.fetch_add(1, ordering);
        return Err(object_store::Error::Precondition {
            path: path.to_string(),
            source: "another version is there".into(),
        });
    }
    way.done.fetch_add(1, ordering);
    match request {
        Sent::Complete(_, upload, _) => upload.lock().await.complete().await,
        Sent::Delete(path, _) => {
            inner.delete(&path).await?;
            Ok(object_store::PutResult {
                e_tag: None,
                version: None,
                extensions: Default::default(),
            })
        }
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
            // Its answer, for who still reads it.
            let answer = self.take(request).await.map(drop);
            *self.way.answer.lock().unwrap() = Some(answer);
        }
        self.way.landed.notify_waiters();
    }

    async fn take(&self, request: Sent) -> Result<object_store::PutResult> {
        take(&self.inner, &self.way, request).await
    }
}

#[derive(Debug)]
struct SlowUpload {
    path: StorePath,
    bucket: Arc<InMemory>,
    inner: Upload,
    way: Arc<Way>,
}

#[async_trait::async_trait]
impl MultipartUpload for SlowUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.inner.try_lock().unwrap().put_part(data)
    }
    async fn complete(&mut self) -> Result<object_store::PutResult> {
        let (path, upload) = (self.path.clone(), Arc::clone(&self.inner));
        let request = Sent::Complete(path, upload, condition());
        if !self.way.is_slow() {
            return take(&self.bucket, &self.way, request).await;
        }
        self.way.send(request).await?;
        let there = self.bucket.head(&self.path).await?;
        Ok(object_store::PutResult {
            e_tag: there.e_tag,
            version: None,
            extensions: Default::default(),
        })
    }
    async fn abort(&mut self) -> Result<()> {
        let ordering = std::sync::atomic::Ordering::SeqCst;
        self.way.aborted.fetch_add(1, ordering);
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
        self.way.puts.lock().unwrap().push(path.to_string());
        let takes = self.way.puts_take.load(std::sync::atomic::Ordering::SeqCst);
        // Not for zero: on a paused clock that may be a millisecond.
        if takes > 0 {
            tokio::time::sleep(Duration::from_millis(takes)).await;
        }
        let content = body.iter().flatten().copied().collect();
        let put = self.inner.put_opts(path, body, options).await?;
        let etag = put.e_tag.clone().unwrap();
        self.way.bodies.lock().unwrap().insert(etag, content);
        Ok(put)
    }
    async fn put_multipart_opts(
        &self,
        path: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(path, options).await?;
        Ok(Box::new(SlowUpload {
            path: path.clone(),
            bucket: Arc::clone(&self.inner),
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
        let (way, inner, only) = (Arc::clone(&self.way), Arc::clone(&self.inner), condition());
        paths
            .then(move |path| {
                let (way, inner, only) = (Arc::clone(&way), Arc::clone(&inner), only.clone());
                async move {
                    let path = path?;
                    let request = Sent::Delete(path.clone(), only);
                    if way.is_slow() {
                        way.send(request).await?;
                    } else {
                        take(&inner, &way, request).await?;
                    }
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
    let blobs = Blobs::on_bucket_with(
        Arc::clone(store) as _,
        FileRequests::new(Arc::clone(store) as _, Arc::clone(store) as _),
        "p/",
        "state/acme/shop/",
        "e1",
        tmp.path().join("spool"),
        DEFAULT_MAX_FILE,
    )
    .in_the_clear();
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
    a_cut_request_lands_late_on(&Arc::new(Slow::default()), cut, then, body).await;
}

/// The same, on `store`: how many such requests it did, refused, and uploads ended, from
/// the cut on.
async fn a_cut_request_lands_late_on(
    store: &Arc<Slow>,
    cut: Cut,
    then: Then,
    body: &[u8],
) -> [usize; 3] {
    let (_a, a) = node(store);
    let (_b, b) = node(store);
    let mut first = activation(&a);
    let old = first.put("f".into(), b"old".to_vec(), any()).await;
    old.unwrap();
    // What the bucket honours is known from the node's start.
    let _ = first.delete("another".into()).await;
    let before = store.way.counts();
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
        let (_c, c) = node(store);
        let there = activation(&c).get("f".into()).await;
        // The large one is more than `get` reads whole.
        let there = there.map(|file| file.map(|(_, body)| body));
        assert!(
            matches!(&there, Ok(Some(there)) if there == body),
            "{cut:?}, {then:?}: an acknowledged file is gone, there now: {there:?}"
        );
    }
    // Whatever the task still does.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let after = store.way.counts();
    std::array::from_fn(|i| after[i] - before[i])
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

/// Where the next write did not wait for it, the bucket refuses the late request: a newer
/// file is there. Its event is gone, so nobody looks again, and the upload is ended.
#[tokio::test]
async fn a_refused_request_of_a_cut_event_never_looks_again() {
    for (cut, ends) in [(Cut::Delete, 0), (Cut::LargeWrite, 1)] {
        let store = Arc::new(Slow::default());
        let counts = a_cut_request_lands_late_on(&store, cut, Then::AnotherNode, b"new").await;
        assert_eq!(counts, [0, 1, ends], "{cut:?}");
    }
}

/// On the node itself the next write waits, also where the bucket takes no notice of the
/// condition.
#[tokio::test]
async fn a_bucket_without_conditions_loses_nothing_on_the_same_node() {
    for cut in [Cut::Delete, Cut::LargeWrite] {
        for body in [b"new", b"old"] {
            let store = Arc::new(Slow::default());
            let ordering = std::sync::atomic::Ordering::SeqCst;
            store.way.deaf.store(true, ordering);
            let counts = a_cut_request_lands_late_on(&store, cut, Then::SameNode, body).await;
            assert_eq!(counts, [1, 0, 0], "{cut:?}");
        }
    }
}

/// What a bucket honours is seen on a throwaway object, of which nothing is left.
#[tokio::test]
async fn what_a_bucket_honours_is_proven() {
    for deaf in [false, true] {
        let store = Arc::new(Slow::default());
        let ordering = std::sync::atomic::Ordering::SeqCst;
        store.way.deaf.store(deaf, ordering);
        let requests = FileRequests::new(Arc::clone(&store) as _, Arc::clone(&store) as _);
        let want = super::Proven {
            delete: !deaf,
            completion: !deaf,
        };
        assert_eq!(requests.proven().await, want);
        let counts = store.way.counts();
        assert_eq!(requests.proven().await, want);
        assert_eq!(store.way.counts(), counts, "asked once");
        assert_eq!(store.inner.list(None).count().await, 0);
    }
}

/// An event that still waits deletes what is there, whatever this node knew of it.
#[tokio::test]
async fn a_delete_takes_the_version_that_another_node_wrote() {
    let store = Arc::new(Slow::default());
    let ((_a, a), (_b, b)) = (node(&store), node(&store));
    let (a, b) = (activation(&a), activation(&b));
    a.put("f".into(), b"mine".to_vec(), any()).await.unwrap();
    b.put("f".into(), b"theirs".to_vec(), any()).await.unwrap();
    a.delete("f".into()).await.unwrap();
    assert!(b.head("f".into()).await.unwrap().is_none());
    // And one that is gone is deleted.
    a.delete("f".into()).await.unwrap();
}

/// The next write waits five seconds, not for as long as the bucket takes. Another file's
/// does not wait.
#[tokio::test]
async fn a_write_waits_five_seconds_for_a_cut_request_of_its_file() {
    let store = Arc::new(Slow::default());
    let (_a, a) = node(&store);
    let first = activation(&a);
    first.delete("f".into()).await.unwrap();
    first.put("f".into(), b"old".to_vec(), any()).await.unwrap();
    store.slow(true);
    tokio::select! {
        r = first.delete("f".into()) => panic!("not cut: {r:?}"),
        () = store.way.left.notified() => {}
    }
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let next = activation(&a);
    next.put("g".into(), b"x".to_vec(), any()).await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
    let refused = next.put("f".into(), b"new".to_vec(), any()).await;
    assert!(
        matches!(&refused, Err(BlobError::Unavailable(why)) if why.contains("has not ended yet")),
        "{refused:?}"
    );
    assert_eq!(started.elapsed().as_secs(), 5);
    // Its answer frees the file.
    store.land().await;
    next.put("f".into(), b"new".to_vec(), any()).await.unwrap();
}

/// A bucket that is busy: over HTTP, as the node's own client sends it. The client repeats
/// a DELETE by itself while its event waits, each time with the version, and not once more
/// after the event was cut.
#[tokio::test]
async fn the_client_repeats_no_delete_of_a_cut_event() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (heard, mut requests) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 8192];
            let n = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..n]).to_lowercase();
            heard.send(request).unwrap();
            let busy = b"HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
            socket.write_all(busy).await.unwrap();
        }
    });
    let inner = object_store::client::HttpConnector::connect(
        &object_store::client::ReqwestConnector::default(),
        &object_store::ClientOptions::new().with_allow_http(true),
    );
    #[derive(Debug)]
    struct Given(object_store::client::HttpClient);
    impl object_store::client::HttpConnector for Given {
        fn connect(
            &self,
            _: &object_store::ClientOptions,
        ) -> Result<object_store::client::HttpClient> {
            Ok(self.0.clone())
        }
    }
    let settle = crate::settle::Settle::new();
    let client = crate::settle::observe(inner.unwrap(), settle);
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("b")
        .with_region("us-east-1")
        .with_access_key_id("k")
        .with_secret_access_key("s")
        .with_endpoint(format!("http://{address}"))
        .with_config(
            object_store::aws::AmazonS3ConfigKey::DisableBulkDelete,
            "true",
        )
        .with_http_connector(Given(client))
        .build()
        .unwrap();
    let waiting = super::late::Waiting::default();
    let waits = waiting.watch();
    let task = tokio::spawn(async move {
        let only = Some(Only::IfMatch("\"v1\"".into()));
        let path = StorePath::from("f");
        let request = store.delete(&path);
        super::late::ask("", "delete", &Gate::Free, only, waits, request).await
    });
    for _ in 0..2 {
        let request = requests.recv().await.unwrap();
        assert!(request.starts_with("delete /b/f http/1.1\r\n"), "{request}");
        assert!(request.contains("if-match: \"v1\"\r\n"), "{request}");
        assert!(
            !request.contains("signedheaders=host;if-match"),
            "{request}"
        );
    }
    drop(waiting);
    let ended = tokio::time::timeout(Duration::from_secs(20), task).await;
    let ended = ended.expect("ended with the event").unwrap();
    assert!(matches!(ended, Err(BlobError::Unavailable(_))), "{ended:?}");
    assert!(requests.try_recv().is_err(), "sent once more");
}

/// A bucket that does not answer is asked once a minute whether it takes a condition, on
/// the same object, and nobody waits for more than the first five seconds.
#[tokio::test(start_paused = true)]
async fn a_check_without_an_answer_is_not_repeated_by_each_delete() {
    let store = Arc::new(Slow::default());
    let ordering = std::sync::atomic::Ordering::SeqCst;
    store.way.puts_take.store(600_000, ordering);
    let requests = FileRequests::new(Arc::clone(&store) as _, Arc::clone(&store) as _);
    let requests = requests.wrapped("p/", "a", |store| store);
    let started = tokio::time::Instant::now();
    let asked = || async { (requests.proven().await, started.elapsed().as_secs()) };
    let unknown = super::Proven::default();
    let (first, beside) = tokio::join!(asked(), asked());
    assert_eq!(
        [first, beside],
        [(unknown, 5), (unknown, 5)],
        "one question for both"
    );
    assert_eq!(asked().await, (unknown, 5), "remembered");
    tokio::time::sleep(Duration::from_secs(54)).await;
    assert_eq!(asked().await, (unknown, 59));
    assert_eq!(store.way.puts.lock().unwrap().len(), 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(asked().await, (unknown, 65), "asked again");
    let puts = store.way.puts.lock().unwrap().clone();
    assert_eq!(puts, ["p/probe/files-a"; 2]);
}

/// The check stays in the folder of the bucket that the node was given, with its slash or
/// without: a sibling of it may belong to somebody else, or be closed to the node's key.
#[tokio::test]
async fn the_check_stays_under_the_prefix() {
    for (prefix, put) in [
        ("", "probe/files-a"),
        ("prod", "prod/probe/files-a"),
        ("prod/", "prod/probe/files-a"),
    ] {
        let store = Arc::new(Slow::default());
        let requests = FileRequests::new(Arc::clone(&store) as _, Arc::clone(&store) as _);
        requests.wrapped(prefix, "a", |store| store).proven().await;
        let puts = store.way.puts.lock().unwrap().clone();
        assert!(
            !puts.is_empty() && puts.iter().all(|p| p == put),
            "{prefix:?}: {puts:?}"
        );
    }
}

/// An answer that comes after everybody went on without it is kept, and the check leaves
/// nothing behind.
#[tokio::test(start_paused = true)]
async fn a_late_answer_of_the_check_holds_from_then_on() {
    let store = Arc::new(Slow::default());
    let ordering = std::sync::atomic::Ordering::SeqCst;
    store.way.puts_take.store(8_000, ordering);
    let requests = FileRequests::new(Arc::clone(&store) as _, Arc::clone(&store) as _);
    assert_eq!(requests.proven().await, super::Proven::default());
    tokio::time::sleep(Duration::from_secs(4)).await;
    let both = super::Proven {
        delete: true,
        completion: true,
    };
    assert_eq!(requests.proven().await, both);
    assert_eq!(store.inner.list(None).count().await, 0);
    assert_eq!(store.way.puts.lock().unwrap().len(), 1);
}

/// Somebody else's write came between the look and the end of a large upload, while its
/// event waits: it is told, and has nothing left in the bucket. It is not sent again.
#[tokio::test]
async fn a_large_write_that_another_came_before_is_told() {
    let store = Arc::new(Slow::default());
    let ((_a, a), (_b, b)) = (node(&store), node(&store));
    let (mut a, b) = (activation(&a), activation(&b));
    a.put("f".into(), b"old".to_vec(), any()).await.unwrap();
    a.delete("another".into()).await.unwrap();
    let before = store.way.counts();
    store.slow(true);
    let comes_first = async {
        store.way.left.notified().await;
        b.put("f".into(), b"theirs".to_vec(), any()).await.unwrap();
        store.land().await;
    };
    let (wrote, ()) = tokio::join!(write_large(&mut a, 1), comes_first);
    assert!(
        matches!(&wrote, Err(BlobError::Unavailable(why)) if why.contains("write it again")),
        "{wrote:?}"
    );
    let after = store.way.counts();
    let did: [usize; 3] = std::array::from_fn(|i| after[i] - before[i]);
    assert_eq!(did, [0, 1, 1], "done, refused, ended");
    assert_eq!(b.get("f".into()).await.unwrap().unwrap().1, b"theirs");
}
