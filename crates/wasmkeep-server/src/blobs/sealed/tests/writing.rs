//! Writing files that are encrypted.

use object_store::{MultipartUpload, PutResult, UploadPart};
use wasmkeep_wit::wasmkeep::actor::blobs::WriteOptions;
use wasmtime::component::ResourceTable;

use super::super::super::bucket::PART;
use super::super::super::{MAX_BUFFERED, MAX_FILE_CEILING, streams};
use super::*;
use crate::sealed::file::largest_in;

type Act = Box<dyn Fn(usize) + Send>;

/// What became of the uploads in parts, and what to do before one goes on.
#[derive(Default)]
pub(super) struct Parts {
    sizes: Mutex<Vec<usize>>,
    completed: AtomicU64,
    aborted: AtomicU64,
    /// Called with the number of parts so far, before each.
    before: Mutex<Option<Act>>,
    /// The part of this number never gets an answer.
    hangs_at: Mutex<Option<usize>>,
    /// The bodies that were sent in one request.
    pub(super) puts: Mutex<Vec<Bytes>>,
    /// So many of the next ones land, and nobody hears of it.
    loses_answers: Mutex<usize>,
}

impl Parts {
    pub(super) fn watch(
        self: &Arc<Self>,
        inner: Box<dyn MultipartUpload>,
    ) -> Box<dyn MultipartUpload> {
        let parts = Arc::clone(self);
        Box::new(WatchedUpload { inner, parts })
    }

    /// Whether the answer to a write in one request is lost.
    pub(super) fn loses(&self) -> bool {
        let mut left = self.loses_answers.lock().unwrap();
        let loses = *left > 0;
        *left = left.saturating_sub(1);
        loses
    }

    fn before(&self, act: impl Fn(usize) + Send + 'static) {
        *self.before.lock().unwrap() = Some(Box::new(act));
    }

    /// The parts, how many uploads were completed, and how many given up.
    fn told(&self) -> (Vec<usize>, u64, u64) {
        (
            std::mem::take(&mut self.sizes.lock().unwrap()),
            self.completed.swap(0, Ordering::SeqCst),
            self.aborted.swap(0, Ordering::SeqCst),
        )
    }
}

struct WatchedUpload {
    inner: Box<dyn MultipartUpload>,
    parts: Arc<Parts>,
}

impl std::fmt::Debug for WatchedUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("watched upload")
    }
}

#[async_trait::async_trait]
impl MultipartUpload for WatchedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let number = {
            let mut sizes = self.parts.sizes.lock().unwrap();
            if let Some(act) = &*self.parts.before.lock().unwrap() {
                act(sizes.len());
            }
            sizes.push(data.content_length());
            sizes.len() - 1
        };
        if *self.parts.hangs_at.lock().unwrap() == Some(number) {
            return Box::pin(std::future::pending());
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.parts.completed.fetch_add(1, Ordering::SeqCst);
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.aborted.fetch_add(1, Ordering::SeqCst);
        self.inner.abort().await
    }
}

fn write(condition: Condition) -> Write {
    Write {
        content_type: KIND.into(),
        condition,
    }
}

fn any() -> Write {
    write(Condition::Any)
}

impl App {
    async fn save(&self, key: &str, file: &[u8], write: Write) -> Result<BlobInfo, BlobError> {
        let blobs = &self.blobs;
        blobs
            .put(&ns(), key, file.to_vec(), write, &Gate::Free)
            .await
    }

    async fn spooled(&self, file: &[u8]) -> streams::Spooled {
        let spool = self.blobs.spool(&ns(), KIND, None).await.unwrap();
        for piece in file.chunks(1_000_003) {
            spool.append(Bytes::copy_from_slice(piece)).await.unwrap();
        }
        spool.finish().await.unwrap()
    }

    async fn save_streamed(
        &self,
        key: &str,
        file: &[u8],
        write: Write,
    ) -> Result<BlobInfo, BlobError> {
        let spooled = self.spooled(file).await;
        let blobs = &self.blobs;
        blobs.commit(&ns(), key, spooled, write, &Gate::Free).await
    }

    /// Sends `file` to a link of a node.
    async fn save_by_link(&self, key: &str, file: &[u8]) -> StatusCode {
        let size = file.len() as u64;
        let ns = ns();
        let link = self.blobs.link_upload(&ns, key, size, KIND, 60);
        let (url, _) = link.await.unwrap();
        let path = url.strip_prefix("https://shop.example.com").unwrap();
        let request = hyper::Request::builder()
            .method("PUT")
            .uri(path)
            .header("content-length", size)
            .header("content-type", KIND)
            .body(http_body_util::Full::new(Bytes::copy_from_slice(file)))
            .unwrap();
        serve::serve(&self.blobs, false, request).await.status()
    }

    /// The object as it lies in the bucket, and its type there.
    async fn object(&self, key: &str) -> Option<(Vec<u8>, String)> {
        let got = self.store.get(&self.path(key)).await.ok()?;
        let kind = got.attributes.get(&Attribute::ContentType);
        let kind = kind.map(|k| k.to_string()).unwrap_or_default();
        Some((got.bytes().await.unwrap().to_vec(), kind))
    }

    async fn read(&self, key: &str) -> (Vec<u8>, bool) {
        self.stream(key, None).await.unwrap()
    }

    /// Files that wait on the node's disk.
    fn waiting(&self) -> usize {
        let spool = self._tmp.path().join("spool");
        std::fs::read_dir(spool).unwrap().count()
    }
}

/// What lies in the bucket is the sealed form of `file`, and nothing of it can be read there.
fn hides(object: &[u8], file: &[u8]) {
    assert!(object.starts_with(b"WKSEAL\0\x02"), "{:?}", &object[..8]);
    if file.len() >= 32 {
        let first = &file[..32];
        assert!(!object.windows(32).any(|w| w == first), "in the clear");
    }
    assert!(!object.windows(KIND.len()).any(|w| w == KIND.as_bytes()));
}

/// Every way to write a file seals it: it reads as it was, with its size and its type, and
/// the bucket has neither its content nor its type.
#[tokio::test]
async fn every_way_to_write_encrypts() {
    let (app, store) = app(Files::Only);
    for size in [0, 1, C - 1, C, C + 1, 300_000] {
        let file = content(size);
        app.save("put", &file, any()).await.unwrap();
        app.save_streamed("stream", &file, any()).await.unwrap();
        assert_eq!(app.save_by_link("link", &file).await, StatusCode::CREATED);
        for key in ["put", "stream", "link"] {
            let (object, kind) = app.object(key).await.unwrap();
            hides(&object, &file);
            assert_eq!(kind, "application/octet-stream");
            assert!(app.read(key).await == (file.clone(), true), "{key} {size}");
            let info = app.blobs.head(&ns(), key).await.unwrap().unwrap();
            assert_eq!((info.size, info.content_type.as_str()), (size as u64, KIND));
        }
        app.store.delete(&app.path("link")).await.unwrap();
    }
    assert_eq!(store.parts.told(), (vec![], 0, 0));
    assert_eq!(app.waiting(), 0, "nothing is left on the node's disk");
}

/// A file of the front is sealed as an actor's, under its own name.
#[tokio::test]
async fn a_file_of_the_front_is_encrypted() {
    let (app, _) = app(Files::Only);
    let (front, file) = (Namespace::front(), content(400));
    let sent = app
        .blobs
        .put(&front, KEY, file.clone(), any(), &Gate::Free)
        .await;
    sent.unwrap();
    let (_, got) = app.blobs.get(&front, KEY).await.unwrap().unwrap();
    assert!(got == file);
    let path = format!("p/state/acme/shop/blobs/00112233aabbccdd/_front/main/0/{KEY}");
    let object = app.store.get(&path.into()).await.unwrap().bytes().await;
    let object = object.unwrap().to_vec();
    hides(&object, &file);
    // Not an actor's that has the same key.
    app.put(KEY, object).await;
    app.blobs.get(&ns(), KEY).await.unwrap_err();
}

/// What a write answers is of the file: its size, its type, and the version that the next
/// write or read can name.
#[tokio::test]
async fn a_write_answers_with_the_file() {
    let (app, _) = app(Files::Sealed);
    for size in [9, MAX_BUFFERED as usize + 9] {
        let info = app.save_streamed(KEY, &content(size), any()).await.unwrap();
        assert_eq!((info.size, info.content_type.as_str()), (size as u64, KIND));
        let head = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
        assert_eq!(head.etag, info.etag);
    }
    // Two files with one content are two objects: nobody can tell that they are the same.
    let one = app.save("one", b"same", any()).await.unwrap();
    let two = app.save("two", b"same", any()).await.unwrap();
    assert_ne!(one.etag, two.etag);
    let again = app.save("one", b"same", any()).await.unwrap();
    assert_ne!(one.etag, again.etag);
}

/// A larger file goes up in parts, each of the same size but the last, whatever the chunks
/// of the form are.
#[tokio::test]
async fn a_large_file_is_encrypted_in_parts() {
    let (app, store) = app(Files::Only);
    let sizes = [
        MAX_BUFFERED as usize + 1,
        3 * PART,
        3 * PART - 90_000,
        // The object ends with a part.
        largest_in(KIND, 3 * PART as u64) as usize,
    ];
    for size in sizes {
        let file = content(size);
        app.save_streamed(KEY, &file, any()).await.unwrap();
        let (parts, completed, aborted) = store.parts.told();
        assert_eq!((completed, aborted), (1, 0));
        let (last, whole) = parts.split_last().unwrap();
        assert!(whole.iter().all(|p| *p == PART), "{parts:?}");
        assert!((1..=PART).contains(last), "{parts:?}");
        let (object, kind) = app.object(KEY).await.unwrap();
        assert_eq!(object.len(), parts.iter().sum::<usize>());
        assert_eq!(kind, "application/octet-stream");
        hides(&object, &file);
        assert!(app.read(KEY).await == (file, true), "{size}");
    }
    assert_eq!(app.waiting(), 0);
}

/// An app whose files are not encrypted writes the bytes and the type that it always did.
#[tokio::test]
async fn an_app_that_made_no_choice_writes_as_before() {
    for files in [Files::Plain] {
        let (app, store) = app(files);
        for size in [0, 5, MAX_BUFFERED as usize + 5] {
            let file = content(size);
            app.save_streamed(KEY, &file, any()).await.unwrap();
            assert!(app.object(KEY).await.unwrap() == (file, KIND.to_owned()));
        }
        assert_eq!(store.parts.told(), (vec![PART, PART, 5], 1, 0));
    }
}

/// Without the key a write is refused, and nothing of the file goes to the bucket: never in
/// the clear instead. A streamed one is refused when it begins, or at its end if the key was
/// there then.
#[tokio::test]
async fn without_the_key_nothing_is_stored() {
    let (app, store) = app(Files::Sealed);
    let refused = |r: Result<BlobInfo, BlobError>| match r {
        Err(BlobError::Unavailable(why)) => assert!(why.contains("99"), "{why}"),
        other => panic!("{other:?}"),
    };
    for size in [3, MAX_BUFFERED as usize + 3] {
        let spooled = app.spooled(&content(size)).await;
        app.at(Files::Sealed, 99);
        let ns = ns();
        let sent = app.blobs.commit(&ns, KEY, spooled, any(), &Gate::Free);
        refused(sent.await);
        app.blobs.spool(&ns, KIND, None).await.unwrap_err();
        app.at(Files::Sealed, 4);
    }
    app.at(Files::Sealed, 99);
    refused(app.save(KEY, b"x", any()).await);
    refused(app.save(KEY, b"x", write(Condition::Absent)).await);
    assert_eq!(
        app.save_by_link(KEY, b"x").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(app.object(KEY).await.is_none());
    assert_eq!(store.parts.told(), (vec![], 0, 0), "no upload was begun");
    assert_eq!(app.waiting(), 0);
}

/// A write that no answer came to is sent again as it was: one sealing is one object, and
/// the file is there once.
#[tokio::test]
async fn a_write_is_sent_again_as_it_was_sealed() {
    let (app, store) = app(Files::Only);
    for old in [false, true] {
        *store.parts.loses_answers.lock().unwrap() = 2;
        app.save(KEY, b"file", any()).await.unwrap();
        let sent = std::mem::take(&mut *store.parts.puts.lock().unwrap());
        assert!(sent.len() >= 3, "{}", sent.len());
        assert!(sent.iter().all(|body| *body == sent[0]), "over one: {old}");
        assert!(app.object(KEY).await.unwrap().0 == sent[0]);
        assert!(app.read(KEY).await == (b"file".to_vec(), true));
    }
}

/// The file is read twice, for its salt and to seal it. One that is another the second time
/// would share a key and its nonces with whatever else has that salt: it is not completed.
#[tokio::test]
async fn a_file_that_changes_while_it_is_sealed_is_not_stored() {
    let (app, store) = app(Files::Only);
    app.save(KEY, b"before", any()).await.unwrap();
    for shorter in [false, true] {
        let spooled = app.spooled(&content(3 * PART)).await;
        let path = spooled.path.clone();
        store.parts.before(move |part| {
            if part != 0 {
                return;
            }
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            if shorter {
                file.set_len(2 * PART as u64).unwrap();
            } else {
                std::os::unix::fs::FileExt::write_at(&file, b"other", 2 * PART as u64 + 7).unwrap();
            }
        });
        let ns = ns();
        let sent = app.blobs.commit(&ns, KEY, spooled, any(), &Gate::Free);
        assert!(matches!(sent.await, Err(BlobError::Unavailable(_))));
        let (parts, completed, aborted) = store.parts.told();
        assert!(!parts.is_empty());
        assert_eq!((completed, aborted), (0, 1), "shorter: {shorter}");
        assert!(app.read(KEY).await == (b"before".to_vec(), true));
    }
    assert_eq!(app.waiting(), 0);
}

/// An event that is cut in the middle of a large file leaves the file that was there, and
/// nothing on the node's disk.
#[tokio::test]
async fn a_write_that_is_cut_leaves_the_file_before() {
    let (app, store) = app(Files::Only);
    app.save(KEY, b"before", any()).await.unwrap();
    *store.parts.hangs_at.lock().unwrap() = Some(1);
    let spooled = app.spooled(&content(3 * PART)).await;
    let ns = ns();
    let sent = app.blobs.commit(&ns, KEY, spooled, any(), &Gate::Free);
    let cut = tokio::time::timeout(std::time::Duration::from_secs(3), sent);
    cut.await.unwrap_err();
    assert_eq!(store.parts.told(), (vec![PART, PART], 0, 0));
    assert!(app.read(KEY).await == (b"before".to_vec(), true));
    assert_eq!(app.waiting(), 0);
}

/// What a node that crashed left on its disk is gone at the next start.
#[tokio::test]
async fn what_a_crash_left_on_the_disk_goes_at_the_next_start() {
    let (app, store) = app(Files::Only);
    let spooled = app.spooled(b"half a file").await;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&spooled.path).unwrap().permissions();
        assert_eq!(mode.mode() & 0o777, 0o600, "it is in the clear");
    }
    std::mem::forget(spooled);
    assert_eq!(app.waiting(), 1);
    let spool = app._tmp.path().join("spool");
    let _again = Blobs::on_bucket(store, "p/", "state/acme/shop/", "00", spool, 9);
    assert_eq!(app.waiting(), 0);
}

/// The conditions of a write are of the object, as before: of two writers of one name one
/// is refused, and it changed nothing.
#[tokio::test]
async fn conditions_hold_for_encrypted_files() {
    let (app, _) = app(Files::Only);
    let absent = || write(Condition::Absent);
    let (one, two) = tokio::join!(
        app.save(KEY, b"one", absent()),
        app.save_streamed(KEY, b"two", absent())
    );
    let won = match (&one, &two) {
        (Ok(_), Err(BlobError::Conflict)) => b"one",
        (Err(BlobError::Conflict), Ok(_)) => b"two",
        other => panic!("{other:?}"),
    };
    assert!(app.read(KEY).await == (won.to_vec(), true));
    assert_eq!(
        app.save_by_link(KEY, b"three").await,
        StatusCode::PRECONDITION_FAILED
    );
    let first = one.or(two).unwrap().etag;
    let over = |etag: &str| write(Condition::Etag(etag.to_owned()));
    let second = app.save(KEY, b"next", over(&first)).await.unwrap().etag;
    let late = app.save(KEY, b"late", over(&first)).await;
    assert!(matches!(late, Err(BlobError::Conflict)));
    assert!(app.read(KEY).await == (b"next".to_vec(), true));
    // The content that was there before is another version all the same.
    let back = app.save(KEY, won, over(&second)).await.unwrap().etag;
    assert_ne!(back, first);
    // Without a condition the last one stays.
    for file in [b"a", b"b"] {
        app.save(KEY, file, any()).await.unwrap();
    }
    assert!(app.read(KEY).await == (b"b".to_vec(), true));
    // A larger one takes none, as before.
    let large = content(MAX_BUFFERED as usize + 1);
    let large = app.save_streamed(KEY, &large, over(&back)).await;
    assert!(matches!(large, Err(BlobError::TooLarge)));
}

/// What cannot be backed up is not stored: an object is 5 GiB at most, and a refusal says how
/// many bytes a file may have.
#[tokio::test]
async fn a_file_whose_object_would_be_too_large_is_refused() {
    // The number that ADR 0063 names.
    assert_eq!(largest_in(KIND, MAX_FILE_CEILING), 5_367_398_550);

    let (app, store) = app(Files::Only);
    let super::super::super::Backend::Bucket(bucket) = &app.blobs.backend else {
        panic!("no bucket")
    };
    let most = 2 * PART as u64 + 100_000;
    let largest = largest_in(KIND, most);
    let file = content(largest as usize + 1);
    // Found at the end only: before the first request, with the number.
    let spooled = app.spooled(&file).await;
    bucket.takes_objects_of(most);
    let ns = ns();
    let sent = app
        .blobs
        .commit(&ns, "new", spooled, any(), &Gate::Free)
        .await;
    match sent {
        Err(BlobError::NotAllowed(why)) => assert!(why.contains(&largest.to_string()), "{why}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(store.parts.told(), (vec![], 0, 0));
    app.save_streamed(KEY, &file[..largest as usize], any())
        .await
        .unwrap();
    assert!(app.object(KEY).await.unwrap().0.len() as u64 <= most);
    store.parts.told();

    // As a guest sends it: its stream says so at the byte that is too much.
    let App { blobs, _tmp, .. } = app;
    let blobs = Arc::new(blobs);
    let mut caller = Caller::new(Some(Arc::clone(&blobs)), ns.clone(), Gate::Free);
    let mut table = ResourceTable::new();
    let options = || WriteOptions {
        content_type: Some(KIND.into()),
        condition: Condition::Any,
    };
    let upload = caller.open_write(&mut table, "new".into(), options());
    let upload = upload.await.unwrap().unwrap();
    let body = caller.body(&mut table, &upload).unwrap().unwrap();
    let mut said = None;
    for piece in file.chunks(C) {
        let stream = table.get_mut(&body).unwrap();
        stream.ready().await;
        if let Err(e) = stream.write(Bytes::copy_from_slice(piece)) {
            said = Some(e);
            break;
        }
    }
    match said {
        Some(StreamError::LastOperationFailed(e)) => {
            assert!(e.to_string().contains(&largest.to_string()), "{e}");
        }
        other => panic!("{other:?}"),
    }
    let finished = caller.finish(&mut table, upload).await.unwrap();
    assert!(matches!(finished, Err(BlobError::TooLarge)));
    assert!(blobs.head(&ns, "new").await.unwrap().is_none());
    assert_eq!(store.parts.told(), (vec![], 0, 0), "nothing was sent");
}

/// The count of what an app stores is what its bucket holds.
#[tokio::test]
async fn the_count_is_of_what_the_bucket_holds() {
    let (app, _) = app(Files::Only);
    app.save("a", &content(C + 1), any()).await.unwrap();
    app.save("b", b"", any()).await.unwrap();
    let mut bytes = 0;
    for key in ["a", "b"] {
        bytes += app.object(key).await.unwrap().0.len() as u64;
    }
    assert!(bytes > C as u64 + 1);
    let count = app.blobs.count().await.unwrap();
    assert_eq!((count.bytes, count.files), (bytes, 2));
}

/// The same through a client of S3: in one request and in parts, with the type that the
/// bucket keeps.
#[tokio::test]
async fn s3_encrypted_files_are_written() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let s3 = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    let own = format!("files-{}", wasmkeep_cluster::control::new_request_id());
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::prefix::PrefixStore::new(s3, own));
    let app = app_on(store, Files::Only, false);
    for size in [0, C + 1, 2 * PART + C] {
        let file = content(size);
        let info = app.save_streamed(KEY, &file, any()).await.unwrap();
        let (object, kind) = app.object(KEY).await.unwrap();
        hides(&object, &file);
        assert_eq!(kind, "application/octet-stream");
        assert!(app.read(KEY).await == (file, true), "{size}");
        let stale = write(Condition::Etag("\"0\"".into()));
        let stale = app.save(KEY, b"late", stale).await;
        assert!(matches!(stale, Err(BlobError::Conflict)));
        let over = write(Condition::Etag(info.etag));
        app.save(KEY, b"next", over).await.unwrap();
        assert!(app.read(KEY).await == (b"next".to_vec(), true));
    }
    app.store.delete(&app.path(KEY)).await.unwrap();
}

/// Nothing is stored in the clear, nor given out, for want of an answer to how the app's files are
/// encrypted: not where it is not known now, nor where nobody ever said it.
#[tokio::test]
async fn what_is_not_known_is_never_taken_for_the_clear() {
    struct Unsure;
    #[wasmtime_wasi::async_trait]
    impl FileKeys for Unsure {
        async fn stand(&self) -> Result<Stand, String> {
            Err("denied".into())
        }
        async fn stand_anew(&self) -> Result<Stand, String> {
            Err("denied".into())
        }
        async fn key(&self, _: u64) -> Result<Arc<DataKey>, NoKey> {
            panic!("asked for a key")
        }
    }
    for (said, why) in [(true, "denied"), (false, "nobody said")] {
        let store = Arc::new(InMemory::new());
        let tmp = tempfile::tempdir().unwrap();
        let blobs = Blobs::on_bucket(
            Arc::clone(&store) as _,
            "p/",
            "state/acme/shop/",
            "00",
            tmp.path().join("spool"),
            DEFAULT_MAX_FILE,
        );
        if said {
            blobs.reads_with(root(), Arc::new(Unsure));
        }
        let at = Path::parse(format!("p/state/acme/shop/blobs/00/{}/{KEY}", ns().rel())).unwrap();
        store.put(&at, "there".into()).await.unwrap();
        let caller = Caller::new(Some(Arc::new(blobs)), ns(), Gate::Free);
        let options = WriteOptions {
            content_type: None,
            condition: Condition::Any,
        };
        let errors = [
            caller
                .put(KEY.into(), b"file".to_vec(), options)
                .await
                .err(),
            caller.get(KEY.into()).await.err(),
            caller.head(KEY.into()).await.err(),
            caller.list(String::new(), None, 9).await.err(),
        ];
        for error in errors {
            match error {
                Some(BlobError::Unavailable(e)) => assert!(e.contains(why), "{e}"),
                other => panic!("{other:?}"),
            }
        }
        let there = store.get(&at).await.unwrap().bytes().await.unwrap();
        assert_eq!(&there[..], b"there");
    }
}

/// Before the first file is encrypted they are stored in the clear, but for one that would pass
/// for an encrypted one later. A large one whose parts are still sent when it begins leaves
/// nothing: an hour later nobody stores one in the clear any more, however long that took.
#[tokio::test]
async fn nothing_in_the_clear_is_stored_once_files_are_encrypted() {
    let (app, store) = app(Files::Links);
    let file = content(MAX_BUFFERED as usize + 9);
    app.save("small", b"small", any()).await.unwrap();
    assert_eq!(
        app.object("small").await.unwrap(),
        (b"small".to_vec(), KIND.into())
    );
    app.save_streamed("large", &file, any()).await.unwrap();
    assert!(app.object("large").await.unwrap() == (file.clone(), KIND.into()));

    let mut marked = file.clone();
    marked[..7].copy_from_slice(b"WKSEAL\0");
    for size in [7, marked.len()] {
        let saved = app.save_streamed("marked", &marked[..size], any()).await;
        assert!(matches!(saved, Err(BlobError::NotAllowed(why)) if why.contains("WKSEAL")));
    }
    assert!(app.object("marked").await.is_none());

    // Nor one that a node began to send before it was told anything of the files.
    store.parts.told();
    app.at(Files::Plain, 0);
    let stands = Arc::clone(&app.stands);
    store.parts.before(move |part| {
        if part == 1 {
            stands.0.lock().unwrap().0 = Files::Links;
        }
    });
    let saved = app.save_streamed("marked", &marked, any()).await;
    assert!(matches!(saved, Err(BlobError::NotAllowed(why)) if why.contains("WKSEAL")));
    assert!(app.object("marked").await.is_none());
    assert_eq!(store.parts.told().2, 1);

    let stands = Arc::clone(&app.stands);
    store.parts.before(move |part| {
        if part == 1 {
            stands.0.lock().unwrap().0 = Files::Sealed;
        }
    });
    let late = app.save_streamed("late", &file, any()).await;
    assert!(matches!(late, Err(BlobError::Unavailable(why)) if why.contains("write it again")));
    assert!(app.object("late").await.is_none());
    let (_, completed, aborted) = store.parts.told();
    assert_eq!((completed, aborted), (0, 1));
}

/// A process can stand still between any two requests, for hours. So one in the clear is not sent
/// on what was known when the write began: also not the one that is sent again since the first got
/// no answer.
#[tokio::test]
async fn a_small_file_is_not_sent_in_the_clear_on_what_was_known_before() {
    for (condition, size, loses) in [
        (Condition::Any, 5, false),
        // It asks what is there first.
        (Condition::Any, MAX_BUFFERED as usize, false),
        (Condition::Absent, 5, false),
        (Condition::Any, 5, true),
    ] {
        let (app, store) = app(Files::Links);
        let write = Write {
            content_type: KIND.into(),
            condition,
        };
        let asks = if loses { 2 } else { 1 };
        *app.stands.2.lock().unwrap() = Some((asks, Files::Sealed));
        if loses {
            *store.parts.loses_answers.lock().unwrap() = 1;
        }
        let saved = app.save("late", &content(size), write).await;
        assert!(
            matches!(saved, Err(BlobError::Unavailable(why)) if why.contains("write it again"))
        );
        assert_eq!(app.object("late").await.is_some(), loses);
        assert_eq!(store.parts.puts.lock().unwrap().len(), usize::from(loses));
    }
}
