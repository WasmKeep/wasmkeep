#![allow(clippy::unwrap_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use http_body_util::BodyExt as _;
use hyper::StatusCode;
use object_store::memory::InMemory;
use object_store::{
    Attribute, Attributes, GetResultPayload, ObjectStore, ObjectStoreExt as _, PutOptions,
    PutPayload,
};

use super::super::host::{Caller, Gate};
use super::super::{Blobs, DEFAULT_MAX_FILE, Write, links, serve, token};
use super::*;
use crate::sealed::DataKeyId;
use crate::sealed::file::{CHUNK, seal_file};
use crate::secrets::SecretsKey;
use wasmkeep_wit::wasmkeep::actor::blobs::Condition;
use wasmtime_wasi::p2::StreamError;

#[allow(clippy::duplicate_mod)] // the connector's tests have it too
#[path = "../../../tests/support/skips.rs"]
mod skips;

const C: usize = CHUNK;
const KEY: &str = "a/photo.png";
const KIND: &str = "image/png";
/// How much the stand-in for the bucket gives at a time.
const PIECE: usize = 10_000;
/// The steps at which somebody looks at how a file begins.
const LOOKED: [Files; 2] = [Files::Sealed, Files::Only];

fn ns() -> Namespace {
    Namespace::actor("photos", "alice", "0")
}

fn root() -> StateRoot {
    StateRoot::new("p", "acme", "shop")
}

fn data_key(number: u64) -> DataKey {
    DataKey::new(
        number,
        DataKeyId::new([number as u8; 16]),
        &[number as u8 + 100; 32],
    )
}

fn content(size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| (i * 31 + (i >> 8) * 7 + (i >> 16) * 3 + 5) as u8)
        .collect()
}

fn sealed_as(number: u64, key: &str, kind: &str, file: &[u8]) -> Vec<u8> {
    let name = ObjectName::file(&root(), ns().rel(), key);
    seal_file(&data_key(number), &name, kind, file).unwrap()
}

fn sealed(file: &[u8]) -> Vec<u8> {
    sealed_as(5, KEY, KIND, file)
}

mod writing;

/// The steps of an app.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Files {
    Plain,
    Links,
    /// The same, on a node without a lease.
    LinksUnsure,
    /// A node without a lease that knows of no step.
    Unsure,
    Sealed,
    Only,
}

/// The app's step, as a node was told, and its keys, 3 to 7 of them.
struct Stands(
    Mutex<(Files, u64)>,
    Mutex<Option<Files>>,
    /// It comes to this step once it was asked so often.
    Mutex<Option<(usize, Files)>>,
);

#[wasmtime_wasi::async_trait]
impl FileKeys for Stands {
    async fn stand(&self) -> Result<Stand, String> {
        {
            let mut turns = self.2.lock().unwrap();
            if let Some((asked, _)) = turns.as_mut().filter(|(asked, _)| *asked > 0) {
                *asked -= 1;
            } else if let Some((_, files)) = turns.take() {
                self.0.lock().unwrap().0 = files;
            }
        }
        let (files, oldest) = *self.0.lock().unwrap();
        match files {
            Files::Plain => return Ok(Stand::InTheClear),
            Files::Links | Files::LinksUnsure | Files::Unsure => {
                return Ok(Stand::Looks {
                    sure: files == Files::Links,
                    links: files != Files::Unsure,
                });
            }
            Files::Sealed | Files::Only => {}
        }
        Ok(Stand::Encrypted {
            only: files == Files::Only,
            oldest,
            // A test that has the oldest beyond every key has none to write with.
            number: oldest.max(5),
        })
    }

    async fn stand_anew(&self) -> Result<Stand, String> {
        if let Some(now) = self.1.lock().unwrap().take() {
            self.0.lock().unwrap().0 = now;
        }
        self.stand().await
    }

    async fn key(&self, number: u64) -> Result<Arc<DataKey>, NoKey> {
        match number {
            3..=7 => Ok(Arc::new(data_key(number))),
            8 => Err(NoKey::Unasked("no answer".into())),
            _ => Err(NoKey::None(format!("there is no data key {number}"))),
        }
    }
}

/// One read as the bucket saw it: the object's head alone, the bytes asked for, the version
/// asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Asked {
    head: bool,
    range: Option<std::ops::Range<u64>>,
    version: Option<String>,
}

type Change = Box<dyn Fn(usize, Vec<u8>) -> Vec<u8> + Send>;

/// A bucket that writes down what is read, gives it in small pieces, and can do wrong.
#[derive(Default)]
struct Watched {
    inner: InMemory,
    asked: Mutex<Vec<Asked>>,
    /// The bytes that were taken from its answers.
    taken: Arc<AtomicU64>,
    /// What to put in place of an object right before the read of this number.
    before: Mutex<Option<(usize, Vec<u8>)>>,
    /// What an answer's bytes become, by the number of the read.
    answers: Mutex<Option<Change>>,
    /// Its answers fail after so many bytes, if they have more.
    fails_after: Mutex<Option<usize>>,
    /// It answers whatever version is asked for.
    any_version: AtomicBool,
    /// The uploads in parts: what became of them.
    parts: Arc<writing::Parts>,
}

impl std::fmt::Debug for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("watched")
    }
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("watched")
    }
}

impl Watched {
    fn asked(&self) -> Vec<Asked> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }

    fn answers(&self, change: impl Fn(usize, Vec<u8>) -> Vec<u8> + Send + 'static) {
        self.asked();
        *self.answers.lock().unwrap() = Some(Box::new(change));
    }
}

#[async_trait::async_trait]
impl ObjectStore for Watched {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let body = payload.iter().flatten().copied().collect();
        self.parts.puts.lock().unwrap().push(body);
        let put = self.inner.put_opts(location, payload, opts).await;
        if self.parts.loses() {
            let kind = object_store::client::HttpErrorKind::Interrupted;
            let source = object_store::client::HttpError::new(kind, std::io::Error::other("lost"));
            return Err(object_store::Error::Generic {
                store: "watched",
                source: Box::new(source),
            });
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(location, opts).await?;
        Ok(self.parts.watch(upload))
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let number = {
            let mut asked = self.asked.lock().unwrap();
            asked.push(Asked {
                head: options.head,
                range: match &options.range {
                    Some(GetRange::Bounded(range)) => Some(range.clone()),
                    None => None,
                    Some(other) => panic!("{other}"),
                },
                version: options.if_match.clone(),
            });
            asked.len()
        };
        let change = self
            .before
            .lock()
            .unwrap()
            .take_if(|(at, _)| *at == number)
            .map(|(_, bytes)| bytes);
        if let Some(bytes) = change {
            self.inner.put(location, bytes.into()).await?;
        }
        if self.any_version.load(Ordering::SeqCst) {
            options.if_match = None;
        }
        let head = options.head;
        let got = self.inner.get_opts(location, options).await?;
        if head {
            return Ok(got);
        }
        let (meta, range, attributes) =
            (got.meta.clone(), got.range.clone(), got.attributes.clone());
        let mut bytes = got.bytes().await?.to_vec();
        if let Some(change) = &*self.answers.lock().unwrap() {
            bytes = change(number, bytes);
        }
        let taken = Arc::clone(&self.taken);
        let fails = self
            .fails_after
            .lock()
            .unwrap()
            .filter(|n| *n < bytes.len());
        bytes.truncate(fails.unwrap_or(bytes.len()));
        let lost = fails.map(|_| {
            Err(object_store::Error::Generic {
                store: "watched",
                source: "the connection was lost".into(),
            })
        });
        let pieces: Vec<_> = bytes.chunks(PIECE).map(Bytes::copy_from_slice).collect();
        let stream = futures_util::stream::iter(pieces).map(move |piece| {
            taken.fetch_add(piece.len() as u64, Ordering::SeqCst);
            Ok(piece)
        });
        let stream = stream.chain(futures_util::stream::iter(lost));
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream.boxed()),
            meta,
            range,
            attributes,
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

struct App {
    _tmp: tempfile::TempDir,
    blobs: Blobs,
    store: Arc<dyn ObjectStore>,
    stands: Arc<Stands>,
}

/// The secrets key of the node in these tests.
fn secrets_key() -> &'static SecretsKey {
    static KEY: std::sync::OnceLock<SecretsKey> = std::sync::OnceLock::new();
    KEY.get_or_init(|| SecretsKey::generate().unwrap())
}

/// The keys that a node with `secrets` signs the links of this app's encrypted files under.
fn link_keys(secrets: &[&SecretsKey]) -> token::Sealed {
    let place = crate::secrets::Place::new("p/", "acme", "shop");
    let keys = secrets.iter().map(|key| key.link_key(&place).unwrap());
    token::Sealed::new(keys.collect())
}

/// An app on `store`, whose links lead to the bucket if `presigned`.
fn app_on(store: Arc<dyn ObjectStore>, files: Files, presigned: bool) -> App {
    app_of(store, files, presigned, &[secrets_key()])
}

/// The same on a node that holds `secrets`, in that order.
fn app_of(
    store: Arc<dyn ObjectStore>,
    files: Files,
    presigned: bool,
    secrets: &[&SecretsKey],
) -> App {
    let tmp = tempfile::tempdir().unwrap();
    let stands = Arc::new(Stands(
        Mutex::new((files, 4)),
        Mutex::default(),
        Mutex::default(),
    ));
    let presigner = presigned.then(|| {
        let s3 = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("b")
            .with_region("us-east-1")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .build();
        links::Presigner::proven(Arc::new(s3.unwrap()))
    });
    let blobs = Blobs::on_bucket(
        Arc::clone(&store),
        "p/",
        "state/acme/shop/",
        "00112233aabbccdd",
        tmp.path().join("spool"),
        DEFAULT_MAX_FILE,
    )
    .with_links(
        links::Links::new(
            "acme",
            "shop",
            "00112233aabbccdd",
            links::LinkSettings {
                presigner,
                base: Some("https://shop.example.com".into()),
            },
            links::MacSource::Key(token::mac_key(b"k", "acme", "shop").unwrap()),
        )
        .with_sealed(link_keys(secrets)),
    );
    blobs.reads_with(root(), Arc::clone(&stands) as _);
    App {
        _tmp: tmp,
        blobs,
        store,
        stands,
    }
}

fn app(files: Files) -> (App, Arc<Watched>) {
    let store = Arc::new(Watched::default());
    (app_on(Arc::clone(&store) as _, files, false), store)
}

/// How reading went on: the bytes given, and whether they ended as a file does.
type Given = Result<(Vec<u8>, bool), BlobError>;

impl App {
    fn path(&self, key: &str) -> Path {
        let super::super::Backend::Bucket(bucket) = &self.blobs.backend else {
            panic!("no bucket")
        };
        bucket.path(&ns(), key).unwrap()
    }

    fn at(&self, files: Files, oldest: u64) {
        *self.stands.0.lock().unwrap() = (files, oldest);
    }

    /// Puts `object` there, with a type that is not the one in a sealed file.
    async fn put(&self, key: &str, object: Vec<u8>) {
        let attributes = Attributes::from_iter([(Attribute::ContentType, "text/x-object")]);
        let options = PutOptions {
            attributes,
            ..PutOptions::default()
        };
        let path = self.path(key);
        let put = self.store.put_opts(&path, object.into(), options);
        put.await.unwrap();
    }

    async fn stream(&self, key: &str, range: Option<(u64, u64)>) -> Given {
        let opened = self.blobs.open_read(&ns(), key, range).await?;
        Ok(drained(opened.unwrap().1).await)
    }

    /// The answer of a node to a link to `key`.
    async fn link(&self, method: &str, key: &str, range: Option<&str>) -> Answer {
        let ns = ns();
        let url = self.blobs.link_download(&ns, key, false, None, 60);
        let url = url.await.unwrap();
        let path = url.strip_prefix("https://shop.example.com").unwrap();
        let mut request = hyper::Request::builder().method(method).uri(path);
        if let Some(range) = range {
            request = request.header("range", range);
        }
        let request = request.body(http_body_util::Empty::<Bytes>::new()).unwrap();
        let answer = serve::serve(&self.blobs, false, request).await;
        let status = answer.status();
        let headers = answer
            .headers()
            .iter()
            // It counts the seconds that are left.
            .filter(|(name, _)| *name != hyper::header::CACHE_CONTROL)
            .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
            .collect();
        let mut body = answer.into_body();
        let (mut bytes, mut whole) = (Vec::new(), true);
        while let Some(frame) = body.frame().await {
            match frame {
                Ok(frame) => bytes.extend_from_slice(&frame.into_data().unwrap()),
                Err(_) => {
                    whole = false;
                    break;
                }
            }
        }
        Answer {
            status,
            headers,
            body: (bytes, whole),
        }
    }

    /// Every way to read the file `key`, as what each says is wrong with it.
    async fn refusals(&self, key: &str) -> Vec<String> {
        let said = |what: &str, e: Option<BlobError>| match e {
            Some(BlobError::Unavailable(why)) => why,
            other => panic!("{what} of {key}: {other:?}"),
        };
        let blobs = &self.blobs;
        let mut all = vec![
            said("head", blobs.head(&ns(), key).await.err()),
            said("get", blobs.get(&ns(), key).await.err()),
            said("a stream", self.stream(key, None).await.err()),
            said("a part", self.stream(key, Some((1, 2))).await.err()),
            said("a list", blobs.list(&ns(), key, None, 9).await.err()),
        ];
        for (method, range) in [("GET", None), ("HEAD", None), ("GET", Some("bytes=1-2"))] {
            let answer = self.link(method, key, range).await;
            assert_eq!(
                answer.status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{method} {range:?}"
            );
        }
        all.dedup();
        all
    }
}

struct Answer {
    status: StatusCode,
    headers: BTreeMap<String, String>,
    body: (Vec<u8>, bool),
}

async fn drained(source: Source) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    match source {
        Source::Empty => {}
        Source::Bucket(mut stream) => {
            while let Some(part) = stream.next().await {
                match part {
                    Ok(part) => out.extend_from_slice(&part),
                    Err(_) => return (out, false),
                }
            }
        }
        Source::Disk { .. } => panic!("on disk"),
    }
    (out, true)
}

/// Every way to read gives the file, its size and its type, whatever its length is and
/// wherever a part of it begins and ends.
async fn everything_reads(app: &App, sizes: &[usize]) {
    for &size in sizes {
        let file = content(size);
        app.put(KEY, sealed(&file)).await;
        let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
        assert_eq!((info.size, info.content_type.as_str()), (size as u64, KIND));
        assert_eq!(info.key, KEY);
        let (got, bytes) = app.blobs.get(&ns(), KEY).await.unwrap().unwrap();
        assert_eq!((&got.etag, got.size), (&info.etag, info.size));
        assert!(bytes == file, "get, {size}");
        let (listed, _) = app.blobs.list(&ns(), "a/", None, 9).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(
            (listed[0].size, &listed[0].content_type, &listed[0].etag),
            (info.size, &info.content_type, &info.etag)
        );
        assert!(app.stream(KEY, None).await.unwrap() == (file.clone(), true));

        let head = app.link("HEAD", KEY, None).await;
        assert_eq!(head.status, StatusCode::OK);
        assert_eq!(head.headers["content-length"], size.to_string());
        let whole = app.link("GET", KEY, None).await;
        assert_eq!(
            (whole.status, whole.headers),
            (StatusCode::OK, head.headers)
        );
        assert!(whole.body == (file.clone(), true), "link, {size}");

        let mut edges = vec![0, 1, C - 1, C, C + 1, 2 * C, 3 * C, size / 2, size];
        edges.push(size.saturating_sub(1));
        edges.retain(|at| *at <= size);
        edges.sort_unstable();
        edges.dedup();
        for (i, &start) in edges.iter().enumerate() {
            for &end in &edges[i + 1..] {
                let part = &file[start..end];
                let asked = Some((start as u64, (end - start) as u64));
                let got = app.stream(KEY, asked).await.unwrap();
                assert!(got == (part.to_vec(), true), "{start}..{end} of {size}");
                let range = format!("bytes={start}-{}", end - 1);
                let got = app.link("GET", KEY, Some(&range)).await;
                assert_eq!(got.status, StatusCode::PARTIAL_CONTENT);
                assert_eq!(
                    got.headers["content-range"],
                    format!("bytes {start}-{}/{size}", end - 1)
                );
                assert_eq!(got.headers["content-length"], part.len().to_string());
                assert!(got.body == (part.to_vec(), true), "{range} of {size}");
            }
        }
        let past = app.link("GET", KEY, Some(&format!("bytes={size}-"))).await;
        assert_eq!(past.status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(past.headers["content-range"], format!("bytes */{size}"));
    }
    app.store.delete(&app.path(KEY)).await.unwrap();
    assert!(app.blobs.head(&ns(), KEY).await.unwrap().is_none());
    assert!(app.blobs.get(&ns(), KEY).await.unwrap().is_none());
    assert!(
        app.blobs
            .open_read(&ns(), KEY, None)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn an_encrypted_file_reads_as_the_file() {
    for files in LOOKED {
        let sizes = [0, 1, 900, C - 1, C, C + 1, 2 * C, 3 * C + 1];
        everything_reads(&app(files).0, &sizes).await;
    }
}

/// The same through a client of S3, on the server that `WASMKEEP_TEST_S3_BUCKET` and the
/// `AWS_*` variables name.
#[tokio::test]
async fn s3_an_encrypted_file_reads_as_the_file() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let s3 = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    let own = format!("files-{}", wasmkeep_cluster::control::new_request_id());
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::prefix::PrefixStore::new(s3, own));
    for files in LOOKED {
        let app = app_on(Arc::clone(&store), files, false);
        everything_reads(&app, &[0, 1, C, 2 * C + 1]).await;
        // One in the clear, an empty one too, which has no first byte to ask for.
        for size in [0, 5, 3 * C] {
            app.put(KEY, content(size)).await;
            if files == Files::Only {
                assert_eq!(app.refusals(KEY).await.len(), 1);
            } else {
                assert!(app.stream(KEY, None).await.unwrap().0 == content(size));
                let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
                assert_eq!(info.size, size as u64);
            }
        }
        // Another version comes between the two requests of a part.
        app.put(KEY, sealed(&content(3 * C))).await;
        let found = app.blobs.look(&ns(), KEY).await.unwrap().unwrap();
        app.put(KEY, sealed(&content(3 * C + 1))).await;
        let part = app.blobs.open_part(&ns(), found, 5, 5).await;
        assert!(matches!(part, Err(BlobError::Unavailable(_))));
        app.store.delete(&app.path(KEY)).await.unwrap();
    }
}

/// A part takes two requests, the second for the version that the first one read and for no
/// chunk too many; everything else takes one.
#[tokio::test]
async fn what_is_asked_of_the_bucket() {
    let (app, store) = app(Files::Sealed);
    let object = sealed(&content(4 * C));
    let header = (object.len() - 4 * (C + 16)) as u64;
    app.put(KEY, object).await;
    let first = Asked {
        head: false,
        range: Some(0..1024),
        version: None,
    };
    let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
    assert_eq!(store.asked(), std::slice::from_ref(&first));
    app.blobs.list(&ns(), "a", None, 9).await.unwrap();
    assert_eq!(store.asked(), std::slice::from_ref(&first));
    let whole = Asked {
        head: false,
        range: None,
        version: None,
    };
    app.blobs.get(&ns(), KEY).await.unwrap();
    assert_eq!(store.asked(), std::slice::from_ref(&whole));
    app.stream(KEY, None).await.unwrap();
    assert_eq!(store.asked(), [whole]);
    let sealed_chunk = C as u64 + 16;
    let second = Asked {
        head: false,
        range: Some(header + sealed_chunk..header + 3 * sealed_chunk),
        version: Some(info.etag),
    };
    app.stream(KEY, Some((2 * C as u64 - 1, 2))).await.unwrap();
    assert_eq!(store.asked(), [first.clone(), second.clone()]);
    let range = format!("bytes={}-{}", 2 * C - 1, 2 * C);
    app.link("GET", KEY, Some(&range)).await;
    assert_eq!(store.asked(), [first, second]);
}

/// Before an app encrypts its files nobody looks at how one begins: the same requests as
/// ever, and the same bytes, those of a file that looks like an encrypted one too.
#[tokio::test]
async fn an_app_that_made_no_choice_reads_as_before() {
    let mut seen = Vec::new();
    for files in [None, Some(Files::Plain)] {
        let (mut app, store) = app(files.unwrap_or(Files::Plain));
        if files.is_none() {
            let super::super::Backend::Bucket(bucket) = &mut app.blobs.backend else {
                panic!("no bucket")
            };
            Arc::get_mut(bucket).unwrap().reading = std::sync::OnceLock::from(None);
        }
        for object in [content(3 * C), sealed(&content(2 * C)), Vec::new()] {
            app.put(KEY, object.clone()).await;
            let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
            assert_eq!(info.size, object.len() as u64);
            assert_eq!(info.content_type, "text/x-object");
            assert!(app.blobs.get(&ns(), KEY).await.unwrap().unwrap().1 == object);
            assert!(app.stream(KEY, None).await.unwrap() == (object.clone(), true));
            app.blobs.list(&ns(), "", None, 9).await.unwrap();
            if !object.is_empty() {
                let part = app.stream(KEY, Some((3, 9))).await.unwrap();
                assert!(part == (object[3..12].to_vec(), true));
                let part = app.link("GET", KEY, Some("bytes=3-11")).await;
                assert!(part.body == (object[3..12].to_vec(), true));
            }
        }
        let mut asked = store.asked();
        for one in &mut asked {
            one.version = one.version.take().map(|_| "the first one's".into());
        }
        seen.push(asked);
    }
    assert_eq!(seen[0], seen[1]);
    assert!(!seen[0].iter().any(|one| one.range == Some(0..1024)));
}

/// Whoever may write to the bucket puts plain bytes in place of an encrypted file. While the
/// app still takes such files nobody can tell; once it takes encrypted ones only, no way of
/// reading gives a byte of them.
#[tokio::test]
async fn plain_bytes_in_place_of_an_encrypted_file() {
    for size in [0, 1, 900, 3 * C] {
        let (app, _) = app(Files::Sealed);
        app.put(KEY, sealed(b"what the app wrote")).await;
        app.put(KEY, content(size)).await;
        let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
        assert_eq!(info.size, size as u64);
        assert_eq!(info.content_type, "text/x-object");
        assert!(app.blobs.get(&ns(), KEY).await.unwrap().unwrap().1 == content(size));
        assert!(app.stream(KEY, None).await.unwrap() == (content(size), true));
        if size > 1 {
            let part = app.stream(KEY, Some((1, 500))).await.unwrap();
            assert!(part == (content(size)[1..501.min(size)].to_vec(), true));
        }
        app.at(Files::Only, 4);
        let said = app.refusals(KEY).await;
        assert_eq!(
            said,
            [format!(
                "the file `{KEY}` does not open: it is in the clear, and the app takes \
                 encrypted files only"
            )],
            "{size}"
        );
    }
}

/// A plain file of an app from before it chose encryption, with the first bytes of an
/// encrypted one: its name is said, and it is never given as something else.
#[tokio::test]
async fn a_plain_file_that_begins_as_an_encrypted_one_is_an_error() {
    let (app, _) = app(Files::Sealed);
    let mut object = b"WKSEAL\0\x02".to_vec();
    object.extend_from_slice(&content(5000));
    app.put(KEY, object).await;
    let said = app.refusals(KEY).await;
    assert!(said[0].contains(KEY), "{said:?}");
}

/// Another file of the app, one under a number that is taken no more or that nobody has a key
/// for, one that is cut or goes on: refused before a byte is given.
#[tokio::test]
async fn what_is_not_the_file_is_refused() {
    let file = content(2 * C);
    let good = sealed(&file);
    let mut long = good.clone();
    long.push(0);
    for (object, why) in [
        (sealed_as(5, "a/other.png", KIND, &file), "altered"),
        (sealed_as(3, KEY, KIND, &file), "4"),
        (sealed_as(9, KEY, KIND, &file), "there is no data key 9"),
        (good[..good.len() - 1].to_vec(), ""),
        (good[..40].to_vec(), ""),
        (long, ""),
    ] {
        for files in LOOKED {
            let (app, _) = app(files);
            app.put(KEY, object.clone()).await;
            let said = app.refusals(KEY).await;
            assert_eq!(said.len(), 1, "{said:?}");
            assert!(said[0].contains(why) && said[0].contains(KEY), "{said:?}");
        }
    }
}

/// A chunk that is not what was written: the ones before are given, then the answer breaks. It
/// never ends as if the file were over, and a part that does not touch the chunk is good.
#[tokio::test]
async fn an_answer_breaks_at_a_bad_chunk() {
    let file = content(4 * C);
    let good = sealed(&file);
    let header = good.len() - 4 * (C + 16);
    for bad in 0..4 {
        let (app, _) = app(Files::Sealed);
        let mut object = good.clone();
        object[header + bad * (C + 16) + 77] ^= 1;
        app.put(KEY, object).await;
        // Its head is good, and so is its place in a list.
        app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
        assert!(app.blobs.get(&ns(), KEY).await.is_err());
        let link = app.link("GET", KEY, None).await;
        if bad == 0 {
            assert!(app.stream(KEY, None).await.is_err());
            assert_eq!(link.status, StatusCode::SERVICE_UNAVAILABLE);
        } else {
            let given = (file[..bad * C].to_vec(), false);
            assert!(app.stream(KEY, None).await.unwrap() == given, "{bad}");
            assert_eq!(link.status, StatusCode::OK);
            assert!(link.body == given, "{bad}");
        }
        for chunk in 0..4 {
            let start = (chunk * C + 9) as u64;
            let part = app.stream(KEY, Some((start, 20))).await;
            let range = format!("bytes={start}-{}", start + 19);
            let link = app.link("GET", KEY, Some(&range)).await;
            if chunk == bad {
                assert!(part.is_err());
                assert_eq!(link.status, StatusCode::SERVICE_UNAVAILABLE);
            } else {
                let want = (file[start as usize..][..20].to_vec(), true);
                assert!(part.unwrap() == want);
                assert!(link.body == want);
            }
        }
    }
}

/// A guest that reads a stream gets the chunks before a bad one, then an error: not the end
/// of a file.
#[tokio::test]
async fn a_guests_stream_fails_at_a_bad_chunk() {
    let file = content(4 * C);
    let mut object = sealed(&file);
    let at = object.len() - (C + 16);
    object[at] ^= 1;
    let (app, _) = app(Files::Sealed);
    app.put(KEY, object).await;
    let mut guest = Caller::new(Some(Arc::new(app.blobs)), ns(), Gate::Free);
    let mut table = wasmtime::component::ResourceTable::new();
    let opened = guest.open_read(&mut table, KEY.into(), None).await;
    let (info, stream) = opened.unwrap().unwrap().unwrap();
    assert_eq!(
        (info.size, info.content_type.as_str()),
        (4 * C as u64, KIND)
    );
    let stream = table.get_mut(&stream).unwrap();
    let mut got = Vec::new();
    let end = loop {
        stream.ready().await;
        match stream.read(1 << 20) {
            Ok(bytes) => got.extend_from_slice(&bytes),
            Err(end) => break end,
        }
    };
    assert!(got == file[..3 * C]);
    match end {
        StreamError::LastOperationFailed(why) => {
            assert!(why.to_string().contains("altered"), "{why}");
        }
        other => panic!("{other}"),
    }
}

/// An answer of the bucket that stops too early, between two chunks or within one, or that
/// gives more than was asked for, breaks what is given: no file ends there.
#[tokio::test]
async fn an_answer_that_is_short_or_long_breaks() {
    let file = content(4 * C);
    let good = sealed(&file);
    let header = good.len() - 4 * (C + 16);
    for (len, chunks) in [
        (header + 2 * (C + 16), 2),
        (header + 2 * (C + 16) + 500, 2),
        (header + 4 * (C + 16) - 1, 3),
    ] {
        let (app, store) = app(Files::Sealed);
        app.put(KEY, good.clone()).await;
        store.answers(move |_, mut bytes| {
            bytes.truncate(len);
            bytes
        });
        let got = app.stream(KEY, None).await.unwrap();
        assert!(got == (file[..chunks * C].to_vec(), false), "{len}");
        assert!(app.blobs.get(&ns(), KEY).await.is_err(), "{len}");
    }
    let (app, store) = app(Files::Sealed);
    app.put(KEY, good.clone()).await;
    store.answers(|_, mut bytes| {
        bytes.push(0);
        bytes
    });
    assert!(!app.stream(KEY, None).await.unwrap().1);
    assert!(app.blobs.get(&ns(), KEY).await.is_err());
    // The second answer of a part: all of its first chunk, and then nothing.
    store.answers(|number, mut bytes| {
        bytes.truncate(if number == 2 { C + 16 } else { bytes.len() });
        bytes
    });
    let got = app.stream(KEY, Some((0, 2 * C as u64))).await.unwrap();
    assert!(got == (file[..C].to_vec(), false));
}

/// The bucket's answer fails in the middle, right after a chunk or within one.
#[tokio::test]
async fn an_answer_that_the_bucket_breaks_off_breaks() {
    let file = content(4 * C);
    let object = sealed(&file);
    let header = object.len() - 4 * (C + 16);
    let (app, store) = app(Files::Only);
    app.put(KEY, object).await;
    for more in [0, 700] {
        *store.fails_after.lock().unwrap() = Some(header + 2 * (C + 16) + more);
        let given = (file[..2 * C].to_vec(), false);
        assert!(app.stream(KEY, None).await.unwrap() == given);
        assert!(app.link("GET", KEY, None).await.body == given);
        let part = app.stream(KEY, Some((0, 3 * C as u64))).await.unwrap();
        assert!(part == given);
        app.blobs.get(&ns(), KEY).await.unwrap_err();
    }
}

/// The file is written again between the two requests of a part: a guest and a link look again, and
/// get the new one. Never an altered file, nor parts of two versions.
#[tokio::test]
async fn a_file_written_again_between_the_two_requests() {
    let old = content(3 * C);
    let new: Vec<u8> = old.iter().map(|b| b ^ 0xff).collect();
    // Also on a bucket that gives whatever version is there.
    for any_version in [false, true] {
        for files in LOOKED {
            let (app, store) = app(files);
            store.any_version.store(any_version, Ordering::SeqCst);
            app.put(KEY, sealed(&old)).await;
            *store.before.lock().unwrap() = Some((2, sealed(&new)));
            let got = app.stream(KEY, Some((9, 9))).await.unwrap();
            assert!(got == (new[9..18].to_vec(), true));
            app.put(KEY, sealed(&old)).await;
            store.asked();
            *store.before.lock().unwrap() = Some((2, sealed(&new)));
            let got = app.link("GET", KEY, Some("bytes=9-17")).await;
            assert_eq!(got.status, StatusCode::PARTIAL_CONTENT);
            assert!(store.before.lock().unwrap().is_none());
            assert!(got.body == (new[9..18].to_vec(), true));
        }
    }
}

/// The same with a file in the clear, which a sealed one replaces, as the nodes do to each file from
/// before: a guest that never wrote it again gets its bytes. On a bucket that gives whatever version
/// is there the sealed ones would pass for the file.
#[tokio::test]
async fn a_sealed_file_never_comes_for_a_part_of_a_plain_one() {
    let old = content(3 * C);
    // The same file, an object of the same length, and another.
    for file in [old.clone(), content(3 * C - 122 - 3 * 16), content(9)] {
        let new = sealed(&file);
        for any_version in [false, true] {
            let (app, store) = app(Files::Sealed);
            store.any_version.store(any_version, Ordering::SeqCst);
            app.put(KEY, old.clone()).await;
            *store.before.lock().unwrap() = Some((2, new.clone()));
            let got = app.stream(KEY, Some((3, 6))).await.unwrap();
            assert!(got == (file[3..9].to_vec(), true));
        }
    }
}

/// What the app takes no more is refused before its key is asked for, and a key that nobody
/// could ask for says nothing of the file.
#[tokio::test]
async fn a_key_that_cannot_be_asked_for_is_no_fault_of_the_file() {
    let (app, _) = app(Files::Only);
    app.put(KEY, sealed_as(8, KEY, KIND, b"file")).await;
    match app.blobs.head(&ns(), KEY).await {
        Err(BlobError::Unavailable(why)) => assert_eq!(why, "no answer"),
        other => panic!("{other:?}"),
    }
    app.at(Files::Only, 9);
    let said = app.refusals(KEY).await;
    assert!(said[0].contains("data key 8"), "{said:?}");
}

/// One wrong answer is read again before a file is called altered; two of them are enough.
#[tokio::test]
async fn an_object_is_read_again_before_it_is_called_altered() {
    let file = content(2 * C);
    let (app, store) = app(Files::Only);
    app.put(KEY, sealed(&file)).await;
    let flip = |bad: std::ops::RangeInclusive<usize>, at: usize| {
        store.answers(move |number, mut bytes| {
            if bad.contains(&number) {
                bytes[at] ^= 1;
            }
            bytes
        });
    };
    flip(1..=1, 100);
    app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
    assert_eq!(store.asked().len(), 2);
    flip(1..=2, 100);
    app.blobs.head(&ns(), KEY).await.unwrap_err();
    assert_eq!(store.asked().len(), 2);
    flip(1..=1, 5000);
    assert!(app.blobs.get(&ns(), KEY).await.unwrap().unwrap().1 == file);
    flip(1..=1, 5000);
    assert!(app.stream(KEY, None).await.unwrap() == (file.clone(), true));
    // Of a part: its second request, then both again.
    flip(2..=2, 500);
    assert!(app.stream(KEY, Some((3, 3))).await.unwrap() == (file[3..6].to_vec(), true));
    assert_eq!(store.asked().len(), 4);
    flip(2..=4, 500);
    app.stream(KEY, Some((3, 3))).await.unwrap_err();
}

/// A type so long that the header does not end within the first request.
#[tokio::test]
async fn a_header_longer_than_the_first_request() {
    let kind = format!("application/{}", "x".repeat(3000));
    let file = content(C + 9);
    for size in [0, C + 9] {
        let (app, store) = app(Files::Only);
        let object = sealed_as(5, KEY, &kind, &file[..size]);
        app.put(KEY, object.clone()).await;
        let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
        assert_eq!((info.content_type, info.size), (kind.clone(), size as u64));
        let asked = store.asked();
        assert_eq!(asked.len(), 2);
        assert_eq!(asked[1].version, Some(info.etag));
        assert!(app.stream(KEY, None).await.unwrap() == (file[..size].to_vec(), true));
        if size > 0 {
            let part = app.stream(KEY, Some((C as u64 - 2, 4))).await.unwrap();
            assert!(part == (file[C - 2..C + 2].to_vec(), true));
        }
        // Written again between the two: no header of two versions.
        store.asked();
        *store.before.lock().unwrap() = Some((2, sealed(b"new")));
        app.blobs.head(&ns(), KEY).await.unwrap_err();
    }
}

/// A list with a file that does not open is an error that names it: without it, nobody would
/// know that the file is there.
#[tokio::test]
async fn a_list_names_the_file_that_does_not_open() {
    let (app, _) = app(Files::Only);
    app.put("a", sealed_as(5, "a", KIND, b"one")).await;
    app.put("b", b"in the clear".to_vec()).await;
    match app.blobs.list(&ns(), "", None, 9).await {
        Err(BlobError::Unavailable(why)) => assert!(why.contains("`b`"), "{why}"),
        other => panic!("{other:?}"),
    }
    app.blobs.list(&ns(), "a", None, 9).await.unwrap();
}

/// No more of an object is taken from the bucket than what was given asks for, by some
/// pieces: a large file never lies in memory.
#[tokio::test]
async fn a_file_is_never_held_whole() {
    let (app, store) = app(Files::Sealed);
    let size = super::super::MAX_BUFFERED as usize + 1;
    app.put(KEY, sealed(&content(size))).await;
    let taken = || store.taken.swap(0, Ordering::SeqCst);
    let (_, source) = app
        .blobs
        .open_read(&ns(), KEY, None)
        .await
        .unwrap()
        .unwrap();
    let Source::Bucket(mut stream) = source else {
        panic!("no stream")
    };
    let (mut given, mut most) = (0, 0);
    while let Some(part) = stream.next().await {
        most = most.max(store.taken.load(Ordering::SeqCst) - given);
        given += part.unwrap().len() as u64;
    }
    assert_eq!(given, size as u64);
    // One chunk, the tags of those before, and what one piece holds beyond.
    assert!(most < 2 * C as u64, "{most}");
    taken();
    // Too large for one call: said after its beginning.
    let whole = app.blobs.get(&ns(), KEY).await;
    assert!(matches!(whole, Err(BlobError::TooLarge)));
    assert!(taken() <= PIECE as u64);
    app.blobs.head(&ns(), KEY).await.unwrap();
    assert_eq!(taken(), 1024);
    app.stream(KEY, Some((5 * C as u64, 1))).await.unwrap();
    assert_eq!(taken(), 1024 + C as u64 + 16);
    // The largest that one call takes.
    let largest = content(size - 1);
    app.put(KEY, sealed(&largest)).await;
    assert!(app.blobs.get(&ns(), KEY).await.unwrap().unwrap().1 == largest);
}

/// Links lead to nodes once the app encrypts its files.
#[tokio::test]
async fn links_lead_to_the_bucket_only_before_files_are_encrypted() {
    for (files, node) in [
        (Files::Plain, false),
        (Files::Sealed, true),
        (Files::Only, true),
    ] {
        let app = app_on(Arc::new(InMemory::new()), files, true);
        app.put(KEY, sealed(b"file")).await;
        let ns = ns();
        let url = app.blobs.link_download(&ns, KEY, false, None, 60);
        let url = url.await.unwrap();
        let leads = url.starts_with("https://shop.example.com/");
        assert_eq!(leads, node, "{files:?}: {url}");
    }
}

/// A token as whoever reads the bucket can make one: under the key that is derived from
/// `cluster/secret`, which lies there in the clear.
fn forged(grant: token::Grant, key: &str) -> String {
    let token = token::Token {
        tenant: "acme".into(),
        app: "shop".into(),
        epoch: "00112233aabbccdd".into(),
        namespace: ns().rel().to_owned(),
        key: key.to_owned(),
        expires_at_ms: super::super::now_ms() + 60_000,
        grant,
    };
    let spelled = token.seal(&token::mac_key(b"k", "acme", "shop").unwrap());
    format!("{}{spelled}", links::NODE_LINK_PATH)
}

/// Nobody gets a file of an app that encrypts its files, nor writes one, with a link signed
/// under what the bucket holds: such an app's links are signed under the secrets keys alone.
#[tokio::test]
async fn a_link_signed_with_what_the_bucket_holds_opens_no_encrypted_file() {
    for (files, got, put) in [
        (Files::Plain, StatusCode::OK, StatusCode::CREATED),
        // The file here begins as an encrypted one does.
        (
            Files::Unsure,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (Files::Sealed, StatusCode::FORBIDDEN, StatusCode::FORBIDDEN),
        (Files::Only, StatusCode::FORBIDDEN, StatusCode::FORBIDDEN),
    ] {
        let app = app_on(Arc::new(InMemory::new()), files, false);
        app.put(KEY, sealed(b"file")).await;
        let download = token::Grant::Download {
            inline: false,
            filename: None,
        };
        let request = hyper::Request::builder()
            .uri(forged(download, KEY))
            .body(http_body_util::Empty::<Bytes>::new())
            .unwrap();
        let answer = serve::serve(&app.blobs, false, request).await;
        assert_eq!(answer.status(), got, "a download, {files:?}");
        let upload = token::Grant::Upload {
            size: 4,
            content_type: KIND.into(),
        };
        let request = hyper::Request::builder()
            .method("PUT")
            .uri(forged(upload, "a/new.png"))
            .header("content-length", 4)
            .header("content-type", KIND)
            .body(http_body_util::Full::new(Bytes::from_static(b"file")))
            .unwrap();
        let answer = serve::serve(&app.blobs, false, request).await;
        assert_eq!(answer.status(), put, "an upload, {files:?}");
    }
}

/// The path of a link of a node to `key`, as `app` makes it.
async fn link_of(app: &App, key: &str) -> String {
    let ns = ns();
    let url = app.blobs.link_download(&ns, key, false, None, 60);
    let url = url.await.unwrap();
    url.strip_prefix("https://shop.example.com")
        .unwrap()
        .to_owned()
}

async fn asked(app: &App, path: &str) -> StatusCode {
    let request = hyper::Request::builder()
        .uri(path)
        .body(http_body_util::Empty::<Bytes>::new())
        .unwrap();
    serve::serve(&app.blobs, false, request).await.status()
}

/// A change of the secrets key goes node by node: the new one is added everywhere, then the
/// old one removed everywhere. At each step a link from any node is good on every other;
/// once the old key is off a node, nothing that it alone signed opens anything there.
#[tokio::test]
async fn a_link_stays_good_on_every_node_through_a_change_of_the_secrets_key() {
    let (old, new) = (
        SecretsKey::generate().unwrap(),
        SecretsKey::generate().unwrap(),
    );
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let node = |secrets: &[&SecretsKey]| app_of(Arc::clone(&store), Files::Only, false, secrets);
    let before = node(&[&old]);
    before.put(KEY, sealed(b"file")).await;
    // In whatever order a node was given the two.
    let both = [node(&[&old, &new]), node(&[&new, &old])];
    let after = node(&[&new]);
    let good = StatusCode::OK;
    for both in &both {
        // The new key is being added.
        assert_eq!(asked(both, &link_of(&before, KEY).await).await, good);
        assert_eq!(asked(&before, &link_of(both, KEY).await).await, good);
        // The old key is being removed.
        assert_eq!(asked(both, &link_of(&after, KEY).await).await, good);
        assert_eq!(asked(&after, &link_of(both, KEY).await).await, good);
    }
    assert_eq!(asked(&both[0], &link_of(&both[1], KEY).await).await, good);
    // Never over the whole change: no node holds one key while another holds only the other.
    let refused = StatusCode::FORBIDDEN;
    assert_eq!(asked(&after, &link_of(&before, KEY).await).await, refused);
    assert_eq!(asked(&before, &link_of(&after, KEY).await).await, refused);
}

/// A node without a secrets key makes no link to an encrypted file and takes none; one of an
/// app whose files are in the clear goes on as it did.
#[tokio::test]
async fn a_node_without_a_secrets_key_neither_makes_nor_takes_a_link_to_an_encrypted_file() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let with = app_of(Arc::clone(&store), Files::Only, false, &[secrets_key()]);
    let without = app_of(Arc::clone(&store), Files::Only, false, &[]);
    with.put(KEY, sealed(b"file")).await;
    let made = without
        .blobs
        .link_download(&ns(), KEY, false, None, 60)
        .await;
    let Err(BlobError::Unavailable(why)) = made else {
        panic!("{made:?}");
    };
    assert!(why.contains("--secrets-key"), "{why}");
    let upload = without
        .blobs
        .link_upload(&ns(), "a/new.png", 4, KIND, 60)
        .await;
    assert!(
        matches!(upload, Err(BlobError::Unavailable(_))),
        "{upload:?}"
    );
    let path = link_of(&with, KEY).await;
    assert_eq!(asked(&without, &path).await, StatusCode::FORBIDDEN);
    assert_eq!(asked(&with, &path).await, StatusCode::OK);
    let plain = app_of(Arc::new(InMemory::new()), Files::Plain, false, &[]);
    plain.put(KEY, b"file".to_vec()).await;
    assert_eq!(
        asked(&plain, &link_of(&plain, KEY).await).await,
        StatusCode::OK
    );
}

/// A link is of the app, the bucket prefix and the epoch that it was made for, and of the
/// moment: one made while the files were in the clear is refused once they are encrypted.
#[tokio::test]
async fn a_link_follows_how_the_files_stand_and_is_of_one_app() {
    let app = app_on(Arc::new(InMemory::new()), Files::Plain, false);
    app.put(KEY, sealed(b"file")).await;
    let early = link_of(&app, KEY).await;
    assert_eq!(asked(&app, &early).await, StatusCode::OK);
    app.stands.0.lock().unwrap().0 = Files::Only;
    assert_eq!(asked(&app, &early).await, StatusCode::FORBIDDEN);
    let late = link_of(&app, KEY).await;
    assert_ne!(early.len(), late.len());
    assert_eq!(asked(&app, &late).await, StatusCode::OK);
    // The same record under the key of another app, or of another prefix, of the same
    // secrets key: refused.
    let record = token::Token {
        tenant: "acme".into(),
        app: "shop".into(),
        epoch: "00112233aabbccdd".into(),
        namespace: ns().rel().to_owned(),
        key: KEY.to_owned(),
        expires_at_ms: super::super::now_ms() + 60_000,
        grant: token::Grant::Download {
            inline: false,
            filename: None,
        },
    };
    for (prefix, name) in [("p/", "blog"), ("q/", "shop")] {
        let place = crate::secrets::Place::new(prefix, "acme", name);
        let other = token::Sealed::new(vec![secrets_key().link_key(&place).unwrap()]);
        let spelled = record.seal_under(&other).unwrap();
        let path = format!("{}{spelled}", links::NODE_LINK_PATH);
        assert_eq!(asked(&app, &path).await, StatusCode::FORBIDDEN, "{name}");
    }
    // Another epoch, as after a restore or `deploy --recreate`, under the right key.
    let record = token::Token {
        epoch: "ffeeddccbbaa0099".into(),
        ..record
    };
    let spelled = record.seal_under(&link_keys(&[secrets_key()])).unwrap();
    let path = format!("{}{spelled}", links::NODE_LINK_PATH);
    assert_eq!(asked(&app, &path).await, StatusCode::FORBIDDEN);
}

/// A link that was given out before links began to lead to nodes is good until it ends, and
/// opens nothing that is encrypted: not on a node either that hears only then that a file is.
/// From that step on a node signs under the secrets keys.
#[tokio::test]
async fn a_link_from_before_the_first_step_opens_files_in_the_clear_alone() {
    let app = app_on(Arc::new(InMemory::new()), Files::Plain, false);
    app.put("clear", content(9)).await;
    app.put(KEY, sealed(b"file")).await;
    let (clear, marked) = (link_of(&app, "clear").await, link_of(&app, KEY).await);
    for files in [Files::Links, Files::LinksUnsure, Files::Unsure] {
        app.stands.0.lock().unwrap().0 = files;
        assert_eq!(asked(&app, &clear).await, StatusCode::OK, "{files:?}");
    }
    let part = |path: &str| {
        let request = hyper::Request::builder()
            .uri(path)
            .header("range", "bytes=0-1");
        request.body(http_body_util::Empty::<Bytes>::new()).unwrap()
    };
    let head = |path: &str| {
        let request = hyper::Request::builder().method("HEAD").uri(path);
        request.body(http_body_util::Empty::<Bytes>::new()).unwrap()
    };
    let whole = |path: &str| {
        let request = hyper::Request::builder().uri(path);
        request.body(http_body_util::Empty::<Bytes>::new()).unwrap()
    };
    // What is refused then is not counted as good.
    let good = || {
        let page = crate::metrics::render(crate::metrics::Gauges::default());
        let of = |line: &&str| {
            line.starts_with("wasmkeep_blob_node_link_requests_total")
                && line.contains("outcome=\"ok\"")
        };
        page.lines().find(of).unwrap().to_owned()
    };
    let before = good();
    for request in [part(&marked), head(&marked), whole(&marked)] {
        app.stands.0.lock().unwrap().0 = Files::Links;
        *app.stands.1.lock().unwrap() = Some(Files::Sealed);
        let answer = serve::serve(&app.blobs, false, request).await;
        assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(good(), before);
    // What a node signs at that step is good now, and once files are encrypted.
    // Also of one that lost its lease since: the next step may come without it.
    for signs in [Files::Links, Files::LinksUnsure] {
        app.stands.0.lock().unwrap().0 = signs;
        let late = link_of(&app, "clear").await;
        assert_ne!(clear.len(), late.len(), "{signs:?}");
        for files in [Files::Plain, Files::Links, Files::Sealed] {
            app.stands.0.lock().unwrap().0 = files;
            assert_eq!(asked(&app, &late).await, StatusCode::OK, "{files:?}");
        }
    }
    // One without a lease that knows of no step signs as before.
    app.stands.0.lock().unwrap().0 = Files::Unsure;
    assert_eq!(link_of(&app, "clear").await.len(), clear.len());
}

/// An upload's body can take an hour. One by a link that whoever reads the bucket can make is not
/// stored if files are encrypted by then; one by a link that a secrets key signed is.
#[tokio::test]
async fn an_upload_by_a_link_of_the_first_form_ends_with_the_step_that_encrypts() {
    let app = app_on(Arc::new(InMemory::new()), Files::Links, false);
    let grant = token::Grant::Upload {
        size: 4,
        content_type: KIND.into(),
    };
    let of = ns();
    let signed = app.blobs.link_upload(&of, "a/signed.png", 4, KIND, 60);
    let (signed, _) = signed.await.unwrap();
    let signed = signed.strip_prefix("https://shop.example.com").unwrap();
    for (path, key, turns, status) in [
        (
            forged(grant.clone(), "a/1.png"),
            "a/1.png",
            false,
            StatusCode::CREATED,
        ),
        (
            forged(grant, "a/2.png"),
            "a/2.png",
            true,
            StatusCode::FORBIDDEN,
        ),
        (signed.to_owned(), "a/signed.png", true, StatusCode::CREATED),
    ] {
        app.at(Files::Links, 0);
        let stands = Arc::clone(&app.stands);
        let body = futures_util::stream::once(async move {
            if turns {
                stands.0.lock().unwrap().0 = Files::Sealed;
            }
            Ok::<_, std::convert::Infallible>(hyper::body::Frame::data(Bytes::from_static(b"file")))
        });
        let request = hyper::Request::builder()
            .method("PUT")
            .uri(path)
            .header("content-length", 4)
            .header("content-type", KIND)
            .body(http_body_util::StreamBody::new(Box::pin(body)))
            .unwrap();
        let answer = serve::serve(&app.blobs, false, request).await;
        assert_eq!(answer.status(), status, "{key}");
        let there = app.blobs.head(&ns(), key).await.unwrap().is_some();
        assert_eq!(there, status == StatusCode::CREATED, "{key}");
    }
}

/// Of two nodes one is told first that files are encrypted. What it writes is a file for the other
/// too, which is still at the step before and finds out; no link of either leads to the bucket.
/// Until any is told, a file that begins as an encrypted one is what it is.
#[tokio::test]
async fn a_node_at_the_step_before_opens_what_another_encrypted() {
    for told in [true, false] {
        let app = app_on(Arc::new(InMemory::new()), Files::Links, true);
        let file = content(C + 9);
        let object = sealed(&file);
        app.put(KEY, object.clone()).await;
        let is = if told { &file } else { &object };
        let there = || {
            if told {
                *app.stands.1.lock().unwrap() = Some(Files::Sealed);
            }
            app.at(Files::Links, 0);
        };
        // The oldest and the newest number of the line that it is told of.
        let oldest = |app: &App| app.stands.0.lock().unwrap().1 = 4;
        there();
        oldest(&app);
        let info = app.blobs.head(&ns(), KEY).await.unwrap().unwrap();
        assert_eq!(info.size, is.len() as u64);
        there();
        let (_, got) = app.blobs.get(&ns(), KEY).await.unwrap().unwrap();
        assert!(got == *is);
        there();
        assert!(app.stream(KEY, None).await.unwrap() == (is.clone(), true));
        there();
        let part = app.stream(KEY, Some((3, 100))).await.unwrap();
        assert!(part == (is[3..103].to_vec(), true));
        there();
        let listed = app.blobs.list(&ns(), "", None, 9).await.unwrap().0;
        assert_eq!(listed[0].size, is.len() as u64);
        there();
        assert!(app.link("GET", KEY, None).await.body == (is.clone(), true));
    }
}

/// Without a lease a node does not hear that files are encrypted now. It gives out one that is
/// surely in the clear, never one that may be encrypted, and stores none.
#[tokio::test]
async fn a_node_without_a_lease_gives_no_sealed_bytes_and_stores_nothing() {
    let (app, _) = app(Files::Unsure);
    let file = content(C + 9);
    app.put("clear", file.clone()).await;
    assert!(app.stream("clear", None).await.unwrap() == (file.clone(), true));
    app.put(KEY, sealed(&file)).await;
    for why in app.refusals(KEY).await {
        assert!(why.contains("no lease"), "{why}");
    }
    let write = Write {
        content_type: KIND.into(),
        condition: Condition::Any,
    };
    let put = app.blobs.put(&ns(), "new", file, write, &Gate::Free).await;
    assert!(matches!(put, Err(BlobError::Unavailable(why)) if why.contains("no lease")));
}
