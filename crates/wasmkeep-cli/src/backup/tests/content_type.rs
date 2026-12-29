//! A file that was stored again with the same bytes and another content type, in a bucket whose
//! `ETag` is of the bytes alone: the next backup has the type that is there.
use super::*;
use futures_util::stream::BoxStream;
use object_store::{GetOptions, GetResult, PutMultipartOptions, PutPayload, PutResult};

type Time = chrono::DateTime<chrono::Utc>;

/// A bucket whose `ETag` of a file is the digest of it, as S3's is of one that came in one request.
#[derive(Debug)]
pub(super) struct ByContent {
    inner: Store,
    /// The keys of the files that were asked for, and whether only for what is known of them.
    asked: std::sync::Mutex<Vec<(String, bool)>>,
    /// By how much each object is older than it is whose key contains `aged`. What else is in the
    /// bucket says what time it is there.
    older_secs: std::sync::atomic::AtomicI64,
    aged: &'static str,
    /// The time of all of those, where it is not theirs.
    stamp: Option<Time>,
}

impl std::fmt::Display for ByContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a bucket with ETags by content")
    }
}

type Aged = (&'static str, i64, Option<Time>);

async fn by_content(
    store: &Store,
    mut meta: ObjectMeta,
    (aged, older_secs, stamp): Aged,
) -> object_store::Result<ObjectMeta> {
    if meta.location.as_ref().contains("/blobs/") {
        let body = store.get(&meta.location).await?.bytes().await?;
        meta.e_tag = Some(digest(&body));
    }
    if meta.location.as_ref().contains(aged) {
        let written = stamp.unwrap_or(meta.last_modified);
        meta.last_modified = written - chrono::Duration::seconds(older_secs);
    }
    Ok(meta)
}

impl ByContent {
    pub(super) fn of(inner: &Store, aged: &'static str, older_secs: i64) -> Self {
        Self {
            inner: inner.clone(),
            asked: Default::default(),
            older_secs: older_secs.into(),
            aged,
            stamp: None,
        }
    }
    fn aged(&self) -> Aged {
        let older = self.older_secs.load(std::sync::atomic::Ordering::SeqCst);
        (self.aged, older, self.stamp)
    }
}

#[async_trait::async_trait]
impl ObjectStore for ByContent {
    async fn put_opts(
        &self,
        p: &Key,
        b: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Key,
        o: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Key, o: GetOptions) -> object_store::Result<GetResult> {
        if p.as_ref().contains("/blobs/") {
            self.asked.lock().unwrap().push((p.to_string(), o.head));
        }
        let mut got = self.inner.get_opts(p, o).await?;
        got.meta = by_content(&self.inner, got.meta, self.aged()).await?;
        Ok(got)
    }
    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (inner, aged) = (self.inner.clone(), self.aged());
        self.inner
            .list(prefix)
            .and_then(move |meta| {
                let inner = inner.clone();
                async move { by_content(&inner, meta, aged).await }
            })
            .boxed()
    }
    fn delete_stream(
        &self,
        s: BoxStream<'static, object_store::Result<Key>>,
    ) -> BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(s)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &Key,
        b: &Key,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

#[tokio::test]
async fn a_file_stored_again_with_another_type_is_backed_up_with_it() {
    let f = Fixture::new().await;
    let counted = Arc::new(ByContent::of(&f.source, "/blobs/", 0));
    let source: Store = counted.clone();
    let front = "_front/main/0";
    let store = async |name: &str, kind: &str| {
        put_file(&source, &fresh_epoch(), front, name, b"png", kind).await;
    };
    store("logo", "application/octet-stream").await;
    store("other", "image/gif").await;
    let types = async |id: &str| -> BTreeMap<String, String> {
        let run = load(&f.dest, "", id).await.unwrap();
        let entries = files::entries(&f.dest, "", &run.apps[0]).await.unwrap();
        let of = |entry: Value| {
            let field = |name: &str| entry[name].as_str().unwrap().to_owned();
            (field("rel"), field("content_type"))
        };
        entries.into_iter().map(of).collect()
    };
    let expected = |logo: &str| {
        BTreeMap::from([
            (format!("{front}/logo"), logo.to_owned()),
            (format!("{front}/other"), "image/gif".to_owned()),
        ])
    };
    let first = create(&f.args(), &source, "", &f.dest, "").await.unwrap();
    assert_eq!(types(&first).await, expected("application/octet-stream"));

    store("logo", "image/png").await;
    counted.asked.lock().unwrap().clear();
    let second = create(&f.args(), &source, "", &f.dest, "").await.unwrap();
    assert_eq!(types(&second).await, expected("image/png"));
    // The bytes are in the archive: neither was read again.
    let asked = || std::mem::take(&mut *counted.asked.lock().unwrap());
    let of_two = asked();
    assert!(
        of_two.len() == 2 && of_two.iter().all(|(_, head)| *head),
        "{of_two:?}"
    );
    // Of a file that is not new its time is kept, and nothing is asked while it is the same.
    counted
        .older_secs
        .store(3600, std::sync::atomic::Ordering::SeqCst);
    for requests in [2, 0] {
        let id = create(&f.args(), &source, "", &f.dest, "").await.unwrap();
        assert_eq!(types(&id).await, expected("image/png"));
        assert_eq!(asked().len(), requests);
    }
    store("logo", "image/webp").await;
    let last = create(&f.args(), &source, "", &f.dest, "").await.unwrap();
    assert_eq!(types(&last).await, expected("image/webp"));
    assert_eq!(asked().len(), 1);
}

/// The clock of the archive says nothing of the source's: 90 seconds ahead, it does not make a file
/// old that was written just now, and that is written again with the same time.
#[tokio::test]
async fn the_archives_clock_does_not_say_that_a_file_is_old() {
    let f = Fixture::new().await;
    let source: Store = Arc::new(ByContent {
        stamp: Some(chrono::Utc::now()),
        ..ByContent::of(&f.source, "/blobs/", 0)
    });
    let archive: Store = Arc::new(ByContent::of(&f.dest, "started", -90));
    for kind in ["application/octet-stream", "image/png"] {
        put_file(
            &source,
            &fresh_epoch(),
            "_front/main/0",
            "logo",
            b"png",
            kind,
        )
        .await;
        let id = create(&f.args(), &source, "", &archive, "").await.unwrap();
        let run = load(&f.dest, "", &id).await.unwrap();
        let entries = files::entries(&f.dest, "", &run.apps[0]).await.unwrap();
        assert_eq!(entries[0]["content_type"], kind);
    }
}
