use super::*;

pub(super) struct Fixture {
    pub(super) _dir: tempfile::TempDir,
    pub(super) source: Store,
    pub(super) dest: Store,
    pub(super) db: wasmkeep_storage::ActorDb,
}
impl Fixture {
    pub(super) async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::new(
            StorageConfig::new(dir.path()),
            StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "acme".into(),
            },
        );
        let mut db = storage.open("counter", "alice").unwrap();
        db.exec("CREATE TABLE counts(n INTEGER)", &[]).unwrap();
        db.exec("INSERT INTO counts VALUES(1)", &[]).unwrap();
        db.set_alarm(123456).unwrap();
        db.start_capture().unwrap();
        let source: Store = Arc::new(object_store::memory::InMemory::new());
        let dest: Store = Arc::new(object_store::memory::InMemory::new());
        let bytes = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
        put(
            &source,
            &format!(
                "state/acme/shop/actors/counter/alice/{}",
                snapshot_key(SegmentId {
                    generation: 1,
                    txid: 1
                })
            ),
            bytes,
            false,
        )
        .await
        .unwrap();
        db.take_changes().unwrap();
        put(
            &source,
            "apps/acme/shop/current",
            b"v1 1 3\n".to_vec(),
            false,
        )
        .await
        .unwrap();
        put(
            &source,
            "apps/acme/shop/v1/manifest",
            b"wasmkeep-manifest 1\n".to_vec(),
            false,
        )
        .await
        .unwrap();
        set_floor(&source, NINETEEN).await;
        Self {
            _dir: dir,
            source,
            dest,
            db,
        }
    }
    pub(super) fn args(&self) -> Create {
        Create {
            bucket: "s3://source".into(),
            to: "s3://destination".into(),
            app: Some(("acme".into(), "shop".into())),
            all: false,
            history: History::All,
            require_continuous: None,
            history_retention_secs: 3600,
            cache: Some(self._dir.path().join("cache")),
            to_env: None,
            secrets: Default::default(),
            endpoint: None,
        }
    }
    pub(super) async fn create(&self) -> String {
        create(&self.args(), &self.source, "", &self.dest, "")
            .await
            .unwrap();
        latest(&self.dest, "").await.unwrap().unwrap()
    }
    pub(super) async fn increment(&mut self) {
        self.db.exec("UPDATE counts SET n=2", &[]).unwrap();
        let bytes = self
            .db
            .take_changes()
            .unwrap()
            .unwrap()
            .to_ltx(2, 2, 200)
            .unwrap();
        let segment = Segment {
            id: SegmentId {
                generation: 1,
                txid: 2,
            },
            parent_generation: 1,
        };
        put(
            &self.source,
            &format!(
                "state/acme/shop/actors/counter/alice/{}",
                segment_key(&segment)
            ),
            bytes,
            false,
        )
        .await
        .unwrap();
    }
}
#[derive(Debug)]
pub(super) struct ReadOnly {
    pub(super) inner: Store,
    pub(super) gets: std::sync::atomic::AtomicUsize,
    pub(super) collect: std::sync::Mutex<Option<(Key, Key, Vec<u8>)>>,
    pub(super) collect_after: usize,
    pub(super) fail_collect: bool,
}
impl std::fmt::Display for ReadOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("read-only backup source")
    }
}
#[async_trait::async_trait]
impl ObjectStore for ReadOnly {
    async fn put_opts(
        &self,
        _: &Key,
        _: object_store::PutPayload,
        _: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("source PUT")
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("source multipart")
    }
    async fn get_opts(
        &self,
        path: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let count = self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let collect = if path.as_ref().starts_with("state/") && count >= self.collect_after {
            self.collect.lock().unwrap().take()
        } else {
            None
        };
        if let Some((old, new, bytes)) = collect {
            self.inner
                .put_opts(&new, bytes.into(), PutOptions::default())
                .await?;
            self.inner.delete(&old).await?;
            if self.fail_collect {
                return Err(object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "injected later GET failure".into(),
                });
            }
        }
        self.inner.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        // Like the S3 paginated stream, this must not be polled after EOF.
        futures_util::stream::unfold(self.inner.list(prefix), |mut stream| async {
            stream.next().await.map(|meta| (meta, stream))
        })
        .boxed()
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    async fn list_with_delimiter(
        &self,
        _: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        panic!("unexpected delimiter list")
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("source COPY")
    }
}
/// A source that lists `key` but answers every read of it as missing,
/// counting them: a key that keeps changing under the reader.
#[derive(Debug)]
pub(super) struct Unreadable {
    pub(super) inner: Store,
    pub(super) key: Key,
    pub(super) misses: std::sync::atomic::AtomicUsize,
}
impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("source with an unreadable key")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Unreadable {
    async fn put_opts(
        &self,
        _: &Key,
        _: object_store::PutPayload,
        _: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("source PUT")
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("source multipart")
    }
    async fn get_opts(
        &self,
        path: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if *path == self.key {
            self.misses
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: "listed, never readable".into(),
            });
        }
        self.inner.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures_util::stream::unfold(self.inner.list(prefix), |mut stream| async {
            stream.next().await.map(|meta| (meta, stream))
        })
        .boxed()
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    async fn list_with_delimiter(
        &self,
        _: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        panic!("unexpected delimiter list")
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("source COPY")
    }
}
#[derive(Debug)]
pub(super) struct FailMutation {
    pub(super) inner: Store,
    pub(super) count: Arc<std::sync::atomic::AtomicUsize>,
    pub(super) fail: usize,
    pub(super) lost: bool,
    pub(super) stray: bool,
}
impl std::fmt::Display for FailMutation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("restore fault injection")
    }
}
fn mutation(count: &std::sync::atomic::AtomicUsize, fail: usize) -> object_store::Result<()> {
    if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == fail {
        Err(object_store::Error::Generic {
            store: "test",
            source: "injected mutation failure".into(),
        })
    } else {
        Ok(())
    }
}
#[async_trait::async_trait]
impl ObjectStore for FailMutation {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if !self.lost {
            mutation(&self.count, self.fail)?;
        }
        let result = self.inner.put_opts(key, payload, opts).await;
        let floors_written = key.as_ref().starts_with("state/acme/shop/leases/")
            || key.as_ref() == "state/acme/shop/generation-floor";
        if self.stray && floors_written {
            let original = list_bounded(&self.inner, "state/acme/shop/actors/counter/alice/")
                .await
                .unwrap();
            let bytes = read(
                &self.inner,
                original.values().next().unwrap().location.as_ref(),
                MAX,
            )
            .await
            .unwrap();
            put(
                &self.inner,
                &format!(
                    "state/acme/shop/actors/counter/alice/{}",
                    snapshot_key(SegmentId {
                        generation: 99,
                        txid: 1
                    })
                ),
                bytes,
                true,
            )
            .await
            .unwrap();
        }
        if self.lost {
            mutation(&self.count, self.fail)?;
        }
        result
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
        let inner = self.inner.clone();
        let count = self.count.clone();
        let fail = self.fail;
        let lost = self.lost;
        keys.then(move |key| {
            let inner = inner.clone();
            let count = count.clone();
            async move {
                let key = key?;
                if !lost {
                    mutation(&count, fail)?;
                }
                inner.delete(&key).await?;
                if lost {
                    mutation(&count, fail)?;
                }
                Ok(key)
            }
        })
        .boxed()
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

/// Reads the fixtures' app, which is not encrypted.
pub(super) fn reading() -> Reading {
    Reading::of_plain_app("acme/shop")
}

/// `backup verify` of an opened archive.
pub(super) async fn verify_now(
    store: &Store,
    prefix: &str,
    id: &str,
    sample: Option<u64>,
) -> anyhow::Result<()> {
    let lanes = Lanes::many(wasmkeep_server::settle::Settle::new());
    verify(
        store,
        prefix,
        id,
        sample,
        files::Bodies::selected(sample, false, false),
        &Default::default(),
        &lanes,
    )
    .await
}

/// An opened archive, as `actor restore --from` reads it.
pub(super) fn actor_archive(store: &Store, prefix: &str) -> ActorArchive {
    ActorArchive {
        store: store.clone(),
        prefix: prefix.to_owned(),
        settle: wasmkeep_server::settle::Settle::new(),
    }
}
