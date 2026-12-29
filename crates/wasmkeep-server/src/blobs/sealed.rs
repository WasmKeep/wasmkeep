//! Reading an app's files when they are encrypted in the bucket (ADR 0063): what a guest
//! and a link get is the file, and never a byte of it that was not checked.
//!
//! **Two requests, as before.** One for the beginning of the object, which has the size and
//! the type; one for the chunks around the part that is asked for, of the version that the
//! first one read. A whole file takes one.
//!
//! **An answer begins only once its first chunk was good.** A later one that is not ends the
//! answer with an error, never as if the file were over.
//!
//! How the files stand is [`Files`]: before the app began to encrypt them nobody looks at
//! how one begins, so an app that made no choice reads and asks what it always did.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use futures_util::{FutureExt as _, StreamExt as _};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, GetResult};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_wit::wasmkeep::actor::blobs::{BlobError, BlobInfo};

use super::bucket::{Bucket, bucket_error, info};
use super::streams::Source;
use super::{MAX_BUFFERED, Namespace, unavailable};
use crate::sealed::file::{self, FileForm, Opening, SealedFile, Span};
use crate::sealed::{DataKey, ObjectName, SealedError};
use crate::warn_limit::WarnLimit;

pub(super) mod writing;

/// A file larger than this is opened or sealed on a thread that may take its time.
const ASIDE: usize = 256 * 1024;

type Bytes_ = BoxStream<'static, object_store::Result<Bytes>>;

/// How an app's files stand. Each step takes up what the ones before do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
// Nothing says how an app's files stand yet.
#[cfg_attr(not(test), expect(dead_code))]
pub(crate) enum Files {
    /// In the clear, and nobody looks at what they begin with.
    Plain,
    /// Still so, and links lead to nodes alone: the step before the first is encrypted.
    Links,
    /// What is written is encrypted; what was there before may be in the clear.
    Sealed,
    /// None is in the clear: such a one is refused.
    Only,
}

/// What reading takes of the app: how its files stand, and its data keys.
#[wasmtime_wasi::async_trait]
pub(crate) trait FileKeys: Send + Sync {
    /// How the files stand, and the lowest data key number that one may be under.
    fn stand(&self) -> (Files, u64);

    /// The data key that a file which is written now is sealed under; `None`: it is written in
    /// the clear. Asked once for each file that is stored, and when a streamed write begins, for
    /// its limit. An error refuses the write.
    async fn seals(&self) -> Result<Option<Arc<DataKey>>, String>;

    /// The data key of this number.
    async fn key(&self, number: u64) -> Result<Arc<DataKey>, String>;
}

/// Reads the files of one app.
pub(super) struct Reading {
    root: StateRoot,
    keys: Arc<dyn FileKeys>,
    warns: Arc<WarnLimit>,
    labels: Arc<str>,
}

impl Reading {
    pub(super) fn new(root: StateRoot, keys: Arc<dyn FileKeys>) -> Self {
        let labels = crate::metrics::app_labels(root.tenant(), root.app());
        Self {
            root,
            keys,
            warns: WarnLimit::new("a file that does not open"),
            labels,
        }
    }

    pub(super) fn files(&self) -> Files {
        self.keys.stand().0
    }

    /// The answer for an object that is not the file `key`. The app gets the file's name and
    /// why; so does the log, a few times a minute at most.
    fn refused(&self, key: &str, why: &str) -> BlobError {
        if self.warns.allow(&self.labels, "file") {
            tracing::warn!(app = %self.labels, file = key, why, "a file that does not open");
        }
        unavailable(format!("the file `{key}` does not open: {why}"))
    }
}

/// A file that was looked at, of the version that its `info` names.
#[derive(Debug)]
pub(crate) struct Found {
    pub(crate) info: BlobInfo,
    /// None: it is in the clear, or on disk.
    pub(super) sealed: Option<SealedFile>,
}

impl From<BlobInfo> for Found {
    fn from(info: BlobInfo) -> Self {
        Self { info, sealed: None }
    }
}

/// Why an object did not give its file.
enum Failed {
    /// There is none.
    Gone,
    /// It is not the file; `again`: unless it changed while it was read.
    Not { why: String, again: bool },
    /// The bucket failed, or another version is there now.
    Bucket(BlobError),
}

impl From<SealedError> for Failed {
    fn from(e: SealedError) -> Self {
        Self::Not {
            again: matches!(e, SealedError::Altered | SealedError::CutShort(_)),
            why: e.to_string(),
        }
    }
}

fn store(e: object_store::Error) -> Failed {
    match e {
        object_store::Error::NotFound { .. } => Failed::Gone,
        object_store::Error::Precondition { .. } => {
            Failed::Bucket(unavailable("the file changed while it was opened"))
        }
        e => Failed::Bucket(bucket_error(e)),
    }
}

/// An object's beginning, and the stream of what follows it.
struct Begun {
    first: BytesMut,
    rest: Bytes_,
}

impl Begun {
    async fn of(rest: Bytes_) -> Result<Self, Failed> {
        let mut this = Self {
            first: BytesMut::new(),
            rest,
        };
        this.fill(file::FIRST).await?;
        Ok(this)
    }

    /// Reads on until the beginning has `len` bytes, or the object ends.
    async fn fill(&mut self, len: usize) -> Result<(), Failed> {
        while self.first.len() < len {
            let Some(more) = self.rest.next().await else {
                break;
            };
            self.first.extend_from_slice(&more.map_err(store)?);
        }
        Ok(())
    }

    /// All of it again, as one stream.
    fn whole(self) -> Bytes_ {
        let first = futures_util::stream::iter([Ok(self.first.freeze())]);
        first.chain(self.rest).boxed()
    }
}

impl Bucket {
    /// How this app's files are read, if somebody has to look at how they begin.
    fn looks(&self) -> Option<&Reading> {
        let reading = self.reading.get()?;
        (reading.files() >= Files::Sealed).then_some(reading)
    }

    /// Whether a link may lead to the bucket itself: not once the app's files are about to
    /// be encrypted, since what lies there is no file then.
    pub(super) fn links_to_objects(&self) -> bool {
        let files = self.reading.get().map(Reading::files);
        files.is_none_or(|files| files < Files::Links)
    }

    /// The object that begins as `begun`, of `len` bytes, as the file `key`: `None` for one
    /// in the clear.
    async fn judge(
        &self,
        reading: &Reading,
        (ns, key): (&Namespace, &str),
        begun: &mut Begun,
        len: u64,
    ) -> Result<Option<SealedFile>, Failed> {
        let (files, oldest) = reading.keys.stand();
        let (header, number) = match file::form(&begun.first)? {
            FileForm::Plain if files == Files::Only => {
                return Err(Failed::Not {
                    why: "it is in the clear, and the app takes encrypted files only".into(),
                    again: false,
                });
            }
            FileForm::Plain => return Ok(None),
            FileForm::Sealed { header, number } => (header, number),
        };
        begun.fill(header).await?;
        let data_key = reading.keys.key(number).await;
        let data_key = data_key.map_err(|why| Failed::Not { why, again: false })?;
        let name = ObjectName::file(&reading.root, ns.rel(), key);
        Ok(Some(SealedFile::open(
            [&*data_key],
            &name,
            &begun.first,
            len,
            oldest,
        )?))
    }

    /// Reads the beginning of the object at `path`: with one request, or two for a header
    /// that is longer than any written today.
    async fn look_once(
        &self,
        reading: &Reading,
        at: (&Namespace, &str),
        path: &Path,
    ) -> Result<Found, Failed> {
        let part = |range, etag: Option<String>| GetOptions {
            range: Some(GetRange::Bounded(range)),
            if_match: etag.filter(|e| !e.is_empty()),
            ..GetOptions::default()
        };
        let first = part(0..file::FIRST as u64, None);
        let got = match self.store.get_opts(path, first).await {
            Ok(got) => got,
            Err(e @ object_store::Error::NotFound { .. }) => return Err(store(e)),
            // An empty object has no first byte to ask for. It is in the clear: a sealed file
            // has a header.
            Err(e) => {
                return self
                    .empty(reading, at.1, path)
                    .await
                    .unwrap_or(Err(store(e)));
            }
        };
        let (meta, attributes) = (got.meta.clone(), got.attributes.clone());
        let mut begun = Begun::of(got.into_stream()).await?;
        if let Ok(FileForm::Sealed { header, .. }) = file::form(&begun.first)
            && header > begun.first.len()
            && meta.size > begun.first.len() as u64
        {
            let more = begun.first.len() as u64..(header as u64).min(meta.size);
            let more = part(more, meta.e_tag.clone());
            let more = self.store.get_opts(path, more).await.map_err(store)?;
            begun.rest = more.into_stream();
        }
        let sealed = self.judge(reading, at, &mut begun, meta.size).await?;
        let mut info = info(at.1, &meta, Some(&attributes));
        tell(&mut info, sealed.as_ref());
        Ok(Found { info, sealed })
    }

    /// The object at `path` if it is empty.
    async fn empty(
        &self,
        reading: &Reading,
        key: &str,
        path: &Path,
    ) -> Option<Result<Found, Failed>> {
        let head = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        let got = self.store.get_opts(path, head).await.ok()?;
        if got.meta.size != 0 {
            return None;
        }
        if reading.files() == Files::Only {
            return Some(Err(Failed::Not {
                why: "it is in the clear, and the app takes encrypted files only".into(),
                again: false,
            }));
        }
        let info = info(key, &got.meta, Some(&got.attributes));
        Some(Ok(info.into()))
    }

    /// The file's size, type and version.
    pub(super) async fn look(&self, ns: &Namespace, key: &str) -> Result<Option<Found>, BlobError> {
        let Some(reading) = self.looks() else {
            return Ok(self.head_object(ns, key).await?.map(Found::from));
        };
        let path = self.path(ns, key)?;
        self.twice(reading, key, || {
            async { self.look_once(reading, (ns, key), &path).await }.boxed()
        })
        .await
    }

    /// `read`, and once more before it is said of an object that it was altered: on a store
    /// that does not keep a request to a version, it can have changed in the middle.
    async fn twice<'a, T>(
        &self,
        reading: &Reading,
        key: &str,
        read: impl Fn() -> BoxFuture<'a, Result<T, Failed>>,
    ) -> Result<Option<T>, BlobError> {
        let mut last = false;
        loop {
            return match read().await {
                Ok(got) => Ok(Some(got)),
                Err(Failed::Gone) => Ok(None),
                Err(Failed::Bucket(e)) => Err(e),
                Err(Failed::Not { again: true, .. }) if !last => {
                    last = true;
                    continue;
                }
                Err(Failed::Not { why, .. }) => Err(reading.refused(key, &why)),
            };
        }
    }

    /// All of a file of [`MAX_BUFFERED`] bytes at most.
    pub(super) async fn read_whole(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<(BlobInfo, Vec<u8>)>, BlobError> {
        let Some(reading) = self.looks() else {
            return self.get_object(ns, key).await;
        };
        let path = self.path(ns, key)?;
        let got = self
            .twice(reading, key, || {
                async {
                    let (info, sealed, mut begun) = self.begin(reading, (ns, key), &path).await?;
                    if info.size > MAX_BUFFERED {
                        return Err(Failed::Bucket(BlobError::TooLarge));
                    }
                    let Some(sealed) = sealed else {
                        begun.fill(usize::MAX).await?;
                        return Ok((info, begun.first.to_vec()));
                    };
                    let len = usize::try_from(sealed.object_len()).unwrap_or(usize::MAX);
                    begun.fill(len.saturating_add(1)).await?;
                    let object = begun.first.freeze();
                    let open = move || whole(sealed, object);
                    let file = if len > ASIDE {
                        let opened = tokio::task::spawn_blocking(open).await;
                        opened.map_err(|e| Failed::Bucket(unavailable(e)))??
                    } else {
                        open()?
                    };
                    Ok((info, file))
                }
                .boxed()
            })
            .await?;
        Ok(got)
    }

    /// Asks for a whole object, and reads its beginning.
    async fn begin(
        &self,
        reading: &Reading,
        at: (&Namespace, &str),
        path: &Path,
    ) -> Result<(BlobInfo, Option<SealedFile>, Begun), Failed> {
        let got: GetResult = self
            .store
            .get_opts(path, GetOptions::default())
            .await
            .map_err(store)?;
        let mut info = info(at.1, &got.meta, Some(&got.attributes));
        let len = got.meta.size;
        let mut begun = Begun::of(got.into_stream()).await?;
        let sealed = self.judge(reading, at, &mut begun, len).await?;
        tell(&mut info, sealed.as_ref());
        Ok((info, sealed, begun))
    }

    /// The whole file as a stream.
    pub(super) async fn stream_whole(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<(BlobInfo, Source)>, BlobError> {
        let Some(reading) = self.looks() else {
            return self.stream_object(ns, key).await;
        };
        let path = self.path(ns, key)?;
        self.twice(reading, key, || {
            async {
                let (info, sealed, begun) = self.begin(reading, (ns, key), &path).await?;
                let Some(sealed) = sealed else {
                    return Ok((info, Source::Bucket(begun.whole())));
                };
                let Some(span) = sealed.span(0, info.size)? else {
                    return Ok((info, Source::Empty));
                };
                // What was read of the first chunk behind the header is its beginning.
                let skip = span.object.start as usize;
                let mut begun = begun;
                let _ = begun.first.split_to(skip.min(begun.first.len()));
                let source = checked(sealed, span, begun.whole()).await?;
                Ok((info, source))
            }
            .boxed()
        })
        .await
    }

    /// The bytes `[start, start + length)`, within the file, of the version that was `found`.
    pub(super) async fn stream_part(
        &self,
        ns: &Namespace,
        found: Found,
        start: u64,
        length: u64,
    ) -> Result<Option<Source>, BlobError> {
        let Found { info, sealed } = found;
        let (Some(reading), Some(sealed)) = (self.reading.get(), sealed) else {
            return self
                .open_part(ns, &info.key, &info.etag, start, length)
                .await;
        };
        let path = self.path(ns, &info.key)?;
        let sealed = std::sync::Mutex::new(Some(sealed));
        self.twice(reading, &info.key, || {
            async {
                let known = sealed.lock().unwrap_or_else(|p| p.into_inner()).take();
                let file = match known {
                    Some(file) => file,
                    // Once more, from the header on: of the same version, or it is said that the
                    // file changed.
                    None => {
                        let now = self.look_once(reading, (ns, &info.key), &path).await?;
                        if now.info.etag != info.etag {
                            return Err(changed());
                        }
                        now.sealed.ok_or_else(changed)?
                    }
                };
                let Some(span) = file.span(start, length)? else {
                    return Ok(Source::Empty);
                };
                let options = GetOptions {
                    range: Some(GetRange::Bounded(span.object.clone())),
                    if_match: Some(info.etag.clone()).filter(|e| !e.is_empty()),
                    ..GetOptions::default()
                };
                let got = self.store.get_opts(&path, options).await.map_err(store)?;
                checked(file, span, got.into_stream()).await
            }
            .boxed()
        })
        .await
    }
}

fn changed() -> Failed {
    Failed::Bucket(unavailable("the file changed while it was opened"))
}

/// What the object says of itself is the object's; of the file, only what was sealed is true.
fn tell(info: &mut BlobInfo, sealed: Option<&SealedFile>) {
    if let Some(file) = sealed {
        info.size = file.size();
        file.kind().clone_into(&mut info.content_type);
    }
}

/// The file in the whole object `object`.
fn whole(sealed: SealedFile, object: Bytes) -> Result<Vec<u8>, SealedError> {
    let mut out = Vec::with_capacity(sealed.size() as usize);
    let Some(span) = sealed.span(0, sealed.size())? else {
        return Ok(out);
    };
    let from = object.len().min(span.object.start as usize);
    let mut opening = sealed.read(span);
    opening.push(object.slice(from..));
    while let Some(part) = opening.next()? {
        out.extend_from_slice(&part);
    }
    opening.end()?;
    Ok(out)
}

/// The part of the file that is in `span`, of which `object` gives the bytes. Its first
/// chunk was good once this returns.
async fn checked(sealed: SealedFile, span: Span, object: Bytes_) -> Result<Source, Failed> {
    let mut chunks = Chunks {
        opening: sealed.read(span),
        object,
        over: false,
    };
    // There is one: a span is never of nothing.
    let first = match chunks.next().await {
        Some(first) => first,
        None => return Err(SealedError::CutShort(0).into()),
    };
    let first = first.map_err(|e| match e {
        Bad::Sealed(e) => e.into(),
        Bad::Store(e) => store(e),
    })?;
    let rest = futures_util::stream::unfold(chunks, |mut chunks| async move {
        let next = chunks.next().await?;
        Some((next.map_err(object_store::Error::from), chunks))
    });
    let first = futures_util::stream::iter([Ok(first)]);
    Ok(Source::Bucket(first.chain(rest).boxed()))
}

enum Bad {
    Sealed(SealedError),
    Store(object_store::Error),
}

impl From<Bad> for object_store::Error {
    fn from(bad: Bad) -> Self {
        match bad {
            Bad::Store(e) => e,
            Bad::Sealed(e) => Self::Generic {
                store: "bucket",
                source: Box::new(e),
            },
        }
    }
}

/// The chunks of a sealed file, opened as the object comes.
struct Chunks {
    opening: Opening,
    object: Bytes_,
    /// The last one was given, or something failed: nothing follows.
    over: bool,
}

impl Chunks {
    /// The next one. `None` only after the last, once the object had nothing more: an object
    /// that ends before, or goes on after, is an error.
    async fn next(&mut self) -> Option<Result<Bytes, Bad>> {
        if self.over {
            return None;
        }
        loop {
            match self.opening.next() {
                Ok(Some(chunk)) => return Some(Ok(chunk)),
                Ok(None) => {}
                Err(e) => {
                    self.over = true;
                    return Some(Err(Bad::Sealed(e)));
                }
            }
            match self.object.next().await {
                Some(Ok(more)) => self.opening.push(more),
                Some(Err(e)) => {
                    self.over = true;
                    return Some(Err(Bad::Store(e)));
                }
                None => {
                    self.over = true;
                    return self.opening.end().err().map(|e| Err(Bad::Sealed(e)));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
