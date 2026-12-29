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
//! How the files stand is [`Stand`]: before the app began to encrypt them nobody looks at
//! how one begins, so an app that made no choice reads and asks what it always did.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use futures_util::{FutureExt as _, StreamExt as _};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, GetResult};
use wasmkeep_cluster::sealed_state::files::{Begins, Reads};
pub(crate) use wasmkeep_cluster::sealed_state::files::{NodeLinks, Stand};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_wit::wasmkeep::actor::blobs::{BlobError, BlobInfo};

use super::bucket::{Bucket, bucket_error, info};
use super::streams::Source;
use super::{MAX_BUFFERED, Namespace, unavailable};
use crate::sealed::file::{self, FileForm, Opening, SealedFile, Span};
use crate::sealed::{DataKey, ObjectName, SealedError};
use crate::warn_limit::WarnLimit;

pub(crate) mod again;
pub(super) mod writing;

type Bytes_ = BoxStream<'static, object_store::Result<Bytes>>;

/// What reading and writing take of the app: how its files stand, and its data keys.
#[wasmtime_wasi::async_trait]
pub(crate) trait FileKeys: Send + Sync {
    /// How the files stand. It may have to be asked of the bucket first.
    ///
    /// # Errors
    /// It is not known now, or the node does not serve the app: why. Never taken for "in the
    /// clear": then nothing is read, and nothing is written.
    async fn stand(&self) -> Result<Stand, String>;

    /// The same, by an answer that the bucket gives after this was asked.
    async fn stand_anew(&self) -> Result<Stand, String>;

    /// The data key of this number.
    async fn key(&self, number: u64) -> Result<Arc<DataKey>, NoKey>;
}

/// Why there is no data key of a number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NoKey {
    /// Nobody could say: it may be there the next time.
    Unasked(String),
    /// There is none that this node opens.
    None(String),
}

/// What one operation goes by, from its beginning to its end.
#[derive(Clone, Copy)]
struct Looks<'a> {
    reading: &'a Reading,
    stand: Stand,
}

/// Said of what nobody can tell without a lease.
const NOT_NOW: &str = "this node has no lease now, and cannot tell how the app's files are \
                       encrypted";

/// Said of a file in the clear that is refused for it.
const IN_THE_CLEAR: &str = "it is in the clear, and the app takes encrypted files only";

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
        let mut why = e.to_string();
        if matches!(e, SealedError::LaterForm(_)) {
            why.push_str(
                ". A later release of WasmKeep wrote it: let the app's nodes run that release again",
            );
        }
        Self::Not {
            again: matches!(e, SealedError::Altered | SealedError::CutShort(_)),
            why,
        }
    }
}

impl From<NoKey> for Failed {
    fn from(e: NoKey) -> Self {
        match e {
            NoKey::Unasked(why) => Self::Bucket(unavailable(why)),
            NoKey::None(why) => Self::Not { why, again: false },
        }
    }
}

fn in_the_clear() -> Failed {
    Failed::Not {
        why: IN_THE_CLEAR.into(),
        again: false,
    }
}

fn store(e: object_store::Error) -> Failed {
    match e {
        object_store::Error::NotFound { .. } => Failed::Gone,
        object_store::Error::Precondition { .. } => changed(),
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

    /// Leaves out what comes before the first chunk of `span`, which was read.
    fn pass_over(&mut self, span: &Span) {
        let header = usize::try_from(span.object.start).unwrap_or(usize::MAX);
        let _ = self.first.split_to(header.min(self.first.len()));
    }

    /// All of it again, as one stream.
    fn whole(self) -> Bytes_ {
        let first = futures_util::stream::iter([Ok(self.first.freeze())]);
        first.chain(self.rest).boxed()
    }
}

impl Bucket {
    /// How this app's files stand, and who opens them; `None`: it is an app that can
    /// have none encrypted.
    async fn stands(&self) -> Result<Option<Looks<'_>>, BlobError> {
        let reading = self.reading.get();
        let reading = reading.ok_or_else(|| {
            unavailable("nobody said how the app's files are encrypted: this is a fault of ours")
        })?;
        let Some(reading) = reading else {
            return Ok(None);
        };
        let stand = reading.keys.stand().await.map_err(unavailable)?;
        Ok(Some(Looks { reading, stand }))
    }

    /// The same, if somebody has to look at how files begin.
    async fn looks(&self) -> Result<Option<Looks<'_>>, BlobError> {
        let looks = self.stands().await?;
        Ok(looks.filter(|looks| looks.stand != Stand::InTheClear))
    }

    /// Whether what lies in the bucket are the files, so that a link may lead there.
    pub(super) async fn holds_files(&self) -> Result<bool, BlobError> {
        let looks = self.stands().await?;
        Ok(looks.is_none_or(|looks| looks.stand.leads_to_the_bucket()))
    }

    /// How links to a node are signed and taken now.
    pub(super) async fn links(&self) -> Result<NodeLinks, BlobError> {
        let looks = self.stands().await?;
        Ok(looks.map_or(NodeLinks::Open, |looks| looks.stand.links()))
    }

    /// The object that begins as `begun`, of `len` bytes, as the file `key`: `None` for one
    /// in the clear.
    async fn judge(
        &self,
        looks: Looks<'_>,
        (ns, key): (&Namespace, &str),
        begun: &mut Begun,
        len: u64,
    ) -> Result<Option<SealedFile>, Failed> {
        let Looks { reading, mut stand } = looks;
        let form = file::form(&begun.first);
        let begins = match &form {
            Ok(FileForm::Plain) => Begins::Plain,
            Ok(FileForm::Sealed { number, .. }) => Begins::Sealed(*number),
            Err(_) => Begins::Unknown,
        };
        let mut anew = false;
        let oldest = loop {
            match stand.reads(begins, anew) {
                Reads::AsItIs => return Ok(None),
                // Another node was told before this one, or somebody put it there.
                Reads::Anew => {
                    let now = reading.keys.stand_anew().await;
                    stand = now.map_err(|why| Failed::Bucket(unavailable(why)))?;
                    anew = true;
                }
                Reads::NotNow => return Err(Failed::Bucket(unavailable(NOT_NOW))),
                Reads::Refused => return Err(in_the_clear()),
                Reads::Opened { oldest } => break oldest,
            }
        };
        let FileForm::Sealed { header, number } = form? else {
            return Ok(None);
        };
        // Before the key is asked for: whoever writes to the bucket does not choose which.
        if number < oldest {
            return Err(SealedError::NoLongerTaken { number, oldest }.into());
        }
        begun.fill(header).await?;
        let data_key = reading.keys.key(number).await?;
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
        looks: Looks<'_>,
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
                return self.empty(looks, at.1, path).await.unwrap_or(Err(store(e)));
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
        let sealed = self.judge(looks, at, &mut begun, meta.size).await?;
        let mut info = info(at.1, &meta, Some(&attributes));
        tell(&mut info, sealed.as_ref());
        Ok(Found { info, sealed })
    }

    /// The object at `path` if it is empty.
    async fn empty(
        &self,
        looks: Looks<'_>,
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
        if looks.stand.reads(Begins::Plain, false) == Reads::Refused {
            return Some(Err(in_the_clear()));
        }
        let info = info(key, &got.meta, Some(&got.attributes));
        Some(Ok(info.into()))
    }

    /// The file's size, type and version.
    pub(super) async fn look(&self, ns: &Namespace, key: &str) -> Result<Option<Found>, BlobError> {
        let Some(looks) = self.looks().await? else {
            return Ok(self.head_object(ns, key).await?.map(Found::from));
        };
        let path = self.path(ns, key)?;
        self.twice(looks.reading, key, || {
            async { self.look_once(looks, (ns, key), &path).await }.boxed()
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
        let Some(looks) = self.looks().await? else {
            return self.get_object(ns, key).await;
        };
        let path = self.path(ns, key)?;
        let got = self
            .twice(looks.reading, key, || {
                async {
                    let (info, sealed, mut begun) = self.begin(looks, (ns, key), &path).await?;
                    if info.size > MAX_BUFFERED {
                        return Err(Failed::Bucket(BlobError::TooLarge));
                    }
                    let Some(sealed) = sealed else {
                        begun.fill(usize::MAX).await?;
                        return Ok((info, begun.first.to_vec()));
                    };
                    // Its size was sealed: made once, and one chunk beside it.
                    let mut file = Vec::with_capacity(info.size as usize);
                    let Some(span) = sealed.span(0, info.size)? else {
                        return Ok((info, file));
                    };
                    begun.pass_over(&span);
                    let mut chunks = Chunks::new(sealed, span, begun.whole());
                    while let Some(chunk) = chunks.next().await {
                        file.extend_from_slice(&chunk?);
                    }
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
        looks: Looks<'_>,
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
        let sealed = self.judge(looks, at, &mut begun, len).await?;
        tell(&mut info, sealed.as_ref());
        Ok((info, sealed, begun))
    }

    /// The whole file as a stream.
    pub(super) async fn stream_whole(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<(BlobInfo, Source)>, BlobError> {
        let Some(looks) = self.looks().await? else {
            return self.stream_object(ns, key).await;
        };
        let path = self.path(ns, key)?;
        self.twice(looks.reading, key, || {
            async {
                let (info, sealed, mut begun) = self.begin(looks, (ns, key), &path).await?;
                let Some(sealed) = sealed else {
                    return Ok((info, Source::Bucket(begun.whole())));
                };
                let Some(span) = sealed.span(0, info.size)? else {
                    return Ok((info, Source::Empty));
                };
                begun.pass_over(&span);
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
        let looks = self.looks().await?;
        let (looks, sealed) = match (looks, sealed) {
            (Some(looks), Some(sealed)) => (looks, sealed),
            // In the clear when it was looked at: the answer has to be of that object, also on a
            // store that does not keep to the version, or sealed bytes would pass for the file.
            (looks, None) => {
                let size = looks.map(|_| info.size);
                return self
                    .open_part(ns, &info.key, &info.etag, size, start, length)
                    .await;
            }
            (None, Some(_)) => return Err(unavailable(CHANGED)),
        };
        let path = self.path(ns, &info.key)?;
        let sealed = std::sync::Mutex::new(Some(sealed));
        self.twice(looks.reading, &info.key, || {
            async {
                let known = sealed.lock().unwrap_or_else(|p| p.into_inner()).take();
                let file = match known {
                    Some(file) => file,
                    // Once more, from the header on: of the same version, or it is said that the
                    // file changed.
                    None => {
                        let now = self.look_once(looks, (ns, &info.key), &path).await?;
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

/// Said of a file whose second answer is of another version than the first.
pub(super) const CHANGED: &str = "the file changed while it was opened";

fn changed() -> Failed {
    Failed::Bucket(unavailable(CHANGED))
}

/// What the object says of itself is the object's; of the file, only what was sealed is true.
fn tell(info: &mut BlobInfo, sealed: Option<&SealedFile>) {
    if let Some(file) = sealed {
        info.size = file.size();
        file.kind().clone_into(&mut info.content_type);
    }
}

/// The part of the file that is in `span`, of which `object` gives the bytes. Its first
/// chunk was good once this returns.
async fn checked(sealed: SealedFile, span: Span, object: Bytes_) -> Result<Source, Failed> {
    let mut chunks = Chunks::new(sealed, span, object);
    // There is one: a span is never of nothing.
    let first = match chunks.next().await {
        Some(first) => first,
        None => return Err(SealedError::CutShort(0).into()),
    };
    let first = first?;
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

impl From<Bad> for Failed {
    fn from(bad: Bad) -> Self {
        match bad {
            Bad::Sealed(e) => e.into(),
            Bad::Store(e) => store(e),
        }
    }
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
    fn new(sealed: SealedFile, span: Span, object: Bytes_) -> Self {
        Self {
            opening: sealed.read(span),
            object,
            over: false,
        }
    }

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
