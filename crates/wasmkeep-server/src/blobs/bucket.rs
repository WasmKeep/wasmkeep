//! Files in the bucket (ADR 0030, sections 2 and 3): one object per file,
//! its content type stored with it, conditions as the bucket's
//! `If-None-Match: *` and `If-Match`.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, GetOptions, GetRange, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, UpdateVersion,
};
use wasmkeep_wit::wasmkeep::actor::blobs::{BlobError, BlobInfo, Condition};

use super::host::Gate;
use super::keys::{DEFAULT_CONTENT_TYPE, check_key};
use super::late::{Claim, Claims, Ended, FileRequests, Waiting, ask};
use super::sealed::{CHANGED, writing};
use super::streams::{Source, Spooled};
use super::{MAX_BUFFERED, Namespace, Write, now_ms, random_id, unavailable};
use crate::settle::Only;

/// Heads a listing runs at once to read its entries' types.
const LIST_HEADS: usize = 16;
/// The largest body sent before it is known whether its file is there: a file that is
/// then costs one more request, and the body again.
const TRY_AS_NEW: usize = 256 * 1024;
/// How often a write that replaces whatever is there looks again, each time another
/// one came first or it got no answer.
const REPLACE_TRIES: u32 = 8;
const REPLACE_UNANSWERED: u32 = 3;
/// Files whose last ETag is remembered, to save a request when they are written again.
const REMEMBERED: usize = 4_096;
/// How long an upload that is given up is waited for to end.
const ABORT: std::time::Duration = std::time::Duration::from_secs(10);
/// A multipart upload's part size.
pub(super) const PART: usize = 8 * 1024 * 1024;

pub(super) struct Bucket {
    pub(super) store: Arc<dyn ObjectStore>,
    /// `<prefix>state/<t>/<a>/`, spelled as the rest of the state spells it.
    pub(super) root: String,
    /// The epoch this runtime computed at its start.
    pub(super) epoch: String,
    /// `<root>blobs/<epoch>/`.
    base: String,
    /// Where streamed writes are spooled before they are uploaded.
    spool_dir: PathBuf,
    /// The ETag each file had when this process last wrote it: a hint, which the
    /// bucket refuses if the file changed since.
    etags: std::sync::Mutex<std::collections::HashMap<Path, String>>,
    /// How the two requests of a file are sent that name no version by themselves.
    pub(super) requests: FileRequests,
    /// The files that one of them is on its way for.
    pub(super) claims: Arc<Claims>,
    /// The app's metric labels.
    labels: std::sync::OnceLock<Arc<str>>,
    /// How files are read and written that may be encrypted; `None` inside: this app's cannot
    /// be. Until somebody said which, nothing is read nor written.
    pub(super) reading: std::sync::OnceLock<Option<super::sealed::Reading>>,
    /// A test's in place of [`super::MAX_FILE_CEILING`].
    #[cfg(test)]
    most: std::sync::OnceLock<u64>,
}

impl std::fmt::Debug for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bucket").field("base", &self.base).finish()
    }
}

pub(super) fn bucket_error(e: object_store::Error) -> BlobError {
    unavailable(format!("the bucket: {e}"))
}

/// `[start, start + length)` within a file of `size` bytes: the whole file
/// without a range, a range cut at the end, refused past it.
pub(super) fn clamp(range: Option<(u64, u64)>, size: u64) -> Result<(u64, u64), BlobError> {
    match range {
        None => Ok((0, size)),
        Some((start, _)) if start > size => Err(BlobError::NotAllowed(format!(
            "the range starts at {start}, past the end of a file of {size} bytes"
        ))),
        Some((start, length)) => Ok((start, length.min(size - start))),
    }
}

/// A page of at most `limit` entries out of `limit + 1` read, and the key
/// to continue after if there were more.
pub(super) fn page(mut rows: Vec<BlobInfo>, limit: u32) -> (Vec<BlobInfo>, Option<String>) {
    if rows.len() > limit as usize {
        rows.truncate(limit as usize);
        let next = rows.last().map(|r| r.key.clone());
        (rows, next)
    } else {
        (rows, None)
    }
}

pub(super) fn info(key: &str, meta: &ObjectMeta, attributes: Option<&Attributes>) -> BlobInfo {
    let content_type = attributes
        .and_then(|a| a.get(&Attribute::ContentType))
        .map_or(DEFAULT_CONTENT_TYPE, |v| v.as_ref())
        .to_owned();
    BlobInfo {
        key: key.to_owned(),
        size: meta.size,
        content_type,
        etag: meta.e_tag.clone().unwrap_or_default(),
        modified_ms: u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0),
    }
}

impl Bucket {
    /// Files under `root` (`<prefix>state/<t>/<a>/`) and `epoch`.
    pub(super) fn new(
        store: Arc<dyn ObjectStore>,
        root: &str,
        epoch: &str,
        spool_dir: PathBuf,
        requests: FileRequests,
    ) -> Result<Self, String> {
        // What an earlier run of this process spooled is abandoned.
        let _ = std::fs::remove_dir_all(&spool_dir);
        wasmkeep_storage::private::create_dir_all(&spool_dir)
            .map_err(|e| format!("creating {}: {e}", spool_dir.display()))?;
        // The root is spelled as every other key of the app's state spells
        // it (`Path::from`, which escapes bytes such as `~` in a prefix), so
        // files sit under the prefix that `app delete` and backups list;
        // only the part after it, the namespace and the key, is kept as is.
        let root = format!("{}/", Path::from(root).as_ref());
        let base = format!("{root}blobs/{epoch}/");
        Ok(Self {
            store,
            root,
            epoch: epoch.to_owned(),
            base,
            spool_dir,
            etags: std::sync::Mutex::default(),
            requests,
            claims: Arc::default(),
            labels: std::sync::OnceLock::new(),
            reading: std::sync::OnceLock::new(),
            #[cfg(test)]
            most: std::sync::OnceLock::new(),
        })
    }

    pub(super) fn label(&self, labels: &Arc<str>) {
        let _ = self.labels.set(Arc::clone(labels));
    }

    /// The largest object that a file is stored as: what a backup takes, and one PUT.
    pub(super) fn largest_object(&self) -> u64 {
        #[cfg(test)]
        if let Some(most) = self.most.get() {
            return *most;
        }
        super::MAX_FILE_CEILING
    }

    #[cfg(test)]
    pub(super) fn takes_objects_of(&self, most: u64) {
        self.most.set(most).unwrap();
    }

    fn labels(&self) -> Arc<str> {
        self.labels.get().cloned().unwrap_or_else(|| Arc::from(""))
    }

    fn ns_base(&self, ns: &Namespace) -> String {
        format!("{}{}/", self.base, ns.rel())
    }

    pub(super) fn path(&self, ns: &Namespace, key: &str) -> Result<Path, BlobError> {
        // `parse`, not `from`: every byte of the key alphabet is kept as it
        // is, so a key has one spelling in the bucket (`from` escapes `~`).
        Path::parse(format!("{}{key}", self.ns_base(ns))).map_err(unavailable)
    }

    /// What a request for the object's head says of it.
    pub(super) async fn head_object(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<BlobInfo>, BlobError> {
        let path = self.path(ns, key)?;
        let options = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        match self.store.get_opts(&path, options).await {
            Ok(r) => Ok(Some(info(key, &r.meta, Some(&r.attributes)))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(bucket_error(e)),
        }
    }

    /// The object, whole.
    pub(super) async fn get_object(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<(BlobInfo, Vec<u8>)>, BlobError> {
        let path = self.path(ns, key)?;
        let r = match self.store.get_opts(&path, GetOptions::default()).await {
            Ok(r) => r,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(bucket_error(e)),
        };
        // Checked before the body is read.
        if r.meta.size > MAX_BUFFERED {
            return Err(BlobError::TooLarge);
        }
        let i = info(key, &r.meta, Some(&r.attributes));
        let body = r.bytes().await.map_err(bucket_error)?;
        Ok(Some((i, body.to_vec())))
    }

    pub(super) async fn open_read(
        &self,
        ns: &Namespace,
        key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Option<(BlobInfo, Source)>, BlobError> {
        let Some(range) = range else {
            return self.stream_whole(ns, key).await;
        };
        // A range is checked against the file's size first, then read from
        // that very version of the file. Once more if it is another by then: a node may just
        // have encrypted it, and for the app it is the same file still.
        let mut again = true;
        loop {
            let Some(found) = self.look(ns, key).await? else {
                return Ok(None);
            };
            let info = found.info.clone();
            let (start, length) = clamp(Some(range), info.size)?;
            match self.stream_part(ns, found, start, length).await {
                Err(BlobError::Unavailable(why)) if again && why == CHANGED => again = false,
                source => return Ok(source?.map(|source| (info, source))),
            }
        }
    }

    /// The object as a stream.
    pub(super) async fn stream_object(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<(BlobInfo, Source)>, BlobError> {
        let path = self.path(ns, key)?;
        match self.store.get_opts(&path, GetOptions::default()).await {
            Ok(r) => {
                let i = info(key, &r.meta, Some(&r.attributes));
                Ok(Some((i, Source::Bucket(r.into_stream()))))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(bucket_error(e)),
        }
    }

    /// The bytes `[start, start + length)`, within the object, of its version `etag`. With
    /// `size`, what the object had then, the answer is looked at too: some stores give the
    /// version that is there now. Nothing
    /// else is asked of the bucket. `None`: there is no file any more.
    pub(super) async fn open_part(
        &self,
        ns: &Namespace,
        key: &str,
        etag: &str,
        size: Option<u64>,
        start: u64,
        length: u64,
    ) -> Result<Option<Source>, BlobError> {
        if length == 0 {
            return Ok(Some(Source::Empty));
        }
        let options = GetOptions {
            range: Some(GetRange::Bounded(start..start + length)),
            if_match: (!etag.is_empty()).then(|| etag.to_owned()),
            ..GetOptions::default()
        };
        match self.store.get_opts(&self.path(ns, key)?, options).await {
            Ok(r)
                if size.is_some_and(|size| {
                    r.meta.size != size || r.meta.e_tag.as_deref().unwrap_or_default() != etag
                }) =>
            {
                Err(unavailable(CHANGED))
            }
            Ok(r) => Ok(Some(Source::Bucket(r.into_stream()))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(object_store::Error::Precondition { .. }) => Err(unavailable(CHANGED)),
            Err(e) => Err(bucket_error(e)),
        }
    }

    pub(super) async fn put(
        &self,
        ns: &Namespace,
        key: &str,
        body: Bytes,
        write: &Write,
        gate: &Gate,
    ) -> Result<BlobInfo, BlobError> {
        let path = self.path(ns, key)?;
        let size = body.len() as u64;
        // What is sent, again too if no answer comes, is sealed once. In the clear, it is asked for
        // again each time.
        let (body, stored, clear) = match self.seal(ns, key, &body).await? {
            Some(seal) => (seal.whole(body, write).await?, writing::stored(write), None),
            None => (body.clone(), write.clone(), Some(body)),
        };
        self.claims.free(&path).await?;
        let mode = match &write.condition {
            Condition::Any => {
                let r = self
                    .replace(&path, PutPayload::from(body), &stored, clear, gate)
                    .await?;
                return Ok(written(key, size, write, r));
            }
            Condition::Absent => PutMode::Create,
            Condition::Etag(e) => if_match(e.clone()),
        };
        // The client may send it again after an error for an answer. Refused then, it may
        // be for what the first one wrote.
        let doubt = crate::settle::Doubt::default();
        let mut options = options(&stored, mode);
        options.extensions.insert(doubt.clone());
        let refused = || {
            if doubt.raised() {
                unavailable(
                    "the bucket answered this write with an error, then refused it when it was \
                     sent again: it may have landed. Read the file",
                )
            } else {
                BlobError::Conflict
            }
        };
        self.stays_clear(clear.as_deref()).await?;
        let sent = self.store.put_opts(&path, PutPayload::from(body), options);
        match gate.send(sent).await? {
            Ok(r) => {
                self.remember(&path, r.e_tag.as_deref());
                Ok(written(key, size, write, r))
            }
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Err(refused()),
            // `If-Match` on a key with no file.
            Err(object_store::Error::NotFound { .. })
                if matches!(write.condition, Condition::Etag(_)) =>
            {
                Err(refused())
            }
            Err(e) => Err(bucket_error(e)),
        }
    }

    /// Writes `body` at `path` whatever is there, by a request that says what that is
    /// (ADR 0030, amendment of 2026-12-24): a copy of it that the network delivers late
    /// is refused once a later write replaced that, instead of undoing it. The bucket
    /// client sends such a request again by itself after an answer that asks for it (a
    /// 5xx, 429, 408) or a connection it could not open, not when none came; this does
    /// then, over what it finds. The bucket honours both conditions: the store is the
    /// cluster's, which a node proves at its start before it writes anything
    /// ([`crate::cluster::Cluster::check_bucket`]).
    ///
    /// `gate` is asked after each look at what is there and before the write over it
    /// ([`Gate::send`]): with the actor still held then, nobody else has written the
    /// version that was found. Without that, a server that was paused between the two
    /// would find the next owner's file, and write over it by its own name.
    ///
    /// `clear`: the file, if it is sent in the clear ([`Self::stays_clear`]).
    async fn replace(
        &self,
        path: &Path,
        body: PutPayload,
        write: &Write,
        clear: Option<Bytes>,
        gate: &Gate,
    ) -> Result<object_store::PutResult, BlobError> {
        use object_store::Error as E;
        // What the file is taken to be: a guess first, then as the bucket says.
        let known = self.remembered(path);
        let mut mode = match known {
            Some(etag) => if_match(etag),
            None if body.content_length() <= TRY_AS_NEW => PutMode::Create,
            None => self.what_is_there(path).await?,
        };
        let (mut tries, mut unanswered) = (0, 0);
        loop {
            self.stays_clear(clear.as_deref()).await?;
            let sent = self
                .store
                .put_opts(path, body.clone(), options(write, mode));
            tries += 1;
            match gate.send(sent).await? {
                Ok(r) => {
                    self.remember(path, r.e_tag.as_deref());
                    return Ok(r);
                }
                // Not what was taken: another write came first, or an attempt of this
                // one landed without its answer.
                Err(E::AlreadyExists { .. } | E::Precondition { .. } | E::NotFound { .. })
                    if tries < REPLACE_TRIES => {}
                Err(e)
                    if no_answer(&e)
                        && unanswered < REPLACE_UNANSWERED
                        && tries < REPLACE_TRIES =>
                {
                    unanswered += 1;
                    tracing::debug!(error = %e, "writing a file got no answer; sending it again");
                    tokio::time::sleep(std::time::Duration::from_millis(100 << unanswered)).await;
                }
                Err(e) => {
                    self.remember(path, None);
                    return Err(bucket_error(e));
                }
            }
            mode = self.what_is_there(path).await?;
        }
    }

    /// The condition that a write over what is at `path` now carries. On a store that
    /// names no version, none.
    async fn what_is_there(&self, path: &Path) -> Result<PutMode, BlobError> {
        let head = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        match self.store.get_opts(path, head).await {
            Ok(r) => Ok(r
                .meta
                .e_tag
                .filter(|e| !e.is_empty())
                .map_or(PutMode::Overwrite, if_match)),
            Err(object_store::Error::NotFound { .. }) => Ok(PutMode::Create),
            Err(e) => Err(bucket_error(e)),
        }
    }

    fn remembered(&self, path: &Path) -> Option<String> {
        let etags = self.etags.lock().unwrap_or_else(|p| p.into_inner());
        etags.get(path).cloned()
    }

    pub(super) fn remember(&self, path: &Path, etag: Option<&str>) {
        let mut etags = self.etags.lock().unwrap_or_else(|p| p.into_inner());
        match etag.filter(|e| !e.is_empty()) {
            Some(etag) => {
                if etags.len() >= REMEMBERED && !etags.contains_key(path) {
                    etags.clear();
                }
                etags.insert(path.clone(), etag.to_owned());
            }
            None => {
                etags.remove(path);
            }
        }
    }

    pub(super) fn spool_path(&self) -> PathBuf {
        let id = random_id().unwrap_or_else(|_| format!("{:016x}", now_ms()));
        self.spool_dir.join(id)
    }

    /// Uploads a spooled body: one conditional PUT up to 16 MiB; past it a multipart
    /// upload, whose completion says which version it replaces if the bucket is known to
    /// honour that ([`FileRequests`]). The caller's own condition is not taken there: a
    /// larger body with one is `too-large` rather than written without it.
    ///
    /// For an app whose files are encrypted both send the sealed form ([`writing`]).
    pub(super) async fn commit(
        self: &Arc<Self>,
        ns: &Namespace,
        key: &str,
        spooled: Spooled,
        write: &Write,
        gate: &Gate,
    ) -> Result<BlobInfo, BlobError> {
        if spooled.size <= MAX_BUFFERED {
            let path = spooled.path.clone();
            let body = tokio::task::spawn_blocking(move || std::fs::read(path))
                .await
                .map_err(unavailable)?
                .map_err(unavailable)?;
            drop(spooled);
            return self.put(ns, key, Bytes::from(body), write, gate).await;
        }
        if !matches!(write.condition, Condition::Any) {
            return Err(BlobError::TooLarge);
        }
        let path = self.path(ns, key)?;
        // Its salt first: it takes a while, and nothing has to be given up if that fails.
        let file = std::fs::File::open(&spooled.path).map_err(unavailable)?;
        let (file, first) = tokio::task::spawn_blocking(move || beginning(file))
            .await
            .map_err(unavailable)?
            .map_err(unavailable)?;
        let seal = self.seal(ns, key, &first).await?;
        let clear = seal.is_none();
        let (parts, stored) = match seal {
            Some(seal) => {
                let begun = seal.begin(file, spooled.size, write, self.largest_object());
                (begun.await?, writing::stored(write))
            }
            None => (writing::Parts::plain(file, spooled.size), write.clone()),
        };
        let mut upload = self.upload(&path, parts, &stored, gate).await?;
        // Looked at last: a write that comes between this and the completion is seen.
        let ready = async {
            let conditional = self.requests.proven().await.completion;
            let claim = self.claims.claim(&path).await?;
            let only = if conditional {
                self.only_what_is_there(&path).await?
            } else {
                None
            };
            // Last. Sending the parts takes as long as it takes.
            self.stays_clear(clear.then_some(&first[..])).await?;
            Ok((claim, only))
        };
        let (claim, only) = match ready.await {
            Ok(ready) => ready,
            Err(e) => {
                let _ = upload.abort().await;
                return Err(e);
            }
        };
        match self.complete(claim, only, upload, gate).await? {
            Ended::Done(r) => Ok(written(key, spooled.size, write, r)),
            // Not sent again: that would be all of its parts.
            Ended::Refused => Err(unavailable(
                "another write of the file came first, and this one left nothing; write it again",
            )),
        }
    }

    /// Sends the parts of a multipart upload to `path`.
    pub(super) async fn upload(
        &self,
        path: &Path,
        parts: writing::Parts,
        write: &Write,
        gate: &Gate,
    ) -> Result<Box<dyn MultipartUpload>, BlobError> {
        let options = PutMultipartOptions {
            attributes: attributes(write),
            ..PutMultipartOptions::default()
        };
        let begun = self.store.put_multipart_opts(path, options);
        let mut upload = gate.send(begun).await?.map_err(bucket_error)?;
        // One part at a time, in order: a part is read from the spool file
        // only once the one before it was acknowledged.
        let sent = async {
            let mut parts = parts;
            loop {
                let (rest, part) = parts.next().await?;
                let Some(part) = part else {
                    return Ok(());
                };
                parts = rest;
                let part = upload.put_part(PutPayload::from(part));
                gate.send(part).await?.map_err(bucket_error)?;
            }
        }
        .await;
        if let Err(e) = sent {
            let _ = upload.abort().await;
            return Err(e);
        }
        Ok(upload)
    }

    /// Completes `upload`, in a task of its own that holds the file's claim: if the event
    /// is cut, the request it sent ends there, and is not sent again. An upload that was
    /// not completed is aborted, which also stops a completion still on its way.
    pub(super) async fn complete(
        self: &Arc<Self>,
        claim: Claim,
        only: Option<Only>,
        mut upload: Box<dyn MultipartUpload>,
        gate: &Gate,
    ) -> Result<Ended<object_store::PutResult>, BlobError> {
        let (bucket, gate) = (Arc::clone(self), gate.clone());
        let waiting = Waiting::default();
        let waits = waiting.watch();
        let trace = crate::traces::current();
        let task = tokio::spawn(crate::traces::scope(trace, async move {
            let named = only.is_some();
            let labels = bucket.labels();
            let ended = ask(&labels, "write", &gate, only, waits, upload.complete()).await;
            let ended = match ended {
                Ok(Ok(r)) => {
                    bucket.remember(claim.path(), r.e_tag.as_deref());
                    return Ok(Ended::Done(r));
                }
                Ok(Err(e)) if named && refused(&e) => Ok(Ended::Refused),
                Ok(Err(e)) => Err(bucket_error(e)),
                Err(e) => Err(e),
            };
            bucket.remember(claim.path(), None);
            let _ = tokio::time::timeout(ABORT, upload.abort()).await;
            ended
        }));
        let ended = task.await.map_err(unavailable)?;
        drop(waiting);
        ended
    }

    /// Deletes the file `key`, under `gate` ([`Gate::send`]). Where the bucket honours it
    /// ([`FileRequests`]) the DELETE names the version that it removes, so that one that
    /// comes late takes nothing that was written since. It runs in a task of its own that
    /// holds the file's claim, as [`Self::complete`] does.
    pub(super) async fn delete(
        self: &Arc<Self>,
        ns: &Namespace,
        key: &str,
        gate: &Gate,
    ) -> Result<(), BlobError> {
        let path = self.path(ns, key)?;
        let conditional = self.requests.proven().await.delete;
        for _ in 0..REPLACE_TRIES {
            let claim = self.claims.claim(&path).await?;
            let known = self.remembered(&path);
            self.remember(&path, None);
            let only = match known {
                _ if !conditional => None,
                Some(etag) => Some(Only::IfMatch(etag)),
                None => match self.only_what_is_there(&path).await? {
                    Some(Only::IfNew) => return Ok(()),
                    only => only,
                },
            };
            match self.delete_only(claim, only, gate).await? {
                Ended::Done(()) => return Ok(()),
                // Another version than the one known here: the event still waits, so it
                // looks again. A task whose event was cut never does.
                Ended::Refused => {}
            }
        }
        Err(unavailable(
            "the file was written again each time; try again",
        ))
    }

    async fn delete_only(
        &self,
        claim: Claim,
        only: Option<Only>,
        gate: &Gate,
    ) -> Result<Ended<()>, BlobError> {
        let store = match &only {
            Some(_) => self.requests.store(),
            None => &self.store,
        };
        let (store, gate, labels) = (Arc::clone(store), gate.clone(), self.labels());
        let waiting = Waiting::default();
        let waits = waiting.watch();
        let trace = crate::traces::current();
        let task = tokio::spawn(crate::traces::scope(trace, async move {
            let named = only.is_some();
            let request = store.delete(claim.path());
            match ask(&labels, "delete", &gate, only, waits, request).await? {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(Ended::Done(())),
                Err(e) if named && refused(&e) => Ok(Ended::Refused),
                Err(e) => Err(bucket_error(e)),
            }
        }));
        let ended = task.await.map_err(unavailable)?;
        drop(waiting);
        ended
    }

    /// The condition for a request over what is at `path` now; `None` for a store that
    /// names no version.
    async fn only_what_is_there(&self, path: &Path) -> Result<Option<Only>, BlobError> {
        Ok(match self.what_is_there(path).await? {
            PutMode::Create => Some(Only::IfNew),
            PutMode::Update(version) => version.e_tag.map(Only::IfMatch),
            PutMode::Overwrite => None,
        })
    }

    /// The bucket lists whole segments: list under the prefix's last full
    /// segment, from the latest key that cannot be in the page, and keep
    /// what starts with the whole prefix.
    pub(super) async fn list(
        &self,
        ns: &Namespace,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<BlobInfo>, Option<String>), BlobError> {
        let ns_base = self.ns_base(ns);
        let (whole, partial) = match prefix.rfind('/') {
            Some(i) => (&prefix[..i], &prefix[i + 1..]),
            None => ("", prefix),
        };
        let dir = if whole.is_empty() {
            Path::parse(ns_base.trim_end_matches('/'))
        } else {
            Path::parse(format!("{ns_base}{whole}"))
        }
        .map_err(unavailable)?;
        // Every key starting with `prefix` comes after `prefix` less its
        // last byte (`uploads/up` lists from `uploads/u`); with a last part
        // of one byte, from the start of the folder.
        let floor = (partial.len() >= 2).then(|| &prefix[..prefix.len() - 1]);
        let offset = match (after, floor) {
            (Some(a), Some(f)) => Some(a.max(f)),
            (a, f) => a.or(f),
        };
        let mut stream = match offset {
            Some(o) => {
                let o = Path::parse(format!("{ns_base}{o}")).map_err(unavailable)?;
                self.store.list_with_offset(Some(&dir), &o)
            }
            None => self.store.list(Some(&dir)),
        };
        let want = limit as usize + 1;
        let mut found: Vec<(String, ObjectMeta)> = Vec::new();
        while found.len() < want {
            let Some(meta) = stream.next().await else {
                break;
            };
            let meta = meta.map_err(bucket_error)?;
            let Some(key) = meta.location.as_ref().strip_prefix(ns_base.as_str()) else {
                continue;
            };
            if !key.starts_with(prefix) {
                if key > prefix {
                    // Listings are in key order: nothing after this one
                    // starts with the prefix.
                    break;
                }
                continue;
            }
            if after.is_some_and(|a| key <= a) || check_key(key).is_err() {
                continue;
            }
            found.push((key.to_owned(), meta));
        }
        drop(stream);
        // The page's end is decided before the heads, which may drop a file
        // deleted meanwhile.
        let next = (found.len() > limit as usize).then(|| {
            found.truncate(limit as usize);
            found.last().map(|(k, _)| k.clone())
        });
        // A listing has no types: each entry's comes from its own head. A
        // file deleted since it was listed is left out.
        let looks = !self.holds_files().await?;
        let entries: Vec<Option<BlobInfo>> = futures_util::stream::iter(found)
            .map(|(key, meta)| async move {
                if looks {
                    // One that does not open is an error with its name: left out, nobody
                    // would know of it.
                    return Ok(self.look(ns, &key).await?.map(|found| found.info));
                }
                let options = GetOptions {
                    head: true,
                    ..GetOptions::default()
                };
                let path = meta.location.clone();
                match self.store.get_opts(&path, options).await {
                    Ok(r) => Ok(Some(info(&key, &meta, Some(&r.attributes)))),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(e) => Err(bucket_error(e)),
                }
            })
            .buffered(LIST_HEADS)
            .collect::<Vec<Result<_, _>>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()?;
        Ok((entries.into_iter().flatten().collect(), next.flatten()))
    }
}

/// The first bytes of a spooled `file`, which has more, and the file as it was.
fn beginning(mut file: std::fs::File) -> std::io::Result<(std::fs::File, [u8; 7])> {
    use std::io::{Read as _, Seek as _};
    let mut first = [0; crate::sealed::MAGIC.len()];
    file.read_exact(&mut first)?;
    file.rewind()?;
    Ok((file, first))
}

/// Whether `e` is of a request that no answer came to. Not one that the bucket refused, as
/// with a 400: that is final, and a body of 16 MiB is not sent again for it.
pub(super) fn no_answer(e: &object_store::Error) -> bool {
    std::iter::successors(Some(e as &(dyn std::error::Error + 'static)), |e| {
        e.source()
    })
    .any(|e| e.is::<object_store::client::HttpError>())
}

/// Whether the bucket refused a request for its condition: a completion over a file that is
/// gone is `NotFound`.
pub(super) fn refused(e: &object_store::Error) -> bool {
    matches!(
        e,
        object_store::Error::Precondition { .. }
            | object_store::Error::AlreadyExists { .. }
            | object_store::Error::NotFound { .. }
    )
}

pub(super) fn if_match(etag: String) -> PutMode {
    PutMode::Update(UpdateVersion {
        e_tag: Some(etag),
        version: None,
    })
}

pub(super) fn options(write: &Write, mode: PutMode) -> PutOptions {
    PutOptions {
        mode,
        attributes: attributes(write),
        ..PutOptions::default()
    }
}

fn attributes(write: &Write) -> Attributes {
    let mut a = Attributes::new();
    a.insert(Attribute::ContentType, write.content_type.clone().into());
    a
}

fn written(key: &str, size: u64, write: &Write, r: object_store::PutResult) -> BlobInfo {
    BlobInfo {
        key: key.to_owned(),
        size,
        content_type: write.content_type.clone(),
        etag: r.e_tag.unwrap_or_default(),
        // The write's own answer carries no time: the node's clock.
        modified_ms: now_ms(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// As the S3 client reports them: no answer, and an answer that is final.
    #[tokio::test]
    async fn no_answer_is_told_from_a_refusal() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        for answers in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let mut held = Vec::new();
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let _ = socket.read(&mut [0; 4096]).await;
                    if answers {
                        let refused = b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n";
                        socket.write_all(refused).await.unwrap();
                    }
                    held.push(socket);
                }
            });
            let store = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("b")
                .with_region("us-east-1")
                .with_access_key_id("k")
                .with_secret_access_key("s")
                .with_endpoint(format!("http://{address}"))
                .with_client_options(
                    object_store::ClientOptions::new()
                        .with_allow_http(true)
                        .with_timeout(std::time::Duration::from_millis(300)),
                )
                .build()
                .unwrap();
            let put = PutOptions::from(if_match("e".to_owned()));
            let e = store.put_opts(&Path::from("f"), "x".into(), put).await;
            let e = e.unwrap_err();
            assert_eq!(no_answer(&e), !answers, "{e:?}");
        }
    }
}
