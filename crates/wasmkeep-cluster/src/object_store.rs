//! Production bucket adapter on the `object_store` crate: S3, R2, MinIO, GCS,
//! Azure, local files or memory, with S3-style conditional writes.

use std::sync::Arc;

use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};

use crate::control::Keys;
use crate::lease::{Bucket, BucketError, Version};
use crate::membership::Directory;

/// Why [`ObjectStoreBucket::clock_ms`] has no time to give.
#[derive(Debug, thiserror::Error)]
pub enum ClockError {
    /// The probe was not written, or not read. The provider's text may hold
    /// a signed URL or a response body: a caller that shows it keeps the
    /// category only.
    #[error("the bucket's clock was not read: the probe under probe/clock/ failed")]
    Bucket(object_store::Error),
    /// The bucket dates the probe at or before 1970.
    #[error(
        "the bucket gave no usable date for an object just written under probe/clock/. The \
         command tells by the bucket's clock which nodes are live and how old an object is, \
         and does not go by this machine's clock instead"
    )]
    NoDate,
}

/// A bucket (optionally under a key prefix) for leases and heartbeats.
#[derive(Debug, Clone)]
pub struct ObjectStoreBucket {
    store: Arc<dyn ObjectStore>,
    /// [`Self::with_once`].
    once: Arc<dyn ObjectStore>,
    prefix: String,
    reads_at_once: usize,
}

/// The size of a part of [`ObjectStoreBucket::put_large`], and the smallest
/// body sent in parts.
const PART: usize = 8 << 20;

impl ObjectStoreBucket {
    /// Uses `store`, with every key under `prefix` (may be empty).
    pub fn new(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> Self {
        let mut prefix = prefix.into();
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        Self {
            once: Arc::clone(&store),
            store,
            prefix,
            reads_at_once: READS_AT_ONCE,
        }
    }

    /// Sends [`delete_once`](crate::store::Store::delete_once) through `once`: the same
    /// bucket, by a client that repeats no request. Without this, the one of
    /// [`Self::new`], which must then be such a client, or one in memory.
    #[must_use]
    pub fn with_once(mut self, once: Arc<dyn ObjectStore>) -> Self {
        self.once = once;
        self
    }

    /// Override concurrent directory body reads for an operator view.
    pub fn with_read_concurrency(mut self, reads: std::num::NonZeroUsize) -> Self {
        self.reads_at_once = reads.get();
        self
    }

    fn path(&self, key: &str) -> Path {
        Path::from(format!("{}{key}", self.prefix))
    }

    /// Writes `body` at `key`, in parts of [`PART`] when it is that large (a
    /// single request has less time than such a body can need). On an error
    /// the upload is aborted; the object may still be there, when it was the
    /// completion's answer that was lost.
    ///
    /// # Errors
    /// The first request that failed.
    pub async fn put_large(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        let path = self.path(key);
        let unavailable = |e: object_store::Error| BucketError::Unavailable(e.to_string());
        if body.len() < PART {
            return (self.store.put(&path, body.into()).await)
                .map(drop)
                .map_err(unavailable);
        }
        let mut upload = (self.store.put_multipart(&path).await).map_err(unavailable)?;
        let sent = async {
            for part in body.chunks(PART) {
                upload.put_part(part.to_vec().into()).await?;
            }
            upload.complete().await
        }
        .await;
        if let Err(e) = sent {
            let _ = upload.abort().await;
            return Err(unavailable(e));
        }
        Ok(())
    }

    /// Whether any object lives under the folder `prefix` (its last
    /// segment whole: `apps/acme/shop` does not match `apps/acme/shop2`).
    /// One listing, read no further than its first key.
    pub async fn any_key(&self, prefix: &str) -> Result<bool, BucketError> {
        use futures_util::StreamExt as _;
        let base = self.path(prefix.trim_end_matches('/'));
        match self.store.list(Some(&base)).next().await {
            None => Ok(false),
            Some(Ok(_)) => Ok(true),
            Some(Err(e)) => Err(BucketError::Unavailable(e.to_string())),
        }
    }

    /// When the object at `key` was last written, by the bucket's own clock
    /// (ms since the epoch; S3 gives whole seconds, rounded down); `None` if
    /// there is none. `wasmkeep cluster fence` checks the operator's clock
    /// against it.
    pub async fn modified_ms(&self, key: &str) -> Result<Option<u64>, BucketError> {
        match self.store.head(&self.path(key)).await {
            Ok(meta) => Ok(Some(
                u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0),
            )),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(BucketError::Unavailable(e.to_string())),
        }
    }

    /// "Now" by the bucket's own clock (ms since the epoch), or a moment
    /// before: the stamp of a probe object this writes under `probe/clock/`
    /// and removes. What a command holds the nodes' heartbeats and the age
    /// of objects against, in place of the clock of the machine it runs on:
    /// one that is ahead takes every node for stopped, and one that is
    /// behind takes a stopped node for live.
    ///
    /// # Errors
    /// The bucket did not take the probe, or gave no date for it. A caller
    /// refuses then: it does not go by its own clock instead.
    pub async fn clock_ms(&self) -> Result<u64, ClockError> {
        let probe = self.path(&format!(
            "probe/clock/{}",
            crate::control::new_request_id()
        ));
        let body = PutPayload::from_static(b"wasmkeep clock probe\n");
        // Create-only, as every write of a command: its name is new.
        let create = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        self.store
            .put_opts(&probe, body, create)
            .await
            .map_err(ClockError::Bucket)?;
        let read = self.store.head(&probe).await;
        // Best effort: a probe left behind is outside every app.
        let _ = self.store.delete(&probe).await;
        let stamp = read.map_err(ClockError::Bucket)?.last_modified;
        u64::try_from(stamp.timestamp_millis())
            .ok()
            .filter(|ms| *ms > 0)
            .ok_or(ClockError::NoDate)
    }

    /// The body at `key` and when it was last written, by the bucket's own
    /// clock (ms since the epoch), from one GET; `None` if there is none.
    pub async fn get_body_modified(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, u64)>, BucketError> {
        match self.store.get(&self.path(key)).await {
            Ok(r) => {
                let modified = u64::try_from(r.meta.last_modified.timestamp_millis()).unwrap_or(0);
                let body = r
                    .bytes()
                    .await
                    .map_err(|e| BucketError::Unavailable(e.to_string()))?;
                Ok(Some((body.to_vec(), modified)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(BucketError::Unavailable(e.to_string())),
        }
    }

    async fn put_mode(
        &self,
        key: &str,
        body: Vec<u8>,
        mode: PutMode,
    ) -> Result<Version, BucketError> {
        let update = matches!(mode, PutMode::Update(_));
        let opts = PutOptions {
            mode,
            ..PutOptions::default()
        };
        self.store
            .put_opts(&self.path(key), PutPayload::from(body), opts)
            .await
            .map(|r| encode_version(r.e_tag, r.version))
            .map_err(|e| put_error(update, e))
    }
}

/// A write's failure as a bucket error. A write conditioned on a version
/// (`update`) whose object is gone failed its condition: some stores answer
/// 404 rather than 412 (S3), and a lease or record deleted underneath its
/// holder must read as replaced, not as the bucket being unreachable.
fn put_error(update: bool, e: object_store::Error) -> BucketError {
    match e {
        object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. } => {
            BucketError::Conflict
        }
        object_store::Error::NotFound { .. } if update => BucketError::Conflict,
        e => BucketError::Unavailable(e.to_string()),
    }
}

/// Our opaque version carries both the ETag and the store's version id, as
/// object_store recommends preserving both for conditional updates.
fn encode_version(e_tag: Option<String>, version: Option<String>) -> Version {
    Version(format!(
        "{}\n{}",
        e_tag.unwrap_or_default(),
        version.unwrap_or_default()
    ))
}

fn decode_version(v: &Version) -> UpdateVersion {
    let (e_tag, version) = v.0.split_once('\n').unwrap_or((v.0.as_str(), ""));
    let some = |s: &str| (!s.is_empty()).then(|| s.to_owned());
    UpdateVersion {
        e_tag: some(e_tag),
        version: some(version),
    }
}

impl Bucket for ObjectStoreBucket {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        match self.store.get(&self.path(key)).await {
            Ok(result) => {
                let version =
                    encode_version(result.meta.e_tag.clone(), result.meta.version.clone());
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|e| BucketError::Unavailable(e.to_string()))?;
                Ok(Some((bytes.to_vec(), version)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(BucketError::Unavailable(e.to_string())),
        }
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.put_mode(key, body, PutMode::Create).await
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.put_mode(key, body, PutMode::Update(decode_version(expected)))
            .await
    }
}

impl Directory for ObjectStoreBucket {
    #[cfg(test)]
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.put_mode(key, body, PutMode::Overwrite).await.map(drop)
    }

    async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        use futures_util::TryStreamExt;
        let base = self.path(prefix);
        let metas: Vec<_> = self
            .store
            .list(Some(&base))
            .try_collect()
            .await
            .map_err(|e: object_store::Error| BucketError::Unavailable(e.to_string()))?;
        // Listed locations are in the store's encoding (a `%` in a segment is
        // escaped again): strip the prefix in that same encoding.
        let encoded_prefix = if self.prefix.is_empty() {
            String::new()
        } else {
            format!(
                "{}/",
                Path::from(self.prefix.trim_end_matches('/')).as_ref()
            )
        };
        // Not under the prefix in the store's encoding: never expected;
        // skipped rather than hand back a key that is not relative.
        let listed: Vec<(String, Path)> = metas
            .into_iter()
            .filter_map(|meta| {
                let key = meta
                    .location
                    .as_ref()
                    .strip_prefix(encoded_prefix.as_str())?
                    .to_owned();
                Some((key, meta.location))
            })
            .collect();
        self.bodies(listed).await
    }

    async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        let objects: Vec<(String, Path)> = keys
            .iter()
            .map(|key| (key.clone(), self.path(key)))
            .collect();
        self.bodies(objects).await
    }
}

/// Reads a listing or a set of keys sends at once: one slow object costs
/// one read's time, not one more read per object before it.
const READS_AT_ONCE: usize = 16;

/// The node leases of one app, each with the bucket's time of its last write
/// ([`ObjectStoreBucket::app_leases`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppLeases {
    /// The app's nodes, each with that time.
    pub nodes: Vec<(crate::membership::NodeInfo, u64)>,
    /// Objects that are no lease this version reads: each may be a node of the app.
    pub unread: Vec<String>,
}

impl AppLeases {
    /// The leases for [`Quiet::look`](crate::sealed_state::Quiet::look).
    pub fn seen(&self) -> impl Iterator<Item = crate::sealed_state::LeaseSeen<'_>> {
        self.nodes.iter().filter_map(|(node, modified_ms)| {
            Some(crate::sealed_state::LeaseSeen {
                node: &node.id,
                instance: node.instance.as_deref()?,
                state: node.lease?,
                modified_ms: *modified_ms,
                said: node.sealed_state.as_ref(),
            })
        })
    }
}

impl ObjectStoreBucket {
    /// Every node lease of `app` (`tenant/app`), the body and the time of each from one
    /// answer: all of them, or an error. A node that is left out would pass for one
    /// that ended, so an object that goes away between the listing and its read is an
    /// error too, and one that does not read as a lease is named.
    ///
    /// # Errors
    /// The bucket did not say to the end.
    pub async fn app_leases(&self, app: &str) -> Result<AppLeases, BucketError> {
        use crate::control::Keys as _;
        use crate::membership::NODES_PREFIX;
        use futures_util::{StreamExt as _, TryStreamExt as _};
        let listed = self.list_keys(NODES_PREFIX).await?;
        let reads: Vec<_> = listed
            .into_iter()
            .map(|(key, _)| async move {
                let read = self.get_body_modified(&key).await?;
                let (body, modified_ms) = read.ok_or_else(|| {
                    BucketError::Unavailable(format!("{key} went away while it was read"))
                })?;
                Ok::<_, BucketError>((key, body, modified_ms))
            })
            .collect();
        let read: Vec<(String, Vec<u8>, u64)> = futures_util::stream::iter(reads)
            .buffered(self.reads_at_once)
            .try_collect()
            .await?;
        let mut found = AppLeases::default();
        for (key, body, modified_ms) in read {
            let node = crate::membership::NodeInfo::decode(&body)
                .filter(|n| key.strip_prefix(NODES_PREFIX) == Some(n.id.as_str()));
            match node {
                Some(node) if node.app == app => found.nodes.push((node, modified_ms)),
                Some(_) => {}
                // An operator's fence where no lease was, and the mark that a removed
                // one leaves: no process of either.
                None if crate::node_lease::NodeLeaseObject::decode(&body)
                    .is_some_and(|o| crate::node_lease::created_fence(&o)) => {}
                None if crate::node_lease::forgotten(&body).is_some() => {}
                None => found.unread.push(key),
            }
        }
        Ok(found)
    }

    /// The bodies of `objects` (each its key and its location), read up to
    /// the configured concurrency (default [`READS_AT_ONCE`]) at a time, in the order given; one that is gone
    /// (deleted between a listing and its read, or by `cluster forget`) is
    /// left out. Any other failure fails the whole read.
    async fn bodies(
        &self,
        objects: Vec<(String, Path)>,
    ) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        use futures_util::{StreamExt, TryStreamExt};
        // Each read owns what it uses: nothing borrowed is held across
        // the reads in flight (the futures must be `Send` for any lifetime).
        let reads: Vec<_> = objects
            .into_iter()
            .enumerate()
            .map(|(index, (key, location))| {
                let store = Arc::clone(&self.store);
                async move {
                    match store.get(&location).await {
                        Ok(r) => r
                            .bytes()
                            .await
                            .map(|b| Some((index, key, b.to_vec())))
                            .map_err(|e| BucketError::Unavailable(e.to_string())),
                        Err(object_store::Error::NotFound { .. }) => Ok(None),
                        Err(e) => Err(BucketError::Unavailable(e.to_string())),
                    }
                }
            })
            .collect();
        let found: Vec<Option<(usize, String, Vec<u8>)>> = futures_util::stream::iter(reads)
            .buffer_unordered(self.reads_at_once)
            .try_collect()
            .await?;
        let mut found: Vec<_> = found.into_iter().flatten().collect();
        found.sort_by_key(|(index, _, _)| *index);
        Ok(found
            .into_iter()
            .map(|(_, key, body)| (key, body))
            .collect())
    }
}

impl ObjectStoreBucket {
    /// The prefix as the store spells listed locations (`%` and some other
    /// characters escaped), with its `/`.
    fn encoded_prefix(&self) -> String {
        if self.prefix.is_empty() {
            String::new()
        } else {
            format!(
                "{}/",
                Path::from(self.prefix.trim_end_matches('/')).as_ref()
            )
        }
    }

    /// A listed location as the key it was written with: relative to the
    /// prefix, each segment unescaped, so that [`Self::path`] of it
    /// addresses the same object again (a listed location given to it as
    /// is would be escaped twice).
    fn written_key(&self, location: &Path) -> Option<String> {
        written_key(&self.encoded_prefix(), location)
    }
}

/// A location an `object_store` listing gave, as the key it was written
/// with: relative to `encoded_prefix` (the prefix as the store spells it,
/// with its `/`, or empty), each segment unescaped. A listed location
/// spells a `%` in a segment as `%25`, so an escaped actor name such as
/// `%52oom` (the name `Room`) is listed as `%2552oom`; this gives back
/// `%52oom`. `None` when the location is not under the prefix.
#[must_use]
pub fn written_key(encoded_prefix: &str, location: &Path) -> Option<String> {
    let rel = location.as_ref().strip_prefix(encoded_prefix)?;
    Some(
        rel.split('/')
            .map(percent_decode)
            .collect::<Vec<_>>()
            .join("/"),
    )
}

/// Undoes `object_store`'s escaping of one path segment (`%XX`).
fn percent_decode(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push(u8::try_from(h * 16 + l).unwrap_or(b'?'));
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl crate::store::Store for ObjectStoreBucket {
    async fn list(&self, prefix: &str) -> Result<Vec<crate::store::ObjectMeta>, BucketError> {
        use futures_util::TryStreamExt;
        let metas: Vec<_> = self
            .store
            .list(Some(&self.path(prefix)))
            .try_collect()
            .await
            .map_err(|e: object_store::Error| BucketError::Unavailable(e.to_string()))?;
        let mut out: Vec<_> = metas
            .into_iter()
            .filter_map(|meta| {
                Some(crate::store::ObjectMeta {
                    key: self.written_key(&meta.location)?,
                    size: meta.size,
                    modified_ms: u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0),
                    etag: meta.e_tag,
                })
            })
            .collect();
        out.sort();
        Ok(out)
    }

    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<crate::store::Page, BucketError> {
        use futures_util::StreamExt as _;
        let base = self.path(prefix);
        // The offset is the key as written, escaped again as it was when
        // written: the very location listed (S3 sends it as StartAfter).
        let offset = after.map(|after| self.path(after));
        let mut listing = match &offset {
            Some(offset) => self.store.list_with_offset(Some(&base), offset),
            None => self.store.list(Some(&base)),
        };
        let mut page = crate::store::Page::default();
        let mut seen = 0_usize;
        // A cursor is only as good as the order: a store that lists out
        // of order, or past its offset, would make a pass skip objects or
        // list the same ones for ever. Refused rather than trusted.
        let mut last = offset;
        while seen < max {
            let Some(next) = listing.next().await else {
                page.next = None;
                return Ok(page);
            };
            let meta = next.map_err(|e| BucketError::Unavailable(e.to_string()))?;
            if last
                .as_ref()
                .is_some_and(|l| meta.location.as_ref() <= l.as_ref())
            {
                return Err(BucketError::Unavailable(format!(
                    "the store listed {} out of key order",
                    meta.location
                )));
            }
            last = Some(meta.location.clone());
            seen += 1;
            let Some(key) = self.written_key(&meta.location) else {
                continue;
            };
            page.next = Some(key.clone());
            page.objects.push(crate::store::ObjectMeta {
                key,
                size: meta.size,
                modified_ms: u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0),
                etag: meta.e_tag,
            });
        }
        // Full: the next page starts after its last key (which may list
        // nothing more). A full page none of whose objects gives a key
        // (#600; none can under the prefix today) has no such key: an
        // error, never the listing's end, which a pass would take for the
        // end of the folder.
        if max > 0 && page.next.is_none() {
            return Err(BucketError::Unavailable(format!(
                "a full page under {base} gave no key to go on from"
            )));
        }
        Ok(page)
    }

    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
        let listed = self
            .store
            .list_with_delimiter(Some(&self.path(prefix)))
            .await
            .map_err(|e| BucketError::Unavailable(e.to_string()))?;
        let mut out: Vec<String> = listed
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(percent_decode))
            .collect();
        out.sort();
        Ok(out)
    }

    async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
        self.store
            .copy(&self.path(from), &self.path(to))
            .await
            .map_err(|e| BucketError::Unavailable(e.to_string()))
    }

    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.put_mode(key, body, PutMode::Overwrite).await.map(drop)
    }

    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        Keys::delete(self, key).await
    }

    async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
        match self.once.delete(&self.path(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(BucketError::Unavailable(e.to_string())),
        }
    }
}

impl ObjectStoreBucket {
    /// Writes the request `key`, which nobody else writes, once: a client that had no
    /// answer sends it again, and one written over would have a later time, by which a
    /// node takes it for another request. One that is there with this body is this one.
    ///
    /// # Errors
    ///
    /// [`BucketError::Conflict`]: another body is there. [`BucketError::Unavailable`]:
    /// it may have been written or not, and may still land.
    pub async fn create_request(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        match self.put_mode(key, body.clone(), PutMode::Create).await {
            Ok(_) => Ok(()),
            Err(BucketError::Conflict) if self.get_body(key).await? == Some(body) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

impl Keys for ObjectStoreBucket {
    async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
        use futures_util::TryStreamExt;
        let metas: Vec<_> = self
            .store
            .list(Some(&self.path(prefix)))
            .try_collect()
            .await
            .map_err(|e: object_store::Error| BucketError::Unavailable(e.to_string()))?;
        Ok(metas
            .into_iter()
            .filter_map(|meta| {
                let key = self.written_key(&meta.location)?;
                let modified = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
                Some((key, modified))
            })
            .collect())
    }

    async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
        self.put_mode(key, Vec::new(), PutMode::Overwrite)
            .await
            .map(drop)
    }

    async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.put_mode(key, body, PutMode::Overwrite).await.map(drop)
    }

    async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
        match self.store.get(&self.path(key)).await {
            Ok(r) => Ok(Some(
                r.bytes()
                    .await
                    .map_err(|e| BucketError::Unavailable(e.to_string()))?
                    .to_vec(),
            )),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(BucketError::Unavailable(e.to_string())),
        }
    }

    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        match self.store.delete(&self.path(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(BucketError::Unavailable(e.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;
    use crate::lease::Clock;
    use crate::membership::Membership;

    struct At(Arc<std::sync::atomic::AtomicU64>);
    impl Clock for At {
        fn now_ms(&self) -> u64 {
            self.0.load(std::sync::atomic::Ordering::Relaxed)
        }

        fn steady_ms(&self) -> u64 {
            self.now_ms()
        }
    }

    /// Every lease of the app, with the bucket's time of each; what is no lease and may
    /// be a node's is named, and what surely is none is passed over.
    #[tokio::test]
    async fn the_leases_of_an_app_are_all_there_or_named() {
        use crate::lease::Bucket as _;
        use crate::node_lease::{NodeLeaseObject, NodeState, encode_forgotten};
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let bucket = ObjectStoreBucket::new(store, "p/".to_owned());
        let lease = |id: &str, app: &str, state: NodeState| {
            let payload = format!("{id}\nhttp://{id}\n0.19.0\n{app}\n\n\nserving\n\n\n");
            let lease = NodeLeaseObject {
                state,
                instance: Some("one".into()),
                written_at_ms: 1,
            };
            lease.encode_with(payload.as_bytes())
        };
        let fence_over_nothing = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 1,
        };
        for (key, body) in [
            ("nodes/a", lease("a", "acme/shop", NodeState::Live)),
            ("nodes/b", lease("b", "acme/shop", NodeState::Released)),
            ("nodes/c", lease("c", "acme/other", NodeState::Live)),
            ("nodes/moved", lease("d", "acme/shop", NodeState::Live)),
            ("nodes/later", b"wasmkeep-node 9\nlive x\n1\n".to_vec()),
            ("nodes/fence", fence_over_nothing.encode()),
            ("nodes/gone", encode_forgotten(1)),
        ] {
            bucket.create(key, body).await.unwrap();
        }
        let found = bucket.app_leases("acme/shop").await.unwrap();
        let seen: Vec<_> = found
            .seen()
            .map(|lease| (lease.node, lease.instance, lease.state))
            .collect();
        assert_eq!(
            seen,
            [
                ("a", "one", NodeState::Live),
                ("b", "one", NodeState::Released)
            ]
        );
        for (node, at) in &found.nodes {
            let key = format!("nodes/{}", node.id);
            assert_eq!(bucket.modified_ms(&key).await.unwrap(), Some(*at));
        }
        assert_eq!(found.unread, ["nodes/later", "nodes/moved"]);
    }

    fn clock(t: u64) -> (At, Arc<std::sync::atomic::AtomicU64>) {
        let cell = Arc::new(std::sync::atomic::AtomicU64::new(t));
        (At(Arc::clone(&cell)), cell)
    }

    /// A request sent twice is written once, and keeps its time.
    #[tokio::test]
    async fn a_request_is_written_once() {
        let store = Arc::new(InMemory::new());
        let bucket = ObjectStoreBucket::new(store, "p");
        let time = async || bucket.list_keys("k").await.unwrap()[0].1;
        for body in [b"".to_vec(), b"a request".to_vec()] {
            let key = format!("k/{}", body.len());
            bucket.create_request(&key, body.clone()).await.unwrap();
            let first = time().await;
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            bucket.create_request(&key, body).await.unwrap();
            assert_eq!(time().await, first);
            let other = bucket.create_request(&key, b"other".to_vec()).await;
            assert_eq!(other, Err(BucketError::Conflict));
        }
    }

    /// Keys a [`Store`](crate::store::Store) listing gives come back as
    /// written, so a copy, read or delete of a listed key reaches the same
    /// object (an escaped or long actor name, under a prefix that needs
    /// escaping too).
    #[tokio::test]
    async fn listed_keys_round_trip_through_the_store_escaping() {
        use crate::store::Store as _;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let b = ObjectStoreBucket::new(Arc::clone(&store), "p%x/q");
        let long = format!("{}~85e62acd750c4eb56b7b6a1d66dca5bf", "x".repeat(167));
        let raw = [
            "owners/acme/chat/%52oom%201%20%C3%A9".to_owned(),
            format!("owners/acme/chat/{long}"),
        ];
        for key in &raw {
            crate::store::Store::put(&b, key, key.as_bytes().to_vec())
                .await
                .unwrap();
        }
        let listed: Vec<String> = crate::store::Store::list(&b, "owners/acme/")
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.key)
            .collect();
        let mut want = raw.to_vec();
        want.sort();
        assert_eq!(listed, want);
        assert_eq!(b.list_dirs("owners/").await.unwrap(), ["acme"]);
        for key in &listed {
            let to = key.replacen("owners/acme/", "state/acme/shop/owners/", 1);
            b.copy(key, &to).await.unwrap();
            assert_eq!(b.get(&to).await.unwrap().unwrap().0, key.as_bytes());
            crate::store::Store::delete(&b, &to).await.unwrap();
            assert!(b.get(&to).await.unwrap().is_none());
        }
    }

    /// Pages of one object each, their cursor an escaped key (`%52oom`
    /// is listed as `%2552oom`), list every object once and in the
    /// store's order, the last page saying it is the last.
    #[tokio::test]
    async fn pages_resume_after_an_escaped_key() {
        use crate::store::Store as _;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let b = ObjectStoreBucket::new(Arc::clone(&store), "p%x/q");
        let keys = [
            "owners/c/%52oom",
            "owners/c/%52oom%201",
            "owners/c/Room",
            "owners/c/a",
            "owners/c/a%2Fb",
        ];
        for key in keys {
            crate::store::Store::put(&b, key, key.as_bytes().to_vec())
                .await
                .unwrap();
        }
        let whole: Vec<String> = b
            .list_page("owners/c/", None, 100)
            .await
            .unwrap()
            .objects
            .into_iter()
            .map(|m| m.key)
            .collect();
        assert_eq!(whole.len(), keys.len());
        for size in [1, 2, 5] {
            let (mut paged, mut after, mut pages) = (Vec::new(), None, 0);
            loop {
                let page = b
                    .list_page("owners/c/", after.as_deref(), size)
                    .await
                    .unwrap();
                pages += 1;
                assert!(page.objects.len() <= size);
                paged.extend(page.objects.into_iter().map(|m| m.key));
                match page.next {
                    Some(next) => after = Some(next),
                    None => break,
                }
                assert!(pages < 20, "pages never ended");
            }
            assert_eq!(paged, whole, "pages of {size}");
            for key in &paged {
                assert_eq!(b.get(key).await.unwrap().unwrap().0, key.as_bytes());
            }
        }
    }

    #[tokio::test]
    async fn escaped_move_keys_replace_the_previous_target() {
        use crate::control::{self, Keys as _};
        use crate::state_root::StateRoot;
        for text in ["%", "#", "*", "Québec", "%2F", "%2523"] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let bucket = ObjectStoreBucket::new(store, format!("prefix{text}"));
            let root = StateRoot::new("", format!("tenant{text}"), format!("app{text}"));
            let class = format!("room{text}");
            let first = control::checked_move_key(&root, &class, "x", "node-a").unwrap();
            let later = control::checked_move_key(&root, &class, "x", "node-b").unwrap();
            bucket.put_empty(&first).await.unwrap();
            assert_eq!(
                control::write_move(&bucket, &later).await.unwrap(),
                control::MoveWrite::Alone
            );
            assert!(
                bucket.get_body(&first).await.unwrap().is_none(),
                "earlier key survived: {text}"
            );
        }
    }

    #[tokio::test]
    async fn escaped_move_keys_are_raw_for_node_parsing_and_expiry() {
        use crate::control::{self, Keys as _};
        use crate::state_root::StateRoot;
        for text in ["%", "#", "*", "Québec", "%2F", "%2523"] {
            let bucket = ObjectStoreBucket::new(Arc::new(InMemory::new()), format!("prefix{text}"));
            let root = StateRoot::new("", format!("tenant{text}"), format!("app{text}"));
            let class = format!("room{text}");
            let first = control::checked_move_key(&root, &class, "x", "node-a").unwrap();
            let later = control::checked_move_key(&root, &class, "x", "node-b").unwrap();
            // The second-listing helper and the node's reader agree on raw keys.
            bucket.put_empty(&first).await.unwrap();
            bucket.put_empty(&later).await.unwrap();
            let listed = control::actor_moves(&bucket, &later).await.unwrap();
            assert_eq!(listed.len(), 2, "concurrent check: {text}");
            let read = control::read(&bucket, Some(&root), 0).await.unwrap();
            assert_eq!(read.moves, listed);
            for intent in read.moves {
                assert_eq!(intent.tenant, root.tenant());
                assert_eq!(intent.app, root.app());
                assert_eq!(intent.class, class);
                bucket.delete(&intent.key()).await.unwrap();
            }
            assert!(
                bucket
                    .list_keys(&root.base(crate::state_root::Family::Moves))
                    .await
                    .unwrap()
                    .is_empty()
            );
            // Expiry also deletes the original key, rather than escaping it twice.
            bucket.put_empty(&later).await.unwrap();
            assert!(
                control::read(&bucket, Some(&root), u64::MAX)
                    .await
                    .unwrap()
                    .moves
                    .is_empty()
            );
            assert!(bucket.get_body(&later).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn listing_strips_a_prefix_that_needs_escaping() {
        // object_store escapes `%` (and others) in path segments again; keys
        // must still come back relative to the prefix.
        for prefix in ["cluster-a", "team%20a/prod", "a b"] {
            let bucket = ObjectStoreBucket::new(Arc::new(InMemory::new()), prefix);
            bucket.put("nodes/n1", b"x".to_vec()).await.unwrap();
            let listed = bucket.list("nodes/").await.unwrap();
            let keys: Vec<_> = listed.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(keys, ["nodes/n1"], "prefix {prefix:?}");
        }
    }

    #[tokio::test]
    async fn conditional_writes_map_to_conflicts() {
        let bucket = ObjectStoreBucket::new(Arc::new(InMemory::new()), "cluster-a");
        let v1 = bucket.create("k", b"one".to_vec()).await.unwrap();
        assert_eq!(
            bucket.create("k", b"two".to_vec()).await,
            Err(BucketError::Conflict)
        );
        let v2 = bucket.replace("k", b"two".to_vec(), &v1).await.unwrap();
        assert_eq!(
            bucket.replace("k", b"three".to_vec(), &v1).await,
            Err(BucketError::Conflict)
        );
        let (body, v) = bucket.get("k").await.unwrap().unwrap();
        assert_eq!((body.as_slice(), &v), (&b"two"[..], &v2));
        assert_eq!(bucket.get("missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_conditional_replace_of_a_deleted_object_is_a_conflict() {
        // In memory answers 412; S3 answers 404 to `If-Match` on a missing
        // key. Both are a failed condition.
        let bucket = ObjectStoreBucket::new(Arc::new(InMemory::new()), "x");
        let v = bucket.create("k", b"one".to_vec()).await.unwrap();
        bucket.store.delete(&bucket.path("k")).await.unwrap();
        assert_eq!(
            bucket.replace("k", b"two".to_vec(), &v).await,
            Err(BucketError::Conflict)
        );
        let not_found = || object_store::Error::NotFound {
            path: "k".into(),
            source: "NoSuchKey".into(),
        };
        assert_eq!(put_error(true, not_found()), BucketError::Conflict);
        assert!(matches!(
            put_error(false, not_found()),
            BucketError::Unavailable(_)
        ));
    }

    #[tokio::test]
    async fn heartbeats_list_only_this_prefix() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (c1, _) = clock(10);
        let (c2, _) = clock(10);
        let (c3, _) = clock(10);
        let m1 = Membership::new(
            ObjectStoreBucket::new(Arc::clone(&store), "one"),
            c1,
            "n1",
            "a:1",
            3_000,
            0,
        )
        .unwrap();
        let m2 = Membership::new(
            ObjectStoreBucket::new(Arc::clone(&store), "one"),
            c2,
            "n2",
            "a:2",
            3_000,
            0,
        )
        .unwrap();
        let other = Membership::new(
            ObjectStoreBucket::new(Arc::clone(&store), "two"),
            c3,
            "z",
            "b:1",
            3_000,
            0,
        )
        .unwrap();
        m1.heartbeat().await.unwrap();
        m2.heartbeat().await.unwrap();
        other.heartbeat().await.unwrap();
        let ids: Vec<_> = m1
            .live_nodes()
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert_eq!(ids, ["n1", "n2"]);
    }
}
