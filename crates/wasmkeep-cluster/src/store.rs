//! What some commands and checks need from a bucket beyond conditional
//! writes ([`Bucket`]): listings, server-side copies and plain writes and
//! deletes. Implemented over `object_store` in
//! `crate::object_store::ObjectStoreBucket`.

use crate::lease::{Bucket, BucketError};

/// One listed object.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ObjectMeta {
    /// Its key relative to the bucket prefix, as written (not as the
    /// store escapes it).
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
    /// When it was last written, by the bucket's clock (ms).
    pub modified_ms: u64,
    /// Its entity tag, if the store gives one.
    pub etag: Option<String>,
}

/// One page of a listing ([`Store::list_page`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Page {
    /// The objects of the page, in the store's order.
    pub objects: Vec<ObjectMeta>,
    /// Where the next page starts (after this key), when the page was
    /// full; `None`: the listing ended here.
    pub next: Option<String>,
}

/// Objects a page holds at most: what one listing request of S3 returns.
pub const PAGE: usize = 1_000;

/// A bucket that lists, copies, writes and deletes, beyond conditional
/// writes.
#[allow(async_fn_in_trait)]
pub trait Store: Bucket {
    /// Every object under `prefix`, in key order.
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError>;
    /// At most `max` objects under `prefix` whose keys come after `after`
    /// in the store's order (all of them from the start, `None`): one
    /// listing request for `max` up to [`PAGE`]. A caller keeps
    /// [`Page::next`] to list the next page later, in another pass.
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<Page, BucketError>;
    /// The names of the folders directly under `prefix` (which ends in
    /// `/`), as written.
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError>;
    /// Copies `from` to `to` inside the bucket, overwriting it.
    async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError>;
    /// Writes `key`, whatever is there.
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError>;
    /// Deletes `key` (absent is fine). The bucket's client may send it again after
    /// an answer that never came or a 5xx, though the first took effect: only for a
    /// key that nobody writes again.
    async fn delete(&self, key: &str) -> Result<(), BucketError>;
    /// Deletes `key`, a key that is written again once it is gone: one request, which
    /// no client repeats. A repeat of one that took effect would delete what the next
    /// writer put there. An error says nothing of whether it took effect.
    async fn delete_once(&self, key: &str) -> Result<(), BucketError>;
}

/// A page cut from a whole listing in key order, for a store that lists
/// only whole prefixes (a test's or a simulation's): the objects after
/// `after`, at most `max`.
#[must_use]
pub fn page_of(mut listed: Vec<ObjectMeta>, after: Option<&str>, max: usize) -> Page {
    listed.sort();
    let mut objects: Vec<ObjectMeta> = listed
        .into_iter()
        .filter(|m| after.is_none_or(|a| m.key.as_str() > a))
        .take(max.saturating_add(1))
        .collect();
    let next = if objects.len() > max {
        objects.truncate(max);
        objects.last().map(|m| m.key.clone())
    } else {
        None
    };
    Page { objects, next }
}
