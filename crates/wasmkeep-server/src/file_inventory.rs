//! List the files of one epoch, with the first bytes that tell their form (ADR 0063).
//! The listing gives no proof of a header. A writer needs the version of the file
//! that it read, and must still open a sealed file before trusting it.

use std::num::NonZeroUsize;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt as _, TryStreamExt as _, stream::BoxStream};
use object_store::{Attribute, GetOptions, GetRange, ObjectMeta, ObjectStore, path::Path};
use wasmkeep_cluster::{blob_sweep, state_root::StateRoot};

use crate::sealed::{
    ObjectName, SealedError,
    file::{self, FileForm},
};

/// One entry under the app's blobs folder.
#[derive(Debug)]
pub enum Entry {
    /// A file of the epoch being read.
    File(File),
    /// Another epoch, or a key that is not a file.
    Elsewhere,
    /// Deleted since it was listed.
    Gone,
}

/// What a listing and at most one range request tell of a file.
pub struct File {
    /// Its path below the epoch, including its namespace.
    pub rel: String,
    /// Of the version read, including its ETag.
    pub meta: ObjectMeta,
    /// Up to the first 1,024 bytes. Empty for files too short for the mark.
    pub first: Bytes,
    /// Whether the plain file would be over the limit once sealed.
    pub too_large: bool,
}

impl std::fmt::Debug for File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("File")
            .field("rel", &self.rel)
            .field("size", &self.meta.size)
            .finish_non_exhaustive()
    }
}

impl File {
    /// What the beginning says, without a key.
    ///
    /// # Errors
    /// The file begins with the mark but is of another form or cut short.
    pub fn form(&self) -> Result<FileForm, SealedError> {
        file::form(&self.first)
    }
}

/// The name a file is sealed under. `rel` is below the epoch. File keys
/// use `Path::parse`. In particular a tilde stays a tilde.
///
/// # Errors
/// The name lacks a namespace or a file key.
pub fn object_name(root: &StateRoot, rel: &str) -> Result<ObjectName, SealedError> {
    let (at, _) = rel.match_indices('/').nth(2).ok_or(SealedError::NotAFile)?;
    if at + 1 == rel.len() {
        return Err(SealedError::NotAFile);
    }
    Ok(ObjectName::file(root, &rel[..at], &rel[at + 1..]))
}

/// The epoch of a file's key under `blobs/`,
/// `<epoch>/<class>/<name id>/<incarnation>/<key>` or
/// `<epoch>/_front/main/0/<key>`; `None` for any other key.
pub fn file_epoch(rel: &str) -> Option<&str> {
    let mut parts = rel.splitn(5, '/');
    let (epoch, class, id, incarnation, key) = (
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
    );
    let front = (class, id, incarnation) == ("_front", "main", "0");
    let actor = blob_sweep::parse_key(&format!("{class}/{id}/{incarnation}")).is_some();
    (blob_sweep::is_epoch(epoch) && (front || actor) && !key.is_empty()).then_some(epoch)
}

/// The app's files in all epochs.
pub fn folder(root: &StateRoot) -> Path {
    Path::from(root.whole(&format!("{}blobs", root.bucket())))
}

/// The folders on a node's disk with an actor's files, of a node that ran
/// without a bucket. Of all epochs and incarnations.
pub fn attached_on_disk(
    data: &std::path::Path,
    root: &StateRoot,
    actor: &wasmkeep_runtime::ActorAddress,
) -> std::io::Result<Vec<std::path::PathBuf>> {
    let blobs = app_folder(data, root).join("blobs");
    let epochs = match std::fs::read_dir(blobs) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        epochs => epochs?,
    };
    let of = crate::blobs::actor_folder(actor.class(), actor.name());
    let mut found = Vec::new();
    for epoch in epochs {
        let dir = epoch?.path().join(&of);
        if dir.try_exists()? {
            found.push(dir);
        }
    }
    Ok(found)
}

/// The folders on a node's disk for uploads, restores and deletes under way.
/// A process that is killed leaves its files there, in the clear, and their
/// names do not say of which actor they are.
pub fn unfinished_on_disk(data: &std::path::Path, root: &StateRoot) -> [std::path::PathBuf; 2] {
    [
        data.join(crate::state_dir(root).scratch),
        app_folder(data, root).join(crate::blobs::SPOOL),
    ]
}

fn app_folder(data: &std::path::Path, root: &StateRoot) -> std::path::PathBuf {
    data.join(root.local_root(wasmkeep_storage::encode_segment))
}

/// Stream the files of the app. At most `at_once` reads are outstanding.
/// A failed read stops the caller. A deleted file is counted separately.
pub fn list<'a>(
    store: &'a dyn ObjectStore,
    root: &StateRoot,
    epoch: &'a str,
    at_once: NonZeroUsize,
) -> BoxStream<'a, object_store::Result<Entry>> {
    list_after(store, root, epoch, None, at_once)
}

/// [`list`], from right after the file `after` on, in the order of the bucket.
pub fn list_after<'a>(
    store: &'a dyn ObjectStore,
    root: &StateRoot,
    epoch: &'a str,
    after: Option<&Path>,
    at_once: NonZeroUsize,
) -> BoxStream<'a, object_store::Result<Entry>> {
    let base = folder(root);
    let prefix = format!("{base}/");
    let listing = match after {
        Some(after) => store.list_with_offset(Some(&base), after),
        None => store.list(Some(&base)),
    };
    let listing = listing.fuse();
    let listed = futures_util::stream::try_unfold(listing, |mut listing| async move {
        let next = tokio::time::timeout(Duration::from_secs(30), listing.next())
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "listing files",
                source: Box::new(e),
            })?;
        Ok(next.transpose()?.map(|meta| (meta, listing)))
    });
    listed
        .map_ok(move |meta| {
            let rel = meta
                .location
                .as_ref()
                .strip_prefix(&prefix)
                .filter(|rel| file_epoch(rel) == Some(epoch))
                .and_then(|rel| rel.split_once('/'))
                .map(|(_, rel)| rel.to_owned());
            async move {
                match rel {
                    None => Ok(Entry::Elsewhere),
                    Some(rel) => inspect(store, rel, meta).await,
                }
            }
        })
        .try_buffered(at_once.get())
        .boxed()
}

/// Read one listed file. Files shorter than the mark need no request.
///
/// # Errors
/// The bucket did not answer with the requested range.
pub async fn inspect(
    store: &dyn ObjectStore,
    rel: String,
    meta: ObjectMeta,
) -> object_store::Result<Entry> {
    if meta.size < crate::sealed::MAGIC.len() as u64 {
        return Ok(Entry::File(File {
            rel,
            meta,
            first: Bytes::new(),
            too_large: false,
        }));
    }
    let options = GetOptions {
        range: Some(GetRange::Bounded(0..file::FIRST as u64)),
        ..Default::default()
    };
    let got = match store.get_opts(&meta.location, options).await {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) => return Ok(Entry::Gone),
        Err(e) => return Err(e),
    };
    let meta = got.meta.clone();
    let kind = got
        .attributes
        .get(&Attribute::ContentType)
        .map_or("application/octet-stream", AsRef::as_ref);
    let too_large = too_large(meta.size, kind);
    let expected = 0..meta.size.min(file::FIRST as u64);
    let failed = || object_store::Error::Generic {
        store: "reading files",
        source: format!(
            "{}: the bucket did not return the first {} bytes",
            meta.location, expected.end
        )
        .into(),
    };
    if got.range != expected {
        return Err(failed());
    }
    let first = got.bytes().await?;
    if first.len() as u64 != expected.end {
        return Err(failed());
    }
    Ok(Entry::File(File {
        rel,
        meta,
        first,
        too_large,
    }))
}

fn too_large(size: u64, kind: &str) -> bool {
    size > file::largest_in(kind, crate::blobs::MAX_FILE_CEILING)
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStoreExt as _, memory::InMemory};

    #[tokio::test]
    async fn only_the_first_kib_of_a_current_file_is_read() {
        let store = InMemory::new();
        let root = StateRoot::new("p", "acme", "shop");
        let epoch = crate::blobs::epoch(None, None);
        let front = format!("p/state/acme/shop/blobs/{epoch}/_front/main/0");
        let path = Path::parse(format!("{front}/large")).unwrap();
        store.put(&path, vec![0; 8192].into()).await.unwrap();
        let mut files = list(&store, &root, &epoch, NonZeroUsize::MIN);
        let Entry::File(file) = files.try_next().await.unwrap().unwrap() else {
            panic!()
        };
        assert_eq!(file.first.len(), 1024);
        assert_eq!(file.meta.size, 8192);
        assert_eq!(file.rel, "_front/main/0/large");
        assert_eq!(file.form().unwrap(), FileForm::Plain);
        assert!(files.try_next().await.unwrap().is_none());

        store.delete(&path).await.unwrap();
        let mut meta = file.meta;
        let found = inspect(&store, file.rel.clone(), meta.clone())
            .await
            .unwrap();
        assert!(matches!(found, Entry::Gone));
        // The same missing object, listed short. No request can have been made.
        meta.size = 6;
        let found = inspect(&store, file.rel, meta).await.unwrap();
        assert!(matches!(found, Entry::File(file) if file.first.is_empty()));
    }

    #[test]
    fn the_last_file_that_fits_depends_on_the_type() {
        let short = "image/png";
        let long = "a".repeat(256);
        let end = file::largest_in(short, crate::blobs::MAX_FILE_CEILING);
        assert!(!too_large(end, short));
        assert!(too_large(end + 1, short));
        assert!(too_large(end, &long));
        assert!(!too_large(end - 256, &long));
    }
}
