//! Writing an app's files encrypted (ADR 0063, "Writing").
//!
//! A file is read twice: for its salt, and to seal it. So a body that comes once lies in
//! between as a spool file on the node's disk, as every streamed write does. Whoever writes
//! asks once for the data key, and an error there refuses the write: it is never stored in
//! the clear instead.

use std::io::{Read as _, Seek as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use wasmkeep_wit::wasmkeep::actor::blobs::BlobError;

use super::super::bucket::{Bucket, PART};
use super::super::keys::DEFAULT_CONTENT_TYPE;
use super::super::{Namespace, Write, unavailable};
use super::{NoKey, SealedError, StateRoot};
use crate::sealed::file::{CHUNK, Salting, Sealer, largest_in, seal_file};
use crate::sealed::{DataKey, ObjectName};

/// A file larger than this is sealed on a thread that may take its time.
const ASIDE: usize = 256 * 1024;
/// How much is read of the spool file at once for the salt.
const READ: usize = 1024 * 1024;

/// What a file is sealed with.
pub(in super::super) struct Seal {
    key: Arc<DataKey>,
    name: ObjectName,
}

fn not_sealed(e: SealedError) -> BlobError {
    unavailable(format!("the file was not stored: {e}"))
}

/// `write` as the bucket has it: the type is in the sealed details, and the object has none.
pub(in super::super) fn stored(write: &Write) -> Write {
    Write {
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        condition: write.condition.clone(),
    }
}

impl Bucket {
    /// The data key that a new file is sealed under, and the app's root; `None`: it is written in
    /// the clear.
    async fn write_key(&self) -> Result<Option<(Arc<DataKey>, &StateRoot)>, BlobError> {
        let Some(looks) = self.looks().await? else {
            return Ok(None);
        };
        let key = looks.reading.keys.key(looks.number).await.map_err(|e| {
            let (NoKey::Unasked(why) | NoKey::None(why)) = e;
            unavailable(format!(
                "the file was not stored: it cannot be encrypted: {why}"
            ))
        })?;
        Ok(Some((key, &looks.reading.root)))
    }

    /// What the file `key` is sealed with; `None`: it is written in the clear.
    pub(in super::super) async fn seal(
        &self,
        ns: &Namespace,
        key: &str,
    ) -> Result<Option<Seal>, BlobError> {
        let found = self.write_key().await?;
        Ok(found.map(|(data_key, root)| Seal {
            key: data_key,
            name: ObjectName::file(root, ns.rel(), key),
        }))
    }

    /// The largest file of type `kind` that this app may write, if that is less than a node
    /// takes: encrypted, a file is a little longer, and its object has to be one that a
    /// backup takes.
    pub(in super::super) async fn largest_file(
        &self,
        kind: &str,
    ) -> Result<Option<u64>, BlobError> {
        // The key too: a guest hears before it sends its bytes that they cannot be stored.
        let seals = self.write_key().await?;
        Ok(seals.map(|_| largest_in(kind, self.largest_object())))
    }
}

impl Seal {
    /// The object of the file `body`, which is in memory.
    pub(in super::super) async fn whole(
        self,
        body: Bytes,
        write: &Write,
    ) -> Result<Bytes, BlobError> {
        let kind = write.content_type.clone();
        let large = body.len() > ASIDE;
        let seal = move || seal_file(&self.key, &self.name, &kind, &body);
        let object = if large {
            tokio::task::spawn_blocking(seal)
                .await
                .map_err(unavailable)?
        } else {
            seal()
        };
        object.map(Bytes::from).map_err(not_sealed)
    }

    /// Reads the spooled `file` of `size` bytes for its salt, and gives the parts of its object.
    /// Nothing was sent to the bucket before.
    pub(in super::super) async fn begin(
        self,
        file: std::fs::File,
        size: u64,
        write: &Write,
        most: u64,
    ) -> Result<Parts, BlobError> {
        let kind = write.content_type.clone();
        let largest = largest_in(&kind, most);
        if size > largest {
            return Err(BlobError::NotAllowed(format!(
                "a file of {size} bytes: this app's files are encrypted, and one of this type may \
                 have {largest} bytes at most"
            )));
        }
        // Dropped with the event, it ends the reading too.
        let cut = Cut(Arc::new(AtomicBool::new(false)));
        let was_cut = Arc::clone(&cut.0);
        let read = move || {
            let mut file = file;
            let mut salting =
                Salting::new(&self.key, self.name, &kind, size).map_err(not_sealed)?;
            let (mut left, mut buffer) = (size, vec![0; READ]);
            while left > 0 {
                if was_cut.load(Ordering::Acquire) {
                    return Err(unavailable("the write was given up"));
                }
                let piece = &mut buffer[..left.min(READ as u64) as usize];
                file.read_exact(piece).map_err(unavailable)?;
                salting.read(piece);
                left -= piece.len() as u64;
            }
            let sealer = salting.finish().map_err(not_sealed)?;
            file.rewind().map_err(unavailable)?;
            Ok(Parts {
                file,
                left: size,
                sealing: Some(Sealing {
                    object: sealer.header().to_vec(),
                    sealer,
                }),
            })
        };
        let parts = tokio::task::spawn_blocking(read)
            .await
            .map_err(unavailable)?;
        drop(cut);
        parts
    }
}

struct Cut(Arc<AtomicBool>);

impl Drop for Cut {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// The parts of a spooled file's object, each of [`PART`] bytes but the last: some stores
/// take no others.
pub(in super::super) struct Parts {
    file: std::fs::File,
    /// Bytes of the file that were not read yet.
    left: u64,
    sealing: Option<Sealing>,
}

struct Sealing {
    sealer: Sealer,
    /// Sealed, and not in a part yet: the header at first, then the end of a chunk.
    object: Vec<u8>,
}

impl Parts {
    /// Those of a `file` of `size` bytes that is stored in the clear.
    pub(in super::super) fn plain(file: std::fs::File, size: u64) -> Self {
        Self {
            file,
            left: size,
            sealing: None,
        }
    }

    /// The next part; `None`: there was one before that is the last. A file that is not the
    /// one that its salt was made for has none that is the last.
    pub(in super::super) async fn next(self) -> Result<(Self, Option<Vec<u8>>), BlobError> {
        let mut parts = self;
        tokio::task::spawn_blocking(move || {
            let part = parts.read()?;
            Ok((parts, part))
        })
        .await
        .map_err(unavailable)?
    }

    fn read(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        let Some(Sealing { sealer, object }) = &mut self.sealing else {
            if self.left == 0 {
                return Ok(None);
            }
            let mut part = vec![0; self.left.min(PART as u64) as usize];
            self.file.read_exact(&mut part).map_err(unavailable)?;
            self.left -= part.len() as u64;
            return Ok(Some(part));
        };
        object.reserve((PART + 2 * CHUNK).saturating_sub(object.len()));
        let mut chunk = vec![0; CHUNK];
        while object.len() < PART && self.left > 0 {
            let plain = &mut chunk[..sealer.next_len()];
            self.file.read_exact(plain).map_err(unavailable)?;
            self.left -= plain.len() as u64;
            sealer.chunk(plain, object).map_err(not_sealed)?;
        }
        if object.is_empty() {
            return Ok(None);
        }
        let rest = object.split_off(object.len().min(PART));
        Ok(Some(std::mem::replace(object, rest)))
    }
}
