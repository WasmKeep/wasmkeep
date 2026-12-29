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
use wasmkeep_cluster::sealed_state::files::Stores;
use wasmkeep_wit::wasmkeep::actor::blobs::BlobError;

use super::super::bucket::{Bucket, PART};
use super::super::keys::DEFAULT_CONTENT_TYPE;
use super::super::{Namespace, Write, unavailable};
use super::{NOT_NOW, NoKey, SealedError, StateRoot};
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
    pub(super) async fn write_key(&self) -> Result<Option<(Arc<DataKey>, &StateRoot)>, BlobError> {
        self.key_for(false).await
    }

    /// The same for one that is `marked`: it begins as an encrypted one does.
    async fn key_for(&self, marked: bool) -> Result<Option<(Arc<DataKey>, &StateRoot)>, BlobError> {
        let Some(looks) = self.stands().await? else {
            return Ok(None);
        };
        let number = match looks.stand.stores(marked) {
            Stores::InTheClear => return Ok(None),
            Stores::Under(number) => number,
            Stores::NotNow => {
                return Err(unavailable(format!("the file was not stored: {NOT_NOW}")));
            }
            Stores::Marked => {
                return Err(BlobError::NotAllowed(
                    "the file begins with WKSEAL and a zero, as an encrypted one does, and this \
                     app's files are about to be encrypted: write it again once they are"
                        .into(),
                ));
            }
        };
        let key = looks.reading.keys.key(number).await.map_err(|e| {
            let (NoKey::Unasked(why) | NoKey::None(why)) = e;
            unavailable(format!(
                "the file was not stored: it cannot be encrypted: {why}"
            ))
        })?;
        Ok(Some((key, &looks.reading.root)))
    }

    /// What the file `key` that begins as `first` is sealed with; `None`: it is written in the
    /// clear.
    pub(in super::super) async fn seal(
        &self,
        ns: &Namespace,
        key: &str,
        first: &[u8],
    ) -> Result<Option<Seal>, BlobError> {
        let marked = first.starts_with(crate::sealed::MAGIC);
        let found = self.key_for(marked).await?;
        Ok(found.map(|(data_key, root)| Seal {
            key: data_key,
            name: ObjectName::file(root, ns.rel(), key),
        }))
    }

    /// Asked right before a request that stores a file in the clear, which begins as `clear`
    /// (`None`: it is sealed, and that is good at any time). What was known when the write began
    /// may be hours old: a large file is sent in parts, and a process can stand still between two
    /// requests. It is stored in the clear while the app's files are, by the same rule on how it
    /// begins. An hour after the step that encrypts them no such request comes any more, and the
    /// last step rests on that.
    pub(in super::super) async fn stays_clear(
        &self,
        clear: Option<&[u8]>,
    ) -> Result<(), BlobError> {
        let Some(first) = clear else {
            return Ok(());
        };
        let marked = first.starts_with(crate::sealed::MAGIC);
        match self.key_for(marked).await? {
            None => Ok(()),
            Some(_) => Err(unavailable(
                "the app's files began to be encrypted while this one was written: write it again",
            )),
        }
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
    pub(super) fn new(key: Arc<DataKey>, name: ObjectName) -> Self {
        Self { key, name }
    }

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
