//! Encrypting the files that were there before (ADR 0063, section 8): each is read and written
//! back as its sealed form, on the condition that it still is the very version that was read.
//!
//! So nothing that the app does meanwhile is undone: a file that it wrote again, or deleted, is
//! another version or none, and the bucket refuses. That needs an `ETag` which no other write
//! of the file can have. It names content, and two writers in the clear can write the same; so the
//! pass begins only once nobody writes in the clear any more, and each sealed form is one of its
//! kind.
//!
//! It holds no actor and no lease. Two nodes that do it at once, or one that goes on after
//! another took over, send requests of which the bucket takes one.

use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt as _;
use object_store::{Attribute, GetOptions, PutPayload};
use wasmkeep_wit::wasmkeep::actor::blobs::Condition;

use super::super::bucket::{Bucket, if_match, options, refused};
use super::super::host::Gate;
use super::super::keys::DEFAULT_CONTENT_TYPE;
use super::super::late::Ended;
use super::super::streams::{Held, Spool};
use super::super::{Backend, Blobs, MAX_BUFFERED, Write};
use super::writing::{Seal, stored};
use crate::file_inventory::{self, Entry, File, object_name};
use crate::sealed::file::FileForm;
use crate::settle::Only;

/// Beginnings read at once by one round.
const LOOKS: std::num::NonZeroUsize = std::num::NonZeroUsize::new(16).unwrap();
/// Files found before the first of them is written: while that goes on, nobody reads the listing,
/// and it begins again after the last one.
const BATCH: usize = 256;
/// Files of at most [`MAX_BUFFERED`] bytes written at once. Larger ones go one by one.
const AT_ONCE: usize = 4;
/// Names that a round keeps of what it could not do.
const NAMED: usize = 3;

/// What came of one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Again {
    /// It is encrypted now.
    Sealed,
    /// It was written again or deleted meanwhile, and left alone.
    Changed,
    /// It cannot be done here: why.
    Stuck(String),
    /// Not this time.
    Failed(String),
}

impl Again {
    /// `outcome` of `wasmkeep_blob_sealed_again_total`.
    fn label(&self) -> &'static str {
        match self {
            Self::Sealed => "sealed",
            Self::Changed => "changed",
            Self::Stuck(_) => "stuck",
            Self::Failed(_) => "failed",
        }
    }
}

/// What one round over all files found.
#[derive(Debug, Default)]
pub(crate) struct Round {
    pub(crate) files: u64,
    /// Those that were in the clear.
    pub(crate) plain: u64,
    pub(crate) sealed: u64,
    /// Of those that stayed so: how many, and some of them with why.
    pub(crate) left: u64,
    pub(crate) named: Vec<(String, String)>,
    /// It was told to stop.
    pub(crate) cut: bool,
}

impl Round {
    fn note(&mut self, app: &str, rel: &str, outcome: Again) {
        crate::metrics::file_sealed_again(app, outcome.label());
        match outcome {
            Again::Sealed => self.sealed += 1,
            // What is there now is encrypted, or gone.
            Again::Changed => {}
            Again::Stuck(why) | Again::Failed(why) => {
                self.left += 1;
                if self.named.len() < NAMED {
                    self.named.push((rel.to_owned(), why));
                }
            }
        }
    }
}

impl Blobs {
    /// Encrypts every file of this runtime's epoch that is in the clear, while `go_on` says so.
    /// It keeps nothing: what is done is seen in the bucket by the next one.
    ///
    /// # Errors
    /// The bucket did not list them to the end.
    pub(crate) async fn seal_old_files(&self, go_on: impl Fn() -> bool) -> Result<Round, String> {
        let Backend::Bucket(bucket) = &self.backend else {
            return Ok(Round::default());
        };
        let Some(Some(reading)) = bucket.reading.get() else {
            return Err("nobody said how the app's files are encrypted".into());
        };
        let mut round = Round::default();
        let (store, root, epoch) = (bucket.store.as_ref(), &reading.root, &bucket.epoch);
        let mut after = None;
        let mut ended = false;
        while !ended {
            let mut files = file_inventory::list_after(store, root, epoch, after.as_ref(), LOOKS);
            let mut plain = Vec::new();
            while plain.len() < BATCH {
                if !go_on() {
                    round.cut = true;
                    return Ok(round);
                }
                let Some(entry) = files.next().await else {
                    ended = true;
                    break;
                };
                let Entry::File(file) = entry.map_err(|e| e.to_string())? else {
                    continue;
                };
                round.files += 1;
                after = Some(file.meta.location.clone());
                // One that begins as an encrypted file and does not open is for whoever reads it,
                // and for the last step.
                if matches!(file.form(), Ok(FileForm::Plain)) {
                    plain.push(file);
                }
            }
            drop(files);
            round.plain += plain.len() as u64;
            let (large, small): (Vec<_>, Vec<_>) = plain
                .into_iter()
                .partition(|file| file.meta.size > MAX_BUFFERED);
            let go_on = &go_on;
            let small = small.into_iter().map(|file| async move {
                let rel = file.rel.clone();
                let outcome = match go_on() {
                    true => Some(bucket.seal_small(file).await),
                    false => None,
                };
                (rel, outcome)
            });
            let mut small = futures_util::stream::iter(small).buffer_unordered(AT_ONCE);
            while let Some((rel, outcome)) = small.next().await {
                match outcome {
                    Some(outcome) => round.note(&self.labels, &rel, outcome),
                    None => round.cut = true,
                }
            }
            for file in large {
                if !go_on() {
                    round.cut = true;
                    break;
                }
                let rel = file.rel.clone();
                let outcome = self.seal_large(bucket, file).await;
                round.note(&self.labels, &rel, outcome);
            }
            if round.cut {
                break;
            }
        }
        Ok(round)
    }

    /// A file that goes to the bucket in parts. As every such write it waits on the node's disk,
    /// within the budgets for that.
    async fn seal_large(&self, bucket: &Arc<Bucket>, file: File) -> Again {
        if file.too_large {
            return Again::Stuck(
                "it is too large to be encrypted: 5 GiB less 1.25 MiB is the most. Have the app \
                 write it in pieces, or delete it"
                    .into(),
            );
        }
        if !bucket.requests.proven().await.completion {
            return Again::Stuck(
                "it is over 16 MiB, and this bucket takes no condition on the last request of \
                 such a write, or did not say: written back, it could undo what the app writes \
                 meanwhile. Have the app write it again"
                    .into(),
            );
        }
        let size = file.meta.size;
        let held = Held::none(Arc::clone(&self.spool_app), Arc::clone(&self.spool_node));
        match bucket.seal_parts(file, held).await {
            Ok(outcome) => outcome,
            Err(e) => Again::Failed(format!("of {size} bytes: {e}")),
        }
    }
}

impl Bucket {
    /// The object of `file`, of the version that was looked at, and its type; `None`: another is
    /// there, or none.
    async fn as_looked_at(
        &self,
        file: &File,
    ) -> Result<Option<(object_store::GetResult, Write)>, String> {
        let options = GetOptions {
            if_match: file.meta.e_tag.clone(),
            ..GetOptions::default()
        };
        let got = match self.store.get_opts(&file.meta.location, options).await {
            Ok(got) => got,
            Err(e) if refused(&e) => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        // Some stores give the version that is there now.
        if got.meta.e_tag != file.meta.e_tag || got.meta.size != file.meta.size {
            return Ok(None);
        }
        let kind = got.attributes.get(&Attribute::ContentType);
        let write = Write {
            content_type: kind.map_or(DEFAULT_CONTENT_TYPE, AsRef::as_ref).to_owned(),
            condition: Condition::Any,
        };
        Ok(Some((got, write)))
    }

    /// The data key in use, and the name of the file at `rel`. An app whose files are not
    /// encrypted has none.
    async fn seal_of(&self, rel: &str) -> Result<Seal, String> {
        let found = self.write_key().await.map_err(|e| format!("{e:?}"))?;
        let (key, root) = found.ok_or("the app's files are not encrypted")?;
        let name = object_name(root, rel).map_err(|e| e.to_string())?;
        Ok(Seal::new(key, name))
    }

    async fn seal_small(&self, file: File) -> Again {
        self.sealed_small(&file).await.unwrap_or_else(Again::Failed)
    }

    async fn sealed_small(&self, file: &File) -> Result<Again, String> {
        let etag = file.meta.e_tag.clone().filter(|etag| !etag.is_empty());
        let etag = etag.ok_or("the bucket names no version of it")?;
        let Some((got, write)) = self.as_looked_at(file).await? else {
            return Ok(Again::Changed);
        };
        let body: Bytes = got.bytes().await.map_err(|e| e.to_string())?;
        if body.len() as u64 != file.meta.size {
            return Err("the bucket did not give all of it".into());
        }
        let seal = self.seal_of(&file.rel).await?;
        let object = seal.whole(body, &write).await;
        let object = object.map_err(|e| format!("{e:?}"))?;
        let path = &file.meta.location;
        let sent = options(&stored(&write), if_match(etag));
        match self
            .store
            .put_opts(path, PutPayload::from(object), sent)
            .await
        {
            Ok(r) => {
                self.remember(path, r.e_tag.as_deref());
                Ok(Again::Sealed)
            }
            // Or the client sent it twice, and the first one landed: the next look says.
            Err(e) if refused(&e) => Ok(Again::Changed),
            Err(e) => Err(e.to_string()),
        }
    }

    async fn seal_parts(self: &Arc<Self>, file: File, held: Held) -> Result<Again, String> {
        let etag = file.meta.e_tag.clone().filter(|etag| !etag.is_empty());
        let etag = etag.ok_or("the bucket names no version of it")?;
        let Some((got, write)) = self.as_looked_at(&file).await? else {
            return Ok(Again::Changed);
        };
        let said = |e| format!("{e:?}");
        let spool = Spool::create(self.spool_path(), file.meta.size, held, true).await;
        let spool = spool.map_err(said)?;
        let mut body = got.into_stream();
        while let Some(more) = body.next().await {
            let more = match more {
                Ok(more) => spool.append(more).await.map_err(said),
                Err(e) => Err(e.to_string()),
            };
            if let Err(e) = more {
                spool.abandon();
                return Err(e);
            }
        }
        let spooled = spool.finish().await.map_err(said)?;
        if spooled.size != file.meta.size {
            return Err("the bucket did not give all of it".into());
        }
        let opened = std::fs::File::open(&spooled.path).map_err(|e| e.to_string())?;
        let seal = self.seal_of(&file.rel).await?;
        let begun = seal.begin(opened, spooled.size, &write, self.largest_object());
        let parts = begun.await.map_err(said)?;
        let path = &file.meta.location;
        let upload = self.upload(path, parts, &stored(&write), &Gate::Free).await;
        let mut upload = upload.map_err(said)?;
        let claim = match self.claims.claim(path).await {
            Ok(claim) => claim,
            Err(e) => {
                let _ = upload.abort().await;
                return Err(said(e));
            }
        };
        let only = Some(Only::IfMatch(etag));
        match self.complete(claim, only, upload, &Gate::Free).await {
            Ok(Ended::Done(_)) => Ok(Again::Sealed),
            Ok(Ended::Refused) => Ok(Again::Changed),
            Err(e) => Err(said(e)),
        }
    }
}
