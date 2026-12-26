//! The two requests of a file that name no version by themselves, its DELETE and the
//! completion of a multipart upload: on their way when their event is cut, they may take
//! effect after a later write of the file (ADR 0030, amendment of 2026-12-26).
//!
//! Two things keep them from it. Where the bucket honours it, they say which version they
//! are for ([`FileRequests`]). And on this node the next write of the file waits until they
//! have ended ([`Claims`]): an `ETag` names content, and the event that runs again often
//! writes the same.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use object_store::path::Path;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt as _};
use wasmkeep_wit::wasmkeep::actor::blobs::BlobError;

use super::bucket::{no_answer, refused};
use super::host::Gate;
use super::unavailable;
use crate::settle::{Asked, Only};

/// How long a write or a delete waits for an earlier request of the same file.
const CLAIM_WAIT: Duration = Duration::from_secs(5);
/// How long one such request has in all, its repeats included. One whose event was cut is
/// not repeated, and ends with the client's timeout (30 s).
const REQUEST_LIMIT: Duration = Duration::from_secs(60);
/// How long anybody waits for the check of the bucket. It goes on by itself, and what it
/// finds later holds from then on.
const PROOF_WAIT: Duration = Duration::from_secs(5);
/// How long after a check that got no answer the bucket is asked again.
const PROOF_AGAIN: Duration = Duration::from_secs(60);

/// What a bucket was seen to honour. Not known is `false`: the requests go without a
/// condition then.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Proven {
    /// `If-Match` on a DELETE.
    pub delete: bool,
    /// `If-Match` on the completion of a multipart upload.
    pub completion: bool,
}

/// How a node sends its files' deletes and completions, shared by every app of a process:
/// what the bucket honours is asked once.
#[derive(Debug, Clone)]
pub struct FileRequests {
    /// A client that deletes one key by `DELETE`: the bulk request takes a condition in its
    /// body, and not everywhere.
    store: Arc<dyn ObjectStore>,
    /// The same, repeating no request, for the check; `None`: nothing is to be proven.
    once: Option<Arc<dyn ObjectStore>>,
    /// The object the check writes: one for the node, so that a check that ended in the
    /// middle leaves nothing that the next does not use again.
    at: Path,
    proof: Arc<Proof>,
}

/// What came of the check so far, for the process.
#[derive(Debug, Default)]
struct Proof {
    found: std::sync::OnceLock<Proven>,
    /// When it was last begun, and what closes when that one ends.
    asked: Mutex<Option<(tokio::time::Instant, tokio::sync::watch::Receiver<()>)>>,
}

impl FileRequests {
    /// Over `store`, a client that sends single DELETEs, and `once`, the same without
    /// repeats. Both must read [`crate::settle::condition`], as a client that
    /// [`crate::settle::observe`] wraps does.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, once: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            once: Some(once),
            at: Path::from("probe/files"),
            proof: Arc::default(),
        }
    }

    /// Over a client that puts no condition on them.
    pub(crate) fn unproven(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            once: None,
            at: Path::from("probe/files"),
            proof: Arc::default(),
        }
    }

    /// The same, each client wrapped by `wrap`, for the node `node` under the key prefix
    /// `prefix`.
    pub(crate) fn wrapped(
        &self,
        prefix: &str,
        node: &str,
        wrap: impl Fn(Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>,
    ) -> Self {
        let slash = if prefix.is_empty() || prefix.ends_with('/') {
            ""
        } else {
            "/"
        };
        Self {
            store: wrap(Arc::clone(&self.store)),
            once: self.once.clone().map(wrap),
            at: Path::from(format!("{prefix}{slash}probe/files-{node}")),
            proof: Arc::clone(&self.proof),
        }
    }

    pub(super) fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Asks the bucket on a throwaway object at `at`, which is gone afterwards.
    pub async fn prove(&self, at: &Path) -> object_store::Result<Proven> {
        match &self.once {
            Some(once) => proven_on(once, at).await,
            None => Ok(Proven::default()),
        }
    }

    /// What the bucket honours: asked at the node's start, by a task of its own, and
    /// waited for [`PROOF_WAIT`] from its beginning. Without an answer by then the
    /// requests go without a condition, at once, and it is asked again a minute later.
    pub(crate) async fn proven(&self) -> Proven {
        if let Some(found) = self.proof.found.get() {
            return *found;
        }
        let Some(once) = &self.once else {
            return Proven::default();
        };
        let (begun, mut ended) = {
            let mut asked = self.proof.asked.lock().unwrap_or_else(|p| p.into_inner());
            match asked.clone().filter(|(at, _)| at.elapsed() < PROOF_AGAIN) {
                Some(asked) => asked,
                None => asked.insert(self.ask(Arc::clone(once))).clone(),
            }
        };
        let _ = tokio::time::timeout_at(begun + PROOF_WAIT, ended.changed()).await;
        self.proof.found.get().copied().unwrap_or_default()
    }

    fn ask(
        &self,
        once: Arc<dyn ObjectStore>,
    ) -> (tokio::time::Instant, tokio::sync::watch::Receiver<()>) {
        let (ends, ended) = tokio::sync::watch::channel(());
        let (proof, at) = (Arc::clone(&self.proof), self.at.clone());
        tokio::spawn(async move {
            // Closed when the check has ended, however that is.
            let _ends = ends;
            match proven_on(&once, &at).await {
                Ok(found) => {
                    let _ = proof.found.set(found);
                    if found.delete && found.completion {
                        tracing::debug!("the bucket honours If-Match on deletes and completions");
                    } else {
                        tracing::warn!(
                            delete = found.delete,
                            completion = found.completion,
                            "the bucket does not honour If-Match on every request: a delete of a \
                             file, or a write of more than 16 MiB, that the network delivers late \
                             can undo a later write of that file after the actor moved"
                        );
                    }
                }
                Err(e) => {
                    tracing::debug!(error = %e, "no answer on whether deletes take a condition");
                }
            }
        });
        (tokio::time::Instant::now(), ended)
    }
}

/// [`FileRequests::prove`] on `store`.
async fn proven_on(store: &Arc<dyn ObjectStore>, at: &Path) -> object_store::Result<Proven> {
    let proven = prove(store, at).await;
    let _ = store.delete(at).await;
    proven
}

/// Asks `store` what it honours, on a throwaway object at `at`: a request for another
/// version must be refused, and leave the object. An error is no verdict.
async fn prove(store: &Arc<dyn ObjectStore>, at: &Path) -> object_store::Result<Proven> {
    let wrong = || {
        Asked::new(
            Some(Only::IfMatch(format!("\"{}\"", "0".repeat(32)))),
            || true,
        )
    };
    store.put(at, "a".into()).await?;
    let asked = wrong();
    let delete = verdict(&asked, asked.send(store.delete(at)).await)?;
    let kept = match store.head(at).await {
        Ok(_) => true,
        Err(object_store::Error::NotFound { .. }) => false,
        Err(e) => return Err(e),
    };
    if delete && !kept {
        // It was refused, and the object is gone: by a request of a check before this.
        return Err(object_store::Error::NotFound {
            path: at.to_string(),
            source: "the object of the check is gone".into(),
        });
    }
    if !kept {
        store.put(at, "a".into()).await?;
    }
    let mut upload = store.put_multipart(at).await?;
    let completed = async {
        upload.put_part("b".into()).await?;
        let asked = wrong();
        verdict(&asked, asked.send(upload.complete()).await)
    }
    .await;
    if !matches!(completed, Ok(false)) {
        let _ = upload.abort().await;
    }
    Ok(Proven {
        delete,
        completion: completed?,
    })
}

/// Whether a request for another version was refused, as it must be. A store that knows no
/// such request says so (501), which is an answer as well.
fn verdict<T>(
    asked: &Asked,
    answer: Option<object_store::Result<T>>,
) -> object_store::Result<bool> {
    match answer {
        Some(Err(e)) if refused(&e) => Ok(true),
        Some(Err(e)) if no_answer(&e) || asked.unsaid() => Err(e),
        _ => Ok(false),
    }
}

/// How a conditional request ended.
pub(super) enum Ended<T> {
    Done(T),
    /// Another version was there.
    Refused,
}

/// Held by an event while it waits for a request that a task sends for it.
#[derive(Default)]
pub(super) struct Waiting(Arc<()>);

/// Whether the event still waits.
pub(super) struct Waits(Weak<()>);

impl Waiting {
    pub(super) fn watch(&self) -> Waits {
        Waits(Arc::downgrade(&self.0))
    }
}

/// Sends `request` under `gate` and `only`, for the event that `waits`. Once that was cut,
/// or its hold ended, an attempt that is on its way is still waited for, and none is made:
/// what is there by then may be a later write.
///
/// Counts one that ends with an attempt that got no answer: it may still land.
pub(super) async fn ask<T>(
    labels: &str,
    op: &str,
    gate: &Gate,
    only: Option<Only>,
    waits: Waits,
    request: impl Future<Output = object_store::Result<T>>,
) -> Result<object_store::Result<T>, BlobError> {
    let asked = {
        let gate = gate.clone();
        Asked::new(only, move || waits.0.strong_count() > 0 && gate.valid())
    };
    let sent = tokio::time::timeout(REQUEST_LIMIT, gate.send(asked.send(request))).await;
    let (unanswered, ended) = match sent {
        Err(_) => (true, Err(unavailable("the bucket gave no answer in time"))),
        // The lease ended while it was on its way.
        Ok(Err(e)) => (true, Err(e)),
        Ok(Ok(None)) => (false, Err(unavailable("the event ended"))),
        Ok(Ok(Some(r))) => (r.as_ref().is_err_and(no_answer), Ok(r)),
    };
    if unanswered || asked.doubt.raised() {
        crate::metrics::blob_unanswered(labels, op);
    }
    ended
}

/// The files of a node that a DELETE or a completion is on its way for.
#[derive(Debug, Default)]
pub(super) struct Claims {
    taken: Mutex<HashSet<Path>>,
    freed: tokio::sync::Notify,
}

/// One file, claimed until this is dropped.
pub(super) struct Claim {
    claims: Arc<Claims>,
    path: Path,
}

impl Claim {
    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut taken = self.claims.taken.lock().unwrap_or_else(|p| p.into_inner());
        taken.remove(&self.path);
        drop(taken);
        self.claims.freed.notify_waiters();
    }
}

impl Claims {
    /// Waits until no such request of `path` is on its way, [`CLAIM_WAIT`] at most.
    pub(super) async fn free(&self, path: &Path) -> Result<(), BlobError> {
        self.when(|taken| !taken.contains(path)).await
    }

    /// [`Self::free`], and claims it.
    pub(super) async fn claim(self: &Arc<Self>, path: &Path) -> Result<Claim, BlobError> {
        self.when(|taken| taken.insert(path.clone())).await?;
        Ok(Claim {
            claims: Arc::clone(self),
            path: path.clone(),
        })
    }

    async fn when(
        &self,
        mut done: impl FnMut(&mut HashSet<Path>) -> bool,
    ) -> Result<(), BlobError> {
        let freed = async {
            loop {
                let mut freed = std::pin::pin!(self.freed.notified());
                // From here on no release is missed.
                freed.as_mut().enable();
                if done(&mut self.taken.lock().unwrap_or_else(|p| p.into_inner())) {
                    return;
                }
                freed.await;
            }
        };
        tokio::time::timeout(CLAIM_WAIT, freed).await.map_err(|_| {
            unavailable(
                "an earlier delete or large write of this file has not ended yet; try again",
            )
        })
    }
}
