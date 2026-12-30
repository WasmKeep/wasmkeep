//! Collecting the history a snapshot makes unneeded.

use super::*;
use crate::settle::harmless_if_late;
use wasmkeep_cluster::replication::split_erased;

/// Deletes per batch of a clean-up, of an actor's history or of its files; the lease is
/// checked before each, and one under way is given up as it ends.
///
/// Small, and one after another: a bucket may delete the keys of a request in turn
/// (measured on 2026-12-25: 11 ms a key, and ten times that when it is busy), so 100 keys
/// can take longer than the 30 s that a request may, and batches side by side only wait
/// for each other. The price is a request for every 20 objects that each took a request
/// to write.
pub(crate) const COLLECT_BATCH: usize = 20;

/// The snapshot to delete below, and the keys that may go, of a listing.
type Rule<'a> = dyn Fn(&Listing) -> Option<(SegmentId, Vec<String>)> + Send + Sync + 'a;

/// Garbage collection of one actor's history by its owner (ADR 0012),
/// detached from the replica: the owner's generation, and a view of its
/// lease, checked before every batch of deletes.
#[derive(Clone)]
pub(crate) struct Collector {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) prefix: String,
    pub(super) generation: u64,
    pub(super) lease: LeaseView,
    pub(super) sealing: Arc<Sealing>,
}

impl Collector {
    /// A collector of the history under `prefix` in `store`, for a hold of
    /// `generation` that stays valid (tests elsewhere in the crate).
    #[cfg(test)]
    pub(crate) fn for_tests(store: Arc<dyn ObjectStore>, prefix: &str, generation: u64) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            generation,
            lease: LeaseView::always_valid(generation),
            sealing: Sealing::off(),
        }
    }

    /// The owner's generation.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether the hold this collector belongs to is still valid.
    pub(crate) fn lease_valid(&self) -> bool {
        self.lease.is_valid()
    }

    /// One pass after the owner's created and acknowledged snapshot at
    /// `snapshot` (the caller checks that): lists the prefix, and deletes
    /// what `collectable` allows that is older than `retention` (by the
    /// bucket's `last_modified`), in batches, while the lease is valid.
    /// Of a delete whose reset is at `erase`, what came before it goes whatever
    /// its age, and only that ([`split_erased`]).
    /// Returns how many objects were deleted (objects already gone count
    /// as deleted).
    pub(crate) async fn collect(
        &self,
        snapshot: SegmentId,
        retention: std::time::Duration,
        erase: Option<SegmentId>,
    ) -> Result<usize, ReplicaError> {
        if !self.lease.is_valid() {
            return Ok(0);
        }
        let listed = self.list().await?;
        let listing = Listing::from_keys(listed.iter().map(|(k, _)| k.as_str()));
        let gone = collectable(&listing, self.generation, snapshot);
        let (at_once, gone) = match erase {
            Some(reset) => split_erased(gone, reset),
            None => (Vec::new(), gone),
        };
        let mut deleted = 0;
        for (keys, window) in [(at_once, std::time::Duration::ZERO), (gone, retention)] {
            let never = || false;
            let done = self.delete_older(&listed, keys, window, COLLECT_BATCH, &never, &never);
            deleted += harmless_if_late(done).await?.deleted;
        }
        Ok(deleted)
    }

    /// The collector of an idle pass (ADR 0042, section 3): `generation`
    /// is the released record's, which the pass's own hold acquired
    /// unchanged, and `lease` is the view of that new hold. Built from the
    /// cluster: the pass restores nothing and has no replica.
    pub(crate) fn idle(
        cluster: &Cluster,
        address: &ActorAddress,
        generation: u64,
        lease: LeaseView,
    ) -> Self {
        Self {
            store: Arc::clone(&cluster.store),
            prefix: format!("{}/", cluster.history_key(address)),
            generation,
            lease,
            sealing: Arc::clone(cluster.sealing()),
        }
    }

    /// An idle pass's collection (ADR 0042, section 3, steps 4 and 5): one
    /// listing; the snapshot and keys [`idle_collectable`] gives for this
    /// collector's generation (the released one); and the deletes of
    /// those older than `retention` by `last_modified`, in batches, the
    /// lease checked before each, and `stop` too: the pass stops deleting
    /// once it says so (its deadline, an event waiting behind it, a drain),
    /// and what is left is counted in `left`, for the caller to continue in
    /// a later pass. `let_go` is asked while a batch has no answer: the pass then goes
    /// on without one, whose deletes may still come to pass. Deletes go `batch` objects
    /// at a time ([`COLLECT_BATCH`], except in tests). A lease already invalid is
    /// [`ReplicaError::Late`], nothing listed.
    pub(crate) async fn collect_idle(
        &self,
        retention: std::time::Duration,
        batch: usize,
        stop: &(dyn Fn() -> bool + Send + Sync),
        let_go: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<IdleCollected, ReplicaError> {
        let rule = |listing: &Listing| {
            // Before anything is deleted, by the one listing of this try (ADR 0068).
            self.lease.passes_on(listing);
            idle_collectable(listing, self.generation)
        };
        self.collect_by(&rule, retention, batch, stop, let_go).await
    }

    /// [`Self::collect_idle`] by the actor's holder, whose acknowledged head is `head`,
    /// below a snapshot that it finds
    /// ([`holder_collectable`](wasmkeep_cluster::replication::holder_collectable)).
    pub(crate) async fn collect_held(
        &self,
        head: SegmentId,
        retention: std::time::Duration,
        stop: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<IdleCollected, ReplicaError> {
        let rule = |listing: &Listing| {
            wasmkeep_cluster::replication::holder_collectable(listing, self.generation, head)
        };
        self.collect_by(&rule, retention, COLLECT_BATCH, stop, stop)
            .await
    }

    async fn collect_by(
        &self,
        rule: &Rule<'_>,
        retention: std::time::Duration,
        batch: usize,
        stop: &(dyn Fn() -> bool + Send + Sync),
        let_go: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<IdleCollected, ReplicaError> {
        if !self.lease.is_valid() {
            return Err(ReplicaError::Late);
        }
        let listed = self.list().await?;
        let listing = Listing::from_keys(listed.iter().map(|(k, _)| k.as_str()));
        let Some((snapshot, gone)) = rule(&listing) else {
            return Ok(IdleCollected::NoSnapshot);
        };
        // This hold did not make that snapshot, and knows it by its name alone.
        // What is about to go is all that is left if nobody can open it (ADR
        // 0051, section 8).
        if self.sealing.looks_first() {
            let at = StorePath::from(format!("{}{}", self.prefix, snapshot_key(snapshot)));
            let takes = self.sealing.takes(self.store.as_ref(), &at).await;
            if !takes.map_err(|e| ReplicaError::Bucket(e.to_string()))? {
                tracing::error!(object = %at, "the app takes this snapshot no more, so nothing below it is collected: it landed after the end of a key rotation or of a conversion. Move it aside, under a name of its own outside of the app's state, and keep it");
                return Ok(IdleCollected::NoSnapshot);
            }
        }
        let deletes = self.delete_older(&listed, gone, retention, batch, stop, let_go);
        let d = harmless_if_late(deletes).await?;
        Ok(IdleCollected::Collected {
            snapshot,
            deleted: d.deleted,
            kept: d.kept,
            left: d.left,
            stopped: d.stopped,
        })
    }

    /// The prefix, listed once: each key relative to it, with the exact
    /// location and last-modified time the listing returned. A restore's
    /// lister ([`list_listed`]) without an idle limit: one attempt, which
    /// waits as long as the bucket takes; the deletes use the exact
    /// locations listed.
    async fn list(&self) -> Result<Vec<(String, object_store::ObjectMeta)>, ReplicaError> {
        list_listed(&self.store, &self.prefix, None).await
    }

    /// Deletes the listed objects `gone` names that are older than
    /// `retention`, in batches of `batch`, while the lease is valid and
    /// neither `stop`, before a batch, nor `let_go`, during one, says so.
    ///
    /// Called within [`harmless_if_late`], for the whole of it: nobody writes one of
    /// these keys again, and nobody needs one, whoever owns the actor next, since each is
    /// below a snapshot that every later hold starts from or above (`collectable`). It
    /// sends nothing else.
    async fn delete_older(
        &self,
        listed: &[(String, object_store::ObjectMeta)],
        gone: Vec<String>,
        retention: std::time::Duration,
        batch: usize,
        stop: &(dyn Fn() -> bool + Send + Sync),
        let_go: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<Deleted, ReplicaError> {
        use futures_util::StreamExt;
        let gone: std::collections::HashSet<String> = gone.into_iter().collect();
        let retention_ms = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
        let cutoff = crate::alarm::now_ms_i64().saturating_sub(retention_ms);
        let (mut doomed, mut kept) = (Vec::new(), 0);
        for (k, m) in listed {
            if !gone.contains(k) {
                continue;
            }
            if retention.is_zero() || m.last_modified.timestamp_millis() <= cutoff {
                doomed.push(m.location.clone());
            } else {
                kept += 1;
            }
        }
        let (mut deleted, mut stopped) = (0, false);
        'batches: for batch in doomed.chunks(batch.max(1)) {
            // ADR 0012, condition 3.
            if !self.lease.is_valid() {
                break;
            }
            if stop() {
                stopped = true;
                break;
            }
            // The stream outlives the batch: it takes its own copies.
            let owned: Vec<StorePath> = batch.to_vec();
            let locations = futures_util::stream::iter(owned.into_iter().map(Ok)).boxed();
            // Each result taken as the stream yields it: a pass cut short
            // (a caller's budget) still counts what was deleted before.
            let mut results = self.store.delete_stream(locations);
            loop {
                // The client sends a batch again after an error, for minutes:
                // never past the lease, when a restore of the whole app may
                // write these keys again.
                let result = tokio::select! {
                    biased;
                    result = self.lease.while_valid(results.next()) => result,
                    () = once(let_go) => {
                        stopped = true;
                        None
                    }
                };
                let Some(result) = result else {
                    break 'batches;
                };
                let Some(r) = result else {
                    break;
                };
                match r {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {
                        deleted += 1;
                        // Counted as it happens: a pass that fails later
                        // still counts what it deleted.
                        crate::metrics::inc(&crate::metrics::METRICS.history_collected);
                    }
                    Err(e) => return Err(ReplicaError::Bucket(e.to_string())),
                }
            }
        }
        Ok(Deleted {
            deleted,
            kept,
            left: doomed.len().saturating_sub(deleted),
            stopped,
        })
    }
}

/// Ends once `says` does, asked ten times a second.
async fn once(says: &(dyn Fn() -> bool + Send + Sync)) {
    while !says() {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// What [`Collector::delete_older`] did.
struct Deleted {
    /// Deleted (already gone counts).
    deleted: usize,
    /// Kept for being younger than the retention window.
    kept: usize,
    /// Old enough and not deleted: the lease ended or `stop` said so
    /// before their batch.
    left: usize,
    /// `stop` cut the deletes short.
    stopped: bool,
}

/// What an idle pass's collection did ([`Collector::collect_idle`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdleCollected {
    /// The listing has no snapshot of the released generation with its
    /// segment (a read-only wake's release, say): nothing deleted.
    NoSnapshot,
    /// Compacted below the snapshot at `snapshot`: `deleted` objects gone
    /// (already gone counts), `kept` collectable ones left for being
    /// younger than the retention window.
    Collected {
        snapshot: SegmentId,
        deleted: usize,
        kept: usize,
        /// Collectable, old enough, and not deleted: the lease ended or
        /// the pass's stop came before their batch. 0 when the pass
        /// finished.
        left: usize,
        /// The pass's stop condition cut the deletes short.
        stopped: bool,
    },
}
