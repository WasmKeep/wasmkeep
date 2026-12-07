//! Collecting the history a snapshot makes unneeded.

use super::*;

/// Deletes per batch in a collection pass; the lease is checked before each.
pub(crate) const COLLECT_BATCH: usize = 100;

/// Garbage collection of one actor's history by its owner (ADR 0012),
/// detached from the replica: the owner's generation, and a view of its
/// lease, checked before every batch of deletes.
#[derive(Clone)]
pub(crate) struct Collector {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) prefix: String,
    pub(super) generation: u64,
    pub(super) lease: LeaseView,
}

impl Collector {
    /// The owner's generation.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// A collector over `store` for tests outside this module.
    #[cfg(test)]
    pub(crate) fn for_tests(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        generation: u64,
        lease: LeaseView,
    ) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            generation,
            lease,
        }
    }

    /// Whether the hold this collector belongs to is still valid.
    pub(crate) fn lease_valid(&self) -> bool {
        self.lease.is_valid()
    }

    /// One pass after the owner's created and acknowledged snapshot at
    /// `snapshot` (the caller checks that): lists the prefix, and deletes
    /// what `collectable` allows that is older than `retention` (by the
    /// bucket's `last_modified`), in batches, while the lease is valid.
    /// Returns how many objects were deleted (objects already gone count
    /// as deleted), and the bound [`Collected::oldest_ms`] when the pass
    /// went to its end.
    pub(crate) async fn collect(
        &self,
        snapshot: SegmentId,
        retention: std::time::Duration,
    ) -> Result<Collected, ReplicaError> {
        if !self.lease.is_valid() {
            return Ok(Collected {
                deleted: 0,
                oldest_ms: None,
            });
        }
        let listed_at = crate::alarm::now_ms_i64();
        let listed = self.list().await?;
        let listing = Listing::from_keys(listed.iter().map(|(k, _)| k.as_str()));
        let gone = collectable(&listing, self.generation, snapshot);
        let d = self
            .delete_older(&listed, gone, retention, COLLECT_BATCH, &|| false)
            .await?;
        // Every object a later pass could delete is one listed here and
        // not deleted, or one written since the listing started: an
        // upload in flight across it may carry an earlier time, hence the
        // slack (ADR 0012).
        let complete = d.left == 0 && !d.stopped && self.lease.is_valid();
        let slack = i64::try_from(COLLECT_SLACK.as_millis()).unwrap_or(i64::MAX);
        let oldest_ms = complete.then(|| {
            d.oldest_kept_ms
                .unwrap_or(i64::MAX)
                .min(listed_at)
                .saturating_sub(slack)
        });
        Ok(Collected {
            deleted: d.deleted,
            oldest_ms,
        })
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
        }
    }

    /// An idle pass's collection (ADR 0042, section 3, steps 4 and 5): one
    /// listing; the snapshot and keys [`idle_collectable`] gives for this
    /// collector's generation (the released one); and the deletes of
    /// those older than `retention` by `last_modified`, in batches, the
    /// lease checked before each, and `stop` too: the pass stops deleting
    /// once it says so (its deadline, an event waiting behind it, a drain),
    /// and what is left is counted in `left`, for the caller to continue in
    /// a later pass. Deletes go `batch` objects at a time
    /// ([`COLLECT_BATCH`], except in tests). A lease already invalid is
    /// [`ReplicaError::Late`], nothing listed.
    pub(crate) async fn collect_idle(
        &self,
        retention: std::time::Duration,
        batch: usize,
        stop: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<IdleCollected, ReplicaError> {
        if !self.lease.is_valid() {
            return Err(ReplicaError::Late);
        }
        let listed = self.list().await?;
        let listing = Listing::from_keys(listed.iter().map(|(k, _)| k.as_str()));
        let Some((snapshot, gone)) = idle_collectable(&listing, self.generation) else {
            return Ok(IdleCollected::NoSnapshot);
        };
        let d = self
            .delete_older(&listed, gone, retention, batch, stop)
            .await?;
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
    /// `stop` says nothing.
    async fn delete_older(
        &self,
        listed: &[(String, object_store::ObjectMeta)],
        gone: Vec<String>,
        retention: std::time::Duration,
        batch: usize,
        stop: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<Deleted, ReplicaError> {
        use futures_util::StreamExt;
        let gone: std::collections::HashSet<String> = gone.into_iter().collect();
        let retention_ms = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
        let cutoff = crate::alarm::now_ms_i64().saturating_sub(retention_ms);
        let (mut doomed, mut kept, mut oldest_kept_ms) = (Vec::new(), 0, None::<i64>);
        for (k, m) in listed {
            let at = m.last_modified.timestamp_millis();
            if gone.contains(k) && (retention.is_zero() || at <= cutoff) {
                doomed.push((m.location.clone(), at));
            } else {
                kept += usize::from(gone.contains(k));
                oldest_kept_ms = Some(oldest_kept_ms.map_or(at, |o| o.min(at)));
            }
        }
        let (mut deleted, mut stopped) = (0, false);
        for batch in doomed.chunks(batch.max(1)) {
            // ADR 0012, condition 3.
            if !self.lease.is_valid() {
                break;
            }
            if stop() {
                stopped = true;
                break;
            }
            // The stream outlives the batch: it takes its own copies.
            let owned: Vec<StorePath> = batch.iter().map(|(p, _)| p.clone()).collect();
            let locations = futures_util::stream::iter(owned.into_iter().map(Ok)).boxed();
            let results: Vec<object_store::Result<StorePath>> =
                self.store.delete_stream(locations).collect().await;
            for r in results {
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
        // Deleted in order, whole batches: the rest are still there.
        for (_, at) in doomed.iter().skip(deleted) {
            oldest_kept_ms = Some(oldest_kept_ms.map_or(*at, |o| o.min(*at)));
        }
        Ok(Deleted {
            deleted,
            kept,
            left: doomed.len().saturating_sub(deleted),
            stopped,
            oldest_kept_ms,
        })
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
    /// The earliest `last_modified` of the listed objects left in place,
    /// in milliseconds; `None` if none is.
    oldest_kept_ms: Option<i64>,
}

/// What [`Collector::collect`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Collected {
    /// Deleted (already gone counts).
    pub(crate) deleted: usize,
    /// After a pass that went to its end (listed, every delete due done,
    /// the lease valid throughout): a time, in milliseconds on the
    /// bucket's clock as `last_modified` reads it, no later than that of
    /// any object a later pass of this hold could delete, save one that
    /// becomes visible later than [`COLLECT_SLACK`] after the listing with
    /// an earlier time. Until the retention window has passed since it,
    /// such a pass deletes nothing else (ADR 0012). `None` when the pass
    /// was cut short.
    pub(crate) oldest_ms: Option<i64>,
}

/// Taken off [`Collected::oldest_ms`]: covers an upload in flight across
/// a pass's listing, which lands after it with an earlier
/// `last_modified` (every upload attempt is bounded well under this),
/// and some difference between the node's clock and the bucket's.
pub(crate) const COLLECT_SLACK: std::time::Duration = std::time::Duration::from_secs(300);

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
