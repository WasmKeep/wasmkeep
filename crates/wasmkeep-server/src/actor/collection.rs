//! Garbage collection of an actor's history in the bucket, in the
//! background (ADR 0012).

use super::*;

/// An actor's garbage collection (ADR 0012): at most one pass at a time,
/// and one pending request while it runs. A newer request replaces the
/// pending one: its snapshot is newer, so what it collects includes what
/// the older one would have (nothing is skipped), and an erasure stays one:
/// of what its delete ended, and of nothing written since.
#[derive(Default)]
pub(super) struct Collection {
    pub(super) state: std::sync::Mutex<CollectionState>,
}

#[derive(Default)]
pub(super) struct CollectionState {
    pub(super) running: bool,
    pub(super) next: Option<CollectRequest>,
}

pub(super) struct CollectRequest {
    pub(super) collector: crate::replica::Collector,
    pub(super) snapshot: wasmkeep_cluster::replication::SegmentId,
    /// How old an object must be, but for what an erase deletes.
    pub(super) retention: Duration,
    /// After a delete: retried a few times, since no later pass would come,
    /// and owed to the idle pass if it does not finish ([`Erase`]).
    pub(super) erase: Option<Erase>,
}

/// The erase after a delete (ADR 0028, section 3, step 6): what to tell
/// the idle pass when it does not finish, so that the delete's own release
/// queues a pass at a zero window instead of one a retention window later
/// ([`Queue::owe_erase`](super::compaction::Queue::owe_erase)).
#[derive(Clone)]
pub(super) struct Erase {
    pub(super) cluster: Arc<Cluster>,
    /// The actor's ownership record key.
    pub(super) key: String,
    /// The snapshot at the reset: what came before it goes at once, and what
    /// is owed if it does not, whatever later snapshot a
    /// merged request collects from ([`CollectRequest::merge`]).
    pub(super) reset: wasmkeep_cluster::replication::SegmentId,
}

impl Erase {
    /// For `address`, on a node with a bucket, after the snapshot at the
    /// reset at `reset`.
    pub(super) fn of(
        cluster: &Arc<Cluster>,
        address: &ActorAddress,
        reset: wasmkeep_cluster::replication::SegmentId,
    ) -> Self {
        Self {
            cluster: Arc::clone(cluster),
            key: cluster.owner_key(address).into(),
            reset,
        }
    }
}

impl CollectRequest {
    pub(super) fn merge(self, other: Self) -> Self {
        let (mut newer, older) = if (other.snapshot.generation, other.snapshot.txid)
            >= (self.snapshot.generation, self.snapshot.txid)
        {
            (other, self)
        } else {
            (self, other)
        };
        // The newer erase if both are: its reset is the later delete's.
        // Each keeps its own reset, never the merged snapshot, nor a window of
        // zero for what was written after it: the reset is what says that a
        // restore asked for before the delete must not run (ADR 0033, section
        // 6, step 2).
        newer.erase = newer.erase.or(older.erase);
        newer
    }
}

/// Attempts at an erasure pass (after a delete), with doubling waits from
/// one second, while the lease is held.
pub(super) const ERASE_ATTEMPTS: u32 = 5;

/// Asks for a garbage-collection pass of an actor's history after a
/// snapshot that qualifies (the caller checked it was created and
/// acknowledged by this hold; its generation is checked here), run in the
/// background (ADR 0012).
pub(super) fn spawn_collection(
    address: ActorAddress,
    collection: Arc<Collection>,
    request: CollectRequest,
) {
    if request.snapshot.generation != request.collector.generation() {
        return;
    }
    {
        let mut state = collection.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.running {
            state.next = Some(match state.next.take() {
                Some(pending) => pending.merge(request),
                None => request,
            });
            return;
        }
        state.running = true;
    }
    tokio::spawn(async move {
        let mut request = request;
        loop {
            collect_or_owe(&address, &request, None).await;
            let mut state = collection.state.lock().unwrap_or_else(|p| p.into_inner());
            match state.next.take() {
                Some(next) => request = next,
                None => {
                    state.running = false;
                    return;
                }
            }
        }
    });
}

/// [`run_collection`], cut at `budget` if one is given (a caller in the
/// actor's mailbox: the erase must not hold it without a bound). An erase
/// that did not finish, cut or out of attempts, is owed to the idle pass
/// of the delete's own release ([`Erase`]).
pub(super) async fn collect_or_owe(
    address: &ActorAddress,
    request: &CollectRequest,
    budget: Option<Duration>,
) -> bool {
    let finished = match budget {
        None => run_collection(address, request).await,
        Some(budget) => {
            if let Ok(finished) =
                tokio::time::timeout(budget, run_collection(address, request)).await
            {
                finished
            } else {
                crate::metrics::inc(&crate::metrics::METRICS.history_collect_failures);
                tracing::warn!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), ?budget, erase = request.erase.is_some(), "collecting history cut at its budget");
                false
            }
        }
    };
    if !finished && let Some(erase) = &request.erase {
        erase.cluster.idle_passes.owe_erase(&erase.key, erase.reset);
        tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), reset = ?erase.reset, "the erase after a delete did not finish; the idle pass after its release finishes it");
    }
    finished
}

/// One collection pass (retried for an erase): whether it finished.
pub(super) async fn run_collection(address: &ActorAddress, request: &CollectRequest) -> bool {
    let attempts = if request.erase.is_some() {
        ERASE_ATTEMPTS
    } else {
        1
    };
    let mut wait = Duration::from_secs(1);
    for attempt in 1..=attempts {
        match request
            .collector
            .collect(
                request.snapshot,
                request.retention,
                request.erase.as_ref().map(|erase| erase.reset),
            )
            .await
        {
            Ok(n) => {
                tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), snapshot = ?request.snapshot, deleted = n, "history collected");
                return true;
            }
            Err(e) => {
                crate::metrics::inc(&crate::metrics::METRICS.history_collect_failures);
                let last = attempt == attempts || !request.collector.lease_valid();
                if last {
                    tracing::warn!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), error = %e, erase = request.erase.is_some(), "collecting history failed; it is tried again after the next snapshot");
                    return false;
                }
                tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), error = %e, "collecting history failed; retrying");
                tokio::time::sleep(wait).await;
                wait *= 2;
            }
        }
    }
    false
}

/// A snapshot of an actor's database as a fresh one is created (its
/// schema, no data), made in a scratch directory under the data directory
/// and removed after: what a delete records when the actor's own files
/// could not be removed.
pub(super) fn empty_database_snapshot(
    storage: &Storage,
    address: &ActorAddress,
    operator_delete: Option<&str>,
    operator_restore: Option<&str>,
    replacement: &str,
    incarnation: &str,
) -> Result<wasmkeep_storage::wal::Changes, String> {
    // Declared first: removed once the database is closed.
    let scratch = crate::scratch::Scratch::new(&storage.scratch_dir())
        .map_err(|e| format!("a scratch directory: {e}"))?;
    let fresh = Storage::new(
        wasmkeep_storage::StorageConfig {
            data_dir: scratch.path().to_owned(),
            ..storage.config().clone()
        },
        storage.state().clone(),
    );
    let mut db = fresh
        .open(address.class(), address.name())
        .map_err(|e| format!("{e:#}"))?;
    mark_deleted(
        &mut db,
        operator_delete,
        operator_restore,
        replacement,
        incarnation,
    )?;
    db.start_capture().map_err(|e| e.to_string())?;
    db.snapshot().map_err(|e| e.to_string())
}

/// Writes the operator delete marker (ADR 0028) and the new blob
/// incarnation (ADR 0030, section 2) into the empty database a delete
/// leaves, before its snapshot is taken, so they travel with the reset:
/// the incarnation is durable exactly when the delete is.
pub(super) fn mark_deleted(
    db: &mut ActorDb,
    operator_delete: Option<&str>,
    operator_restore: Option<&str>,
    replacement: &str,
    incarnation: &str,
) -> Result<(), String> {
    if !wasmkeep_cluster::blob_sweep::is_incarnation(incarnation) {
        return Err(format!("{incarnation:?} is not a blob incarnation"));
    }
    // The first one is what a database without any is in: that of a delete of before the
    // files had namespaces, recorded once more as it is ([`ActorState::delete_again`]).
    // No other delete gives it.
    if incarnation != wasmkeep_cluster::blob_sweep::FIRST {
        db.set_meta(BLOB_INCARNATION_KEY, incarnation)
            .map_err(|e| e.to_string())?;
    }
    if let Some(marker) = operator_restore.filter(|marker| !marker.is_empty()) {
        db.set_meta(OPERATOR_RESTORE_KEY, marker)
            .map_err(|e| e.to_string())?;
    }
    db.set_meta("replaced", replacement)
        .map_err(|e| e.to_string())?;
    match operator_delete {
        Some(at) => db
            .set_meta(OPERATOR_DELETE_KEY, at)
            .map_err(|e| e.to_string()),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;
    use crate::replica::Collector;
    use object_store::memory::InMemory;
    use object_store::path::Path as StorePath;
    use object_store::{ObjectStore, ObjectStoreExt as _, PutOptions, PutPayload};
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};

    /// A store whose deletes answer `answered` objects, then hang.
    #[derive(Debug)]
    struct HangingDeletes {
        inner: InMemory,
        answered: usize,
    }

    impl std::fmt::Display for HangingDeletes {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("HangingDeletes")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for HangingDeletes {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &StorePath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &StorePath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            use futures_util::StreamExt as _;
            self.inner
                .delete_stream(locations)
                .take(self.answered)
                .chain(futures_util::stream::pending())
                .boxed()
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    const PREFIX: &str = "actors/t/c/a/";

    /// Generation 1's history, 1 to 10, snapshotted at 5 (the reset's,
    /// say) and at 9 (a later one), in a store whose deletes answer
    /// `answered` objects and then hang.
    async fn history(answered: usize) -> Arc<HangingDeletes> {
        let store = Arc::new(HangingDeletes {
            inner: InMemory::new(),
            answered,
        });
        let mut keys: Vec<String> = (1..=10)
            .map(|txid| {
                segment_key(&Segment {
                    id: SegmentId {
                        generation: 1,
                        txid,
                    },
                    parent_generation: 1,
                })
            })
            .collect();
        for txid in [5, 9] {
            keys.push(snapshot_key(SegmentId {
                generation: 1,
                txid,
            }));
        }
        for key in keys {
            store
                .inner
                .put(&StorePath::from(format!("{PREFIX}{key}")), vec![1].into())
                .await
                .unwrap();
        }
        store
    }

    fn at(txid: u64) -> SegmentId {
        SegmentId {
            generation: 1,
            txid,
        }
    }

    fn release_at(key: &str, txid: u64) -> wasmkeep_cluster::node_lease::Hold {
        let head = wasmkeep_cluster::hold_cell::HoldHead {
            acknowledged: Some(wasmkeep_cluster::recorded_head::Position::Known {
                generation: 1,
                txid,
                checksum: 1,
            }),
            ..Default::default()
        };
        wasmkeep_cluster::node_lease::Hold {
            key: key.into(),
            generation: 1,
            version: wasmkeep_cluster::lease::Version("v".into()),
            previous: None,
            died_at_ms: None,
            head,
        }
    }

    /// An erase merged with a later, ordinary collection request collects
    /// from the later snapshot; when it does not finish, what is owed is
    /// still the reset, so a release at the later snapshot (written since
    /// the delete) is not erased at a zero window.
    #[tokio::test]
    async fn a_merged_erase_that_does_not_finish_owes_its_reset() {
        let (_dir, _service, cluster) = super::super::idle_sweep::tests::fixture();
        let address = ActorAddress::new("default", "t", "a").unwrap();
        let store: Arc<dyn ObjectStore> = history(0).await;
        let collector = || Collector::for_tests(Arc::clone(&store), PREFIX, 1);
        let erase = CollectRequest {
            collector: collector(),
            snapshot: at(5),
            retention: Duration::ZERO,
            erase: Some(Erase::of(&cluster, &address, at(5))),
        };
        let later = CollectRequest {
            collector: collector(),
            snapshot: at(9),
            retention: Duration::from_secs(3600),
            erase: None,
        };
        let merged = erase.merge(later);
        assert_eq!(merged.snapshot, at(9));
        let finished = collect_or_owe(&address, &merged, Some(Duration::from_millis(200))).await;
        assert!(!finished, "the deletes hang");
        let key = cluster.owner_key(&address);
        assert!(
            !cluster.idle_passes.take_owed(&release_at(&key, 9)),
            "a write after the delete was owed a zero window"
        );
        // Owed again (the take forgot it): the reset's release is erased.
        assert!(!collect_or_owe(&address, &merged, Some(Duration::from_millis(200))).await);
        assert!(cluster.idle_passes.take_owed(&release_at(&key, 5)));
    }

    /// The same, finished: what the delete ended goes at once; the reset, its
    /// snapshot and what was written since keep the ordinary window.
    #[tokio::test]
    async fn a_merged_erase_leaves_the_reset_and_what_came_after_it() {
        use futures_util::TryStreamExt as _;
        let (_dir, _service, cluster) = super::super::idle_sweep::tests::fixture();
        let address = ActorAddress::new("default", "t", "a").unwrap();
        let history = history(usize::MAX).await;
        let request = |snapshot, retention, erase: Option<u64>| CollectRequest {
            collector: Collector::for_tests(Arc::clone(&history) as _, PREFIX, 1),
            snapshot: at(snapshot),
            retention,
            erase: erase.map(|reset| Erase::of(&cluster, &address, at(reset))),
        };
        let left = async || -> Vec<u64> {
            let listed = history.inner.list(Some(&StorePath::from(PREFIX)));
            let keys: Vec<_> = listed.try_collect().await.unwrap();
            let txid = |m: &object_store::ObjectMeta| {
                u64::from_str_radix(&m.location.filename().unwrap()[..16], 16).unwrap()
            };
            let mut left: Vec<u64> = keys.iter().map(txid).collect();
            left.sort_unstable();
            left
        };
        let hour = Duration::from_secs(3600);
        for (first, then) in [(true, false), (false, true)] {
            let one = |erase| match erase {
                true => request(5, Duration::ZERO, Some(5)),
                false => request(9, hour, None),
            };
            let merged = one(first).merge(one(then));
            // Its deletes hang once they are all answered: cut then.
            let _ = collect_or_owe(&address, &merged, Some(Duration::from_millis(200))).await;
            assert_eq!(left().await, [5, 5, 6, 7, 8, 9, 9, 10]);
        }
    }

    /// A collection cut at its budget in the middle of a batch still
    /// counts the deletes the bucket answered before.
    #[tokio::test]
    async fn a_collection_cut_mid_batch_counts_what_it_deleted() {
        let store: Arc<dyn ObjectStore> = history(1).await;
        let collector = Collector::for_tests(store, PREFIX, 1);
        let before = crate::metrics::METRICS
            .history_collected
            .load(std::sync::atomic::Ordering::Relaxed);
        let cut = tokio::time::timeout(
            Duration::from_millis(200),
            collector.collect(at(9), Duration::ZERO, None),
        )
        .await;
        assert!(cut.is_err(), "the deletes hang");
        let after = crate::metrics::METRICS
            .history_collected
            .load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            after > before,
            "the delete answered before the cut was not counted"
        );
    }
}
