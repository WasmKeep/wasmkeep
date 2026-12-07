//! Garbage collection of an actor's history in the bucket, in the
//! background (ADR 0012).

use super::*;

/// An actor's garbage collection (ADR 0012): at most one pass at a time,
/// and one pending request while it runs. A newer request replaces the
/// pending one: its snapshot is newer, so what it collects includes what
/// the older one would have (nothing is skipped); the shorter window and
/// an erasure win.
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
}

impl Erase {
    /// For `address`, on a node with a bucket.
    pub(super) fn of(cluster: &Arc<Cluster>, address: &ActorAddress) -> Self {
        Self {
            cluster: Arc::clone(cluster),
            key: cluster.owner_key(address),
        }
    }
}

impl CollectRequest {
    pub(super) fn merge(self, other: Self) -> Self {
        let retention = self.retention.min(other.retention);
        let (mut newer, older) = if (other.snapshot.generation, other.snapshot.txid)
            >= (self.snapshot.generation, self.snapshot.txid)
        {
            (other, self)
        } else {
            (self, other)
        };
        newer.erase = newer.erase.or(older.erase);
        Self { retention, ..newer }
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
        erase
            .cluster
            .idle_passes
            .owe_erase(&erase.key, request.snapshot);
        tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), snapshot = ?request.snapshot, "the erase after a delete did not finish; the idle pass after its release finishes it");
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
            .collect(request.snapshot, request.retention)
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
    // Unique per call in this process (two actors may be deleted at the
    // same instant), and per process.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let scratch = storage
        .scratch_dir()
        .join(format!("{}-{n}", std::process::id()));
    let result = (|| {
        let fresh = Storage::new(
            wasmkeep_storage::StorageConfig {
                data_dir: scratch.clone(),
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
    })();
    let _ = std::fs::remove_dir_all(&scratch);
    result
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
    if !wasmkeep_cluster::blob_sweep::is_incarnation(incarnation)
        || incarnation == wasmkeep_cluster::blob_sweep::FIRST
    {
        return Err(format!("{incarnation:?} is not a new blob incarnation"));
    }
    db.set_meta(BLOB_INCARNATION_KEY, incarnation)
        .map_err(|e| e.to_string())?;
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
