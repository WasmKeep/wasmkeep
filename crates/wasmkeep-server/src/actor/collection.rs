//! Garbage collection of an actor's history in the bucket, in the
//! background (ADR 0012).

use super::*;

/// An actor's garbage collection (ADR 0012): at most one pass at a time,
/// and one pending request while it runs. A newer request replaces the
/// pending one: its snapshot is newer, so what it collects includes what
/// the older one would have (nothing is skipped); the shorter window and
/// an erasure win.
///
/// A pass that could delete nothing is not run: after a pass that went to
/// its end, none starts before the retention window has passed since the
/// oldest object that pass left (or the time of its listing, if earlier,
/// less a slack): until then every object a pass could delete is younger
/// than the window. Nor does one start sooner than a floor after the last
/// ([`Collection::relist_after`], or a twelfth of the window if shorter):
/// past its first window a steady writer always leaves an object just
/// inside it, and would otherwise be listed after every snapshot. An
/// object that becomes visible later still with an
/// earlier `last_modified` (an upload given up that lands long after) is
/// outside that argument, so a request held back is not dropped but
/// deferred: it runs, merged with any later one, once
/// [`COLLECT_RELIST_AFTER`] has passed since the last pass (or sooner, once
/// the window has passed since the bound), whether or not another snapshot
/// comes. Such an object is kept that much longer at most while the hold
/// lasts, never deleted early; a deferred pass whose hold has ended
/// deletes nothing (its collector checks the lease), and the object then
/// waits for the next owner's first pass, as any history does. Kept in memory only, so a restarted node
/// or a new actor state runs its first pass, and per generation, so a new
/// hold does too. An erasure, or a zero window, is never held back.
pub(super) struct Collection {
    pub(super) state: std::sync::Mutex<CollectionState>,
    /// [`COLLECT_RELIST_AFTER`], shorter in tests.
    pub(super) relist_after: Duration,
    /// Moves this collection's clock forward (tests of the throttle).
    #[cfg(test)]
    pub(super) clock_ahead_ms: std::sync::atomic::AtomicI64,
}

impl Default for Collection {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::default(),
            relist_after: COLLECT_RELIST_AFTER,
            #[cfg(test)]
            clock_ahead_ms: std::sync::atomic::AtomicI64::default(),
        }
    }
}

#[derive(Default)]
pub(super) struct CollectionState {
    pub(super) running: bool,
    pub(super) next: Option<CollectRequest>,
    /// After a pass that went to its end: its generation,
    /// [`crate::replica::Collected::oldest_ms`], and when it ended.
    pub(super) oldest: Option<(u64, i64, i64)>,
    /// A request held back by the throttle, run when its timer fires
    /// ([`Collection::defer`]); `deferring` while that timer is armed.
    pub(super) deferred: Option<CollectRequest>,
    pub(super) deferring: bool,
}

/// However long the throttle would hold passes back, one runs once this
/// long has passed since the last pass that went to its end.
pub(super) const COLLECT_RELIST_AFTER: Duration = Duration::from_secs(300);

impl CollectionState {
    /// How long `request`'s pass is held back at `now_ms`, by what the
    /// last pass that went to its end left: `None` if it runs now. It runs
    /// once the window has passed since that pass's bound (the same
    /// comparison as a pass's own: an object goes once its `last_modified`
    /// is at or before `now_ms` less the window), or `relist_after` since
    /// that pass ended, whichever comes first, and never before a floor
    /// since that pass ended: `relist_after`, or a twelfth of the window if
    /// that is shorter.
    fn held_back(
        &self,
        request: &CollectRequest,
        now_ms: i64,
        relist_after: Duration,
    ) -> Option<Duration> {
        if request.erase || request.retention.is_zero() {
            return None;
        }
        let (generation, oldest, ended) = self.oldest?;
        if generation != request.collector.generation() {
            return None;
        }
        let ms = |d: Duration| i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
        let floor = relist_after.min(request.retention / 12);
        let due = oldest
            .saturating_add(ms(request.retention))
            .min(ended.saturating_add(ms(relist_after)))
            .max(ended.saturating_add(ms(floor)));
        let wait = due.saturating_sub(now_ms);
        (wait > 0).then(|| Duration::from_millis(u64::try_from(wait).unwrap_or(u64::MAX)))
    }
}

impl Collection {
    /// Holds `request` back for `wait`: merged into the deferred request,
    /// and a timer armed if none is, which then asks for the deferred pass
    /// again ([`spawn_collection`] decides once more). Called with the
    /// state locked.
    fn defer(
        self: &Arc<Self>,
        state: &mut CollectionState,
        address: &ActorAddress,
        request: CollectRequest,
        wait: Duration,
    ) {
        state.deferred = Some(match state.deferred.take() {
            Some(pending) => pending.merge(request),
            None => request,
        });
        if state.deferring {
            return;
        }
        state.deferring = true;
        let (collection, address) = (Arc::clone(self), address.clone());
        tokio::spawn(async move {
            tokio::time::sleep(wait.max(Duration::from_millis(10))).await;
            let deferred = {
                let mut state = collection.state.lock().unwrap_or_else(|p| p.into_inner());
                state.deferring = false;
                state.deferred.take()
            };
            if let Some(request) = deferred {
                spawn_collection(address, collection, request);
            }
        });
    }

    fn now_ms(&self) -> i64 {
        let now = crate::alarm::now_ms_i64();
        #[cfg(test)]
        let now = now.saturating_add(
            self.clock_ahead_ms
                .load(std::sync::atomic::Ordering::SeqCst),
        );
        now
    }
}

pub(super) struct CollectRequest {
    pub(super) collector: crate::replica::Collector,
    pub(super) snapshot: wasmkeep_cluster::replication::SegmentId,
    pub(super) retention: Duration,
    /// After a delete: retried a few times, since no later pass would come.
    pub(super) erase: bool,
}

impl CollectRequest {
    pub(super) fn merge(self, other: Self) -> Self {
        let (retention, erase) = (
            self.retention.min(other.retention),
            self.erase || other.erase,
        );
        let newer = if (other.snapshot.generation, other.snapshot.txid)
            >= (self.snapshot.generation, self.snapshot.txid)
        {
            other
        } else {
            self
        };
        Self {
            retention,
            erase,
            ..newer
        }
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
    let mut request = request;
    {
        let mut state = collection.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(wait) = state.held_back(&request, collection.now_ms(), collection.relist_after)
        {
            collection.defer(&mut state, &address, request, wait);
            return;
        }
        // A deferred request goes with this one (its snapshot is older, or
        // its window or erasure carries over in the merge).
        if let Some(deferred) = state.deferred.take() {
            request = deferred.merge(request);
        }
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
        loop {
            let oldest = run_collection(&address, &request).await;
            let mut state = collection.state.lock().unwrap_or_else(|p| p.into_inner());
            // A pass cut short leaves no bound: the next one runs.
            let ended = collection.now_ms();
            state.oldest = oldest.map(|o| (request.collector.generation(), o, ended));
            let Some(next) = state.next.take() else {
                state.running = false;
                return;
            };
            match state.held_back(&next, ended, collection.relist_after) {
                None => request = next,
                Some(wait) => {
                    collection.defer(&mut state, &address, next, wait);
                    state.running = false;
                    return;
                }
            }
        }
    });
}

/// Runs `request`'s pass, an erasure's with its retries; returns
/// [`crate::replica::Collected::oldest_ms`] of the pass that ended it.
pub(super) async fn run_collection(
    address: &ActorAddress,
    request: &CollectRequest,
) -> Option<i64> {
    let attempts = if request.erase { ERASE_ATTEMPTS } else { 1 };
    let mut wait = Duration::from_secs(1);
    for attempt in 1..=attempts {
        match request
            .collector
            .collect(request.snapshot, request.retention)
            .await
        {
            Ok(c) => {
                tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), snapshot = ?request.snapshot, deleted = c.deleted, "history collected");
                return c.oldest_ms;
            }
            Err(e) => {
                crate::metrics::inc(&crate::metrics::METRICS.history_collect_failures);
                let last = attempt == attempts || !request.collector.lease_valid();
                if last {
                    tracing::warn!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), error = %e, erase = request.erase, "collecting history failed; it is tried again after the next snapshot");
                    return None;
                }
                tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), error = %e, "collecting history failed; retrying");
                tokio::time::sleep(wait).await;
                wait *= 2;
            }
        }
    }
    None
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
