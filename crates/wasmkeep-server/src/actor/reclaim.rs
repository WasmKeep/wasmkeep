//! The reclaim of a removed actor's local files on every node ([ADR 0054],
//! amendment of 2026-12-17, #719).
//!
//! A removal runs on one node, which removes its own files of the actor;
//! every other node that held the actor before keeps its copy, and an
//! empty history would only set that copy aside if the node ever woke the
//! actor again. Short-lived actors are never woken again: their copies
//! stayed for good. So each node sweeps its own app folder:
//!
//! **The pass** ([`reclaim_loop`]), every expiry period (or
//! `ended_record_age`, if shorter, as in tests), on every node, once the
//! app is at the removal's floors ([`Cluster::reclaim_floor`]: its upgrade
//! floor at 0.15 and a generation floor above 0, when a restore over an
//! empty history sets a local file aside instead of adopting it): the
//! databases of the app folder in path order, from a cursor kept in
//! memory, at most [`FILES_PER_PASS`] a pass. A database is a candidate
//! only if its name can be told back (not shortened with a hash), its
//! class is served, it is unmodified for `ended_record_age` and the skew
//! bound, its sidecar parses with a generation at or below the floor read
//! for the pass, and no copy set aside is beside it. Then one HEAD of its
//! ownership record: only one absent goes on, to a job.
//!
//! **The job** ([`ActorState::reclaim_local`]), in the actor's mailbox, so
//! no acquisition, restore or delete on this node runs beside it; it
//! acquires nothing. Kept if the actor is resident, held, parked, has a
//! socket, or its database is open. Otherwise the record is read again
//! (still absent), the history listed (empty), the file checked to be the
//! exact copy its sidecar records, at or below the floor (no WAL pending,
//! the checksum: `wasmkeep_storage::local_is_at`), and the copies a
//! restore set aside looked for (none): then every file of the set goes.
//!
//! Why that is safe: a local file is reused only at the exact head of the
//! bucket's history (`wasmkeep_storage::local_is_at`), and with no record
//! and no history there is no head; a later incarnation is seeded above
//! the floor, so never at the old file's generation; and over an empty
//! history a restore at these floors would set the file aside, never adopt
//! it. A file without a sidecar (never replicated, or its sidecar lost),
//! one changed since its sidecar (a WAL pending, another checksum: writes
//! never uploaded) and copies set aside may be data the bucket never had:
//! kept, as a restore keeps them.
//!
//! [ADR 0054]: ../../../../docs/adr/0054-ownership-records-that-are-removed.md

use super::*;

/// Databases a pass examines, at most.
pub(crate) const FILES_PER_PASS: usize = 1_000;

/// Jobs at once.
const PARALLEL: usize = 4;

/// How long a pass waits for one job.
const RECLAIM_WAIT: Duration = Duration::from_secs(60);

/// What a reclaim job did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Reclaimed {
    /// Every file of the set removed: the bytes they held.
    Removed(u64),
    /// Not removed (why).
    Kept(&'static str),
}

impl ActorState {
    /// The reclaim job: the actor's local files removed if it is not in
    /// use here and the bucket has neither its record nor its history,
    /// its sidecar at or below `floor`, with no copy set aside.
    pub(super) async fn reclaim_local(&mut self, floor: u64) -> Reclaimed {
        let Some(cluster) = self.cluster.clone() else {
            return Reclaimed::Kept("not in a cluster");
        };
        if self.held.is_some() || self.live.is_some() || self.db.is_some() {
            return Reclaimed::Kept("active");
        }
        if cluster.is_parked(&self.address)
            || cluster.holds_here(&self.address)
            || self.sockets.reserved_by(&self.address) > 0
        {
            return Reclaimed::Kept("active");
        }
        let path = self
            .storage
            .db_path(self.address.class(), self.address.name());
        if self.storage.is_open(&path) {
            return Reclaimed::Kept("open");
        }
        if cluster.app_refusal().is_some() {
            return Reclaimed::Kept("app");
        }
        match record_absent(&cluster, &self.address).await {
            Some(true) => {}
            Some(false) => return Reclaimed::Kept("record"),
            None => return Reclaimed::Kept("failed"),
        }
        match removal::history_keys(&cluster, &self.address).await {
            Ok(keys) if keys.is_empty() => {}
            Ok(_) => return Reclaimed::Kept("history"),
            Err(_) => return Reclaimed::Kept("failed"),
        }
        let removed = tokio::task::spawn_blocking(move || remove_set(&path, floor)).await;
        match removed {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => {
                tracing::warn!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), error = %e, "reclaiming a removed actor's local files failed");
                Reclaimed::Kept("failed")
            }
            Err(_) => Reclaimed::Kept("failed"),
        }
    }
}

/// Removes the set of files of the database at `path` if it is an exact
/// copy of what the bucket once had (its sidecar parses, at or below
/// `floor`, no WAL pending, the checksum its sidecar records) and no copy
/// was set aside: what it removed. Anything else may hold writes the
/// bucket never had, and is kept, as a restore keeps it.
fn remove_set(path: &std::path::Path, floor: u64) -> Result<Reclaimed, String> {
    use wasmkeep_storage::files::{ActorFiles, DELETE_ORDER, sidecar};
    let files = ActorFiles::new(path);
    let at = match sidecar::read(&files) {
        Some(at) if at.generation <= floor => at,
        _ => return Ok(Reclaimed::Kept("sidecar")),
    };
    if wasmkeep_storage::local_is_at(path, at.generation, at.txid).is_none() {
        return Ok(Reclaimed::Kept("changed"));
    }
    if !files.copies().map_err(|e| e.to_string())?.is_empty() {
        return Ok(Reclaimed::Kept("copies"));
    }
    let bytes = DELETE_ORDER
        .iter()
        .filter_map(|suffix| std::fs::symlink_metadata(files.with(suffix)).ok())
        .map(|m| m.len())
        .sum();
    files.delete(false).map_err(|e| format!("{e:#}"))?;
    Ok(Reclaimed::Removed(bytes))
}

/// Whether `address`'s ownership record is absent from the bucket:
/// `None` without an answer.
async fn record_absent(cluster: &Cluster, address: &ActorAddress) -> Option<bool> {
    use object_store::ObjectStoreExt as _;
    let path = object_store::path::Path::from(format!(
        "{}{}",
        cluster.state_root().prefix(),
        cluster.owner_key(address)
    ));
    match tokio::time::timeout(cluster.lease_attempt, cluster.store.head(&path)).await {
        Ok(Ok(_)) => Some(false),
        Ok(Err(object_store::Error::NotFound { .. })) => Some(true),
        _ => None,
    }
}

/// Every pass period, while the app is at the removal's floors: one pass.
/// Runs until the service is dropped or stops.
pub(super) async fn reclaim_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: Arc<Cluster>,
    storage: Storage,
) {
    let every = cluster
        .expiry_every
        .min(cluster.ended_record_age())
        .max(Duration::from_millis(100));
    // The database the next pass goes on after, or the start.
    let mut cursor: Option<std::path::PathBuf> = None;
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if cluster.app_refusal().is_some() {
            continue;
        }
        let floor = match cluster.reclaim_floor().await {
            Ok(Some(floor)) => floor,
            Ok(None) | Err(_) => continue,
        };
        cursor = reclaim_pass(&inner, &cluster, &storage, floor, cursor).await;
    }
}

/// A database of the app folder worth a HEAD of its record.
struct Candidate {
    class: String,
    name: String,
}

/// One pass from `cursor`; where the next one goes on from.
async fn reclaim_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    storage: &Storage,
    floor: u64,
    cursor: Option<std::path::PathBuf>,
) -> Option<std::path::PathBuf> {
    let root = storage.config().data_dir.join(&storage.state().dir);
    let skew = Duration::from_millis(cluster.lease_config.max_skew_ms());
    let unmodified_for = cluster.ended_record_age().saturating_add(skew);
    let listed = tokio::task::spawn_blocking(move || {
        candidates(&root, cursor.as_deref(), floor, unmodified_for)
    })
    .await;
    let Ok((found, next)) = listed else {
        return None;
    };
    for batch in found.chunks(PARALLEL) {
        futures_util::future::join_all(batch.iter().map(|c| examine(inner, cluster, c, floor)))
            .await;
    }
    next
}

/// The databases after `cursor` under `root` (`<class>/<name>.db`), in
/// path order, at most [`FILES_PER_PASS`] examined: those worth a HEAD,
/// and the last one examined if the listing goes on past it (`None`: the
/// end, so the next pass starts again).
fn candidates(
    root: &std::path::Path,
    cursor: Option<&std::path::Path>,
    floor: u64,
    unmodified_for: Duration,
) -> (Vec<Candidate>, Option<std::path::PathBuf>) {
    use wasmkeep_storage::files::{ActorFiles, sidecar};
    let sorted = |dir: &std::path::Path| -> Vec<std::path::PathBuf> {
        let mut all: Vec<_> = std::fs::read_dir(dir)
            .map(|d| d.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        all.sort();
        all
    };
    let mut found = Vec::new();
    let mut examined = 0;
    let mut last = None;
    let now = std::time::SystemTime::now();
    for class_dir in sorted(root).into_iter().filter(|p| p.is_dir()) {
        let Some(class) = class_dir
            .file_name()
            .and_then(|c| c.to_str())
            .and_then(wasmkeep_storage::decode_segment)
        else {
            continue;
        };
        for db in sorted(&class_dir) {
            if cursor.is_some_and(|c| db.as_path() <= c) {
                continue;
            }
            let Some(name) = db
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".db"))
                .and_then(wasmkeep_storage::decode_segment)
            else {
                continue;
            };
            if examined >= FILES_PER_PASS {
                return (found, last);
            }
            examined += 1;
            last = Some(db.clone());
            let old_enough = std::fs::symlink_metadata(&db)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|at| now.duration_since(at).ok())
                .is_some_and(|age| age >= unmodified_for);
            if !old_enough {
                continue;
            }
            let files = ActorFiles::new(&db);
            // Kept for good by the job: no HEAD, no job.
            if !sidecar::read(&files).is_some_and(|at| at.generation <= floor)
                || files.copies().map_or(true, |c| !c.is_empty())
            {
                continue;
            }
            found.push(Candidate {
                class: class.clone(),
                name,
            });
        }
    }
    (found, None)
}

/// One candidate: a HEAD of its record, and the job if it is absent.
async fn examine(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, c: &Candidate, floor: u64) {
    if !read(&inner.classes).contains_key(&c.class) {
        return;
    }
    let Ok(address) = ActorAddress::new(&inner.tenant, &c.class, &c.name) else {
        return;
    };
    if inner.mailboxes.contains(&address)
        || cluster.holds_here(&address)
        || cluster.is_parked(&address)
        || inner.sockets.has_open(&address)
        || inner
            .restoring
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&address)
    {
        return;
    }
    if record_absent(cluster, &address).await != Some(true) {
        return;
    }
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.reclaim_local(floor))
            });
    let outcome = match tokio::time::timeout(RECLAIM_WAIT, job).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) | Err(_) => Reclaimed::Kept("failed"),
    };
    match outcome {
        Reclaimed::Removed(bytes) => {
            crate::metrics::local_reclaimed(bytes);
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), bytes, "reclaimed a removed actor's local files");
        }
        Reclaimed::Kept(why) => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), why, "reclaim: local files kept");
        }
    }
    if outcome != Reclaimed::Kept("active") {
        inner.mailboxes.hibernate(&address);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmkeep_storage::files::{ActorFiles, sidecar};

    /// A database of actor `c/a` with one row, closed (no WAL), its
    /// sidecar at `generation` with its checksum (or `checksum`).
    fn replicated(dir: &tempfile::TempDir, generation: u64, checksum: Option<u64>) -> ActorFiles {
        let storage = wasmkeep_storage::Storage::new(
            wasmkeep_storage::StorageConfig::new(dir.path()),
            wasmkeep_storage::StateDir {
                dir: "actors/t".into(),
                scratch: ".deleting".into(),
                tenant: "t".into(),
            },
        );
        let path = {
            let mut db = storage.open("c", "a").unwrap();
            db.exec("CREATE TABLE t (x)", &[]).unwrap();
            db.exec("INSERT INTO t VALUES ('kept')", &[]).unwrap();
            db.path().to_owned()
        };
        let files = ActorFiles::new(&path);
        assert!(!files.with("-wal").exists(), "checkpointed at close");
        let sum = wasmkeep_storage::wal::WalCapture::start(&path, 4096)
            .unwrap()
            .checksum()
            .value();
        sidecar::write(
            &files,
            sidecar::Sidecar {
                generation,
                txid: 7,
                checksum: checksum.unwrap_or(sum),
            },
            false,
        )
        .unwrap();
        files
    }

    /// Whether any file is left in the database's folder.
    fn any_file(files: &ActorFiles) -> bool {
        let dir = files.db().parent().unwrap();
        std::fs::read_dir(dir).unwrap().next().is_some()
    }

    #[test]
    fn an_exact_copy_at_or_below_the_floor_is_removed_whole() {
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        assert!(matches!(
            remove_set(files.db(), 2),
            Ok(Reclaimed::Removed(n)) if n > 0
        ));
        assert!(!any_file(&files), "files left");
    }

    #[test]
    fn a_copy_with_writes_the_bucket_never_had_is_kept() {
        // A WAL left beside it: commits after its sidecar's position.
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        std::fs::write(files.with("-wal"), b"not uploaded").unwrap();
        assert_eq!(remove_set(files.db(), 5), Ok(Reclaimed::Kept("changed")));
        assert!(files.db().exists() && files.with("-wal").exists());
        // Changed since its sidecar was written: another checksum.
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, Some(1));
        assert_eq!(remove_set(files.db(), 5), Ok(Reclaimed::Kept("changed")));
        assert!(files.db().exists());
    }

    #[test]
    fn a_copy_without_a_sidecar_above_the_floor_or_beside_a_copy_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        std::fs::remove_file(files.with(".replica")).unwrap();
        assert_eq!(remove_set(files.db(), 5), Ok(Reclaimed::Kept("sidecar")));
        assert!(files.db().exists());

        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 6, None);
        assert_eq!(remove_set(files.db(), 5), Ok(Reclaimed::Kept("sidecar")));
        assert!(files.db().exists());

        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        std::fs::write(files.with(".replaced"), b"an older copy").unwrap();
        assert_eq!(remove_set(files.db(), 5), Ok(Reclaimed::Kept("copies")));
        assert!(files.db().exists() && files.with(".replaced").exists());
    }
}
