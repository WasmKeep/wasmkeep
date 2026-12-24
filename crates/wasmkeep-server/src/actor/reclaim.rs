//! The reclaim of a removed actor's local files on every node ([ADR 0054],
//! amendment 25, #719).
//!
//! A removal runs on one node, which removes its own files of the actor;
//! every other node that held the actor before keeps its copy, and an
//! empty history would only set that copy aside if the node ever woke the
//! actor again. Short-lived actors are never woken again: their copies
//! stayed for good. So each node sweeps its own app folder.
//!
//! **This bucket root only.** A sidecar records a position, not the bucket
//! it is a position of, and the app folder is the same whatever bucket or
//! prefix the node is given. So the folder keeps a marker, [`MARKER`]: the
//! root this node sweeps for (its place, [`place_of`], and the root's id,
//! [`ROOT_ID`]), a time, and the highest generation floor it read there. A
//! copy is reclaimed only if its sidecar was written after that time: by
//! this node, replicating to this root. A node given another root, or a
//! root whose generation floor went down (a bucket rolled back outside
//! `backup restore`), writes the marker again, dated after every file in
//! the folder, so no copy written before is ever reclaimed. A marker never
//! outlives a stay elsewhere: one of another place is removed at the
//! node's start and at every pass, and one is removed at every pass that
//! finds the app below the upgrade floor of 0.15 ([`forget_marker`]), all
//! with no request.
//!
//! **The pass** ([`reclaim_loop`]), every expiry period (or
//! `ended_record_age`, if shorter, as in tests), on every node, while its
//! node lease is valid and the app is neither deleted nor restoring and
//! still at this runtime's epoch, once the app is at the removal's floors
//! ([`Cluster::reclaim_floor`]: its upgrade floor at 0.15 and a generation
//! floor above 0). It walks a listing of the app folder taken once a cycle
//! and sorted, at most [`FILES_PER_PASS`] databases a pass. A database is
//! a candidate only if its name can be told back (not shortened with a
//! hash), it is unmodified for `ended_record_age` and the skew bound, its
//! sidecar parses at a generation at or below the floor and was written
//! after the marker's time, and no copy a restore set aside is beside it
//! (all from the listing in hand and two `stat`s). A sidecar left without
//! its database (a reclaim cut short) is a candidate too. Then one HEAD of
//! the ownership record: only one absent goes on, to a job, and only while
//! the node has resident room to spare (a job never makes room by evicting
//! an actor). A verdict that keeps a file is remembered by the file's
//! state (sizes and times): one that only the file can change (changed
//! since its sidecar) until it changes; one the bucket can change (a
//! record, a history) for [`RECHECK_PASSES`] passes.
//!
//! **The job** ([`ActorState::reclaim_local`]), in the actor's mailbox, so
//! no acquisition, restore or delete on this node runs beside it; it
//! acquires nothing. Kept if the actor is resident, held, parked, has a
//! socket, or its database is open. Otherwise the record is read again
//! (still absent), the history listed (empty), the node lease and the
//! app's markers checked again, and the file checked to be the exact copy
//! its sidecar records (no WAL pending, the checksum:
//! `wasmkeep_storage::local_is_at`), with no copy set aside: then the set
//! goes, the sidecar last ([`wasmkeep_storage::ActorFiles::reclaim`]).
//!
//! Why that is safe: the copy holds what this node's replication last
//! recorded for that position, which the bucket's history (or, for a
//! `peer-held` class, a witness the record names) held. A record absent
//! with an empty history means nothing holds the actor here or anywhere:
//! no head for the copy to be, no tail on a witness. A later incarnation
//! is seeded above the floor, and a restore over an empty history would
//! set the copy aside, never adopt it. The floor itself only keeps copies
//! newer than the bucket (a root behind them); the marker binds copies to
//! this root. A file without a sidecar, one changed since it (writes never
//! recorded), and copies set aside may be data found nowhere else: kept,
//! as a restore keeps them.
//!
//! [ADR 0054]: ../../../../docs/adr/0054-ownership-records-that-are-removed.md

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::*;
use wasmkeep_storage::files::{ActorFiles, SIDECAR, WAL, sidecar};

/// Databases (or lone sidecars) a pass examines, at most.
pub(crate) const FILES_PER_PASS: usize = 1_000;

/// Jobs at once.
const PARALLEL: usize = 4;

/// How long a pass waits for one job.
const RECLAIM_WAIT: Duration = Duration::from_secs(60);

/// Passes a verdict the bucket can change (a record there, a history not
/// empty) keeps a file from being examined again.
pub(crate) const RECHECK_PASSES: u32 = 6;

/// Resident slots a job leaves free: below that, no job this pass.
const ROOM_KEPT: usize = 2;

/// The marker of the root this node reclaims for, in the folder of the
/// app's databases.
pub(crate) const MARKER: &str = ".reclaim";

/// What a reclaim job did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Reclaimed {
    /// Every file of the set removed: the bytes they held.
    Removed(u64),
    /// Not removed (why).
    Kept(&'static str),
}

/// What a job needs to know of the pass that started it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bounds {
    /// The generation floor the pass read.
    pub(super) floor: u64,
    /// The marker's time (ms since the epoch): sidecars written after it
    /// only.
    pub(super) since_ms: u64,
}

impl ActorState {
    /// The reclaim job: the actor's local files removed if it is not in
    /// use here and the bucket has neither its record nor its history, and
    /// they are an exact copy within `bounds`, with no copy set aside.
    pub(super) async fn reclaim_local(&mut self, bounds: Bounds, epoch: Arc<str>) -> Reclaimed {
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
        if !cluster.node_lease_valid() || cluster.app_epoch_is(&epoch).await.is_err() {
            return Reclaimed::Kept("app");
        }
        // An accepted job runs to its end even if the pass stops waiting
        // (`Mailboxes::submit_wait`), so the mailbox takes no other job of
        // the actor before this blocking task returns.
        let removed = tokio::task::spawn_blocking(move || remove_set(&path, bounds)).await;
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

/// Removes the set of files of the database at `path` if it is the exact
/// copy its sidecar records (parses, at or below `bounds.floor`, written
/// after `bounds.since_ms`, no WAL pending, its checksum) and no copy was
/// set aside: what it removed. A sidecar left without its database goes
/// alone. Anything else may hold writes never recorded, and is kept, as a
/// restore keeps it.
fn remove_set(path: &Path, bounds: Bounds) -> Result<Reclaimed, String> {
    let files = ActorFiles::new(path);
    let Some(at) = sidecar::read(&files) else {
        return Ok(Reclaimed::Kept("sidecar"));
    };
    if at.generation > bounds.floor || !written_after(&files.with(SIDECAR), bounds.since_ms) {
        return Ok(Reclaimed::Kept("sidecar"));
    }
    if !files.copies().map_err(|e| e.to_string())?.is_empty() {
        return Ok(Reclaimed::Kept("copies"));
    }
    let db_there = std::fs::symlink_metadata(path).is_ok();
    if !db_there {
        if std::fs::symlink_metadata(files.with(WAL)).is_ok() {
            return Ok(Reclaimed::Kept("changed"));
        }
        let bytes = files.reclaim_sidecar().map_err(|e| format!("{e:#}"))?;
        return Ok(Reclaimed::Removed(bytes));
    }
    if wasmkeep_storage::local_is_at(path, at.generation, at.txid).is_none() {
        return Ok(Reclaimed::Kept("changed"));
    }
    let bytes = files.reclaim().map_err(|e| format!("{e:#}"))?;
    Ok(Reclaimed::Removed(bytes))
}

/// Whether `path` was last written after `since_ms` (ms since the epoch).
fn written_after(path: &Path, since_ms: u64) -> bool {
    std::fs::symlink_metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
        .is_some_and(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX) > since_ms)
}

/// Whether `address`'s ownership record is absent from the bucket:
/// `None` without an answer.
async fn record_absent(cluster: &Cluster, address: &ActorAddress) -> Option<bool> {
    use object_store::ObjectStoreExt as _;
    let path = cluster.location(&cluster.owner_key(address));
    match tokio::time::timeout(cluster.lease_attempt, cluster.store.head(&path)).await {
        Ok(Ok(_)) => Some(false),
        Ok(Err(object_store::Error::NotFound { .. })) => Some(true),
        _ => None,
    }
}

/// The marker's content ([`MARKER`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Marker {
    /// When this node started to reclaim for the root (ms since the epoch).
    pub(crate) since_ms: u64,
    /// The highest generation floor read there.
    pub(crate) max_floor: u64,
    /// The root: the store, the prefix, the app.
    pub(crate) root: String,
}

impl Marker {
    fn encode(&self) -> String {
        format!(
            "wasmkeep-reclaim 1\n{}\n{}\n{}\n",
            self.since_ms, self.max_floor, self.root
        )
    }

    fn decode(text: &str) -> Option<Self> {
        let mut lines = text.strip_suffix('\n')?.splitn(4, '\n');
        if lines.next()? != "wasmkeep-reclaim 1" {
            return None;
        }
        Some(Self {
            since_ms: lines.next()?.parse().ok()?,
            max_floor: lines.next()?.parse().ok()?,
            root: lines.next()?.to_owned(),
        })
    }
}

/// The marker's time to reclaim by for `root` at generation floor `floor`,
/// in the folder `dir`: `Some` if the marker names `root` and its floor
/// did not go down (raised to `floor` if below), `None` once it was
/// written again (another root, none, unreadable, or a floor gone down),
/// so nothing written before is reclaimed. `Err`: the marker could not be
/// written.
///
/// `held`: the app's folder in this node's witness store, whose tenures the
/// marker binds to the root as it does the copies ([`removed_ground`]): a
/// new time is after them too.
pub(crate) fn marker_since(
    dir: &Path,
    held: Option<&Path>,
    root: &str,
    floor: u64,
) -> std::io::Result<Option<u64>> {
    // The reclaim's pass and the witness store's sweep both keep it.
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
    let path = dir.join(MARKER);
    let found = std::fs::read_to_string(&path)
        .ok()
        .and_then(|t| Marker::decode(&t));
    let write = |m: &Marker| -> std::io::Result<()> {
        std::fs::create_dir_all(dir)?;
        let tmp = dir.join(format!("{MARKER}.tmp"));
        {
            let mut f = std::fs::File::create(&tmp)?;
            std::io::Write::write_all(&mut f, m.encode().as_bytes())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &path)?;
        std::fs::File::open(dir).and_then(|d| d.sync_all())
    };
    match found {
        Some(m) if m.root == root && floor >= m.max_floor => {
            if floor > m.max_floor {
                write(&Marker {
                    max_floor: floor,
                    ..m.clone()
                })?;
            }
            Ok(Some(m.since_ms))
        }
        other => {
            if let Some(m) = &other {
                tracing::info!(was = %m.root, floor_was = m.max_floor, floor, "reclaim: another bucket root, or its generation floor went down; local copies written before are kept");
            }
            // After every file there now, whatever the clock did: a step
            // back would date a file written before as after.
            let newest = newest_ms(dir).max(held.and_then(newest_ms));
            let since_ms = now_ms().max(newest.unwrap_or(0)) + 1;
            write(&Marker {
                since_ms,
                max_floor: floor,
                root: root.to_owned(),
            })?;
            Ok(None)
        }
    }
}

/// Removes the marker in `dir` unless it names a root at `place` (`None`:
/// in any case), so that a marker of a root this node left never stays
/// while the node writes sidecars elsewhere: back on that root, those
/// sidecars would be newer than its time. Local only. Removed or kept,
/// whether it was there.
pub(crate) fn forget_marker(dir: &Path, place: Option<&str>) -> std::io::Result<bool> {
    let path = dir.join(MARKER);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => None,
    };
    let same = place.is_some_and(|place| {
        text.as_deref()
            .and_then(Marker::decode)
            .and_then(|m| m.root.rsplit_once(' ').map(|(at, _)| at == place))
            .unwrap_or(false)
    });
    if same {
        return Ok(false);
    }
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    }
    std::fs::File::open(dir).and_then(|d| d.sync_all())?;
    tracing::info!(dir = %dir.display(), "reclaim: the marker of a bucket root this node is not at was removed; local copies written before are kept");
    Ok(true)
}

/// The newest modification time (ms since the epoch) of a file in the
/// class folders under `dir`, if any.
fn newest_ms(dir: &Path) -> Option<u64> {
    let ms = |m: std::fs::Metadata| {
        m.modified()
            .ok()?
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    };
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|class| std::fs::read_dir(class.path()).ok())
        .flatten()
        .filter_map(Result::ok)
        .filter_map(|f| f.metadata().ok().and_then(ms))
        .max()
}

/// One file of the listing: a database, or a sidecar left alone.
#[derive(Debug, Clone)]
struct Entry {
    class: String,
    name: String,
    /// The database's path (absent for a lone sidecar).
    db: PathBuf,
    /// A copy set aside is beside it.
    copies: bool,
}

/// What a file looked like when a verdict kept it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Stamp(Vec<Option<(u64, SystemTime)>>);

impl Stamp {
    fn of(db: &Path) -> Self {
        let files = ActorFiles::new(db);
        Self(
            [db.to_owned(), files.with(WAL), files.with(SIDECAR)]
                .iter()
                .map(|p| {
                    std::fs::symlink_metadata(p)
                        .ok()
                        .and_then(|m| Some((m.len(), m.modified().ok()?)))
                })
                .collect(),
        )
    }
}

/// A verdict that kept a file: valid while the file is as stamped, and
/// for a verdict the bucket can change, until the pass numbered `until`.
#[derive(Debug, Clone)]
struct Kept {
    stamp: Stamp,
    until: Option<u64>,
}

/// What the sweep keeps between passes.
#[derive(Default)]
struct Sweep {
    /// The cycle's listing, sorted, and where the next pass goes on.
    listing: Vec<Entry>,
    at: usize,
    /// Verdicts that kept a file, by database path.
    kept: HashMap<PathBuf, Kept>,
    /// Passes run.
    passes: u64,
}

/// Between two counts of the copies restores set aside.
const COUNT_EVERY: Duration = Duration::from_secs(60 * 60);

/// Counts the copies restores set aside in the app's folder at `dir` (ADR
/// 0054, amendment 33), at the start and then every hour: a listing of the
/// disk, no request. Runs until the service is dropped or stops.
pub(super) async fn count_copies_loop(service: std::sync::Weak<ServiceInner>, dir: PathBuf) {
    loop {
        let counted = {
            let dir = dir.clone();
            tokio::task::spawn_blocking(move || wasmkeep_storage::files::copies_in(&dir)).await
        };
        {
            let Some(inner) = service.upgrade() else {
                return;
            };
            if inner.mailboxes.is_closed() {
                return;
            }
            match counted {
                Ok(Ok(held)) => crate::metrics::local_copies(&inner.app_labels, held),
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "counting the copies restores set aside failed");
                }
                Err(_) => {}
            }
        }
        tokio::time::sleep(COUNT_EVERY).await;
    }
}

/// Every pass period: one pass. Runs until the service is dropped or
/// stops.
pub(super) async fn reclaim_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: Arc<Cluster>,
    storage: Storage,
    epoch: String,
) {
    let every = cluster
        .expiry_every
        .min(cluster.ended_record_age())
        .max(Duration::from_millis(100));
    let epoch: Arc<str> = Arc::from(epoch);
    let mut sweep = Sweep::default();
    let dir = storage.config().data_dir.join(&storage.state().dir);
    let held = crate::cluster::witness::folder_of(
        &storage.config().data_dir,
        &format!(
            "{}/{}",
            cluster.state_root().tenant(),
            cluster.state_root().app()
        ),
    );
    // The root, read once (the process serves one); the first pass at
    // once, so the marker is written (or kept) before this node writes any
    // sidecar under this root, once the app is at the upgrade floor of
    // 0.15.
    let mut root: Option<String> = None;
    let mut first = true;
    loop {
        if !first {
            tokio::time::sleep(every).await;
        }
        first = false;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        // A marker of another place goes first, with no request.
        let place = place_of(&cluster);
        let forgot = {
            let (dir, place) = (dir.clone(), place.clone());
            tokio::task::spawn_blocking(move || forget_marker(&dir, Some(&place))).await
        };
        if !matches!(forgot, Ok(Ok(_))) {
            continue;
        }
        // Below the upgrade floor of 0.15 no removal runs: the marker goes
        // (this node may write sidecars here that a marker of another
        // root would date after its time), and nothing is read nor written
        // in the bucket for the reclaim.
        let (removals, floor) = match cluster.reclaim_floor().await {
            Ok(Some(floors)) => floors,
            Ok(None) => {
                let dir = dir.clone();
                let _ = tokio::task::spawn_blocking(move || forget_marker(&dir, None)).await;
                continue;
            }
            Err(_) => continue,
        };
        // A fenced node, or an app deleted, restoring or of another epoch,
        // reads and writes nothing more (no root id is created).
        if cluster.app_refusal().is_some() || !cluster.node_lease_valid() {
            continue;
        }
        if cluster.app_epoch_is(&epoch).await.is_err() {
            continue;
        }
        let root = match &root {
            Some(root) => root.clone(),
            None => match root_name(&cluster).await {
                Ok(name) => root.insert(name).clone(),
                Err(e) => {
                    tracing::debug!(error = %e, "reclaim: the bucket root's id");
                    continue;
                }
            },
        };
        let since = {
            let (dir, held) = (dir.clone(), held.clone());
            tokio::task::spawn_blocking(move || marker_since(&dir, Some(&held), &root, floor)).await
        };
        let since_ms = match since {
            Ok(Ok(Some(since))) => since,
            Ok(Ok(None)) => continue,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "reclaim: writing the marker of the bucket root failed");
                continue;
            }
            Err(_) => continue,
        };
        if !removals {
            continue;
        }
        let bounds = Bounds { floor, since_ms };
        reclaim_pass(&inner, &cluster, dir.clone(), bounds, &epoch, &mut sweep).await;
    }
}

/// What an absent ownership record must rest on for the witness store's
/// sweep to take its actor for removed (ADR 0046, amendment of 2026-12-23):
/// the reclaim's own guard, since a store on this node's disk outlives its
/// bucket as local copies do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ground {
    /// The app's generation floor, read now.
    pub(crate) floor: u64,
    /// The marker's time: only what this node wrote after it is of this
    /// bucket root.
    pub(crate) since_ms: u64,
}

/// That guard, for the app of `cluster`, the marker in `dir` and the app's
/// tenures in `held`: this node's lease is valid, the app is neither
/// deleted nor restoring nor of another epoch, removals may have run in it,
/// and the root is the one the marker names, its generation floor never
/// gone down. `None`: one of these does not hold, or the marker was just
/// written, so nothing here is known to be of this root. `Err`: no answer.
pub(crate) async fn removed_ground(
    cluster: &Cluster,
    dir: &Path,
    held: &Path,
) -> Result<Option<Ground>, String> {
    let refused = || cluster.app_refusal().is_some() || !cluster.node_lease_valid();
    if refused() || cluster.removal_app_epoch_ok().await.is_err() {
        return Ok(None);
    }
    let Some((removals, floor)) = cluster.reclaim_floor().await? else {
        return Ok(None);
    };
    let root = root_name(cluster).await?;
    let (dir, held) = (dir.to_owned(), held.to_owned());
    let since = tokio::task::spawn_blocking(move || marker_since(&dir, Some(&held), &root, floor))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("the marker of the bucket root: {e}"))?;
    Ok(since
        .filter(|_| removals && !refused())
        .map(|since_ms| Ground { floor, since_ms }))
}

/// The object naming the bucket root, under the app's folder of control
/// objects: written, create-only and with a random id, by a node that
/// finds it absent; reset by an app delete and by a restore's abort or
/// undo. A bucket cloned outside WasmKeep carries the same id: there only
/// a floor gone down tells the marker is another root's.
pub(crate) const ROOT_ID: &str = "reclaim-root";

/// Its body's first line.
const ROOT_ID_HEADER: &str = "wasmkeep-reclaim-root 1";

/// The bucket root this node reclaims for: the store, the prefix, the app,
/// and the root's own id ([`ROOT_ID`], read, or written if absent). `Err`:
/// no answer, or a body this node cannot read.
async fn root_name(cluster: &Cluster) -> Result<String, String> {
    use object_store::{ObjectStoreExt as _, PutMode, PutOptions, PutPayload};
    let root = cluster.state_root();
    let path = object_store::path::Path::from(format!(
        "{}apps/{}/{}/{ROOT_ID}",
        root.prefix(),
        root.tenant(),
        root.app()
    ));
    let read = async || -> Result<Option<String>, String> {
        let got = tokio::time::timeout(cluster.lease_attempt, async {
            match cluster.store.get(&path).await {
                Ok(got) => got.bytes().await.map(|b| Some(b.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
        .map_err(|_| "reading the root's id: no answer".to_owned())?
        .map_err(|e| format!("reading the root's id: {e}"))?;
        let Some(body) = got else {
            return Ok(None);
        };
        let text = String::from_utf8(body).map_err(|_| "the root's id is not text".to_owned())?;
        root_id_of(&text).map(Some)
    };
    let id = match read().await? {
        Some(id) => id,
        None => {
            let id = crate::blobs::random_id().map_err(|e| format!("{e:?}"))?;
            let opts = PutOptions {
                mode: PutMode::Create,
                ..PutOptions::default()
            };
            let body = PutPayload::from(format!("{ROOT_ID_HEADER}\n{id}\n").into_bytes());
            let put = tokio::time::timeout(
                cluster.lease_attempt,
                cluster.store.put_opts(&path, body, opts),
            )
            .await
            .map_err(|_| "writing the root's id: no answer".to_owned())?;
            match put {
                Ok(_) => id,
                // Another node wrote it first: its id.
                Err(object_store::Error::AlreadyExists { .. }) => read()
                    .await?
                    .ok_or_else(|| "the root's id went away".to_owned())?,
                Err(e) => return Err(format!("writing the root's id: {e}")),
            }
        }
    };
    Ok(format!("{} {id}", place_of(cluster)))
}

/// The id in a body of [`ROOT_ID`]. `Err` for any other form, a later one
/// included: the pass reclaims nothing then.
fn root_id_of(text: &str) -> Result<String, String> {
    match text.split_once('\n') {
        Some((ROOT_ID_HEADER, rest)) => match rest.strip_suffix('\n') {
            Some(id) if !id.is_empty() && !id.contains('\n') => Ok(id.to_owned()),
            _ => Err("the root's id cannot be read".into()),
        },
        _ => Err("the root's id cannot be read".into()),
    }
}

/// Where this node is configured to replicate the app: the store, the
/// prefix, the app. A root's name is this, a space, and its id; this part
/// is known without a request.
pub(crate) fn place_of(cluster: &Cluster) -> String {
    let root = cluster.state_root();
    format!(
        "{} {}{}/{}",
        cluster.store,
        root.prefix(),
        root.tenant(),
        root.app()
    )
}

/// One pass: at most [`FILES_PER_PASS`] entries of the listing from where
/// the last pass stopped, a new listing once it is walked.
async fn reclaim_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    dir: PathBuf,
    bounds: Bounds,
    epoch: &Arc<str>,
    sweep: &mut Sweep,
) {
    sweep.passes += 1;
    if sweep.at >= sweep.listing.len() {
        let Ok(listing) = tokio::task::spawn_blocking(move || listing(&dir)).await else {
            return;
        };
        // Verdicts of files gone since are forgotten.
        let present: std::collections::HashSet<&PathBuf> = listing.iter().map(|e| &e.db).collect();
        sweep.kept.retain(|path, _| present.contains(path));
        sweep.listing = listing;
        sweep.at = 0;
    }
    let end = (sweep.at + FILES_PER_PASS).min(sweep.listing.len());
    let slice = sweep.listing[sweep.at..end].to_vec();
    sweep.at = end;
    let skew = Duration::from_millis(cluster.lease_config.max_skew_ms());
    let unmodified_for = cluster.ended_record_age().saturating_add(skew);
    let kept = sweep.kept.clone();
    let passes = sweep.passes;
    let Ok(found) = tokio::task::spawn_blocking(move || {
        candidates(slice, &kept, passes, bounds, unmodified_for)
    })
    .await
    else {
        return;
    };
    for batch in found.chunks(PARALLEL) {
        let verdicts = futures_util::future::join_all(
            batch
                .iter()
                .map(|c| examine(inner, cluster, c, bounds, epoch)),
        )
        .await;
        for (c, verdict) in batch.iter().zip(verdicts) {
            let until = match verdict {
                // Only the file can change these.
                Some("changed" | "sidecar" | "copies") => None,
                // The bucket can.
                Some("record" | "history") => Some(passes + u64::from(RECHECK_PASSES)),
                _ => continue,
            };
            let db = c.db.clone();
            let stamp = tokio::task::spawn_blocking(move || Stamp::of(&db)).await;
            if let Ok(stamp) = stamp {
                sweep.kept.insert(c.db.clone(), Kept { stamp, until });
            }
        }
    }
}

/// The app folder's databases and lone sidecars under `dir`
/// (`<class>/<name>.db`), sorted, each with whether a copy set aside is
/// beside it: one listing of each class's folder.
fn listing(dir: &Path) -> Vec<Entry> {
    let read = |d: &Path| -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(d)
            .map(|r| {
                r.filter_map(Result::ok)
                    .filter_map(|e| e.file_name().into_string().ok())
                    .collect()
            })
            .unwrap_or_default();
        names.sort_unstable();
        names
    };
    let mut out = Vec::new();
    for class_name in read(dir) {
        let class_dir = dir.join(&class_name);
        if !class_dir.is_dir() {
            continue;
        }
        let Some(class) = wasmkeep_storage::decode_segment(&class_name) else {
            continue;
        };
        let names = read(&class_dir);
        let has = |n: &str| names.binary_search_by(|x| x.as_str().cmp(n)).is_ok();
        // Names starting with `prefix`: contiguous in the sorted list.
        let any_with = |prefix: &str| {
            let i = names.partition_point(|x| x.as_str() < prefix);
            names.get(i).is_some_and(|x| x.starts_with(prefix))
        };
        for n in &names {
            let db_name = if let Some(stem) = n.strip_suffix(".db") {
                Some((stem, n.clone()))
            } else if let Some(db) = n.strip_suffix(&format!(".db{SIDECAR}")) {
                // A sidecar alone: its database is gone.
                let db_name = format!("{db}.db");
                (!has(&db_name)).then_some((db, db_name))
            } else {
                None
            };
            let Some((stem, db_name)) = db_name else {
                continue;
            };
            let Some(name) = wasmkeep_storage::decode_segment(stem) else {
                continue;
            };
            out.push(Entry {
                class: class.clone(),
                name,
                db: class_dir.join(&db_name),
                copies: any_with(&format!("{db_name}.replaced")),
            });
        }
    }
    out
}

/// The entries of `slice` worth a HEAD: no copy set aside, no verdict
/// still standing, unmodified for `unmodified_for`, a sidecar at or below
/// the floor written after the marker's time.
fn candidates(
    slice: Vec<Entry>,
    kept: &HashMap<PathBuf, Kept>,
    pass: u64,
    bounds: Bounds,
    unmodified_for: Duration,
) -> Vec<Entry> {
    let now = SystemTime::now();
    slice
        .into_iter()
        .filter(|e| {
            if e.copies {
                return false;
            }
            if let Some(k) = kept.get(&e.db)
                && k.until.is_none_or(|until| pass < until)
                && k.stamp == Stamp::of(&e.db)
            {
                return false;
            }
            let files = ActorFiles::new(&e.db);
            // The database, or the sidecar of one that is gone.
            let newest = [e.db.clone(), files.with(SIDECAR)]
                .iter()
                .filter_map(|p| std::fs::symlink_metadata(p).ok()?.modified().ok())
                .max();
            let old_enough = newest
                .and_then(|at| now.duration_since(at).ok())
                .is_some_and(|age| age >= unmodified_for);
            old_enough
                && sidecar::read(&files).is_some_and(|at| at.generation <= bounds.floor)
                && written_after(&files.with(SIDECAR), bounds.since_ms)
        })
        .collect()
}

/// One candidate: a HEAD of its record, and the job if it is absent. The
/// verdict if one kept it.
async fn examine(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    c: &Entry,
    bounds: Bounds,
    epoch: &Arc<str>,
) -> Option<&'static str> {
    if !read(&inner.classes).contains_key(&c.class) {
        return None;
    }
    let address = ActorAddress::new(&inner.tenant, &c.class, &c.name).ok()?;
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
        return None;
    }
    match record_absent(cluster, &address).await {
        Some(true) => {}
        Some(false) => return Some("record"),
        None => return None,
    }
    // A job never makes room by evicting a resident actor.
    let share = inner.mailboxes.resident_share();
    if share.residents + ROOM_KEPT > share.cap || share.process + ROOM_KEPT > share.limit {
        return None;
    }
    let epoch = Arc::clone(epoch);
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.reclaim_local(bounds, epoch))
            });
    let outcome = match tokio::time::timeout(RECLAIM_WAIT, job).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) | Err(_) => Reclaimed::Kept("failed"),
    };
    // A request that woke the actor meanwhile keeps it awake.
    if outcome != Reclaimed::Kept("active") && inner.mailboxes.waiting(&address) == 0 {
        inner.mailboxes.hibernate(&address);
    }
    match outcome {
        Reclaimed::Removed(bytes) => {
            crate::metrics::local_reclaimed(bytes);
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), bytes, "reclaimed a removed actor's local files");
            None
        }
        Reclaimed::Kept(why) => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), why, "reclaim: local files kept");
            Some(why)
        }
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
                in_bucket: true,
            },
            false,
        )
        .unwrap();
        files
    }

    /// Bounds at generation floor `floor`, the marker older than any file.
    fn at(floor: u64) -> Bounds {
        Bounds { floor, since_ms: 0 }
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
            remove_set(files.db(), at(2)),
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
        assert_eq!(
            remove_set(files.db(), at(5)),
            Ok(Reclaimed::Kept("changed"))
        );
        assert!(files.db().exists() && files.with("-wal").exists());
        // Changed since its sidecar was written: another checksum.
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, Some(1));
        assert_eq!(
            remove_set(files.db(), at(5)),
            Ok(Reclaimed::Kept("changed"))
        );
        assert!(files.db().exists());
    }

    #[test]
    fn a_copy_without_a_sidecar_above_the_floor_or_beside_a_copy_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        std::fs::remove_file(files.with(".replica")).unwrap();
        assert_eq!(
            remove_set(files.db(), at(5)),
            Ok(Reclaimed::Kept("sidecar"))
        );
        assert!(files.db().exists());

        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 6, None);
        assert_eq!(
            remove_set(files.db(), at(5)),
            Ok(Reclaimed::Kept("sidecar"))
        );
        assert!(files.db().exists());

        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        std::fs::write(files.with(".replaced"), b"an older copy").unwrap();
        assert_eq!(remove_set(files.db(), at(5)), Ok(Reclaimed::Kept("copies")));
        assert!(files.db().exists() && files.with(".replaced").exists());
    }

    #[test]
    fn a_copy_whose_sidecar_was_written_before_the_marker_is_kept() {
        // Written before this node reclaimed for this root: possibly a
        // position of another root.
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        let later = Bounds {
            floor: 5,
            since_ms: now_ms() + 60_000,
        };
        assert_eq!(
            remove_set(files.db(), later),
            Ok(Reclaimed::Kept("sidecar"))
        );
        assert!(files.db().exists());
    }

    #[test]
    fn a_sidecar_left_alone_by_a_reclaim_cut_short_goes() {
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        std::fs::remove_file(files.db()).unwrap();
        assert!(matches!(remove_set(files.db(), at(5)), Ok(Reclaimed::Removed(n)) if n > 0));
        assert!(!any_file(&files), "files left");
    }

    #[test]
    fn a_marker_written_again_dates_after_every_file_and_goes_off_its_place() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        // A file dated an hour ahead (a clock stepped back since).
        std::fs::create_dir_all(d.join("c")).unwrap();
        let ahead = std::time::SystemTime::now() + Duration::from_secs(3_600);
        std::fs::File::create(d.join("c/a.db.replica"))
            .unwrap()
            .set_modified(ahead)
            .unwrap();
        assert_eq!(marker_since(d, None, "s p/a id1", 4).unwrap(), None);
        let since = marker_since(d, None, "s p/a id1", 4).unwrap().unwrap();
        let ahead_ms = u64::try_from(
            ahead
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        assert!(since > ahead_ms, "{since} <= {ahead_ms}");
        // Kept at its place, removed at another, or with none.
        assert!(!forget_marker(d, Some("s p/a")).unwrap());
        assert!(d.join(MARKER).exists());
        assert!(forget_marker(d, Some("s q/a")).unwrap());
        assert!(!d.join(MARKER).exists());
        assert_eq!(marker_since(d, None, "s p/a id1", 4).unwrap(), None);
        assert!(forget_marker(d, None).unwrap());
        assert!(!forget_marker(d, None).unwrap());
    }

    #[test]
    fn the_marker_binds_reclaims_to_one_root_and_a_floor_that_never_went_down() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        // None at first: written now, nothing older reclaimed.
        assert_eq!(marker_since(d, None, "s p/a", 4).unwrap(), None);
        let since = marker_since(d, None, "s p/a", 4).unwrap().unwrap();
        // The floor rises: the same time.
        assert_eq!(marker_since(d, None, "s p/a", 9).unwrap(), Some(since));
        // Another root: written again.
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(marker_since(d, None, "s q/a", 9).unwrap(), None);
        let other = marker_since(d, None, "s q/a", 9).unwrap().unwrap();
        assert!(other > since);
        // Its floor goes down (a bucket rolled back): written again.
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(marker_since(d, None, "s q/a", 3).unwrap(), None);
        assert!(marker_since(d, None, "s q/a", 3).unwrap().unwrap() > other);
    }

    /// ADR 0043, section 2: a marker this node cannot read (a later form,
    /// left by a newer binary) is written again, so nothing written
    /// before it is reclaimed.
    #[test]
    fn a_reclaim_marker_of_a_later_form_is_written_again() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::write(d.join(MARKER), "wasmkeep-reclaim 2\n1\n4\ns p/a\n").unwrap();
        assert_eq!(marker_since(d, None, "s p/a", 4).unwrap(), None);
        let text = std::fs::read_to_string(d.join(MARKER)).unwrap();
        assert!(text.starts_with("wasmkeep-reclaim 1\n"), "{text}");
        assert!(marker_since(d, None, "s p/a", 4).unwrap().unwrap() > 1);
    }

    /// ADR 0043, section 2: a root id of any other form, a later one
    /// included, is refused: the pass reclaims nothing.
    #[test]
    fn a_reclaim_root_of_a_later_form_is_refused() {
        assert_eq!(
            root_id_of("wasmkeep-reclaim-root 1\nabc\n"),
            Ok("abc".to_owned())
        );
        assert!(root_id_of("wasmkeep-reclaim-root 2\nabc\n").is_err());
        assert!(root_id_of("wasmkeep-reclaim-root 1\nabc\nmore\n").is_err());
        assert!(root_id_of("wasmkeep-reclaim-root 1\n\n").is_err());
        assert!(root_id_of("").is_err());
    }

    #[test]
    fn the_listing_tells_copies_and_lone_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let c = dir.path().join("c");
        std::fs::create_dir_all(&c).unwrap();
        for f in [
            "a.db",
            "a.db.replica",
            "b.db",
            "b.db.replaced.2",
            "c.db.replica",
            "d.db-wal",
        ] {
            std::fs::write(c.join(f), b"").unwrap();
        }
        std::fs::write(dir.path().join(MARKER), b"").unwrap();
        let got: Vec<_> = listing(dir.path())
            .into_iter()
            .map(|e| (e.class, e.name, e.copies))
            .collect();
        assert_eq!(
            got,
            [
                ("c".to_owned(), "a".to_owned(), false),
                ("c".to_owned(), "b".to_owned(), true),
                ("c".to_owned(), "c".to_owned(), false),
            ]
        );
    }
}
