//! Each node sweeps its own copies of actors that ended or went idle.
//! See [ADR 0054], amendments 25 and 36.
//!
//! **What the bucket holds.** A copy of an actor that still exists goes only
//! if it is what the bucket says the actor is now: its ownership record
//! names the copy's exact position with the copy's checksum, and the listed
//! history makes a whole plan that ends there, with nothing left out (ADR
//! 0035, ADR 0068). The record's checksum is what compares the content
//! (amendment 33); no object of the history is read for it. A bucket put back to an earlier point
//! counts its generations over the same numbers, but not over the same
//! checksums. A write only a witness held, or one that was given up, is not
//! what the record names. A copy of an actor that was written elsewhere
//! since is older than the record: nothing here proves that the later
//! history was built on it once its links are collected, so it stays.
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
//! node's start and at every pass ([`forget_marker`]).
//!
//! Every expiry period the pass examines up to FILES_PER_PASS entries.
//! It remembers a refusal that only the file can change until the file
//! changes, one that the bucket can change for an hour, and one of an actor
//! that exists for a day, or until the walk comes round again. Each job runs in the actor's mailbox and acquires
//! nothing. An absent record still needs an empty history and a positive
//! generation floor covering the copy (amendment 25). A live record must
//! name neither a witness nor a tail (ADR 0046). In either case the exact
//! local copy goes first and its sidecar last.
//!
//! **Used** is the newest time of the database, its WAL and its sidecar. A
//! wake that wrote nothing moves none of them, so the end of every use
//! moves the database's ([`ActorFiles::used`]). It decides only when a copy
//! goes, never whether it may.
//!
//! [ADR 0054]: ../../../../docs/adr/0054-ownership-records-that-are-removed.md

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::*;
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{Listing, Plan, SegmentId, segment_key, snapshot_key};
use wasmkeep_storage::files::{ActorFiles, SIDECAR, WAL, sidecar};

/// Databases (or lone sidecars) a pass examines, at most.
pub(crate) const FILES_PER_PASS: usize = 1_000;

/// Jobs at once.
const PARALLEL: usize = 4;

/// Objects of one actor whose first bytes are read at once.
const PEEKS: usize = 8;

/// How long a pass waits for one job.
const RECLAIM_WAIT: Duration = Duration::from_secs(60);

/// Passes a verdict the bucket can change (a record there, a history not
/// empty) keeps a file from being examined again.
pub(crate) const RECHECK_PASSES: u32 = 6;

/// The same for the copy of an actor that exists: a day. It stays what it is
/// until somebody uses the actor.
const LIVE_RECHECK_PASSES: u32 = 144;

/// Resident slots a job leaves free: below that, no job this pass.
const ROOM_KEPT: usize = 2;

/// The marker of the root this node reclaims for, in the folder of the
/// app's databases.
pub(crate) const MARKER: &str = ".reclaim";

/// What a reclaim job did.
#[derive(Debug, PartialEq, Eq)]
enum Reclaimed {
    /// Every file of the set removed: the bytes they held.
    Removed(u64, &'static str),
    /// Not removed (why).
    Kept(&'static str),
}

/// What a job needs to know of the pass that started it.
#[derive(Debug, Clone, Copy)]
struct Bounds {
    /// The generation floor the pass read.
    floor: u64,
    /// The marker's time (ms since the epoch): sidecars written after it
    /// only.
    since_ms: u64,
}

/// What this pass can take. The times are inclusive cutoffs, already
/// reduced by the clock skew. An unrepresentable cutoff takes nothing.
#[derive(Clone)]
struct Pass {
    bounds: Bounds,
    root: Arc<str>,
    removed: Option<SystemTime>,
    unused: Option<SystemTime>,
    low: bool,
}

impl Pass {
    /// The cutoff of an actor whose record is gone, if the copy is old enough
    /// and the app's generation floor covers it.
    fn takes_removed(&self, at: sidecar::Sidecar, stamp: Stamp) -> Option<SystemTime> {
        self.removed
            .filter(|t| at.generation <= self.bounds.floor && stamp.old(*t))
    }
}

impl ActorState {
    async fn reclaim_local(&mut self, pass: Pass, at: sidecar::Sidecar, stamp: Stamp) -> Reclaimed {
        let Some(cluster) = self.cluster.clone() else {
            return Reclaimed::Kept("not in a cluster");
        };
        let Some(inner) = self.service.get().and_then(std::sync::Weak::upgrade) else {
            return Reclaimed::Kept("stopped");
        };
        let address = self.address.clone();
        let storage = self.storage.clone();
        let path = storage.db_path(address.class(), address.name());
        let Some(lease) = cluster.lease_epoch_if_valid() else {
            return Reclaimed::Kept("app");
        };
        let idle = {
            let (cluster, path) = (cluster.clone(), path.clone());
            let (inner, address) = (inner.clone(), address.clone());
            move || {
                cluster.lease_epoch_if_valid() == Some(lease)
                    && cluster.app_refusal().is_none()
                    && !inner.mailboxes.is_closed()
                    && inner.mailboxes.waiting(&address) == 0
                    && !cluster.local_copy_in_use(&address)
                    && !inner.rebalance.closing(&address)
                    && !inner
                        .restoring
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .contains_key(&address)
                    && inner.sockets.reserved_by(&address) == 0
                    && !storage.is_open(&path)
            }
        };
        if self.held.is_some() || self.live.is_some() || self.db.is_some() || !idle() {
            return Reclaimed::Kept("active");
        }

        let owner = || {
            tokio::time::timeout(
                cluster.lease_attempt,
                cluster.owner_record_listed(&self.address),
            )
        };
        let Ok(Ok(before)) = owner().await else {
            return Reclaimed::Kept("failed");
        };
        // As before an acquisition: a node that took no actor since its start
        // does not know yet whether the app is encrypted.
        if before.is_some() && cluster.sealing().gate(lease).await.is_err() {
            return Reclaimed::Kept("failed");
        }
        let sealing = cluster.sealing().current();
        let (reason, cutoff) = match &before {
            None => {
                // ADR 0054, amendment 25. Only removal raises the floor
                // before deleting the record. A live actor can be the
                // first one in the app, with the floor still zero.
                let Some(cutoff) = pass.takes_removed(at, stamp) else {
                    return Reclaimed::Kept("record");
                };
                match removal::history_keys(&cluster, &self.address).await {
                    Ok(keys) if keys.is_empty() => {}
                    Ok(_) => return Reclaimed::Kept("history"),
                    Err(_) => return Reclaimed::Kept("failed"),
                }
                ("removed", cutoff)
            }
            Some((_, Some(record))) => {
                // Too young for an actor that lives: it may be one that ended,
                // whose record is about to go.
                let Some(cutoff) = pass.unused else {
                    return Reclaimed::Kept("record");
                };
                let Some(floor) = Requirement::of_record(record).filter(|_| !record.carries())
                else {
                    return Reclaimed::Kept("live record");
                };
                if !names(&floor, at) {
                    return Reclaimed::Kept("live record");
                }
                match bucket_has(&cluster, &self.address, at, &floor).await {
                    Some(true) => {}
                    Some(false) => return Reclaimed::Kept("live history"),
                    None => return Reclaimed::Kept("failed"),
                }
                ("unused", cutoff)
            }
            _ => return Reclaimed::Kept("record"),
        };
        // Bracket the listing with the same record (including its
        // version). A release, acquisition or a new tail means try later.
        if cluster.app_epoch_is(&self.epoch).await.is_err()
            || !matches!(read_root(&cluster).await, Ok(Some(id)) if format!("{} {id}", place_of(&cluster)) == *pass.root)
            || !matches!(owner().await, Ok(Ok(after)) if after == before)
            || !idle()
        {
            return Reclaimed::Kept("app");
        }
        let scanned = self.storage.clone();
        // An accepted job stays in the mailbox through the blocking
        // delete, even if the pass stops waiting.
        let removed = tokio::task::spawn_blocking(move || {
            // Held until the files are gone. While the start's scan for alarms has the
            // database open, it stays until a later pass.
            let mut alone = None;
            let still_idle = || {
                alone = scanned.alone(&path);
                if alone.is_none() {
                    return false;
                }
                if !stamp.old(cutoff) || Stamp::of(&path) != Some(stamp) {
                    return false;
                }
                if reason == "unused"
                    && (cluster.sealing().blocked()
                        || cluster.sealing().current() != sealing
                        || (pass.low && !disk_low(&inner)))
                {
                    return false;
                }
                let Some(dir) = path.parent().and_then(Path::parent) else {
                    return false;
                };
                std::fs::read_to_string(dir.join(MARKER))
                    .ok()
                    .and_then(|s| Marker::decode(&s))
                    .is_some_and(|m| {
                        m.root == *pass.root
                            && m.since_ms == pass.bounds.since_ms
                            && m.max_floor >= pass.bounds.floor
                    })
                    && idle()
            };
            let removed = remove_checked(&path, pass.bounds, Some(at), reason, still_idle);
            drop(alone);
            removed
        })
        .await;
        match removed {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => {
                tracing::warn!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), error = %e, "reclaiming local files failed");
                Reclaimed::Kept("failed")
            }
            Err(_) => Reclaimed::Kept("failed"),
        }
    }
}

/// Whether the bucket holds all of the copy at `at`, which `floor`, the
/// actor's record, names: listed now, and each object of the plan one
/// that the app takes. `None`: no answer.
async fn bucket_has(
    cluster: &Cluster,
    address: &ActorAddress,
    at: sidecar::Sidecar,
    floor: &Requirement,
) -> Option<bool> {
    let prefix = format!("{}/", cluster.history_key(address));
    let listing = crate::replica::list_listed(&cluster.store, &prefix, Some(cluster.lease_attempt));
    let listed = tokio::time::timeout(cluster.lease_attempt, listing)
        .await
        .ok()?
        .ok()?;
    let Some((plan, listing)) = plan_to(at, floor, listed.iter().map(|(k, _)| k.as_str())) else {
        return Some(false);
    };
    if !cluster.sealing().encrypts()? {
        return Some(true);
    }
    // The first bytes of each say under which key it is sealed. A
    // restore opens no other.
    let keys: std::collections::HashSet<String> = listing
        .segments
        .iter()
        .filter(|s| plan.segments.contains(&s.id))
        .map(segment_key)
        .chain(plan.snapshot.map(snapshot_key))
        .collect();
    let mut places = Vec::new();
    for (key, meta) in &listed {
        if keys.contains(key) {
            places.push(&meta.location);
        }
    }
    if places.len() != plan.segments.len() + usize::from(plan.snapshot.is_some()) {
        return Some(false);
    }
    let all_taken = async {
        for some in places.chunks(PEEKS) {
            let mut looks = Vec::new();
            for at in some {
                looks.push(cluster.sealing().takes(&*cluster.store, at));
            }
            let taken = futures_util::future::try_join_all(looks).await?;
            if taken.contains(&false) {
                return Ok(false);
            }
        }
        Ok::<_, object_store::Error>(true)
    };
    tokio::time::timeout(cluster.lease_attempt, all_taken)
        .await
        .ok()?
        .ok()
}

/// Whether the record behind `floor` names the exact copy at `at`: its
/// position, and its content by the checksum.
fn names(floor: &Requirement, at: sidecar::Sidecar) -> bool {
    floor.head
        == Position::Known {
            generation: at.generation,
            txid: at.txid,
            checksum: at.checksum,
        }
}

/// The plan of a restore from the history listed as `keys`, if it is whole,
/// leaves nothing out and ends at the copy at `at`, which `floor` names.
fn plan_to<'a>(
    at: sidecar::Sidecar,
    floor: &Requirement,
    keys: impl ExactSizeIterator<Item = &'a str>,
) -> Option<(Plan, Listing)> {
    use wasmkeep_cluster::{ancestry, tenure};
    let count = keys.len();
    let mut listing = Listing::from_keys(keys);
    if !names(floor, at)
        || at.txid == 0
        || at.generation == 0
        || listing.snapshots.len() + listing.segments.len() != count
        || ancestry::leave_out(&mut listing, Some(floor)) != 0
    {
        return None;
    }
    let plan = tenure::judge::<()>(&listing, Some(floor), tenure::Asked::default())
        .ok()?
        .plan;
    let copy = SegmentId {
        generation: at.generation,
        txid: at.txid,
    };
    (plan.head() == copy).then_some((plan, listing))
}

#[cfg(test)]
fn remove_set(path: &Path, bounds: Bounds) -> Result<Reclaimed, String> {
    remove_checked(path, bounds, None, "removed", || true)
}

fn remove_checked(
    path: &Path,
    bounds: Bounds,
    expected: Option<sidecar::Sidecar>,
    reason: &'static str,
    ready: impl FnOnce() -> bool,
) -> Result<Reclaimed, String> {
    let files = ActorFiles::new(path);
    let Some(at) = sidecar::read(&files) else {
        return Ok(Reclaimed::Kept("sidecar"));
    };
    if expected.is_some_and(|e| e != at)
        || (reason == "removed" && at.generation > bounds.floor)
        || !written_after(&files.with(SIDECAR), bounds.since_ms)
    {
        return Ok(Reclaimed::Kept("sidecar"));
    }
    let db = match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_file() => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        _ => return Ok(Reclaimed::Kept("failed")),
    };
    if db {
        if wasmkeep_storage::local_is_at(path, at.generation, at.txid)
            .is_none_or(|sum| sum.value() != at.checksum)
        {
            return Ok(Reclaimed::Kept("changed"));
        }
    } else if !matches!(std::fs::symlink_metadata(files.with(WAL)),Err(e) if e.kind()==std::io::ErrorKind::NotFound)
    {
        return Ok(Reclaimed::Kept("changed"));
    }
    if !files.copies().map_err(|e| e.to_string())?.is_empty() {
        return Ok(Reclaimed::Kept("copies"));
    }
    if sidecar::read(&files) != Some(at) || !ready() {
        return Ok(Reclaimed::Kept("busy"));
    }
    let bytes = if db {
        files.reclaim()
    } else {
        files.reclaim_sidecar()
    }
    .map_err(|e| format!("{e:#}"))?;
    Ok(Reclaimed::Removed(bytes, reason))
}

/// Whether `path` was last written after `since_ms` (ms since the epoch).
fn written_after(path: &Path, since_ms: u64) -> bool {
    std::fs::symlink_metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
        .is_some_and(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX) > since_ms)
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
        wasmkeep_storage::private::create_dir_all(dir)?;
        let tmp = dir.join(format!("{MARKER}.tmp"));
        {
            let mut f = wasmkeep_storage::private::create_anew(&tmp)?;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp([Option<(u64, SystemTime)>; 3]);

impl Stamp {
    fn of(db: &Path) -> Option<Self> {
        let files = ActorFiles::new(db);
        let stat = |p: &Path| match std::fs::symlink_metadata(p) {
            Ok(m) if m.is_file() => Some(Some((m.len(), m.modified().ok()?))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(None),
            _ => None,
        };
        Some(Self([
            stat(db)?,
            stat(&files.with(WAL))?,
            stat(&files.with(SIDECAR))?,
        ]))
    }

    fn old(&self, cutoff: SystemTime) -> bool {
        self.0[2].is_some() && self.0.iter().flatten().all(|(_, t)| *t <= cutoff)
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
pub(super) async fn reclaim_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    let every = cluster
        .expiry_every
        .min(cluster.ended_record_age())
        .max(Duration::from_millis(100));
    let mut sweep = Sweep::default();
    loop {
        {
            let Some(inner) = service.upgrade() else {
                return;
            };
            if inner.mailboxes.is_closed() {
                return;
            }
            run_pass(&inner, &cluster, &mut sweep).await;
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(feature = "test-hooks")]
impl ActorService {
    /// Run a fresh pass with the reclaim clock advanced, independently of leases.
    #[doc(hidden)]
    pub async fn reclaim_for_tests(&self, ahead: Duration, low: bool) -> Vec<Option<u64>> {
        let mut sweep = Sweep::default();
        if let (Some(m), Some(c)) = (&self.inner.local_copies, &self.inner.cluster) {
            m.ahead
                .store(ahead.as_secs(), std::sync::atomic::Ordering::Release);
            m.low.store(low, std::sync::atomic::Ordering::Release);
            run_pass(&self.inner, c, &mut sweep).await;
        }
        let waits = |k: &Kept| k.until.map(|until| until - sweep.passes);
        sweep.kept.values().map(waits).collect()
    }
}

fn disk_low(inner: &ServiceInner) -> bool {
    use std::sync::atomic::Ordering::Acquire;
    #[cfg(feature = "test-hooks")]
    if inner
        .local_copies
        .as_ref()
        .is_some_and(|m| m.low.load(Acquire))
    {
        return true;
    }
    inner.disk_low.load(Acquire)
        && now_ms().saturating_sub(inner.disk_sampled_ms.load(Acquire))
            <= disk::DISK_SAMPLE_STALE.as_millis() as u64
}

async fn run_pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, sweep: &mut Sweep) {
    let Some(monitor) = &inner.local_copies else {
        return;
    };
    let storage = &monitor.storage;
    let dir = storage.config().data_dir.join(&storage.state().dir);
    let held = crate::cluster::witness::folder_of(
        &storage.config().data_dir,
        &format!(
            "{}/{}",
            cluster.state_root().tenant(),
            cluster.state_root().app()
        ),
    );
    let place = place_of(cluster);
    let d = dir.clone();
    if !matches!(
        tokio::task::spawn_blocking(move || forget_marker(&d, Some(&place))).await,
        Ok(Ok(_))
    ) {
        return;
    }
    let Ok((removals, floor)) = cluster.reclaim_floor().await else {
        return;
    };
    if cluster.app_refusal().is_some()
        || !cluster.node_lease_valid()
        || cluster.removal_app_epoch_ok().await.is_err()
    {
        return;
    }
    let root = match root_name(cluster).await {
        Ok(root) => root,
        Err(e) => {
            tracing::debug!(error=%e,"reclaim: the bucket root's id");
            return;
        }
    };
    let (d, r) = (dir.clone(), root.clone());
    let since = tokio::task::spawn_blocking(move || marker_since(&d, Some(&held), &r, floor)).await;
    let since_ms = match since {
        Ok(Ok(Some(since))) => since,
        Ok(Err(e)) => {
            tracing::warn!(error=%e,"reclaim: writing the marker of the bucket root failed");
            return;
        }
        _ => return,
    };
    let low = disk_low(inner);
    let now = monitor.now();
    let skew = Duration::from_millis(cluster.lease_config.max_skew_ms());
    let cutoff = |age: Duration| now.checked_sub(age.saturating_add(skew));
    let unused = cluster
        .local_copy_retention
        .and_then(|keep| cutoff(if low { Duration::from_secs(3600) } else { keep }));
    let removed = removals
        .then(|| cutoff(cluster.ended_record_age()))
        .flatten();
    if unused.is_none() && removed.is_none() {
        return;
    }
    let pass = Pass {
        bounds: Bounds { floor, since_ms },
        root: root.into(),
        unused,
        removed,
        low,
    };
    reclaim_pass(inner, cluster, dir, pass, sweep).await;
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
    let (removals, floor) = cluster.reclaim_floor().await?;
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

fn root_path(cluster: &Cluster) -> object_store::path::Path {
    let root = cluster.state_root();
    object_store::path::Path::from(format!(
        "{}apps/{}/{}/{ROOT_ID}",
        root.prefix(),
        root.tenant(),
        root.app()
    ))
}

/// Recheck without ever creating a missing id in a job.
async fn read_root(cluster: &Cluster) -> Result<Option<String>, String> {
    use object_store::ObjectStoreExt as _;
    let path = root_path(cluster);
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
}

/// The bucket root this node reclaims for: the store, the prefix, the app,
/// and the root's own id (read, or written if absent).
async fn root_name(cluster: &Cluster) -> Result<String, String> {
    use object_store::{PutMode, PutOptions, PutPayload};
    let path = root_path(cluster);
    let id = match read_root(cluster).await? {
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
                Err(object_store::Error::AlreadyExists { .. }) => read_root(cluster)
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
    pass: Pass,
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
    let passes = sweep.passes;
    let checks = pass.clone();
    // Move only the verdicts in this slice, not a clone of the whole app.
    let kept: HashMap<_, _> = slice
        .iter()
        .filter_map(|e| sweep.kept.get(&e.db).map(|k| (e.db.clone(), k.clone())))
        .collect();
    let Ok(found) =
        tokio::task::spawn_blocking(move || candidates(slice, &kept, passes, &checks)).await
    else {
        return;
    };
    for batch in found.chunks(PARALLEL) {
        let verdicts =
            futures_util::future::join_all(batch.iter().map(|c| examine(inner, cluster, c, &pass)))
                .await;
        for (c, verdict) in batch.iter().zip(verdicts) {
            let until = match verdict {
                Some("changed" | "sidecar") => None,
                Some("record" | "history" | "failed" | "app") => {
                    Some(passes + u64::from(RECHECK_PASSES))
                }
                Some("live record" | "live history") => {
                    Some(passes + u64::from(LIVE_RECHECK_PASSES))
                }
                _ => continue,
            };
            sweep.kept.insert(
                c.entry.db.clone(),
                Kept {
                    stamp: c.stamp,
                    until,
                },
            );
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

struct Candidate {
    entry: Entry,
    stamp: Stamp,
    at: sidecar::Sidecar,
}

fn candidates(
    slice: Vec<Entry>,
    kept: &HashMap<PathBuf, Kept>,
    number: u64,
    pass: &Pass,
) -> Vec<Candidate> {
    slice
        .into_iter()
        .filter_map(|entry| {
            if entry.copies {
                return None;
            }
            let stamp = Stamp::of(&entry.db)?;
            if kept
                .get(&entry.db)
                .is_some_and(|k| k.until.is_none_or(|until| number < until) && k.stamp == stamp)
            {
                return None;
            }
            let files = ActorFiles::new(&entry.db);
            let at = sidecar::read(&files)?;
            let removed = pass.takes_removed(at, stamp).is_some();
            let unused = pass.unused.is_some_and(|t| stamp.old(t));
            if !(removed || unused) || !written_after(&files.with(SIDECAR), pass.bounds.since_ms) {
                return None;
            }
            Some(Candidate { entry, stamp, at })
        })
        .collect()
}

async fn examine(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    candidate: &Candidate,
    pass: &Pass,
) -> Option<&'static str> {
    let c = &candidate.entry;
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
    let mut pass = pass.clone();
    pass.unused = pass.unused.filter(|t| candidate.stamp.old(*t));
    // A job never makes room by evicting a resident actor.
    let share = inner.mailboxes.resident_share();
    if share.residents + ROOM_KEPT > share.cap || share.process + ROOM_KEPT > share.limit {
        return None;
    }
    let at = candidate.at;
    let stamp = candidate.stamp;
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.reclaim_local(pass, at, stamp))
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
        Reclaimed::Removed(bytes, reason) => {
            crate::metrics::local_reclaimed(bytes, reason);
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), bytes, reason, "reclaimed local files");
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
    fn the_newest_file_counts_and_a_verdict_expires_or_loses_its_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let f = replicated(&dir, 3, None);
        let entries = listing(f.db().parent().unwrap().parent().unwrap());
        let cutoff = SystemTime::now() + Duration::from_secs(10);
        let pass = Pass {
            bounds: at(0),
            root: "r".into(),
            removed: None,
            unused: Some(cutoff),
            low: false,
        };
        let found =
            |kept: &HashMap<PathBuf, Kept>, n| candidates(entries.clone(), kept, n, &pass).len();
        let kept = HashMap::from([(
            f.db().to_owned(),
            Kept {
                stamp: Stamp::of(f.db()).unwrap(),
                until: Some(7),
            },
        )]);
        assert_eq!(found(&kept, 6), 0);
        assert_eq!(found(&kept, 7), 1);
        std::fs::write(f.with(WAL), []).unwrap();
        assert_eq!(found(&kept, 6), 1);
        for path in [f.with(WAL), f.with(SIDECAR), f.db().to_owned()] {
            let file = std::fs::File::open(&path).unwrap();
            file.set_modified(cutoff + Duration::from_secs(1)).unwrap();
            assert_eq!(found(&kept, 7), 0);
            file.set_modified(cutoff).unwrap();
            assert_eq!(found(&kept, 7), 1);
        }
    }

    #[test]
    fn an_exact_copy_at_or_below_the_floor_is_removed_whole() {
        let dir = tempfile::tempdir().unwrap();
        let files = replicated(&dir, 2, None);
        assert!(matches!(
            remove_set(files.db(), at(2)),
            Ok(Reclaimed::Removed(n,"removed")) if n > 0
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
        assert!(
            matches!(remove_set(files.db(), at(5)), Ok(Reclaimed::Removed(n,"removed")) if n > 0)
        );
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

#[cfg(test)]
mod history_tests {
    use super::*;
    use wasmkeep_cluster::recorded_head::{Completeness, Position};
    use wasmkeep_cluster::replication::{Segment, segment_key, snapshot_key};

    fn id(generation: u64, txid: u64) -> SegmentId {
        SegmentId { generation, txid }
    }
    fn wal(id: SegmentId, parent_generation: u64) -> String {
        segment_key(&Segment {
            id,
            parent_generation,
        })
    }

    fn whole(copy: SegmentId, sum: u64, end: SegmentId, stamp: u64, keys: &[String]) -> bool {
        let at = sidecar::Sidecar {
            generation: copy.generation,
            txid: copy.txid,
            checksum: sum,
            in_bucket: true,
        };
        let floor = Requirement {
            head: Position::Known {
                generation: end.generation,
                txid: end.txid,
                checksum: 42,
            },
            set_at: stamp,
            completeness: Completeness::Complete,
            in_bucket: None,
        };
        plan_to(at, &floor, keys.iter().map(String::as_str)).is_some()
    }

    #[test]
    fn only_a_whole_history_that_ends_at_the_copy_lets_it_go() {
        let (a, b, c) = (id(1, 1), id(1, 2), id(2, 3));
        let all = [snapshot_key(a), wal(b, 1), wal(c, 1)];
        assert!(whole(c, 42, c, 2, &all));
        // Collected below a snapshot at the head.
        assert!(whole(c, 42, c, 2, &[snapshot_key(c)]));
        // A hole, a history short of the record, an object nobody knows.
        assert!(!whole(c, 42, c, 2, &[snapshot_key(a), wal(c, 1)]));
        assert!(!whole(c, 42, c, 2, &all[..2]));
        assert!(!whole(c, 42, c, 2, &[]));
        let unknown = [all.as_slice(), &["unknown".to_owned()]].concat();
        assert!(!whole(c, 42, c, 2, &unknown));
        // Written since: the bucket is past the copy and its record.
        let later = [all.as_slice(), &[wal(id(3, 4), 2)]].concat();
        assert!(!whole(c, 42, c, 2, &later));
        assert!(!whole(c, 42, c, 3, &later));
    }

    #[test]
    fn a_copy_the_record_does_not_name_stays() {
        let (a, b, c) = (id(1, 1), id(1, 2), id(2, 3));
        let all = [snapshot_key(a), wal(b, 1), wal(c, 1)];
        // Older, though every link back to it is listed.
        assert!(!whole(b, 42, c, 2, &all));
        // The same position with other content: a bucket put back, its
        // generations counted again.
        assert!(!whole(c, 41, c, 2, &all));
        // A late upload beside the history that was chosen.
        let fork = [
            snapshot_key(a),
            wal(b, 1),
            wal(id(2, 2), 1),
            wal(id(3, 3), 2),
        ];
        assert!(!whole(b, 42, id(3, 3), 3, &fork));
        assert!(!whole(id(3, 3), 42, id(3, 3), 3, &fork));
    }
}
