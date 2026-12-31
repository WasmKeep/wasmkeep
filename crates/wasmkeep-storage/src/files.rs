//! The set of files a node keeps for one actor on local disk.
//!
//! Beside the database `<db>` sit its WAL and shared memory (`-wal`,
//! `-shm`), the replica sidecar recording which bucket position the file
//! is at (`.replica`, written through `.replica.tmp`), the copies restores
//! set aside (`.replaced`, `.replaced-wal`, `.replaced-shm`, then
//! `.replaced.<n>` with its own `-wal` and `-shm`) and a restore's
//! temporary file (`.restore`). [`ActorFiles`] knows them all
//! and is the only place their names are built: a delete removes every
//! one, [`sidecar::write`] writes the sidecar, and [`ActorFiles::make_way`]
//! clears the place of a database a restore is about to put in. The
//! storage tests pin each name by its literal spelling.
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use crate::StorageError;

/// The WAL beside a database.
pub const WAL: &str = "-wal";
/// SQLite's shared memory beside a database.
pub const SHM: &str = "-shm";
/// The replica sidecar: `generation txid checksum`, then flags
/// ([`sidecar`]).
pub const SIDECAR: &str = ".replica";
/// The sidecar's temporary file, renamed over [`SIDECAR`].
pub const SIDECAR_TMP: &str = ".replica.tmp";
/// The copy of a database a restore replaced; later ones have a number
/// after it ([`ActorFiles::copies`]).
pub const REPLACED: &str = ".replaced";
/// The WAL of [`REPLACED`].
pub const REPLACED_WAL: &str = ".replaced-wal";
/// The shared memory of [`REPLACED`].
pub const REPLACED_SHM: &str = ".replaced-shm";
/// A restore's temporary file, renamed over the database once complete.
pub const RESTORE: &str = ".restore";

/// Every file of the set, in the order a delete removes them. Each WAL
/// and shared memory goes before its main file (SQLite would replay a WAL
/// left without its database into a new one), the sidecar before the file
/// it vouches for, and the database last: once it is gone the whole set
/// is. A delete cut short (a crash, an error) leaves the files it had not
/// reached; they stay until the same actor is deleted again on this node.
/// The reclaim of a removed actor's copy goes the other way round, the
/// sidecar last ([`ActorFiles::reclaim`]).
/// No suffix ends in `.db`, so no file of the set is another actor's
/// database.
pub const DELETE_ORDER: [&str; 9] = [
    RESTORE,
    REPLACED_WAL,
    REPLACED_SHM,
    REPLACED,
    SIDECAR_TMP,
    SIDECAR,
    WAL,
    SHM,
    "",
];

/// `path` with `suffix` appended to its last component, without the
/// lossy round trip through `Path::display`.
pub fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut p: OsString = path.as_os_str().to_owned();
    p.push(suffix);
    PathBuf::from(p)
}

/// The suffix of the copy numbered `n` ([`ActorFiles::copies`]).
fn copy_suffix(n: u64) -> String {
    if n == 0 {
        REPLACED.to_owned()
    } else {
        format!("{REPLACED}.{n}")
    }
}

/// The copies restores set aside in an app's folder, and the bytes their
/// files take ([`copies_in`]).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CopiesHeld {
    /// Copies, each a database and its WAL if it had one.
    pub copies: u64,
    /// The bytes of their files.
    pub bytes: u64,
}

/// Counts the copies of every actor under `root` (`<class>/<name>.db…`), by
/// one listing of each class's folder; only a copy's files are looked at.
pub fn copies_in(root: &Path) -> std::io::Result<CopiesHeld> {
    let read = |dir: &Path| match std::fs::read_dir(dir) {
        Ok(entries) => Ok(Some(entries)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    };
    let mut held = CopiesHeld::default();
    for class in read(root)?.into_iter().flatten() {
        let class = class?;
        if !class.file_type()?.is_dir() {
            continue;
        }
        let mut copies = std::collections::HashSet::new();
        for file in read(&class.path())?.into_iter().flatten() {
            let file = file?;
            let name = file.file_name();
            let Some(copy) = name.to_str().and_then(copy_named) else {
                continue;
            };
            // Gone since the listing: an operator, or the actor's delete.
            let Ok(meta) = file.metadata() else {
                continue;
            };
            held.bytes += meta.len();
            if !copies.contains(copy) {
                copies.insert(copy.to_owned());
            }
        }
        held.copies += copies.len() as u64;
    }
    Ok(held)
}

/// The copy that the file `name` is part of, by its database's name; `None`
/// for any other file, a live database whose actor's name looks like a copy's
/// included (its file ends in `.db`).
fn copy_named(name: &str) -> Option<&str> {
    let copy = name
        .strip_suffix(WAL)
        .or_else(|| name.strip_suffix(SHM))
        .unwrap_or(name);
    let (db, number) = copy.rsplit_once(REPLACED)?;
    let numbered = || {
        let digits = number.strip_prefix('.')?;
        (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then_some(())
    };
    (db.ends_with(".db") && (number.is_empty() || numbered().is_some())).then_some(copy)
}

/// What [`ActorFiles::make_way`] did with the database in place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MadeWay {
    /// There was none.
    Nothing,
    /// A copy of the bucket's history the bucket has passed: removed.
    Removed,
    /// Set aside as a copy ([`ActorFiles::set_aside`]).
    SetAside,
}

fn present(path: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Gives the file `from` the second name `to`, which must be free.
fn hard_link(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(feature = "fault-injection")]
    if crate::faults::take("hard_link") {
        return Err(std::io::ErrorKind::Unsupported.into());
    }
    std::fs::hard_link(from, to)
}

/// Whether `path` has more than one name.
#[cfg(unix)]
fn has_two_names(path: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    Ok(std::fs::symlink_metadata(path)?.nlink() > 1)
}
/// Whether `path` has more than one name: not told here, so it may.
#[cfg(not(unix))]
fn has_two_names(_: &Path) -> std::io::Result<bool> {
    Ok(true)
}

/// Whether `a` and `b` are two names of one file.
#[cfg(unix)]
fn same_file(a: &Path, b: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    let (a, b) = (std::fs::symlink_metadata(a)?, std::fs::symlink_metadata(b)?);
    Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
}
/// Whether `a` and `b` are two names of one file: not told here, so no.
#[cfg(not(unix))]
fn same_file(_: &Path, _: &Path) -> std::io::Result<bool> {
    Ok(false)
}

/// Where a test cuts [`ActorFiles::set_aside`] short, after a step.
#[cfg_attr(not(feature = "fault-injection"), allow(clippy::unnecessary_wraps))]
fn step(_name: &str) -> std::io::Result<()> {
    #[cfg(feature = "fault-injection")]
    if crate::faults::take(&format!("set_aside:{_name}")) {
        return Err(std::io::Error::other("injected"));
    }
    Ok(())
}

fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Directories this process made durable up to their data root:
/// [`create_dir_all_synced`] returns at once for these. Nothing else is
/// trusted, whether it existed before the process or not: a directory an
/// earlier process created may never have been synced into its parent. The
/// lock is held for lookups only, never across an fsync.
static KNOWN: std::sync::Mutex<Option<std::collections::HashSet<PathBuf>>> =
    std::sync::Mutex::new(None);

fn known() -> std::sync::MutexGuard<'static, Option<std::collections::HashSet<PathBuf>>> {
    KNOWN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Forgets every directory this process made durable, as a new process
/// would start (tests of what a restart finds).
#[cfg(feature = "fault-injection")]
pub(crate) fn forget_known() {
    *known() = None;
}

/// Fsyncs the directory `dir`.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        crate::faults::pause("dir_sync");
        if crate::faults::take("dir_sync")
            || crate::faults::take(&format!("dir_sync:{}", dir.display()))
        {
            return Err(std::io::Error::other("injected"));
        }
    }
    std::fs::File::open(dir).and_then(|d| d.sync_all())?;
    #[cfg(feature = "fault-injection")]
    crate::faults::note_dir_sync(dir);
    Ok(())
}

/// Fsyncs the directory holding `path`, so a rename or creation of
/// `path` survives a power loss.
pub fn sync_parent(path: &Path) -> std::io::Result<()> {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => sync_dir(p),
        _ => sync_dir(Path::new(".")),
    }
}

/// Creates `dir` and any missing parent below `root` (the data
/// directory), and makes each directory from `dir` up to `root` durable in
/// its parent, so a power loss cannot forget a directory a durable write
/// put a file in. They are this account's alone ([`crate::private`]).
///
/// The first time a process meets a directory, it fsyncs the parent of
/// that directory and of every directory above it up to `root` (`root`
/// included, as the parent of the topmost), whether they existed before or
/// not: a directory left by an earlier process, which crashed before its
/// fsync or met an fsync error, is visible but not known to be durable.
/// Only then is it known, and later calls cost a lookup. A failed fsync
/// leaves it unknown, so the next call syncs again; concurrent callers
/// each sync what is not known yet, and none holds a lock across an fsync,
/// so a slow one holds up only the callers that need those directories.
/// `root` itself is made durable in its own parent by
/// [`crate::prepare_data_root`]. A `dir` outside `root` is synced up to the
/// filesystem's root.
pub fn create_dir_all_synced(dir: &Path, root: &Path) -> Result<(), StorageError> {
    let io = |path: &Path| {
        let path = path.to_owned();
        move |source| StorageError::Io { path, source }
    };
    let is_known = known().get_or_insert_with(Default::default).contains(dir);
    if is_known {
        if dir.is_dir() {
            return Ok(());
        }
        // Removed since (an app's directory deleted): made again below.
        if let Some(k) = known().as_mut() {
            k.remove(dir);
        }
    }
    // The directories to make durable, the deepest first: every one up
    // to the root, or to the first one known.
    let todo: Vec<PathBuf> = {
        let mut guard = known();
        let k = guard.get_or_insert_with(Default::default);
        let mut todo = Vec::new();
        let mut at = Some(dir);
        while let Some(x) = at {
            if x.as_os_str().is_empty() || x == root || k.contains(x) {
                break;
            }
            todo.push(x.to_owned());
            at = x.parent();
        }
        todo
    };
    crate::private::create_dir_all(dir).map_err(io(dir))?;
    for x in &todo {
        let parent = match x.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        sync_dir(parent).map_err(io(parent))?;
    }
    known().get_or_insert_with(Default::default).extend(todo);
    Ok(())
}

/// One actor's local files, named after its database path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorFiles {
    db: PathBuf,
}

impl ActorFiles {
    /// The set around the database at `db`.
    pub fn new(db: impl Into<PathBuf>) -> Self {
        Self { db: db.into() }
    }

    /// The database's path.
    pub fn db(&self) -> &Path {
        &self.db
    }

    /// The file of the set with `suffix` (one of this module's consts).
    pub fn with(&self, suffix: &str) -> PathBuf {
        with_suffix(&self.db, suffix)
    }

    /// The file a restore builds the database in ([`RESTORE`]), renamed
    /// over the database once complete.
    pub fn restore_file(&self) -> PathBuf {
        self.with(RESTORE)
    }

    /// Notes that the database was in use until `at`, by its modification
    /// time. By name, never through a descriptor: closing one would drop the
    /// locks that SQLite holds on the file in this process. A hint, so a
    /// failure is ignored: the copy only goes, and is downloaded again, sooner.
    pub fn used(&self, at: std::time::SystemTime) {
        use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, UTIME_OMIT, utimensat};
        let Ok(at) = at.duration_since(std::time::SystemTime::UNIX_EPOCH) else {
            return;
        };
        let Ok(tv_sec) = at.as_secs().try_into() else {
            return;
        };
        let times = Timestamps {
            last_access: Timespec {
                tv_sec: 0,
                tv_nsec: UTIME_OMIT,
            },
            last_modification: Timespec {
                tv_sec,
                tv_nsec: at.subsec_nanos().into(),
            },
        };
        let _ = utimensat(CWD, &self.db, &times, AtFlags::SYMLINK_NOFOLLOW);
    }

    /// Clears the database's place for a file a restore built, and says
    /// what it did with the database that was there.
    ///
    /// A database that is exactly a copy of a position of the bucket's
    /// history (its sidecar parses, its WAL is known to be empty or absent
    /// and its checksum is the one the sidecar records), a position the
    /// history the restore replayed from holds with that same checksum
    /// (`on_history`, given the sidecar, says so), is removed with its
    /// WAL, shared memory and sidecar: the bucket holds everything it
    /// holds. Any other database (no sidecar, a file changed since its
    /// sidecar was written, a WAL that is not known to be empty, a
    /// position that history does not hold) may hold data found
    /// nowhere else, and is set aside ([`Self::set_aside`]). The database
    /// must not be open. A copy set aside before is kept when the database
    /// is removed, and when there is no database to set aside.
    pub fn make_way(
        &self,
        on_history: impl FnOnce(&sidecar::Sidecar) -> bool,
    ) -> std::io::Result<MadeWay> {
        if !self.db.exists() {
            self.set_aside()?;
            return Ok(MadeWay::Nothing);
        }
        if crate::local::exact_copy(self, on_history).is_some() {
            // The sidecar last: cut short, this leaves the exact copy it
            // vouches for, never a database that nothing tells is a copy,
            // which the next restore would set aside for good.
            for suffix in [WAL, SHM, ""] {
                remove_if_present(&self.with(suffix))?;
            }
            self.sync_own_dir()?;
            step("removed")?;
            remove_if_present(&self.with(SIDECAR))?;
            return Ok(MadeWay::Removed);
        }
        self.set_aside()?;
        Ok(MadeWay::SetAside)
    }

    /// Removes a local copy (ADR 0054, amendment 25), whose
    /// database the caller found to be an exact copy with no copy set
    /// aside beside it: a restore's temporary file, the sidecar's, the
    /// WAL, the shared memory and the database, the directory fsynced,
    /// then the sidecar last, fsynced again. A reclaim cut short leaves
    /// either the database with its sidecar (an exact copy still, which the
    /// next reclaim removes) or the sidecar alone, which vouches for no
    /// database ([`Self::reclaim_sidecar`]); never a database without the
    /// sidecar that tells it is a copy. Absent files are not an error. What
    /// it removed, in bytes.
    pub fn reclaim(&self) -> Result<u64, StorageError> {
        let io = |path: PathBuf| move |source| StorageError::Io { path, source };
        let mut bytes = 0;
        for suffix in [RESTORE, SIDECAR_TMP, WAL, SHM, ""] {
            #[cfg(feature = "fault-injection")]
            if suffix.is_empty() && crate::faults::take("reclaim:companions") {
                return Err(io(self.db.clone())(std::io::Error::other("injected")));
            }
            bytes += self.remove_counted(suffix).map_err(io(self.with(suffix)))?;
        }
        self.sync_own_dir().map_err(io(self.db.clone()))?;
        #[cfg(feature = "fault-injection")]
        if crate::faults::take("reclaim:database") {
            return Err(io(self.db.clone())(std::io::Error::other("injected")));
        }
        Ok(bytes + self.reclaim_sidecar()?)
    }

    /// Removes a sidecar left without its database (a reclaim cut short),
    /// then fsyncs the directory; the database must be absent. Its bytes.
    pub fn reclaim_sidecar(&self) -> Result<u64, StorageError> {
        let io = |path: PathBuf| move |source| StorageError::Io { path, source };
        if std::fs::symlink_metadata(&self.db).is_ok() {
            return Err(StorageError::Io {
                path: self.db.clone(),
                source: std::io::Error::other("the database is there: its sidecar stays"),
            });
        }
        let mut bytes = 0;
        for suffix in [SIDECAR_TMP, SIDECAR] {
            bytes += self.remove_counted(suffix).map_err(io(self.with(suffix)))?;
        }
        self.sync_own_dir().map_err(io(self.db.clone()))?;
        Ok(bytes)
    }

    /// Removes the file of the set with `suffix` if present: its size.
    fn remove_counted(&self, suffix: &str) -> std::io::Result<u64> {
        let path = self.with(suffix);
        let len = match std::fs::symlink_metadata(&path) {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        remove_if_present(&path)?;
        Ok(len)
    }

    /// Fsyncs the directory of the database.
    fn sync_own_dir(&self) -> std::io::Result<()> {
        match self.db.parent() {
            Some(p) if !p.as_os_str().is_empty() => sync_dir(p),
            _ => sync_dir(Path::new(".")),
        }
    }

    /// The copies restores set aside, oldest first: [`REPLACED`] then
    /// `.replaced.<n>` by `n`, each named by its suffix and the number
    /// (0 for [`REPLACED`]). A copy is there if its main file, WAL or
    /// shared memory is. No directory: none.
    pub fn copies(&self) -> std::io::Result<Vec<(u64, String)>> {
        let (Some(dir), Some(name)) = (self.db.parent(), self.db.file_name()) else {
            return Ok(Vec::new());
        };
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        let entries = match std::fs::read_dir(dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let name = name.to_string_lossy();
        let mut found = std::collections::BTreeSet::new();
        for entry in entries {
            let entry = entry?.file_name();
            let Some(rest) = entry.to_str().and_then(|e| e.strip_prefix(&*name)) else {
                continue;
            };
            let rest = rest
                .strip_suffix(WAL)
                .or_else(|| rest.strip_suffix(SHM))
                .unwrap_or(rest);
            if rest == REPLACED {
                found.insert(0);
            } else if let Some(n) = rest
                .strip_prefix(REPLACED)
                .and_then(|r| r.strip_prefix('.'))
                && !n.is_empty()
                && n.bytes().all(|b| b.is_ascii_digit())
                && let Ok(n) = n.parse::<u64>()
                && n > 0
            {
                found.insert(n);
            }
        }
        Ok(found.into_iter().map(|n| (n, copy_suffix(n))).collect())
    }

    /// Moves the database out of the way as a copy instead of deleting it:
    /// it may hold data found nowhere else (from before the node joined a
    /// cluster, or a history the bucket no longer has). The copy is
    /// `.replaced.<n>` (its WAL `.replaced.<n>-wal`), `n` being the time in
    /// milliseconds, or the next number not taken: a copy never replaces
    /// another, and no folder is listed to find its name. Copies stay until
    /// the actor is deleted or an operator removes them. The database's
    /// shared memory and sidecar are removed. Absent files are not an error.
    ///
    /// The steps, each fsynced into the directory before the next:
    /// 1. the sidecar goes: no restore uses the file from then on, so nothing
    ///    writes to it while it has two names;
    /// 2. the database, then its WAL, are linked under the copy's names;
    /// 3. the database's own name goes;
    /// 4. the WAL's own name goes.
    ///
    /// So a crash leaves the database and its WAL together under one name or
    /// the other. A file with a second link says that a run was cut short:
    /// the next one looks for the other name, listing the folder in that case
    /// only, and goes on with it.
    ///
    /// Where a link cannot be made (a file system without hard links), the
    /// copy is made by renames, its number found by a listing. Older versions
    /// always did that, and a crash of one between its two renames leaves a
    /// WAL alone, which belongs to the newest copy and joins it; beside that
    /// copy's own WAL it is an error, so that neither is lost.
    pub fn set_aside(&self) -> std::io::Result<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        self.set_aside_from(now.max(1))
    }

    /// [`Self::set_aside`], the copy numbered from `number` on.
    #[doc(hidden)]
    pub fn set_aside_from(&self, number: u64) -> std::io::Result<()> {
        if present(&self.db)? {
            if present(&self.with(SIDECAR))? {
                remove_if_present(&self.with(SIDECAR))?;
                self.sync_own_dir()?;
            }
            step("sidecar")?;
            match self.link_copy(number)? {
                Some(copy) => {
                    self.sync_own_dir()?;
                    step("linked")?;
                    remove_if_present(&self.db)?;
                    self.sync_own_dir()?;
                    step("unlinked")?;
                    if present(&self.with(WAL))? {
                        remove_if_present(&self.with(WAL))?;
                        self.sync_own_dir()?;
                    }
                    tracing::info!(path = %copy.display(), "a local database was set aside as a copy");
                }
                None => {
                    let next = self.copies()?.last().map_or(0, |(n, _)| n + 1);
                    let copy = self.with(&copy_suffix(next));
                    std::fs::rename(&self.db, &copy)?;
                    self.sync_own_dir()?;
                    tracing::info!(path = %copy.display(), "a local database was set aside as a copy, by a rename: its file system makes no hard link");
                    self.wal_joins_newest_copy()?;
                }
            }
        } else if present(&self.with(WAL))? {
            if self.other_name(WAL)?.is_some() {
                // Cut between steps 3 and 4: the copy has it.
                remove_if_present(&self.with(WAL))?;
                self.sync_own_dir()?;
            } else {
                self.wal_joins_newest_copy()?;
            }
        }
        for gone in [SHM, SIDECAR] {
            remove_if_present(&self.with(gone))?;
        }
        Ok(())
    }

    /// Links the database and its WAL under a copy's names: the ones a run
    /// cut short gave them, else the first free number from `number` on. The
    /// copy; `None`, with no link left, if one could not be made.
    fn link_copy(&self, number: u64) -> std::io::Result<Option<PathBuf>> {
        let has_wal = present(&self.with(WAL))?;
        let copy = match self.other_name("")? {
            Some(n) => self.with(&copy_suffix(n)),
            None => {
                let mut n = number;
                loop {
                    let copy = self.with(&copy_suffix(n));
                    // A WAL there is another copy's, whose database is gone.
                    if !present(&with_suffix(&copy, WAL))? {
                        match hard_link(&self.db, &copy) {
                            Ok(()) => break copy,
                            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                            Err(e) => {
                                tracing::debug!(error = %e, path = %copy.display(), "no hard link to set a database aside");
                                return Ok(None);
                            }
                        }
                    }
                    n = n
                        .checked_add(1)
                        .ok_or_else(|| std::io::Error::other("no number left for a copy"))?;
                }
            }
        };
        step("database_linked")?;
        let target = with_suffix(&copy, WAL);
        // Linked by the run cut short, and not the database's any more: a
        // start opened the database since, which checkpointed that WAL.
        if present(&target)? && !(has_wal && same_file(&self.with(WAL), &target)?) {
            remove_if_present(&target)?;
            self.sync_own_dir()?;
        }
        if has_wal
            && !present(&target)?
            && let Err(e) = hard_link(&self.with(WAL), &target)
        {
            tracing::debug!(error = %e, path = %target.display(), "no hard link to set a WAL aside");
            // The database still has its own name.
            remove_if_present(&copy)?;
            self.sync_own_dir()?;
            return Ok(None);
        }
        Ok(Some(copy))
    }

    /// The number of the copy that is the same file as this set's `suffix`
    /// (the database, or its WAL), if a run of [`Self::set_aside`] linked it
    /// already. The folder is listed only for a file with a second link,
    /// which may also be a backup's: then there is none.
    fn other_name(&self, suffix: &str) -> std::io::Result<Option<u64>> {
        let own = self.with(suffix);
        if !has_two_names(&own)? {
            return Ok(None);
        }
        for (n, copy) in self.copies()? {
            let copy = with_suffix(&self.with(&copy), suffix);
            if present(&copy)? && same_file(&own, &copy)? {
                return Ok(Some(n));
            }
        }
        Ok(None)
    }

    /// Renames a WAL left without its database to the newest copy's.
    fn wal_joins_newest_copy(&self) -> std::io::Result<()> {
        if !present(&self.with(WAL))? {
            return Ok(());
        }
        let newest = self
            .copies()?
            .last()
            .map_or_else(|| REPLACED.to_owned(), |(_, s)| s.clone());
        let target = with_suffix(&self.with(&newest), WAL);
        if present(&target)? {
            return Err(std::io::Error::other(format!(
                "{} has no database, beside the WAL of the copy set aside before; both kept",
                self.with(WAL).display()
            )));
        }
        std::fs::rename(self.with(WAL), target)?;
        self.sync_own_dir()
    }

    /// Removes every file of the set, in [`DELETE_ORDER`]; an absent file
    /// is not an error. The first file that cannot be removed stops the
    /// delete with its error, before the files after it in the order, so
    /// the database is never removed while a file before it remains. With
    /// `sync`, the directory is fsynced once the files are gone. The
    /// database must not be open.
    ///
    /// The copies restores set aside (data a restore replaced, possibly
    /// never in the bucket: [`Self::copies`]) go with the rest, with a
    /// warning naming each.
    pub fn delete(&self, sync: bool) -> Result<(), StorageError> {
        let io = |path: PathBuf| move |source| StorageError::Io { path, source };
        let numbered = self.copies().map_err(io(self.db.clone()))?;
        for (n, suffix) in numbered.into_iter().filter(|(n, _)| *n > 0) {
            let copy = self.with(&suffix);
            for file in [
                with_suffix(&copy, WAL),
                with_suffix(&copy, SHM),
                copy.clone(),
            ] {
                remove_if_present(&file).map_err(io(file.clone()))?;
            }
            tracing::warn!(path = %copy.display(), n, "the actor's delete removed a copy a restore had set aside");
        }
        for suffix in DELETE_ORDER {
            let file = self.with(suffix);
            match std::fs::remove_file(&file) {
                Ok(()) if suffix == REPLACED => tracing::warn!(
                    path = %file.display(),
                    "the actor's delete removed the copy a restore had set aside"
                ),
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => return Err(StorageError::Io { path: file, source }),
            }
        }
        if sync && let Some(dir) = self.db.parent() {
            match std::fs::File::open(dir).and_then(|d| d.sync_all()) {
                Ok(()) => {}
                // No directory: nothing was there to remove.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(StorageError::Io {
                        path: dir.to_owned(),
                        source,
                    });
                }
            }
        }
        Ok(())
    }
}

/// The replica sidecar: which bucket position the local file is at. One
/// line: three numbers, then flags, words in any order. A reader ignores the
/// flags it does not know, and every version since 0.8 stops after the
/// numbers. A sidecar is always written whole: a flag says something of the
/// position beside it, never of an earlier one.
pub mod sidecar {
    use super::{ActorFiles, SIDECAR, SIDECAR_TMP};

    /// The flag of [`Sidecar::in_bucket`].
    const IN_BUCKET: &str = "b";

    /// A sidecar's content.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Sidecar {
        /// The generation of the position.
        pub generation: u64,
        /// The transaction id of the position.
        pub txid: u64,
        /// The database checksum at that position.
        pub checksum: u64,
        /// The bucket acknowledged this exact position to this node under a
        /// valid hold, or this node installed it from a chain it replayed
        /// from the bucket. Without it, only a witness may have held the
        /// position (ADR 0046), or a version that wrote no flags wrote the
        /// sidecar. Nothing reads it yet (ADR 0054, amendment 33).
        pub in_bucket: bool,
    }

    /// The sidecar beside `files`' database, if there is one and it parses.
    pub fn read(files: &ActorFiles) -> Option<Sidecar> {
        let text = std::fs::read_to_string(files.with(SIDECAR)).ok()?;
        let mut words = text.split_whitespace();
        let mut number = || words.next()?.parse::<u64>().ok();
        let (generation, txid, checksum) = (number()?, number()?, number()?);
        Some(Sidecar {
            generation,
            txid,
            checksum,
            in_bucket: words.any(|flag| flag == IN_BUCKET),
        })
    }

    /// Writes the sidecar beside `files`' database: through
    /// [`SIDECAR_TMP`], renamed over [`SIDECAR`]. With `durable`, the
    /// temporary file is fsynced before the rename, so the sidecar that
    /// lands is whole: a restore putting a new database in place needs that,
    /// or a power loss could leave the database with a sidecar that no
    /// longer identifies it, and the next restore would keep it as a copy
    /// instead of removing it. Without, nothing is fsynced: the sidecar
    /// written before every acknowledged write is only a hint, trusted when
    /// the database's checksum matches the one it records, so one a power
    /// loss empties, loses or rolls back costs a download, never a wrong
    /// file.
    pub fn write(files: &ActorFiles, at: Sidecar, durable: bool) -> std::io::Result<()> {
        let tmp = files.with(SIDECAR_TMP);
        let mut text = format!("{} {} {}", at.generation, at.txid, at.checksum);
        if at.in_bucket {
            text.push(' ');
            text.push_str(IN_BUCKET);
        }
        text.push('\n');
        if durable {
            let mut f = crate::private::create_anew(&tmp)?;
            std::io::Write::write_all(&mut f, text.as_bytes())?;
            f.sync_all()?;
            #[cfg(feature = "fault-injection")]
            crate::faults::note_sidecar_sync();
        } else {
            std::io::Write::write_all(&mut crate::private::create_anew(&tmp)?, text.as_bytes())?;
        }
        std::fs::rename(&tmp, files.with(SIDECAR))
    }
}
