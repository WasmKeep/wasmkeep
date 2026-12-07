//! The set of files a node keeps for one actor on local disk.
//!
//! Beside the database `<db>` sit its WAL and shared memory (`-wal`,
//! `-shm`), the replica sidecar recording which bucket position the file
//! is at (`.replica`, written through `.replica.tmp`), the copy a restore
//! set aside (`.replaced`, `.replaced-wal`, `.replaced-shm`) and a
//! restore's temporary file (`.restore`). [`ActorFiles`] knows them all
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
/// The replica sidecar: `generation txid checksum`.
pub const SIDECAR: &str = ".replica";
/// The sidecar's temporary file, renamed over [`SIDECAR`].
pub const SIDECAR_TMP: &str = ".replica.tmp";
/// The copy of a database a restore replaced.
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

/// What [`ActorFiles::make_way`] did with the database in place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MadeWay {
    /// There was none.
    Nothing,
    /// A copy of the bucket's history the bucket has passed: removed.
    Removed,
    /// Set aside as [`REPLACED`].
    SetAside,
}

fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Creates `dir` and any missing parent, and fsyncs the parent of each
/// directory it created, so a power loss cannot forget a directory a
/// durable write put a file in. Directories that exist already cost one
/// `stat` and no fsync.
pub fn create_dir_all_synced(dir: &Path) -> Result<(), StorageError> {
    let io = |path: &Path| {
        let path = path.to_owned();
        move |source| StorageError::Io { path, source }
    };
    if dir.is_dir() {
        return Ok(());
    }
    // The missing directories, the deepest first.
    let mut missing = Vec::new();
    let mut at = Some(dir);
    while let Some(d) = at {
        if d.as_os_str().is_empty() || d.is_dir() {
            break;
        }
        missing.push(d);
        at = d.parent();
    }
    std::fs::create_dir_all(dir).map_err(io(dir))?;
    for created in missing {
        let parent = match created.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        std::fs::File::open(parent)
            .and_then(|d| d.sync_all())
            .map_err(io(parent))?;
        #[cfg(feature = "fault-injection")]
        crate::faults::note_dir_sync(parent);
    }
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

    /// Clears the database's place for a file a restore built, and says
    /// what it did with the database that was there.
    ///
    /// A database that is exactly a copy of a position of the bucket's
    /// history (its sidecar parses, its WAL is empty or absent and its
    /// checksum is the one the sidecar records) and that the bucket's
    /// history has passed (`superseded`, given the sidecar, says so) is
    /// removed, with its WAL, shared memory and sidecar: the bucket holds
    /// everything it holds, or erased it on purpose (a delete). Any other
    /// database (no sidecar, a file changed since its sidecar was written,
    /// a position the bucket does not hold) may hold data found nowhere
    /// else, and is set aside ([`Self::set_aside`]). The database must not
    /// be open. A copy set aside before is kept either way.
    pub fn make_way(
        &self,
        superseded: impl FnOnce(&sidecar::Sidecar) -> bool,
    ) -> std::io::Result<MadeWay> {
        if !self.db.exists() {
            self.set_aside()?;
            return Ok(MadeWay::Nothing);
        }
        if crate::local::exact_copy(self, superseded).is_some() {
            // The sidecar goes before the file it vouches for.
            for suffix in [SIDECAR, WAL, SHM, ""] {
                remove_if_present(&self.with(suffix))?;
            }
            return Ok(MadeWay::Removed);
        }
        self.set_aside()?;
        Ok(MadeWay::SetAside)
    }

    /// Moves the database out of the way as [`REPLACED`] (with its WAL as
    /// [`REPLACED_WAL`]) instead of deleting it: it may hold data from
    /// before the node joined a cluster. One generation of it is kept: the
    /// previous copy's WAL and shared memory are removed first, so an older
    /// WAL never sits beside a newer copy (SQLite would apply it when the
    /// copy is opened). The database's shared memory and sidecar are
    /// removed. Absent files are not an error.
    pub fn set_aside(&self) -> std::io::Result<()> {
        for gone in [REPLACED_WAL, REPLACED_SHM] {
            remove_if_present(&self.with(gone))?;
        }
        for (from, to) in [("", REPLACED), (WAL, REPLACED_WAL)] {
            match std::fs::rename(self.with(from), self.with(to)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        for gone in [SHM, SIDECAR] {
            remove_if_present(&self.with(gone))?;
        }
        Ok(())
    }

    /// Removes every file of the set, in [`DELETE_ORDER`]; an absent file
    /// is not an error. The first file that cannot be removed stops the
    /// delete with its error, before the files after it in the order, so
    /// the database is never removed while a file before it remains. With
    /// `sync`, the directory is fsynced once the files are gone. The
    /// database must not be open.
    ///
    /// A `.replaced` copy (data a restore replaced, possibly never in the
    /// bucket) goes with the rest, with a warning naming it.
    pub fn delete(&self, sync: bool) -> Result<(), StorageError> {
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

/// The replica sidecar: which bucket position the local file is at.
pub mod sidecar {
    use super::{ActorFiles, SIDECAR, SIDECAR_TMP};

    /// A sidecar's content.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Sidecar {
        /// The generation of the position.
        pub generation: u64,
        /// The transaction id of the position.
        pub txid: u64,
        /// The database checksum at that position.
        pub checksum: u64,
    }

    /// The sidecar beside `files`' database, if there is one and it parses.
    pub fn read(files: &ActorFiles) -> Option<Sidecar> {
        let text = std::fs::read_to_string(files.with(SIDECAR)).ok()?;
        let mut parts = text.split_whitespace().map(|s| s.parse::<u64>().ok());
        let (Some(Some(generation)), Some(Some(txid)), Some(Some(checksum))) =
            (parts.next(), parts.next(), parts.next())
        else {
            return None;
        };
        Some(Sidecar {
            generation,
            txid,
            checksum,
        })
    }

    /// Writes the sidecar beside `files`' database: through
    /// [`SIDECAR_TMP`], renamed over [`SIDECAR`]. Neither the file nor the
    /// directory is fsynced: it is written before every acknowledged
    /// write, and a sidecar is only a hint, trusted when the database's
    /// checksum matches the one it records. One that a power loss empties,
    /// loses or leaves at its previous content stops matching, which costs
    /// a download from the bucket, never a wrong file.
    pub fn write(files: &ActorFiles, at: Sidecar) -> std::io::Result<()> {
        let tmp = files.with(SIDECAR_TMP);
        std::fs::write(
            &tmp,
            format!("{} {} {}\n", at.generation, at.txid, at.checksum),
        )?;
        std::fs::rename(&tmp, files.with(SIDECAR))
    }
}
