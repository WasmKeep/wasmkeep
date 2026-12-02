//! The set of files a node keeps for one actor on local disk.
//!
//! Beside the database `<db>` sit its WAL and shared memory (`-wal`,
//! `-shm`), the replica sidecar recording which bucket position the file
//! is at (`.replica`, written through `.replica.tmp`), the copy a restore
//! set aside (`.replaced`, `.replaced-wal`, `.replaced-shm`) and a
//! restore's temporary file (`.restore`). [`ActorFiles`] knows them all,
//! so a delete removes every one.
//!
//! The server still builds these names itself where it writes them (the
//! sidecar, the copy set aside, the restore's temporary file); until those
//! writers move here, the storage tests pin each name by its literal
//! spelling.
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
    use super::{ActorFiles, SIDECAR};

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
}
