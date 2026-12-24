//! Local replica reuse without opening SQLite (which could checkpoint a WAL).
use std::io::Read;
use std::path::Path;

use crate::files::sidecar::{self, Sidecar};
use crate::files::{ActorFiles, WAL};
use crate::ltx::DbChecksum;
use crate::wal::{WalCapture, db_page_size};

/// Reuse only a sidecar at the authoritative head, an empty/absent WAL,
/// and a main file whose checksum matches that sidecar. The sidecar format
/// is [`sidecar`]'s. No SQLite connection is opened here.
pub fn local_is_at(path: &Path, generation: u64, txid: u64) -> Option<DbChecksum> {
    exact_copy(&ActorFiles::new(path), |at| {
        (at.generation, at.txid) == (generation, txid)
    })
}

/// The position a database in place claims: its sidecar's, if that parses
/// and the WAL is empty or absent. The file itself is not read: whether it
/// is a copy of that position is for its checksum to say
/// ([`ActorFiles::make_way`]).
pub fn claimed(files: &ActorFiles) -> Option<Sidecar> {
    let at = sidecar::read(files)?;
    // Only an absent WAL counts as empty: any other error reading it
    // (EIO, a permission) leaves it unknown, and the file unused.
    let wal_empty = match std::fs::metadata(files.with(WAL)) {
        Ok(m) => m.len() == 0,
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    };
    (wal_empty && files.db().exists()).then_some(at)
}

/// The database's checksum, if it is exactly at the position its sidecar
/// records (the sidecar parses, the WAL is empty or absent, the checksum
/// matches) and `wanted` accepts that position. `wanted` is asked before
/// the file is read, so a position it refuses costs no read.
pub(crate) fn exact_copy(
    files: &ActorFiles,
    wanted: impl FnOnce(&Sidecar) -> bool,
) -> Option<DbChecksum> {
    let at = claimed(files)?;
    if !wanted(&at) {
        return None;
    }
    let path = files.db();
    let mut h = [0u8; 18];
    let page_size = std::fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut h))
        .map(|()| db_page_size(&h))
        .unwrap_or(4096);
    let found = WalCapture::start(path, page_size).ok()?.checksum();
    (found.value() == at.checksum).then_some(found)
}
