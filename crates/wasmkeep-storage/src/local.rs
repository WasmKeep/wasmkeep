//! Local replica reuse without opening SQLite (which could checkpoint a WAL).
use std::io::Read;
use std::path::Path;

use crate::files::{ActorFiles, WAL, sidecar};
use crate::ltx::DbChecksum;
use crate::wal::{WalCapture, db_page_size};

/// Reuse only a sidecar at the authoritative head, an empty/absent WAL,
/// and a main file whose checksum matches that sidecar. The sidecar format
/// is `generation txid checksum`. No SQLite connection is opened here.
pub fn local_is_at(path: &Path, generation: u64, txid: u64) -> Option<DbChecksum> {
    let files = ActorFiles::new(path);
    let at = sidecar::read(&files)?;
    let wal_empty = std::fs::metadata(files.with(WAL)).map_or(true, |m| m.len() == 0);
    if (at.generation, at.txid) != (generation, txid) || !wal_empty {
        return None;
    }
    let mut h = [0u8; 18];
    let page_size = std::fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut h))
        .map(|()| db_page_size(&h))
        .unwrap_or(4096);
    let found = WalCapture::start(path, page_size).ok()?.checksum();
    (found.value() == at.checksum).then_some(found)
}
