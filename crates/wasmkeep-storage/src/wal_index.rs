//! The header of a connection's wal-index: what SQLite itself takes for
//! committed.
//!
//! The frames of a log do not say which transactions were committed. SQLite
//! writes a transaction's frames, its commit frame last, and only then enters
//! them in the wal-index and moves the index's header; with `synchronous=FULL`
//! it syncs the log in between. A commit that fails in one of those later
//! steps is rolled back, and its frames stay in the file with right salts and
//! a right checksum chain until the next writer writes over them. The header
//! of the wal-index (its last valid frame, the running checksum there, the
//! database's size, the log's salts and a count of commits) is the truth a
//! capture scans up to.
//!
//! It is read from the mapping this connection has, through the file's own
//! `xShmMap`. Never by opening the `-shm` file: closing any descriptor of a
//! file drops every POSIX lock the process holds on it, SQLite's included.
//!
//! The one module of this crate with `unsafe`: three calls into SQLite on the
//! connection's own handle, and one read of 96 bytes of the mapping.
#![allow(unsafe_code)]

use rusqlite::{Connection, ffi};

/// The size of a wal-index page, and of the region SQLite maps for it.
const REGION: std::ffi::c_int = 32_768;
/// One copy of the header; two lie at the start of the first region.
const HEADER: usize = 48;

/// A wal-index header, both copies equal and its checksum right.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalIndex {
    /// The last valid frame of the log, counted from 1; 0: none.
    pub(crate) mx_frame: u32,
    /// Counts the commits of every connection: one more at each.
    pub(crate) change: u32,
    /// The database's size in pages after the last commit.
    pub(crate) pages: u32,
    /// The log's running checksum after frame `mx_frame`.
    pub(crate) frame_sum: (u32, u32),
    /// The log's two salts, as its header has them.
    pub(crate) salt: (u32, u32),
}

/// The wal-index header of `conn`'s main database, as this connection's
/// mapping has it now. `None`: there is none to read (no wal-index mapped
/// yet, a VFS without one, a header that is not whole), so nothing can be
/// said about the log from it.
pub(crate) fn read(conn: &Connection) -> Option<WalIndex> {
    let mut both = [0u8; 2 * HEADER];
    // SAFETY: `conn` is borrowed for the whole call, so its handle is open
    // and no other thread uses it (a `Connection` is not `Sync`). The file
    // pointer SQLite returns belongs to that handle and lives as long. Its
    // methods are called as SQLite's own WAL code calls them: region 0 of
    // the size every wal-index region has, without extending the file. A
    // mapped region stays mapped while the connection is open; 96 bytes are
    // read from its start, volatile because other connections share it.
    unsafe {
        let db = conn.handle();
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        let rc = ffi::sqlite3_file_control(
            db,
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            (&raw mut file).cast(),
        );
        if rc != ffi::SQLITE_OK || file.is_null() {
            return None;
        }
        let methods = (*file).pMethods;
        if methods.is_null() || (*methods).iVersion < 2 {
            return None;
        }
        let map = (*methods).xShmMap?;
        let mut region: *mut std::ffi::c_void = std::ptr::null_mut();
        if map(file, 0, REGION, 0, &raw mut region) != ffi::SQLITE_OK || region.is_null() {
            return None;
        }
        let at = region.cast::<u8>().cast_const();
        for (i, byte) in both.iter_mut().enumerate() {
            *byte = std::ptr::read_volatile(at.add(i));
        }
    }
    parse(&both)
}

/// The header in `both` copies, if they are equal, initialised and checksummed.
fn parse(both: &[u8; 2 * HEADER]) -> Option<WalIndex> {
    let (first, second) = both.split_at(HEADER);
    if first != second {
        return None;
    }
    let word =
        |at: usize| u32::from_ne_bytes([first[at], first[at + 1], first[at + 2], first[at + 3]]);
    // iVersion, unused, iChange, isInit, bigEndCksum, szPage, mxFrame, nPage,
    // aFrameCksum[2], aSalt[2], aCksum[2].
    let initialised = first[12] != 0;
    let (mut s0, mut s1) = (0u32, 0u32);
    for pair in 0..(HEADER - 8) / 8 {
        s0 = s0.wrapping_add(word(pair * 8)).wrapping_add(s1);
        s1 = s1.wrapping_add(word(pair * 8 + 4)).wrapping_add(s0);
    }
    if !initialised || (s0, s1) != (word(40), word(44)) {
        return None;
    }
    // The salts are kept as the log's header has them: big-endian bytes.
    let salt =
        |at: usize| u32::from_be_bytes([first[at], first[at + 1], first[at + 2], first[at + 3]]);
    Some(WalIndex {
        mx_frame: word(16),
        change: word(8),
        pages: word(20),
        frame_sum: (word(24), word(28)),
        salt: (salt(32), salt(36)),
    })
}
