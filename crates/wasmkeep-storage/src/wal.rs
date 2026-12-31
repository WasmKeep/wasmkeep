//! Capturing committed changes from SQLite's write-ahead log, for
//! replication (ADR 0007).
//!
//! With automatic checkpoints off, every committed transaction appends its
//! pages to `<db>-wal` and nothing moves them into the main file until we
//! checkpoint. After each event the capture reads the frames appended since
//! its last position, checks them the way SQLite does (salts and the running
//! checksum), and keeps the newest version of each page up to the last commit
//! frame. Frames after the last commit belong to a transaction still open or
//! rolled back, and are left for later.
//!
//! WAL format (sqlite.org/fileformat2.html#walformat): a 32-byte header
//! (magic, version, page size, checkpoint sequence, salt-1, salt-2, checksum),
//! then frames of a 24-byte header (page number, database size in pages for a
//! commit frame else 0, salt-1, salt-2, checksum) followed by the page.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::ltx::{DbChecksum, lock_pgno, page_checksum};

mod batched;
#[cfg(test)]
mod snapshot_tests;
pub use batched::{
    BoundaryChanges, BoundaryPlan, CaptureReader, DEFAULT_SEGMENT_BYTES, WalBoundary,
    estimated_segment_bytes,
};

const WAL_HEADER: usize = 32;
const FRAME_HEADER: usize = 24;
const MAGIC_LE: u32 = 0x377f_0682;
const MAGIC_BE: u32 = 0x377f_0683;

/// Why changes could not be captured.
#[derive(Debug, thiserror::Error)]
pub enum CaptureError {
    /// Reading the database or its WAL failed.
    #[error("reading {path}: {source}")]
    Io {
        /// The file.
        path: PathBuf,
        /// The cause.
        #[source]
        source: std::io::Error,
    },
    /// The WAL changed in a way the capture did not cause (another writer, or
    /// a checkpoint behind its back). Replication must restart from a
    /// snapshot.
    #[error("the WAL was reset or rewritten underneath the capture: {0}")]
    Lost(&'static str),
    /// A kind of [`Self::Lost`]: the WAL has a new header, as when SQLite
    /// restarts it, since the last capture. SQLite adds one to salt-1 at
    /// each restart, so `found_salt - captured_salt` counts them.
    #[error(
        "the WAL was reset or rewritten underneath the capture: it was restarted \
         (salt-1 {captured_salt:#x}, now {found_salt:#x})"
    )]
    WalRestarted {
        /// Salt-1 of the WAL the capture was reading.
        captured_salt: u32,
        /// Salt-1 of the WAL there now.
        found_salt: u32,
    },
    /// Changes were committed since the last capture; they are returned here
    /// and must be shipped before a snapshot is taken.
    #[error("changes are pending")]
    Pending(Box<Changes>),
    /// Batched commits must go through boundary capture before this operation.
    #[error("batched WAL boundaries are pending; use the uploader")]
    BoundariesPending,
    /// SQLite refused a statement the capture needs (a checkpoint).
    #[error("sqlite: {0}")]
    Sql(String),
    /// The database file is not a whole number of pages.
    #[error("database file is {len} bytes, not a multiple of the {page_size}-byte page size")]
    Torn {
        /// File length.
        len: u64,
        /// Page size.
        page_size: u32,
    },
}

impl CaptureError {
    /// Whether the same call may succeed when made again: reading a file
    /// failed. A capture consumes nothing before its last read, so a
    /// failed one leaves its position and checksum as they were, and the
    /// next call returns the same commits and any made since. Every other
    /// kind says the WAL or the capture no longer match.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Io { .. })
    }
}

/// The pages committed since the previous capture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changes {
    /// Database size after the changes, in pages.
    pub commit: u32,
    /// Page size in bytes.
    pub page_size: u32,
    /// Changed pages, newest version of each (pages beyond `commit` are left
    /// out: the database shrank).
    pub pages: BTreeMap<u32, Vec<u8>>,
    /// Database checksum before the changes.
    pub pre_apply: DbChecksum,
    /// Database checksum after the changes.
    pub post_apply: DbChecksum,
}

impl Changes {
    /// Encodes the changes as one LTX file covering transactions
    /// `min_txid..=max_txid`. With `min_txid == 1` it is a snapshot and must
    /// hold every page (see [`crate::ActorDb::snapshot`]).
    pub fn to_ltx(
        &self,
        min_txid: u64,
        max_txid: u64,
        timestamp_ms: i64,
    ) -> Result<Vec<u8>, crate::ltx::LtxError> {
        self.to_ltx_with_room(min_txid, max_txid, timestamp_ms, 0)
    }

    /// [`Self::to_ltx`], the buffer having room for `room` bytes more: for a
    /// caller that adds as many and must not hold a large file twice.
    pub fn to_ltx_with_room(
        &self,
        min_txid: u64,
        max_txid: u64,
        timestamp_ms: i64,
        room: usize,
    ) -> Result<Vec<u8>, crate::ltx::LtxError> {
        let header = crate::ltx::Header {
            page_size: self.page_size,
            commit: self.commit,
            min_txid,
            max_txid,
            timestamp_ms,
            pre_apply_checksum: if min_txid == 1 {
                0
            } else {
                self.pre_apply.value()
            },
            ..crate::ltx::Header::default()
        };
        let mut enc = crate::ltx::Encoder::new(header)?;
        for (pgno, data) in &self.pages {
            enc.add_page(*pgno, data)?;
        }
        enc.finish_with_room(self.post_apply, room)
    }
}

/// Where the capture is in an actor's WAL, and the per-page checksums of the
/// database as of that position.
#[derive(Debug)]
pub struct WalCapture {
    db_path: PathBuf,
    wal_path: std::sync::Arc<Path>,
    page_size: u32,
    /// Checksum of each page, index `pgno - 1`; its length is the database
    /// size in pages.
    page_sums: Vec<u64>,
    db: DbChecksum,
    /// Next byte of the WAL to read; 0 before the header is read.
    offset: u64,
    /// The header we read: salts and checksum byte order.
    header: Option<WalHeader>,
    /// Running checksum after the last frame consumed.
    running: (u32, u32),
    session: u64,
    scan: batched::BoundaryScan,
    /// The batched hold under which a [`CaptureReader`] may capture, and the byte cap of
    /// what it plans. `None`: nobody but the connection captures.
    reader: Option<(std::sync::Weak<()>, u64)>,
    /// How far the log is committed, as the connection last saw it: what every
    /// scan for commits ends at.
    limit: Limit,
    /// The wal-index's count of commits as of the captured position, once known.
    change: Option<u32>,
}

/// What a scan for commits takes for committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Limit {
    /// The file alone: salts and the checksum chain. Wrong after a commit that
    /// failed once its frames were written; only for a log no connection of
    /// this process writes (tests and tools on a file).
    #[default]
    File,
    /// The connection's wal-index header ([`crate::wal_index`]).
    Index(crate::wal_index::WalIndex),
    /// The connection has no wal-index header to read: a commit found in the
    /// file cannot be told from one that failed.
    Unknown,
}

/// How far a scan from a position goes.
#[derive(Debug, Clone, Copy)]
enum Reach {
    /// Nothing was committed after the position.
    Nothing,
    /// As far as the file's frames chain.
    File,
    /// As [`Self::File`], and a commit found there is not to be trusted.
    Unknown,
    /// Exactly to the end of the wal-index's last frame, at this offset.
    To(u64, crate::wal_index::WalIndex),
    /// The log was restarted behind the position: its header says how.
    Restarted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalHeader {
    big_endian: bool,
    salt: (u32, u32),
}

impl WalCapture {
    /// Starts from a database whose WAL is empty (just checkpointed with
    /// `TRUNCATE`), checksumming its pages from the main file.
    pub fn start(db_path: &Path, page_size: u32) -> Result<Self, CaptureError> {
        let io = |source| CaptureError::Io {
            path: db_path.to_owned(),
            source,
        };
        // Page by page: a large database is never held in memory.
        let file = File::open(db_path).map_err(io)?;
        let len = file.metadata().map_err(io)?.len();
        let size = page_size as usize;
        if size == 0 || len % size as u64 != 0 {
            return Err(CaptureError::Torn { len, page_size });
        }
        let pages = usize::try_from(len / size as u64).unwrap_or(usize::MAX);
        let mut reader = std::io::BufReader::with_capacity(size * 16, file);
        let mut page = vec![0u8; size];
        let lock = lock_pgno(page_size);
        let mut db = DbChecksum::default();
        let mut page_sums = Vec::with_capacity(pages);
        for i in 0..pages {
            reader.read_exact(&mut page).map_err(io)?;
            let page = page.as_slice();
            let pgno = u32::try_from(i + 1).unwrap_or(u32::MAX);
            if pgno == lock {
                page_sums.push(0);
            } else {
                db.toggle(pgno, page, page_size);
                page_sums.push(page_checksum(pgno, page));
            }
        }
        let wal_path = crate::files::with_suffix(db_path, crate::files::WAL);
        static NEXT_SESSION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let session = NEXT_SESSION
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_add(1),
            )
            .map_err(|_| CaptureError::Lost("capture sessions exhausted"))?;
        Ok(Self {
            session,
            db_path: db_path.to_owned(),
            wal_path: wal_path.into(),
            page_size,
            page_sums,
            db,
            offset: 0,
            header: None,
            running: (0, 0),
            scan: batched::BoundaryScan::default(),
            reader: None,
            limit: Limit::File,
            change: None,
        })
    }

    /// The connection's view of how far the log is committed, before a scan.
    pub(crate) fn set_limit(&mut self, limit: Limit) {
        self.limit = limit;
    }

    /// Takes the wal-index's count of commits as the captured position's:
    /// call with every commit captured (a capture just started).
    pub(crate) fn note_change(&mut self) {
        if let Limit::Index(index) = self.limit {
            self.change = Some(index.change);
        }
    }

    /// How far a scan from `offset` goes, where the running checksum is
    /// `running` under `header` and the wal-index counted `change` commits.
    fn reach(
        &self,
        offset: u64,
        header: Option<WalHeader>,
        running: (u32, u32),
        change: Option<u32>,
    ) -> Result<Reach, CaptureError> {
        let index = match self.limit {
            Limit::File => return Ok(Reach::File),
            Limit::Unknown => return Ok(Reach::Unknown),
            Limit::Index(index) => index,
        };
        let frame = (FRAME_HEADER as u64) + u64::from(self.page_size);
        let consumed = offset.saturating_sub(WAL_HEADER as u64) / frame;
        let last = u64::from(index.mx_frame);
        // A log restarted by SQLite after a checkpoint that moved everything
        // has new salts, and frames from its start again once one is written.
        if header.is_some_and(|h| h.salt != index.salt) {
            if last > 0 {
                return Ok(Reach::Restarted);
            }
            // The index has begun the new log and nothing is in it: whatever the
            // file still holds after the position, a commit that failed left it.
            return match change {
                Some(c) if c != index.change => Err(CaptureError::Lost(GONE)),
                _ => Ok(Reach::Nothing),
            };
        }
        if last < consumed {
            return Err(CaptureError::Lost("the log was emptied behind the capture"));
        }
        if last == consumed {
            // Commits the count has and the log has not were checkpointed away
            // by someone else before they were captured.
            if change.is_some_and(|c| c != index.change) {
                return Err(CaptureError::Lost(GONE));
            }
            if consumed > 0 && running != index.frame_sum {
                return Err(CaptureError::Lost("the log differs from its index"));
            }
            return Ok(Reach::Nothing);
        }
        Ok(Reach::To(WAL_HEADER as u64 + last * frame, index))
    }

    /// Whether a scan that was to reach `reach` did: `found` is where its last
    /// commit ends, the running checksum there and the database's size after
    /// it; it passed `commits` commit frames from a position where the
    /// wal-index counted `change`. Returns the count at its end.
    fn arrived(
        reach: Reach,
        found: Option<(u64, (u32, u32), u32)>,
        commits: u32,
        change: Option<u32>,
    ) -> Result<Option<u32>, CaptureError> {
        match (reach, found) {
            (Reach::To(end, index), Some((offset, running, pages))) => {
                if offset != end || running != index.frame_sum || pages != index.pages {
                    return Err(CaptureError::Lost("the log differs from its index"));
                }
                // Each commit counts once and has at least one commit frame
                // (more where SQLite pads the log to a sector's end).
                let counted = change.map(|c| index.change.wrapping_sub(c));
                if counted.is_some_and(|n| n == 0 || n > commits) {
                    return Err(CaptureError::Lost(GONE));
                }
                Ok(Some(index.change))
            }
            (Reach::To(..), None) => Err(CaptureError::Lost(
                "the log does not hold what its index says",
            )),
            (Reach::Unknown, Some(_)) => Err(CaptureError::Lost(
                "a commit in the log, and no wal-index to say that it is one",
            )),
            // The file still has the header from before the restart: nothing
            // was written since, so nothing in it is new.
            (Reach::Restarted, Some(_)) => {
                Err(CaptureError::Lost("the log differs from its index"))
            }
            _ => Ok(change),
        }
    }

    /// The database checksum as of the last capture.
    pub fn checksum(&self) -> DbChecksum {
        self.db
    }

    /// The database size in pages as of the last capture.
    pub fn pages(&self) -> u32 {
        u32::try_from(self.page_sums.len()).unwrap_or(u32::MAX)
    }

    /// Bytes of WAL consumed so far (to decide when to checkpoint).
    pub fn wal_bytes(&self) -> u64 {
        self.offset
    }

    /// The database's page size.
    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    /// The WAL file.
    pub fn wal_path(&self) -> std::sync::Arc<Path> {
        std::sync::Arc::clone(&self.wal_path)
    }

    /// Current size of the WAL file (0 if there is none), captured or not.
    pub fn wal_len(&self) -> u64 {
        std::fs::metadata(&self.wal_path).map_or(0, |m| m.len())
    }

    /// Call after `PRAGMA wal_checkpoint(TRUNCATE)` succeeded: the WAL is
    /// empty and the next write starts a new one.
    pub fn wal_truncated(&mut self) {
        assert!(
            !self.has_pending_boundaries(),
            "checkpoint with pending boundaries"
        );
        let sequence = self.scan.sequence;
        self.scan = batched::BoundaryScan::default();
        self.scan.sequence = sequence;
        self.offset = 0;
        self.header = None;
        self.running = (0, 0);
    }

    /// Reads what was committed since the last call. `None` if nothing was.
    pub fn capture(&mut self) -> Result<Option<Changes>, CaptureError> {
        if self.has_pending_boundaries() {
            return Err(CaptureError::BoundariesPending);
        }
        let reach = self.reach(self.offset, self.header, self.running, self.change)?;
        if matches!(reach, Reach::Nothing) {
            return Ok(None);
        }
        let Some((changes, found, commits)) = self.capture_to(reach)? else {
            Self::arrived(reach, None, 0, self.change)?;
            return Ok(None);
        };
        // Nothing is consumed before the scan is known to have ended where
        // the wal-index says the log ends.
        self.change = Self::arrived(reach, Some(found), commits, self.change)?;
        Ok(Some(self.consume(changes, found)))
    }

    /// Scans from the captured position as far as `reach` says, and reads the
    /// newest version of each committed page. Consumes nothing.
    #[allow(clippy::type_complexity)]
    fn capture_to(
        &self,
        reach: Reach,
    ) -> Result<Option<(Scanned, (u64, (u32, u32), u32), u32)>, CaptureError> {
        let io = |source| CaptureError::Io {
            path: self.wal_path.to_path_buf(),
            source,
        };
        let (mut offset, mut running, mut header) = (self.offset, self.running, self.header);
        let mut file = match File::open(&self.wal_path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && offset == 0 => {
                return Ok(None);
            }
            Err(e) => return Err(io(e)),
        };
        let len = file.metadata().map_err(io)?.len();
        if len < offset {
            return Err(CaptureError::Lost("the WAL shrank"));
        }
        if offset == 0 {
            if len < WAL_HEADER as u64 {
                return Ok(None);
            }
            let mut h = [0u8; WAL_HEADER];
            file.read_exact(&mut h).map_err(io)?;
            let read = parse_header(&h, self.page_size)?;
            running = checksum(read.big_endian, (0, 0), &h[..24]);
            if running != (be32(&h[24..]), be32(&h[28..])) {
                // A header still being written; try again after the next commit.
                return Ok(None);
            }
            header = Some(read);
            offset = WAL_HEADER as u64;
        }
        let Some(header) = header else {
            return Err(CaptureError::Lost("no WAL header"));
        };
        // A WAL restarted by someone else has a new header with new salts.
        let mut h = [0u8; WAL_HEADER];
        file.seek(SeekFrom::Start(0)).map_err(io)?;
        file.read_exact(&mut h).map_err(io)?;
        let now = parse_header(&h, self.page_size)?;
        if now != header {
            if now.big_endian == header.big_endian && now.salt.0 != header.salt.0 {
                return Err(CaptureError::WalRestarted {
                    captured_salt: header.salt.0,
                    found_salt: now.salt.0,
                });
            }
            return Err(CaptureError::Lost("the WAL header changed"));
        }
        if let Reach::To(_, index) = reach
            && index.salt != header.salt
        {
            return Err(CaptureError::Lost("the log differs from its index"));
        }

        // Frame by frame: memory holds one frame, plus where the newest
        // version of each page is, never the whole WAL.
        let size = self.page_size as usize;
        let mut reader = std::io::BufReader::with_capacity((FRAME_HEADER + size) * 16, &mut file);
        reader.seek(SeekFrom::Start(offset)).map_err(io)?;
        let mut f = vec![0u8; FRAME_HEADER + size];
        // Page number -> offset of its page data in the WAL.
        let mut pending: BTreeMap<u32, u64> = BTreeMap::new();
        let mut committed: Option<Committed> = None;
        let mut commits = 0u32;
        let mut at = offset;
        // Frames after the wal-index's last are not committed, whatever
        // their salts and checksums say: a commit that failed left them.
        let end = match reach {
            Reach::To(end, _) => end.min(len),
            _ => len,
        };
        while at + f.len() as u64 <= end {
            if let Err(e) = reader.read_exact(&mut f) {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    break;
                }
                return Err(io(e));
            }
            if (be32(&f[8..]), be32(&f[12..])) != header.salt {
                break; // a stale frame from before the last restart
            }
            let sum = checksum(header.big_endian, running, &f[..8]);
            let sum = checksum(header.big_endian, sum, &f[FRAME_HEADER..]);
            if sum != (be32(&f[16..]), be32(&f[20..])) {
                break; // stale, or still being written
            }
            running = sum;
            pending.insert(be32(&f), at + FRAME_HEADER as u64);
            at += f.len() as u64;
            let commit = be32(&f[4..]);
            if commit != 0 {
                let mut pages = committed.take().map(|c| c.0).unwrap_or_default();
                pages.append(&mut pending);
                committed = Some((pages, commit, at, running));
                commits = commits.wrapping_add(1);
            }
        }
        drop(reader);
        let Some((pages, commit, consumed_to, running)) = committed else {
            return Ok(None);
        };

        // Read the newest version of each committed page.
        let mut data = BTreeMap::new();
        let mut page = vec![0u8; size];
        for (pgno, offset) in pages {
            file.seek(SeekFrom::Start(offset)).map_err(io)?;
            file.read_exact(&mut page).map_err(io)?;
            data.insert(pgno, page.clone());
        }
        // Every read is done and nothing is consumed yet: a failure up to
        // here leaves the capture where it was, and the next call returns
        // these commits again ([`CaptureError::is_transient`]).
        #[cfg(feature = "fault-injection")]
        if crate::faults::take("capture") {
            return Err(io(std::io::Error::other("injected failure")));
        }
        Ok(Some((
            (data, commit, Some(header)),
            (consumed_to, running, commit),
            commits,
        )))
    }

    /// Moves the captured position over what [`Self::capture_to`] read.
    fn consume(
        &mut self,
        (data, commit, header): Scanned,
        (consumed_to, running, _): (u64, (u32, u32), u32),
    ) -> Changes {
        self.header = header;
        let pre_apply = self.db;
        let lock = lock_pgno(self.page_size);
        // The database shrank: pages past the end leave the checksum.
        while self.page_sums.len() > commit as usize {
            let old = self.page_sums.pop().unwrap_or(0);
            self.db = DbChecksum::from_value(self.db.value() ^ old);
        }
        self.page_sums.resize(commit as usize, 0);
        let mut out = BTreeMap::new();
        for (pgno, page) in data {
            if pgno == 0 || pgno > commit || pgno == lock {
                continue;
            }
            let i = pgno as usize - 1;
            let new = page_checksum(pgno, &page);
            self.db = DbChecksum::from_value(self.db.value() ^ self.page_sums[i] ^ new);
            self.page_sums[i] = new;
            out.insert(pgno, page);
        }
        self.offset = consumed_to;
        self.running = running;
        Changes {
            commit,
            page_size: self.page_size,
            pages: out,
            pre_apply,
            post_apply: self.db,
        }
    }

    /// Every page of the main file, which must be up to date (just
    /// checkpointed with nothing uncaptured). Fails if its checksum differs
    /// from the one the capture tracked: the capture missed something.
    ///
    /// The file is read once, page by page, and each page is checked
    /// before it is kept: what is shipped is what was verified, and memory
    /// holds the pages once, never a second copy of the whole file.
    pub fn snapshot(&self) -> Result<Changes, CaptureError> {
        let io = |source| CaptureError::Io {
            path: self.db_path.clone(),
            source,
        };
        let file = File::open(&self.db_path).map_err(io)?;
        let len = file.metadata().map_err(io)?.len();
        let size = self.page_size as usize;
        if size == 0 || len % size as u64 != 0 {
            return Err(CaptureError::Torn {
                len,
                page_size: self.page_size,
            });
        }
        if len / size as u64 != self.page_sums.len() as u64 {
            return Err(CaptureError::Lost(
                "the database differs from what was captured",
            ));
        }
        let mut reader = std::io::BufReader::with_capacity(size * 16, file);
        let lock = lock_pgno(self.page_size);
        let mut sum = DbChecksum::default();
        let mut pages = BTreeMap::new();
        for (i, &captured) in self.page_sums.iter().enumerate() {
            let mut page = vec![0u8; size];
            reader.read_exact(&mut page).map_err(io)?;
            let pgno = u32::try_from(i + 1).unwrap_or(u32::MAX);
            if pgno == lock {
                continue;
            }
            let found = page_checksum(pgno, &page);
            if found != captured {
                return Err(CaptureError::Lost("a page differs from what was captured"));
            }
            sum = DbChecksum::from_value(sum.value() ^ found);
            pages.insert(pgno, page);
        }
        if sum != self.db {
            return Err(CaptureError::Lost(
                "the database differs from what was captured",
            ));
        }
        Ok(Changes {
            commit: self.pages(),
            page_size: self.page_size,
            pages,
            pre_apply: DbChecksum::default(),
            post_apply: self.db,
        })
    }

    /// The snapshot as it was before it read the file once: one read to
    /// verify, a second to copy. Kept as the oracle the single read is
    /// tested against.
    #[cfg(test)]
    fn snapshot_two_reads(&self) -> Result<Changes, CaptureError> {
        let fresh = Self::start(&self.db_path, self.page_size)?;
        if fresh.db != self.db || fresh.page_sums.len() != self.page_sums.len() {
            return Err(CaptureError::Lost(
                "the database differs from what was captured",
            ));
        }
        let mut bytes = Vec::new();
        File::open(&self.db_path)
            .and_then(|mut f| f.read_to_end(&mut bytes))
            .map_err(|source| CaptureError::Io {
                path: self.db_path.clone(),
                source,
            })?;
        let lock = lock_pgno(self.page_size);
        let pages = bytes
            .chunks_exact(self.page_size as usize)
            .enumerate()
            .map(|(i, p)| (u32::try_from(i + 1).unwrap_or(u32::MAX), p.to_vec()))
            .filter(|(pgno, _)| *pgno != lock)
            .collect();
        Ok(Changes {
            commit: self.pages(),
            page_size: self.page_size,
            pages,
            pre_apply: DbChecksum::default(),
            post_apply: self.db,
        })
    }
}

/// Frames up to the last commit seen so far: the pages, the database size,
/// bytes consumed and the running checksum after them.
/// Pages of the transactions committed so far (page number -> offset of its
/// newest version), the database size, where they end, and the running
/// checksum there.
type Committed = (BTreeMap<u32, u64>, u32, u64, (u32, u32));
/// The newest version of each committed page, the database's size after the
/// last commit, and the log's header.
type Scanned = (BTreeMap<u32, Vec<u8>>, u32, Option<WalHeader>);

const GONE: &str = "commits left the log before they were captured";

fn be32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

fn parse_header(h: &[u8], page_size: u32) -> Result<WalHeader, CaptureError> {
    let big_endian = match be32(h) {
        MAGIC_LE => false,
        MAGIC_BE => true,
        _ => return Err(CaptureError::Lost("not a WAL file")),
    };
    // A page size of 65536 is stored as 1.
    let stored = be32(&h[8..]);
    let size = if stored == 1 { 65_536 } else { stored };
    if size != page_size {
        return Err(CaptureError::Lost("WAL page size differs"));
    }
    Ok(WalHeader {
        big_endian,
        salt: (be32(&h[16..]), be32(&h[20..])),
    })
}

/// SQLite's WAL checksum over `data` (a multiple of 8 bytes), continuing
/// from `(s0, s1)`.
fn checksum(big_endian: bool, (mut s0, mut s1): (u32, u32), data: &[u8]) -> (u32, u32) {
    for pair in data.as_chunks::<8>().0 {
        let word = |b: &[u8]| {
            let a = [b[0], b[1], b[2], b[3]];
            if big_endian {
                u32::from_be_bytes(a)
            } else {
                u32::from_le_bytes(a)
            }
        };
        s0 = s0.wrapping_add(word(&pair[..4])).wrapping_add(s1);
        s1 = s1.wrapping_add(word(&pair[4..])).wrapping_add(s0);
    }
    (s0, s1)
}

/// The page size a SQLite database file's header (its first 18 bytes)
/// states: 65536 is stored as 1.
pub(crate) fn db_page_size(header: &[u8; 18]) -> u32 {
    match u16::from_be_bytes([header[16], header[17]]) {
        1 => 65_536,
        n => u32::from(n),
    }
}

/// Builds a database file from a chain of LTX files, applying one file at a
/// time straight into the file: memory stays at one page (plus the file
/// being applied, compressed), whatever the database size, and the checksum
/// is updated page by page rather than recomputed.
///
/// Every file must carry checksums (a file without them could not be
/// checked against the chain), and no file may grow the database past
/// `max_bytes`.
pub struct Restorer {
    path: PathBuf,
    file: std::fs::File,
    page_size: u32,
    commit: u32,
    max_bytes: u64,
    db: DbChecksum,
    applied: usize,
    page: Vec<u8>,
    /// Set by a failed apply: the file and checksum are then half-updated,
    /// so nothing more may be applied.
    failed: bool,
}

impl std::fmt::Debug for Restorer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Restorer")
            .field("path", &self.path)
            .field("commit", &self.commit)
            .field("applied", &self.applied)
            .finish_non_exhaustive()
    }
}

impl Restorer {
    /// Creates `path` (which must not exist).
    ///
    /// # Errors
    /// The file exists or cannot be created.
    pub fn create(path: &Path, max_bytes: u64) -> Result<Self, RestoreError> {
        Self::create_with(path, max_bytes, std::fs::OpenOptions::new())
    }

    /// [`Restorer::create`], readable and writable by this account alone
    /// (0600 on Unix) from the moment the file exists.
    ///
    /// # Errors
    /// The file exists or cannot be created.
    pub fn create_private(path: &Path, max_bytes: u64) -> Result<Self, RestoreError> {
        #[allow(unused_mut)] // only Unix sets a mode
        let mut options = std::fs::OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        Self::create_with(path, max_bytes, options)
    }

    fn create_with(
        path: &Path,
        max_bytes: u64,
        mut options: std::fs::OpenOptions,
    ) -> Result<Self, RestoreError> {
        let file = options
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|source| RestoreError::Io {
                path: path.to_owned(),
                source,
            })?;
        Ok(Self {
            path: path.to_owned(),
            file,
            page_size: 0,
            commit: 0,
            max_bytes,
            db: DbChecksum::default(),
            applied: 0,
            page: Vec::new(),
            failed: false,
        })
    }

    /// Continue a verified raw replay on a private copy of a cached database.
    /// Recomputes every page checksum before accepting the cache. Never use
    /// this on a live actor database or a database with uncheckpointed WAL.
    pub fn resume(path: &Path, max_bytes: u64, expected: u64) -> Result<Self, RestoreError> {
        let io = |source| RestoreError::Io {
            path: path.to_owned(),
            source,
        };
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(io)?;
        let size = file.metadata().map_err(io)?.len();
        if size > max_bytes {
            return Err(RestoreError::Chain("cached database exceeds size cap"));
        }
        let mut header = [0u8; 18];
        file.read_exact(&mut header).map_err(io)?;
        let page_size = db_page_size(&header);
        if !(512..=65536).contains(&page_size)
            || !page_size.is_power_of_two()
            || !size.is_multiple_of(u64::from(page_size))
        {
            return Err(RestoreError::Chain("invalid cached database page size"));
        }
        let capture = WalCapture::start(path, page_size)
            .map_err(|_| RestoreError::Chain("invalid cached database"))?;
        if capture.checksum().value() != expected {
            return Err(RestoreError::Chain("cached database checksum mismatch"));
        }
        Ok(Self {
            path: path.to_owned(),
            file,
            page_size,
            commit: capture.pages(),
            max_bytes,
            db: capture.checksum(),
            applied: 1,
            page: vec![0; page_size as usize],
            failed: false,
        })
    }

    /// Applies an encoded LTX file, decoding it page by page.
    ///
    /// # Errors
    /// The file is invalid, does not follow the chain, or is too large.
    pub fn apply(&mut self, bytes: &[u8]) -> Result<(), RestoreError> {
        self.guarded(|r| r.apply_inner(bytes))
    }

    /// Runs one apply; a failure poisons the restorer.
    fn guarded(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<(), RestoreError>,
    ) -> Result<(), RestoreError> {
        if self.failed {
            return Err(RestoreError::Chain("an earlier file failed to apply"));
        }
        let result = f(self);
        self.failed = result.is_err();
        result
    }

    fn apply_inner(&mut self, bytes: &[u8]) -> Result<(), RestoreError> {
        // The header first: refuse a file before decompressing any of it.
        let header = bytes
            .get(..crate::ltx::HEADER_SIZE)
            .ok_or_else(|| RestoreError::Invalid("shorter than a header".into()))
            .and_then(|h| {
                crate::ltx::Header::decode(h).map_err(|e| RestoreError::Invalid(e.to_string()))
            })?;
        self.begin(&header)?;
        let trailer =
            match crate::ltx::visit(bytes, |_| Ok(()), |pgno, data| self.write_page(pgno, data)) {
                Ok((_, trailer)) => trailer,
                Err(crate::ltx::Visit::Ltx(e)) => return Err(RestoreError::Invalid(e.to_string())),
                Err(crate::ltx::Visit::Stopped(e)) => return Err(e),
            };
        self.end(trailer.post_apply_checksum)
    }

    /// Applies an already decoded file.
    ///
    /// # Errors
    /// As [`Self::apply`].
    pub fn apply_file(&mut self, file: &crate::ltx::File) -> Result<(), RestoreError> {
        self.guarded(|r| {
            r.begin(&file.header)?;
            for (pgno, data) in &file.pages {
                // A decoded file is checked by `ltx::decode`, but this one
                // may have been built by hand.
                if *pgno == 0 || *pgno > file.header.commit || data.len() != r.page.len() {
                    return Err(RestoreError::Invalid(format!("page {pgno} out of range")));
                }
                r.write_page(*pgno, data)?;
            }
            r.end(file.trailer.post_apply_checksum)
        })
    }

    /// Checks a file's header against the chain, and resizes the database
    /// to its page count.
    fn begin(&mut self, h: &crate::ltx::Header) -> Result<(), RestoreError> {
        if h.no_checksum() {
            // Our encoder never writes these; one in the bucket would skip
            // every chain check.
            return Err(RestoreError::Chain("file without checksums"));
        }
        if self.page_size == 0 {
            self.page_size = h.page_size;
            self.page = vec![0; h.page_size as usize];
        } else if h.page_size != self.page_size {
            return Err(RestoreError::Chain("page size changed"));
        }
        if u64::from(h.commit).saturating_mul(u64::from(h.page_size)) > self.max_bytes {
            return Err(RestoreError::TooLarge(self.max_bytes));
        }
        if self.applied > 0 && h.pre_apply_checksum != self.db.value() {
            return Err(RestoreError::Chain(
                "pre-apply checksum does not match the database",
            ));
        }
        // Pages the database grows into start out as zeros; pages it
        // shrinks away leave the checksum.
        if h.commit > self.commit {
            let zeros = vec![0u8; self.page_size as usize];
            for p in self.commit.saturating_add(1)..=h.commit {
                self.db.toggle(p, &zeros, self.page_size);
            }
        } else {
            for p in h.commit.saturating_add(1)..=self.commit {
                self.read_page(p)?;
                let page = std::mem::take(&mut self.page);
                self.db.toggle(p, &page, self.page_size);
                self.page = page;
            }
        }
        self.file
            .set_len(u64::from(h.commit) * u64::from(self.page_size))
            .map_err(|source| self.io(source))?;
        self.commit = h.commit;
        Ok(())
    }

    fn write_page(&mut self, pgno: u32, data: &[u8]) -> Result<(), RestoreError> {
        use std::io::{Seek, SeekFrom, Write};
        self.read_page(pgno)?;
        let old = std::mem::take(&mut self.page);
        self.db.toggle(pgno, &old, self.page_size);
        self.page = old;
        self.db.toggle(pgno, data, self.page_size);
        let at = u64::from(pgno - 1) * u64::from(self.page_size);
        self.file
            .seek(SeekFrom::Start(at))
            .and_then(|_| self.file.write_all(data))
            .map_err(|source| self.io(source))
    }

    /// Reads page `pgno` (within the current size) into `self.page`.
    fn read_page(&mut self, pgno: u32) -> Result<(), RestoreError> {
        use std::io::{Read, Seek, SeekFrom};
        let at = u64::from(pgno - 1) * u64::from(self.page_size);
        let mut page = std::mem::take(&mut self.page);
        let read = self
            .file
            .seek(SeekFrom::Start(at))
            .and_then(|_| self.file.read_exact(&mut page));
        self.page = page;
        read.map_err(|source| self.io(source))
    }

    /// Every file carries checksums (`begin` refuses others).
    fn end(&mut self, post_apply: u64) -> Result<(), RestoreError> {
        if post_apply != self.db.value() {
            return Err(RestoreError::Chain(
                "post-apply checksum does not match the pages",
            ));
        }
        self.applied += 1;
        Ok(())
    }

    /// The database checksum after the files applied so far.
    pub fn checksum(&self) -> DbChecksum {
        self.db
    }

    /// Syncs the file; returns the database checksum.
    ///
    /// # Errors
    /// Nothing was applied, or the sync failed.
    pub fn finish(self) -> Result<DbChecksum, RestoreError> {
        if self.applied == 0 {
            return Err(RestoreError::Chain("nothing to restore"));
        }
        self.file.sync_all().map_err(|source| RestoreError::Io {
            path: self.path.clone(),
            source,
        })?;
        Ok(self.db)
    }

    fn io(&self, source: std::io::Error) -> RestoreError {
        RestoreError::Io {
            path: self.path.clone(),
            source,
        }
    }
}

/// Why a restore failed. The actor must not run on a partial history.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    /// The files do not form one history.
    #[error("restore chain broken: {0}")]
    Chain(&'static str),
    /// A file is not valid LTX.
    #[error("invalid file: {0}")]
    Invalid(String),
    /// A file would grow the database past the size cap.
    #[error("the database would exceed {0} bytes")]
    TooLarge(u64),
    /// Writing the database failed.
    #[error("writing {path}: {source}")]
    Io {
        /// The file.
        path: PathBuf,
        /// The cause.
        #[source]
        source: std::io::Error,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_matches_sqlite_reference_shape() {
        // Two words: s0 = 0 + 1 + 0 = 1; s1 = 0 + 2 + 1 = 3 (little-endian).
        let data = [1, 0, 0, 0, 2, 0, 0, 0];
        assert_eq!(checksum(false, (0, 0), &data), (1, 3));
        let data = [0, 0, 0, 1, 0, 0, 0, 2];
        assert_eq!(checksum(true, (0, 0), &data), (1, 3));
    }

    #[cfg(unix)]
    #[test]
    #[allow(clippy::unwrap_used)] // test code
    fn a_private_restore_is_owner_only_when_created() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actor.db");
        let _restorer = Restorer::create_private(&path, 1 << 20).unwrap();
        // Read before anything else touches it: no chmod after the fact.
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}
