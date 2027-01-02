use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::guest_functions::{GuestStops, Look, WAL_UNREAD};
use crate::wal::{
    BoundaryChanges, BoundaryPlan, CaptureError, CaptureReader, Changes, WalBoundary, WalCapture,
};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

use crate::path::encode_segment;
use crate::{Rows, SqlError, SqlValue, StorageError};

// Conservative retained-result accounting, not an allocator/RSS measurement.
// Allow two machine words for allocation metadata/alignment per allocation.
const RESULT_ALLOCATION_OVERHEAD: usize = 2 * size_of::<usize>();
// Rows owns the two outer vectors, each with a possible heap allocation.
const RESULT_BASE_OVERHEAD: usize = size_of::<Rows>() + 2 * RESULT_ALLOCATION_OVERHEAD;
// The row index grows explicitly from one slot by doubling (see query), so
// charge two Vec headers per row to cover spare capacity, plus its allocation.
const RESULT_ROW_OVERHEAD: usize = 2 * size_of::<Vec<SqlValue>>() + RESULT_ALLOCATION_OVERHEAD;
// Row/column vectors reserve their exact width. SqlValue already includes the
// discriminant and inline scalar or String/Vec header; payloads are additional.
const RESULT_CELL_OVERHEAD: usize = size_of::<SqlValue>() + RESULT_ALLOCATION_OVERHEAD;
const RESULT_COLUMN_OVERHEAD: usize = size_of::<String>() + RESULT_ALLOCATION_OVERHEAD;

/// Storage settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageConfig {
    /// Root data directory; databases live under it, where the server's
    /// [`StateDir`] says (`<data_dir>/state/<tenant>/<app>/actors/`).
    pub data_dir: PathBuf,
    /// Size cap per database, in bytes (default: 1 GiB).
    pub max_db_bytes: u64,
    /// Longest a guest statement may run before it is interrupted (the
    /// event's wall-clock limit is the natural value), counted from the
    /// statement's own start. When its event is cut, it is stopped before
    /// that ([`ActorDb::statement_cut`]).
    pub max_statement_time: Duration,
    /// Largest text or blob value (SQLite's `SQLITE_LIMIT_LENGTH`).
    pub max_value_bytes: usize,
    /// Largest one guest statement call may be, its SQL and parameters
    /// together (default: [`DEFAULT_MAX_CALL_BYTES`]), counted as
    /// [`call_bytes`] does. A call past it is refused with
    /// `quota-exceeded` before it is prepared. The runtime's host-call
    /// limit sits above it, so such a call reaches this check instead of
    /// trapping.
    pub max_call_bytes: usize,
    /// Largest result a `query` may return, all rows together (default: 16 MiB).
    /// Counts text/blob payloads, column names once, and conservative overhead
    /// for the result, rows, cells, allocations and vector spare capacity.
    pub max_result_bytes: usize,
    /// Largest the write-ahead log may grow between two captures (while
    /// replicating, committed pages stay in it until the host captures them
    /// after the event). Past it, statements that write are refused until
    /// the next capture; reads and transaction control still run.
    pub max_wal_bytes: u64,
    /// CPU time one event's guest statements may use together (SQLite runs
    /// in the host, outside the guest's own CPU budget). Past it, the
    /// running statement is stopped and later ones refused until
    /// [`ActorDb::end_event`].
    pub max_sql_cpu_per_event: Duration,
    /// SQLite's heap for the whole process, temporary data included
    /// (`PRAGMA hard_heap_limit`; default [`DEFAULT_SQLITE_HEAP_BYTES`]).
    /// Past it an allocation fails, and the statement with it
    /// (`quota-exceeded`). Set at the first open, and only ever lowered
    /// after: the lowest value any open asked for wins. At least
    /// [`MIN_SQLITE_HEAP_BYTES`]; 0 is read as the minimum (SQLite reads 0
    /// as no cap).
    pub sqlite_heap_bytes: u64,
    /// The turns that the app's long guest statements take, shared by every
    /// database opened with this configuration or a clone of it.
    pub long_turns: crate::LongTurns,
}

/// [`StorageConfig::sqlite_heap_bytes`] by default: room for the default
/// 1,000 resident actors' page caches (about 2 MiB each) and for
/// statements holding 16 MiB values and sorting in memory
/// (`temp_store = MEMORY`).
pub const DEFAULT_SQLITE_HEAP_BYTES: u64 = 4 << 30;

/// [`StorageConfig::max_call_bytes`] by default: two values of the
/// default 16 MiB cap less a little, so two 15 MiB blobs bind in one
/// statement.
pub const DEFAULT_MAX_CALL_BYTES: usize = 32 << 20;

/// What one guest statement call weighs against
/// [`StorageConfig::max_call_bytes`]: its SQL, a slot per parameter, and
/// each text or blob parameter's bytes.
pub fn call_bytes(sql: &str, params: &[SqlValue]) -> usize {
    params.iter().fold(
        sql.len()
            .saturating_add(params.len().saturating_mul(std::mem::size_of::<SqlValue>())),
        |total, value| match value {
            SqlValue::Text(t) => total.saturating_add(t.len()),
            SqlValue::Blob(b) => total.saturating_add(b.len()),
            SqlValue::Null | SqlValue::Integer(_) | SqlValue::Real(_) => total,
        },
    )
}

/// The lowest [`StorageConfig::sqlite_heap_bytes`]: a few statements on
/// 16 MiB values.
pub const MIN_SQLITE_HEAP_BYTES: u64 = 64 << 20;

impl StorageConfig {
    /// Defaults with the given data directory.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            max_db_bytes: 1024 * 1024 * 1024,
            max_statement_time: Duration::from_secs(30),
            max_value_bytes: 16 * 1024 * 1024,
            max_call_bytes: DEFAULT_MAX_CALL_BYTES,
            max_result_bytes: 16 * 1024 * 1024,
            max_wal_bytes: 256 * 1024 * 1024,
            max_sql_cpu_per_event: Duration::from_secs(2),
            long_turns: crate::LongTurns::default(),
            sqlite_heap_bytes: DEFAULT_SQLITE_HEAP_BYTES,
        }
    }
}

/// What a scan for pending alarms found.
#[derive(Debug, Default)]
pub struct PendingAlarms {
    /// `(tenant, class, name, at_ms)` of every actor with a pending alarm.
    pub found: Vec<(String, String, String, u64)>,
    /// Databases that could not be read, each with why.
    pub skipped: Vec<StorageError>,
}

/// Where one root's actor databases live under the data directory, and
/// the tenant every one records as part of its address. Given by the
/// server, which knows the layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateDir {
    /// The folder of the databases, each at `<class>/<name>.db` in it,
    /// relative to the data directory.
    pub dir: PathBuf,
    /// Scratch space, relative to the data directory.
    pub scratch: PathBuf,
    /// The tenant of every actor in it.
    pub tenant: String,
}

/// Opens and deletes actor databases.
#[derive(Debug, Clone)]
pub struct Storage {
    sql_ns: Option<Arc<AtomicU64>>,
    config: StorageConfig,
    /// Where this root's databases live.
    state: StateDir,
    /// Open connections per database file.
    open: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, usize>>>,
    /// The files that a scan reads or a removal takes away ([`Self::alone`]).
    alone: Arc<std::sync::Mutex<std::collections::HashSet<PathBuf>>>,
}

/// Keeps the start's scan for alarms and the removal of a local copy apart, on one database
/// file, until dropped ([`Storage::alone`]).
#[derive(Debug)]
pub struct Alone {
    path: PathBuf,
    held: Arc<std::sync::Mutex<std::collections::HashSet<PathBuf>>>,
}

impl Drop for Alone {
    fn drop(&mut self) {
        let mut held = self.held.lock().unwrap_or_else(|p| p.into_inner());
        held.remove(&self.path);
    }
}

/// Counts one open connection to a database file until dropped.
#[derive(Debug)]
struct OpenGuard {
    path: PathBuf,
    open: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, usize>>>,
}

impl Drop for OpenGuard {
    fn drop(&mut self) {
        let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(n) = open.get_mut(&self.path) {
            *n -= 1;
            if *n == 0 {
                open.remove(&self.path);
            }
        }
    }
}

impl Storage {
    /// The settings.
    #[must_use]
    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    /// Opens databases in `state.dir` under `config.data_dir` (created on
    /// first open).
    pub fn new(config: StorageConfig, state: StateDir) -> Self {
        Self {
            config,
            state,
            open: Arc::default(),
            alone: Arc::default(),
            sql_ns: None,
        }
    }

    /// Add time charged to guest SQL in databases opened here, in nanoseconds.
    #[must_use]
    pub fn with_sql_counter(mut self, total: Arc<AtomicU64>) -> Self {
        self.sql_ns = Some(total);
        self
    }

    /// Where this root's databases live.
    #[must_use]
    pub fn state(&self) -> &StateDir {
        &self.state
    }

    /// Whether any connection to this database file is still open (a
    /// cancelled call may still be closing one on a blocking thread). The
    /// file must not be replaced until it is not.
    pub fn is_open(&self, path: &Path) -> bool {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(path)
    }

    /// Takes the database file `path` for the start's scan for alarms, or for the removal of
    /// a copy that nobody needs; `None`: the other has it.
    ///
    /// The scan opens a file that no actor has open, and SQLite goes by names: it opens the
    /// WAL and the shared memory by theirs after the database, and removes them by theirs as
    /// it closes. It looks first whether the database was moved away, which leaves a moment.
    /// Were the file removed and restored in one, the names would be those of a database that
    /// an actor writes to.
    #[must_use]
    pub fn alone(&self, path: &Path) -> Option<Alone> {
        let mut held = self.alone.lock().unwrap_or_else(|p| p.into_inner());
        held.insert(path.to_owned()).then(|| Alone {
            path: path.to_owned(),
            held: Arc::clone(&self.alone),
        })
    }

    /// Scratch space under the data directory.
    #[must_use]
    pub fn scratch_dir(&self) -> PathBuf {
        self.config.data_dir.join(&self.state.scratch)
    }

    /// The database file for an actor.
    pub fn db_path(&self, class: &str, name: &str) -> PathBuf {
        self.config
            .data_dir
            .join(&self.state.dir)
            .join(encode_segment(class))
            .join(format!("{}.db", encode_segment(name)))
    }

    /// Creates the directory of an actor's database if needed and makes
    /// it durable up to the data directory
    /// ([`crate::files::create_dir_all_synced`]): before a restore puts
    /// the actor's file there.
    pub fn prepare_dir(&self, class: &str, name: &str) -> Result<(), StorageError> {
        match self.db_path(class, name).parent() {
            Some(dir) => crate::files::create_dir_all_synced(dir, &self.config.data_dir),
            None => Ok(()),
        }
    }

    /// Opens (creating if needed) an actor's database.
    pub fn open(&self, class: &str, name: &str) -> Result<ActorDb, StorageError> {
        #[cfg(feature = "fault-injection")]
        crate::faults::pause("open");
        let path = self.db_path(class, name);
        if let Some(dir) = path.parent() {
            crate::files::create_dir_all_synced(dir, &self.config.data_dir)?;
        }
        let mut db = open_retrying(&path, &self.config)?;
        db.sql_ns = self.sql_ns.clone();
        *self
            .open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(path.clone())
            .or_insert(0) += 1;
        db.open_guard = Some(OpenGuard {
            path: path.clone(),
            open: Arc::clone(&self.open),
        });
        // Record the address inside the database: file names of long names
        // are hashed, so scans need it to know which actor a file belongs to.
        // A database that records another address is refused, never
        // rewritten (#648): the rewrite would be a local commit no segment
        // holds, after which the actor refuses every write as ahead of the
        // bucket. The connection closes on the way out.
        let address = format!("{}/{class}/{name}", self.state.tenant);
        let recorded = db.meta(ADDRESS_KEY).map_err(|e| StorageError::Meta {
            path: path.clone(),
            source: e,
        })?;
        match recorded {
            Some(recorded) if recorded == address => {}
            Some(recorded) => {
                return Err(StorageError::Address {
                    path,
                    recorded,
                    expected: address,
                });
            }
            None => db
                .set_meta(ADDRESS_KEY, &address)
                .map_err(|e| StorageError::Meta { path, source: e })?,
        }
        Ok(db)
    }

    /// Every actor with a pending alarm. Opens each database of this root
    /// ([`StateDir::dir`]); run at startup. A database that cannot be read is
    /// reported in [`PendingAlarms::skipped`], and the scan goes on: one
    /// broken file must not cost every other actor its alarm.
    pub fn pending_alarms(&self) -> Result<PendingAlarms, StorageError> {
        let mut found = Vec::new();
        let mut skipped = Vec::new();
        let root = self.config.data_dir.join(&self.state.dir);
        for file in db_files(&root)? {
            // A removal takes a few file operations.
            let _alone = loop {
                match self.alone(&file) {
                    Some(alone) => break alone,
                    None => std::thread::sleep(Duration::from_millis(2)),
                }
            };
            match Self::alarm_of(&file, &self.config) {
                Ok(Some(alarm)) => found.push(alarm),
                Ok(None) => {}
                Err(e) => skipped.push(e),
            }
        }
        #[cfg(feature = "fault-injection")]
        crate::faults::pause("alarm_scan_read");
        Ok(PendingAlarms { found, skipped })
    }

    /// One database's pending alarm, if it has one.
    fn alarm_of(
        file: &Path,
        config: &StorageConfig,
    ) -> Result<Option<(String, String, String, u64)>, StorageError> {
        // Never made here: it may have gone since the folder was listed.
        let mut db = match ActorDb::open_with(file, config, false) {
            Err(_) if !file.exists() => return Ok(None),
            opened => opened?,
        };
        #[cfg(feature = "fault-injection")]
        crate::faults::pause("alarm_scan");
        let meta_err = |source| StorageError::Meta {
            path: file.to_owned(),
            source,
        };
        let (Some(address), Some(at)) = (
            db.meta(ADDRESS_KEY).map_err(meta_err)?,
            db.alarm().map_err(meta_err)?,
        ) else {
            return Ok(None);
        };
        let mut parts = address.splitn(3, '/');
        Ok(match (parts.next(), parts.next(), parts.next()) {
            (Some(t), Some(c), Some(n)) => Some((t.to_owned(), c.to_owned(), n.to_owned(), at)),
            _ => None,
        })
    }

    /// Removes an actor's local files: the database, its WAL and shared
    /// memory, and every file kept beside it (see [`crate::files`]). The
    /// database must not be open.
    pub fn delete(&self, class: &str, name: &str) -> Result<(), StorageError> {
        self.remove_files(class, name, false)
    }

    /// Like [`Self::delete`], and durable: the directory is fsynced once
    /// the files are gone (`delete-self-durable` on a single node, ADR
    /// 0028).
    pub fn delete_durably(&self, class: &str, name: &str) -> Result<(), StorageError> {
        self.remove_files(class, name, true)
    }

    fn remove_files(&self, class: &str, name: &str, sync: bool) -> Result<(), StorageError> {
        let path = self.db_path(class, name);
        #[cfg(feature = "fault-injection")]
        if crate::faults::take("delete") {
            return Err(StorageError::Io {
                path,
                source: std::io::Error::other("injected failure"),
            });
        }
        // The whole set, the database last (see `files::DELETE_ORDER`).
        crate::files::ActorFiles::new(path).delete(sync)
    }
}

/// Meta key holding `tenant/class/name`.
const ADDRESS_KEY: &str = "address";

/// Meta key holding the database's format: the forms of the host's tables
/// and keys in it. Written when the database is created; a database
/// without it (created before 0.14) is format 1. An open refuses a number
/// above [`DB_FORMAT`], or a value that is not a number, rather than read
/// a form it does not know as its own.
pub const DB_FORMAT_KEY: &str = "format";

/// The database format this build writes and reads.
pub const DB_FORMAT: u32 = 1;

/// `*.db` files at `<root>/<class>/`.
fn db_files(root: &Path) -> Result<Vec<PathBuf>, StorageError> {
    let read = |dir: &Path| -> Result<Vec<PathBuf>, StorageError> {
        match std::fs::read_dir(dir) {
            Ok(entries) => Ok(entries.filter_map(Result::ok).map(|e| e.path()).collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(source) => Err(StorageError::Io {
                path: dir.to_owned(),
                source,
            }),
        }
    };
    let mut files = Vec::new();
    for class in read(root)?.into_iter().filter(|p| p.is_dir()) {
        files.extend(
            read(&class)?
                .into_iter()
                .filter(|p| p.extension().is_some_and(|e| e == "db")),
        );
    }
    files.sort();
    Ok(files)
}

/// Lifetime token owned by the server's batched hold. Keep it alive until a
/// `Flushed` or `GaveUp` barrier, including while a captured segment is in
/// flight. Dropping it permits connection teardown, not reuse of lost changes.
/// Storage cannot determine acknowledgement; the server owns that decision.
/// In a containing struct, declare `ActorDb` BEFORE `CaptureHold`: Rust drops
/// fields in declaration order, so the database checks the still-live hold.
/// On give-up, explicitly drop the hold first; on success call
/// `finish_batched_capture` after the acknowledgement barrier.
#[derive(Debug, Default)]
pub struct CaptureHold(Arc<()>);

/// One actor's open database. Not `Sync`: owned by the actor's task.
#[derive(Debug)]
pub struct ActorDb {
    conn: Connection,
    path: PathBuf,
    /// Set while the host runs its own statements, which bypass the sandbox.
    internal: Arc<AtomicBool>,
    /// Set by the authorizer when a guest statement it is preparing is a
    /// `COMMIT` (or `END`).
    commit_seen: Arc<AtomicBool>,
    /// Set by the authorizer when a guest statement it is preparing controls
    /// a transaction (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`,
    /// `RELEASE`).
    tx_seen: Arc<AtomicBool>,
    /// Set by the authorizer when a guest statement it is preparing is a
    /// `ROLLBACK` (of the whole transaction).
    rollback_seen: Arc<AtomicBool>,
    /// Set by the authorizer when a guest statement it is preparing changes
    /// the schema (creates or alters something).
    ddl_seen: Arc<AtomicBool>,
    /// While a guest statement that writes runs during capture, the WAL's
    /// cap, checked by the progress handler (0: none).
    wal_cap: Arc<AtomicU64>,
    /// Set by the progress handler when it stopped a statement for the WAL.
    wal_stopped: Arc<AtomicBool>,
    /// `synchronous` is FULL from an `exec-durable` whose restore to NORMAL
    /// failed: `end_event` restores it.
    sync_full: bool,
    /// A statement failed inside an explicit transaction and SQLite rolled
    /// the transaction back: every later statement of the event is refused,
    /// rather than each committing alone, until `end_event`.
    transaction_aborted: bool,
    /// The committed alarm row, once read: [`Self::alarm`] asks SQLite again
    /// only after a change. Only [`Self::set_alarm`] and [`Self::clear_alarm`]
    /// change the row (the guest's SQL cannot), and both forget it first.
    committed_alarm: Option<Option<u64>>,
    /// When the running guest statement must stop (`clock_ms`; 0: none).
    deadline: Arc<AtomicU64>,
    max_statement_time: Duration,
    max_call_bytes: usize,
    max_result_bytes: usize,
    max_wal_bytes: u64,
    /// SQL CPU time this event, and the budget for it.
    sql_ns: Option<Arc<AtomicU64>>,
    sql_cpu_used: Duration,
    /// Whether the last event's was past [`crate::turns::LONG_AFTER`].
    was_long: bool,
    max_sql_cpu: Duration,
    /// What stops the guest's statements: the CPU deadline of the running
    /// one, and a cut ([`StatementCut`]).
    guest_stops: Arc<GuestStops>,
    /// Change capture for replication, once started. Shared with the readers of a batched
    /// hold ([`CaptureReader`]): whoever captures, checkpoints or restarts it has its lock,
    /// so no capture reads a log that is checkpointed under it.
    capture: Option<Arc<Mutex<WalCapture>>>,
    /// The WAL of [`Self::capture`], for what a guest's statement asks: never the lock.
    capture_wal: Option<Arc<Path>>,
    /// A checkpoint was blocked (a reader still on the WAL) after moving
    /// every frame, all of them captured, into the main file. SQLite then
    /// restarts the WAL at the next write once the reader leaves, which
    /// loses nothing: the next capture starts over on the new WAL.
    wal_restart_ok: bool,
    /// The last checkpoint was blocked by a reader: later ones try without
    /// waiting out the busy timeout, until one succeeds.
    checkpoint_blocked: bool,
    /// Checkpoints after a capture that failed for another reason than a
    /// reader (an I/O error, say): the changes were returned anyway.
    failed_checkpoints: u64,
    batch_hold: Option<std::sync::Weak<()>>,
    segment_byte_cap: u64,
    /// Last, so it is released after the connection has closed.
    open_guard: Option<OpenGuard>,
}

/// A guest's statement, from before it waits for a turn: at its end, a panic
/// included, its limits are off, and its event's turn may go to another.
struct Running<'a> {
    stops: &'a GuestStops,
    deadline: &'a AtomicU64,
    wal_cap: &'a AtomicU64,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        // After a panic it may still be in the line for one.
        if std::thread::panicking() {
            self.stops.end_turn();
        } else {
            self.stops.pause_turn();
        }
        self.stops.cpu_deadline.store(0, Ordering::Relaxed);
        self.deadline.store(0, Ordering::Relaxed);
        self.wal_cap.store(0, Ordering::Relaxed);
    }
}

impl Drop for ActorDb {
    fn drop(&mut self) {
        // SQLite rolls back what is still open as the last step of a close,
        // after it freed what the hook owns: without this, it would call
        // the hook on freed memory.
        let _ = self.conn.rollback_hook(None::<fn()>);
        let held = self
            .batch_hold
            .as_ref()
            .is_some_and(|h| h.strong_count() != 0);
        // Before the connection closes under a hold that lives: a capture
        // that runs ends first, and none begins.
        let clean = !held
            || self
                .locked()
                .is_none_or(|c| matches!(c.has_uncaptured_commits(), Ok(false)));
        if held {
            if let Some(mut capture) = self.locked() {
                capture.end_reader();
            }
        } else if let Some(mut capture) = self.capture.as_ref().and_then(try_lock) {
            // The hold is over: a capture that still reads gets nothing from it
            // (it looks at the hold once more after its last read), so a close
            // on a thread of the runtime does not wait for its disk.
            capture.end_reader();
        }
        // Do not double-panic during unwinding. NO_CKPT_ON_CLOSE still keeps
        // the WAL in place; a failed hold must be restored from its head.
        if !std::thread::panicking() {
            debug_assert!(
                clean,
                "ActorDb dropped with uncaptured commits while its hold lives"
            );
        }
    }
}

/// The capture, whatever became of a thread that had it: its position moves in one step,
/// after its last read.
fn lock(capture: &Arc<Mutex<WalCapture>>) -> MutexGuard<'_, WalCapture> {
    capture
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// [`lock`], without waiting: `None` while another thread has the capture.
fn try_lock(capture: &Arc<Mutex<WalCapture>>) -> Option<MutexGuard<'_, WalCapture>> {
    match capture.try_lock() {
        Ok(capture) => Some(capture),
        Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}

/// Refuses a statement that may write while the WAL is full. Transaction
/// control counts as read-only, so a guest can still commit or roll back.
fn refuse_writes_if(
    wal_full: impl FnOnce() -> bool,
    why: WalFull,
    stmt: &rusqlite::Statement<'_>,
) -> Result<(), SqlError> {
    if !stmt.readonly() && wal_full() {
        return Err(wal_full_error(why));
    }
    Ok(())
}

/// Why the write-ahead log would be full.
#[derive(Debug, Clone, Copy)]
enum WalFull {
    /// Batched capture has not drained it yet.
    Batched,
    /// Another connection reads the database, so it cannot be emptied.
    CheckpointBlocked,
    /// This event wrote too much.
    Writes,
}

fn wal_full_error(why: WalFull) -> SqlError {
    SqlError::new(
        crate::SqlErrorKind::QuotaExceeded,
        match why {
            WalFull::Batched => {
                "the write-ahead log is full; hold new events until batched capture drains and checkpoints"
            }
            WalFull::CheckpointBlocked => {
                "the write-ahead log is full: another connection is reading the database, \
                 so the log cannot be emptied; writes resume once it stops"
            }
            WalFull::Writes => {
                "too many writes in one event: the write-ahead log is full until the \
                 event ends; split the work across events"
            }
        },
    )
}

/// What the authorizer notes of a guest statement as SQLite prepares it.
#[derive(Debug, Clone)]
struct Seen {
    commit: Arc<AtomicBool>,
    tx: Arc<AtomicBool>,
    rollback: Arc<AtomicBool>,
    ddl: Arc<AtomicBool>,
}

impl Seen {
    fn any(&self) -> bool {
        [&self.commit, &self.tx, &self.rollback, &self.ddl]
            .iter()
            .any(|seen| seen.load(Ordering::Relaxed))
    }
}

/// The longest guest statement that is kept prepared.
const KEPT_SQL_BYTES: usize = 1024;

/// The most memory that a guest statement kept prepared takes: a short text
/// over views may stand for a large program. With how many the connection
/// keeps (rusqlite's sixteen, the host's own among them), it bounds what an
/// actor at rest holds of SQLite's memory, which all apps share. A plain
/// statement takes some 4 KiB.
const KEPT_BYTES: i32 = 16 << 10;

/// The statements that the host keeps prepared for itself. None starts as a
/// guest's that is kept does ([`keepable`]), so neither is ever the other's.
const HOST_KEPT: [&str; 4] = [
    "SAVEPOINT _wasmkeep_returning",
    "ROLLBACK TO _wasmkeep_returning",
    "RELEASE _wasmkeep_returning",
    "ROLLBACK",
];

/// Whether a guest statement with this text may be kept prepared for the
/// next time it comes: a short one that starts as a `SELECT`, an `INSERT`,
/// an `UPDATE` or a `DELETE`. Those control no transaction and change no
/// schema, so the authorizer notes nothing of them that a later run, which
/// does not ask it, would miss. The spaces around it are dropped before it
/// is prepared: only what SQLite takes for one anywhere may be there.
fn keepable(sql: &str) -> bool {
    let text = sql.trim_matches([' ', '\t', '\n', '\x0c', '\r']);
    let word = text
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();
    sql.len() <= KEPT_SQL_BYTES
        && text.trim() == text
        && ["SELECT", "INSERT", "UPDATE", "DELETE"]
            .iter()
            .any(|plain| plain.eq_ignore_ascii_case(word))
}

/// How many of the guest's last texts are known.
const KNOWN_TEXTS: usize = 32;

/// The guest's last [`keepable`] texts, to keep prepared only what comes
/// again and can be used again. What is to be kept takes SQLite twice as long
/// to prepare, since it may take none of its memory from the connection's
/// own: lost on a text that comes once, as where an app writes its values
/// into it, and each time on one that SQLite prepares again for the values
/// bound to it, as it does for `LIMIT ?1`.
///
/// Each is a hash, its lowest bit set for one that is not worth keeping. Two
/// texts with the same are only kept, or not, for each other's sake.
#[derive(Debug, Default)]
pub(crate) struct Texts {
    known: [AtomicU64; KNOWN_TEXTS],
    /// How many came so far: the next takes the place of the oldest.
    came: AtomicU64,
}

impl Texts {
    fn hash(sql: &str) -> u64 {
        use std::hash::{Hash as _, Hasher as _};
        let mut hasher = std::hash::DefaultHasher::new();
        sql.hash(&mut hasher);
        // Never 0, which is the place of none.
        hasher.finish() & !1 | 2
    }

    /// Whether `hash` came before and is worth keeping. It has come now.
    fn again(&self, hash: u64) -> bool {
        for known in &self.known {
            let known = known.load(Ordering::Relaxed);
            if known & !1 == hash {
                return known == hash;
            }
        }
        let at = self.came.fetch_add(1, Ordering::Relaxed) as usize % KNOWN_TEXTS;
        self.known[at].store(hash, Ordering::Relaxed);
        false
    }

    /// `hash` is not worth keeping.
    fn not_worth_it(&self, hash: u64) {
        for known in &self.known {
            if known.load(Ordering::Relaxed) == hash {
                known.store(hash | 1, Ordering::Relaxed);
            }
        }
    }
}

/// One of [`HOST_KEPT`], kept prepared. Preparing it undoes nothing: what is
/// kept of the guest's stays.
fn host_kept<'c>(
    conn: &'c Connection,
    stops: &GuestStops,
    sql: &'static str,
) -> rusqlite::Result<rusqlite::CachedStatement<'c>> {
    let stale = stops.kept_stale.load(Ordering::Relaxed);
    let stmt = conn.prepare_cached(sql);
    stops.kept_stale.store(stale, Ordering::Relaxed);
    stmt
}

/// A guest statement, prepared for one call.
///
/// A [`keepable`] one that came before ([`Texts`]) is kept for the next call
/// if it ran to its end
/// ([`Self::ran`]), the authorizer noted nothing of it, nothing was prepared
/// or undone meanwhile that can change the schema
/// ([`GuestStops::kept_stale`]), SQLite did not prepare it again by itself,
/// and it is small ([`KEPT_BYTES`]). Any other is dropped, with what was
/// bound to it and wherever it stopped.
struct GuestStatement<'c> {
    stmt: Prepared<'c>,
    stops: &'c GuestStops,
    plain: bool,
    ran: bool,
    /// Its text's, if it may be kept.
    hash: u64,
}

enum Prepared<'c> {
    Once(rusqlite::Statement<'c>),
    /// Taken from what is kept, or new. `None` once dropped.
    Kept(Option<rusqlite::CachedStatement<'c>>),
}

/// Whether SQLite prepared `stmt` again by itself since the host did: the
/// schema changed under it, or a value bound to it may change its plan.
fn prepared_again(stmt: &rusqlite::Statement<'_>) -> bool {
    stmt.get_status(rusqlite::StatementStatus::RePrepare) != 0
}

impl<'c> GuestStatement<'c> {
    /// The statement ran to its end, without an error.
    fn ran(&mut self) {
        self.ran = true;
    }

    /// Whether it was prepared for this call.
    fn first_run(&self) -> bool {
        self.get_status(rusqlite::StatementStatus::Run) <= 1
    }

    /// Whether it may be kept for its size. Asked after its first run alone:
    /// SQLite adds it up each time, and only preparing it changes it.
    fn small(&self) -> bool {
        !self.first_run() || self.get_status(rusqlite::StatementStatus::MemUsed) <= KEPT_BYTES
    }
}

impl<'c> std::ops::Deref for GuestStatement<'c> {
    type Target = rusqlite::Statement<'c>;

    fn deref(&self) -> &Self::Target {
        match &self.stmt {
            Prepared::Once(stmt) => stmt,
            Prepared::Kept(Some(stmt)) => stmt,
            Prepared::Kept(None) => unreachable!("taken as it is dropped"),
        }
    }
}

impl std::ops::DerefMut for GuestStatement<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match &mut self.stmt {
            Prepared::Once(stmt) => stmt,
            Prepared::Kept(Some(stmt)) => stmt,
            Prepared::Kept(None) => unreachable!("taken as it is dropped"),
        }
    }
}

impl Drop for GuestStatement<'_> {
    fn drop(&mut self) {
        let mut keep = false;
        if matches!(self.stmt, Prepared::Kept(_))
            && self.ran
            && self.plain
            && !self.stops.kept_stale.load(Ordering::Relaxed)
        {
            keep = !prepared_again(self) && self.small();
            // So it will be the next time. Not so for one that was kept: the
            // schema changed under it.
            if !keep && self.first_run() {
                self.stops.texts.not_worth_it(self.hash);
            }
        }
        if let Prepared::Kept(stmt) = &mut self.stmt
            && let Some(stmt) = stmt.take()
            && !keep
        {
            stmt.discard();
        }
    }
}

/// Prepares a guest statement for one call. Without memory for it, what is
/// kept is given back first: that takes none from a statement that runs.
fn prepare_once<'c>(
    conn: &'c Connection,
    sql: &str,
    stops: &GuestStops,
) -> rusqlite::Result<rusqlite::Statement<'c>> {
    match stops.prepares(|| conn.prepare(sql)) {
        Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory) => {
            conn.flush_prepared_statement_cache();
            stops.prepares(|| conn.prepare(sql))
        }
        prepared => prepared,
    }
}

/// Prepares a guest statement. Schema changes that name the reserved prefix
/// anywhere (a foreign key to a host table, a rename onto a reserved name)
/// are refused: the authorizer sees neither foreign key parents nor rename
/// targets, so the statement's text is checked.
fn prepare_guest<'c>(
    conn: &'c Connection,
    sql: &str,
    seen: &Seen,
    stops: &'c GuestStops,
) -> Result<GuestStatement<'c>, SqlError> {
    seen.ddl.store(false, Ordering::Relaxed);
    let hash = if keepable(sql) { Texts::hash(sql) } else { 0 };
    let stmt = if hash != 0 && stops.texts.again(hash) {
        // A kept one is not prepared: all that the authorizer would note of
        // it is as if it had been, and noted nothing.
        seen.commit.store(false, Ordering::Relaxed);
        seen.tx.store(false, Ordering::Relaxed);
        seen.rollback.store(false, Ordering::Relaxed);
        // None outlives what may have changed the schema, or made SQLite
        // prepare it again by itself, where the authorizer does not look.
        if stops.kept_stale.swap(false, Ordering::Relaxed) {
            conn.flush_prepared_statement_cache();
        }
        match stops.prepares(|| conn.prepare_cached(sql)) {
            Ok(stmt) => Prepared::Kept(Some(stmt)),
            // As if none were kept: it was prepared without the spaces around
            // it, and with them it may be no error, or one at another place.
            Err(_) => Prepared::Once(prepare_once(conn, sql, stops)?),
        }
    } else {
        Prepared::Once(prepare_once(conn, sql, stops)?)
    };
    let stmt = GuestStatement {
        stmt,
        stops,
        // Noted as it was prepared, just now: it is for this call alone.
        plain: !seen.any(),
        ran: false,
        hash,
    };
    if seen.ddl.load(Ordering::Relaxed) && (names_reserved(sql) || renames_onto_bare(sql)) {
        return Err(SqlError::new(
            crate::SqlErrorKind::NotAllowed,
            "_wasmkeep and names starting with _wasmkeep_ are reserved for the host; a \
             schema change may not name one",
        ));
    }
    Ok(stmt)
}

/// Whether an identifier in `sql` starts with the reserved prefix (in any
/// case; quoted or not). A name that only contains it is the guest's.
fn names_reserved(sql: &str) -> bool {
    identifiers_starting(sql, RESERVED_PREFIX).next().is_some()
}

/// The longest text read as a [`is_rollback`]: room for the comment that a
/// library adds to each statement.
const ROLLBACK_BYTES: usize = 256;

/// Whether `sql` is a `ROLLBACK` of the whole transaction, `TRANSACTION` and
/// its name after it or not. Read from the text: once an event's transaction
/// is lost, none of the guest's SQL is prepared any more. This runs under none
/// of the guest's limits, so a text that is long, or has a quoted name, is
/// not one: it gets the answer of any other statement then.
fn is_rollback(sql: &str) -> bool {
    if sql.len() > ROLLBACK_BYTES {
        return false;
    }
    let mut rest = sql;
    if !next_word(&mut rest).eq_ignore_ascii_case("ROLLBACK") {
        return false;
    }
    let mut word = next_word(&mut rest);
    if word.eq_ignore_ascii_case("TRANSACTION") {
        word = next_word(&mut rest);
        let is_name = word.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_');
        if is_name && !word.eq_ignore_ascii_case("TO") {
            word = next_word(&mut rest);
        }
    }
    if word == ";" {
        word = next_word(&mut rest);
    }
    word.is_empty()
}

/// Takes the next word of `sql`, or sign, past white space and comments; an
/// empty one at its end.
fn next_word<'a>(sql: &mut &'a str) -> &'a str {
    loop {
        *sql = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '\u{FEFF}');
        if let Some(comment) = sql.strip_prefix("--") {
            *sql = comment.split_once('\n').map_or("", |(_, rest)| rest);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            *sql = comment.split_once("*/").map_or("", |(_, rest)| rest);
        } else {
            break;
        }
    }
    let end = sql.find(|c: char| !c.is_ascii() || !ascii_identifier(c as u8));
    // A sign is a word of its own.
    let sign = sql.chars().next().map_or(0, char::len_utf8);
    let (word, rest) = sql.split_at(end.map_or(sql.len(), |end| end.max(sign)));
    *sql = rest;
    word
}

/// Whether `sql` may rename something onto [`RESERVED_BARE`] itself. Only a
/// rename is read from the text: the authorizer sees the name an object is
/// created under, and text such as a column's default may hold the word.
fn renames_onto_bare(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    bytes.windows(6).any(|w| w.eq_ignore_ascii_case(b"rename"))
        && identifiers_starting(sql, RESERVED_BARE).any(|end| {
            // As below, a byte that is not ASCII ends it: fails closed.
            bytes.get(end).is_none_or(|&b| !ascii_identifier(b))
        })
}

fn ascii_identifier(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

/// Where `prefix` ends in each identifier of `sql` that starts with it (in
/// any case; quoted or not).
fn identifiers_starting<'a>(sql: &'a str, prefix: &'a str) -> impl Iterator<Item = usize> + 'a {
    let bytes = sql.as_bytes();
    let prefix = prefix.as_bytes();
    // ASCII identifier characters only. SQLite also counts every byte of a
    // non-ASCII character as one, but reads a byte-order mark as white
    // space: any non-ASCII byte is a boundary here, which fails closed
    // (`é_wasmkeep_x` is refused too).
    bytes
        .windows(prefix.len())
        .enumerate()
        .filter(move |(i, w)| {
            w.eq_ignore_ascii_case(prefix) && (*i == 0 || !ascii_identifier(bytes[i - 1]))
        })
        .map(move |(i, _)| i + prefix.len())
}

fn is_reserved(name: &str) -> bool {
    name.get(..RESERVED_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(RESERVED_PREFIX))
}

/// Whether `stmt` writes and returns rows (`RETURNING`). SQLite makes all
/// of its changes before it gives the first row, and keeps them if the
/// statement is then dropped.
fn returning(stmt: &rusqlite::Statement<'_>) -> bool {
    stmt.column_count() != 0 && !stmt.readonly() && stmt.is_explain() == 0
}

/// Undoes a [`returning`] statement whose rows the host gives up on.
///
/// By itself it needs nothing before it: interrupted between two rows,
/// SQLite rolls it back. Inside the guest's transaction a savepoint is
/// around it, closed however the call ends. All that closing it can take is
/// prepared before the statement runs, and runs past the guest's limits: a
/// call that is out of memory or of time still undoes its write.
struct Undo<'c> {
    conn: &'c Connection,
    stops: &'c GuestStops,
    open: Option<Points<'c>>,
}

struct Points<'c> {
    undo: rusqlite::CachedStatement<'c>,
    release: rusqlite::CachedStatement<'c>,
    rollback: rusqlite::CachedStatement<'c>,
}

impl<'c> Undo<'c> {
    /// To call before `stmt` runs.
    fn before(
        stmt: &rusqlite::Statement<'_>,
        conn: &'c Connection,
        stops: &'c GuestStops,
    ) -> Result<Self, SqlError> {
        let mut this = Self {
            conn,
            stops,
            open: None,
        };
        if returning(stmt) && !conn.is_autocommit() {
            let [savepoint, undo, release, rollback] = HOST_KEPT;
            let mut savepoint = host_kept(conn, stops, savepoint)?;
            let points = Points {
                undo: host_kept(conn, stops, undo)?,
                release: host_kept(conn, stops, release)?,
                rollback: host_kept(conn, stops, rollback)?,
            };
            stops.unstopped(|| host_step("savepoint", &mut savepoint))?;
            this.open = Some(points);
        }
        Ok(this)
    }

    /// Closes the savepoint, with what the statement wrote or without. If
    /// that fails, no part of the transaction may commit: it is rolled back
    /// whole, or marked ([`ActorDb::ready`]) when that fails too.
    fn close(&mut self, keep: bool) -> Result<(), SqlError> {
        // SQLite may have ended the transaction, and the savepoint with it.
        let Some(mut points) = self.open.take().filter(|_| !self.conn.is_autocommit()) else {
            return Ok(());
        };
        self.stops.unstopped(|| {
            let mut closed = Ok(());
            if !keep {
                closed = host_step("undo", &mut points.undo);
            }
            let closed = closed.and_then(|()| host_step("release", &mut points.release));
            if closed.is_err()
                && !self.conn.is_autocommit()
                && host_step("rollback", &mut points.rollback).is_err()
                && !self.conn.is_autocommit()
            {
                self.stops.stuck.store(true, Ordering::Relaxed);
            }
            closed.map_err(SqlError::from)
        })
    }

    /// `rows` gave a row, and is not read further: the statement is undone.
    fn give_up(mut self, mut rows: rusqlite::Rows<'_>) -> Result<(), SqlError> {
        if self.open.is_some() {
            drop(rows);
            return self.close(false);
        }
        // The flag is for statements that run: it stops this one's next
        // step, and SQLite clears it before the next statement.
        self.conn.get_interrupt_handle().interrupt();
        if rows.next().is_err() {
            return Ok(());
        }
        Err(SqlError::new(
            crate::SqlErrorKind::Internal,
            "a statement that was given up on could not be undone",
        ))
    }
}

impl Drop for Undo<'_> {
    /// An exit that said nothing: an error before the statement's first
    /// step, or a panic.
    fn drop(&mut self) {
        let _ = self.close(false);
    }
}

/// Runs a prepared statement of the host's; `point` names it to a test that
/// makes it fail.
fn host_step(point: &str, stmt: &mut rusqlite::Statement<'_>) -> rusqlite::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        let point = format!("returning:{point}");
        crate::faults::pause(&point);
        if crate::faults::take(&point) {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_NOMEM),
                None,
            ));
        }
    }
    let _ = point;
    stmt.execute([]).map(drop)
}

/// Tells the progress handler and the commit hook about `stmt`, which is
/// about to run. If the WAL is capped the handler watches it;
/// [`ActorDb::guest`] clears that afterwards. A read may write too (the
/// `optimize` function of fts3 and fts4): it is stopped for what it adds to
/// the WAL, not for what was there.
fn watch(
    stmt: &rusqlite::Statement<'_>,
    limit: Option<&(Arc<Path>, u64)>,
    cap: &AtomicU64,
    stops: &GuestStops,
) {
    #[cfg(feature = "fault-injection")]
    crate::faults::pause("statement");
    let writes = !stmt.readonly();
    stops.writes.store(writes, Ordering::Relaxed);
    if let Some((_, max)) = limit {
        let from = if writes { 0 } else { WAL_UNREAD };
        stops.wal_from.store(from, Ordering::Relaxed);
        cap.store((*max).max(1), Ordering::Relaxed);
    }
}

/// Whether the WAL file is over its cap (only checked for statements that
/// may write, so reads cost no system call).
fn wal_over(limit: Option<&(Arc<Path>, u64)>) -> bool {
    limit.is_some_and(|(path, max)| std::fs::metadata(path).is_ok_and(|m| m.len() > *max))
}

/// Checkpoint once this much WAL has been captured.
const CHECKPOINT_AFTER_BYTES: u64 = 4 << 20;

/// PRAGMAs guests may run: read-only introspection, `user_version` for
/// migrations, and `foreign_keys`.
const ALLOWED_PRAGMAS: &[&str] = &[
    // Read-only; FTS5 queries it internally.
    "data_version",
    "foreign_keys",
    "foreign_key_check",
    "foreign_key_list",
    "index_info",
    "index_list",
    "index_xinfo",
    "integrity_check",
    "page_count",
    "quick_check",
    "table_info",
    "table_list",
    "table_xinfo",
    "user_version",
];

/// [`ActorDb::open`], again after a short wait when SQLite answers "busy"
/// or "locked": in WAL mode some of those come without the busy handler
/// (the 5 s wait rusqlite sets), for example while another connection to
/// the file, such as the previous instance's closing after hibernation,
/// rebuilds the shared-memory index. Under load that failed an actor's
/// first event (a WebSocket closed with "unavailable"). Opening is
/// idempotent (pragmas, `CREATE TABLE IF NOT EXISTS`), so it is retried
/// up to five times over about a third of a second.
fn open_retrying(path: &Path, config: &StorageConfig) -> Result<ActorDb, StorageError> {
    let mut wait = std::time::Duration::from_millis(20);
    for attempt in 1..=5 {
        match open_once(path, config) {
            Err(StorageError::Open { source, .. }) if attempt < 5 && is_busy(&source) => {
                std::thread::sleep(wait);
                wait *= 2;
            }
            other => return other,
        }
    }
    unreachable!("the fifth attempt returns")
}

/// One [`ActorDb::open`], or a "busy" injected for tests (`open_busy`).
fn open_once(path: &Path, config: &StorageConfig) -> Result<ActorDb, StorageError> {
    #[cfg(feature = "fault-injection")]
    if crate::faults::take("open_busy") {
        return Err(StorageError::Open {
            path: path.to_owned(),
            source: rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("database is locked (injected)".into()),
            ),
        });
    }
    ActorDb::open(path, config)
}

/// SQLite's "busy" and "locked" families.
fn is_busy(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

/// The SQLite of this build ([`check_sqlite`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sqlite {
    /// Changed as `vendor/libsqlite3-sys/stops.rs` says.
    Changed,
    /// As published: the build was told so (`WASMKEEP_UPSTREAM_SQLITE=1`). Some
    /// statements run past an event's limits.
    AsPublished,
}

/// Which SQLite is linked, if it is the one this build is to have. For a node
/// to ask as it starts.
pub fn check_sqlite() -> Result<Sqlite, SqlError> {
    let id: String =
        Connection::open_in_memory()?.query_row("SELECT sqlite_source_id()", [], |r| r.get(0))?;
    let unchanged = option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1");
    expected_sqlite(&id, unchanged)
}

/// `MARK` of `vendor/libsqlite3-sys/stops.rs`, in place of a source id's last
/// digits.
const SQLITE_MARK: &str = "alt3";

fn expected_sqlite(id: &str, unchanged: bool) -> Result<Sqlite, SqlError> {
    match (id.ends_with(SQLITE_MARK), unchanged) {
        (true, false) => return Ok(Sqlite::Changed),
        (false, true) => return Ok(Sqlite::AsPublished),
        _ => {}
    }
    let why = if unchanged {
        "with WasmKeep's changes, and was to be without"
    } else {
        "without WasmKeep's changes, so that some statements would run past their limits"
    };
    Err(SqlError::new(
        crate::SqlErrorKind::Internal,
        format!("this build has SQLite {id}, {why}: build it again with the SQLite in vendor/"),
    ))
}

impl ActorDb {
    fn open(path: &Path, config: &StorageConfig) -> Result<Self, StorageError> {
        Self::open_with(path, config, true)
    }

    /// `create`: whether an absent file is made.
    fn open_with(path: &Path, config: &StorageConfig, create: bool) -> Result<Self, StorageError> {
        let max_db_bytes = config.max_db_bytes;
        let open_err = |source| StorageError::Open {
            path: path.to_owned(),
            source,
        };
        // No URI filenames, no shared cache; one connection per actor.
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        if create {
            crate::private::prepare_database(path);
        }
        let mut conn = Connection::open_with_flags(path, flags).map_err(open_err)?;

        // It answers the mode it has: another one is no error to SQLite, and
        // the capture would see no write at all.
        let mode: String = conn
            .pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))
            .map_err(open_err)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(open_err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!(
                    "no write-ahead log here: the journal mode stays {mode}"
                )),
            )));
        }
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(open_err)?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(open_err)?;
        // Defensive mode: no writes to the schema tables, no corrupting
        // through shadow tables; and functions in the schema (triggers,
        // views) must be innocuous.
        conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)
            .map_err(open_err)?;
        conn.pragma_update(None, "trusted_schema", "OFF")
            .map_err(open_err)?;
        let value_limit = i32::try_from(config.max_value_bytes).unwrap_or(i32::MAX);
        {
            use rusqlite::limits::Limit as L;
            for (limit, value) in [
                (L::SQLITE_LIMIT_LENGTH, value_limit),
                (L::SQLITE_LIMIT_COLUMN, GUEST_MAX_COLUMNS),
                (L::SQLITE_LIMIT_FUNCTION_ARG, GUEST_MAX_FUNCTION_ARGS),
                (L::SQLITE_LIMIT_EXPR_DEPTH, GUEST_MAX_EXPR_DEPTH),
                (L::SQLITE_LIMIT_COMPOUND_SELECT, GUEST_MAX_COMPOUND_SELECT),
                (L::SQLITE_LIMIT_VDBE_OP, GUEST_MAX_VDBE_OPS),
                (L::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, GUEST_MAX_LIKE_PATTERN),
            ] {
                conn.set_limit(limit, value).map_err(open_err)?;
            }
        }
        // Sorter and materialisation spill stays in memory, under the heap
        // cap below, not in the system's temporary directory outside the
        // database's size cap.
        conn.pragma_update(None, "temp_store", "MEMORY")
            .map_err(open_err)?;
        // Process-wide, and it only ever lowers the cap: the lowest set wins.
        let heap = config.sqlite_heap_bytes.max(MIN_SQLITE_HEAP_BYTES);
        conn.pragma_update(
            None,
            "hard_heap_limit",
            i64::try_from(heap).unwrap_or(i64::MAX),
        )
        .map_err(open_err)?;
        let page_size: i64 = conn
            .pragma_query_value(None, "page_size", |r| r.get(0))
            .map_err(open_err)?;
        let max_pages = max_db_bytes / u64::try_from(page_size.max(512)).unwrap_or(4096);
        let max_pages = i64::try_from(max_pages.max(1)).unwrap_or(i64::MAX);
        conn.pragma_update(None, "max_page_count", max_pages)
            .map_err(open_err)?;

        // The host's tables, in one transaction with the format of a
        // database created here. An existing database is only read: a
        // write to a restored file would move it off the bucket's head.
        let created = !conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name = '_wasmkeep_meta' COLLATE NOCASE)",
                [],
                |r| r.get::<_, bool>(0),
            )
            .map_err(open_err)?;
        if created {
            conn.execute_batch(&format!(
                "BEGIN IMMEDIATE;
                 CREATE TABLE IF NOT EXISTS main._wasmkeep_meta (
                     key TEXT PRIMARY KEY,
                     value TEXT NOT NULL
                 );
                 INSERT OR IGNORE INTO main._wasmkeep_meta (key, value)
                     VALUES ('{DB_FORMAT_KEY}', '{DB_FORMAT}');
                 COMMIT;"
            ))
            .map_err(open_err)?;
        }
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS main._wasmkeep_alarm (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 at INTEGER NOT NULL
             );",
        )
        .map_err(open_err)?;
        let format: Option<String> = conn
            .query_row(
                "SELECT value FROM main._wasmkeep_meta WHERE key = ?1",
                [DB_FORMAT_KEY],
                |r| r.get(0),
            )
            .optional()
            .map_err(open_err)?;
        if let Some(found) = format
            && found.parse::<u32>().ok().is_none_or(|n| n > DB_FORMAT)
        {
            return Err(StorageError::Format {
                path: path.to_owned(),
                found,
            });
        }

        // Interrupts a guest statement past its deadline or the event's SQL
        // CPU budget (0: none set). The statement runs on this thread, so
        // the thread's CPU clock is its time.
        let deadline = Arc::new(AtomicU64::new(0));
        let guest_stops = Arc::new(GuestStops::new(config.long_turns.clone()));
        let budget = crate::guest_functions::Budget {
            deadline: Arc::clone(&deadline),
            guest: Arc::clone(&guest_stops),
        };
        let internal = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&internal);
        let commit_seen = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&commit_seen);
        let tx_seen = Arc::new(AtomicBool::new(false));
        let control = Arc::clone(&tx_seen);
        let rollback_seen = Arc::new(AtomicBool::new(false));
        let rollback = Arc::clone(&rollback_seen);
        let ddl_seen = Arc::new(AtomicBool::new(false));
        let ddl = Arc::clone(&ddl_seen);
        let mut look = Look::new(&budget);
        let prepares = Arc::clone(&guest_stops);
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            if flag.load(Ordering::Relaxed) {
                // Host statements run with triggers and foreign keys off
                // (`internal`): nothing of the guest's runs in one.
                return Authorization::Allow;
            }
            // Nothing else is prepared for a statement that is kept, or leaves
            // the schema as the kept ones know it.
            if !matches!(
                ctx.action,
                AuthAction::Select
                    | AuthAction::Recursive
                    | AuthAction::Read { .. }
                    | AuthAction::Insert { .. }
                    | AuthAction::Update { .. }
                    | AuthAction::Delete { .. }
                    | AuthAction::Function { .. }
                    | AuthAction::Transaction {
                        operation: TransactionOperation::Begin | TransactionOperation::Unknown
                    }
                    | AuthAction::Savepoint {
                        operation: TransactionOperation::Begin | TransactionOperation::Release,
                        ..
                    }
            ) {
                prepares.kept_stale.store(true, Ordering::Relaxed);
            }
            // Asked for each subquery (a view) that is folded into the query,
            // which walks all of it again. The answer reads "not authorized":
            // [`Self::guest`] says why it was given.
            if matches!(ctx.action, AuthAction::Select)
                && prepares.preparing.load(Ordering::Relaxed)
                && look.stops(|_| false)
            {
                return Authorization::Deny;
            }
            if matches!(
                ctx.action,
                AuthAction::CreateTable { .. }
                    | AuthAction::CreateIndex { .. }
                    | AuthAction::CreateTrigger { .. }
                    | AuthAction::CreateView { .. }
                    | AuthAction::CreateVtable { .. }
                    | AuthAction::AlterTable { .. }
            ) {
                ddl.store(true, Ordering::Relaxed);
            }
            if matches!(
                ctx.action,
                AuthAction::Transaction { .. } | AuthAction::Savepoint { .. }
            ) {
                control.store(true, Ordering::Relaxed);
            }
            if let AuthAction::Transaction {
                operation: TransactionOperation::Rollback,
            } = ctx.action
            {
                rollback.store(true, Ordering::Relaxed);
            }
            // SQLite names BEGIN, COMMIT or ROLLBACK here; rusqlite has no
            // variant for COMMIT. Should one appear, COMMIT is refused by
            // `exec-durable`, not mistaken for something else.
            if let AuthAction::Transaction {
                operation: TransactionOperation::Unknown,
            } = ctx.action
            {
                seen.store(true, Ordering::Relaxed);
            }
            authorize(&ctx)
        }))
        .map_err(open_err)?;

        crate::guest_functions::register(
            &conn,
            &budget,
            config.max_value_bytes,
            GUEST_MAX_LIKE_PATTERN as usize,
        )
        .map_err(open_err)?;
        // While a guest statement runs during capture, the WAL is checked
        // too: one statement must not grow it far past its cap.
        let wal_cap = Arc::new(AtomicU64::new(0));
        let wal_stopped = Arc::new(AtomicBool::new(false));
        let cap = Arc::clone(&wal_cap);
        let stopped = Arc::clone(&wal_stopped);
        let wal_path = crate::files::with_suffix(path, crate::files::WAL);
        // SQLite looks again whether to stop a statement after it has
        // committed. It calls this right before the commit itself, once all
        // that can still be stopped is done.
        let committing = Arc::clone(&guest_stops);
        conn.commit_hook(Some(move || {
            #[cfg(feature = "fault-injection")]
            crate::faults::pause("commit");
            committing.commits();
            false
        }))
        .map_err(open_err)?;
        // SQLite calls this one last time as it closes, if a transaction is
        // open, after it freed what the closure owns: `ActorDb::drop` takes
        // it off for that reason. Until there is an `ActorDb` nothing does:
        // open no transaction below, where an error closes the connection.
        let rolled_back = Arc::clone(&guest_stops);
        conn.rollback_hook(Some(move || {
            rolled_back.rolled_back.store(true, Ordering::Relaxed);
            // A schema change may be undone with it.
            rolled_back.kept_stale.store(true, Ordering::Relaxed);
        }))
        .map_err(open_err)?;
        let mut look = Look::new(&budget);
        conn.progress_handler(
            PROGRESS_STEPS,
            Some(move || {
                look.stops(|guest| {
                    let max = cap.load(Ordering::Relaxed);
                    if max == 0 {
                        return false;
                    }
                    let len = std::fs::metadata(&wal_path).map_or(0, |m| m.len());
                    let from = &guest.wal_from;
                    if from.load(Ordering::Relaxed) == WAL_UNREAD {
                        from.store(len, Ordering::Relaxed);
                    }
                    let full = len > max.max(from.load(Ordering::Relaxed));
                    stopped.store(full, Ordering::Relaxed);
                    full
                })
            }),
        )
        .map_err(open_err)?;

        Ok(Self {
            conn,
            path: path.to_owned(),
            internal,
            commit_seen,
            tx_seen,
            rollback_seen,
            ddl_seen,
            wal_cap,
            wal_stopped,
            sync_full: false,
            transaction_aborted: false,
            committed_alarm: None,
            deadline,
            max_statement_time: config.max_statement_time,
            max_call_bytes: config.max_call_bytes,
            max_result_bytes: config.max_result_bytes,
            max_wal_bytes: config.max_wal_bytes,
            sql_ns: None,
            sql_cpu_used: Duration::ZERO,
            was_long: false,
            max_sql_cpu: config.max_sql_cpu_per_event,
            guest_stops,
            capture: None,
            capture_wal: None,
            wal_restart_ok: false,
            checkpoint_blocked: false,
            failed_checkpoints: 0,
            batch_hold: None,
            segment_byte_cap: crate::wal::DEFAULT_SEGMENT_BYTES,
            open_guard: None,
        })
    }

    /// Starts capturing committed changes for replication: turns automatic
    /// checkpoints off, so committed pages stay in the WAL until captured,
    /// and checkpoints once so capture starts from a complete main file.
    pub fn start_capture(&mut self) -> Result<(), CaptureError> {
        if self
            .batch_hold
            .as_ref()
            .is_some_and(|h| h.strong_count() != 0)
        {
            return Err(CaptureError::Sql(
                "batched capture restart requires a barrier".into(),
            ));
        }
        self.internal(|conn| conn.pragma_update(None, "wal_autocheckpoint", 0))
            .map_err(|e| CaptureError::Sql(e.to_string()))?;
        self.checkpoint()?;
        let page_size: i64 = self
            .internal(|conn| conn.pragma_query_value(None, "page_size", |r| r.get(0)))
            .map_err(|e| CaptureError::Sql(e.to_string()))?;
        let page_size = u32::try_from(page_size).unwrap_or(4096);
        let mut capture = WalCapture::start(&self.path, page_size)?;
        // Everything is in the main file: the count of commits is the one
        // of the captured position.
        capture.set_limit(self.log_limit());
        capture.note_change();
        // What read the capture before this one reads it no more.
        if let Some(mut before) = self.locked() {
            before.end_reader();
        }
        self.capture_wal = Some(capture.wal_path());
        self.capture = Some(Arc::new(Mutex::new(capture)));
        self.wal_restart_ok = false;
        if self.batch_hold.take().is_some() {
            self.conn
                .set_db_config(
                    rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                    false,
                )
                .map_err(|e| CaptureError::Sql(e.to_string()))?;
        }
        Ok(())
    }

    /// Opt an existing capture into boundary mode. Establish the initial
    /// snapshot before this call. The server owns `hold` through its barrier;
    /// capture, encoding and uploader hand-off must be one uncancellable step.
    /// SQLite's last-connection checkpoint is disabled in this mode, including
    /// release builds and unwinding, so a mistaken close cannot consume WAL.
    pub fn enable_batched_capture(&mut self, hold: &CaptureHold) -> Result<(), CaptureError> {
        if self.capture.is_none() || self.batch_hold.is_some() {
            return Err(CaptureError::Sql(
                "batched capture needs an existing strict capture".into(),
            ));
        }
        self.conn
            .set_db_config(
                rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                true,
            )
            .map_err(|e| CaptureError::Sql(e.to_string()))?;
        self.batch_hold = Some(Arc::downgrade(&hold.0));
        if let Some(mut capture) = self.locked() {
            capture.allow_reader(Arc::downgrade(&hold.0), self.segment_byte_cap);
        }
        // Boundary capture does not keep `wal_restart_ok` up to date.
        self.wal_restart_ok = false;
        Ok(())
    }

    /// For a database whose work was dropped before it ran, and only that:
    /// the process is ending (a runtime shutting down drops the work still
    /// queued on its blocking pool, with the hold of the state that asked
    /// for it possibly still alive). Forgets the hold, so the drop that
    /// follows does not take it for a close under a live hold: the
    /// connection still closes without a checkpoint (batched capture's
    /// close behaviour stays on), every commit left in the WAL, and the
    /// next hold restores from the acknowledged head as after a crash.
    /// Never for work that ran: a database it returned still closes under
    /// the check (#757).
    pub fn forget_hold_unrun(&mut self) {
        self.batch_hold = None;
        if let Some(mut capture) = self.locked() {
            capture.end_reader();
        }
    }

    /// The capture of this database for the task that uploads its segments (ADR 0067,
    /// section 4), under the batched hold that lives now: `None` without one. It captures
    /// marked boundaries while this connection runs statements, and nothing once the hold
    /// is over, batched capture has ended or the database is closed.
    pub fn capture_reader(&self) -> Option<CaptureReader> {
        let hold = self.batch_hold.as_ref().filter(|h| h.strong_count() != 0)?;
        Some(CaptureReader::new(self.capture.as_ref()?, hold))
    }

    /// The capture, locked: against a reader that captures.
    ///
    /// Each time, the capture is told how far the log is committed as this
    /// connection's wal-index has it: its scans for commits end there, and
    /// not at what the file's frames alone would say.
    fn locked(&self) -> Option<MutexGuard<'_, WalCapture>> {
        let mut capture = self.capture.as_ref().map(lock)?;
        capture.set_limit(self.log_limit());
        Some(capture)
    }

    fn log_limit(&self) -> crate::wal::Limit {
        crate::wal_index::read(&self.conn)
            .map_or(crate::wal::Limit::Unknown, crate::wal::Limit::Index)
    }

    /// Whether batched capture is on, under a hold that still lives.
    pub fn batched_capture_enabled(&self) -> bool {
        self.batch_hold
            .as_ref()
            .is_some_and(|h| h.strong_count() != 0)
    }

    /// Whether the uncaptured part already fills a segment at this
    /// database's cap ([`Self::set_segment_byte_cap`]): ADR 0034's
    /// event-start rule 2, judged at the last boundary.
    pub fn next_segment_full(&self) -> bool {
        self.boundaries()
            .last()
            .is_some_and(|b| b.estimated_bytes >= self.segment_byte_cap)
    }

    /// Whether something was committed after the last boundary marked (or
    /// the captured position): what a drop cannot account for from the
    /// marks. `false` when not capturing.
    pub fn has_unmarked_commits(&self) -> Result<bool, CaptureError> {
        match self.locked() {
            Some(c) => c.has_unmarked_commits(),
            None => Ok(false),
        }
    }

    /// [`Self::has_unmarked_commits`] without waiting for a reader that
    /// captures now: `None` while one does, however long its read takes. For
    /// a hold that is being given up, which must not wait for the disk.
    pub fn try_has_unmarked_commits(&self) -> Option<Result<bool, CaptureError>> {
        let Some(shared) = self.capture.as_ref() else {
            return Some(Ok(false));
        };
        let mut capture = try_lock(shared)?;
        capture.set_limit(self.log_limit());
        Some(capture.has_unmarked_commits())
    }

    /// Configure the conservative encoded-byte cap (default 1 MiB). Even a
    /// zero cap makes progress: each writing event is then oversize alone.
    pub fn set_segment_byte_cap(&mut self, bytes: u64) {
        self.segment_byte_cap = bytes;
        if let Some(mut capture) = self.locked() {
            capture.set_reader_cap(bytes);
        }
    }

    /// Mark the last commit at a mailbox gap or flush point, without capture.
    /// An open transaction is refused; the caller must finish/roll it back.
    pub fn mark_boundary(&mut self) -> Result<Option<WalBoundary>, CaptureError> {
        if self.in_transaction() {
            return Err(CaptureError::Sql("boundary inside a transaction".into()));
        }
        self.batched_capture()?.mark_boundary()
    }

    /// Pending boundary estimates, rebased after every capture. The final
    /// estimate supplies ADR 0034's event-start rule 2; the server also checks
    /// age, node budget and `wal_wants_checkpoint`. Use boundary sequences
    /// for alarm metadata: offsets restart after a checkpoint.
    pub fn boundaries(&self) -> impl Iterator<Item = WalBoundary> + '_ {
        let all: Vec<_> = self
            .locked()
            .map(|c| c.boundaries().collect())
            .unwrap_or_default();
        all.into_iter()
    }

    /// Exposed for the server's hold/barrier assertions.
    pub fn has_pending_boundaries(&self) -> bool {
        self.locked().is_some_and(|c| c.has_pending_boundaries())
    }

    /// The next segment and byte reservation, without consuming it. Keep the
    /// mailbox serialized between reserving the budget and capture.
    pub fn next_bounded_capture(&self) -> Option<BoundaryPlan> {
        self.locked()?.next_capture(self.segment_byte_cap)
    }

    /// Whether WAL pressure requires holding new events until fully drained
    /// and checkpointed. Rewrites can keep the page estimate small while the
    /// physical WAL grows. The threshold is at most 4 MiB.
    pub fn wal_wants_checkpoint(&self) -> bool {
        self.locked()
            .is_some_and(|c| c.wal_len() >= CHECKPOINT_AFTER_BYTES.min(self.max_wal_bytes))
    }

    /// Capture exactly the reserved prefix. Later marks and cap changes do
    /// not enlarge it. A stale plan is refused without advancing capture.
    /// Once consumed, changes are returned even if checkpointing is blocked.
    pub fn take_bounded_changes(
        &mut self,
        plan: BoundaryPlan,
    ) -> Result<BoundaryChanges, CaptureError> {
        let changes = self.batched_capture()?.capture_plan(plan)?;
        // Checkpointing is maintenance, never a reason to lose a consumed
        // segment. A blocked checkpoint leaves pressure set for a later retry.
        if self.wal_wants_checkpoint() && self.conn.is_autocommit() {
            let _ = self.checkpoint_batched_capture();
        }
        Ok(changes)
    }

    /// Retry maintenance after draining, including when no boundary remains.
    ///
    /// The capture is locked from the look for uncaptured commits to the new log: a reader
    /// that captures ends first, and the next one finds the log empty.
    pub fn checkpoint_batched_capture(&mut self) -> Result<(), CaptureError> {
        self.live_batched_hold()?;
        let shared = self
            .capture
            .clone()
            .ok_or(CaptureError::Sql("capture not started".into()))?;
        let mut capture = lock(&shared);
        capture.set_limit(self.log_limit());
        if capture.has_uncaptured_commits()? {
            return Err(CaptureError::BoundariesPending);
        }
        if !self.try_checkpoint_under(Some(&capture), true)? {
            return Err(CaptureError::Sql("checkpoint blocked".into()));
        }
        capture.wal_truncated();
        Ok(())
    }

    /// Complete a successful batched barrier after the caller has awaited
    /// acknowledgement. Refuses unmarked or marked commits, truncates the
    /// WAL and restores normal close behavior so the local file is reusable.
    pub fn finish_batched_capture(&mut self) -> Result<(), CaptureError> {
        self.checkpoint_batched_capture()?;
        self.conn
            .set_db_config(
                rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                false,
            )
            .map_err(|e| CaptureError::Sql(e.to_string()))?;
        self.batch_hold = None;
        if let Some(mut capture) = self.locked() {
            capture.end_reader();
        }
        Ok(())
    }

    fn live_batched_hold(&self) -> Result<(), CaptureError> {
        if !self
            .batch_hold
            .as_ref()
            .is_some_and(|h| h.strong_count() != 0)
        {
            return Err(CaptureError::Sql("no live batched capture hold".into()));
        }
        Ok(())
    }

    fn batched_capture(&self) -> Result<MutexGuard<'_, WalCapture>, CaptureError> {
        self.live_batched_hold()?;
        self.locked()
            .ok_or(CaptureError::Sql("capture not started".into()))
    }

    fn check_batched_checkpoint(&self) -> Result<(), CaptureError> {
        self.check_batched_checkpoint_under(self.locked().as_deref())
    }

    fn check_batched_checkpoint_under(
        &self,
        capture: Option<&WalCapture>,
    ) -> Result<(), CaptureError> {
        if self.batch_hold.is_some()
            && let Some(capture) = capture
            && capture.has_uncaptured_commits()?
        {
            return Err(CaptureError::BoundariesPending);
        }
        Ok(())
    }

    /// What was committed since the last call, for replication; `None` if
    /// nothing was (or capture is not started). Call between events, with no
    /// transaction open.
    pub fn take_changes(&mut self) -> Result<Option<Changes>, CaptureError> {
        if self.batch_hold.is_some() {
            return Err(CaptureError::BoundariesPending);
        }
        if self.capture.is_none() {
            return Ok(None);
        }
        let changes = self.capture_pending()?;
        // A checkpoint cannot run inside an open transaction; try later.
        let threshold = CHECKPOINT_AFTER_BYTES.min(self.max_wal_bytes);
        // The file, not just what was captured: a rolled-back transaction
        // that spilled leaves frames no capture consumes, and a WAL left
        // over the cap would refuse every later write.
        let Some(size) = self.locked().map(|c| c.wal_bytes().max(c.wal_len())) else {
            return Ok(None);
        };
        // Checkpointing is maintenance: once consumed, the changes are
        // returned even if it fails (a reader still on the WAL, say). The
        // WAL stays over the threshold, so the next call tries again, without
        // waiting for the reader while it stays.
        if size >= threshold && self.conn.is_autocommit() {
            match self.try_checkpoint(!self.checkpoint_blocked) {
                Ok(true) => {
                    if let Some(mut c) = self.locked() {
                        c.wal_truncated();
                    }
                }
                Ok(false) => {}
                Err(_) => self.failed_checkpoints += 1,
            }
        }
        Ok(changes)
    }

    /// Every page of the database, for a snapshot upload. Captures pending
    /// changes first; if there were any, returns them in
    /// [`CaptureError::Pending`] (ship them, then snapshot again).
    pub fn snapshot(&mut self) -> Result<Changes, CaptureError> {
        self.check_batched_checkpoint()?;
        if let Some(pending) = self.capture_pending()? {
            // Hand them back: they must be shipped before the snapshot.
            return Err(CaptureError::Pending(Box::new(pending)));
        }
        self.checkpoint()?;
        let mut capture = self
            .locked()
            .ok_or(CaptureError::Sql("capture not started".into()))?;
        capture.wal_truncated();
        capture.snapshot()
    }

    /// Every page of the database as of the captured position, for a
    /// batched hold's periodic snapshot (ADR 0034, section 7): commits not
    /// captured yet are left out, nothing is consumed and nothing is
    /// checkpointed. Only in batched mode, where the main file never holds
    /// an uncaptured commit ([`WalCapture::snapshot_at_captured`]).
    pub fn snapshot_at_captured(&self) -> Result<Changes, CaptureError> {
        if !self.batched_capture_enabled() {
            return Err(CaptureError::Sql("no live batched capture hold".into()));
        }
        self.locked()
            .ok_or(CaptureError::Sql("capture not started".into()))?
            .snapshot_at_captured()
    }

    /// The database checksum as of the last capture, if capturing.
    pub fn captured_checksum(&self) -> Option<crate::ltx::DbChecksum> {
        self.locked().map(|c| c.checksum())
    }

    /// The database's size in bytes as of the last capture, if capturing:
    /// what a snapshot of it would hold, read without copying it.
    pub fn captured_bytes(&self) -> Option<u64> {
        self.locked()
            .map(|c| u64::from(c.pages()).saturating_mul(u64::from(c.page_size())))
    }

    /// What was committed since the last capture (strict mode), across a
    /// WAL restart that `wal_restart_ok` allows.
    fn capture_pending(&mut self) -> Result<Option<Changes>, CaptureError> {
        let restart_ok = self.wal_restart_ok;
        let shared = self
            .capture
            .clone()
            .ok_or(CaptureError::Sql("capture not started".into()))?;
        let mut capture = lock(&shared);
        capture.set_limit(self.log_limit());
        let changes = match capture.capture() {
            // Exactly one restart (SQLite adds one to salt-1 at each). Any
            // other change is someone else's doing and stays an error.
            Err(CaptureError::WalRestarted {
                captured_salt,
                found_salt,
            }) if restart_ok && found_salt == captured_salt.wrapping_add(1) => {
                capture.wal_truncated();
                self.wal_restart_ok = false;
                capture.capture()?
            }
            other => other?,
        };
        // A commit after the blocked checkpoint went to the same WAL, which
        // SQLite cannot restart again before another checkpoint.
        if changes.is_some() {
            self.wal_restart_ok = false;
        }
        Ok(changes)
    }

    /// Moves everything into the main file and empties the WAL. Call with
    /// every commit captured.
    fn checkpoint(&mut self) -> Result<(), CaptureError> {
        if self.try_checkpoint(true)? {
            Ok(())
        } else {
            Err(CaptureError::Sql("checkpoint blocked".into()))
        }
    }

    /// [`Self::checkpoint`]: `false` when a reader blocked it. Without
    /// `wait`, a reader is not waited for (the busy timeout).
    fn try_checkpoint(&mut self, wait: bool) -> Result<bool, CaptureError> {
        let shared = self.capture.clone();
        let mut capture = shared.as_ref().map(lock);
        if let Some(capture) = capture.as_deref_mut() {
            capture.set_limit(self.log_limit());
        }
        self.try_checkpoint_under(capture.as_deref(), wait)
    }

    /// [`Self::try_checkpoint`], with the capture locked by the caller.
    fn try_checkpoint_under(
        &mut self,
        capture: Option<&WalCapture>,
        wait: bool,
    ) -> Result<bool, CaptureError> {
        self.check_batched_checkpoint_under(capture)?;
        #[cfg(feature = "fault-injection")]
        if crate::faults::take("checkpoint") {
            return Err(CaptureError::Sql("disk I/O error (injected)".into()));
        }
        let (busy, log, moved): (i64, i64, i64) = self
            .internal(|conn| {
                if !wait {
                    conn.busy_timeout(Duration::ZERO)?;
                }
                let counts = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                });
                if !wait {
                    conn.busy_timeout(BUSY_TIMEOUT)?;
                }
                counts
            })
            .map_err(|e| CaptureError::Sql(e.to_string()))?;
        if busy != 0 {
            self.checkpoint_blocked = true;
            // Every frame moved, and every one of them captured: SQLite may
            // restart the WAL at the next write, losing nothing. Strict
            // capture only: boundary capture holds events until a checkpoint
            // succeeds, and does not keep this flag up to date.
            let all_captured = match (capture, u64::try_from(log)) {
                (Some(c), Ok(frames)) => {
                    c.wal_bytes()
                        == WAL_HEADER_BYTES
                            + frames * (WAL_FRAME_HEADER_BYTES + u64::from(c.page_size()))
                }
                _ => false,
            };
            self.wal_restart_ok = log == moved && all_captured && self.batch_hold.is_none();
            return Ok(false);
        }
        self.checkpoint_blocked = false;
        self.wal_restart_ok = false;
        Ok(true)
    }

    /// Whether capture would follow a WAL restart (after a blocked
    /// checkpoint that had moved every captured frame). For tests.
    #[doc(hidden)]
    pub fn wal_restart_expected(&self) -> bool {
        self.wal_restart_ok
    }

    /// Checkpoints after a capture that failed for another reason than a
    /// reader on the WAL; the captured changes were returned all the same.
    pub fn failed_checkpoints(&self) -> u64 {
        self.failed_checkpoints
    }

    /// Whether a transaction is open.
    pub fn in_transaction(&self) -> bool {
        !self.conn.is_autocommit()
    }

    /// The database file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What the authorizer notes, for who prepares a guest statement.
    fn seen(&self) -> Seen {
        Seen {
            commit: Arc::clone(&self.commit_seen),
            tx: Arc::clone(&self.tx_seen),
            rollback: Arc::clone(&self.rollback_seen),
            ddl: Arc::clone(&self.ddl_seen),
        }
    }

    /// Runs one statement that returns no rows; returns rows changed. A write
    /// that does return one (`RETURNING`) is refused, and writes nothing.
    pub fn exec(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64, SqlError> {
        self.check_call(sql, params)?;
        // After a transaction an error rolled back, the guest's own
        // `ROLLBACK` (from an error handler, say) is what already happened:
        // a no-op, so the handler keeps the original error to report.
        if self.transaction_aborted && is_rollback(sql) {
            return Ok(0);
        }
        let wal = self.wal_limit();
        let why = self.wal_full_why();
        let seen = self.seen();
        let wal_cap = Arc::clone(&self.wal_cap);
        let stops = Arc::clone(&self.guest_stops);
        self.guest(|conn| {
            let mut stmt = prepare_guest(conn, sql, &seen, &stops)?;
            refuse_writes_if(|| wal_over(wal.as_ref()), why, &stmt)?;
            watch(&stmt, wal.as_ref(), &wal_cap, &stops);
            stops
                .rollback
                .store(seen.rollback.load(Ordering::Relaxed), Ordering::Relaxed);
            if !returning(&stmt) {
                let changed = stmt.execute(bind(params))?;
                stmt.ran();
                return Ok(u64::try_from(changed).unwrap_or(u64::MAX));
            }
            // It may return no row (`ON CONFLICT DO NOTHING`). By the time
            // it returns one, it has made every change.
            let mut undo = Undo::before(&stmt, conn, &stops)?;
            let mut rows = stmt.query(bind(params))?;
            match rows.next() {
                Ok(None) => {
                    let changed = conn.changes();
                    drop(rows);
                    undo.close(true)?;
                    stmt.ran();
                    Ok(changed)
                }
                Ok(Some(_)) => {
                    undo.give_up(rows)?;
                    Err(rusqlite::Error::ExecuteReturnedResults.into())
                }
                // SQLite undid the statement, or the transaction.
                Err(e) => {
                    drop(rows);
                    let _ = undo.close(true);
                    Err(e.into())
                }
            }
        })
    }

    /// Refuses a guest call past [`StorageConfig::max_call_bytes`], before
    /// anything is prepared or run.
    fn check_call(&self, sql: &str, params: &[SqlValue]) -> Result<(), SqlError> {
        let max = self.max_call_bytes;
        if call_bytes(sql, params) > max {
            return Err(SqlError::new(
                crate::SqlErrorKind::QuotaExceeded,
                format!(
                    "statement and parameters larger than {max} bytes; bind fewer or smaller values"
                ),
            ));
        }
        Ok(())
    }

    /// Why the WAL would be full, for the error.
    fn wal_full_why(&self) -> WalFull {
        if self.batch_hold.is_some() {
            WalFull::Batched
        } else if self.checkpoint_blocked {
            WalFull::CheckpointBlocked
        } else {
            WalFull::Writes
        }
    }

    /// The WAL file and its cap, while capturing (otherwise SQLite
    /// checkpoints on its own).
    fn wal_limit(&self) -> Option<(Arc<Path>, u64)> {
        self.capture_wal
            .as_ref()
            .map(|wal| (Arc::clone(wal), self.max_wal_bytes))
    }

    /// Whether the event's SQL is long already, or is likely to be: the last
    /// event's was. For who bounds how many such calls hold a thread, before
    /// one is known to be.
    pub fn likely_long(&self) -> bool {
        self.was_long || self.long_sql()
    }

    fn long_sql(&self) -> bool {
        self.sql_cpu_used >= crate::turns::LONG_AFTER
    }

    /// An event begins that is over `at` that instant, the same for whoever
    /// cuts it. From then on its calls ([`Self::statement_cut`]) are as cut,
    /// though that may not have run yet.
    pub fn event_ends_at(&mut self, at: Instant) {
        let ends = clock_ns_at(at);
        self.guest_stops.ends.store(ends, Ordering::Relaxed);
    }

    /// For who runs the event, to tell what it waits for.
    pub fn event_sql(&self) -> crate::EventSql {
        crate::guest_functions::EventSql(Arc::clone(&self.guest_stops))
    }

    /// Whether the event's time ([`Self::event_ends_at`]) is over.
    pub fn event_is_over(&self) -> bool {
        self.guest_stops.is_over()
    }

    /// For the guest call about to run its statements: dropped before
    /// [`StatementCut::finished`], it stops the one running, where the
    /// budgets are checked, and refuses the rest of that call. It never
    /// reaches a host statement, nor the statements of another call, however
    /// late it is dropped.
    pub fn statement_cut(&mut self) -> StatementCut {
        let stops = &self.guest_stops;
        let call = stops.calls.fetch_add(1, Ordering::Relaxed) + 1;
        stops.call.store(call, Ordering::Relaxed);
        StatementCut {
            call,
            stops: Arc::clone(stops),
        }
    }

    /// Runs a guest statement under its deadline, and names an interrupt
    /// for what it is.
    fn guest<T>(
        &mut self,
        f: impl FnOnce(&Connection) -> Result<T, SqlError>,
    ) -> Result<T, SqlError> {
        if self.transaction_aborted {
            return Err(transaction_lost());
        }
        if self.guest_stops.is_cut() {
            return Err(event_cut());
        }
        self.ready()?;
        let in_transaction = !self.conn.is_autocommit();
        let cpu_left = self.max_sql_cpu.saturating_sub(self.sql_cpu_used);
        if cpu_left.is_zero() {
            return Err(self.sql_cpu_spent());
        }
        let stops = &self.guest_stops;
        if stops.began.load(Ordering::Relaxed) == 0 {
            stops.began.store(clock_ms(), Ordering::Relaxed);
        }
        let running = Running {
            stops,
            deadline: &self.deadline,
            wal_cap: &self.wal_cap,
        };
        // Before its limits are set: what it waits is none of its own time.
        // One too short to be looked at as it runs waits here too.
        if self.long_sql() && !stops.take_turn() {
            return Err(event_cut());
        }
        let limit = u64::try_from(self.max_statement_time.as_millis()).unwrap_or(u64::MAX);
        self.deadline
            .store(clock_ms().saturating_add(limit).max(1), Ordering::Relaxed);
        let cpu_start = thread_cpu_ns();
        let cpu_left = u64::try_from(cpu_left.as_nanos()).unwrap_or(u64::MAX);
        self.guest_stops
            .cpu_deadline
            .store(cpu_start.saturating_add(cpu_left).max(1), Ordering::Relaxed);
        let short = crate::turns::LONG_AFTER.saturating_sub(self.sql_cpu_used);
        let short = u64::try_from(short.as_nanos()).unwrap_or(u64::MAX);
        self.guest_stops
            .long_from
            .store(cpu_start.saturating_add(short), Ordering::Relaxed);
        self.guest_stops.waited_cpu.store(0, Ordering::Relaxed);
        self.wal_stopped.store(false, Ordering::Relaxed);
        self.guest_stops.rolled_back.store(false, Ordering::Relaxed);
        self.guest_stops.rollback.store(false, Ordering::Relaxed);
        self.rollback_seen.store(false, Ordering::Relaxed);
        let mut result = f(&self.conn);
        let stopped = self.guest_stops.stopping.load(Ordering::Relaxed);
        drop(running);
        // SQLite rolls an explicit transaction back on some errors (an
        // interrupt, a full disk), while the guest believes it open. Most
        // leave the connection in autocommit. A failed `RELEASE` of an
        // outermost savepoint does not: what the guest wrote next would
        // commit without what came before.
        let lost = self.guest_stops.rolled_back.load(Ordering::Relaxed)
            || self.guest_stops.stuck.load(Ordering::Relaxed);
        if in_transaction && lost && !self.guest_stops.rollback.load(Ordering::Relaxed) {
            self.transaction_aborted = true;
            // Whatever the statement says of itself.
            if result.is_ok() {
                result = Err(transaction_lost());
            }
        }
        // A failed statement leaves open only what was, and still is.
        if result.is_err()
            && !self.conn.is_autocommit()
            && (self.transaction_aborted || !in_transaction)
        {
            self.guest_stops.stuck.store(true, Ordering::Relaxed);
            // If this fails, the next call tries again.
            let _ = self.ready();
        }
        // What it waited for its turn is none of its own.
        let waited = self.guest_stops.waited_cpu.load(Ordering::Relaxed);
        let ns = thread_cpu_ns().saturating_sub(cpu_start);
        let ns = ns.saturating_sub(waited);
        self.sql_cpu_used += Duration::from_nanos(ns);
        if let Some(total) = &self.sql_ns {
            total.fetch_add(ns, Ordering::Relaxed);
        }
        let wal_stopped = self.wal_stopped.swap(false, Ordering::Relaxed);
        result.map_err(|e| {
            // Told to stop, SQLite may name another error on its way out.
            let stopped = stopped || e.message.contains("interrupted");
            if wal_stopped && stopped {
                wal_full_error(self.wal_full_why())
            } else if !stopped && e.message.contains("out of memory") {
                // Also what SQLite answers for a statement compiled to more
                // instructions than its cap.
                SqlError::new(
                    crate::SqlErrorKind::QuotaExceeded,
                    "the statement is too large, or needs more memory than SQLite may use \
                     on this node; work on less at once",
                )
            } else if stopped && self.guest_stops.is_cut() {
                event_cut()
            } else if stopped && self.sql_cpu_used >= self.max_sql_cpu {
                self.sql_cpu_spent()
            } else if stopped {
                SqlError::new(
                    crate::SqlErrorKind::QuotaExceeded,
                    format!(
                        "statement ran longer than {} s and was stopped",
                        self.max_statement_time.as_secs()
                    ),
                )
            } else {
                e
            }
        })
    }

    /// To call before a statement of any kind: the limits apply again
    /// ([`GuestStops::committing`]), and nothing is stuck.
    ///
    /// Rolls back a transaction marked as one that must not commit. Until it
    /// is, no statement runs, the guest's or the host's: one would join it.
    fn ready(&mut self) -> Result<(), SqlError> {
        self.guest_stops.writes.store(false, Ordering::Relaxed);
        self.guest_stops.committing.store(false, Ordering::Relaxed);
        self.guest_stops.stopping.store(false, Ordering::Relaxed);
        if !self.guest_stops.stuck.load(Ordering::Relaxed) {
            return Ok(());
        }
        if !self.conn.is_autocommit() {
            let rolled_back = self
                .conn
                .prepare("ROLLBACK")
                .and_then(|mut rollback| host_step("rollback", &mut rollback));
            if !self.conn.is_autocommit() {
                let why = rolled_back.map_or_else(|e| e.to_string(), |()| "still open".into());
                return Err(SqlError::new(
                    crate::SqlErrorKind::Internal,
                    format!("a transaction could not be rolled back: {why}"),
                ));
            }
        }
        self.guest_stops.stuck.store(false, Ordering::Relaxed);
        Ok(())
    }

    fn sql_cpu_spent(&self) -> SqlError {
        SqlError::new(
            crate::SqlErrorKind::QuotaExceeded,
            format!(
                "this event's SQL used its {} ms of CPU; do less per event \
                 (add an index, or split the work across events)",
                self.max_sql_cpu.as_millis()
            ),
        )
    }

    /// Like [`exec`](Self::exec), but the commit is fsynced before
    /// returning (`synchronous = FULL` for this statement), and so is every
    /// commit before it: the WAL is fsynced after the statement, even one
    /// that changed nothing.
    ///
    /// Inside a transaction, only a statement that ends it (`COMMIT`) is
    /// accepted, and the whole transaction is fsynced; anything else is
    /// refused with `not-allowed` before it runs, since nothing in a
    /// transaction is durable before its commit.
    pub fn exec_durable(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64, SqlError> {
        self.commit_point(sql, params, true)
    }

    /// [`exec_durable`](Self::exec_durable) without the local fsync, for a
    /// caller that makes the commit durable itself before it acknowledges
    /// it: a cluster node, whose replica uploads the commit to the bucket
    /// and trusts a local file again only after checking it against the
    /// bucket's head. The rules about transactions are the same; the commit
    /// is written as any `exec` writes it (`synchronous = NORMAL`).
    pub fn exec_commit(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64, SqlError> {
        self.commit_point(sql, params, false)
    }

    /// One statement that must leave no transaction open: alone, or the
    /// `COMMIT` of the open one. With `sync`, the WAL (this commit and every
    /// one before it) is fsynced before returning.
    fn commit_point(
        &mut self,
        sql: &str,
        params: &[SqlValue],
        sync: bool,
    ) -> Result<u64, SqlError> {
        self.check_call(sql, params)?;
        if self.in_transaction() {
            return self.commit_durable(sql, params, sync);
        }
        // Refused before anything runs: a statement that opens or controls
        // a transaction makes nothing durable, and `synchronous` could not
        // be restored inside the transaction it opened.
        let tx_seen = Arc::clone(&self.tx_seen);
        let stops = Arc::clone(&self.guest_stops);
        let controls = self.guest(|conn| {
            tx_seen.store(false, Ordering::Relaxed);
            stops.prepares(|| conn.prepare(sql))?;
            Ok(tx_seen.load(Ordering::Relaxed))
        })?;
        if controls {
            return Err(SqlError::new(
                crate::SqlErrorKind::NotAllowed,
                "exec-durable does not open or control a transaction: run BEGIN (or SAVEPOINT) \
                 and the transaction's statements with exec, then exec-durable(\"COMMIT\")",
            ));
        }
        if !sync {
            return self.exec(sql, params);
        }
        #[cfg(feature = "fault-injection")]
        crate::faults::note_local_sync();
        self.internal_pragma("synchronous", "FULL")?;
        self.sync_full = true;
        let result = self.exec(sql, params);
        let restore = self.internal_pragma("synchronous", "NORMAL");
        if restore.is_ok() {
            self.sync_full = false;
        }
        let changed = result?;
        restore?;
        // `synchronous = FULL` syncs at a commit that wrote WAL frames; a
        // statement that changed nothing (an `UPDATE` matching no row, an
        // `INSERT ... ON CONFLICT DO NOTHING`) writes none, so SQLite syncs
        // nothing and the plain commits before it would stay unsynced. The
        // call covers them: fsync the WAL, as `commit_durable` does.
        self.sync_wal()?;
        Ok(changed)
    }

    /// `exec-durable` with a transaction open. SQLite refuses to change
    /// `synchronous` inside a transaction, so the statement runs as is and,
    /// once it has committed, with `sync` the WAL is fsynced (what
    /// `synchronous = FULL` does at commit). No checkpoint: while capturing, the WAL must keep
    /// its frames until [`take_changes`](Self::take_changes).
    fn commit_durable(
        &mut self,
        sql: &str,
        params: &[SqlValue],
        sync: bool,
    ) -> Result<u64, SqlError> {
        let refused = || {
            SqlError::new(
                crate::SqlErrorKind::NotAllowed,
                "inside a transaction, exec-durable only runs the COMMIT: run the \
                 transaction's statements with exec, then exec-durable(\"COMMIT\")",
            )
        };
        let commit_seen = Arc::clone(&self.commit_seen);
        let stops = Arc::clone(&self.guest_stops);
        let ended = self.guest(|conn| {
            commit_seen.store(false, Ordering::Relaxed);
            let mut stmt = stops.prepares(|| conn.prepare(sql))?;
            // Decided before it runs: any other statement would land in the
            // open transaction, not durably.
            if !commit_seen.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let changed = stmt.execute(bind(params))?;
            Ok(Some((changed, conn.is_autocommit())))
        })?;
        let Some((changed, true)) = ended else {
            return Err(refused());
        };
        if sync {
            #[cfg(feature = "fault-injection")]
            crate::faults::note_local_sync();
            self.sync_wal()?;
        }
        Ok(u64::try_from(changed).unwrap_or(u64::MAX))
    }

    /// `storage.flush` on a single node (ADR 0034, section 4): fsyncs every
    /// commit made so far, those of plain `exec` included, without running
    /// a statement. Refused with `not-allowed` inside an open transaction,
    /// changing nothing: nothing in it can be made durable.
    pub fn sync_committed(&mut self) -> Result<(), SqlError> {
        self.flushable()?;
        #[cfg(feature = "fault-injection")]
        crate::faults::note_local_sync();
        self.sync_wal()
    }

    /// Whether `storage.flush` may run now (ADR 0034, section 4): not inside
    /// an open transaction, nor after SQLite rolled the event's transaction
    /// back under the guest (which still believes it open, and whose every
    /// later statement is refused).
    ///
    /// # Errors
    /// `not-allowed`, saying which.
    pub fn flushable(&self) -> Result<(), SqlError> {
        if self.transaction_aborted {
            return Err(transaction_lost());
        }
        if self.in_transaction() {
            return Err(SqlError::new(
                crate::SqlErrorKind::NotAllowed,
                "flush inside a transaction: commit or roll back first",
            ));
        }
        Ok(())
    }

    /// Fsyncs the WAL file, so every commit written to it is on disk.
    fn sync_wal(&self) -> Result<(), SqlError> {
        let wal = crate::files::with_suffix(&self.path, crate::files::WAL);
        let synced = std::fs::File::open(&wal).and_then(|f| f.sync_all());
        #[cfg(feature = "fault-injection")]
        if synced.is_ok() {
            crate::faults::note_wal_sync();
        }
        match synced {
            // No WAL: nothing written since the last checkpoint, which
            // synced the main file.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(SqlError::new(
                crate::SqlErrorKind::Internal,
                format!("committed but not fsynced: {e}"),
            )),
            Ok(()) => Ok(()),
        }
    }

    /// Reads the guest's tables for the host, which has the guest's SQL and no
    /// more rights. It is none of an event's: it takes no turn, a cut or an
    /// event's end does not stop it, and it has a budget of its own, whatever
    /// the event used. Not [`Self::query`], which is for a guest's call.
    pub fn host_query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Rows, SqlError> {
        let stops = Arc::clone(&self.guest_stops);
        let call = stops.call.swap(0, Ordering::Relaxed);
        let began = stops.began.load(Ordering::Relaxed);
        let used = std::mem::take(&mut self.sql_cpu_used);
        let aborted = std::mem::take(&mut self.transaction_aborted);
        let rows = self.query(sql, params);
        self.transaction_aborted |= aborted;
        self.sql_cpu_used = used;
        stops.began.store(began, Ordering::Relaxed);
        stops.call.store(call, Ordering::Relaxed);
        rows
    }

    /// Runs one statement of a guest's call ([`Self::statement_cut`]) and
    /// returns its rows. A write (`RETURNING`) whose rows are more than the
    /// result may hold writes nothing: inside the guest's transaction, that
    /// statement alone is undone. The host's own reads: [`Self::host_query`].
    pub fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Rows, SqlError> {
        self.check_call(sql, params)?;
        let max = self.max_result_bytes;
        let wal = self.wal_limit();
        let why = self.wal_full_why();
        let seen = self.seen();
        let wal_cap = Arc::clone(&self.wal_cap);
        let stops = Arc::clone(&self.guest_stops);
        self.guest(|conn| {
            let mut stmt = prepare_guest(conn, sql, &seen, &stops)?;
            refuse_writes_if(|| wal_over(wal.as_ref()), why, &stmt)?;
            watch(&stmt, wal.as_ref(), &wal_cap, &stops);
            stops
                .rollback
                .store(seen.rollback.load(Ordering::Relaxed), Ordering::Relaxed);
            let remaining = std::cell::Cell::new(max);
            let charge = |bytes: usize| {
                let left = remaining.get().checked_sub(bytes).ok_or_else(|| {
                    SqlError::new(
                        crate::SqlErrorKind::QuotaExceeded,
                        format!("result larger than {max} bytes; select less or page through it"),
                    )
                })?;
                remaining.set(left);
                Ok::<_, SqlError>(())
            };
            // Check borrowed names before allocating either the vector or its
            // strings. Even an empty result retains its column names.
            charge(RESULT_BASE_OVERHEAD)?;
            // Charged once: SQLite may prepare a statement again as it starts,
            // and its names are then read again in place of the first.
            let before_names = remaining.get();
            let names = |stmt: &rusqlite::Statement<'_>| {
                remaining.set(before_names);
                for name in stmt.column_names() {
                    charge(RESULT_COLUMN_OVERHEAD)?;
                    charge(name.len())?;
                }
                let mut columns = Vec::with_capacity(stmt.column_count());
                columns.extend(stmt.column_names().map(String::from));
                Ok::<_, SqlError>(columns)
            };
            let mut columns = names(&stmt)?;
            let writes = returning(&stmt);
            let mut undo = Undo::before(&stmt, conn, &stops)?;
            let mut rows = stmt.query(bind(params))?;
            let mut values = Vec::new();
            let read = |row: &rusqlite::Row<'_>, width: usize| {
                charge(RESULT_ROW_OVERHEAD)?;
                for _ in 0..width {
                    charge(RESULT_CELL_OVERHEAD)?;
                }
                let mut out = Vec::with_capacity(width);
                for i in 0..width {
                    use rusqlite::types::ValueRef;
                    let value = row.get_ref(i)?;
                    let value = match value {
                        ValueRef::Text(text) => {
                            // Preserve lossy UTF-8 conversion, but charge its
                            // expanded length before copying and reserve exactly
                            // that length so conversion cannot leave spare space.
                            let mut len = 0;
                            for chunk in text.utf8_chunks() {
                                let bytes = chunk.valid().len()
                                    + if chunk.invalid().is_empty() { 0 } else { 3 };
                                charge(bytes)?;
                                len += bytes;
                            }
                            let mut owned = String::with_capacity(len);
                            for chunk in text.utf8_chunks() {
                                owned.push_str(chunk.valid());
                                if !chunk.invalid().is_empty() {
                                    owned.push('\u{fffd}');
                                }
                            }
                            SqlValue::Text(owned)
                        }
                        ValueRef::Blob(blob) => {
                            charge(blob.len())?;
                            SqlValue::Blob(blob.to_vec())
                        }
                        _ => SqlValue::from(value),
                    };
                    out.push(value);
                }
                Ok::<_, SqlError>(out)
            };
            loop {
                let out = match rows.next() {
                    Ok(None) => break,
                    Ok(Some(row)) => {
                        // Prepared again by SQLite as it started, if another
                        // connection changed the schema: its columns may be
                        // others than those read before.
                        let named = if values.is_empty() && prepared_again(row.as_ref()) {
                            names(row.as_ref()).map(|now| columns = now)
                        } else {
                            Ok(())
                        };
                        named.and_then(|()| read(row, columns.len()))
                    }
                    // SQLite undid the statement, or the transaction.
                    Err(e) => {
                        drop(rows);
                        let _ = undo.close(true);
                        return Err(e.into());
                    }
                };
                let out = match out {
                    Ok(out) => out,
                    Err(e) => {
                        if writes {
                            undo.give_up(rows)?;
                        }
                        return Err(e);
                    }
                };
                // Avoid Vec's minimum initial capacity of four; explicit
                // doubling keeps spare row slots within RESULT_ROW_OVERHEAD.
                if values.len() == values.capacity() {
                    values.reserve_exact(values.len().max(1));
                }
                values.push(out);
            }
            drop(rows);
            if values.is_empty() && prepared_again(&stmt) {
                match names(&stmt) {
                    Ok(now) => columns = now,
                    // It is saved by now: no refusal may follow.
                    Err(_) if writes => {
                        columns = stmt.column_names().map(String::from).collect();
                    }
                    Err(e) => return Err(e),
                }
            }
            undo.close(true)?;
            stmt.ran();
            Ok(Rows { columns, values })
        })
    }

    /// Ends an event: rolls back a transaction the guest left open.
    /// Returns whether a rollback happened.
    pub fn end_event(&mut self) -> Result<bool, SqlError> {
        self.guest_stops.end_turn();
        self.guest_stops.began.store(0, Ordering::Relaxed);
        self.was_long = self.long_sql();
        // The next event gets the full SQL CPU budget, and statements again.
        self.sql_cpu_used = Duration::ZERO;
        self.transaction_aborted = false;
        self.guest_stops.call.store(0, Ordering::Relaxed);
        self.guest_stops.ends.store(0, Ordering::Relaxed);
        self.roll_back_open()
    }

    /// Ends what an instance's start functions ran, as [`Self::end_event`] does. They say
    /// nothing of the events of their actor: whether the last of these was long stays known.
    pub fn end_start(&mut self) -> Result<bool, SqlError> {
        let was_long = self.was_long;
        let ended = self.end_event();
        self.was_long |= was_long;
        ended
    }

    /// Rolls back a transaction the guest left open, for host statements
    /// that are to run after its last one and before [`Self::end_event`],
    /// which ends the event, once. Returns whether there was one.
    pub fn roll_back_open(&mut self) -> Result<bool, SqlError> {
        let rolled_back = !self.conn.is_autocommit();
        if rolled_back {
            self.guest_stops.stuck.store(true, Ordering::Relaxed);
        }
        self.ready()?;
        // A safety net: never leave an event's FULL behind.
        if self.sync_full {
            self.internal_pragma("synchronous", "NORMAL")?;
            self.sync_full = false;
        }
        Ok(rolled_back)
    }

    /// Extra check for ADR 0054 amendment 30. A fence can share a batched
    /// segment with other work. Reject any guest schema, alarm or host
    /// state outside the delete and fence, including an init marker.
    /// The caller checks the delete label against the parent separately.
    pub fn only_delete_fence(&mut self, generation: u64) -> Result<bool, SqlError> {
        self.internal(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM main._wasmkeep_meta
                               WHERE key = 'owner_fence' AND value = ?1)
                    AND EXISTS(SELECT 1 FROM main._wasmkeep_meta WHERE key = 'operator_delete' AND value <> '')
                    AND (SELECT user_version FROM pragma_user_version) = 0
                    AND NOT EXISTS(SELECT 1 FROM main._wasmkeep_alarm)
                    AND NOT EXISTS(SELECT 1 FROM main.sqlite_schema
                        WHERE name NOT IN ('_wasmkeep_meta', 'sqlite_autoindex__wasmkeep_meta_1',
                                           '_wasmkeep_alarm'))
                    AND NOT EXISTS(SELECT 1 FROM main._wasmkeep_meta WHERE key IS NULL OR key NOT IN
                        ('format', 'address', 'blob_incarnation', 'operator_delete',
                         'operator_restore', 'replaced', 'owner_fence'))",
                [generation.to_string()],
                |r| r.get(0),
            )
        })
    }

    /// A host metadata value (e.g. the component version `on-init` last ran
    /// for). Stored in `_wasmkeep_meta`, invisible to guests.
    pub fn meta(&mut self, key: &str) -> Result<Option<String>, SqlError> {
        #[cfg(feature = "fault-injection")]
        if crate::faults::take(&format!("meta:{key}")) {
            return Err(SqlError::new(
                crate::SqlErrorKind::Internal,
                "disk I/O error (injected)",
            ));
        }
        self.internal(|conn| {
            conn.query_row(
                "SELECT value FROM main._wasmkeep_meta WHERE key = ?1",
                [key],
                |r| r.get(0),
            )
            .optional()
        })
    }

    /// Sets a host metadata value.
    pub fn set_meta(&mut self, key: &str, value: &str) -> Result<(), SqlError> {
        #[cfg(feature = "fault-injection")]
        if crate::faults::take(&format!("set_meta:{key}")) {
            return Err(SqlError::new(
                crate::SqlErrorKind::Internal,
                "disk I/O error (injected)",
            ));
        }
        self.internal(|conn| {
            conn.execute(
                "INSERT INTO main._wasmkeep_meta (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                [key, value],
            )
            .map(drop)
        })
    }

    /// Sets several host metadata values in one statement: a crash leaves
    /// all of them or none.
    pub fn set_metas(&mut self, values: &[(&str, &str)]) -> Result<(), SqlError> {
        #[cfg(feature = "fault-injection")]
        for (key, _) in values {
            if crate::faults::take(&format!("set_meta:{key}")) {
                return Err(SqlError::new(
                    crate::SqlErrorKind::Internal,
                    "disk I/O error (injected)",
                ));
            }
        }
        if values.is_empty() {
            return Ok(());
        }
        let rows = vec!["(?, ?)"; values.len()].join(", ");
        self.internal(|conn| {
            conn.execute(
                &format!(
                    "INSERT INTO main._wasmkeep_meta (key, value) VALUES {rows}
                     ON CONFLICT (key) DO UPDATE SET value = excluded.value"
                ),
                rusqlite::params_from_iter(values.iter().flat_map(|(k, v)| [*k, *v])),
            )
            .map(drop)
        })
    }

    /// Removes a host metadata value, if there is one.
    pub fn delete_meta(&mut self, key: &str) -> Result<(), SqlError> {
        #[cfg(feature = "fault-injection")]
        if crate::faults::take(&format!("delete_meta:{key}")) {
            return Err(SqlError::new(
                crate::SqlErrorKind::Internal,
                "disk I/O error (injected)",
            ));
        }
        self.internal(|conn| {
            conn.execute("DELETE FROM main._wasmkeep_meta WHERE key = ?1", [key])
                .map(drop)
        })
    }

    /// The pending alarm (ms since the Unix epoch), if any.
    ///
    /// Alarm writes go through the same connection as the guest's
    /// statements, so inside a guest transaction they commit or roll back
    /// with it.
    pub fn alarm(&mut self) -> Result<Option<u64>, SqlError> {
        if let Some(at) = self.committed_alarm {
            self.ready()?;
            return Ok(at);
        }
        let at: Option<i64> = self.internal(|conn| {
            conn.query_row(
                "SELECT at FROM main._wasmkeep_alarm WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .optional()
        })?;
        let at = at.map(|v| u64::try_from(v).unwrap_or(0));
        // Inside a transaction the row may still be rolled back.
        if self.conn.is_autocommit() {
            self.committed_alarm = Some(at);
        }
        Ok(at)
    }

    /// Replaces the pending alarm.
    pub fn set_alarm(&mut self, at: u64) -> Result<(), SqlError> {
        self.committed_alarm = None;
        let at = i64::try_from(at).unwrap_or(i64::MAX);
        self.internal(|conn| {
            conn.execute(
                "INSERT INTO main._wasmkeep_alarm (id, at) VALUES (1, ?1)
                 ON CONFLICT (id) DO UPDATE SET at = excluded.at",
                [at],
            )
            .map(drop)
        })
    }

    /// Cancels the pending alarm.
    pub fn clear_alarm(&mut self) -> Result<(), SqlError> {
        self.committed_alarm = None;
        self.internal(|conn| {
            conn.execute("DELETE FROM main._wasmkeep_alarm", [])
                .map(drop)
        })
    }

    fn internal_pragma(&mut self, name: &str, value: &str) -> Result<(), SqlError> {
        self.internal(|conn| conn.pragma_update(None, name, value))
    }

    /// Runs a host statement: past the sandbox, but with triggers and
    /// foreign key enforcement off, so it runs nothing the guest wrote (a
    /// trigger, or a cascade from a host table into a guest's), and under
    /// the statement deadline.
    fn internal<T>(
        &mut self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, SqlError> {
        use rusqlite::config::DbConfig;
        self.ready()?;
        // The settings below make SQLite prepare every statement again, and
        // the host's statements may change the schema.
        self.guest_stops.kept_stale.store(true, Ordering::Relaxed);
        // `PRAGMA foreign_keys` cannot change inside a transaction (host
        // statements run in the guest's); the connection setting can.
        let fkeys = self.conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY)?;
        let triggers = self
            .conn
            .db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER)?;
        let in_transaction = !self.conn.is_autocommit();
        let limit = u64::try_from(self.max_statement_time.as_millis()).unwrap_or(u64::MAX);
        let (result, restored) = {
            // Restores the settings, the flag and the deadline even if `f`
            // panics.
            let mut host = HostMode {
                conn: &self.conn,
                internal: &self.internal,
                deadline: &self.deadline,
                fkeys,
                triggers,
                restored: false,
            };
            self.internal.store(true, Ordering::Relaxed);
            self.deadline
                .store(clock_ms().saturating_add(limit).max(1), Ordering::Relaxed);
            let result = self
                .conn
                .set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, false)
                .and_then(|_| {
                    self.conn
                        .set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, false)
                })
                .and_then(|_| f(&self.conn));
            (result, host.restore())
        };
        // As for a guest statement: an interrupted host statement rolls the
        // guest's transaction back.
        if result.is_err() && in_transaction && self.conn.is_autocommit() {
            self.transaction_aborted = true;
        }
        let value = result?;
        restored?;
        Ok(value)
    }
}

/// Stops the statements of one guest call if dropped before
/// [`Self::finished`]: the call's future was, because its event was cut
/// ([`ActorDb::statement_cut`]).
#[derive(Debug)]
#[must_use = "dropped at once, it stops the call"]
pub struct StatementCut {
    /// The call; 0 once it finished.
    call: u64,
    stops: Arc<GuestStops>,
}

impl StatementCut {
    /// The call ended by itself: nothing to stop, and what runs until the
    /// next call is the host's.
    pub fn finished(mut self) {
        let call = std::mem::take(&mut self.call);
        let running = &self.stops.call;
        // Not that of a call after this one.
        let _ = running.compare_exchange(call, 0, Ordering::Relaxed, Ordering::Relaxed);
    }
}

impl Drop for StatementCut {
    fn drop(&mut self) {
        self.stops.cut.fetch_max(self.call, Ordering::Relaxed);
    }
}

/// What a statement answers once SQLite rolled back the transaction the
/// guest believes open.
fn transaction_lost() -> SqlError {
    SqlError::new(
        crate::SqlErrorKind::NotAllowed,
        "this event's transaction was rolled back when one of its statements failed \
         (stopped at its deadline or CPU budget, say); nothing more runs in this event",
    )
}

fn event_cut() -> SqlError {
    SqlError::new(
        crate::SqlErrorKind::QuotaExceeded,
        "the event was ended while its SQL ran",
    )
}

/// What [`ActorDb::internal`] changes for a host statement, restored when
/// dropped (also on a panic) if not before.
struct HostMode<'a> {
    conn: &'a Connection,
    internal: &'a AtomicBool,
    deadline: &'a AtomicU64,
    fkeys: bool,
    triggers: bool,
    restored: bool,
}

impl HostMode<'_> {
    fn restore(&mut self) -> rusqlite::Result<()> {
        use rusqlite::config::DbConfig;
        self.restored = true;
        self.deadline.store(0, Ordering::Relaxed);
        self.internal.store(false, Ordering::Relaxed);
        self.conn
            .set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, self.triggers)?;
        self.conn
            .set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, self.fkeys)?;
        Ok(())
    }
}

impl Drop for HostMode<'_> {
    fn drop(&mut self) {
        if !self.restored {
            let _ = self.restore();
        }
    }
}

fn bind(params: &[SqlValue]) -> rusqlite::ParamsFromIter<Vec<rusqlite::types::Value>> {
    rusqlite::params_from_iter(
        params
            .iter()
            .map(rusqlite::types::Value::from)
            .collect::<Vec<_>>(),
    )
}

/// Tables reserved for the host. Guests can neither read nor write them.
const RESERVED_PREFIX: &str = "_wasmkeep_";
/// The prefix without its last underscore: a virtual table of this name
/// would have the module's own tables under the prefix (`_wasmkeep_data`,
/// say). Nothing new takes it; one a database already has stays usable.
const RESERVED_BARE: &str = "_wasmkeep";

/// A guest schema object that uses the reserved prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservedObject {
    /// `table`, `view`, `index` or `trigger`, as `sqlite_schema` says.
    pub kind: String,
    /// Its name, as the guest wrote it.
    pub name: String,
    pub uses: ReservedUse,
}

/// How a [`ReservedObject`] uses the reserved prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservedUse {
    /// Its name has it.
    Named,
    /// Its definition names something that has it (a foreign key to a
    /// host table, say).
    References,
}

/// SQLite virtual machine steps between two looks at the clock. Few,
/// because one step can take milliseconds (a function over a value of
/// 16 MiB). SQLite looks only where a loop turns and where a statement
/// returns a row: the steps that compute one row all run, however few this
/// says.
const PROGRESS_STEPS: std::ffi::c_int = 100;

// SQLite limits on guest connections: each bounds what one statement can
// make SQLite allocate or compute. SQLite applies the column, argument and
// depth limits while it loads the schema, too: one lower than what a
// stored table or CHECK, DEFAULT, generated-column or index expression
// already uses makes the whole database unreadable. Those stay where an
// existing database cannot already be past them.
/// Columns in a table, index or result: SQLite's own maximum (2000), as
/// set explicitly; lower, a wider existing table would fail to load.
const GUEST_MAX_COLUMNS: i32 = 2000;
/// Arguments to one function call: SQLite's default (1000), as set
/// explicitly.
const GUEST_MAX_FUNCTION_ARGS: i32 = 1000;
/// Depth of an expression tree: SQLite's default (1000), as set explicitly.
const GUEST_MAX_EXPR_DEPTH: i32 = 1000;
/// Terms of a compound `SELECT`: SQLite's default (500), as set explicitly
/// (SQLite applies it to stored views and triggers as it loads them).
const GUEST_MAX_COMPOUND_SELECT: i32 = 500;
/// Instructions in one compiled statement (SQLite: 250,000,000). Past it
/// SQLite answers "out of memory".
const GUEST_MAX_VDBE_OPS: i32 = 2_000_000;
/// Bytes in a `LIKE` or `GLOB` pattern: SQLite's default (50,000), as set
/// explicitly. The host's `like` and `glob` check it as SQLite's do; a
/// match costs up to the value's length times the pattern's, under the
/// statement's budgets ([`crate::guest_functions`]).
const GUEST_MAX_LIKE_PATTERN: i32 = 50_000;
/// rusqlite's busy timeout, which a checkpoint that does not wait for
/// readers sets aside for a moment.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// The WAL's header and each frame's header, in bytes.
const WAL_HEADER_BYTES: u64 = 32;
const WAL_FRAME_HEADER_BYTES: u64 = 24;

/// Virtual table modules guests may use; others (and `fts3_tokenizer`,
/// which takes a raw function pointer) could reach into the host.
const ALLOWED_MODULES: &[&str] = &["fts3", "fts4", "fts5", "rtree", "rtree_i32"];

/// Virtual tables that exist without being created and describe the
/// database file: every table in it, the host's included, with its sizes,
/// or its raw pages.
const DENIED_TABLES: &[&str] = &["dbstat", "sqlite_dbpage"];

/// Functions guests may not call.
const DENIED_FUNCTIONS: &[&str] = &["load_extension", "fts3_tokenizer"];

/// Milliseconds on a monotonic clock, for statement deadlines.
/// CPU time the calling thread has used, in ns from an arbitrary origin.
/// Only readings on one thread are compared.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    u64::try_from(t.tv_sec)
        .unwrap_or(0)
        .saturating_mul(1_000_000_000)
        .saturating_add(u64::try_from(t.tv_nsec).unwrap_or(0))
}

/// Elsewhere, wall time (a preempted statement is charged its wait too).
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn thread_cpu_ns() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    u64::try_from(START.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// What [`clock_ms`] and [`clock_ns_at`] count from.
fn clock_start() -> Instant {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *START.get_or_init(Instant::now)
}

pub(crate) fn clock_ms() -> u64 {
    u64::try_from(clock_start().elapsed().as_millis())
        .unwrap_or(u64::MAX)
        .saturating_add(1)
}

/// `at` as a number, for an atomic: exact, and never 0.
pub(crate) fn clock_ns_at(at: Instant) -> u64 {
    let ns = at.saturating_duration_since(clock_start()).as_nanos();
    u64::try_from(ns).unwrap_or(u64::MAX).max(1)
}

fn table_name<'a>(action: &AuthAction<'a>) -> Option<&'a str> {
    use AuthAction as A;
    match *action {
        A::CreateIndex { table_name, .. }
        | A::CreateTable { table_name }
        | A::CreateTempIndex { table_name, .. }
        | A::CreateTempTable { table_name }
        | A::CreateTempTrigger { table_name, .. }
        | A::CreateTrigger { table_name, .. }
        | A::Delete { table_name }
        | A::DropIndex { table_name, .. }
        | A::DropTable { table_name }
        | A::DropTempIndex { table_name, .. }
        | A::DropTempTable { table_name }
        | A::DropTempTrigger { table_name, .. }
        | A::DropTrigger { table_name, .. }
        | A::Insert { table_name }
        | A::Read { table_name, .. }
        | A::Update { table_name, .. }
        | A::AlterTable { table_name, .. }
        | A::Analyze { table_name }
        | A::CreateVtable { table_name, .. }
        | A::DropVtable { table_name, .. } => Some(table_name),
        _ => None,
    }
}

/// The name of the index, trigger or view an action creates, drops or
/// rebuilds.
fn object_name<'a>(action: &AuthAction<'a>) -> Option<&'a str> {
    use AuthAction as A;
    match *action {
        A::CreateIndex { index_name, .. }
        | A::DropIndex { index_name, .. }
        | A::Reindex { index_name } => Some(index_name),
        A::CreateTrigger { trigger_name, .. } | A::DropTrigger { trigger_name, .. } => {
            Some(trigger_name)
        }
        A::CreateView { view_name } | A::DropView { view_name } => Some(view_name),
        _ => None,
    }
}

/// The guest's sandbox: what a guest statement may do. Anything not named
/// here is refused, including actions a later SQLite adds. Rename targets
/// and foreign key parents are not reported to an authorizer; see
/// [`prepare_guest`].
fn authorize(ctx: &AuthContext<'_>) -> Authorization {
    use AuthAction as A;
    if table_name(&ctx.action).is_some_and(is_reserved)
        || object_name(&ctx.action).is_some_and(is_reserved)
    {
        return Authorization::Deny;
    }
    if let A::CreateTable { table_name: name }
    | A::CreateVtable {
        table_name: name, ..
    }
    | A::CreateIndex {
        index_name: name, ..
    }
    | A::CreateTrigger {
        trigger_name: name, ..
    }
    | A::CreateView { view_name: name } = ctx.action
        && name.eq_ignore_ascii_case(RESERVED_BARE)
    {
        return Authorization::Deny;
    }
    if let A::Read { table_name, .. } | A::CreateTable { table_name } = ctx.action
        && DENIED_TABLES
            .iter()
            .any(|t| t.eq_ignore_ascii_case(table_name))
    {
        return Authorization::Deny;
    }
    match ctx.action {
        A::Select
        | A::Recursive
        | A::Read { .. }
        | A::Insert { .. }
        | A::Update { .. }
        | A::Delete { .. }
        | A::CreateTable { .. }
        | A::CreateIndex { .. }
        | A::CreateTrigger { .. }
        | A::CreateView { .. }
        | A::DropTable { .. }
        | A::DropIndex { .. }
        | A::DropTrigger { .. }
        | A::DropView { .. }
        | A::AlterTable { .. }
        | A::Reindex { .. }
        | A::Analyze { .. }
        | A::Transaction { .. }
        | A::Savepoint { .. } => Authorization::Allow,
        AuthAction::CreateVtable { module_name, .. }
        | AuthAction::DropVtable { module_name, .. } => {
            if ALLOWED_MODULES
                .iter()
                .any(|m| m.eq_ignore_ascii_case(module_name))
            {
                Authorization::Allow
            } else {
                Authorization::Deny
            }
        }
        // Read only: rtree asks for it when it creates its tables.
        AuthAction::Pragma {
            pragma_name,
            pragma_value: None,
        } if pragma_name.eq_ignore_ascii_case("page_size") => Authorization::Allow,
        AuthAction::Pragma { pragma_name, .. } => {
            if ALLOWED_PRAGMAS.contains(&pragma_name.to_ascii_lowercase().as_str()) {
                Authorization::Allow
            } else {
                Authorization::Deny
            }
        }
        AuthAction::Function { function_name } => {
            if DENIED_FUNCTIONS
                .iter()
                .any(|f| f.eq_ignore_ascii_case(function_name))
            {
                Authorization::Deny
            } else {
                Authorization::Allow
            }
        }
        // `ATTACH`, `DETACH`; temporary tables, views, triggers and indexes
        // (the temp schema is not under the size cap, and a temp table
        // renamed onto a host table's name would shadow it); anything else.
        _ => Authorization::Deny,
    }
}

/// What [`prepare_data_root`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataRoot {
    /// It did not exist: created for this account alone (0700 on Unix).
    Created,
    /// It exists and other accounts cannot read it.
    Private,
    /// It exists and its group or other accounts may read it (its mode,
    /// left unchanged).
    Loose(u32),
}

/// Fsyncs every directory above `dir`, up to the filesystem's root. The
/// chain is the resolved one, so a symlink in the configured path leads to
/// the directories that really hold the entries.
///
/// An ancestor this account may not open is skipped only when the entry
/// it holds belongs to another account: this process cannot have created
/// that entry, so whoever did is trusted to have made it durable. When the
/// entry is this account's own (an earlier start may have created it and
/// stopped before its fsync), the start fails rather than trust it.
fn sync_ancestors(dir: &Path) -> std::io::Result<()> {
    let dir = std::fs::canonicalize(dir)?;
    let mut child: &Path = &dir;
    let mut at = dir.parent();
    while let Some(d) = at {
        match crate::files::sync_dir(d) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied && foreign(child) => {
                tracing::debug!(dir = %d.display(), "cannot open a directory above the data directory to fsync it; its entry belongs to another account");
            }
            Err(e) => return Err(e),
        }
        child = d;
        at = d.parent();
    }
    Ok(())
}

/// Whether `path` is known to belong to another account than this
/// process's effective one. Unknown counts as ours.
fn foreign(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::symlink_metadata(path)
            .is_ok_and(|m| m.uid() != rustix::process::geteuid().as_raw())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

/// Creates the data directory for this account alone if it does not exist
/// yet. An existing one is never changed: it is reported [`DataRoot::Loose`]
/// when its group or other accounts can read it. Only the directory itself
/// gets the mode; missing parents are created as usual.
///
/// # Errors
/// It cannot be created or read.
pub fn prepare_data_root(dir: &Path) -> std::io::Result<DataRoot> {
    let parent = dir.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::create_dir_all(parent)?;
    }
    #[allow(unused_mut)] // only Unix sets a mode
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    let created = match builder.create(dir) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(e) => return Err(e),
    };
    // At every start, created now or found, the data directory and each
    // directory above it are fsynced into their parents, up to the
    // filesystem's root: an earlier start may have created some of them
    // and stopped before its fsyncs. A handful of fsyncs, once per start.
    sync_ancestors(dir)?;
    if created {
        return Ok(DataRoot::Created);
    }
    let meta = std::fs::metadata(dir)?;
    if !meta.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("{} is not a directory", dir.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Ok(DataRoot::Loose(mode));
        }
    }
    Ok(DataRoot::Private)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;
    use crate::turns::bounded;

    /// Once its transaction is lost, an event's SQL is not prepared any more:
    /// that would be under none of its limits.
    #[test]
    fn nothing_is_prepared_after_a_transaction_is_lost() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.exec("CREATE TABLE t (a PRIMARY KEY)", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.exec("INSERT OR ROLLBACK INTO t VALUES (1)", &[])
            .unwrap_err();
        // The authorizer notes the one kind, as SQLite prepares it.
        db.ddl_seen.store(false, Ordering::Relaxed);
        for sql in [
            "CREATE TABLE u (a)",
            "/* ROLLBACK */ CREATE TABLE u (a)",
            "ROLLBACK; CREATE TABLE u (a)",
        ] {
            let err = db.exec(sql, &[]).unwrap_err();
            assert_eq!(err.kind, crate::SqlErrorKind::NotAllowed, "{sql}: {err:?}");
            assert!(!db.ddl_seen.load(Ordering::Relaxed), "{sql}: prepared");
        }
        assert_eq!(db.exec("ROLLBACK", &[]).unwrap(), 0, "what happened");
        db.end_event().unwrap();
        db.exec("CREATE TABLE u (a)", &[]).unwrap();
    }

    #[test]
    fn a_build_with_another_sqlite_is_refused() {
        let built = check_sqlite().unwrap();
        let unchanged = option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1");
        assert_eq!(built == Sqlite::AsPublished, unchanged);
        // The mark is the one that the build puts there.
        let changes = include_str!("../../../vendor/libsqlite3-sys/stops.rs");
        let mark = format!("const MARK: &str = \"{SQLITE_MARK}\";");
        assert_eq!(changes.matches(&mark).count(), 1);
        let marked = format!("2026-10-16 14:45:20 555e07ef33f6{SQLITE_MARK}");
        for (id, unchanged, fits) in [
            (marked.as_str(), false, true),
            ("2026-10-16 14:45:20 555e07ef33f6ca76", false, false),
            ("2026-10-16 14:45:20 555e07ef33f6ca76", true, true),
            (marked.as_str(), true, false),
        ] {
            assert_eq!(expected_sqlite(id, unchanged).is_ok(), fits, "{id}");
        }
    }

    /// Statements of the guest's, the host's authorizer and limits around them,
    /// stopped at every look: each answers as a stop, not as something that
    /// is not allowed, also where SQLite prepares statements of its own inside
    /// it. In a transaction, a write takes all of it with it.
    #[test]
    fn a_guests_statement_stopped_at_any_look_is_a_stop() {
        if check_sqlite().unwrap() == Sqlite::AsPublished {
            // It looks at the return too, and may answer a stop for what is done.
            println!("SKIPPED, SQLite as published: {}:{}", file!(), line!());
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        // As the handler of `open`, but asked before each step.
        let budget = crate::guest_functions::Budget {
            deadline: Arc::clone(&db.deadline),
            guest: Arc::clone(&db.guest_stops),
        };
        let mut look = Look::new(&budget);
        db.conn
            .progress_handler(1, Some(move || look.stops(|_| false)))
            .unwrap();
        for sql in [
            "CREATE TABLE t (a PRIMARY KEY, b)",
            "CREATE VIEW v AS SELECT a, b FROM t",
            "CREATE VIEW w AS SELECT x.a FROM v x, v y",
            "CREATE VIRTUAL TABLE f5 USING fts5(a)",
            "CREATE VIRTUAL TABLE f4 USING fts4(a)",
            "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1)",
            "INSERT INTO t VALUES (1, 'one two'), (2, 'two three')",
            "INSERT INTO f5 SELECT b FROM t",
            "INSERT INTO f4 SELECT b FROM t",
            "INSERT INTO r SELECT a, a, a + 1 FROM t",
        ] {
            db.exec(sql, &[]).unwrap();
        }
        db.end_event().unwrap();
        let all = |db: &mut ActorDb| -> Vec<Rows> {
            let read = [
                "SELECT * FROM t",
                "SELECT rowid, a FROM f5",
                "SELECT docid, a FROM f4",
                "SELECT * FROM r",
                "SELECT count(*), sum(length(block)) FROM f5_data",
                "SELECT count(*) FROM f4_segdir",
            ];
            read.map(|sql| db.query(sql, &[]).unwrap()).into()
        };
        let mut before = all(&mut db);
        let mut stops = 0;
        for (sql, writes) in [
            ("INSERT INTO t VALUES (3, 'three')", true),
            ("INSERT INTO f5 VALUES ('three four')", true),
            ("DELETE FROM f5 WHERE rowid = 1", true),
            ("INSERT INTO f4 VALUES ('three four')", true),
            ("DELETE FROM f4 WHERE docid = 1", true),
            ("UPDATE r SET x1 = x1 + 1 WHERE id = 1", true),
            (
                "SELECT rowid FROM f5 WHERE f5 MATCH 'two' ORDER BY rank",
                false,
            ),
            ("SELECT docid FROM f4 WHERE f4 MATCH 'two'", false),
            ("SELECT id FROM r WHERE x0 > 1", false),
            ("SELECT a FROM w LIMIT 1", false),
            ("SELECT count(*) FROM w", false),
        ] {
            let run = |db: &mut ActorDb| {
                if writes {
                    db.exec(sql, &[]).map(drop)
                } else {
                    db.query(sql, &[]).map(drop)
                }
            };
            // By itself last: it ends by writing.
            for in_transaction in [true, false] {
                let mut begun = false;
                for at in 1.. {
                    if in_transaction {
                        db.exec("BEGIN", &[]).unwrap();
                        db.exec("INSERT INTO t VALUES (9, 'mine')", &[]).unwrap();
                    }
                    db.guest_stops.looks_left.store(at, Ordering::Relaxed);
                    let ran = run(&mut db);
                    let left = db.guest_stops.looks_left.swap(0, Ordering::Relaxed);
                    let what = format!("{sql}: look {at}, transaction {in_transaction}");
                    if let Err(e) = &ran {
                        assert_eq!(e.kind, crate::SqlErrorKind::QuotaExceeded, "{what}: {e:?}");
                        // Stopped as it is prepared, it wrote nothing and the
                        // transaction goes on. Once it runs, a write ends it.
                        begun |= db.transaction_aborted;
                        assert_eq!(db.transaction_aborted, begun, "{what}");
                        assert_eq!(db.in_transaction(), in_transaction && !begun, "{what}");
                        stops += 1;
                    }
                    if in_transaction && ran.is_ok() {
                        db.exec("ROLLBACK", &[]).unwrap();
                    }
                    db.end_event().unwrap();
                    if ran.is_ok() {
                        assert!(left > 0, "{what}: a stop was not answered");
                        break;
                    }
                    assert_eq!(all(&mut db), before, "{what}");
                    db.end_event().unwrap();
                }
                assert_eq!(begun, in_transaction && writes, "{sql}");
                before = all(&mut db);
                db.end_event().unwrap();
            }
        }
        assert!(stops > 1000, "{stops} stops");
    }

    /// Told to stop, a statement is told so at every look until it ends, and
    /// the next one starts afresh.
    #[test]
    fn a_stop_lasts_until_the_statement_ends() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        let budget = crate::guest_functions::Budget {
            deadline: Arc::clone(&db.deadline),
            guest: Arc::clone(&db.guest_stops),
        };
        let mut look = Look::new(&budget);
        std::thread::sleep(Duration::from_millis(2));
        assert!(look.stops(|_| true));
        // At once, and though nothing asks for it any more.
        assert!(look.stops(|_| false));
        // One statement in it drops the error, and another would go on.
        let err = db
            .guest(|conn| {
                budget.guest.stopping.store(true, Ordering::Relaxed);
                let prepares = &budget.guest;
                prepares.prepares(|| conn.prepare("SELECT 1")).unwrap_err();
                // What a running statement prepares is not refused.
                conn.prepare("SELECT 1").unwrap();
                let many = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                            WHERE x < 1000) SELECT count(*) FROM c";
                conn.query_row(many, [], |_| Ok(()))?;
                Ok(())
            })
            .unwrap_err();
        assert_eq!(err.kind, crate::SqlErrorKind::QuotaExceeded, "{err:?}");
        db.query("SELECT 1", &[]).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_new_data_root_is_owner_only_and_an_existing_one_is_left_alone() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("parent/data");
        assert_eq!(prepare_data_root(&root).unwrap(), DataRoot::Created);
        assert_eq!(mode(&root), 0o700);
        assert_eq!(prepare_data_root(&root).unwrap(), DataRoot::Private);
        let loose = dir.path().join("loose");
        std::fs::create_dir(&loose).unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(prepare_data_root(&loose).unwrap(), DataRoot::Loose(0o755));
        assert_eq!(mode(&loose), 0o755);
    }

    /// The start's scan for alarms lists the folder, then opens each file. One
    /// that went in between (a copy that the node no longer needs) has no
    /// alarm, and does not come back as an empty database.
    #[test]
    fn the_alarm_scan_never_makes_a_database_that_is_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("gone.db");
        let config = StorageConfig::new(tmp.path());
        assert_eq!(Storage::alarm_of(&file, &config).unwrap(), None);
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }

    /// Nor does it open one that is being removed: it waits for the end of that.
    #[test]
    fn the_alarm_scan_waits_for_a_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let state = StateDir {
            dir: "state".into(),
            scratch: "scratch".into(),
            tenant: "acme".into(),
        };
        let storage = Storage::new(StorageConfig::new(tmp.path()), state);
        drop(storage.open("room", "a").unwrap());
        let path = storage.db_path("room", "a");
        let removal = storage.alone(&path).unwrap();
        assert!(storage.alone(&path).is_none());
        let scan = std::thread::spawn({
            let storage = storage.clone();
            move || storage.pending_alarms().unwrap()
        });
        std::thread::sleep(Duration::from_millis(50));
        assert!(!scan.is_finished());
        std::fs::remove_file(&path).unwrap();
        drop(removal);
        let scan = scan.join().unwrap();
        assert!(scan.found.is_empty() && scan.skipped.is_empty());
        assert!(!path.exists() && storage.alone(&path).is_some());
    }

    #[test]
    fn several_metas_are_one_statement() {
        let tmp = tempfile::tempdir().unwrap();
        let mut db =
            ActorDb::open(&tmp.path().join("a.db"), &StorageConfig::new(tmp.path())).unwrap();
        db.set_metas(&[]).unwrap();
        db.set_meta("a", "0").unwrap();
        db.set_metas(&[("a", "1"), ("b", "2")]).unwrap();
        assert_eq!(db.meta("a").unwrap().as_deref(), Some("1"));
        assert_eq!(db.meta("b").unwrap().as_deref(), Some("2"));
        // The second row refused: the first is not kept either.
        db.internal(|c| {
            c.execute_batch(
                "CREATE UNIQUE INDEX main.one ON _wasmkeep_meta (value) WHERE key IN ('c', 'd')",
            )
        })
        .unwrap();
        assert!(db.set_metas(&[("c", "3"), ("d", "3")]).is_err());
        assert_eq!(db.meta("c").unwrap(), None);
    }

    /// A refused `exec-durable("BEGIN")` leaves the connection at
    /// `synchronous = NORMAL` (1; FULL is 2), as every statement outside
    /// `exec-durable` expects.
    #[test]
    fn a_refused_durable_begin_leaves_synchronous_normal() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::StateDir {
            dir: "actors/t".into(),
            scratch: ".deleting".into(),
            tenant: "t".into(),
        };
        let mut db = crate::Storage::new(crate::StorageConfig::new(dir.path()), state)
            .open("c", "a")
            .unwrap();
        // Read as the host does (the guest's sandbox refuses pragmas).
        let level = |db: &mut ActorDb| -> i64 {
            db.internal(|conn| conn.pragma_query_value(None, "synchronous", |r| r.get(0)))
                .unwrap()
        };
        assert_eq!(level(&mut db), 1);
        assert!(db.exec_durable("BEGIN", &[]).is_err());
        assert!(!db.in_transaction());
        assert_eq!(level(&mut db), 1, "left at FULL");
    }

    /// The remembered alarm is the row's, whatever became of the transaction
    /// that changed it or read it.
    #[test]
    fn the_remembered_alarm_is_the_row() {
        fn check(db: &mut ActorDb, expect: Option<u64>, what: &str) {
            let row = db
                .internal(|conn| {
                    conn.query_row("SELECT at FROM main._wasmkeep_alarm", [], |r| {
                        r.get::<_, i64>(0)
                    })
                    .optional()
                })
                .unwrap()
                .map(|at| at as u64);
            assert_eq!(row, expect, "the row, {what}");
            // Twice: read, and remembered.
            assert_eq!(db.alarm().unwrap(), expect, "{what}");
            assert_eq!(db.alarm().unwrap(), expect, "{what}, again");
        }
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        check(&mut db, None, "new");
        db.set_alarm(1).unwrap();
        check(&mut db, Some(1), "set");
        for (end, left) in [("ROLLBACK", Some(1)), ("COMMIT", Some(2))] {
            db.exec("BEGIN", &[]).unwrap();
            check(&mut db, Some(1), "in a transaction");
            db.set_alarm(2).unwrap();
            check(&mut db, Some(2), "set in a transaction");
            db.exec(end, &[]).unwrap();
            check(&mut db, left, end);
        }
        db.exec("BEGIN", &[]).unwrap();
        db.exec("SAVEPOINT s", &[]).unwrap();
        db.clear_alarm().unwrap();
        check(&mut db, None, "cleared after a savepoint");
        db.exec("ROLLBACK TO s", &[]).unwrap();
        check(&mut db, Some(2), "back to the savepoint");
        db.clear_alarm().unwrap();
        check(&mut db, None, "cleared in a transaction");
        // The event ends with its transaction open.
        db.end_event().unwrap();
        check(&mut db, Some(2), "a transaction left open");
        db.clear_alarm().unwrap();
        check(&mut db, None, "cleared");
    }

    fn open(config: crate::StorageConfig) -> ActorDb {
        let state = crate::StateDir {
            dir: "actors/t".into(),
            scratch: ".deleting".into(),
            tenant: "t".into(),
        };
        crate::Storage::new(config, state).open("c", "a").unwrap()
    }

    #[test]
    fn sql_counter_matches_guest_charges_across_events() {
        let dir = tempfile::tempdir().unwrap();
        let total = Arc::new(AtomicU64::new(0));
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.sql_ns = Some(Arc::clone(&total));
        let mut charged = Duration::ZERO;
        for _ in 0..2 {
            db.query("SELECT 1", &[]).unwrap();
            db.query("SELECT * FROM absent", &[]).unwrap_err();
            charged += db.sql_cpu_used;
            db.end_event().unwrap();
            assert_eq!(Duration::from_nanos(total.load(Ordering::Relaxed)), charged);
        }
        assert!(!charged.is_zero());
    }

    fn assert_fence_kept(change: impl FnOnce(&mut ActorDb)) {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.set_meta("owner_fence", "5").unwrap();
        db.set_meta("operator_delete", "1 id").unwrap();
        assert!(db.only_delete_fence(5).unwrap());
        change(&mut db);
        assert!(!db.only_delete_fence(5).unwrap());
    }

    #[test]
    fn removal_keeps_missing_marker() {
        assert_fence_kept(|db| {
            db.delete_meta("operator_delete").unwrap();
        });
    }

    #[test]
    fn removal_keeps_empty_marker() {
        assert_fence_kept(|db| {
            db.set_meta("operator_delete", "").unwrap();
        });
    }

    #[test]
    fn removal_keeps_alarm() {
        assert_fence_kept(|db| {
            db.set_alarm(42).unwrap();
        });
    }

    #[test]
    fn removal_keeps_deploy_seq() {
        assert_fence_kept(|db| {
            db.set_meta("deploy_seq", "1").unwrap();
        });
    }

    #[test]
    fn removal_keeps_alarm_indexed() {
        assert_fence_kept(|db| {
            db.set_meta("alarm_indexed", "1").unwrap();
        });
    }

    #[test]
    fn removal_keeps_user_version() {
        assert_fence_kept(|db| {
            db.exec("PRAGMA user_version = 7", &[]).unwrap();
        });
    }

    #[test]
    fn removal_rejects_guest_state_even_beside_a_matching_fence() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.set_meta("owner_fence", "5").unwrap();
        db.set_meta("operator_delete", "1 id").unwrap();
        assert!(db.only_delete_fence(5).unwrap());
        assert!(!db.only_delete_fence(6).unwrap());
        db.set_meta("init_version", "1").unwrap();
        assert!(!db.only_delete_fence(5).unwrap());
        db.delete_meta("init_version").unwrap();
        db.exec("CREATE TABLE guest (n)", &[]).unwrap();
        assert!(!db.only_delete_fence(5).unwrap());
    }

    /// A database copied under another actor's file is refused at open,
    /// naming both addresses, and left as it was: rewriting its address
    /// would be a local commit no segment holds, so the actor would refuse
    /// every write afterwards without saying why (#648).
    #[test]
    fn a_database_of_another_actor_is_refused_at_open_and_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::StateDir {
            dir: "actors/t".into(),
            scratch: ".deleting".into(),
            tenant: "t".into(),
        };
        let storage = crate::Storage::new(crate::StorageConfig::new(dir.path()), state);
        let mut db = storage.open("c", "a").unwrap();
        db.exec("CREATE TABLE x (v)", &[]).unwrap();
        drop(db);
        let copy = storage.db_path("c", "b");
        std::fs::copy(storage.db_path("c", "a"), &copy).unwrap();
        let err = storage.open("c", "b").unwrap_err();
        let message = err.to_string();
        assert!(
            matches!(err, crate::StorageError::Address { .. }),
            "{message}"
        );
        assert!(
            message.contains("t/c/a") && message.contains("t/c/b"),
            "{message}"
        );
        assert!(
            !storage.is_open(&copy),
            "the refused connection stays counted"
        );
        let mut copied = ActorDb::open(&copy, storage.config()).unwrap();
        assert_eq!(copied.meta(ADDRESS_KEY).unwrap().as_deref(), Some("t/c/a"));
        drop(copied);
        // The actor's own database still opens, and a new one records its
        // address.
        drop(storage.open("c", "a").unwrap());
        let mut fresh = storage.open("c", "d").unwrap();
        assert_eq!(fresh.meta(ADDRESS_KEY).unwrap().as_deref(), Some("t/c/d"));
    }

    /// Sorter and materialisation spill stays in memory (2: MEMORY), not
    /// in files of the system's temporary directory.
    #[test]
    fn temporary_data_stays_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        let store: i64 = db
            .internal(|conn| conn.pragma_query_value(None, "temp_store", |r| r.get(0)))
            .unwrap();
        assert_eq!(store, 2);
    }

    /// Waits until `n` events wait for a turn.
    fn waiting(turns: &crate::LongTurns, n: usize) {
        let started = Instant::now();
        while turns.waiting() != n {
            assert!(started.elapsed() < Duration::from_secs(10), "not {n}");
            std::thread::yield_now();
        }
    }

    fn count_to(n: u32) -> String {
        format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
             WHERE x < {n}) SELECT count(*) FROM c"
        )
    }

    /// A database of an app that has one turn, and the turn, taken.
    fn without_a_turn(dir: &tempfile::TempDir) -> (ActorDb, crate::LongTurns, impl Drop + Send) {
        let mut config = crate::StorageConfig::new(dir.path());
        config.long_turns = crate::LongTurns::new(1);
        config.max_statement_time = Duration::from_secs(1);
        let turns = config.long_turns.clone();
        let taken = turns.hold();
        (open(config), turns, taken)
    }

    /// While the app's only turn is taken, the statements of a short event,
    /// the host's, a capture and the end of an event go on.
    #[test]
    fn only_a_long_event_waits_for_a_turn() {
        bounded(|| {
            let dir = tempfile::tempdir().unwrap();
            let (mut db, turns, _taken) = without_a_turn(&dir);
            db.start_capture().unwrap();
            db.exec("CREATE TABLE t (x)", &[]).unwrap();
            let n: i64 = db
                .internal(|conn| conn.query_row(&count_to(300_000), [], |r| r.get(0)))
                .unwrap();
            assert_eq!(n, 300_000);
            // The host's, for an event that is long.
            db.sql_cpu_used = crate::turns::LONG_AFTER;
            db.set_meta("k", "v").unwrap();
            // Outside a guest's call, its own way to read or not.
            db.host_query("SELECT 1", &[]).unwrap();
            db.query("SELECT 1", &[]).unwrap();
            assert!(db.take_changes().unwrap().is_some());
            db.end_event().unwrap();
            db.query("SELECT 1", &[]).unwrap();
            assert_eq!(turns.waiting(), 0);
        });
    }

    /// Each way in which a long event comes to need a turn: as its statement
    /// runs, before its next one however short, and in a function of the
    /// host's, which is one step of SQLite's. It goes on when it is there,
    /// though it waited longer than a statement may run.
    #[test]
    fn a_long_event_waits_and_goes_on() {
        bounded(|| {
            let instr =
                "SELECT instr(printf('%.*c', 60000, 'a'), printf('%.*c', 30000, 'a') || 'b')";
            for (name, sql, long) in [
                ("a long statement", count_to(300_000), false),
                ("the next statement", "SELECT 1".to_owned(), true),
                ("one long step", instr.to_owned(), false),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let (mut db, turns, taken) = without_a_turn(&dir);
                if long {
                    db.sql_cpu_used = crate::turns::LONG_AFTER;
                }
                let call = db.statement_cut();
                let (answer, mut db) = std::thread::scope(|s| {
                    let ran = s.spawn(move || (db.query(&sql, &[]), db));
                    waiting(&turns, 1);
                    std::thread::sleep(Duration::from_millis(1_500));
                    assert_eq!(turns.waiting(), 1, "{name}: it did not wait");
                    drop(taken);
                    ran.join().unwrap()
                });
                answer.unwrap_or_else(|e| panic!("{name}: {e:?}"));
                call.finished();
                assert!(db.sql_cpu_used < Duration::from_secs(1), "{name}");
                // It keeps the turn for its next statement; its end gives it back.
                assert!(db.guest_stops.turn.lock().unwrap().is_some(), "{name}");
                assert_ne!(db.guest_stops.began.load(Ordering::Relaxed), 0);
                db.end_event().unwrap();
                assert!(db.guest_stops.turn.lock().unwrap().is_none(), "{name}");
                assert_eq!(db.guest_stops.began.load(Ordering::Relaxed), 0);
                drop(turns.hold());
            }
        });
    }

    /// An event past 5 ms is long for its next call, and its actor for the
    /// next event, unless one that is not follows.
    #[test]
    fn an_event_is_likely_long_after_a_long_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        assert!(!db.likely_long());
        db.query(&count_to(300_000), &[]).unwrap();
        assert!(db.likely_long(), "the same event");
        // Host statements between the guest's last one and the end.
        db.roll_back_open().unwrap();
        db.set_meta("k", "v").unwrap();
        db.end_event().unwrap();
        assert!(db.likely_long(), "the next event");
        // A new instance before it, whose start functions ran no SQL to speak of.
        db.end_start().unwrap();
        assert!(db.likely_long(), "the next event of a new instance");
        db.query("SELECT 1", &[]).unwrap();
        assert!(db.likely_long(), "still");
        db.end_event().unwrap();
        assert!(!db.likely_long(), "after a short one");
    }

    /// What a statement waited for its turn is none of the SQL CPU that its
    /// event used, on a system without a clock of a thread's own either.
    #[test]
    fn a_wait_is_none_of_the_events_sql_cpu() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        for (waited, is_used) in [(0, true), (u64::MAX, false)] {
            let stops = Arc::clone(&db.guest_stops);
            db.guest(|conn| {
                stops.waited_cpu.store(waited, Ordering::Relaxed);
                conn.query_row(&count_to(100_000), [], |_| Ok(()))?;
                Ok(())
            })
            .unwrap();
            assert_eq!(db.sql_cpu_used > Duration::ZERO, is_used);
            db.end_event().unwrap();
        }
    }

    /// The end of the event's time stops its SQL, running or in the line for
    /// a turn, though nobody cut it yet.
    #[test]
    fn an_event_whose_time_is_over_is_as_cut() {
        bounded(|| {
            for waits in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (mut db, _turns, taken) = without_a_turn(&dir);
                let taken = waits.then_some(taken);
                let started = Instant::now();
                let ends = started + Duration::from_millis(100);
                db.event_ends_at(ends);
                let cut = db.statement_cut();
                let err = db.query(&count_to(30_000_000), &[]).unwrap_err();
                assert!(
                    err.message.contains("event was ended"),
                    "waits: {waits}: {err:?}"
                );
                assert!(Instant::now() >= ends, "not before");
                assert!(started.elapsed() < Duration::from_millis(900), "{waits}");
                assert!(db.event_is_over());
                cut.finished();
                db.end_event().unwrap();
                // The next event has its own time.
                assert!(!db.event_is_over());
                let cut = db.statement_cut();
                db.query("SELECT 1", &[]).unwrap();
                cut.finished();
                drop(taken);
            }
        });
    }

    /// The end is the instant that was given, to less than a millisecond: the
    /// event is not over before it, and is from then on.
    #[test]
    fn an_event_is_over_at_the_instant_given() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        for us in (100..5_000).step_by(170) {
            let ends = Instant::now() + Duration::from_micros(us);
            db.event_ends_at(ends);
            loop {
                let before = Instant::now();
                let over = db.event_is_over();
                let after = Instant::now();
                assert!(!over || after >= ends, "early");
                assert!(over || before < ends, "late");
                if over {
                    break;
                }
            }
        }
        // One that is over already is no event without an end.
        db.event_ends_at(Instant::now());
        assert!(db.event_is_over());
        db.end_event().unwrap();
        assert!(!db.event_is_over());
    }

    /// What the host reads in the guest's tables is none of the event's: with
    /// no turn free, the event long, its budget used, its time over, its
    /// transaction lost and its call cut, it is answered at once, and all that
    /// is as before.
    #[test]
    fn a_host_read_is_none_of_the_events() {
        bounded(|| {
            let dir = tempfile::tempdir().unwrap();
            let (mut db, turns, _taken) = without_a_turn(&dir);
            db.event_ends_at(Instant::now());
            drop(db.statement_cut());
            db.query("SELECT 1", &[]).unwrap_err();
            for used in [crate::turns::LONG_AFTER, db.max_sql_cpu * 2] {
                db.sql_cpu_used = used;
                db.transaction_aborted = true;
                // Long itself, too.
                db.host_query(&count_to(300_000), &[]).unwrap();
                assert_eq!(db.sql_cpu_used, used);
                assert!(db.transaction_aborted && db.guest_stops.is_cut());
                assert_eq!(db.guest_stops.began.load(Ordering::Relaxed), 0);
            }
            assert_eq!(turns.waiting(), 0);
            assert!(db.guest_stops.turn.lock().unwrap().is_none());
        });
    }

    /// The `COMMIT` of a long event waits for a turn before it begins. Cut
    /// there, nothing of the transaction is written; given one, all of it.
    #[test]
    fn a_commit_that_waits_for_a_turn_is_cut_or_ends() {
        bounded(|| {
            type Commit = fn(&mut ActorDb, &str, &[SqlValue]) -> Result<u64, SqlError>;
            let commits: [(&str, Commit); 3] = [
                ("exec", ActorDb::exec),
                ("exec-commit", ActorDb::exec_commit),
                ("exec-durable", ActorDb::exec_durable),
            ];
            for (how, commit) in commits {
                for cut_it in [true, false] {
                    let dir = tempfile::tempdir().unwrap();
                    let (mut db, turns, taken) = without_a_turn(&dir);
                    db.exec("CREATE TABLE t (x)", &[]).unwrap();
                    db.end_event().unwrap();
                    db.exec("BEGIN", &[]).unwrap();
                    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
                    db.sql_cpu_used = crate::turns::LONG_AFTER;
                    let cut = db.statement_cut();
                    std::thread::scope(|s| {
                        let waits = s.spawn(|| commit(&mut db, "COMMIT", &[]));
                        waiting(&turns, 1);
                        if cut_it {
                            drop(cut);
                            let err = waits.join().unwrap().unwrap_err();
                            assert!(err.message.contains("event was ended"), "{how}: {err:?}");
                        } else {
                            drop(taken);
                            waits.join().unwrap().unwrap();
                            cut.finished();
                        }
                    });
                    assert_eq!(db.end_event().unwrap(), cut_it, "{how}: rolled back");
                    let n = db.query("SELECT count(*) FROM t", &[]).unwrap();
                    let left = i64::from(!cut_it);
                    assert_eq!(n.values, vec![vec![SqlValue::Integer(left)]], "{how}");
                }
            }
        });
    }

    /// A panic in a guest's call leaves neither a turn nor the statement's
    /// limits behind, though the database lives on.
    #[test]
    fn a_panic_in_a_call_ends_its_turn() {
        bounded(|| {
            let dir = tempfile::tempdir().unwrap();
            let (mut db, turns, taken) = without_a_turn(&dir);
            drop(taken);
            db.sql_cpu_used = crate::turns::LONG_AFTER;
            let _call = db.statement_cut();
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = db.guest::<()>(|_| panic!("in the call"));
            }));
            assert!(panicked.is_err());
            assert!(db.guest_stops.turn.lock().is_ok_and(|turn| turn.is_none()));
            drop(turns.hold());
            assert_eq!(db.deadline.load(Ordering::Relaxed), 0);
            assert_eq!(db.guest_stops.cpu_deadline.load(Ordering::Relaxed), 0);
        });
    }

    /// A write that waits for its turn, in the guest's transaction or by
    /// itself, holds its own database alone: another one of the app commits
    /// and is captured. Cut there, it wrote nothing: the transaction is gone,
    /// and what the event had committed before stays and is captured.
    #[test]
    fn a_write_cut_as_it_waits_for_a_turn_wrote_nothing() {
        bounded(|| {
            let dir = tempfile::tempdir().unwrap();
            let mut config = crate::StorageConfig::new(dir.path().join("a"));
            config.long_turns = crate::LongTurns::new(1);
            let turns = config.long_turns.clone();
            let mut db = open(config.clone());
            config.data_dir = dir.path().join("b");
            let mut other = open(config);
            for db in [&mut db, &mut other] {
                db.start_capture().unwrap();
                db.exec("CREATE TABLE t (x)", &[]).unwrap();
                db.take_changes().unwrap();
                db.end_event().unwrap();
            }
            let long = "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL \
                    SELECT x + 1 FROM c WHERE x < 300000) SELECT x FROM c";
            for in_transaction in [false, true] {
                let taken = turns.hold();
                let cut = db.statement_cut();
                if in_transaction {
                    db.exec("BEGIN", &[]).unwrap();
                }
                db.exec("INSERT INTO t VALUES (0)", &[]).unwrap();
                let started = Instant::now();
                std::thread::scope(|s| {
                    let waits = s.spawn(|| db.exec(long, &[]).unwrap_err());
                    waiting(&turns, 1);
                    other.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
                    assert!(other.take_changes().unwrap().is_some());
                    other.end_event().unwrap();
                    drop(cut);
                    let err = waits.join().unwrap();
                    assert!(err.message.contains("event was ended"), "{err:?}");
                });
                assert!(started.elapsed() < Duration::from_secs(1));
                db.end_event().unwrap();
                let captured = db.take_changes().unwrap().is_some();
                assert_eq!(captured, !in_transaction);
                let n = db.query("SELECT count(*) FROM t", &[]).unwrap();
                let left = i64::from(!in_transaction);
                assert_eq!(n.values, vec![vec![SqlValue::Integer(left)]]);
                db.exec("DELETE FROM t", &[]).unwrap();
                db.take_changes().unwrap();
                db.end_event().unwrap();
                drop(taken);
            }
        });
    }

    /// A host statement has a deadline too, and stopping one inside a
    /// guest transaction ends the event's statements like a guest's.
    #[test]
    fn host_statements_stop_at_the_statement_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::StorageConfig::new(dir.path());
        config.max_statement_time = Duration::from_millis(200);
        let mut db = open(config);
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        let started = Instant::now();
        let err = db
            .internal(|conn| {
                // A write: SQLite rolls the transaction back when it stops one.
                conn.execute(
                    "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL \
                     SELECT x + 1 FROM c) SELECT x FROM c",
                    [],
                )
            })
            .unwrap_err();
        assert!(err.message.contains("interrupted"), "{err:?}");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            db.query("SELECT 1", &[]).is_err(),
            "the event's transaction is gone"
        );
        db.end_event().unwrap();
        db.set_meta("k", "v").unwrap();
        let rows = db.query("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows.values, vec![vec![SqlValue::Integer(0)]]);
    }

    /// A call that was cut has its running statement stopped and no other
    /// begun; the host's statements, another call's and the next event's
    /// run.
    #[test]
    fn a_cut_reaches_the_guest_statements_of_its_call_only() {
        let long = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                    WHERE x < 300000) SELECT count(*) FROM c";
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        // Running: stopped, long before its own limits (2 s of CPU).
        let cut = db.statement_cut();
        let started = Instant::now();
        let stopper = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(cut);
        });
        let err = db
            .query(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) \
                 SELECT count(*) FROM c",
                &[],
            )
            .unwrap_err();
        stopper.join().unwrap();
        assert!(err.message.contains("event was ended"), "{err:?}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        // Another statement of the call does not begin.
        let err = db.query("SELECT 1", &[]).unwrap_err();
        assert!(err.message.contains("event was ended"), "{err:?}");
        // The host's runs, however long.
        let n: i64 = db
            .internal(|conn| conn.query_row(long, [], |r| r.get(0)))
            .unwrap();
        assert_eq!(n, 300_000);
        // The next call's do, with the last one's cut late.
        let late = db.statement_cut();
        let next = db.statement_cut();
        drop(late);
        db.query(long, &[]).unwrap();
        next.finished();
        db.query(long, &[]).unwrap();
        // And so do the next event's.
        drop(db.statement_cut());
        db.query("SELECT 1", &[]).unwrap_err();
        db.end_event().unwrap();
        db.query(long, &[]).unwrap();
    }

    /// However SQLite came to roll back what the guest had open, and
    /// whatever the statement answers: the transaction is over.
    #[test]
    fn a_transaction_that_sqlite_rolled_back_is_over() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.exec("CREATE TABLE t (x UNIQUE)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        for reopened in [false, true] {
            db.exec("BEGIN", &[]).unwrap();
            db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
            let answer = db.guest(|conn| {
                conn.execute("INSERT OR ROLLBACK INTO t VALUES (1)", [])
                    .unwrap_err();
                if reopened {
                    conn.execute_batch("SAVEPOINT s")?;
                }
                Ok(())
            });
            assert!(answer.unwrap_err().message.contains("rolled back"));
            assert!(!db.in_transaction());
            db.exec("INSERT INTO t VALUES (3)", &[]).unwrap_err();
            db.end_event().unwrap();
        }
        // After a transaction the guest rolled back itself, in the same event.
        db.exec("BEGIN", &[]).unwrap();
        db.exec("ROLLBACK", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT OR ROLLBACK INTO t VALUES (1)", &[])
            .unwrap_err();
        db.exec("INSERT INTO t VALUES (3)", &[]).unwrap_err();
        db.end_event().unwrap();
        let left = db.query("SELECT x FROM t", &[]).unwrap();
        assert_eq!(left.values, vec![vec![SqlValue::Integer(1)]]);
    }

    /// As at a crash, or a guest cut off: the last thing SQLite does with
    /// the connection is to roll back, past what the rollback hook owned.
    #[test]
    fn a_database_closes_with_a_transaction_open() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::StorageConfig::new(dir.path());
        let mut db = open(config.clone());
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.end_event().unwrap();
        let write = "INSERT INTO t VALUES (1)";
        for (begin, then) in [
            ("BEGIN", write),
            ("BEGIN IMMEDIATE", write),
            ("SAVEPOINT s", write),
            ("BEGIN", "SELECT x FROM t"),
        ] {
            db.exec(begin, &[]).unwrap();
            db.query(then, &[]).unwrap();
            assert!(db.in_transaction());
            let stops = Arc::clone(&db.guest_stops);
            drop(db);
            assert!(
                !stops.rolled_back.load(Ordering::Relaxed),
                "{begin}, {then}"
            );
            assert_eq!(Arc::strong_count(&stops), 1, "{begin}, {then}");
            db = open(config.clone());
            let left = db.query("SELECT count(*) FROM t", &[]).unwrap();
            assert_eq!(
                left.values,
                vec![vec![SqlValue::Integer(0)]],
                "{begin}, {then}"
            );
        }
    }

    /// A statement that fails outside a transaction leaves none open, which
    /// what the guest wrote next would join, and be lost with.
    #[test]
    fn a_failed_statement_opens_no_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.guest(|conn| {
            conn.execute_batch("SAVEPOINT s")?;
            Err::<(), _>(event_cut())
        })
        .unwrap_err();
        assert!(!db.in_transaction());
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.end_event().unwrap();
        let left = db.query("SELECT x FROM t", &[]).unwrap();
        assert_eq!(left.values, vec![vec![SqlValue::Integer(1)]]);
    }

    /// The host's statements too, after one of them committed.
    #[test]
    fn a_commit_among_the_hosts_statements_leaves_their_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig {
            max_statement_time: Duration::from_millis(200),
            ..crate::StorageConfig::new(dir.path())
        });
        // A guest's write, the last one before.
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        let answer = db.internal(|conn| {
            conn.execute("INSERT INTO t VALUES (1)", [])?;
            conn.query_row(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                 WHERE x < 30000000) SELECT count(*) FROM c",
                [],
                |r| r.get::<_, i64>(0),
            )
        });
        assert!(answer.unwrap_err().message.contains("interrupted"));
    }

    #[test]
    fn a_rollback_is_read_from_its_text() {
        for sql in [
            "ROLLBACK",
            " rollback ;",
            "Rollback Transaction",
            "/* of: x */ ROLLBACK -- done",
            "-- a\n--b\n rollback/**/transaction;",
            "\u{FEFF}ROLLBACK\n;\n",
            "ROLLBACK TRANSACTION t1",
            "rollback transaction _name; -- done",
        ] {
            assert!(is_rollback(sql), "{sql}");
        }
        for sql in [
            "",
            ";",
            "ROLLBACK TO s",
            "ROLLBACK TRANSACTION TO s",
            "ROLLBACK TRANSACTION TO",
            "ROLLBACK TRANSACTION a b",
            "ROLLBACK TRANSACTION 1",
            "ROLLBACK t1",
            "ROLLBACK2",
            "ROLLBACK; SELECT 1",
            "ROLLBACK;;",
            "COMMIT",
            "SELECT 'ROLLBACK'",
            "'ROLLBACK'",
            "ROLLBACK é",
            "é",
            "-- ROLLBACK",
            "/* ROLLBACK",
            "ROLLBACKS",
        ] {
            assert!(!is_rollback(sql), "{sql}");
        }
        // No more of a text is read than this.
        let padded = |n: usize| format!("ROLLBACK{}", " ".repeat(n - 8));
        assert!(is_rollback(&padded(ROLLBACK_BYTES)));
        assert!(!is_rollback(&padded(ROLLBACK_BYTES + 1)));
    }

    #[test]
    fn reserved_identifiers_are_found_in_statement_text() {
        for sql in [
            "_wasmkeep_x",
            "ALTER TABLE t RENAME TO _WASMKEEP_x",
            "CREATE TABLE g (a REFERENCES \"_wasmkeep_alarm\")",
            "CREATE TABLE g (a REFERENCES [_wasmkeep_alarm])",
            "CREATE TABLE g (a REFERENCES `_wasmkeep_alarm`)",
            "CREATE TABLE g (a REFERENCES main._wasmkeep_alarm)",
            "CREATE TABLE g (a REFERENCES\n_wasmkeep_alarm)",
            "CREATE TABLE g (a REFERENCES/**/_wasmkeep_alarm)",
            // A byte-order mark is white space to SQLite.
            "CREATE TABLE g (a REFERENCES \u{FEFF}_wasmkeep_alarm(id))",
            "ALTER TABLE t RENAME TO \u{FEFF}_wasmkeep_x",
            // Any non-ASCII byte before it counts as a boundary (fails closed).
            "é_wasmkeep_",
        ] {
            assert!(names_reserved(sql), "{sql}");
        }
        for sql in [
            "CREATE TABLE app_wasmkeep_state (x)",
            "x__wasmkeep_",
            "x$_wasmkeep_",
        ] {
            assert!(!names_reserved(sql), "{sql}");
        }
    }

    #[test]
    fn a_rename_onto_the_bare_name_is_found_in_statement_text() {
        for sql in [
            "ALTER TABLE t RENAME TO _wasmkeep",
            "alter table t rename to _WasmKeep;",
            "ALTER TABLE t RENAME TO \"_wasmkeep\"",
            "ALTER TABLE t RENAME TO [_wasmkeep]",
            "ALTER TABLE t RENAME TO `_wasmkeep`",
            "ALTER TABLE t RENAME TO/**/_wasmkeep/**/",
            "ALTER TABLE t RENAME TO \u{FEFF}_wasmkeep",
        ] {
            assert!(renames_onto_bare(sql), "{sql}");
        }
        for sql in [
            "ALTER TABLE t RENAME TO _wasmkeeper",
            "ALTER TABLE t RENAME TO my_wasmkeep",
            "ALTER TABLE t ADD COLUMN url DEFAULT '/_wasmkeep/x'",
        ] {
            assert!(!renames_onto_bare(sql), "{sql}");
        }
    }

    /// Whether running `sql` prepares it: the one look that a preparation
    /// takes, as its SELECT is authorized, is then the look that stops it. A
    /// statement this small is not looked at as it runs.
    fn prepared(db: &mut ActorDb, sql: &str, params: &[SqlValue]) -> bool {
        db.guest_stops.looks_left.store(1, Ordering::Relaxed);
        let refused = db.query(sql, params).is_err();
        db.guest_stops.looks_left.store(0, Ordering::Relaxed);
        refused
    }

    /// A short text may stand for a large program, as a view of views does:
    /// it is not kept for that, since an actor at rest would hold it.
    #[test]
    fn a_large_statement_is_not_kept() {
        let (_dir, mut db) = with_t();
        let many = |from: &str| vec![format!("SELECT a FROM {from}"); 20].join(" UNION ALL ");
        db.exec(&format!("CREATE VIEW v AS {}", many("t")), &[])
            .unwrap();
        db.exec(&format!("CREATE VIEW w AS {}", many("v")), &[])
            .unwrap();
        for (sql, kept) in [
            ("SELECT a FROM t LIMIT 1", true),
            ("SELECT a FROM w LIMIT 1", false),
        ] {
            for _ in 0..2 {
                db.query(sql, &[]).unwrap();
            }
            assert_eq!(!prepared(&mut db, sql, &[]), kept, "{sql}");
        }
    }

    fn ints(rows: &Rows) -> Vec<i64> {
        let int = |v: &SqlValue| match v {
            SqlValue::Integer(n) => *n,
            other => panic!("{other:?}"),
        };
        rows.values.iter().flatten().map(int).collect()
    }

    /// A table `t (a)` with the rows 1, 2 and 3.
    fn with_t() -> (tempfile::TempDir, ActorDb) {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig::new(dir.path()));
        db.exec("CREATE TABLE t (a)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1), (2), (3)", &[]).unwrap();
        (dir, db)
    }

    /// A plain statement that comes again is prepared twice at most, and
    /// answers each time for the values it is given then.
    #[test]
    fn a_statement_that_comes_again_is_kept() {
        let (_dir, mut db) = with_t();
        let sql = "SELECT a FROM t WHERE a >= ?1 ORDER BY a";
        assert!(prepared(&mut db, sql, &[SqlValue::Integer(1)]), "new");
        assert_eq!(
            ints(&db.query(sql, &[SqlValue::Integer(2)]).unwrap()),
            [2, 3]
        );
        assert!(!prepared(&mut db, sql, &[SqlValue::Integer(1)]), "kept");
        assert_eq!(ints(&db.query(sql, &[SqlValue::Integer(3)]).unwrap()), [3]);
        assert_eq!(
            ints(&db.query(sql, &[SqlValue::Integer(1)]).unwrap()),
            [1, 2, 3]
        );
        // With spaces around it, it is the same statement to SQLite.
        let spaced = format!("\n  {sql}\t\r\n");
        db.query(&spaced, &[SqlValue::Integer(1)]).unwrap();
        assert!(!prepared(&mut db, &spaced, &[SqlValue::Integer(1)]));
        // Writes too, each with its own values, and counted each time.
        for n in 4..7 {
            let changed = db.exec("INSERT INTO t VALUES (?1)", &[SqlValue::Integer(n)]);
            assert_eq!(changed.unwrap(), 1);
        }
        assert_eq!(
            db.exec(
                "UPDATE t SET a = a + 10 WHERE a > ?1",
                &[SqlValue::Integer(4)]
            )
            .unwrap(),
            2
        );
        assert_eq!(
            db.exec(
                "UPDATE t SET a = a + 10 WHERE a > ?1",
                &[SqlValue::Integer(20)]
            )
            .unwrap(),
            0
        );
        assert_eq!(
            db.exec("DELETE FROM t WHERE a = ?1", &[SqlValue::Integer(15)])
                .unwrap(),
            1
        );
        assert_eq!(
            db.exec("DELETE FROM t WHERE a = ?1", &[SqlValue::Integer(15)])
                .unwrap(),
            0
        );
        assert_eq!(
            ints(&db.query(sql, &[SqlValue::Integer(0)]).unwrap()),
            [1, 2, 3, 4, 16]
        );
        // An event's end, and the host's own statements after it, leave
        // nothing of another schema behind: the next one is prepared anew.
        db.end_event().unwrap();
        assert!(
            !prepared(&mut db, sql, &[SqlValue::Integer(1)]),
            "the next event"
        );
        db.set_meta("k", "v").unwrap();
        assert!(db.guest_stops.kept_stale.load(Ordering::Relaxed));
        assert!(
            prepared(&mut db, sql, &[SqlValue::Integer(1)]),
            "after the host's"
        );
        assert!(!db.guest_stops.kept_stale.load(Ordering::Relaxed));
    }

    /// Only a short text that starts as a SELECT, an INSERT, an UPDATE or a
    /// DELETE is kept, and only with what SQLite takes for spaces around it.
    #[test]
    fn what_is_kept_is_short_and_plain() {
        let (_dir, mut db) = with_t();
        let long = format!("SELECT a FROM t WHERE a > 0 {}", " ".repeat(KEPT_SQL_BYTES));
        for sql in [
            "/* first */ SELECT a FROM t",
            "WITH c AS (SELECT a FROM t) SELECT a FROM c",
            "VALUES ((SELECT a FROM t))",
            "EXPLAIN SELECT a FROM t",
            "SELECT name FROM pragma_table_info('t')",
            long.as_str(),
        ] {
            assert!(prepared(&mut db, sql, &[]), "{sql}: new");
            for _ in 0..2 {
                db.query(sql, &[]).unwrap();
            }
            assert!(prepared(&mut db, sql, &[]), "{sql}: again");
            assert!(!keepable(sql) || sql.contains("pragma"), "{sql}");
        }
        for sql in [
            "select a from t",
            "\n\tSELECT a FROM t;\r\n ",
            "SeLeCt(a)FROM t",
        ] {
            for _ in 0..2 {
                db.query(sql, &[]).unwrap();
            }
            assert!(!prepared(&mut db, sql, &[]), "{sql}");
        }
        // What Rust takes for a space and SQLite does not stays an error,
        // and the other way round.
        let refused = Err(crate::SqlErrorKind::Syntax);
        for (sql, expected) in [
            ("\u{b}SELECT a FROM t", refused),
            ("SELECT a FROM t \u{b}", Ok(())),
            // A comment left open, and nothing but a division by all.
            ("SELECT a FROM t /* ", Ok(())),
            ("SELECT a FROM t /*", refused),
            ("\u{feff}SELECT a FROM t", Ok(())),
            ("SELECT a FROM t\u{feff}", refused),
            ("\u{a0}SELECT a FROM t", refused),
            ("SELECT a FROM t\u{a0}", refused),
            ("\u{85}SELECT a FROM t", refused),
            ("SELECT a FROM t\u{2003}", refused),
        ] {
            for _ in 0..3 {
                let kind = db.query(sql, &[]).map(drop).map_err(|e| e.kind);
                assert_eq!(kind, expected, "{sql:?}");
            }
        }
        // The place of an error is that in the text as it was sent.
        for sql in ["SELECT FROM t", "  SELECT FROM t", "  SELECT FROM t "] {
            for _ in 0..3 {
                let told = db.query(sql, &[]).unwrap_err().message;
                let sent = db.conn.prepare(sql).map(drop).unwrap_err();
                assert_eq!(told, SqlError::from(sent).message, "{sql:?}");
            }
        }
        // The host's own are none that a guest's text could be.
        for sql in HOST_KEPT {
            assert!(!keepable(sql), "{sql}");
        }
    }

    /// What the authorizer notes of a statement, it notes each time: a
    /// ROLLBACK is the guest's own each time, a COMMIT is one for
    /// `exec-durable` each time, and so is what opens a transaction.
    #[test]
    fn what_controls_a_transaction_is_prepared_each_time() {
        let (_dir, mut db) = with_t();
        for round in 0..3 {
            db.exec("BEGIN", &[]).unwrap();
            db.exec("INSERT INTO t VALUES (9)", &[]).unwrap();
            db.exec("ROLLBACK", &[]).unwrap();
            assert!(!db.in_transaction(), "round {round}");
            db.exec("SAVEPOINT s", &[]).unwrap();
            db.exec("INSERT INTO t VALUES (9)", &[]).unwrap();
            db.exec("ROLLBACK TO s", &[]).unwrap();
            db.exec("RELEASE s", &[]).unwrap();
            db.exec("BEGIN", &[]).unwrap();
            db.exec(
                "INSERT INTO t VALUES (?1)",
                &[SqlValue::Integer(10 + round)],
            )
            .unwrap();
            let err = db
                .exec_durable("INSERT INTO t VALUES (9)", &[])
                .unwrap_err();
            assert_eq!(
                err.kind,
                crate::SqlErrorKind::NotAllowed,
                "round {round}: {err:?}"
            );
            db.exec_durable("COMMIT", &[]).unwrap();
            for sql in ["BEGIN", "SAVEPOINT s", "ROLLBACK"] {
                let err = db.exec_durable(sql, &[]).unwrap_err();
                assert_eq!(err.kind, crate::SqlErrorKind::NotAllowed, "{sql}: {err:?}");
            }
            assert!(!db.in_transaction(), "round {round}");
        }
        let all = db.query("SELECT a FROM t ORDER BY a", &[]).unwrap();
        assert_eq!(ints(&all), [1, 2, 3, 10, 11, 12]);
    }

    /// A schema change that names a reserved table is refused however often
    /// it comes, and so is what the authorizer refuses.
    #[test]
    fn what_is_refused_is_refused_again() {
        let (_dir, mut db) = with_t();
        for sql in [
            "CREATE TABLE g (a REFERENCES _wasmkeep_alarm)",
            "ALTER TABLE t RENAME TO _wasmkeep",
            "SELECT at FROM _wasmkeep_alarm",
            "SELECT at FROM main._wasmkeep_alarm WHERE id = 1",
            "DELETE FROM _wasmkeep_meta",
            "INSERT INTO _wasmkeep_alarm (id, at) VALUES (1, 1)",
            "SELECT load_extension('x')",
            "SELECT * FROM dbstat",
        ] {
            for round in 0..3 {
                let err = db.exec(sql, &[]).unwrap_err();
                assert_eq!(
                    err.kind,
                    crate::SqlErrorKind::NotAllowed,
                    "{sql} {round}: {err:?}"
                );
                let err = db.query(sql, &[]).unwrap_err();
                assert_eq!(
                    err.kind,
                    crate::SqlErrorKind::NotAllowed,
                    "{sql} {round}: {err:?}"
                );
            }
        }
        // The host's own reads of them go on, and leave nothing for the guest.
        db.set_alarm(7).unwrap();
        assert_eq!(db.alarm().unwrap(), Some(7));
        let err = db.query("SELECT at FROM main._wasmkeep_alarm WHERE id = 1", &[]);
        assert_eq!(err.unwrap_err().kind, crate::SqlErrorKind::NotAllowed);
    }

    /// A statement that was allowed is refused once the schema makes of it
    /// what a guest may not run, and a table that changed is read as it is:
    /// changed by a statement, or back as it was when one is undone.
    #[test]
    fn a_kept_statement_is_of_the_schema_there_is() {
        let (_dir, mut db) = with_t();
        let all = "SELECT * FROM t ORDER BY 1";
        let width = |db: &mut ActorDb| db.query(all, &[]).map(|r| r.columns.len());
        for _ in 0..2 {
            assert_eq!(width(&mut db), Ok(1));
        }
        assert!(!prepared(&mut db, all, &[]), "kept");
        db.exec("ALTER TABLE t ADD COLUMN b", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(2));
        // Undone to a savepoint, by the guest's ROLLBACK, and by SQLite's own.
        db.exec("SAVEPOINT s", &[]).unwrap();
        db.exec("ALTER TABLE t ADD COLUMN c", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(3));
        db.exec("ROLLBACK TO s", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(2));
        db.exec("RELEASE s", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("ALTER TABLE t ADD COLUMN c", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(3));
        db.exec("ROLLBACK", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(2));
        db.exec("CREATE UNIQUE INDEX i ON t (a)", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("ALTER TABLE t ADD COLUMN c", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(3));
        db.exec("INSERT OR ROLLBACK INTO t (a) VALUES (1)", &[])
            .unwrap_err();
        db.end_event().unwrap();
        assert_eq!(width(&mut db), Ok(2));
        // Left open by the event, and rolled back by the host at its end.
        db.exec("BEGIN", &[]).unwrap();
        db.exec("ALTER TABLE t ADD COLUMN c", &[]).unwrap();
        assert_eq!(width(&mut db), Ok(3));
        assert!(db.end_event().unwrap());
        assert_eq!(width(&mut db), Ok(2));
        // A view in the table's place, of what a guest may not call.
        db.exec("DROP TABLE t", &[]).unwrap();
        db.exec("CREATE VIEW t AS SELECT name AS a FROM dbstat", &[])
            .unwrap();
        for _ in 0..2 {
            let err = db.query(all, &[]).unwrap_err();
            assert!(err.message.contains("unsafe use"), "{err:?}");
        }
        db.exec("DROP VIEW t", &[]).unwrap();
        let err = db.query(all, &[]).unwrap_err();
        assert_eq!(err.kind, crate::SqlErrorKind::Syntax, "{err:?}");
    }

    /// The statements that the host keeps for itself are not the guest's, in
    /// whichever order the two come: a guest's ROLLBACK is prepared as one.
    #[test]
    fn a_guests_statement_is_not_one_of_the_hosts() {
        let (_dir, mut db) = with_t();
        let returning = "UPDATE t SET a = a + 10 RETURNING a";
        for round in 0..3 {
            db.exec("BEGIN", &[]).unwrap();
            // The host opens, releases and keeps a savepoint around it.
            assert_eq!(db.query(returning, &[]).unwrap().values.len(), 3);
            // The same texts, sent by the guest.
            for sql in HOST_KEPT {
                db.exec(sql, &[]).unwrap();
            }
            assert!(!db.in_transaction(), "round {round}");
        }
        assert_eq!(
            ints(&db.query("SELECT a FROM t ORDER BY a", &[]).unwrap()),
            [1, 2, 3]
        );
    }

    /// The savepoint of a RETURNING statement inside a transaction undoes
    /// that statement's rows alone: what is kept stays.
    #[test]
    fn a_hosts_savepoint_leaves_what_is_kept() {
        let (_dir, mut db) = with_t();
        let sql = "SELECT a FROM t ORDER BY a";
        db.exec("BEGIN", &[]).unwrap();
        for _ in 0..2 {
            db.query(sql, &[]).unwrap();
        }
        for _ in 0..2 {
            db.query("UPDATE t SET a = a + 10 RETURNING a", &[])
                .unwrap();
            db.exec("UPDATE t SET a = a + 10 RETURNING a", &[])
                .unwrap_err();
            assert!(!prepared(&mut db, sql, &[]));
        }
        assert_eq!(ints(&db.query(sql, &[]).unwrap()), [21, 22, 23]);
        db.exec("COMMIT", &[]).unwrap();
        assert!(!prepared(&mut db, sql, &[]), "a commit undoes nothing");
    }

    /// A statement whose rows were given up on, or that failed, starts from
    /// its first row the next time, holds no transaction open, and has none
    /// of the values it was given before.
    #[test]
    fn a_statement_that_did_not_end_leaves_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(crate::StorageConfig {
            max_result_bytes: 4096,
            ..crate::StorageConfig::new(dir.path())
        });
        db.exec("CREATE TABLE t (a, b)", &[]).unwrap();
        let big = SqlValue::Text("x".repeat(1500));
        for n in 1..4 {
            db.exec(
                "INSERT INTO t VALUES (?1, ?2)",
                &[SqlValue::Integer(n), big.clone()],
            )
            .unwrap();
        }
        let read = "SELECT a, b FROM t WHERE a >= ?1 ORDER BY a";
        let write = "UPDATE t SET a = a + ?1 RETURNING a, b";
        for round in 0..3 {
            // Too large after two rows.
            let err = db.query(read, &[SqlValue::Integer(1)]).unwrap_err();
            assert_eq!(err.kind, crate::SqlErrorKind::QuotaExceeded, "{err:?}");
            let one = db.query(read, &[SqlValue::Integer(3)]).unwrap();
            assert_eq!(one.values.len(), 1, "round {round}");
            assert_eq!(one.values[0][0], SqlValue::Integer(3));
            // Undone, alone and inside a transaction.
            let err = db.query(write, &[SqlValue::Integer(100)]).unwrap_err();
            assert_eq!(err.kind, crate::SqlErrorKind::QuotaExceeded, "{err:?}");
            db.exec(write, &[SqlValue::Integer(100)]).unwrap_err();
            db.exec("BEGIN", &[]).unwrap();
            db.query(write, &[SqlValue::Integer(100)]).unwrap_err();
            db.exec(write, &[SqlValue::Integer(100)]).unwrap_err();
            db.exec("COMMIT", &[]).unwrap();
            assert!(!db.in_transaction());
            // A value it is not given is an error, not the one before.
            let err = db.query(read, &[]).unwrap_err();
            assert_eq!(err.kind, crate::SqlErrorKind::Bind, "{err:?}");
            let sum = db.query("SELECT sum(a), count(*) FROM t", &[]).unwrap();
            assert_eq!(ints(&sum), [6, 3], "round {round}");
        }
    }

    /// Another connection changed the table. The statement kept from before
    /// answers with the columns there are, not with those it had.
    #[test]
    fn a_table_that_another_connection_changed_is_not_read_as_it_was() {
        let (_dir, mut db) = with_t();
        let sql = "SELECT * FROM t ORDER BY 1";
        let none = "SELECT * FROM t WHERE a > 100";
        let write = "INSERT INTO t (a) VALUES (50) RETURNING *";
        for _ in 0..2 {
            for sql in [sql, none, write] {
                assert_eq!(db.query(sql, &[]).unwrap().columns, ["a"]);
            }
        }
        db.exec("DELETE FROM t WHERE a = 50", &[]).unwrap();
        for sql in [sql, none] {
            assert!(!prepared(&mut db, sql, &[]), "kept");
        }
        let other = Connection::open(db.path()).unwrap();
        other
            .execute_batch("ALTER TABLE t ADD COLUMN b DEFAULT 7")
            .unwrap();
        drop(other);
        let rows = db.query(sql, &[]).unwrap();
        assert_eq!(rows.columns, ["a", "b"]);
        assert_eq!(rows.values[0], [SqlValue::Integer(1), SqlValue::Integer(7)]);
        // So does one without a row, and a write: done once, and told so.
        for columns in [2, 3] {
            assert_eq!(db.query(none, &[]).unwrap().columns.len(), columns);
            let rows = db.query(write, &[]).unwrap();
            assert_eq!(
                (rows.columns.len(), rows.values[0].len()),
                (columns, columns)
            );
            let written = db
                .query("SELECT count(*) FROM t WHERE a = 50", &[])
                .unwrap();
            assert_eq!(ints(&written), [columns as i64 - 1]);
            if columns == 2 {
                let other = Connection::open(db.path()).unwrap();
                other.execute_batch("ALTER TABLE t ADD COLUMN c").unwrap();
            }
        }
        // How often the one that is kept has run: none is new.
        let runs = |db: &ActorDb| {
            let kept = db.conn.prepare_cached(sql).unwrap();
            kept.get_status(rusqlite::StatementStatus::Run)
        };
        for _ in 0..2 {
            db.query(sql, &[]).unwrap();
        }
        assert_eq!(runs(&db), 2, "kept");
        // With the same columns, it is the answer.
        let other = Connection::open(db.path()).unwrap();
        other.execute_batch("CREATE INDEX i ON t (a)").unwrap();
        drop(other);
        assert_eq!(db.query(sql, &[]).unwrap().values.len(), 5);
        // SQLite prepared it by itself: the host does, with all its checks,
        // before it is kept again.
        assert_eq!(runs(&db), 0, "dropped");
        db.query(sql, &[]).unwrap();
        assert_eq!(runs(&db), 1, "kept again");
    }

    /// No more statements are kept than a few, whatever the guest sends.
    #[test]
    fn few_statements_are_kept() {
        let (_dir, mut db) = with_t();
        let sql = |n: usize| format!("SELECT a FROM t WHERE a > {n}");
        for n in 0..40 {
            for _ in 0..2 {
                db.query(&sql(n), &[]).unwrap();
            }
        }
        // The last first: one that is new makes an older one unknown.
        let kept = (0..40)
            .rev()
            .filter(|n| !prepared(&mut db, &sql(*n), &[]))
            .count();
        assert!((1..=16).contains(&kept), "{kept}");
    }

    /// What takes SQLite twice as long to prepare is prepared so only where
    /// it is used again: not a text that comes once, nor one that SQLite
    /// prepares again for each value of its LIMIT.
    #[test]
    fn what_cannot_be_used_again_is_not_kept() {
        let (_dir, mut db) = with_t();
        let known = |db: &ActorDb, sql: &str| {
            let hash = Texts::hash(sql);
            let mut known = db.guest_stops.texts.known.iter();
            known
                .find(|k| k.load(Ordering::Relaxed) & !1 == hash)
                .map(|k| k.load(Ordering::Relaxed) == hash)
        };
        // How often the one that is kept has run: none is, if it is new.
        let runs = |db: &ActorDb, sql: &str| {
            let kept = db.conn.prepare_cached(sql).unwrap();
            let runs = kept.get_status(rusqlite::StatementStatus::Run);
            kept.discard();
            runs
        };
        let once = "SELECT a FROM t WHERE a = 2";
        db.query(once, &[]).unwrap();
        assert_eq!((known(&db, once), runs(&db, once)), (Some(true), 0));
        let limited = "SELECT a FROM t ORDER BY a LIMIT ?1";
        for n in [2, 1, 3, 1, 2] {
            let rows = db.query(limited, &[SqlValue::Integer(n)]).unwrap();
            assert_eq!(rows.values.len(), n as usize);
        }
        assert_eq!((known(&db, limited), runs(&db, limited)), (Some(false), 0));
        // A number in its place is as good as any other text.
        let number = "SELECT a FROM t ORDER BY a LIMIT 2";
        for _ in 0..3 {
            assert_eq!(db.query(number, &[]).unwrap().values.len(), 2);
        }
        assert_eq!((known(&db, number), runs(&db, number)), (Some(true), 2));
        // One that was kept is worth it still once the schema changed under it.
        for _ in 0..3 {
            db.query(number, &[]).unwrap();
        }
        let other = Connection::open(db.path()).unwrap();
        other.execute_batch("CREATE INDEX i ON t (a)").unwrap();
        drop(other);
        for _ in 0..3 {
            assert_eq!(db.query(number, &[]).unwrap().values.len(), 2);
        }
        assert_eq!((known(&db, number), runs(&db, number)), (Some(true), 2));
    }

    /// SQLite prepares a statement again for the value of a bound `LIMIT`. Its
    /// names are not charged twice then: a write that is saved by that time
    /// would be told as refused, and come twice from a caller that repeats it.
    #[test]
    fn names_are_charged_once_when_sqlite_prepares_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::StorageConfig::new(dir.path());
        config.max_result_bytes = 4096;
        let mut db = open(config);
        for sql in [
            "CREATE TABLE src (a)",
            "INSERT INTO src VALUES (1)",
            "CREATE TABLE dst (a UNIQUE)",
            "INSERT INTO dst VALUES (1)",
            "CREATE TABLE log (a)",
            "CREATE TRIGGER rec BEFORE INSERT ON dst BEGIN INSERT INTO log VALUES (new.a); END",
        ] {
            db.exec(sql, &[]).unwrap();
        }
        let name = "x".repeat(2500);
        let one = [SqlValue::Integer(1)];
        let logged = |db: &mut ActorDb| db.query("SELECT a FROM log", &[]).unwrap().values.len();
        // No row comes back, and the trigger's write is saved.
        let write = format!(
            "INSERT OR IGNORE INTO dst SELECT a FROM src ORDER BY a LIMIT ?1 RETURNING a AS {name}"
        );
        for in_transaction in [false, true] {
            let before = logged(&mut db);
            if in_transaction {
                db.exec("BEGIN", &[]).unwrap();
            }
            let rows = db.query(&write, &one).unwrap();
            assert_eq!((rows.columns, rows.values.len()), (vec![name.clone()], 0));
            if in_transaction {
                db.exec("COMMIT", &[]).unwrap();
            }
            assert_eq!(logged(&mut db), before + 1);
        }
        // A read, with a row and without.
        for (from, rows) in [("src", 1), ("src WHERE a > 1", 0)] {
            let read = format!("SELECT a AS {name} FROM {from} ORDER BY a LIMIT ?1");
            let got = db.query(&read, &one).unwrap();
            assert_eq!((got.columns, got.values.len()), (vec![name.clone()], rows));
        }
        // And names that are too long are still refused before anything ran.
        let long = write.replace(&name, &"x".repeat(5000));
        let before = logged(&mut db);
        let e = db.query(&long, &one).unwrap_err();
        assert_eq!(e.kind, crate::SqlErrorKind::QuotaExceeded);
        assert_eq!(logged(&mut db), before);
    }
}
