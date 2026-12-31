//! A commit that SQLite wrote to the log and then failed is not a commit.
//!
//! SQLite writes a transaction's frames, the commit frame last, and only then
//! enters them in the wal-index; with `synchronous=FULL` it syncs the log in
//! between. If one of those later steps fails, the statement fails and the
//! transaction is rolled back, but its frames stay in the file, with the right
//! salts and a right checksum chain, until the next writer writes over them.
//! A capture that takes a commit from the file alone ships that transaction,
//! and, already past it, never sees the commit that is written in its place.
//!
//! The failure here is the growth of the `-shm` file at the log's 4063rd
//! frame, refused as a full disk through the VFS's own override of its system
//! calls. What is armed is armed for the whole process: the tests that do it
//! run one after the other ([`failures`]).
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, unsafe_code)]

use std::path::Path;
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, Once, PoisonError};

use rusqlite::{Connection, ffi};
use wasmkeep_storage::wal::{Changes, Restorer};
use wasmkeep_storage::{ActorDb, CaptureHold, StateDir, Storage, StorageConfig};

/// The size of the writes that are refused now; 0: none.
static ARMED: AtomicUsize = AtomicUsize::new(0);
/// SQLite extends the `-shm` file by such writes, and writes nothing else of that
/// size here.
const SHM_GROWTH: usize = 1;
/// The log's own header, written when a log begins.
const LOG_HEADER: usize = 32;
static REFUSED: AtomicU32 = AtomicU32::new(0);
static WRITE: AtomicPtr<()> = AtomicPtr::new(std::ptr::null_mut());
static PWRITE: AtomicPtr<()> = AtomicPtr::new(std::ptr::null_mut());
static PWRITE64: AtomicPtr<()> = AtomicPtr::new(std::ptr::null_mut());

unsafe extern "C" {
    fn __errno_location() -> *mut i32;
}

const ENOSPC: i32 = 28;

fn refuse(len: usize) -> bool {
    if len != 0 && len == ARMED.load(Ordering::SeqCst) {
        REFUSED.fetch_add(1, Ordering::SeqCst);
        // SAFETY: glibc's own place for this thread's `errno`.
        unsafe { *__errno_location() = ENOSPC };
        return true;
    }
    false
}

type Buf = *const std::ffi::c_void;
type Write = unsafe extern "C" fn(i32, Buf, usize) -> isize;
type Pwrite = unsafe extern "C" fn(i32, Buf, usize, i64) -> isize;
type Any = unsafe extern "C" fn();

unsafe extern "C" fn write(fd: i32, buf: Buf, len: usize) -> isize {
    if refuse(len) {
        return -1;
    }
    // SAFETY: the function the VFS had under this name, with its arguments.
    unsafe {
        let real = std::mem::transmute::<*mut (), Write>(WRITE.load(Ordering::SeqCst));
        real(fd, buf, len)
    }
}

unsafe extern "C" fn pwrite(fd: i32, buf: Buf, len: usize, at: i64) -> isize {
    if refuse(len) {
        return -1;
    }
    // SAFETY: as in `write`.
    unsafe {
        let real = std::mem::transmute::<*mut (), Pwrite>(PWRITE.load(Ordering::SeqCst));
        real(fd, buf, len, at)
    }
}

unsafe extern "C" fn pwrite64(fd: i32, buf: Buf, len: usize, at: i64) -> isize {
    if refuse(len) {
        return -1;
    }
    // SAFETY: as in `write`.
    unsafe {
        let real = std::mem::transmute::<*mut (), Pwrite>(PWRITE64.load(Ordering::SeqCst));
        real(fd, buf, len, at)
    }
}

/// This process's writes, to refuse some of them, while the guard lives.
fn failures() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    static OVERRIDE: Once = Once::new();
    let one = ONE.lock().unwrap_or_else(PoisonError::into_inner);
    OVERRIDE.call_once(override_writes);
    ARMED.store(0, Ordering::SeqCst);
    REFUSED.store(0, Ordering::SeqCst);
    one
}

/// Puts the three ways SQLite's unix VFS writes behind [`ARMED`].
fn override_writes() {
    // SAFETY: the default VFS lives as long as the process; each call is
    // replaced by a function of the same signature that passes on to it, before
    // any database is open in this process.
    unsafe {
        let vfs = ffi::sqlite3_vfs_find(std::ptr::null());
        assert!(!vfs.is_null());
        let get = (*vfs).xGetSystemCall.unwrap();
        let set = (*vfs).xSetSystemCall.unwrap();
        let calls: [(&std::ffi::CStr, &AtomicPtr<()>, Any); 3] = [
            (c"write", &WRITE, std::mem::transmute::<Write, Any>(write)),
            (
                c"pwrite",
                &PWRITE,
                std::mem::transmute::<Pwrite, Any>(pwrite),
            ),
            (
                c"pwrite64",
                &PWRITE64,
                std::mem::transmute::<Pwrite, Any>(pwrite64),
            ),
        ];
        for (name, real, ours) in calls {
            // A call this build of SQLite does not use has no function.
            let Some(before) = get(vfs, name.as_ptr()) else {
                continue;
            };
            real.store(before as *mut (), Ordering::SeqCst);
            assert_eq!(set(vfs, name.as_ptr(), Some(ours)), ffi::SQLITE_OK);
        }
    }
}

const PAGE: u64 = 4096;
const FRAME: u64 = 24 + PAGE;
/// The first frame whose entry needs the wal-index's second page.
const SECOND_INDEX_PAGE: u64 = 4063;

fn frames(db: &ActorDb) -> u64 {
    let wal = wasmkeep_storage::ActorFiles::new(db.path()).with("-wal");
    std::fs::metadata(wal).map_or(0, |m| m.len().saturating_sub(32) / FRAME)
}

fn open(dir: &Path) -> ActorDb {
    let mut config = StorageConfig::new(dir);
    config.max_wal_bytes = 1 << 30;
    let storage = Storage::new(
        config,
        StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        },
    );
    let mut db = storage.open("c", "a").unwrap();
    db.exec("CREATE TABLE t(tag TEXT, v BLOB)", &[]).unwrap();
    db.start_capture().unwrap();
    db
}

/// What a reader of the file finds: the rows that are not filling, in order,
/// and the count of all.
fn rows(path: &Path) -> (i64, String) {
    let conn = Connection::open(path).unwrap();
    conn.query_row(
        "SELECT count(*), coalesce(group_concat(tag), '') FROM \
         (SELECT tag FROM t WHERE tag <> 'fill' ORDER BY rowid), (SELECT 1)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .map(|(_, tags): (i64, String)| {
        let all = conn
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        (all, tags)
    })
    .unwrap()
}

/// Fills the log to just below the wal-index's second page. The reader keeps
/// every checkpoint from emptying it.
fn fill(db: &mut ActorDb) -> Connection {
    let reader = reader(db);
    while frames(db) < SECOND_INDEX_PAGE - 20 {
        db.exec("INSERT INTO t VALUES ('fill', zeroblob(30000))", &[])
            .unwrap();
        assert!(frames(db) < SECOND_INDEX_PAGE, "filled too far");
    }
    reader
}

fn reader(db: &ActorDb) -> Connection {
    let reader = Connection::open(db.path()).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM t")
        .unwrap();
    reader
}

/// A statement that fails because writes of `size` do.
fn fails(db: &mut ActorDb, size: usize, sql: &str) {
    REFUSED.store(0, Ordering::SeqCst);
    ARMED.store(size, Ordering::SeqCst);
    let failed = db.exec(sql, &[]);
    ARMED.store(0, Ordering::SeqCst);
    assert!(failed.is_err(), "it did not fail: {failed:?}");
    assert!(REFUSED.load(Ordering::SeqCst) > 0, "nothing was refused");
}

/// Above a filled log: its frames are written, its entry is not.
const FAILED: &str = "INSERT INTO t VALUES ('failed', zeroblob(200000))";

/// The scenario, with `capture` as the mode's capture of everything committed:
/// the log is filled to just below the wal-index's second page, a transaction
/// that crosses it fails, a small one then succeeds. Returns what the live
/// database holds and what a replay of everything captured holds.
fn failed_then_good(
    dir: &Path,
    batched: bool,
    mut capture: impl FnMut(&mut ActorDb) -> Vec<Changes>,
) -> ((i64, String), (i64, String)) {
    let _one = failures();
    let mut db = open(dir);
    let replayed = dir.join("replayed.db");
    let mut restorer = Restorer::create(&replayed, 1 << 30).unwrap();
    let mut txid = 1;
    restorer
        .apply(&db.snapshot().unwrap().to_ltx(1, 1, 0).unwrap())
        .unwrap();
    let hold = CaptureHold::default();
    if batched {
        db.enable_batched_capture(&hold).unwrap();
    }
    let mut take = |db: &mut ActorDb, restorer: &mut Restorer| {
        for changes in capture(db) {
            txid += 1;
            restorer
                .apply(&changes.to_ltx(txid, txid, 0).unwrap())
                .unwrap();
        }
    };
    let reader = fill(&mut db);
    take(&mut db, &mut restorer);
    let before = frames(&db);

    // The commit that fails after its frames are written.
    fails(&mut db, SHM_GROWTH, FAILED);
    assert!(
        frames(&db) > SECOND_INDEX_PAGE,
        "its frames are in the file: {} after {before}",
        frames(&db)
    );
    take(&mut db, &mut restorer);

    // The next commit is written where the failed one's frames are.
    db.exec("INSERT INTO t VALUES ('good', zeroblob(10))", &[])
        .unwrap();
    take(&mut db, &mut restorer);
    db.exec("INSERT INTO t VALUES ('last', zeroblob(10))", &[])
        .unwrap();
    take(&mut db, &mut restorer);

    let live = rows(db.path());
    restorer.finish().unwrap();
    let replay = rows(&replayed);
    drop(reader);
    if batched {
        db.forget_hold_unrun();
    }
    drop(db);
    drop(hold);
    (live, replay)
}

#[test]
fn strict_capture_takes_no_commit_that_failed_and_misses_none_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let (live, replay) = failed_then_good(dir.path(), false, |db| {
        db.take_changes().unwrap().into_iter().collect()
    });
    assert_eq!(live.1, "good,last", "the live database");
    assert_eq!(replay, live, "what was captured is not what was committed");
}

#[test]
fn batched_capture_takes_no_commit_that_failed_and_misses_none_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let (live, replay) = failed_then_good(dir.path(), true, |db| {
        db.mark_boundary().unwrap();
        let mut all = Vec::new();
        while let Some(plan) = db.next_bounded_capture() {
            all.push(db.take_bounded_changes(plan).unwrap().changes);
        }
        all
    });
    assert_eq!(live.1, "good,last", "the live database");
    assert_eq!(replay, live, "what was captured is not what was committed");
}

/// The log of a failed commit is begun again after a checkpoint that moved everything,
/// and that fails too: the index says a new log with nothing in it, the file still has the
/// old one, with the failed commit's frames. Nothing was committed, and nothing is lost.
#[test]
fn a_log_that_could_not_begin_again_has_nothing_new() {
    let _one = failures();
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(dir.path());
    let replayed = dir.path().join("replayed.db");
    let mut restorer = Restorer::create(&replayed, 1 << 30).unwrap();
    restorer
        .apply(&db.snapshot().unwrap().to_ltx(1, 1, 0).unwrap())
        .unwrap();
    let mut take = |changes: Changes, txid| {
        restorer
            .apply(&changes.to_ltx(txid, txid, 0).unwrap())
            .unwrap();
    };
    let old = fill(&mut db);
    take(db.take_changes().unwrap().unwrap(), 2);
    fails(&mut db, SHM_GROWTH, FAILED);
    drop(old);

    // Everything moves to the main file; a reader keeps the log from ending.
    let last = reader(&db);
    assert!(db.snapshot().is_err(), "the checkpoint was not blocked");
    assert!(db.wal_restart_expected());
    drop(last);
    fails(&mut db, LOG_HEADER, "INSERT INTO t VALUES ('unbegun', 1)");
    assert!(db.take_changes().unwrap().is_none());

    db.exec("INSERT INTO t VALUES ('good', zeroblob(10))", &[])
        .unwrap();
    take(db.take_changes().unwrap().unwrap(), 3);
    restorer.finish().unwrap();
    let live = rows(db.path());
    assert_eq!(live.1, "good");
    assert_eq!(rows(&replayed), live);
}

/// Commits `tag` on a connection of its own and empties the log behind it, as
/// a tool run on the live file would.
fn commit_and_truncate_elsewhere(db: &ActorDb, tag: &str) {
    let other = Connection::open(db.path()).unwrap();
    other
        .execute("INSERT INTO t VALUES (?1, zeroblob(10))", [tag])
        .unwrap();
    let busy: i64 = other
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .unwrap();
    assert_eq!(busy, 0, "the checkpoint ran");
    assert_eq!(frames(db), 0, "the log is empty");
}

#[test]
fn strict_capture_sees_a_commit_that_left_the_log_before_it_looked() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(dir.path());
    db.exec("INSERT INTO t VALUES ('own', zeroblob(10))", &[])
        .unwrap();
    // Its own checkpoints empty the log and lose nothing.
    assert!(db.take_changes().unwrap().is_some());
    db.snapshot().unwrap();
    assert!(db.take_changes().unwrap().is_none());

    commit_and_truncate_elsewhere(&db, "elsewhere");
    let err = db.take_changes().unwrap_err();
    assert!(
        matches!(err, wasmkeep_storage::wal::CaptureError::Lost(_)),
        "{err:?}"
    );
}

#[test]
fn batched_capture_sees_a_commit_that_left_the_log_before_the_mark() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(dir.path());
    let hold = CaptureHold::default();
    db.enable_batched_capture(&hold).unwrap();
    db.exec("INSERT INTO t VALUES ('own', zeroblob(10))", &[])
        .unwrap();
    db.mark_boundary().unwrap().unwrap();
    let plan = db.next_bounded_capture().unwrap();
    db.take_bounded_changes(plan).unwrap();
    // Its own checkpoint empties the log and loses nothing.
    db.checkpoint_batched_capture().unwrap();
    assert!(!db.has_unmarked_commits().unwrap());
    assert!(db.mark_boundary().unwrap().is_none());

    commit_and_truncate_elsewhere(&db, "elsewhere");
    for look in [
        db.has_unmarked_commits().map(|_| ()),
        db.mark_boundary().map(|_| ()),
        db.checkpoint_batched_capture(),
    ] {
        let err = look.unwrap_err();
        assert!(
            matches!(err, wasmkeep_storage::wal::CaptureError::Lost(_)),
            "{err:?}"
        );
    }
    db.forget_hold_unrun();
}
