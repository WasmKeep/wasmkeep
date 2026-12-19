//! The strict snapshot reads the database file once (#727): it ships the
//! bytes it verified. Checked against the two-read snapshot it replaced.
#![allow(clippy::unwrap_used)] // test code

use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use super::{CaptureError, Changes, Restorer, WalCapture};
use crate::ltx::lock_pgno;

/// Page `pgno` of a test database: varied enough that pages differ and
/// compress like real ones, not like zeros.
fn test_page(pgno: u32, page_size: u32) -> Vec<u8> {
    let mut x = u64::from(pgno).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..page_size)
        .map(|i| {
            if i % 4 == 0 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
            }
            if i % 64 < 16 {
                (x >> (8 * (i % 4))) as u8
            } else {
                0
            }
        })
        .collect()
}

/// Writes a database file of `pages` pages at `path`.
fn write_db(path: &Path, page_size: u32, pages: u32) {
    let mut f = std::io::BufWriter::new(File::create(path).unwrap());
    for pgno in 1..=pages {
        f.write_all(&test_page(pgno, page_size)).unwrap();
    }
    f.flush().unwrap();
}

/// Overwrites `bytes` at `offset` of the file at `path`.
fn overwrite(path: &Path, offset: u64, bytes: &[u8]) {
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    f.write_all(bytes).unwrap();
}

fn set_len(path: &Path, len: u64) {
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(len)
        .unwrap();
}

/// The single read and the old two reads agree: the same changes and the
/// same LTX bytes, or the same kind of error.
fn assert_matches_oracle(capture: &WalCapture) -> Result<Changes, CaptureError> {
    let new = capture.snapshot();
    let old = capture.snapshot_two_reads();
    match (&new, &old) {
        (Ok(a), Ok(b)) => {
            assert_eq!(a, b);
            let ltx = |c: &Changes| c.to_ltx(1, 1, 7).map_err(|e| format!("{e:?}"));
            assert_eq!(ltx(a), ltx(b));
        }
        (Err(a), Err(b)) => assert_eq!(
            std::mem::discriminant(a),
            std::mem::discriminant(b),
            "{a:?} vs {b:?}"
        ),
        _ => panic!("single read {new:?}, two reads {old:?}"),
    }
    new
}

#[test]
fn a_snapshot_matches_the_two_read_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    for page_size in [512, 1024, 4096, 65_536] {
        for pages in [0, 1, 2, 37] {
            let path = dir.path().join(format!("{page_size}-{pages}.db"));
            write_db(&path, page_size, pages);
            let capture = WalCapture::start(&path, page_size).unwrap();
            let changes = assert_matches_oracle(&capture).unwrap();
            assert_eq!(changes.commit, pages);
            assert_eq!(changes.page_size, page_size);
            assert_eq!(changes.pages.len(), pages as usize);
            assert_eq!(changes.post_apply, capture.checksum());
            for (pgno, page) in &changes.pages {
                assert_eq!(*page, test_page(*pgno, page_size));
            }
        }
    }
}

/// A database past the lock page (1 GiB in, at every page size): the lock
/// page is read over, neither checked nor shipped, whatever it holds. The
/// file is sparse.
#[test]
fn a_snapshot_across_the_lock_page_matches_the_two_read_snapshot() {
    let page_size = 65_536;
    let lock = lock_pgno(page_size);
    let commit = lock + 2;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.db");
    File::create(&path).unwrap();
    set_len(&path, u64::from(commit) * u64::from(page_size));
    let at = |pgno: u32| u64::from(pgno - 1) * u64::from(page_size);
    for pgno in [1, 2, lock - 1, lock + 1, lock + 2] {
        overwrite(&path, at(pgno), &test_page(pgno, page_size));
    }
    let capture = WalCapture::start(&path, page_size).unwrap();
    // Written after the capture took its checksums: it fails the snapshot
    // unless the lock page is skipped.
    overwrite(&path, at(lock), &test_page(9, page_size));
    // The oracle first: its whole-file buffer is gone before the single
    // read's pages arrive, so at most two copies are held at once.
    let old = capture.snapshot_two_reads().unwrap();
    let old_ltx = old.to_ltx(1, 1, 7).unwrap();
    let new = capture.snapshot().unwrap();
    assert_eq!(new.commit, commit);
    assert_eq!(new.pages.len(), commit as usize - 1);
    assert!(!new.pages.contains_key(&lock));
    assert_eq!(new.pages[&(lock + 1)], test_page(lock + 1, page_size));
    assert_eq!(new.post_apply, capture.checksum());
    assert!(new == old);
    drop(old);
    assert!(new.to_ltx(1, 1, 7).unwrap() == old_ltx);
}

#[test]
fn a_flipped_byte_is_a_loss() {
    let dir = tempfile::tempdir().unwrap();
    for page_size in [512, 4096] {
        for pgno in [1_u32, 5, 9] {
            let path = dir.path().join(format!("{page_size}-{pgno}.db"));
            write_db(&path, page_size, 9);
            let capture = WalCapture::start(&path, page_size).unwrap();
            let offset = u64::from(pgno - 1) * u64::from(page_size) + 100;
            overwrite(&path, offset, &[0xa5]);
            let got = assert_matches_oracle(&capture);
            assert!(matches!(got, Err(CaptureError::Lost(_))), "{got:?}");
        }
    }
}

#[test]
fn a_file_a_page_short_or_long_is_a_loss() {
    let dir = tempfile::tempdir().unwrap();
    let page_size = 4096;
    for pages in [0, 8, 10] {
        let path = dir.path().join(format!("{pages}.db"));
        write_db(&path, page_size, 9);
        let capture = WalCapture::start(&path, page_size).unwrap();
        write_db(&path, page_size, pages);
        let got = assert_matches_oracle(&capture);
        assert!(matches!(got, Err(CaptureError::Lost(_))), "{got:?}");
    }
    // Longer by a page of zeros.
    let path = dir.path().join("zeros.db");
    write_db(&path, page_size, 9);
    let capture = WalCapture::start(&path, page_size).unwrap();
    set_len(&path, 10 * u64::from(page_size));
    let got = assert_matches_oracle(&capture);
    assert!(matches!(got, Err(CaptureError::Lost(_))), "{got:?}");
}

#[test]
fn a_file_not_a_whole_number_of_pages_is_torn() {
    let dir = tempfile::tempdir().unwrap();
    let page_size = 4096;
    let path = dir.path().join("torn.db");
    write_db(&path, page_size, 9);
    let capture = WalCapture::start(&path, page_size).unwrap();
    for len in [9 * 4096 + 1, 9 * 4096 - 1, 1] {
        set_len(&path, len);
        let got = assert_matches_oracle(&capture);
        assert!(
            matches!(got, Err(CaptureError::Torn { len: l, page_size: 4096 }) if l == len),
            "{got:?}"
        );
    }
}

/// A snapshot of a real database restores to the same bytes, which SQLite
/// reads back.
#[test]
fn a_snapshot_round_trips_through_the_restorer() {
    let dir = tempfile::tempdir().unwrap();
    for page_size in [512_u32, 4096, 65_536] {
        let path = dir.path().join(format!("{page_size}.db"));
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA page_size = {page_size}; PRAGMA journal_mode = WAL;
             CREATE TABLE t (k INTEGER PRIMARY KEY, v BLOB);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
             INSERT INTO t SELECT i, randomblob(200) FROM n;
             PRAGMA wal_checkpoint(TRUNCATE);"
        ))
        .unwrap();
        let capture = WalCapture::start(&path, page_size).unwrap();
        assert!(capture.pages() > 1);
        let ltx = assert_matches_oracle(&capture)
            .unwrap()
            .to_ltx(1, 1, 7)
            .unwrap();
        let restored = dir.path().join(format!("{page_size}-restored.db"));
        let mut r = Restorer::create(&restored, 1 << 30).unwrap();
        r.apply(&ltx).unwrap();
        assert_eq!(r.finish().unwrap(), capture.checksum());
        assert_eq!(
            std::fs::read(&restored).unwrap(),
            std::fs::read(&path).unwrap()
        );
        let back = rusqlite::Connection::open(&restored).unwrap();
        let n: i64 = back
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 300);
        drop(conn);
    }
}

/// Copy time and peak memory of a snapshot at 25 and 100 MiB (4 KiB pages),
/// for one implementation per process, so the high-water mark is its own:
/// `cargo nextest run --release -p wasmkeep-storage --run-ignored only
/// --no-capture snapshot_copy`.
#[allow(clippy::print_stdout)] // a measurement prints what it measured
fn measure_snapshot_copy(name: &str, snapshot: fn(&WalCapture) -> Result<Changes, CaptureError>) {
    let dir = tempfile::tempdir().unwrap();
    for mib in [25_u32, 100] {
        let page_size = 4096;
        let path = dir.path().join(format!("{mib}.db"));
        write_db(&path, page_size, mib * 256);
        let capture = WalCapture::start(&path, page_size).unwrap();
        let mut times = Vec::new();
        for _ in 0..7 {
            let started = std::time::Instant::now();
            let changes = snapshot(&capture).unwrap();
            times.push(started.elapsed());
            assert_eq!(changes.commit, mib * 256);
        }
        times.sort();
        let peak = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmHWM:"))
                    .map(|l| l.trim_start_matches("VmHWM:").trim().to_owned())
            })
            .unwrap_or_default();
        println!(
            "{name} {mib} MiB: min {:?}, median {:?}, max {:?}; peak RSS so far {peak}",
            times[0],
            times[times.len() / 2],
            times[times.len() - 1]
        );
    }
}

#[test]
#[ignore = "a measurement: run by hand, in release"]
fn snapshot_copy_single_read() {
    measure_snapshot_copy("single read", WalCapture::snapshot);
}

#[test]
#[ignore = "a measurement: run by hand, in release"]
fn snapshot_copy_two_reads() {
    measure_snapshot_copy("two reads", WalCapture::snapshot_two_reads);
}
