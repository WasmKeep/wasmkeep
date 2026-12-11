//! One guest statement that fills the process-wide SQLite heap. A test of
//! its own binary: it opens databases at the smallest heap cap, which then
//! holds for the whole process.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use wasmkeep_storage::{
    ActorDb, MIN_SQLITE_HEAP_BYTES, SqlErrorKind, SqlValue as V, StateDir, Storage, StorageConfig,
};

/// Rows of 16 MB blobs, materialised by a sort: far past the cap in a few
/// large allocations.
const WIDE_ROWS: &str = "WITH RECURSIVE c(n, b) AS (SELECT 1, zeroblob(16000000) \
     UNION ALL SELECT n + 1, zeroblob(16000000) FROM c WHERE n < 300) \
     SELECT sum(length(b)) FROM (SELECT b || x'' AS b FROM c ORDER BY n DESC)";

/// Many small distinct rows: the heap fills in small steps, to within a
/// row of the cap.
const MANY_ROWS: &str = "WITH RECURSIVE c(n, b) AS (SELECT 1, randomblob(200) \
     UNION ALL SELECT n + 1, randomblob(200) FROM c WHERE n < 10000000) \
     SELECT count(*) FROM (SELECT DISTINCT b FROM c)";

fn storage(dir: &std::path::Path) -> Storage {
    let state = StateDir {
        dir: "actors/t".into(),
        scratch: ".deleting".into(),
        tenant: "t".into(),
    };
    let config = StorageConfig {
        sqlite_heap_bytes: MIN_SQLITE_HEAP_BYTES,
        // The memory cap is what these statements must hit. On a slow
        // runner the per-event SQL CPU budget (2 s by default) ran out
        // first and the refusal named CPU, not memory.
        max_sql_cpu_per_event: Duration::from_secs(120),
        ..StorageConfig::new(dir)
    };
    Storage::new(config, state)
}

fn cap() -> i64 {
    rusqlite::Connection::open_in_memory()
        .unwrap()
        .query_row("PRAGMA hard_heap_limit", [], |r| r.get(0))
        .unwrap()
}

/// The statement answers quota-exceeded for memory, in its own event.
fn refused(db: &mut ActorDb, sql: &str) {
    let err = db.query(sql, &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.contains("memory"), "{err:?}");
    // One statement per event: the next has the whole SQL CPU budget.
    db.end_event().unwrap();
}

/// A statement that needs most of the heap: it runs once the heap is free.
fn most_of_the_heap(db: &mut ActorDb) {
    let big = db
        .query(
            "SELECT length(printf('%.*c', 12000000, 'a')), \
             length(printf('%.*c', 12000000, 'b')), length(printf('%.*c', 12000000, 'c'))",
            &[],
        )
        .unwrap();
    assert_eq!(big.values[0][0], V::Integer(12_000_000));
    db.end_event().unwrap();
}

#[test]
fn a_statement_filling_the_heap_fails_alone_and_the_host_keeps_working() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path());
    let mut guest = storage.open("c", "guest").unwrap();
    let mut host = storage.open("c", "host").unwrap();
    assert_eq!(cap(), i64::try_from(MIN_SQLITE_HEAP_BYTES).unwrap());
    host.start_capture().unwrap();

    for sql in [WIDE_ROWS, MANY_ROWS] {
        // Alone: refused as a quota, and the heap is free afterwards.
        refused(&mut guest, sql);
        most_of_the_heap(&mut guest);

        // While another connection runs it in a loop, the host's
        // statements on a second connection and its capture succeed.
        let stop = Arc::new(AtomicBool::new(false));
        let count = Arc::new(AtomicU64::new(0));
        let looping = {
            let stop = Arc::clone(&stop);
            let count = Arc::clone(&count);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    refused(&mut guest, sql);
                    count.fetch_add(1, Ordering::Relaxed);
                }
                guest
            })
        };
        let started = Instant::now();
        let mut i = 0;
        while count.load(Ordering::Relaxed) < 5 || i < 100 {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{} refusals and {i} host rounds in 60 s",
                count.load(Ordering::Relaxed)
            );
            i += 1;
            host.exec("CREATE TABLE IF NOT EXISTS t (x)", &[]).unwrap();
            host.exec("INSERT INTO t VALUES (?1)", &[V::Integer(i)])
                .unwrap();
            host.set_meta("k", &i.to_string()).unwrap();
            assert_eq!(host.meta("k").unwrap(), Some(i.to_string()));
            host.alarm().unwrap();
            assert!(host.take_changes().unwrap().is_some());
            host.end_event().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        guest = looping.join().unwrap();
        most_of_the_heap(&mut guest);
    }
}
