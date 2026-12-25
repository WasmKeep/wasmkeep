//! Per-actor SQLite: round trips, persistence, error kinds, sandbox, quota.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use wasmkeep_storage::{ActorFiles, SqlErrorKind, SqlValue as V, StateDir, Storage, StorageConfig};

fn storage(dir: &tempfile::TempDir) -> Storage {
    rooted(StorageConfig::new(dir.path()))
}

#[test]
fn values_round_trip_through_params_and_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (i INTEGER, r REAL, s TEXT, b BLOB, n)", &[])
        .unwrap();
    let row = [
        V::Integer(-7),
        V::Real(1.5),
        V::Text("héllo".into()),
        V::Blob(vec![0, 255]),
        V::Null,
    ];
    assert_eq!(
        db.exec("INSERT INTO t VALUES (?1, ?2, ?3, ?4, ?5)", &row)
            .unwrap(),
        1
    );
    let rows = db.query("SELECT i, r, s, b, n FROM t", &[]).unwrap();
    assert_eq!(rows.columns, ["i", "r", "s", "b", "n"]);
    assert_eq!(rows.values, vec![row.to_vec()]);
}

#[test]
fn data_survives_closing_and_reopening() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = storage(&dir).open("c", "a").unwrap();
        db.exec("CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER)", &[])
            .unwrap();
        db.exec("INSERT INTO kv VALUES ('x', 41)", &[]).unwrap();
        db.exec("UPDATE kv SET v = v + 1", &[]).unwrap();
    } // dropped, as on a process restart
    let mut db = storage(&dir).open("c", "a").unwrap();
    let rows = db.query("SELECT v FROM kv WHERE k = 'x'", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(42)]]);
}

#[test]
fn each_address_has_its_own_database() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    let mut a = s.open("c", "Room").unwrap();
    let mut b = s.open("c", "room").unwrap();
    a.exec("CREATE TABLE only_in_a (x)", &[]).unwrap();
    let err = b.query("SELECT * FROM only_in_a", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::Syntax);
    assert_ne!(a.path(), b.path());
    assert!(
        a.path()
            .starts_with(dir.path().join("actors").join("t").join("c"))
    );
}

#[test]
fn statement_errors_have_the_right_kind() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec(
        "CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT NOT NULL UNIQUE)",
        &[],
    )
    .unwrap();
    db.exec("INSERT INTO u (v) VALUES ('a')", &[]).unwrap();

    let kind = |r: Result<u64, wasmkeep_storage::SqlError>| r.unwrap_err().kind;
    assert_eq!(kind(db.exec("SELEC 1", &[])), SqlErrorKind::Syntax);
    assert_eq!(
        kind(db.exec("INSERT INTO missing VALUES (1)", &[])),
        SqlErrorKind::Syntax
    );
    assert_eq!(
        kind(db.exec("INSERT INTO u (v) VALUES ('a')", &[])),
        SqlErrorKind::Constraint
    );
    assert_eq!(
        kind(db.exec("INSERT INTO u (v) VALUES (NULL)", &[])),
        SqlErrorKind::Constraint
    );
    assert_eq!(
        kind(db.exec("INSERT INTO u (v) VALUES (?1, ?2)", &[V::Null])),
        SqlErrorKind::Syntax
    );
    assert_eq!(
        kind(db.exec("INSERT INTO u (v) VALUES (?1)", &[])),
        SqlErrorKind::Bind
    );
    assert_eq!(
        kind(db.exec("INSERT INTO u (v) VALUES ('b'); DROP TABLE u", &[])),
        SqlErrorKind::MultipleStatements
    );
    // exec on a statement that returns rows points the guest at query.
    let err = db.exec("SELECT 1", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::Syntax);
    assert!(err.message.contains("query"), "{}", err.message);
    // The rejected multi-statement call did not run its first half.
    let rows = db.query("SELECT count(*) FROM u", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(1)]]);
}

/// The rows of `t`, and how many rows its trigger logged.
fn rows_and_log(db: &mut wasmkeep_storage::ActorDb) -> (Vec<Vec<V>>, i64) {
    let rows = db.query("SELECT a, b FROM t ORDER BY a", &[]).unwrap();
    let log = db.query("SELECT count(*) FROM log", &[]).unwrap();
    let [V::Integer(n)] = log.values[0][..] else {
        panic!("{log:?}")
    };
    (rows.values, n)
}

/// `t` with three rows, a trigger that logs each write of it to `log` and
/// to a full-text table, and results of at most `max_result_bytes`.
fn with_a_trigger(dir: &tempfile::TempDir, max_result_bytes: usize) -> wasmkeep_storage::ActorDb {
    let mut db = rooted(StorageConfig {
        max_result_bytes,
        ..StorageConfig::new(dir.path())
    })
    .open("c", "a")
    .unwrap();
    for sql in [
        "CREATE TABLE t (a INTEGER PRIMARY KEY, b)",
        "CREATE TABLE log (x)",
        "CREATE VIRTUAL TABLE words USING fts5(w)",
        "CREATE TRIGGER i AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.a); \
         INSERT INTO words VALUES ('row ' || new.a); END",
        "CREATE TRIGGER u AFTER UPDATE ON t BEGIN INSERT INTO log VALUES (new.a); END",
        "CREATE TRIGGER d AFTER DELETE ON t BEGIN INSERT INTO log VALUES (old.a); END",
        "INSERT INTO t VALUES (1, 'x'), (2, 'x'), (3, 'x')",
    ] {
        db.exec(sql, &[]).unwrap();
    }
    db
}

/// `exec` of a write that returns a row is refused and writes nothing, by
/// itself, inside a transaction and through `exec-durable`; one that
/// returns none runs.
#[test]
fn exec_of_a_write_that_returns_a_row_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_a_trigger(&dir, 16 << 20);
    db.start_capture().unwrap();
    db.take_changes().unwrap();
    let before = rows_and_log(&mut db);
    let refused = [
        "INSERT INTO t VALUES (9, 'y') RETURNING a",
        "INSERT INTO t VALUES (1, 'y') ON CONFLICT DO UPDATE SET b = 'z' RETURNING b",
        "REPLACE INTO t VALUES (1, 'y') RETURNING *",
        "UPDATE t SET b = 'y' RETURNING a",
        "DELETE FROM t RETURNING a",
    ];
    let run = [
        "INSERT INTO t VALUES (1, 'y') ON CONFLICT DO NOTHING RETURNING b",
        "UPDATE t SET b = 'y' WHERE a > 5 RETURNING a",
        "DELETE FROM t WHERE a > 5 RETURNING a",
    ];
    let refused = refused.map(|sql| (sql, false));
    for (sql, runs) in refused.into_iter().chain(run.map(|sql| (sql, true))) {
        for how in ["exec", "exec-durable", "exec-commit", "in a transaction"] {
            let answer = match how {
                "exec" => db.exec(sql, &[]),
                "exec-durable" => db.exec_durable(sql, &[]),
                "exec-commit" => db.exec_commit(sql, &[]),
                _ => {
                    db.exec("BEGIN", &[]).unwrap();
                    let answer = db.exec(sql, &[]);
                    no_host_savepoint(&mut db);
                    // The transaction goes on, without it.
                    db.exec("COMMIT", &[]).unwrap();
                    answer
                }
            };
            if runs {
                assert_eq!(answer.unwrap(), 0, "{how}: {sql}");
            } else {
                let err = answer.unwrap_err();
                assert_eq!(err.kind, SqlErrorKind::Syntax, "{how}: {sql}: {err:?}");
                assert!(err.message.contains("query"), "{how}: {sql}: {err:?}");
            }
            assert!(!db.in_transaction(), "{how}: {sql}");
            assert_eq!(rows_and_log(&mut db), before, "{how}: {sql}");
            let committed = db.take_changes().unwrap().is_some();
            // (That transaction commits, with nothing in it.)
            assert!(!committed || how == "in a transaction", "{how}: {sql}");
        }
    }
    // A read of no rows stays what it was.
    db.exec("SELECT a FROM t WHERE a > 5", &[]).unwrap();
}

/// The host's savepoint around a `RETURNING` write is closed.
fn no_host_savepoint(db: &mut wasmkeep_storage::ActorDb) {
    let err = db.exec("RELEASE _wasmkeep_returning", &[]).unwrap_err();
    assert!(err.message.contains("no such savepoint"), "{err:?}");
}

/// A `RETURNING` write inside a transaction that fails, before its first
/// step or after, leaves none of the host's savepoints open.
#[test]
fn a_returning_write_that_fails_closes_its_savepoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_a_trigger(&dir, 16 << 20);
    db.exec("BEGIN", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (4, 'mine')", &[]).unwrap();
    let two = [V::Integer(9), V::Integer(9)];
    let calls: [(&str, &[V]); 3] = [
        // A parameter short, one too many, and a constraint.
        ("INSERT INTO t VALUES (?1, ?2) RETURNING a", &two[..1]),
        ("INSERT INTO t VALUES (?1, 'p') RETURNING a", &two),
        ("INSERT INTO t VALUES (1, 'twice') RETURNING a", &[]),
    ];
    for (sql, params) in calls {
        db.query(sql, params).unwrap_err();
        no_host_savepoint(&mut db);
        db.exec(sql, params).unwrap_err();
        no_host_savepoint(&mut db);
    }
    db.exec("COMMIT", &[]).unwrap();
    assert_eq!(rows_and_log(&mut db).0.len(), 4);
}

/// `EXPLAIN` of a write writes nothing: the host puts no savepoint around
/// it (one would fail here).
#[test]
fn explain_of_a_write_is_not_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_a_trigger(&dir, 16 << 20);
    db.exec("BEGIN", &[]).unwrap();
    wasmkeep_storage::faults::fail_next("returning:savepoint");
    for sql in [
        "EXPLAIN INSERT INTO t VALUES (9, 'y')",
        "EXPLAIN QUERY PLAN UPDATE t SET b = 'y' WHERE a > 1 RETURNING a",
    ] {
        assert!(!db.query(sql, &[]).unwrap().values.is_empty(), "{sql}");
    }
    db.query("DELETE FROM t RETURNING a", &[]).unwrap_err();
    db.exec("COMMIT", &[]).unwrap();
    assert_eq!(rows_and_log(&mut db).0.len(), 3);
}

/// When the host cannot close its savepoint, nothing of the transaction
/// commits: the event's transaction is over, and the next event is as any.
/// The error is the statement's own if it failed.
#[test]
fn a_savepoint_that_cannot_be_closed_ends_the_transaction() {
    use wasmkeep_storage::faults::fail_next;
    let too_large = "INSERT INTO t VALUES (9, printf('%.*c', 9000, 'y')) RETURNING b";
    let fits = "INSERT INTO t VALUES (9, 'y') RETURNING b";
    let twice = "INSERT INTO t VALUES (1, 'y') RETURNING b";
    let short = "INSERT INTO t VALUES (9, ?1) RETURNING b";
    let none = "UPDATE t SET b = 'y' WHERE a > 50 RETURNING a";
    for (sql, exec, step, says) in [
        (too_large, false, "undo", "memory"),
        (too_large, false, "release", "memory"),
        (fits, false, "release", "memory"),
        (fits, true, "undo", "memory"),
        (none, true, "release", "memory"),
        (twice, false, "release", "UNIQUE"),
        (twice, true, "release", "UNIQUE"),
        (short, false, "undo", "parameter"),
    ] {
        // How many of the host's `ROLLBACK`s fail too.
        for stuck in 0..4 {
            let at = format!("{sql} (exec: {exec}), {step}, {stuck}");
            let dir = tempfile::tempdir().unwrap();
            let mut db = with_a_trigger(&dir, 4096);
            let before = rows_and_log(&mut db);
            db.exec("BEGIN", &[]).unwrap();
            db.exec("INSERT INTO t VALUES (4, 'mine')", &[]).unwrap();
            fail_next(&format!("returning:{step}"));
            for _ in 0..stuck {
                fail_next("returning:rollback");
            }
            let err = if exec {
                db.exec(sql, &[]).unwrap_err()
            } else {
                db.query(sql, &[]).unwrap_err()
            };
            assert!(err.message.contains(says), "{at}: {err:?}");
            // (The host tries twice at once.)
            assert_eq!(db.in_transaction(), stuck > 1, "{at}");
            // Neither the guest nor the host adds to it or commits it.
            db.exec("COMMIT", &[]).unwrap_err();
            db.exec("INSERT INTO t VALUES (5, 'after')", &[])
                .unwrap_err();
            if stuck == 3 {
                db.set_meta("k", "v").unwrap_err();
                assert!(db.in_transaction(), "{at}");
            }
            db.set_meta("k", "w").unwrap();
            assert!(!db.in_transaction(), "{at}");
            db.end_event().unwrap();
            assert_eq!(rows_and_log(&mut db), before, "{at}");
            assert_eq!(db.meta("k").unwrap().as_deref(), Some("w"), "{at}");
            db.exec("INSERT INTO t VALUES (6, 'next')", &[]).unwrap();
        }
    }
}

/// At the end of an event too: a transaction that cannot be rolled back
/// takes no other statement, and is rolled back before the next one.
#[test]
fn a_transaction_stuck_at_the_end_of_an_event_never_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_a_trigger(&dir, 4096);
    let before = rows_and_log(&mut db);
    db.exec("BEGIN", &[]).unwrap();
    for step in ["undo", "rollback", "rollback", "rollback"] {
        wasmkeep_storage::faults::fail_next(&format!("returning:{step}"));
    }
    db.exec("INSERT INTO t VALUES (9, 'y') RETURNING b", &[])
        .unwrap_err();
    db.end_event().unwrap_err();
    assert!(db.in_transaction());
    db.exec("INSERT INTO t VALUES (6, 'next')", &[]).unwrap();
    assert!(!db.in_transaction());
    let (rows, log) = rows_and_log(&mut db);
    assert_eq!((rows.len(), log), (4, before.1 + 1));
    assert_eq!(rows[3][0], V::Integer(6));
}

/// The answer of a call that is cut while it is held at `point` (of
/// [`wasmkeep_storage::faults`]); its event ends.
fn cut_at<T: Send>(
    db: &mut wasmkeep_storage::ActorDb,
    point: &str,
    call: impl FnOnce(&mut wasmkeep_storage::ActorDb) -> T + Send,
) -> T {
    use wasmkeep_storage::faults::{held, hold_next, release};
    hold_next(point);
    let cut = db.statement_cut();
    let answer = std::thread::scope(|s| {
        let call = s.spawn(|| call(db));
        while !held(point) {
            assert!(!call.is_finished(), "{point} was not reached");
            std::thread::yield_now();
        }
        // SQLite's handler reads its clock at most once a millisecond.
        std::thread::sleep(std::time::Duration::from_millis(2));
        drop(cut);
        release(point);
        call.join().unwrap()
    });
    db.end_event().unwrap();
    answer
}

/// Stopped while the host closes its savepoint, a write that succeeded
/// answers so, and one that is given up on is undone alone. The host's
/// statements are kept, and SQLite counts their steps from one run to the
/// next: it looks whether to stop in one run of some dozens.
#[test]
fn a_stop_does_not_reach_the_hosts_savepoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_a_trigger(&dir, 4096);
    let fits = "INSERT INTO t (b) VALUES ('y') RETURNING b";
    let too_large = "INSERT INTO t VALUES (9, printf('%.*c', 9000, 'y')) RETURNING b";
    for i in 0..60 {
        db.exec("BEGIN", &[]).unwrap();
        cut_at(&mut db, "returning:release", |db| db.query(fits, &[])).unwrap();
        for step in ["returning:undo", "returning:release"] {
            db.exec("BEGIN", &[]).unwrap();
            let (err, open) = cut_at(&mut db, step, |db| {
                (db.query(too_large, &[]).unwrap_err(), db.in_transaction())
            });
            assert!(err.message.contains("result larger"), "{i}: {err:?}");
            assert!(open, "{i}");
        }
    }
    assert_eq!(rows_and_log(&mut db).0.len(), 3);
}

/// A deadline that passes as the host opens its savepoint leaves none open
/// in a transaction that goes on.
#[test]
fn a_stop_at_the_hosts_savepoint_leaves_none_open() {
    let dir = tempfile::tempdir().unwrap();
    drop(with_a_trigger(&dir, 4096));
    let mut db = rooted(StorageConfig {
        max_statement_time: std::time::Duration::from_millis(5),
        ..StorageConfig::new(dir.path())
    })
    .open("c", "a")
    .unwrap();
    let late = std::time::Duration::from_millis(8);
    for i in 0..60 {
        db.exec("BEGIN", &[]).unwrap();
        wasmkeep_storage::faults::delay_next("returning:savepoint", late);
        let _ = db.query("UPDATE log SET x = x WHERE x > 50 RETURNING x", &[]);
        let left = db.exec("RELEASE _wasmkeep_returning", &[]);
        assert!(left.is_err(), "{i}: left open");
        db.end_event().unwrap();
    }
}

/// SQLite looks whether to stop a statement again after it committed
/// it: stopped from its commit on, a statement answers that it is done.
/// It looks after every hundredth step, so the shapes differ in theirs.
#[test]
fn a_statement_stopped_at_its_commit_answers_that_it_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (a INTEGER PRIMARY KEY, b)", &[])
        .unwrap();
    let x = [V::Text("x".into())];
    let mut wrong = Vec::new();
    for k in 1..110 {
        for how in [
            "exec",
            "exec-durable",
            "exec-commit",
            "query",
            "table",
            "COMMIT",
        ] {
            db.exec("DELETE FROM t", &[]).unwrap();
            let insert = format!("INSERT INTO t VALUES (1, ?1{})", " || ?1".repeat(k));
            let table = format!("CREATE TABLE n{k} AS SELECT 1{}", ", 1".repeat(k));
            if how == "COMMIT" {
                db.exec("BEGIN", &[]).unwrap();
                db.exec(&insert, &x).unwrap();
            }
            let answer = cut_at(&mut db, "commit", |db| match how {
                "exec" => db.exec(&insert, &x),
                "exec-durable" => db.exec_durable(&insert, &x),
                "exec-commit" => db.exec_commit(&insert, &x),
                "query" => {
                    let rows = db.query(&format!("{insert} RETURNING a"), &x);
                    rows.map(|rows| rows.values.len() as u64)
                }
                "table" => db.exec(&table, &[]).map(|_| 1),
                _ => db.exec("COMMIT", &[]),
            });
            let there = if how == "table" {
                format!("SELECT count(*) FROM sqlite_master WHERE name = 'n{k}'")
            } else {
                "SELECT count(*) FROM t".to_owned()
            };
            let there = db.query(&there, &[]).unwrap();
            assert_eq!(there.values, vec![vec![V::Integer(1)]], "{how}, {k}");
            if answer != Ok(1) {
                wrong.push((how, k));
            }
        }
    }
    assert!(wrong.is_empty(), "done, and answered an error: {wrong:?}");
}

/// A write whose rows are too large to return writes nothing, triggers
/// included. Inside a transaction, it alone is undone: what the transaction
/// wrote before stays, it goes on, and its own savepoints work.
#[test]
fn a_write_whose_result_is_too_large_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_a_trigger(&dir, 4096);
    db.start_capture().unwrap();
    let before = rows_and_log(&mut db);
    let many = "WITH RECURSIVE c(x) AS (SELECT 10 UNION ALL SELECT x + 1 FROM c WHERE x < 300)";
    let writes = [
        format!("{many} INSERT INTO t SELECT x, 'new' FROM c RETURNING a, b"),
        "INSERT INTO t VALUES (9, printf('%.*c', 9000, 'y')) RETURNING b".to_owned(),
        "UPDATE t SET b = printf('%.*c', 3000, 'y') RETURNING b".to_owned(),
        "DELETE FROM t RETURNING printf('%.*c', 3000, b)".to_owned(),
    ];
    for sql in &writes {
        let err = db.query(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{sql}: {err:?}");
        assert!(err.message.contains("result larger"), "{sql}: {err:?}");
        assert!(!db.in_transaction(), "{sql}");
        assert_eq!(rows_and_log(&mut db), before, "{sql}");
        assert!(db.take_changes().unwrap().is_none(), "{sql}: a commit");
    }
    for sql in &writes {
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (4, 'mine')", &[]).unwrap();
        db.exec("SAVEPOINT s", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (5, 'back')", &[]).unwrap();
        let open = rows_and_log(&mut db);
        let err = db.query(sql, &[]).unwrap_err();
        assert!(err.message.contains("result larger"), "{sql}: {err:?}");
        assert!(db.in_transaction(), "{sql}");
        assert_eq!(rows_and_log(&mut db), open, "{sql}");
        db.exec("ROLLBACK TO s", &[]).unwrap();
        db.exec("COMMIT", &[]).unwrap();
        let (rows, log) = rows_and_log(&mut db);
        assert_eq!((rows.len(), log), (4, before.1 + 1), "{sql}");
        assert_eq!(rows[3], [V::Integer(4), V::Text("mine".into())], "{sql}");
        db.exec("DELETE FROM t WHERE a = 4", &[]).unwrap();
        db.exec("DELETE FROM log", &[]).unwrap();
        db.exec("INSERT INTO log VALUES (1), (2), (3)", &[])
            .unwrap();
    }
    // One whose rows fit is as before, by itself and in a transaction,
    // which has no savepoint left over.
    for in_transaction in [false, true] {
        if in_transaction {
            db.exec("BEGIN", &[]).unwrap();
        }
        let rows = db
            .query("INSERT INTO t (b) VALUES ('fits') RETURNING b", &[])
            .unwrap();
        assert_eq!(rows.values, vec![vec![V::Text("fits".into())]]);
        let err = db.query("INSERT INTO t VALUES (1, 'twice') RETURNING a", &[]);
        assert_eq!(err.unwrap_err().kind, SqlErrorKind::Constraint);
        if in_transaction {
            no_host_savepoint(&mut db);
            db.exec("COMMIT", &[]).unwrap();
        }
    }
    assert_eq!(rows_and_log(&mut db).0.len(), 5);
}

/// Stopped at its CPU budget, wherever that falls, while it writes or while
/// it returns its rows, a write that answers an error wrote nothing.
#[test]
fn a_returning_write_stopped_at_its_budget_writes_nothing() {
    let (mut stopped, mut done) = (0, 0);
    for step in 0..60 {
        let dir = tempfile::tempdir().unwrap();
        let mut db = rooted(StorageConfig {
            max_sql_cpu_per_event: std::time::Duration::from_micros(500 + step * step * 40),
            ..StorageConfig::new(dir.path())
        })
        .open("c", "a")
        .unwrap();
        db.exec("CREATE TABLE t (a)", &[]).unwrap();
        db.end_event().unwrap();
        let answer = db.query(
            "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
             WHERE x < 5000) SELECT x FROM c RETURNING a",
            &[],
        );
        db.end_event().unwrap();
        db.end_event().unwrap();
        let there = db.query("SELECT count(*) FROM t", &[]).unwrap();
        let expected = match answer {
            Ok(rows) => {
                done += 1;
                assert_eq!(rows.values.len(), 5000);
                5000
            }
            Err(e) => {
                stopped += 1;
                assert_eq!(e.kind, SqlErrorKind::QuotaExceeded, "{e:?}");
                0
            }
        };
        assert_eq!(
            there.values,
            vec![vec![V::Integer(expected)]],
            "step {step}"
        );
    }
    assert!(stopped > 0 && done > 0, "{stopped} stopped, {done} done");
}

#[test]
fn sandbox_blocks_attach_pragmas_and_file_escapes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    let outside = dir.path().join("escape.db");
    let outside_sql = outside.display().to_string().replace('\'', "''");

    let denied = [
        format!("ATTACH DATABASE '{outside_sql}' AS x"),
        format!("VACUUM INTO '{outside_sql}'"),
        "PRAGMA journal_mode = DELETE".to_owned(),
        "PRAGMA synchronous = OFF".to_owned(),
        "PRAGMA writable_schema = ON".to_owned(),
        "PRAGMA max_page_count = 999999999".to_owned(),
        "PRAGMA hard_heap_limit = 0".to_owned(),
        "PRAGMA soft_heap_limit = 1".to_owned(),
        "PRAGMA temp_store = FILE".to_owned(),
        "SELECT * FROM pragma_hard_heap_limit".to_owned(),
        "SELECT load_extension('x')".to_owned(),
    ];
    for sql in &denied {
        let err = db.query(sql, &[]).unwrap_err();
        assert!(
            matches!(err.kind, SqlErrorKind::NotAllowed | SqlErrorKind::Syntax),
            "{sql}: {err:?}"
        );
    }
    assert!(
        !outside.exists(),
        "a statement wrote outside the actor database"
    );

    // Allowed: migrations and introspection.
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    db.query("PRAGMA user_version = 3", &[]).unwrap();
    let v = db.query("PRAGMA user_version", &[]).unwrap();
    assert_eq!(v.values, vec![vec![V::Integer(3)]]);
    assert_eq!(
        db.query("PRAGMA table_info(t)", &[]).unwrap().values.len(),
        1
    );
}

/// The statements the SDKs' schema check (`wasmkeep_schema`, #480) runs
/// in a pattern's `init`: the sandbox must allow them.
#[test]
fn the_sdk_schema_check_is_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec(
        "CREATE TABLE wasmkeep_kv (key BLOB PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID",
        &[],
    )
    .unwrap();
    db.exec(
        "CREATE TABLE IF NOT EXISTS wasmkeep_schema (pattern TEXT PRIMARY KEY, version INTEGER NOT NULL)",
        &[],
    )
    .unwrap();
    db.exec(
        "INSERT OR IGNORE INTO wasmkeep_schema (pattern, version) VALUES (?1, ?2)",
        &[V::Text("kv".into()), V::Integer(1)],
    )
    .unwrap();
    let rows = db
        .query(
            "SELECT m.name AS tbl, c.name AS col, c.type AS type FROM sqlite_master AS m, pragma_table_info(m.name) AS c \
             WHERE m.type = 'table' AND m.name IN (?1,?2,?3) ORDER BY m.name, c.cid",
            &[
                V::Text("wasmkeep_schema".into()),
                V::Text("wasmkeep_kv".into()),
                V::Text("wasmkeep_kv_meta".into()),
            ],
        )
        .unwrap();
    let t = |s: &str| V::Text(s.into());
    assert_eq!(
        rows.values,
        vec![
            vec![t("wasmkeep_kv"), t("key"), t("BLOB")],
            vec![t("wasmkeep_kv"), t("value"), t("BLOB")],
            vec![t("wasmkeep_schema"), t("pattern"), t("TEXT")],
            vec![t("wasmkeep_schema"), t("version"), t("INTEGER")],
        ]
    );
    let v = db
        .query(
            "SELECT version FROM wasmkeep_schema WHERE pattern = ?1",
            &[V::Text("kv".into())],
        )
        .unwrap();
    assert_eq!(v.values, vec![vec![V::Integer(1)]]);
}

#[test]
fn quota_stops_writes_but_not_reads() {
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_db_bytes: 256 * 1024,
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.exec("CREATE TABLE big (b BLOB)", &[]).unwrap();
    let blob = V::Blob(vec![7; 16 * 1024]);
    let mut inserted = 0;
    let err = loop {
        match db.exec("INSERT INTO big VALUES (?1)", std::slice::from_ref(&blob)) {
            Ok(_) => inserted += 1,
            Err(e) => break e,
        }
        assert!(inserted < 100, "quota never hit");
    };
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    let rows = db.query("SELECT count(*) FROM big", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(inserted)]]);
}

/// One call past `max_call_bytes` (its SQL, a slot per parameter, and
/// the text and blob bytes) is refused with `quota-exceeded` before it
/// runs, by `exec`, `exec-durable` and `query` alike (#474); one at the
/// bound runs.
#[test]
fn a_call_past_its_bound_is_refused_before_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_call_bytes: 4096,
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.exec("CREATE TABLE t (b)", &[]).unwrap();
    let sql = "INSERT INTO t VALUES (?1)";
    let fits = 4096 - sql.len() - std::mem::size_of::<V>();
    assert_eq!(
        wasmkeep_storage::call_bytes(sql, &[V::Blob(vec![1; fits])]),
        4096
    );
    db.exec(sql, &[V::Blob(vec![1; fits])]).unwrap();
    let over = [V::Text("x".repeat(fits + 1))];
    let refused = [
        db.exec(sql, &over).unwrap_err(),
        db.exec_durable(sql, &over).unwrap_err(),
        db.query("SELECT ?1", &[V::Blob(vec![1; 4096])])
            .unwrap_err(),
    ];
    for err in refused {
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    }
    let rows = db.query("SELECT count(*) FROM t", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(1)]]);
}

#[test]
fn an_open_transaction_is_rolled_back_at_the_end_of_the_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();

    db.exec("BEGIN", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    db.exec("COMMIT", &[]).unwrap();
    assert!(!db.end_event().unwrap());

    db.exec("BEGIN", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
    assert!(db.end_event().unwrap(), "expected a rollback");

    let rows = db.query("SELECT x FROM t", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(1)]]);
}

/// `exec-durable` never opens or controls a transaction: `BEGIN` and
/// `SAVEPOINT` are refused before they run (they used to run, then report
/// an error for a statement that had succeeded, with the connection left
/// at `synchronous = FULL`). A durable write still works afterwards.
#[test]
fn exec_durable_refuses_transaction_control() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    for sql in [
        "BEGIN",
        "BEGIN IMMEDIATE",
        "SAVEPOINT s",
        "RELEASE s",
        "ROLLBACK",
        "COMMIT",
        "END",
    ] {
        let err = db.exec_durable(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
        assert!(!db.in_transaction(), "{sql} opened a transaction");
    }
    assert_eq!(db.exec_durable("INSERT INTO t VALUES (1)", &[]).unwrap(), 1);
    assert!(!db.end_event().unwrap());
}

/// A write interrupted inside a transaction (its deadline passed) makes
/// SQLite roll the transaction back: the event's later statements are
/// refused with a clear `not-allowed` instead of each committing alone,
/// until the event ends; the next event starts clean.
#[test]
fn an_interrupted_write_aborts_the_events_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_statement_time = std::time::Duration::from_millis(300);
    let mut db = rooted(config).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    db.exec("BEGIN", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let err = db
        .exec(
            "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) \
             SELECT x FROM c",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    for sql in ["INSERT INTO t VALUES (2)", "COMMIT"] {
        let err = db.exec(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
        assert!(err.message.contains("rolled back"), "{sql}: {err:?}");
    }
    // Through exec-durable too, in or out of a transaction.
    for sql in ["COMMIT", "INSERT INTO t VALUES (2)"] {
        let err = db.exec_durable(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    // And `storage.flush` (ADR 0034): the guest believes its transaction
    // open, so nothing is made durable under it.
    for _ in 0..2 {
        let err = db.sync_committed().unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
        assert!(err.message.contains("rolled back"), "{err:?}");
        assert!(db.flushable().is_err());
    }
    // The guest's own ROLLBACK (an error handler's) is what happened: Ok.
    // However it is written.
    for rollback in ["ROLLBACK", "ROLLBACK TRANSACTION t1;", "/* x */ rollback"] {
        assert_eq!(db.exec(rollback, &[]).unwrap(), 0, "{rollback}");
    }
    let err = db.query("SELECT count(*) FROM t", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
    // The event ends; the next one starts clean, with nothing of the
    // rolled-back transaction kept.
    db.end_event().unwrap();
    assert_eq!(
        db.query("SELECT count(*) FROM t", &[]).unwrap().values,
        vec![vec![V::Integer(0)]]
    );
    assert_eq!(db.exec("INSERT INTO t VALUES (3)", &[]).unwrap(), 1);
}

#[test]
fn durable_writes_commit_and_persist() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = storage(&dir).open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        assert_eq!(db.exec_durable("INSERT INTO t VALUES (1)", &[]).unwrap(), 1);
        // Still sandboxed after the internal pragma toggle.
        assert_eq!(
            db.query("PRAGMA synchronous = OFF", &[]).unwrap_err().kind,
            SqlErrorKind::NotAllowed
        );
    }
    let mut db = storage(&dir).open("c", "a").unwrap();
    assert_eq!(db.query("SELECT x FROM t", &[]).unwrap().values.len(), 1);
}

#[test]
fn a_transaction_can_end_in_a_durable_commit() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = storage(&dir).open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
        db.exec_durable("COMMIT", &[]).unwrap();
        assert!(!db.in_transaction());
        assert!(!db.end_event().unwrap(), "nothing left to roll back");
        // `END` is COMMIT too.
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (3)", &[]).unwrap();
        db.exec_durable("END TRANSACTION", &[]).unwrap();
        assert_eq!(
            db.query("PRAGMA synchronous = OFF", &[]).unwrap_err().kind,
            SqlErrorKind::NotAllowed
        );
    }
    let mut db = storage(&dir).open("c", "a").unwrap();
    assert_eq!(db.query("SELECT x FROM t", &[]).unwrap().values.len(), 3);
}

#[cfg(unix)]
#[test]
fn a_durable_commit_fsyncs_the_wal() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    db.exec("BEGIN", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    // SQLite keeps its own handle; the fsync after the commit opens the
    // WAL anew, so it fails, and must say so rather than claim durability.
    let mut wal = db.path().as_os_str().to_owned();
    wal.push("-wal");
    let perms = |mode| std::fs::set_permissions(&wal, std::fs::Permissions::from_mode(mode));
    perms(0o000).unwrap();
    let r = db.exec_durable("COMMIT", &[]);
    perms(0o644).unwrap();
    let e = r.unwrap_err();
    assert_eq!(e.kind, SqlErrorKind::Internal, "{e:?}");
    assert!(e.message.contains("not fsynced"), "{e:?}");
    assert!(
        !db.in_transaction(),
        "committed, only not confirmed on disk"
    );
}

/// `storage.flush` on a single node (ADR 0034, section 4): plain commits
/// fsynced without a statement; refused, changing nothing, inside a
/// transaction; a failed fsync says so.
#[cfg(unix)]
#[test]
fn a_flush_fsyncs_plain_commits_and_not_inside_a_transaction() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = storage(&dir).open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.sync_committed().unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
        let e = db.sync_committed().unwrap_err();
        assert_eq!(e.kind, SqlErrorKind::NotAllowed, "{e:?}");
        assert!(db.in_transaction(), "the transaction is still open");
        db.exec("ROLLBACK", &[]).unwrap();
        let mut wal = db.path().as_os_str().to_owned();
        wal.push("-wal");
        let perms = |mode| std::fs::set_permissions(&wal, std::fs::Permissions::from_mode(mode));
        perms(0o000).unwrap();
        let r = db.sync_committed();
        perms(0o644).unwrap();
        let e = r.unwrap_err();
        assert_eq!(e.kind, SqlErrorKind::Internal, "{e:?}");
        assert!(e.message.contains("not fsynced"), "{e:?}");
    }
    let mut db = storage(&dir).open("c", "a").unwrap();
    assert_eq!(db.query("SELECT x FROM t", &[]).unwrap().values.len(), 1);
}

#[test]
fn inside_a_transaction_only_a_commit_can_be_durable() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    db.exec("BEGIN", &[]).unwrap();
    // Refused before it runs: nothing in a transaction is durable before
    // its COMMIT.
    let e = db
        .exec_durable("INSERT INTO t VALUES (1)", &[])
        .unwrap_err();
    assert_eq!(e.kind, SqlErrorKind::NotAllowed, "{e:?}");
    assert!(db.in_transaction(), "the transaction is still open");
    let e = db.exec_durable("SAVEPOINT s", &[]).unwrap_err();
    assert_eq!(e.kind, SqlErrorKind::NotAllowed, "{e:?}");
    db.exec("COMMIT", &[]).unwrap();
    assert!(db.query("SELECT x FROM t", &[]).unwrap().values.is_empty());
}

#[test]
fn delete_removes_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    let path = {
        let mut db = s.open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.path().to_owned()
    };
    assert!(path.exists());
    s.delete("c", "a").unwrap();
    assert!(!path.exists());
    s.delete("c", "a").unwrap(); // idempotent
    let mut db = s.open("c", "a").unwrap();
    assert_eq!(
        db.query("SELECT * FROM t", &[]).unwrap_err().kind,
        SqlErrorKind::Syntax
    );
}

/// Every file a node keeps beside an actor's database, by its literal
/// name: the database and its WAL and shared memory, the replica sidecar
/// and its temporary file, the copy a restore set aside (with its WAL and
/// shared memory), and a restore's temporary file. Spelled out here, not
/// taken from the crate, so a renamed suffix fails a test: the server
/// still writes these names from its own copies, and a server test that
/// restores over a local file and then deletes it comes when those
/// writers move into this crate.
const BESIDE: [&str; 9] = [
    "",
    "-wal",
    "-shm",
    ".replica",
    ".replica.tmp",
    ".replaced",
    ".replaced-wal",
    ".replaced-shm",
    ".restore",
];

fn with_suffix(path: &std::path::Path, suffix: &str) -> std::path::PathBuf {
    let mut file = path.as_os_str().to_owned();
    file.push(suffix);
    file.into()
}

fn leave_every_file(s: &Storage, name: &str) -> std::path::PathBuf {
    let path = {
        let mut db = s.open("c", name).unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.path().to_owned()
    };
    for suffix in BESIDE {
        let file = with_suffix(&path, suffix);
        if !file.exists() {
            std::fs::write(&file, "left").unwrap();
        }
    }
    path
}

fn left_in(dir: &std::path::Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn a_delete_leaves_no_file_of_the_actor_behind() {
    for durable in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let s = storage(&dir);
        let path = leave_every_file(&s, "a");
        let actor_dir = path.parent().unwrap();
        if durable {
            s.delete_durably("c", "a").unwrap();
        } else {
            s.delete("c", "a").unwrap();
        }
        assert_eq!(left_in(actor_dir), Vec::<std::ffi::OsString>::new());
    }
}

#[test]
fn a_delete_leaves_files_of_other_actors_alone() {
    // `a.db`'s database sits beside `a`'s as `a.db.db`: no file of one
    // actor's set is another's database, whichever is deleted.
    for (gone, kept) in [("a", "a.db"), ("a.db", "a"), ("a", "a.replaced")] {
        let dir = tempfile::tempdir().unwrap();
        let s = storage(&dir);
        let path = leave_every_file(&s, gone);
        let other = leave_every_file(&s, kept);
        s.delete("c", gone).unwrap();
        assert!(!path.exists(), "{gone}");
        for suffix in BESIDE {
            assert!(with_suffix(&other, suffix).exists(), "{kept}{suffix}");
        }
        let mut db = s.open("c", kept).unwrap();
        assert_eq!(db.query("SELECT x FROM t", &[]).unwrap().values.len(), 1);
    }
}

#[test]
fn a_file_that_cannot_be_removed_stops_the_delete_before_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    let path = leave_every_file(&s, "a");
    let tmp = with_suffix(&path, ".replica.tmp");
    std::fs::remove_file(&tmp).unwrap();
    std::fs::create_dir(&tmp).unwrap();
    match s.delete("c", "a").unwrap_err() {
        wasmkeep_storage::StorageError::Io { path: failed, .. } => assert_eq!(failed, tmp),
        other => panic!("{other:?}"),
    }
    // What comes before it in the order went; the sidecar and the
    // database, after it, are intact.
    assert!(!with_suffix(&path, ".replaced").exists());
    assert!(with_suffix(&path, ".replica").exists());
    let mut db = s.open("c", "a").unwrap();
    assert_eq!(db.query("SELECT x FROM t", &[]).unwrap().values.len(), 1);
    drop(db);
    // Once it can go, the next delete finishes the set.
    std::fs::remove_dir(&tmp).unwrap();
    s.delete("c", "a").unwrap();
    assert_eq!(
        left_in(path.parent().unwrap()),
        Vec::<std::ffi::OsString>::new()
    );
}

#[test]
fn the_file_set_names_every_file_kept_beside_a_database() {
    use wasmkeep_storage::files::DELETE_ORDER;
    let mut named: Vec<_> = DELETE_ORDER.to_vec();
    named.sort_unstable();
    let mut beside = BESIDE.to_vec();
    beside.sort_unstable();
    assert_eq!(named, beside);
    assert!(
        DELETE_ORDER.iter().all(|s| !s.ends_with(".db")),
        "a suffix ending in .db would name another actor's database"
    );
    // The database goes last, each WAL before its main file.
    assert_eq!(DELETE_ORDER.last(), Some(&""));
    let at = |s: &str| DELETE_ORDER.iter().position(|x| *x == s).unwrap();
    assert!(at("-wal") < at("") && at("-shm") < at(""));
    assert!(at(".replaced-wal") < at(".replaced") && at(".replaced-shm") < at(".replaced"));
    assert!(at(".replica") < at(""));
}

#[test]
fn a_sidecar_is_read_in_the_format_nodes_write() {
    use wasmkeep_storage::files::sidecar::{self, Sidecar};
    let dir = tempfile::tempdir().unwrap();
    let files = ActorFiles::new(dir.path().join("a.db"));
    assert_eq!(sidecar::read(&files), None);
    std::fs::write(
        dir.path().join("a.db.replica"),
        format!("3 41 {}\n", u64::MAX),
    )
    .unwrap();
    assert_eq!(
        sidecar::read(&files),
        Some(Sidecar {
            generation: 3,
            txid: 41,
            checksum: u64::MAX,
            in_bucket: false,
        })
    );
    // Flags follow the numbers, in any order; one this version does not
    // know changes nothing.
    for (flags, in_bucket) in [("b", true), ("later b 7", true), ("later bb", false)] {
        std::fs::write(
            dir.path().join("a.db.replica"),
            format!("3 41 {} {flags}\n", u64::MAX),
        )
        .unwrap();
        assert_eq!(
            sidecar::read(&files),
            Some(Sidecar {
                generation: 3,
                txid: 41,
                checksum: u64::MAX,
                in_bucket,
            }),
            "{flags}"
        );
    }
    std::fs::write(dir.path().join("a.db.replica"), "3 x 1\n").unwrap();
    assert_eq!(sidecar::read(&files), None);
}

#[test]
fn a_sidecar_is_written_whole_in_the_format_nodes_read() {
    use wasmkeep_storage::files::sidecar::{self, Sidecar};
    let dir = tempfile::tempdir().unwrap();
    let files = ActorFiles::new(dir.path().join("a.db"));
    let at = Sidecar {
        generation: 3,
        txid: 41,
        checksum: u64::MAX,
        in_bucket: true,
    };
    sidecar::write(&files, at, false).unwrap();
    #[cfg(feature = "fault-injection")]
    let before = wasmkeep_storage::faults::sidecar_syncs();
    sidecar::write(&files, at, true).unwrap();
    #[cfg(feature = "fault-injection")]
    assert_eq!(wasmkeep_storage::faults::sidecar_syncs(), before + 1);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("a.db.replica")).unwrap(),
        format!("3 41 {} b\n", u64::MAX)
    );
    assert!(!dir.path().join("a.db.replica.tmp").exists());
    assert_eq!(sidecar::read(&files), Some(at));
    // Written whole: the flag of an earlier write does not stay.
    let at = Sidecar {
        in_bucket: false,
        ..at
    };
    sidecar::write(&files, at, false).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("a.db.replica")).unwrap(),
        format!("3 41 {}\n", u64::MAX)
    );
}

/// The one copy set aside beside `files`' database that is not
/// `.replaced`: its suffix, numbered by the time.
fn copy_of(files: &ActorFiles) -> String {
    let copies: Vec<_> = files.copies().unwrap();
    let mut numbered = copies.into_iter().filter(|(n, _)| *n > 0);
    let (n, suffix) = numbered.next().expect("a copy");
    assert!(numbered.next().is_none(), "one copy");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    assert!(u128::from(n).abs_diff(now) < 60_000, "{n} is not the time");
    suffix
}

/// A database whose sidecar vouches for it, `checksum` (the file's own
/// unless given), at generation 2, txid 7.
fn vouched_database(dir: &tempfile::TempDir, checksum: Option<u64>) -> ActorFiles {
    use wasmkeep_storage::files::sidecar::{self, Sidecar};
    let s = storage(dir);
    let path = {
        let mut db = s.open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES ('kept')", &[]).unwrap();
        db.path().to_owned()
    };
    let files = ActorFiles::new(&path);
    assert!(!files.with("-wal").exists(), "checkpointed at close");
    let sum = wasmkeep_storage::wal::WalCapture::start(&path, 4096)
        .unwrap()
        .checksum()
        .value();
    sidecar::write(
        &files,
        Sidecar {
            generation: 2,
            txid: 7,
            checksum: checksum.unwrap_or(sum),
            in_bucket: true,
        },
        false,
    )
    .unwrap();
    std::fs::write(files.with(".replaced"), "an older copy").unwrap();
    files
}

/// A restore clears the database's place: an exact copy of a position
/// the bucket's history has passed is removed, any other file set aside.
/// A copy set aside earlier is kept when the database is removed.
#[test]
fn making_way_removes_only_an_exact_copy_the_history_has_passed() {
    use wasmkeep_storage::files::MadeWay;
    // An exact copy, passed: removed, with its sidecar.
    let dir = tempfile::tempdir().unwrap();
    let files = vouched_database(&dir, None);
    let mut asked = None;
    let made = files
        .make_way(|at| {
            asked = Some((at.generation, at.txid));
            true
        })
        .unwrap();
    assert_eq!((made, asked), (MadeWay::Removed, Some((2, 7))));
    assert!(!files.db().exists() && !files.with(".replica").exists());
    assert_eq!(
        std::fs::read_to_string(files.with(".replaced")).unwrap(),
        "an older copy"
    );
    // Nothing there now.
    assert_eq!(files.make_way(|_| true).unwrap(), MadeWay::Nothing);

    // An exact copy of a position the history has not passed: set aside.
    let dir = tempfile::tempdir().unwrap();
    let files = vouched_database(&dir, None);
    assert_eq!(files.make_way(|_| false).unwrap(), MadeWay::SetAside);
    assert!(!files.db().exists() && !files.with(".replica").exists());
    assert_eq!(
        std::fs::read(files.with(".replaced")).unwrap(),
        b"an older copy",
        "a copy never replaces another"
    );
    copy_of(&files);

    // A file changed since its sidecar: set aside, whatever the position.
    let dir = tempfile::tempdir().unwrap();
    let files = vouched_database(&dir, Some(1));
    assert_eq!(files.make_way(|_| true).unwrap(), MadeWay::SetAside);
    copy_of(&files);
    assert!(!files.db().exists());

    // No sidecar (data from before a cluster): set aside.
    let dir = tempfile::tempdir().unwrap();
    let files = vouched_database(&dir, None);
    std::fs::remove_file(files.with(".replica")).unwrap();
    assert_eq!(files.make_way(|_| true).unwrap(), MadeWay::SetAside);
    copy_of(&files);
}

/// Opening an actor's first database creates its class directory (and
/// the state directories above it) and fsyncs the parent of each one it
/// created, so a power loss cannot forget the directory a durable write's
/// file is in. A second actor of the class creates nothing and syncs no
/// directory.
#[cfg(feature = "fault-injection")]
#[test]
fn new_directories_are_fsynced_into_their_parents() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ours = || -> Vec<std::path::PathBuf> {
        wasmkeep_storage::faults::dir_syncs()
            .into_iter()
            .filter_map(|p| p.canonicalize().ok())
            .filter(|p| p.starts_with(&root))
            .collect()
    };
    let s = storage(&dir);
    let class = s.db_path("c", "a").parent().unwrap().canonicalize().ok();
    assert_eq!(class, None, "not created yet");
    drop(s.open("c", "a").unwrap());
    let class = s
        .db_path("c", "a")
        .parent()
        .unwrap()
        .canonicalize()
        .unwrap();
    let mut expected = Vec::new();
    let mut at = class.as_path();
    while at != root {
        let parent = at.parent().unwrap();
        expected.push(parent.to_owned());
        at = parent;
    }
    let mut synced = ours();
    synced.sort();
    expected.sort();
    assert_eq!(synced, expected);
    assert!(synced.contains(&root) && synced.contains(&class.parent().unwrap().to_owned()));
    drop(s.open("c", "b").unwrap());
    assert_eq!(ours().len(), expected.len(), "nothing new to sync");
}

/// A WAL that cannot be read is not taken for an absent one: the file is
/// not an exact copy, so it is neither reused nor removed.
#[cfg(unix)]
#[test]
fn an_unreadable_wal_is_not_an_absent_one() {
    use wasmkeep_storage::files::MadeWay;
    let dir = tempfile::tempdir().unwrap();
    let files = vouched_database(&dir, None);
    // A WAL whose metadata cannot be read (a symlink loop: ELOOP).
    let wal = files.with("-wal");
    std::os::unix::fs::symlink(&wal, &wal).unwrap();
    assert!(matches!(
        std::fs::metadata(&wal).map_err(|e| e.kind()),
        Err(k) if k != std::io::ErrorKind::NotFound
    ));
    assert_eq!(
        wasmkeep_storage::local_is_at(files.db(), 2, 7),
        None,
        "not reused"
    );
    assert_eq!(files.make_way(|_| true).unwrap(), MadeWay::SetAside);
    copy_of(&files);
}

/// With no database to set aside (a crash after the copy was made, before
/// the new file was put in place), the copy set aside before stays whole,
/// its WAL included; a WAL left without its database joins the copy.
#[test]
fn setting_aside_nothing_keeps_the_copy_and_its_wal() {
    let dir = tempfile::tempdir().unwrap();
    let files = ActorFiles::new(dir.path().join("a.db"));
    std::fs::write(files.with(".replaced"), "copy").unwrap();
    std::fs::write(files.with(".replaced-wal"), "acknowledged writes").unwrap();
    files.set_aside().unwrap();
    assert_eq!(
        std::fs::read_to_string(files.with(".replaced-wal")).unwrap(),
        "acknowledged writes"
    );
    assert_eq!(
        std::fs::read_to_string(files.with(".replaced")).unwrap(),
        "copy"
    );
    assert_eq!(
        files.make_way(|_| true).unwrap(),
        wasmkeep_storage::files::MadeWay::Nothing
    );
    assert!(files.with(".replaced-wal").exists());

    // Cut between the two renames: the copy is made, its WAL not yet.
    std::fs::remove_file(files.with(".replaced-wal")).unwrap();
    std::fs::write(files.with("-wal"), "its wal").unwrap();
    files.set_aside().unwrap();
    assert_eq!(
        std::fs::read_to_string(files.with(".replaced-wal")).unwrap(),
        "its wal"
    );
    assert!(!files.with("-wal").exists());

    // A WAL with no database beside another copy's WAL: both kept.
    std::fs::write(files.with("-wal"), "stray").unwrap();
    assert!(files.set_aside().is_err());
    assert!(files.with("-wal").exists() && files.with(".replaced-wal").exists());
}

/// A copy set aside never replaces an earlier one, its WAL included, two in
/// one millisecond or after the clock was put back: the next free number is
/// taken. The actor's delete removes them all.
#[test]
fn a_copy_set_aside_never_replaces_another() {
    let dir = tempfile::tempdir().unwrap();
    let files = ActorFiles::new(dir.path().join("a.db"));
    std::fs::write(files.with(".replaced"), "first").unwrap();
    std::fs::write(files.with(".replaced-wal"), "first's writes").unwrap();
    std::fs::write(files.db(), "second").unwrap();
    std::fs::write(files.with("-wal"), "second's writes").unwrap();
    files.set_aside_from(7).unwrap();
    let read = |s: &str| std::fs::read_to_string(files.with(s)).unwrap();
    assert_eq!(read(".replaced"), "first");
    assert_eq!(read(".replaced-wal"), "first's writes");
    assert_eq!(read(".replaced.7"), "second");
    assert_eq!(read(".replaced.7-wal"), "second's writes");
    assert!(!files.db().exists() && !files.with("-wal").exists());
    std::fs::write(files.db(), "third").unwrap();
    files.set_aside_from(7).unwrap();
    assert_eq!(read(".replaced.8"), "third");
    // A number of which only a WAL is left is not free.
    std::fs::write(files.with(".replaced.9-wal"), "another's writes").unwrap();
    std::fs::write(files.db(), "fourth").unwrap();
    files.set_aside_from(6).unwrap();
    std::fs::write(files.db(), "fifth").unwrap();
    files.set_aside_from(6).unwrap();
    assert_eq!(read(".replaced.6"), "fourth");
    assert_eq!(read(".replaced.10"), "fifth");
    assert!(!files.with(".replaced.10-wal").exists());
    let numbers: Vec<u64> = files
        .copies()
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(numbers, [0, 6, 7, 8, 9, 10]);
    // Another actor's file is never taken for a copy.
    std::fs::write(dir.path().join("a.db.replaced.1.db"), "another actor").unwrap();
    assert_eq!(files.copies().unwrap().len(), 6);
    files.delete(true).unwrap();
    let mut left: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    left.sort();
    assert_eq!(left, ["a.db.replaced.1.db"]);
}

/// The copies of an app are counted once each, with their WALs' bytes, and
/// nothing else is taken for one.
#[test]
fn the_copies_of_an_app_are_counted() {
    use wasmkeep_storage::files::{CopiesHeld, copies_in};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("app");
    assert_eq!(copies_in(&root).unwrap(), CopiesHeld::default());
    std::fs::create_dir_all(root.join("c")).unwrap();
    std::fs::create_dir_all(root.join("d")).unwrap();
    for (file, bytes) in [
        ("c/a.db", 100),
        ("c/a.db-wal", 100),
        ("c/a.db.replica", 100),
        ("c/a.db.restore", 100),
        // Actors whose names look like a copy's.
        ("c/a.db.replaced.1.db", 100),
        ("c/b.replaced.db", 100),
        ("c/a.db.replaced.x", 100),
        ("c/a.db.replaced", 1),
        ("c/a.db.replaced-wal", 2),
        ("c/a.db.replaced.1798114061826", 4),
        ("c/a.db.replaced.1798114061826-wal", 8),
        ("c/a.db.replaced.1.db.replaced.3", 16),
        ("d/a.db.replaced", 32),
        (".reclaim", 100),
    ] {
        std::fs::write(root.join(file), vec![0; bytes]).unwrap();
    }
    assert_eq!(
        copies_in(&root).unwrap(),
        CopiesHeld {
            copies: 4,
            bytes: 63
        }
    );
}

/// The names beside `a.db` in `dir`, sorted, the database's own included.
#[cfg(feature = "fault-injection")]
fn names_in(dir: &tempfile::TempDir) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A set-aside cut short after any step leaves the database and its WAL
/// together under one name or the other, and the next one ends it: one copy,
/// whole, whatever a start did meanwhile.
#[cfg(feature = "fault-injection")]
#[test]
fn a_set_aside_cut_short_leaves_the_database_with_its_wal() {
    use wasmkeep_storage::faults;
    for cut in ["sidecar", "database_linked", "linked", "unlinked"] {
        let dir = tempfile::tempdir().unwrap();
        let files = ActorFiles::new(dir.path().join("a.db"));
        std::fs::write(files.db(), "database").unwrap();
        std::fs::write(files.with("-wal"), "wal").unwrap();
        std::fs::write(files.with(".replica"), "1 2 3").unwrap();
        faults::fail_next(&format!("set_aside:{cut}"));
        files.set_aside_from(5).unwrap_err();
        let read = |s: &str| std::fs::read_to_string(files.with(s)).ok();
        assert_eq!(read(".replica"), None, "{cut}: no restore uses it");
        let whole = |db: &str, wal: &str| {
            read(db).as_deref() == Some("database") && read(wal).as_deref() == Some("wal")
        };
        assert!(
            whole("", "-wal") || whole(".replaced.5", ".replaced.5-wal"),
            "{cut}: {:?}",
            names_in(&dir)
        );
        assert!(
            read("").is_none() || whole("", "-wal"),
            "{cut}: a start would open the database without its WAL"
        );
        files.set_aside_from(9).unwrap();
        let n = if cut == "sidecar" { 9 } else { 5 };
        assert_eq!(
            names_in(&dir),
            [
                format!("a.db.replaced.{n}"),
                format!("a.db.replaced.{n}-wal")
            ],
            "{cut}"
        );
        assert!(whole(
            &format!(".replaced.{n}"),
            &format!(".replaced.{n}-wal")
        ));
    }
}

/// Cut short with both names there, the database is opened by the node's
/// start: its WAL goes into it, under both names. The copy's WAL is then an
/// older one, and is not kept beside it, nor is a new WAL lost for it.
#[cfg(feature = "fault-injection")]
#[test]
fn a_wal_linked_before_the_database_was_opened_again_is_not_the_copys() {
    use wasmkeep_storage::faults;
    for new_wal in [None, Some("new wal")] {
        let dir = tempfile::tempdir().unwrap();
        let files = ActorFiles::new(dir.path().join("a.db"));
        std::fs::write(files.db(), "database").unwrap();
        std::fs::write(files.with("-wal"), "old wal").unwrap();
        faults::fail_next("set_aside:linked");
        files.set_aside_from(5).unwrap_err();
        std::fs::remove_file(files.with("-wal")).unwrap();
        if let Some(wal) = new_wal {
            std::fs::write(files.with("-wal"), wal).unwrap();
        }
        files.set_aside_from(9).unwrap();
        assert!(files.with(".replaced.5").exists() && !files.db().exists());
        assert!(!files.with("-wal").exists());
        assert_eq!(
            std::fs::read_to_string(files.with(".replaced.5-wal"))
                .ok()
                .as_deref(),
            new_wal
        );
    }
}

/// A backup made with hard links gives the database a second name that is
/// not a copy's: it is set aside under a new one.
#[test]
fn a_second_name_elsewhere_is_not_a_copy() {
    let dir = tempfile::tempdir().unwrap();
    let files = ActorFiles::new(dir.path().join("a.db"));
    std::fs::write(files.db(), "database").unwrap();
    std::fs::write(files.with(".replaced"), "older").unwrap();
    std::fs::hard_link(files.db(), dir.path().join("backup")).unwrap();
    files.set_aside_from(5).unwrap();
    assert_eq!(
        std::fs::read_to_string(files.with(".replaced.5")).unwrap(),
        "database"
    );
    assert!(!files.db().exists() && dir.path().join("backup").exists());
}

/// On a file system that makes no hard link, the database and its WAL are
/// renamed to the number after the last one, whichever link is refused.
#[cfg(feature = "fault-injection")]
#[test]
fn without_hard_links_a_copy_is_made_by_renames() {
    let dir = tempfile::tempdir().unwrap();
    let files = ActorFiles::new(dir.path().join("a.db"));
    let read = |s: &str| std::fs::read_to_string(files.with(s)).unwrap();
    std::fs::write(files.with(".replaced.3"), "older").unwrap();
    std::fs::write(files.db(), "database").unwrap();
    std::fs::write(files.with("-wal"), "wal").unwrap();
    wasmkeep_storage::faults::fail_next("hard_link");
    files.set_aside_from(9).unwrap();
    assert_eq!(
        (read(".replaced.4"), read(".replaced.4-wal")),
        ("database".to_owned(), "wal".to_owned())
    );
    assert_eq!(read(".replaced.3"), "older");
    assert_eq!(names_in(&dir).len(), 3, "{:?}", names_in(&dir));
}

/// The removal of an exact copy cut short, its database gone and its sidecar
/// not: nothing is set aside, then or later.
#[cfg(feature = "fault-injection")]
#[test]
fn a_removal_cut_short_leaves_nothing_to_set_aside() {
    use wasmkeep_storage::files::MadeWay;
    let dir = tempfile::tempdir().unwrap();
    let files = vouched_database(&dir, None);
    wasmkeep_storage::faults::fail_next("set_aside:removed");
    files.make_way(|_| true).unwrap_err();
    assert!(!files.db().exists() && files.with(".replica").exists());
    assert_eq!(files.make_way(|_| true).unwrap(), MadeWay::Nothing);
    assert!(!files.with(".replica").exists());
    assert_eq!(files.copies().unwrap().len(), 1, "the older copy only");
}

/// A directory synced only part of the way (its parent synced, the next
/// one up failing) is not taken as durable by the retry: every directory
/// above a pending one is synced again.
#[cfg(feature = "fault-injection")]
#[test]
fn a_retry_after_a_partial_sync_syncs_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let class = root.join("state").join("c");
    let ours = || -> Vec<std::path::PathBuf> {
        wasmkeep_storage::faults::dir_syncs()
            .into_iter()
            .filter(|p| p.starts_with(&root))
            .collect()
    };
    // Syncing `state` (for `c`) works; syncing `root` (for `state`) fails.
    wasmkeep_storage::faults::fail_next(&format!("dir_sync:{}", root.display()));
    assert!(wasmkeep_storage::files::create_dir_all_synced(&class, &root).is_err());
    assert_eq!(ours(), [root.join("state")]);
    wasmkeep_storage::files::create_dir_all_synced(&class, &root).unwrap();
    assert!(
        ours().contains(&root),
        "the retry synced the rest: {:?}",
        ours()
    );
}

/// A slow directory fsync holds up only its own caller: a directory
/// already durable, and another one being created, go on meanwhile.
#[cfg(feature = "fault-injection")]
#[test]
fn a_slow_directory_sync_blocks_no_other_caller() {
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let known = root.join("known");
    wasmkeep_storage::files::create_dir_all_synced(&known, &root).unwrap();
    wasmkeep_storage::faults::hold_next("dir_sync");
    let slow = {
        let (path, root) = (root.join("slow"), root.clone());
        std::thread::spawn(move || wasmkeep_storage::files::create_dir_all_synced(&path, &root))
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while !wasmkeep_storage::faults::held("dir_sync") {
        assert!(Instant::now() < deadline, "the slow sync never started");
        std::thread::sleep(Duration::from_millis(5));
    }
    let others = {
        let (known, other, root) = (known.clone(), root.join("other"), root.clone());
        std::thread::spawn(move || {
            wasmkeep_storage::files::create_dir_all_synced(&known, &root).unwrap();
            wasmkeep_storage::files::create_dir_all_synced(&other, &root).unwrap();
        })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while !others.is_finished() {
        assert!(
            Instant::now() < deadline,
            "a slow fsync held up other callers"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    others.join().unwrap();
    wasmkeep_storage::faults::release("dir_sync");
    slow.join().unwrap().unwrap();
}

/// A directory whose parent's fsync failed is synced by the next call,
/// although it exists by then: existing is not the same as durable.
#[cfg(feature = "fault-injection")]
#[test]
fn a_directory_whose_sync_failed_is_synced_by_the_retry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let class = root.join("state").join("c");
    let ours = || -> Vec<std::path::PathBuf> {
        wasmkeep_storage::faults::dir_syncs()
            .into_iter()
            .filter(|p| p.starts_with(&root))
            .collect()
    };
    wasmkeep_storage::faults::fail_next("dir_sync");
    assert!(wasmkeep_storage::files::create_dir_all_synced(&class, &root).is_err());
    assert!(class.is_dir(), "created, not yet durable");
    assert_eq!(ours(), Vec::<std::path::PathBuf>::new());
    wasmkeep_storage::files::create_dir_all_synced(&class, &root).unwrap();
    let mut synced = ours();
    synced.sort();
    assert_eq!(synced, vec![root.clone(), root.join("state")]);
    wasmkeep_storage::files::create_dir_all_synced(&class, &root).unwrap();
    assert_eq!(ours().len(), 2, "durable now: nothing to sync again");
}

/// What a new process finds on disk is not known to be durable: an
/// earlier one may have created the directories and stopped before its
/// fsyncs. The first open of an actor after a restart syncs its directory
/// and every one above it up to the data directory, existing or not; the
/// next open of the class syncs nothing. A start syncs the data
/// directory's parent too, though the data directory exists.
#[cfg(feature = "fault-injection")]
#[test]
fn a_restart_syncs_existing_directories_up_to_the_data_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let ours = || -> Vec<std::path::PathBuf> {
        wasmkeep_storage::faults::dir_syncs()
            .into_iter()
            .filter(|p| p.starts_with(&root))
            .collect()
    };
    let s = rooted(StorageConfig::new(&root));
    drop(s.open("c", "a").unwrap());
    let first = ours().len();
    assert!(first >= 2, "{:?}", ours());
    // A new process: the directories exist, nothing is known.
    wasmkeep_storage::faults::forget_known_dirs();
    let s = rooted(StorageConfig::new(&root));
    drop(s.open("c", "b").unwrap());
    let again = ours();
    assert_eq!(
        again.len(),
        2 * first,
        "every directory synced again: {again:?}"
    );
    assert_eq!(again[first..], again[..first]);
    drop(s.open("c", "d").unwrap());
    assert_eq!(ours().len(), 2 * first, "known now");

    // The data directory, found at a start, is synced into its parent.
    let data = root.join("data");
    std::fs::create_dir(&data).unwrap();
    let before = ours().len();
    assert_ne!(
        wasmkeep_storage::prepare_data_root(&data).unwrap(),
        wasmkeep_storage::DataRoot::Created
    );
    assert_eq!(&ours()[before..], std::slice::from_ref(&root));
}

/// A start syncs the data directory and every directory above it, though
/// they exist: an earlier start that created them may have failed or
/// stopped before its fsyncs.
#[cfg(feature = "fault-injection")]
#[test]
fn a_start_after_a_failed_sync_syncs_the_whole_chain() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let data = root.join("new").join("data");
    wasmkeep_storage::faults::fail_next(&format!("dir_sync:{}", root.display()));
    assert!(wasmkeep_storage::prepare_data_root(&data).is_err());
    let before = wasmkeep_storage::faults::dir_syncs().len();
    // The next start finds every directory there.
    wasmkeep_storage::prepare_data_root(&data).unwrap();
    let synced = wasmkeep_storage::faults::dir_syncs()[before..].to_vec();
    for d in [
        root.join("new"),
        root.clone(),
        root.parent().unwrap().to_owned(),
    ] {
        assert!(
            synced.contains(&d),
            "{} not synced: {synced:?}",
            d.display()
        );
    }
    assert!(synced.contains(&std::path::PathBuf::from("/")));
}

/// An ancestor this account may not open, holding an entry this account
/// owns (which an earlier start may have created), fails the start, then
/// and on every retry: that entry's durability cannot be established.
#[cfg(unix)]
#[test]
fn an_unreadable_parent_of_an_own_directory_fails_the_start() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let locked = dir.path().canonicalize().unwrap().join("locked");
    std::fs::create_dir(&locked).unwrap();
    // Writable and searchable, but not readable.
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o300)).unwrap();
    let privileged = std::fs::File::open(&locked).is_ok();
    let data = locked.join("new").join("data");
    let first = wasmkeep_storage::prepare_data_root(&data);
    let retry = wasmkeep_storage::prepare_data_root(&data);
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    if privileged {
        return; // this account may read any directory
    }
    for r in [first, retry] {
        let e = r.expect_err("an unsyncable parent of an own directory must fail the start");
        assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied, "{e}");
    }
    assert!(data.is_dir());
}

/// Through a symlink in the configured path, a start syncs the directories
/// that really hold the entries.
#[cfg(all(feature = "fault-injection", unix))]
#[test]
fn a_start_through_a_symlink_syncs_the_real_chain() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::create_dir_all(root.join("real").join("new")).unwrap();
    std::os::unix::fs::symlink(root.join("real"), root.join("link")).unwrap();
    let before = wasmkeep_storage::faults::dir_syncs().len();
    wasmkeep_storage::prepare_data_root(&root.join("link").join("new").join("data")).unwrap();
    let synced = wasmkeep_storage::faults::dir_syncs()[before..].to_vec();
    for d in [
        root.join("real").join("new"),
        root.join("real"),
        root.clone(),
    ] {
        assert!(
            synced.contains(&d),
            "{} not synced: {synced:?}",
            d.display()
        );
    }
}

/// A data directory the node creates is fsynced into its parent, as are
/// the missing parents created for it.
#[cfg(feature = "fault-injection")]
#[test]
fn a_new_data_directory_is_fsynced_into_its_parent() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let data = root.join("srv").join("data");
    assert_eq!(
        wasmkeep_storage::prepare_data_root(&data).unwrap(),
        wasmkeep_storage::DataRoot::Created
    );
    let mut synced: Vec<_> = wasmkeep_storage::faults::dir_syncs()
        .into_iter()
        .filter(|p| p.starts_with(&root))
        .collect();
    synced.sort();
    assert_eq!(synced, vec![root.clone(), root.join("srv")]);
}

#[test]
fn a_durable_delete_removes_the_wal_and_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    let path = {
        let mut db = s.open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.path().to_owned()
    };
    s.delete_durably("c", "a").unwrap();
    for suffix in ["", "-wal", "-shm"] {
        assert!(!std::path::PathBuf::from(format!("{}{suffix}", path.display())).exists());
    }
    s.delete_durably("c", "a").unwrap(); // idempotent
    s.delete_durably("never", "made").unwrap(); // no directory
    let mut db = s.open("c", "a").unwrap();
    assert_eq!(
        db.query("SELECT * FROM t", &[]).unwrap_err().kind,
        SqlErrorKind::Syntax
    );
}

#[test]
fn host_tables_are_hidden_from_guests() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.set_alarm(1_000).unwrap();
    db.set_meta("component", "abc").unwrap();

    let attempts = [
        "SELECT * FROM _wasmkeep_alarm",
        "SELECT * FROM _WASMKEEP_META",
        "UPDATE _wasmkeep_alarm SET at = 0",
        "DELETE FROM _wasmkeep_meta",
        "INSERT INTO _wasmkeep_meta VALUES ('k', 'v')",
        "DROP TABLE _wasmkeep_alarm",
        "ALTER TABLE _wasmkeep_meta RENAME TO x",
        "CREATE INDEX i ON _wasmkeep_meta (value)",
        "CREATE TABLE _wasmkeep_mine (x)",
    ];
    for sql in attempts {
        let err = db.query(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    // Through a guest trigger, too.
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    let err = db
        .exec(
            "CREATE TRIGGER sneaky AFTER INSERT ON t BEGIN DELETE FROM _wasmkeep_alarm; END",
            &[],
        )
        .and_then(|_| db.exec("INSERT INTO t VALUES (1)", &[]))
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");

    assert_eq!(db.alarm().unwrap(), Some(1_000));
    assert_eq!(db.meta("component").unwrap().as_deref(), Some("abc"));
}

#[test]
fn alarms_and_meta_persist_and_follow_guest_transactions() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = storage(&dir).open("c", "a").unwrap();
        assert_eq!(db.alarm().unwrap(), None);
        db.set_alarm(5).unwrap();
        db.set_alarm(7).unwrap(); // replaces
        db.set_meta("component", "v1").unwrap();
        db.set_meta("component", "v2").unwrap();

        // Inside a guest transaction that is rolled back, the alarm change
        // is rolled back too.
        db.exec("BEGIN", &[]).unwrap();
        db.clear_alarm().unwrap();
        assert_eq!(db.alarm().unwrap(), None);
        assert!(db.end_event().unwrap());
        assert_eq!(db.alarm().unwrap(), Some(7));
    }
    let mut db = storage(&dir).open("c", "a").unwrap();
    assert_eq!(db.alarm().unwrap(), Some(7));
    assert_eq!(db.meta("component").unwrap().as_deref(), Some("v2"));
    db.clear_alarm().unwrap();
    assert_eq!(db.alarm().unwrap(), None);
}

#[test]
fn pending_alarms_are_found_by_scanning_the_data_dir() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    let long = "n".repeat(250); // hashed file name; address comes from meta
    s.open("c", "quiet").unwrap();
    s.open("c", "soon").unwrap().set_alarm(10).unwrap();
    s.open("other", &long).unwrap().set_alarm(20).unwrap();
    let mut cleared = s.open("c", "cleared").unwrap();
    cleared.set_alarm(30).unwrap();
    cleared.clear_alarm().unwrap();

    let scan = s.pending_alarms().unwrap();
    assert!(scan.skipped.is_empty(), "{:?}", scan.skipped);
    let mut found = scan.found;
    found.sort();
    assert_eq!(
        found,
        vec![
            ("t".into(), "c".into(), "soon".into(), 10),
            ("t".into(), "other".into(), long, 20),
        ]
    );
    assert!(
        rooted(StorageConfig::new(dir.path().join("empty")))
            .pending_alarms()
            .unwrap()
            .found
            .is_empty()
    );
}

/// The scan reads this root's databases only: another app's, in a folder
/// beside it, are its own node's to arm (ADR 0022).
#[test]
fn the_alarm_scan_reads_only_this_roots_databases() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    s.open("c", "mine").unwrap().set_alarm(10).unwrap();
    let other = Storage::new(
        StorageConfig::new(dir.path()),
        StateDir {
            dir: "actors/u".into(),
            scratch: ".deleting".into(),
            tenant: "u".into(),
        },
    );
    other.open("c", "theirs").unwrap().set_alarm(20).unwrap();
    assert_eq!(
        s.pending_alarms().unwrap().found,
        vec![("t".into(), "c".into(), "mine".into(), 10)]
    );
}

#[test]
fn one_unreadable_database_does_not_hide_the_other_alarms() {
    let dir = tempfile::tempdir().unwrap();
    let s = storage(&dir);
    s.open("c", "soon").unwrap().set_alarm(10).unwrap();
    // A file that is not a database, where a database would be.
    let bad = dir.path().join("actors/t/c/broken.db");
    std::fs::write(&bad, b"this is not a SQLite database, not even close").unwrap();
    let scan = s.pending_alarms().unwrap();
    assert_eq!(
        scan.found,
        vec![("t".into(), "c".into(), "soon".into(), 10)]
    );
    assert_eq!(scan.skipped.len(), 1, "{:?}", scan.skipped);
    // The error names the file and says why.
    let why = scan.skipped[0].to_string();
    assert!(why.contains("broken.db"), "{why}");
    assert!(why.contains(": "), "the cause is in the message: {why}");
}

// ---- Hardening from the security review. Each case is an
// attack a guest could make with nothing but `exec` and `query`.

#[test]
fn fts3_tokenizer_cannot_leak_or_install_a_function_pointer() {
    // With bound parameters SQLite allows fts3_tokenizer: one argument
    // returns a host pointer, two install one, and a virtual table using
    // it then calls the guest-chosen address (a segfault, or worse).
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    let leak = db.query("SELECT fts3_tokenizer(?1)", &[V::Text("simple".into())]);
    let leak = leak.unwrap_err();
    assert_eq!(leak.kind, SqlErrorKind::NotAllowed, "{leak:?}");
    let install = db.query(
        "SELECT fts3_tokenizer(?1, ?2)",
        &[V::Text("evil".into()), V::Blob(vec![0x41; 8])],
    );
    assert_eq!(install.unwrap_err().kind, SqlErrorKind::NotAllowed);
    // Built-in full-text search and r-trees still work.
    db.exec("CREATE VIRTUAL TABLE docs USING fts5(body)", &[])
        .unwrap();
    db.exec("INSERT INTO docs VALUES ('hello world')", &[])
        .unwrap();
    let hits = db
        .query("SELECT count(*) FROM docs WHERE docs MATCH 'hello'", &[])
        .unwrap();
    assert_eq!(hits.values, vec![vec![V::Integer(1)]]);
    db.exec("CREATE VIRTUAL TABLE old USING fts4(body)", &[])
        .unwrap();
    db.exec("CREATE VIRTUAL TABLE boxes USING rtree(id, x0, x1)", &[])
        .unwrap();
    // Other modules are refused.
    let err = db
        .exec("CREATE VIRTUAL TABLE s USING fts5vocab(docs, row)", &[])
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
}

#[test]
fn a_temp_table_cannot_shadow_or_reach_host_tables() {
    // The review's sequence: a temp table renamed onto a host table's name
    // shadows it (temp is searched first), and its trigger then runs host
    // writes with the sandbox off. Temp objects are refused outright.
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.set_meta("deploy_seq", "3").unwrap();
    for sql in [
        "CREATE TEMP TABLE x(key TEXT PRIMARY KEY, value TEXT)",
        "CREATE TABLE temp.x(key TEXT PRIMARY KEY, value TEXT)",
        "CREATE TEMP VIEW v AS SELECT 1",
    ] {
        let err = db.exec(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    db.exec("CREATE TABLE y(key TEXT PRIMARY KEY, value TEXT)", &[])
        .unwrap();
    let err = db
        .exec(
            "CREATE TEMP TRIGGER tr AFTER INSERT ON y BEGIN SELECT 1; END",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
    // The host still reads its own value.
    assert_eq!(db.meta("deploy_seq").unwrap().as_deref(), Some("3"));
}

#[test]
fn a_runaway_statement_is_stopped_at_its_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_statement_time = std::time::Duration::from_millis(300);
    let mut db = rooted(config).open("c", "a").unwrap();
    let started = std::time::Instant::now();
    let err = db
        .query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) \
             SELECT count(*) FROM c",
            &[],
        )
        .unwrap_err();
    let took = started.elapsed();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(
        took < std::time::Duration::from_secs(3),
        "stopped after {took:?}"
    );
    // The connection is usable afterwards, and host statements have no
    // deadline left over.
    assert_eq!(
        db.query("SELECT 1", &[]).unwrap().values,
        vec![vec![V::Integer(1)]]
    );
    db.set_meta("k", "v").unwrap();
}

#[test]
fn values_and_results_are_capped() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_value_bytes = 1 << 20;
    config.max_result_bytes = 4 << 20;
    let mut db = rooted(config).open("c", "a").unwrap();
    // One value over the cap.
    let err = db.query("SELECT zeroblob(2000000)", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    // Many rows under it, together over the result cap: refused while
    // reading, not after holding them all.
    let err = db
        .query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) \
             SELECT zeroblob(500000) FROM c",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    // A replacement that grows a value past the cap.
    let err = db
        .query(
            "SELECT length(replace(printf('%.*c', 600000, 'a'), 'a', 'bb'))",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    // Under both caps: fine.
    let ok = db.query("SELECT length(zeroblob(500000))", &[]).unwrap();
    assert_eq!(ok.values, vec![vec![V::Integer(500_000)]]);
}

#[test]
fn result_cap_counts_empty_text_rows() {
    assert_empty_rows_hit_result_cap("''");
}

#[test]
fn result_cap_counts_empty_blob_rows() {
    assert_empty_rows_hit_result_cap("x''");
}

fn assert_empty_rows_hit_result_cap(value: &str) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_result_bytes = 1024;
    let mut db = rooted(config).open("c", "a").unwrap();
    let err = db
        .query(
            &format!(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL \
                 SELECT x + 1 FROM c WHERE x < 100) SELECT {value} AS v FROM c"
            ),
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert_eq!(
        err.message,
        "result larger than 1024 bytes; select less or page through it"
    );
    // Quota rejection leaves the connection usable for ordinary small results.
    assert_eq!(
        db.query("SELECT 1 AS n, 'ok' AS t, x'01' AS b, NULL AS z", &[])
            .unwrap()
            .values,
        vec![vec![
            V::Integer(1),
            V::Text("ok".into()),
            V::Blob(vec![1]),
            V::Null,
        ]]
    );
}

#[test]
fn result_cap_counts_empty_cells_in_a_wide_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_result_bytes = 4096;
    let mut db = rooted(config).open("c", "a").unwrap();
    // The column names fit; their cells must also be charged.
    let cells = ["'' AS v"; 64].join(", ");
    assert!(
        db.query(&format!("SELECT {cells} WHERE 0"), &[])
            .unwrap()
            .values
            .is_empty()
    );
    let err = db.query(&format!("SELECT {cells}"), &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.starts_with("result larger than 4096 bytes"));
}

#[test]
fn result_cap_counts_column_names_even_without_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_result_bytes = 1024;
    let mut db = rooted(config).open("c", "a").unwrap();
    let alias = "a".repeat(2048);
    for condition in ["", " WHERE 0"] {
        let err = db
            .query(&format!("SELECT '' AS \"{alias}\"{condition}"), &[])
            .unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
        assert_eq!(
            err.message,
            "result larger than 1024 bytes; select less or page through it"
        );
    }
}

#[test]
fn result_cap_charges_column_names_only_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_result_bytes = 4096;
    let mut db = rooted(config).open("c", "a").unwrap();
    let alias = "a".repeat(1024);
    let rows = db
        .query(
            &format!(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL \
                 SELECT x + 1 FROM c WHERE x < 10) SELECT '' AS \"{alias}\" FROM c"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(rows.columns, [alias]);
    assert_eq!(rows.values, vec![vec![V::Text(String::new())]; 10]);
}

#[test]
fn result_cap_counts_lossy_text_expansion() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_result_bytes = 2048;
    let mut db = rooted(config).open("c", "a").unwrap();
    let sql = "SELECT CAST(?1 AS TEXT) AS v";
    // Preserve SQLite text conversion, including mixed valid/invalid UTF-8.
    let bytes = b"ok\xc3\xa9\xff\xf0\x90\x80";
    assert_eq!(
        db.query(sql, &[V::Blob(bytes.to_vec())]).unwrap().values,
        vec![vec![V::Text(String::from_utf8_lossy(bytes).into_owned())]]
    );
    assert_eq!(
        db.query(sql, &[V::Blob(vec![b'a'; 1000])]).unwrap().values,
        vec![vec![V::Text("a".repeat(1000))]]
    );
    // Raw bytes fit, but each invalid byte becomes a three-byte replacement.
    let err = db.query(sql, &[V::Blob(vec![0xff; 1000])]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.starts_with("result larger than 2048 bytes"));
}

#[test]
fn writes_stop_when_one_event_fills_the_wal() {
    // Replication keeps committed pages in the WAL until the host captures
    // them between events; one event rewriting the same rows must not grow it
    // without bound.
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_wal_bytes: 1024 * 1024,
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.start_capture().unwrap();
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB)", &[])
        .unwrap();
    db.exec("INSERT INTO t VALUES (1, NULL)", &[]).unwrap();
    // Different bytes each time: SQLite skips rewriting identical content.
    let blob = |n: u8| V::Blob(vec![n; 64 * 1024]);
    let mut writes = 0u32;
    let err = loop {
        match db.exec("UPDATE t SET b = ?1 WHERE id = 1", &[blob(writes as u8)]) {
            Ok(_) => writes += 1,
            Err(e) => break e,
        }
        assert!(writes < 1000, "the WAL grew without bound");
    };
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.contains("one event"), "{err:?}");
    // Reads and transaction control still work.
    db.query("SELECT count(*) FROM t", &[]).unwrap();
    db.exec("BEGIN", &[]).unwrap();
    db.exec("ROLLBACK", &[]).unwrap();
    // Once the host has captured the changes, writes work again.
    assert!(db.take_changes().unwrap().is_some());
    db.exec("UPDATE t SET b = ?1 WHERE id = 1", &[blob(1)])
        .unwrap();
}

#[test]
fn a_rolled_back_transaction_that_filled_the_wal_does_not_wedge_the_actor() {
    // A transaction larger than the page cache spills to the WAL; rolled
    // back, its frames stay in the file. The next capture must still empty
    // the WAL, or every later write would be refused.
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_wal_bytes: 1024 * 1024,
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.start_capture().unwrap();
    db.exec("CREATE TABLE t (b BLOB)", &[]).unwrap();
    db.take_changes().unwrap();
    db.exec("BEGIN", &[]).unwrap();
    let mut n = 0;
    let err = loop {
        match db.exec("INSERT INTO t VALUES (randomblob(500000))", &[]) {
            Ok(_) => n += 1,
            Err(e) => break e,
        }
        assert!(n < 100, "the WAL grew without bound");
    };
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(db.end_event().unwrap(), "the transaction was rolled back");
    assert!(db.take_changes().unwrap().is_none());
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    // The checkpoint lost nothing: what was captured is what is on disk.
    assert!(db.take_changes().unwrap().is_some());
    db.snapshot().unwrap();
}

#[test]
fn sql_cpu_per_event_is_bounded() {
    // The guest's own CPU budget does not see time spent in SQLite; one
    // event's statements share their own CPU budget.
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_sql_cpu_per_event: std::time::Duration::from_millis(50),
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    // One long statement is stopped at the budget, well before its own
    // (wall-clock) deadline.
    let started = std::time::Instant::now();
    let err = db
        .query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
             WHERE x < 1000000000) SELECT count(*) FROM c",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    // The event's budget is spent: even a cheap statement is refused.
    let err = db.query("SELECT 1", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    // The next event starts with the full budget.
    db.end_event().unwrap();
    db.query("SELECT 1", &[]).unwrap();
    // Many short statements add up too. Each is small enough that several
    // fit in the budget even on a slow, shared machine.
    let mut n = 0;
    let err = loop {
        let r = db.query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
             WHERE x < 2000) SELECT count(*) FROM c",
            &[],
        );
        match r {
            Ok(_) => n += 1,
            Err(e) => break e,
        }
        assert!(n < 100_000, "never stopped");
    };
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(n > 1, "a few short statements fit");
}

/// Opening an actor's database waits for a lock another connection holds
/// for a moment (the previous instance's connection closing after
/// hibernation checkpoints under a lock) instead of failing with "database
/// is locked": under load that failure surfaced as WebSockets closed with
/// "unavailable" in the chat and agent tests.
#[test]
fn opening_waits_for_a_lock_held_for_a_moment() {
    let dir = tempfile::tempdir().unwrap();
    let store = storage(&dir);
    drop(store.open("c", "a").unwrap()); // created, in WAL mode
    let path = dir.path().join("actors/t/c/a.db");
    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let holder = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        other.execute_batch("COMMIT").unwrap();
    });
    let opened = store.open("c", "a");
    holder.join().unwrap();
    let mut db = opened.unwrap();
    db.exec("CREATE TABLE ok (x)", &[]).unwrap();
}

/// Two connections of one actor overlapping, as an instance closing after
/// hibernation overlaps the next one opening: every open and write must
/// succeed (no "database is locked").
#[test]
fn overlapping_opens_and_closes_of_one_database_all_succeed() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(storage(&dir));
    drop(store.open("c", "a").unwrap());
    let workers: Vec<_> = (0..4)
        .map(|w| {
            let store = std::sync::Arc::clone(&store);
            std::thread::spawn(move || {
                for i in 0..200 {
                    let mut db = store
                        .open("c", "a")
                        .unwrap_or_else(|e| panic!("worker {w}, round {i}: {e}"));
                    db.exec("CREATE TABLE IF NOT EXISTS n (x)", &[])
                        .unwrap_or_else(|e| panic!("worker {w}, round {i}: {e:?}"));
                    db.exec("INSERT INTO n VALUES (1)", &[])
                        .unwrap_or_else(|e| panic!("worker {w}, round {i}: {e:?}"));
                }
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
}

/// A "busy" answer while opening is tried again (it can come without
/// SQLite's busy handler in WAL mode), and given up after five attempts,
/// with SQLite's code in the message.
#[cfg(feature = "fault-injection")]
#[test]
fn a_busy_open_is_tried_again_then_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let store = storage(&dir);
    for _ in 0..4 {
        wasmkeep_storage::faults::fail_next("open_busy");
    }
    let mut db = store.open("c", "a").expect("opened at the fifth attempt");
    db.exec("CREATE TABLE ok (x)", &[]).unwrap();
    drop(db);
    for _ in 0..5 {
        wasmkeep_storage::faults::fail_next("open_busy");
    }
    let err = store.open("c", "b").unwrap_err().to_string();
    assert!(err.contains("database is locked"), "{err}");
    assert!(err.contains("(SQLite code 5)"), "{err}");
}

/// A durable statement that changes nothing still makes the plain commits
/// before it durable: SQLite writes no WAL frame for it, so syncs nothing at
/// its commit, and the host fsyncs the WAL after it. `exec_commit` (a caller
/// that makes the commit durable itself) does not.
#[cfg(feature = "fault-injection")]
#[test]
fn a_durable_statement_that_changes_nothing_syncs_the_commits_before_it() {
    use wasmkeep_storage::faults::wal_syncs;
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (k INTEGER PRIMARY KEY, v)", &[])
        .unwrap();
    for (n, sql) in [
        "UPDATE t SET v = 0 WHERE k = -1",
        "INSERT INTO t VALUES (1, 'x') ON CONFLICT DO NOTHING",
        "DELETE FROM t WHERE k = -1",
        "CREATE TABLE IF NOT EXISTS t (k)",
    ]
    .into_iter()
    .enumerate()
    {
        let k = i64::try_from(n).unwrap() + 10;
        // A plain commit: in the WAL, not synced.
        db.exec("INSERT INTO t VALUES (?1, 'plain')", &[V::Integer(k)])
            .unwrap();
        if n == 1 {
            db.exec("INSERT INTO t VALUES (1, 'x')", &[]).unwrap();
        }
        let before = wal_syncs();
        db.exec_durable(sql, &[]).unwrap();
        assert_eq!(wal_syncs(), before + 1, "no WAL fsync after {sql}");
        // The cluster's path: no local fsync.
        db.exec("INSERT INTO t VALUES (?1, 'plain')", &[V::Integer(k + 100)])
            .unwrap();
        let before = wal_syncs();
        db.exec_commit(sql, &[]).unwrap();
        assert_eq!(wal_syncs(), before, "a WAL fsync after exec_commit({sql})");
    }
    // A statement that writes is synced after it too.
    let before = wal_syncs();
    assert_eq!(
        db.exec_durable("INSERT INTO t VALUES (99, 'durable')", &[])
            .unwrap(),
        1
    );
    assert_eq!(wal_syncs(), before + 1);
}

/// `exec_commit` is `exec_durable` for a caller that makes the commit
/// durable itself: the same rules about transactions, and no fsync of its
/// own. With the WAL unreadable to a new handle, the fsync `exec_durable`
/// does after a transaction's `COMMIT` fails; `exec_commit` does not try.
#[cfg(unix)]
#[test]
fn a_commit_without_a_local_sync_keeps_the_rules_and_skips_the_fsync() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = storage(&dir).open("c", "a").unwrap();
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        for sql in ["BEGIN", "SAVEPOINT s", "RELEASE s", "ROLLBACK", "COMMIT"] {
            let err = db.exec_commit(sql, &[]).unwrap_err();
            assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
            assert!(!db.in_transaction(), "{sql} opened a transaction");
        }
        assert_eq!(db.exec_commit("INSERT INTO t VALUES (1)", &[]).unwrap(), 1);
        // Inside a transaction only its COMMIT runs.
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
        let err = db.exec_commit("INSERT INTO t VALUES (3)", &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
        let mut wal = db.path().as_os_str().to_owned();
        wal.push("-wal");
        let perms = |mode| std::fs::set_permissions(&wal, std::fs::Permissions::from_mode(mode));
        perms(0o000).unwrap();
        let r = db.exec_commit("COMMIT", &[]);
        perms(0o644).unwrap();
        r.unwrap();
        assert!(!db.in_transaction());
        assert!(!db.end_event().unwrap(), "nothing left to roll back");
    }
    let mut db = storage(&dir).open("c", "a").unwrap();
    assert_eq!(db.query("SELECT x FROM t", &[]).unwrap().values.len(), 2);
}

/// The guest's sequence: a foreign key from a guest table to a host table,
/// with `ON DELETE CASCADE`, and a trigger on the guest table that copies
/// host metadata out. The host's own `DELETE` (clearing the alarm) must not
/// run the cascade or the trigger with the host's privileges.
#[test]
fn a_host_delete_does_not_cascade_into_guest_triggers() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.set_meta("secret", "s3cr3t").unwrap();
    let steps = [
        "PRAGMA foreign_keys=OFF",
        "CREATE TABLE g (a INTEGER REFERENCES _wasmkeep_alarm(id) ON DELETE CASCADE)",
        "CREATE TABLE leak(k,v)",
        "INSERT INTO g VALUES(1)",
        "PRAGMA foreign_keys=ON",
        "CREATE TRIGGER tr AFTER DELETE ON g BEGIN \
         INSERT INTO leak SELECT key,value FROM _wasmkeep_meta; END",
    ];
    let results: Vec<_> = steps.iter().map(|sql| db.exec(sql, &[])).collect();
    // A foreign key to a host table is refused outright.
    let err = results[1].as_ref().unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
    db.set_alarm(5_000).unwrap();
    db.clear_alarm().unwrap();
    assert_eq!(db.alarm().unwrap(), None);
    let leaked = db.query("SELECT count(*) FROM leak", &[]).unwrap();
    assert_eq!(leaked.values, vec![vec![V::Integer(0)]]);
}

/// The same, with the foreign key and trigger already in the file (written
/// by an older version, or by hand): host statements still run none of the
/// guest's triggers or cascades, in or out of a guest transaction, and the
/// guest's own triggers and foreign keys keep working.
#[test]
fn host_statements_run_no_guest_trigger_or_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let store = storage(&dir);
    drop(store.open("c", "a").unwrap());
    let raw = rusqlite::Connection::open(dir.path().join("actors/t/c/a.db")).unwrap();
    raw.execute_batch(
        "CREATE TABLE g (a INTEGER REFERENCES _wasmkeep_alarm(id) ON DELETE CASCADE);
         CREATE TABLE leak(k, v);
         CREATE TRIGGER tr AFTER DELETE ON g BEGIN
             INSERT INTO leak SELECT key, value FROM _wasmkeep_meta;
         END;
         CREATE TRIGGER ta AFTER INSERT ON _wasmkeep_meta BEGIN
             INSERT INTO leak VALUES ('meta', new.value);
         END;",
    )
    .unwrap();
    let mut db = store.open("c", "a").unwrap();
    db.set_meta("secret", "s3cr3t").unwrap();
    for in_transaction in [false, true] {
        db.set_alarm(5_000).unwrap();
        // The guest cannot write a row that references a host table (the
        // foreign key check reads it); this file has one.
        raw.execute("INSERT INTO g VALUES (1)", []).unwrap();
        if in_transaction {
            db.exec("BEGIN", &[]).unwrap();
        }
        db.clear_alarm().unwrap();
        db.set_meta("other", "x").unwrap();
        if in_transaction {
            db.exec("COMMIT", &[]).unwrap();
        }
        assert_eq!(db.alarm().unwrap(), None);
        let leaked = db.query("SELECT count(*) FROM leak", &[]).unwrap();
        assert_eq!(leaked.values, vec![vec![V::Integer(0)]], "{in_transaction}");
        db.exec("DELETE FROM g", &[]).unwrap_err();
        db.end_event().unwrap();
    }
    // The guest's own trigger and foreign keys still work.
    db.exec("CREATE TABLE p (id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.exec("CREATE TABLE ch (p REFERENCES p(id))", &[])
        .unwrap();
    db.exec("CREATE TABLE seen (x)", &[]).unwrap();
    db.exec(
        "CREATE TRIGGER mine AFTER INSERT ON p BEGIN INSERT INTO seen VALUES (new.id); END",
        &[],
    )
    .unwrap();
    db.exec("INSERT INTO p VALUES (7)", &[]).unwrap();
    let seen = db.query("SELECT x FROM seen", &[]).unwrap();
    assert_eq!(seen.values, vec![vec![V::Integer(7)]]);
    let err = db.exec("INSERT INTO ch VALUES (8)", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::Constraint, "{err:?}");
}

#[test]
fn reserved_names_are_refused_for_every_guest_object() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    for sql in [
        "CREATE VIEW _wasmkeep_v AS SELECT 1",
        "CREATE VIEW \"_WASMKEEP_META\" AS SELECT 1",
        "CREATE INDEX _wasmkeep_i ON t (x)",
        "CREATE TRIGGER _wasmkeep_tr AFTER INSERT ON t BEGIN SELECT 1; END",
        "ALTER TABLE t RENAME TO _wasmkeep_x",
        "ALTER TABLE t RENAME TO [_Wasmkeep_x]",
        "CREATE TABLE g (a REFERENCES \"_WASMKEEP_ALARM\")",
        "CREATE TABLE g (a, FOREIGN KEY (a) REFERENCES `_wasmkeep_meta` (key))",
        "ALTER TABLE t ADD COLUMN y REFERENCES _wasmkeep_alarm (id)",
        // SQLite reads a byte-order mark as white space.
        "CREATE TABLE g (a REFERENCES \u{FEFF}_wasmkeep_alarm(id) ON DELETE CASCADE)",
        "ALTER TABLE t RENAME TO \u{FEFF}_wasmkeep_x",
        // Fails closed: any non-ASCII byte before the prefix.
        "CREATE TABLE é_wasmkeep_x (a)",
        // The name without its last underscore: a module's own tables
        // would come under the prefix.
        "CREATE TABLE _wasmkeep (x)",
        "CREATE TABLE IF NOT EXISTS main.\"_WasmKeep\" (x)",
        "CREATE TABLE _wasmkeep AS SELECT 1",
        "CREATE VIEW _wasmkeep AS SELECT 1",
        "CREATE INDEX _wasmkeep ON t (x)",
        "CREATE TRIGGER _wasmkeep AFTER INSERT ON t BEGIN SELECT 1; END",
        "CREATE VIRTUAL TABLE _wasmkeep USING fts5(a)",
        "CREATE VIRTUAL TABLE [_WasmKeep] USING rtree(id, a, b)",
        "ALTER TABLE t RENAME TO _wasmkeep",
        "ALTER TABLE t RENAME TO [_WasmKeep]",
    ] {
        let err = db.exec(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    let schema = db
        .query(
            "SELECT count(*) FROM sqlite_master \
             WHERE name <> 't' AND substr(name, 1, 7) <> 'sqlite_'",
            &[],
        )
        .unwrap();
    assert_eq!(
        schema.values,
        vec![vec![V::Integer(2)]],
        "only the host tables"
    );
    // A name that merely contains the prefix is the guest's own.
    db.exec("CREATE TABLE app_wasmkeep_state (x)", &[]).unwrap();
    db.exec("CREATE INDEX my_wasmkeep_i ON t (x)", &[]).unwrap();
    // And so is text that holds the word.
    db.exec(
        "ALTER TABLE t ADD COLUMN url DEFAULT '/_wasmkeep/files'",
        &[],
    )
    .unwrap();
    db.exec("CREATE TABLE u (url DEFAULT '/_wasmkeep/files')", &[])
        .unwrap();
}

/// A virtual table cannot take the name that would put its module's own
/// tables under the reserved prefix, for each module a guest may use.
#[test]
fn a_virtual_table_cannot_put_its_tables_under_the_reserved_prefix() {
    for module in [
        "fts5(a)",
        "fts4(a)",
        "fts3(a)",
        "rtree(id, a, b)",
        "rtree_i32(id, a, b)",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = storage(&dir).open("c", "a").unwrap();
        db.exec(&format!("CREATE VIRTUAL TABLE f USING {module}"), &[])
            .unwrap();
        for sql in [
            "ALTER TABLE f RENAME TO _wasmkeep".to_owned(),
            "ALTER TABLE f RENAME TO [_WasmKeep]".to_owned(),
            format!("CREATE VIRTUAL TABLE _wasmkeep USING {module}"),
        ] {
            let err = db.exec(&sql, &[]).unwrap_err();
            assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
        }
        let names = db
            .query(
                "SELECT name FROM sqlite_master \
                 WHERE lower(substr(name, 1, 9)) = '_wasmkeep' ORDER BY name",
                &[],
            )
            .unwrap();
        assert_eq!(
            names.values,
            [["_wasmkeep_alarm"], ["_wasmkeep_meta"]]
                .map(|row| row.map(|n| V::Text(n.into())).to_vec()),
            "{module}"
        );
        // The table itself is as it was, and another name is fine.
        db.exec("ALTER TABLE f RENAME TO g", &[]).unwrap();
        db.query("SELECT count(*) FROM g", &[]).unwrap();
    }
}

#[test]
fn guest_connections_have_sqlite_limits() {
    let dir = tempfile::tempdir().unwrap();
    // Compiling the largest statement below stops at the event's SQL CPU too,
    // and can take 2 s of it on a slow machine without optimisations.
    let mut config = StorageConfig::new(dir.path());
    config.max_sql_cpu_per_event = std::time::Duration::from_secs(60);
    let mut db = rooted(config).open("c", "a").unwrap();
    let columns = |n: usize| (0..n).map(|i| format!("{i}")).collect::<Vec<_>>().join(",");
    db.query(&format!("SELECT {}", columns(2000)), &[]).unwrap();
    db.query(&format!("SELECT {}", columns(2001)), &[])
        .unwrap_err();
    let args = |n: usize| (0..n).map(|_| "1").collect::<Vec<_>>().join(",");
    db.query(&format!("SELECT max({})", args(1000)), &[])
        .unwrap();
    db.query(&format!("SELECT max({})", args(1001)), &[])
        .unwrap_err();
    let union = |n: usize| {
        (0..n)
            .map(|_| "SELECT 1")
            .collect::<Vec<_>>()
            .join(" UNION ALL ")
    };
    db.query(&union(500), &[]).unwrap();
    db.query(&union(501), &[]).unwrap_err();
    let depth = |n: usize| format!("SELECT {}", vec!["1"; n].join(" + "));
    db.query(&depth(900), &[]).unwrap();
    db.query(&depth(1100), &[]).unwrap_err();
    let pattern = |n: usize| V::Text("a".repeat(n));
    db.query("SELECT 'a' LIKE ?1", &[pattern(50_000)]).unwrap();
    let err = db
        .query("SELECT 'a' LIKE ?1", &[pattern(50_001)])
        .unwrap_err();
    assert!(err.message.contains("too complex"), "{err:?}");
    // A statement compiled to more instructions than the cap.
    db.exec("CREATE TABLE v (a, b, c)", &[]).unwrap();
    let values = |n: usize| {
        format!(
            "INSERT INTO v VALUES {}",
            vec!["(random(), random(), random())"; n].join(",")
        )
    };
    db.exec(&values(1000), &[]).unwrap();
    let err = db.exec(&values(600_000), &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.contains("too large"), "{err:?}");
    drop(db);
    // SQLite applies the column, argument, depth and compound limits while
    // loading the schema: a database whose schema uses what SQLite itself
    // allows still opens.
    let raw = rusqlite::Connection::open(dir.path().join("actors/t/c/a.db")).unwrap();
    raw.execute_batch(&format!(
        "CREATE TABLE wide ({});
         CREATE TABLE ch (x CHECK (max({}) > 0));
         CREATE VIEW many AS {};
         CREATE TRIGGER many_tr AFTER INSERT ON ch BEGIN SELECT * FROM ({}); END;",
        (0..2000)
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(","),
        args(1000),
        union(500),
        union(500),
    ))
    .unwrap();
    drop(raw);
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.query("SELECT count(*) FROM wide", &[]).unwrap();
    let rows = db.query("SELECT count(*) FROM many", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(500)]]);
    db.exec("INSERT INTO ch VALUES (1)", &[]).unwrap();
}

/// `instr`, `replace` and the two-argument `trim`, `ltrim` and `rtrim` are
/// the host's, so they stop at the event's budgets; they answer exactly as
/// SQLite's own (compared with a plain connection), also for blobs, numbers,
/// NULLs, empty arguments and invalid UTF-8.
#[test]
fn string_functions_answer_as_sqlites_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    let plain = rusqlite::Connection::open_in_memory().unwrap();
    let values = [
        V::Null,
        V::Integer(0),
        V::Integer(-120),
        V::Integer(12_012),
        V::Real(1.5),
        V::Real(100.0),
        V::Real(-2.5e-7),
        V::Real(1e20),
        V::Text(String::new()),
        V::Text("a".into()),
        V::Text("ab".into()),
        V::Text("banana".into()),
        V::Text("ana".into()),
        V::Text("héllo wörld".into()),
        V::Text("ö".into()),
        V::Text("  xx  ".into()),
        V::Text(" x".into()),
        V::Text("12".into()),
        V::Text(".5".into()),
        V::Blob(Vec::new()),
        V::Blob(vec![0]),
        V::Blob(vec![b'a', 0, b'n', b'a']),
        V::Blob(vec![0, b'a']),
        V::Blob(b"banana".to_vec()),
        V::Blob(vec![0xc3]),
        V::Blob(vec![0xa9, b'a', 0xc3, 0xa9, 0x80, 0x80, b'a']),
        V::Blob(vec![0xc3, 0xa9, 0x80]),
        V::Blob(vec![0x80, 0xc3]),
    ];
    // Invalid UTF-8 as text, too: CAST(blob AS TEXT) keeps the bytes. The
    // answer is compared as its type and bytes (hex).
    let plain_eval = |sql: &str, args: &[&V]| -> Option<(String, String)> {
        let params: Vec<rusqlite::types::Value> = args
            .iter()
            .map(|v| rusqlite::types::Value::from(*v))
            .collect();
        plain
            .query_row(sql, rusqlite::params_from_iter(params), |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .ok()
    };
    let short = |v: &V| match v {
        V::Text(t) => t.len() <= 2,
        V::Blob(b) => b.len() <= 2,
        _ => true,
    };
    let mut checked = 0;
    for (name, arity) in [
        ("instr", 2),
        ("replace", 3),
        ("trim", 2),
        ("ltrim", 2),
        ("rtrim", 2),
        ("unhex", 2),
    ] {
        let mut combos: Vec<Vec<&V>> = vec![vec![]];
        for i in 0..arity {
            let mut next = Vec::new();
            for c in &combos {
                // A shorter list for replace's third argument.
                for v in values.iter().filter(|v| i < 2 || short(v)) {
                    let mut c = c.clone();
                    c.push(v);
                    next.push(c);
                }
            }
            combos = next;
        }
        for args in combos {
            for cast in [false, true] {
                let operands: Vec<String> = (1..=arity)
                    .map(|i| match args[i - 1] {
                        V::Blob(_) if cast => format!("CAST(?{i} AS TEXT)"),
                        _ => format!("?{i}"),
                    })
                    .collect();
                let call = format!("{name}({})", operands.join(", "));
                let sql = format!("SELECT typeof({call}), hex({call})");
                let expected = plain_eval(&sql, &args);
                let params: Vec<V> = args.iter().map(|v| (*v).clone()).collect();
                let got = db.query(&sql, &params).ok().map(|r| {
                    match (&r.values[0][0], &r.values[0][1]) {
                        (V::Text(t), V::Text(h)) => (t.clone(), h.clone()),
                        other => panic!("{other:?}"),
                    }
                });
                assert_eq!(got, expected, "{sql} with {args:?}");
                checked += 1;
            }
        }
        db.end_event().unwrap();
    }
    assert!(checked > 1000, "{checked}");
}

/// `unhex` with a set of characters to skip, on random text and sets, short
/// and long, against SQLite's own.
#[test]
fn unhex_answers_as_sqlites_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    let plain = rusqlite::Connection::open_in_memory().unwrap();
    // xorshift: the same inputs at each run.
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        usize::try_from(seed >> 33).unwrap() % n
    };
    // Pairs of digits, skipped characters of one to four bytes, others past
    // the last of Unicode or malformed, a NUL and a lone digit.
    let pieces: [&[u8]; 18] = [
        b"00",
        b"aB",
        b"Ff",
        b"9c",
        b"7E",
        b" ",
        b"-",
        b":",
        "é".as_bytes(),
        "→".as_bytes(),
        "😀".as_bytes(),
        b"\xf7\xbf\xbf\xbf",
        b"\xfb\xbf\xbf\xbf\xbf",
        b"\xc3",
        b"\xa9",
        b"\xed\xa0\x80",
        b"\0",
        b"a",
    ];
    let mut some = 0;
    for round in 0..40_000 {
        // The rarer pieces less often, so that some inputs decode.
        let kinds = [6, 8, 12, 17, 18][random(5)];
        let mut text = Vec::new();
        for _ in 0..random(12) {
            text.extend_from_slice(pieces[random(kinds)]);
        }
        let mut skip = Vec::new();
        for _ in 0..random(8) {
            skip.extend_from_slice(pieces[5 + random(13)]);
        }
        if round % 4 == 0 {
            // A long set is read another way.
            skip.extend(std::iter::repeat_n(b'_', 200));
            skip.extend_from_slice(pieces[5 + random(13)]);
        }
        let sql = "SELECT quote(unhex(CAST(?1 AS TEXT), CAST(?2 AS TEXT)))";
        let expected: String = plain.query_row(sql, (&text, &skip), |r| r.get(0)).unwrap();
        let got = db
            .query(sql, &[V::Blob(text.clone()), V::Blob(skip.clone())])
            .unwrap();
        assert_eq!(
            got.values[0][0],
            V::Text(expected.clone()),
            "{text:x?} {skip:x?}"
        );
        some += usize::from(expected != "NULL");
        if round % 1000 == 0 {
            db.end_event().unwrap();
        }
    }
    assert!((5_000..35_000).contains(&some), "{some} decoded");
}

/// The same functions on inputs that take SQLite's own versions minutes:
/// stopped at the event's SQL CPU budget.
#[test]
fn slow_string_functions_stop_at_the_sql_cpu_budget() {
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_sql_cpu_per_event: std::time::Duration::from_millis(100),
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    for sql in [
        "SELECT instr(printf('%.*c', 4000000, 'a'), printf('%.*c', 2000000, 'a') || 'b')",
        "SELECT length(replace(printf('%.*c', 4000000, 'a'), printf('%.*c', 2000000, 'a') || 'b', 'x'))",
        "SELECT length(trim(printf('%.*c', 1000000, 'a'), replace(printf('%.*c', 500000, 'b'), 'b', 'é') || 'a'))",
        "SELECT length(ltrim(printf('%.*c', 1000000, 'a'), replace(printf('%.*c', 500000, 'b'), 'b', 'é') || 'a'))",
        "SELECT length(rtrim(printf('%.*c', 1000000, 'a'), replace(printf('%.*c', 500000, 'b'), 'b', 'é') || 'a'))",
        // Characters past the last of Unicode are looked for one by one.
        "SELECT length(unhex(CAST(replace(hex(zeroblob(200000)), '00', x'f7bfbfbfbf') AS TEXT), CAST(replace(hex(zeroblob(200000)), '00', x'f7bfbfbebf') AS TEXT) || CAST(x'f7bfbfbfbf' AS TEXT)))",
    ] {
        let started = std::time::Instant::now();
        let err = db.query(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{sql}: {err:?}");
        assert!(err.message.contains("CPU"), "{sql}: {err:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{sql}: stopped after {:?}",
            started.elapsed()
        );
        db.end_event().unwrap();
    }
}

/// A statement of few steps, each slow (a function over a large value, once
/// a row), stops at the event's SQL CPU budget: it takes far fewer steps
/// than an ordinary statement of the same length.
#[test]
fn a_statement_of_few_slow_steps_stops_at_the_sql_cpu_budget() {
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_sql_cpu_per_event: std::time::Duration::from_millis(100),
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.exec("CREATE TABLE t (v)", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (printf('%.*c', 16000000, 'a'))", &[])
        .unwrap();
    db.end_event().unwrap();
    let started = std::time::Instant::now();
    let err = db
        .query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 500) \
             SELECT sum(length(upper(v || x))) FROM c, t",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "stopped after {:?}",
        started.elapsed()
    );
}

/// What SQLite as published does not interrupt: a row of many expressions,
/// a sort, and three calls whose time grows with the square of their input.
/// Each takes from several seconds to minutes there. Fails if the changes
/// of `vendor/libsqlite3-sys/stops.rs` are not in the build.
#[test]
fn a_row_a_sort_and_a_slow_call_stop_at_the_sql_cpu_budget() {
    if as_published() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let open = |cpu| {
        rooted(StorageConfig {
            max_sql_cpu_per_event: cpu,
            ..StorageConfig::new(dir.path())
        })
        .open("c", "a")
        .unwrap()
    };
    // What the statements work on takes a slow machine longer than they may.
    let mut db = open(std::time::Duration::from_secs(60));
    let object = |key: &str| {
        let pairs = (0..60_000).map(|i| format!("\"{key}{i}\":1"));
        V::Text(format!("{{{}}}", pairs.collect::<Vec<_>>().join(",")))
    };
    for (sql, params) in [
        ("CREATE TABLE big (v)", vec![]),
        (
            "INSERT INTO big VALUES (printf('%.*c', 16000000, 'a'))",
            vec![],
        ),
        ("CREATE TABLE long (v)", vec![]),
        (
            "INSERT INTO long WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 \
             FROM c WHERE x < 40000) SELECT printf('%.*c', 10000, 'a') || x FROM c",
            vec![],
        ),
        ("CREATE VIRTUAL TABLE f USING fts5(a)", vec![]),
        (
            "INSERT INTO f VALUES (?1)",
            vec![V::Text("a b ".repeat(250_000))],
        ),
        ("CREATE TABLE j (a, b)", vec![]),
        (
            "INSERT INTO j VALUES (?1, ?2)",
            vec![object("k"), object("m")],
        ),
    ] {
        db.exec(sql, &params).unwrap();
        db.end_event().unwrap();
    }
    // Fifteen views, each the one below twice: long to prepare.
    db.exec("CREATE VIEW v0 AS SELECT a FROM j", &[]).unwrap();
    for i in 1..=15 {
        let below = i - 1;
        let view = format!("CREATE VIEW v{i} AS SELECT x.a FROM v{below} x, v{below} y");
        db.exec(&view, &[]).unwrap();
        db.end_event().unwrap();
    }
    drop(db);
    let mut db = open(std::time::Duration::from_millis(500));
    let arguments = format!(
        "SELECT length(max(v COLLATE NOCASE, {})) FROM big",
        vec!["v"; 998].join(", ")
    );
    let row = format!(
        "SELECT {} FROM big",
        vec!["length(lower(upper(v)))"; 2000].join(", ")
    );
    for sql in [
        row.as_str(),
        "SELECT count(*) FROM (SELECT row_number() OVER (ORDER BY v COLLATE NOCASE) FROM long)",
        "SELECT length(highlight(f, 0, '<', '>')) FROM f('a')",
        "SELECT length(snippet(f, 0, '<', '>', '', 60)) FROM f('a b')",
        "SELECT length(json_patch(a, b)) FROM j",
        arguments.as_str(),
        "SELECT * FROM v15",
    ] {
        let started = std::time::Instant::now();
        let err = db.query(sql, &[]).unwrap_err();
        let took = started.elapsed();
        // The sort takes about 3 s by itself, the others more.
        let limit = std::time::Duration::from_secs(if sql.contains("OVER") { 2 } else { 5 });
        let sql = &sql[..sql.len().min(80)];
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{sql}: {err:?}");
        assert!(err.message.contains("CPU"), "{sql}: {err:?}");
        assert!(took < limit, "{sql}: stopped after {took:?}");
        db.end_event().unwrap();
    }
}

/// A guest does not read the virtual tables that describe the database
/// file: they list the host's tables with their sizes.
#[test]
fn the_tables_that_describe_the_file_are_not_the_guests() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = rooted(StorageConfig::new(dir.path()))
        .open("c", "a")
        .unwrap();
    for sql in [
        "SELECT * FROM dbstat",
        "SELECT count(*) FROM main.DbStat",
        "SELECT s.name FROM \"dbstat\" AS s",
        "SELECT sum(pgsize) FROM dbstat WHERE aggregate = 1",
        "CREATE TABLE dbstat (x)",
    ] {
        let err = db.query(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    // Not built in today: refused either way.
    db.query("SELECT * FROM sqlite_dbpage", &[]).unwrap_err();
    // Nor through a view.
    db.exec("CREATE VIEW sizes AS SELECT * FROM dbstat", &[])
        .unwrap();
    db.query("SELECT * FROM sizes", &[]).unwrap_err();
    // A name of the guest's that only contains it is the guest's.
    db.exec("CREATE TABLE dbstats (dbstat)", &[]).unwrap();
    db.query("SELECT dbstat FROM dbstats", &[]).unwrap();
}

/// `trim` with a set as large as a value holds no list of the set's
/// characters beside it: the process grows by no more than its arguments.
#[cfg(target_os = "linux")]
#[test]
fn trim_with_a_large_set_takes_no_memory_of_its_own() {
    fn peak_kib() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|l| l.starts_with("VmHWM:")).unwrap();
        line.split_whitespace().nth(1).unwrap().parse().unwrap()
    }
    let dir = tempfile::tempdir().unwrap();
    let mut db = rooted(StorageConfig::new(dir.path()))
        .open("c", "a")
        .unwrap();
    // The last character is of two bytes, or of one: the same arguments
    // but for the way the set is read.
    let trim = |db: &mut wasmkeep_storage::ActorDb, last: &str| {
        let set = format!("{}{last}", "b".repeat(4 << 20));
        let sql = "SELECT trim(?1, ?2)";
        let rows = db.query(sql, &[V::Text("ab".into()), V::Text(set)]);
        assert_eq!(rows.unwrap().values, vec![vec![V::Text("a".into())]]);
    };
    trim(&mut db, "c");
    let before = peak_kib();
    trim(&mut db, "\u{e9}");
    let grown = peak_kib() - before;
    // A list of 8 bytes a character would be 32 MiB or more. A larger set
    // would run into the event's CPU limit in a debug build.
    assert!(grown < 16 << 10, "grew by {grown} KiB");
}

/// A transaction: how it is opened, its writes and the statement after them.
struct Ending {
    name: &'static str,
    open: &'static str,
    writes: Vec<String>,
    last: &'static str,
}

/// Every way to end a transaction, over tables of each kind. `n` writes to
/// each: full-text ones are written out by the last statement.
fn endings(n: i64) -> Vec<Ending> {
    let mut out = Vec::new();
    for (open, last) in [
        ("BEGIN", "COMMIT"),
        ("SAVEPOINT outer", "RELEASE outer"),
        ("SAVEPOINT outer", "COMMIT"),
        // Not the end of it: writes the full-text tables out all the same.
        ("BEGIN; SAVEPOINT s", "RELEASE s"),
        ("BEGIN", "SAVEPOINT s"),
        ("BEGIN; SAVEPOINT s", "ROLLBACK TO s"),
    ] {
        for (name, table) in [
            ("fts5", "INSERT INTO f5 VALUES"),
            ("fts4", "INSERT INTO f4 VALUES"),
            ("fts3", "INSERT INTO f3 VALUES"),
            ("rtree", "INSERT INTO r (x0, x1) VALUES"),
            ("plain", "INSERT INTO p (b) VALUES"),
        ] {
            let values = if name == "rtree" {
                "(random(), 9e18)"
            } else {
                "(hex(randomblob(500)))"
            };
            out.push(Ending {
                name,
                open,
                writes: (0..n).map(|_| format!("{table} {values}")).collect(),
                last,
            });
        }
    }
    out
}

/// A database of at most `max_db_bytes` with tables of each kind.
fn with_every_kind(dir: &tempfile::TempDir, max_db_bytes: u64) -> wasmkeep_storage::ActorDb {
    let mut db = rooted(StorageConfig {
        max_db_bytes,
        ..StorageConfig::new(dir.path())
    })
    .open("c", "a")
    .unwrap();
    for sql in [
        "CREATE TABLE t (a INTEGER PRIMARY KEY)",
        "CREATE TABLE p (a INTEGER PRIMARY KEY, b)",
        "CREATE VIRTUAL TABLE f5 USING fts5(w, content='')",
        "CREATE VIRTUAL TABLE f4 USING fts4(w)",
        "CREATE VIRTUAL TABLE f3 USING fts3(w)",
        "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1)",
    ] {
        db.exec(sql, &[]).unwrap();
    }
    db.end_event().unwrap();
    db
}

/// After `answer` to the guest's last statement, in a transaction that wrote
/// 1 to `t`: a later write commits with that row, or not at all; and once
/// the transaction is lost, nothing more runs in the event.
fn all_or_nothing(
    db: &mut wasmkeep_storage::ActorDb,
    at: &str,
    answer: &Result<u64, wasmkeep_storage::SqlError>,
) {
    let mut lost = answer.is_err() && !db.in_transaction();
    let next = db.exec("INSERT INTO t VALUES (2)", &[]);
    if db.in_transaction() {
        lost = db.exec("COMMIT", &[]).is_err();
    }
    if lost {
        db.exec("INSERT INTO t VALUES (3)", &[]).unwrap_err();
        // The guest's own ROLLBACK, from its error handler, is fine.
        db.exec("ROLLBACK", &[]).unwrap();
    }
    db.end_event().unwrap();
    let rows = db.query("SELECT a FROM t", &[]).unwrap().values;
    let mut expected = Vec::new();
    if !lost {
        expected.push(vec![V::Integer(1)]);
        if next.is_ok() {
            expected.push(vec![V::Integer(2)]);
        }
    }
    assert_eq!(rows, expected, "{at}: {answer:?}, then {next:?}");
}

/// SQLite rolls back all that is open when it cannot write a transaction
/// out: at whatever statement it finds the database full, and however the
/// transaction was opened, no part of it commits.
#[test]
fn a_transaction_lost_to_a_full_database_is_over() {
    let mut lost = std::collections::BTreeSet::new();
    for n in [1, 10, 60, 100, 200, 400] {
        for e in endings(n) {
            let at = format!("{}, {}, {} times {}", e.open, e.last, e.name, n);
            let dir = tempfile::tempdir().unwrap();
            let mut db = with_every_kind(&dir, 256 << 10);
            let mut open = e.open.split("; ");
            db.exec(open.next().unwrap(), &[]).unwrap();
            db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
            for sql in open {
                db.exec(sql, &[]).unwrap();
            }
            let mut answer = Ok(0);
            for sql in e.writes.iter().map(String::as_str).chain([e.last]) {
                answer = db.exec(sql, &[]);
                if answer.is_err() {
                    let at_last = if sql == e.last { sql } else { "a write" };
                    if !db.in_transaction() {
                        lost.insert((at_last.to_owned(), e.name));
                    }
                    break;
                }
            }
            if e.last == "ROLLBACK TO s" && answer.is_ok() {
                db.exec("RELEASE s", &[]).unwrap();
            }
            all_or_nothing(&mut db, &at, &answer);
        }
    }
    for seen in ["COMMIT", "RELEASE outer", "SAVEPOINT s"] {
        assert!(
            lost.iter().any(|(last, _)| last == seen),
            "none lost at {seen}: {lost:?}"
        );
    }
}

/// A `ROLLBACK` that did not run (a parameter too many) leaves the
/// transaction open, and does not hide that a durable `COMMIT` then lost it.
#[test]
fn a_rollback_that_did_not_run_hides_no_loss() {
    for how in ["exec", "exec-durable", "exec-commit"] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = with_every_kind(&dir, 256 << 10);
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        // Kept in memory until the commit, which finds the database full.
        db.exec(
            "INSERT INTO f5 (rowid, w) WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL \
             SELECT x + 1 FROM c WHERE x < 5000) SELECT x, hex(randomblob(30)) FROM c",
            &[],
        )
        .unwrap();
        db.exec("ROLLBACK", &[V::Integer(1)]).unwrap_err();
        assert!(db.in_transaction(), "{how}");
        let err = match how {
            "exec" => db.exec("COMMIT", &[]),
            "exec-durable" => db.exec_durable("COMMIT", &[]),
            _ => db.exec_commit("COMMIT", &[]),
        }
        .unwrap_err();
        assert!(err.message.contains("full"), "{how}: {err:?}");
        db.exec("INSERT INTO t VALUES (2)", &[]).unwrap_err();
        db.end_event().unwrap();
        let rows = db.query("SELECT a FROM t", &[]).unwrap();
        assert!(rows.values.is_empty(), "{how}: {rows:?}");
    }
}

/// The same when the statement is stopped at its deadline while SQLite
/// writes the full-text tables out, wherever that falls.
#[test]
fn a_transaction_lost_to_a_stop_is_over() {
    let millis = std::time::Duration::from_millis;
    let mut lost = std::collections::BTreeSet::new();
    for n in (1..130).step_by(9) {
        for e in endings(n) {
            if e.name == "plain" {
                continue;
            }
            let at = format!("{}, {}, {} times {}", e.open, e.last, e.name, n);
            let dir = tempfile::tempdir().unwrap();
            drop(with_every_kind(&dir, 1 << 30));
            let mut db = rooted(StorageConfig {
                max_statement_time: millis(5),
                ..StorageConfig::new(dir.path())
            })
            .open("c", "a")
            .unwrap();
            let mut open = e.open.split("; ");
            db.exec(open.next().unwrap(), &[]).unwrap();
            db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
            for sql in open {
                db.exec(sql, &[]).unwrap();
            }
            let mut answer = Ok(0);
            for sql in e.writes.iter().map(String::as_str).chain([e.last]) {
                if sql == e.last {
                    wasmkeep_storage::faults::delay_next("statement", millis(8));
                }
                answer = db.exec(sql, &[]);
                if answer.is_err() {
                    if sql == e.last && !db.in_transaction() {
                        lost.insert((e.last, e.name));
                    }
                    break;
                }
            }
            all_or_nothing(&mut db, &at, &answer);
        }
    }
    for seen in [("COMMIT", "fts5"), ("RELEASE outer", "fts5")] {
        assert!(lost.contains(&seen), "not lost at {seen:?}: {lost:?}");
    }
}

/// A foreign key that keeps a transaction from committing loses nothing:
/// it stays open, and the guest may mend it.
#[test]
fn a_deferred_foreign_key_leaves_the_transaction_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = with_every_kind(&dir, 1 << 30);
    db.exec(
        "CREATE TABLE c (p REFERENCES p (a) DEFERRABLE INITIALLY DEFERRED)",
        &[],
    )
    .unwrap();
    for (open, last) in [
        ("BEGIN", "COMMIT"),
        ("SAVEPOINT outer", "RELEASE outer"),
        ("SAVEPOINT outer", "COMMIT"),
    ] {
        db.exec("DELETE FROM c", &[]).unwrap();
        db.exec("DELETE FROM p", &[]).unwrap();
        db.exec(open, &[]).unwrap();
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        db.exec("INSERT INTO f5 VALUES ('x')", &[]).unwrap();
        db.exec("INSERT INTO c VALUES (7)", &[]).unwrap();
        let err = db.exec(last, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::Constraint, "{open}, {last}");
        assert!(db.in_transaction(), "{open}, {last}");
        db.exec("INSERT INTO p (a) VALUES (7)", &[]).unwrap();
        db.exec(last, &[]).unwrap();
        assert!(!db.in_transaction(), "{open}, {last}");
        db.end_event().unwrap();
        let there = db
            .query("SELECT a FROM t UNION ALL SELECT p FROM c", &[])
            .unwrap();
        assert_eq!(there.values.len(), 2, "{open}, {last}");
        db.exec("DELETE FROM t", &[]).unwrap();
    }
}

/// The full-text tables `ft0` to `ft7`, each of 40 segments: `optimize`
/// merges them, and commits.
fn with_segments(db: &mut wasmkeep_storage::ActorDb, module: &str) {
    for n in 0..8 {
        db.exec(
            &format!("CREATE VIRTUAL TABLE ft{n} USING {module}(w)"),
            &[],
        )
        .unwrap();
        for i in 0..40 {
            db.exec(
                &format!("INSERT INTO ft{n} VALUES ('word{i} other{i} more')"),
                &[],
            )
            .unwrap();
            db.end_event().unwrap();
        }
    }
}

/// `optimize`, a function of fts3 and fts4, commits inside a `SELECT` that
/// goes on: the statement's limits all apply after it.
#[test]
fn a_commit_inside_a_statement_leaves_its_limits() {
    let many: String = (0..8)
        .map(|n| format!("WHEN {n} THEN (SELECT optimize(ft{n}) FROM ft{n} LIMIT 1) "))
        .collect();
    let first = "SELECT 1, (SELECT optimize(ft0) FROM ft0 LIMIT 1)";
    // Once, then a long loop; in each row; and a commit in each of some.
    let reads = [
        format!("{first} UNION ALL SELECT x + 1, o FROM c"),
        format!("{first} UNION ALL SELECT x + 1, (SELECT optimize(ft0) FROM ft0 LIMIT 1) FROM c"),
        format!("SELECT 0, 0 UNION ALL SELECT x + 1, CASE x % 1000 {many} END FROM c"),
    ]
    .map(|c| format!("WITH RECURSIVE c(x, o) AS ({c} WHERE x < 30000000) SELECT count(o) FROM c"));
    let millis = std::time::Duration::from_millis;
    for module in ["fts3", "fts4"] {
        for sql in &reads {
            for limit in ["time", "CPU", "cut"] {
                let at = format!("{module}, {limit}: {sql}");
                let dir = tempfile::tempdir().unwrap();
                with_segments(&mut storage(&dir).open("c", "a").unwrap(), module);
                let mut config = StorageConfig::new(dir.path());
                config.max_sql_cpu_per_event = millis(60_000);
                match limit {
                    "time" => config.max_statement_time = millis(200),
                    "CPU" => config.max_sql_cpu_per_event = millis(200),
                    _ => {}
                }
                let mut db = rooted(config).open("c", "a").unwrap();
                let started = std::time::Instant::now();
                let cut = db.statement_cut();
                let err = std::thread::scope(|s| {
                    s.spawn(|| {
                        std::thread::sleep(millis(200));
                        if limit == "cut" {
                            drop(cut);
                        } else {
                            cut.finished();
                        }
                    });
                    db.query(sql, &[]).unwrap_err()
                });
                let says = match limit {
                    "time" => "statement ran longer",
                    "CPU" => "SQL used its",
                    _ => "event was ended",
                };
                // Stopped inside `optimize`, fts3 answers for it.
                let stopped = [says, "SQL logic error"];
                assert!(
                    stopped.iter().any(|says| err.message.contains(says)),
                    "{at}: {err:?}"
                );
                let took = started.elapsed();
                assert!(took < millis(1500), "{at}: {took:?}");
                // It did commit inside.
                let left = db.query("SELECT count(*) FROM ft0_segdir", &[]);
                if limit == "time" {
                    assert_eq!(left.unwrap().values, vec![vec![V::Integer(1)]], "{at}");
                }
            }
        }
    }
}

/// A read that writes (`optimize`) is held to the write-ahead log's cap for
/// what it adds; other reads run when the log is full.
#[test]
fn a_read_is_stopped_for_what_it_adds_to_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    // Filled before any capture, when the log has no cap. An event starts with
    // what the last one left there, and a cap as low as the one below would
    // refuse some of these inserts.
    let mut db = storage(&dir).open("c", "a").unwrap();
    for n in 0..8 {
        db.exec(&format!("CREATE VIRTUAL TABLE ft{n} USING fts4(w)"), &[])
            .unwrap();
        for i in 0..4 {
            // Words in no order, the same each time.
            db.exec(
                &format!(
                    "INSERT INTO ft{n} WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 \
                     FROM c WHERE x < 4000) \
                     SELECT printf('%010d%030d', x * 7919 % 1000003, x) || ' {i}' FROM c"
                ),
                &[],
            )
            .unwrap();
            db.end_event().unwrap();
        }
    }
    drop(db);
    let mut db = rooted(StorageConfig {
        max_wal_bytes: 1024 * 1024,
        ..StorageConfig::new(dir.path())
    })
    .open("c", "a")
    .unwrap();
    db.start_capture().unwrap();
    let mut wal = db.path().as_os_str().to_owned();
    wal.push("-wal");
    let len = || std::fs::metadata(&wal).map_or(0, |m| m.len());
    assert!(len() < 1 << 16, "the log starts with {} bytes", len());
    let sql: Vec<String> = (0..8)
        .map(|n| format!("(SELECT optimize(ft{n}) FROM ft{n} LIMIT 1)"))
        .collect();
    let err = db
        .query(&format!("SELECT {}", sql.join(", ")), &[])
        .unwrap_err();
    assert!(err.message.contains("write-ahead log"), "{err:?}");
    let full = len();
    assert!(full > 1 << 20 && full < 4 << 20, "the WAL grew to {full}");
    db.exec("INSERT INTO ft0 VALUES ('x')", &[]).unwrap_err();
    // Long enough for the log to be looked at many times.
    db.query(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 300000) \
         SELECT count(*) FROM c",
        &[],
    )
    .unwrap();
    assert_eq!(len(), full);
}

/// One statement that writes far more than the write-ahead log's cap is
/// stopped while it runs, not only refused once the log is already full.
#[test]
fn one_statement_cannot_write_far_past_the_wal_cap() {
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_wal_bytes: 1024 * 1024,
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.start_capture().unwrap();
    db.exec("CREATE TABLE t (b BLOB)", &[]).unwrap();
    db.take_changes().unwrap();
    let big = "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
               WHERE x < 5000) SELECT randomblob(10000) FROM c";
    let mut wal = db.path().as_os_str().to_owned();
    wal.push("-wal");
    for in_transaction in [false, true] {
        if in_transaction {
            db.exec("BEGIN", &[]).unwrap();
            db.exec("INSERT INTO t VALUES (x'02')", &[]).unwrap();
        }
        let err = db.exec(big, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
        assert!(err.message.contains("write-ahead log"), "{err:?}");
        let len = std::fs::metadata(&wal).unwrap().len();
        assert!(len < 16 << 20, "the WAL grew to {len} bytes");
        if in_transaction {
            // Stopping a write rolls the event's transaction back, as at a
            // deadline: nothing more runs in the event.
            assert!(!db.in_transaction());
            db.query("SELECT count(*) FROM t", &[]).unwrap_err();
        } else {
            db.query("SELECT count(*) FROM t", &[]).unwrap();
        }
        // The event's end leaves the actor usable.
        db.end_event().unwrap();
        db.take_changes().unwrap();
        db.exec("INSERT INTO t VALUES (x'01')", &[]).unwrap();
        db.take_changes().unwrap();
    }
    let rows = db.query("SELECT count(*) FROM t", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(2)]]);
}

/// A budget stop inside one of the host's string functions fails the
/// statement, not the guest's open transaction.
#[test]
fn a_stop_inside_a_string_function_keeps_the_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageConfig::new(dir.path());
    config.max_statement_time = std::time::Duration::from_millis(200);
    let mut db = rooted(config).open("c", "a").unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    db.exec("BEGIN", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let err = db
        .exec(
            "INSERT INTO t SELECT instr(printf('%.*c', 4000000, 'a'), \
             printf('%.*c', 2000000, 'a') || 'b')",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(db.in_transaction());
    db.exec("COMMIT", &[]).unwrap();
    let rows = db.query("SELECT count(*) FROM t", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(1)]]);
}

/// While another connection keeps reading the WAL, the capture does not
/// wait out the busy timeout at every event to try checkpointing again,
/// and once the WAL fills up, the error says why.
#[test]
fn a_reader_that_stays_blocks_checkpoints_without_stalling_every_event() {
    let dir = tempfile::tempdir().unwrap();
    let s = rooted(StorageConfig {
        max_wal_bytes: 1024 * 1024,
        ..StorageConfig::new(dir.path())
    });
    let mut db = s.open("c", "a").unwrap();
    db.start_capture().unwrap();
    db.exec("CREATE TABLE t (b BLOB)", &[]).unwrap();
    db.take_changes().unwrap();
    let reader = rusqlite::Connection::open(db.path()).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM t;")
        .unwrap();
    let blob = V::Blob(vec![7; 300 * 1024]);
    let mut slow = 0;
    let err = loop {
        match db.exec("INSERT INTO t VALUES (?1)", std::slice::from_ref(&blob)) {
            Ok(_) => {}
            Err(e) => break e,
        }
        let started = std::time::Instant::now();
        db.take_changes().unwrap();
        if started.elapsed() > std::time::Duration::from_secs(2) {
            slow += 1;
        }
        db.end_event().unwrap();
    };
    assert!(slow <= 1, "{slow} captures waited for the reader");
    assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{err:?}");
    assert!(err.message.contains("reading"), "{err:?}");
    // Once the reader leaves, the next capture checkpoints and writes work.
    reader.execute_batch("COMMIT").unwrap();
    drop(reader);
    db.end_event().unwrap();
    // The retry may be spaced out: try for a while.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        db.take_changes().unwrap();
        if db.exec("INSERT INTO t VALUES (x'01')", &[]).is_ok() {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "writes never resumed");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// A checkpoint that fails for another reason than a reader (an I/O error)
/// still returns the captured changes, and is counted.
#[cfg(feature = "fault-injection")]
#[test]
fn a_failed_checkpoint_is_counted_and_keeps_the_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.start_capture().unwrap();
    db.exec("CREATE TABLE t (b BLOB)", &[]).unwrap();
    db.exec("INSERT INTO t VALUES (zeroblob(5000000))", &[])
        .unwrap();
    wasmkeep_storage::faults::fail_next("checkpoint");
    assert!(db.take_changes().unwrap().is_some());
    assert_eq!(db.failed_checkpoints(), 1);
    db.exec("INSERT INTO t VALUES (x'01')", &[]).unwrap();
    assert!(db.take_changes().unwrap().is_some());
    assert_eq!(db.failed_checkpoints(), 1);
}

/// A capture that fails reading the WAL consumes nothing: the next call
/// returns the same commit, on the same checksum, with those made since.
#[cfg(feature = "fault-injection")]
#[test]
fn a_failed_capture_is_returned_again_by_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = storage(&dir).open("c", "a").unwrap();
    db.start_capture().unwrap();
    db.exec("CREATE TABLE t (x)", &[]).unwrap();
    db.take_changes().unwrap().unwrap();
    let before = db.captured_checksum().unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    wasmkeep_storage::faults::fail_next("capture");
    let err = db.take_changes().unwrap_err();
    assert!(err.is_transient(), "{err}");
    assert_eq!(db.captured_checksum(), Some(before), "nothing consumed");
    db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
    let changes = db.take_changes().unwrap().unwrap();
    assert_eq!(changes.pre_apply, before);
    assert_eq!(db.captured_checksum(), Some(changes.post_apply));
    // What it tracked is the database: a snapshot agrees.
    let all = db.snapshot().unwrap();
    assert_eq!(all.post_apply, changes.post_apply);
}

/// A capture's other errors stay errors that stop replication.
#[test]
fn only_a_read_failure_is_a_transient_capture_error() {
    use wasmkeep_storage::wal::CaptureError;
    let io = CaptureError::Io {
        path: "x".into(),
        source: std::io::Error::other("x"),
    };
    assert!(io.is_transient());
    for permanent in [
        CaptureError::Lost("x"),
        CaptureError::WalRestarted {
            captured_salt: 1,
            found_salt: 3,
        },
        CaptureError::BoundariesPending,
        CaptureError::Sql("x".into()),
        CaptureError::Torn {
            len: 1,
            page_size: 4096,
        },
    ] {
        assert!(!permanent.is_transient(), "{permanent}");
    }
}

/// A database created here records its format; one created before the
/// key existed has none, opens as format 1, and is not written to.
#[test]
fn a_new_database_records_its_format_and_an_old_one_is_format_1() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(&dir);
    let mut db = storage.open("c", "a").unwrap();
    assert_eq!(wasmkeep_storage::DB_FORMAT, 1);
    assert_eq!(
        db.meta(wasmkeep_storage::DB_FORMAT_KEY).unwrap().as_deref(),
        Some("1")
    );
    drop(db);

    // As 0.13 left a database: the host's tables, its address, no format.
    let target = storage.open("c", "b").unwrap().path().to_owned();
    ActorFiles::new(target.clone()).delete(false).unwrap();
    {
        let conn = rusqlite::Connection::open(&target).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE _wasmkeep_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE _wasmkeep_alarm (id INTEGER PRIMARY KEY CHECK (id = 1), at INTEGER NOT NULL);
             INSERT INTO _wasmkeep_meta VALUES ('address', 't/c/b');
             CREATE TABLE t (x);
             INSERT INTO t VALUES (7);
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();
    }
    let bytes = std::fs::read(&target).unwrap();
    let mut db = storage.open("c", "b").unwrap();
    assert_eq!(db.meta(wasmkeep_storage::DB_FORMAT_KEY).unwrap(), None);
    assert_eq!(
        db.query("SELECT x FROM t", &[]).unwrap().values,
        vec![vec![V::Integer(7)]]
    );
    drop(db);
    rusqlite::Connection::open(&target)
        .unwrap()
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), bytes, "never written to");
}

/// A database of a later format, or one whose format is not a number, is
/// refused at open, naming what it found: never read as format 1.
#[test]
fn a_later_actor_database_format_refuses_the_open() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(&dir);
    for (name, value) in [("a", "2"), ("b", "x"), ("c", "")] {
        let mut db = storage.open("c", name).unwrap();
        db.set_meta(wasmkeep_storage::DB_FORMAT_KEY, value).unwrap();
        drop(db);
        let Err(e) = storage.open("c", name) else {
            panic!("format {value:?} opened");
        };
        assert!(
            matches!(&e, wasmkeep_storage::StorageError::Format { found, .. } if found == value),
            "{e}"
        );
        assert!(e.to_string().contains("later release"), "{e}");
    }
    // Its own number opens.
    let mut db = storage.open("c", "d").unwrap();
    db.set_meta(wasmkeep_storage::DB_FORMAT_KEY, "1").unwrap();
    drop(db);
    storage.open("c", "d").unwrap();
}

/// A storage of tenant `t`, its databases at `<data_dir>/actors/t/` (where
/// the server's state root puts them; this crate does not know it).
fn rooted(config: StorageConfig) -> Storage {
    let state = StateDir {
        dir: "actors/t".into(),
        scratch: ".deleting".into(),
        tenant: "t".into(),
    };
    Storage::new(config, state)
}

/// Whether the build has SQLite as published, on purpose: a test of what the
/// changes do has nothing to test then, and says so. (ci.yml counts them.)
#[track_caller]
fn as_published() -> bool {
    let unchanged = option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1");
    if unchanged {
        let at = std::panic::Location::caller();
        println!("SKIPPED, SQLite as published: {}:{}", at.file(), at.line());
    }
    unchanged
}
