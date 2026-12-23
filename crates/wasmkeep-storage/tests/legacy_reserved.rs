//! Objects with the host's reserved `_wasmkeep_` prefix that a guest
//! could make before 0.8 (views, indexes, triggers, and tables renamed onto
//! the prefix), or that name a host table (a foreign key to one), remain
//! protected without changing their schema at open.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use wasmkeep_storage::{SqlErrorKind, SqlValue as V, StateDir, Storage, StorageConfig};

fn storage(dir: &tempfile::TempDir) -> Storage {
    let state = StateDir {
        dir: "actors/t".into(),
        scratch: ".deleting".into(),
        tenant: "t".into(),
    };
    Storage::new(StorageConfig::new(dir.path()), state)
}

/// A database a guest shaped before 0.8, written with a raw connection:
/// at open it is left as it is, nothing of it
/// dropped; the guest keeps its own tables and can change none of the
/// reserved objects; the host's tables work.
#[test]
fn reserved_objects_are_kept_and_closed_to_ddl() {
    let dir = tempfile::tempdir().unwrap();
    let store = storage(&dir);
    {
        let mut db = store.open("c", "a").unwrap();
        db.set_meta("k", "v").unwrap();
    }
    let path = dir.path().join("actors/t/c/a.db");
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "CREATE TABLE t (x);
         CREATE TABLE log (x);
         CREATE TABLE kept (x);
         INSERT INTO kept VALUES (1), (2), (3);
         ALTER TABLE kept RENAME TO _wasmkeep_kept;
         CREATE VIEW _wasmkeep_v AS SELECT x FROM t;
         CREATE INDEX _WASMKEEP_I ON t (x);
         CREATE TRIGGER _wasmkeep_tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.x); END;
         CREATE TABLE fk (k REFERENCES _wasmkeep_meta (key));",
    )
    .unwrap();
    let before = raw
        .query_row("SELECT count(*) FROM sqlite_schema", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();

    let mut db = store.open("c", "a").unwrap();
    // Closed to the guest's schema changes.
    for sql in [
        "DROP VIEW _wasmkeep_v",
        "DROP INDEX _WASMKEEP_I",
        "DROP TRIGGER _wasmkeep_tr",
        "DROP TABLE _wasmkeep_kept",
        "ALTER TABLE _wasmkeep_kept RENAME TO kept",
        "ALTER TABLE _wasmkeep_kept ADD COLUMN y",
        "REINDEX _WASMKEEP_I",
        "CREATE VIEW again AS SELECT * FROM _wasmkeep_kept",
    ] {
        let err = db.exec(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    // The renamed table's rows stay, but the guest cannot reach them, nor
    // read through the view (SQLite names the view to the authorizer).
    for sql in [
        "SELECT count(*) FROM _wasmkeep_kept",
        "SELECT x FROM _wasmkeep_v",
    ] {
        let err = db.query(sql, &[]).unwrap_err();
        assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
    }
    // Its own tables work, the old trigger with them.
    db.exec("INSERT INTO t VALUES (7)", &[]).unwrap();
    let rows = db.query("SELECT x FROM log", &[]).unwrap();
    assert_eq!(rows.values, vec![vec![V::Integer(7)]]);
    // And so do the host's.
    assert_eq!(db.meta("k").unwrap().as_deref(), Some("v"));
    db.set_alarm(1_000).unwrap();
    assert_eq!(db.alarm().unwrap(), Some(1_000));
    db.end_event().unwrap();
    drop(db);

    // Nothing was dropped or changed: the same schema, the same rows.
    let after = raw
        .query_row("SELECT count(*) FROM sqlite_schema", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(after, before);
    let kept: i64 = raw
        .query_row("SELECT sum(x) FROM _wasmkeep_kept", [], |r| r.get(0))
        .unwrap();
    assert_eq!(kept, 6);
}

/// A database that already has a table named `_wasmkeep`, virtual (with its
/// module's tables under the prefix) or not, opens as it is: the host's
/// tables work, the rows of an ordinary one stay the guest's to read, write
/// and take out, and the virtual one's tables stay closed.
#[test]
fn a_table_of_the_bare_name_is_kept() {
    for module in [
        None,
        Some("fts5(a)"),
        Some("fts4(a)"),
        Some("fts3(a)"),
        Some("rtree(a, b, c)"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = storage(&dir);
        store.open("c", "a").unwrap().set_meta("k", "v").unwrap();
        let raw = rusqlite::Connection::open(dir.path().join("actors/t/c/a.db")).unwrap();
        let make = match module {
            Some(module) => format!("CREATE VIRTUAL TABLE f USING {module}"),
            None => "CREATE TABLE f (a)".to_owned(),
        };
        raw.execute_batch(&format!(
            "{make}; INSERT INTO f (a) VALUES (7); ALTER TABLE f RENAME TO _wasmkeep;"
        ))
        .unwrap();
        let count = |raw: &rusqlite::Connection| -> i64 {
            raw.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))
                .unwrap()
        };
        let before = count(&raw);

        let mut db = store.open("c", "a").unwrap();
        assert_eq!(db.meta("k").unwrap().as_deref(), Some("v"), "{module:?}");
        db.set_alarm(1_000).unwrap();
        db.exec("CREATE TABLE mine (x)", &[]).unwrap();
        db.exec("INSERT INTO mine VALUES (1)", &[]).unwrap();
        assert_eq!(count(&raw), before + 1, "{module:?}");
        if module.is_none() {
            db.exec("INSERT INTO _wasmkeep VALUES (8)", &[]).unwrap();
            for sql in [
                "CREATE TABLE IF NOT EXISTS _wasmkeep (a)",
                "ALTER TABLE _wasmkeep RENAME TO other",
                "ALTER TABLE _wasmkeep RENAME COLUMN a TO b",
            ] {
                let err = db.exec(sql, &[]).unwrap_err();
                assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{sql}: {err:?}");
            }
            db.exec("CREATE TABLE moved AS SELECT * FROM _wasmkeep", &[])
                .unwrap();
            db.exec("DROP TABLE _wasmkeep", &[]).unwrap();
            let rows = db.query("SELECT sum(a) FROM moved", &[]).unwrap();
            assert_eq!(rows.values, vec![vec![V::Integer(15)]]);
        }
        db.end_event().unwrap();
        drop(db);
        drop(store.open("c", "a").unwrap());
    }
}

/// A guest table that carries a trigger with a reserved name cannot be
/// dropped (SQLite asks to drop the trigger); one that carries only an
/// index with a reserved name can (SQLite drops the index with it, without
/// asking). Either way the rows stay the guest's to read and write.
#[test]
fn a_guest_table_with_a_reserved_trigger_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let store = storage(&dir);
    drop(store.open("c", "a").unwrap());
    let raw = rusqlite::Connection::open(dir.path().join("actors/t/c/a.db")).unwrap();
    raw.execute_batch(
        "CREATE TABLE t (x);
         CREATE TABLE u (x);
         CREATE INDEX _wasmkeep_i ON t (x);
         CREATE TRIGGER _wasmkeep_tr AFTER INSERT ON u BEGIN SELECT 1; END;",
    )
    .unwrap();
    let mut db = store.open("c", "a").unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    db.exec("INSERT INTO u VALUES (1)", &[]).unwrap();
    db.exec("DELETE FROM u", &[]).unwrap();
    let err = db.exec("DROP TABLE u", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed, "{err:?}");
    db.exec("DROP TABLE t", &[]).unwrap();
    drop(db);
    let mut db = store.open("c", "a").unwrap();
    let err = db.exec("DROP TABLE u", &[]).unwrap_err();
    assert_eq!(err.kind, SqlErrorKind::NotAllowed);
    let count: i64 = raw
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = '_wasmkeep_tr'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}
