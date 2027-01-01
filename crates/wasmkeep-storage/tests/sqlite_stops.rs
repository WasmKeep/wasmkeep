//! The changes of `vendor/libsqlite3-sys/stops.rs`: a statement stopped at
//! any of the places where SQLite now looks leaves what an interrupt leaves.
//!
//! Each statement below runs once to count its looks (one before each
//! opcode here), then again and again, stopped at one look each time: the
//! first ones, the last ones and some between. `WASMKEEP_EVERY_STOP=1`
//! stops at every one (about 140,000 stops).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use rusqlite::{Connection, ErrorCode};

const SETUP: &str = "
    CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT UNIQUE, w INT CHECK (w > 0) DEFAULT 1);
    CREATE INDEX pw ON p (w, v);
    CREATE TABLE c (id INTEGER PRIMARY KEY, p REFERENCES p (id) ON DELETE CASCADE);
    CREATE TABLE log (x, y);
    CREATE TRIGGER tr AFTER UPDATE ON p BEGIN
        INSERT INTO log (x) VALUES (new.id);
        UPDATE c SET p = p WHERE p = new.id;
    END;
    CREATE VIEW two AS SELECT a.id FROM p a, p b WHERE a.id = b.id;
    CREATE VIRTUAL TABLE f USING fts5(a);
    CREATE VIRTUAL TABLE g USING fts4(a);
    CREATE VIRTUAL TABLE r USING rtree(id, x0, x1);
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40)
        INSERT INTO p (id, v) SELECT i, 'v' || (i * 7 % 41) FROM n;
    INSERT INTO c SELECT id, id FROM p;
    INSERT INTO f SELECT 'word' || (id % 5) || ' common ' || v FROM p;
    INSERT INTO g SELECT 'word' || (id % 5) || ' common ' || v FROM p;
    INSERT INTO r SELECT id, id, id + 1 FROM p;";

const STATEMENTS: &[&str] = &[
    // Writes, with indexes, a trigger, a cascade.
    "INSERT INTO p (v) VALUES ('new')",
    "INSERT INTO p (id, v) SELECT id + 100, v || 'x' FROM p ORDER BY v DESC",
    "INSERT INTO p (id, v) VALUES (1, 'v7') ON CONFLICT DO UPDATE SET v = excluded.v || 'u'",
    "INSERT INTO p (id, v) SELECT id + 100, v || 'x' FROM p RETURNING id, v",
    "REPLACE INTO p (id, v) SELECT id, 'r' || v FROM p",
    "UPDATE p SET v = v || 'z', w = w + 1 WHERE id % 2",
    "DELETE FROM p WHERE id < 20",
    "DELETE FROM c",
    // Virtual tables, which run statements of their own.
    "INSERT INTO f VALUES ('one more common word')",
    "UPDATE f SET a = a || ' again' WHERE rowid < 9",
    "INSERT INTO f(f) VALUES ('optimize')",
    "INSERT INTO f(f) VALUES ('rebuild')",
    "DELETE FROM f WHERE f MATCH 'word1'",
    "INSERT INTO g VALUES ('one more common word')",
    "INSERT INTO g(g) VALUES ('optimize')",
    "DELETE FROM g WHERE g MATCH 'word1'",
    "INSERT INTO r SELECT id + 100, id, id + 2 FROM p",
    "DELETE FROM r WHERE x0 > 10",
    // The schema.
    "CREATE TABLE made (a PRIMARY KEY, b)",
    "CREATE TABLE made AS SELECT * FROM p ORDER BY v",
    "CREATE INDEX made ON p (v DESC, w)",
    "CREATE VIRTUAL TABLE made USING fts5(a)",
    "DROP TABLE f",
    "DROP TABLE log",
    "DROP INDEX pw",
    "ALTER TABLE p RENAME TO q",
    "ALTER TABLE p ADD COLUMN extra DEFAULT 3",
    "ALTER TABLE p RENAME COLUMN w TO ww",
    "ALTER TABLE log DROP COLUMN y",
    "ANALYZE",
    "REINDEX",
    "PRAGMA user_version = 7",
    // Reads.
    "SELECT group_concat(v) FROM (SELECT v FROM p ORDER BY v)",
    "SELECT w, count(*), max(v) FROM p GROUP BY w",
    "SELECT * FROM f WHERE f MATCH 'common' ORDER BY rank",
    "SELECT snippet(f, 0, '', '', '', 3), highlight(f, 0, '', '') FROM f('common')",
    "SELECT row_number() OVER (PARTITION BY w ORDER BY v) FROM p",
    "SELECT count(*) FROM p",
    "SELECT value FROM json_each('[1,2,3,[4,5]]')",
    "SELECT json_patch('{\"a\":1,\"b\":{\"c\":2}}', '{\"b\":{\"d\":3},\"e\":4}')",
    "SELECT count(*) FROM two a, two b WHERE a.id = b.id",
];

/// Every object of the schema and every row.
fn dump(c: &Connection) -> String {
    let mut out = String::new();
    let objects: Vec<(String, Option<String>)> = c
        .prepare("SELECT name, sql FROM sqlite_schema ORDER BY name, sql")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    for (name, sql) in objects {
        out.push_str(&format!("{name} {sql:?}\n"));
        let table = |s: &str| s.starts_with("CREATE TABLE") || s.starts_with("CREATE VIRTUAL");
        if !sql.as_deref().is_some_and(table) {
            continue;
        }
        let mut rows = c.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
        let width = rows.column_count();
        let mut rows = rows.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for i in 0..width {
                out.push_str(&format!("{:?}|", row.get_ref(i).unwrap()));
            }
            out.push('\n');
        }
    }
    let version: i64 = c
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    out + &version.to_string()
}

struct Db {
    dir: tempfile::TempDir,
    c: Connection,
    /// Looks before the one that stops, or [`NEVER`] or [`STOPPED`].
    left: Arc<AtomicU64>,
    /// Only that look stops, and those after it do not.
    once: Arc<AtomicBool>,
    /// Whether one did.
    hit: Arc<AtomicBool>,
}

const NEVER: u64 = u64::MAX;
const STOPPED: u64 = u64::MAX - 1;

fn open() -> Db {
    open_with("memory")
}

/// With its temporary data there: in a file, a sort's records are in one block
/// of memory, and written out as they fill it.
fn open_with(temp_store: &str) -> Db {
    let dir = tempfile::tempdir().unwrap();
    let mut c = Connection::open(dir.path().join("x.db")).unwrap();
    c.execute_batch(
        "PRAGMA journal_mode = wal; PRAGMA foreign_keys = on; PRAGMA synchronous = off;
         PRAGMA recursive_triggers = on;",
    )
    .unwrap();
    c.pragma_update(None, "temp_store", temp_store).unwrap();
    c.execute_batch(SETUP).unwrap();
    let left = Arc::new(AtomicU64::new(NEVER));
    let l = Arc::clone(&left);
    let [once, hit] = [false, false].map(|no| Arc::new(AtomicBool::new(no)));
    let (only, was_hit) = (Arc::clone(&once), Arc::clone(&hit));
    c.progress_handler(
        1,
        Some(move || match l.load(Ordering::Relaxed) {
            NEVER => false,
            // This one stops, and every one after it.
            0 | STOPPED => {
                let once = only.load(Ordering::Relaxed);
                l.store(if once { NEVER } else { STOPPED }, Ordering::Relaxed);
                was_hit.store(true, Ordering::Relaxed);
                true
            }
            n => {
                l.store(n - 1, Ordering::Relaxed);
                false
            }
        }),
    )
    .unwrap();
    Db {
        dir,
        c,
        left,
        once,
        hit,
    }
}

/// Runs `sql` to its end or to look `at`: whether it was stopped.
fn run(db: &Db, sql: &str, at: u64) -> Result<bool, rusqlite::Error> {
    db.left.store(at, Ordering::Relaxed);
    let ran = (|| -> rusqlite::Result<()> {
        let mut statement = db.c.prepare(sql)?;
        let mut rows = statement.query([])?;
        while rows.next()?.is_some() {}
        Ok(())
    })();
    let stopped = db.left.swap(NEVER, Ordering::Relaxed) == STOPPED;
    match ran {
        Ok(()) => Ok(stopped),
        Err(e) if stopped && e.sqlite_error_code() == Some(ErrorCode::OperationInterrupted) => {
            Err(e)
        }
        Err(e) => panic!("{sql}: look {at}, stopped {stopped}: {e}"),
    }
}

#[test]
fn a_statement_stopped_anywhere_leaves_what_an_interrupt_leaves() {
    if as_published() {
        return;
    }
    let every = std::env::var_os("WASMKEEP_EVERY_STOP").is_some();
    let mut stops = 0;
    for &sql in STATEMENTS {
        let runs = [(false, "memory"), (true, "memory"), (true, "file")];
        for (in_transaction, temp_store) in runs {
            let mut db = open_with(temp_store);
            let before = dump(&db.c);
            // Its looks: a number no statement reaches, less what is left.
            // Fewer the second time: a full text table keeps the statements
            // it has prepared.
            let many = 1 << 40;
            let [first, looks] = [(); 2].map(|()| {
                db.c.execute_batch("SAVEPOINT s").unwrap();
                db.left.store(many, Ordering::Relaxed);
                db.c.prepare(sql)
                    .and_then(|mut s| {
                        let mut rows = s.query([])?;
                        while rows.next()?.is_some() {}
                        Ok(())
                    })
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
                let looks = many - db.left.swap(NEVER, Ordering::Relaxed);
                db.c.execute_batch("ROLLBACK TO s; RELEASE s").unwrap();
                assert_eq!(dump(&db.c), before, "{sql}: rolled back");
                looks
            });
            assert!(looks > 0, "{sql}: SQLite never looked");
            // One that has prepared none yet, so that this is stopped too.
            db = open_with(temp_store);

            let step = if every { 1 } else { (looks / 12).max(1) };
            // A cursor or a page kept from the time before saves a few looks.
            let ends = |at: u64| at < 4 || at + 12 >= looks;
            for at in (0..first).filter(|&at| at % step == 0 || ends(at)) {
                let what = format!(
                    "{sql}: look {at} of {looks}, transaction {in_transaction}, {temp_store}"
                );
                if in_transaction {
                    db.c.execute_batch("BEGIN; INSERT INTO log (x) VALUES ('mine')")
                        .unwrap();
                }
                // By itself it commits, which takes a look or so less.
                match run(&db, sql, at) {
                    Ok(false) => {
                        assert!(at + 12 >= looks, "{what}: not reached");
                        if !in_transaction {
                            break;
                        }
                    }
                    Ok(true) => panic!("{what}: a stop was not answered"),
                    Err(_) => stops += 1,
                }
                if !db.c.is_autocommit() {
                    assert!(in_transaction, "{what}: a transaction is left");
                    db.c.execute_batch("ROLLBACK").unwrap();
                }
                assert_eq!(dump(&db.c), before, "{what}: the content changed");
                let whole: String =
                    db.c.query_row("PRAGMA integrity_check", [], |r| r.get(0))
                        .unwrap();
                assert_eq!(whole, "ok", "{what}");
            }
            // Nothing of it holds the database: another connection writes.
            db.c.execute_batch("INSERT INTO f(f) VALUES ('integrity-check')")
                .unwrap();
            Connection::open(db.dir.path().join("x.db"))
                .unwrap()
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); BEGIN IMMEDIATE; ROLLBACK")
                .unwrap();
        }
    }
    assert!(stops > 1000, "{stops} stops");
    println!("{stops} stops");
}

/// A handler that says "stop" once, and "go on" after it: whatever in SQLite
/// drops that one error, the statement has done all of its work or none.
/// (The host's says it until the statement ends.)
#[test]
fn a_stop_that_is_said_once_leaves_all_or_nothing() {
    if as_published() {
        return;
    }
    let every = std::env::var_os("WASMKEEP_EVERY_STOP").is_some();
    let run = |db: &Db, sql: &str| -> rusqlite::Result<()> {
        let mut statement = db.c.prepare(sql)?;
        let mut rows = statement.query([])?;
        while rows.next()?.is_some() {}
        Ok(())
    };
    let mut wrong = Vec::new();
    let mut dropped = 0;
    for &sql in STATEMENTS {
        let mut db = open();
        let before = dump(&db.c);
        let many = 1 << 40;
        db.left.store(many, Ordering::Relaxed);
        run(&db, sql).unwrap();
        let looks = many - db.left.swap(NEVER, Ordering::Relaxed);
        let after = dump(&db.c);
        db = open();
        let step = if every { 1 } else { (looks / 25).max(1) };
        for at in (0..looks).filter(|&at| at % step == 0 || at < 4 || at + 12 >= looks) {
            db.once.store(true, Ordering::Relaxed);
            db.hit.store(false, Ordering::Relaxed);
            db.left.store(at, Ordering::Relaxed);
            let ran = run(&db, sql);
            db.left.store(NEVER, Ordering::Relaxed);
            let hit = db.hit.load(Ordering::Relaxed);
            let now = dump(&db.c);
            let whole: String =
                db.c.query_row("PRAGMA integrity_check", [], |r| r.get(0))
                    .unwrap();
            let want = if ran.is_ok() { &after } else { &before };
            if now != *want || whole != "ok" || !db.c.is_autocommit() {
                wrong.push(format!("{sql}: look {at} of {looks}: {ran:?}, {whole}"));
            }
            dropped += usize::from(hit && ran.is_ok());
            if now != before {
                db = open();
            }
        }
    }
    println!("{dropped} stops were dropped");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Told to stop as a query is expanded, SQLite answers that, and does not go
/// on to another error, which would be answered in its place.
#[test]
fn a_stop_as_a_query_is_expanded_is_the_answer() {
    if as_published() {
        return;
    }
    let mut c = Connection::open_in_memory().unwrap();
    let asked = Arc::new(AtomicU64::new(0));
    let (mut told, mut at) = (0, 0);
    loop {
        // One look later each time, until none is left.
        let n = Arc::clone(&asked);
        n.store(0, Ordering::Relaxed);
        c.progress_handler(1, Some(move || n.fetch_add(1, Ordering::Relaxed) >= at))
            .unwrap();
        let err = c.prepare("SELECT * FROM missing").unwrap_err();
        if asked.load(Ordering::Relaxed) <= at {
            assert!(err.to_string().contains("no such table"), "{err}");
            break;
        }
        assert_eq!(
            err.sqlite_error_code(),
            Some(ErrorCode::OperationInterrupted),
            "look {at}: {err}"
        );
        told += 1;
        at += 1;
    }
    assert!(told > 0);
}

/// The words of a statement are looked at as it is prepared, but not those of a
/// schema that is read, or read again by `ALTER TABLE`: what depends on the
/// table whose reading was stopped would be said to be malformed.
#[test]
fn a_stop_as_the_schema_is_read_is_no_damage() {
    if as_published() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("x.db");
    let many = (1..=60).map(|i| i.to_string()).collect::<Vec<_>>();
    let many = many.join(", ");
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TABLE made (a CHECK (a IN ({many})), b, c DEFAULT 1);
             CREATE INDEX mi ON made (b) WHERE b IN ({many});
             CREATE TRIGGER mt AFTER INSERT ON made BEGIN
                 SELECT 1 WHERE new.a IN ({many});
             END;
             CREATE VIEW mv AS SELECT b FROM made WHERE a IN ({many});"
        ))
        .unwrap();
    let mut stops = 0;
    for sql in [
        "ALTER TABLE made RENAME COLUMN b TO bb",
        "ALTER TABLE made RENAME TO other",
        "ALTER TABLE made ADD COLUMN d CHECK (d > 1)",
        "ALTER TABLE made DROP COLUMN c",
        "DROP TABLE made",
        "INSERT INTO made VALUES (7, 1, 2)",
        "SELECT * FROM mv",
    ] {
        for (period, once) in [
            (1, true),
            (10, true),
            (10, false),
            (100, true),
            (100, false),
        ] {
            let n = Arc::new(AtomicU64::new(0));
            // Each time the schema is read first.
            let stop_at = |at: u64| {
                let mut c = Connection::open(&path).unwrap();
                n.store(0, Ordering::Relaxed);
                let asked = Arc::clone(&n);
                let look = move || match asked.fetch_add(1, Ordering::Relaxed) {
                    n if once => n == at,
                    n => n >= at,
                };
                c.execute_batch("BEGIN").unwrap();
                c.progress_handler(period, Some(look)).unwrap();
                rows_of(&c, sql)
            };
            stop_at(u64::MAX).unwrap();
            let looks = n.load(Ordering::Relaxed);
            for at in (0..looks).step_by(usize::try_from(looks / 40).unwrap().max(1)) {
                let (_, err) = stop_at(at).unwrap_err();
                assert_eq!(
                    err.sqlite_error_code(),
                    Some(ErrorCode::OperationInterrupted),
                    "{sql}: look {at} of {looks}, each {period}, once {once}: {err}"
                );
                stops += 1;
            }
        }
    }
    assert!(stops > 300, "{stops} stops");
}

/// What the queries of [`places`] read.
fn places_db() -> Connection {
    let numbers = |n: u32| {
        format!("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n})")
    };
    let object = |key: &str| {
        let pairs = (0..500).map(|i| format!("\"{key}{i}\":1"));
        format!("{{{}}}", pairs.collect::<Vec<_>>().join(","))
    };
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(&format!(
        "CREATE TABLE t (a, b);
         {} INSERT INTO t SELECT x * 7919 % 10007, printf('%.*c', 500, 'b') FROM c;
         CREATE TABLE big (v);
         INSERT INTO big VALUES (printf('%.*c', 1000000, 'a'));
         CREATE VIRTUAL TABLE f USING fts5(a);
         INSERT INTO f VALUES (replace(printf('%.*c', 1000, '~'), '~', 'a b '));
         CREATE TABLE j (a, b);
         INSERT INTO j VALUES ('{}', '{}');
         CREATE VIEW v0 AS SELECT a FROM t;
         CREATE TABLE long (i, v);
         {} INSERT INTO long SELECT x, printf('%.*c', 100000, 'a') || (x * 7 % 41) FROM c;
         CREATE TABLE d (a, ab, o, ob, esc, dots, deep);
         {} INSERT INTO d (a, o) SELECT json_group_array(x), json_group_object('k' || x, x) FROM c;
         UPDATE d SET ab = jsonb(a), ob = jsonb(o),
             esc = replace(printf('%.*c', 200000, '~'), '~', char(1)),
             dots = printf('%.*c', 3000, '.'),
             deep = printf('%.*c', 500, '[') || '\"' || printf('%.*c', 65000, 'a')
                 || '\"' || replace(printf('%.*c', 500, ']'), ']', ',1]');",
        numbers(10_000),
        object("k"),
        object("m"),
        numbers(40),
        numbers(150_000),
    ))
    .unwrap();
    c.execute_batch(
        "CREATE VIRTUAL TABLE f5 USING fts5(a);
         INSERT INTO f5 VALUES (replace(printf('%.*c', 5000, '~'), '~', 'a b '));
         CREATE VIRTUAL TABLE f4 USING fts4(a);
         INSERT INTO f4 VALUES (replace(printf('%.*c', 50000, '~'), '~', 'a b '));
         CREATE VIRTUAL TABLE none5 USING fts5(a, detail = none);
         INSERT INTO none5 VALUES (replace(printf('%.*c', 1000, '~'), '~', 'a b '));
         CREATE VIRTUAL TABLE dots5 USING fts5(a);
         INSERT INTO dots5 VALUES (replace(printf('%.*c', 20000, '~'), '~', 'b. ')
             || replace(printf('%.*c', 60, '~'), '~', 'a '));
         CREATE VIRTUAL TABLE rows5 USING fts5(a);
         CREATE VIRTUAL TABLE rows4 USING fts4(a);
         INSERT INTO rows5 SELECT 'a b ' || rowid FROM t;
         INSERT INTO rows4 SELECT 'a b ' || rowid FROM t;
         CREATE VIRTUAL TABLE apart4 USING fts4(a);
         INSERT INTO apart4 SELECT iif(rowid < 5000, 'a', 'b') FROM t;
         INSERT INTO apart4 VALUES ('a b');
         CREATE TABLE rt (id, x0, x1);
         CREATE TABLE rt_node (nodeno INTEGER PRIMARY KEY, data);
         CREATE TABLE rt_parent (nodeno INTEGER PRIMARY KEY, parentnode);
         CREATE TABLE rt_rowid (rowid INTEGER PRIMARY KEY, nodeno);
         INSERT INTO rt_node VALUES (1, CAST(x'00010014' || (SELECT group_concat(
             unhex(printf('%016x', rowid + 1)) || zeroblob(8), '') FROM t WHERE rowid <= 20)
             || zeroblob(100000) AS BLOB));
         INSERT INTO rt_node SELECT rowid + 1, zeroblob(100000) FROM t WHERE rowid <= 20;",
    )
    .unwrap();
    for i in 1..=9 {
        let below = i - 1;
        c.execute_batch(&format!(
            "CREATE VIEW v{i} AS SELECT x.a FROM v{below} x, v{below} y"
        ))
        .unwrap();
    }
    c
}

/// Where SQLite looks: a name, the steps between two looks, a query, and the
/// looks it takes at least.
fn places() -> Vec<(&'static str, i32, String, u64)> {
    let many = |what: &str, n: usize| vec![what; n].join(", ");
    let billion = 1_000_000_000;
    vec![
        // 10,000 rows: more than 100,000 comparisons, one look in 128.
        (
            "a sort",
            billion,
            "SELECT a FROM t ORDER BY a".to_owned(),
            700,
        ),
        // Eight rows a page or so.
        (
            "count(*)",
            billion,
            "SELECT count(*) FROM t".to_owned(),
            1000,
        ),
        (
            "json_patch",
            billion,
            "SELECT json_patch(a, b) FROM j".to_owned(),
            500,
        ),
        // 1,000 matches, one look in 64, and `snippet` asks for each again.
        (
            "highlight",
            billion,
            "SELECT highlight(f, 0, '<', '>') FROM f('a')".to_owned(),
            15,
        ),
        (
            "snippet",
            billion,
            "SELECT snippet(f, 0, '<', '>', '', 60) FROM f('a')".to_owned(),
            100,
        ),
        // 999 arguments, one look in 16, or 8 pairs.
        (
            "max",
            billion,
            format!("SELECT max({}) FROM t LIMIT 1", many("a", 999)),
            60,
        ),
        (
            "json_extract",
            billion,
            format!("SELECT json_extract(a, {}) FROM j", many("'$.k1'", 999)),
            60,
        ),
        (
            "json_set",
            billion,
            format!("SELECT json_set(a, {}) FROM j", many("'$.k1', 2", 499)),
            60,
        ),
        (
            "json_remove",
            billion,
            format!("SELECT json_remove(a, {}) FROM j", many("'$.z'", 999)),
            60,
        ),
        // One look in 10 selects.
        (
            "expanding views",
            10,
            "SELECT a FROM v9 LIMIT 1".to_owned(),
            500,
        ),
        // Documents of 1 to 2 MB, one look in 64 KiB: read, checked, written.
        (
            "json: an array read",
            billion,
            "SELECT json_valid(a) FROM d".to_owned(),
            14,
        ),
        (
            "json: an object read",
            billion,
            "SELECT json_valid(o) FROM d".to_owned(),
            25,
        ),
        (
            "json: a JSONB array checked",
            billion,
            "SELECT json_valid(ab, 8) FROM d".to_owned(),
            9,
        ),
        (
            "json: a JSONB object checked",
            billion,
            "SELECT json_error_position(ob) FROM d".to_owned(),
            20,
        ),
        (
            "json: an array written",
            billion,
            "SELECT json(ab) FROM d".to_owned(),
            14,
        ),
        (
            "json: an object written",
            billion,
            "SELECT json(ob) FROM d".to_owned(),
            25,
        ),
        (
            "json: indented",
            billion,
            "SELECT json_pretty(ab) FROM d".to_owned(),
            20,
        ),
        (
            "json: escapes written",
            billion,
            "SELECT json_quote(esc) FROM d".to_owned(),
            17,
        ),
        (
            "json: elements counted",
            billion,
            "SELECT json_array_length(ab) FROM d".to_owned(),
            9,
        ),
        (
            "json: an element looked up",
            billion,
            "SELECT json_extract(ab, '$[149999]') FROM d".to_owned(),
            9,
        ),
        (
            "json: from the end",
            billion,
            "SELECT json_type(ab, '$[#-1]') FROM d".to_owned(),
            18,
        ),
        (
            "json: a label looked up",
            billion,
            "SELECT json_extract(ob, '$.none') FROM d".to_owned(),
            20,
        ),
        (
            "json: each",
            billion,
            "SELECT count(*) FROM d, json_each(d.a, '$[149999]')".to_owned(),
            20,
        ),
        (
            "json: an element set",
            billion,
            "SELECT json_set(ab, '$[149999]', 0) FROM d".to_owned(),
            20,
        ),
        (
            "json: an element removed",
            billion,
            "SELECT json_remove(ab, '$[0]') FROM d".to_owned(),
            14,
        ),
        (
            "json: a large object patched",
            billion,
            "SELECT json_patch(ob, '{\"z\":1}') FROM d".to_owned(),
            45,
        ),
        // 500 levels, each of which moves what follows an edit.
        (
            "json: a change far down",
            billion,
            format!(
                "SELECT json_set(deep, '${}[1]', 'longer') FROM d",
                "[0]".repeat(499)
            ),
            400,
        ),
        // A root whose path has 3,000 dots, a lookup for each.
        (
            "json: the path of a root",
            billion,
            "SELECT path FROM d, json_tree(json_object(dots, 1), '$.\"' || dots || '\"')"
                .to_owned(),
            2900,
        ),
        // Twelve arguments, a look for each as they, or the first, are large.
        (
            "json_array of large values",
            billion,
            format!("SELECT json_array({}) FROM big", many("v", 12)),
            11,
        ),
        (
            "json_object of large values",
            billion,
            format!("SELECT json_object({}) FROM big", many("'k', v", 12)),
            11,
        ),
        (
            "json_extract of a large document",
            billion,
            format!("SELECT json_extract(ab, {}) FROM d", many("'$[0]'", 12)),
            12,
        ),
        (
            "json_set of a large document",
            billion,
            format!("SELECT json_set(ab, {}) FROM d", many("'$[0]', 1", 12)),
            12,
        ),
        (
            "json_remove of a large document",
            billion,
            format!("SELECT json_remove(ab, {}) FROM d", many("'$.z'", 12)),
            12,
        ),
        (
            "max of large values",
            billion,
            format!("SELECT max({}) FROM big", many("v", 12)),
            11,
        ),
        (
            "concat of large values",
            billion,
            format!("SELECT concat({}) FROM big", many("v", 12)),
            12,
        ),
        (
            "printf of large values",
            billion,
            format!(
                "SELECT printf('{}', {}) FROM big",
                "%d".repeat(12),
                many("v", 12)
            ),
            12,
        ),
        // 50,000 conversions, one look in 1024.
        (
            "printf",
            billion,
            "SELECT printf(replace(printf('%.*c', 50000, '~'), '~', '%d'))".to_owned(),
            45,
        ),
        (
            "strftime",
            billion,
            "SELECT strftime(replace(printf('%.*c', 50000, '~'), '~', '%j'), 0)".to_owned(),
            45,
        ),
        // 40 records of 100 kB: some 150 comparisons, a look for each.
        (
            "a sort of long records",
            billion,
            "SELECT i FROM long ORDER BY v".to_owned(),
            80,
        ),
        (
            "a sort of long records, in a file",
            billion,
            "SELECT i FROM long ORDER BY v".to_owned(),
            55,
        ),
        (
            "large values: keys searched",
            billion,
            "SELECT count(DISTINCT v) FROM long".to_owned(),
            50,
        ),
        // Few opcodes, each on 1 MB: counted by bytes, a look each 65 MB.
        (
            "large values: functions",
            1000,
            format!("SELECT {} FROM big", many("length(upper(v))", 300)),
            8,
        ),
        (
            "large values: a function's result",
            1000,
            format!(
                "SELECT {}",
                many("printf('%.*c', 1000000, 'a') IS NULL", 300)
            ),
            4,
        ),
        (
            "large values: concatenation",
            1000,
            format!("SELECT {} FROM big", many("(v || 'a') IS NULL", 300)),
            4,
        ),
        (
            "large values: comparison",
            1000,
            format!("SELECT {} FROM big", many("v = v || ''", 300)),
            9,
        ),
        (
            "large values: a cast",
            1000,
            format!("SELECT {} FROM big", many("CAST(v AS REAL)", 300)),
            4,
        ),
        (
            "large values: arithmetic",
            1000,
            format!("SELECT {} FROM big", many("v % 2", 300)),
            4,
        ),
        (
            "large values: bits",
            1000,
            format!("SELECT {} FROM big", many("~v", 300)),
            4,
        ),
        (
            "large values: two and two bits",
            1000,
            format!("SELECT {} FROM big", many("v | 2", 300)),
            4,
        ),
        (
            "large values: a truth",
            1000,
            format!("SELECT {} FROM big", many("NOT v", 300)),
            4,
        ),
        (
            "large values: another",
            1000,
            format!("SELECT {} FROM big", many("v IS TRUE", 300)),
            4,
        ),
        (
            "large values: two truths",
            1000,
            format!("SELECT {} FROM big", many("(v AND v)", 300)),
            8,
        ),
        (
            "large values: a step of an aggregate",
            1000,
            "SELECT sum(printf('%.*c', 1000000, 'a')) FROM (SELECT 1 FROM t LIMIT 1000)".to_owned(),
            14,
        ),
        (
            "large values: a column",
            1000,
            "SELECT v FROM (SELECT 1 FROM t LIMIT 1000) CROSS JOIN big".to_owned(),
            14,
        ),
        // Search text, which a visitor may write: a look for about 1,000 of its
        // words, 65,536 comparisons or as many bytes of lists of places.
        (
            "fts5: the words of a query",
            billion,
            "SELECT count(*) FROM f5 WHERE f5 MATCH replace(printf('%.*c', 20000, '~'), \
             '~', 'a ')"
                .to_owned(),
            12,
        ),
        (
            "fts5: the words of an OR",
            billion,
            "SELECT count(*) FROM f5 WHERE f5 MATCH replace(printf('%.*c', 20000, '~'), \
             '~', 'a OR ') || 'a'"
                .to_owned(),
            25,
        ),
        (
            "fts5: a phrase in a long row",
            billion,
            "SELECT count(*) FROM f5 WHERE f5 MATCH '\"' || replace(printf('%.*c', 500, \
             '~'), '~', 'a b ') || '\"'"
                .to_owned(),
            35,
        ),
        (
            "fts5: words near each other",
            billion,
            "SELECT count(*) FROM f5 WHERE f5 MATCH 'NEAR(' || replace(printf('%.*c', 50, \
             '~'), '~', 'a b ') || ', 100)'"
                .to_owned(),
            1147,
        ),
        (
            "fts5: many words in many rows",
            billion,
            "SELECT count(*) FROM rows5 WHERE rows5 MATCH replace(printf('%.*c', 100, \
             '~'), '~', 'a ')"
                .to_owned(),
            244,
        ),
        (
            "fts5: any of many words in many rows",
            billion,
            "SELECT count(*) FROM rows5 WHERE rows5 MATCH replace(printf('%.*c', 100, \
             '~'), '~', 'a OR ') || 'a'"
                .to_owned(),
            124,
        ),
        (
            "fts5: a phrase in many rows",
            billion,
            "SELECT count(*) FROM rows5 WHERE rows5 MATCH '\"' || replace(printf('%.*c', \
             50, '~'), '~', 'a b ') || '\"'"
                .to_owned(),
            130,
        ),
        (
            "fts5: matches in order",
            billion,
            "SELECT rank FROM f5 WHERE f5 MATCH replace(printf('%.*c', 50, '~'), '~', 'a \
             OR ') || 'a'"
                .to_owned(),
            4213,
        ),
        (
            "fts5: highlight of a long row",
            billion,
            "SELECT highlight(f5, 0, '<', '>') FROM f5('a')".to_owned(),
            309,
        ),
        (
            "fts5: words found again",
            billion,
            "SELECT highlight(none5, 0, '<', '>') FROM none5 WHERE none5 MATCH \
             replace(printf('%.*c', 50, '~'), '~', 'a OR ') || 'a'"
                .to_owned(),
            926,
        ),
        (
            "fts5: the sentences of a snippet",
            billion,
            "SELECT snippet(dots5, 0, '<', '>', '', 60) FROM dots5('a')".to_owned(),
            8,
        ),
        // The same in fts4.
        (
            "fts4: the words of a phrase",
            billion,
            "SELECT count(*) FROM f4 WHERE f4 MATCH '\"' || replace(printf('%.*c', 5000, \
             '~'), '~', 'z ') || '\"'"
                .to_owned(),
            1257,
        ),
        (
            "fts4: the words of a query",
            billion,
            "SELECT count(*) FROM f4 WHERE f4 MATCH replace(printf('%.*c', 4000, '~'), \
             '~', 'z ')"
                .to_owned(),
            406,
        ),
        (
            "fts4: a phrase in a long row",
            billion,
            "SELECT count(*) FROM f4 WHERE f4 MATCH '\"' || replace(printf('%.*c', 100, \
             '~'), '~', 'a b ') || '\"'"
                .to_owned(),
            51,
        ),
        (
            "fts4: words near each other",
            billion,
            "SELECT count(*) FROM f4 WHERE f4 MATCH replace(printf('%.*c', 4, '~'), '~', \
             'a NEAR b NEAR ') || 'a'"
                .to_owned(),
            17,
        ),
        (
            "fts4: two words in many rows",
            billion,
            "SELECT count(*) FROM rows4 WHERE rows4 MATCH '\"b a\"'".to_owned(),
            7,
        ),
        (
            "fts4: two words in no row together",
            billion,
            "SELECT count(*) FROM apart4 WHERE apart4 MATCH '\"a b\"'".to_owned(),
            2,
        ),
        (
            "fts4: a phrase in many rows",
            billion,
            "SELECT count(*) FROM rows4 WHERE rows4 MATCH '\"' || replace(printf('%.*c', \
             5, '~'), '~', 'a b ') || '\"'"
                .to_owned(),
            10,
        ),
        (
            "fts4: many words in many rows",
            billion,
            "SELECT count(*) FROM rows4 WHERE rows4 MATCH replace(printf('%.*c', 50, '~'), \
             '~', 'a b ')"
                .to_owned(),
            1345,
        ),
        (
            "fts4: the words that begin so",
            billion,
            "SELECT count(*) FROM rows4 WHERE rows4 MATCH '1* 2* 3* 4* 5* 6* 7* 8* 9*'".to_owned(),
            14,
        ),
        (
            "fts4: phrases of words that begin so",
            billion,
            "SELECT count(*) FROM f4 WHERE f4 MATCH '\"a* b* a* b* a* b* a* b* a* b* a* b* \
             a* b*\"'"
                .to_owned(),
            4,
        ),
        (
            "fts4: a rare word with common ones",
            billion,
            "SELECT count(*) FROM rows4 WHERE rows4 MATCH '777 ' || replace(printf('%.*c', \
             100, '~'), '~', 'a b ')"
                .to_owned(),
            4,
        ),
        (
            "fts4: snippet",
            billion,
            "SELECT snippet(f4, '<', '>', '', -1, 64) FROM f4 WHERE f4 MATCH 'a'".to_owned(),
            99,
        ),
        (
            "fts4: offsets",
            billion,
            "SELECT offsets(f4) FROM f4 WHERE f4 MATCH 'a b'".to_owned(),
            259,
        ),
        (
            "fts4: offsets of an OR",
            billion,
            "SELECT offsets(apart4) FROM apart4 WHERE apart4 MATCH 'a OR b' AND docid + 0 \
             = 9000"
                .to_owned(),
            14,
        ),
        (
            "fts4: offsets of an OR, backwards",
            billion,
            "SELECT offsets(apart4) FROM apart4 WHERE apart4 MATCH 'a OR b' AND docid + 0 \
             = 100 ORDER BY docid DESC"
                .to_owned(),
            10,
        ),
        (
            "fts4: matchinfo, a long format",
            billion,
            "SELECT length(matchinfo(f4, printf('%.*c', 20000, 'p'))) FROM f4 WHERE f4 \
             MATCH 'a'"
                .to_owned(),
            21,
        ),
        (
            "fts4: matchinfo, all rows",
            billion,
            "SELECT length(matchinfo(rows4, 'x')) FROM rows4 WHERE rows4 MATCH 'a b' LIMIT \
             1"
            .to_owned(),
            10,
        ),
        (
            "fts4: matchinfo, hits",
            billion,
            "SELECT length(matchinfo(f4, printf('%.*c', 100, 'y'))) FROM f4 WHERE f4 MATCH \
             'a b'"
                .to_owned(),
            52,
        ),
        (
            "fts4: matchinfo, all hits",
            billion,
            "SELECT length(matchinfo(f4, printf('%.*c', 100, 'x'))) FROM f4 WHERE f4 MATCH \
             'a b'"
                .to_owned(),
            54,
        ),
        (
            "fts4: matchinfo, runs of words",
            billion,
            "SELECT length(matchinfo(f4, 'ssssssssss')) FROM f4 WHERE f4 MATCH 'a b'".to_owned(),
            184,
        ),
        // A look each 64 words, if each step is to have one.
        (
            "the words of a statement",
            1,
            format!("SELECT 1 {}", "/**/".repeat(20_000)),
            163,
        ),
        // Two steps for each: as names are looked up, and for its code.
        (
            "the values of an IN",
            10,
            format!("SELECT 1 IN ({})", many("1", 20_000)),
            9095,
        ),
        // A table that is not rtree's own, 21 nodes of 100 kB.
        (
            "rtreecheck of large nodes",
            billion,
            "SELECT length(rtreecheck('main', 'rt'))".to_owned(),
            11,
        ),
    ]
}

/// How often SQLite looks, in places other than between two opcodes (whose
/// looks a period of a billion of them leaves out). No time is measured:
/// each place has its own line, which fails without it. In a build without
/// the changes, on purpose, none is to look as often: it is one.
#[test]
fn each_place_looks() {
    let unchanged = option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1");
    let mut c = places_db();
    let looks = Arc::new(AtomicU64::new(0));
    let mut wrong = Vec::new();
    let watch = |c: &mut Connection, period: i32| {
        let l = Arc::clone(&looks);
        c.progress_handler(
            period,
            Some(move || {
                l.fetch_add(1, Ordering::Relaxed);
                false
            }),
        )
        .unwrap();
    };
    for (place, period, sql, at_least) in places() {
        // In a file, a run of a sort for each record of 100 kB or so.
        let (store, pages) = match place.ends_with("in a file") {
            true => ("file", 10),
            false => ("memory", -2000),
        };
        c.pragma_update(None, "temp_store", store).unwrap();
        c.pragma_update(None, "cache_size", pages).unwrap();
        watch(&mut c, period);
        looks.store(0, Ordering::Relaxed);
        let ran = c.prepare(&sql).and_then(|mut s| {
            let mut rows = s.query([])?;
            while rows.next()?.is_some() {}
            Ok(())
        });
        let n = looks.load(Ordering::Relaxed);
        // The deepest views are more tables than one query may name.
        if let Err(e) = ran {
            assert!(e.to_string().contains("too many FROM"), "{place}: {e}");
        }
        println!("{place}: {n} looks, at least {at_least} asked");
        if (n >= at_least) == unchanged {
            wrong.push(format!("{place}: {n} looks, {at_least} asked"));
        }
    }
    assert!(
        wrong.is_empty(),
        "built unchanged: {unchanged}\n{}",
        wrong.join("\n")
    );
}

fn memory_used() -> i64 {
    // SAFETY: it reads a counter, and may be called at any time.
    unsafe { rusqlite::ffi::sqlite3_memory_used() }
}

/// Stopped at a look of each place itself (the period leaves out most of those
/// between two opcodes), a query answers so, and frees what it had: after the
/// close, SQLite has no more memory than before. (Of the whole process: each
/// test has its own.)
#[test]
fn a_stop_in_each_place_is_answered_and_frees_all() {
    if as_published() {
        return;
    }
    // What SQLite keeps for the process is there from here on.
    drop(places_db());
    let before = memory_used();
    let mut cases = places();
    // Records of 500 bytes: more than a sort keeps in memory.
    let large = "SELECT a FROM t ORDER BY b, a".to_owned();
    cases.push(("a sort written out", 1_000_000_000, large, 0));
    for temp_store in ["memory", "file"] {
        let mut c = places_db();
        c.pragma_update(None, "temp_store", temp_store).unwrap();
        for (place, period, sql, _) in &cases {
            // The deepest views are more tables than a join may have.
            let sql = &sql.replace("FROM v9", "FROM v5");
            let looks = Arc::new(AtomicU64::new(0));
            let mut stop_at = |at: u64, once: bool| {
                let n = Arc::clone(&looks);
                n.store(0, Ordering::Relaxed);
                let look = move || match n.fetch_add(1, Ordering::Relaxed) {
                    n if once => n == at,
                    n => n >= at,
                };
                c.progress_handler(*period, Some(look)).unwrap();
                rows_of(&c, sql).map_err(|(_, e)| e)
            };
            // Twice: the first finds out the columns of the views.
            stop_at(u64::MAX, false).unwrap();
            let whole = stop_at(u64::MAX, false);
            let n = looks.load(Ordering::Relaxed);
            let whole = whole.unwrap();
            assert!(n > 0, "{place}");
            for at in (0..n).step_by(usize::try_from(n / 10).unwrap().max(1)) {
                // Said once: the answer is that it was stopped, or all of it.
                match stop_at(at, true) {
                    Ok(all) => assert!(all == whole, "{place}, {temp_store}: once at {at}"),
                    Err(e) => assert_eq!(
                        e.sqlite_error_code(),
                        Some(ErrorCode::OperationInterrupted),
                        "{place}, {temp_store}: once at {at} of {n}: {e}"
                    ),
                }
                let ran = stop_at(at, false);
                let hit = looks.load(Ordering::Relaxed);
                let Err(err) = ran else {
                    // Steps left from the statement before: a look less here.
                    assert!(
                        hit <= at,
                        "{place}, {temp_store}: look {at} of {n} not answered"
                    );
                    continue;
                };
                assert_eq!(
                    err.sqlite_error_code(),
                    Some(ErrorCode::OperationInterrupted),
                    "{place}, {temp_store}: look {at} of {n}: {err}"
                );
                // And it ends there: hardly a look after that one.
                assert!(
                    hit <= at + 4,
                    "{place}: stopped at {at}, looked {hit} times"
                );
            }
        }
        c.close().unwrap();
        assert_eq!(memory_used(), before, "{temp_store}: after the close");
    }
}

/// What is written here takes long in one opcode: pages given back, in a table
/// of many, of an index and of long values, and the words of a long text.
fn cleared_db() -> Db {
    let db = open_with("memory");
    db.c.execute_batch(
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, v, x);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1500)
             INSERT INTO wide SELECT i, printf('%.*c', 2000, 'a') || i, i % 7 FROM n;
         INSERT INTO wide (v) VALUES (printf('%.*c', 1000000, 'b')), (printf('%.*c', 1000000, 'c'));
         CREATE INDEX wv ON wide (v);
         CREATE TABLE text (words);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30000)
             INSERT INTO text SELECT group_concat('w' || (i * 7919 % 100003), ' ') FROM n;",
    )
    .unwrap();
    db
}

/// A statement, and the looks it takes at least between its opcodes.
const LONG_WRITES: &[(&str, u64)] = &[
    ("DELETE FROM wide", 20),
    ("DROP TABLE wide", 20),
    ("DROP INDEX wv", 10),
    ("DELETE FROM wide WHERE id > 1400", 4),
    ("UPDATE wide SET v = 'short' WHERE id > 1400", 4),
    ("REPLACE INTO wide (id, v) VALUES (1501, 'short')", 2),
    ("UPDATE wide SET x = 9 WHERE id = 1501", 1),
    ("INSERT INTO f SELECT words FROM text", 50),
    (
        "INSERT INTO f VALUES ('last'), ((SELECT words FROM text)), ('first')",
        50,
    ),
    ("INSERT INTO g SELECT words FROM text", 20),
    // Rows found by a long query.
    (
        "DELETE FROM f WHERE f MATCH replace(printf('%.*c', 5000, '~'), '~', 'common ')",
        4,
    ),
    (
        "UPDATE g SET a = 'other' WHERE g MATCH replace(printf('%.*c', 1000, '~'), '~', 'common ')",
        4,
    ),
    // A table made for the statement is cleared for each row of `p`.
    (
        "INSERT INTO log SELECT (SELECT count(*) FROM (SELECT DISTINCT v, p.id FROM wide)), 1
         FROM p WHERE id < 4",
        10,
    ),
];

/// Of `dump`, which these tables make long, its length and a sum.
fn digest(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// What a query answers, its error if it has one, as one number.
fn hash(c: &Connection, sql: &str) -> u64 {
    match rows_of(c, sql) {
        Ok(all) => digest(&all),
        Err((mut all, e)) => {
            all.extend_from_slice(e.to_string().as_bytes());
            digest(&all)
        }
    }
}

/// Every value of the rows of a query, or those before its error.
fn rows_of(c: &Connection, sql: &str) -> Result<Vec<u8>, (Vec<u8>, rusqlite::Error)> {
    use rusqlite::types::ValueRef as R;
    let mut all = Vec::new();
    let mut read = || -> rusqlite::Result<()> {
        let mut statement = c.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            for i in 0..width {
                match row.get_ref(i)? {
                    R::Text(t) => all.extend_from_slice(t),
                    R::Blob(b) => all.extend_from_slice(b),
                    other => all.extend_from_slice(format!("{other:?}").as_bytes()),
                }
                all.push(0);
            }
        }
        Ok(())
    };
    match read() {
        Ok(()) => Ok(all),
        Err(e) => Err((all, e)),
    }
}

#[test]
fn a_long_write_that_is_stopped_changes_nothing() {
    if as_published() {
        return;
    }
    let mut wrong = Vec::new();
    for &(sql, at_least) in LONG_WRITES {
        let mut db = cleared_db();
        let before = digest(dump(&db.c).as_bytes());
        // Only the looks of the places themselves: no period ends.
        let period = 1_000_000_000;
        let n = Arc::new(AtomicU64::new(0));
        let stop_at = |db: &mut Db, at: u64, once: bool| {
            n.store(0, Ordering::Relaxed);
            let n = Arc::clone(&n);
            let look = move || match n.fetch_add(1, Ordering::Relaxed) {
                n if once => n == at,
                n => n >= at,
            };
            db.c.progress_handler(period, Some(look)).unwrap();
        };
        stop_at(&mut db, u64::MAX, false);
        db.c.execute_batch("BEGIN").unwrap();
        db.c.execute_batch(sql).unwrap();
        // fts writes the words of the last row at the commit or a savepoint.
        db.c.execute_batch("SAVEPOINT s").unwrap();
        let looks = n.load(Ordering::Relaxed);
        db.c.execute_batch("ROLLBACK").unwrap();
        println!("{sql}: {looks} looks, at least {at_least} asked");
        if looks < at_least {
            wrong.push(format!("{sql}: {looks} looks, {at_least} asked"));
            continue;
        }
        for (in_transaction, once) in [(false, false), (true, false), (true, true)] {
            for at in (0..looks).step_by(usize::try_from(looks / 5).unwrap().max(1)) {
                let what = format!(
                    "{sql}: look {at} of {looks}, transaction {in_transaction}, once {once}"
                );
                if in_transaction {
                    db.c.execute_batch("BEGIN; INSERT INTO log (x) VALUES ('mine'); SAVEPOINT s")
                        .unwrap();
                }
                stop_at(&mut db, at, once);
                let mut ran = db.c.execute_batch(sql);
                if in_transaction && ran.is_ok() {
                    ran = db.c.execute_batch("COMMIT");
                }
                let asked = n.load(Ordering::Relaxed);
                stop_at(&mut db, u64::MAX, false);
                let Err(err) = ran else {
                    // A page kept from the time before saves a look or so.
                    assert!(asked <= at && at + 12 >= looks, "{what}: {asked}");
                    db = cleared_db();
                    continue;
                };
                assert_eq!(
                    err.sqlite_error_code(),
                    Some(ErrorCode::OperationInterrupted),
                    "{what}: {err}"
                );
                assert!(once || asked <= at + 4, "{what}: looked {asked} times");
                if !db.c.is_autocommit() {
                    db.c.execute_batch("ROLLBACK").unwrap();
                }
                assert_eq!(digest(dump(&db.c).as_bytes()), before, "{what}");
                let whole = "PRAGMA integrity_check";
                let whole: String = db.c.query_row(whole, [], |r| r.get(0)).unwrap();
                assert_eq!(whole, "ok", "{what}");
            }
        }
        // What was stopped can be done after it.
        db.c.execute_batch(sql).unwrap();
        db.c.execute_batch(
            "INSERT INTO f(f) VALUES ('integrity-check');
             INSERT INTO g(g) VALUES ('integrity-check');",
        )
        .unwrap();
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// fts5 and fts4 hold the words of new rows, and write them in a savepoint, a
/// query of fts5vocab or a check, which SQLite takes for statements that only
/// read. Stopped there, the transaction is undone, as by any other write that
/// is stopped, and no later statement answers for it.
#[test]
fn a_stop_as_words_are_saved_is_of_that_statement_alone() {
    if as_published() {
        return;
    }
    let mut db = cleared_db();
    db.c.execute_batch("CREATE VIRTUAL TABLE temp.words USING fts5vocab(main, f, row)")
        .unwrap();
    let before = digest(dump(&db.c).as_bytes());
    let n = Arc::new(AtomicU64::new(0));
    let stop_at = |db: &mut Db, at: u64, once: bool| {
        n.store(0, Ordering::Relaxed);
        let n = Arc::clone(&n);
        let look = move || match n.fetch_add(1, Ordering::Relaxed) {
            n if once => n == at,
            n => n >= at,
        };
        // Only the looks of the places themselves: no period ends.
        db.c.progress_handler(1_000_000_000, Some(look)).unwrap();
    };
    let mut wrong = Vec::new();
    for (table, begin, sql) in [
        ("f", "BEGIN", "SAVEPOINT s"),
        ("g", "BEGIN", "SAVEPOINT s"),
        ("f", "BEGIN; SAVEPOINT s", "RELEASE s"),
        ("f", "SAVEPOINT s", "RELEASE s"),
        ("g", "SAVEPOINT s", "RELEASE s"),
        ("f", "BEGIN", "COMMIT"),
        ("f", "BEGIN", "SELECT count(*) FROM temp.words"),
        ("f", "BEGIN", "PRAGMA integrity_check"),
    ] {
        let fill = format!(
            "{begin}; INSERT INTO log (x) VALUES ('mine');
             INSERT INTO {table} SELECT words FROM text"
        );
        db.c.execute_batch(&fill).unwrap();
        stop_at(&mut db, u64::MAX, false);
        rows_of(&db.c, sql).unwrap();
        let looks = n.load(Ordering::Relaxed);
        assert!(looks > 0, "{table}, {begin}: {sql} never looked");
        db = cleared_db();
        db.c.execute_batch("CREATE VIRTUAL TABLE temp.words USING fts5vocab(main, f, row)")
            .unwrap();
        for once in [false, true] {
            for at in (0..looks).step_by(usize::try_from(looks / 6).unwrap().max(1)) {
                let what = format!("{table}, {begin}: {sql}, look {at} of {looks}, once {once}");
                db.c.execute_batch(&fill).unwrap();
                stop_at(&mut db, at, once);
                let ran = rows_of(&db.c, sql);
                stop_at(&mut db, u64::MAX, false);
                let Err((_, err)) = ran else {
                    panic!("{what}: not answered");
                };
                assert_eq!(
                    err.sqlite_error_code(),
                    Some(ErrorCode::OperationInterrupted),
                    "{what}: {err}"
                );
                // The index can be open still: a check reads it after all.
                let open = !db.c.is_autocommit();
                if open && !sql.starts_with("PRAGMA") {
                    wrong.push(format!("{what}: a transaction is left"));
                }
                // The next write is not answered with that stop.
                let later = format!("SAVEPOINT later; INSERT INTO {table} VALUES ('a later row')");
                let later = db.c.execute_batch(&later).and_then(|()| {
                    db.c.execute_batch(
                        "SAVEPOINT more; RELEASE more; ROLLBACK TO later; RELEASE later",
                    )
                });
                if let Err(e) = later {
                    wrong.push(format!("{what}: later, {e}"));
                }
                if !db.c.is_autocommit() {
                    db.c.execute_batch("ROLLBACK").unwrap();
                }
                assert_eq!(digest(dump(&db.c).as_bytes()), before, "{what}");
                let check = format!("INSERT INTO {table}({table}) VALUES ('integrity-check')");
                db.c.execute_batch(&check).unwrap();
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What a query or a write gives, as one number. The numbers are those of
/// SQLite as published (`WASMKEEP_UPSTREAM_SQLITE=1` runs the same test).
#[test]
fn what_is_not_stopped_gives_what_sqlite_gives() {
    let c = places_db();
    let mut got = Vec::new();
    for (place, _, sql, _) in places() {
        // No query of the views gives an answer.
        if place != "expanding views" {
            got.push((place.to_owned(), hash(&c, &sql)));
        }
    }
    for sql in [
        // The tree of a query, whose order its matches show.
        "SELECT highlight(f5, 0, '<', '>') FROM f5('a b OR (b OR a OR \"a b\") OR (a AND \
         b AND (a AND b)) a')",
        "SELECT rowid, rank FROM rows5('(1 OR 2 OR 3) OR (4 OR 5 OR 77) OR 78 NOT 5 OR \
         (b AND 9 AND a)') ORDER BY rank, rowid",
        "SELECT rowid FROM rows5('a AND (b AND 1 AND a) AND b OR (1 AND 2) OR (a b AND 4)')",
        "SELECT count(*) FROM rows5 WHERE rows5 MATCH replace(printf('%.*c', 255, '~'), \
         '~', 'a AND (b OR ') || 'a' || printf('%.*c', 255, ')')",
        "SELECT count(*) FROM rows5 WHERE rows5 MATCH replace(printf('%.*c', 256, '~'), \
         '~', 'a AND (b OR ') || 'a' || printf('%.*c', 256, ')')",
        "SELECT count(*) FROM rows5 WHERE rows5 MATCH 'a OR b OR (a AND'",
        "SELECT json_valid(a || ']') || json_error_position(a || ']') FROM d",
        "SELECT json(a || ']') FROM d",
        "SELECT json_error_position(substr(o, 1, 1200000)) FROM d",
        "SELECT json_valid(substr(ab, 1, 500000), 8) FROM d",
        "SELECT json_set(o, '$.k149999', 1, '$.new', json('[1]')) FROM d",
        "SELECT json_insert(a, '$[#]', jsonb(o)) FROM d",
        "SELECT json_object('a', jsonb(a), 'b', json(o)) FROM d",
        "SELECT json_object('a', v, x'00', v) FROM big",
        "SELECT json_group_array(json(v)) FROM (SELECT a v FROM d UNION ALL SELECT o FROM d)",
        "SELECT json_extract(a, '$[1]', '$[149999]', 'wrong') FROM d",
        "SELECT count(*), sum(octet_length(fullkey)) FROM d, json_tree(d.o)",
        "SELECT v || i FROM long ORDER BY v COLLATE NOCASE DESC, i",
        "SELECT group_concat(i) FROM (SELECT i FROM long GROUP BY v)",
        "SELECT concat_ws('-', a, NULL, o, '') FROM d",
    ] {
        got.push((sql.to_owned(), hash(&c, sql)));
    }
    // Too large, by more or less than the eight times of which no more is made.
    c.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, 1_500_000)
        .unwrap();
    for n in [2, 20] {
        let many = vec!["v"; n].join(", ");
        for f in ["json_array", "jsonb_array", "concat"] {
            let sql = format!("SELECT {f}({many}) FROM big");
            got.push((format!("{f} of {n}"), hash(&c, &sql)));
        }
    }
    let db = cleared_db();
    for &(sql, _) in LONG_WRITES {
        db.c.execute_batch("BEGIN").unwrap();
        db.c.execute_batch(sql).unwrap();
        let all = dump(&db.c);
        let found = hash(
            &db.c,
            "SELECT rowid FROM f('w79* OR first') UNION ALL
            SELECT rowid FROM g WHERE g MATCH 'w79* OR w1'",
        );
        db.c.execute_batch("ROLLBACK").unwrap();
        got.push((sql.to_owned(), digest(all.as_bytes()) ^ found));
    }
    let got: Vec<String> = got
        .iter()
        .map(|(what, n)| {
            let words: Vec<&str> = what.split_whitespace().collect();
            format!("{n:016x} {}", words.join(" "))
        })
        .collect();
    let want = include_str!("sqlite_results.txt");
    assert!(
        got.iter().map(String::as_str).eq(want.lines()),
        "{}",
        got.join("\n")
    );
}

/// A `COMMIT` that is stopped, with what fts4 and fts5 write only then and a
/// foreign key that is good only then: all of the transaction is there, or
/// none, whether the stop lasts or is said once.
#[test]
fn a_stopped_commit_is_all_or_nothing() {
    // As published, SQLite may answer that one was interrupted that is done.
    if as_published() {
        return;
    }
    let transaction = "BEGIN; PRAGMA defer_foreign_keys = on;
        INSERT INTO c VALUES (1000, 1000);
        INSERT INTO f SELECT 'later ' || v FROM p;
        INSERT INTO g SELECT 'later ' || v FROM p;
        INSERT INTO p (id, v) VALUES (1000, 'late');";
    let mut db = open();
    let before = dump(&db.c);
    db.c.execute_batch(transaction).unwrap();
    let many = 1 << 40;
    db.left.store(many, Ordering::Relaxed);
    db.c.execute_batch("COMMIT").unwrap();
    let looks = many - db.left.swap(NEVER, Ordering::Relaxed);
    let after = dump(&db.c);
    assert_ne!(before, after);
    assert!(looks > 0);
    let (mut committed, mut stopped) = (0, 0);
    for once in [false, true] {
        for at in 0..looks {
            db = open();
            db.c.execute_batch(transaction).unwrap();
            db.once.store(once, Ordering::Relaxed);
            db.left.store(at, Ordering::Relaxed);
            let ran = db.c.execute_batch("COMMIT");
            db.left.store(NEVER, Ordering::Relaxed);
            if !db.c.is_autocommit() {
                assert!(ran.is_err(), "look {at}: still open");
                db.c.execute_batch("ROLLBACK").unwrap();
            }
            let want = if ran.is_ok() { &after } else { &before };
            assert!(dump(&db.c) == *want, "look {at}, once {once}: {ran:?}");
            let whole = "PRAGMA integrity_check";
            let whole: String = db.c.query_row(whole, [], |r| r.get(0)).unwrap();
            assert_eq!(whole, "ok", "look {at}, once {once}");
            *(if ran.is_ok() {
                &mut committed
            } else {
                &mut stopped
            }) += 1;
        }
    }
    println!("of {looks} looks, twice: {committed} committed, {stopped} stopped");
}

/// `optimize`, a function, writes as a read runs and commits by itself:
/// stopped anywhere, its table holds the same rows and is whole.
#[test]
fn a_stopped_optimize_leaves_a_whole_index() {
    let every = std::env::var_os("WASMKEEP_EVERY_STOP").is_some();
    let sql = "SELECT optimize(g) FROM g LIMIT 1";
    let rows = |db: &Db| -> String {
        let all = "SELECT group_concat(docid || a) FROM g";
        db.c.query_row(all, [], |r| r.get(0)).unwrap()
    };
    // More than one segment, so that there is something to merge.
    let filled = || {
        let db = open();
        db.c.execute_batch("INSERT INTO g SELECT 'more ' || v FROM p")
            .unwrap();
        db
    };
    let many = 1 << 40;
    let db = filled();
    let before = rows(&db);
    db.left.store(many, Ordering::Relaxed);
    db.c.query_row(sql, [], |_| Ok(())).unwrap();
    let looks = many - db.left.swap(NEVER, Ordering::Relaxed);
    assert!(looks > 0);
    let step = if every { 1 } else { (looks / 100).max(1) };
    let mut stops = 0;
    for at in (0..looks).step_by(usize::try_from(step).unwrap()) {
        let db = filled();
        let stopped = run(&db, sql, at).is_err();
        // Its own `RELEASE` was stopped too: the host rolls such a rest back.
        if !db.c.is_autocommit() {
            assert!(stopped);
            db.c.execute_batch("ROLLBACK").unwrap();
        }
        assert_eq!(rows(&db), before, "look {at} of {looks}");
        db.c.execute_batch("INSERT INTO g(g) VALUES ('integrity-check')")
            .unwrap();
        stops += usize::from(stopped);
    }
    println!("{stops} stops, {looks} looks");
    assert!(stops > 0);
}

/// `rank` asks each row for its first match: a look there would be one for
/// each row, on top of those between two opcodes.
#[test]
fn ranking_rows_of_few_matches_pays_for_no_look() {
    let mut c = places_db();
    c.execute_batch(
        "CREATE VIRTUAL TABLE few USING fts5(a);
         INSERT INTO few SELECT 'word' FROM t;",
    )
    .unwrap();
    let looks = Arc::new(AtomicU64::new(0));
    let n = Arc::clone(&looks);
    let look = move || {
        n.fetch_add(1, Ordering::Relaxed);
        false
    };
    c.progress_handler(1_000_000_000, Some(look)).unwrap();
    let sql = "SELECT rowid FROM few('word') ORDER BY rank LIMIT 1";
    c.query_row(sql, [], |_| Ok(())).unwrap();
    // Those of the sort: one in 128 comparisons.
    let looks = looks.load(Ordering::Relaxed);
    assert!(looks < 2000, "{looks} looks for 10,000 rows");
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
