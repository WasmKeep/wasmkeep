//! The changes of `vendor/libsqlite3-sys/stops.rs`: a statement stopped at
//! any of the places where SQLite now looks leaves what an interrupt leaves.
//!
//! Each statement below runs once to count its looks (one before each
//! opcode here), then again and again, stopped at one look each time: the
//! first ones, the last ones and some between. `WASMKEEP_EVERY_STOP=1`
//! stops at every one (about 100,000 stops).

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
    let dir = tempfile::tempdir().unwrap();
    let mut c = Connection::open(dir.path().join("x.db")).unwrap();
    c.execute_batch(
        "PRAGMA journal_mode = wal; PRAGMA temp_store = memory; PRAGMA foreign_keys = on;
         PRAGMA synchronous = off; PRAGMA recursive_triggers = on;",
    )
    .unwrap();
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
    if option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1") {
        return; // built without the changes, on purpose
    }
    let every = std::env::var_os("WASMKEEP_EVERY_STOP").is_some();
    let mut stops = 0;
    for &sql in STATEMENTS {
        for in_transaction in [false, true] {
            let db = open();
            let before = dump(&db.c);
            // Its looks: a number no statement reaches, less what is left.
            let many = 1 << 40;
            db.left.store(many, Ordering::Relaxed);
            db.c.execute_batch("SAVEPOINT s").unwrap();
            let start = db.left.load(Ordering::Relaxed);
            db.c.prepare(sql)
                .and_then(|mut s| {
                    let mut rows = s.query([])?;
                    while rows.next()?.is_some() {}
                    Ok(())
                })
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let looks = start - db.left.swap(NEVER, Ordering::Relaxed);
            db.c.execute_batch("ROLLBACK TO s; RELEASE s").unwrap();
            assert_eq!(dump(&db.c), before, "{sql}: rolled back");
            assert!(looks > 0, "{sql}: SQLite never looked");

            let step = if every { 1 } else { (looks / 12).max(1) };
            // A cursor or a page kept from the time before saves a few looks.
            let ends = |at: u64| at < 4 || at + 12 >= looks;
            for at in (0..looks).filter(|&at| at % step == 0 || ends(at)) {
                let what = format!("{sql}: look {at} of {looks}, transaction {in_transaction}");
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
    if option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1") {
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
    if option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1") {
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

/// How often SQLite looks, in places other than between two opcodes (whose
/// looks a period of a billion of them leaves out). No time is measured:
/// each place has its own line, which fails without it. In a build without
/// the changes, on purpose, none is to look as often: it is one.
#[test]
fn each_place_looks() {
    let unchanged = option_env!("WASMKEEP_UPSTREAM_SQLITE") == Some("1");
    let mut c = Connection::open_in_memory().unwrap();
    c.execute_batch("PRAGMA temp_store = memory").unwrap();
    let looks = Arc::new(AtomicU64::new(0));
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
    let numbers = |n: u32| {
        format!("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n})")
    };
    let object = |key: &str| {
        let pairs = (0..500).map(|i| format!("\"{key}{i}\":1"));
        format!("{{{}}}", pairs.collect::<Vec<_>>().join(","))
    };
    c.execute_batch(&format!(
        "CREATE TABLE t (a, b);
         {} INSERT INTO t SELECT x * 7919 % 10007, printf('%.*c', 500, 'b') FROM c;
         CREATE TABLE big (v);
         INSERT INTO big VALUES (printf('%.*c', 1000000, 'a'));
         CREATE VIRTUAL TABLE f USING fts5(a);
         INSERT INTO f VALUES (replace(printf('%.*c', 1000, '~'), '~', 'a b '));
         CREATE TABLE j (a, b);
         INSERT INTO j VALUES ('{}', '{}');
         CREATE VIEW v0 AS SELECT a FROM t;",
        numbers(10_000),
        object("k"),
        object("m"),
    ))
    .unwrap();
    for i in 1..=9 {
        let below = i - 1;
        c.execute_batch(&format!(
            "CREATE VIEW v{i} AS SELECT x.a FROM v{below} x, v{below} y"
        ))
        .unwrap();
    }
    let many = |what: &str, n: usize| vec![what; n].join(", ");
    let billion = 1_000_000_000;
    let cases = [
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
    ];
    for (place, period, sql, at_least) in cases {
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
        assert_eq!(
            n >= at_least,
            !unchanged,
            "{place}: {n} looks, {at_least} asked, built unchanged: {unchanged}"
        );
    }
}
