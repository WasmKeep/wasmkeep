//! How late can a guest SQL call return? Run the table with
//! `CARGO_NET_OFFLINE=true nice -n 15 cargo nextest run -p wasmkeep-storage --release --locked --test sql_questions --run-ignored only --no-capture`.
//!
//! ActorDb owns the progress handler. Probe it by moving the event CPU
//! limit through the work. This samples overruns, not every callback interval.
//! It includes binding, Look's 1 ms throttle and cleanup (in particular
//! freeing the remaining sorter records or rolling back an interrupted write).
//! Wall minus budget includes descheduling even before the CPU limit.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![cfg(any(target_os = "linux", target_os = "macos"))] // thread CPU clock in db.rs

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tempfile::TempDir;
use wasmkeep_storage::{ActorDb, SqlErrorKind, SqlValue as V, StateDir, Storage, StorageConfig};

fn open(dir: &TempDir, limit: Duration, cpu: &Arc<AtomicU64>) -> ActorDb {
    let mut config = StorageConfig::new(dir.path());
    assert!(limit <= config.max_sql_cpu_per_event);
    config.max_sql_cpu_per_event = limit;
    let state = StateDir {
        dir: "actors/t".into(),
        scratch: ".deleting".into(),
        tenant: "t".into(),
    };
    Storage::new(config, state)
        .with_sql_counter(Arc::clone(cpu))
        .open("c", "a")
        .unwrap()
}

fn setup(dir: &TempDir) -> ActorDb {
    open(
        dir,
        StorageConfig::new(dir.path()).max_sql_cpu_per_event,
        &Arc::default(),
    )
}

#[derive(Default)]
struct Worst {
    cpu: Duration,
    wall: Duration,
    stopped: usize,
    late_success: usize,
}

// A fresh event for every sample. BEGIN keeps even a successful write
// reversible. Deduct its charge and leave end_event's rollback outside.
fn probe(
    dir: &TempDir,
    name: &str,
    site: &str,
    size: &str,
    sql: &str,
    params: &[V],
    budgets_ms: [u64; 5],
) -> Worst {
    let mut worst = Worst::default();
    for ms in budgets_ms {
        let limit = Duration::from_millis(ms);
        let charged = Arc::new(AtomicU64::new(0));
        let mut db = open(dir, limit, &charged);
        let read = sql.starts_with("SELECT") || sql.starts_with("PRAGMA");
        if !read && sql != "VACUUM" {
            db.exec("BEGIN", &[]).unwrap();
        }
        let cpu = || Duration::from_nanos(charged.load(Ordering::Relaxed));
        let before = cpu();
        assert!(before < limit);
        let left = limit - before;
        let start = Instant::now();
        let result = if read {
            db.query(sql, params).map(drop)
        } else {
            db.exec(sql, params).map(drop)
        };
        let wall = start.elapsed();
        let used = cpu() - before;
        if !read && sql != "VACUUM" && result.is_ok() {
            assert!(db.in_transaction(), "{name} escaped BEGIN");
        }
        db.end_event().unwrap();
        if sql == "VACUUM" {
            assert_eq!(result.unwrap_err().kind, SqlErrorKind::NotAllowed);
            continue;
        }
        match result {
            Ok(()) => worst.late_success += usize::from(used > left),
            Err(e) if e.kind == SqlErrorKind::QuotaExceeded && e.message.contains("CPU") => {
                assert!(used >= left);
                worst.stopped += 1;
            }
            Err(e) => panic!("{name} at {ms} ms: {e}"),
        }
        worst.cpu = worst.cpu.max(used.saturating_sub(left));
        worst.wall = worst.wall.max(wall.saturating_sub(left));
    }
    if sql == "VACUUM" {
        println!("{name:18} refused on all five attempts   {site}");
    } else {
        println!(
            "{name:18} {size:19} {:8.2} {:8.2}   {}   {}   {budgets_ms:?}   {site}",
            worst.cpu.as_secs_f64() * 1000.,
            worst.wall.as_secs_f64() * 1000.,
            worst.stopped,
            worst.late_success
        );
    }
    worst
}

const SEARCH: [(&str, &str, &str); 2] = [
    (
        "instr",
        "guest_functions.rs:402 instr",
        "SELECT instr(?1, ?2)",
    ),
    (
        "replace",
        "guest_functions.rs:435 replace",
        "SELECT octet_length(replace(?1, ?2, 'x'))",
    ),
];

fn near_miss(bytes: usize) -> [V; 2] {
    [V::Text("a".repeat(bytes)), V::Text("a".repeat(65535) + "b")]
}

#[test]
fn long_searches_check_the_event_budget() {
    let dir = tempfile::tempdir().unwrap();
    let args = near_miss(1 << 20);
    for (name, site, sql) in SEARCH {
        let worst = probe(&dir, name, site, "1 MiB / 64 KiB", sql, &args, [2; 5]);
        assert_eq!(worst.stopped, 5, "{name}");
        assert!(
            worst.cpu < Duration::from_millis(100),
            "{name}: {:?}",
            worst.cpu
        );
    }
}

const JOIN: &str = "SELECT count(*) FROM small a CROSS JOIN small b ON b.k=a.k WHERE a.rowid<=16";
const GIANT: &str = "SELECT sum(k) FROM (SELECT k FROM small WHERE rowid<=48
                     ORDER BY (?1 || k) COLLATE NOCASE)";

fn fill_wide(db: &mut ActorDb, batches: std::ops::Range<i64>) {
    for i in batches {
        let n = db
            .exec(
                "INSERT INTO wide SELECT k, printf('%03072d',k) FROM small
                 WHERE rowid>?1 AND rowid<=?1+8192",
                &[V::Integer(i * 8192)],
            )
            .unwrap();
        assert_eq!(n, 8192);
        db.end_event().unwrap();
    }
}

fn tables(dir: &TempDir) {
    let mut db = setup(dir);
    db.exec("CREATE TABLE small(k INTEGER)", &[]).unwrap();
    db.exec("CREATE TABLE wide(k INTEGER, v TEXT)", &[])
        .unwrap();
    // Build in events under the normal limits, with no index on k or v.
    for i in 0..10 {
        let n = db
            .exec(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000)
                 INSERT INTO small SELECT ((?1+i)*7919)%1000003 FROM n",
                &[V::Integer(i * 100000)],
            )
            .unwrap();
        assert_eq!(n, 100000);
        db.end_event().unwrap();
    }
    fill_wide(&mut db, 0..8);
    // Check the plan, not just whether the query returns a count.
    for (sql, params, expected) in [
        (JOIN, &[][..], "OpenAutoindex"),
        (GIANT, &[V::Text("a".into())][..], "SorterSort"),
        ("DELETE FROM wide", &[][..], "Clear"),
    ] {
        let plan = db.query(&format!("EXPLAIN {sql}"), params).unwrap();
        assert!(
            plan.values.iter().any(|r| r[1] == V::Text(expected.into())),
            "{sql}: {expected}"
        );
    }
}

fn rows(dir: &TempDir, max: usize) {
    tables(dir);
    let many = [80, 140, 200, 280, 360];
    let early = [2, 4, 8, 12, 20];
    for (name, site, sql, budgets) in [
        (
            "ORDER BY",
            "vdbeSorterMerge:107903",
            "SELECT sum(k) FROM (SELECT k FROM small ORDER BY k)",
            many,
        ),
        (
            "DISTINCT",
            "sqlite3BtreeIndexMoveto:78795",
            "SELECT count(*) FROM (SELECT DISTINCT k FROM small)",
            many,
        ),
        (
            "GROUP BY",
            "vdbeSorterMerge:107903",
            "SELECT count(*) FROM (SELECT k FROM small GROUP BY k)",
            many,
        ),
        (
            "window",
            "vdbeSorterMerge:107903",
            "SELECT sum(n) FROM (SELECT row_number() OVER (ORDER BY k) n FROM small)",
            many,
        ),
        ("automatic index", "OP_IdxInsert:102998", JOIN, many),
        (
            "CREATE INDEX",
            "vdbeSorterMerge:107903",
            "CREATE INDEX idx ON small(k)",
            many,
        ),
        (
            "UPDATE",
            "sqlite3BtreeInsert:82168",
            "UPDATE small SET k=k+1",
            [10, 30, 50, 70, 90],
        ),
    ] {
        probe(dir, name, site, "1M integers", sql, &[], budgets);
    }
    // A cut in a merge also pays for freeing the unsent records.
    probe(
        dir,
        "ORDER BY 4M",
        "vdbeSorterRecordFree:107585",
        "4M integers",
        "SELECT sum(k) FROM (SELECT k FROM small CROSS JOIN (VALUES(1),(2),(3),(4)) ORDER BY k)",
        &[],
        [320, 430, 540, 650, 760],
    );
    probe(
        dir,
        "ORDER BY wide",
        "vdbeSorterMerge:107903",
        "65536 x 3 KiB",
        "SELECT sum(k) FROM (SELECT k FROM wide ORDER BY v COLLATE NOCASE)",
        &[],
        [150, 250, 350, 450, 550],
    );
    // One 4 KiB page per wide row. Leave space in the 1 GiB database
    // for the small table, internal pages and FTS.
    fill_wide(&mut setup(dir), 8..30);
    for (name, site, sql) in [
        ("DELETE", "clearDatabasePage:82979", "DELETE FROM wide"),
        ("DROP TABLE", "clearDatabasePage:82979", "DROP TABLE wide"),
        (
            "integrity_check",
            "checkTreePage:83631",
            "PRAGMA integrity_check",
        ),
        ("VACUUM", "sqlite3RunVacuum:162315", "VACUUM"),
    ] {
        probe(dir, name, site, "245760 x 3 KiB", sql, &[], early);
    }
    // Each comparison reads 16 MiB, and stops.rs checks before each.
    // Leave room in a record for k, the header and the decimal suffix.
    probe(
        dir,
        "ORDER BY giant",
        "vdbeSorterMerge:107903 / sqlite3_strnicmp:37277",
        "48 x ~16 MiB",
        GIANT,
        &[V::Text("a".repeat(max - 64))],
        [350, 500, 650, 800, 950],
    );
}

fn values(dir: &TempDir, max: usize) {
    let early = [1, 2, 4, 8, 12];
    let search = near_miss(max);
    for (name, site, sql) in SEARCH {
        probe(dir, name, site, "16 MiB / 64 KiB", sql, &search, early);
    }
    let text = &search[..1];
    for (name, site, sql) in [
        (
            "compare",
            "nocaseCollatingFunc:189467",
            "SELECT ?1 = ?1 COLLATE NOCASE",
        ),
        ("substr", "substrFunc:134611", "SELECT substr(?1, -1, 1)"),
        (
            "trim",
            "guest_functions.rs:487 trim",
            "SELECT octet_length(trim(?1,?1))",
        ),
        (
            "ltrim",
            "guest_functions.rs:487 trim",
            "SELECT octet_length(ltrim(?1,?1))",
        ),
        (
            "rtrim",
            "guest_functions.rs:487 trim",
            "SELECT octet_length(rtrim(?1,?1))",
        ),
        (
            "unhex",
            "guest_functions.rs:941 unhex",
            "SELECT octet_length(unhex(?1,''))",
        ),
        (
            "replace all",
            "guest_functions.rs:435 replace",
            "SELECT octet_length(replace(?1,'a','b'))",
        ),
    ] {
        probe(dir, name, site, "16 MiB", sql, text, early);
    }
    // A full comparison for each argument.
    let args = ["?1"; 15].join(",");
    probe(
        dir,
        "max NOCASE",
        "minmaxFunc:134312",
        "16 x 16 MiB",
        &format!("SELECT octet_length(max(?1 COLLATE NOCASE,{args}))"),
        text,
        early,
    );
    for (name, sql, pattern) in [
        ("LIKE", "SELECT ?1 LIKE ?2", '%'),
        ("LIKE ESCAPE", "SELECT ?1 LIKE ?2 ESCAPE '!'", '%'),
        ("GLOB", "SELECT ?1 GLOB ?2", '*'),
    ] {
        let p = format!("{pattern}{}b", "a".repeat(49998));
        probe(
            dir,
            name,
            "guest_functions.rs:680 pattern_compare",
            "16 MiB / 50000 B",
            sql,
            &[text[0].clone(), V::Text(p)],
            [5, 10, 20, 30, 40],
        );
    }
    probe(
        dir,
        "hex",
        "hexFunc:135606",
        "8 MiB - 1",
        "SELECT octet_length(hex(?1))",
        &[V::Blob(vec![0; max / 2 - 1])],
        early,
    );
    probe(
        dir,
        "quote",
        "sqlite3_str_vappendf:33726",
        "16 MiB - 4",
        "SELECT octet_length(quote(?1))",
        &[V::Text("a".repeat(max - 4))],
        early,
    );
    probe(
        dir,
        "group_concat",
        "groupConcatStep:136469",
        "2 x (8 MiB - 1 B)",
        "SELECT octet_length(group_concat(?1,'')) FROM (VALUES(1),(2))",
        &[V::Text("a".repeat(max / 2 - 1))],
        early,
    );
}

fn documents(dir: &TempDir, max: usize) {
    let early = [2, 5, 10, 15, 20];
    let array = [V::Text(format!("[{}0]", "0,".repeat(max / 2 - 8)))];
    for (name, site, sql) in [
        (
            "json_valid",
            "jsonTranslateTextToBlob:215354",
            "SELECT json_valid(?1)",
        ),
        (
            "json",
            "jsonTranslateBlobToText:216133",
            "SELECT octet_length(json(?1))",
        ),
        (
            "jsonb",
            "jsonTranslateTextToBlob:215354",
            "SELECT octet_length(jsonb(?1))",
        ),
        (
            "json_array_length",
            "jsonbArrayCount:216477",
            "SELECT json_array_length(?1)",
        ),
        (
            "json_extract",
            "jsonLookupStep:216922",
            "SELECT json_extract(?1,'$[#-1]')",
        ),
        (
            "json_type",
            "jsonLookupStep:216922",
            "SELECT json_type(?1,'$[#-1]')",
        ),
        (
            "json_insert",
            "jsonInsertIntoBlob:217477",
            "SELECT octet_length(json_insert(?1,'$[#]',1))",
        ),
        (
            "json_replace",
            "jsonInsertIntoBlob:217477",
            "SELECT octet_length(json_replace(?1,'$[#-1]',1))",
        ),
        (
            "json_set",
            "jsonInsertIntoBlob:217477",
            "SELECT octet_length(json_set(?1,'$[#-1]',1))",
        ),
        (
            "json_remove",
            "jsonRemoveFunc:218412",
            "SELECT octet_length(json_remove(?1,'$[#-1]'))",
        ),
        (
            "json_each",
            "jsonEachFilter:219479",
            "SELECT count(*) FROM json_each(?1)",
        ),
        (
            "json_tree",
            "jsonEachFilter:219479",
            "SELECT count(*) FROM json_tree(?1)",
        ),
    ] {
        probe(dir, name, site, "~16 MiB array", sql, &array, early);
    }
    // Each negative index counts the array and then traverses it again.
    let paths = ["'$[#-1]'"; 15].join(",");
    probe(
        dir,
        "extract 15 paths",
        "jsonExtractFunc:218016",
        "~16 MiB array",
        &format!("SELECT json_extract(?1,{paths})"),
        &array,
        early,
    );
    // SQLite JSONB array (0xeb, four-byte payload size, one byte per
    // null). Check the encoding through the guest before timing lookups.
    let mut dense = vec![0; max];
    dense[0] = 0xeb;
    dense[1..5].copy_from_slice(&u32::try_from(max - 5).unwrap().to_be_bytes());
    let binary = [V::Blob(dense)];
    assert_eq!(
        setup(dir)
            .query("SELECT json_valid(?1,8)", &binary)
            .unwrap()
            .values,
        [[V::Integer(1)]]
    );
    probe(
        dir,
        "JSONB 15 paths",
        "jsonExtractFunc:218016",
        "16 MiB of nulls",
        &format!("SELECT json_extract(?1,{paths})"),
        &binary,
        early,
    );

    // VColumn renders the whole subtree again at every level, and
    // count(value) forces the render without returning a huge result.
    let nested = format!(
        "{}{}0{}",
        "[".repeat(64),
        "0,".repeat(max / 2 - 80),
        "]".repeat(64)
    );
    let nested = [V::Text(nested)];
    let default_ms = u64::try_from(
        StorageConfig::new(dir.path())
            .max_sql_cpu_per_event
            .as_millis(),
    )
    .unwrap();
    for (name, cuts) in [
        ("json_tree value", early),
        ("tree default CPU", [default_ms; 5]),
    ] {
        probe(
            dir,
            name,
            "jsonEachColumn:219305 / jsonTranslateBlobToText:216133",
            "~16 MiB depth 64",
            "SELECT count(value) FROM json_tree(?1)",
            &nested,
            cuts,
        );
    }
    let object = format!("{{{}\"b\":1}}", "\"a\":0,".repeat((max - 8) / 6));
    probe(
        dir,
        "json_patch",
        "jsonMergePatch:218181",
        "~16 MiB object",
        "SELECT octet_length(json_patch(?1,'{\"b\":2}'))",
        &[V::Text(object)],
        [5, 30, 50, 65, 80],
    );

    // The tokenization loop runs inside the virtual table's xUpdate.
    let mut db = setup(dir);
    db.exec("CREATE VIRTUAL TABLE ft USING fts5(v)", &[])
        .unwrap();
    drop(db);
    probe(
        dir,
        "FTS5 insert",
        "fts5UnicodeTokenize:267737",
        "~16 MiB / 8M words",
        "INSERT INTO ft VALUES(?1)",
        &[V::Text("a ".repeat(max / 2 - 32))],
        [10, 20, 30, 40, 50],
    );
}

/// More of what SQLite does in one step: nothing here had been asked about.
fn others(dir: &TempDir, max: usize) {
    let early = [5, 20, 40, 60, 90];
    let late = [150, 300, 500, 700, 900];
    let all = |what: &str, n: usize| vec![what; n].join(",");
    let a = [V::Text("a".repeat(max - 64))];
    let digits = [V::Text("1".repeat(max - 8))];
    let mut db = setup(dir);
    db.exec("CREATE TABLE big(v)", &[]).unwrap();
    db.exec("CREATE TABLE copy(v)", &[]).unwrap();
    for _ in 0..12 {
        db.exec("INSERT INTO big VALUES(?1)", &a).unwrap();
        db.end_event().unwrap();
    }
    drop(db);
    let run = |name: &str, sql: &str, args: &[V], budgets| {
        probe(dir, name, "", "16 MiB values", sql, args, budgets);
    };
    for (name, sql) in [
        ("GROUP BY giant", "GROUP BY (?1||k) COLLATE NOCASE"),
        (
            "ORDER BY in files",
            "ORDER BY (?1||k) COLLATE NOCASE LIMIT -1 OFFSET 1",
        ),
    ] {
        let sql = format!("SELECT count(*) FROM (SELECT 1 FROM small WHERE rowid<=48 {sql})");
        run(name, &sql, &a, early);
        run(name, &sql, &a, late);
    }
    let distinct = "SELECT count(DISTINCT (?1||k) COLLATE NOCASE) FROM small WHERE rowid<=48";
    run("DISTINCT giant", distinct, &a, late);
    run(
        "INSERT SELECT",
        "INSERT INTO copy SELECT v FROM big",
        &[],
        early,
    );
    run(
        "UPDATE to short",
        "UPDATE big SET v='x'",
        &[],
        [2, 5, 10, 15, 20],
    );
    run(
        "DELETE one by one",
        "DELETE FROM big WHERE rowid>0",
        &[],
        [2, 5, 10, 15, 20],
    );
    for (name, one, between) in [
        ("arithmetic", "?1", "%"),
        ("bits", "?1", "|"),
        ("truth", "?1", " AND "),
        ("CAST", "CAST(?1 AS REAL)", "+"),
    ] {
        let sql = format!("SELECT {}", vec![one; 90].join(between));
        run(name, &sql, &digits, early);
    }
    run(
        "sum",
        "SELECT sum(?1) FROM small WHERE rowid<100",
        &digits,
        early,
    );
    let args = all("?1", 90);
    let d = "%d".repeat(90);
    run(
        "printf numbers",
        &format!("SELECT printf('{d}',{args})"),
        &digits,
        early,
    );
    let formats = [V::Text("%d".repeat(max / 2 - 8))];
    run("printf", "SELECT octet_length(printf(?1))", &formats, early);
    let controls = [V::Text("\u{1}".repeat(max / 6 - 8))];
    run(
        "json_quote",
        "SELECT octet_length(json_quote(?1))",
        &controls,
        [1, 2, 4, 8, 12],
    );
    // A lookup for each dot of the root's path, each of which reads the path.
    let dots = ".".repeat(65536);
    let root = [
        V::Text(format!("{{\"{dots}\":{{\"a\":1}}}}")),
        V::Text(format!("$.\"{dots}\"")),
    ];
    let sql = "SELECT octet_length(path) FROM json_tree(?1,?2)";
    probe(dir, "json_tree path", "", "64 KiB path", sql, &root, early);

    // Words that are all different: millions in a hash table, then sorted.
    let mut words = String::with_capacity(max);
    for i in 0_u32.. {
        let word = format!("{:x} ", i.wrapping_mul(2_654_435_761) >> 4);
        if words.len() + word.len() > max - 64 {
            break;
        }
        words.push_str(&word);
    }
    let words = [V::Text(words)];
    let mut db = setup(dir);
    for fts in ["fts5", "fts4"] {
        db.exec(
            &format!("CREATE VIRTUAL TABLE {fts}_words USING {fts}(v)"),
            &[],
        )
        .unwrap();
        db.end_event().unwrap();
    }
    drop(db);
    for fts in ["fts5", "fts4"] {
        let sql = format!("INSERT INTO {fts}_words VALUES(?1),('a')");
        run(&format!("{fts} words"), &sql, &words, early);
        run(
            &format!("{fts} words"),
            &sql,
            &words,
            [200, 500, 900, 1300, 1900],
        );
    }

    // Search text as long as a visitor may send, and one row of one word.
    let mut db = setup(dir);
    let row = [V::Text("a ".repeat(max / 2 - 64))];
    for fts in ["fts5", "fts4"] {
        db.exec(
            &format!("CREATE VIRTUAL TABLE {fts}_row USING {fts}(v)"),
            &[],
        )
        .unwrap();
        db.exec(&format!("INSERT INTO {fts}_row VALUES(?1)"), &row)
            .unwrap();
        db.end_event().unwrap();
    }
    drop(db);
    let phrase = format!("\"{}\"", "a ".repeat(2000));
    for (name, fts, text) in [
        ("words", "fts5", "a ".repeat(80_000)),
        ("OR", "fts5", format!("{}a", "a OR ".repeat(80_000))),
        ("phrase", "fts5", phrase.clone()),
        ("phrase", "fts4", phrase),
    ] {
        let sql = format!("SELECT count(*) FROM {fts}_row WHERE {fts}_row MATCH ?1");
        let size = format!("{} kB of text", text.len() / 1000);
        let name = format!("{fts} MATCH {name}");
        probe(dir, &name, "", &size, &sql, &[V::Text(text)], early);
    }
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

/// What a guest meets: a long write and a long function of its event end as
/// any statement over its budget, the rows are all there, and the actor goes on.
#[test]
fn one_long_step_ends_with_the_event_budget() {
    if as_published() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    db.exec("CREATE TABLE wide(k INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    let fill = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<30000)
                INSERT INTO wide SELECT i, printf('%03072d',i) FROM n";
    db.exec(fill, &[]).unwrap();
    db.end_event().unwrap();
    drop(db);
    let array = V::Text(format!("[{}0]", "0,".repeat(4 << 20)));
    let none: &[V] = &[];
    for (sql, args) in [
        ("DELETE FROM wide", none),
        ("DROP TABLE wide", none),
        ("SELECT json(?1)", std::slice::from_ref(&array)),
        (
            "SELECT json_type(?1,'$[#-1]')",
            std::slice::from_ref(&array),
        ),
    ] {
        let mut db = open(&dir, Duration::from_millis(3), &Arc::default());
        let err = match sql.starts_with("SELECT") {
            true => db.query(sql, args).map(drop),
            false => db.exec(sql, args).map(drop),
        }
        .expect_err(sql);
        assert_eq!(err.kind, SqlErrorKind::QuotaExceeded, "{sql}: {err}");
        assert!(err.message.contains("CPU"), "{sql}: {err}");
        db.end_event().unwrap();
        drop(db);
        let mut db = setup(&dir);
        let rows = db
            .query("SELECT count(*), sum(k), sum(length(v)) FROM wide", &[])
            .unwrap();
        let n = 30000;
        let want = [n, n * (n + 1) / 2, n * 3072].map(V::Integer);
        assert_eq!(rows.values, [want], "{sql}");
        let whole = db.query("PRAGMA integrity_check", &[]).unwrap();
        assert_eq!(whole.values, [[V::Text("ok".into())]], "{sql}");
    }
}

#[test]
#[ignore = "five CPU cuts per case, run alone in release mode"]
fn sql_questions_others() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    db.exec("CREATE TABLE small(k INTEGER)", &[]).unwrap();
    let fill = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100)
                INSERT INTO small SELECT i FROM n";
    db.exec(fill, &[]).unwrap();
    db.end_event().unwrap();
    drop(db);
    println!(
        "case               input                 CPU ms  wall ms  cut late  event CPU limits (ms)"
    );
    others(&dir, StorageConfig::new(dir.path()).max_value_bytes);
}

#[test]
#[ignore = "five CPU cuts per case, run alone in release mode"]
fn sql_questions() {
    let dir = tempfile::tempdir().unwrap();
    let config = StorageConfig::new(dir.path());
    println!(
        "{:?}, {config:?}",
        wasmkeep_storage::check_sqlite().unwrap()
    );
    println!("Worst overrun of five. cut = CPU interruptions, late = successes past budget.");
    println!("Sites refer to unpatched sqlite3.c 3.54.1 unless a Rust file is named.");
    println!(
        "case               input                 CPU ms  wall ms  cut late  event CPU limits (ms)   site"
    );
    rows(&dir, config.max_value_bytes);
    values(&dir, config.max_value_bytes);
    documents(&dir, config.max_value_bytes);
}
