use super::*;
use crate::json::{self, Json};

mod release_tests;
mod values_tests;

/// Every pattern this SDK keeps tables for.
fn patterns() -> Vec<&'static Pattern> {
    vec![
        &crate::aggregate::node::PATTERN,
        &crate::db::PATTERN,
        &crate::directory::handler::PATTERN,
        &crate::directory::handler::NOTE_PATTERN,
        &crate::kv::shard::PATTERN,
        &crate::life::PATTERN,
        &crate::queue::store::PATTERN,
        &crate::broadcast::ROOM_PATTERN,
        &crate::broadcast::EDGE_PATTERN,
        &crate::broadcast::SCALE_PATTERN,
        &crate::shard::node::PATTERN,
        &crate::shard::KEEPER_PATTERN,
        &crate::shard::AUTO_PATTERN,
        &crate::shard::life::PATTERN,
        &crate::kv::MAPPED_PATTERN,
        &crate::workflow::PATTERN,
        &crate::workflow::steps::ENGINE,
        &crate::workflow::steps::HANDLER,
    ]
}

/// A database on rusqlite, counting its changes.
pub(crate) struct Db(rusqlite::Connection);

impl Db {
    pub(crate) fn new() -> Self {
        Self(rusqlite::Connection::open_in_memory().unwrap())
    }
    fn changes(&self) -> u64 {
        self.0.total_changes()
    }
    fn tables(&self) -> Vec<String> {
        let mut s = self
            .0
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        s.query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }
    /// The pattern's tables as the SDK creates them.
    fn create(&self, p: &Pattern) {
        for t in p.tables {
            self.0.execute(t.ddl, []).unwrap();
        }
    }
    fn record(&self, pattern: &str) -> Option<rusqlite::types::Value> {
        self.0
            .query_row(
                "SELECT version FROM wasmkeep_schema WHERE pattern = ?1",
                [pattern],
                |r| r.get(0),
            )
            .ok()
    }
}

fn param(v: &Value) -> rusqlite::types::Value {
    match v {
        Value::Integer(n) => (*n).into(),
        Value::Real(n) => (*n).into(),
        Value::Text(s) => s.clone().into(),
        Value::Blob(b) => b.clone().into(),
        Value::Null => rusqlite::types::Value::Null,
    }
}

impl Sql for Db {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<(), String> {
        self.0
            .execute(sql, rusqlite::params_from_iter(params.iter().map(param)))
            .map(drop)
            .map_err(|e| e.to_string())
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        let mut s = self.0.prepare(sql).map_err(|e| e.to_string())?;
        let n = s.column_count();
        let rows = s
            .query_map(rusqlite::params_from_iter(params.iter().map(param)), |r| {
                Ok((0..n)
                    .map(|i| match r.get_ref(i).unwrap() {
                        rusqlite::types::ValueRef::Integer(v) => Value::Integer(v),
                        rusqlite::types::ValueRef::Real(v) => Value::Real(v),
                        rusqlite::types::ValueRef::Text(v) => {
                            Value::Text(String::from_utf8(v.to_vec()).unwrap())
                        }
                        rusqlite::types::ValueRef::Blob(v) => Value::Blob(v.to_vec()),
                        rusqlite::types::ValueRef::Null => Value::Null,
                    })
                    .collect())
            })
            .map_err(|e| e.to_string())?;
        rows.collect::<Result<_, _>>().map_err(|e| e.to_string())
    }
}

fn fixture() -> Json {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/schema/patterns.json"
    );
    json::parse(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn columns(j: &Json) -> Vec<(String, String)> {
    j.as_array()
        .unwrap()
        .iter()
        .map(|c| {
            let c = c.as_array().unwrap();
            (
                c[0].as_str().unwrap().to_owned(),
                c[1].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

type Form = (String, u64, Vec<(String, Vec<(String, String)>)>);

/// The fixture's forms an SDK declares.
fn listed(f: &Json, sdk: &str) -> Vec<Form> {
    f.get("patterns")
        .and_then(Json::as_array)
        .unwrap()
        .iter()
        .filter(|p| {
            p.get("sdks")
                .and_then(Json::as_array)
                .unwrap()
                .iter()
                .any(|s| s.as_str() == Some(sdk))
        })
        .map(|p| {
            let tables = p
                .get("tables")
                .and_then(Json::as_array)
                .unwrap()
                .iter()
                .map(|t| {
                    (
                        t.get("table").and_then(Json::as_str).unwrap().to_owned(),
                        columns(t.get("columns").unwrap()),
                    )
                })
                .collect();
            (
                p.get("pattern").and_then(Json::as_str).unwrap().to_owned(),
                p.get("version").and_then(Json::as_count).unwrap(),
                tables,
            )
        })
        .collect()
}

fn declared(p: &Pattern) -> Form {
    (
        p.name.to_owned(),
        u64::try_from(p.version).unwrap(),
        p.tables
            .iter()
            .map(|t| {
                (
                    t.name.to_owned(),
                    t.columns
                        .iter()
                        .map(|(c, ty)| ((*c).to_owned(), (*ty).to_owned()))
                        .collect(),
                )
            })
            .collect(),
    )
}

/// The table `CREATE TABLE` statement for columns, as another SDK's form.
fn create_as(db: &Db, table: &str, cols: &[(String, String)]) {
    let cols: Vec<String> = cols.iter().map(|(c, t)| format!("{c} {t}")).collect();
    db.0.execute(&format!("CREATE TABLE {table} ({})", cols.join(",")), [])
        .unwrap();
}

#[test]
fn the_declared_forms_are_the_shared_fixtures() {
    let f = fixture();
    let mut ours: Vec<Form> = patterns().into_iter().map(declared).collect();
    let mut theirs = listed(&f, "rust");
    ours.sort();
    theirs.sort();
    assert_eq!(ours, theirs);
    let record = f.get("record").unwrap();
    let db = Db::new();
    db.0.execute(RECORD, []).unwrap();
    assert_eq!(
        record.get("table").and_then(Json::as_str),
        Some("wasmkeep_schema")
    );
    assert_eq!(
        table_info(&db, "wasmkeep_schema"),
        columns(record.get("columns").unwrap())
    );
}

fn table_info(db: &Db, table: &str) -> Vec<(String, String)> {
    let mut s =
        db.0.prepare("SELECT name, type FROM pragma_table_info(?1) ORDER BY cid")
            .unwrap();
    s.query_map([table], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[test]
fn each_statement_declares_its_listed_columns() {
    let db = Db::new();
    for p in patterns() {
        for t in p.tables {
            assert!(
                t.ddl
                    .starts_with(&format!("CREATE TABLE IF NOT EXISTS {}", t.name)),
                "{}",
                t.name
            );
            db.0.execute(t.ddl, []).unwrap();
            let want: Vec<(String, String)> = t
                .columns
                .iter()
                .map(|(c, ty)| ((*c).to_owned(), (*ty).to_owned()))
                .collect();
            assert_eq!(table_info(&db, t.name), want, "{}", t.name);
        }
    }
}

#[test]
fn a_database_of_0_14_0_opens_with_no_write() {
    // Every pattern's tables, with rows, and no record: what 0.14.0 left.
    let mut db = Db::new();
    for p in patterns() {
        db.create(p);
    }
    db.0.execute(
        "INSERT INTO wasmkeep_kv (key, value, version) VALUES (x'01', x'02', 1)",
        [],
    )
    .unwrap();
    let before = (db.changes(), db.tables());
    for p in patterns() {
        ensure(&mut db, p).unwrap();
    }
    assert_eq!((db.changes(), db.tables()), before);
    assert!(!before.1.iter().any(|t| t == "wasmkeep_schema"));
}

#[test]
fn a_new_database_records_each_form_once() {
    let mut db = Db::new();
    for p in patterns() {
        ensure(&mut db, p).unwrap();
        db.create(p);
        assert_eq!(
            db.record(p.name),
            Some(rusqlite::types::Value::Integer(p.version))
        );
    }
    // The next init reads only.
    let before = db.changes();
    for p in patterns() {
        ensure(&mut db, p).unwrap();
    }
    assert_eq!(db.changes(), before);
}

#[test]
fn a_record_left_by_another_pattern_does_not_stop_one_with_tables() {
    // Recorded patterns beside 0.14.0 tables of another: the latter still
    // has no row, and opens with no write.
    let mut db = Db::new();
    ensure(&mut db, &crate::kv::shard::PATTERN).unwrap();
    db.create(&crate::workflow::PATTERN);
    let before = db.changes();
    ensure(&mut db, &crate::workflow::PATTERN).unwrap();
    assert_eq!(db.changes(), before);
    assert_eq!(db.record("workflow"), None);
}

#[test]
fn a_later_form_is_refused() {
    for tables in [false, true] {
        let mut db = Db::new();
        let p = &crate::workflow::PATTERN;
        if tables {
            db.create(p);
        }
        db.0.execute(RECORD, []).unwrap();
        db.0.execute(
            "INSERT INTO wasmkeep_schema (pattern, version) VALUES ('workflow', 2)",
            [],
        )
        .unwrap();
        let before = db.changes();
        let e = ensure(&mut db, p).unwrap_err();
        assert!(
            e.contains("workflow") && e.contains("form 2") && e.contains("form 1 at most"),
            "{e}"
        );
        assert_eq!(db.changes(), before);
        // Another pattern is not concerned.
        ensure(&mut db, &crate::kv::shard::PATTERN).unwrap();
    }
}

#[test]
fn an_unreadable_form_is_refused() {
    // ('2' would be stored as the integer 2: the column's affinity.)
    for v in ["0", "-1", "'one'", "1.5", "x'01'"] {
        let mut db = Db::new();
        db.0.execute(RECORD, []).unwrap();
        db.0.execute(
            &format!("INSERT INTO wasmkeep_schema (pattern, version) VALUES ('kv', {v})"),
            [],
        )
        .unwrap();
        let e = ensure(&mut db, &crate::kv::shard::PATTERN).unwrap_err();
        assert!(e.contains("not one this SDK knows"), "{v}: {e}");
    }
}

#[test]
fn the_typescript_form_of_a_pushers_tables_is_refused() {
    // A pusher class first deployed with the TypeScript SDK, then with this
    // one: its state is text, which this SDK would read as no state.
    let f = fixture();
    let (_, _, tables) = listed(&f, "typescript-0.21")
        .into_iter()
        .find(|(p, _, _)| p == "room.scale")
        .unwrap();
    for (recorded, written) in [(false, true), (true, true), (false, false)] {
        let mut db = Db::new();
        for (t, cols) in &tables {
            create_as(&db, t, cols);
        }
        if written {
            db.0.execute(
                "INSERT INTO wasmkeep_room_scale (id, data) VALUES (1, '{}')",
                [],
            )
            .unwrap();
        }
        if recorded {
            db.0.execute(RECORD, []).unwrap();
            db.0.execute(
                "INSERT INTO wasmkeep_schema (pattern, version) VALUES ('room.scale', 1)",
                [],
            )
            .unwrap();
        }
        let e = ensure(&mut db, &crate::broadcast::SCALE_PATTERN).unwrap_err();
        assert!(
            e.contains("written by another SDK")
                && e.contains("wasmkeep_room_scale.data is declared TEXT"),
            "{e}"
        );
    }
    // Each form opens in its own SDK: the forms differ only in those two
    // columns, and every other pattern's are the same in both.
    let rust = listed(&f, "rust");
    let ts = [listed(&f, "typescript"), listed(&f, "typescript-0.21")].concat();
    for (p, _, tables) in &ts {
        if let Some((_, _, ours)) = rust.iter().find(|(q, _, _)| q == p) {
            let diff: Vec<_> = tables
                .iter()
                .zip(ours)
                .flat_map(|((t, a), (_, b))| {
                    a.iter()
                        .zip(b)
                        .filter(|(x, y)| x != y)
                        .map(move |(x, _)| format!("{t}.{}", x.0))
                })
                .collect();
            if p == "room.scale" {
                assert_eq!(diff, ["wasmkeep_room_scale.data", "wasmkeep_room_ops.args"]);
            } else {
                assert!(diff.is_empty(), "{p}: {diff:?}");
            }
        }
    }
}

#[test]
fn a_table_of_the_same_form_with_more_columns_opens() {
    // Only the columns this form declares are compared: a table an older
    // build created with fewer columns, or one with more, is the
    // pattern's own concern.
    let mut db = Db::new();
    db.0.execute(
        "CREATE TABLE wasmkeep_kv (key BLOB PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID",
        [],
    )
    .unwrap();
    db.0.execute(
        "CREATE TABLE wasmkeep_kv_meta (id INTEGER PRIMARY KEY, seq INTEGER NOT NULL, extra TEXT)",
        [],
    )
    .unwrap();
    let before = db.changes();
    ensure(&mut db, &crate::kv::shard::PATTERN).unwrap();
    assert_eq!(db.changes(), before);
}

/// A column that a later release added to a form, or will: the SDKs that do
/// not know it open the table, and write nothing.
#[test]
fn every_form_opens_with_columns_added_to_it() {
    let f = fixture();
    let mut added = vec![];
    for form in f.get("patterns").and_then(Json::as_array).unwrap() {
        let name = form.get("pattern").and_then(Json::as_str);
        let sdks = form.get("sdks").and_then(Json::as_array).unwrap();
        if !sdks.iter().any(|s| s.as_str() == Some("rust")) {
            continue;
        }
        let p = patterns().into_iter().find(|p| Some(p.name) == name);
        let p = p.unwrap();
        let mut db = Db::new();
        db.create(p);
        for t in form.get("tables").and_then(Json::as_array).unwrap() {
            let table = t.get("table").and_then(Json::as_str).unwrap();
            let mut more = t.get("added").map(columns).unwrap_or_default();
            added.extend(more.iter().map(|(c, _)| format!("{table}.{c}")));
            more.push(("of_a_later_release".into(), "INTEGER".into()));
            for (column, ty) in more {
                let sql =
                    format!("ALTER TABLE {table} ADD COLUMN {column} {ty} NOT NULL DEFAULT 0");
                db.0.execute(&sql, []).unwrap();
            }
        }
        let before = db.changes();
        ensure(&mut db, p).unwrap();
        assert_eq!(db.changes(), before);
    }
    assert_eq!(added, ["wasmkeep_queue.settled_attempt"]);
}

/// The next number of a pattern that counts, as it asks for it: by one while nobody puts
/// the actor back, past the clock once when somebody did, also when it was put back to
/// before it gave any, and again if the app's transaction took that back.
fn goes_past_the_clock_once(
    pattern: &Pattern,
    next: fn(&mut Db, Option<&str>, u64) -> i64,
    first: i64,
) {
    const NOW: u64 = 1_770_000_000_000;
    let new = || {
        let db = Db::new();
        db.create(pattern);
        db.create(&crate::life::PATTERN);
        db
    };
    let mut db = new();
    // A node that does not say it, then one that does.
    assert_eq!(next(&mut db, None, NOW), 1);
    for n in 2..=4 {
        assert_eq!(next(&mut db, Some("aa.0"), NOW), n);
    }
    for end in ["ROLLBACK", "COMMIT"] {
        db.exec("BEGIN", &[]).unwrap();
        for n in first..first + 2 {
            assert_eq!(next(&mut db, Some("aa.1"), NOW), n);
        }
        db.exec(end, &[]).unwrap();
    }
    assert_eq!(next(&mut db, Some("aa.1"), NOW), first + 2);
    // To before the first one: 1 was given, though nothing here says so.
    assert_eq!(next(&mut new(), Some("aa.1"), NOW), first);
}

#[test]
fn a_queue_that_was_put_back_goes_past_the_clock_once() {
    fn send(db: &mut Db, own: Option<&str>, now: u64) -> i64 {
        crate::queue::store::counts_on(db, own, now).unwrap();
        let sql = "INSERT INTO wasmkeep_queue (body, enqueued_at, visible_at) VALUES (x'', 0, 0)";
        db.0.execute(sql, []).unwrap();
        db.0.last_insert_rowid()
    }
    // SQLite gives the number after the highest.
    let first = 1_770_000_000_000_001;
    goes_past_the_clock_once(&crate::queue::store::PATTERN, send, first);
}

#[test]
fn a_node_of_a_tree_that_was_put_back_goes_past_the_clock_once() {
    // As `seal` numbers a batch.
    fn seal(db: &mut Db, own: Option<&str>, now: u64) -> i64 {
        crate::aggregate::node::counts_on(db, own, now).unwrap();
        let next = "SELECT next_seq FROM wasmkeep_aggregate_meta";
        let next: i64 = db.0.query_row(next, [], |r| r.get(0)).unwrap_or(1);
        let sql = "INSERT INTO wasmkeep_aggregate_meta (id,next_seq,confirm_wait,stats) VALUES (1,?1,0,x'') ON CONFLICT(id) DO UPDATE SET next_seq=?1";
        db.0.execute(sql, [next + 1]).unwrap();
        next
    }
    let first = 1_770_000_000_000_000;
    goes_past_the_clock_once(&crate::aggregate::node::PATTERN, seal, first);
}
