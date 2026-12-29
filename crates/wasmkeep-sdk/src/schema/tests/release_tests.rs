//! The forms of a release that apps run (`conformance/schema/tables-0.25.0.json`)
//! against this SDK's: an app comes from there, and can go back.
//!
//! This reads the forms' CREATE statements. A column that an init adds with ALTER TABLE is
//! not in them, and SQLite takes one that is NOT NULL without a default as long as the table
//! is empty: what holds it is a test that runs the older statements on the new table, as
//! `queue::upgrade_tests` does.
use super::*;

/// A column as SQLite has it: name, type, whether an INSERT must give it, its
/// place in the primary key.
type Column = (String, String, bool, i64);

fn table_columns(db: &Db, table: &str) -> Vec<Column> {
    let sql = "SELECT name, type, \"notnull\" = 1 AND dflt_value IS NULL AND pk = 0, pk \
               FROM pragma_table_info(?1) ORDER BY cid";
    let mut s = db.0.prepare(sql).unwrap();
    s.query_map([table], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn list(j: &Json, key: &str) -> Vec<Json> {
    j.get(key).and_then(Json::as_array).unwrap().to_vec()
}

#[test]
fn a_form_of_the_same_version_only_gained_columns_that_0_25_0_can_leave_out() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/schema/tables-0.25.0.json"
    );
    let released = json::parse(&std::fs::read_to_string(path).unwrap()).unwrap();
    // The record itself never changes: SDKs write it by position.
    assert_eq!(released.get("record").and_then(Json::as_str), Some(RECORD));
    let mut held = 0;
    for form in list(&released, "patterns") {
        let name = form.get("pattern").and_then(Json::as_str).unwrap();
        let p = patterns().into_iter().find(|p| p.name == name);
        let p = p.unwrap_or_else(|| panic!("{name} is gone: an app may have its tables"));
        let version = form.get("version").and_then(Json::as_count).unwrap();
        if u64::try_from(p.version).unwrap() != version {
            // A new version, and so a migration with tests of its own.
            continue;
        }
        let (mut theirs, ours) = (Db::new(), Db::new());
        for ddl in list(&form, "tables") {
            theirs.0.execute(ddl.as_str().unwrap(), []).unwrap();
        }
        let mut tables = theirs.tables();
        tables.retain(|t| !t.starts_with("sqlite_"));
        let before: Vec<_> = tables.iter().map(|t| table_columns(&theirs, t)).collect();
        // This SDK opens them, and its statements leave them as they are: a
        // changed CREATE TABLE IF NOT EXISTS would do nothing here, unseen.
        let changes = theirs.changes();
        ensure(&mut theirs, p).unwrap();
        assert_eq!(theirs.changes(), changes);
        theirs.create(p);
        ours.create(p);
        for (table, old) in tables.iter().zip(before) {
            assert_eq!(table_columns(&theirs, table), old, "{table}");
            let new = table_columns(&ours, table);
            for column in &old {
                assert!(new.contains(column), "{table}: {column:?} in {new:?}");
            }
            for more in new.iter().filter(|c| !old.iter().any(|o| o.0 == c.0)) {
                assert!(!more.2, "{table}: 0.25.0 cannot insert without {more:?}");
            }
            held += 1;
        }
    }
    assert_eq!(held, 43);
}
