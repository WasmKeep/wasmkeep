//! Whose values a workflow instance has: `conformance/schema/workflow-values.json`.
use super::*;

/// The rows about values, `None` without the record's table.
fn marks(db: &Db) -> Option<Vec<(String, i64)>> {
    db.tables()
        .contains(&"wasmkeep_schema".to_owned())
        .then(|| {
            let sql = "SELECT pattern, version FROM wasmkeep_schema \
                       WHERE pattern LIKE 'workflow.values.%' ORDER BY pattern";
            let mut s = db.0.prepare(sql).unwrap();
            s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        })
}

fn listed(j: &Json) -> Option<Vec<(String, i64)>> {
    let row = |r: &Json| {
        let r = r.as_array().unwrap();
        let version = i64::try_from(r[1].as_count().unwrap()).unwrap();
        (r[0].as_str().unwrap().to_owned(), version)
    };
    j.as_array().map(|rows| rows.iter().map(row).collect())
}

#[test]
fn an_instance_opens_only_with_the_sdk_of_its_values() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/schema/workflow-values.json"
    );
    let file = json::parse(&std::fs::read_to_string(path).unwrap()).unwrap();
    let cases = file.get("cases").and_then(Json::as_array).unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
        let name = case.get("name").and_then(Json::as_str).unwrap();
        let mut db = Db::new();
        db.create(&crate::workflow::PATTERN);
        if let Some(rows) = listed(case.get("before").unwrap()) {
            db.0.execute(RECORD, []).unwrap();
            for row in rows {
                let sql = "INSERT INTO wasmkeep_schema VALUES (?1, ?2)";
                db.0.execute(sql, row).unwrap();
            }
        }
        if case.get("instance") == Some(&Json::Bool(true)) {
            let sql = "INSERT INTO wasmkeep_wf (id, status, run_id, input, created_at, updated_at) \
                       VALUES (1, 'running', 'r', x'', 1, 1)";
            db.0.execute(sql, []).unwrap();
        }
        let (before, changes) = (marks(&db), db.changes());
        let result = workflow_values(&mut db);
        let want = case.get("rust").unwrap();
        if want.as_str() == Some("refuses") {
            let message = result.expect_err(name);
            assert!(message.contains("another name"), "{message}");
            assert_eq!((marks(&db), db.changes()), (before, changes), "{name}");
        } else {
            result.expect(name);
            assert_eq!(marks(&db), listed(want), "{name}");
            // The next start finds it as it should be, and writes nothing.
            let changes = db.changes();
            workflow_values(&mut db).expect(name);
            assert_eq!(db.changes(), changes, "{name}");
        }
    }
}

/// What a release before the mark does with a database that has one: it asks for the
/// record of its own pattern alone.
#[test]
fn an_sdk_from_before_the_mark_opens_a_marked_database() {
    let mut db = Db::new();
    ensure(&mut db, &crate::workflow::PATTERN).unwrap();
    db.create(&crate::workflow::PATTERN);
    workflow_values(&mut db).unwrap();
    let changes = db.changes();
    ensure(&mut db, &crate::workflow::PATTERN).unwrap();
    // 0.24 to 0.26 for Go, Python and C, beside a workflow of the same actor.
    let sql = "INSERT OR IGNORE INTO wasmkeep_schema VALUES ('workflow.handler',1)";
    db.0.execute(sql, []).unwrap();
    assert_eq!(db.changes(), changes + 1);
}
