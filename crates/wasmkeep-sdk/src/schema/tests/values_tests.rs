//! The mark of whose values a workflow instance has, beside what other releases write.
//! The class does the rest: `workflow::store::values_tests`.
use super::*;

/// What a release before the mark does with a database that has one: it asks for the
/// record of its own pattern alone.
#[test]
fn an_sdk_from_before_the_mark_opens_a_marked_database() {
    let mut db = Db::new();
    ensure(&mut db, &crate::workflow::PATTERN).unwrap();
    db.create(&crate::workflow::PATTERN);
    mark_workflow_values(&mut db).unwrap();
    let changes = db.changes();
    ensure(&mut db, &crate::workflow::PATTERN).unwrap();
    // 0.24 to 0.26 for Go, Python and C, beside a workflow of the same actor.
    let sql = "INSERT OR IGNORE INTO wasmkeep_schema VALUES ('workflow.handler',1)";
    db.0.execute(sql, []).unwrap();
    assert_eq!(db.changes(), changes + 1);
}
