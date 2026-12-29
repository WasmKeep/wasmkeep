//! Whose values an instance has (`conformance/schema/workflow-values.json`), by
//! what the class does: its init, its answers and its runs.
use super::*;
use crate::json::{self, Json};
use crate::kv::test_store as db;
use crate::schema::RECORD;

const INSTANCE: &str = "INSERT INTO wasmkeep_wf (id, status, run_id, input, created_at, updated_at) \
                        VALUES (1, 'running', 'r', x'31', 1, 1)";

type Marks = Option<Vec<(String, i64)>>;

/// The rows about values, `None` without the record's table.
fn marks() -> Marks {
    let sql = "SELECT 1 FROM sqlite_master WHERE name = 'wasmkeep_schema'";
    if db::query(sql, &[]).unwrap().is_empty() {
        return None;
    }
    let sql = "SELECT pattern, version FROM wasmkeep_schema \
               WHERE pattern LIKE 'workflow.values.%' ORDER BY pattern";
    let rows = db::query(sql, &[]).unwrap().values;
    let row = |r: &Vec<Value>| (text(&r[0]).unwrap(), int(&r[1]));
    Some(rows.iter().map(row).collect())
}

fn listed(j: &Json) -> Marks {
    let row = |r: &Json| {
        let r = r.as_array().unwrap();
        let version = i64::try_from(r[1].as_count().unwrap()).unwrap();
        (r[0].as_str().unwrap().to_owned(), version)
    };
    j.as_array().map(|rows| rows.iter().map(row).collect())
}

fn changes() -> i64 {
    let rows = db::query("SELECT total_changes()", &[]).unwrap();
    int(&rows.values[0][0])
}

/// An actor with the tables, and the rows about values as given.
fn actor(before: &Marks, instance: bool) {
    db::delete_self();
    db::clear_alarm();
    for t in PATTERN.tables {
        db::exec(t.ddl, &[]).unwrap();
    }
    if let Some(rows) = before {
        db::exec(RECORD, &[]).unwrap();
        for (whose, version) in rows {
            let sql = "INSERT INTO wasmkeep_schema VALUES (?1, ?2)";
            db::exec(sql, &params![whose.as_str(), *version]).unwrap();
        }
    }
    if instance {
        db::exec(INSTANCE, &[]).unwrap();
    }
}

fn ask(line: &str) -> (u16, String) {
    let line = line.replace(' ', &format!(" {PREFIX}"));
    let (status, body) = answer(
        &Config::new(),
        &wire::Asked::test(&line, b"1"),
        |_: &str| true,
    );
    (status, String::from_utf8_lossy(&body).into_owned())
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
        let instance = case.get("instance") == Some(&Json::Bool(true));
        let before = listed(case.get("before").unwrap());
        let want = case.get("rust").unwrap();
        actor(&before, instance);
        let had = changes();
        // To open an actor writes nothing about values.
        let opened = init();
        assert_eq!((marks(), changes()), (before.clone(), had), "{name}");
        if want.as_str() != Some("refuses") {
            opened.expect(name);
            let first = ask("POST /start").0;
            assert_eq!((first, marks()), (200, listed(want)), "{name}");
            continue;
        }
        let refused = opened.expect_err(name).message;
        assert!(refused.contains("another name"), "{refused}");
        // The host starts a class without its init after a replacement of
        // the actor that was broken off: nothing is read or written then either.
        for line in [
            "POST /start",
            "GET /status",
            "POST /event?name=61",
            "POST /cancel",
        ] {
            let (status, said) = ask(line);
            assert!(status == 500 && said.contains(&refused), "{line}: {said}");
        }
        assert_eq!((marks(), changes()), (before.clone(), had), "{name}");
        on_alarm(&Config::new(), |_, _| panic!("{name}: it ran"));
        let runs = db::query("SELECT unfinished_runs FROM wasmkeep_wf", &[]).unwrap();
        assert_eq!((int(&runs.values[0][0]), marks()), (0, before), "{name}");
        // Not at once again: only another build can read it.
        let later = db::now_ms() + Config::new().backoff_max_ms;
        assert_eq!(db::get_alarm(), Some(later), "{name}");
    }
}

#[test]
fn the_mark_and_the_first_instance_are_one_durable_write() {
    db::delete_self();
    init().unwrap();
    assert_eq!(marks(), Some(vec![]));
    db::DURABLE.take();
    db::FAIL_COMMIT.set(true);
    assert_eq!(ask("POST /start").0, 500);
    assert!(load().is_err(), "the actor deletes itself without one");
    init().unwrap();
    assert_eq!(ask("POST /start").0, 200);
    let own = vec![("workflow.values.rust".to_owned(), 1)];
    assert_eq!(marks(), Some(own));
    let at = Some(db::now_ms());
    assert_eq!(db::DURABLE.take(), [("COMMIT".to_owned(), at)]);
}

/// 0.27 for one language opened the actor, and after a rollback 0.26 for the other
/// started an instance: nobody may take it for the first one's.
#[test]
fn an_instance_of_a_release_before_the_mark_is_nobodys() {
    db::delete_self();
    init().unwrap();
    db::exec(INSTANCE, &[]).unwrap();
    init().unwrap();
    assert_eq!(marks(), Some(vec![]));
    assert_eq!(ask("GET /status").0, 200);
    on_alarm(&Config::new(), |_, input| Ok(input.to_vec()));
    assert!(ask("GET /status").1.contains('1'));
}
