// Run the runner's history reads against SQLite, with the host's result cap.
use super::*;
use crate::schema::{Sql, tests::Db};
use std::cell::{Cell, RefCell};

thread_local! {
    static DB: RefCell<Db> = RefCell::new(Db::new());
    static READS: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn query(sql: &str, args: &[Value]) -> Result<crate::Rows, SqlError> {
    READS.set(READS.get() + 1);
    let values = DB.with_borrow_mut(|db| db.query(sql, args).unwrap());
    let mut bytes = 1024;
    for row in &values {
        bytes += 64 + 48 * row.len();
        for v in row {
            bytes += match v {
                Value::Text(t) => t.len(),
                Value::Blob(b) => b.len(),
                _ => 0,
            };
        }
    }
    assert!(
        bytes <= 16 * 1024 * 1024,
        "history exceeded the SQL result cap"
    );
    Ok(crate::Rows {
        columns: vec![],
        values,
    })
}

fn seed(n: i64, size: i64) {
    DB.with_borrow_mut(|db| {
        db.exec(PATTERN.tables[1].ddl, &[]).unwrap();
        for pos in 0..n {
            db.exec(
                "INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) \
                 VALUES (?, 'x','step','done',zeroblob(?))",
                &params![pos, size],
            )
            .unwrap();
        }
        db.exec(
            "INSERT INTO wasmkeep_wf_step(pos,name,kind,state,wake_at) \
             VALUES (?, 'approved','event','pending',123)",
            &params![n],
        )
        .unwrap();
    });
}

#[test]
fn replay_input_larger_than_the_new_limit() {
    let mut input = vec![0; MAX_INPUT + 128];
    for (i, part) in input.chunks_mut(PAGE as usize).enumerate() {
        part[0] = i as u8 + 1;
        *part.last_mut().unwrap() = i as u8 + 5;
    }
    DB.with_borrow_mut(|db| {
        db.exec(PATTERN.tables[0].ddl, &[]).unwrap();
        db.exec(
            "INSERT INTO wasmkeep_wf(id,status,run_id,input,created_at,updated_at) \
             VALUES (1,'running','a',?,1,1)",
            &params![input.clone()],
        )
        .unwrap();
    });
    let instance = load().unwrap().unwrap();
    assert_eq!(instance.input_len, input.len() as i64);
    assert!(read_input(instance.input_len).unwrap() == input);
}

#[test]
fn status_skips_large_results() {
    seed(17, 1024 * 1024);
    let s = status(&Instance {
        status: State::Waiting,
        unfinished_runs: 0,
        run_id: "a".into(),
        input_len: 0,
        output: None,
        error: None,
        finished_at: None,
    })
    .unwrap();
    assert_eq!(s.positions, 18);
    assert_eq!(s.wake_at, Some(123));
    assert_eq!(s.waiting_for, ["approved"]);
}

#[test]
fn replay_large_history() {
    seed(17, 1024 * 1024);
    let mut history = recorded(0).unwrap();
    for pos in 0..17 {
        history.advance(pos).unwrap();
        assert_eq!(
            history.steps[&pos].result.as_ref().unwrap().len(),
            1024 * 1024
        );
    }
    history.advance(17).unwrap();
    assert_eq!(history.steps[&17].name, "approved");
}

#[test]
fn small_history_is_batched() {
    seed(100, 16);
    assert_eq!(recorded(0).unwrap().steps.len(), 101);
    assert!(READS.get() <= 2);
}

#[test]
fn large_fields_keep_empty_events_and_old_timeouts_distinct() {
    let name = format!("{}é", "x".repeat(4 * 1024 * 1024 - 1));
    DB.with_borrow_mut(|db| {
        db.exec(PATTERN.tables[1].ddl, &[]).unwrap();
        for (pos, result) in [(0, Value::Blob(vec![])), (1, Value::Null)] {
            db.exec(
                "INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) \
                 VALUES (?,?,'event','done',?)",
                &params![pos, name.clone(), result],
            )
            .unwrap();
        }
    });
    let mut history = recorded(0).unwrap();
    assert_eq!(history.steps[&0].name, name);
    assert_eq!(history.steps[&0].result, Some(vec![]));
    history.advance(1).unwrap();
    assert_eq!(history.steps[&1].result, None);
}

#[test]
fn row_limit_keeps_the_next_position() {
    seed(1024, 16);
    let mut history = recorded(0).unwrap();
    for pos in 0..1024 {
        history.advance(pos).unwrap();
        assert_eq!(history.steps[&pos].name, "x");
    }
    history.advance(1024).unwrap();
    assert_eq!(history.steps[&1024].name, "approved");
    assert!(READS.get() <= 4);
}
