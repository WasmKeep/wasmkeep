// Run the runner's history reads against SQLite, with the host's result cap.
use super::*;
use crate::kv::test_store as db;
use std::cell::Cell;

thread_local! {
    static READS: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn query(sql: &str, args: &[Value]) -> Result<crate::Rows, SqlError> {
    READS.set(READS.get() + 1);
    let rows = db::query(sql, args)?;
    let mut bytes = 1024;
    for row in &rows.values {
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
    Ok(rows)
}
pub(super) fn own_name() -> String {
    "one".into()
}
pub(super) fn random(n: u64) -> Vec<u8> {
    vec![7; n as usize]
}

fn seed(n: i64, size: i64) {
    {
        db::exec(PATTERN.tables[1].ddl, &[]).unwrap();
        for pos in 0..n {
            db::exec(
                "INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) \
                 VALUES (?, 'x','step','done',zeroblob(?))",
                &params![pos, size],
            )
            .unwrap();
        }
        db::exec(
            "INSERT INTO wasmkeep_wf_step(pos,name,kind,state,wake_at) \
             VALUES (?, 'approved','event','pending',123)",
            &params![n],
        )
        .unwrap();
    }
}

#[test]
fn replay_input_larger_than_the_new_limit() {
    let mut input = vec![0; MAX_INPUT + 128];
    for (i, part) in input.chunks_mut(PAGE as usize).enumerate() {
        part[0] = i as u8 + 1;
        *part.last_mut().unwrap() = i as u8 + 5;
    }
    {
        db::exec(PATTERN.tables[0].ddl, &[]).unwrap();
        db::exec(
            "INSERT INTO wasmkeep_wf(id,status,run_id,input,created_at,updated_at) \
             VALUES (1,'running','a',?,1,1)",
            &params![input.clone()],
        )
        .unwrap();
    }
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
    {
        db::exec(PATTERN.tables[1].ddl, &[]).unwrap();
        for (pos, result) in [(0, Value::Blob(vec![])), (1, Value::Null)] {
            db::exec(
                "INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) \
                 VALUES (?,?,'event','done',?)",
                &params![pos, name.clone(), result],
            )
            .unwrap();
        }
    }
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

#[test]
fn finished_positions_replay_without_reading_the_clock() {
    init().unwrap();
    create(vec![], 1_000).unwrap();
    let attempts = Cell::new(0);
    let workflow = |wf: &mut Run, _: &[u8]| {
        let start = db::NOW.get();
        db::CLOCK_READS.set(0);
        for n in 0..32u64 {
            assert_eq!(
                wf.step("x", || {
                    db::NOW.set(db::NOW.get() + 1);
                    Ok(n)
                })?,
                n
            );
        }
        assert_eq!(db::CLOCK_READS.get(), if start == 1_000 { 32 } else { 0 });
        wf.sleep("pause", 100)?;
        assert_eq!(wf.wait_for_event("answer", 50)?, None);
        if start > 1_182 {
            assert_eq!(db::CLOCK_READS.get(), 0);
        }
        wf.step("retry", || {
            attempts.set(attempts.get() + 1);
            if attempts.get() == 1 {
                assert_eq!(db::get_alarm(), Some(2_182));
                db::NOW.set(1_200);
                return Err("again".into());
            }
            Ok(())
        })?;
        Ok(vec![])
    };
    for (now, wake) in [
        (1_000, 1_132),
        (1_131, 1_132),
        (1_132, 1_182),
        (1_182, 2_200),
        (2_199, 2_200),
    ] {
        db::NOW.set(now);
        run(&Config::new(), workflow).unwrap();
        assert_eq!(db::get_alarm(), Some(wake));
    }
    db::NOW.set(2_200);
    run(&Config::new(), workflow).unwrap();
    let rows = db::query(
        "SELECT next_attempt_at FROM wasmkeep_wf_step ORDER BY pos",
        &[],
    )
    .unwrap();
    for (n, row) in rows.values[..32].iter().enumerate() {
        assert_eq!(int(&row[0]), 2_000 + n as i64);
    }
    assert_eq!(attempts.get(), 2);
    assert_eq!(load().unwrap().unwrap().status, State::Completed);
}
