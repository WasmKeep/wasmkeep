// The same transactions and alarm handler as the component. SQLite
// holds the alarm too. Only the clock, the host calls and the cuts differ.
use super::*;
use rusqlite::{Connection, params_from_iter, types::Value as Sql};
use std::collections::{BTreeMap, BTreeSet};

struct Model {
    db: Connection,
    now: i64,
    cut: Option<usize>,
    boundary: usize,
    calls: Vec<(String, Run)>,
    effects: BTreeSet<[u8; 32]>,
    reply: Answer,
    elapsed: i64,
}

fn param(value: &Value) -> Sql {
    match value {
        Value::Integer(i) => Sql::Integer(*i),
        Value::Text(s) => Sql::Text(s.clone()),
        Value::Blob(b) => Sql::Blob(b.clone()),
        Value::Null => Sql::Null,
        _ => unreachable!(),
    }
}

impl Db for Model {
    fn exec(&mut self, sql: &str, args: &[Value]) -> Result<u64, String> {
        self.db
            .execute(sql, params_from_iter(args.iter().map(param)))
            .map(|n| n as u64)
            .map_err(|e| e.to_string())
    }
    fn exec_durable(&mut self, sql: &str, args: &[Value]) -> Result<u64, String> {
        self.point()?;
        let n = self.exec(sql, args)?;
        self.point()?;
        Ok(n)
    }
    fn query(&mut self, sql: &str, args: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        let mut stmt = self.db.prepare_cached(sql).unwrap();
        let cols = stmt.column_count();
        let rows = stmt
            .query_map(params_from_iter(args.iter().map(param)), |r| {
                Ok((0..cols)
                    .map(|i| match r.get::<_, Sql>(i).unwrap() {
                        Sql::Integer(n) => Value::Integer(n),
                        Sql::Text(s) => Value::Text(s),
                        Sql::Blob(b) => Value::Blob(b),
                        Sql::Null => Value::Null,
                        _ => unreachable!(),
                    })
                    .collect())
            })
            .unwrap();
        Ok(rows.map(Result::unwrap).collect())
    }
    fn flush(&mut self) -> Result<(), String> {
        unreachable!()
    }
}

impl Model {
    fn new() -> Self {
        let mut m = Self {
            db: Connection::open_in_memory().unwrap(),
            now: 0,
            cut: None,
            boundary: 0,
            calls: Vec::new(),
            effects: BTreeSet::new(),
            reply: Answer::Status(204),
            elapsed: 0,
        };
        m.db.execute_batch("CREATE TABLE alarm(at INTEGER); INSERT INTO alarm VALUES(NULL)")
            .unwrap();
        init(&mut m).unwrap();
        m
    }
    fn point(&mut self) -> Result<(), String> {
        self.boundary += 1;
        if self.cut == Some(self.boundary) {
            return Err("power lost".into());
        }
        Ok(())
    }
    fn alarm(&self) -> Option<i64> {
        self.db
            .query_row("SELECT at FROM alarm", [], |row| row.get(0))
            .unwrap()
    }
    fn apply(&mut self, seq: u64, jobs: &BTreeMap<String, Job>) -> Result<String, String> {
        self.ask("apply", &apply_body("news", seq, jobs, &BTreeMap::new()))
    }
    fn ask(&mut self, op: &str, body: &[u8]) -> Result<String, String> {
        control(self, "acme", op, body)
    }
    fn wake(&mut self) -> Result<(), String> {
        fire(self, "acme")
    }
}

impl Env for Model {
    fn now(&self) -> i64 {
        self.now
    }
    fn arm(&mut self, at: Option<i64>) -> Result<(), String> {
        assert!(!self.db.is_autocommit());
        self.exec("UPDATE alarm SET at=?", &[at.into()]).map(drop)
    }
    fn post(&mut self, name: &str, run: Run, job: &Job) -> Result<Answer, String> {
        assert!(self.db.is_autocommit());
        assert!(self.alarm().is_some());
        let row = load(self, "acme", "news", name)?.unwrap();
        assert_eq!(row.state.active(), Some(run));
        assert_eq!(row.state.revision, run.revision);
        assert_eq!(&row.job, job);
        assert_eq!(row.state.step(self.now, Event::Wake).1, Action::Idle);
        self.calls.push((name.into(), run));
        self.point()?;
        self.effects.insert(run.id);
        self.point()?;
        self.now += self.elapsed;
        self.point()?;
        Ok(self.reply)
    }
}

fn definitions(n: usize) -> BTreeMap<String, Job> {
    (0..n)
        .map(|i| {
            (
                format!("job-{i}"),
                Job {
                    cron: "* * * * *".into(),
                    timezone: "UTC".into(),
                    class: "worker".into(),
                    actor: "main".into(),
                    path: "/run".into(),
                    attempts: 3,
                    timeout_seconds: 25,
                },
            )
        })
        .collect()
}

#[test]
fn refuses_old_or_conflicting_deploys_and_unknown_storage() {
    let mut m = Model::new();
    let jobs = definitions(1);
    m.apply(2, &jobs).unwrap();
    let alarm = m.alarm();
    assert!(m.apply(1, &definitions(0)).is_err());
    assert!(m.apply(2, &definitions(0)).is_err());
    assert_eq!(m.alarm(), alarm);
    m.db.execute("UPDATE scheduler SET form=2", []).unwrap();
    assert!(init(&mut m).is_err());
    assert!(m.ask("list", b"").is_err());
    assert!(m.apply(3, &jobs).is_err());
    m.now = 120_000;
    assert!(m.wake().is_err());
    assert!(m.calls.is_empty());
}

#[test]
fn bad_definitions_never_replace_a_schedule() {
    let mut m = Model::new();
    m.apply(1, &definitions(1)).unwrap();
    let before = m.alarm();
    for field in ["cron", "timeout", "class", "zone", "attempts", "path"] {
        let mut jobs = definitions(2);
        let job = jobs.get_mut("job-1").unwrap();
        match field {
            "cron" => job.cron = "bad".into(),
            "timeout" => job.timeout_seconds = 26,
            "class" => job.class = SCHEDULER_CLASS.into(),
            "zone" => job.timezone = "Else/Where".into(),
            "attempts" => job.attempts = 0,
            _ => job.path = "//bad".into(),
        }
        assert!(m.apply(2, &jobs).is_err(), "{field}");
        assert_eq!(m.alarm(), before);
    }
    assert!(m.apply(2, &definitions(257)).is_err());
}

#[test]
fn only_the_command_of_this_tenant_can_change_or_read_jobs() {
    for caller in [
        "",
        "acme/_front/main",
        "acme/worker/main",
        "other/_command/main",
        "acme/_command/other",
    ] {
        assert!(!allowed("acme", caller), "{caller}");
    }
    assert!(allowed("acme", "acme/_command/main"));
}

#[test]
fn changing_an_unanswered_target_requires_a_drain() {
    let mut m = Model::new();
    let mut jobs = definitions(1);
    m.apply(1, &jobs).unwrap();
    m.now = m.alarm().unwrap();
    m.cut = Some(m.boundary + 2);
    assert!(m.wake().is_err());
    jobs.get_mut("job-0").unwrap().actor = "changed".into();
    assert!(m.apply(2, &jobs).is_err());
    m.ask(
        "apply-drained",
        &apply_body("news", 2, &jobs, &BTreeMap::new()),
    )
    .unwrap();
    m.now = m.alarm().unwrap();
    m.wake().unwrap();
    assert_eq!(m.calls.len(), 1);
    assert_eq!(m.calls[0].1.revision, 2);
}

impl Model {
    fn row(&mut self) -> Row {
        load(self, "acme", "news", "job-0").unwrap().unwrap()
    }

    fn crash_at(&mut self, boundary: usize) {
        self.boundary = 0;
        self.cut = Some(boundary);
    }
}

// 0 loses the delivery. 1,2 bracket the first COMMIT. 3,4 bracket
// the target's transaction. 5 loses the answer. 6,7 bracket the second
// COMMIT. Then let the next delivery finish.
pub(in crate::jobs) fn crash_pair(
    now: i64,
    run: Run,
    first: usize,
    second: usize,
) -> (State, i64, BTreeSet<[u8; 32]>) {
    let mut job = definitions(1).remove("job-0").unwrap();
    job.attempts = DEFAULT_ATTEMPTS;
    job.timeout_seconds = 1;
    let mut m = Model::new();
    m.apply(1, &BTreeMap::from([("digest".into(), job)]))
        .unwrap();
    m.now = now;
    let row = |m: &mut Model| load(m, "acme", "news", "digest").unwrap().unwrap();
    let mut finished = None;
    for cut in [first, second, 8] {
        if cut == 0 {
            continue;
        }
        let before = row(&mut m);
        let alarm = m.alarm().unwrap();
        assert_eq!(Some(alarm), before.wake);
        if before.last.is_none() {
            m.now = m.now.max(alarm);
        }
        m.crash_at(cut);
        let result = m.wake();
        if before.last.is_none() && cut < 8 {
            assert!(result.is_err());
        }
        assert!(m.db.is_autocommit());
        let after = row(&mut m);
        if let Some(active) = after.state.active() {
            assert_eq!(active, run);
            if cut > 1 {
                assert_eq!(m.alarm(), Some(m.now + 1000));
            }
        }
        if cut == 1 && before.last.is_none() {
            assert_eq!(m.alarm(), Some(alarm));
            assert_eq!(before.state, after.state);
        }
        if let Some(last) = after.last {
            assert!(last.contains("success"));
            finished.get_or_insert(m.now);
            assert_eq!(after.state.active(), None);
            assert_eq!(m.alarm(), after.state.wake_ms());
        }
    }
    assert!(m.calls.iter().all(|(_, r)| *r == run));
    (row(&mut m).state, finished.unwrap(), m.effects)
}

#[test]
fn cuts_at_every_control_commit_keep_the_alarm_with_the_row() {
    for cut in [1, 2] {
        let mut m = Model::new();
        let jobs = definitions(1);
        m.crash_at(cut);
        assert!(m.apply(1, &jobs).is_err());
        assert_eq!(m.alarm().is_some(), cut == 2);
        m.apply(1, &jobs).unwrap();
        for op in ["pause/job-0", "resume/job-0", "run/job-0"] {
            let old = m.alarm();
            m.crash_at(cut);
            assert!(m.ask(op, b"key").is_err());
            let row = m.row();
            assert_eq!(m.alarm(), row.wake);
            if cut == 1 {
                assert_eq!(m.alarm(), old);
            }
            m.ask(op, b"key").unwrap();
        }
        assert_eq!(m.alarm(), Some(0));
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 1);
        assert!(m.ask("run/job-0", b"key").unwrap().contains("duplicate"));
    }
}

#[test]
fn early_duplicate_and_lost_alarm_clock_steps_and_a_month_offline() {
    let mut m = Model::new();
    let jobs = definitions(4);
    m.apply(1, &jobs).unwrap();
    let at = m.alarm().unwrap();
    m.now = at - 1;
    m.wake().unwrap();
    assert!(m.calls.is_empty());
    assert_eq!(m.alarm(), Some(at));
    m.db.execute("UPDATE alarm SET at=NULL", []).unwrap();
    m.apply(1, &jobs).unwrap();
    assert_eq!(m.alarm(), Some(at));
    for day in [1, 32] {
        m.now = day * 86_400_000 + 59_999;
        let n = m.calls.len();
        for _ in 0..5 {
            m.wake().unwrap();
        }
        assert_eq!(m.calls.len(), n + 4);
        assert!(
            m.calls[n..]
                .iter()
                .all(|(_, r)| r.scheduled_ms == day * 86_400_000)
        );
        assert_eq!(m.row().state.missed, day * 1440 - (n as i64 / 4 + 1));
        let next = m.alarm();
        m.now -= 3_600_000;
        m.wake().unwrap();
        assert_eq!(m.alarm(), next);
        assert_eq!(m.calls.len(), n + 4);
    }
    assert_eq!(m.effects.len(), 8);
}

#[test]
fn permanent_failures_stop_and_a_changed_revision_drops_a_retry() {
    for (answer, kind) in [
        (Answer::Timeout, "timeout"),
        (Answer::Trap, "trap"),
        (Answer::Status(500), "status"),
        (Answer::CutOff, "cut_off"),
    ] {
        let mut m = Model::new();
        m.reply = answer;
        m.elapsed = 25_000;
        let mut jobs = definitions(1);
        m.apply(1, &jobs).unwrap();
        for n in 1..=3 {
            m.now = m.alarm().unwrap();
            m.wake().unwrap();
            let row = m.row();
            assert!(row.last.unwrap().contains(kind));
            assert_eq!(m.calls.last().unwrap().1.attempt, n);
            assert_eq!(m.effects.len(), 1);
            if n < 3 {
                assert_eq!(m.alarm(), Some(m.now + 1000 * i64::from(n)));
            } else {
                assert!(row.state.active().is_none());
                assert!(row.state.next_ms().unwrap() > m.now);
                assert_eq!(row.state.missed, m.now / 60_000 - 1);
            }
        }
        m.now = m.alarm().unwrap();
        m.wake().unwrap();
        let retry = m.alarm().unwrap();
        m.apply(2, &jobs).unwrap();
        assert_eq!(m.alarm(), Some(retry));
        jobs.get_mut("job-0").unwrap().path = "/other".into();
        m.apply(3, &jobs).unwrap();
        m.now = retry;
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 4);
        m.now = m.alarm().unwrap();
        m.wake().unwrap();
        assert_eq!(m.calls.last().unwrap().1.revision, 3);
        m.apply(4, &definitions(0)).unwrap();
        assert_eq!(m.alarm(), None);
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 5);
    }
}

#[test]
fn a_thousand_starts_in_spread_order_and_slow_retries_wait_their_turn() {
    for slow in [false, true] {
        let mut m = Model::new();
        // Populate storage directly to stress a queue larger than a manifest.
        // Every transition from here uses the component's event path.
        m.apply(1, &definitions(0)).unwrap();
        let mut order = Vec::new();
        let n = if slow { 256 } else { 1000 };
        commit(&mut m, |db| {
            for (name, mut job) in definitions(n) {
                job.cron = "0 0 * * *".into();
                let state = State::new(
                    "acme",
                    "news",
                    &name,
                    1,
                    Schedule {
                        cron: Cron::parse(&job.cron).unwrap(),
                        zone: Zone::utc(),
                        attempts: job.attempts,
                    },
                    0,
                );
                let wake = state.wake_ms();
                order.push((wake.unwrap(), name));
                Row {
                    job,
                    state,
                    last: None,
                    wake,
                    started: None,
                }
                .save(db)?;
            }
            Ok(())
        })
        .unwrap();
        order.sort();
        if slow {
            m.reply = Answer::Timeout;
            m.elapsed = 25_000;
        }
        let mut firsts = Vec::new();
        for _ in 0..n * 3 {
            m.now = m.now.max(m.alarm().unwrap());
            let count = m.calls.len();
            let at = m.now;
            m.wake().unwrap();
            assert_eq!(m.calls.len(), count + 1);
            let (name, run) = m.calls.last().unwrap();
            if run.attempt == 1 {
                let expected = &order[firsts.len()];
                assert_eq!(&expected.1, name);
                assert!(at >= expected.0);
                if !slow {
                    assert_eq!(at, expected.0);
                }
                firsts.push(name.clone());
                if firsts.len() == n {
                    break;
                }
            }
        }
        assert_eq!(firsts.len(), n);
        assert_eq!(m.effects.len(), n);
    }
}

#[test]
fn a_manual_run_or_a_resume_during_a_clock_step_cannot_reopen_a_date() {
    let mut m = Model::new();
    m.apply(1, &definitions(1)).unwrap();
    m.now = 86_400_000 + 59_999;
    m.wake().unwrap();
    let next = m.row().state.next_ms();
    m.now -= 3_600_000;
    m.ask("run/job-0", b"clock").unwrap();
    m.wake().unwrap();
    assert_eq!(m.row().state.next_ms(), next);
    m.ask("pause/job-0", b"").unwrap();
    m.ask("resume/job-0", b"").unwrap();
    assert_eq!(m.row().state.next_ms(), next);
}

#[test]
fn changing_shared_zone_bytes_keeps_pause_history_and_request_keys() {
    let mut m = Model::new();
    let mut jobs = definitions(2);
    for job in jobs.values_mut() {
        job.cron = "0 3 * * *".into();
        job.timezone = "Test/Local".into();
    }
    let body = |seq, rule| {
        let data = calendar_tests::tzif(b'2', &[], rule);
        apply_body(
            "news",
            seq,
            &jobs,
            &BTreeMap::from([("Test/Local".into(), data.into())]),
        )
    };
    m.ask("apply", &body(1, "STD0")).unwrap();
    assert_eq!(m.row().state.next_ms(), Some(10_800_000));
    m.ask("run/job-0", b"local").unwrap();
    m.wake().unwrap();
    m.ask("pause/job-0", b"").unwrap();
    let last = m.row().last.unwrap();
    for (seq, rule, at) in [(2, "STD-1", 7_200_000), (3, "STD0", 10_800_000)] {
        m.ask("apply", &body(seq, rule)).unwrap();
        let row = m.row();
        assert_eq!(row.state.revision, seq);
        assert!(row.state.paused);
        assert_eq!(row.last.as_ref(), Some(&last));
        assert!(m.ask("run/job-0", b"local").unwrap().contains("duplicate"));
        assert!(m.ask("run/job-0", b"different").is_err());
        let other = load(&mut m, "acme", "news", "job-1").unwrap().unwrap();
        assert_eq!(other.state.next_ms(), Some(at));
        assert_eq!(m.alarm(), other.wake);
        assert_eq!(
            m.db.query_row("SELECT count(*) FROM zones", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}

#[test]
fn a_timeout_saved_or_lost_across_a_month_repeats_only_that_run() {
    for cut in [6, 7] {
        let mut m = Model::new();
        m.apply(1, &definitions(1)).unwrap();
        m.now = m.alarm().unwrap();
        m.crash_at(cut);
        m.reply = Answer::Timeout;
        assert!(m.wake().is_err());
        let run = m.calls[0].1;
        m.now += 31 * 86_400_000;
        assert!(m.ask("run/job-0", b"competing").is_err());
        m.reply = Answer::Status(200);
        m.wake().unwrap();
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 2);
        assert_eq!(m.effects, BTreeSet::from([run.id]));
        assert_eq!(
            m.calls[1].1,
            Run {
                attempt: if cut == 6 { 1 } else { 2 },
                ..run
            }
        );
        assert!(m.alarm().unwrap() > m.now);
    }
}

#[test]
fn a_stored_job_beyond_this_build_cannot_spend_an_attempt() {
    let mut m = Model::new();
    let mut jobs = definitions(1);
    m.apply(1, &jobs).unwrap();
    let job = jobs.get_mut("job-0").unwrap();
    job.timeout_seconds = 3600;
    m.db.execute("UPDATE jobs SET definition=?", [job.encode()])
        .unwrap();
    m.now = m.alarm().unwrap();
    assert!(m.wake().is_err());
    assert!(m.calls.is_empty());
    assert_eq!(m.alarm(), Some(m.now));
}
