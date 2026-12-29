// The same transactions and alarm handler as the component. SQLite
// holds the alarm too. Only the clock, the host calls and the cuts differ.
use super::*;
use rusqlite::{Connection, params_from_iter, types::Value as Sql};
use std::collections::BTreeSet;

struct Model {
    db: Connection,
    name: String,
    seq: u64,
    view: Option<String>,
    before_call: Option<Option<String>>,
    during: Option<String>,
    now: i64,
    cut: Option<usize>,
    boundary: usize,
    delivering: bool,
    warnings: Vec<String>,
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
            name: "digest".into(),
            seq: 0,
            view: None,
            before_call: None,
            during: None,
            now: 0,
            cut: None,
            boundary: 0,
            delivering: false,
            warnings: Vec::new(),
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
    fn follow(&mut self, seq: u64, job: Option<&Job>, rules: &[u8]) {
        // Fixtures retain continuity for the same exact definition; explicit
        // skipped-version cases below supply the writer's later marker.
        let continuity = job
            .and_then(|job| {
                let bytes = wire::unhex(self.view.as_ref()?)?;
                let mut r = wire::Reader::new(&bytes);
                r.bytes()?;
                r.u64()?;
                let continuity = r.u64()?;
                let mut definition = wire::Writer::default();
                definition.bytes(&job.encode()).bytes(rules);
                (r.rest() == definition.finish()).then_some(continuity)
            })
            .unwrap_or(seq);
        self.follow_with_continuity(seq, continuity, job, rules);
    }
    fn follow_with_continuity(
        &mut self,
        seq: u64,
        continuity: u64,
        job: Option<&Job>,
        rules: &[u8],
    ) {
        self.seq = seq;
        self.view = Some(current_job(
            "news",
            seq,
            job.map(|job| (continuity, job, rules)),
        ));
    }
    fn apply(&mut self, seq: u64, job: &Job) -> Result<String, String> {
        self.follow(seq, Some(job), &[]);
        self.ask("apply", b"")
    }
    fn ask(&mut self, op: &str, body: &[u8]) -> Result<String, String> {
        let name = self.name.clone();
        let op = format!("{}/{op}", self.seq);
        control(self, "acme", &name, &op, body)
    }
    fn wake(&mut self) -> Result<(), String> {
        if self.alarm().is_none() {
            return Ok(());
        }
        let name = self.name.clone();
        self.delivering = true;
        let result = fire(self, "acme", &name);
        self.delivering = false;
        result
    }
}

impl Env for Model {
    fn alarm(&self) -> Option<i64> {
        // The host hides the alarm it is delivering from the guest.
        if self.delivering {
            None
        } else {
            Model::alarm(self)
        }
    }
    fn warn(&mut self, message: &str) {
        self.warnings.push(message.to_owned());
    }
    fn current(&self) -> Option<String> {
        self.view.clone()
    }
    fn now(&self) -> i64 {
        self.now
    }
    fn arm(&mut self, at: Option<i64>) -> Result<(), String> {
        assert!(!self.db.is_autocommit());
        self.delivering = false;
        self.exec("UPDATE alarm SET at=?", &[at.into()]).map(drop)
    }
    fn post(
        &mut self,
        seq: u64,
        name: &str,
        run: Run,
        job: &Job,
    ) -> Result<Option<Answer>, String> {
        assert!(self.db.is_autocommit());
        assert!(self.alarm().is_some());
        let row = self.row();
        assert_eq!(name, self.name);
        assert_eq!(seq, row.seq);
        assert_eq!(Current::read(self)?.job.as_ref(), Some(job));
        assert_eq!(row.state.active(), Some(run));
        assert_eq!(row.state.revision, run.revision);
        assert_eq!(row.state.step(self.now, Event::Wake).1, Action::Idle);
        if let Some(view) = self.before_call.take() {
            self.view = view;
            return Ok(None);
        }
        self.calls.push((name.into(), run));
        self.point()?;
        self.effects.insert(run.id);
        self.point()?;
        if let Some(view) = self.during.take() {
            self.view = Some(view);
        }
        self.now += self.elapsed;
        self.point()?;
        Ok(Some(self.reply))
    }
}

fn job() -> Job {
    Job {
        cron: "* * * * *".into(),
        timezone: "UTC".into(),
        class: "worker".into(),
        actor: "main".into(),
        path: "/run".into(),
        attempts: 3,
        timeout_seconds: 25,
    }
}

#[test]
fn a_missing_view_retries_but_a_conflict_stops_the_alarm() {
    let mut m = Model::new();
    m.apply(2, &job()).unwrap();
    let alarm = m.alarm();
    m.now = alarm.unwrap();
    let writes = m.db.total_changes();
    assert!(m.apply(1, &job()).is_err());
    m.seq = 2;
    m.view = None;
    assert!(m.ask("apply", b"").is_err());
    assert!(m.wake().is_err());
    assert_eq!(m.alarm(), alarm);
    assert_eq!(m.db.total_changes(), writes);
    for view in [
        current_job("news", 1, None),
        current_job("news", 1, Some((1, &job(), &[]))),
        current_job("news", 2, None),
    ] {
        m.view = Some(view);
        assert!(m.ask("apply", b"").is_err());
        if Current::read(&m).unwrap().seq < 2 {
            assert!(m.wake().is_err());
            assert_eq!(m.alarm(), alarm);
        } else {
            m.wake().unwrap();
            assert_eq!(m.alarm(), None);
        }
        // Restore the original view, including its continuity marker, rather
        // than inheriting one from the deliberately conflicting view.
        m.follow_with_continuity(2, 2, Some(&job()), &[]);
        m.ask("apply", b"").unwrap();
        assert_eq!(m.alarm(), alarm);
    }
    m.db.execute("UPDATE scheduler SET form=2", []).unwrap();
    init(&mut m).unwrap();
    assert!(m.apply(3, &job()).is_err());
    assert!(m.ask("show", b"").is_err());
    assert!(m.wake().is_err());
    assert_eq!(m.alarm(), alarm);
    assert!(m.calls.is_empty());
}

#[test]
fn bad_definitions_never_replace_a_schedule_or_spend_an_attempt() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    let before = m.alarm();
    m.now = before.unwrap();
    for field in [
        "cron",
        "timeout",
        "stored-timeout",
        "class",
        "zone",
        "attempts",
        "path",
    ] {
        let mut bad = job();
        match field {
            "cron" => bad.cron = "bad".into(),
            "timeout" => bad.timeout_seconds = 26,
            "stored-timeout" => bad.timeout_seconds = 3600,
            "class" => bad.class = SCHEDULER_CLASS.into(),
            "zone" => bad.timezone = "Else/Where".into(),
            "attempts" => bad.attempts = 0,
            _ => bad.path = "//bad".into(),
        }
        assert!(m.apply(2, &bad).is_err(), "{field}");
        assert!(m.wake().is_err());
        assert_eq!(m.alarm(), before);
        assert!(m.calls.is_empty());
    }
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
    let mut job = job();
    m.apply(1, &job).unwrap();
    m.now = m.alarm().unwrap();
    m.cut = Some(m.boundary + 2);
    assert!(m.wake().is_err());
    job.actor = "changed".into();
    m.apply(2, &job).unwrap();
    assert_eq!(m.alarm(), Some(m.now + 25_000));
    m.wake().unwrap();
    assert!(m.calls.is_empty());
    m.now = m.alarm().unwrap();
    m.wake().unwrap();
    assert_eq!(m.row().last.unwrap().answer, Answer::Timeout);
    m.now = m.alarm().unwrap();
    m.wake().unwrap();
    assert_eq!(m.calls.len(), 1);
    assert_eq!(m.calls[0].1.revision, 2);
}

impl Model {
    fn row(&mut self) -> Row {
        let name = self.name.clone();
        let current = Current::read(self).unwrap();
        let mut row = load(self, "acme", "news", &name).unwrap();
        assert_eq!(row.seq, current.seq);
        assert_eq!(row.digest, current.digest);
        row.state.schedule = current.schedule;
        row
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
    let mut job = job();
    job.attempts = DEFAULT_ATTEMPTS;
    job.timeout_seconds = 1;
    let mut m = Model::new();
    m.apply(1, &job).unwrap();
    m.now = now;
    let mut attempt = 1;
    for cut in [first, second, 8] {
        if cut == 0 {
            continue;
        }
        if m.row().started.is_some() {
            // The last answer never made it to disk. Settle that start
            // before cutting the next delivery.
            m.cut = None;
            m.now = m.alarm().unwrap();
            m.wake().unwrap();
            assert_eq!(m.row().last.unwrap().answer, Answer::Timeout);
            attempt += 1;
        }
        let before = m.row();
        let alarm = m.alarm().unwrap();
        assert_eq!(Some(alarm), before.wake);
        m.now = m.now.max(alarm);
        m.crash_at(cut);
        let result = m.wake();
        assert_eq!(result.is_err(), cut < 8);
        assert!(m.db.is_autocommit());
        let after = m.row();
        assert_eq!(m.alarm(), after.wake);
        if cut == 1 {
            assert_eq!(m.alarm(), Some(alarm));
            assert_eq!(before.state, after.state);
        } else if cut < 7 {
            assert_eq!(after.state.active(), Some(Run { attempt, ..run }));
            assert_eq!(m.alarm(), Some(m.now + 1000));
        } else {
            assert_eq!(after.last.unwrap().answer, Answer::Status(204));
            assert_eq!(after.state.active(), None);
            assert_eq!(m.alarm(), after.state.wake_ms());
            break;
        }
    }
    assert!(m.calls.iter().all(|(_, r)| *r
        == Run {
            attempt: r.attempt,
            ..run
        }));
    assert!(
        m.calls
            .windows(2)
            .all(|pair| pair[0].1.attempt < pair[1].1.attempt)
    );
    (m.row().state, m.now, m.effects)
}

#[test]
fn cuts_at_every_control_commit_keep_the_alarm_with_the_row() {
    for cut in [1, 2] {
        let mut m = Model::new();
        let job = job();
        m.crash_at(cut);
        assert!(m.apply(1, &job).is_err());
        assert_eq!(m.alarm().is_some(), cut == 2);
        m.apply(1, &job).unwrap();
        for op in ["pause", "resume", "run"] {
            let body: &[u8] = if op == "run" { b"key" } else { b"" };
            let old = m.alarm();
            m.crash_at(cut);
            assert!(m.ask(op, body).is_err());
            let row = m.row();
            assert_eq!(m.alarm(), row.wake);
            if cut == 1 {
                assert_eq!(m.alarm(), old);
            }
            m.ask(op, body).unwrap();
        }
        assert_eq!(m.alarm(), Some(0));
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 1);
        assert!(m.ask("run", b"key").unwrap().contains("duplicate"));
    }
}

#[test]
fn early_duplicate_and_lost_alarm_clock_steps_and_a_month_offline() {
    let mut m = Model::new();
    let job = job();
    m.apply(1, &job).unwrap();
    let at = m.alarm().unwrap();
    m.now = at - 1;
    m.wake().unwrap();
    assert!(m.calls.is_empty());
    assert_eq!(m.alarm(), Some(at));
    m.db.execute("UPDATE alarm SET at=NULL", []).unwrap();
    m.apply(1, &job).unwrap();
    assert_eq!(m.alarm(), Some(at));
    for day in [1, 32] {
        m.now = day * 86_400_000 + 59_999;
        let n = m.calls.len();
        for _ in 0..2 {
            m.wake().unwrap();
        }
        assert_eq!(m.calls.len(), n + 1);
        assert!(
            m.calls[n..]
                .iter()
                .all(|(_, r)| r.scheduled_ms == day * 86_400_000)
        );
        assert_eq!(m.row().state.missed, day * 1440 - (n as i64 + 1));
        let next = m.alarm();
        m.now -= 3_600_000;
        m.wake().unwrap();
        assert_eq!(m.alarm(), next);
        assert_eq!(m.calls.len(), n + 1);
    }
    assert_eq!(m.effects.len(), 2);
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
        let mut job = job();
        m.apply(1, &job).unwrap();
        for n in 1..=3 {
            m.now = m.alarm().unwrap();
            m.wake().unwrap();
            let row = m.row();
            assert_eq!(row.last.unwrap().answer.kind(), kind);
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
        m.apply(2, &job).unwrap();
        assert_eq!(m.alarm(), Some(retry));
        job.path = "/other".into();
        m.apply(3, &job).unwrap();
        m.now = retry;
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 4);
        m.now = m.alarm().unwrap();
        m.wake().unwrap();
        assert_eq!(m.calls.last().unwrap().1.revision, 3);
        m.follow(4, None, &[]);
        m.wake().unwrap();
        assert_eq!(m.alarm(), None);
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 5);
    }
}

#[test]
fn a_thousand_midnight_actors_each_start_at_their_own_spread() {
    let mut job = job();
    job.cron = "0 0 * * *".into();
    let midnight = 86_400_000;
    let actors: Vec<_> = (0..1000)
        .map(|i| {
            let mut m = Model::new();
            m.name = format!("job-{i}");
            m.apply(1, &job).unwrap();
            m
        })
        .collect();
    let mut effects = BTreeSet::new();
    for mut m in actors {
        let at = midnight + i64::from(spread("acme", "news", &m.name, midnight)) * 1000;
        assert_eq!(m.alarm(), Some(at));
        m.now = at;
        m.elapsed = 25_000;
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 1);
        assert_eq!(m.calls[0].1.scheduled_ms, midnight);
        assert!(effects.insert(m.calls[0].1.id));
        assert_eq!(m.row().state.next_ms(), Some(2 * midnight));
    }
}

#[test]
fn only_resume_repairs_a_clock_step_after_a_manual_run() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    m.now = 86_400_000 + 59_999;
    m.wake().unwrap();
    let next = m.row().state.next_ms();
    m.now -= 3_600_000;
    m.ask("run", b"clock").unwrap();
    m.wake().unwrap();
    assert_eq!(m.row().state.next_ms(), next);
    m.ask("pause", b"").unwrap();
    m.ask("resume", b"").unwrap();
    assert_eq!(m.row().state.next_ms(), Some((m.now / 60_000 + 1) * 60_000));
}

#[test]
fn changing_zone_bytes_keeps_pause_history_and_request_keys() {
    let mut m = Model::new();
    let mut job = job();
    job.cron = "0 3 * * *".into();
    job.timezone = "Test/Local".into();
    let zone = |rule| calendar_tests::tzif(b'2', &[], rule);
    m.follow(1, Some(&job), &zone("STD0"));
    m.ask("apply", b"").unwrap();
    assert_eq!(m.row().state.next_ms(), Some(10_800_000));
    m.ask("run", b"local").unwrap();
    m.wake().unwrap();
    m.ask("pause", b"").unwrap();
    let last = m.row().last.unwrap();
    for (seq, rule, at) in [(2, "STD-1", 7_200_000), (3, "STD0", 10_800_000)] {
        m.follow(seq, Some(&job), &zone(rule));
        m.ask("apply", b"").unwrap();
        let row = m.row();
        assert_eq!(row.state.revision, seq);
        assert!(row.state.paused);
        assert_eq!(row.last.as_ref(), Some(&last));
        assert!(m.ask("run", b"local").unwrap().contains("duplicate"));
        assert!(m.ask("run", b"different").is_err());
        m.ask("resume", b"").unwrap();
        assert_eq!(m.row().state.next_ms(), Some(at));
        m.ask("pause", b"").unwrap();
    }
}

#[test]
fn a_timeout_saved_or_lost_across_a_month_repeats_only_that_run() {
    for cut in [6, 7] {
        let mut m = Model::new();
        m.apply(1, &job()).unwrap();
        m.now = m.alarm().unwrap();
        m.crash_at(cut);
        m.reply = Answer::Timeout;
        assert!(m.wake().is_err());
        let run = m.calls[0].1;
        m.now += 31 * 86_400_000;
        assert!(m.ask("run", b"competing").is_err());
        m.reply = Answer::Status(200);
        m.wake().unwrap();
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 2);
        assert_eq!(m.effects, BTreeSet::from([run.id]));
        assert_eq!(m.calls[1].1, Run { attempt: 2, ..run });
        assert!(m.alarm().unwrap() > m.now);
    }
}

#[test]
fn removal_during_a_call_saves_its_answer_and_rollback_keeps_pause() {
    for cut in [None, Some(6), Some(7)] {
        let mut m = Model::new();
        m.apply(1, &job()).unwrap();
        m.ask("run", b"id").unwrap();
        m.ask("pause", b"").unwrap();
        m.during = Some(current_job("news", 2, None));
        m.reply = Answer::Status(500);
        if let Some(cut) = cut {
            m.crash_at(cut);
        }
        assert_eq!(m.wake().is_err(), cut.is_some());
        m.seq = 2;
        if cut == Some(6) {
            m.now = m.alarm().unwrap();
            m.wake().unwrap();
        }
        assert_eq!(m.alarm(), None);
        assert_eq!(m.row().seq, 2);
        assert!(m.ask("run", b"new").is_err());
        m.apply(3, &job()).unwrap();
        assert_eq!(
            m.row().last.unwrap().answer,
            if cut == Some(6) {
                Answer::Timeout
            } else {
                Answer::Status(500)
            }
        );
        assert!(m.row().state.paused);
        assert!(m.row().state.active().is_none());
        assert_eq!(m.alarm(), None);
        assert!(m.ask("run", b"id").unwrap().contains("duplicate"));
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 1);
    }
}

#[test]
fn removal_on_wake_and_repeated_apply_are_atomic_even_after_a_cut() {
    for cut in [1, 2] {
        let mut m = Model::new();
        m.apply(1, &job()).unwrap();
        let due = m.alarm().unwrap();
        m.now = due;
        m.db.execute("UPDATE alarm SET at=NULL", []).unwrap();
        m.crash_at(cut);
        assert!(m.apply(1, &job()).is_err());
        assert_eq!(m.alarm(), (cut == 2).then_some(due));
        m.apply(1, &job()).unwrap();
        m.follow(2, None, &[]);
        m.crash_at(cut);
        assert!(m.wake().is_err());
        assert_eq!(m.alarm(), (cut == 1).then_some(due));
        let saved = load(&mut m, "acme", "news", "digest").unwrap();
        assert_eq!(saved.seq, cut as u64);
        assert_eq!(saved.wake, m.alarm());
        m.wake().unwrap();
        assert!(m.calls.is_empty());
        assert_eq!(m.alarm(), None);
        assert_eq!(m.row().state.next_ms(), None);
        m.crash_at(cut);
        assert!(m.apply(3, &job()).is_err());
        assert_eq!(m.alarm().is_some(), cut == 2);
        m.apply(3, &job()).unwrap();
        assert!(m.alarm().unwrap() > due);
        assert_eq!(m.row().state.revision, 3);
    }
}

#[test]
fn operator_answers_bind_mutations_and_duplicates_to_the_job_and_sequence() {
    use crate::json::Json;
    let mut m = Model::new();
    m.apply(7, &job()).unwrap();
    // A later deploy can keep the same definition revision. The response
    // must name the deploy sequence, not substitute that revision.
    m.follow(8, Some(&job()), &[]);
    for (op, body, duplicate) in [
        ("show", &b""[..], false),
        ("pause", &b""[..], false),
        ("resume", &b""[..], false),
        ("run", &b"manual"[..], false),
        ("run", &b"manual"[..], true),
    ] {
        let answer = m.ask(op, body).unwrap();
        let answer = json::parse(&answer).unwrap();
        assert_eq!(answer.get("sequence"), Some(&Json::Number(8.0)), "{op}");
        let row = answer
            .get("job")
            .expect("operator answer must identify its job");
        assert_eq!(row.get("name"), Some(&Json::String("digest".into())));
        assert_eq!(row.get("revision"), Some(&Json::Number(7.0)));
        assert_eq!(
            answer.get("duplicate"),
            duplicate.then_some(&Json::Bool(true))
        );
    }
    assert!(m.calls.is_empty(), "only the alarm dispatches a manual run");
    assert_eq!(m.row().state.accepted.len(), 1);
}

#[test]
fn only_the_host_can_supply_the_definition() {
    let mut m = Model::new();
    m.follow(1, Some(&job()), &[]);
    assert!(m.ask("apply", b"caller definition").is_err());
    assert!(m.ask("list", b"").is_err());
    assert_eq!(m.alarm(), None);
    m.ask("apply", b"").unwrap();
    m.ask("run", b"accepted").unwrap();
    m.follow(2, None, &[]);
    m.wake().unwrap();
    assert!(m.calls.is_empty());
    assert_eq!(m.alarm(), None);
    m.apply(3, &job()).unwrap();
    assert!(m.row().state.active().is_none());
}

#[test]
fn a_deploy_between_commit_and_post_cannot_spend_an_attempt() {
    for removed in [false, true] {
        let mut m = Model::new();
        let job = job();
        m.apply(1, &job).unwrap();
        m.now = m.alarm().unwrap();
        m.before_call = Some(Some(current_job(
            "news",
            2,
            (!removed).then_some((1, &job, &[])),
        )));
        m.wake().unwrap();
        assert!(m.calls.is_empty());
        assert!(m.row().last.is_none());
        if removed {
            assert_eq!(m.alarm(), None);
            assert!(m.row().state.active().is_none());
        } else {
            let run = m.row().state.active().unwrap();
            assert_eq!(run.attempt, 1);
            m.now = m.alarm().unwrap();
            m.wake().unwrap();
            assert_eq!(m.calls[0].1, run);
        }
    }
}

#[test]
fn refused_without_a_view_then_changed() {
    let mut m = Model::new();
    let mut job = job();
    m.apply(1, &job).unwrap();
    m.now = m.alarm().unwrap();
    m.before_call = Some(None);
    m.wake().unwrap();
    let row = load(&mut m, "acme", "news", "digest").unwrap();
    assert_eq!(row.started, None);
    assert!(row.last.is_none());
    job.actor = "new".into();
    m.apply(2, &job).unwrap();
    m.now = m.alarm().unwrap();
    m.wake().unwrap();
    assert_eq!(m.calls.len(), 1);
    assert_eq!(m.calls[0].1.revision, 2);
}

#[test]
fn a_changed_job_waits_only_for_the_old_deadline() {
    let mut m = Model::new();
    let mut job = job();
    m.apply(1, &job).unwrap();
    m.now = m.alarm().unwrap();
    let deadline = m.now + 25_000;
    m.crash_at(4);
    assert!(m.wake().is_err());
    job.timeout_seconds = 1;
    m.apply(2, &job).unwrap();
    assert_eq!(m.alarm(), Some(deadline));
    m.now = deadline - 1;
    m.wake().unwrap();
    assert_eq!(m.calls.len(), 1);
    assert_eq!(m.alarm(), Some(deadline));
    m.now = deadline;
    m.wake().unwrap();
    assert!(m.ask("show", b"").unwrap().contains(r#""kind":"timeout""#));
    m.now = m.alarm().unwrap();
    m.wake().unwrap();
    assert_eq!(m.calls[1].1.revision, 2);
}

#[test]
fn old_digest_encoding_is_refused_without_a_same_sequence_migration() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    m.ask("run", b"x").unwrap();
    let old = Current {
        encoding: 1,
        ..Current::read(&m).unwrap()
    };
    assert!(
        matches!(m.row().follow(old, m.now), Err(Fault::Retry(reason)) if reason.contains("encoding"))
    );
    m.exec("UPDATE scheduler SET encoding=1", &[]).unwrap();
    let before = m.db.total_changes();
    assert!(m.ask("show", b"").unwrap_err().contains("digest encoding"));
    assert_eq!(m.db.total_changes(), before);
    assert_eq!(
        m.query("SELECT encoding FROM scheduler", &[]).unwrap()[0][0].as_i64(),
        Some(1)
    );
}

#[test]
fn continuity_changes_are_fenced_by_the_selected_sequence() {
    let mut m = Model::new();
    m.follow_with_continuity(3, 1, Some(&job()), &[]);
    m.ask("apply", b"").unwrap();
    m.ask("run", b"x").unwrap();
    m.follow_with_continuity(3, 3, Some(&job()), &[]);
    assert!(m.ask("show", b"").unwrap_err().contains("same sequence"));
    for marker in [0, 4] {
        m.follow_with_continuity(3, marker, Some(&job()), &[]);
        assert!(m.ask("show", b"").unwrap_err().contains("invalid host job"));
    }
}

#[test]
fn a_skipped_removal_changes_continuity_and_drops_unsent_work() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    m.ask("run", b"x").unwrap();
    m.ask("pause", b"").unwrap();
    m.follow_with_continuity(3, 3, Some(&job()), &[]);
    m.ask("apply", b"").unwrap();
    assert!(m.row().state.active().is_none());
    assert_eq!(m.row().state.revision, 3);
    assert!(m.row().state.paused);
    assert!(m.ask("run", b"x").unwrap().contains("duplicate"));
}

#[test]
fn one_fast_clock_read_can_be_repaired() {
    for resume in [true, false] {
        let mut m = Model::new();
        let mut job = job();
        m.now = 365 * 86_400_000;
        m.apply(1, &job).unwrap();
        m.now = 1;
        let shown = m.ask("show", b"").unwrap();
        assert!(
            shown.contains(r#""clock_ahead":true"#) && shown.contains("resume"),
            "{shown}"
        );
        if resume {
            m.ask("resume", b"").unwrap();
        } else {
            job.path = "/new".into();
            m.apply(2, &job).unwrap();
        }
        assert_eq!(m.row().state.next, Some(60_000));
        assert_eq!(m.alarm(), Some(92_000));
    }
}

#[test]
fn manual_work_leaves_the_planned_date_due_once() {
    // Cross the date itself and, separately, the end of its spread.
    for start in [59_999, 90_000] {
        let mut m = Model::new();
        m.apply(1, &job()).unwrap();
        m.now = start;
        m.ask("run", b"manual").unwrap();
        m.elapsed = 25_000;
        m.wake().unwrap();
        assert_eq!(m.alarm(), Some(92_000));
        m.now = 119_000;
        m.wake().unwrap();
        m.wake().unwrap();
        assert_eq!(m.calls.len(), 2);
        assert_eq!(m.calls[1].1.scheduled_ms, 60_000);
        assert_eq!(m.row().state.missed, 1);
    }
}

#[test]
fn apply_only_writes_changes_and_repairs() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    let writes = m.db.total_changes();
    m.apply(1, &job()).unwrap();
    assert_eq!(m.db.total_changes(), writes);
    m.exec("UPDATE alarm SET at=7", &[]).unwrap();
    m.apply(1, &job()).unwrap();
    assert_eq!(m.alarm(), Some(92_000));
    m.apply(2, &job()).unwrap();
    assert_eq!(m.row().seq, 2);
}

#[test]
fn last_answer_is_structured_and_checked_before_show() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    m.now = 92_000;
    m.wake().unwrap();
    let fields = m
        .query(
            "SELECT last_run,last_kind,last_status,last_started_ms,last_finished_ms FROM scheduler",
            &[],
        )
        .unwrap();
    assert!(fields[0][0].as_bytes().is_some());
    assert_eq!(fields[0][1].as_str(), Some("success"));
    assert_eq!(fields[0][2].as_i64(), Some(204));
    assert_eq!(fields[0][3].as_i64(), Some(m.now));
    assert_eq!(fields[0][4].as_i64(), Some(m.now));
    m.exec("UPDATE scheduler SET last_kind='made up'", &[])
        .unwrap();
    assert!(m.ask("show", b"").unwrap_err().contains("restore"));
}

#[test]
fn broken_and_foreign_rows_stop_retrying_and_explain_recovery() {
    for bad in ["app='foreign'", "active=X'00'", "wake_ms=NULL"] {
        let mut m = Model::new();
        m.apply(1, &job()).unwrap();
        m.now = 92_000;
        m.exec(&format!("UPDATE scheduler SET {bad}"), &[]).unwrap();
        m.wake().unwrap();
        assert_eq!(m.alarm(), None);
        let why = m.ask("show", b"").unwrap_err();
        let remedy = if bad.starts_with("app") {
            "actor delete _jobs/digest"
        } else {
            "restore"
        };
        assert!(why.contains(remedy), "{why}");
        m.wake().unwrap();
        assert_eq!(m.warnings, [why]);
        assert!(m.calls.is_empty());
    }
}

#[test]
fn losing_every_answer_commit_exhausts_the_attempts() {
    // Fail after saving the start or just before saving the answer.
    for cut in [2, 6] {
        let mut m = Model::new();
        m.apply(1, &job()).unwrap();
        m.elapsed = 25_000;
        for attempt in 1..=3 {
            m.now = m.alarm().unwrap();
            m.crash_at(cut);
            assert!(m.wake().is_err());
            assert_eq!(m.row().state.active().unwrap().attempt, attempt);
            m.cut = None;
            m.now = m.alarm().unwrap();
            m.wake().unwrap();
            assert_eq!(
                m.calls.len(),
                if cut == 2 { 0 } else { usize::from(attempt) }
            );
            assert!(m.ask("show", b"").unwrap().contains(r#""kind":"timeout""#));
        }
        assert!(m.row().state.active().is_none());
        assert_eq!(m.effects.len(), usize::from(cut == 6));
        assert!(m.ask("show", b"").unwrap().contains(r#""failed":true"#));
    }
}

fn unreadable_row_keeps_alarm(change: &str, reason: &str) {
    let mut m = Model::new();
    m.apply(2, &job()).unwrap();
    m.now = m.alarm().unwrap();
    m.exec(&format!("UPDATE scheduler SET {change}"), &[])
        .unwrap();
    let before = m.db.total_changes();
    for _ in 0..2 {
        let result = m.wake();
        assert_eq!(m.alarm(), Some(m.now));
        let error = result.unwrap_err();
        assert!(error.contains(reason), "{error}");
        assert_eq!(m.ask("show", b"").unwrap_err(), error);
        assert_eq!(m.ask("apply", b"").unwrap_err(), error);
        assert!(error.contains("upgrade"), "{error}");
    }
    assert!(m.calls.is_empty() && m.warnings.is_empty());
    assert_eq!(m.db.total_changes(), before);
}

#[test]
fn future_encoding_keeps_alarm() {
    unreadable_row_keeps_alarm("encoding=3", "digest encoding 3");
}

#[test]
fn future_form_keeps_alarm() {
    unreadable_row_keeps_alarm("form=2", "form 2");
}

#[test]
fn behind_deploy_keeps_alarm() {
    unreadable_row_keeps_alarm("seq='3'", "sequence 3");
}

#[test]
fn refused_dispatch_backs_off_without_spending_an_attempt() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    m.ask("run", b"manual").unwrap();
    let run = m.row().state.active().unwrap();
    for seconds in [1, 2, 4, 8, 16, 32, 60, 60] {
        m.now = m.alarm().unwrap();
        m.before_call = Some(m.view.clone());
        let before = m.boundary;
        m.wake().unwrap();
        assert_eq!(m.boundary - before, 4, "only the start and refusal");
        assert_eq!(m.alarm(), Some(m.now + seconds * 1000));
        assert_eq!(m.row().state.active(), Some(run));
        assert_eq!(m.row().started, None);
    }
    m.now = m.alarm().unwrap();
    m.wake().unwrap();
    assert_eq!(m.calls, [(m.name.clone(), run)]);
    m.now = m.alarm().unwrap();
    m.before_call = Some(m.view.clone());
    m.wake().unwrap();
    assert_eq!(m.alarm(), Some(m.now + 1000));
}

#[test]
fn refused_dispatch_folds_a_new_view_into_the_refusal_commit() {
    let mut m = Model::new();
    m.apply(1, &job()).unwrap();
    m.now = m.alarm().unwrap();
    m.before_call = Some(Some(current_job("news", 2, None)));
    let before = m.boundary;
    m.wake().unwrap();
    assert_eq!(m.boundary - before, 4);
    assert_eq!(m.alarm(), None);
    assert_eq!(m.row().seq, 2);
    assert!(m.row().last.is_none());
}
