//! One alarm drives all jobs of one app. Every entry point reads SQLite
//! anew. Nothing that survives a cut depends on the instance.
use super::*;
use crate::shard::node::{Db, Host};
use crate::{Value, actors, http, json, wire};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

mod store;
use store::{Row, commit, init, load, meta};
#[cfg(test)]
pub(super) mod model;

#[derive(Debug, Clone, Copy)]
enum Answer {
    Status(u16),
    Timeout,
    Trap,
    CutOff,
}

trait Env: Db {
    fn now(&self) -> i64;
    fn arm(&mut self, at: Option<i64>) -> Result<(), String>;
    fn post(&mut self, name: &str, run: Run, job: &Job) -> Result<Answer, String>;
}

fn identifier(s: &str) -> bool {
    s.len() <= 64
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn apply(
    db: &mut impl Env,
    tenant: &str,
    info: store::Meta,
    body: &[u8],
    drained: bool,
) -> Result<(), String> {
    let mut r = wire::Reader::new(body);
    let bad = "invalid deploy";
    let app = store::text(&mut r).ok_or(bad)?;
    let seq = r.u64().ok_or(bad)?;
    let digest = Sha256::digest(body).to_vec();
    if !identifier(app) || (!info.app.is_empty() && info.app != app) || seq == 0 {
        return Err(bad.into());
    }
    if seq < info.seq {
        return Err("older deploy".into());
    }
    if seq == info.seq {
        if info.digest != digest {
            return Err("different definitions for the same deploy".into());
        }
        // Repair a missing timer without resetting a run or its spread.
        return commit(db, |_| Ok(()));
    }
    let mut zones = BTreeMap::new();
    for _ in 0..r.u64().ok_or(bad)? {
        let name = store::text(&mut r).ok_or(bad)?;
        let bytes = r.bytes().ok_or(bad)?;
        if zones.len() >= MAX_JOBS
            || name == "UTC"
            || !valid_zone(name)
            || zones
                .insert(name, (bytes, Zone::from_tzif(bytes)?))
                .is_some()
        {
            return Err(bad.into());
        }
    }
    let mut jobs = BTreeMap::new();
    while !r.is_empty() {
        let name = store::text(&mut r).ok_or(bad)?;
        let job = store::definition(r.bytes().ok_or(bad)?).ok_or(bad)?;
        if jobs.len() >= MAX_JOBS || !identifier(name) || jobs.insert(name, job).is_some() {
            return Err(bad.into());
        }
    }
    let now = db.now();
    commit(db, |db| {
        let rows = db.query("SELECT name FROM jobs", &[])?;
        for row in rows {
            let name = row[0].as_str().ok_or(bad)?;
            if !jobs.contains_key(name) {
                let old = load(db, tenant, app, name)?.ok_or(bad)?;
                change(old.state, seq, None, now, drained)?;
                db.exec("DELETE FROM jobs WHERE name=?", &[name.into()])?;
            }
        }
        for (name, job) in jobs {
            let (bytes, zone) = if job.timezone == "UTC" {
                (&[][..], Zone::utc())
            } else {
                zones
                    .get(job.timezone.as_str())
                    .cloned()
                    .ok_or("missing zone")?
            };
            let schedule = Schedule {
                cron: Cron::parse(&job.cron)?,
                zone,
                attempts: job.attempts,
            };
            let (state, last) = if let Some(old) = load(db, tenant, app, name)? {
                if old.job == job && store::zone(db, &job.timezone)? == bytes {
                    continue;
                }
                (
                    change(old.state, seq, Some(schedule), now, drained)?,
                    old.last,
                )
            } else {
                (State::new(tenant, app, name, seq, schedule, now), None)
            };
            Row {
                job,
                last,
                wake: state.wake_ms(),
                state,
                started: None,
            }
            .save(db)?;
        }
        db.exec("DELETE FROM zones", &[])?;
        for (name, (data, _)) in zones {
            db.exec("INSERT INTO zones VALUES(?,?)", &[name.into(), data.into()])?;
        }
        db.exec(
            "UPDATE scheduler SET app=?,seq=?,digest=?",
            &[app.into(), seq.to_string().into(), digest.into()],
        )?;
        Ok(())
    })
}

fn change(
    state: State,
    revision: u64,
    schedule: Option<Schedule>,
    now: i64,
    drained: bool,
) -> Result<State, String> {
    let (state, action) = state.step(now, Event::Change { revision, schedule });
    if let Action::Drain(run) = action {
        if !drained {
            return Err("drain the previous target before changing this job".into());
        }
        return Ok(state.step(now, Event::Drained(run)).0);
    }
    Ok(state)
}

fn control(db: &mut impl Env, tenant: &str, op: &str, body: &[u8]) -> Result<String, String> {
    let info = meta(db)?;
    if op == "apply" || op == "apply-drained" {
        apply(db, tenant, info, body, op == "apply-drained")?;
        return Ok("{}".into());
    }
    if op == "list" {
        let mut list = Vec::new();
        for r in db.query("SELECT name FROM jobs ORDER BY name", &[])? {
            let name = r[0].as_str().ok_or("invalid job name")?;
            let row = load(db, tenant, &info.app, name)?.ok_or("missing job")?;
            list.push(row.show());
        }
        return Ok(format!(
            r#"{{"sequence":{},"jobs":[{}]}}"#,
            info.seq,
            list.join(",")
        ));
    }
    let (verb, name) = op.split_once('/').ok_or("unknown operation")?;
    let mut row = load(db, tenant, &info.app, name)?.ok_or("missing job")?;
    let event = match verb {
        "show" => {
            return Ok(format!(
                r#"{{"sequence":{},"job":{}}}"#,
                info.seq,
                row.show()
            ));
        }
        "pause" => Event::Pause,
        "resume" => Event::Resume,
        "run" => Event::Manual {
            request: std::str::from_utf8(body)
                .map_err(|_| "invalid request id")?
                .into(),
        },
        _ => return Err("unknown operation".into()),
    };
    let now = db.now();
    let (state, action) = row.state.step(now, event);
    row.state = state;
    match action {
        Action::Refused => {
            return Err("job paused or busy, invalid request id, or request window full".into());
        }
        Action::Duplicate => return Ok(r#"{"duplicate":true}"#.into()),
        // Acceptance runs no user code. The alarm picks up the saved run.
        Action::Dispatch(_) => row.wake = Some(now),
        _ if row.state.active().is_none() => row.wake = row.state.wake_ms(),
        _ => {}
    }
    commit(db, |db| row.save(db))?;
    Ok(row.show())
}

fn quote(s: &str) -> String {
    let mut out = String::new();
    json::write_str(&mut out, s);
    out
}

fn time(at: Option<i64>) -> String {
    at.map_or_else(|| "null".into(), |n| n.to_string())
}

fn payload(name: &str, run: Run) -> String {
    format!(
        r#"{{"job":{},"scheduled_ms":{},"attempt":{},"run_id":"{}","manual":{}}}"#,
        quote(name),
        run.scheduled_ms,
        run.attempt,
        wire::hex(&run.id),
        run.manual
    )
}

impl Row {
    fn show(&self) -> String {
        let job = &self.job;
        let s = &self.state;
        let active = s
            .active
            .map_or_else(|| "null".to_owned(), |run| payload(&s.job, run));
        format!(
            concat!(
                r#"{{"name":{},"cron":{},"timezone":{},"class":{},"actor":{},"path":{},"#,
                r#""attempts":{},"timeout_seconds":{},"revision":{},"paused":{},"next_ms":{},"wake_ms":{},"#,
                r#""active":{},"started_ms":{},"retry_ms":{},"missed":{},"last":{}}}"#
            ),
            quote(&s.job),
            quote(&job.cron),
            quote(&job.timezone),
            quote(&job.class),
            quote(&job.actor),
            quote(&job.path),
            job.attempts,
            job.timeout_seconds,
            s.revision,
            s.paused,
            time(s.next),
            time(self.wake),
            active,
            time(self.started),
            time(s.retry),
            s.missed,
            self.last.as_deref().unwrap_or("null")
        )
    }
}

fn fire(db: &mut impl Env, tenant: &str) -> Result<(), String> {
    let info = meta(db)?;
    let now = db.now();
    let due = db.query(
        "SELECT name FROM jobs WHERE wake_ms<=? ORDER BY wake_ms,name LIMIT 1",
        &[now.into()],
    )?;
    let Some(first) = due.first() else {
        return commit(db, |_| Ok(()));
    };
    let name = first[0].as_str().ok_or("invalid job name")?;
    let mut row = load(db, tenant, &info.app, name)?.ok_or("missing job")?;
    let (state, action) = row.state.step(now, Event::Recover);
    row.state = state;
    let Action::Dispatch(run) = action else {
        row.wake = row.state.wake_ms();
        return commit(db, |db| row.save(db));
    };
    let started = *row.started.get_or_insert(now);
    row.wake = Some(now.saturating_add(i64::from(row.job.timeout_seconds) * 1000));
    commit(db, |db| row.save(db))?;
    let answer = db.post(name, run, &row.job)?;
    let end = db.now();
    let status = if let Answer::Status(n) = answer {
        Some(n)
    } else {
        None
    };
    let (state, outcome) = row.state.step(end, Event::Reply { run, status });
    row.state = state;
    let kind = match (outcome, answer) {
        (Action::Done(_), _) => "success",
        (_, Answer::Status(_)) => "status",
        (_, Answer::Trap) => "trap",
        (_, Answer::Timeout) => "timeout",
        (_, Answer::CutOff) => "cut_off",
    };
    row.last = Some(format!(
        r#"{{"run":{},"revision":{},"kind":"{}","status":{},"started_ms":{},"finished_ms":{}}}"#,
        payload(name, run),
        run.revision,
        kind,
        time(status.map(i64::from)),
        started,
        end
    ));
    if row.state.active().is_none() {
        row.started = None;
    }
    row.wake = row.state.wake_ms();
    commit(db, |db| row.save(db))
}

// The host strips a guest's caller header. No class name may begin
// with an underscore. Check the complete address, including the tenant.
fn allowed(tenant: &str, caller: &str) -> bool {
    caller == format!("{tenant}/_command/main")
}

#[derive(Debug)]
pub struct Scheduler;
impl crate::Actor for Scheduler {
    fn on_init() -> Result<(), String> {
        let me = actors::self_address();
        if me.class != SCHEDULER_CLASS || me.name != SCHEDULER_NAME {
            return Err("expected wk-jobs/main".into());
        }
        init(&mut Host)
    }
    fn on_alarm() -> Result<(), String> {
        fire(&mut Host, &actors::self_address().tenant)
    }
}

impl http::Guest for Scheduler {
    fn handle(request: http::IncomingRequest, out: http::ResponseOutparam) {
        let tenant = actors::self_address().tenant;
        if !allowed(&tenant, &wire::caller(&request).unwrap_or_default()) {
            return http::respond(out, 403, "text/plain", b"platform only");
        }
        if !matches!(request.method(), http::Method::Post) {
            return http::respond(out, 405, "text/plain", b"use POST");
        }
        let path = request.path_with_query().unwrap_or_default();
        let Some(op) = path.strip_prefix(CONTROL) else {
            return http::respond(out, 404, "text/plain", b"unknown operation");
        };
        let Some(body) = http::read_body(&request, 2 << 20) else {
            return http::respond(out, 413, "text/plain", b"invalid request body");
        };
        match control(&mut Host, &tenant, op, &body) {
            Ok(answer) => http::respond(out, 200, "application/json", answer.as_bytes()),
            Err(e) => http::respond(out, 409, "text/plain", e.as_bytes()),
        }
    }
}

impl Env for Host {
    fn now(&self) -> i64 {
        crate::now_ms() as i64
    }
    fn arm(&mut self, at: Option<i64>) -> Result<(), String> {
        match at {
            Some(at) => crate::alarms::set_alarm(at.try_into().map_err(|_| "invalid alarm time")?),
            None => crate::alarms::clear_alarm(),
        }
        Ok(())
    }
    fn post(&mut self, name: &str, run: Run, job: &Job) -> Result<Answer, String> {
        let request = actors::Request {
            method: "POST".into(),
            path: job.path.clone(),
            headers: vec![
                ("content-type".into(), "application/json".into()),
                (TIMEOUT_HEADER.into(), job.timeout_seconds.to_string()),
            ],
            body: payload(name, run).into_bytes(),
        };
        Ok(
            match actors::call(&format!("{}/{}", job.class, job.actor), &request) {
                Ok(r) if !wire::outcome_unknown(&r.headers) => Answer::Status(r.status),
                Err(actors::CallError::Timeout) => Answer::Timeout,
                Err(actors::CallError::Failed(e)) if e == "target trapped" => Answer::Trap,
                _ => Answer::CutOff,
            },
        )
    }
}
