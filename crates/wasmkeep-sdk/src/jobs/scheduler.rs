//! One strict actor per job. Each entry reads its own row and asks the
//! host for the definition at this address.
use super::*;
use crate::shard::node::{Db, Host};
use crate::{Value, actors, http, json, wire};
use sha2::{Digest, Sha256};

mod store;
use store::{Row, init, load};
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
    fn current(&self) -> Option<String>;
    /// None means the host refused the dispatch before routing.
    fn post(&mut self, seq: u64, name: &str, run: Run, job: &Job)
    -> Result<Option<Answer>, String>;
}

fn identifier(s: &str) -> bool {
    s.len() <= 64
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

struct Current {
    app: String,
    seq: u64,
    job: Option<Job>,
    digest: Vec<u8>,
    schedule: Option<Schedule>,
}

impl Current {
    fn read(db: &impl Env) -> Result<Self, String> {
        let bad = "invalid host job";
        let value = db.current().ok_or("job version unavailable")?;
        let bytes = wire::unhex(&value).ok_or(bad)?;
        let mut r = wire::Reader::new(&bytes);
        let app = store::text(&mut r).ok_or(bad)?.to_owned();
        let seq = r.u64().ok_or(bad)?;
        if seq == 0 || !identifier(&app) {
            return Err(bad.into());
        }
        if r.is_empty() {
            return Ok(Self {
                app,
                seq,
                job: None,
                digest: Vec::new(),
                schedule: None,
            });
        }
        let digest = Sha256::digest(r.rest()).to_vec();
        let job = store::definition(r.bytes().ok_or(bad)?).ok_or(bad)?;
        let rules = r.bytes().ok_or(bad)?;
        if !r.is_empty() || (job.timezone == "UTC") != rules.is_empty() {
            return Err(bad.into());
        }
        let schedule = Schedule {
            cron: Cron::parse(&job.cron)?,
            zone: if rules.is_empty() {
                Zone::utc()
            } else {
                Zone::from_tzif(rules)?
            },
            attempts: job.attempts,
        };
        Ok(Self {
            app,
            seq,
            job: Some(job),
            digest,
            schedule: Some(schedule),
        })
    }
}

impl Row {
    fn follow(mut self, current: Current, now: i64, drained: bool) -> Result<Self, String> {
        if self.state.app != current.app || current.seq < self.seq {
            return Err("older or foreign deploy".into());
        }
        if self.digest != current.digest {
            if self.seq == current.seq {
                return Err("different definition at the same sequence".into());
            }
            self.digest = current.digest;
            let change = Event::Change {
                revision: current.seq,
                schedule: current.schedule,
            };
            self.state = self.state.step(now, change).0;
            self.wake = self.state.wake_ms();
            if self.state.active().is_none() {
                self.started = None;
            }
        } else {
            self.state.schedule = current.schedule;
        }
        self.seq = current.seq;
        if let Some(run) = self.state.active() {
            if self.state.needs_drain() {
                // An accepted manual run with no start never left this actor.
                if drained || self.started.is_none() {
                    self.state = self.state.step(now, Event::Drained(run)).0;
                    self.started = None;
                    self.wake = self.state.wake_ms();
                }
            } else if current.job.is_none_or(|job| run.attempt > job.attempts) {
                return Err("invalid active run".into());
            }
        }
        Ok(self)
    }
}

fn control(
    db: &mut impl Env,
    tenant: &str,
    name: &str,
    op: &str,
    body: &[u8],
) -> Result<String, String> {
    let (expected, verb) = op.split_once('/').ok_or("missing deploy sequence")?;
    if verb != "run" && !body.is_empty() {
        return Err("only run takes a request id".into());
    }
    let event = match verb {
        "apply" | "apply-drained" | "show" => None,
        "pause" => Some(Event::Pause),
        "resume" => Some(Event::Resume),
        "run" => Some(Event::Manual {
            request: std::str::from_utf8(body)
                .map_err(|_| "invalid request id")?
                .into(),
        }),
        _ => return Err("unknown operation".into()),
    };
    let current = Current::read(db)?;
    if expected != current.seq.to_string() {
        return Err("deploy changed".into());
    }
    let old = load(db, tenant, &current.app, name)?;
    let apply = matches!(verb, "apply" | "apply-drained");
    let mut save = apply || old.seq != current.seq;
    let job = current.job.clone();
    let now = db.now();
    let mut row = old.follow(current, now, verb == "apply-drained")?;
    let answer = match (job, event) {
        (Some(_), _) if row.state.needs_drain() => {
            Err("drain the previous target before starting this job".into())
        }
        _ if apply => Ok("{}".into()),
        (None, _) => Err("missing job".into()),
        (Some(job), None) => Ok(format!(
            r#"{{"sequence":{},"job":{}}}"#,
            row.seq,
            row.show(&job)
        )),
        (Some(job), Some(event)) => {
            let (state, action) = row.state.step(now, event);
            row.state = state;
            match action {
                Action::Refused => {
                    Err("job paused or busy, invalid request id, or request window full".into())
                }
                Action::Duplicate => Ok(r#"{"duplicate":true}"#.into()),
                _ => {
                    save = true;
                    // Accept now. Only the alarm calls the target.
                    if matches!(action, Action::Dispatch(_)) {
                        row.wake = Some(now);
                    } else if row.state.active().is_none() {
                        row.wake = row.state.wake_ms();
                    }
                    Ok(row.show(&job))
                }
            }
        }
    };
    if save {
        row.commit(db)?;
    }
    answer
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
    fn show(&self, job: &Job) -> String {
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

fn fire(db: &mut impl Env, tenant: &str, name: &str) -> Result<(), String> {
    let current = Current::read(db)?;
    let now = db.now();
    let job = current.job.clone();
    let mut row = load(db, tenant, &current.app, name)?.follow(current, now, false)?;
    let Some(job) = job.filter(|_| row.wake.is_some_and(|at| at <= now)) else {
        return row.commit(db);
    };
    let unanswered = row.started.is_some() && row.state.retry.is_none();
    let (state, action) = row.state.step(now, Event::Recover);
    row.state = state;
    let Action::Dispatch(run) = action else {
        row.wake = row.state.wake_ms();
        return row.commit(db);
    };
    let started = *row.started.get_or_insert(now);
    row.wake = Some(now.saturating_add(i64::from(job.timeout_seconds) * 1000));
    row.commit(db)?;
    let Some(answer) = db.post(row.seq, name, run, &job)? else {
        // A deploy won the race with this call. It spent no attempt.
        // A previous delivery of this attempt may still need a drain.
        return row
            .follow(Current::read(db)?, db.now(), !unanswered)?
            .commit(db);
    };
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
    // A deploy can land while the target runs. Save its answer but
    // never arm a retry for a definition the host has withdrawn.
    if let Ok(current) = Current::read(db)
        && current.seq > row.seq
    {
        row = row.follow(current, end, false)?;
    }
    row.commit(db)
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
        if me.class != SCHEDULER_CLASS || !identifier(&me.name) {
            return Err("expected wk-jobs/<job name>".into());
        }
        init(&mut Host)
    }
    fn on_alarm() -> Result<(), String> {
        let me = actors::self_address();
        fire(&mut Host, &me.tenant, &me.name)
    }
}

impl http::Guest for Scheduler {
    fn handle(request: http::IncomingRequest, out: http::ResponseOutparam) {
        let me = actors::self_address();
        if !allowed(&me.tenant, &wire::caller(&request).unwrap_or_default()) {
            return http::respond(out, 403, "text/plain", b"platform only");
        }
        if !matches!(request.method(), http::Method::Post) {
            return http::respond(out, 405, "text/plain", b"use POST");
        }
        let path = request.path_with_query().unwrap_or_default();
        let Some(op) = path.strip_prefix(CONTROL) else {
            return http::respond(out, 404, "text/plain", b"unknown operation");
        };
        let Some(body) = http::read_body(&request, rules::MAX_REQUEST_BYTES) else {
            return http::respond(out, 413, "text/plain", b"invalid request body");
        };
        match control(&mut Host, &me.tenant, &me.name, op, &body) {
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
    fn current(&self) -> Option<String> {
        crate::env::get(HOST_JOB)
    }
    fn post(
        &mut self,
        seq: u64,
        name: &str,
        run: Run,
        job: &Job,
    ) -> Result<Option<Answer>, String> {
        let request = actors::Request {
            method: "POST".into(),
            path: job.path.clone(),
            headers: vec![
                ("content-type".into(), "application/json".into()),
                (SEQUENCE_HEADER.into(), seq.to_string()),
            ],
            body: payload(name, run).into_bytes(),
        };
        Ok(Some(
            match actors::call(&format!("{}/{}", job.class, job.actor), &request) {
                Ok(r) if !wire::outcome_unknown(&r.headers) => Answer::Status(r.status),
                Err(actors::CallError::Timeout) => Answer::Timeout,
                Err(actors::CallError::Failed(e)) if e == "target trapped" => Answer::Trap,
                Err(actors::CallError::Failed(e)) if e == JOB_NOT_SENT => return Ok(None),
                _ => Answer::CutOff,
            },
        ))
    }
}
