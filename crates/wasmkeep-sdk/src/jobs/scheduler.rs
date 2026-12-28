//! One strict actor per job. Each entry reads its own row and asks the
//! host for the definition at this address.
use super::*;
use crate::shard::node::{Db, Host};
use crate::{Value, actors, http, json, wire};
use sha2::{Digest, Sha256};

mod store;
use store::{Fault, Row, init, load};
#[cfg(test)]
pub(super) mod model;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Status(u16),
    Timeout,
    Trap,
    CutOff,
}

impl Answer {
    fn status(self) -> Option<u16> {
        if let Self::Status(n) = self {
            Some(n)
        } else {
            None
        }
    }

    fn kind(self) -> &'static str {
        match self {
            Self::Status(200..=299) => "success",
            Self::Status(_) => "status",
            Self::Trap => "trap",
            Self::Timeout => "timeout",
            Self::CutOff => "cut_off",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Last {
    run: Run,
    answer: Answer,
    started: i64,
    finished: i64,
    failed: bool,
}

impl Last {
    fn show(self, name: &str) -> String {
        format!(
            r#"{{"run":{},"revision":{},"kind":"{}","status":{},"started_ms":{},"finished_ms":{},"failed":{}}}"#,
            payload(name, self.run),
            self.run.revision,
            self.answer.kind(),
            time(self.answer.status().map(i64::from)),
            self.started,
            self.finished,
            self.failed
        )
    }
}

trait Env: Db {
    fn alarm(&self) -> Option<i64>;
    fn warn(&mut self, message: &str);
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
    encoding: i64,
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
                encoding: DIGEST_ENCODING,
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
            encoding: DIGEST_ENCODING,
            digest,
            schedule: Some(schedule),
        })
    }
}

impl Row {
    fn finish(mut self, run: Run, started: i64, end: i64, answer: Answer) -> Self {
        let draining = self.state.needs_drain();
        let event = if draining {
            Event::Drained(run)
        } else {
            Event::Reply {
                run,
                status: answer.status(),
            }
        };
        let (state, outcome) = self.state.step(end, event);
        self.state = state;
        self.last = Some(Last {
            run,
            answer,
            started,
            finished: end,
            failed: draining || matches!(outcome, Action::Failed(_)),
        });
        self.started = None;
        self.wake = self.state.wake_ms();
        self
    }

    // While started is set, wake is the deadline saved by that attempt.
    // Keep it even when the next definition has a different timeout.
    fn follow(mut self, current: Current, now: i64) -> Result<(Self, bool), Fault> {
        if current.seq < self.seq {
            return Err(Fault::Invalid(format!(
                "Scheduler sequence {} exceeds deploy {}",
                self.seq, current.seq
            )));
        }
        let mut dirty = self.seq != current.seq || self.encoding != current.encoding;
        let same_sequence = self.seq == current.seq;
        if same_sequence
            && self.encoding != current.encoding
            && self.digest.is_empty() == current.digest.is_empty()
        {
            // A sequence names one immutable version. Only its encoding changed.
            self.digest.clone_from(&current.digest);
        }
        self.encoding = current.encoding;
        if self.digest != current.digest {
            if same_sequence {
                return Err("different definition at the same sequence".into());
            }
            self.digest = current.digest;
            self.state = self
                .state
                .step(
                    now,
                    Event::Change {
                        revision: current.seq,
                        schedule: current.schedule,
                    },
                )
                .0;
            if self.started.is_none() {
                if let Some(run) = self.state.active() {
                    self.state = self.state.step(now, Event::Drained(run)).0;
                }
                self.wake = self.state.wake_ms();
            }
        } else {
            self.state.schedule = current.schedule;
        }
        self.seq = current.seq;
        if let Some(run) = self.state.active() {
            if !self.state.needs_drain() && current.job.is_none_or(|j| run.attempt > j.attempts) {
                return Err("invalid active run".into());
            }
            if let (Some(start), Some(deadline)) = (self.started, self.wake)
                && now >= deadline
            {
                self = self.finish(run, start, deadline, Answer::Timeout);
                dirty = true;
            }
        }
        Ok((self, dirty))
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
        "apply" | "show" => None,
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
    let job = current.job.clone();
    let now = db.now();
    let (mut row, mut save) = load(db, tenant, &current.app, name)
        .and_then(|row| row.follow(current, now))
        .map_err(|e| match e {
            Fault::Invalid(reason) => recovery(name, &reason),
            Fault::Storage(e) => e,
        })?;
    let answer = match (job, event) {
        _ if verb == "apply" => {
            save |= db.alarm() != row.wake;
            Ok("{}".into())
        }
        (None, _) => Err("missing job".into()),
        (Some(job), None) => Ok(row.operator_answer(&job, now, false)),
        (Some(job), Some(event)) => {
            let (state, action) = row.state.step(now, event);
            row.state = state;
            match action {
                Action::Refused => {
                    Err("job paused or busy, invalid request id, or request window full".into())
                }
                Action::Duplicate => Ok(row.operator_answer(&job, now, true)),
                _ => {
                    save = true;
                    // Accept now. Only the alarm calls the target.
                    if matches!(action, Action::Dispatch(_)) {
                        row.wake = Some(now);
                    } else if row.state.active().is_none() {
                        row.wake = row.state.wake_ms();
                    }
                    Ok(row.operator_answer(&job, now, false))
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
    fn operator_answer(&self, job: &Job, now: i64, duplicate: bool) -> String {
        let duplicate = if duplicate {
            r#","duplicate":true"#
        } else {
            ""
        };
        format!(
            r#"{{"sequence":{},"job":{}{duplicate}}}"#,
            self.seq,
            self.show(job, now)
        )
    }

    fn show(&self, job: &Job, now: i64) -> String {
        let s = &self.state;
        let active = s
            .active
            .map_or_else(|| "null".to_owned(), |run| payload(&s.job, run));
        format!(
            concat!(
                r#"{{"name":{},"cron":{},"timezone":{},"class":{},"actor":{},"path":{},"#,
                r#""attempts":{},"timeout_seconds":{},"revision":{},"paused":{},"next_ms":{},"wake_ms":{},"#,
                r#""through_ms":{},"clock_ahead":{},"clock_repair":{},"draining":{},"#,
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
            s.through,
            s.through > now,
            if s.through > now {
                r#""Check the clock, then resume.""#
            } else {
                "null"
            },
            s.needs_drain(),
            active,
            time(self.started),
            time(s.retry),
            s.missed,
            self.last
                .map_or_else(|| "null".into(), |last| last.show(&s.job))
        )
    }
}

fn fire(db: &mut impl Env, tenant: &str, name: &str) -> Result<(), String> {
    let current = Current::read(db)?;
    let now = db.now();
    let job = current.job.clone();
    let (mut row, _) =
        match load(db, tenant, &current.app, name).and_then(|row| row.follow(current, now)) {
            Ok(row) => row,
            Err(Fault::Storage(e)) => return Err(e),
            Err(Fault::Invalid(reason)) => {
                // The host hides the delivered alarm. Clear it durably
                // before logging. Leave the row for inspection.
                store::commit(db, None)?;
                db.warn(&recovery(name, &reason));
                return Ok(());
            }
        };
    let Some(job) = job.filter(|_| row.wake.is_some_and(|at| at <= now)) else {
        return row.commit(db);
    };
    let (state, action) = row.state.step(now, Event::Recover);
    row.state = state;
    let Action::Dispatch(run) = action else {
        row.wake = row.state.wake_ms();
        return row.commit(db);
    };
    // No unanswered attempt is dispatched again. It waits for its
    // deadline in follow, then retries with a new attempt number.
    row.started = Some(now);
    row.wake = Some(now.saturating_add(i64::from(job.timeout_seconds) * 1000));
    row.commit(db)?;
    let answer = db.post(row.seq, name, run, &job)?;
    if let Some(answer) = answer {
        row = row.finish(run, now, db.now(), answer);
    } else {
        // Save the refusal before the next host lookup. A node that
        // refused the call can also withhold its view.
        row.started = None;
        row.wake = Some(db.now().saturating_add(1000));
        row.commit(db)?;
    }
    if let Ok(current) = Current::read(db)
        && current.app == row.state.app
        && current.seq > row.seq
    {
        row = row
            .follow(current, db.now())
            .map_err(|_| "invalid new deploy")?
            .0;
    } else if answer.is_none() {
        return Ok(());
    }
    row.commit(db)
}

// The host strips a guest's caller header. No app class may begin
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
            return Err("expected _jobs/<job name>".into());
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
    fn alarm(&self) -> Option<i64> {
        crate::alarms::get_alarm().map(|at| at as i64)
    }
    fn warn(&mut self, message: &str) {
        eprintln!("{message}");
    }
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
