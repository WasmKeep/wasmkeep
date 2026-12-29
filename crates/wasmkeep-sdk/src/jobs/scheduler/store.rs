//! Form 1. The actor address identifies the row. The host owns the
//! calendar. Keep its digest to tell a change from a repeated apply.
use super::*;
use crate::wire::{Reader, Writer};
use std::collections::BTreeMap;

pub(super) const INVALID: &str = "invalid scheduler row";

pub(super) fn init(db: &mut impl Db) -> Result<(), String> {
    db.exec(
        "CREATE TABLE IF NOT EXISTS scheduler (
            id INTEGER PRIMARY KEY CHECK(id=1), form INTEGER NOT NULL,
            app TEXT NOT NULL, seq TEXT NOT NULL, encoding INTEGER NOT NULL, digest BLOB NOT NULL,
            revision TEXT NOT NULL, paused INTEGER NOT NULL, next_ms INTEGER,
            active BLOB, retry_ms INTEGER, missed INTEGER NOT NULL,
            accepted BLOB NOT NULL, wake_ms INTEGER, started_ms INTEGER,
            through_ms INTEGER NOT NULL, last_run BLOB, last_kind TEXT,
            last_status INTEGER, last_started_ms INTEGER, last_finished_ms INTEGER,
            last_failed INTEGER)",
        &[],
    )?;
    // Check form at entry. A failed init would block both show and
    // the alarm that reports the fault and stops delivery.
    Ok(())
}

pub(super) fn text<'a>(r: &mut Reader<'a>) -> Option<&'a str> {
    std::str::from_utf8(r.bytes()?).ok()
}

pub(super) fn definition(bytes: &[u8]) -> Option<Job> {
    let mut r = Reader::new(bytes);
    let job = Job {
        cron: text(&mut r)?.into(),
        timezone: text(&mut r)?.into(),
        class: text(&mut r)?.into(),
        actor: text(&mut r)?.into(),
        path: text(&mut r)?.into(),
        attempts: r.u64()?.try_into().ok()?,
        timeout_seconds: r.u64()?.try_into().ok()?,
    };
    (r.is_empty()
        && identifier(&job.class)
        && valid_cron_text(&job.cron)
        && valid_zone(&job.timezone)
        && valid_path(&job.path)
        && job.supported_timeout()
        && (1..=MAX_ATTEMPTS).contains(&job.attempts)
        && (1..=256).contains(&job.actor.len())
        && !matches!(job.actor.as_str(), "." | "..")
        && !job.actor.chars().any(|c| c == '/' || c.is_control()))
    .then_some(job)
}

fn encode_run(run: Run) -> Vec<u8> {
    let mut w = Writer::default();
    w.bytes(&run.id)
        .u64(run.revision)
        .u64(run.scheduled_ms as u64)
        .u64(run.attempt.into())
        .u64(run.manual.into());
    w.finish()
}

fn decode_run(bytes: &[u8]) -> Option<Run> {
    let mut r = Reader::new(bytes);
    let run = Run {
        id: r.bytes()?.try_into().ok()?,
        revision: r.u64()?,
        scheduled_ms: r.u64()?.try_into().ok()?,
        attempt: r.u64()?.try_into().ok()?,
        manual: match r.u64()? {
            1 => true,
            0 => false,
            _ => return None,
        },
    };
    (r.is_empty() && run.revision > 0 && (1..=MAX_ATTEMPTS).contains(&run.attempt)).then_some(run)
}

fn requests(bytes: &[u8]) -> Option<BTreeMap<String, i64>> {
    let mut r = Reader::new(bytes);
    let mut accepted = BTreeMap::new();
    while !r.is_empty() {
        let key = text(&mut r)?;
        if key.is_empty()
            || key.len() > rules::MAX_REQUEST_BYTES
            || accepted.len() >= rules::MAX_REQUESTS
        {
            return None;
        }
        if accepted
            .insert(key.into(), r.u64()?.try_into().ok()?)
            .is_some()
        {
            return None;
        }
    }
    Some(accepted)
}

pub(super) struct Row {
    pub seq: u64,
    pub encoding: i64,
    pub digest: Vec<u8>,
    pub state: State,
    pub last: Option<Last>,
    pub wake: Option<i64>,
    pub started: Option<i64>,
}

// Never call the target if the durable commit failed. It may have landed.
pub(super) fn commit(db: &mut impl Env, row: Option<&Row>) -> Result<(), String> {
    transaction(db, |db| {
        if let Some(row) = row {
            row.save(db)?;
        }
        db.arm(row.and_then(|row| row.wake))
    })
}

fn transaction<D: Env>(
    db: &mut D,
    write: impl FnOnce(&mut D) -> Result<(), String>,
) -> Result<(), String> {
    db.exec("BEGIN", &[])?;
    let result = write(db).and_then(|()| db.exec_durable("COMMIT", &[]).map(drop));
    if result.is_err() {
        let _ = db.exec("ROLLBACK", &[]);
    }
    result
}

impl Row {
    pub(super) fn commit(&self, db: &mut impl Env) -> Result<(), String> {
        commit(db, Some(self))
    }

    // Keep the delay outside form 1. Only refusals need this one entry.
    // The encoded run includes the revision and attempt, so the next
    // attempt starts at one second even after a restart or handoff.
    pub(super) fn refused(mut self, db: &mut impl Env, run: Run) -> Result<(), String> {
        transaction(db, |db| {
            db.exec("CREATE TABLE IF NOT EXISTS refusal (id INTEGER PRIMARY KEY CHECK(id=1), run BLOB, seconds INTEGER)", &[])?;
            let key = Value::from(encode_run(run));
            let rows = db.query(
                "SELECT seconds FROM refusal WHERE run=?",
                std::slice::from_ref(&key),
            )?;
            let previous = rows.first().and_then(|r| r.first()).and_then(Value::as_i64);
            let delay = match previous {
                Some(n @ (1 | 2 | 4 | 8 | 16 | 32 | 60)) => (n * 2).min(60),
                _ => 1,
            };
            if previous != Some(delay) {
                db.exec(
                    "INSERT OR REPLACE INTO refusal VALUES(1,?,?)",
                    &[key, delay.into()],
                )?;
            }
            self.wake = Some(db.now().saturating_add(delay * 1000));
            self.save(db)?;
            db.arm(self.wake)
        })
    }

    fn save(&self, db: &mut impl Db) -> Result<(), String> {
        let s = &self.state;
        let mut accepted = Writer::default();
        for (key, until) in &s.accepted {
            accepted.bytes(key.as_bytes()).u64(*until as u64);
        }
        db.exec(
            "INSERT OR REPLACE INTO scheduler VALUES(1,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            &[
                s.app.as_str().into(),
                self.seq.to_string().into(),
                self.encoding.into(),
                self.digest.as_slice().into(),
                s.revision.to_string().into(),
                s.paused.into(),
                s.next.into(),
                s.active.map(encode_run).into(),
                s.retry.into(),
                s.missed.into(),
                accepted.finish().into(),
                self.wake.into(),
                self.started.into(),
                s.through.into(),
                self.last.map(|l| encode_run(l.run)).into(),
                self.last.map(|l| l.answer.kind()).into(),
                self.last.and_then(|l| l.answer.status()).into(),
                self.last.map(|l| l.started).into(),
                self.last.map(|l| l.finished).into(),
                self.last.map(|l| l.failed).into(),
            ],
        )?;
        Ok(())
    }
}

#[derive(Debug)]
pub(super) enum Fault {
    Storage(String),
    // A different node or a later build can read the same row.
    Retry(String),
    Foreign,
    // Only a broken invariant of a known layout can stop delivery.
    Invalid(String),
}

impl Fault {
    pub(super) fn encoding(value: i64) -> Self {
        Self::Retry(format!(
            "unsupported scheduler digest encoding {value}. Wait for a compatible node or upgrade this one."
        ))
    }

    pub(super) fn message(self, name: &str) -> String {
        match self {
            Self::Invalid(reason) => recovery(name, &reason),
            Self::Foreign => format!(
                "scheduler row belongs to another app. For a renamed copy, use actor delete _jobs/{name}, then deploy again. This discards the job history, pause and request IDs."
            ),
            Self::Retry(reason) | Self::Storage(reason) => reason,
        }
    }
}

impl From<&str> for Fault {
    fn from(reason: &str) -> Self {
        Self::Invalid(reason.into())
    }
}

fn optional(v: &Value) -> Result<Option<i64>, Fault> {
    match v {
        Value::Integer(n) if *n >= 0 => Ok(Some(*n)),
        Value::Null => Ok(None),
        _ => Err(INVALID.into()),
    }
}

fn flag(v: &Value) -> Result<bool, Fault> {
    match v.as_i64() {
        Some(0) => Ok(false),
        Some(1) => Ok(true),
        _ => Err(INVALID.into()),
    }
}

fn last(fields: &[Value], revision: u64) -> Result<Option<Last>, Fault> {
    if fields.iter().all(Value::is_null) {
        return Ok(None);
    }
    let [run, kind, status, started, finished, failed] = fields else {
        return Err(INVALID.into());
    };
    let run = decode_run(run.as_bytes().ok_or(INVALID)?).ok_or(INVALID)?;
    let answer = match (kind.as_str(), optional(status)?) {
        (Some("success" | "status"), Some(n)) => Answer::Status(n.try_into().map_err(|_| INVALID)?),
        (Some("timeout"), None) => Answer::Timeout,
        (Some("trap"), None) => Answer::Trap,
        (Some("cut_off"), None) => Answer::CutOff,
        _ => return Err(INVALID.into()),
    };
    let failed = flag(failed)?;
    if run.revision > revision
        || Some(answer.kind()) != kind.as_str()
        || (failed && answer.kind() == "success")
    {
        return Err(INVALID.into());
    }
    Ok(Some(Last {
        run,
        answer,
        failed,
        started: optional(started)?.ok_or(INVALID)?,
        finished: optional(finished)?.ok_or(INVALID)?,
    }))
}

pub(super) fn load(db: &mut impl Db, tenant: &str, app: &str, name: &str) -> Result<Row, Fault> {
    // Form 1 writes columns in order. Check the common header before
    // decoding that layout, even if a later form dropped some columns.
    let rows = db
        .query("SELECT * FROM scheduler LIMIT 2", &[])
        .map_err(Fault::Storage)?;
    let mut state = State::empty(tenant, app, name);
    if rows.is_empty() {
        return Ok(Row {
            seq: 0,
            encoding: DIGEST_ENCODING,
            digest: Vec::new(),
            state,
            last: None,
            wake: None,
            started: None,
        });
    }
    let [row] = rows.as_slice() else {
        return Err(INVALID.into());
    };
    let [id, form, r @ ..] = row.as_slice() else {
        return Err(INVALID.into());
    };
    let form = form.as_i64().ok_or(INVALID)?;
    if form != 1 {
        return Err(Fault::Retry(format!(
            "unknown scheduler form {form}. Wait for a compatible node or upgrade this one."
        )));
    }
    if id.as_i64() != Some(1) || r.len() != 20 {
        return Err(INVALID.into());
    }
    if r[0].as_str().ok_or(INVALID)? != app {
        return Err(Fault::Foreign);
    }
    let number = |v: &Value| {
        v.as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(INVALID)
    };
    let seq = number(&r[1])?;
    let encoding = r[2].as_i64().ok_or(INVALID)?;
    if encoding != DIGEST_ENCODING {
        return Err(Fault::encoding(encoding));
    }
    let digest = r[3].as_bytes().ok_or(INVALID)?.to_vec();
    state.revision = number(&r[4])?;
    state.paused = flag(&r[5])?;
    state.next = optional(&r[6])?;
    if !r[7].is_null() {
        state.active = Some(decode_run(r[7].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?);
    }
    state.retry = optional(&r[8])?;
    state.missed = optional(&r[9])?.ok_or(INVALID)?;
    state.accepted = requests(r[10].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?;
    let wake = optional(&r[11])?;
    let started = optional(&r[12])?;
    state.through = optional(&r[13])?.ok_or(INVALID)?;
    let last = last(&r[14..], state.revision)?;
    if seq == 0
        || !matches!(digest.len(), 0 | 32)
        || state.revision > seq
        || (!digest.is_empty() && state.revision == 0)
        || ((state.paused || digest.is_empty()) && state.next.is_some())
        || state
            .active
            .is_some_and(|run| run.revision > state.revision)
        || (state.active.is_some() && wake.is_none())
        || (state.active.is_none()
            && (started.is_some() || state.retry.is_some() || wake != state.wake_ms()))
        || (state.needs_drain() && started.is_none())
        || (state.retry.is_some() && (started.is_some() || wake != state.retry))
        || started.is_some_and(|at| {
            wake.is_none_or(|end| end <= at || end - at > i64::from(MAX_TIMEOUT_SECONDS) * 1000)
        })
    {
        return Err(INVALID.into());
    }
    Ok(Row {
        seq,
        encoding,
        digest,
        state,
        last,
        wake,
        started,
    })
}
