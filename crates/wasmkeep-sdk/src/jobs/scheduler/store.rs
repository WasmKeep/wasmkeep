//! Form 1. The actor address identifies the row. The host owns the
//! calendar. Keep its digest to tell a change from a repeated apply.
use super::*;
use crate::wire::{Reader, Writer};
use std::collections::BTreeMap;

const INVALID: &str = "invalid scheduler row";

pub(super) fn init(db: &mut impl Db) -> Result<(), String> {
    db.exec(
        "CREATE TABLE IF NOT EXISTS scheduler (
            id INTEGER PRIMARY KEY CHECK(id=1), form INTEGER NOT NULL,
            app TEXT NOT NULL, seq TEXT NOT NULL, digest BLOB NOT NULL,
            revision TEXT NOT NULL, paused INTEGER NOT NULL, next_ms INTEGER,
            active BLOB, retry_ms INTEGER, missed INTEGER NOT NULL, last TEXT,
            accepted BLOB NOT NULL, wake_ms INTEGER, started_ms INTEGER,
            through_ms INTEGER NOT NULL)",
        &[],
    )?;
    if let Some(row) = db.query("SELECT form FROM scheduler", &[])?.first() {
        check_form(&row[0])?;
    }
    Ok(())
}

fn check_form(form: &Value) -> Result<(), String> {
    if form.as_i64() != Some(1) {
        return Err("unknown scheduler form".into());
    }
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
        && job.class != SCHEDULER_CLASS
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
    (r.is_empty() && run.attempt > 0).then_some(run)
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
        accepted.insert(key.into(), r.u64()?.try_into().ok()?);
    }
    Some(accepted)
}

pub(super) struct Row {
    pub seq: u64,
    pub digest: Vec<u8>,
    pub state: State,
    pub last: Option<String>,
    pub wake: Option<i64>,
    pub started: Option<i64>,
}

impl Row {
    // Never call the target if the durable commit failed. It may have landed.
    pub(super) fn commit(&self, db: &mut impl Env) -> Result<(), String> {
        db.exec("BEGIN", &[])?;
        let result = self
            .save(db)
            .and_then(|()| db.arm(self.wake))
            .and_then(|()| db.exec_durable("COMMIT", &[]).map(drop));
        if result.is_err() {
            let _ = db.exec("ROLLBACK", &[]);
        }
        result
    }

    fn save(&self, db: &mut impl Db) -> Result<(), String> {
        let s = &self.state;
        let mut accepted = Writer::default();
        for (key, until) in &s.accepted {
            accepted.bytes(key.as_bytes()).u64(*until as u64);
        }
        db.exec(
            "INSERT OR REPLACE INTO scheduler VALUES(1,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            &[
                s.app.as_str().into(),
                self.seq.to_string().into(),
                self.digest.as_slice().into(),
                s.revision.to_string().into(),
                s.paused.into(),
                s.next.into(),
                s.active.map(encode_run).into(),
                s.retry.into(),
                s.missed.into(),
                self.last.as_deref().into(),
                accepted.finish().into(),
                self.wake.into(),
                self.started.into(),
                s.through.into(),
            ],
        )?;
        Ok(())
    }
}

fn optional(v: &Value) -> Result<Option<i64>, String> {
    match v {
        Value::Integer(n) => Ok(Some(*n)),
        Value::Null => Ok(None),
        _ => Err(INVALID.into()),
    }
}

pub(super) fn load(db: &mut impl Db, tenant: &str, app: &str, name: &str) -> Result<Row, String> {
    let rows = db.query(
        "SELECT form,app,seq,digest,revision,paused,next_ms,active,retry_ms,
        missed,last,accepted,wake_ms,started_ms,through_ms FROM scheduler WHERE id=1",
        &[],
    )?;
    let mut state = State::empty(tenant, app, name);
    let Some(r) = rows.first() else {
        return Ok(Row {
            seq: 0,
            digest: Vec::new(),
            state,
            last: None,
            wake: None,
            started: None,
        });
    };
    check_form(&r[0])?;
    if r[1].as_str() != Some(app) {
        return Err(INVALID.into());
    }
    let number = |v: &Value| {
        v.as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(INVALID)
    };
    let seq = number(&r[2])?;
    state.revision = number(&r[4])?;
    state.paused = r[5].as_i64().ok_or(INVALID)? != 0;
    state.next = optional(&r[6])?;
    if !r[7].is_null() {
        state.active = Some(decode_run(r[7].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?);
    }
    state.retry = optional(&r[8])?;
    state.missed = r[9].as_i64().ok_or(INVALID)?;
    state.accepted = requests(r[11].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?;
    state.through = r[14].as_i64().ok_or(INVALID)?;
    if state.revision > seq
        || state
            .active
            .is_some_and(|run| run.revision > state.revision)
    {
        return Err(INVALID.into());
    }
    Ok(Row {
        seq,
        digest: r[3].as_bytes().ok_or(INVALID)?.to_vec(),
        state,
        last: r[10].as_str().map(str::to_owned),
        wake: optional(&r[12])?,
        started: optional(&r[13])?,
    })
}
