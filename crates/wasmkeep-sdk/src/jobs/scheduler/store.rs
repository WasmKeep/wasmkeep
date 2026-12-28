//! Form 1. One job per row. Only the earliest row needs a calendar
//! on an alarm. Named zones are shared even on disk.
use super::*;
use crate::wire::{Reader, Writer};
use std::collections::BTreeMap;

const INVALID: &str = "invalid scheduler row";

pub(super) fn init(db: &mut impl Db) -> Result<(), String> {
    // Refuse a future schema before creating any tables beside it.
    if !db
        .query("SELECT 1 FROM sqlite_schema WHERE name='scheduler'", &[])?
        .is_empty()
    {
        meta(db)?;
    }
    // A cut between the table and its version must leave neither.
    db.exec("BEGIN", &[])?;
    let result = create(db).and_then(|()| db.exec("COMMIT", &[]).map(drop));
    if result.is_err() {
        let _ = db.exec("ROLLBACK", &[]);
    }
    result
}

fn create(db: &mut impl Db) -> Result<(), String> {
    for sql in [
        "CREATE TABLE IF NOT EXISTS scheduler (
            id INTEGER PRIMARY KEY CHECK(id=1), form INTEGER NOT NULL,
            app TEXT NOT NULL, seq TEXT NOT NULL, digest BLOB NOT NULL)",
        "INSERT OR IGNORE INTO scheduler VALUES(1,1,'','0',X'')",
        "CREATE TABLE IF NOT EXISTS zones(name TEXT PRIMARY KEY, rules BLOB NOT NULL)",
        "CREATE TABLE IF NOT EXISTS jobs (
            name TEXT PRIMARY KEY, definition BLOB NOT NULL, revision TEXT NOT NULL,
            paused INTEGER NOT NULL, next_ms INTEGER, active BLOB, retry_ms INTEGER,
            missed INTEGER NOT NULL, last TEXT, accepted BLOB NOT NULL, wake_ms INTEGER,
            started_ms INTEGER, through_ms INTEGER NOT NULL)",
        "CREATE INDEX IF NOT EXISTS due ON jobs(wake_ms, name)",
    ] {
        db.exec(sql, &[])?;
    }
    meta(db).map(drop)
}

pub(super) struct Meta {
    pub app: String,
    pub seq: u64,
    pub digest: Vec<u8>,
}

pub(super) fn meta(db: &mut impl Db) -> Result<Meta, String> {
    let rows = db.query("SELECT form,app,seq,digest FROM scheduler WHERE id=1", &[])?;
    let Some(
        [
            Value::Integer(form),
            Value::Text(app),
            Value::Text(seq),
            Value::Blob(digest),
        ],
    ) = rows.first().map(Vec::as_slice)
    else {
        return Err(INVALID.into());
    };
    if *form != 1 {
        return Err(format!("unknown scheduler form {form}"));
    }
    Ok(Meta {
        app: app.clone(),
        seq: seq.parse().map_err(|_| INVALID)?,
        digest: digest.clone(),
    })
}

// Open one transaction even for a clear. A failed durable commit may
// have landed. Never call the target after such an error.
pub(super) fn commit<E: Env>(
    db: &mut E,
    write: impl FnOnce(&mut E) -> Result<(), String>,
) -> Result<(), String> {
    db.exec("BEGIN", &[])?;
    let result = (|| {
        write(db)?;
        let rows = db.query("SELECT min(wake_ms) FROM jobs", &[])?;
        let at = optional(&rows[0][0])?;
        db.arm(at)?;
        db.exec_durable("COMMIT", &[])?;
        Ok(())
    })();
    if result.is_err() {
        let _ = db.exec("ROLLBACK", &[]);
    }
    result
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
    // Check both paths. A future writer might leave a longer timeout
    // in a form 1 row. Never spend an attempt on an unsupported call.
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
    pub job: Job,
    pub state: State,
    pub last: Option<String>,
    pub wake: Option<i64>,
    pub started: Option<i64>,
}

impl Row {
    pub(super) fn save(&self, db: &mut impl Db) -> Result<(), String> {
        let s = &self.state;
        let mut accepted = Writer::default();
        for (key, until) in &s.accepted {
            accepted.bytes(key.as_bytes()).u64(*until as u64);
        }
        db.exec(
            "INSERT OR REPLACE INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            &[
                s.job.as_str().into(),
                self.job.encode().into(),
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

pub(super) fn zone(db: &mut impl Db, name: &str) -> Result<Vec<u8>, String> {
    if name == "UTC" {
        return Ok(Vec::new());
    }
    let mut rows = db.query("SELECT rules FROM zones WHERE name=?", &[name.into()])?;
    match rows.pop().and_then(|mut r| r.pop()) {
        Some(Value::Blob(bytes)) => Ok(bytes),
        _ => Err("missing time zone".into()),
    }
}

pub(super) fn load(
    db: &mut impl Db,
    tenant: &str,
    app: &str,
    name: &str,
) -> Result<Option<Row>, String> {
    let rows = db.query("SELECT definition,revision,paused,next_ms,active,retry_ms,missed,last,accepted,wake_ms,started_ms,through_ms
        FROM jobs WHERE name=?", &[name.into()])?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    let job = definition(r[0].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?;
    let zone = if job.timezone == "UTC" {
        Zone::utc()
    } else {
        Zone::from_tzif(&zone(db, &job.timezone)?)?
    };
    let state = State {
        tenant: tenant.into(),
        app: app.into(),
        job: name.into(),
        revision: r[1].as_str().ok_or(INVALID)?.parse().map_err(|_| INVALID)?,
        schedule: Some(Schedule {
            cron: Cron::parse(&job.cron)?,
            zone,
            attempts: job.attempts,
        }),
        paused: r[2].as_i64().ok_or(INVALID)? != 0,
        next: optional(&r[3])?,
        through: r[11].as_i64().ok_or(INVALID)?,
        active: if r[4].is_null() {
            None
        } else {
            Some(decode_run(r[4].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?)
        },
        retry: optional(&r[5])?,
        missed: r[6].as_i64().ok_or(INVALID)?,
        accepted: requests(r[8].as_bytes().ok_or(INVALID)?).ok_or(INVALID)?,
    };
    if state
        .active
        .is_some_and(|run| run.attempt > job.attempts || run.revision != state.revision)
    {
        return Err(INVALID.into());
    }
    Ok(Some(Row {
        job,
        state,
        last: r[7].as_str().map(str::to_owned),
        wake: optional(&r[9])?,
        started: optional(&r[10])?,
    }))
}
