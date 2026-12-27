//! All writes go through the same transaction boundary, also in the crash tests.
use super::run::Run;
use super::{Move, Step, protocol};
use crate::schema::{self, Host, Pattern, Sql, Table};
use crate::{Value, alarms, params, storage};

const FORM: i64 = 1;

pub(crate) const ENGINE: Pattern = Pattern {
    name: "workflow.steps",
    version: FORM,
    tables: &[
        Table {
            name: "wasmkeep_steps",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_steps (id INTEGER PRIMARY KEY CHECK(id=1), form INTEGER NOT NULL, body BLOB NOT NULL)",
            columns: &[("id", "INTEGER"), ("form", "INTEGER"), ("body", "BLOB")],
        },
        Table {
            name: "wasmkeep_steps_result",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_steps_result (pos INTEGER PRIMARY KEY, name TEXT NOT NULL, reply BLOB NOT NULL)",
            columns: &[("pos", "INTEGER"), ("name", "TEXT"), ("reply", "BLOB")],
        },
    ],
};

pub(crate) const HANDLER: Pattern = Pattern {
    name: "workflow.handler",
    version: FORM,
    tables: &[Table {
        name: "wasmkeep_step_reply",
        ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_step_reply (key TEXT PRIMARY KEY, form INTEGER NOT NULL, request BLOB NOT NULL, reply BLOB NOT NULL)",
        columns: &[
            ("key", "TEXT"),
            ("form", "INTEGER"),
            ("request", "BLOB"),
            ("reply", "BLOB"),
        ],
    }],
};

pub(super) fn init(db: &mut impl Sql, pattern: &Pattern) -> Result<(), String> {
    // A replay instance has no saved continuation. Treating it as an
    // empty run could consume its alarm or delete its whole database.
    let other = if pattern.name == ENGINE.name {
        "wasmkeep_step_reply"
    } else {
        "wasmkeep_steps"
    };
    if !db
        .query(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('wasmkeep_wf', ?)",
            &params![other],
        )?
        .is_empty()
    {
        return Err(
            "found a replay workflow or a different workflow role. Use a dedicated class".into(),
        );
    }
    schema::ensure(db, pattern)?;
    for t in pattern.tables {
        db.exec(t.ddl, &[])?;
    }
    Ok(())
}

pub(super) trait Durable: Sql {
    fn alarm(&mut self, at: u64) -> Result<(), String>;
    fn commit(&mut self) -> Result<(), String>;
    fn delete(&mut self) -> Result<(), String>;
}

impl Durable for Host {
    fn alarm(&mut self, at: u64) -> Result<(), String> {
        alarms::set_alarm(at);
        Ok(())
    }
    fn commit(&mut self) -> Result<(), String> {
        storage::exec_durable("COMMIT", &[])
            .map(drop)
            .map_err(|e| e.to_string())
    }
    fn delete(&mut self) -> Result<(), String> {
        storage::delete_self_durable().map_err(|e| e.to_string())
    }
}

fn check(form: &Value) -> Result<(), String> {
    if form.as_i64() != Some(FORM) {
        return Err(format!(
            "unknown workflow row form {form:?}. This build reads form {FORM}"
        ));
    }
    Ok(())
}

// Later forms must keep the row with id = 1 in wasmkeep_steps and mark
// its form. Without it this build sees an empty actor. It can delete the
// database on a request or consume an alarm without setting another.
pub(super) fn load(db: &mut impl Sql) -> Result<Option<Run>, String> {
    let rows = db.query("SELECT form, body FROM wasmkeep_steps WHERE id = 1", &[])?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    check(&row[0])?;
    row[1]
        .as_bytes()
        .and_then(Run::decode)
        .map(Some)
        .ok_or_else(|| "invalid workflow row in form 1".into())
}

// The alarm is part of this transaction. Never send a call or a successful
// answer after a commit error. Only the next event knows which state survived.
pub(super) fn save(
    db: &mut impl Durable,
    run: &Run,
    result: Option<(&Step, Vec<u8>)>,
) -> Result<(), String> {
    db.exec("BEGIN", &[])?;
    let write = || {
        if let Some((step, reply)) = result {
            db.exec(
                "INSERT INTO wasmkeep_steps_result (pos, name, reply) VALUES (?, ?, ?)",
                &params![step.position as i64, step.name.as_str(), reply],
            )?;
        }
        db.exec(
            "INSERT INTO wasmkeep_steps (id, form, body) VALUES (1, ?, ?) \
                 ON CONFLICT(id) DO UPDATE SET body = excluded.body",
            &params![FORM, run.encode()],
        )?;
        db.alarm(run.at)?;
        db.commit()
    };
    write().inspect_err(|_| {
        let _ = db.exec("ROLLBACK", &[]);
    })
}

pub(super) type Answer = Result<(u16, Vec<u8>), String>;

fn check_replies(db: &mut impl Sql) -> Result<(), String> {
    let rows = db.query(
        "SELECT form FROM wasmkeep_step_reply WHERE form IS NOT ? LIMIT 1",
        &params![FORM],
    )?;
    if !rows.is_empty() {
        return Err("unknown workflow row form".into());
    }
    Ok(())
}

// The callback may write to this same transaction. Only a final reply
// commits those writes. A retry must never become a permanent cached answer.
pub(super) fn handle<D: Durable>(
    db: &mut D,
    body: &[u8],
    work: impl FnOnce(&mut D, &Step) -> Result<Option<Move>, String>,
) -> Answer {
    let Some(step) = Step::decode(body) else {
        return Ok((400, b"invalid step".to_vec()));
    };
    check_replies(db)?;
    let rows = db.query(
        "SELECT request, reply FROM wasmkeep_step_reply WHERE key = ?",
        &params![step.key.as_str()],
    )?;
    if let Some(row) = rows.first() {
        if row[0].as_bytes() != Some(body) {
            return Ok((409, b"same key with different work".to_vec()));
        }
        let reply = row[1].as_bytes().ok_or("invalid saved step reply")?;
        if !matches!(
            Move::decode(reply),
            Some(Move::Next { .. } | Move::Done(_) | Move::Fail(_))
        ) {
            return Err("invalid saved step reply".into());
        }
        return Ok((200, reply.to_vec()));
    }
    db.exec("BEGIN", &[])?;
    let write = || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work(db, &step)));
        let answer = match outcome {
            Ok(Ok(answer)) => answer,
            Ok(Err(reason)) => Some(Move::exception(&reason)),
            Err(payload) => {
                let reason = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied());
                Some(Move::exception(reason.unwrap_or_default()))
            }
        };
        let Some(answer) = answer else {
            db.exec("ROLLBACK", &[])?;
            return Ok((404, b"no handler for this definition and step".to_vec()));
        };
        let reply = answer.encode();
        if Move::decode(&reply).is_none() {
            db.exec("ROLLBACK", &[])?;
            return Ok((422, b"invalid or oversized step reply".to_vec()));
        }
        if matches!(answer, Move::Retry { .. }) {
            db.exec("ROLLBACK", &[])?;
        } else {
            db.exec(
                "INSERT INTO wasmkeep_step_reply (key, form, request, reply) VALUES (?, ?, ?, ?)",
                &params![step.key, FORM, body, reply.as_slice()],
            )?;
            db.commit()?;
        }
        Ok((200, reply))
    };
    write().inspect_err(|_| {
        let _ = db.exec("ROLLBACK", &[]);
    })
}

// A delayed cleanup of a previous run must never delete the next run.
pub(super) fn forget(db: &mut impl Durable, body: &[u8]) -> Answer {
    let Some(id) = std::str::from_utf8(body)
        .ok()
        .filter(|s| protocol::handler_run_id(s))
    else {
        return Ok((400, b"invalid run id".to_vec()));
    };
    check_replies(db)?;
    // Removing only the decimal position leaves the full run and its last hyphen.
    if db
        .query(
            "SELECT 1 FROM wasmkeep_step_reply WHERE rtrim(key,'0123456789') IS NOT ? || '-' LIMIT 1",
            &params![id],
        )?
        .is_empty()
    {
        db.delete()?;
    }
    Ok((200, vec![]))
}
