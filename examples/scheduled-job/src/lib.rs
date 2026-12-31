//! The target of a scheduled job: one report for each run (docs/build/scheduled-jobs.md).
#![forbid(unsafe_code)]
use wasmkeep_sdk::http::{self, Guest, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, Caller, SqlError, SqlErrorKind, Value, actors, caller, params, storage};

const SCHEMA: &str = r#"CREATE TABLE IF NOT EXISTS reports (
  run_id TEXT PRIMARY KEY, scheduled_ms INTEGER NOT NULL,
  manual INTEGER NOT NULL, reply TEXT NOT NULL)"#;
const VALID: &str = r#"WITH input(body) AS (VALUES (?))
SELECT CASE WHEN json_valid(body) THEN
  json_type(body) = 'object'
  AND json_extract(body, '$.job') = 'nightly'
  AND json_type(body, '$.scheduled_ms') = 'integer'
  AND json_extract(body, '$.scheduled_ms') >= 0
  AND json_type(body, '$.attempt') = 'integer'
  AND json_extract(body, '$.attempt') BETWEEN 1 AND 100
  AND json_type(body, '$.manual') IN ('true', 'false')
  AND json_type(body, '$.run_id') = 'text'
  AND length(json_extract(body, '$.run_id')) = 64
  AND json_extract(body, '$.run_id') NOT GLOB '*[^0-9a-f]*'
ELSE 0 END AS valid FROM input"#;
const LOOKUP: &str = r#"SELECT reply FROM reports WHERE run_id = json_extract(?, '$.run_id')"#;
const SAVE: &str = r#"WITH input(body) AS (VALUES (?))
INSERT INTO reports (run_id, scheduled_ms, manual, reply)
SELECT json_extract(body, '$.run_id'), json_extract(body, '$.scheduled_ms'),
  json_extract(body, '$.manual'),
  'report:' || json_extract(body, '$.run_id') || ':' ||
  json_extract(body, '$.scheduled_ms') || ':' ||
  CASE json_extract(body, '$.manual') WHEN 1 THEN 'manual' ELSE 'scheduled' END || char(10)
FROM input"#;

struct Reports;
impl Actor for Reports {
    fn on_init() -> Result<(), String> {
        storage::exec(SCHEMA, &[])
            .map(drop)
            .map_err(|e| e.to_string())
    }
}

fn saved(body: &str) -> Result<Vec<u8>, SqlError> {
    let old = storage::query(LOOKUP, &params![body])?;
    if let Some(reply) = old.get(0, "reply").and_then(Value::as_str) {
        return Ok(reply.as_bytes().to_vec());
    }
    storage::exec("BEGIN", &[])?;
    let result = (|| {
        // The report is the effect; its exact answer shares the same row.
        storage::exec(SAVE, &params![body])?;
        let row = storage::query(LOOKUP, &params![body])?;
        let reply = row
            .get(0, "reply")
            .and_then(Value::as_str)
            .ok_or_else(|| SqlError {
                kind: SqlErrorKind::Internal,
                message: "saved reply missing".into(),
            })?
            .as_bytes()
            .to_vec();
        storage::exec_durable("COMMIT", &[])?;
        Ok(reply)
    })();
    if result.is_err() {
        // Cleanup only: a failed commit may already have landed.
        let _ = storage::exec("ROLLBACK", &[]);
    }
    result
}

fn handle(req: &IncomingRequest) -> (u16, Vec<u8>) {
    if !matches!(caller(req), Caller::Actor(a) if a.tenant == actors::self_address().tenant && a.class == "_jobs" && a.name == "nightly")
    {
        return (403, b"forbidden\n".to_vec());
    }
    if req.path_with_query().as_deref() != Some("/daily") {
        return (404, b"not found\n".to_vec());
    }
    if !matches!(req.method(), Method::Post) {
        return (405, b"use POST\n".to_vec());
    }
    let Some(bytes) = http::read_body(req, 4096) else {
        return (400, b"invalid payload\n".to_vec());
    };
    let Ok(body) = std::str::from_utf8(&bytes) else {
        return (400, b"invalid payload\n".to_vec());
    };
    let valid = storage::query(VALID, &params![body]);
    match valid {
        Ok(rows) if rows.get(0, "valid").and_then(Value::as_i64) == Some(1) => {}
        Ok(_) => return (400, b"invalid payload\n".to_vec()),
        Err(_) => return (503, b"storage unavailable\n".to_vec()),
    }
    match saved(body) {
        Ok(reply) => (200, reply),
        Err(_) => (503, b"storage unavailable\n".to_vec()),
    }
}
impl Guest for Reports {
    fn handle(req: IncomingRequest, out: ResponseOutparam) {
        let (status, body) = handle(&req);
        http::respond(out, status, "text/plain", &body);
    }
}
wasmkeep_sdk::export!(Reports);
