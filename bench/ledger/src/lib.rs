//! A ledger actor, for the benchmarks only. Each actor name is its own
//! ledger:
//!
//! - `POST ?t=<integer>` records the token and answers `ok`
//! - `GET` returns every recorded token, one per line, in insertion order
//! - `POST ACTOR/op?id=<operation id>` records the operation with the actor's
//!   next sequence number in one durable write and answers the number; an
//!   id already recorded answers its number and records nothing, so a
//!   client may send it again
//! - `GET ACTOR/export` returns every `seq id` pair, one per line, in sequence
//!   order (`bench/ledger_check.py` reads it)
//!
//! A counter cannot show every lost write: its increments are
//! interchangeable, so a write that applied without being acknowledged hides
//! one that was acknowledged and lost. Tokens are told apart. A token
//! recorded twice stays twice, so a write applied twice shows too.

use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, params, storage};

mod batch;
use batch::{parse_ids, valid_id};

// A probe sets a mark that survives requests but never hibernation.
// Its export checks the saved state in the same request that wakes the actor.
thread_local! {
    static PROBED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct Ledger;

impl Actor for Ledger {
    #[cfg(feature = "gated")]
    fn on_websocket_open(_conn: u64, _path: String) -> Result<(), String> {
        Ok(())
    }

    fn on_init() -> Result<(), String> {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS ledger (token INTEGER NOT NULL)",
            &[],
        )
        .map_err(|e| e.to_string())?;
        storage::exec(
            "CREATE TABLE IF NOT EXISTS ops (\
             seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE)",
            &[],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl http::Guest for Ledger {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let target = request.path_with_query().unwrap_or_default();
        let path = target
            .split('?')
            .next()
            .unwrap_or_default()
            .trim_end_matches('/');
        match request.method() {
            #[cfg(feature = "gated")]
            Method::Get if last_segment(path) == "page" => {
                let after = query_param(&target, "after")
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or_default();
                send_rows(
                    out,
                    "",
                    storage::query(
                        "SELECT seq, id FROM ops WHERE seq > ?1 ORDER BY seq LIMIT 2000",
                        &params![after],
                    ),
                );
            }
            Method::Get if last_segment(path) == "export" => export(out, ""),
            Method::Get if last_segment(path) == "probe" => {
                let warm = PROBED.with(|seen| seen.replace(true));
                export(out, if warm { "warm\n" } else { "cold\n" });
            }
            Method::Post if last_segment(path) == "op" => operation(&target, out),
            Method::Post if last_segment(path) == "batch" => batch(&target, out),
            Method::Get if last_segment(path) == "head" => {
                match storage::query("SELECT COALESCE(MAX(seq), 0) AS n FROM ops", &[]) {
                    Ok(rows) => match rows.get(0, "n").and_then(|v| v.as_i64()) {
                        Some(n) => {
                            http::respond(out, 200, "text/plain", format!("{n}\n").as_bytes())
                        }
                        None => http::respond(out, 500, "text/plain", b"no head"),
                    },
                    Err(e) => http::respond(out, 500, "text/plain", e.to_string().as_bytes()),
                }
            }
            Method::Get => match storage::query("SELECT token FROM ledger ORDER BY rowid", &[]) {
                Ok(rows) => {
                    let mut body = String::new();
                    for row in 0..rows.len() {
                        if let Some(token) = rows.get(row, "token").and_then(|v| v.as_i64()) {
                            body.push_str(&token.to_string());
                            body.push('\n');
                        }
                    }
                    http::respond(out, 200, "text/plain", body.as_bytes());
                }
                Err(e) => http::respond(out, 500, "text/plain", format!("{e}\n").as_bytes()),
            },
            Method::Post => {
                let path = request.path_with_query().unwrap_or_default();
                let Some(token) = token(&path) else {
                    http::respond(out, 400, "text/plain", b"POST ?t=<integer>\n");
                    return;
                };
                match record(token) {
                    Ok(()) => http::respond(out, 200, "text/plain", b"ok\n"),
                    Err(e) => http::respond(out, 500, "text/plain", format!("{e}\n").as_bytes()),
                }
            }
            _ => http::respond(out, 405, "text/plain", b"use GET or POST\n"),
        }
    }
}

/// `GET ACTOR/export`: every `seq id` pair in sequence order.
fn export(out: ResponseOutparam, prefix: &str) {
    send_rows(
        out,
        prefix,
        storage::query("SELECT seq, id FROM ops ORDER BY seq", &[]),
    );
}

fn send_rows(
    out: ResponseOutparam,
    prefix: &str,
    result: Result<wasmkeep_sdk::Rows, storage::SqlError>,
) {
    match result {
        Ok(rows) => {
            let mut body = prefix.to_owned();
            for row in 0..rows.len() {
                let seq = rows.get(row, "seq").and_then(|v| v.as_i64());
                let id = rows.get(row, "id").and_then(|v| v.as_str());
                if let (Some(seq), Some(id)) = (seq, id) {
                    body.push_str(&format!("{seq} {id}\n"));
                }
            }
            http::respond(out, 200, "text/plain", body.as_bytes());
        }
        Err(e) => http::respond(out, 500, "text/plain", format!("{e}\n").as_bytes()),
    }
}

/// `POST ACTOR/op?id=<id>`: records the operation, answers its sequence number.
fn operation(target: &str, out: ResponseOutparam) {
    let Some(id) = query_param(target, "id").filter(|id| valid_id(id)) else {
        http::respond(
            out,
            400,
            "text/plain",
            b"POST op?id=<1-128 of A-Za-z0-9._-:>\n",
        );
        return;
    };
    #[cfg(feature = "gated")]
    if let Some(way) = query_param(target, "tell") {
        // A plain commit. No flush or other way out before the one under test.
        match storage::exec(INSERT, &params![id]).and_then(|_| sequence(id)) {
            Ok(seq) => {
                tell(way, seq, id);
                http::respond(out, 200, "text/plain", format!("{seq}\n").as_bytes());
            }
            Err(e) => http::respond(out, 500, "text/plain", e.to_string().as_bytes()),
        }
        return;
    }
    match record_operation(id) {
        Ok(seq) => http::respond(out, 200, "text/plain", format!("{seq}\n").as_bytes()),
        Err(e) => http::respond(out, 500, "text/plain", format!("{e}\n").as_bytes()),
    }
}

/// The observer's record counts even if this event never answers.
#[cfg(feature = "gated")]
fn tell(way: &str, seq: i64, id: &str) {
    use wasmkeep_sdk::{Message, actors, env, websockets};
    let pair = format!("{seq}:{id}");
    match way {
        "socket" => {
            let message = Message::Text(pair);
            for conn in websockets::connections() {
                let _ = websockets::send(conn, &message);
            }
        }
        "call" => {
            let call = actors::Request {
                method: "POST".into(),
                path: format!("/op?id={pair}"),
                headers: vec![],
                body: vec![],
            };
            let _ = actors::call("ledger/receipts", &call);
        }
        "fetch" => {
            if let Some(addr) = env::get("RECEIVER") {
                let url = format!("http://{addr}/{pair}");
                let _ = http::fetch(
                    "GET",
                    &url,
                    &[],
                    &[],
                    std::time::Duration::from_secs(5),
                    128,
                );
            }
        }
        _ => {}
    }
}

/// Inserts `(next seq, id)` in one statement, durably. The next number is
/// computed inside the statement, from the table as it stands. An id that is
/// already there conflicts, and the update touches its row without changing
/// it: the call still waits for durability, so an answer for an id whose
/// first write was committed but not yet durable is not given early. A
/// conflict takes no number, so the numbers have no hole.
fn record_operation(id: &str) -> Result<i64, storage::SqlError> {
    storage::exec_durable(INSERT, &params![id])?;
    sequence(id)
}

const INSERT: &str = "INSERT INTO ops (seq, id) \
         SELECT COALESCE(MAX(seq), 0) + 1, ?1 FROM ops WHERE true \
         ON CONFLICT (id) DO UPDATE SET seq = seq";

fn save_batch(ids: &[&str]) -> Result<(), storage::SqlError> {
    storage::exec("BEGIN", &[])?;
    for &id in ids {
        if let Err(error) = storage::exec(INSERT, &params![id]) {
            let _ = storage::exec("ROLLBACK", &[]);
            return Err(error);
        }
    }
    storage::exec_durable("COMMIT", &[])?;
    Ok(())
}

fn batch(target: &str, out: ResponseOutparam) {
    let Some(ids) = target
        .split_once('?')
        .and_then(|(_, q)| q.strip_prefix("ids="))
        .and_then(parse_ids)
    else {
        http::respond(out, 400, "text/plain", b"expected batch?ids=id,id");
        return;
    };
    let result = save_batch(&ids).and_then(|()| {
        let mut body = String::new();
        for id in ids {
            body.push_str(&format!("{} {id}\n", sequence(id)?));
        }
        Ok(body)
    });
    match result {
        Ok(body) => http::respond(out, 200, "text/plain", body.as_bytes()),
        Err(e) => http::respond(out, 500, "text/plain", e.to_string().as_bytes()),
    }
}

fn sequence(id: &str) -> Result<i64, storage::SqlError> {
    let rows = storage::query("SELECT seq FROM ops WHERE id = ?1", &params![id])?;
    rows.get(0, "seq")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| storage::SqlError {
            kind: wasmkeep_sdk::SqlErrorKind::Internal,
            message: "operation not found after its write".into(),
        })
}

/// The last segment of a path.
fn last_segment(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or_default()
}

/// The value of query parameter `name`.
fn query_param<'a>(path_with_query: &'a str, name: &str) -> Option<&'a str> {
    let (_, query) = path_with_query.split_once('?')?;
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then_some(value)
    })
}

/// The `t` query parameter, if it is an integer.
fn token(path_with_query: &str) -> Option<i64> {
    let (_, query) = path_with_query.split_once('?')?;
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix("t="))?
        .parse()
        .ok()
}

/// Records the token: committed locally, or with the `durable` feature,
/// durable before it returns.
fn record(token: i64) -> Result<(), storage::SqlError> {
    const SQL: &str = "INSERT INTO ledger (token) VALUES (?1)";
    if cfg!(feature = "durable") {
        storage::exec_durable(SQL, &params![token])?;
    } else {
        storage::exec(SQL, &params![token])?;
    }
    Ok(())
}

wasmkeep_sdk::export!(Ledger);
