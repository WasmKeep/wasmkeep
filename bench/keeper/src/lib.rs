//! The actor of the kill test's cell of apps that begin with this version
//! (`bench/kill/PLAN.md`): what a write leaves in the state, in a file and by a
//! scheduled job, with a text in each that a scan of the bucket can look for.
//!
//! - `POST ACTOR/op?id=ID[&file=BYTES]`: writes a file of that many bytes under `f/ID`
//!   first, if asked, then records ID with the actor's next number in one durable write,
//!   and answers the number. An id already recorded answers its number: a client may send
//!   it again.
//! - `GET ACTOR/export`: every `seq id` pair, one a line, by number.
//! - `GET ACTOR/file?id=ID&from=N`: that file, from byte N on, 8 MiB at most.
//! - `POST ACTOR/record`, from the app's scheduler alone: records the delivery durably, waits
//!   eight seconds, so that a kill can fall between the two, and records the run by its
//!   `run_id`. A run already recorded is answered at once.
//!
//! The text is `WKKILL-<value of MARK>-<id>`: MARK is the class's configuration, so that
//! the same component writes another text in each app.

use std::io::{Read as _, Write as _};

use wasmkeep_sdk::blobs::{self, PutOptions};
use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, Caller, Value, caller, env, params, storage};

struct Keeper;

const SCHEMA: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS ops (seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE, note TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS deliveries (run_id TEXT NOT NULL, attempt INTEGER NOT NULL, at_ms INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, job TEXT NOT NULL, scheduled_ms INTEGER NOT NULL, \
     manual INTEGER NOT NULL, attempt INTEGER NOT NULL, note TEXT NOT NULL)",
];
const INSERT: &str = "INSERT INTO ops (seq, id, note) SELECT COALESCE(MAX(seq), 0) + 1, ?1, ?2 FROM ops WHERE true \
     ON CONFLICT (id) DO UPDATE SET seq = seq";
/// A file's bytes come in blocks of this size, each begun with its number.
const BLOCK: usize = 65_536;
/// The most of a file in one answer.
const PART: u64 = 8 << 20;

type Answer = Result<Vec<u8>, String>;

impl Actor for Keeper {
    fn on_init() -> Result<(), String> {
        for table in SCHEMA {
            storage::exec(table, &[]).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

/// The text that the scan looks for.
fn mark(id: &str) -> String {
    format!("WKKILL-{}-{id}", env::get("MARK").unwrap_or_default())
}

/// Block `n` of a file: its number, then the text again and again.
fn block(line: &[u8], n: usize) -> Vec<u8> {
    let mut out = line.repeat(BLOCK / line.len() + 1);
    out.truncate(BLOCK);
    out[..16].copy_from_slice(format!("{n:015}\n").as_bytes());
    out
}

fn file(id: &str, bytes: usize) -> Result<(), String> {
    let line = format!("{}\n", mark(id)).into_bytes();
    let options = PutOptions::new().content_type("text/plain");
    let key = format!("f/{id}");
    if bytes <= BLOCK {
        return blobs::put(&key, &block(&line, 0)[..bytes], &options)
            .map(drop)
            .map_err(|e| e.to_string());
    }
    let mut out = blobs::open_write(&key, &options).map_err(|e| e.to_string())?;
    for n in 0..bytes.div_ceil(BLOCK) {
        let part = block(&line, n);
        out.write_all(&part[..BLOCK.min(bytes - n * BLOCK)])
            .map_err(|e| e.to_string())?;
    }
    out.finish().map(drop).map_err(|e| e.to_string())
}

fn op(id: &str, bytes: usize) -> Answer {
    if bytes > 0 {
        file(id, bytes)?;
    }
    storage::exec_durable(INSERT, &params![id, mark(id)]).map_err(|e| e.to_string())?;
    let rows = storage::query("SELECT seq FROM ops WHERE id = ?1", &params![id])
        .map_err(|e| e.to_string())?;
    let seq = rows.get(0, "seq").and_then(Value::as_i64);
    Ok(format!("{}\n", seq.ok_or("not found after its write")?).into_bytes())
}

fn export() -> Answer {
    let rows =
        storage::query("SELECT seq, id FROM ops ORDER BY seq", &[]).map_err(|e| e.to_string())?;
    let mut out = String::new();
    for row in 0..rows.len() {
        let seq = rows.get(row, "seq").and_then(Value::as_i64);
        let id = rows.get(row, "id").and_then(Value::as_str);
        if let (Some(seq), Some(id)) = (seq, id) {
            out.push_str(&format!("{seq} {id}\n"));
        }
    }
    Ok(out.into_bytes())
}

/// A delivery by the scheduler: at least once, with the same `run_id` each time.
fn run(body: &str) -> Answer {
    storage::exec_durable(
        "INSERT INTO deliveries SELECT json_extract(?1, '$.run_id'), json_extract(?1, '$.attempt'), \
         CAST(unixepoch('subsec') * 1000 AS INTEGER)",
        &params![body],
    )
    .map_err(|e| e.to_string())?;
    let there = storage::query(
        "SELECT count(*) AS n FROM runs WHERE run_id = json_extract(?1, '$.run_id')",
        &params![body],
    )
    .map_err(|e| e.to_string())?;
    if there.get(0, "n").and_then(Value::as_i64) == Some(0) {
        wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(8_000_000_000).block();
        storage::exec_durable(
            "INSERT INTO runs SELECT json_extract(?1, '$.run_id'), json_extract(?1, '$.job'), \
             json_extract(?1, '$.scheduled_ms'), json_extract(?1, '$.manual'), json_extract(?1, '$.attempt'), \
             ?2 || json_extract(?1, '$.run_id')",
            &params![body, mark("")],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(b"recorded\n".to_vec())
}

fn handle(request: &IncomingRequest) -> (u16, Vec<u8>) {
    let target = request.path_with_query().unwrap_or_default();
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let what = path.trim_end_matches('/').rsplit('/').next().unwrap_or("");
    let asked = |name: &str| {
        query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key == name).then_some(value)
        })
    };
    let id = asked("id").filter(|id| {
        let plain = |b: u8| b.is_ascii_alphanumeric() || b"-._".contains(&b);
        (1..=128).contains(&id.len()) && id.bytes().all(plain)
    });
    let answer = match (request.method(), what, id) {
        (Method::Post, "op", Some(id)) => {
            op(id, asked("file").and_then(|n| n.parse().ok()).unwrap_or(0))
        }
        (Method::Get, "export", _) => export(),
        (Method::Get, "file", Some(id)) => {
            let from = asked("from").and_then(|n| n.parse().ok()).unwrap_or(0);
            match blobs::open_read(&format!("f/{id}"), Some((from, PART))) {
                Ok(Some((_, mut part))) => {
                    let mut body = Vec::new();
                    part.read_to_end(&mut body)
                        .map(|_| body)
                        .map_err(|e| e.to_string())
                }
                Ok(None) => return (404, b"no such file\n".to_vec()),
                Err(e) => Err(e.to_string()),
            }
        }
        (Method::Post, "record", _) => {
            if !matches!(caller(request), Caller::Actor(from) if from.class == "_jobs") {
                return (403, b"for the scheduler\n".to_vec());
            }
            match http::read_body(request, 4096).map(String::from_utf8) {
                Some(Ok(body)) => run(&body),
                _ => return (400, b"no such body\n".to_vec()),
            }
        }
        _ => return (404, b"op, export, file or record\n".to_vec()),
    };
    match answer {
        Ok(body) => (200, body),
        Err(why) => (500, format!("{why}\n").into_bytes()),
    }
}

impl http::Guest for Keeper {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let (status, body) = handle(&request);
        http::respond(out, status, "text/plain", &body);
    }
}

wasmkeep_sdk::export!(Keeper);
