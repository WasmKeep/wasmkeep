//! Orders, each kept once however often it is sent:
//!
//! - `POST` with an `idempotency-key` adds the order in the body
//! - `GET` lists the orders, a line for each
//!
//! A client that gets no answer cannot know whether its order was kept, so it sends the
//! same again. The key makes that safe. tests/deaths.rs has the node die at every write.

use wasmkeep_sdk::http::{self, Guest, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, SqlError, params, storage};

struct Orders;

impl Actor for Orders {
    fn on_init() -> Result<(), String> {
        let table = "CREATE TABLE IF NOT EXISTS orders (key TEXT UNIQUE, item TEXT NOT NULL)";
        storage::exec(table, &[]).map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl Guest for Orders {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let answer = match request.method() {
            Method::Get => list(),
            Method::Post => {
                let headers = http::request_headers(&request);
                let item = http::read_body(&request, 1_000).unwrap_or_default();
                add(
                    headers.get("idempotency-key"),
                    &String::from_utf8_lossy(&item),
                )
            }
            _ => return http::respond(out, 405, "text/plain", b"use GET or POST\n"),
        };
        match answer {
            Ok(text) => http::respond(out, 200, "text/plain", text.as_bytes()),
            Err(e) => http::respond(out, 500, "text/plain", format!("{e}\n").as_bytes()),
        }
    }
}

/// Without a key, an order that is sent twice is there twice: `NULL` is never the same.
fn add(key: Option<&str>, item: &str) -> Result<String, SqlError> {
    let sql = "INSERT INTO orders (key, item) VALUES (?1, ?2) ON CONFLICT (key) DO NOTHING";
    storage::exec_durable(sql, &params![key.map(str::to_owned), item])?;
    Ok("kept\n".into())
}

fn list() -> Result<String, SqlError> {
    let rows = storage::query("SELECT item FROM orders ORDER BY rowid", &[])?;
    let line = |i| {
        format!(
            "{}\n",
            rows.get(i, "item").and_then(|v| v.as_str()).unwrap_or("")
        )
    };
    Ok((0..rows.values.len()).map(line).collect())
}

wasmkeep_sdk::export!(Orders);
