//! The counter actor built for WASI 0.3, an experimental world
//! (docs/build/wasi-0-3.md). Each actor name is its own counter:
//!
//! - `GET`  returns the current value
//! - `POST` increments it and returns the new value
//!
//! It serves `wasi:http/handler@0.3.0`, an `async` export, in place of
//! 0.2's `incoming-handler`. Its `wasmkeep:actor` imports are the 0.2
//! world's, unchanged. It needs a node started with
//! `--experimental-wasi-0-3`.

// The 0.2 package directory first, then the 0.3 world beside it.
wit_bindgen::generate!({
    path: ["../../crates/wasmkeep-wit/wit", "../../crates/wasmkeep-wit/wasi3"],
    world: "wasmkeep:wasi3/actor",
    generate_all,
});

use exports::wasi::http0_3_0::handler::Guest as Handler;
use wasi::http0_3_0::types::{ErrorCode, Fields, Method, Request, Response};
use wasmkeep::actor::storage;
use wasmkeep::actor::types::Value;

struct Counter;

impl Guest for Counter {
    fn on_init() -> Result<(), String> {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS counter (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                value INTEGER NOT NULL
            )",
            &[],
        )
        .map_err(|e| e.message)?;
        storage::exec(
            "INSERT OR IGNORE INTO counter (id, value) VALUES (1, 0)",
            &[],
        )
        .map_err(|e| e.message)?;
        Ok(())
    }

    fn on_alarm() -> Result<(), String> {
        Ok(())
    }

    fn on_websocket_open(_conn: u64, _path: String) -> Result<(), String> {
        Err("no WebSockets here".into())
    }

    fn on_websocket_message(_conn: u64, _msg: wasmkeep::actor::websockets::Message) {}

    fn on_websocket_close(_conn: u64, _code: u16, _reason: String) {}
}

impl Handler for Counter {
    async fn handle(request: Request) -> Result<Response, ErrorCode> {
        // A `wasmkeep:actor` call is synchronous: it blocks the instance
        // while it runs, as in the 0.2 world.
        let result = match request.get_method() {
            Method::Get => storage::query("SELECT value FROM counter WHERE id = 1", &[]),
            Method::Post => storage::query(
                "UPDATE counter SET value = value + 1 WHERE id = 1 RETURNING value",
                &[],
            ),
            _ => return Ok(respond(405, b"use GET or POST\n".to_vec())),
        };
        Ok(match result {
            Ok(rows) => {
                let value = match rows.values.first().and_then(|r| r.first()) {
                    Some(Value::Integer(v)) => *v,
                    _ => 0,
                };
                respond(200, format!("{value}\n").into_bytes())
            }
            Err(e) => respond(500, format!("{}\n", e.message).into_bytes()),
        })
    }
}

/// A response whose body a task of the event writes after `handle` has
/// returned: the event ends when that body ends.
fn respond(status: u16, body: Vec<u8>) -> Response {
    let (mut tx, rx) = wit_stream::new::<u8>();
    let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
    let (response, _sent) = Response::new(Fields::new(), Some(rx), trailers_rx);
    let _ = response.set_status_code(status);
    let _ = wit_bindgen::spawn_local(async move {
        let _ = tx.write_all(body).await;
        drop(tx);
        let _ = trailers_tx.write(Ok(None)).await;
    });
    response
}

export!(Counter);
