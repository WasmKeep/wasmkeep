//! Test-only actor built for WASI 0.3. `GET` returns the counter, `POST`
//! adds one; the query adds a probe:
//!
//! - `memory`: increments and returns an instance-local counter
//! - `spin`: burns guest CPU until the budget cuts it
//! - `sleep=MS`: waits on a 0.3 clock first (a suspended task)
//! - `bg=MS`: leaves a task that adds 1000 after MS, past the response
//! - `fetch=HOST:PORT`: an outbound GET through `wasi:http/client@0.3.0`;
//!   answers `STATUS` or `error: CODE`
//! - `big`: a body of 17 MiB, over the host's 16 MiB cap
//! - `alarm`: sets an alarm now; `on-alarm`, a synchronous export, then
//!   waits on a 0.3 clock and adds 100

wit_bindgen::generate!({
    path: ["../../../../wasmkeep-wit/wit", "../../../../wasmkeep-wit/wasi3"],
    world: "wasmkeep:wasi3/actor",
    generate_all,
});

use exports::wasi::http0_3_0::handler::Guest as Handler;
use wasi::clocks0_3_0::monotonic_clock;
use wasi::http0_3_0::client;
use wasi::http0_3_0::types::{ErrorCode, Fields, Method, Request, Response, Scheme};
use wasmkeep::actor::types::Value;
use wasmkeep::actor::{alarms, storage};

struct Actor;

impl Guest for Actor {
    fn on_init() -> Result<(), String> {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK (id = 1), value INTEGER NOT NULL)",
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
        wit_bindgen::block_on(monotonic_clock::wait_for(1_000_000));
        storage::exec("UPDATE counter SET value = value + 100 WHERE id = 1", &[])
            .map_err(|e| e.message)?;
        Ok(())
    }

    fn on_websocket_open(_conn: u64, _path: String) -> Result<(), String> {
        Err("no WebSockets here".into())
    }

    fn on_websocket_message(_conn: u64, _msg: wasmkeep::actor::websockets::Message) {}

    fn on_websocket_close(_conn: u64, _code: u16, _reason: String) {}
}

fn param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .find_map(|pair| match pair.split_once('=') {
            Some((k, v)) if k == name => Some(v),
            None if pair == name => Some(""),
            _ => None,
        })
}

impl Handler for Actor {
    async fn handle(request: Request) -> Result<Response, ErrorCode> {
        let path = request.get_path_with_query().unwrap_or_default();
        let query = path.split_once('?').map_or("", |(_, q)| q);
        if param(query, "spin").is_some() {
            let mut x: u64 = 1;
            loop {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                if x == 0 {
                    break;
                }
            }
        }
        if let Some(ms) = param(query, "sleep").and_then(|v| v.parse::<u64>().ok()) {
            monotonic_clock::wait_for(ms * 1_000_000).await;
        }
        if let Some(ms) = param(query, "bg").and_then(|v| v.parse::<u64>().ok()) {
            wit_bindgen::spawn_local(async move {
                monotonic_clock::wait_for(ms * 1_000_000).await;
                let _ = storage::exec("UPDATE counter SET value = value + 1000 WHERE id = 1", &[]);
            });
        }
        if param(query, "memory").is_some() {
            use std::sync::atomic::{AtomicU32, Ordering};
            static COUNT: AtomicU32 = AtomicU32::new(0);
            let count = COUNT.fetch_add(1, Ordering::Relaxed) + 1;
            return Ok(respond(200, count.to_string().into_bytes()));
        }
        if let Some(authority) = param(query, "fetch") {
            return Ok(respond(200, fetch(authority).await.into_bytes()));
        }
        if param(query, "big").is_some() {
            return Ok(big());
        }
        if param(query, "alarm").is_some() {
            alarms::set_alarm(0);
        }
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

async fn fetch(authority: &str) -> String {
    let (_, trailers) = wit_future::new(|| Ok(None));
    let (request, _sent) = Request::new(Fields::new(), None, trailers, None);
    let _ = request.set_scheme(Some(&Scheme::Http));
    let _ = request.set_authority(Some(authority));
    let _ = request.set_path_with_query(Some("/"));
    match client::send(request).await {
        Ok(response) => response.get_status_code().to_string(),
        Err(code) => format!("error: {code:?}"),
    }
}

fn respond(status: u16, body: Vec<u8>) -> Response {
    let (mut tx, rx) = wit_stream::new::<u8>();
    let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
    let (response, _sent) = Response::new(Fields::new(), Some(rx), trailers_rx);
    let _ = response.set_status_code(status);
    wit_bindgen::spawn_local(async move {
        let _ = tx.write_all(body).await;
        drop(tx);
        let _ = trailers_tx.write(Ok(None)).await;
    });
    response
}

fn big() -> Response {
    let (mut tx, rx) = wit_stream::new::<u8>();
    let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
    let (response, _sent) = Response::new(Fields::new(), Some(rx), trailers_rx);
    wit_bindgen::spawn_local(async move {
        for _ in 0..17 {
            if !tx.write_all(vec![b'x'; 1 << 20]).await.is_empty() {
                return;
            }
        }
        drop(tx);
        let _ = trailers_tx.write(Ok(None)).await;
    });
    response
}

export!(Actor);
