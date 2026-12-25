//! Test actor for the Redis connector (ADR 0032, section 4), calling
//! `wasmkeep:connect/redis` through the SDK. Routes (the binding is
//! `?b=NAME`, `cache` by default; `?ms=N` is the call's timeout). A
//! command is its arguments, one per line; several commands are separated
//! by lines of `;;`:
//! - `POST /command`: one command; answers the reply's `Debug` form
//! - `POST /pipeline`: several; answers one line per result
//! - `POST /atomic`: several as `MULTI` ... `EXEC`; one line per result
//! - `POST /pg`: one command on a binding of another kind, through
//!   `wasmkeep:connect/postgres` (`SELECT 1`), to see it refused
//!
//! - `GET /redis/QUESTION?KEY`: what every SDK's client must answer alike
//!   ([`langs`])
//!
//! Every error answers `error: ` and its `Debug` form.

mod langs;

use wasmkeep_sdk::Actor;
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::redis::{self, Options, Value};

struct RedisActor;

impl Actor for RedisActor {}

fn query_param(path: &str, key: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    query
        .split('&')
        .find_map(|pair| match pair.split_once('=') {
            Some((k, v)) if k == key => Some(v.to_owned()),
            _ => None,
        })
}

fn command(text: &str) -> Vec<Vec<u8>> {
    text.lines().map(|l| l.as_bytes().to_vec()).collect()
}

fn results(r: &[Result<Value, String>]) -> String {
    r.iter()
        .map(|r| match r {
            Ok(v) => format!("{v:?}"),
            Err(e) => format!("err {e}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

impl http::Guest for RedisActor {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let full = request.path_with_query().unwrap_or_default();
        let path = full.split('?').next().unwrap_or("/").to_owned();
        let binding = query_param(&full, "b").unwrap_or_else(|| "cache".into());
        let options = Options {
            timeout_ms: query_param(&full, "ms").and_then(|v| v.parse().ok()),
        };
        let body = String::from_utf8(http::read_body(&request, 8 << 20).unwrap_or_default())
            .unwrap_or_default();
        let commands: Vec<Vec<Vec<u8>>> = body
            .split("\n;;\n")
            .filter(|s| !s.trim().is_empty())
            .map(command)
            .collect();
        let refs: Vec<&Vec<Vec<u8>>> = commands.iter().collect();
        let answer = match path.as_str() {
            "/command" => match redis::command_with(&binding, &command(&body), &options) {
                Ok(v) => format!("{v:?}"),
                Err(e) => format!("error: {e:?}"),
            },
            "/pipeline" => match redis::pipeline_with(&binding, &refs, &options) {
                Ok(r) => results(&r),
                Err(e) => format!("error: {e:?}"),
            },
            "/atomic" => match redis::atomic_with(&binding, &refs, &options) {
                Ok(r) => results(&r),
                Err(e) => format!("error: {e:?}"),
            },
            "/pg" => match wasmkeep_sdk::pg::query(&binding, "SELECT 1", &[]) {
                Ok(_) => "rows".to_owned(),
                Err(e) => format!("error: {e:?}"),
            },
            _ => match path.strip_prefix("/redis/") {
                Some(question) => langs::answer(question, full.split_once('?').map_or("", |q| q.1)),
                None => "no such route".to_owned(),
            },
        };
        http::respond(out, 200, "text/plain", format!("{answer}\n").as_bytes());
    }
}

wasmkeep_sdk::export!(RedisActor);
