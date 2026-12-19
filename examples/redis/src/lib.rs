//! Visits counted in Redis or Valkey, reached through the app's binding
//! `cache` (ADR 0032, docs/connect-redis.md). One actor per page
//! (`visits/<page>`); the node holds the server's URL, the actor only
//! names the binding.
//!
//! - `POST /visits` with an `Idempotency-Key` header: counts the visit
//!   once per key. `201 counted <n>` the first time, `200 already counted
//!   <n>` when the key was seen before (the count as it is now).
//! - `GET /visits`: the count, and the last five keys counted.
//!
//! **Why a retry is safe.** The key comes from the caller's request, so a
//! client that resends after a lost answer, an event run again on another
//! node, or this actor retrying after `timeout` or `unknown-outcome` all
//! carry the same key. A script marks the key and raises the count only
//! when the mark is new (`SET ... NX`), in one step on the server: a
//! second run changes nothing. A `pipeline` of `SET NX` and `INCR` would
//! not do: the `INCR` runs whether or not the `SET` did.

use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::redis::{self, Error, Value};
use wasmkeep_sdk::{Actor, actors, headers::Headers};

struct Visits;

impl Actor for Visits {}

const BINDING: &str = "cache";
/// One retry inside the event: enough to ride over a dropped connection,
/// short enough to stay inside the event's deadline.
const ATTEMPTS: usize = 2;
/// How long a key is remembered: a client resending later than this
/// counts again.
const KEY_TTL_SECONDS: &str = "86400";

/// KEYS[1] the visit's mark, KEYS[2] the count, KEYS[3] the recent keys;
/// ARGV[1] the key, ARGV[2] the mark's lifetime. Answers `{new, count}`.
const COUNT: &str = "if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[2]) then \
                       local n = redis.call('INCR', KEYS[2]) \
                       redis.call('LPUSH', KEYS[3], ARGV[1]) \
                       redis.call('LTRIM', KEYS[3], 0, 4) \
                       return {1, n} \
                     end \
                     return {0, tonumber(redis.call('GET', KEYS[2]) or '0')}";

struct Answer {
    status: u16,
    text: String,
    retry_after: bool,
}

fn answer(status: u16, text: impl Into<String>) -> Answer {
    Answer {
        status,
        text: text.into(),
        retry_after: false,
    }
}

/// Runs `call` again while its error says a second run is harmless:
/// always for `unavailable` (nothing was sent), and for an unknown outcome
/// only because every write here is keyed. Once an attempt's outcome is
/// unknown, only a success settles it.
fn with_retry<T>(mut call: impl FnMut() -> Result<T, Error>) -> Result<T, Error> {
    let mut unknown = None;
    let mut last = None;
    for _ in 0..ATTEMPTS {
        match call() {
            Ok(v) => return Ok(v),
            Err(e @ Error::Server(_)) => return Err(unknown.unwrap_or(e)),
            Err(e) if e.is_unknown_outcome() => {
                unknown.get_or_insert(e);
            }
            Err(e) if e.is_safe_to_retry() => last = Some(e),
            Err(e) => return Err(unknown.unwrap_or(e)),
        }
    }
    Err(unknown.or(last).unwrap_or(Error::Timeout))
}

fn failed(e: &Error) -> Answer {
    if matches!(e, Error::Server(_)) {
        answer(500, format!("{e}\n"))
    } else if e.is_unknown_outcome() {
        Answer {
            status: 503,
            text: format!("outcome unknown ({e}): resend with the same Idempotency-Key\n"),
            retry_after: true,
        }
    } else if e.is_safe_to_retry() {
        Answer {
            status: 503,
            text: format!("{e}: nothing was written\n"),
            retry_after: true,
        }
    } else {
        answer(500, format!("{e}\n"))
    }
}

fn keys(page: &str) -> (String, String) {
    (
        format!("visits:{page}:count"),
        format!("visits:{page}:recent"),
    )
}

fn count(page: &str, key: &str) -> Answer {
    let (counter, recent) = keys(page);
    let mark = format!("visits:{page}:key:{key}");
    let args = [
        "EVAL",
        COUNT,
        "3",
        &mark,
        &counter,
        &recent,
        key,
        KEY_TTL_SECONDS,
    ];
    let reply = match with_retry(|| redis::command(BINDING, &args)) {
        Ok(v) => v,
        Err(e) => return failed(&e),
    };
    let pair: Vec<i64> = reply
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(Value::as_i64)
        .collect();
    match pair.as_slice() {
        [1, n] => answer(201, format!("counted {n}\n")),
        [_, n] => answer(200, format!("already counted {n}\n")),
        _ => answer(500, format!("unexpected reply {reply:?}\n")),
    }
}

fn show(page: &str) -> Answer {
    let (counter, recent) = keys(page);
    // Reads change nothing: any failure is safe to retry.
    let replies = match with_retry(|| {
        redis::pipeline(
            BINDING,
            &[&["GET", &counter][..], &["LRANGE", &recent, "0", "-1"]],
        )
    }) {
        Ok(r) => r,
        Err(e) => return failed(&e),
    };
    let total = match replies.first() {
        Some(Ok(v)) => v.as_str().unwrap_or("0").to_owned(),
        Some(Err(e)) => return answer(500, format!("{e}\n")),
        None => "0".to_owned(),
    };
    let mut text = format!("total {total}\n");
    if let Some(Ok(Value::Array(items))) = replies.get(1) {
        for item in items {
            text.push_str(&format!("{}\n", item.as_str().unwrap_or("")));
        }
    }
    answer(200, text)
}

fn route(method: &Method, path: &str, headers: &Headers) -> Answer {
    let page = actors::self_address().name;
    match (method, path) {
        (Method::Post, "/visits") => {
            let key = headers.get("idempotency-key").unwrap_or("").trim();
            let valid = !key.is_empty()
                && key.len() <= 128
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !valid {
                return answer(
                    400,
                    "an Idempotency-Key header of 1 to 128 letters, digits, - or _ is required\n",
                );
            }
            count(&page, key)
        }
        (Method::Get, "/visits") => show(&page),
        _ => answer(404, "no such route\n"),
    }
}

impl http::Guest for Visits {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let method = request.method();
        let path = request.path_with_query().unwrap_or_default();
        let headers = http::request_headers(&request);
        let a = route(&method, &path, &headers);
        let mut headers = Headers::new();
        if a.retry_after {
            headers.set("retry-after", "1");
        }
        http::respond_headers(out, a.status, &headers, a.text.as_bytes());
    }
}

wasmkeep_sdk::export!(Visits);
