//! Order events published to NATS, reached through the app's binding
//! `events` (ADR 0032, docs/connect-nats.md). One actor per customer
//! (`orders/<customer>`); the node holds the server's URL and credentials,
//! the actor only names the binding.
//!
//! - `POST /orders` with an `Idempotency-Key` header and the item as the
//!   body: publishes `orders.<customer>` into the JetStream stream that
//!   holds `orders.>`, keyed by `Nats-Msg-Id`. `201 stream <name> seq <n>`
//!   the first time, `409` when the stream had the key but the order
//!   cannot be verified.
//! - `GET /quote?item=<item>`: asks the service listening on
//!   `pricing.quote` (a request with one reply) and answers its reply.
//!
//! The stream is the operator's to create, before the app publishes (the
//! node refuses the JetStream API to guests):
//!
//! ```text
//! nats stream add ORDERS --subjects 'orders.>' --dupe-window 2m --defaults
//! ```
//!
//! **Why a retry is safe.** The key comes from the caller's request, so a
//! client that resends after a lost answer, an event run again on another
//! node, or this actor retrying after `timeout` or `unknown-outcome` all
//! carry the same `Nats-Msg-Id`, and the stream keeps the message once
//! within its duplicate window (`duplicate` in the acknowledgement).

use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::nats::{self, Error};
use wasmkeep_sdk::{Actor, actors, headers::Headers};

struct Orders;

impl Actor for Orders {}

const BINDING: &str = "events";
/// One retry inside the event: enough to ride over a dropped connection,
/// short enough to stay inside the event's deadline.
const ATTEMPTS: usize = 2;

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
/// always when nothing was published, and for an unknown outcome only
/// because every publish here is keyed. Once an attempt's outcome is
/// unknown, only a success settles it.
fn with_retry<T>(keyed: bool, mut call: impl FnMut() -> Result<T, Error>) -> Result<T, Error> {
    let mut unknown = None;
    let mut last = None;
    for _ in 0..ATTEMPTS {
        match call() {
            Ok(v) => return Ok(v),
            Err(e) if keyed && e.is_unknown_outcome() => {
                unknown.get_or_insert(e);
            }
            Err(e) if e.is_safe_to_retry() && !matches!(e, Error::NoResponders) => {
                last = Some(e);
            }
            Err(e) => return Err(unknown.unwrap_or(e)),
        }
    }
    Err(unknown.or(last).unwrap_or(Error::Timeout))
}

fn failed(e: &Error) -> Answer {
    match e {
        Error::NoResponders => answer(503, "nobody listens on that subject\n"),
        _ if e.is_unknown_outcome() => Answer {
            status: 503,
            text: format!("outcome unknown ({e}): resend with the same Idempotency-Key\n"),
            retry_after: true,
        },
        _ if e.is_safe_to_retry() => Answer {
            status: 503,
            text: format!("{e}: nothing was published\n"),
            retry_after: true,
        },
        _ => answer(500, format!("{e}\n")),
    }
}

fn place(customer: &str, key: &str, item: &str) -> Answer {
    let subject = format!("orders.{customer}");
    let headers = [
        nats::header("Nats-Msg-Id", key),
        nats::header("Content-Type", "text/plain"),
    ];
    published(with_retry(true, || {
        nats::publish_to_stream(BINDING, &subject, &headers, item.as_bytes())
    }))
}

fn published(result: Result<nats::Ack, Error>) -> Answer {
    match result {
        // The stream compares only the ID, across all subjects. A lost
        // answer and a different order with the same key look identical.
        Ok(ack) if ack.duplicate => answer(409, "key already used, check the original order\n"),
        Ok(ack) => answer(201, format!("stream {} seq {}\n", ack.stream, ack.sequence)),
        Err(e) => failed(&e),
    }
}

fn quote(item: &str) -> Answer {
    // A request changes nothing here: a retry is harmless.
    match with_retry(false, || {
        nats::request(BINDING, "pricing.quote", item.as_bytes())
    }) {
        Ok(reply) => answer(
            200,
            format!("{}\n", String::from_utf8_lossy(&reply.payload)),
        ),
        Err(e) => failed(&e),
    }
}

/// A subject token: letters, digits, `-` and `_` (no `.`, `*`, `>` or
/// space, which would change the subject).
fn token(s: &str, max: usize) -> bool {
    !s.is_empty()
        && s.len() <= max
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn route(method: &Method, path: &str, headers: &Headers, body: &[u8]) -> Answer {
    let customer = actors::self_address().name;
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    match (method, path) {
        (Method::Post, "/orders") => {
            if !token(&customer, 64) {
                return answer(400, "a customer name is 1 to 64 letters, digits, - or _\n");
            }
            let key = headers.get("idempotency-key").unwrap_or("").trim();
            if !token(key, 128) {
                return answer(
                    400,
                    "an Idempotency-Key header of 1 to 128 letters, digits, - or _ is required\n",
                );
            }
            let Ok(item) = std::str::from_utf8(body) else {
                return answer(400, "the item must be UTF-8 text\n");
            };
            let item = item.trim();
            if item.is_empty() || item.len() > 256 {
                return answer(400, "the item is 1 to 256 bytes of text\n");
            }
            place(&customer, key, item)
        }
        (Method::Get, "/quote") => {
            let item = query
                .split('&')
                .find_map(|p| p.strip_prefix("item="))
                .unwrap_or("");
            if !token(item, 64) {
                return answer(400, "?item= is 1 to 64 letters, digits, - or _\n");
            }
            quote(item)
        }
        _ => answer(404, "no such route\n"),
    }
}

impl http::Guest for Orders {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let method = request.method();
        let path = request.path_with_query().unwrap_or_default();
        let headers = http::request_headers(&request);
        let body = http::read_body(&request, 4096).unwrap_or_default();
        let a = route(&method, &path, &headers, &body);
        let mut headers = Headers::new();
        if a.retry_after {
            headers.set("retry-after", "1");
        }
        http::respond_headers(out, a.status, &headers, a.text.as_bytes());
    }
}

wasmkeep_sdk::export!(Orders);

#[test]
fn a_duplicate_ack_cannot_confirm_the_subject_or_item() {
    let ack = |duplicate| {
        Ok(nats::Ack {
            stream: "ORDERS".into(),
            sequence: 42,
            duplicate,
        })
    };
    assert_eq!(published(ack(false)).status, 201);
    let conflict = published(ack(true));
    assert_eq!(conflict.status, 409);
    assert!(!conflict.text.contains("42"));
}
