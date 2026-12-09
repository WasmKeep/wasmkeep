//! Orders kept in PostgreSQL, reached through the app's binding `main`
//! (ADR 0032, docs/connect-postgres.md). One actor per customer
//! (`orders/<customer>`); the node holds the database's URL, the actor
//! only names the binding.
//!
//! - `POST /setup`: creates the two tables if they are missing (a real app
//!   migrates its schema with its own tool).
//! - `POST /orders` with an `Idempotency-Key` header and the item as the
//!   body: places the order once per key. `201 placed <key>` the first time,
//!   `200 already placed <key>` when the key was seen before, `409` when the
//!   key was used for another order.
//! - `GET /orders`: this customer's orders, `<key> <item>` per line, then
//!   `total <n>`.
//!
//! **Why a retry is safe.** The key comes from the caller's request, so a
//! client that resends after a lost answer, an event run again on another
//! node, or this actor retrying after `timeout` or `unknown-outcome` all
//! carry the same key. The order and the customer's count are written by
//! one statement: the insert is `ON CONFLICT (key) DO NOTHING`, and the
//! count is raised only for a row that insert returned, so a second run
//! changes nothing. (A separate `UPDATE ... SET orders = orders + 1` in the
//! same batch would count the order again on every retry.)

use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::pg::{self, Error, params};
use wasmkeep_sdk::{Actor, actors, headers::Headers};

struct Orders;

impl Actor for Orders {}

const BINDING: &str = "main";
/// One retry inside the event: enough to ride over a dropped connection,
/// short enough to stay inside the event's deadline.
const ATTEMPTS: usize = 2;

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS wk_example_orders (
        key text PRIMARY KEY,
        customer text NOT NULL,
        item text NOT NULL,
        placed_at timestamptz NOT NULL DEFAULT now()
    )",
    "CREATE TABLE IF NOT EXISTS wk_example_customers (
        customer text PRIMARY KEY,
        orders bigint NOT NULL
    )",
];

/// The order and the count in one statement: the count moves only when the
/// insert kept a row.
const PLACE: &str = "WITH new AS (
        INSERT INTO wk_example_orders (key, customer, item) VALUES ($1, $2, $3)
        ON CONFLICT (key) DO NOTHING
        RETURNING customer
    )
    INSERT INTO wk_example_customers (customer, orders) SELECT customer, 1 FROM new
    ON CONFLICT (customer) DO UPDATE SET orders = wk_example_customers.orders + 1";

const STORED: &str = "SELECT customer, item FROM wk_example_orders WHERE key = $1";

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
/// unknown, only a success settles it: a later `unavailable` or SQL error
/// says nothing about that attempt, so the unknown outcome is what fails.
fn with_retry<T>(mut call: impl FnMut() -> Result<T, Error>) -> Result<T, Error> {
    let mut unknown = None;
    let mut last = None;
    for _ in 0..ATTEMPTS {
        match call() {
            Ok(v) => return Ok(v),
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
    if e.is_unknown_outcome() {
        // The client resends with the same key: the order lands once.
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

fn setup() -> Answer {
    for sql in SCHEMA {
        match with_retry(|| pg::exec(BINDING, sql, &[])) {
            Ok(_) => {}
            // Two actors creating the same table at once: one wins. The
            // other can see the table (42P07), its row type (42710), or
            // the catalog row (23505) already there.
            Err(e) if matches!(e.sqlstate(), Some("23505" | "42P07" | "42710")) => {}
            Err(e) => return failed(&e),
        }
    }
    answer(200, "ready\n")
}

fn place(customer: &str, key: &str, item: &str) -> Answer {
    let statements = [
        pg::exec_stmt(PLACE, &params![key, customer, item]),
        pg::query_stmt(STORED, &params![key]),
    ];
    let outcomes = match with_retry(|| pg::batch(BINDING, &statements)) {
        Ok(o) => o,
        Err(e) => return failed(&e),
    };
    let placed = outcomes.first().and_then(pg::Outcome::changed) == Some(1);
    let stored = outcomes.get(1).and_then(pg::Outcome::rows);
    let same = stored.is_some_and(|rows| {
        rows.get(0, "customer").and_then(pg::Value::as_str) == Some(customer)
            && rows.get(0, "item").and_then(pg::Value::as_str) == Some(item)
    });
    if placed {
        answer(201, format!("placed {key}\n"))
    } else if same {
        // A retry, or the client resending: the same answer as the first time.
        answer(200, format!("already placed {key}\n"))
    } else {
        answer(409, format!("key {key} was used for another order\n"))
    }
}

fn list(customer: &str) -> Answer {
    let statements = [
        pg::query_stmt(
            "SELECT key, item FROM wk_example_orders WHERE customer = $1 ORDER BY placed_at, key",
            &params![customer],
        ),
        pg::query_stmt(
            "SELECT orders FROM wk_example_customers WHERE customer = $1",
            &params![customer],
        ),
    ];
    // Reads change nothing, so any failure that sent nothing or may have
    // run is safe to retry.
    let outcomes = match with_retry(|| pg::batch(BINDING, &statements)) {
        Ok(o) => o,
        Err(e) => return failed(&e),
    };
    let mut text = String::new();
    if let Some(rows) = outcomes.first().and_then(pg::Outcome::rows) {
        for i in 0..rows.len() {
            let key = rows.get(i, "key").and_then(pg::Value::as_str).unwrap_or("");
            let item = rows
                .get(i, "item")
                .and_then(pg::Value::as_str)
                .unwrap_or("");
            text.push_str(&format!("{key} {item}\n"));
        }
    }
    let total = outcomes
        .get(1)
        .and_then(pg::Outcome::rows)
        .and_then(|r| r.get(0, "orders"))
        .and_then(pg::Value::as_i64)
        .unwrap_or(0);
    text.push_str(&format!("total {total}\n"));
    answer(200, text)
}

fn route(method: &Method, path: &str, headers: &Headers, body: &[u8]) -> Answer {
    let customer = actors::self_address().name;
    match (method, path) {
        (Method::Post, "/setup") => setup(),
        (Method::Post, "/orders") => {
            let key = headers.get("idempotency-key").unwrap_or("").trim();
            let Ok(item) = std::str::from_utf8(body) else {
                return answer(400, "the item must be UTF-8 text\n");
            };
            let item = item.trim();
            if key.is_empty() || key.len() > 128 {
                return answer(
                    400,
                    "an Idempotency-Key header of 1 to 128 bytes is required\n",
                );
            }
            if item.is_empty() {
                return answer(400, "the body names the item\n");
            }
            place(&customer, key, item)
        }
        (Method::Get, "/orders") => list(&customer),
        _ => answer(404, "no such route\n"),
    }
}

impl http::Guest for Orders {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let method = request.method();
        let path = request.path_with_query().unwrap_or_default();
        let headers = http::request_headers(&request);
        let a = match http::read_body(&request, 4096) {
            Some(body) => route(&method, &path, &headers, &body),
            None => answer(413, "the body is limited to 4 KiB\n"),
        };
        let mut headers = Headers::new();
        if a.retry_after {
            headers.set("retry-after", "1");
        }
        http::respond_headers(out, a.status, &headers, a.text.as_bytes());
    }
}

wasmkeep_sdk::export!(Orders);
