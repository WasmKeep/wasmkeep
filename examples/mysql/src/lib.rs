//! Orders kept in MySQL or MariaDB, reached through the app's binding `main`
//! (ADR 0032, docs/connect/mysql.md). One actor per customer
//! (`orders/<customer>`); the node holds the server's URL, the actor only
//! names the binding.
//!
//! - `POST /orders` with an `Idempotency-Key` header and the item as the
//!   body: places the order once per key. `201 placed <id>` the first
//!   time, `200 already placed <id>` for the same order, `409` for a conflict.
//! - `GET /orders`: the customer's last ten orders, newest first.
//!
//! The table (docs/connect/mysql.md has it too):
//!
//! ```sql
//! CREATE TABLE orders (
//!     id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
//!     idempotency_key VARCHAR(128) NOT NULL UNIQUE,
//!     customer VARCHAR(128) NOT NULL,
//!     item VARCHAR(256) NOT NULL,
//!     placed DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
//!     KEY (customer, id)
//! ) ENGINE = InnoDB;
//! ```
//!
//! **Why a retry is safe.** The key comes from the caller's request, so a
//! client that resends after a lost answer, an event run again on another
//! node, or this actor retrying after `timeout` or `unknown-outcome` all
//! carry the same key, and `INSERT IGNORE` on the unique key places the
//! order once. The id comes back from `exec` (`last-insert-id`) the first
//! time. A retry gets that id only after the stored key, customer and item match.

use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::mysql::{self, Error, params};
use wasmkeep_sdk::{Actor, actors, headers::Headers};

struct Orders;

impl Actor for Orders {}

const BINDING: &str = "main";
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
/// always for `unavailable` (nothing was sent), and for an unknown outcome
/// only because every write here is keyed. Once an attempt's outcome is
/// unknown, only a success settles it.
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

fn place(customer: &str, key: &str, item: &str) -> Answer {
    // INSERT IGNORE can truncate a value that is too long for its column.
    if customer.chars().count() > 128 {
        return answer(400, "customer name too long\n");
    }
    let placed = with_retry(|| {
        mysql::exec(
            BINDING,
            "INSERT IGNORE INTO orders (idempotency_key, customer, item) VALUES (?, ?, ?)",
            &params![key, customer, item],
        )
    });
    match placed {
        Ok(c) if c.rows == 1 => match c.last_insert_id {
            Some(id) => answer(201, format!("placed {id}\n")),
            None => answer(201, "placed\n"),
        },
        // The key was seen before (by this call's first attempt, or an
        // earlier request): the order it placed.
        Ok(_) => match with_retry(|| {
            mysql::query(
                BINDING,
                "SELECT id, idempotency_key, customer, item FROM orders WHERE idempotency_key = ?",
                &params![key],
            )
        }) {
            Ok(rows) => existing(&rows, customer, key, item),
            Err(e) => failed(&e),
        },
        Err(e) => failed(&e),
    }
}

fn existing(rows: &mysql::Rows, customer: &str, key: &str, item: &str) -> Answer {
    let Some(id) = rows.get(0, "id").and_then(mysql::Value::as_u64) else {
        return answer(500, "the key was seen, its order is gone\n");
    };
    // The unique index can use a case-insensitive collation.
    let stored = |column| rows.get(0, column).and_then(mysql::Value::as_str);
    if stored("idempotency_key") != Some(key)
        || stored("customer") != Some(customer)
        || stored("item") != Some(item)
    {
        return answer(409, "key already used for another order\n");
    }
    answer(200, format!("already placed {id}\n"))
}

fn list(customer: &str) -> Answer {
    // Reads change nothing: any failure is safe to retry.
    let rows = match with_retry(|| {
        mysql::query(
            BINDING,
            "SELECT id, item, placed FROM orders WHERE customer = ? ORDER BY id DESC LIMIT 10",
            &params![customer],
        )
    }) {
        Ok(r) => r,
        Err(e) => return failed(&e),
    };
    let mut text = String::new();
    for i in 0..rows.len() {
        let id = rows
            .get(i, "id")
            .and_then(mysql::Value::as_u64)
            .unwrap_or(0);
        let item = rows
            .get(i, "item")
            .and_then(mysql::Value::as_str)
            .unwrap_or("");
        let placed = rows
            .get(i, "placed")
            .and_then(mysql::Value::as_str)
            .unwrap_or("");
        text.push_str(&format!("{id} {placed} {item}\n"));
    }
    answer(200, text)
}

fn route(method: &Method, path: &str, headers: &Headers, body: &[u8]) -> Answer {
    let customer = actors::self_address().name;
    match (method, path) {
        (Method::Post, "/orders") => {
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
            let Ok(item) = std::str::from_utf8(body) else {
                return answer(400, "the item must be UTF-8 text\n");
            };
            let item = item.trim();
            if item.is_empty() || item.len() > 256 {
                return answer(400, "the item is 1 to 256 bytes of text\n");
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
fn only_the_same_order_gets_the_stored_id() {
    let rows = mysql::Rows {
        columns: ["id", "idempotency_key", "customer", "item"]
            .map(|name| mysql::Column {
                name: name.into(),
                type_code: 0,
                flags: 0,
            })
            .into(),
        values: vec![params![42u64, "Ab", "Ada", "tea"]],
    };
    let same = existing(&rows, "Ada", "Ab", "tea");
    assert_eq!(same.status, 200);
    assert_eq!(same.text, "already placed 42\n");
    for (customer, key, item) in [
        ("Bob", "Ab", "tea"),
        ("Ada", "Ab", "cake"),
        ("Ada", "ab", "tea"),
    ] {
        let conflict = existing(&rows, customer, key, item);
        assert_eq!(conflict.status, 409);
        assert!(!conflict.text.contains("42"));
    }
}
