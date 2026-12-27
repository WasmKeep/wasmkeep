//! One actor per payment, mail or question. Only the inbox takes webhooks.
#![forbid(unsafe_code)]

use std::time::{Duration, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, SqlError, Value, actors, alarms, env, now_ms, params, storage};

struct Shop;

const MAX_REPLY: usize = 64 * 1024;
const HOUR: u64 = 3_600_000;

impl Actor for Shop {
    fn on_init() -> Result<(), String> {
        let table = if actors::self_address().name == "inbox" {
            "CREATE TABLE IF NOT EXISTS inbox (id TEXT PRIMARY KEY, body BLOB NOT NULL)"
        } else {
            "CREATE TABLE IF NOT EXISTS job (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                path TEXT NOT NULL, key TEXT NOT NULL, body BLOB NOT NULL,
                deadline INTEGER NOT NULL, pause_ms INTEGER NOT NULL DEFAULT 1000,
                status INTEGER NOT NULL DEFAULT 202, result BLOB
            )"
        };
        storage::exec(table, &[])
            .map(drop)
            .map_err(|e| e.to_string())
    }

    fn on_alarm() -> Result<(), String> {
        deliver().map_err(|e| e.to_string())
    }
}

// An alarm change joins the actor's open transaction.
fn save(sql: &str, args: &[Value], alarm: Option<u64>) -> Result<(), SqlError> {
    storage::exec("BEGIN", &[])?;
    let result = (|| {
        storage::exec(sql, args)?;
        match alarm {
            Some(at) => alarms::set_alarm(at),
            None => alarms::clear_alarm(),
        }
        storage::exec_durable("COMMIT", &[])?;
        Ok(())
    })();
    if result.is_err() {
        // Cleanup only. A failed commit may already have landed.
        let _ = storage::exec("ROLLBACK", &[]);
    }
    result
}

type Reply = Result<(u16, Vec<u8>), SqlError>;

fn submit(name: &str, path: &str, body: &[u8]) -> Reply {
    let old = storage::query("SELECT path, body FROM job", &[])?;
    if !old.is_empty() {
        if old.get(0, "path").and_then(Value::as_str) != Some(path)
            || old.get(0, "body").and_then(Value::as_bytes) != Some(body)
        {
            return Ok((409, b"name already used".to_vec()));
        }
        // A duplicate must not bring the next attempt forward.
        return result();
    }

    let key = format!("shop-{}-{name}", path.trim_start_matches('/'));
    let now = now_ms();
    let deadline = i64::try_from(now + HOUR).unwrap_or(i64::MAX);
    save(
        "INSERT INTO job (id, path, key, body, deadline) VALUES (1, ?1, ?2, ?3, ?4)",
        &params![path, key, body, deadline],
        Some(now),
    )?;
    Ok((202, b"pending".to_vec()))
}

fn result() -> Reply {
    let row = storage::query("SELECT status, result FROM job", &[])?;
    let Some(status) = row.get(0, "status").and_then(Value::as_i64) else {
        return Ok((404, b"unknown job".to_vec()));
    };
    let body = row
        .get(0, "result")
        .and_then(Value::as_bytes)
        .unwrap_or(b"pending");
    Ok((status as u16, body.to_vec()))
}

fn finish(status: u16, result: &[u8]) -> Result<(), SqlError> {
    save(
        "UPDATE job SET status = ?1, result = ?2",
        &params![status, result],
        None,
    )
}

// Retry-After can be a delay in seconds or an HTTP date.
fn retry_at(now: u64, pause: u64, after: Option<&str>) -> u64 {
    let mut at = now.saturating_add(pause);
    if let Some(value) = after {
        if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
            let seconds = value.parse::<u64>().unwrap_or(u64::MAX);
            at = at.max(now.saturating_add(seconds.saturating_mul(1000)));
        } else if let Ok(date) = httpdate::parse_http_date(value)
            && let Ok(time) = date.duration_since(UNIX_EPOCH)
        {
            at = at.max(time.as_secs() * 1000);
        }
    }
    at
}

#[derive(Debug, PartialEq)]
enum Action {
    Complete(Vec<u8>),
    Refused,
    Retry(u64),
    Check,
}

// These are the test provider's rules. A different API may use different statuses.
fn decide(reply: Result<http::Fetched, String>, now: u64, pause: u64, deadline: u64) -> Action {
    let after = match reply {
        Ok(r) if r.status == 200 && r.body.len() <= MAX_REPLY => return Action::Complete(r.body),
        Ok(ref r) if r.status == 429 || (500..600).contains(&r.status) => {
            r.headers.get("retry-after")
        }
        Ok(r) if (400..500).contains(&r.status) => return Action::Refused,
        Ok(_) => return Action::Check,
        Err(_) => None, // The provider may already have charged the customer.
    };
    let at = retry_at(now, pause, after);
    if at >= deadline {
        Action::Check
    } else {
        Action::Retry(at)
    }
}

fn deliver() -> Result<(), SqlError> {
    let job = storage::query(
        "SELECT path, key, body, deadline, pause_ms FROM job WHERE status = 202",
        &[],
    )?;
    let Some(row) = job.values.first() else {
        return Ok(()); // Already finished.
    };
    use Value::{Blob, Integer, Text};
    let [
        Text(path),
        Text(key),
        Blob(body),
        Integer(deadline),
        Integer(pause),
    ] = row.as_slice()
    else {
        return finish(409, b"check with provider");
    };
    let deadline = *deadline as u64;
    if now_ms() >= deadline {
        return finish(409, b"check with provider");
    }
    let url = format!("{}{path}", env::get("PROVIDER_URL").unwrap_or_default());
    let headers = [("idempotency-key", key.as_str())];
    let reply = http::fetch("POST", &url, &headers, body, Duration::ZERO, MAX_REPLY + 1);
    match decide(reply, now_ms(), *pause as u64, deadline) {
        Action::Complete(body) => finish(200, &body),
        Action::Refused => finish(422, b"refused"),
        Action::Check => finish(409, b"check with provider"),
        Action::Retry(at) => save(
            "UPDATE job SET pause_ms = min(pause_ms * 2, 300000)",
            &[],
            Some(at),
        ),
    }
}

fn signed(body: &[u8], signature: &str, secret: &[u8]) -> bool {
    let Some(hex) = signature.strip_prefix("sha256=") else {
        return false;
    };
    if secret.is_empty() || hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    let mut tag = [0u8; 32];
    for (i, byte) in tag.iter_mut().enumerate() {
        let Ok(value) = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16) else {
            return false;
        };
        *byte = value;
    }
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&tag).is_ok()
}

fn webhook(request: &IncomingRequest, body: &[u8]) -> Reply {
    let headers = http::request_headers(request);
    let mut signatures = headers.get_all("x-signature");
    let secret = env::get("HOOK_SECRET").unwrap_or_default();
    if !signatures
        .next()
        .is_some_and(|s| signed(body, s, secret.as_bytes()))
        || signatures.next().is_some()
    {
        return Ok((401, b"bad signature".to_vec()));
    }
    let event = serde_json::from_slice::<serde_json::Value>(body).ok();
    let Some(id) = event
        .as_ref()
        .and_then(|e| e["id"].as_str())
        .filter(|s| !s.is_empty())
    else {
        return Ok((400, b"missing event id".to_vec()));
    };
    storage::exec_durable(
        "INSERT INTO inbox (id, body) VALUES (?1, ?2) ON CONFLICT (id) DO NOTHING",
        &params![id, body],
    )?;
    Ok((200, b"received".to_vec()))
}

fn route(request: &IncomingRequest) -> Reply {
    let name = actors::self_address().name;
    let path = request.path_with_query().unwrap_or_default();
    let inbox = name == "inbox";
    match (request.method(), path.as_str(), inbox) {
        (Method::Get, "/result", false) => result(),
        (Method::Get, "/count", true) => {
            let rows = storage::query("SELECT count(*) AS n FROM inbox", &[])?;
            let n = rows.get(0, "n").and_then(Value::as_i64).unwrap_or(0);
            Ok((200, n.to_string().into_bytes()))
        }
        (Method::Post, "/webhook", true) | (Method::Post, "/pay" | "/mail" | "/ask", false) => {
            let Some(body) = http::read_body(request, 16 * 1024).filter(|b| !b.is_empty()) else {
                return Ok((400, b"bad body".to_vec()));
            };
            if inbox {
                webhook(request, &body)
            } else if name.len() <= 64
                && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                submit(&name, &path, &body)
            } else {
                Ok((400, b"bad name".to_vec()))
            }
        }
        _ => Ok((404, b"unknown route".to_vec())),
    }
}

impl http::Guest for Shop {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let (status, body) = route(&request).unwrap_or_else(|_| (500, b"storage error".to_vec()));
        http::respond(out, status, "text/plain", &body);
    }
}

wasmkeep_sdk::export!(Shop);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_provider_can_extend_the_pause() {
        assert_eq!(retry_at(1000, 2000, Some("5")), 6000);
        assert_eq!(retry_at(1000, 2000, Some("1")), 3000);
        assert_eq!(
            retry_at(1000, 2000, Some("Thu, 01 Jan 1970 00:00:05 GMT")),
            5000
        );
        assert_eq!(retry_at(1000, 2000, Some("later")), 3000);
        assert_eq!(retry_at(1000, 2000, None), 3000);
        assert_eq!(retry_at(1000, 2000, Some("18446744073709551616")), u64::MAX);
    }

    #[test]
    fn when_to_retry_and_when_to_stop() {
        let reply = |status| {
            Ok(http::Fetched {
                status,
                headers: [("Retry-After", "3")].into_iter().collect(),
                body: Vec::new(),
            })
        };
        let action = |reply| decide(reply, 1000, 1000, 5000);
        assert_eq!(action(Err("lost reply".into())), Action::Retry(2000));
        assert_eq!(action(reply(429)), Action::Retry(4000));
        assert_eq!(action(reply(500)), Action::Retry(4000));
        assert_eq!(action(reply(400)), Action::Refused);
        assert_eq!(action(reply(302)), Action::Check);
        assert_eq!(decide(reply(429), 1000, 1000, 4000), Action::Check);
    }

    #[test]
    fn a_prefix_is_never_an_answer() {
        let answer = |len| {
            let reply = http::Fetched {
                status: 200,
                headers: Default::default(),
                body: vec![b'x'; len],
            };
            decide(Ok(reply), 1000, 1000, 5000)
        };
        assert_eq!(answer(MAX_REPLY), Action::Complete(vec![b'x'; MAX_REPLY]));
        assert_eq!(answer(MAX_REPLY + 1), Action::Check);
    }

    #[test]
    fn only_the_signed_bytes_pass() {
        let body = b"{ \"id\": \"e1\", \"type\": \"paid\" }\n";
        let tag = "sha256=cbd79e16609fd0616bf75d61ae448a4debdbf1278ee6900e03c7ba7d94c05edf";
        assert!(signed(body, tag, b"test-only"));
        assert!(!signed(body.trim_ascii_end(), tag, b"test-only"));
        assert!(!signed(body, tag, b"wrong"));
        assert!(!signed(body, &tag[..tag.len() - 2], b"test-only"));
        assert!(!signed(body, &tag.replace('a', "z"), b"test-only"));
    }
}
