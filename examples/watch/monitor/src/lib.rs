//! Watch: one actor per monitored URL. The `hub` creates and configures
//! monitors; each runs its own checks on its alarm.
//!
//! - `PUT /config` (from the hub): `{"url", "every_s", "timeout_ms"}`.
//!   Starts checking at once.
//! - `GET /` : `{"id", "url", "state", "since", "last": {...}, "recent": [...],
//!   "uptime": 0.0..1.0, "pending": n}` (uptime over the kept checks;
//!   `pending`, the alerts kept for the hub).
//! - `DELETE /` (from the hub): stops and deletes the monitor.
//!   Changes from anyone but the hub are refused (403).
//! - WebSocket on the actor: every check as a JSON line, live.
//!
//! On each alarm, when a check is due: one HTTP GET, recorded; when the
//! state flips (two failures in a row to go down, one success to come
//! back), an alert for the hub is kept with the new state and the next
//! number of the monitor's alerts (under a random epoch, drawn once per
//! monitor), in the same transaction, durable before
//! anything is sent. Every alarm then sends the kept alerts, oldest first,
//! a bounded batch at a time, and drops each one the hub acknowledges; one
//! the hub did not take stays and is sent again. The hub takes each number
//! once, so an alert sent again, after a lost answer or a move to a node
//! that missed the drop, is not alerted twice. Alerts left over pull the
//! alarm forward, without a check, until none are. The schedule is the
//! alarm, so it survives hibernation, restarts and moves between nodes.

use serde::{Deserialize, Serialize};
use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, Message, Value, actors, alarms, now_ms, params, storage, websockets};

/// Checks kept per monitor.
const KEEP: i64 = 1_000;
/// Consecutive failures before a monitor counts as down.
const DOWN_AFTER: i64 = 2;
const HUB: &str = "hub/main";
/// Kept alerts read at once: the hub takes up to 16 KiB each, so a batch
/// stays far below a query's result cap.
const BATCH: i64 = 64;
/// Kept alerts sent per alarm; the rest go in the next one, due at once.
const PER_ALARM: usize = 256;

struct Monitor;

#[derive(Deserialize, Serialize, Clone)]
struct Config {
    url: String,
    every_s: u64,
    #[serde(default = "default_timeout")]
    timeout_ms: u64,
}

fn default_timeout() -> u64 {
    5_000
}

#[derive(Serialize)]
struct Check {
    at: i64,
    ok: bool,
    status: Option<i64>,
    ms: i64,
    error: Option<String>,
}

#[derive(Serialize)]
struct Alert<'a> {
    id: &'a str,
    url: &'a str,
    state: &'a str,
    at: i64,
    detail: String,
    /// This monitor's alerts, numbered from 1: the hub takes each once.
    seq: i64,
    /// Random, drawn with this monitor's first alert: a monitor deleted
    /// and made again under the same id numbers from 1 under a new one.
    epoch: &'a str,
}

fn now() -> i64 {
    i64::try_from(now_ms()).unwrap_or(i64::MAX)
}

fn config() -> Option<Config> {
    let rows = storage::query("SELECT json FROM config WHERE id = 1", &[]).ok()?;
    serde_json::from_str(rows.get(0, "json")?.as_str()?).ok()
}

fn meta(key: &str) -> Option<String> {
    let rows = storage::query("SELECT v FROM state WHERE k = ?1", &params![key]).ok()?;
    rows.get(0, "v").and_then(Value::as_str).map(str::to_owned)
}

fn set_meta(key: &str, value: &str) {
    let _ = storage::exec(
        "INSERT INTO state (k, v) VALUES (?1, ?2) ON CONFLICT (k) DO UPDATE SET v = ?2",
        &params![key, value],
    );
}

/// [`set_meta`] that reports a failure, for writes that must hold.
fn set_state(key: &str, value: &str) -> Result<(), String> {
    storage::exec(
        "INSERT INTO state (k, v) VALUES (?1, ?2) ON CONFLICT (k) DO UPDATE SET v = ?2",
        &params![key, value],
    )
    .map(|_| ())
    .map_err(|e| e.message)
}

fn recent(limit: i64) -> Vec<Check> {
    let Ok(rows) = storage::query(
        "SELECT at, ok, status, ms, error FROM checks ORDER BY at DESC LIMIT ?1",
        &params![limit],
    ) else {
        return Vec::new();
    };
    (0..rows.len())
        .map(|i| Check {
            at: rows.get(i, "at").and_then(Value::as_i64).unwrap_or(0),
            ok: rows.get(i, "ok").and_then(Value::as_i64) == Some(1),
            status: rows.get(i, "status").and_then(Value::as_i64),
            ms: rows.get(i, "ms").and_then(Value::as_i64).unwrap_or(0),
            error: rows
                .get(i, "error")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
        .collect()
}

/// What a check calls itself: the site's operator sees who is asking, and
/// which build. Some sites answer a client they cannot name with an error.
const USER_AGENT: &str = concat!("wasmkeep-watch/", env!("CARGO_PKG_VERSION"));

/// One check: a GET, ok for any status below 400.
fn check(cfg: &Config) -> Check {
    let started = now();
    let result = http::fetch(
        "GET",
        &cfg.url,
        &[("user-agent", USER_AGENT)],
        &[],
        std::time::Duration::from_millis(cfg.timeout_ms),
        // Only the status counts: the body is dropped after its first byte.
        1,
    );
    let ms = now() - started;
    match result {
        Ok(r) => Check {
            at: started,
            ok: r.status < 400,
            status: Some(i64::from(r.status)),
            ms,
            error: None,
        },
        Err(e) => Check {
            at: started,
            ok: false,
            status: None,
            ms,
            error: Some(e),
        },
    }
}

/// One alarm: the check, when due, then the kept alerts.
fn alarm() -> Result<(), String> {
    let Some(cfg) = config() else {
        return Ok(()); // not configured (or deleted): nothing to do
    };
    // An alarm pulled forward to send kept alerts does not check early.
    let due = meta("next_check").and_then(|v| v.parse::<i64>().ok());
    let next = match due {
        Some(at) if now() < at => at,
        _ => run_check(&cfg)?,
    };
    let more = tell_hub();
    let next = u64::try_from(next).unwrap_or(0);
    // Kept alerts left over go in the next alarm, at once; so does one the
    // hub did not take, after the host's retry wait when this alarm fails.
    alarms::set_alarm(if matches!(more, Ok(true)) {
        now_ms().min(next)
    } else {
        next
    });
    // A failure here fails the alarm, so it shows in the node's log, but
    // the next check set above stands (the host only moves an alarm due
    // before its retry time): the kept alerts go again with that check.
    more.map(|_| ())
}

/// One check, recorded, and the state flip it makes, if any, with its
/// alert; returns when the next check is due.
fn run_check(cfg: &Config) -> Result<i64, String> {
    let c = check(cfg);
    storage::exec(
        "INSERT INTO checks (at, ok, status, ms, error) VALUES (?1, ?2, ?3, ?4, ?5)",
        &params![c.at, i64::from(c.ok), c.status, c.ms, c.error.clone()],
    )
    .map_err(|e| e.message)?;
    storage::exec(
        "DELETE FROM checks WHERE at < (SELECT min(at) FROM (SELECT at FROM checks ORDER BY at DESC LIMIT ?1))",
        &params![KEEP],
    )
    .map_err(|e| e.message)?;

    // State: down after DOWN_AFTER failures in a row, up after a success.
    let failures = if c.ok {
        0
    } else {
        meta("failures").and_then(|v| v.parse().ok()).unwrap_or(0) + 1
    };
    set_meta("failures", &failures.to_string());
    let previous = meta("state").unwrap_or_else(|| "unknown".into());
    let state = if c.ok {
        "up"
    } else if failures >= DOWN_AFTER {
        "down"
    } else {
        previous.as_str()
    };
    if state != previous {
        // The new state and its alert are kept together: an alert the hub
        // has not taken yet is never lost with the flip already recorded.
        storage::exec("BEGIN", &[]).map_err(|e| e.message)?;
        let flipped = (|| {
            set_state("state", state)?;
            set_state("since", &c.at.to_string())?;
            // The first "up" of a new monitor is not news.
            if previous != "unknown" || state == "down" {
                let detail = match (&c.error, c.status) {
                    (Some(e), _) => e.clone(),
                    (None, Some(s)) => format!("HTTP {s}"),
                    (None, None) => String::new(),
                };
                let me = actors::self_address().name;
                let seq = meta("alert_seq")
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(0)
                    + 1;
                set_state("alert_seq", &seq.to_string())?;
                let epoch = match meta("alert_epoch") {
                    Some(epoch) => epoch,
                    None => {
                        let epoch = format!(
                            "{:016x}",
                            wasmkeep_sdk::wasi::random::random::get_random_u64()
                        );
                        set_state("alert_epoch", &epoch)?;
                        epoch
                    }
                };
                let alert = Alert {
                    id: &me,
                    url: &cfg.url,
                    state,
                    at: c.at,
                    detail,
                    seq,
                    epoch: &epoch,
                };
                storage::exec(
                    "INSERT INTO outbox (body) VALUES (?1)",
                    &params![serde_json::to_string(&alert).unwrap_or_default()],
                )
                .map_err(|e| e.message)?;
            }
            // Durable before the alert is sent: a flip lost after the hub
            // took its alert would number the next alert again, and the hub
            // would take that one as a repeat.
            storage::exec_durable("COMMIT", &[]).map_err(|e| e.message)
        })();
        if let Err(e) = flipped {
            let _ = storage::exec("ROLLBACK", &[]);
            return Err(e);
        }
    }

    let line = serde_json::to_string(&c).unwrap_or_default();
    for conn in websockets::connections() {
        let _ = websockets::send(conn, &Message::Text(line.clone()));
    }
    let every = i64::try_from(cfg.every_s.max(1) * 1_000).unwrap_or(i64::MAX);
    let next = c.at.saturating_add(every);
    set_meta("next_check", &next.to_string());
    Ok(next)
}

/// Sends the kept alerts to the hub, oldest first, in batches of [`BATCH`],
/// up to [`PER_ALARM`], dropping each one it acknowledges; returns whether
/// some are left. The hub records an alert durably before it answers, and
/// takes each of a monitor's numbers once, so sending one again, after a
/// lost answer or from a node that missed its drop, is safe: the drop need
/// not be durable.
fn tell_hub() -> Result<bool, String> {
    let mut sent = 0;
    while sent < PER_ALARM {
        let kept = storage::query(
            "SELECT seq, body FROM outbox ORDER BY seq LIMIT ?1",
            &params![BATCH],
        )
        .map_err(|e| e.message)?;
        if kept.is_empty() {
            return Ok(false);
        }
        sent += kept.len();
        send_kept(&kept)?;
    }
    storage::query("SELECT 1 FROM outbox LIMIT 1", &[])
        .map(|r| !r.is_empty())
        .map_err(|e| e.message)
}

/// Sends `kept` (`seq`, `body`) in order, dropping each one the hub takes.
fn send_kept(kept: &wasmkeep_sdk::Rows) -> Result<(), String> {
    for i in 0..kept.len() {
        let seq = kept.get(i, "seq").and_then(Value::as_i64).unwrap_or(0);
        let body = kept
            .get(i, "body")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .as_bytes()
            .to_vec();
        let response = actors::call(
            HUB,
            &actors::Request {
                method: "POST".into(),
                path: "/alert".into(),
                headers: vec![("content-type".into(), "application/json".into())],
                body,
            },
        )
        .map_err(|e| format!("telling the hub: {e:?}"))?;
        if response.status >= 300 {
            return Err(format!("the hub answered {}", response.status));
        }
        storage::exec("DELETE FROM outbox WHERE seq = ?1", &params![seq]).map_err(|e| e.message)?;
    }
    Ok(())
}

fn status_json() -> serde_json::Value {
    let cfg = config();
    let recent = recent(50);
    let kept = storage::query(
        "SELECT count(*) AS n, coalesce(sum(ok), 0) AS up FROM checks",
        &[],
    )
    .ok();
    let n = kept
        .as_ref()
        .and_then(|r| r.get(0, "n").and_then(Value::as_i64))
        .unwrap_or(0);
    let up = kept
        .as_ref()
        .and_then(|r| r.get(0, "up").and_then(Value::as_i64))
        .unwrap_or(0);
    serde_json::json!({
        "id": actors::self_address().name,
        "url": cfg.as_ref().map(|c| c.url.clone()),
        "every_s": cfg.as_ref().map(|c| c.every_s),
        "state": meta("state").unwrap_or_else(|| "unknown".into()),
        "since": meta("since").and_then(|v| v.parse::<i64>().ok()),
        "checks": n,
        // Alerts kept for the hub, not yet acknowledged.
        "pending": storage::query("SELECT count(*) AS n FROM outbox", &[])
            .ok()
            .and_then(|r| r.get(0, "n").and_then(Value::as_i64))
            .unwrap_or(0),
        "uptime": if n > 0 { up as f64 / n as f64 } else { 1.0 },
        "last": recent.first(),
        "recent": recent,
    })
}

fn json(out: ResponseOutparam, status: u16, value: &serde_json::Value) {
    http::respond(
        out,
        status,
        "application/json",
        serde_json::to_vec(value).unwrap_or_default().as_slice(),
    );
}

impl Actor for Monitor {
    fn on_init() -> Result<(), String> {
        for sql in [
            "CREATE TABLE IF NOT EXISTS config (id INTEGER PRIMARY KEY CHECK (id = 1), json TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS checks (at INTEGER NOT NULL, ok INTEGER NOT NULL, status INTEGER, ms INTEGER NOT NULL, error TEXT)",
            "CREATE INDEX IF NOT EXISTS checks_at ON checks (at)",
            // Alerts kept until the hub acknowledges them.
            "CREATE TABLE IF NOT EXISTS outbox (seq INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        ] {
            storage::exec(sql, &[]).map_err(|e| e.message)?;
        }
        Ok(())
    }

    fn on_alarm() -> Result<(), String> {
        alarm()
    }

    fn on_websocket_open(conn: u64, _path: String) -> Result<(), String> {
        for c in recent(20).iter().rev() {
            let _ = websockets::send(
                conn,
                &Message::Text(serde_json::to_string(c).unwrap_or_default()),
            );
        }
        Ok(())
    }
}

impl http::Guest for Monitor {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let path = request.path_with_query().unwrap_or_default();
        let path = path.split('?').next().unwrap_or("/").to_owned();
        // Changes come from the hub only: the host sets this header on calls
        // between actors ("<tenant>/<class>/<name>") and strips it from
        // outside requests. Without the check, anyone could point a monitor
        // at any URL or delete it, around the hub and its token.
        let from_hub = request
            .headers()
            .get("x-wasmkeep-caller")
            .first()
            .is_some_and(|c| String::from_utf8_lossy(c).split('/').nth(1) == Some("hub"));
        if !matches!(request.method(), Method::Get | Method::Head) && !from_hub {
            return http::respond(out, 403, "text/plain", b"changes go through the hub\n");
        }
        match (request.method(), path.as_str()) {
            (Method::Put, "/config") => {
                let body = http::read_body(&request, 16 * 1024).unwrap_or_default();
                let Ok(cfg) = serde_json::from_slice::<Config>(&body) else {
                    return http::respond(
                        out,
                        400,
                        "text/plain",
                        b"expected {\"url\", \"every_s\"}\n",
                    );
                };
                let text = serde_json::to_string(&cfg).unwrap_or_default();
                if let Err(e) = storage::exec(
                    "INSERT INTO config (id, json) VALUES (1, ?1) ON CONFLICT (id) DO UPDATE SET json = ?1",
                    &params![text],
                ) {
                    return http::respond(out, 500, "text/plain", e.message.as_bytes());
                }
                // First check now.
                if let Err(e) = storage::exec("DELETE FROM state WHERE k = 'next_check'", &[]) {
                    return http::respond(out, 500, "text/plain", e.message.as_bytes());
                }
                alarms::set_alarm(now_ms());
                json(out, 200, &status_json());
            }
            (Method::Get, "/") => json(out, 200, &status_json()),
            (Method::Delete, "/") => {
                storage::delete_self();
                http::respond(out, 200, "text/plain", b"deleted\n");
            }
            _ => http::respond(out, 404, "text/plain", b"no route\n"),
        }
    }
}

wasmkeep_sdk::export!(Monitor);
