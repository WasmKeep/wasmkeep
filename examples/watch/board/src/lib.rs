//! Watch's private board: one actor (`board/main`) that holds the list of
//! checks, what the probes report, the history and the alerts, and serves a
//! page behind a log-in. It makes no check itself: `watch-probe` does.
//!
//! Every path needs a key, and no setting opens it:
//!
//! - `GET /`: the page. Without the cookie: 401 and the log-in form.
//! - `POST /login` with `key=...`: sets the cookie. `POST /logout` ends it.
//! - `GET /status`, `GET /check?id=...`: what the page shows (JSON).
//! - `GET /list`, `PUT /list`: the file of checks (`watch-checks`). A change
//!   needs `Authorization: Bearer <WATCH_KEY>`; the cookie only reads.
//! - `POST /probe/work`, `POST /probe/report`: for the probes, signed with a
//!   probe's own key, which opens nothing else.
//!
//! Configuration (secrets, or `serve --env board=FILE`):
//!
//! - `WATCH_KEY`: the owner's key, 32 characters or more.
//! - `PROBE_KEYS`: `name:key,name:key`, one per probe, 32 characters or more.
//! - `WEBHOOK_URL`: where alerts go. Without it they stay on the page.
//! - `ALERT_NAMES=yes`: alerts name the checks. Without it they only count.
//!
//! A key that is missing or short closes everything: 503, and no page.
//!
//! One report is one write to the bucket, whatever it holds: the counters of
//! the hour and the day, not each result.

mod access;
mod alerts;
mod judge;
mod list;
mod status;

use std::cell::Cell;

use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, Rows, Value, actors, now_ms, params, storage};

pub(crate) const HOUR_MS: i64 = 3_600_000;
pub(crate) const DAY_MS: i64 = 24 * HOUR_MS;

struct Board;

pub(crate) fn now() -> i64 {
    i64::try_from(now_ms()).unwrap_or(i64::MAX)
}

thread_local! {
    /// Statements run in this event. A report's answer says it, so that a
    /// test can hold it down: each is a call to the host, and an event may
    /// use only so much time.
    pub(crate) static STATEMENTS: Cell<u32> = const { Cell::new(0) };
}

pub(crate) fn exec(sql: &str, params: &[Value]) -> Result<u64, String> {
    STATEMENTS.set(STATEMENTS.get() + 1);
    storage::exec(sql, params).map_err(|e| e.message)
}

pub(crate) fn query(sql: &str, params: &[Value]) -> Result<Rows, String> {
    STATEMENTS.set(STATEMENTS.get() + 1);
    storage::query(sql, params).map_err(|e| e.message)
}

pub(crate) fn int(rows: &Rows, i: usize, column: &str) -> Option<i64> {
    rows.get(i, column).and_then(Value::as_i64)
}

pub(crate) fn text(rows: &Rows, i: usize, column: &str) -> String {
    rows.get(i, column)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// A number kept under a name, 0 at first.
pub(crate) fn setting(key: &str) -> Result<i64, String> {
    let rows = query("SELECT v FROM settings WHERE k = ?1", &params![key])?;
    Ok(int(&rows, 0, "v").unwrap_or(0))
}

pub(crate) fn set(key: &str, value: i64) -> Result<(), String> {
    exec(
        "INSERT INTO settings (k, v) VALUES (?1, ?2) ON CONFLICT (k) DO UPDATE SET v = ?2",
        &params![key, value],
    )
    .map(|_| ())
}

/// Runs `work` in one transaction; `durable` says, once it is done, whether
/// the commit waits until nothing can lose it.
pub(crate) fn transaction<T>(
    work: impl FnOnce() -> Result<T, String>,
    durable: impl FnOnce(&T) -> bool,
) -> Result<T, String> {
    exec("BEGIN", &[])?;
    let done = work().and_then(|value| {
        if durable(&value) {
            STATEMENTS.set(STATEMENTS.get() + 1);
            storage::exec_durable("COMMIT", &[]).map_err(|e| e.message)?;
        } else {
            exec("COMMIT", &[])?;
        }
        Ok(value)
    });
    if done.is_err() {
        let _ = exec("ROLLBACK", &[]);
    }
    done
}

impl Actor for Board {
    fn on_init() -> Result<(), String> {
        for sql in [
            // The list, in the file's order, with the state of each check.
            // cert_told: when a warning on its certificate last went out.
            // unable: times in a row that a probe could not make it.
            "CREATE TABLE IF NOT EXISTS checks (id TEXT PRIMARY KEY, pos INTEGER NOT NULL, json TEXT NOT NULL,
             state TEXT NOT NULL DEFAULT 'unknown', since INTEGER, detail TEXT NOT NULL DEFAULT '',
             ms INTEGER, cert_until INTEGER, cert_told INTEGER,
             unable INTEGER NOT NULL DEFAULT 0, unable_told INTEGER NOT NULL DEFAULT 0)",
            // The last word of each probe on each check.
            "CREATE TABLE IF NOT EXISTS seen (id TEXT NOT NULL, probe TEXT NOT NULL, at INTEGER NOT NULL,
             ok INTEGER, fails INTEGER NOT NULL, detail TEXT NOT NULL, PRIMARY KEY (id, probe)) WITHOUT ROWID",
            // span: 'h' or 'd'; at: the hour's or the day's number since 1970 (UTC).
            "CREATE TABLE IF NOT EXISTS history (span TEXT NOT NULL, id TEXT NOT NULL, at INTEGER NOT NULL,
             n INTEGER NOT NULL, bad INTEGER NOT NULL, PRIMARY KEY (span, id, at)) WITHOUT ROWID",
            "CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, id TEXT NOT NULL,
             state TEXT NOT NULL, detail TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS probes (name TEXT PRIMARY KEY, sent INTEGER NOT NULL, news INTEGER NOT NULL,
             silent INTEGER NOT NULL, turn INTEGER NOT NULL DEFAULT 0)",
            // sent: 1 when the webhook took it, 2 when it refused it for good.
            "CREATE TABLE IF NOT EXISTS alerts (seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, kind TEXT NOT NULL,
             text TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0)",
            "CREATE TABLE IF NOT EXISTS settings (k TEXT PRIMARY KEY, v INTEGER NOT NULL)",
        ] {
            exec(sql, &[])?;
        }
        Ok(())
    }

    fn on_alarm() -> Result<(), String> {
        let Some(keys) = access::keys() else {
            return Ok(());
        };
        transaction(|| judge::silence(&keys, None), |changed| *changed)?;
        alerts::deliver()?;
        alerts::schedule()
    }
}

/// Answers with headers that keep the page out of caches, frames and search
/// engines.
pub(crate) fn answer(
    out: ResponseOutparam,
    status: u16,
    content_type: &str,
    more: &[(&str, &str)],
    body: impl Into<Vec<u8>>,
) {
    let mut headers: Vec<(String, String)> = [
        ("content-type", content_type),
        ("cache-control", "no-store"),
        ("x-content-type-options", "nosniff"),
        ("x-robots-tag", "noindex, nofollow"),
        ("referrer-policy", "no-referrer"),
    ]
    .iter()
    .chain(more)
    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
    .collect();
    if !more.iter().any(|(k, _)| *k == "content-security-policy") {
        headers.push((
            "content-security-policy".into(),
            "default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; connect-src 'self'; \
             form-action 'self'; base-uri 'none'; frame-ancestors 'none'"
                .into(),
        ));
    }
    http::respond_with(
        out,
        &actors::Response {
            status,
            headers,
            body: body.into(),
        },
    );
}

const TEXT: &str = "text/plain; charset=utf-8";
const JSON: &str = "application/json";
const HTML: &str = "text/html; charset=utf-8";

impl http::Guest for Board {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let full = request.path_with_query().unwrap_or_default();
        let (path, search) = full.split_once('?').unwrap_or((&full, ""));
        let method = request.method();
        let Some(keys) = access::keys() else {
            // Never a page on a wrong configuration. The log says why.
            eprintln!("closed: WATCH_KEY or PROBE_KEYS is missing, short or malformed");
            return answer(out, 503, TEXT, &[], "not ready\n");
        };
        // The probes' own door.
        if let Some(what) = path.strip_prefix("/probe/") {
            return match (method, what) {
                (Method::Post, "work" | "report") => judge::probe(&request, out, what, &keys),
                _ => answer(out, 401, TEXT, &[], "no\n"),
            };
        }
        if matches!(method, Method::Post) && path == "/login" {
            return access::login(&request, out, &keys);
        }
        let who = access::who(&request, &keys);
        let read = matches!(method, Method::Get);
        // `who` first: without a key, no answer depends on what exists.
        match (who, path) {
            (access::Who::Nobody, "/") if read => access::form(out, ""),
            (access::Who::Nobody, _) => answer(out, 401, TEXT, &[], "no\n"),
            (_, "/") if read => answer(out, 200, HTML, &[], include_str!("page.html")),
            (_, "/page.js") if read => answer(
                out,
                200,
                "text/javascript; charset=utf-8",
                &[],
                include_str!("page.js"),
            ),
            (_, "/status") if read => json(out, status::all(&keys)),
            (_, "/check") if read => {
                json(out, status::one(search.strip_prefix("id=").unwrap_or("")))
            }
            (_, "/list") if read => json(out, list::read()),
            (access::Who::Owner, "/list") if matches!(method, Method::Put) => {
                let body = http::read_body(&request, 1024 * 1024).unwrap_or_default();
                match list::replace(&body) {
                    Ok(said) => answer(out, 200, JSON, &[], said.to_string() + "\n"),
                    Err((status, why)) => answer(out, status, TEXT, &[], why + "\n"),
                }
            }
            (_, "/logout") if matches!(method, Method::Post) => access::logout(out),
            (_, "/list") => answer(
                out,
                401,
                TEXT,
                &[],
                "a change needs Authorization: Bearer <WATCH_KEY>\n",
            ),
            _ => answer(out, 404, TEXT, &[], "no such page\n"),
        }
    }
}

fn json(out: ResponseOutparam, value: Result<Option<serde_json::Value>, String>) {
    match value {
        Ok(Some(value)) => answer(out, 200, JSON, &[], value.to_string()),
        Ok(None) => answer(out, 404, TEXT, &[], "no such check\n"),
        Err(e) => {
            eprintln!("reading: {e}");
            answer(out, 500, TEXT, &[], "failed\n");
        }
    }
}

wasmkeep_sdk::export!(Board);
