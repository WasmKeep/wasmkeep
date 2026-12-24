//! Alerts: kept with the change that made them, then sent to one webhook,
//! those of a moment together in one message.

use wasmkeep_sdk::{Value, alarms, env, http, params, storage};

use crate::judge::SILENT_MS;
use crate::{exec, int, now, query, text};

/// Waits this long for more changes before it sends: a machine that falls
/// takes many checks with it.
const GATHER_MS: i64 = 10_000;
/// Alerts named in one message; the rest are counted.
const NAMED: usize = 20;
const KEEP: i64 = 500;

pub(crate) fn webhook() -> Option<String> {
    env::get("WEBHOOK_URL").filter(|u| u.starts_with("https://") || u.starts_with("http://"))
}

/// Keeps an alert, to send if there is a webhook now: one that is set later
/// does not get the past.
pub(crate) fn add(kind: &str, text: &str) -> Result<(), String> {
    exec(
        "INSERT INTO alerts (at, kind, text, sent) VALUES (?1, ?2, ?3, ?4)",
        &params![now(), kind, text, i64::from(webhook().is_none())],
    )?;
    exec(
        "DELETE FROM alerts WHERE seq <= (SELECT max(seq) FROM alerts) - ?1",
        &params![KEEP],
    )
    .map(|_| ())
}

fn setting(key: &str) -> Result<i64, String> {
    let rows = query("SELECT v FROM settings WHERE k = ?1", &params![key])?;
    Ok(text(&rows, 0, "v").parse().unwrap_or(0))
}

fn set(key: &str, value: i64) -> Result<(), String> {
    exec(
        "INSERT INTO settings (k, v) VALUES (?1, ?2) ON CONFLICT (k) DO UPDATE SET v = ?2",
        &params![key, value.to_string()],
    )
    .map(|_| ())
}

/// Sets the actor's one alarm to what comes first: alerts to send, or a probe
/// that would be silent by then.
pub(crate) fn schedule() -> Result<(), String> {
    let first = |sql: &str| query(sql, &[]).map(|rows| int(&rows, 0, "at"));
    let silent = first("SELECT min(news) AS at FROM probes WHERE silent = 0")?
        .map(|news| news + SILENT_MS + 1_000);
    let waiting = if webhook().is_some() {
        first("SELECT min(at) AS at FROM alerts WHERE sent = 0")?
    } else {
        None
    };
    let send = match waiting {
        Some(at) => Some((at + GATHER_MS).max(setting("retry_at")?)),
        None => None,
    };
    if let Some(at) = [silent, send].into_iter().flatten().min() {
        alarms::set_alarm(u64::try_from(at).unwrap_or(0));
    }
    Ok(())
}

/// The message: what happened, with the checks' names only if the owner said
/// so, since a chat is someone else's.
fn message(alerts: &[(String, String)], names: bool) -> String {
    if !names {
        let count = |kind: &str| alerts.iter().filter(|(k, _)| k == kind).count();
        let said: Vec<String> = [
            ("down", "down"),
            ("up", "up again"),
            ("certificate", "with a certificate that ends soon"),
            ("probe", "about the probes"),
        ]
        .iter()
        .filter(|(kind, _)| count(kind) > 0)
        .map(|(kind, words)| format!("{} {words}", count(kind)))
        .collect();
        return format!("Watch: {}. Open Watch for the names.", said.join(", "));
    }
    let mut lines: Vec<&str> = alerts.iter().take(NAMED).map(|(_, t)| t.as_str()).collect();
    let more = format!("And {} more.", alerts.len().saturating_sub(NAMED));
    if alerts.len() > NAMED {
        lines.push(&more);
    }
    lines.join("\n")
}

/// Sends what waits, in one message. What a webhook did not take is kept, and
/// tried again: 30 s later, doubling to an hour.
pub(crate) fn deliver() -> Result<(), String> {
    let now = now();
    let Some(url) = webhook() else {
        return Ok(());
    };
    let rows = query(
        "SELECT seq, at, kind, text FROM alerts WHERE sent = 0 ORDER BY seq",
        &[],
    )?;
    let due = int(&rows, 0, "at").is_some_and(|at| at + GATHER_MS <= now);
    if !due || setting("retry_at")? > now {
        return Ok(());
    }
    let waiting: Vec<(String, String)> = (0..rows.len())
        .map(|i| (text(&rows, i, "kind"), text(&rows, i, "text")))
        .collect();
    let names = env::get("ALERT_NAMES").is_some_and(|v| v.trim() == "yes");
    let said = message(&waiting, names);
    let body = serde_json::json!({ "text": said, "content": said }).to_string();
    let answer = http::fetch(
        "POST",
        &url,
        &[("content-type", "application/json")],
        body.as_bytes(),
        std::time::Duration::from_secs(5),
        1024,
    );
    if answer.as_ref().is_ok_and(|r| r.status < 300) {
        set("tries", 0)?;
        set("retry_at", 0)?;
        let last: Option<&Value> = rows.get(rows.len() - 1, "seq");
        let last = last.and_then(Value::as_i64).unwrap_or(0);
        return storage::exec_durable("UPDATE alerts SET sent = 1 WHERE seq <= ?1", &params![last])
            .map(|_| ())
            .map_err(|e| e.message);
    }
    // The URL is a secret: only the status goes to the log.
    let why = answer.map_or_else(|_| "no answer".to_owned(), |r| format!("HTTP {}", r.status));
    eprintln!("the webhook did not take {} alerts: {why}", waiting.len());
    let tries = setting("tries")?;
    set("tries", tries + 1)?;
    set(
        "retry_at",
        now + (30_000 << tries.clamp(0, 7)).min(3_600_000),
    )
}

#[cfg(test)]
mod tests {
    use super::message;

    #[test]
    fn a_message_names_no_check_unless_told() {
        let alerts = [
            ("down".to_owned(), "DOWN: secret.example".to_owned()),
            ("down".to_owned(), "DOWN: other.example".to_owned()),
            ("probe".to_owned(), "No news from probe a".to_owned()),
        ];
        let quiet = message(&alerts, false);
        assert_eq!(
            quiet,
            "Watch: 2 down, 1 about the probes. Open Watch for the names."
        );
        assert!(message(&alerts, true).contains("secret.example"));
    }
}
