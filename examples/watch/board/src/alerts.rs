//! Alerts: kept with the change that made them, then sent to one webhook,
//! those of a moment together in one message.

use wasmkeep_sdk::{alarms, env, http, params, storage};

use crate::judge::SILENT_MS;
use crate::{exec, int, now, query, set, setting, text};

/// Waits this long for more changes before it sends: a machine that falls
/// takes many checks with it.
const GATHER_MS: i64 = 10_000;
/// The longest message, in characters: Discord refuses one over 2,000.
const LONGEST: usize = 1_900;
const KEEP: i64 = 500;

pub(crate) fn webhook() -> Option<String> {
    env::get("WEBHOOK_URL").filter(|u| u.starts_with("https://") || u.starts_with("http://"))
}

/// Keeps alerts (kind and text), to send if there is a webhook now: one that
/// is set later does not get the past.
pub(crate) fn add_all(alerts: &[(&str, String)]) -> Result<(), String> {
    if alerts.is_empty() {
        return Ok(());
    }
    exec(
        "INSERT INTO alerts (at, kind, text, sent)
         SELECT ?2, value ->> 0, value ->> 1, ?3 FROM json_each(?1)",
        &params![
            serde_json::json!(alerts).to_string(),
            now(),
            i64::from(webhook().is_none())
        ],
    )?;
    exec(
        "DELETE FROM alerts WHERE seq <= (SELECT max(seq) FROM alerts) - ?1",
        &params![KEEP],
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
            ("unable", "that no probe can make"),
            ("probe", "about the probes or Watch itself"),
        ]
        .iter()
        .filter(|(kind, _)| count(kind) > 0)
        .map(|(kind, words)| format!("{} {words}", count(kind)))
        .collect();
        return format!("Watch: {}. Open Watch for the names.", said.join(", "));
    }
    let mut said = String::new();
    for (i, (_, text)) in alerts.iter().enumerate() {
        let more = format!("And {} more.", alerts.len() - i);
        let length = said.chars().count() + text.chars().count() + more.len() + 1;
        // The last line needs no room for another.
        if length > LONGEST && (i + 1 < alerts.len() || length - more.len() > LONGEST) {
            said.push_str(&more);
            return said;
        }
        said.push_str(text);
        said.push('\n');
    }
    said.trim_end().to_owned()
}

/// Whether a webhook that answers `status` would answer the same to the same
/// message for ever: it refused it, and was not only busy.
fn refused(status: u16) -> bool {
    (300..500).contains(&status) && !matches!(status, 408 | 429)
}

/// Sends what waits, in one message. What a webhook could not take now is
/// kept, and tried again: 30 s later, doubling to an hour. What it refuses is
/// marked, for the page to say, and does not hold up the alerts after it.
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
    let done = match &answer {
        Ok(r) if r.status < 300 => Some(1),
        Ok(r) if refused(r.status) => Some(2),
        _ => None,
    };
    // The URL is a secret: only the status goes to the log.
    let why = answer.map_or_else(|_| "no answer".to_owned(), |r| format!("HTTP {}", r.status));
    if done != Some(1) {
        eprintln!("the webhook did not take {} alerts: {why}", waiting.len());
    }
    if let Some(sent) = done {
        set("tries", 0)?;
        set("retry_at", 0)?;
        let last = int(&rows, rows.len() - 1, "seq").unwrap_or(0);
        return storage::exec_durable(
            "UPDATE alerts SET sent = ?2 WHERE sent = 0 AND seq <= ?1",
            &params![last, sent],
        )
        .map(|_| ())
        .map_err(|e| e.message);
    }
    let tries = setting("tries")?;
    set("tries", tries + 1)?;
    set(
        "retry_at",
        now + (30_000 << tries.clamp(0, 7)).min(3_600_000),
    )
}

#[cfg(test)]
mod tests {
    use super::{message, refused};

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
            "Watch: 2 down, 1 about the probes or Watch itself. Open Watch for the names."
        );
        assert!(message(&alerts, true).contains("secret.example"));
    }

    #[test]
    fn a_message_is_cut_at_a_line_and_counts_the_rest() {
        let long = |n: usize| vec![("down".to_owned(), "é".repeat(400)); n];
        for n in [1, 4, 5, 30] {
            let said = message(&long(n), true);
            assert!(said.chars().count() <= 1_900, "{n}");
            let named = said.lines().filter(|l| l.starts_with('é')).count();
            let more = said.lines().last().unwrap();
            assert_eq!(named, n.min(4));
            assert_eq!(
                more == format!("And {} more.", n - named),
                n > named,
                "{more}"
            );
        }
    }

    #[test]
    fn only_a_webhook_that_may_change_its_mind_is_asked_again() {
        assert!([301, 400, 401, 404, 413].iter().all(|s| refused(*s)));
        assert!([200, 204, 408, 429, 500, 503].iter().all(|s| !refused(*s)));
    }
}
