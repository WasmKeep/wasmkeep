//! What the page shows.

use wasmkeep_sdk::params;

use crate::access::Keys;
use crate::judge::SILENT_MS;
use crate::{DAY_MS, HOUR_MS, alerts, int, list, now, query, text};

/// Everything, for the first look.
pub(crate) fn all(keys: &Keys) -> Result<Option<serde_json::Value>, String> {
    let now = now();
    let (hour, day) = (now / HOUR_MS, now / DAY_MS);
    // One row per check: its days added up, its last 24 hours as "at:n:bad".
    let rows = query(
        "SELECT json, state, since, detail, ms, cert_until, unable_told,
         (SELECT group_concat(at || ':' || n || ':' || bad) FROM history h
          WHERE span = 'h' AND h.id = c.id AND at > ?1 - 24) AS hours,
         (SELECT sum(n) || ':' || sum(bad) FROM history h
          WHERE span = 'd' AND h.id = c.id AND at > ?2 - 30) AS d30,
         (SELECT sum(n) || ':' || sum(bad) FROM history h
          WHERE span = 'd' AND h.id = c.id AND at > ?2 - 90) AS d90,
         (SELECT count(*) FROM seen s JOIN probes p ON p.name = s.probe
          WHERE s.id = c.id AND s.ok = 0 AND p.silent = 0) AS failing,
         (SELECT max(at) FROM seen s WHERE s.id = c.id AND s.ok IS NOT NULL) AS last
         FROM checks c ORDER BY pos",
        &params![hour, day],
    )?;
    let checks: Vec<serde_json::Value> = (0..rows.len())
        .filter_map(|i| {
            let check = list::check(&rows, i)?;
            let last = int(&rows, i, "last");
            // Old news is no news, whatever it said.
            let every = i64::try_from(check.every_s()).unwrap_or(60) * 1_000;
            let fresh = last.is_some_and(|at| now - at < 2 * every + SILENT_MS);
            let state = text(&rows, i, "state");
            let mut hours = vec![serde_json::Value::Null; 24];
            for part in text(&rows, i, "hours").split(',') {
                let mut n = part.split(':').filter_map(|v| v.parse::<i64>().ok());
                if let (Some(at), Some(n), Some(bad)) = (n.next(), n.next(), n.next())
                    && let Ok(back) = usize::try_from(hour - at)
                    && back < 24
                {
                    hours[23 - back] = serde_json::json!([n, bad]);
                }
            }
            Some(serde_json::json!({
                "id": check.id, "name": check.name, "group": check.group,
                "kind": check.kind, "target": check.target(), "every_s": check.every_s(),
                "state": if fresh { state } else { "unknown".into() },
                "since": int(&rows, i, "since"), "last": last,
                "detail": text(&rows, i, "detail"), "ms": int(&rows, i, "ms"),
                "failing": int(&rows, i, "failing"),
                "unable": int(&rows, i, "unable_told") == Some(1),
                "cert_until": int(&rows, i, "cert_until"), "cert_days": check.cert_days(),
                "hours": hours, "d30": text(&rows, i, "d30"), "d90": text(&rows, i, "d90"),
            }))
        })
        .collect();
    let rows = query("SELECT name, sent, news, silent FROM probes", &[])?;
    let probes: Vec<serde_json::Value> = keys
        .probes
        .iter()
        .map(|(name, _)| {
            let row = (0..rows.len()).find(|&i| text(&rows, i, "name") == *name);
            let heard = row.filter(|&i| int(&rows, i, "sent") != Some(0));
            let news = heard.and_then(|i| int(&rows, i, "news"));
            serde_json::json!({
                "name": name, "news": news,
                "silent": news.is_none_or(|at| now - at > SILENT_MS),
            })
        })
        .collect();
    let rows = query(
        "SELECT at, id, state, detail FROM events ORDER BY seq DESC LIMIT 30",
        &[],
    )?;
    let kept = query(
        "SELECT count(*) FILTER (WHERE sent = 0) AS waiting,
         count(*) FILTER (WHERE sent = 2 AND at > ?1) AS refused FROM alerts",
        &params![now - 7 * DAY_MS],
    )?;
    Ok(Some(serde_json::json!({
        "now": now, "checks": checks, "probes": probes, "events": events(&rows),
        "webhook": alerts::webhook().is_some(), "waiting": int(&kept, 0, "waiting"),
        "refused": int(&kept, 0, "refused"),
    })))
}

fn events(rows: &wasmkeep_sdk::Rows) -> Vec<serde_json::Value> {
    (0..rows.len())
        .map(|i| {
            serde_json::json!({
                "at": int(rows, i, "at"), "id": text(rows, i, "id"),
                "state": text(rows, i, "state"), "detail": text(rows, i, "detail"),
            })
        })
        .collect()
}

/// One check: the last word of each probe, and its changes.
pub(crate) fn one(id: &str) -> Result<Option<serde_json::Value>, String> {
    if query("SELECT 1 FROM checks WHERE id = ?1", &params![id])?.is_empty() {
        return Ok(None);
    }
    let seen = query(
        "SELECT probe, at, ok, detail FROM seen WHERE id = ?1 ORDER BY probe",
        &params![id],
    )?;
    let seen: Vec<serde_json::Value> = (0..seen.len())
        .map(|i| {
            serde_json::json!({
                "probe": text(&seen, i, "probe"), "at": int(&seen, i, "at"),
                "ok": int(&seen, i, "ok").map(|v| v == 1), "detail": text(&seen, i, "detail"),
            })
        })
        .collect();
    let rows = query(
        "SELECT at, id, state, detail FROM events WHERE id = ?1 ORDER BY seq DESC LIMIT 10",
        &params![id],
    )?;
    Ok(Some(
        serde_json::json!({ "seen": seen, "events": events(&rows) }),
    ))
}
