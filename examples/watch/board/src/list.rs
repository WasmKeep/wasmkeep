//! The list of checks: what the owner sends as one file.

use std::collections::{HashMap, HashSet};

use wasmkeep_sdk::{Rows, params};
use watch_checks::{Check, List};

use crate::{alerts, exec, query, text, transaction};

/// Every check, in the file's order.
pub(crate) fn checks() -> Result<Vec<Check>, String> {
    let rows = query("SELECT json FROM checks ORDER BY pos", &[])?;
    Ok((0..rows.len()).filter_map(|i| check(&rows, i)).collect())
}

pub(crate) fn check(rows: &Rows, i: usize) -> Option<Check> {
    serde_json::from_str(&text(rows, i, "json")).ok()
}

/// The file as it can be sent again.
pub(crate) fn read() -> Result<Option<serde_json::Value>, String> {
    let list = List { checks: checks()? };
    serde_json::to_value(&list)
        .map(Some)
        .map_err(|e| e.to_string())
}

/// Takes `body` as the whole list: checks that are not in it go, with their
/// history. Nothing changes if any of it is wrong.
pub(crate) fn replace(body: &[u8]) -> Result<serde_json::Value, (u16, String)> {
    let list = List::parse(body).map_err(|e| (400, e))?;
    let before = checks().map_err(|e| (500, e))?;
    let before: HashMap<&str, &Check> = before.iter().map(|c| (c.id.as_str(), c)).collect();
    let is_new = |c: &&Check| !before.contains_key(c.id.as_str());
    let added = list.checks.iter().filter(is_new).count();
    // Pairs of a check as it was and as it is, if it is not the same.
    let changed: Vec<(&Check, &Check)> = list
        .checks
        .iter()
        .filter_map(|c| Some((*before.get(c.id.as_str())?, c)))
        .filter(|(b, c)| b != c)
        .collect();
    // What was seen of these was seen of another target.
    let moved: Vec<&str> = changed
        .iter()
        .filter(|(b, c)| b.kind != c.kind || b.target() != c.target())
        .map(|(_, c)| c.id.as_str())
        .collect();
    let stay: HashSet<&str> = list.checks.iter().map(|c| c.id.as_str()).collect();
    let gone: Vec<&str> = before
        .keys()
        .copied()
        .filter(|id| !stay.contains(id))
        .collect();
    let rows: Vec<(&str, usize, String)> = list
        .checks
        .iter()
        .enumerate()
        .map(|(pos, c)| Ok((c.id.as_str(), pos, serde_json::to_string(c)?)))
        .collect::<Result<_, serde_json::Error>>()
        .map_err(|e| (500, e.to_string()))?;
    transaction(
        || {
            let ids = serde_json::json!(gone).to_string();
            for table in ["checks", "seen", "history", "events"] {
                if !gone.is_empty() {
                    // `history` begins with the span: both are named, to use
                    // its key.
                    let span = if table == "history" {
                        "span IN ('h', 'd') AND "
                    } else {
                        ""
                    };
                    exec(
                        &format!("DELETE FROM {table} WHERE {span}id IN (SELECT value FROM json_each(?1))"),
                        &params![ids.as_str()],
                    )?;
                }
            }
            exec(
                "INSERT INTO checks (id, pos, json)
                 SELECT value ->> 0, value ->> 1, value ->> 2 FROM json_each(?1) WHERE true
                 ON CONFLICT (id) DO UPDATE SET pos = excluded.pos, json = excluded.json",
                &params![serde_json::json!(rows).to_string()],
            )?;
            if !moved.is_empty() {
                let ids = serde_json::json!(moved).to_string();
                exec(
                    "DELETE FROM seen WHERE id IN (SELECT value FROM json_each(?1))",
                    &params![ids.as_str()],
                )?;
                exec(
                    "UPDATE checks SET cert_until = NULL, cert_told = NULL, ms = NULL
                     WHERE id IN (SELECT value FROM json_each(?1))",
                    &params![ids.as_str()],
                )?;
            }
            Ok(())
        },
        |()| true,
    )
    .map_err(|e| (500, e))?;
    alerts::schedule().map_err(|e| (500, e))?;
    Ok(serde_json::json!({
        "checks": list.checks.len(), "added": added, "changed": changed.len(), "removed": gone.len(),
    }))
}
