//! The list of checks: what the owner sends as one file.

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
    let (mut added, mut changed) = (0, 0);
    let gone: Vec<&Check> = before
        .iter()
        .filter(|b| !list.checks.iter().any(|c| c.id == b.id))
        .collect();
    transaction(
        || {
            for c in &gone {
                for table in ["checks", "seen", "history", "events"] {
                    exec(
                        &format!("DELETE FROM {table} WHERE id = ?1"),
                        &params![c.id.as_str()],
                    )?;
                }
            }
            for (pos, c) in list.checks.iter().enumerate() {
                let json = serde_json::to_string(c).map_err(|e| e.to_string())?;
                exec(
                    "INSERT INTO checks (id, pos, json) VALUES (?1, ?2, ?3)
                     ON CONFLICT (id) DO UPDATE SET pos = ?2, json = ?3",
                    &params![c.id.as_str(), i64::try_from(pos).unwrap_or(0), json],
                )?;
                match before.iter().find(|b| b.id == c.id) {
                    None => added += 1,
                    Some(b) if b != c => {
                        changed += 1;
                        if b.kind != c.kind || b.target() != c.target() {
                            // What was seen was seen of another target.
                            exec("DELETE FROM seen WHERE id = ?1", &params![c.id.as_str()])?;
                            exec(
                                "UPDATE checks SET cert_until = NULL, cert_told = NULL, ms = NULL WHERE id = ?1",
                                &params![c.id.as_str()],
                            )?;
                        }
                    }
                    Some(_) => {}
                }
            }
            Ok(())
        },
        |()| true,
    )
    .map_err(|e| (500, e))?;
    alerts::schedule().map_err(|e| (500, e))?;
    Ok(serde_json::json!({
        "checks": list.checks.len(), "added": added, "changed": changed, "removed": gone.len(),
    }))
}
