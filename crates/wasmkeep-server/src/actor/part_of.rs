//! Whether an actor is a part of something larger that the SDKs build of several
//! actors. None of these parts ends alone: another actor names it, or counts on
//! what it holds, and takes an empty one in its place for the one it knew.
//!
//! - A sharded map (ADR 0049): a shard made anew gets the range of the old one,
//!   without its rows. Without the keeper nobody knows which shard has what.
//! - An aggregation tree (ADR 0047): a leaf made anew numbers its batches from 1
//!   again. Its parent has those numbers, drops them and answers that it has them.
//! - A large room (ADR 0040): an edge made anew refuses every client, and a pusher
//!   made anew pushes to an edge that nobody is sent to. The room itself is no
//!   part: it goes on without its history.
//! - A directory names the actors of any of them, and its owner makes it once.

use wasmkeep_storage::{ActorDb, SqlError, SqlValue};

/// The tables that tell, once they have a row, and the reason for
/// `wasmkeep_expiry_kept_total`. The Rust and TypeScript SDKs share them; a name
/// tells nothing, since an app chooses its classes.
const TABLES: [(&str, &str); 7] = [
    ("wasmkeep_shard_keeper", "sharded_map"),
    ("wasmkeep_shard_meta", "sharded_map"),
    ("wasmkeep_shard_ranges", "sharded_map"),
    ("wasmkeep_aggregate_meta", "aggregation_tree"),
    ("wasmkeep_edge", "large_room"),
    ("wasmkeep_room_scale", "large_room"),
    ("wasmkeep_directory_map", "directory"),
];

/// What the actor of `db` is a part of, if anything.
///
/// # Errors
/// The database does not answer.
pub(super) fn what(db: &mut ActorDb) -> Result<Option<&'static str>, SqlError> {
    for (table, whole) in TABLES {
        let there = db.host_query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
            &[SqlValue::Text(table.into())],
        )?;
        if there.values.is_empty() {
            continue;
        }
        let row = db.host_query(&format!("SELECT 1 FROM {table} LIMIT 1"), &[])?;
        if !row.values.is_empty() {
            return Ok(Some(whole));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(sql: &[&str]) -> Option<&'static str> {
        let dir = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(dir.path());
        let mut db = wasmkeep_storage::Storage::new(config, state)
            .open("c", "a")
            .unwrap();
        for sql in sql {
            db.exec(sql, &[]).unwrap();
        }
        what(&mut db).unwrap()
    }

    #[test]
    fn a_part_is_known_by_a_row_in_its_table() {
        assert_eq!(of(&[]), None);
        for (table, whole) in TABLES {
            let made = format!("CREATE TABLE {table} (id INTEGER)");
            assert_eq!(of(&[&made]), None, "{table}: made, and never used");
            let row = format!("INSERT INTO {table} VALUES (1)");
            assert_eq!(of(&[&made, &row]), Some(whole), "{table}");
            assert!(crate::metrics::EXPIRY_KEPT_REASONS.contains(&whole));
        }
    }

    /// What the SDKs keep in an actor that stands alone.
    #[test]
    fn an_actor_that_stands_alone_is_no_part() {
        for table in [
            "wasmkeep_kv",
            "wasmkeep_queue",
            "wasmkeep_wf",
            "wasmkeep_room_history",
            "wasmkeep_room_epochs",
        ] {
            let made = format!("CREATE TABLE {table} (id INTEGER)");
            let row = format!("INSERT INTO {table} VALUES (1)");
            assert_eq!(of(&[&made, &row]), None, "{table}");
        }
    }
}
