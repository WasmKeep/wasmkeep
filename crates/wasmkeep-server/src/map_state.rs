//! What a part of a sharded map (ADR 0049) has been through, by its own database: the
//! numbers of the changes it was in. `actor restore` reads it before it judges the
//! map, and the node again before it replaces the part: a `repair` moves rows, and
//! changes the directory, while the map is held.
//!
//! Not the head of its history: the alarm of a held shard rings every ten seconds.

use wasmkeep_cluster::incarnation::{LEGACY, LIFE_KEY, RESTORES_KEY};
use wasmkeep_storage::{ActorDb, SqlError, SqlValue};

/// A table, and those of its columns that tell.
type Table = (&'static str, &'static [&'static str]);

/// Each part's name and tables. A shard that takes rows
/// raises `seen` with the first page and `ended` with the last, and one that gives
/// some raises `asks` before it asks for the change; its record of the change that
/// runs says how far that is. The keeper numbers each change that it lets in. The
/// directory's version rises with each change that it takes, or shuts out.
const PARTS: [(&str, &[Table]); 3] = [
    (
        "shard",
        &[
            ("wasmkeep_shard_meta", &["seen", "ended", "asks"]),
            ("wasmkeep_shard_change", &["role", "op", "step", "have"]),
        ],
    ),
    (
        "keeper",
        &[(
            "wasmkeep_shard_keeper",
            &["next_shard", "next_op", "current"],
        )],
    ),
    ("directory", &[("wasmkeep_directory_map", &["version"])]),
];

/// What stands in the word for a column that the table lacks. An empty one is `-`.
const MISSING: &str = "?";

/// Whether `word` leaves out something that would show a change: the member has no
/// row in any table that tells, or lacks a column, as one of an SDK from before it.
pub fn is_thin(word: &str) -> bool {
    word == "none" || word.contains(&format!("={MISSING}"))
}

/// One word for the changes that the actor of `db` was in, and for its incarnation,
/// so that another restore of it shows too; `none` if it is no part of a map. Two reads give the same word only if no change came or went on in between,
/// but for the rows that a source deletes at the end of a move, and what an operator
/// drops of a range that is aside.
///
/// # Errors
/// The database does not answer, or a table of one of these names has other columns
/// than a map's.
pub fn of(db: &mut ActorDb) -> Result<String, SqlError> {
    let mut word = String::new();
    for (part, tables) in PARTS {
        for (table, columns) in tables {
            let there = db.host_query(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
                &[SqlValue::Text((*table).into())],
            )?;
            if there.values.is_empty() {
                continue;
            }
            // A table from before one of the columns came has it not.
            let rows = db.host_query(&format!("SELECT * FROM {table} LIMIT 1"), &[])?;
            let Some(row) = rows.values.first() else {
                continue;
            };
            if !word.contains(part) {
                word += &format!("{}{part}", if word.is_empty() { "" } else { "," });
            }
            for column in *columns {
                let at = rows.columns.iter().position(|name| name == column);
                let value = match at.and_then(|at| row.get(at)) {
                    None => MISSING.to_owned(),
                    Some(SqlValue::Integer(n)) => n.to_string(),
                    Some(SqlValue::Text(text)) => text
                        .chars()
                        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                        .take(32)
                        .collect(),
                    _ => "-".to_owned(),
                };
                word += &format!(":{column}={value}");
            }
        }
    }
    if word.is_empty() {
        return Ok("none".into());
    }
    let life = db.meta(LIFE_KEY)?.unwrap_or_else(|| LEGACY.into());
    let restores = db.meta(RESTORES_KEY)?.unwrap_or_else(|| "0".into());
    Ok(format!("{word}:life={life}.{restores}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn word(sql: &[&str]) -> String {
        word_with(sql, &[])
    }
    fn word_with(sql: &[&str], metas: &[(&str, &str)]) -> String {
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
        for (key, value) in metas {
            db.set_meta(key, value).unwrap();
        }
        of(&mut db).unwrap()
    }

    /// Each thing that a move changes at its two shards is in the word, and what
    /// changes without one is not.
    #[test]
    fn a_change_shows_in_the_word_and_an_alarm_does_not() {
        let meta = "CREATE TABLE wasmkeep_shard_meta (id INTEGER, born INTEGER, seen INTEGER, ended INTEGER, asks INTEGER)";
        let row = "INSERT INTO wasmkeep_shard_meta VALUES (1, 1, 3, 2, 9)";
        let change = "CREATE TABLE wasmkeep_shard_change (id INTEGER, role TEXT, op INTEGER, step TEXT, have INTEGER, retry_at INTEGER)";
        let running = "INSERT INTO wasmkeep_shard_change VALUES (1, 'target', 4, 'incoming', 2, 5)";
        let shard = [meta, row, change, running];
        let with = |more: &[&str]| word(&[&shard[..], more].concat());
        assert_eq!(
            with(&[]),
            "shard:seen=3:ended=2:asks=9:role=target:op=4:step=incoming:have=2:life=0.0"
        );
        assert_eq!(word(&shard[..3]), "shard:seen=3:ended=2:asks=9:life=0.0");
        for sql in [
            "UPDATE wasmkeep_shard_meta SET seen = 4",
            "UPDATE wasmkeep_shard_meta SET ended = 4",
            "UPDATE wasmkeep_shard_meta SET asks = 10",
            "UPDATE wasmkeep_shard_change SET op = NULL",
            "UPDATE wasmkeep_shard_change SET step = 'open'",
            "UPDATE wasmkeep_shard_change SET have = 3",
            "DELETE FROM wasmkeep_shard_change",
        ] {
            assert_ne!(with(&[sql]), with(&[]), "{sql}");
        }
        let alarm = "UPDATE wasmkeep_shard_change SET retry_at = 6";
        assert_eq!(with(&[alarm]), with(&[]));
        assert_eq!(word(&[]), "none");
        assert_eq!(word(&[meta]), "none");
        // From an SDK before the column.
        let old = "CREATE TABLE wasmkeep_shard_meta (id INTEGER, seen INTEGER)";
        let old = word(&[old, "INSERT INTO wasmkeep_shard_meta VALUES (1, 3)"]);
        assert_eq!(old, "shard:seen=3:ended=?:asks=?:life=0.0");
        assert!(is_thin(&old) && is_thin("none"));
        // What is empty for now is no lack.
        assert!(!is_thin(&with(&[
            "UPDATE wasmkeep_shard_change SET op = NULL"
        ])));
        // Put back to the same counters, or deleted and made again, it is another.
        let life = "0123456789abcdef0123456789abcdef";
        let own = |metas: &[(&str, &str)]| word_with(&shard, metas);
        let first = own(&[(LIFE_KEY, life)]);
        assert!(first.ends_with(&format!(":life={life}.0")), "{first}");
        assert_ne!(own(&[(LIFE_KEY, life), (RESTORES_KEY, "1")]), first);
        assert_ne!(with(&[]), first);
        let keeper = "CREATE TABLE wasmkeep_shard_keeper (next_shard INTEGER, next_op INTEGER, current INTEGER)";
        let keeper = word(&[
            keeper,
            "INSERT INTO wasmkeep_shard_keeper VALUES (2, 5, NULL)",
        ]);
        assert_eq!(keeper, "keeper:next_shard=2:next_op=5:current=-:life=0.0");
        let map = "CREATE TABLE wasmkeep_directory_map (owner TEXT, version INTEGER)";
        let map = word(&[map, "INSERT INTO wasmkeep_directory_map VALUES ('a b', 7)"]);
        assert_eq!(map, "directory:version=7:life=0.0");
    }
}
