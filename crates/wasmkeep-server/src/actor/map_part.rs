//! Whether an actor is a part of a sharded map (ADR 0049): a shard, its keeper
//! or its directory. None of them ends alone. The map names a shard for a range
//! of the keys, and gives an empty one in its place the same range: its rows are
//! then missing without an error. Without the keeper or the directory nobody
//! knows which shard has what.

use wasmkeep_storage::{ActorDb, SqlError, SqlValue};

/// By the tables that the Rust and TypeScript SDKs share, never by a name. A
/// directory is a pattern of its own too: it is a map's if a keeper owns it and
/// its first entry names one of that keeper's shards.
///
/// # Errors
/// A table of one of these names does not read as theirs.
pub(super) fn is_one(db: &mut ActorDb) -> Result<bool, SqlError> {
    for table in [
        "wasmkeep_shard_keeper",
        "wasmkeep_shard_meta",
        "wasmkeep_shard_ranges",
    ] {
        if first(db, table, "1")?.is_some() {
            return Ok(true);
        }
    }
    let owner = first(db, "wasmkeep_directory_map", "owner")?;
    let target = first(db, "wasmkeep_directory_entries", "target")?;
    let (Some(SqlValue::Text(owner)), Some(SqlValue::Text(target))) = (owner, target) else {
        return Ok(false);
    };
    Ok(shard_of(&owner, &target))
}

/// Whether `target` is `CLASS/MAP.<n>`, and `owner` the keeper `CLASS/MAP`,
/// with the tenant before it or not.
fn shard_of(owner: &str, target: &str) -> bool {
    let Some((keeper, n)) = target.rsplit_once('.') else {
        return false;
    };
    let number = n.parse::<u64>().is_ok_and(|number| number.to_string() == n);
    number
        && keeper.contains('/')
        && (owner == keeper
            || owner
                .strip_suffix(keeper)
                .is_some_and(|tenant| tenant.ends_with('/')))
}

/// `what` of the first row of `table`, if there is one.
fn first(db: &mut ActorDb, table: &str, what: &str) -> Result<Option<SqlValue>, SqlError> {
    let there = db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
        &[SqlValue::Text(table.into())],
    )?;
    if there.values.is_empty() {
        return Ok(None);
    }
    let row = db.query(&format!("SELECT {what} FROM {table} LIMIT 1"), &[])?;
    Ok(row
        .values
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(sql: &[&str]) -> Result<bool, SqlError> {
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
        is_one(&mut db)
    }

    #[test]
    fn a_maps_actors_are_known_by_their_tables() {
        assert!(!of(&[]).unwrap());
        assert!(!of(&["CREATE TABLE wasmkeep_kv (key BLOB)"]).unwrap());
        for table in ["keeper", "meta", "ranges"] {
            let made = format!("CREATE TABLE wasmkeep_shard_{table} (id INTEGER)");
            assert!(!of(&[&made]).unwrap(), "{table}: made, and never used");
            let row = format!("INSERT INTO wasmkeep_shard_{table} VALUES (1)");
            assert!(of(&[&made, &row]).unwrap(), "{table}");
        }
    }

    /// The directory of anything but a map ends as it did.
    #[test]
    fn a_directory_is_a_maps_only_if_its_keeper_owns_it() {
        for (owner, target, part) in [
            ("kv/users", "kv/users.0", true),
            ("acme/kv/users", "kv/users.12", true),
            ("acme/kv/a.b", "kv/a.b.0", true),
            ("xkv/users", "kv/users.0", false),
            ("room/lobby", "edge/lobby.0", false),
            ("room/lobby", "room/lobby", false),
            ("kv/users", "kv/users.00", false),
            ("kv/users", "kv/users.x", false),
            ("users", "users.0", false),
        ] {
            assert_eq!(shard_of(owner, target), part, "{owner} {target}");
            let found = of(&[
                "CREATE TABLE wasmkeep_directory_map (id INTEGER, owner TEXT)",
                "CREATE TABLE wasmkeep_directory_entries (lo BLOB, target TEXT)",
                &format!("INSERT INTO wasmkeep_directory_map VALUES (1, '{owner}')"),
                &format!("INSERT INTO wasmkeep_directory_entries VALUES (x'00', '{target}')"),
            ]);
            assert_eq!(found.unwrap(), part, "{owner} {target}");
        }
        let map = "CREATE TABLE wasmkeep_directory_map (note TEXT)";
        let row = "INSERT INTO wasmkeep_directory_map VALUES ('x')";
        assert!(of(&[map, row]).is_err());
    }
}
