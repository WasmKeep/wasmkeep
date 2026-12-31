//! The form of the SDK's own tables in the actor's database (#480).
//!
//! Each pattern (the key-value store, the queue, a workflow, a room, ...)
//! keeps its rows in tables of its own. The table `wasmkeep_schema` holds
//! one row per pattern, `(pattern, version)`: the version of the form those
//! tables are in. A pattern's `init` calls [`ensure`] first, which:
//!
//! - refuses a row naming a version this SDK does not know (a later one,
//!   below 1, or not an integer): a later SDK release wrote the tables, and
//!   this one would misread them;
//! - refuses existing tables that declare a column of this SDK's form with
//!   another type: another SDK wrote them (a class moved between SDK
//!   languages, `conformance/schema/patterns.json`), and this one would
//!   load nothing and overwrite them;
//! - writes the row only when none of the pattern's tables exists yet,
//!   before they are created. An existing database is only read: no row is
//!   version 1, the form the 0.14.0 SDKs wrote, so a database written by
//!   0.14.0 opens unchanged and with no write.
//!
//! Every form is version 1 so far. A release may add a column with a default
//! and keep the version: an SDK that does not know it opens the table. Any
//! other change raises the version, in one transaction with the tables, and
//! older SDKs refuse them (docs/build/languages.md, "The SDKs' own tables").
//!
//! The forms both SDKs declare are listed in
//! `conformance/schema/patterns.json`; the TypeScript SDK's
//! `src/schema.ts` is this module's counterpart.

// The actor's half has no user in a front.
#![cfg_attr(not(feature = "actor"), allow(dead_code))]

use crate::Value;
#[cfg(all(feature = "actor", test))]
use crate::kv::test_store as storage;
#[cfg(all(feature = "actor", not(test)))]
use crate::storage;

/// The record's table.
pub(crate) const RECORD: &str = "CREATE TABLE IF NOT EXISTS wasmkeep_schema (pattern TEXT PRIMARY KEY, version INTEGER NOT NULL)";

/// One of a pattern's tables: its statement and the columns it declares,
/// with their declared types (`PRAGMA table_info`).
#[derive(Debug)]
pub(crate) struct Table {
    pub(crate) name: &'static str,
    pub(crate) ddl: &'static str,
    pub(crate) columns: &'static [(&'static str, &'static str)],
}

/// A pattern's tables in the form this SDK writes.
#[derive(Debug)]
pub(crate) struct Pattern {
    pub(crate) name: &'static str,
    pub(crate) version: i64,
    pub(crate) tables: &'static [Table],
}

/// What [`ensure`] reads and writes through.
pub(crate) trait Sql {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<(), String>;
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String>;
}

/// The actor's own database.
#[cfg(feature = "actor")]
#[derive(Debug)]
pub(crate) struct Host;

#[cfg(feature = "actor")]
impl Sql for Host {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<(), String> {
        storage::exec(sql, params)
            .map(drop)
            .map_err(|e| e.to_string())
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        storage::query(sql, params)
            .map(|r| r.values)
            .map_err(|e| e.to_string())
    }
}

/// The database the shard module's seams give (its model test, or the host).
pub(crate) struct ShardDb<'a, D: ?Sized>(pub(crate) &'a mut D);

impl<D: crate::shard::node::Db + ?Sized> Sql for ShardDb<'_, D> {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<(), String> {
        self.0.exec(sql, params).map(drop)
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        self.0.query(sql, params)
    }
}

/// Checks `pattern`'s record and existing tables against the form this SDK
/// writes, and records the form when the tables are about to be created
/// (see the module's documentation). Call it before creating the tables.
pub(crate) fn ensure(db: &mut impl Sql, pattern: &Pattern) -> Result<(), String> {
    let names: Vec<Value> = std::iter::once("wasmkeep_schema")
        .chain(pattern.tables.iter().map(|t| t.name))
        .map(Value::from)
        .collect();
    let marks = (1..=names.len())
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let columns = db.query(
        &format!(
            "SELECT m.name AS tbl, c.name AS col, c.type AS type FROM sqlite_master AS m, pragma_table_info(m.name) AS c \
             WHERE m.type = 'table' AND m.name IN ({marks})"
        ),
        &names,
    )?;
    fn text(v: Option<&Value>) -> &str {
        v.and_then(Value::as_str).unwrap_or("")
    }
    let found = |table: &str, column: &str| {
        columns
            .iter()
            .find(|r| text(r.first()) == table && text(r.get(1)) == column)
            .map(|r| text(r.get(2)))
    };
    let recorded = columns.iter().any(|r| text(r.first()) == "wasmkeep_schema");
    let existing = columns.iter().any(|r| text(r.first()) != "wasmkeep_schema");
    // The first column, in the form's order, declared with another type.
    let mismatch = pattern.tables.iter().find_map(|t| {
        t.columns.iter().find_map(|(column, want)| {
            let declared = found(t.name, column)?;
            (!want.eq_ignore_ascii_case(declared)).then(|| {
                format!(
                    "the {} pattern's tables were written by another SDK: {}.{column} is declared {declared}, \
                     this SDK's form declares it {want}, and this SDK cannot read that form \
                     (a class's pattern data does not move between SDK languages)",
                    pattern.name, t.name
                )
            })
        })
    });
    if recorded {
        let rows = db.query(
            "SELECT version FROM wasmkeep_schema WHERE pattern = ?1",
            &[Value::from(pattern.name)],
        )?;
        if let Some(v) = rows.first().and_then(|r| r.first()) {
            match v {
                Value::Integer(n) if (1..=pattern.version).contains(n) => {}
                Value::Integer(n) if *n > pattern.version => {
                    return Err(format!(
                        "the {} pattern's tables are in form {n} (wasmkeep_schema), and this SDK reads form {} at most: \
                         deploy the SDK release that wrote them, or a later one",
                        pattern.name, pattern.version
                    ));
                }
                other => {
                    return Err(format!(
                        "the {} pattern's form in wasmkeep_schema is not one this SDK knows ({other:?})",
                        pattern.name
                    ));
                }
            }
        }
    }
    if let Some(m) = mismatch {
        return Err(m);
    }
    if !existing {
        db.exec(RECORD, &[])?;
        db.exec(
            "INSERT OR IGNORE INTO wasmkeep_schema (pattern, version) VALUES (?1, ?2)",
            &[Value::from(pattern.name), Value::Integer(pattern.version)],
        )?;
    }
    Ok(())
}

/// The rows about whose values a workflow has: this, then the SDK's name.
const VALUES: &str = "workflow.values.";

/// This SDK's.
const OWN_VALUES: &str = "workflow.values.rust";

/// Refuses a workflow instance whose values another SDK wrote, and writes
/// nothing. The tables are the same in every SDK, and the bytes in them are not:
/// Rust has a [`crate::workflow::Stored`] value there, TypeScript JSON. An
/// instance without a mark is from an SDK before 0.27, and nothing says which: it
/// goes on as it is. Ask before each use of an instance, and not in the init
/// alone, which the host skips when it thinks that it ran (docs/adr/0066).
pub(crate) fn workflow_values(db: &mut impl Sql) -> Result<(), String> {
    let recorded = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'wasmkeep_schema'";
    if db.query(recorded, &[])?.is_empty() {
        return Ok(());
    }
    // Without an instance a mark says nothing.
    let sql = "SELECT pattern FROM wasmkeep_schema \
               WHERE pattern LIKE ?1 AND NOT (pattern = ?2 AND version = 1) \
               AND EXISTS (SELECT 1 FROM wasmkeep_wf)";
    let all = format!("{VALUES}%");
    let other = db.query(sql, &[Value::from(all.as_str()), Value::from(OWN_VALUES)])?;
    let Some(other) = other.first() else {
        return Ok(());
    };
    let whose = other.first().and_then(Value::as_str).unwrap_or_default();
    Err(if whose == OWN_VALUES {
        "this workflow instance's values are in a later form of the Rust SDK's: \
         deploy the SDK release that wrote them, or a later one, \
         or give this class another name"
            .to_owned()
    } else {
        format!(
            "this workflow instance's values were written by the SDK for {}, and this class \
             is built with the one for rust, which cannot read them: let the class before it \
             finish its instances, and give this one another name",
            whose.strip_prefix(VALUES).unwrap_or(whose)
        )
    })
}

/// Marks the values of an actor's first instance as this SDK's: in the
/// transaction that stores the instance, and never before. An older SDK does not
/// look at the mark, so one that stood in an actor without an instance would be
/// taken for that of the instance which such an SDK starts there.
pub(crate) fn mark_workflow_values(db: &mut impl Sql) -> Result<(), String> {
    db.exec(RECORD, &[])?;
    let all = format!("{VALUES}%");
    let sql = "DELETE FROM wasmkeep_schema WHERE pattern LIKE ?1";
    db.exec(sql, &[Value::from(all.as_str())])?;
    let sql = "INSERT INTO wasmkeep_schema (pattern, version) VALUES (?1, 1)";
    db.exec(sql, &[Value::from(OWN_VALUES)])
}

/// [`ensure`] on the host, as a [`crate::SqlError`] for the patterns whose
/// `init` answers one.
#[cfg(feature = "actor")]
pub(crate) fn ensure_sql(pattern: &Pattern) -> Result<(), crate::SqlError> {
    ensure(&mut Host, pattern).map_err(|message| crate::SqlError {
        kind: crate::SqlErrorKind::Internal,
        message,
    })
}

#[cfg(test)]
pub(crate) mod tests;
