//! Numbers that a pattern counts and gives away, across a restore. A counter in the
//! actor's database goes back with the rows, and would give numbers again that somebody
//! holds already. The host says which life an actor is in
//! (`WASMKEEP_HOST_INCARNATION`): if it is another one than the pattern has stored, the
//! counter goes past the clock, which no counter reaches by counting.
//!
//! A pattern calls [`init`] where it creates its tables, and [`counts_on`] before it
//! gives a number. Not in `on-init`, which runs once for a component version, and so not
//! after a restore.

// The actor's half has no user in a front.
#![cfg_attr(not(feature = "actor"), allow(dead_code))]

use crate::Value;
use crate::schema::{Pattern, Sql, Table};

/// Whom each pattern's counter is of. Apart from the patterns' own forms, which an SDK
/// before 0.19.3 opens after a rollback, and leaves this as it is.
pub(crate) const PATTERN: Pattern = Pattern {
    name: "life",
    version: 1,
    tables: &[Table {
        name: "wasmkeep_life",
        ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_life (pattern TEXT PRIMARY KEY, own TEXT NOT NULL)",
        columns: &[("pattern", "TEXT"), ("own", "TEXT")],
    }],
};

/// Creates the table (idempotent).
pub(crate) fn init(db: &mut impl Sql) -> Result<(), String> {
    crate::schema::ensure(db, &PATTERN)?;
    db.exec(PATTERN.tables[0].ddl, &[])
}
/// Whether the rows are those of `stored`, and this actor is `own`, which has given
/// numbers since that it no longer knows of. With nothing stored it was never here with
/// this rule: its host counts the restores since 0.18, but for `.0`.
pub(crate) fn put_back(stored: Option<&str>, own: &str) -> bool {
    stored.map_or(!own.ends_with(".0"), |s| s != own)
}
/// The number from which a counter goes on that was put back: the clock, in
/// microseconds. It has given fewer than a million a second since the last time, so all
/// of them lie below. It fits a `number` of JavaScript until 2255.
pub(crate) fn clock(now_ms: u64) -> u64 {
    now_ms.saturating_mul(1_000)
}
/// The host's word for the life that this actor is in. `None` on a node before 0.19, and
/// in an actor's first `on-init`.
pub(crate) fn own() -> Option<String> {
    crate::env::get("WASMKEEP_HOST_INCARNATION")
}
/// Before `pattern` gives a number: `raise` takes its counter to at least the given one,
/// if this actor was put back since the pattern was here last.
///
/// Read again each time, and not remembered in memory: the app's own transaction can take
/// both writes back. The counter first, and then whose it is: cut off between the two, it
/// is done again. So it needs no transaction, and is right inside one.
///
/// `own` is the host's word ([`own`]); `None`: not known, and nothing is done.
pub(crate) fn counts_on<S: Sql>(
    db: &mut S,
    pattern: &str,
    own: Option<&str>,
    now_ms: u64,
    raise: impl FnOnce(&mut S, i64) -> Result<(), String>,
) -> Result<(), String> {
    let Some(own) = own else { return Ok(()) };
    let stored = stored(db, pattern)?;
    if stored.as_deref() == Some(own) {
        return Ok(());
    }
    if put_back(stored.as_deref(), own) {
        raise(db, i64::try_from(clock(now_ms)).unwrap_or(i64::MAX))?;
    }
    is(db, pattern, own)
}
/// Whose `pattern`'s rows are.
pub(crate) fn stored(db: &mut impl Sql, pattern: &str) -> Result<Option<String>, String> {
    let q = "SELECT own FROM wasmkeep_life WHERE pattern = ?1";
    let rows = db.query(q, &[Value::from(pattern)])?;
    let own = rows.first().and_then(|r| r.first()).and_then(Value::as_str);
    Ok(own.map(str::to_owned))
}
/// They are `own`'s from now on.
pub(crate) fn is(db: &mut impl Sql, pattern: &str, own: &str) -> Result<(), String> {
    db.exec(
        "INSERT OR REPLACE INTO wasmkeep_life (pattern, own) VALUES (?1, ?2)",
        &[Value::from(pattern), Value::from(own)],
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;
    use crate::schema::tests::Db;

    const A: &str = "3f9a1c0e5b7d2a44.0";

    /// Only another life than the one that is stored goes past the clock.
    #[test]
    fn a_counter_that_was_put_back_is_told_by_its_incarnation() {
        for (stored, own, back) in [
            (None, A, false),
            (Some(A), A, false),
            // Restored before this rule came, and since.
            (None, "3f9a1c0e5b7d2a44.2", true),
            (Some(A), "3f9a1c0e5b7d2a44.1", true),
            // The whole app put back: another scope, and its count begins anew.
            (Some(A), "00000000000000aa.0", true),
        ] {
            assert_eq!(put_back(stored, own), back, "{stored:?} {own}");
        }
        // 2255, in a JavaScript `number`.
        assert!(clock(8_993_000_000_000) < 1 << 53);
    }

    /// Each pattern once for each life; and again if the app's transaction took it back,
    /// though the same instance has read its own row in there.
    #[test]
    fn it_is_done_once_and_again_if_it_was_rolled_back() {
        let mut db = Db::new();
        init(&mut db).unwrap();
        let asks = |db: &mut Db, pattern: &str, own: &str| {
            let mut raised = None;
            let to = |_: &mut Db, n| {
                raised = Some(n);
                Ok(())
            };
            counts_on(db, pattern, Some(own), 5, to).unwrap();
            raised
        };
        let back = "3f9a1c0e5b7d2a44.1";
        let not = |_: &mut Db, _| Err("asked to raise it".to_owned());
        counts_on(&mut db, "kv", None, 5, not).unwrap();
        assert_eq!(asks(&mut db, "kv", A), None);
        db.exec("BEGIN", &[]).unwrap();
        assert_eq!(asks(&mut db, "kv", back), Some(5_000));
        assert_eq!(asks(&mut db, "kv", back), None);
        db.exec("ROLLBACK", &[]).unwrap();
        assert_eq!(asks(&mut db, "kv", back), Some(5_000));
        assert_eq!(asks(&mut db, "kv", back), None);
        assert_eq!(asks(&mut db, "queue", back), Some(5_000), "its own row");
    }
}
