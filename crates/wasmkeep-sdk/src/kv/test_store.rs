//! Run the queue and shard SQL on SQLite. Record the alarm as seen at
//! each durable boundary, before any remaining work in the event.
use crate::{Rows, SqlError, SqlErrorKind, Value};
use rusqlite::{Connection, params_from_iter, types::Value as Sql};
use std::cell::{Cell, RefCell};

thread_local! {
    static DB: Connection = {
        let db = Connection::open_in_memory().unwrap();
        db.execute("CREATE TABLE alarm(at INTEGER)", []).unwrap();
        // The largest value and the largest row, as on a node.
        db.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, 16 << 20).unwrap();
        db
    };
    pub(crate) static DURABLE: RefCell<Vec<(String, Option<u64>)>> = const { RefCell::new(Vec::new()) };
    pub(crate) static FAIL_COMMIT: Cell<bool> = const { Cell::new(false) };
    /// How many more statements run before one fails.
    pub(crate) static FAIL_EXEC: Cell<Option<u32>> = const { Cell::new(None) };
    /// The statement that uses up the event's SQL time: it fails, and all after it.
    pub(crate) static SPENT_BY: Cell<Option<&'static str>> = const { Cell::new(None) };
    pub(crate) static DELETED: Cell<bool> = const { Cell::new(false) };
    pub(crate) static CLOCK_READS: Cell<usize> = const { Cell::new(0) };
    pub(crate) static NOW: Cell<u64> = const { Cell::new(1000) };
}

pub(crate) fn now_ms() -> u64 {
    CLOCK_READS.set(CLOCK_READS.get() + 1);
    NOW.get()
}
pub(crate) fn own() -> Option<String> {
    None
}
pub(crate) fn get_alarm() -> Option<u64> {
    DB.with(|db| {
        db.query_row("SELECT min(at) FROM alarm", [], |r| {
            r.get::<_, Option<i64>>(0)
        })
        .unwrap()
        .map(|t| t as u64)
    })
}
pub(crate) fn clear_alarm() {
    exec("DELETE FROM alarm", &[]).unwrap();
}
pub(crate) fn set_alarm(at: u64) {
    clear_alarm();
    exec("INSERT INTO alarm VALUES (?)", &[Value::Integer(at as i64)]).unwrap();
}

/// The actor's rows go with it.
pub(crate) fn delete_self() {
    DELETED.set(true);
    let tables = query(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'wasmkeep_%'",
        &[],
    )
    .unwrap();
    for t in tables.values {
        let sql = format!("DROP TABLE {}", t[0].as_str().unwrap());
        exec(&sql, &[]).unwrap();
    }
}

fn param(v: &Value) -> Sql {
    match v {
        Value::Integer(n) => Sql::Integer(*n),
        Value::Real(n) => Sql::Real(*n),
        Value::Text(s) => Sql::Text(s.clone()),
        Value::Blob(b) => Sql::Blob(b.clone()),
        Value::Null => Sql::Null,
    }
}
fn error(e: rusqlite::Error) -> SqlError {
    SqlError {
        kind: SqlErrorKind::Internal,
        message: e.to_string(),
    }
}
fn spent(sql: &str) -> Result<(), SqlError> {
    if !SPENT_BY.get().is_some_and(|by| sql.contains(by)) {
        return Ok(());
    }
    // From here on every statement has it in it.
    SPENT_BY.set(Some(""));
    Err(SqlError {
        kind: SqlErrorKind::QuotaExceeded,
        message: "the event used its SQL time".into(),
    })
}
pub(crate) fn exec(sql: &str, args: &[Value]) -> Result<u64, SqlError> {
    spent(sql)?;
    if let Some(left) = FAIL_EXEC.get() {
        FAIL_EXEC.set(left.checked_sub(1));
        if left == 0 {
            return Err(SqlError {
                kind: SqlErrorKind::Internal,
                message: "cut off".into(),
            });
        }
    }
    DB.with(|db| {
        db.execute(sql, params_from_iter(args.iter().map(param)))
            .map(|n| n as u64)
            .map_err(error)
    })
}
pub(crate) fn exec_durable(sql: &str, args: &[Value]) -> Result<u64, SqlError> {
    if FAIL_COMMIT.take() {
        return Err(SqlError {
            kind: SqlErrorKind::Internal,
            message: "commit failed".into(),
        });
    }
    let n = exec(sql, args)?;
    DB.with(|db| assert!(db.is_autocommit()));
    DURABLE.with_borrow_mut(|log| log.push((sql.to_owned(), get_alarm())));
    Ok(n)
}
pub(crate) fn query(sql: &str, args: &[Value]) -> Result<Rows, SqlError> {
    spent(sql)?;
    DB.with(|db| {
        let mut s = db.prepare(sql).map_err(error)?;
        let columns: Vec<String> = s.column_names().map(String::from).collect();
        let mut rows = s
            .query(params_from_iter(args.iter().map(param)))
            .map_err(error)?;
        let mut values = vec![];
        let mut bytes = 128 + columns.len() * 64;
        while let Some(r) = rows.next().map_err(error)? {
            bytes += 64 + columns.len() * 48;
            let mut row = vec![];
            for i in 0..columns.len() {
                row.push(match r.get(i).map_err(error)? {
                    Sql::Integer(n) => Value::Integer(n),
                    Sql::Real(n) => Value::Real(n),
                    Sql::Text(s) => {
                        bytes += s.len();
                        Value::Text(s)
                    }
                    Sql::Blob(b) => {
                        bytes += b.len();
                        Value::Blob(b)
                    }
                    Sql::Null => Value::Null,
                });
            }
            if bytes > 16 << 20 {
                return Err(SqlError {
                    kind: SqlErrorKind::Internal,
                    message: "SQL result too large".into(),
                });
            }
            values.push(row);
        }
        Ok(Rows { columns, values })
    })
}
