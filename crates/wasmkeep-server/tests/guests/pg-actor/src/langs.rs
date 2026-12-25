//! `GET /pg/<question>?<table>`: what every SDK's PostgreSQL client must
//! answer alike, through `wasmkeep_sdk::pg`. The guests of the other languages
//! have the same routes (`pg.*` in ../../*-fetch), and tests/connect_langs.rs
//! asks each of them and compares.

use wasmkeep_sdk::pg::{self, Error, Options, Rows, Value, params};

/// Why a call failed, and what that means for a retry.
fn failed(e: &Error) -> String {
    let yes = |b| if b { "yes" } else { "no" };
    let state = e.sqlstate().unwrap_or("-");
    let (unknown, retry) = (yes(e.is_unknown_outcome()), yes(e.is_safe_to_retry()));
    format!("{} {state} {unknown} {retry}: {e}", e.kind())
}

fn cell(v: Option<&Value>) -> String {
    let Some(v) = v else { return "none".into() };
    if v.is_null() {
        return "null".into();
    }
    if let Some(b) = v.as_bool() {
        return b.to_string();
    }
    if let Some(i) = v.as_i64() {
        return i.to_string();
    }
    if let Some(f) = v.as_f64() {
        return f.to_string();
    }
    if let Some(b) = v.as_bytes() {
        return b.iter().map(|b| format!("{b:02x}")).collect();
    }
    v.as_str().unwrap_or("?").to_owned()
}

fn count(table: &str) -> Result<String, Error> {
    let r = pg::query("main", &format!("SELECT count(*) FROM {table}"), &[])?;
    Ok(cell(r.values[0].first()))
}

fn values() -> Result<String, Error> {
    let text = "h\u{e9}llo";
    let sql = "SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8, $7::text, \
               $8::bytea, $9::numeric, $10::uuid, $11::jsonb, $12::date, $13::time, \
               $14::timestamp, $15::timestamptz, $16::text::inet, $17::int4";
    let params = params![
        true,
        -7_i16,
        123_456_i32,
        -9_000_000_000_i64,
        1.5_f32,
        -2.25_f64,
        text,
        vec![0_u8, 1, 254, 255],
        Value::Numeric("-12.50".into()),
        Value::Uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()),
        Value::Json("{\"a\": [1, 2]}".into()),
        Value::Date("2026-11-14".into()),
        Value::Time("13:05:00.25".into()),
        Value::Timestamp("2026-11-14 13:05:00.123456".into()),
        Value::Timestamptz(1_763_125_500_123_456),
        "10.0.0.1",
        None::<i32>,
    ];
    let r = pg::query("main", sql, &params)?;
    let cells: Vec<_> = r.values[0].iter().map(|v| cell(Some(v))).collect();
    Ok(cells.join(" | "))
}

fn rows(table: &str) -> Result<String, Error> {
    let sql = format!("SELECT id, v, n, v AS id FROM {table} ORDER BY 1");
    let r: Rows = pg::query("main", &sql, &[])?;
    let names: Vec<_> = r
        .columns
        .iter()
        .map(|c| format!("{}:{}", c.name, c.type_oid))
        .collect();
    let mut out = names.join(",");
    for i in 0..r.len() {
        let named = ["id", "v", "n", "missing"].map(|n| cell(r.get(i, n)));
        out.push_str(&format!(" / {}", named.join(" ")));
    }
    Ok(out)
}

/// A transaction left in each of its ways, then what the table has.
fn transaction(how: &str, table: &str) -> Result<String, Error> {
    let insert = format!("INSERT INTO {table} (id) VALUES ($1)");
    let tx = pg::begin("main")?;
    let changed = tx.exec(&insert, &params![10_i64])?;
    let plain = pg::exec("main", &insert, &params![11_i64]);
    let plain = plain.map_or_else(|e| e.kind().to_owned(), |n| n.to_string());
    let seen = tx.query(&format!("SELECT count(*) FROM {table}"), &[])?;
    let seen = cell(seen.values[0].first());
    let ended = match how {
        "tx-commit" => tx.commit(),
        "tx-rollback" => tx.rollback(),
        "tx-aborted" => {
            let again = tx.exec(&insert, &params![10_i64]).unwrap_err();
            let after = tx
                .commit()
                .map_or_else(|e| failed(&e), |()| "committed".into());
            return Ok(format!("{} ; {after} ; {}", failed(&again), count(table)?));
        }
        _ => {
            drop(tx);
            Ok(())
        }
    };
    ended?;
    Ok(format!("{changed} {plain} {seen} {}", count(table)?))
}

pub fn answer(question: &str, table: &str) -> String {
    let insert = format!("INSERT INTO {table} (id, v, n) VALUES ($1, $2, $3)");
    let one = params![1_i64, "d\u{e9}j\u{e0}", Value::Numeric("12.50".into())];
    let changed = |r: Result<u64, Error>| r.map(|n| n.to_string());
    let answer = match question {
        "setup" => changed(pg::exec(
            "main",
            &format!("CREATE TABLE {table} (id int8 PRIMARY KEY, v text, n numeric)"),
            &[],
        )),
        "insert" => changed(pg::exec("main", &insert, &one)),
        "count" => count(table),
        "values" => values(),
        "rows" => rows(table),
        "batch" => {
            let statements = [
                pg::exec_stmt(&insert, &params![2_i64, None::<&str>, None::<&str>]),
                pg::query_stmt(&format!("SELECT count(*) FROM {table}"), &[]),
            ];
            pg::batch("main", &statements).map(|o| {
                let rows = o[1].rows().unwrap();
                format!(
                    "{} {}",
                    o[0].changed().unwrap(),
                    cell(rows.values[0].first())
                )
            })
        }
        "batch-fails" => {
            let statements = [
                pg::exec_stmt(&insert, &params![3_i64, "c", None::<&str>]),
                pg::exec_stmt(&insert, &one),
            ];
            pg::batch("main", &statements).map(|_| "kept".into())
        }
        "refused" => changed(pg::exec("main", "BEGIN", &[])),
        "nowhere" => pg::query("nowhere", "SELECT 1", &[]).map(|_| "answered".into()),
        "down" => pg::query("down", "SELECT 1", &[]).map(|_| "answered".into()),
        "late" => pg::query_with("main", "SELECT pg_sleep(5)", &[], &Options::timeout_ms(200))
            .map(|_| "answered".into()),
        "large" => {
            pg::query("main", "SELECT generate_series(1, 1000)", &[]).map(|_| "answered".into())
        }
        "tx-commit" | "tx-rollback" | "tx-dropped" | "tx-aborted" => transaction(question, table),
        _ => return "no such question".into(),
    };
    answer.unwrap_or_else(|e| failed(&e))
}
