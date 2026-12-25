//! `GET /mysql/<question>?<table>`: what every SDK's MySQL client must answer
//! alike, through `wasmkeep_sdk::mysql`. The guests of the other languages have
//! the same routes (`mysql.*` in ../../*-fetch), and tests/connect_langs.rs asks
//! each of them and compares.

use wasmkeep_sdk::mysql::{self, Changed, Error, Options, Rows, Value, params};

/// Why a call failed, and what that means for a retry.
fn failed(e: &Error) -> String {
    let yes = |b| if b { "yes" } else { "no" };
    let code = e.code().map_or("-".into(), |c| c.to_string());
    let state = e.sqlstate().unwrap_or("-");
    let (unknown, retry) = (yes(e.is_unknown_outcome()), yes(e.is_safe_to_retry()));
    format!("{} {code} {state} {unknown} {retry}: {e}", e.kind())
}

fn cell(v: Option<&Value>) -> String {
    let Some(v) = v else { return "none".into() };
    if v.is_null() {
        return "null".into();
    }
    if let Some(i) = v.as_i64() {
        return i.to_string();
    }
    if let Some(i) = v.as_u64() {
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

fn did(c: &Changed) -> String {
    let id = c.last_insert_id.map_or("-".into(), |i| i.to_string());
    format!("{} {id}", c.rows)
}

fn values() -> Result<String, Error> {
    let sql = "SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, CAST(? AS DECIMAL(10,2)), \
               CAST(? AS CHAR), CAST(? AS BINARY), JSON_EXTRACT(?, '$'), CAST(? AS DATE), \
               CAST(? AS TIME), CAST(? AS DATETIME(6)), CAST(? AS SIGNED), ?";
    let params = params![
        -9_000_000_000_i64,
        u64::MAX,
        1.5_f32,
        -2.25_f64,
        Value::Decimal("-12.50".into()),
        "h\u{e9}llo",
        vec![0_u8, 1, 254, 255],
        Value::Json("{\"a\": [1, 2]}".into()),
        Value::Date("2026-11-14".into()),
        Value::Time("-838:59:59".into()),
        Value::Datetime("2026-11-14T13:05:00.123456".into()),
        true,
        None::<i32>,
    ];
    let r = mysql::query("main", sql, &params)?;
    let cells: Vec<_> = r.values[0].iter().map(|v| cell(Some(v))).collect();
    Ok(cells.join(" | "))
}

fn rows(table: &str) -> Result<String, Error> {
    let sql = format!("SELECT id, v, n, v AS id FROM {table} ORDER BY 1");
    let r: Rows = mysql::query("main", &sql, &[])?;
    let names: Vec<_> = r
        .columns
        .iter()
        .map(|c| format!("{}:{}", c.name, c.type_code))
        .collect();
    let mut out = names.join(",");
    for i in 0..r.len() {
        let named = ["id", "v", "n", "missing"].map(|n| cell(r.get(i, n)));
        out.push_str(&format!(" / {}", named.join(" ")));
    }
    Ok(out)
}

pub fn answer(question: &str, table: &str) -> String {
    let insert = format!("INSERT INTO {table} (v, n) VALUES (?, ?)");
    let again = format!("INSERT INTO {table} (id, v) VALUES (?, ?)");
    let count = format!("SELECT count(*) FROM {table}");
    let changed = |r: Result<Changed, Error>| r.map(|c| did(&c));
    let answered = |r: Result<Rows, Error>| r.map(|_| "answered".to_owned());
    let answer = match question {
        "setup" => {
            let columns = "id BIGINT AUTO_INCREMENT PRIMARY KEY, v TEXT, n DECIMAL(10,2)";
            changed(mysql::exec(
                "main",
                &format!("CREATE TABLE {table} ({columns})"),
                &[],
            ))
        }
        "insert" => {
            let one = params!["d\u{e9}j\u{e0}", Value::Decimal("12.50".into())];
            changed(mysql::exec("main", &insert, &one))
        }
        "again" => changed(mysql::exec("main", &again, &params![1_i64, "b"])),
        "count" => mysql::query("main", &count, &[]).map(|r| cell(r.values[0].first())),
        "values" => values(),
        "rows" => rows(table),
        "batch" => {
            let statements = [
                mysql::exec_stmt(&insert, &params![None::<&str>, None::<&str>]),
                mysql::query_stmt(&count, &[]),
            ];
            mysql::batch("main", &statements).map(|o| {
                let rows = o[1].rows().unwrap();
                format!(
                    "{} {}",
                    did(o[0].changed().unwrap()),
                    cell(rows.values[0].first())
                )
            })
        }
        "batch-fails" => {
            let statements = [
                mysql::exec_stmt(&insert, &params!["c", None::<&str>]),
                mysql::exec_stmt(&again, &params![1_i64, "b"]),
            ];
            mysql::batch("main", &statements).map(|_| "kept".into())
        }
        "refused" => changed(mysql::exec("main", "BEGIN", &[])),
        "nowhere" => answered(mysql::query("nowhere", "SELECT 1", &[])),
        "down" => answered(mysql::query("down", "SELECT 1", &[])),
        "late" => answered(mysql::query_with(
            "main",
            "SELECT SLEEP(5)",
            &[],
            &Options::timeout_ms(200),
        )),
        "large" => answered(mysql::query(
            "main",
            "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 900) SELECT i FROM s",
            &[],
        )),
        _ => return "no such question".into(),
    };
    answer.unwrap_or_else(|e| failed(&e))
}
