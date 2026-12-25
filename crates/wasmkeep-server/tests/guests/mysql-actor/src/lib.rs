//! Test actor for the MySQL connector (ADR 0032), calling
//! `wasmkeep:connect/mysql` through the SDK's raw bindings. Routes (the
//! binding is `?b=NAME`, `main` by default; `?ms=N` is the call's timeout):
//! - `POST /query` with SQL as the body: `query`, no parameters; answers
//!   one line per row, values joined by ` | ` in their `Debug` form
//! - `POST /exec` with SQL as the body: `exec`; answers
//!   `changed N id ID` (`id -` when none was generated)
//! - `POST /batch` with statements separated by lines of `;;`: `batch`
//!   (a statement starting `ROWS ` is asked for rows); answers one line
//!   per outcome
//! - `POST /echo`: `SELECT ?, ..., ?` with one parameter of each value
//!   case, cast to its type; answers the row as `/query` does
//! - `POST /keyed?key=K&ms=SLEEP`: a batch inserting K into `keyed`
//!   (`INSERT IGNORE`), sleeping SLEEP ms on the server between two
//!   inserts of K's two halves; answers the outcomes
//!
//! - `GET /mysql/QUESTION?TABLE`: what every SDK's client must answer alike
//!   ([`langs`])
//!
//! Every error answers `error: ` and its `Debug` form.

mod langs;

use wasmkeep_sdk::Actor;
use wasmkeep_sdk::front::bindings::wasmkeep::connect::mysql::{
    self, Error, Options, Outcome, Rows, Statement, Value,
};
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};

struct MysqlActor;

impl Actor for MysqlActor {}

fn query_param(path: &str, key: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    query
        .split('&')
        .find_map(|pair| match pair.split_once('=') {
            Some((k, v)) if k == key => Some(v.to_owned()),
            _ => None,
        })
}

fn rows(r: &Rows) -> String {
    let mut out: Vec<String> = Vec::new();
    for row in &r.values {
        out.push(
            row.iter()
                .map(|v| format!("{v:?}").replacen("Value::", "", 1))
                .collect::<Vec<_>>()
                .join(" | "),
        );
    }
    out.join("\n")
}

fn error(e: &Error) -> String {
    format!("error: {e:?}")
}

fn changed(c: &mysql::Changed) -> String {
    match c.last_insert_id {
        Some(id) => format!("changed {} id {id}", c.rows),
        None => format!("changed {} id -", c.rows),
    }
}

fn outcomes(o: &[Outcome]) -> String {
    o.iter()
        .map(|o| match o {
            Outcome::Rows(r) => format!("rows {}", rows(r).replace('\n', " / ")),
            Outcome::Changed(c) => changed(c),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn statement(text: &str) -> Statement {
    match text.strip_prefix("ROWS ") {
        Some(sql) => Statement {
            sql: sql.to_owned(),
            params: Vec::new(),
            rows: true,
        },
        None => Statement {
            sql: text.to_owned(),
            params: Vec::new(),
            rows: false,
        },
    }
}

impl http::Guest for MysqlActor {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let full = request.path_with_query().unwrap_or_default();
        let path = full.split('?').next().unwrap_or("/").to_owned();
        let binding = query_param(&full, "b").unwrap_or_else(|| "main".into());
        let options = Options {
            timeout_ms: query_param(&full, "ms").and_then(|v| v.parse().ok()),
        };
        let body = String::from_utf8(http::read_body(&request, 1 << 20).unwrap_or_default())
            .unwrap_or_default();
        let answer = match path.as_str() {
            "/query" => match mysql::query(&binding, &body, &[], options) {
                Ok(r) => rows(&r),
                Err(e) => error(&e),
            },
            "/exec" => match mysql::exec(&binding, &body, &[], options) {
                Ok(c) => changed(&c),
                Err(e) => error(&e),
            },
            "/batch" => {
                let statements: Vec<Statement> = body
                    .split("\n;;\n")
                    .filter(|s| !s.trim().is_empty())
                    .map(statement)
                    .collect();
                match mysql::batch(&binding, &statements, options) {
                    Ok(o) => outcomes(&o),
                    Err(e) => error(&e),
                }
            }
            "/echo" => {
                let params = [
                    Value::Int64(-9_000_000_000),
                    Value::Uint64(u64::MAX),
                    Value::Float32(1.5),
                    Value::Float64(-2.25),
                    Value::Decimal("-12.50".into()),
                    Value::Text("héllo".into()),
                    Value::Bytes(vec![0, 1, 254, 255]),
                    Value::Json("{\"a\": [1, 2]}".into()),
                    Value::Date("2026-11-14".into()),
                    Value::Time("-838:59:59".into()),
                    Value::Datetime("2026-11-14T13:05:00.123456".into()),
                    Value::Null,
                ];
                let sql = "SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, \
                           CAST(? AS DECIMAL(10,2)), CAST(? AS CHAR), CAST(? AS BINARY), \
                           JSON_EXTRACT(?, '$'), CAST(? AS DATE), CAST(? AS TIME), \
                           CAST(? AS DATETIME(6)), ?";
                match mysql::query(&binding, sql, &params, options) {
                    Ok(r) => rows(&r),
                    Err(e) => error(&e),
                }
            }
            "/keyed" => {
                let key = query_param(&full, "key").unwrap_or_default();
                let sleep = query_param(&full, "ms")
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(0);
                let insert = |half: &str| Statement {
                    sql: "INSERT IGNORE INTO keyed (k, half) VALUES (?, ?)".into(),
                    params: vec![Value::Text(key.clone()), Value::Text(half.into())],
                    rows: false,
                };
                let statements = vec![
                    insert("first"),
                    Statement {
                        sql: "SELECT SLEEP(? / 1000)".into(),
                        params: vec![Value::Uint64(sleep)],
                        rows: true,
                    },
                    insert("second"),
                ];
                match mysql::batch(&binding, &statements, Options { timeout_ms: None }) {
                    Ok(o) => outcomes(&o),
                    Err(e) => error(&e),
                }
            }
            _ => match path.strip_prefix("/mysql/") {
                Some(question) => langs::answer(question, full.split_once('?').map_or("", |q| q.1)),
                None => "unknown route".to_owned(),
            },
        };
        http::respond(out, 200, "text/plain", format!("{answer}\n").as_bytes());
    }
}

wasmkeep_sdk::export!(MysqlActor);
