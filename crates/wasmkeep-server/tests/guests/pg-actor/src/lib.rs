//! Test actor for connectors (ADR 0032), calling `wasmkeep:connect` through
//! the SDK's raw bindings. Routes (the binding is `?b=NAME`, `main` by
//! default; `?ms=N` is the call's timeout):
//! - `POST /query` with SQL as the body: `query`, no parameters; answers
//!   one line per row, values joined by ` | ` in their `Debug` form
//! - `POST /exec` with SQL as the body: `exec`; answers `changed N`
//! - `POST /batch` with statements separated by lines of `;;`: `batch`
//!   (a statement starting `ROWS ` is asked for rows); answers one line
//!   per outcome
//! - `POST /echo`: `SELECT $1, ..., $17` with one parameter of each value
//!   case, cast to its type; answers the row as `/query` does
//! - `POST /keyed?key=K&ms=SLEEP`: a batch inserting K into `keyed`
//!   (`ON CONFLICT DO NOTHING`), sleeping SLEEP ms on the server between
//!   two inserts of K's two halves; answers the outcomes
//! - `POST /tx` with a script as the body, one step a line, run in one
//!   event: `begin`, `exec SQL`, `query SQL` (on the transaction), `plain
//!   SQL` (`exec` on the binding `?p=NAME`, `main` by default, outside the
//!   transaction), `commit`, `rollback`, `drop`, `keep` (the transaction
//!   kept in a global, past the event), `kept SQL` (`exec` on the kept
//!   one), `sleep MS`, `trap`; answers one line per step
//!
//! - `GET /pg/QUESTION?TABLE`: what every SDK's client must answer alike
//!   ([`langs`])
//!
//! Every error answers `error: ` and its `Debug` form.

mod langs;

use wasmkeep_sdk::Actor;
use wasmkeep_sdk::front::bindings::wasmkeep::connect::postgres::{
    self as pg, Error, Options, Outcome, Rows, Statement, Value,
};
use wasmkeep_sdk::front::bindings::wasmkeep::connect::postgres_transactions as tx;
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};

thread_local! {
    /// A transaction kept past its event (`keep`).
    static KEPT: std::cell::RefCell<Option<tx::Transaction>> = const { std::cell::RefCell::new(None) };
}

/// Runs a `/tx` script in this event; one line per step.
fn script(body: &str, binding: &str, plain: &str, options: Options) -> String {
    let mut open: Option<tx::Transaction> = None;
    let mut out = Vec::new();
    for step in body.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let (verb, rest) = step.split_once(' ').unwrap_or((step, ""));
        let answer = match verb {
            "begin" => match tx::begin(binding, options) {
                Ok(t) => {
                    open = Some(t);
                    "begun".to_owned()
                }
                Err(e) => error(&e),
            },
            "exec" | "query" => match &open {
                None => "no transaction".to_owned(),
                Some(t) if verb == "exec" => match t.exec(rest, &[], options) {
                    Ok(n) => format!("changed {n}"),
                    Err(e) => error(&e),
                },
                Some(t) => match t.query(rest, &[], options) {
                    Ok(r) => rows(&r).replace('\n', " / "),
                    Err(e) => error(&e),
                },
            },
            "plain" => match pg::exec(plain, rest, &[], options) {
                Ok(n) => format!("changed {n}"),
                Err(e) => error(&e),
            },
            "commit" | "rollback" => match open.take() {
                None => "no transaction".to_owned(),
                Some(t) => {
                    let r = if verb == "commit" {
                        t.commit()
                    } else {
                        t.rollback()
                    };
                    // A handle that ended answers errors: kept for `again`.
                    open = Some(t);
                    match r {
                        Ok(()) => format!("{verb}ted").replace("rollbackted", "rolled back"),
                        Err(e) => error(&e),
                    }
                }
            },
            "drop" => {
                drop(open.take());
                "dropped".to_owned()
            }
            "keep" => {
                let t = open.take();
                KEPT.with(|k| *k.borrow_mut() = t);
                "kept".to_owned()
            }
            "kept" => KEPT.with(|k| match &*k.borrow() {
                None => "nothing kept".to_owned(),
                Some(t) => match t.exec(rest, &[], options) {
                    Ok(n) => format!("changed {n}"),
                    Err(e) => error(&e),
                },
            }),
            "sleep" => {
                std::thread::sleep(std::time::Duration::from_millis(rest.parse().unwrap_or(0)));
                "slept".to_owned()
            }
            "trap" => panic!("the script asked for a trap"),
            other => format!("unknown step {other}"),
        };
        out.push(answer);
    }
    out.join("\n")
}

struct PgActor;

impl Actor for PgActor {}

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
                // `Int64(1)`, not `Value::Int64(1)`.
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

fn outcomes(o: &[Outcome]) -> String {
    o.iter()
        .map(|o| match o {
            Outcome::Rows(r) => format!("rows {}", rows(r).replace('\n', " / ")),
            Outcome::Changed(n) => format!("changed {n}"),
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

impl http::Guest for PgActor {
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
            "/query" => match pg::query(&binding, &body, &[], options) {
                Ok(r) => rows(&r),
                Err(e) => error(&e),
            },
            "/exec" => match pg::exec(&binding, &body, &[], options) {
                Ok(n) => format!("changed {n}"),
                Err(e) => error(&e),
            },
            "/batch" => {
                let statements: Vec<Statement> = body
                    .split("\n;;\n")
                    .filter(|s| !s.trim().is_empty())
                    .map(statement)
                    .collect();
                match pg::batch(&binding, &statements, options) {
                    Ok(o) => outcomes(&o),
                    Err(e) => error(&e),
                }
            }
            "/echo" => {
                let params = [
                    Value::Boolean(true),
                    Value::Int16(-7),
                    Value::Int32(123_456),
                    Value::Int64(-9_000_000_000),
                    Value::Float32(1.5),
                    Value::Float64(-2.25),
                    Value::Text("héllo".into()),
                    Value::Bytea(vec![0, 1, 254, 255]),
                    Value::Numeric("-12.50".into()),
                    Value::Uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()),
                    Value::Json("{\"a\": [1, 2]}".into()),
                    Value::Date("2026-11-14".into()),
                    Value::Time("13:05:00.25".into()),
                    Value::Timestamp("2026-11-14 13:05:00.123456".into()),
                    Value::Timestamptz(1_763_125_500_123_456),
                    Value::Other((869, "10.0.0.1".into())),
                    Value::Null,
                ];
                let sql = "SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, \
                           $6::float8, $7::text, $8::bytea, $9::numeric, $10::uuid, \
                           $11::jsonb, $12::date, $13::time, $14::timestamp, \
                           $15::timestamptz, $16::inet, $17::int4";
                match pg::query(&binding, sql, &params, options) {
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
                    sql: "INSERT INTO keyed (key, half) VALUES ($1, $2) ON CONFLICT DO NOTHING"
                        .into(),
                    params: vec![Value::Text(key.clone()), Value::Text(half.into())],
                    rows: false,
                };
                let statements = vec![
                    insert("first"),
                    Statement {
                        sql: "SELECT pg_sleep($1::float8 / 1000)".into(),
                        params: vec![Value::Int64(i64::try_from(sleep).unwrap_or(0))],
                        rows: true,
                    },
                    insert("second"),
                ];
                match pg::batch(&binding, &statements, Options { timeout_ms: None }) {
                    Ok(o) => outcomes(&o),
                    Err(e) => error(&e),
                }
            }
            "/tx" => {
                let plain = query_param(&full, "p").unwrap_or_else(|| "main".into());
                script(&body, &binding, &plain, options)
            }
            _ => match path.strip_prefix("/pg/") {
                Some(question) => langs::answer(question, full.split_once('?').map_or("", |q| q.1)),
                None => "unknown route".to_owned(),
            },
        };
        http::respond(out, 200, "text/plain", format!("{answer}\n").as_bytes());
    }
}

wasmkeep_sdk::export!(PgActor);
