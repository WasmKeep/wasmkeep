//! `GET /redis/<question>?<key>`: what every SDK's Redis client must answer
//! alike, through `wasmkeep_sdk::redis`. The guests of the other languages have
//! the same routes (`redis.*` in ../../*-fetch), and tests/connect_langs.rs asks
//! each of them and compares.

use wasmkeep_sdk::redis::{self, Error, Value};

const SCRIPT: &str = "return {1, redis.error_reply('ERR inner'), {'x', {}}, false}";

fn failed(e: &Error) -> String {
    let yes = |b| if b { "yes" } else { "no" };
    let (unknown, retry) = (yes(e.is_unknown_outcome()), yes(e.is_safe_to_retry()));
    format!("{} {unknown} {retry}: {e}", e.kind())
}

fn said(v: &Value) -> String {
    match v {
        Value::Nil => "nil".into(),
        Value::Status(s) => format!("status {s}"),
        Value::Integer(i) => format!("integer {i}"),
        Value::Bulk(b) => {
            let hex: String = b.iter().map(|b| format!("{b:02x}")).collect();
            format!("bulk {hex}")
        }
        Value::Array(items) => {
            let items: Vec<_> = items.iter().map(said).collect();
            format!("[{}]", items.join(", "))
        }
        Value::Error(e) => format!("error {e}"),
        other => format!("{other:?}"),
    }
}

fn several(r: Result<Vec<Result<Value, String>>, Error>) -> String {
    let replies = match r {
        Ok(replies) => replies,
        Err(e) => return failed(&e),
    };
    let one = |r: &Result<Value, String>| match r {
        Ok(v) => said(v),
        Err(e) => format!("error {e}"),
    };
    replies.iter().map(one).collect::<Vec<_>>().join(" ; ")
}

pub fn answer(question: &str, key: &str) -> String {
    let n = format!("{key}.n");
    let args: &[&str] = match question {
        "set" => &["SET", key, "d\u{e9}j\u{e0}", "NX"],
        "get" => &["GET", key],
        "incr" => &["INCR", key],
        "count" => &["GET", &n],
        "script" => &["EVAL", SCRIPT, "0"],
        "script-fails" => &["eval", "return redis.error_reply('MINE no')", "0"],
        "refused" => &["BLPOP", key, "0"],
        "nowhere" | "down" => &["GET", key],
        "large" => &[
            "EVAL",
            "local t = {} for i = 1, 1000 do t[i] = i end return t",
            "0",
        ],
        "pipeline" => {
            return several(redis::pipeline(
                "main",
                &[
                    &["SET", &n, "40"][..],
                    &["INCRBY", &n, "2"],
                    &["INCR", key],
                    &["GET", "langs.missing"],
                ],
            ));
        }
        "atomic" => {
            return several(redis::atomic(
                "main",
                &[&["INCR", &n][..], &["EXPIRE", &n, "60"], &["INCR", key]],
            ));
        }
        "atomic-refused" => {
            return several(redis::atomic("main", &[&["INCR", &n][..], &["SET", &n]]));
        }
        _ => return "no such question".into(),
    };
    let binding = match question {
        "nowhere" | "down" => question,
        _ => "main",
    };
    redis::command(binding, args).map_or_else(|e| failed(&e), |v| said(&v))
}
