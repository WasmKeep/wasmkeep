//! The behaviour script's routes (`/sdk/...`): what every SDK must answer
//! alike. tests/languages.rs holds the answers; the guests of the other
//! languages have the same routes.

use std::time::Duration;

use wasmkeep_sdk::actors::CallError;
use wasmkeep_sdk::front::{self, Caller};
use wasmkeep_sdk::headers::Headers;
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::websockets::{self, SendError};
use wasmkeep_sdk::{
    Message, SqlError, SqlErrorKind, Value, actors, alarms, calls, env, kv, now_ms, params, storage,
};

fn run(sql: &str) {
    storage::exec(sql, &[]).unwrap();
}

fn int(sql: &str) -> i64 {
    let rows = storage::query(sql, &[]).unwrap();
    rows.values[0][0].as_i64().unwrap()
}

fn why(e: &SendError) -> &'static str {
    match e {
        SendError::UnknownConnection => "gone",
        SendError::Backpressure => "backpressure",
    }
}

/// Sends to a client that does not read, until a send fails: `/sdk/why`
/// says why it did.
pub fn fill(conn: u64) {
    table();
    let frame = Message::Binary(vec![0; 65536]);
    for _ in 0..4096 {
        if let Err(e) = websockets::send(conn, &frame) {
            let sql = "INSERT OR REPLACE INTO t VALUES ('why', ?)";
            storage::exec(sql, &params![why(&e)]).unwrap();
            return;
        }
    }
}

const KEEP: &str = "INSERT INTO t VALUES (hex(randomblob(8)), 'kept')";

/// The script's table, made at its first question and not in `on-init`: the
/// cluster's golden traces hold the pages this actor writes without it.
fn table() {
    run("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)");
}

fn values() -> String {
    let text = "d\u{e9}j\u{e0} vu, plus long que vingt-trois octets";
    let blob = vec![0_u8, 255, 7];
    let rows = storage::query(
        "SELECT ?, ?, ?, ?, ?",
        &params![None::<i64>, -9_007_199_254_740_993_i64, 1.5, text, blob],
    )
    .unwrap();
    let r = &rows.values[0];
    let blob = r[4].as_bytes().unwrap();
    format!(
        "{} {} {} {} {} {} {}:{}",
        rows.values.len(),
        rows.columns.len(),
        r[0] == Value::Null,
        r[1].as_i64().unwrap(),
        r[2].as_f64().unwrap(),
        r[3].as_str().unwrap(),
        blob.len(),
        blob[1]
    )
}

/// `ran`, or the error as `kind: message`.
fn said<T>(result: Result<T, SqlError>) -> String {
    let e = match result {
        Ok(_) => return "ran".into(),
        Err(e) => e,
    };
    let kind = match e.kind {
        SqlErrorKind::NotAllowed => "not-allowed",
        SqlErrorKind::Internal => "internal",
        _ => "another",
    };
    format!("{kind}: {}", e.message)
}

/// A flush after a write, one inside a transaction, then a write that no
/// flush covers.
fn flush() -> String {
    run(KEEP);
    let flushed = said(storage::flush());
    run("BEGIN");
    let inside = said(storage::flush());
    run("ROLLBACK");
    run(KEEP);
    format!("{flushed} | {inside}")
}

/// A durable delete inside a transaction, one outside, then a statement.
fn delete_durable() -> String {
    run("BEGIN");
    let inside = said(storage::delete_self_durable());
    run("ROLLBACK");
    let deleted = said(storage::delete_self_durable());
    let after = said(storage::query("SELECT 1", &[]));
    format!("{inside} | {deleted} | {after}")
}

fn tx() -> String {
    let count = "SELECT count(*) FROM t WHERE k = 'tx'";
    run("BEGIN");
    run("INSERT INTO t VALUES ('tx', 1)");
    run("ROLLBACK");
    let rolled_back = int(count);
    run("BEGIN");
    run("INSERT INTO t VALUES ('tx', 1)");
    let inside = match storage::exec_durable("INSERT INTO t VALUES ('tx2', 1)", &[]) {
        Err(e) if e.kind == SqlErrorKind::NotAllowed => "not-allowed",
        _ => "taken",
    };
    storage::exec_durable("COMMIT", &[]).unwrap();
    format!("{rolled_back} {inside} {}", int(count))
}

fn ttl() -> String {
    let store = kv::Client::new("kv", 1);
    let value = |key: &str| {
        store.get(key).unwrap().map_or_else(
            || "none".to_owned(),
            |e| String::from_utf8_lossy(&e.value).into_owned(),
        )
    };
    let options = kv::PutOptions {
        ttl_ms: Some(0),
        ..kv::PutOptions::default()
    };
    store.put_with("at-once", "v", options).unwrap();
    store.put("kept", "v").unwrap();
    format!("{} {}", value("at-once"), value("kept"))
}

fn texts() -> String {
    let store = kv::Client::new("kv", 1);
    store.put("taken", "v").unwrap();
    [
        store.compare_and_set("taken", None, "w").unwrap_err(),
        store.get("k".repeat(1025)).unwrap_err(),
        kv::Client::new("nowhere", 1).get("k").unwrap_err(),
    ]
    .map(|e| e.to_string())
    .join(" | ")
}

/// The header `x-twice` of this request, of an actor's answer and of a
/// server's: each has it twice.
fn first(request: &IncomingRequest, url: &str) -> String {
    let get = |headers: &Headers| headers.get("x-twice").unwrap().to_owned();
    let call = actors::Request {
        method: "GET".into(),
        path: "/sdk/twice".into(),
        headers: Vec::new(),
        body: Vec::new(),
    };
    let called = actors::call("counter/other", &call).unwrap();
    let got = http::fetch("GET", url, &[], b"", Duration::from_secs(5), 4096).unwrap();
    format!(
        "{} {} {}",
        get(&http::request_headers(request)),
        get(&Headers::from(called.headers)),
        get(&got.headers)
    )
}

/// Answers `route` (the path after `/sdk/`); `url` is the query's, decoded.
pub fn serve(request: &IncomingRequest, out: ResponseOutparam, route: &str, url: &str) {
    table();
    let with = |out, status, headers: &[(&str, &str)], body: &[u8]| {
        http::respond_headers(out, status, &headers.iter().copied().collect(), body);
    };
    let answer = match route {
        "values" => values(),
        "syntax" => match storage::exec("NOT SQL", &[]) {
            Err(e) if e.kind == SqlErrorKind::Syntax => "syntax".into(),
            _ => "ran".into(),
        },
        "durable" => {
            let sql = "INSERT INTO t VALUES ('durable', ?)";
            let n = storage::exec_durable(sql, &params![1]).unwrap();
            let began = storage::exec_durable("BEGIN", &[]).is_ok();
            format!("{n} {}", if began { "began" } else { "refused" })
        }
        "tx" => tx(),
        "keep" => {
            run(KEEP);
            int("SELECT count(*) FROM t WHERE v = 'kept'").to_string()
        }
        "delete" => {
            storage::delete_self();
            "deleted".into()
        }
        "flush" => flush(),
        "delete-durable" => delete_durable(),
        "who" => {
            let a = actors::self_address();
            format!("{}/{}/{}", a.tenant, a.class, a.name)
        }
        // What the language draws from: another instance draws others.
        "random" => {
            use std::hash::{BuildHasher, RandomState};
            RandomState::new().hash_one(1).to_string()
        }
        "env" => env::get("NOT_SET").unwrap_or_else(|| "none".into()),
        "many" => {
            let kilobyte = params![vec![1_u8; 1000]];
            let mut sum = 0;
            for _ in 0..2000 {
                let rows = storage::query("SELECT length(?)", &kilobyte).unwrap();
                sum += rows.values[0][0].as_i64().unwrap();
            }
            sum.to_string()
        }
        "alarm" => {
            alarms::set_alarm(now_ms() + 50);
            alarms::get_alarm().is_some().to_string()
        }
        "fired" => int("SELECT count(*) FROM fired").to_string(),
        "fails" => {
            run("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)");
            "ran".into()
        }
        "many-calls" => {
            let get = || actors::Request {
                method: "GET".into(),
                path: "/sdk/twice".into(),
                headers: Vec::new(),
                body: Vec::new(),
            };
            let calls = ["counter/other", "nowhere/x", "counter/a"].map(|a| (a.to_owned(), get()));
            let said = calls::call_many(&calls).into_iter().map(|r| match r {
                Ok(r) => r.status.to_string(),
                Err(CallError::InvalidAddress(_)) => "invalid-address".into(),
                Err(CallError::Reentrant) => "reentrant".into(),
                Err(e) => format!("{e:?}"),
            });
            said.collect::<Vec<_>>().join(" ")
        }
        "ttl" => ttl(),
        "texts" => texts(),
        "gone" => match websockets::send(999_999, &Message::Text("x".into())) {
            Ok(()) => "sent".into(),
            Err(e) => why(&e).into(),
        },
        "why" => {
            let rows = storage::query("SELECT v FROM t WHERE k = 'why'", &[]).unwrap();
            let why = rows.values.first().and_then(|r| r[0].as_str());
            why.unwrap_or("nothing").to_owned()
        }
        "caller" => {
            let from = match front::caller(request) {
                Caller::Front => "front".to_owned(),
                Caller::Outside => "outside".to_owned(),
                Caller::Actor(a) => format!("actor {}/{}/{}", a.tenant, a.class, a.name),
            };
            let host = front::host(request).unwrap_or_default();
            format!("{from} {host} {}", front::scheme(request))
        }
        // What another actor reads of this one, which gives itself out as the front.
        "called" => {
            let call = actors::Request {
                method: "GET".into(),
                path: "/sdk/caller".into(),
                headers: vec![(front::CALLER_HEADER.into(), "default/_front/main".into())],
                body: Vec::new(),
            };
            let r = actors::call("counter/other", &call).unwrap();
            String::from_utf8(r.body).unwrap()
        }
        "unavailable" => {
            let call = actors::Request {
                method: "GET".into(),
                path: "/".into(),
                headers: Vec::new(),
                body: Vec::new(),
            };
            let e = actors::call("nowhere/x", &call).unwrap_err();
            return http::respond_with(out, &front::unavailable(&e));
        }
        "zero" => match http::fetch("GET", url, &[], b"", Duration::ZERO, 0) {
            Ok(r) => format!("{}:{}", r.status, String::from_utf8_lossy(&r.body)),
            Err(e) => format!("error: {e}"),
        },
        "first" => first(request, url),
        "twice" => return with(out, 200, &[("x-twice", "one"), ("x-twice", "two")], b"ok"),
        "type" => return with(out, 200, &[("content-type", "a/b")], b"ok"),
        "bad-header" => {
            let headers = [
                ("x-good", "1"),
                ("bad name", "2"),
                ("x-bad", "a\nb"),
                ("x-after", "3"),
            ];
            return with(out, 200, &headers, b"ok");
        }
        "echo" => {
            let own = http::request_headers(request);
            let kind = own.get("content-type").unwrap_or("none");
            let method = http::method_name(&request.method());
            let body = http::read_body(request, 1 << 20).unwrap();
            let headers = [("content-type", kind), ("x-method", &method)];
            return with(out, 201, &headers, &body);
        }
        _ => return http::respond(out, 404, "text/plain", b"no such route"),
    };
    http::respond(out, 200, "text/plain", answer.as_bytes());
}
