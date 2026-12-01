//! Test app: every outward call, including the driver, happens on an alarm.
use wasmkeep_sdk::aggregate::{self, Client, Config, Route};
use wasmkeep_sdk::{Actor, Value, actors, alarms, http, params, storage};
struct Guest;
fn config() -> Config {
    Config {
        flush_every_ms: 200,
        ..Config::new()
    }
}
fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
fn put(key: &str, value: &str) -> Result<(), String> {
    storage::exec("INSERT INTO test_state (key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",&params![key,value]).map(drop).map_err(err)
}
fn get(key: &str) -> Result<String, String> {
    Ok(
        storage::query("SELECT value FROM test_state WHERE key=?1", &params![key])
            .map_err(err)?
            .get(0, "value")
            .and_then(Value::as_str)
            .unwrap_or("")
            .into(),
    )
}
fn client(tree: &str, n: usize) -> Client {
    Client::new(tree).with(config()).route(Route::Leaves(n))
}
fn u64bytes(out: &mut Vec<u8>, n: u64) {
    out.extend_from_slice(&n.to_be_bytes());
}
fn bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_be_bytes());
    out.extend_from_slice(b);
}
fn sealed_body() -> Vec<u8> {
    let mut b = Vec::new();
    u64bytes(&mut b, 1);
    bytes(&mut b, b"total");
    u64bytes(&mut b, 1);
    u64bytes(&mut b, 7);
    b
}
fn apply_body() -> Vec<u8> {
    let mut b = Vec::new();
    u64bytes(&mut b, 1);
    u64bytes(&mut b, 1);
    bytes(&mut b, &sealed_body());
    b
}
fn apply() -> Result<actors::Response, String> {
    actors::call(
        "sum/replay",
        &actors::Request {
            method: "POST".into(),
            path: "/wasmkeep-aggregate/v1/apply".into(),
            headers: vec![],
            body: apply_body(),
        },
    )
    .map_err(err)
}
impl Actor for Guest {
    fn on_init() -> Result<(), String> {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS test_state (key TEXT PRIMARY KEY,value TEXT NOT NULL)",
            &[],
        )
        .map_err(err)?;
        if actors::self_address().class == "directory" {
            wasmkeep_sdk::directory::handler::init().map_err(err)
        } else {
            aggregate::node::init().map_err(err)
        }
    }
    fn on_alarm() -> Result<(), String> {
        let a = actors::self_address();
        if a.class == "driver" {
            let cmd = get("cmd")?;
            if cmd.is_empty() {
                return Ok(());
            }
            let result = drive(&cmd);
            match result {
                Ok(Some(result)) => {
                    put("result", &result)?;
                    put("cmd", "")?;
                }
                Ok(None) => {}
                Err(e) => {
                    put("result", &format!("error: {e}"))?;
                    put("cmd", "")?;
                }
            }
            return Ok(());
        }
        if a.class == "leaf" && a.name == "replay.0" && get("cmd")? == "replay" {
            let one = apply()?;
            let two = apply()?;
            put("result", &format!("{},{}", one.status, two.status))?;
            put("cmd", "")?;
            return Ok(());
        }
        if a.class == "leaf" && a.name == "restart.0" && get("sealed")?.is_empty() {
            // Deterministic crash boundary fixture: reproduce the documented
            // seal transaction and return before making any send. The next
            // event after restart is the unmodified SDK on_alarm.
            storage::exec("BEGIN", &[]).map_err(err)?;
            storage::exec(
                "INSERT INTO wasmkeep_aggregate_outbox (seq,body) VALUES (1,?1)",
                &params![sealed_body()],
            )
            .map_err(err)?;
            storage::exec("DELETE FROM wasmkeep_aggregate_pending", &[]).map_err(err)?;
            storage::exec("UPDATE wasmkeep_aggregate_meta SET next_seq=2", &[]).map_err(err)?;
            put("sealed", "yes")?;
            alarms::set_alarm(wasmkeep_sdk::now_ms() + 60_000);
            storage::exec_durable("COMMIT", &[]).map_err(err)?;
            return Ok(());
        }
        if a.class != "directory" {
            aggregate::node::on_alarm(&config()).map_err(err)?;
        }
        Ok(())
    }
}
fn drive(cmd: &str) -> Result<Option<String>, String> {
    let p: Vec<_> = cmd.split('/').collect();
    let tree = p.get(1).copied().unwrap_or("tree");
    let c = client(tree, 3);
    let result = match p[0] {
        "setup" => {
            c.setup(p[2].parse().map_err(err)?).map_err(err)?;
            "ok".into()
        }
        "stats" => {
            let s = c.stats().map_err(err)?;
            format!(
                "{},{},{},{},{}",
                s.reached, s.batches_applied, s.repeats_skipped, s.gaps, s.children
            )
        }
        "read" => {
            let totals = c.read(&["total", "paid", "missing"]).map_err(err)?;
            assert!(totals[2].is_none());
            let t = totals[0].unwrap_or_default();
            let paid = totals[1].unwrap_or_default();
            format!("{},{},{},{}", t.count, t.sum, paid.count, paid.sum)
        }
        "list" => {
            let (page, more) = c.list("p", None, 1).map_err(err)?;
            assert_eq!(page.len(), 1);
            assert_eq!(page[0].1.sum, 2000);
            let (tail, last) = c.list("p", Some(&page[0].0), 1).map_err(err)?;
            assert_eq!(tail[0].1.sum, -1000);
            format!("{},{},{},{}", page.len(), more, tail.len(), last)
        }
        "add" => {
            let n: usize = p[2].parse().map_err(err)?;
            let route: usize = p[3].parse().map_err(err)?;
            let at: usize = get("progress")?.parse().unwrap_or(0);
            let c = client(tree, route);
            for i in at..n.min(at + 25) {
                c.add(
                    format!("user{i}").as_bytes(),
                    &[("total", 1), ("page:0", 2), ("page:1", -1)],
                )
                .map_err(err)?;
            }
            let at = n.min(at + 25);
            put("progress", &at.to_string())?;
            if at < n {
                alarms::set_alarm(wasmkeep_sdk::now_ms());
                return Ok(None);
            }
            "ok".into()
        }
        "durable" => {
            c.add_durable(b"paid", &[("paid", 250)]).map_err(err)?;
            "ok".into()
        }
        "routes" => {
            let map = wasmkeep_sdk::directory::Client::new(format!("directory/agg:{tree}"))
                .entries()
                .map_err(err)?;
            assert_eq!(map.entries.len(), 3);
            c.clone()
                .route(Route::Snapshot(map))
                .add(b"snap", &[("total", 1)])
                .map_err(err)?;
            c.clone()
                .route(Route::Directory)
                .add(b"dir", &[("total", 1)])
                .map_err(err)?;
            client(tree, 8)
                .add(b"hello", &[("total", 1)])
                .map_err(err)?;
            "ok".into()
        }
        "stranger" => {
            assert_eq!(apply()?.status, 403);
            "ok".into()
        }
        "restart" => {
            client("restart", 1)
                .add(b"x", &[("total", 7)])
                .map_err(err)?;
            "ok".into()
        }
        _ => return Err("unknown command".into()),
    };
    Ok(Some(result))
}
impl http::Guest for Guest {
    fn handle(r: http::IncomingRequest, o: http::ResponseOutparam) {
        let path = r.path_with_query().unwrap_or_default();
        let a = actors::self_address();
        // Test controls only mutate this actor's database or alarm: no calls.
        if a.class == "driver"
            || (a.class == "leaf"
                && matches!(a.name.as_str(), "replay.0" | "restart.0")
                && path.starts_with("/test/"))
        {
            let result = (|| -> Result<String, String> {
                if let Some(cmd) = path.strip_prefix("/test/cmd/") {
                    put("cmd", cmd)?;
                    put("progress", "0")?;
                    put("result", "pending")?;
                    alarms::set_alarm(wasmkeep_sdk::now_ms());
                    Ok("queued".into())
                } else if path == "/test/result" {
                    get("result")
                } else if path == "/test/sealed" {
                    let rows = storage::query("SELECT seq FROM wasmkeep_aggregate_outbox", &[])
                        .map_err(err)?;
                    Ok(format!("{},{}", get("sealed")?, rows.len()))
                } else if path == "/test/resume" {
                    alarms::set_alarm(wasmkeep_sdk::now_ms());
                    Ok("ok".into())
                } else {
                    Err("unknown test path".into())
                }
            })();
            match result {
                Ok(s) => http::respond(o, 200, "text/plain", s.as_bytes()),
                Err(s) => http::respond(o, 500, "text/plain", s.as_bytes()),
            }
        } else if a.class == "directory" {
            wasmkeep_sdk::directory::handler::handle(r, o)
        } else {
            aggregate::node::handle(&config(), r, o)
        }
    }
}
wasmkeep_sdk::export!(Guest);
