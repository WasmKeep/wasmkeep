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
/// A series name of about 110 bytes (the limit is 128): `prefix`, then
/// `i`, then padding.
fn long_series(prefix: &str, i: usize) -> String {
    format!("{prefix}{i:05}{}", "x".repeat(100))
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
        if a.class == "leaf" && a.name == "sdkseal.0" && get("resume")?.is_empty() {
            if get("sealed")?.is_empty() {
                let stopped =
                    aggregate::Error::Storage("test interruption after durable seal".into());
                let result = aggregate::node::on_alarm_with_durable_hook(&config(), || {
                    // The SDK has performed the real seal transaction. This hook
                    // neither creates nor edits aggregation rows.
                    let rows =
                        storage::query("SELECT seq,body FROM wasmkeep_aggregate_outbox", &[])?;
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows.get(0, "seq").and_then(Value::as_i64), Some(1));
                    assert_eq!(
                        rows.get(0, "body").and_then(Value::as_bytes),
                        Some(sealed_body().as_slice())
                    );
                    // Do not flush here: that would mask a missing SDK durable commit.
                    storage::exec(
                        "INSERT INTO test_state (key,value) VALUES ('sealed','yes')",
                        &[],
                    )?;
                    alarms::set_alarm(wasmkeep_sdk::now_ms() + 60_000);
                    Err(stopped.clone())
                });
                assert_eq!(result, Err(stopped));
            }
            return Ok(());
        }
        if a.class == "leaf" && a.name == "calib.0" {
            // One apply of batches of `n` long series, the last new at
            // `seq`, after it the `held` before it (repeats when the root
            // has them): a root's apply by its size (the fuel tests).
            let cmd = get("cmd")?;
            let p: Vec<u64> = cmd.split('-').filter_map(|s| s.parse().ok()).collect();
            let &[n, seq, held] = p.as_slice() else {
                return Ok(());
            };
            let first = seq.saturating_sub(held).max(1);
            let mut body = Vec::new();
            u64bytes(&mut body, seq - first + 1);
            for s in first..=seq {
                let mut batch = Vec::new();
                u64bytes(&mut batch, n);
                for i in 0..n as usize {
                    bytes(&mut batch, long_series(&format!("c{s:03}"), i).as_bytes());
                    u64bytes(&mut batch, 1);
                    u64bytes(&mut batch, 1);
                }
                u64bytes(&mut body, s);
                bytes(&mut body, &batch);
            }
            let response = actors::call(
                "sum/calib",
                &actors::Request {
                    method: "POST".into(),
                    path: "/wasmkeep-aggregate/v1/apply".into(),
                    headers: vec![],
                    body,
                },
            );
            put("result", &response.map_or(0, |r| r.status).to_string())?;
            put("cmd", "")?;
            return Ok(());
        }
        if a.class == "leaf" && a.name == "saturation.0" {
            let phase: u64 = get("cmd")?.parse().map_err(err)?;
            let count = match phase {
                1 | 3 => i64::MAX as u64,
                2 | 4 => 1,
                _ => return Err("bad phase".into()),
            };
            let mut batch = Vec::new();
            u64bytes(&mut batch, 2);
            for (name, sum) in [
                (
                    "high",
                    match phase {
                        1 => i64::MAX,
                        3 => 0,
                        _ => 1,
                    },
                ),
                (
                    "low",
                    match phase {
                        1 => i64::MIN,
                        3 => 0,
                        _ => -1,
                    },
                ),
            ] {
                bytes(&mut batch, name.as_bytes());
                u64bytes(&mut batch, count);
                u64bytes(&mut batch, sum as u64);
            }
            let mut body = Vec::new();
            u64bytes(&mut body, 1);
            u64bytes(&mut body, phase);
            bytes(&mut body, &batch);
            let response = actors::call(
                "sum/saturation",
                &actors::Request {
                    method: "POST".into(),
                    path: "/wasmkeep-aggregate/v1/apply".into(),
                    headers: vec![],
                    body,
                },
            )
            .map_err(err)?;
            assert_eq!(response.status, 200);
            put("result", "ok")?;
            return Ok(());
        }
        // #734: one apply to `sum/seed` of batch `seq`: `n` new long series,
        // the `n` after the previous batch's.
        if a.class == "leaf" && a.name == "seed.0" && !get("cmd")?.is_empty() {
            let cmd = get("cmd")?;
            let (seq, n) = cmd.split_once('-').ok_or("bad seed")?;
            let seq: u64 = seq.parse().map_err(err)?;
            let n: u64 = n.parse().map_err(err)?;
            let mut batch = Vec::new();
            u64bytes(&mut batch, n);
            for i in (seq - 1) * n..seq * n {
                bytes(&mut batch, long_series("seed", i as usize).as_bytes());
                u64bytes(&mut batch, 1);
                u64bytes(&mut batch, 1);
            }
            let mut body = Vec::new();
            u64bytes(&mut body, 1);
            u64bytes(&mut body, seq);
            bytes(&mut body, &batch);
            let response = actors::call(
                "sum/seed",
                &actors::Request {
                    method: "POST".into(),
                    path: "/wasmkeep-aggregate/v1/apply".into(),
                    headers: vec![],
                    body,
                },
            )
            .map_err(err)?;
            put("result", &response.status.to_string())?;
            put("cmd", "")?;
            return Ok(());
        }
        if a.class == "leaf" && a.name == "restart.0" && get("sealed")?.is_empty() {
            // Persisted-outbox restart fixture: manually insert a batch. This
            // tests reopening/replay, not the SDK seal transaction.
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
        "saturation" => {
            // Calls stay on the driver/leaf alarms, including test controls.
            let path = if get("progress")? == "0" {
                put("progress", "1")?;
                format!("/test/cmd/{}", p[1])
            } else {
                "/test/result".into()
            };
            let response = actors::call(
                "leaf/saturation.0",
                &actors::Request {
                    method: "POST".into(),
                    path,
                    headers: vec![],
                    body: vec![],
                },
            )
            .map_err(err)?;
            assert_eq!(response.status, 200);
            if response.body != b"ok" {
                alarms::set_alarm(wasmkeep_sdk::now_ms() + 10);
                return Ok(None);
            }
            "ok".into()
        }
        "saturation-check" => {
            let phase: u64 = p[1].parse().map_err(err)?;
            let repeats: u64 = p[2].parse().map_err(err)?;
            let c = client("saturation", 1);
            let count = match phase {
                1 => i64::MAX as u64,
                2 => i64::MAX as u64 + 1,
                _ => u64::MAX,
            };
            let totals = vec![
                Some(aggregate::Total {
                    count,
                    sum: i64::MAX,
                }),
                Some(aggregate::Total {
                    count,
                    sum: i64::MIN,
                }),
            ];
            assert_eq!(c.read(&["high", "low"]).map_err(err)?, totals);
            let (page, more) = c.list("", None, 2).map_err(err)?;
            assert!(!more);
            assert_eq!(
                page.iter().map(|(_, t)| Some(*t)).collect::<Vec<_>>(),
                totals
            );
            let stats = c.stats().map_err(err)?;
            assert_eq!(stats.batches_applied, phase);
            assert_eq!(stats.repeats_skipped, repeats);
            assert_eq!(
                stats.saturations,
                match phase {
                    1 => 0,
                    2 | 3 => 2,
                    _ => 6,
                }
            );
            "ok".into()
        }
        "cap-seed" | "cap-confirmed" => {
            let response = actors::call(
                &format!("sum/{tree}"),
                &actors::Request {
                    method: "POST".into(),
                    path: format!("/test/{}", p[0]),
                    headers: vec![],
                    body: vec![],
                },
            )
            .map_err(err)?;
            assert_eq!(response.status, 200);
            String::from_utf8(response.body).map_err(err)?
        }
        "cap-check" => {
            let name = format!("s{:04}{}", 255, "x".repeat(100));
            assert_eq!(
                c.read(&[&name, "missing"]).map_err(err)?,
                vec![Some(aggregate::Total { count: 1, sum: 7 }), None]
            );
            let mut after = None;
            let mut seen = 0;
            loop {
                let (page, more) = c.list("s", after.as_deref(), 7).map_err(err)?;
                for (name, total) in &page {
                    assert_eq!(*name, format!("s{seen:04}{}", "x".repeat(100)));
                    assert_eq!(*total, aggregate::Total { count: 1, sum: 7 });
                    seen += 1;
                }
                after = page.last().map(|(name, _)| name.clone());
                if !more {
                    break;
                }
            }
            assert_eq!(seen, 256);
            assert!(c.stats().map_err(err)?.series >= 256);
            "ok".into()
        }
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
        // ADR 0047, section 9's shape: `n` adds, each `total` and one of
        // `pages` pages (which sort before `total`), through `Leaves(1)`;
        // 25 adds an alarm.
        "pages" => {
            let n: usize = p[2].parse().map_err(err)?;
            let pages: usize = p[3].parse().map_err(err)?;
            let mut i: usize = get("progress")?.parse().unwrap_or(0);
            let c = client(tree, 1);
            for _ in 0..25 {
                if i >= n {
                    break;
                }
                let page = format!("page:{:04}", i % pages);
                c.add(format!("k{i}").as_bytes(), &[("total", 1), (&page, 1)])
                    .map_err(err)?;
                i += 1;
            }
            put("progress", &i.to_string())?;
            if i < n {
                alarms::set_alarm(wasmkeep_sdk::now_ms());
                return Ok(None);
            }
            "ok".into()
        }
        // `n` distinct long series, `per` to an add, through `Leaves(1)`; 25
        // adds an alarm.
        "spread" => {
            let n: usize = p[2].parse().map_err(err)?;
            let per: usize = p[3].parse().map_err(err)?;
            let mut i: usize = get("progress")?.parse().unwrap_or(0);
            let c = client(tree, 1);
            for _ in 0..25 {
                if i >= n {
                    break;
                }
                let names: Vec<String> = (i..n.min(i + per)).map(|j| long_series("s", j)).collect();
                let amounts: Vec<(&str, i64)> = names.iter().map(|s| (s.as_str(), 1)).collect();
                c.add(format!("k{i}").as_bytes(), &amounts).map_err(err)?;
                i = n.min(i + per);
            }
            put("progress", &i.to_string())?;
            if i < n {
                alarms::set_alarm(wasmkeep_sdk::now_ms());
                return Ok(None);
            }
            "ok".into()
        }
        // How many of `spread`'s `n` series the root holds, then the sum of
        // their counts.
        "spread-check" => {
            let n: usize = p[2].parse().map_err(err)?;
            let names: Vec<String> = (0..n).map(|j| long_series("s", j)).collect();
            let (mut present, mut counted) = (0u64, 0u64);
            // A read of 100 names at a time: one of 1,024 long names costs a
            // QuickJS root several times an apply of 64.
            for chunk in names.chunks(100) {
                let asked: Vec<&str> = chunk.iter().map(String::as_str).collect();
                for t in c.read(&asked).map_err(err)?.into_iter().flatten() {
                    present += 1;
                    counted += t.count;
                }
            }
            format!("{present},{counted}")
        }
        // One apply of `n` new series at `seq`, from leaf calib.0 to the
        // root sum/calib: its answer's status.
        "calib" => {
            let path = if get("progress")? == "0" {
                put("progress", "1")?;
                format!("/test/cmd/{}-{}-{}", p[1], p[2], p.get(3).unwrap_or(&"0"))
            } else {
                "/test/result".into()
            };
            let response = actors::call(
                "leaf/calib.0",
                &actors::Request {
                    method: "POST".into(),
                    path,
                    headers: vec![],
                    body: vec![],
                },
            )
            .map_err(err)?;
            assert_eq!(response.status, 200);
            let body = String::from_utf8(response.body).map_err(err)?;
            if body == "pending" || body == "queued" {
                alarms::set_alarm(wasmkeep_sdk::now_ms() + 10);
                return Ok(None);
            }
            body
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
        // #734: batch `seq` of `n` long series applied to `sum/seed` (through
        // leaf/seed.0, a child of it): the apply's status.
        "seed" => {
            let path = if get("progress")? == "0" {
                put("progress", "1")?;
                format!("/test/cmd/{}-{}", p[1], p[2])
            } else {
                "/test/result".into()
            };
            let response = actors::call(
                "leaf/seed.0",
                &actors::Request {
                    method: "POST".into(),
                    path,
                    headers: vec![],
                    body: vec![],
                },
            )
            .map_err(err)?;
            assert_eq!(response.status, 200);
            let body = String::from_utf8(response.body).map_err(err)?;
            if body == "pending" || body == "queued" {
                alarms::set_alarm(wasmkeep_sdk::now_ms() + 10);
                return Ok(None);
            }
            body
        }
        // #734: one read of the first `n` long series from `sum/seed`: how
        // many it holds, then the sum of their counts.
        "readmany" => {
            let n: usize = p[1].parse().map_err(err)?;
            let names: Vec<String> = (0..n).map(|i| long_series("seed", i)).collect();
            let asked: Vec<&str> = names.iter().map(String::as_str).collect();
            let (mut present, mut counted) = (0u64, 0u64);
            for t in Client::new("seed")
                .with(config())
                .read(&asked)
                .map_err(err)?
                .into_iter()
                .flatten()
            {
                present += 1;
                counted += t.count;
            }
            format!("{present},{counted}")
        }
        "restart" | "sdkseal" => {
            client(p[0], 1).add(b"x", &[("total", 7)]).map_err(err)?;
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
        if (a.class == "sum" && a.name == "cap" && path.starts_with("/test/"))
            || a.class == "driver"
            || (a.class == "leaf"
                && matches!(
                    a.name.as_str(),
                    "replay.0" | "restart.0" | "sdkseal.0" | "saturation.0" | "calib.0" | "seed.0"
                )
                && path.starts_with("/test/"))
        {
            let result = (|| -> Result<String, String> {
                if path == "/test/cap-seed" {
                    storage::exec("BEGIN", &[]).map_err(err)?;
                    for i in 0..256 {
                        storage::exec(
                            "INSERT INTO wasmkeep_aggregate_totals VALUES (?1,1,7)",
                            &params![format!("s{i:04}{}", "x".repeat(100))],
                        )
                        .map_err(err)?;
                    }
                    storage::exec_durable("COMMIT", &[]).map_err(err)?;
                    // Prove the fixture actually exceeds the configured host cap.
                    let error = storage::query(
                        "SELECT series,count,sum FROM wasmkeep_aggregate_totals",
                        &[],
                    )
                    .unwrap_err();
                    assert!(error.to_string().contains("result larger than"));
                    Ok("ok".into())
                } else if path == "/test/cap-confirmed" {
                    let rows =
                        storage::query("SELECT have,durable FROM wasmkeep_aggregate_children", &[])
                            .map_err(err)?;
                    Ok(if rows.len() == 1
                        && rows.get(0, "have").and_then(Value::as_i64) == Some(1)
                        && rows.get(0, "durable").and_then(Value::as_i64) == Some(1)
                    {
                        "yes"
                    } else {
                        "no"
                    }
                    .into())
                } else if let Some(cmd) = path.strip_prefix("/test/cmd/") {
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
                } else if path == "/test/snapshot" {
                    let rows = storage::query(
                        "SELECT seq,body FROM wasmkeep_aggregate_outbox ORDER BY seq",
                        &[],
                    )
                    .map_err(err)?;
                    let meta = storage::query("SELECT next_seq FROM wasmkeep_aggregate_meta", &[])
                        .map_err(err)?;
                    let pending =
                        storage::query("SELECT COUNT(*) AS n FROM wasmkeep_aggregate_pending", &[])
                            .map_err(err)?;
                    let exact = rows.get(0, "seq").and_then(Value::as_i64) == Some(1)
                        && rows.get(0, "body").and_then(Value::as_bytes)
                            == Some(sealed_body().as_slice());
                    Ok(format!(
                        "{},{},{},{},{}",
                        get("sealed")?,
                        rows.len(),
                        meta.get(0, "next_seq").and_then(Value::as_i64).unwrap_or(0),
                        pending.get(0, "n").and_then(Value::as_i64).unwrap_or(-1),
                        exact
                    ))
                } else if path == "/test/resume" {
                    put("resume", "yes")?;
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
