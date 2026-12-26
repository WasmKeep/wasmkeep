//! Shared with the cluster fixture so the HTTP API exercises the same client.
use http::{IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{
    directory::Keep,
    env,
    headers::Headers,
    http, kv,
    shard::Admin,
    shard::operator::{Answer, Operator},
};

fn param<'a>(path: &'a str, name: &str) -> Option<&'a str> {
    path.split_once('?')?
        .1
        .split('&')
        .find_map(|p| p.strip_prefix(name)?.strip_prefix('='))
}
fn authorized(r: &IncomingRequest) -> bool {
    let Some(token) = env::get("ADMIN_TOKEN").filter(|t| !t.is_empty()) else {
        return false;
    };
    r.headers()
        .get("authorization")
        .first()
        .and_then(|v| v.strip_prefix(b"Bearer "))
        .is_some_and(|v| {
            v.len() == token.len()
                && v.iter().zip(token.bytes()).fold(0, |a, (x, y)| a | (x ^ y)) == 0
        })
}
/// `x-shard` (the shard that served the key) and `x-shard-map` (the map
/// version of the range it served under, as the shard's own rows hold it;
/// absent from a shard before 0.16.1), which shardload logs and
/// bench/shardcheck.py checks: no two shards for one key under one map
/// version.
fn name_shard(client: &kv::MapClient, headers: &mut Headers) {
    if let Some(answered) = client.last_answered() {
        headers.set("x-shard", answered.shard);
        if let Some(version) = answered.version {
            headers.set("x-shard-map", version.to_string());
        }
    }
}
fn unhex(s: &str) -> Option<Vec<u8>> {
    let pairs = s.trim().as_bytes().chunks(2);
    let byte = |p: &[u8]| u8::from_str_radix(std::str::from_utf8(p).ok()?, 16).ok();
    pairs.map(byte).collect()
}
/// What the operator answered: its lines, what to do next, and `clean` or not.
fn operated(
    answer: Result<Answer, wasmkeep_sdk::shard::Error>,
    advice: bool,
) -> Result<(u16, Vec<u8>), String> {
    let hex = |b: &[u8]| b.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let a = match answer {
        Err(e @ wasmkeep_sdk::shard::Error::Refused(_)) => {
            return Ok((409, format!("{e}\n").into_bytes()));
        }
        a => a.map_err(|e| e.to_string())?,
    };
    if !a.again.is_empty() {
        let text = format!("{}\nagain: {}\n", a.waits, hex(&a.again));
        return Ok((503, text.into_bytes()));
    }
    let stopped = !a.newer.is_empty();
    let mut out: String = a.newer.iter().map(|t| format!("{t}\n")).collect();
    out.extend(a.lines.iter().map(|l| format!("{}\n", l.text)));
    if advice || stopped {
        out.extend(a.advice.iter().map(|t| format!("-> {t}\n")));
    }
    if stopped {
        out.push_str(&format!("accept: {}\nnot repaired\n", hex(&a.accept)));
    } else {
        out.push_str(if a.clean { "clean\n" } else { "not clean\n" });
    }
    Ok((if a.clean { 200 } else { 409 }, out.into_bytes()))
}
fn route(r: &IncomingRequest, headers: &mut Headers) -> Result<(u16, Vec<u8>), String> {
    let path = r.path_with_query().unwrap_or_default();
    let route = path.split('?').next().unwrap_or_default();
    // The shape `admin/setup` makes and the route assumes: `SHARDS` in the
    // app's environment, 1 when unset. Shape(n) deliberately stays stale
    // after a split. Refusals cause the SDK to refresh the map; the map
    // never authorizes a shard to serve.
    let shards = env::get("SHARDS")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(1);
    // The map: `MAP` in the app's environment, `users` when unset.
    let map = env::get("MAP").unwrap_or_else(|| "users".into());
    let client = kv::Client::on_map("kv", &map)
        .route(kv::Route::Shape(shards))
        .retry_for(500);
    let admin = Admin::new("kv", &map);
    let operator = Operator::new("kv", &map);
    let text = |s: String| Ok((200, s.into_bytes()));
    if route.starts_with("/admin/") {
        if !authorized(r) {
            return Ok((403, b"an operator token is required\n".to_vec()));
        }
        return match (r.method(), route) {
            (Method::Post, "/admin/setup") => admin
                .setup(shards)
                .map(|v| (200, format!("{v}\n").into_bytes()))
                .map_err(|e| e.to_string()),
            // `Admin::source`: the keeper, the map and the source's change,
            // without the size of every shard that `status()` reads (a
            // `count` on each), which a poller at 200 ms cannot afford under
            // load.
            (Method::Get, "/admin/status") => {
                let s = admin.source().map_err(|e| e.to_string())?;
                text(match s.keeper.current {
                    Some(g) => {
                        let change = s.source.and_then(|s| s.change);
                        // The source's own counters, for the closed window
                        // (bench/shardwindow.py).
                        let counters = change.as_ref().map_or(String::new(), |c| {
                            format!(
                                " pages={} closed_ms={} reopenings={} delta={} stalled={}",
                                c.pages,
                                c.closed_ms,
                                c.reopenings,
                                c.delta,
                                u8::from(c.stalled)
                            )
                        });
                        format!(
                            "op={} source={} step={} target={}{counters}\n",
                            g.op,
                            g.source,
                            change.map_or("unknown".into(), |c| c.step),
                            g.target
                        )
                    }
                    None => format!("idle last_ended={}\n", s.keeper.last_ended),
                })
            }
            // After a restore, with the map held: `highest` is the highest
            // shard number `wasmkeep actor list --map users` prints. The map's
            // operator reads every part of it.
            (Method::Post, "/admin/check") => {
                let highest = match param(&path, "highest") {
                    None => None,
                    Some(v) => match v.parse::<u64>() {
                        Ok(n) => Some(n),
                        Err(_) => return Ok((400, b"give highest as a decimal u64\n".to_vec())),
                    },
                };
                operated(operator.check(highest), true)
            }
            // With the map held, after `check`. It can stop with rows that the map
            // leaves behind: export and compare them, then send the text after
            // `accept: ` as the body. Or say `again: `: then with `&again=` that text,
            // and the same body.
            (Method::Post, "/admin/repair") => {
                let Some(highest) = param(&path, "highest").and_then(|v| v.parse::<u64>().ok())
                else {
                    return Ok((400, b"give highest as a decimal u64\n".to_vec()));
                };
                let accept = http::read_body(r, 8 << 20).unwrap_or_default();
                let accept = unhex(&String::from_utf8_lossy(&accept));
                let again = unhex(param(&path, "again").unwrap_or_default());
                let (Some(accept), Some(again)) = (accept, again) else {
                    return Ok((400, b"not what a repair gave\n".to_vec()));
                };
                operated(operator.repair(highest, &accept, &again), false)
            }
            // The same for several maps of the class, after a restore of the whole app: a
            // line `MAP HIGHEST` for each in the body. Each map has its own operator, so
            // this is a loop. One that stops keeps no other from its repair.
            (Method::Post, "/admin/repair-all") => {
                let body = http::read_body(r, 64 << 10).unwrap_or_default();
                let body = String::from_utf8_lossy(&body).into_owned();
                let began = std::time::Instant::now();
                let (mut out, mut all) = (String::new(), true);
                for line in body.lines().filter(|l| !l.trim().is_empty()) {
                    let mut words = line.split_whitespace();
                    let (Some(map), Some(Ok(highest)), None) = (
                        words.next(),
                        words.next().map(str::parse::<u64>),
                        words.next(),
                    ) else {
                        return Ok((400, b"give a line `MAP HIGHEST` for each map\n".to_vec()));
                    };
                    // A repair takes up to 20 s: none begins that this event has no time
                    // for. Asked again, the maps that are clean take a moment.
                    let said = if began.elapsed().as_secs() >= 5 {
                        "not reached: send the same again".to_owned()
                    } else {
                        match Operator::new("kv", map).repair(highest, b"", b"") {
                            Ok(a) if a.clean => {
                                out.push_str(&format!("{map}: clean\n"));
                                continue;
                            }
                            Ok(a) if !a.again.is_empty() => {
                                format!("not done yet: {}: send the same again", a.waits)
                            }
                            // Rows to compare, or what only you can decide.
                            Ok(a) => format!("stopped: {}", a.advice.join(" ")),
                            Err(e) => format!("failed: {e}"),
                        }
                    };
                    all = false;
                    out.push_str(&format!("{map}: {said}\n"));
                }
                Ok((if all { 200 } else { 409 }, out.into_bytes()))
            }
            (Method::Get, "/admin/map") => text(
                admin
                    .entries()
                    .map_err(|e| e.to_string())?
                    .entries
                    .iter()
                    .map(|e| {
                        format!(
                            "{} {} {}\n",
                            e.lo,
                            e.hi.map_or("max".into(), |v| v.to_string()),
                            e.target
                        )
                    })
                    .collect(),
            ),
            (Method::Post, "/admin/split") | (Method::Post, "/admin/merge") => {
                let Some(lo) = param(&path, "lo").and_then(|v| v.parse::<u64>().ok()) else {
                    return Ok((400, b"give lo as a decimal u64\n".to_vec()));
                };
                let op = if route.ends_with("split") {
                    let Some(at) = param(&path, "at").and_then(|v| v.parse::<u64>().ok()) else {
                        return Ok((400, b"give at as a decimal u64\n".to_vec()));
                    };
                    admin.split(lo, at)
                } else {
                    let keep = match param(&path, "keep") {
                        Some("left") => Keep::Left,
                        Some("right") => Keep::Right,
                        _ => return Ok((400, b"give keep=left or keep=right\n".to_vec())),
                    };
                    admin.merge(lo, keep)
                };
                match op {
                    Ok(op) => text(format!("{op}\n")),
                    Err(wasmkeep_sdk::shard::Error::Busy(e)) => Ok((409, e.into_bytes())),
                    Err(
                        wasmkeep_sdk::shard::Error::Invalid(e)
                        | wasmkeep_sdk::shard::Error::Refused(e),
                    ) => Ok((400, e.into_bytes())),
                    Err(e) => Err(e.to_string()),
                }
            }
            // The change `op` that split or merge answered: `false` once it is
            // past the point where the map changes, or not in progress.
            (Method::Post, "/admin/cancel") => {
                let Some(op) = param(&path, "op").and_then(|v| v.parse::<u64>().ok()) else {
                    return Ok((400, b"give op as a decimal u64\n".to_vec()));
                };
                match admin.cancel(op) {
                    Ok(cancelled) => text(format!("{cancelled}\n")),
                    Err(e @ wasmkeep_sdk::shard::Error::Refused(_)) => {
                        Ok((409, format!("{e}\n").into_bytes()))
                    }
                    Err(e) => Err(e.to_string()),
                }
            }
            _ => Ok((405, b"use the documented operator method\n".to_vec())),
        };
    }
    match (r.method(), route.strip_prefix("/kv/")) {
        (Method::Put, Some(key)) if !key.is_empty() => {
            let Some(value) = http::read_body(r, 1 << 20) else {
                return Ok((413, b"value over 1 MiB\n".to_vec()));
            };
            let version = client.put(key, value).map_err(|e| e.to_string())?;
            name_shard(&client, headers);
            text(format!("{version}\n"))
        }
        (Method::Get, Some(key)) if !key.is_empty() => {
            let entry = client.get(key).map_err(|e| e.to_string())?;
            name_shard(&client, headers);
            Ok(match entry {
                Some(entry) => (200, entry.value),
                None => (404, b"no such key\n".to_vec()),
            })
        }
        (Method::Delete, Some(key)) if !key.is_empty() => {
            let there = client.delete(key).map_err(|e| e.to_string())?;
            name_shard(&client, headers);
            text(format!("{there}\n"))
        }
        (Method::Get, _) if route == "/kv" => {
            let keys = client
                .list(
                    param(&path, "prefix").unwrap_or_default(),
                    param(&path, "after").map(str::as_bytes),
                    1000,
                )
                .map_err(|e| e.to_string())?;
            text(
                keys.iter()
                    .map(|k| format!("{}\n", String::from_utf8_lossy(k)))
                    .collect(),
            )
        }
        _ => Ok((404, b"see the README for routes\n".to_vec())),
    }
}
pub fn handle(r: IncomingRequest, out: ResponseOutparam) {
    let mut headers = Headers::new();
    let (status, body) = route(&r, &mut headers).unwrap_or_else(|e| {
        headers = Headers::new();
        (503, format!("retry: {e}\n").into_bytes())
    });
    headers.set("content-type", "text/plain");
    http::respond_headers(out, status, &headers, &body);
}
