//! The TypeScript example of a big room, its front on both engines built by the languages
//! job, with the classes of a release; and the edges of a released TypeScript SDK
//! under them, as while an app moves.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use futures_util::StreamExt;
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, App, HttpComponent};
#[path = "support/fuel.rs"]
mod fuel;
#[path = "support/guests.rs"]
#[allow(dead_code)]
mod guests;
#[path = "support/skips.rs"]
mod skips;
/// The directory component of a release.
fn directory(rt: &Runtime) -> (String, wasmtime::component::Component, Vec<u8>) {
    let wasm = guests::build_guest(
        "../../examples/sharded-kv/directory",
        "sharded_kv_directory",
    );
    ("directory".into(), guests::compile(rt, &wasm), wasm)
}
/// The example's front, if it is built.
fn front(suffix: &str) -> Option<Vec<u8>> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    skips::built(&root.join(format!("../../examples/ts-big-room/front{suffix}.wasm")))
}
/// The classes of a release, one component for the four.
fn released() -> Vec<u8> {
    guests::build_guest("../../examples/patterns/big-room", "patterns_big_room")
}
/// One node serving the example's front and the classes on `data`, `edge` as the edge class
/// if it is another one, with this configuration of the room's classes, and this CPU budget
/// for every event, the front's included.
async fn node(
    data: &std::path::Path,
    front: &[u8],
    edge: Option<Vec<u8>>,
    settings: &str,
    budget: Duration,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
) {
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 512,
        measure_fuel: true,
        cpu_budget: budget,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let front = HttpComponent::new(rt.clone(), &guests::compile(&rt, front)).unwrap();
    let mut cfg = ActorConfig::new(data);
    // One epoch throughout: an event of the room that traps opens another.
    cfg.mailbox.idle_timeout = Duration::from_secs(300);
    let settings = wasmkeep_server::env::parse(settings).unwrap();
    let mut classes = vec![directory(&rt)];
    let released = released();
    let edge = edge.unwrap_or_else(|| released.clone());
    for class in ["room", "pusher", "edge", "relay"] {
        let wasm = if class == "edge" { &edge } else { &released };
        cfg.config.insert(class.into(), settings.clone());
        classes.push((class.into(), guests::compile(&rt, wasm), wasm.clone()));
    }
    for (class, ..) in &classes {
        cfg.access.set(class, wasmkeep_server::Access::Internal);
    }
    let app = App {
        front: Some(front.with_cpu_budget(budget)),
        actors: Some(ActorService::new(rt, cfg, classes).unwrap()),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve(listener, app, async {
        let _ = stopped.await;
    }));
    (addr, stop, server)
}
async fn example(suffix: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=debug")
        .with_test_writer()
        .try_init();
    let Some(front) = front(suffix) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let budget = RuntimeConfig::default().cpu_budget;
    let (addr, stop, server) = node(data.path(), &front, None, "", budget).await;
    let request = |method: &str, path: &str, body: &str| {
        let raw = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(raw.as_bytes()).await.unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).await.unwrap();
            out
        }
    };
    let page = request("GET", "/", "").await;
    assert!(page.starts_with("HTTP/1.1 200") && page.contains("Drop connection"));
    let script = request("GET", "/client.js", "").await;
    assert!(script.contains("RoomClient") && !script.contains("wasmkeep:actor"));
    assert!(
        request("GET", "/rooms/lobby/join?name=bad%20name", "")
            .await
            .starts_with("HTTP/1.1 401")
    );
    assert!(
        request("GET", "/actor/room/lobby", "")
            .await
            .starts_with("HTTP/1.1 403")
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut ws = loop {
        if let Ok((ws, _)) =
            tokio_tungstenite::connect_async(format!("ws://{addr}/rooms/lobby/join?name=alice"))
                .await
        {
            break ws;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "join unavailable: {}",
            request("GET", "/stats?name=alice", "").await
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let ready = ws.next().await.unwrap().unwrap();
    assert!(ready.to_text().unwrap().contains("ready"));
    // A page of another site has this user's cookies, and is refused before anybody is asked.
    let mut foreign = format!("ws://{addr}/rooms/lobby/join?name=alice")
        .into_client_request()
        .unwrap();
    let evil = "https://evil.example".parse().unwrap();
    foreign.headers_mut().insert("origin", evil);
    let refused = tokio_tungstenite::connect_async(foreign).await.unwrap_err();
    assert!(refused.to_string().contains("403"), "{refused}");
    let published = request(
        "POST",
        "/rooms/lobby/publish?name=alice",
        r#"{"body":"hello <world>","id":"retry-1"}"#,
    )
    .await;
    assert!(published.starts_with("HTTP/1.1 200"), "{published}");
    let live = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let live: serde_json::Value = serde_json::from_str(live.to_text().unwrap()).unwrap();
    assert_eq!(live["n"], 1);
    assert_eq!(live["m"][0]["d"], "alice: hello <world>");
    let repeated = request(
        "POST",
        "/rooms/lobby/publish?name=alice",
        r#"{"body":"hello <world>","id":"retry-1"}"#,
    )
    .await;
    assert!(repeated.contains("\"n\":1"), "{repeated}");
    let history = request("GET", "/rooms/lobby/history?name=alice&after=1.0", "").await;
    assert!(
        history.contains("alice: hello <world>") && history.contains("\"more\":false"),
        "{history}"
    );
    let stats = request("GET", "/stats?name=alice", "").await;
    assert!(stats.contains("\"edges\":1"), "{stats}");
    ws.close(None).await.unwrap();
    let _ = stop.send(());
    server.await.unwrap().unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room() {
    example("").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room_starlingmonkey() {
    example("-starlingmonkey").await;
}

/// Front requests [`http`] has had answered in this process (nextest runs
/// each test in its own).
static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

async fn http(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> String {
    let raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(raw.as_bytes()).await.unwrap();
    let mut out = vec![];
    s.read_to_end(&mut out).await.unwrap();
    ANSWERED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    // A chunked body is joined first: a chunk may end inside a character.
    let at = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let head = String::from_utf8(out[..at].to_vec()).unwrap();
    let mut body = out[at..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let (mut joined, mut rest) = (vec![], &body[..]);
        loop {
            let end = rest.windows(2).position(|w| w == b"\r\n").unwrap();
            let n = usize::from_str_radix(std::str::from_utf8(&rest[..end]).unwrap(), 16).unwrap();
            if n == 0 {
                break;
            }
            joined.extend_from_slice(&rest[end + 2..end + 2 + n]);
            rest = &rest[end + 4 + n..];
        }
        body = joined;
    }
    head + &String::from_utf8(body).unwrap()
}

/// `(e, n)` of a publish answer, or the whole answer if it is not a 200.
/// A 429 or 503 is retried under the same id, as clients do (ADR 0040,
/// section 6), for at most 10 s.
async fn publish(addr: std::net::SocketAddr, id: &str, text: &str) -> Result<(u64, u64), String> {
    let body = serde_json::json!({ "body": text, "id": id }).to_string();
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let out = loop {
        let out = http(addr, "POST", "/rooms/lobby/publish?name=alice", &body).await;
        let retry = out.starts_with("HTTP/1.1 503") || out.starts_with("HTTP/1.1 429");
        if !retry || std::time::Instant::now() > until {
            break out;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    if !out.starts_with("HTTP/1.1 200") {
        return Err(out);
    }
    // Plain or chunked: the position is the body's only object.
    let json = &out[out.find('{').ok_or(out.clone())?..=out.rfind('}').ok_or(out.clone())?];
    let v: serde_json::Value = serde_json::from_str(json).map_err(|e| format!("{e}: {out}"))?;
    Ok((v["e"].as_u64().unwrap(), v["n"].as_u64().unwrap()))
}

/// The front's fuel so far: the sum and count of `wasmkeep_front_fuel`,
/// and its requests counted, of every outcome.
fn front_fuel() -> (u64, u64, u64) {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let total = |name: &str| {
        page.lines()
            .filter(|l| l.starts_with(name))
            .map(|l| l.rsplit_once(' ').unwrap().1.parse::<f64>().unwrap() as u64)
            .sum::<u64>()
    };
    (
        total("wasmkeep_front_fuel_sum{"),
        total("wasmkeep_front_fuel_count{"),
        total("wasmkeep_front_requests_total{"),
    )
}

/// The front's fuel once it has counted `requests` requests: a request's
/// instance records its fuel before its outcome is counted, and may end
/// just after the answer's last byte.
async fn fuel_after(requests: u64) -> (u64, u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (sum, count, counted) = front_fuel();
        if counted >= requests {
            return (sum, count);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{counted} of {requests} front requests counted"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// One front request and the fuel it took. Measured once every request
/// answered before it is counted: the last of [`fill`]'s publishes can
/// still be ending (its fuel sample landed inside the window once, the
/// count one too many).
async fn measured(addr: std::net::SocketAddr, path: &str) -> (String, u64) {
    let before = ANSWERED.load(std::sync::atomic::Ordering::SeqCst);
    let (sum, count) = fuel_after(before).await;
    let out = http(addr, "GET", path, "").await;
    let (after, n) = fuel_after(before + 1).await;
    assert_eq!(n, count + 1, "one front fuel sample for one request");
    (out, after - sum)
}

/// Every page of the window, from its start, while `more`: the pages'
/// rows and the most fuel one request took.
async fn walk(addr: std::net::SocketAddr) -> (Vec<usize>, u64) {
    let (mut rows, mut most) = (vec![], 0);
    let mut after = "1.0".to_owned();
    loop {
        let (out, fuel) = measured(
            addr,
            &format!("/rooms/lobby/history?name=alice&after={after}"),
        )
        .await;
        assert!(
            out.starts_with("HTTP/1.1 200"),
            "{}",
            &out[..out.len().min(300)]
        );
        let page: serde_json::Value =
            serde_json::from_str(out.split_once("\r\n\r\n").unwrap().1).unwrap();
        let messages = page["messages"].as_array().unwrap();
        eprintln!("history page: {} rows, {fuel} fuel", messages.len());
        rows.push(messages.len());
        most = most.max(fuel);
        if !page["more"].as_bool().unwrap() {
            return (rows, most);
        }
        let last = &messages.last().unwrap()["position"];
        after = format!("{}.{}", last["e"], last["n"]);
    }
}

/// Publishes `count` messages of `text` under ids `<tag><i>`, 8 at a time.
async fn fill(addr: std::net::SocketAddr, tag: &str, count: u64, text: &str) {
    for batch in 0..count / 8 {
        let mut tasks = Vec::new();
        for i in 0..8 {
            let (id, text) = (format!("{tag}{}", batch * 8 + i), text.to_owned());
            tasks.push(tokio::spawn(async move { publish(addr, &id, &text).await }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap().unwrap().0, 1, "a room event trapped");
        }
    }
}

/// A front's history request forwards the page the room rendered: its fuel
/// does not grow with the page. A full window of 2,000 small messages,
/// then one of 2,000 messages and about 8 MiB, every page walked. Fuel does
/// not depend on the machine: every event gets a long CPU budget, so a
/// costly page is measured rather than cut at 50 ms and a loaded runner
/// cannot fail it; the ceilings are in fuel.
async fn history_fuel(suffix: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_test_writer()
        .try_init();
    let Some(front) = front(suffix) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let budget = Duration::from_secs(10);
    let (addr, stop, server) = node(data.path(), &front, None, "", budget).await;
    // 200-byte bodies ("alice: " and 193 more), as a load test sends.
    fill(addr, "s", 2000, &"y".repeat(193)).await;
    let (rows, small) = walk(addr).await;
    assert_eq!(rows.iter().sum::<usize>(), 2000, "{rows:?}");
    assert_eq!(rows[0], 256, "{rows:?}");
    // 4,193-byte bodies (2,000 characters, 1,093 of them 3 bytes long, and
    // quotes to escape): 2,000 of them are just under 8 MiB, the window.
    let text = format!("{}{}z", "\u{20ac}".repeat(1093), "z\"".repeat(453));
    assert_eq!(text.chars().count(), 2000);
    fill(addr, "b", 2000, &text).await;
    let (rows, big) = walk(addr).await;
    assert_eq!(rows.iter().sum::<usize>(), 2000, "{rows:?}");
    let _ = stop.send(());
    server.await.unwrap().unwrap();
    eprintln!("most front fuel per history page: {small} (200 B), {big} (4 KiB)");
    for (what, fuel) in [("200-byte", small), ("4 KiB", big)] {
        assert!(
            fuel < 100_000_000,
            "a front history page of {what} messages took {fuel} fuel"
        );
    }
    fuel::assert_ceiling(500_000_000);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room_history_page_fuel() {
    history_fuel("").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room_history_page_fuel_starlingmonkey() {
    history_fuel("-starlingmonkey").await;
}

/// The point of a client's name on the room's map.
fn point(key: &str) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for b in key.bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

/// A GET through the front, sent again while the front has no room for it.
async fn page(addr: SocketAddr, path: &str) -> serde_json::Value {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let out = http(addr, "GET", path, "").await;
        let (head, body) = out.split_once("\r\n\r\n").unwrap();
        if head.starts_with("HTTP/1.1 200") {
            return serde_json::from_str(body).unwrap();
        }
        assert!(head.starts_with("HTTP/1.1 503"), "{path}: {out}");
        assert!(Instant::now() < until, "{path}: {out}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A client of the room as a browser is one: it joins again when its edge sends it away,
/// and fetches what it missed. `at` is its last number; one that is not the next fails.
async fn member(addr: SocketAddr, name: String, at: Arc<AtomicU64>) {
    let fetch = async || {
        loop {
            let last = at.load(Ordering::SeqCst);
            let h = page(
                addr,
                &format!("/rooms/lobby/history?name={name}&after=1.{last}"),
            )
            .await;
            assert!(h["reset"].is_null(), "{name}: {h}");
            for (i, m) in (last + 1..).zip(h["messages"].as_array().unwrap()) {
                assert_eq!(m["position"]["n"], i, "{name}: {h}");
                at.store(i, Ordering::SeqCst);
            }
            if h["more"] != true {
                return;
            }
        }
    };
    loop {
        let last = at.load(Ordering::SeqCst);
        let url = format!("ws://{addr}/rooms/lobby/join?name={name}&e=1&n={last}");
        if let Ok((mut ws, _)) = tokio_tungstenite::connect_async(url).await {
            while let Some(Ok(frame)) = ws.next().await {
                if let Some(close) = frame.is_close().then(|| frame.to_string()) {
                    eprintln!("{name} at {last} is sent away: {close}");
                    break;
                }
                if !frame.is_text() {
                    continue; // The node's ping.
                }
                let f: serde_json::Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
                let last = at.load(Ordering::SeqCst);
                match f["t"].as_str() {
                    Some("ready") if f["n"] == last => {}
                    Some("ready" | "behind") => fetch().await,
                    Some("m") => {
                        let first = f["n"].as_u64().unwrap();
                        if first > last + 1 {
                            fetch().await;
                        }
                        let end = first + f["m"].as_array().unwrap().len() as u64 - 1;
                        at.fetch_max(end, Ordering::SeqCst);
                    }
                    _ => {}
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// While an app moves, its edges can still be those of the last TypeScript SDK that has them,
/// under the room, the pusher and the relays of the release. The group grows until there are
/// relays between, and shrinks to one edge again; every client gets every message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_edges_of_0_21_serve_the_released_room() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_test_writer()
        .try_init();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let edge = root.join("tests/guests/ts-released/big-room-0.21.0.wasm");
    let (Some(front), Some(edge)) = (front(""), skips::built(&edge)) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let settings = "CAPACITY=2\nHYSTERESIS_MS=500";
    // What takes long on a slow machine is not what this test is about.
    let budget = Duration::from_secs(10);
    let (addr, stop, server) = node(data.path(), &front, Some(edge), settings, budget).await;

    // A client in each of 20 parts of the map that no edge can hold together with another.
    let mut names = std::collections::BTreeMap::new();
    for i in 0..10_000 {
        let name = format!("client{i}");
        names.entry(point(&name) >> 58).or_insert(name);
    }
    let mut members = vec![];
    for (_, name) in names.into_iter().take(20) {
        let at = Arc::new(AtomicU64::new(0));
        members.push((tokio::spawn(member(addr, name, at.clone())), at));
    }
    let mut head = 0;
    // Publishes until the group is as wanted and everybody has everything.
    let mut until = async |members: &[(_, Arc<AtomicU64>)], wanted: fn(u64, u64) -> bool| {
        let limit = Instant::now() + Duration::from_secs(120);
        loop {
            let id = format!("m{head}");
            let (e, n) = publish(addr, &id, "x").await.unwrap();
            assert_eq!((e, n), (1, head + 1), "an event of the room trapped");
            head = n;
            let s = page(addr, "/stats?name=alice").await;
            let [edges, relays] = ["edges", "relays"].map(|k| s[k].as_u64().unwrap());
            let ready = wanted(edges, relays) && s["changing"].is_null();
            let caught = Instant::now() + Duration::from_secs(if ready { 20 } else { 0 });
            let all = || {
                members
                    .iter()
                    .all(|(_, at)| at.load(Ordering::SeqCst) >= head)
            };
            while !all() && Instant::now() < caught {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            if ready {
                assert!(all(), "message {head} did not come to everybody: {s}");
                return;
            }
            for (task, _) in members {
                let task: &tokio::task::JoinHandle<()> = task;
                assert!(!task.is_finished(), "a client failed");
            }
            assert!(Instant::now() < limit, "at {head}: {s}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    until(&members, |edges, relays| edges > 16 && relays > 0).await;
    for _ in 0..5 {
        until(&members, |_, _| true).await;
    }
    for (task, _) in members.drain(1..) {
        task.abort();
    }
    until(&members, |edges, relays| edges == 1 && relays == 0).await;
    until(&members, |_, _| true).await;
    let _ = stop.send(());
    server.await.unwrap().unwrap();
}
/// A file that an older checkout left is not taken for a component that the
/// folder's build makes.
#[test]
fn an_old_component_is_told_from_a_built_one() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    for (file, made) in [
        ("ts-big-room/front.wasm", true),
        ("ts-big-room/front-starlingmonkey.wasm", true),
        ("ts-big-room/room.wasm", false),
        ("ts-big-room/directory.wasm", false),
        ("ts-sharded-kv/app.wasm", true),
        ("ts-sharded-kv/kv.wasm", false),
        ("go-sharded-kv/app.wasm", true),
        (
            "../crates/wasmkeep-server/tests/guests/ts-released/mapped-0.19.0.wasm",
            true,
        ),
        (
            "../crates/wasmkeep-server/tests/guests/go-fetch/go_fetch-std.wasm",
            true,
        ),
    ] {
        assert_eq!(skips::is_made_there(&root.join(file)), made, "{file}");
    }
}
