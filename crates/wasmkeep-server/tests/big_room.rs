//! The actual TypeScript example, on both engines built by the languages job.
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
/// The example's front, then the TypeScript room, pusher, edge and relay, deprecated:
/// one component for the four.
fn components(suffix: &str) -> Vec<PathBuf> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let front = root.join(format!("../../examples/ts-big-room/front{suffix}.wasm"));
    let class = root.join(format!("tests/guests/ts-fetch/big_room{suffix}.wasm"));
    vec![front, class.clone(), class.clone(), class.clone(), class]
}
async fn example(suffix: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=debug")
        .with_test_writer()
        .try_init();
    let paths = components(suffix);
    if !paths.iter().all(|p| skips::is_built(p)) {
        return;
    }
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let front = HttpComponent::new(
        rt.clone(),
        &guests::compile(&rt, &std::fs::read(&paths[0]).unwrap()),
    )
    .unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut cfg = ActorConfig::new(data.path());
    let mut classes = vec![];
    for (class, path) in ["room", "pusher", "edge", "relay"].iter().zip(&paths[1..]) {
        cfg.access.set(class, wasmkeep_server::Access::Internal);
        let wasm = std::fs::read(path).unwrap();
        classes.push(((*class).into(), guests::compile(&rt, &wasm), wasm));
    }
    cfg.access
        .set("directory", wasmkeep_server::Access::Internal);
    classes.push(directory(&rt));
    let service = ActorService::new(rt, cfg, classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve(
        listener,
        App {
            front: Some(front),
            actors: Some(service),
        },
        async {
            let _ = stopped.await;
        },
    ));
    let request = |method: &str, path: &str, body: &str| {
        let raw = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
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
        request("GET", "/join?name=bad%20name", "")
            .await
            .starts_with("HTTP/1.1 400")
    );
    assert!(
        request("GET", "/actor/room/lobby", "")
            .await
            .starts_with("HTTP/1.1 403")
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut ws = loop {
        if let Ok((ws, _)) =
            tokio_tungstenite::connect_async(format!("ws://{addr}/join?name=alice")).await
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
    let published = request(
        "POST",
        "/publish?name=alice",
        r#"{"text":"hello <world>","id":"retry-1"}"#,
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
        "/publish?name=alice",
        r#"{"text":"hello <world>","id":"retry-1"}"#,
    )
    .await;
    assert!(repeated.contains("\"n\":1"), "{repeated}");
    let history = request("GET", "/history?name=alice&after=1.0", "").await;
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

/// One node serving the example's front and classes on `data`, at the
/// default CPU budget (50 ms per event).
async fn node(
    suffix: &str,
    data: &std::path::Path,
) -> Option<(
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
)> {
    node_with(suffix, data, None, None).await
}

/// [`node`], with another component as the edge class, and another CPU
/// budget for every event, the front's included.
async fn node_with(
    suffix: &str,
    data: &std::path::Path,
    edge: Option<PathBuf>,
    budget: Option<Duration>,
) -> Option<(
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
)> {
    let mut paths = components(suffix);
    if let Some(edge) = edge {
        paths[3] = edge;
    }
    if !paths.iter().all(|p| skips::is_built(p)) {
        return None;
    }
    let mut config = RuntimeConfig {
        max_instances: 512,
        measure_fuel: true,
        ..RuntimeConfig::default()
    };
    assert_eq!(config.cpu_budget, Duration::from_millis(50));
    if let Some(budget) = budget {
        config.cpu_budget = budget;
    }
    let rt = Runtime::new(&config).unwrap();
    let mut front = HttpComponent::new(
        rt.clone(),
        &guests::compile(&rt, &std::fs::read(&paths[0]).unwrap()),
    )
    .unwrap();
    if let Some(budget) = budget {
        front = front.with_cpu_budget(budget);
    }
    let mut cfg = ActorConfig::new(data);
    let mut classes = vec![];
    for (class, path) in ["room", "pusher", "edge", "relay"].iter().zip(&paths[1..]) {
        cfg.access.set(class, wasmkeep_server::Access::Internal);
        let wasm = std::fs::read(path).unwrap();
        classes.push(((*class).into(), guests::compile(&rt, &wasm), wasm));
    }
    cfg.access
        .set("directory", wasmkeep_server::Access::Internal);
    classes.push(directory(&rt));
    let service = ActorService::new(rt, cfg, classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve(
        listener,
        App {
            front: Some(front),
            actors: Some(service),
        },
        async {
            let _ = stopped.await;
        },
    ));
    Some((addr, stop, server))
}

/// Front requests [`http`] has had answered in this process (nextest runs
/// each test in its own).
static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

async fn http(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> String {
    let raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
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
    let body = serde_json::json!({ "text": text, "id": id }).to_string();
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let out = loop {
        let out = http(addr, "POST", "/publish?name=alice", &body).await;
        let retry = out.starts_with("HTTP/1.1 503") || out.starts_with("HTTP/1.1 429");
        if !retry || std::time::Instant::now() > until {
            break out;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    if !out.starts_with("HTTP/1.1 200") {
        return Err(out);
    }
    // Plain or chunked: the JSON array is the body's only bracketed span.
    let json = &out[out.find('[').ok_or(out.clone())?..=out.rfind(']').ok_or(out.clone())?];
    let v: serde_json::Value = serde_json::from_str(json).map_err(|e| format!("{e}: {out}"))?;
    Ok((v[0]["e"].as_u64().unwrap(), v[0]["n"].as_u64().unwrap()))
}

/// The room's database under `data`: the one file with a scale row.
fn room_db(data: &std::path::Path) -> PathBuf {
    let mut todo = vec![data.to_path_buf()];
    while let Some(dir) = todo.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else if let Ok(db) = rusqlite::Connection::open_with_flags(
                &path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            ) && db
                .query_row("SELECT count(*) FROM wasmkeep_room_scale", [], |r| {
                    r.get::<_, i64>(0)
                })
                .is_ok_and(|n| n == 1)
            {
                return path;
            }
        }
    }
    panic!("no room database under {}", data.display());
}

/// Rewrites the stopped room's scale row: its edge, then 199 more, and
/// relays of 16 edges each.
fn seed_topology(data: &std::path::Path) {
    seed_edges(data, 200, "f");
}

/// [`seed_topology`] with `count` edges named `edge/lobby.<tag><i>`.
fn seed_edges(data: &std::path::Path, count: u64, tag: &str) {
    let db = rusqlite::Connection::open(room_db(data)).unwrap();
    let raw: String = db
        .query_row("SELECT data FROM wasmkeep_room_scale WHERE id=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    let mut state: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let first = state["children"][0]["name"].as_str().unwrap().to_owned();
    let step = u64::MAX / count;
    let children: Vec<_> = (0..count)
        .map(|i| {
            let name = if i == 0 && tag == "f" {
                first.clone()
            } else {
                format!("edge/lobby.{tag}{i}")
            };
            let mut c =
                serde_json::json!({ "name": name, "lo": { "$u64": (i * step).to_string() } });
            if i + 1 < count {
                c["hi"] = serde_json::json!({ "$u64": ((i + 1) * step).to_string() });
            }
            c
        })
        .collect();
    let relays: Vec<_> = children
        .chunks(16)
        .enumerate()
        .map(|(r, c)| serde_json::json!({ "name": format!("relay/lobby.r{r}"), "edges": c.iter().map(|c| c["name"].clone()).collect::<Vec<_>>() }))
        .collect();
    state["children"] = serde_json::Value::Array(children);
    state["relays"] = serde_json::Value::Array(relays);
    db.execute(
        "UPDATE wasmkeep_room_scale SET data=?1 WHERE id=1",
        [state.to_string()],
    )
    .unwrap();
}

/// A room whose window is full (2,000 messages),
/// whose history pages are full and whose callers leave mid-answer must
/// keep serving at the default 50 ms budget, before and after a restart.
/// A room event that traps discards the instance, and the next publish
/// then opens a new epoch: one epoch throughout proves no room event
/// trapped.
async fn heavy(suffix: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_test_writer()
        .try_init();
    let data = tempfile::tempdir().unwrap();
    let Some((addr, stop, server)) = node(suffix, data.path()).await else {
        return;
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut ws = loop {
        if let Ok((ws, _)) =
            tokio_tungstenite::connect_async(format!("ws://{addr}/join?name=alice")).await
        {
            break ws;
        }
        assert!(std::time::Instant::now() < deadline, "join unavailable");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // The socket's frames: the highest number delivered.
    let seen = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let reader = {
        let seen = seen.clone();
        tokio::spawn(async move {
            while let Some(Ok(frame)) = ws.next().await {
                let Ok(text) = frame.to_text() else { continue };
                let Ok(v) = serde_json::from_str::<serde_json::Value>(text) else {
                    continue;
                };
                let last = match v["t"].as_str() {
                    Some("m") => {
                        v["n"].as_u64().unwrap() + v["m"].as_array().unwrap().len() as u64 - 1
                    }
                    Some("behind") | Some("ready") => v["n"].as_u64().unwrap_or(0),
                    _ => continue,
                };
                seen.fetch_max(last, std::sync::atomic::Ordering::Relaxed);
            }
        })
    };
    let text = "y".repeat(1900);
    let total = 2100u64;
    let mut numbers = Vec::new();
    for batch in 0..total / 6 {
        let mut tasks = Vec::new();
        for i in 0..6 {
            let text = text.clone();
            tasks.push(tokio::spawn(async move {
                publish(addr, &format!("m{}", batch * 6 + i), &text).await
            }));
        }
        for t in tasks {
            let (e, n) = t
                .await
                .unwrap()
                .unwrap_or_else(|out| panic!("publish failed: {out}"));
            assert_eq!(e, 1, "a room event trapped (new epoch) by message {n}");
            numbers.push(n);
        }
    }
    numbers.sort_unstable();
    assert_eq!(numbers, (1..=total).collect::<Vec<_>>());
    // A retry under an id still in the window answers its number.
    assert_eq!(publish(addr, "m2000", &text).await.unwrap().0, 1);
    // Full history pages, and callers that leave after the headers.
    for _ in 0..20 {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /history?name=alice&after=1.0 HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut head = [0u8; 64];
        let _ = s.read(&mut head).await.unwrap();
        drop(s);
    }
    let page = http(addr, "GET", "/history?name=alice&after=1.0", "").await;
    assert!(
        page.starts_with("HTTP/1.1 200") && page.contains("\"reset\""),
        "{}",
        &page[..page.len().min(300)]
    );
    assert_eq!(
        publish(addr, "after-pages", "ok").await.unwrap(),
        (1, total + 1)
    );
    let caught = std::time::Instant::now() + Duration::from_secs(30);
    while seen.load(std::sync::atomic::Ordering::Relaxed) < total + 1 {
        assert!(
            std::time::Instant::now() < caught,
            "the socket reached {} of {}",
            seen.load(std::sync::atomic::Ordering::Relaxed),
            total + 1
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    reader.abort();
    let _ = stop.send(());
    server.await.unwrap().unwrap();
    // A topology as a heavy run leaves it: 200 edges behind 13 relays (the
    // others never answer, so they turn suspect), on top of the full window.
    seed_topology(data.path());
    // Cold, on the same state: the first events load nothing whole.
    let (addr, stop, server) = node(suffix, data.path()).await.unwrap();
    assert_eq!(
        publish(addr, "cold", "after restart").await.unwrap(),
        (2, total + 2)
    );
    let page = http(addr, "GET", "/history?name=alice&after=1.0", "").await;
    assert!(
        page.starts_with("HTTP/1.1 200"),
        "{}",
        &page[..page.len().min(300)]
    );
    assert_eq!(
        publish(addr, "cold-2", "still").await.unwrap(),
        (2, total + 3)
    );
    let _ = stop.send(());
    server.await.unwrap().unwrap();
    fuel::assert_ceiling(500_000_000);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room_full_window_at_default_budget() {
    heavy("").await;
}
// Failed in CI on CPU-budget traps (a slow shared runner's CPU past the real
// 50 ms budget), each passing on a re-run, the last on a push to main (#689):
// run by the nightly and manual CI runs and `scripts/check.sh --full` only.
// The pusher's alarm, measured as the budget charges it (#357), over ten runs
// on a desktop (debug test build): a round takes 1.5 ms at the median;
// the heaviest, the first after the cold restart onto the seeded topology,
// 19.7 to 22.3 ms, 20.1 ms at the median of the runs. That is 2.5x under the
// budget here, so a runner about 2.5x slower is what traps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "speed-sensitive: the StarlingMonkey pusher's heaviest alarm takes about 20 ms of the 50 ms CPU budget on a fast machine (#357); scripts/check.sh --full and the scheduled languages job run it"]
async fn typescript_big_room_full_window_at_default_budget_starlingmonkey() {
    heavy("-starlingmonkey").await;
}

/// A round's reads are charged per row, not per body byte: 2,000 messages
/// with one-character texts and 256 children that never move, each at its
/// own position (so every round meets 256 distinct slices), at the default
/// budget. A trapped room event shows as a new epoch.
async fn distinct_positions(suffix: &str) {
    positions(suffix, "s", 256).await;
}

/// [`distinct_positions`] with `count` edges named for the stub edge's
/// `tag`: `s` children each at its own position, `l` children all 300
/// behind the head (one slice, fanned out to every child each round).
async fn positions(suffix: &str, tag: &str, count: u64) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_test_writer()
        .try_init();
    let stub = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("tests/guests/ts-fetch/stub_edge{suffix}.wasm"));
    let data = tempfile::tempdir().unwrap();
    let Some((addr, stop, server)) = node_with(suffix, data.path(), Some(stub.clone()), None).await
    else {
        return;
    };
    for batch in 0..2000 / 8 {
        let mut tasks = Vec::new();
        for i in 0..8 {
            tasks.push(tokio::spawn(async move {
                publish(addr, &format!("{:036}", batch * 8 + i), "x").await
            }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap().unwrap().0, 1);
        }
    }
    let _ = stop.send(());
    server.await.unwrap().unwrap();
    seed_edges(data.path(), count, tag);
    let (addr, stop, server) = node_with(suffix, data.path(), Some(stub), None)
        .await
        .unwrap();
    assert_eq!(publish(addr, "cold", "x").await.unwrap(), (2, 2001));
    // About a hundred rounds over 256 lagging children.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let stats = http(addr, "GET", "/stats?name=alice", "").await;
    assert!(stats.contains(&format!("\"edges\":{count}")), "{stats}");
    assert_eq!(publish(addr, "after", "x").await.unwrap(), (2, 2002));
    let _ = stop.send(());
    server.await.unwrap().unwrap();
    fuel::assert_ceiling(500_000_000);
    // A round's work is bounded in counts, not by the state (ADR 0040,
    // section 13): about half the budget on QuickJS, whatever the children
    // lag. On StarlingMonkey the rounds stay near 160 M too, but the first
    // alarm after the restart takes about 430 M (453 M before the bound),
    // most of it not the round's counted work.
    if suffix.is_empty() {
        fuel::assert_class_ceiling("pusher", "alarm", 250_000_000);
    }
}
/// Bounded in fuel at half the budget, but its real 50 ms CPU budget can
/// still be exceeded on a slow shared runner (seen once in CI).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "speed-sensitive: a slow CI runner's CPU can exceed the real 50 ms budget though fuel is bounded; scripts/check.sh --full runs it"]
async fn typescript_big_room_distinct_positions_at_default_budget() {
    distinct_positions("").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "speed-sensitive: its first pusher alarm after a restart takes about 430 M of the 500 M fuel the 50 ms budget is calibrated for; scripts/check.sh --full runs it"]
async fn typescript_big_room_distinct_positions_at_default_budget_starlingmonkey() {
    distinct_positions("-starlingmonkey").await;
}
/// One slice fanned out to 127 relayed edges (about 10,000 clients) each
/// round: its rows are counted once, the requests once per edge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room_one_position_127_edges_at_default_budget() {
    positions("", "l", 127).await;
}
/// The same with 256 edges, more requests than one round's work holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_big_room_one_position_256_edges_at_default_budget() {
    positions("", "l", 256).await;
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
        let (out, fuel) = measured(addr, &format!("/history?name=alice&after={after}")).await;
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
    let data = tempfile::tempdir().unwrap();
    let Some((addr, stop, server)) =
        node_with(suffix, data.path(), None, Some(Duration::from_secs(10))).await
    else {
        return;
    };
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
            let h = page(addr, &format!("/history?name={name}&after=1.{last}")).await;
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
        let url = format!("ws://{addr}/join?name={name}&e=1&n={last}");
        if let Ok((mut ws, _)) = tokio_tungstenite::connect_async(url).await {
            while let Some(Ok(frame)) = ws.next().await {
                if let Some(close) = frame.is_close().then(|| frame.to_string()) {
                    eprintln!("{name} at {last} is sent away: {close}");
                    break;
                }
                let Ok(text) = frame.to_text() else { continue };
                let f: serde_json::Value = serde_json::from_str(text).unwrap();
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

/// An app may keep its edges in TypeScript, for what a release's edge cannot do yet, under
/// the room, the pusher and the relays of the release. The group grows until there are
/// relays between, and shrinks to one edge again; every client gets every message.
async fn typescript_edge(suffix: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_test_writer()
        .try_init();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let front = root.join(format!("../../examples/ts-big-room/front{suffix}.wasm"));
    let edge = root.join(format!("tests/guests/ts-fetch/big_room{suffix}.wasm"));
    if ![&front, &edge].iter().all(|p| skips::is_built(p)) {
        return;
    }
    let released = guests::build_guest("../../examples/patterns/big-room", "patterns_big_room");
    // What takes long on a slow machine is not what this test is about.
    let budget = Duration::from_secs(10);
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 128,
        cpu_budget: budget,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let front = guests::compile(&rt, &std::fs::read(front).unwrap());
    let front = HttpComponent::new(rt.clone(), &front).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut cfg = ActorConfig::new(data.path());
    // One epoch throughout: an event that traps opens another.
    cfg.mailbox.idle_timeout = Duration::from_secs(300);
    let settings = wasmkeep_server::env::parse("CAPACITY=2\nHYSTERESIS_MS=500").unwrap();
    let mut classes = vec![directory(&rt)];
    let edge = std::fs::read(edge).unwrap();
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
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typescript_edge_serves_the_released_room() {
    typescript_edge("").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typescript_edge_serves_the_released_room_starlingmonkey() {
    typescript_edge("-starlingmonkey").await;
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
