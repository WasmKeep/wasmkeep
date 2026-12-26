//! ADR 0047: the SDK node/client with real guests, alarms and persisted SQLite.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};
#[path = "support/fuel.rs"]
mod fuel;
#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;
struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    join: tokio::task::JoinHandle<()>,
}
impl Server {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.join.await.unwrap();
    }
}
async fn start(data: &std::path::Path, guest: &[u8]) -> Server {
    start_with_cap(data, guest, 16 * 1024 * 1024).await
}
async fn start_with_cap(data: &std::path::Path, guest: &[u8], cap: usize) -> Server {
    start_classes(data, [guest; 4], cap).await
}
/// The classes `leaf`, `sum`, `directory` and `driver`, each from its guest.
async fn start_classes(data: &std::path::Path, guests: [&[u8]; 4], cap: usize) -> Server {
    start_on(data, guests, cap, RuntimeConfig::default().cpu_budget).await
}
/// [`start_classes`], each event's CPU budget `cpu_budget`.
async fn start_on(
    data: &std::path::Path,
    guests: [&[u8]; 4],
    cap: usize,
    cpu_budget: Duration,
) -> Server {
    start_configured(data, guests, cap, cpu_budget, "").await
}
/// [`start_on`], with this configuration of the leaf and sum classes.
async fn start_configured(
    data: &std::path::Path,
    guests: [&[u8]; 4],
    cap: usize,
    cpu_budget: Duration,
    vars: &str,
) -> Server {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 128,
        cpu_budget,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let classes = ["leaf", "sum", "directory", "driver"]
        .into_iter()
        .zip(guests)
        .map(|(name, guest)| {
            (
                name.into(),
                guests::compile(&runtime, guest),
                guest.to_vec(),
            )
        })
        .collect();
    let mut config = ActorConfig::new(data);
    config.storage.max_result_bytes = cap;
    config.batched.extend(["leaf".into(), "sum".into()]);
    for class in ["leaf", "sum"] {
        let vars = wasmkeep_server::env::parse(vars).unwrap();
        config.config.insert(class.into(), vars);
    }
    // Leaf controls are exposed only in this guest. Sum/directory remain internal.
    config
        .access
        .set("sum", wasmkeep_server::access::Access::Internal);
    config
        .access
        .set("directory", wasmkeep_server::access::Access::Internal);
    let service = ActorService::new(runtime, config, classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let join = tokio::spawn(async move {
        wasmkeep_server::serve(listener, service, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    Server { addr, stop, join }
}
async fn request(addr: SocketAddr, path: &str) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(10),async {
        let mut stream=TcpStream::connect(addr).await.unwrap();
        stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: t\r\nx-wasmkeep-caller: default/leaf/replay.0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        let mut raw=String::new();stream.read_to_string(&mut raw).await.unwrap();let (head,body)=raw.split_once("\r\n\r\n").unwrap();
        let status=head.split_whitespace().nth(1).unwrap().parse().unwrap();let mut body=body.to_owned();
        if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
            let mut input=body.as_str();let mut output=String::new();while let Some((size,rest))=input.split_once("\r\n") {let n=usize::from_str_radix(size,16).unwrap();if n==0 {break;}output.push_str(&rest[..n]);input=&rest[n+2..];}body=output;
        }(status,body)
    }).await.expect("HTTP timed out")
}
async fn queue(addr: SocketAddr, driver: &str, cmd: &str) {
    assert_eq!(
        request(addr, &format!("/actor/driver/{driver}/test/cmd/{cmd}")).await,
        (200, "queued".into())
    );
}
async fn result(addr: SocketAddr, driver: &str) -> String {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let (status, body) =
                request(addr, &format!("/actor/driver/{driver}/test/result")).await;
            assert_eq!(status, 200);
            if body != "pending" {
                assert!(!body.starts_with("error:"), "{body}");
                return body;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("driver alarm did not finish")
}
async fn command(addr: SocketAddr, cmd: &str) -> String {
    queue(addr, "control", cmd).await;
    result(addr, "control").await
}
/// Polls `cmd` until it answers `expected`. It fails once the answer has
/// stayed the same for 30 s, not on a fixed deadline: the 1,000 adds spread
/// over 70 leaves reach the root one 200 ms flush at a time, and on a
/// loaded runner the total was still climbing, by a few each second, when
/// a fixed 30 s ran out. A total stuck short of `expected` still fails.
async fn until(addr: SocketAddr, cmd: &str, expected: &str) {
    let mut last = String::new();
    let mut changed = tokio::time::Instant::now();
    loop {
        let got = command(addr, cmd).await;
        if got == expected {
            return;
        }
        if got != last {
            last = got;
            changed = tokio::time::Instant::now();
        }
        if changed.elapsed() >= Duration::from_secs(30) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    // What it read last, and the tree's counters (reached, batches applied,
    // repeats skipped, gaps, children).
    let tree = cmd.split('/').nth(1).unwrap_or_default();
    let stats = tokio::time::timeout(
        Duration::from_secs(30),
        command(addr, &format!("stats/{tree}")),
    )
    .await;
    panic!("{cmd} never reached {expected}: stuck at {last:?} for 30 s, stats {stats:?}");
}
async fn shape(addr: SocketAddr, n: u64) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let s = command(addr, "stats/tree").await;
            if s.split(',').next().unwrap().parse::<u64>().unwrap() == n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("shape did not complete");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregation_tree_real_node_and_persisted_outbox_restart() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    let addr = server.addr;
    // Outside forged headers never confer access, even on an open leaf class.
    assert_eq!(
        request(addr, "/actor/leaf/tree.0/wasmkeep-aggregate/v1/apply")
            .await
            .0,
        403
    );
    assert_eq!(command(addr, "stranger").await, "ok");
    assert_eq!(command(addr, "setup/tree/3").await, "ok");
    shape(addr, 3).await;
    assert_eq!(command(addr, "add/tree/1000/3").await, "ok");
    until(addr, "read/tree", "1000,1000,0,0").await;
    assert_eq!(command(addr, "list/tree").await, "1,true,1,false");
    assert_eq!(command(addr, "durable/tree").await, "ok");
    until(addr, "read/tree", "1000,1000,1,250").await;
    assert_eq!(command(addr, "routes/tree").await, "ok");
    until(addr, "read/tree", "1003,1003,1,250").await;
    // Two independent alarm drivers: adds continue while root alarms split.
    queue(addr, "adds", "add/tree/1000/70").await;
    assert_eq!(command(addr, "setup/tree/70").await, "ok");
    assert_eq!(result(addr, "adds").await, "ok");
    shape(addr, 70).await;
    until(addr, "read/tree", "2003,2003,1,250").await;
    let stats = command(addr, "stats/tree").await;
    let fields: Vec<_> = stats.split(',').collect();
    assert_eq!(fields[3], "0");
    assert_eq!(fields[4], "65"); // 64 direct leaves + middle 1
    queue(addr, "control", "setup/tree/3").await;
    // Refusals are deliberately returned in the test driver's result.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = request(addr, "/actor/driver/control/test/result").await.1;
            if r != "pending" {
                assert!(r.contains("conflict"), "{r}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        request(addr, "/actor/leaf/replay.0/test/cmd/replay")
            .await
            .0,
        200
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = request(addr, "/actor/leaf/replay.0/test/result").await.1;
            if r == "200,200" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    until(addr, "read/replay", "1,7,0,0").await;
    let stats = command(addr, "stats/replay").await;
    assert_eq!(stats.split(',').nth(1), Some("1"));
    assert_eq!(stats.split(',').nth(2), Some("1"));
    assert_eq!(command(addr, "restart").await, "ok");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if request(addr, "/actor/leaf/restart.0/test/sealed").await.1 == "yes,1" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(command(addr, "read/restart").await, "0,0,0,0");
    server.stop().await;
    let server = start(data.path(), &guest).await;
    let addr = server.addr;
    assert_eq!(
        request(addr, "/actor/leaf/restart.0/test/sealed").await.1,
        "yes,1"
    );
    assert_eq!(
        request(addr, "/actor/leaf/restart.0/test/resume").await.1,
        "ok"
    );
    until(addr, "read/restart", "1,7,0,0").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if request(addr, "/actor/leaf/restart.0/test/sealed").await.1 == "yes,0" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("durable acknowledgement did not clear the restored outbox");
    until(addr, "read/tree", "2003,2003,1,250").await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn root_survives_totals_beyond_query_cap() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_with_cap(data.path(), &guest, 16 * 1024).await;
    assert_eq!(command(server.addr, "cap-seed/cap").await, "ok");
    assert_eq!(command(server.addr, "cap-check/cap").await, "ok");
    // Applies and child confirmation must still work after the cap is exceeded.
    assert_eq!(command(server.addr, "add/cap/1/1").await, "ok");
    until(server.addr, "read/cap", "1,1,0,0").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if command(server.addr, "cap-confirmed/cap").await == "yes" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("root did not confirm its child beyond the query cap");
    assert_eq!(command(server.addr, "cap-check/cap").await, "ok");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_seal_restart_preserves_bytes_sequence_and_replay() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    let syncs = wasmkeep_storage::faults::local_syncs();
    assert_eq!(command(server.addr, "sdkseal").await, "ok");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if request(server.addr, "/actor/leaf/sdkseal.0/test/snapshot")
                .await
                .1
                == "yes,1,2,0,true"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("SDK seal was not interrupted after durability and before sending");
    // Neither the add nor the interruption hook asks for durability. The
    // actual SDK seal must have synced exactly once before it was interrupted.
    assert_eq!(wasmkeep_storage::faults::local_syncs(), syncs + 1);
    assert_eq!(command(server.addr, "read/sdkseal").await, "0,0,0,0");
    server.stop().await;
    let server = start(data.path(), &guest).await;
    assert_eq!(
        request(server.addr, "/actor/leaf/sdkseal.0/test/snapshot")
            .await
            .1,
        "yes,1,2,0,true"
    );
    assert_eq!(
        request(server.addr, "/actor/leaf/sdkseal.0/test/resume")
            .await
            .1,
        "ok"
    );
    until(server.addr, "read/sdkseal", "1,7,0,0").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if request(server.addr, "/actor/leaf/sdkseal.0/test/snapshot")
                .await
                .1
                == "yes,0,2,0,false"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("confirmed outbox was not deleted");
    let stats = command(server.addr, "stats/sdkseal").await;
    let fields: Vec<_> = stats.split(',').collect();
    assert_eq!(fields[1], "1");
    assert!(
        fields[2].parse::<u64>().unwrap() >= 1,
        "retry must be suppressed: {stats}"
    );
    assert_eq!(command(server.addr, "read/sdkseal").await, "1,7,0,0");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturation_survives_sql_reload_and_replay() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let mut server = start(data.path(), &guest).await;
    for phase in 1..=4 {
        assert_eq!(
            command(server.addr, &format!("saturation/{phase}")).await,
            "ok"
        );
        assert_eq!(
            command(
                server.addr,
                &format!("saturation-check/{phase}/{}", phase - 1)
            )
            .await,
            "ok"
        );
        server.stop().await;
        server = start(data.path(), &guest).await;
        assert_eq!(
            command(
                server.addr,
                &format!("saturation-check/{phase}/{}", phase - 1)
            )
            .await,
            "ok"
        );
        assert_eq!(
            command(server.addr, &format!("saturation/{phase}")).await,
            "ok"
        );
        assert_eq!(
            command(server.addr, &format!("saturation-check/{phase}/{phase}")).await,
            "ok"
        );
    }
    server.stop().await;
}

/// The pattern wire across releases (ADR 0047, the v1 wire): a tree whose
/// classes are built from the published 0.15.0 SDK serves a caller built
/// from this one, and the other way round; and a tree of both, its leaves
/// of one release applying to a root of the other. The same app source on
/// every side; each reads and writes `wasmkeep-aggregate/v1/` as its release
/// does (a 0.15 decoder refuses any byte after the fields it knows).
/// One test per mix, so nextest runs them side by side: the five in one
/// test took 80 to 95 s on a CI runner and passed its 120 s limit under load.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_of_0150_nodes_serves_a_new_caller() {
    across_releases("0.15.0 nodes, new caller", [Old, Old, Old, New]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_of_new_nodes_serves_a_0150_caller() {
    across_releases("new nodes, 0.15.0 caller", [New, New, New, Old]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaves_of_0150_apply_to_a_new_root() {
    across_releases("0.15.0 leaves, new root", [Old, New, New, New]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_leaves_apply_to_a_0150_root() {
    across_releases("new leaves, 0.15.0 root", [New, Old, Old, Old]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_leaves_and_caller_use_a_0150_root() {
    across_releases("new leaves and caller, 0.15.0 root", [New, Old, Old, New]).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Release {
    Old,
    New,
}
use Release::{New, Old};

/// `releases`: of the leaf, sum, directory and driver classes.
async fn across_releases(which: &str, releases: [Release; 4]) {
    let new = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let old = guests::build_guest(
        "../wasmkeep-sdk/tests/aggregate-guest-v0150",
        "aggregate_guest_v0150",
    );
    let classes = releases.map(|r| match r {
        Old => old.as_slice(),
        New => new.as_slice(),
    });
    {
        let data = tempfile::tempdir().unwrap();
        let server = start_classes(data.path(), classes, 16 * 1024 * 1024).await;
        let addr = server.addr;
        assert_eq!(command(addr, "setup/tree/3").await, "ok", "{which}");
        shape(addr, 3).await;
        assert_eq!(command(addr, "add/tree/1000/3").await, "ok", "{which}");
        until(addr, "read/tree", "1000,1000,0,0").await;
        assert_eq!(
            command(addr, "list/tree").await,
            "1,true,1,false",
            "{which}"
        );
        assert_eq!(command(addr, "durable/tree").await, "ok", "{which}");
        until(addr, "read/tree", "1000,1000,1,250").await;
        assert_eq!(command(addr, "routes/tree").await, "ok", "{which}");
        until(addr, "read/tree", "1003,1003,1,250").await;
        if releases[3] == New {
            // More series than one batch holds: a new leaf's later calls
            // carry the batches before the new one, which the root skips.
            assert_eq!(command(addr, "spread/tree/600/8").await, "ok", "{which}");
            until(addr, "spread-check/tree/600", "600,600").await;
        }
        let stats = command(addr, "stats/tree").await;
        assert_eq!(stats.split(',').nth(3), Some("0"), "{which}: no gaps");
        server.stop().await;
    }
}

// ------------------------------------------------- QuickJS nodes, real budget
//
// #728: the TypeScript nodes (tests/guests/ts-fetch/src/tree.ts, QuickJS) under the
// default 50 ms CPU budget. The budget is guest CPU time, which depends on
// the machine's speed, so each test also bounds the fuel of every event of
// a class: fuel is counted, not timed. The ceilings are histogram bounds
// (support/fuel.rs). Needs that guest built (`npm run build` in
// tests/guests/ts-fetch); skipped otherwise, or failed with
// `WASMKEEP_REQUIRE_LANGS=1` (CI).

/// The TypeScript node, deprecated, or `None` to skip.
fn typescript_node() -> Option<Vec<u8>> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/guests/ts-fetch/tree.wasm"
    );
    skips::built(path.as_ref())
}
/// The node that a release has.
fn released_node() -> Vec<u8> {
    guests::build_guest("../../examples/patterns/tree", "patterns_tree")
}
/// The directory component that a release has.
fn directory() -> Vec<u8> {
    guests::build_guest(
        "../../examples/sharded-kv/directory",
        "sharded_kv_directory",
    )
}
/// The leaf and the sum in TypeScript, and the directory of a release.
fn typescript_nodes() -> Option<[Vec<u8>; 3]> {
    assert_eq!(
        RuntimeConfig::default().cpu_budget,
        Duration::from_millis(50),
        "these tests hold the default budget"
    );
    let node = typescript_node()?;
    Some([node.clone(), node, directory()])
}
/// `class`'s `kind` events so far: (count, fuel, seconds).
fn spent(class: &str, kind: &str) -> (u64, u64, f64) {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let labels = format!("class=\"{class}\",kind=\"{kind}\"");
    let sum = |name: &str| -> f64 {
        page.lines()
            .filter(|l| l.starts_with(&format!("{name}{{")) && l.contains(&labels))
            .map(|l| l.rsplit_once(' ').unwrap().1.parse::<f64>().unwrap())
            .sum()
    };
    (
        sum("wasmkeep_event_fuel_count") as u64,
        sum("wasmkeep_event_fuel_sum") as u64,
        sum("wasmkeep_event_duration_seconds_sum"),
    )
}
/// Prints how `class`'s `kind` events spread over the fuel buckets.
fn print_fuel(class: &str, kind: &str) {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let labels = format!("class=\"{class}\",kind=\"{kind}\"");
    let spread: Vec<String> = page
        .lines()
        .filter(|l| l.starts_with("wasmkeep_event_fuel_bucket{") && l.contains(&labels))
        .filter_map(|l| {
            let le = l.split("le=\"").nth(1)?.split('"').next()?;
            Some(format!("<={le}:{}", l.rsplit_once(' ')?.1))
        })
        .collect();
    let (n, fuel, seconds) = spent(class, kind);
    eprintln!(
        "fuel of {class} {kind}: {n} events, {fuel} fuel, {:.1} ms in all; {}",
        seconds * 1000.0,
        spread.join(" ")
    );
}
/// The worst case a root applies in one event from a 0.16.1 sender: one
/// batch of the most series a node seals (128), every series new and of
/// about 110 bytes.
const SEAL_CAP: u64 = 128;
/// The fuel ceiling of one event of a TypeScript node, a histogram bound.
const NODE_FUEL: u64 = 100_000_000;

/// The cost of one apply at the TypeScript root by the number of new
/// series in its batch (#728 measured 18 ms at 39 series, 31 ms at 70,
/// 45 ms at 143). Prints; asserts nothing but the answers. Run by hand.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run by hand with --run-ignored"]
async fn typescript_root_apply_by_batch_size() {
    let Some([_, sum, directory]) = typescript_nodes() else {
        return;
    };
    // Another release's root, to measure it (a path to its sum.wasm).
    let sum =
        std::env::var_os("WASMKEEP_AGGREGATE_SUM_WASM").map_or(sum, |p| std::fs::read(p).unwrap());
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [&rust, &sum, &directory, &rust], 16 << 20).await;
    let mut seq = 0;
    // (series a batch, batches held before the new one): the last are
    // what a 0.16.1 sender's later calls of one alarm carry.
    let sizes = [1, 16, 32, 39, 64, 70, 100, 143].map(|n| (n, 0));
    for (n, held) in sizes.into_iter().chain([(128, 0), (128, 1), (128, 3)]) {
        let mut runs = Vec::new();
        for _ in 0..3 {
            seq += 1;
            let before = spent("sum", "fetch");
            let cmd = format!("calib/{n}/{seq}/{held}");
            assert_eq!(command(server.addr, &cmd).await, "200");
            let after = spent("sum", "fetch");
            assert_eq!(after.0 - before.0, 1, "one apply");
            runs.push((after.1 - before.1, (after.2 - before.2) * 1000.0));
        }
        let fuel = runs.iter().map(|r| r.0).min().unwrap();
        let ms = runs.iter().map(|r| r.1).fold(f64::MAX, f64::min);
        eprintln!(
            "root apply of {n:3} new series after {held} held: {fuel:>11} fuel, {ms:6.2} ms (least of 3)"
        );
    }
    server.stop().await;
}

/// The worst apply a 0.16.1 sender makes of a TypeScript root (128 new long
/// series) stays within `NODE_FUEL`, ten times over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_root_applies_a_capped_batch_within_budget() {
    let Some([_, sum, directory]) = typescript_nodes() else {
        return;
    };
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [&rust, &sum, &directory, &rust], 16 << 20).await;
    for seq in 1..=10 {
        assert_eq!(
            command(server.addr, &format!("calib/{SEAL_CAP}/{seq}")).await,
            "200"
        );
    }
    server.stop().await;
    assert_eq!(
        wasmkeep_runtime::cpu_budget_exceeded_total(),
        0,
        "CPU budget trap"
    );
    fuel::assert_class_ceiling("sum", "fetch", NODE_FUEL);
}

/// #728's latch: a TypeScript leaf holds 1,000 series while its root
/// cannot be reached, then the root comes back. Every series reaches the
/// root, no event traps on the 50 ms budget, and no event of the leaf or
/// the root goes above `NODE_FUEL`. In 0.16.0 the leaf sealed up to 1,024
/// series into one batch, the root's apply of it trapped, and the whole
/// outbox was sent again, for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_tree_drains_a_backlog_at_default_budget() {
    let Some([leaf, sum, directory]) = typescript_nodes() else {
        return;
    };
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    // The TypeScript directory class, deprecated, makes the map.
    let old = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/guests/ts-fetch/directory.wasm"
    );
    let old_directory = std::fs::read(old).unwrap();
    // The root held: the sum class runs the directory's code, which refuses
    // every apply. The leaf keeps what it is given, sealed or pending.
    let held: [&[u8]; 4] = [&leaf, &old_directory, &old_directory, &rust];
    let server = start_classes(data.path(), held, 16 << 20).await;
    assert_eq!(command(server.addr, "spread/tree/1000/8").await, "ok");
    // A few of the leaf's flushes (every 2 s) fail meanwhile.
    tokio::time::sleep(Duration::from_secs(5)).await;
    server.stop().await;
    for (class, kind) in [("sum", "fetch"), ("leaf", "fetch"), ("leaf", "alarm")] {
        print_fuel(class, kind);
    }
    // The directory is a release's from here on, over the map that the TypeScript
    // class made: the tree goes on.
    let server = start_classes(data.path(), [&leaf, &sum, &directory, &rust], 16 << 20).await;
    until(server.addr, "spread-check/tree/1000", "1000,1000").await;
    server.stop().await;
    for (class, kind) in [
        ("sum", "fetch"),
        ("sum", "alarm"),
        ("leaf", "fetch"),
        ("leaf", "alarm"),
    ] {
        print_fuel(class, kind);
    }
    assert_eq!(
        wasmkeep_runtime::cpu_budget_exceeded_total(),
        0,
        "CPU budget trap"
    );
    fuel::assert_class_ceiling("sum", "fetch", NODE_FUEL);
    fuel::assert_class_ceiling("leaf", "fetch", NODE_FUEL);
    fuel::assert_class_ceiling("leaf", "alarm", NODE_FUEL);
}

/// A TypeScript leaf with 1,500 series pending (its root unreachable):
/// each add stays within `NODE_FUEL`, because it reads and writes only its
/// own series. In 0.16.0 an add loaded and copied all of pending and the
/// outbox (about 96 M fuel at 1,000 pending), and the leaf wedged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_leaf_adds_stay_small_with_1500_pending() {
    let Some([leaf, _, directory]) = typescript_nodes() else {
        return;
    };
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let held: [&[u8]; 4] = [&leaf, &directory, &directory, &rust];
    let server = start_classes(data.path(), held, 16 << 20).await;
    assert_eq!(command(server.addr, "spread/tree/1500/4").await, "ok");
    // And the leaf's own flushes, against the refusing root.
    tokio::time::sleep(Duration::from_secs(5)).await;
    server.stop().await;
    for (class, kind) in [("leaf", "fetch"), ("leaf", "alarm")] {
        print_fuel(class, kind);
    }
    assert_eq!(
        wasmkeep_runtime::cpu_budget_exceeded_total(),
        0,
        "CPU budget trap"
    );
    fuel::assert_class_ceiling("leaf", "fetch", NODE_FUEL);
    fuel::assert_class_ceiling("leaf", "alarm", NODE_FUEL);
}

/// ADR 0047, section 9's shape on QuickJS nodes: 3,000 adds, each `total`
/// and one of 1,000 pages, which sort before `total`. `total` reaches the
/// root soon after the last add: with a seal that took the first names
/// in byte order, it came after every page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_tree_ships_total_beside_many_pages() {
    let Some([leaf, sum, directory]) = typescript_nodes() else {
        return;
    };
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [&leaf, &sum, &directory, &rust], 16 << 20).await;
    assert_eq!(command(server.addr, "pages/tree/3000/1000").await, "ok");
    let stop = tokio::time::Instant::now();
    loop {
        let got = command(server.addr, "read/tree").await;
        if got == "3000,3000,0,0" {
            break;
        }
        assert!(
            stop.elapsed() < Duration::from_secs(12),
            "total at the root is {got} 12 s after the last add"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("total complete {:?} after the last add", stop.elapsed());
    server.stop().await;
    for (class, kind) in [("sum", "fetch"), ("leaf", "fetch"), ("leaf", "alarm")] {
        print_fuel(class, kind);
    }
    assert_eq!(
        wasmkeep_runtime::cpu_budget_exceeded_total(),
        0,
        "CPU budget trap"
    );
    fuel::assert_class_ceiling("sum", "fetch", NODE_FUEL);
    fuel::assert_class_ceiling("leaf", "fetch", NODE_FUEL);
    fuel::assert_class_ceiling("leaf", "alarm", NODE_FUEL);
}

// ------------------------------------------------ a QuickJS root's read (#734)

/// The sum class in TypeScript, or another `sum.wasm` named by
/// `WASMKEEP_AGGREGATE_SUM_WASM` (another release's, to measure it).
fn typescript_sum() -> Option<Vec<u8>> {
    let sum = typescript_node()?;
    Some(std::env::var_os("WASMKEEP_AGGREGATE_SUM_WASM").map_or(sum, |p| std::fs::read(p).unwrap()))
}
/// The fuel ceiling of the read below: the SDK before #734 spent about
/// 454 M on it (45 ms on a fast workstation, a CPU-budget trap under
/// load), this one about 127 M.
const READ_FUEL: u64 = 200_000_000;

/// #734: a TypeScript root answers one `read` of 1,000 names of about 110
/// bytes, 512 of them held, within the default 50 ms CPU budget and
/// [`READ_FUEL`].
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_root_reads_a_thousand_long_names_within_budget() {
    let Some(sum) = typescript_sum() else {
        return;
    };
    assert_eq!(
        RuntimeConfig::default().cpu_budget,
        Duration::from_millis(50),
        "this test holds the default budget"
    );
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [&rust, &sum, &rust, &rust], 16 << 20).await;
    // 512 series held at the root: 16 applies of 32 new series.
    for seq in 1..=16 {
        assert_eq!(command(server.addr, &format!("seed/{seq}/32")).await, "200");
    }
    let mut runs = Vec::new();
    for _ in 0..3 {
        let before = spent("sum", "fetch");
        assert_eq!(command(server.addr, "readmany/1000").await, "512,512");
        let after = spent("sum", "fetch");
        assert_eq!(after.0 - before.0, 1, "one read");
        runs.push((after.1 - before.1, (after.2 - before.2) * 1000.0));
    }
    eprintln!("root read of 1,000 long names, 512 held (fuel, ms): {runs:?}");
    assert_eq!(
        wasmkeep_runtime::cpu_budget_exceeded_total(),
        0,
        "CPU budget trap"
    );
    for (fuel, _) in runs {
        assert!(
            fuel <= READ_FUEL,
            "a read cost {fuel} fuel, over {READ_FUEL}"
        );
    }
    server.stop().await;
}

/// The cost of one `read` at the TypeScript root by the number of long
/// names asked (#734), up to 512 of them held, under a budget it cannot
/// reach. Prints; asserts nothing but the answers. Run by hand.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run by hand with --run-ignored"]
async fn typescript_root_read_by_names() {
    let Some(sum) = typescript_sum() else {
        return;
    };
    let rust = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_on(
        data.path(),
        [&rust, &sum, &rust, &rust],
        16 << 20,
        Duration::from_secs(10),
    )
    .await;
    for seq in 1..=16 {
        assert_eq!(command(server.addr, &format!("seed/{seq}/32")).await, "200");
    }
    for n in [1, 100, 250, 512, 1000] {
        let mut runs = Vec::new();
        for _ in 0..3 {
            let before = spent("sum", "fetch");
            let held = n.min(512);
            assert_eq!(
                command(server.addr, &format!("readmany/{n}")).await,
                format!("{held},{held}")
            );
            let after = spent("sum", "fetch");
            assert_eq!(after.0 - before.0, 1, "one read");
            runs.push((after.1 - before.1, (after.2 - before.2) * 1000.0));
        }
        let fuel = runs.iter().map(|r| r.0).min().unwrap();
        let ms = runs.iter().map(|r| r.1).fold(f64::MAX, f64::min);
        eprintln!("root read of {n:4} long names: {fuel:>11} fuel, {ms:6.2} ms (least of 3)");
    }
    server.stop().await;
}

// ------------------------------------------- the node that a release has
//
// `tree.wasm` (examples/patterns/tree) takes the place of the TypeScript classes, on
// the databases that they wrote: the same tables, batches and numbers.

fn db(data: &std::path::Path, actor: &str) -> std::path::PathBuf {
    data.join(format!("state/default/default/actors/{actor}.db"))
}
/// How many batches a stopped node has sealed and not had confirmed, and how many
/// series wait to be sealed.
fn unsent(data: &std::path::Path, leaf: &str) -> (i64, i64) {
    let open = rusqlite::Connection::open(db(data, leaf)).unwrap();
    let count = |table: &str| {
        let sql = format!("SELECT count(*) FROM wasmkeep_aggregate_{table}");
        open.query_row(&sql, [], |r| r.get(0)).unwrap()
    };
    (count("outbox"), count("pending"))
}
/// The root's gaps: batches that it saw were missing.
async fn gaps(addr: SocketAddr) -> String {
    let stats = command(addr, "stats/tree").await;
    stats.split(',').nth(3).unwrap().to_owned()
}

/// A TypeScript leaf stopped in the middle of a flush, its root unreachable: sealed
/// batches that nobody confirmed, and series not sealed yet. The release's node in its
/// place sends both, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_leaf_stopped_in_a_flush_is_ended_by_the_released_node() {
    let Some([leaf, sum, directory]) = typescript_nodes() else {
        return;
    };
    let node = released_node();
    let driver = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    // The root counts something first, so that its tables are TypeScript's too.
    let server = start_classes(data.path(), [&leaf, &sum, &directory, &driver], 16 << 20).await;
    assert_eq!(command(server.addr, "setup/tree/3").await, "ok");
    shape(server.addr, 3).await;
    assert_eq!(command(server.addr, "add/tree/100/3").await, "ok");
    until(server.addr, "read/tree", "100,100,0,0").await;
    server.stop().await;
    // The root held: the sum class runs the directory's code, which refuses.
    let held: [&[u8]; 4] = [&leaf, &directory, &directory, &driver];
    let server = start_classes(data.path(), held, 16 << 20).await;
    assert_eq!(command(server.addr, "spread/tree/1000/8").await, "ok");
    tokio::time::sleep(Duration::from_secs(5)).await;
    server.stop().await;
    let (sealed, pending) = unsent(data.path(), "leaf/tree.0");
    assert!(
        sealed > 0 && pending > 0,
        "{sealed} sealed, {pending} pending"
    );

    let server = start_classes(data.path(), [&node, &node, &directory, &driver], 16 << 20).await;
    until(server.addr, "spread-check/tree/1000", "1000,1000").await;
    until(server.addr, "read/tree", "100,100,0,0").await;
    assert_eq!(gaps(server.addr).await, "0");
    // And the tree goes on, and grows.
    assert_eq!(command(server.addr, "setup/tree/8").await, "ok");
    shape(server.addr, 8).await;
    assert_eq!(command(server.addr, "add/tree/100/8").await, "ok");
    until(server.addr, "read/tree", "200,200,0,0").await;
    server.stop().await;

    // The way back: TypeScript's class reads what the released node wrote.
    let server = start_classes(data.path(), [&leaf, &sum, &directory, &driver], 16 << 20).await;
    assert_eq!(command(server.addr, "add/tree/100/8").await, "ok");
    until(server.addr, "read/tree", "300,300,0,0").await;
    until(server.addr, "spread-check/tree/1000", "1000,1000").await;
    assert_eq!(gaps(server.addr).await, "0");
    server.stop().await;
}

/// The other cut of a flush: the root has the batches, and the leaf does not know. The
/// leaf's released node sends them again, byte for byte under the same numbers, and
/// the root's knows them for repeats from the rows that TypeScript wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_root_skips_what_the_released_node_sends_again() {
    let Some([leaf, sum, directory]) = typescript_nodes() else {
        return;
    };
    let node = released_node();
    let driver = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let held: [&[u8]; 4] = [&leaf, &directory, &directory, &driver];
    let server = start_classes(data.path(), held, 16 << 20).await;
    // Two batches, so that nothing is left to seal under a new number.
    assert_eq!(command(server.addr, "spread/tree/250/8").await, "ok");
    tokio::time::sleep(Duration::from_secs(7)).await;
    server.stop().await;
    let (sealed, pending) = unsent(data.path(), "leaf/tree.0");
    assert!(
        sealed >= 2 && pending == 0,
        "{sealed} sealed, {pending} pending"
    );
    let file = db(data.path(), "leaf/tree.0");
    let before = std::fs::read(&file).unwrap();

    let server = start_classes(data.path(), [&leaf, &sum, &directory, &driver], 16 << 20).await;
    until(server.addr, "spread-check/tree/250", "250,250").await;
    server.stop().await;
    // The answers to the leaf's calls are lost.
    std::fs::write(&file, before).unwrap();
    for end in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{end}", file.display()));
    }

    let server = start_classes(data.path(), [&node, &node, &directory, &driver], 16 << 20).await;
    assert_eq!(command(server.addr, "add/tree/10/1").await, "ok");
    until(server.addr, "read/tree", "10,10,0,0").await;
    assert_eq!(
        command(server.addr, "spread-check/tree/250").await,
        "250,250"
    );
    let stats = command(server.addr, "stats/tree").await;
    let field = |n: usize| stats.split(',').nth(n).unwrap().parse::<u64>().unwrap();
    assert!(field(2) >= 2, "sent again and skipped: {stats}");
    assert_eq!(field(3), 0, "no gaps: {stats}");
    // A flush of the root, then one of the leaf, which hears that all is durable.
    tokio::time::sleep(Duration::from_secs(6)).await;
    server.stop().await;
    assert_eq!(unsent(data.path(), "leaf/tree.0").0, 0);
}

/// The settings are configuration. One that is wrong is named in the answer, and
/// nothing is counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_released_node_is_told_by_configuration() {
    let (node, directory) = (released_node(), directory());
    let driver = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let classes: [&[u8]; 4] = [&node, &node, &directory, &driver];
    let data = tempfile::tempdir().unwrap();
    let start = |vars: &'static str| {
        let budget = RuntimeConfig::default().cpu_budget;
        start_configured(data.path(), classes, 16 << 20, budget, vars)
    };
    for (vars, named) in [
        (
            "FLUSH_EVERY_MS=2s",
            "FLUSH_EVERY_MS must be a number from 200 to 60000",
        ),
        (
            "FLUSH_EVERY_MS=100",
            "FLUSH_EVERY_MS must be a number from 200 to 60000",
        ),
        (
            "LEAF_CLASS=hits",
            "this class is leaf, and the tree's are hits and sum",
        ),
        ("SUM_CLASS=directory", "must be three classes"),
    ] {
        let server = start(vars).await;
        let (status, body) = request(server.addr, "/actor/leaf/tree.0/").await;
        assert_eq!(status, 500, "{vars}: {body}");
        assert!(body.contains(named), "{vars}: {body}");
        server.stop().await;
    }
    // A minute between flushes: the add waits at the leaf.
    let server = start("FLUSH_EVERY_MS=60000").await;
    assert_eq!(command(server.addr, "add/tree/10/1").await, "ok");
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(command(server.addr, "read/tree").await, "0,0,0,0");
    server.stop().await;
    // Another deploy of the configuration alone: it goes up at the next add.
    let server = start("FLUSH_EVERY_MS=200").await;
    assert_eq!(command(server.addr, "add/tree/10/1").await, "ok");
    until(server.addr, "read/tree", "20,20,0,0").await;
    server.stop().await;
}

/// The third cut: the root took a batch and stopped before its own durable point, so it
/// has not told the leaf that the batch may go. And the tree was asked to grow while its
/// directory could not be reached. The released node ends both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typescript_root_stopped_before_it_confirms_is_taken_over_by_the_released_node() {
    let Some([leaf, sum, directory]) = typescript_nodes() else {
        return;
    };
    let node = released_node();
    let driver = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [&leaf, &sum, &directory, &driver], 16 << 20).await;
    assert_eq!(command(server.addr, "setup/tree/3").await, "ok");
    shape(server.addr, 3).await;
    server.stop().await;

    // The directory's class runs the leaf's code, which refuses.
    let blind: [&[u8]; 4] = [&leaf, &sum, &leaf, &driver];
    let server = start_classes(data.path(), blind, 16 << 20).await;
    assert_eq!(command(server.addr, "setup/tree/8").await, "ok");
    assert_eq!(command(server.addr, "add/tree/10/1").await, "ok");
    // Its next flush is 2 s after it took the batch.
    until(server.addr, "read/tree", "10,10,0,0").await;
    let stats = command(server.addr, "stats/tree").await;
    assert_eq!(stats.split(',').next(), Some("3"), "not grown: {stats}");
    server.stop().await;
    let root = rusqlite::Connection::open(db(data.path(), "sum/tree")).unwrap();
    let taken = "SELECT have, durable FROM wasmkeep_aggregate_children";
    let (have, durable): (i64, i64) = root
        .query_row(taken, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert!(
        have > durable,
        "stopped too late: {have} taken, {durable} confirmed"
    );
    drop(root);
    assert!(unsent(data.path(), "leaf/tree.0").0 > 0);

    let server = start_classes(data.path(), [&node, &node, &directory, &driver], 16 << 20).await;
    shape(server.addr, 8).await;
    assert_eq!(command(server.addr, "add/tree/80/8").await, "ok");
    until(server.addr, "read/tree", "90,90,0,0").await;
    assert_eq!(gaps(server.addr).await, "0");
    tokio::time::sleep(Duration::from_secs(6)).await;
    server.stop().await;
    assert_eq!(unsent(data.path(), "leaf/tree.0"), (0, 0));
}
