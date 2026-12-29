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
#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;
struct Server {
    service: ActorService,
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    join: tokio::task::JoinHandle<()>,
}
impl Server {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.join.await.unwrap();
        self.service.hold_alarms_for_tests(false);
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
    start_configured(data, guests, cap, "").await
}
/// [`start_classes`], with this configuration of the leaf and sum classes.
async fn start_configured(
    data: &std::path::Path,
    guests: [&[u8]; 4],
    cap: usize,
    vars: &str,
) -> Server {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 128,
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
    let control = service.clone();
    let join = tokio::spawn(async move {
        wasmkeep_server::serve(listener, service, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    Server {
        service: control,
        addr,
        stop,
        join,
    }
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

// ------------------------------------------- the node that a release has
//
// `tree.wasm` (examples/patterns/tree) takes the place of the TypeScript classes, on
// the databases that they wrote: the same tables, batches and numbers.

/// The leaf and the sum of the last TypeScript SDK that has them (tests/guests/ts-released,
/// `npm ci && npm run build`), and the directory of a release; `None` to skip.
fn typescript_nodes() -> Option<[Vec<u8>; 3]> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/guests/ts-released/tree-0.21.0.wasm"
    );
    let node = skips::built(path.as_ref())?;
    Some([node.clone(), node, directory()])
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

fn db(data: &std::path::Path, actor: &str) -> std::path::PathBuf {
    data.join(format!("state/default/default/actors/{actor}.db"))
}
/// Count both tables at the same SQLite snapshot, without waking the leaf.
fn unsent(data: &std::path::Path, leaf: &str) -> (i64, i64) {
    let open = rusqlite::Connection::open_with_flags(
        db(data, leaf),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    open.query_row(
        "SELECT (SELECT count(*) FROM wasmkeep_aggregate_outbox),
                (SELECT count(*) FROM wasmkeep_aggregate_pending)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

async fn wait_leaf(data: &std::path::Path, ready: impl Fn((i64, i64)) -> bool) {
    let started = tokio::time::Instant::now();
    loop {
        let counts = unsent(data, "leaf/tree.0");
        if ready(counts) {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "leaf stuck at (sealed, pending) = {counts:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
/// The root's gaps: batches that it saw were missing.
async fn gaps(addr: SocketAddr) -> String {
    let stats = command(addr, "stats/tree").await;
    stats.split(',').nth(3).unwrap().to_owned()
}

/// ADR 0047, section 9: 3,000 adds, each `total` and one of 1,000 pages, which sort before
/// `total`. `total` reaches the root soon after the last add: with a seal that took the
/// first names in byte order, it came after every page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn released_tree_ships_total_beside_many_pages() {
    let (node, directory) = (released_node(), directory());
    let driver = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [&node, &node, &directory, &driver], 16 << 20).await;
    assert_eq!(command(server.addr, "pages/tree/3000/1000").await, "ok");
    let ended = tokio::time::Instant::now();
    until(server.addr, "read/tree", "3000,3000,0,0").await;
    assert!(ended.elapsed() < Duration::from_secs(12), "{ended:?}");
    server.stop().await;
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
    wait_leaf(data.path(), |counts| counts == (0, 0)).await;
    server.stop().await;
    // The root held: the sum class runs the directory's code, which refuses.
    let held: [&[u8]; 4] = [&leaf, &directory, &directory, &driver];
    let server = start_classes(data.path(), held, 16 << 20).await;
    assert_eq!(command(server.addr, "spread/tree/1000/8").await, "ok");
    // The unreachable root cannot confirm a batch. The outbox fills
    // before all 1,000 series can be sealed.
    wait_leaf(data.path(), |(sealed, pending)| sealed > 0 && pending > 0).await;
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
    wait_leaf(data.path(), |(sealed, pending)| sealed >= 2 && pending == 0).await;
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
    wait_leaf(data.path(), |counts| counts == (0, 0)).await;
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
    let start = |vars: &'static str| start_configured(data.path(), classes, 16 << 20, vars);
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

/// A tree in TypeScript whose root took a batch and was stopped before its next flush, 2 s
/// later, which confirms it: where, and how many batches it took and confirmed.
async fn root_stopped_after_a_batch(
    [leaf, sum, directory, driver]: [&[u8]; 4],
) -> (tempfile::TempDir, i64, i64) {
    let data = tempfile::tempdir().unwrap();
    let server = start_classes(data.path(), [leaf, sum, directory, driver], 16 << 20).await;
    assert_eq!(command(server.addr, "setup/tree/3").await, "ok");
    shape(server.addr, 3).await;
    server.stop().await;

    // The directory's class runs the leaf's code, which refuses.
    let blind: [&[u8]; 4] = [leaf, sum, leaf, driver];
    let server = start_classes(data.path(), blind, 16 << 20).await;
    assert_eq!(command(server.addr, "setup/tree/8").await, "ok");
    // The leaf and driver must still fire, but the root must not confirm
    // the incoming batch before the server stops.
    server.service.hold_class_alarms_for_tests("sum");
    assert_eq!(command(server.addr, "add/tree/10/1").await, "ok");
    // Its next flush would confirm the batch.
    until(server.addr, "read/tree", "10,10,0,0").await;
    let stats = command(server.addr, "stats/tree").await;
    assert_eq!(stats.split(',').next(), Some("3"), "not grown: {stats}");
    server.stop().await;
    let root = rusqlite::Connection::open(db(data.path(), "sum/tree")).unwrap();
    let taken = "SELECT have, durable FROM wasmkeep_aggregate_children";
    let (have, durable): (i64, i64) = root
        .query_row(taken, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    (data, have, durable)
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
    let classes: [&[u8]; 4] = [&leaf, &sum, &directory, &driver];
    let (data, have, durable) = root_stopped_after_a_batch(classes).await;
    assert!(
        have > durable,
        "stopped too late: {have} taken, {durable} confirmed"
    );
    assert!(unsent(data.path(), "leaf/tree.0").0 > 0);

    let server = start_classes(data.path(), [&node, &node, &directory, &driver], 16 << 20).await;
    shape(server.addr, 8).await;
    assert_eq!(command(server.addr, "add/tree/80/8").await, "ok");
    until(server.addr, "read/tree", "90,90,0,0").await;
    assert_eq!(gaps(server.addr).await, "0");
    wait_leaf(data.path(), |counts| counts == (0, 0)).await;
    server.stop().await;
    assert_eq!(unsent(data.path(), "leaf/tree.0"), (0, 0));
}
