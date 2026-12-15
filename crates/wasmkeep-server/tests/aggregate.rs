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
                assert!(r.contains("Conflict"), "{r}");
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
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_of_one_release_serves_a_caller_of_another() {
    let new = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let old = guests::build_guest(
        "../wasmkeep-sdk/tests/aggregate-guest-v0150",
        "aggregate_guest_v0150",
    );
    let (new, old) = (new.as_slice(), old.as_slice());
    // leaf, sum, directory, driver
    for (which, classes) in [
        ("0.15.0 nodes, new caller", [old, old, old, new]),
        ("new nodes, 0.15.0 caller", [new, new, new, old]),
        ("0.15.0 leaves, new root", [old, new, new, new]),
        ("new leaves, 0.15.0 root", [new, old, old, old]),
    ] {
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
        let stats = command(addr, "stats/tree").await;
        assert_eq!(stats.split(',').nth(3), Some("0"), "{which}: no gaps");
        server.stop().await;
    }
}
