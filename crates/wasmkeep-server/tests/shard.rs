//! ADR 0049: the shard's ownership check, its durable ranges, the routed
//! key-value client and changes, with real guests on one node: a split under
//! writes, a merge interrupted by a stop of the node and resumed after its
//! restart, and `setup` through splits. Also the TTL header of both Rust
//! shard handlers, the fixed-count one and the mapped one, by request.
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
    start_with(data, guest, guest).await
}
/// The map's classes (the shards and keeper, the directory, the fixed-count
/// store) from `nodes`, the driver that calls them from `driver`.
async fn start_with(data: &std::path::Path, nodes: &[u8], driver: &[u8]) -> Server {
    start_env(data, nodes, driver, None).await
}
/// [`start_with`], the shard class configured with `env` (`NAME=value`
/// lines), as a deploy's configuration gives it.
async fn start_env(
    data: &std::path::Path,
    nodes: &[u8],
    driver: &[u8],
    env: Option<&str>,
) -> Server {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 64,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let (node, caller) = (
        guests::compile(&runtime, nodes),
        guests::compile(&runtime, driver),
    );
    let classes = ["kv", "directory", "driver", "fixed"]
        .into_iter()
        .map(|name| {
            if name == "driver" {
                (name.into(), caller.clone(), driver.to_vec())
            } else {
                (name.into(), node.clone(), nodes.to_vec())
            }
        })
        .collect();
    let mut config = ActorConfig::new(data);
    for class in ["kv", "directory", "fixed"] {
        config
            .access
            .set(class, wasmkeep_server::access::Access::Internal);
    }
    if let Some(env) = env {
        config
            .env
            .extend("kv", wasmkeep_server::env::parse(env).unwrap());
    }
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
async fn request(addr: SocketAddr, path: &str, caller: Option<&str>) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let caller = caller.map_or(String::new(), |c| format!("x-wasmkeep-caller: {c}\r\n"));
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: t\r\n{caller}Connection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).await.unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        let mut body = body.to_owned();
        if head
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked")
        {
            let mut input = body.as_str();
            let mut output = String::new();
            while let Some((size, rest)) = input.split_once("\r\n") {
                let n = usize::from_str_radix(size, 16).unwrap();
                if n == 0 {
                    break;
                }
                output.push_str(&rest[..n]);
                input = &rest[n + 2..];
            }
            body = output;
        }
        (status, body)
    })
    .await
    .expect("HTTP timed out")
}
async fn command(addr: SocketAddr, cmd: &str) {
    assert_eq!(
        request(addr, &format!("/actor/driver/main/test/{cmd}"), None).await,
        (200, "ok".into()),
        "{cmd}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shards_serve_only_their_own_ranges_and_the_client_follows_the_map() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    let addr = server.addr;
    // Shards and the keeper are internal: no outside request reaches them,
    // with or without a forged caller header.
    for caller in [None, Some("default/driver/main")] {
        let (status, _) =
            request(addr, "/actor/kv/users.0/wasmkeep-shard/v1/kv/k/61", caller).await;
        assert!(matches!(status, 403 | 404), "{status}");
    }
    command(addr, "born").await;
    command(addr, "split").await;
    command(addr, "two").await;
    command(addr, "closed").await;
    server.stop().await;

    // The rows are read again at every wake: nothing is decided twice.
    let server = start(data.path(), &guest).await;
    command(server.addr, "after-restart").await;
    // A merge granted, then the node stops inside it.
    command(server.addr, "start-merge").await;
    server.stop().await;

    // The source's alarm resumes it from its recorded step.
    let server = start(data.path(), &guest).await;
    command(server.addr, "await-merged").await;
    command(server.addr, "setup-shape").await;
    server.stop().await;
}

/// ADR 0049, section 9: after a restore that leaves two shards serving one
/// range, the map held through the shard class's configuration
/// (`WASMKEEP_SHARD_HOLD`): every shard answers `503 held` for keys and
/// takes no change, `check` names the range, and `status` counts rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_map_refuses_keys_and_check_names_what_a_restore_doubled_and_repair_sets_it_aside() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    command(server.addr, "restore-both").await;
    server.stop().await;
    let server = start_env(
        data.path(),
        &guest,
        &guest,
        Some("WASMKEEP_SHARD_HOLD=users,back"),
    )
    .await;
    command(server.addr, "held-check").await;
    // Section 9's repair, still held; then the hold lifted.
    command(server.addr, "held-repair").await;
    server.stop().await;
    let server = start(data.path(), &guest).await;
    command(server.addr, "after-repair").await;
    server.stop().await;
}

/// ADR 0049, section 6: a source copying a range page by page, each page
/// slow at the target, still answers the range it keeps between two pages;
/// the change ends with every write where the map says, and `summary`
/// (keeper and directory only) follows it without asking a shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_range_a_source_keeps_answers_while_it_copies_the_other() {
    assert_eq!(
        RuntimeConfig::default().cpu_budget,
        Duration::from_millis(50)
    );
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    // The synthetic client makes hundreds of calls. Each bounded command
    // is its own event, while every actor keeps the default 50 ms budget.
    async fn kept(addr: SocketAddr, cmd: &str) -> String {
        let (status, body) =
            request(addr, &format!("/actor/driver/main/test/kept/{cmd}"), None).await;
        assert_eq!(status, 200, "{cmd}: {body}");
        body
    }
    async fn workload(addr: SocketAddr) {
        assert_eq!(kept(addr, "setup").await, "ok");
        let mut acked = [0u64; 74];
        for index in 0..acked.len() {
            assert_eq!(kept(addr, &format!("seed/{index}")).await, "ok");
        }
        let slow_page_ms = kept(addr, "slow").await.parse::<u64>().unwrap();
        const PAGE_EVENTS: u64 = 9;
        let began = std::time::Instant::now();
        let op = kept(addr, "split").await.parse::<u64>().unwrap();
        let (mut fast, mut total, mut slowest, mut pages) = (0u64, 0u64, 0u64, 0u64);
        for round in 1.. {
            for index in 0..10 {
                let took = kept(
                    addr,
                    &format!("request/{index}/{round}/{}", acked[64 + index]),
                )
                .await
                .parse::<u64>()
                .unwrap();
                if index % 2 == 0 {
                    acked[64 + index] = round;
                }
                total += 1;
                fast += u64::from(took < slow_page_ms / 2);
                slowest = slowest.max(took);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let progress = kept(addr, "source").await;
            if progress == "done" {
                break;
            }
            pages = pages.max(progress.parse::<u64>().unwrap());
            assert!(round <= 300, "the split did not end");
        }
        let took = began.elapsed().as_millis();
        // Eight walk pages and the last page, each held at the target. HTTP
        // between events adds pacing overhead but is outside each call's timing;
        // it adds an uncounted gap and may reduce the number sampled.
        assert!(
            took >= u128::from(8 * slow_page_ms),
            "the copy took {took} ms ({pages} pages seen)"
        );
        let slow = total - fast;
        // One request a page waits for it: 4 to 8 of about 210. A source that
        // does not answer between its pages makes 8 in 10 wait (#735). A
        // quarter tells the two apart on a runner that stalls (19 of 180).
        assert!(
            slow * 4 <= total && total >= 3 * PAGE_EVENTS,
            "{slow} of {total} requests took {} ms or more during a copy of {took} ms ({pages} pages seen, slowest {slowest} ms)",
            slow_page_ms / 2
        );
        let keeper = kept(addr, &format!("ended/{op}")).await;
        for route in 0..2 {
            for (index, value) in acked.iter().enumerate() {
                assert_eq!(
                    kept(addr, &format!("verify/{route}/{index}/{value}")).await,
                    "ok"
                );
            }
        }
        assert_eq!(kept(addr, "finish").await, keeper);
    }
    // Retain the original command's wall timeout across the whole workload.
    tokio::time::timeout(Duration::from_secs(30), workload(server.addr))
        .await
        .expect("kept-during-copy timed out");
    server.stop().await;
}

/// Every answer of the map client names the shard that served it and the
/// map version it served under, during a split under writes and reads;
/// after the change the moving key is served by the new shard under the new
/// version. What a log checks: no key served by two shards under one
/// version, nor under a lower version after a higher one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_answer_names_its_shard_and_map_version_through_a_split() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    command(server.addr, "answered-during-split").await;
    server.stop().await;
}

/// The hint in `409 moved` (ADR 0049, the v1 wire) through a real node:
/// the request header `x-wasmkeep-shard-hint` reaches the shard (ADR 0023,
/// the SDK names), which names the target of the range it gave away, and a
/// client holding the old map goes there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hint_asked_through_a_node_names_the_target_and_is_followed() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    command(server.addr, "hint-through-node").await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_shard_handlers_refuse_a_bad_ttl_and_clamp_the_largest() {
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &guest).await;
    command(server.addr, "ttl").await;
    server.stop().await;
}

/// The pattern wire across releases (ADR 0049, the v1 wire): shards, keeper
/// and directory built from the published 0.15.0 SDK serve a caller built
/// from this one, and the other way round. The same app source on both
/// sides; each side reads and writes `wasmkeep-shard/v1/` as its release
/// does (a 0.15 decoder refuses any byte after the fields it knows). But a new map
/// at a keeper of 0.19 is set up by an SDK of 0.19: an older one is told so, and
/// nothing is stored (ADR 0058, section 4).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_map_of_one_release_serves_a_caller_of_another() {
    let new = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let old = guests::build_guest(
        "../wasmkeep-sdk/tests/shard-guest-v0150",
        "shard_guest_v0150",
    );
    for (nodes, driver) in [(&old, &new), (&new, &old)] {
        let data = tempfile::tempdir().unwrap();
        if std::ptr::eq(driver, &raw const old) {
            let server = start_with(data.path(), nodes, driver).await;
            let refused = request(server.addr, "/actor/driver/main/test/born", None).await;
            assert_eq!(refused.0, 500);
            assert!(refused.1.contains("ask the first shard"), "{}", refused.1);
            server.stop().await;
            let server = start_with(data.path(), nodes, &new).await;
            command(server.addr, "set-up").await;
            server.stop().await;
        }
        let server = start_with(data.path(), nodes, driver).await;
        // Setup, every route, compare-and-set conflicts, a listing; then a
        // split under writes through a stale map and a shape, with the
        // refusals and the admin's status on the way.
        command(server.addr, "born").await;
        command(server.addr, "split").await;
        command(server.addr, "two").await;
        server.stop().await;
    }
}

/// Every answer of a map that a caller reads and that changes nothing, by the decoders
/// of the caller's SDK. Here that is this one; `scripts/released-sdk.sh` runs this test
/// with a released one, since an answer that grew can be one that it refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_reads_every_answer_of_a_map() {
    let nodes = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let caller = guests::build_guest("../wasmkeep-sdk/tests/shard-caller", "shard_caller");
    let data = tempfile::tempdir().unwrap();
    let server = start(data.path(), &nodes).await;
    command(server.addr, "born").await;
    command(server.addr, "split").await;
    server.stop().await;
    let server = start_with(data.path(), &nodes, &caller).await;
    command(server.addr, "reads").await;
    server.stop().await;
}
