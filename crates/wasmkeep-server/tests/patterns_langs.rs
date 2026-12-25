//! The pattern callers of the other languages against the Rust node
//! classes (ADR 0047, ADR 0049): a front in Go (`tests/guests/go-patterns`,
//! TinyGo and standard Go), C (`examples/c-sharded-kv`) and Zig
//! (`examples/zig-sharded-kv`) writes to a sharded map while the map is split
//! and merged under its writes, then reads every key back and checks the
//! map; it also adds to an aggregation tree while the tree grows. The node
//! classes are those of `examples/sharded-kv` (`kv`, `directory`) and the
//! aggregation test guest (`leaf`, `sum`), built here.
//!
//! The fronts are prebuilt (their build scripts); a missing one is
//! skipped, or fails with `WASMKEEP_REQUIRE_LANGS=1` (CI).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

/// A prebuilt front (`<dir under the repository>/<file>`), or `None` to
/// skip.
fn prebuilt(dir: &str, file: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(dir)
        .join(file);
    match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!("{} not built; skipping", path.display());
            None
        }
        Err(e) => panic!("{}: {e}", path.display()),
    }
}

async fn start(data: &std::path::Path, app: &[u8]) -> (SocketAddr, oneshot::Sender<()>) {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 64,
        // heap_stays_bounded's calls lift 10 MB each: more than the
        // default 50 ms of CPU on standard Go.
        cpu_budget: Duration::from_secs(5),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let mut wasm: Vec<(String, Vec<u8>)> = ["kv", "directory"]
        .into_iter()
        .map(|class| {
            (
                class.to_owned(),
                guests::build_guest(
                    &format!("../../examples/sharded-kv/{class}"),
                    &format!("sharded_kv_{class}"),
                ),
            )
        })
        .collect();
    let tree = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    wasm.push(("leaf".into(), tree.clone()));
    wasm.push(("sum".into(), tree));
    wasm.push(("app".into(), app.to_vec()));
    let classes = wasm
        .into_iter()
        .map(|(class, bytes)| (class, guests::compile(&runtime, &bytes), bytes))
        .collect();
    let mut config = ActorConfig::new(data);
    config.batched.extend(["leaf".into(), "sum".into()]);
    for class in ["kv", "directory", "leaf", "sum"] {
        config.access.set(class, wasmkeep_server::Access::Internal);
    }
    let service = ActorService::new(runtime, config, classes).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    (addr, stop)
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap()
}

async fn send(c: &reqwest::Client, method: &str, url: String, body: &str) -> (u16, String) {
    let r = c
        .request(method.parse().unwrap(), url)
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

/// Waits until the keeper has no change in progress.
async fn idle(c: &reqwest::Client, api: &str, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (status, body) = send(c, "GET", format!("{api}/main/admin/status"), "").await;
        assert_eq!(status, 200, "{body}");
        if body.starts_with("idle ") {
            return;
        }
        assert!(Instant::now() < deadline, "{what} did not finish: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The sharded map `users`, set up with two shards, split and merged back
/// while four fronts write to it; every acknowledged write reads back, the
/// listing is whole, and `check` is clean.
async fn map_under_split(engine: &str, addr: SocketAddr) {
    let c = client();
    let api = format!("http://{addr}/actor/app");
    assert_eq!(
        send(&c, "POST", format!("{api}/main/admin/setup?n=2"), "").await,
        (200, "2\n".into()),
        "{engine}"
    );
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4 {
        let (c, api, stop) = (c.clone(), api.clone(), stop.clone());
        writers.push(tokio::spawn(async move {
            let mut written = BTreeMap::new();
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) || i < 20 {
                let key = format!("w{w}-{i:04}");
                let (status, body) =
                    send(&c, "PUT", format!("{api}/w{w}/kv/{key}"), &format!("v{i}")).await;
                assert_eq!(status, 200, "PUT {key}: {body}");
                assert!(body.trim().parse::<u64>().unwrap() > 0);
                written.insert(key, format!("v{i}"));
                i += 1;
            }
            written
        }));
    }
    // A split of shard 0's entry at a quarter, then a merge back, under the
    // writes.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (status, body) = send(
        &c,
        "POST",
        format!("{api}/main/admin/split?lo=0&at=4611686018427387904"),
        "",
    )
    .await;
    assert_eq!(status, 200, "{engine} split: {body}");
    idle(&c, &api, "the split").await;
    let (_, map) = send(&c, "GET", format!("{api}/main/admin/status"), "").await;
    assert!(map.starts_with("idle 3\n"), "{engine}: {map}");
    let (status, body) = send(
        &c,
        "POST",
        format!("{api}/main/admin/merge?lo=4611686018427387904&keep=left"),
        "",
    )
    .await;
    assert_eq!(status, 200, "{engine} merge: {body}");
    idle(&c, &api, "the merge").await;
    stop.store(true, Ordering::Relaxed);
    let mut all = BTreeMap::new();
    for w in writers {
        all.extend(w.await.unwrap());
    }
    for (key, value) in &all {
        assert_eq!(
            send(&c, "GET", format!("{api}/main/kv/{key}"), "").await,
            (200, value.clone()),
            "{engine} {key}"
        );
    }
    assert_eq!(
        send(&c, "GET", format!("{api}/main/kv/missing"), "")
            .await
            .0,
        404
    );
    let (status, listed) = send(&c, "GET", format!("{api}/main/kv?prefix=w"), "").await;
    assert_eq!(status, 200);
    let keys: Vec<_> = all.keys().cloned().collect();
    assert_eq!(listed.lines().collect::<Vec<_>>(), keys, "{engine}");
    // Each shard's rows, as status reports them, add up to the keys.
    let (_, status_text) = send(&c, "GET", format!("{api}/main/admin/status"), "").await;
    let rows: u64 = status_text
        .lines()
        .skip(1)
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum();
    assert_eq!(rows, all.len() as u64, "{engine}: {status_text}");
    // Shards 0 to 2 exist: clean (not held, which it reports).
    assert_eq!(
        send(&c, "POST", format!("{api}/main/admin/check?highest=2"), "").await,
        (200, "not-held 0\nnot-held 1\nnot-held 2\nclean\n".into()),
        "{engine}"
    );
    // Repair checks first: a clean map is left as it is.
    assert_eq!(
        send(&c, "POST", format!("{api}/main/admin/repair?highest=2"), "").await,
        (200, "not-held 0\nnot-held 1\nnot-held 2\nclean\n".into()),
        "{engine}"
    );
    let (status, body) = send(&c, "POST", format!("{api}/main/admin/check"), "").await;
    assert_eq!(status, 409, "{engine}: {body}");
    assert!(body.starts_with("no-number\n"), "{engine}: {body}");
    // A delete, then the key is gone.
    let key = all.keys().next().unwrap();
    assert_eq!(
        send(&c, "DELETE", format!("{api}/main/kv/{key}"), "").await,
        (200, "1\n".into())
    );
    assert_eq!(
        send(&c, "GET", format!("{api}/main/kv/{key}"), "").await.0,
        404
    );
}

/// Keys at the SDK's length limit stay whole (two keys differing in their
/// last byte are two keys, whatever the front's path buffer), a key past it
/// is refused, and a listing past 256 KiB comes back whole (C and Zig).
async fn long_keys_and_big_listing(engine: &str, addr: SocketAddr) {
    let c = client();
    let api = format!("http://{addr}/actor/app/main");
    for len in 1019..=1025usize {
        let stem = "q".repeat(len - 1);
        let (a, b) = (format!("{stem}a"), format!("{stem}b"));
        if len > 1024 {
            assert_eq!(
                send(&c, "PUT", format!("{api}/kv/{a}"), "v").await.0,
                414,
                "{engine} PUT {len}"
            );
            assert_eq!(
                send(&c, "GET", format!("{api}/kv/{a}"), "").await.0,
                414,
                "{engine} GET {len}"
            );
            continue;
        }
        assert_eq!(
            send(&c, "PUT", format!("{api}/kv/{a}"), "va").await.0,
            200,
            "{engine} {len}"
        );
        assert_eq!(
            send(&c, "PUT", format!("{api}/kv/{b}"), "vb").await.0,
            200,
            "{engine} {len}"
        );
        assert_eq!(
            send(&c, "GET", format!("{api}/kv/{a}"), "").await,
            (200, "va".into()),
            "{engine} {len}"
        );
        assert_eq!(
            send(&c, "GET", format!("{api}/kv/{b}"), "").await,
            (200, "vb".into()),
            "{engine} {len}"
        );
        // Deleting one leaves the other (and any shorter key) alone.
        assert_eq!(
            send(&c, "DELETE", format!("{api}/kv/{a}"), "").await,
            (200, "1\n".into()),
            "{engine} {len}"
        );
        assert_eq!(
            send(&c, "GET", format!("{api}/kv/{b}"), "").await,
            (200, "vb".into()),
            "{engine} {len}"
        );
    }
    // 300 keys of 1,000 bytes: 300 KB of listing.
    let mut keys = Vec::new();
    for i in 0..300 {
        let key = format!("big-{i:04}{}", "k".repeat(1000 - 8));
        assert_eq!(
            send(&c, "PUT", format!("{api}/kv/{key}"), "v").await.0,
            200,
            "{engine} {i}"
        );
        keys.push(key);
    }
    let (status, listed) = send(&c, "GET", format!("{api}/kv?prefix=big-"), "").await;
    assert_eq!(status, 200, "{engine}");
    assert_eq!(listed.len(), 300 * 1001, "{engine}: the listing is whole");
    assert_eq!(listed.lines().collect::<Vec<_>>(), keys, "{engine}");
}

/// The aggregation tree `views`: adds from four fronts while setup grows
/// the tree from 2 to 8 leaves (directory splits), every add counted once.
async fn tree_under_growth(engine: &str, addr: SocketAddr) {
    let c = client();
    let api = format!("http://{addr}/actor/app");
    assert_eq!(
        send(&c, "POST", format!("{api}/main/tree/setup?n=2"), "").await,
        (200, "ok\n".into()),
        "{engine}"
    );
    // The root writes the tree's map on its alarm: the route Directory
    // finds no map until then, and that add is refused before any leaf.
    let deadline = Instant::now() + Duration::from_secs(30);
    while send(&c, "POST", format!("{api}/main/hit/a"), "").await.0 != 200 {
        assert!(Instant::now() < deadline, "{engine}: the tree has no map");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut adders = Vec::new();
    for w in 0..4 {
        let (c, api) = (c.clone(), api.clone());
        adders.push(tokio::spawn(async move {
            for i in 0..25 {
                let r = c
                    .post(format!("{api}/a{w}/hit/a"))
                    .header("x-key", format!("client-{w}-{i}"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), 200, "{}", r.text().await.unwrap());
            }
        }));
    }
    assert_eq!(
        send(&c, "POST", format!("{api}/main/tree/setup?n=8"), "").await,
        (200, "ok\n".into()),
        "{engine}"
    );
    for a in adders {
        a.await.unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, body) = send(&c, "GET", format!("{api}/main/tree/read"), "").await;
        assert_eq!(status, 200, "{body}");
        if body == "101 101\n" {
            break;
        }
        assert!(Instant::now() < deadline, "{engine}: the root reads {body}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// What the host writes into the guest (query results, an SQL error, the
/// request body) is freed once lifted: 8 calls of 24 queries reading 260
/// KiB each lift about 50 MB in one instance, whose heap stays flat (it grew
/// by about 7.5 MB a call when nothing was freed); values lifted earlier still
/// read back. Its own test, so its time does not add to the others'.
async fn heap_stays_bounded(engine: &str, addr: SocketAddr) {
    const CALLS: usize = 8;
    let c = client();
    let url = format!("http://{addr}/actor/app/heap/heap?n=24&kb=256");
    let body: Vec<u8> = (0..1u32 << 20).map(|i| (i * 7 + 3) as u8).collect();
    let mut heaps = Vec::new();
    for call in 1..=CALLS {
        let r = c.post(&url).body(body.clone()).send().await.unwrap();
        let status = r.status().as_u16();
        let text = r.text().await.unwrap();
        assert_eq!(status, 200, "{engine}: call {call}: {text}");
        let (served, heap) = text.trim().split_once(' ').unwrap();
        assert_eq!(served, call.to_string(), "{engine}: the instance restarted");
        heaps.push(heap.parse::<u64>().unwrap());
    }
    let (early, last) = (heaps[1], heaps[CALLS - 1]);
    assert!(
        last <= early + (16 << 20) && last < 64 << 20,
        "{engine}: the heap grows with what the host wrote: {heaps:?}"
    );
}

/// Go on TinyGo (`tests/guests/go-patterns/build.sh`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go() {
    let Some(app) = prebuilt(
        "crates/wasmkeep-server/tests/guests/go-patterns",
        "go_patterns.wasm",
    ) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let (addr, stop) = start(data.path(), &app).await;
    map_under_split("tinygo", addr).await;
    tree_under_growth("tinygo", addr).await;
    let _ = stop.send(());
}

/// The same Go source on standard Go (`tests/guests/go-patterns/build-std.sh`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go_standard() {
    let Some(app) = prebuilt(
        "crates/wasmkeep-server/tests/guests/go-patterns",
        "go_patterns-std.wasm",
    ) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let (addr, stop) = start(data.path(), &app).await;
    map_under_split("componentize-go", addr).await;
    tree_under_growth("componentize-go", addr).await;
    let _ = stop.send(());
}

/// C (`examples/c-sharded-kv/build.sh`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c() {
    let Some(app) = prebuilt("examples/c-sharded-kv", "sharded_kv.wasm") else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let (addr, stop) = start(data.path(), &app).await;
    map_under_split("c", addr).await;
    long_keys_and_big_listing("c", addr).await;
    tree_under_growth("c", addr).await;
    let _ = stop.send(());
}

/// Zig (`examples/zig-sharded-kv/build.sh`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zig() {
    let Some(app) = prebuilt("examples/zig-sharded-kv", "sharded_kv.wasm") else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let (addr, stop) = start(data.path(), &app).await;
    map_under_split("zig", addr).await;
    long_keys_and_big_listing("zig", addr).await;
    tree_under_growth("zig", addr).await;
    let _ = stop.send(());
}

/// The examples that a guide shows (`examples/ts-sharded-kv`, `npm run build`,
/// and `examples/go-sharded-kv/build.sh`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn examples_in_typescript_and_go() {
    for (engine, dir) in [
        ("typescript", "examples/ts-sharded-kv"),
        ("tinygo", "examples/go-sharded-kv"),
    ] {
        let Some(app) = prebuilt(dir, "app.wasm") else {
            continue;
        };
        let data = tempfile::tempdir().unwrap();
        let (addr, stop) = start(data.path(), &app).await;
        map_under_split(engine, addr).await;
        let _ = stop.send(());
    }
}

/// heap_stays_bounded on TinyGo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go_heap() {
    let Some(app) = prebuilt(
        "crates/wasmkeep-server/tests/guests/go-patterns",
        "go_patterns.wasm",
    ) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let (addr, stop) = start(data.path(), &app).await;
    heap_stays_bounded("tinygo", addr).await;
    let _ = stop.send(());
}

/// heap_stays_bounded on standard Go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go_standard_heap() {
    let Some(app) = prebuilt(
        "crates/wasmkeep-server/tests/guests/go-patterns",
        "go_patterns-std.wasm",
    ) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let (addr, stop) = start(data.path(), &app).await;
    heap_stays_bounded("componentize-go", addr).await;
    let _ = stop.send(());
}
