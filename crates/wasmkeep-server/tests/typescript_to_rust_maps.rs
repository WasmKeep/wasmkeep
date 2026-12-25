//! A sharded map whose shards, keeper and directory were written by a released
//! TypeScript SDK, then deployed with the Rust classes of
//! `examples/sharded-kv`: every row is served, a change that stood still at any
//! point ends, and the next ones work.
//!
//! Needs the guests of `tests/guests/ts-released` (`npm ci && npm run build`);
//! skipped without them, or failed with `WASMKEEP_REQUIRE_LANGS=1`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};
#[path = "support/guests.rs"]
mod guests;

const TOKEN: &str = "test-token";
const HALF: u64 = 1 << 63;
const QUARTER: u64 = 1 << 62;

/// Whose component a class runs.
#[derive(Clone, Copy, PartialEq)]
enum By {
    TypeScript(&'static str),
    Rust,
}

fn component(class: &str, by: By) -> Vec<u8> {
    let By::TypeScript(version) = by else {
        return guests::build_guest(
            &format!("../../examples/sharded-kv/{class}"),
            &format!("sharded_kv_{class}"),
        );
    };
    let name = if class == "kv" { "mapped" } else { class };
    std::fs::read(released(&format!("{name}-{version}.wasm"))).unwrap()
}
fn released(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests/ts-released")
        .join(file)
}
fn built() -> bool {
    let there = released("mapped-0.19.0.wasm").exists();
    assert!(
        there || std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none(),
        "tests/guests/ts-released is not built"
    );
    if !there {
        eprintln!("tests/guests/ts-released is not built; skipped");
    }
    there
}

struct Node {
    api: String,
    client: reqwest::Client,
    stop: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
}
impl Node {
    async fn start(runtime: &Runtime, data: &Path, kv: By, directory: By, stop_at: &str) -> Self {
        let mut config = ActorConfig::new(data);
        for class in ["kv", "directory"] {
            config.access.set(class, wasmkeep_server::Access::Internal);
        }
        for (class, name, value) in [("app", "ADMIN_TOKEN", TOKEN), ("kv", "STOP_AT", stop_at)] {
            let vars = [(name.into(), value.into())].into_iter().collect();
            config.env.extend(class, vars);
        }
        let classes = [("kv", kv), ("directory", directory), ("app", By::Rust)]
            .into_iter()
            .map(|(class, by)| {
                let wasm = component(class, by);
                (class.into(), guests::compile(runtime, &wasm), wasm)
            })
            .collect();
        let service = ActorService::new(runtime.clone(), config, classes).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api = format!("http://{}/actor/app/main", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async {
            let stopped = async {
                let _ = stopped.await;
            };
            wasmkeep_server::serve(listener, service, stopped)
                .await
                .unwrap();
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap();
        Self {
            api,
            client,
            stop,
            server,
        }
    }
    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(30), self.server)
            .await
            .expect("the server did not stop")
            .unwrap();
    }
    async fn ask(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let r = self
            .client
            .request(method.parse().unwrap(), format!("{}/{path}", self.api))
            .bearer_auth(TOKEN)
            .body(body.to_owned())
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    }
    /// Asked again while the map says "later".
    async fn until(&self, method: &str, path: &str, body: &str) -> String {
        let begun = Instant::now();
        loop {
            match self.ask(method, path, body).await {
                (200, text) => return text,
                last => assert!(
                    matches!(last.0, 409 | 503) && begun.elapsed().as_secs() < 30,
                    "{method} {path}: {last:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    /// Until `admin/status` holds `text`.
    async fn status(&self, text: &str) {
        let begun = Instant::now();
        loop {
            let last = self.ask("GET", "admin/status", "").await;
            if last.0 == 200 && last.1.contains(text) {
                return;
            }
            assert!(begun.elapsed().as_secs() < 30, "no {text:?}: {last:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    async fn map(&self) -> usize {
        self.until("GET", "admin/map", "").await.lines().count()
    }
    /// Every row as it was last written, listed once, and `check` finds nothing.
    async fn whole(&self, rows: &BTreeMap<String, (String, u64)>, highest: u64, what: &str) {
        for (key, (value, _)) in rows {
            let got = self.until("GET", &format!("kv/{key}"), "").await;
            assert_eq!(&got, value, "{what}: {key}");
        }
        let listed = self.until("GET", "kv?prefix=k", "").await;
        assert!(listed.lines().eq(rows.keys()), "{what}: {listed}");
        let path = format!("admin/check?highest={highest}");
        let begun = Instant::now();
        // The source ends a moment after the keeper says that the change has.
        loop {
            let (status, text) = self.ask("POST", &path, "").await;
            if status == 200 {
                break;
            }
            assert!(begun.elapsed().as_secs() < 20, "{what}: {text}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    /// Writes a row, which takes a version above the one it had.
    async fn put(&self, rows: &mut BTreeMap<String, (String, u64)>, n: u32, value: &str) {
        let key = format!("k{n:03}");
        let path = format!("kv/{key}");
        let version = self.until("PUT", &path, value).await;
        let version = version.trim().parse().unwrap();
        let before = rows.insert(key.clone(), (value.to_owned(), version));
        assert!(before.is_none_or(|(_, v)| v < version), "{key}: {version}");
    }
}

const SPLIT: &str = "admin/split?lo=0&at=9223372036854775808";
const MERGE: &str = "admin/merge?lo=9223372036854775808&keep=left";

/// Which classes a deploy brings first.
#[derive(Clone, Copy, Debug)]
enum First {
    Both,
    Shards,
    Directory,
}

/// The change `path` of a map of the released SDK `version` stands still at
/// `at`, where the source's status holds `says`; then the classes are Rust's.
async fn moved(
    runtime: Runtime,
    version: &'static str,
    path: &str,
    at: &str,
    says: &str,
    first: First,
) {
    let what = format!("{version} {path} {at} {first:?}");
    let ts = By::TypeScript(version);
    let data = tempfile::tempdir().unwrap();
    let mut rows = BTreeMap::new();
    let node = Node::start(&runtime, data.path(), ts, ts, "").await;
    node.until("POST", "admin/setup", "").await;
    for n in 0..100 {
        node.put(&mut rows, n, "first").await;
    }
    let merge = path == MERGE;
    if merge {
        node.until("POST", SPLIT, "").await;
        node.status("idle last_ended=1").await;
    }
    node.stop().await;

    let node = Node::start(&runtime, data.path(), ts, ts, at).await;
    let cancelled = at.contains("cancelling") || at.contains("drop");
    // Its answer waits for the grant, which some of these keep from it.
    let _ = tokio::time::timeout(Duration::from_secs(3), node.ask("POST", path, "")).await;
    let op = 1 + u64::from(merge);
    // Asked for, and not granted: the keeper has ended none but the one before.
    let ungranted = format!("idle last_ended={}", op - 1);
    let says = if at == "step:asked" { &ungranted } else { says };
    if at.contains("later:copying") {
        node.status("step=copying").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        for n in (0..100).step_by(3) {
            node.put(&mut rows, n, "second").await;
        }
    }
    if cancelled {
        let cancel = format!("admin/cancel?op={op}");
        assert_eq!(node.until("POST", &cancel, "").await, "true\n", "{what}");
    }
    node.status(says).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    node.status(says).await;
    node.stop().await;

    if !matches!(first, First::Both) {
        let (kv, directory) = match first {
            First::Shards => (By::Rust, ts),
            _ => (ts, By::Rust),
        };
        let node = Node::start(&runtime, data.path(), kv, directory, "").await;
        node.until("GET", "admin/map", "").await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        node.stop().await;
    }
    let node = Node::start(&runtime, data.path(), By::Rust, By::Rust, "").await;
    node.status(&format!("idle last_ended={op}")).await;
    let split = merge == cancelled;
    assert_eq!(node.map().await, 1 + usize::from(split), "{what}");
    node.whole(&rows, 1, &what).await;

    // The next ones: a split of what is left of shard 0, and all of it back.
    for n in (0..100).step_by(2) {
        node.put(&mut rows, n, "third").await;
    }
    let next = format!("admin/split?lo=0&at={QUARTER}");
    node.until("POST", &next, "").await;
    node.status(&format!("idle last_ended={}", op + 1)).await;
    node.whole(&rows, 2, &what).await;
    let back = format!("admin/merge?lo={QUARTER}&keep=left");
    node.until("POST", &back, "").await;
    node.status(&format!("idle last_ended={}", op + 2)).await;
    assert_eq!(node.map().await, 1 + usize::from(split), "{what}");
    if split {
        node.until("POST", &format!("admin/merge?lo={HALF}&keep=left"), "")
            .await;
        node.status(&format!("idle last_ended={}", op + 3)).await;
        assert_eq!(node.map().await, 1, "{what}");
    }
    for n in 0..100 {
        node.put(&mut rows, n, "fourth").await;
    }
    node.whole(&rows, 2, &what).await;
    node.stop().await;
}

/// Where a change stands still, and what the operator's status then holds.
const STOPS: &[(&str, &str)] = &[
    ("step:asked", ""),
    ("call:begin", "step=asked"),
    ("step:copying", "step=copying"),
    ("later:copying", "step=copying"),
    ("step:closed", "step=closed"),
    ("step:sealed", "step=sealed"),
    ("call:commit", "step=sealed"),
    ("step:committed", "step=committed"),
    ("call:open", "step=committed"),
    ("step:cleaning", "step=cleaning"),
    ("later:cleaning", "step=cleaning"),
    ("step:finishing", "step=finishing"),
    ("call:done", "step=finishing"),
    ("call:end", "idle"),
    ("later:copying,step:cancelling", "step=cancelling"),
    ("later:copying,call:drop", "step=cancelling"),
];

async fn every_stop(version: &'static str, path: &'static str, first: First) {
    if !built() {
        return;
    }
    let runtime = Runtime::new(&RuntimeConfig {
        cpu_budget: Duration::from_secs(5),
        ..RuntimeConfig::default()
    })
    .unwrap();
    // Four maps side by side: each is a node of its own.
    for four in STOPS.chunks(4) {
        let moves = four.iter().map(|(at, says)| {
            println!("{version} {path} {at} {first:?}");
            tokio::spawn(moved(runtime.clone(), version, path, at, says, first))
        });
        for one in moves.collect::<Vec<_>>() {
            one.await.unwrap();
        }
    }
}

macro_rules! every_stop {
    ($($name:ident: $version:literal, $path:expr, $first:expr;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            every_stop($version, $path, $first).await;
        }
    )*};
}
every_stop! {
    split_of_0_18_7: "0.18.7", SPLIT, First::Both;
    merge_of_0_18_7: "0.18.7", MERGE, First::Both;
    split_of_0_19_0: "0.19.0", SPLIT, First::Both;
    merge_of_0_19_0: "0.19.0", MERGE, First::Both;
    split_with_the_shards_first: "0.19.0", SPLIT, First::Shards;
    merge_with_the_shards_first: "0.18.7", MERGE, First::Shards;
    split_with_the_directory_first: "0.18.7", SPLIT, First::Directory;
    merge_with_the_directory_first: "0.19.0", MERGE, First::Directory;
}
