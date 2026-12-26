//! `examples/ts-sharded-kv` and `examples/go-sharded-kv` as their READMEs say to
//! run them: the project file, the app's component, and the map's three components
//! under the names that a release gives them. Needs the examples built; skipped
//! without them, or failed with `WASMKEEP_REQUIRE_LANGS=1`.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn examples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples")
}

/// The map's component `class`, as `release.yml` builds it.
fn component(class: &str) -> PathBuf {
    let dir = examples().join("sharded-kv").join(class);
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(&dir)
        .args(["build", "--release", "--locked"])
        .args(["--target", "wasm32-wasip2"])
        .status()
        .unwrap();
    assert!(status.success(), "building {}", dir.display());
    dir.join(format!(
        "target/wasm32-wasip2/release/sharded_kv_{class}.wasm"
    ))
}

struct Node {
    child: Child,
    addr: SocketAddr,
}
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Node {
    fn start(dir: &Path) -> Self {
        let log = dir.join("node.log");
        let mut child = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .current_dir(dir)
            .args(["serve", "--project", ".", "--listen", "127.0.0.1:0"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .env("RUST_LOG", "info")
            .spawn()
            .unwrap();
        let addr = support::listening_on(&mut child, &log, Duration::from_secs(120));
        Self { child, addr }
    }
    fn ask(&self, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
        let path = format!("/actor/app/main/{path}");
        support::request(self.addr, method, &path, "", body)
    }
    /// Asked again while the node starts or a range moves.
    fn until(&self, method: &str, path: &str, body: &str, want: &str) {
        let begun = Instant::now();
        loop {
            let last = self.ask(method, path, body);
            if last
                .as_ref()
                .is_some_and(|(s, text)| *s == 200 && text.starts_with(want))
            {
                return;
            }
            assert!(begun.elapsed().as_secs() < 60, "{method} {path}: {last:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

#[test]
fn the_sharded_examples_run_from_their_project_files() {
    for example in ["ts-sharded-kv", "go-sharded-kv"] {
        let from = examples().join(example);
        if !skips::is_built(&from.join("app.wasm")) {
            continue;
        }
        let dir = tempfile::tempdir().unwrap();
        let to = |name: &str| dir.path().join(name);
        for name in ["wasmkeep.toml", "app.wasm"] {
            std::fs::copy(from.join(name), to(name)).unwrap();
        }
        std::fs::copy(component("kv"), to("sharded-kv.wasm")).unwrap();
        std::fs::copy(component("directory"), to("directory.wasm")).unwrap();
        std::fs::copy(component("operator"), to("map-operator.wasm")).unwrap();

        let node = Node::start(dir.path());
        node.until("POST", "admin/setup?n=2", "", "2\n");
        node.until("PUT", "kv/user:42", "Ada", "");
        node.until("GET", "kv/user:42", "", "Ada");
        node.until("POST", "admin/split?lo=0&at=4611686018427387904", "", "");
        node.until("GET", "admin/status", "", "idle 3\n");
        node.until("GET", "kv/user:42", "", "Ada");
        node.until("GET", "kv?prefix=user", "", "user:42\n");
        node.until("POST", "admin/auto", "", "");
        node.until("POST", "admin/check?highest=2", "", "not-held 0\n");
        // Nobody from outside reaches the shards, the directory or the operator.
        for address in ["kv/users.0", "directory/shard:users", "operator/users"] {
            let path = format!("/actor/{address}/wasmkeep-shard/v1/status");
            let answer = support::request(node.addr, "POST", &path, "", "");
            assert_eq!(answer.unwrap().0, 403, "{example}: {address}");
        }
    }
}
