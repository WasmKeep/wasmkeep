//! `wasmkeep actor restore` puts an actor's counters back with its rows. A number that
//! the actor gave after that moment is with somebody already, and must not be given
//! again to something else. With the binary, the repository's examples and a small S3
//! server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
#[path = "../support/mod.rs"]
mod support;

mod queues;
mod rooms;
mod trees;

use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

#[path = "../../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

const BUCKET: [&str; 2] = ["--bucket", "s3://live/prod"];

fn command(env: &S3) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command.envs(env.settings());
    command
}

fn done(output: &Output) {
    let (out, err) = (&output.stdout, &output.stderr);
    let text = [String::from_utf8_lossy(out), String::from_utf8_lossy(err)];
    assert!(output.status.success(), "{}", text.join("\n"));
}

/// A path in the repository.
fn repository(path: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path)
}

/// The Rust actor in `dir`, built.
fn built(dir: &str, name: &str) -> PathBuf {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(repository(dir))
        .args(["build", "--release", "--locked"])
        .args(["--target", "wasm32-wasip2"])
        .status()
        .unwrap();
    assert!(status.success(), "building {dir}");
    repository(dir).join(format!("target/wasm32-wasip2/release/{name}.wasm"))
}

/// An app on one node.
struct App {
    live: std::sync::Arc<S3>,
    dir: tempfile::TempDir,
    node: Child,
    addr: std::net::SocketAddr,
}

impl Drop for App {
    fn drop(&mut self) {
        self.kill();
    }
}

impl App {
    async fn start(classes: &[(&str, PathBuf)], front: Option<PathBuf>) -> Self {
        let live = S3::start("live", "us-east-1").await;
        let dir = tempfile::tempdir().unwrap();
        Self::deploy(&live, classes, front);
        let addr = support::picked_port();
        let node = Self::node(&live, dir.path(), addr);
        Self {
            live,
            dir,
            node,
            addr,
        }
    }

    fn deploy(live: &S3, classes: &[(&str, PathBuf)], front: Option<PathBuf>) {
        let mut deploy = command(live);
        deploy.args(["deploy", "--app", "acme/shop"]).args(BUCKET);
        for (class, wasm) in classes {
            deploy.args(["--actor", &format!("{class}={}", wasm.display())]);
        }
        if let Some(front) = front {
            deploy.arg("--front").arg(front);
        }
        done(&deploy.output().unwrap());
    }

    fn node(live: &S3, dir: &std::path::Path, addr: std::net::SocketAddr) -> Child {
        let log = dir.join("node.log");
        let mut node = command(live)
            .args(["serve", "--app", "acme/shop"])
            .args(BUCKET)
            .args(["--listen", &addr.to_string(), "--node-id", "a"])
            .args(["--advertise", &format!("http://{addr}")])
            .args(["--cluster-plaintext", "accept", "--blob-links", "node"])
            .arg("--data-dir")
            .arg(dir.join("a"))
            .stderr(std::fs::File::create(&log).unwrap())
            .stdout(Stdio::null())
            .env("RUST_LOG", "info")
            .spawn()
            .unwrap();
        support::listening_on(&mut node, &log, Duration::from_secs(120));
        node
    }

    fn kill(&mut self) {
        let _ = self.node.kill();
        let _ = self.node.wait();
    }

    /// The node dies and comes back: every actor starts again.
    fn restart(&mut self) {
        self.kill();
        self.node = Self::node(&self.live, self.dir.path(), self.addr);
    }

    /// The status and the body, asked again while the answer is `502`, `503` or none.
    fn ask(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let begun = Instant::now();
        loop {
            let last = support::request(self.addr, method, path, "", body);
            match last {
                Some((status, body)) if ![502, 503].contains(&status) => {
                    return (status, body.trim().to_owned());
                }
                _ => {}
            }
            let log = || std::fs::read_to_string(self.dir.path().join("node.log"));
            assert!(
                begun.elapsed().as_secs() < 120,
                "{path}: {last:?}\n{}",
                log().unwrap_or_default()
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Puts the actor back to a moment.
    fn restore(&self, actor: &str, moment: &str) {
        let output = command(&self.live)
            .args(["actor", "restore", actor, "--app", "acme/shop"])
            .args(BUCKET)
            .args(["--at", moment, "--accept-lost-writes"])
            .output()
            .unwrap();
        done(&output);
    }
}

/// A moment that nothing else happens in.
async fn quiet_moment() -> String {
    tokio::time::sleep(Duration::from_secs(2)).await;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    tokio::time::sleep(Duration::from_secs(2)).await;
    now
}
