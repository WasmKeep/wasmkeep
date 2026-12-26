//! `wasmkeep actor restore` puts an actor's counters back with its rows. A number that
//! the actor gave after that moment is with somebody already, and must not be given
//! again to something else. With the binary, the repository's examples and a small S3
//! server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "../../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
#[path = "../support/mod.rs"]
mod support;

mod groups;
mod queues;
mod rolled;
mod rooms;
mod trees;
mod whole_app;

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

/// What a publish into a room says of its body.
const JSON: &str = "Content-Type: application/json\r\n";

impl App {
    async fn start(classes: &[(&str, PathBuf)], front: Option<PathBuf>) -> Self {
        let live = S3::start("live", "us-east-1").await;
        let dir = tempfile::tempdir().unwrap();
        Self::deploy(&live, classes, front);
        let addr = support::picked_port();
        let node = Self::node(&live, dir.path(), addr, BUCKET[1]);
        Self {
            live,
            dir,
            node,
            addr,
        }
    }

    fn deploy(live: &S3, classes: &[(&str, PathBuf)], front: Option<PathBuf>) {
        Self::deploy_with(live, classes, front, None);
    }

    /// The same, with this configuration for each class.
    fn deploy_with(
        live: &S3,
        classes: &[(&str, PathBuf)],
        front: Option<PathBuf>,
        config: Option<&std::path::Path>,
    ) {
        let mut deploy = command(live);
        deploy.args(["deploy", "--app", "acme/shop"]).args(BUCKET);
        for (class, wasm) in classes {
            deploy.args(["--actor", &format!("{class}={}", wasm.display())]);
            if let Some(config) = config {
                deploy.args(["--config", &format!("{class}={}", config.display())]);
            }
        }
        if let Some(front) = front {
            deploy.arg("--front").arg(front);
        }
        done(&deploy.output().unwrap());
    }

    fn node(live: &S3, dir: &std::path::Path, addr: std::net::SocketAddr, bucket: &str) -> Child {
        let log = dir.join("node.log");
        let data = dir.join(bucket.rsplit('/').next().unwrap());
        let mut node = command(live)
            .args(["serve", "--app", "acme/shop", "--bucket", bucket])
            .args(["--listen", &addr.to_string(), "--node-id", "a"])
            .args(["--advertise", &format!("http://{addr}")])
            .args(["--cluster-plaintext", "accept", "--blob-links", "node"])
            .arg("--data-dir")
            .arg(data)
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

    /// The node ends as a service manager ends it, with everything uploaded.
    fn stop(&mut self) {
        let pid = self.node.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        assert!(sent.success());
        assert!(self.node.wait().unwrap().success());
    }

    /// The node dies and comes back: every actor starts again.
    fn restart(&mut self) {
        self.kill();
        self.node = Self::node(&self.live, self.dir.path(), self.addr, BUCKET[1]);
    }

    /// Another node serves the app that is in `bucket`.
    fn serve_from(&mut self, bucket: &str) {
        self.kill();
        self.node = Self::node(&self.live, self.dir.path(), self.addr, bucket);
    }

    /// The status and the body, asked again while the answer is `502`, `503` or none.
    fn ask(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let begun = Instant::now();
        loop {
            let last = support::request(self.addr, method, path, JSON, body);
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

    fn wait_for(&self, there: impl Fn() -> bool, what: &str) {
        let begun = Instant::now();
        while !there() {
            assert!(begun.elapsed().as_secs() < 90, "not there: {what}");
            std::thread::sleep(Duration::from_millis(300));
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

    fn delete(&self, actor: &str) {
        let mut delete = command(&self.live);
        delete.args(["actor", "delete", actor, "--app", "acme/shop"]);
        // The actors that it names stay.
        delete.args(
            actor
                .starts_with("directory/")
                .then_some("--accept-orphans"),
        );
        done(&delete.args(BUCKET).output().unwrap());
    }
}

/// A moment that nothing else happens in.
async fn quiet_moment() -> String {
    tokio::time::sleep(Duration::from_secs(2)).await;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    tokio::time::sleep(Duration::from_secs(2)).await;
    now
}
