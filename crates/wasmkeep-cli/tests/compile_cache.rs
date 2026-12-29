//! A version that is deployed while a node runs is in the node's compile cache, so
//! that the next start loads it (ADR 0008): `serve` with one app and with a node file,
//! as processes, against a small S3 server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
mod support;

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use wasmkeep_runtime::{ComponentCache, Runtime, RuntimeConfig};

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

struct Killed(Child);
impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(live: &S3) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command.envs(live.settings());
    command
}

fn deploy(live: &S3, wasm: &Path) {
    let output = command(live)
        .args(["deploy", "--app", "acme/shop", "--bucket", "s3://live/prod"])
        .args(["--actor", &format!("counter={}", wasm.display())])
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{said}");
}

async fn a_deployed_version_is_cached(serve: impl FnOnce(&Path) -> Vec<String>) {
    let live = S3::start("live", "us-east-1").await;
    let dir = tempfile::tempdir().unwrap();
    let first = prebuilt::guest("examples/counter", "counter");
    // Another component to the cache: the same, with a custom section `v2` after it.
    let second = dir.path().join("second.wasm");
    let first_bytes = std::fs::read(&first).unwrap();
    let second_bytes = [&first_bytes[..], b"\x00\x03\x02v2"].concat();
    std::fs::write(&second, &second_bytes).unwrap();

    deploy(&live, &first);
    let (cache, log) = (dir.path().join("cache"), dir.path().join("log"));
    // These serve invocations use the default runtime settings. Derive only
    // the artifact names here: the node must compile both actor versions.
    // Its cache also holds internal components such as the scheduler.
    let (first_cached, second_cached) = {
        let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
        let cache = ComponentCache::new(runtime, &cache).unwrap();
        (cache.path_for(&first_bytes), cache.path_for(&second_bytes))
    };
    assert_ne!(first_cached, second_cached);
    let mut node = Killed(
        command(&live)
            .args(["serve", "--bucket", "s3://live/prod"])
            .args(serve(dir.path()))
            .arg("--cache-dir")
            .arg(&cache)
            .env("RUST_LOG", "info")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    support::listening_on(&mut node.0, &log, Duration::from_secs(120));
    // The port may open before the app is up.
    let until = |what: &str, done: &dyn Fn(&str) -> bool| {
        let begun = Instant::now();
        loop {
            let said = std::fs::read_to_string(&log).unwrap();
            if done(&said) {
                return;
            }
            assert!(begun.elapsed().as_secs() < 120, "{what}:\n{said}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    until("the start did not cache the initial actor", &|_| {
        first_cached.is_file()
    });
    assert!(
        !second_cached.exists(),
        "the second version is not deployed yet"
    );
    deploy(&live, &second);
    until("the node never followed the deploy", &|said| {
        said.contains("now running the deployed version")
    });
    assert!(
        second_cached.is_file(),
        "the next start would compile the deployed version again: {}",
        second_cached.display()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn of_one_app() {
    a_deployed_version_is_cached(|dir| {
        let data = dir.join("data").display().to_string();
        ["--app", "acme/shop", "--listen", "127.0.0.1:0"]
            .map(str::to_owned)
            .into_iter()
            .chain(["--data-dir".to_owned(), data])
            .collect()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn of_an_app_in_a_node_file() {
    a_deployed_version_is_cached(|dir| {
        let (public, cluster) = (support::picked_port(), support::picked_port());
        let file = dir.join("wasmkeep-node.toml");
        let text = format!(
            r#"
[process]
id = "edge"
data-dir = "data"

[listen]
public = "{public}"
public-advertise = "http://{public}"
cluster = "{cluster}"
cluster-advertise = "https://{cluster}"

[[app]]
name = "acme/shop"
node-id = "shop-1"
hostnames = ["shop.test"]
no-secrets = true
"#
        );
        std::fs::write(&file, text).unwrap();
        vec!["--node-file".into(), file.display().to_string()]
    })
    .await;
}
