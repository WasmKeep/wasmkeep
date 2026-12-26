//! What the test kit stands on: a node with leases of a second on the kit's own bucket, on
//! no other, and one that is killed at a write, before it lands and after.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "../src/backup/tests/s3.rs"]
mod s3;
mod support;

use std::io::{Read as _, Write as _};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use s3::S3;
use wasmkeep_cli::test_kit::{BUCKET_URL, asked_for_proof, handoff, proof};

const BUCKET: &str = "wasmkeep-test-kit";
const SECRET: &str = "0123456789abcdef";
const PATH: &str = "/actor/t/x/durable";

struct Kit {
    bucket: Arc<S3>,
    dir: tempfile::TempDir,
    _runtime: tokio::runtime::Runtime,
}

struct Node {
    process: Child,
    addr: SocketAddr,
}
impl Node {
    /// `SIGKILL`: nothing of it is released.
    fn kill(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Kit {
    /// A bucket in memory; `proves`: it answers as the kit's does.
    fn new(proves: bool) -> Self {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (id, secret) = (BUCKET.to_owned(), SECRET.to_owned());
        let bucket = runtime.block_on(S3::start_with(BUCKET, "us-east-1", id, secret));
        if proves {
            bucket.say(|key| Some(proof(SECRET, asked_for_proof(key)?)));
        }
        Self {
            bucket,
            dir: tempfile::tempdir().unwrap(),
            _runtime: runtime,
        }
    }

    fn deploy(&self) {
        let wasm = prebuilt::guest(
            "crates/wasmkeep-server/tests/guests/test-actor",
            "test_actor",
        );
        let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["deploy", "--app", "kit/app", "--bucket", BUCKET_URL])
            .args(["--access", "t=open", "--actor"])
            .arg(format!("t={}", wasm.display()))
            .envs(self.bucket.settings())
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    }

    /// `test-kit-node` with these words on its input, and an environment that names
    /// another bucket: nothing of that may be read.
    fn command(&self, addr: SocketAddr, bucket: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
        command
            .args(["test-kit-node", "--app", "kit/app", "--bucket", bucket])
            .args(["--node-id", "kit", "--cluster-plaintext", "accept"])
            .args(["--listen", &addr.to_string()])
            .args(["--advertise", &format!("http://{addr}")])
            .arg("--data-dir")
            .arg(self.dir.path().join("data"))
            .arg("--cache-dir")
            .arg(self.dir.path().join("cache"))
            .env("AWS_ENDPOINT", "http://127.0.0.1:1")
            .env("AWS_ACCESS_KEY_ID", "another")
            .env("AWS_SECRET_ACCESS_KEY", "another")
            .stdin(Stdio::piped())
            .stdout(Stdio::null());
        command
    }

    fn node(&self) -> Node {
        let log = self.dir.path().join("node.log");
        let addr = support::picked_port();
        let mut process = self
            .command(addr, BUCKET_URL)
            .env("RUST_LOG", "info")
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let line = handoff(self.bucket.port(), SECRET);
        // Not taken: the pipe stays open for as long as the node is to run.
        let mut input = process.stdin.as_ref().unwrap();
        input.write_all(line.as_bytes()).unwrap();
        support::listening_on(&mut process, &log, Duration::from_secs(60));
        Node { process, addr }
    }

    /// What `test-kit-node` says when it does not start.
    fn refused(&self, line: &str, bucket: &str) -> String {
        let mut child = self
            .command(support::picked_port(), bucket)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // It may have ended before it read the line. The input ends with it.
        let _ = child.stdin.take().unwrap().write_all(line.as_bytes());
        let started = Instant::now();
        while child.try_wait().unwrap().is_none() {
            assert!(started.elapsed().as_secs() < 30, "it goes on");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(!child.wait().unwrap().success());
        let mut said = String::new();
        child.stderr.unwrap().read_to_string(&mut said).unwrap();
        said
    }

    /// The node is killed at the next durable write of the actor, `after` it landed or
    /// before. What the caller gets, what the actor has on the next node, and how long
    /// that took from the kill: until it listens, and until it answered.
    fn death(&self, node: &mut Node, after: bool, empty_disk: bool) -> Death {
        let root = wasmkeep_server::StateRoot::new("", "kit", "app");
        let writes = wasmkeep_server::history_folder(&root, "t", "x");
        if after {
            self.bucket.hold_answers(Some(&writes));
        } else {
            self.bucket.hold_puts(Some(&writes));
        }
        let addr = node.addr;
        let asked = std::thread::spawn(move || support::request(addr, "POST", PATH, "", ""));
        let started = Instant::now();
        while self.bucket.held() == 0 {
            assert!(started.elapsed().as_secs() < 20, "no write came");
            std::thread::sleep(Duration::from_millis(1));
        }
        let killed = Instant::now();
        node.kill();
        // A write that has not landed never will.
        self.bucket.hold_puts(None);
        self.bucket.hold_answers(None);
        let caller = asked.join().unwrap();
        if empty_disk {
            std::fs::remove_dir_all(self.dir.path().join("data")).unwrap();
        }
        *node = self.node();
        let listens = killed.elapsed();
        let left = loop {
            match support::request(node.addr, "GET", PATH, "", "") {
                Some((200, body)) => break body.trim().parse().unwrap(),
                other => assert!(killed.elapsed().as_secs() < 60, "{other:?}"),
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        Death {
            caller,
            left,
            listens,
            answers: killed.elapsed(),
        }
    }
}

struct Death {
    caller: Option<(u16, String)>,
    left: u64,
    listens: Duration,
    answers: Duration,
}

/// One death by hand at each moment. The caller has no answer in either; the write is
/// there when it had landed, and not when it had not. `WASMKEEP_TEST_KIT_DEATHS=N`
/// repeats it, to measure.
#[test]
fn a_node_dies_before_a_write_lands_and_after() {
    let kit = Kit::new(true);
    kit.deploy();
    let begun = Instant::now();
    let mut node = kit.node();
    eprintln!("first start: {} ms", begun.elapsed().as_millis());
    let (status, body) = support::request(node.addr, "POST", PATH, "", "").unwrap();
    assert_eq!((status, body.trim()), (200, "1"));
    let mut have = 1;
    let times = std::env::var("WASMKEEP_TEST_KIT_DEATHS");
    let times: usize = times.map_or(1, |n| n.parse().unwrap());
    for _ in 0..times {
        for (after, empty_disk) in [(false, true), (true, true), (false, false), (true, false)] {
            let death = kit.death(&mut node, after, empty_disk);
            have += u64::from(after);
            let what = format!("after: {after}, empty disk: {empty_disk}");
            assert_eq!(death.caller, None, "{what}");
            assert_eq!(death.left, have, "{what}");
            eprintln!(
                "{what}: listens after {} ms, has answered after {} ms",
                death.listens.as_millis(),
                death.answers.as_millis()
            );
        }
    }
}

/// The short leases run on the kit's bucket alone: whoever starts the command by hand, or
/// on another bucket, also one on this machine that takes the same key, is refused, and
/// nothing is written there.
#[test]
fn a_node_with_the_kits_leases_starts_on_no_other_bucket() {
    let kit = Kit::new(false);
    kit.deploy();
    let before = kit._runtime.block_on(kit.bucket.keys());
    let line = handoff(kit.bucket.port(), SECRET);
    let said = kit.refused(&line, BUCKET_URL);
    assert!(said.contains("is not the bucket of the test kit"), "{said}");
    for line in ["", "\n"] {
        let said = kit.refused(line, BUCKET_URL);
        assert!(said.contains("is a part of the test kit"), "{said}");
    }
    let after = kit._runtime.block_on(kit.bucket.keys());
    assert_eq!(before, after);

    // The kit's own, by another name, or with another secret.
    let kit = Kit::new(true);
    let line = handoff(kit.bucket.port(), SECRET);
    let said = kit.refused(&line, "s3://production");
    assert!(
        said.contains("on --bucket s3://wasmkeep-test-kit"),
        "{said}"
    );
    let line = handoff(kit.bucket.port(), "fedcba9876543210");
    let said = kit.refused(&line, BUCKET_URL);
    assert!(said.contains("is not the bucket of the test kit"), "{said}");
}

/// A node ends with the kit that started it, also when that was killed: it could meet
/// something else at the port later.
#[test]
fn a_node_ends_with_the_kit() {
    let kit = Kit::new(true);
    kit.deploy();
    let mut node = kit.node();
    drop(node.process.stdin.take());
    let started = Instant::now();
    while node.process.try_wait().unwrap().is_none() {
        assert!(started.elapsed().as_secs() < 10, "it goes on");
        std::thread::sleep(Duration::from_millis(10));
    }
}
