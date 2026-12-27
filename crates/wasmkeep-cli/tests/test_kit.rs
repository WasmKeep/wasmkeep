//! `wasmkeep test-kit` as a library of an SDK uses it, and what it stands on: a node with leases of a second on the kit's own bucket, on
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
        // EOF tells a node to die. Keep the pipe open until it refuses the
        // handoff, except when EOF itself is the input under test.
        if line.is_empty() {
            drop(child.stdin.take());
        } else if let Err(e) = child.stdin.as_mut().unwrap().write_all(line.as_bytes()) {
            // A wrong bucket is refused before the node reads the line.
            assert_ne!(bucket, BUCKET_URL);
            assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);
        }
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

/// A wrong bucket must be refused even if the kit already closed its pipe.
#[test]
fn a_wrong_bucket_is_refused_before_reading_the_handoff() {
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(["test-kit-node", "--app", "kit/app"])
        .args(["--bucket", "s3://production"])
        .args(["--node-id", "kit", "--cluster-plaintext", "accept"])
        .args(["--advertise", "http://127.0.0.1:8080"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let said = String::from_utf8(out.stderr).unwrap();
    assert!(
        said.contains("on --bucket s3://wasmkeep-test-kit"),
        "{said}"
    );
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

/// The kit, spoken to in lines.
struct App {
    process: Child,
    said: std::io::BufReader<std::process::ChildStdout>,
    addr: SocketAddr,
    dir: Option<tempfile::TempDir>,
}
impl Drop for App {
    fn drop(&mut self) {
        // The end of its input ends it, and its node.
        drop(self.process.stdin.take());
        let _ = self.process.wait();
    }
}
impl App {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self::write(dir.path());
        let mut app = Self::of(dir.path());
        app.dir = Some(dir);
        app
    }

    /// The test actor's project.
    fn write(dir: &std::path::Path) {
        let wasm = prebuilt::guest(
            "crates/wasmkeep-server/tests/guests/test-actor",
            "test_actor",
        );
        std::fs::copy(wasm, dir.join("app.wasm")).unwrap();
        let project = "[app]\ntenant = \"acme\"\nname = \"shop\"\n\n[classes.t]\n\
                       component = \"app.wasm\"\naccess = \"open\"\nrequires = [\"KEY\"]\n";
        std::fs::write(dir.join("wasmkeep.toml"), project).unwrap();
        let values = dir.join(".env.local");
        std::fs::write(&values, "KEY=local\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let ours = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(&values, ours).unwrap();
        }
    }

    fn of(dir: &std::path::Path) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["test-kit", "--project"])
            .arg(dir)
            // Another bucket, which nothing of it may use.
            .env("AWS_ENDPOINT", "http://127.0.0.1:1")
            .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let said = std::io::BufReader::new(process.stdout.take().unwrap());
        let mut app = Self {
            process,
            said,
            addr: ([127, 0, 0, 1], 1).into(),
            dir: None,
        };
        let ready = app.line();
        assert_eq!(ready["ready"]["app"], "acme/shop");
        let url = ready["ready"]["url"].as_str().unwrap();
        app.addr = url.strip_prefix("http://").unwrap().parse().unwrap();
        app
    }

    fn line(&mut self) -> serde_json::Value {
        use std::io::BufRead as _;
        let mut line = String::new();
        self.said.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line:?}"))
    }

    fn ask(&mut self, line: &str) -> serde_json::Value {
        writeln!(self.process.stdin.as_ref().unwrap(), "{line}").unwrap();
        self.line()
    }

    fn ok(&mut self, line: &str) -> serde_json::Value {
        let mut said = self.ask(line);
        assert!(said["error"].is_null(), "{line}: {said}");
        said["ok"].take()
    }

    /// Stops the node for two seconds, and waits until it noticed.
    #[cfg(unix)]
    fn stand_still(&mut self) {
        let before = self.ok(r#"{"do":"status"}"#)["stalls"].take();
        let kit = self.process.id().to_string();
        let node = Command::new("pgrep").args(["-P", &kit]).output().unwrap();
        let node = String::from_utf8(node.stdout).unwrap();
        let signal = |name: &str| {
            let done = Command::new("kill").args([name, node.trim()]).status();
            assert!(done.unwrap().success(), "{name} {node:?}");
        };
        signal("-STOP");
        std::thread::sleep(Duration::from_secs(2));
        signal("-CONT");
        let started = Instant::now();
        while self.ok(r#"{"do":"status"}"#)["stalls"] == before {
            assert!(started.elapsed().as_secs() < 10, "it was not noticed");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn post(&self) -> Option<(u16, String)> {
        let answer = support::request(self.addr, "POST", PATH, "", "");
        answer.map(|(status, body)| (status, body.trim().to_owned()))
    }

    fn has(&self) -> String {
        let (status, body) = support::request(self.addr, "GET", PATH, "", "").unwrap();
        assert_eq!(status, 200, "{body}");
        body.trim().to_owned()
    }
}

/// The app of a project file: one address through every death; a request that comes while
/// a node is dead waits; what was saved is there, and what was not is not.
#[test]
fn an_app_goes_on_through_the_deaths_of_its_nodes() {
    let mut app = App::start();
    assert_eq!(app.post(), Some((200, "1".into())));
    let armed = app.ok(r#"{"do":"die","at":"before-save","actor":"t/x"}"#);
    assert_eq!(armed["armed"]["actor"], "t/x");
    // Another actor's write does not spring it.
    let other = support::request(app.addr, "POST", "/actor/t/y/durable", "", "");
    assert_eq!(other.unwrap().0, 200);
    assert_eq!(app.post(), None);
    assert_eq!(
        app.has(),
        "1",
        "at the next node, without a wait of the test's"
    );
    app.ok(r#"{"do":"die","at":"after-save","actor":"t/x","disk":"kept"}"#);
    assert_eq!(app.post(), None);
    assert_eq!(app.has(), "2");
    app.ok(r#"{"do":"die","at":"now"}"#);
    assert_eq!(app.post(), Some((200, "3".into())));
    app.ok(r#"{"do":"die","at":"after-save","actor":"t/x"}"#);
    let status = app.ok(r#"{"do":"disarm"}"#);
    assert!(status["armed"].is_null());
    assert_eq!(app.post(), Some((200, "4".into())));
    let status = app.ok(r#"{"do":"status"}"#);
    let deaths: Vec<_> = status["deaths"].as_array().unwrap().iter().collect();
    let at = |i: usize| (deaths[i]["at"].as_str(), deaths[i]["disk"].as_str());
    assert_eq!(deaths.len(), 3, "{status}");
    assert_eq!(at(0), (Some("before-save"), Some("empty")));
    assert_eq!(at(1), (Some("after-save"), Some("kept")));
    assert_eq!(at(2), (Some("now"), Some("empty")));
    assert!(
        app.dir
            .as_ref()
            .unwrap()
            .path()
            .join(".wasmkeep/test-kit/cache")
            .is_dir()
    );

    // What is asked wrongly is answered, and the kit goes on.
    for (asked, why) in [
        ("x", "not a line of JSON"),
        ("{}", "no such request"),
        (r#"{"do":"die","at":"noon","actor":"t/x"}"#, "`at` is"),
        (
            r#"{"do":"die","at":"after-save","actor":"t"}"#,
            "CLASS/NAME",
        ),
        (
            r#"{"do":"die","at":"after-save","actor":"orders/x"}"#,
            "no class orders in",
        ),
        (r#"{"do":"die","at":"now","disk":"full"}"#, "`disk` is"),
    ] {
        let said = app.ask(asked);
        let said = said["error"].as_str().unwrap_or_default();
        assert!(said.contains(why), "{asked}: {said}");
    }
    app.ok(r#"{"do":"die","at":"after-save","actor":"t/x"}"#);
    let twice = app.ask(r#"{"do":"die","at":"after-save","actor":"t/x"}"#);
    assert!(twice["error"].as_str().unwrap().contains("one at a time"));
    assert!(app.ok(r#"{"do":"stop"}"#).is_null());
    assert!(app.process.wait().unwrap().success());
}

/// A machine that stands still for longer than a lease is told apart from the app's
/// faults: the node is stopped for two seconds, as a busy one can be.
#[cfg(unix)]
#[test]
fn a_stall_is_counted() {
    let mut app = App::start();
    assert_eq!(app.post(), Some((200, "1".into())));
    assert_eq!(app.ok(r#"{"do":"status"}"#)["stalls"], 0);
    app.stand_still();
    let started = Instant::now();
    // It goes on by itself.
    while app.post().is_none_or(|(status, _)| status != 200) {
        assert!(started.elapsed().as_secs() < 20);
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A test that is run for each death that can come: each case begins with the app as it
/// was deployed; one that fails says where the node died; one that the machine spoiled is
/// run again.
#[cfg(unix)]
#[test]
fn a_test_is_run_for_each_death() {
    let mut app = App::start();
    let run = |app: &App| {
        // Sent until it is answered: a write that was kept is counted twice.
        while app.post().is_none() {}
        app.has()
    };
    assert_eq!(
        app.post(),
        Some((200, "1".into())),
        "not there any more later"
    );
    let first = app.ok(r#"{"do":"case"}"#);
    assert_eq!(first["case"]["number"], 0);
    assert_eq!(run(&app), "1");
    let second = app.ok(r#"{"do":"case"}"#);
    assert_eq!(second["case"]["number"], 0);
    assert_eq!(run(&app), "1");
    let mut seen = Vec::new();
    let end = loop {
        let said = app.ok(r#"{"do":"case"}"#);
        if said["case"].is_null() {
            break said;
        }
        let case = &said["case"];
        assert_eq!(case["actor"], "t/x", "{said}");
        let at = case["at"].as_str().unwrap().to_owned();
        seen.push((at, case["save"].as_u64().unwrap(), run(&app)));
    };
    // Its tables, and the write; or both in one.
    let writes = end["deaths"].as_u64().unwrap() / 2;
    assert_eq!(seen.len() as u64, 2 * writes, "{seen:?}");
    let kept = |at: &str| {
        (
            at.to_owned(),
            writes,
            if at == "after-save" { "2" } else { "1" }.into(),
        )
    };
    assert_eq!(
        seen[seen.len() - 2..],
        [kept("before-save"), kept("after-save")]
    );

    // One that fails.
    for _ in 0..3 {
        app.ok(r#"{"do":"case"}"#);
        run(&app);
    }
    let said = app.ok(r#"{"do":"case","failed":true}"#);
    let why = said["failed"].as_str().unwrap();
    assert!(why.starts_with("the node died before save 1 of "), "{why}");
    assert!(why.ends_with(" was in the bucket, one of t/x"), "{why}");

    // One that fails while the machine stood still: the same again, and at last it says so.
    let case = app.ok(r#"{"do":"case"}"#);
    assert_eq!(case["case"]["number"], 0);
    let mut said = case;
    for again in [true, true, false] {
        app.stand_still();
        said = app.ok(r#"{"do":"case","failed":true}"#);
        assert_eq!(said["case"]["again"] == true, again, "{said}");
    }
    let why = said["says"].as_str().unwrap();
    assert!(why.starts_with("this machine stood still"), "{why}");

    // One that saves otherwise the second time, and one whose death does not come.
    app.ok(r#"{"do":"case"}"#);
    run(&app);
    app.ok(r#"{"do":"case"}"#);
    run(&app);
    run(&app);
    let said = app.ok(r#"{"do":"case"}"#);
    let why = said["says"].as_str().unwrap();
    assert!(why.contains("[t/x], and then [t/x, t/x]"), "{why}");
    for _ in 0..2 {
        app.ok(r#"{"do":"case"}"#);
        run(&app);
    }
    let armed = app.ok(r#"{"do":"case"}"#);
    assert_eq!(armed["case"]["save"], 1);
    let said = app.ok(r#"{"do":"case"}"#);
    let why = said["says"].as_str().unwrap();
    assert!(why.starts_with("a save did not come"), "{why}");
}

/// A name that the project requires and nobody gives is said before anything is built:
/// the app would answer 503. One that the test gives reaches the app.
#[test]
fn a_required_value_is_given_or_missed_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let wasm = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/test-actor",
        "test_actor",
    );
    std::fs::copy(wasm, dir.path().join("app.wasm")).unwrap();
    let project = "[app]\ntenant = \"acme\"\nname = \"shop\"\n\n[classes.t]\n\
                   component = \"app.wasm\"\naccess = \"open\"\nrequires = [\"A\", \"B\"]\n";
    std::fs::write(dir.path().join("wasmkeep.toml"), project).unwrap();
    let run = |values: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["test-kit", "--project"])
            .arg(dir.path())
            .args(values)
            // Its input ends at once: one that starts ends by itself.
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    let missed = run(&["--value=A=1"]);
    assert!(!missed.status.success());
    let said = String::from_utf8(missed.stderr).unwrap();
    assert!(
        said.contains("class t requires B, which has no value here"),
        "{said}"
    );
    assert!(!said.contains("is current"), "{said}");
    let started = run(&["--value=A=1", "--value=B=x=y"]);
    assert!(started.status.success(), "{started:?}");
    let said = String::from_utf8(started.stdout).unwrap();
    assert!(said.starts_with("{\"ready\":"), "{said}");
}

/// Two tests of one project at once, as `cargo test` runs them: a component is not read
/// while the other's build writes it, and what a killed kit left goes with the next.
#[test]
fn two_tests_of_a_project_build_one_after_the_other() {
    let dir = tempfile::tempdir().unwrap();
    let wasm = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/test-actor",
        "test_actor",
    );
    std::fs::copy(wasm, dir.path().join("whole.wasm")).unwrap();
    // One that finds another at work fails.
    let project = "[app]\ntenant = \"acme\"\nname = \"shop\"\n\n[classes.t]\n\
                   component = \"app.wasm\"\naccess = \"open\"\n\
                   build = \"mkdir busy && sleep 0.4 && cp whole.wasm app.wasm && rmdir busy\"\n";
    std::fs::write(dir.path().join("wasmkeep.toml"), project).unwrap();
    let home = dir.path().join(".wasmkeep/test-kit");
    let left = home.join("run-left");
    std::fs::create_dir_all(&left).unwrap();
    std::fs::write(left.join("alive"), "").unwrap();
    std::fs::write(left.join("values.env"), "TOKEN=x\n").unwrap();
    std::thread::scope(|s| {
        for wait in [0, 200, 300] {
            let (dir, left) = (dir.path(), &left);
            s.spawn(move || {
                std::thread::sleep(Duration::from_millis(wait));
                let app = App::of(dir);
                assert!(!left.exists());
                assert_eq!(app.post(), Some((200, "1".into())), "its own app");
            });
        }
    });
    let runs = std::fs::read_dir(home).unwrap().flatten();
    let runs = runs.filter(|e| e.file_name().to_string_lossy().starts_with("run-"));
    assert_eq!(runs.count(), 0);
}

/// An actor that deletes itself, durably: a save like another, before and after which the
/// node can die.
#[test]
fn the_delete_of_an_actor_is_a_save() {
    let mut app = App::start();
    for (at, left) in [("before-save", "1"), ("after-save", "0")] {
        app.ok(r#"{"do":"case"}"#);
        assert_eq!(app.post(), Some((200, "1".into())));
        app.ok(&format!(r#"{{"do":"die","at":"{at}","actor":"t/x"}}"#));
        let path = "/actor/t/x/delete-durable";
        assert_eq!(
            support::request(app.addr, "POST", path, "", ""),
            None,
            "{at}"
        );
        assert_eq!(app.has(), left, "{at}");
        app.ok(r#"{"do":"case","failed":true}"#);
    }
}
