//! `wasmkeep serve --project` (docs/deploy/single-node.md): a project file
//! on one node without a bucket. Its rules, values, required names, front
//! and assets as a deployed version has them; what one node cannot do
//! refused; its data kept over a new version of the code, from a second process, and
//! from a start with a bucket, which refuses it (that last one against a real S3
//! API, skipped unless `WASMKEEP_TEST_S3_BUCKET` names a bucket).
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use support::request;

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

/// `cargo build --release --target wasm32-wasip2` in `dir`.
fn build(dir: &Path) {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(dir)
        .args(["build", "--release", "--quiet", "--target", "wasm32-wasip2"])
        .status()
        .unwrap();
    assert!(status.success(), "building {} failed", dir.display());
}

/// A class that writes down each run of its `init`: `GET` answers
/// `VERSION inits=N notes=N`, `POST` adds a note.
fn notes(version: &str) -> Vec<u8> {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("serve-project-{version}"));
    std::fs::create_dir_all(dir.join("src")).unwrap();
    std::fs::write(
        dir.join("Cargo.toml"),
        format!(
            "[package]\nname = \"notes\"\nversion = \"0.0.0\"\nedition = \"2024\"\n[workspace]\n\
             [lib]\ncrate-type = [\"cdylib\"]\n[dependencies]\nwasmkeep-sdk = {{ path = {:?} }}\n",
            repo().join("crates/wasmkeep-sdk").display().to_string()
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("src/lib.rs"),
        r#"use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, Value, storage};
struct Notes;
impl Actor for Notes {
    fn on_init() -> Result<(), String> {
        for sql in [
            "CREATE TABLE IF NOT EXISTS inits (id INTEGER PRIMARY KEY)",
            "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY)",
            "INSERT INTO inits DEFAULT VALUES",
        ] {
            storage::exec(sql, &[]).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}
fn count(table: &str) -> i64 {
    storage::query(&format!("SELECT count(*) AS n FROM {table}"), &[])
        .ok()
        .and_then(|r| r.get(0, "n").and_then(Value::as_i64))
        .unwrap_or(-1)
}
impl http::Guest for Notes {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        if matches!(request.method(), Method::Post)
            && storage::exec_durable("INSERT INTO notes DEFAULT VALUES", &[]).is_err()
        {
            return http::respond(out, 500, "text/plain", b"not saved");
        }
        let text = format!("VERSION inits={} notes={}", count("inits"), count("notes"));
        http::respond(out, 200, "text/plain", text.as_bytes());
    }
}
wasmkeep_sdk::export!(Notes);
"#
        .replace("VERSION", version),
    )
    .unwrap();
    build(&dir);
    std::fs::read(dir.join("target/wasm32-wasip2/release/notes.wasm")).unwrap()
}

/// `examples/todo-front`'s front and class, built.
fn todo() -> (Vec<u8>, Vec<u8>) {
    let front = prebuilt::guest("examples/todo-front/front", "todo_front");
    let todos = prebuilt::guest("examples/todo-front/todos", "todo_todos");
    (std::fs::read(front).unwrap(), std::fs::read(todos).unwrap())
}

const APP: &str = "[app]\ntenant = \"acme\"\nname = \"shop\"\n";

/// A `wasmkeep serve`, killed when dropped.
struct Node {
    child: Child,
    addr: SocketAddr,
    log: PathBuf,
}

impl Node {
    fn start(dir: &Path, args: &[&str]) -> Self {
        let log = dir.join(format!(
            "serve-{}.log",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file = std::fs::File::create(&log).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .current_dir(dir)
            .arg("serve")
            .args(args)
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        let addr = support::listening_on(&mut child, &log, Duration::from_secs(60));
        let node = Self { child, addr, log };
        let started = Instant::now();
        while request(addr, "GET", "/_wasmkeep/ready", "", "").is_none_or(|(s, _)| s != 200) {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "never ready: {}",
                node.log()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        node
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn get(&self, path: &str) -> (u16, String) {
        request(self.addr, "GET", path, "", "").unwrap()
    }

    fn post(&self, path: &str) -> (u16, String) {
        request(self.addr, "POST", path, "", "").unwrap()
    }

    /// SIGTERM, then its exit.
    fn stop(mut self) {
        let status = Command::new("kill")
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success());
        assert!(self.child.wait().unwrap().success(), "{}", self.log());
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

const LOCAL: &[&str] = &["--project", ".", "--listen", "127.0.0.1:0"];

fn write_private(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
}

#[test]
fn the_file_is_the_app_closed_by_default_with_values_from_the_flags() {
    let (front, todos) = todo();
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    std::fs::write(dir.join("front.wasm"), front).unwrap();
    std::fs::write(dir.join("todos.wasm"), todos).unwrap();
    std::fs::create_dir(dir.join("site")).unwrap();
    std::fs::write(dir.join("site/hello.txt"), "hello").unwrap();
    // A build that would fail, a [dev] port and `.env.local`: all of them are
    // for other commands. The token file inside the assets is never served.
    std::fs::write(
        dir.join("wasmkeep.toml"),
        format!(
            "{APP}[front]\ncomponent = \"front.wasm\"\nrequires = [\"TOKENS\"]\nbuild = \"exit \
             7\"\n[classes.todos]\ncomponent = \"todos.wasm\"\n[assets]\ndir = \"site\"\n\
             [dev]\nport = 1\n"
        ),
    )
    .unwrap();
    write_private(&dir.join(".env.local"), "TOKENS=alice:from-env-local\n");
    let token = "0123456789abcdef0123456789abcdef";
    write_private(&dir.join("site/tokens"), &format!("TOKENS=alice:{token}\n"));

    // Without its required value the front answers 503, as a deployed one.
    let node = Node::start(dir, LOCAL);
    assert_eq!(node.get("/api/todos").0, 503, "{}", node.log());
    assert!(
        node.log().contains(".env.local is for `wasmkeep dev`"),
        "{}",
        node.log()
    );
    node.stop();

    let args = [LOCAL, &["--front-env", "site/tokens"]].concat();
    let node = Node::start(dir, &args);
    let auth = format!("Authorization: Bearer {token}\r\n");
    let (status, body) = request(node.addr, "POST", "/api/todos", &auth, "milk").unwrap();
    assert_eq!(status, 201, "{body} {}", node.log());
    assert_eq!(node.get("/api/todos").0, 401);
    // No `access` in the file: internal.
    assert_eq!(node.get("/actor/todos/alice").0, 403);
    assert_eq!(node.get("/hello.txt"), (200, "hello".into()));
    let (status, body) = node.get("/tokens");
    assert!(status != 200 && !body.contains(token), "{status} {body}");
    // Under the app's own name.
    assert!(
        dir.join(".wasmkeep/data/state/acme/shop/actors/todos")
            .is_dir()
    );
    node.stop();
}

/// Copy and restart: the data stays, and `init` runs once for the new
/// version of the code, not at each start.
#[test]
fn a_new_version_keeps_the_data_and_runs_init_once() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    std::fs::write(
        dir.join("wasmkeep.toml"),
        format!("{APP}[classes.notes]\ncomponent = \"notes.wasm\"\naccess = \"open\"\n"),
    )
    .unwrap();
    let path = "/actor/notes/a";
    std::fs::write(dir.join("notes.wasm"), notes("v1")).unwrap();
    let node = Node::start(dir, LOCAL);
    assert_eq!(node.post(path), (200, "v1 inits=1 notes=1".into()));
    node.stop();
    let node = Node::start(dir, LOCAL);
    assert_eq!(node.get(path), (200, "v1 inits=1 notes=1".into()));
    node.stop();

    std::fs::write(dir.join("notes.wasm"), notes("v2")).unwrap();
    let node = Node::start(dir, LOCAL);
    assert_eq!(node.post(path), (200, "v2 inits=2 notes=2".into()));
    node.stop();
    let node = Node::start(dir, LOCAL);
    assert_eq!(node.get(path), (200, "v2 inits=2 notes=2".into()));
    drop(node);
}

/// Runs `wasmkeep serve` with `args` in `dir` until it gives up: what it said.
fn refused(dir: &Path, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .current_dir(dir)
        .arg("serve")
        .args(args)
        .output()
        .unwrap();
    assert!(!out.status.success(), "{args:?} started");
    let said = [out.stdout, out.stderr].concat();
    String::from_utf8_lossy(&said).into_owned()
}

/// A second process on a project's data directory waits a moment, and is refused.
#[test]
fn a_project_has_its_data_directory_for_itself() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    std::fs::write(
        dir.join("wasmkeep.toml"),
        format!("{APP}[classes.notes]\ncomponent = \"notes.wasm\"\naccess = \"open\"\n"),
    )
    .unwrap();
    std::fs::write(dir.join("notes.wasm"), notes("v1")).unwrap();
    let node = Node::start(dir, LOCAL);
    let said = refused(dir, LOCAL);
    assert!(said.contains("another process serves acme/shop"), "{said}");
    assert!(said.contains(".wasmkeep/data"), "{said}");
    assert_eq!(node.post("/actor/notes/a").1, "v1 inits=1 notes=1");
    node.stop();
    assert!(files(dir).keys().all(|path| {
        !path
            .strip_prefix(dir)
            .unwrap()
            .iter()
            .any(|part| part == "changes")
    }));
}

/// Every file under `dir`, with what it holds.
fn files(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut found = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            let body = std::fs::read(&path).unwrap();
            found.insert(path, body);
        }
    }
    found
}

/// The app deployed to a bucket, and the project's data directory given to a start with
/// it: refused, nothing there is touched, and the project goes on. With a directory of its
/// own the app begins empty, and from then on its data is in the bucket.
#[test]
fn a_bucket_takes_no_data_that_a_project_left() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let url = format!("s3://{bucket}/serve-project-{}-{now}", std::process::id());
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    std::fs::write(
        dir.join("wasmkeep.toml"),
        format!("{APP}[classes.notes]\ncomponent = \"notes.wasm\"\naccess = \"open\"\n"),
    )
    .unwrap();
    std::fs::write(dir.join("notes.wasm"), notes("v1")).unwrap();
    let node = Node::start(dir, LOCAL);
    node.post("/actor/notes/a");
    assert_eq!(node.post("/actor/notes/a").1, "v1 inits=1 notes=2");
    node.stop();

    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .current_dir(dir)
        .args(["deploy", "--bucket", &url])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cluster = |id: &str, data: &str| {
        let port = support::picked_port();
        let node = Node::start(
            dir,
            &[
                "--app",
                "acme/shop",
                "--bucket",
                &url,
                "--node-id",
                id,
                "--data-dir",
                data,
                "--listen",
                &port.to_string(),
                "--advertise",
                &format!("http://{port}"),
                "--cluster-plaintext",
                "accept",
            ],
        );
        assert_eq!(node.addr, port);
        node
    };
    let left = files(&dir.join(".wasmkeep/data/state"));
    let joins = [
        "--app",
        "acme/shop",
        "--bucket",
        &url,
        "--listen",
        "127.0.0.1:0",
    ];
    let id = ["--node-id", "first", "--advertise", "http://127.0.0.1:1"];
    let plain = ["--cluster-plaintext", "accept"];
    let said = refused(dir, &[&joins[..], &id, &plain].concat());
    for word in ["state/acme/shop", "no bucket", "--project", "--data-dir"] {
        assert!(said.contains(word), "{said}");
    }
    assert_eq!(files(&dir.join(".wasmkeep/data/state")), left);
    let node = Node::start(dir, LOCAL);
    assert_eq!(node.post("/actor/notes/a").1, "v1 inits=1 notes=3");
    node.stop();

    let first = cluster("first", "with-a-bucket");
    assert_eq!(first.post("/actor/notes/a").1, "v1 inits=1 notes=1");
    first.stop();
    let first = cluster("first", "with-a-bucket");
    assert_eq!(first.post("/actor/notes/a").1, "v1 inits=1 notes=2");
    first.stop();
    let second = cluster("second", "elsewhere");
    assert_eq!(second.get("/actor/notes/a").1, "v1 inits=1 notes=2");
    second.stop();
}

#[test]
fn what_this_mode_does_not_do_is_refused_before_it_starts() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let refused = |class: &str, args: &[&str]| {
        std::fs::write(
            dir.join("wasmkeep.toml"),
            format!("{APP}[classes.c]\ncomponent = \"c.wasm\"\n{class}\n"),
        )
        .unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .current_dir(dir)
            .arg("serve")
            .args(args)
            .args(["--listen", "127.0.0.1:0"])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{class} {args:?} started");
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    let project = &["--project", "."][..];
    for (class, word) in [
        ("expire-after-idle = \"7d\"", "expire-after-idle"),
        ("writes = \"peer-held\"", "peer-held"),
        ("acess = \"open\"", "unknown key"),
        // Not built, said with what to do.
        ("access = \"open\"", "runs no build"),
    ] {
        let err = refused(class, project);
        assert!(err.contains(word), "{class}: {err}");
    }
    for flags in [
        &["--bucket", "s3://b"][..],
        &["--actor", "c=c.wasm"],
        &["--access", "c=open"],
        &["--writes", "c=batched"],
    ] {
        let err = refused("", &[project, flags].concat());
        assert!(err.contains("cannot be used with"), "{flags:?}: {err}");
    }
    // Without the flag, a file in the directory is not picked up silently.
    let err = refused("", &[]);
    assert!(err.contains("--project PATH"), "{err}");
}
