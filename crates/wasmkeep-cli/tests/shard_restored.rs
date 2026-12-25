//! ADR 0058 with the binary: a shard of a map put back by `wasmkeep actor
//! restore`, nodes that are processes, the repository's sharded example and a
//! small S3 server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod support;

use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

const TOKEN: &str = "test-token";
const HALF: u64 = 1 << 63;

fn command(env: &S3) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command.envs(env.settings());
    command
}
fn wasmkeep(env: &S3, args: &[&str]) -> Output {
    command(env)
        .args(args)
        .args(["--bucket", "s3://live/prod"])
        .output()
        .unwrap()
}
fn text(output: &Output) -> String {
    format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}
fn component(class: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/sharded-kv");
    let root = root.join(class);
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(&root)
        .args(["build", "--release", "--locked"])
        .args(["--target", "wasm32-wasip2"])
        .status()
        .unwrap();
    assert!(status.success(), "building examples/sharded-kv/{class}");
    root.join(format!(
        "target/wasm32-wasip2/release/sharded_kv_{class}.wasm"
    ))
}

/// A node that is a process.
struct Node {
    process: Child,
    addr: std::net::SocketAddr,
    log: PathBuf,
}
impl Node {
    /// `SIGKILL`: it says nothing to anybody.
    fn kill(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
    fn ask(&self, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
        let admin = format!("Authorization: Bearer {TOKEN}\r\n");
        let path = format!("/actor/app/main/{path}");
        support::request(self.addr, method, &path, &admin, body)
    }
    /// Asked again while it answers `503`, or not at all.
    async fn until(&self, method: &str, path: &str, body: &str) -> String {
        let begun = Instant::now();
        loop {
            let last = self.ask(method, path, body);
            if let Some((200..=299, body)) = last {
                return body;
            }
            assert!(
                matches!(last, None | Some((409 | 503, _))) && begun.elapsed().as_secs() < 120,
                "{method} {path}: {last:?}\n{}",
                std::fs::read_to_string(&self.log).unwrap_or_default()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

struct Shop {
    live: std::sync::Arc<S3>,
    dir: tempfile::TempDir,
    kv: PathBuf,
}
impl Shop {
    async fn deployed() -> Self {
        Self::deployed_with(component("kv")).await
    }
    /// The example, its shards and keeper being this component.
    async fn deployed_with(kv: PathBuf) -> Self {
        let shop = Self {
            live: S3::start("live", "us-east-1").await,
            dir: tempfile::tempdir().unwrap(),
            kv,
        };
        shop.deploy(false);
        shop
    }
    /// Deploys, the map held or not.
    fn deploy(&self, held: bool) {
        let file = |name: &str, line: &str| {
            let path = self.dir.path().join(name);
            std::fs::write(&path, line).unwrap();
            path.display().to_string()
        };
        let env = file("app.env", &format!("ADMIN_TOKEN={TOKEN}\n"));
        // A deploy without a class's file keeps what the one before gave it.
        let hold = if held {
            "WASMKEEP_SHARD_HOLD=users\n"
        } else {
            ""
        };
        let hold = file("hold.env", hold);
        let mut args = vec!["deploy".to_owned(), "--app".into(), "acme/shop".into()];
        let kv = ("kv", self.kv.clone());
        let others = ["directory", "app"].map(|class| (class, component(class)));
        for (class, wasm) in others.into_iter().chain([kv]) {
            args.push("--actor".into());
            args.push(format!("{class}={}", wasm.display()));
        }
        args.push("--config".into());
        args.push(format!("app={env}"));
        args.push("--config".into());
        args.push(format!("kv={hold}"));
        if !held {
            args.extend(["--lift-hold".to_owned(), "kv".into()]);
        }
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let output = wasmkeep(&self.live, &args);
        assert!(output.status.success(), "{}", text(&output));
    }
    fn node(&self, id: &str) -> Node {
        let log = self.dir.path().join(format!("{id}.log"));
        for _ in 0..5 {
            let addr = support::picked_port();
            let mut node = Node {
                process: command(&self.live)
                    .args(["serve", "--app", "acme/shop", "--bucket", "s3://live/prod"])
                    .args(["--listen", &addr.to_string(), "--node-id", id])
                    .args(["--advertise", &format!("http://{addr}")])
                    .args(["--cluster-plaintext", "accept", "--blob-links", "node"])
                    .arg("--data-dir")
                    .arg(self.dir.path().join(id))
                    .stderr(std::fs::File::create(&log).unwrap())
                    .stdout(Stdio::null())
                    .env("RUST_LOG", "info")
                    .spawn()
                    .unwrap(),
                addr,
                log: log.clone(),
            };
            let started = Instant::now();
            loop {
                let text = std::fs::read_to_string(&log).unwrap_or_default();
                if text.contains(&format!("listening on http://{addr}")) {
                    return node;
                }
                if let Some(status) = node.process.try_wait().unwrap() {
                    assert!(text.contains("Address already in use"), "{status}: {text}");
                    break;
                }
                assert!(started.elapsed() < Duration::from_secs(120), "{text}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        panic!("no free port")
    }
    /// What the bucket has of an actor: asks no node.
    fn sql(&self, actor: &str, query: &str) -> String {
        text(&wasmkeep(
            &self.live,
            &["actor", "sql", "acme/shop", actor, query],
        ))
    }
    async fn seen(&self, actor: &str, query: &str, what: &str, within: u64) {
        let begun = Instant::now();
        loop {
            let last = self.sql(actor, query);
            if last.contains(what) {
                return;
            }
            assert!(
                begun.elapsed() < Duration::from_secs(within),
                "{actor}: no {what:?} in {last}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    /// `wasmkeep actor restore`, waited for: whether it says that it is done.
    fn restore(&self, actor: &str, moment: &str) {
        let output = command(&self.live)
            .args(["actor", "restore", actor, "--app", "acme/shop"])
            .args(["--bucket", "s3://live/prod", "--at", moment])
            .args(["--accept-lost-writes", "--accept-old-rows"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", text(&output));
    }
}
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Shard 0 is put back to a quiet moment before the split that gave half of it
/// away: it serves everything there, and has no alarm. The node that did it is
/// killed as soon as the command says that it is done, and nobody calls the
/// shard. It finds out by itself on the next node, and serves its half alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_put_back_finds_out_by_itself_though_its_node_is_killed() {
    let shop = Shop::deployed().await;
    let mut a = shop.node("a");
    a.until("POST", "admin/setup", "").await;
    for n in 0..8 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    a.until("POST", &format!("admin/split?lo=0&at={HALF}"), "")
        .await;
    let grants = "SELECT 'keeper: ' || state FROM wasmkeep_shard_grants";
    shop.seen("kv/users", grants, "keeper: ended", 60).await;
    let own = "SELECT 'own: ' || own FROM wasmkeep_shard_life";
    assert!(shop.sql("kv/users.0", own).contains(".0"), "never restored");

    shop.restore("kv/users.0", &before);
    a.kill();
    let ranges = "SELECT 'range: ' || hex(lo) || ' ' || state FROM wasmkeep_shard_ranges";
    let upper = "range: 8000000000000000 aside";
    let left = shop.sql("kv/users.0", ranges);
    assert!(
        left.contains("range: 0000000000000000 serving") && !left.contains(upper),
        "as at that moment: {left}"
    );

    let b = shop.node("b");
    shop.seen("kv/users.0", own, ".1", 90).await;
    shop.seen("kv/users.0", ranges, upper, 60).await;
    // Every key once, with what was written last.
    for n in 0..8 {
        assert_eq!(b.until("GET", &format!("kv/key-{n}"), "").await, "old");
    }
}

/// A split stands still before its commit, since what its target receives does
/// not reach the bucket, and its source is put back to before it. The keeper
/// knows by the host's word that another incarnation of the source calls, and
/// ends the grant: the map never changed, and the source serves all of it again.
/// Nobody repairs anything.
#[tokio::test(flavor = "multi_thread")]
async fn a_split_whose_source_is_put_back_before_the_commit_ends_by_itself() {
    let shop = Shop::deployed().await;
    let a = shop.node("a");
    a.until("POST", "admin/setup", "").await;
    for n in 0..8 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = now();
    tokio::time::sleep(Duration::from_secs(2)).await;

    let target = "prod/state/acme/shop/actors/kv/users.1/";
    shop.live.hold_puts(Some(target));
    let asking = tokio::task::spawn_blocking({
        let (addr, admin) = (a.addr, format!("Authorization: Bearer {TOKEN}\r\n"));
        let path = format!("/actor/app/main/admin/split?lo=0&at={HALF}");
        move || support::request(addr, "POST", &path, &admin, "")
    });
    let grant = "SELECT 'first: ' || state || ' ' || (version IS NULL) FROM wasmkeep_shard_grants WHERE op = 1";
    shop.seen("kv/users", grant, "first: granted 1", 30).await;

    shop.restore("kv/users.0", &before);
    shop.seen("kv/users", grant, "first: ended 1", 90).await;
    let _ = asking.await;
    shop.live.hold_puts(None);
    for n in 0..8 {
        assert_eq!(a.until("GET", &format!("kv/key-{n}"), "").await, "old");
    }
    let entries = "SELECT 'entries: ' || count(*) FROM wasmkeep_directory_entries";
    let map = shop.sql("directory/shard:users", entries);
    assert!(map.contains("entries: 1"), "the map never changed: {map}");
}

/// The shards and the keeper run the TypeScript SDK, which knows nothing of ADR
/// 0058, and the operator's calls the Rust one. One shard is put back to before a
/// split: the repair ends as before, the rows that the map gives another shard
/// aside, and the operator is told that nobody compared them. Then the class is
/// deployed as the Rust component: it serves the same rows, keeps those aside,
/// and changes the map.
///
/// Needs the TypeScript guest built (crates/wasmkeep-server/tests/guests/ts-fetch,
/// `npm ci && npm run build`); skipped otherwise, or failed with
/// `WASMKEEP_REQUIRE_LANGS=1`.
#[tokio::test(flavor = "multi_thread")]
async fn typescript_shards_are_repaired_as_before() {
    let kv = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../wasmkeep-server/tests/guests/ts-fetch/mapped_kv.wasm");
    if !kv.exists() {
        assert!(
            std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none(),
            "{} is not built",
            kv.display()
        );
        eprintln!("{} is not built; skipped", kv.display());
        return;
    }
    let mut shop = Shop::deployed_with(kv).await;
    let mut a = shop.node("a");
    a.until("POST", "admin/setup", "").await;
    for n in 0..16 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    a.until("POST", &format!("admin/split?lo=0&at={HALF}"), "")
        .await;
    let grants = "SELECT 'keeper: ' || state FROM wasmkeep_shard_grants";
    shop.seen("kv/users", grants, "keeper: ended", 60).await;
    for n in 0..16 {
        a.until("PUT", &format!("kv/key-{n}"), "new").await;
    }
    a.kill();
    shop.deploy(true);
    let b = shop.node("b");
    shop.restore("kv/users.0", &before);

    let begun = Instant::now();
    let check = loop {
        let last = b.ask("POST", "admin/check?highest=1", "");
        if let Some((409, text)) = &last
            && text.contains("two ")
        {
            break text.clone();
        }
        assert!(begun.elapsed().as_secs() < 90, "{last:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let told = "Not compared: the rows of kv/users.0 in 8000000000000000-max";
    assert!(check.contains(told), "{check}");
    let repaired = b.until("POST", "admin/repair?highest=1", "").await;
    assert!(repaired.contains("clean"), "{repaired}");
    let check = b.until("POST", "admin/check?highest=1", "").await;
    assert!(check.contains("aside 0 8000000000000000-max"), "{check}");
    assert!(check.contains(told), "{check}");
    let ranges = "SELECT 'range: ' || hex(lo) || ' ' || state FROM wasmkeep_shard_ranges";
    let upper = "range: 8000000000000000 aside";
    shop.seen("kv/users.0", ranges, upper, 60).await;
    // The hold lifted; the half that the other shard serves was not put back.
    shop.deploy(false);
    let mut rows = Vec::new();
    for n in 0..16 {
        let value = b.until("GET", &format!("kv/key-{n}"), "").await;
        assert!(["new", "old"].contains(&value.as_str()), "{value}");
        rows.push(value);
    }
    let new = rows.iter().filter(|value| *value == "new").count();
    assert!(new > 0 && new < 16, "{new}");

    shop.kv = component("kv");
    shop.deploy(false);
    // A table that only the Rust class makes.
    let own = "SELECT 'own: ' || own FROM wasmkeep_shard_life";
    let begun = Instant::now();
    while !shop.sql("kv/users.0", own).contains("own: ") {
        b.until("GET", "kv/key-0", "").await;
        b.until("GET", "kv?prefix=key", "").await;
        assert!(
            begun.elapsed().as_secs() < 90,
            "the class is still the old one"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    for (n, value) in rows.iter().enumerate() {
        assert_eq!(&b.until("GET", &format!("kv/key-{n}"), "").await, value);
    }
    shop.seen("kv/users.0", ranges, upper, 10).await;
    let check = b.until("POST", "admin/check?highest=1", "").await;
    assert!(check.contains("aside 0 8000000000000000-max"), "{check}");
    b.until("POST", &format!("admin/split?lo=0&at={}", HALF / 2), "")
        .await;
    let entries = "SELECT 'entries: ' || count(*) FROM wasmkeep_directory_entries";
    shop.seen("directory/shard:users", entries, "entries: 3", 60)
        .await;
    for (n, value) in rows.iter().enumerate() {
        assert_eq!(&b.until("GET", &format!("kv/key-{n}"), "").await, value);
    }
    shop.seen("kv/users.0", ranges, upper, 10).await;
}
