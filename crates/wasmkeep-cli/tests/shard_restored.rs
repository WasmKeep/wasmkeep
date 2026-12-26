//! ADR 0058 with the binary: a shard of a map put back by `wasmkeep actor
//! restore`, nodes that are processes, the repository's sharded example and a
//! small S3 server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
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
    let example = format!("examples/sharded-kv/{class}");
    prebuilt::guest(&example, &format!("sharded_kv_{class}"))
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
    /// A class `driver` besides: what an operator does that the example does not.
    driver: Option<PathBuf>,
    /// How many shards `admin/setup` begins with.
    shards: u32,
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
            driver: None,
            shards: 1,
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
        let env = file(
            "app.env",
            &format!("ADMIN_TOKEN={TOKEN}\nSHARDS={}\n", self.shards),
        );
        // A deploy without a class's file keeps what the one before gave it.
        let hold = if held {
            "WASMKEEP_SHARD_HOLD=users\n"
        } else {
            ""
        };
        let hold = file("hold.env", hold);
        let mut args = vec!["deploy".to_owned(), "--app".into(), "acme/shop".into()];
        let kv = ("kv", self.kv.clone());
        let others = ["directory", "operator", "app"].map(|class| (class, component(class)));
        let driver = self.driver.clone().map(|wasm| ("driver", wasm));
        let fixed = self.driver.clone().map(|wasm| ("fixed", wasm));
        for (class, wasm) in others.into_iter().chain([kv]).chain(driver).chain(fixed) {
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
    // No version of before comes again: the shard counts on from the clock.
    let mut versions = Vec::new();
    for n in 0..8 {
        let version = b.until("PUT", &format!("kv/key-{n}"), "new").await;
        versions.push(version.trim().parse::<u64>().unwrap());
    }
    let (back, other): (Vec<u64>, Vec<u64>) = versions.iter().copied().partition(|v| *v > 1 << 50);
    assert!(!back.is_empty() && !other.is_empty(), "{versions:?}");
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

/// The shards and the keeper run a released TypeScript SDK, and the operator is the
/// component of today. One shard is put back to before a split: the operator says what to
/// do and repairs the map, the rows that the map gives another shard aside, and it is told
/// that nobody compared them. Then the class is deployed as the Rust component: it serves
/// the same rows, keeps those aside, and changes the map.
///
/// Needs the TypeScript guests built (crates/wasmkeep-server/tests/guests/ts-released,
/// `npm ci && npm run build`); skipped otherwise, or failed with
/// `WASMKEEP_REQUIRE_LANGS=1`.
async fn repaired_by_the_operator(version: &str) {
    let kv = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../wasmkeep-server/tests/guests/ts-released/mapped-{version}.wasm"
    ));
    if !skips::is_built(&kv) {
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

#[tokio::test(flavor = "multi_thread")]
async fn typescript_shards_of_0_19_are_repaired_by_the_operator() {
    repaired_by_the_operator("0.19.0").await;
}
#[tokio::test(flavor = "multi_thread")]
async fn typescript_shards_of_0_20_are_repaired_by_the_operator() {
    repaired_by_the_operator("0.20.2").await;
}

/// The operator reads the parts of a map several at once, and one that does not
/// answer costs a call little: a shard that was put back a moment ago, which answers
/// nobody for about 31 s, and those of a node that was killed. The call says `silent`,
/// or it fails, before the time of an event is over; then it is clean again.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_does_not_answer_is_said_soon() {
    let shop = Shop::deployed().await;
    let mut a = shop.node("a");
    a.until("POST", "admin/setup", "").await;
    for n in 0..8 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    a.until("POST", &format!("admin/split?lo=0&at={HALF}"), "")
        .await;
    let grants = "SELECT 'keeper: ' || state FROM wasmkeep_shard_grants";
    shop.seen("kv/users", grants, "keeper: ended", 60).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let quiet = now();
    tokio::time::sleep(Duration::from_secs(3)).await;
    shop.restore("kv/users.1", &quiet);

    // Until it is clean: how long the longest call took, and what was said.
    let watch = |node: &Node| {
        let mut said = std::collections::BTreeMap::<String, u32>::new();
        let (begun, mut most) = (Instant::now(), Duration::ZERO);
        loop {
            let asked = Instant::now();
            let last = node.ask("POST", "admin/check?highest=1", "");
            most = most.max(asked.elapsed());
            let text = last.as_ref().map_or("no answer".to_owned(), |(s, t)| {
                format!("{s} {}", t.lines().next().unwrap_or_default())
            });
            *said.entry(text).or_default() += 1;
            if matches!(last, Some((200, _))) {
                break;
            }
            assert!(begun.elapsed().as_secs() < 120, "{said:?}");
            std::thread::sleep(Duration::from_millis(500));
        }
        eprintln!(
            "clean after {:?}, longest call {most:?}: {said:#?}",
            begun.elapsed()
        );
        (most, said)
    };
    let (most, said) = tokio::task::block_in_place(|| watch(&a));
    assert!(said.contains_key("409 silent 1"), "{said:?}");
    assert!(most < Duration::from_secs(10), "{most:?}");

    // Another node; the parts are where they were, and that one is killed.
    let b = shop.node("b");
    a.kill();
    let (most, _) = tokio::task::block_in_place(|| watch(&b));
    assert!(most < Duration::from_secs(30), "{most:?}");
}

/// A row of a shard, by its key: its version and its value.
type Rows = std::collections::BTreeMap<String, (i64, String)>;
impl Shop {
    /// `wasmkeep actor export` of a shard: the rows of the ranges that are (or are
    /// not) aside, as anybody can read them in the exported file.
    fn exported(&self, shard: &str, aside: bool) -> Rows {
        let file = self.dir.path().join("exported.db");
        let _ = std::fs::remove_file(&file);
        let args = ["actor", "export", "acme/shop", shard, "--output"];
        let args = [&args[..], &[file.to_str().unwrap()]].concat();
        let output = wasmkeep(&self.live, &args);
        assert!(output.status.success(), "{}", text(&output));
        let db = rusqlite::Connection::open(&file).unwrap();
        let mut rows = db
            .prepare(
                "SELECT key, version, value FROM wasmkeep_shard_kv k WHERE ?1 = EXISTS (
                   SELECT 1 FROM wasmkeep_shard_ranges r WHERE r.state = 'aside'
                   AND k.point >= r.lo AND (r.hi IS NULL OR k.point < r.hi))",
            )
            .unwrap();
        let text = |r: &rusqlite::Row<'_>, i| {
            let bytes: Vec<u8> = r.get(i).unwrap();
            String::from_utf8(bytes).unwrap()
        };
        rows.query_map([aside], |r| Ok((text(r, 0), (r.get(1)?, text(r, 2)))))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }
}

/// The whole way back for rows that a repair left behind, as the notes of 0.19.2
/// describe it: the shard that keeps them aside is exported, the rows are in the file
/// beside those that it serves, and are written again through the map; then the range
/// is cleared as `advice` says, and `check` is clean without it.
#[tokio::test(flavor = "multi_thread")]
async fn rows_left_aside_are_exported_and_written_again() {
    const QUARTER: u64 = 1 << 62;
    let mut shop = Shop::deployed().await;
    let driver = prebuilt::guest("crates/wasmkeep-sdk/tests/shard-guest", "shard_guest");
    shop.driver = Some(driver);
    shop.deploy(false);
    let mut a = shop.node("a");
    let half = format!("{HALF:016X}");
    a.until("POST", "admin/setup", "").await;
    a.until("POST", &format!("admin/split?lo=0&at={HALF}"), "")
        .await;
    let grants = "SELECT 'ended: ' || count(*) FROM wasmkeep_shard_grants WHERE state = 'ended'";
    shop.seen("kv/users", grants, "ended: 1", 60).await;
    for n in 0..40 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Shard 1 receives the quarter below its own, and clients go on writing.
    a.until("POST", &format!("admin/split?lo=0&at={QUARTER}"), "")
        .await;
    shop.seen("kv/users", grants, "ended: 2", 60).await;
    a.until("POST", &format!("admin/merge?lo={QUARTER}&keep=right"), "")
        .await;
    shop.seen("kv/users", grants, "ended: 3", 60).await;
    for n in 0..60 {
        a.until("PUT", &format!("kv/key-{n}"), "new").await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    a.kill();
    shop.deploy(true);
    let b = shop.node("b");
    shop.restore("kv/users.0", &before);
    shop.restore("directory/shard:users", &before);

    // The map gives the quarter to shard 0 again, whose rows there are the old ones.
    let driver = |path: String| {
        let admin = format!("Authorization: Bearer {TOKEN}\r\n");
        support::request(
            b.addr,
            "GET",
            &format!("/actor/driver/d/test/{path}"),
            &admin,
            "",
        )
    };
    let begun = Instant::now();
    loop {
        let last = driver("accept/2".into());
        if matches!(last, Some((200, _))) {
            break;
        }
        assert!(begun.elapsed().as_secs() < 120, "{last:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    shop.deploy(false);
    let quarter = "aside 1 4000000000000000-8000000000000000";
    let ranges = "SELECT 'range: ' || hex(lo) || ' ' || hex(hi) || ' ' || state FROM wasmkeep_shard_ranges WHERE hi IS NOT NULL";
    let aside = format!("range: 4000000000000000 {half} aside");
    shop.seen("kv/users.1", ranges, &aside, 60).await;

    let left = shop.exported("kv/users.1", true);
    let own = shop.exported("kv/users.1", false);
    assert!(left.len() > 4 && own.len() > 4, "{left:?} {own:?}");
    assert!(left.keys().all(|k| !own.contains_key(k)));
    assert!(left.values().all(|(_, value)| value == "new"));
    // They are what no client reads: older ones, or none.
    let point = |k: &str| k.trim_start_matches("key-").parse::<u32>().unwrap();
    let (older, gone): (Vec<_>, Vec<_>) = left.keys().partition(|k| point(k) < 40);
    assert!(older.len() > 1 && gone.len() > 1, "{left:?}");
    for k in &older {
        assert_eq!(b.until("GET", &format!("kv/{k}"), "").await, "old");
    }
    for k in &gone {
        assert_eq!(b.ask("GET", &format!("kv/{k}"), "").unwrap().0, 404, "{k}");
    }
    // Since then the app wrote one of those keys, and deleted another.
    let (mine, deleted) = (older[0].clone(), older[1].clone());
    b.until("PUT", &format!("kv/{mine}"), "mine").await;
    let gone = driver(format!("delete/{deleted}"));
    assert!(matches!(gone, Some((200, _))), "{gone:?}");
    let count = format!(
        "SELECT 'rows: ' || count(*) FROM wasmkeep_shard_kv WHERE CAST(key AS TEXT) = '{deleted}'"
    );
    shop.seen("kv/users.0", &count, "rows: 0", 60).await;

    let served = shop.exported("kv/users.0", false);
    assert_eq!(served[&mine].1, "mine");
    let mut again = 0;
    for (key, (_, value)) in &left {
        let differs = served.get(key).is_none_or(|(_, there)| there != value);
        if differs && *key != mine && *key != deleted {
            b.until("PUT", &format!("kv/{key}"), value).await;
            again += 1;
        }
    }
    assert_eq!(again, left.len() - 2, "all of them had older rows, or none");

    // Cleared as the advice writes it out: held, and with its very words.
    shop.deploy(true);
    let begun = Instant::now();
    let advice = loop {
        let last = b.ask("POST", "admin/check?highest=2", "");
        if let Some((200, text)) = &last
            && text.contains(quarter)
            && !text.contains("not-held")
            && text.contains("rows: ")
        {
            break text.clone();
        }
        assert!(begun.elapsed().as_secs() < 90, "{last:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let call = advice.split("Admin::clear_aside(").nth(1).expect(&advice);
    let call = call.split(".into()").next().unwrap();
    let word = |c: char| !(c.is_ascii_hexdigit() || c == '.');
    let parts: Vec<_> = call
        .replace("AsideHow::Drop", "")
        .replace("rows:", "")
        .replace("of:", "")
        .split(word)
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect();
    assert_eq!(parts.len(), 5, "{advice}");
    let cleared = driver(format!("drop/{}", parts.join("/")));
    assert!(matches!(cleared, Some((200, _))), "{cleared:?}: {advice}");
    let check = b.until("POST", "admin/check?highest=2", "").await;
    assert!(
        !check.contains("aside") && check.contains("clean"),
        "{check}"
    );
    shop.deploy(false);
    for key in left.keys().filter(|k| **k != deleted) {
        let want = if *key == mine { "mine" } else { "new" };
        assert_eq!(
            b.until("GET", &format!("kv/{key}"), "").await,
            want,
            "{key}"
        );
    }
    let last = b.ask("GET", &format!("kv/{deleted}"), "").unwrap();
    assert_eq!(last.0, 404, "deleted since, and not written again");
}

/// The key-value store of one actor, put back by `wasmkeep actor restore`: a client that
/// read a version before that cannot write with it over a value that it never saw. The
/// store counts on from the clock, and by one again afterwards. One that nobody put back
/// counts by one all along, also on another node.
#[tokio::test(flavor = "multi_thread")]
async fn the_store_of_one_actor_gives_no_version_again_after_a_restore() {
    let mut shop = Shop::deployed().await;
    shop.driver = Some(prebuilt::guest(
        "crates/wasmkeep-sdk/tests/shard-guest",
        "shard_guest",
    ));
    shop.deploy(false);
    let mut node = shop.node("a");
    // A write, until the store answers.
    let put = |node: &Node, of: &str| {
        let begun = Instant::now();
        loop {
            let path = format!("/actor/driver/d/test/store/{of}");
            let admin = format!("Authorization: Bearer {TOKEN}\r\n");
            let last = support::request(node.addr, "GET", &path, &admin, "");
            if let Some((200, said)) = &last {
                return said.trim().to_owned();
            }
            assert!(begun.elapsed().as_secs() < 120, "{of}: {last:?}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    for n in 1..=3 {
        assert_eq!(put(&node, &format!("key/value-{n}")), n.to_string());
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Another node: it counts on.
    node.kill();
    let node = shop.node("b");
    assert_eq!(put(&node, "key/value-4"), "4");
    let seen = put(&node, "key/value-5");
    assert_eq!(seen, "5");

    shop.restore("fixed/shard-0", &before);
    // The app's own transaction around the first writes is rolled back, and with it all
    // that the store has noted.
    assert_eq!(put(&node, "key/undone/rolled-back"), "rolled back");
    let first: u64 = put(&node, "key/later-1").parse().unwrap();
    let second: u64 = put(&node, "key/later-2").parse().unwrap();
    let end = put(
        &node,
        &format!("key/from what was seen/{seen}").replace(' ', "-"),
    );
    assert_eq!(
        end, "conflict",
        "written over {second}, which nobody showed it"
    );
    assert!(first > 1 << 50 && second == first + 1, "{first} {second}");
    // Its own version holds.
    let next = put(&node, &format!("key/mine/{second}"));
    assert_eq!(next, (second + 1).to_string());
}

/// The whole app put back from a backup: the command names the map, and says that it
/// serves nothing until it is repaired. So it is, though no change was under way: held
/// and repaired, it serves every row of the backup.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_of_the_whole_app_names_its_map_which_waits_for_the_repair() {
    let mut shop = Shop::deployed().await;
    shop.shards = 3;
    shop.deploy(false);
    let mut a = shop.node("a");
    a.until("POST", "admin/setup", "").await;
    for n in 0..8 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    let backup = |args: &[&str]| {
        let app = ["--app", "acme/shop"];
        wasmkeep(&shop.live, &[&["backup"], args, &app].concat())
    };
    let made = backup(&["create", "--to", "s3://live/archive"]);
    assert!(made.status.success(), "{}", text(&made));
    a.until("PUT", "kv/key-0", "new").await;
    a.kill();

    // Until the killed node's lease has run out.
    let from = ["restore", "--from", "s3://live/archive"];
    let restore = [&from[..], &["--in-place", "--deploy", "keep"]].concat();
    let begun = Instant::now();
    let restored = loop {
        let restored = backup(&restore);
        if restored.status.success() {
            break text(&restored);
        }
        assert!(begun.elapsed().as_secs() < 90, "{}", text(&restored));
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let named: Vec<&str> = restored.lines().filter(|l| l.starts_with("  ")).collect();
    assert_eq!(named, ["  kv/users, highest shard number 2"], "{restored}");
    assert!(!restored.contains("Could not tell"), "{restored}");

    let b = shop.node("b");
    let begun = Instant::now();
    while begun.elapsed() < Duration::from_secs(5) {
        for n in 0..8 {
            let answer = b.ask("GET", &format!("kv/key-{n}"), "");
            assert!(!matches!(answer, Some((200, _))), "{answer:?}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    shop.deploy(true);
    let repaired = b.until("POST", "admin/repair?highest=2", "").await;
    assert!(repaired.contains("clean"), "{repaired}");
    shop.deploy(false);
    for n in 0..8 {
        assert_eq!(b.until("GET", &format!("kv/key-{n}"), "").await, "old");
    }
}

/// The same, and the shards and the keeper had run the released SDK 0.18.7, in
/// TypeScript, when the backup was made: none of them has stored who it is. The classes
/// of today run after the restore. That it is a restored one each part has from the count
/// of its host alone: without it, it takes itself for new, and serves the backup's rows
/// before anybody has looked at the map.
#[tokio::test(flavor = "multi_thread")]
async fn typescript_shards_of_0_18_wait_after_a_restore_of_the_whole_app() {
    let old = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../wasmkeep-server/tests/guests/ts-released/mapped-0.18.7.wasm");
    if !skips::is_built(&old) {
        return;
    }
    let mut shop = Shop::deployed_with(old).await;
    shop.shards = 3;
    shop.deploy(false);
    let mut a = shop.node("a");
    a.until("POST", "admin/setup", "").await;
    for n in 0..12 {
        a.until("PUT", &format!("kv/key-{n}"), "old").await;
    }
    let backup = |shop: &Shop, args: &[&str]| {
        let app = ["--app", "acme/shop"];
        wasmkeep(&shop.live, &[&["backup"], args, &app].concat())
    };
    let made = backup(&shop, &["create", "--to", "s3://live/archive"]);
    assert!(made.status.success(), "{}", text(&made));
    a.until("PUT", "kv/key-0", "new").await;
    a.kill();
    let own = "SELECT name FROM sqlite_master WHERE name = 'wasmkeep_shard_life'";
    let stored = shop.sql("kv/users.0", own);
    assert!(!stored.contains("wasmkeep_shard_life"), "{stored}");

    // Until the killed node's lease has run out.
    let from = ["restore", "--from", "s3://live/archive"];
    let restore = [&from[..], &["--in-place", "--deploy", "keep"]].concat();
    let begun = Instant::now();
    loop {
        let restored = backup(&shop, &restore);
        if restored.status.success() {
            break;
        }
        assert!(begun.elapsed().as_secs() < 90, "{}", text(&restored));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    shop.kv = component("kv");
    shop.deploy(false);
    let b = shop.node("b");
    let begun = Instant::now();
    while begun.elapsed() < Duration::from_secs(5) {
        for n in 0..12 {
            let answer = b.ask("GET", &format!("kv/key-{n}"), "");
            assert!(!matches!(answer, Some((200, _))), "{answer:?}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    shop.deploy(true);
    let repaired = b.until("POST", "admin/repair?highest=2", "").await;
    assert!(repaired.contains("clean"), "{repaired}");
    shop.deploy(false);
    for n in 0..12 {
        assert_eq!(b.until("GET", &format!("kv/key-{n}"), "").await, "old");
    }
}
