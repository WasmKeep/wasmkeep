//! `wasmkeep actor restore` of the actors of a sharded map: the binary, a
//! node of it with the repository's sharded example, and a small S3 server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod support;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use object_store::ObjectStoreExt as _;

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

const TOKEN: &str = "test-token";

fn wasmkeep(env: &S3, args: &[&str]) -> Output {
    command(env)
        .args(args)
        .args(["--bucket", "s3://live/prod"])
        .output()
        .unwrap()
}
fn command(env: &S3) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command.envs(env.settings());
    command
}
fn text(output: &Output) -> String {
    format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The example's component `class`.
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

struct Killed(Child);
impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn serve(live: &S3, dir: &Path, log: &Path) -> (Killed, std::net::SocketAddr) {
    for _ in 0..5 {
        let addr = support::picked_port();
        let mut node = Killed(
            command(live)
                .args(["serve", "--app", "acme/shop", "--bucket", "s3://live/prod"])
                .args(["--listen", &addr.to_string(), "--node-id", "a"])
                .args(["--advertise", &format!("http://{addr}")])
                .args(["--cluster-plaintext", "accept", "--blob-links", "node"])
                .arg("--data-dir")
                .arg(dir.join("data"))
                .stderr(std::fs::File::create(log).unwrap())
                .stdout(Stdio::null())
                .env("RUST_LOG", "info")
                .spawn()
                .unwrap(),
        );
        let started = std::time::Instant::now();
        loop {
            let text = std::fs::read_to_string(log).unwrap_or_default();
            if text.contains(&format!("listening on http://{addr}")) {
                return (node, addr);
            }
            if let Some(status) = node.0.try_wait().unwrap() {
                assert!(text.contains("Address already in use"), "{status}: {text}");
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(120), "{text}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    panic!("no free port")
}

/// Whether one of `keys` says that a restore is done.
async fn restored(live: &S3, keys: &[String]) -> bool {
    use wasmkeep_cluster::restore_state::{SUFFIX, State};
    for key in keys.iter().filter(|k| k.ends_with(SUFFIX)) {
        let key = object_store::path::Path::parse(key).unwrap();
        let state = live.store.get(&key).await.unwrap().bytes().await.unwrap();
        if matches!(State::decode(&state), Some(State::Ended { outcome, .. }) if outcome == "done")
        {
            return true;
        }
    }
    false
}

/// Each actor of a real map after a real split, put back to its first
/// moment: refused while the map runs, with nothing written, whatever that
/// moment knew of the map; asked for once the deployed configuration holds
/// the map, or once the operator accepts what it can cost. Another map held,
/// or an actor that is in no map, changes nothing. The new shard's first
/// moment is in the split: refused under the hold too, with a moment that is
/// not.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_of_a_map_that_runs_is_not_restored_by_mistake() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    let file = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.display().to_string()
    };
    let deploy = |args: &[&str]| {
        let output = wasmkeep(&live, &[&["deploy", "--app", "acme/shop"], args].concat());
        assert!(output.status.success(), "{}", text(&output));
    };
    let of = |class: &str| format!("{class}={}", component(class).display());
    let app = format!("app={}", file("app.env", &format!("ADMIN_TOKEN={TOKEN}\n")));
    let classes = [of("kv"), of("directory"), of("operator"), of("app")];
    let [kv, directory, operator, front] = classes.each_ref().map(String::as_str);
    let actors = [
        "--actor", kv, "--actor", directory, "--actor", operator, "--actor", front,
    ];
    deploy(&[&actors[..], &["--config", &app]].concat());

    let log = dir.path().join("node.log");
    let (node, addr) = serve(&live, dir.path(), &log);
    let admin = format!("Authorization: Bearer {TOKEN}\r\n");
    let send = async |method: &str, path: &str, body: &str| {
        for _ in 0..300 {
            let path = format!("/actor/app/main/{path}");
            match support::request(addr, method, &path, &admin, body) {
                Some((200..=299, body)) => return body,
                Some((503, _)) | None => {}
                other => panic!(
                    "{method} {path}: {other:?}\n{}",
                    std::fs::read_to_string(&log).unwrap_or_default()
                ),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{method} {path}: no answer")
    };
    send("POST", "admin/setup", "").await;
    for n in 0..8 {
        send("PUT", &format!("kv/key-{n}"), "v").await;
    }
    // The map's first moments are then a quiet time.
    tokio::time::sleep(Duration::from_secs(33)).await;
    // The shard that is split records the end of it after the keeper does. The
    // node is killed between the two.
    let source = "prod/state/acme/shop/actors/kv/users.0/";
    live.hold_puts(Some(source));
    // Answered once that shard's own first write is let go.
    let asking = tokio::task::spawn_blocking({
        let admin = admin.clone();
        let path = "/actor/app/main/admin/split?lo=0&at=9223372036854775808";
        move || support::request(addr, "POST", path, &admin, "")
    });
    let sql = |actor: &str, query: &str| {
        let output = wasmkeep(&live, &["actor", "sql", "acme/shop", actor, query]);
        text(&output)
    };
    let states = "SELECT 'keeper: ' || state FROM wasmkeep_shard_grants";
    let begun = std::time::Instant::now();
    loop {
        if live.held() > 0 {
            if sql("kv/users", states).contains("keeper: ended") {
                break;
            }
            live.let_go();
        }
        assert!(
            begun.elapsed() < Duration::from_secs(60),
            "the split does not end"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(node);
    live.hold_puts(None);
    let answer = asking.await.unwrap();
    assert!(matches!(answer, Some((200, _))), "{answer:?}");
    let row = sql(
        "kv/users.0",
        "SELECT 'shard: ' || step FROM wasmkeep_shard_change",
    );
    assert!(row.contains("shard: finishing"), "{row}");

    let asked = |actor: &str, more: &[&str]| {
        let args = ["actor", "restore", actor, "--app", "acme/shop"];
        let point = ["--txid", "1", "--no-wait"];
        let output = wasmkeep(&live, &[&args[..], &point, more].concat());
        (output.status.success(), text(&output))
    };
    let requests = async || {
        let keys = live.keys().await;
        let filed = |k: &&String| k.starts_with("prod/state/acme/shop/restores/");
        keys.iter().filter(filed).count()
    };
    // Those filed that name the deploy that held the map.
    let bound = async || {
        let mut bound = 0;
        for key in live.keys().await {
            if key.starts_with("prod/state/acme/shop/restores/") && !key.ends_with(".ltx") {
                let body = live.store.get(&key.into()).await.unwrap();
                let body = body.bytes().await.unwrap();
                bound += usize::from(String::from_utf8_lossy(&body).contains("\nhold "));
            }
        }
        bound
    };
    let map = [
        ("kv/users.0", "is a shard of"),
        ("kv/users.1", "is a shard of"),
        ("kv/users", "is the keeper of"),
        ("directory/shard:users", "is the directory of"),
    ];
    let hold = |maps: &str| {
        let file = file("hold.env", &format!("WASMKEEP_SHARD_HOLD={maps}\n"));
        deploy(&["--config", &format!("kv={file}")]);
    };
    for other_held in [false, true] {
        if other_held {
            hold("carts, orders");
        }
        for (actor, what) in map {
            let (done, text) = asked(actor, &[]);
            assert!(!done, "{actor}: {text}");
            let hold = if other_held {
                "WASMKEEP_SHARD_HOLD=carts, orders,users in"
            } else {
                "WASMKEEP_SHARD_HOLD=users in"
            };
            for words in [what, "sharded map users", hold, "--map users"] {
                assert!(text.contains(words), "{actor}: {words} in {text}");
            }
            assert_eq!(requests().await, 0, "{actor}");
        }
    }
    // An actor of no map, though its name could be a keeper's.
    let (done, text) = asked("app/main", &[]);
    assert!(done || text.contains("no such actor"), "{text}");
    assert!(!text.contains("sharded map"), "{text}");
    let before = requests().await;
    let (done, text) = asked("kv/users", &["--accept-lost-writes"]);
    assert!(
        done && text.contains("can lose acknowledged writes"),
        "{text}"
    );
    assert!(requests().await > before);
    assert_eq!(bound().await, 0, "no hold to bind it to");
    // Held since a moment ago: a call from before may still arrive.
    hold("carts,users");
    let before = requests().await;
    let (done, text) = asked("kv/users", &[]);
    assert!(!done && text.contains("s ago"), "{text}");
    assert_eq!(requests().await, before);
    tokio::time::sleep(Duration::from_secs(31)).await;
    // The keeper may go back; the directory not to before the split, which the
    // shards have made, whatever is accepted about lost writes.
    let (keeper, directory) = (map[2].0, map[3].0);
    let before = requests().await;
    for more in [&[][..], &["--accept-lost-writes"]] {
        let (done, text) = asked(directory, more);
        let says = "is before a split or a merge that gave rows of kv/users.0 to kv/users.1";
        assert!(!done && text.contains(says), "{text}");
        assert!(text.contains("healthy ranges out of service"), "{text}");
    }
    assert_eq!(requests().await, before);
    for (actor, more) in [(keeper, &[][..]), (directory, &["--accept-old-rows"])] {
        let (done, text) = asked(actor, more);
        assert!(done && text.contains("which is held"), "{actor}: {text}");
        assert!(text.contains("Operation ID: "), "{actor}: {text}");
    }
    assert_eq!(bound().await, 2);
    // A quiet moment, but the split has moved rows of this shard since: refused
    // under the hold, whatever is accepted about lost writes.
    let before = requests().await;
    for more in [&[][..], &["--accept-lost-writes"]] {
        let (done, text) = asked("kv/users.0", more);
        let says = "in which this shard gave rows to kv/users.1";
        assert!(!done && text.contains(says), "{text}");
        assert!(text.contains(" is after it."), "{text}");
    }
    assert_eq!(requests().await, before);
    let (done, text) = asked("kv/users.0", &["--accept-old-rows"]);
    assert!(
        done && text.contains("warning: The moment you chose"),
        "{text}"
    );
    // A moment in the split, for the shard it made, then for the one it was
    // made of. What is offered instead is accepted: only the moment after, since
    // neither goes back alone to before its rows moved.
    let at = |actor: &str, moment: &str| {
        let args = ["actor", "restore", actor, "--app", "acme/shop"];
        let output = wasmkeep(&live, &[&args[..], &["--at", moment, "--no-wait"]].concat());
        (output.status.success(), self::text(&output))
    };
    let before = requests().await;
    let (done, made) = asked("kv/users.1", &[]);
    assert!(!done && made.contains("The hold does not help"), "{made}");
    let moment = made.split("you chose (").nth(1).unwrap();
    let moment = moment.split(')').next().unwrap();
    let (done, split) = at("kv/users.0", moment);
    assert!(!done, "{split}");
    assert_eq!(requests().await, before);
    // Both reasons may hold. The moment after is given once.
    for (actor, text) in [("kv/users.1", &made), ("kv/users.0", &split)] {
        let offered = text.split(" --at ").skip(1);
        let offered: Vec<_> = offered.map(|o| o.split(' ').next().unwrap()).collect();
        assert_eq!(offered.len(), 1, "{actor}: {text}");
        for moment in offered {
            let (done, text) = at(actor, moment);
            assert!(done, "{actor} at {moment}: {text}");
        }
    }
    let (done, text) = asked("kv/users.1", &["--accept-lost-writes"]);
    assert!(done && text.contains("warning: At the moment"), "{text}");

    // The moment after the split is a good one, though the shard's record of it
    // is still there: put back to it, the shard drops it, and the map is whole.
    for key in live.keys().await {
        if key.starts_with("prod/state/acme/shop/restores/") {
            live.store.delete(&key.into()).await.unwrap();
        }
    }
    let after = split.split(" --at ").nth(1).unwrap();
    let after = after.split(' ').next().unwrap();
    let (done, text) = at("kv/users.0", after);
    assert!(done, "{text}");
    let (_node, addr) = serve(&live, dir.path(), &log);
    let send = async |method: &str, path: &str| {
        for _ in 0..600 {
            let path = format!("/actor/app/main/{path}");
            match support::request(addr, method, &path, &admin, "") {
                Some((200..=299, body)) => return body,
                Some((503, _)) | None => {}
                other => panic!("{method} {path}: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let log = std::fs::read_to_string(&log).unwrap_or_default();
        panic!("{method} {path}: no answer\n{log}")
    };
    let begun = std::time::Instant::now();
    loop {
        let mut keys = live.keys().await;
        keys.retain(|k| k.starts_with("prod/state/acme/shop/restores/"));
        if restored(&live, &keys).await {
            break;
        }
        assert!(begun.elapsed() < Duration::from_secs(60), "{keys:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The restored shard answers nobody for 31 s (ADR 0058): `check` says
    // `silent 0`, which is never clean, and an operator asks it again.
    let restored = std::time::Instant::now();
    let mut silent = 0;
    loop {
        let path = "/actor/app/main/admin/check?highest=1";
        match support::request(addr, "POST", path, &admin, "") {
            Some((200, report)) => {
                assert!(report.contains("clean"), "{report}");
                break;
            }
            Some((409, report)) if report.contains("silent 0") => silent += 1,
            Some((503, _)) | None => {}
            other => panic!("{path}: {other:?}"),
        }
        assert!(
            restored.elapsed() < Duration::from_secs(90),
            "silent {silent} times, and still not clean"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Only a stall longer than most of the wait could hide it.
    assert!(
        silent > 0 || restored.elapsed() > Duration::from_secs(25),
        "the restored shard answered at once"
    );
    hold("carts");
    for n in 0..8 {
        assert_eq!(send("GET", &format!("kv/key-{n}")).await, "v");
    }
    let begun = std::time::Instant::now();
    loop {
        let rows = "SELECT 'rows: ' || count(*) FROM wasmkeep_shard_change";
        let row = sql("kv/users.0", rows);
        if row.contains("rows: 0") {
            break;
        }
        assert!(begun.elapsed() < Duration::from_secs(60), "{row}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A shard put back to before a split or a merge that it was in, on either side,
/// would serve rows that are newer elsewhere: refused under the hold, though the
/// moment is quiet. What is offered is after its last one, and is accepted.
///
/// 0 is split to 1. A quiet minute. 1 is merged into 0, 0 is split to 2, and 0
/// is merged into 2.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_is_not_put_back_to_before_a_change_it_was_in() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    let file = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.display().to_string()
    };
    let deploy = |args: &[&str]| {
        let output = wasmkeep(&live, &[&["deploy", "--app", "acme/shop"], args].concat());
        assert!(output.status.success(), "{}", text(&output));
    };
    let of = |class: &str| format!("{class}={}", component(class).display());
    let app = format!("app={}", file("app.env", &format!("ADMIN_TOKEN={TOKEN}\n")));
    let classes = [of("kv"), of("directory"), of("operator"), of("app")];
    let [kv, directory, operator, front] = classes.each_ref().map(String::as_str);
    let actors = [
        "--actor", kv, "--actor", directory, "--actor", operator, "--actor", front,
    ];
    deploy(&[&actors[..], &["--config", &app]].concat());
    let log = dir.path().join("node.log");
    let (node, addr) = serve(&live, dir.path(), &log);
    let admin = format!("Authorization: Bearer {TOKEN}\r\n");
    let send = async |method: &str, path: &str, body: &str| {
        for _ in 0..300 {
            let path = format!("/actor/app/main/{path}");
            match support::request(addr, method, &path, &admin, body) {
                Some((200..=299, body)) => return body,
                Some((503, _)) | None => {}
                other => panic!("{method} {path}: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{method} {path}: no answer")
    };
    let change = async |ask: &str| {
        send("POST", &format!("admin/{ask}"), "").await;
        for n in 0.. {
            if send("GET", "admin/status", "").await.contains("idle") {
                break;
            }
            assert!(n < 300, "{ask} does not end");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let now = || chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    const HALF: u64 = 1 << 63;
    send("POST", "admin/setup", "").await;
    for n in 0..8 {
        send("PUT", &format!("kv/key-{n}"), "v").await;
    }
    change(&format!("split?lo=0&at={HALF}")).await;
    tokio::time::sleep(Duration::from_secs(33)).await;
    let quiet = now();
    tokio::time::sleep(Duration::from_secs(33)).await;
    change(&format!("merge?lo={HALF}&keep=left")).await;
    change(&format!("split?lo=0&at={HALF}")).await;
    change("merge?lo=0&keep=right").await;
    let hold = file("hold.env", "WASMKEEP_SHARD_HOLD=users\n");
    deploy(&["--config", &format!("kv={hold}")]);
    tokio::time::sleep(Duration::from_secs(33)).await;
    drop(node);

    let at = |actor: &str, moment: &str, more: &[&str]| {
        let args = ["actor", "restore", actor, "--app", "acme/shop"];
        let point = ["--no-wait", "--at", moment];
        let output = wasmkeep(&live, &[&args[..], &point, more].concat());
        (output.status.success(), text(&output))
    };
    // From a backup made in this quiet time: the last writes of the directory and
    // of the keeper are of the last merge, and the backup is not.
    let archive = "s3://live/archive";
    let run = ["backup", "create", "--app", "acme/shop", "--to", archive];
    let run = wasmkeep(&live, &run);
    assert!(run.status.success(), "{}", text(&run));
    for actor in ["directory/shard:users", "kv/users"] {
        let args = ["actor", "restore", actor, "--app", "acme/shop"];
        let from = ["--no-wait", "--from", archive];
        let output = wasmkeep(&live, &[&args[..], &from].concat());
        let text = text(&output);
        assert!(output.status.success(), "{actor}: {text}");
        assert!(text.contains("Operation ID: "), "{actor}: {text}");
    }
    let map = wasmkeep(
        &live,
        &[
            "actor",
            "sql",
            "acme/shop",
            "kv/users",
            "SELECT caller || ' to ' || target FROM wasmkeep_shard_grants",
        ],
    );
    let map = text(&map);
    for change in ["0 to 1", "1 to 0", "0 to 2"] {
        let [from, to] = [&change[..1], &change[5..]];
        let row = format!("kv/users.{from} to kv/users.{to}");
        assert!(map.contains(&row), "{row} in {map}");
    }
    for (actor, says) in [
        ("kv/users.0", "gave rows to kv/users.2"),
        ("kv/users.1", "gave rows to kv/users.0"),
    ] {
        let (done, text) = at(actor, &quiet, &["--accept-lost-writes"]);
        assert!(!done && text.contains(says), "{actor}: {text}");
        let offered = text.split(" --at ").nth(1).unwrap();
        let offered = offered.split(' ').next().unwrap();
        let (done, text) = at(actor, offered, &[]);
        assert!(done && text.contains("which is held"), "{actor}: {text}");
    }
    // The target of the last merge had no life before the split that made it.
    // Its first moment is in that split, and seconds before the merge: both
    // flags are asked for, and only a moment after the merge is offered.
    let args = ["actor", "restore", "kv/users.2", "--app", "acme/shop"];
    let output = wasmkeep(&live, &[&args[..], &["--txid", "1", "--no-wait"]].concat());
    let text = text(&output);
    assert!(!output.status.success(), "{text}");
    let offered = text.split(" --at ").skip(1);
    let offered: Vec<_> = offered.map(|o| o.split(' ').next().unwrap()).collect();
    assert_eq!(offered.len(), 1, "{text}");
    assert!(text.contains("took rows from kv/users.0"), "{text}");
    let both = "both have to be accepted: --accept-old-rows and --accept-lost-writes";
    assert!(text.contains(both), "{text}");
}

/// A keeper stopped after the directory took a split and before it wrote so
/// itself, then the shard that was split put back to before it. `repair` ends the
/// split, and the keeper then lists it as a cancelled one, though the rows did
/// move. The map's version tells: the shard is refused a moment before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_split_that_the_keeper_lost_sight_of_still_counts() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    let file = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.display().to_string()
    };
    let deploy = |args: &[&str]| {
        let output = wasmkeep(&live, &[&["deploy", "--app", "acme/shop"], args].concat());
        assert!(output.status.success(), "{}", text(&output));
    };
    let of = |class: &str| format!("{class}={}", component(class).display());
    let app = format!("app={}", file("app.env", &format!("ADMIN_TOKEN={TOKEN}\n")));
    let classes = [of("kv"), of("directory"), of("operator"), of("app")];
    let [kv, directory, operator, front] = classes.each_ref().map(String::as_str);
    let actors = [
        "--actor", kv, "--actor", directory, "--actor", operator, "--actor", front,
    ];
    deploy(&[&actors[..], &["--config", &app]].concat());
    let log = dir.path().join("node.log");
    let (node, addr) = serve(&live, dir.path(), &log);
    let admin = format!("Authorization: Bearer {TOKEN}\r\n");
    let ask = |addr, method: &str, path: &str, body: &str| {
        support::request(
            addr,
            method,
            &format!("/actor/app/main/{path}"),
            &admin,
            body,
        )
    };
    let until = async |addr, method: &str, path: &str, body: &str| {
        let begun = std::time::Instant::now();
        loop {
            let last = ask(addr, method, path, body);
            if let Some((200..=299, body)) = last {
                return body;
            }
            assert!(
                begun.elapsed() < Duration::from_secs(120),
                "{method} {path}: {last:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    };
    until(addr, "POST", "admin/setup", "").await;
    for n in 0..8 {
        until(addr, "PUT", &format!("kv/key-{n}"), "v").await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Each upload of the keeper is held, and let go until the directory has the
    // split: the one held then says so, and never lands.
    let sql = |actor: &str, query: &str| {
        text(&wasmkeep(
            &live,
            &["actor", "sql", "acme/shop", actor, query],
        ))
    };
    live.hold_puts(Some("prod/state/acme/shop/actors/kv/users/"));
    let asking = tokio::task::spawn_blocking({
        let admin = admin.clone();
        let path = "/actor/app/main/admin/split?lo=0&at=9223372036854775808";
        move || support::request(addr, "POST", path, &admin, "")
    });
    let entries = "SELECT 'entries: ' || count(*) FROM wasmkeep_directory_entries";
    let begun = std::time::Instant::now();
    loop {
        if live.held() > 0 {
            if sql("directory/shard:users", entries).contains("entries: 2") {
                break;
            }
            live.let_go();
        }
        assert!(
            begun.elapsed() < Duration::from_secs(60),
            "the directory never took the split"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(node);
    live.hold_puts(None);
    let _ = asking.await.unwrap();
    let row = "SELECT 'grant: ' || state || ' ' || (version IS NULL) FROM wasmkeep_shard_grants";
    let left = sql("kv/users", row);
    assert!(left.contains("grant: granted 1"), "{left}");

    // The shard that was split goes back to before it.
    let hold = file("hold.env", "WASMKEEP_SHARD_HOLD=users\n");
    deploy(&["--config", &format!("kv={hold}")]);
    let back = |more: &[&str]| {
        let args = ["actor", "restore", "kv/users.0", "--app", "acme/shop"];
        let point = ["--no-wait", "--at", &before];
        let output = wasmkeep(&live, &[&args[..], &point, more].concat());
        (output.status.success(), text(&output))
    };
    let (done, says) = back(&["--accept-lost-writes", "--accept-old-rows"]);
    assert!(done, "{says}");
    let (_node, addr) = serve(&live, dir.path(), &log);
    let begun = std::time::Instant::now();
    while !restored(&live, &live.keys().await).await {
        assert!(begun.elapsed() < Duration::from_secs(90), "not restored");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    until(addr, "POST", "admin/repair?highest=1", "").await;
    until(addr, "POST", "admin/check?highest=1", "").await;
    // Several maps in one call, of which one is not there: the other is told all the same.
    let admin = format!("Authorization: Bearer {TOKEN}\r\n");
    let path = "/actor/app/main/admin/repair-all";
    let two = support::request(addr, "POST", path, &admin, "orders 0\nusers 1\n");
    let (status, all) = two.unwrap();
    assert!(status == 409 && all.contains("\nusers: clean\n"), "{all}");
    assert!(
        all.starts_with("orders: ") && !all.contains("orders: clean"),
        "{all}"
    );
    let left = sql("kv/users", row);
    assert!(left.contains("grant: ended 1"), "{left}");

    let (done, says) = back(&["--accept-lost-writes"]);
    assert!(!done, "{says}");
    let may = "in which this shard may have given rows to kv/users.1";
    assert!(says.contains(may), "{says}");
    assert!(!says.contains("could not be read"), "{says}");
}

/// The directory alone is put back to before a split, while both shards have the
/// rows that they had. The way out without a loss is to put it forward again, to a
/// moment after its last change: the command that `check` gives, as it is typed.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_put_back_is_put_forward_again() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    let file = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.display().to_string()
    };
    let deploy = |args: &[&str]| {
        let output = wasmkeep(&live, &[&["deploy", "--app", "acme/shop"], args].concat());
        assert!(output.status.success(), "{}", text(&output));
    };
    let of = |class: &str| format!("{class}={}", component(class).display());
    let app = format!("app={}", file("app.env", &format!("ADMIN_TOKEN={TOKEN}\n")));
    let classes = [of("kv"), of("directory"), of("operator"), of("app")];
    let [kv, directory, operator, front] = classes.each_ref().map(String::as_str);
    let actors = [
        "--actor", kv, "--actor", directory, "--actor", operator, "--actor", front,
    ];
    deploy(&[&actors[..], &["--config", &app]].concat());
    let log = dir.path().join("node.log");
    let (_node, addr) = serve(&live, dir.path(), &log);
    let admin = format!("Authorization: Bearer {TOKEN}\r\n");
    let send = async |method: &str, path: &str, body: &str| {
        for _ in 0..600 {
            let path = format!("/actor/app/main/{path}");
            match support::request(addr, method, &path, &admin, body) {
                Some((200..=299, body)) => return body,
                Some((503, _)) | None => {}
                other => panic!("{method} {path}: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{method} {path}: no answer")
    };
    let sql = |actor: &str, query: &str| {
        text(&wasmkeep(
            &live,
            &["actor", "sql", "acme/shop", actor, query],
        ))
    };
    let hold = |maps: &str| {
        let file = file("hold.env", &format!("WASMKEEP_SHARD_HOLD={maps}\n"));
        deploy(&["--config", &format!("kv={file}")]);
    };
    let put = |moment: &str, more: &[&str]| {
        let args = ["actor", "restore", "directory/shard:users"];
        let to = ["--app", "acme/shop", "--at", moment];
        let output = wasmkeep(&live, &[&args[..], &to, more].concat());
        (output.status.success(), text(&output))
    };
    let entries = || {
        let found = sql(
            "directory/shard:users",
            "SELECT 'shard: ' || target AS t FROM wasmkeep_directory_entries",
        );
        found.matches("shard: ").count()
    };
    send("POST", "admin/setup", "").await;
    for n in 0..8 {
        send("PUT", &format!("kv/key-{n}"), "before").await;
    }
    tokio::time::sleep(Duration::from_secs(33)).await;
    let quiet = chrono::Utc::now().to_rfc3339();
    tokio::time::sleep(Duration::from_secs(33)).await;
    send("POST", "admin/split?lo=0&at=9223372036854775808", "").await;
    for n in 0.. {
        if send("GET", "admin/status", "").await.contains("idle") {
            break;
        }
        assert!(n < 300, "the split does not end");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for n in 0..8 {
        send("PUT", &format!("kv/key-{n}"), "after").await;
    }
    assert_eq!(entries(), 2);
    hold("users");
    tokio::time::sleep(Duration::from_secs(33)).await;
    let (done, back) = put(&quiet, &[]);
    assert!(
        !done && back.contains("healthy ranges out of service"),
        "{back}"
    );
    let (done, back) = put(&quiet, &["--accept-old-rows"]);
    assert!(done, "{back}");
    assert_eq!(entries(), 1, "the map of before the split");

    // `check` and the list of `repair`, which has changed nothing, give the way out.
    let said = async |path: &str| {
        for _ in 0..600 {
            let path = format!("/actor/app/main/admin/{path}?highest=1");
            match support::request(addr, "POST", &path, &admin, "") {
                Some((200 | 409, body)) if !body.contains("silent") && !body.contains("no-map") => {
                    return body;
                }
                Some((409 | 503, _)) | None => {}
                other => panic!("{path}: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{path}: no answer")
    };
    let mut given = Vec::new();
    for path in ["check", "repair"] {
        let text = said(path).await;
        println!("H18 {path}: {text}");
        assert!(
            text.contains("serve now, and nothing is wrong with them"),
            "{text}"
        );
        let command = text
            .split("wasmkeep actor restore ")
            .nth(1)
            .expect("the command");
        given.push(command.split(". ").next().unwrap().to_owned());
    }
    assert_eq!(given[0], given[1]);
    // What the keeper knows: when its last change ended. Half a minute later no
    // call of it was on its way.
    let ended = sql(
        "kv/users",
        "SELECT 'ended: ' || max(ended) || '.' AS t FROM wasmkeep_shard_grants WHERE state = 'ended'",
    );
    let ended = ended.split("ended: ").nth(1).unwrap();
    let ended: i64 = ended.split('.').next().unwrap().parse().unwrap();
    let moment = |ms| chrono::DateTime::from_timestamp_millis(ms).unwrap();
    let (done, text) = put(&moment(ended).to_rfc3339(), &[]);
    assert!(!done && text.contains("less than 31 s away"), "{text}");
    // As it was given, but for the two names that the SDK does not know.
    let command = given.remove(0);
    let typed = command.replace("TENANT/APP", "acme/shop");
    let typed: Vec<_> = typed.split(' ').filter(|w| !w.is_empty()).collect();
    let [actor, "--app", app, "--bucket", "BUCKET", "--at", at] = typed[..] else {
        panic!("{command}")
    };
    assert_eq!(
        chrono::DateTime::parse_from_rfc3339(at).unwrap(),
        moment(ended + 31_000)
    );
    let output = wasmkeep(
        &live,
        &["actor", "restore", actor, "--app", app, "--at", at],
    );
    assert!(output.status.success(), "{}", self::text(&output));
    assert_eq!(entries(), 2, "the map as the shards have it");
    // The directory is another one, which a repair confirms: `check` says so, and
    // it has nothing to list any more.
    let text = said("check").await;
    assert!(
        text.starts_with("unconfirmed\n-> Next: Admin::repair(1)."),
        "{text}"
    );
    let text = said("repair").await;
    assert!(text.ends_with("\nclean\n") || text == "clean\n", "{text}");
    let text = said("check").await;
    assert!(text.contains("Clean. Next: lift the hold"), "{text}");
    hold("carts");
    for n in 0..8 {
        assert_eq!(send("GET", &format!("kv/key-{n}"), "").await, "after");
    }
}
