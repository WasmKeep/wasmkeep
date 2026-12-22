//! `wasmkeep actor restore` of the actors of a sharded map: the binary, a
//! node of it with the repository's sharded example, and a small S3 server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod support;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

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
    let classes = [of("kv"), of("directory"), of("app")];
    let [kv, directory, front] = classes.each_ref().map(String::as_str);
    let actors = ["--actor", kv, "--actor", directory, "--actor", front];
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
    send("POST", "admin/split?lo=0&at=9223372036854775808", "").await;
    for n in 0.. {
        let status = send("GET", "admin/status", "").await;
        if status.contains("idle") {
            break;
        }
        assert!(n < 300, "{status}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(node);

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
    let (done, text) = asked("kv/users.0", &["--accept-lost-writes"]);
    assert!(
        done && text.contains("can lose acknowledged writes"),
        "{text}"
    );
    assert!(requests().await > before);
    // Held since a moment ago: a call from before may still arrive.
    hold("carts,users");
    let before = requests().await;
    let (done, text) = asked("kv/users.0", &[]);
    assert!(!done && text.contains("s ago"), "{text}");
    assert_eq!(requests().await, before);
    tokio::time::sleep(Duration::from_secs(31)).await;
    for (actor, _) in map.into_iter().filter(|(a, _)| *a != "kv/users.1") {
        let (done, text) = asked(actor, &[]);
        assert!(done && text.contains("which is held"), "{actor}: {text}");
        assert!(text.contains("Operation ID: "), "{actor}: {text}");
    }
    // A moment in the split, for the shard it made, then for the one it was
    // made of. What is offered instead is accepted; the first had no life
    // before it, so only the other side is.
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
    for (actor, text, sides) in [("kv/users.1", made, 1), ("kv/users.0", split, 2)] {
        let offered = text.split(" --at ").skip(1);
        let offered: Vec<_> = offered.map(|o| o.split(' ').next().unwrap()).collect();
        assert_eq!(offered.len(), sides, "{actor}: {text}");
        for moment in offered {
            let (done, text) = at(actor, moment);
            assert!(done, "{actor} at {moment}: {text}");
        }
    }
    let (done, text) = asked("kv/users.1", &["--accept-lost-writes"]);
    assert!(done && text.contains("warning: At the moment"), "{text}");
}
