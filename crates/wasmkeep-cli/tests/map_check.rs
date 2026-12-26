//! `wasmkeep map check` with the binary: the repository's sharded example on nodes that
//! are processes, and a small S3 server. The command reaches the maps' operators through
//! the bucket alone.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
mod support;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

const TOKEN: &str = "test-token";
const ALL: [&str; 4] = ["kv", "directory", "app", "operator"];
const FOUND: &str = "Found kv/users, highest shard number 1, directory directory/shard:users";

fn component(class: &str) -> PathBuf {
    let example = format!("examples/sharded-kv/{class}");
    prebuilt::guest(&example, &format!("sharded_kv_{class}"))
}

struct Node {
    process: Child,
    addr: std::net::SocketAddr,
}
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

struct Shop {
    live: std::sync::Arc<S3>,
    dir: tempfile::TempDir,
}
impl Shop {
    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
        for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
            command.env_remove(name);
        }
        command.envs(self.live.settings());
        command
    }
    /// Its exit code, and what it says: on stdout, then on stderr.
    fn run(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let bucket = ["--bucket", "s3://live/prod"];
        let output = self.command().args(args).args(bucket).output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (
            output.status.code(),
            text(output.stdout),
            text(output.stderr),
        )
    }
    fn good(&self, args: &[&str]) -> String {
        let (code, out, err) = self.run(args);
        assert_eq!(code, Some(0), "{args:?}: {out}{err}");
        out
    }
    fn check(&self, more: &[&str]) -> (Option<i32>, String, String) {
        self.run(&[&["map", "check", "acme/shop"], more].concat())
    }
    fn deploy(&self, classes: &[&str], more: &[&str]) {
        let env = self.dir.path().join("app.env");
        std::fs::write(&env, format!("ADMIN_TOKEN={TOKEN}\nSHARDS=2\n")).unwrap();
        let mut args = vec!["deploy".to_owned(), "--app".into(), "acme/shop".into()];
        for class in classes {
            args.push("--actor".into());
            args.push(format!("{class}={}", component(class).display()));
        }
        args.push("--config".into());
        args.push(format!("app={}", env.display()));
        args.extend(more.iter().map(|s| (*s).to_owned()));
        self.good(&args.iter().map(String::as_str).collect::<Vec<_>>());
    }
    fn node(&self, id: &str) -> Node {
        let log = self.dir.path().join(format!("{id}.log"));
        let addr = support::picked_port();
        let mut node = Node {
            process: self
                .command()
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
        };
        support::listening_on(&mut node.process, &log, Duration::from_secs(120));
        node
    }
    fn log(&self, id: &str) -> String {
        std::fs::read_to_string(self.dir.path().join(format!("{id}.log"))).unwrap()
    }
    /// Asked of the app, again while it is not ready.
    fn admin(&self, node: &Node, path: &str) {
        let begun = Instant::now();
        loop {
            let header = format!("Authorization: Bearer {TOKEN}\r\n");
            let path = format!("/actor/app/main/admin/{path}");
            let last = support::request(node.addr, "POST", &path, &header, "");
            if matches!(last, Some((200..=299, _))) {
                return;
            }
            assert!(begun.elapsed().as_secs() < 90, "{path}: {last:?}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// The maps are found in the bucket, also without a node; one node of two makes each
/// call, whichever holds the operator; and nothing is left of it in the bucket.
#[tokio::test(flavor = "multi_thread")]
async fn the_maps_are_found_and_checked_through_the_bucket() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let without = ["kv", "directory", "app"];
    shop.deploy(&without, &[]);
    let (code, out, _) = shop.check(&[]);
    assert_eq!(
        (code, out.trim()),
        (Some(0), "acme/shop has no sharded map in the bucket")
    );

    let nodes = [shop.node("a"), shop.node("b")];
    shop.admin(&nodes[0], "setup");
    // Without an operator nobody is asked.
    let (code, out, err) = shop.check(&[]);
    assert_eq!((code, out.trim()), (Some(1), FOUND), "{err}");
    assert!(err.contains("has no operator for its maps"), "{err}");

    shop.deploy(&ALL, &["--access", "operator=internal"]);
    // At once: the command waits until the nodes run that deploy.
    let (code, out, err) = shop.check(&[]);
    assert_eq!(code, Some(0), "{out}{err}");
    assert_eq!(out.lines().next(), Some(FOUND), "{out}");
    assert!(out.contains("kv/users: clean"), "{out}");
    assert!(!err.contains("warning"), "{err}");
    let asked = "a command asks for a call to a map's operator";
    let calls = || ["a", "b"].map(|id| shop.log(id).matches(asked).count());
    let before: usize = calls().iter().sum();
    let (code, out, err) = shop.check(&["--map", "kv/users", "--json"]);
    assert_eq!(code, Some(0), "{out}{err}");
    let shown: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(shown["maps"][0]["map"], "kv/users");
    assert_eq!(shown["maps"][0]["highest"], 1);
    assert_eq!(shown["maps"][0]["clean"], true);
    assert_eq!(
        calls().iter().sum::<usize>(),
        before + 1,
        "one node made it"
    );
    let left = shop.live.keys().await;
    assert!(
        !left.iter().any(|k| k.contains("control/asks/")),
        "{left:?}"
    );
    for not_a_map in ["kv/users.0", "directory/shard:users", "app/main"] {
        let (code, _, err) = shop.check(&["--map", not_a_map]);
        assert!(
            code == Some(1) && err.contains("is not the keeper"),
            "{err}"
        );
    }
}

/// A map whose keeper was put back is not clean, and what to do is said. A node that is
/// gone without a word is named, and with none left nobody is asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_map_with_a_part_put_back_is_not_clean() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    shop.deploy(&ALL, &["--access", "operator=internal"]);
    let nodes = [shop.node("a"), shop.node("b")];
    shop.admin(&nodes[0], "setup");
    // The keeper put back, under a hold.
    let hold = shop.dir.path().join("hold.env");
    std::fs::write(&hold, "WASMKEEP_SHARD_HOLD=users\n").unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let moment = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    std::thread::sleep(Duration::from_secs(2));
    let hold = format!("kv={}", hold.display());
    shop.good(&["deploy", "--app", "acme/shop", "--config", &hold]);
    let restore = ["actor", "restore", "kv/users", "--app", "acme/shop"];
    let accept = ["--accept-lost-writes", "--accept-old-rows", "--at", &moment];
    shop.good(&[&restore[..], &accept].concat());
    let begun = Instant::now();
    loop {
        let (code, out, err) = shop.check(&[]);
        assert_eq!(code, Some(2), "{out}{err}");
        if out.contains("kv/users: NOT CLEAN\n  unconfirmed\n") {
            assert!(out.contains("repair(1)"), "what to do: {out}");
            break;
        }
        // The keeper answers nobody at first.
        assert!(begun.elapsed().as_secs() < 200, "{out}{err}");
    }

    // One node is gone without a word: named, and the other does the work.
    let [a, b] = nodes;
    drop(a);
    let begun = Instant::now();
    loop {
        let (_, out, err) = shop.check(&[]);
        if err.contains("node a (") && err.contains("nothing shows that it has stopped") {
            // The operator may have been there: until its lease has run out, nobody
            // reaches it.
            if out.contains("kv/users: NOT CLEAN") {
                break;
            }
            assert!(out.contains("not checked: "), "{out}{err}");
        }
        assert!(begun.elapsed().as_secs() < 200, "{out}{err}");
    }
    drop(b);
    let begun = Instant::now();
    loop {
        let (code, out, err) = shop.check(&[]);
        if err.contains("no node of acme/shop is live") {
            assert_eq!((code, out.trim()), (Some(1), FOUND));
            break;
        }
        // While its heartbeat is young, it is asked, and does not answer.
        assert!(out.contains("not checked: no node answered"), "{out}{err}");
        assert!(begun.elapsed().as_secs() < 200, "{out}{err}");
    }
}
