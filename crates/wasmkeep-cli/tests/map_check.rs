//! `wasmkeep map check` and `map repair` with the binary: the repository's sharded example on nodes that
//! are processes, and a small S3 server. The command reaches the maps' operators through
//! the bucket alone.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
mod support;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use object_store::ObjectStoreExt as _;

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;
use wasmkeep_server::asks::{Ask, Call, Carried};

const ASKS: &str = "prod/control/asks/";

fn repair_of(body: &[u8], name: &str) -> bool {
    matches!(Ask::decode(body).and_then(|ask| ask.call),
        Some(Carried::Plain(Call::Map { map, op, .. })) if map == name && op == "repair")
}

#[path = "support/sealed_app.rs"]
mod sealed_app;
use sealed_app::{seal_app, secrets_key};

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
        self.deploy_env(classes, "SHARDS=2\n", more);
    }
    /// With a second front, `orders`, for a second map of that name if `env` is of one
    /// shard.
    fn deploy_env(&self, classes: &[&str], of_app: &str, more: &[&str]) {
        let env = self.dir.path().join("app.env");
        std::fs::write(&env, format!("ADMIN_TOKEN={TOKEN}\n{of_app}")).unwrap();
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
    /// Two maps of one shard each, `users` behind class `app` and `orders` behind
    /// `orders`, with some keys.
    fn two_maps(&self) -> Node {
        let orders = self.dir.path().join("orders.env");
        std::fs::write(&orders, format!("ADMIN_TOKEN={TOKEN}\nMAP=orders\n")).unwrap();
        let front = format!("orders={}", component("app").display());
        let config = format!("orders={}", orders.display());
        let more = ["--actor", &front, "--config", &config];
        self.deploy_env(
            &ALL,
            "SHARDS=1\n",
            &[&more[..], &["--access", "operator=internal"]].concat(),
        );
        let node = self.node("a");
        for class in ["app", "orders"] {
            self.ask(&node, class, "POST", "admin/setup", "");
            for n in 0..8 {
                self.ask(&node, class, "PUT", &format!("kv/key-{n}"), "before");
            }
        }
        node
    }
    /// Puts `users`' part back to `moment`, as the steps by hand have it: under a hold,
    /// which is then lifted, so that the map is as after a restore of the app.
    fn put_back(&self, part: &str, moment: &str) {
        let hold = self.dir.path().join("hold.env");
        std::fs::write(&hold, "WASMKEEP_SHARD_HOLD=users\n").unwrap();
        let hold = format!("kv={}", hold.display());
        self.good(&["deploy", "--app", "acme/shop", "--config", &hold]);
        std::thread::sleep(Duration::from_secs(33));
        let restore = ["actor", "restore", part, "--app", "acme/shop"];
        let accept = ["--accept-lost-writes", "--accept-old-rows", "--at", moment];
        self.good(&[&restore[..], &accept].concat());
        let none = self.dir.path().join("none.env");
        std::fs::write(&none, "").unwrap();
        let none = format!("kv={}", none.display());
        let lift = ["--config", &none, "--lift-hold", "kv/users"];
        self.good(&[&["deploy", "--app", "acme/shop"], &lift[..]].concat());
    }
    /// `map repair` in the background: what it says goes to the file that is given back.
    fn repairs(&self, name: &str, more: &[&str]) -> (Child, PathBuf) {
        let log = self.dir.path().join(name);
        let out = std::fs::File::create(&log).unwrap();
        let child = self
            .command()
            .current_dir(self.dir.path())
            .args(["map", "repair", "acme/shop", "--yes"])
            .args(["--bucket", "s3://live/prod"])
            .args(more)
            .stderr(out.try_clone().unwrap())
            .stdout(out)
            .spawn()
            .unwrap();
        (child, log)
    }
    /// Which version is deployed, and its sequence. The line's number of actors comes from
    /// the last heartbeat and moves by itself.
    fn deployed(&self) -> Vec<String> {
        let status = self.good(&["cluster", "status"]);
        let line = status.lines().find(|l| l.starts_with("acme/shop "));
        let line = line.unwrap_or_else(|| panic!("{status}"));
        let words = line.split_whitespace().skip(1).take(2);
        words.map(str::to_owned).collect()
    }
    /// The keeper of `map`, put back a moment before now. `wait` for the end of the restore.
    fn keeper_back(&self, map: &str, wait: bool) {
        std::thread::sleep(Duration::from_secs(2));
        let moment = now();
        std::thread::sleep(Duration::from_secs(2));
        let actor = format!("kv/{map}");
        let restore = [
            "actor",
            "restore",
            &actor,
            "--app",
            "acme/shop",
            "--at",
            &moment,
        ];
        let accept = ["--accept-lost-writes", "--accept-old-rows"];
        let wait: &[&str] = if wait { &[] } else { &["--no-wait"] };
        self.good(&[&restore[..], &accept, wait].concat());
    }
    /// `map repair` to its end: what it says, if it ends with `code`.
    fn repaired(&self, code: i32, more: &[&str]) -> String {
        let (mut run, log) = self.repairs("repair.log", more);
        let ended = run.wait().unwrap().code();
        let out = std::fs::read_to_string(&log).unwrap();
        println!("{out}");
        assert_eq!(ended, Some(code), "{out}");
        out
    }
    /// Asked of the app, again while it is not ready.
    fn admin(&self, node: &Node, path: &str) {
        self.ask(node, "app", "POST", &format!("admin/{path}"), "");
    }
    fn ask(&self, node: &Node, class: &str, method: &str, path: &str, body: &str) -> String {
        let begun = Instant::now();
        loop {
            let header = format!("Authorization: Bearer {TOKEN}\r\n");
            let path = format!("/actor/{class}/main/{path}");
            let last = support::request(node.addr, method, &path, &header, body);
            if let Some((200..=299, body)) = last {
                return body;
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
    // It is named only until the other fences it, 5 s later, which then shows that it has
    // stopped: that waits in the bucket's door until it was named.
    let [a, b] = nodes;
    shop.live.hold_puts(Some("prod/nodes/a"));
    drop(a);
    let begun = Instant::now();
    loop {
        let (_, out, err) = shop.check(&[]);
        if err.contains("node a (") && err.contains("nothing shows that it has stopped") {
            // The operator may have been there: until it is fenced, nobody reaches it.
            let said = out.contains("kv/users: NOT CLEAN") || out.contains("not checked: ");
            assert!(said, "{out}{err}");
            break;
        }
        assert!(begun.elapsed().as_secs() < 200, "{out}{err}");
    }
    shop.live.release_puts();
    let begun = Instant::now();
    loop {
        let (_, out, err) = shop.check(&[]);
        if out.contains("kv/users: NOT CLEAN") {
            break;
        }
        assert!(out.contains("not checked: "), "{out}{err}");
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

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Waits until `log` says `words`.
fn says(log: &std::path::Path, words: &str) -> String {
    let begun = Instant::now();
    loop {
        let text = std::fs::read_to_string(log).unwrap();
        if text.contains(words) {
            return text;
        }
        assert!(begun.elapsed().as_secs() < 120, "no {words:?}: {text}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// `users` is split, so many seconds after the moment that this gives back, and its keys are written
/// again.
fn split_users(shop: &Shop, node: &Node, long: u64) -> String {
    std::thread::sleep(Duration::from_secs(long));
    let moment = now();
    std::thread::sleep(Duration::from_secs(long));
    shop.admin(node, "split?lo=0&at=9223372036854775808");
    let begun = Instant::now();
    while !shop
        .ask(node, "app", "GET", "admin/status", "")
        .contains("idle")
    {
        assert!(begun.elapsed().as_secs() < 60, "the split does not end");
        std::thread::sleep(Duration::from_millis(200));
    }
    for n in 0..8 {
        shop.ask(node, "app", "PUT", &format!("kv/key-{n}"), "after");
    }
    moment
}

/// Two maps, of which one has rows that its map leaves behind, since its directory was put
/// back: that one stops, stays held and says so, and the other is repaired and open. Once
/// the directory is put forward again, with the command that it said, the next run opens
/// the map that the run before had held, and no write is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_holds_the_maps_and_opens_those_that_are_clean() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    let (code, out, err) = shop.check(&[]);
    assert_eq!(code, Some(0), "{out}{err}");
    for map in ["users", "orders"] {
        assert!(out.contains(&format!("kv/{map}: clean")), "{out}");
    }
    let moment = split_users(&shop, &node, 33);
    shop.put_back("directory/shard:users", &moment);

    // Nothing without --yes.
    let (code, out, err) = shop.run(&["map", "repair", "acme/shop"]);
    assert_eq!(code, Some(2), "{out}{err}");
    let nothing = out.contains("1 map, kv/users") && out.contains("Nothing was changed");
    assert!(nothing && out.contains("about a minute"), "{out}");

    let out = shop.repaired(2, &[]);
    // The map that is clean was never held.
    assert!(
        out.contains("kv/orders: clean, open: nothing to do\n"),
        "{out}"
    );
    assert!(!out.contains("hold kv: set for orders"), "{out}");
    let held = "\nkv/users: NOT CLEAN, HELD by this command\n";
    assert!(out.contains(held), "{out}");
    shop.ask(&node, "orders", "PUT", "kv/key-1", "after");
    let way = out.split("change: wasmkeep ").nth(1).unwrap();
    let way: Vec<&str> = way.split(". ").next().unwrap().split(' ').collect();
    assert_eq!(
        way[..4],
        ["actor", "restore", "directory/shard:users", "--app"]
    );
    let output = shop.command().args(&way).output().unwrap();
    assert!(output.status.success(), "{way:?}: {output:?}");

    let out = shop.repaired(0, &["--map", "kv/users"]);
    assert!(out.contains("\nkv/users: clean, open"), "{out}");
    for n in 0..8 {
        let key = format!("kv/key-{n}");
        assert_eq!(shop.ask(&node, "app", "GET", &key, ""), "after");
    }
    let left = shop.live.keys().await;
    let of_it = |k: &&String| k.contains("control/asks/") || k.contains("control/map-repair/");
    let note = "prod/control/map-repair/acme/shop";
    assert_eq!(left.iter().filter(of_it).collect::<Vec<_>>(), [note]);
    let body = shop
        .live
        .store
        .get(&note.into())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"run": null, "by": "", "maps": [], "set_by": {}})
    );
    // Each version that opened a map says which.
    let lifted = left.iter().filter(|k| k.ends_with("/lifted-holds"));
    assert_eq!(lifted.count(), 2, "by hand, and in the last run: {left:?}");
}

/// A shard put back to before it gave a range away has a key that a client has deleted
/// since. The list is written to a file, and with it the next run goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_goes_on_with_the_list_that_was_accepted() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    let moment = split_users(&shop, &node, 33);
    // Of the half that went to the other shard.
    shop.ask(&node, "app", "DELETE", "kv/key-1", "");
    shop.put_back("kv/users.0", &moment);

    let one = ["--map", "kv/users"];
    let out = shop.repaired(2, &one);
    let file = out.split("--accept ").nth(1).unwrap();
    let file = file.lines().next().unwrap();
    let shown = std::fs::read_to_string(shop.dir.path().join(file)).unwrap();
    assert!(shown.contains("\"map\": \"kv/users\""), "{shown}");
    assert!(shown.contains("key-1: version"), "{shown}");
    let out = shop.repaired(0, &[&one[..], &["--accept", file]].concat());
    assert!(out.contains("\nkv/users: clean, open"), "{out}");
    shop.ask(&node, "app", "PUT", "kv/key-1", "again");
}

/// Without a node, the maps are held and the nodes waited for. One run at a time: a second
/// is refused, and takes over only when it is told. A run stops, with the map held, as soon
/// as another version is deployed. And a hold that somebody else set is not lifted.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_waits_for_nodes_and_stops_at_another_deploy() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    drop(node);
    let begun = Instant::now();
    while !shop.check(&[]).2.contains("no node of acme/shop is live") {
        assert!(begun.elapsed().as_secs() < 120);
    }
    let one = ["--map", "kv/users"];
    let (mut killed, log) = shop.repairs("killed.log", &one);
    says(&log, "start the nodes now");
    let (mut refused, log) = shop.repairs("refused.log", &one);
    assert_eq!(refused.wait().unwrap().code(), Some(1));
    says(&log, "has not ended: started by");
    killed.kill().unwrap();
    killed.wait().unwrap();

    let (mut stopped, log) = shop.repairs("stopped.log", &[&one[..], &["--take-over"]].concat());
    says(&log, "start the nodes now");
    shop.deploy_env(&[], "SHARDS=1\nOTHER=1\n", &[]);
    assert_eq!(stopped.wait().unwrap().code(), Some(1));
    let out = says(&log, "another version was deployed meanwhile");
    assert!(
        out.contains("\nkv/users: not repaired, HELD by this command. To go on"),
        "{out}"
    );

    // The node that was killed is silent, and may have stood still only: it comes back.
    let _node = shop.node("a");
    // `orders` by somebody else, and `users` still by the command.
    let hold = shop.dir.path().join("hold.env");
    std::fs::write(&hold, "WASMKEEP_SHARD_HOLD=users,orders\n").unwrap();
    let hold = format!("kv={}", hold.display());
    shop.good(&["deploy", "--app", "acme/shop", "--config", &hold]);
    let out = shop.repaired(2, &[]);
    assert!(out.contains("\nkv/users: clean, open\n"), "{out}");
    let by_hand = "\nkv/orders: clean, HELD by the deployed configuration, not by this command";
    assert!(out.contains(by_hand), "{out}");
}

/// A repair was cut off with the map held. Somebody lifted that hold, and set one of their own:
/// the next repair does not take it for the one before, and leaves the map held.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_leaves_a_hold_that_was_set_after_one_that_was_cut_off() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let _node = shop.two_maps();
    shop.keeper_back("users", true);
    shop.live
        .hold_matching(ASKS, |body| repair_of(body, "users"));
    let one = ["--map", "kv/users"];
    let (mut killed, log) = shop.repairs("killed.log", &one);
    says(&log, "Repairing kv/users");
    killed.kill().unwrap();
    killed.wait().unwrap();
    shop.live.release_puts();

    let config = |name: &str, text: &str| {
        let file = shop.dir.path().join(name);
        std::fs::write(&file, text).unwrap();
        format!("kv={}", file.display())
    };
    let deploy = ["deploy", "--app", "acme/shop", "--config"];
    let none = config("none.env", "");
    shop.good(&[&deploy[..], &[&none, "--lift-hold", "kv/users"]].concat());
    let hold = config("hold.env", "WASMKEEP_SHARD_HOLD=users\n");
    shop.good(&[&deploy[..], &[&hold]].concat());

    let out = shop.repaired(2, &[&one[..], &["--take-over"]].concat());
    let by_hand = "\nkv/users: clean, HELD by the deployed configuration, not by this command";
    assert!(out.contains(by_hand), "{out}");
    assert!(!out.contains("Lifting the hold"), "{out}");
}

/// The maps of an app that is encrypted in the bucket are found with its key alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_maps_of_an_encrypted_app_are_found_with_its_key() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    drop(shop.two_maps());
    let (key, file) = secrets_key(shop.dir.path(), "key");
    let root = wasmkeep_server::StateRoot::new("prod", "acme", "shop");
    let used = wasmkeep_server::state_keys::Use::Sealed;
    seal_app(&shop.live.store, &root, &key, used).await;
    let begun = Instant::now();
    let out = loop {
        let (code, out, err) = shop.check(&["--secrets-key", file.to_str().unwrap()]);
        if err.contains("no node of acme/shop is live") {
            break out;
        }
        assert!(begun.elapsed().as_secs() < 120, "{code:?} {out}{err}");
    };
    for map in ["users", "orders"] {
        let found = format!("Found kv/{map}, highest shard number 0");
        assert!(out.contains(&found), "{out}");
    }
    let (code, out, err) = shop.check(&[]);
    assert!(code == Some(1) && out.is_empty(), "{out}");
    assert!(
        err.contains(key.id()) && err.contains("--secrets-key"),
        "{err}"
    );
}

/// As Ctrl-C.
fn interrupt(run: &mut Child) -> Option<i32> {
    let pid = run.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-INT", &pid])
            .status()
            .unwrap()
            .success()
    );
    run.wait().unwrap().code()
}

/// A part of the map is put back just after the hold was lifted: the map is not clean in
/// the open, so it is held again, and stays so until somebody has decided.
#[tokio::test(flavor = "multi_thread")]
async fn a_map_that_is_not_clean_once_open_is_held_again() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    let moment = split_users(&shop, &node, 2);
    shop.keeper_back("users", true);
    // Deploy 1 set up the map, 2 holds it and 3 lifts the hold. Block the
    // first check in the open even if the lift finishes before we see its log.
    shop.live.hold_matching(ASKS, |body| {
        matches!(Ask::decode(body), Some(Ask { deploy: 3,
            call: Some(Carried::Plain(Call::Map { op, .. })), .. }) if op == "check")
    });
    let (mut run, log) = shop.repairs("repair.log", &["--map", "kv/users"]);
    says(&log, "Lifting the hold of kv/users");
    says(&log, "hold kv: lifted from users\n  deploy");
    let restore = ["actor", "restore", "directory/shard:users", "--app"];
    let how = ["--accept-lost-writes", "--accept-old-rows", "--no-wait"];
    shop.good(&[&restore[..], &["acme/shop", "--at", &moment], &how].concat());
    let begun = Instant::now();
    while shop.live.held() == 0 {
        assert!(begun.elapsed().as_secs() < 60, "it does not check");
        std::thread::sleep(Duration::from_millis(5));
    }
    shop.live.release_puts();
    let code = run.wait().unwrap().code();
    let out = std::fs::read_to_string(&log).unwrap();
    println!("{out}");
    assert_eq!(code, Some(2), "{out}");
    let again = "kv/users: not clean without the hold: held again";
    assert!(out.contains(again), "{out}");
    let held = "\nkv/users: NOT CLEAN, HELD by this command\n";
    assert!(out.contains(held), "{out}");
}

/// What makes a repair impossible is said before anything is held.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_refuses_an_older_node_and_a_restore_that_waits() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    let deployed = shop.deployed();
    // The heartbeat of `a`, as another node of an older version writes it.
    let store = &shop.live.store;
    let of = |id: &str| object_store::path::Path::from(format!("prod/nodes/{id}"));
    let body = store.get(&of("a")).await.unwrap().bytes().await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    let mut lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines[3], "a", "{body}");
    lines[3] = "old";
    lines[5] = "0.20.3";
    let old = format!("{}\n", lines.join("\n"));
    store.put(&of("old"), old.into()).await.unwrap();
    // Every version that this one runs beside answers a command, so an older node is refused
    // for its version.
    let out = shop.repaired(1, &[]);
    for words in ["node `old` runs `0.20.3`", "Nothing was asked"] {
        assert!(out.contains(words), "{out}");
    }
    store.put(&of("old"), "what is this".into()).await.unwrap();
    let out = shop.repaired(1, &[]);
    assert!(
        out.contains("nodes/old in the bucket is of a node"),
        "{out}"
    );
    store.delete(&of("old")).await.unwrap();

    drop(node);
    shop.keeper_back("users", false);
    let out = shop.repaired(1, &[]);
    assert!(
        out.contains("a restore of kv/users has not ended yet"),
        "{out}"
    );
    assert!(out.contains("Nothing was changed"), "{out}");
    assert_eq!(shop.deployed(), deployed);
    let left = shop.live.keys().await;
    assert!(
        !left.iter().any(|k| k.contains("control/map-repair/")),
        "{left:?}"
    );
}

/// A node that is gone without a word is named at once, with the command that says so. The
/// repair goes on only once it is fenced, here by the node beside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_waits_until_a_silent_node_is_fenced() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    let gone = shop.node("b");
    shop.keeper_back("users", true);
    // The node beside it fences it, and that waits in the bucket's door.
    shop.live.hold_puts(Some("prod/nodes/b"));
    drop(gone);
    std::thread::sleep(Duration::from_secs(11));
    let (mut run, log) = shop.repairs("repair.log", &[]);
    let out = says(&log, "  deploy ");
    let named = "node b (";
    let fence = "If it has: wasmkeep cluster fence b --bucket s3://live/prod";
    let first = |what: &str| out.find(what).unwrap_or(out.len());
    assert!(
        out.contains(named) && first(fence) < first("Holding"),
        "{out}"
    );
    std::thread::sleep(Duration::from_secs(10));
    let out = says(&log, fence);
    assert!(!out.contains("Every node runs with the hold"), "{out}");
    shop.live.release_puts();
    says(&log, "Every node runs with the hold");
    let lease = shop.live.store.get(&"prod/nodes/b".into()).await.unwrap();
    let lease = String::from_utf8(lease.bytes().await.unwrap().to_vec()).unwrap();
    assert!(lease.contains("\nfenced "), "{lease}");
    assert_eq!(run.wait().unwrap().code(), Some(0));
    println!("{}", says(&log, "\nkv/users: clean, open"));
    shop.ask(&node, "app", "PUT", "kv/key-1", "after");
}

/// Stopped by hand with the maps held, and again with one of them clean: the last words
/// say what is held and what to do, and the next run needs no more than to be started.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_that_is_interrupted_says_what_is_held() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    for map in ["orders", "users"] {
        shop.keeper_back(map, true);
    }
    // Between the hold and the repair. Even a late interrupt must precede the first call.
    shop.live
        .hold_matching(ASKS, |body| repair_of(body, "orders"));
    let (mut run, log) = shop.repairs("first.log", &[]);
    says(&log, "Every node runs with the hold");
    assert_eq!(interrupt(&mut run), Some(1));
    let out = says(&log, "stopped by you");
    let held = |map: &str, how: &str| {
        format!(
            "\nkv/{map}: {how}, HELD by this command. To go on, and open it once it is clean: \
             run this again\n"
        )
    };
    for map in ["orders", "users"] {
        assert!(out.contains(&held(map, "not repaired")), "{out}");
    }

    // Between the repair and the lift: the request for the second map waits in the
    // bucket's door.
    shop.live
        .hold_matching(ASKS, |body| repair_of(body, "users"));
    let (mut run, log) = shop.repairs("second.log", &[]);
    says(&log, "Every node runs with the hold");
    says(&log, "Repairing kv/users");
    let begun = Instant::now();
    while shop.live.held() == 0 {
        assert!(begun.elapsed().as_secs() < 60, "it does not ask for users");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(interrupt(&mut run), Some(1));
    shop.live.hold_puts(None);
    let out = says(&log, "stopped by you");
    println!("{out}");
    assert!(!out.contains("Holding"), "they are held: {out}");
    assert!(out.contains(&held("orders", "clean")), "{out}");
    assert!(out.contains(&held("users", "not repaired")), "{out}");

    let out = shop.repaired(0, &[]);
    for (map, class) in [("orders", "orders"), ("users", "app")] {
        assert!(out.contains(&format!("\nkv/{map}: clean, open")), "{out}");
        shop.ask(&node, class, "PUT", "kv/key-1", "after");
    }
}

/// A node that starts in the middle of a repair may have read the version from before the
/// hold: it is asked before the next map is touched, and the repair goes on once it runs
/// with the hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_starts_in_the_middle_of_a_repair_is_asked_first() {
    let shop = Shop {
        live: S3::start("live", "us-east-1").await,
        dir: tempfile::tempdir().unwrap(),
    };
    let node = shop.two_maps();
    for map in ["orders", "users"] {
        shop.keeper_back(map, true);
    }
    shop.live
        .hold_matching(ASKS, |body| repair_of(body, "orders"));
    let (mut run, log) = shop.repairs("repair.log", &[]);
    says(&log, "Every node runs with the hold");
    // The request for the first map waits in the bucket's door until the node is there.
    says(&log, "Repairing kv/orders");
    let begun = Instant::now();
    while shop.live.held() == 0 {
        assert!(begun.elapsed().as_secs() < 60, "it asks for nothing");
        std::thread::sleep(Duration::from_millis(5));
    }
    let _new = shop.node("b");
    let live = |line: &str| line.starts_with("b ") && line.contains(" yes ");
    let begun = Instant::now();
    while !shop.good(&["cluster", "status"]).lines().any(live) {
        assert!(begun.elapsed().as_secs() < 60, "the new node is not live");
    }
    shop.live.release_puts();
    assert_eq!(run.wait().unwrap().code(), Some(0));
    let out = says(&log, "\nkv/users: clean, open");
    println!("{out}");
    let at = |what: &str| {
        out.find(what)
            .unwrap_or_else(|| panic!("no {what:?}: {out}"))
    };
    let started = at("has started: asked first");
    assert!(
        at("Repairing kv/users") < started && out.contains("node b ("),
        "{out}"
    );
    // Settled anew, with the new node among those that say so.
    assert_eq!(
        out.matches("Every node runs with the hold").count(),
        2,
        "{out}"
    );
    assert!(shop.log("b").contains("serving the deployed version"));
    shop.ask(&node, "app", "PUT", "kv/key-1", "after");
}
