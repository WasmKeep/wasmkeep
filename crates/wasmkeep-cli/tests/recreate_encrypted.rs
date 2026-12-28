//! An app that is encrypted in the bucket (ADR 0051), deleted and created again: the commands
//! as an operator runs them, real nodes, and somebody who kept the old objects and puts them
//! back (section 8, rule 1).
//!
//! Skipped unless `WASMKEEP_TEST_S3_BUCKET` names a bucket (scripts/s3-suites.sh).
#![allow(clippy::unwrap_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "support/sealed_app.rs"]
mod sealed_app;
#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
mod support;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::state_keys::{StateKeys, Use};

struct Cluster {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    url: String,
    dir: tempfile::TempDir,
    key: PathBuf,
    keys: StateKeys,
}

struct Node {
    child: Child,
    addr: SocketAddr,
}

impl Node {
    fn send(&self, method: &str, actor: &str) -> (u16, String) {
        let path = format!("/actor/counter/{actor}");
        let answer = support::request(self.addr, method, &path, "", "");
        let (status, body) = answer.unwrap();
        (status, body.trim().to_owned())
    }

    /// Ends it as an operator does, all that it wrote being in the bucket then.
    fn stops(mut self) {
        let pid = rustix::process::Pid::from_raw(self.child.id() as i32).unwrap();
        rustix::process::kill_process(pid, rustix::process::Signal::TERM).unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

type Kept = Vec<(StorePath, Bytes)>;

impl Cluster {
    /// With `acme/shop` deployed and encrypted; `None` without a bucket to test on.
    async fn new() -> Option<Self> {
        let bucket = skips::var("WASMKEEP_TEST_S3_BUCKET")?;
        let id = wasmkeep_cluster::control::new_request_id();
        let prefix = format!("recreate-{id}");
        let store = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(&bucket)
            .build()
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        let dir = tempfile::tempdir().unwrap();
        let (secret, key) = sealed_app::secrets_key(dir.path(), "secrets.key");
        let url = format!("s3://{bucket}/{prefix}");
        let root = StateRoot::new(&prefix, "acme", "shop");
        let cluster = Self {
            keys: StateKeys::new(Arc::clone(&store), &prefix, "acme", "shop"),
            store,
            prefix,
            url,
            dir,
            key,
        };
        cluster.deploys(&[]).unwrap();
        sealed_app::seal_line(&cluster.store, &root, &secret, Use::Sealed).await;
        Some(cluster)
    }

    /// Runs `wasmkeep` on the app: what it printed, as an error if it failed.
    fn says(&self, command: &[&str], more: &[&str]) -> Result<String, String> {
        let of = ["--app", "acme/shop", "--bucket", &self.url];
        let args = [command, &of, more].concat();
        let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(&args)
            .output()
            .unwrap();
        let text = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
        // The commands' own words, to read with --no-capture.
        println!("$ wasmkeep {}\n{text}", args.join(" "));
        if out.status.success() {
            Ok(text)
        } else {
            Err(text)
        }
    }

    fn deploys(&self, more: &[&str]) -> Result<String, String> {
        let wasm = prebuilt::guest("examples/counter", "counter");
        let actor = format!("counter={}", wasm.display());
        self.says(&["deploy", "--actor", &actor], more)
    }

    fn key(&self) -> [&str; 2] {
        ["--secrets-key", self.key.to_str().unwrap()]
    }

    /// A node of the app, once it listens.
    fn node(&self, id: &str) -> Node {
        let addr = support::picked_port();
        let log = self.dir.path().join(format!("{id}.log"));
        let mut child = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["serve", "--app", "acme/shop", "--bucket", &self.url])
            .args(self.key())
            .arg("--data-dir")
            .arg(self.dir.path().join(id))
            .args(["--listen", &addr.to_string(), "--node-id", id])
            .args(["--advertise", &format!("http://{addr}")])
            .args(["--cluster-plaintext", "accept"])
            // The old history goes as soon as it is written again.
            .args(["--history-retention-secs", "0"])
            .env("RUST_LOG", "wasmkeep_server=info,wasmkeep=info")
            .stderr(std::fs::File::create(&log).unwrap())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let addr = support::listening_on(&mut child, &log, Duration::from_secs(90));
        let node = Node { child, addr };
        let began = Instant::now();
        // It has its lease and knows how the app stands.
        while node.send("GET", "nobody").0 == 503 {
            assert!(began.elapsed() < Duration::from_secs(30), "{id}");
            std::thread::sleep(Duration::from_millis(200));
        }
        node
    }

    fn at(&self, folder: &str) -> StorePath {
        StorePath::from(format!("{}/{folder}", self.prefix))
    }

    async fn all(&self, folder: &str) -> Kept {
        let listed = self.store.list(Some(&self.at(folder)));
        let mut all = Vec::new();
        for one in listed.try_collect::<Vec<_>>().await.unwrap() {
            let body = self.store.get(&one.location).await.unwrap().bytes().await;
            all.push((one.location, body.unwrap()));
        }
        all
    }

    async fn removes(&self, folder: &str) {
        for (at, _) in self.all(folder).await {
            self.store.delete(&at).await.unwrap();
        }
    }

    async fn puts(&self, objects: &Kept) {
        for (at, body) in objects {
            self.store.put(at, body.clone().into()).await.unwrap();
        }
    }

    /// The app's data key number, and the oldest that is taken.
    async fn line(&self) -> (u64, u64) {
        let line = self.keys.current().await.unwrap().unwrap();
        (line.number, line.oldest)
    }

    /// What the first app wrote, once its node has stopped.
    async fn first_app(&self) -> Kept {
        let node = self.node("old");
        for n in 1..=7 {
            assert_eq!(node.send("POST", "x"), (200, n.to_string()));
        }
        node.stops();
        let kept = self.all("state/acme/shop").await;
        assert!(kept.iter().any(|(_, body)| body.starts_with(b"WKSEAL")));
        kept
    }
}

/// `deploy --recreate`, as an operator runs it: refused without the secrets key, with the
/// command to run, and with it nothing of the deleted app opens. It waits 40 s after the
/// delete, as the product does.
#[tokio::test(flavor = "multi_thread")]
async fn s3_an_encrypted_app_is_created_again_with_its_key() {
    let Some(cluster) = Cluster::new().await else {
        return;
    };
    let kept = cluster.first_app().await;
    cluster.says(&["app", "delete"], &[]).unwrap();

    let refused = cluster.deploys(&["--recreate"]).unwrap_err();
    for part in [
        "acme/shop: it was encrypted",
        "wasmkeep deploy --app acme/shop --recreate --secrets-key FILE",
        "Nothing changed",
    ] {
        assert!(refused.contains(part), "{part}: {refused}");
    }
    assert_eq!(cluster.line().await, (0, 0));
    let refused = cluster.deploys(&[]).unwrap_err();
    assert!(refused.contains("was deleted"), "{refused}");

    let again = [&["--recreate"][..], &cluster.key()].concat();
    let began = Instant::now();
    while let Err(why) = cluster.deploys(&again) {
        assert!(why.contains("may still land"), "{why}");
        assert!(began.elapsed() < Duration::from_secs(60), "{why}");
        std::thread::sleep(Duration::from_secs(2));
    }
    assert_eq!(cluster.line().await, (1, 1));

    cluster.puts(&kept).await;
    let node = cluster.node("new");
    assert_eq!(node.send("GET", "x").0, 500);
    assert_eq!(node.send("POST", "y"), (200, "1".into()));
    node.stops();
    cluster.removes("").await;
}

/// An app that was created again by a `wasmkeep` from before that: the old app's state opens
/// in it. The guide's way out, `state rotate-key` and its `--finish`, closes it, and keeps
/// what the new app wrote.
#[tokio::test(flavor = "multi_thread")]
async fn s3_an_app_created_again_before_is_closed_by_a_new_data_key() {
    let Some(cluster) = Cluster::new().await else {
        return;
    };
    let kept = cluster.first_app().await;
    // What `app delete` and `deploy --recreate` of 0.22 to 0.25 left: nothing of the app but its
    // floor and its data keys, with the line as it was.
    cluster.removes("state/acme/shop").await;
    cluster.removes("apps/acme/shop").await;
    let marker = cluster.at("apps/acme/shop/recreated");
    let body = "wasmkeep-deleted 1\nat 1\nid 1\n";
    cluster.store.put(&marker, body.into()).await.unwrap();
    cluster.deploys(&[]).unwrap();
    assert_eq!(cluster.line().await, (0, 0));

    let fresh = cluster.all("state/acme/shop").await;
    cluster.puts(&kept).await;
    let node = cluster.node("open");
    assert_eq!(node.send("GET", "x"), (200, "7".into()), "the hole");
    node.stops();
    cluster.removes("state/acme/shop").await;
    cluster.puts(&fresh).await;

    let node = cluster.node("closed");
    assert_eq!(node.send("POST", "y"), (200, "1".into()));
    let rotate = ["state", "rotate-key"];
    // Until the node's heartbeat says that it serves such an app.
    let began = Instant::now();
    let yes = [&["--yes"][..], &cluster.key()].concat();
    let rotated = loop {
        match cluster.says(&rotate, &yes) {
            Err(why) if began.elapsed() < Duration::from_secs(30) => {
                assert!(why.contains("on every live node"), "{why}");
                std::thread::sleep(Duration::from_secs(1));
            }
            rotated => break rotated.unwrap(),
        }
    };
    assert!(rotated.contains("Every live node encrypts under data key 1"));
    // The other command that names an oldest number is no way out.
    let line = [&["--rewrite-current", "--oldest", "0"][..], &cluster.key()].concat();
    let refused = cluster.says(&["state", "seal"], &line).unwrap_err();
    assert!(refused.contains("nothing to write again"), "{refused}");

    assert_eq!(cluster.line().await, (1, 0));
    let finish = [&["--finish"][..], &cluster.key()].concat();
    let began = Instant::now();
    while let Err(why) = cluster.says(&rotate, &finish) {
        assert!(why.contains("are still in the clear, or under"), "{why}");
        assert!(began.elapsed() < Duration::from_secs(420), "{why}");
        std::thread::sleep(Duration::from_secs(5));
    }
    assert_eq!(cluster.line().await, (1, 1));

    // The node reads the line every few seconds: from then on it takes nothing older.
    std::thread::sleep(Duration::from_secs(15));
    cluster.puts(&kept).await;
    let x = node.send("GET", "x");
    println!("x answers {x:?}");
    assert_eq!(x.0, 500);
    assert_eq!(node.send("POST", "y"), (200, "2".into()));
    node.stops();
    let node = cluster.node("fresh");
    assert_eq!(node.send("GET", "x").0, 500);
    assert_eq!(node.send("GET", "y"), (200, "2".into()));
    node.stops();
    cluster.removes("").await;
}
