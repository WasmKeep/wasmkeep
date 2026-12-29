//! An app that is encrypted in the bucket, from its first deploy to its next life: the commands
//! as an operator runs them, and real nodes. One that begins so, with its files (ADR 0063); and
//! one that is deleted and created again, while somebody who kept the old objects puts them back
//! (ADR 0051, section 8, rule 1).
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
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{StateKeys, Use};

struct Cluster {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    url: String,
    dir: tempfile::TempDir,
    key: PathBuf,
    secret: SecretsKey,
    keys: StateKeys,
}

struct Node {
    child: Child,
    addr: SocketAddr,
}

impl Node {
    fn send(&self, method: &str, actor: &str) -> (u16, String) {
        self.ask(method, &format!("/actor/counter/{actor}"), "")
    }

    fn ask(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let answer = support::request(self.addr, method, path, "", body);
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
    /// With `acme/shop` deployed and its state encrypted; `None` without a bucket to test on.
    async fn new() -> Option<Self> {
        let cluster = Self::empty().await?;
        cluster.deploys(&[]).unwrap();
        let root = StateRoot::new(&cluster.prefix, "acme", "shop");
        sealed_app::seal_line(&cluster.store, &root, &cluster.secret, Use::Sealed).await;
        Some(cluster)
    }

    /// Without any app.
    async fn empty() -> Option<Self> {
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
        Some(Self {
            keys: StateKeys::new(Arc::clone(&store), &prefix, "acme", "shop"),
            store,
            prefix,
            url,
            dir,
            key,
            secret,
        })
    }

    /// The same app under another prefix of the bucket.
    fn elsewhere(&self, name: &str) -> Self {
        let prefix = format!("{}-{name}", self.prefix);
        Self {
            keys: StateKeys::new(Arc::clone(&self.store), &prefix, "acme", "shop"),
            store: Arc::clone(&self.store),
            url: format!("{}-{name}", self.url),
            prefix,
            dir: tempfile::tempdir().unwrap(),
            key: self.key.clone(),
            secret: self.secret.clone(),
        }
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

    /// Draws the app's next data key, once the heartbeat of each node says that it serves such an
    /// app.
    fn rotates(&self) -> String {
        let yes = [&["--yes"][..], &self.key()].concat();
        let began = Instant::now();
        loop {
            match self.says(&["state", "rotate-key"], &yes) {
                Err(why) if began.elapsed() < Duration::from_secs(30) => {
                    assert!(why.contains("on every live node"), "{why}");
                    std::thread::sleep(Duration::from_secs(1));
                }
                rotated => return rotated.unwrap(),
            }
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
        while node.ask("GET", "/actor/nothing/nobody", "").0 == 503 {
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
    let rotated = cluster.rotates();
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

/// The files that the guest wrote are what `node` reads: one small, and one that went up in parts.
fn reads_the_files(node: &Node) {
    let blob = |path: &str| node.ask("GET", &format!("/actor/blob/x/{path}"), "");
    assert_eq!(blob("b/small"), (200, TEXT.into()));
    let sum: usize = (0..LARGE).map(|i| i % 251).sum();
    let large = format!("size={LARGE} read={LARGE} sum={sum}");
    assert_eq!(blob("stream/large"), (200, large));
    let link = blob("link/small").1;
    let at = link.find("/_wasmkeep/").unwrap();
    assert_eq!(node.ask("GET", &link[at..], ""), (200, TEXT.into()));
}

const TEXT: &str = "the-patients-name";
/// Past what goes in one request.
const LARGE: usize = 17 << 20;

/// An app that is encrypted at its first deploy, with everything that an operator does with it: two
/// nodes, a change of the data key, a look at its files, a backup, a restore elsewhere and in
/// place, and its next life.
#[tokio::test(flavor = "multi_thread")]
async fn s3_an_app_begins_encrypted_with_its_files() {
    let release = wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE;
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    if !skips::need(this >= release, "a build of 0.26 or later") {
        return;
    }
    let Some(cluster) = Cluster::empty().await else {
        return;
    };
    let guest = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/blob-actor",
        "blob_actor",
    );
    let actor = format!("blob={}", guest.display());
    let deploy = ["deploy", "--actor", &actor];
    let copy = cluster.dir.path().join("copy.key");
    std::fs::copy(&cluster.key, &copy).unwrap();
    let key = cluster.key();
    let flags = [&key[..], &["--key-is-backed-up", copy.to_str().unwrap()]].concat();
    let encrypt = [&["--encrypt"][..], &flags].concat();

    let refused = cluster.says(&deploy, &["--encrypt"]).unwrap_err();
    assert!(
        refused.contains("--secrets-key FILE --key-is-backed-up COPY"),
        "{refused}"
    );
    assert!(cluster.all("").await.is_empty());
    cluster.says(&deploy, &encrypt).unwrap();
    let status = cluster.says(&["state", "status"], &key).unwrap();
    assert!(status.contains("files are encrypted too"), "{status}");
    // Another deploy, without any key.
    cluster.says(&deploy, &["--encrypt"]).unwrap();

    let a = cluster.node("a");
    let b = cluster.node("b");
    let put = a.ask("PUT", "/actor/blob/x/b/small?type=text/plain", TEXT);
    assert_eq!(put.0, 200, "{}", put.1);
    let path = format!("/actor/blob/x/stream/large?n={LARGE}&chunk=65536");
    assert_eq!(a.ask("POST", &path, ""), (200, format!("ok {LARGE}")));
    a.stops();
    let began = Instant::now();
    while b.ask("GET", "/actor/blob/x/head/small", "").0 != 200 {
        assert!(began.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(500));
    }
    reads_the_files(&b);
    let blobs = cluster.all("state/acme/shop/blobs").await;
    assert_eq!(blobs.len(), 2);
    for (at, body) in cluster.all("state/acme/shop").await {
        let plain = body.windows(TEXT.len()).any(|part| part == TEXT.as_bytes());
        assert!(!plain, "{at}");
    }
    assert!(
        blobs
            .iter()
            .all(|(_, body)| body.starts_with(b"WKSEAL\0\x02"))
    );

    // The data key is changed for good. The files stay under the first one.
    let rotate = ["state", "rotate-key"];
    cluster.rotates();
    let finish = [&["--finish"][..], &key].concat();
    let began = Instant::now();
    while let Err(why) = cluster.says(&rotate, &finish) {
        assert!(why.contains("are still in the clear, or under"), "{why}");
        assert!(began.elapsed() < Duration::from_secs(420), "{why}");
        std::thread::sleep(Duration::from_secs(5));
    }
    assert_eq!(cluster.line().await, (1, 1));
    std::thread::sleep(Duration::from_secs(15));
    reads_the_files(&b);

    let files = cluster.says(&["app", "files"], &[&["--json"][..], &key].concat());
    let files = files.unwrap();
    let json = &files[files.find('{').unwrap()..=files.rfind('}').unwrap()];
    let files: serde_json::Value = serde_json::from_str(json).unwrap();
    assert_eq!(
        (&files["sealed_files"], &files["headers_checked"]),
        (&2.into(), &2.into())
    );
    assert_eq!(
        (&files["plain_files"], &files["by_key"]["0"]["files"]),
        (&0.into(), &2.into())
    );

    // A backup, all of it opened, and what it gives elsewhere and in place.
    let archive = format!("{}-archive", cluster.url);
    let create = [&["--to", &archive][..], &key].concat();
    let made = cluster.says(&["backup", "create"], &create).unwrap();
    assert!(made.contains("Its files are encrypted too"), "{made}");
    let from = ["backup", "verify", "--deep", "--from", &archive];
    let verified = wasmkeep(&[&from[..], &key].concat()).unwrap();
    assert!(verified.contains("Opened 2 sealed files"), "{verified}");
    b.stops();
    let other = cluster.elsewhere("copy");
    let restore = ["backup", "restore", "--from", &archive];
    let into = [&["--deploy", "backup"][..], &key].concat();
    other.says(&restore, &into).unwrap();
    let node = other.node("c");
    reads_the_files(&node);
    let put = node.ask("PUT", "/actor/blob/x/b/more", TEXT);
    assert_eq!(put.0, 200, "{}", put.1);
    node.stops();
    let began = Instant::now();
    let in_place = [&["--in-place"][..], &into].concat();
    while let Err(why) = cluster.says(&restore, &in_place) {
        // Its nodes stopped just now.
        assert!(began.elapsed() < Duration::from_secs(120), "{why}");
        std::thread::sleep(Duration::from_secs(5));
    }
    let node = cluster.node("d");
    reads_the_files(&node);
    node.stops();

    // The next life of the app takes no file of this one.
    let kept = cluster.all("state/acme/shop/blobs").await;
    let small = kept.iter().find(|(at, _)| at.as_ref().ends_with("/small"));
    let (at, body) = small.unwrap().clone();
    cluster.says(&["app", "delete"], &[]).unwrap();
    let again = [&["--recreate"][..], &encrypt].concat();
    let began = Instant::now();
    while let Err(why) = cluster.says(&deploy, &again) {
        assert!(why.contains("may still land"), "{why}");
        assert!(began.elapsed() < Duration::from_secs(60), "{why}");
        std::thread::sleep(Duration::from_secs(2));
    }
    assert_eq!(cluster.line().await, (2, 2));
    let node = cluster.node("e");
    let own = node.ask("PUT", "/actor/blob/x/b/own", TEXT);
    assert_eq!(own.0, 200, "{}", own.1);
    // Beside it, somebody puts the old one.
    let there = cluster.all("state/acme/shop/blobs").await;
    assert_eq!(there.len(), 1);
    let folder = there[0].0.as_ref().strip_suffix("/own").unwrap();
    let planted = StorePath::from(format!("{folder}/small"));
    assert_ne!(planted, at);
    cluster.store.put(&planted, body.into()).await.unwrap();
    let read = node.ask("GET", "/actor/blob/x/b/small", "");
    assert!(
        read.0 == 503 && read.1.contains("`small` does not open"),
        "{read:?}"
    );
    assert_eq!(
        node.ask("GET", "/actor/blob/x/b/own", ""),
        (200, TEXT.into())
    );
    node.stops();
    for cluster in [&other, &cluster, &cluster.elsewhere("archive")] {
        cluster.removes("").await;
    }
}

/// Runs a command that is of no app.
fn wasmkeep(args: &[&str]) -> Result<String, String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    let out = command.args(args).output().unwrap();
    let text = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    println!("$ wasmkeep {}\n{text}", args.join(" "));
    match out.status.success() {
        true => Ok(text),
        false => Err(text),
    }
}
