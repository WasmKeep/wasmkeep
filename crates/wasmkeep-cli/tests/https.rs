//! `wasmkeep serve --https-listen`, run as a binary: it serves with the files that it is
//! given, and nothing it writes anywhere holds the private key.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/acme.rs"]
mod acme;
#[path = "../../wasmkeep-server/tests/support/certificates.rs"]
mod certificates;
#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;

const NAME: &str = "shop.example";
const LIMIT: Duration = Duration::from_secs(120);

struct Setup {
    dir: tempfile::TempDir,
    cert: String,
    key: String,
}

impl Setup {
    fn new() -> Self {
        let (cert, key) = certificates::made(&[NAME], (-1, 90));
        let this = Self {
            dir: tempfile::tempdir().unwrap(),
            cert,
            key,
        };
        this.write("cert.pem", &this.cert, 0o644);
        this.write("key.pem", &this.key, 0o600);
        this
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }

    fn write(&self, name: &str, text: &str, mode: u32) {
        use std::os::unix::fs::PermissionsExt as _;
        let path = self.dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// `wasmkeep serve` with an HTTPS port and `args`, all of its log in `serve.log`.
    fn serve(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
        let (data, cache) = (self.path("data"), self.path("cache"));
        command
            .args(["serve", "--data-dir", &data, "--cache-dir", &cache])
            .args(["--https-listen", "127.0.0.1:0"])
            .args(["--tls-cert", &self.path("cert.pem")])
            .args(["--tls-key", &self.path("key.pem")])
            .args(args)
            // Keep TLS/key parsing and application logs at trace, but not
            // compiler IR: compiling the guest otherwise writes hundreds of
            // megabytes and the key scan can exceed the test's deadline.
            .env(
                "RUST_LOG",
                "trace,cranelift_codegen=off,cranelift_frontend=off,wasmtime_internal_cranelift=off,regalloc2=off",
            )
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(self.dir.path().join("serve.log")).unwrap());
        command
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("serve.log")).unwrap()
    }

    /// The ways the key could be written down: a piece of its secret number, as bytes, in
    /// hexadecimal, as a list of numbers, and any line of the file.
    fn traces(&self) -> Vec<Vec<u8>> {
        let lines: Vec<&str> = self.key.lines().collect();
        let body = lines[1..lines.len() - 1].concat();
        let der = base64::engine::general_purpose::STANDARD.decode(&body);
        let der = der.unwrap();
        // PKCS #8, then ECPrivateKey: an octet string of 32 bytes.
        let at = der.windows(2).position(|w| w == [0x04, 0x20]).unwrap() + 2;
        let piece = &der[at + 4..at + 16];
        let hex = |of: fn(&u8) -> String| piece.iter().map(of).collect::<String>().into_bytes();
        let numbers: Vec<String> = piece.iter().map(u8::to_string).collect();
        let mut all = vec![
            piece.to_vec(),
            hex(|b| format!("{b:02x}")),
            hex(|b| format!("{b:02X}")),
            numbers.join(", ").into_bytes(),
            numbers.join(",").into_bytes(),
        ];
        // The line with the end of the number, wherever it is cut.
        let secret = &body.as_bytes()[48..80];
        all.extend(secret.windows(16).step_by(4).map(<[u8]>::to_vec));
        all
    }

    fn assert_no_key(&self, what: &str, bytes: &[u8]) {
        for trace in self.traces() {
            let found = bytes.windows(trace.len()).any(|w| w == trace);
            assert!(!found, "the private key is in {what}");
        }
    }

    /// Every file under the test's directory but the key's own.
    fn assert_no_key_in_files(&self, dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                self.assert_no_key_in_files(&path);
            } else if path != self.dir.path().join("key.pem") {
                let bytes = std::fs::read(&path).unwrap_or_default();
                self.assert_no_key(&path.display().to_string(), &bytes);
            }
        }
    }
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// What follows `mark` in the log, once it is there: a node says each of its ports by itself,
/// the HTTPS one after the public one.
fn said_after(log: &Path, mark: &str) -> String {
    let started = std::time::Instant::now();
    loop {
        let text = std::fs::read_to_string(log).unwrap();
        // Whole only once something ends it.
        if let Some((_, rest)) = text.split_once(mark)
            && let Some(end) = rest.find(|c: char| c.is_whitespace() || c == '\u{1b}')
        {
            return rest[..end].to_owned();
        }
        assert!(started.elapsed() < LIMIT, "no `{mark}`: {text}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The address of the HTTPS port, from the log.
fn https_of(log: &Path) -> SocketAddr {
    said_after(log, "listening on https://").parse().unwrap()
}

async fn asked(setup: &Setup, at: SocketAddr, path: &str) -> (u16, String) {
    let root = reqwest::Certificate::from_pem(setup.cert.as_bytes()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([root])
        .resolve(NAME, at)
        .build()
        .unwrap();
    let url = format!("https://{NAME}:{}{path}", at.port());
    let r = client.get(url).send().await.unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

fn counter() -> PathBuf {
    prebuilt::guest("examples/counter", "counter")
}

#[tokio::test(flavor = "multi_thread")]
async fn it_serves_and_its_key_is_in_no_log_and_no_error() {
    let setup = Setup::new();
    // The key itself is what the search finds.
    let found = setup.traces().len();
    let own = setup.key.replace('\n', "");
    let own = own.as_bytes();
    let hits = |t: &Vec<u8>| own.windows(t.len()).any(|w| w == t);
    assert!(
        setup.traces().iter().filter(|t| hits(t)).count() >= 4,
        "{found}"
    );

    let actor = format!("counter={}", counter().display());
    let plain = ["--listen", "127.0.0.1:0", "--actor", actor.as_str()];
    let mut child = Running(setup.serve(&plain).spawn().unwrap());
    let log = setup.dir.path().join("serve.log");
    support::listening_on(&mut child.0, &log, LIMIT);
    let at = https_of(&log);
    assert_eq!(asked(&setup, at, "/actor/counter/a").await.0, 200);
    // A client that does not know the certificate, and one that speaks no TLS.
    assert!(reqwest::get(format!("https://{at}/")).await.is_err());
    assert!(reqwest::get(format!("http://{at}/")).await.is_err());
    drop(child);
    let said = setup.log();
    assert!(said.contains("handshake failed"), "{said}");
    setup.assert_no_key("the log", said.as_bytes());

    // What cannot be started says why, and nothing of the key.
    let half = setup.key.len() / 2;
    let one_line = setup.key.replace('\n', " ");
    for (key, mode, why) in [
        (setup.key.as_str(), 0o644, "holds a private key"),
        (&setup.key[..half], 0o600, "no whole private key"),
        (&one_line, 0o600, "no whole private key"),
        (&setup.cert, 0o600, "no whole private key"),
    ] {
        setup.write("key.pem", key, mode);
        let status = setup.serve(&plain).status().unwrap();
        assert!(!status.success());
        let said = setup.log();
        assert!(said.contains(why), "{said}");
        setup.assert_no_key("an error", said.as_bytes());
    }
    // A key in the certificate's place.
    setup.write("key.pem", &setup.key, 0o600);
    setup.write("cert.pem", &setup.key, 0o644);
    assert!(!setup.serve(&plain).status().unwrap().success());
    setup.assert_no_key("an error", setup.log().as_bytes());
}

fn wasmkeep(args: &[&str]) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(args)
        .output();
    let out = out.unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

/// A node on a bucket, and a backup of its app: the key is in neither, nor in what is on
/// the node's disk. Needs an S3 bucket (`scripts/s3-suites.sh`).
#[tokio::test(flavor = "multi_thread")]
async fn the_key_is_in_no_bucket_and_no_backup() {
    use futures_util::TryStreamExt as _;
    use object_store::{ObjectStore as _, ObjectStoreExt as _};
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let setup = Setup::new();
    let base = format!("https-{}", wasmkeep_cluster::control::new_request_id());
    let (live, archive) = (
        format!("s3://{bucket}/{base}/live"),
        format!("s3://{bucket}/{base}/archive"),
    );
    let actor = format!("counter={}", counter().display());
    wasmkeep(&[
        "deploy",
        "--app",
        "acme/shop",
        "--bucket",
        &live,
        "--actor",
        &actor,
    ]);
    let (plain, cluster) = (support::picked_port(), support::picked_port());
    let args = [
        "--app",
        "acme/shop",
        "--bucket",
        &live,
        "--node-id",
        "a",
        "--listen",
        &plain.to_string(),
        "--advertise",
        &format!("http://{plain}"),
        "--cluster-listen",
        &cluster.to_string(),
        "--cluster-advertise",
        &format!("https://{cluster}"),
    ];
    let mut child = Running(setup.serve(&args).spawn().unwrap());
    let log = setup.dir.path().join("serve.log");
    support::listening_on(&mut child.0, &log, LIMIT);
    let at = https_of(&log);
    assert_eq!(asked(&setup, at, "/actor/counter/a").await.0, 200);
    let cache = setup.path("backup-cache");
    let backup = [
        "backup",
        "create",
        "--bucket",
        &live,
        "--to",
        &archive,
        "--app",
        "acme/shop",
        "--cache",
        &cache,
    ];
    let out = wasmkeep(&backup);
    setup.assert_no_key("what backup prints", &[out.stdout, out.stderr].concat());

    let s3 = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    let under = object_store::path::Path::from(base);
    let all: Vec<_> = s3.list(Some(&under)).try_collect().await.unwrap();
    let is_in = |part: &str| all.iter().any(|m| m.location.as_ref().contains(part));
    assert!(is_in("/live/nodes/") && is_in("/archive/"), "{all:?}");
    for meta in &all {
        let body = s3.get(&meta.location).await.unwrap().bytes().await.unwrap();
        setup.assert_no_key(meta.location.as_ref(), &body);
    }
    drop(child);
    setup.assert_no_key_in_files(setup.dir.path());
    for meta in &all {
        // The node may have removed some since.
        let _ = s3.delete(&meta.location).await;
    }
}

/// Two nodes with `[certificates]` in their files, and an authority on this machine that asks
/// both for the answer: one orders, both serve it, and after a restart at once. Needs an S3
/// bucket (`scripts/s3-suites.sh`).
#[tokio::test(flavor = "multi_thread")]
async fn two_nodes_order_one_certificate_and_both_serve_it() {
    use futures_util::TryStreamExt as _;
    use object_store::{ObjectStore as _, ObjectStoreExt as _};
    const HOST: &str = "shop.localhost";
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).display().to_string();
    let base = format!("ordered-{}", wasmkeep_cluster::control::new_request_id());
    let live = format!("s3://{bucket}/{base}");
    let of_app = ["--app", "acme/shop", "--bucket", &live];
    let actor = format!("counter={}", counter().display());
    wasmkeep(&[&["deploy", "--actor", &actor], &of_app[..]].concat());
    wasmkeep(&["secrets", "new-key", "--out", &path("shop.key")]);

    // Each node answers for the other's order too: the two answers are the same.
    let plain = [support::picked_port(), support::picked_port()];
    let answers = Arc::<Mutex<Vec<String>>>::default();
    let heard = Arc::clone(&answers);
    let authority = acme::Authority::new(move |host, token| {
        let heard = Arc::clone(&heard);
        Box::pin(async move {
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let mut said = Vec::new();
            for at in plain {
                let url = format!("http://{at}/.well-known/acme-challenge/{token}");
                // The other node may not listen yet.
                let text = loop {
                    let sent = client.get(&url).header("Host", &host).send().await;
                    match sent {
                        Ok(said) if said.status() == 200 => break said.text().await.unwrap(),
                        Ok(said) => panic!("{at}: {}", said.status()),
                        Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    }
                };
                said.push(text);
            }
            heard.lock().unwrap().extend(said.clone());
            (said[0] == said[1]).then(|| said.remove(0))
        })
    });
    let directory = authority.clone().listens().await;

    let start = |i: usize, agreed: bool| {
        let id = ["a", "b"][i];
        let (public, cluster) = (support::picked_port(), support::picked_port());
        let file = format!(
            "[process]\nid = \"{id}\"\ndata-dir = \"data-{id}\"\n\
             [listen]\npublic = \"{public}\"\npublic-advertise = \"http://{public}\"\n\
             cluster = \"{cluster}\"\ncluster-advertise = \"https://{cluster}\"\n\
             https = \"127.0.0.1:0\"\nhttp = \"{}\"\n\
             [certificates]\nauto = true\nterms-agreed = {agreed}\nauthority = \"{directory}\"\n\
             [[app]]\nname = \"acme/shop\"\nnode-id = \"{id}\"\nhostnames = [\"{HOST}\"]\n\
             secrets-key = [\"shop.key\"]\n",
            plain[i]
        );
        std::fs::write(path(&format!("{id}.toml")), file).unwrap();
        let log = std::fs::File::create(path(&format!("{id}.log"))).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["serve", "--bucket", &live, "--cache-dir", &path("cache")])
            .args(["--node-file", &path(&format!("{id}.toml"))])
            .stdout(Stdio::null())
            .stderr(log)
            .spawn();
        Running(child.unwrap())
    };
    let log = |id: &str| std::fs::read_to_string(path(&format!("{id}.log"))).unwrap();
    let mut refused = start(0, false);
    assert!(!refused.0.wait().unwrap().success());
    let terms = directory.replace("/directory", "/terms");
    assert!(log("a").contains(&terms), "{}", log("a"));

    let get = async |at: SocketAddr| {
        let root = reqwest::Certificate::from_pem(authority.root().as_bytes()).unwrap();
        let client = reqwest::Client::builder()
            .no_proxy()
            .tls_certs_only([root])
            .resolve(HOST, at)
            .build()
            .unwrap();
        let url = format!("https://{HOST}:{}/actor/counter/a", at.port());
        client.get(url).send().await.map(|r| r.status().as_u16())
    };
    let mut nodes = [start(0, true), start(1, true)];
    for (node, id) in nodes.iter_mut().zip(["a", "b"]) {
        support::listening_on(
            &mut node.0,
            dir.path().join(format!("{id}.log")).as_path(),
            LIMIT,
        );
    }
    let begun = std::time::Instant::now();
    for id in ["a", "b"] {
        let at = https_of(Path::new(&path(&format!("{id}.log"))));
        while get(at).await.ok() != Some(200) {
            let both = format!("{}\n{}", log("a"), log("b"));
            assert!(begun.elapsed() < LIMIT, "{id} does not serve it: {both}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    let ordered = |id: &str| log(id).contains(&format!("certificate {HOST}: new"));
    assert!(ordered("a") != ordered("b"), "one node orders");
    assert_eq!((authority.accounts(), authority.issued().len()), (1, 1));
    assert_eq!(answers.lock().unwrap().len(), 2);

    let said = wasmkeep(&["cluster", "status", "--bucket", &live]).stdout;
    let said = String::from_utf8(said).unwrap();
    let line = said.lines().find(|l| l.starts_with(HOST));
    assert!(line.is_some_and(|l| l.ends_with("well")), "{said}");
    let retry = ["certificate", "retry", "--host", HOST];
    let said = wasmkeep(&[&retry, &of_app[..]].concat()).stdout;
    let said = String::from_utf8(said).unwrap();
    // It waited for half a day, as after every certificate.
    assert!(said.contains("it waited until"), "{said}");

    // The first request after a restart is answered with it.
    drop(nodes);
    let mut node = start(0, true);
    support::listening_on(&mut node.0, dir.path().join("a.log").as_path(), LIMIT);
    assert_eq!(get(https_of(Path::new(&path("a.log")))).await.unwrap(), 200);
    assert_eq!(authority.issued().len(), 1);
    drop(node);

    let s3 = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    let under = object_store::path::Path::from(base);
    let all: Vec<_> = s3.list(Some(&under)).try_collect().await.unwrap();
    for meta in &all {
        let _ = s3.delete(&meta.location).await;
    }
}

/// The guide's way, but for certbot itself, which needs a public name: the first
/// certificate is one that `openssl` signs, the node answers a challenge from the folder
/// that certbot writes to, and the guide's hook brings the renewed pair, from links as
/// certbot keeps them. The node takes it soon, and an open connection stays.
#[tokio::test(flavor = "multi_thread")]
async fn the_guides_hook_brings_a_renewed_certificate() {
    let guide = include_str!("../../../docs/deploy/https.md");
    let hook = guide
        .split("<!-- test: certificate-hook -->\n```bash\n")
        .nth(1);
    let hook = hook.unwrap().split("```").next().unwrap();
    // Root's files with the service's group, which this test is not root to make.
    let hook = hook.replace("-m 640", "-m 600");
    let mut setup = Setup::new();
    setup.write("hook", &hook, 0o755);
    let openssl = guide.split("sudo openssl req").nth(1).unwrap();
    let openssl = openssl.split("sudo chown").next().unwrap();
    let openssl = openssl
        .replace("/etc/wasmkeep/tls", &setup.path("."))
        .replace("shop.example.com", NAME);
    let made = Command::new("sh")
        .args(["-c", &format!("openssl req{openssl}")])
        .output()
        .unwrap();
    assert!(made.status.success(), "{made:?}");
    let first = std::fs::read_to_string(setup.path("cert.pem")).unwrap();
    let renewed = std::mem::replace(&mut setup.cert, first);
    let key = setup.key.clone();
    std::fs::set_permissions(
        setup.path("key.pem"),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .unwrap();

    let actor = format!("counter={}", counter().display());
    let webroot = setup.path("acme");
    let args = [
        "--listen",
        "127.0.0.1:0",
        "--actor",
        &actor,
        "--http-listen",
        "127.0.0.1:0",
        "--acme-webroot",
        &webroot,
    ];
    let mut child = Running(setup.serve(&args).spawn().unwrap());
    let log = setup.dir.path().join("serve.log");
    support::listening_on(&mut child.0, &log, LIMIT);
    let https = https_of(&log);
    // As `curl -k`: it is its own authority, which no client takes.
    let any = reqwest::Client::builder()
        .no_proxy()
        .tls_danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let health = any.get(format!("https://{https}/_wasmkeep/health"));
    assert_eq!(health.send().await.unwrap().status(), 200);
    let of = Path::new(&webroot).join(".well-known/acme-challenge");
    std::fs::create_dir_all(&of).unwrap();
    std::fs::write(of.join("token"), "token.thumbprint").unwrap();
    let http = said_after(&log, "clients of http://");
    let url = format!("http://{http}/.well-known/acme-challenge/token");
    let answer = reqwest::get(url).await.unwrap().text().await.unwrap();
    assert_eq!(answer, "token.thumbprint");

    // certbot keeps versions in archive/, and links to them in live/.
    let (archive, live) = (
        setup.dir.path().join("archive"),
        setup.dir.path().join("live"),
    );
    std::fs::create_dir_all(&archive).unwrap();
    std::fs::create_dir_all(&live).unwrap();
    for (name, text) in [("fullchain", &renewed), ("privkey", &key)] {
        let kept = archive.join(format!("{name}2.pem"));
        std::fs::write(&kept, text).unwrap();
        std::os::unix::fs::symlink(&kept, live.join(format!("{name}.pem"))).unwrap();
    }
    let group = Command::new("id").arg("-g").output().unwrap().stdout;
    let ran = Command::new(setup.path("hook"))
        .env("RENEWED_LINEAGE", &live)
        .env("WASMKEEP_TLS", setup.dir.path())
        .env("WASMKEEP_GROUP", String::from_utf8(group).unwrap().trim())
        .output()
        .unwrap();
    assert!(ran.status.success(), "{ran:?}");
    setup.cert = renewed;
    let started = std::time::Instant::now();
    while !setup.log().contains("a new certificate") {
        assert!(started.elapsed() < Duration::from_secs(90));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // The renewed one alone is trusted now.
    assert_eq!(asked(&setup, https, "/actor/counter/a").await.0, 200);
}
