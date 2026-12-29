//! `wasmkeep deploy --access/--config` and `serve --app`, run as binaries
//! against a real S3 API (ADR 0013).
//!
//! Skipped unless `WASMKEEP_TEST_S3_BUCKET` names a bucket; endpoint and
//! credentials come from `AWS_*` (see `.github/workflows/ci.yml`). Each run
//! writes under its own prefix.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
mod support;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn counter_wasm() -> PathBuf {
    prebuilt::guest("examples/counter", "counter")
}

fn deploy(url: &str, args: &[&str]) -> (bool, String, String) {
    deploy_app(url, "acme/shop", args)
}

fn deploy_app(url: &str, app: &str, args: &[&str]) -> (bool, String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(["deploy", "--app", app, "--bucket", url])
        .args(args)
        .output()
        .unwrap();
    (
        status.success(),
        String::from_utf8(stdout).unwrap(),
        String::from_utf8(stderr).unwrap(),
    )
}

/// `serve --app acme/shop` on a port it binds itself, to read from its
/// log with `support::listening_on`.
fn serve(url: &str, dir: &Path, extra: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    cmd.args(["serve", "--app", "acme/shop", "--bucket", url])
        .arg("--data-dir")
        .arg(dir)
        .args(["--listen", "127.0.0.1:0"])
        .args(extra);
    cmd
}

fn status(addr: SocketAddr, path: &str) -> Option<u16> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    s.read_to_string(&mut raw).ok()?;
    raw.split_whitespace().nth(1)?.parse().ok()
}

struct Killed(Child);
impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn rules_and_config_travel_with_deploys() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let url = format!("s3://{bucket}/deploy-config-{}-{now}", std::process::id());
    let wasm = counter_wasm();
    let dir = tempfile::tempdir().unwrap();
    let actor = format!("counter={}", wasm.display());

    let (ok, out, err) = deploy(&url, &["--actor", &actor]);
    assert!(ok, "{err}");
    assert!(out.contains("class counter: added"), "{out}");
    // Every deploy of this version marks the app (token 3, ADR 0022): rules
    // come with deploys from the first one, and --access is refused. A new
    // app is not told so: nothing changed for it.
    assert!(!out.contains("Access rules now come with deploys"), "{out}");
    let early = serve(
        &url,
        &dir.path().join("early"),
        &["--access", "counter=existing"],
    )
    .output()
    .unwrap();
    assert!(!early.status.success());
    let err = String::from_utf8(early.stderr).unwrap();
    assert!(err.contains("wasmkeep deploy --app acme/shop"), "{err}");

    // Rules and configuration, with no --actor: the classes are kept.
    let config = dir.path().join("counter.env");
    std::fs::write(
        &config,
        "# API_TOKEN=commented\nAPI_TOKEN=tok-12345\nURL=https://x.test\n",
    )
    .unwrap();
    let (ok, out, err) = deploy(
        &url,
        &[
            "--access",
            "counter=existing",
            "--config",
            &format!("counter={}", config.display()),
        ],
    );
    assert!(ok, "{err}");
    assert!(out.contains("access counter: open -> existing"), "{out}");
    assert!(out.contains("config counter: API_TOKEN added"), "{out}");
    assert!(!out.contains("Access rules now come with deploys"), "{out}");
    assert!(err.contains("API_TOKEN looks like a secret"), "{err}");
    assert!(
        !out.contains("tok-12345") && !err.contains("tok-12345"),
        "a value was printed"
    );

    // Rules deployed: --access is refused, with the command to run.
    let refused = serve(
        &url,
        &dir.path().join("late"),
        &["--access", "counter=open"],
    )
    .output()
    .unwrap();
    assert!(!refused.status.success());
    let err = String::from_utf8(refused.stderr).unwrap();
    assert!(err.contains("wasmkeep deploy --app acme/shop"), "{err}");

    // A node with no --access takes the deployed rules.
    let log = dir.path().join("node.log");
    let node = serve(&url, &dir.path().join("node"), &[])
        .env("RUST_LOG", "wasmkeep_server=info,wasmkeep=info")
        // The log goes to stderr.
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut node = Killed(node);
    let addr = support::listening_on(&mut node.0, &log, Duration::from_secs(60));
    let started = Instant::now();
    while status(addr, "/actor/counter/x").is_none() {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the node never answered"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(status(addr, "/actor/counter/nobody"), Some(404));
    let logged = std::fs::read_to_string(&log).unwrap();
    assert!(logged.contains("serving the deployed version"), "{logged}");
    assert!(
        logged.contains("access rules (deployed): classes open to outside requests:"),
        "{logged}"
    );
    assert!(logged.contains("existing actors only: counter"), "{logged}");
    assert!(
        logged.contains("monitor") || logged.contains("counter"),
        "{logged}"
    );
    assert!(!logged.contains("tok-12345"), "a value was logged");

    // A rollback that reopens the class is refused unless allowed.
    let (ok, _, err) = deploy(&url, &["--rollback"]);
    assert!(!ok);
    assert!(err.contains("counter (existing -> open)"), "{err}");
    let (ok, out, err) = deploy(&url, &["--rollback", "--allow-reopen"]);
    assert!(ok, "{err}");
    assert!(out.contains("access counter: existing -> open"), "{out}");
}

/// Writes `body` at `key` under the bucket prefix.
fn put(bucket: &str, key: &str, body: &str) {
    use object_store::ObjectStoreExt as _;
    use object_store::path::Path as StorePath;
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(store.put(&StorePath::from(key), body.to_owned().into()))
        .unwrap();
}

/// The current of `app` under the prefix.
fn current(bucket: &str, prefix: &str, app: &str) -> String {
    use object_store::ObjectStoreExt as _;
    use object_store::path::Path as StorePath;
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let r = store
                .get(&StorePath::from(format!("{prefix}/apps/{app}/current")))
                .await
                .unwrap();
            String::from_utf8(r.bytes().await.unwrap().to_vec()).unwrap()
        })
}

/// Apps of one tenant share a prefix (ADR 0022); a `current` from before
/// 0.4.0 is refused by `serve --app`.
#[test]
fn apps_of_a_tenant_share_a_prefix_and_old_currents_are_refused() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let prefix = format!("two-apps-{}-{now}", std::process::id());
    let url = format!("s3://{bucket}/{prefix}");
    let actor = format!("counter={}", counter_wasm().display());

    for app in ["acme/shop", "acme/admin", "acme/blog"] {
        let (ok, _, err) = deploy_app(&url, app, &["--actor", &actor]);
        assert!(ok, "{app}: {err}");
        assert!(!err.contains("apps of one tenant"), "{err}");
        let body = current(&bucket, &prefix, app);
        assert!(body.trim_end().ends_with(" 3"), "{app}: {body}");
    }
    let (ok, _, err) = deploy_app(&url, "acme-2/Admin", &["--actor", &actor]);
    assert!(!ok && err.contains("[a-z][a-z0-9-]{0,63}"), "{err}");

    // A current as 0.3 wrote it: refused at start, naming the command.
    let body = current(&bucket, &prefix, "acme/blog");
    let old = body.trim_end().trim_end_matches(" 3").to_owned() + " 2\n";
    put(&bucket, &format!("{prefix}/apps/acme/blog/current"), &old);
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(["serve", "--app", "acme/blog", "--bucket", &url])
        .arg("--data-dir")
        .arg(dir.path().join("data"))
        .args(["--listen", "127.0.0.1:0"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8(out.stderr).unwrap();
    assert!(err.contains("wasmkeep cluster migrate --bucket"), "{err}");
    assert!(err.contains("0.8.1"), "{err}");
}

/// `wasmkeep deploy` from a project file (ADR 0026), in its directory: the
/// plan before the switch, the version exactly the file (a class it lacks
/// removed, configuration it does not give removed, every rule written,
/// `internal` by default), the same file twice one version, and a node
/// serving its rules.
#[test]
fn a_deploy_from_the_file_is_the_file() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let url = format!("s3://{bucket}/project-file-{}-{now}", std::process::id());
    let wasm = counter_wasm();
    let dir = tempfile::tempdir().unwrap();

    // Before the file, with flags: c, d and old open, configuration on c.
    let config = dir.path().join("c.env");
    std::fs::write(&config, "MODE=fast\n").unwrap();
    let (ok, _, err) = deploy(
        &url,
        &[
            "--actor",
            &format!("c={}", wasm.display()),
            "--actor",
            &format!("d={}", wasm.display()),
            "--actor",
            &format!("old={}", wasm.display()),
            "--config",
            &format!("c={}", config.display()),
        ],
    );
    assert!(ok, "{err}");

    // The file: c open, d with no access (internal), old not there.
    let project = dir.path().join("app");
    std::fs::create_dir(&project).unwrap();
    std::fs::copy(&wasm, project.join("counter.wasm")).unwrap();
    std::fs::write(
        project.join("wasmkeep.toml"),
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n\n\
         [classes.c]\ncomponent = \"counter.wasm\"\naccess = \"open\"\n\
         build = \"echo built >> builds.txt\"\n\n\
         [classes.d]\ncomponent = \"counter.wasm\"\n",
    )
    .unwrap();
    let from_file = |extra: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .current_dir(&project)
            .args(["deploy", "--bucket", &url])
            .args(extra)
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    };
    let (ok, out, err) = from_file(&[]);
    assert!(ok, "{err}");
    let plan = out.find("before switching:").expect(&out);
    let switched = out.find("is current").expect(&out);
    assert!(plan < switched, "{out}");
    for want in [
        "class old: removed",
        "access d: open -> internal",
        "config c: MODE removed",
        "class old is not in",
    ] {
        let at = out.find(want).unwrap_or_else(|| panic!("{want}: {out}"));
        assert!(at < switched, "{want} after the switch: {out}");
    }
    assert_eq!(
        std::fs::read_to_string(project.join("builds.txt")).unwrap(),
        "built\n"
    );
    let first = current(&bucket, &url_prefix(&url), "acme/shop");
    // Every rule written in the version, `open` included.
    let rules = written_rules(&bucket, &url_prefix(&url));
    assert_eq!(
        rules,
        [
            ("c".to_owned(), "open".to_owned()),
            ("d".to_owned(), "internal".to_owned())
        ]
    );

    // The same file again: the same version.
    let (ok, out, err) = from_file(&[]);
    assert!(ok, "{err}");
    assert!(out.contains("nothing changed"), "{out}");
    assert_eq!(current(&bucket, &url_prefix(&url), "acme/shop"), first);

    // Flags beside the file are refused; --no-project takes them.
    let (ok, _, err) = from_file(&["--access", "c=internal"]);
    assert!(!ok && err.contains("--no-project"), "{err}");

    // A node serves the file's rules: d internal, c open.
    let log = dir.path().join("file-node.log");
    let node = serve(&url, &dir.path().join("node"), &[])
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut node = Killed(node);
    let addr = support::listening_on(&mut node.0, &log, Duration::from_secs(60));
    let started = Instant::now();
    while status(addr, "/actor/d/x") != Some(403) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "d never answered 403: {:?}",
            status(addr, "/actor/d/x")
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(status(addr, "/actor/c/x"), Some(200));
    assert_eq!(status(addr, "/actor/old/x"), Some(404));

    // A rollback runs no build and is refused: it would reopen d.
    let (ok, _, err) = from_file(&["--rollback"]);
    assert!(!ok, "{err}");
    assert!(err.contains("d (internal -> open)"), "{err}");
    assert_eq!(
        std::fs::read_to_string(project.join("builds.txt")).unwrap(),
        "built\nbuilt\n",
        "a rollback ran a build"
    );
}

/// The rules the current version of `acme/shop` writes, as `(class, rule)`.
fn written_rules(bucket: &str, prefix: &str) -> Vec<(String, String)> {
    let store: std::sync::Arc<dyn object_store::ObjectStore> = std::sync::Arc::new(
        object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .unwrap(),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let app = wasmkeep_server::apps::AppRef::new(store, prefix, "acme", "shop");
            let current = app.current().await.unwrap().unwrap();
            let manifest = app.manifest(&current.version).await.unwrap();
            manifest.access.into_iter().collect()
        })
}

/// The prefix of `s3://bucket/prefix`.
fn url_prefix(url: &str) -> String {
    url.splitn(4, '/').nth(3).unwrap_or_default().to_owned()
}

/// A node started before the app's first deploy waits for it and serves
/// it once it lands; a deploy that changes nothing says so and leaves the
/// sequence alone; a rollback names the versions it went from and to.
#[test]
fn nodes_start_before_the_first_deploy_and_deploys_say_what_they_did() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let url = format!("s3://{bucket}/first-deploy-{}-{now}", std::process::id());
    let wasm = counter_wasm();
    let dir = tempfile::tempdir().unwrap();
    let actor = format!("counter={}", wasm.display());

    // Nothing deployed: the node waits, saying for what.
    let log = dir.path().join("node.log");
    let node = serve(&url, &dir.path().join("node"), &[])
        .env("RUST_LOG", "wasmkeep_server=info,wasmkeep=info")
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut node = Killed(node);
    let waiting = format!(
        "waiting for the first deploy of acme/shop (wasmkeep deploy --app acme/shop --bucket {url} ...)"
    );
    let started = Instant::now();
    while !std::fs::read_to_string(&log).unwrap().contains(&waiting) {
        assert!(
            node.0.try_wait().unwrap().is_none(),
            "the node exited before the first deploy:\n{}",
            std::fs::read_to_string(&log).unwrap()
        );
        assert!(started.elapsed() < Duration::from_secs(60), "never waited");
        std::thread::sleep(Duration::from_millis(100));
    }

    // The first deploy lands: the node serves it.
    let (ok, out, err) = deploy(&url, &["--actor", &actor]);
    assert!(ok, "{err}");
    let first = out
        .lines()
        .find_map(|l| l.strip_prefix("acme/shop: version "))
        .and_then(|l| l.strip_suffix(" is current (deploy 1)"))
        .unwrap_or_else(|| panic!("{out}"))
        .to_owned();
    let addr = support::listening_on(&mut node.0, &log, Duration::from_secs(60));
    let started = Instant::now();
    while !status(addr, "/actor/counter/x").is_some_and(|s| s < 500) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the node never served the first deploy"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    // The same again: nothing changed, the sequence as it was.
    let (ok, out, err) = deploy(&url, &["--actor", &actor]);
    assert!(ok, "{err}");
    assert!(
        out.contains(&format!(
            "acme/shop: nothing changed: version {first} is already current (deploy 1)"
        )),
        "{out}"
    );
    assert!(
        current(&bucket, &url_prefix(&url), "acme/shop").starts_with(&format!("{first} 1 ")),
        "an unchanged deploy moved current"
    );

    // A change, then a rollback from it.
    let (ok, out, err) = deploy(&url, &["--access", "counter=existing"]);
    assert!(ok, "{err}");
    let second = out
        .lines()
        .find_map(|l| l.strip_prefix("acme/shop: version "))
        .and_then(|l| l.strip_suffix(" is current (deploy 2)"))
        .unwrap_or_else(|| panic!("{out}"))
        .to_owned();
    let (ok, out, err) = deploy(&url, &["--rollback", "--allow-reopen"]);
    assert!(ok, "{err}");
    assert!(
        out.contains(&format!(
            "rolled back acme/shop: {second} -> {first} (deploy 3), as version "
        )),
        "{out}"
    );
    assert!(!out.contains("is current"), "{out}");
    // Above its changes, the version it rolled back to.
    assert!(
        out.starts_with(&format!(
            "rolling back acme/shop to {first}:\n  access counter: "
        )),
        "{out}"
    );
}

/// ADR 0043, section 5: an app below 0.19 with actors in the bucket is refused
/// by a server without a cluster, before it touches a file of the app, and by a
/// node file's process for that app alone: the app beside it serves.
#[test]
fn an_app_below_the_oldest_floor_is_refused_alone() {
    use object_store::{ObjectStoreExt as _, path::Path as Key};
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let prefix = format!("old-app-{}-{now}", std::process::id());
    let url = format!("s3://{bucket}/{prefix}");
    let actor = format!("counter={}", counter_wasm().display());
    for app in ["acme/shop", "acme/blog"] {
        let (ok, _, err) = deploy_app(&url, app, &["--actor", &actor]);
        assert!(ok, "{err}");
    }
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .build()
        .unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        for (key, body) in [
            ("formats/acme/shop/floor", "wasmkeep-floor 1\n0.18\n"),
            ("state/acme/shop/owners/counter/x", "x"),
        ] {
            let key = Key::from(format!("{prefix}/{key}"));
            store.put(&key, body.into()).await.unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("alone");
    let refused = serve(&url, &data, &[]).output().unwrap();
    assert!(!refused.status.success());
    let err = String::from_utf8(refused.stderr).unwrap();
    assert!(err.contains("takes over an app from 0.19 on"), "{err}");
    let local = wasmkeep_server::local_app_dir(&data, "acme", "shop");
    assert!(!local.exists(), "{}", local.display());

    let (public, cluster) = (support::picked_port(), support::picked_port());
    let file = dir.path().join("wasmkeep-node.toml");
    std::fs::write(
        &file,
        format!(
            r#"
[process]
id = "edge"
data-dir = "data"

[listen]
public = "{public}"
public-advertise = "http://{public}"
cluster = "{cluster}"
cluster-advertise = "https://{cluster}"

[[app]]
name = "acme/shop"
node-id = "shop-1"
hostnames = ["shop.test"]
no-secrets = true

[[app]]
name = "acme/blog"
node-id = "blog-1"
hostnames = ["blog.test"]
no-secrets = true
"#
        ),
    )
    .unwrap();
    let log = dir.path().join("log");
    let out = std::fs::File::create(&log).unwrap();
    let mut node = Killed(
        Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["serve", "--bucket", &url, "--node-file"])
            .arg(&file)
            .arg("--cache-dir")
            .arg(dir.path().join("cache"))
            .stderr(out)
            .spawn()
            .unwrap(),
    );
    support::listening_on(&mut node.0, &log, Duration::from_secs(120));
    let started = Instant::now();
    let answer = |host: &str| {
        let mut s = TcpStream::connect(public).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let req =
            format!("GET /actor/counter/a/ HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        s.write_all(req.as_bytes()).unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).unwrap();
        raw.split_whitespace().nth(1).unwrap().to_owned()
    };
    while answer("blog.test") != "200" {
        let log = std::fs::read_to_string(&log).unwrap();
        assert!(started.elapsed() < Duration::from_secs(90), "{log}");
        std::thread::sleep(Duration::from_millis(500));
    }
    let said = std::fs::read_to_string(&log).unwrap();
    assert!(said.contains("takes over an app from 0.19 on"), "{said}");
    assert_ne!(answer("shop.test"), "200");
    assert!(node.0.try_wait().unwrap().is_none(), "{said}");
    rt.block_on(async {
        let lease = Key::from(format!("{prefix}/nodes/shop-1"));
        assert!(store.head(&lease).await.is_err(), "no lease written");
    });
}

/// `deploy --recreate` makes a deleted app again, and says which nodes had it before
/// and are too old for it now; not the one that is not.
#[test]
fn an_app_made_again_names_the_nodes_that_are_too_old_for_it() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let prefix = format!("recreate-{}-{now}", std::process::id());
    let url = format!("s3://{bucket}/{prefix}");
    for (id, version) in [
        ("old-one", "0.17.6"),
        ("this-one", wasmkeep_cluster::VERSION),
    ] {
        let lease = format!(
            "wasmkeep-node 3\nreleased beef\n1000\n{id}\nhttp://127.0.0.1:9\n{version}\n\
             acme/shop\n\n\nserving\n\ntake ends\n"
        );
        put(&bucket, &format!("{prefix}/nodes/{id}"), &lease);
    }
    put(
        &bucket,
        &format!("{prefix}/apps/acme/shop/deleted"),
        "wasmkeep-app-deleted 1\nby test\nat 5\nid 0a1b\n",
    );
    let actor = format!("counter={}", counter_wasm().display());
    // A write that was sent before the delete may land for 40 s after it.
    let started = Instant::now();
    let (out, err) = loop {
        let (ok, out, err) = deploy(&url, &["--recreate", "--actor", &actor]);
        if ok {
            break (out, err);
        }
        assert!(err.contains("deleted moments ago"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(90), "{err}");
        std::thread::sleep(Duration::from_secs(1));
    };
    assert!(out.contains("deploying it anew"), "{out}");
    let warning = err
        .lines()
        .find(|l| l.starts_with("warning: these nodes had the app before"))
        .unwrap_or_else(|| panic!("no warning: {err}"));
    assert!(warning.contains("old-one"), "{warning}");
    assert!(warning.contains("0.17.6"), "{warning}");
    assert!(!warning.contains("this-one"), "{warning}");
    // It is an app like another now: nothing is said twice.
    let (ok, _, err) = deploy(&url, &["--recreate", "--actor", &actor]);
    assert!(ok && !err.contains("these nodes had the app"), "{err}");
}
