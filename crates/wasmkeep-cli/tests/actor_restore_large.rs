//! `wasmkeep actor restore` of an actor whose staged database is sent in
//! parts (8 MiB or more), in a bucket with a prefix: the binary, a node of
//! it, and small S3 servers.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
mod support;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStoreExt as _;
use object_store::path::Path as Key;
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::generation_floor::{GenerationFloor, Markers};
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::{FailUpload, S3};

/// Counted by the counter example when the history begins.
const SAVED: &str = "5";
const ACTOR: &str = "/actor/counter/alice";

fn wasmkeep(env: &S3) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command.envs(env.settings());
    command
}

fn restore(env: &S3, source: &[&str]) -> Output {
    wasmkeep(env)
        .args(["actor", "restore", "counter/alice", "--app", "acme/shop"])
        .args(["--bucket", "s3://live/prod"])
        .args(source)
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

fn counter_wasm() -> PathBuf {
    prebuilt::guest("examples/counter", "counter")
}

/// The counter's history under `prod`: 9 MiB that do not compress. Returns the checksum of
/// the database.
async fn seed(live: &S3, dir: &Path) -> u64 {
    let state = StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: "acme".into(),
    };
    let mut db = Storage::new(StorageConfig::new(dir), state)
        .open("counter", "alice")
        .unwrap();
    db.exec(
        "CREATE TABLE counter (id INTEGER PRIMARY KEY CHECK (id = 1), value INTEGER NOT NULL)",
        &[],
    )
    .unwrap();
    db.exec(&format!("INSERT INTO counter VALUES (1, {SAVED})"), &[])
        .unwrap();
    db.exec("CREATE TABLE filler (bytes BLOB)", &[]).unwrap();
    for _ in 0..9 {
        db.exec("INSERT INTO filler VALUES (randomblob(1048576))", &[])
            .unwrap();
    }
    db.start_capture().unwrap();
    let snapshot = db.snapshot().unwrap();
    let checksum = snapshot.post_apply.value();
    let ltx = snapshot.to_ltx(1, 1, 100).unwrap();
    assert!(ltx.len() > 8 << 20);
    let id = SegmentId {
        generation: 1,
        txid: 1,
    };
    let key = format!(
        "prod/state/acme/shop/actors/counter/alice/{}",
        snapshot_key(id)
    );
    let key = Key::parse(key).unwrap();
    live.store.put(&key, ltx.into()).await.unwrap();
    // As a node of this version leaves an app: it has no per-actor marker.
    let floor = GenerationFloor {
        generation: 1,
        markers: Markers::None,
    };
    let key = Key::from("prod/state/acme/shop/generation-floor");
    live.store.put(&key, floor.encode().into()).await.unwrap();
    checksum
}

/// The record that the hold of [`seed`] left when it let go of the actor. Without one, a
/// backup of an app that goes by its records cannot be certain of the history.
async fn let_go(live: &S3, checksum: u64) {
    use wasmkeep_cluster::recorded_head::{Completeness, Position, RecordedHead};
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation: 1,
        recorded: Some(RecordedHead {
            head: Position::Known {
                generation: 1,
                txid: 1,
                checksum,
            },
            set_at: 1,
            completeness: Completeness::Complete,
            ..RecordedHead::UNKNOWN
        }),
    };
    let key = Key::from("prod/state/acme/shop/owners/counter/alice");
    live.store.put(&key, record.encode().into()).await.unwrap();
}

fn outside(keys: Vec<String>) -> Vec<String> {
    keys.into_iter()
        .filter(|k| !k.starts_with("prod/"))
        .collect()
}

struct Killed(Child);
impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A node of the app, once it listens. Its address is named before it
/// starts, so another process can take the port first: then again.
fn serve(live: &S3, dir: &Path, log: &Path) -> (Killed, std::net::SocketAddr) {
    for _ in 0..5 {
        let addr = support::picked_port();
        let mut node = Killed(
            wasmkeep(live)
                .args(["serve", "--app", "acme/shop", "--bucket", "s3://live/prod"])
                .args(["--listen", &addr.to_string(), "--node-id", "a"])
                .args(["--advertise", &format!("http://{addr}")])
                .args(["--cluster-plaintext", "accept", "--blob-links", "node"])
                .arg("--data-dir")
                .arg(dir.join("data"))
                .env("RUST_LOG", "info")
                .stderr(std::fs::File::create(log).unwrap())
                .stdout(Stdio::null())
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

/// A node applies the request: from the actor's own history, then from an
/// archive in another account; the first right after the node started.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_of_9_mib_is_restored_under_a_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let live: Arc<S3> = S3::start("live", "us-east-1").await;
    let archive = S3::start("archive", "eu-west-3").await;
    let deploy = wasmkeep(&live)
        .args(["deploy", "--app", "acme/shop", "--bucket", "s3://live/prod"])
        .arg("--actor")
        .arg(format!("counter={}", counter_wasm().display()))
        .output()
        .unwrap();
    assert!(deploy.status.success(), "{}", text(&deploy));
    // After the first deploy, which begins the app at this version.
    let checksum = seed(&live, &dir.path().join("seed")).await;
    let_go(&live, checksum).await;
    let file = dir.path().join("archive.env");
    std::fs::write(&file, archive.env_file()).unwrap();
    let file = file.to_str().unwrap();
    let backup = wasmkeep(&live)
        .args(["backup", "create", "--app", "acme/shop"])
        .args(["--bucket", "s3://live/prod", "--to", "s3://archive/fleet"])
        .args(["--to-env", file])
        .output()
        .unwrap();
    assert!(backup.status.success(), "{}", text(&backup));

    let log = dir.path().join("node.log");
    let (_node, addr) = serve(&live, dir.path(), &log);
    let logged = || std::fs::read_to_string(&log).unwrap_or_default();
    let send = async |method: &str| {
        // 503 while the node starts, and for 31 s after a restore.
        for _ in 0..900 {
            match support::request(addr, method, ACTOR, "", "") {
                Some((200, body)) => return body.trim().to_owned(),
                Some((503, _)) | None => {}
                other => panic!("{other:?}\n{}", logged()),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("no answer\n{}", logged())
    };
    let from_archive = ["--from", "s3://archive/fleet", "--from-env", file];
    for source in [&["--txid", "1"][..], &from_archive] {
        assert_eq!(send("GET").await, SAVED);
        assert_eq!(send("POST").await, "6");
        let output = restore(&live, source);
        let restored = std::time::Instant::now();
        let text = text(&output);
        assert_eq!(outside(live.keys().await), [""; 0], "{source:?}: {text}");
        assert!(text.contains("Restored to txid 1 of"), "{source:?}: {text}");
        assert!(output.status.success(), "{text}");
        assert!(text.contains("answers again in about 31 seconds"), "{text}");
        assert_eq!(send("GET").await, SAVED, "{source:?}");
        // As the command says, less the moment it took to see the outcome.
        assert!(restored.elapsed() > Duration::from_secs(25), "{source:?}");
    }
    let sent = live.taken();
    let parts = sent
        .iter()
        .filter(|r| r.starts_with("PUT prod/state/acme/shop/restores/") && r.ends_with(".ltx"));
    assert_eq!(parts.count(), 4, "two parts for each restore");
    assert_eq!(live.open_uploads(), [""; 0]);
    assert_eq!(live.refused(), [""; 0]);
    assert_eq!(archive.refused(), [""; 0]);
}

/// A restore that could not be asked for leaves nothing of the database, wherever
/// it failed. One whose request is there may be carried out, though no node was told
/// of it: it stays whole, and the command says how to ask for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_of_a_staged_database_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    seed(&live, &dir.path().join("seed")).await;
    let floor = Key::from(format!("prod/{}", floor::relative_key("acme", "shop")));
    let oldest = floor::encode(floor::OLDEST);
    live.store.put(&floor, oldest.into()).await.unwrap();
    let before = live.keys().await;
    let requests = "prod/state/acme/shop/restores/";
    for (index, (what, puts, upload)) in [
        ("a part", None, Some(FailUpload::Part)),
        ("the completion", None, Some(FailUpload::Completed)),
        ("the request", Some(requests), None),
        ("the announcement", Some("prod/control/changed"), None),
    ]
    .into_iter()
    .enumerate()
    {
        live.fail_puts(puts);
        live.fail_upload(upload);
        let output = restore(&live, &["--txid", "1", "--no-wait"]);
        assert!(!output.status.success(), "{what}: {}", text(&output));
        assert_eq!(live.open_uploads(), [""; 0], "{what}");
        let mut keys = live.keys().await;
        if what == "the announcement" {
            let said = text(&output);
            let id = said.split("--resume ").nth(1).expect("its number");
            let id = id.split('`').next().unwrap();
            keys.retain(|key| !key.ends_with(&format!("/{id}")));
            keys.retain(|key| !key.ends_with(&format!("/{id}.ltx")));
            assert_eq!(live.keys().await.len(), keys.len() + 2, "{said}");
        }
        let attempts = index + 1;
        let total = keys.len();
        keys.retain(|key| !key.starts_with("prod/changes/acme/shop/"));
        assert_eq!(total - keys.len(), attempts * 2, "{what}");
        assert_eq!(keys, before, "{what}");
    }
}
