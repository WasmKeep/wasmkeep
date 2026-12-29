//! Stop the real timer at each archive write. Only loopback buckets are used.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "../src/backup/tests/s3.rs"]
mod s3;
#[path = "support/sealed_app.rs"]
mod sealed_app;

use object_store::{ObjectStoreExt as _, path::Path as Key};
use s3::S3;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, process::Stdio, sync::Arc, time::Duration};
use tokio::process::{Child, Command};
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

fn credentials(dir: &tempfile::TempDir, name: &str, data: String) {
    let file = dir.path().join(name);
    fs::write(&file, data).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

/// The timers here make a backup on every full hour. A test that runs across one gets a backup more
/// than it wrote about, so none begins in the last minute before it.
async fn away_from_the_hour() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let left = 3600 - now.as_secs() % 3600;
    if left <= 60 {
        tokio::time::sleep(Duration::from_secs(left + 1)).await;
    }
}

struct Timer {
    dir: tempfile::TempDir,
    live: Arc<S3>,
    archive: Arc<S3>,
    actor: Key,
}

fn cli(bucket: &S3) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (k, _) in std::env::vars_os().filter(|(k, _)| k.to_string_lossy().starts_with("AWS_")) {
        c.env_remove(k);
    }
    c.kill_on_drop(true).envs(bucket.settings());
    c
}

impl Timer {
    async fn new() -> Self {
        away_from_the_hour().await;
        let dir = tempfile::tempdir().unwrap();
        let live = S3::start("live", "us-east-1").await;
        let archive = S3::start("archive", "eu-west-3").await;
        credentials(&dir, "archive.env", archive.env_file());
        live.read_only("");
        let mut db = Storage::new(
            StorageConfig::new(dir.path()),
            StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "acme".into(),
            },
        )
        .open("counter", "alice")
        .unwrap();
        db.exec("CREATE TABLE counts AS SELECT 42 AS n", &[])
            .unwrap();
        db.set_alarm(123456).unwrap();
        db.start_capture().unwrap();
        let snapshot = snapshot_key(SegmentId {
            generation: 1,
            txid: 1,
        });
        let actor = Key::from(format!(
            "prod/state/acme/shop/actors/counter/alice/{snapshot}"
        ));
        let epoch = wasmkeep_server::blobs::epoch(None, None);
        for (k, v) in [
            (
                actor.clone(),
                db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap(),
            ),
            (
                Key::from("prod/apps/acme/shop/current"),
                b"v1 1 3\n".to_vec(),
            ),
            (
                Key::from("prod/apps/acme/shop/v1/manifest"),
                b"wasmkeep-manifest 1\n".to_vec(),
            ),
            (
                Key::from(format!(
                    "prod/state/acme/shop/blobs/{epoch}/_front/main/0/file"
                )),
                b"hello".to_vec(),
            ),
        ] {
            live.store.put(&k, v.into()).await.unwrap();
        }
        let t = Self {
            dir,
            live,
            archive,
            actor,
        };
        let mut child = t.start(&[]);
        t.wait(&mut child, "waiting").await;
        assert!(t.archive.taken().is_empty());
        child.kill().await.unwrap();
        // Put the first deadline in the past, without waiting an hour.
        let mut state = t.state();
        state["next"] = json!(state["next"].as_u64().unwrap() - 5 * 3600);
        t.write(&state);
        t
    }
    fn command(&self) -> Command {
        let mut c = cli(&self.live);
        c.current_dir(self.dir.path())
            .env("TMPDIR", self.dir.path())
            .args(["backup", "schedule", "--state", "timer"]);
        c
    }
    fn start(&self, extra: &[&str]) -> Child {
        self.command()
            .args([
                "--app",
                "acme/shop",
                "--bucket",
                "s3://live/prod",
                "--to",
                "s3://archive/shop",
                "--to-env",
                "archive.env",
                "--every-hours",
                "1",
                "--metrics-file",
                "shop.prom",
            ])
            .args(extra)
            .stdout(Stdio::inherit())
            .spawn()
            .unwrap()
    }
    fn state(&self) -> Value {
        let bytes = fs::read(self.dir.path().join("timer/state.json")).unwrap_or_default();
        serde_json::from_slice(&bytes).unwrap_or_default()
    }
    fn write(&self, s: &Value) {
        fs::write(self.dir.path().join("timer/state.json"), s.to_string()).unwrap();
    }
    async fn wait(&self, c: &mut Child, expected: &str) -> Value {
        // Failed publication and successful prune both drain late requests for 40s.
        for _ in 0..5500 {
            assert_eq!(c.try_wait().unwrap(), None, "waiting for {expected}");
            let s = self.state();
            if (expected == "held" && self.archive.held() > 0) || s["result"] == expected {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("waiting for {expected}: {}", self.state());
    }
    async fn interrupt(&self, at: &str, args: &[&str]) -> Value {
        self.archive.hold_suffix(Some(at));
        let mut child = self.start(args);
        let state = self.wait(&mut child, "held").await;
        child.kill().await.unwrap();
        self.archive.hold_suffix(None);
        assert_eq!(state["result"], "pending");
        assert!(state["last_verified"].is_null());
        state
    }
    async fn refused(&self) {
        let mut c = self.start(&[]);
        let s = self.wait(&mut c, "failed").await;
        assert!(s["last_verified"].is_null());
        assert!(
            !self
                .command()
                .arg("--status")
                .status()
                .await
                .unwrap()
                .success()
        );
        assert!(!self.archive.taken().iter().any(|k| k.contains("/prunes/")));
    }
}

#[tokio::test]
async fn kill_and_restart() {
    for at in ["/started", "/complete", "/root", "/latest", "/verified"] {
        let t = Timer::new().await;
        let pending = t.interrupt(at, &[]).await;
        let id = pending["id"].as_str().unwrap();
        let lock = Key::from("shop/prune-lock");
        let before = t.archive.store.get(&lock).await.ok().map(|r| r.meta.e_tag);
        if matches!(at, "/started" | "/complete") {
            t.refused().await;
        } else {
            // Recovery must read this ID even without latest or with a stale report.
            let _ = t.archive.store.delete(&Key::from("shop/latest")).await;
            let mut child = t.start(&[]);
            let s = t.wait(&mut child, "verified").await;
            assert_eq!(s["id"], id);
            assert!(s["last_verified"].is_number());
            let writes = t
                .archive
                .taken()
                .into_iter()
                .filter(|k| k == &format!("PUT shop/runs/{id}/verified"))
                .count();
            assert_eq!(writes, if at == "/verified" { 2 } else { 1 });
            assert_eq!(
                t.archive.store.get(&lock).await.ok().map(|r| r.meta.e_tag),
                before
            );
            if at == "/root" {
                t.restore(id).await;
            }
        }
        assert_eq!(
            t.archive
                .taken()
                .iter()
                .filter(|k| k.ends_with("/started") && k.starts_with("PUT "))
                .count(),
            1
        );
        assert!(
            t.live
                .taken()
                .iter()
                .all(|r| r.starts_with("GET ") || r.starts_with("HEAD "))
        );
    }
}

#[tokio::test]
async fn damaged_body_after_report() {
    let t = Timer::new().await;
    t.interrupt("/verified", &[]).await;
    let body = Key::from(format!("shop/data/{:x}", Sha256::digest(b"hello")));
    t.archive.store.put(&body, "HELLO".into()).await.unwrap();
    t.refused().await;
}

#[tokio::test]
async fn missing_key_after_publication() {
    let t = Timer::new().await;
    let (key, _) = sealed_app::secrets_key(t.dir.path(), "shop.key");
    let root = wasmkeep_cluster::state_root::StateRoot::new("prod", "acme", "shop");
    sealed_app::seal_app(
        &t.live.store,
        &root,
        &key,
        wasmkeep_server::state_keys::Use::Sealed,
    )
    .await;
    t.interrupt("/latest", &["--secrets-key", "shop.key"]).await;
    t.refused().await;
}

/// The body of an encrypted file is damaged where the app keeps it. The archive has the very bytes,
/// and no restore would take them: that is no verified backup, and nothing is removed for it.
#[tokio::test]
async fn an_encrypted_file_that_does_not_open_is_not_verified() {
    use wasmkeep_server::sealed::{ObjectName, file::seal_file};
    use wasmkeep_server::state_keys::Use;
    let t = Timer::new().await;
    let (key, _) = sealed_app::secrets_key(t.dir.path(), "shop.key");
    let root = wasmkeep_cluster::state_root::StateRoot::new("prod", "acme", "shop");
    let app = sealed_app::seal_app(&t.live.store, &root, &key, Use::SealedOnly).await;
    sealed_app::seal_files(&app, &key).await;
    let data_key = app.read(std::slice::from_ref(&key), 0).await.unwrap();
    let epoch = wasmkeep_server::blobs::epoch(None, None);
    let files = format!("prod/state/acme/shop/blobs/{epoch}/_front/main/0");
    t.live
        .store
        .delete(&Key::from(format!("{files}/file")))
        .await
        .unwrap();
    // The name is the app's. What the journal says is not made of it.
    let name = ObjectName::file(&root, "_front/main/0", "secrets key");
    let good = seal_file(&data_key, &name, "text/plain", b"hello").unwrap();
    let mut bad = good.clone();
    *bad.last_mut().unwrap() ^= 1;
    let at = Key::from(format!("{files}/secrets key"));
    let given = ["--secrets-key", "shop.key"];
    for (body, result) in [(good, "verified"), (bad, "failed")] {
        t.live.store.put(&at, body.into()).await.unwrap();
        let before = t.state();
        let mut timer = t.start(&given);
        let state = t.wait(&mut timer, result).await;
        timer.kill().await.unwrap();
        let id = state["id"].as_str().unwrap();
        let report = Key::from(format!("shop/runs/{id}/verified"));
        let report = t.archive.store.get(&report).await.unwrap();
        let report: Value = serde_json::from_slice(&report.bytes().await.unwrap()).unwrap();
        if result == "verified" {
            assert_eq!(report["sealed_files_opened"], 1);
            // The next slot is due.
            let mut next = state.clone();
            next["next"] = json!(next["next"].as_u64().unwrap() - 5 * 3600);
            t.write(&next);
        } else {
            assert_eq!(state["last_verified"], before["last_verified"]);
            assert_eq!(report["refused"], "archive verification failed");
        }
    }
}

/// The archive's check ends long after the copy began. How old the backup is counts from there: a
/// run that is verified late, or again, is no newer for it.
#[tokio::test]
async fn a_backup_verified_late_is_as_old_as_its_copy() {
    let t = Timer::new().await;
    let pending = t.interrupt("/verified", &[]).await;
    let id = pending["id"].as_str().unwrap();
    let complete = Key::from(format!("shop/runs/{id}/complete"));
    let complete = t.archive.store.get(&complete).await.unwrap();
    let complete: Value = serde_json::from_slice(&complete.bytes().await.unwrap()).unwrap();
    let began = complete["began_ms"].as_u64().unwrap() / 1000;
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let mut timer = t.start(&[]);
    let state = t.wait(&mut timer, "verified").await;
    // The metrics are written right after the state.
    let copy = async || loop {
        let metrics = fs::read_to_string(t.dir.path().join("shop.prom")).unwrap();
        let first = metrics.lines().next().unwrap().to_owned();
        if !first.ends_with(" 0") {
            return first;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let first = tokio::time::timeout(Duration::from_secs(20), copy()).await;
    let first = first.expect("the metrics never have a verified copy");
    timer.kill().await.unwrap();
    assert!(state["last_verified"].as_u64().unwrap() >= began + 2);
    assert_eq!(state["copy_began"], began);
    assert!(
        first.ends_with(&format!(" {began}")),
        "{first}, not {began}"
    );
}

#[tokio::test]
async fn partial_latest_is_never_success() {
    let t = Timer::new().await;
    t.live.store.put(&t.actor, "broken".into()).await.unwrap();
    let s = t.interrupt("/latest", &[]).await;
    let latest = t
        .archive
        .store
        .get(&Key::from("shop/latest"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&latest).unwrap()["run"],
        s["id"]
    );
    t.refused().await;
}

#[tokio::test]
async fn one_process_and_only_the_last_missed_slot() {
    let t = Timer::new().await;
    let next = t.state()["next"].as_u64().unwrap();
    let mut first = t.start(&[]);
    let state = t.wait(&mut first, "verified").await;
    assert_eq!(state["slot"], next + 4 * 3600);
    assert_eq!(state["next"], next + 5 * 3600);
    assert!(!t.start(&[]).wait().await.unwrap().success());
    assert!(
        t.command()
            .arg("--status")
            .status()
            .await
            .unwrap()
            .success()
    );
    assert!(!t.archive.taken().iter().any(|k| k.contains("/prunes/")));
    let metrics = fs::read_to_string(t.dir.path().join("shop.prom")).unwrap();
    assert_eq!(
        metrics,
        format!(
            "wasmkeep_backup_verified_copy_timestamp_seconds{{tenant=\"acme\",app=\"shop\"}} {}\nwasmkeep_backup_alert_after_seconds{{tenant=\"acme\",app=\"shop\"}} 93600\n",
            state["copy_began"]
        )
    );
    first.kill().await.unwrap();
    // The clock went back. The saved high water mark stays ahead of it.
    let mut future = state.clone();
    future["next"] = json!(next + 50 * 3600);
    future["copy_began"] = json!(next + 49 * 3600);
    t.write(&future);
    assert!(
        !t.command()
            .arg("--status")
            .status()
            .await
            .unwrap()
            .success()
    );
    fs::remove_file(t.dir.path().join("shop.prom")).unwrap();
    let mut backward = t.start(&[]);
    for _ in 0..500 {
        if t.dir.path().join("shop.prom").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(t.dir.path().join("shop.prom").exists());
    assert_eq!(t.state(), future);
    backward.kill().await.unwrap();
    let mut old = state;
    old["copy_began"] = json!(old["copy_began"].as_u64().unwrap() - 27 * 3600);
    t.write(&old);
    assert!(
        !t.command()
            .arg("--status")
            .status()
            .await
            .unwrap()
            .success()
    );
    assert!(
        t.command()
            .args(["--status", "--alert-after-hours", "28"])
            .status()
            .await
            .unwrap()
            .success()
    );
}

impl Timer {
    async fn restore(&self, id: &str) {
        let scratch = S3::start("scratch", "us-east-1").await;
        assert!(scratch.keys().await.is_empty());
        let out = cli(&scratch)
            .current_dir(self.dir.path())
            .args([
                "backup",
                "restore",
                "--from",
                "s3://archive/shop",
                "--from-env",
                "archive.env",
                "--app",
                "acme/shop",
                "--run",
                id,
                "--bucket",
                "s3://scratch/prod",
            ])
            .output()
            .await
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let out = cli(&scratch)
            .args([
                "cluster",
                "verify",
                "--deep",
                "--bucket",
                "s3://scratch/prod",
            ])
            .output()
            .await
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let path = self.dir.path().join("copy.db");
        wasmkeep_server::history::replay(
            &scratch.store,
            "prod/state/acme/shop/actors/counter/alice/",
            &path,
            1 << 25,
        )
        .await
        .unwrap();
        assert_eq!(
            wasmkeep_storage::readonly::backup_alarm(&path).unwrap().0,
            Some(123456)
        );
        let db = rusqlite::Connection::open(path).unwrap();
        let n: i64 = db
            .query_row("SELECT n FROM counts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 42);
        let keys = scratch.keys().await;
        assert!(keys.iter().any(|k| k.contains("/alarms/")));
        let file = keys
            .iter()
            .find(|k| k.ends_with("/_front/main/0/file"))
            .unwrap();
        assert_eq!(
            scratch
                .store
                .get(&Key::from(file.as_str()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            &b"hello"[..]
        );
    }
}

#[tokio::test]
async fn separate_prune_account_only_after_success() {
    let t = Timer::new().await;
    let mut old = Vec::new();
    for age in [8, 6] {
        let out = cli(&t.live)
            .current_dir(t.dir.path())
            .args([
                "backup",
                "create",
                "--app",
                "acme/shop",
                "--bucket",
                "s3://live/prod",
                "--to",
                "s3://archive/shop",
                "--to-env",
                "archive.env",
            ])
            .output()
            .await
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let data = t
            .archive
            .store
            .get(&Key::from("shop/latest"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let latest: Value = serde_json::from_slice(&data).unwrap();
        let start = format!("shop/runs/{}/started", latest["run"].as_str().unwrap());
        t.archive.age(start.clone(), age);
        old.push(start);
    }
    t.archive.prune_account("AKPRUNE", "test-secret-of-prune");
    let settings = t
        .archive
        .env_file()
        .replace("AKARCHIVE", "AKPRUNE")
        .replace("test-secret-of-archive", "test-secret-of-prune");
    credentials(&t.dir, "prune.env", settings);
    let args = ["--keep-days", "7", "--prune-env", "prune.env"];
    t.archive.hold_answers(Some("shop/prune-done/"));
    let mut child = t.start(&args);
    let s = t.wait(&mut child, "held").await;
    assert_eq!(s["result"], "verified");
    assert!(s["last_verified"].is_number());
    let requests = t.archive.taken();
    let report = requests
        .iter()
        .position(|k| k.ends_with("/verified") && k.starts_with("PUT "))
        .unwrap();
    let prune = requests
        .iter()
        .position(|k| k.starts_with("PUT shop/prunes/"))
        .unwrap();
    assert!(report < prune);
    let keys = t.archive.keys().await;
    assert!(!keys.contains(&old[0]));
    assert!(keys.contains(&old[1]));
    assert!(t.archive.refused().is_empty());
}

#[tokio::test]
async fn no_prune_on_failure_even_with_retention() {
    let t = Timer::new().await;
    credentials(
        &t.dir,
        "prune.env",
        t.archive
            .env_file()
            .replace("AKARCHIVE", "AKPRUNE")
            .replace("test-secret-of-archive", "test-secret-of-prune"),
    );
    t.live.store.put(&t.actor, "broken".into()).await.unwrap();
    let mut child = t.start(&["--keep-days", "7", "--prune-env", "prune.env"]);
    let s = t.wait(&mut child, "failed").await;
    assert!(s["last_verified"].is_null());
    assert!(!t.archive.taken().iter().any(|k| k.contains("/prunes/")));
}

#[tokio::test]
async fn kill_before_started_cannot_claim_another_run() {
    let t = Timer::new().await;
    let mut first = t.start(&[]);
    let previous = t.wait(&mut first, "verified").await;
    first.kill().await.unwrap();
    let mut due = previous.clone();
    due["next"] = json!(due["next"].as_u64().unwrap() - 3600);
    due["last_verified"] = json!(due["last_verified"].as_u64().unwrap() - 100);
    t.write(&due);
    t.archive.hold_puts(Some("shop/runs/"));
    let mut copy = t.start(&[]);
    let pending = t.wait(&mut copy, "held").await;
    assert_ne!(pending["id"], previous["id"]);
    copy.kill().await.unwrap();
    t.archive.hold_puts(None);
    let mut recovery = t.start(&[]);
    let failed = t.wait(&mut recovery, "failed").await;
    assert_eq!(failed["id"], pending["id"]);
    assert_eq!(failed["last_verified"], due["last_verified"]);
}

#[tokio::test]
async fn reject_bad_state_or_reused_credentials() {
    let t = Timer::new().await;
    let mut state = t.state();
    assert!(
        !t.start(&["--keep-days", "2", "--prune-env", "archive.env"])
            .wait()
            .await
            .unwrap()
            .success()
    );
    for (key, value) in [("identity", json!("other")), ("version", json!(2))] {
        let original = state[key].clone();
        state[key] = value;
        t.write(&state);
        assert!(!t.start(&[]).wait().await.unwrap().success());
        assert_eq!(t.state(), state);
        state[key] = original;
    }
    assert!(t.archive.taken().is_empty());
}

#[tokio::test]
async fn denied_report_stays_pending_until_verified() {
    let t = Timer::new().await;
    let pending = t.interrupt("/latest", &[]).await;
    let report = format!("shop/runs/{}/verified", pending["id"].as_str().unwrap());
    t.archive.fail_puts(Some(&report));
    let mut child = t.start(&[]);
    for _ in 0..500 {
        if t.archive.taken().contains(&format!("PUT {report}")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(t.archive.taken().contains(&format!("PUT {report}")));
    assert_eq!(t.state(), pending);
    t.archive.fail_puts(None);
    let success = t.wait(&mut child, "verified").await;
    assert_eq!(success["id"], pending["id"]);
    assert!(t.archive.keys().await.contains(&report));
}

#[tokio::test]
async fn a_stale_report_cannot_confirm_a_fresh_check() {
    let t = Timer::new().await;
    t.archive.say(|key| {
        key.ends_with("/verified")
            .then(|| r#"{"checked":1,"file_bodies":0,"at_ms":1}"#.to_owned())
    });
    let _child = t.start(&[]);
    let mut state = Value::Null;
    for _ in 0..500 {
        state = t.state();
        if matches!(state["result"].as_str(), Some("verified" | "failed")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state["result"], "failed");
    assert!(state["last_verified"].is_null());
}
