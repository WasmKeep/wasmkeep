//! `wasmkeep backup create --to-env` and `backup restore --from-env` as the
//! binary runs them (#892): the live buckets under the process's AWS_*
//! environment, the archive under a file's, each bucket with a key, a region
//! and an endpoint of its own.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::path::Path;
use std::process::Output;
use std::sync::Arc;

use object_store::ObjectStoreExt as _;
use object_store::path::Path as Key;
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

#[path = "../src/backup/tests/s3.rs"]
#[allow(dead_code)] // a module of two test crates
mod s3;
use s3::S3;

/// Runs `wasmkeep backup ARGS` with `env`'s settings and no other `AWS_*`. The
/// servers answer from the runtime's other threads.
fn backup(env: &S3, args: &[&str]) -> Output {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command
        .arg("backup")
        .args(args)
        .envs(env.settings())
        .output()
        .unwrap()
}

fn succeeded(output: &Output) {
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// An app of one actor under `prod` in `bucket`.
async fn seed(bucket: &S3, dir: &Path) {
    let state = StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: "acme".into(),
    };
    let mut db = Storage::new(StorageConfig::new(dir), state)
        .open("counter", "alice")
        .unwrap();
    db.exec("CREATE TABLE counts(n INTEGER)", &[]).unwrap();
    db.start_capture().unwrap();
    let id = SegmentId {
        generation: 1,
        txid: 1,
    };
    for (key, bytes) in [
        (
            format!("state/acme/shop/actors/counter/alice/{}", snapshot_key(id)),
            db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap(),
        ),
        ("apps/acme/shop/current".into(), b"v1 1 3\n".to_vec()),
        (
            "apps/acme/shop/v1/manifest".into(),
            b"wasmkeep-manifest 1\n".to_vec(),
        ),
    ] {
        let key = Key::parse(format!("prod/{key}")).unwrap();
        bucket.store.put(&key, bytes.into()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_restores_into_a_bucket_of_another_account_and_region() {
    let dir = tempfile::tempdir().unwrap();
    let live: Arc<S3> = S3::start("live", "us-east-1").await;
    let archive = S3::start("archive", "eu-west-3").await;
    let recovery = S3::start("recovery", "ap-south-1").await;
    seed(&live, &dir.path().join("data")).await;
    let file = dir.path().join("archive.env");
    std::fs::write(&file, archive.env_file()).unwrap();
    let file = file.to_str().unwrap();

    let create = [
        "create",
        "--bucket",
        "s3://live/prod",
        "--app",
        "acme/shop",
        "--to",
        "s3://archive/fleet",
        "--to-env",
        file,
    ];
    succeeded(&backup(&live, &create));

    let restore = [
        "restore",
        "--from",
        "s3://archive/fleet",
        "--app",
        "acme/shop",
        "--bucket",
        "s3://recovery/prod",
    ];
    // One environment reads one side only.
    let refused = backup(&recovery, &restore);
    assert!(!refused.status.success());
    assert_eq!(recovery.keys().await, [""; 0]);

    let with_file = [&restore[..], &["--from-env", file]].concat();
    succeeded(&backup(&recovery, &with_file));
    for key in live.keys().await {
        let bytes = async |bucket: &S3| {
            let key = Key::parse(&key).unwrap();
            bucket.store.get(&key).await.unwrap().bytes().await.unwrap()
        };
        assert_eq!(bytes(&live).await, bytes(&recovery).await, "{key}");
    }

    // In place: the undo run goes to the archive.
    let before = archive.keys().await;
    let in_place = [&with_file[..], &["--in-place"]].concat();
    succeeded(&backup(&recovery, &in_place));
    let added: Vec<String> = archive
        .keys()
        .await
        .into_iter()
        .filter(|key| !before.contains(key))
        .collect();
    for family in ["runs/", "before-restore/", "restoring/"] {
        let family = format!("fleet/{family}");
        assert!(
            added.iter().any(|key| key.starts_with(&family)),
            "{added:?}"
        );
    }
    for key in recovery.keys().await {
        assert!(!key.contains("before-restore/") && !key.contains("runs/"));
    }
    assert_eq!(archive.refused(), [""; 0]);
    assert_eq!(live.refused(), [""; 0]);
}
