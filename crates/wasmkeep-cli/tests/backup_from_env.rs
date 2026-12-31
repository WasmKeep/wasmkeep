//! `wasmkeep backup create --to-env`, `backup restore --from-env` and `actor
//! restore --from-env` as the binary runs them (#892): the live buckets under the process's AWS_*
//! environment, the archive under a file's, each bucket with a key, a region
//! and an endpoint of its own.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::path::Path;
use std::process::Output;
use std::sync::Arc;

use object_store::ObjectStoreExt as _;
use object_store::path::Path as Key;
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

fn backup(env: &S3, args: &[&str]) -> Output {
    wasmkeep(&env.settings(), &[&["backup"], args].concat())
}

/// Runs `wasmkeep ARGS` with the settings `env` and no other `AWS_*`. The
/// servers answer from the runtime's other threads.
fn wasmkeep(env: &[(String, String)], args: &[&str]) -> Output {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command
        .args(args)
        .envs(env.iter().cloned())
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

fn changes(bucket: &S3, url: &str, scope: &str) -> Vec<serde_json::Value> {
    let result = wasmkeep(
        &bucket.settings(),
        &["app", "changes", "--bucket", url, scope, "--json"],
    );
    succeeded(&result);
    serde_json::from_slice(&result.stdout).unwrap()
}

async fn object_json(bucket: &S3, key: &str) -> serde_json::Value {
    let object = bucket.store.get(&Key::from(key)).await.unwrap();
    serde_json::from_slice(&object.bytes().await.unwrap()).unwrap()
}

/// An app of one actor under `prod` in `bucket`, finalized.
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
        (
            floor::relative_key("acme", "shop"),
            floor::encode(floor::OLDEST),
        ),
    ] {
        let key = Key::parse(format!("prod/{key}")).unwrap();
        bucket.store.put(&key, bytes.into()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduled_backups_need_no_history_rights() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    let archive = S3::start("archive", "eu-west-3").await;
    seed(&live, &dir.path().join("data")).await;
    live.read_only("prod/changes/");
    archive.read_only("fleet/changes/");
    let file = dir.path().join("archive.env");
    std::fs::write(&file, archive.env_file()).unwrap();
    succeeded(&backup(
        &live,
        &[
            "create",
            "--bucket",
            "s3://live/prod",
            "--all",
            "--to",
            "s3://archive/fleet",
            "--to-env",
            file.to_str().unwrap(),
        ],
    ));
    let before = live.taken();
    succeeded(&backup(
        &archive,
        &["prune", "--from", "s3://archive/fleet", "--keep-runs", "2"],
    ));
    assert_eq!(live.taken(), before);
    let keys = archive.keys().await;
    assert!(keys.iter().any(|k| k == "fleet/latest"));
    assert!(keys.iter().any(|k| k.starts_with("fleet/prune-done/")));
    for bucket in [live, archive] {
        assert!(bucket.taken().iter().all(|r| !r.contains("/changes/")));
        assert!(bucket.refused().is_empty());
    }
}

/// The bucket did what `cluster drain` and `cluster undrain` asked, and its answer was lost:
/// the request is not sent again. A repeat minutes later would undo what another operator
/// did since.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_marker_is_written_and_deleted_once() {
    let bucket = S3::start("live", "us-east-1").await;
    let key = "prod/control/drain/a";
    for (command, request) in [("drain", "PUT"), ("undrain", "DELETE")] {
        bucket.lose_next_answer(key);
        let args = [
            "cluster",
            command,
            "a",
            "--force",
            "--bucket",
            "s3://live/prod",
        ];
        succeeded(&wasmkeep(&bucket.settings(), &args));
        let sent = format!("{request} {key}");
        let sent = bucket.taken().into_iter().filter(|r| *r == sent).count();
        assert_eq!(sent, 1, "{command}: {:#?}", bucket.taken());
        let there = bucket.keys().await.iter().any(|k| k == key);
        assert_eq!(there, command == "drain");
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

    live.read_only("");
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
    assert!(
        live.taken()
            .iter()
            .all(|r| r.starts_with("GET ") || r.starts_with("HEAD "))
    );
    let latest = object_json(&archive, "fleet/latest").await;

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
    let restored = changes(&recovery, "s3://recovery/prod", "--all");
    assert_eq!(restored[0]["operation"], "backup-restore");
    assert!(latest["run"].is_string());
    assert_eq!(restored[0]["archive_id"], latest["run"]);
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
    assert!(!archive.keys().await.iter().any(|k| k.contains("/changes/")));
    assert_eq!(archive.refused(), [""; 0]);
    assert_eq!(live.refused(), [""; 0]);
}

/// The live bucket, and its archive under `fleet` and, copied, under `moved`.
async fn archived(dir: &Path) -> (Arc<S3>, Arc<S3>, String) {
    let live = S3::start("live", "us-east-1").await;
    let archive = S3::start("archive", "eu-west-3").await;
    seed(&live, &dir.join("data")).await;
    let file = dir.join("archive.env");
    std::fs::write(&file, archive.env_file()).unwrap();
    let file = file.to_str().unwrap().to_owned();
    let create = ["create", "--bucket", "s3://live/prod", "--app", "acme/shop"];
    let to = ["--to", "s3://archive/fleet", "--to-env", &file];
    succeeded(&backup(&live, &[&create[..], &to].concat()));
    for key in archive.keys().await {
        let copy = Key::parse(key.replacen("fleet/", "moved/", 1)).unwrap();
        let key = Key::parse(key).unwrap();
        let bytes = archive.store.get(&key).await.unwrap().bytes().await;
        archive
            .store
            .put(&copy, bytes.unwrap().into())
            .await
            .unwrap();
    }
    (live, archive, file)
}

/// Refused late, after the whole archive was checked: the target is as it was, without even
/// a record of the try.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_is_refused_writes_nothing_to_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let (live, _archive, file) = archived(dir.path()).await;
    let target = S3::start("recovery", "ap-south-1").await;
    // The same floor, so that nothing refuses before the look at what is there.
    let floor = Key::from("prod/formats/acme/shop/floor");
    let body = live.store.get(&floor).await.unwrap().bytes().await.unwrap();
    target.store.put(&floor, body.into()).await.unwrap();
    let there = Key::from("prod/state/acme/shop/actors/cart/somebody/head");
    let body = object_store::PutPayload::from_static(b"of another life");
    target.store.put(&there, body).await.unwrap();
    let before = target.keys().await;
    let restore = [
        "restore",
        "--from",
        "s3://archive/fleet",
        "--from-env",
        &file,
        "--app",
        "acme/shop",
        "--bucket",
        "s3://recovery/prod",
    ];
    let refused = backup(&target, &restore);
    assert!(!refused.status.success());
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("requires --in-place"), "{said}");
    assert_eq!(target.keys().await, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn restore_abort_and_resume_record_the_run_in_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let (live, archive, file) = archived(dir.path()).await;
    let target = S3::start("recovery", "ap-south-1").await;
    let args = [
        "restore",
        "--from",
        "s3://archive/fleet",
        "--from-env",
        &file,
        "--app",
        "acme/shop",
        "--bucket",
        "s3://recovery/prod",
    ];
    target.fail_puts(Some("prod/state/"));
    assert!(!backup(&target, &args).status.success());
    let journal = object_json(&target, "prod/apps/acme/shop/restoring").await;
    let id = journal["nonce"].as_str().unwrap();

    // Stop the abort at the lock so the same restore can resume.
    target.fail_puts(Some("prod/apps/acme/shop/restore-lock"));
    assert!(
        !backup(&target, &[&args[..], &["--abort"]].concat())
            .status
            .success()
    );
    target.fail_puts(None);
    succeeded(&backup(&target, &[&args[..], &["--resume", id]].concat()));

    let rows = changes(&target, "s3://recovery/prod", "--all");
    assert_eq!(rows.len(), 3);
    for (op, outcome) in [
        ("backup-restore", "failed"),
        ("backup-restore-abort", "failed"),
        ("backup-restore-resume", "ok"),
    ] {
        let row = rows.iter().find(|row| row["operation"] == op).unwrap();
        assert_eq!(row["outcome"], outcome);
        assert_eq!(row["archive_id"], journal["run"]);
    }
    for bucket in [live, archive] {
        assert!(bucket.keys().await.iter().all(|k| !k.contains("/changes/")));
    }
}

/// The app of [`seed`] goes by its ownership records, and its actor's last hold let go of it
/// while its last write was on `node-b` only.
async fn left_on_a_witness(live: &S3) {
    use wasmkeep_cluster::recorded_head::{
        Completeness, NodeName, Position, RecordedHead, StoreId, Tail,
    };
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation: 1,
        recorded: Some(RecordedHead {
            head: Position::Known {
                generation: 1,
                txid: 2,
                checksum: 1 << 63,
            },
            set_at: 1,
            completeness: Completeness::Complete,
            tail: Some(Tail {
                node: NodeName::new("node-b").unwrap(),
                store: StoreId([7; 16]),
                generation: 1,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    for (key, body) in [
        (floor::relative_key("acme", "shop"), floor::encode(release)),
        (
            "formats/acme/shop/recorded-head".to_owned(),
            wasmkeep_cluster::app_format::ENABLED_BODY.to_vec(),
        ),
        (
            "state/acme/shop/owners/counter/alice".to_owned(),
            record.encode(),
        ),
    ] {
        let key = Key::parse(format!("prod/{key}")).unwrap();
        live.store.put(&key, body.into()).await.unwrap();
    }
}

/// A copy that lacks what only a witness has is whole and is restored, but each command that
/// makes or reads it says so.
#[tokio::test(flavor = "multi_thread")]
async fn writes_that_only_a_witness_has_are_said_aloud() {
    let dir = tempfile::tempdir().unwrap();
    let live = S3::start("live", "us-east-1").await;
    let archive = S3::start("archive", "eu-west-3").await;
    seed(&live, &dir.path().join("data")).await;
    left_on_a_witness(&live).await;
    let file = dir.path().join("archive.env");
    std::fs::write(&file, archive.env_file()).unwrap();
    let file = file.to_str().unwrap();
    let says = |output: &Output, parts: &[&str]| {
        succeeded(output);
        let out = String::from_utf8_lossy(&output.stdout);
        let said = format!("{out}{}", String::from_utf8_lossy(&output.stderr));
        for part in parts {
            assert!(said.contains(part), "{part}: {said}");
        }
        assert!(!said.contains("provisional:"), "{said}");
    };
    let create = ["create", "--bucket", "s3://live/prod", "--app", "acme/shop"];
    let to = ["--to", "s3://archive/fleet", "--to-env", file];
    let create = backup(&live, &[&create[..], &to].concat());
    let named = "counter/alice (node-b)";
    says(&create, &["1 of 1 actors", "only a witness", named]);
    let from = ["--from", "s3://archive/fleet"];
    let verify = backup(&archive, &[&["verify"], &from[..]].concat());
    says(&verify, &["1 of the actors in", "only a witness"]);
    let list = backup(&archive, &[&["list"], &from[..]].concat());
    says(&list, &["1 behind their witness"]);

    // An older `wasmkeep` restores nothing of an app that is finalized above it.
    let own = wasmkeep_cluster::upgrade::this_minor().unwrap();
    if own < wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE {
        return;
    }
    let recovery = S3::start("recovery", "ap-south-1").await;
    let to = ["--app", "acme/shop", "--bucket", "s3://recovery/prod"];
    let restore = [&["restore"], &from[..], &["--from-env", file], &to].concat();
    let restore = backup(&recovery, &restore);
    says(&restore, &["1 of the 1 actors", "only a witness", named]);
    let restore = [&ACTOR[..], &from, &["--from-env", file, "--no-wait"]].concat();
    let restore = wasmkeep(&live.settings(), &restore);
    says(&restore, &["counter/alice", "only its witness, node-b"]);
}

const ACTOR: [&str; 7] = [
    "actor",
    "restore",
    "counter/alice",
    "--app",
    "acme/shop",
    "--bucket",
    "s3://live/prod",
];

fn without(keys: Vec<String>, before: &[String]) -> Vec<String> {
    keys.into_iter().filter(|k| !before.contains(k)).collect()
}

/// The archive is read, and given its pin, under the file's settings; the
/// staged database, its request and the announcement go to the live bucket
/// under the environment's. A resume asks the live bucket alone.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_restores_from_an_archive_of_another_account() {
    let dir = tempfile::tempdir().unwrap();
    let (live, archive, file) = archived(dir.path()).await;
    for prefix in ["fleet", "moved"] {
        let from = format!("s3://archive/{prefix}");
        let source = ["--from", from.as_str(), "--no-wait"];
        let before = (live.keys().await, archive.keys().await);
        // One environment opens one side only.
        let refused = wasmkeep(&live.settings(), &[&ACTOR[..], &source].concat());
        assert!(!refused.status.success());
        assert_eq!(before, (live.keys().await, archive.keys().await));
        let stray = live.refused().len();

        let args = [&ACTOR[..], &source, &["--from-env", &file]].concat();
        live.fail_puts(Some("prod/changes/"));
        assert!(!wasmkeep(&live.settings(), &args).status.success());
        assert_eq!(before, (live.keys().await, archive.keys().await));
        live.fail_puts(None);
        let output = wasmkeep(&live.settings(), &args);
        succeeded(&output);
        assert_eq!(live.refused().len(), stray, "asked the live endpoint");
        assert_eq!(archive.refused(), [""; 0]);

        let pins = without(archive.keys().await, &before.1);
        assert_eq!(pins.len(), 1, "{pins:?}");
        let run = pins[0]
            .strip_prefix(&format!("{prefix}/restoring/"))
            .unwrap();
        let rows = changes(&live, "s3://live/prod", "--all");
        assert_eq!(rows[0]["operation"], "actor-restore");
        assert_eq!(rows[0]["archive_id"], run);
        assert_eq!(rows[0]["outcome"], "requested");
        let mut staged = without(live.keys().await, &before.0);
        staged.retain(|k| !k.starts_with("prod/changes/"));
        let request = staged
            .iter()
            .find(|k| k.contains("/restores/") && !k.ends_with(".ltx"))
            .unwrap();
        for key in &staged {
            assert!(
                key.starts_with(request.as_str()) || key == "prod/control/changed",
                "{staged:?}"
            );
        }
        assert!(staged.contains(&format!("{request}.ltx")));
        // The request is a node's to read, any version's: it names the run
        // and no place.
        let body = |key: String| {
            let live = Arc::clone(&live);
            async move {
                let got = live.store.get(&Key::parse(key).unwrap()).await.unwrap();
                got.bytes().await.unwrap()
            }
        };
        let request_body = body(request.clone()).await;
        let decoded = wasmkeep_cluster::actor_restore::Request::decode(&request_body).unwrap();
        assert_eq!(decoded.source, format!("backup {run} 1:1"));
        let ltx = body(format!("{request}.ltx")).await;
        assert_eq!(decoded.size, ltx.len() as u64);

        // The node ends it; the resume reads that, and no archive.
        let done = Key::parse(wasmkeep_cluster::restore_state::key(request)).unwrap();
        let state = wasmkeep_cluster::restore_state::State::Ended {
            outcome: "done".into(),
            said: "2:2".into(),
        };
        live.store.put(&done, state.encode().into()).await.unwrap();
        let asked = archive.taken().len();
        let id = request.rsplit('/').next().unwrap();
        succeeded(&wasmkeep(
            &live.settings(),
            &[&ACTOR[..], &["--resume", id]].concat(),
        ));
        assert_eq!(archive.taken().len(), asked);
        let rows = changes(&live, "s3://live/prod", "--all");
        assert_eq!(rows[0]["operation"], "actor-restore-resume");
        assert_eq!(rows[0]["outcome"], "ok");
        for key in staged {
            live.store.delete(&Key::parse(key).unwrap()).await.unwrap();
        }
        live.store.delete(&done).await.unwrap();
    }
}

/// What `backup restore --from-env` refuses, before either side is asked.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_restores_archive_settings_are_checked_first() {
    let dir = tempfile::tempdir().unwrap();
    let (live, archive, file) = archived(dir.path()).await;
    let asked = (live.taken().len(), archive.taken().len());
    let good = std::fs::read_to_string(&file).unwrap();
    let with = |name: &str, value: &str| {
        let mut env = live.settings();
        env.retain(|(k, _)| k != name);
        env.push((name.to_owned(), value.to_owned()));
        env
    };
    for (from, line, env, why) in [
        (
            "s3://archive/fleet",
            "AWS_BUCKET=other",
            live.settings(),
            ":6: bucket override",
        ),
        (
            "s3://archive/fleet",
            "AWS_SESSION_TOKEN: FQoGsecret==",
            live.settings(),
            ":6: unsupported S3 setting",
        ),
        // The file's endpoint names the live bucket, then the reverse.
        (
            "s3://archive/fleet",
            "AWS_ENDPOINT=https://live.example.com",
            live.settings(),
            "bucket-hosted",
        ),
        (
            "s3://archive/fleet",
            "",
            with("AWS_ENDPOINT", "https://archive.example.com"),
            "bucket-hosted",
        ),
        ("s3://live/prod/archive", "", live.settings(), "may overlap"),
    ] {
        std::fs::write(&file, format!("{good}{line}\n")).unwrap();
        let args = [
            &ACTOR[..],
            &["--from", from, "--from-env", &file, "--no-wait"],
        ]
        .concat();
        let output = wasmkeep(&env, &args);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success() && error.contains(why), "{error}");
        assert!(!error.contains("secret"), "{error}");
        assert_eq!(asked, (live.taken().len(), archive.taken().len()), "{why}");
        assert_eq!(live.refused(), [""; 0]);
        assert_eq!(archive.refused(), [""; 0]);
    }
    // Only with an archive to open.
    for other in [["--txid", "1"], ["--resume", "0123456789abcdef"]] {
        let args = [&ACTOR[..], &other, &["--from-env", &file]].concat();
        assert_eq!(wasmkeep(&live.settings(), &args).status.code(), Some(2));
    }
}

/// Variables of another program, whose names an S3 setting has without its
/// `AWS_`: every other command ignores them, and so do these.
#[tokio::test(flavor = "multi_thread")]
async fn variables_without_the_aws_prefix_are_not_settings() {
    let dir = tempfile::tempdir().unwrap();
    let (live, archive, file) = archived(dir.path()).await;
    let recovery = S3::start("recovery", "ap-south-1").await;
    let unrelated = |env: &S3| {
        let mut env = env.settings();
        for (name, value) in [
            ("ENDPOINT", "http://127.0.0.1:1"),
            ("BUCKET", "unrelated"),
            ("REGION", "nowhere"),
            ("TOKEN", "unrelated"),
            ("VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ] {
            env.push((name.to_owned(), value.to_owned()));
        }
        env
    };
    let from = ["--from", "s3://archive/fleet", "--from-env", &file];
    let create = ["backup", "create", "--bucket", "s3://live/prod", "--all"];
    let to = ["--to", "s3://archive/second", "--to-env", &file];
    succeeded(&wasmkeep(&unrelated(&live), &[&create[..], &to].concat()));
    let restore = ["backup", "restore", "--app", "acme/shop"];
    let bucket = ["--bucket", "s3://recovery/prod"];
    succeeded(&wasmkeep(
        &unrelated(&recovery),
        &[&restore[..], &bucket, &from].concat(),
    ));
    succeeded(&wasmkeep(
        &unrelated(&live),
        &[&ACTOR[..], &from, &["--no-wait"]].concat(),
    ));
    for server in [&live, &archive, &recovery] {
        assert_eq!(server.refused(), [""; 0]);
    }
}

/// A settings file others can open is read, with one warning that names it
/// and the fix; one too large is refused. Neither text holds any of it.
#[cfg(unix)]
#[test]
fn a_settings_file_is_checked_as_it_is_read() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("archive.env");
    let large = format!("# {}\n", "zq".repeat(512 * 1024));
    // Read to a line that stops the command before any bucket.
    for (text, mode, warnings, error) in [
        ("zqsecret\n", 0o644, 1, "archive.env:1: "),
        ("zqsecret\n", 0o600, 0, "archive.env:1: "),
        (large.as_str(), 0o600, 0, "larger than"),
    ] {
        std::fs::write(&file, text).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
        for args in [
            "backup create --all --bucket s3://live/a --to s3://archive/b --to-env",
            "backup restore --bucket s3://live/a --from s3://archive/b --run r --app acme/shop --from-env",
        ] {
            let out = std::process::Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
                .args(args.split(' '))
                .arg(&file)
                .output()
                .unwrap();
            let log = String::from_utf8_lossy(&out.stderr);
            // The folder has a random name.
            let log = log.replace(&*dir.path().to_string_lossy(), "");
            assert!(!out.status.success(), "{log}");
            assert!(log.contains(error), "{args}: {log}");
            assert_eq!(log.matches("WARNING: ").count(), warnings, "{args}: {log}");
            assert_eq!(log.matches("chmod 600").count(), warnings, "{args}: {log}");
            assert!(!log.contains("zq"), "{args}: {log}");
        }
    }
}
