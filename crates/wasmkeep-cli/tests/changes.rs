//! Exercise operator commands against the kit's local bucket.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use object_store::ObjectStoreExt as _;
use std::process::Command;
use wasmkeep_cli::test_kit::{BUCKET_URL, bucket::Server};

const VALUE: &str = "planted-never-show-this-value";
const CREDENTIAL: &str = "planted-bucket-credential";
const URL: &str = "https://example.invalid/?signed=planted-link";

fn command(bucket: &Server, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    cmd.env_clear()
        .envs(bucket.settings())
        .env("USER", "local")
        .env("UNRELATED", URL)
        .args(args)
        .args(["--bucket", BUCKET_URL]);
    cmd
}

fn output(cmd: &mut Command) -> String {
    let result = cmd.output().unwrap();
    for bytes in [&result.stdout, &result.stderr] {
        clean(&String::from_utf8_lossy(bytes));
    }
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}

fn clean(text: &str) {
    for planted in [VALUE, CREDENTIAL, "planted-link"] {
        assert!(!text.contains(planted));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secrets_and_deploys_record_counts_and_declared_identity() {
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input");
    let key = dir.path().join("key");
    wasmkeep_server::secrets::SecretsKey::generate()
        .unwrap()
        .write_new(&key)
        .unwrap();
    let mut set = wasmkeep_server::secrets::SecretSet::default();
    set.set("cart", "TOKEN", VALUE).unwrap();
    set.set("_front", "FRONT_KEY", VALUE).unwrap();
    set.set(
        "_connection",
        "private_binding",
        "postgres://user:planted-password@example.org/db",
    )
    .unwrap();
    std::fs::write(&file, set.encode()).unwrap();
    let run = |args: &[&str]| command(&bucket, args);
    let read = || run(&["app", "changes", "--app", "shop/web", "--json"]);
    output(
        run(&["secrets", "set", "--app", "shop/web"])
            .arg("--key")
            .arg(&key)
            .arg("--file")
            .arg(&file)
            .env("WASMKEEP_OPERATOR", "other")
            .args(["--operator", "release"]),
    );
    output(
        run(&["secrets", "list", "--app", "shop/web"])
            .arg("--key")
            .arg(&key),
    );
    let rows: serde_json::Value = serde_json::from_str(&output(&mut read())).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["operator"], "release");
    assert_eq!(rows[0]["source"], "flag");
    assert!(!rows.to_string().contains("TOKEN"));
    assert_eq!(rows[0]["secrets"], 3);
    let new = dir.path().join("replacement");
    wasmkeep_server::secrets::SecretsKey::generate()
        .unwrap()
        .write_new(&new)
        .unwrap();
    output(
        run(&[
            "secrets",
            "unset",
            "--app",
            "shop/web",
            "--class",
            "cart",
            "TOKEN",
            "not=a-name",
        ])
        .arg("--key")
        .arg(&key)
        .env("WASMKEEP_OPERATOR", "pipeline"),
    );
    output(
        run(&[
            "secrets",
            "reset",
            "--app",
            "shop/web",
            "--nodes-have-new-key",
        ])
        .arg("--new-key")
        .arg(&key)
        .arg("--from")
        .arg(&file),
    );
    output(
        run(&["secrets", "rotate-key", "--all", "--nodes-have-new-key"])
            .arg("--key")
            .arg(&key)
            .arg("--new-key")
            .arg(&new),
    );
    let finish = run(&["secrets", "rotate-key", "--all", "--finish"])
        .arg("--new-key")
        .arg(&new)
        .output()
        .unwrap();
    for bytes in [&finish.stdout, &finish.stderr] {
        clean(&String::from_utf8_lossy(bytes));
    }
    let web = dir.path().join("web");
    std::fs::create_dir(&web).unwrap();
    let deploy = || run(&["deploy", "--app", "shop/web", "--no-project", "--yes"]);
    for text in ["a", "b"] {
        std::fs::write(web.join("index.html"), text).unwrap();
        output(deploy().arg("--assets").arg(&web));
    }
    output(deploy().arg("--rollback"));
    output(&mut run(&["assets", "collect", "--app", "shop/web"]));
    let rows: serde_json::Value = serde_json::from_str(&output(&mut read())).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 7);
    assert!(
        rows.windows(2)
            .all(|pair| pair[0]["time"].as_str() >= pair[1]["time"].as_str())
    );
    assert_eq!(rows[0]["operation"], "assets-collect");
    assert!(rows[1]["outcome_time"].is_string());
    assert_eq!(rows[1]["operation"], "rollback");
    assert_eq!(rows[1]["copy_of"], rows[3]["version_to"]);
    assert_eq!(rows[1]["version_from"], rows[2]["version_to"]);
    assert_eq!(rows[1]["sequence_to"], 3);
    assert_eq!(rows[1]["source"], "login");
    assert_eq!(rows[5]["source"], "environment");
    assert_eq!(rows[5]["operator"], "pipeline");
    let table = output(&mut run(&["app", "changes", "--all"]));
    assert!(table.lines().all(|line| line.len() <= 100));
    assert_eq!(rows[4]["secrets"], 3);
    assert_eq!(rows[5]["secrets"], 2);
    assert_eq!(table.matches("secrets 3").count(), 2);
    assert!(table.contains("secrets 2"));
    let csv = output(&mut run(&["app", "changes", "--all", "--csv"]));
    let mut lines = csv.lines();
    let column = lines
        .next()
        .unwrap()
        .split(',')
        .position(|name| name == "secrets")
        .unwrap();
    let counts: Vec<_> = lines
        .map(|line| line.split(',').nth(column).unwrap())
        .collect();
    assert_eq!(&counts[4..], [r#""3""#, r#""2""#, r#""3""#]);
    let cluster: serde_json::Value = serde_json::from_str(&output(&mut run(&[
        "app",
        "changes",
        "--cluster",
        "--json",
    ])))
    .unwrap();
    assert_eq!(cluster.as_array().unwrap().len(), 2);
    assert_eq!(cluster[0]["operation"], "secrets-rotate-finish");
    assert_eq!(cluster[1]["operation"], "secrets-rotate-key");
    assert_eq!(cluster[1]["apps"], 1);
    let prev = rows[1]["version_to"].as_str().unwrap();
    client(&bucket)
        .delete(&format!("apps/shop/web/{prev}/manifest").into())
        .await
        .unwrap();
    output(
        deploy()
            .arg("--replace-lost-version")
            .arg("--assets")
            .arg(&web),
    );
    let recovered: serde_json::Value = serde_json::from_str(&output(&mut read())).unwrap();
    assert_eq!(recovered[0]["operation"], "replace-lost-version");
    assert_eq!(recovered[0]["version_from"], prev);
    assert_eq!(recovered[0]["outcome"], "ok");
    let all = records(&bucket).await;
    assert_eq!(all.len(), 20);
    for report in [
        all.join(""),
        serde_json::to_string(rows).unwrap(),
        table,
        csv,
    ] {
        for planted in [
            "cart",
            "TOKEN",
            "not=a-name",
            "_front",
            "FRONT_KEY",
            "_connection",
            "private_binding",
            "planted-password",
        ] {
            assert!(!report.contains(planted));
        }
    }
    for path in [&key, &new] {
        let contents = std::fs::read_to_string(path).unwrap();
        assert!(!all.join("").contains(contents.trim()));
    }
}

fn client(bucket: &Server) -> object_store::aws::AmazonS3 {
    object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("wasmkeep-test-kit")
        .with_endpoint(format!("http://127.0.0.1:{}", bucket.port()))
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id("wasmkeep-test-kit")
        .with_secret_access_key(CREDENTIAL)
        .build()
        .unwrap()
}

async fn records(bucket: &Server) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    use object_store::{ObjectStore, path::Path};
    let client = client(bucket);
    let mut list = client.list(Some(&Path::from("changes")));
    let mut objects = Vec::new();
    while let Some(meta) = list.try_next().await.unwrap() {
        clean(meta.location.as_ref());
        let bytes = client
            .get(&meta.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        clean(&text);
        objects.push(text);
    }
    objects
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kit_deploy_skips_history_only_on_the_proven_kit_bucket() {
    use std::io::Write as _;
    use std::process::Stdio;
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("index.html"), "hi").unwrap();
    let deploy = |recreate: bool| {
        let mut child = command(
            &bucket,
            &[
                "test-kit-deploy",
                "--app",
                "shop/web",
                "--no-project",
                "--yes",
            ],
        )
        .args(recreate.then_some("--recreate"))
        .arg("--assets")
        .arg(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(wasmkeep_cli::test_kit::handoff(bucket.port(), CREDENTIAL).as_bytes())
            .unwrap();
        let result = child.wait_with_output().unwrap();
        clean(&String::from_utf8_lossy(&result.stdout));
        clean(&String::from_utf8_lossy(&result.stderr));
        result
    };
    let tombstone = "apps/shop/web/deleted".into();
    client(&bucket)
        .put(&tombstone, "just deleted".into())
        .await
        .unwrap();
    let early = deploy(true);
    let why = String::from_utf8_lossy(&early.stderr);
    assert!(
        !early.status.success() && why.contains("moments ago"),
        "{why}"
    );
    client(&bucket).delete(&tombstone).await.unwrap();
    let result = deploy(false);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    client(&bucket)
        .head(&"apps/shop/web/current".into())
        .await
        .unwrap();
    assert!(records(&bucket).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kill_before_or_after_current_leaves_an_unanswered_intent() {
    use wasmkeep_cli::test_kit::bucket::Trap;
    for landed in [false, true] {
        let (bucket, mut sprung) = Server::start(CREDENTIAL.into()).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.html"), "hi").unwrap();
        bucket.trap(Some(Trap {
            folder: "apps/shop/web/current".into(),
            skip: 0,
            landed,
        }));
        let mut child = command(
            &bucket,
            &["deploy", "--app", "shop/web", "--no-project", "--yes"],
        )
        .arg("--assets")
        .arg(dir.path())
        .spawn()
        .unwrap();
        let write = tokio::time::timeout(std::time::Duration::from_secs(15), sprung.recv())
            .await
            .unwrap()
            .unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        let _ = write.dead.send(());
        assert_eq!(
            client(&bucket)
                .head(&"apps/shop/web/current".into())
                .await
                .is_ok(),
            landed
        );
        let objects = records(&bucket).await;
        assert_eq!(objects.len(), 1);
        assert!(objects[0].contains("operation deploy\n"));
        let report = output(&mut command(
            &bucket,
            &["app", "changes", "--all", "--json"],
        ));
        assert!(report.contains("unfinished or unknown"));
        assert!(!report.contains("failed"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deploy_keeps_an_old_app_name() {
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let store = client(&bucket);
    let app = "_cluster/-Shop_~#%7E";
    for (key, body) in [
        ("current", "-v1~#% 1 3\n"),
        ("-v1~#%/manifest", "wasmkeep-manifest 1\n"),
    ] {
        store
            .put(&format!("apps/{app}/{key}").into(), body.into())
            .await
            .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("index.html"), "hi").unwrap();
    output(
        command(&bucket, &["deploy", "--app", app, "--no-project", "--yes"])
            .arg("--assets")
            .arg(dir.path()),
    );
    let table = output(&mut command(&bucket, &["app", "changes", "--app", app]));
    assert!(table.contains(app), "{table}");
    assert!(table.contains("version_from -v1~#%"), "{table}");
    assert!(output(&mut command(&bucket, &["app", "changes", "--all"])).contains(app));
    assert_eq!(
        output(&mut command(
            &bucket,
            &["app", "changes", "--cluster", "--json"]
        ))
        .trim(),
        "[]"
    );
    let intent = records(&bucket)
        .await
        .into_iter()
        .find(|s| s.contains("operation deploy\n"))
        .unwrap();
    assert!(
        intent.contains("\napp %5Fcluster/-Shop_%7E%23%257E\n"),
        "{intent}"
    );
    assert!(intent.contains("\nsequence_to 2\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_explicit_operator_names_can_stop_a_change() {
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let collect = || command(&bucket, &["assets", "collect", "--app", "shop/web"]);
    let invalid = r"DOMAIN\user";
    for result in [
        collect().args(["--operator", invalid]).output().unwrap(),
        collect()
            .env("WASMKEEP_OPERATOR", invalid)
            .output()
            .unwrap(),
    ] {
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("invalid operator"));
    }
    assert!(records(&bucket).await.is_empty());
    for (login, expected) in [(invalid, "unknown"), ("André", "André")] {
        output(collect().env("LOGNAME", login));
        let table = output(&mut command(&bucket, &["app", "changes", "--all"]));
        assert!(table.contains(&format!("{expected} (login)")), "{table}");
    }
}

#[path = "../src/backup/tests/s3.rs"]
mod s3;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denied_intent_names_the_key_and_stops_before_upload() {
    let bucket = s3::S3::start("example", "us-east-1").await;
    bucket.fail_puts(Some("prod/changes/"));
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("public")).unwrap();
    std::fs::write(
        dir.path().join("wasmkeep.toml"),
        "[app]\ntenant='shop'\nname='web'\n[assets]\ndir='public'\nbuild='echo hi > public/index.html'\n",
    ).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .env_clear()
        .envs(bucket.settings())
        .current_dir(dir.path())
        .args(["deploy", "--bucket", "s3://example/prod", "--yes"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(dir.path().join("public/index.html").is_file(), "{error}");
    let writes: Vec<_> = bucket
        .taken()
        .into_iter()
        // The probe that tells the bucket's time is no part of the change.
        .filter(|s| s.starts_with("PUT ") && !s.contains("/probe/clock/"))
        .collect();
    assert_eq!(writes.len(), 1, "{writes:?} {error}");
    let key = writes[0].strip_prefix("PUT ").unwrap();
    assert!(key.starts_with("prod/changes/shop/web/"), "{key}");
    assert!(error.contains(key), "{error}");
    assert!(error.contains("--allow-unrecorded"), "{error}");
    assert!(error.contains("s3:PutObject") && error.contains("If-None-Match: *"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_objects_name_the_key_and_leave_other_rows_in_every_format() {
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let store = client(&bucket);
    let id = "0123456789abcdef";
    let path = |ms| format!("changes/shop/web/{ms:020}-{id}");
    for ms in 1..=5 {
        let body = format!(
            "wasmkeep-change 2\ntime {ms}\nrequest {id}\napp shop/web\noperation deploy\noperator Jo\nsource pipeline\nmachine m\ncli 1.2.3\n"
        );
        let body = match ms {
            2 => VALUE.as_bytes().to_vec(),
            3 => vec![0xff],
            4 => vec![b'x'; (4 << 20) + 1],
            5 => format!("{body}sequence_to 2\nunknown invalid/!\nsecrets 3\nsecret cart/TOKEN\n")
                .into_bytes(),
            _ => body.into_bytes(),
        };
        store.put(&path(ms).into(), body.into()).await.unwrap();
    }
    let end = format!("{}.end", path(5));
    store
        .put(
            &end.clone().into(),
            "wasmkeep-change 1\ntime 7\noutcome ok\nsequence_to 5\nsequence_from bad\n".into(),
        )
        .await
        .unwrap();
    for format in [None, Some("--json"), Some("--csv")] {
        let mut cmd = command(&bucket, &["app", "changes", "--all"]);
        let report = output(cmd.args(format));
        for key in [path(2), path(3), path(4), end.clone()] {
            assert!(report.contains(&key), "{report}");
        }
        assert_eq!(report.matches("unreadable").count(), 4);
        assert!(report.contains("pipeline"), "{report}");
        assert!(!report.contains("cart/TOKEN"));
        if format == Some("--json") {
            let rows: serde_json::Value = serde_json::from_str(&report).unwrap();
            assert_eq!(rows[0]["key"], end);
            assert_eq!(rows[0]["operator"], "Jo");
            assert_eq!(rows[0]["sequence_to"], 2);
            assert!(rows[0]["outcome_time"].is_null());
            assert_eq!(rows[0]["secrets"], 3);
            assert!(rows[0].get("secret").is_none());
            assert_eq!(rows[4]["source"], "pipeline");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_outcome_precedes_collection_and_the_flag_only_allows_a_failed_intent() {
    let bucket = s3::S3::start("example", "us-east-1").await;
    let dir = tempfile::tempdir().unwrap();
    let web = dir.path().join("web");
    std::fs::create_dir(&web).unwrap();
    let run = |args: &[&str]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
        cmd.env_clear()
            .envs(bucket.settings())
            .env("WASMKEEP_ALLOW_UNRECORDED", "true")
            .args(args)
            .args(["--bucket", "s3://example", "--app", "shop/web"]);
        cmd
    };
    let deploy = || run(&["deploy", "--no-project", "--yes"]);
    std::fs::write(web.join("index.html"), "one").unwrap();
    output(deploy().arg("--assets").arg(&web).arg("--allow-unrecorded"));
    let requests = bucket.taken();
    let end = requests
        .iter()
        .position(|s| s.starts_with("PUT changes/") && s.ends_with(".end"))
        .unwrap();
    let collect = requests
        .iter()
        .position(|s| s.starts_with("PUT apps/shop/web/_assets/collecting/"))
        .unwrap();
    assert!(end < collect, "{requests:?}");

    bucket.fail_puts(Some("changes/"));
    let emergency = |cmd: &mut Command| {
        let out = cmd.arg("--allow-unrecorded").output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{err}");
        assert!(
            err.contains("WARNING") && err.contains("no record"),
            "{err}"
        );
        assert!(text.lines().last().unwrap().contains("no record"), "{text}");
    };
    std::fs::write(web.join("index.html"), "two").unwrap();
    emergency(deploy().arg("--assets").arg(&web));
    emergency(deploy().arg("--rollback"));
    emergency(&mut run(&["assets", "collect"]));
    let key = dir.path().join("key");
    let new = dir.path().join("new");
    for path in [&key, &new] {
        wasmkeep_server::secrets::SecretsKey::generate()
            .unwrap()
            .write_new(path)
            .unwrap();
    }
    let mut set = wasmkeep_server::secrets::SecretSet::default();
    set.set("cart", "TOKEN", VALUE).unwrap();
    let file = dir.path().join("set");
    std::fs::write(&file, set.encode()).unwrap();
    emergency(
        run(&["secrets", "set"])
            .arg("--key")
            .arg(&key)
            .arg("--file")
            .arg(&file),
    );
    emergency(
        run(&["secrets", "unset", "--class", "cart", "TOKEN"])
            .arg("--key")
            .arg(&key),
    );
    emergency(
        run(&["secrets", "reset", "--nodes-have-new-key"])
            .arg("--new-key")
            .arg(&key)
            .arg("--from")
            .arg(&file),
    );
    emergency(
        run(&["secrets", "rotate-key", "--nodes-have-new-key"])
            .arg("--key")
            .arg(&key)
            .arg("--new-key")
            .arg(&new),
    );
    let finish = run(&["secrets", "rotate-key", "--finish", "--allow-unrecorded"])
        .arg("--new-key")
        .arg(&new)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&finish.stderr);
    assert!(
        err.contains("WARNING") && err.contains("no record"),
        "{err}"
    );
    let last = if finish.status.success() {
        String::from_utf8_lossy(&finish.stdout)
    } else {
        err
    };
    assert!(last.lines().last().unwrap().contains("no record"), "{last}");
    assert_eq!(
        bucket
            .taken()
            .iter()
            .filter(|s| s.starts_with("PUT changes/"))
            .count(),
        10
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recreate_after_a_lost_delete_reply_warns_about_older_nodes() {
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let store = client(&bucket);
    let lease = "wasmkeep-node 3\nreleased beef\n1000\ngone\nhttp://127.0.0.1:9\n0.17.6\nshop/web\n\n\nserving\n\ntake ends\n";
    store.put(&"nodes/gone".into(), lease.into()).await.unwrap();
    store
        .put(&"apps/shop/web/recreated".into(), "old tombstone".into())
        .await
        .unwrap();
    let floor = wasmkeep_cluster::app_format::floor::encode(
        wasmkeep_cluster::upgrade::lowest_floor().unwrap(),
    );
    store
        .put(&"formats/shop/web/floor".into(), floor.into())
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("index.html"), "hi").unwrap();
    let result = command(
        &bucket,
        &[
            "deploy",
            "--app",
            "shop/web",
            "--no-project",
            "--yes",
            "--recreate",
        ],
    )
    .arg("--assets")
    .arg(dir.path())
    .output()
    .unwrap();
    let err = String::from_utf8_lossy(&result.stderr);
    assert!(result.status.success(), "{err}");
    assert!(
        err.contains("gone") && err.contains("older version"),
        "{err}"
    );
    assert!(!records(&bucket).await.join("").contains("recreated yes"));
}

#[tokio::test]
async fn intent_errors_distinguish_timeout_and_503_from_denial() {
    use std::sync::Arc;
    use wasmkeep_cli::changes::{Change, Operation};
    use wasmkeep_server::operator::{Recorder as _, Target};
    for (failure, expected) in [
        ("timeout", "timed out"),
        ("slow", "HTTP 503"),
        ("deny", "s3:PutObject"),
    ] {
        let bucket =
            s3::S3::start_with("example", "us-east-1", "access".into(), CREDENTIAL.into()).await;
        match failure {
            "timeout" => bucket.stall_next_put("changes/"),
            "slow" => bucket.throttle(0),
            _ => bucket.fail_puts(Some("changes/")),
        }
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_endpoint(format!("http://127.0.0.1:{}", bucket.port()))
                .with_bucket_name("example")
                .with_region("us-east-1")
                .with_access_key_id("access")
                .with_secret_access_key(CREDENTIAL)
                .with_retry(object_store::RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .with_client_options(
                    object_store::ClientOptions::new()
                        .with_allow_http(true)
                        .with_timeout(std::time::Duration::from_millis(500)),
                )
                .build()
                .unwrap(),
        );
        let change = Change::new(
            &store,
            "",
            Some(("shop", "web")),
            Operation::Rollback,
            Some("test"),
        );
        let why = change.before(Target::Other).await.unwrap_err();
        clean(&why);
        assert!(why.contains(expected), "{why}");
        assert_eq!(why.contains("s3:PutObject"), failure == "deny");
        assert!(why.contains("--allow-unrecorded"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_is_not_completion_and_delete_keeps_the_history() {
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let run = |args: &[&str]| command(&bucket, args);
    let read = |scope: &str| -> Vec<serde_json::Value> {
        serde_json::from_str(&output(&mut run(&["app", "changes", scope, "--json"]))).unwrap()
    };
    output(&mut run(&["app", "format", "--app", "shop/web"]));
    assert!(read("--all").is_empty());
    output(&mut run(&[
        "--operator",
        "team",
        "cluster",
        "drain",
        "n1",
        "--force",
        "--allow-unrecorded",
    ]));
    output(&mut run(&["cluster", "undrain", "n1", "--force"]));
    let cluster = read("--cluster");
    assert_eq!(cluster.len(), 2);
    assert_eq!(cluster[0]["operation"], "cluster-undrain");
    assert_eq!(cluster[0]["outcome"], "ok");
    assert_eq!(cluster[1]["operator"], "team");
    assert_eq!(cluster[1]["nodes"][0], "n1");
    assert_eq!(cluster[1]["outcome"], "requested");
    let web = tempfile::tempdir().unwrap();
    std::fs::write(web.path().join("index.html"), "hi").unwrap();
    output(
        run(&["deploy", "--app", "shop/web", "--no-project", "--yes"])
            .arg("--assets")
            .arg(web.path()),
    );
    let name = "A/B 2";
    output(&mut run(&[
        "actor",
        "move",
        "cart/A/B 2",
        "--app",
        "shop/web",
        "--to",
        "n1",
        "--force",
    ]));
    let rows = read("--all");
    assert_eq!(rows[0]["class"], "cart");
    assert_eq!(rows[0]["actor"], name);
    assert_eq!(rows[0]["outcome"], "requested");
    assert!(records(&bucket).await.join("").contains(&format!(
        "actor {}\n",
        wasmkeep_storage::encode_segment(name)
    )));
    output(&mut run(&["app", "delete", "--app", "shop/web"]));
    let rows = read("--all");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["operation"], "app-delete");
    assert_eq!(rows[0]["outcome"], "ok");
    assert_eq!(rows[2]["operation"], "deploy");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn emergency_commands_try_once_before_the_first_write() {
    let bucket = s3::S3::start("example", "us-east-1").await;
    use wasmkeep_cluster::app_format::floor;
    bucket
        .store
        .put(
            &floor::relative_key("default", "default").into(),
            floor::encode(floor::OLDEST).into(),
        )
        .await
        .unwrap();
    bucket.fail_puts(Some("changes/"));
    for args in [
        &["cluster", "drain", "n1", "--force"][..],
        &["cluster", "fence", "n1"],
        &["actor", "accept-loss", "--node", "n1", "--yes"],
    ] {
        let before = bucket.taken().len();
        let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .env_clear()
            .envs(bucket.settings())
            .args(args)
            .args(["--bucket", "s3://example"])
            .output()
            .unwrap();
        assert!(!out.status.success());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("--allow-unrecorded"), "{args:?}: {err}");
        let writes: Vec<_> = bucket
            .taken()
            .into_iter()
            .skip(before)
            .filter(|s| s.starts_with("PUT ") || s.starts_with("DELETE "))
            .collect();
        // Whether the node still lives is told by the bucket's time, which
        // takes a probe. A forced drain and a fence do not ask.
        let probe = |s: &String| s.contains(" probe/clock/");
        assert!(
            args[0] == "actor" || !writes.iter().any(probe),
            "{writes:?}"
        );
        let writes: Vec<_> = writes.into_iter().filter(|s| !probe(s)).collect();
        assert_eq!(writes.len(), 1, "{writes:?}");
        assert!(writes[0].starts_with("PUT changes/"));
    }
    // A 503 would normally make the client retry. A forced drain can
    // reach the intent without asking for a heartbeat first.
    bucket.throttle(0);
    let before = bucket.taken().len();
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .env_clear()
        .envs(bucket.settings())
        .args([
            "cluster",
            "drain",
            "n1",
            "--force",
            "--bucket",
            "s3://example",
        ])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("503") && err.contains("--allow-unrecorded"),
        "{err}"
    );
    assert_eq!(bucket.taken().len(), before + 1);
}

/// Nothing is left of an actor a day after its delete: the way back is told.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_of_an_actor_that_is_gone_says_the_way() {
    use wasmkeep_cluster::app_format::floor;
    let bucket = s3::S3::start("example", "us-east-1").await;
    let at = floor::relative_key("acme", "shop");
    let body = floor::encode(floor::OLDEST);
    bucket.store.put(&at.into(), body.into()).await.unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .env_clear()
        .envs(bucket.settings())
        .args(["actor", "restore", "cart/gone", "--app", "acme/shop"])
        .args(["--bucket", "s3://example", "--at", "-1m"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    for says in ["no such actor", "cart/gone", "send it a request", "--from"] {
        assert!(err.contains(says), "{says}: {err}");
    }
}

/// Without a terminal nobody answers the question: only `--yes` gives writes up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accept_loss_without_a_terminal_needs_yes() {
    use wasmkeep_cluster::app_format::floor;
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let bucket = s3::S3::start("example", "us-east-1").await;
    let put = async |at: String, body: Vec<u8>| {
        bucket.store.put(&at.into(), body.into()).await.unwrap();
    };
    put(
        floor::relative_key("acme", "shop"),
        floor::encode(floor::OLDEST),
    )
    .await;
    let tail = Tail {
        node: NodeName::new("n3").unwrap(),
        store: StoreId([3; 16]),
        generation: 4,
    };
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(RecordedHead {
            tail: Some(tail),
            ..RecordedHead::UNKNOWN
        }),
    };
    let at = "state/acme/shop/owners/c/a";
    put(at.to_owned(), record.encode()).await;
    let now = async || {
        let got = bucket.store.get(&at.into()).await.unwrap();
        OwnerRecord::decode(&got.bytes().await.unwrap()).unwrap()
    };
    let args = ["actor", "accept-loss", "c/a", "--app", "acme/shop"];
    let run = |yes: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .env_clear()
            .envs(bucket.settings())
            .args(args)
            .args(yes)
            .args(["--bucket", "s3://example"])
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap()
    };
    let out = run(&[]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(err.contains("c/a: writes of generation 4 on n3"), "{err}");
    assert!(
        err.contains("--yes") && err.contains("nothing given up"),
        "{err}"
    );
    assert_eq!(now().await, record);
    let out = run(&["--yes"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_ne!(now().await, record);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_records_the_copy_check_but_no_key_or_rotation_preview() {
    use wasmkeep_server::secrets::SecretsKey;
    use wasmkeep_server::state_keys::StateKeys;
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("private-copy");
    let key = SecretsKey::generate().unwrap();
    key.write_new(&path).unwrap();
    let keys = StateKeys::new(std::sync::Arc::new(client(&bucket)), "", "shop", "web");
    keys.first(std::slice::from_ref(&key)).await.unwrap();
    let plan = command(
        &bucket,
        &["state", "rotate-key", "--app", "shop/web", "--no-estimate"],
    )
    .arg("--secrets-key")
    .arg(&path)
    .output()
    .unwrap();
    assert_eq!(
        plan.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&plan.stderr)
    );
    assert!(records(&bucket).await.is_empty());
    output(
        command(
            &bucket,
            &[
                "state",
                "try-copy",
                "--app",
                "shop/web",
                "--allow-unrecorded",
            ],
        )
        .arg(&path),
    );
    assert!(keys.last_tried(key.id()).await.unwrap().is_some());
    let saved = records(&bucket).await;
    assert_eq!(saved.len(), 2);
    let body = saved.join("");
    assert!(body.contains("operation state-try-copy\n") && body.contains("outcome ok\n"));
    for hidden in [
        key.id(),
        "private-copy",
        std::fs::read_to_string(path).unwrap().trim(),
    ] {
        assert!(!body.contains(hidden));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalize_over_two_apps_has_one_record_and_no_preview() {
    use wasmkeep_cluster::app_format::floor;
    let (bucket, _) = Server::start(CREDENTIAL.into()).await.unwrap();
    let store = client(&bucket);
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    for app in ["a", "b"] {
        let node = format!(
            "wasmkeep-node 3\nreleased i-{app}\n1000\n{app}\nhttp://{app}\n{this}.0\nshop/{app}\n\n\nserving\n\ntake front\n"
        );
        store
            .put(&format!("nodes/{app}").into(), node.into_bytes().into())
            .await
            .unwrap();
        store
            .put(
                &floor::relative_key("shop", app).into(),
                floor::encode(this).into(),
            )
            .await
            .unwrap();
    }
    let finalize = || command(&bucket, &["cluster", "upgrade", "finalize"]);
    let plan = finalize().output().unwrap();
    assert_eq!(
        plan.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&plan.stderr)
    );
    assert!(records(&bucket).await.is_empty());
    output(finalize().arg("--yes"));
    assert_eq!(records(&bucket).await.len(), 2);
    let rows: Vec<serde_json::Value> = serde_json::from_str(&output(&mut command(
        &bucket,
        &["app", "changes", "--cluster", "--json"],
    )))
    .unwrap();
    assert_eq!(rows[0]["operation"], "cluster-upgrade-finalize");
    assert_eq!(rows[0]["apps"], 2);
    assert_eq!(rows[0]["floor_from"], this.to_string());
    assert_eq!(rows[0]["floor_to"], this.to_string());
}
