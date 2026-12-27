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
async fn secrets_and_deploys_leave_only_names_and_declared_identity() {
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
    assert_eq!(rows[0]["secrets"][0], "cart/TOKEN");
    let new = dir.path().join("replacement");
    wasmkeep_server::secrets::SecretsKey::generate()
        .unwrap()
        .write_new(&new)
        .unwrap();
    output(
        run(&[
            "secrets", "unset", "--app", "shop/web", "--class", "cart", "TOKEN",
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
    assert_eq!(rows.len(), 9);
    assert!(
        rows.windows(2)
            .all(|pair| pair[0]["time"].as_str() >= pair[1]["time"].as_str())
    );
    assert_eq!(rows[0]["operation"], "assets-collect");
    assert_eq!(rows[1]["operation"], "rollback");
    assert_eq!(rows[1]["copy_of"], rows[3]["version_to"]);
    assert_eq!(rows[1]["version_from"], rows[2]["version_to"]);
    assert_eq!(rows[1]["sequence_to"], 3);
    assert_eq!(rows[1]["source"], "login");
    assert_eq!(rows[4]["operation"], "secrets-rotate-finish");
    assert_eq!(rows[5]["sequence_to"], 4);
    assert_eq!(rows[7]["source"], "environment");
    assert_eq!(rows[7]["operator"], "pipeline");
    let table = output(&mut run(&["app", "changes", "--all"]));
    assert!(table.lines().all(|line| line.len() <= 100));
    assert!(output(&mut run(&["app", "changes", "--all", "--csv"])).contains("cart/TOKEN"));
    assert_eq!(
        output(&mut run(&["app", "changes", "--cluster", "--json"])).trim(),
        "[]"
    );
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
