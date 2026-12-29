#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::sync::Arc;

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;

const APP: &str = "[app]\ntenant='acme'\nname='shop'\n";
const VALUE: &str = "planted-config-value";

fn run(
    path: &Path,
    flags: &[&str],
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> serde_json::Value {
    let cli = Cli::try_parse_from(
        [
            "wasmkeep",
            "deploy",
            "--bucket",
            "s3://example",
            "--app",
            "acme/shop",
            "--confined",
            "--json",
            "--yes",
            "--project",
            path.to_str().unwrap(),
        ]
        .into_iter()
        .chain(flags.iter().copied()),
    )
    .unwrap();
    let Command::Deploy(args) = cli.command else {
        unreachable!()
    };
    let mut stdout = Vec::new();
    let result = deploy_with(
        args,
        Recording::Operator(Some("gh-42")),
        |_| {
            let bucket = store.expect("refusal must precede even opening the store");
            Ok((bucket.clone(), String::new(), bucket))
        },
        &mut |line| stdout.push(line.to_owned()),
    );
    assert_eq!(stdout.len(), 1);
    assert!(!stdout[0].contains(VALUE));
    let row: serde_json::Value = serde_json::from_str(&stdout[0]).unwrap();
    assert_eq!(row.as_object().unwrap().len(), 5);
    assert_eq!(row["app"], "acme/shop");
    assert_eq!(
        result.is_ok(),
        matches!(row["result"].as_str(), Some("deployed" | "unchanged")),
        "{row} {result:?}"
    );
    row
}

#[test]
fn confined_refusals_never_open_the_store() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap().join("app");
    fs::create_dir_all(root.join("web/sub")).unwrap();
    fs::write(root.join("web/file"), "MODE=ok").unwrap();
    fs::write(tmp.path().join("outside"), "MODE=outside").unwrap();
    symlink("web/file", root.join("link")).unwrap();
    symlink("web", root.join("middle")).unwrap();
    let project = root.join("wasmkeep.toml");
    for entry in [
        "[classes.c]\ncomponent='../outside'",
        "[front]\ncomponent='web/../web/file'",
        &format!("[front]\ncomponent='{}'", root.join("web/file").display()),
        "[classes.c]\ncomponent='link'",
        "[front]\ncomponent='middle/file'",
        "[classes.c]\ncomponent='web/file'\nconfig='../outside'",
        "[front]\ncomponent='web/file'\nconfig='link'",
        "[assets]\ndir='middle'",
        "[assets]\ndir='middle/sub'",
        "[assets]\ndir='web'\nbuild='touch ran'",
        "[classes.c]\ncomponent='web/file'\nbuild='touch ran'",
    ] {
        fs::write(&project, format!("{APP}{entry}")).unwrap();
        let row = run(&project, &[], None);
        assert_eq!(row["result"], "refused", "{entry}");
        assert!(row["request_id"].is_null());
        assert!(!root.join("ran").exists());
    }
    fs::write(&project, format!("{APP}[assets]\ndir='web'")).unwrap();
    symlink("wasmkeep.toml", root.join("alias")).unwrap();
    symlink("app", tmp.path().join("via")).unwrap();
    for path in [root.join("alias"), tmp.path().join("via/wasmkeep.toml")] {
        assert_eq!(run(&path, &[], None)["result"], "refused");
    }
    fs::create_dir(root.join("web/.hidden")).unwrap();
    symlink("../file", root.join("web/.hidden/link")).unwrap();
    assert_eq!(run(&root, &[], None)["result"], "refused");
    fs::remove_file(root.join("web/.hidden/link")).unwrap();
    symlink("../file", root.join("web/sub/link")).unwrap();
    assert_eq!(run(&root, &[], None)["result"], "refused");
}

#[test]
fn confined_json_deploys_once_and_reports_the_same_version() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::create_dir_all(root.join("web/sub")).unwrap();
    fs::write(root.join("web/sub/index.html"), "hello").unwrap();
    fs::copy(
        prebuilt::guest("examples/counter", "counter"),
        root.join("counter.wasm"),
    )
    .unwrap();
    fs::write(root.join("settings"), format!("MODE={VALUE}")).unwrap();
    fs::write(
        root.join("wasmkeep.toml"),
        format!(
            "{APP}\
        [classes.counter]\ncomponent='./counter.wasm'\nconfig='settings'\nbuild='exit 1'\n\
        [assets]\ndir='web'"
        ),
    )
    .unwrap();
    let bucket = Arc::new(object_store::memory::InMemory::new());
    let first = run(&root, &["--no-build"], Some(bucket.clone()));
    assert_eq!(first["result"], "deployed", "{first}");
    assert_eq!(first["seq"], 1);
    assert_eq!(first["version"].as_str().unwrap().len(), 16);
    assert_eq!(first["request_id"].as_str().unwrap().len(), 16);
    let next = run(&root, &["--no-build"], Some(bucket));
    assert_eq!(next["result"], "unchanged");
    assert_eq!(next["version"], first["version"]);
    assert_eq!(next["seq"], first["seq"]);
    assert_ne!(next["request_id"], first["request_id"]);
}

#[test]
fn confined_reads_from_the_directory_that_held_the_project() {
    let tmp = tempfile::tempdir().unwrap();
    let parent = tmp.path().canonicalize().unwrap();
    let dir = parent.join("app");
    fs::create_dir(&dir).unwrap();
    fs::write(
        dir.join("wasmkeep.toml"),
        format!("{APP}[classes.c]\ncomponent='c'\nconfig='settings'\n[assets]\ndir='web'"),
    )
    .unwrap();
    fs::write(dir.join("c"), "original").unwrap();
    fs::write(dir.join("settings"), "MODE=original").unwrap();
    fs::create_dir(dir.join("web")).unwrap();
    fs::write(dir.join("web/original"), "original").unwrap();
    let (p, root) = project::confined::Root::load(Some(&dir), false).unwrap();
    fs::rename(&dir, parent.join("moved")).unwrap();
    symlink(&parent, &dir).unwrap();
    fs::write(parent.join("c"), "replacement").unwrap();
    fs::write(parent.join("settings"), "MODE=replacement").unwrap();
    let parts = project::read_parts_from(&p, Some(&root), &mut |_| {}).unwrap();
    assert_eq!(parts.classes[0].1, b"original");
    assert_eq!(parts.config["c"]["MODE"], "original");
    assert!(
        root.scan(p.assets.as_ref().unwrap())
            .unwrap()
            .bundle
            .index
            .files
            .contains_key("original")
    );
}

/// Whoever kills the command while it removes old versions has the result already.
#[test]
fn the_result_is_told_before_old_versions_are_removed() {
    use object_store::ObjectStore as _;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::copy(
        prebuilt::guest("examples/counter", "counter"),
        root.join("counter.wasm"),
    )
    .unwrap();
    fs::write(
        root.join("wasmkeep.toml"),
        format!("{APP}[classes.counter]\ncomponent='counter.wasm'\nconfig='settings'"),
    )
    .unwrap();
    let bucket = Arc::new(object_store::memory::InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let versions = || {
        let app = object_store::path::Path::from("apps/acme/shop");
        let list = bucket.list_with_delimiter(Some(&app));
        let found = rt.block_on(list).unwrap().common_prefixes;
        let version = |p: &&object_store::path::Path| p.filename().unwrap().len() == 16;
        found.iter().filter(version).count()
    };
    let mut told = 0;
    for n in 0..8 {
        fs::write(root.join("settings"), format!("MODE={n}")).unwrap();
        let project = root.to_str().unwrap();
        let flags = ["--confined", "--json", "--version-retention-secs", "0"];
        let cli = ["wasmkeep", "deploy", "--bucket", "s3://example"];
        let cli = cli.into_iter().chain(["--project", project]).chain(flags);
        let Command::Deploy(args) = Cli::try_parse_from(cli).unwrap().command else {
            unreachable!()
        };
        let open = |_: &str| Ok((bucket.clone() as _, String::new(), bucket.clone() as _));
        let recording = Recording::Operator(Some("gh-42"));
        deploy_with(args, recording, open, &mut |_| told = versions()).unwrap();
    }
    assert_eq!(told, versions() + 1);
}
