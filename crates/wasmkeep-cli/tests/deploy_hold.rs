//! A deploy and the hold of a sharded map (`WASMKEEP_SHARD_HOLD` in the shard
//! class's configuration), with the binary and a small S3 server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::path::PathBuf;
use std::process::Command;

#[path = "../src/backup/tests/s3.rs"]
mod s3;
use s3::S3;

fn component() -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/counter");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(&root)
        .args(["build", "--release", "--locked"])
        .args(["--target", "wasm32-wasip2"])
        .status()
        .unwrap();
    assert!(status.success(), "building examples/counter");
    root.join("target/wasm32-wasip2/release/counter.wasm")
}

struct App {
    live: std::sync::Arc<S3>,
    dir: tempfile::TempDir,
}
impl App {
    /// `kv` and `other`, deployed from a project file that names no hold.
    async fn new() -> Self {
        let app = Self {
            live: S3::start("live", "us-east-1").await,
            dir: tempfile::tempdir().unwrap(),
        };
        std::fs::copy(component(), app.dir.path().join("c.wasm")).unwrap();
        std::fs::write(
            app.dir.path().join("hold.env"),
            "WASMKEEP_SHARD_HOLD=users\n",
        )
        .unwrap();
        app.file("");
        app.good(&[]);
        app
    }
    /// The project file, `kv` with this line.
    fn file(&self, line: &str) {
        let text = format!(
            "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.kv]\ncomponent = \"c.wasm\"\n\
             {line}\n[classes.other]\ncomponent = \"c.wasm\"\n"
        );
        std::fs::write(self.dir.path().join("wasmkeep.toml"), text).unwrap();
    }
    /// `wasmkeep deploy` in the file's directory.
    fn deploy(&self, args: &[&str]) -> (bool, String) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
        for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
            command.env_remove(name);
        }
        let output = command
            .envs(self.live.settings())
            .current_dir(self.dir.path())
            .args(["deploy", "--bucket", "s3://live/prod"])
            .args(args)
            .output()
            .unwrap();
        let text = [output.stdout, output.stderr].map(|b| String::from_utf8(b).unwrap());
        (output.status.success(), text.concat())
    }
    fn good(&self, args: &[&str]) -> String {
        let (done, text) = self.deploy(args);
        assert!(done, "{args:?}: {text}");
        text
    }
    fn hold_with_flags(&self) {
        let said = self.good(&FLAGS_HOLD);
        assert!(
            said.contains("config kv: WASMKEEP_SHARD_HOLD added"),
            "{said}"
        );
    }
}
const FLAGS_HOLD: [&str; 5] = [
    "--no-project",
    "--app",
    "acme/shop",
    "--config",
    "kv=hold.env",
];

fn refused((done, said): (bool, String)) {
    assert!(!done, "{said}");
    for words in [
        "class kv holds the sharded maps users",
        "WASMKEEP_SHARD_HOLD=users",
        "Nothing was written",
        "--lift-hold kv",
    ] {
        assert!(said.contains(words), "{words}: {said}");
    }
}

/// The file is the whole version. It does not name the hold, which was set with
/// flags: before 0.20 such a deploy lifted it, with one line in its plan.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_from_a_file_without_the_hold_is_refused() {
    let app = App::new().await;
    app.hold_with_flags();
    refused(app.deploy(&[]));
    // Nothing changed: the version with the hold is the current one still.
    let again = app.good(&FLAGS_HOLD);
    assert!(
        again.contains("unchanged") || again.contains("nothing changed"),
        "{again}"
    );
    // A class that goes takes its hold with it.
    let kv = "[classes.kv]\ncomponent = \"c.wasm\"\n";
    let path = app.dir.path().join("wasmkeep.toml");
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, text.replace(kv, "")).unwrap();
    refused(app.deploy(&[]));

    // The first way out: the file names it.
    app.file("config = \"hold.env\"");
    app.good(&[]);
    // For another map, or one more: that is said, not left out.
    std::fs::write(
        app.dir.path().join("hold.env"),
        "WASMKEEP_SHARD_HOLD=users,orders\n",
    )
    .unwrap();
    let said = app.good(&[]);
    assert!(
        said.contains("config kv: WASMKEEP_SHARD_HOLD changed"),
        "{said}"
    );
    // The flag and the value contradict each other.
    let (done, said) = app.deploy(&["--lift-hold", "kv"]);
    assert!(!done && said.contains("take that line out"), "{said}");
    // The second way out.
    app.file("");
    let (done, said) = app.deploy(&["--lift-hold", "kw"]);
    assert!(!done && said.contains("does not have"), "{said}");
    let said = app.good(&["--lift-hold", "kv"]);
    assert!(
        said.contains("config kv: WASMKEEP_SHARD_HOLD removed"),
        "{said}"
    );
    // The same command again, as a script may run it.
    app.good(&["--lift-hold", "kv"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_with_flags_lifts_the_hold_on_purpose_only() {
    let app = App::new().await;
    let flags = |more: &[&'static str]| [&FLAGS_HOLD[..3], more].concat();
    std::fs::write(
        app.dir.path().join("hold.env"),
        "MODE=a\nWASMKEEP_SHARD_HOLD=users\n",
    )
    .unwrap();
    app.hold_with_flags();
    // Another class, and the hold is kept, as before.
    app.good(&flags(&["--access", "other=open"]));
    std::fs::write(app.dir.path().join("mode.env"), "MODE=b\n").unwrap();
    refused(app.deploy(&flags(&["--config", "kv=mode.env"])));
    refused(app.deploy(&flags(&["--config", "kv="])));
    // Back to the version before the hold, and forward again.
    app.good(&flags(&["--access", "other=internal"]));
    let said = app.good(&flags(&["--lift-hold", "kv"]));
    assert!(
        said.contains("config kv: WASMKEEP_SHARD_HOLD removed"),
        "{said}"
    );
    assert!(!said.contains("MODE"), "the rest is kept: {said}");
    app.good(&flags(&["--config", "kv=hold.env"]));
    refused(app.deploy(&flags(&["--rollback"])));
    app.good(&flags(&["--rollback", "--lift-hold", "kv"]));
}
