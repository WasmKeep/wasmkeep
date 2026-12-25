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

/// The file is the whole version, and it does not name the hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_from_a_file_without_the_hold_lifts_it() {
    let app = App::new().await;
    app.hold_with_flags();
    let said = app.good(&[]);
    assert!(
        said.contains("config kv: WASMKEEP_SHARD_HOLD removed"),
        "{said}"
    );
    assert!(!said.contains("warning"), "{said}");
}
