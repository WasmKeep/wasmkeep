//! The mixed-version check, `scripts/mixed-version.sh`, as an ignored test:
//! three nodes of the previous published release (`OLD_VERSION`, v0.10.1 by
//! default) moved one at a time to this checkout's binary, one moved back
//! and up again; then, when this checkout is the next minor version, the
//! gate of ADR 0043 (the format the new minor version brings, refused
//! until `cluster upgrade finalize`), nodes of older releases started after
//! it, tracing across versions, the old CLI on the finalized cluster, the
//! skew check and the finalize with no live node; in both modes, the
//! markers cleaned before the first node moves and an uncleaned app that a
//! node of this checkout refuses (ADR 0045, section 6). It downloads the
//! release (gh), starts moto and takes about a quarter of an hour, so
//! it runs only when asked twice: with `--run-ignored only` and
//! `WASMKEEP_MIXED_VERSION=1`.
//!
//! The script's variables pass through: `MIXED_VERSION_NEW_VERSION=0.10.0`
//! builds this checkout once more as that version (the test-only feature
//! `test-version` of `wasmkeep-cluster`), into `target/mixed-version/build`,
//! for the next-minor phases before the workspace version is bumped.
//!
//! ```text
//! WASMKEEP_MIXED_VERSION=1 cargo nextest run -p wasmkeep-cli --test mixed_version \
//!   --run-ignored only --no-capture
//! ```
//!
//! A gate before tagging a release (docs/about/releasing.md), run on a
//! workstation alone; never part of CI.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;

use std::path::PathBuf;
use std::process::Command;

#[test]
#[ignore = "downloads the previous release and runs three nodes for minutes: scripts/mixed-version.sh"]
fn mixed_version_cluster() {
    if skips::var("WASMKEEP_MIXED_VERSION").is_none() {
        return;
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new(root.join("scripts/mixed-version.sh"))
        .current_dir(&root)
        .status()
        .expect("running scripts/mixed-version.sh");
    assert!(
        status.success(),
        "scripts/mixed-version.sh failed: see target/mixed-version/report.txt"
    );
}

#[path = "../src/backup/tests/s3.rs"]
mod s3;

/// The same bucket on either side of the format change. Leave the component
/// out on purpose. Only a node that took the manifest will ask for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_validates_manifest_semantics_before_asking_for_code() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::app_format::floor;

    let bucket = s3::S3::start("live", "us-east-1").await;
    let put = async |key: &str, body: Vec<u8>| {
        bucket.store.put(&key.into(), body.into()).await.unwrap();
    };
    put(
        &floor::relative_key("acme", "shop"),
        floor::encode(floor::OLDEST),
    )
    .await;
    put("apps/acme/shop/current", b"v1 1 3\n".to_vec()).await;
    let ten = include_str!("../../../scripts/mixed-version/manifest-10");
    let eleven = include_str!("../../../scripts/mixed-version/manifest-11");
    for (text, reason) in [
        (ten, "v1/counter.wasm"),
        (eleven, "v1/counter.wasm"),
        (
            include_str!("../../../scripts/mixed-version/manifest-11-tzif1"),
            "TZif version",
        ),
        ("wasmkeep-manifest 99\n", "unreadable v1/manifest"),
    ] {
        put("apps/acme/shop/v1/manifest", text.as_bytes().to_vec()).await;
        let dir = tempfile::tempdir().unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .env_clear()
            .envs(bucket.settings())
            .current_dir(dir.path())
            .args([
                "serve",
                "--app",
                "acme/shop",
                "--bucket",
                "s3://live",
                "--listen",
                "127.0.0.1:0",
                "--no-alarms",
            ])
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(reason),
            "{error}"
        );
    }
}
