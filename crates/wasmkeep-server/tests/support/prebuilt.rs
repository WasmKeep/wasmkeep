//! The component of a guest crate of this repository, as a file. Shared via
//! `#[path]`, by the crates whose tests start the binary with one.
#![allow(clippy::unwrap_used, clippy::panic)] // test code

use std::path::{Path, PathBuf};
use std::process::Command;

/// The guest crate at `dir`, from the repository's root, built for
/// wasm32-wasip2: `<name>.wasm`.
///
/// CI builds the guests before the tests (`scripts/build-test-guests.sh`, which
/// finds the calls of this function whose arguments are written out) and names
/// their directory in `WASMKEEP_TEST_GUESTS`. One that is not there is built
/// here, cold on a new runner: inside the test's time limit, while others wait
/// for cargo's lock.
pub(crate) fn guest(dir: &str, name: &str) -> PathBuf {
    let file = format!("{name}.wasm");
    if let Some(before) = std::env::var_os("WASMKEEP_TEST_GUESTS") {
        let wasm = Path::new(&before).join(&file);
        if wasm.is_file() {
            return wasm;
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(dir);
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(&root)
        .args(["build", "-j", "4", "--release", "--locked"])
        .args(["--target", "wasm32-wasip2"])
        .status()
        .unwrap_or_else(|e| panic!("cargo for {dir}: {e}"));
    assert!(status.success(), "building {dir} failed");
    root.join("target/wasm32-wasip2/release").join(file)
}
