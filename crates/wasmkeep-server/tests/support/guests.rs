//! Builds guest components for tests and benches. Shared via `#[path]`.

use std::path::PathBuf;
use std::process::Command;

use wasmkeep_runtime::{ComponentCache, Runtime};
use wasmtime::component::Component;

/// Builds the guest crate at `dir` (relative to the wasmkeep-server crate)
/// for wasm32-wasip2 and returns the component bytes.
pub(crate) fn build_guest(dir: &str, name: &str) -> Vec<u8> {
    // CI builds the guests before the run (scripts/build-test-guests.sh) and
    // names the directory of components here: a test then reads its guest
    // instead of building it cold inside its time limit. A guest missing
    // there is built as below.
    if let Some(prebuilt) = std::env::var_os("WASMKEEP_TEST_GUESTS")
        && let Ok(bytes) = std::fs::read(PathBuf::from(prebuilt).join(format!("{name}.wasm")))
    {
        return bytes;
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(dir);
    // Share one successful build across nextest's per-test processes. A new
    // run always asks Cargo to check freshness, including SDK and WIT changes.
    let cache = root.join("target/test-guests");
    std::fs::create_dir_all(&cache).unwrap();
    let lock = std::fs::File::create(cache.join(format!("{name}.lock"))).unwrap();
    lock.lock().unwrap();
    let stamp = cache.join(format!("{name}.run"));
    let cached = cache.join(format!("{name}.wasm"));
    let run = std::env::var("NEXTEST_RUN_ID").ok();
    if let Some(run) = &run
        && std::fs::read_to_string(&stamp).ok().as_ref() == Some(run)
        && let Ok(bytes) = std::fs::read(&cached)
    {
        return bytes;
    }
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .current_dir(&root)
        .args([
            "build",
            "-j",
            "4",
            "--release",
            "--locked",
            "--target",
            "wasm32-wasip2",
            "--message-format=json-render-diagnostics",
        ])
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap_or_else(|e| panic!("running cargo for {dir}: {e}"));
    assert!(output.status.success(), "building {dir} failed");
    // Cargo reports the real artifact path, including CARGO_TARGET_DIR and
    // target-dir in a Cargo config; never guess it from the guest's directory.
    let artifact = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|message| {
            message["reason"] == "compiler-artifact" && message["target"]["name"] == name
        })
        .flat_map(|message| message["filenames"].as_array().cloned().unwrap_or_default())
        .filter_map(|file| file.as_str().map(PathBuf::from))
        .find(|file| file.extension().is_some_and(|ext| ext == "wasm"))
        .unwrap_or_else(|| panic!("Cargo reported no component for {dir} ({name})"));
    let bytes = std::fs::read(artifact).unwrap();
    if let Some(run) = run {
        std::fs::write(cached, &bytes).unwrap();
        std::fs::write(stamp, run).unwrap();
    }
    bytes
}

/// Compiles `wasm` through an on-disk cache shared by every test process
/// (under cargo's per-target temporary directory). Components that embed a
/// language runtime (TypeScript, Python) take tens of seconds to compile,
/// and each test runs in its own process: without the cache, every such
/// test paid that again. Keyed by the engine's compatibility hash and the
/// bytes, so a change to either recompiles.
#[allow(dead_code, reason = "not every test binary compiles through it")]
pub(crate) fn compile(runtime: &Runtime, wasm: &[u8]) -> Component {
    // Set for integration tests; unit tests that share this file use the
    // workspace's target directory.
    let tmp = option_env!("CARGO_TARGET_TMPDIR").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp"),
        PathBuf::from,
    );
    let cache = ComponentCache::new(runtime.clone(), tmp.join("components")).unwrap();
    // On a miss, one compile per component across test processes: the
    // others wait here, then load what the first one wrote. Without it,
    // every test of a freshly built guest compiled it at once (eighteen
    // compiles of seven components, each test taking the whole time).
    let path = cache.path_for(wasm);
    let _lock = if path.exists() {
        None
    } else {
        let lock = std::fs::File::create(path.with_extension("lock")).unwrap();
        lock.lock().unwrap();
        Some(lock)
    };
    cache.get_or_compile(wasm).unwrap()
}
