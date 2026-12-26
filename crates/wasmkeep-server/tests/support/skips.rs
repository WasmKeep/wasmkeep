//! What a test needs and may not find: a component built before, a server, a
//! program. Without it the test leaves itself, or a part, out and passes, and
//! nextest hides what a passed test prints. So it says so in a file too, the
//! one that `WASMKEEP_SKIPS` names: `scripts/check-skips.py` reads those of
//! every CI job, and a test that no job ran whole fails there. Shared via
//! `#[path]`.
#![allow(dead_code, reason = "not every test binary needs each kind")]
#![allow(clippy::panic)] // test code

use std::io::Write as _;
use std::path::Path;

/// Whether `what` is `there`: without it, the caller leaves the test, or the
/// part that needs it, out.
pub(crate) fn need(there: bool, what: &str) -> bool {
    if !there {
        eprintln!("skipped: it needs {what}");
    }
    if let Some(file) = std::env::var_os("WASMKEEP_SKIPS") {
        let of = |name: &str| std::env::var(name).unwrap_or_else(|_| "?".into());
        let line = format!(
            "{}/{}\t{}\t{}\t{}\t{what}\n",
            of("NEXTEST_RUN_ID"),
            std::process::id(),
            of("NEXTEST_BINARY_ID"),
            of("NEXTEST_TEST_NAME"),
            if there { "there" } else { "missing" },
        );
        let file = std::fs::File::options()
            .append(true)
            .create(true)
            .open(file);
        // One write: the tests of other processes write here too.
        file.and_then(|mut f| f.write_all(line.as_bytes()))
            .unwrap_or_else(|e| panic!("WASMKEEP_SKIPS: {e}"));
    }
    there
}

/// The value of the variable `name`, which names a server or a bucket to test
/// against. Empty is not set.
pub(crate) fn var(name: &str) -> Option<String> {
    let value = std::env::var(name).ok().filter(|v| !v.is_empty());
    need(value.is_some(), name).then_some(value).flatten()
}

/// [`need`], of what a language's toolchain gives: with
/// `WASMKEEP_REQUIRE_LANGS` set (CI's languages job, `scripts/languages.sh`) it
/// must be there.
pub(crate) fn language(there: bool, what: &str) -> bool {
    assert!(
        there || std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none(),
        "WASMKEEP_REQUIRE_LANGS is set, and this test needs {what}"
    );
    need(there, what)
}

/// Whether this component, which the test does not build itself, is there: see
/// its README or `build.sh`.
pub(crate) fn is_built(wasm: &Path) -> bool {
    // From the repository's root, where all of its folders are there.
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize();
    let folder = wasm.parent().and_then(|p| p.canonicalize().ok());
    let shown = match (&folder, root) {
        (Some(folder), Ok(root)) => folder.strip_prefix(root).unwrap_or(folder),
        _ => wasm.parent().unwrap_or(wasm),
    };
    let file = wasm.file_name().unwrap_or_default().display();
    let what = format!("{}/{file}, built", shown.display());
    language(wasm.exists(), &what)
}

/// The bytes of [`is_built`]'s component.
pub(crate) fn built(wasm: &Path) -> Option<Vec<u8>> {
    is_built(wasm)
        .then(|| std::fs::read(wasm).unwrap_or_else(|e| panic!("{}: {e}", wasm.display())))
}
