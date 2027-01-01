//! `wasmkeep new`: every variant (Rust, TypeScript, Python, and Go with TinyGo and
//! with standard Go, each with and without a front) written into an empty directory, linted, then built and served by
//! `wasmkeep dev` as its README says, and answering the README's requests.
//! A non-empty directory, or a bad `--app`, is refused before anything is
//! written.
//!
//! The generated manifests name the SDK at the CLI's own version, which a
//! registry may not have yet (between a version bump and its release), so
//! the builds here take the SDK from this checkout without changing a
//! generated file: Rust through a `[patch.crates-io]` in a
//! `.cargo/config.toml` beside the project (cargo reads the configuration
//! of every parent directory), TypeScript through `node_modules` links to
//! `sdks/typescript` in place of `npm install`, Python through a
//! `.venv/bin/python` that finds `sdks/python`, Go through a `go.work` beside
//! the project. A variant whose tools are missing (`node_modules` in
//! `sdks/typescript`, componentize-py, TinyGo 0.45, componentize-go) is skipped,
//! and fails with `WASMKEEP_REQUIRE_LANGS=1`.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;
mod support;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use support::request;

/// The version the generated manifests must name: the CLI's.
const VERSION: &str = env!("CARGO_PKG_VERSION");

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

/// `wasmkeep new ARGS...` in `cwd`: whether it succeeded, and its output.
fn new(cwd: &Path, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .current_dir(cwd)
        .arg("new")
        .args(args)
        .output()
        .unwrap();
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

fn read(dir: &Path, file: &str) -> String {
    std::fs::read_to_string(dir.join(file)).unwrap_or_else(|e| panic!("{file}: {e}"))
}

/// Runs `program args` in `dir`, failing the test if it fails.
fn run(dir: &Path, program: &str, args: &[&str]) {
    let status = Command::new(program)
        .current_dir(dir)
        .args(args)
        .status()
        .unwrap_or_else(|e| panic!("{program}: {e}"));
    assert!(status.success(), "{program} {args:?} in {}", dir.display());
}

/// A new project `hits` in a temporary directory: the directory, and the
/// project's path in it.
fn generate(args: &[&str]) -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let mut all = vec!["hits"];
    all.extend_from_slice(args);
    let (ok, out) = new(temp.path(), &all);
    assert!(ok, "{out}");
    let dir = temp.path().join("hits");
    // What every variant has, and what it tells the reader to run.
    let readme = read(&dir, "README.md");
    for command in [
        "wasmkeep dev",
        "wasmkeep serve --project .",
        "wasmkeep deploy",
    ] {
        assert!(readme.contains(command), "README.md: no {command}");
        assert!(out.contains(command), "the next steps: no {command}: {out}");
    }
    let ignore = read(&dir, ".gitignore");
    for line in [".env.local", ".wasmkeep/"] {
        assert!(ignore.lines().any(|l| l == line), ".gitignore: {line}");
    }
    assert!(read(&dir, ".env.local.example").contains("chmod 600"));
    assert!(!dir.join(".env.local").exists());
    let file = read(&dir, "wasmkeep.toml");
    assert!(
        file.contains("tenant = \"my-team\"\nname = \"hits\""),
        "{file}"
    );
    assert!(!file.contains("{{") && !readme.contains("{{"), "{file}");
    (temp, dir)
}

/// The Rust crates build against this checkout's SDK (see the top).
fn redirect_rust_sdk(temp: &Path) {
    let sdk = repo().join("crates/wasmkeep-sdk");
    std::fs::create_dir(temp.join(".cargo")).unwrap();
    std::fs::write(
        temp.join(".cargo/config.toml"),
        format!(
            "[patch.crates-io]\nwasmkeep-sdk = {{ path = {:?} }}\n",
            sdk.display().to_string()
        ),
    )
    .unwrap();
}

/// A generated crate: its pin, then fmt and clippy as CI runs them on the
/// examples (the templates are not part of the workspace's own checks).
fn check_crate(dir: &Path, front: bool) {
    let manifest = read(dir, "Cargo.toml");
    let pin = if front {
        format!("wasmkeep-sdk = {{ version = \"={VERSION}\", default-features = false }}")
    } else {
        format!("wasmkeep-sdk = \"={VERSION}\"")
    };
    assert!(manifest.contains(&pin), "{manifest}");
    assert!(manifest.contains("\n[workspace]\n"), "{manifest}");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    run(dir, &cargo, &["fmt", "--check"]);
    run(
        dir,
        &cargo,
        &[
            "clippy",
            "--release",
            "--target",
            "wasm32-wasip2",
            "--quiet",
            "--",
            "-D",
            "warnings",
        ],
    );
}

/// `sdks/typescript`, if its dependencies are installed.
fn ts_sdk() -> Option<PathBuf> {
    let sdk = repo().join("sdks/typescript");
    let ready =
        sdk.join("node_modules").is_dir() && Command::new("node").arg("--version").output().is_ok();
    let needs = "node and sdks/typescript/node_modules (npm ci there)";
    skips::language(ready, needs).then_some(sdk)
}

/// What `npm install` would do with the pinned SDK, from this checkout;
/// then the type check.
fn link_ts_sdk(dir: &Path, sdk: &Path) {
    let manifest = read(dir, "package.json");
    assert!(
        manifest.contains(&format!("\"@wasmkeep/sdk\": \"{VERSION}\"")),
        "{manifest}"
    );
    std::fs::create_dir_all(dir.join("node_modules/@wasmkeep")).unwrap();
    std::fs::create_dir_all(dir.join("node_modules/.bin")).unwrap();
    std::os::unix::fs::symlink(sdk, dir.join("node_modules/@wasmkeep/sdk")).unwrap();
    std::os::unix::fs::symlink(
        sdk.join("bin/wasmkeep-ts.mjs"),
        dir.join("node_modules/.bin/wasmkeep-ts"),
    )
    .unwrap();
    let tsc = sdk.join("node_modules/typescript/bin/tsc");
    run(dir, "node", &[tsc.to_str().unwrap(), "--noEmit", "-p", "."]);
}

/// `wasmkeep dev` in the project: it runs every build first, cold here.
fn dev(temp: tempfile::TempDir, dir: PathBuf) -> support::Dev {
    support::start_dev(temp, dir, 100, Duration::from_secs(600))
}

const OVER_BUDGET: &str = "exceeded its CPU budget";

/// A request that starts an actor. The start takes a few ms of its 50 ms of
/// CPU, but what a busy host takes from a virtual machine may be counted as
/// well (`thread_cpu` in wasmkeep-runtime), and `dev` has no flag for more. A
/// start that ended so is asked for once more: it is undone, so nothing is
/// counted twice.
fn starts(dev: &support::Dev, method: &str, path: &str) -> (u16, String) {
    let before = dev.log().matches(OVER_BUDGET).count();
    let answer = request(dev.addr, method, path, "", "").unwrap();
    if answer.0 >= 500 && dev.log().matches(OVER_BUDGET).count() > before {
        return request(dev.addr, method, path, "", "").unwrap();
    }
    answer
}

/// The README's requests, without a front: the class is open.
fn counts_without_a_front(dev: &support::Dev) {
    let a = dev.addr;
    let post = starts(dev, "POST", "/actor/counter/alice");
    assert_eq!(post, (200, "1\n".into()), "{}", dev.log());
    let post = request(a, "POST", "/actor/counter/alice", "", "").unwrap();
    assert_eq!(post, (200, "2\n".into()));
    let get = starts(dev, "GET", "/actor/counter/bob");
    assert_eq!(get, (200, "0\n".into()));
    clean_log(dev);
}

/// The README's requests, with a front: the page, the API, and the class
/// out of a client's reach.
fn counts_through_the_front(dev: &support::Dev) {
    let a = dev.addr;
    let (status, page) = starts(dev, "GET", "/");
    assert_eq!(status, 200, "{page} {}", dev.log());
    assert!(page.contains("<strong>0</strong>"), "{page}");
    // The page's button: one more, then back to the page.
    let (status, _) = request(a, "POST", "/", "", "").unwrap();
    assert_eq!(status, 303);
    let (_, page) = request(a, "GET", "/", "", "").unwrap();
    assert!(page.contains("<strong>1</strong>"), "{page}");

    let post = starts(dev, "POST", "/api/counter/alice");
    assert_eq!(post, (200, "1\n".into()), "{}", dev.log());
    let get = request(a, "GET", "/api/counter/alice", "", "").unwrap();
    assert_eq!(get, (200, "1\n".into()));
    // A name the front does not take: no actor is created for it.
    let (status, _) = request(a, "POST", "/api/counter/No%20Such", "", "").unwrap();
    assert_eq!(status, 404);
    // The class is internal: the front reaches it, a client does not.
    let (status, _) = request(a, "GET", "/actor/counter/alice", "", "").unwrap();
    assert_eq!(status, 403, "{}", dev.log());
    clean_log(dev);
}

/// No instance trapped or failed after its answer.
fn clean_log(dev: &support::Dev) {
    std::thread::sleep(Duration::from_millis(200));
    let log = dev.log();
    let failed = |l: &&str| {
        (l.contains("front request failed") || l.contains("trapped")) && !l.contains(OVER_BUDGET)
    };
    assert_eq!(log.lines().find(failed), None, "{log}");
}

#[test]
fn a_rust_actor_builds_and_dev_serves_it() {
    let (temp, dir) = generate(&["--lang", "rust"]);
    assert!(!dir.join("front").exists());
    redirect_rust_sdk(temp.path());
    check_crate(&dir.join("counter"), false);
    counts_without_a_front(&dev(temp, dir));
}

#[test]
fn a_rust_actor_with_a_front_builds_and_dev_serves_it() {
    let (temp, dir) = generate(&["--lang", "rust", "--front"]);
    redirect_rust_sdk(temp.path());
    check_crate(&dir.join("counter"), false);
    check_crate(&dir.join("front"), true);
    counts_through_the_front(&dev(temp, dir));
}

#[test]
fn a_typescript_actor_builds_and_dev_serves_it() {
    let Some(sdk) = ts_sdk() else { return };
    let (temp, dir) = generate(&["--lang", "typescript"]);
    assert!(!dir.join("src/front.ts").exists());
    link_ts_sdk(&dir, &sdk);
    counts_without_a_front(&dev(temp, dir));
}

#[test]
fn a_typescript_actor_with_a_front_builds_and_dev_serves_it() {
    let Some(sdk) = ts_sdk() else { return };
    let (temp, dir) = generate(&["--lang", "typescript", "--front"]);
    link_ts_sdk(&dir, &sdk);
    counts_through_the_front(&dev(temp, dir));
}

/// What `program args` prints, if it runs.
fn output(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

#[test]
fn a_python_actor_builds_and_dev_serves_it() {
    python(&[], counts_without_a_front);
}

#[test]
fn a_python_actor_with_a_front_builds_and_dev_serves_it() {
    python(&["--front"], counts_through_the_front);
}

fn python(more: &[&str], counts: fn(&support::Dev)) {
    use std::os::unix::fs::PermissionsExt as _;
    let python = std::env::var("PYTHON").unwrap_or_else(|_| "python3".into());
    let ready = output("componentize-py", &["--version"]).is_some()
        || output(&python, &["-c", "import componentize_py"]).is_some();
    if !skips::language(ready, "componentize-py") {
        return;
    }
    let (temp, dir) = generate(&[&["--lang", "python"], more].concat());
    assert_eq!(
        read(&dir, "requirements.txt"),
        format!("wasmkeep=={VERSION}\n")
    );
    // What the README's `pip install` would do, from this checkout.
    let bin = dir.join(".venv/bin");
    std::fs::create_dir_all(&bin).unwrap();
    let script = format!(
        "#!/bin/sh\nPYTHONPATH='{}' exec {python} \"$@\"\n",
        repo().join("sdks/python").display()
    );
    std::fs::write(bin.join("python"), script).unwrap();
    std::fs::set_permissions(bin.join("python"), std::fs::Permissions::from_mode(0o755)).unwrap();
    counts(&dev(temp, dir));
}

/// The Go project against this checkout's SDK: a workspace beside it, which
/// `go` finds as cargo finds its configuration, in place of `go mod tidy`.
fn link_go_sdk(temp: &Path, dir: &Path) {
    let manifest = read(dir, "go.mod");
    assert!(
        manifest.contains(&format!("/sdks/go v{VERSION}\n")),
        "{manifest}"
    );
    let sdk = repo().join("sdks/go");
    run(
        temp,
        "go",
        &["work", "init", "./hits", sdk.to_str().unwrap()],
    );
    // componentize-go lists the modules, and then `go` asks for the version that go.mod
    // names all the same. Its tag comes after the release commit was tested.
    let replace = format!(
        "github.com/wasmkeep/wasmkeep/sdks/go@v{VERSION}={}",
        sdk.display()
    );
    run(temp, "go", &["work", "edit", "-replace", &replace]);
    let listed = Command::new("gofmt").arg("-l").arg(dir).output().unwrap();
    assert!(listed.stdout.is_empty(), "gofmt: {listed:?}");
    run(dir, "go", &["vet", "./..."]);
}

#[test]
fn a_go_actor_builds_with_tinygo_and_dev_serves_it() {
    tinygo(&[], counts_without_a_front);
}

#[test]
fn a_go_actor_with_a_front_builds_with_tinygo_and_dev_serves_it() {
    tinygo(&["--front"], counts_through_the_front);
}

fn tinygo(more: &[&str], counts: fn(&support::Dev)) {
    // `tinygo version 0.45.0 linux/amd64 ...`
    let version = output("tinygo", &["version"]).unwrap_or_default();
    let minor = version
        .split(' ')
        .nth(2)
        .and_then(|v| v.strip_prefix("0."))
        .and_then(|v| v.split('.').next()?.parse::<u32>().ok());
    if !skips::language(minor.is_some_and(|m| m >= 45), "TinyGo 0.45 or later") {
        return;
    }
    let (temp, dir) = generate(&[&["--lang", "go"], more].concat());
    link_go_sdk(temp.path(), &dir);
    counts(&dev(temp, dir));
}

#[test]
fn a_go_actor_builds_with_standard_go_and_dev_serves_it() {
    standard_go(&[], counts_without_a_front);
}

#[test]
fn a_go_actor_with_a_front_builds_with_standard_go_and_dev_serves_it() {
    standard_go(&["--front"], counts_through_the_front);
}

fn standard_go(more: &[&str], counts: fn(&support::Dev)) {
    let componentize = std::env::var("COMPONENTIZE_GO").unwrap_or("componentize-go".into());
    if !skips::language(
        output(&componentize, &["--version"]).is_some(),
        "componentize-go",
    ) {
        return;
    }
    let (temp, dir) = generate(&[&["--lang", "go"], more].concat());
    link_go_sdk(temp.path(), &dir);
    let go = match std::env::var("GO_STD") {
        Ok(go) => format!("export PATH=\"$(dirname '{go}'):$PATH\" GOTOOLCHAIN=local\n"),
        Err(_) => String::new(),
    };
    let parts: &[&str] = if more.is_empty() {
        &["build.sh"]
    } else {
        &["build.sh", "front/build.sh"]
    };
    for part in parts {
        // The line that the script gives for it, in place of TinyGo's.
        let script = read(&dir, part);
        let command = |start: &str| script.lines().find(|l| l.starts_with(start)).unwrap();
        let standard = command("# GOFLAGS=").trim_start_matches("# ");
        let standard = standard.replace("componentize-go -", &format!("{componentize} -"));
        let standard = standard.replace("componentize-go build", &format!("{componentize} build"));
        let script = script.replace(command("tinygo "), &standard);
        std::fs::write(
            dir.join(part),
            script.replace("set -eu\n", &format!("set -eu\n{go}")),
        )
        .unwrap();
    }
    counts(&dev(temp, dir));
}

#[test]
fn the_app_comes_from_the_flag() {
    let temp = tempfile::tempdir().unwrap();
    let (ok, out) = new(
        temp.path(),
        &["shop", "--lang", "rust", "--app", "acme/store"],
    );
    assert!(ok, "{out}");
    let file = read(&temp.path().join("shop"), "wasmkeep.toml");
    assert!(
        file.contains("tenant = \"acme\"\nname = \"store\""),
        "{file}"
    );
}

#[test]
fn a_directory_that_is_not_empty_or_a_bad_name_is_refused_and_nothing_is_written() {
    let temp = tempfile::tempdir().unwrap();
    let busy = temp.path().join("busy");
    std::fs::create_dir(&busy).unwrap();
    std::fs::write(busy.join("notes.txt"), "mine").unwrap();
    let (ok, out) = new(temp.path(), &["busy", "--lang", "rust"]);
    assert!(!ok, "{out}");
    assert!(out.contains("not empty"), "{out}");
    let left: Vec<_> = std::fs::read_dir(&busy).unwrap().collect();
    assert_eq!(left.len(), 1, "{out}");

    // A file is not a directory.
    std::fs::write(temp.path().join("file"), "").unwrap();
    let (ok, out) = new(temp.path(), &["file", "--lang", "rust"]);
    assert!(!ok, "{out}");

    // An app name a project file would refuse, given or taken from the
    // directory's name.
    for (dir, app) in [
        ("a", Some("Acme/x")),
        ("b", Some("acme")),
        ("c", Some("acme/_front")),
        ("9lives", None),
    ] {
        let mut args = vec![dir, "--lang", "rust"];
        if let Some(app) = app {
            args.extend(["--app", app]);
        }
        let (ok, out) = new(temp.path(), &args);
        assert!(!ok, "{args:?}: {out}");
        assert!(!temp.path().join(dir).exists(), "{args:?}: {out}");
    }

    // An empty directory is fine.
    std::fs::create_dir(temp.path().join("empty")).unwrap();
    let (ok, out) = new(temp.path(), &["empty", "--lang", "typescript"]);
    assert!(ok, "{out}");
    assert!(temp.path().join("empty/wasmkeep.toml").exists());
}
