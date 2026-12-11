//! `wasmkeep dev --experimental-wasi-0-3` (#548): the Rust counter built
//! for WASI 0.3 (examples/counter-p3) runs under `dev` with the opt-in, as
//! under `serve`; without it, `dev` refuses it at start, naming the flag.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use support::request;

/// The crate directory of examples/counter-p3.
fn counter_p3() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/counter-p3")
}

/// `wasmkeep dev` on counter-p3, in `dir`, logging to `dir/dev.log`.
fn dev(dir: &Path, extra: &[&str]) -> Child {
    let log = std::fs::File::create(dir.join("dev.log")).unwrap();
    Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .current_dir(dir)
        .args(["dev", "--listen", "127.0.0.1:0", "--data-dir"])
        .arg(dir.join("data"))
        .args(extra)
        .arg(counter_p3())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .stdin(Stdio::null())
        .spawn()
        .unwrap()
}

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The address `dev` serves counter-p3 at, once it logged it (`serving
/// counter-p3 at http://ADDR/actor/...`); panics if it exits first.
fn serving(child: &mut Child, log: &Path) -> SocketAddr {
    const MARK: &str = "serving counter-p3 at http://";
    let started = Instant::now();
    loop {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        if let Some(at) = text.find(MARK) {
            let rest = &text[at + MARK.len()..];
            return rest[..rest.find('/').unwrap()].parse().unwrap();
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("dev exited ({status}) before serving:\n{text}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(600),
            "dev did not serve:\n{text}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn dev_runs_a_0_3_class_only_with_the_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    // Without the flag: refused at start, by name. The first build may
    // take minutes on a cold cache.
    let mut without = Killed(dev(dir.path(), &[]));
    let started = Instant::now();
    let status = loop {
        if let Some(status) = without.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(600),
            "dev did not exit:\n{}",
            std::fs::read_to_string(dir.path().join("dev.log")).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let log = std::fs::read_to_string(dir.path().join("dev.log")).unwrap();
    assert!(
        !status.success() && log.contains("--experimental-wasi-0-3"),
        "{status}:\n{log}"
    );

    let mut with = Killed(dev(dir.path(), &["--experimental-wasi-0-3"]));
    let addr = serving(&mut with.0, &dir.path().join("dev.log"));
    let count = |method| {
        let (status, body) = request(addr, method, "/actor/counter-p3/a", "", "").unwrap();
        assert_eq!(status, 200, "{body}");
        body.trim().to_owned()
    };
    assert_eq!(count("GET"), "0");
    assert_eq!(count("POST"), "1");
    assert_eq!(count("POST"), "2");
}
