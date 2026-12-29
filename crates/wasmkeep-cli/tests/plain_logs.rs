//! A node whose log goes to a file or a pipe writes it without colour
//! codes: they only make sense on a terminal.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/prebuilt.rs"]
mod prebuilt;
mod support;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn counter_wasm() -> PathBuf {
    prebuilt::guest("examples/counter", "counter")
}

#[test]
fn a_log_written_to_a_file_has_no_colour_codes() {
    let wasm = counter_wasm();
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("node.log");
    let child = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(["serve", "--actor"])
        .arg(format!("counter={}", wasm.display()))
        .arg("--data-dir")
        .arg(dir.path().join("data"))
        .arg("--cache-dir")
        .arg(dir.path().join("cache"))
        // Bound by the server, read from its log (support/mod.rs).
        .args(["--listen", "127.0.0.1:0"])
        .env("RUST_LOG", "info")
        // NO_COLOR would hide colours whether or not the file is checked.
        .env_remove("NO_COLOR")
        .stdin(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut node = Node(child);
    support::listening_on(&mut node.0, &log, Duration::from_secs(60));
    let text = std::fs::read_to_string(&log).unwrap();
    assert!(
        !text.contains('\u{1b}'),
        "colour codes in a log file:\n{text}"
    );
}

#[test]
fn structured_guest_output_keeps_the_real_address() {
    use serde_json::Value;
    use std::io::{BufRead, BufReader};
    let wasm = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/test-actor",
        "test_actor",
    );
    let dir = tempfile::tempdir().unwrap();
    let mut node = Node(
        Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .current_dir(dir.path())
            .args(["serve", "--log-format", "json", "--actor"])
            .arg(format!("t={}", wasm.display()))
            .args(["--listen", "127.0.0.1:0", "--guest-log-rate", "1"])
            .env("RUST_LOG", "info")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut rows = BufReader::new(node.0.stderr.take().unwrap())
        .lines()
        .map(|line| {
            let line = line.unwrap();
            assert!(!line.contains(['\x1b', '\u{202e}']));
            serde_json::from_str::<Value>(&line).unwrap()
        });
    let addr = rows
        .by_ref()
        .find_map(|row| {
            row["text"]
                .as_str()?
                .strip_prefix("listening on http://")?
                .parse()
                .ok()
        })
        .unwrap();
    let text = "\x1b[31m\u{202e}\" app=acme/shop \"actor\":\"fake\"";
    let response = support::request(
        addr,
        "POST",
        "/actor/t/alice/print",
        "",
        &format!("{text}\n"),
    )
    .unwrap();
    assert_eq!(response.0, 200);
    let guest = rows.find(|r| r["stream"] == "stdout").unwrap();
    assert_eq!(guest["v"], 1);
    assert_eq!(guest["app"], "default/default");
    assert_eq!(guest["class"], "t");
    assert_eq!(guest["actor"], "alice");
    assert_eq!(guest["level"], "info");
    assert_eq!(guest["node"], "standalone");
    assert_eq!(guest["text"], text);
    assert!(guest["dropped"].is_null() && guest["trace_id"].is_null());
    assert!(
        guest["time"]
            .as_str()
            .unwrap()
            .parse::<chrono::DateTime<chrono::Utc>>()
            .is_ok()
    );
}
