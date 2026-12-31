//! `serve --node-file` (ADR 0038, section 4): a file this version cannot
//! serve is refused at start, before any listener binds, any bucket is
//! read or anything is written to the data directory.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::process::Command;

/// Runs `wasmkeep serve --node-file` with `text` as the file, which must
/// fail; returns its stderr, and checks the data directory was not made.
fn refused(text: &str) -> String {
    refused_with(text, &[])
}

fn refused_with(text: &str, args: &[&str]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wasmkeep-node.toml");
    // Held: a serve that got as far as binding would fail on it, with
    // another message.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    std::fs::write(
        &path,
        text.replace("PORT", &port.to_string())
            .replace("DATA", "data"),
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .arg("serve")
        .args(["--cache-dir", dir.path().join("cache").to_str().unwrap()])
        // The bucket is never reached: a name nothing resolves.
        .args(["--bucket", "s3://unreachable.invalid/p"])
        .args(["--node-file", path.to_str().unwrap()])
        .args(args)
        .output()
        .unwrap();
    assert!(!out.status.success(), "serve started with {text}");
    assert!(
        !dir.path().join("data").exists(),
        "the data directory was made"
    );
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(!err.contains("binding"), "{err}");
    assert!(err.contains(path.to_str().unwrap()), "{err}");
    err
}

const TWO: &str = r#"
[process]
data-dir = "DATA"

[listen]
public = "127.0.0.1:PORT"

[[app]]
name = "acme/shop"
no-secrets = true

[[app]]
name = "acme/blog"
no-secrets = true
"#;

#[test]
fn a_second_app_without_a_cluster_listener_is_refused_before_anything_starts() {
    let err = refused(TWO);
    assert!(err.contains("wasmkeep-node.toml:12:1"), "{err}");
    assert!(
        err.contains("second [[app]] (acme/blog) needs a cluster listener"),
        "{err}"
    );
}

#[test]
fn an_unknown_field_is_refused_before_anything_starts() {
    let err = refused(&TWO.replace(
        "no-secrets = true\n\n[[app]]",
        "no-secret = true\n\n[[app]]",
    ));
    assert!(err.contains("wasmkeep-node.toml:10:1"), "{err}");
    assert!(err.contains("unknown key \"no-secret\""), "{err}");
}

#[test]
fn a_field_this_version_cannot_honour_is_refused_before_anything_starts() {
    let one = TWO.split("\n[[app]]\nname = \"acme/blog\"").next().unwrap();
    let err = refused(&format!("{one}min-resident = 10\n"));
    assert!(err.contains("min-resident is not available"), "{err}");
}

/// No usage report is sent for several apps: who asks for one is told.
#[test]
fn a_usage_ping_that_is_not_sent_is_said_to_be() {
    let said = "--usage-ping has no effect";
    // By hostname, so as one of several; without a node id it does not start.
    let one = TWO.split("\n[[app]]\nname = \"acme/blog\"").next().unwrap();
    let one = format!("{one}hostnames = [\"shop.example.com\"]\n");
    let err = refused_with(&one, &["--usage-ping"]);
    assert!(err.contains(said), "{err}");
    let err = refused(&one);
    assert!(!err.contains(said), "{err}");
}

#[test]
fn serve_help_describes_several_apps() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(["serve", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    assert!(help.contains("one or more"), "{help}");
    assert!(!help.contains("for now"), "{help}");
}
