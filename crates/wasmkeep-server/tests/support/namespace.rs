//! Runs a test again in a network namespace of its own, where it may add
//! addresses and routes without touching the machine's.

#![allow(clippy::unwrap_used)] // test code

use std::process::Command;

/// Set in the copy of the test that runs in the namespace.
const INSIDE: &str = "WASMKEEP_TEST_IN_NAMESPACE";

/// Whether this is the copy in the namespace, whose loopback is up. If not,
/// runs that copy of the test named `test` (its full path in this binary)
/// and checks it passed: the caller returns.
///
/// Where a namespace cannot be made without privileges the test is skipped
/// with a note, but in CI (`CI` set) that is a failure: the workflows allow
/// it, and these are the only tests that ask the kernel about addresses of
/// the machine's own.
pub(crate) fn inside(test: &str) -> bool {
    if std::env::var_os(INSIDE).is_some() {
        ip("link set lo up");
        return true;
    }
    let unshare = || {
        let mut command = Command::new("unshare");
        command.args(["--map-root-user", "--net"]);
        command
    };
    let probe = unshare().args(["ip", "link", "set", "lo", "up"]).output();
    if !probe.as_ref().is_ok_and(|out| out.status.success()) {
        assert!(
            std::env::var_os("CI").is_none(),
            "no network namespace without privileges: {probe:?}"
        );
        eprintln!("skipped: no network namespace without privileges here: {probe:?}");
        return false;
    }
    let out = unshare()
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "--nocapture", test])
        .env(INSIDE, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    eprintln!("{stdout}{}", String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success(), "{test} failed in its namespace");
    // A name that matches no test runs none, and passes.
    assert!(
        stdout.contains("test result: ok. 1 passed"),
        "{test} is not a test of this binary: rename it here too"
    );
    false
}

/// `ip ARGS`, which must succeed.
pub(crate) fn ip(args: &str) {
    let status = Command::new("ip").args(args.split_whitespace()).status();
    assert!(status.unwrap().success(), "ip {args}");
}
