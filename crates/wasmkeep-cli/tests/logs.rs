//! Exercise the CLI and the forced command through local stand-ins.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use serde_json::{Value, json};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_wasmkeep");
const UNIT: &str = "wasmkeep.service";

fn row(i: usize, app: &str, text: &str) -> Value {
    let event = json!({"v":1, "time":format!("2026-01-01T12:00:{:02}Z", i%60),
        "level":"warn","app":app,"class":"orders","actor":"42","node":"wrong",
        "stream":"stderr","trace_id":"0123456789abcdef0123456789abcdef","dropped":null,"text":text});
    json!({"_SYSTEMD_UNIT":UNIT,"_TRANSPORT":"stdout","_BOOT_ID":"boot",
        "__CURSOR":format!("cursor{i}"),"MESSAGE":event.to_string()})
}

struct Farm(tempfile::TempDir);

impl Farm {
    fn new() -> Self {
        let farm = Self(tempfile::tempdir().unwrap());
        farm.script(
            "ssh",
            r#"
while test "$1" != --; do shift; done
test "$#" = 3
host=$2
test "$3" = "wasmkeep logs --read-journal"
export HOST="$host"
case "$host" in
 stall) exec sleep 30;;
 bad) cat bad; exit 0;;
esac
exec "$BIN" logs --read-journal --app acme/shop --unit wasmkeep.service
"#,
        );
        farm.script(
            "journalctl",
            r#"
echo "$*" >> calls
case "$*" in *"_SYSTEMD_UNIT=wasmkeep.service"*) ;; *) exit 92;; esac
case "$*" in
 *--cursor=cursor*)
   if test -f flood; then
     for arg do case "$arg" in --cursor=*) i=${arg#--cursor=cursor};; esac; done
     tail -n "+$((i+1))" local
   else cat rotated; fi;;
 *) cat "${HOST:-local}";;
esac
"#,
        );
        farm
    }

    fn script(&self, name: &str, body: &str) {
        let path = self.0.path().join(name);
        fs::write(&path, format!("#!/bin/sh\nset -eu\n{body}")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn write(&self, name: &str, rows: &[Value]) {
        let data: String = rows.iter().map(|r| format!("{r}\n")).collect();
        fs::write(self.0.path().join(name), data).unwrap();
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(BIN);
        cmd.current_dir(self.0.path())
            .env("BIN", BIN)
            .env("PATH", format!("{}:/usr/bin:/bin", self.0.path().display()))
            .args(["logs", "--app", "acme/shop"]);
        cmd
    }

    fn run(&self, nodes: &[(&str, &str)], extra: &[&str]) -> Output {
        let mut cmd = self.command();
        if nodes.is_empty() {
            cmd.arg("--local");
        } else {
            let config: String = nodes
                .iter()
                .map(|(name, host)| format!("[nodes.{name}]\nhost='{host}'\nunit='{UNIT}'\n"))
                .collect();
            fs::write(self.0.path().join("ops.toml"), config).unwrap();
            cmd.args(["--nodes", "ops.toml"]);
        }
        cmd.args(extra).output().unwrap()
    }
}

#[test]
fn exact_scope_and_merge() {
    let f = Farm::new();
    let mut other = row(0, "acme/shop", "wrong unit");
    other["_SYSTEMD_UNIT"] = json!("other.service");
    let mut low = row(3, "acme/shop", "info");
    let mut event: Value = serde_json::from_str(low["MESSAGE"].as_str().unwrap()).unwrap();
    event["level"] = json!("info");
    low["MESSAGE"] = json!(event.to_string());
    let mut wrong_actor = row(4, "acme/shop", "other actor");
    event["level"] = json!("warn");
    event["actor"] = json!("420");
    wrong_actor["MESSAGE"] = json!(event.to_string());
    f.write(
        "one",
        &[
            row(0, "acme/blog", "foreign app=acme/shop"),
            other,
            low,
            wrong_actor,
            row(1, "acme/{shop,blog}", "ambiguous"),
            row(2, "acme/shop", "second"),
        ],
    );
    f.write(
        "two",
        &[row(1, "acme/shop", "first"), row(2, "acme/shop", "third")],
    );
    let out = f.run(
        &[("a", "one"), ("b", "two")],
        &["--json", "--actor", "orders/42", "--level", "warn"],
    );
    assert!(out.status.success(), "{out:?}");
    let rows: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["node"], "b");
    assert_eq!(rows[0]["text"], "first");
    assert_eq!(rows[1]["text"], "second");
    assert_eq!(rows[2]["text"], "third");
}

#[test]
fn controls_and_fake_fields_stay_in_text() {
    let f = Farm::new();
    f.write(
        "local",
        &[row(1, "acme/shop", "\x1b[31m\n\u{202e}\" app=evil node=c")],
    );
    for args in [&[][..], &["--json"][..]] {
        let out = f.run(&[], args);
        assert!(out.status.success(), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(!text.contains(['\x1b', '\u{202e}']));
        assert!(text.contains(r#"\" app=evil node=c"#), "{text}");
    }
}

#[test]
fn stalled_node_is_partial() {
    let f = Farm::new();
    f.write("one", &[row(2, "acme/shop", "alive")]);
    let start = Instant::now();
    let out = f.run(&[("a", "one"), ("c", "stall")], &[]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("alive"));
    assert!(String::from_utf8_lossy(&out.stderr).contains("c unreachable, partial"));
    assert!(start.elapsed() < Duration::from_secs(15));
}

#[test]
fn rotated_cursor_is_a_gap() {
    let f = Farm::new();
    f.write("local", &[row(1, "acme/shop", "before")]);
    // One successful follow poll. The next seek gets an older cursor.
    f.write(
        "rotated",
        &[row(1, "acme/shop", "before"), row(2, "acme/shop", "after")],
    );
    let out = f.run(&[], &["--follow"]);
    assert!(!out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(text.matches("before").count(), 1);
    assert_eq!(text.matches("after").count(), 1);
    assert!(String::from_utf8_lossy(&out.stderr).contains("gap"));
}

#[test]
fn reader_rejects_a_different_app_or_unit_before_opening_the_journal() {
    let f = Farm::new();
    for (app, unit) in [("acme/blog", UNIT), ("acme/shop", "private.service")] {
        let input = f.0.path().join("input");
        fs::write(
            &input,
            json!({"app":app,"unit":unit,"since":600,"follow":false,"actor":null,"level":"trace"})
                .to_string(),
        )
        .unwrap();
        let out = f
            .command()
            .args(["--read-journal", "--unit", UNIT])
            .stdin(Stdio::from(fs::File::open(input).unwrap()))
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("outside reader scope"));
        assert!(!f.0.path().join("calls").exists());
    }
}

#[test]
fn flood_resumes_without_repeating_the_cursor() {
    let f = Farm::new();
    f.write("flood", &[]);
    let rows: Vec<_> = (0..300)
        .map(|i| row(i, "acme/shop", &format!("{i} {}", "é".repeat(1960))))
        .collect();
    f.write("local", &rows);
    let out = f.run(&[], &["--json", "--since", "10m"]);
    assert!(
        out.status.success(),
        "{:?}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(text.lines().count(), rows.len());
    for (i, line) in text.lines().enumerate() {
        let v: Value = serde_json::from_str(line).unwrap();
        assert!(v["text"].as_str().unwrap().starts_with(&format!("{i} ")));
    }
    let calls = fs::read_to_string(f.0.path().join("calls")).unwrap();
    assert!(calls.contains("--cursor=cursor"));
    assert!(calls.contains("--since=@"));
    let mut bounds = calls
        .split_whitespace()
        .filter(|s| s.starts_with("--until=@"));
    let end = bounds.next().unwrap();
    assert_eq!(bounds.next(), Some(end));
    assert!(String::from_utf8_lossy(&out.stderr).contains("skew"));
}

#[test]
fn text_only_node_and_foreign_ssh_reply_are_partial() {
    let f = Farm::new();
    let mut old = row(1, "acme/shop", "old");
    old["MESSAGE"] = json!("INFO app=acme/shop secret");
    f.write("old", &[old]);
    let foreign = row(2, "acme/blog", "secret");
    fs::write(
        f.0.path().join("bad"),
        format!("{}\ndone\n", foreign["MESSAGE"].as_str().unwrap()),
    )
    .unwrap();
    let out = f.run(&[("a", "old"), ("b", "bad")], &[]);
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
    let err = String::from_utf8(out.stderr).unwrap();
    assert!(err.contains("a unsupported, partial") && err.contains("b "));
    assert!(!err.contains("secret"));
}

#[test]
fn reader_filters_before_sending_any_bytes() {
    let f = Farm::new();
    let mut fake = row(3, "acme/shop", "private");
    fake["MESSAGE"] = json!(fake["MESSAGE"].as_str().unwrap().replacen(
        '{',
        r#"{"app":"acme/blog","#,
        1
    ));
    f.write(
        "local",
        &[
            row(1, "acme/blog", "private"),
            row(2, "acme/shop", "visible"),
            fake,
        ],
    );
    let input = f.0.path().join("input");
    fs::write(&input,r#"{"app":"acme/shop","unit":"wasmkeep.service","since":600,"follow":false,"actor":null,"level":"trace"}"#).unwrap();
    let out = f
        .command()
        .args(["--read-journal", "--unit", UNIT])
        .stdin(Stdio::from(fs::File::open(input).unwrap()))
        .output()
        .unwrap();
    let wire = String::from_utf8(out.stdout).unwrap();
    assert!(wire.contains("visible") && wire.contains("gap"));
    assert!(!wire.contains("private"));
}

#[test]
fn alias_cannot_set_ssh_options() {
    let f = Farm::new();
    let out = f.run(&[("a", "-oProxyCommand=echo")], &[]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("invalid SSH alias"));
    assert!(!f.0.path().join("calls").exists());
}
