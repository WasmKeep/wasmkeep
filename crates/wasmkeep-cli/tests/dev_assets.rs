//! Assets-only project through the real dev command, without guest builds.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::panic)] // test process helpers
mod support;
use std::time::{Duration, Instant};
#[test]
fn dev_assets_build_watch_live_disk_and_refused_names() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("project");
    std::fs::create_dir_all(dir.join("src")).unwrap();
    std::fs::write(dir.join("src/index.html"), "first").unwrap();
    std::fs::write(dir.join("wasmkeep.toml"), "[app]\ntenant='acme'\nname='site'\n[assets]\ndir='public'\nbuild='rm -rf public; mkdir public; cp src/index.html public/index.html'\nwatch=['src']\nnot-found='spa'\nfront-first=['api/']\n").unwrap();
    let dev = support::start_dev(temp, dir, 50, Duration::from_secs(20));
    let get = |path: &str| support::request(dev.addr, "GET", path, "", "").unwrap();
    assert_eq!(get("/"), (200, "first".into()));
    let until = |path: &str, expected: (u16, &str)| {
        let start = Instant::now();
        loop {
            let r = get(path);
            if (r.0, r.1.as_str()) == expected {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{r:?}: {}",
                dev.log()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    std::fs::write(dev.dir.join("src/index.html"), "rebuilt").unwrap();
    until("/", (200, "rebuilt"));
    std::fs::write(dev.dir.join("public/index.html"), "on disk").unwrap();
    until("/", (200, "on disk"));
    std::fs::write(dev.dir.join("public/new.txt"), "new").unwrap();
    until("/new.txt", (200, "new"));
    std::fs::write(dev.dir.join("public/.secret"), "secret").unwrap();
    std::os::unix::fs::symlink("/etc/passwd", dev.dir.join("public/link.txt")).unwrap();
    std::fs::write(dev.dir.join("public/index.html.gz"), "unchecked").unwrap();
    // The scan that saw the hidden file and the link logs both; the
    // refusals are checked against the index it left.
    let start = Instant::now();
    while !(dev.log().contains("link.txt") && dev.log().contains("skipped asset .secret")) {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "never logged: {}",
            dev.log()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    for path in ["/.secret", "/link.txt", "/index.html.gz", "/api/a"] {
        assert_eq!(get(path).0, 404);
    }
    assert_eq!(
        support::request(dev.addr, "GET", "/navigation", "Accept: text/html\r\n", "").unwrap(),
        (200, "on disk".into())
    );
    std::fs::remove_file(dev.dir.join("public/new.txt")).unwrap();
    until("/new.txt", (404, "not found\n"));
}

/// `wasmkeep dev` refuses a `[dev] connections` file others can open, and
/// `serve` a `--connection` one: by its name and the fix, with no part of a
/// URL. (The next test serves with a `0600` one under `dev`.)
#[test]
fn a_connection_file_others_can_open_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    for (command, mode, refused) in [
        ("dev", 0o644, true),
        ("serve", 0o644, true),
        ("serve", 0o600, false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let urls = temp.path().join("db.urls");
        let url = "postgres://zquser:zqpass@127.0.0.9/zqdb";
        let mut run = std::process::Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
        run.current_dir(temp.path()).arg(command);
        if command == "dev" {
            std::fs::write(&urls, format!("main={url}\n")).unwrap();
            std::fs::create_dir(temp.path().join("public")).unwrap();
            std::fs::write(
                temp.path().join("wasmkeep.toml"),
                "[app]\ntenant='acme'\nname='site'\n[assets]\ndir='public'\n[dev]\nconnections='db.urls'\n",
            )
            .unwrap();
            run.args(["--listen", "127.0.0.1:0"]);
        } else {
            std::fs::write(&urls, format!("{url}\n")).unwrap();
            run.arg("--connection")
                .arg(format!("main={}", urls.display()));
        }
        std::fs::set_permissions(&urls, std::fs::Permissions::from_mode(mode)).unwrap();
        let out = run.output().unwrap();
        let log = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{log}");
        assert_eq!(log.contains("chmod 600"), refused, "{command}: {log}");
        assert_eq!(log.contains("db.urls"), refused, "{command}: {log}");
        // The folder has a random name, which can have "zq" in it.
        let log = log.replace(&*temp.path().to_string_lossy(), "");
        // Past the connections, `serve` stops at having nothing to serve.
        assert_eq!(log.contains("--actor"), !refused, "{command}: {log}");
        assert!(
            !log.contains("zq") && !log.contains("127.0.0.9") && !log.contains("postgres://"),
            "{log}"
        );
    }
}

/// An indexed asset replaced by a hard link to the `[dev] connections` file
/// of URLs between two scans is never served: the read is judged on the
/// file it opens, not on the last scan. The poll is long enough that no
/// scan runs between the replacement and the requests.
#[test]
fn an_asset_replaced_by_a_link_to_the_url_file_is_not_served_before_the_next_scan() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("project");
    std::fs::create_dir_all(dir.join("public")).unwrap();
    std::fs::write(dir.join("public/index.html"), "first").unwrap();
    std::fs::write(dir.join("public/other.txt"), "other").unwrap();
    std::fs::write(
        dir.join("db.urls"),
        "main=postgres://u:hunter2@127.0.0.1/d\n",
    )
    .unwrap();
    std::fs::set_permissions(
        dir.join("db.urls"),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .unwrap();
    std::fs::write(
        dir.join("wasmkeep.toml"),
        "[app]\ntenant='acme'\nname='site'\n[assets]\ndir='public'\n[dev]\nconnections='db.urls'\n",
    )
    .unwrap();
    let dev = support::start_dev(temp, dir, 600_000, Duration::from_secs(20));
    let get = |path: &str| support::request(dev.addr, "GET", path, "", "").unwrap();
    assert_eq!(get("/other.txt"), (200, "other".into()));
    // Swapped in atomically, as an editor saves: the scan never sees it.
    std::fs::hard_link(dev.dir.join("db.urls"), dev.dir.join("public/swap")).unwrap();
    std::fs::rename(
        dev.dir.join("public/swap"),
        dev.dir.join("public/other.txt"),
    )
    .unwrap();
    for _ in 0..5 {
        let (status, body) = get("/other.txt");
        assert_ne!(status, 200, "{body}");
        assert!(!body.contains("hunter2"), "{body}");
    }
    // The other assets still serve.
    assert_eq!(get("/").0, 200);
}

/// `wasmkeep dev` leaves the `[dev] env` file out of the assets (with a
/// warning) and refuses it on read: an asset replaced by a hard link to it
/// between scans is not served.
#[test]
fn dev_never_serves_the_dev_env_file() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("project");
    std::fs::create_dir_all(dir.join("public")).unwrap();
    std::fs::write(dir.join("public/index.html"), "first").unwrap();
    std::fs::write(dir.join("public/other.txt"), "other").unwrap();
    std::fs::write(dir.join("public/local.env"), "SECRET=hunter2\n").unwrap();
    // Local values must not be readable by other users.
    std::fs::set_permissions(
        dir.join("public/local.env"),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .unwrap();
    std::fs::write(
        dir.join("wasmkeep.toml"),
        "[app]\ntenant='acme'\nname='site'\n[assets]\ndir='public'\n[dev]\nenv='public/local.env'\n",
    )
    .unwrap();
    let dev = support::start_dev(temp, dir, 600_000, Duration::from_secs(20));
    let get = |path: &str| support::request(dev.addr, "GET", path, "", "").unwrap();
    let (status, body) = get("/local.env");
    assert_eq!(status, 404, "{body}");
    assert!(dev.log().contains("local.env"), "{}", dev.log());
    assert_eq!(get("/other.txt"), (200, "other".into()));
    std::fs::hard_link(
        dev.dir.join("public/local.env"),
        dev.dir.join("public/swap"),
    )
    .unwrap();
    std::fs::rename(
        dev.dir.join("public/swap"),
        dev.dir.join("public/other.txt"),
    )
    .unwrap();
    let (status, body) = get("/other.txt");
    assert_ne!(status, 200, "{body}");
    assert!(!body.contains("hunter2"), "{body}");
    assert_eq!(get("/").0, 200);
}
