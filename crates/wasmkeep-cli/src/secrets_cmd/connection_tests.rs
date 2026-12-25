#![allow(clippy::unwrap_used)] // test code

use wasmkeep_server::secrets::{CONNECTION_SCOPE, SecretSet};

const GOOD: &str = "postgres://zq7user:Zq7Secret@zq7host.example:5432/zq7db?sslmode=verify-full";
const BAD: &str = "postgres://zq7user:Zq7Secret@zq7host.example/zq7db?zq7opt=1";
const PARTS: &[&str] = &["zq7user", "Zq7Secret", "zq7host", "zq7db", "zq7opt"];

fn clean(shown: &str) {
    for part in PARTS {
        assert!(!shown.contains(part), "{shown}");
    }
}

#[test]
fn a_connection_url_is_in_no_message() {
    let mut set = SecretSet::default();
    set.set(CONNECTION_SCOPE, "main", GOOD).unwrap();
    clean(&format!("{set:?}"));
    // The grammar's refusal.
    let mut bad = SecretSet::default();
    bad.set(CONNECTION_SCOPE, "main", BAD).unwrap();
    let e = bad.check_connections().unwrap_err();
    clean(&format!("{e} {e:?}"));
    // A node's `--connection` file and `[dev] connections`.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("main.url");
    let urls = dir.path().join(".connections.local");
    // Private, as they must be; a write later keeps the mode.
    for file in [&file, &urls] {
        std::fs::write(file, "").unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(file, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .unwrap();
    }
    std::fs::write(&file, format!("{BAD}\n")).unwrap();
    let e = crate::serve::load_connections(&[("main".into(), file.clone())]).unwrap_err();
    let e = format!("{e:#} {e:?}");
    assert!(
        e.contains("connection main") && e.contains("unknown parameter"),
        "{e}"
    );
    clean(&e);
    std::fs::write(&file, format!("{GOOD}\n")).unwrap();
    let read = crate::serve::load_connections(&[("main".into(), file.clone())]).unwrap();
    assert_eq!(read["main"], GOOD);
    for (text, says) in [
        (format!("# urls\nmain={GOOD}\n\nother={BAD}\n"), ":4:"),
        (format!("main={GOOD}\nmain={GOOD}\n"), "twice"),
        (format!("Main={GOOD}\n"), "binding name"),
        (format!("{GOOD}\n"), "binding name"),
        ("zq7user\n".to_owned(), "NAME=URL"),
    ] {
        std::fs::write(&urls, text).unwrap();
        let e = crate::serve::read_connections_file(&urls).unwrap_err();
        let e = format!("{e:#} {e:?}");
        assert!(e.contains(says), "{e}");
        clean(&e);
    }
    std::fs::write(&urls, format!("main={GOOD}\r\n")).unwrap();
    assert_eq!(
        crate::serve::read_connections_file(&urls).unwrap()["main"],
        GOOD
    );
}
