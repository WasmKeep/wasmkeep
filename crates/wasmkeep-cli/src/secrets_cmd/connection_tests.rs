#![allow(clippy::unwrap_used)] // test code

use super::{refuse_connection, refuse_hosts};
use wasmkeep_server::secrets::{CONNECTION_SCOPE, SecretSet};

const GOOD: &str = "postgres://zq7user:Zq7Secret@zq7host.example:5432/zq7db?sslmode=verify-full";
const BAD: &str = "postgres://zq7user:Zq7Secret@zq7host.example/zq7db?zq7opt=1";
const PARTS: &[&str] = &["zq7user", "Zq7Secret", "zq7host", "zq7db", "zq7opt"];

fn clean(shown: &str) {
    for part in PARTS {
        assert!(!shown.contains(part), "{shown}");
    }
}

fn readers(
    words: &str,
    version: &str,
    floor: Option<(u32, u32)>,
) -> wasmkeep_server::apps::Readers {
    let body = format!(
        "wasmkeep-node 3\nlive t\n1\nn\nhttp://n\n{version}\nacme/shop\n\n\nserving\nsecrets\n{words}\n"
    );
    let node = wasmkeep_cluster::membership::NodeInfo::decode(body.as_bytes()).unwrap();
    let floor =
        floor.map(|(major, minor)| wasmkeep_cluster::app_format::floor::Minor { major, minor });
    wasmkeep_server::apps::Readers::of("acme/shop".into(), Ok(floor), vec![node])
}

#[test]
fn a_connection_url_is_in_no_message() {
    let mut set = SecretSet::default();
    set.set(CONNECTION_SCOPE, "main", GOOD).unwrap();
    clean(&format!("{set:?}"));
    // The gate: refused beside a node without the word, by a build
    // without the connector, and below the floor; never the URL.
    for readers in [
        readers("take front", "0.12.0", Some((0, 12))),
        readers("take front connect", "0.13.0", Some((0, 12))),
    ] {
        let e = refuse_connection(false, &set, &readers, "acme", "shop").unwrap_err();
        let e = format!("{e:#} {e:?}");
        assert!(e.contains("no --force"), "{e}");
        clean(&e);
    }
    // A set that had one is not refused; one without one neither.
    let readers = readers("take front", "0.12.0", Some((0, 12)));
    refuse_connection(true, &set, &readers, "acme", "shop").unwrap();
    refuse_connection(false, &SecretSet::default(), &readers, "acme", "shop").unwrap();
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

/// A URL with several hosts is written only behind the floor at 0.15
/// with every live node at 0.15; the refusal names what blocks and no
/// part of the URL. A write without one is never asked.
#[test]
fn a_url_with_several_hosts_is_gated_and_never_quoted() {
    let several = "postgres://zq7user:Zq7Secret@zq7host.example:5432,zq7host2.example/zq7db";
    let mut set = SecretSet::default();
    set.set(CONNECTION_SCOPE, "main", several).unwrap();
    set.check_connections().unwrap();
    assert!(set.has_several_hosts());
    let words = "take front connect";
    for (readers, says) in [
        (readers(words, "0.15.0", Some((0, 14))), "finalize"),
        (readers(words, "0.14.1", Some((0, 14))), "n (0.14.1)"),
        (readers("take front", "0.15.0", Some((0, 15))), "connect"),
    ] {
        let e = refuse_hosts(set.has_several_hosts(), &readers, "acme", "shop").unwrap_err();
        let e = format!("{e:#} {e:?}");
        assert!(e.contains(says) && e.contains("no --force"), "{e}");
        clean(&e);
    }
    let open = readers(words, "0.15.0", Some((0, 15)));
    refuse_hosts(set.has_several_hosts(), &open, "acme", "shop").unwrap();
    let mut one = SecretSet::default();
    one.set(CONNECTION_SCOPE, "main", GOOD).unwrap();
    assert!(!one.has_several_hosts());
    let old = readers(words, "0.14.1", Some((0, 14)));
    refuse_hosts(one.has_several_hosts(), &old, "acme", "shop").unwrap();
}

/// A build without the connector refuses connections on a node and in
/// `wasmkeep dev`, naming the release that carries them.
#[test]
fn a_build_without_the_connector_refuses_them_at_start() {
    use wasmkeep_cluster::upgrade::{CONNECTIONS_BUILT, CONNECTIONS_RELEASE};
    let refused = crate::serve::refuse_unbuilt_connections("--connection");
    assert_eq!(refused.is_ok(), CONNECTIONS_BUILT);
    if let Err(e) = refused {
        let e = e.to_string();
        assert!(
            e.contains(&format!("arrive with WasmKeep {CONNECTIONS_RELEASE}")),
            "{e}"
        );
    }
}
