#![allow(clippy::unwrap_used)] // test code

use clap::Parser as _;

use super::*;

#[derive(Debug, clap::Parser)]
struct Line {
    #[arg(long)]
    app: Option<String>,
    #[arg(long)]
    no_secrets: bool,
    #[command(flatten)]
    edge: EdgeArgs,
}

fn read(line: &str) -> Result<EdgeArgs, String> {
    let words = std::iter::once("serve").chain(line.split_whitespace());
    let edge = Line::try_parse_from(words).map_err(|e| e.to_string())?.edge;
    edge.check().map(|()| edge)
}

const PORTS: &str = "--https-listen 127.0.0.1:0 --http-listen 127.0.0.1:0";

#[test]
fn the_flags_say_what_is_missing() {
    let edge = read(&format!(
        "{PORTS} --app a/b --auto-certificates Shop.Example.com."
    ));
    assert_eq!(edge.unwrap().auto_certificates, ["shop.example.com"]);
    let auto = "--auto-certificates shop.example.com";
    for (line, says) in [
        (
            "--https-listen 127.0.0.1:0".to_owned(),
            "--auto-certificates NAME",
        ),
        (
            format!("--https-listen 127.0.0.1:0 --app a/b {auto}"),
            "--http-listen (e.g. 0.0.0.0:80)",
        ),
        (format!("--app a/b {auto}"), "--https-listen"),
        (format!("{PORTS} {auto}"), "--app"),
        (
            format!("{PORTS} --app a/b --no-secrets {auto}"),
            "--no-secrets",
        ),
        (
            format!("{PORTS} --app a/b --auto-certificates localhost"),
            "bring one of your own",
        ),
        (
            format!("{PORTS} --app a/b --acme-terms-agreed"),
            "--auto-certificates",
        ),
    ] {
        let e = read(&line).unwrap_err();
        assert!(e.contains(says), "{line}: {e}");
    }
}

fn ordering(hosts: &[&str], key: Option<&SecretsKey>) -> Ordering {
    let bucket: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let keys = key.cloned().into_iter().collect();
    Ordering {
        store: CertificateStore::new(bucket, "", "acme", "shop", keys),
        hosts: hosts.iter().map(|h| (*h).to_owned()).collect(),
        key: key.cloned(),
        app: "acme/shop".into(),
    }
}

/// An authority that serves its directory, and no more: where, and how often it was asked.
async fn directory() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = format!("http://{}/directory", listener.local_addr().unwrap());
    let asked = Arc::<std::sync::atomic::AtomicUsize>::default();
    let count = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _ = tcp.read(&mut [0; 4096]).await;
            let body = r#"{"meta":{"termsOfService":"https://ca.example.com/terms"}}"#;
            let len = body.len();
            let said = format!("HTTP/1.1 200 OK\r\nContent-Length: {len}\r\n\r\n{body}");
            let _ = tcp.write_all(said.as_bytes()).await;
        }
    });
    (at, asked)
}

/// Before a port is bound: a name that no public certificate is for, an app without a
/// secrets key, and terms that are not agreed to, with where they are. The authority is
/// asked for nothing else, and not even that once they are agreed to.
#[tokio::test]
async fn a_start_is_refused_with_what_to_do() {
    let (at, asked) = directory().await;
    let key = SecretsKey::generate().unwrap();
    let mut edge = read(&format!(
        "{PORTS} --app a/b --auto-certificates a.example.com"
    ))
    .unwrap();
    edge.authority = Some(at);
    let bind = |edge: &EdgeArgs, app| {
        let edge = edge.clone();
        async move {
            bind(&edge, vec![], vec![app])
                .await
                .map_err(|e| format!("{e:#}"))
        }
    };
    let hosts = ["a.example.com", "b.example.com"];
    for (app, says) in [
        (ordering(&hosts, None), "wasmkeep secrets new-key"),
        (
            ordering(&["a.example.com", "intranet"], Some(&key)),
            "for intranet",
        ),
    ] {
        let e = bind(&edge, app).await.err().unwrap();
        assert!(e.contains(says) && e.contains("acme/shop"), "{e}");
    }
    let asked = || asked.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(asked(), 0);
    let e = bind(&edge, ordering(&hosts, Some(&key)))
        .await
        .err()
        .unwrap();
    for says in ["https://ca.example.com/terms", "--acme-terms-agreed"] {
        assert!(e.contains(says), "{e}");
    }
    assert_eq!(asked(), 1);
    edge.auto = true;
    let e = bind(&edge, ordering(&hosts, Some(&key)))
        .await
        .err()
        .unwrap();
    assert!(e.contains("under [certificates]"), "{e}");
    edge.acme_terms_agreed = true;
    let bound = bind(&edge, ordering(&hosts, Some(&key))).await.unwrap();
    assert_eq!(asked(), 2);
    assert!(bound.edge.https.is_some() && bound.edge.http.is_some());
    assert_eq!(bound.apps[0].as_ref().unwrap().hosts, hosts);
    assert!(bound.keep(0, "n1", false, || true).is_some());
    assert!(bound.keep(1, "n1", false, || true).is_none());
}

/// A certificate from a file is used for its names, and nothing is ordered for them, nor
/// asked for: not a secrets key, nor whether the terms are agreed to.
#[tokio::test]
async fn a_certificate_from_a_file_wins() {
    let dir = tempfile::tempdir().unwrap();
    let (cert, key) = certificates::made(&["a.example.com", "intranet"], (-1, 90));
    let paths = [("a.pem", cert), ("a.key", key)].map(|(name, text)| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path
    });
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(&paths[1], std::fs::Permissions::from_mode(0o600)).unwrap();
    let [cert, key] = paths;
    let edge = EdgeArgs {
        auto: true,
        tls_cert: vec![cert],
        tls_key: vec![key],
        ..read(&format!(
            "{PORTS} --app a/b --auto-certificates a.example.com"
        ))
        .unwrap()
    };
    let brought = ordering(&["a.example.com", "intranet"], None);
    let bound = bind(&edge, vec![], vec![brought]).await.unwrap();
    assert!(bound.edge.https.is_some());
    assert!(bound.keep(0, "n1", false, || true).is_none());
    // Of two names one is not on it.
    let key = SecretsKey::generate().unwrap();
    let other = ordering(&["a.example.com", "b.example.com"], Some(&key));
    let edge = EdgeArgs {
        acme_terms_agreed: true,
        ..edge
    };
    let bound = bind(&edge, vec![], vec![other]).await.unwrap();
    assert_eq!(bound.apps[0].as_ref().unwrap().hosts, ["b.example.com"]);
}

#[path = "../../../wasmkeep-server/tests/support/certificates.rs"]
mod certificates;
