#![allow(clippy::unwrap_used, clippy::expect_used)] // test code

use super::*;
use crate::cluster_tls::pinning::{Identity, PinSet, client_config, server_config};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Running {
    public: std::net::SocketAddr,
    cluster: std::net::SocketAddr,
    pins: Arc<PinSet>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    done: tokio::task::JoinHandle<Result<(), Error>>,
}

/// A server with both ports: the cluster port trusts `trusted` (and
/// itself), with handshakes cut after `handshake`.
async fn start(server: &Identity, trusted: &[&Identity], handshake: Duration) -> Running {
    start_app(server, trusted, handshake, App::default()).await
}

async fn start_app(
    server: &Identity,
    trusted: &[&Identity],
    handshake: Duration,
    app: App,
) -> Running {
    let pins = Arc::new(PinSet::default());
    let listed: Vec<(String, Vec<[u8; 32]>)> = trusted
        .iter()
        .chain(std::iter::once(&server))
        .enumerate()
        .map(|(i, id)| (format!("n{i}"), vec![id.pin()]))
        .collect();
    pins.replace(listed.iter().map(|(n, p)| {
        (
            n.as_str(),
            p.as_slice(),
            crate::cluster::now().plus(3_600_000),
        )
    }));
    let public = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cluster = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (public_addr, cluster_addr) = (public.local_addr().unwrap(), cluster.local_addr().unwrap());
    let port = ClusterPort {
        listener: cluster,
        tls: server_config(server, Arc::clone(&pins)).unwrap(),
        pins: Arc::clone(&pins),
        handshake_timeout: handshake,
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let done = tokio::spawn(serve_with_cluster(
        std::future::ready(Ok(public)),
        Some(port),
        Edge::default(),
        app,
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));
    Running {
        public: public_addr,
        cluster: cluster_addr,
        pins,
        stop: Some(stop),
        done,
    }
}

/// GET `path` over TLS as `client`; the status, or the handshake error.
async fn get_tls(
    addr: std::net::SocketAddr,
    client: &Identity,
    server_pin: [u8; 32],
    path: &str,
) -> Result<u16, String> {
    let config = client_config(client, vec![server_pin]).unwrap();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("node.test").unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(config)
        .connect(name, tcp)
        .await
        .map_err(|e| e.to_string())?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: n\r\nConnection: close\r\n\r\n");
    tls.write_all(req.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    tls.read_to_end(&mut raw).await.map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&raw);
    text.split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("no status in {text:?}"))
}

async fn get_plain(addr: std::net::SocketAddr, path: &str) -> u16 {
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: n\r\nConnection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tcp.read_to_end(&mut raw).await.unwrap();
    String::from_utf8_lossy(&raw)
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn a_pinned_peer_is_served_over_tls_and_the_public_port_stays_plain() {
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("a", "a.test").unwrap(),
    );
    let run = start(&server, &[&peer], Duration::from_secs(5)).await;
    assert_eq!(
        get_tls(run.cluster, &peer, server.pin(), HEALTH_PATH).await,
        Ok(200)
    );
    assert_eq!(
        get_tls(run.cluster, &peer, server.pin(), READY_PATH).await,
        Ok(200)
    );
    assert_eq!(get_plain(run.public, HEALTH_PATH).await, 200);
    // Plain HTTP is not spoken on the cluster port.
    let mut tcp = tokio::net::TcpStream::connect(run.cluster).await.unwrap();
    tcp.write_all(b"GET /_wasmkeep/health HTTP/1.1\r\nHost: n\r\n\r\n")
        .await
        .unwrap();
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut raw)).await;
    assert!(!String::from_utf8_lossy(&raw).contains("200"), "{raw:?}");
}

#[tokio::test]
async fn an_unknown_certificate_is_refused() {
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("a", "a.test").unwrap(),
    );
    let stranger = Identity::generate("a", "a.test").unwrap();
    let run = start(&server, &[&peer], Duration::from_secs(5)).await;
    assert!(
        get_tls(run.cluster, &stranger, server.pin(), HEALTH_PATH)
            .await
            .is_err()
    );
    // And the client refuses a server whose pin it was not given.
    let other = Identity::generate("b", "b.test").unwrap();
    assert!(
        get_tls(run.cluster, &peer, other.pin(), HEALTH_PATH)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_kept_alive_connection_is_refused_once_its_pin_is_gone() {
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("a", "a.test").unwrap(),
    );
    let run = start(&server, &[&peer], Duration::from_secs(5)).await;
    let config = client_config(&peer, vec![server.pin()]).unwrap();
    let tcp = tokio::net::TcpStream::connect(run.cluster).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("node.test").unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(config)
        .connect(name, tcp)
        .await
        .unwrap();
    let get = format!("GET {HEALTH_PATH} HTTP/1.1\r\nHost: n\r\n\r\n");
    tls.write_all(get.as_bytes()).await.unwrap();
    let mut buf = vec![0u8; 4096];
    let n = tls.read(&mut buf).await.unwrap();
    assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));
    // The peer's heartbeat expires: the same connection's next request
    // is refused, and the connection closed.
    run.pins.replace(std::iter::empty());
    tls.write_all(get.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), tls.read_to_end(&mut raw)).await;
    let text = String::from_utf8_lossy(&raw);
    assert!(text.starts_with("HTTP/1.1 503"), "{text}");
    assert!(text.contains("not a live node"), "{text}");
}

/// GET `path` over TLS as `client`, the hop naming node `sender`: the
/// status line and body.
async fn get_tls_sent_by(
    addr: std::net::SocketAddr,
    client: &Identity,
    server_pin: [u8; 32],
    path: &str,
    sender: &str,
) -> String {
    let config = client_config(client, vec![server_pin]).unwrap();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("node.test").unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(config)
        .connect(name, tcp)
        .await
        .unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: n\r\n{}: {sender} 00\r\nConnection: close\r\n\r\n",
        crate::cluster::SENDER
    );
    tls.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tls.read_to_end(&mut raw).await.unwrap();
    String::from_utf8_lossy(&raw).into_owned()
}

/// A process's certificate is live under one node id; its second node
/// id's first hop arrives before this node listed that one's heartbeat
/// (a node starting, or restarting with a new certificate, during a
/// rolling upgrade). The hop waits for an early listing rather than
/// being refused; a sender no listing names is still refused.
#[tokio::test]
async fn a_hop_from_a_sender_not_yet_listed_waits_for_the_next_listing() {
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("p", "p.test").unwrap(),
    );
    // `n0` publishes `peer`'s pin; `blog-m` (the same process) has not
    // been listed yet.
    let run = start(&server, &[&peer], Duration::from_secs(5)).await;
    let pins = Arc::clone(&run.pins);
    let (peer_pin, server_pin) = (peer.pin(), server.pin());
    let listing = tokio::spawn(async move {
        // The early listing the unknown sender asked for.
        tokio::time::timeout(Duration::from_secs(5), pins.unknown_seen())
            .await
            .expect("an early listing is asked for");
        pins.replace([
            ("n0", &[peer_pin][..], crate::cluster::now().plus(3_600_000)),
            (
                "n1",
                &[server_pin][..],
                crate::cluster::now().plus(3_600_000),
            ),
            (
                "blog-m",
                &[peer_pin][..],
                crate::cluster::now().plus(3_600_000),
            ),
        ]);
    });
    let text = get_tls_sent_by(run.cluster, &peer, server.pin(), "/actor/c/x", "blog-m").await;
    assert!(
        !text.contains("does not publish this connection's certificate"),
        "{text}"
    );
    listing.await.unwrap();
    // A sender that no listing names (forged, or lapsed): refused,
    // after at most the wait.
    let started = std::time::Instant::now();
    let text = get_tls_sent_by(run.cluster, &peer, server.pin(), "/actor/c/x", "forged").await;
    assert!(text.starts_with("HTTP/1.1 403"), "{text}");
    assert!(
        text.contains("does not publish this connection's certificate"),
        "{text}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
}

/// The early listing is not made (this period listed already): the
/// hop waits for the next scheduled one, a period later.
#[tokio::test]
async fn an_unlisted_senders_hop_waits_out_a_period_when_no_early_listing_is_made() {
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("p", "p.test").unwrap(),
    );
    let run = start(&server, &[&peer], Duration::from_secs(5)).await;
    let period = Duration::from_secs(3);
    run.pins.listed_every(period);
    assert!(run.pins.sender_wait() > period + Duration::from_millis(500));
    let pins = Arc::clone(&run.pins);
    let (peer_pin, server_pin) = (peer.pin(), server.pin());
    let listing = tokio::spawn(async move {
        pins.unknown_seen().await;
        // Asked, but not until the next period.
        tokio::time::sleep(period + Duration::from_millis(200)).await;
        pins.replace([
            ("n0", &[peer_pin][..], crate::cluster::now().plus(3_600_000)),
            (
                "n1",
                &[server_pin][..],
                crate::cluster::now().plus(3_600_000),
            ),
            (
                "blog-m",
                &[peer_pin][..],
                crate::cluster::now().plus(3_600_000),
            ),
        ]);
    });
    let text = get_tls_sent_by(run.cluster, &peer, server.pin(), "/actor/c/x", "blog-m").await;
    assert!(
        !text.contains("does not publish this connection's certificate"),
        "{text}"
    );
    listing.await.unwrap();
}

#[tokio::test]
async fn a_silent_connection_is_cut_after_the_handshake_timeout() {
    let server = Identity::generate("b", "b.test").unwrap();
    let run = start(&server, &[], Duration::from_millis(300)).await;
    let mut tcp = tokio::net::TcpStream::connect(run.cluster).await.unwrap();
    let mut buf = [0u8; 16];
    // Never sends a ClientHello: closed (EOF or reset) soon after 300 ms.
    let closed = tokio::time::timeout(Duration::from_secs(5), tcp.read(&mut buf)).await;
    assert!(matches!(closed, Ok(Ok(0) | Err(_))), "{closed:?}");
}

#[tokio::test]
async fn shutdown_closes_a_stalled_cluster_connection_after_the_grace_period() {
    // A pinned peer starts a request and never finishes its headers.
    // Shutdown waits the grace period for it, then must close it: the
    // connection may not outlive `serve` (holding its socket and the
    // app) once serving has returned.
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("a", "a.test").unwrap(),
    );
    let mut run = start(&server, &[&peer], Duration::from_secs(5)).await;
    let config = client_config(&peer, vec![server.pin()]).unwrap();
    let tcp = tokio::net::TcpStream::connect(run.cluster).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("node.test").unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(config)
        .connect(name, tcp)
        .await
        .unwrap();
    tls.write_all(b"GET /_wasmkeep/health HTTP/1.1\r\nHost: n\r\nX-Slow: ")
        .await
        .unwrap();
    tls.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let started = std::time::Instant::now();
    run.stop.take().unwrap().send(()).unwrap();
    tokio::time::timeout(SHUTDOWN_GRACE + Duration::from_secs(5), run.done)
        .await
        .expect("serve returned after the grace period")
        .unwrap()
        .unwrap();
    assert!(started.elapsed() >= SHUTDOWN_GRACE - Duration::from_millis(500));
    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(2), tls.read(&mut buf)).await;
    assert!(
        matches!(read, Ok(Ok(0) | Err(_))),
        "the stalled cluster connection is still open after serve returned: {read:?}"
    );
}

#[tokio::test]
async fn one_shutdown_stops_both_ports() {
    let (server, peer) = (
        Identity::generate("b", "b.test").unwrap(),
        Identity::generate("a", "a.test").unwrap(),
    );
    let mut run = start(&server, &[&peer], Duration::from_secs(5)).await;
    assert_eq!(
        get_tls(run.cluster, &peer, server.pin(), HEALTH_PATH).await,
        Ok(200)
    );
    run.stop.take().unwrap().send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), run.done)
        .await
        .expect("serve returned")
        .unwrap()
        .unwrap();
    assert!(tokio::net::TcpStream::connect(run.cluster).await.is_err());
    assert!(tokio::net::TcpStream::connect(run.public).await.is_err());
}

#[tokio::test]
async fn assets_are_public_only_and_admission_precedes_lookup() {
    use crate::assets::{Content, Deployed, File, Index, digest};
    use object_store::ObjectStoreExt;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let hash = digest(b"asset");
    store
        .put(
            &format!("apps/default/default/_assets/content/{hash}").into(),
            b"asset".to_vec().into(),
        )
        .await
        .unwrap();
    let mut index = Index::default();
    index.files.insert(
        "index.html".into(),
        File {
            content_type: "text/html".into(),
            identity: Content {
                digest: hash,
                size: 5,
            },
            br: None,
            gzip: None,
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::ActorConfig::new(dir.path());
    config.assets = Some(Deployed {
        index: Arc::new(index),
        previous: None,
        app: crate::apps::AppRef::new(store, "", "default", "default"),
    });
    config.limits.insert(
        "assets".into(),
        crate::apps::limits::Policy::parse("/*", "ip", None, "1/h", 1).unwrap(),
    );
    let service = ActorService::new(crate::test_runtime(), config, vec![]).unwrap();
    let server = Identity::generate("b", "b.test").unwrap();
    let peer = Identity::generate("a", "a.test").unwrap();
    let mut run = start_app(
        &server,
        &[&peer],
        Duration::from_secs(5),
        App::from(service),
    )
    .await;
    assert_eq!(get_plain(run.public, "/index.html").await, 200);
    assert_eq!(get_plain(run.public, "/index.html").await, 429);
    assert_eq!(get_plain(run.public, HEALTH_PATH).await, 200);
    assert_eq!(
        get_tls(run.cluster, &peer, server.pin(), "/index.html").await,
        Ok(404)
    );
    run.stop.take().unwrap().send(()).unwrap();
    run.done.await.unwrap().unwrap();
}

/// A hello whose head does not pass is answered without its body
/// being read: a body that never comes holds neither the connection
/// nor its slot (here the only one).
#[tokio::test]
async fn a_hello_whose_body_never_comes_releases_its_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::ActorConfig::new(dir.path());
    config.cluster = Some(crate::ClusterConfig::over_one_client(
        "b",
        "http://b",
        Arc::new(object_store::memory::InMemory::new()),
    ));
    let service = ActorService::new(crate::test_runtime(), config, vec![]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let limits = ServeLimits {
        max_connections: 1,
        ..ServeLimits::default()
    };
    let done = tokio::spawn(serve_with(
        listener,
        service,
        async {
            let _ = stopped.await;
        },
        limits,
    ));
    for framing in ["Content-Length: 1\r\n", "Transfer-Encoding: chunked\r\n"] {
        let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let head = format!(
            "POST {} HTTP/1.1\r\nHost: n\r\n{framing}\r\n",
            crate::cluster::HELLO_PATH
        );
        tcp.write_all(head.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut raw))
            .await
            .unwrap_or_else(|_| panic!("{framing:?}: neither answered nor closed"))
            .unwrap();
        let text = String::from_utf8_lossy(&raw);
        assert!(text.starts_with("HTTP/1.1 403"), "{framing:?}: {text}");
        let health = tokio::time::timeout(Duration::from_secs(5), get_plain(addr, HEALTH_PATH))
            .await
            .unwrap_or_else(|_| panic!("{framing:?}: the connection slot was not released"));
        assert_eq!(health, 200, "{framing:?}");
        drop(tcp);
    }
    stop.send(()).unwrap();
    done.await.unwrap().unwrap();
}

#[test]
fn the_cluster_port_serves_actors_and_health_checks_only() {
    for path in ["/actor/c/n", "/actor/c/n/x", HEALTH_PATH, READY_PATH] {
        assert!(cluster_serves(path), "{path}");
    }
    for path in [
        "/",
        "/metrics",
        "/_wasmkeep/other",
        "/actorx",
        "/static/a.js",
    ] {
        assert!(!cluster_serves(path), "{path}");
    }
}
