//! The HTTPS port, for a node without a proxy in front: certificates changed under load,
//! and one address that takes all it can.

use super::*;

use std::sync::atomic::AtomicUsize;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_server::Edge;
use wasmkeep_server::https::{CertificateFiles, Certificates};

#[path = "../support/certificates.rs"]
mod certificates;
use certificates::made;

const NAME: &str = "shop.example";

type Tls = tokio_rustls::client::TlsStream<TcpStream>;

/// A certificate's two files, and a client that trusts what is in them.
struct Files {
    dir: tempfile::TempDir,
    files: CertificateFiles,
}

impl Files {
    fn new(pair: &(String, String)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let files = CertificateFiles {
            cert: dir.path().join("cert.pem"),
            key: dir.path().join("key.pem"),
        };
        let this = Self { dir, files };
        this.write(&pair.0, &pair.1);
        this
    }

    /// One file after the other, each whole at once: as `install` and `mv` do.
    fn write(&self, cert: &str, key: &str) {
        for (path, text) in [(&self.files.cert, cert), (&self.files.key, key)] {
            put(&self.dir.path().join("new"), path, text);
        }
    }

    fn certificates(&self) -> Certificates {
        Certificates::load(vec![self.files.clone()], vec![]).unwrap()
    }
}

fn put(new: &Path, path: &Path, text: &str) {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut options = std::fs::OpenOptions::new();
    let options = options.write(true).create(true).truncate(true).mode(0o600);
    options
        .open(new)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
    std::fs::rename(new, path).unwrap();
}

/// A client that trusts `certs` (PEM) alone.
fn trusting(certs: &[&str]) -> Arc<rustls::ClientConfig> {
    use rustls::pki_types::{CertificateDer, pem::PemObject as _};
    let mut roots = rustls::RootCertStore::empty();
    for cert in certs {
        let cert = CertificateDer::from_pem_slice(cert.as_bytes()).unwrap();
        roots.add(cert).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    // Each handshake looks at the certificate.
    config.resumption = rustls::client::Resumption::disabled();
    Arc::new(config)
}

async fn shaken(tcp: TcpStream, client: &Arc<rustls::ClientConfig>) -> std::io::Result<Tls> {
    let name = rustls::pki_types::ServerName::try_from(NAME).unwrap();
    let connector = tokio_rustls::TlsConnector::from(Arc::clone(client));
    connector.connect(name, tcp).await
}

/// `GET path` with `headers`, on a connection of its own.
async fn get(
    addr: SocketAddr,
    client: &Arc<rustls::ClientConfig>,
    path: &str,
    headers: &str,
) -> std::io::Result<Reply> {
    let tls = shaken(TcpStream::connect(addr).await?, client).await?;
    exchange(tls, path, headers).await
}

async fn exchange(
    mut io: impl tokio::io::AsyncRead + AsyncWriteExt + Unpin,
    path: &str,
    headers: &str,
) -> std::io::Result<Reply> {
    let req = format!("GET {path} HTTP/1.1\r\nHost: {NAME}\r\n{headers}Connection: close\r\n\r\n");
    io.write_all(req.as_bytes()).await?;
    let mut raw = Vec::new();
    io.read_to_end(&mut raw).await?;
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head.split(' ').nth(1).and_then(|s| s.parse().ok());
    let chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    Ok(Reply {
        status: status.unwrap_or(0),
        node: None,
        retry_after: None,
        head: head.to_owned(),
        body: if chunked {
            dechunk(body)
        } else {
            body.to_owned()
        },
    })
}

/// A node with both ports, and the address of the HTTPS one.
async fn node_on(
    cluster: Option<(&str, &Arc<dyn ObjectStore>)>,
    data: &Path,
    wasm: &[u8],
    certificates: Certificates,
) -> (Node, SocketAddr) {
    let socket = wasmkeep_server::bind_port("127.0.0.1:0".parse().unwrap()).unwrap();
    let at = socket.local_addr().unwrap();
    let edge = Edge {
        https: Some((socket, Arc::new(certificates))),
    };
    let node = super::blobs::class_node_on(cluster, data, "t", wasm, edge, |_| {}).await;
    eventually("the port listens", async || {
        TcpStream::connect(at).await.is_ok()
    })
    .await;
    (node, at)
}

type Socket = tokio_tungstenite::WebSocketStream<Tls>;

async fn socket(addr: SocketAddr, client: &Arc<rustls::ClientConfig>, name: &str) -> Socket {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let tls = shaken(tcp, client).await.unwrap();
    let url = format!("wss://{NAME}/actor/t/{name}/ws");
    tokio_tungstenite::client_async(url, tls).await.unwrap().0
}

/// The SHA-256 of the certificate that a new connection is shown.
async fn shown(addr: SocketAddr, client: &Arc<rustls::ClientConfig>) -> Vec<u8> {
    let tls = shaken(TcpStream::connect(addr).await.unwrap(), client).await;
    let tls = tls.unwrap();
    tls.get_ref().1.peer_certificates().unwrap()[0].to_vec()
}

fn der(pem: &str) -> Vec<u8> {
    use rustls::pki_types::{CertificateDer, pem::PemObject as _};
    CertificateDer::from_pem_slice(pem.as_bytes())
        .unwrap()
        .to_vec()
}

/// A hundred open sockets and clients that come and go, while both files change: to pairs
/// that must not be taken, then to one that must.
#[tokio::test(flavor = "multi_thread")]
async fn a_renewed_certificate_is_taken_under_load_and_closes_nothing() {
    let first = made(&[NAME], (-60, 30));
    let next = made(&[NAME], (-1, 90));
    let files = Files::new(&first);
    let data = tempfile::tempdir().unwrap();
    let every = Duration::from_millis(50);
    let certificates = files.certificates().looking_every(every);
    let (_node, at) = node_on(None, data.path(), test_actor_wasm(), certificates).await;
    let client = trusting(&[&first.0, &next.0]);

    let opened = (0..100).map(|i| {
        let client = &client;
        async move { socket(at, client, &format!("s{}", i % 5)).await }
    });
    let mut sockets = futures_util::future::join_all(opened).await;
    let (stop, served) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let load: Vec<_> = (0..4)
        .map(|_| {
            let (client, stop, served) = (client.clone(), stop.clone(), served.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    let r = get(at, &client, "/_wasmkeep/health", "").await;
                    assert_eq!(r.expect("a handshake failed").status, 200);
                    served.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();

    let expired = made(&[NAME], (-90, -1));
    let early = made(&[NAME], (2, 90));
    let stranger = made(&["other.example"], (-1, 90));
    let cut = &next.0[..next.0.len() / 2];
    let wrong = [
        ("another's key", next.0.as_str(), first.1.as_str()),
        ("another's certificate", &first.0, &next.1),
        ("a cut certificate", cut, &next.1),
        ("no key", &next.0, ""),
        ("an expired one", &expired.0, &expired.1),
        ("one of tomorrow", &early.0, &early.1),
        ("another name's", &stranger.0, &stranger.1),
    ];
    for (what, cert, key) in wrong {
        files.write(cert, key);
        let before = served.load(Ordering::SeqCst);
        tokio::time::sleep(every * 4).await;
        assert_eq!(shown(at, &client).await, der(&first.0), "{what}");
        assert!(served.load(Ordering::SeqCst) > before, "{what}: no load");
    }
    files.write(&next.0, &next.1);
    let new = der(&next.0);
    eventually("the renewed one is shown", async || {
        shown(at, &client).await == new
    })
    .await;

    stop.store(true, Ordering::SeqCst);
    for client in load {
        client.await.unwrap();
    }
    for (i, socket) in sockets.iter_mut().enumerate() {
        let text = format!("still {i}");
        socket.send(Message::text(text.clone())).await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let next = socket.next().await.expect("a socket was closed").unwrap();
                if next.to_text().is_ok_and(|t| t.contains(&text)) {
                    return;
                }
            }
        });
        answer
            .await
            .unwrap_or_else(|_| panic!("socket {i} is silent"));
    }
}

/// One address with a thousand connections: some say nothing, some stop half way through
/// the handshake, some after it. Another address is served all the while.
#[tokio::test(flavor = "multi_thread")]
async fn one_address_cannot_take_all_the_places() {
    let pair = made(&[NAME], (-1, 90));
    let files = Files::new(&pair);
    let data = tempfile::tempdir().unwrap();
    let certificates = files.certificates();
    let (_node, at) = node_on(None, data.path(), test_actor_wasm(), certificates).await;
    let client = trusting(&[&pair.0]);
    let hello: &[u8] = &[
        0x16, 0x03, 0x01, 0x02, 0x00, 0x01, 0x00, 0x01, 0xfc, 0x03, 0x03,
    ];
    let mut held = Vec::new();
    for i in 0..1_000 {
        let mut tcp = TcpStream::connect(at).await.unwrap();
        if i % 2 == 0 {
            // Refused already, perhaps.
            let _ = tcp.write_all(hello).await;
        }
        held.push(tcp);
    }
    // This one has no place for one more.
    let more = get(at, &client, "/_wasmkeep/health", "").await;
    assert!(more.is_err() || more.is_ok_and(|r| r.status == 0));
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.2:0".parse().unwrap()).unwrap();
    let other = socket.connect(at).await.unwrap();
    let other = async { exchange(shaken(other, &client).await?, "/_wasmkeep/health", "").await };
    let other = tokio::time::timeout(Duration::from_secs(5), other).await;
    assert_eq!(other.expect("another address waits").unwrap().status, 200);
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let refused = "wasmkeep_https_connections_total{outcome=\"address_full\"} ";
    let refused = page.lines().find_map(|l| l.strip_prefix(refused));
    assert!(
        refused.is_some_and(|n| n.parse::<u64>().unwrap() >= 700),
        "{refused:?}"
    );
    drop(held);
    eventually("the places are free again", async || {
        let r = get(at, &client, "/_wasmkeep/health", "").await;
        r.is_ok_and(|r| r.status == 200)
    })
    .await;

    // An open socket is not counted here: more pages than places, at one address.
    let mut sockets = Vec::new();
    for i in 0..300 {
        sockets.push(socket_of(at, &client, i).await);
    }
    let last = sockets.last_mut().unwrap();
    last.send(Message::text("here")).await.unwrap();
    last.next().await.unwrap().unwrap();
}

async fn socket_of(at: SocketAddr, client: &Arc<rustls::ClientConfig>, i: usize) -> Socket {
    socket(at, client, &format!("p{}", i % 5)).await
}
