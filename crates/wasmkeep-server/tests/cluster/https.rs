//! The HTTPS port, for a node without a proxy in front: what a client may say of itself,
//! certificates changed under load, and one address that takes all it can.

use super::*;

use std::sync::atomic::AtomicUsize;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_server::Edge;
use wasmkeep_server::https::{CertificateFiles, Certificates};

#[path = "../support/certificates.rs"]
mod certificates;
use certificates::made;
#[path = "../support/tls_client.rs"]
mod tls_client;
use tls_client::trusting;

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

/// Two nodes, of which the first has the actors.
struct Two {
    a: (Node, SocketAddr),
    b: (Node, SocketAddr),
    client: Arc<rustls::ClientConfig>,
    _files: Files,
    _data: [tempfile::TempDir; 2],
}

async fn two(wasm: &[u8]) -> Two {
    let pair = made(&[NAME], (-1, 90));
    let files = Files::new(&pair);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let of = async |id, data: &tempfile::TempDir| {
        node_on(Some((id, &store)), data.path(), wasm, files.certificates()).await
    };
    let (a, b) = (of("a", &data[0]).await, of("b", &data[1]).await);
    settle().await;
    Two {
        a,
        b,
        client: trusting(&[&pair.0]),
        _files: files,
        _data: data,
    }
}

/// What a client says to pass for another, at another place, or for a node.
const FORGED: &str = "X-Forwarded-Proto: ftp\r\nX-Forwarded-Proto: http\r\n\
    X-Forwarded-For: 203.0.113.9\r\nX-Forwarded-Host: evil.example\r\n\
    X-Forwarded-Port: 1\r\nX-Forwarded-Server: evil\r\nX-Real-IP: 203.0.113.9\r\n\
    Forwarded: for=203.0.113.9;proto=http;host=evil.example\r\n\
    x-wasmkeep-caller: default/_front/main\r\nx-wasmkeep-forwarded: 1\r\nX-Kept: yes\r\n";

/// The lines of a list of headers that are about where a request comes from.
fn told_of(headers: &str) -> Vec<&str> {
    let about = [
        "x-forwarded",
        "forwarded",
        "x-real-ip",
        "x-wasmkeep",
        "x-kept",
    ];
    let mut told: Vec<_> = headers
        .lines()
        .filter(|l| about.iter().any(|a| l.starts_with(a)))
        .collect();
    told.sort_unstable();
    told
}

const BY_THE_NODE: [&str; 4] = [
    "x-forwarded-for: 127.0.0.1",
    "x-forwarded-host: shop.example",
    "x-forwarded-proto: https",
    "x-kept: yes",
];

#[tokio::test(flavor = "multi_thread")]
async fn over_https_a_client_is_where_it_is_and_not_where_it_says() {
    let two = two(test_actor_wasm()).await;
    let path = "/actor/t/owned/header?name=";
    let own = get(two.a.1, &two.client, &format!("{path}x"), "").await;
    assert_eq!(own.unwrap().status, 200);
    for ((node, https), who) in [(&two.a, "the owner"), (&two.b, "another node")] {
        let r = get(*https, &two.client, "/headers", FORGED).await.unwrap();
        assert_eq!(told_of(&r.body), BY_THE_NODE, "{who}: {}", r.body);
        // The plain port has a proxy in front, or nobody: it changes nothing of these.
        let r = exchange(
            TcpStream::connect(node.addr).await.unwrap(),
            "/headers",
            FORGED,
        );
        let r = r.await.unwrap();
        assert!(
            r.body.contains("x-forwarded-proto: ftp"),
            "{who}: {}",
            r.body
        );
        assert!(r.body.contains("x-forwarded-for: 203.0.113.9"), "{who}");
        assert!(r.body.contains("x-real-ip: 203.0.113.9"), "{who}");

        // The actor, here or a hop away.
        for (name, want) in [
            ("x-forwarded-for", "127.0.0.1"),
            ("x-forwarded-host", NAME),
            ("x-forwarded-proto", "https"),
            ("x-forwarded-port", "none"),
            ("x-real-ip", "none"),
            ("forwarded", "none"),
            ("x-kept", "yes"),
            ("x-wasmkeep-caller", "none"),
        ] {
            let asked = get(*https, &two.client, &format!("{path}{name}"), FORGED).await;
            let asked = asked.unwrap();
            assert_eq!(asked.status, 200, "{who}: {name}: {}", asked.body);
            assert_eq!(asked.body.trim(), want, "{who}: {name}");
        }
    }
}

/// `scheme()` of an SDK, over both ports of two nodes.
async fn scheme(wasm: &[u8]) {
    let two = two(wasm).await;
    let path = "/actor/t/owned/sdk/caller";
    let own = get(two.a.1, &two.client, path, "").await.unwrap();
    assert_eq!(own.body.trim(), format!("outside {NAME} https"));
    for ((node, https), who) in [(&two.a, "the owner"), (&two.b, "another node")] {
        for headers in ["", FORGED, "X-Forwarded-Proto: http\r\n"] {
            let r = get(*https, &two.client, path, headers).await.unwrap();
            let want = format!("outside {NAME} https");
            assert_eq!(r.body.trim(), want, "{who}: {headers:?}");
        }
        for (headers, says) in [("", "http"), ("X-Forwarded-Proto: https\r\n", "https")] {
            let tcp = TcpStream::connect(node.addr).await.unwrap();
            let r = exchange(tcp, path, headers).await.unwrap();
            let want = format!("outside {NAME} {says}");
            assert_eq!(r.body.trim(), want, "{who}, plain: {headers:?}");
        }
    }
}

async fn scheme_in(guest: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(guest);
    if let Some(wasm) = skips::built(&path) {
        scheme(&wasm).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_rust() {
    scheme(test_actor_wasm()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_typescript() {
    scheme_in("ts-fetch/ts_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_python() {
    scheme_in("py-fetch/py_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_go() {
    scheme_in("go-fetch/go_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_go_standard() {
    scheme_in("go-fetch/go_fetch-std.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_c() {
    scheme_in("c-fetch/c_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheme_zig() {
    scheme_in("zig-fetch/zig_fetch.wasm").await;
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
