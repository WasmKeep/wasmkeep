//! The HTTPS port, for a node without a proxy in front: what a client may say of itself,
//! certificates changed under load, and one address that takes all it can.

use super::*;

use std::sync::atomic::AtomicUsize;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_server::https::{CertificateFiles, Certificates};
use wasmkeep_server::{Edge, ServeLimits};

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
    node_with(cluster, data, wasm, certificates, ServeLimits::default()).await
}

async fn node_with(
    cluster: Option<(&str, &Arc<dyn ObjectStore>)>,
    data: &Path,
    wasm: &[u8],
    certificates: Certificates,
    limits: ServeLimits,
) -> (Node, SocketAddr) {
    let socket = wasmkeep_server::bind_port("127.0.0.1:0".parse().unwrap()).unwrap();
    let at = socket.local_addr().unwrap();
    let edge = Edge {
        https: Some((socket, Arc::new(certificates))),
        http: None,
    };
    let node = super::blobs::class_node_on(cluster, data, "t", wasm, (edge, limits), |_| {}).await;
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
    x-wasmkeep-caller: default/_front/main\r\nx-wasmkeep-forwarded: 1\r\n\
    x_wasmkeep_caller: default/_front/main\r\nX_Forwarded_Proto: http\r\nX-Kept: yes\r\n";

/// The lines of a list of headers that are about where a request comes from.
fn told_of(headers: &str) -> Vec<&str> {
    let about = [
        "x_",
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
    // The certificate is written before the key, and a look may come between the two: in this
    // order no certificate is ever beside the key of the case before it that fits.
    let wrong = [
        ("another's key", next.0.as_str(), first.1.as_str()),
        ("no key", &next.0, ""),
        ("another's certificate", &first.0, &next.1),
        ("a cut certificate", cut, &next.1),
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
#[cfg_attr(
    not(target_os = "linux"),
    ignore = "a second address of this machine: Linux has all of 127.0.0.0/8"
)]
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
    let ends = "wasmkeep_https_certificate_end_seconds{name=\"shop.example\"} ";
    let ends = page.lines().find_map(|l| l.strip_prefix(ends)).unwrap();
    let left = ends.parse::<i64>().unwrap() - unix_now();
    assert!((89 * 86_400..=90 * 86_400).contains(&left), "{ends}");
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

fn unix_now() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    i64::try_from(now.unwrap().as_secs()).unwrap()
}

/// The port for plain HTTP: it sends clients on, for the names that it has a certificate
/// for, and answers the challenges in its folder and nothing beside them.
#[tokio::test(flavor = "multi_thread")]
async fn plain_http_sends_on_to_https_and_answers_challenges() {
    // As it listens, and behind an address where it is the usual port.
    sends_on(None).await;
    sends_on(Some(443)).await;
}

async fn sends_on(https_port: Option<u16>) {
    let files = Files::new(&made(&[NAME, "*.shop.example"], (-1, 90)));
    let data = tempfile::tempdir().unwrap();
    let webroot = tempfile::tempdir().unwrap();
    let challenges = webroot.path().join(".well-known/acme-challenge");
    std::fs::create_dir_all(&challenges).unwrap();
    std::fs::write(challenges.join("a-Token_1"), "a-Token_1.thumb").unwrap();
    std::fs::write(webroot.path().join("secret"), "secret").unwrap();
    std::os::unix::fs::symlink(webroot.path().join("secret"), challenges.join("link")).unwrap();
    let bind = || wasmkeep_server::bind_port("127.0.0.1:0".parse().unwrap()).unwrap();
    let (https, http) = (bind(), bind());
    let (tls_at, at) = (https.local_addr().unwrap(), http.local_addr().unwrap());
    let edge = Edge {
        https: Some((https, Arc::new(files.certificates()))),
        http: Some(wasmkeep_server::HttpPort {
            socket: http,
            acme_webroot: Some(webroot.path().to_owned()),
            https_port,
        }),
    };
    let wasm = test_actor_wasm();
    let _node = super::blobs::class_node_on(
        None,
        data.path(),
        "t",
        wasm,
        (edge, ServeLimits::default()),
        |_| {},
    )
    .await;
    eventually("the port listens", async || {
        TcpStream::connect(at).await.is_ok()
    })
    .await;
    let ask = async |method: &str, target: &str, headers: &str| {
        let mut tcp = TcpStream::connect(at).await.unwrap();
        let req = format!("{method} {target} HTTP/1.1\r\n{headers}\r\n");
        tcp.write_all(req.as_bytes()).await.unwrap();
        let mut raw = String::new();
        tcp.read_to_string(&mut raw).await.unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().to_owned();
        let to = head.lines().find_map(|l| l.strip_prefix("location: "));
        (status, to.unwrap_or("").to_owned(), body.to_owned())
    };
    let port = match https_port {
        Some(443) => String::new(),
        _ => format!(":{}", tls_at.port()),
    };
    let on = |host: &str, path: &str| format!("https://{host}{port}{path}");
    for (method, target, host, status, to) in [
        ("GET", "/", "shop.example", "308", on(NAME, "/")),
        (
            "GET",
            "/a?b=c",
            "Shop.Example.:80",
            "308",
            on(NAME, "/a?b=c"),
        ),
        ("POST", "/a", "shop.example", "308", on(NAME, "/a")),
        (
            "GET",
            "/",
            "www.shop.example",
            "308",
            on("www.shop.example", "/"),
        ),
        (
            "GET",
            "//evil.example/",
            "shop.example",
            "308",
            on(NAME, "//evil.example/"),
        ),
        // Nobody is sent to a name that is not this server's.
        ("GET", "/", "evil.example", "421", String::new()),
        (
            "GET",
            "/",
            "shop.example@evil.example",
            "400",
            String::new(),
        ),
        (
            "GET",
            "http://evil.example/",
            "shop.example",
            "400",
            String::new(),
        ),
        (
            "GET",
            "/actor/t/a/header?name=x",
            "127.0.0.1",
            "421",
            String::new(),
        ),
    ] {
        let headers = format!("Host: {host}\r\nX-Forwarded-Host: evil.example\r\n");
        let got = ask(method, target, &headers).await;
        assert_eq!(
            (got.0.as_str(), &got.1),
            (status, &to),
            "{method} {target} {host}"
        );
    }
    assert_eq!(ask("GET", "/", "").await.0, "400", "no Host");
    // A health check is answered here, by any name.
    for path in ["/_wasmkeep/health", "/_wasmkeep/ready"] {
        let got = ask("GET", path, "Host: 192.0.2.1\r\nConnection: close\r\n").await;
        assert_eq!(got.0, "200", "{path}");
    }

    let of = "/.well-known/acme-challenge/";
    let host = "Host: anything.example\r\n";
    let got = ask("GET", &format!("{of}a-Token_1"), host).await;
    assert_eq!((got.0.as_str(), got.2.as_str()), ("200", "a-Token_1.thumb"));
    for token in [
        "",
        "other",
        "link",
        "../../secret",
        "..%2f..%2fsecret",
        "a-Token_1/",
        ".",
    ] {
        let got = ask("GET", &format!("{of}{token}"), host).await;
        assert_eq!(got.0, "404", "{token:?}");
    }
}

/// A name whose certificate is ordered here: port 80 answers the authority from the bucket,
/// then from the folder, and nobody is sent on before there is a certificate.
#[tokio::test(flavor = "multi_thread")]
async fn plain_http_answers_the_authority_from_the_bucket() {
    use wasmkeep_server::https::bucket::{Certificate, CertificateStore, PrivateKey};
    use wasmkeep_server::secrets::SecretsKey;
    let bucket: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = vec![key.clone()];
    let store = CertificateStore::new(Arc::clone(&bucket), "p", "acme", "shop", keys);
    let token = "a-token_of-the-authority";
    let stored = store.create_challenge(NAME, token, "the answer").await;
    assert!(stored.unwrap());
    let webroot = tempfile::tempdir().unwrap();
    let folder = webroot.path().join(".well-known/acme-challenge");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("a-token-of-certbot"), "from the folder").unwrap();
    std::fs::write(folder.join(token), "not this one").unwrap();

    for with_folder in [true, false] {
        let data = tempfile::tempdir().unwrap();
        let bind = || wasmkeep_server::bind_port("127.0.0.1:0".parse().unwrap()).unwrap();
        let (https, http) = (bind(), bind());
        let at = http.local_addr().unwrap();
        let followed = vec![(store.clone(), NAME.to_owned())];
        let certificates = Certificates::load_and_follow(vec![], vec![], followed).unwrap();
        let edge = Edge {
            https: Some((https, Arc::new(certificates))),
            http: Some(wasmkeep_server::HttpPort {
                socket: http,
                acme_webroot: with_folder.then(|| webroot.path().to_owned()),
                https_port: Some(443),
            }),
        };
        let limits = (edge, ServeLimits::default());
        let wasm = test_actor_wasm();
        let node = super::blobs::class_node_on(None, data.path(), "t", wasm, limits, |_| {}).await;
        eventually("the port listens", async || {
            TcpStream::connect(at).await.is_ok()
        })
        .await;
        let ask = async |method: &str, path: &str, host: &str| {
            let mut tcp = TcpStream::connect(at).await.unwrap();
            let req =
                format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
            tcp.write_all(req.as_bytes()).await.unwrap();
            let mut raw = String::new();
            tcp.read_to_string(&mut raw).await.unwrap();
            let (head, body) = raw.split_once("\r\n\r\n").unwrap();
            let status: u16 = head.split(' ').nth(1).unwrap().parse().unwrap();
            (status, body.to_owned(), head.to_lowercase())
        };
        let of = |token: &str| format!("/.well-known/acme-challenge/{token}");
        let (status, text, _) = ask("GET", &of(token), "Shop.Example.:80").await;
        assert_eq!((status, text.as_str()), (200, "the answer"));
        let (status, text, _) = ask("HEAD", &of(token), NAME).await;
        assert_eq!((status, text.as_str()), (200, ""));
        assert_eq!(ask("GET", &of("a-token-of-a-stranger"), NAME).await.0, 404);
        let (status, text, _) = ask("GET", &of("a-token-of-certbot"), NAME).await;
        let want = if with_folder { 200 } else { 404 };
        assert_eq!(status, want, "{text}");
        // Another name, and what is no question, are not looked for in the bucket.
        let other = ask("GET", &of("another-token-than-that"), "other.example").await;
        assert_eq!(other.0, if with_folder { 404 } else { 421 });
        assert_ne!(ask("POST", &of(token), NAME).await.1, "the answer");

        // No certificate yet: come again, rather than a port that cannot answer.
        let first = store.current(NAME).await.unwrap().is_none();
        if first {
            let (status, _, head) = ask("GET", "/actor/t/a", NAME).await;
            assert_eq!(status, 503);
            assert!(head.contains("retry-after: 10"), "{head}");
            assert_eq!(ask("GET", "/_wasmkeep/health", NAME).await.0, 200);
            let (chain, pem) = made(&[NAME], (-1, 90));
            let der = pem.lines().filter(|l| !l.starts_with("-----"));
            let der = base64::Engine::decode(
                &base64::engine::general_purpose::STANDARD,
                der.collect::<String>(),
            );
            let certificate = Certificate {
                directory: "https://authority.example".into(),
                chain,
                key: PrivateKey::new(zeroize::Zeroizing::new(der.unwrap())),
            };
            let seq = store.add_certificate(&key, NAME, &certificate, 0).await;
            let made = store.make_current(NAME, seq.unwrap(), None).await;
            assert!(made.unwrap().is_some());
        } else {
            let (status, _, head) = ask("GET", "/actor/t/a", NAME).await;
            assert_eq!(status, 308, "{head}");
        }
        drop(node);
    }
}

/// Strangers from forty addresses take all that they can of the HTTPS port. The plain port
/// still answers whoever looks after the node.
#[tokio::test(flavor = "multi_thread")]
#[cfg_attr(
    not(target_os = "linux"),
    ignore = "a second address of this machine: Linux has all of 127.0.0.0/8"
)]
async fn a_full_https_port_leaves_the_plain_one_its_places() {
    let pair = made(&[NAME], (-1, 90));
    let files = Files::new(&pair);
    let data = tempfile::tempdir().unwrap();
    let limits = ServeLimits {
        max_connections: 320,
        connections_per_address: 10,
        ..ServeLimits::default()
    };
    let (node, at) = node_with(
        None,
        data.path(),
        test_actor_wasm(),
        files.certificates(),
        limits,
    )
    .await;
    let mut held = Vec::new();
    for address in 1..=40 {
        for _ in 0..10 {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket
                .bind(format!("127.0.2.{address}:0").parse().unwrap())
                .unwrap();
            held.push(socket.connect(at).await.unwrap());
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for path in ["/_wasmkeep/health", "/_wasmkeep/ready"] {
        let asked = async {
            let tcp = TcpStream::connect(node.addr).await.unwrap();
            exchange(tcp, path, "").await.unwrap().status
        };
        let asked = tokio::time::timeout(Duration::from_secs(1), asked).await;
        assert_eq!(asked, Ok(200), "{path}: the plain port waits for strangers");
    }
    drop(held);
}

/// What a client says first, whole, of a handshake with `client`.
fn hello(client: &Arc<rustls::ClientConfig>) -> Vec<u8> {
    let name = rustls::pki_types::ServerName::try_from(NAME).unwrap();
    let mut tls = rustls::ClientConnection::new(Arc::clone(client), name).unwrap();
    let mut out = Vec::new();
    tls.write_tls(&mut out).unwrap();
    out
}

/// One address begins handshakes and leaves each in the middle, after the server's
/// signature. Past sixteen under way its next waits; another address does not.
#[tokio::test(flavor = "multi_thread")]
#[cfg_attr(
    not(target_os = "linux"),
    ignore = "a second address of this machine: Linux has all of 127.0.0.0/8"
)]
async fn one_address_has_so_many_handshakes_under_way_and_no_more() {
    let pair = made(&[NAME], (-1, 90));
    let files = Files::new(&pair);
    let data = tempfile::tempdir().unwrap();
    let (_node, at) = node_on(None, data.path(), test_actor_wasm(), files.certificates()).await;
    let client = trusting(&[&pair.0]);
    let hello = hello(&client);
    let mut held = Vec::new();
    let mut signed = 0;
    for _ in 0..30 {
        let mut tcp = TcpStream::connect(at).await.unwrap();
        tcp.write_all(&hello).await.unwrap();
        let answer = tcp.read_u8();
        let answer = tokio::time::timeout(Duration::from_millis(300), answer).await;
        signed += usize::from(answer.is_ok());
        held.push(tcp);
    }
    assert_eq!(signed, 16, "signatures for clients that went no further");
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.2:0".parse().unwrap()).unwrap();
    let other = socket.connect(at).await.unwrap();
    let other = async { exchange(shaken(other, &client).await?, "/_wasmkeep/health", "").await };
    let other = tokio::time::timeout(Duration::from_secs(2), other).await;
    assert_eq!(other.expect("another address waits").unwrap().status, 200);
    // Those that say nothing at all take none of the sixteen.
    drop(held);
    let mut silent = Vec::new();
    for _ in 0..50 {
        silent.push(TcpStream::connect(at).await.unwrap());
    }
    let r = tokio::time::timeout(
        Duration::from_secs(5),
        get(at, &client, "/_wasmkeep/health", ""),
    );
    assert_eq!(r.await.expect("it waits").unwrap().status, 200);
}

/// A name that no certificate is for gets nothing of the app over HTTPS either, and the app
/// is never told that name; nor is a request that names two hosts taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_that_no_certificate_is_for_is_refused_over_https() {
    let pair = made(&[NAME, "*.shop.example"], (-1, 90));
    let files = Files::new(&pair);
    let data = tempfile::tempdir().unwrap();
    let (_node, at) = node_on(None, data.path(), test_actor_wasm(), files.certificates()).await;
    let client = trusting(&[&pair.0]);
    let ask = async |target: &str, head: &str| {
        let mut tls = shaken(TcpStream::connect(at).await.unwrap(), &client)
            .await
            .unwrap();
        let req = format!("GET {target} HTTP/1.1\r\n{head}Connection: close\r\n\r\n");
        tls.write_all(req.as_bytes()).await.unwrap();
        let mut raw = String::new();
        let _ = tls.read_to_string(&mut raw).await;
        let status = raw.split(' ').nth(1).unwrap_or("").to_owned();
        (status, raw)
    };
    for (target, head, status) in [
        ("/headers", "Host: shop.example\r\n", "200"),
        ("/headers", "Host: Shop.Example.:8443\r\n", "200"),
        ("/headers", "Host: www.shop.example\r\n", "200"),
        (
            "http://shop.example/headers",
            "Host: shop.example\r\n",
            "200",
        ),
        ("/headers", "Host: evil.test\r\n", "421"),
        ("/headers", "Host: 127.0.0.1\r\n", "421"),
        ("http://evil.test/headers", "Host: shop.example\r\n", "400"),
        ("http://evil.test/headers", "Host: evil.test\r\n", "421"),
        ("/headers", "", "400"),
        (
            "/headers",
            "Host: shop.example\r\nHost: evil.test\r\n",
            "400",
        ),
        // Whoever looks after the node may ask by address.
        ("/_wasmkeep/health", "Host: 127.0.0.1\r\n", "200"),
    ] {
        let (got, raw) = ask(target, head).await;
        assert_eq!(got, status, "{target} {head:?}: {raw}");
        assert!(!raw.contains("x-forwarded-host: evil"), "{raw}");
    }
}

/// What the node adds is not the client's: 100 headers are taken on this port as on the
/// other, also where the actor is on another node.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_may_send_as_many_headers_as_on_the_plain_port() {
    let two = two(test_actor_wasm()).await;
    let path = "/actor/t/owned/header?name=x-forwarded-proto";
    let own = get(two.a.1, &two.client, path, "").await.unwrap();
    assert_eq!(own.status, 200);
    // Beside `Host` and `Connection`.
    for (more, status) in [(95, 200), (96, 200), (97, 200), (98, 200), (99, 431)] {
        let headers: String = (0..more).map(|i| format!("x-h{i}: v\r\n")).collect();
        for (node, https) in [&two.a, &two.b] {
            let r = get(*https, &two.client, path, &headers).await.unwrap();
            assert_eq!(r.status, status, "{more}: {}", r.body);
            if status == 200 {
                assert_eq!(r.body.trim(), "https");
            }
            let tcp = TcpStream::connect(node.addr).await.unwrap();
            let r = exchange(tcp, path, &headers).await.unwrap();
            assert_eq!(r.status, status, "{more}, plain");
        }
    }
    // And a head of just the size that is taken.
    let filled = |bytes: usize| {
        let line = format!("GET {path} HTTP/1.1\r\n");
        let rest = format!("Host: {NAME}\r\nConnection: close\r\nx-fill: \r\n");
        format!(
            "x-fill: {}\r\n",
            "f".repeat(bytes - line.len() - rest.len())
        )
    };
    for (bytes, status) in [(65_536, 200), (65_537, 431)] {
        for (_, https) in [&two.a, &two.b] {
            let r = get(*https, &two.client, path, &filled(bytes))
                .await
                .unwrap();
            assert_eq!(r.status, status, "{bytes}: {}", r.body);
        }
    }
}

#[tokio::test]
async fn idle_plain_listener_leaves_the_only_slot_for_https() {
    let pair = made(&[NAME], (-1, 90));
    let files = Files::new(&pair);
    let client = trusting(&[&pair.0]);
    let socket = wasmkeep_server::bind_port("127.0.0.1:0".parse().unwrap()).unwrap();
    let at = socket.local_addr().unwrap();
    let edge = Edge {
        https: Some((socket, Arc::new(files.certificates()))),
        http: None,
    };
    let plain = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let mut server = Box::pin(wasmkeep_server::serve_with_edge(
        plain,
        None,
        edge,
        wasmkeep_server::App {
            front: None,
            actors: None,
        },
        async {
            let _ = stopped.await;
        },
        ServeLimits {
            max_connections: 1,
            ..ServeLimits::default()
        },
    ));
    // Poll both listeners before any client arrives.
    assert!(futures_util::poll!(&mut server).is_pending());
    let served = tokio::spawn(server);
    let ask = get(at, &client, "/_wasmkeep/health", "");
    let reply = tokio::time::timeout(Duration::from_secs(3), ask)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.status, 200);
    stop.send(()).unwrap();
    served.await.unwrap().unwrap();
}

/// A stranger who says nothing does not hold up a stop.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_client_does_not_hold_up_a_stop() {
    let files = Files::new(&made(&[NAME], (-1, 90)));
    let socket = wasmkeep_server::bind_port("127.0.0.1:0".parse().unwrap()).unwrap();
    let at = socket.local_addr().unwrap();
    let edge = Edge {
        https: Some((socket, Arc::new(files.certificates()))),
        http: None,
    };
    let app = wasmkeep_server::App {
        front: None,
        actors: None,
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let served = tokio::spawn(wasmkeep_server::serve_with_edge(
        TcpListener::bind("127.0.0.1:0").await.unwrap(),
        None,
        edge,
        app,
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));
    eventually("the port listens", async || {
        TcpStream::connect(at).await.is_ok()
    })
    .await;
    let _silent = TcpStream::connect(at).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.send(()).unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(3), served).await;
    ended
        .expect("the stop waits for a stranger")
        .unwrap()
        .unwrap();
}

/// A connection that asked and then says nothing gives its place back once the time for a
/// request's head is over: 30 s by default.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_connection_gives_its_place_back() {
    let pair = made(&[NAME], (-1, 90));
    let files = Files::new(&pair);
    let data = tempfile::tempdir().unwrap();
    let limits = ServeLimits {
        header_read_timeout: Duration::from_secs(1),
        ..ServeLimits::default()
    };
    let wasm = test_actor_wasm();
    let (_node, at) = node_with(None, data.path(), wasm, files.certificates(), limits).await;
    let client = trusting(&[&pair.0]);
    let mut tls = shaken(TcpStream::connect(at).await.unwrap(), &client)
        .await
        .unwrap();
    let ask = format!("GET /_wasmkeep/health HTTP/1.1\r\nHost: {NAME}\r\n\r\n");
    let mut idle = tokio::time::Instant::now();
    for _ in 0..3 {
        // Each request begins the time anew.
        tokio::time::sleep(Duration::from_millis(600)).await;
        tls.write_all(ask.as_bytes()).await.unwrap();
        let mut some = [0; 1024];
        assert!(tls.read(&mut some).await.unwrap() > 0);
        idle = tokio::time::Instant::now();
    }
    let mut rest = Vec::new();
    let ended = tokio::time::timeout(Duration::from_secs(5), tls.read_to_end(&mut rest)).await;
    assert!(ended.is_ok(), "it is kept");
    let idle = idle.elapsed();
    assert!(idle >= Duration::from_millis(900), "{idle:?}");
}
