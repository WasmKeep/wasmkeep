//! Actors' outbound HTTPS through the host's sender (`egress.rs`), against a
//! local TLS server: the certificate is checked against the host name and
//! the trusted roots, and nothing else gets through.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, EgressPolicy, egress};

#[path = "support/guests.rs"]
mod guests;
#[cfg(target_os = "linux")]
#[path = "support/namespace.rs"]
mod namespace;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/support/tls")
        .join(name)
}

/// A TLS server for `localhost` (signed by the test CA) answering every
/// request with `200 secure`.
async fn tls_server() -> SocketAddr {
    let certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_file_iter(fixture("localhost.pem"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture("localhost.key")).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                // A failed handshake (an untrusting client) just ends here.
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut buf = vec![0; 4096];
                let mut got = Vec::new();
                while !got.windows(4).any(|w| w == b"\r\n\r\n") {
                    match tls.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => got.extend_from_slice(&buf[..n]),
                    }
                }
                let _ = tls
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecure",
                    )
                    .await;
                let _ = tls.shutdown().await;
            });
        }
    });
    addr
}

async fn start(data: &Path, egress: EgressPolicy) -> SocketAddr {
    let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let mut config = ActorConfig::new(data);
    config.egress = egress;
    let service = ActorService::new(runtime, config, vec![("t".into(), component, wasm)]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop); // serve for the rest of the test process
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    addr
}

/// What the guest's GET of `url` returned: `STATUS:BODY` or `error: ...`.
async fn fetch_from_guest(addr: SocketAddr, url: &str) -> String {
    fetch_from_guest_sending(addr, url, 0).await
}

/// Like `fetch_from_guest`, a POST with `send` bytes of body when not 0.
async fn fetch_from_guest_sending(addr: SocketAddr, url: &str, send: usize) -> String {
    let encoded: String = url
        .bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /actor/t/a/fetch?url={encoded}&send={send} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let body = match body.split_once("\r\n") {
        Some((size, rest)) if usize::from_str_radix(size.trim(), 16).is_ok() => {
            rest.split("\r\n").next().unwrap_or("")
        }
        _ => body,
    };
    body.trim_end().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn https_is_verified_against_the_name_and_the_trusted_roots() {
    let server = tls_server().await;
    let port = server.port();
    let loopback = vec!["127.0.0.1".parse().unwrap()];
    let ca = egress::read_ca_file(&fixture("ca.pem")).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let trusting = start(
        &dir.path().join("a"),
        EgressPolicy::allowing(loopback.clone()).trusting(ca),
    )
    .await;
    let public_only = start(&dir.path().join("b"), EgressPolicy::allowing(loopback)).await;

    // Trusted CA, matching name: the request goes through, over TLS.
    assert_eq!(
        fetch_from_guest(trusting, &format!("https://localhost:{port}/")).await,
        "200:secure"
    );
    // The same server by address: the certificate names `localhost` only.
    let by_ip = fetch_from_guest(trusting, &format!("https://127.0.0.1:{port}/")).await;
    assert_eq!(by_ip, "error: ErrorCode::TlsCertificateError");
    // Without the private CA, the public roots do not vouch for it.
    let untrusted = fetch_from_guest(public_only, &format!("https://localhost:{port}/")).await;
    assert_eq!(untrusted, "error: ErrorCode::TlsCertificateError");
    // Plain HTTP to a TLS port gets no answer it could mistake for success.
    let plain = fetch_from_guest(trusting, &format!("http://localhost:{port}/")).await;
    assert!(!plain.starts_with("200"), "{plain}");
}

#[test]
fn ca_files_must_hold_a_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty.pem");
    std::fs::write(&empty, "not a certificate\n").unwrap();
    assert!(egress::read_ca_file(&empty).is_err());
    assert!(egress::read_ca_file(&dir.path().join("missing.pem")).is_err());
    assert_eq!(egress::read_ca_file(&fixture("ca.pem")).unwrap().len(), 1);
}

/// A request whose body is still being written when the request fails
/// (here, refused by the egress rules) reports why it failed, not only that
/// the body's stream closed: the cause of an agent test's flake was lost
/// that way.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_failing_while_its_body_is_sent_says_why() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), EgressPolicy::default()).await;
    // 127.0.0.1 is not a public address: refused.
    for send in [0, 10, 1 << 20] {
        let answer = fetch_from_guest_sending(addr, "http://127.0.0.1:9/x", send).await;
        eprintln!("send={send}: {answer}");
        assert!(answer.starts_with("error: "), "{answer}");
        assert!(
            !answer.contains("sending the body"),
            "send={send}: {answer}"
        );
    }
}

/// A plain HTTP server answering by path: `/short` promises 100 bytes,
/// sends 10 and closes; `/chunk-cut` stops in the middle of a chunk and
/// closes; `/whole` sends its 10 bytes; `/trailers` sends them chunked,
/// ending with a trailer; `/until-close` has no length and
/// ends by closing (a complete body); `/empty` and `/no-content` have no
/// body (Content-Length 0, and a 204); `/exact` sends exactly 4096 bytes
/// (the test guest's limit); `/big` sends 10,000 bytes.
async fn cutting_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 1024];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let head = String::from_utf8_lossy(&buf);
                let path = head.split_whitespace().nth(1).unwrap_or("/").to_owned();
                let response = match path.as_str() {
                    "/short" => {
                        "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789".to_owned()
                    }
                    "/chunk-cut" => {
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n64\r\n0123456789"
                            .to_owned()
                    }
                    "/trailers" => "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\na\r\n0123456789\r\n0\r\nx-checksum: 1\r\n\r\n".to_owned(),
                    "/whole" => {
                        "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n0123456789".to_owned()
                    }
                    "/until-close" => {
                        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n0123456789".to_owned()
                    }
                    "/empty" => "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_owned(),
                    "/no-content" => "HTTP/1.1 204 No Content\r\n\r\n".to_owned(),
                    "/exact" => format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n{}",
                        "y".repeat(4096)
                    ),
                    "/big" => format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 10000\r\n\r\n{}",
                        "y".repeat(10_000)
                    ),
                    _ => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_owned(),
                };
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.flush().await;
                // Dropped: the connection closes, whatever was promised.
            });
        }
    });
    addr
}

/// A response whose body breaks before its end (the connection closes
/// short of its Content-Length, or inside a chunk) is an error naming the
/// incomplete body, not its status with the bytes that came: a workflow
/// step checking the status recorded a cut answer as a success.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_cut_short_is_an_error_not_a_partial_success() {
    let server = cutting_server().await;
    let data = tempfile::tempdir().unwrap();
    let addr = start(
        data.path(),
        EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]),
    )
    .await;
    for path in ["/short", "/chunk-cut"] {
        let answer = fetch_from_guest(addr, &format!("http://{server}{path}")).await;
        eprintln!("{path}: {answer}");
        assert!(answer.starts_with("error: "), "{path}: {answer}");
        assert!(answer.contains("incomplete body"), "{path}: {answer}");
    }
    // Complete bodies still succeed: a known length, chunks with trailers,
    // or the end of a response without a length.
    for path in ["/whole", "/trailers", "/until-close"] {
        let answer = fetch_from_guest(addr, &format!("http://{server}{path}")).await;
        assert_eq!(answer, "200:0123456789", "{path}");
    }
    // No body at all is a complete (empty) body, not a cut one.
    for (path, want) in [("/empty", "200:"), ("/no-content", "204:")] {
        let answer = fetch_from_guest(addr, &format!("http://{server}{path}")).await;
        assert_eq!(answer, want, "{path}");
    }
    // A body of exactly the limit (4096 here) is whole.
    let exact = fetch_from_guest(addr, &format!("http://{server}/exact")).await;
    assert_eq!(exact, format!("200:{}", "y".repeat(4096)));
    // The limit still keeps the start of a longer body.
    let big = fetch_from_guest(addr, &format!("http://{server}/big")).await;
    assert_eq!(big, format!("200:{}", "y".repeat(4096)));
}

/// A server that reads a request's whole body (its Content-Length), then
/// answers `200 early` and closes at once: so fast that its answer and
/// close can reach the host before the guest's last flush of that body.
async fn prompt_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                let end = loop {
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                while buf.len() - end < len {
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nearly",
                    )
                    .await;
                // Closed at once: the whole body was read, so no reset.
            });
        }
    });
    addr
}

/// When the server's answer and close beat the guest's last flush of the
/// body, the body's stream closes under the guest although the request
/// succeeded: the answer is what it returns, not "sending the body:
/// StreamError::Closed". An agent test flaked on this under load. It is a
/// race, so many requests: under load (the full suite) some lose it.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_that_beats_the_last_flush_is_returned() {
    let server = prompt_server().await;
    let data = tempfile::tempdir().unwrap();
    let addr = start(
        data.path(),
        EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]),
    )
    .await;
    let url = format!("http://{server}/upload");
    let tasks: Vec<_> = (0..200)
        .map(|i| {
            let url = url.clone();
            tokio::spawn(
                async move { fetch_from_guest_sending(addr, &url, 1 + (i % 8) * 1500).await },
            )
        })
        .collect();
    let mut failed = Vec::new();
    for task in tasks {
        let answer = task.await.unwrap();
        if answer != "200:early" {
            failed.push(answer);
        }
    }
    assert!(
        failed.is_empty(),
        "{} of 200: {:?}",
        failed.len(),
        &failed[..failed.len().min(3)]
    );
}

/// A server on the machine's own public address, the metrics listener say,
/// is out of a guest's reach although the address is public, also when it
/// was added while the node runs; `--allow-outbound` opens it. The address
/// is given to the loopback interface of a namespace where this test runs
/// again.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_public_address_of_the_machine_is_refused_unless_allowed() {
    // Built here, where the network is, if it is not yet.
    guests::build_guest("tests/guests/test-actor", "test_actor");
    if !namespace::inside("a_public_address_of_the_machine_is_refused_unless_allowed") {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let node = start(dir.path(), EgressPolicy::default()).await;
    namespace::ip("address add 8.8.8.8/32 dev lo");
    namespace::ip("address add 2606:4700::1111/128 dev lo nodad");
    for (own, urls) in [
        ("8.8.8.8", &["8.8.8.8", "[::ffff:8.8.8.8]"][..]),
        ("2606:4700::1111", &["[2606:4700::1111]"]),
    ] {
        let own: std::net::IpAddr = own.parse().unwrap();
        let listener = TcpListener::bind((own, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let _ = tcp.read(&mut [0; 4096]).await;
                let _ = tcp
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\ninside",
                    )
                    .await;
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let allowed = start(
            dir.path(),
            EgressPolicy::allowing(vec![own.to_string().parse().unwrap()]),
        )
        .await;
        for host in urls {
            let url = format!("http://{host}:{port}/metrics");
            let refused = fetch_from_guest(node, &url).await;
            assert!(refused.contains("Prohibited"), "{url}: {refused}");
            assert_eq!(fetch_from_guest(allowed, &url).await, "200:inside", "{url}");
        }
    }
}
