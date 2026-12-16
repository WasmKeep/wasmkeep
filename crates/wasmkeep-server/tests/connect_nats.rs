//! The NATS connector (ADR 0032) against a real `nats-server`: an actor
//! publishes and requests through a binding, and the policy and the
//! failure list hold.
//!
//! Gated on `WASMKEEP_TEST_NATS_URL` (a server with JetStream, and a user
//! and password: `scripts/connect-suites.sh` starts one in a container):
//! each test passes without doing anything when it is not set. The server
//! is reached over plain TCP on the loopback, so the node gets
//! `--allow-connection` for its address. The test itself speaks a little
//! NATS ([`Raw`]) to answer requests, read what was published and create
//! streams, which the node refuses to guests.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::Connection;
use wasmkeep_server::connect::{AllowConnection, ConnectPolicy};
use wasmkeep_server::{ActorConfig, ActorService, EgressPolicy};

#[path = "support/guests.rs"]
mod guests;

/// The server's URL, naming the address it answers on, and that address;
/// `None` when the suite is not configured.
fn server() -> Option<(String, SocketAddr)> {
    let url = std::env::var("WASMKEEP_TEST_NATS_URL")
        .ok()
        .filter(|u| !u.is_empty())?;
    let (scheme, rest) = url.split_once("://").unwrap();
    let (user, host_port) = match rest.rsplit_once('@') {
        Some((u, h)) => (format!("{u}@"), h.trim_end_matches('/')),
        None => (String::new(), rest.trim_end_matches('/')),
    };
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(host_port)
        .unwrap()
        .collect();
    let addr = addrs
        .iter()
        .copied()
        .find(|a| std::net::TcpStream::connect_timeout(a, Duration::from_secs(2)).is_ok())
        .unwrap_or(addrs[0]);
    Some((format!("{scheme}://{user}{addr}"), addr))
}

macro_rules! server_or_skip {
    () => {
        match server() {
            Some(s) => s,
            None => {
                eprintln!("WASMKEEP_TEST_NATS_URL is not set: skipped");
                return;
            }
        }
    };
}

/// A name of this test's own (a subject token, a stream), so tests sharing
/// the server do not meet.
fn unique(prefix: &str) -> String {
    format!(
        "{prefix}{}x{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    )
}

fn connection(pool: u32, max_bytes: u64) -> Connection {
    Connection {
        kind: "nats".into(),
        pool,
        max_rows: 100,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes,
        classes: BTreeSet::from(["n".to_owned()]),
    }
}

struct Node {
    addr: SocketAddr,
    service: ActorService,
}

struct Setup {
    url: String,
    connection: Connection,
    allow: Vec<AllowConnection>,
    egress: EgressPolicy,
}

impl Setup {
    fn new(url: &str, at: SocketAddr) -> Self {
        Self {
            url: url.to_owned(),
            connection: connection(2, 65_536),
            allow: vec![at.to_string().parse().unwrap()],
            egress: EgressPolicy::default(),
        }
    }

    async fn start(self, data: &Path) -> Node {
        let wasm = guests::build_guest("tests/guests/nats-actor", "nats_actor");
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 32,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let component = runtime.compile(&wasm).unwrap();
        let mut config = ActorConfig::new(data);
        config.app = "shop".to_owned();
        config.wall_per_event = Duration::from_secs(30);
        config.egress = self.egress;
        config.connect = ConnectPolicy::allowing(self.allow);
        config.connection_urls = BTreeMap::from([("main".to_owned(), self.url)]);
        config.connections = BTreeMap::from([("main".to_owned(), self.connection)]);
        let service =
            ActorService::new(runtime, config, vec![("n".into(), component, wasm)]).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        std::mem::forget(stop);
        tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
            let _ = stopped.await;
        }));
        Node { addr, service }
    }
}

/// POSTs `body` to `/actor/n/ACTOR/ROUTE`; the answer's body.
async fn post(node: &Node, route: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(node.addr).await.unwrap();
    let req = format!(
        "POST /actor/n/a/{route} HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut out = String::new();
        let mut rest = body;
        while let Some((size, after)) = rest.split_once("\r\n") {
            let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
            if n == 0 {
                break;
            }
            out.push_str(&after[..n.min(after.len())]);
            rest = after.get(n + 2..).unwrap_or("");
        }
        out
    } else {
        body.to_owned()
    };
    body.trim_end().to_owned()
}

/// A message the test's own client read.
#[derive(Debug)]
struct Msg {
    subject: String,
    reply: Option<String>,
    headers: String,
    payload: Vec<u8>,
}

/// The test's own NATS client: enough to subscribe, publish and read.
struct Raw {
    io: TcpStream,
    buf: Vec<u8>,
}

impl Raw {
    async fn connect(url: &str, at: SocketAddr) -> Self {
        let rest = url.split_once("://").unwrap().1;
        let (user, pass) = rest
            .rsplit_once('@')
            .and_then(|(u, _)| u.split_once(':'))
            .unwrap_or(("", ""));
        let mut raw = Self {
            io: TcpStream::connect(at).await.unwrap(),
            buf: Vec::new(),
        };
        assert!(raw.line().await.starts_with("INFO "));
        let connect = serde_json::json!({
            "verbose": false, "pedantic": false, "headers": true, "no_responders": true,
            "user": user, "pass": pass,
        });
        raw.send(format!("CONNECT {connect}\r\nPING\r\n").as_bytes())
            .await;
        raw.until_pong().await;
        raw
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.io.write_all(bytes).await.unwrap();
    }

    async fn line(&mut self) -> String {
        loop {
            if let Some(i) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8_lossy(&self.buf[..i]).into_owned();
                self.buf.drain(..i + 2);
                return line;
            }
            let mut chunk = [0u8; 8192];
            let n = self.io.read(&mut chunk).await.unwrap();
            assert!(n > 0, "the server closed the test's connection");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    async fn body(&mut self, n: usize) -> Vec<u8> {
        while self.buf.len() < n + 2 {
            let mut chunk = [0u8; 8192];
            let got = self.io.read(&mut chunk).await.unwrap();
            assert!(got > 0);
            self.buf.extend_from_slice(&chunk[..got]);
        }
        let body = self.buf[..n].to_vec();
        self.buf.drain(..n + 2);
        body
    }

    async fn until_pong(&mut self) {
        loop {
            match self.line().await.as_str() {
                "PONG" => return,
                "PING" => self.send(b"PONG\r\n").await,
                l if l.starts_with("-ERR") => panic!("{l}"),
                _ => {}
            }
        }
    }

    /// Subscribes, and waits until the server has the subscription.
    async fn sub(&mut self, subject: &str, sid: u32) {
        self.send(format!("SUB {subject} {sid}\r\nPING\r\n").as_bytes())
            .await;
        self.until_pong().await;
    }

    /// The next message on any subscription, within `wait`.
    async fn next(&mut self, wait: Duration) -> Option<Msg> {
        tokio::time::timeout(wait, async {
            loop {
                let line = self.line().await;
                let w: Vec<&str> = line.split(' ').collect();
                match w[0] {
                    "PING" => self.send(b"PONG\r\n").await,
                    "MSG" => {
                        let n: usize = w[w.len() - 1].parse().unwrap();
                        let reply = (w.len() == 5).then(|| w[3].to_owned());
                        let payload = self.body(n).await;
                        return Msg {
                            subject: w[1].to_owned(),
                            reply,
                            headers: String::new(),
                            payload,
                        };
                    }
                    "HMSG" => {
                        let total: usize = w[w.len() - 1].parse().unwrap();
                        let hdr: usize = w[w.len() - 2].parse().unwrap();
                        let reply = (w.len() == 6).then(|| w[3].to_owned());
                        let body = self.body(total).await;
                        return Msg {
                            subject: w[1].to_owned(),
                            reply,
                            headers: String::from_utf8_lossy(&body[..hdr]).into_owned(),
                            payload: body[hdr..].to_vec(),
                        };
                    }
                    _ => {}
                }
            }
        })
        .await
        .ok()
    }

    /// A request of the test's own (the JetStream API), and its reply.
    async fn request(&mut self, subject: &str, payload: &str) -> String {
        let inbox = format!("_INBOX.{}", unique("t"));
        self.sub(&inbox, 900).await;
        self.send(format!("PUB {subject} {inbox} {}\r\n{payload}\r\n", payload.len()).as_bytes())
            .await;
        let msg = self.next(Duration::from_secs(5)).await.unwrap();
        self.send(b"UNSUB 900\r\n").await;
        String::from_utf8(msg.payload).unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_publish_reaches_a_subscriber_with_its_headers() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, at).start(dir.path()).await;
    let subject = unique("ev");
    let mut raw = Raw::connect(&url, at).await;
    raw.sub(&format!("{subject}.>"), 1).await;
    let got = post(
        &node,
        &format!("publish?s={subject}.created&h=Trace:t1&h=Trace:t2"),
        "hello",
    )
    .await;
    assert_eq!(got, "published");
    let msg = raw.next(Duration::from_secs(5)).await.unwrap();
    assert_eq!(msg.subject, format!("{subject}.created"));
    assert_eq!(msg.payload, b"hello");
    assert!(msg.reply.is_none());
    assert!(
        msg.headers.starts_with("NATS/1.0\r\n")
            && msg.headers.contains("Trace: t1\r\n")
            && msg.headers.contains("Trace: t2\r\n"),
        "{:?}",
        msg.headers
    );
    // A second publish reuses the session: still one message each.
    assert_eq!(
        post(&node, &format!("publish?s={subject}.b"), "2").await,
        "published"
    );
    assert_eq!(
        raw.next(Duration::from_secs(5)).await.unwrap().payload,
        b"2"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_gets_the_first_reply_or_no_responders_or_a_timeout() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, at).start(dir.path()).await;
    let subject = unique("svc");
    let mut responder = Raw::connect(&url, at).await;
    responder.sub(&format!("{subject}.echo"), 1).await;
    let serve = tokio::spawn(async move {
        let msg = responder.next(Duration::from_secs(10)).await.unwrap();
        let reply = msg.reply.clone().unwrap();
        // The node's reply subject is an inbox of its own.
        assert!(reply.starts_with("_INBOX."), "{reply}");
        let block = "NATS/1.0\r\nPrice: 4.20\r\n\r\n";
        let body = format!("echo {}", String::from_utf8_lossy(&msg.payload));
        responder
            .send(
                format!(
                    "HPUB {reply} {} {}\r\n{block}{body}\r\n",
                    block.len(),
                    block.len() + body.len()
                )
                .as_bytes(),
            )
            .await;
        // A second reply to the same request is never read by the node.
        responder
            .send(format!("PUB {reply} 5\r\nlater\r\n").as_bytes())
            .await;
        responder.send(b"PING\r\n").await;
        responder.until_pong().await;
        responder
    });
    let got = post(&node, &format!("request?s={subject}.echo"), "tea").await;
    assert_eq!(got, "reply echo tea Price=4.20");
    let mut responder = serve.await.unwrap();
    // The session goes on: the late reply did not reach it.
    assert_eq!(
        post(&node, &format!("publish?s={subject}.after"), "x").await,
        "published"
    );
    let nobody = post(&node, &format!("request?s={subject}.nobody"), "x").await;
    assert_eq!(nobody, "error: NoResponders");
    // Someone listens and never answers: a timeout.
    responder.sub(&format!("{subject}.slow"), 2).await;
    let slow = post(&node, &format!("request?s={subject}.slow&ms=300"), "x").await;
    assert_eq!(slow, "error: Timeout");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_acknowledges_once_per_message_id_and_refuses_a_wrong_sequence() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, at).start(dir.path()).await;
    let name = unique("S");
    let subject = unique("js");
    let mut raw = Raw::connect(&url, at).await;
    let created = raw
        .request(
            &format!("$JS.API.STREAM.CREATE.{name}"),
            &serde_json::json!({
                "name": name, "subjects": [format!("{subject}.>")],
                "storage": "memory", "duplicate_window": 60_000_000_000_u64,
            })
            .to_string(),
        )
        .await;
    assert!(!created.contains("\"error\""), "{created}");
    let first = post(
        &node,
        &format!("stream?s={subject}.a&h=Nats-Msg-Id:k1"),
        "1",
    )
    .await;
    assert_eq!(first, format!("ack {name} 1"));
    // Sent again with its key: kept once.
    let again = post(
        &node,
        &format!("stream?s={subject}.a&h=Nats-Msg-Id:k1"),
        "1",
    )
    .await;
    assert_eq!(again, format!("ack {name} 1 duplicate"));
    let second = post(
        &node,
        &format!("stream?s={subject}.a&h=Nats-Msg-Id:k2"),
        "2",
    )
    .await;
    assert_eq!(second, format!("ack {name} 2"));
    // Optimistic concurrency: the stream refuses, and keeps nothing.
    let wrong = post(
        &node,
        &format!("stream?s={subject}.a&h=Nats-Expected-Last-Sequence:1"),
        "3",
    )
    .await;
    assert!(
        wrong.starts_with("error: Jetstream(JetstreamError { code: 400, err-code: 10071")
            || wrong.starts_with("error: Jetstream(JetstreamError { code: 400, err_code: 10071"),
        "{wrong}"
    );
    // No stream holds the subject: nobody answers.
    let none = post(&node, &format!("stream?s={}.a", unique("nostream")), "x").await;
    assert_eq!(none, "error: NoResponders");
    // A plain publish to the stream's subject returns at the server's PONG.
    assert_eq!(
        post(&node, &format!("publish?s={subject}.b"), "4").await,
        "published"
    );
    raw.request(&format!("$JS.API.STREAM.DELETE.{name}"), "")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn subjects_of_the_server_and_oversized_messages_send_nothing() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let node = Setup::new(&url, at).start(dir.path()).await;
    for subject in [
        "$SYS.REQ.SERVER.PING",
        "$JS.API.STREAM.LIST",
        "_INBOX.abc",
        "a.%2A",
        "a.%3E",
        "a..b",
    ] {
        let e = post(&node, &format!("request?s={subject}"), "x").await;
        assert!(e.starts_with("error: NotAllowed("), "{subject}: {e}");
    }
    let e = post(&node, "publish?s=a&h=Bad%0D%0AName:x", "x").await;
    assert!(e.starts_with("error: NotAllowed("), "{e}");
    // Over the server's max_payload (1 MiB by default): nothing sent.
    let e = post(&node, "publish?s=big&size=1048577", "").await;
    assert_eq!(e, "error: TooLarge { may_have_been_sent: false }");
    assert_eq!(
        post(&node, "publish?s=small&size=1024", "").await,
        "published"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_over_the_bindings_cap_is_too_large() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url, at);
    setup.connection = connection(2, 1024);
    let node = setup.start(dir.path()).await;
    let subject = unique("big");
    let mut responder = Raw::connect(&url, at).await;
    responder.sub(&subject, 1).await;
    let serve = tokio::spawn(async move {
        let msg = responder.next(Duration::from_secs(10)).await.unwrap();
        let body = "y".repeat(4096);
        responder
            .send(format!("PUB {} 4096\r\n{body}\r\n", msg.reply.unwrap()).as_bytes())
            .await;
        responder.send(b"PING\r\n").await;
        responder.until_pong().await;
    });
    let e = post(&node, &format!("request?s={subject}"), "x").await;
    assert_eq!(e, "error: TooLarge { may_have_been_sent: true }");
    serve.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_address_needs_allow_connection_and_allow_outbound_never_opens_it() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url, at);
    setup.allow = Vec::new();
    setup.egress = EgressPolicy::allowing(vec![at.ip().to_string().parse().unwrap()]);
    let closed = setup.start(dir.path()).await;
    let e = post(&closed, "publish?s=a", "x").await;
    assert_eq!(
        e,
        "error: Unavailable(\"the connection could not be opened\")"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut setup = Setup::new(&url, at);
    setup.allow = vec![
        format!("{}:{}", at.ip(), at.port().wrapping_add(1))
            .parse()
            .unwrap(),
    ];
    let other_port = setup.start(dir.path()).await;
    let e = post(&other_port, "publish?s=a", "x").await;
    assert!(e.contains("Unavailable"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_list_reaches_the_server_that_answers() {
    let (url, at) = server_or_skip!();
    let dir = tempfile::tempdir().unwrap();
    // A closed port first, then the server: both allowed, the second
    // answers.
    let dead = {
        let l = std::net::TcpListener::bind((at.ip(), 0)).unwrap();
        l.local_addr().unwrap()
    };
    let listed = url.replacen(&at.to_string(), &format!("{dead},{at}"), 1);
    let mut setup = Setup::new(&listed, at);
    setup.allow.push(dead.to_string().parse().unwrap());
    let node = setup.start(dir.path()).await;
    assert_eq!(post(&node, "publish?s=a", "x").await, "published");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_credentials_are_in_no_answer_or_metric() {
    let (url, at) = server_or_skip!();
    let rest = url.split_once("://").unwrap().1;
    let Some((userinfo, _)) = rest.rsplit_once('@') else {
        eprintln!("WASMKEEP_TEST_NATS_URL names no user: skipped");
        return;
    };
    let (user, password) = userinfo.split_once(':').unwrap();
    let dir = tempfile::tempdir().unwrap();
    let wrong = url.replacen(&format!(":{password}@"), ":k2wrongpassword@", 1);
    let node = Setup::new(&wrong, at).start(dir.path()).await;
    let e = post(&node, "publish?s=a", "x").await;
    assert_eq!(
        e,
        "error: Unavailable(\"the connection could not be opened\")"
    );
    let ok_dir = tempfile::tempdir().unwrap();
    let ok = Setup::new(&url, at).start(ok_dir.path()).await;
    let fine = post(&ok, "publish?s=a", "x").await;
    assert_eq!(fine, "published");
    let metrics = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    for secret in ["k2wrongpassword", password, user] {
        assert!(!e.contains(secret), "{secret} in {e}");
        assert!(!metrics.contains(secret), "{secret} in the metrics");
        assert!(!format!("{:?}", node.service).contains(secret));
    }
    assert!(metrics.contains("outcome=\"auth\""), "the cause is counted");
}
