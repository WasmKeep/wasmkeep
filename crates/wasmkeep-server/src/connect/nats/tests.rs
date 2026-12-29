//! The NATS client without a NATS server: the frame decoder on split and
//! hostile input, the checks made before anything is sent, and a scripted
//! server on the loopback for the session's exchanges.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_wit::wasmkeep::connect::nats::{Header, JetstreamError};

use super::*;
use crate::apps::Connection;
use crate::connect::pool::{AppConnectors, Work};
use crate::connect::{CONNECT_FAILED, ConnectPolicy};

fn pairs(headers: &[Header]) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|h| (h.name.clone(), h.value.clone()))
        .collect()
}

fn h(name: &str, value: &str) -> Header {
    Header {
        name: name.into(),
        value: value.into(),
    }
}

fn message(subject: &str) -> Message {
    Message {
        subject: subject.into(),
        headers: Vec::new(),
        payload: b"hello".to_vec(),
    }
}

/// Every frame of `wire`, decoded as the bytes arrive one at a time: none
/// is whole before its last byte, and each is whole at it.
fn byte_by_byte(wire: &[u8], max: u64) -> Vec<Frame> {
    let mut buf = BytesMut::new();
    let mut frames = Vec::new();
    for b in wire {
        buf.extend_from_slice(&[*b]);
        while let Some(f) = decode(&mut buf, max).unwrap() {
            frames.push(f);
        }
    }
    assert!(buf.is_empty());
    frames
}

#[test]
fn frames_split_anywhere_decode_whole_and_in_order() {
    let wire = b"INFO {\"max_payload\":2048,\"headers\":true}\r\nPING\r\n+OK\r\n\
                 MSG a.b 7 _INBOX.x 5\r\nhe\r\nl\r\n\
                 HMSG a.b 7 18 20\r\nNATS/1.0\r\nK: v\r\n\r\nhi\r\npong\r\n";
    let frames = byte_by_byte(wire, 64);
    assert_eq!(frames.len(), 6, "{frames:?}");
    assert_eq!(
        frames[0],
        Frame::Info(Info {
            max_payload: Some(2048),
            headers: true,
            ..Info::default()
        })
    );
    assert_eq!(frames[1], Frame::Ping);
    assert_eq!(frames[2], Frame::Ok);
    // A payload may hold `\r\n`: its length, not a line end, decides.
    assert_eq!(
        frames[3],
        Frame::Msg {
            subject: "a.b".into(),
            sid: 7,
            headers: None,
            payload: b"he\r\nl".to_vec(),
        }
    );
    let Frame::Msg {
        headers: Some(block),
        payload,
        ..
    } = &frames[4]
    else {
        panic!("{:?}", frames[4]);
    };
    assert_eq!(payload, b"hi");
    let (status, headers) = parse_headers(block, 10).unwrap();
    assert_eq!(
        (status, pairs(&headers)),
        (None, vec![("K".into(), "v".into())])
    );
    // Operations are read in any case.
    assert_eq!(frames[5], Frame::Pong);
}

#[test]
fn a_server_error_loses_its_quotes() {
    let frames = byte_by_byte(b"-ERR 'Permissions Violation for Publish to \"x\"'\r\n", 0);
    assert_eq!(
        frames,
        [Frame::Err(
            "Permissions Violation for Publish to \"x\"".into()
        )]
    );
}

#[test]
fn an_oversized_message_is_refused_before_its_body_arrives() {
    let mut buf = BytesMut::from(&b"MSG a 1 4097\r\n"[..]);
    assert!(matches!(decode(&mut buf, 4096), Err(ReadError::TooLarge)));
    let mut buf = BytesMut::from(&b"HMSG a 1 12 999999999999\r\n"[..]);
    assert!(matches!(decode(&mut buf, 4096), Err(ReadError::TooLarge)));
    // Between calls, and at the handshake, no message is expected at all.
    let mut buf = BytesMut::from(&b"MSG a 1 1\r\n"[..]);
    assert!(matches!(decode(&mut buf, 0), Err(ReadError::TooLarge)));
}

#[test]
fn malformed_frames_are_protocol_errors() {
    for wire in [
        &b"MSG a 1 -5\r\n"[..],
        b"MSG a 1 +5\r\n",
        b"MSG a 1\r\n",
        b"MSG a 1 b c 5\r\n",
        b"HMSG a 1 6 5\r\n",
        b"MSG a 1 2\r\nhiXX",
        b"WHAT\r\n",
        b"INFO not-json\r\n",
        b"INFO [1]\r\n",
        b"\xff\r\n",
    ] {
        let mut buf = BytesMut::from(wire);
        assert!(
            matches!(decode(&mut buf, 64), Err(ReadError::Protocol)),
            "{:?}",
            String::from_utf8_lossy(wire)
        );
    }
    // A control line never ends: refused once it passes the bound, not
    // buffered forever.
    let mut buf = BytesMut::from(&vec![b'A'; MAX_LINE][..]);
    assert!(matches!(decode(&mut buf, 64), Ok(None)));
    buf.extend_from_slice(b"AA");
    assert!(matches!(decode(&mut buf, 64), Err(ReadError::Protocol)));
}

#[test]
fn the_largest_message_comes_from_info_within_the_request_cap() {
    let info = |m: Option<u64>| Info {
        max_payload: m,
        ..Info::default()
    };
    assert_eq!(info(Some(2048)).max_message(), 2048);
    assert_eq!(info(None).max_message(), 1 << 20);
    assert_eq!(info(Some(0)).max_message(), 1 << 20);
    assert_eq!(info(Some(u64::MAX)).max_message(), MAX_REQUEST);
    let parsed = Info::parse(br#"{"max_payload":512,"headers":true,"tls_required":true,"ldm":true,"connect_urls":["10.0.0.9:4222"]}"#).unwrap();
    assert_eq!(parsed.max_message(), 512);
    assert!(parsed.headers && parsed.tls_required && parsed.ldm && !parsed.tls_available);
}

#[test]
fn nats_info_defaults_only_absent_fields() {
    assert_eq!(Info::parse(b"{}"), Some(Info::default()));
    for field in [
        "headers",
        "tls_required",
        "tls_available",
        "ldm",
        "max_payload",
    ] {
        for value in ["null", r#""false""#, "[]"] {
            let json = format!(r#"{{"{field}":{value}}}"#);
            assert_eq!(Info::parse(json.as_bytes()), None, "{json}");
        }
    }
}

#[test]
fn a_reply_status_and_its_headers_are_read_within_the_cap() {
    let (status, headers) = parse_headers(b"NATS/1.0 503\r\n\r\n", 10).unwrap();
    assert_eq!((status, headers.len()), (Some(503), 0));
    let (status, headers) = parse_headers(
        b"NATS/1.0 408 Request Timeout\r\nA: 1\r\nA: 2:3\r\n\r\n",
        10,
    )
    .unwrap();
    assert_eq!(status, Some(408));
    assert_eq!(
        pairs(&headers),
        [("A".into(), "1".into()), ("A".into(), "2:3".into())]
    );
    assert!(matches!(
        parse_headers(b"NATS/1.0\r\nA: 1\r\nB: 2\r\n\r\n", 1),
        Err(ReadError::TooLarge)
    ));
    for bad in [
        &b"NATS/1.0\r\nA: 1\r\n"[..],
        b"HTTP/1.1\r\n\r\n",
        b"NATS/1.0\r\nno colon\r\n\r\n",
        b"NATS/1.0 99999\r\n\r\n",
    ] {
        assert!(
            matches!(parse_headers(bad, 10), Err(ReadError::Protocol)),
            "{bad:?}"
        );
    }
}

#[test]
fn subjects_and_headers_are_checked_before_anything_is_sent() {
    for subject in [
        "",
        "a..b",
        ".a",
        "a.",
        "a b",
        "a\r\nPUB x 1",
        "a\tb",
        "a.*",
        "a.>",
        "$SYS.REQ.SERVER.PING",
        "$JS.API.STREAM.DELETE.orders",
        "$JS.hub.API.STREAM.DELETE.orders",
        "$JS.ACK.orders.c.1.1.1.1.0",
        "$JSC.x",
        "_INBOX.abc",
    ] {
        let call = Call::Request(message(subject));
        assert!(
            matches!(check(&call), Err(Failure::NotAllowed(_))),
            "{subject:?}"
        );
    }
    assert!(matches!(
        check(&Call::Request(message(&"a".repeat(MAX_SUBJECT + 1)))),
        Err(Failure::NotAllowed(_))
    ));
    for ok in [
        "orders",
        "orders.eu.created",
        "$KV.cart.42",
        "é.ok",
        "_inbox.lower",
    ] {
        check(&Call::Request(message(ok))).unwrap_or_else(|e| panic!("{ok}: {e:?}"));
    }
    for (name, value) in [
        ("", "v"),
        ("A B", "v"),
        ("A:B", "v"),
        ("A\r\nB", "v"),
        ("Ä", "v"),
        ("A", "v\r\nInjected: 1"),
        ("A", "v\n"),
        ("A", "v\0"),
    ] {
        let mut m = message("a");
        m.headers.push(h(name, value));
        assert!(
            matches!(check(&Call::Request(m)), Err(Failure::NotAllowed(_))),
            "{name:?}: {value:?}"
        );
    }
    let mut m = message("a");
    m.headers.push(h("Nats-Msg-Id", "order-42\tx"));
    check(&Call::Publish {
        message: m,
        jetstream: true,
    })
    .unwrap();
    // Over the request cap, or with too many headers: nothing sent.
    let mut m = message("a");
    m.payload = vec![0; MAX_REQUEST];
    assert!(matches!(check(&Call::Request(m)), Err(Failure::TooLarge)));
    let mut m = message("a");
    m.headers = vec![h("A", "1"); MAX_HEADERS + 1];
    assert!(matches!(check(&Call::Request(m)), Err(Failure::TooLarge)));
}

#[test]
fn a_header_block_is_written_as_nats_reads_it() {
    let block = header_block(&[h("Nats-Msg-Id", "k1"), h("A", "")]);
    assert_eq!(block, b"NATS/1.0\r\nNats-Msg-Id: k1\r\nA: \r\n\r\n");
    assert_eq!(
        header_block_len(&[h("Nats-Msg-Id", "k1"), h("A", "")]),
        block.len()
    );
    assert!(header_block(&[]).is_empty());
}

#[test]
fn a_stream_answer_is_an_ack_a_refusal_or_an_unknown_outcome() {
    let Ok(Answer::Published(Some(ack))) = ack(br#"{"stream":"ORDERS","seq":7}"#) else {
        panic!();
    };
    assert_eq!(
        (ack.stream.as_str(), ack.sequence, ack.duplicate),
        ("ORDERS", 7, false)
    );
    let Ok(Answer::Published(Some(ack))) =
        ack_of(br#"{"stream":"ORDERS","seq":7,"duplicate":true}"#)
    else {
        panic!();
    };
    assert!(ack.duplicate);
    // As nats-server sends it: the stream named, a sequence of 0.
    assert_eq!(
        ack_of(
            br#"{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 3"},"stream":"S","seq":0}"#
        )
        .unwrap_err(),
        Failure::Jetstream(JetstreamError {
            code: 400,
            err_code: 10071,
            description: "wrong last sequence".into(),
        })
    );
    // #618: the description is the node's, from the `err_code` the stream
    // gave: a compromised server's text (here a credential it holds) never
    // reaches the guest. An unknown code gets a fixed text.
    assert_eq!(
        ack_of(
            br#"{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: pass=s3cr3t-pw"},"stream":"S","seq":0}"#
        )
        .unwrap_err(),
        Failure::Jetstream(JetstreamError {
            code: 400,
            err_code: 10071,
            description: "wrong last sequence".into(),
        })
    );
    assert_eq!(
        ack_of(br#"{"error":{"code":503,"err_code":64999,"description":"pass=s3cr3t-pw"}}"#)
            .unwrap_err(),
        Failure::Jetstream(JetstreamError {
            code: 503,
            err_code: 64999,
            description: "the stream refused the message".into(),
        })
    );
    for garbage in [
        &b"not json"[..],
        b"{}",
        br#"{"stream":"S"}"#,
        br#"{"stream":"S","seq":42,"duplicate":"true"}"#,
        br#"{"stream":"S","seq":42,"duplicate":1}"#,
        br#"{"stream":"S","seq":42,"duplicate":null}"#,
        br#"{"duplicate":true,"error":{"code":400,"err_code":1,"description":"x"}}"#,
        b"[]",
        br#"{"error":null}"#,
        br#"{"error":{}}"#,
        br#"{"error":{"code":400,"description":"x"}}"#,
        br#"{"error":{"code":200,"err_code":1,"description":"x"}}"#,
        br#"{"stream":"S","seq":3,"error":{"code":400,"err_code":1,"description":"x"}}"#,
    ] {
        assert!(
            matches!(ack_of(garbage), Err(Failure::Unknown(_))),
            "{garbage:?}"
        );
    }
}

fn ack_of(payload: &[u8]) -> Result<Answer, Failure> {
    ack(payload)
}

// A scripted server on the loopback.

/// What the scripted server does with a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Answers a `PING` with a `PONG`, a message on a reply subject with
    /// a reply on it (`echo` payload, the request's headers, one more).
    Answer,
    /// Sends a `PING` of its own before its `PONG`, and an `INFO`.
    PingFirst,
    /// Answers a publish with a permissions error, then its `PONG`.
    Refuse,
    /// Answers a request with the no-responders status, as `nats-server`
    /// writes it (`NATS/1.0 503`, the request's subject in `Nats-Subject`).
    NoResponders,
    /// A responder answers a request with a `503` status of its own,
    /// after acting on it: a description and a header of its own.
    ResponderStatus,
    /// A service recorded the operation before sending a bare 503.
    BareStatus,
    /// Replies on the inbox but ignores the following PING.
    NoPong,
    /// Closes the connection on the first bytes of a call.
    Cut,
    /// Refuses `CONNECT` as unauthorized.
    Unauthorized,
    /// Its `INFO` asks for TLS.
    TlsRequired,
    /// Its `INFO` says nothing of headers (before NATS 2.2).
    NoHeaders,
    /// Answers a request with a reply on another subject.
    WrongSubject,
    /// Answers a request with a reply bigger than any cap.
    HugeReply,
    /// Sends an `INFO` of its own in the same write as its `PONG` to
    /// `CONNECT`, as `nats-server` does (`connect_info`).
    InfoAfterPong,
    /// Its `INFO` (in the clear) asks for TLS, then the session runs over
    /// TLS with the test CA's `localhost` certificate.
    Tls,
}

struct Server {
    addr: SocketAddr,
    /// Every line and body each session sent, in order.
    seen: Arc<Mutex<Vec<String>>>,
    /// The subscriptions live on the server, all sessions together, as
    /// of the last line it read (exact while a session waits for a line:
    /// the tests run on one thread).
    live: Arc<AtomicUsize>,
}

async fn server(mode: Mode) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let live = Arc::new(AtomicUsize::new(0));
    let (s, l) = (Arc::clone(&seen), Arc::clone(&live));
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let (s, l) = (Arc::clone(&s), Arc::clone(&l));
            tokio::spawn(async move {
                if mode == Mode::Tls {
                    let _ = tls_session(socket, &s, &l).await;
                } else {
                    let _ = session(socket, mode, &s, &l, true).await;
                }
            });
        }
    });
    Server { addr, seen, live }
}

/// The `INFO` in the clear, then TLS, then the session as [`Mode::Answer`].
async fn tls_session(
    mut socket: TcpStream,
    seen: &Mutex<Vec<String>>,
    live: &AtomicUsize,
) -> std::io::Result<()> {
    use rustls::pki_types::pem::PemObject as _;
    let fixture = |name: &str| {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/support/tls")
            .join(name)
    };
    let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls::pki_types::CertificateDer::pem_file_iter(fixture("localhost.pem"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(fixture("localhost.key")).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    socket
        .write_all(b"INFO {\"headers\":true,\"tls_required\":true}\r\n")
        .await?;
    let tls = tokio_rustls::TlsAcceptor::from(Arc::new(config))
        .accept(socket)
        .await?;
    seen.lock().unwrap().push("TLS".into());
    session(tls, Mode::Answer, seen, live, false).await
}

async fn read_line<S: tokio::io::AsyncRead + Unpin>(
    io: &mut S,
    buf: &mut Vec<u8>,
) -> std::io::Result<String> {
    loop {
        if let Some(i) = buf.windows(2).position(|w| w == b"\r\n") {
            let line = String::from_utf8_lossy(&buf[..i]).into_owned();
            buf.drain(..i + 2);
            return Ok(line);
        }
        let mut chunk = [0u8; 4096];
        let n = io.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn read_body<S: tokio::io::AsyncRead + Unpin>(
    io: &mut S,
    buf: &mut Vec<u8>,
    n: usize,
) -> std::io::Result<Vec<u8>> {
    while buf.len() < n + 2 {
        let mut chunk = [0u8; 4096];
        let got = io.read(&mut chunk).await?;
        if got == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..got]);
    }
    let body = buf[..n].to_vec();
    buf.drain(..n + 2);
    Ok(body)
}

async fn session<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    mut io: S,
    mode: Mode,
    seen: &Mutex<Vec<String>>,
    live: &AtomicUsize,
    send_info: bool,
) -> std::io::Result<()> {
    let info = match mode {
        Mode::TlsRequired => r#"{"headers":true,"tls_required":true,"max_payload":1024}"#,
        Mode::NoHeaders => r#"{"max_payload":1024}"#,
        _ => r#"{"headers":true,"max_payload":1024,"connect_urls":["10.9.9.9:4222"]}"#,
    };
    if send_info {
        io.write_all(format!("INFO {info}\r\n").as_bytes()).await?;
    }
    let mut buf = Vec::new();
    // Subscriptions, as `nats-server` keeps them: sid to subject and the
    // deliveries left before it ends (`UNSUB <sid> <max>`), if any.
    let mut subs: BTreeMap<String, (String, Option<u64>)> = BTreeMap::new();
    let mut connected = false;
    // The session's `CONNECT`, with its credentials: what a compromised
    // server reflects in its errors (`Mode::Refuse`).
    let mut connect_line = String::new();
    loop {
        live.fetch_add(subs.len(), Ordering::SeqCst);
        let line = read_line(&mut io, &mut buf).await?;
        live.fetch_sub(subs.len(), Ordering::SeqCst);
        seen.lock().unwrap().push(line.clone());
        let words: Vec<&str> = line.split(' ').collect();
        match words[0] {
            "CONNECT" => {
                connect_line.clone_from(&line);
                if mode == Mode::Unauthorized {
                    io.write_all(b"-ERR 'Authorization Violation'\r\n").await?;
                    return Ok(());
                }
            }
            "PING" if !connected => {
                connected = true;
                if mode == Mode::InfoAfterPong {
                    io.write_all(b"PONG\r\nINFO {\"headers\":true,\"connect_info\":true} \r\n")
                        .await?;
                } else {
                    io.write_all(b"PONG\r\n").await?;
                }
            }
            "PING" if mode == Mode::NoPong => {}
            "PING" => {
                if mode == Mode::PingFirst {
                    io.write_all(b"PING\r\nINFO {\"headers\":true}\r\n").await?;
                    let pong = read_line(&mut io, &mut buf).await?;
                    seen.lock().unwrap().push(pong.clone());
                    assert_eq!(pong, "PONG");
                }
                io.write_all(b"PONG\r\n").await?;
            }
            "PONG" => {}
            "SUB" => {
                subs.insert(words[2].to_owned(), (words[1].to_owned(), None));
            }
            // `UNSUB <sid>` ends it now; `UNSUB <sid> <max>` after `max`
            // deliveries in all.
            "UNSUB" => match words.get(2) {
                None => {
                    subs.remove(words[1]);
                }
                Some(max) => {
                    if let Some(sub) = subs.get_mut(words[1]) {
                        sub.1 = Some(max.parse().unwrap());
                    }
                }
            },
            "PUB" | "HPUB" => {
                if mode == Mode::Cut {
                    return Ok(());
                }
                let total: usize = words[words.len() - 1].parse().unwrap();
                let header_len: usize = if words[0] == "HPUB" {
                    words[words.len() - 2].parse().unwrap()
                } else {
                    0
                };
                let body = read_body(&mut io, &mut buf, total).await?;
                seen.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&body).into_owned());
                let has_reply = words.len() == if words[0] == "HPUB" { 5 } else { 4 };
                if mode == Mode::Refuse {
                    io.write_all(
                        format!(
                            "-ERR 'Permissions Violation for Publish to \"{}\" ({connect_line})'\r\n",
                            words[1]
                        )
                        .as_bytes(),
                    )
                    .await?;
                    continue;
                }
                if !has_reply {
                    continue;
                }
                let reply = words[2];
                let sid = subs
                    .iter()
                    .find(|(_, (s, _))| s.as_str() == reply)
                    .map(|(sid, _)| sid.clone())
                    .unwrap();
                let out = match mode {
                    Mode::NoResponders => {
                        let block = format!("NATS/1.0 503\r\nNats-Subject: {}\r\n\r\n", words[1]);
                        format!(
                            "HMSG {reply} {sid} {} {}\r\n{block}\r\n",
                            block.len(),
                            block.len()
                        )
                    }
                    Mode::ResponderStatus | Mode::BareStatus => {
                        seen.lock().unwrap().push("order saved".into());
                        let block = if mode == Mode::BareStatus {
                            "NATS/1.0 503\r\n\r\n"
                        } else {
                            "NATS/1.0 503 Busy\r\nX-Done: 1\r\n\r\n"
                        };
                        format!(
                            "HMSG {reply} {sid} {} {}\r\n{block}\r\n",
                            block.len(),
                            block.len()
                        )
                    }
                    Mode::WrongSubject => format!("MSG other {sid} 2\r\nhi\r\n"),
                    Mode::HugeReply => format!("MSG {reply} {sid} 999999999\r\n"),
                    _ => {
                        let headers = String::from_utf8_lossy(&body[..header_len]).into_owned();
                        let block = if headers.is_empty() {
                            "NATS/1.0\r\nServer: scripted\r\n\r\n".to_owned()
                        } else {
                            headers.replace("\r\n\r\n", "\r\nServer: scripted\r\n\r\n")
                        };
                        let payload = &body[header_len..];
                        let mut out = format!(
                            "HMSG {reply} {sid} {} {}\r\n{block}",
                            block.len(),
                            block.len() + payload.len()
                        )
                        .into_bytes();
                        out.extend_from_slice(payload);
                        out.extend_from_slice(b"\r\n");
                        String::from_utf8(out).unwrap()
                    }
                };
                io.write_all(out.as_bytes()).await?;
                // A message delivered counts against the subscription's
                // `max`. The server's own no-responders status is written
                // to the client directly and does not: the subscription
                // stays.
                if mode != Mode::NoResponders {
                    let left = subs.get_mut(&sid).and_then(|sub| sub.1.as_mut());
                    if let Some(left) = left {
                        *left = left.saturating_sub(1);
                        if *left == 0 {
                            subs.remove(&sid);
                        }
                    }
                }
            }
            other => panic!("unexpected {other}"),
        }
    }
}

fn binding() -> Connection {
    Connection {
        kind: "nats".into(),
        pool: 2,
        max_rows: 10,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        signed_size: false,
        conditional_writes: false,
        allow_connection: Vec::new(),
        max_bytes: 4096,
        classes: ["c".to_owned()].into(),
    }
}

fn connectors(addr: SocketAddr, url: &str) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()]),
        BTreeMap::from([("main".to_owned(), url.to_owned())]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding())]));
    c
}

fn plain(addr: SocketAddr) -> String {
    format!("nats://u:p%22w@{addr}")
}

async fn run(c: &AppConnectors, call: Call) -> Result<Answer, Failure> {
    let far = tokio::time::Instant::now() + Duration::from_secs(10);
    match c
        .call("c", far, "main", Work::Nats(call), Some(2_000))
        .await
    {
        Ok(crate::connect::pool::Answer::Nats(a)) => Ok(a),
        Ok(other) => panic!("{other:?}"),
        Err(f) => Err(f),
    }
}

fn publish(subject: &str, jetstream: bool) -> Call {
    Call::Publish {
        message: message(subject),
        jetstream,
    }
}

#[tokio::test]
async fn a_publish_returns_at_the_pong_and_the_connection_is_reused() {
    let s = server(Mode::Answer).await;
    let c = connectors(s.addr, &plain(s.addr));
    assert!(matches!(
        run(&c, publish("orders", false)).await,
        Ok(Answer::Published(None))
    ));
    assert!(matches!(
        run(&c, publish("orders", false)).await,
        Ok(Answer::Published(None))
    ));
    let seen = s.seen.lock().unwrap().clone();
    // One session: CONNECT once, built by a JSON encoder (the password's
    // quote is escaped, no field added), then two messages each with
    // their PING.
    assert_eq!(seen.iter().filter(|l| l.starts_with("CONNECT ")).count(), 1);
    let connect: serde_json::Value =
        serde_json::from_str(seen[0].strip_prefix("CONNECT ").unwrap()).unwrap();
    assert_eq!(connect["user"], "u");
    assert_eq!(connect["pass"], "p\"w");
    assert_eq!(connect["headers"], true);
    assert_eq!(connect["no_responders"], true);
    assert_eq!(connect["verbose"], false);
    assert_eq!(connect["tls_required"], false);
    assert_eq!(
        seen.iter().filter(|l| *l == "PUB orders 5").count(),
        2,
        "{seen:?}"
    );
}

/// `nats-server` follows its `PONG` to `CONNECT` with an `INFO` of its
/// own, in the same write or the next: the session is good either way.
#[tokio::test]
async fn an_info_right_after_the_pong_is_read_as_one() {
    let s = server(Mode::InfoAfterPong).await;
    let c = connectors(s.addr, &plain(s.addr));
    run(&c, publish("orders", false)).await.unwrap();
    run(&c, publish("orders", false)).await.unwrap();
    let seen = s.seen.lock().unwrap().clone();
    assert_eq!(seen.iter().filter(|l| l.starts_with("CONNECT ")).count(), 1);
}

#[tokio::test]
async fn a_token_goes_as_the_auth_token() {
    let s = server(Mode::Answer).await;
    let c = connectors(s.addr, &format!("nats://s3cr3t@{}", s.addr));
    run(&c, publish("orders", false)).await.unwrap();
    let seen = s.seen.lock().unwrap().clone();
    let connect: serde_json::Value =
        serde_json::from_str(seen[0].strip_prefix("CONNECT ").unwrap()).unwrap();
    assert_eq!(connect["auth_token"], "s3cr3t");
    assert!(connect.get("user").is_none() && connect.get("pass").is_none());
}

#[tokio::test]
async fn a_request_waits_for_its_reply_on_its_own_subject() {
    let s = server(Mode::Answer).await;
    let c = connectors(s.addr, &plain(s.addr));
    let mut m = message("svc.echo");
    m.headers.push(h("Trace", "t1"));
    let Ok(Answer::Reply(reply)) = run(&c, Call::Request(m)).await else {
        panic!();
    };
    assert_eq!(reply.payload, b"hello");
    assert_eq!(
        pairs(&reply.headers),
        [
            ("Trace".into(), "t1".into()),
            ("Server".into(), "scripted".into())
        ]
    );
    // A second request on the same connection: a fresh subject and sid.
    let Ok(Answer::Reply(_)) = run(&c, Call::Request(message("svc.echo"))).await else {
        panic!();
    };
    let seen = s.seen.lock().unwrap().clone();
    let subs: Vec<&String> = seen.iter().filter(|l| l.starts_with("SUB ")).collect();
    assert_eq!(subs.len(), 2, "{seen:?}");
    assert_ne!(subs[0].split(' ').nth(1), subs[1].split(' ').nth(1));
    assert!(subs.iter().all(|l| l.starts_with("SUB _INBOX.")));
    // Each subscription ends after one reply, before its message is sent.
    let first = seen.iter().position(|l| l.starts_with("SUB ")).unwrap();
    assert!(seen[first + 1].starts_with("UNSUB ") && seen[first + 1].ends_with(" 1"));
    assert!(seen[first + 2].starts_with("HPUB svc.echo _INBOX."));
}

#[tokio::test]
async fn a_services_bare_503_is_indistinguishable_from_no_responders() {
    let s = server(Mode::BareStatus).await;
    let c = connectors(s.addr, &plain(s.addr));
    assert_eq!(
        run(&c, Call::Request(message("orders"))).await.unwrap_err(),
        Failure::NoResponders
    );
    assert_eq!(
        s.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|s| *s == "order saved")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_reply_survives_a_missing_trailing_pong() {
    let s = server(Mode::NoPong).await;
    let c = connectors(s.addr, &plain(s.addr));
    let work = Work::Nats(Call::Request(message("svc")));
    let end = tokio::time::Instant::now() + Duration::from_millis(300);
    let result = c.call("c", end, "main", work, None).await.unwrap();
    assert!(
        matches!(result, crate::connect::pool::Answer::Nats(Answer::Reply(r)) if r.payload == b"hello")
    );
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
}

#[tokio::test]
async fn a_status_survives_a_blocked_unsubscribe() {
    // One byte in each direction. Read exactly through PING, then stop.
    let (client, mut peer) = tokio::io::duplex(1);
    let addr = "127.0.0.1:4222".parse().unwrap();
    let c = connectors(addr, &plain(addr));
    let work = Work::Nats(Call::Request(message("svc")));
    c.ready_link("c", "main", &work, |_, _| {
        crate::connect::pool::Link::Nats(Conn {
            io: Box::new(client),
            buf: BytesMut::new(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            max_message: 4096,
            sid: 0,
            owed_pongs: 0,
            spoiled: false,
            unsubscribe: false,
            pending_pong: false,
        })
    })
    .await;
    let server = tokio::spawn(async move {
        let mut data = Vec::new();
        while !data.ends_with(b"PING\r\n") {
            data.push(peer.read_u8().await.unwrap());
        }
        let inbox = std::str::from_utf8(&data)
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap();
        let block = "NATS/1.0 503\r\n\r\n";
        let n = block.len();
        peer.write_all(format!("PONG\r\nHMSG {inbox} 1 {n} {n}\r\n{block}\r\n").as_bytes())
            .await
            .unwrap();
        peer
    });
    let end = tokio::time::Instant::now() + Duration::from_millis(300);
    let result = c.call("c", end, "main", work, None).await;
    let _peer = server.await.unwrap();
    assert_eq!(result.unwrap_err(), Failure::NoResponders);
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
}

#[tokio::test]
async fn nobody_listening_is_no_responders() {
    let s = server(Mode::NoResponders).await;
    let c = connectors(s.addr, &plain(s.addr));
    assert_eq!(
        run(&c, Call::Request(message("svc"))).await.unwrap_err(),
        Failure::NoResponders
    );
    // A publish that asks for a stream's acknowledgement, with no stream.
    assert_eq!(
        run(&c, publish("orders", true)).await.unwrap_err(),
        Failure::NoResponders
    );
}

/// #619: a responder's decorated `503` (it acted on the request, then answered
/// that status) is not the server's "no responders": the request may have
/// run, so it is `unknown-outcome`, never safe to retry.
#[tokio::test]
async fn a_responders_own_503_is_not_no_responders() {
    let s = server(Mode::ResponderStatus).await;
    let c = connectors(s.addr, &plain(s.addr));
    let e = run(&c, Call::Request(message("svc"))).await.unwrap_err();
    assert!(
        matches!(&e, Failure::Unknown(m) if m.contains("503")),
        "{e:?}"
    );
}

#[test]
fn only_the_servers_503_format_reads_as_no_responders() {
    let reads = |block: &str, payload: &[u8]| {
        let (status, headers) = parse_headers(block.as_bytes(), 16).unwrap();
        servers_no_responders(status, block.as_bytes(), &headers, payload)
    };
    // As `nats-server` writes it, and as servers before `Nats-Subject`.
    assert!(reads("NATS/1.0 503\r\nNats-Subject: svc.a\r\n\r\n", b""));
    assert!(reads("NATS/1.0 503\r\n\r\n", b""));
    // A description, another header, another subject, a body: a
    // responder's.
    assert!(!reads("NATS/1.0 503 Busy\r\n\r\n", b""));
    assert!(!reads("NATS/1.0 503\r\nX-Done: 1\r\n\r\n", b""));
    assert!(!reads(
        "NATS/1.0 503\r\nNats-Subject: svc.a\r\nX-Done: 1\r\n\r\n",
        b""
    ));
    // Mapped by the account: the subject the server names is not the
    // request's.
    assert!(reads("NATS/1.0 503\r\nNats-Subject: svc.b\r\n\r\n", b""));
    assert!(!reads("NATS/1.0 408\r\n\r\n", b""));
    assert!(!reads("NATS/1.0 503\r\n\r\n", b"x"));
}

/// The server's no-responders status does not count against the
/// `UNSUB <sid> 1` a request's inbox was made with: the client ends the
/// subscription itself, or each such request on a pooled connection would
/// leave one behind (issue 666).
#[tokio::test]
async fn no_responders_leaves_no_subscription_on_the_pooled_connection() {
    let s = server(Mode::NoResponders).await;
    let c = connectors(s.addr, &plain(s.addr));
    run(&c, publish("orders", false)).await.unwrap();
    let baseline = s.live.load(Ordering::SeqCst);
    for _ in 0..20 {
        assert_eq!(
            run(&c, Call::Request(message("svc"))).await.unwrap_err(),
            Failure::NoResponders
        );
        assert_eq!(
            run(&c, publish("orders", true)).await.unwrap_err(),
            Failure::NoResponders
        );
    }
    // A publish returns at its `PONG`: the server has read every line
    // before it.
    run(&c, publish("orders", false)).await.unwrap();
    let seen = s.seen.lock().unwrap().clone();
    assert_eq!(
        s.live.load(Ordering::SeqCst),
        baseline,
        "subscriptions left after 40 no-responders answers"
    );
    // One session, reused throughout, each subscription ended by name.
    assert_eq!(seen.iter().filter(|l| l.starts_with("CONNECT ")).count(), 1);
    assert_eq!(
        seen.iter()
            .filter(|l| l.starts_with("UNSUB ") && l.split(' ').count() == 2)
            .count(),
        40
    );
}

#[tokio::test]
async fn a_permissions_error_is_the_servers_and_the_session_goes_on() {
    // #618: a compromised server reflects the session's `CONNECT`, with
    // the binding's password, in its permissions error. The guest gets a
    // fixed text naming only the subject it sent.
    let s = server(Mode::Refuse).await;
    let c = connectors(s.addr, &format!("nats://u:s3cr3t-pw@{}", s.addr));
    let e = run(&c, publish("orders", false)).await.unwrap_err();
    assert_eq!(
        e,
        Failure::Server("publishing to \"orders\" is refused by the server's permissions".into())
    );
    assert!(!format!("{e:?}").contains("s3cr3t-pw"));
    // Read through to its PONG: the next call meets nothing of it.
    let e = run(&c, publish("orders", false)).await.unwrap_err();
    assert!(matches!(e, Failure::Server(_)), "{e:?}");
    let seen = s.seen.lock().unwrap().clone();
    assert_eq!(seen.iter().filter(|l| l.starts_with("CONNECT ")).count(), 1);
}

#[tokio::test]
async fn a_server_ping_inside_a_call_is_answered() {
    let s = server(Mode::PingFirst).await;
    let c = connectors(s.addr, &plain(s.addr));
    run(&c, publish("orders", false)).await.unwrap();
    run(&c, publish("orders", false)).await.unwrap();
}

#[tokio::test]
async fn a_publish_cut_after_it_left_is_an_unknown_outcome() {
    let s = server(Mode::Cut).await;
    let c = connectors(s.addr, &plain(s.addr));
    let e = run(&c, publish("orders", false)).await.unwrap_err();
    assert!(matches!(e, Failure::Unknown(_)), "{e:?}");
}

#[tokio::test]
async fn a_reply_on_another_subject_or_over_the_cap_closes_the_connection() {
    let s = server(Mode::WrongSubject).await;
    let c = connectors(s.addr, &plain(s.addr));
    let e = run(&c, Call::Request(message("svc"))).await.unwrap_err();
    assert!(matches!(e, Failure::Unknown(_)), "{e:?}");
    let s = server(Mode::HugeReply).await;
    let c = connectors(s.addr, &plain(s.addr));
    assert_eq!(
        run(&c, Call::Request(message("svc"))).await.unwrap_err(),
        Failure::TooLarge
    );
    // A stream's answer over the caps: the stream may have kept the
    // message, so never "too large" (which says it was not sent).
    let e = run(&c, publish("orders", true)).await.unwrap_err();
    assert!(matches!(e, Failure::Unknown(_)), "{e:?}");
}

#[tokio::test]
async fn a_message_over_the_servers_max_payload_is_not_sent() {
    let s = server(Mode::Answer).await;
    let c = connectors(s.addr, &plain(s.addr));
    let mut m = message("orders");
    // The scripted server's INFO says 1,024 bytes.
    m.payload = vec![b'x'; 1025];
    assert_eq!(
        run(
            &c,
            Call::Publish {
                message: m,
                jetstream: false
            }
        )
        .await
        .unwrap_err(),
        Failure::TooLarge
    );
    let seen = s.seen.lock().unwrap().clone();
    assert!(!seen.iter().any(|l| l.starts_with("PUB")), "{seen:?}");
    // The connection stays good.
    run(&c, publish("orders", false)).await.unwrap();
}

#[tokio::test]
async fn refusals_at_connect_are_one_text_for_the_guest() {
    for (mode, url) in [
        (Mode::Unauthorized, None),
        (Mode::TlsRequired, None),
        (Mode::NoHeaders, None),
        // `tls://` to a server that offers no TLS: nothing of the session
        // is sent in the clear.
        (Mode::Answer, Some("tls")),
    ] {
        let s = server(mode).await;
        let url = match url {
            Some(scheme) => format!("{scheme}://u:p@{}", s.addr),
            None => plain(s.addr),
        };
        let c = connectors(s.addr, &url);
        let e = run(&c, publish("orders", false)).await.unwrap_err();
        assert_eq!(e, Failure::Unavailable(CONNECT_FAILED.into()), "{mode:?}");
        if url.starts_with("tls") {
            let seen = s.seen.lock().unwrap().clone();
            assert!(seen.is_empty(), "{seen:?}");
        }
    }
}

/// `tls://`: the session starts TLS after the server's `INFO`, verified
/// against the URL's host and the trusted roots; another name, or the CA
/// not trusted, and nothing of the session is sent.
#[tokio::test]
async fn tls_starts_after_info_and_is_verified() {
    let s = server(Mode::Tls).await;
    let port = s.addr.port();
    let ca = crate::egress::read_ca_file(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/tls/ca.pem"),
    )
    .unwrap();
    let to_loopback = move |_: &str, _: u16| Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]);
    let with = |host: &str, trusted: bool| {
        let mut policy = ConnectPolicy::allowing(vec![s.addr.to_string().parse().unwrap()])
            .resolving_with(to_loopback);
        if trusted {
            policy = policy.trusting(ca.clone());
        }
        let c = AppConnectors::new(
            crate::metrics::app_labels("t", "a"),
            policy,
            BTreeMap::from([("main".to_owned(), format!("tls://tok@{host}:{port}"))]),
        );
        c.set_bindings(BTreeMap::from([("main".to_owned(), binding())]));
        c
    };
    let Ok(Answer::Reply(reply)) =
        run(&with("localhost", true), Call::Request(message("svc"))).await
    else {
        panic!();
    };
    assert_eq!(reply.payload, b"hello");
    for (host, trusted) in [("db.test", true), ("localhost", false)] {
        assert_eq!(
            run(&with(host, trusted), publish("orders", false))
                .await
                .unwrap_err(),
            Failure::Unavailable(CONNECT_FAILED.into()),
            "{host} {trusted}"
        );
    }
    let seen = s.seen.lock().unwrap().clone();
    assert_eq!(seen.iter().filter(|l| *l == "TLS").count(), 1, "{seen:?}");
    let connect: serde_json::Value = serde_json::from_str(
        seen.iter()
            .find_map(|l| l.strip_prefix("CONNECT "))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(connect["tls_required"], true);
}

/// #627: the node's policy admits both servers of the URL, the binding's
/// own `allow-connection` only the second. The first never receives a
/// connection, so never the credentials; a binding whose URL names it
/// alone answers `not-allowed` naming the binding and the key.
#[tokio::test]
async fn a_server_outside_the_bindings_allow_connection_never_gets_its_credentials() {
    let outside = server(Mode::Answer).await;
    let inside = server(Mode::Answer).await;
    let scope: crate::apps::AllowConnection = format!("[127.0.0.1/32]:{}", inside.addr.port())
        .parse()
        .unwrap();
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]),
        BTreeMap::from([
            (
                "main".to_owned(),
                format!("nats://u:pw@{},{}", outside.addr, inside.addr),
            ),
            ("far".to_owned(), format!("nats://u:pw@{}", outside.addr)),
        ]),
    );
    let scoped = Connection {
        allow_connection: vec![scope],
        ..binding()
    };
    c.set_bindings(BTreeMap::from([
        ("main".to_owned(), scoped.clone()),
        ("far".to_owned(), scoped),
    ]));
    run(&c, publish("orders", false)).await.unwrap();
    assert!(!inside.seen.lock().unwrap().is_empty());
    // Twice: the second inside the connect backoff answers the same.
    for _ in 0..2 {
        let far = tokio::time::Instant::now() + Duration::from_secs(10);
        let e = c
            .call(
                "c",
                far,
                "far",
                Work::Nats(publish("orders", false)),
                Some(2_000),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Failure::NotAllowed(t) if t.contains("connection far") && t.contains("allow-connection")),
            "{e:?}"
        );
    }
    assert!(
        outside.seen.lock().unwrap().is_empty(),
        "a server outside the binding was sent something"
    );
}

#[tokio::test]
async fn an_address_outside_the_policy_is_never_connected_to() {
    let s = server(Mode::Answer).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        ConnectPolicy::allowing(Vec::new()),
        BTreeMap::from([("main".to_owned(), plain(s.addr))]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding())]));
    let e = run(&c, publish("orders", false)).await.unwrap_err();
    assert_eq!(e, Failure::Unavailable(CONNECT_FAILED.into()));
    assert!(s.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_cluster_list_goes_to_the_next_server() {
    // The first host of the list does not answer; the second does.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = closed.local_addr().unwrap();
    drop(closed);
    let s = server(Mode::Answer).await;
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "a"),
        ConnectPolicy::allowing(vec![
            dead.to_string().parse().unwrap(),
            s.addr.to_string().parse().unwrap(),
        ]),
        BTreeMap::from([("main".to_owned(), format!("nats://{dead},{}", s.addr))]),
    );
    c.set_bindings(BTreeMap::from([("main".to_owned(), binding())]));
    run(&c, publish("orders", false)).await.unwrap();
}
