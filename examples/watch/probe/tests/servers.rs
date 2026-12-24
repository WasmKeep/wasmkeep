//! Every kind of check against a server of the test's own, good and bad.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, UdpSocket};
use watch_checks::{Check, Kind, List, Outcome};
use watch_probe::Trouble;
use watch_probe::net::{Policy, Tls};
use watch_probe::{dns, round};

fn check(json: serde_json::Value) -> Check {
    let mut json = json;
    json["id"] = "it".into();
    json["name"] = "It".into();
    let list = serde_json::json!({ "checks": [json] }).to_string();
    List::parse(list.as_bytes()).unwrap().checks.remove(0)
}

fn policy(ports: &[u16]) -> Policy {
    use Kind as K;
    Policy {
        kinds: vec![
            K::Http,
            K::Tls,
            K::Tcp,
            K::Ssh,
            K::Smtp,
            K::Imap,
            K::Pop3,
            K::Ping,
            K::Dns,
            K::DnsSerial,
        ],
        ports: ports.to_vec(),
        allow_private: true,
    }
}

/// Runs one check against loopback; `ports` are those it may use.
async fn run(json: serde_json::Value, ports: &[u16], tls: &Tls) -> Outcome {
    round::one(&check(json), &policy(ports), tls).await
}

/// A certificate authority, and TLS that trusts it.
struct Authority {
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    tls: Tls,
}

fn authority() -> Authority {
    let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Authority {
        issuer: rcgen::Issuer::new(params, key),
        tls: Tls::trusting(vec![cert.der().clone()]).unwrap(),
    }
}

impl Authority {
    /// A server's certificate for `name`, until `year` begins.
    fn server(&self, name: &str, year: i32) -> tokio_rustls::TlsAcceptor {
        let mut params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2015, 1, 1);
        params.not_after = rcgen::date_time_ymd(year, 1, 1);
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
        tokio_rustls::TlsAcceptor::from(Arc::new(config))
    }
}

/// A web server that answers by path. Counts the requests.
async fn web(tls: Option<tokio_rustls::TlsAcceptor>) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let (tls, seen) = (tls.clone(), Arc::clone(&seen));
            tokio::spawn(async move {
                if let Some(tls) = tls {
                    if let Ok(stream) = tls.accept(tcp).await {
                        page(stream, &seen).await;
                    }
                } else {
                    page(tcp, &seen).await;
                }
            });
        }
    });
    (address, count)
}

async fn page<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    stream: S,
    seen: &AtomicUsize,
) {
    let mut stream = BufReader::new(stream);
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        if stream.read_line(&mut head).await.unwrap_or(0) == 0 {
            return;
        }
    }
    seen.fetch_add(1, Ordering::SeqCst);
    assert!(
        head.to_ascii_lowercase()
            .contains("\r\nuser-agent: wasmkeep-watch/"),
        "{head}"
    );
    let path = head.split(' ').nth(1).unwrap();
    let (status, more, body) = match path {
        "/slow" => {
            tokio::time::sleep(Duration::from_secs(20)).await;
            return;
        }
        "/broken" => (500, String::new(), "no"),
        "/moved" => (301, "Location: /\r\n".to_owned(), ""),
        "/circle" => (302, "Location: /circle\r\n".to_owned(), ""),
        "/ssh" => (302, "Location: http://127.0.0.1:22/\r\n".to_owned(), ""),
        "/health" => (200, String::new(), r#"{"status":"pass"}"#),
        _ => (200, String::new(), "welcome"),
    };
    let answer = format!(
        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n{more}\r\n{body}",
        body.len()
    );
    let _ = stream.get_mut().write_all(answer.as_bytes()).await;
    let _ = stream.get_mut().shutdown().await;
}

#[tokio::test]
async fn web_checks() {
    let tls = Tls::new(None).unwrap();
    let (address, count) = web(None).await;
    let port = address.port();
    let url = |path: &str| format!("http://{address}{path}");
    let go = |more: serde_json::Value, path: &str| {
        let mut json = serde_json::json!({"kind": "http", "url": url(path), "timeout_s": 1});
        for (k, v) in more.as_object().unwrap() {
            json[k] = v.clone();
        }
        let tls = tls.clone();
        async move { run(json, &[port], &tls).await }
    };
    let none = || serde_json::json!({});
    let up = go(none(), "/").await;
    assert_eq!((up.ok, up.detail.as_str()), (Some(true), "HTTP 200"));
    assert_eq!(count.load(Ordering::SeqCst), 1, "one request a check");

    let slow = go(none(), "/slow").await;
    assert_eq!(slow.ok, Some(false));
    assert_eq!(slow.detail, "no answer in 1 s");
    let broken = go(none(), "/broken").await;
    assert_eq!(
        (broken.ok, broken.detail.as_str()),
        (Some(false), "HTTP 500")
    );
    assert_eq!(
        go(serde_json::json!({"accept": ["500"]}), "/broken")
            .await
            .ok,
        Some(true)
    );

    // Redirects: followed, or the answer itself, and never without end.
    assert_eq!(go(none(), "/moved").await.ok, Some(true));
    let stay = serde_json::json!({"redirects": 0, "accept": ["300-399"]});
    assert_eq!(go(stay, "/moved").await.detail, "HTTP 301");
    let before = count.load(Ordering::SeqCst);
    let circle = go(serde_json::json!({"redirects": 2}), "/circle").await;
    assert_eq!(circle.detail, "too many redirects");
    assert_eq!(count.load(Ordering::SeqCst) - before, 3);

    assert_eq!(
        go(serde_json::json!({"contains": "welcome"}), "/").await.ok,
        Some(true)
    );
    assert_eq!(
        go(serde_json::json!({"contains": "goodbye"}), "/").await.ok,
        Some(false)
    );
    let pass = |v: &str| serde_json::json!({"json": {"at": "/status", "equals": v}});
    assert_eq!(go(pass("pass"), "/health").await.ok, Some(true));
    assert_eq!(go(pass("fail"), "/health").await.ok, Some(false));

    // Something that must not answer.
    let answers = go(serde_json::json!({"invert": true}), "/").await;
    assert_eq!(answers.ok, Some(false));
    assert!(answers.detail.contains("should not"));

    // Nobody listens.
    let dead = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let json = serde_json::json!({"kind": "http", "url": format!("http://{dead}/")});
    let refused = run(json, &[dead.port()], &tls).await;
    assert_eq!(
        (refused.ok, refused.detail.as_str()),
        (Some(false), "connection refused")
    );
}

#[tokio::test]
async fn the_probe_goes_only_where_its_own_file_allows() {
    let tls = Tls::new(None).unwrap();
    let (address, count) = web(None).await;
    let json = |path: &str| {
        check(serde_json::json!({"kind": "http", "url": format!("http://{address}{path}")}))
    };
    let refused = |o: Outcome, says: &str| {
        // Not made is not down: nothing is known about the target.
        assert_eq!(o.ok, None, "{o:?}");
        assert!(o.detail.contains(says), "{o:?}");
    };
    let mut public = policy(&[address.port(), 80]);
    public.allow_private = false;
    refused(
        round::one(&json("/"), &public, &tls).await,
        "private address",
    );
    refused(
        round::one(&json("/"), &policy(&[443]), &tls).await,
        "may not use port",
    );
    let mut no_web = policy(&[address.port()]);
    no_web.kinds.retain(|k| *k != Kind::Http);
    refused(round::one(&json("/"), &no_web, &tls).await, "kind of check");
    assert_eq!(count.load(Ordering::SeqCst), 0, "nothing was sent");
    // A redirect is held to the same rules.
    refused(
        round::one(&json("/ssh"), &policy(&[address.port()]), &tls).await,
        "may not use port 22",
    );
    // To a private address: `localhost` is allowed here, so the rule itself.
    let e = watch_probe::net::resolve("10.0.0.1", 80, &public)
        .await
        .unwrap_err();
    assert!(matches!(e, Trouble::Unable(_)));
}

#[tokio::test]
async fn certificates_are_checked_and_their_end_is_told() {
    let ca = authority();
    for (name, year, ok, says) in [
        ("localhost", 2099, Some(true), "HTTP 200"),
        (
            "localhost",
            2020,
            Some(false),
            "the certificate has expired",
        ),
        (
            "other.example.com",
            2099,
            Some(false),
            "the certificate is for another name",
        ),
    ] {
        let (address, count) = web(Some(ca.server(name, year))).await;
        let port = address.port();
        let url = format!("https://localhost:{port}/");
        let found = run(
            serde_json::json!({"kind": "http", "url": url}),
            &[port],
            &ca.tls,
        )
        .await;
        assert_eq!((found.ok, found.detail.as_str()), (ok, says));
        assert_eq!(found.cert_until, ok.unwrap().then_some(4_070_908_800));
        assert_eq!(count.load(Ordering::SeqCst), usize::from(ok.unwrap()));
        let alone = serde_json::json!({"kind": "tls", "host": "localhost", "port": port});
        assert_eq!(run(alone.clone(), &[port], &ca.tls).await.ok, ok);
        // An authority nobody told the probe about.
        let stranger = Tls::new(None).unwrap();
        assert_eq!(run(alone, &[port], &stranger).await.ok, Some(false));
    }
}

/// A server that plays `script`: lines it says, and `> x` for one it waits
/// for, starting with x. `TLS` starts TLS.
async fn speaker(
    script: &'static [&'static str],
    tls: tokio_rustls::TlsAcceptor,
) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let done = Arc::new(AtomicUsize::new(0));
    let finished = Arc::clone(&done);
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut stream: Box<dyn watch_probe::net::Stream> = Box::new(tcp);
            let mut complete = true;
            for step in script {
                if *step == "TLS" {
                    match tls.accept(stream).await {
                        Ok(over) => stream = Box::new(over),
                        Err(_) => {
                            complete = false;
                            break;
                        }
                    }
                } else if let Some(wanted) = step.strip_prefix("> ") {
                    let mut line = Vec::new();
                    while let Ok(b) = stream.read_u8().await {
                        line.push(b);
                        if b == b'\n' {
                            break;
                        }
                    }
                    if !line.starts_with(wanted.as_bytes()) {
                        complete = false;
                        break;
                    }
                } else {
                    let _ = stream.write_all(format!("{step}\r\n").as_bytes()).await;
                    let _ = stream.flush().await;
                }
            }
            finished.fetch_add(usize::from(complete), Ordering::SeqCst);
        }
    });
    (port, done)
}

#[tokio::test]
async fn mail_and_ssh_servers_get_a_greeting_and_a_goodbye() {
    let ca = authority();
    for (kind, when, script) in [
        (
            "smtp",
            "none",
            &["220-mail", "220 ready", "> QUIT", "221 bye"][..],
        ),
        (
            "smtp",
            "implicit",
            &["TLS", "220 ready", "> QUIT", "221 bye"],
        ),
        (
            "smtp",
            "starttls",
            &[
                "220 ready",
                "> EHLO [127.0.0.1]",
                "250-mail",
                "250-STARTTLS",
                "250 HELP",
                "> STARTTLS",
                "220 go",
                "TLS",
                "> QUIT",
                "221 bye",
            ],
        ),
        (
            "imap",
            "implicit",
            &["TLS", "* OK ready", "> b LOGOUT", "* BYE", "b OK"],
        ),
        (
            "imap",
            "starttls",
            &[
                "* OK ready",
                "> a STARTTLS",
                "a OK go",
                "TLS",
                "> b LOGOUT",
                "b OK",
            ],
        ),
        ("pop3", "implicit", &["TLS", "+OK ready", "> QUIT", "+OK"]),
        (
            "pop3",
            "starttls",
            &["+OK ready", "> STLS", "+OK go", "TLS", "> QUIT", "+OK"],
        ),
        (
            "ssh",
            "",
            &["Welcome", "SSH-2.0-Example", "> SSH-2.0-wasmkeep_watch"],
        ),
        ("tcp", "", &[]),
    ] {
        let (port, done) = speaker(script, ca.server("localhost", 2099)).await;
        let mut json =
            serde_json::json!({"kind": kind, "host": "localhost", "port": port, "timeout_s": 5});
        if !when.is_empty() {
            json["tls"] = when.into();
        }
        let found = run(json, &[port], &ca.tls).await;
        assert_eq!(found.ok, Some(true), "{kind} {when}: {found:?}");
        assert_eq!(
            found.cert_until.is_some(),
            script.contains(&"TLS"),
            "{kind} {when}"
        );
        for _ in 0..50 {
            if done.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            done.load(Ordering::SeqCst),
            1,
            "{kind} {when}: one whole talk"
        );
    }
    // Servers that are there and not well.
    for (kind, when, script, year, says) in [
        ("smtp", "none", &["554 no"][..], 2099, "answered"),
        (
            "smtp",
            "starttls",
            &["220 ready", "> EHLO", "250 HELP"],
            2099,
            "does not offer STARTTLS",
        ),
        (
            "imap",
            "implicit",
            &["TLS", "* BYE overloaded"],
            2099,
            "did not greet",
        ),
        ("imap", "implicit", &["TLS", "* OK ready"], 2020, "expired"),
        ("ssh", "", &[], 2099, "connection"),
    ] {
        let (port, _) = speaker(script, ca.server("localhost", year)).await;
        let mut json =
            serde_json::json!({"kind": kind, "host": "localhost", "port": port, "timeout_s": 5});
        if !when.is_empty() {
            json["tls"] = when.into();
        }
        let found = run(json, &[port], &ca.tls).await;
        assert_eq!(found.ok, Some(false), "{kind} {when}: {found:?}");
        assert!(found.detail.contains(says), "{kind} {when}: {found:?}");
    }
}

/// A name server on `address`: an A record and an SOA with `serial`, or an
/// error code.
async fn name_server(address: &str, serial: u32, code: u8) -> SocketAddr {
    let socket = UdpSocket::bind(address).await.unwrap();
    let address = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buffer = [0u8; 512];
        loop {
            let (n, from) = socket.recv_from(&mut buffer).await.unwrap();
            let question = &buffer[12..n];
            let kind = [question[n - 12 - 4], question[n - 12 - 3]];
            let mut data = Vec::new();
            match u16::from_be_bytes(kind) {
                1 => data.extend([192, 0, 2, 1]),
                6 => {
                    data.extend(b"\x02ns\xc0\x0c\x04root\xc0\x0c");
                    data.extend(serial.to_be_bytes());
                    data.extend([0; 16]);
                }
                _ => {}
            }
            let mut answer = buffer[..2].to_vec();
            answer.extend([0x84, code, 0, 1, 0, u8::from(!data.is_empty()), 0, 0, 0, 0]);
            answer.extend(question);
            if !data.is_empty() {
                answer.extend([0xc0, 12, kind[0], kind[1], 0, 1, 0, 0, 0, 60]);
                answer.extend(u16::try_from(data.len()).unwrap().to_be_bytes());
                answer.extend(data);
            }
            // Something for another question first: it must not be taken.
            let _ = socket.send_to(&[1; 20], from).await;
            socket.send_to(&answer, from).await.unwrap();
        }
    });
    address
}

#[tokio::test]
async fn name_servers_answer_and_agree() {
    let one = name_server("127.0.0.1:0", 7, 0).await;
    let port = one.port();
    let same = format!("127.0.0.2:{port}");
    let behind = format!("127.0.0.3:{port}");
    let refuses = format!("127.0.0.4:{port}");
    name_server(&same, 7, 0).await;
    name_server(&behind, 6, 0).await;
    name_server(&refuses, 7, 5).await;
    let go = |json: serde_json::Value| async move {
        dns::check_on(&check(json), &policy(&[]), port).await
    };
    let ask = |server: &str, record: &str| serde_json::json!({"kind": "dns", "ask": "example.com", "record": record, "servers": [server]});
    assert_eq!(go(ask("127.0.0.1", "A")).await.unwrap().detail, "1 A");
    let none = go(ask("127.0.0.1", "MX")).await.unwrap_err();
    assert_eq!(none, Trouble::down("has no MX record"));
    let no = go(ask("127.0.0.4", "A")).await.unwrap_err();
    assert_eq!(no, Trouble::down("refuses the question"));
    let serial = |servers: &[&str]| serde_json::json!({"kind": "dns-serial", "ask": "example.com", "servers": servers});
    let good = go(serial(&["127.0.0.1", "127.0.0.2"])).await.unwrap();
    assert_eq!(good.detail, "2 servers, serial 7");
    let bad = go(serial(&["127.0.0.1", "127.0.0.2", "127.0.0.3"]))
        .await
        .unwrap_err();
    assert_eq!(bad, Trouble::down("the servers do not agree: 7, 7, 6"));
    let one_out = go(serial(&["127.0.0.1", "127.0.0.4"])).await.unwrap_err();
    assert_eq!(
        one_out,
        Trouble::down("server 2 of 2: refuses the question")
    );
}

#[tokio::test]
async fn this_machine_answers_a_ping_or_the_probe_says_it_may_not() {
    let tls = Tls::new(None).unwrap();
    let ping = serde_json::json!({"kind": "ping", "host": "127.0.0.1"});
    let found = run(ping, &[], &tls).await;
    // A machine may keep ICMP sockets from ordinary users.
    assert!(
        found.ok == Some(true) || found.ok.is_none() && found.detail.contains("ping_group_range"),
        "{found:?}"
    );
}
