#![allow(clippy::unwrap_used, clippy::panic)]

use super::*;
use tokio::io::DuplexStream;

const PASSWORD: &str = "k2-s3cret-pw";
const NONCE: [u8; 20] = *b"abcdefghijklmnopqrst";

#[tokio::test]
async fn a_kill_goes_only_where_the_policy_allows() {
    // #597: `KILL QUERY`'s session is dialled through the policy; under
    // one that does not allow the server's address, nothing reaches it
    // (and its login, with the binding's password, is never sent).
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let mut r = route(false);
    r.addr = Checked::under(&crate::connect::ConnectPolicy::default(), addr, true);
    assert!(!kill(&r, 7).await);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), l.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_kill_session_revoked_before_its_login_sends_none() {
    // #627: `KILL QUERY`'s session opened, then the binding's list
    // changed before the server's greeting came: the login (with the
    // binding's password) is never written.
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let policy = crate::connect::ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
        .scoped("main", &[]);
    let mut r = route(false);
    r.addr = Checked::under(&policy, addr, true);
    let killing = tokio::spawn(async move { kill(&r, 7).await });
    let (mut server, _) = l.accept().await.unwrap();
    policy.revoke();
    write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
    let mut got = Vec::new();
    let _ = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        server.read_to_end(&mut got),
    )
    .await;
    assert!(got.is_empty(), "the login was written: {} bytes", got.len());
    assert!(!killing.await.unwrap());
}

fn route(tls: bool) -> Route {
    let tls = tls.then(|| {
        use rustls::pki_types::pem::PemObject as _;
        let ca = rustls::pki_types::CertificateDer::from_pem_file(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/tls/ca.pem"),
        )
        .unwrap();
        let policy = super::super::super::ConnectPolicy::allowing(Vec::new()).trusting(vec![ca]);
        (
            policy.tls_config().unwrap(),
            rustls::pki_types::ServerName::try_from("localhost".to_owned()).unwrap(),
        )
    });
    Route {
        addr: Checked::under(
            &crate::connect::ConnectPolicy::default(),
            std::net::SocketAddr::from(([127, 0, 0, 1], 3306)),
            true,
        ),
        tls,
        login: Arc::new(Login {
            user: "app".into(),
            password: PASSWORD.into(),
            database: "shop".into(),
        }),
    }
}

async fn write_packet(io: &mut (impl AsyncWriteExt + Unpin), seq: u8, payload: &[u8]) {
    let mut out = Vec::new();
    frame(&mut out, seq, payload).unwrap();
    io.write_all(&out).await.unwrap();
    io.flush().await.unwrap();
}

/// One packet, or `None` at the end of the stream.
async fn read_packet(io: &mut (impl AsyncReadExt + Unpin)) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 4];
    io.read_exact(&mut header).await.ok()?;
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut body = vec![0u8; len];
    io.read_exact(&mut body).await.ok()?;
    Some((header[3], body))
}

fn greeting(plugin: &str, ssl: bool) -> Vec<u8> {
    let mut caps = CLIENT_LONG_PASSWORD
        | CLIENT_PROTOCOL_41
        | CLIENT_SECURE_CONNECTION
        | CLIENT_PLUGIN_AUTH
        | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
        | CLIENT_TRANSACTIONS;
    if ssl {
        caps |= CLIENT_SSL;
    }
    let mut g = vec![10];
    g.extend_from_slice(b"8.4.6\0");
    g.extend_from_slice(&7u32.to_le_bytes());
    g.extend_from_slice(&NONCE[..8]);
    g.push(0);
    g.extend_from_slice(&(caps as u16).to_le_bytes());
    g.push(UTF8MB4);
    g.extend_from_slice(&2u16.to_le_bytes());
    g.extend_from_slice(&((caps >> 16) as u16).to_le_bytes());
    g.push(21);
    g.extend_from_slice(&[0u8; 10]);
    g.extend_from_slice(&NONCE[8..]);
    g.push(0);
    g.extend_from_slice(plugin.as_bytes());
    g.push(0);
    g
}

fn ok() -> Vec<u8> {
    vec![0, 0, 0, 2, 0, 0, 0]
}

/// The client's half of a pipe, as the connector's socket.
fn pipe() -> (Box<dyn Io>, DuplexStream) {
    let (client, server) = tokio::io::duplex(1 << 16);
    (Box::new(client), server)
}

/// Everything the client wrote after `skip` packets, until it closed.
async fn rest(server: &mut DuplexStream) -> Vec<u8> {
    let mut all = Vec::new();
    let _ = server.read_to_end(&mut all).await;
    all
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

#[test]
fn the_scrambles_are_what_the_server_checks() {
    use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY as SHA1, SHA256, digest};
    // mysql_native_password: the server keeps SHA1(SHA1(password)).
    let stored = digest(&SHA1, digest(&SHA1, PASSWORD.as_bytes()).as_ref());
    let answer = native_scramble(PASSWORD, &NONCE);
    let mut ctx = ring::digest::Context::new(&SHA1);
    ctx.update(&NONCE);
    ctx.update(stored.as_ref());
    let mask = ctx.finish();
    let one: Vec<u8> = answer
        .iter()
        .zip(mask.as_ref())
        .map(|(a, b)| a ^ b)
        .collect();
    assert_eq!(digest(&SHA1, &one).as_ref(), stored.as_ref());
    // caching_sha2_password: the cache holds SHA256(SHA256(password)).
    let cached = digest(&SHA256, digest(&SHA256, PASSWORD.as_bytes()).as_ref());
    let answer = sha2_scramble(PASSWORD, &NONCE);
    let mut ctx = ring::digest::Context::new(&SHA256);
    ctx.update(cached.as_ref());
    ctx.update(&NONCE);
    let mask = ctx.finish();
    let one: Vec<u8> = answer
        .iter()
        .zip(mask.as_ref())
        .map(|(a, b)| a ^ b)
        .collect();
    assert_eq!(digest(&SHA256, &one).as_ref(), cached.as_ref());
    assert!(native_scramble("", &NONCE).is_empty());
    assert!(!format!("{:?}", route(false).login).contains(PASSWORD));
}

#[tokio::test]
async fn the_fast_path_logs_in_over_plain_tcp() {
    let (client, mut server) = pipe();
    let serve = tokio::spawn(async move {
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
        let (seq, response) = read_packet(&mut server).await.unwrap();
        assert_eq!(seq, 1);
        assert!(contains(&response, &sha2_scramble(PASSWORD, &NONCE)));
        assert!(!contains(&response, PASSWORD.as_bytes()));
        write_packet(&mut server, 2, &[1, 3]).await;
        write_packet(&mut server, 3, &ok()).await;
        server
    });
    let conn = Conn::login(client, route(false), Startup::default()).await;
    assert!(conn.is_ok());
    assert_eq!(conn.unwrap().thread, 7);
    drop(serve.await.unwrap());
}

/// A text result of one column and one row holding `value`, as a
/// command's answer (sequence 1 on).
async fn one_value(server: &mut DuplexStream, value: &[u8]) {
    write_packet(server, 1, &[1]).await;
    let mut c = Vec::new();
    for s in ["def", "", "", "", "CONNECTION_ID()", ""] {
        c.push(u8::try_from(s.len()).unwrap());
        c.extend_from_slice(s.as_bytes());
    }
    c.push(0x0c);
    c.extend_from_slice(&63u16.to_le_bytes());
    c.extend_from_slice(&21u32.to_le_bytes());
    c.push(8);
    c.extend_from_slice(&[0, 0, 0, 0, 0]);
    write_packet(server, 2, &c).await;
    write_packet(server, 3, &[0xfe, 0, 0, 2, 0]).await;
    let mut row = Vec::new();
    put_lenenc_bytes(&mut row, value);
    write_packet(server, 4, &row).await;
    write_packet(server, 5, &[0xfe, 0, 0, 2, 0]).await;
}

/// #608, item 3: the session's id is read with `CONNECTION_ID()` once
/// the login is accepted, since the handshake carries only its low 32
/// bits; `KILL QUERY` names the whole id.
#[tokio::test]
async fn the_session_id_is_read_whole_after_the_login() {
    const WHOLE: u64 = (1 << 32) + 7;
    let (client, mut server) = pipe();
    let serve = tokio::spawn(async move {
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
        read_packet(&mut server).await.unwrap();
        write_packet(&mut server, 2, &[1, 3]).await;
        write_packet(&mut server, 3, &ok()).await;
        let (_, settings) = read_packet(&mut server).await.unwrap();
        assert!(settings[1..].starts_with(b"SET NAMES"));
        let (_, asked) = read_packet(&mut server).await.unwrap();
        assert_eq!(&asked[..], b"\x03SELECT CONNECTION_ID()");
        write_packet(&mut server, 1, &ok()).await;
        one_value(&mut server, WHOLE.to_string().as_bytes()).await;
        server
    });
    let conn = Conn::start(client, route(false), Startup::default())
        .await
        .unwrap();
    assert_eq!(conn.thread, WHOLE, "not the handshake's 7");
    drop(serve.await.unwrap());
    // An error answer keeps the handshake's id, and so does another
    // session's id (a proxy's own: its low 32 bits are not the
    // handshake's); anything else that is not one number fails the
    // session.
    let other = ((1u64 << 32) + 8).to_string().into_bytes();
    for (answer, kept) in [
        (Ok(b"\xff\x28\x04#42000no".to_vec()), Some(7)),
        (Ok(ok()), None),
        (Err(b"7; DROP".to_vec()), None),
        (Err(b"99".to_vec()), Some(7)),
        (Err(other), Some(7)),
    ] {
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
            read_packet(&mut server).await.unwrap();
            write_packet(&mut server, 2, &[1, 3]).await;
            write_packet(&mut server, 3, &ok()).await;
            read_packet(&mut server).await.unwrap();
            read_packet(&mut server).await.unwrap();
            write_packet(&mut server, 1, &ok()).await;
            match answer {
                Ok(packet) => write_packet(&mut server, 1, &packet).await,
                Err(value) => one_value(&mut server, &value).await,
            }
            server
        });
        let conn = Conn::start(client, route(false), Startup::default()).await;
        assert_eq!(conn.as_ref().ok().map(|c| c.thread), kept);
        drop(serve.await.unwrap());
    }
}

/// Over plain TCP, `caching_sha2_password`'s full exchange is refused:
/// the password is never sent.
#[tokio::test]
async fn the_full_exchange_never_sends_the_password_over_plain_tcp() {
    let (client, mut server) = pipe();
    let serve = tokio::spawn(async move {
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
        let (_, response) = read_packet(&mut server).await.unwrap();
        assert!(!contains(&response, PASSWORD.as_bytes()));
        write_packet(&mut server, 2, &[1, 4]).await;
        rest(&mut server).await
    });
    let e = Conn::login(client, route(false), Startup::default())
        .await
        .err();
    assert_eq!(e, Some(ConnectFailure::AuthNeedsTls));
    let after = serve.await.unwrap();
    assert!(after.is_empty(), "nothing more sent: {after:?}");
}

/// A switch to any method but the two is refused before anything is
/// sent (a cleartext password, an old password, a plugin).
#[tokio::test]
async fn a_switch_to_another_method_sends_nothing() {
    for plugin in [
        "mysql_clear_password",
        "mysql_old_password",
        "sha256_password",
        "client_ed25519",
    ] {
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(NATIVE, false)).await;
            read_packet(&mut server).await.unwrap();
            let mut switch = vec![0xfe];
            switch.extend_from_slice(plugin.as_bytes());
            switch.push(0);
            switch.extend_from_slice(&NONCE);
            switch.push(0);
            write_packet(&mut server, 2, &switch).await;
            rest(&mut server).await
        });
        let e = Conn::login(client, route(false), Startup::default())
            .await
            .err();
        assert_eq!(e, Some(ConnectFailure::AuthMethod), "{plugin}");
        assert!(
            serve.await.unwrap().is_empty(),
            "{plugin}: nothing more sent"
        );
    }
}

/// A switch to `mysql_native_password` is answered with its scramble.
#[tokio::test]
async fn a_switch_to_native_is_answered() {
    let (client, mut server) = pipe();
    let serve = tokio::spawn(async move {
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
        read_packet(&mut server).await.unwrap();
        let fresh = *b"ABCDEFGHIJKLMNOPQRST";
        let mut switch = vec![0xfe];
        switch.extend_from_slice(NATIVE.as_bytes());
        switch.push(0);
        switch.extend_from_slice(&fresh);
        switch.push(0);
        write_packet(&mut server, 2, &switch).await;
        let (seq, answer) = read_packet(&mut server).await.unwrap();
        assert_eq!(seq, 3);
        assert_eq!(answer, native_scramble(PASSWORD, &fresh));
        write_packet(&mut server, 4, &ok()).await;
        server
    });
    assert!(
        Conn::login(client, route(false), Startup::default())
            .await
            .is_ok()
    );
    drop(serve.await.unwrap());
}

/// TLS asked for and not offered: nothing but the greeting's read, and
/// no credentials.
#[tokio::test]
async fn no_credentials_go_to_a_server_without_tls() {
    let (client, mut server) = pipe();
    let serve = tokio::spawn(async move {
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
        rest(&mut server).await
    });
    let e = Conn::login(client, route(true), Startup::default())
        .await
        .err();
    assert_eq!(e, Some(ConnectFailure::Tls));
    assert!(serve.await.unwrap().is_empty());
}

/// Over verified TLS the full exchange sends the password, inside TLS:
/// the clear request before the handshake carries no credentials.
#[tokio::test]
async fn the_full_exchange_runs_over_tls() {
    use rustls::pki_types::pem::PemObject as _;
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/tls");
    let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls::pki_types::CertificateDer::pem_file_iter(dir.join("localhost.pem"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(dir.join("localhost.key")).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let (client, mut server) = pipe();
    let serve = tokio::spawn(async move {
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, true)).await;
        let (seq, request) = read_packet(&mut server).await.unwrap();
        assert_eq!((seq, request.len()), (1, 32), "the SSL request alone");
        let mut tls = acceptor.accept(server).await.unwrap();
        let (seq, response) = read_packet(&mut tls).await.unwrap();
        assert_eq!(seq, 2);
        assert!(contains(&response, b"app\0"));
        write_packet(&mut tls, 3, &[1, 4]).await;
        let (_, clear) = read_packet(&mut tls).await.unwrap();
        assert_eq!(clear, [PASSWORD.as_bytes(), &[0]].concat());
        write_packet(&mut tls, 5, &ok()).await;
        tls
    });
    let conn = Conn::login(client, route(true), Startup::default()).await;
    assert!(conn.is_ok(), "{:?}", conn.err());
    drop(serve.await.unwrap());
}

/// A row over the bytes left, and a packet split in several, are
/// refused at their header, before their body is read.
#[tokio::test]
async fn a_packet_over_its_limit_is_refused_at_its_header() {
    for len in [1000u32, 0x00ff_ffff] {
        let (client, mut server) = pipe();
        let mut conn = Conn::with_role(Role::default());
        conn.io = client;
        tokio::spawn(async move {
            // A result of one column, then a row header too long.
            let column = {
                let mut c = Vec::new();
                for s in ["def", "", "", "", "n", ""] {
                    put_lenenc_bytes(&mut c, s.as_bytes());
                }
                c.push(0x0c);
                c.extend_from_slice(&45u16.to_le_bytes());
                c.extend_from_slice(&10u32.to_le_bytes());
                c.push(253);
                c.extend_from_slice(&0u16.to_le_bytes());
                c.extend_from_slice(&[0, 0, 0]);
                c
            };
            write_packet(&mut server, 1, &[1]).await;
            write_packet(&mut server, 2, &column).await;
            write_packet(&mut server, 3, &[0xfe, 0, 0, 2, 0]).await;
            let mut header = len.to_le_bytes();
            header[3] = 4;
            server.write_all(&header).await.unwrap();
            server.flush().await.unwrap();
            let _ = rest(&mut server).await;
        });
        let mut budget = Budget::new(100, 500);
        let e = conn.read_result(&mut budget, true).await.err();
        assert!(matches!(e, Some(ReadError::TooLarge)), "{len}: {e:?}");
    }
}

/// A row is charged what it costs once decoded, not only its bytes on
/// the wire: 200 NULLs take 27 bytes there, 200 values here.
#[tokio::test]
async fn a_row_of_nulls_is_charged_as_decoded() {
    let (client, mut server) = pipe();
    let mut conn = Conn::with_role(Role::default());
    conn.io = client;
    let columns = 200usize;
    tokio::spawn(async move {
        let mut column = Vec::new();
        for s in ["def", "", "", "", "n", ""] {
            put_lenenc_bytes(&mut column, s.as_bytes());
        }
        column.push(0x0c);
        column.extend_from_slice(&45u16.to_le_bytes());
        column.extend_from_slice(&10u32.to_le_bytes());
        column.push(253);
        column.extend_from_slice(&[0, 0, 0, 0, 0]);
        let mut seq = 1;
        let mut count = Vec::new();
        put_lenenc(&mut count, columns as u64);
        write_packet(&mut server, seq, &count).await;
        for _ in 0..columns {
            seq += 1;
            write_packet(&mut server, seq, &column).await;
        }
        seq += 1;
        write_packet(&mut server, seq, &[0xfe, 0, 0, 2, 0]).await;
        let mut row = vec![0u8];
        row.extend(std::iter::repeat_n(0xffu8, (columns + 9) / 8));
        seq += 1;
        write_packet(&mut server, seq, &row).await;
        let _ = rest(&mut server).await;
    });
    // Room for the columns' definitions and the row's bytes, not for
    // 200 decoded values.
    let mut budget = Budget::new(100, 8000);
    let e = conn.read_result(&mut budget, true).await.err();
    assert!(matches!(e, Some(ReadError::TooLarge)), "{e:?}");
}

#[test]
fn a_servers_error_text_never_reaches_the_guest() {
    // #608: the server reflects the password in its message and its
    // SQLSTATE; the guest gets the number, a checked SQLSTATE and the
    // node's text. The node still reads the text for `--read-only`.
    let mut body = 1062u16.to_le_bytes().to_vec();
    body.extend_from_slice(b"#23000");
    body.extend_from_slice(format!("Duplicate entry '{PASSWORD}' for key 'k'").as_bytes());
    let e = sql_error(&body).unwrap();
    assert!(e.server_text().contains(PASSWORD));
    let g = e.into_guest();
    assert_eq!((g.code, g.sqlstate.as_str()), (1062, "23000"));
    assert_eq!(
        g.message,
        "duplicate key (integrity constraint violation); the server's text is in the node's \
         log"
    );
    let mut body = 1290u16.to_le_bytes().to_vec();
    body.extend_from_slice(b"#k2-s3");
    body.extend_from_slice(b"The MySQL server is running with the --read-only option");
    let e = sql_error(&body).unwrap();
    assert!(read_only_error(&e));
    let g = e.into_guest();
    assert_eq!(g.sqlstate, "HY000", "a SQLSTATE of the server's text");
    assert!(!g.message.contains("read-only option"));
}

/// The message is read whole from its packet, so the password is
/// replaced before the text is cut for the log: one across the cut is
/// never left in part.
#[test]
fn a_password_across_the_cut_is_replaced_whole() {
    let bound = 4096;
    for keep in 1..PASSWORD.len() {
        let mut body = 1366u16.to_le_bytes().to_vec();
        body.extend_from_slice(b"#HY000");
        body.extend_from_slice(format!("{}{PASSWORD} tail", "x".repeat(bound - keep)).as_bytes());
        let mut e = sql_error(&body).unwrap();
        e.redact(PASSWORD);
        let t = e.server_text();
        assert_eq!(t.len(), bound, "{keep}");
        let masked = format!("{}<password> tail", "x".repeat(bound - keep));
        assert_eq!(t, &masked[..bound], "{keep}: {}", &t[t.len() - 20..]);
    }
}

/// An error in a row stream can be as long as the call's cap (8 MiB),
/// and each byte that is not UTF-8 becomes three: the node converts at
/// most a control packet's bound of it, and keeps 4,096 bytes once the
/// password is replaced, which a password across the cut still is.
#[test]
fn a_long_error_not_utf8_stays_bounded() {
    let keep = 5;
    let mut body = 1366u16.to_le_bytes().to_vec();
    body.extend_from_slice(b"#HY000");
    body.extend_from_slice(format!("{}{PASSWORD}", "x".repeat(4096 - keep)).as_bytes());
    body.resize(body.len() + (8 << 20), 0xff);
    let mut e = sql_error(&body).unwrap();
    assert!(e.held() <= 3 * MAX_CONTROL + 3, "{}", e.held());
    e.redact(PASSWORD);
    assert_eq!(e.held(), 4096);
    let masked = format!("{}<password>", "x".repeat(4096 - keep));
    assert_eq!(e.server_text(), &masked[..4096]);
}

#[test]
fn length_encoded_fields_stay_inside_their_packet() {
    // A string that says it is longer than the packet.
    let mut r = Reader::new(&[0xfc, 0xff, 0xff, b'a']);
    assert!(matches!(r.lenenc_bytes(), Err(ReadError::Protocol)));
    let mut r = Reader::new(&[0xfe, 1, 2]);
    assert!(matches!(r.lenenc(), Err(ReadError::Protocol)));
    let mut r = Reader::new(&[0xff]);
    assert!(matches!(r.lenenc(), Err(ReadError::Protocol)));
    // A row whose value overruns it.
    let column = (
        Column {
            name: "n".into(),
            type_code: 253,
            flags: 0,
        },
        45,
    );
    assert!(matches!(
        row(&[0, 0, 5, b'a'], std::slice::from_ref(&column)),
        Err(ReadError::Protocol)
    ));
    assert_eq!(
        format!(
            "{:?}",
            row(&[0, 0, 1, b'a'], std::slice::from_ref(&column)).unwrap()
        ),
        format!("{:?}", vec![Value::Text("a".into())])
    );
    // A NULL by the bitmap.
    assert_eq!(
        format!("{:?}", row(&[0, 0b100], &[column]).unwrap()),
        format!("{:?}", vec![Value::Null])
    );
}

#[test]
fn a_vector_column_reads_as_bytes() {
    // #608: MySQL 9's `VECTOR` (type 242), length-encoded like a blob:
    // its bytes, not a protocol error that ends the session.
    let column = (
        Column {
            name: "v".into(),
            type_code: 242,
            flags: 0,
        },
        BINARY,
    );
    let one = 1.0f32.to_le_bytes();
    let mut packet = vec![0, 0, 4];
    packet.extend(one);
    assert_eq!(
        format!("{:?}", row(&packet, &[column]).unwrap()),
        format!("{:?}", vec![Value::Bytes(one.to_vec())])
    );
}

#[test]
fn dates_and_times_read_as_the_wit_says() {
    let mut r = Reader::new(&[11, 0xea, 0x07, 11, 14, 13, 5, 0, 0x90, 0xd0, 0x03, 0]);
    assert_eq!(date_time(&mut r, true).unwrap(), "2026-11-14T13:05:00.25");
    let mut r = Reader::new(&[0]);
    assert_eq!(date_time(&mut r, false).unwrap(), "0000-00-00");
    let mut r = Reader::new(&[8, 1, 34, 0, 0, 0, 22, 59, 59]);
    assert_eq!(time(&mut r).unwrap(), "-838:59:59");
    let mut r = Reader::new(&[5, 0, 0, 0, 0, 0]);
    assert!(matches!(time(&mut r), Err(ReadError::Protocol)));
}
