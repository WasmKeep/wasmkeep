//! The connectors' clients of every SDK (ADR 0032) against real servers: for
//! each connector one list of questions, asked of a guest in each language (`pg.*`,
//! `mysql.*`, `redis.*` and `nats.*` in tests/guests/*-fetch, and `langs.rs` of the connector's own
//! guest for Rust), and each answer the one Rust gives: the values of every type,
//! both ways, what an error is called and what it means for a retry, a batch that
//! is kept whole or not at all, and a transaction left in each of its ways.
//!
//! Gated on `WASMKEEP_TEST_POSTGRES_URL`, `WASMKEEP_TEST_MYSQL_URL`,
//! `WASMKEEP_TEST_REDIS_URL` and `WASMKEEP_TEST_NATS_URL`, as tests/connect_examples.rs: without its server a test passes and does nothing.
//! The guests of the other languages are prebuilt: a missing one is skipped, or
//! fails with `WASMKEEP_REQUIRE_LANGS=1`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::Connection;
use wasmkeep_server::connect::ConnectPolicy;
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;

/// A connector: its server, its Rust guest, and what it is asked.
struct Connector {
    /// The kind of its binding, and what its routes start with.
    kind: &'static str,
    route: &'static str,
    /// The variable with the server's URL, and what the URL gets.
    variable: &'static str,
    plain: &'static str,
    guest: (&'static str, &'static str),
    /// The questions, in order, and what the answer starts with (the whole of it
    /// where it says no server's or node's words): the rest is as Rust gives it.
    questions: &'static [(&'static str, &'static str)],
}

const DUPLICATE: &str = "sql 23505 no no: sql 23505";

const POSTGRES: Connector = Connector {
    kind: "postgres",
    route: "pg",
    variable: "WASMKEEP_TEST_POSTGRES_URL",
    plain: "?sslmode=disable",
    guest: ("tests/guests/pg-actor", "pg_actor"),
    questions: &[
        ("setup", "0"),
        ("insert", "1"),
        ("insert", DUPLICATE),
        ("batch", "1 2"),
        ("batch-fails", "sql 23505 no no: sql 23505 at statement 1: "),
        ("count", "2"),
        (
            "rows",
            "id:20,v:25,n:1700,id:25 / 1 d\u{e9}j\u{e0} 12.50 none / 2 null null none",
        ),
        (
            "values",
            "true | -7 | 123456 | -9000000000 | 1.5 | -2.25 | h\u{e9}llo | 0001feff | -12.50 | \
         a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 | {\"a\": [1, 2]} | 2026-11-14 | 13:05:00.25 | \
         2026-11-14 13:05:00.123456 | 1763125500123456 | 10.0.0.1 | null",
        ),
        ("refused", "not-allowed - no no: not allowed: "),
        ("nowhere", "not-allowed - no no: not allowed: "),
        ("down", "unavailable - no yes: unavailable: "),
        ("late", "timeout - yes no: timeout: the call may have run"),
        (
            "large",
            "too-large - yes no: too large: the statement may have run",
        ),
        // Inserted; a plain call on the binding refused meanwhile; seen inside;
        // and what is there once it ended.
        ("tx-rollback", "1 not-allowed 3 2"),
        ("tx-dropped", "1 not-allowed 3 2"),
        // A statement that fails, what the commit after it says, and the count.
        ("tx-aborted", DUPLICATE),
        ("count", "2"),
        ("tx-commit", "1 not-allowed 3 3"),
        ("count", "3"),
        // Its first insert finds the row there: an error left inside.
        ("tx-commit", DUPLICATE),
        ("count", "3"),
    ],
};

const MYSQL: Connector = Connector {
    kind: "mysql",
    route: "mysql",
    variable: "WASMKEEP_TEST_MYSQL_URL",
    plain: "?ssl-mode=DISABLED",
    guest: ("tests/guests/mysql-actor", "mysql_actor"),
    questions: &[
        ("setup", "0 -"),
        ("insert", "1 1"),
        ("again", "sql 1062 23000 no no: sql 1062 (23000): "),
        ("batch", "1 2 2"),
        (
            "batch-fails",
            "sql 1062 23000 no no: sql 1062 (23000) at statement 1: ",
        ),
        ("count", "2"),
        (
            "rows",
            "id:8,v:252,n:246,id:252 / 1 d\u{e9}j\u{e0} 12.50 none / 2 null null none",
        ),
        (
            "values",
            "-9000000000 | 18446744073709551615 | 1.5 | -2.25 | -12.50 | h\u{e9}llo | 0001feff | \
             {\"a\": [1, 2]} | 2026-11-14 | -838:59:59 | 2026-11-14T13:05:00.123456 | 1 | null",
        ),
        ("refused", "not-allowed - - no no: not allowed: "),
        ("nowhere", "not-allowed - - no no: not allowed: "),
        ("down", "unavailable - - no yes: unavailable: "),
        ("late", "timeout - - yes no: timeout: the call may have run"),
        (
            "large",
            "too-large - - yes no: too large: the statement may have run",
        ),
    ],
};

const REDIS: Connector = Connector {
    kind: "redis",
    route: "redis",
    variable: "WASMKEEP_TEST_REDIS_URL",
    plain: "",
    guest: ("tests/guests/redis-actor", "redis_actor"),
    questions: &[
        ("set", "status OK"),
        ("set", "nil"),
        ("get", "bulk 64c3a96ac3a0"),
        // A text to count with, and one that only a script answers.
        ("incr", "server no no: server: ERR "),
        ("script-fails", "server yes no: server: "),
        ("script", "[integer 1, error ERR "),
        ("pipeline", "status OK ; integer 42 ; error ERR "),
        ("atomic", "integer 43 ; integer 1 ; error ERR "),
        // Refused while queueing: none of it ran.
        ("atomic-refused", "not-allowed no no: not allowed: "),
        ("count", "bulk 3433"),
        ("refused", "not-allowed no no: not allowed: "),
        ("nowhere", "not-allowed no no: not allowed: "),
        ("down", "unavailable no yes: unavailable: "),
        (
            "large",
            "too-large yes no: too large: the commands may have run",
        ),
    ],
};

const NATS: Connector = Connector {
    kind: "nats",
    route: "nats",
    variable: "WASMKEEP_TEST_NATS_URL",
    plain: "",
    guest: ("tests/guests/nats-actor", "nats_actor"),
    questions: &[
        ("publish", "published"),
        ("stream", "TABLE 1 false"),
        // The same `Nats-Msg-Id`: the stream keeps the first.
        ("stream", "TABLE 1 true"),
        (
            "stream-refused",
            "jetstream 400 10071 no no: jetstream 400 (10071): ",
        ),
        (
            "no-stream",
            "no-responders - - no yes: no responders: retry only if your services never send a bare 503",
        ),
        ("request", "re: h\u{e9} asked one"),
        (
            "nobody",
            "no-responders - - no yes: no responders: retry only if your services never send a bare 503",
        ),
        (
            "late",
            "timeout - - yes no: timeout: the message may have been delivered",
        ),
        ("refused", "not-allowed - - no no: not allowed: "),
        ("nowhere", "not-allowed - - no no: not allowed: "),
        ("down", "unavailable - - no yes: unavailable: "),
        ("large", "too-large - - no no: too large: nothing was sent"),
    ],
};

// A scripted bucket lets every language see a lost reply. A provider
// cannot be asked to lose just the response to a specific PUT.
const S3: Connector = Connector {
    kind: "s3",
    route: "s3",
    variable: "",
    plain: "",
    guest: ("tests/guests/s3-actor", "s3_actor"),
    questions: &[
        ("download", "true"),
        ("upload", "true"),
        ("put", "\"v1\""),
        ("head", "3 image/jpeg"),
        ("get", "3 bc"),
        ("list", "a//b +.jpg a//b +.jpg"),
        ("conflict", "conflict false false"),
        ("lost", "unknown-outcome true false"),
        ("broken", "unavailable false true"),
        ("delete", "ok"),
    ],
};

async fn object_request(stream: TcpStream) -> std::io::Result<()> {
    let mut io = BufReader::new(stream);
    let mut request = String::new();
    io.read_line(&mut request).await?;
    let mut headers = String::new();
    loop {
        if io.read_line(&mut headers).await? == 0 {
            return Ok(());
        }
        if headers.ends_with("\r\n\r\n") {
            break;
        }
    }
    let key = "a//b%20%2B.jpg";
    let head = request.starts_with("HEAD ");
    let mut status = "200 OK";
    let mut extra = "";
    let body = if request.starts_with("GET /bkt/wasmkeep-cluster ") {
        status = "404 Not Found";
        ""
    } else if request.starts_with("PUT /bkt/in/") {
        let mut data = [0; 3];
        io.read_exact(&mut data).await?;
        if request.starts_with("PUT /bkt/in/lost ") {
            return Ok(());
        }
        if request.starts_with("PUT /bkt/in/conflict ") {
            status = "412 Precondition Failed";
        } else if data == *b"abc"
            && headers.contains("if-none-match: *\r\n")
            && headers.contains("content-type: image/jpeg\r\n")
            && request.contains(key)
        {
            extra = "ETag: \"v1\"\r\n";
        } else {
            status = "400 Bad Request";
        }
        ""
    } else if request.starts_with(&format!("HEAD /bkt/in/{key} ")) {
        extra = "Content-Type: image/jpeg\r\n";
        "abc"
    } else if request.starts_with(&format!("GET /bkt/in/{key} "))
        && headers.contains("range: bytes=1-2\r\n")
    {
        extra = "Content-Range: bytes 1-2/3\r\n";
        status = "206 Partial Content";
        "bc"
    } else if request.starts_with("GET /bkt?")
        && request.contains("prefix=in%2Fa%2F")
        && request.contains("max-keys=1&")
    {
        "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><Contents><Key>in/a//b%20%2B.jpg</Key><Size>3</Size></Contents></ListBucketResult>"
    } else if request.starts_with(&format!("DELETE /bkt/in/{key} ")) {
        ""
    } else if request.starts_with("GET /bkt/in/broken ") {
        return Ok(());
    } else {
        status = "400 Bad Request";
        ""
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n{}",
        body.len(),
        if head { "" } else { body }
    );
    io.write_all(response.as_bytes()).await
}

async fn bucket() -> (String, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(object_request(socket));
        }
    });
    (
        format!("s3+http://test:only@{addr}/bkt/in?region=test"),
        addr,
    )
}

/// The server's URL, pointed at the address it answers on (`localhost` can name
/// one it does not listen on), and that address: the only one the connection is
/// allowed to.
fn server(connector: &Connector) -> Option<(String, SocketAddr)> {
    let url = skips::var(connector.variable)?;
    let (scheme, rest) = url.split_once("://").unwrap();
    let (user, after) = rest.rsplit_once('@').map_or(("", rest), |(u, a)| (u, a));
    let (host, path) = after.split_once('/').unwrap_or((after, ""));
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(host)
        .unwrap()
        .collect();
    let answers =
        |a: &SocketAddr| std::net::TcpStream::connect_timeout(a, Duration::from_secs(2)).is_ok();
    let addr = addrs.iter().copied().find(answers).unwrap_or(addrs[0]);
    let path = path.split('?').next().unwrap();
    let at = if user.is_empty() { "" } else { "@" };
    let url = format!("{scheme}://{user}{at}{addr}/{path}{}", connector.plain);
    Some((url, addr))
}

fn connection(kind: &str) -> Connection {
    Connection {
        kind: kind.into(),
        pool: 2,
        max_rows: 100,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        signed_size: kind == "s3",
        conditional_writes: kind == "s3",
        allow_connection: Vec::new(),
        max_bytes: 1 << 20,
        classes: BTreeSet::from(["langs".to_owned()]),
    }
}

/// A node with the guest as class `langs`: its binding `main` is the server,
/// and `down` a port where nobody listens.
async fn start(data: &Path, wasm: &[u8], kind: &str, url: &str, db: SocketAddr) -> SocketAddr {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        // What an SDK answers, not how fast.
        cpu_budget: Duration::from_secs(1),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm);
    let nobody: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let mut config = ActorConfig::new(data);
    config.app = "langs".into();
    config.wall_per_event = Duration::from_secs(30);
    let allowed = [db, nobody].map(|a| a.to_string().parse().unwrap());
    config.connect = ConnectPolicy::allowing(allowed.into());
    config.connection_urls = BTreeMap::from([
        ("main".to_owned(), url.to_owned()),
        (
            "down".to_owned(),
            url.replace(&db.to_string(), "127.0.0.1:9"),
        ),
    ]);
    config.connections = BTreeMap::from([
        ("main".to_owned(), connection(kind)),
        ("down".to_owned(), connection(kind)),
    ]);
    let class = vec![("langs".into(), component, wasm.to_vec())];
    let service = ActorService::new(runtime, config, class).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve(
        listener,
        service,
        std::future::pending(),
    ));
    addr
}

async fn ask(node: SocketAddr, route: &str, question: &str, table: &str) -> String {
    let mut stream = TcpStream::connect(node).await.unwrap();
    // HTTP/1.0: an answer without chunks.
    let request =
        format!("GET /actor/langs/a/{route}/{question}?{table} HTTP/1.0\r\nHost: t\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.contains(" 200 "), "{question}: {raw}");
    body.trim_end().to_owned()
}

/// A user of the test's own on a scratch Redis, which may run scripts: the node
/// refuses them to one that could reach other servers from a script. The URL
/// with that user.
async fn scripting_user(server: SocketAddr) -> String {
    let mut stream = TcpStream::connect(server).await.unwrap();
    let user = "ACL SETUSER langs on >langs-test ~* &* +@all -migrate -cluster|meet\r\n";
    stream.write_all(user.as_bytes()).await.unwrap();
    let mut answer = [0; 5];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"+OK\r\n");
    format!("redis://langs:langs-test@{server}/0")
}

/// The next message of a NATS connection: its subject, where to answer, its
/// headers, and its body.
async fn next_message(
    io: &mut BufReader<TcpStream>,
) -> std::io::Result<(String, String, String, String)> {
    loop {
        let mut line = String::new();
        if io.read_line(&mut line).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        let headers: usize = match words.first() {
            Some(&"MSG") => 0,
            Some(&"HMSG") => words[words.len() - 2].parse().unwrap(),
            Some(&"PING") => {
                io.write_all(b"PONG\r\n").await?;
                continue;
            }
            Some(&"-ERR") => panic!("{line}"),
            _ => continue,
        };
        let mut body = vec![0; words[words.len() - 1].parse::<usize>().unwrap() + 2];
        io.read_exact(&mut body).await?;
        body.truncate(body.len() - 2);
        let body = String::from_utf8(body).unwrap();
        let (head, body) = body.split_at(headers);
        return Ok((words[1].into(), words[3].into(), head.into(), body.into()));
    }
}

/// What the questions need of a NATS server: a stream called `name` over
/// `NAME.stream`, one that answers `NAME.echo` with what it got and two headers,
/// and one that hears `NAME.silent` and says nothing.
async fn answer_requests(url: &str, server: SocketAddr, name: &str) {
    let rest = url.split_once("://").unwrap().1;
    let user = rest.rsplit_once('@').and_then(|(u, _)| u.split_once(':'));
    let (user, pass) = user.unwrap_or(("", ""));
    let connect = serde_json::json!({
        "verbose": false, "pedantic": false, "headers": true, "user": user, "pass": pass,
    });
    let stream = serde_json::json!({
        "name": name, "subjects": [format!("{name}.stream")], "storage": "memory",
        "duplicate_window": 60_000_000_000_u64,
    })
    .to_string();
    let mut io = BufReader::new(TcpStream::connect(server).await.unwrap());
    let hello = format!(
        "CONNECT {connect}\r\nSUB {name}.echo 1\r\nSUB {name}.silent 2\r\nSUB {name}.made 3\r\n\
         PUB $JS.API.STREAM.CREATE.{name} {name}.made {}\r\n{stream}\r\n",
        stream.len()
    );
    io.write_all(hello.as_bytes()).await.unwrap();
    // The stream's API answers `made`, a message without a reply subject.
    let made = loop {
        let mut line = String::new();
        assert!(io.read_line(&mut line).await.unwrap() > 0);
        assert!(!line.starts_with("-ERR"), "{line}");
        if line.starts_with("MSG") {
            let mut body = String::new();
            io.read_line(&mut body).await.unwrap();
            break body;
        }
    };
    assert!(!made.contains("\"error\""), "{made}");
    let echo = format!("{name}.echo");
    tokio::spawn(async move {
        while let Ok((subject, answer_to, head, body)) = next_message(&mut io).await {
            if subject != echo {
                continue;
            }
            let asked = head.lines().find_map(|l| l.strip_prefix("X-Asked: "));
            let headers = "NATS/1.0\r\nX-Langs: one\r\nX-Langs: two\r\n\r\n";
            let body = format!("re: {body} {}", asked.unwrap_or("nothing"));
            let (h, all) = (headers.len(), headers.len() + body.len());
            let answer = format!("HPUB {answer_to} {h} {all}\r\n{headers}{body}\r\n");
            if io.write_all(answer.as_bytes()).await.is_err() {
                return;
            }
        }
    });
}

/// Every answer of a guest, each checked for its start.
async fn transcript(connector: &Connector, lang: &str, wasm: &[u8]) -> Option<Vec<String>> {
    let (mut url, server) = if connector.kind == "s3" {
        bucket().await
    } else {
        server(connector)?
    };
    if connector.kind == "redis" {
        url = scripting_user(server).await;
    }
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), wasm, connector.kind, &url, server).await;
    let table = format!("langs_{lang}_{}", std::process::id());
    if connector.kind == "nats" {
        answer_requests(&url, server, &table).await;
    }
    let mut answers = Vec::new();
    for (question, start) in connector.questions {
        let answer = ask(node, connector.route, question, &table).await;
        let answer = answer.replace(&table, "TABLE");
        assert!(
            answer.starts_with(start),
            "{lang}: {question}: {answer:?}, not {start:?}..."
        );
        answers.push(format!("{question}: {answer}"));
    }
    Some(answers)
}

/// The guest at this path, if it is built, against the Rust one.
async fn like_rust(connector: &Connector, lang: &str, guest: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(guest);
    let Some(wasm) = skips::built(&path) else {
        return;
    };
    let rust = guests::build_guest(connector.guest.0, connector.guest.1);
    // Each on a node, and with a table, of its own.
    let Some(want) = transcript(connector, &format!("rust_for_{lang}"), &rust).await else {
        return;
    };
    let got = transcript(connector, lang, &wasm).await.unwrap();
    assert_eq!(got, want, "{lang} answers otherwise than Rust");
}

/// The connector asked in each language.
macro_rules! in_each_language {
    ($connector:ident: $($lang:ident $guest:literal),* $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread")]
        async fn $lang() {
            super::like_rust(&super::$connector, stringify!($lang), $guest).await;
        }
    )*};
    ($($module:ident $connector:ident),* $(,)?) => {$(
        mod $module {
            in_each_language! { $connector:
                typescript "ts-fetch/ts_fetch.wasm",
                typescript_starlingmonkey "ts-fetch/ts_fetch-starlingmonkey.wasm",
                python "py-fetch/py_fetch.wasm",
                go "go-fetch/go_fetch.wasm",
                go_standard "go-fetch/go_fetch-std.wasm",
                c "c-fetch/c_fetch.wasm",
                zig "zig-fetch/zig_fetch.wasm",
            }
        }
    )*};
}

in_each_language!(postgres POSTGRES, mysql MYSQL, redis REDIS, nats NATS, s3 S3);
