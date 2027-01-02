//! Text and SQL values through a TypeScript actor, on both engines: the
//! bytes of an answer, the text of a request, header values, and what
//! `storage` gives for integers, blobs, NULL and awkward column names. The
//! guest (tests/guests/ts-text) also holds the engine's encoder and decoder
//! to the Encoding Standard from the inside, over text and bytes of every
//! kind: on QuickJS those are the SDK's, made of the engine's own base64.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
#[allow(dead_code)] // the Rust guests' builder: this guest is TypeScript
mod guests;

/// One answer: its status, its headers as sent, its body.
struct Answer {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Answer {
    /// Every value of header `name`, in order.
    fn header(&self, name: &str) -> Vec<&str> {
        self.head
            .lines()
            .filter_map(|l| l.split_once(": "))
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v)
            .collect()
    }
}

async fn ask(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Answer {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "{method} /actor/t/a{path} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        req.push_str(&format!("{name}: {value}\r\n"));
    }
    req.push_str("\r\n");
    let mut bytes = req.into_bytes();
    bytes.extend_from_slice(body);
    stream.write_all(&bytes).await.unwrap();
    let mut raw = vec![];
    stream.read_to_end(&mut raw).await.unwrap();
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(raw[..at].to_vec()).unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let mut body = raw[at + 4..].to_vec();
    // Joined before anything reads it: a chunk may end inside a character.
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let (mut joined, mut rest) = (vec![], &body[..]);
        loop {
            let end = rest.windows(2).position(|w| w == b"\r\n").unwrap();
            let n = usize::from_str_radix(std::str::from_utf8(&rest[..end]).unwrap().trim(), 16)
                .unwrap();
            if n == 0 {
                break;
            }
            joined.extend_from_slice(&rest[end + 2..end + 2 + n]);
            rest = &rest[end + 4 + n..];
        }
        body = joined;
    }
    Answer { status, head, body }
}

async fn get(addr: SocketAddr, path: &str) -> Answer {
    ask(addr, "GET", path, &[], b"").await
}

/// Builds the guest for `engine` and serves it as class `t`.
async fn serve(
    engine: &str,
    cpu_budget: Option<Duration>,
) -> (SocketAddr, oneshot::Sender<()>, tempfile::TempDir) {
    let data = tempfile::tempdir().unwrap();
    let output = data.path().join("text.wasm");
    let built = std::process::Command::new("node")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args([
            "sdks/typescript/bin/wasmkeep-ts.mjs",
            "build",
            "crates/wasmkeep-server/tests/guests/ts-text/actor.ts",
            "--engine",
            engine,
            "-o",
        ])
        .arg(&output)
        .status()
        .unwrap();
    assert!(built.success(), "building the guest for {engine}");
    let mut config = RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    };
    if let Some(budget) = cpu_budget {
        config.cpu_budget = budget;
    }
    let runtime = Runtime::new(&config).unwrap();
    let bytes = std::fs::read(output).unwrap();
    let classes = vec![("t".to_owned(), guests::compile(&runtime, &bytes), bytes)];
    let service =
        ActorService::new(runtime, ActorConfig::new(data.path().join("data")), classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    (addr, stop, data)
}

/// The engine's encoder and decoder against the Encoding Standard, written
/// out in the guest: random text and bytes of every range, short and long.
async fn the_engine_follows_the_standard(engine: &str) {
    // The book's own loops are slow in an interpreter: the budget is theirs.
    let (addr, _stop, _data) = serve(engine, Some(Duration::from_secs(20))).await;
    for from in (0..600).step_by(100) {
        let r = get(addr, &format!("/self?{from}-{}", from + 100)).await;
        assert_eq!(
            r.status,
            200,
            "{engine}: {}",
            String::from_utf8_lossy(&r.body)
        );
        assert_eq!(
            String::from_utf8_lossy(&r.body),
            "[]",
            "{engine}: seeds from {from}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quickjs_encodes_and_decodes_as_the_standard_says() {
    the_engine_follows_the_standard("quickjs").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn starlingmonkey_encodes_and_decodes_as_the_standard_says() {
    the_engine_follows_the_standard("starlingmonkey").await;
}

/// Text in and out: what the host receives is held to what Rust makes of the
/// same text.
async fn text_crosses_unchanged(engine: &str) {
    // The large answers take some 30 ms, more than the default on a slow machine.
    let (addr, _stop, _data) = serve(engine, Some(Duration::from_secs(2))).await;
    let long = |s: &str| s.repeat(300 / s.len() + 1);
    let mut texts: Vec<String> = [
        "",
        "x",
        "ok",
        "caf\u{e9}",
        "h\u{e9} \u{6f22} \u{1f600}",
        "\u{feff}bom",
        "%41 %u0041 100% +",
        "a\0b",
        "\u{7f}\u{80}\u{ff}\u{7ff}\u{800}\u{ffff}\u{10000}\u{10ffff}",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    for s in texts.clone() {
        if !s.is_empty() {
            texts.push(long(&s));
            texts.push(format!("{}{s}", long("x")));
        }
    }
    for text in &texts {
        let r = ask(addr, "POST", "/echo", &[], text.as_bytes()).await;
        assert_eq!(r.status, 200, "{engine}: {text:?}");
        // A leading byte order mark is part of the text, as in every SDK.
        assert_eq!(r.body, text.as_bytes(), "{engine}: echo of {text:?}");
        let r = ask(addr, "POST", "/bytes", &[], text.as_bytes()).await;
        assert_eq!(r.body, text.as_bytes(), "{engine}: bytes of {text:?}");
        let json =
            serde_json::to_string(&serde_json::json!({ "text": text, "n": 9007199254740991_i64 }))
                .unwrap();
        let r = ask(addr, "POST", "/echo-json", &[], json.as_bytes()).await;
        assert_eq!(r.status, 200, "{engine}: {text:?}");
        let back: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
        assert_eq!(back["text"], text.as_str(), "{engine}: json of {text:?}");
        assert_eq!(back["n"], 9007199254740991_i64);
    }
    // Bytes that are no UTF-8: each bad sequence is U+FFFD, as Rust reads it.
    for bad in [
        &[0xff_u8][..],
        &[0xc3, 0x28],
        &[0xe2, 0x82],
        &[0xed, 0xa0, 0x80],
        &[0xc0, 0xaf],
        &[0xf4, 0x90, 0x80, 0x80],
        &[0xf0, 0x9f, 0x98],
    ] {
        for body in [
            bad.to_vec(),
            [long("\u{e9}").as_bytes(), bad, b"tail"].concat(),
            [bad, long("x").as_bytes()].concat(),
        ] {
            let r = ask(addr, "POST", "/echo", &[], &body).await;
            assert_eq!(
                r.body,
                String::from_utf8_lossy(&body).as_bytes(),
                "{engine}: {body:?}"
            );
        }
    }
    // A lone surrogate of a JavaScript string leaves as U+FFFD.
    let r = get(addr, "/surrogates").await;
    assert_eq!(r.body, "a\u{fffd}b\u{fffd}\u{fffd}".as_bytes(), "{engine}");
    let r = get(addr, "/surrogates?long").await;
    assert_eq!(
        r.body,
        format!("a\u{fffd}b\u{fffd}{}\u{fffd}", "\u{e9}x".repeat(200)).as_bytes(),
        "{engine}"
    );
    // Nothing at all, as text, as bytes and as a status alone; and to HEAD.
    for (path, status) in [
        ("/nothing", 200),
        ("/nothing?bytes", 200),
        ("/nothing?status", 204),
    ] {
        let r = get(addr, path).await;
        assert_eq!((r.status, r.body.len()), (status, 0), "{engine}: {path}");
        assert_eq!(
            r.header("content-type"),
            ["text/plain; charset=utf-8"],
            "{engine}: {path}"
        );
    }
    let r = ask(addr, "HEAD", "/surrogates", &[], b"").await;
    assert_eq!((r.status, r.body.len()), (200, 0), "{engine}: HEAD");
    // Large answers, past the size the SDK converts in one piece (3 << 16
    // characters), in text of one, two, three and four bytes a character.
    for (unit, encoded, count) in [
        ("x", "x", 450_000),
        ("\u{e9}x", "%C3%A9x", 220_000),
        ("\u{6f22}", "%E6%BC%A2", 200_000),
        ("\u{1f600}a", "%F0%9F%98%80a", 70_000),
    ] {
        let r = get(addr, &format!("/large?{encoded},{count}")).await;
        assert_eq!(r.status, 200, "{engine}: {unit:?}");
        assert_eq!(r.body.len(), unit.len() * count, "{engine}: {unit:?}");
        assert!(
            r.body == unit.repeat(count).as_bytes(),
            "{engine}: large answer of {unit:?} differs"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_crosses_a_quickjs_actor_unchanged() {
    text_crosses_unchanged("quickjs").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_crosses_a_starlingmonkey_actor_unchanged() {
    text_crosses_unchanged("starlingmonkey").await;
}

/// Headers both ways, and what `storage` gives.
async fn headers_and_sql_values(engine: &str) {
    let (addr, _stop, _data) = serve(engine, None).await;
    let r = ask(
        addr,
        "GET",
        "/headers",
        &[
            ("X-Many", "1"),
            ("x-many", "2"),
            ("X-Text", "caf\u{e9} \u{6f22}"),
            ("constructor", "c"),
        ],
        b"",
    )
    .await;
    assert_eq!(
        r.status,
        201,
        "{engine}: {}",
        String::from_utf8_lossy(&r.body)
    );
    assert_eq!(r.header("content-type"), ["text/x-test"], "{engine}");
    assert_eq!(r.header("x-plain"), ["a"], "{engine}");
    assert_eq!(r.header("x-text"), ["caf\u{e9} \u{6f22}"], "{engine}");
    assert_eq!(r.header("set-cookie"), ["a=1", "b=2"], "{engine}");
    let seen: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(seen["all"], serde_json::json!(["1", "2"]), "{engine}");
    assert_eq!(seen["first"]["x-many"], "1", "{engine}");
    assert_eq!(seen["first"]["x-text"], "caf\u{e9} \u{6f22}", "{engine}");
    assert_eq!(seen["first"]["constructor"], "c", "{engine}");
    let list = seen["list"].as_array().unwrap();
    let many: Vec<_> = list
        .iter()
        .filter(|p| p[0] == "x-many")
        .map(|p| p[1].as_str().unwrap())
        .collect();
    assert_eq!(many, ["1", "2"], "{engine}");

    // Half an emoji, as cutting a text leaves it: U+FFFD, on both engines.
    let r = get(addr, "/half-an-emoji").await;
    let said = String::from_utf8_lossy(&r.body).into_owned();
    assert_eq!(r.status, 200, "{engine}: {said}");
    let got: serde_json::Value = serde_json::from_str(&said).unwrap();
    let want = serde_json::json!({
        "rows": [[["bound", "a\u{fffd}"], ["written", "a\u{fffd}"], ["n", 2]]],
        "sent": [false, "gone"],
    });
    assert_eq!(got, want, "{engine}");

    let r = get(addr, "/sql").await;
    assert_eq!(
        r.status,
        200,
        "{engine}: {}",
        String::from_utf8_lossy(&r.body)
    );
    let got: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    let want = serde_json::json!({
        "changed": 2,
        "edges": [[
            ["a", 9007199254740991_i64], ["b", "9007199254740992n"], ["c", -9007199254740991_i64], ["d", "-9007199254740992n"],
            ["e", "9223372036854775807n"], ["f", "-9223372036854775808n"], ["g", 0], ["h", 1.5], ["i", 2],
        ]],
        "kinds": [[["n", null], ["t", "h\u{e9} \u{6f22} \u{1f600}"], ["e", ""], ["b", "blob:0.255.16"], ["z", "blob:"]]],
        "proto": [[["a", 4], ["__proto__", 2], ["b", 3]]],
        "own": [[true, true]],
        "none": [],
        "stored": [
            [["a", 9007199254740991_i64], ["b", "9007199254740992n"], ["ta", "integer"], ["tb", "integer"]],
            [["a", "blob:0.255"], ["b", null], ["ta", "blob"], ["tb", "null"]],
        ],
        "bound": [[["a", "real"], ["b", "integer"], ["c", "text"], ["d", "\u{1f600}"]]],
    });
    assert_eq!(got, want, "{engine}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headers_and_sql_values_on_quickjs() {
    headers_and_sql_values("quickjs").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headers_and_sql_values_on_starlingmonkey() {
    headers_and_sql_values("starlingmonkey").await;
}

/// QuickJS frees what nothing holds at once, and what holds itself only when
/// its collector runs, some hundreds of KB later: that is memory of every
/// resident actor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_is_freed_when_its_event_ends() {
    let (addr, _stop, _data) = serve("quickjs", None).await;
    for (path, body) in [
        ("/nothing", ""),
        ("/echo", "text"),
        ("/echo-json", "[1]"),
        ("/bytes", "bytes"),
        ("/headers", ""),
        ("/sql", ""),
        ("/half-an-emoji", ""),
        ("/unknown", "not read"),
    ] {
        let r = ask(addr, "POST", path, &[("X-A", "1")], body.as_bytes()).await;
        assert!(r.status < 500, "{path}: {}", r.status);
    }
    let held = get(addr, "/held").await;
    assert_eq!(String::from_utf8_lossy(&held.body), "[]");
}
