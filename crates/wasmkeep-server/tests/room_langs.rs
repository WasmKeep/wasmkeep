//! A big room's client (ADR 0040) in every SDK that has one beside Rust: an actor
//! of each language publishes into a real room (tests/guests/room-scaling) and
//! reads its history, and all of them answer the same (`room.*` in
//! tests/guests/*-fetch). The bytes are fixed by the SDKs' own tests, against
//! crates/wasmkeep-sdk/src/broadcast/unicode-vectors.txt.
//!
//! The guests are prebuilt: a missing one is skipped, or fails with
//! `WASMKEEP_REQUIRE_LANGS=1`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{Access, ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

const ROOM: [&str; 5] = ["room", "pusher", "edge", "directory", "relay"];

/// The questions, in order, and the answers; a time is `AT`.
const QUESTIONS: &[(&str, &str)] = &[
    ("publish", "1.1 1.2"),
    // The first message's id again: the room keeps what it has.
    ("again", "1.1 1.3"),
    ("head", "head 1.3 lost - reset - more false"),
    (
        "history",
        "head 1.3 lost - reset - more false | 1.1 x plain | 1.2 \u{feff}x \u{feff}body | 1.3 - third",
    ),
    (
        "after",
        "head 1.3 lost - reset - more true | 1.2 \u{feff}x \u{feff}body",
    ),
    ("last", "head 1.3 lost - reset - more false | 1.3 - third"),
    // A position the room has not reached.
    ("elsewhere", "room answered 400"),
    (
        "page",
        r#"{"head":{"e":1,"n":3},"more":false,"messages":[{"position":{"e":1,"n":3},"at":AT,"body":"third"}]}"#,
    ),
    ("empty", "room answered 400"),
    ("nowhere", "invalid address nobody/a: no such actor class"),
];

async fn start(data: &Path, wasm: &[u8]) -> SocketAddr {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let mut config = ActorConfig::new(data);
    config.wall_per_event = Duration::from_secs(30);
    let room = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let component = guests::compile(&runtime, &room);
    let mut classes = Vec::new();
    for class in ROOM {
        config.access.set(class, Access::Internal);
        classes.push((class.to_owned(), component.clone(), room.clone()));
    }
    let component = guests::compile(&runtime, wasm);
    classes.push(("langs".into(), component, wasm.to_vec()));
    let service = ActorService::new(runtime, config, classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve(
        listener,
        service,
        std::future::pending(),
    ));
    addr
}

async fn ask(node: SocketAddr, question: &str) -> String {
    let mut stream = TcpStream::connect(node).await.unwrap();
    // HTTP/1.0: an answer without chunks.
    let request = format!("GET /actor/langs/a/room/{question}?r HTTP/1.0\r\nHost: t\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.contains(" 200 "), "{question}: {raw}");
    let Some((before, after)) = body.split_once("\"at\":") else {
        return body.to_owned();
    };
    let rest = after.trim_start_matches(|c: char| c.is_ascii_digit());
    format!("{before}\"at\":AT{rest}")
}

async fn answers(lang: &str, guest: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(guest);
    let wasm = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!("{lang}: {} not built; skipping", path.display());
            return;
        }
        Err(e) => panic!("{lang}: {}: {e}", path.display()),
    };
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &wasm).await;
    for (question, want) in QUESTIONS {
        assert_eq!(&ask(node, question).await, want, "{lang}: {question}");
    }
}

macro_rules! in_each_language {
    ($($lang:ident $guest:literal),* $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread")]
        async fn $lang() {
            answers(stringify!($lang), $guest).await;
        }
    )*};
}

in_each_language! {
    typescript "ts-fetch/ts_fetch.wasm",
    typescript_starlingmonkey "ts-fetch/ts_fetch-starlingmonkey.wasm",
    python "py-fetch/py_fetch.wasm",
    go "go-fetch/go_fetch.wasm",
    go_standard "go-fetch/go_fetch-std.wasm",
    c "c-fetch/c_fetch.wasm",
    zig "zig-fetch/zig_fetch.wasm",
}
