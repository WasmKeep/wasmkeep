//! What a front does alike in every SDK that writes one: a script of requests, and of
//! WebSockets, asked of a small front in each language, on a node with actors in Rust.
//! What the node itself does is in front.rs and channels.rs; what an SDK's functions
//! answer, in crates/wasmkeep-sdk/src/front-vectors.txt.
//!
//! A new language: a front with the routes of tests/guests/sdk-front, and a test below.
//! With `WASMKEEP_REQUIRE_LANGS=1` (CI) one that is not built fails instead of being
//! skipped.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::fmt::Debug;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error, Message};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{
    Access, ActorConfig, ActorService, App, EgressPolicy, HttpComponent, ServeLimits,
};

#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;

type Socket = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;

/// What the front logs.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The front of one language, asked. What is not as it should be is told at the end,
/// all of it.
struct Asked {
    addr: SocketAddr,
    faults: Vec<String>,
}

struct Answer {
    status: u16,
    head: String,
    body: String,
}

impl Asked {
    fn check<T: PartialEq + Debug>(&mut self, what: &str, got: T, want: T) {
        if got != want {
            self.faults
                .push(format!("{what}: got {got:?}, not {want:?}"));
        }
    }

    async fn ask(&self, method: &str, path: &str, headers: &str, body: &str) -> Answer {
        let mut s = TcpStream::connect(self.addr).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: shop.example\r\n{headers}Content-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).await.unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let head = head.to_ascii_lowercase();
        let body = if head.contains("transfer-encoding: chunked") {
            unchunked(body)
        } else {
            body.to_owned()
        };
        Answer {
            status: head.split_whitespace().nth(1).unwrap().parse().unwrap(),
            head,
            body,
        }
    }

    /// A GET, and what it should answer.
    async fn get(&mut self, path: &str, headers: &str, status: u16, body: &str) {
        let r = self.ask("GET", path, headers, "").await;
        let what = format!("{path} {}", headers.trim_end());
        self.check(&what, (r.status, r.body.as_str()), (status, body));
        if r.head.contains("x-wasmkeep-") {
            self.faults.push(format!("{what}: {}", r.head));
        }
    }

    /// Opens a WebSocket: it, and the protocol that was chosen; or the status of the
    /// refusal.
    async fn open(&self, path: &str, headers: &[(&str, &str)]) -> Result<(Socket, String), u16> {
        let mut request = format!("ws://{}{path}", self.addr)
            .into_client_request()
            .unwrap();
        for (name, value) in headers {
            let name: tokio_tungstenite::tungstenite::http::HeaderName = name.parse().unwrap();
            request.headers_mut().insert(name, value.parse().unwrap());
        }
        match tokio_tungstenite::connect_async(request).await {
            Ok((socket, r)) => {
                let protocol = r.headers().get("sec-websocket-protocol");
                let protocol = protocol.map_or("", |v| v.to_str().unwrap()).to_owned();
                Ok((socket, protocol))
            }
            Err(Error::Http(r)) => Err(r.status().as_u16()),
            Err(e) => panic!("{path}: {e}"),
        }
    }
}

fn unchunked(mut rest: &str) -> String {
    let mut body = String::new();
    while let Some((size, tail)) = rest.split_once("\r\n") {
        let size = usize::from_str_radix(size, 16).unwrap();
        if size == 0 {
            break;
        }
        body.push_str(&tail[..size]);
        rest = &tail[size + 2..];
    }
    body
}

async fn next(socket: &mut Socket) -> Message {
    let next = tokio::time::timeout(Duration::from_secs(10), socket.next());
    next.await.expect("a message in time").unwrap().unwrap()
}

/// A server whose answer has a header twice.
async fn origin() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(s.read_u8().await.unwrap());
            }
            let answer = b"HTTP/1.1 200 OK\r\nX-Twice: one\r\nX-Twice: two\r\n\
                Content-Length: 5\r\nConnection: close\r\n\r\nhello";
            let _ = s.write_all(answer).await;
        }
    });
    url
}

async fn script(lang: &str, front: &[u8]) {
    let log = Log::default();
    let writer = log.clone();
    tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .init();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 40,
        // What an SDK answers, not how fast.
        cpu_budget: Duration::from_secs(1),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let egress = EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let component = guests::compile(&runtime, front);
    let front = HttpComponent::new(runtime.clone(), &component)
        .unwrap()
        .with_max_requests(10)
        .with_egress(egress)
        .with_env([("GREETING".to_owned(), "hello".to_owned())].into());
    let data = tempfile::tempdir().unwrap();
    let actor = guests::build_guest("tests/guests/test-actor", "test_actor");
    let room = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let mut config = ActorConfig::new(data.path());
    let mut classes = Vec::new();
    let of = |wasm: &[u8]| guests::compile(&runtime, wasm);
    let (of_actor, of_room) = (of(&actor), of(&room));
    for class in ["t", "r"] {
        classes.push((class.into(), of_actor.clone(), actor.clone()));
    }
    for class in ["room", "pusher", "edge", "directory", "relay"] {
        classes.push((class.into(), of_room.clone(), room.clone()));
        config.access.set(class, Access::Internal);
    }
    config.access.set("r", Access::Internal);
    // The stores that the clients of a front reach.
    let kv = guests::build_guest("../../examples/jobs/kv", "jobs_kv");
    let queue = guests::build_guest("../../examples/jobs/queue", "jobs_queue");
    let orders = guests::build_guest("../../examples/workflows/orders", "workflows_orders");
    let db = guests::build_guest("../../examples/patterns/db", "patterns_db");
    let ledger = guests::build_guest("../../examples/workflows/ledger", "workflows_ledger");
    let stores = [
        ("kv", kv),
        ("queue", queue),
        ("orders", orders),
        ("db", db),
        ("ledger", ledger),
    ];
    for (class, wasm) in stores {
        classes.push((class.into(), of(&wasm), wasm));
        config.access.set(class, Access::Internal);
    }
    let app = App {
        front: Some(front),
        actors: Some(ActorService::new(runtime, config, classes).unwrap()),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let stopped = async {
        let _ = stopped.await;
    };
    let serving = tokio::spawn(wasmkeep_server::serve_with(
        listener,
        app,
        stopped,
        ServeLimits::default(),
    ));
    let mut asked = Asked {
        addr,
        faults: Vec::new(),
    };
    requests(&mut asked, &log).await;
    sockets(&mut asked).await;
    channels(&mut asked).await;
    big_room(&mut asked).await;
    drop(stop);
    let _ = tokio::time::timeout(Duration::from_secs(20), serving).await;
    assert!(
        asked.faults.is_empty(),
        "{lang}:\n{}",
        asked.faults.join("\n")
    );
}

async fn requests(asked: &mut Asked, log: &Log) {
    let forged = "x-wasmkeep-caller: default/_front/main\r\n";
    asked
        .get("/who", "", 200, "outside shop.example http")
        .await;
    asked
        .get("/who", forged, 200, "outside shop.example http")
        .await;
    let https = "X-Forwarded-Proto: https, http\r\n";
    asked
        .get("/who", https, 200, "outside shop.example https")
        .await;
    asked.get("/self", "", 200, "default/_front/main").await;
    asked.get("/env", "", 200, "hello none").await;
    // What a component makes once, as it is built or starts, is the same in every
    // request: a language's own random numbers are not.
    let (one, two) = (
        asked.ask("GET", "/random", "", "").await,
        asked.ask("GET", "/random", "", "").await,
    );
    asked.check("/random", (one.status, one.body == two.body), (200, false));
    asked
        .get("/call?to=t/a&path=/opened", "", 200, "200:none")
        .await;
    // An internal class is for the front.
    asked
        .get("/call?to=r/a&path=/opened", "", 200, "200:none")
        .await;
    asked
        .get("/call?to=nowhere/x", "", 200, "invalid-address")
        .await;
    let all = "200:none | invalid-address | invalid-address | 200:none";
    asked.get("/calls", "", 200, all).await;
    asked.get("/unavailable", "", 500, "internal error\n").await;
    let url = origin().await;
    asked
        .get(&format!("/fetch?url={url}"), "", 200, "200:hello one")
        .await;
    // A front has the clients of what the app keeps in actors.
    let kv = "1 one | conflict: the key changed | 1";
    asked.get("/kv", "", 200, kv).await;
    let none = "directory: directory 404: no such map";
    asked.get("/kv-map", "", 200, none).await;
    let absent = "directory 404: no such map | answered 404: not a kv path";
    asked.get("/no-map", "", 200, absent).await;
    // The client brings the schema: the database's class runs no code of the app.
    let db = "1 9007199254740993 1 2 | statement 0: constraint error: \
              UNIQUE constraint failed: front.n";
    asked.get("/db", "", 200, db).await;
    asked.get("/queue", "", 200, "1 hello true false").await;
    let workflow = "no such workflow instance | false | cancelled";
    asked.get("/workflow", "", 200, workflow).await;
    let twice = "X-Twice: one\r\nX-Twice: two\r\n";
    asked.get("/twice", twice, 200, "one").await;
    asked.get("/nothing", "", 404, "not found").await;

    let r = asked.ask("GET", "/headers", "", "").await;
    let has = |h: &str| r.head.lines().filter(|l| l.starts_with(h)).count();
    let kept = [
        "content-type:",
        "content-type: a/b",
        "x-good: 1",
        "bad name",
        "x-after: 3",
    ]
    .map(has);
    asked.check(
        "/headers",
        (r.status, r.body.as_str(), kept),
        (200, "ok", [1, 1, 1, 0, 1]),
    );
    let long = "x".repeat(100_000);
    let r = asked
        .ask("POST", "/echo", "Content-Type: a/b\r\n", &long)
        .await;
    asked.check("/echo", (r.status, r.body.len()), (201, long.len()));
    asked.check("/echo type", r.head.contains("content-type: a/b"), true);
    // An error that the front does not catch: a 500 that says nothing of it, and
    // the log has it. The text is the node's, which answers for a front that stopped.
    asked
        .get("/fails", "", 500, "internal server error\n")
        .await;
    let log = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
    asked.check("/fails in the log", log.contains("sdk-test-secret"), true);
}

async fn sockets(asked: &mut Asked) {
    // A name with a space, and one with what is not ASCII, arrive whole.
    for (asks, name) in [
        ("lobby", "lobby"),
        ("a%20b", "a%20b"),
        ("caf%C3%A9", "caf%C3%A9"),
    ] {
        let path = format!("/ws/{asks}");
        match asked.open(&path, &[]).await {
            Ok((mut socket, _)) => {
                socket.send("hello".into()).await.unwrap();
                let echoed = next(&mut socket).await;
                asked.check(&path, echoed, Message::Text("hello".into()));
            }
            Err(e) => asked.faults.push(format!("{path}: {e}")),
        }
        let saw = format!("/call?to=r/{name}&path=/opened");
        asked.get(&saw, "", 200, "200:/ws?from=front").await;
    }
    // Refused by the actor, and by the node: an answer, never a socket.
    for (path, want) in [
        ("/ws/x?to=/refuse", 403),
        ("/ws/x?class=nowhere", 404),
        ("/ws/x?to=no-slash", 500),
    ] {
        let got = asked.open(path, &[]).await.map(|_| ());
        asked.check(path, got, Err(want));
    }
    // No upgrade, whoever says that it is one.
    asked.get("/ws/x", "", 404, "no websocket").await;
    let forged = "x-wasmkeep-upgrade: websocket\r\n";
    asked.get("/ws/x", forged, 404, "no websocket").await;
    let plain = "websocket upgrade required\n";
    asked.get("/hand-off-anything", "", 426, plain).await;
}

async fn channels(asked: &mut Asked) {
    const PROTOCOL: (&str, &str) = ("sec-websocket-protocol", "wasmkeep.channels.v1");
    asked
        .get("/channels", "", 400, "not a channel handshake\n")
        .await;
    // Not a plain WebSocket either way: neither takes the other's.
    let got = asked.open("/channels", &[]).await.map(|_| ());
    asked.check("/channels, a plain socket", got, Err(400));
    let got = asked.open("/ws/x", &[PROTOCOL]).await.map(|_| ());
    asked.check("/ws, a channel socket", got, Err(404));

    let cookie = ("cookie", "session=1");
    let (mut socket, protocol) = match asked.open("/channels", &[PROTOCOL, cookie]).await {
        Ok(open) => open,
        Err(e) => return asked.faults.push(format!("/channels: {e}")),
    };
    asked.check("/channels", protocol.as_str(), PROTOCOL.1);
    let control = |m: Message| -> Value { serde_json::from_str(m.to_text().unwrap()).unwrap() };
    let hello = control(next(&mut socket).await);
    asked.check("/channels says", hello["t"].as_str(), Some("hello"));
    // The front hands one over, seeing the kept cookie; the other is outside its paths.
    for (channel, path, want) in [(1, "/sub/lobby", "open"), (2, "/other", "refused")] {
        let sub = json!({"t": "sub", "c": channel, "p": path}).to_string();
        socket.send(Message::Text(sub.into())).await.unwrap();
        loop {
            let m = next(&mut socket).await;
            let Message::Text(_) = m else { continue };
            let said = control(m);
            if said["c"] == channel {
                asked.check(path, said["t"].as_str(), Some(want));
                break;
            }
        }
    }
    let mut data = vec![1, 0, 0, 0, 1];
    data.extend_from_slice(b"hello");
    socket
        .send(Message::Binary(data.clone().into()))
        .await
        .unwrap();
    loop {
        if let Message::Binary(got) = next(&mut socket).await {
            asked.check("/sub/lobby echoes", got.to_vec(), data);
            break;
        }
    }
    asked
        .get(
            "/call?to=r/lobby&path=/opened",
            "",
            200,
            "200:/ws?from=channel",
        )
        .await;
    // Another client's cookie: the front refuses each channel.
    let (mut socket, _) = asked.open("/channels", &[PROTOCOL]).await.unwrap();
    next(&mut socket).await;
    let sub = json!({"t": "sub", "c": 1, "p": "/sub/lobby"}).to_string();
    socket.send(Message::Text(sub.into())).await.unwrap();
    let said = control(next(&mut socket).await);
    asked.check(
        "/sub without a cookie",
        (said["t"].as_str(), said["s"].as_u64()),
        (Some("refused"), Some(401)),
    );
    asked.get("/sub/lobby", "", 404, "no channel").await;
}

/// A room that nobody opened before: the first tries can be refused, since the pusher
/// makes its group on an alarm.
async fn big_room(asked: &mut Asked) {
    let started = Instant::now();
    let mut socket = loop {
        match asked.open("/join?room=new&c=it's(me)", &[]).await {
            Ok((socket, _)) => break socket,
            Err(e) if started.elapsed() > Duration::from_secs(15) => {
                return asked.faults.push(format!("/join: {e}"));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };
    let ready: Value = serde_json::from_str(next(&mut socket).await.to_text().unwrap()).unwrap();
    asked.check("/join", ready["t"].as_str(), Some("ready"));
    // Why the directory gave no answer, as every client says it.
    let lost = "invalid address nowhere/x: no such actor class";
    asked
        .get("/join?room=new&c=a&directory=nowhere/x", "", 503, lost)
        .await;
    // Without a name an edge would send it back for ever.
    let nameless = "a client needs a name to join";
    asked.get("/join?room=new&c=", "", 503, nameless).await;
    let past = "/join?room=new&c=a&e=9007199254740992&n=1";
    asked.get(past, "", 503, "invalid browser position").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_python() {
    let Some(wasm) = built("py-front/py_front.wasm") else {
        return;
    };
    script("Python", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_go() {
    let Some(wasm) = built("go-front/go_front.wasm") else {
        return;
    };
    script("Go", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_standard_go() {
    let Some(wasm) = built("go-front/go_front-std.wasm") else {
        return;
    };
    script("standard Go", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_c() {
    let Some(wasm) = built("c-front/c_front.wasm") else {
        return;
    };
    script("C", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_zig() {
    let Some(wasm) = built("zig-front/zig_front.wasm") else {
        return;
    };
    script("Zig", &wasm).await;
}

/// A component that `file` of `tests/guests/` was built to.
fn built(file: &str) -> Option<Vec<u8>> {
    let guests = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/guests");
    skips::built(&guests.join(file))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_rust() {
    let wasm = guests::build_guest("tests/guests/sdk-front", "sdk_front");
    script("Rust", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_typescript() {
    let Some(wasm) = built("ts-fetch/front.wasm") else {
        return;
    };
    script("TypeScript", &wasm).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_front_in_typescript_on_starlingmonkey() {
    let Some(wasm) = built("ts-fetch/front-starlingmonkey.wasm") else {
        return;
    };
    script("TypeScript on StarlingMonkey", &wasm).await;
}
