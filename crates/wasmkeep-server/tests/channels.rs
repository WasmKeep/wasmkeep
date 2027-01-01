//! Channels on one node (ADR 0050): several actors over one WebSocket,
//! each channel authorised by the front, flowing, slowing and closing on
//! its own, within the socket's and the node's limits.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, App, ChannelLimits, HttpComponent};

#[path = "support/guests.rs"]
mod guests;

fn front_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-front", "test_front"))
}

fn actor_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"))
}

struct Node {
    addr: SocketAddr,
    service: ActorService,
    app: App,
    _data: tempfile::TempDir,
    _stop: tokio::sync::oneshot::Sender<()>,
}

/// Short timings, so stalls and idles show within a test.
fn quick() -> ChannelLimits {
    ChannelLimits {
        stalled: Duration::from_millis(600),
        idle: Duration::from_secs(5),
        check_every: Duration::from_millis(50),
        ..ChannelLimits::default()
    }
}

async fn start(channels: ChannelLimits, tweak: impl FnOnce(&mut ActorConfig)) -> Node {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 40,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let data = tempfile::tempdir().unwrap();
    let front = HttpComponent::new(runtime.clone(), &guests::compile(&runtime, front_wasm()))
        .unwrap()
        .with_max_requests(wasmkeep_server::fds::default_front_requests(40));
    let component = guests::compile(&runtime, actor_wasm());
    let mut config = ActorConfig::new(data.path());
    config.channels = channels;
    tweak(&mut config);
    let service = ActorService::new(
        runtime.clone(),
        config,
        vec![("t".into(), component, actor_wasm().to_vec())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let app = App {
        front: Some(front),
        actors: Some(service.clone()),
    };
    tokio::spawn(wasmkeep_server::serve(listener, app.clone(), async {
        let _ = stopped.await;
    }));
    Node {
        addr,
        service,
        app,
        _data: data,
        _stop: stop,
    }
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Opens a channel socket at `path`, offering the protocol, with `extra`
/// headers. `Err` carries the status of a refused handshake.
async fn connect(
    addr: SocketAddr,
    path: &str,
    extra: &[(&str, &str)],
) -> Result<(Ws, Option<String>), u16> {
    let mut req = format!("ws://{addr}{path}").into_client_request().unwrap();
    req.headers_mut().insert(
        "sec-websocket-protocol",
        "wasmkeep.channels.v1".parse().unwrap(),
    );
    req.headers_mut()
        .insert("origin", "https://app.example".parse().unwrap());
    for (k, v) in extra {
        req.headers_mut().append(
            hyper::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            v.parse().unwrap(),
        );
    }
    match tokio_tungstenite::connect_async(req).await {
        Ok((ws, response)) => {
            let protocol = response
                .headers()
                .get("sec-websocket-protocol")
                .map(|v| v.to_str().unwrap().to_owned());
            Ok((ws, protocol))
        }
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => Err(r.status().as_u16()),
        Err(tokio_tungstenite::tungstenite::Error::Protocol(_)) => Err(101),
        Err(e) => panic!("{e}"),
    }
}

/// A channel socket at `/chan` that listed `/sub/*`, its `hello` read.
async fn channel_socket(node: &Node) -> Ws {
    let (mut ws, protocol) = connect(node.addr, "/chan", &[]).await.unwrap();
    assert_eq!(protocol.as_deref(), Some("wasmkeep.channels.v1"));
    let hello = next(&mut ws).await;
    assert_eq!(hello.control()["t"], "hello");
    ws
}

#[derive(Debug, Clone, PartialEq)]
enum Frame {
    Control(Value),
    Data(u32, bool, Vec<u8>),
    Closed(u16, String),
}

impl Frame {
    fn control(&self) -> &Value {
        match self {
            Frame::Control(v) => v,
            other => panic!("not a control frame: {other:?}"),
        }
    }
}

async fn next(ws: &mut Ws) -> Frame {
    let f = next_within(ws, Duration::from_secs(10))
        .await
        .expect("a frame in time");
    if std::env::var_os("CHANNEL_TRACE").is_some() {
        eprintln!("<- {f:?}");
    }
    f
}

async fn next_within(ws: &mut Ws, wait: Duration) -> Option<Frame> {
    loop {
        let msg = match tokio::time::timeout(wait, ws.next()).await {
            Err(_) => return None,
            Ok(None) => return Some(Frame::Closed(1006, String::new())),
            Ok(Some(Err(_))) => return Some(Frame::Closed(1006, String::new())),
            Ok(Some(Ok(m))) => m,
        };
        return Some(match msg {
            Message::Text(t) => Frame::Control(serde_json::from_str(&t).unwrap()),
            Message::Binary(b) => {
                let c = u32::from_be_bytes([b[1], b[2], b[3], b[4]]);
                Frame::Data(c, b[0] == 1, b[5..].to_vec())
            }
            Message::Close(f) => Frame::Closed(
                f.as_ref().map_or(1005, |f| u16::from(f.code)),
                f.map(|f| f.reason.to_string()).unwrap_or_default(),
            ),
            _ => continue,
        });
    }
}

/// Reads until a control frame of type `t` for channel `c`, keeping the
/// others it read. One already kept (read while waiting for another, as
/// channels open concurrently and in no set order) is taken from `seen`
/// first.
async fn until(ws: &mut Ws, t: &str, c: u32, seen: &mut Vec<Frame>) -> Value {
    if let Some(i) = seen
        .iter()
        .position(|f| matches!(f, Frame::Control(v) if v["t"] == t && v["c"] == c))
    {
        return seen.remove(i).control().clone();
    }
    loop {
        let f = next(ws).await;
        if let Frame::Control(v) = &f
            && v["t"] == t
            && v["c"] == c
        {
            return v.clone();
        }
        if let Frame::Closed(..) = f {
            panic!("socket closed waiting for {t} {c}: {f:?}; seen {seen:?}");
        }
        seen.push(f);
    }
}

async fn ctl(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

async fn data(ws: &mut Ws, c: u32, text: &str) {
    let mut b = vec![1];
    b.extend_from_slice(&c.to_be_bytes());
    b.extend_from_slice(text.as_bytes());
    ws.send(Message::Binary(b.into())).await.unwrap();
}

/// The data frames a socket gets: `want` of them, then whatever more comes
/// in a quiet half second (none should), with any read past earlier
/// waits (`seen`), as (channel, text).
async fn echoes(ws: &mut Ws, seen: &mut Vec<Frame>, want: usize) -> Vec<(u32, String)> {
    let text = |c: u32, d: Vec<u8>| (c, String::from_utf8(d).unwrap());
    let mut got: Vec<_> = seen
        .drain(..)
        .filter_map(|f| match f {
            Frame::Data(c, _, d) => Some(text(c, d)),
            _ => None,
        })
        .collect();
    while got.len() < want {
        match next(ws).await {
            Frame::Data(c, _, d) => got.push(text(c, d)),
            Frame::Closed(..) => panic!("closed with {got:?}"),
            Frame::Control(_) => {}
        }
    }
    while let Some(f) = next_within(ws, Duration::from_millis(500)).await {
        if let Frame::Data(c, _, d) = f {
            got.push(text(c, d));
        }
    }
    got
}

async fn http_get(addr: SocketAddr, path: &str) -> String {
    http(addr, "GET", path).await
}

/// The close callbacks `t/<name>` saw reach `n` within a few seconds.
async fn closes_reach(addr: SocketAddr, name: &str, n: u32) {
    let mut raw = String::new();
    for _ in 0..100 {
        raw = http(addr, "POST", &format!("/actor/t/{name}/ws-closed")).await;
        if raw.contains(&format!("\r\n{n}\n")) || raw.contains(&format!("\r\n{n}\r\n")) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} never saw {n} closes: {raw}");
}

async fn http(addr: SocketAddr, method: &str, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(
        format!(
            "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut raw = String::new();
    s.read_to_string(&mut raw).await.unwrap();
    raw
}

/// The socket sessions in use reach `n` within a few seconds.
async fn sessions_reach(node: &Node, n: usize) {
    for _ in 0..200 {
        if node.service.socket_sessions() == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "sessions {} never reached {n}",
        node.service.socket_sessions()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_protocol_is_selected_only_when_the_front_accepts() {
    let node = start(quick(), |_| {}).await;
    // Accepted: 101 with the protocol, and `hello` first.
    let (mut ws, protocol) = connect(node.addr, "/chan", &[]).await.unwrap();
    assert_eq!(protocol.as_deref(), Some("wasmkeep.channels.v1"));
    let hello = next(&mut ws).await;
    assert_eq!(
        hello.control(),
        &json!({"t":"hello","v":1,"max":32,"pending":4,"w":65536,"m":16})
    );
    // A front that does not accept: its answer, no protocol.
    assert_eq!(
        connect(node.addr, "/chan?refuse", &[]).await.unwrap_err(),
        403
    );
    // A front that answers anything else: the client's answer (a 200 is
    // not a handshake a client takes).
    assert!(connect(node.addr, "/other", &[]).await.is_err());
    // A hand-off answered to a channel handshake is a broken answer.
    assert_eq!(
        connect(node.addr, "/chan?broken", &[]).await.unwrap_err(),
        500
    );
    // A client's own mark or accept headers change nothing.
    let (mut ws2, _) = connect(
        node.addr,
        "/chan",
        &[
            ("x-wasmkeep-upgrade", "channel"),
            ("x-wasmkeep-channels", "v1"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(next(&mut ws2).await.control()["t"], "hello");
    // Under `/actor/` the protocol is never selected: a plain socket, which
    // a client that asked for the protocol fails, as a browser does.
    assert_eq!(
        connect(node.addr, "/actor/t/x/ws", &[]).await.unwrap_err(),
        101
    );
    drop((ws, ws2));
    sessions_reach(&node, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn zero_channels_per_socket_turns_channels_off() {
    let node = start(
        ChannelLimits {
            per_socket: 0,
            ..quick()
        },
        |_| {},
    )
    .await;
    // The front sees a plain upgrade, so `/chan` refuses it.
    assert_eq!(connect(node.addr, "/chan", &[]).await.unwrap_err(), 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_channels_one_slow_the_other_keeps_flowing() {
    let node = start(quick(), |_| {}).await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    // Channel 1 takes one message and gives no credit; channel 2 is ample.
    ctl(&mut ws, json!({"t":"sub","c":1,"p":"/sub/slow","m":1})).await;
    ctl(&mut ws, json!({"t":"sub","c":2,"p":"/sub/fast"})).await;
    until(&mut ws, "open", 1, &mut seen).await;
    until(&mut ws, "open", 2, &mut seen).await;
    // The slow channel's actor echoes more than the client takes.
    for i in 0..10 {
        data(&mut ws, 1, &format!("slow {i}")).await;
    }
    // The fast one flows meanwhile, message for message.
    let mut slow_data = 0;
    for i in 0..20 {
        data(&mut ws, 2, &format!("fast {i}")).await;
        loop {
            match next(&mut ws).await {
                Frame::Data(2, true, b) => {
                    assert_eq!(b, format!("fast {i}").as_bytes());
                    break;
                }
                Frame::Data(1, _, _) => slow_data += 1,
                Frame::Control(v) if v["t"] == "credit" => {}
                other => panic!("unexpected {other:?}"),
            }
        }
    }
    // Channel 1 sent no more than its window (one message).
    assert!(slow_data <= 1, "{slow_data}");
    // After the stall limit, channel 1 alone closes, with its actor's close.
    let closed = until(&mut ws, "closed", 1, &mut seen).await;
    assert_eq!(closed["code"], 1008);
    assert_eq!(closed["r"], "stalled");
    data(&mut ws, 2, "still").await;
    loop {
        match next(&mut ws).await {
            Frame::Data(2, _, b) => {
                assert_eq!(b, b"still");
                break;
            }
            Frame::Control(v) if v["t"] == "credit" => {}
            Frame::Data(1, _, _) => panic!("data after closed"),
            other => panic!("unexpected {other:?}"),
        }
    }
    // The slow channel's actor saw its close event.
    closes_reach(node.addr, "slow", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actors_close_reaches_a_channel_without_credit_at_once() {
    let node = start(quick(), |_| {}).await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    // The actor fills its queue in its open event and closes (4802): the
    // client has a window of one message and gives no credit.
    ctl(
        &mut ws,
        json!({"t":"sub","c":3,"p":"/sub/full?to=%2Fslow-close","m":1}),
    )
    .await;
    let closed = until(&mut ws, "closed", 3, &mut seen).await;
    assert_eq!(
        (closed["code"].as_u64(), closed["r"].as_str()),
        (Some(4802), Some("slow"))
    );
    assert!(
        seen.iter()
            .filter(|f| matches!(f, Frame::Data(3, ..)))
            .count()
            <= 1
    );
    // Nothing for that number after its terminal frame.
    assert!(
        next_within(&mut ws, Duration::from_millis(300))
            .await
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_sub_is_decided_by_the_front_alone() {
    let node = start(quick(), |_| {}).await;
    let (mut ws, _) = connect(
        node.addr,
        "/chan?paths=/sub/*&keep=cookie",
        &[
            ("cookie", "session=1"),
            ("authorization", "Bearer secret"),
            ("x-proxy-user", "alice"),
        ],
    )
    .await
    .unwrap();
    next(&mut ws).await;
    let mut seen = Vec::new();
    // Outside the listed paths, or under `/actor/`: refused before any
    // front runs.
    for (c, p) in [
        (1, "/other"),
        (2, "/actor/t/x/ws"),
        (3, "/sub/../actor/t/x"),
        (4, "/%61ctor/t/x"),
    ] {
        ctl(&mut ws, json!({"t":"sub","c":c,"p":p})).await;
        let r = until(&mut ws, "refused", c, &mut seen).await;
        assert_eq!(r["s"], 403, "{p}");
    }
    // The front refuses one sub with its status and Retry-After...
    ctl(
        &mut ws,
        json!({"t":"sub","c":5,"p":"/sub/a?status=401&retry=7"}),
    )
    .await;
    let r = until(&mut ws, "refused", 5, &mut seen).await;
    assert_eq!((r["s"].as_u64(), r["a"].as_u64()), (Some(401), Some(7)));
    // ...and admits the next one.
    ctl(&mut ws, json!({"t":"sub","c":6,"p":"/sub/seen"})).await;
    until(&mut ws, "open", 6, &mut seen).await;
    // It saw the mark, `Host`, `Origin` and the kept cookie: nothing else
    // of the client's, not its authorization nor a proxy's header.
    let opened = http_get(node.addr, "/actor/t/seen/opened").await;
    let path = opened
        .lines()
        .find(|l| l.contains("h="))
        .unwrap_or_else(|| panic!("{opened}"))
        .trim()
        .to_owned();
    assert!(path.contains("mark=channel"), "{path}");
    let names = path.split("h=").nth(1).unwrap().replace("%2C", ",");
    // (`Host` reaches a front as the request's authority, not a header.)
    assert_eq!(names, "cookie,origin,x-wasmkeep-upgrade", "{path}");
    // A plain upgrade with a forged mark is still a plain upgrade: the
    // front sees `websocket` and refuses to hand it off.
    let mut req = format!("ws://{}/sub/x", node.addr)
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("x-wasmkeep-upgrade", "channel".parse().unwrap());
    match tokio_tungstenite::connect_async(req).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 403),
        other => panic!("{:?}", other.map(|_| ())),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_reaches_only_its_own_channel() {
    let node = start(quick(), |_| {}).await;
    let mut a = channel_socket(&node).await;
    let mut b = channel_socket(&node).await;
    // What each socket read past the frame it waited for.
    let (mut seen_a, mut seen_b) = (Vec::new(), Vec::new());
    // The same numbers on two sockets, different actors. Subs open
    // concurrently: the front holds the first, so its `open` comes after
    // the second's.
    ctl(&mut a, json!({"t":"sub","c":1,"p":"/sub/one?delay=300"})).await;
    ctl(&mut a, json!({"t":"sub","c":2,"p":"/sub/two"})).await;
    ctl(&mut b, json!({"t":"sub","c":1,"p":"/sub/three"})).await;
    until(&mut a, "open", 1, &mut seen_a).await;
    until(&mut a, "open", 2, &mut seen_a).await;
    until(&mut b, "open", 1, &mut seen_b).await;
    // A distinct payload on each channel, the same channel number on both
    // sockets: each actor echoes what it got, on its own channel only.
    data(&mut a, 1, "to one").await;
    data(&mut a, 2, "to two").await;
    data(&mut b, 1, "to three").await;
    let mut got_a = echoes(&mut a, &mut seen_a, 2).await;
    got_a.sort();
    assert_eq!(
        got_a,
        vec![(1, "to one".to_owned()), (2, "to two".to_owned())],
        "socket a, exactly its own two echoes"
    );
    assert_eq!(
        echoes(&mut b, &mut seen_b, 1).await,
        vec![(1, "to three".to_owned())],
        "socket b, exactly its own echo"
    );
    // A text message shaped like a control frame, on a plain socket,
    // reaches the actor as a message (it echoes it).
    let (mut plain, _) =
        tokio_tungstenite::connect_async(format!("ws://{}/actor/t/plain/ws", node.addr))
            .await
            .unwrap();
    let shaped = r#"{"t":"sub","c":1,"p":"/sub/x"}"#;
    plain.send(Message::Text(shaped.into())).await.unwrap();
    loop {
        if let Some(Ok(Message::Text(t))) = plain.next().await {
            assert_eq!(t.as_str(), shaped);
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_channel_per_actor_and_a_pending_channel_has_one_terminal_frame() {
    let node = start(quick(), |_| {}).await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    // Two subs whose paths resolve to one actor: one is 409.
    ctl(&mut ws, json!({"t":"sub","c":1,"p":"/sub/same?x=1"})).await;
    ctl(&mut ws, json!({"t":"sub","c":2,"p":"/sub/same?x=2"})).await;
    let mut outcomes = Vec::new();
    while outcomes.len() < 2 {
        if let Frame::Control(v) = next(&mut ws).await
            && (v["t"] == "open" || v["t"] == "refused")
        {
            outcomes.push(v);
        }
    }
    assert_eq!(outcomes.iter().filter(|v| v["t"] == "open").count(), 1);
    let refused = outcomes.iter().find(|v| v["t"] == "refused").unwrap();
    assert_eq!(
        (refused["s"].as_u64(), refused["a"].as_u64()),
        (Some(409), Some(1))
    );
    // Unsub of a pending channel: `closed` 1000 at once, and nothing after
    // it, not even when the actor accepts later.
    ctl(&mut ws, json!({"t":"sub","c":3,"p":"/sub/late?delay=300"})).await;
    ctl(&mut ws, json!({"t":"unsub","c":3})).await;
    let closed = until(&mut ws, "closed", 3, &mut seen).await;
    assert_eq!(closed["code"], 1000);
    while let Some(f) = next_within(&mut ws, Duration::from_millis(800)).await {
        if let Frame::Control(v) = &f {
            assert_ne!(v["c"], 3, "a frame after the terminal one: {v}");
        }
    }
    // The late actor accepted, then got its close event.
    closes_reach(node.addr, "late", 1).await;
    // Stale frames below the mark are dropped; a frame above it closes.
    ctl(&mut ws, json!({"t":"credit","c":3,"n":10})).await;
    ctl(&mut ws, json!({"t":"unsub","c":2})).await;
    ctl(&mut ws, json!({"t":"credit","c":99,"n":10})).await;
    loop {
        match next(&mut ws).await {
            Frame::Closed(code, _) => {
                assert_eq!(code, 1002);
                break;
            }
            Frame::Control(v) => assert_ne!(v["c"], 3),
            Frame::Data(..) => {}
        }
    }
    // Every session back: the socket's and each channel's.
    sessions_reach(&node, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_per_socket_are_counted_as_the_record_says() {
    let node = start(
        ChannelLimits {
            per_socket: 6,
            ..quick()
        },
        |_| {},
    )
    .await;
    let mut ws = channel_socket(&node).await;
    // Six subs at once, each held 500 ms by the front: four in flight at
    // most, the others refused 503 with a of 1.
    for c in 1..=6 {
        ctl(
            &mut ws,
            json!({"t":"sub","c":c,"p":format!("/sub/n{c}?delay=500")}),
        )
        .await;
    }
    let mut open = 0;
    let mut refused = 0;
    while open + refused < 6 {
        if let Frame::Control(v) = next(&mut ws).await {
            match v["t"].as_str() {
                Some("open") => open += 1,
                Some("refused") => {
                    assert_eq!(
                        (v["s"].as_u64(), v["a"].as_u64()),
                        (Some(503), Some(1)),
                        "{v}"
                    );
                    refused += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!((open, refused), (4, 2));
    // Sessions: one for the socket and one per channel.
    assert_eq!(node.service.socket_sessions(), 5);
    // The channel count: pending and open count, up to 6.
    let mut seen = Vec::new();
    ctl(&mut ws, json!({"t":"sub","c":7,"p":"/sub/n7"})).await;
    ctl(&mut ws, json!({"t":"sub","c":8,"p":"/sub/n8"})).await;
    until(&mut ws, "open", 7, &mut seen).await;
    until(&mut ws, "open", 8, &mut seen).await;
    ctl(&mut ws, json!({"t":"sub","c":9,"p":"/sub/n9"})).await;
    let r = until(&mut ws, "refused", 9, &mut seen).await;
    assert_eq!(r["s"], 503);
    // A flood of control frames closes the socket (1008, control).
    for _ in 0..80 {
        ctl(&mut ws, json!({"t":"nothing"})).await;
    }
    loop {
        if let Frame::Closed(code, reason) = next(&mut ws).await {
            assert_eq!((code, reason.as_str()), (1008, "control"));
            break;
        }
    }
    sessions_reach(&node, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_past_its_window_loses_that_channel_only() {
    let node = start(
        ChannelLimits {
            inbound_messages: 1,
            ..quick()
        },
        |_| {},
    )
    .await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    ctl(&mut ws, json!({"t":"sub","c":1,"p":"/sub/greedy"})).await;
    ctl(&mut ws, json!({"t":"sub","c":2,"p":"/sub/polite"})).await;
    until(&mut ws, "open", 1, &mut seen).await;
    until(&mut ws, "open", 2, &mut seen).await;
    // Messages cost one each: two before any credit is one too many. The
    // window comes back once the actor has handled a message, so the first
    // holds it (`hush:N`, not echoed) and no credit can return before the
    // next ones arrive.
    data(&mut ws, 1, "hush:3000").await;
    for _ in 0..2 {
        data(&mut ws, 1, "").await;
    }
    let closed = until(&mut ws, "closed", 1, &mut seen).await;
    assert_eq!(
        (closed["code"].as_u64(), closed["r"].as_str()),
        (Some(1008), Some("credit"))
    );
    data(&mut ws, 2, "fine").await;
    loop {
        match next(&mut ws).await {
            Frame::Data(2, _, d) => {
                assert_eq!(d, b"fine");
                break;
            }
            Frame::Closed(..) => panic!("the socket closed"),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_frames_close_the_socket() {
    let node = start(quick(), |_| {}).await;
    for (frame, code) in [
        (Message::Text("not json".into()), 1002),
        (
            Message::Text(r#"{"t":"sub","c":1,"p":"/sub/a","c":2}"#.into()),
            1002,
        ),
        (Message::Binary(vec![0, 0, 0, 0].into()), 1002),
        (Message::Binary(vec![1, 0, 0, 0, 9, 0xff].into()), 1007),
    ] {
        let mut ws = channel_socket(&node).await;
        ws.send(frame).await.unwrap();
        loop {
            if let Frame::Closed(c, _) = next(&mut ws).await {
                assert_eq!(c, code);
                break;
            }
        }
    }
    // Data for a pending channel, and a sub not above the mark.
    let mut ws = channel_socket(&node).await;
    ctl(&mut ws, json!({"t":"sub","c":5,"p":"/sub/p?delay=500"})).await;
    data(&mut ws, 5, "too soon").await;
    loop {
        if let Frame::Closed(c, _) = next(&mut ws).await {
            assert_eq!(c, 1002);
            break;
        }
    }
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    ctl(&mut ws, json!({"t":"sub","c":5,"p":"/sub/q"})).await;
    until(&mut ws, "open", 5, &mut seen).await;
    ctl(&mut ws, json!({"t":"sub","c":4,"p":"/sub/r"})).await;
    loop {
        if let Frame::Closed(c, _) = next(&mut ws).await {
            assert_eq!(c, 1002);
            break;
        }
    }
    sessions_reach(&node, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_socket_with_no_channel_is_closed_as_idle() {
    let node = start(
        ChannelLimits {
            idle: Duration::from_millis(300),
            ..quick()
        },
        |_| {},
    )
    .await;
    let mut ws = channel_socket(&node).await;
    match next(&mut ws).await {
        Frame::Closed(code, reason) => assert_eq!((code, reason.as_str()), (1000, "idle")),
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channels_byte_share_bounds_its_actors_queue() {
    // 4 channels at most in 800 bytes: 200 reserved each. The actor's
    // open sends 256 messages of 4 bytes and expects each to be queued:
    // past its share and the unreserved rest (800 bytes in all for one
    // channel) its `send` reports backpressure, earlier than the socket's
    // own 256 messages, so that open fails.
    let node = start(
        ChannelLimits {
            per_socket: 4,
            bytes_per_socket: 800,
            ..quick()
        },
        |_| {},
    )
    .await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    ctl(
        &mut ws,
        json!({"t":"sub","c":1,"p":"/sub/bytes?to=%2Fslow-close","m":1}),
    )
    .await;
    let r = until(&mut ws, "refused", 1, &mut seen).await;
    // The actor's open trapped on its own assertion: the open failed (503).
    assert_eq!(r["s"], 503, "{r}");
    sessions_reach(&node, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_sub_is_charged_to_the_rate_limits_before_the_front_runs() {
    let node = start(quick(), |config| {
        config.limits = [(
            "subs".to_owned(),
            wasmkeep_server::apps::limits::Policy::parse("GET /sub/*", "ip", None, "1/h", 2)
                .unwrap(),
        )]
        .into();
    })
    .await;
    // The handshake is charged once, as the request it is (not a /sub/ path).
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    for c in 1..=2 {
        ctl(&mut ws, json!({"t":"sub","c":c,"p":format!("/sub/r{c}")})).await;
        until(&mut ws, "open", c, &mut seen).await;
    }
    let fronts = || {
        let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
        page.lines()
            .filter(|l| l.starts_with("wasmkeep_front_requests_total{"))
            .filter_map(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
            .sum::<u64>()
    };
    let before = fronts();
    ctl(&mut ws, json!({"t":"sub","c":3,"p":"/sub/r3"})).await;
    let r = until(&mut ws, "refused", 3, &mut seen).await;
    assert_eq!(r["s"], 429, "{r}");
    assert!(r["a"].as_u64().unwrap() > 0, "{r}");
    assert_eq!(fronts(), before, "the front did not run");
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    assert!(
        page.contains("wasmkeep_channel_subscribes_total{outcome=\"rate\"} 1"),
        "{page}"
    );
}

/// A revoked grant (ADR 0050, section 3): the app's actor closes the
/// connections of a user it no longer admits, every one of them; those
/// channels alone close, on each socket, and the others flow on.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_grant_closes_that_actors_channels_alone() {
    let node = start(quick(), |_| {}).await;
    let mut first = channel_socket(&node).await;
    let mut second = channel_socket(&node).await;
    let (mut seen_first, mut seen_second) = (Vec::new(), Vec::new());
    ctl(&mut first, json!({"t":"sub","c":1,"p":"/sub/private"})).await;
    ctl(&mut first, json!({"t":"sub","c":2,"p":"/sub/public"})).await;
    ctl(&mut second, json!({"t":"sub","c":1,"p":"/sub/private"})).await;
    until(&mut first, "open", 1, &mut seen_first).await;
    until(&mut first, "open", 2, &mut seen_first).await;
    until(&mut second, "open", 1, &mut seen_second).await;
    let kicked = http(node.addr, "POST", "/actor/t/private/kick").await;
    assert!(
        kicked.contains("\r\n2\r\n") || kicked.contains("\n2\n"),
        "{kicked}"
    );
    for (ws, seen) in [
        (&mut first, &mut seen_first),
        (&mut second, &mut seen_second),
    ] {
        let closed = until(ws, "closed", 1, seen).await;
        assert_eq!(
            (closed["code"].as_u64(), closed["r"].as_str()),
            (Some(4403), Some("revoked"))
        );
    }
    data(&mut first, 2, "public").await;
    loop {
        match next(&mut first).await {
            Frame::Data(2, _, d) => {
                assert_eq!(d, b"public");
                break;
            }
            Frame::Closed(..) => panic!("the socket closed"),
            _ => {}
        }
    }
    closes_reach(node.addr, "private", 2).await;
}

/// Channels given no credit are bounded by their client's share of the
/// queued bytes (an eighth of the app's, the process's here): past it
/// their actors' sends are refused with backpressure, and what the node
/// holds never grows past it.
#[tokio::test(flavor = "multi_thread")]
async fn channels_without_credit_stay_within_the_queued_byte_budget() {
    const LIMIT: usize = 512 * 1024;
    let node = start(quick(), |config| {
        config.socket_budget =
            wasmkeep_server::SocketBudget::with_queued_bytes(50_000, 50_000, LIMIT);
    })
    .await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    for c in 1..=8u32 {
        ctl(
            &mut ws,
            json!({"t":"sub","c":c,"p":format!("/sub/q{c}"),"m":1}),
        )
        .await;
        until(&mut ws, "open", c, &mut seen).await;
    }
    // 8 channels x 3 echoes of 20 KiB (past the floor an empty socket may
    // always queue): 480 KiB asked of the client's 64 KiB. Each channel's
    // window takes its first echo, read here, one channel at a time, before
    // the next rounds: an echo is charged until it is written, and echoes
    // sent before the writer took the others would find the share held by
    // messages the client is about to take, not by those without credit.
    let chunk = "x".repeat(20 * 1024);
    for c in 1..=8u32 {
        data(&mut ws, c, &chunk).await;
        loop {
            match next(&mut ws).await {
                Frame::Data(echoed, _, d) => {
                    assert_eq!((echoed, d.len()), (c, chunk.len()));
                    break;
                }
                Frame::Closed(..) => panic!("the socket closed"),
                _ => {}
            }
        }
    }
    for _ in 0..2 {
        for c in 1..=8u32 {
            data(&mut ws, c, &chunk).await;
        }
    }
    let refused = || {
        let page = wasmkeep_server::metrics::render(node.service.gauges());
        let refused: u64 = page
            .lines()
            .find(|l| l.starts_with("wasmkeep_socket_queue_refused_total{scope=\"client\"}"))
            .and_then(|l| l.rsplit(' ').next()?.parse().ok())
            .unwrap();
        (refused, page)
    };
    // Sampled for a second at least, and until the share was reached and a
    // send refused: the echoes are 24 actor events, which a loaded machine
    // runs more slowly than that second (one 20 KiB echo queued in it).
    // Every sample is held to the bound.
    let mut peak = 0;
    let started = std::time::Instant::now();
    let mut samples = 0;
    loop {
        let g = node.service.gauges();
        assert_eq!(g.socket_queued_bytes_limit, LIMIT);
        assert!(
            g.socket_queued_bytes <= LIMIT / 8,
            "{} over {}",
            g.socket_queued_bytes,
            LIMIT / 8
        );
        peak = peak.max(g.socket_queued_bytes);
        samples += 1;
        if samples >= 40 && peak >= LIMIT / 16 && refused().0 > 0 {
            break;
        }
        if started.elapsed() > Duration::from_secs(10) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (refused, page) = refused();
    assert!(
        peak >= LIMIT / 16,
        "the share was reached: {peak} at most, {refused} sends refused"
    );
    assert!(refused > 0, "{page}");
    // The socket going gives every byte back.
    drop(ws);
    sessions_reach(&node, 0).await;
    assert_eq!(node.service.gauges().socket_queued_bytes, 0);
}

/// With the per-client ceiling off (behind a load balancer every client
/// has its address), one client's channels hold past an eighth of the
/// app's bytes, and no send is refused for its address.
#[tokio::test(flavor = "multi_thread")]
async fn channels_hold_past_the_client_share_when_it_is_off() {
    const LIMIT: usize = 512 * 1024;
    let node = start(quick(), |config| {
        config.socket_budget =
            wasmkeep_server::SocketBudget::with_queued_bytes(50_000, 50_000, LIMIT);
        config.socket_limits.queued_bytes_per_client = Some(0);
    })
    .await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    for c in 1..=8u32 {
        ctl(
            &mut ws,
            json!({"t":"sub","c":c,"p":format!("/sub/q{c}"),"m":1}),
        )
        .await;
        until(&mut ws, "open", c, &mut seen).await;
    }
    // Each channel's window takes its first echo, read here; the two
    // rounds after it (320 KiB) wait, given no credit.
    let chunk = "x".repeat(20 * 1024);
    for c in 1..=8u32 {
        data(&mut ws, c, &chunk).await;
        loop {
            match next(&mut ws).await {
                Frame::Data(echoed, _, d) => {
                    assert_eq!((echoed, d.len()), (c, chunk.len()));
                    break;
                }
                Frame::Closed(..) => panic!("the socket closed"),
                _ => {}
            }
        }
    }
    for _ in 0..2 {
        for c in 1..=8u32 {
            data(&mut ws, c, &chunk).await;
        }
    }
    let want = 16 * chunk.len();
    let started = std::time::Instant::now();
    while node.service.gauges().socket_queued_bytes < want {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "held {} of {want}, the client share is {}",
            node.service.gauges().socket_queued_bytes,
            LIMIT / 8
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Holding five times the client share is the proof that no send was
    // refused for the address. `wasmkeep_socket_queue_refused_total` is
    // process-wide: the test above, run beside this one, raises its
    // `client` series, so it says nothing about this node.
    assert!(node.service.gauges().socket_queued_bytes > LIMIT / 8);
    drop(ws);
    sessions_reach(&node, 0).await;
    assert_eq!(node.service.gauges().socket_queued_bytes, 0);
}

/// An `unsub` reaches a local leg's actor with the client's code, even
/// when the leg's writer is waiting for the channel's window.
#[tokio::test(flavor = "multi_thread")]
async fn an_unsub_reaches_the_actor_with_the_clients_code() {
    let node = start(quick(), |_| {}).await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    for round in 1..=6u32 {
        let name = format!("coded{round}");
        ctl(
            &mut ws,
            json!({"t":"sub","c":round,"p":format!("/sub/{name}"),"m":1}),
        )
        .await;
        until(&mut ws, "open", round, &mut seen).await;
        // Echoes past the window: one taken, one waiting, one in the
        // leg's writer.
        for i in 0..4 {
            data(&mut ws, round, &format!("m{i}")).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        ctl(
            &mut ws,
            json!({"t":"unsub","c":round,"code":4321,"r":"bye"}),
        )
        .await;
        until(&mut ws, "closed", round, &mut seen).await;
        closes_reach(node.addr, &name, 1).await;
        assert_eq!(close_code(node.addr, &name).await, "4321", "round {round}");
    }
}

/// A channel socket gone with many client messages queued for a busy
/// actor gives its sessions back at once, not after each queued event.
#[tokio::test(flavor = "multi_thread")]
async fn a_gone_socket_does_not_wait_for_its_queued_messages() {
    let node = start(quick(), |_| {}).await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    ctl(&mut ws, json!({"t":"sub","c":1,"p":"/sub/busy"})).await;
    until(&mut ws, "open", 1, &mut seen).await;
    // Each event takes 300 ms: the first echo comes after that.
    let t0 = std::time::Instant::now();
    data(&mut ws, 1, "sleep:300").await;
    loop {
        if let Frame::Data(1, _, d) = next(&mut ws).await {
            assert_eq!(d, b"sleep:300");
            break;
        }
    }
    assert!(t0.elapsed() >= Duration::from_millis(300));
    // Silent slow events: nothing the actor sends ends its leg early.
    for _ in 0..12 {
        data(&mut ws, 1, "hush:300").await;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    drop(ws);
    let started = std::time::Instant::now();
    sessions_reach(&node, 0).await;
    closes_reach(node.addr, "busy", 1).await;
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "sessions held {:?} after the socket went",
        started.elapsed()
    );
}

/// The node also served on IPv6 loopback, for a second client address:
/// macOS configures no loopback address but 127.0.0.1 (binding 127.0.0.2
/// fails with EADDRNOTAVAIL), while every CI platform has `::1`.
async fn also_on_ipv6_loopback(node: &Node) -> SocketAddr {
    let listener = TcpListener::bind("[::1]:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve(
        listener,
        node.app.clone(),
        std::future::pending::<()>(),
    ));
    addr
}

/// A channel socket to `to`, its `hello` read: the client address the
/// node sees is the loopback address of `to`'s family.
async fn channel_socket_to(to: SocketAddr) -> Ws {
    let tcp = tokio::net::TcpStream::connect(to).await.unwrap();
    let mut req = format!("ws://{to}/chan").into_client_request().unwrap();
    req.headers_mut().insert(
        "sec-websocket-protocol",
        "wasmkeep.channels.v1".parse().unwrap(),
    );
    let (mut ws, _) =
        tokio_tungstenite::client_async(req, tokio_tungstenite::MaybeTlsStream::Plain(tcp))
            .await
            .unwrap();
    assert_eq!(next(&mut ws).await.control()["t"], "hello");
    ws
}

/// One client pinning its share of the queued bytes does not stop
/// another client's sends: each client address holds an eighth of its
/// app's bytes at most.
#[tokio::test(flavor = "multi_thread")]
async fn one_client_pinning_its_bytes_does_not_stop_another() {
    const LIMIT: usize = 512 * 1024;
    let node = start(quick(), |config| {
        config.socket_budget =
            wasmkeep_server::SocketBudget::with_queued_bytes(50_000, 50_000, LIMIT);
    })
    .await;
    let mut greedy = channel_socket_to(node.addr).await;
    let mut seen = Vec::new();
    let chunk = "x".repeat(20 * 1024);
    for c in 1..=16u32 {
        ctl(
            &mut greedy,
            json!({"t":"sub","c":c,"p":format!("/sub/g{c}"),"m":1}),
        )
        .await;
        until(&mut greedy, "open", c, &mut seen).await;
    }
    // 16 channels x 3 echoes of 20 KiB, no credit: 960 KiB asked.
    for _ in 0..3 {
        for c in 1..=16u32 {
            data(&mut greedy, c, &chunk).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let pinned = node.service.gauges().socket_queued_bytes;
    assert!(pinned <= LIMIT / 8 + 16 * 20 * 1024, "{pinned}");
    // Another client's channel flows, big messages included.
    let mut fair = channel_socket_to(also_on_ipv6_loopback(&node).await).await;
    ctl(
        &mut fair,
        json!({"t":"sub","c":1,"p":"/sub/fair","w":4194304}),
    )
    .await;
    until(&mut fair, "open", 1, &mut Vec::new()).await;
    for i in 0..5 {
        let text = format!("{i}{chunk}");
        data(&mut fair, 1, &text).await;
        loop {
            match next(&mut fair).await {
                Frame::Data(1, _, d) => {
                    assert_eq!(d.len(), text.len());
                    break;
                }
                Frame::Closed(..) => panic!("closed"),
                _ => {}
            }
        }
    }
    drop((greedy, fair));
    sessions_reach(&node, 0).await;
}

/// Messages of any size up to the limit go both ways on a channel.
#[tokio::test(flavor = "multi_thread")]
async fn large_messages_round_trip() {
    let node = start(quick(), |_| {}).await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    ctl(
        &mut ws,
        json!({"t":"sub","c":1,"p":"/sub/large","w":4194304}),
    )
    .await;
    until(&mut ws, "open", 1, &mut seen).await;
    for size in [100, 16_000, 17_000, 70_000, 1024 * 1024] {
        let text = "y".repeat(size);
        data(&mut ws, 1, &text).await;
        loop {
            match next(&mut ws).await {
                Frame::Data(1, _, d) => {
                    assert_eq!(d.len(), size);
                    break;
                }
                Frame::Closed(c, r) => panic!("closed {c} {r} at {size}"),
                _ => {}
            }
        }
    }
}

/// The close code `t/<name>`'s last close callback saw.
async fn close_code(addr: SocketAddr, name: &str) -> String {
    let raw = http(addr, "POST", &format!("/actor/t/{name}/ws-close-code")).await;
    raw.split("\r\n\r\n")
        .nth(1)
        .unwrap_or("")
        .lines()
        .filter(|l| !l.is_empty())
        .nth(1)
        .unwrap_or("")
        .trim()
        .to_owned()
}

/// A node whose front is deployed with the service (as `serve` runs one),
/// so a deploy can replace it.
async fn start_deployed(channels: ChannelLimits) -> (Node, Runtime) {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 40,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(data.path());
    config.channels = channels;
    config.front = Some(front_version(&runtime, "1"));
    let component = guests::compile(&runtime, actor_wasm());
    let service = ActorService::new(
        runtime.clone(),
        config,
        vec![("t".into(), component, actor_wasm().to_vec())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut loopback = wasmkeep_server::EgressPolicy::default();
    loopback.allow.push("127.0.0.1/32".parse().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let app = App {
        // The front's `gate` reaches the test over loopback.
        front: Some(HttpComponent::deployed(&service).with_egress(loopback)),
        actors: Some(service.clone()),
    };
    tokio::spawn(wasmkeep_server::serve(listener, app.clone(), async {
        let _ = stopped.await;
    }));
    let node = Node {
        addr,
        service,
        app,
        _data: data,
        _stop: stop,
    };
    (node, runtime)
}

/// The test front, deployed with `V=v` as its configuration.
fn front_version(runtime: &Runtime, v: &str) -> wasmkeep_server::DeployedFront {
    wasmkeep_server::DeployedFront {
        component: guests::compile(runtime, front_wasm()),
        config: wasmkeep_server::env::parse(&format!("V={v}")).unwrap(),
        requires: std::collections::BTreeSet::new(),
    }
}

/// Reads frames for `wait`, and whether one was `going`.
async fn says_going(ws: &mut Ws, wait: Duration) -> bool {
    let until = tokio::time::Instant::now() + wait;
    while let Some(f) = next_within(ws, until - tokio::time::Instant::now()).await {
        match f {
            Frame::Control(v) if v["t"] == "going" => return true,
            Frame::Closed(..) => return false,
            _ => {}
        }
    }
    false
}

/// A gate for the front's `gate=URL`: signals `entered` when the front's
/// GET arrives, and answers it only once `release` is sent.
async fn gate() -> (
    SocketAddr,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        let mut buf = [0u8; 1024];
        while !head.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "the front's GET ends early");
            head.extend_from_slice(&buf[..n]);
        }
        let _ = entered.send(());
        let _ = release_rx.await;
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
    });
    (addr, entered_rx, release)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_landing_while_the_front_accepts_tells_the_socket_going() {
    let (node, runtime) = start_deployed(quick()).await;
    let addr = node.addr;
    // The front is accepting, held at its gate, when a deploy lands; it
    // answers only after.
    let (gate, entered, release) = gate().await;
    let path = format!("/chan?gate=http%3A%2F%2F{gate}%2F");
    let handshake = tokio::spawn(async move { connect(addr, &path, &[]).await });
    tokio::time::timeout(Duration::from_secs(10), entered)
        .await
        .expect("the front reaches its gate")
        .unwrap();
    let component = guests::compile(&runtime, actor_wasm());
    node.service
        .apply_deployed(
            2,
            &[("t".into(), component, actor_wasm().to_vec())],
            &wasmkeep_server::access::AccessRules::default(),
            &std::collections::BTreeMap::new(),
            &std::collections::BTreeMap::new(),
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            Some(&front_version(&runtime, "2")),
            &wasmkeep_server::apps::limits::Policies::default(),
        )
        .unwrap();
    release.send(()).unwrap();
    let (mut ws, protocol) = handshake.await.unwrap().unwrap();
    assert_eq!(protocol.as_deref(), Some("wasmkeep.channels.v1"));
    assert_eq!(next(&mut ws).await.control()["t"], "hello");
    // Accepted by the old deploy: the new front must accept it again.
    assert!(
        says_going(&mut ws, Duration::from_secs(2)).await,
        "a socket the replaced front accepted is told going"
    );

    // A socket the current front accepts is not.
    let mut fresh = channel_socket(&node).await;
    assert!(!says_going(&mut fresh, Duration::from_secs(1)).await);
}

#[tokio::test]
async fn operator_limit_counts_the_handshake_and_each_sub_but_no_data() {
    let node = start(quick(), |config| {
        config.app_limits.set_request_rate(1, 3).unwrap()
    })
    .await;
    let mut ws = channel_socket(&node).await;
    let mut seen = Vec::new();
    ctl(&mut ws, json!({"t":"sub","c":1,"p":"/sub/r1"})).await;
    until(&mut ws, "open", 1, &mut seen).await;
    data(&mut ws, 1, "hello").await;
    loop {
        match next(&mut ws).await {
            Frame::Data(1, _, bytes) => {
                assert_eq!(bytes, b"hello");
                break;
            }
            Frame::Control(_) => {}
            other => panic!("{other:?}"),
        }
    }
    ctl(&mut ws, json!({"t":"sub","c":2,"p":"/sub/r2"})).await;
    until(&mut ws, "open", 2, &mut seen).await;
    ctl(&mut ws, json!({"t":"sub","c":3,"p":"/sub/r3"})).await;
    let r = loop {
        let f = next(&mut ws).await;
        if f.control()["c"] == 3 {
            break f.control().clone();
        }
    };
    assert_eq!(r["t"], "refused", "{r}");
    assert_eq!(r["s"], 429);
    assert_eq!(r["a"], 1);
    assert_eq!(
        wasmkeep_server::metrics::usage_snapshot("default", "default")[0],
        4
    );
    let page = wasmkeep_server::metrics::render(node.service.gauges());
    for line in [
        "wasmkeep_app_requests_per_second{tenant=\"default\",app=\"default\"} 1",
        "wasmkeep_app_request_burst{tenant=\"default\",app=\"default\"} 3",
        "wasmkeep_app_limit_refusals_total{tenant=\"default\",app=\"default\",reason=\"request_rate\"} 1",
    ] {
        assert!(page.lines().any(|l| l == line), "{line}");
    }
}

#[tokio::test]
async fn shared_policy_header_preserves_the_original_values() {
    let node = start(quick(), |config| {
        for name in ["rooms", "inbox"] {
            let policy = wasmkeep_server::apps::limits::Policy::parse(
                &format!("GET /sub/{name}"),
                "header",
                Some("x-client-id"),
                "1/s",
                2,
            )
            .unwrap();
            config.limits.insert(name.into(), policy);
        }
    })
    .await;
    let headers = [("x-client-id", "abc"), ("x-client-id", "def")];
    for copies in [1, 2] {
        let (mut ws, _) = connect(node.addr, "/chan", &headers[..copies])
            .await
            .unwrap();
        assert_eq!(next(&mut ws).await.control()["t"], "hello");
        for (c, path) in [(1, "/sub/rooms"), (2, "/sub/inbox")] {
            ctl(&mut ws, json!({"t":"sub","c":c,"p":path})).await;
            let reply = loop {
                if let Frame::Control(frame) = next(&mut ws).await
                    && frame["c"] == c
                {
                    break frame;
                }
            };
            if copies == 1 {
                assert_eq!(reply["t"], "open", "{reply}");
            } else {
                assert_eq!(reply["t"], "refused", "{reply}");
                assert_eq!(reply["s"], 400);
            }
        }
    }
}
