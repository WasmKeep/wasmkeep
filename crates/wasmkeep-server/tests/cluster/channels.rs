//! Channels on a cluster (ADR 0050): one client socket on one node carries
//! channels to actors owned here and on two other nodes, each over the
//! relayed hand-off that exists; a slow relayed channel closes alone; an
//! actor moved by a drain closes its channel alone (1012); the socket's
//! own node drained tells the client `going`, then closes it.

use super::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

fn front_wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-front", "test_front"))
}

type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// A node serving the test front and class `t` (the test actor), with
/// short channel timings, in the cluster sharing `store`.
async fn channel_node(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, test_actor_wasm());
    after_stopped(data).await;
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = Duration::from_secs(30);
    config.channels = wasmkeep_server::ChannelLimits {
        check_every: Duration::from_millis(50),
        going: Duration::from_millis(700),
        relay_buffer_messages: 3,
        stalled: Duration::from_secs(20),
        ..wasmkeep_server::ChannelLimits::default()
    };
    let mut cluster = super::cluster_config(id, advertised(addr), Arc::clone(store));
    cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.alarm_sweep = Duration::from_millis(200);
    cluster.failover_wait = Some(Duration::ZERO);
    // Actors wake where the test asks.
    cluster.placement = false;
    cluster.rebalance = false;
    config.cluster = Some(cluster);
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    let service = ActorService::new(
        runtime.clone(),
        config,
        vec![("t".into(), component, test_actor_wasm().to_vec())],
    )
    .unwrap();
    let front = {
        let component = guests::compile(&runtime, front_wasm());
        wasmkeep_server::HttpComponent::new(runtime.clone(), &component)
            .unwrap()
            .with_max_requests(wasmkeep_server::fds::default_front_requests(16))
    };
    let app = wasmkeep_server::App {
        front: Some(front),
        actors: Some(service.clone()),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(listener, cluster_port, app, async {
        let _ = stopped.await;
    });
    let serving = Serving::new(stop, Some(served), id, data, &service);
    let _ = service.node_id_checked().await;
    Node {
        addr,
        service,
        _stop: serving,
        cluster: cluster_addr,
    }
}

async fn channel_socket(addr: SocketAddr) -> Client {
    let mut req = format!("ws://{addr}/chan").into_client_request().unwrap();
    req.headers_mut().insert(
        "sec-websocket-protocol",
        "wasmkeep.channels.v1".parse().unwrap(),
    );
    let (mut ws, response) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(
        response.headers()["sec-websocket-protocol"],
        "wasmkeep.channels.v1"
    );
    let hello = next(&mut ws).await;
    assert_eq!(hello.unwrap_control()["t"], "hello");
    ws
}

#[derive(Debug)]
enum Frame {
    Control(Value),
    Data(u32, Vec<u8>),
    Closed(u16),
}

impl Frame {
    fn unwrap_control(self) -> Value {
        match self {
            Frame::Control(v) => v,
            other => panic!("{other:?}"),
        }
    }
}

async fn next(ws: &mut Client) -> Frame {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("a frame in time");
        return match msg {
            Some(Ok(Message::Text(t))) => Frame::Control(serde_json::from_str(&t).unwrap()),
            Some(Ok(Message::Binary(b))) => Frame::Data(
                u32::from_be_bytes([b[1], b[2], b[3], b[4]]),
                b[5..].to_vec(),
            ),
            Some(Ok(Message::Close(f))) => Frame::Closed(f.map_or(1005, |f| u16::from(f.code))),
            Some(Ok(_)) => continue,
            _ => Frame::Closed(1006),
        };
    }
}

async fn until(ws: &mut Client, t: &str, c: u32) -> Value {
    loop {
        match next(ws).await {
            Frame::Control(v) if v["t"] == t && v["c"] == c => return v,
            Frame::Closed(code) => panic!("socket closed ({code}) waiting for {t} {c}"),
            _ => {}
        }
    }
}

async fn ctl(ws: &mut Client, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

async fn data(ws: &mut Client, c: u32, text: &str) {
    let mut b = vec![1];
    b.extend_from_slice(&c.to_be_bytes());
    b.extend_from_slice(text.as_bytes());
    ws.send(Message::Binary(b.into())).await.unwrap();
}

/// Sends `text` on channel `c` and reads until its echo.
async fn echo(ws: &mut Client, c: u32, text: &str) {
    data(ws, c, text).await;
    loop {
        match next(ws).await {
            Frame::Data(got, d) if got == c => {
                assert_eq!(d, text.as_bytes());
                return;
            }
            Frame::Closed(code) => panic!("socket closed ({code}) waiting for an echo on {c}"),
            _ => {}
        }
    }
}

/// Subscribes channel `c` to `t/<name>`, again while the owner is briefly
/// out of this node's view, until it opens.
async fn sub_open(ws: &mut Client, c: &mut u32, name: &str) -> u32 {
    for _ in 0..20 {
        *c += 1;
        ctl(ws, json!({"t":"sub","c":*c,"p":format!("/sub/{name}")})).await;
        loop {
            match next(ws).await {
                Frame::Control(v) if v["c"] == *c && v["t"] == "open" => return *c,
                Frame::Control(v) if v["c"] == *c && v["t"] == "refused" => {
                    assert_eq!(v["s"], 503, "{v}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    break;
                }
                Frame::Closed(code) => panic!("socket closed ({code})"),
                _ => {}
            }
        }
    }
    panic!("t/{name} never opened");
}

/// One socket on c carries a channel to an actor on a, one on b and one
/// on c itself. The legs to a and b are the relayed hand-off: the sockets
/// live on the actors' nodes. A relayed channel given no credit overflows
/// its buffer on c and closes alone (1013, `slow`); the others flow on.
#[tokio::test(flavor = "multi_thread")]
async fn one_socket_carries_channels_to_actors_on_three_nodes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = channel_node("a", dirs[0].path(), &store).await;
    let b = channel_node("b", dirs[1].path(), &store).await;
    let c = channel_node("c", dirs[2].path(), &store).await;
    settle().await;
    // Each actor woken on its node first.
    for (node, name) in [(&a, "on-a"), (&b, "on-b"), (&c, "on-c")] {
        let r = send(node.addr, "GET", &format!("/actor/t/{name}/opened"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        assert_eq!(
            lease_holder(&store, name).await.as_deref(),
            Some(&*node_name(node, &a, &b))
        );
    }
    let mut ws = channel_socket(c.addr).await;
    let mut n = 0;
    let ca = sub_open(&mut ws, &mut n, "on-a").await;
    let cb = sub_open(&mut ws, &mut n, "on-b").await;
    let cc = sub_open(&mut ws, &mut n, "on-c").await;
    for round in 0..3 {
        for ch in [ca, cb, cc] {
            echo(&mut ws, ch, &format!("hello {ch} {round}")).await;
        }
    }
    // Each actor's socket is on its own node; c holds one leg locally.
    assert_eq!(a.service.websockets(), 1);
    assert_eq!(b.service.websockets(), 1);
    assert_eq!(c.service.websockets(), 1);

    // A slow relayed channel: a window of one message, then no credit.
    let r = send(a.addr, "GET", "/actor/t/slow-on-a/opened", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        lease_holder(&store, "slow-on-a").await.as_deref(),
        Some("a")
    );
    n += 1;
    let slow = n;
    ctl(
        &mut ws,
        json!({"t":"sub","c":slow,"p":"/sub/slow-on-a","m":1}),
    )
    .await;
    until(&mut ws, "open", slow).await;
    for i in 0..12 {
        data(&mut ws, slow, &format!("flood {i}")).await;
    }
    // Its buffer on c (three messages here) overflows: it alone closes,
    // and its actor on a sees the close.
    let closed = until(&mut ws, "closed", slow).await;
    assert_eq!(
        (closed["code"].as_u64(), closed["r"].as_str()),
        (Some(1013), Some("slow"))
    );
    eventually("the slow actor saw its close event", async || {
        send(a.addr, "POST", "/actor/t/slow-on-a/ws-closed", "")
            .await
            .body
            .trim()
            == "1"
    })
    .await;
    // The other channels keep flowing.
    for ch in [ca, cb, cc] {
        echo(&mut ws, ch, &format!("after {ch}")).await;
    }
}

fn node_name(node: &Node, a: &Node, b: &Node) -> String {
    if node.addr == a.addr {
        "a".into()
    } else if node.addr == b.addr {
        "b".into()
    } else {
        "c".into()
    }
}

/// An actor moved by its node's drain: its channel, relayed, is closed
/// with 1012 and the others are not touched; subscribed again, it opens
/// wherever the actor is now.
#[tokio::test(flavor = "multi_thread")]
async fn a_channels_actor_moved_closes_that_channel_alone() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = channel_node("a", dirs[0].path(), &store).await;
    let _b = channel_node("b", dirs[1].path(), &store).await;
    let c = channel_node("c", dirs[2].path(), &store).await;
    settle().await;
    for (node, name) in [(&a, "moving"), (&c, "staying")] {
        let r = send(node.addr, "GET", &format!("/actor/t/{name}/opened"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let mut ws = channel_socket(c.addr).await;
    let mut n = 0;
    let moving = sub_open(&mut ws, &mut n, "moving").await;
    let staying = sub_open(&mut ws, &mut n, "staying").await;
    echo(&mut ws, moving, "one").await;
    drain(&store, "a").await;
    let closed = until(&mut ws, "closed", moving).await;
    assert_eq!(closed["code"], 1012, "{closed}");
    echo(&mut ws, staying, "still").await;
    let again = sub_open(&mut ws, &mut n, "moving").await;
    echo(&mut ws, again, "moved").await;
    assert_ne!(lease_holder(&store, "moving").await.as_deref(), Some("a"));
}

/// The socket's own node drained: it says `going`, refuses new channels,
/// and closes the socket with 1012 at the delay; it takes no new channel
/// socket meanwhile (503).
#[tokio::test(flavor = "multi_thread")]
async fn the_sockets_node_drained_says_going_then_closes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = channel_node("a", dirs[0].path(), &store).await;
    let b = channel_node("b", dirs[1].path(), &store).await;
    settle().await;
    let r = send(a.addr, "GET", "/actor/t/kept/opened", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let mut ws = channel_socket(b.addr).await;
    let mut n = 0;
    let kept = sub_open(&mut ws, &mut n, "kept").await;
    drain(&store, "b").await;
    let mut going = false;
    let code = loop {
        match next(&mut ws).await {
            Frame::Control(v) if v["t"] == "going" => {
                going = true;
                // New channels are refused meanwhile.
                ctl(&mut ws, json!({"t":"sub","c":100,"p":"/sub/late"})).await;
            }
            Frame::Control(v) if v["t"] == "refused" && v["c"] == 100 => {
                assert_eq!(v["s"], 503);
            }
            Frame::Closed(code) => break code,
            _ => {}
        }
    };
    assert!(going);
    assert_eq!(code, 1012);
    let _ = kept;
    // A draining node takes no new channel socket.
    let mut req = format!("ws://{}/chan", b.addr)
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "sec-websocket-protocol",
        "wasmkeep.channels.v1".parse().unwrap(),
    );
    match tokio_tungstenite::connect_async(req).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 503),
        other => panic!("{:?}", other.map(|_| ())),
    }
    // A path whose front never accepts channels gets the front's answer,
    // not the draining node's 503: the refusal is for channel sockets.
    let mut req = format!("ws://{}/other", b.addr)
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "sec-websocket-protocol",
        "wasmkeep.channels.v1".parse().unwrap(),
    );
    match tokio_tungstenite::connect_async(req).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 200),
        other => panic!("{:?}", other.map(|_| ())),
    }
    // The relayed leg's actor saw its close.
    eventually("the kept actor saw its close event", async || {
        send(a.addr, "POST", "/actor/t/kept/ws-closed", "")
            .await
            .body
            .trim()
            == "1"
    })
    .await;
}

/// The owner of a relayed channel stops: that channel ends (1012 from a
/// clean stop, 1006 if the relay is cut first) and the other flows on;
/// subscribed again, it opens once the actor is free.
#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_channels_owner_stopping_ends_that_channel_alone() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = channel_node("a", dirs[0].path(), &store).await;
    let c = channel_node("c", dirs[1].path(), &store).await;
    settle().await;
    for (node, name) in [(&a, "remote"), (&c, "local")] {
        let r = send(node.addr, "GET", &format!("/actor/t/{name}/opened"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let mut ws = channel_socket(c.addr).await;
    let mut n = 0;
    let remote = sub_open(&mut ws, &mut n, "remote").await;
    let local = sub_open(&mut ws, &mut n, "local").await;
    echo(&mut ws, remote, "one").await;
    stop_listening(a).await;
    let closed = until(&mut ws, "closed", remote).await;
    let code = closed["code"].as_u64().unwrap();
    assert!(code == 1012 || code == 1006, "{closed}");
    echo(&mut ws, local, "still").await;
    // Once a's lease on the actor runs out, c takes it.
    let again = sub_open(&mut ws, &mut n, "remote").await;
    echo(&mut ws, again, "back").await;
}
