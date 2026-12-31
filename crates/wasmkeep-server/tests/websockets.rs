//! WebSocket limits from the security review (docs/reference/security.md#audits).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

async fn start() -> (SocketAddr, tempfile::TempDir) {
    let (addr, dir, _) = start_with_limits(7, 256).await;
    (addr, dir)
}

async fn start_with_limits(
    max_resident: usize,
    queue_capacity: usize,
) -> (SocketAddr, tempfile::TempDir, ActorService) {
    start_configured(max_resident, queue_capacity, |_| {}).await
}

async fn start_configured(
    max_resident: usize,
    queue_capacity: usize,
    configure: impl FnOnce(&mut ActorConfig),
) -> (SocketAddr, tempfile::TempDir, ActorService) {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    let wasm = WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"));
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(wasm).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(dir.path());
    config.mailbox.max_resident = max_resident;
    config.mailbox.queue_capacity = queue_capacity;
    config.mailbox.idle_timeout = Duration::from_secs(600);
    config.egress = wasmkeep_server::EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    configure(&mut config);
    let service =
        ActorService::new(runtime, config, vec![("t".into(), component, wasm.clone())]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop); // serve for the rest of the test process
    tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));
    (addr, dir, service)
}

/// Test transport that acknowledges when a local request has been polled
/// through its synchronous mailbox submission. With no cluster and an already
/// resident actor, the first pending await is the queued event's response.
/// This lets tests order requests without guessing how long HTTP dispatch takes.
async fn ordered_server(
    service: ActorService,
) -> (SocketAddr, tokio::sync::mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (queued, received) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let service = service.clone();
            let queued = queued.clone();
            tokio::spawn(async move {
                let handler = hyper::service::service_fn(
                    move |mut req: hyper::Request<hyper::body::Incoming>| {
                        let service = service.clone();
                        let queued = queued.clone();
                        async move {
                            let path = req.uri().path_and_query().unwrap().as_str().to_owned();
                            let tail = path.strip_prefix("/actor/t/").unwrap();
                            let (actor, rest) = tail.split_once('/').unwrap_or((tail, ""));
                            *req.uri_mut() = format!("/{rest}").parse().unwrap();
                            let upgrade = req.headers().contains_key(hyper::header::UPGRADE);
                            let response = async {
                                if upgrade {
                                    service.upgrade("t", actor, req).await
                                } else {
                                    service.handle("t", actor, req).await
                                }
                            };
                            tokio::pin!(response);
                            let response = match futures_util::poll!(&mut response) {
                                std::task::Poll::Ready(response) => response,
                                std::task::Poll::Pending => {
                                    queued.send(path.clone()).unwrap();
                                    response.await
                                }
                            };
                            Ok::<_, std::convert::Infallible>(response)
                        }
                    },
                );
                // A client deliberately disappearing before 101 is normal here.
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), handler)
                    .with_upgrades()
                    .await;
            });
        }
    });
    (addr, received)
}

async fn queued(receiver: &mut tokio::sync::mpsc::UnboundedReceiver<String>, path: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let seen = receiver.recv().await.expect("test server stopped");
            if seen == path || (path.ends_with("/fetch") && seen.starts_with(&format!("{path}?"))) {
                return;
            }
        }
    })
    .await
    .expect("request did not reach the mailbox");
}

async fn registered(service: &ActorService, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while service.websockets() != count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the socket was never registered");
}

/// Runs a closure when dropped (also when a test panics).
struct Defer<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for Defer<F> {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

async fn post(addr: SocketAddr, path: &str) -> String {
    request(addr, "POST", path).await
}

async fn request(addr: SocketAddr, method: &str, path: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    s.read_to_string(&mut raw).await.unwrap();
    raw
}

async fn ready_actor(addr: SocketAddr, actor: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let response = post(addr, &format!("/actor/t/{actor}/fired")).await;
            if response.starts_with("HTTP/1.1 200") {
                return;
            }
            assert!(response.starts_with("HTTP/1.1 503"), "{response}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("actor never became ready");
}

async fn echo(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
    text: &str,
) {
    ws.send(Message::text(text.to_owned())).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("message was not delivered")
        .unwrap()
        .unwrap();
    assert_eq!(got, Message::text(text.to_owned()));
}

/// An outbound HTTP gate proves the guest is busy before testing admission.
async fn block_actor(
    addr: SocketAddr,
    actor: &str,
) -> (TcpStream, tokio::task::JoinHandle<String>) {
    let gate = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate_addr = gate.local_addr().unwrap();
    let path = format!("/actor/t/{actor}/fetch?url=http%3A%2F%2F{gate_addr}%2F");
    let request = tokio::spawn(async move { request(addr, "GET", &path).await });
    let (stream, _) = tokio::time::timeout(Duration::from_secs(5), gate.accept())
        .await
        .expect("actor did not reach its outbound gate")
        .unwrap();
    (stream, request)
}

async fn release_actor(mut gate: TcpStream, request: tokio::task::JoinHandle<String>) {
    gate.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n0")
        .await
        .unwrap();
    let response = request.await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
}

async fn one_close_callback(addr: SocketAddr, service: &ActorService) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while service.websockets() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("close event never finished");
    let response = post(addr, "/actor/t/room/ws-closed").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.ends_with("1\n") || response.contains("\r\n1\n"),
        "expected exactly one close callback: {response}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_evicted_socket_actor_receives_the_original_message_after_admission() {
    let (addr, _dir, _service) = start_with_limits(1, 8).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/room"))
        .await
        .unwrap();
    echo(&mut ws, "before eviction").await;
    ready_actor(addr, "other").await;
    echo(&mut ws, "preserved after eviction").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_event_waiting_for_capacity_keeps_its_socket_slot() {
    let (addr, _dir, service) = start_with_limits(1, 8).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/room"))
        .await
        .unwrap();
    echo(&mut ws, "ready").await;
    ready_actor(addr, "other").await;
    let (gate, request) = block_actor(addr, "other").await;
    ws.close(None).await.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("writer did not close while admission waited");
    assert!(
        matches!(closed, Some(Ok(Message::Close(_))) | None),
        "{closed:?}"
    );
    assert_eq!(
        service.websockets(),
        1,
        "pending close lost its capacity slot"
    );
    release_actor(gate, request).await;
    one_close_callback(addr, &service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_event_retries_a_full_mailbox_without_being_lost() {
    let (addr, _dir, service) = start_with_limits(1, 1).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/room"))
        .await
        .unwrap();
    echo(&mut ws, "ready").await;
    let (gate, request) = block_actor(addr, "room").await;
    let mut fillers = tokio::task::JoinSet::new();
    for _ in 0..8 {
        fillers.spawn(post(addr, "/actor/t/room/fired"));
    }
    // The active guest is held by the gate. An overload response proves
    // the sole queue slot has been filled by one of the other requests.
    let overload = tokio::time::timeout(Duration::from_secs(5), fillers.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        overload.starts_with("HTTP/1.1 503") || overload.starts_with("HTTP/1.1 429"),
        "{overload}"
    );
    ws.close(None).await.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("writer did not close while mailbox was full");
    assert!(
        matches!(closed, Some(Ok(Message::Close(_))) | None),
        "{closed:?}"
    );
    assert_eq!(
        service.websockets(),
        1,
        "pending close lost its capacity slot"
    );
    release_actor(gate, request).await;
    while let Some(response) = fillers.join_next().await {
        let _ = response.unwrap();
    }
    one_close_callback(addr, &service).await;
}

/// A socket is open, registered and past its open hook, by the time the
/// client sees 101: a broadcast sent right after connecting reaches it.
/// The upgrade used to answer first and open the socket in a task after,
/// so a loaded node lost the broadcasts sent in between.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_is_open_when_the_upgrade_answers() {
    let (addr, _dir, _service) = start_with_limits(7, 256).await;
    ready_actor(addr, "room").await;
    // Load, as the full suite makes: the window used to open under it.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let spinners: Vec<_> = (0..2 * std::thread::available_parallelism().map_or(4, |n| n.get()))
        .map(|_| {
            let stop = std::sync::Arc::clone(&stop);
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
            })
        })
        .collect();
    let _stop_spinning = Defer(Some(move || {
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for s in spinners {
            let _ = s.join();
        }
    }));
    let mut sockets = Vec::new();
    for i in 0..40 {
        let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/room"))
            .await
            .unwrap();
        sockets.push(ws);
        let sent = post(addr, &format!("/actor/t/room/broadcast?text=m{i}")).await;
        // One chunk: its size, then the count of sockets the actor saw.
        let body = sent.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        let seen = body.lines().nth(1).unwrap_or_default();
        assert_eq!(seen, (i + 1).to_string(), "socket {i}: {sent:?}");
    }
    // The newest socket got every broadcast since it connected: just its own.
    let last = sockets.last_mut().unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), last.next())
        .await
        .unwrap();
    assert_eq!(got.unwrap().unwrap(), Message::text("m39"));
}

/// The 101 waits for the open hook, as a Durable Object accepts a socket
/// before answering: on a busy actor, the hook (and so the upgrade) waits
/// for the events ahead of it, and the socket sees what comes after.
#[tokio::test(flavor = "multi_thread")]
async fn the_upgrade_answers_after_the_open_hook_ran() {
    let (_, _dir, service) = start_with_limits(7, 256).await;
    let (addr, mut events) = ordered_server(service.clone()).await;
    ready_actor(addr, "busy").await;
    let (first_gate, first) = block_actor(addr, "busy").await;
    let client = tokio::spawn(tokio_tungstenite::connect_async(format!(
        "ws://{addr}/actor/t/busy"
    )));
    queued(&mut events, "/actor/t/busy").await;
    let second = tokio::spawn(block_actor(addr, "busy"));
    queued(&mut events, "/actor/t/busy/fetch").await;
    release_actor(first_gate, first).await;
    let (second_gate, second) = second.await.unwrap();
    registered(&service, 1).await;
    assert!(!client.is_finished(), "101 preceded the queued open hook");
    release_actor(second_gate, second).await;
    let (mut ws, _) = client.await.unwrap().unwrap();
    let sent = post(addr, "/actor/t/busy/broadcast?text=after").await;
    assert!(sent.contains("\r\n1\n"), "{sent:?}");
    let got = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap();
    assert_eq!(got.unwrap().unwrap(), Message::text("after"));
}

/// A client that hangs up while its open hook waits behind a busy actor
/// leaves nothing behind: the hook still runs (it was queued), then the
/// socket gets its close event and its slot back.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_gone_before_the_open_hook_ran_is_closed_and_forgotten() {
    let (_, _dir, service) = start_with_limits(7, 256).await;
    let (addr, mut events) = ordered_server(service.clone()).await;
    ready_actor(addr, "room").await;
    // Admission queues before the second event; the open hook queues after it.
    let (first_gate, first) = block_actor(addr, "room").await;
    let client = tokio::spawn(tokio_tungstenite::connect_async(format!(
        "ws://{addr}/actor/t/room"
    )));
    queued(&mut events, "/actor/t/room").await;
    let second = tokio::spawn(block_actor(addr, "room"));
    queued(&mut events, "/actor/t/room/fetch").await;
    release_actor(first_gate, first).await;
    let (second_gate, second) = second.await.unwrap();
    registered(&service, 1).await;
    assert!(!client.is_finished(), "101 preceded the queued open hook");
    client.abort(); // drops the TCP stream before releasing the guest
    assert!(client.await.unwrap_err().is_cancelled());
    release_actor(second_gate, second).await;
    one_close_callback(addr, &service).await;
    // A live socket now sees only itself.
    let (_ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/room"))
        .await
        .unwrap();
    let sent = post(addr, "/actor/t/room/broadcast?text=x").await;
    assert!(
        sent.contains("\r\n1\n"),
        "a socket nobody holds is still listed: {sent:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_socket_the_actor_refuses_never_sees_its_traffic() {
    let (_, _dir, service) = start_with_limits(7, 256).await;
    let (addr, mut events) = ordered_server(service.clone()).await;
    let (mut member, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/room"))
        .await
        .unwrap();
    let (first_gate, first) = block_actor(addr, "room").await;
    let intruder = tokio::spawn(tokio_tungstenite::connect_async(format!(
        "ws://{addr}/actor/t/room/refuse"
    )));
    queued(&mut events, "/actor/t/room/refuse").await;
    let second = tokio::spawn(block_actor(addr, "room"));
    queued(&mut events, "/actor/t/room/fetch").await;
    let broadcast = tokio::spawn(post(addr, "/actor/t/room/broadcast?text=secret"));
    queued(&mut events, "/actor/t/room/broadcast?text=secret").await;
    release_actor(first_gate, first).await;
    let (second_gate, second) = second.await.unwrap();
    // The pending socket is registered, and the broadcast is ahead of its
    // open hook. It must remain invisible to that broadcast until accepted.
    registered(&service, 2).await;
    release_actor(second_gate, second).await;
    let sent = broadcast.await.unwrap();
    let (mut intruder, _) = intruder.await.unwrap().unwrap();
    assert!(
        sent.ends_with("1\n") || sent.contains("\r\n1\n"),
        "the broadcast saw the pending socket: {sent}"
    );

    // The member got it; the intruder only its refusal, with the guest's
    // own reason.
    let got = tokio::time::timeout(Duration::from_secs(5), member.next())
        .await
        .unwrap();
    assert_eq!(got.unwrap().unwrap(), Message::text("secret"));
    let first = tokio::time::timeout(Duration::from_secs(5), intruder.next())
        .await
        .unwrap();
    match first {
        Some(Ok(Message::Close(Some(frame)))) => {
            assert_eq!(u16::from(frame.code), 1008);
            assert_eq!(frame.reason.as_str(), "go away");
        }
        Some(Ok(Message::Text(t))) => panic!("a refused socket received {t:?}"),
        other => panic!("expected a close, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_client_messages_close_the_socket() {
    let (addr, _dir) = start().await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/big"))
        .await
        .unwrap();
    ws.send(Message::text("small")).await.unwrap();
    let echo = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap();
    assert_eq!(echo.unwrap().unwrap(), Message::text("small"));
    // Over the 1 MiB message limit: the server closes (1009), it does not
    // buffer it.
    let _ = ws.send(Message::binary(vec![0u8; 2 << 20])).await;
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(frame))) => return frame.map(|f| u16::from(f.code)),
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return None,
            }
        }
    })
    .await
    .expect("the socket stayed open after an oversized message");
    assert!(matches!(ended, Some(1009) | None), "{ended:?}");
}

/// A silent client is pinged, by default after 25 s, so the socket carries
/// traffic before a load balancer's usual idle timeout (60 s for nginx and
/// AWS ALB) cuts it. It used to wait 60 s, exactly that timeout.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_client_is_pinged() {
    let default = ActorConfig::new("unused").websocket_ping_after;
    assert_eq!(default, Duration::from_secs(25));
    let (addr, _dir, _service) = start_configured(7, 256, |c| {
        c.websocket_ping_after = Duration::from_millis(200);
    })
    .await;
    ready_actor(addr, "quiet").await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/actor/t/quiet"))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .expect("never pinged");
    assert!(
        matches!(frame, Some(Ok(Message::Ping(_)))),
        "first frame: {frame:?}"
    );
}

/// At capacity, socket wakes (opens and messages, which wait up to the wall
/// time) and requests (which wait 250 ms) want the same slots. Behind one
/// queue, a storm of socket wakes kept requests waiting behind them until
/// their 250 ms ran out (#716): requests go first now. The sockets must
/// still be served while requests keep the slots busy: they get a slot in
/// four.
///
/// An upgrade's admission check, before the `101`, waits 250 ms like a
/// request: with 192 opens at once on two slots, a slow machine refuses
/// some with a `503` to retry. That is not what this test is about, so a
/// refused open retries, as a client should, and the storm is measured
/// once every socket is open: a socket that ends after that was refused
/// a wake.
#[tokio::test(flavor = "multi_thread")]
async fn requests_are_admitted_through_a_storm_of_socket_wakes() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    const SOCKETS: usize = 192;
    const STREAMS: usize = 8;
    let (addr, _dir, _service) = start_with_limits(2, 256).await;
    let stop = Arc::new(AtomicBool::new(false));
    let echoed = Arc::new(AtomicUsize::new(0));
    let connected = Arc::new(AtomicUsize::new(0));
    let opens_by = tokio::time::Instant::now() + Duration::from_secs(30);
    let sockets: Vec<_> = (0..SOCKETS)
        .map(|i| {
            let (stop, echoed, connected) = (
                Arc::clone(&stop),
                Arc::clone(&echoed),
                Arc::clone(&connected),
            );
            tokio::spawn(async move {
                let url = format!("ws://{addr}/actor/t/sock-{i}");
                let mut ws = loop {
                    match tokio_tungstenite::connect_async(&url).await {
                        Ok((ws, _)) => break ws,
                        Err(tokio_tungstenite::tungstenite::Error::Http(r))
                            if r.status() == 503 && tokio::time::Instant::now() < opens_by =>
                        {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        Err(_) => return,
                    }
                };
                connected.fetch_add(1, Ordering::SeqCst);
                while !stop.load(Ordering::SeqCst) {
                    if ws.send(Message::text("wake")).await.is_err() {
                        return;
                    }
                    match tokio::time::timeout(Duration::from_secs(40), ws.next()).await {
                        Ok(Some(Ok(Message::Text(_)))) => {
                            echoed.fetch_add(1, Ordering::SeqCst);
                        }
                        _ => return,
                    }
                }
            })
        })
        .collect();
    while connected.load(Ordering::SeqCst) < SOCKETS {
        assert!(
            tokio::time::Instant::now() < opens_by,
            "only {} of {SOCKETS} sockets opened",
            connected.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The storm is on: most sockets wait for a slot. Then requests to new
    // names, several at a time, so some always wait for a slot too.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let echoed_before = echoed.load(Ordering::SeqCst);
    let (served, refused) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    let streams: Vec<_> = (0..STREAMS)
        .map(|t| {
            let (served, refused) = (Arc::clone(&served), Arc::clone(&refused));
            tokio::spawn(async move {
                let mut i = 0;
                while tokio::time::Instant::now() < until {
                    let response = post(addr, &format!("/actor/t/cold-{t}-{i}/fired")).await;
                    i += 1;
                    if response.starts_with("HTTP/1.1 200") {
                        served.fetch_add(1, Ordering::SeqCst);
                    } else {
                        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
                        refused.fetch_add(1, Ordering::SeqCst);
                    }
                }
            })
        })
        .collect();
    for stream in streams {
        stream.await.unwrap();
    }
    let echoes = echoed.load(Ordering::SeqCst) - echoed_before;
    let running = sockets.iter().filter(|s| !s.is_finished()).count();
    stop.store(true, Ordering::SeqCst);
    for socket in sockets {
        socket.abort();
    }
    let (served, refused) = (
        served.load(Ordering::SeqCst),
        refused.load(Ordering::SeqCst),
    );
    // The mixed load's figures, for the record.
    eprintln!(
        "in 3 s: requests served {served}, refused {refused}; socket echoes {echoes}; \
         sockets still open {running}/{SOCKETS}"
    );
    // Requests take three slots in four while sockets wait too. Without
    // the classes they waited behind the socket wakes: about 136 served
    // beside 4,200 echoes (and with one request at a time, most of them
    // refused).
    assert!(
        served >= 40 && served >= echoes && refused * 2 <= served + refused,
        "{served} requests served ({refused} refused) beside {echoes} socket echoes"
    );
    // Sockets get a slot in four while requests wait too (about 750
    // echoes to 1,850 requests here); with requests strictly first, 3
    // echoes got through.
    assert!(
        echoes * 10 >= served,
        "{echoes} socket echoes beside {served} requests"
    );
    assert!(
        running * 4 >= SOCKETS * 3,
        "only {running} of {SOCKETS} sockets still open"
    );
}
