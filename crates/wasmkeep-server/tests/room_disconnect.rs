//! An app takes one client's access to a big room away (#1119): `room::Client::disconnect`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use futures_util::StreamExt;
use std::{
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Message, client::IntoClientRequest},
};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{Access, ActorConfig, ActorService, App, HttpComponent, ServeLimits};
#[path = "support/guests.rs"]
mod guests;

/// A node whose actors sleep after `idle`, and the room `quiet` on it.
struct Node {
    addr: SocketAddr,
    svc: ActorService,
    stop: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
}
/// The room, pusher, edge and relay as a release has them.
fn released() -> Vec<u8> {
    guests::build_guest("../../examples/patterns/big-room", "patterns_big_room")
}
/// The same handlers with 5 clients an edge, and what a test makes them refuse.
fn guest() -> Vec<u8> {
    guests::build_guest("tests/guests/room-scaling", "room_scaling_guest")
}
impl Node {
    async fn start(data: &Path, group: &[u8], idle: Duration, access: Access) -> Self {
        Self::configured(data, group, idle, access, "").await
    }
    async fn configured(
        data: &Path,
        group: &[u8],
        idle: Duration,
        access: Access,
        config: &str,
    ) -> Self {
        let directory = guests::build_guest(
            "../../examples/sharded-kv/directory",
            "sharded_kv_directory",
        );
        let front = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
        let rt = Runtime::new(&RuntimeConfig::default()).unwrap();
        let mut cfg = ActorConfig::new(data);
        cfg.mailbox.idle_timeout = idle;
        let mut classes = vec![];
        for class in ["room", "pusher", "edge", "relay", "directory"] {
            cfg.access.set(class, access);
            let vars = wasmkeep_server::env::parse(config).unwrap();
            cfg.config.insert(class.into(), vars);
            let wasm = if class == "directory" {
                &directory[..]
            } else {
                group
            };
            classes.push((class.to_owned(), guests::compile(&rt, wasm), wasm.to_vec()));
        }
        let front = HttpComponent::new(rt.clone(), &guests::compile(&rt, &front)).unwrap();
        let svc = ActorService::new(rt, cfg, classes).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let app = App {
            front: Some(front),
            actors: Some(svc.clone()),
        };
        let until = async {
            let _ = stopped.await;
        };
        let server = tokio::spawn(wasmkeep_server::serve_with(
            listener,
            app,
            until,
            ServeLimits::default(),
        ));
        Self {
            addr,
            svc,
            stop,
            server,
        }
    }
    async fn stop(self) {
        drop(self.stop);
        self.server.await.unwrap().unwrap();
        drop(self.svc);
    }
    async fn request(&self, method: &str, path: &str, headers: &str, body: &[u8]) -> (u16, String) {
        let mut s = TcpStream::connect(self.addr).await.unwrap();
        let length = body.len();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {length}\r\n{headers}\r\n"
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        let mut raw = vec![];
        s.read_to_end(&mut raw).await.unwrap();
        let raw = String::from_utf8_lossy(&raw).into_owned();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        // One chunk, if any.
        let chunked = head.to_lowercase().contains("transfer-encoding: chunked");
        let body = if chunked {
            body.split("\r\n").nth(1).unwrap_or_default()
        } else {
            body
        };
        (status, body.to_owned())
    }
    /// The answer's status line and headers, names in lower case.
    async fn head(&self, method: &str, path: &str, headers: &str) -> String {
        let mut s = TcpStream::connect(self.addr).await.unwrap();
        let request =
            format!("{method} {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n{headers}\r\n");
        s.write_all(request.as_bytes()).await.unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).await.unwrap();
        raw.split_once("\r\n\r\n").unwrap().0.to_owned() + "\r\n"
    }
    /// A route of the test front, once it answers 200.
    async fn ask(&self, route: &str) -> String {
        let begun = Instant::now();
        loop {
            let (status, said) = self.request("GET", route, "", b"").await;
            if status == 200 {
                return said;
            }
            assert!(begun.elapsed().as_secs() < 20, "{route}: {status} {said}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    /// `closed,moved`, or what went wrong.
    async fn disconnect(&self, client: &str) -> Result<String, String> {
        let route = format!("/r6/disconnect?room=quiet&c={client}");
        match self.request("GET", &route, "", b"").await {
            (200, said) => Ok(said),
            (_, said) => Err(said),
        }
    }
    async fn publish(&self) -> u64 {
        self.ask("/r6/publish?room=quiet").await.parse().unwrap()
    }
    /// One try: `None` if it is refused.
    async fn try_join(&self, name: &str, last: u64) -> Option<Client> {
        let url = format!("ws://{}/r6/join?room=quiet&c={name}&n={last}", self.addr);
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.ok()?;
        // Refused by the edge itself: accepted by the node, and closed at once.
        match tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .unwrap()?
        {
            Ok(Message::Text(ready)) => assert!(ready.contains("ready"), "{ready}"),
            _ => return None,
        }
        Some(Client { ws, last })
    }
    async fn join(&self, name: &str, last: u64) -> Client {
        let begun = Instant::now();
        loop {
            if let Some(client) = self.try_join(name, last).await {
                return client;
            }
            assert!(begun.elapsed().as_secs() < 20, "{name} does not get in");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    /// All actors leave memory; their sockets stay open.
    async fn sleeps(&self) {
        let begun = Instant::now();
        while self.svc.resident() > 0 {
            assert!(begun.elapsed().as_secs() < 30, "no hibernation");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
struct Client {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    last: u64,
}
impl Client {
    /// Reads until message `n`, with none missing.
    async fn reads(&mut self, n: u64) {
        while self.last < n {
            let frame = tokio::time::timeout(Duration::from_secs(20), self.ws.next()).await;
            let Message::Text(frame) = frame.unwrap().unwrap().unwrap() else {
                continue;
            };
            let frame: serde_json::Value = serde_json::from_str(&frame).unwrap();
            if frame["t"] == "m" {
                let first = frame["n"].as_u64().unwrap();
                let end = first + frame["m"].as_array().unwrap().len() as u64;
                assert!(first <= self.last + 1, "a gap: {frame} after {}", self.last);
                self.last = self.last.max(end - 1);
            }
        }
    }
    /// The code that it is closed with.
    async fn closed(mut self) -> u16 {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(20), self.ws.next()).await;
            if let Message::Close(Some(close)) = frame.unwrap().unwrap().unwrap() {
                return close.code.into();
            }
        }
    }
}
const LONG: Duration = Duration::from_secs(120);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_connection_of_one_client_is_closed_and_the_others_read_on() {
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &released(), LONG, Access::Internal).await;
    // Nobody was ever in it.
    assert_eq!(node.disconnect("ann").await.unwrap(), "0,0");
    let first = node.publish().await;
    let (one, two) = (node.join("ann", first).await, node.join("ann", first).await);
    let mut bob = node.join("bob", first).await;
    let mut anna = node.join("anna", first).await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "2,0");
    assert_eq!((one.closed().await, two.closed().await), (4403, 4403));
    // A join that the front allowed a moment before: the edge refuses it.
    assert!(node.try_join("ann", first).await.is_none());
    let next = node.publish().await;
    bob.reads(next).await;
    anna.reads(next).await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "0,0");
    node.stop().await;
}

/// An edge that slept has forgotten whose its connections are: all of them join again, and
/// miss nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_that_slept_sends_everybody_through_the_front_again() {
    let data = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(300);
    let node = Node::start(data.path(), &released(), idle, Access::Internal).await;
    let first = node.publish().await;
    let ann = node.join("ann", first).await;
    let bob = node.join("bob", first).await;
    node.sleeps().await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "0,2");
    assert_eq!((ann.closed().await, bob.closed().await), (4801, 4801));
    assert!(node.try_join("ann", first).await.is_none());
    let next = node.publish().await;
    let mut bob = node.join("bob", first).await;
    bob.reads(next).await;
    node.stop().await;
}

/// The refusal of 30 s is in memory. An edge that forgot it lets in who the front allowed a
/// moment before, and a second call closes that too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_call_closes_who_came_in_after_the_edge_forgot() {
    let data = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(300);
    let node = Node::start(data.path(), &released(), idle, Access::Internal).await;
    let first = node.publish().await;
    let ann = node.join("ann", first).await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "1,0");
    assert_eq!(ann.closed().await, 4403);
    // The node restarts, as an edge that moves does: another instance.
    node.stop().await;
    let node = Node::start(data.path(), &released(), LONG, Access::Internal).await;
    let late = node.join("ann", first).await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "1,0");
    assert_eq!(late.closed().await, 4403);
    node.stop().await;
}

/// Who may ask is who may publish: the app's front and actors. From outside there is no way,
/// not even to a class that is open to it, or with the host's own header.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_outside_disconnects_anyone() {
    for access in [Access::Internal, Access::Open] {
        let data = tempfile::tempdir().unwrap();
        let node = Node::start(data.path(), &released(), LONG, access).await;
        let first = node.publish().await;
        let mut ann = node.join("ann", first).await;
        let edge = node.ask("/r6/map?room=quiet").await;
        // An edge takes it from its pusher alone, not even from the app's own front.
        let route = format!("/r6/disconnect-at-edge?room=quiet&edge={edge}");
        let (status, said) = node.request("GET", &route, "", b"").await;
        assert_eq!((status, said.as_str()), (503, "403: forbidden"));
        let mut name = 3u32.to_be_bytes().to_vec();
        name.extend(b"ann");
        for (path, body) in [
            (
                "/actor/pusher/quiet/wasmkeep-pusher/v1/disconnect".to_owned(),
                &name[..],
            ),
            (format!("/actor/{edge}/wasmkeep-edge/v1/disconnect"), b"ann"),
        ] {
            for headers in [
                "",
                "x-wasmkeep-caller: default/_front/main\r\n",
                "x-wasmkeep-caller: default/pusher/quiet\r\n",
            ] {
                let (status, said) = node.request("POST", &path, headers, body).await;
                assert!(
                    [403, 404].contains(&status),
                    "{access:?} {path}: {status} {said}"
                );
                if access == Access::Open {
                    assert_eq!(status, 403, "{path}: {said}");
                }
            }
        }
        let next = node.publish().await;
        ann.reads(next).await;
        node.stop().await;
    }
}

/// A pusher that was put back knows none of its edges, until it went by its directory. The
/// client is there all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pusher_that_knows_no_edge_asks_where_the_directory_sends_the_client() {
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &guest(), LONG, Access::Internal).await;
    let first = node.publish().await;
    let ann = node.join("ann", first).await;
    // Its rounds are over: nothing mends it meanwhile.
    tokio::time::sleep(Duration::from_secs(6)).await;
    node.ask("/r6/forget-edges?room=quiet").await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "1,0");
    assert_eq!(ann.closed().await, 4403);
    node.stop().await;
}

/// A room with a fixed list of edges asks each of them: no map says who is where.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_edge_of_a_fixed_list_is_asked() {
    let data = tempfile::tempdir().unwrap();
    let list: Vec<_> = (0..16).map(|i| format!("edge/{{name}}-{i}")).collect();
    let config = format!("EDGES={}", list.join(","));
    let node = Node::configured(data.path(), &released(), LONG, Access::Internal, &config).await;
    // Before the pusher's round made them, and after.
    assert_eq!(node.disconnect("ann").await.unwrap(), "0,0");
    node.publish().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(node.disconnect("ann").await.unwrap(), "0,0");
    node.stop().await;
}

fn point(key: &str) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for b in key.bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x100000001b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}

/// While a split is under way, the client may be at both edges of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_the_middle_of_a_split_both_edges_are_asked() {
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &guest(), LONG, Access::Internal).await;
    // Of the half that the second edge gets.
    let names: Vec<String> = (0..)
        .map(|i| format!("client{i}"))
        .filter(|n| point(n) >> 63 == 1)
        .take(6)
        .collect();
    let ann = &names[0];
    let first = node.publish().await;
    let old = node.join(ann, first).await;
    // The first edge keeps its whole range, and so its clients, until it is let go.
    let map = node.ask("/r6/map?room=quiet").await;
    let one = map.rsplit(".e").next().unwrap().to_owned();
    node.ask(&format!("/r6/refuse-range?room=quiet&edge={one}&on=1"))
        .await;
    let mut others = vec![];
    for name in &names[1..4] {
        others.push(node.join(name, first).await);
    }
    let begun = Instant::now();
    let two = loop {
        node.publish().await;
        let map = node.ask("/r6/map?room=quiet").await;
        if let Some((_, two)) = map.split_once(',') {
            break two.rsplit(".e").next().unwrap().to_owned();
        }
        assert!(begun.elapsed().as_secs() < 60, "no split");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_ne!(
        node.ask("/r6/op?room=quiet").await,
        "",
        "the split is under way"
    );
    let new = node.join(ann, first).await;

    // An edge from before 0.22 does not know the call: that is no zero.
    let refuse =
        |status: u16| format!("/r6/refuse-disconnect?room=quiet&edge={two}&status={status}");
    node.ask(&refuse(400)).await;
    let said = node.disconnect(ann).await.unwrap_err();
    assert!(
        said.starts_with(&format!("edge/quiet.e{two} is from an SDK before 0.22")),
        "{said}"
    );
    assert_eq!(
        old.closed().await,
        4403,
        "the other edge did it all the same"
    );
    node.ask(&refuse(503)).await;
    let said = node.disconnect(ann).await.unwrap_err();
    assert!(
        said.starts_with(&format!("edge/quiet.e{two} answered 503")),
        "{said}"
    );
    // Asked again once it does.
    node.ask(&refuse(0)).await;
    assert_eq!(node.disconnect(ann).await.unwrap(), "1,0");
    assert_eq!(new.closed().await, 4403);

    // Both at once: another client that is at the two of them.
    let bob = &names[1];
    let new = node.join(bob, first).await;
    assert_eq!(node.disconnect(bob).await.unwrap(), "2,0");
    assert_eq!(new.closed().await, 4403);
    assert_eq!(others.remove(0).closed().await, 4403);
    node.ask(&format!("/r6/refuse-range?room=quiet&edge={one}&on=0"))
        .await;
    node.stop().await;
}

/// The three routes of a page, by `room::Rooms`: what it decides is in serve-vectors.txt, and
/// here that the front does it.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_uses_a_room_as_its_front_lets_it() {
    let dir = tempfile::tempdir().unwrap();
    let node = Node::start(
        dir.path(),
        &released(),
        Duration::from_secs(60),
        Access::Internal,
    )
    .await;
    node.publish().await;
    let ask = async |method: &str, route: &str, headers: &str, body: &str| {
        let route = format!("/rooms/{route}");
        let headers = format!("Content-Type: application/json\r\n{headers}");
        node.request(method, &route, &headers, body.as_bytes())
            .await
    };
    let sent = r#"{"id":"k1","body":"hello"}"#;
    let (status, at) = ask("POST", "quiet/publish?name=ann", "", sent).await;
    assert_eq!((status, at.as_str()), (200, r#"{"e":1,"n":2}"#));
    assert_eq!(
        ask("POST", "quiet/publish?name=ann", "", sent).await,
        (200, at),
        "once"
    );
    let (status, page) = ask("GET", "quiet/history?name=reader&after=1.1", "", "").await;
    assert_eq!(status, 200);
    assert!(page.contains(r#""body":"ann@quiet: hello""#), "{page}");

    // Who may not: nobody, one who only reads, one of another room, a page of another site.
    let other = "Origin: https://evil.example\r\n";
    for (method, route, headers, body, want) in [
        ("GET", "quiet/history", "", "", 401),
        ("POST", "quiet/publish?name=reader", "", sent, 403),
        ("GET", "other/history?name=ann", "", "", 403),
        ("GET", "quiet/history?name=ann", other, "", 403),
        (
            "POST",
            "quiet/publish?name=ann",
            other,
            r#"{"id":"k2","body":"b"}"#,
            403,
        ),
        (
            "POST",
            "quiet/publish?name=ann",
            "",
            r#"{"id":"k3","body":"no"}"#,
            422,
        ),
        ("POST", "quiet/publish?name=ann", "", "no JSON", 400),
        ("GET", "quiet/join?name=ann", "", "", 426),
    ] {
        let (status, said) = ask(method, route, headers, body).await;
        assert_eq!(status, want, "{method} {route} {headers}: {said}");
    }
    let (_, page) = ask("GET", "quiet/history?name=ann&after=1.2", "", "").await;
    assert!(
        page.contains(r#""messages":[]"#),
        "one of them was published: {page}"
    );

    // Where the page comes from counts for a socket too, and an allowed site's browser is told.
    let url = format!("ws://{}/rooms/quiet/join?name=reader&e=1&n=1", node.addr);
    let mut foreign = url.as_str().into_client_request().unwrap();
    let evil = "https://evil.example".parse().unwrap();
    foreign.headers_mut().insert("origin", evil);
    let refused = tokio_tungstenite::connect_async(foreign).await.unwrap_err();
    assert!(refused.to_string().contains("403"), "{refused}");
    let app = "Origin: https://app.example\r\n";
    let head = node.head("OPTIONS", "/rooms/quiet/publish", app).await;
    assert!(head.starts_with("HTTP/1.1 204"), "{head}");
    assert!(head.contains("access-control-allow-origin: https://app.example\r\n"));
    assert!(head.contains("access-control-allow-methods: POST\r\n"));
    let head = node.head("GET", "/rooms/quiet/history?name=ann", app).await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert!(head.contains("access-control-allow-credentials: true\r\n"));
    assert!(head.contains("x-content-type-options: nosniff\r\n"));

    let begun = Instant::now();
    let mut page = loop {
        match tokio_tungstenite::connect_async(&url).await {
            Ok((page, _)) => break page,
            Err(e) => assert!(begun.elapsed().as_secs() < 20, "{e}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // It reads on: what came before the join, a page asks from the history.
    let (status, _) = ask(
        "POST",
        "quiet/publish?name=ann",
        "",
        r#"{"id":"k4","body":"on"}"#,
    )
    .await;
    assert_eq!(status, 200);
    let hears = async {
        loop {
            let frame = page.next().await.unwrap().unwrap().to_string();
            if frame.contains("ann@quiet: on") {
                break;
            }
        }
    };
    let heard = tokio::time::timeout(Duration::from_secs(20), hears).await;
    heard.expect("the room is not heard");
    let ends = node.disconnect("reader").await;
    assert_eq!(ends, Ok("1,0".into()), "the name is the one the front gave");
    drop(page);
    node.stop().await;
}
