//! After a failed upload, ask each recipient what arrived (ADR 0067).
//! x runs on a. Both attempts go through b, including over mutual TLS.

use super::*;
use hooked_bucket::{Op, When};
use object_store::ObjectStoreExt as _;

#[path = "../support/hooked_bucket.rs"]
mod hooked_bucket;
#[path = "../support/scripted_redis.rs"]
mod scripted_redis;

async fn start(store: Arc<dyn ObjectStore>, adjust: impl FnOnce(&mut ActorConfig)) -> Pair {
    let p = gated::start_pair(store, Duration::from_secs(30), adjust).await;
    eventually("the nodes see each other", async || all_seen()).await;
    gated::warmed(&p).await;
    p
}

async fn plain(node: &Node, name: &str, want: &str) {
    let r = send(node.addr, "GET", &format!("/actor/t/{name}/plain"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, want), "{}", r.body);
}

/// Only x writes through the faulty bucket. Keep refusing its segment
/// until the caller has heard and a has restored x from the bucket.
async fn failed(p: &Pair, path: &str, before: &str) {
    let store = &p.flaky.inner;
    let history = actor_keys(store, "x").await;
    p.flaky.fail_wal.store(u32::MAX, Ordering::SeqCst);
    let r = send_reachable(p.b.addr, "POST", path, "").await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert_eq!(
        r.header("x-wasmkeep-outcome").as_deref(),
        Some("unknown"),
        "{}",
        r.head
    );
    assert_eq!(
        u32::MAX - p.flaky.fail_wal.load(Ordering::SeqCst),
        wasmkeep_cluster::tenure::UPLOAD_ATTEMPTS,
        "the write did not exhaust its attempts"
    );
    p.flaky.wal_gets.lock().unwrap().clear();
    plain(&p.a, "x", before).await;
    assert!(
        history
            .iter()
            .any(|key| p.flaky.wal_gets.lock().unwrap().contains_key(key)),
        "a did not read back any saved segment of x"
    );
    assert_eq!(actor_keys(store, "x").await, history);
    p.flaky.fail_wal.store(0, Ordering::SeqCst);
}

async fn saved(p: &Pair, path: &str, after: &str) -> String {
    let before = history_of(&p.flaky.inner, "x").await.1.len();
    let r = send_reachable(p.b.addr, "POST", path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    assert_eq!(history_of(&p.flaky.inner, "x").await.1.len(), before + 1);
    plain(&p.a, "x", after).await;
    r.body.trim().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_sends_no_call_to_another_actor() {
    const PATH: &str = "/actor/t/x/out?do=count&to=t%2Fy";
    let p = start(Arc::new(InMemory::new()), |_| {}).await;
    // y counts on b, where even a call that escaped could save its count.
    plain(&p.b, "y", "0").await;
    assert_eq!(
        lease_holder(&p.flaky.inner, "y").await.as_deref(),
        Some("b")
    );
    plain(&p.a, "y", "0").await;
    failed(&p, PATH, "1").await;
    plain(&p.b, "y", "0").await;
    assert_eq!(saved(&p, PATH, "2").await, "200:1");
    plain(&p.b, "y", "1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_sends_no_http_request() {
    use tokio::io::{AsyncBufReadExt as _, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let path = format!("/actor/t/x/out?do=fetch&to=http%3A%2F%2F{addr}%2Fnote");
    let p = start(Arc::new(InMemory::new()), |c| {
        c.egress = wasmkeep_server::EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    })
    .await;
    tokio::spawn(async move {
        let mut count = 0;
        while let Ok((stream, _)) = listener.accept().await {
            let mut io = BufReader::new(stream);
            let mut req = String::new();
            while !req.ends_with("\r\n\r\n") && io.read_line(&mut req).await.unwrap() > 0 {}
            if !req.starts_with("GET /count ") {
                assert!(req.starts_with("GET /note "), "{req}");
                count += 1;
            }
            let reply = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{count}");
            let _ = io.write_all(reply.as_bytes()).await;
        }
    });
    assert_eq!(get_raw(addr, "/count").await, (200, "0".into()));
    failed(&p, &path, "1").await;
    assert_eq!(get_raw(addr, "/count").await, (200, "0".into()));
    let answer = saved(&p, &path, "2").await;
    assert!(
        answer.starts_with("200\n") && answer.ends_with("body: 1"),
        "{answer}"
    );
    assert_eq!(get_raw(addr, "/count").await, (200, "1".into()));
}

/// A broadcast sends once per socket. An echo follows all earlier frames
/// on that socket, so it also catches a second copy of the message.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_tells_neither_socket_in_the_room() {
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;

    async fn next(ws: &mut websockets::Client, text: &str) {
        let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("no frame")
            .unwrap()
            .unwrap();
        assert_eq!(frame, Message::text(text.to_owned()));
    }

    async fn echo(ws: &mut websockets::Client) {
        ws.send(Message::text("echo")).await.unwrap();
        next(ws, "echo").await;
    }

    const PATH: &str = "/actor/t/x/out?do=send";
    let p = start(Arc::new(InMemory::new()), |_| {}).await;
    let mut room = Vec::new();
    for node in [&p.a, &p.b] {
        let url = format!("ws://{}/actor/t/x", node.addr);
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        echo(&mut ws).await;
        room.push(ws);
    }
    failed(&p, PATH, "1").await;
    for ws in &mut room {
        echo(ws).await;
    }
    assert_eq!(saved(&p, PATH, "2").await, "2");
    for ws in &mut room {
        next(ws, "2").await;
        echo(ws).await;
    }
}

/// Count the requests as well as reading the file: two puts or two
/// deletes can leave the same state as one.
async fn files() -> (Pair, Arc<std::sync::Mutex<Vec<Op>>>) {
    let ops = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = Arc::clone(&ops);
    let store = hooked_bucket::Shared::new(0).hooked(move |op, key, when| {
        if when == When::Before && key.contains("/blobs/") && matches!(op, Op::Put | Op::Delete) {
            log.lock().unwrap().push(op);
        }
        Box::pin(std::future::ready(Ok(())))
    });
    (start(store, |_| {}).await, ops)
}

async fn file(p: &Pair) -> Option<Vec<u8>> {
    let store = &p.flaky.inner;
    let keys = bucket_keys(store).await;
    let mut files = keys.iter().filter(|key| key.contains("/blobs/"));
    let key = files.next()?;
    assert!(files.next().is_none(), "{keys:?}");
    Some(
        store
            .get(&key.as_str().into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec(),
    )
}

const PUT: &str = "/actor/t/x/out?do=put";

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_puts_no_file() {
    let (p, ops) = files().await;
    failed(&p, PUT, "1").await;
    assert_eq!(file(&p).await, None);
    assert!(ops.lock().unwrap().is_empty());
    assert_eq!(saved(&p, PUT, "2").await, "put");
    assert_eq!(file(&p).await.as_deref(), Some(b"hello".as_slice()));
    assert_eq!(*ops.lock().unwrap(), [Op::Put]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_leaves_the_file_in_place() {
    const DELETE: &str = "/actor/t/x/out?do=delete";
    let (p, ops) = files().await;
    assert_eq!(saved(&p, PUT, "2").await, "put");
    assert_eq!(file(&p).await.as_deref(), Some(b"hello".as_slice()));
    failed(&p, DELETE, "2").await;
    assert_eq!(file(&p).await.as_deref(), Some(b"hello".as_slice()));
    assert_eq!(*ops.lock().unwrap(), [Op::Put]);
    assert_eq!(saved(&p, DELETE, "3").await, "deleted");
    assert_eq!(file(&p).await, None);
    assert_eq!(*ops.lock().unwrap(), [Op::Put, Op::Delete]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_sends_no_command_to_redis() {
    const PATH: &str = "/actor/t/x/out?do=redis";
    let redis = scripted_redis::scripted(|cmd| match cmd[0].as_str() {
        "PING" => "+PONG\r\n".into(),
        "INCR" => ":1\r\n".into(),
        _ => "+OK\r\n".into(),
    })
    .await;
    let p = start(Arc::new(InMemory::new()), |c| {
        c.connect = wasmkeep_server::connect::ConnectPolicy::allowing(vec![
            redis.addr.to_string().parse().unwrap(),
        ]);
        c.connection_urls
            .insert("main".into(), format!("redis://{}", redis.addr));
        c.connections.insert(
            "main".into(),
            wasmkeep_server::apps::Connection {
                kind: "redis".into(),
                classes: ["t".into()].into(),
                pool: 1,
                max_rows: 100,
                max_bytes: 65536,
                read_only: false,
                pooler: None,
                mode: None,
                transaction_timeout_ms: None,
                pool_total: None,
                signed_size: false,
                conditional_writes: false,
                allow_connection: Vec::new(),
            },
        );
    })
    .await;
    failed(&p, PATH, "1").await;
    assert_eq!(redis.accepted(), 0);
    assert!(redis.seen.lock().unwrap().is_empty());
    assert_eq!(saved(&p, PATH, "2").await, "Integer(1)");
    let seen = redis.seen.lock().unwrap();
    let commands: Vec<_> = seen.iter().filter(|cmd| cmd[0] == "INCR").collect();
    assert_eq!(commands, [&["INCR", "visits"]]);
}
