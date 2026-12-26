//! R4: four real sockets, split/rejoin by number, minute hysteresis and drain.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use futures_util::{SinkExt, StreamExt};
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, App, HttpComponent, ServeLimits};
#[path = "support/guests.rs"]
mod guests;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
async fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut raw = String::new();
    s.read_to_string(&mut raw).await.unwrap();
    let (h, b) = raw.split_once("\r\n\r\n").unwrap();
    let status = h.split_whitespace().nth(1).unwrap().parse().unwrap();
    let mut body = String::new();
    if h.to_lowercase().contains("transfer-encoding: chunked") {
        let mut rest = b;
        loop {
            let (n, tail) = rest.split_once("\r\n").unwrap();
            let n = usize::from_str_radix(n, 16).unwrap();
            if n == 0 {
                break;
            }
            body.push_str(&tail[..n]);
            rest = &tail[n + 2..];
        }
    } else {
        body = b.into();
    }
    (status, body)
}
async fn frame(ws: &mut Socket) -> Message {
    tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}
async fn join(addr: SocketAddr, id: &str, e: u64, n: u64) -> Socket {
    for _ in 0..50 {
        match tokio_tungstenite::connect_async(format!("ws://{addr}/join?c={id}&e={e}&n={n}")).await
        {
            Ok((mut ws, _)) => {
                let r = frame(&mut ws).await;
                assert!(r.to_text().unwrap().contains("ready"));
                return ws;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(40)).await,
        }
    }
    panic!("join failed")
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
fn consume(frame: Message, last: &mut u64) -> bool {
    match frame {
        Message::Close(Some(c)) => {
            assert_eq!(u16::from(c.code), 4801);
            true
        }
        Message::Text(s) => {
            let j: serde_json::Value = serde_json::from_str(&s).unwrap();
            if j["t"] == "m" {
                let first = j["n"].as_u64().unwrap();
                for n in first..first + j["m"].as_array().unwrap().len() as u64 {
                    if n > *last {
                        assert_eq!(n, *last + 1);
                        *last = n;
                    }
                }
            }
            false
        }
        _ => false,
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_scaling_split_reconnect_and_merge() {
    let wasm = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let front_wasm = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&rt, &wasm);
    let front = HttpComponent::new(rt.clone(), &guests::compile(&rt, &front_wasm)).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut cfg = ActorConfig::new(data.path());
    // Keep the epoch stable while testing scaling; crash/hibernate is covered separately.
    cfg.mailbox.idle_timeout = Duration::from_secs(120);
    for c in ["room", "pusher", "edge", "directory", "relay"] {
        cfg.access.set(c, wasmkeep_server::Access::Internal);
    }
    let svc = ActorService::new(
        rt,
        cfg,
        ["room", "pusher", "edge", "directory", "relay"]
            .into_iter()
            .map(|c| (c.into(), component.clone(), wasm.clone()))
            .collect(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve_with(
        listener,
        App {
            front: Some(front),
            actors: Some(svc),
        },
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));
    // The fixture merges after one second of hysteresis. Hold the merge for
    // as long as the test needs instead, and let it go when the test asks:
    // no assertion below races that second (the hysteresis rule itself is
    // `r4_hysteresis_and_pair_thresholds` in the SDK).
    assert_eq!(get(addr, "/hysteresis?ms=3600000").await.0, 200);
    let mut low = vec![];
    let mut high = vec![];
    for i in 0..100 {
        let id = format!("client{i}");
        if point(&id) < 1 << 63 {
            if low.len() < 2 {
                low.push(id);
            }
        } else if high.len() < 2 {
            high.push(id);
        }
        if low.len() == 2 && high.len() == 2 {
            break;
        }
    }
    let ids = [
        low[0].clone(),
        high[0].clone(),
        low[1].clone(),
        high[1].clone(),
    ];
    let mut sockets = vec![];
    for id in &ids[..3] {
        sockets.push(join(addr, id, 1, 0).await);
    }
    assert_eq!(get(addr, "/publish").await.0, 200);
    let mut last = [0u64; 4];
    for (i, ws) in sockets.iter_mut().enumerate() {
        while last[i] < 1 {
            assert!(!consume(frame(ws).await, &mut last[i]));
        }
    }
    sockets.push(join(addr, &ids[3], 1, 1).await);
    last[3] = 1;
    assert_eq!(get(addr, "/map").await.1, "1");
    assert_eq!(get(addr, "/publish").await.0, 200);
    for i in [0, 2] {
        while last[i] < 2 {
            assert!(!consume(frame(&mut sockets[i]).await, &mut last[i]));
        }
    }
    for i in [1, 3] {
        while !consume(frame(&mut sockets[i]).await, &mut last[i]) {}
    }
    assert_eq!(get(addr, "/map").await.1, "2");
    // Publish during the disconnection. Rejoin exclusively through the front and directory.
    assert_eq!(get(addr, "/publish").await.0, 200);
    for i in [1, 3] {
        sockets[i] = join(addr, &ids[i], 1, last[i]).await;
        let (status, h) = get(addr, &format!("/history?n={}", last[i])).await;
        assert_eq!(status, 200);
        for n in h
            .split(',')
            .filter(|s| !s.is_empty())
            .map(|n| n.parse::<u64>().unwrap())
        {
            assert_eq!(n, last[i] + 1);
            last[i] = n;
        }
        assert_eq!(last[i], 3);
    }
    for i in [0, 2] {
        while last[i] < 3 {
            assert!(!consume(frame(&mut sockets[i]).await, &mut last[i]));
        }
    }
    assert_eq!(get(addr, "/publish").await.0, 200);
    for (i, ws) in sockets.iter_mut().enumerate() {
        while last[i] < 4 {
            assert!(!consume(frame(ws).await, &mut last[i]));
        }
    }
    // Both lower-half clients leave: only an empty edge drains into its
    // neighbour (ADR 0040, section 7, amendment of 2026-12-14), and the
    // upper half's two sockets fit the 60% pair rule.
    sockets[2].close(None).await.unwrap();
    sockets[0].close(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(get(addr, "/publish").await.0, 200);
    assert_eq!(get(addr, "/map").await.1, "2");
    for i in [1, 3] {
        while last[i] < 5 {
            assert!(!consume(frame(&mut sockets[i]).await, &mut last[i]));
        }
    }
    // The merge is held: still two edges after a publish, and the sockets are served.
    for i in [1, 3] {
        sockets[i]
            .send(Message::Text(r#"{"t":"ping"}"#.into()))
            .await
            .unwrap();
        loop {
            let f = frame(&mut sockets[i]).await;
            let pong = f.to_text().is_ok_and(|s| s.contains("pong"));
            assert!(!consume(f, &mut last[i]));
            if pong {
                break;
            }
        }
    }
    // Let the merge go. Its round comes with the next publish, and the split's
    // own steps are done by then or finished first: the test waits below for
    // the map and the state, not for a time.
    assert_eq!(get(addr, "/hysteresis?ms=0").await.0, 200);
    assert_eq!(get(addr, "/publish").await.0, 200);
    for _ in 0..500 {
        if get(addr, "/map").await.1 == "1" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(get(addr, "/map").await.1, "1");
    for _ in 0..500 {
        if get(addr, "/state").await.1 == "1,0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        get(addr, "/state").await.1,
        "1,0",
        "drained child must end and leave the push list"
    );
    sockets[0] = join(addr, &ids[0], 1, last[0]).await;
    let (status, h) = get(addr, &format!("/history?n={}", last[0])).await;
    assert_eq!(status, 200);
    for n in h
        .split(',')
        .filter(|s| !s.is_empty())
        .map(|n| n.parse::<u64>().unwrap())
    {
        assert_eq!(n, last[0] + 1);
        last[0] = n;
    }
    assert_eq!(last[0], 6);
    for i in [1, 3] {
        while last[i] < 6 {
            assert!(!consume(frame(&mut sockets[i]).await, &mut last[i]));
        }
    }
    assert_eq!(get(addr, "/publish").await.0, 200);
    for i in [0, 1, 3] {
        while last[i] < 7 {
            assert!(!consume(frame(&mut sockets[i]).await, &mut last[i]));
        }
        sockets[i].close(None).await.unwrap();
    }
    let _ = stop.send(());
    server.await.unwrap().unwrap();
}

/// Each task is a paced real browser-like socket with HTTP gap recovery.
async fn relay_client(
    addr: SocketAddr,
    id: String,
    last: std::sync::Arc<std::sync::atomic::AtomicU64>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) {
    use std::sync::atomic::Ordering;
    loop {
        let n = last.load(Ordering::SeqCst);
        let connection = tokio::select! {
            _=&mut stop=>return,
            c=tokio_tungstenite::connect_async(format!("ws://{addr}/r5/join?c={id}&e=1&n={n}"))=>c,
        };
        if let Ok((mut ws, _)) = connection {
            let ready =
                tokio::select! {_=&mut stop=>{let _=ws.close(None).await;return;},f=ws.next()=>f};
            if matches!(ready,Some(Ok(Message::Text(ref t))) if t.contains("ready")) {
                let (status, h) = through_front(addr, &format!("/r5/history?n={n}")).await;
                assert_eq!(status, 200, "history: {h}");
                let mut cursor = n;
                for n in h
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(|n| n.parse::<u64>().unwrap())
                {
                    assert_eq!(n, cursor + 1);
                    cursor = n;
                }
                last.store(cursor, Ordering::SeqCst);
                loop {
                    let f = tokio::select! {_=&mut stop=>{let _=ws.close(None).await;return;},f=ws.next()=>f};
                    match f {
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                        Some(Ok(f)) => {
                            let gap = if let Message::Text(ref text) = f {
                                let j: serde_json::Value = serde_json::from_str(text).unwrap();
                                j["t"] == "behind"
                                    || (j["t"] == "m" && j["n"].as_u64().unwrap() > cursor + 1)
                            } else {
                                false
                            };
                            if gap {
                                let (status, h) =
                                    through_front(addr, &format!("/r5/history?n={cursor}")).await;
                                assert_eq!(status, 200, "history: {h}");
                                for n in h
                                    .split(',')
                                    .filter(|s| !s.is_empty())
                                    .map(|n| n.parse::<u64>().unwrap())
                                {
                                    assert_eq!(n, cursor + 1);
                                    cursor = n;
                                }
                            }
                            assert!(!consume(f, &mut cursor));
                            last.store(cursor, Ordering::SeqCst);
                        }
                    }
                }
            }
        }
        tokio::select! {_=&mut stop=>return,_=tokio::time::sleep(Duration::from_millis(100))=>{}}
    }
}
/// `path` through the front, sent again while the front refuses it as busy.
/// With 64 instances the front has 7 slots, and a quarter of them, one
/// call, may wait on one actor (ADR 0023): a join's poke of the pusher, or
/// its call to the room, already waiting makes a status read or a publish
/// fail at once, before anything runs. Any other answer is returned.
async fn through_front(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut answer = get(addr, path).await;
    for _ in 0..50 {
        let (status, body) = &answer;
        let busy = *status == 503
            && (body.contains("front busy: too many front requests waiting on this actor")
                || body.contains("front busy: too many front calls waiting on this node"));
        if !busy {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        answer = get(addr, path).await;
    }
    answer
}
/// A publish through the front (`/r5/publish`): its position, or a
/// failure naming what the front answered instead.
async fn relay_publish(addr: SocketAddr) -> u64 {
    let (status, body) = through_front(addr, "/r5/publish").await;
    match (status, body.parse()) {
        (200, Ok(n)) => n,
        _ => panic!("publish answered {status}: {body:?}"),
    }
}
/// The relay pusher's counts (`/r5/state`), or a failure naming what it
/// answered instead.
async fn relay_state(addr: SocketAddr) -> Vec<usize> {
    let (status, body) = through_front(addr, "/r5/state").await;
    let counts: Result<Vec<usize>, _> = body.split(',').map(str::parse).collect();
    match (status, counts) {
        (200, Ok(counts)) => counts,
        _ => panic!("state answered {status}: {body:?}"),
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_relays_grow_deliver_and_retire() {
    let wasm = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let front_wasm = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 64,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&rt, &wasm);
    let front = HttpComponent::new(rt.clone(), &guests::compile(&rt, &front_wasm)).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut cfg = ActorConfig::new(data.path());
    // Keep the epoch stable while testing scaling; crash/hibernate is covered separately.
    cfg.mailbox.idle_timeout = Duration::from_secs(120);
    for c in ["room", "pusher", "edge", "directory", "relay"] {
        cfg.access.set(c, wasmkeep_server::Access::Internal);
    }
    let svc = ActorService::new(
        rt,
        cfg,
        ["room", "pusher", "edge", "directory", "relay"]
            .into_iter()
            .map(|c| (c.into(), component.clone(), wasm.clone()))
            .collect(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve_with(
        listener,
        App {
            front: Some(front),
            actors: Some(svc),
        },
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));

    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };
    // Thirty-four distinct coarse buckets; at capacity two every occupied pair splits.
    let mut ids = vec![None; 34];
    for i in 0..10000 {
        let id = format!("relay-client{i}");
        let bin = (point(&id) >> 58) as usize;
        if bin < 34 && ids[bin].is_none() {
            ids[bin] = Some(id);
        }
        if ids.iter().all(Option::is_some) {
            break;
        }
    }
    let mut clients = vec![];
    let mut head: u64;
    for id in ids {
        let last = Arc::new(AtomicU64::new(0));
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(relay_client(addr, id.unwrap(), last.clone(), stopped));
        clients.push((last, stop, task));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (status, _) = get(addr, "/r5/publish").await;
        assert_eq!(status, 200);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(
            Instant::now() < deadline,
            "growth deadline: {}",
            get(addr, "/r5/state").await.1
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        head = relay_publish(addr).await;
        let counts = relay_state(addr).await;
        if counts[0] > 16
            && counts[1] > 0
            && counts[2] == 0
            && clients
                .iter()
                .all(|(n, _, _)| n.load(Ordering::SeqCst) >= head.saturating_sub(1))
        {
            break;
        }
    }
    // Prove contiguous live delivery to every client after the layer is active.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        head = relay_publish(addr).await;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while clients
        .iter()
        .any(|(n, _, _)| n.load(Ordering::SeqCst) < head)
    {
        assert!(
            Instant::now() < deadline,
            "every client must catch up through relays"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // An edge that a relay feeds takes orders from the pusher still: one client is
    // disconnected (#1119), and the others read on.
    let url = format!("ws://{addr}/r5/join?c=leaver&e=1&n={head}");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut leaver = loop {
        if let Ok((mut ws, _)) = tokio_tungstenite::connect_async(&url).await
            && let Some(Ok(Message::Text(t))) = ws.next().await
            && t.contains("ready")
        {
            break ws;
        }
        assert!(Instant::now() < deadline, "the leaver does not get in");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let relays = relay_state(addr).await[1];
    assert!(relays > 0, "the edges are fed by relays");
    let (status, said) = through_front(addr, "/r5/disconnect?c=leaver").await;
    assert_eq!((status, said.as_str()), (200, "1,0"));
    let code = loop {
        if let Message::Close(Some(close)) = frame(&mut leaver).await {
            break u16::from(close.code);
        }
    };
    assert_eq!(code, 4403);
    head = relay_publish(addr).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while clients
        .iter()
        .any(|(n, _, _)| n.load(Ordering::SeqCst) < head)
    {
        assert!(Instant::now() < deadline, "the others read on");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    while clients.len() > 1 {
        let (_, stop, task) = clients.pop().unwrap();
        let _ = stop.send(());
        task.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    // At most one merge a window (1 s here, ADR 0040, section 7, amendment
    // of 2026-11-28): the group shrinks from up to 38 edges to 12 in about
    // half a minute.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        assert!(
            Instant::now() < deadline,
            "retirement deadline: {}",
            get(addr, "/r5/state").await.1
        );
        head = relay_publish(addr).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let counts = relay_state(addr).await;
        if counts[0] <= 12 && counts[1] == 0 && counts[2] == 0 {
            break;
        }
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while clients[0].0.load(Ordering::SeqCst) < head {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (_, done, task) = clients.pop().unwrap();
    let _ = done.send(());
    task.await.unwrap();
    let _ = stop.send(());
    server.await.unwrap().unwrap();
}
/// ADR 0040, section 13: a group as a 0.6.0 room left it (the room the
/// controller: its scale rows, the map's owner and the edges' room) moves
/// to its pusher, and its sockets receive the next publish from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_scaling_a_0_6_0_room_moves_to_its_pusher() {
    let wasm = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let front_wasm = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&rt, &wasm);
    let front = HttpComponent::new(rt.clone(), &guests::compile(&rt, &front_wasm)).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut cfg = ActorConfig::new(data.path());
    cfg.mailbox.idle_timeout = Duration::from_secs(120);
    for c in ["room", "pusher", "edge", "directory", "relay"] {
        cfg.access.set(c, wasmkeep_server::Access::Internal);
    }
    let svc = ActorService::new(
        rt,
        cfg,
        ["room", "pusher", "edge", "directory", "relay"]
            .into_iter()
            .map(|c| (c.into(), component.clone(), wasm.clone()))
            .collect(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve_with(
        listener,
        App {
            front: Some(front),
            actors: Some(svc),
        },
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));
    let (status, body) = get(addr, "/r6/legacy-boot?room=legacy").await;
    assert_eq!(status, 200, "{body}");
    let (_, owner) = get(addr, "/r6/owner?room=legacy").await;
    assert!(
        owner.ends_with("/room/legacy"),
        "the 0.6.0 room owns the map: {owner}"
    );
    let (_, rows) = get(addr, "/r6/legacy-rows?room=legacy").await;
    assert!(rows.contains("wasmkeep_room_scale"), "{rows}");
    // A client joins through the old map; its poke wakes the pusher.
    let mut ws = None;
    for _ in 0..50 {
        if let Ok((mut s, _)) =
            tokio_tungstenite::connect_async(format!("ws://{addr}/r6/join?room=legacy&c=old&n=0"))
                .await
        {
            assert!(frame(&mut s).await.to_text().unwrap().contains("ready"));
            ws = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let mut ws = ws.expect("join");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (_, owner) = get(addr, "/r6/owner?room=legacy").await;
        let (_, rows) = get(addr, "/r6/legacy-rows?room=legacy").await;
        if owner.ends_with("/pusher/legacy") && rows.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the move: owner {owner}, rows {rows}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The edge now takes the pusher's pushes (its rewritten configuration parses).
    let (status, n) = get(addr, "/r6/publish?room=legacy&id=after-move").await;
    assert_eq!(status, 200, "{n}");
    let n: u64 = n.parse().unwrap();
    let mut last = n - 1;
    while last < n {
        assert!(!consume(frame(&mut ws).await, &mut last));
    }
    let (_, children) = get(addr, "/r6/children?room=legacy").await;
    let (_, map) = get(addr, "/r6/map?room=legacy").await;
    assert_eq!(children, map, "the adopted children are the map's");
    let _ = stop.send(());
    server.await.unwrap().unwrap();
}
/// ADR 0040, section 7, second amendment of 2026-11-28: the scale window
/// survives the pusher's hibernation. The room `quiet` (capacity 5, idle
/// rounds every 3 s) on a node that hibernates an idle actor after 1 s, so
/// the pusher leaves memory between its idle rounds, with a 5 s window.
/// Four clients split the first edge; the two of the upper half are not
/// joined again, so that edge stays empty beside one holding two. With no
/// publish, only idle rounds run, each in a new pusher instance: the empty
/// edge is merged all the same, once its window has passed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_scaling_an_emptied_edge_merges_across_the_pushers_hibernation() {
    let wasm = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let front_wasm = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
    let rt = Runtime::new(&RuntimeConfig {
        max_instances: 16,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&rt, &wasm);
    let front = HttpComponent::new(rt.clone(), &guests::compile(&rt, &front_wasm)).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut cfg = ActorConfig::new(data.path());
    // Under the room's idle round (3 s): the pusher hibernates between them.
    cfg.mailbox.idle_timeout = Duration::from_secs(1);
    for c in ["room", "pusher", "edge", "directory", "relay"] {
        cfg.access.set(c, wasmkeep_server::Access::Internal);
    }
    let svc = ActorService::new(
        rt,
        cfg,
        ["room", "pusher", "edge", "directory", "relay"]
            .into_iter()
            .map(|c| (c.into(), component.clone(), wasm.clone()))
            .collect(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(wasmkeep_server::serve_with(
        listener,
        App {
            front: Some(front),
            actors: Some(svc),
        },
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));
    let children = || async {
        let (status, c) = get(addr, "/r6/children?room=quiet").await;
        if status == 200 {
            c.split(',').count()
        } else {
            0
        }
    };
    assert_eq!(get(addr, "/r6/history?room=quiet&n=0").await.0, 200);
    assert_eq!(get(addr, "/r6/hysteresis?room=quiet&ms=5000").await.0, 200);
    // Two clients in each half of the space.
    let (mut lower, mut upper) = (vec![], vec![]);
    for i in 0.. {
        let id = format!("quiet-client{i}");
        let half = if point(&id) < 1 << 63 {
            &mut lower
        } else {
            &mut upper
        };
        if half.len() < 2 {
            half.push(id);
        }
        if lower.len() == 2 && upper.len() == 2 {
            break;
        }
    }
    let mut kept = vec![];
    let mut gone = vec![];
    for (ids, into) in [(&lower, &mut kept), (&upper, &mut gone)] {
        for id in ids {
            let mut joined = None;
            for _ in 0..100 {
                let url = format!("ws://{addr}/r6/join?room=quiet&c={id}&n=0");
                if let Ok((mut ws, _)) = tokio_tungstenite::connect_async(url).await
                    && frame(&mut ws).await.to_text().unwrap().contains("ready")
                {
                    joined = Some(ws);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            into.push(joined.expect("join failed"));
        }
    }
    // Four sockets on one edge of 5: it splits, and closes the upper half.
    let deadline = Instant::now() + Duration::from_secs(30);
    while children().await != 2 || !get(addr, "/r6/op?room=quiet").await.1.is_empty() {
        assert!(Instant::now() < deadline, "no split");
        let _ = get(addr, "/r6/publish?room=quiet").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    drop(gone);
    // From here on no publish: only the idle rounds. Watch the pusher's
    // instances. Each look names the instance it reached (and the alarms it
    // ran), and the looks are 4 s apart. A look wakes an instance; an idle
    // round or the merge's burst can follow within the next second and keep
    // it until about 2.3 s after the look (a burst of a few hundred ms, then
    // the 1 s idle timeout, more on a stalled runner). By the next look it is
    // gone, unless it never left: the rounds are 3 s apart, so an instance
    // that stays in memory is reached by both looks.
    // The alarms an instance ran prove nothing: the merge itself is a burst
    // of chained alarms, and a slow runner can make a look land in the
    // second after it, on an instance that is about to hibernate.
    // Looks go on after the merge so that there are always three.
    let started = Instant::now();
    let mut seen: Vec<String> = vec![];
    loop {
        tokio::time::sleep(Duration::from_millis(4000)).await;
        let (_, look) = get(addr, "/r6/alarms?room=quiet").await;
        let (alarms, instance) = look.split_once('@').expect("alarms@instance");
        eprintln!(
            "{:?} after the split: pusher instance {instance} has run {alarms} alarms",
            started.elapsed()
        );
        assert!(
            !seen.iter().any(|i| i == instance),
            "pusher instance {instance} was reached twice, 4 s apart: it stayed in memory (looks: {seen:?})"
        );
        seen.push(instance.to_owned());
        let merged = children().await == 1;
        if merged && seen.len() >= 3 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the empty edge was not merged (looks: {seen:?})"
        );
    }
    eprintln!(
        "merged within {:?} after the split, across {} pusher instances",
        started.elapsed(),
        seen.len()
    );
    drop(kept);
    let _ = stop.send(());
    server.await.unwrap().unwrap();
}

type Stop = (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
);
async fn stopped(svc: ActorService, (stop, server): Stop) {
    drop(stop);
    server.await.unwrap().unwrap();
    drop(svc);
}
/// A node with the class `pusher` of the test guest, and `room` of `room`, with this
/// configuration; its actors hibernate after 300 ms.
async fn room_and_pusher(
    data: &std::path::Path,
    room: &[u8],
    config: &str,
) -> (ActorService, SocketAddr, Stop) {
    let pusher = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let rt = Runtime::new(&RuntimeConfig::default()).unwrap();
    let mut cfg = ActorConfig::new(data);
    cfg.mailbox.idle_timeout = Duration::from_millis(300);
    let vars = wasmkeep_server::env::parse(config).unwrap();
    cfg.config.insert("room".into(), vars);
    let class =
        |name: &str, wasm: &[u8]| (name.to_owned(), guests::compile(&rt, wasm), wasm.to_vec());
    let classes = vec![class("room", room), class("pusher", &pusher)];
    let svc = ActorService::new(rt, cfg, classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(wasmkeep_server::serve(listener, svc.clone(), async {
        let _ = stopped.await;
    }));
    (svc, addr, (stop, server))
}

/// Whether the room syncs a message before its pusher has it, in two instances.
async fn confirms(svc: &ActorService, addr: SocketAddr, room: &str) -> [bool; 2] {
    let mut synced = [false; 2];
    for synced in &mut synced {
        // The first event of an instance opens an epoch, durably.
        let path = format!("/actor/pusher/{room}/test-publish-and-pull");
        assert_eq!(get(addr, &path).await, (200, "1".into()));
        let before = wasmkeep_storage::faults::local_syncs();
        assert_eq!(get(addr, &path).await, (200, "1".into()));
        *synced = wasmkeep_storage::faults::local_syncs() > before;
        let begun = Instant::now();
        while svc.resident() > 0 {
            assert!(begun.elapsed().as_secs() < 20, "no hibernation");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    synced
}

/// A room with `confirm` hands a message to its pusher only once it is durable, in each
/// instance: `on-init` runs once for a component, not for each instance of an actor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_room_that_confirms_does_so_after_a_hibernation_too() {
    let room = guests::build_guest("tests/guests/room-scaling", "room_scaling_guest");
    let data = tempfile::tempdir().unwrap();
    let (svc, addr, stop) = room_and_pusher(data.path(), &room, "").await;
    assert_eq!(confirms(&svc, addr, "confirmed").await, [true, true]);
    assert_eq!(confirms(&svc, addr, "plain").await, [false, false]);
    stopped(svc, stop).await;
}

/// The room that a release has is told by its configuration, and says what is wrong in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_released_room_is_told_by_configuration() {
    let room = guests::build_guest("../../examples/patterns/big-room", "patterns_big_room");
    let data = tempfile::tempdir().unwrap();
    for (config, says) in [
        ("CONFIRM=yes", "CONFIRM must be true or false"),
        ("CAPACITY=501", "CAPACITY must be a number from 1 to 500"),
        (
            "ROOM_CLASS=lobby",
            "this class is room, and the room's are lobby, pusher, edge and relay",
        ),
        ("EDGE_CLASS=relay", "must be four classes"),
        (
            "DIRECTORY=directory/lobby",
            "DIRECTORY must have {name} in it",
        ),
        ("EDGES=", "EDGES must be a list like `edge/a,edge/b`"),
        ("EDGES=edge/a,", "EDGES must be a list like"),
        ("EDGES=edge/a,b", "EDGES must be a list like"),
    ] {
        let (svc, addr, stop) = room_and_pusher(data.path(), &room, config).await;
        let (status, body) = get(addr, "/actor/room/r/").await;
        assert_eq!(status, 500, "{config}: {body}");
        assert!(body.contains(says), "{config}: {body}");
        stopped(svc, stop).await;
    }
    // The same actor: `on-init` does not run again for another configuration.
    let (svc, addr, stop) = room_and_pusher(data.path(), &room, "CONFIRM=true").await;
    assert_eq!(confirms(&svc, addr, "r").await, [true, true]);
    stopped(svc, stop).await;
    let (svc, addr, stop) = room_and_pusher(data.path(), &room, "").await;
    assert_eq!(confirms(&svc, addr, "r").await, [false, false]);
    stopped(svc, stop).await;
}
