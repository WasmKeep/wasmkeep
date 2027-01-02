//! The room for what a node holds of its gated answers (ADR 0067, the
//! amendment of 2027-01-01) on a cluster, with small limits and a slow
//! bucket: what is held never passes them, and everything ends with the
//! room full. Each test has the room of its process, and so its limits, to
//! itself.

use wasmkeep_server::gated_room::{Limits, limit_for_tests, most_for_tests, now_for_tests};

use super::gated::{gated_pair, spawn_send};
use super::gated_out::raw_reply;
use super::*;

/// A node whose gates hold `process` bytes at most.
async fn with_room(process: u64, wall: Duration, adjust: impl FnOnce(&mut Limits)) -> Pair {
    let mut limits = Limits {
        process,
        actor: process,
        ..Limits::default()
    };
    adjust(&mut limits);
    limit_for_tests(limits);
    // Every actor of a test stays, those that placement would send to the
    // other node too.
    INSTANCES.store(800, Ordering::SeqCst);
    gated_pair(wall, |c| {
        c.max_unsent_age = Duration::from_secs(20);
    })
    .await
}

async fn nothing_left() {
    eventually("all room is given back", async || {
        now_for_tests() == (0, 0, 0, 0)
    })
    .await;
}

/// Everything at once on a node with room for two bodies' frames: small
/// answers, bodies and heads larger than a place, chains of calls that cross
/// each other, and deletes, which free room only by their own end. The
/// bucket is slow, so the room is full nearly always. Nobody stands still,
/// everybody is answered, and neither what is held nor what is taken passes
/// the limit.
#[tokio::test(flavor = "multi_thread")]
async fn with_little_room_nothing_is_over_it_and_everybody_is_answered() {
    const ROOM: u64 = 100 << 10;
    let p = with_room(ROOM, Duration::from_secs(60), |_| {}).await;
    p.flaky.delay_wal_ms.store(40, Ordering::SeqCst);
    let addr = p.a.addr;
    let mut all = tokio::task::JoinSet::new();
    for round in 0..4 {
        for n in 0..8 {
            let chain = ["a", "b", "c", "d"].map(|c| format!("t%2F{c}{}", n % 3));
            let cross = [1, 3].map(|at: usize| chain[at].clone());
            for path in [
                format!("/actor/t/a{}/plain", n % 3),
                format!("/actor/t/p{n}/plain"),
                format!("/actor/t/big{n}/big-answer?kb=150"),
                format!("/actor/t/head{n}/big-answer?kb=1&head=30"),
                // Each calls the next. The two meet in two actors, in the
                // same order: the other way round they would wait for each
                // other's events, room or not.
                format!("/actor/t/s{n}/out?do=chain&to={}", chain.join(",")),
                format!("/actor/t/u{n}/out?do=chain&to={}", cross.join(",")),
                format!("/actor/t/gone{n}/delete"),
                format!("/actor/t/gone{n}-{round}/delete"),
            ] {
                all.spawn(async move {
                    let raw = raw_reply(addr, &path).await;
                    (path, raw)
                });
            }
        }
    }
    let ends = async {
        while let Some(done) = all.join_next().await {
            let (path, raw) = done.unwrap();
            assert!(
                raw.starts_with("HTTP/1.1 200"),
                "{path}: {}",
                &raw[..raw.len().min(300)]
            );
            if path.contains("kb=150") {
                assert_eq!(raw.matches('Z').count(), 150 << 10, "{path}");
            }
            if path.contains("/out?") {
                // Each call in the chain was answered.
                let calls = path.matches("t%2F").count();
                assert_eq!(raw.matches("200:").count(), calls, "{path}: {raw}");
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(120), ends)
        .await
        .unwrap_or_else(|_| panic!("they stand still: {:?}", now_for_tests()));
    nothing_left().await;
    let (held, taken) = most_for_tests();
    assert!(held <= taken && taken <= ROOM, "{held} {taken}");
    assert!(held > ROOM / 2, "{held} held at most: this shows nothing");
    let page = snapshots::metrics_page().await;
    let waits = |at: &str| {
        let line = format!("wasmkeep_gated_room_waits_total{{at=\"{at}\"}} ");
        page.lines()
            .find_map(|l| l.strip_prefix(&line))
            .map_or(0.0, |v| v.trim().parse::<f64>().unwrap())
    };
    assert!(
        waits("start") > 0.0 && waits("head") > 0.0,
        "nobody waited: this shows nothing"
    );
}

/// Rule 8: with the room full, an alarm and a socket's message run, since
/// they hold no answer. An event that can answer waits before it starts.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_and_a_sockets_message_do_not_wait_for_room() {
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    // For one frame of a body and its head, and then for no place.
    let p = with_room(35 << 10, Duration::from_secs(30), |_| {}).await;
    let url = format!("ws://{}/actor/t/x", p.a.addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    for name in ["y", "z"] {
        let r = send(p.a.addr, "POST", &format!("/actor/t/{name}/plain"), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    let r = send(p.a.addr, "POST", "/actor/t/alarmed/alarm?in=2000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    nothing_left().await;

    p.flaky.hold_wal_puts.send_replace(true);
    let addr = p.a.addr;
    let big = tokio::spawn(async move { raw_reply(addr, "/actor/t/z/big-answer?kb=100").await });
    eventually("a body has the room", async || now_for_tests().1 > 32 << 10).await;
    let waits = spawn_send(p.a.addr, "POST", "/actor/t/y/plain");
    eventually("an event waits for its place", async || {
        now_for_tests().3 == 1
    })
    .await;
    ws.send(Message::text("hello")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .expect("the message waits for room")
        .unwrap()
        .unwrap();
    assert_eq!(got, Message::text("hello"));
    eventually("the alarm ran", async || {
        snapshots::metrics_page().await.lines().any(|l| {
            l.starts_with("wasmkeep_event_duration_seconds_count")
                && l.contains("kind=\"alarm\"")
                && !l.ends_with(" 0")
        })
    })
    .await;
    assert!(!waits.is_finished() && !big.is_finished());
    assert_eq!(now_for_tests().3, 1, "the room was not full all along");
    p.flaky.hold_wal_puts.send_replace(false);
    let r = waits.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    assert_eq!(big.await.unwrap().matches('Z').count(), 100 << 10);
    nothing_left().await;
}

/// Rules 8 and 9 on a real guest: many events that delete their actor, each
/// with an answer that leaves no place in the room. What it answered goes
/// only once its reset is recorded, and that waits for no room, its own
/// answer's above all. A body behind a delete that finds none is refused.
#[tokio::test(flavor = "multi_thread")]
async fn many_deletes_end_with_the_room_full() {
    let p = with_room(33 << 10, Duration::from_secs(30), |_| {}).await;
    p.flaky.delay_wal_ms.store(50, Ordering::SeqCst);
    let addr = p.a.addr;
    let all: Vec<_> = (0..12)
        .map(|n| {
            tokio::spawn(async move {
                let plain = format!("/actor/t/gone{n}/plain");
                let r = send(addr, "POST", &plain, "").await;
                assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
                let large = format!("/actor/t/gone{n}/big-answer?head=30&delete");
                let raw = raw_reply(addr, &large).await;
                assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
                assert!(raw.matches('h').count() >= 30 << 10);
                let r = send(addr, "POST", &plain, "").await;
                assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
                let large = format!("/actor/t/gone{n}/big-answer?kb=300&delete");
                let raw = raw_reply(addr, &large).await;
                assert!(
                    raw.starts_with("HTTP/1.1 500") && raw.contains("actor error"),
                    "{}",
                    &raw[..raw.len().min(300)]
                );
                let r = send(addr, "POST", &plain, "").await;
                assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
            })
        })
        .collect();
    for one in all {
        tokio::time::timeout(Duration::from_secs(60), one)
            .await
            .unwrap_or_else(|_| panic!("they stand still: {:?}", now_for_tests()))
            .unwrap();
    }
    nothing_left().await;
    let (held, taken) = most_for_tests();
    assert!(held > 30 << 10 && taken <= 33 << 10, "{held} {taken}");
}

/// Rule 10 on a real connection: a caller that reads nothing of a body that
/// may go loses it after that time, with the guest still in its write. The
/// event ends, and its actor goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_reads_nothing_frees_the_room_after_its_time() {
    let p = with_room(4 << 20, Duration::from_secs(60), |l| {
        l.reader = Duration::from_secs(1);
    })
    .await;
    // Far more than the sockets in between take.
    let mut stream = TcpStream::connect(p.a.addr).await.unwrap();
    stream
        .write_all(
            b"POST /actor/t/x/big-answer?kb=40000 HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n",
        )
        .await
        .unwrap();
    // Else the next one, on a connection of its own, can be there first.
    eventually("its body has room", async || now_for_tests().1 > 32 << 10).await;
    let r = tokio::time::timeout(
        Duration::from_secs(30),
        send(p.a.addr, "POST", "/actor/t/x/plain", ""),
    )
    .await
    .expect("the actor stands behind a caller that does not read");
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    nothing_left().await;
    let page = snapshots::metrics_page().await;
    assert!(
        page.contains("wasmkeep_gated_bodies_cut_total{reason=\"reader\"} 1"),
        "it ended for another reason"
    );
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw).await;
    assert!(raw.iter().filter(|b| **b == b'Z').count() < 40_000 << 10);
}

/// A node that drains, and one that stops, with the room full and events in
/// the line for it: what is held goes, what waits is answered by a node or
/// told to come back, and nothing is left.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_drains_or_stops_with_the_room_full_gives_it_all_back() {
    let p = with_room(35 << 10, Duration::from_secs(30), |_| {}).await;
    for name in ["x", "y", "z"] {
        let r = send(p.a.addr, "POST", &format!("/actor/t/{name}/plain"), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    let full = async || {
        p.flaky.hold_wal_puts.send_replace(true);
        let addr = p.a.addr;
        let big =
            tokio::spawn(async move { raw_reply(addr, "/actor/t/z/big-answer?kb=100").await });
        eventually("a body has the room", async || now_for_tests().1 > 32 << 10).await;
        let waits =
            ["/actor/t/x/plain", "/actor/t/y/plain"].map(|path| spawn_send(p.a.addr, "POST", path));
        eventually("two events wait for their place", async || {
            now_for_tests().3 == 2
        })
        .await;
        (big, waits)
    };
    let (big, waits) = full().await;
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    drain(&store, "a").await;
    p.flaky.hold_wal_puts.send_replace(false);
    assert_eq!(big.await.unwrap().matches('Z').count(), 100 << 10);
    for one in waits {
        let r = one.await.unwrap();
        assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    }
    nothing_left().await;
}

/// A clean stop that the bucket does not keep up with, and an event that its
/// time limit ends, both with the room full.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_and_a_time_limit_with_the_room_full_give_it_all_back() {
    let p = with_room(35 << 10, Duration::from_secs(4), |_| {}).await;
    for name in ["x", "z"] {
        let r = send(p.a.addr, "POST", &format!("/actor/t/{name}/plain"), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    p.flaky.hold_wal_puts.send_replace(true);
    let addr = p.a.addr;
    // Its guest stands in its write until its time is over.
    let big = tokio::spawn(async move { raw_reply(addr, "/actor/t/z/big-answer?kb=200").await });
    eventually("a body has the room", async || now_for_tests().1 > 32 << 10).await;
    let waits = spawn_send(p.a.addr, "POST", "/actor/t/x/plain");
    eventually("an event waits for its place", async || {
        now_for_tests().3 == 1
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        !waits.is_finished(),
        "its time ran while it waited for room"
    );
    p.a.service.shutdown(Duration::from_secs(1)).await;
    let r = waits.await.unwrap();
    // The stop's end drops the answer that had the room. The event in the line
    // is told that it did not run, or has the room in that moment and is cut
    // at once: then nobody says that it did not run.
    let unknown = r.header("x-wasmkeep-outcome").as_deref() == Some("unknown");
    assert!(
        r.status == if unknown { 500 } else { 503 },
        "an event in the line at a stop's end: {} {}",
        r.head,
        r.body
    );
    let raw = big.await.unwrap();
    assert!(raw.matches('Z').count() < 200 << 10);
    nothing_left().await;
}
