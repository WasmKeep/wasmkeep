//! How a gated hold ends, and what becomes of the answers it holds (ADR
//! 0067, the table under "What must hold"): one test for each line that
//! needs one. Each ends by asking the other node, which has the bucket and
//! nothing else: what it answers is what a caller may have been told.

use super::gated::{b_answers, gated_pair, segments, spawn_send, warmed};
use super::*;

type Answers = Vec<tokio::task::JoinHandle<Reply>>;

/// `n` plain writes to x on a, sent at once: their answers are held while
/// the bucket is slow.
fn writes(p: &Pair, n: usize) -> Answers {
    (0..n)
        .map(|_| spawn_send(p.a.addr, "POST", "/actor/t/x/plain"))
        .collect()
}

/// Every answer came, as `200`: the counts they tell, sorted.
async fn all_told(answers: Answers) -> Vec<String> {
    let mut told = Vec::new();
    for answer in answers {
        let r = answer.await.unwrap();
        assert_eq!(r.status, 200, "{}", r.body);
        told.push(r.body.trim().to_owned());
    }
    told.sort();
    told
}

fn is_unknown(r: &Reply) {
    assert_eq!(r.status, 503, "{}", r.body);
    assert_eq!(
        r.header("x-wasmkeep-outcome").as_deref(),
        Some("unknown"),
        "{}",
        r.head
    );
}

/// What b answers for `path` now, with a cut off from the bucket.
async fn b_has(p: &Pair, path: &str) -> String {
    let r = b_answers(p, path).await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    r.body.trim().to_owned()
}

/// Sleep: the hold flushes to its barrier, every held answer goes out,
/// and then the actor is let go.
#[tokio::test(flavor = "multi_thread")]
async fn a_sleep_lets_every_held_answer_go_first() {
    let p = gated_pair(Duration::from_secs(30), |c| {
        c.mailbox.idle_timeout = Duration::from_millis(300);
        c.max_unsent_age = Duration::from_secs(5);
    })
    .await;
    warmed(&p).await;
    p.flaky.delay_wal_ms.store(700, Ordering::SeqCst);
    let answers = writes(&p, 3);
    assert_eq!(all_told(answers).await, ["2", "3", "4"]);
    eventually("hibernated", async || p.a.service.resident() == 0).await;
    p.flaky.delay_wal_ms.store(0, Ordering::SeqCst);
    assert_eq!(b_has(&p, "/actor/t/x/plain").await, "4");
}

/// A drain: the same, and the node that takes over has all of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_lets_every_held_answer_go_before_it_hands_over() {
    let p = gated_pair(Duration::from_secs(30), |c| {
        c.max_unsent_age = Duration::from_secs(5);
    })
    .await;
    warmed(&p).await;
    p.flaky.delay_wal_ms.store(600, Ordering::SeqCst);
    let answers = writes(&p, 3);
    eventually("an upload is under way", async || {
        segments(&p).await > 0 && !answers[0].is_finished()
    })
    .await;
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    drain(&store, "a").await;
    assert_eq!(all_told(answers).await, ["2", "3", "4"]);
    eventually("a handed the actor over", async || {
        lease_holder(&store, "x").await.as_deref() != Some("a")
    })
    .await;
    let r = poll_get(p.b.addr, "/actor/t/x/plain").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "4", Some("b")),
        "{}",
        r.body
    );
}

/// An operator's move: the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_lets_every_held_answer_go_before_it_hands_over() {
    let p = gated_pair(Duration::from_secs(30), |c| {
        c.max_unsent_age = Duration::from_secs(5);
    })
    .await;
    warmed(&p).await;
    p.flaky.delay_wal_ms.store(600, Ordering::SeqCst);
    let answers = writes(&p, 3);
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    request_move(&store, "x", "b").await;
    assert_eq!(all_told(answers).await, ["2", "3", "4"]);
    eventually("b holds the actor", async || {
        lease_holder(&store, "x").await.as_deref() == Some("b")
    })
    .await;
    let r = poll_get(p.b.addr, "/actor/t/x/plain").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "4", Some("b")),
        "{}",
        r.body
    );
}

/// A clean stop with a bucket that answers: every held answer goes out
/// within the stop, and nothing is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_clean_stop_lets_every_held_answer_go() {
    let p = gated_pair(Duration::from_secs(30), |c| {
        c.max_unsent_age = Duration::from_secs(5);
    })
    .await;
    warmed(&p).await;
    p.flaky.delay_wal_ms.store(400, Ordering::SeqCst);
    let answers = writes(&p, 3);
    eventually("the writes ran", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 0 && segments(&p).await > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    p.a.service.shutdown(Duration::from_secs(10)).await;
    assert_eq!(all_told(answers).await, ["2", "3", "4"]);
    p.flaky.delay_wal_ms.store(0, Ordering::SeqCst);
    let r = poll_get(p.b.addr, "/actor/t/x/plain").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "4", Some("b")),
        "{}",
        r.body
    );
}

/// A clean stop behind a bucket that is too slow for it: what is still
/// held at the deadline fails as "unknown", and nobody was told of a
/// write that the next owner may not have.
#[tokio::test(flavor = "multi_thread")]
async fn a_clean_stop_behind_a_slow_bucket_fails_what_is_left_as_unknown() {
    let p = gated_pair(Duration::from_secs(30), |c| {
        c.max_unsent_age = Duration::from_secs(5);
    })
    .await;
    warmed(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let answers = writes(&p, 2);
    eventually("the first write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = std::time::Instant::now();
    p.a.service.shutdown(Duration::from_secs(1)).await;
    assert!(started.elapsed() < Duration::from_secs(4));
    for answer in answers {
        is_unknown(&answer.await.unwrap());
    }
}

/// A cut event (here a trap after a write): its commit stays and is
/// uploaded, and the host's answer for it is held for that upload.
#[tokio::test(flavor = "multi_thread")]
async fn the_answer_for_a_trapped_event_waits_for_the_commit_it_left() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let trapped = spawn_send(p.a.addr, "POST", "/actor/t/x/out?do=trap");
    eventually("the trapped event's write is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !trapped.is_finished(),
        "the caller was told of the trap before the bucket had its write"
    );
    p.flaky.hold_wal_puts.send_replace(false);
    let r = trapped.await.unwrap();
    assert_ne!(r.status, 200, "{}", r.body);
    assert_eq!(r.header("x-wasmkeep-outcome"), None, "{}", r.head);
    assert_eq!(b_has(&p, "/actor/t/x/plain").await, "2");
}

/// `delete-self`: the answer waits for the reset. A caller that is told
/// "ok" finds the actor empty on any node, at once.
#[tokio::test(flavor = "multi_thread")]
async fn the_answer_of_a_deleting_event_waits_for_the_reset() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    p.flaky.delay_wal_ms.store(300, Ordering::SeqCst);
    let r = send(p.a.addr, "POST", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    let r = send(p.a.addr, "POST", "/actor/t/x/delete", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "ok"), "{}", r.body);
    assert_eq!(b_has(&p, "/actor/t/x/plain").await, "0");
}

/// `delete-self-durable`: a flush, then the reset, inside the call; the
/// answer after it goes out, and the actor is empty everywhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_delete_flushes_resets_and_answers() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let before = segments(&p).await;
    p.flaky.delay_wal_ms.store(200, Ordering::SeqCst);
    let held = writes(&p, 2);
    eventually("the writes ran", async || segments(&p).await > before).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    assert_eq!(all_told(held).await, ["2", "3"]);
    assert_eq!(b_has(&p, "/actor/t/x/plain").await, "0");
}

/// The caller leaves: its answer is dropped, and the write stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_leaves_loses_its_answer_and_not_the_write() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let mut gone = TcpStream::connect(p.a.addr).await.unwrap();
    gone.write_all(b"POST /actor/t/x/durable HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    drop(gone);
    tokio::time::sleep(Duration::from_millis(200)).await;
    p.flaky.hold_wal_puts.send_replace(false);
    let r = send(p.a.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    assert_eq!(b_has(&p, "/actor/t/x/durable").await, "1");
}

/// The node dies with answers held: no caller is told "saved", and the
/// node that takes over has what was acknowledged and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_node_told_nobody_of_a_write_that_is_lost() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    p.flaky.hold_wal_puts.send_replace(true);
    let write = spawn_send(p.a.addr, "POST", "/actor/t/x/durable");
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    let read = spawn_send(p.a.addr, "GET", "/actor/t/x/durable");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!write.is_finished() && !read.is_finished());
    // The node is gone, and what it had in flight never lands. (A process
    // cannot be killed inside a test: the node is cut off from the bucket
    // and stopped, and the upload that it had sent is lost on the way.)
    let Pair {
        a, b, flaky, _dirs, ..
    } = p;
    flaky.down.store(true, Ordering::SeqCst);
    flaky.fail_wal.store(u32::MAX, Ordering::SeqCst);
    drop(a);
    flaky.hold_wal_puts.send_replace(false);
    for answer in [write, read] {
        let r = answer.await.unwrap();
        assert_ne!(r.status, 200, "told of a write that is lost: {}", r.body);
    }
    let started = std::time::Instant::now();
    let r = loop {
        let r = poll_get(b.addr, "/actor/t/x/durable").await;
        if r.node.as_deref() == Some("b") || started.elapsed() > Duration::from_secs(15) {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("b")),
        "{}",
        r.body
    );
}

/// The lease is lost with answers held (the node is cut off from the
/// bucket, and lives): all of them fail as "unknown", and the second
/// node, which takes the actor over, never had their write.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_lease_fails_what_is_held_and_the_next_owner_never_had_it() {
    leases_run_out();
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    p.flaky.hold_wal_puts.send_replace(true);
    let write = spawn_send(p.a.addr, "POST", "/actor/t/x/durable");
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    let read = spawn_send(p.a.addr, "GET", "/actor/t/x/durable");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!write.is_finished() && !read.is_finished());
    // a hears nothing from the bucket any more: its lease runs out.
    p.flaky.down.store(true, Ordering::SeqCst);
    for answer in [write, read] {
        let r = tokio::time::timeout(Duration::from_secs(15), answer)
            .await
            .expect("an answer was still held after the lease ran out")
            .unwrap();
        is_unknown(&r);
    }
    assert_eq!(b_has(&p, "/actor/t/x/durable").await, "1");
    // The upload that was in flight lands late, under a lease that is
    // over: it is on no chain, and changes nothing.
    p.flaky.hold_wal_puts.send_replace(false);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let r = poll_get(p.b.addr, "/actor/t/x/durable").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("b")),
        "{}",
        r.body
    );
}

/// A forward and a call say "unknown" once guest code ran (G7): the node
/// in front hands on the owner's answer as it is, and an actor that called
/// reads a failure that is not "not run".
#[tokio::test(flavor = "multi_thread")]
async fn a_forward_and_a_call_are_told_unknown_once_the_guest_ran() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let r = send(p.a.addr, "POST", "/actor/t/z/plain", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    p.flaky.hold_wal_puts.send_replace(true);
    let forwarded = spawn_send(p.b.addr, "POST", "/actor/t/x/durable");
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    let called = spawn_send(p.a.addr, "POST", "/actor/t/z/call?to=t%2Fx&path=%2Fdurable");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!forwarded.is_finished() && !called.is_finished());
    p.flaky.fail_wal.store(u32::MAX, Ordering::SeqCst);
    p.flaky.hold_wal_puts.send_replace(false);
    let r = forwarded.await.unwrap();
    is_unknown(&r);
    let r = called.await.unwrap();
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.starts_with("503:") && !r.body.contains("not run"),
        "{}",
        r.body
    );
    p.flaky.fail_wal.store(0, Ordering::SeqCst);
    assert_eq!(b_has(&p, "/actor/t/x/durable").await, "0");
}

/// `flush` waits for the bucket, in every class; meanwhile no other
/// event of the actor runs, and when it goes on every earlier answer is
/// free to go.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_waits_for_the_bucket_and_frees_what_was_held() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let before = segments(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let held = spawn_send(p.a.addr, "POST", "/actor/t/x/plain");
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    let flush = spawn_send(p.a.addr, "POST", "/actor/t/x/flush?n=1");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let behind = spawn_send(p.a.addr, "POST", "/actor/t/x/plain");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!held.is_finished() && !flush.is_finished() && !behind.is_finished());
    assert_eq!(segments(&p).await, before);
    p.flaky.hold_wal_puts.send_replace(false);
    let r = held.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    let r = flush.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "ok:3"), "{}", r.body);
    // It ran behind the flush, not beside it.
    let r = behind.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "4"), "{}", r.body);
    assert_eq!(b_has(&p, "/actor/t/x/plain").await, "4");
}
