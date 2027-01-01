//! `writes = "gated"` on a cluster (ADR 0067): every answer of the actor
//! waits until the bucket has the writes it can speak of, a read's too, while
//! the actor goes on and its commits share uploads.
//!
//! The class `t` is gated on node a (through the node's configuration, as a
//! deployed version names it); b restores from the bucket.

use super::*;

/// a (gated, behind `flaky`) and b (strict, the bucket as it is).
pub(super) async fn gated_pair(wall: Duration, adjust: impl FnOnce(&mut ActorConfig)) -> Pair {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=info")
        .with_test_writer()
        .try_init();
    let p = start_pair(Arc::new(InMemory::new()), wall, adjust).await;
    settle().await;
    p
}

/// The same nodes on a bucket of the test's own, before they see each other.
pub(super) async fn start_pair(
    shared: Arc<dyn ObjectStore>,
    wall: Duration,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Pair {
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let a = node_configured(
        "a",
        dirs.0.path(),
        &seen_by_a,
        idle,
        &["t"],
        test_actor_wasm(),
        wall,
        "",
        |c| {
            c.gated.insert("t".into());
            adjust(c);
        },
    )
    .await;
    let b = node_full(
        "b",
        dirs.1.path(),
        &shared,
        idle,
        "t",
        test_actor_wasm(),
        wall,
    )
    .await;
    Pair {
        a,
        b,
        flaky,
        _dirs: dirs,
    }
}

/// The first event, its first snapshot and segment up.
pub(super) async fn warmed(p: &Pair) {
    let r = send(p.a.addr, "POST", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// History segments in the bucket now.
pub(super) async fn segments(p: &Pair) -> usize {
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    bucket_keys(&store)
        .await
        .iter()
        .filter(|k| k.contains("/wal/"))
        .count()
}

/// a cut off from the bucket; b restores the actor and answers `path`.
pub(super) async fn b_answers(p: &Pair, path: &str) -> Reply {
    p.flaky.down.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(p.b.addr, path).await;
        if r.node.as_deref() == Some("b") || started.elapsed() > Duration::from_secs(10) {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(super) fn spawn_send(
    addr: SocketAddr,
    method: &'static str,
    path: &'static str,
) -> tokio::task::JoinHandle<Reply> {
    tokio::spawn(async move { send(addr, method, path, "").await })
}

/// No answer leaves before the bucket has its write (G1), a plain write's
/// neither, and a read's waits for the write it saw. Meanwhile the actor
/// goes on: the events behind the first one ran while its upload was held,
/// and their commits went up together.
#[tokio::test(flavor = "multi_thread")]
async fn every_answer_waits_for_the_bucket_while_the_actor_goes_on() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let before = segments(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let first = spawn_send(p.a.addr, "POST", "/actor/t/x/durable");
    eventually("the first write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    let plain = spawn_send(p.a.addr, "POST", "/actor/t/x/plain");
    let second = spawn_send(p.a.addr, "POST", "/actor/t/x/durable");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let read = spawn_send(p.a.addr, "GET", "/actor/t/x/durable");
    tokio::time::sleep(Duration::from_millis(400)).await;
    for (what, answer) in [("durable", &first), ("plain", &plain), ("read", &read)] {
        assert!(
            !answer.is_finished(),
            "a {what} answer left before the bucket had it"
        );
    }
    assert_eq!(segments(&p).await, before, "nothing landed");
    p.flaky.hold_wal_puts.send_replace(false);
    let r = first.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let r = plain.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    let r = second.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    // The read ran behind both durable writes, while the first one's
    // upload was held: it saw them, and waited for them.
    let r = read.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    // Three writing events in two segments: what ran behind the first
    // upload went up together.
    assert_eq!(segments(&p).await, before + 2);
    let r = b_answers(&p, "/actor/t/x/durable").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "2", Some("b"))
    );
}

/// A failed upload fails every answer above it with the host's `503` that
/// says "unknown" (G7), a read's among them, and nobody was told of the
/// write that the next owner does not have.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_upload_fails_every_answer_above_it_as_unknown() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let write = spawn_send(p.a.addr, "POST", "/actor/t/x/durable");
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    let read = spawn_send(p.a.addr, "GET", "/actor/t/x/durable");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!write.is_finished() && !read.is_finished());
    // Every attempt of that upload fails.
    p.flaky.fail_wal.store(u32::MAX, Ordering::SeqCst);
    p.flaky.hold_wal_puts.send_replace(false);
    for answer in [write, read] {
        let r = answer.await.unwrap();
        assert_eq!(r.status, 503, "{}", r.body);
        assert_eq!(
            r.header("x-wasmkeep-outcome").as_deref(),
            Some("unknown"),
            "{}",
            r.head
        );
    }
    p.flaky.fail_wal.store(0, Ordering::SeqCst);
    let r = b_answers(&p, "/actor/t/x/durable").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "0", Some("b")),
        "the write nobody was told of: {}",
        r.body
    );
}

/// An event that answers and works on does not delay its answer (section
/// 1): the answer waits for the commits before it, not for the event's end,
/// nor for the commit after it.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_set_before_the_event_ends_waits_for_its_own_write_only() {
    const WORK_MS: u64 = 4_000;
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let started = std::time::Instant::now();
    let r = send(
        p.a.addr,
        "POST",
        &format!("/actor/t/x/answer-then-work?ms={WORK_MS}"),
        "",
    )
    .await;
    let took = started.elapsed();
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    assert!(
        took < Duration::from_millis(WORK_MS / 2),
        "the answer waited for the event's end: {took:?}"
    );
    // The commit after the answer is the event's own, and goes up too.
    let r = send(p.a.addr, "GET", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
    assert!(started.elapsed() >= Duration::from_millis(WORK_MS));
    let r = b_answers(&p, "/actor/t/x/plain").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "3", Some("b"))
    );
}

/// Not a test: prints what eight writers and four readers of one actor get
/// in a few seconds with 100 ms added to each upload, under `mode`.
async fn measured(mode: &'static str) -> (f64, Duration, f64, Duration) {
    const UPLOAD_MS: u64 = 100;
    const RUN: Duration = Duration::from_secs(4);
    let p = gated_pair(Duration::from_secs(30), |c| {
        if mode != "gated" {
            c.gated.clear();
        }
    })
    .await;
    warmed(&p).await;
    p.flaky.delay_wal_ms.store(UPLOAD_MS, Ordering::SeqCst);
    let addr = p.a.addr;
    let until = std::time::Instant::now() + RUN;
    let caller = |method: &'static str| {
        tokio::spawn(async move {
            let mut took = Vec::new();
            while std::time::Instant::now() < until {
                let started = std::time::Instant::now();
                let r = send(addr, method, "/actor/t/x/durable", "").await;
                assert_eq!(r.status, 200, "{}", r.body);
                took.push(started.elapsed());
            }
            took
        })
    };
    let writers: Vec<_> = (0..8).map(|_| caller("POST")).collect();
    let readers: Vec<_> = (0..4).map(|_| caller("GET")).collect();
    let all = |callers: Vec<tokio::task::JoinHandle<Vec<Duration>>>| async {
        let mut took = Vec::new();
        for c in callers {
            took.extend(c.await.unwrap());
        }
        took.sort_unstable();
        let rate = took.len() as f64 / RUN.as_secs_f64();
        (rate, took[took.len() / 2])
    };
    let (writes, write) = all(writers).await;
    let (reads, read) = all(readers).await;
    p.flaky.delay_wal_ms.store(0, Ordering::SeqCst);
    (writes, write, reads, read)
}

/// The measurement of ADR 0067: run it alone, with `--ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, not a check"]
async fn measure_strict_against_gated() {
    for mode in ["strict", "gated"] {
        let (writes, write, reads, read) = measured(mode).await;
        eprintln!(
            "{mode}: {writes:.1} durable writes/s (median {write:?}), {reads:.1} reads/s (median {read:?})"
        );
    }
}
