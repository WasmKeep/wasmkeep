//! An alarm that is durable before its event ends (ADR 0009, amendment of
//! 2026-12-31): the event sets it and then makes its writes durable
//! (`exec-durable`, `flush`, or under `gated` an answer set early), and the
//! node dies before the event ends. The bucket's state then holds the alarm,
//! so the bucket's index lists it too, and another node fires it though
//! nobody calls the actor.

use super::*;

/// How the class `t` writes on node a; b restores from the bucket.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Strict,
    Batched,
    Gated,
}

async fn pair_in(mode: Mode) -> Pair {
    let wall = Duration::from_secs(30);
    let p = match mode {
        Mode::Strict => pair(wall, Duration::from_secs(30)).await,
        Mode::Batched => batched::batched_pair(wall, |_| {}).await,
        Mode::Gated => gated::gated_pair(wall, |_| {}).await,
    };
    // The first event, its snapshot up; a's own timer delivers nothing, so
    // only the successor can.
    let r = send(p.a.addr, "POST", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    tokio::time::sleep(Duration::from_millis(500)).await;
    p.a.service.hold_alarms_for_tests(true);
    p
}

/// a is cut off from the bucket. Nobody calls the actor: b takes it for the
/// alarm alone, from the bucket's index, and the alarm has fired there
/// before the one request that asks.
async fn fires_on_b_uncalled(p: &Pair, what: &str) {
    let shared = Arc::clone(&p.flaky.inner);
    p.flaky.down.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    loop {
        let owner = owner_record(&shared, "x").await.and_then(|(node, _)| node);
        if owner.as_deref() == Some("b") {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{what}: no node took the actor for its alarm in 10 s: the bucket's index \
             lists {:?}, its owner is {owner:?}",
            index_entries_for(&shared, "x").await,
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    wait_delivered(&shared, &["x"]).await;
    let r = send(p.b.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("b")),
        "{what}: the alarm fired once on b"
    );
}

/// The alarm, the durable boundary `path` makes, and then the event goes on
/// for 9 s, past the alarm's time: a dies one second in.
async fn dies_before_the_event_ends(mode: Mode, path: &'static str) {
    let p = pair_in(mode).await;
    let event = gated::spawn_send(p.a.addr, "POST", path);
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    fires_on_b_uncalled(&p, &format!("{mode:?} {path}")).await;
    p.a.service.hold_alarms_for_tests(false);
    event.abort();
}

const DURABLE: &str = "/actor/t/x/durable?alarm=2500&park=9000";
const FLUSH: &str = "/actor/t/x/flush?n=1&alarm=2500&park=9000";

#[tokio::test(flavor = "multi_thread")]
async fn a_strict_alarm_made_durable_fires_elsewhere_though_its_event_never_ended() {
    dies_before_the_event_ends(Mode::Strict, DURABLE).await;
    dies_before_the_event_ends(Mode::Strict, FLUSH).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batched_alarm_made_durable_fires_elsewhere_though_its_event_never_ended() {
    dies_before_the_event_ends(Mode::Batched, DURABLE).await;
    dies_before_the_event_ends(Mode::Batched, FLUSH).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gated_alarm_made_durable_fires_elsewhere_though_its_event_never_ended() {
    dies_before_the_event_ends(Mode::Gated, DURABLE).await;
    dies_before_the_event_ends(Mode::Gated, FLUSH).await;
}

/// Under `gated` an answer set before the event ends leaves once the bucket
/// has the commits before it: the caller was told of the alarm's event, and
/// the node dies while that event still runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_gated_alarm_answered_early_fires_elsewhere_though_its_event_never_ended() {
    let p = pair_in(Mode::Gated).await;
    let started = std::time::Instant::now();
    let r = send(
        p.a.addr,
        "POST",
        "/actor/t/x/answer-then-work?alarm=2500&ms=9000",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    assert!(started.elapsed() < Duration::from_secs(2), "answered early");
    fires_on_b_uncalled(&p, "gated, answered early").await;
    p.a.service.hold_alarms_for_tests(false);
}

/// The event fails after the boundary: its alarm was committed and is in
/// the bucket, so it stays listed, and fires elsewhere once a is gone.
async fn trapped_after_the_boundary(mode: Mode) {
    let p = pair_in(mode).await;
    let r = send(
        p.a.addr,
        "POST",
        "/actor/t/x/durable?alarm=2500&then=trap",
        "",
    )
    .await;
    assert_ne!(r.status, 200, "{mode:?}: the event trapped: {}", r.body);
    tokio::time::sleep(Duration::from_millis(500)).await;
    fires_on_b_uncalled(&p, &format!("{mode:?}, trapped after the boundary")).await;
    p.a.service.hold_alarms_for_tests(false);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_of_an_event_that_fails_after_its_durable_write_stays_listed() {
    trapped_after_the_boundary(Mode::Strict).await;
    trapped_after_the_boundary(Mode::Batched).await;
    trapped_after_the_boundary(Mode::Gated).await;
}

/// Set, made durable, then cleared in the same event: the entry written for
/// the boundary goes once the event's end is in the bucket, and the next
/// owner has neither the alarm nor an entry.
async fn cleared_after_the_boundary(mode: Mode) {
    let p = pair_in(mode).await;
    let shared = Arc::clone(&p.flaky.inner);
    let r = send(
        p.a.addr,
        "POST",
        "/actor/t/x/durable?alarm=600000&then=clear",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{mode:?} {}", r.body);
    wait_unindexed(&shared, "x", Duration::from_secs(5)).await;
    let r = gated::b_answers(&p, "/actor/t/x/alarm").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "none", Some("b")),
        "{mode:?}"
    );
    assert!(index_entries_for(&shared, "x").await.is_empty(), "{mode:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_cleared_after_its_durable_write_leaves_no_entry() {
    cleared_after_the_boundary(Mode::Strict).await;
    cleared_after_the_boundary(Mode::Batched).await;
    cleared_after_the_boundary(Mode::Gated).await;
}

/// Recording the entry fails before a gated hold's own boundary: replication
/// stops there, so the bucket never gets the alarm without its entry. The
/// next owner finds both or neither.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_entry_record_at_a_gated_boundary_ships_no_unlisted_alarm() {
    let p = pair_in(Mode::Gated).await;
    let shared = Arc::clone(&p.flaky.inner);
    wasmkeep_storage::faults::fail_next("set_meta:alarm_indexed");
    let r = send(p.a.addr, "POST", "/actor/t/x/durable?alarm=600000", "").await;
    assert_ne!(r.status, 200, "replication stopped: {}", r.body);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let listed = index_entries_for(&shared, "x").await;
    let r = gated::b_answers(&p, "/actor/t/x/alarm").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "{}",
        r.body
    );
    assert!(
        r.body.trim() == "none" || !listed.is_empty(),
        "the next owner has the alarm {} and no entry lists it",
        r.body.trim()
    );
}
