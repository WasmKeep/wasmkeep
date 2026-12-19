//! Moving running actors by load (ADR 0057): a node that stays above its
//! app's fill gives ordinary actors to lighter nodes, one move at a time,
//! until it is even, and then stops; a node that rejoins empty is filled
//! the same way; a drain asked during a move ends with every actor held
//! once and no write lost; off by default, and never toward a node that
//! does not announce `load-moves`.
//!
//! The record's constants are shortened to these timings (100 ms
//! heartbeats): above for 1 s instead of 300 s, resident 300 ms instead of
//! 300 s, a rest of 5 s instead of 600 s, one start per 100 ms.

use super::*;

/// Residents each node has room for: nine on one node is a fill of 750.
const ROOM: usize = 12;

fn settings() -> wasmkeep_cluster::rebalance::by_load::Settings {
    wasmkeep_cluster::rebalance::by_load::Settings {
        above_for: Duration::from_secs(1),
        resident_for: Duration::from_millis(300),
        rest: Duration::from_secs(5),
        start_every: Duration::from_millis(100),
        unknown_for: Duration::from_secs(1),
    }
}

/// A node of class `t` with room for [`ROOM`] residents, placement on, and
/// moves by load on when `by_load`.
async fn load_node(id: &str, data: &Path, store: &Arc<dyn ObjectStore>, by_load: bool) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(600),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config: &mut ActorConfig| {
            config.mailbox.max_resident = ROOM;
            let cluster = config.cluster.as_mut().unwrap();
            cluster.rebalance_by_load = by_load;
            cluster.load_move_settings = Some(settings());
        },
    )
    .await
}

/// One durable write to `t/<name>` through `via`: the count it answers,
/// and the node that ran it.
async fn write(via: &Node, name: &str) -> (u64, String) {
    let r = send_reachable(via.addr, "POST", &format!("/actor/t/{name}/durable"), "").await;
    assert_eq!(r.status, 200, "{name}: {}", r.body);
    (r.body.trim().parse().unwrap(), r.node.unwrap_or_default())
}

/// `names` woken on `node` (id `id`), one durable write each.
async fn fill(node: &Node, id: &str, names: &[String]) {
    for name in names {
        let (count, ran) = write(node, name).await;
        assert_eq!((count, ran.as_str()), (1, id), "{name}");
    }
}

/// Moves by load of this test's process that ended `moved` (nextest runs
/// each test in a process of its own).
fn moved_total() -> u64 {
    let series = r#"wasmkeep_load_moves_total{tenant="default",app="default",outcome="moved"}"#;
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    page.lines()
        .find_map(|l| l.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0)
}

fn names(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

fn starts(nodes: &[&Node]) -> u64 {
    nodes
        .iter()
        .map(|n| n.service.load_moves_started_for_tests())
        .sum()
}

/// Waits until no move by load has started for `quiet` (none in flight
/// either: each ends long before), within `within`.
async fn until_quiet(nodes: &[&Node], quiet: Duration, within: Duration) {
    let started = std::time::Instant::now();
    let mut last = starts(nodes);
    let mut since = std::time::Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = starts(nodes);
        if now != last {
            (last, since) = (now, std::time::Instant::now());
        } else if since.elapsed() >= quiet {
            return;
        }
        let residents: Vec<usize> = nodes.iter().map(|n| n.service.resident()).collect();
        assert!(
            started.elapsed() < within,
            "moves by load never stopped: {last} started, residents {residents:?}"
        );
    }
}

/// Every actor of `names` is held by one node, the one that answers it,
/// and its count is `count` + 1 after one more write: no acknowledged write
/// lost, none run twice.
async fn each_held_once(store: &Arc<dyn ObjectStore>, via: &Node, names: &[String], count: u64) {
    for name in names {
        let (n, ran) = write(via, name).await;
        assert_eq!(n, count + 1, "{name} lost or repeated a write");
        assert_eq!(
            lease_holder(store, name).await.as_deref(),
            Some(ran.as_str()),
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hot_node_gives_actors_away_until_even_and_then_stops() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    let a = load_node("a", dirs[0].path(), &store, true).await;
    let all = names("x", 9);
    fill(&a, "a", &all).await;
    assert_eq!(a.service.resident(), 9);
    let b = load_node("b", dirs[1].path(), &store, true).await;
    let c = load_node("c", dirs[2].path(), &store, true).await;
    settle().await;
    // 9 of 36: the app's fill is 250, three each. a gives six away.
    eventually("a gives actors away", async || {
        a.service.resident() <= 4 && b.service.resident() >= 2 && c.service.resident() >= 2
    })
    .await;
    until_quiet(
        &[&a, &b, &c],
        Duration::from_secs(3),
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        b.service.load_moves_started_for_tests() + c.service.load_moves_started_for_tests(),
        0,
        "a lighter node moved an actor"
    );
    let residents = [&a, &b, &c].map(|n| n.service.resident());
    assert_eq!(residents.iter().sum::<usize>(), 9, "{residents:?}");
    assert!(
        residents.iter().all(|r| (2..=4).contains(r)),
        "{residents:?}"
    );
    // At the fill, a no longer counts itself above. At four of twelve with
    // a lighter node at two it still does, with a share of 0 left for the
    // lighter nodes (t floored: ADR 0057, As built), and starts nothing.
    if residents[0] <= 3 {
        assert!(a.service.load_moves_above_for_tests().is_none());
    }
    each_held_once(&store, &b, &all, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejoining_node_is_filled_by_moves_and_nothing_flaps() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    // c has been a node of the app, and stops.
    let c = load_node("c", dirs[2].path(), &store, true).await;
    settle().await;
    drop(c);
    let a = load_node("a", dirs[0].path(), &store, true).await;
    let on_a = names("a", 5);
    fill(&a, "a", &on_a).await;
    // b keeps the wake-ups sent to it: the lighter node.
    let b = load_node("b", dirs[1].path(), &store, true).await;
    settle().await;
    let on_b = names("b", 4);
    fill(&b, "b", &on_b).await;
    // Five and four of twelve: neither is above the other by a quarter.
    until_quiet(&[&a, &b], Duration::from_secs(2), Duration::from_secs(20)).await;
    let before = starts(&[&a, &b]);
    let moved_before = moved_total();
    // c rejoins empty: 9 of 36, a fill of 250; a and b are above.
    let c = load_node("c", dirs[2].path(), &store, true).await;
    settle().await;
    eventually("c is given actors", async || c.service.resident() >= 2).await;
    until_quiet(
        &[&a, &b, &c],
        Duration::from_secs(3),
        Duration::from_secs(30),
    )
    .await;
    let moved = starts(&[&a, &b, &c]) - before;
    // Three actors were above the fill (two on a, one on b). A sender
    // still counts an actor whose move is in flight, so with two in flight
    // it can send one more than its excess: c may pass the fill by one per
    // sender (ADR 0057, section 4's overshoot, `2(N - 1)` of it), seen
    // here as four done and 3/2/4. Every move goes toward c, none back. A
    // start can end `busy` and be tried again, so starts are bounded more
    // loosely.
    let done = moved_total() - moved_before;
    let residents = [&a, &b, &c].map(|n| n.service.resident());
    assert!(done <= 5, "{done} moves done, residents {residents:?}");
    assert!(moved <= 6, "{moved} started, residents {residents:?}");
    assert!(
        residents.iter().all(|r| (2..=5).contains(r)),
        "{residents:?}"
    );
    assert_eq!(c.service.load_moves_started_for_tests(), 0);
    let all: Vec<String> = on_a.into_iter().chain(on_b).collect();
    each_held_once(&store, &a, &all, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drain_asked_during_a_move_by_load_holds_every_actor_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let a = load_node("a", dirs[0].path(), &store, true).await;
    let all = names("d", 9);
    fill(&a, "a", &all).await;
    let b = load_node("b", dirs[1].path(), &store, true).await;
    // b's takes wait: a's first move by load stays in flight.
    b.service.hold_takes_for_tests(true);
    settle().await;
    eventually("a starts a move by load", async || {
        a.service.load_moves_started_for_tests() >= 1 && b.service.takes_held_for_tests() >= 1
    })
    .await;
    drain(&store, "a").await;
    // Asked to drain, a starts no more moves by load: the drain moves its
    // actors itself.
    let at_drain = a.service.load_moves_started_for_tests();
    assert!(at_drain <= 2, "{at_drain} in flight");
    b.service.hold_takes_for_tests(false);
    wait_drain_line_within(&store, "a", "drained", 400).await;
    assert_eq!(a.service.load_moves_started_for_tests(), at_drain);
    assert_eq!(a.service.resident(), 0);
    each_held_once(&store, &b, &all, 1).await;
    for name in &all {
        assert_eq!(lease_holder(&store, name).await.as_deref(), Some("b"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_moves_by_load_when_off_or_toward_a_node_without_the_word() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    // a has it on; b, the only other node, does not announce the word.
    let a = load_node("a", dirs[0].path(), &store, true).await;
    let all = names("w", 9);
    fill(&a, "a", &all).await;
    let b = load_node("b", dirs[1].path(), &store, false).await;
    settle().await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(a.service.load_moves_started_for_tests(), 0);
    assert_eq!(a.service.resident(), 9);
    // Above, with nowhere to go: it counts, and says so.
    assert!(a.service.load_moves_above_for_tests().is_some());
    // c, off by default: nothing changes either, from or toward it.
    let c = load_node("c", dirs[2].path(), &store, false).await;
    settle().await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(starts(&[&a, &b, &c]), 0);
    assert_eq!(a.service.resident(), 9);
    // Off, a node publishes no `above=` key at all.
    assert!(b.service.load_moves_above_for_tests().is_none());
    each_held_once(&store, &a, &all, 1).await;
}
