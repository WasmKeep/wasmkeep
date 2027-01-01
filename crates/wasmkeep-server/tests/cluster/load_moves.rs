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
use tokio::task::JoinSet;

#[path = "load_moves/slow_takes.rs"]
mod slow_takes;

fn mailbox_starts() -> u64 {
    metric(r#"wasmkeep_mailbox_wait_seconds_count{tenant="default",app="default",class="t"}"#)
}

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
    configured(id, data, store, by_load, |_| {}).await
}

async fn configured(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    by_load: bool,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    pooled(id, data, store, by_load, adjust, 16).await
}

/// [`configured`], with an instance pool of `instances`: the residents a
/// node allows are never more.
async fn pooled(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    by_load: bool,
    adjust: impl FnOnce(&mut ActorConfig),
    instances: u32,
) -> Node {
    start_node_pooled(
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
            adjust(config);
        },
        false,
        instances,
    )
    .await
    .0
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
    outcome("moved")
}

fn outcome(end: &str) -> u64 {
    metric(&format!(
        r#"wasmkeep_load_moves_total{{tenant="default",app="default",outcome="{end}"}}"#
    ))
}

fn kept(reason: &str) -> u64 {
    metric(&format!(
        r#"wasmkeep_load_moves_kept_total{{tenant="default",app="default",reason="{reason}"}}"#
    ))
}

fn metric(series: &str) -> u64 {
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

/// Whether a fully fresh view leaves no load move possible, with every
/// actor eligible. Small capacities can stop above the mean when every
/// target's share rounds down to zero (ADR 0057, As built).
fn load_balanced(residents: &[usize; 3]) -> bool {
    use wasmkeep_cluster::rebalance::by_load;

    if residents.iter().any(|&n| n > ROOM) {
        return false;
    }
    let loads = residents.map(|n| (n as u64, (ROOM - n) as u64));
    let m = by_load::cluster_fill(loads[0], &loads[1..]);
    loads.iter().enumerate().all(|(i, &(actors, _))| {
        let s = actors * 1000 / ROOM as u64;
        let mut peers = loads.iter().enumerate().filter(|(j, _)| *j != i);
        !by_load::above(
            s,
            m,
            peers.clone().map(|(_, (n, _))| n * 1000 / ROOM as u64),
        ) || peers.all(|(_, &(n, room))| {
            by_load::room_for_one(n, room, 0, m.min(s * 4 / 5), loads.len() as u64) != (true, true)
        })
    })
}

/// Observe a stopped distribution beyond both the take rest and the time
/// above. A quiet start counter alone could hide a move still in flight,
/// or a receiver waiting for its rest before giving an overshoot back.
async fn settled_load_balance(nodes: &[&Node; 3], total: usize) -> [usize; 3] {
    let began = std::time::Instant::now();
    let quiet = settings().rest + settings().above_for + settings().start_every;
    let mut stable = None;
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = starts(nodes);
        let residents = nodes.map(|n| n.service.resident());
        let ended: u64 = ["moved", "taken_elsewhere", "busy", "failed"]
            .into_iter()
            .map(outcome)
            .sum();
        if started == starts(nodes)
            && started == ended
            && residents.iter().sum::<usize>() == total
            && load_balanced(&residents)
        {
            match stable {
                Some((previous, previous_starts, since))
                    if previous == residents && previous_starts == started =>
                {
                    if std::time::Instant::now().duration_since(since) >= quiet {
                        return residents;
                    }
                }
                _ => stable = Some((residents, started, std::time::Instant::now())),
            }
        } else {
            stable = None;
        }
        assert!(
            began.elapsed() < Duration::from_secs(30),
            "load moves did not settle: {started} started, {ended} ended, residents {residents:?}"
        );
    }
}

#[test]
fn small_capacity_balance_allows_zero_shares() {
    // Nine actors in three nodes of twelve slots. A receiver can overshoot
    // to five while heartbeat loads lag. Each lighter peer then has a gap
    // of one to t=3: its share split between two senders rounds to zero.
    assert_eq!(
        wasmkeep_cluster::rebalance::by_load::room_for_one(2, 10, 0, 250, 3),
        (true, false)
    );
    for residents in [[2, 5, 2], [5, 2, 2], [2, 2, 5], [4, 3, 2], [3, 3, 3]] {
        assert!(load_balanced(&residents), "{residents:?}");
    }
    // A gap of two leaves a positive share, so these must still move.
    for residents in [[9, 0, 0], [6, 2, 1], [1, 6, 2]] {
        assert!(!load_balanced(&residents), "{residents:?}");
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
    // 9 of 36: the app's fill is 250. Check progress first; heartbeat lag
    // and rounded shares need not leave exactly three actors on each node.
    eventually("a gives actors away", async || {
        a.service.resident() < all.len() && b.service.resident() > 0 && c.service.resident() > 0
    })
    .await;
    // A receiver may itself become above after an overshoot. It may give
    // actors back after their rest, but must then stop: unchanged counts
    // and no new starts throughout the observation rule out ping-pong.
    let residents = settled_load_balance(&[&a, &b, &c], all.len()).await;
    assert_eq!(residents.iter().sum::<usize>(), 9, "{residents:?}");
    assert!(load_balanced(&residents), "{residents:?}");
    // At or below the mean, a no longer counts itself above. At four or
    // five of twelve it can still be above, but every target's share is
    // zero (t floored: ADR 0057, As built), so it starts nothing.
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
    // Three actors were above the fill (two on a, one on b). A sender that
    // reads c's load late sees less than there is, and can give past the
    // fill (ADR 0057, section 4's overshoot), but never from under the
    // floor, its moves in flight counted as given: at two of twelve it
    // stops. So a gives at most three and b two, five in all, and c holds
    // at most five. Every move goes toward c, none back. A start can end
    // `busy` and be tried again, so starts are bounded more loosely.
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

#[tokio::test(flavor = "multi_thread")]
async fn load_rule_skips_a_running_event() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = load_node("a", da.path(), &store, true).await;
    fill(&a, "a", &names("x", 4)).await;
    // First in address order if eligible.
    let before = mailbox_starts();
    let mut events = JoinSet::new();
    let event = events.spawn(send(a.addr, "POST", "/actor/t/x0/sleep?ms=12000", ""));
    eventually("x0 event started", async || mailbox_starts() > before).await;
    let b = load_node("b", db.path(), &store, true).await;
    eventually("another actor moved during the event", async || {
        kept("event") > 0 && b.service.resident() > 0
    })
    .await;
    assert!(!event.is_finished());
    assert_eq!(lease_holder(&store, "x0").await.as_deref(), Some("a"));
    let reply = events.join_next().await.unwrap().unwrap();
    assert_eq!(
        (reply.node.as_deref(), reply.body.trim()),
        (Some("a"), "slept")
    );
    assert_eq!(outcome("busy"), 0);
}

// On one thread, the move task cannot yield between recording its
// outcome and judging the target. No other take can clear a penalty.
#[tokio::test]
async fn load_rule_deleted_before_take_does_not_penalize_the_target() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = configured("a", da.path(), &store, true, long_rest).await;
    fill(&a, "a", &names("z", 3)).await;
    resting(&a, 3).await;
    fill(&a, "a", &names("x", 1)).await;
    // Starting b compiles Wasm synchronously. Keep a's only runtime
    // thread free to renew its one-second leases during a slow compile.
    let path = db.path().to_owned();
    let bucket = Arc::clone(&store);
    let b = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(load_node("b", &path, &bucket, true))
    })
    .await
    .unwrap();
    b.service.hold_takes_for_tests(true);
    eventually("take waiting after release", async || {
        b.service.takes_held_for_tests() > 0
    })
    .await;
    assert_eq!(starts(&[&a]), 1);
    assert_eq!(lease_holder(&store, "x0").await, None);
    // Model a completed erase in the release/take gap. An operator
    // request can itself wait behind the move. The fresh target checks
    // existence by listing this actor's history.
    use object_store::ObjectStoreExt as _;
    let history = actor_keys(&store, "x0").await;
    assert!(!history.is_empty());
    for key in history {
        store.delete(&key.into()).await.unwrap();
    }
    assert!(actor_keys(&store, "x0").await.is_empty());
    b.service.hold_takes_for_tests(false);
    eventually("gone counts as failed", async || outcome("failed") == 1).await;
    assert_eq!(b.service.takes_refused_for_tests(), 0);
    assert_eq!(a.service.doubts_for_tests("b"), (false, false));
    assert!(b.service.rebalance_taken_ago("t", "x0").is_none());
    assert_eq!(
        a.service
            .send_take_for_tests("b", "t", "x0", Duration::ZERO)
            .await,
        "NoSuchActor"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn load_rule_requires_a_positive_pool_claim() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let pooled = |config: &mut ActorConfig| {
        pool_total::with_total(2)(config);
        let cluster = config.cluster.as_mut().unwrap();
        cluster.placement = true;
        // The two peers leaving below must not pause the positive case.
        cluster.rebalance_settings = Some(wasmkeep_cluster::rebalance::Settings {
            away: Duration::ZERO,
            ..wasmkeep_cluster::rebalance::Settings::for_period(cluster.heartbeat)
        });
        config.connections.get_mut("main").unwrap().classes = ["t".to_owned()].into();
    };
    let a = configured("a", da.path(), &store, true, pooled).await;
    fill(&a, "a", &names("x", ROOM)).await;
    // aa holds the second claim without accepting load moves. At 12/48
    // each empty peer has a gap of three, one per potential sender.
    let dir = tempfile::tempdir().unwrap();
    let holder = configured("aa", dir.path(), &store, false, pooled).await;
    eventually("aa has the second claim", async || {
        holder.service.pool_bound("main") == Some(1)
    })
    .await;
    let b = configured("b", db.path(), &store, true, pooled).await;
    eventually("b has no claim and sees its peers", async || {
        all_seen() && b.service.pool_bound("main") == Some(0)
    })
    .await;
    let before = kept("pool");
    eventually("zero claim alone blocks moves", async || {
        kept("pool") >= before + 3
    })
    .await;
    assert_eq!(starts(&[&a]), 0);
    let c = load_node("c", dc.path(), &store, true).await;
    eventually("mutual discovery", async || all_seen()).await;
    assert_eq!(a.service.pool_bound("main"), Some(1));
    assert_eq!(b.service.pool_bound("main"), Some(0));
    assert_eq!(c.service.pool_bound("main"), None);
    let before = kept("pool");
    eventually("passes held by pool", async || kept("pool") >= before + 3).await;
    assert_eq!(starts(&[&a, &b, &c]), 0);
    assert_eq!(a.service.resident(), ROOM);
    // A live lease missing the binding also prevents confirming a raise.
    drop(c);
    after_stopped(dc.path()).await;
    drop(holder);
    eventually("b gets a positive claim", async || {
        b.service.pool_bound("main") == Some(1)
    })
    .await;
    eventually("b took x0", async || {
        moved_total() > 0 && lease_holder(&store, "x0").await.as_deref() == Some("b")
    })
    .await;
    assert!(b.service.resident() > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn load_rule_respects_an_operators_move() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = load_node("a", da.path(), &store, true).await;
    fill(&a, "a", &names("z", 3)).await;
    let b = load_node("b", db.path(), &store, true).await;
    eventually("mutual discovery", async || all_seen()).await;
    fill(&b, "b", &["first".into()]).await;
    request_move(&store, "first", "a").await;
    eventually("a took first", async || {
        a.service.rebalance_taken_ago("t", "first").is_some()
    })
    .await;
    // The operator's actor sorts before all the alternatives.
    eventually("a gives away another actor", async || {
        kept("rest") > 0 && moved_total() > 0
    })
    .await;
    assert!(a.service.rebalance_taken_ago("t", "first").unwrap() < settings().rest);
    assert_eq!(lease_holder(&store, "first").await.as_deref(), Some("a"));
}

#[tokio::test(flavor = "multi_thread")]
async fn load_rule_take_record_outlives_the_stay_and_expires_at_rest() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = load_node("a", da.path(), &store, true).await;
    fill(&a, "a", &names("x", 4)).await;
    let stay = Duration::from_millis(600);
    let b = configured("b", db.path(), &store, true, |config| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.rebalance_settings = Some(wasmkeep_cluster::rebalance::Settings {
            stay,
            ..wasmkeep_cluster::rebalance::Settings::for_period(cluster.heartbeat)
        });
    })
    .await;
    let age = || b.service.rebalance_taken_ago("t", "x0");
    eventually(
        "record survives several ticks past the shortened stay",
        async || age().is_some_and(|t| t > stay * 2),
    )
    .await;
    let observed = std::time::Instant::now();
    let elapsed = age().unwrap();
    eventually("take record pruned", async || age().is_none()).await;
    assert!(elapsed + observed.elapsed() >= settings().rest);
    assert_eq!(lease_holder(&store, "x0").await.as_deref(), Some("b"));
}

type Socket = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;

async fn connect(via: SocketAddr, name: &str) -> Socket {
    tokio_tungstenite::connect_async(format!("ws://{via}/actor/t/{name}"))
        .await
        .unwrap()
        .0
}

async fn restart(socket: &mut Socket) {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    let frame = tokio::time::timeout(Duration::from_secs(90), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(close)) = frame else {
        panic!("expected close, got {frame:?}")
    };
    assert_eq!(u16::from(close.code), 1012);
}

// Keep the other residents out of consideration while the node stays hot.
async fn resting(a: &Node, n: usize) {
    for name in names("z", n) {
        assert!(a.service.take_for_tests("t", &name).await);
    }
}

/// No second move within a test, however slow the machine: one that took 65 s saw
/// another actor move, rightly, once a rest of 60 s was over.
fn long_rest(config: &mut ActorConfig) {
    config
        .cluster
        .as_mut()
        .unwrap()
        .load_move_settings
        .as_mut()
        .unwrap()
        .rest = Duration::from_secs(600);
}

/// The close wait of [`load_rule_event_after_the_look_ends_the_move_busy`]:
/// how long node `a` keeps a socket it closed while its client withholds the
/// close reply. Until it lapses the socket keeps its slot, so the move cannot
/// go on before the test's event has started, however slow the machine.
const EVENT_TEST_CLOSE_WAIT: Duration = Duration::from_secs(20);

#[tokio::test(flavor = "multi_thread")]
async fn load_rule_event_after_the_look_ends_the_move_busy() {
    use futures_util::SinkExt;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = configured("a", da.path(), &store, true, |config| {
        long_rest(config);
        config.wall_per_event = Duration::from_secs(120);
        config.websocket_close_wait = EVENT_TEST_CLOSE_WAIT;
    })
    .await;
    fill(&a, "a", &names("z", 3)).await;
    resting(&a, 3).await;
    let mut socket = connect(a.addr, "x").await;
    let b = load_node("b", db.path(), &store, true).await;
    eventually("x selected for a move", async || starts(&[&a]) == 1).await;
    restart(&mut socket).await;
    let closed_at = std::time::Instant::now();
    // Withhold the close reply until the only new mailbox job has started.
    let before = mailbox_starts();
    let mut events = JoinSet::new();
    let addr = a.addr;
    let sent_at = std::time::Instant::now();
    let event = events.spawn(async move {
        let req = "POST /actor/t/x/sleep?ms=90000 HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        tokio::time::timeout(Duration::from_secs(125), try_exchange_unbounded(addr, req))
            .await.unwrap()
    });
    eventually("x event started", async || mailbox_starts() > before).await;
    // The job that started is the event, on `a`, ahead of the move's job:
    // the socket's slot is still held (its close wait has not lapsed), the
    // move has not released `x`, and nothing moved.
    assert!(
        closed_at.elapsed() < EVENT_TEST_CLOSE_WAIT,
        "the event started {:?} after the close: past the close wait",
        closed_at.elapsed()
    );
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    assert_eq!((moved_total(), outcome("busy")), (0, 0));
    socket.flush().await.unwrap();
    // The socket's stall (the close wait plus 5 s) and the move's wait
    // (30 s), well within the event's 90 s.
    let finished_early = async |events: &mut JoinSet<Result<Reply, String>>| {
        let ended = events.join_next().await.unwrap();
        panic!(
            "the event ended before the move, {:?} after it was sent (busy {}, moved {}): {:?}",
            sent_at.elapsed(),
            outcome("busy"),
            moved_total(),
            ended.map(|r| r.map(|r| (r.status, r.node, r.body)))
        );
    };
    let ended_busy = tokio::time::timeout(Duration::from_secs(75), async {
        while outcome("busy") == 0 && !event.is_finished() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    if event.is_finished() {
        finished_early(&mut events).await;
    }
    ended_busy.expect("move never ended busy");
    assert_eq!(b.service.resident(), 0);
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    let reply = events.join_next().await.unwrap().unwrap().unwrap();
    assert_eq!(
        (reply.node.as_deref(), reply.body.trim()),
        (Some("a"), "slept")
    );
}

/// A move whose job started within the move's 30 s wait, and whose flush
/// or release then runs past it, is followed through: the take is sent,
/// the target alone holds the actor, the move counts `moved`, not `busy`,
/// and no write is lost. Before, the move was reported `busy` at 30 s while
/// its job went on to release the lease, and nobody sent the take.
#[tokio::test(flavor = "multi_thread")]
async fn load_rule_job_running_past_the_wait_is_followed_by_the_take() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = configured("a", da.path(), &store, true, long_rest).await;
    fill(&a, "a", &names("z", 3)).await;
    resting(&a, 3).await;
    fill(&a, "a", &["x".to_owned()]).await;
    a.service.hold_move_jobs_for_tests(true);
    let b = load_node("b", db.path(), &store, true).await;
    eventually("x selected for a move", async || starts(&[&a]) == 1).await;
    // Held after its claim, past the move's wait.
    tokio::time::sleep(Duration::from_secs(33)).await;
    assert_eq!(outcome("busy"), 0, "reported busy while its job runs");
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    a.service.hold_move_jobs_for_tests(false);
    eventually("x moved", async || moved_total() == 1).await;
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("b"));
    assert_eq!((outcome("busy"), starts(&[&a])), (0, 1));
    assert_eq!(b.service.resident(), 1);
    let (count, ran) = write(&a, "x").await;
    assert_eq!((count, ran.as_str()), (2, "b"));
}

/// A move whose target starts draining while the move's job runs (issue
/// #848): the job looks again after its flush, keeps the actor here, held,
/// and the move ends `busy`. Before, the last look ran before the job was
/// queued: the job released the lease anyway, the target refused the take,
/// and the actor was held by no node until its next event.
#[tokio::test(flavor = "multi_thread")]
async fn load_rule_target_draining_during_the_job_keeps_the_actor() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = configured("a", da.path(), &store, true, long_rest).await;
    fill(&a, "a", &names("z", 3)).await;
    resting(&a, 3).await;
    fill(&a, "a", &["x".to_owned()]).await;
    a.service.hold_move_jobs_for_tests(true);
    let b = load_node("b", db.path(), &store, true).await;
    eventually("x selected for a move", async || starts(&[&a]) == 1).await;
    // x has no socket: its job is queued at once, and claimed and held as
    // it starts. The target was serving then.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(outcome("busy"), 0);
    drain(&store, "b").await;
    wait_drain_line_within(&store, "b", "drained", 400).await;
    settle().await;
    a.service.hold_move_jobs_for_tests(false);
    eventually("the move ends busy", async || outcome("busy") == 1).await;
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));
    assert_eq!(b.service.takes_refused_for_tests(), 0, "a take was sent");
    assert_eq!((moved_total(), starts(&[&a])), (0, 1));
    let (count, ran) = write(&a, "x").await;
    assert_eq!((count, ran.as_str()), (2, "a"));
}

// Drive the production decision with the same eligible actor and peer
// on both sides of a refill, independently of heartbeat scheduling.
fn check_socket_budget() {
    use wasmkeep_cluster::{
        membership::{DrainState, Load},
        placement::RoomLoad,
        rebalance::{self, by_load},
    };

    let local = by_load::Local {
        node: rebalance::Local {
            node: "a",
            version: wasmkeep_cluster::VERSION,
            on: true,
            draining: false,
            lease_valid: true,
            away: &[],
        },
        actors: 4,
        actor_room: Some(8),
        leaving: 0,
        homing: false,
    };
    let load = RoomLoad {
        load: Load::default(),
        actor_room: Some(12),
        socket_room: Some(1000),
    };
    let rebalance = rebalance::Settings::for_period(Duration::from_millis(100));
    let peer = by_load::Peer {
        node: rebalance::Peer {
            node: "b",
            version: local.node.version,
            drain: Some(DrainState::Serving),
            drain_requested: false,
            reachable: true,
            serving_for: Some(rebalance.settle),
            load: Some(load),
            failed: false,
        },
        usable: Some(load),
        word: true,
        sent: 0,
        claims: &[],
    };
    let actor = by_load::Held {
        key: "x0",
        resident_for: settings().resident_for,
        taken: None,
        fixed: false,
        busy: false,
        in_event: false,
        sockets: 1,
        pools: &[],
    };
    let mut trigger = by_load::Trigger::default();
    let mut pass = |now, sockets_left| {
        by_load::decide(
            local,
            &[peer],
            &[actor],
            by_load::Budget {
                in_flight: 0,
                in_flight_max: rebalance.in_flight,
                sockets_left,
                since_start: None,
            },
            &mut trigger,
            now,
            rebalance,
            settings(),
        )
    };
    let now = settings().above_for;
    let _ = pass(Duration::ZERO, 1);
    assert_eq!(pass(now, 1).start.unwrap().key, "x0");
    let empty = rebalance::Budget {
        in_flight: 0,
        sockets_left: 0,
    };
    let stopped = pass(now, empty.sockets_left);
    assert!(stopped.start.is_none());
    assert_eq!(stopped.kept, [by_load::Kept::Sockets]);
    let next = empty.refilled(rebalance::SOCKETS_PER_PERIOD);
    assert_eq!(pass(now, next.sockets_left).start.unwrap().target, "b");
}

#[tokio::test(flavor = "multi_thread")]
async fn load_rule_socket_budget_and_reconnect() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    check_socket_budget();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = configured("a", da.path(), &store, true, long_rest).await;
    fill(&a, "a", &names("z", 3)).await;
    resting(&a, 3).await;
    let mut original = connect(a.addr, "x0").await;
    let b = load_node("b", db.path(), &store, true).await;
    restart(&mut original).await;
    original.flush().await.unwrap();
    eventually("socket actor moved", async || moved_total() == 1).await;
    assert_eq!(starts(&[&a]), 1);
    assert_eq!(
        metric(r#"wasmkeep_load_moves_sockets_closed_total{tenant="default",app="default"}"#),
        1
    );
    assert_eq!(lease_holder(&store, "x0").await.as_deref(), Some("b"));
    let mut socket = connect(a.addr, "x0").await;
    let ping = Message::text("reconnected");
    socket.send(ping.clone()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), socket.next())
            .await
            .expect("reconnect echo timed out")
            .unwrap()
            .unwrap(),
        ping
    );
    assert_eq!(b.service.websockets(), 1);
}

/// Clients of the rooms of [`load_rule_moves_share_one_socket_budget`]: each
/// keeps a socket to its room, opened again once a `1012` closed it.
#[derive(Default)]
struct Clients {
    /// Closes with `1012` each client saw.
    closed: Vec<AtomicUsize>,
    /// Clients with an open socket.
    open: AtomicUsize,
}

/// Opens a socket to `t/<name>` through `via`, again while it is refused.
async fn connect_until_open(via: SocketAddr, name: &str) -> Socket {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let url = format!("ws://{via}/actor/t/{name}");
        match tokio_tungstenite::connect_async(url).await {
            Ok((socket, _)) => return socket,
            Err(e) => assert!(
                tokio::time::Instant::now() < deadline,
                "{name}: never open: {e}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Client `i`, of room `name`, until its test ends.
async fn client(clients: Arc<Clients>, i: usize, via: SocketAddr, name: String) {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    loop {
        let mut socket = connect_until_open(via, &name).await;
        clients.open.fetch_add(1, Ordering::SeqCst);
        loop {
            match socket.next().await {
                Some(Ok(Message::Close(Some(close)))) => {
                    assert_eq!(u16::from(close.code), 1012, "{name}: {close:?}");
                    clients.closed[i].fetch_add(1, Ordering::SeqCst);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
        clients.open.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The moves of one period share one socket budget (ADR 0057, section 4;
/// issue #799). Seven rooms, five of 90 sockets and two of 100, may leave a,
/// whose budget of 500 is not refilled: six go, one after another, and
/// close 550 sockets, the sixth taking the budget below zero, and the
/// seventh stays, for want of sockets alone. The refill carries the
/// deficit, and the last room goes. Each client is closed once, with
/// `1012`, and is connected again, to the room's new node.
///
/// On a loaded machine b can leave a take unanswered for its 10 s. That room
/// stays at a, its sockets closed and paid for, and goes once there is budget
/// again: one start more, and its clients are closed twice.
#[tokio::test(flavor = "multi_thread")]
async fn load_rule_moves_share_one_socket_budget() {
    const SOCKETS: [usize; 7] = [90, 90, 90, 90, 90, 100, 100];
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // Room for 24 each: a, with 22, stays above b's fill until the last
    // room has left, and each move fits b.
    let room = |config: &mut ActorConfig| config.mailbox.max_resident = 2 * ROOM;
    let hot = |config: &mut ActorConfig| {
        long_rest(config);
        room(config);
    };
    let a = pooled("a", da.path(), &store, true, hot, 32).await;
    let resting_ones = 15;
    fill(&a, "a", &names("z", resting_ones)).await;
    resting(&a, resting_ones).await;
    let total: usize = SOCKETS.iter().sum();
    let clients = Arc::new(Clients {
        closed: (0..total).map(|_| AtomicUsize::new(0)).collect(),
        open: AtomicUsize::new(0),
    });
    let mut tasks = JoinSet::new();
    for (k, n) in SOCKETS.into_iter().enumerate() {
        for _ in 0..n {
            let (clients, i) = (Arc::clone(&clients), tasks.len());
            tasks.spawn(client(clients, i, a.addr, format!("x{k}")));
        }
    }
    within("every client connected", async || {
        clients.open.load(Ordering::SeqCst) == total
    })
    .await;
    assert_eq!(a.service.websockets(), total);
    assert_eq!(a.service.resident(), resting_ones + SOCKETS.len());
    assert_eq!(a.service.move_sockets_left_for_tests(), 500);
    a.service.hold_socket_refills_for_tests(true);

    let b = pooled("b", db.path(), &store, true, room, 32).await;
    let closed =
        || metric(r#"wasmkeep_load_moves_sockets_closed_total{tenant="default",app="default"}"#);
    within("six moves ended", async || {
        moved_total() + outcome("failed") == 6
    })
    .await;
    let untaken = outcome("failed");
    let spent = closed();
    assert_eq!(starts(&[&a]), 6);
    // A room that stayed can be the sixth again, in the place of another size.
    assert!(
        spent == 550 || (untaken > 0 && (500..600).contains(&spent)),
        "{spent} sockets closed, {untaken} takes failed"
    );
    assert_eq!(
        a.service.move_sockets_left_for_tests(),
        500 - i64::try_from(spent).unwrap()
    );
    // The seventh is held back by the budget, pass after pass, and by
    // nothing else.
    let kept_before = kept("sockets");
    within("passes held back by the budget", async || {
        kept("sockets") >= kept_before + 10
    })
    .await;
    assert_eq!((starts(&[&a]), closed()), (6, spent));
    if untaken == 0 {
        assert_eq!(lease_holder(&store, "x6").await.as_deref(), Some("a"));
    }

    a.service.hold_socket_refills_for_tests(false);
    within("every room at b", async || {
        for k in 0..SOCKETS.len() {
            if lease_holder(&store, &format!("x{k}")).await.as_deref() != Some("b") {
                return false;
            }
        }
        true
    })
    .await;
    within("every client connected again", async || {
        clients.open.load(Ordering::SeqCst) == total && b.service.websockets() == total
    })
    .await;
    let closes: Vec<usize> = clients
        .closed
        .iter()
        .map(|n| n.load(Ordering::SeqCst))
        .collect();
    assert!(!closes.contains(&0), "a client was never closed");
    if outcome("failed") == 0 {
        assert_eq!((starts(&[&a]), closed()), (7, 650));
        assert_eq!(closes.iter().sum::<usize>(), total, "a client closed twice");
    }
    assert!(tasks.try_join_next().is_none(), "a client ended");
}

/// [`eventually`], for 60 s: hundreds of sockets closed and opened again on
/// a loaded machine.
async fn within(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !cond().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never: {what}: {}",
            load_moves_page()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// What this process's metrics say of moves by load, for a failure.
fn load_moves_page() -> String {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let lines: Vec<&str> = page
        .lines()
        .filter(|l| l.starts_with("wasmkeep_load_moves") && !l.ends_with(" 0"))
        .collect();
    lines.join("; ")
}
