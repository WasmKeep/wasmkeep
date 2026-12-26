//! Node identity, the start check, twins, restarts, fences and the node lease.

use super::*;

/// ADR 0020, section 4: a node shut down cleanly whose first `released`
/// write is refused tries again within the stop's limit, so its node lease
/// ends `released` (peers need not fence it) and its actor is free.
#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_releases_the_node_lease_after_a_refused_try() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = flaky.clone();
    let da = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        da.path(),
        &seen_by_a,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/held/durable", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    flaky.fail_released.store(1, Ordering::SeqCst);
    a.service.shutdown(Duration::from_secs(2)).await;
    assert_eq!(
        flaky.fail_released.load(Ordering::SeqCst),
        0,
        "a try was refused"
    );
    let body = shared
        .get(&object_store::path::Path::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nreleased "),
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        lease_holder(&shared, "held").await,
        None,
        "the actor is free"
    );
    drop(a);
}

/// A store that accepts conditional writes and ignores their conditions
/// would let two nodes own one actor. A node proves the conditions hold on
/// a probe object before anything else, and refuses to run otherwise: no
/// heartbeat, no lease, not ready, and `serve` exits with why.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_ignores_conditional_writes_is_refused() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    flaky.ignore_conditions.store(true, Ordering::SeqCst);
    let lax: Arc<dyn ObjectStore> = flaky;
    let dir = tempfile::tempdir().unwrap();
    let a = node("a", dir.path(), &lax, Duration::from_secs(30)).await;
    let why = a.service.node_id_checked().await.unwrap_err();
    assert!(why.contains("does not enforce conditional writes"), "{why}");
    assert!(why.contains("If-None-Match"), "{why}");
    assert_eq!(
        a.service.not_ready(),
        Some("the bucket does not enforce conditional writes")
    );
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    // Nothing written but the probe, which was removed.
    use futures_util::TryStreamExt as _;
    let left: Vec<_> = shared.list(None).try_collect().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

/// The same store with its conditions enforced passes, and the probe
/// object is gone afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_enforces_conditional_writes_is_accepted() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node("a", dir.path(), &shared, Duration::from_secs(30)).await;
    a.service.node_id_checked().await.unwrap();
    use futures_util::TryStreamExt as _;
    let probes: Vec<_> = shared
        .list(Some(&object_store::path::Path::from("probe")))
        .try_collect()
        .await
        .unwrap();
    assert!(probes.is_empty(), "{probes:?}");
}

/// Leases name their holder by node id: a second process started with the
/// id of a live node must not run its actors. It is refused at start, takes
/// no lease and writes no heartbeat; the first node keeps serving.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_node_with_a_live_nodes_id_runs_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store, Duration::from_secs(30)).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let first = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((first.status, first.body.trim()), (200, "1"));

    let twin = node("a", db.path(), &store, Duration::from_secs(30)).await;
    let why = twin.service.node_id_checked().await.unwrap_err();
    assert!(
        why.starts_with("another process wrote this node's lease while it started: ")
            && why.contains("node a"),
        "{why}"
    );
    assert_eq!(
        twin.service.not_ready(),
        Some("another process wrote this node's lease while it started")
    );
    // Neither alice (a's) nor a new actor runs on the twin.
    for name in ["alice", "bob"] {
        let r = send(twin.addr, "POST", &format!("/actor/counter/{name}"), "").await;
        assert_ne!(r.status, 200, "{name}: {}", r.body);
    }
    // a still owns alice, and its count went on from where it was.
    let again = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((again.status, again.body.trim()), (200, "2"));
    assert_eq!(again.node.as_deref(), Some("a"));
}

/// A node killed and started again with its id (a restart) is not taken
/// for a second process: its old heartbeat stops changing, and the new
/// process takes the actors back at once (the lease names the same id).
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_node_keeps_its_id_and_its_actors() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_old: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let da = tempfile::tempdir().unwrap();
    let a = node("a", da.path(), &seen_by_old, Duration::from_secs(30)).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    // A plain write's upload follows its answer: let it land.
    settle().await;
    // Killed: it writes nothing more to the bucket (in this test process
    // its tasks would otherwise go on heartbeating), then serves nothing.
    // The bucket is cut first: dropping the node starts a clean stop, whose
    // `released` write, landing first under load, ends the start check
    // early, as it should for a stop (it failed so in the full suite).
    down.store(true, Ordering::SeqCst);
    stop_listening(a).await;

    let started = std::time::Instant::now();
    let again = node("a", da.path(), &shared, Duration::from_secs(30)).await;
    again.service.node_id_checked().await.unwrap();
    // Its predecessor's heartbeat was still live, so it watched it for a
    // lease's ttl plus grace (1.2 s in these timings) first.
    assert!(
        started.elapsed() >= Duration::from_millis(1_200),
        "{:?}",
        started.elapsed()
    );
    let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
}

/// ADR 0020, section 6, and ADR 0045 as built in 0.11: an actor's first
/// ownership record goes above every generation its keys carry. Here a
/// node wrote two actors, then their records are removed: a new node
/// takes both at fresh generations, with their data, and writes nothing
/// under `leases/` (a per-actor lease from before node leases is no longer
/// read by a node; ADR 0045, Consequences).
#[tokio::test(flavor = "multi_thread")]
async fn a_first_ownership_record_goes_above_every_generation_used() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_with(
        "a",
        da.path(),
        &seen_by_a,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    for name in ["x", "y"] {
        for _ in 0..3 {
            let r = send(a.addr, "POST", &format!("/actor/t/{name}/durable"), "").await;
            assert_eq!(r.status, 200, "{}", r.body);
        }
    }
    stop_listening(a).await;
    down.store(true, Ordering::SeqCst);
    for name in ["x", "y"] {
        shared
            .delete(&object_store::path::Path::from(test_key(
                Family::Owners,
                &format!("t/{name}"),
            )))
            .await
            .unwrap();
    }
    let x_keys = highest_key_generation(&shared, "x").await;
    let y_keys = highest_key_generation(&shared, "y").await;

    let b = node_with(
        "b",
        db.path(),
        &shared,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    for name in ["x", "y"] {
        let r = send(b.addr, "GET", &format!("/actor/t/{name}/durable"), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "3"), "{name}: {}", r.body);
    }
    let (holder, x_generation) = owner_record(&shared, "x").await.unwrap();
    assert_eq!(holder.as_deref(), Some("b"));
    assert!(
        x_generation > x_keys,
        "x's record at {x_generation}, its keys up to {x_keys}"
    );
    let leases_key = test_key(Family::Leases, "t/x");
    let leases_prefix = format!("{}/leases", leases_key.split("/leases/").next().unwrap());
    let leases: Vec<_> = {
        use futures_util::TryStreamExt as _;
        shared
            .list(Some(&object_store::path::Path::from(leases_prefix)))
            .try_collect()
            .await
            .unwrap()
    };
    assert!(leases.is_empty(), "nothing under leases/: {leases:?}");
    let (_, y_generation) = owner_record(&shared, "y").await.unwrap();
    assert!(
        y_generation > y_keys,
        "y's record at {y_generation}, its keys up to {y_keys}"
    );
}

/// ADR 0020, section 2: with the heartbeat object gone (deleted, the
/// machine lost), `wasmkeep cluster fence` writes a fence at the operator's
/// clock dated ahead (1 s here); the actors its node held are free ttl plus
/// grace (1.2 s here) after that date.
#[tokio::test(flavor = "multi_thread")]
async fn a_fence_over_a_deleted_heartbeat_frees_its_actors() {
    leases_run_out();
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    let b = node_with(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    store
        .delete(&object_store::path::Path::from("nodes/a"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), a.service.node_id_lost())
        .await
        .expect("a never noticed");
    stop_listening(a).await;
    // It released nothing: only the fence frees x.
    assert_eq!(
        owner_record(&store, "x").await.unwrap().0.as_deref(),
        Some("a")
    );

    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&store), "");
    let fenced_at = std::time::Instant::now();
    // Dated 1 s ahead (scaled down from `CREATED_FENCE_AHEAD_MS`).
    let fenced = wasmkeep_cluster::node_lease::operator_fence(
        &bucket,
        &WallClock,
        "nodes/a",
        wasmkeep_cluster::node_lease::FenceCreate::by_client(1_000),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            fenced,
            wasmkeep_cluster::node_lease::OperatorFence::Fenced {
                created: true,
                instance: None,
                ..
            }
        ),
        "{fenced:?}"
    );
    loop {
        let r = poll_get(b.addr, "/actor/t/x/durable").await;
        if r.status == 200 {
            assert_eq!(r.body.trim(), "1");
            break;
        }
        assert!(fenced_at.elapsed() < Duration::from_secs(4), "{}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        fenced_at.elapsed() >= Duration::from_millis(2_100),
        "freed before its date plus ttl and grace: {:?}",
        fenced_at.elapsed()
    );
}

/// ADR 0020, section 2: an absent `nodes/<id>` frees nothing. Its process
/// may have been valid when the object was deleted, and without the object
/// nothing tells how long ago it last wrote; the actors stay held until a
/// process starts with that id (its start check waits, then its new
/// instance frees its predecessor's records) or an operator fences it.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_heartbeat_frees_nothing() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    let b = node_with(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );

    store
        .delete(&object_store::path::Path::from("nodes/a"))
        .await
        .unwrap();
    // a stops at its next write; b takes nothing.
    tokio::time::timeout(Duration::from_secs(3), a.service.node_id_lost())
        .await
        .expect("a never noticed");
    stop_listening(a).await;
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        let r = poll_get(b.addr, "/actor/t/x/durable").await;
        assert_ne!(
            r.status, 200,
            "b took x from a deleted heartbeat: {}",
            r.body
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(lease_holder(&store, "x").await.as_deref(), Some("a"));

    // A new process with id a frees its predecessor's records: b may take
    // x from then on (or a may, wherever the request lands).
    let again = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    again.service.node_id_checked().await.unwrap();
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(b.addr, "/actor/t/x/durable").await;
        if r.status == 200 {
            assert_eq!(r.body.trim(), "1", "{}", r.body);
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "x never served again"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Two processes started with one id at the same moment both pass the
/// start check. The running check finds them: each heartbeat carries its
/// process's token, and a listing showing this id with another token stops
/// the process. Here the twin's heartbeat is written into the bucket as a
/// twin would write it.
#[tokio::test(flavor = "multi_thread")]
async fn a_twin_started_at_the_same_moment_is_found_while_running() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let a = node("a", da.path(), &store, Duration::from_secs(30)).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));

    // The twin's node lease (format 3): this id, another process, written
    // just now.
    let twin = format!(
        "wasmkeep-node 3\nlive feedface\n{}\na\nhttp://127.0.0.1:1\n0\ndefault/\n\n\nserving\n\ntake\n",
        now_ms()
    );
    store
        .put(
            &object_store::path::Path::from("nodes/a"),
            twin.into_bytes().into(),
        )
        .await
        .unwrap();

    let why = tokio::time::timeout(Duration::from_secs(5), a.service.node_id_lost())
        .await
        .expect("the twin was never noticed");
    assert!(
        why.starts_with("another process runs with this node id: ") && why.contains("node a"),
        "{why}"
    );
    assert_eq!(
        a.service.not_ready(),
        Some("another process runs with this node id")
    );
    // The twin takes this id's leases at once: alice, resident here with a
    // lease still valid, is no longer served either, right away.
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_ne!(r.status, 200, "alice still served: {}", r.body);
    // No new actor runs here, and the heartbeat is no longer rewritten.
    let r = send(a.addr, "POST", "/actor/counter/bob", "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let body = store
        .get(&object_store::path::Path::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nlive feedface\n"),
        "a kept writing its heartbeat"
    );
}

/// ADR 0020: the heartbeat is the node's lease, written conditionally. A
/// fence over it (here written as a peer or `wasmkeep cluster fence`
/// would: the state line changed, the rest kept) fails the node's next
/// write; it stops serving at once and its service reports why.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_node_stops_serving_its_actors() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let a = node("a", da.path(), &store, Duration::from_secs(30)).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));

    let key = object_store::path::Path::from("nodes/a");
    // As `wasmkeep cluster fence a` does.
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&store), "");
    let fenced = wasmkeep_cluster::node_lease::operator_fence(
        &bucket,
        &WallClock,
        "nodes/a",
        wasmkeep_cluster::node_lease::FenceCreate::by_client(
            wasmkeep_cluster::node_lease::CREATED_FENCE_AHEAD_MS,
        ),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            fenced,
            wasmkeep_cluster::node_lease::OperatorFence::Fenced { created: false, .. }
        ),
        "{fenced:?}"
    );

    let why = tokio::time::timeout(Duration::from_secs(5), a.service.node_id_lost())
        .await
        .expect("the fence was never noticed");
    assert!(why.contains("fenced"), "{why}");
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_ne!(r.status, 200, "alice still served: {}", r.body);
    // The fence stays: the node writes nothing more.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("\nfenced "));
}

/// ADR 0020, section 2: after a bucket outage longer than the lease, every
/// node renews before it judges the others. The others' objects are still
/// the ones from before the outage, older than ttl plus grace, but no node
/// fences another: each waits a lease period plus an attempt timeout after
/// its own lease is valid again, by which time the others renewed.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_bucket_outage_no_node_fences_another_before_renewing() {
    leases_run_out();
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (down_a, down_b) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let store_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down_a)));
    let store_b: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down_b)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store_a, Duration::from_secs(30)).await;
    let b = node("b", db.path(), &store_b, Duration::from_secs(30)).await;
    settle().await;
    // Longer than ttl plus grace (1.2 s): every object is stale after it.
    down_a.store(true, Ordering::SeqCst);
    down_b.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    // a is back first. b's object is stale, and a has watched it unchanged
    // since before the outage; b is back 200 ms later, within the lease
    // period plus attempt timeout (600 ms) a waits after renewing.
    down_a.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    down_b.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    for id in ["a", "b"] {
        let body = shared
            .get(&object_store::path::Path::from(format!("nodes/{id}")))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&body).contains("\nlive "),
            "{id} was fenced after the outage"
        );
    }
    for (id, n) in [("a", &a), ("b", &b)] {
        assert_eq!(n.service.not_ready(), None, "{id}");
    }
}

/// ADR 0020, section 2: a node that stops renewing (here, its process is
/// gone without a clean stop) is fenced by a peer; its heartbeat then
/// says `fenced` and no listing counts it live.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_stops_renewing_is_fenced_by_a_peer() {
    use object_store::ObjectStoreExt as _;
    let down = Arc::new(AtomicBool::new(false));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let b_store: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&store), Arc::clone(&down)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node("a", da.path(), &store, Duration::from_secs(30)).await;
    let b = node("b", db.path(), &b_store, Duration::from_secs(30)).await;
    settle().await;
    // b loses the bucket (a does not): its lease runs out, a fences it.
    down.store(true, Ordering::SeqCst);
    let key = object_store::path::Path::from("nodes/b");
    let started = std::time::Instant::now();
    loop {
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        if String::from_utf8_lossy(&body).contains("\nfenced ") {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(5), "b never fenced");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Back on the bucket, b's next write fails its condition: it stops.
    down.store(false, Ordering::SeqCst);
    let why = tokio::time::timeout(Duration::from_secs(5), b.service.node_id_lost())
        .await
        .expect("b never noticed the fence");
    assert!(why.contains("fenced"), "{why}");
    assert_eq!(a.service.not_ready(), None);
}

/// A twin of an older version writes no token and does no check of its
/// own: once this node's own heartbeat has landed, a heartbeat under its id
/// without a token can only be another writer's.
#[tokio::test(flavor = "multi_thread")]
async fn a_twin_of_an_older_version_is_found_too() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let a = node("a", da.path(), &store, Duration::from_secs(30)).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    // A heartbeat as a node from before the token writes it.
    let twin = format!(
        "wasmkeep-node 2\na\nhttp://127.0.0.1:1\n0\n{}\ndefault/\n\n\nserving\n\ntake\n",
        now_ms()
    );
    store
        .put(
            &object_store::path::Path::from("nodes/a"),
            twin.into_bytes().into(),
        )
        .await
        .unwrap();
    let why = tokio::time::timeout(Duration::from_secs(5), a.service.node_id_lost())
        .await
        .expect("the older twin was never noticed");
    // The retired header is unreadable; the failed lease write detects
    // its replacement even though heartbeat listings omit it.
    assert!(
        why.starts_with("this node's lease object holds something this version cannot read: "),
        "{why}"
    );
    assert!(why.contains("the other goes on"), "{why}");
    assert_eq!(
        a.service.not_ready(),
        Some("this node's lease object holds something this version cannot read")
    );
}

/// `id`'s heartbeat as the bucket holds it, decoded, once `ok` holds for
/// it (within 5 s).
async fn wait_heartbeat(
    store: &Arc<dyn ObjectStore>,
    id: &str,
    ok: impl Fn(&wasmkeep_cluster::membership::NodeInfo) -> bool,
) -> wasmkeep_cluster::membership::NodeInfo {
    use object_store::ObjectStoreExt as _;
    let key = object_store::path::Path::from(format!("nodes/{id}"));
    let started = std::time::Instant::now();
    loop {
        let read = match store.get(&key).await {
            Ok(r) => wasmkeep_cluster::membership::NodeInfo::decode(&r.bytes().await.unwrap()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => panic!("{e}"),
        };
        if let Some(info) = read.as_ref().filter(|i| ok(i)) {
            return info.clone();
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{id}'s heartbeat never matched: {read:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Payload line 10: a node's heartbeat says how many actors and WebSockets
/// it holds, kept current with every write; events and front requests per
/// minute stay unknown until a minute of totals exists.
#[tokio::test(flavor = "multi_thread")]
async fn the_heartbeat_carries_the_nodes_load() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    let idle = wait_heartbeat(&store, "a", |i| i.load.is_some()).await;
    assert_eq!(idle.load.unwrap().actors, 0, "{idle:?}");
    for name in ["one", "two"] {
        let r = send(a.addr, "GET", &format!("/actor/t/{name}/fired"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let busy = wait_heartbeat(&store, "a", |i| i.load.is_some_and(|l| l.actors == 2)).await;
    let load = busy.load.unwrap();
    assert_eq!(
        (load.sockets, load.events_per_min, load.front_per_min),
        (0, None, None),
        "{busy:?}"
    );
    // Front requests are published beside events, unknown (`-`) for the
    // first minute too, then the app's rooms (ADR 0041); a reader of the
    // version before skips the keys.
    let raw = {
        use object_store::ObjectStoreExt as _;
        let body = store.get(&"nodes/a".into()).await.unwrap().bytes().await;
        String::from_utf8(body.unwrap().to_vec()).unwrap()
    };
    assert!(
        raw.lines().any(|l| l.starts_with("load ")
            && l.contains(" events_per_min=- front_per_min=- actor_room=")
            && l.contains(" socket_room=")),
        "{raw}"
    );
    assert_eq!(
        busy.lease,
        Some(wasmkeep_cluster::node_lease::NodeState::Live)
    );

    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/sock", a.addr))
        .await
        .unwrap();
    wait_heartbeat(&store, "a", |i| i.load.is_some_and(|l| l.sockets == 1)).await;
    drop(ws);
    drop(a);
}

/// ADR 0020, section 1 (amended 2026-11-14): a node whose lease writes
/// fail while its other writes still land. Once its lease ran out, an
/// event that reaches its actor before its lease task sees the lapse gives
/// the hold up, and the release lands: another node takes the actor at
/// once, without a fence. What is checked: the release is seen only once
/// the lease ran out; the bucket answers it 250 ms after it landed, and
/// no write sent to the node meanwhile is acknowledged there (the node
/// stops acting before it sends the release, not once it is answered);
/// and the next owner takes the actor at the next generation with every
/// write the node acknowledged. The release landed before a peer may fence
/// the node (ttl plus grace after its last lease write), and every fence
/// the peer sends is timed as it is sent: none before that time. The
/// count of such releases is checked by the server's unit tests, per node.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_lease_writes_fail_hands_its_actor_over_once_its_lease_ran_out() {
    leases_run_out();
    let mut missed = Vec::new();
    for _ in 0..5 {
        match handed_over_as_the_lease_runs_out().await {
            Ok(()) => return,
            Err(why) => {
                eprintln!("missed: {why}");
                missed.push(why);
            }
        }
    }
    panic!("the case was never exercised: {missed:#?}");
}

/// One try, on nodes of its own: after a miss b may be fenced, rightly, and
/// then it takes no actor again. `Err`: the moment was missed, and why.
async fn handed_over_as_the_lease_runs_out() -> Result<(), String> {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky_b = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(AtomicBool::new(false)),
    ));
    let b_store: Arc<dyn ObjectStore> = flaky_b.clone();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    // Every fence of b's lease a sends, timed before it reaches the bucket.
    let fences = Arc::new(FencesOf::new(Arc::clone(&store), "nodes/b"));
    let a_store: Arc<dyn ObjectStore> = fences.clone();
    let a = node_with("a", da.path(), &a_store, idle, "t", test_actor_wasm()).await;
    // A lease write every 330 ms (the most a 1 s ttl allows): the lease
    // task sees the lapse up to a period after it, the window this case
    // needs an event in.
    let b = node_configured(
        "b",
        db.path(),
        &b_store,
        idle,
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config: &mut ActorConfig| {
            config.cluster.as_mut().unwrap().heartbeat = Duration::from_millis(330);
        },
    )
    .await;
    settle().await;
    let now_ms = || -> u64 {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let written_at = async || {
        let body = store
            .get(&object_store::path::Path::from("nodes/b"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        body.lines().nth(2).unwrap().parse::<u64>().unwrap()
    };
    // b's releases land at once and are answered 250 ms later: within
    // its release attempt (a third of ttl - safety, 266 ms).
    flaky_b.hold_release_replies_ms.store(250, Ordering::SeqCst);

    // The lease task can see the lapse before any event does: the case is
    // then not exercised (the hold ends into the pending releases, which wait
    // for a valid lease).
    let name = "x";
    let path = format!("/actor/t/{name}/durable");
    let mut acked = 0;
    for expected in 1..=3 {
        let r = send_runnable(b.addr, "POST", &path, "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, expected.to_string().as_str(), Some("b")),
            "{name}"
        );
        acked = expected;
    }
    let (_, generation) = owner_record(&store, name).await.unwrap();

    // b's lease writes fail from now on; its other writes still land.
    *flaky_b.fail_puts_of.lock().unwrap() = Some("nodes/b".to_owned());
    tokio::time::sleep(Duration::from_millis(30)).await;
    let last_write = written_at().await;
    // b's lease is valid until the send of its last acknowledged
    // write plus ttl - safety: after this on any clock of this machine.
    let ran_out = last_write + 800;

    // Writes to the actor on b, from three clients, one after another
    // each, until its record changes. Given up 100 ms after b's lease ran
    // out (an event comes every few ms: missing the window means the
    // lease task saw the lapse first).
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (stop, addr, path) = (Arc::clone(&stop), b.addr, path.clone());
            tokio::spawn(async move {
                let mut sent = Vec::new();
                while !stop.load(Ordering::SeqCst) {
                    let at = now_ms();
                    let r = send(addr, "POST", &path, "").await;
                    sent.push((at, now_ms(), r));
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                sent
            })
        })
        .collect();
    let written = async || {
        stop.store(true, Ordering::SeqCst);
        let mut all = Vec::new();
        for writer in writers {
            all.extend(writer.await.unwrap());
        }
        all
    };
    let stops = Stops::watch();
    let held_before = flaky_b.releases_held.load(Ordering::SeqCst);
    let released_ms = loop {
        if flaky_b.releases_held.load(Ordering::SeqCst) > held_before {
            break Some(now_ms());
        }
        match owner_record(&store, name).await {
            Some((Some(holder), g)) if holder == "b" && g == generation => {}
            Some((None, g)) => {
                assert_eq!(g, generation, "{name}: released at another generation");
                break Some(now_ms());
            }
            other => panic!("{name}: the record moved to {other:?} before any release"),
        }
        if now_ms() > ran_out + 100 {
            break None;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let Some(released_ms) = released_ms else {
        let why = format!(
            "no release by {} ms after b's last lease write, its lease out since 800: its \
             lease task saw the lapse before an event did; the machine stopped for {} ms at \
             most, fences sent {:?} ms after that write",
            now_ms() - last_write,
            stops.longest_ms(),
            fences.sent_after(last_write)
        );
        // Its writers end before its nodes do.
        written().await;
        return Err(why);
    };

    // A peer may fence b no earlier than ttl plus grace after b's last
    // lease write: no fence of b was sent before that.
    let fence_from = last_write + 1_200;
    fences.assert_none_before(fence_from, name);
    let (_, g) = owner_record(&store, name).await.unwrap();
    assert_eq!(g, generation, "{name}: released at another generation");
    // Seen once b's lease had run out (the time it was seen bounds the
    // release from above only).
    assert!(
        released_ms >= ran_out,
        "{name}: release seen at {released_ms}, before b's lease ran out at {ran_out}"
    );
    while flaky_b.releases_held.load(Ordering::SeqCst) == held_before {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let held_until = flaky_b.release_held_until_ms.load(Ordering::SeqCst);
    while now_ms() < held_until + 20 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // While b waits for the release's answer, each client has a write
    // sent to b: it waits for that answer, or is refused. Judged by when
    // b answered, whenever the write was sent: an acknowledgement given
    // before the release was sent reaches its client within the margin,
    // and one given after that wait comes 250 ms after the release landed
    // at the soonest.
    const MARGIN_MS: u64 = 200;
    let written = written().await;
    let on_b = |r: &Reply| r.status == 200 && r.node.as_deref() == Some("b");
    let landed = held_until - 250;
    // A stop as long as what is judged below tells nothing of b: an
    // answer it gave in time may have been read late.
    let stopped = stops.longest_ms();
    if stopped > MARGIN_MS / 2 {
        return Err(format!(
            "the machine stopped for {stopped} ms while b's lease ran out; the release \
             landed {} ms after b's last lease write, fences sent {:?} ms after it",
            landed.saturating_sub(last_write),
            fences.sent_after(last_write)
        ));
    }
    for (_, answered, r) in &written {
        assert!(
            *answered <= landed + MARGIN_MS || !on_b(r),
            "{name}: b acknowledged a write {} ms after its release landed: {}",
            answered - landed,
            r.body
        );
    }
    let sent_meanwhile = written
        .iter()
        .filter(|(sent, answered, _)| *sent < held_until && *answered > landed)
        .count();
    assert!(
        sent_meanwhile >= 3,
        "{name}: only {sent_meanwhile} writes sent while the release's answer was held"
    );
    let mut last_ack_ms = 0;
    for (_, answered, r) in written.iter().filter(|(_, _, r)| on_b(r)) {
        acked = acked.max(r.body.trim().parse().unwrap());
        last_ack_ms = last_ack_ms.max(*answered);
    }
    // The release had landed when b's bucket timed it (its answer is
    // held 250 ms from then): before a may fence b. With the check of
    // every fence's send time, a fence can follow the release, never
    // precede it.
    assert!(
        landed < fence_from,
        "{name}: release landed by {landed}, not before a may fence b at \
         {fence_from}"
    );
    // b's lease object, read whenever this runner gets to it: live, or
    // fenced by a (at a time checked as it was sent).
    let body = store
        .get(&object_store::path::Path::from("nodes/b"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let body = String::from_utf8_lossy(&body).into_owned();
    let state = body
        .split('\n')
        .nth(1)
        .and_then(|line| line.split(' ').next())
        .map(str::to_owned);
    match state.as_deref() {
        Some("live") => {}
        Some("fenced") => assert!(
            fences.count() > 0,
            "{name}: b's lease object was fenced by a write a never sent: {body}"
        ),
        _ => panic!("{name}: b's lease object is neither live nor fenced: {body}"),
    }
    fences.assert_none_before(fence_from, name);
    // And after it.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let r = send(b.addr, "POST", &path, "").await;
    assert!(
        !(r.status == 200 && r.node.as_deref() == Some("b")),
        "{name}: b acknowledged a write after its release: {}",
        r.body
    );
    // a takes the released actor at the next generation, with every
    // write b acknowledged.
    let r = send_runnable(a.addr, "GET", &path, "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{name}: {}",
        r.body
    );
    let restored: u32 = r.body.trim().parse().unwrap();
    assert!(
        restored >= acked,
        "{name}: a restored {restored} writes, b acknowledged {acked}"
    );
    assert_eq!(
        owner_record(&store, name).await,
        Some((Some("a".to_owned()), generation + 1))
    );
    fences.assert_none_before(fence_from, name);
    eprintln!(
        "released {} ms after b's last lease write, last acknowledgement \
         {} ms before that; {sent_meanwhile} writes on their way while its answer was held; \
         b's lease object read {state:?}, fences sent {:?} ms after its last write",
        released_ms - last_write,
        released_ms - last_ack_ms,
        fences.sent_after(last_write)
    );
    Ok(())
}

/// A bucket that times every write of one node lease key whose state is
/// `fenced` (a peer's fence, or an operator's), on this machine's clock,
/// before forwarding it: such a fence lands no earlier than the time
/// taken. Every request goes to the shared bucket unchanged.
#[derive(Debug)]
struct FencesOf {
    inner: Arc<dyn ObjectStore>,
    key: object_store::path::Path,
    sent_ms: std::sync::Mutex<Vec<u64>>,
}

impl FencesOf {
    fn new(inner: Arc<dyn ObjectStore>, key: &str) -> Self {
        Self {
            inner,
            key: object_store::path::Path::from(key),
            sent_ms: std::sync::Mutex::default(),
        }
    }

    fn count(&self) -> usize {
        self.sent_ms.lock().unwrap().len()
    }

    /// Each fence's send time, in ms after `from_ms` (negative: before).
    fn sent_after(&self, from_ms: u64) -> Vec<i64> {
        let from = i64::try_from(from_ms).unwrap();
        self.sent_ms
            .lock()
            .unwrap()
            .iter()
            .map(|&at| i64::try_from(at).unwrap() - from)
            .collect()
    }

    /// No fence of the key was sent before `from_ms`.
    fn assert_none_before(&self, from_ms: u64, context: &str) {
        let sent = self.sent_ms.lock().unwrap().clone();
        assert!(
            sent.iter().all(|&at| at >= from_ms),
            "{context}: {} fenced at {sent:?}, before the earliest permitted fence at {from_ms}",
            self.key
        );
    }
}

impl std::fmt::Display for FencesOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FencesOf({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for FencesOf {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if *location == self.key {
            let body = bytes::Bytes::from(payload.clone());
            let fenced = String::from_utf8_lossy(&body)
                .split('\n')
                .nth(1)
                .is_some_and(|line| line.split(' ').next() == Some("fenced"));
            if fenced {
                let now = u64::try_from(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis(),
                )
                .unwrap();
                self.sent_ms.lock().unwrap().push(now);
            }
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// What [`Behind`] writes over a body that landed: made from that body.
type Replace = fn(&[u8]) -> Vec<u8>;

/// A bucket whose reads of one key answer, while armed, with an older body
/// of it: a replica behind the write the bucket acknowledged (or a read
/// that lands late). Every other request goes to the shared bucket.
#[derive(Debug)]
struct Behind {
    inner: Arc<dyn ObjectStore>,
    /// The body served for `key` while `armed`.
    old: InMemory,
    key: object_store::path::Path,
    armed: AtomicBool,
    /// Reads of `key` answered with the old body.
    served: AtomicUsize,
    /// Written over `key` just before the next write to it lands, so that
    /// write's condition fails: another writer got there first.
    before_next_put: std::sync::Mutex<Option<Vec<u8>>>,
    /// The next write to `key` lands, is replaced at once by what this
    /// makes of its body (a peer's fence of it, a twin's body), and its
    /// reply is lost.
    replace_next_put: std::sync::Mutex<Option<Replace>>,
    /// Every body that landed on `key`, in order.
    landed: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl Behind {
    fn over(inner: &Arc<dyn ObjectStore>, key: &str) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            old: InMemory::new(),
            key: object_store::path::Path::from(key),
            armed: AtomicBool::new(false),
            served: AtomicUsize::new(0),
            before_next_put: std::sync::Mutex::new(None),
            replace_next_put: std::sync::Mutex::new(None),
            landed: std::sync::Mutex::new(Vec::new()),
        })
    }

    /// From now on, reads of the key answer `body`.
    async fn serve(&self, body: Vec<u8>) {
        use object_store::ObjectStoreExt as _;
        self.old.put(&self.key, body.into()).await.unwrap();
        self.served.store(0, Ordering::SeqCst);
        self.armed.store(true, Ordering::SeqCst);
    }

    /// Back to the bucket's current body; how many reads got the old one.
    fn stop(&self) -> usize {
        self.armed.store(false, Ordering::SeqCst);
        self.served.load(Ordering::SeqCst)
    }
}

impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Behind({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Behind {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let first = if *location == self.key {
            self.before_next_put.lock().unwrap().take()
        } else {
            None
        };
        if let Some(body) = first {
            use object_store::ObjectStoreExt as _;
            self.inner.put(location, body.into()).await?;
        }
        if *location != self.key {
            return self.inner.put_opts(location, payload, opts).await;
        }
        let body = bytes::Bytes::from(payload.clone()).to_vec();
        let put = self.inner.put_opts(location, payload, opts).await?;
        self.landed.lock().unwrap().push(body.clone());
        let replace = self.replace_next_put.lock().unwrap().take();
        if let Some(replace) = replace {
            use object_store::ObjectStoreExt as _;
            let over = replace(&body);
            self.inner.put(location, over.clone().into()).await?;
            self.landed.lock().unwrap().push(over);
            return Err(object_store::Error::Generic {
                store: "Behind",
                source: "the reply was lost".into(),
            });
        }
        Ok(put)
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if *location == self.key && self.armed.load(Ordering::SeqCst) {
            self.served.fetch_add(1, Ordering::SeqCst);
            return self.old.get_opts(location, options).await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// `body` (a node lease, format 3) with its state line set to `state` and
/// `instance`, and its `written_at` to `written_at_ms`.
fn node_lease_as(body: &[u8], state: &str, instance: &str, written_at_ms: u64) -> Vec<u8> {
    let text = String::from_utf8_lossy(body);
    let mut lines: Vec<String> = text.split('\n').map(str::to_owned).collect();
    assert!(lines[0].starts_with("wasmkeep-node 3"), "{text}");
    lines[1] = format!("{state} {instance}");
    lines[2] = written_at_ms.to_string();
    lines.join("\n").into_bytes()
}

/// The instance and `written_at` a node lease body (format 3) names.
fn node_lease_writer(body: &[u8]) -> (String, u64) {
    let text = String::from_utf8_lossy(body);
    let mut lines = text.split('\n').skip(1);
    let instance = lines.next().unwrap().split(' ').nth(1).unwrap().to_owned();
    (instance, lines.next().unwrap().parse().unwrap())
}

/// Stops a node `a` cleanly on `shared` and returns its `released` body.
async fn released_node_a(shared: &Arc<dyn ObjectStore>, data: &Path) -> Vec<u8> {
    use object_store::ObjectStoreExt as _;
    let a = node("a", data, shared, Duration::from_secs(30)).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    a.service.shutdown(Duration::from_secs(2)).await;
    stop_listening(a).await;
    let released = shared
        .get(&object_store::path::Path::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    assert!(
        String::from_utf8_lossy(&released).contains("\nreleased "),
        "{}",
        String::from_utf8_lossy(&released)
    );
    released
}

/// A node stopped cleanly (its lease `released`), then a new process with
/// the same id. It serves; then reads of its own object answer with the
/// predecessor's `released` body, the one its first write replaced (a
/// replica behind, or a read of a sibling app in the same process, as seen
/// on a three-node cluster during a rolling restart), or with the
/// predecessor's last `live` body before it. Neither is a twin: the new
/// process keeps serving. A new process for each case, each case read by
/// several rounds.
#[tokio::test(flavor = "multi_thread")]
async fn a_predecessors_body_read_after_a_restart_is_not_a_twin() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let released = released_node_a(&shared, da.path()).await;
    let (old_instance, old_written) = node_lease_writer(&released);
    let mut count = 1;
    for (what, body) in [
        ("its released body", released.clone()),
        (
            "its last live body",
            node_lease_as(&released, "live", &old_instance, old_written),
        ),
    ] {
        // The predecessor's `released` body under the key, as it left it.
        shared
            .put(
                &object_store::path::Path::from("nodes/a"),
                released.clone().into(),
            )
            .await
            .unwrap();
        let behind = Behind::over(&shared, "nodes/a");
        let seen: Arc<dyn ObjectStore> = behind.clone();
        let again = node("a", da.path(), &seen, Duration::from_secs(30)).await;
        again.service.node_id_checked().await.unwrap();
        settle().await;
        count += 1;
        let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, count.to_string().as_str()),
            "{what}: {}",
            r.body
        );
        behind.serve(body).await;
        // Several periods (100 ms): every round reads this node's object.
        let lost =
            tokio::time::timeout(Duration::from_millis(800), again.service.node_id_lost()).await;
        let served = behind.stop();
        assert!(served >= 3, "{what}: read {served} times");
        assert!(
            lost.is_err(),
            "{what}: stopped on its predecessor's body: {lost:?}"
        );
        count += 1;
        let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, count.to_string().as_str()),
            "{what}: {}",
            r.body
        );
        again.service.shutdown(Duration::from_secs(2)).await;
        stop_listening(again).await;
    }
}

/// A first write that fails its condition goes back to the start check
/// (ADR 0020, section 1), and the predecessor it then replaces is the one
/// the check read again, not the first: here another stopped process's
/// `released` body lands between the check and the write. A copy of that
/// body read later is not a twin; one of the first predecessor's (a body
/// this process's write never replaced) is.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_failed_first_write_the_predecessor_is_the_one_read_again() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let released = released_node_a(&shared, da.path()).await;
    let (_, old_written) = node_lease_writer(&released);
    let other = node_lease_as(&released, "released", "0dd0", old_written - 1_000);
    for (what, read, twin) in [
        ("the predecessor replaced", other.clone(), false),
        ("the one never replaced", released.clone(), true),
    ] {
        shared
            .put(
                &object_store::path::Path::from("nodes/a"),
                released.clone().into(),
            )
            .await
            .unwrap();
        let behind = Behind::over(&shared, "nodes/a");
        *behind.before_next_put.lock().unwrap() = Some(other.clone());
        let seen: Arc<dyn ObjectStore> = behind.clone();
        let dir = tempfile::tempdir().unwrap();
        let again = node("a", dir.path(), &seen, Duration::from_secs(30)).await;
        again.service.node_id_checked().await.unwrap();
        assert!(
            behind.before_next_put.lock().unwrap().is_none(),
            "{what}: the first write was never raced"
        );
        settle().await;
        behind.serve(read).await;
        let lost =
            tokio::time::timeout(Duration::from_millis(800), again.service.node_id_lost()).await;
        assert!(behind.stop() > 0, "{what}: never read");
        match lost {
            Ok(why) => assert!(
                twin && why.starts_with("this node's lease was released by another process: "),
                "{what}: {why}"
            ),
            Err(_) => assert!(!twin, "{what}: not noticed"),
        }
        stop_listening(again).await;
    }
}

/// The other side of the case above: a body read of this node's own
/// object after its first write that is not (a copy of) the body that
/// write replaced is another writer's, and stops the node: a twin dated
/// before this process started (its clock behind), a `released` body of
/// another instance, and a newer write of the predecessor's instance (it
/// was not stopped after all).
#[tokio::test(flavor = "multi_thread")]
async fn a_twin_is_found_after_a_restart_whatever_its_body() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let da = tempfile::tempdir().unwrap();
    let released = released_node_a(&shared, da.path()).await;
    let (old_instance, old_written) = node_lease_writer(&released);
    let cases = [
        (
            "a live twin dated before this start",
            node_lease_as(&released, "live", "feedface", old_written),
            "another process runs with this node id: ",
        ),
        (
            "a released body of another instance",
            node_lease_as(&released, "released", "feedface", old_written),
            "this node's lease was released by another process: ",
        ),
        (
            "a newer write of the predecessor's",
            node_lease_as(&released, "live", &old_instance, old_written + 1),
            "another process runs with this node id: ",
        ),
    ];
    for (what, body, verdict) in cases {
        let behind = Behind::over(&shared, "nodes/a");
        let seen: Arc<dyn ObjectStore> = behind.clone();
        let again = node("a", da.path(), &seen, Duration::from_secs(30)).await;
        again.service.node_id_checked().await.unwrap();
        behind.serve(body).await;
        let why = tokio::time::timeout(Duration::from_secs(5), again.service.node_id_lost())
            .await
            .unwrap_or_else(|_| panic!("{what}: never noticed"));
        assert!(
            why.starts_with(verdict) && why.contains("node a"),
            "{what}: {why}"
        );
        behind.stop();
        stop_listening(again).await;
        // Stopped without a release: the predecessor's `released` body
        // back for the next case, as a clean stop leaves it.
        shared
            .put(
                &object_store::path::Path::from("nodes/a"),
                released.clone().into(),
            )
            .await
            .unwrap();
    }
}

/// The states and instances of the bodies that landed on `behind`'s key.
fn landed_states(behind: &Behind) -> (Vec<Vec<u8>>, Vec<(String, String)>) {
    let landed = behind.landed.lock().unwrap().clone();
    let states = landed
        .iter()
        .map(|b| {
            let text = String::from_utf8_lossy(b);
            let mut w = text.split('\n').nth(1).unwrap().split(' ');
            (w.next().unwrap().to_owned(), w.next().unwrap().to_owned())
        })
        .collect();
    (landed, states)
}

/// Starts node `a` over `behind`, whose next write to `nodes/a` lands, is
/// replaced by `replace` of its body and loses its reply. The start must
/// stop with a verdict starting with `verdict`, naming the unanswered
/// first write, and nothing more may land on the key: returns the bodies
/// that did (the first write and its replacement).
async fn start_over_a_replaced_first_write(
    shared: &Arc<dyn ObjectStore>,
    behind: &Arc<Behind>,
    replace: Replace,
    verdict: &str,
) -> (Vec<Vec<u8>>, Vec<(String, String)>) {
    use object_store::ObjectStoreExt as _;
    *behind.replace_next_put.lock().unwrap() = Some(replace);
    let seen: Arc<dyn ObjectStore> = behind.clone();
    let dir = tempfile::tempdir().unwrap();
    let a = node("a", dir.path(), &seen, Duration::from_secs(30)).await;
    let checked = tokio::time::timeout(Duration::from_secs(60), a.service.node_id_checked())
        .await
        .expect("the start neither stopped nor went on");
    let why = checked.expect_err("the start went on after its unanswered write was replaced");
    assert!(
        why.starts_with(verdict) && why.contains("got no answer") && why.contains("node a"),
        "{why}"
    );
    // Some time for a write the start might still send.
    settle().await;
    let (landed, states) = landed_states(behind);
    assert_eq!(states.len(), 2, "{states:?}");
    assert_eq!(states[0].0, "live");
    let stored = shared
        .get(&object_store::path::Path::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        stored.as_ref(),
        landed[1].as_slice(),
        "the replacement was overwritten"
    );
    stop_listening(a).await;
    (landed, states)
}

/// A first lease write that lands, is fenced before this process confirms
/// it (a peer's fence once it is ttl plus grace old, or an operator's),
/// and whose reply is lost: the retry's condition fails, and the start
/// stops with the fenced verdict instead of going back to the start check,
/// which would have taken the fence for a stopped predecessor's (#354).
/// That instance never writes `live` over its fence (ADR 0020, amendment
/// of 2026-11-29). The next process, under a new instance, replaces the
/// fence as a stopped predecessor's and starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_write_fenced_before_its_reply_stops_the_start() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let behind = Behind::over(&shared, "nodes/a");
    let fence = |body: &[u8]| {
        let (instance, at) = node_lease_writer(body);
        node_lease_as(body, "fenced", &instance, at)
    };
    let (_, states) =
        start_over_a_replaced_first_write(&shared, &behind, fence, "this node was fenced: ").await;
    assert_eq!(states[1], ("fenced".to_owned(), states[0].1.clone()));
    // What a supervisor does next: a new process, a new instance.
    let seen: Arc<dyn ObjectStore> = behind.clone();
    let dir = tempfile::tempdir().unwrap();
    let again = node("a", dir.path(), &seen, Duration::from_secs(30)).await;
    tokio::time::timeout(Duration::from_secs(60), again.service.node_id_checked())
        .await
        .expect("the next process never started")
        .unwrap();
    let landed = behind.landed.lock().unwrap().clone();
    let (instance, _) = node_lease_writer(landed.last().unwrap());
    assert_ne!(instance, states[0].1, "the next process kept the instance");
    stop_listening(again).await;
}

/// The same, with the unanswered first write replaced by another process
/// on this node id: the retry's condition fails on that body, and the
/// start stops as for a twin. Going back to the start check would let this
/// instance write `live` again once that body stops changing, after its
/// first write may have been fenced in between (ADR 0020, amendment of
/// 2026-11-29).
#[tokio::test(flavor = "multi_thread")]
async fn a_first_write_replaced_before_its_reply_stops_the_start() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let behind = Behind::over(&shared, "nodes/a");
    let twin = |body: &[u8]| {
        let (_, at) = node_lease_writer(body);
        node_lease_as(body, "live", "feedface", at + 1)
    };
    let (_, states) = start_over_a_replaced_first_write(
        &shared,
        &behind,
        twin,
        "another process runs with this node id: ",
    )
    .await;
    assert_eq!(states[1], ("live".to_owned(), "feedface".to_owned()));
}
