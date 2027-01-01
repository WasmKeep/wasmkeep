//! Alarms and the bucket's alarm index across nodes, including late and leftover entries.

use super::*;

/// The reply can precede the event's last index and replication work.
async fn event_ended(node: &Node, name: &str) {
    eventually("the event ended", async || {
        !node.service.busy_for_tests("t", name)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_set_before_a_startup_error_is_indexed_and_fires_elsewhere() {
    // on-init sets an alarm, then recording that it ran fails. The alarm
    // reaches the bucket either way; it must also be in the alarm index,
    // or no node finds it once a is gone (ADR 0009).
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    // Only the successor may deliver, even if the cut comes late.
    p.a.service.hold_alarms_for_tests(true);
    wasmkeep_storage::faults::fail_next("set_meta:init_version");
    let r = send(p.a.addr, "GET", "/actor/t/alarm-on-init-1/fired", "").await;
    assert_eq!(
        r.status, 500,
        "the injected fault fails the event: {}",
        r.body
    );
    event_ended(&p.a, "alarm-on-init-1").await;
    p.flaky.down.store(true, Ordering::SeqCst);

    // As in orphaned_alarm_fires: due in 1.5 s, overdue once a's lease ran
    // out; then one request, whose count is read before anything it does
    // could arm an alarm.
    wait_delivered(&p.flaky.inner, &["alarm-on-init-1"]).await;
    let r = send(p.b.addr, "GET", "/actor/t/alarm-on-init-1/fired", "").await;
    assert_eq!(r.node.as_deref(), Some("b"));
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the alarm set by on-init never fired on b"
    );
    p.a.service.hold_alarms_for_tests(false);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_from_single_node_data_is_indexed_before_its_first_upload() {
    // A node that ran on its own joins a cluster with an actor whose alarm
    // is set. The actor's first upload carries that alarm into the bucket;
    // the alarm index must list it by then, or no node finds it if this
    // one is cut off before its first event ends (ADR 0009).
    let da = tempfile::tempdir().unwrap();
    let alone = node_configured(
        "alone",
        da.path(),
        &(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>),
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| {
            config.cluster = None;
            // Preserve the pending alarm for the node that joins the cluster.
            config.no_alarms = true;
        },
    )
    .await;
    let set = std::time::Instant::now();
    let r = send(alone.addr, "POST", "/actor/t/joined/alarm?in=6000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    drop(alone);
    after_stopped(da.path()).await;
    joined_before_0_19(da.path());

    // a joins with that data; b shares the bucket. a fires no alarm
    // itself: on a slow runner its start and the settling can outlast the
    // alarm's 6 s, and a would then deliver it from its own timer, before
    // the cut (and still hold the actor's lease when b is asked). Only b's
    // sweep, through the index, may deliver it.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let db = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        da.path(),
        &seen_by_a,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.no_alarms = true,
    )
    .await;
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

    // The first event takes the actor on a (its first upload), and a is
    // cut off from the bucket before the event ends. The upload comes
    // while the actor starts, before the event runs; a fixed wait for it
    // was not always enough on a loaded runner, so the test waits until it
    // lands. The event outlasts that wait by far: after the cut, a's lease
    // running out ends it.
    let addr = a.addr;
    let slow =
        tokio::spawn(async move { send(addr, "POST", "/actor/t/joined/sleep?ms=5000", "").await });
    let started = std::time::Instant::now();
    while actor_keys(&shared, "joined").await.is_empty() {
        if slow.is_finished() || started.elapsed() > Duration::from_secs(4) {
            flaky.down.store(true, Ordering::SeqCst);
            let ended = slow.is_finished();
            let r = slow.await.unwrap();
            panic!(
                "no first upload after {:?} (event ended: {ended}; reply {} from {:?}: {}; \
                 record {:?}; entries {:?})",
                started.elapsed(),
                r.status,
                r.node,
                r.body.trim(),
                owner_record(&shared, "joined").await,
                index_entries_for(&shared, "joined").await,
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    flaky.down.store(true, Ordering::SeqCst);
    assert!(
        !slow.is_finished(),
        "the first event ended before a was cut off"
    );
    // What this test is about: the index listed the alarm by the time the
    // first upload landed.
    assert!(
        !index_entries_for(&shared, "joined").await.is_empty(),
        "the first upload landed with no index entry for its alarm (after {:?})",
        set.elapsed()
    );
    let _ = slow.await;

    // Due 6 s after it was set, overdue once a's lease ran out: b's sweep
    // delivers it through the index, the only way b can know of it (a
    // fires none). Its entry goes once it is delivered.
    wait_delivered(&shared, &["joined"]).await;
    let r = send(b.addr, "GET", "/actor/t/joined/fired", "").await;
    assert_eq!(
        r.node.as_deref(),
        Some("b"),
        "{} {} (after {:?}; record {:?}; entries {:?})",
        r.status,
        r.body.trim(),
        set.elapsed(),
        owner_record(&shared, "joined").await,
        index_entries_for(&shared, "joined").await,
    );
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the alarm from single-node data never fired on b"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_fires_on_another_node_when_its_owner_is_gone() {
    orphaned_alarm_fires(0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_alarms_does_not_sweep_but_a_normal_node_does() {
    // a owns "Room 1" with an alarm pending, then is cut off for good. b
    // runs with no_alarms: long after the alarm is overdue, its sweep has
    // not delivered it (the entry stays in the bucket's index) and b still
    // serves requests. A normal node c joining then delivers it.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &seen_by_a, idle, "t", test_actor_wasm()).await;
    let b = node_configured(
        "b",
        db.path(),
        &shared,
        idle,
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.no_alarms = true,
    )
    .await;
    settle().await;

    // Only the successor may deliver, even if the cut comes late.
    a.service.hold_alarms_for_tests(true);
    let r = send(a.addr, "POST", "/actor/t/Room%201/alarm?in=1500", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    event_ended(&a, "Room 1").await;
    down.store(true, Ordering::SeqCst);

    // Overdue by about 2.7 s; give several sweep periods.
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(
        !index_entries_for(&shared, "Room 1").await.is_empty(),
        "b delivered an alarm with alarms off"
    );
    let r = send(b.addr, "GET", "/actor/t/other/fired", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "0"), "b still serves");

    let c = node_with("c", dc.path(), &shared, idle, "t", test_actor_wasm()).await;
    wait_delivered(&shared, &["Room 1"]).await;
    let r = send(c.addr, "GET", "/actor/t/Room%201/fired", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the normal node fired it"
    );
    a.service.hold_alarms_for_tests(false);
}

/// A draining node offers its alarms to a peer. A peer started with alarms
/// off fires none, so it refuses the hand-off: the draining node keeps the
/// alarm, and is not `drained`, until a node that fires alarms takes it.
/// It used to accept, and the alarm then waited for another node's sweep.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_alarms_refuses_an_alarm_handed_to_it() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &shared, idle, "t", test_actor_wasm()).await;
    let b = node_configured(
        "b",
        db.path(),
        &shared,
        idle,
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.no_alarms = true,
    )
    .await;
    for id in ["a", "b"] {
        wait_drain_line(&shared, id, "serving").await;
    }
    settle().await;
    // An actor of a's, with an alarm due well after the drain.
    let mut name = None;
    for n in 0..40 {
        let candidate = format!("timer-{n}");
        let path = format!("/actor/t/{candidate}/alarm?in=6000");
        let r = send(a.addr, "POST", &path, "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        if r.node.as_deref() == Some("a") {
            name = Some(candidate);
            break;
        }
    }
    let name = name.expect("no actor landed on a");

    drain(&shared, "a").await;
    wait_drain_line(&shared, "a", "draining").await;
    let started = std::time::Instant::now();
    while lease_holder(&shared, &name).await.as_deref() == Some("a") {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "never handed over"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Many drain passes later, a still holds the alarm b refused.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let body = shared.get(&"nodes/a".into()).await.unwrap().bytes().await;
    let body = String::from_utf8(body.unwrap().to_vec()).unwrap();
    // Not `stuck` either: b refused the alarm, and is still a peer that
    // takes actors (it is left out of alarm hand-offs only).
    assert_eq!(
        drain_line(&body),
        Some("draining"),
        "with its alarm offered to a node that fires none"
    );

    // A node that fires alarms takes it, and fires it.
    let c = node_with("c", dc.path(), &shared, idle, "t", test_actor_wasm()).await;
    wait_drain_line(&shared, "a", "drained").await;
    tokio::time::sleep(Duration::from_secs(6).saturating_sub(started.elapsed())).await;
    wait_delivered(&shared, &[name.as_str()]).await;
    let r = send(c.addr, "GET", &format!("/actor/t/{name}/fired"), "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the alarm never fired"
    );
    drop(b);
}

#[tokio::test(flavor = "multi_thread")]
async fn entries_nobody_can_act_on_do_not_hold_back_the_rest() {
    // More stuck entries (a class no node serves) than one sweep reads,
    // all older than the orphaned alarm: sweeps must get past them.
    orphaned_alarm_fires(2_500).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bucket_knows_which_actors_have_alarms() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;

    send(a.addr, "POST", "/actor/t/x/alarm?in=60000", "").await;
    let keys = alarm_index(&store, |k| !k.is_empty()).await;
    // state/<tenant>/<app>/alarms/<due ms, 15 digits>/<class>.t/<name in
    // hex>/<generation, 20 digits>-<nonce in hex>
    assert_eq!(keys.len(), 1, "{keys:?}");
    let parts: Vec<&str> = keys[0].split('/').collect();
    assert_eq!(parts.len(), 8, "{keys:?}");
    assert_eq!(
        (
            parts[0],
            parts[1],
            parts[2],
            parts[3],
            parts[4].len(),
            parts[5],
            parts[6]
        ),
        ("state", "default", "default", "alarms", 15, "t.t", "78"),
        "{keys:?}"
    );
    assert!(parts[4].bytes().all(|b| b.is_ascii_digit()), "{keys:?}");
    let (generation, nonce) = parts[7].split_once('-').unwrap();
    assert!(
        generation.len() == 20 && generation.bytes().all(|b| b.is_ascii_digit()),
        "{keys:?}"
    );
    assert!(
        !nonce.is_empty()
            && nonce
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{keys:?}"
    );
    assert_eq!(
        generation.parse::<u64>().unwrap(),
        lease_generation_of_x(&store).await,
        "written under the owner's lease generation"
    );

    // A new time replaces the entry.
    send(a.addr, "POST", "/actor/t/x/alarm?in=90000", "").await;
    let moved = alarm_index(&store, |k| k.len() == 1 && k != keys.as_slice()).await;
    assert_eq!(moved.len(), 1, "{moved:?}");
    assert_ne!(moved, keys);

    send(a.addr, "DELETE", "/actor/t/x/alarm", "").await;
    let cleared = alarm_index(&store, <[String]>::is_empty).await;
    assert!(
        cleared.is_empty(),
        "cleared alarms leave the index: {cleared:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_is_listed_before_its_original_alarm_entry_is_retired() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let data = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| {
            config.alarm_retry_initial = Duration::from_secs(60);
            config.alarm_retry_max = Duration::from_secs(60);
        },
    )
    .await;
    settle().await;
    assert_eq!(
        send(a.addr, "POST", "/actor/t/x/fail-next?n=1", "")
            .await
            .status,
        200
    );
    let (entered, held) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    *flaky.hold_next_alarm_delete.lock().unwrap() = Some(HeldAlarmDelete {
        entered,
        release: wait,
    });
    let original_due = epoch_ms() + 200;
    assert_eq!(
        send(
            a.addr,
            "POST",
            &format!("/actor/t/x/alarm?at={original_due}"),
            "",
        )
        .await
        .status,
        200
    );
    let original = tokio::time::timeout(Duration::from_secs(20), held)
        .await
        .expect("the retry never retired its original entry")
        .unwrap();
    let during = alarm_index(&shared, |_| true).await;
    release.send(()).unwrap();
    assert_eq!(during.len(), 2, "the old entry has not retired: {during:?}");
    assert!(during.iter().any(|key| key == original.as_ref()));
    assert_eq!(entry_due(original.as_ref()), original_due);
    let retry = alarm_index(&shared, |keys| {
        keys.len() == 1 && entry_due(&keys[0]) > original_due
    })
    .await;
    assert_eq!(retry.len(), 1, "only the retry remains: {retry:?}");
    assert!(entry_due(&retry[0]) > original_due);
    assert_eq!(
        send(a.addr, "GET", "/actor/t/x/attempts", "")
            .await
            .body
            .trim(),
        "1"
    );
    drop(a);
    after_stopped(data.path()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_alarm_is_retried_by_its_owner_not_taken_over() {
    // a's handler fails twice; a retries with backoff (1 s, then 2 s) and
    // hibernates in between, releasing the lease. Its retries are listed in
    // the index at their new times, so no sweep (b's, or a's own) delivers
    // the alarm early at its original, long overdue time: the backoff holds
    // and the actor stays on a.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_with(
        "a",
        da.path(),
        &store,
        Duration::from_millis(300),
        "t",
        test_actor_wasm(),
    )
    .await;
    let _b = node_with(
        "b",
        db.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;

    send(a.addr, "POST", "/actor/t/x/fail-next?n=2", "").await;
    let original_due = epoch_ms() + 200;
    a.service
        .hold_alarms_after_for_tests(u64::try_from(original_due).unwrap());
    send(
        a.addr,
        "POST",
        &format!("/actor/t/x/alarm?at={original_due}"),
        "",
    )
    .await;
    // After the first failure the index lists the retry only: the entry
    // for the original time was replaced, not left behind. Publication
    // precedes retirement, so wait out their valid two-entry interval.
    let mut listed = Vec::new();
    eventually("only the retry is indexed", async || {
        listed = alarm_index(&store, |_| true).await;
        listed.len() == 1 && entry_due(&listed[0]) > original_due
    })
    .await;
    assert_eq!(listed.len(), 1, "one entry, the retry: {listed:?}");
    assert!(entry_due(&listed[0]) > original_due, "{listed:?}");
    a.service.hold_alarms_for_tests(false);
    // Read the guest's recorded times after delivery. A poll at 2.4 s
    // could see either one attempt or all three on a busy machine.
    wait_unindexed(&store, "x", Duration::from_secs(30)).await;
    let r = send(a.addr, "GET", "/actor/t/x/attempts", "").await;
    assert_eq!(r.node.as_deref(), Some("a"), "the actor stayed on a");
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "3"),
        "two failures, one success"
    );
    let db = rusqlite::Connection::open_with_flags(
        da.path().join(test_dir("t")).join("x.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut query = db
        .prepare("SELECT at FROM attempts ORDER BY rowid")
        .unwrap();
    let times: Vec<i64> = query
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let [first, second, third] = times[..] else {
        panic!("{times:?}")
    };
    assert!(
        second >= first + 1_000 && third >= second + 2_000,
        "the backoff held: {times:?}"
    );
    assert!(alarm_index(&store, <[String]>::is_empty).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_index_entry_is_removed_when_it_comes_due() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    // x exists, with no alarm; the index claims one, long overdue.
    send(a.addr, "POST", "/actor/t/x/fired", "").await;
    let due = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        - 10_000;
    {
        use object_store::ObjectStoreExt as _;
        store
            .put(
                &object_store::path::Path::from(test_key(
                    Family::Alarms,
                    &format!("{due:015}/t/78"),
                )),
                object_store::PutPayload::new(),
            )
            .await
            .unwrap();
    }
    let left = alarm_index(&store, <[String]>::is_empty).await;
    assert!(left.is_empty(), "the stale entry is gone: {left:?}");
    // The entry goes before the work on it ends, and its time is counted at that end.
    eventually("the work on the stale entry is counted", async || {
        let page = wasmkeep_server::metrics::render(Default::default());
        page.lines().any(|l| {
            l.starts_with("wasmkeep_mailbox_host_work_seconds_count{")
                && l.contains("work=\"stale_alarm_hint\"")
                && !l.ends_with(" 0")
        })
    })
    .await;
    let page = wasmkeep_server::metrics::render(Default::default());
    assert!(
        page.lines()
            .any(|l| l.starts_with("wasmkeep_alarm_stale_hints_total{") && !l.ends_with(" 0")),
        "{page}"
    );

    let r = send(a.addr, "GET", "/actor/t/x/attempts", "").await;
    assert_eq!(r.body.trim(), "0", "and no handler ran for it");
}

/// The legacy key at a stale hint is deleted inside the alarm event, not
/// after it (only tagged keys' DELETEs finish off the mailbox): a node of
/// an older version listing that millisecond again must not find it
/// removed late, after it named it.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_legacy_entry_is_deleted_before_the_alarm_event_ends() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&inner),
        Arc::new(AtomicBool::new(false)),
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    send(a.addr, "POST", "/actor/t/x/fired", "").await;
    flaky.delay_alarm_deletes_ms.store(1_500, Ordering::SeqCst);
    let due = epoch_ms() - 10_000;
    let legacy =
        object_store::path::Path::from(test_key(Family::Alarms, &format!("{due:015}/t/78")));
    {
        use object_store::ObjectStoreExt as _;
        inner
            .put(&legacy, object_store::PutPayload::new())
            .await
            .unwrap();
    }
    // The sweep delivers it: the delivery is counted stale before it clears.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let page = wasmkeep_server::metrics::render(Default::default());
        if page.lines().any(|l| {
            l.starts_with("wasmkeep_alarm_deliveries_total{")
                && l.contains("outcome=\"stale\"")
                && !l.ends_with(" 0")
        }) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "never delivered");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Queued behind the alarm event: answered once it ended.
    let r = send(a.addr, "GET", "/actor/t/x/attempts", "").await;
    assert_eq!(r.status, 200);
    use object_store::ObjectStoreExt as _;
    assert!(
        inner.head(&legacy).await.is_err(),
        "the legacy entry outlived the alarm event"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn legacy_and_owned_entries_at_one_time_fire_once_and_are_removed() {
    // A legacy entry (as nodes without tags wrote it) next to the tagged
    // entry of the actor's own alarm, due at the same time: the alarm runs
    // once, and both entries leave the index (the tagged one when the
    // alarm is cleared, the legacy one when a sweep finds it stale).
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let due = epoch_ms() + 1_500;
    let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?at={due}"), "").await;
    assert_eq!(r.status, 200);
    wait_indexed_at(&store, due).await;
    {
        use object_store::ObjectStoreExt as _;
        store
            .put(
                &object_store::path::Path::from(test_key(
                    Family::Alarms,
                    &format!("{due:015}/t/78"),
                )),
                object_store::PutPayload::new(),
            )
            .await
            .unwrap();
    }
    let both = index_entries_for_x(&store).await;
    assert_eq!(both.len(), 2, "legacy and tagged, both due then: {both:?}");

    let started = std::time::Instant::now();
    loop {
        let left = index_entries_for_x(&store).await;
        if left.is_empty() {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "left in the index: {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r = send(a.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!(r.body.trim(), "1", "the alarm ran once");
    let r = send(a.addr, "GET", "/actor/t/x/alarm", "").await;
    assert_eq!(r.body.trim(), "none");
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_a_late_delete_after_a_clear_spares_the_new_owners_entry() {
    late_delete_after_takeover(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_a_late_delete_after_a_move_spares_the_new_owners_entry() {
    late_delete_after_takeover(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_a_late_delete_of_ones_own_old_entry_spares_the_new_one() {
    // One owner, one generation: p, then t, then back to p. The delete of
    // the first p entry lands after p was indexed again.
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let shared = Arc::clone(&p.flaky.inner);
    let (at_p, at_t) = (epoch_ms() + 5_000, epoch_ms() + 40_000);
    send(p.a.addr, "POST", &format!("/actor/t/x/alarm?at={at_p}"), "").await;
    wait_indexed_at(&shared, at_p).await;
    p.flaky.hold_alarm_deletes.store(true, Ordering::SeqCst);
    send(p.a.addr, "POST", &format!("/actor/t/x/alarm?at={at_t}"), "").await;
    p.flaky.wait_held(1).await;
    send(p.a.addr, "POST", &format!("/actor/t/x/alarm?at={at_p}"), "").await;
    p.flaky.wait_held(2).await;
    wait_indexed_at(&shared, at_p).await;
    p.flaky.release_held_deletes().await;
    assert_eq!(p.flaky.applied.load(Ordering::SeqCst), 2, "both landed");
    let r = send(p.a.addr, "GET", "/actor/t/x/alarm", "").await;
    assert_eq!(r.body.trim(), at_p.to_string(), "the actor's alarm is at p");
    assert!(
        indexed_at(&shared, at_p).await,
        "the late delete removed the entry for p: {:?}",
        index_entries_for_x(&shared).await
    );
    assert!(
        !indexed_at(&shared, at_t).await,
        "the entry for t was removed"
    );

    // a goes before p; b delivers it from the index (one read, as above).
    p.flaky.down.store(true, Ordering::SeqCst);
    wait_delivered(&shared, &["x"]).await;
    let r = send(p.b.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!(r.node.as_deref(), Some("b"), "b took x over");
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the alarm fired on b"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_a_leftover_entry_cannot_bring_back_an_actor_its_alarm_deleted() {
    // The actor's alarm deletes it, delivered for a leftover entry due
    // earlier than the alarm (one an earlier owner failed to remove). The
    // leftover must go with the actor: delivered again, it would restore
    // the deleted actor and run `on-init` on it. Actors named
    // `alarm-on-init…` set an alarm from `on-init`, so such a rebirth would
    // fire one.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let a = node_with("a", da.path(), &seen_by_a, idle, "t", test_actor_wasm()).await;
    let b = node_with("b", db.path(), &shared, idle, "t", test_actor_wasm()).await;
    settle().await;

    // Only the successor may deliver, even if the cut comes late.
    a.service.hold_alarms_for_tests(true);
    let name = "alarm-on-init-d";
    let r = send(
        a.addr,
        "POST",
        &format!("/actor/t/{name}/delete-on-alarm"),
        "",
    )
    .await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    let started = std::time::Instant::now();
    let indexed = loop {
        let keys = index_entries_for(&shared, name).await;
        if let [key] = keys.as_slice() {
            break key.clone();
        }
        assert!(started.elapsed() < Duration::from_secs(5), "{keys:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    // Let the event's upload land, then cut a off: b takes the actor over
    // through the index.
    event_ended(&a, name).await;
    assert_eq!(
        index_entries_for(&shared, name).await.as_slice(),
        std::slice::from_ref(&indexed)
    );
    down.store(true, Ordering::SeqCst);

    // The leftover: a tagged entry of a's generation, a second before the
    // alarm.
    let parts: Vec<&str> = indexed.split('/').collect();
    let (due, tag): (u64, &str) = (parts[4].parse().unwrap(), parts[7]);
    let leftover = test_key(
        Family::Alarms,
        &format!("{:015}/t.t/{}/{}-ab", due - 1_000, parts[6], &tag[..20]),
    );
    {
        use object_store::ObjectStoreExt as _;
        shared
            .put(
                &object_store::path::Path::from(leftover),
                object_store::PutPayload::new(),
            )
            .await
            .unwrap();
    }

    // b delivers the leftover first; the alarm, due by then, runs and
    // deletes the actor. Nothing of it may stay in the index.
    wait_unindexed(&shared, name, Duration::from_secs(15)).await;
    // Long enough for any entry left behind to be delivered, the actor
    // restored and its `on-init` alarm (1.5 s) fired.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let left = index_entries_for(&shared, name).await;
    assert!(left.is_empty(), "{left:?}");
    // A request recreates the actor now: nothing of an earlier rebirth.
    let r = send(b.addr, "GET", &format!("/actor/t/{name}/fired"), "").await;
    assert_eq!(r.node.as_deref(), Some("b"));
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "0"),
        "the deleted actor was brought back by its leftover entry"
    );
    a.service.hold_alarms_for_tests(false);
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_an_alarm_the_index_could_not_record_is_not_replicated() {
    // The event that set the alarm cannot read which entry the actor is
    // indexed under, so it cannot index the new alarm. Replicated anyway,
    // the bucket would hold an alarm no other node can find: if this node
    // died, it would never fire. Either the index lists the alarm, or the
    // actor is given up and the bucket does not have it.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    assert_eq!(
        send(a.addr, "POST", "/actor/t/x/fired", "").await.status,
        200
    );

    // The response goes out before the event finishes: let that finish
    // (it reads the same meta) before arming the fault for the next one.
    event_ended(&a, "x").await;
    wasmkeep_storage::faults::fail_next("meta:alarm_indexed");
    let due = epoch_ms() + 60_000;
    let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?at={due}"), "").await;
    assert_eq!(r.status, 200);
    event_ended(&a, "x").await;
    let indexed = indexed_at(&store, due).await;
    let r = send(a.addr, "GET", "/actor/t/x/alarm", "").await;
    assert!(
        !indexed && r.body.trim() == "none",
        "the alarm ({}) is kept but not indexed: {:?}",
        r.body.trim(),
        index_entries_for_x(&store).await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_a_delete_is_replicated_even_if_the_index_bookkeeping_fails() {
    // `delete-self` on an actor with an alarm: recording that no entry is
    // indexed any more fails. Nothing unindexed would be replicated (the
    // deleted actor has no alarm), so the delete must still reach the
    // bucket: given up instead, the actor would come back with its data.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let due = epoch_ms() + 60_000;
    let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?at={due}"), "").await;
    assert_eq!(r.status, 200);
    wait_indexed_at(&store, due).await;
    event_ended(&a, "x").await;

    assert!(
        !a.service.busy_for_tests("t", "x"),
        "the previous event can still take the fault"
    );
    wasmkeep_storage::faults::fail_next("set_meta:alarm_indexed");
    assert_eq!(
        send(a.addr, "POST", "/actor/t/x/delete", "").await.status,
        200
    );
    event_ended(&a, "x").await;
    let r = send(a.addr, "GET", "/actor/t/x/alarm", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "none"),
        "the deleted actor came back with its alarm"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_an_entry_for_a_deleted_actor_is_removed_without_running_it() {
    // A leftover index entry, due already, for an actor deleted since: the
    // sweep delivers it to the owner, which must remove it without
    // restoring the actor (running it would run `on-init`, which writes and
    // replicates, and for `alarm-on-init…` actors sets an alarm again).
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Segment uploads are slowed: the delete is answered before it is
    // recorded (the event's segment, then the reset, its snapshot and the
    // erase), and a slow runner once took longer than a fixed wait.
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(AtomicBool::new(false)),
    ));
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &(Arc::clone(&flaky) as Arc<dyn ObjectStore>),
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let name = "alarm-on-init-z";
    flaky.delay_wal_ms.store(500, Ordering::SeqCst);
    let r = send(a.addr, "POST", &format!("/actor/t/{name}/delete"), "").await;
    assert_eq!(r.status, 200);
    // The event that ran `on-init` deleted the actor: its alarm was never
    // indexed.
    wait_delete_recorded(&store, name).await;
    flaky.delay_wal_ms.store(0, Ordering::SeqCst);
    assert!(index_entries_for(&store, name).await.is_empty());
    let after_delete = actor_keys(&store, name).await;

    let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    let leftover = test_key(
        Family::Alarms,
        &format!("{:015}/t.t/{hex}/{:020}-ab", epoch_ms() - 10_000, 1),
    );
    {
        use object_store::ObjectStoreExt as _;
        store
            .put(
                &object_store::path::Path::from(leftover),
                object_store::PutPayload::new(),
            )
            .await
            .unwrap();
    }
    wait_unindexed(&store, name, Duration::from_secs(10)).await;
    // Long enough for a rebirth's `on-init` alarm (1.5 s) to be indexed.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let left = index_entries_for(&store, name).await;
    assert!(left.is_empty(), "{left:?}");
    assert_eq!(
        actor_keys(&store, name).await,
        after_delete,
        "the deleted actor ran again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn er04_a_late_commit_cannot_bring_back_an_alarm_whose_entry_was_cleared() {
    // a sets an alarm: its index entry lands, the upload of the event does
    // not yet (it is slow), and a is cut off. Another node delivers the
    // entry once overdue, restores the state as it is in the bucket (no
    // alarm yet), and removes the entry as stale. Then a's upload lands:
    // nobody wrote after it, so it is the actor's state after all (a late
    // commit, ADR 0007), with the alarm whose entry is gone. Clearing must
    // wait until the new owner's own upload ends the history, so that a
    // late one can no longer become the head.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = || {
        Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ))
    };
    let (fa, fb, fc) = (flaky(), flaky(), flaky());
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let start = |id: &'static str, store: &Arc<Flaky>, dir: &Path| {
        let (store, dir) = (Arc::clone(store) as Arc<dyn ObjectStore>, dir.to_owned());
        async move { node_with(id, &dir, &store, idle, "t", test_actor_wasm()).await }
    };
    let a = start("a", &fa, dirs[0].path()).await;
    let b = start("b", &fb, dirs[1].path()).await;
    let c = start("c", &fc, dirs[2].path()).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/fired", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    event_ended(&a, "x").await;

    // The upload must outlive the request, even if a drops its future.
    fa.strand_wal_puts.store(1, Ordering::SeqCst);
    let due = epoch_ms() + 300;
    let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?at={due}"), "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    wait_indexed_at(&shared, due).await;
    eventually("the segment reached the bucket", async || {
        fa.strand_wal_puts.load(Ordering::SeqCst) == 0
    })
    .await;
    fa.down.store(true, Ordering::SeqCst);

    // Only once b or c has retired the stale entry may a's upload land.
    wait_unindexed(&shared, "x", Duration::from_secs(10)).await;
    fa.land_stranded.send_replace(true);
    eventually("the late segment landed", async || {
        fa.stranded_landed.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(fa.stranded_landed.load(Ordering::SeqCst), 1);
    let indexed = !index_entries_for_x(&shared).await.is_empty();

    // A lapsed node lease can give a 503 while ownership settles. A
    // successful read must always name the node that served it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let (gone, last) = loop {
        let r = tokio::time::timeout_at(deadline, poll_get(b.addr, "/actor/t/x/fired"))
            .await
            .expect("timed out reading x's owner through b");
        match (r.status, r.node.as_deref()) {
            (200, Some("b")) => break (&fb, &c),
            (200, Some("c")) => break (&fc, &b),
            _ => {}
        }
        let retry = tokio::time::Instant::now() + Duration::from_millis(100);
        assert!(
            (r.status != 200 || r.node.is_some()) && retry < deadline,
            "unexpected owner {:?}: status {}, head {:?}, body {:?}",
            r.node,
            r.status,
            r.head,
            r.body
        );
        tokio::time::sleep_until(retry).await;
    };
    // Cut the current owner off; the last node restores from the bucket.
    gone.down.store(true, Ordering::SeqCst);
    let last_id = if std::ptr::eq(last, &b) { "b" } else { "c" };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let alarm = loop {
        let r = poll_get(last.addr, "/actor/t/x/alarm").await;
        if r.node.as_deref() == Some(last_id) {
            break r.body.trim().to_owned();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{last_id} never took x over"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(
        alarm == "none" || indexed,
        "the bucket commits alarm {alarm} but the index has no entry for it"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_entry_for_an_actor_the_bucket_never_had_stays_without_creating_it() {
    // An index entry for an actor with nothing in the bucket: its owner
    // listed an alarm its data already held (single-node data) and died
    // before its first upload landed, or that upload is still on its way
    // and will name the entry (ADR 0009). The entry stays: removing it
    // could leave that alarm unlisted. The actor is not created in the
    // bucket either (that would replace the owner's data when it comes
    // back). And the entry is retried with backoff, not on every sweep.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The entry is put under the app's state before any acquisition.
    markers_cleaned(&shared, "default", "default").await;
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let data = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        data.path(),
        &seen_by_a,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let name = "never";
    let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    let entry = test_key(
        Family::Alarms,
        &format!("{:015}/t.t/{hex}/{:020}-ab", epoch_ms() - 10_000, 1),
    );
    {
        use object_store::ObjectStoreExt as _;
        shared
            .put(
                &object_store::path::Path::from(entry),
                object_store::PutPayload::new(),
            )
            .await
            .unwrap();
    }
    // After the first delivery the node lets the actor's lease go at once
    // (expiry 0), though its idle timeout is 30 s: holding it would route
    // client requests there, and the first would create the actor empty.
    // Wait for the first delivery's owner record (a loaded runner can take
    // longer than one sweep), then for its lease to be let go.
    let started = std::time::Instant::now();
    loop {
        if let Some((None, _)) = owner_record(&shared, name).await {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "no released owner record after the first delivery"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Sweeps run every 200 ms here: delivered on each, the lease would be
    // taken again dozens of times in 8 s; with the retry 5 min out
    // (`retry_max`), not at all after the first delivery.
    let before = flaky.lease_gets.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(8)).await;
    let reads = flaky.lease_gets.load(Ordering::SeqCst) - before;
    assert_eq!(
        index_entries_for(&shared, name).await.len(),
        1,
        "the entry was removed while the bucket had nothing for the actor"
    );
    assert!(
        actor_keys(&shared, name).await.is_empty(),
        "the actor was created in the bucket"
    );
    assert!(
        reads <= 12,
        "delivered on every sweep: {reads} lease reads in 8 s"
    );
    drop(a);
}

/// PUTs and DELETEs a node sends its bucket, by kind of key.
#[derive(Debug, Default)]
struct Writes {
    /// Alarm index entries (`alarms/`).
    entry_puts: std::sync::atomic::AtomicU32,
    entry_deletes: std::sync::atomic::AtomicU32,
    /// History segments (`/wal/`).
    segment_puts: std::sync::atomic::AtomicU32,
}

impl Writes {
    fn now(&self) -> (u32, u32, u32) {
        (
            self.segment_puts.load(Ordering::SeqCst),
            self.entry_puts.load(Ordering::SeqCst),
            self.entry_deletes.load(Ordering::SeqCst),
        )
    }
}

/// A bucket that counts the writes [`Writes`] names and passes every
/// request on.
#[derive(Debug)]
struct CountsWrites {
    inner: Arc<dyn ObjectStore>,
    writes: Arc<Writes>,
}

impl CountsWrites {
    fn put(&self, key: &str) {
        if key.contains("/alarms/") {
            self.writes.entry_puts.fetch_add(1, Ordering::SeqCst);
        } else if key.contains("/wal/") {
            self.writes.segment_puts.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl std::fmt::Display for CountsWrites {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountsWrites({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountsWrites {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.put(location.as_ref());
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.put(location.as_ref());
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
        use futures_util::StreamExt as _;
        let writes = Arc::clone(&self.writes);
        let counted = locations
            .map(move |location| {
                if let Ok(path) = &location
                    && path.as_ref().contains("/alarms/")
                {
                    writes.entry_deletes.fetch_add(1, Ordering::SeqCst);
                }
                location
            })
            .boxed();
        self.inner.delete_stream(counted)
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
        self.put(to.as_ref());
        self.inner.copy_opts(from, to, options).await
    }
}

/// An actor that re-arms a little later at every event, as a room's round
/// does (ADR 0009, amendment of 2026-12-18), strict or batched. Returns
/// (events, segment PUTs, entry PUTs, entry DELETEs) counted after the
/// first event, which writes the entry.
async fn rearming_every_event(batched: bool) -> (u32, u32, u32, u32) {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writes = Arc::new(Writes::default());
    let counted: Arc<dyn ObjectStore> = Arc::new(CountsWrites {
        inner: Arc::clone(&shared),
        writes: Arc::clone(&writes),
    });
    let data = tempfile::tempdir().unwrap();
    // A sweep period of 10 s and an overdue age above it (a lease of 10 s
    // plus grace), as at the defaults: an entry may be kept for 10 s.
    let a = node_configured(
        "a",
        data.path(),
        &counted,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            if batched {
                c.batched.insert("t".into());
            }
            let cluster = c.cluster.as_mut().unwrap();
            cluster.lease = LeaseConfig::new(10_000, 200, 200, 100).unwrap();
            cluster.alarm_sweep = Duration::from_secs(10);
        },
    )
    .await;
    settle().await;
    let name = if batched { "round-batched" } else { "round" };
    let path = format!("/actor/t/{name}/alarm?in=60000");
    let r = send(a.addr, "POST", &path, "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // Take the baseline only after the first index entry and segment.
    event_ended(&a, name).await;
    eventually("the first round reached the bucket", async || {
        writes.now().0 > 0 && !index_entries_for(&shared, name).await.is_empty()
    })
    .await;
    let before = writes.now();
    // Then rounds, each re-arming 60 s from now: a little later each time.
    let events = 20;
    let started = std::time::Instant::now();
    for _ in 0..events {
        let r = send(a.addr, "POST", &path, "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        // A segment per round, as a room's rounds apart.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "the rounds took longer than the sweep period: {:?}",
        started.elapsed()
    );
    event_ended(&a, name).await;
    drop(a);
    after_stopped(data.path()).await;
    let after = writes.now();
    assert_eq!(
        index_entries_for(&shared, name).await.len(),
        1,
        "one entry lists the alarm"
    );
    (
        events,
        after.0 - before.0,
        after.1 - before.1,
        after.2 - before.2,
    )
}

/// An actor whose every event moves its alarm a little later, as a room
/// that re-arms at each round: its index entry, written at the first
/// event, is kept while the alarm stays within the sweep period of it, so
/// each round uploads its segment and nothing else. Before the rule (ADR
/// 0009, amendment of 2026-12-18) each round also put a new entry and
/// deleted the one it replaced: two PUTs and a DELETE per segment.
#[tokio::test(flavor = "multi_thread")]
async fn a_round_that_rearms_a_little_later_keeps_its_entry() {
    let mut runs = Vec::new();
    for batched in [false, true] {
        let (events, segments, entry_puts, entry_deletes) = rearming_every_event(batched).await;
        eprintln!(
            "re-arming at every event ({}): {events} events, {segments} segment PUTs, \
             {entry_puts} entry PUTs, {entry_deletes} entry DELETEs",
            if batched { "batched" } else { "strict" }
        );
        runs.push((events, segments, entry_puts, entry_deletes));
    }
    for (events, segments, entry_puts, entry_deletes) in runs {
        assert!(
            segments >= events / 2,
            "most rounds upload a segment: {segments} for {events} events"
        );
        assert_eq!(
            (entry_puts, entry_deletes),
            (0, 0),
            "the entry was rewritten while the alarm moved later within the sweep period \
             ({segments} segment PUTs)"
        );
    }
}

/// The due time of an index entry, from its full key
/// (`…/alarms/<at, 15 digits>/…`).
fn entry_due(key: &str) -> u128 {
    let (_, rest) = key.split_once("/alarms/").unwrap();
    rest.split('/').next().unwrap().parse().unwrap()
}

/// The due times of `t/<name>`'s index entries, sorted.
async fn entry_dues(store: &Arc<dyn ObjectStore>, name: &str) -> Vec<u128> {
    let mut dues: Vec<u128> = index_entries_for(store, name)
        .await
        .iter()
        .map(|k| entry_due(k))
        .collect();
    dues.sort_unstable();
    dues
}

/// Polls until `t/<name>`'s index entries are due at `want`, for at most
/// 3 s (index updates follow the response, like replication).
async fn wait_dues(store: &Arc<dyn ObjectStore>, name: &str, want: &[u128]) {
    let started = std::time::Instant::now();
    loop {
        let dues = entry_dues(store, name).await;
        if dues == want {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "entries due at {dues:?}, expected {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A sweep period of 1 s with the tests' 1.2 s overdue age: a window of
/// 1 s (ADR 0009, amendment of 2026-12-18).
fn one_second_window(c: &mut ActorConfig) {
    c.cluster.as_mut().unwrap().alarm_sweep = Duration::from_secs(1);
}

/// An alarm moved a little later keeps its earlier entry (ADR 0009,
/// amendment of 2026-12-18); when its owner is then cut off, the other
/// node's sweep finds that entry, delivers the alarm once (due by then),
/// and no entry is left.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_earlier_entry_still_brings_the_alarm_to_another_node() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_a: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let wall = Duration::from_secs(30);
    let a = node_configured(
        "a",
        da.path(),
        &seen_by_a,
        idle,
        &["t"],
        test_actor_wasm(),
        wall,
        "",
        one_second_window,
    )
    .await;
    let b = node_configured(
        "b",
        db.path(),
        &shared,
        idle,
        &["t"],
        test_actor_wasm(),
        wall,
        "",
        one_second_window,
    )
    .await;
    settle().await;

    // Only the successor may deliver, even if the cut comes late.
    a.service.hold_alarms_for_tests(true);
    let name = "kept";
    let first = epoch_ms() + 1_500;
    let second = first + 300;
    for at in [first, second] {
        let r = send(
            a.addr,
            "POST",
            &format!("/actor/t/{name}/alarm?at={at}"),
            "",
        )
        .await;
        assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));
    }
    // Moved 300 ms later, within the 1 s window: the first entry stays.
    event_ended(&a, name).await;
    assert_eq!(entry_dues(&shared, name).await, vec![first]);
    down.store(true, Ordering::SeqCst);

    // a is gone: b's sweep lists the entry once it is overdue (1.2 s after
    // its time), when the alarm, 300 ms after it, is due. It runs once and
    // the entry goes.
    wait_delivered(&shared, &[name]).await;
    let r = send(b.addr, "GET", &format!("/actor/t/{name}/fired"), "").await;
    assert_eq!(r.node.as_deref(), Some("b"), "b took the actor over");
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "the alarm fired once on b"
    );
    wait_unindexed(&shared, name, Duration::from_secs(5)).await;
    a.service.hold_alarms_for_tests(false);
    drop(a);
}

/// The window's edge on the real code: with a window of 1 s, an alarm
/// moved 999 ms later than its entry keeps it, also through mid-event
/// uploads (`exec-durable`, `storage.flush`) that leave it alone; moved
/// 1,000 ms later it gets a new entry, and moved earlier always does.
/// Strict and batched (each upload path of `host.rs`).
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_keeps_its_entry_up_to_the_window_and_not_at_it() {
    for batched in [false, true] {
        window_edge(batched).await;
    }
}

async fn window_edge(batched: bool) {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        data.path(),
        &shared,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            one_second_window(c);
            if batched {
                c.batched.insert("t".into());
            }
        },
    )
    .await;
    settle().await;
    let name = if batched { "edge-batched" } else { "edge" };
    let post = |path: String| async move {
        let r = send(a.addr, "POST", &format!("/actor/t/{name}{path}"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        r.body
    };
    // Far out, so nothing fires during the test.
    let e = epoch_ms() + 600_000;
    post(format!("/alarm?at={e}")).await;
    wait_dues(&shared, name, &[e]).await;
    post(format!("/alarm?at={}", e + 999)).await;
    // Mid-event uploads that leave the alarm alone keep the entry too.
    post("/durable".into()).await;
    let flushed = post("/flush?n=1".into()).await;
    assert!(flushed.starts_with("ok"), "{flushed}");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        entry_dues(&shared, name).await,
        vec![e],
        "kept at 999 ms (batched: {batched})"
    );
    post(format!("/alarm?at={}", e + 1_000)).await;
    wait_dues(&shared, name, &[e + 1_000]).await;
    post(format!("/alarm?at={}", e + 999)).await;
    wait_dues(&shared, name, &[e + 999]).await;
    drop(a);
}

/// The early delivery on one node (ADR 0009, amendment of 2026-12-18): the
/// timer hands a delivery for the entry's time to the mailbox while an
/// event, still running, moves the alarm a little later (kept entry). The
/// delivery then finds the alarm not due, runs nothing, and writes the
/// entry at the alarm's own time; the alarm fires once, at that time.
#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_that_finds_a_kept_entry_early_writes_the_true_one() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    // Keep the later alarm within the window even on a delayed delivery.
    let a = node_configured(
        "a",
        data.path(),
        &shared,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            let cluster = c.cluster.as_mut().unwrap();
            cluster.lease = LeaseConfig::new(15_000, 200, 200, 100).unwrap();
            cluster.alarm_sweep = Duration::from_secs(15);
        },
    )
    .await;
    settle().await;
    let name = "early";
    a.service.hold_alarms_for_tests(true);
    let e = epoch_ms() + 1_500;
    let r = send(a.addr, "POST", &format!("/actor/t/{name}/alarm?at={e}"), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    wait_dues(&shared, name, &[e]).await;
    // The old delivery is in flight when the event moves the alarm.
    eventually("the first delivery is held", async || {
        a.service.alarm_held_for_tests()
    })
    .await;
    let later = 8_000;
    let r = send(
        a.addr,
        "POST",
        &format!("/actor/t/{name}/flush?alarm={later}&sleep=1200"),
        "",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.starts_with("ok"), "{}", r.body);
    event_ended(&a, name).await;
    assert_eq!(entry_dues(&shared, name).await, vec![e]);
    // The early delivery must replace the kept entry without running the handler.
    a.service.hold_alarms_for_tests(false);
    let committed: u128 = send(a.addr, "GET", &format!("/actor/t/{name}/alarm"), "")
        .await
        .body
        .trim()
        .parse()
        .unwrap();
    assert!(committed > e + 1_500, "the alarm moved: {committed}");
    wait_dues(&shared, name, &[committed]).await;
    assert!(
        epoch_ms() < committed,
        "the check came after the alarm was due"
    );
    assert_eq!(entry_dues(&shared, name).await, vec![committed]);
    let r = send(a.addr, "GET", &format!("/actor/t/{name}/fired"), "").await;
    assert_eq!(r.body.trim(), "0", "the early delivery ran the handler");
    // At its own time it fires once, and its entry goes.
    wait_unindexed(&shared, name, Duration::from_secs(30)).await;
    let r = send(a.addr, "GET", &format!("/actor/t/{name}/fired"), "").await;
    assert_eq!(r.body.trim(), "1", "the alarm fired once at its time");
    wait_unindexed(&shared, name, Duration::from_secs(5)).await;
    drop(a);
}

/// A node, alone, with actor `t/x` alarmed a day from now.
async fn node_with_an_alarm() -> (Node, Arc<Flaky>, tempfile::TempDir) {
    let flaky = Arc::new(Flaky::new(Arc::new(InMemory::new()), Arc::default()));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let data = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(60);
    let a = node_with("a", data.path(), &store, idle, "t", test_actor_wasm()).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=86400000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let first = alarm_index(&flaky.inner, |keys| keys.len() == 1).await;
    assert_eq!(first.len(), 1, "{first:?}");
    // Answered once the event before it is done: its segment is in the bucket.
    let r = send(a.addr, "GET", "/actor/t/x/plain", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    (a, flaky, data)
}

/// The replaced entry's DELETE does not hold the actor (ADR 0009, amendment
/// of 2026-12-23): while the bucket answers no DELETE, an event that sets the
/// alarm again, a durable write and a flush that do, and the event queued
/// behind each, are all answered. Each entry goes once it does, but the one
/// the actor's state names.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_does_not_wait_for_its_replaced_alarm_entry_to_go() {
    let (a, flaky, _data) = node_with_an_alarm().await;
    flaky.block_alarm_deletes.send_replace(true);
    for (path, hours) in [
        ("alarm?in", 25),
        ("durable?alarm", 26),
        ("flush?n=1&alarm", 27),
    ] {
        let ms = hours * 3_600_000;
        let r = send(a.addr, "POST", &format!("/actor/t/x/{path}={ms}"), "").await;
        assert_eq!(r.status, 200, "{path}: {}", r.body);
        let r = send(a.addr, "GET", "/actor/t/x/plain", "").await;
        assert_eq!(r.status, 200, "{path}: {}", r.body);
    }
    eventually("the three DELETEs are sent", async || {
        flaky.alarm_deletes_sent.load(Ordering::SeqCst) == 3
    })
    .await;
    let entries = index_entries_for_x(&flaky.inner).await;
    assert_eq!(entries.len(), 4, "{entries:?}");
    let named = send(a.addr, "GET", "/actor/t/x/alarm", "").await;
    let named: u64 = named.body.trim().parse().unwrap();
    flaky.block_alarm_deletes.send_replace(false);
    eventually("the three replaced entries went", async || {
        index_entries_for_x(&flaky.inner).await.len() == 1
    })
    .await;
    let left = index_entries_for_x(&flaky.inner).await;
    assert_eq!(entry_due(&left[0]), u128::from(named), "{left:?}");
}

/// A clean stop waits for the DELETEs its actors did not: an entry left
/// would keep its actor from idle expiry until it is due.
#[tokio::test(flavor = "multi_thread")]
async fn a_clean_stop_waits_for_the_replaced_alarm_entries_to_go() {
    let (mut a, flaky, _data) = node_with_an_alarm().await;
    flaky.block_alarm_deletes.send_replace(true);
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=90000000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("the DELETE is sent", async || {
        flaky.alarm_deletes_sent.load(Ordering::SeqCst) == 1
    })
    .await;
    let mut task = a._stop.task.take().unwrap();
    drop(a._stop.stop.take());
    let early = tokio::time::timeout(Duration::from_secs(3), &mut task).await;
    assert!(early.is_err(), "stopped with the DELETE under way");
    flaky.block_alarm_deletes.send_replace(false);
    let stopped = tokio::time::timeout(Duration::from_secs(20), task).await;
    stopped.unwrap().unwrap().unwrap();
    assert_eq!(index_entries_for_x(&flaky.inner).await.len(), 1);
}

/// A DELETE the bucket has not taken when the app stops here ends with the
/// node's lease, though the process goes on (it may serve other apps): a restore
/// of the whole app writes the entry again under the same key.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_alarm_entrys_delete_does_not_outlive_the_nodes_lease() {
    let (a, flaky, _data) = node_with_an_alarm().await;
    let before = index_entries_for_x(&flaky.inner).await;
    flaky.block_alarm_deletes.send_replace(true);
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=90000000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("the DELETE is sent", async || {
        flaky.alarm_deletes_sent.load(Ordering::SeqCst) == 1
    })
    .await;
    // As for a restore's fence.
    a.service.stop_for_deleted_app().await;
    // The restore wrote it again, and the bucket takes DELETEs again.
    assert!(index_entries_for_x(&flaky.inner).await.contains(&before[0]));
    flaky.block_alarm_deletes.send_replace(false);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let left = index_entries_for_x(&flaky.inner).await;
    assert!(left.contains(&before[0]), "deleted late: {left:?}");
}

/// An entry goes only once what replaced it is in the bucket: with the
/// event's segment held, its new entry is listed and the old one stays; a
/// failed upload gives the actor up and leaves both.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_alarm_entry_stays_until_its_segment_is_in_the_bucket() {
    let (a, flaky, _data) = node_with_an_alarm().await;
    let before = index_entries_for_x(&flaky.inner).await;
    flaky.hold_wal_puts.send_replace(true);
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=176400000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("the segment waits at the bucket", async || {
        flaky.held_wal_puts.load(Ordering::SeqCst) > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let held = index_entries_for_x(&flaky.inner).await;
    assert_eq!(held.len(), 2, "{held:?}");
    assert!(held.contains(&before[0]), "removed too early: {held:?}");
    flaky.hold_wal_puts.send_replace(false);
    eventually("the replaced entry went", async || {
        let left = index_entries_for_x(&flaky.inner).await;
        left.len() == 1 && left != before
    })
    .await;
    let before = index_entries_for_x(&flaky.inner).await;

    flaky.fail_wal.store(3, Ordering::SeqCst);
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=266400000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("x was given up", async || {
        flaky.fail_wal.load(Ordering::SeqCst) == 0
            && owner_record(&flaky.inner, "x")
                .await
                .is_some_and(|(holder, _)| holder.is_none())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let left = index_entries_for_x(&flaky.inner).await;
    assert!(left.contains(&before[0]), "the state names it: {left:?}");
}

/// The DELETEs actors do not wait for are bounded: with 64 that the bucket
/// does not answer, the next actor waits for its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_answers_no_delete_slows_actors_down_past_a_bound() {
    let (a, flaky, _data) = node_with_an_alarm().await;
    flaky.block_alarm_deletes.send_replace(true);
    for n in 0..65_u64 {
        let ms = (48 + n) * 3_600_000;
        let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?in={ms}"), "").await;
        assert_eq!(r.status, 200, "{n}: {}", r.body);
    }
    eventually("the 65th DELETE is sent", async || {
        flaky.alarm_deletes_sent.load(Ordering::SeqCst) == 65
    })
    .await;
    let addr = a.addr;
    let mut next =
        tokio::spawn(async move { send(addr, "GET", "/actor/t/x/plain", "").await.status });
    let early = tokio::time::timeout(Duration::from_secs(1), &mut next).await;
    assert!(early.is_err(), "the 65th was not waited for");
    flaky.block_alarm_deletes.send_replace(false);
    assert_eq!(next.await.unwrap(), 200);
    eventually("every replaced entry went", async || {
        index_entries_for_x(&flaky.inner).await.len() == 1
    })
    .await;
}

/// Puts an entry of `class/name`, due ten seconds ago, as a hold at
/// `generation` that was killed before its DELETE left it.
async fn leave_an_entry(store: &Arc<dyn ObjectStore>, name: &str, generation: u64) {
    use object_store::ObjectStoreExt as _;
    let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    let entry = test_key(
        Family::Alarms,
        &format!("{:015}/t.t/{hex}/{generation:020}-ab", epoch_ms() - 10_000),
    );
    store
        .put(
            &object_store::path::Path::from(entry),
            object_store::PutPayload::new(),
        )
        .await
        .unwrap();
}

/// An actor was deleted and its record and history removed since (ADR 0054);
/// an entry of its alarm was left by a node killed before its DELETE. The
/// entry goes, and the record is written once more at most: it used to be
/// delivered again at every longest backoff, for ever, each time a write of
/// the record, which so never grew old enough to be removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_leftover_entry_of_an_erased_actor_goes_with_one_write_of_its_record() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = super::removal::removing("a", data.path(), &store, |config| {
        config.alarm_retry_max = Duration::from_secs(2);
        let cluster = config.cluster.as_mut().unwrap();
        cluster.alarm_leftover_age = Duration::from_millis(500);
        // Several tries apart, as the hours it is in production.
        cluster.ended_record_age = Duration::from_secs(8);
    })
    .await;
    settle().await;
    let call = "/actor/v/maker/call?to=t/erased&path=%2Fdurable";
    let r = send(a.addr, "POST", call, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.body);
    let generation = owner_record(&store, "erased").await.unwrap().1;
    let r = send(a.addr, "POST", "/actor/t/erased/delete-durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let gone = async || {
        super::removal::owners_key(&store, "t", "erased")
            .await
            .is_none()
    };
    super::removal::within("erased", Duration::from_secs(40), gone).await;

    leave_an_entry(&store, "erased", generation).await;
    let mut generations = std::collections::BTreeSet::new();
    let started = std::time::Instant::now();
    while !index_entries_for(&store, "erased").await.is_empty() {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the entry stays; the record was written at {generations:?}"
        );
        if let Some((_, generation)) = owner_record(&store, "erased").await {
            generations.insert(generation);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(generations.len() <= 1, "written again: {generations:?}");
    assert!(actor_keys(&store, "erased").await.is_empty());
    // And the record goes for good.
    super::removal::within("erased again", Duration::from_secs(40), gone).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(gone().await, "written again after its removal");
}

/// Many entries of one actor for one time, each DELETE slow: a delivery
/// removes some, and gives the actor and its slot back before the others, which
/// the next ones remove.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_row_of_leftover_entries_goes_in_several_deliveries() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&shared, "default", "default").await;
    let flaky = Arc::new(Flaky::new(Arc::clone(&shared), Arc::default()));
    flaky.delay_alarm_deletes_ms.store(50, Ordering::SeqCst);
    let seen: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation: 1_000,
        recorded: None,
    };
    let due = epoch_ms() - 10_000;
    for name in ["row", "asked"] {
        let key = object_store::path::Path::from(test_key(Family::Owners, &format!("t/{name}")));
        shared.put(&key, record.encode().into()).await.unwrap();
        let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
        for generation in 1..=120 {
            let entry = format!("{due:015}/t.t/{hex}/{generation:020}-ab");
            let entry = object_store::path::Path::from(test_key(Family::Alarms, &entry));
            let empty = object_store::PutPayload::new();
            shared.put(&entry, empty).await.unwrap();
        }
    }
    let data = tempfile::tempdir().unwrap();
    let a = sweeping("a", data.path(), &seen).await;
    let left = async |name| index_entries_for(&shared, name).await.len();
    super::removal::within("the first go", Duration::from_secs(20), async || {
        left("asked").await < 120
    })
    .await;
    // Whoever asks for the actor waits for one delivery's share, not for all.
    let asked = std::time::Instant::now();
    let r = send(a.addr, "GET", "/actor/t/asked/fired", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "0"));
    let waited = asked.elapsed();
    assert!(waited < Duration::from_secs(4), "waited {waited:?}");
    super::removal::within("all go", Duration::from_secs(60), async || {
        left("row").await + left("asked").await == 0
    })
    .await;
    assert!(actor_keys(&shared, "row").await.is_empty());
}

/// The same entry while a first upload of its hold may still be on its way:
/// it stays, however often it is tried, and no try writes the record.
#[tokio::test(flavor = "multi_thread")]
async fn an_entry_stays_while_a_first_upload_may_still_land() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&store, "default", "default").await;
    let data = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        data.path(),
        &store,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config: &mut ActorConfig| {
            config.alarm_retry_max = Duration::from_millis(500);
            config.cluster.as_mut().unwrap().alarm_leftover_age = Duration::from_secs(6);
        },
    )
    .await;
    settle().await;
    leave_an_entry(&store, "coming", 1).await;
    super::removal::within("the first try", Duration::from_secs(15), async || {
        matches!(owner_record(&store, "coming").await, Some((None, _)))
    })
    .await;
    let written = owner_record(&store, "coming").await;
    let released = std::time::Instant::now();
    while released.elapsed() < Duration::from_secs(4) {
        assert_eq!(index_entries_for(&store, "coming").await.len(), 1);
        assert_eq!(owner_record(&store, "coming").await, written);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    super::removal::within("the entry goes", Duration::from_secs(20), async || {
        index_entries_for(&store, "coming").await.is_empty()
    })
    .await;
    assert_eq!(owner_record(&store, "coming").await, written);
    assert!(actor_keys(&store, "coming").await.is_empty());
    drop(a);
}

/// A node of its own for these tests, on `store`: leftovers go at once, and a
/// swept alarm is tried again after half a second.
async fn sweeping(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config: &mut ActorConfig| {
            config.alarm_retry_max = Duration::from_millis(500);
            config.cluster.as_mut().unwrap().alarm_leftover_age = Duration::ZERO;
        },
    )
    .await
}

/// An actor that sleeps in the bucket, its record naming nobody, its node
/// gone: its history is a doubt, and another node delivers its alarm.
#[tokio::test(flavor = "multi_thread")]
async fn a_sleeping_actors_alarm_fires_though_its_record_names_nobody() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(Arc::clone(&shared), Arc::default()));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_millis(300);
    let a = node_with("a", dirs.0.path(), &seen_by_a, idle, "t", test_actor_wasm()).await;
    let b = sweeping("b", dirs.1.path(), &shared).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/asleep/alarm?in=4000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("a let go of it", async || {
        matches!(owner_record(&shared, "asleep").await, Some((None, _)))
    })
    .await;
    flaky.down.store(true, Ordering::SeqCst);
    wait_delivered(&shared, &["asleep"]).await;
    let r = send(b.addr, "GET", "/actor/t/asleep/fired", "").await;
    assert_eq!((r.node.as_deref(), r.body.trim()), (Some("b"), "1"));
    drop(a);
}

/// An actor whose only data is on this node's disk, from before it joined the
/// cluster: that is a doubt, and the swept entry takes the actor, whose data
/// is then in the bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_swept_entry_takes_an_actor_whose_data_only_this_node_has() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    {
        let own = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let alone = node_configured(
            "alone",
            data.path(),
            &own,
            Duration::from_secs(30),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| config.cluster = None,
        )
        .await;
        let r = send(alone.addr, "POST", "/actor/t/mine/alarm?in=86400000", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        stop_listening(alone).await;
    }
    joined_before_0_19(data.path());
    markers_cleaned(&store, "default", "default").await;
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation: 3,
        recorded: None,
    };
    let key = object_store::path::Path::from(test_key(Family::Owners, "t/mine"));
    store.put(&key, record.encode().into()).await.unwrap();
    leave_an_entry(&store, "mine", 1).await;
    let a = sweeping("a", data.path(), &store).await;
    super::removal::within(
        "its data is in the bucket",
        Duration::from_secs(20),
        async || !actor_keys(&store, "mine").await.is_empty(),
    )
    .await;
    drop(a);
}

/// A record that names nobody but points at a witness: that node may have the
/// only copy of what the actor wrote, its alarm included. The entry stays.
#[tokio::test(flavor = "multi_thread")]
async fn an_entry_stays_while_a_witness_may_hold_what_the_bucket_lacks() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&store, "default", "default").await;
    let data = tempfile::tempdir().unwrap();
    let a = sweeping("a", data.path(), &store).await;
    settle().await;
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation: 3,
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("w").unwrap(),
                store: StoreId([7; 16]),
                generation: 3,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    let key = object_store::path::Path::from(test_key(Family::Owners, "t/witnessed"));
    store.put(&key, record.encode().into()).await.unwrap();
    leave_an_entry(&store, "witnessed", 1).await;
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(6) {
        assert_eq!(index_entries_for(&store, "witnessed").await.len(), 1);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(a);
}

/// A first upload that lands late, after several tries of its entry by
/// another node, which found nothing: the entry is there, and the alarm fires.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_whose_first_upload_lands_after_several_tries_fires() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(Arc::clone(&shared), Arc::default()));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_millis(300);
    let a = node_with("a", dirs.0.path(), &seen_by_a, idle, "t", test_actor_wasm()).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/late/alarm?in=3000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("a let go of it", async || {
        matches!(owner_record(&shared, "late").await, Some((None, _)))
    })
    .await;
    flaky.down.store(true, Ordering::SeqCst);
    // Its uploads, not there yet: what version 1 of the record says too.
    let mut uploads = Vec::new();
    for key in actor_keys(&shared, "late").await {
        let key = object_store::path::Path::from(key);
        let body = shared.get(&key).await.unwrap().bytes().await.unwrap();
        shared.delete(&key).await.unwrap();
        uploads.push((key, body));
    }
    assert!(!uploads.is_empty());
    let (_, generation) = owner_record(&shared, "late").await.unwrap();
    let record = wasmkeep_cluster::node_lease::OwnerRecord {
        holder: None,
        generation,
        recorded: None,
    };
    let key = object_store::path::Path::from(test_key(Family::Owners, "t/late"));
    shared.put(&key, record.encode().into()).await.unwrap();

    let b = node_configured(
        "b",
        dirs.1.path(),
        &shared,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config: &mut ActorConfig| {
            config.alarm_retry_max = Duration::from_millis(500);
            config.cluster.as_mut().unwrap().alarm_leftover_age = Duration::from_secs(60);
        },
    )
    .await;
    // Due, and tried for a while.
    settle().await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(index_entries_for(&shared, "late").await.len(), 1);
    assert_eq!(
        owner_record(&shared, "late").await,
        Some((None, generation)),
        "a try wrote the record"
    );
    for (key, body) in uploads {
        shared.put(&key, body.into()).await.unwrap();
    }
    wait_delivered(&shared, &["late"]).await;
    let r = send(b.addr, "GET", "/actor/t/late/fired", "").await;
    assert_eq!((r.node.as_deref(), r.body.trim()), (Some("b"), "1"));
    drop(a);
}

/// The class `t` for a deploy: the test actor, or other bytes of it, for which `on-init` runs
/// again. Compiled before the alarm is set, which on a busy machine is due sooner than that.
fn test_actor_class(
    node: &Node,
    other: bool,
) -> [(String, wasmtime::component::Component, Vec<u8>); 1] {
    let mut wasm = test_actor_wasm().to_vec();
    if other {
        // A custom section, `x`.
        wasm.extend([0, 2, 1, b'x']);
    }
    let component = node.service.runtime().compile(&wasm).unwrap();
    [("t".into(), component, wasm)]
}

/// Deploys the test actor as `seq`; `fails`: other bytes of it, whose `on-init` fails.
fn deploy_test_actor(node: &Node, seq: u64, fails: bool) {
    deploy_class(node, seq, &test_actor_class(node, fails), fails);
}

fn deploy_class(
    node: &Node,
    seq: u64,
    class: &[(String, wasmtime::component::Component, Vec<u8>)],
    fails: bool,
) {
    let values = if fails { "INIT_FAILS=1" } else { "" };
    let values = wasmkeep_server::env::parse(values).unwrap();
    node.service
        .apply_version(
            seq,
            class,
            &wasmkeep_server::AccessRules::default(),
            &std::collections::BTreeMap::from([("t".to_owned(), values)]),
        )
        .unwrap();
}

/// A node with an actor `x` whose alarm is due 300 ms later, and a class deployed over it that
/// cannot start. Each upload takes 50 ms: so long is the failed start's event under way after
/// it has told the timer of the alarm.
async fn an_alarm_of_a_class_that_cannot_start(
    dir: &Path,
    adjust: impl FnOnce(&mut ActorConfig),
) -> (Node, u64) {
    let flaky = Arc::new(Flaky::new(
        Arc::new(InMemory::new()),
        Arc::new(AtomicBool::new(false)),
    ));
    let store = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let long = Duration::from_secs(30);
    let wasm = test_actor_wasm();
    let a = node_configured("a", dir, &store, long, &["t"], wasm, long, "", adjust).await;
    settle().await;
    flaky.delay_wal_ms.store(50, Ordering::SeqCst);
    let broken = test_actor_class(&a, true);
    a.service.hold_alarms_for_tests(true);
    let due = now_ms() + 300;
    let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?at={due}"), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    deploy_class(&a, 2, &broken, true);
    a.service.hold_alarms_after_for_tests(due);
    (a, due)
}

/// A failed start changes the timer but leaves the alarm in SQLite alone.
/// Asking the guest for its status here would itself try to start it.
async fn retry_after(node: &Node, before: u64) -> u64 {
    let mut due = 0;
    eventually("a later retry of t/x", async || {
        due = node
            .service
            .alarm_time_for_tests("t", "x")
            .await
            .unwrap_or(0);
        due > before
    })
    .await;
    due
}

async fn delivered(node: &Node) {
    eventually("the alarm of t/x has ended", async || {
        node.service.alarm_time_for_tests("t", "x").await.is_none()
    })
    .await;
}

/// How often `on-init` ran for `x`, once its class starts again.
async fn inits(node: &Node) -> u32 {
    let r = send(node.addr, "GET", "/actor/t/x/inits", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    r.body.trim().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_of_an_actor_that_cannot_start_waits_its_pause() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut due) = an_alarm_of_a_class_that_cannot_start(dir.path(), |_| {}).await;
    let (broken, mended) = (test_actor_class(&a, true), test_actor_class(&a, false));
    // Each failed start registers its own pause, measured from when it
    // actually ran. A slow delivery can only move the next time later.
    for pause in [1_000, 2_000, 4_000] {
        a.service.hold_alarms_after_for_tests(due);
        let retry = retry_after(&a, due).await;
        assert!(
            retry >= due + pause,
            "retry at {retry}, due {due}, pause {pause}"
        );
        due = retry;
    }
    // A deploy makes it try again, without resetting the failure count.
    let again = now_ms();
    deploy_class(&a, 3, &broken, true);
    a.service.hold_alarms_after_for_tests(due);
    let retry = retry_after(&a, due).await;
    assert!(
        retry >= again + 8_000,
        "retry at {retry}, deployed at {again}"
    );
    deploy_class(&a, 4, &mended, false);
    a.service.hold_alarms_for_tests(false);
    delivered(&a).await;
    // The first start, three failures, then one more under deploy 3.
    assert_eq!(inits(&a).await, 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_that_mends_a_class_delivers_its_waiting_alarms_soon() {
    let dir = tempfile::tempdir().unwrap();
    let minute = |config: &mut ActorConfig| config.alarm_retry_initial = Duration::from_secs(60);
    let (a, due) = an_alarm_of_a_class_that_cannot_start(dir.path(), minute).await;
    let retry = retry_after(&a, due).await;
    // A request finds the class broken too, and does not bring the alarm forward.
    let r = send(a.addr, "GET", "/actor/t/x/inits", "").await;
    assert_eq!(r.status, 500, "{}", r.body);
    event_ended(&a, "x").await;
    assert_eq!(a.service.alarm_time_for_tests("t", "x").await, Some(retry));
    // Other code alone, as `wasmkeep dev` puts it in: tried soon, and broken still.
    let mut wasm = test_actor_wasm().to_vec();
    wasm.extend([0, 2, 1, b'y']);
    let component = a.service.runtime().compile(&wasm).unwrap();
    a.service.replace_class("t", &component, &wasm).unwrap();
    a.service.hold_alarms_for_tests(false);
    retry_after(&a, retry).await;
    deploy_test_actor(&a, 3, false);
    delivered(&a).await;
    // Read before anything that this request does could deliver it.
    let r = send(a.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "not delivered");
    // The first start, a try of the alarm, the request, and a try with the other code.
    assert_eq!(inits(&a).await, 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_secret_delivers_the_alarms_that_waited_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = node_with(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    let class = test_actor_class(&a, false);
    a.service.hold_alarms_for_tests(true);
    let due = now_ms() + 300;
    let r = send(a.addr, "POST", &format!("/actor/t/x/alarm?at={due}"), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // The class needs a value that nobody has set: not run, and tried again after 5 minutes.
    let needs = std::collections::BTreeSet::from(["TOKEN".to_owned()]);
    a.service
        .apply_version_with(
            2,
            &class,
            &wasmkeep_server::AccessRules::default(),
            &std::collections::BTreeMap::new(),
            &std::collections::BTreeMap::from([("t".to_owned(), needs)]),
        )
        .unwrap();
    a.service.hold_alarms_for_tests(false);
    retry_after(&a, due).await;
    let r = send(a.addr, "GET", "/actor/t/x/fired", "").await;
    assert_ne!(r.status, 200, "the class ran without its value");
    let mut secrets = wasmkeep_server::secrets::SecretSet::default();
    secrets.set("t", "TOKEN", "x").unwrap();
    a.service.apply_secrets(secrets);
    delivered(&a).await;
    // Read before anything that this request does could deliver it.
    let r = send(a.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "not delivered");
}
