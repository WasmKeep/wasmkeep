//! Actors that end (ADR 0028): the operator delete (`wasmkeep actor
//! delete`, a request under the app's `deletes/`) and the durable delete
//! (`storage.delete-self-durable`).

use super::*;

/// Asks for actor `t/<name>` to be deleted, as `wasmkeep actor delete`
/// does: the request's key.
async fn request_delete(store: &Arc<dyn ObjectStore>, name: &str) -> object_store::path::Path {
    request_delete_of(store, "t", name).await
}

async fn exists(store: &Arc<dyn ObjectStore>, key: &object_store::path::Path) -> bool {
    use object_store::ObjectStoreExt as _;
    match store.head(key).await {
        Ok(_) => true,
        Err(object_store::Error::NotFound { .. }) => false,
        Err(e) => panic!("{e}"),
    }
}

/// Waits (up to `within`) until the request at `key` is done: its key gone,
/// its outcome `.done` written beside it.
pub(super) async fn done_within(
    store: &Arc<dyn ObjectStore>,
    key: &object_store::path::Path,
    within: Duration,
) {
    ended_within(store, key, ".done", within).await;
}

/// Waits (up to `within`) until the request at `key` is gone, its outcome
/// `outcome` beside it.
async fn ended_within(
    store: &Arc<dyn ObjectStore>,
    key: &object_store::path::Path,
    outcome: &str,
    within: Duration,
) {
    let started = std::time::Instant::now();
    while exists(store, key).await {
        assert!(
            started.elapsed() < within,
            "the delete request is still there after {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let written = object_store::path::Path::from(format!("{key}{outcome}"));
    assert!(
        exists(store, &written).await,
        "no outcome {outcome} for {key}"
    );
}

/// `n` durable increments of actor `t/<name>` on the node at `addr`.
pub(super) async fn write(addr: SocketAddr, name: &str, n: u32) {
    for i in 1..=n {
        let r = send(addr, "POST", &format!("/actor/t/{name}/durable"), "").await;
        assert_eq!((r.status, r.body.trim()), (200, i.to_string().as_str()));
    }
}

/// What actor `t/<name>` reads as on the node at `addr` (its `durable`
/// counter), once it answers.
pub(super) async fn read(addr: SocketAddr, name: &str) -> String {
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(addr, &format!("/actor/t/{name}/durable")).await;
        if r.status == 200 {
            return r.body.trim().to_owned();
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{} {}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn two_nodes(idle: Duration) -> (Arc<dyn ObjectStore>, Node, Node, [tempfile::TempDir; 2]) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let a = node_with("a", dirs[0].path(), &store, idle, "t", test_actor_wasm()).await;
    let b = node_with("b", dirs[1].path(), &store, idle, "t", test_actor_wasm()).await;
    settle().await;
    (store, a, b, dirs)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_delete_of_a_resident_actor_is_done_once_recorded() {
    let (store, a, b, _dirs) = two_nodes(Duration::from_secs(30)).await;
    write(a.addr, "res", 3).await;
    assert_eq!(a.service.resident(), 1);
    let key = request_delete(&store, "res").await;
    done_within(&store, &key, Duration::from_secs(10)).await;
    // Its history is erased down to the reset and the snapshot at it, and
    // before the request is done: the operator delete erases before its
    // job returns. Only uploads after the reset may follow it, such as
    // the fence of a node that read the same request before it was done,
    // took the actor once it was released and found the delete already
    // carried out (ADR 0007). At most one snapshot above the reset's, at
    // one of those uploads: an idle snapshot (ADR 0042, section 2), which a
    // hold takes only after a guest event ran under it, so not a fence's
    // job alone.
    let (mut snapshots, segments) = history_of(&store, "res").await;
    snapshots.sort_unstable();
    let (&reset, above) = snapshots
        .split_first()
        .unwrap_or_else(|| panic!("no snapshot at the reset: {segments:?}"));
    assert_eq!(
        segments.iter().min(),
        Some(&reset),
        "the lowest snapshot is not at the reset: {snapshots:?} {segments:?}"
    );
    assert!(
        above.len() <= 1 && above.iter().all(|t| *t > reset && segments.contains(t)),
        "snapshots above the reset not at one listed upload: {snapshots:?} {segments:?}"
    );
    assert!(
        segments.contains(&reset) && segments.iter().all(|&txid| txid >= reset),
        "history below the reset {reset} left: {segments:?}"
    );
    // Done means recorded: whichever node runs it next restores it empty.
    assert_eq!(read(b.addr, "res").await, "0", "the deleted data came back");
    assert_eq!(read(a.addr, "res").await, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_delete_of_a_hibernated_actor() {
    let (store, a, b, _dirs) = two_nodes(Duration::from_millis(300)).await;
    write(a.addr, "hib", 2).await;
    eventually("hibernated", async || a.service.resident() == 0).await;
    let key = request_delete(&store, "hib").await;
    done_within(&store, &key, Duration::from_secs(10)).await;
    assert_eq!(read(b.addr, "hib").await, "0", "the deleted data came back");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_delete_of_an_actor_whose_node_died() {
    // a holds the actor, then loses the bucket for good: b deletes it once
    // the record a left is free (ADR 0020: ttl plus grace), no fence
    // needed.
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    write(p.a.addr, "x", 3).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    p.flaky.down.store(true, Ordering::SeqCst);
    let shared = Arc::clone(&p.flaky.inner);
    let key = request_delete(&shared, "x").await;
    done_within(&shared, &key, Duration::from_secs(20)).await;
    assert_eq!(read(p.b.addr, "x").await, "0", "the deleted data came back");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_delete_clears_the_alarm() {
    let (store, a, b, _dirs) = two_nodes(Duration::from_secs(30)).await;
    write(a.addr, "alarmed", 1).await;
    let r = send(a.addr, "POST", "/actor/t/alarmed/alarm?in=2500", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("the alarm indexed", async || {
        !index_entries_for(&store, "alarmed").await.is_empty()
    })
    .await;
    let key = request_delete(&store, "alarmed").await;
    done_within(&store, &key, Duration::from_secs(10)).await;
    wait_unindexed(&store, "alarmed", Duration::from_secs(5)).await;
    // Past the time it was due: nothing fired, nothing pending.
    tokio::time::sleep(Duration::from_secs(3)).await;
    for node in [&a, &b] {
        let r = send_reachable(node.addr, "GET", "/actor/t/alarmed/alarm", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "none"));
        let r = send_reachable(node.addr, "GET", "/actor/t/alarmed/fired", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "0"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_request_left_behind_is_not_carried_out_twice() {
    // The request's key cannot be deleted: every pass lists it again. Data
    // written after the delete was carried out must stay.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let d = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        d.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    write(a.addr, "again", 3).await;
    flaky.fail_request_deletes.store(true, Ordering::SeqCst);
    let key = request_delete(&shared, "again").await;
    eventually("deleted", async || read(a.addr, "again").await == "0").await;
    // Written after the delete, and a socket opened to the new actor: the
    // request, still listed, must take neither.
    write(a.addr, "again", 2).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/again", a.addr))
        .await
        .unwrap();
    {
        use futures_util::StreamExt as _;
        let open = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
        assert!(open.is_err(), "the new actor's socket was closed: {open:?}");
    }
    assert!(exists(&shared, &key).await, "the key was deleted after all");
    assert_eq!(read(a.addr, "again").await, "2", "deleted twice");
    // Hibernated and restored: the same.
    drop(a);
    let d2 = tempfile::tempdir().unwrap();
    let b = node_with(
        "b",
        d2.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(read(b.addr, "again").await, "2", "deleted twice");
    flaky.fail_request_deletes.store(false, Ordering::SeqCst);
    done_within(&shared, &key, Duration::from_secs(10)).await;
    assert_eq!(read(b.addr, "again").await, "2", "deleted twice");
}

/// A request carried out whose outcome was never written (its carrier's
/// PUT failed, then the carrier stopped) is still pending: the node that
/// finds it carried out fences and writes the outcome, and never deletes
/// the request without one (ADR 0054, amendment 17).
#[tokio::test(flavor = "multi_thread")]
async fn a_request_carried_out_without_its_outcome_is_ended_with_one() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_with(
        "a",
        da.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    write(a.addr, "unended", 2).await;
    let key = wasmkeep_cluster::control::checked_delete_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        "t",
        "unended",
        &wasmkeep_cluster::control::new_ordered_request_id(),
    )
    .unwrap();
    *flaky.fail_puts_of.lock().unwrap() = Some(format!("{key}.done"));
    let key = object_store::path::Path::from(key);
    shared.put(&key, Vec::new().into()).await.unwrap();
    announce_intent(&shared).await;
    wait_delete_recorded(&shared, "unended").await;
    // The carrier's outcome cannot land; it stops with the request pending.
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(a);
    *flaky.fail_puts_of.lock().unwrap() = None;
    assert!(
        exists(&shared, &key).await,
        "the request went without an outcome"
    );
    let _b = node_with(
        "b",
        db.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    ended_within(&shared, &key, ".done", Duration::from_secs(30)).await;
}

/// A delete is carried out, and nobody can say so; the client that asked for it had no
/// answer and writes the request again, which gives it a later time. It is the same
/// request: the actor that was created since stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_whose_request_is_written_again_is_carried_out_once() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let flaky = Arc::new(Flaky::new(Arc::clone(&shared), down));
    let seen: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    settle().await;
    write(a.addr, "again", 2).await;
    let key = wasmkeep_cluster::control::checked_delete_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        "t",
        "again",
        &wasmkeep_cluster::control::new_ordered_request_id(),
    )
    .unwrap();
    *flaky.fail_puts_of.lock().unwrap() = Some(format!("{key}.done"));
    let key = object_store::path::Path::from(key);
    shared.put(&key, Vec::new().into()).await.unwrap();
    announce_intent(&shared).await;
    wait_delete_recorded(&shared, "again").await;
    // Its next life.
    write(a.addr, "again", 1).await;
    shared.put(&key, Vec::new().into()).await.unwrap();
    announce_intent(&shared).await;
    // Time for a pass that finds it, then for one that can say how it ended.
    tokio::time::sleep(Duration::from_secs(2)).await;
    *flaky.fail_puts_of.lock().unwrap() = None;
    ended_within(&shared, &key, ".done", Duration::from_secs(30)).await;
    assert_eq!(read(a.addr, "again").await, "1", "deleted again");
}

/// A request that has ended, still in the nodes' copies or left in the bucket:
/// for an actor nobody holds, its outcome is found before the actor is taken,
/// and nobody takes it.
#[tokio::test(flavor = "multi_thread")]
async fn an_ended_delete_request_takes_no_actor() {
    use object_store::ObjectStoreExt as _;
    let (store, a, b, _dirs) = two_nodes(Duration::from_millis(300)).await;
    write(a.addr, "kept", 2).await;
    eventually("let go", async || {
        holder(&store, "t", "kept").await.is_none()
    })
    .await;
    let before = record_generation(&store, "kept").await;
    // The outcome first, so that no node ever sees the request without it.
    let key = wasmkeep_cluster::control::checked_delete_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        "t",
        "kept",
        &wasmkeep_cluster::control::new_ordered_request_id(),
    )
    .unwrap();
    let done = wasmkeep_cluster::control::DeleteOutcome::Done.key(&key);
    for path in [done.as_str(), key.as_str()] {
        let path = object_store::path::Path::from(path);
        store.put(&path, Vec::new().into()).await.unwrap();
    }
    announce_intent(&store).await;
    ended_within(
        &store,
        &object_store::path::Path::from(key),
        ".done",
        Duration::from_secs(10),
    )
    .await;
    // Time for the other node's pass too.
    settle().await;
    assert_eq!(record_generation(&store, "kept").await, before, "taken");
    assert_eq!(read(b.addr, "kept").await, "2");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_request_for_no_such_actor_creates_nothing() {
    let (store, _a, _b, _dirs) = two_nodes(Duration::from_secs(30)).await;
    let key = request_delete(&store, "ghost").await;
    ended_within(&store, &key, ".absent", Duration::from_secs(10)).await;
    assert!(actor_keys(&store, "ghost").await.is_empty());
    assert_eq!(owner_record(&store, "ghost").await, None);
}

/// Two nodes whose requests to `store` go through a [`Flaky`] each.
async fn two_flaky_nodes() -> (
    Arc<dyn ObjectStore>,
    [(Arc<Flaky>, Node); 2],
    [tempfile::TempDir; 2],
) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let node = async |id: &str, dir: &Path| {
        let flaky = Arc::new(Flaky::new(
            Arc::clone(&store),
            Arc::new(AtomicBool::new(false)),
        ));
        let seen: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
        let idle = Duration::from_secs(30);
        let node = node_with(id, dir, &seen, idle, "t", test_actor_wasm()).await;
        (flaky, node)
    };
    let nodes = [
        node("a", dirs[0].path()).await,
        node("b", dirs[1].path()).await,
    ];
    settle().await;
    (store, nodes, dirs)
}

/// The folder of the delete requests of actor `t/<name>`.
fn requests_folder(name: &str) -> String {
    let key = wasmkeep_cluster::control::checked_delete_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        "t",
        name,
        "00",
    )
    .unwrap();
    key.rsplit_once('/').unwrap().0.to_owned()
}

/// Two nodes see the same request for an actor that does not exist. `b`
/// finds it pending and stops there; `a` ends it with "no such actor"; the
/// actor is then created, and its writes acknowledged. `b` going on must
/// not carry the request out: whoever sent it was told nothing was deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_ended_as_absent_never_deletes_the_actor_created_since() {
    let (store, [(flaky_a, _a), (_, b)], _dirs) = two_flaky_nodes().await;
    flaky_a.hide_delete_requests.store(true, Ordering::SeqCst);
    b.service.hold_deletes_for_tests(true);
    let key = request_delete(&store, "late").await;
    eventually("b found the request pending", async || {
        b.service.deletes_held_for_tests() > 0
    })
    .await;
    flaky_a.hide_delete_requests.store(false, Ordering::SeqCst);
    announce_intent(&store).await;
    ended_within(&store, &key, ".absent", Duration::from_secs(10)).await;
    write(b.addr, "late", 2).await;
    b.service.hold_deletes_for_tests(false);
    // Time for `b`'s job, which is the actor's next one, and a pass more.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(read(b.addr, "late").await, "2", "acknowledged writes went");
    let done = object_store::path::Path::from(format!("{key}.done"));
    assert!(!exists(&store, &done).await, "ended absent, then done");
}

/// A node finds a request, and stalls until it is older than a request may live. How
/// it ended may be swept by then, its key left behind, and the actor created again: it
/// is not carried out.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_older_than_it_may_live_deletes_nothing() {
    use object_store::ObjectStoreExt as _;
    let (store, [(flaky_a, _a), (flaky_b, b)], _dirs) = two_flaky_nodes().await;
    flaky_a.hide_delete_requests.store(true, Ordering::SeqCst);
    b.service.hold_deletes_for_tests(true);
    let key = wasmkeep_cluster::control::checked_delete_key(
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        "t",
        "old",
        &wasmkeep_cluster::control::new_ordered_request_id(),
    )
    .unwrap();
    let ttl = Duration::from_millis(wasmkeep_cluster::control::DELETE_TTL_MS);
    let (left, listed) = (Duration::from_secs(4), std::time::Instant::now());
    *flaky_b.listed_aged.lock().unwrap() = Some((key.clone(), ttl - left));
    let at = object_store::path::Path::from(key.clone());
    store.put(&at, Vec::new().into()).await.unwrap();
    announce_intent(&store).await;
    eventually("b found the request pending", async || {
        b.service.deletes_held_for_tests() > 0
    })
    .await;
    assert!(listed.elapsed() < left, "too slow to tell");
    write(b.addr, "old", 2).await;
    tokio::time::sleep(left + Duration::from_secs(1)).await;
    b.service.hold_deletes_for_tests(false);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(read(b.addr, "old").await, "2", "acknowledged writes went");
    let expired = object_store::path::Path::from(format!("{key}.expired"));
    assert!(exists(&store, &expired).await, "ended without a word");
}

/// Whether the request still stands cannot be read: nothing is deleted
/// meanwhile, and the request is carried out once it can.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_cannot_be_read_again_waits() {
    let (store, [_a, (flaky_b, b)], _dirs) = two_flaky_nodes().await;
    write(b.addr, "unread", 2).await;
    let folder = requests_folder("unread");
    // Failed by hand each time: `b` holds the actor, so only its job looks.
    let fail = || {
        flaky_b
            .fail_next_list_of
            .lock()
            .unwrap()
            .replace(folder.clone())
    };
    fail();
    let key = request_delete(&store, "unread").await;
    let mut failed = 0;
    let started = std::time::Instant::now();
    while failed < 3 {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{failed} reads"
        );
        if fail().is_none() {
            failed += 1;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(read(b.addr, "unread").await, "2", "deleted on a doubt");
    assert!(exists(&store, &key).await, "ended on a doubt");
    *flaky_b.fail_next_list_of.lock().unwrap() = None;
    done_within(&store, &key, Duration::from_secs(10)).await;
    assert_eq!(read(b.addr, "unread").await, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_delete_answers_once_the_bucket_holds_it() {
    // a is cut off from the bucket right after the answer: whatever it had
    // not uploaded by then is lost with it. A plain `delete-self` uploads
    // its reset after the answer; the durable one before.
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    write(p.a.addr, "x", 2).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    p.flaky.down.store(true, Ordering::SeqCst);
    assert_eq!(
        read(p.b.addr, "x").await,
        "0",
        "an acknowledged delete was lost"
    );
    // b writes on top of the delete: a new actor.
    write(p.b.addr, "x", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_delete_whose_upload_fails_says_so_and_keeps_the_data() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    write(p.a.addr, "x", 2).await;
    // Every upload of the reset fails, the client's resends included.
    p.flaky.fail_wal.store(100, Ordering::SeqCst);
    let r = send(p.a.addr, "POST", "/actor/t/x/delete-durable", "").await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert!(r.body.contains("Internal"), "{}", r.body);
    p.flaky.fail_wal.store(0, Ordering::SeqCst);
    // Nothing was recorded: the data is still the bucket's.
    let restored = b_restores(&p).await;
    assert_eq!(
        restored.body.trim(),
        "2",
        "an unrecorded delete removed the data"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_delete_in_on_alarm_leaves_no_alarm() {
    // `delete-self-durable` from `on-alarm`, returning or failing after
    // it: the delete stands, no alarm is left pending or indexed, and
    // nothing runs again.
    let (store, a, b, _dirs) = two_nodes(Duration::from_secs(30)).await;
    for (name, mode) in [("ondel", ""), ("ondelfail", "=fail")] {
        write(a.addr, name, 2).await;
        let r = send(
            a.addr,
            "POST",
            &format!("/actor/t/{name}/delete-on-alarm?durable{mode}"),
            "",
        )
        .await;
        assert_eq!(r.status, 200, "{}", r.body);
        let r = send(a.addr, "POST", &format!("/actor/t/{name}/alarm?in=0"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        tokio::time::sleep(Duration::from_secs(2)).await;
        wait_unindexed(&store, name, Duration::from_secs(5)).await;
        for node in [&a, &b] {
            assert_eq!(
                read(node.addr, name).await,
                "0",
                "{name}: the data came back"
            );
            for (path, want) in [("alarm", "none"), ("attempts", "0")] {
                let r = send(node.addr, "GET", &format!("/actor/t/{name}/{path}"), "").await;
                assert_eq!((r.status, r.body.trim()), (200, want), "{name} {path}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_is_refused_after_a_durable_delete_in_the_same_event() {
    let (_store, a, b, _dirs) = two_nodes(Duration::from_secs(30)).await;
    write(a.addr, "then", 2).await;
    let r = send(a.addr, "POST", "/actor/t/then/delete-durable?then=sql", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "err:SqlErrorKind::NotAllowed"),
        "{}",
        r.body
    );
    assert_eq!(read(b.addr, "then").await, "0");
    assert_eq!(read(a.addr, "then").await, "0");
}

/// ADR 0014 and 0028, amendments of 2026-11-14: the node that ends a delete
/// request rewrites `control/changed`, so the other nodes list the requests
/// again within a period and stop acting on their copy of it.
#[tokio::test(flavor = "multi_thread")]
async fn ending_a_delete_request_tells_the_other_nodes() {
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
    write(a.addr, "gone", 2).await;
    let marker = object_store::path::Path::from(wasmkeep_cluster::control::CHANGED);
    let key = request_delete(&store, "gone").await;
    let announced = store.get(&marker).await.unwrap().bytes().await.unwrap();
    done_within(&store, &key, Duration::from_secs(20)).await;
    eventually(
        "the node that ended it rewrote control/changed",
        async || store.get(&marker).await.unwrap().bytes().await.unwrap() != announced,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_operator_delete_is_superseded_by_self_delete_and_recreation() {
    pending_delete_replacement(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_operator_delete_is_superseded_by_actor_restore() {
    pending_delete_replacement(true).await;
}

async fn pending_delete_replacement(restore: bool) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    flaky.hide_delete_requests.store(true, Ordering::SeqCst);
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "replacement",
        dir.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    write(a.addr, "pending", 2).await;
    let stage = super::restore::actor_restore_stage(&store, "pending").await;
    let request = request_delete(&store, "pending").await;
    // Ensure the restore marker is strictly later even on second-resolution buckets.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    if restore {
        let key =
            super::restore::actor_restore_submit(&store, "pending", "1111111111111111", &stage)
                .await;
        super::restore::actor_restore_outcome(&store, &key, "done").await;
    } else {
        assert_eq!(
            send(a.addr, "POST", "/actor/t/pending/delete-durable", "")
                .await
                .status,
            200
        );
        // The actor is torn down after its own delete: a request that
        // arrives meanwhile may get the retryable 503, as a client would.
        let started = std::time::Instant::now();
        loop {
            let r = send(a.addr, "POST", "/actor/t/pending/durable", "").await;
            if r.status == 503 && started.elapsed() < Duration::from_secs(10) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
            break;
        }
    }
    assert!(exists(&store, &request).await, "A must still be pending");
    flaky.hide_delete_requests.store(false, Ordering::SeqCst);
    announce_intent(&store).await;
    ended_within(&store, &request, ".superseded", Duration::from_secs(10)).await;
    assert_eq!(
        read(a.addr, "pending").await,
        if restore { "2" } else { "1" }
    );
}

/// A node of class `t` (no idle limit) whose delete's second erase comes
/// `late` after its release, with a history retention window of
/// `retention`.
async fn erasing(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    late: Duration,
    retention: Duration,
) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_millis(300),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.late_landing = late;
            cluster.history_retention = retention;
        },
    )
    .await
}

/// The generation in actor `t/<name>`'s ownership record.
async fn record_generation(store: &Arc<dyn ObjectStore>, name: &str) -> u64 {
    owner_record(store, name).await.unwrap().1
}

/// A delete's erase is owed twice (#472, #520): once `late_landing` after
/// its release, and once more a retention window after it, where the
/// ordinary idle pass of a class without an idle limit came before the
/// second erase took its place. An upload of an earlier holder that lands
/// between the two (a paused process, past the late-write bound) is
/// erased by the third pass; the reset and the snapshot at it stay, and
/// the actor restores empty elsewhere.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_landing_after_the_second_erase_is_erased_a_window_later() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let late = Duration::from_secs(1);
    let retention = Duration::from_secs(5);
    let a = erasing("a", dirs[0].path(), &store, late, retention).await;
    settle().await;
    write(a.addr, "paused", 3).await;
    let old = actor_keys(&store, "paused").await;
    let r = send(a.addr, "POST", "/actor/t/paused/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"));
    eventually("erased", async || {
        actor_keys(&store, "paused").await.len() == 2
    })
    .await;
    let kept = actor_keys(&store, "paused").await;
    // The second erase ran: its pass acquired the record once.
    let deleted_at = record_generation(&store, "paused").await;
    eventually("the second erase ran", async || {
        record_generation(&store, "paused").await > deleted_at
    })
    .await;
    let landed = std::time::Instant::now();
    let stale = old.iter().find(|k| !kept.contains(k)).unwrap().clone();
    store
        .put(
            &object_store::path::Path::from(stale.as_str()),
            vec![0].into(),
        )
        .await
        .unwrap();
    while actor_keys(&store, "paused").await.contains(&stale) {
        assert!(
            landed.elapsed() < retention * 3,
            "the late upload stayed past the retention window: {:?}",
            actor_keys(&store, "paused").await
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        actor_keys(&store, "paused").await,
        kept,
        "the reset or the snapshot at it went"
    );
    drop(a);
    let b = erasing("b", dirs[1].path(), &store, late, retention).await;
    assert_eq!(read(b.addr, "paused").await, "0");
}

/// The erase owed a window after a delete never takes an actor written
/// again since: the record changed, and the new history stays whole.
#[tokio::test(flavor = "multi_thread")]
async fn the_erase_owed_a_window_after_a_delete_leaves_an_actor_written_since() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let late = Duration::from_secs(1);
    let retention = Duration::from_secs(4);
    let a = erasing("a", dirs[0].path(), &store, late, retention).await;
    let b = erasing("b", dirs[1].path(), &store, late, retention).await;
    settle().await;
    write(a.addr, "again", 3).await;
    let r = send(a.addr, "POST", "/actor/t/again/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"));
    let deleted_at = record_generation(&store, "again").await;
    eventually("the second erase ran", async || {
        record_generation(&store, "again").await > deleted_at
    })
    .await;
    eventually("hibernated on a", async || a.service.resident() == 0).await;
    // Written again on the other node before the window is up.
    for n in ["1", "2"] {
        let r = send(b.addr, "POST", "/actor/t/again/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n), "{:?}", r.node);
    }
    eventually("hibernated on b", async || b.service.resident() == 0).await;
    // Past the window owed after the delete: the pass on `a` finds the
    // record changed. (`b`'s own idle pass may compact what it wrote, down
    // to its snapshot: the data, not the keys, is what must stay.)
    tokio::time::sleep(retention + Duration::from_secs(2)).await;
    assert_eq!(read(a.addr, "again").await, "2");
    drop((a, b));
    let dc = tempfile::tempdir().unwrap();
    let c = erasing("c", dc.path(), &store, late, retention).await;
    assert_eq!(read(c.addr, "again").await, "2", "the live head went");
}
