//! The removal of ended actors' records (ADR 0054): a deleted actor's
//! record, last history and ended entry go once the record is old enough
//! (`ended_record_age`, a second here), after which its name is unknown
//! again under `existing` access and a new actor of that name starts above
//! every generation the removed one had; a stale mark is finished by the
//! acquisition that meets it; and a collecting node that starts with many
//! deleted actors in the ended index takes none of them for idle expiry.
//! The nodes here report 0.15 on an app born at that floor, so the gate of
//! `records-removed` is open.

use object_store::ObjectStoreExt as _;
use wasmkeep_cluster::node_lease::OwnerObject;
use wasmkeep_cluster::removal::Mark;

use super::*;

/// How often the collecting node runs its passes in these tests.
const PASS: Duration = Duration::from_millis(300);

/// The version these nodes report: one that writes the removal's formats.
const VERSION: &str = "0.15.0";

/// A node of 0.15 serving the test actor as classes `t` (`existing`
/// access) and `v` (`open`), ended records removed a second after their
/// last write, `adjust` applied last.
pub(super) async fn removing(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    removing_under(id, data, store, "", adjust).await
}

/// [`removing`], the cluster under `prefix` in the bucket.
async fn removing_under(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_millis(300),
        &["t", "v"],
        test_actor_wasm(),
        Duration::from_secs(30),
        prefix,
        move |config| {
            let mut rules = wasmkeep_server::AccessRules::default();
            rules.set("t", wasmkeep_server::Access::Existing);
            config.access = rules;
            let cluster = config.cluster.as_mut().unwrap();
            cluster.version = Some(VERSION.to_owned());
            cluster.expiry_every = PASS;
            cluster.late_landing = Duration::from_secs(1);
            cluster.ended_record_age = Duration::from_secs(1);
            adjust(config);
        },
    )
    .await
}

/// What `class/name`'s ownership key holds, if anything.
pub(super) async fn owners_key(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
) -> Option<OwnerObject> {
    owners_key_under(store, "", class, name).await
}

/// The key of `family`'s `tail` under bucket prefix `prefix` (`""`: none),
/// as the store spells it.
fn under(prefix: &str, family: Family, tail: &str) -> String {
    StateRoot::new(prefix, "default", "default").bucket_key(family, tail)
}

/// [`owners_key`] under bucket prefix `prefix`, the name as given.
async fn owners_key_under(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    class: &str,
    name: &str,
) -> Option<OwnerObject> {
    let key = object_store::path::Path::from(under(
        prefix,
        Family::Owners,
        &format!("{class}/{}", wasmkeep_storage::encode_segment(name)),
    ));
    match store.get(&key).await {
        Ok(r) => Some(OwnerObject::decode(&r.bytes().await.unwrap()).expect("decodes")),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

/// The keys under `prefix`, relative to the bucket.
pub(super) async fn keys_under(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    store
        .list(Some(&object_store::path::Path::from(prefix)))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

/// The app's generation floor.
async fn generation_floor(store: &Arc<dyn ObjectStore>) -> u64 {
    generation_floor_under(store, "").await
}

/// [`generation_floor`] under bucket prefix `prefix`.
async fn generation_floor_under(store: &Arc<dyn ObjectStore>, prefix: &str) -> u64 {
    let root = StateRoot::new(prefix, "default", "default");
    let key = object_store::path::Path::from(format!(
        "{}{}",
        root.prefix(),
        wasmkeep_cluster::generation_floor::key(&root)
    ));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    wasmkeep_cluster::generation_floor::decode(Some(&body))
        .unwrap()
        .generation
}

/// Waits (`within` at most) until `cond` holds.
pub(super) async fn within(what: &str, within: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        if cond().await {
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_is_removed_then_unknown_then_created_above_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |_| {}).await;
    settle().await;
    // `t/x` exists once an actor of `v` created it.
    let r = send(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=t/x&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.body);
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    let before = match owners_key(&store, "t", "x").await {
        Some(OwnerObject::Record(r)) => r.generation,
        other => panic!("{other:?}"),
    };
    request_delete_of(&store, "t", "x").await;
    // Its record, its last history and its entry go: removed.
    let ended = format!("{}/", test_key(Family::Ended, "t/x"));
    let history = format!("{}/", test_key(Family::History, "t/x"));
    within("t/x removed", Duration::from_secs(40), async || {
        owners_key(&store, "t", "x").await.is_none()
            && keys_under(&store, &history).await.is_empty()
            && keys_under(&store, &ended).await.is_empty()
    })
    .await;
    let floor = generation_floor(&store).await;
    assert!(floor > before, "the floor {floor} is not above {before}");
    // Under `existing`, a deleted name is unknown again.
    let r = send(a.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 404, "{}", r.body);
    // Created again: a new actor, above every generation it had.
    let r = send(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=t/x&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.body);
    match owners_key(&store, "t", "x").await {
        Some(OwnerObject::Record(r)) => assert!(
            r.generation > floor,
            "generation {} reused below the floor {floor}",
            r.generation
        ),
        other => panic!("{other:?}"),
    }
}

/// A delete request carried out and ended (its outcome written) but still
/// listed, as by a node whose copy predates the end or after a DELETE of
/// its key that failed, is found carried out by another node's hold. That
/// hold writes nothing: a fence upload would put a segment above the
/// delete's reset, and the actor would never again be ended (ADR 0054,
/// section 2), its record and history kept for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_request_listed_after_its_end_leaves_the_actor_removable() {
    replay_delete(true, false).await;
}

/// #661: the carrier stopped after the reset but before writing the outcome.
/// The next hold must fence, and the removal pass must still remove it.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_fenced_without_an_outcome_is_removed() {
    replay_delete(false, false).await;
}

/// Dropping a test node signals shutdown; an accepted delete can still
/// observe the removed outcome and write it back under its existing hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_carrier_can_recreate_a_removed_delete_outcome() {
    for wait_for_stop in [false, true] {
        let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let flaky = Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ));
        let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let retain = |config: &mut ActorConfig| {
            config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(86400);
        };
        let a = removing("a", da.path(), &store, retain).await;
        settle().await;
        let r = send(
            a.addr,
            "POST",
            "/actor/v/maker/call?to=t/left&path=%2Fdurable",
            "",
        )
        .await;
        assert_eq!((r.status, r.body.trim()), (200, "200:1"));
        flaky.fail_request_deletes.store(true, Ordering::SeqCst);
        let key = request_delete_of(&shared, "t", "left").await;
        let done = object_store::path::Path::from(format!("{key}.done"));
        within("first outcome", Duration::from_secs(20), async || {
            shared.head(&done).await.is_ok()
        })
        .await;
        wait_delete_recorded(&shared, "left").await;
        let reset = history_of(&shared, "left").await;
        let (entered, held) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        *flaky.hold_next_list_of.lock().unwrap() = Some(HeldListing {
            prefix: key.as_ref().rsplit_once('/').unwrap().0.to_owned(),
            entered,
            release: wait,
        });
        tokio::time::timeout(Duration::from_secs(20), held)
            .await
            .expect("the carrier did not recheck the delete outcome")
            .unwrap();
        drop(a);
        assert_eq!(stopping_on(da.path()), 1);
        if !wait_for_stop {
            shared.delete(&done).await.unwrap();
        }
        release.send(()).unwrap();
        if wait_for_stop {
            after_stopped(da.path()).await;
            shared.delete(&done).await.unwrap();
        } else {
            within(
                "outcome recreated by A",
                Duration::from_secs(20),
                async || shared.head(&done).await.is_ok(),
            )
            .await;
            assert_eq!(history_of(&shared, "left").await, reset);
            after_stopped(da.path()).await;
        }
        // Only A saw the injected failed request deletes and held listing.
        let b = removing("b", db.path(), &shared, retain).await;
        within("request ended by B", Duration::from_secs(20), async || {
            shared.head(&key).await.is_err()
        })
        .await;
        assert!(shared.head(&done).await.is_ok());
        let history = history_of(&shared, "left").await;
        if wait_for_stop {
            assert!(history.1.len() > 1, "missing successor fence: {history:?}");
        } else {
            assert_eq!(history, reset, "an already ended delete needs no fence");
        }
        drop(b);
        after_stopped(db.path()).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rewriting_a_fenced_delete_clears_its_entry_on_release() {
    replay_delete(false, true).await;
}

async fn replay_delete(outcome: bool, rewrite: bool) {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // Old enough only once the request was taken again.
    let age = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().ended_record_age =
            Duration::from_secs(if rewrite { 86400 } else { 6 });
    };
    let a = removing("a", da.path(), &store, age).await;
    settle().await;
    let r = send(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=t/left&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.body);
    flaky.fail_request_deletes.store(true, Ordering::SeqCst);
    let key = request_delete_of(&shared, "t", "left").await;
    let done = object_store::path::Path::from(format!("{key}.done"));
    within(
        "the delete carried out",
        Duration::from_secs(20),
        async || shared.head(&done).await.is_ok(),
    )
    .await;
    let carried = match owners_key(&shared, "t", "left").await {
        Some(OwnerObject::Record(r)) => r.generation,
        other => panic!("{other:?}"),
    };
    // The carrier, which keeps the actor while the key stays, stops; the
    // request is listed again and taken by another node's hold, which
    // finds it carried out.
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(a);
    // Dropping signals shutdown: an accepted delete can still recreate
    // its outcome under this hold until the node has finished stopping.
    after_stopped(da.path()).await;
    if !outcome {
        shared.delete(&done).await.unwrap();
    }
    let b = removing("b", db.path(), &store, age).await;
    within(
        "the request taken again",
        Duration::from_secs(20),
        async || matches!(owners_key(&shared, "t", "left").await, Some(OwnerObject::Record(r)) if r.generation > carried),
    )
    .await;
    flaky.fail_request_deletes.store(false, Ordering::SeqCst);
    within(
        "the request's key gone",
        Duration::from_secs(20),
        async || shared.head(&key).await.is_err(),
    )
    .await;
    let (snapshots, segments) = history_of(&shared, "left").await;
    if outcome {
        assert!(
            snapshots.len() == 1 && segments == snapshots,
            "written above the delete's reset: snapshots {snapshots:?}, segments {segments:?}"
        );
    } else {
        assert!(shared.head(&done).await.is_ok());
        assert!(segments.len() > 1, "missing fence: {segments:?}");
    }
    if rewrite {
        // The record stays too young for the removal pass to clear the entry.
        released(&shared, "left").await;
        within("fence entry", Duration::from_secs(20), async || {
            entries(&shared, "t", "left")
                .await
                .iter()
                .any(|g| *g > carried)
        })
        .await;
        create_at(&b, "left").await;
        released(&shared, "left").await;
        within(
            "entry cleared on release",
            Duration::from_secs(20),
            async || entries(&shared, "t", "left").await.is_empty(),
        )
        .await;
        let r = send(b.addr, "GET", "/actor/t/left/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        return;
    }
    let ended = format!("{}/", test_key(Family::Ended, "t/left"));
    let history = format!("{}/", test_key(Family::History, "t/left"));
    within("t/left removed", Duration::from_secs(40), async || {
        owners_key(&shared, "t", "left").await.is_none()
            && keys_under(&shared, &history).await.is_empty()
            && keys_under(&shared, &ended).await.is_empty()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_mark_is_finished_by_the_acquisition_that_meets_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |_| {}).await;
    settle().await;
    // The app's generation floor is written at its first acquisition.
    let r = send(a.addr, "POST", "/actor/v/warm/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    // A removal at generation 7 stopped after its mark, a minute ago, and
    // left a key of its history at 6.
    let mark = Mark {
        generation: 7,
        at_ms: now_ms() - 60_000,
    };
    let owner = object_store::path::Path::from(test_key(Family::Owners, "v/y"));
    store.put(&owner, mark.encode().into()).await.unwrap();
    let left =
        wasmkeep_cluster::replication::snapshot_key(wasmkeep_cluster::replication::SegmentId {
            generation: 6,
            txid: 3,
        });
    let left =
        object_store::path::Path::from(format!("{}/{left}", test_key(Family::History, "v/y")));
    store.put(&left, b"x".to_vec().into()).await.unwrap();
    let r = send(a.addr, "POST", "/actor/v/y/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    assert!(generation_floor(&store).await >= 7);
    match owners_key(&store, "v", "y").await {
        Some(OwnerObject::Record(r)) => assert!(r.generation > 7, "{}", r.generation),
        other => panic!("{other:?}"),
    }
    assert!(
        store.head(&left).await.is_err(),
        "the history at or below the mark's generation stayed"
    );
}

/// #521: a collecting node that starts (as after a restart: nothing in
/// memory) beside 10,000 deleted actors, each with an entry in the ended
/// index, acquires none of them for idle expiry; one deleted actor without
/// an entry beside them is acquired, so the passes ran.
#[tokio::test(flavor = "multi_thread")]
async fn a_collecting_node_started_beside_10000_deleted_actors_acquires_none() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The app as a node of 0.15 left it: finalized at 0.15, its generation
    // floor written.
    store
        .put(
            &object_store::path::Path::from(wasmkeep_cluster::app_format::floor::relative_key(
                "default", "default",
            )),
            wasmkeep_cluster::app_format::floor::encode(wasmkeep_cluster::removal::SINCE).into(),
        )
        .await
        .unwrap();
    markers_cleaned(&store, "default", "default").await;
    let released = b"wasmkeep-owner 1\n- -\n4\n".to_vec();
    let mut puts = Vec::new();
    for i in 0..10_000 {
        let name = format!("n{i:05}");
        let owner = object_store::path::Path::from(test_key(Family::Owners, &format!("t/{name}")));
        let entry =
            object_store::path::Path::from(test_key(Family::Ended, &format!("t/{name}/{:020}", 4)));
        let store = Arc::clone(&store);
        let released = released.clone();
        puts.push(async move {
            store.put(&owner, released.into()).await.unwrap();
            store.put(&entry, Vec::new().into()).await.unwrap();
        });
    }
    futures_util::future::join_all(puts).await;
    let control = object_store::path::Path::from(test_key(Family::Owners, "t/control"));
    store.put(&control, released.clone().into()).await.unwrap();
    let data = tempfile::tempdir().unwrap();
    for start in 0..2 {
        let a = removing("a", data.path(), &store, |config| {
            config
                .expire_after_idle
                .insert("t".into(), Duration::from_millis(500));
            // The records are young for the removal: only expiry is tried.
            config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(24 * 3600);
        })
        .await;
        settle().await;
        if start == 0 {
            within(
                "the control actor expired",
                Duration::from_secs(30),
                async || {
                    matches!(
                        owners_key(&store, "t", "control").await,
                        Some(OwnerObject::Record(r)) if r.generation > 4
                    )
                },
            )
            .await;
        }
        // Several passes past the limit.
        tokio::time::sleep(PASS * 8).await;
        for i in 0..10_000 {
            let name = format!("n{i:05}");
            match owners_key(&store, "t", &name).await {
                Some(OwnerObject::Record(r)) => assert_eq!(
                    (r.holder, r.generation),
                    (None, 4),
                    "{name} was acquired (start {start})"
                ),
                other => panic!("{name}: {other:?}"),
            }
        }
        drop(a);
    }
}

/// The removal's keys built under a bucket prefix and for a name the keys
/// escape (as `deploys.rs` does for `existing`): the record, every object
/// of the history and the entry go, the mark too.
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_under_a_prefix_of_an_escaped_name_leaves_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let prefix = "team~1/prod";
    let a = removing_under("a", data.path(), &store, prefix, |_| {}).await;
    settle().await;
    let r = send(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=t/Made%20It&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.body);
    let encoded = wasmkeep_storage::encode_segment("Made It");
    let key = wasmkeep_cluster::control::checked_delete_key(
        &StateRoot::new("", "default", "default"),
        "t",
        "Made It",
        &wasmkeep_cluster::control::new_request_id(),
    )
    .unwrap();
    store
        .put(
            &object_store::path::Path::from(format!("{prefix}/{key}")),
            Vec::new().into(),
        )
        .await
        .unwrap();
    let history = format!(
        "{}/",
        under(prefix, Family::History, &format!("t/{encoded}"))
    );
    let ended = format!("{}/", under(prefix, Family::Ended, &format!("t/{encoded}")));
    // The entry is written, then removed with the rest.
    within(
        "t/Made It's entry written",
        Duration::from_secs(20),
        async || {
            !keys_under(&store, &ended).await.is_empty()
                || owners_key_under(&store, prefix, "t", "Made It")
                    .await
                    .is_none()
        },
    )
    .await;
    within("t/Made It removed", Duration::from_secs(40), async || {
        owners_key_under(&store, prefix, "t", "Made It")
            .await
            .is_none()
            && keys_under(&store, &history).await.is_empty()
            && keys_under(&store, &ended).await.is_empty()
    })
    .await;
    assert!(generation_floor_under(&store, prefix).await > 0);
    let r = send(a.addr, "GET", "/actor/t/Made%20It/durable", "").await;
    assert_eq!(r.status, 404, "{}", r.body);
    // Nothing of the actor is left anywhere under the prefix.
    let left: Vec<String> = keys_under(&store, prefix)
        .await
        .into_iter()
        .filter(|k| k.contains(&encoded) && !k.contains("/deletes/"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

/// Idle expiry removes a deleted actor it visits once its record is old
/// enough, under the hold its job has, with no entry to find it by (lost,
/// or from before 0.15) and no removal pass.
#[tokio::test(flavor = "multi_thread")]
async fn idle_expiry_removes_a_deleted_actor_it_visits() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        config
            .expire_after_idle
            .insert("v".into(), Duration::from_secs(1));
        let cluster = config.cluster.as_mut().unwrap();
        cluster.removal_pass = false;
        // Old enough at the expiry's first visit: a visit that finds it
        // younger keeps it as deleted (in memory) and visits it no more.
        cluster.ended_record_age = Duration::from_millis(300);
    })
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/v/e/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    request_delete_of(&store, "v", "e").await;
    // Its entry lost: deleted as soon as it is written, or never written.
    let ended = format!("{}/", test_key(Family::Ended, "v/e"));
    let history = format!("{}/", test_key(Family::History, "v/e"));
    within(
        "v/e removed by expiry",
        Duration::from_secs(40),
        async || {
            for key in keys_under(&store, &ended).await {
                let _ = store.delete(&key.as_str().into()).await;
            }
            owners_key(&store, "v", "e").await.is_none()
                && keys_under(&store, &history).await.is_empty()
        },
    )
    .await;
    assert!(generation_floor(&store).await > 0);
}

/// #718: a deleted actor whose entry is missing (here deleted once; a
/// release whose answer was lost never wrote it), first visited by idle
/// expiry while its record is younger than `ended_record_age`. The visit
/// keeps it as deleted, and the release of its hold writes the entry at
/// that hold's generation, so the removal pass removes the actor once its
/// record is old enough. Without that entry the actor was kept for good:
/// every later visit skips the version that release wrote.
#[tokio::test(flavor = "multi_thread")]
async fn a_young_deleted_actor_whose_entry_is_missing_gets_one_from_its_expiry_visit() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        config
            .expire_after_idle
            .insert("v".into(), Duration::from_secs(1));
        // Young at the expiry's visit, a second after the delete.
        config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(6);
    })
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/v/missing/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    request_delete_of(&store, "v", "missing").await;
    within("the delete's entry", Duration::from_secs(20), async || {
        !entries(&store, "v", "missing").await.is_empty()
    })
    .await;
    // Its entry lost, once: idle expiry visits it next.
    let deleted = entries(&store, "v", "missing").await;
    let ended = format!("{}/", test_key(Family::Ended, "v/missing"));
    for key in keys_under(&store, &ended).await {
        store.delete(&key.as_str().into()).await.unwrap();
    }
    assert!(entries(&store, "v", "missing").await.is_empty());
    // The visit's release writes the entry again, above the delete's.
    within(
        "an entry above the delete's",
        Duration::from_secs(20),
        async || {
            entries(&store, "v", "missing")
                .await
                .iter()
                .any(|g| deleted.iter().all(|d| g > d))
        },
    )
    .await;
    let history = format!("{}/", test_key(Family::History, "v/missing"));
    within(
        "v/missing removed by the pass",
        Duration::from_secs(40),
        async || {
            owners_key(&store, "v", "missing").await.is_none()
                && keys_under(&store, &history).await.is_empty()
        },
    )
    .await;
}

/// #718: a delete's release that lands with its answer lost (an error at
/// once, or an answer after the sender's one-second try) is sent again,
/// conflicts with itself and comes back superseded. The record read back
/// names nobody at the delete's generation: that release landed, so it
/// writes the entry at that generation and owes the delete's second erase,
/// as any release that landed does. In a class with no idle limit nothing
/// else writes the entry; the removal pass then removes the actor by it.
/// Before, neither the entry nor the second erase was ever done.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_whose_release_answer_was_lost_writes_its_entry_and_is_removed() {
    lost_release_answer(false).await;
    lost_release_answer(true).await;
}

/// [`a_delete_whose_release_answer_was_lost_writes_its_entry_and_is_removed`]:
/// the delete's release answers an error at once, or (`slow`) 1.5 s late.
async fn lost_release_answer(slow: bool) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(AtomicBool::new(false)),
    ));
    let shared: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &shared, |config| {
        let cluster = config.cluster.as_mut().unwrap();
        // The second erase a few seconds after the release, the removal
        // later still.
        cluster.late_landing = Duration::from_secs(3);
        cluster.ended_record_age = Duration::from_secs(6);
    })
    .await;
    settle().await;
    let name = if slow { "slow" } else { "lost" };
    let r = send(a.addr, "POST", &format!("/actor/v/{name}/durable"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let replies = if slow {
        &flaky.slow_owner_release_replies
    } else {
        &flaky.lost_owner_release_replies
    };
    replies.store(1, Ordering::SeqCst);
    let r = send(
        a.addr,
        "POST",
        &format!("/actor/v/{name}/delete-durable"),
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    // The delete's release landed, its answer lost.
    let mut generation = 0;
    within(
        "the delete's release",
        Duration::from_secs(10),
        async || {
            if replies.load(Ordering::SeqCst) != 0 {
                return false;
            }
            match owners_key(&store, "v", name).await {
                Some(OwnerObject::Record(r)) if r.holder.is_none() => {
                    generation = r.generation;
                    true
                }
                _ => false,
            }
        },
    )
    .await;
    within(
        "the entry at the delete's generation",
        Duration::from_secs(10),
        async || entries(&store, "v", name).await == [generation],
    )
    .await;
    // Its second erase is owed, and runs: its pass acquires the record.
    let key = format!("/v/{name}");
    assert!(
        a.service
            .idle_passes_queued()
            .iter()
            .any(|(k, g)| k.ends_with(&key) && *g == generation),
        "no second erase owed: {:?}",
        a.service.idle_passes_queued()
    );
    within("the second erase", Duration::from_secs(15), async || {
        matches!(owners_key(&store, "v", name).await,
            Some(OwnerObject::Record(r)) if r.generation > generation)
    })
    .await;
    let history = format!("{}/", test_key(Family::History, &format!("v/{name}")));
    within(
        "the actor removed by the pass",
        Duration::from_secs(40),
        async || {
            owners_key(&store, "v", name).await.is_none()
                && keys_under(&store, &history).await.is_empty()
                && entries(&store, "v", name).await.is_empty()
        },
    )
    .await;
}

/// #718: the write of a delete's entry fails, twice. It is put back on
/// the queue and written on a later round, and the removal pass removes
/// the actor by it, in a class without an idle limit. Before, a failed
/// write was dropped, and the actor kept its record for good.
#[tokio::test(flavor = "multi_thread")]
async fn an_entry_whose_write_failed_is_written_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&store),
        Arc::new(AtomicBool::new(false)),
    ));
    let shared: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &shared, |config| {
        config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(3);
    })
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/v/unwritten/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let ended = format!("{}/", test_key(Family::Ended, "v/unwritten"));
    *flaky.fail_puts_under.lock().unwrap() = Some((ended, 2));
    let r = send(a.addr, "POST", "/actor/v/unwritten/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    within("the entry written", Duration::from_secs(20), async || {
        !entries(&store, "v", "unwritten").await.is_empty()
    })
    .await;
    assert_eq!(
        flaky.fail_puts_under.lock().unwrap().as_ref().map(|f| f.1),
        Some(0),
        "no write of the entry failed"
    );
    let history = format!("{}/", test_key(Family::History, "v/unwritten"));
    within(
        "the actor removed by the pass",
        Duration::from_secs(40),
        async || {
            owners_key(&store, "v", "unwritten").await.is_none()
                && keys_under(&store, &history).await.is_empty()
        },
    )
    .await;
}

/// The generations of `class/name`'s entries in the ended index.
async fn entries(store: &Arc<dyn ObjectStore>, class: &str, name: &str) -> Vec<u64> {
    let folder = format!(
        "{}/",
        test_key(
            Family::Ended,
            &format!("{class}/{}", wasmkeep_storage::encode_segment(name))
        )
    );
    keys_under(store, &folder)
        .await
        .iter()
        .filter_map(|k| k.strip_prefix(&folder)?.parse().ok())
        .collect()
}

/// A deleted actor written again has the entry its delete's release
/// wrote cleared by the release of the hold that wrote, so idle expiry
/// takes it again: the record is young for the removal (a day), and every
/// wake rewrites it, so the removal pass would never judge it and clear
/// the entry (ADR 0054, amendment 16; #471 with removal on).
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_written_again_has_its_entry_cleared_and_expires_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        config
            .expire_after_idle
            .insert("v".into(), Duration::from_secs(1));
        config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(24 * 3600);
    })
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/v/again/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    // Expired: its delete's release writes its entry.
    within("the first entry", Duration::from_secs(20), async || {
        !entries(&store, "v", "again").await.is_empty()
    })
    .await;
    let first = entries(&store, "v", "again").await;
    // Written again.
    let r = send(a.addr, "POST", "/actor/v/again/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    // The first entry goes, and the actor expires again: a newer entry.
    within(
        "the first entry cleared and the actor expired again",
        Duration::from_secs(20),
        async || {
            let now = entries(&store, "v", "again").await;
            !now.is_empty() && now.iter().all(|g| first.iter().all(|f| g > f))
        },
    )
    .await;
    let r = send(a.addr, "GET", "/actor/v/again/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "0"), "{}", r.body);
}

/// A node of 0.15 whose class `v` expires after a second of idleness, its
/// records young for the removal (a day): only expiry and the entries act.
async fn expiring_v(data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    removing("a", data, store, |config| {
        config
            .expire_after_idle
            .insert("v".into(), Duration::from_secs(1));
        config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(24 * 3600);
    })
    .await
}

/// `v/again` written, then expired: its first entries.
async fn deleted_once(a: &Node, store: &Arc<dyn ObjectStore>) -> Vec<u64> {
    let r = send(a.addr, "POST", "/actor/v/again/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    within("the first entry", Duration::from_secs(20), async || {
        !entries(store, "v", "again").await.is_empty()
    })
    .await;
    entries(store, "v", "again").await
}

/// A clean stop right after the release of the hold that wrote over the
/// deleted actor still clears its entry: the queue is written after the
/// last releases, before the node lease goes (nothing retries a clear).
#[tokio::test(flavor = "multi_thread")]
async fn a_clean_stop_right_after_a_rewrite_still_clears_the_entry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = expiring_v(data.path(), &store).await;
    settle().await;
    let first = deleted_once(&a, &store).await;
    let r = send(a.addr, "POST", "/actor/v/again/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    // Stopped at once: the actor's release is the stop's own.
    a.service.shutdown(Duration::from_secs(5)).await;
    let left = entries(&store, "v", "again").await;
    assert!(
        left.iter().all(|g| first.iter().all(|f| g > f)),
        "the first entries {first:?} stayed: {left:?}"
    );
}

/// A delete under the hold that woke the deleted actor and wrote: its
/// release writes the new entry, and does not only clear the old one, or
/// the record of an actor deleted again would never be removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_under_the_waking_hold_writes_its_entry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = expiring_v(data.path(), &store).await;
    settle().await;
    let first = deleted_once(&a, &store).await;
    // Woken, written and deleted under one hold.
    let r = send(a.addr, "POST", "/actor/v/again/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let r = send(a.addr, "POST", "/actor/v/again/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    within(
        "an entry above the first",
        Duration::from_secs(20),
        async || {
            entries(&store, "v", "again")
                .await
                .iter()
                .any(|g| first.iter().all(|f| g > f))
        },
    )
    .await;
}

/// A deleted actor of a class without an idle limit (no idle expiry ever
/// visits it), its second erase lost (owed in memory only, here put off
/// past the test) and an object left under its reset: once the record is
/// old enough, the removal pass deletes it again under its hold, which
/// erases the leftover, and a later pass removes it (ADR 0054, amendment
/// 16).
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_second_erase_is_done_by_the_pass_in_a_class_without_a_limit() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        let cluster = config.cluster.as_mut().unwrap();
        // No second erase within the test.
        cluster.late_landing = Duration::from_secs(600);
        // Past the leftover's landing below.
        cluster.ended_record_age = Duration::from_secs(3);
    })
    .await;
    settle().await;
    let history = format!("{}/", test_key(Family::History, "v/left"));
    for _ in 0..3 {
        let r = send(a.addr, "POST", "/actor/v/left/durable", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let old = keys_under(&store, &history).await;
    let r = send(a.addr, "POST", "/actor/v/left/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    // The delete's own erase: the reset and its snapshot left.
    within("the delete's erase", Duration::from_secs(10), async || {
        keys_under(&store, &history).await.len() == 2
    })
    .await;
    let now = keys_under(&store, &history).await;
    let leftover = old.iter().find(|k| !now.contains(k)).unwrap().clone();
    store
        .put(
            &object_store::path::Path::from(leftover.as_str()),
            vec![0].into(),
        )
        .await
        .unwrap();
    within(
        "the leftover erased and the actor removed",
        Duration::from_secs(30),
        async || {
            owners_key(&store, "v", "left").await.is_none()
                && keys_under(&store, &history).await.is_empty()
        },
    )
    .await;
}

/// #610: an actor whose name is long enough that its record's key segment
/// is shortened with a hash, so no listing tells its name back. Its
/// delete's entry carries the name, and the removal pass removes it as any
/// other: its record, its last history and its entry go. Beside it, a
/// second such actor whose entry has no body (as a 0.15 node or the
/// backfill writes it) is left as it is: nothing names it.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_with_a_hashed_record_name_is_removed_by_the_pass() {
    use wasmkeep_cluster::removal;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(2);
    })
    .await;
    settle().await;
    let named = format!("long-{}", "n".repeat(220));
    let bare = format!("long-{}", "b".repeat(220));
    for name in [&named, &bare] {
        assert!(
            wasmkeep_storage::decode_segment(&wasmkeep_storage::encode_segment(name)).is_none()
        );
        let r = send(a.addr, "POST", &format!("/actor/v/{name}/durable"), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        let r = send(
            a.addr,
            "POST",
            &format!("/actor/v/{name}/delete-durable"),
            "",
        )
        .await;
        assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    }
    let folder = |name: &str| {
        format!(
            "{}/",
            test_key(
                Family::Ended,
                &format!("v/{}", wasmkeep_storage::encode_segment(name))
            )
        )
    };
    let body = async |key: &str| {
        store
            .get(&object_store::path::Path::parse(key).unwrap())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec()
    };
    // The bare one's entry is rewritten without its body before the
    // record is old enough for a pass; the named one's keeps it.
    within(
        "both entries written",
        Duration::from_secs(20),
        async || {
            !keys_under(&store, &folder(&named)).await.is_empty()
                && !keys_under(&store, &folder(&bare)).await.is_empty()
        },
    )
    .await;
    for key in keys_under(&store, &folder(&named)).await {
        assert_eq!(removal::entry_name(&body(&key).await), Some(named.as_str()));
    }
    for key in keys_under(&store, &folder(&bare)).await {
        store
            .put(
                &object_store::path::Path::parse(&key).unwrap(),
                Vec::new().into(),
            )
            .await
            .unwrap();
    }
    let history = format!(
        "{}/",
        test_key(
            Family::History,
            &format!("v/{}", wasmkeep_storage::encode_segment(&named))
        )
    );
    within(
        "the long-named actor removed",
        Duration::from_secs(40),
        async || {
            owners_key(&store, "v", &named).await.is_none()
                && keys_under(&store, &history).await.is_empty()
                && keys_under(&store, &folder(&named)).await.is_empty()
        },
    )
    .await;
    // A few passes later, the one nothing names is still there.
    tokio::time::sleep(PASS * 5).await;
    assert!(matches!(
        owners_key(&store, "v", &bare).await,
        Some(OwnerObject::Record(_))
    ));
    assert!(!keys_under(&store, &folder(&bare)).await.is_empty());
}

/// #702: an actor whose record segment is shortened with a hash, its
/// entries all without a body (as a 0.15 node or the backfill writes
/// them). The pass learns that from its listing of the index (each
/// entry's size), so it reads none of them, and lists not the actor's
/// folder, pass after pass. Once its record is gone (removed by another
/// means), the pass clears its entries with no name: it needs only the
/// record segment. Before, every pass listed the folder and read each
/// entry, and the entries stayed for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_hashed_record_whose_entries_have_no_body_costs_no_reads_of_them() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (counted, log) = super::listings::Counted::over(&store);
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &counted, |config| {
        config.cluster.as_mut().unwrap().ended_record_age = Duration::from_secs(2);
    })
    .await;
    settle().await;
    let bare = format!("long-{}", "e".repeat(220));
    assert!(wasmkeep_storage::decode_segment(&wasmkeep_storage::encode_segment(&bare)).is_none());
    let r = send(a.addr, "POST", &format!("/actor/v/{bare}/durable"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let r = send(
        a.addr,
        "POST",
        &format!("/actor/v/{bare}/delete-durable"),
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"), "{}", r.body);
    let folder = format!(
        "{}/",
        test_key(
            Family::Ended,
            &format!("v/{}", wasmkeep_storage::encode_segment(&bare))
        )
    );
    within("the entry written", Duration::from_secs(20), async || {
        !keys_under(&store, &folder).await.is_empty()
    })
    .await;
    for key in keys_under(&store, &folder).await {
        store
            .put(
                &object_store::path::Path::parse(&key).unwrap(),
                Vec::new().into(),
            )
            .await
            .unwrap();
    }
    // Past its age, and a few passes.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let from = log.len();
    tokio::time::sleep(PASS * 8).await;
    // As the bucket spells it (`~` escaped).
    let under = object_store::path::Path::from(folder.trim_end_matches('/'))
        .as_ref()
        .to_owned();
    let read: Vec<_> = log
        .since(from)
        .into_iter()
        .filter(|l| {
            matches!(l.op, super::listings::Op::Get | super::listings::Op::List)
                && l.key.starts_with(&under)
        })
        .collect();
    assert!(read.is_empty(), "the bodiless entries were read: {read:?}");
    assert!(matches!(
        owners_key(&store, "v", &bare).await,
        Some(OwnerObject::Record(_))
    ));
    // Its record removed by other means: its entries are cleared.
    store
        .delete(&object_store::path::Path::from(test_key(
            Family::Owners,
            &format!("v/{}", wasmkeep_storage::encode_segment(&bare)),
        )))
        .await
        .unwrap();
    assert!(owners_key(&store, "v", &bare).await.is_none());
    within(
        "the entries of the absent record cleared",
        Duration::from_secs(20),
        async || keys_under(&store, &folder).await.is_empty(),
    )
    .await;
}

/// Whether node data directory `data` keeps any file of actor `t/<name>`
/// (its database, WAL, sidecar or a copy set aside).
fn keeps_files_of(data: &Path, name: &str) -> bool {
    let dir = data.join(test_dir("t"));
    let prefix = format!("{name}.db");
    std::fs::read_dir(&dir).is_ok_and(|entries| {
        entries
            .filter_map(Result::ok)
            .any(|e| e.file_name().to_string_lossy().starts_with(&prefix))
    })
}

/// No placement at wake-up: an actor nobody holds wakes on the node its
/// request reached, so each test says which node holds what.
fn unplaced(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().placement = false;
}

/// Creates `t/<name>` through node `at` and writes it once there.
async fn create_at(at: &Node, name: &str) {
    let r = send(
        at.addr,
        "POST",
        &format!("/actor/v/maker-{name}/call?to=t/{name}&path=%2Fdurable"),
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"), "{}", r.body);
}

/// Deletes `t/<name>` through node `at` (`delete-self`), so that node
/// carries out the delete; the node that held it before keeps its file.
async fn delete_at(at: &Node, name: &str) {
    let r = send(at.addr, "POST", &format!("/actor/t/{name}/delete"), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
}

/// Waits until `t/<name>`'s record names nobody.
async fn released(store: &Arc<dyn ObjectStore>, name: &str) {
    within(
        &format!("t/{name} released"),
        Duration::from_secs(20),
        async || {
            matches!(owners_key(store, "t", name).await, Some(OwnerObject::Record(r)) if r.holder.is_none())
        },
    )
    .await;
}

/// #719: node `b` held `t/x` earlier, then the actor was deleted on `a`
/// (the collecting node, lowest id) and removed there. `b` never acquires
/// it again, so no restore of `b`'s sets its old database aside: `b`'s
/// own sweep reclaims every file of it within a few passes.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_actors_files_on_a_node_that_held_it_before_are_reclaimed() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing("a", da.path(), &store, unplaced).await;
    let b = removing("b", db.path(), &store, unplaced).await;
    settle().await;
    create_at(&b, "x").await;
    assert!(keeps_files_of(db.path(), "x"), "b holds no file of t/x");
    // Released by `b` once idle, then deleted on `a`.
    released(&store, "x").await;
    delete_at(&a, "x").await;
    let history = format!("{}/", test_key(Family::History, "t/x"));
    // `b`'s files are read before the bucket: a removal never comes back,
    // so files gone while the removal is not done went before it. Once it
    // is done, `b`'s sweep (every PASS) may reclaim them at any time, even
    // before this poll sees the removal.
    within("t/x removed", Duration::from_secs(40), async || {
        let kept = keeps_files_of(db.path(), "x");
        let removed = owners_key(&store, "t", "x").await.is_none()
            && keys_under(&store, &history).await.is_empty();
        assert!(kept || removed, "b's files of t/x went before the removal");
        removed
    })
    .await;
    within(
        "b's files of the removed t/x reclaimed",
        Duration::from_secs(20),
        async || !keeps_files_of(db.path(), "x"),
    )
    .await;
    // Counted once (the nodes share the process: `a` removed its own files
    // with the removal, not by a reclaim).
    let page = metrics_page().await;
    assert_eq!(metric(&page, "wasmkeep_local_reclaimed_total"), 1, "{page}");
    assert!(metric(&page, "wasmkeep_local_reclaimed_bytes_total") > 0);
}

/// This process's metrics page.
async fn metrics_page() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve_metrics(
        listener,
        None,
        std::future::pending(),
    ));
    get_raw(addr, "/metrics").await.1
}

/// The value of the unlabelled series `name` on `page`.
fn metric(page: &str, name: &str) -> u64 {
    page.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no {name}"))
        .trim()
        .parse()
        .unwrap()
}

/// Writes to `t/<name>`'s database on the node whose data directory is
/// `data`, outside replication (a write the bucket never had, as a batched
/// class's plain write left by a crash): its sidecar no longer matches.
fn write_locally(data: &Path, name: &str) {
    let root = StateRoot::new("", "default", "default");
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(data),
        wasmkeep_storage::StateDir {
            dir: root.local(wasmkeep_storage::encode_segment),
            scratch: root.scratch(wasmkeep_storage::encode_segment),
            tenant: "default".into(),
        },
    );
    let mut db = storage.open("t", name).unwrap();
    db.exec("CREATE TABLE IF NOT EXISTS never_uploaded (x)", &[])
        .unwrap();
    db.exec("INSERT INTO never_uploaded VALUES (1)", &[])
        .unwrap();
}

/// Raises the app's generation floor to `generation`, as removals would:
/// upward only, by conditional writes, keeping `markers none` (#732: a
/// blind write of `markers kept` over it is a downgrade no writer makes
/// of an existing floor, and a node then refuses, by design, to seed a
/// new actor).
async fn raise_floor(store: &Arc<dyn ObjectStore>, generation: u64) {
    use wasmkeep_cluster::generation_floor::{self as gf, GenerationFloor, Markers};
    let root = StateRoot::new("", "default", "default");
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let to = GenerationFloor {
        generation,
        markers: Markers::None,
    };
    assert_eq!(gf::raise(&bucket, &gf::key(&root), to).await.unwrap(), to);
}

/// An actor deleted and removed, then created again: its generations begin above
/// every one that it had. Objects of its first life that land only then, with
/// transactions far past its new head, prove nothing and restore nothing: another
/// node serves the new life.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_created_again_ignores_what_its_first_life_left() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing("a", da.path(), &store, unplaced).await;
    let b = removing("b", db.path(), &store, unplaced).await;
    settle().await;
    create_at(&a, "x").await;
    for n in 2..=70u32 {
        let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, &*n.to_string()));
    }
    let history = format!("{}/", test_key(Family::History, "t/x"));
    let mut first = Vec::new();
    for key in keys_under(&store, &history).await {
        let body = store.get(&key.as_str().into()).await.unwrap();
        first.push((key, body.bytes().await.unwrap()));
    }
    assert!(first.iter().any(|(key, _)| key.contains("/snapshot/")));
    let before = record_generation(&store, "x").await.unwrap();
    delete_at(&a, "x").await;
    within("t/x removed", Duration::from_secs(40), async || {
        owners_key(&store, "t", "x").await.is_none()
            && keys_under(&store, &history).await.is_empty()
    })
    .await;
    create_at(&a, "x").await;
    let again = record_generation(&store, "x").await.unwrap();
    assert!(again > before, "generation {again} after {before}");
    released(&store, "x").await;
    for (key, body) in first {
        store.put(&key.as_str().into(), body.into()).await.unwrap();
    }
    let r = send(b.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    assert!(keeps_files_of(db.path(), "x"), "b did not wake t/x");
}

/// #732: an app whose generation floor is far above any history (many
/// removals raise it: 311 after a 24 h soak) gives a new actor its first
/// record just above the floor, and the actor wakes on another node above
/// that.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_actor_starts_just_above_a_floor_far_above_any_history() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing("a", da.path(), &store, unplaced).await;
    let b = removing("b", db.path(), &store, unplaced).await;
    settle().await;
    // The first acquisition of the app gives it its floor, `markers none`.
    create_at(&a, "first").await;
    raise_floor(&store, 1_000).await;
    create_at(&a, "fresh").await;
    assert_eq!(record_generation(&store, "fresh").await, Some(1_001));
    released(&store, "fresh").await;
    assert!(!keeps_files_of(db.path(), "fresh"));
    let r = send(b.addr, "POST", "/actor/t/fresh/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    let woken = record_generation(&store, "fresh").await.unwrap();
    assert!(woken > 1_001, "woken on b at {woken}, not above 1001");
    assert!(keeps_files_of(db.path(), "fresh"), "b did not wake t/fresh");
}

/// #719, the job's guards: `b` held four actors. `t/hist` lost its record
/// but still has its history (its record deleted alone, as no removal
/// leaves it); `t/rec` lost its history but still has its record;
/// `t/dirty` was written on `b` after its last upload
/// (a write the bucket never had), then deleted and removed; `t/gone` was
/// deleted and removed. Once `b` reclaimed `t/gone`'s files, and a few
/// passes more, the other two are still there.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_with_a_history_or_writes_never_uploaded_is_kept() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing("a", da.path(), &store, unplaced).await;
    let b = removing("b", db.path(), &store, unplaced).await;
    settle().await;
    for name in ["hist", "rec", "dirty", "gone"] {
        create_at(&b, name).await;
    }
    for name in ["hist", "rec", "dirty", "gone"] {
        released(&store, name).await;
    }
    // `t/rec`: its history deleted, its record kept.
    let rec_history = format!("{}/", test_key(Family::History, "t/rec"));
    for key in keys_under(&store, &rec_history).await {
        store.delete(&key.as_str().into()).await.unwrap();
    }
    write_locally(db.path(), "dirty");
    delete_at(&a, "dirty").await;
    delete_at(&a, "gone").await;
    let record = object_store::path::Path::from(test_key(Family::Owners, "t/hist"));
    store.delete(&record).await.unwrap();
    let history = format!("{}/", test_key(Family::History, "t/hist"));
    assert!(!keys_under(&store, &history).await.is_empty());
    within(
        "b's files of the removed t/gone reclaimed",
        Duration::from_secs(60),
        async || !keeps_files_of(db.path(), "gone"),
    )
    .await;
    let dirty = format!("{}/", test_key(Family::History, "t/dirty"));
    within("t/dirty removed", Duration::from_secs(40), async || {
        owners_key(&store, "t", "dirty").await.is_none()
            && keys_under(&store, &dirty).await.is_empty()
    })
    .await;
    tokio::time::sleep(PASS * 8).await;
    assert!(
        keeps_files_of(db.path(), "hist"),
        "b's copy of t/hist, whose history is still in the bucket, was removed"
    );
    assert!(
        keeps_files_of(db.path(), "dirty"),
        "b's copy of t/dirty, with a write the bucket never had, was removed"
    );
    assert!(
        keeps_files_of(db.path(), "rec"),
        "b's copy of t/rec, whose record is still in the bucket, was removed"
    );
}

/// #719, the root: `b` replicated `t/x` to one bucket, then was given
/// another (its data directory kept). There `t/x` has no record and no
/// history, and the generation floor is far above `b`'s copy: still the
/// copy is not this root's, so it is kept, while `t/gone`, written to the
/// new root and removed there, is reclaimed.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_written_to_another_bucket_root_is_kept() {
    let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    {
        let b = removing("b", db.path(), &first, unplaced).await;
        settle().await;
        create_at(&b, "x").await;
        released(&first, "x").await;
    }
    assert!(keeps_files_of(db.path(), "x"));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = removing("a", da.path(), &store, unplaced).await;
    let b = removing("b", db.path(), &store, unplaced).await;
    settle().await;
    create_at(&b, "gone").await;
    released(&store, "gone").await;
    // Far above `b`'s copy of `t/x`, as many removals there would raise it.
    raise_floor(&store, 1_000).await;
    delete_at(&a, "gone").await;
    within(
        "b's files of the removed t/gone reclaimed",
        Duration::from_secs(60),
        async || !keeps_files_of(db.path(), "gone"),
    )
    .await;
    tokio::time::sleep(PASS * 8).await;
    assert!(owners_key(&store, "t", "x").await.is_none());
    assert!(
        keeps_files_of(db.path(), "x"),
        "b's copy of t/x, written to another bucket root, was removed"
    );
}

/// #719, the other side: `b` keeps a stale copy of `t/live`, an actor
/// still live (written on `a` since). A removal raises the app's
/// generation floor above `b`'s copy, as the removal of `t/gone` (held by
/// `b` too) does here: once `b` reclaimed `t/gone`'s files, so its sweep
/// passed over both, `t/live`'s copy is still there.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_actors_stale_copy_on_another_node_is_kept() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing("a", da.path(), &store, unplaced).await;
    let b = removing("b", db.path(), &store, unplaced).await;
    settle().await;
    create_at(&b, "live").await;
    create_at(&b, "gone").await;
    assert!(
        keeps_files_of(db.path(), "live"),
        "b holds no file of t/live"
    );
    assert!(
        keeps_files_of(db.path(), "gone"),
        "b holds no file of t/gone"
    );
    released(&store, "live").await;
    released(&store, "gone").await;
    let b_generation = match owners_key(&store, "t", "live").await {
        Some(OwnerObject::Record(r)) => r.generation,
        other => panic!("{other:?}"),
    };
    // Written on `a` since: `b`'s copy is behind the bucket's head.
    let r = send(a.addr, "POST", "/actor/t/live/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    delete_at(&a, "gone").await;
    within(
        "b's files of the removed t/gone reclaimed",
        Duration::from_secs(60),
        async || !keeps_files_of(db.path(), "gone"),
    )
    .await;
    // A few passes more, over `t/live`'s copy too.
    tokio::time::sleep(PASS * 5).await;
    assert!(
        generation_floor(&store).await > b_generation,
        "the floor never rose above b's copy of t/live"
    );
    assert!(
        keeps_files_of(db.path(), "live"),
        "b's copy of the live t/live was removed"
    );
    // And it still answers, from the bucket, on the node that kept it.
    let r = send(b.addr, "GET", "/actor/t/live/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}

/// The marker of the bucket root in `data`'s folder of databases.
fn marker_of(data: &Path) -> std::path::PathBuf {
    data.join(StateRoot::new("", "default", "default").local(wasmkeep_storage::encode_segment))
        .join(".reclaim")
}

/// #719, a stay on another root: `b` ran on the first root (its marker
/// written), then on `second` (started by `on_second`), where it wrote
/// `t/x`, then on the first root again. There `t/x` has no record and no
/// history and the floor is far above it, but its copy was written on the
/// other root: kept, while `t/gone`, written back on the first root and
/// removed there, is reclaimed.
async fn back_on_the_first_root(on_second: impl AsyncFnOnce(&Path) -> Node) {
    let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing("a", da.path(), &first, unplaced).await;
    {
        let _b = removing("b", db.path(), &first, unplaced).await;
        settle().await;
        within("b's marker", Duration::from_secs(10), async || {
            marker_of(db.path()).exists()
        })
        .await;
    }
    {
        let b = on_second(db.path()).await;
        settle().await;
        create_at(&b, "x").await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(keeps_files_of(db.path(), "x"));
    let b = removing("b", db.path(), &first, unplaced).await;
    settle().await;
    create_at(&b, "gone").await;
    released(&first, "gone").await;
    raise_floor(&first, 1_000).await;
    delete_at(&a, "gone").await;
    within(
        "b's files of the removed t/gone reclaimed",
        Duration::from_secs(60),
        async || !keeps_files_of(db.path(), "gone"),
    )
    .await;
    tokio::time::sleep(PASS * 8).await;
    assert!(owners_key(&first, "t", "x").await.is_none());
    assert!(
        keeps_files_of(db.path(), "x"),
        "b's copy of t/x, written while on another root, was removed back on the first"
    );
}

/// [`back_on_the_first_root`], the second root an app below the upgrade
/// floor of 0.15 (its nodes of 0.14), where the sweep reads nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_written_on_a_root_below_0_15_is_kept_back_on_the_first() {
    back_on_the_first_root(async |data: &Path| {
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        removing("b", data, &second, |config| {
            unplaced(config);
            config.cluster.as_mut().unwrap().version = Some("0.14.0".to_owned());
        })
        .await
    })
    .await;
}

/// [`back_on_the_first_root`], the second root another prefix whose id
/// object cannot be read, so no pass there ever confirms the root.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_written_on_a_root_never_confirmed_is_kept_back_on_the_first() {
    back_on_the_first_root(async |data: &Path| {
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        second
            .put(
                &object_store::path::Path::from("other/apps/default/default/reclaim-root"),
                b"not an id".to_vec().into(),
            )
            .await
            .unwrap();
        removing_under("b", data, &second, "other", unplaced).await
    })
    .await;
}

/// #669: more ended actors than one pass takes (2,400 against its 1,000),
/// most in class `t` and three in class `v`, which sorts after it. The
/// passes take the classes in turn, so `v`'s actors go in the first round
/// instead of after `t`'s whole backlog; a pass cut short by its cap is
/// followed by the next at once, so the backlog falls with no pause of a
/// pass period while it lasts; and the generation floor is read and
/// written once per round of removals, not once per removal (the records
/// are at many generations, so a removal of its own would raise it often).
#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_larger_than_a_pass_falls_class_by_class_with_no_pause() {
    const T: usize = 2_400;
    const PERIOD: Duration = Duration::from_secs(8);
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (store, log) = super::generation_floor::counting(&shared);
    shared
        .put(
            &object_store::path::Path::from(wasmkeep_cluster::app_format::floor::relative_key(
                "default", "default",
            )),
            wasmkeep_cluster::app_format::floor::encode(wasmkeep_cluster::removal::SINCE).into(),
        )
        .await
        .unwrap();
    markers_cleaned(&shared, "default", "default").await;
    // Released records that never wrote (an empty history), each with its
    // entry: ended, and removable once their records are old enough.
    let seed = |class: &'static str, name: String, generation: u64| {
        let shared = Arc::clone(&shared);
        async move {
            let owner = object_store::path::Path::from(test_key(
                Family::Owners,
                &format!("{class}/{name}"),
            ));
            let entry = object_store::path::Path::from(test_key(
                Family::Ended,
                &format!("{class}/{name}/{generation:020}"),
            ));
            let released = format!("wasmkeep-owner 1\n- -\n{generation}\n");
            shared
                .put(&owner, released.into_bytes().into())
                .await
                .unwrap();
            shared.put(&entry, Vec::new().into()).await.unwrap();
        }
    };
    // `v`'s first, so they are never younger than `t`'s.
    for i in 0..3 {
        seed("v", format!("w{i}"), 4).await;
    }
    let mut puts = Vec::new();
    for i in 0..T {
        puts.push(seed("t", format!("n{i:05}"), 4 + (i as u64 % 97)));
    }
    futures_util::future::join_all(puts).await;
    let data = tempfile::tempdir().unwrap();
    // A pass every 8 s (the age, shorter than the expiry's period).
    let _a = removing("a", data.path(), &store, |config| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.expiry_every = Duration::from_secs(600);
        cluster.ended_record_age = PERIOD;
    })
    .await;
    let left = async |class: &str| {
        keys_under(&shared, &format!("{}/", test_key(Family::Owners, class)))
            .await
            .len()
    };
    // Sampled every 100 ms until the backlog is gone.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(240);
    let mut last = (T, tokio::time::Instant::now());
    let mut longest_stall = Duration::ZERO;
    loop {
        let (t, v) = (left("t").await, left("v").await);
        let now = tokio::time::Instant::now();
        if t < last.0 {
            last = (t, now);
        } else if t < T {
            // Removals started: no progress for how long.
            longest_stall = longest_stall.max(now - last.1);
        }
        if t == 0 && v == 0 {
            break;
        }
        assert!(
            now < deadline,
            "the backlog never fell: {t} of t and {v} of v left"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        longest_stall < PERIOD / 2,
        "the backlog stood still for {longest_stall:?} while it lasted: a pause between passes"
    );
    let seen = log.take();
    // In the order the records were deleted: how many of `t`'s went
    // before the last of `v`'s.
    let (t_owners, v_owners) = (
        format!("{}/", test_key(Family::Owners, "t")),
        format!("{}/", test_key(Family::Owners, "v")),
    );
    let deleted: Vec<&String> = seen
        .iter()
        .filter(|(method, _)| *method == "DELETE")
        .map(|(_, key)| key)
        .collect();
    let last_v = deleted
        .iter()
        .rposition(|key| key.starts_with(&v_owners))
        .expect("v's records were deleted");
    let t_before = deleted[..last_v]
        .iter()
        .filter(|key| key.starts_with(&t_owners))
        .count();
    assert!(
        t_before < 1_000,
        "v's actors went only once {t_before} of t's had gone: not in turn"
    );
    let floor = seen
        .iter()
        .filter(|(_, key)| key.ends_with("/generation-floor"))
        .count();
    assert!(
        floor < T / 4,
        "{floor} requests of the generation floor for {T} removals"
    );
}

/// Amendment 26: a round of the removal pass never makes the first raise
/// of an app's generation floor, since a floor above 0 turns off the
/// adoption of a local database over an empty history (ADR 0054, section
/// 4). An actor that never wrote to the bucket but has a database on the
/// collecting node that was never uploaded, in an app whose floor is 0,
/// keeps its record: its restore adopts that database and the removal
/// judges it not ended, as before 0.17.
#[tokio::test(flavor = "multi_thread")]
async fn a_round_leaves_a_never_uploaded_local_database_to_be_adopted() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store
        .put(
            &object_store::path::Path::from(wasmkeep_cluster::app_format::floor::relative_key(
                "default", "default",
            )),
            wasmkeep_cluster::app_format::floor::encode(wasmkeep_cluster::removal::SINCE).into(),
        )
        .await
        .unwrap();
    markers_cleaned(&store, "default", "default").await;
    let owner = object_store::path::Path::from(test_key(Family::Owners, "t/x"));
    store
        .put(&owner, b"wasmkeep-owner 1\n- -\n4\n".to_vec().into())
        .await
        .unwrap();
    let entry = object_store::path::Path::from(test_key(Family::Ended, &format!("t/x/{:020}", 4)));
    store.put(&entry, Vec::new().into()).await.unwrap();
    let data = tempfile::tempdir().unwrap();
    write_locally(data.path(), "x");
    joined_before_0_19(data.path());
    // The record old enough for the removal before the node starts.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let _a = removing("a", data.path(), &store, |_| {}).await;
    // Many passes (every 300 ms, a second's age).
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(
        owners_key(&store, "t", "x").await.is_some(),
        "t/x was removed although its never-uploaded database was on the node"
    );
    assert_eq!(generation_floor(&store).await, 0);
}

/// The app's state as a node of 0.15 left it, its generation floor at
/// `floor`, and the ended actors `t/<name>` (records released at their
/// generation, never written, each with its entry).
async fn ended_actors(store: &Arc<dyn ObjectStore>, floor: u64, names: &[(&str, u64)]) {
    ended_actors_in(store, "t", floor, names).await;
}

/// [`ended_actors`], the actors of `class`.
async fn ended_actors_in(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    floor: u64,
    names: &[(&str, u64)],
) {
    store
        .put(
            &object_store::path::Path::from(wasmkeep_cluster::app_format::floor::relative_key(
                "default", "default",
            )),
            wasmkeep_cluster::app_format::floor::encode(wasmkeep_cluster::removal::SINCE).into(),
        )
        .await
        .unwrap();
    let root = StateRoot::new("", "default", "default");
    let key = object_store::path::Path::from(wasmkeep_cluster::generation_floor::key(&root));
    let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
        generation: floor,
        markers: wasmkeep_cluster::generation_floor::Markers::None,
    };
    store.put(&key, floor.encode().into()).await.unwrap();
    for (name, generation) in names {
        let owner =
            object_store::path::Path::from(test_key(Family::Owners, &format!("{class}/{name}")));
        store
            .put(
                &owner,
                format!("wasmkeep-owner 1\n- -\n{generation}\n")
                    .into_bytes()
                    .into(),
            )
            .await
            .unwrap();
        let entry = object_store::path::Path::from(test_key(
            Family::Ended,
            &format!("{class}/{name}/{generation:020}"),
        ));
        store.put(&entry, Vec::new().into()).await.unwrap();
    }
}

/// The generation of `t/<name>`'s record, if it is a record.
async fn record_generation(store: &Arc<dyn ObjectStore>, name: &str) -> Option<u64> {
    match owners_key(store, "t", name).await {
        Some(OwnerObject::Record(r)) => Some(r.generation),
        _ => None,
    }
}

/// Amendment 26: an app recreated since the collecting node started (its
/// `recreated` marker written then) is another incarnation, whose floor
/// this node's removals must not rest on: neither the round's raise nor a
/// removal is made, and its ended actors keep their records.
#[tokio::test(flavor = "multi_thread")]
async fn no_removal_runs_once_the_app_was_recreated_since_the_node_started() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    ended_actors(&store, 3, &[("x", 4), ("y", 6)]).await;
    // Written before the node starts, its runtime at the app's epoch from
    // before (as the harness's config gives it).
    store
        .put(
            &object_store::path::Path::from("apps/default/default/recreated"),
            b"recreated by the test".to_vec().into(),
        )
        .await
        .unwrap();
    let data = tempfile::tempdir().unwrap();
    let _a = removing("a", data.path(), &store, |_| {}).await;
    // Many passes (every 300 ms, a second's age).
    tokio::time::sleep(Duration::from_secs(8)).await;
    for name in ["x", "y"] {
        assert!(
            owners_key(&store, "t", name).await.is_some(),
            "t/{name} was removed by a node of the app's earlier incarnation"
        );
    }
    assert_eq!(generation_floor(&store).await, 3, "the floor was raised");
}

/// Amendment 26: a round whose raise of the floor got no answer (here the
/// floor reads absent) starts none of its jobs. Each would acquire its
/// actor, fail at its own raise and release it, which writes the record
/// again and puts its removal off by a whole `ended_record_age`. Once the
/// floor reads again, the actors are removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_round_whose_raise_failed_starts_no_job() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    ended_actors(&shared, 3, &[]).await;
    let (store, hide) = super::generation_floor::floor_hiding(&shared);
    let data = tempfile::tempdir().unwrap();
    let _a = removing("a", data.path(), &store, |_| {}).await;
    hide.store(usize::MAX, std::sync::atomic::Ordering::SeqCst);
    // The actors ended once the floor reads absent.
    ended_actors(&shared, 3, &[("x", 4), ("y", 6)]).await;
    // Many passes (every 300 ms, a second's age).
    tokio::time::sleep(Duration::from_secs(6)).await;
    for (name, generation) in [("x", 4), ("y", 6)] {
        assert_eq!(
            record_generation(&shared, name).await,
            Some(generation),
            "t/{name} was acquired though its round's raise failed"
        );
    }
    hide.store(0, std::sync::atomic::Ordering::SeqCst);
    within("x and y removed", Duration::from_secs(30), async || {
        owners_key(&shared, "t", "x").await.is_none()
            && owners_key(&shared, "t", "y").await.is_none()
    })
    .await;
}

/// Where [`a_collector_killed_in_a_round`] kills the collecting node, in a
/// round of its removal pass (ADR 0054, amendment 26).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KillAt {
    /// Right after the round's raise of the generation floor answered,
    /// before any job of the round sent a request.
    RoundRaise,
    /// Right after the round's second mark landed: mid-batch, with the
    /// round's other jobs at their acquisition or their mark.
    SecondMark,
    /// At the round's first delete of a mark, which never lands.
    MarkDelete,
}

/// What the order checks of [`Watched`] found, shared by every node.
#[derive(Debug, Default)]
struct Watch {
    /// Per ownership key: the highest generation written to it, and
    /// whether a mark wrote it.
    highest: std::sync::Mutex<std::collections::HashMap<String, (u64, bool)>>,
    /// Every break of the order seen, in words.
    broken: std::sync::Mutex<Vec<String>>,
}

impl Watch {
    fn broke(&self, what: String) {
        self.broken.lock().unwrap().push(what);
    }

    fn broken(&self) -> Vec<String> {
        self.broken.lock().unwrap().clone()
    }

    /// `object` landed at `key`: a record is above every generation the
    /// key held before (or the same, not after a mark: a renewal or a
    /// release), a mark at least the highest.
    fn wrote(&self, key: &str, object: &OwnerObject) {
        let (generation, mark) = match object {
            OwnerObject::Record(r) => (r.generation, false),
            OwnerObject::Removed(m) => (m.generation, true),
        };
        let mut highest = self.highest.lock().unwrap();
        let before = highest.get(key).copied().unwrap_or((0, false));
        let reused = generation < before.0 || (!mark && before.1 && generation == before.0);
        if reused {
            self.broke(format!(
                "{key}: {} at {generation} written over {} at {}",
                if mark { "a mark" } else { "a record" },
                if before.1 { "a mark" } else { "a record" },
                before.0
            ));
        }
        if generation >= before.0 {
            highest.insert(key.to_owned(), (generation, mark));
        }
    }
}

/// The node killed, once its trigger fired: every request it sends from
/// then on fails, none lands.
#[derive(Debug, Default)]
struct Killed {
    armed: AtomicBool,
    dead: AtomicBool,
    marks: AtomicUsize,
}

/// A store over the shared bucket that checks the order of a removal at
/// the bucket, as each request lands: a mark at *G* is written, and a mark
/// at *G* deleted, only while the app's generation floor is at least *G*
/// (ADR 0054, section 4, step 3), and no generation of an actor of class
/// `v` is written again after a removal ([`Watch::wrote`]). With `kill`,
/// the node is killed at that point of a round.
#[derive(Debug, Clone)]
struct Watched {
    inner: Arc<dyn ObjectStore>,
    watch: Arc<Watch>,
    kill: Option<(KillAt, Arc<Killed>)>,
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Watched({})", self.inner)
    }
}

impl Watched {
    fn over(
        inner: &Arc<dyn ObjectStore>,
        watch: &Arc<Watch>,
        kill: Option<(KillAt, Arc<Killed>)>,
    ) -> Arc<dyn ObjectStore> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            watch: Arc::clone(watch),
            kill,
        })
    }

    fn owners(key: &str) -> bool {
        key.starts_with(&format!("{}/", test_key(Family::Owners, "v")))
    }

    fn dead(&self) -> bool {
        self.kill
            .as_ref()
            .is_some_and(|(_, k)| k.dead.load(Ordering::SeqCst))
    }

    /// Whether the node dies at this request: `at` is its point, and the
    /// trigger is armed.
    fn dies_at(&self, at: KillAt) -> bool {
        match &self.kill {
            Some((kill, k)) if *kill == at && k.armed.load(Ordering::SeqCst) => {
                if at == KillAt::SecondMark && k.marks.fetch_add(1, Ordering::SeqCst) + 1 < 2 {
                    return false;
                }
                k.dead.store(true, Ordering::SeqCst);
                true
            }
            _ => false,
        }
    }

    fn killed() -> object_store::Error {
        object_store::Error::Generic {
            store: "killed",
            source: "the node was killed".into(),
        }
    }

    /// The app's generation floor as the bucket holds it now (0: none).
    async fn floor(&self) -> u64 {
        let root = StateRoot::new("", "default", "default");
        let key = object_store::path::Path::from(wasmkeep_cluster::generation_floor::key(&root));
        match self.inner.get(&key).await {
            Ok(got) => {
                wasmkeep_cluster::generation_floor::decode(Some(&got.bytes().await.unwrap()))
                    .unwrap()
                    .generation
            }
            Err(_) => 0,
        }
    }

    /// One delete of `location`, its order checked.
    async fn delete_one(
        self,
        location: object_store::Result<object_store::path::Path>,
    ) -> object_store::Result<object_store::path::Path> {
        let location = location?;
        if self.dead() {
            return Err(Self::killed());
        }
        if Self::owners(location.as_ref()) {
            if self.dies_at(KillAt::MarkDelete) {
                return Err(Self::killed());
            }
            if let Ok(got) = self.inner.get(&location).await
                && let Some(OwnerObject::Removed(mark)) =
                    OwnerObject::decode(&got.bytes().await.unwrap())
            {
                let floor = self.floor().await;
                if floor < mark.generation {
                    self.watch.broke(format!(
                        "{location}: its mark at {} deleted over a floor at {floor}",
                        mark.generation
                    ));
                }
            }
        }
        self.inner.delete(&location).await.map(|()| location)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Watched {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.dead() {
            return Err(Self::killed());
        }
        let object = if Self::owners(location.as_ref()) {
            OwnerObject::decode(&bytes::Bytes::from(payload.clone()))
        } else {
            None
        };
        if let Some(OwnerObject::Removed(mark)) = &object {
            let floor = self.floor().await;
            if floor < mark.generation {
                self.watch.broke(format!(
                    "{location}: a mark at {} written over a floor at {floor}",
                    mark.generation
                ));
            }
        }
        let put = self.inner.put_opts(location, payload, opts).await;
        if put.is_ok() {
            if let Some(object) = &object {
                self.watch.wrote(location.as_ref(), object);
                if matches!(object, OwnerObject::Removed(_)) {
                    self.dies_at(KillAt::SecondMark);
                }
            }
            if location.as_ref().ends_with("/generation-floor") {
                self.dies_at(KillAt::RoundRaise);
            }
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        if self.dead() {
            return Err(Self::killed());
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if self.dead() {
            return Err(Self::killed());
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if self.dead() {
            return Err(Self::killed());
        }
        self.inner.get_ranges(location, ranges).await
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
        let this = self.clone();
        locations
            .then(move |location| this.clone().delete_one(location))
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        if self.dead() {
            return futures_util::stream::once(async { Err(Self::killed()) }).boxed();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        if self.dead() {
            return Err(Self::killed());
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        if self.dead() {
            return Err(Self::killed());
        }
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        if self.dead() {
            return Err(Self::killed());
        }
        self.inner.rename_opts(from, to, options).await
    }
}

/// #669, amendment 26, the collector killed at the worst points of a
/// round: eight ended actors of class `v`, at generations 4 to 11 over a
/// floor at 3, all due in the same round of the collecting node `a`. `a`
/// is killed at `kill` (every request it sends from then on fails, none
/// lands); `b` collects while it is gone, the marks it left are aged past
/// their staleness (as 41 s would), and `a` starts again on its data,
/// with nothing of the round in memory. At the bucket, as each request
/// lands, no mark at *G* is written or deleted while the floor is below
/// *G*, and no generation of an actor is written again after its removal.
/// Then each actor is woken on `b`, above every generation it had. A
/// round whose jobs skipped their raise before its own had answered, or
/// trusted a raise that never landed, writes a mark over a lower floor.
async fn a_collector_killed_in_a_round(kill: KillAt) {
    let names: Vec<(String, u64)> = (0..8u64).map(|i| (format!("k{i}"), 4 + i)).collect();
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let named: Vec<(&str, u64)> = names.iter().map(|(n, g)| (n.as_str(), *g)).collect();
    ended_actors_in(&shared, "v", 3, &named).await;
    let watch = Arc::new(Watch::default());
    let killed = Arc::new(Killed::default());
    let (data_a, data_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = removing(
        "a",
        data_a.path(),
        &Watched::over(&shared, &watch, Some((kill, Arc::clone(&killed)))),
        |_| {},
    )
    .await;
    killed.armed.store(true, Ordering::SeqCst);
    within(
        "a killed in a round of its pass",
        Duration::from_secs(30),
        async || killed.dead.load(Ordering::SeqCst),
    )
    .await;
    let b = removing(
        "b",
        data_b.path(),
        &Watched::over(&shared, &watch, None),
        |_| {},
    )
    .await;
    drop(a);
    // The marks `a` left: stale once 41 s passed (`stale_mark_ms`), aged
    // here instead. Nothing of `a` can land any more.
    let mut left = 0;
    for (name, _) in &names {
        if let Some(OwnerObject::Removed(mark)) = owners_key(&shared, "v", name).await {
            left += 1;
            let aged = Mark {
                generation: mark.generation,
                at_ms: now_ms() - 600_000,
            };
            let key =
                object_store::path::Path::from(test_key(Family::Owners, &format!("v/{name}")));
            shared.put(&key, aged.encode().into()).await.unwrap();
        }
    }
    if kill != KillAt::RoundRaise {
        assert!(left > 0, "no mark left by a killed at {kill:?}");
    }
    let _a = removing(
        "a",
        data_a.path(),
        &Watched::over(&shared, &watch, None),
        |_| {},
    )
    .await;
    // Every mark finished and every released record removed; a record
    // `a` acquired before it died stays, held, until a request.
    within(
        "the round's actors removed or held",
        Duration::from_secs(60),
        async || {
            for (name, _) in &names {
                match owners_key(&shared, "v", name).await {
                    None => {}
                    Some(OwnerObject::Record(r)) if r.holder.is_some() => {}
                    Some(_) => return false,
                }
            }
            true
        },
    )
    .await;
    let mut removed = 0;
    for (name, _) in &names {
        if owners_key(&shared, "v", name).await.is_none() {
            removed += 1;
        }
    }
    assert!(removed > 0, "no actor of the round was removed");
    for (name, generation) in &names {
        within(
            &format!("v/{name} woken on b"),
            Duration::from_secs(30),
            async || {
                send(b.addr, "POST", &format!("/actor/v/{name}/durable"), "")
                    .await
                    .status
                    == 200
            },
        )
        .await;
        match owners_key(&shared, "v", name).await {
            Some(OwnerObject::Record(r)) => assert!(
                r.generation > *generation,
                "v/{name} woken at {}, not above {generation}",
                r.generation
            ),
            other => panic!("v/{name}: {other:?}"),
        }
    }
    assert_eq!(watch.broken(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collector_killed_right_after_its_rounds_raise_breaks_no_order() {
    a_collector_killed_in_a_round(KillAt::RoundRaise).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collector_killed_mid_round_after_two_marks_breaks_no_order() {
    a_collector_killed_in_a_round(KillAt::SecondMark).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collector_killed_at_its_first_mark_delete_breaks_no_order() {
    a_collector_killed_in_a_round(KillAt::MarkDelete).await;
}

/// The app's upgrade floor record, written as 0.`minor`.
async fn upgrade_floor_at(store: &Arc<dyn ObjectStore>, minor: u32) {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    store
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(Minor { major: 0, minor }).into(),
        )
        .await
        .unwrap();
}

/// How many idle expiry visits kept an actor as deleted, in this process
/// (nextest runs each test in a process of its own).
async fn kept_deleted() -> u64 {
    metrics_page()
        .await
        .lines()
        .find_map(|l| {
            l.strip_prefix("wasmkeep_expiry_kept_total{reason=\"deleted\"} ")
                .map(|v| v.trim().parse().unwrap())
        })
        .unwrap_or(0)
}

/// #724, item 2: during a rolling upgrade (the app's upgrade floor at
/// 0.14, so the gate of `records-removed` is closed), idle expiry visits
/// a deleted actor and keeps it as deleted. Once the gate opens, a later
/// visit removes it. Before, the visit with the gate closed remembered
/// the version its release wrote, and every later visit skipped the
/// actor until the collecting node restarted.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_visited_while_the_gate_is_closed_is_removed_once_it_opens() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    upgrade_floor_at(&store, 14).await;
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        config
            .expire_after_idle
            .insert("v".into(), Duration::from_secs(1));
    })
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/v/gated/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    request_delete_of(&store, "v", "gated").await;
    within(
        "an expiry visit that keeps v/gated as deleted",
        Duration::from_secs(30),
        async || kept_deleted().await > 0,
    )
    .await;
    // Nothing but expiry finds it: no entry for the removal pass.
    let ended = format!("{}/", test_key(Family::Ended, "v/gated"));
    for key in keys_under(&store, &ended).await {
        store.delete(&key.as_str().into()).await.unwrap();
    }
    upgrade_floor_at(&store, 15).await;
    // The gate as last read stands for a minute at most.
    let history = format!("{}/", test_key(Family::History, "v/gated"));
    within("v/gated removed", Duration::from_secs(90), async || {
        owners_key(&store, "v", "gated").await.is_none()
            && keys_under(&store, &history).await.is_empty()
    })
    .await;
}
