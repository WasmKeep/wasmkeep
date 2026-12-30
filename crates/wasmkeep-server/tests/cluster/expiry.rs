//! Idle expiry (ADR 0028, section 4): the collecting node (the lowest live
//! id) deletes an actor idle past its class's limit, and keeps one in use,
//! one with a pending alarm, and one woken while the expiry was under way.
//! A parked room with an open socket: `websockets.rs`.

use super::deletes::{read, write};
use super::witness_takeover::by_record::{
    anchors, bucket_at, goes_by_record, held_at, new_minor, stamped,
};
use super::*;

/// How often the collecting node runs a pass in these tests.
const PASS: Duration = Duration::from_millis(300);

/// How long after a delete's release its second erase comes in these
/// tests (`ClusterConfig::late_landing`, 30 s as built).
const LATE_LANDING: Duration = Duration::from_secs(1);

/// A node serving the test actor as class `t`, its actors expiring after
/// `limit` idle, hibernating after `idle`.
async fn expiring(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    limit: Duration,
) -> Node {
    expiring_with(id, data, store, idle, limit, LATE_LANDING).await
}

/// [`expiring`], with `adjust` applied to its configuration last.
async fn expiring_adjusted(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    limit: Duration,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    node_configured(
        id,
        data,
        store,
        idle,
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config| {
            config.expire_after_idle.insert("t".into(), limit);
            let cluster = config.cluster.as_mut().unwrap();
            cluster.expiry_every = PASS;
            cluster.late_landing = LATE_LANDING;
            adjust(config);
        },
    )
    .await
}

/// [`expiring`], a delete's second erase `late` after its release.
async fn expiring_with(
    id: &str,
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    limit: Duration,
    late: Duration,
) -> Node {
    node_configured(
        id,
        data,
        store,
        idle,
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config| {
            config.expire_after_idle.insert("t".into(), limit);
            let cluster = config.cluster.as_mut().unwrap();
            cluster.expiry_every = PASS;
            // A delete's second erase comes this long after its release.
            cluster.late_landing = late;
        },
    )
    .await
}

/// Whether actor `t/<name>`'s history is down to a delete: the reset and
/// the snapshot at it (an expiry erases the rest).
async fn deleted(store: &Arc<dyn ObjectStore>, name: &str) -> bool {
    actor_keys(store, name).await.len() == 2
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_actor_is_deleted_and_a_busy_one_kept() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(2);
    let a = expiring("a", dirs[0].path(), &store, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &store, idle, limit).await;
    settle().await;
    write(b.addr, "idle", 3).await;
    // Woken every 400 ms, hibernating in between: its record is rewritten
    // at each wake and release, never idle for 2 s.
    let started = std::time::Instant::now();
    let mut busy = 0;
    while started.elapsed() < Duration::from_secs(6) {
        busy += 1;
        let r = send(b.addr, "POST", "/actor/t/busy/durable", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, busy.to_string().as_str()),
            "the busy actor lost its data"
        );
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    eventually("the idle actor expired", async || {
        deleted(&store, "idle").await
    })
    .await;
    assert_eq!(
        read(a.addr, "idle").await,
        "0",
        "the expired data came back"
    );
    assert_eq!(read(b.addr, "busy").await, busy.to_string());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_with_a_pending_alarm_is_kept() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let a = expiring("a", dirs[0].path(), &store, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &store, idle, limit).await;
    settle().await;
    write(b.addr, "alarmed", 2).await;
    let r = send(b.addr, "POST", "/actor/t/alarmed/alarm?in=60000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    write(b.addr, "plain", 1).await;
    // Many passes past the limit: the actor without an alarm goes, the
    // one with an alarm stays.
    eventually("the actor without an alarm expired", async || {
        deleted(&store, "plain").await
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !deleted(&store, "alarmed").await,
        "an actor with an alarm expired"
    );
    assert_eq!(read(a.addr, "alarmed").await, "2");
    let r = send(a.addr, "GET", "/actor/t/alarmed/alarm", "").await;
    assert_ne!(r.body.trim(), "none", "the alarm was lost");
}

/// A wake between the expiry's listing and its acquisition rewrites the
/// record: the acquisition finds it changed and nothing is deleted. Once
/// idle past the limit again, the actor goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_during_the_expiry_wins() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(4);
    // a collects (the lowest id); its listings of `owners/` are handed back
    // 2 s after they were taken.
    flaky.delay_owner_lists_ms.store(2_000, Ordering::SeqCst);
    let _a = expiring("a", dirs[0].path(), &seen_by_a, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &shared, idle, limit).await;
    settle().await;
    write(b.addr, "w", 2).await;
    eventually("released", async || {
        b.service.resident() == 0 && holder(&shared, "t", "w").await.is_none()
    })
    .await;
    // The record's last write, by the bucket's clock (this machine's): a
    // listing taken more than the limit after it is the first to make the
    // actor a candidate; none before can.
    let released = {
        use object_store::ObjectStoreExt as _;
        let key = object_store::path::Path::from(test_key(Family::Owners, "t/w"));
        let meta = shared.head(&key).await.unwrap();
        u64::try_from(meta.last_modified.timestamp_millis()).unwrap()
    };
    let limit_ms = u64::try_from(limit.as_millis()).unwrap();
    eventually("a listing that makes it a candidate", async || {
        flaky
            .owner_lists_taken
            .lock()
            .unwrap()
            .iter()
            .any(|t| *t > released + limit_ms)
    })
    .await;
    let done = flaky.owner_lists_done.load(Ordering::SeqCst);
    // The wake, while the listing is on its way to the expiry.
    let r = send(b.addr, "POST", "/actor/t/w/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"));
    eventually("the listing handed back", async || {
        flaky.owner_lists_done.load(Ordering::SeqCst) > done
    })
    .await;
    // The expiry's job ran on what it listed: nothing deleted.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!deleted(&shared, "w").await, "a woken actor expired");
    assert_eq!(read(b.addr, "w").await, "3", "the wake was lost");
    // Idle past the limit again, listed afresh: it goes.
    flaky.delay_owner_lists_ms.store(0, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !deleted(&shared, "w").await {
        assert!(
            started.elapsed() < limit + Duration::from_secs(10),
            "the actor never expired once idle"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A deploy that makes a class's limit longer while a pass waits for the bucket: the
/// pass does not delete by the limit it began with. Nor does it remember the actor: once
/// a limit is short enough again, it goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_that_changes_during_a_pass_counts_at_once() {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dir = tempfile::tempdir().unwrap();
    let limit = Duration::from_secs(3);
    let a = expiring("a", dir.path(), &store, Duration::from_millis(200), limit).await;
    settle().await;
    write(a.addr, "w", 2).await;
    eventually("released", async || {
        a.service.resident() == 0 && holder(&shared, "t", "w").await.is_none()
    })
    .await;
    flaky.delay_owner_lists_ms.store(4_000, Ordering::SeqCst);
    // The first pass that finds it due: two seconds past the limit when its listing is
    // answered, and still waiting for that.
    let record = object_store::path::Path::from(test_key(Family::Owners, "t/w"));
    let written = shared.head(&record).await.unwrap().last_modified;
    let written = u64::try_from(written.timestamp_millis()).unwrap();
    let due = written + 5_000;
    eventually("a pass that finds it due", async || {
        let taken = flaky.owner_lists_taken.lock().unwrap();
        taken.last().is_some_and(|at| at + 4_000 > due)
    })
    .await;
    a.service.set_expiry(&[("t".to_owned(), 86_400)].into());
    flaky.delay_owner_lists_ms.store(0, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(
        !deleted(&shared, "w").await,
        "deleted by the limit of before"
    );
    a.service.set_expiry(&[("t".to_owned(), 1)].into());
    eventually("the limit in force is applied", async || {
        deleted(&shared, "w").await
    })
    .await;
}

/// The limit changes while the job already holds the actor and restores it: read once
/// more right before the delete, it keeps the actor.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_that_changes_during_the_job_keeps_the_actor() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dir = tempfile::tempdir().unwrap();
    let limit = Duration::from_secs(1);
    let a = expiring("a", dir.path(), &store, Duration::from_millis(200), limit).await;
    settle().await;
    write(a.addr, "w", 2).await;
    eventually("released", async || {
        a.service.resident() == 0 && holder(&shared, "t", "w").await.is_none()
    })
    .await;
    // The job's listing of the history, the actor its own.
    let history = object_store::path::Path::from(test_key(Family::History, "t/w"));
    let release = loop {
        let (entered, held) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *flaky.hold_next_list_of.lock().unwrap() = Some(HeldListing {
            prefix: history.to_string(),
            entered,
            release: released,
        });
        let held = tokio::time::timeout(Duration::from_secs(20), held).await;
        held.expect("no job").unwrap();
        if holder(&shared, "t", "w").await.as_deref() == Some("a") {
            break release;
        }
        let _ = release.send(());
    };
    a.service.set_expiry(&[("t".to_owned(), 86_400)].into());
    release.send(()).unwrap();
    eventually("the job is over", async || {
        holder(&shared, "t", "w").await.is_none()
    })
    .await;
    assert!(
        !deleted(&shared, "w").await,
        "deleted by the limit of before"
    );
}

/// An expiry job that finds an alarm the listing missed (its index entry
/// gone) keeps the actor and arms the alarm on the node that collects: no
/// other node's timer has it, and no sweep would find it.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_the_listing_missed_is_armed_by_the_expiry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let _a = expiring("a", dirs[0].path(), &store, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &store, idle, limit).await;
    settle().await;
    write(b.addr, "unlisted", 2).await;
    let r = send(b.addr, "POST", "/actor/t/unlisted/alarm?in=5000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("indexed", async || {
        !index_entries_for(&store, "unlisted").await.is_empty()
    })
    .await;
    eventually("hibernated", async || b.service.resident() == 0).await;
    // The node that set the alarm stops (its timer with it), and the
    // index loses the entry: only the actor's database has the alarm.
    stop_listening(b).await;
    {
        use object_store::ObjectStoreExt as _;
        for key in index_entries_for(&store, "unlisted").await {
            store
                .delete(&object_store::path::Path::from(key))
                .await
                .unwrap();
        }
    }
    // No request to the actor from here on: any event would arm the alarm
    // itself. Until it is due, the alarm keeps the actor.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !deleted(&store, "unlisted").await,
        "an actor with an alarm expired"
    );
    // Once delivered (and cleared), the actor is idle with no alarm, and
    // the next passes delete it. An alarm never armed would keep it for
    // good.
    let started = std::time::Instant::now();
    while !deleted(&store, "unlisted").await {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the alarm the listing missed was never delivered"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// ADR 0068: an expiry that keeps the actor ran none of its code, but it restored the
/// history, and found there what the hold just before it stamped. Its release moves that
/// stamp on, as an idle pass does, so the wake after it writes no record more.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_after_an_expiry_that_kept_the_actor_writes_no_record_more() {
    let store = bucket_at(new_minor()).await;
    let dir = tempfile::tempdir().unwrap();
    let (idle, limit) = (Duration::from_millis(200), Duration::from_secs(1));
    let a = expiring_adjusted("a", dir.path(), &store, idle, limit, goes_by_record).await;
    settle().await;
    write(a.addr, "x", 2).await;
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=600000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("indexed", async || {
        !index_entries_for(&store, "x").await.is_empty()
    })
    .await;
    eventually("released", async || {
        a.service.resident() == 0 && held_at(&store).await.0.is_none()
    })
    .await;
    let (head, written, _) = stamped(&store).await;
    // Only the actor's database has the alarm now.
    for key in index_entries_for(&store, "x").await {
        use object_store::ObjectStoreExt as _;
        let key = object_store::path::Path::from(key);
        store.delete(&key).await.unwrap();
    }
    eventually("the expiry judged it", async || {
        let (holder, generation) = held_at(&store).await;
        holder.is_none() && generation > written
    })
    .await;
    assert!(!deleted(&store, "x").await);
    let (_, generation) = held_at(&store).await;
    let (at, stamp, _) = stamped(&store).await;
    assert_eq!((at, stamp), (head, generation));
    let before = anchors().await;
    assert_eq!(read(a.addr, "x").await, "2");
    assert_eq!(anchors().await, before);
}

/// And one that deletes the actor put an object of its own in the bucket, which the bucket
/// answered for: its release says that the history ends there.
#[tokio::test(flavor = "multi_thread")]
async fn the_release_of_an_expiry_that_deleted_the_actor_names_the_delete() {
    let store = bucket_at(new_minor()).await;
    let dir = tempfile::tempdir().unwrap();
    let (idle, limit) = (Duration::from_millis(200), Duration::from_secs(1));
    // Its second erase, which is a hold of its own, comes after the test.
    let a = expiring_adjusted("a", dir.path(), &store, idle, limit, |config| {
        goes_by_record(config);
        config.cluster.as_mut().unwrap().late_landing = Duration::from_secs(600);
    })
    .await;
    settle().await;
    write(a.addr, "x", 2).await;
    eventually("the idle actor expired", async || {
        deleted(&store, "x").await && held_at(&store).await.0.is_none()
    })
    .await;
    let (_, generation) = held_at(&store).await;
    let (head, stamp, _) = stamped(&store).await;
    assert_eq!((head.generation, stamp), (generation, generation));
    let before = anchors().await;
    assert_eq!(read(a.addr, "x").await, "0");
    assert_eq!(anchors().await, before);
}

/// Nobody answers for the delete's own objects, its reset or the snapshot after it. Nothing
/// that was there before is deleted then, and the release says of the history what the
/// expiry found, though the reset may be in the bucket: the next hold decides.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_whose_delete_nobody_answers_for_deletes_nothing_and_keeps_the_stamp() {
    for reset_lands in [false, true] {
        let shared = bucket_at(new_minor()).await;
        let flaky = Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ));
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let dir = tempfile::tempdir().unwrap();
        let (idle, limit) = (Duration::from_millis(200), Duration::from_secs(3));
        let a = expiring_adjusted("a", dir.path(), &store, idle, limit, goes_by_record).await;
        settle().await;
        write(a.addr, "x", 2).await;
        eventually("released", async || {
            a.service.resident() == 0 && held_at(&shared).await.0.is_none()
        })
        .await;
        let (head, writer, _) = stamped(&shared).await;
        let before = actor_keys(&shared, "x").await;
        flaky.fail_snapshot_puts.store(u32::MAX, Ordering::SeqCst);
        if !reset_lands {
            flaky.wal_left.store(0, Ordering::SeqCst);
        }
        eventually("two expiries gave it up", async || {
            let (holder, generation) = held_at(&shared).await;
            holder.is_none() && generation > writer + 1
        })
        .await;
        let after = actor_keys(&shared, "x").await;
        assert!(
            before.iter().all(|k| after.contains(k)),
            "{before:?} {after:?}"
        );
        assert_eq!(after.len() > before.len(), reset_lands);
        let (at, stamp, _) = stamped(&shared).await;
        assert_eq!(
            (at, stamp),
            (head, writer),
            "the reset lands: {reset_lands}"
        );
    }
}

/// Actor `t/<name>`'s state as idle expiry would change it: its history
/// keys and its ownership record's generation (each acquisition adds one).
async fn at_rest(store: &Arc<dyn ObjectStore>, name: &str) -> (Vec<String>, u64) {
    let (_, generation) = owner_record(store, name).await.unwrap();
    (actor_keys(store, name).await, generation)
}

/// A deleted actor keeps its ownership record (ADR 0028), which names
/// nobody: one limit later it looks idle again. Neither the actor expiry
/// deleted nor one that deleted itself is acquired, reset or erased again
/// in the limit periods after (#471).
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_is_not_deleted_again_every_limit_period() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let _a = expiring("a", dirs[0].path(), &store, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &store, idle, limit).await;
    settle().await;
    write(b.addr, "expired", 2).await;
    write(b.addr, "ended", 2).await;
    let r = send(b.addr, "POST", "/actor/t/ended/delete", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("both deleted", async || {
        deleted(&store, "expired").await && deleted(&store, "ended").await
    })
    .await;
    // The delete's second erase (`late_landing`) and, for the actor that
    // deleted itself, one expiry job that finds it deleted: then nothing.
    tokio::time::sleep(limit * 4).await;
    let before = (
        at_rest(&store, "expired").await,
        at_rest(&store, "ended").await,
    );
    tokio::time::sleep(limit * 4).await;
    let after = (
        at_rest(&store, "expired").await,
        at_rest(&store, "ended").await,
    );
    assert_eq!(after.0, before.0, "the expired actor was deleted again");
    assert_eq!(after.1, before.1, "the actor that ended was deleted again");
}

/// A history object a delete's erase listed and deleted, written again
/// after it: what an upload given up on before the delete (a snapshot's
/// one attempt past its bound) does when the bucket completes it late.
/// The delete's second erase, queued by its release for once such an
/// upload can no longer land, removes it: after an actor's own delete,
/// and after an idle expiry, whose class the idle pass otherwise refuses
/// (#472).
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_landing_after_a_deletes_erase_is_erased_again() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    // Longer than `LATE_LANDING`: an expiry job finding the delete done
    // would acquire the record first, and the second erase, finding it
    // changed, would be dropped.
    let limit = Duration::from_secs(3);
    let _a = expiring("a", dirs[0].path(), &store, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &store, idle, limit).await;
    settle().await;
    for name in ["expired", "durable"] {
        write(b.addr, name, 3).await;
    }
    // In the order the deletes come: each late landing goes in right after
    // its erase, before its second erase is due.
    let old = [
        ("durable", actor_keys(&store, "durable").await),
        ("expired", actor_keys(&store, "expired").await),
    ];
    let r = send(b.addr, "POST", "/actor/t/durable/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"));
    for (name, old) in &old {
        eventually("deleted", async || deleted(&store, name).await).await;
        // The late landing, right after the erase: an object of the
        // deleted history back in the bucket.
        let now = actor_keys(&store, name).await;
        let late = old.iter().find(|k| !now.contains(k)).unwrap();
        store
            .put(
                &object_store::path::Path::from(late.as_str()),
                vec![0].into(),
            )
            .await
            .unwrap();
    }
    for (name, _) in &old {
        let started = std::time::Instant::now();
        while !deleted(&store, name).await {
            assert!(
                started.elapsed() < Duration::from_secs(15),
                "{name}: the late landing stayed: {:?}",
                actor_keys(&store, name).await
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The collecting node remembers a deleted actor's record (#471). The
/// actor is then written again from another node, and the collecting
/// node only reads it: that read's release must not be taken for the
/// deleted actor's, or the actor, with data again, would never expire.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_written_again_after_its_delete_still_expires() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let a = expiring("a", dirs[0].path(), &store, idle, limit).await;
    let b = expiring("b", dirs[1].path(), &store, idle, limit).await;
    settle().await;
    write(b.addr, "again", 2).await;
    eventually("expired", async || deleted(&store, "again").await).await;
    // Its second erase, then a visit that finds it deleted and compact:
    // remembered on the collecting node from then on.
    tokio::time::sleep(limit * 4).await;
    // Written again elsewhere, then only read on the collecting node.
    write(b.addr, "again", 3).await;
    // Released, not only out of b's registry: it leaves that first, and
    // until the record names nobody, b still answers what a is asked.
    eventually("released by b", async || {
        b.service.resident() == 0 && holder(&store, "t", "again").await.is_none()
    })
    .await;
    let r = poll_get(a.addr, "/actor/t/again/durable").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{:?}", r.node);
    assert_eq!(r.node.as_deref(), Some("a"), "the read ran elsewhere");
    let started = std::time::Instant::now();
    while !deleted(&store, "again").await {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the actor written again never expired: {:?}",
            actor_keys(&store, "again").await
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(read(b.addr, "again").await, "0");
}

/// An object left below a delete's reset (an erase that failed, or was
/// lost, and no second erase: a class with an idle limit has no idle
/// sweep to retry it) is erased by the next expiry visit, which deletes
/// the actor again instead of keeping it as deleted. With the removal of
/// ended records on (an app at 0.15), the delete's release wrote the
/// actor's ended entry, which keeps idle expiry off it: the removal pass,
/// once the record is old enough, finds the erase still owed and deletes
/// the actor again itself (ADR 0054, amendment 16).
#[tokio::test(flavor = "multi_thread")]
async fn history_left_under_a_deleted_head_is_erased_by_the_next_expiry() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let adjust = |config: &mut ActorConfig| {
        let cluster = config.cluster.as_mut().unwrap();
        // No second erase within the test.
        cluster.late_landing = Duration::from_secs(600);
        // Past the leftover's landing below, well within the test.
        cluster.ended_record_age = Duration::from_secs(3);
    };
    let _a = expiring_adjusted("a", dirs[0].path(), &store, idle, limit, adjust).await;
    let b = expiring_adjusted("b", dirs[1].path(), &store, idle, limit, adjust).await;
    settle().await;
    write(b.addr, "left", 3).await;
    let old = actor_keys(&store, "left").await;
    let r = send(b.addr, "POST", "/actor/t/left/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"));
    eventually("deleted", async || deleted(&store, "left").await).await;
    let now = actor_keys(&store, "left").await;
    let leftover = old.iter().find(|k| !now.contains(k)).unwrap();
    store
        .put(
            &object_store::path::Path::from(leftover.as_str()),
            vec![0].into(),
        )
        .await
        .unwrap();
    let started = std::time::Instant::now();
    while actor_keys(&store, "left").await.contains(leftover) {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the leftover stayed: {:?}",
            actor_keys(&store, "left").await
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Deleted again: the reset and its snapshot, or, with the removal on,
    // nothing once the actor is removed.
    eventually("deleted or removed", async || {
        actor_keys(&store, "left").await.len() <= 2
    })
    .await;
}

/// The count of one series of this process's metrics page (0 if absent).
fn metric(series: &str) -> u64 {
    let page = wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    page.lines()
        .find_map(|l| l.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0)
}

/// #521: a collecting node that does not remember the actors it found
/// deleted (it restarted, or another node collected before it) meets
/// their records first, oldest first. Its visits to them have a cap of
/// their own: one pass both visits them and expires the live actor
/// behind them, where a budget they consumed would take a pass each.
/// The deleted actors stay deleted, with their reset and snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn visits_to_deleted_actors_do_not_spend_the_expiry_budget() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    // One expiry a pass, and room for every deleted actor.
    let budget = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().expiry_budget = wasmkeep_cluster::expiry::Budget {
            expiries: 1,
            deleted: 50,
            alarmed: 50,
        };
    };
    let a = expiring_adjusted("a", dirs[0].path(), &store, idle, limit, budget).await;
    let b = expiring_adjusted("b", dirs[1].path(), &store, idle, limit, budget).await;
    settle().await;
    let gone: Vec<String> = (0..6).map(|i| format!("gone{i}")).collect();
    for name in &gone {
        write(b.addr, name, 1).await;
        let r = send(b.addr, "POST", &format!("/actor/t/{name}/delete"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    for name in &gone {
        eventually("deleted", async || deleted(&store, name).await).await;
    }
    // Their second erases, and `a`'s visits finding them deleted.
    tokio::time::sleep(limit * 4).await;
    write(b.addr, "live", 1).await;
    eventually("hibernated on b", async || b.service.resident() == 0).await;
    // `b` collects from here on, and remembers none of them. It starts once the live
    // actor is due as well (two seconds past the limit): no pass before that counts.
    b.service.set_expiry(&std::collections::BTreeMap::new());
    stop_listening(a).await;
    tokio::time::sleep(limit + Duration::from_secs(3)).await;
    let passes = metric("wasmkeep_expiry_passes_total");
    b.service
        .set_expiry(&[("t".to_owned(), limit.as_secs())].into());
    let started = std::time::Instant::now();
    while !deleted(&store, "live").await {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the live actor never expired"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ran = metric("wasmkeep_expiry_passes_total") - passes;
    assert!(
        ran <= 3,
        "{ran} passes to reach the live actor behind 6 deleted ones"
    );
    for name in &gone {
        assert!(deleted(&store, name).await, "{name}");
        assert_eq!(read(b.addr, name).await, "0");
    }
}

/// A pass whose listing of `slow` alone takes longer than the pass period
/// still expires: one round of visits (one actor here), and its cursor
/// moves on. Before, such a pass visited nothing and listed the same
/// window again, pass after pass, so nothing expired for as long as the
/// listings stayed that slow.
async fn expires_though_listing_outlasts_the_period(slow: &str) {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(Arc::clone(&shared), Arc::default()));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dir = tempfile::tempdir().unwrap();
    let a = expiring_adjusted(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(2),
        |config| {
            // A round is one actor: the second is reached only if the
            // cursor moved past the first.
            config.cluster.as_mut().unwrap().expiry_budget = wasmkeep_cluster::expiry::Budget {
                expiries: 1,
                deleted: 50,
                alarmed: 50,
            };
        },
    )
    .await;
    settle().await;
    *flaky.delay_lists_of.lock().unwrap() = Some((slow.to_owned(), PASS + PASS / 3));
    for name in ["one", "two"] {
        // More than the two objects a delete leaves.
        write(a.addr, name, 3).await;
        assert!(!deleted(&shared, name).await, "{name}");
    }
    for name in ["one", "two"] {
        super::removal::within("expired", Duration::from_secs(30), async || {
            deleted(&shared, name).await
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_record_listing_outlasts_its_period_still_expires() {
    expires_though_listing_outlasts_the_period("/owners/t").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_alarm_listing_outlasts_its_period_still_expires() {
    expires_though_listing_outlasts_the_period("/alarms").await;
}

/// #479, #473: a pass reads a bounded part of the alarm index (here one
/// page of 1,000 entries), from where the previous pass stopped. An actor
/// whose entry is past that part is still kept: its expiry job finds the
/// alarm in its database and arms it on the collecting node, whose timer
/// then keeps the actor out of the next passes, so the job is not run
/// again each pass while the index is read page by page.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_past_the_pages_a_pass_reads_keeps_the_actor() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::alarm_index::{Entry, key_tail};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let one_page = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().expiry_alarm_pages = 1;
    };
    let _a = expiring_adjusted("a", dirs[0].path(), &store, idle, limit, one_page).await;
    let b = expiring_adjusted("b", dirs[1].path(), &store, idle, limit, one_page).await;
    settle().await;
    write(b.addr, "alarmed", 2).await;
    let r = send(b.addr, "POST", "/actor/t/alarmed/alarm?in=864000000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    write(b.addr, "plain", 1).await;
    // Entries of actors of another class, due in a day: before the
    // actor's (due in ten days) in key order, more than three pages.
    // Written once the app has ownership records: a bucket with state and
    // no generation floor is an older layout.
    let day = u64::try_from(
        (std::time::SystemTime::now() + Duration::from_secs(86_400))
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    for i in 0..3_500_u64 {
        let tail = key_tail("z", &format!("filler{i:05}"), &Entry::legacy(day + i));
        store
            .put(
                &object_store::path::Path::from(test_key(Family::Alarms, &tail)),
                Vec::<u8>::new().into(),
            )
            .await
            .unwrap();
    }
    eventually("the actor without an alarm expired", async || {
        deleted(&store, "plain").await
    })
    .await;
    let kept = "wasmkeep_expiry_kept_total{reason=\"alarm\"}";
    eventually("the expiry found the alarm in the database", async || {
        metric(kept) >= 1
    })
    .await;
    // Many passes more (300 ms each), the index read page by page.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !deleted(&store, "alarmed").await,
        "an actor with an alarm expired"
    );
    assert_eq!(metric(kept), 1, "the kept actor's job ran again");
    let r = send(b.addr, "GET", "/actor/t/alarmed/alarm", "").await;
    assert_ne!(r.body.trim(), "none", "the alarm was lost");
    assert_eq!(read(b.addr, "alarmed").await, "2");
}

/// An actor `alarmed` with an alarm due in ten days, written on `b`, and
/// an actor `plain` without one; the alarm index's first page filled with
/// other entries, so a pass that reads one page never sees the actor's.
/// Returns once `plain` expired and a job found `alarmed`'s alarm in its
/// database.
async fn kept_for_an_unread_alarm(store: &Arc<dyn ObjectStore>, b: &Node) {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::alarm_index::{Entry, key_tail};
    write(b.addr, "alarmed", 2).await;
    let r = send(b.addr, "POST", "/actor/t/alarmed/alarm?in=864000000", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    write(b.addr, "plain", 1).await;
    let day = u64::try_from(
        (std::time::SystemTime::now() + Duration::from_secs(86_400))
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    for i in 0..3_500_u64 {
        let tail = key_tail("z", &format!("filler{i:05}"), &Entry::legacy(day + i));
        store
            .put(
                &object_store::path::Path::from(test_key(Family::Alarms, &tail)),
                Vec::<u8>::new().into(),
            )
            .await
            .unwrap();
    }
    eventually("the actor without an alarm expired", async || {
        deleted(store, "plain").await
    })
    .await;
    eventually("the expiry found the alarm in the database", async || {
        metric("wasmkeep_expiry_kept_total{reason=\"alarm\"}") >= 1
    })
    .await;
}

/// #633: the collecting node armed an alarm its expiry job found (due in
/// ten days); the actor then wakes on another node, which clears the
/// alarm, and goes idle. Nothing clears the collecting node's
/// registration, but the record has changed since its job, so the next
/// passes take the actor again and it expires, without waiting for the
/// stale registration's time.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_cleared_elsewhere_no_longer_defers_the_expiry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let one_page = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().expiry_alarm_pages = 1;
    };
    let _a = expiring_adjusted("a", dirs[0].path(), &store, idle, limit, one_page).await;
    let b = expiring_adjusted("b", dirs[1].path(), &store, idle, limit, one_page).await;
    settle().await;
    kept_for_an_unread_alarm(&store, &b).await;
    let r = send(b.addr, "DELETE", "/actor/t/alarmed/alarm", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let started = std::time::Instant::now();
    while !deleted(&store, "alarmed").await {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "a registration for an alarm cleared elsewhere kept the actor"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// #634: a collecting node started with `--no-alarms` keeps an actor whose
/// alarm it found in the database without a timer registration (its timer
/// fires nothing), and does not run that actor's job again every pass:
/// the record is unchanged since.
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_without_alarms_does_not_visit_a_kept_actor_every_pass() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_millis(200);
    let limit = Duration::from_secs(1);
    let one_page = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().expiry_alarm_pages = 1;
    };
    let _a = expiring_adjusted("a", dirs[0].path(), &store, idle, limit, |config| {
        one_page(config);
        config.no_alarms = true;
    })
    .await;
    let b = expiring_adjusted("b", dirs[1].path(), &store, idle, limit, one_page).await;
    settle().await;
    kept_for_an_unread_alarm(&store, &b).await;
    // Many passes more (300 ms each).
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !deleted(&store, "alarmed").await,
        "an actor with an alarm expired"
    );
    assert_eq!(
        metric("wasmkeep_expiry_kept_total{reason=\"alarm\"}"),
        1,
        "the kept actor's job ran again"
    );
}

/// The idle limit of the classes of a [`serving`] node.
const PARTS_LIMIT: Duration = Duration::from_secs(3);

/// A node that serves `classes`, each with its guest and whether its actors
/// have the idle limit.
async fn serving(
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    classes: Vec<(&str, Vec<u8>, bool)>,
) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let mut config = ActorConfig::new(data);
    config.mailbox.idle_timeout = Duration::from_millis(200);
    let token = [("ADMIN_TOKEN".into(), "test-token".into())];
    config.env.extend("app", token.into_iter().collect());
    for (class, _, limited) in &classes {
        if *limited {
            let limits = &mut config.expire_after_idle;
            limits.insert((*class).into(), PARTS_LIMIT);
        }
    }
    let mut cluster = cluster_config("a", advertised(addr), Arc::clone(store));
    cluster.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    cluster.heartbeat = Duration::from_millis(100);
    cluster.expiry_every = PASS;
    cluster.late_landing = LATE_LANDING;
    config.cluster = Some(cluster);
    let cluster_port = cluster_listener(&mut config).await;
    let cluster_addr = listening_on(&cluster_port);
    let classes = classes
        .into_iter()
        .map(|(class, wasm, _)| (class.into(), guests::compile(&runtime, &wasm), wasm))
        .collect();
    let service = ActorService::new(runtime, config, classes).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let served = spawn_serve(listener, cluster_port, service.clone(), async {
        let _ = stopped.await;
    });
    let _ = service.node_id_checked().await;
    Node {
        addr,
        _stop: Serving::new(stop, Some(served), "a", data, &service),
        service,
        cluster: cluster_addr,
    }
}

/// The sharded key-value example, with the limit on the class of its shards and
/// on that of its directory.
async fn sharded(data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    let classes = [
        ("kv", true),
        ("directory", true),
        ("operator", false),
        ("app", false),
    ]
    .map(|(class, limited)| {
        let at = format!("../../examples/sharded-kv/{class}");
        let wasm = guests::build_guest(&at, &format!("sharded_kv_{class}"));
        (class, wasm, limited)
    });
    serving(data, store, classes.into()).await
}

/// The idle limit of a class does not apply to the parts of a sharded map: not
/// to a shard, whose rows would go while the map still names it, nor to the
/// keeper or the directory, without which nobody knows which shard has what.
/// Before, a client got `404` for each key, and the map took writes as a new one.
/// Each is looked at once, and left until its record changes.
#[tokio::test(flavor = "multi_thread")]
async fn the_parts_of_a_sharded_map_do_not_expire() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let node = sharded(dir.path(), &store).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let ask = async |method: &str, path: &str, body: &str| {
        let url = format!("http://{}/actor/app/main/{path}", node.addr);
        let request = client.request(method.parse().unwrap(), url);
        let request = request.bearer_auth("test-token").body(body.to_owned());
        let reply = request.send().await.unwrap();
        (reply.status().as_u16(), reply.text().await.unwrap())
    };
    // The directory counts under a reason of its own.
    let kept = || {
        metric("wasmkeep_expiry_kept_total{reason=\"sharded_map\"}")
            + metric("wasmkeep_expiry_kept_total{reason=\"directory\"}")
    };
    let before = kept();
    assert_eq!(ask("POST", "admin/setup", "").await.0, 200);
    for n in 0..8 {
        let put = ask("PUT", &format!("kv/key-{n}"), &format!("v{n}")).await;
        assert_eq!(put.0, 200, "{}", put.1);
    }
    let split = "admin/split?lo=0&at=9223372036854775808";
    assert_eq!(ask("POST", split, "").await.0, 200);
    eventually("the split ended", async || {
        ask("GET", "admin/status", "").await.1 == "idle last_ended=1\n"
    })
    .await;
    let map = ask("GET", "admin/map", "").await;
    assert_eq!(map.1.lines().count(), 2, "{}", map.1);

    // The two shards, the keeper and the directory, each past the limit.
    eventually("each part was looked at", async || kept() - before >= 4).await;
    // Past the limit once more, and several passes.
    tokio::time::sleep(PARTS_LIMIT + PASS * 6).await;
    assert_eq!(kept() - before, 4, "looked at again though nothing changed");
    for n in 0..8 {
        let got = ask("GET", &format!("kv/key-{n}"), "").await;
        assert_eq!(got, (200, format!("v{n}")), "key-{n}");
    }
    assert_eq!(ask("GET", "admin/map", "").await, map);
    let status = ask("GET", "admin/status", "").await;
    assert_eq!(status.1, "idle last_ended=1\n");
    let check = ask("POST", "admin/check?highest=1", "").await;
    assert!(check.1.ends_with("\nclean\n"), "{}", check.1);
}

/// The nodes of an aggregation tree neither. A leaf made anew counts its batches
/// from 1 again, and its parent, which has those numbers, drops them and answers
/// that it has them: before, each add was answered `ok` and the totals stood
/// still. Without the root and its directory they began again at 0.
#[tokio::test(flavor = "multi_thread")]
async fn the_nodes_of_an_aggregation_tree_do_not_expire() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/aggregate-guest", "aggregate_guest");
    let classes = [
        ("leaf", true),
        ("sum", true),
        ("directory", true),
        ("driver", false),
    ];
    let classes = classes.map(|(class, limited)| (class, guest.clone(), limited));
    let node = serving(dir.path(), &store, classes.into()).await;
    // The test actor `driver/control` makes the calls, from its alarm.
    let ask = async |command: &str| {
        let path = |tail: &str| format!("/actor/driver/control/test/{tail}");
        let r = send(node.addr, "GET", &path(&format!("cmd/{command}")), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "queued"), "{command}");
        loop {
            let r = send(node.addr, "GET", &path("result"), "").await;
            match r.body.trim() {
                "pending" => tokio::time::sleep(Duration::from_millis(20)).await,
                answer => return answer.to_owned(),
            }
        }
    };
    let total = async |expected: &str| {
        let what = format!("{expected} at the root");
        eventually(&what, async || ask("read/tree").await == expected).await;
    };
    let kept = |of| metric(&format!("wasmkeep_expiry_kept_total{{reason=\"{of}\"}}"));
    // Over 64 leaves the tree has a node between some of them and the root.
    assert_eq!(ask("setup/tree/70").await, "ok");
    assert_eq!(ask("add/tree/140/70").await, "ok");
    total("140,140,0,0").await;
    // The adds reach 59 of the leaves.
    eventually("each node was looked at", async || {
        kept("aggregation_tree") >= 61 && kept("directory") >= 1
    })
    .await;
    assert_eq!(ask("add/tree/140/70").await, "ok");
    total("280,280,0,0").await;
}

/// A table of the app's own that has the name of one of the SDKs' counts too: the
/// actor is kept, and not restored again at every pass.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_may_be_a_part_is_kept_and_looked_at_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let limit = Duration::from_secs(1);
    let idle = Duration::from_millis(200);
    let node = expiring("a", dir.path(), &store, idle, limit).await;
    let kept = || metric("wasmkeep_expiry_kept_total{reason=\"directory\"}");
    let before = kept();
    write(node.addr, "own", 3).await;
    for sql in [
        "CREATE TABLE wasmkeep_directory_map (note TEXT)",
        "INSERT INTO wasmkeep_directory_map VALUES ('mine')",
    ] {
        let request = format!(
            "POST /actor/t/own/sql?exec=1 HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{sql}",
            sql.len()
        );
        let r = exchange(node.addr, &request).await;
        assert!(r.body.starts_with("ok:"), "{}", r.body);
    }
    eventually("it was looked at", async || kept() - before == 1).await;
    tokio::time::sleep(limit * 2 + PASS * 5).await;
    assert_eq!(kept() - before, 1, "looked at again though nothing changed");
    assert_eq!(read(node.addr, "own").await, "3");
}

/// A deploy that takes the limit off a class stops its expiry on a node that
/// runs, without a restart: what an operator does first when it deletes what it
/// should not. (A deploy takes no limit under an hour: the short ones here are
/// the node's own.)
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_taken_off_by_a_deploy_stops_the_expiry_at_once() {
    use wasmkeep_server::apps::Changes;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let limit = |secs| Changes {
        expire: vec![("t".into(), secs)],
        ..Changes::default()
    };
    let first = Changes {
        classes: Some(vec![("t".to_owned(), test_actor_wasm().to_vec())]),
        ..limit(Some(3_600))
    };
    app.deploy_changes(&rt, first).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (node, service) = node_app_adjusted(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_millis(100),
        LeaseConfig::new(1_000, 200, 200, 100).unwrap(),
        |config| {
            config
                .expire_after_idle
                .insert("t".into(), Duration::from_secs(4));
            config.cluster.as_mut().unwrap().expiry_every = PASS;
        },
    )
    .await;
    // The node may still be checking the version it starts with.
    let r = send_runnable(node.addr, "POST", "/actor/t/idle/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    app.deploy_changes(&rt, limit(None)).await.unwrap();
    runs_deploy(&service, 2).await;
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(!deleted(&store, "idle").await, "deleted without a limit");
    service.set_expiry(&[("t".to_owned(), 1)].into());
    eventually("the limit is in force again", async || {
        deleted(&store, "idle").await
    })
    .await;
}
