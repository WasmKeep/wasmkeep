//! Durable writes are acknowledged only once uploaded and survive their node.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_survives_its_node_losing_the_bucket() {
    durable_write_survives_failover("x").await;
}

/// A durable write whose segment upload the bucket leaves hanging is
/// acknowledged within seconds: the upload is given up and sent again, as
/// a restore's reads are. It used to wait for the client's 30 s timeout,
/// past the event's own limit (seen in a soak against a real bucket).
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_segment_upload_does_not_stall_a_durable_write() {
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
    let path = "/actor/t/upload/durable";
    let r = send(a.addr, "POST", path, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    flaky.hang_wal_puts.store(1, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let r = send(a.addr, "POST", path, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "2", Some("a")),
        "after {:?}: {}",
        started.elapsed(),
        r.body
    );
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "took {:?}",
        started.elapsed()
    );
    assert_eq!(
        flaky.hang_wal_puts.load(Ordering::SeqCst),
        0,
        "the hang was met"
    );
    drop(a);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_durable_write_stops_replication_until_restored() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.body.trim(), r.node.as_deref()), ("1", Some("a")));

    // The first upload of the event fails, every one of its three attempts
    // (one failure is now sent again). The second must not be acknowledged
    // on top of a history that lacks the first.
    p.flaky.fail_wal.store(3, Ordering::SeqCst);
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-twice", "").await;
    assert_eq!(r.body.trim(), "first=err second=err");
    assert_eq!(
        p.flaky.fail_wal.load(Ordering::SeqCst),
        0,
        "every attempt used"
    );

    let r = b_restores(&p).await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "restorable"
    );
    assert_eq!(r.body.trim(), "1", "exactly the acknowledged writes");
}

/// When the upload of a write whose event was cut reaches the bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lands {
    /// It never does.
    Never,
    /// Before the actor is taken again.
    BeforeTheRestore,
    /// The next hold has restored the actor without it, and its own first
    /// upload is on its way.
    BeforeTheNextUpload,
    /// Above it, by then, the next hold's upload.
    AfterTheNextUpload,
    /// The next hold has restored the actor without it, and only reads.
    UnderAReader,
}

/// A durable write whose event is cut while its upload is in flight is
/// answered as unknown, and is not acknowledged. What must hold whenever it
/// lands, if it does:
///
/// - the next write is built on exactly what its own hold restored: on the
///   cut one if that had landed, else as if it had never been;
/// - once that next write is acknowledged, the cut one is on no chain: it
///   can neither take its place nor come back, on another node either;
/// - with nothing written since, it is the actor's state from the next
///   restore on, whole (a late commit, ADR 0007). A reader in between saw
///   the actor without it.
///
/// The node gives the actor up after the cut write, in the background. An
/// event that comes while that release is on its way may be refused before it
/// runs, `503` with `Retry-After`: it is sent again, as a client does.
///
/// The limits leave room for a machine that stops for two seconds: the
/// event's (4 s), and the lease's (over 4 s left at any time).
async fn a_write_cut_mid_upload(lands: Lands) {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = flaky.clone();
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = async |id: &str, dir: &Path, store: &Arc<dyn ObjectStore>| {
        node_configured(
            id,
            dir,
            store,
            // Resident throughout: no hibernation to hide anything.
            Duration::from_secs(300),
            &["t"],
            test_actor_wasm(),
            // Short of an upload's first attempt (6 s): one is sent.
            Duration::from_secs(4),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.lease = LeaseConfig::new(6_000, 600, 500, 400).unwrap();
                cluster.heartbeat = Duration::from_secs(1);
            },
        )
        .await
    };
    // Side by side: each waits a lease's time before it takes actors.
    let (a, b) = tokio::join!(
        node("a", dirs.0.path(), &seen_by_a),
        node("b", dirs.1.path(), &shared)
    );
    settle().await;
    let path = "/actor/t/x/durable";
    let ok = |r: &Reply, value: &str, what: &str| {
        assert_eq!(
            (r.status, r.body.trim()),
            (200, value),
            "{lands:?}, {what}: {}{}",
            r.head,
            r.body
        );
    };
    ok(
        &send(a.addr, "POST", path, "").await,
        "1",
        "the first write",
    );

    flaky.strand_wal_puts.store(1, Ordering::SeqCst);
    let r = send(a.addr, "POST", path, "").await;
    // It may land: the answer says the outcome is unknown, never one a
    // client could take as "not done".
    assert_eq!(
        (
            r.status,
            r.header("x-wasmkeep-outcome").as_deref(),
            r.retry_after.as_deref()
        ),
        (500, Some("unknown"), None),
        "{lands:?}: {}{}",
        r.head,
        r.body
    );
    assert_eq!(flaky.strand_wal_puts.load(Ordering::SeqCst), 0);
    let land = async || {
        flaky.land_stranded.send_replace(true);
        eventually("the cut write's upload lands", async || {
            flaky.stranded_landed.load(Ordering::SeqCst) == 1
        })
        .await;
    };
    let last = match lands {
        Lands::Never => {
            ok(
                &send_runnable(a.addr, "POST", path, "").await,
                "2",
                "the next write",
            );
            2
        }
        Lands::BeforeTheRestore => {
            land().await;
            ok(
                &send_runnable(a.addr, "POST", path, "").await,
                "3",
                "the next write",
            );
            3
        }
        Lands::BeforeTheNextUpload => {
            flaky.hold_wal_puts.send_replace(true);
            let addr = a.addr;
            let next = tokio::spawn(async move { send_runnable(addr, "POST", path, "").await });
            eventually("the next write's upload is held", async || {
                flaky.held_wal_puts.load(Ordering::SeqCst) == 1
            })
            .await;
            land().await;
            flaky.hold_wal_puts.send_replace(false);
            ok(&next.await.unwrap(), "2", "the next write");
            2
        }
        Lands::AfterTheNextUpload => {
            ok(
                &send_runnable(a.addr, "POST", path, "").await,
                "2",
                "the next write",
            );
            land().await;
            2
        }
        Lands::UnderAReader => {
            ok(&send_runnable(a.addr, "GET", path, "").await, "1", "a read");
            land().await;
            ok(
                &send_runnable(a.addr, "GET", path, "").await,
                "1",
                "a second read",
            );
            2
        }
    };
    if lands != Lands::UnderAReader {
        let r = send_runnable(a.addr, "GET", path, "").await;
        ok(&r, &last.to_string(), "read where it was written");
    }

    // Another node restores the bucket's history, and goes on from it.
    stop_listening(a).await;
    let mut r = poll_get(b.addr, path).await;
    let started = std::time::Instant::now();
    while r.node.as_deref() != Some("b") && started.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        r = poll_get(b.addr, path).await;
    }
    ok(&r, &last.to_string(), "restored elsewhere");
    let r = send_reachable(b.addr, "POST", path, "").await;
    ok(&r, &(last + 1).to_string(), "written elsewhere");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_cut_mid_upload_is_not_built_on() {
    a_write_cut_mid_upload(Lands::Never).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_write_that_landed_is_what_the_next_hold_builds_on() {
    a_write_cut_mid_upload(Lands::BeforeTheRestore).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_write_landing_before_the_next_upload_is_superseded() {
    a_write_cut_mid_upload(Lands::BeforeTheNextUpload).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_write_landing_after_the_next_upload_never_comes_back() {
    a_write_cut_mid_upload(Lands::AfterTheNextUpload).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_write_landing_under_a_reader_is_the_state_of_the_next_restore() {
    a_write_cut_mid_upload(Lands::UnderAReader).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_inside_a_transaction_is_refused_in_a_cluster() {
    // Nothing inside a transaction is durable before COMMIT; claiming so
    // would let the guest act on a write a rollback or failover then loses.
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-in-tx", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "err"));
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.body.trim(), "1", "the actor carries on");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_committed_with_exec_durable_survives_failover() {
    // BEGIN ... exec-durable("COMMIT"): the commit is acknowledged only once
    // the whole transaction is in the bucket.
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-commit", "").await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("a")),
        "{}",
        r.body
    );
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-commit", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));

    let r = b_restores(&p).await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "restorable"
    );
    assert_eq!(r.body.trim(), "2", "both acknowledged commits");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_commit_is_acknowledged_only_once_uploaded() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-commit", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));

    // The commit's upload fails, every one of its three attempts: not
    // acknowledged, and not built on.
    p.flaky.fail_wal.store(3, Ordering::SeqCst);
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-commit", "").await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert_eq!(
        p.flaky.fail_wal.load(Ordering::SeqCst),
        0,
        "every attempt used"
    );
    assert!(r.body.contains("not durable"), "{}", r.body);

    let r = b_restores(&p).await;
    assert_eq!(
        (r.status, r.node.as_deref()),
        (200, Some("b")),
        "restorable"
    );
    assert_eq!(r.body.trim(), "1", "exactly the acknowledged commit");
}

/// What a power loss may leave of an actor's local files: only what was
/// synced. A cluster node's durable write is acknowledged once the bucket
/// holds it, so whatever the disk kept, a restarted node must answer with
/// the bucket's state, never with a local file that is behind it.
#[derive(Clone, Copy, Debug)]
enum Lost {
    /// The WAL's frames are gone (an empty file) while the sidecar names
    /// the bucket's head: the main file is older than the sidecar claims.
    Wal,
    /// The WAL kept only its first half. (The restarted node's scan for
    /// pending alarms may open the database first and fold that half into
    /// the main file; either way the file is not the bucket's head.)
    HalfTheWal,
    /// The sidecar is gone; the database and its WAL are whole.
    Sidecar,
    /// The sidecar is an empty file (written, its rename kept, its content
    /// not), beside an emptied WAL.
    SidecarContent,
    /// Everything is as it was after the first of three writes.
    TwoWrites,
}

async fn acknowledged_durable_writes_survive_losing(lost: Lost) {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let down = Arc::new(AtomicBool::new(false));
    let seen_by_old: Arc<dyn ObjectStore> =
        Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
    let da = tempfile::tempdir().unwrap();
    let start = |store: &Arc<dyn ObjectStore>| {
        let (store, data) = (Arc::clone(store), da.path().to_owned());
        async move {
            let n = node_with(
                "a",
                &data,
                &store,
                Duration::from_secs(30),
                "t",
                test_actor_wasm(),
            )
            .await;
            n.service.node_id_checked().await.unwrap();
            n
        }
    };
    let a = start(&seen_by_old).await;
    settle().await;

    let db = da.path().join(test_dir("t").join("x.db"));
    let beside = |suffix: &str| {
        let mut p = db.clone().into_os_string();
        p.push(suffix);
        std::path::PathBuf::from(p)
    };
    let files = || {
        (
            std::fs::read(&db).unwrap(),
            std::fs::read(beside("-wal")).unwrap(),
            std::fs::read(beside(".replica")).unwrap(),
        )
    };
    let path = "/actor/t/x/durable";
    let r = send(a.addr, "POST", path, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let after_one = files();
    for expected in ["2", "3"] {
        let r = send(a.addr, "POST", path, "").await;
        assert_eq!((r.status, r.body.trim()), (200, expected), "{}", r.body);
    }
    let (main, wal, sidecar) = files();
    // Without these the cases below would test nothing: the writes are in
    // the WAL, not yet in the main file, and the sidecar moved with them.
    assert!(wal.len() > 4096, "the writes are in the WAL: {}", wal.len());
    assert!(
        !sidecar.is_empty() && sidecar != after_one.2,
        "the sidecar follows the head"
    );

    // Killed: nothing more reaches the bucket, then it serves nothing.
    down.store(true, Ordering::SeqCst);
    stop_listening(a).await;
    // In this process the stopped node closes its database a moment later,
    // and SQLite then checkpoints and removes the WAL by name: wait for
    // that, or it would remove the WAL this test is about to put there.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while beside("-wal").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the stopped node still has its database open"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // What the disk kept, in place of what the clean close left.
    let put = |to: std::path::PathBuf, bytes: &[u8]| {
        let mut tmp = to.clone().into_os_string();
        tmp.push(".power-loss");
        std::fs::write(&tmp, bytes).unwrap();
        std::fs::rename(&tmp, &to).unwrap();
    };
    let _ = std::fs::remove_file(beside("-shm"));
    match lost {
        Lost::Wal => {
            put(db.clone(), &main);
            put(beside("-wal"), &[]);
            put(beside(".replica"), &sidecar);
        }
        Lost::HalfTheWal => {
            put(db.clone(), &main);
            put(beside("-wal"), &wal[..wal.len() / 2]);
            put(beside(".replica"), &sidecar);
        }
        Lost::Sidecar => {
            put(db.clone(), &main);
            put(beside("-wal"), &wal);
            std::fs::remove_file(beside(".replica")).unwrap();
        }
        Lost::SidecarContent => {
            put(db.clone(), &main);
            put(beside("-wal"), &[]);
            put(beside(".replica"), &[]);
        }
        Lost::TwoWrites => {
            put(db.clone(), &after_one.0);
            put(beside("-wal"), &after_one.1);
            put(beside(".replica"), &after_one.2);
        }
    }

    let again = start(&shared).await;
    let r = send(again.addr, "GET", path, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "3", Some("a")),
        "{lost:?}: every acknowledged write, from the bucket: {}",
        r.body
    );
    // And replication goes on from there.
    let r = send(again.addr, "POST", path, "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "4"),
        "{lost:?}: {}",
        r.body
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_survives_a_power_loss_that_empties_the_wal() {
    acknowledged_durable_writes_survive_losing(Lost::Wal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_survives_a_power_loss_that_cuts_the_wal() {
    acknowledged_durable_writes_survive_losing(Lost::HalfTheWal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_survives_a_power_loss_that_takes_the_sidecar() {
    acknowledged_durable_writes_survive_losing(Lost::Sidecar).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_survives_a_power_loss_that_empties_the_sidecar() {
    acknowledged_durable_writes_survive_losing(Lost::SidecarContent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_survives_a_disk_rolled_back_two_writes() {
    acknowledged_durable_writes_survive_losing(Lost::TwoWrites).await;
}

/// On a cluster node a durable write is acknowledged once the bucket holds
/// it, and a local file is trusted again only after it is checked against
/// the bucket's head (the tests above): the commit is not fsynced locally
/// as well. It used to be, which cost a disk sync on every durable write.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_write_on_a_cluster_node_is_not_synced_locally() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let before = wasmkeep_storage::faults::local_syncs();
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    // A transaction ended by exec-durable("COMMIT") is the other path.
    let r = send(p.a.addr, "POST", "/actor/t/x/durable-commit", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        wasmkeep_storage::faults::local_syncs(),
        before,
        "no local sync for a write the bucket makes durable"
    );
    // Still what it promises: in the bucket when acknowledged.
    let r = b_restores(&p).await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "3", Some("b")),
        "{}",
        r.body
    );
}

/// A node that starts scans its data directory for pending alarms, opening
/// each database for a moment, and nothing makes a restore wait for it: a
/// restore can replace a database while the scan has it open. That is safe
/// only because SQLite, closing a connection whose database file was moved
/// away, neither checkpoints nor removes the WAL and the shared-memory file
/// by name, which by then are the new database's. If it did, the actor
/// would go on writing to a file nobody can read, its writes would be
/// captured as "nothing changed", and `exec-durable` would acknowledge
/// writes that never reached the bucket. Pinned here: the durable write
/// after such a restore is in the bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_restored_under_the_alarm_scan_keeps_replicating() {
    leases_run_out();
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cut = || {
        let down = Arc::new(AtomicBool::new(false));
        let store: Arc<dyn ObjectStore> =
            Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
        (store, down)
    };
    let start = |data: std::path::PathBuf, store: Arc<dyn ObjectStore>| async move {
        node_with(
            "a",
            &data,
            &store,
            Duration::from_secs(30),
            "t",
            test_actor_wasm(),
        )
        .await
    };
    let da = tempfile::tempdir().unwrap();
    let path = "/actor/t/x/durable";

    let (store, down) = cut();
    let a = start(da.path().to_owned(), store).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", path, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    down.store(true, Ordering::SeqCst);
    stop_listening(a).await;
    // As after a crash, the local file is not known to be current (here:
    // no sidecar), so the next owner restores it from the bucket.
    let wal = da.path().join(test_dir("t").join("x.db-wal"));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while wal.exists() {
        assert!(std::time::Instant::now() < deadline, "still open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    std::fs::remove_file(da.path().join(test_dir("t").join("x.db.replica"))).unwrap();

    // The restarted node's scan holds x's database open for a while.
    wasmkeep_storage::faults::delay_next("alarm_scan", Duration::from_millis(2_500));
    let (store, down) = cut();
    let again = start(da.path().to_owned(), store).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !wasmkeep_storage::faults::held("alarm_scan") {
        assert!(std::time::Instant::now() < deadline, "the scan never ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    again.service.node_id_checked().await.unwrap();
    // A read first: it takes the actor (a restore) and leaves it resident.
    let r = send(again.addr, "GET", path, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    assert!(
        wasmkeep_storage::faults::held("alarm_scan"),
        "the restore ran while the scan had the database open"
    );
    let files = wasmkeep_storage::ActorFiles::new(da.path().join(test_dir("t").join("x.db")));
    assert_eq!(
        files.copies().unwrap().len(),
        1,
        "the database was replaced from the bucket"
    );
    while wasmkeep_storage::faults::held("alarm_scan") {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await; // the scan's close
    let r = send(again.addr, "POST", path, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);

    // Acknowledged, so in the bucket: a node with an empty disk has it.
    down.store(true, Ordering::SeqCst);
    stop_listening(again).await;
    let fresh = tempfile::tempdir().unwrap();
    let (store, _down) = cut();
    let third = start(fresh.path().to_owned(), store).await;
    third.service.node_id_checked().await.unwrap();
    let r = send(third.addr, "GET", path, "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "2"),
        "the acknowledged write is in the bucket: {}",
        r.body
    );
}

/// A capture that fails reading the WAL is tried again in place: the
/// durable write is acknowledged, reaches the bucket, and the actor is not
/// given up for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_that_fails_once_is_tried_again_for_a_durable_write() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.body.trim(), r.node.as_deref()), ("1", Some("a")));
    wasmkeep_storage::faults::fail_next("capture");
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "2", Some("a")),
        "{}",
        r.body
    );
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "not restored");
    let r = b_restores(&p).await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("b")));
    assert_eq!(r.body.trim(), "3", "every acknowledged write");
}

/// The same for an event's plain writes, captured after the event.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_that_fails_once_is_tried_again_after_an_event() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.body.trim(), r.node.as_deref()), ("1", Some("a")));
    wasmkeep_storage::faults::fail_next("capture");
    let r = send(p.a.addr, "POST", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "2", Some("a")),
        "the actor carries on, not restored: {}",
        r.body
    );
    let r = b_restores(&p).await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("b")));
    assert_eq!(r.body.trim(), "2");
    let r = send(p.b.addr, "GET", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "the plain write too");
}

/// A capture that keeps failing stops replication as before: the durable
/// write is not acknowledged, and the actor restores without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_that_keeps_failing_stops_replication() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!((r.body.trim(), r.node.as_deref()), ("1", Some("a")));
    for _ in 0..3 {
        wasmkeep_storage::faults::fail_next("capture");
    }
    let r = send(p.a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert!(r.body.contains("not durable"), "{}", r.body);
    let r = b_restores(&p).await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("b")));
    assert_eq!(r.body.trim(), "1", "exactly the acknowledged writes");
}

/// What a hold restored and answered a read with is the actor's state from
/// then on: an upload of a hold in between, which lands later, does not take
/// it back.
///
/// Three holds in a row. The first one's write is cut mid-upload, and so is
/// the second one's, which was built without the first. The first upload
/// lands; the third hold restores it and answers a read. Then the second
/// upload lands: of a later hold than the first, so a restore that picks by
/// the hold alone goes on from it, and what the reader saw never was.
/// Nobody was told that either write was done.
///
/// The third hold uploads a row of its own before its first event (ADR 0007,
/// amendment of 2026-12-29), which is then the newest hold's.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_of_a_restored_history_is_not_taken_back_by_a_late_upload() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = || {
        Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ))
    };
    let (first, second) = (flaky(), flaky());
    let seen: [Arc<dyn ObjectStore>; 2] = [first.clone(), second.clone()];
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let node = async |id: &str, dir: &Path, store: &Arc<dyn ObjectStore>| {
        node_configured(
            id,
            dir,
            store,
            Duration::from_secs(300),
            &["t"],
            test_actor_wasm(),
            // Short of an upload's first attempt (6 s): one is sent.
            Duration::from_secs(4),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.lease = LeaseConfig::new(6_000, 600, 500, 400).unwrap();
                cluster.heartbeat = Duration::from_secs(1);
            },
        )
        .await
    };
    let unknown = |r: &Reply, what: &str| {
        assert_eq!(
            (r.status, r.header("x-wasmkeep-outcome").as_deref()),
            (500, Some("unknown")),
            "{what}: {}{}",
            r.head,
            r.body
        );
    };
    // Reads on `at` until that node answers one.
    let read_on = async |at: SocketAddr, id: &str| {
        let started = std::time::Instant::now();
        loop {
            let r = poll_get(at, "/actor/t/x/durable").await;
            if r.status == 200 && r.node.as_deref() == Some(id) {
                return r.body.trim().to_owned();
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{id} never served the actor: {}{}",
                r.head,
                r.body
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let landed = async |store: &Flaky, what: &str| {
        store.land_stranded.send_replace(true);
        eventually(what, async || {
            store.stranded_landed.load(Ordering::SeqCst) == 1
        })
        .await;
    };

    // The first hold: one write that everybody has, then one cut mid-upload.
    let a = node("a", dirs[0].path(), &seen[0]).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "{}{}",
        r.head,
        r.body
    );
    first.strand_wal_puts.store(1, Ordering::SeqCst);
    unknown(
        &send(a.addr, "POST", "/actor/t/x/durable", "").await,
        "the first hold's cut write",
    );
    stop_listening(a).await;

    // The second hold restores without it, and its own write is cut too: another
    // row, at the same place in the history.
    let b = node("b", dirs[1].path(), &seen[1]).await;
    assert_eq!(read_on(b.addr, "b").await, "1");
    second.strand_wal_puts.store(1, Ordering::SeqCst);
    unknown(
        &send(b.addr, "GET", "/actor/t/x/visit", "").await,
        "the second hold's cut write",
    );
    stop_listening(b).await;

    // The first upload lands. The third hold restores it, and says so.
    landed(&first, "the first hold's upload lands").await;
    let c = node("c", dirs[2].path(), &shared).await;
    assert_eq!(
        read_on(c.addr, "c").await,
        "2",
        "the third hold did not restore the first one's late write"
    );
    // The second upload lands under that reader.
    landed(&second, "the second hold's upload lands").await;
    assert_eq!(read_on(c.addr, "c").await, "2");
    stop_listening(c).await;

    let d = node("d", dirs[3].path(), &shared).await;
    assert_eq!(
        read_on(d.addr, "d").await,
        "2",
        "what the third hold's reader saw is gone"
    );
}

/// The objects of actor `t/x`'s history: its segments and snapshots.
async fn history_of_x(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    let all: Vec<object_store::ObjectMeta> = store.list(None).try_collect().await.unwrap();
    let mut keys: Vec<String> = all
        .into_iter()
        .map(|meta| meta.location.to_string())
        .filter(|key| {
            key.contains("/t/x/") && (key.contains("/wal/") || key.contains("/snapshot/"))
        })
        .collect();
    keys.sort();
    keys
}

/// A node of its own for each hold of `t/x`, one after the other on `store`: each
/// is asked `ask` once it serves, and stopped. What the history holds after each.
async fn holds_in_a_row(
    store: &Arc<dyn ObjectStore>,
    asks: &[(&str, &str, &str)],
) -> Vec<Vec<String>> {
    let mut after = Vec::new();
    for (n, (method, path, answer)) in asks.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let id = format!("n{n}");
        let node = node_configured(
            &id,
            dir.path(),
            store,
            Duration::from_secs(300),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(4),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.lease = LeaseConfig::new(6_000, 600, 500, 400).unwrap();
                cluster.heartbeat = Duration::from_secs(1);
            },
        )
        .await;
        let r = send_runnable(node.addr, method, path, "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, *answer, Some(id.as_str())),
            "hold {n}: {}{}",
            r.head,
            r.body
        );
        // Again: nothing more is written for a second read under the same hold.
        if *method == "GET" {
            let r = send_runnable(node.addr, method, path, "").await;
            assert_eq!((r.status, r.body.trim()), (200, *answer), "hold {n}, again");
        }
        after.push(history_of_x(store).await);
        stop_listening(node).await;
    }
    after
}

/// What anchoring costs: a hold that only reads uploads one row if the history
/// does not end in the hold just before it, and the hold after that one nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_hold_that_only_reads_uploads_one_row_and_the_next_none() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let read = ("GET", "/actor/t/x/durable", "1");
    let after = holds_in_a_row(
        &store,
        &[("POST", "/actor/t/x/durable", "1"), read, read, read, read],
    )
    .await;
    let counts: Vec<usize> = after.iter().map(Vec::len).collect();
    let written = counts[0];
    assert_eq!(
        counts,
        [written, written, written + 1, written + 1, written + 2],
        "the first reader is just behind the writer, the second is not and \
         uploads a row, the third is just behind that row: {after:#?}"
    );
}
