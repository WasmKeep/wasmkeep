//! What a node keeps on its disk of actors that left it and come back (ADR
//! 0054, amendment 33).

use super::*;

/// Upgrades of the whole cluster.
const UPGRADES: usize = 4;

/// Node `id` of class `t`, whose actors sleep after 300 ms. No placement at
/// wake-up: an actor nobody holds wakes on the node its request reached.
async fn upgraded(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_millis(300),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().placement = false,
    )
    .await
}

/// The files of `t/x` in `data`, by name, but its database, that database's
/// WAL and shared memory, and its sidecar.
fn beside_its_database(data: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(data.join(test_dir("t")))
        .into_iter()
        .flatten()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("x.db"))
        .filter(|n| !["x.db", "x.db-wal", "x.db-shm", "x.db.replica"].contains(&n.as_str()))
        .collect();
    names.sort();
    names
}

/// Wakes `t/x` on `node` (id `id`), writes it `writes` times, and waits
/// until it sleeps.
pub(super) async fn works_on(store: &Arc<dyn ObjectStore>, node: &Node, id: &str, writes: usize) {
    for i in 0..writes {
        let r = send_reachable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some(id)),
            "write {i} on {id}: {}",
            r.body
        );
    }
    eventually("t/x sleeps", async || {
        lease_holder(store, "x").await.is_none()
    })
    .await;
}

/// `UPGRADES` rolling upgrades of three nodes, each node drained, stopped
/// and started again on its data directory, `t/x` at work on the next node
/// meanwhile: it comes back to each node once an upgrade. What each node
/// then has beside the database of `t/x`.
async fn after_upgrades() -> Vec<(String, Vec<String>)> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ids = ["a", "b", "c"];
    let dirs: Vec<_> = ids.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    for (id, dir) in ids.into_iter().zip(&dirs) {
        nodes.push(Some(upgraded(id, dir.path(), &store).await));
    }
    settle().await;
    works_on(&store, nodes[0].as_ref().unwrap(), "a", 3).await;
    for _ in 0..UPGRADES {
        for i in 0..ids.len() {
            drain(&store, ids[i]).await;
            wait_drain_line(&store, ids[i], "drained").await;
            stop_listening(nodes[i].take().unwrap()).await;
            let next = (i + 1) % ids.len();
            works_on(&store, nodes[next].as_ref().unwrap(), ids[next], 3).await;
            let marker = object_store::path::Path::from(format!("control/drain/{}", ids[i]));
            object_store::ObjectStoreExt::delete(store.as_ref(), &marker)
                .await
                .unwrap();
            announce_intent(&store).await;
            nodes[i] = Some(upgraded(ids[i], dirs[i].path(), &store).await);
            wait_drain_line(&store, ids[i], "serving").await;
            settle().await;
        }
    }
    let r = send_reachable(
        nodes[0].as_ref().unwrap().addr,
        "GET",
        "/actor/t/x/durable",
        "",
    )
    .await;
    let written = 3 * (1 + UPGRADES * ids.len());
    assert_eq!(r.body.trim(), written.to_string(), "a write was lost");
    ids.into_iter()
        .map(str::to_owned)
        .zip(dirs.iter().map(|d| beside_its_database(d.path())))
        .collect()
}

/// With the default retention of an hour, the position each node left the
/// actor at is still in the bucket, below the snapshot a restore starts from.
/// Four copies on a and three on each other node before restores looked
/// there. For an actor back once that position was collected, nothing says yet
/// that the bucket had it: its file is set aside.
#[tokio::test(flavor = "multi_thread")]
async fn rolling_upgrades_leave_no_copy_of_an_actor_that_comes_back() {
    let nothing = ["a", "b", "c"].map(|id| (id.to_owned(), Vec::<String>::new()));
    assert_eq!(after_upgrades().await, nothing);
}

/// A node counts the copies on its disk as it starts, whatever version left
/// them, and leaves them there.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_counts_the_copies_on_its_disk() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let class = data.path().join(test_dir("t"));
    std::fs::create_dir_all(&class).unwrap();
    std::fs::write(class.join("x.db.replaced"), "older").unwrap();
    std::fs::write(class.join("x.db.replaced.2"), "later").unwrap();
    std::fs::write(class.join("x.db.replaced.2-wal"), "its wal").unwrap();
    let _node = upgraded("a", data.path(), &store).await;
    let app = "{tenant=\"default\",app=\"default\"}";
    let counted = [
        format!("wasmkeep_local_copies{app} 2\n"),
        format!("wasmkeep_local_copies_bytes{app} 17\n"),
    ];
    eventually("the copies are counted", async || {
        let page = super::snapshots::metrics_page().await;
        counted.iter().all(|line| page.contains(line.as_str()))
    })
    .await;
    assert_eq!(beside_its_database(data.path()).len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_copies_not_in_use_after_a_move() {
    use object_store::ObjectStoreExt as _;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let start = |id, path| {
        node_configured(
            id,
            path,
            &store,
            Duration::from_secs(60),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| config.cluster.as_mut().unwrap().placement = false,
        )
    };
    let a = start("a", da.path()).await;
    let b = start("b", db.path()).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/traveller/durable", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));

    let report = async |node: &Node| {
        node.service.report_local_copies_for_tests().await;
        let gauges = node.service.gauges();
        let page = wasmkeep_server::metrics::render_for(gauges, node.service.metrics_identity());
        assert!(!page.contains("traveller"));
        let gauge = |name: &str| {
            let key = format!("wasmkeep_local_{name}{{tenant=\"default\",app=\"default\"}} ");
            page.lines()
                .find_map(|line| line.strip_prefix(&key))
                .unwrap_or_else(|| panic!("missing {key}"))
                .parse::<u64>()
                .unwrap()
        };
        (gauge("copies_not_in_use"), gauge("copies_not_in_use_bytes"))
    };
    assert_eq!(report(&a).await, (0, 0));
    let key = request_move(&store, "traveller", "b").await;
    eventually("move finished on b", async || {
        matches!(
            store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ) && lease_holder(&store, "traveller").await.as_deref() == Some("b")
    })
    .await;
    eventually("old mailbox retired", async || a.service.resident() == 0).await;
    let dir = da.path().join(test_dir("t"));
    let bytes = ["traveller.db", "traveller.db.replica"]
        .map(|name| std::fs::metadata(dir.join(name)).unwrap().len());
    assert_eq!(report(&a).await, (1, bytes.iter().sum()));
    assert_eq!(report(&b).await, (0, 0));
}

mod unused {
    use super::*;
    use object_store::{ObjectStoreExt as _, path::Path as Key};
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, Position, StoreId, Tail};
    use wasmkeep_storage::files::{ActorFiles, SIDECAR, WAL};

    const OLD: Duration = Duration::from_secs(8 * 86400);

    async fn bucket() -> Arc<dyn ObjectStore> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = Key::from(wasmkeep_cluster::app_format::key("", "default", "default"));
        store
            .put(
                &key,
                wasmkeep_cluster::app_format::ENABLED_BODY.to_vec().into(),
            )
            .await
            .unwrap();
        store
    }

    async fn start(
        id: &str,
        data: &Path,
        store: &Arc<dyn ObjectStore>,
        adjust: impl FnOnce(&mut ActorConfig),
    ) -> Node {
        let node = node_configured(
            id,
            data,
            store,
            Duration::from_millis(150),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                no_placement(config);
                adjust(config);
            },
        )
        .await;
        settle().await;
        swept(&node, Duration::ZERO, false).await;
        node
    }

    /// A pass with the clock `ahead`, once the job of an earlier one has left the actor's
    /// mailbox: a pass skips an actor that has one, and says nothing of it.
    async fn swept(node: &Node, ahead: Duration, low: bool) -> Vec<Option<u64>> {
        eventually("no mailbox is left", async || node.service.resident() == 0).await;
        node.service.reclaim_for_tests(ahead, low).await
    }

    fn files(data: &Path) -> ActorFiles {
        ActorFiles::new(data.join(test_dir("t")).join("x.db"))
    }

    async fn sleep_here(store: &Arc<dyn ObjectStore>, node: &Node, id: &str) {
        works_on(store, node, id, 3).await;
        eventually("mailbox retired", async || node.service.resident() == 0).await;
    }

    async fn read(node: &Node, expected: &str) {
        let r = send(node.addr, "GET", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, expected));
    }

    /// Asleep: out of memory, its record released.
    async fn asleep(store: &Arc<dyn ObjectStore>, node: &Node) {
        eventually("asleep", async || {
            node.service.resident() == 0 && lease_holder(store, "x").await.is_none()
        })
        .await;
    }

    /// A copy left behind goes while the bucket's history still ends at it,
    /// whoever ran the actor since. Once it was written elsewhere it stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn moved_away_then_back_keeps_every_write() {
        let store = bucket().await;
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let a = start("a", da.path(), &store, |_| {}).await;
        let b = start("b", db.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        read(&b, "3").await;
        asleep(&store, &b).await;
        assert!(files(da.path()).db().exists());
        swept(&a, OLD, false).await;
        assert!(!files(da.path()).db().exists());
        assert!(files(db.path()).db().exists());
        read(&a, "3").await;
        asleep(&store, &a).await;
        sleep_here(&store, &b, "b").await;
        swept(&a, OLD * 2, false).await;
        assert!(files(da.path()).db().exists(), "older than the record");
        read(&a, "6").await;
    }

    /// The scan for alarms of a node that starts reads each database, and SQLite cleans up
    /// after it by the files' names: none goes while it has it open, for the next one there
    /// would be another database.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_that_the_alarm_scan_reads_stays() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        drop(a);
        wasmkeep_storage::faults::hold_next("alarm_scan");
        let a = start("a", dir.path(), &store, |_| {}).await;
        eventually("the scan reads the copy", async || {
            wasmkeep_storage::faults::held("alarm_scan")
        })
        .await;
        swept(&a, OLD, false).await;
        assert!(files(dir.path()).db().exists());
        wasmkeep_storage::faults::release("alarm_scan");
        eventually("the scan has ended", async || {
            !wasmkeep_storage::faults::held("alarm_scan")
        })
        .await;
        eventually("the copy goes", async || {
            swept(&a, OLD, false).await;
            !files(dir.path()).db().exists()
        })
        .await;
        read(&a, "3").await;
    }

    /// The last use is in the file's time: a restart neither forgets it nor
    /// starts it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_neither_forgets_a_read_nor_starts_the_time_again() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        let f = files(dir.path());
        let time = || f.db().metadata().unwrap().modified().unwrap();
        let written = time();
        // Six days on: too young. Then it is only read.
        let six = Duration::from_secs(6 * 86400);
        swept(&a, six, false).await;
        read(&a, "3").await;
        asleep(&store, &a).await;
        assert!(time() > written + six - Duration::from_secs(60));
        drop(a);
        let a = start("a", dir.path(), &store, |_| {}).await;
        swept(&a, OLD, false).await;
        assert!(f.db().exists(), "read two days before");
        swept(&a, OLD * 2, false).await;
        assert!(!f.db().exists());
        read(&a, "3").await;
    }

    /// An actor that ended has a record until its removal. A look at its copy
    /// before that is repeated within the hour, not a day later; and a copy
    /// too young to go is not read whole at every pass while the disk is short.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_that_waits_for_its_removal_is_looked_at_again_in_an_hour() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        let hours = |n: u64| Duration::from_secs(n * 3600);
        let waits = async |ahead, low| swept(&a, ahead, low).await;
        // The app's floor covers it, as once actors of it were removed.
        let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "default");
        let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
            generation: 1_000,
            markers: wasmkeep_cluster::generation_floor::Markers::None,
        };
        let key = Key::from(wasmkeep_cluster::generation_floor::key(&root));
        store.put(&key, floor.encode().into()).await.unwrap();
        assert_eq!(
            waits(hours(48), false).await,
            [Some(6)],
            "its record is there"
        );
        // Removed, and the disk short: a day old at least, or it stays.
        let all: Vec<_> = futures_util::TryStreamExt::try_collect(store.list(None))
            .await
            .unwrap();
        for meta in all {
            let key = meta.location.as_ref();
            if key.ends_with("t/x") || key.contains("t/x/") {
                store.delete(&meta.location).await.unwrap();
            }
        }
        assert_eq!(waits(hours(2), true).await, [Some(6)], "too young");
        assert!(files(dir.path()).db().exists());
        assert_eq!(waits(hours(48), true).await, []);
        assert!(!files(dir.path()).db().exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn asleep_here_age_and_disk_pressure() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        let f = files(dir.path());
        for (secs, low) in [(3500, true), (604700, false)] {
            swept(&a, Duration::from_secs(secs), low).await;
            assert!(f.db().exists());
        }
        let bytes = [f.db(), &f.with(SIDECAR)]
            .map(|p| p.metadata().unwrap().len())
            .iter()
            .sum::<u64>();
        swept(&a, Duration::from_secs(3650), true).await;
        assert!(!f.db().exists() && !f.with(SIDECAR).exists());
        let page = super::super::snapshots::metrics_page().await;
        assert!(page.contains("wasmkeep_local_reclaimed_total{reason=\"unused\"} 1\n"));
        assert!(page.contains(&format!(
            "wasmkeep_local_reclaimed_bytes_total{{reason=\"unused\"}} {bytes}\n"
        )));
        read(&a, "3").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn never_keeps_even_on_a_full_disk() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |c| {
            c.cluster.as_mut().unwrap().local_copy_retention = None
        })
        .await;
        sleep_here(&store, &a, "a").await;
        swept(&a, OLD, true).await;
        assert!(files(dir.path()).db().exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_known_head_without_a_witness_or_tail() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |c| {
            c.peer_held.insert("t".into());
        })
        .await;
        sleep_here(&store, &a, "a").await;
        let key = Key::from(test_key(Family::Owners, "t/x"));
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let record = OwnerRecord::decode(&body).unwrap();
        let mut below = record.clone();
        let Position::Known { txid, .. } = &mut below.recorded.as_mut().unwrap().head else {
            panic!()
        };
        *txid -= 1;
        let mut conflict = record.clone();
        let Position::Known { checksum, .. } = &mut conflict.recorded.as_mut().unwrap().head else {
            panic!()
        };
        *checksum ^= 1;
        let mut tail = record.clone();
        tail.recorded.as_mut().unwrap().tail = Some(Tail {
            node: NodeName::new("b").unwrap(),
            store: StoreId([1; 16]),
            generation: record.generation,
        });
        let mut witness = record.clone();
        witness.holder = Some(("c".into(), "other".into()));
        witness.generation += 1;
        let held = witness.recorded.as_mut().unwrap();
        held.completeness = wasmkeep_cluster::recorded_head::Completeness::LowerBound;
        held.witness = Some(wasmkeep_cluster::recorded_head::Witness {
            node: NodeName::new("b").unwrap(),
            store: StoreId([1; 16]),
        });
        for changed in [
            below,
            conflict,
            tail,
            witness,
            OwnerRecord {
                recorded: None,
                ..record
            },
        ] {
            let bytes = changed.encode();
            assert_eq!(OwnerRecord::decode(&bytes), Some(changed.clone()));
            store.put(&key, bytes.into()).await.unwrap();
            swept(&a, OLD, false).await;
            assert!(files(dir.path()).db().exists(), "{changed:?}");
        }
        store.put(&key, "wasmkeep-owner 99\n".into()).await.unwrap();
        swept(&a, OLD, false).await;
        assert!(files(dir.path()).db().exists());
        store.put(&key, body.into()).await.unwrap();
        swept(&a, OLD, false).await;
        assert!(!files(dir.path()).db().exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_changed_database_set_aside_and_wrong_root_stay() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        let f = files(dir.path());
        let original = std::fs::read(f.db()).unwrap();
        for suffix in [WAL, ".replaced.1", ""] {
            std::fs::write(f.with(suffix), b"unrecorded").unwrap();
            swept(&a, OLD, false).await;
            assert!(f.db().exists() && f.with(suffix).exists(), "{suffix}");
            std::fs::remove_file(f.with(suffix)).unwrap();
        }
        std::fs::write(f.db(), original).unwrap();
        let root = Key::from("apps/default/default/reclaim-root");
        store
            .put(&root, "wasmkeep-reclaim-root 1\nother\n".into())
            .await
            .unwrap();
        swept(&a, OLD, false).await;
        swept(&a, OLD, false).await;
        assert!(f.db().exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hole_or_a_record_changed_during_the_listing_keeps_the_copy() {
        let flaky = Arc::new(Flaky::new(bucket().await, Arc::default()));
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        let f = files(dir.path());
        let key = Key::from(test_key(Family::Owners, "t/x"));
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        // A newer segment with its predecessor missing.
        let orphan = Key::from(test_key(
            Family::History,
            "t/x/wal/0000000000000009-0000000000000008-0000000000000008.ltx",
        ));
        store.put(&orphan, vec![1; 128].into()).await.unwrap();
        swept(&a, OLD, false).await;
        assert!(f.db().exists());
        store.delete(&orphan).await.unwrap();

        let (entered, held) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        *flaky.hold_next_list_of.lock().unwrap() = Some(HeldListing {
            prefix: test_key(Family::History, "t/x"),
            entered,
            release,
        });
        let change = async {
            held.await.unwrap();
            store.put(&key, "wasmkeep-owner 99\n".into()).await.unwrap();
            resume.send(()).unwrap();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(swept(&a, OLD, false), change);
        })
        .await
        .unwrap();
        assert!(f.db().exists());
        store.put(&key, body.into()).await.unwrap();
        swept(&a, OLD, false).await;
        assert!(!f.db().exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bucket_error_silence_and_read_only_wake_during_a_job() {
        let flaky = Arc::new(Flaky::new(bucket().await, Arc::default()));
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let dir = tempfile::tempdir().unwrap();
        let a = start("a", dir.path(), &store, |_| {}).await;
        sleep_here(&store, &a, "a").await;
        let f = files(dir.path());
        let owner = test_key(Family::Owners, "t/x");
        *flaky.fail_gets_of.lock().unwrap() = Some(owner.clone());
        swept(&a, OLD, false).await;
        assert!(f.db().exists());
        *flaky.fail_gets_of.lock().unwrap() = None;
        let (entered, held) = oneshot::channel();
        let (_release, release) = oneshot::channel();
        *flaky.hold_next_get_of.lock().unwrap() = Some(HeldRequest {
            key: owner,
            entered,
            release,
        });
        swept(&a, OLD, false).await;
        tokio::time::timeout(Duration::from_secs(1), held)
            .await
            .unwrap()
            .unwrap();
        assert!(f.db().exists());

        let (entered, held) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        *flaky.hold_next_list_of.lock().unwrap() = Some(HeldListing {
            prefix: test_key(Family::History, "t/x"),
            entered,
            release,
        });
        let pass = swept(&a, OLD, false);
        let queued = async {
            held.await.unwrap();
            let wake = read(&a, "3");
            let unblock = async {
                while a.service.jobs_waiting_for_tests("t", "x") == 0 {
                    tokio::task::yield_now().await;
                }
                resume.send(()).unwrap();
            };
            tokio::join!(wake, unblock);
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(pass, queued);
        })
        .await
        .unwrap();
        assert_eq!(flaky.history_gets.load(Ordering::SeqCst), 0);
        eventually("read-only wake ended", async || {
            a.service.resident() == 0 && lease_holder(&store, "x").await.is_none()
        })
        .await;
        swept(&a, OLD, false).await;
        assert!(f.db().exists());
        swept(&a, OLD * 2, false).await;
        assert!(!f.db().exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn interrupted_removal_restarts_at_the_bucket_head() {
        for point in ["reclaim:companions", "reclaim:database"] {
            let store = bucket().await;
            let dir = tempfile::tempdir().unwrap();
            let a = start("a", dir.path(), &store, |_| {}).await;
            sleep_here(&store, &a, "a").await;
            wasmkeep_storage::faults::fail_next(point);
            swept(&a, OLD, false).await;
            let f = files(dir.path());
            assert!(f.with(SIDECAR).exists());
            assert_eq!(f.db().exists(), point == "reclaim:companions");
            drop(a);
            let b = start("b", dir.path(), &store, |_| {}).await;
            read(&b, "3").await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sealed_copy_restores_but_a_plain_object_blocks_removal() {
        let store = bucket().await;
        let dir = tempfile::tempdir().unwrap();
        let secret = wasmkeep_server::secrets::SecretsKey::generate().unwrap();
        sealed_app::seal_app(
            &sealed_state::whole(&store),
            &sealed_state::root("default"),
            &secret,
            wasmkeep_server::state_keys::Use::SealedOnly,
        )
        .await;
        let sealed = |c: &mut ActorConfig| {
            c.cluster.as_mut().unwrap().sealing = wasmkeep_server::SealingConfig {
                secrets: vec![secret.clone()],
                on: true,
                serves: true,
                ..Default::default()
            }
        };
        let a = start("a", dir.path(), &store, sealed).await;
        sleep_here(&store, &a, "a").await;
        let f = files(dir.path());
        // The same names, but no key of the app sealed what is under them.
        let history = Key::from(test_key(Family::History, "t/x"));
        let listed: Vec<_> = futures_util::TryStreamExt::try_collect(store.list(Some(&history)))
            .await
            .unwrap();
        let mut saved = Vec::new();
        for meta in listed {
            let body = store.get(&meta.location).await.unwrap();
            saved.push((meta.location.clone(), body.bytes().await.unwrap()));
            store
                .put(&meta.location, vec![0; 128].into())
                .await
                .unwrap();
        }
        swept(&a, OLD, false).await;
        assert!(f.db().exists());
        for (key, body) in saved {
            store.put(&key, body.into()).await.unwrap();
        }
        // Another process of the node, which uploaded none of it.
        drop(a);
        let a = start("a", dir.path(), &store, sealed).await;
        swept(&a, OLD, false).await;
        assert!(!f.db().exists());
        read(&a, "3").await;
    }
}
