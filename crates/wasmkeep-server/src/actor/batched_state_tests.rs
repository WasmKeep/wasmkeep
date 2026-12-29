//! A real `ActorState` of a batched hold (ADR 0034): dropped without a
//! step before the drop, as the mailbox drops a state after a panic, and
//! its uploader's deadlines.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;
use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_runtime::{BoxError, MailboxConfig, Mailboxes};
use wasmkeep_storage::{Storage, StorageConfig};

use super::uploads::post_completion;
use super::*;
use crate::cluster::ClusterConfig;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) async fn node(store: &Arc<dyn ObjectStore>) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client("a", "http://a-drop", Arc::clone(store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let node = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    node.identity().await.unwrap();
    let started = std::time::Instant::now();
    while !node.node_lease_valid() {
        assert!(started.elapsed() < Duration::from_secs(3), "never valid");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    node
}

/// A state for `address`, with nothing loaded: a class whose component
/// exports nothing (no event runs here) and this node's cluster.
pub(super) fn state(
    address: ActorAddress,
    residency: wasmkeep_runtime::Residency,
    storage: Storage,
    cluster: Arc<Cluster>,
) -> ActorState {
    let runtime = crate::test_runtime();
    let component = runtime
        .compile(&wat::parse_str("(component)").unwrap())
        .unwrap();
    let pre = Linker::<ActorHost>::new(runtime.engine())
        .instantiate_pre(&component)
        .unwrap();
    let class = Arc::new(ActorClass {
        pre,
        version: "v".into(),
        seq: 0,
        rules: Arc::default(),
        env: Arc::default(),
        requires: Arc::default(),
        warned: Arc::default(),
        writes: crate::apps::Writes::Batched,
        apart: None,
        spread: false,
    });
    ActorState {
        timing: super::timing::Timing::new(
            &crate::metrics::app_labels("t", "default"),
            address.class(),
        ),
        usage: Arc::default(),
        app_labels: crate::metrics::app_labels("t", "default"),
        app_name: Arc::from("t/default"),
        moves: Arc::default(),
        secrets_blocked: Arc::default(),
        address,
        epoch: "6e340b9cffb37a98".into(),
        incarnation: None,
        uncounted_here: None,
        class,
        runtime,
        storage,
        sql_queue: None,
        limits: EventLimits {
            cpu: Duration::from_millis(50),
            wall: Duration::from_secs(30),
            retry_initial: Duration::from_secs(1),
            retry_max: Duration::from_secs(10),
            max_unsent_age: Duration::from_millis(500),
        },
        alarms: crate::alarm::spawn(|_, _, _| {}),
        alarm_failures: 0,
        starting: None,
        delivered_alarm: None,
        service: Arc::default(),
        sockets: Arc::default(),
        chain: Arc::from(Vec::new()),
        db: None,
        live: None,
        cluster: Some(cluster),
        held: None,
        owner_hint: None,
        behind_deploy: false,
        activation_interrupted: false,
        anchored: None,
        woke_ended: None,
        waiting: None,
        egress: Arc::default(),
        guest_log: crate::guest_log::GuestLog::default(),
        residency,
        collecting: Arc::default(),
        stepped: false,
        completion_waiting: Arc::default(),
        event_hold: None,
        peer_level: None,
    }
}

/// Restores `s` under a batched hold of this node: its first snapshot
/// uploaded, its database capturing in batched mode, nothing loaded.
pub(super) async fn restored(s: &mut ActorState) {
    let cluster = s.cluster.clone().unwrap();
    let hold = LeaseHold::acquire(&cluster, &s.address).await.unwrap();
    let (view, generation) = (hold.view(), hold.generation().unwrap());
    let path = s.storage.db_path(s.address.class(), s.address.name());
    let mut replica = Replica::restore(&cluster, &s.address, view, generation, path, 1 << 30)
        .await
        .unwrap();
    let mut db = s
        .residency
        .retain(s.storage.open(s.address.class(), s.address.name()).unwrap());
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    assert!(
        replica
            .ship_snapshot(&all, crate::replica::SnapshotKind::First)
            .await
            .unwrap()
    );
    let mut held = Held::new(hold, crate::apps::Writes::Batched);
    held.restored(Arc::new(tokio::sync::Mutex::new(replica)), false);
    s.held = Some(held);
    s.db = Some(db);
    s.ensure_batched_capture().await.unwrap();
}

/// This node's cluster and a mailbox of batched states without a step
/// before the drop.
struct Fixture {
    cluster: Arc<Cluster>,
    mailboxes: Mailboxes<ActorState>,
    _dir: tempfile::TempDir,
}

async fn fixture() -> Fixture {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let cluster = node(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let (factory_storage, factory_cluster) = (storage, Arc::clone(&cluster));
    let mailboxes = Mailboxes::new_with_residency(
        MailboxConfig::default(),
        move |address: ActorAddress, residency| {
            let (storage, cluster) = (factory_storage.clone(), Arc::clone(&factory_cluster));
            async move { Ok::<_, BoxError>(state(address, residency, storage, cluster)) }
        },
    );
    Fixture {
        cluster,
        mailboxes,
        _dir: dir,
    }
}

/// A capture asked for past its deadline starts nothing, even with room in
/// the node budget: what follows the reservation (the replica's lock, the
/// hand-off) is not waited for past it (ADR 0034, section 4). The boundary
/// stays for the next capture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capture_past_its_deadline_starts_nothing() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "late").unwrap();
    let got = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                let db = s.db.as_mut().unwrap();
                db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
                let b = db.mark_boundary().unwrap().unwrap();
                let slot = s.batched_replica().unwrap();
                slot.lock()
                    .await
                    .note_named_boundary(b, std::time::Instant::now(), None);
                let samples = crate::metrics::METRICS.unsent_age_seconds.count();
                let past = tokio::time::Instant::now();
                tokio::time::sleep(Duration::from_millis(5)).await;
                let db = s.db.as_mut().unwrap();
                let started = super::uploads::pump(
                    &slot,
                    &mut super::uploads::DbAt::Resident(db),
                    None,
                    Some(past),
                )
                .await
                .unwrap();
                // No capture, no sample of the unsent age (section 16).
                assert_eq!(crate::metrics::METRICS.unsent_age_seconds.count(), samples);
                let idle = slot.lock().await.uploader_idle();
                (
                    started,
                    idle,
                    s.db.as_ref().unwrap().has_pending_boundaries(),
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (false, true, true));
    f.mailboxes.hibernate(&address);
    drop(f.cluster);
}

/// A batched hold whose database committed after its last boundary is
/// given up when its state drops without a step, never parked or released
/// as flushed, and that commit counts as dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_state_dropped_without_a_step_counts_its_unmarked_commits() {
    let Fixture {
        cluster,
        mailboxes,
        _dir,
    } = fixture().await;
    let address = ActorAddress::new("t", "c", "x").unwrap();
    let before = crate::metrics::METRICS
        .plain_events_dropped
        .get(&[("reason", "panic")])
        .load(std::sync::atomic::Ordering::Relaxed);
    mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                // Committed, never marked: the event never reached its end.
                s.db.as_mut()
                    .unwrap()
                    .exec("INSERT INTO t VALUES (1)", &[])
                    .unwrap();
            })
        })
        .await
        .unwrap();
    // No step is registered: the state drops as after a panic.
    mailboxes.hibernate(&address);
    let started = std::time::Instant::now();
    while cluster.holds_here(&address) {
        assert!(started.elapsed() < Duration::from_secs(5), "never dropped");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let after = crate::metrics::METRICS
        .plain_events_dropped
        .get(&[("reason", "panic")])
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(after - before, 1, "the unmarked commit is counted");
    assert!(!cluster.is_parked(&address));
}

/// A flush to the barrier ends by its deadline even when what it waits on
/// first does not answer (here the replica, held elsewhere): a clean
/// stop's step never outlasts the stop (ADR 0034, section 10).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_to_the_barrier_ends_by_its_deadline_whatever_it_waits_on() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "stuck").unwrap();
    let took = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                s.db.as_mut()
                    .unwrap()
                    .exec("INSERT INTO t VALUES (1)", &[])
                    .unwrap();
                let slot = s.batched_replica().unwrap();
                let held = Arc::clone(&slot).lock_owned().await;
                let started = tokio::time::Instant::now();
                let barrier = s
                    .flush_to_barrier(Some(started + Duration::from_millis(200)))
                    .await;
                drop(held);
                (barrier, started.elapsed())
            })
        })
        .await
        .unwrap();
    assert_eq!(took.0, None);
    assert!(took.1 < Duration::from_secs(2), "{:?}", took.1);
    f.mailboxes.hibernate(&address);
}

/// A write of the host in a database that no instance has open (a fence, an alarm
/// entry cleared) ends in a head that no longer shows that a restore of the whole app
/// put the actor back. So the count is in the same upload, and the actor finds it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hosts_own_write_counts_a_restore_of_the_whole_app_too() {
    use wasmkeep_cluster::incarnation::{COUNTED_KEY, LIFE_KEY, RESTORES_KEY};
    for writes in [crate::apps::Writes::Strict, crate::apps::Writes::Batched] {
        let f = fixture().await;
        let address = ActorAddress::new("t", "c", "back").unwrap();
        let open = async move |s: &mut ActorState| {
            Arc::get_mut(&mut s.class).unwrap().writes = writes;
            s.ensure_owner().await.unwrap();
            let db = s.storage.open(s.address.class(), s.address.name()).unwrap();
            let db = s.residency.retain(db);
            s.start_replication(db).await.unwrap()
        };
        let life = "00112233445566778899aabbccddeeff";
        f.mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    s.db = Some(open(s).await);
                    assert!(s.fence().await);
                    for (key, value) in [(INIT_VERSION_KEY, "v"), (LIFE_KEY, life)] {
                        assert!(s.write_host_meta(key, value.into(), "a test").await);
                    }
                })
            })
            .await
            .unwrap();
        f.mailboxes.hibernate(&address);
        let started = std::time::Instant::now();
        while f.cluster.holds_here(&address) {
            assert!(started.elapsed() < Duration::from_secs(5), "never dropped");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // What the backup had, by its generation.
        let restored = wasmkeep_cluster::restored_to::RestoredTo {
            generation: 1,
            at_ms: 5,
            id: "a".into(),
        };
        f.cluster.restored_to.set(restored).unwrap();
        let (counted, metas, value) = f
            .mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    s.db = Some(open(s).await);
                    assert_eq!(s.put_back().await.as_deref(), Some("5 a"));
                    assert!(s.fence().await);
                    let counted = s.put_back().await.is_none();
                    let mut metas = Vec::new();
                    for key in [OPERATOR_RESTORE_KEY, COUNTED_KEY, RESTORES_KEY, LIFE_KEY] {
                        metas.push(s.restore_meta(key).await.unwrap().unwrap());
                    }
                    let mut db = s.db.take().unwrap();
                    s.learn_incarnation(&mut db).unwrap();
                    s.db = Some(db);
                    (counted, metas, s.incarnation().unwrap())
                })
            })
            .await
            .unwrap();
        assert!(counted, "{writes:?}: the head moved");
        assert_eq!(metas[..3], ["5 a", "5 a", "1"], "{writes:?}");
        assert!(metas[3].len() == 32 && metas[3] != life, "{writes:?}");
        assert!(value.ends_with(".1"), "{writes:?}: {value}");
        f.mailboxes.hibernate(&address);
    }
}

/// A hold that opened the database another way and uploads anything before the restore
/// of the app is counted sends nothing, and is given up: the head still shows that the
/// actor was put back, and the next hold counts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_uploaded_before_a_restore_of_the_whole_app_is_counted() {
    for writes in [crate::apps::Writes::Strict, crate::apps::Writes::Batched] {
        let f = fixture().await;
        let address = ActorAddress::new("t", "c", "early").unwrap();
        let owned = async move |s: &mut ActorState| {
            Arc::get_mut(&mut s.class).unwrap().writes = writes;
            s.ensure_owner().await.unwrap();
        };
        f.mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    owned(s).await;
                    let db = s.storage.open(s.address.class(), s.address.name()).unwrap();
                    let db = s.residency.retain(db);
                    s.db = Some(s.start_replication(db).await.unwrap());
                    let life = "00112233445566778899aabbccddeeff".to_owned();
                    let key = wasmkeep_cluster::incarnation::LIFE_KEY;
                    assert!(s.write_host_meta(key, life, "a test").await);
                })
            })
            .await
            .unwrap();
        f.mailboxes.hibernate(&address);
        let gone = async || {
            let started = std::time::Instant::now();
            while f.cluster.holds_here(&address) {
                assert!(started.elapsed() < Duration::from_secs(5), "never dropped");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        gone().await;
        let restored = wasmkeep_cluster::restored_to::RestoredTo {
            generation: 1,
            at_ms: 5,
            id: "a".into(),
        };
        f.cluster.restored_to.set(restored).unwrap();
        let refused = f
            .mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    owned(s).await;
                    // As the alarm's read opens it, for a reader.
                    let _ = s.without_state().await;
                    let slot = s.replica().cloned().unwrap();
                    let mut replica = slot.lock().await;
                    let head = replica.head();
                    let db = s.db.as_mut().unwrap();
                    db.start_capture().unwrap();
                    db.set_meta("another", "write").unwrap();
                    let changes = db.take_changes().unwrap().unwrap();
                    let sent = replica.ship(&changes).await;
                    assert_eq!(replica.head(), head);
                    (sent.unwrap_err().to_string(), replica.failed().is_some())
                })
            })
            .await
            .unwrap();
        assert!(
            refused.0.contains("before the restore of the app"),
            "{refused:?}"
        );
        assert!(refused.1, "{writes:?}: the hold goes on");
        f.mailboxes.hibernate(&address);
        gone().await;
        let next = f
            .mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    owned(s).await;
                    s.put_back().await
                })
            })
            .await
            .unwrap();
        assert_eq!(next.as_deref(), Some("5 a"), "{writes:?}: still seen");
        f.mailboxes.hibernate(&address);
    }
}

#[tokio::test]
async fn actor_restore_meta_does_not_make_an_idle_database_resident() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "metadata").unwrap();
    f.mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                assert!(s.db.is_none());
                assert_eq!(s.restore_meta(OPERATOR_RESTORE_KEY).await.unwrap(), None);
                assert!(s.db.is_none(), "metadata read retained an idle database");
            })
        })
        .await
        .unwrap();
}

/// #757's live path: a step before the drop cut by an arriving job leaves
/// the database with the work it was running (`pending_db`); the job then
/// drops the instance (here its class went; new code or a deploy ahead
/// does the same). The connection must come back to the state, still
/// capturing in batched mode with its uncaptured commit, never close on
/// its own under the live hold: the next instance would open the file
/// again and checkpoint that commit into the main file, in no segment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_instance_dropped_while_its_database_work_runs_gives_the_connection_back() {
    use std::sync::atomic::Ordering;
    let tripped = super::admission_tests::count_live_hold_trips();
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "cut").unwrap();
    let wasm = super::admission_tests::guests::build_guest("tests/guests/test-actor", "test_actor");
    let dir = tempfile::tempdir().unwrap();
    let got = f
        .mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                let component = s.runtime.compile(&wasm).unwrap();
                let pre = super::classes::actor_linker(&s.runtime)
                    .unwrap()
                    .instantiate_pre(&component)
                    .unwrap();
                let mut class = ActorClass::clone(&s.class);
                class.pre = pre;
                s.class = Arc::new(class);
                restored(s).await;
                s.prepare().await.unwrap().unwrap();
                let live = s.live.as_mut().unwrap();
                with_db(&mut live.store, |db| {
                    db.exec("INSERT INTO t VALUES (1)", &[])
                })
                .await
                .unwrap()
                .unwrap();
                // The step's work, cut while it runs.
                let (release, held) = std::sync::mpsc::channel::<()>();
                let cut = tokio::time::timeout(
                    Duration::from_millis(30),
                    live.store.data_mut().with_db(move |_db| {
                        let _ = held.recv();
                    }),
                )
                .await;
                assert!(cut.is_err(), "the work was cut");
                // The job that cut it finds the class gone.
                let service =
                    ActorService::new(s.runtime.clone(), ActorConfig::new(dir.path()), vec![])
                        .unwrap();
                s.service.set(Arc::downgrade(&service.inner)).unwrap();
                let releaser = std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(100));
                    let _ = release.send(());
                });
                let refused = s.refresh_class().await;
                releaser.join().unwrap();
                // Any work left running has ended by now.
                tokio::time::sleep(Duration::from_millis(200)).await;
                let db = s.db.as_ref();
                (
                    refused.is_err(),
                    s.live.is_none(),
                    db.is_some_and(|db| db.batched_capture_enabled()),
                    db.map(|db| db.has_unmarked_commits().unwrap()),
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (true, true, true, Some(true)));
    assert_eq!(
        tripped.load(Ordering::SeqCst),
        0,
        "the live-hold check tripped"
    );
    f.mailboxes.hibernate(&address);
}

/// `s`'s class runs the test guest from here on.
fn with_guest(s: &mut ActorState, wasm: &[u8]) {
    let component = s.runtime.compile(wasm).unwrap();
    let pre = super::classes::actor_linker(&s.runtime)
        .unwrap()
        .instantiate_pre(&component)
        .unwrap();
    let mut class = ActorClass::clone(&s.class);
    class.pre = pre;
    s.class = Arc::new(class);
}

/// The resident database's connection is lost under the batched hold, as
/// database work dropped with an instance used to close it (#757): closed
/// without the live-hold check, its commits left in the WAL.
fn lose_connection(s: &mut ActorState) {
    let mut db = s.db.take().expect("a resident database");
    db.forget_hold_unrun();
    drop(db);
}

/// Commits a row and marks a boundary after it, recorded with the replica,
/// as an event's end does.
async fn commit_and_mark(s: &mut ActorState) {
    let db = s.db.as_mut().unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let b = db.mark_boundary().unwrap().unwrap();
    s.batched_replica()
        .unwrap()
        .lock()
        .await
        .note_named_boundary(b, std::time::Instant::now(), None);
}

/// A batched hold whose database closed while its replica still has a
/// boundary marked and not captured never reaches a `Flushed` barrier: the
/// marked commits are in no segment (#812). Before, the flush found
/// nothing to capture on a closed database, forgot the marks and reported
/// the hold flushed, which released it as if nothing was lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batched_hold_whose_database_closed_with_marks_is_not_flushed() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "closed").unwrap();
    let got = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                commit_and_mark(s).await;
                lose_connection(s);
                let unmarked = s.unmarked_commits();
                let barrier = s.flush_to_barrier(None).await;
                (unmarked, barrier)
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (None, Some(Barrier::GaveUp(Dropped::Failure))));
    f.mailboxes.hibernate(&address);
}

/// A batched hold restored with no database opened yet (an alarm's flush
/// before its event, say) is at its barrier: no capture token is made
/// without a database, so it is never taken for a hold whose database
/// was lost under it (#812).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batched_hold_with_nothing_opened_flushes_and_keeps_no_token() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "unopened").unwrap();
    let got = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                let cluster = s.cluster.clone().unwrap();
                let hold = LeaseHold::acquire(&cluster, &s.address).await.unwrap();
                let (view, generation) = (hold.view(), hold.generation().unwrap());
                let path = s.storage.db_path(s.address.class(), s.address.name());
                let replica =
                    Replica::restore(&cluster, &s.address, view, generation, path, 1 << 30)
                        .await
                        .unwrap();
                let mut held = Held::new(hold, crate::apps::Writes::Batched);
                held.restored(Arc::new(tokio::sync::Mutex::new(replica)), false);
                s.held = Some(held);
                let barrier = s.flush_to_barrier(None).await;
                (
                    barrier,
                    s.unmarked_commits(),
                    s.held.as_ref().map(Held::captures),
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (Some(Barrier::Flushed), Some(false), Some(false)));
    f.mailboxes.hibernate(&address);
}

/// The completion job on such a hold gives the actor up instead of
/// forgetting the marks (#812).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_completion_on_a_closed_database_with_marks_gives_the_hold_up() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "completion").unwrap();
    let held = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                commit_and_mark(s).await;
                lose_connection(s);
                s.complete_uploads().await;
                s.held.is_some()
            })
        })
        .await
        .unwrap();
    assert!(!held, "the hold outlived its lost marks");
    f.mailboxes.hibernate(&address);
}

/// The next event on such a hold does not open the file again under it:
/// a new capture's first checkpoint would move the commits no segment
/// holds into the main file, and the actor would serve them as if
/// replicated (the loss before #803). The hold is given up instead, so
/// the next event restores from the bucket (#812).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_after_the_connection_was_lost_gives_the_hold_up_instead_of_reopening() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "reopen").unwrap();
    let wasm = super::admission_tests::guests::build_guest("tests/guests/test-actor", "test_actor");
    let got = f
        .mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                with_guest(s, &wasm);
                restored(s).await;
                commit_and_mark(s).await;
                lose_connection(s);
                let ready = s.ensure_ready().await;
                (ready.is_err(), s.held.is_some(), s.live.is_some())
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (true, false, false));
    f.mailboxes.hibernate(&address);
}

/// The jobs that read the database without an instance (the WebSocket
/// upgrade's alarm probe, a move's take, an operator delete, a blob sweep's
/// judgement, an alarm's check for state) do not open the file again under
/// a batched hold that lost its connection either: they give the hold up,
/// and no flush after them reports it flushed (#812). Before, each opened
/// it and kept the connection, which the next `prepare` adopted: its new
/// capture's checkpoint took the marked commits, and the flush forgot the
/// marks and reported `Flushed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_without_an_instance_gives_a_lost_database_up_instead_of_reopening() {
    let f = fixture().await;
    for opener in ["alarm", "delete_marks", "restore_meta", "without_state"] {
        let address = ActorAddress::new("t", "c", opener).unwrap();
        let got = f
            .mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    restored(s).await;
                    commit_and_mark(s).await;
                    lose_connection(s);
                    match opener {
                        "alarm" => s.arm_committed_alarm().await,
                        "delete_marks" => drop(s.delete_marks().await),
                        "restore_meta" => drop(s.restore_meta(OPERATOR_RESTORE_KEY).await),
                        _ => drop(s.without_state().await),
                    }
                    let reopened = s.db.is_some();
                    let held = s.held.is_some();
                    let barrier = s.flush_to_barrier(None).await;
                    (reopened, held, barrier)
                })
            })
            .await
            .unwrap();
        assert_eq!(got, (false, false, None), "{opener}");
        f.mailboxes.hibernate(&address);
    }
}

/// `prepare` failing after it took the kept database (here instantiating
/// a component without the actor's exports) gives the connection back,
/// still capturing in batched mode under the hold, instead of closing it
/// with commits no segment holds (#812).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_prepare_keeps_the_batched_database() {
    use std::sync::atomic::Ordering;
    let tripped = super::admission_tests::count_live_hold_trips();
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "unprepared").unwrap();
    let got = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                s.db.as_mut()
                    .unwrap()
                    .exec("INSERT INTO t VALUES (1)", &[])
                    .unwrap();
                let prepared = s.prepare().await;
                let db = s.db.as_ref();
                (
                    prepared.is_err(),
                    s.held.is_some(),
                    db.is_some_and(|db| db.batched_capture_enabled()),
                    db.map(|db| db.has_unmarked_commits().unwrap()),
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (true, true, true, Some(true)));
    assert_eq!(
        tripped.load(Ordering::SeqCst),
        0,
        "the live-hold check tripped"
    );
    f.mailboxes.hibernate(&address);
}

/// The same for `prepare`'s read of the blob incarnation, here a value
/// that is not one (#812).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepare_refusing_the_blob_incarnation_keeps_the_batched_database() {
    use std::sync::atomic::Ordering;
    let tripped = super::admission_tests::count_live_hold_trips();
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "incarnation").unwrap();
    let got = f
        .mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                let db = s.db.as_mut().unwrap();
                db.set_meta(BLOB_INCARNATION_KEY, "not an incarnation")
                    .unwrap();
                db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
                let prepared = s.prepare().await;
                let db = s.db.as_ref();
                (
                    prepared.is_err_and(|e| e.contains("incarnation")),
                    s.held.is_some(),
                    db.is_some_and(|db| db.batched_capture_enabled()),
                    db.map(|db| db.has_unmarked_commits().unwrap()),
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (true, true, true, Some(true)));
    assert_eq!(
        tripped.load(Ordering::SeqCst),
        0,
        "the live-hold check tripped"
    );
    f.mailboxes.hibernate(&address);
}

/// `delete_marks`' read of a resident database that a shutting-down
/// runtime drops before it runs closes it without the live-hold check, as
/// the other spawns of #803 do (#812).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_marks_dropped_unrun_closes_without_the_live_hold_check() {
    use futures_util::FutureExt as _;
    use std::sync::atomic::Ordering;
    let tripped = super::admission_tests::count_live_hold_trips();
    let f = fixture().await;
    let shut = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let handle = shut.handle().clone();
    shut.shutdown_background();
    let address = ActorAddress::new("t", "c", "marks").unwrap();
    let refused = f
        .mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                s.db.as_mut()
                    .unwrap()
                    .exec("INSERT INTO t VALUES (1)", &[])
                    .unwrap();
                let _shut = handle.enter();
                s.delete_marks()
                    .now_or_never()
                    .expect("a refused spawn ends at once")
                    .is_err()
            })
        })
        .await
        .unwrap();
    assert!(refused);
    assert_eq!(
        tripped.load(Ordering::SeqCst),
        0,
        "the live-hold check tripped"
    );
    f.mailboxes.hibernate(&address);
}

/// `finish` takes the instance after the event's replication, whose
/// hand-off wait a clean stop's deadline can cut with the capture still
/// queued on the database. The instance's database is then recovered from
/// that work, not closed by it under the hold, which a `Flushed` step
/// would then report on a closed database (#812).
#[test]
fn an_instance_finished_past_a_stop_deadline_keeps_its_database() {
    use std::sync::atomic::Ordering;
    let tripped = super::admission_tests::count_live_hold_trips();
    let wasm = super::admission_tests::guests::build_guest("tests/guests/test-actor", "test_actor");
    // One blocking thread: the hand-off queues behind work this test holds.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        let f = fixture().await;
        let address = ActorAddress::new("t", "c", "finish").unwrap();
        let got = f
            .mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    with_guest(s, &wasm);
                    restored(s).await;
                    s.prepare().await.unwrap().unwrap();
                    let live = s.live.as_mut().unwrap();
                    with_db(&mut live.store, |db| {
                        db.exec("INSERT INTO t VALUES (1)", &[])
                    })
                    .await
                    .unwrap()
                    .unwrap();
                    // The node's budget full: the capture waits for room
                    // before its hand-off.
                    let budget = super::uploads::hold_node_upload_budget();
                    let waits = crate::metrics::METRICS
                        .batched_waits
                        .get(&[("reason", "budget")]);
                    let before = waits.load(Ordering::SeqCst);
                    let stop = tokio::time::Instant::now() + Duration::from_millis(1_500);
                    s.cluster.as_ref().unwrap().stop_by(stop);
                    let (release, held) = std::sync::mpsc::channel::<()>();
                    let side = tokio::spawn(async move {
                        while waits.load(Ordering::SeqCst) == before {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        // The one blocking thread taken, then room made: the
                        // hand-off queues behind it until past the stop.
                        let (started, running) = tokio::sync::oneshot::channel();
                        let blocker = tokio::task::spawn_blocking(move || {
                            let _ = started.send(());
                            let _ = held.recv();
                        });
                        running.await.unwrap();
                        drop(budget);
                        tokio::time::sleep_until(stop + Duration::from_millis(300)).await;
                        let _ = release.send(());
                        blocker.await.unwrap();
                    });
                    s.finish(true, false).await;
                    side.await.unwrap();
                    // Whatever work was left ends now.
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    (
                        s.live.is_none(),
                        s.held.is_some(),
                        s.db.as_ref().is_some_and(|db| db.batched_capture_enabled()),
                    )
                })
            })
            .await
            .unwrap();
        assert_eq!(got, (true, true, true));
        f.mailboxes.hibernate(&address);
    });
    assert_eq!(
        tripped.load(Ordering::SeqCst),
        0,
        "the live-hold check tripped"
    );
}

// Fail the blocking read after the alarm's flush, or leave a failed worker
// for the second drain in finish. Only the scoped mailbox job sees it.
tokio::task_local! {
    pub(super) static FAIL_ALARM_READ: ();
    static FAIL_DELETE_DRAIN: ();
}

pub(super) fn fail_delete_drain_if_requested(s: &mut ActorState) {
    if FAIL_DELETE_DRAIN.try_with(|_| ()).is_ok() {
        fail_worker(s.live.as_mut().unwrap().store.data_mut());
    }
}

fn fail_worker(host: &mut ActorHost) {
    let work = super::host::Unrun::new(host.db.take().unwrap());
    host.pending_db = Some(tokio::task::spawn_blocking(move || {
        let _work = work;
        panic!("database worker failed")
    }));
}

fn self_deletes() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    let m = &crate::metrics::METRICS;
    let labels = &[("how", "self")];
    (
        m.actor_deletes.get(labels).load(Ordering::Relaxed),
        m.actor_delete_failures.get(labels).load(Ordering::Relaxed),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_self_delete_fails_when_the_event_gives_the_hold_up() {
    check_self_delete("replication").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_self_delete_fails_when_the_database_worker_fails() {
    check_self_delete("last-drain").await;
    check_self_delete("first-drain").await;
}

async fn check_self_delete(failure: &'static str) {
    let f = fixture().await;
    let wasm = super::admission_tests::guests::build_guest("tests/guests/test-actor", "test_actor");
    let address = ActorAddress::new("t", "c", failure).unwrap();
    let (done, failed) = self_deletes();
    let result = f
        .mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                with_guest(s, &wasm);
                restored(s).await;
                s.prepare().await.unwrap().unwrap();
                assert!(s.incarnation().is_some());
                let host = s.live.as_mut().unwrap().store.data_mut();
                host.delete_requested = true;
                let named = match failure {
                    "replication" => {
                        s.replica().unwrap().lock().await.fail("upload failed");
                        s.finish(false, true).await
                    }
                    "first-drain" => {
                        fail_worker(host);
                        s.finish(false, true).await
                    }
                    _ => FAIL_DELETE_DRAIN.scope((), s.finish(false, true)).await,
                };
                (
                    named.is_none(),
                    s.held.is_none(),
                    s.live.is_none(),
                    s.db.is_none(),
                    // Whatever the way out, the deleted life's is not kept.
                    s.incarnation().is_none(),
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(self_deletes(), (done, failed + 1), "{failure}");
    assert_eq!(result, (true, true, true, true, true), "{failure}");
    f.mailboxes.hibernate(&address);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_that_loses_the_database_defers_without_reopening() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "alarm-read").unwrap();
    let wasm = super::admission_tests::guests::build_guest("tests/guests/test-actor", "test_actor");
    let got = f
        .mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                with_guest(s, &wasm);
                restored(s).await;
                Box::pin(FAIL_ALARM_READ.scope((), s.alarm(1, false, false))).await;
                (
                    s.held.is_none(),
                    s.live.is_none(),
                    s.db.is_none(),
                    s.alarm_failures,
                )
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (true, true, true, 1));
    f.mailboxes.hibernate(&address);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_database_at_drop_gives_up_even_without_marks() {
    let f = fixture().await;
    for (stepped, reason) in [(false, "panic"), (true, "unbarriered")] {
        let address = ActorAddress::new("t", "c", reason).unwrap();
        let count = || {
            crate::metrics::METRICS
                .plain_events_dropped
                .get(&[("reason", reason)])
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let before = count();
        f.mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    restored(s).await;
                    s.db.as_mut()
                        .unwrap()
                        .exec("INSERT INTO t VALUES (1)", &[])
                        .unwrap();
                    lose_connection(s);
                    s.stepped = stepped;
                })
            })
            .await
            .unwrap();
        f.mailboxes.hibernate(&address);
        let started = std::time::Instant::now();
        while f.cluster.holds_here(&address) || count() == before {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "no drop counted for {reason}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(count() - before, 1, "{reason}");
        assert!(!f.cluster.is_parked(&address));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_refuses_a_capturing_database() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "remove").unwrap();
    let cluster = f.cluster.clone();
    let got = f
        .mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                let result = s.remove_under_hold(&cluster, vec![], "expiry").await;
                let removal::Removal::Refused(why) = result else {
                    panic!("removal did not refuse a live capture");
                };
                assert_eq!(why, "the actor's database is not at its barrier");
                (s.held.as_ref().is_some_and(Held::captures), s.db.is_some())
            })
        })
        .await
        .unwrap();
    assert_eq!(got, (true, true));
    f.mailboxes.hibernate(&address);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_worker_gives_up_the_hold_when_discarding_a_store() {
    let f = fixture().await;
    let wasm = super::admission_tests::guests::build_guest("tests/guests/test-actor", "test_actor");
    for keep in [false, true] {
        let address = ActorAddress::new("t", "c", if keep { "keep" } else { "drop" }).unwrap();
        let wasm = wasm.clone();
        let got = f
            .mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    with_guest(s, &wasm);
                    restored(s).await;
                    if keep {
                        let mut host = ActorHost::new(
                            s.db.take().unwrap(),
                            Arc::clone(&s.sockets),
                            crate::egress::EgressHooks::new(Arc::clone(&s.egress)),
                        );
                        fail_worker(&mut host);
                        let (store, _) = s.runtime.new_metered_async_store(host);
                        s.keep_store_db(store).await;
                    } else {
                        s.prepare().await.unwrap().unwrap();
                        fail_worker(s.live.as_mut().unwrap().store.data_mut());
                        assert!(!s.drop_instance().await);
                    }
                    (s.held.is_none(), s.live.is_none(), s.db.is_none())
                })
            })
            .await
            .unwrap();
        assert_eq!(got, (true, true, true), "keep={keep}");
        f.mailboxes.hibernate(&address);
    }
}

/// Mailboxes of batched states with room for `queue_capacity` jobs, and an
/// actor restored in one.
async fn queued(queue_capacity: usize) -> (Fixture, ActorAddress) {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let cluster = node(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let mailboxes = Mailboxes::new_with_residency(
        MailboxConfig {
            queue_capacity,
            idle_timeout: Duration::from_secs(60),
            ..MailboxConfig::default()
        },
        {
            let cluster = Arc::clone(&cluster);
            move |address: ActorAddress, residency| {
                let s = state(address, residency, storage.clone(), Arc::clone(&cluster));
                async move { Ok::<_, BoxError>(s) }
            }
        },
    );
    let address = ActorAddress::new("t", "c", "queued").unwrap();
    mailboxes
        .submit(&address, |s: &mut ActorState| Box::pin(restored(s)))
        .await
        .unwrap();
    let f = Fixture {
        cluster,
        mailboxes,
        _dir: dir,
    };
    (f, address)
}

/// The mark of `address`'s state, and its replica.
async fn marked(f: &Fixture, address: &ActorAddress) -> (Arc<AtomicBool>, SharedReplica) {
    f.mailboxes
        .submit(address, |s: &mut ActorState| {
            Box::pin(async move {
                (
                    Arc::clone(&s.completion_waiting),
                    s.batched_replica().unwrap(),
                )
            })
        })
        .await
        .unwrap()
}

/// Keeps the actor busy until the sender is dropped.
async fn busy(f: &Fixture, address: &ActorAddress) -> tokio::sync::oneshot::Sender<()> {
    let (free, freed) = tokio::sync::oneshot::channel::<()>();
    let (started, began) = tokio::sync::oneshot::channel();
    let job = f.mailboxes.submit(address, move |_: &mut ActorState| {
        Box::pin(async move {
            let _ = started.send(());
            let _ = freed.await;
        })
    });
    tokio::spawn(job);
    began.await.unwrap();
    free
}

async fn until(what: &str, f: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !f() {
        assert!(started.elapsed() < Duration::from_secs(5), "never: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// However many segments land while an actor is busy, one completion job
/// waits in its queue: each took a slot of a caller's.
#[tokio::test(flavor = "multi_thread")]
async fn one_completion_job_waits_however_many_land() {
    let (f, address) = queued(8).await;
    let (waiting, _replica) = marked(&f, &address).await;
    let free = busy(&f, &address).await;
    let posted: Vec<_> = (0..5)
        .filter_map(|_| post_completion(&f.mailboxes, &address, &waiting))
        .collect();
    assert_eq!(f.mailboxes.waiting(&address), 1);
    assert_eq!(posted.len(), 1);
    drop(free);
    for job in posted {
        job.await;
    }
    assert!(!waiting.load(Ordering::SeqCst));
}

/// A segment that lands once the waiting job has started may land after
/// that job looked: it queues another. The job is held here before it
/// reads anything, at the replica's lock.
#[tokio::test(flavor = "multi_thread")]
async fn a_landing_after_the_job_started_queues_another() {
    let (f, address) = queued(8).await;
    let (waiting, replica) = marked(&f, &address).await;
    let held = replica.lock().await;
    let first = tokio::spawn(post_completion(&f.mailboxes, &address, &waiting).unwrap());
    until("the job starts", || {
        f.mailboxes.waiting(&address) == 0 && !waiting.load(Ordering::SeqCst)
    })
    .await;
    assert!(!first.is_finished(), "held at the replica");
    let second = post_completion(&f.mailboxes, &address, &waiting);
    assert!(second.is_some());
    assert_eq!(f.mailboxes.waiting(&address), 1, "behind the one running");
    drop(held);
    first.await.unwrap();
    second.unwrap().await;
}

/// A job that never runs leaves no mark that would keep the next one out:
/// refused by a full queue, sent to an actor that is not there, or queued
/// behind a job whose panic took the state.
#[tokio::test(flavor = "multi_thread")]
async fn a_completion_job_that_never_ran_leaves_no_mark() {
    let (f, address) = queued(1).await;
    let (waiting, _replica) = marked(&f, &address).await;
    // Refused: the one slot is an event's.
    let free = busy(&f, &address).await;
    let event = f
        .mailboxes
        .submit(&address, |_: &mut ActorState| Box::pin(async {}));
    let refused = post_completion(&f.mailboxes, &address, &waiting).unwrap();
    assert!(!waiting.load(Ordering::SeqCst));
    refused.await;
    drop(free);
    event.await.unwrap();
    // Queued behind a panic: whatever becomes of it, the mark goes.
    let (panic, panics) = tokio::sync::oneshot::channel::<()>();
    let job = f.mailboxes.submit(&address, move |_: &mut ActorState| {
        Box::pin(async move {
            let _ = panics.await;
            panic!("injected");
        })
    });
    let job = tokio::spawn(job);
    until("the job that panics runs", || {
        f.mailboxes.waiting(&address) == 0
    })
    .await;
    let behind = post_completion(&f.mailboxes, &address, &waiting).unwrap();
    assert!(waiting.load(Ordering::SeqCst));
    drop(panic);
    assert!(job.await.unwrap().is_err());
    behind.await;
    assert!(!waiting.load(Ordering::SeqCst));
    // Gone: never resident.
    let nobody = ActorAddress::new("t", "c", "nobody").unwrap();
    post_completion(&f.mailboxes, &nobody, &waiting)
        .unwrap()
        .await;
    assert!(!waiting.load(Ordering::SeqCst));
    // The next one is queued all the same.
    assert!(post_completion(&f.mailboxes, &nobody, &waiting).is_some());
}

#[tokio::test]
async fn sql_queue_a_durable_wait_never_holds_the_replica_lock() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "wait").unwrap();
    f.mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                let replica = s.replica().unwrap().clone();
                let mut host = ActorHost::new(
                    s.db.take().unwrap(),
                    Arc::clone(&s.sockets),
                    crate::egress::EgressHooks::new(Arc::clone(&s.egress)),
                );
                host.replica = Some(replica.clone());
                let queue = Arc::new(crate::sql_queue::SqlQueue::new(1));
                host.sql_queue = Some(queue.clone());
                let busy = queue.acquire().await.unwrap();
                // No batched event on the host, so this takes the strict path.
                let mut write =
                    Box::pin(host.exec_durable_untimed("INSERT INTO t VALUES(1)".into(), vec![]));
                assert!(futures_util::poll!(&mut write).is_pending());
                let lock = replica.try_lock().expect("waiting with the replica locked");
                drop(busy);
                assert!(futures_util::poll!(&mut write).is_pending());
                assert_eq!(queue.slots.available_permits(), 0);
                drop(write);
                assert_eq!(queue.slots.available_permits(), 1);
                drop(lock);
                assert!(host.pending_db.is_none());

                // Batched commits must wait too. Block the flush at the
                // replica, then take the slot back before letting it finish.
                host.batched = Some(BatchedEvent {
                    flush_until: tokio::time::Instant::now() + Duration::from_secs(10),
                    completion: s.completion(),
                });
                let busy = queue.acquire().await.unwrap();
                let lock = replica.lock().await;
                let mut write =
                    Box::pin(host.exec_durable_untimed("INSERT INTO t VALUES(2)".into(), vec![]));
                assert!(futures_util::poll!(&mut write).is_pending());
                assert_eq!(queue.waits.load(Ordering::Relaxed), 2);
                drop(busy);
                let next = tokio::select! {
                    result = &mut write => panic!("flushed under the lock: {result:?}"),
                    slot = tokio::time::timeout(Duration::from_secs(5), queue.acquire()) => slot.unwrap().unwrap(),
                };
                drop(lock);
                let changed = tokio::time::timeout(Duration::from_secs(5), write).await;
                drop(next);
                assert_eq!(changed.unwrap().unwrap().unwrap(), 1);
                s.db = host.db.take();
            })
        })
        .await
        .unwrap();
}

/// A hold anchors what it restored before its first event (ADR 0007, amendment of
/// 2026-12-29): with one row, if the history ends neither in its own upload nor in
/// one of the hold just before; once; and never for an actor that it found ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_anchors_what_it_restored_with_one_row_at_most() {
    use futures_util::StreamExt as _;
    for writes in [crate::apps::Writes::Strict, crate::apps::Writes::Batched] {
        let f = fixture().await;
        let address = ActorAddress::new("t", "c", "anchored").unwrap();
        let segments = async || {
            let all: Vec<_> = f.cluster.store.list(None).collect().await;
            all.into_iter()
                .filter(|m| {
                    m.as_ref()
                        .is_ok_and(|m| m.location.as_ref().contains("/anchored/wal/"))
                })
                .count()
        };
        // One hold each: what it does once its database is open and replicated.
        let hold = async |ended: bool, writes_first: bool| {
            f.mailboxes
                .submit(&address, move |s: &mut ActorState| {
                    Box::pin(async move {
                        Arc::get_mut(&mut s.class).unwrap().writes = writes;
                        s.ensure_owner().await.unwrap();
                        let db = s.storage.open(s.address.class(), s.address.name()).unwrap();
                        let db = s.residency.retain(db);
                        s.db = Some(s.start_replication(db).await.unwrap());
                        if writes_first {
                            assert!(
                                s.write_host_meta(INIT_VERSION_KEY, "v".into(), "a test")
                                    .await
                            );
                        }
                        if ended {
                            // As its restore says of an actor that ended.
                            s.woke_ended = s.hold_generation();
                        }
                        s.anchor().await.unwrap();
                        s.anchor().await.unwrap();
                    })
                })
                .await
                .unwrap();
            f.mailboxes.hibernate(&address);
            let started = std::time::Instant::now();
            while f.cluster.holds_here(&address) {
                assert!(started.elapsed() < Duration::from_secs(5), "never dropped");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            segments().await
        };
        let written = hold(false, true).await;
        assert_eq!(
            hold(false, false).await,
            written,
            "{writes:?}: just behind the writer"
        );
        assert_eq!(
            hold(false, false).await,
            written + 1,
            "{writes:?}: a hold in between wrote nothing: one row, once"
        );
        assert_eq!(
            hold(false, false).await,
            written + 1,
            "{writes:?}: just behind that row"
        );
        assert_eq!(
            hold(true, false).await,
            written + 1,
            "{writes:?}: nothing above a delete's end"
        );
        assert_eq!(
            hold(false, false).await,
            written + 2,
            "{writes:?}: a row again"
        );
    }
}
