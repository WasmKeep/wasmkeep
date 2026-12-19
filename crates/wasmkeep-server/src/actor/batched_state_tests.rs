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

use super::*;
use crate::cluster::ClusterConfig;

pub(super) async fn node(store: &Arc<dyn ObjectStore>) -> Arc<Cluster> {
    let mut config = ClusterConfig::new("a", "http://a-drop", Arc::clone(store));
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
        app_labels: crate::metrics::app_labels("t", "default"),
        app_name: Arc::from("t/default"),
        moves: Arc::default(),
        secrets_blocked: Arc::default(),
        address,
        class,
        runtime,
        storage,
        limits: EventLimits {
            wall: Duration::from_secs(30),
            retry_initial: Duration::from_secs(1),
            retry_max: Duration::from_secs(10),
            max_unsent_age: Duration::from_millis(500),
        },
        alarms: crate::alarm::spawn(|_, _, _| {}),
        alarm_failures: 0,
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
        egress: Arc::default(),
        guest_log: crate::guest_log::GuestLog::default(),
        residency,
        collecting: Arc::default(),
        stepped: false,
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
