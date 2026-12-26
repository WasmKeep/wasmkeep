//! What the judgement of a sweep record (ADR 0030, section 5) must not
//! change for the actor it takes: an event that runs on the judgement's hold
//! begins a new idle period as on any other, and an ended actor is removed
//! (ADR 0054) whatever was judged after its delete.

use object_store::ObjectStoreExt as _;
use wasmkeep_cluster::blob_sweep::{self, Ages, Record, State};
use wasmkeep_cluster::node_lease::OwnerRecord;

use super::*;

/// The idle limit of the class.
const LIMIT: Duration = Duration::from_secs(6);

/// A node serving the test actor as class `t`, hibernating after 200 ms: a
/// sweep record is judged 1.5 s after its last write.
async fn judging(
    data: &Path,
    store: &Arc<dyn ObjectStore>,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    // Without recorded heads no idle actor is taken to be judged.
    let setting = wasmkeep_cluster::app_format::key("", "default", "default");
    let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    store
        .put(&object_store::path::Path::from(setting), enabled.into())
        .await
        .unwrap();
    node_configured(
        "a",
        data,
        store,
        Duration::from_millis(200),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        move |config| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.expiry_every = Duration::from_millis(300);
            cluster.late_landing = Duration::from_secs(1);
            cluster.blob_sweep_every = Duration::from_millis(100);
            cluster.blob_sweep_ages = Ages {
                judge_after: 1_500,
                relist_after: 1_500,
                last_after: 1_500,
                age_out: 60_000,
                quiet: 1_000,
            };
            adjust(config);
        },
    )
    .await
}

fn owner_path(name: &str) -> object_store::path::Path {
    object_store::path::Path::from(test_key(Family::Owners, &format!("t/{name}")))
}

async fn owner(store: &Arc<dyn ObjectStore>, name: &str) -> Option<OwnerRecord> {
    let body = store
        .get(&owner_path(name))
        .await
        .ok()?
        .bytes()
        .await
        .ok()?;
    OwnerRecord::decode(&body)
}

async fn released(store: &Arc<dyn ObjectStore>, name: &str) -> OwnerRecord {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(record) = owner(store, name).await
            && record.holder.is_none()
        {
            return record;
        }
        assert!(tokio::time::Instant::now() < deadline, "{name} stays held");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `t/name`'s database as the bucket has it, in a folder of its own.
async fn database(
    store: &Arc<dyn ObjectStore>,
    name: &str,
) -> (tempfile::TempDir, wasmkeep_storage::ActorDb) {
    let tmp = tempfile::tempdir().unwrap();
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(tmp.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let path = storage.db_path("t", name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    wasmkeep_server::history::export_raw(
        store,
        &StateRoot::new("", "default", "default"),
        &wasmkeep_runtime::ActorAddress::new("default", "t", name).unwrap(),
        wasmkeep_server::history::Point::Head,
        &path,
        16 << 20,
    )
    .await
    .unwrap();
    (tmp, storage.open("t", name).unwrap())
}

/// The incarnation `t/name` is at.
async fn incarnation(store: &Arc<dyn ObjectStore>, name: &str) -> String {
    let (_tmp, mut db) = database(store, name).await;
    let stored = db.meta("blob_incarnation").unwrap();
    blob_sweep::incarnation_of(stored.as_deref()).unwrap()
}

/// The sweep records of the app.
async fn records(store: &Arc<dyn ObjectStore>) -> usize {
    use futures_util::StreamExt as _;
    let folder = object_store::path::Path::from("state/default/default/blob-sweeps");
    store.list(Some(&folder)).count().await
}

/// A file under the folder of each sweep record there is, as a late upload
/// leaves one: with none, a listing needs no judgement.
async fn late_uploads(store: &Arc<dyn ObjectStore>) -> usize {
    use futures_util::StreamExt as _;
    let folder = object_store::path::Path::from("state/default/default/blob-sweeps");
    let listed: Vec<_> = store.list(Some(&folder)).collect().await;
    let files = format!("/blobs/{}/", wasmkeep_server::blobs::epoch(None, None));
    for record in &listed {
        let record = record.as_ref().unwrap().location.as_ref();
        let key = format!("{}/late", record.replace("/blob-sweeps/", &files));
        store
            .put(
                &object_store::path::Path::from(key),
                b"late".to_vec().into(),
            )
            .await
            .unwrap();
    }
    listed.len()
}

/// An event that comes while a judgement holds the actor runs on that hold:
/// it is activity like any other. The release after it carries no older idle
/// origin, and the actor outlives the limit counted from before it.
///
/// No socket here: it parks the judgement's hold (ADR 0024) and what comes
/// next on it takes a new one, so no release carried the older origin.
async fn an_event_behind_a_judgement(kind: &str) {
    let flaky = Arc::new(Flaky::new(
        Arc::new(InMemory::new()),
        Arc::new(AtomicBool::new(false)),
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let batched = kind == "batched";
    let a = judging(dir.path(), &store, move |config| {
        config.expire_after_idle.insert("t".into(), LIMIT);
        if batched {
            config.batched.insert("t".into());
        }
    })
    .await;
    settle().await;
    super::deletes::write(a.addr, "used", 1).await;
    if kind == "alarm" {
        // Due while the judgement holds the actor.
        let r = send(a.addr, "POST", "/actor/t/used/alarm?in=3000", "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let idle_from = std::time::Instant::now();
    released(&store, "used").await;
    // A delete that never happened: judged by a restore and a fence.
    let live = incarnation(&store, "used").await;
    let record = Record {
        state: State::Pending,
        epoch: wasmkeep_server::blobs::epoch(None, None),
        name: "used".into(),
    };
    let id = sha256_hex(b"used");
    let key = format!("state/default/default/blob-sweeps/t/{id}/{live}");
    flaky.hold_wal_puts.send_replace(true);
    store
        .put(
            &object_store::path::Path::from(key),
            record.encode().into_bytes().into(),
        )
        .await
        .unwrap();
    eventually("the judgement's fence is held", async || {
        flaky.held_wal_puts.load(Ordering::SeqCst) > 0
    })
    .await;
    let judging = owner(&store, "used").await.unwrap().generation;
    let addr = a.addr;
    let event = match kind {
        "request" | "batched" => tokio::spawn(async move {
            let r = send(addr, "POST", "/actor/t/used/plain", "").await;
            assert_eq!((r.status, r.body.trim()), (200, "1"));
        }),
        "trap" => tokio::spawn(async move {
            let r = send(addr, "POST", "/actor/t/used/trap", "").await;
            assert_eq!(r.status, 500, "{}", r.body);
        }),
        "alarm" => tokio::spawn(async {}),
        other => panic!("{other}"),
    };
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    flaky.hold_wal_puts.send_replace(false);
    event.await.unwrap();
    if kind == "alarm" {
        // Read from the bucket: a request would be activity of its own.
        eventually("the alarm ran", async || {
            released(&store, "used").await;
            let (_tmp, mut db) = database(&store, "used").await;
            db.alarm().unwrap().is_none()
        })
        .await;
    }
    let used = std::time::Instant::now();
    let record = released(&store, "used").await;
    // An event that failed on the judgement's hold and ran again on another
    // would prove nothing.
    assert_eq!(
        record.generation, judging,
        "{kind}: not the judgement's hold"
    );
    assert_eq!(
        record.recorded.expect("a recorded head").idle_since_ms,
        None,
        "{kind}: the release carries an idle origin from before the event"
    );
    // Past the old deadline, well before the new one.
    let old = LIMIT + Duration::from_millis(1_500);
    tokio::time::sleep(old.saturating_sub(idle_from.elapsed())).await;
    assert!(used.elapsed() < LIMIT - Duration::from_secs(1), "too slow");
    assert_eq!(super::deletes::read(a.addr, "used").await, "1", "{kind}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_behind_a_judgement_begins_a_new_idle_period() {
    an_event_behind_a_judgement("request").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_traps_behind_a_judgement_begins_a_new_idle_period() {
    an_event_behind_a_judgement("trap").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_behind_a_judgement_begins_a_new_idle_period() {
    an_event_behind_a_judgement("alarm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batched_write_behind_a_judgement_begins_a_new_idle_period() {
    an_event_behind_a_judgement("batched").await;
}

/// A deleted actor is judged twice more after its delete, and removed all
/// the same: a judgement that finds the delete done writes nothing above it,
/// which would make it look written since, and a class with an idle limit
/// delete it again, with a new record to judge, without end. Not even when
/// another hold (the judgement before, or an expiry's visit) rewrote its
/// record less than the quiet time ago: then it waits.
async fn an_ended_actor_judged_is_removed(expires: bool, how: &str) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = judging(dir.path(), &store, |config| {
        if expires {
            config
                .expire_after_idle
                .insert("t".into(), Duration::from_secs(2));
        }
        let cluster = config.cluster.as_mut().unwrap();
        // After both judgements.
        cluster.ended_record_age = Duration::from_secs(6);
        if how == "erased" {
            // As in production: the erase owed a retention window after the
            // delete comes due with the first listing, and before the next
            // pass, which is slower. It takes the actor and writes nothing.
            cluster.history_retention = Duration::from_millis(1_500);
            cluster.blob_sweep_every = Duration::from_secs(3);
            cluster.blob_sweep_ages.quiet = 3_000;
        }
    })
    .await;
    settle().await;
    super::deletes::write(a.addr, "ended", 1).await;
    if how != "expiry" {
        let r = send_runnable(a.addr, "POST", "/actor/t/ended/delete-durable", "").await;
        assert_eq!(r.body.trim(), "deleted", "{}", r.body);
    }
    let started = std::time::Instant::now();
    let mut judged = false;
    while store.head(&owner_path("ended")).await.is_ok() {
        judged |= late_uploads(&store).await > 0;
        assert!(
            started.elapsed() < Duration::from_secs(45),
            "never removed: {:?}, sweep records {}",
            owner(&store, "ended").await,
            records(&store).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(judged, "a delete leaves a record to judge");
    assert_eq!(super::deletes::read(a.addr, "ended").await, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_self_deleted_actor_judged_since_is_removed() {
    an_ended_actor_judged_is_removed(false, "self").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_erased_again_before_its_judgement_is_removed() {
    an_ended_actor_judged_is_removed(false, "erased").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_actor_judged_since_is_removed() {
    an_ended_actor_judged_is_removed(true, "expiry").await;
}
