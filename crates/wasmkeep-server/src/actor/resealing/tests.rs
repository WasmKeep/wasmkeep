#![allow(clippy::unwrap_used)] // test code

use super::*;
use crate::replica::tests::PutFaults;
use object_store::ObjectStoreExt as _;
use wasmkeep_cluster::replication::{Segment, segment_key, snapshot_key};

fn id(generation: u64, txid: u64) -> SegmentId {
    SegmentId { generation, txid }
}

fn object(key: String, modified_ms: u64, old: bool) -> Object {
    Object {
        key,
        modified_ms,
        old,
    }
}

fn segment(generation: u64, txid: u64, modified_ms: u64, old: bool) -> Object {
    let parent_generation = generation.min(1);
    let id = id(generation, txid);
    let segment = Segment {
        id,
        parent_generation,
    };
    object(segment_key(&segment), modified_ms, old)
}

fn snapshot(generation: u64, txid: u64, old: bool) -> Object {
    object(snapshot_key(id(generation, txid)), 90, old)
}

/// What is old may only wait for the collection if all of it goes with it.
#[test]
fn an_actor_is_written_again_unless_all_that_is_old_lies_below_a_good_snapshot() {
    let old = [segment(1, 1, 10, true), segment(1, 2, 20, true)];
    let and = |more: &[Object]| [&old[..], more].concat();
    let (new, kept) = (segment(2, 3, 80, false), snapshot(2, 3, false));
    let both = and(&[new.clone(), kept.clone()]);
    let released = From::Released;
    let held = |own, generation, txid| From::Held {
        own,
        head: id(generation, txid),
    };
    for (objects, from, expected) in [
        (vec![], released(1), Owed::Nothing),
        (vec![new.clone(), kept.clone()], released(9), Owed::Nothing),
        (old.to_vec(), released(1), Owed::Writing),
        (and(std::slice::from_ref(&new)), released(2), Owed::Writing),
        (both.clone(), released(2), Owed::Collection(20)),
        (both.clone(), held(2, 2, 3), Owed::Collection(20)),
        (both.clone(), held(3, 2, 3), Owed::Collection(20)),
        // Of a hold that may not delete below it: not written again before it may go.
        (both.clone(), released(3), Owed::Later(20)),
        (both.clone(), held(3, 2, 2), Owed::Later(20)),
        (both.clone(), held(4, 2, 3), Owed::Later(20)),
        // The snapshot and its segment stay.
        (
            and(&[segment(2, 3, 20, true), kept.clone()]),
            released(2),
            Owed::Writing,
        ),
        (
            and(&[new.clone(), snapshot(2, 3, true)]),
            released(2),
            Owed::Writing,
        ),
        // So does what came after it.
        (
            and(&[new.clone(), kept.clone(), segment(2, 4, 20, true)]),
            released(2),
            Owed::Writing,
        ),
    ] {
        assert_eq!(owed(&objects, from), expected, "{objects:?} {from:?}");
    }
}

#[test]
fn only_what_a_reader_takes_for_history_counts() {
    assert!(is_history(&segment(1, 1, 0, false).key));
    assert!(is_history(&snapshot(1, 1, false).key));
    for other in ["notes.txt", "wal/1.ltx", "snapshot/", "wal/x.tmp"] {
        assert!(!is_history(other), "{other}");
    }
}

const WINDOW: Duration = Duration::from_secs(60);

/// An app that was sealed after `t/x` had written, on a node whose own pass is off: the
/// tests run its jobs.
struct App {
    _dir: tempfile::TempDir,
    service: ActorService,
    cluster: Arc<Cluster>,
    goal: Goal,
    x: ActorAddress,
    bucket: Arc<PutFaults>,
}

impl App {
    async fn sealed(idle_compaction: bool, window: Duration) -> Self {
        Self::sealed_after(idle_compaction, window, |_| Box::pin(async { Ok(()) })).await
    }

    /// The same, `then` done to the actor before the app is sealed.
    async fn sealed_after(
        idle_compaction: bool,
        window: Duration,
        then: impl for<'a> FnOnce(&'a mut ActorState) -> BoxFuture<'a, Result<(), String>>
        + Send
        + 'static,
    ) -> Self {
        use crate::secrets::SecretsKey;
        use crate::state_keys::{Current, StateKeys, Use};
        let key = SecretsKey::generate().unwrap();
        let bucket = PutFaults::new();
        let store: Arc<dyn object_store::ObjectStore> = bucket.clone();
        let mut config = ClusterConfig::over_one_client("b", "http://b-seals", Arc::clone(&store));
        config.idle_compaction = idle_compaction;
        config.history_retention = window;
        config.heartbeat = Duration::from_millis(100);
        config.lease = wasmkeep_cluster::lease::LeaseConfig::new(3_000, 200, 200, 100).unwrap();
        config.sealing = crate::cluster::sealing::SealingConfig {
            secrets: vec![key.clone()],
            on: true,
            serves: true,
            reseals: false,
            ..Default::default()
        };
        let (dir, service, cluster) = super::super::idle_sweep::tests::fixture_as(config);
        cluster.identity().await.unwrap();
        let started = std::time::Instant::now();
        while !cluster.node_lease_valid() {
            assert!(started.elapsed() < Duration::from_secs(5), "never valid");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let x = ActorAddress::new("default", "t", "x").unwrap();
        let ran = service
            .inner
            .mailboxes
            .submit(&x, |state: &mut ActorState| {
                Box::pin(async move {
                    state.ensure_owner().await.map_err(|e| format!("{e:?}"))?;
                    state.ensure_ready().await?;
                    then(state).await
                })
            });
        let ran = ran.await;
        ran.unwrap().unwrap();

        let root = cluster.state_root();
        let keys = StateKeys::new(Arc::clone(&store), root.prefix(), root.tenant(), root.app());
        let floors = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&store),
            root.prefix().to_owned(),
        );
        let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
        let floor = wasmkeep_cluster::app_format::floor::relative_key(root.tenant(), root.app());
        for minor in [wasmkeep_cluster::app_format::floor::ABSENT, this] {
            wasmkeep_cluster::app_format::floor::raise(&floors, &floor, minor)
                .await
                .unwrap();
        }
        let secrets = std::slice::from_ref(&key);
        keys.first(secrets).await.unwrap();
        let [from, to] = [Use::Unused, Use::Sealed].map(|used| Current {
            number: 0,
            oldest: 0,
            used,
            files: None,
            turn: wasmkeep_cluster::sealed_state::Turn::default(),
        });
        keys.advance(secrets, from, to).await.unwrap();
        cluster.sealing().read_again(cluster.lease_epoch()).await;
        let goal = cluster.sealing().goal().unwrap();
        let app = Self {
            _dir: dir,
            service,
            cluster,
            goal,
            x,
            bucket,
        };
        app.rests().await;
        app
    }

    /// An event that writes nothing, unless the actor has to begin.
    async fn reads(&self) {
        let job = self
            .service
            .inner
            .mailboxes
            .submit(&self.x, |state: &mut ActorState| {
                Box::pin(async move {
                    state.ensure_owner().await.unwrap();
                    state.ensure_ready().await.unwrap();
                })
            });
        job.await.unwrap();
        self.rests().await;
    }

    /// More than an idle snapshot holds.
    async fn grows(&self) {
        let job = self
            .service
            .inner
            .mailboxes
            .submit(&self.x, |state: &mut ActorState| {
                Box::pin(async move {
                    state.ensure_owner().await.unwrap();
                    state.ensure_ready().await.unwrap();
                    for part in ["one", "two", "three", "four", "five", "six"] {
                        let much = "x".repeat(12 << 20);
                        assert!(state.write_host_meta(part, much, "a test").await);
                    }
                })
            });
        job.await.unwrap();
        self.rests().await;
    }

    /// Lets the actor go.
    async fn rests(&self) {
        self.service.inner.mailboxes.hibernate(&self.x);
        let started = std::time::Instant::now();
        while self.cluster.holds_here(&self.x) || self.service.inner.mailboxes.contains(&self.x) {
            assert!(started.elapsed() < Duration::from_secs(60), "never let go");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The node forgets the actor a moment before its record says so, and a job that was
        // given the record of before is refused.
        while let Some((_, Some(record))) = self.cluster.owner_record_listed(&self.x).await.unwrap()
            && record.holder.is_some()
        {
            assert!(started.elapsed() < Duration::from_secs(60), "never said so");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn history(&self) -> Vec<Object> {
        look(&self.cluster, self.goal, &self.x).await.unwrap()
    }

    /// The version of its record.
    async fn version(&self) -> String {
        let listed = self.cluster.owner_record_listed(&self.x).await.unwrap();
        listed.unwrap().0.version
    }

    async fn job(&self, version: String, waiting: bool) -> Resealed {
        let goal = self.goal;
        let take = Take::Listed {
            version,
            idle_since_ms: 7,
        };
        let job = self.service.inner.mailboxes.submit(&self.x, move |state| {
            Box::pin(state.reseal(goal, take, true, None, Arc::new(move || waiting)))
        });
        let done = job.await.unwrap();
        self.rests().await;
        done
    }
}

/// What keeps a job from writing: the actor was used since its record was read, an event
/// waits, or somebody asked for the actor to be restored. Then it is as it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_writes_nothing_beside_a_use_an_event_or_a_restore() {
    let app = App::sealed(true, WINDOW).await;
    let before = app.history().await;
    assert!(!before.is_empty() && before.iter().all(|o| o.old));
    let changed = app.job("\"another\"".into(), false).await;
    assert_eq!(changed, Resealed::Elsewhere);
    let event = app.job(app.version().await, true).await;
    assert_eq!(event, Resealed::Busy("an event"));
    let root = app.cluster.state_root();
    let id = wasmkeep_cluster::control::new_ordered_request_id();
    let request = wasmkeep_cluster::control::checked_restore_key(root, "t", "x", &id).unwrap();
    let version = app.version().await;
    let at = app.cluster.location(&request);
    app.cluster.store.put(&at, Vec::new().into()).await.unwrap();
    assert_eq!(app.job(version, false).await, Resealed::Busy("a restore"));
    assert_eq!(app.history().await, before);
}

/// One that writes: a segment and a snapshot under the key in use, and the collection of
/// what is below is owed to the idle pass, which lets it through.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_writes_once_and_owes_the_collection() {
    // Also on a node that keeps all of an idle actor's history.
    for idle_compaction in [true, false] {
        let app = App::sealed(idle_compaction, WINDOW).await;
        let before = app.history().await.len();
        assert_eq!(app.job(app.version().await, false).await, Resealed::Written);
        let after = app.history().await;
        assert_eq!(after.iter().filter(|o| !o.old).count(), 2, "{after:?}");
        assert_eq!(after.len(), before + 2);
        let owed = |app: &App| {
            let entries = app.cluster.idle_passes.entries();
            entries.iter().filter(|e| e.reseal.is_some()).count()
        };
        assert_eq!((owed(&app), app.cluster.idle_passes.reseals()), (1, 1));
        // Found again, before the window is over: nothing more is written.
        let again = one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
        assert!(matches!(again, Resealed::Collecting(_)), "{again:?}");
        assert_eq!(app.history().await, after);
        // Lost with the memory of the node, it is owed again.
        app.cluster.idle_passes.clear();
        assert_eq!(owed(&app), 0);
        one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
        assert_eq!(owed(&app), 1);
    }
}

/// While the pass runs, an actor that an event woke is looked at once more as it is let
/// go: after a write it takes the snapshot that is needed, whatever its size asks for by
/// itself; once it was only read, what lies below the snapshot of the hold before goes.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_was_woken_is_looked_at_as_it_is_let_go() {
    for idle_compaction in [true, false] {
        let app = App::sealed(idle_compaction, Duration::from_secs(3)).await;
        app.cluster.resealing.set(Some(app.goal));
        let event = async |write: bool| {
            let job = app.service.inner.mailboxes.submit(&app.x, move |state| {
                Box::pin(async move {
                    state.ensure_owner().await.unwrap();
                    state.ensure_ready().await.unwrap();
                    // More than an idle snapshot is taken of after one segment.
                    let much = "x".repeat(300 << 10);
                    if write {
                        assert!(state.write_host_meta("much", much, "a test").await);
                    }
                    state.event_hold = state.hold_generation();
                })
            });
            job.await.unwrap();
            app.rests().await;
        };
        event(true).await;
        let written = app.history().await;
        let new = written.iter().filter(|o| !o.old).count();
        assert_eq!((new, written.len() > new), (2, true), "{written:?}");
        // Forgotten, as by a wake on another node.
        app.cluster.idle_passes.clear();
        tokio::time::sleep(Duration::from_millis(4_500)).await;
        event(false).await;
        let left = app.history().await;
        assert_eq!(left.len(), 2, "{left:?}");
        assert!(left.iter().all(|o| !o.old), "{left:?}");
    }
}

/// A read that has no answer is made again less and less often, and one that has is not
/// made again in its epoch.
#[tokio::test(start_paused = true)]
async fn how_the_app_stands_is_asked_once_in_an_epoch() {
    let second = Duration::from_secs(1);
    let mut asks = Asks::new(second, second * 8);
    let mut asked = 0;
    for _ in 0..60 {
        if asks.due(1) {
            asked += 1;
            asks.asked(false);
        }
        tokio::time::advance(second).await;
    }
    // At 0, 1, 3, 7, 15 s, then every 8.
    assert_eq!(asked, 10);
    assert!(asks.due(2));
    asks.asked(true);
    tokio::time::advance(second * 3_600).await;
    assert!(!asks.due(2));
    assert!(asks.due(3));
}

/// What is older than the window goes in the job that writes: no hold that only reads can
/// come in between and have the actor written once more. Where one did, the actor is left
/// alone until then.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_is_not_written_again_for_a_hold_that_only_read() {
    let window = Duration::from_secs(3);
    let app = App::sealed(true, window).await;
    let before = app.history().await.len();
    assert_eq!(app.job(app.version().await, false).await, Resealed::Written);
    let written = app.history().await;
    // Read by a hold of its own, on a node that takes no part.
    app.reads().await;
    let find = async || one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
    let waits = find().await;
    assert!(matches!(waits, Resealed::Collecting(_)), "{waits:?}");
    assert_eq!(app.history().await, written, "written for nothing");
    assert_eq!(written.len(), before + 2);
    tokio::time::sleep(window + Duration::from_millis(1_500)).await;
    let done = find().await;
    assert!(matches!(done, Resealed::Collecting(_)), "{done:?}");
    app.rests().await;
    let left = app.history().await;
    assert!(left.iter().all(|o| !o.old), "{left:?}");
}

/// A deleted actor is deleted once more, as it is: what is old goes at once, it is still
/// one that ended, and its files keep their namespace.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_is_deleted_once_more_and_nothing_else_of_it_changes() {
    deleted_once_more(false).await;
    // Of before the files had namespaces: it names none, and none is drawn for it.
    deleted_once_more(true).await;
}

async fn deleted_once_more(first: bool) {
    let app = App::sealed_after(true, WINDOW, move |state| {
        Box::pin(async move {
            let marker = Some("5 1234567890abcdef".to_owned());
            if first {
                state.db = None;
                let files = wasmkeep_cluster::blob_sweep::FIRST.to_owned();
                let files = (files.clone(), files);
                return state
                    .replicate_delete(false, marker, None, true, files)
                    .await;
            }
            state.delete_recorded(None, marker, true).await
        })
    })
    .await;
    type Told = (Option<String>, Option<String>, Option<String>, bool);
    let told = async || -> Told {
        let job = app
            .service
            .inner
            .mailboxes
            .submit(&app.x, |state: &mut ActorState| {
                Box::pin(async move {
                    state.ensure_owner().await.unwrap();
                    let (marker, _, alarm) = state.delete_marks().await.unwrap();
                    let slot = state.replica().cloned().unwrap();
                    let ended = state.has_ended(&slot, alarm).await.unwrap();
                    let files = state.restore_meta(BLOB_INCARNATION_KEY).await.unwrap();
                    let replaced = state.restore_meta("replaced").await.unwrap();
                    (marker, files, replaced, ended)
                })
            });
        let told = job.await.unwrap();
        app.rests().await;
        told
    };
    let before = told().await;
    assert!(before.3 && before.1.is_none() == first);
    let find = async || one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
    assert_eq!(find().await, Resealed::Written);
    app.rests().await;
    let left = app.history().await;
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(left.iter().all(|o| !o.old), "{left:?}");
    let after = told().await;
    assert_eq!((&after.0, &after.1, after.3), (&before.0, &before.1, true));
    assert_ne!(after.2, before.2, "at another place in its history");
    assert_eq!(find().await, Resealed::Clean);
}

/// One that does not restore is taken once, and then left alone while its history is
/// what it was: each time its record would be written.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_does_not_restore_is_taken_once() {
    let app = App::sealed(true, WINDOW).await;
    app.cluster.resealing.set(Some(app.goal));
    let prefix = format!("{}/", app.cluster.history_key(&app.x));
    let key = app.history().await.pop().unwrap().key;
    let at = object_store::path::Path::from(format!("{prefix}{key}"));
    let good = app
        .cluster
        .store
        .get(&at)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let store = &app.cluster.store;
    store.put(&at, vec![7; 64].into()).await.unwrap();
    // Nor has this node the database any more.
    let files = app.service.inner.clone();
    drop(files);
    let job = app
        .service
        .inner
        .mailboxes
        .submit(&app.x, |state: &mut ActorState| {
            Box::pin(async move { state.remove_files().await })
        });
    job.await.unwrap().unwrap();
    app.rests().await;
    let find = async || one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
    let first = find().await;
    assert!(matches!(first, Resealed::Stuck(_)), "{first:?}");
    app.rests().await;
    let version = app.version().await;
    assert_eq!(find().await, first);
    assert_eq!(app.version().await, version, "taken again");
    // Its history is another: it is looked at again.
    let another = format!("{prefix}{}", snapshot_key(id(1, 9)));
    let another = object_store::path::Path::from(another);
    store.put(&at, good.into()).await.unwrap();
    store.put(&another, vec![7; 64].into()).await.unwrap();
    find().await;
    app.rests().await;
    assert_ne!(app.version().await, version, "left alone");
}

/// A database above what an idle snapshot may hold gets one all the same, off the
/// mailbox, while the node has the room for its copy, which is one at a time.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_database_is_sent_off_the_mailbox_one_at_a_time() {
    let window = Duration::from_secs(1);
    let app = App::sealed(true, window).await;
    app.grows().await;
    let before = app.history().await;
    let another = COPIES.take(1).unwrap();
    let busy = app.job(app.version().await, false).await;
    assert_eq!(busy, Resealed::NoRoom);
    assert_eq!(app.history().await, before, "written for nothing");
    drop(another);
    tokio::time::sleep(window + Duration::from_millis(1_500)).await;
    let find = async || one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
    assert_eq!(find().await, Resealed::Written);
    // Let go by itself, once it was sent and what is old was deleted. Its mailbox ends
    // a moment after its hold, and until then it is in use here.
    let mailboxes = &app.service.inner.mailboxes;
    let started = std::time::Instant::now();
    while app.cluster.holds_here(&app.x) || mailboxes.contains(&app.x) {
        assert!(started.elapsed() < Duration::from_secs(30), "never let go");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let left = app.history().await;
    assert_eq!(left.len(), 2, "{left:?}");
    assert_eq!(find().await, Resealed::Clean);
}

/// A large one that found no room waits for it with the mailbox free, and no smaller copy
/// goes before it: on a slow bucket, where there is always another, it has its turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_database_has_its_turn_before_smaller_ones() {
    let app = App::sealed(true, WINDOW).await;
    app.grows().await;
    let smaller = COPIES.take(1 << 20).unwrap();
    let find = one(&app.service.inner, &app.cluster, app.goal, &app.x, true);
    let asks = async {
        let started = std::time::Instant::now();
        while let Some(another) = COPIES.take(1) {
            drop(another);
            assert!(started.elapsed() < Duration::from_secs(20), "never asked");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The mailbox is free.
        let mailboxes = &app.service.inner.mailboxes;
        let job = mailboxes.submit(&app.x, |_: &mut ActorState| Box::pin(async {}));
        let job = tokio::time::timeout(Duration::from_secs(5), job).await;
        job.unwrap().unwrap();
        drop(smaller);
    };
    let (done, ()) = tokio::join!(find, asks);
    assert_eq!(done, Resealed::Written);
}

/// Whatever would wait for the snapshot of a large database ends it, and it is made again
/// later: a delete, a move or a drain must not wait for minutes.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_snapshot_gives_way() {
    let app = App::sealed(true, WINDOW).await;
    app.grows().await;
    let version = app.version().await;
    let before = app.history().await;
    let flights = &app.cluster.periodic_flights;
    let request = app.bucket.stall_snapshot();
    let goal = app.goal;
    let take = Take::Listed {
        version,
        idle_since_ms: 7,
    };
    let job = app.service.inner.mailboxes.submit(&app.x, move |state| {
        Box::pin(state.reseal(goal, take, true, None, Arc::new(|| false)))
    });
    assert_eq!(job.await.unwrap(), Resealed::Written);
    let until = async |what: &str, done: &dyn Fn() -> bool| {
        let started = std::time::Instant::now();
        while !done() {
            assert!(started.elapsed() < Duration::from_secs(20), "never {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        started.elapsed()
    };
    assert!(flights.is_long(&app.x));
    // Encoding has finished and the bucket has the request. Only
    // cancellation can end this PUT.
    tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .unwrap()
        .unwrap();
    assert!(flights.is_long(&app.x));
    let job = app
        .service
        .inner
        .mailboxes
        .submit(&app.x, |state: &mut ActorState| {
            Box::pin(async move { state.at_barrier().await })
        });
    let started = std::time::Instant::now();
    assert!(job.await.unwrap());
    let took = started.elapsed();
    assert!(took < Duration::from_millis(700), "{took:?}");
    assert!(!flights.uploading(&app.x));
    app.rests().await;
    let after = app.history().await;
    assert_eq!(after.len(), before.len() + 1, "the write alone: {after:?}");
    // Made again.
    let again = one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
    assert_eq!(again, Resealed::Written);
    until("let go", &|| !app.cluster.holds_here(&app.x)).await;
    assert_eq!(app.history().await.len(), after.len() + 2);
}

/// The name that a history says for itself counts only in its own folder, and a class that
/// is not deployed has a state for a job of the pass alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_of_another_folder_and_a_class_without_a_job_are_not_taken() {
    let app = App::sealed(true, WINDOW).await;
    let long = "Room-".repeat(48);
    let folder = ("t".to_owned(), wasmkeep_storage::encode_segment(&long));
    let root = app.cluster.state_root();
    let snapshot = app
        .history()
        .await
        .into_iter()
        .find(|o| o.key.starts_with("snapshot/"));
    let key = snapshot.unwrap().key;
    let from = format!("{}/{key}", app.cluster.history_key(&app.x));
    let to = root.bucket_key(Family::History, &format!("t/{}/{key}", folder.1));
    let [from, to] = [from, to].map(object_store::path::Path::from);
    app.cluster.store.copy(&from, &to).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(StorageConfig::new(dir.path()), crate::state_dir(root));
    let name = name_in_a_snapshot(&app.cluster, &storage, "default", &folder).await;
    assert!(name.unwrap_err().contains("another actor"));
    let own = ("t".to_owned(), "x".to_owned());
    let name = name_in_a_snapshot(&app.cluster, &storage, "default", &own).await;
    assert_eq!(name.unwrap(), "x");

    let inner = &app.service.inner;
    let gone = ActorAddress::new("default", "gone", "x").unwrap();
    let state = || {
        inner
            .mailboxes
            .submit(&gone, |_: &mut ActorState| Box::pin(async {}))
    };
    assert!(state().await.is_err());
    let job = inner.codeless.admit(&gone);
    state().await.unwrap();
    drop(job);
    inner.mailboxes.hibernate(&gone);
    while inner.mailboxes.contains(&gone) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(state().await.is_err());
}

/// Whose a history without an ownership record is: by where the last restore of the whole
/// app ended, and by whether anything can be made of it.
#[test]
fn a_history_without_a_record_is_a_restores_or_what_a_removal_left() {
    let of = |objects: &[Object]| Listing::from_keys(objects.iter().map(|o| o.key.as_str()));
    let at = |generation| {
        let whole = of(&[
            segment(generation, 1, 0, true),
            snapshot(generation, 1, true),
        ]);
        let first = of(&[segment(generation, 1, 0, true)]);
        let late = of(&[segment(generation, 5, 0, true)]);
        [whole, first, late]
    };
    use Unowned::{LandedLate, Nothing, Removed, Takes};
    for (generation, restored, expected) in [
        (3, Some(3), [Takes; 3]),
        (4, Some(3), [Removed, Removed, LandedLate]),
        (5, Some(3), [Removed, Removed, LandedLate]),
        (6, Some(3), [Takes; 3]),
        (3, None, [Removed, Removed, LandedLate]),
    ] {
        for (listing, expected) in at(generation).iter().zip(expected) {
            let found = unowned(listing, 5, restored);
            assert_eq!(found, expected, "{generation} {restored:?} {listing:?}");
        }
    }
    assert_eq!(unowned(&of(&[]), 5, None), Nothing);
}

/// What was found is deleted only while nothing else is there: it might belong to that.
#[tokio::test(flavor = "multi_thread")]
async fn what_landed_late_is_listed_again_before_it_goes() {
    let app = App::sealed(true, WINDOW).await;
    let gone = ActorAddress::new("default", "t", "gone").unwrap();
    let folder = app.cluster.history_key(&gone);
    let puts = async |object: &Object| {
        let at = object_store::path::Path::from(format!("{folder}/{}", object.key));
        app.cluster
            .store
            .put(&at, vec![7; 64].into())
            .await
            .unwrap();
    };
    let late = segment(1, 5, 0, true);
    let another = segment(1, 4, 0, true);
    puts(&late).await;
    puts(&another).await;
    let found = [late.clone()];
    let left = async || look(&app.cluster, app.goal, &gone).await.unwrap().len();
    let done = remove_left_over(&app.cluster, &gone, &found).await;
    assert!(matches!(done, Resealed::Failed(_)), "{done:?}");
    assert_eq!(left().await, 2);
    // Not before they are old enough, either.
    let young = [
        Object {
            modified_ms: now_ms(),
            ..late.clone()
        },
        another.clone(),
    ];
    let done = remove_left_over(&app.cluster, &gone, &young).await;
    assert!(matches!(done, Resealed::Collecting(_)), "{done:?}");
    let done = remove_left_over(&app.cluster, &gone, &[late, another]).await;
    assert_eq!((done, left().await), (Resealed::Removed, 0));
}
