#![allow(clippy::unwrap_used)] // test code

use super::*;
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
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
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

    /// Lets the actor go.
    async fn rests(&self) {
        self.service.inner.mailboxes.hibernate(&self.x);
        let started = std::time::Instant::now();
        while self.cluster.holds_here(&self.x) || self.service.inner.mailboxes.contains(&self.x) {
            assert!(started.elapsed() < Duration::from_secs(5), "never let go");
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
            Box::pin(state.reseal(goal, take, true, Arc::new(move || waiting)))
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
            entries.iter().filter(|e| e.reseal).count()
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

/// A deleted actor is taken once to find that out, and then left alone: each time its
/// record would be written, from whose age its removal counts.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_is_taken_once() {
    let app = App::sealed_after(true, WINDOW, |state| {
        Box::pin(async move {
            let deleted = state.delete_recorded(None, None, true).await;
            deleted.map_err(|e| e.to_string())
        })
    })
    .await;
    app.cluster.resealing.set(Some(app.goal));
    let find = async || one(&app.service.inner, &app.cluster, app.goal, &app.x, true).await;
    assert_eq!(find().await, Resealed::Deleted);
    app.rests().await;
    let version = app.version().await;
    assert_eq!(find().await, Resealed::Stuck(WAS_DELETED.into()));
    assert_eq!(app.version().await, version, "taken again");
    // Used again, it is another matter.
    let job = app
        .service
        .inner
        .mailboxes
        .submit(&app.x, |state: &mut ActorState| {
            Box::pin(async move {
                state.ensure_owner().await.unwrap();
                state.ensure_ready().await.unwrap();
                assert!(
                    state
                        .write_host_meta("used", "again".into(), "a test")
                        .await
                );
            })
        });
    job.await.unwrap();
    app.rests().await;
    assert_ne!(find().await, Resealed::Stuck(WAS_DELETED.into()));
}
