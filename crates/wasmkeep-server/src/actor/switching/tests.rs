#![allow(clippy::unwrap_used)] // test code

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

const SECOND: Duration = Duration::from_secs(1);

/// An app whose records carry no head yet, on one node at a floor from which it can switch.
struct App {
    _dir: tempfile::TempDir,
    service: ActorService,
    cluster: Arc<Cluster>,
    store: Arc<dyn object_store::ObjectStore>,
    over: Arc<AtomicBool>,
}

/// `tenant`'s app has a floor from which it can switch, and no setting. Gives the floor.
async fn before_the_switch(
    store: &Arc<dyn object_store::ObjectStore>,
    tenant: &str,
) -> wasmkeep_cluster::app_format::floor::Minor {
    let since = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap().max(since);
    let floor = wasmkeep_cluster::app_format::floor::relative_key(tenant, "default");
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let raised = wasmkeep_cluster::app_format::floor::raise(&keys, &floor, this).await;
    raised.unwrap();
    this
}

impl App {
    /// `answers`: how long the node's bucket takes for each request.
    async fn new(answers: Duration) -> Self {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let slow = ThrottleConfig {
            wait_get_per_call: answers,
            wait_put_per_call: answers,
            wait_delete_per_call: answers,
            wait_list_per_call: answers,
            wait_list_with_delimiter_per_call: answers,
            ..Default::default()
        };
        let slow = Arc::new(ThrottledStore::new(Arc::clone(&store), slow));
        let this = before_the_switch(&store, "default").await;
        let mut config = crate::ClusterConfig::over_one_client("a", "http://a-switches", slow);
        config.version = Some(format!("{this}.0"));
        let (dir, service, cluster) = idle_sweep::tests::fixture_as(config);
        cluster.identity().await.unwrap();
        while !cluster.node_lease_valid() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Self {
            _dir: dir,
            service,
            cluster,
            store,
            over: Arc::default(),
        }
    }

    /// An event of `name` that writes, durable once it is answered.
    fn write(&self, name: &str) -> BoxFuture<'static, ()> {
        let address = ActorAddress::new("default", "t", name).unwrap();
        let mailboxes = &self.service.inner.mailboxes;
        let ran = mailboxes.submit(&address, move |state: &mut ActorState| {
            Box::pin(async move {
                state.ensure_owner().await.unwrap();
                state.ensure_ready().await.unwrap();
                // As an event of the guest marks its hold.
                state.event_hold = state.hold_generation();
                let now = format!("{:?}", tokio::time::Instant::now());
                assert!(state.write_host_meta("written", now, "a test").await);
            })
        });
        Box::pin(async move { ran.await.unwrap() })
    }

    /// An event of `name` that takes `long`, with the actor held as any event has it.
    fn event(&self, name: &str, long: Duration) -> BoxFuture<'static, ()> {
        let address = ActorAddress::new("default", "t", name).unwrap();
        let mailboxes = &self.service.inner.mailboxes;
        let ran = mailboxes.submit(&address, move |state: &mut ActorState| {
            Box::pin(async move {
                state.ensure_owner().await.unwrap();
                state.ensure_ready().await.unwrap();
                tokio::time::sleep(long).await;
                assert!(state.held.as_ref().is_some_and(Held::is_valid));
            })
        });
        Box::pin(async move { ran.await.unwrap() })
    }

    /// Two clients of `name`, each with an event of `long` after the other: one always waits.
    fn keep_busy(self: &Arc<Self>, name: &'static str, long: Duration) {
        for _ in 0..2 {
            let app = Arc::clone(self);
            tokio::spawn(async move {
                while !app.over.load(Ordering::SeqCst) {
                    app.event(name, long).await;
                }
            });
        }
    }

    async fn switched_on(&self) {
        let key = wasmkeep_cluster::app_format::key("", "default", "default");
        let enabled = crate::apps::enable_recorded_head(&self.store, &key).await;
        assert!(enabled.unwrap());
        let store = Arc::clone(&self.store);
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, "");
        let told = wasmkeep_cluster::control::announce(&keys, "the switch").await;
        told.unwrap();
    }

    fn without_head(&self, name: &str) -> bool {
        let address = ActorAddress::new("default", "t", name).unwrap();
        self.cluster.is_without_head(&address)
    }

    /// How long until `done`, at most ten minutes.
    async fn takes(&self, done: impl Fn(&Self) -> bool) -> Duration {
        let began = tokio::time::Instant::now();
        while !done(self) && began.elapsed() < SECOND * 600 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        began.elapsed()
    }
}

/// An actor that always has an event waiting is let go behind the ones that were there, not
/// once nobody asks for it: nobody may stop. Every event runs with the actor held.
#[tokio::test(start_paused = true)]
async fn a_busy_actor_is_let_go_behind_the_events_that_wait() {
    let app = Arc::new(App::new(Duration::ZERO).await);
    app.keep_busy("busy", Duration::from_millis(100));
    tokio::time::sleep(SECOND).await;
    assert!(app.without_head("busy"));
    app.switched_on().await;
    let took = app.takes(|app| !app.cluster.holds_without_head()).await;
    assert!(
        took < SECOND * 20,
        "the node kept its word back for {took:?}"
    );
    // It is held again, by a record with the head.
    app.event("busy", Duration::ZERO).await;
    assert!(!app.without_head("busy"));
    app.over.store(true, Ordering::SeqCst);
}

/// An actor that is written every third of a second is let go too. Between two of its writes
/// there is not enough time to hibernate, which takes a snapshot to the bucket first and
/// begins again after each event.
#[tokio::test(start_paused = true)]
async fn an_actor_written_all_the_time_is_let_go() {
    let app = Arc::new(App::new(Duration::from_millis(150)).await);
    app.write("written").await;
    let writer = {
        let app = Arc::clone(&app);
        tokio::spawn(async move {
            let mut next = tokio::time::interval(Duration::from_millis(333));
            while !app.over.load(Ordering::SeqCst) {
                next.tick().await;
                app.write("written").await;
            }
        })
    };
    tokio::time::sleep(SECOND).await;
    assert!(app.without_head("written"));
    app.switched_on().await;
    let took = app.takes(|app| !app.cluster.holds_without_head()).await;
    assert!(
        took < SECOND * 20,
        "the node kept its word back for {took:?}"
    );
    // Taken again by the next write, with the head.
    tokio::time::sleep(SECOND * 3).await;
    let address = ActorAddress::new("default", "t", "written").unwrap();
    assert!(app.cluster.holds_here(&address) && !app.without_head("written"));
    app.over.store(true, Ordering::SeqCst);
    writer.await.unwrap();
}

/// The job looks for itself: with a socket still there the actor stays, for the close event
/// needs its hold. Without one it is released with what a batched class had not sent yet.
#[tokio::test(flavor = "multi_thread")]
async fn the_release_waits_for_a_socket_and_for_what_was_written() {
    use futures_util::TryStreamExt as _;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    before_the_switch(&store, "t").await;
    let f = moving::closing_slot_tests::fixture_over(store, 8).await;
    let ran = f.mailboxes.submit(&f.address, |state: &mut ActorState| {
        Box::pin(async move {
            crate::actor::batched_state_tests::restored(state).await;
            let sql = "INSERT INTO t VALUES (1)";
            state.db.as_mut().unwrap().exec(sql, &[]).unwrap();
        })
    });
    ran.await.unwrap();
    let let_go = || {
        f.mailboxes.submit(&f.address, |state: &mut ActorState| {
            Box::pin(async move {
                state.let_go(Why::NoHead).await;
                state.held.is_some()
            })
        })
    };
    let sent = || async {
        let listed = f
            .cluster
            .store
            .list(None)
            .map_ok(|o| o.location.to_string());
        let listed: Vec<String> = listed.try_collect().await.unwrap();
        listed.iter().filter(|key| key.contains("/wal/")).count()
    };
    let before = sent().await;
    let socket = f.sockets.open(f.address.clone()).unwrap();
    assert!(let_go().await.unwrap(), "released under a socket");
    assert!(f.cluster.is_without_head(&f.address));
    assert_eq!(sent().await, before);
    f.sockets.remove(socket.id);
    assert!(!let_go().await.unwrap());
    assert!(!f.cluster.is_without_head(&f.address));
    assert_eq!(sent().await, before + 1);
    let listed = f.cluster.owner_record_listed(&f.address).await.unwrap();
    let record = listed.unwrap().1.unwrap();
    assert!(record.holder.is_none(), "{record:?}");
}

/// Actors in a long event keep no place from the others, and are not let off: the node still
/// holds them without the head until their events have run.
#[tokio::test(start_paused = true)]
async fn actors_in_a_long_event_hold_up_no_other() {
    let app = Arc::new(App::new(Duration::ZERO).await);
    let still: Vec<String> = (0..8).map(|n| format!("still{n}")).collect();
    for name in &still {
        app.event(name, Duration::ZERO).await;
    }
    let long: Vec<String> = (0..PARALLEL * 2).map(|n| format!("long{n}")).collect();
    let events = long.iter().map(|name| app.event(name, SECOND * 100));
    let events: Vec<_> = events.map(tokio::spawn).collect();
    tokio::time::sleep(SECOND).await;
    app.switched_on().await;
    let quiet = |app: &App| !still.iter().any(|name| app.without_head(name));
    let took = app.takes(quiet).await;
    assert!(took < SECOND * 25, "the quiet ones waited {took:?}");
    assert!(long.iter().all(|name| app.without_head(name)));
    let took = app.takes(|app| !app.cluster.holds_without_head()).await;
    assert!(took < SECOND * 100, "after the events: {took:?}");
    for event in events {
        event.await.unwrap();
    }
}
