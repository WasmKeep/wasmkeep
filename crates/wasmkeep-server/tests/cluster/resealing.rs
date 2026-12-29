//! The pass that seals an app's old history again (ADR 0051, section 7): the nodes do
//! it by themselves, for the actors that nobody holds and for those that run.

use super::app_delete::{app_node_adjusted, deploy};
use super::prefixed::PREFIX;
use super::sealed_app::seal_line;
use super::sealed_state::{root, said, whole};
use super::*;
use futures_util::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::sealed_state::Pass;
use wasmkeep_server::sealed::{Accept, ObjectName, Opened, open};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{
    Current, Finish, Finished, History, OperateError, Operator, StateKeys, Use, Wait,
};
use wasmkeep_server::{ClusterConfig, SealingConfig};

const WINDOW: Duration = Duration::from_secs(1);

/// A node of a version that seals, whose pass goes on every 200 ms.
fn resealing(key: &SecretsKey) -> impl FnOnce(&mut ClusterConfig) + use<> {
    let sealing = SealingConfig {
        secrets: vec![key.clone()],
        on: true,
        serves: true,
        reseal_every: Duration::from_millis(200),
        late: Duration::from_millis(300),
        ..SealingConfig::default()
    };
    move |cluster| {
        cluster.sealing = sealing;
        cluster.history_retention = WINDOW;
    }
}

/// A node with the strict class `t` and the batched class `b`, whose actors sleep
/// after `idle`.
async fn node(
    id: &str,
    data: &tempfile::TempDir,
    store: &Arc<dyn ObjectStore>,
    idle: Duration,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    let (at, wasm, wall) = (data.path(), test_actor_wasm(), Duration::from_secs(30));
    node_configured(id, at, store, idle, &["t", "b"], wasm, wall, "", |config| {
        config.batched.insert("b".into());
        adjust(config);
    })
    .await
}

async fn ask(node: &Node, method: &str, path: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let r = send(node.addr, method, path, "").await;
        if r.status == 200 {
            return r.body.trim().to_owned();
        }
        assert!(tokio::time::Instant::now() < deadline, "{path}: {}", r.body);
        assert_eq!(r.status, 503, "{path}: {}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// An app in the clear on a node that then stops: `t/x`, `t/y` with an alarm, `b/x`
/// batched. Then its line says that it is sealed: all that is there is old.
async fn sealed_since(store: &Arc<dyn ObjectStore>) -> (SecretsKey, StateKeys) {
    // The ownership records of an app that can be sealed carry how long it was idle.
    let format = wasmkeep_cluster::app_format::key("", "default", "default");
    let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    let format = StorePath::from(format);
    store.put(&format, enabled.into()).await.unwrap();
    let data = tempfile::tempdir().unwrap();
    let before = node("before", &data, store, Duration::from_secs(30), |_| {}).await;
    for path in ["/actor/t/x/durable", "/actor/t/y/durable"] {
        for _ in 0..3 {
            ask(&before, "POST", path).await;
        }
    }
    ask(&before, "POST", "/actor/t/y/alarm?in=3600000").await;
    for _ in 0..3 {
        ask(&before, "POST", "/actor/b/x/plain").await;
    }
    ask(&before, "POST", "/actor/b/x/flush").await;
    drop(before);
    after_stopped(data.path()).await;
    let key = SecretsKey::generate().unwrap();
    let keys = seal_line(&whole(store), &root("default"), &key, Use::Sealed).await;
    (key, keys)
}

/// Waits until `done` of the app's history.
async fn until(keys: &StateKeys, what: &str, done: impl Fn(&History) -> bool) -> History {
    let started = std::time::Instant::now();
    loop {
        let history = keys.history(None).await.unwrap();
        if done(&history) {
            return history;
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "never {what}: {history:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Everything is sealed under `number`.
fn all_under(number: u64) -> impl Fn(&History) -> bool {
    move |history| {
        let under = history.sealed.get(&number).map_or(0, |under| under.count());
        under > 0 && under == history.total()
    }
}

/// Nobody calls the actors, and two nodes are there: one of them seals each again, and
/// the objects in the clear go a window later. Each is what it was, its alarm too.
#[tokio::test(flavor = "multi_thread")]
async fn the_history_of_actors_that_nobody_holds_is_sealed_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let before = keys.history(None).await.unwrap();
    assert_eq!(before.plain, before.total());
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let idle = Duration::from_millis(500);
    let start = async |id: &str, dir: &tempfile::TempDir| {
        let adjust = resealing(&key);
        node(id, dir, &store, idle, |config| {
            adjust(config.cluster.as_mut().unwrap());
        })
        .await
    };
    let (a, c) = (start("a", &dirs[0]).await, start("c", &dirs[1]).await);
    until(&keys, "sealed", all_under(0)).await;
    // The one that looks at the whole history says so, for whoever asks how far it is.
    eventually("said to be done", async || {
        let mut said = [said(&store, "a").await, said(&store, "c").await];
        let mut said = said.iter_mut().flatten();
        said.any(|said| {
            let nothing = (said.left, said.stuck) == (Some(0), Some(0));
            said.pass == Some(Pass::Clean) && nothing && said.drawn > Some(0)
        })
    })
    .await;
    for name in ["x", "y"] {
        eventually("given back", async || {
            holder(&store, "t", name).await.is_none()
        })
        .await;
    }
    for (path, count) in [
        ("/actor/t/x/durable", "3"),
        ("/actor/t/y/durable", "3"),
        ("/actor/b/x/plain", "3"),
    ] {
        assert_eq!(ask(&c, "GET", path).await, count, "{path}");
    }
    assert_ne!(ask(&a, "GET", "/actor/t/y/alarm").await, "none");
    // At rest it stays so: what is clean is not written again.
    let done = keys.history(None).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let later = keys.history(None).await.unwrap();
    assert!(later.total() <= done.total(), "{done:?} {later:?}");
}

/// The app is sealed, and its data key rotated, while an actor runs, writes and never
/// sleeps: the node that holds it seals what is old again, and collects it under the
/// same hold.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_runs_all_the_while_is_sealed_again_under_its_hold() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    let secrets = std::slice::from_ref(&key);
    let data = tempfile::tempdir().unwrap();
    let started = app_node_adjusted("a", data.path(), &store, resealing(&key));
    let (node, _follows) = started.await.unwrap();
    let mut wrote = 0;
    let mut write = async || {
        wrote += 1;
        let now = ask(&node, "POST", "/actor/t/x/durable").await;
        assert_eq!(now, wrote.to_string());
    };
    for _ in 0..3 {
        write().await;
    }
    let keys = StateKeys::new(whole(&store), PREFIX, "default", "shop");
    keys.first(secrets).await.unwrap();
    let line = |used| Current {
        number: 0,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_server::state_keys::Turn::default(),
    };
    keys.advance(secrets, line(Use::Unused), line(Use::Sealed))
        .await
        .unwrap();
    let held = generation(&store, "shop", "t/x").await;
    for number in [0, 1] {
        if number == 1 {
            keys.rotate(secrets, 0).await.unwrap();
        }
        let told = whole(&store);
        wasmkeep_server::apps::announce_change(told.as_ref(), PREFIX, "default", "shop")
            .await
            .unwrap();
        eventually("it seals", async || {
            let said = said(&store, "a").await;
            said.is_some_and(|said| said.seals == Some(number))
        })
        .await;
        write().await;
        until(&keys, "sealed under its hold", all_under(number)).await;
        write().await;
        // And says so while the actor goes on: `cluster status` then says that `--finish`
        // can run.
        eventually("nothing is known to be left", async || {
            let said = said(&store, "a").await;
            said.is_some_and(|said| said.pass == Some(Pass::Clean) && said.left == Some(0))
        })
        .await;
    }
    assert_eq!(generation(&store, "shop", "t/x").await, held, "one hold");
}

/// The generation of an actor's ownership record.
async fn generation(store: &Arc<dyn ObjectStore>, app: &str, actor: &str) -> u64 {
    record(store, app, actor).await.generation
}

async fn record(
    store: &Arc<dyn ObjectStore>,
    app: &str,
    actor: &str,
) -> wasmkeep_cluster::node_lease::OwnerRecord {
    let at = StorePath::from(format!("state/default/{app}/owners/{actor}"));
    let body = store.get(&at).await.unwrap().bytes().await.unwrap();
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap()
}

/// A batched actor and one that is only read, both awake as the pass begins.
#[tokio::test(flavor = "multi_thread")]
async fn actors_that_were_woken_before_the_pass_began_are_sealed_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let node = node("a", &data, &store, Duration::from_secs(60), |config| {
        adjust(config.cluster.as_mut().unwrap());
    })
    .await;
    for path in [
        "/actor/t/x/durable",
        "/actor/t/y/durable",
        "/actor/b/x/plain",
    ] {
        assert_eq!(ask(&node, "GET", path).await, "3");
    }
    assert_eq!(ask(&node, "POST", "/actor/b/x/plain").await, "4");
    until(&keys, "sealed", all_under(0)).await;
    for (path, count) in [
        ("/actor/t/x/durable", "3"),
        ("/actor/t/y/durable", "3"),
        ("/actor/b/x/plain", "4"),
    ] {
        assert_eq!(ask(&node, "GET", path).await, count, "{path}");
    }
}

/// An actor that is read more often than the window is long, and sleeps in between:
/// each time it wakes, the collection that was owed to it is forgotten. It gets there
/// all the same.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_wakes_all_the_time_gets_there() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let node = node("a", &data, &store, Duration::from_millis(100), |config| {
        let cluster = config.cluster.as_mut().unwrap();
        adjust(cluster);
        cluster.history_retention = Duration::from_secs(3);
    })
    .await;
    let started = std::time::Instant::now();
    while !all_under(0)(&keys.history(None).await.unwrap()) {
        assert!(started.elapsed() < Duration::from_secs(40), "never");
        assert_eq!(ask(&node, "GET", "/actor/t/x/durable").await, "3");
        tokio::time::sleep(Duration::from_millis(700)).await;
    }
}

/// A class with an idle limit, on a node that keeps all of an idle actor's history: its
/// old objects go all the same, and the pass is no use of the actor.
#[tokio::test(flavor = "multi_thread")]
async fn the_pass_runs_beside_an_idle_limit_and_is_no_use_of_the_actor() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let at = StorePath::from(test_key(Family::Owners, "t/x"));
    let idle_since = store.head(&at).await.unwrap().last_modified;
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let _node = node("a", &data, &store, Duration::from_secs(1), |config| {
        let limit = Duration::from_secs(3_600);
        config.expire_after_idle.insert("t".into(), limit);
        let cluster = config.cluster.as_mut().unwrap();
        adjust(cluster);
        cluster.idle_compaction = false;
    })
    .await;
    until(&keys, "sealed", all_under(0)).await;
    eventually("given back", async || {
        holder(&store, "t", "x").await.is_none()
    })
    .await;
    let kept = record(&store, "default", "t/x").await.recorded.unwrap();
    let was = u64::try_from(idle_since.timestamp_millis()).unwrap();
    assert_eq!(kept.idle_since_ms, Some(was));
}

/// Nothing begins while a node of the app may still send something older: here one
/// that wrote its lease once and said nothing, which has to run out first.
#[tokio::test(flavor = "multi_thread")]
async fn the_pass_waits_for_a_node_that_went_without_a_word() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    // As a node writes it, of a process that is gone.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let now = now.unwrap().as_millis();
    let lease = format!(
        "wasmkeep-node 3\nlive one\n{now}\nzz\nhttp://127.0.0.1:1\n{}\n\
         default/default\n\n\nserving\n\n\n",
        wasmkeep_cluster::VERSION
    );
    store
        .put(&StorePath::from("nodes/zz"), lease.into())
        .await
        .unwrap();
    let began = std::time::Instant::now();
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let _node = node("a", &data, &store, Duration::from_secs(1), |config| {
        adjust(config.cluster.as_mut().unwrap());
    })
    .await;
    let lasts = node_lease();
    let lasts = Duration::from_millis(lasts.ttl_ms() + lasts.grace_ms() + 300);
    until(&keys, "begun", |history| !history.sealed.is_empty()).await;
    assert!(began.elapsed() >= lasts, "{:?}", began.elapsed());
    until(&keys, "sealed", all_under(0)).await;
}

/// The app's root as `store` has it, without the prefix that [`whole`] adds.
fn bare() -> StateRoot {
    StateRoot::new("", "default", "default")
}

/// No holder of an actor of the app starts at or below `generation`.
async fn raise_floor(store: &Arc<dyn ObjectStore>, generation: u64) {
    use wasmkeep_cluster::generation_floor::{self, GenerationFloor, Markers};
    let bucket = ObjectStoreBucket::new(Arc::clone(store), String::new());
    let markers = Markers::None;
    let floor = GenerationFloor {
        generation,
        markers,
    };
    let key = generation_floor::key(&bare());
    generation_floor::raise(&bucket, &key, floor).await.unwrap();
}

/// An actor that was removed since the last restore of the whole app, with a history left
/// that somebody could still open: the pass does not bring it back. One that the restore
/// brought is taken, though neither has an ownership record.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_actor_is_not_brought_back() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let of = generation(&store, "default", "t/x").await;
    let restored = wasmkeep_cluster::restored_to::RestoredTo {
        generation: of,
        at_ms: 5,
        id: "a".into(),
    };
    let at = StorePath::from(wasmkeep_cluster::restored_to::key(&bare()));
    store.put(&at, restored.encode().into()).await.unwrap();
    raise_floor(&store, of + 2).await;
    let owner = |name: &str| StorePath::from(bare().bucket_key(Family::Owners, name));
    store.delete(&owner("t/x")).await.unwrap();
    // Of a later hold than any that was restored.
    let snapshot = |generation: u64| format!("snapshot/{:016x}-{generation:016x}.ltx", 1);
    let left = bare().bucket_key(Family::History, &format!("t/gone/{}", snapshot(of + 1)));
    let left = StorePath::from(left);
    store
        .put(&left, b"LTX1 and more".to_vec().into())
        .await
        .unwrap();
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let _node = node("a", &data, &store, Duration::from_secs(1), |config| {
        adjust(config.cluster.as_mut().unwrap());
    })
    .await;
    until(&keys, "sealed but for one", |history| history.plain == 1).await;
    store.head(&left).await.unwrap();
    store.head(&owner("t/x")).await.unwrap();
    assert!(store.head(&owner("t/gone")).await.is_err(), "brought back");
}

/// The whole app was restored by a version that left no word of it. The pass leaves its
/// actors alone, each as one that may have been removed, until an operator says that they
/// were restored: it takes them then, counts no restore for any, and the end is reached.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_restored_by_an_older_version_is_sealed_once_somebody_says_so() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Two that ran since, by names that the keys spell otherwise: they have their records.
    let format = StorePath::from(wasmkeep_cluster::app_format::key("", "default", "default"));
    let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    store.put(&format, enabled.into()).await.unwrap();
    let earlier = tempfile::tempdir().unwrap();
    let before = node("before", &earlier, &store, Duration::from_secs(30), |_| {}).await;
    let ran = ["Room%201".to_owned(), "Room-".repeat(48)];
    for name in &ran {
        ask(&before, "POST", &format!("/actor/t/{name}/durable")).await;
    }
    drop(before);
    after_stopped(earlier.path()).await;
    let owners = StorePath::from(bare().bucket_base(Family::Owners));
    let kept: Vec<_> = store.list(Some(&owners)).try_collect().await.unwrap();
    assert_eq!(kept.len(), ran.len());
    let (key, keys) = sealed_since(&store).await;
    let of = generation(&store, "default", "t/x").await;
    raise_floor(&store, of + 1).await;
    let mut records: Vec<_> = store.list(Some(&owners)).try_collect().await.unwrap();
    records.retain(|record| kept.iter().all(|k| k.location != record.location));
    for record in &records {
        store.delete(&record.location).await.unwrap();
    }
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let node = node("a", &data, &store, Duration::from_secs(1), |config| {
        adjust(config.cluster.as_mut().unwrap());
    })
    .await;
    let _follows = follows(&node, &store);
    let all = records.len() as u64;
    eventually("all are stuck", async || {
        said(&store, "a").await.and_then(|said| said.stuck) == Some(all)
    })
    .await;
    for record in &records {
        assert!(store.head(&record.location).await.is_err(), "not touched");
    }

    let operator = operator(&store);
    let secrets = [key];
    let wait = Wait {
        most: Duration::from_secs(20),
        say: &|_| {},
    };
    let refused = operator.finish(Finish::Conversion, &secrets, wait).await;
    let refused = refused.unwrap_err().to_string();
    assert!(
        refused.contains("`wasmkeep state was-restored`"),
        "{refused}"
    );
    let found = operator.without_a_record().await.unwrap();
    assert_eq!(found.actors, all);
    operator.was_restored().await.unwrap();
    until(&keys, "sealed", all_under(0)).await;
    let done = operator.finish(Finish::Conversion, &secrets, wait).await;
    assert_eq!(done.unwrap().current.used, Use::SealedOnly);
    let env = "/actor/t/x/env?name=WASMKEEP_HOST_INCARNATION";
    let told = ask(&node, "GET", env).await;
    assert!(told.contains(".0 "), "no restore is counted: {told}");
    assert_eq!(ask(&node, "GET", "/actor/t/x/durable").await, "3");
}

/// What landed late of an actor that was removed: nothing can be read from it, and an
/// actor of that name could not begin beside it. It goes, once it is old enough, and
/// never while it may be of an actor that is there.
#[tokio::test(flavor = "multi_thread")]
async fn what_landed_late_of_a_removed_actor_goes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    raise_floor(&store, 4).await;
    let segment = |name: &str, generation: u64| {
        let object = format!("wal/{:016x}-{generation:016x}-{:016x}.ltx", 5, 1);
        let tail = format!("t/{name}/{object}");
        StorePath::from(bare().bucket_key(Family::History, &tail))
    };
    let (gone, above) = (segment("gone", 4), segment("above", 5));
    let began = tokio::time::Instant::now();
    for at in [&gone, &above] {
        store.put(at, vec![7; 64].into()).await.unwrap();
    }
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let age = Duration::from_secs(4);
    let node = node("a", &data, &store, Duration::from_secs(1), |config| {
        let cluster = config.cluster.as_mut().unwrap();
        adjust(cluster);
        cluster.ended_record_age = age;
    })
    .await;
    eventually("it goes", async || store.head(&gone).await.is_err()).await;
    assert!(began.elapsed() >= age, "too early: {:?}", began.elapsed());
    ask(&node, "POST", "/actor/t/gone/durable").await;
    until(&keys, "sealed but for one", |history| {
        history.plain == 0 && history.unreadable == 1
    })
    .await;
    store.head(&above).await.unwrap();
}

/// The whole app was restored in place, in the clear, and its actors have not run since:
/// the pass counts that for each before it writes, once, as their first event would.
#[tokio::test(flavor = "multi_thread")]
async fn the_pass_counts_a_restore_of_the_whole_app_first() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    // What `backup restore` writes, of histories that end by this generation.
    let restored = wasmkeep_cluster::restored_to::RestoredTo {
        generation: generation(&store, "default", "t/x").await,
        at_ms: 5,
        id: "a".into(),
    };
    let at = wasmkeep_cluster::restored_to::key(&bare());
    let body = restored.encode();
    store.put(&StorePath::from(at), body.into()).await.unwrap();
    // It leaves no ownership record, and no holder starts at or below what it brought.
    raise_floor(&store, restored.generation + 1).await;
    let owners = StorePath::from(bare().bucket_base(Family::Owners));
    let records: Vec<_> = store.list(Some(&owners)).try_collect().await.unwrap();
    assert!(records.len() >= 3, "{records:?}");
    for record in records {
        store.delete(&record.location).await.unwrap();
    }
    let mut told = Vec::new();
    for _ in 0..2 {
        let data = tempfile::tempdir().unwrap();
        let adjust = resealing(&key);
        let node = node("a", &data, &store, Duration::from_secs(1), |config| {
            adjust(config.cluster.as_mut().unwrap());
        })
        .await;
        until(&keys, "sealed", all_under(0)).await;
        let env = "/actor/t/x/env?name=WASMKEEP_HOST_INCARNATION";
        told.push(ask(&node, "GET", env).await);
        assert_eq!(ask(&node, "GET", "/actor/t/x/durable").await, "3");
        drop(node);
        after_stopped(data.path()).await;
    }
    assert!(told[0].contains(".1 "), "{told:?}");
    assert_eq!(told[0], told[1], "counted once");
}

/// A node that was told to leave it alone says so and does nothing, though its id is
/// the lowest: another one does.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_told_to_leaves_it_to_another() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let start = async |id: &str, dir: &tempfile::TempDir, reseals| {
        let adjust = resealing(&key);
        node(id, dir, &store, Duration::from_secs(1), |config| {
            let cluster = config.cluster.as_mut().unwrap();
            adjust(cluster);
            cluster.sealing.reseals = reseals;
        })
        .await
    };
    let _a = start("a", &dirs[0], false).await;
    eventually("a says it", async || {
        said(&store, "a")
            .await
            .is_some_and(|said| said.pass == Some(Pass::Off))
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let history = keys.history(None).await.unwrap();
    assert_eq!(history.plain, history.total(), "{history:?}");
    let _b = start("b", &dirs[1], true).await;
    until(&keys, "sealed", all_under(0)).await;
}

/// A deleted actor that nobody asks for, the whole app restored in place since: its
/// delete is written once more under the key in use, no file of it is swept, and it is
/// removed in its time as any other.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_actor_is_sealed_again_and_removed_in_its_time() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let before = node("before", &data, &store, Duration::from_secs(30), |_| {}).await;
    ask(&before, "POST", "/actor/t/gone/durable").await;
    ask(&before, "POST", "/actor/t/gone/delete-durable").await;
    drop(before);
    after_stopped(data.path()).await;
    let key = SecretsKey::generate().unwrap();
    let keys = seal_line(&whole(&store), &root("default"), &key, Use::Sealed).await;
    let was = keys.history(None).await.unwrap();
    assert_eq!((was.plain, was.total()), (2, 2));
    // What `backup restore` writes, of histories that end by this generation.
    let restored = wasmkeep_cluster::restored_to::RestoredTo {
        generation: generation(&store, "default", "t/gone").await,
        at_ms: 5,
        id: "a".into(),
    };
    let marker = wasmkeep_cluster::restored_to::key(&bare());
    let body = restored.encode();
    store
        .put(&StorePath::from(marker), body.into())
        .await
        .unwrap();
    let sweeps = async || {
        let folder = StorePath::from("state/default/default/blob-sweeps");
        futures_util::StreamExt::count(store.list(Some(&folder))).await
    };
    let swept = sweeps().await;
    let at = StorePath::from(test_key(Family::Owners, "t/gone"));
    for removes in [false, true] {
        let data = tempfile::tempdir().unwrap();
        let adjust = resealing(&key);
        let node = node("a", &data, &store, Duration::from_secs(1), |config| {
            let cluster = config.cluster.as_mut().unwrap();
            adjust(cluster);
            if removes {
                cluster.ended_record_age = Duration::from_secs(1);
                cluster.expiry_every = Duration::from_millis(300);
            }
        })
        .await;
        if removes {
            eventually("it is removed", async || store.head(&at).await.is_err()).await;
        } else {
            until(&keys, "sealed", all_under(0)).await;
            assert_eq!(keys.history(None).await.unwrap().total(), 2);
            assert_eq!(sweeps().await, swept);
        }
        drop(node);
        after_stopped(data.path()).await;
    }
}

/// Actors of a class that is not deployed any more, one of them with an alarm and one
/// with a name so long that the keys give it as a hash: sealed again all the same, by a
/// node on which nothing runs them. Asked for there, each is of no class as before, and
/// with the class back each is what it was.
#[tokio::test(flavor = "multi_thread")]
async fn actors_of_a_class_that_went_and_of_a_long_name_are_sealed_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let format = StorePath::from(wasmkeep_cluster::app_format::key("", "default", "default"));
    let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    store.put(&format, enabled.into()).await.unwrap();
    let long = format!("/actor/t/{}/durable", "Room-".repeat(48));
    let data = tempfile::tempdir().unwrap();
    let before = node("before", &data, &store, Duration::from_secs(30), |_| {}).await;
    for path in [long.as_str(), "/actor/t/y/durable"] {
        for _ in 0..3 {
            ask(&before, "POST", path).await;
        }
    }
    ask(&before, "POST", "/actor/t/y/alarm?in=3600000").await;
    // One that is overdue by the time the pass comes to it.
    ask(&before, "POST", "/actor/t/z/durable").await;
    ask(&before, "POST", "/actor/t/z/alarm?in=2000").await;
    let rings = tokio::time::Instant::now() + Duration::from_secs(2);
    drop(before);
    after_stopped(data.path()).await;
    assert!(
        tokio::time::Instant::now() < rings,
        "too slow for this test"
    );
    let key = SecretsKey::generate().unwrap();
    let keys = seal_line(&whole(&store), &root("default"), &key, Use::Sealed).await;
    tokio::time::sleep_until(rings).await;

    for (id, classes) in [("without", &["b"][..]), ("with", &["t", "b"])] {
        let data = tempfile::tempdir().unwrap();
        let adjust = resealing(&key);
        let node = node_configured(
            id,
            data.path(),
            &store,
            Duration::from_millis(500),
            classes,
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                adjust(cluster);
                // Longer than the objects are old: the idle pass deletes them, later.
                cluster.history_retention = Duration::from_secs(5);
            },
        )
        .await;
        if id == "without" {
            let of_none = send(node.addr, "GET", "/actor/t/y/durable", "")
                .await
                .status;
            until(&keys, "sealed", all_under(0)).await;
            let now = send(node.addr, "GET", "/actor/t/y/durable", "")
                .await
                .status;
            assert_eq!(now, of_none);
            assert_ne!(now, 200);
        } else {
            for path in [long.as_str(), "/actor/t/y/durable"] {
                assert_eq!(ask(&node, "GET", path).await, "3");
            }
            assert_ne!(ask(&node, "GET", "/actor/t/y/alarm").await, "none");
            // It was kept for the class to come back.
            eventually("it rang", async || {
                ask(&node, "GET", "/actor/t/z/alarm").await == "none"
            })
            .await;
        }
        drop(node);
        after_stopped(data.path()).await;
    }
}

/// Who ends a conversion or a rotation beside such nodes, waiting as little as they do.
fn operator(store: &Arc<dyn ObjectStore>) -> Operator {
    let lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let (late, every) = (Duration::from_millis(300), Duration::from_millis(50));
    let operator = Operator::new(whole(store), PREFIX, "default", "default");
    operator.beside_this_version().with_pace(lease, late, every)
}

/// The node reads how the app stands when the app's change marker moves.
fn follows(node: &Node, store: &Arc<dyn ObjectStore>) -> tokio::task::JoinHandle<()> {
    let app = AppRef::new(whole(store), PREFIX, "default", "default");
    tokio::spawn(app.follow(node.service.clone(), Duration::from_millis(100)))
}

/// Runs `--finish` until nothing is in its way any more. How often something was.
async fn ends(store: &Arc<dyn ObjectStore>, key: &SecretsKey, what: Finish) -> (Finished, usize) {
    let secrets = std::slice::from_ref(key);
    let operator = operator(store);
    let started = std::time::Instant::now();
    let mut refused = 0;
    loop {
        let wait = Wait {
            most: Duration::from_secs(10),
            say: &|_| {},
        };
        match operator.finish(what, secrets, wait).await {
            Ok(done) => return (done, refused),
            Err(OperateError::Left(left)) => {
                refused += 1;
                let late = started.elapsed() > Duration::from_secs(60);
                assert!(!late, "{left}");
            }
            Err(e) => panic!("{e}"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// From the clear to the end of a conversion, then of a rotation, while actors write:
/// each end is refused until nothing needs what it closes, and nobody notices either. A
/// node that comes later finds every write.
#[tokio::test(flavor = "multi_thread")]
async fn a_conversion_and_a_rotation_end_while_actors_write() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let data = tempfile::tempdir().unwrap();
    let start = async |id: &str, data: &tempfile::TempDir| {
        let adjust = resealing(&key);
        node(id, data, &store, Duration::from_secs(2), |config| {
            adjust(config.cluster.as_mut().unwrap());
        })
        .await
    };
    let a = start("a", &data).await;
    let follower = follows(&a, &store);
    let mut wrote = 3;
    let ends = async {
        let (done, refused) = ends(&store, &key, Finish::Conversion).await;
        assert!(refused > 0 && done.history.plain == 0, "{done:?}");
        let secrets = std::slice::from_ref(&key);
        keys.rotate(secrets, 0).await.unwrap();
        let (done, refused) = ends(&store, &key, Finish::Rotation).await;
        assert!(refused > 0 && done.silent.is_empty(), "{done:?}");
        done.current
    };
    let writes = async {
        loop {
            wrote += 1;
            let now = ask(&a, "POST", "/actor/t/x/durable").await;
            assert_eq!(now, wrote.to_string());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let line = tokio::select! {
        line = ends => line,
        () = writes => unreachable!(),
    };
    let ended = Current {
        number: 1,
        oldest: 1,
        used: Use::SealedOnly,
        files: None,
        turn: wasmkeep_server::state_keys::Turn::default(),
    };
    assert_eq!(line, ended);
    assert!(all_under(1)(&keys.history(None).await.unwrap()));
    follower.abort();
    drop(a);
    after_stopped(data.path()).await;
    let data = tempfile::tempdir().unwrap();
    let c = start("c", &data).await;
    let there: u64 = ask(&c, "GET", "/actor/t/x/durable").await.parse().unwrap();
    // The last one may have been cut as it was sent.
    assert!(there == wrote || there + 1 == wrote, "{there} {wrote}");
    assert_eq!(ask(&c, "GET", "/actor/t/y/durable").await, "3");
    assert_eq!(ask(&c, "GET", "/actor/b/x/plain").await, "3");
}

/// The pass looks once a day after a round that found nothing. A `--finish` that finds
/// something has it look at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_finish_that_is_refused_has_the_nodes_look_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let old = StorePath::from(bare().bucket_key(Family::History, "t/y/wal"));
    let old: Vec<_> = store.list(Some(&old)).try_collect().await.unwrap();
    let body = store.get(&old[0].location).await.unwrap();
    let body = body.bytes().await.unwrap();
    let data = tempfile::tempdir().unwrap();
    let adjust = resealing(&key);
    let node = node("a", &data, &store, Duration::from_secs(1), |config| {
        adjust(config.cluster.as_mut().unwrap());
    })
    .await;
    let follower = follows(&node, &store);
    until(&keys, "sealed", all_under(0)).await;
    // A round that finds nothing ends; the next is a day later.
    tokio::time::sleep(Duration::from_secs(3)).await;
    store.put(&old[0].location, body.into()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(keys.history(None).await.unwrap().plain, 1);
    let (_, refused) = ends(&store, &key, Finish::Conversion).await;
    assert!(refused > 0);
    follower.abort();
}

/// The node that held an actor is gone without a word, so its record says where the hold
/// before it ended. What it wrote last is one that the app takes no more: it may be, and
/// here it is, a write that a client was told is kept. The actor stays closed, and is what
/// it was once the object is.
#[tokio::test(flavor = "multi_thread")]
async fn an_acknowledged_write_that_the_app_takes_no_more_keeps_its_actor_closed() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (key, keys) = sealed_since(&store).await;
    let secrets = std::slice::from_ref(&key);
    let down = Arc::new(AtomicBool::new(false));
    let flaky: Arc<dyn ObjectStore> = Arc::new(Flaky::new(Arc::clone(&store), Arc::clone(&down)));
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let start = async |id: &str, dir: &tempfile::TempDir, store: &Arc<dyn ObjectStore>| {
        let adjust = resealing(&key);
        node(id, dir, store, Duration::from_secs(30), |config| {
            adjust(config.cluster.as_mut().unwrap());
        })
        .await
    };
    let a = start("a", &dirs[0], &flaky).await;
    ends(&store, &key, Finish::Conversion).await;
    assert_eq!(ask(&a, "POST", "/actor/t/x/durable").await, "4");
    down.store(true, Ordering::SeqCst);
    drop(a);
    after_stopped(dirs[0].path()).await;

    let folder = StorePath::from(bare().bucket_key(Family::History, "t/x/wal"));
    let mut listed: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    listed.sort_by(|a, b| a.location.cmp(&b.location));
    let last = listed.pop().unwrap().location;
    let good = store.get(&last).await.unwrap().bytes().await.unwrap();
    let data_key = keys.read(secrets, 0).await.unwrap();
    let name = last.as_ref().rsplit_once("/t/x/").unwrap().1;
    let name = ObjectName::history(&bare(), "t", "x", name);
    let opened = open(
        &[data_key],
        &name,
        good.to_vec(),
        u64::MAX,
        Accept::SealedOnly,
    );
    let Ok(Opened::Sealed { ltx, .. }) = opened else {
        panic!("it does not open");
    };
    store.put(&last, ltx.into()).await.unwrap();

    let b = start("b", &dirs[1], &store).await;
    let asks = async || send(b.addr, "GET", "/actor/t/x/durable", "").await;
    let started = std::time::Instant::now();
    loop {
        let answer = asks().await;
        assert_ne!(
            answer.status, 200,
            "without its last write: {}",
            answer.body
        );
        if answer.status == 500 {
            break;
        }
        let late = started.elapsed() > Duration::from_secs(60);
        assert!(!late, "{}", answer.body);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    store.head(&last).await.unwrap();
    store.put(&last, good.into()).await.unwrap();
    assert_eq!(ask(&b, "GET", "/actor/t/x/durable").await, "4");
}
