//! A node's start checks for an upgrade of WasmKeep itself (ADR 0043):
//! the skew check (section 5), the floor from below and the born-finalized
//! rule (section 3). Each node here is given the version it stands for, so
//! the tests do not depend on the workspace version.

use object_store::path::Path as StorePath;
use wasmkeep_cluster::app_format::floor::{self, Minor};

use super::*;

fn v(major: u32, minor: u32) -> Minor {
    Minor { major, minor }
}

fn store() -> Arc<dyn ObjectStore> {
    Arc::new(object_store::memory::InMemory::new())
}

/// A node of app `t/default`, standing for `version`.
fn node_at(id: &str, version: &str, store: &Arc<dyn ObjectStore>) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client(
        id,
        format!("http://{id}-{}", random_hex(4).unwrap()),
        Arc::clone(store),
    );
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    config.version = Some(version.to_owned());
    Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
}

/// The node lease of `id` for `app`, written directly: a node of
/// `version`, in `state`. A live one is dated ahead, so it stays live; a `stale` one is of
/// a node that went away without a release.
async fn lease_of(store: &Arc<dyn ObjectStore>, id: &str, app: &str, version: &str, state: &str) {
    let (state, at) = match state {
        "live" => (state, now_ms() + 60_000),
        "stale" => ("live", now_ms() - 60_000),
        "fenced long ago" => ("fenced", now_ms() - 60_000),
        _ => (state, now_ms()),
    };
    let body = format!(
        "wasmkeep-node 3\n{state} beef\n{at}\n{id}\nhttp://{id}\n{version}\n{app}\n\n\nserving\n\ntake front\n"
    );
    store
        .put(
            &StorePath::from(format!("nodes/{id}")),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
}

async fn exists(store: &Arc<dyn ObjectStore>, key: &str) -> bool {
    store.head(&StorePath::from(key)).await.is_ok()
}

async fn floor_of(store: &Arc<dyn ObjectStore>) -> Option<Minor> {
    match store.get(&StorePath::from("formats/t/default/floor")).await {
        Ok(got) => floor::decode(Some(&got.bytes().await.unwrap())).unwrap(),
        Err(_) => None,
    }
}

/// Section 5: a node of N beside a live node of N-2, N-1, N, N+1 and N+2,
/// of another major version, and of a version that does not parse. A
/// refusal names the node and its version, writes no lease, and says so
/// at the readiness endpoint. Another app's node, and a stopped one, are
/// not this node's concern.
#[tokio::test]
async fn a_node_starts_only_beside_the_version_before_and_the_one_after() {
    let cases = [
        ("0.18.4", "t/default", "live", false),
        ("0.19.1", "t/default", "live", true),
        ("0.20.0+0a1b2c3d4e5f", "t/default", "live", true),
        ("0.21.0", "t/default", "live", true),
        ("0.22.0", "t/default", "live", false),
        ("1.9.0", "t/default", "live", false),
        ("nine", "t/default", "live", false),
        ("0.18.4", "t/blog", "live", true),
        ("0.18.4", "t/default", "released", true),
    ];
    let run = async |(version, app, state, starts): (&str, &str, &str, bool)| {
        let store = store();
        // The floor an app upgraded to 0.20 has: the floor's own checks
        // are not what is tested here.
        store
            .put(
                &StorePath::from("formats/t/default/floor"),
                floor::encode(v(0, 20)).into(),
            )
            .await
            .unwrap();
        lease_of(&store, "peer", app, version, state).await;
        let a = node_at("a", "0.20.2", &store);
        let got = a.identity().await;
        assert_eq!(
            got.is_ok(),
            starts,
            "beside {version} ({app}, {state}): {got:?}"
        );
        assert_eq!(exists(&store, "nodes/a").await, starts, "{version}");
        if let Err(why) = got {
            assert!(
                why.contains("node `peer`") && why.contains(&format!("`{version}`")),
                "{why}"
            );
            assert!(why.contains("0.19 to 0.21"), "{why}");
            assert_eq!(
                a.not_ready(),
                Some(
                    "a node of a WasmKeep version this one cannot run beside is live, or did not \
                     stop for sure"
                )
            );
        }
    };
    futures_util::future::join_all(cases.into_iter().map(run)).await;
}

/// Section 5: an object under `nodes/` that does not decode cannot be
/// judged by its fields. Left as it is through the start check, its node
/// stopped: this one starts, a lease's ttl plus grace after it first saw
/// the object. Rewritten meanwhile, or written since, a node this version
/// cannot read is running: the start is refused.
#[tokio::test]
async fn an_unread_node_object_written_during_the_start_refuses_it() {
    let put = async |store: &Arc<dyn ObjectStore>, key: &str, body: &str| {
        store
            .put(&StorePath::from(key), body.as_bytes().to_vec().into())
            .await
            .unwrap();
    };
    // Static: the node starts, no sooner than ttl plus grace (1.2 s).
    let floor = String::from_utf8(floor::encode(v(0, 19))).unwrap();
    let still = store();
    put(&still, "formats/t/default/floor", &floor).await;
    put(&still, "nodes/z", "wasmkeep-node 4\nlive\n1\n").await;
    let started = std::time::Instant::now();
    let a = node_at("a", "0.20.0", &still);
    // Rewritten during the check.
    let moving = store();
    put(&moving, "formats/t/default/floor", &floor).await;
    put(&moving, "nodes/z", "wasmkeep-node 4\nlive\n1\n").await;
    let b = node_at("b", "0.20.0", &moving);
    // Written since the first listing.
    let appearing = store();
    let c = node_at("c", "0.20.0", &appearing);
    tokio::time::sleep(Duration::from_millis(400)).await;
    put(&moving, "nodes/z", "wasmkeep-node 4\nlive\n2\n").await;
    put(&appearing, "nodes/y", "wasmkeep-node 4\nlive\n1\n").await;

    a.identity().await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(1_200));
    for (node, key, store) in [(&b, "nodes/z", &moving), (&c, "nodes/y", &appearing)] {
        let why = node.identity().await.unwrap_err();
        assert!(
            why.contains(&format!("`{key}`")) && why.contains("cannot read"),
            "{why}"
        );
        assert!(!exists(store, &format!("nodes/{}", node.node_id)).await);
    }
}

async fn set_floor(store: &Arc<dyn ObjectStore>, at: Minor) {
    let key = StorePath::from("formats/t/default/floor");
    store.put(&key, floor::encode(at).into()).await.unwrap();
}

/// Section 3: a floor more than one minor version below. With every other node stopped for
/// sure, a node starts, whether the upgrade before was finalized or not. While one of
/// another version runs, or may still run, it does not, writes no lease, and names it. No
/// start raises the floor.
#[tokio::test]
async fn a_floor_far_below_starts_once_every_older_node_has_stopped() {
    let cases = [
        // The floor's own version ran last, or a later one that nobody finalized.
        ("0.19.1", "released", true),
        ("0.21.0", "released", true),
        ("0.22.0", "live", true),
        ("0.21.0", "live", false),
        ("0.19.1", "live", false),
        ("0.21.0", "stale", false),
        ("0.19.1", "fenced", false),
        ("0.19.1", "fenced long ago", true),
    ];
    let run = async |(version, state, starts): (&str, &str, bool)| {
        let store = store();
        set_floor(&store, v(0, 19)).await;
        lease_of(&store, "gone", "t/default", version, state).await;
        let a = node_at("a", "0.22.0", &store);
        let got = a.identity().await;
        assert_eq!(got.is_ok(), starts, "{version}, {state}: {got:?}");
        assert_eq!(exists(&store, "nodes/a").await, starts, "{version} {state}");
        if let Err(why) = got {
            assert!(
                why.contains("gone") && why.contains(version),
                "{version}, {state}: {why}"
            );
        }
        assert_eq!(floor_of(&store).await, Some(v(0, 19)), "raised no floor");
    };
    futures_util::future::join_all(cases.into_iter().map(run)).await;
    // The only node, started again in its place.
    let alone = store();
    set_floor(&alone, v(0, 19)).await;
    lease_of(&alone, "a", "t/default", "0.19.1", "released").await;
    node_at("a", "0.22.0", &alone).identity().await.unwrap();
}

/// Section 3: all the nodes of a stopped app may start on the new version at one moment, and
/// each finds the others.
#[tokio::test]
async fn every_node_of_a_stopped_app_starts_far_above_its_floor() {
    let store = store();
    set_floor(&store, v(0, 19)).await;
    for id in ["a", "b", "c"] {
        lease_of(&store, id, "t/default", "0.19.1", "released").await;
    }
    let nodes = ["a", "b", "c"].map(|id| node_at(id, "0.22.0", &store));
    for node in &nodes {
        node.identity().await.unwrap();
    }
    assert_eq!(floor_of(&store).await, Some(v(0, 19)));
}

/// Holds the first lease write of node `old` until that of node `new` is there, or the other
/// way round: two nodes that both listed the nodes before either wrote.
#[derive(Debug)]
struct Holds {
    inner: Arc<dyn ObjectStore>,
    /// The key whose first write waits, and the one that it waits for.
    held: &'static str,
    until: &'static str,
}

impl std::fmt::Display for Holds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Holds({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Holds {
    async fn put_opts(
        &self,
        p: &StorePath,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if p.as_ref() == self.held {
            while self.inner.head(&StorePath::from(self.until)).await.is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &StorePath,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &StorePath,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

/// Section 3: a node of N-2 and one of N that start at the same moment over a floor of N-2.
/// Both listed no node before either wrote its lease, and that of N-2 lands last: it never
/// looks again, so the new node has to, and gives up the lease it wrote. The other way round
/// too, and with nothing held back. One of them serves, never both, never none.
#[tokio::test]
async fn an_old_and_a_new_node_that_start_at_once_never_both_serve() {
    let run = async |held: Option<(&'static str, &'static str)>| {
        let bucket = store();
        set_floor(&bucket, v(0, 19)).await;
        let store: Arc<dyn ObjectStore> = match held {
            Some((held, until)) => Arc::new(Holds {
                inner: Arc::clone(&bucket),
                held,
                until,
            }),
            None => Arc::clone(&bucket),
        };
        let old = node_at("old", "0.19.1", &store);
        let new = node_at("new", "0.21.0", &store);
        let (old_says, new_says) = tokio::join!(old.identity(), new.identity());
        assert!(
            old_says.is_ok() != new_says.is_ok(),
            "{held:?}: old {old_says:?}, new {new_says:?}"
        );
        if let Err(why) = &new_says {
            assert!(why.contains("old") && why.contains("0.19.1"), "{why}");
            // It wrote a lease: released, so nothing waits for it.
            let lease = bucket.get(&StorePath::from("nodes/new")).await;
            if let Ok(lease) = lease {
                let body = lease.bytes().await.unwrap();
                let body = String::from_utf8_lossy(&body);
                assert!(body.contains("\nreleased "), "{body}");
            }
        }
        if held == Some(("nodes/old", "nodes/new")) {
            assert!(old_says.is_ok(), "{old_says:?}");
        }
    };
    let mut cases = vec![
        Some(("nodes/old", "nodes/new")),
        Some(("nodes/new", "nodes/old")),
    ];
    cases.extend([None; 20]);
    futures_util::future::join_all(cases.into_iter().map(run)).await;
}

/// A node whose version has no minor version to compare is never judged
/// by a guess: it refuses to start, before any lease write.
#[tokio::test]
async fn a_version_with_no_minor_version_refuses_to_start() {
    let store = store();
    let a = node_at("a", "nine", &store);
    let why = a.identity().await.unwrap_err();
    assert!(why.contains("has no minor version"), "{why}");
    assert!(!exists(&store, "nodes/a").await, "no lease written");
    assert_eq!(floor_of(&store).await, None);
}

/// What an app may be when a node starts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Left {
    Nothing,
    Deploy,
    State,
    Lease,
    Tombstone,
    /// Created again after a delete.
    Recreated,
    /// The same, leases of its old life left.
    RecreatedWithLeases,
}

/// Section 5, the start of a node of 0.20, whatever the app's floor and what
/// it holds. Below 0.19 (or without a floor), an app with state or a
/// registered node is refused, and nothing is written; one that holds nothing
/// gets this node's floor. From 0.19 on, it is any app.
#[tokio::test]
async fn a_node_takes_over_an_app_from_0_19_on() {
    use Left::*;
    let unreadable = b"9\n".to_vec();
    let floors = [None, Some(v(0, 18)), Some(v(0, 19)), Some(v(0, 20))];
    let floors = (floors.into_iter().map(|f| f.map(floor::encode))).chain([Some(unreadable)]);
    let apps = [
        Nothing,
        Deploy,
        State,
        Lease,
        Tombstone,
        Recreated,
        RecreatedWithLeases,
    ];
    let run = async |record: Option<Vec<u8>>, app: Left| {
        let case = format!("{app:?} {record:?}");
        let store = store();
        let put = async |key: &str, body: Vec<u8>| {
            let key = StorePath::from(key);
            store.put(&key, body.into()).await.unwrap();
        };
        if let Some(record) = &record {
            put("formats/t/default/floor", record.clone()).await;
        }
        match app {
            Nothing => {}
            Deploy => put("apps/t/default/current", b"v 1 3\n".to_vec()).await,
            State => {
                put("state/t/default/owners/room/lobby", b"x".to_vec()).await;
                // Without it no node of any version starts on state.
                let none = wasmkeep_cluster::generation_floor::EMPTY.encode();
                put("state/t/default/generation-floor", none).await;
            }
            Lease => lease_of(&store, "gone", "t/default", "0.18.6", "released").await,
            Tombstone => put("apps/t/default/deleted", b"id x\n".to_vec()).await,
            Recreated => put("apps/t/default/recreated", b"id x\n".to_vec()).await,
            RecreatedWithLeases => {
                put("apps/t/default/recreated", b"id x\n".to_vec()).await;
                lease_of(&store, "gone", "t/default", "0.18.6", "fenced").await;
            }
        }
        // Another app's state, deploy and node change nothing for this one.
        put("state/t/blog/owners/room/lobby", b"x".to_vec()).await;
        put("apps/t/blog/current", b"x".to_vec()).await;
        lease_of(&store, "other", "t/blog", "0.18.6", "released").await;

        let a = node_at("a", "0.20.1", &store);
        let got = a.identity().await;
        let found = floor::decode(record.as_deref());
        let old = found
            .as_ref()
            .is_ok_and(|f| floor::in_force(*f) < floor::OLDEST);
        let refused = found.is_err() || old && matches!(app, State | Lease | RecreatedWithLeases);
        assert_eq!(got.is_err(), refused, "{case}: {got:?}");
        assert_eq!(exists(&store, "nodes/a").await, !refused, "{case}");
        let after = match store.get(&StorePath::from("formats/t/default/floor")).await {
            Ok(got) => Some(got.bytes().await.unwrap().to_vec()),
            Err(_) => None,
        };
        if refused || !old || app == Tombstone {
            assert_eq!(after, record, "{case}");
        } else {
            assert_eq!(after, Some(floor::encode(v(0, 20))), "{case}");
        }
        if let Err(why) = got {
            let says = if old { "from 0.19 on" } else { "unreadable" };
            assert!(why.contains(says), "{case}: {why}");
        }
    };
    let cases = floors.flat_map(|record| apps.map(|app| run(record.clone(), app)));
    futures_util::future::join_all(cases).await;
}

/// Section 5: a node restarted in place on a newer binary is not the first of
/// a new app: its own lease, of the version it ran, counts.
#[tokio::test]
async fn a_node_restarted_in_place_counts_as_the_apps_own_past() {
    let older = store();
    lease_of(&older, "a", "t/default", "0.19.1", "released").await;
    let why = node_at("a", "0.20.2", &older).identity().await.unwrap_err();
    assert!(why.contains("registered nodes (a;"), "{why}");
    assert_eq!(floor_of(&older).await, None);
    let same = store();
    lease_of(&same, "a", "t/default", "0.20.0", "released").await;
    node_at("a", "0.20.2", &same).identity().await.unwrap();
    assert_eq!(floor_of(&same).await, Some(v(0, 20)));
}
