//! The upgrade of WasmKeep itself, one node at a time (ADR 0043): a node
//! of an older version holds back the finalize and a deploy that needs a
//! capability word it lacks; once it stopped, both are accepted, and no
//! node of an older version starts again.
//!
//! Versions are taken from this build (N, N-1, N+2), so the test follows
//! the workspace version.

use object_store::ObjectStoreExt as _;
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::upgrade::{self, Finalize, FinalizeRefusal, State};
use wasmkeep_server::apps::{Changes, DeployError, Writes};

use super::*;

/// Live as the CLI counts it: the default timings.
pub(super) fn horizon() -> u64 {
    wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &LeaseConfig::default_safe(),
    )
}

/// The node lease of `id` for `default/default`, written directly: a node
/// of `version` that announces `words`, in `state` (`live` or `released`).
/// A live one is dated ahead, so it stays live for the whole test.
pub(super) async fn lease_of(
    store: &Arc<dyn ObjectStore>,
    id: &str,
    version: &str,
    state: &str,
    words: &str,
) {
    let at = now_ms() + if state == "live" { 60_000 } else { 0 };
    let body = format!(
        "wasmkeep-node 3\n{state} beef\n{at}\n{id}\nhttp://127.0.0.1:9\n{version}\ndefault/default\n\n\nserving\n\n{words}\n"
    );
    store
        .put(
            &format!("nodes/{id}").as_str().into(),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
}

async fn floor_record(store: &Arc<dyn ObjectStore>) -> Option<Vec<u8>> {
    match store.get(&"formats/default/default/floor".into()).await {
        Ok(got) => Some(got.bytes().await.unwrap().to_vec()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

/// A version with a batched class: manifest format 5, which needs the
/// word `flush` on every live node of the app.
fn batched() -> Changes {
    Changes {
        classes: Some(vec![("c".to_owned(), counter_wasm().to_vec())]),
        writes: vec![("c".into(), Writes::Batched)],
        ..Changes::default()
    }
}

/// Several minor versions in one step (section 3): every node of the oldest version stops, and
/// the app starts on this one over the floor as it was left. While one of the older nodes
/// still serves, a new one writes no lease. What the older ones wrote is read, both new nodes
/// serve once they raised the floor to the version before theirs, and one finalize does the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_app_goes_from_the_oldest_version_to_this_one_in_one_step() {
    let oldest = floor::OLDEST;
    let this = (upgrade::this_minor().unwrap()).max(oldest.next().next());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let start = async |id: &str, dir: &Path, version: String| {
        node_configured(
            id,
            dir,
            &store,
            Duration::from_secs(60),
            &["counter"],
            counter_wasm(),
            Duration::from_secs(30),
            "",
            |config| config.cluster.as_mut().unwrap().version = Some(version),
        )
        .await
    };
    let count = async |node: &Node, actor: &str| {
        let r = send(node.addr, "POST", &format!("/actor/counter/{actor}"), "").await;
        (r.status, r.body.trim().to_owned())
    };
    let dirs = [(); 4].map(|()| tempfile::tempdir().unwrap());
    let old_a = start("a", dirs[0].path(), format!("{oldest}.0")).await;
    old_a.service.node_id_checked().await.unwrap();
    let old_b = start("b", dirs[1].path(), format!("{oldest}.0")).await;
    old_b.service.node_id_checked().await.unwrap();
    settle().await;
    assert_eq!(floor_record(&store).await, Some(floor::encode(oldest)));
    assert_eq!(count(&old_a, "x").await, (200, "1".to_owned()));
    assert_eq!(count(&old_b, "y").await, (200, "1".to_owned()));

    old_a.service.shutdown(Duration::from_secs(2)).await;
    stop_listening(old_a).await;
    let early = start("c", dirs[2].path(), format!("{this}.0")).await;
    let why = early.service.node_id_checked().await.unwrap_err();
    assert!(why.contains("node `b` runs"), "{why}");
    assert!(store.head(&"nodes/c".into()).await.is_err(), "no lease");
    old_b.service.shutdown(Duration::from_secs(2)).await;
    stop_listening(old_b).await;

    let (a, b) = tokio::join!(
        start("a", dirs[0].path(), format!("{this}.0")),
        start("b", dirs[1].path(), format!("{this}.0"))
    );
    a.service.node_id_checked().await.unwrap();
    b.service.node_id_checked().await.unwrap();
    settle().await;
    assert_eq!(count(&b, "x").await, (200, "2".to_owned()));
    assert_eq!(count(&a, "y").await, (200, "2".to_owned()));
    // They raised the floor to the version before theirs: the oldest does not come back, and
    // that one does.
    let before = this.previous().unwrap();
    assert_eq!(floor_record(&store).await, Some(floor::encode(before)));
    let back = start("c", dirs[2].path(), format!("{oldest}.0")).await;
    let why = back.service.node_id_checked().await.unwrap_err();
    assert!(why.contains("older than the floor"), "{why}");
    let back = start("d", dirs[3].path(), format!("{before}.0")).await;
    back.service.node_id_checked().await.unwrap();
    assert_eq!(count(&back, "x").await, (200, "3".to_owned()));
    back.service.shutdown(Duration::from_secs(2)).await;
    stop_listening(back).await;
    let bucket = ObjectStoreBucket::new(Arc::clone(&store), "");
    assert_eq!(
        upgrade::finalize_write(&bucket, "default", "default", this, now_ms(), horizon()).await,
        Ok(Finalize::Raise(Some(before), this))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_older_node_holds_back_the_finalize_and_a_gated_deploy() {
    // This build's version, or the first with an older one that it takes an
    // app over from.
    let this = upgrade::this_minor().unwrap().max(floor::OLDEST.next());
    let before = this.previous().unwrap();
    let previous = format!("{before}.0");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The app as the upgrade before this one left it: finalized at the
    // previous minor version.
    store
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(before).into(),
        )
        .await
        .unwrap();
    let bucket = ObjectStoreBucket::new(Arc::clone(&store), "");
    let app = AppRef::new(Arc::clone(&store), "", "default", "default").as_version(this);
    let rt = deploy_runtime();
    let status = async || {
        upgrade::read_status(&bucket, "default", "default", now_ms(), horizon())
            .await
            .unwrap()
    };
    let finalize = async || {
        upgrade::finalize_write(&bucket, "default", "default", this, now_ms(), horizon()).await
    };
    let confirm = async || {
        upgrade::finalize_confirm(&bucket, "default", "default", this, now_ms(), horizon())
            .await
            .unwrap()
    };

    // A node of the previous minor version, without `flush`, and a node
    // of this build beside it: the versions are next to each other, so
    // the new node starts.
    lease_of(&store, "old", &previous, "live", "take front ends").await;
    let dir = tempfile::tempdir().unwrap();
    let a = node_configured(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(60),
        &["counter"],
        counter_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().version = Some(format!("{this}.0")),
    )
    .await;
    a.service.node_id_checked().await.unwrap();
    assert_eq!(floor_record(&store).await, Some(floor::encode(before)));
    let seen = status().await;
    assert_eq!(seen.state, State::Mixed, "{}", seen.detail);
    assert_eq!(seen.blocks, ["old"]);
    let versions: Vec<(&str, bool)> = seen
        .nodes
        .iter()
        .map(|n| (n.id.as_str(), n.minor == Some(this)))
        .collect();
    assert_eq!(versions, [("a", true), ("old", false)]);

    // The finalize is refused, naming the older node; nothing is written.
    let refused = finalize().await.unwrap_err();
    assert_eq!(
        refused,
        FinalizeRefusal::OlderLive {
            target: this,
            nodes: format!("old ({previous})"),
        }
    );
    assert_eq!(floor_record(&store).await, Some(floor::encode(before)));
    // The older node stops: the finalize is accepted and writes the
    // floor, exactly as 0.8.1 reads it.
    lease_of(&store, "old", &previous, "released", "take front ends").await;
    assert_eq!(finalize().await, Ok(Finalize::Raise(Some(before), this)));
    assert_eq!(floor_record(&store).await, Some(floor::encode(this)));
    let listed = confirm().await;
    assert!(listed.late.is_empty(), "{:?}", listed.late);
    let stopped: Vec<&str> = listed.stopped_older.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(stopped, ["old"], "named, and not an error");
    assert_eq!(status().await.state, State::OneVersion);
    assert_eq!(finalize().await, Ok(Finalize::Already(this)));

    // An older node that was starting while the floor was written and
    // read it before the write (its lease written directly: section 8,
    // phase 5): the second listing reports it, and the floor stays.
    lease_of(&store, "late", &previous, "live", "take front ends").await;
    let listed = confirm().await;
    let late: Vec<&str> = listed.late.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(late, ["late"]);
    assert_eq!(status().await.state, State::BelowFloor);
    assert_eq!(floor_record(&store).await, Some(floor::encode(this)));
    // Stopped: no more to say, and a deploy is accepted.
    lease_of(&store, "late", &previous, "released", "take front ends").await;
    assert!(confirm().await.late.is_empty());
    let done = app.deploy_changes(&rt, batched()).await.unwrap();
    assert_eq!(
        app.manifest(&done.current.version)
            .await
            .unwrap()
            .format_number(),
        5
    );

    // A node of the previous version that starts now stops at the floor,
    // before any lease write.
    let old_dir = tempfile::tempdir().unwrap();
    let b = node_configured(
        "b",
        old_dir.path(),
        &store,
        Duration::from_secs(60),
        &["counter"],
        counter_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().version = Some(previous.clone()),
    )
    .await;
    let why = b.service.node_id_checked().await.unwrap_err();
    assert!(
        why.contains(&format!("finalized at {this}")) && why.contains("older than the floor"),
        "{why}"
    );
    assert!(
        matches!(
            store.head(&"nodes/b".into()).await,
            Err(object_store::Error::NotFound { .. })
        ),
        "no lease written"
    );

    // A node two minor versions ahead refuses to start beside this one,
    // naming it and its version.
    let far = format!(
        "{}.0",
        wasmkeep_cluster::app_format::floor::Minor {
            minor: this.minor + 2,
            ..this
        }
    );
    let far_dir = tempfile::tempdir().unwrap();
    let c = node_configured(
        "c",
        far_dir.path(),
        &store,
        Duration::from_secs(60),
        &["counter"],
        counter_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().version = Some(far.clone()),
    )
    .await;
    let why = c.service.node_id_checked().await.unwrap_err();
    assert!(
        why.contains("node `a` runs") && why.contains("Upgrade one minor version at a time"),
        "{why}"
    );
    assert!(
        matches!(
            store.head(&"nodes/c".into()).await,
            Err(object_store::Error::NotFound { .. })
        ),
        "no lease written"
    );
    // The node that was there keeps serving.
    assert_eq!(
        send(a.addr, "POST", "/actor/counter/x", "").await.status,
        200
    );
}

/// A bucket that, when the floor of `default/default` is created, first
/// lets a node of an older version land its lease: the node that started
/// between the listing and the create of a born-finalized app.
#[derive(Debug)]
struct LateStarter {
    inner: Arc<dyn ObjectStore>,
    lease: Vec<u8>,
}

impl std::fmt::Display for LateStarter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LateStarter({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for LateStarter {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if p.as_ref() == "formats/default/default/floor" {
            self.inner
                .put(&"nodes/late".into(), self.lease.clone().into())
                .await?;
        }
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

/// ADR 0043, section 3: the writer of a fresh app's floor lists the nodes
/// again after the create, as `finalize` does. A node of an older version
/// whose lease landed between the listing and the create never saw the
/// floor: the first deploy fails naming it (the floor stays, nothing of
/// the app is written), and a node that created the floor does not start
/// beside it.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_node_starting_while_a_fresh_apps_floor_is_created_is_reported() {
    let previous = format!("{}.0", upgrade::this_minor().unwrap().previous().unwrap());
    let lease = format!(
        "wasmkeep-node 3\nlive beef\n{}\nlate\nhttp://127.0.0.1:9\n{previous}\ndefault/default\n\n\nserving\n\ntake front\n",
        now_ms() + 60_000
    )
    .into_bytes();
    let late_store = || -> (Arc<dyn ObjectStore>, Arc<dyn ObjectStore>) {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let outer: Arc<dyn ObjectStore> = Arc::new(LateStarter {
            inner: Arc::clone(&inner),
            lease: lease.clone(),
        });
        (inner, outer)
    };

    // The first deploy of the app.
    let (inner, outer) = late_store();
    let app = AppRef::new(Arc::clone(&outer), "", "default", "default");
    let e = app
        .deploy_changes(
            &deploy_runtime(),
            Changes {
                classes: Some(vec![("c".to_owned(), counter_wasm().to_vec())]),
                ..Changes::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&e, DeployError::Refused(why)
            if why.contains(&format!("late ({previous})")) && why.contains("started meanwhile")),
        "{e}"
    );
    assert!(floor_record(&inner).await.is_some(), "the floor stays");
    assert!(app.current().await.unwrap().is_none(), "nothing deployed");

    // The first node of an app served without a deploy.
    let (inner, outer) = late_store();
    let dir = tempfile::tempdir().unwrap();
    let a = node("a", dir.path(), &outer, Duration::from_secs(60)).await;
    let why = a.service.node_id_checked().await.unwrap_err();
    assert!(
        why.contains(&format!("late ({previous})")) && why.contains("started meanwhile"),
        "{why}"
    );
    assert!(floor_record(&inner).await.is_some(), "the floor stays");
    assert!(
        matches!(
            inner.head(&"nodes/a".into()).await,
            Err(object_store::Error::NotFound { .. })
        ),
        "no lease written"
    );
}

/// `wasmkeep cluster forget` after the finalize (ADR 0043): a released
/// node lease is replaced with the command's mark by a write conditioned
/// on the lease as checked, and the mark is then deleted. Here the node
/// starts again while the command is half-way, the mark written and not
/// yet deleted. Before the mark, its first lease write landed over the
/// released lease and the command's delete removed it. Now the node
/// waits, writes nothing over the mark, and creates its lease once the
/// mark is gone; meanwhile the mark is no node to the others. And a
/// command that checked the lease before the node started removes
/// nothing once the node wrote its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_forgotten_after_the_finalize_starts_again_with_its_lease() {
    use wasmkeep_cluster::lease::Bucket as _;
    use wasmkeep_cluster::node_lease::{
        Forgot, encode_forgotten, forget_finish, forget_released, forgotten,
    };
    let minor = upgrade::this_minor().unwrap();
    let version = format!("{minor}.0");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let bucket = ObjectStoreBucket::new(Arc::clone(&store), "");
    let start = async |id: &str, dir: &Path| {
        let version = version.clone();
        node_configured(
            id,
            dir,
            &store,
            Duration::from_secs(60),
            &["counter"],
            counter_wasm(),
            Duration::from_secs(30),
            "",
            |config| config.cluster.as_mut().unwrap().version = Some(version),
        )
        .await
    };
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    // The first node of a fresh app creates its floor at its own version.
    let a = start("a", da.path()).await;
    a.service.node_id_checked().await.unwrap();
    assert_eq!(floor_record(&store).await, Some(floor::encode(minor)));
    let b = start("b", db.path()).await;
    b.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    settle().await;

    // `a` stops cleanly: its lease is released.
    a.service.shutdown(Duration::from_secs(2)).await;
    stop_listening(a).await;
    let (released, checked) = bucket.get("nodes/a").await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&released).contains("\nreleased "));

    // The command's first request: the mark, over the lease as checked.
    let mark = encode_forgotten(now_ms());
    bucket
        .replace("nodes/a", mark.clone(), &checked)
        .await
        .unwrap();
    // `a` starts again before the command's delete, which comes past its
    // start check's own wait (1.2 s in these timings).
    let half_way = async {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        // It wrote nothing over the mark.
        let (body, _) = bucket.get("nodes/a").await.unwrap().unwrap();
        assert_eq!(body, mark, "{}", String::from_utf8_lossy(&body));
        // To the others the mark is no node, and nothing unreadable: the
        // app's state is one live node on one version, and `b` serves.
        let status = upgrade::read_status(&bucket, "default", "default", now_ms(), horizon())
            .await
            .unwrap();
        let ids: Vec<&str> = status.nodes.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, ["b"]);
        assert_eq!(status.state, State::OneVersion, "{}", status.detail);
        let listed = upgrade::list_nodes(&bucket).await.unwrap();
        assert!(listed.unread.is_empty(), "{:?}", listed.unread);
        assert!(!listed.registered("default/default", "b"));
        let r = send(b.addr, "POST", "/actor/counter/bob", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"));
        // The command's second request. The node then checks its id
        // again, over no object, and creates its lease.
        assert_eq!(
            forget_finish(&bucket, "nodes/a", std::future::pending()).await,
            Ok(Forgot::Removed)
        );
        std::time::Instant::now()
    };
    let (again, deleted) = tokio::join!(start("a", da.path()), half_way);
    // The whole check ran again, over no object, for the longer wait of
    // a start that met a removal (2.5 s in these timings).
    assert!(
        deleted.elapsed() >= Duration::from_millis(2_400),
        "the whole check ran again: {:?}",
        deleted.elapsed()
    );
    again.service.node_id_checked().await.unwrap();
    let (live, _) = bucket.get("nodes/a").await.unwrap().unwrap();
    assert!(forgotten(&live).is_none());
    assert!(
        String::from_utf8_lossy(&live).starts_with("wasmkeep-node 3\nlive "),
        "{}",
        String::from_utf8_lossy(&live)
    );
    settle().await;
    let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));

    // A command that checked the released lease before the node started,
    // and writes after: its condition fails, and the node keeps the lease
    // it wrote. (A delete without a condition removed it.)
    assert_eq!(
        forget_released(
            &bucket,
            "nodes/a",
            &checked,
            now_ms(),
            std::future::pending()
        )
        .await,
        Ok(Forgot::Changed)
    );
    assert_eq!(
        forget_finish(&bucket, "nodes/a", std::future::pending()).await,
        Ok(Forgot::Changed)
    );
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let (still, _) = bucket.get("nodes/a").await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&still).starts_with("wasmkeep-node 3\nlive "));
    let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"));
}

/// The live nodes remove released node leases themselves (ADR 0020,
/// amendment of 2026-11-27), through the mark of `cluster forget`, once
/// the app is finalized at 0.9: `a` stops cleanly, and `b`, now the app's
/// lowest-id live node, removes its lease once it is older than the
/// removal period (here the least, the window of `cluster forget`). A
/// mark a removal left behind (its remover stopped between its two
/// requests) is deleted once it is old enough. `a` then starts again
/// under its id, over no object, and keeps its new lease: a live lease is
/// never removed.
#[tokio::test(flavor = "multi_thread")]
async fn released_leases_are_removed_by_the_live_nodes_after_the_finalize() {
    use wasmkeep_cluster::control::Keys as _;
    use wasmkeep_cluster::lease::Bucket as _;
    use wasmkeep_cluster::node_lease::encode_forgotten;
    let minor = upgrade::this_minor().unwrap();
    let version = format!("{minor}.0");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let bucket = ObjectStoreBucket::new(Arc::clone(&store), "");
    let start = async |id: &str, dir: &Path| {
        let version = version.clone();
        node_configured(
            id,
            dir,
            &store,
            Duration::from_secs(60),
            &["counter"],
            counter_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                let cluster = config.cluster.as_mut().unwrap();
                cluster.version = Some(version);
                cluster.lease_removal = Some(Duration::from_millis(1));
                cluster.lease_removal_every = Some(Duration::from_millis(200));
            },
        )
        .await
    };
    let gone_within = async |key: &str, limit: Duration| {
        let until = std::time::Instant::now() + limit;
        while bucket.get(key).await.unwrap().is_some() {
            assert!(std::time::Instant::now() < until, "{key} still there");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = start("a", da.path()).await;
    a.service.node_id_checked().await.unwrap();
    let b = start("b", db.path()).await;
    b.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    a.service.shutdown(Duration::from_secs(2)).await;
    stop_listening(a).await;
    let (released, _) = bucket.get("nodes/a").await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&released).contains("\nreleased "));
    // The mark of a removal that stopped half-way, under another id.
    bucket
        .put_body("nodes/c", encode_forgotten(now_ms() - 5_000))
        .await
        .unwrap();
    gone_within("nodes/a", Duration::from_secs(15)).await;
    gone_within("nodes/c", Duration::from_secs(15)).await;
    let r = send(b.addr, "POST", "/actor/counter/bob", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));

    // `a` starts again over no object, and serves its actor.
    let again = start("a", da.path()).await;
    again.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    // Past several rounds and the period: its live lease stays.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (live, _) = bucket.get("nodes/a").await.unwrap().unwrap();
    assert!(
        String::from_utf8_lossy(&live).starts_with("wasmkeep-node 3\nlive "),
        "{}",
        String::from_utf8_lossy(&live)
    );
    let r = send(again.addr, "POST", "/actor/counter/alice", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"));
}
