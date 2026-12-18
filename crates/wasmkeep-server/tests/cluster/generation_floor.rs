//! The generation floor of an app (ADR 0045, as built in 0.11): a node no
//! longer reads or writes per-actor markers under `leases/`. It seeds an
//! actor's first ownership record from its keys and the app's generation
//! floor, gives an app that holds nothing `markers none` at start, and,
//! from 0.11, refuses at start an app whose floor does not say `markers
//! none`, naming `wasmkeep cluster markers clean`.
//!
//! Every request a node sends is logged by method and key (listings by
//! their prefix, deletes by key), and the proof that a node of 0.11 sends
//! none under `leases/` is a count of them.
//!
//! The workspace version may still be 0.10: the nodes are configured to
//! announce 0.11.0, as the upgrade tests configure theirs.

use std::ops::Range;
use std::sync::Mutex;

use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::generation_floor::{self as gf, GenerationFloor, Markers};
use wasmkeep_cluster::object_store::ObjectStoreBucket;

use super::*;

/// Every request a node sends, as `(method, key or prefix)`.
#[derive(Debug, Default)]
pub(super) struct Counted(Mutex<Vec<(&'static str, String)>>);

impl Counted {
    fn note(&self, method: &'static str, key: &str) {
        self.0.lock().unwrap().push((method, key.to_owned()));
    }

    /// Clears the log and gives what it held.
    pub(super) fn take(&self) -> Vec<(&'static str, String)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    /// The requests under any app's `leases/`: a key or a listing's prefix
    /// with that folder.
    fn under_leases(seen: &[(&'static str, String)]) -> Vec<String> {
        seen.iter()
            .filter(|(_, k)| k.split('/').any(|segment| segment == "leases"))
            .map(|(m, k)| format!("{m} {k}"))
            .collect()
    }

    /// The requests for the generation floor, and the listings of the
    /// app's state as a whole (the emptiness check), as `METHOD what`.
    fn floor_requests(seen: &[(&'static str, String)]) -> Vec<String> {
        let mut out: Vec<String> = seen
            .iter()
            .filter_map(|(m, k)| {
                if k.ends_with("/generation-floor") {
                    Some(format!("{m} generation-floor"))
                } else if k.starts_with("state/") && k.split('/').count() == 3 {
                    Some(format!("{m} state"))
                } else {
                    None
                }
            })
            .collect();
        out.sort();
        out
    }
}

#[derive(Debug)]
struct Counting {
    inner: Arc<dyn ObjectStore>,
    log: Arc<Counted>,
    /// GETs of a generation floor answered "not found" while above 0: a
    /// read that lags another node's create.
    hide_floor: Arc<std::sync::atomic::AtomicUsize>,
}

impl std::fmt::Display for Counting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counting({})", self.inner)
    }
}

fn prefix_of(prefix: Option<&StorePath>) -> String {
    prefix.map_or_else(String::new, |p| p.as_ref().to_owned())
}

#[async_trait::async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.log.note("PUT", location.as_ref());
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.log.note("MULTIPART", location.as_ref());
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let method = if options.head { "HEAD" } else { "GET" };
        self.log.note(method, location.as_ref());
        let hidden = location.as_ref().ends_with("/generation-floor")
            && self
                .hide_floor
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok();
        if hidden {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "hidden".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.log.note("RANGES", location.as_ref());
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        let log = Arc::clone(&self.log);
        self.inner
            .delete_stream(Box::pin(locations.inspect(move |l| {
                if let Ok(l) = l {
                    log.note("DELETE", l.as_ref());
                }
            })))
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.log.note("LIST", &prefix_of(prefix));
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.log.note("LIST", &prefix_of(prefix));
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.log.note("LIST", &prefix_of(prefix));
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.log.note("COPY", from.as_ref());
        self.log.note("COPY", to.as_ref());
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.log.note("RENAME", from.as_ref());
        self.log.note("RENAME", to.as_ref());
        self.inner.rename_opts(from, to, options).await
    }
}

const TEN: Minor = Minor {
    major: 0,
    minor: 10,
};
const ELEVEN: &str = "0.11.0";

async fn body(store: &Arc<dyn ObjectStore>, key: &str) -> Option<String> {
    match store.get(&StorePath::from(key)).await {
        Ok(got) => Some(String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

fn marker_key(name: &str) -> String {
    test_key(Family::Leases, &format!("t/{name}"))
}

fn generation_floor_key() -> String {
    gf::key(&StateRoot::new("", "default", "default"))
}

/// A store over `shared` whose GETs of a generation floor answer "not
/// found" while the counter it gives is above 0, one per GET.
pub(super) fn floor_hiding(
    shared: &Arc<dyn ObjectStore>,
) -> (Arc<dyn ObjectStore>, Arc<std::sync::atomic::AtomicUsize>) {
    let hide = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(Counting {
        inner: Arc::clone(shared),
        log: Arc::default(),
        hide_floor: Arc::clone(&hide),
    });
    (store, hide)
}

pub(super) fn counting(shared: &Arc<dyn ObjectStore>) -> (Arc<dyn ObjectStore>, Arc<Counted>) {
    let log = Arc::new(Counted::default());
    let store: Arc<dyn ObjectStore> = Arc::new(Counting {
        inner: Arc::clone(shared),
        log: Arc::clone(&log),
        hide_floor: Arc::default(),
    });
    (store, log)
}

async fn node_of(id: &str, dir: &Path, store: &Arc<dyn ObjectStore>, version: &str) -> Node {
    let version = version.to_owned();
    node_configured(
        id,
        dir,
        store,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().version = Some(version),
    )
    .await
}

/// The exit criterion: a node of 0.11 sends no request under `leases/`,
/// counted over every request it makes, through its start on a fresh app,
/// first acquisitions, a takeover by a second node, an actor's durable
/// delete and its recreate, an announcement in `control/changed`, and a
/// restart. A marker left under `leases/` after `markers none` is neither
/// read nor removed. The generation floor is created once, at the first
/// start (the app held nothing: one listing of its state, sent only while
/// the floor is absent), and each first acquisition reads it once.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_of_0_11_sends_no_request_under_leases() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (store_a, log_a) = counting(&shared);
    let (store_b, log_b) = counting(&shared);
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_of("a", da.path(), &store_a, ELEVEN).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let start = log_a.take();
    assert_eq!(
        Counted::floor_requests(&start),
        ["GET generation-floor", "LIST state", "LIST state"],
        "the app holds nothing: no floor written at start (one listing of the state is the \
         upgrade floor's birth check, the other this one)"
    );
    assert_eq!(body(&shared, &generation_floor_key()).await, None);
    let mut all = start;

    // The first acquisition gives the app its floor, once, with the
    // node's lease valid: the floor's GET, the state's listing (one key at
    // most, not under `leases/`), the create. Then the floor's GET alone.
    for (name, want) in [
        (
            "x",
            &["GET generation-floor", "LIST state", "PUT generation-floor"][..],
        ),
        ("y", &["GET generation-floor"][..]),
    ] {
        let r = send(a.addr, "POST", &format!("/actor/t/{name}/durable"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        let seen = log_a.take();
        assert_eq!(
            Counted::floor_requests(&seen),
            want,
            "{name}'s first acquisition"
        );
        all.extend(seen);
    }
    assert_eq!(
        body(&shared, &generation_floor_key()).await.as_deref(),
        Some("wasmkeep-generation-floor 1\n0\nmarkers none\n")
    );

    // A leftover marker (written before `none` by an acquisition that read
    // the upgrade floor just before a finalize): readers ignore it.
    shared
        .put(
            &StorePath::from(marker_key("x")),
            b"wasmkeep-lease 2\n0\n".to_vec().into(),
        )
        .await
        .unwrap();

    // A second node: the floor exists, so no listing of the state.
    let b = node_of("b", db.path(), &store_b, ELEVEN).await;
    b.service.node_id_checked().await.unwrap();
    settle().await;
    let seen = log_b.take();
    assert_eq!(Counted::floor_requests(&seen), ["GET generation-floor"]);
    all.extend(seen);

    // An announcement (a drain's, say): nothing read for the floor.
    let bucket = ObjectStoreBucket::new(Arc::clone(&shared), "");
    wasmkeep_cluster::control::announce(&bucket, "a drain, say")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    for log in [&log_a, &log_b] {
        let seen = log.take();
        assert!(Counted::floor_requests(&seen).is_empty(), "{seen:?}");
        all.extend(seen);
    }

    // The durable delete of y, then y again: a record exists, so no seed.
    let r = send(a.addr, "POST", "/actor/t/y/delete-durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // The delete answers before its ownership is released in the
    // background: until then the actor's next start is refused with a
    // retry.
    let r = send_runnable(a.addr, "POST", "/actor/t/y/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);

    // A takes over: a stops, b acquires its actors from their records.
    stop_listening(a).await;
    all.extend(log_a.take());
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(b.addr, "/actor/t/x/durable").await;
        if r.status == 200 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // A restart of a on its data directory.
    let a = node_of("a", da.path(), &store_a, ELEVEN).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/z/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    all.extend(log_a.take());
    all.extend(log_b.take());

    assert!(all.len() > 50, "the log holds every request: {}", all.len());
    assert_eq!(
        Counted::under_leases(&all),
        Vec::<String>::new(),
        "no request under leases/ out of {}",
        all.len()
    );
    assert_eq!(
        body(&shared, &marker_key("x")).await.as_deref(),
        Some("wasmkeep-lease 2\n0\n"),
        "the leftover marker is left as it was"
    );
    assert_eq!(body(&shared, &marker_key("y")).await, None);
}

/// ADR 0045, section 6, as built: a node of 0.11 refuses at start an app
/// whose generation floor does not say `markers none` (absent, with state;
/// or `markers kept`), names `wasmkeep cluster markers clean` and the
/// release that still has it (0.14; removed in 0.15), writes no lease and
/// cleans nothing. Once the cleanup (as 0.14 runs it) folds the only
/// carrier of a seed and writes `none`, the node starts, and the actor's
/// first record goes above the removed marker's number.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_of_0_11_refuses_an_app_whose_markers_are_not_cleaned() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // An app finalized at 0.10 that ran: a record, and a restore's marker
    // (no history, no record) that is the only carrier of its seed.
    shared
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(TEN).into(),
        )
        .await
        .unwrap();
    shared
        .put(
            &StorePath::from(test_key(Family::Owners, "t/ran")),
            b"wasmkeep-owner 1\n- -\n3\n".to_vec().into(),
        )
        .await
        .unwrap();
    shared
        .put(
            &StorePath::from(marker_key("restored")),
            b"wasmkeep-lease 2\n41\n".to_vec().into(),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for kept in [false, true] {
        if kept {
            gf::raise(
                &ObjectStoreBucket::new(Arc::clone(&shared), ""),
                &generation_floor_key(),
                GenerationFloor {
                    generation: 7,
                    markers: Markers::Kept,
                },
            )
            .await
            .unwrap();
        }
        let a = node_of("a", dir.path(), &shared, ELEVEN).await;
        let why = a.service.node_id_checked().await.unwrap_err();
        assert!(
            why.contains("does not say `markers none`")
                && why.contains("wasmkeep cluster markers clean")
                && why.contains("--app default/default")
                && why.contains("with a `wasmkeep` of 0.14")
                && why.contains("removed in 0.15")
                && why.contains("Nothing was cleaned"),
            "{why}"
        );
        assert!(
            matches!(
                shared.head(&"nodes/a".into()).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "no lease written"
        );
        assert!(
            body(&shared, &marker_key("restored")).await.is_some(),
            "nothing cleaned at start"
        );
        drop(a);
    }

    // The cleanup, as a `wasmkeep` of 0.14 runs it (this version has
    // none): the marker is folded into the floor, deleted, then `none`.
    let bucket = ObjectStoreBucket::new(Arc::clone(&shared), "");
    gf::raise(
        &bucket,
        &generation_floor_key(),
        GenerationFloor {
            generation: 41,
            markers: Markers::Kept,
        },
    )
    .await
    .unwrap();
    shared
        .delete(&StorePath::from(marker_key("restored")))
        .await
        .unwrap();
    gf::raise(&bucket, &generation_floor_key(), gf::EMPTY)
        .await
        .unwrap();
    let a = node_of("a", dir.path(), &shared, ELEVEN).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/restored/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        owner_record(&shared, "restored").await.unwrap().1,
        42,
        "above the removed marker's 41"
    );
}

/// Below the upgrade floor 0.10 the generation floor cannot be written
/// (its gate): a node starts on an app that holds nothing (its files
/// left out), and each first acquisition fails, writing nothing, until
/// the upgrade to 0.10 is finalized; then the floor is created and the
/// actor acquired.
#[tokio::test(flavor = "multi_thread")]
async fn below_the_floor_0_10_an_empty_app_gets_no_floor_until_the_finalize() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shared
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(Minor { major: 0, minor: 9 }).into(),
        )
        .await
        .unwrap();
    // A front's file: not state a marker accompanies.
    shared
        .put(
            &"state/default/default/blobs/f/x".into(),
            b"file".to_vec().into(),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let a = node_of("a", dir.path(), &shared, ELEVEN).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    assert_eq!(body(&shared, &generation_floor_key()).await, None);
    assert_eq!(owner_record(&shared, "x").await, None);
    floor::raise(
        &ObjectStoreBucket::new(Arc::clone(&shared), ""),
        "formats/default/default/floor",
        TEN,
    )
    .await
    .unwrap();
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        body(&shared, &generation_floor_key()).await.as_deref(),
        Some("wasmkeep-generation-floor 1\n0\nmarkers none\n")
    );
}

/// ADR 0045, section 1: an unreadable generation floor refuses a node at
/// start, naming the key, whatever version it reports, and writes
/// nothing; once the floor is rewritten, a node starts and acquires above
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_generation_floor_refuses_a_node_whatever_it_reports() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shared
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(TEN).into(),
        )
        .await
        .unwrap();
    shared
        .put(
            &StorePath::from(generation_floor_key()),
            b"junk".to_vec().into(),
        )
        .await
        .unwrap();
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    for (dir, version) in dirs.iter().zip([ELEVEN, "0.10.0"]) {
        let refused = node_of("n", dir.path(), &shared, version).await;
        let why = refused.service.node_id_checked().await.unwrap_err();
        assert!(
            why.contains(&generation_floor_key()) && why.contains("unreadable"),
            "{version}: {why}"
        );
        drop(refused);
    }
    shared
        .put(
            &StorePath::from(generation_floor_key()),
            GenerationFloor {
                generation: 5,
                markers: Markers::None,
            }
            .encode()
            .into(),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let a = node_of("a", dir.path(), &shared, "0.10.0").await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(owner_record(&shared, "x").await.unwrap().1, 6);
    assert_eq!(body(&shared, &marker_key("x")).await, None);
}

/// Review of the 0.11 path, M2: an app whose whole-app restore is under
/// way (`restoring`), below or at the upgrade floor 0.10 with nothing
/// under its state (the restore cleared it): a starting node gives it no
/// generation floor, at start or later, so the markers the restore may
/// write are never shadowed by `markers none`.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_gives_an_app_being_restored_no_generation_floor() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shared
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(TEN).into(),
        )
        .await
        .unwrap();
    shared
        .put(
            &"apps/default/default/restoring".into(),
            b"fence".to_vec().into(),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let a = node_of("a", dir.path(), &shared, ELEVEN).await;
    if let Err(why) = a.service.node_id_checked().await {
        assert!(!why.contains("markers clean"), "{why}");
    }
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    assert_eq!(body(&shared, &generation_floor_key()).await, None);
    assert_eq!(owner_record(&shared, "x").await, None);
}

/// An app deployed and never served (its upgrade floor at 0.10, nothing
/// under its state): two nodes of 0.11 starting at once both start, and
/// their first acquisitions at once give it one floor, `markers none`.
#[tokio::test(flavor = "multi_thread")]
async fn two_nodes_of_0_11_start_on_an_app_deployed_and_never_served() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shared
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(TEN).into(),
        )
        .await
        .unwrap();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = tokio::join!(
        node_of("a", da.path(), &shared, ELEVEN),
        node_of("b", db.path(), &shared, ELEVEN)
    );
    let (ra, rb) = tokio::join!(a.service.node_id_checked(), b.service.node_id_checked());
    ra.unwrap();
    rb.unwrap();
    settle().await;
    let (r1, r2) = tokio::join!(
        send(a.addr, "POST", "/actor/t/x/durable", ""),
        send(b.addr, "POST", "/actor/t/y/durable", "")
    );
    assert_eq!(
        (r1.status, r2.status),
        (200, 200),
        "{} {}",
        r1.body,
        r2.body
    );
    assert_eq!(
        body(&shared, &generation_floor_key()).await.as_deref(),
        Some("wasmkeep-generation-floor 1\n0\nmarkers none\n")
    );
}

/// A deleted app that holds nothing (its tombstone, its upgrade floor
/// left under `formats/`): a starting node writes nothing under its state,
/// so `deploy --recreate` still finds the prefixes empty, and it is not
/// told to clean markers.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_starting_into_a_deleted_app_writes_no_generation_floor() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    shared
        .put(
            &"formats/default/default/floor".into(),
            floor::encode(TEN).into(),
        )
        .await
        .unwrap();
    shared
        .put(
            &"apps/default/default/deleted".into(),
            b"wasmkeep-app-deleted 1\nby x\nat 1\nid 1\n"
                .to_vec()
                .into(),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let a = node_of("a", dir.path(), &shared, ELEVEN).await;
    if let Err(why) = a.service.node_id_checked().await {
        assert!(!why.contains("markers clean"), "{why}");
    }
    settle().await;
    let state: Vec<_> = {
        use futures_util::TryStreamExt as _;
        shared
            .list(Some(&StorePath::from("state/default/default")))
            .try_collect()
            .await
            .unwrap()
    };
    assert!(state.is_empty(), "{state:?}");
}

/// Review of the 0.11 path: two first acquisitions at once on a fresh app.
/// This node reads the floor absent (another node had not created it
/// yet), then finds state under the app (that node's first record): it
/// reads the floor once more and seeds from it, instead of refusing.
#[tokio::test(flavor = "multi_thread")]
async fn state_found_after_an_absent_floor_read_reads_the_floor_again() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let hide = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(Counting {
        inner: Arc::clone(&shared),
        log: Arc::default(),
        hide_floor: Arc::clone(&hide),
    });
    let dir = tempfile::tempdir().unwrap();
    let a = node_of("a", dir.path(), &store, ELEVEN).await;
    a.service.node_id_checked().await.unwrap();
    settle().await;
    // The other node's work: the floor, and its first record.
    markers_cleaned(&shared, "default", "default").await;
    shared
        .put(
            &StorePath::from(test_key(Family::Owners, "t/theirs")),
            b"wasmkeep-owner 1\n- -\n1\n".to_vec().into(),
        )
        .await
        .unwrap();
    // This node's first read of the floor lags the create.
    hide.store(1, std::sync::atomic::Ordering::SeqCst);
    let r = send(a.addr, "POST", "/actor/t/mine/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        hide.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the lag was met"
    );
    assert_eq!(owner_record(&shared, "mine").await.unwrap().1, 1);
}
