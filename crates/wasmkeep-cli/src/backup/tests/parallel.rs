//! A restore with many requests in flight (#934): stopped at every request
//! it makes, the order they land in varied, then resumed, aborted or undone;
//! one of them failing among others; and what bounds them.
use super::super::lanes::{BYTES, Lanes, REQUESTS};
use super::*;
use object_store::memory::InMemory;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use wasmkeep_server::settle::Settle;

/// The requests of one restore, to both of its buckets.
#[derive(Debug)]
pub(super) struct Traffic {
    /// Shuffles the order in which requests in flight at once land.
    seed: u64,
    count: AtomicUsize,
    /// The command dies when it makes this request.
    stop: Option<usize>,
    stopped: tokio::sync::Notify,
    /// This request fails, before it is applied or after (`lost`).
    fail: Option<usize>,
    lost: bool,
    failed: AtomicBool,
    /// Requests that began once one had failed.
    after: AtomicUsize,
    now: AtomicUsize,
    pub(super) peak: AtomicUsize,
}

impl Traffic {
    pub(super) fn new(
        seed: u64,
        stop: Option<usize>,
        fail: Option<usize>,
        lost: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            seed,
            count: AtomicUsize::new(0),
            stop,
            stopped: tokio::sync::Notify::new(),
            fail,
            lost,
            failed: AtomicBool::new(false),
            after: AtomicUsize::new(0),
            now: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }

    async fn wait(&self, n: usize, leg: u64) {
        let hash = digest(format!("{}/{n}/{leg}", self.seed).as_bytes());
        let ms = u64::from_str_radix(&hash[..4], 16).unwrap() % 40;
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    async fn request<T>(
        &self,
        apply: impl Future<Output = object_store::Result<T>>,
    ) -> object_store::Result<T> {
        struct Leave<'a>(&'a AtomicUsize);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        if self.failed.load(Ordering::SeqCst) {
            self.after.fetch_add(1, Ordering::SeqCst);
        }
        let n = self.count.fetch_add(1, Ordering::SeqCst);
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        let _leave = Leave(&self.now);
        if self.stop == Some(n) {
            self.stopped.notify_one();
            std::future::pending::<()>().await;
        }
        let failure = || {
            self.failed.store(true, Ordering::SeqCst);
            Err(object_store::Error::Generic {
                store: "test",
                source: "injected failure".into(),
            })
        };
        self.wait(n, 0).await;
        if self.fail == Some(n) && !self.lost {
            return failure();
        }
        let result = apply.await;
        self.wait(n, 1).await;
        if self.fail == Some(n) {
            return failure();
        }
        result
    }
}

#[derive(Debug)]
struct Busy {
    inner: Store,
    traffic: Arc<Traffic>,
}
impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("busy bucket")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Busy {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.traffic
            .request(self.inner.put_opts(key, payload, opts))
            .await
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.traffic.request(self.inner.get_opts(key, opts)).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        let inner = self.inner.clone();
        let traffic = self.traffic.clone();
        let prefix = prefix.cloned();
        futures_util::stream::once(async move {
            traffic
                .request(async { inner.list(prefix.as_ref()).try_collect::<Vec<_>>().await })
                .await
        })
        .map_ok(|all| futures_util::stream::iter(all.into_iter().map(Ok)))
        .try_flatten()
        .boxed()
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        let inner = self.inner.clone();
        let traffic = self.traffic.clone();
        keys.then(move |key| {
            let (inner, traffic) = (inner.clone(), traffic.clone());
            async move {
                let key = key?;
                traffic.request(inner.delete(&key)).await?;
                Ok(key)
            }
        })
        .boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.traffic
            .request(self.inner.list_with_delimiter(prefix))
            .await
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unreachable!()
    }
}

pub(super) fn segment(txid: u64) -> String {
    segment_key(&Segment {
        id: SegmentId {
            generation: 1,
            txid,
        },
        parent_generation: u64::from(txid > 1),
    })
}
fn snapshot(txid: u64) -> String {
    snapshot_key(SegmentId {
        generation: 1,
        txid,
    })
}

/// Writes the history of the actor `name` up to `head`: every segment, and
/// a snapshot at `base` in place of those below it, if given.
async fn history(
    store: &Store,
    storage: &Storage,
    name: &str,
    base: Option<u64>,
    head: u64,
    alarm: bool,
) {
    let root = format!("state/acme/shop/actors/counter/{name}/");
    let mut db = storage.open("counter", name).unwrap();
    db.exec("CREATE TABLE counts(n INTEGER)", &[]).unwrap();
    db.exec("INSERT INTO counts VALUES(1)", &[]).unwrap();
    if alarm {
        db.set_alarm(123_456).unwrap();
    }
    db.start_capture().unwrap();
    let mut bytes = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    db.take_changes().unwrap();
    for txid in 1..=head {
        if txid > 1 {
            db.exec("UPDATE counts SET n = n + 1", &[]).unwrap();
            let at = i64::try_from(txid).unwrap() * 100;
            let changes = db.take_changes().unwrap().unwrap();
            bytes = changes.to_ltx(txid, txid, at).unwrap();
        }
        if base.is_none_or(|base| txid >= base) {
            put(
                store,
                &format!("{root}{}", segment(txid)),
                bytes.clone(),
                false,
            )
            .await
            .unwrap();
        }
        if base == Some(txid) {
            let whole = db.snapshot().unwrap().to_ltx(1, txid, 100).unwrap();
            put(store, &format!("{root}{}", snapshot(txid)), whole, false)
                .await
                .unwrap();
        }
    }
}

/// A small app with one of each: a snapshot with its boundary and segments,
/// segments alone, actors of one object, alarms, files, assets, secrets.
pub(super) struct App {
    _dir: tempfile::TempDir,
    storage: Storage,
    pub(super) source: Arc<InMemory>,
    pub(super) archive: Arc<InMemory>,
    pub(super) run: String,
}

pub(super) fn dynamic(store: &Arc<InMemory>) -> Store {
    Arc::<InMemory>::clone(store)
}

impl App {
    pub(super) async fn new() -> Self {
        Self::of(Arc::new(InMemory::new()), async |store, storage| {
            history(store, storage, "alice", Some(2), 5, true).await;
            history(store, storage, "bob", None, 4, false).await;
            history(store, storage, "carol", Some(1), 1, true).await;
            history(store, storage, "dave", None, 1, false).await;
        })
        .await
    }

    /// The same app, of what `fill` writes in place of its actors.
    pub(super) async fn of(source: Arc<InMemory>, fill: impl AsyncFn(&Store, &Storage)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::new(
            StorageConfig::new(dir.path()),
            StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "acme".into(),
            },
        );
        let archive = Arc::new(InMemory::new());
        let store = dynamic(&source);
        fill(&store, &storage).await;
        for (path, body) in [
            ("apps/acme/shop/v1/manifest", "wasmkeep-manifest 1\n"),
            ("apps/acme/shop/secrets/current", "0123456789abcdef"),
            ("apps/acme/shop/secrets/0123456789abcdef", "sealed"),
        ] {
            put(&store, path, body.into(), false).await.unwrap();
        }
        set_floor(&store, NINETEEN).await;
        deploy_assets(&store).await;
        for name in ["a", "b", "c"] {
            put_file(
                &store,
                &fresh_epoch(),
                "_front/main/0",
                name,
                name.as_bytes(),
                "text/plain",
            )
            .await;
        }
        let args = Create {
            bucket: "s3://source".into(),
            to: "s3://destination".into(),
            app: Some(("acme".into(), "shop".into())),
            all: false,
            history: History::Head,
            require_continuous: None,
            history_retention_secs: 3600,
            cache: None,
            to_env: None,
            secrets: Default::default(),
            endpoint: None,
        };
        let run = create(&args, &store, "", &dynamic(&archive), "")
            .await
            .unwrap();
        Self {
            _dir: dir,
            storage,
            source,
            archive,
            run,
        }
    }

    /// The live bucket an in-place restore replaces: the source after more
    /// writes, a new actor and an old actor's marker.
    pub(super) async fn moved_on(&self) -> Arc<InMemory> {
        let live = Arc::new(self.source.fork());
        let store = dynamic(&live);
        history(&store, &self.storage, "eve", None, 3, false).await;
        let gone = format!("state/acme/shop/actors/counter/bob/{}", segment(4));
        store.delete(&Key::from(gone)).await.unwrap();
        put(
            &store,
            "state/acme/shop/leases/counter/absent",
            b"wasmkeep-lease 2\n42\n".to_vec(),
            false,
        )
        .await
        .unwrap();
        live
    }

    pub(super) fn args(&self, in_place: bool) -> Restore {
        let mut args = restore_args(&self.run, in_place);
        args.deploy = Some(DeployChoice::Backup);
        args
    }
}

pub(super) async fn restore_now(
    args: &Restore,
    archive: &Store,
    target: &Store,
) -> anyhow::Result<()> {
    restore::execute(args, archive, "", target, "", Duration::ZERO).await
}

/// Runs a restore that dies at request `traffic.stop`; whether it did.
pub(super) async fn killed(
    args: &Restore,
    archive: &Store,
    target: &Store,
    traffic: &Arc<Traffic>,
) -> anyhow::Result<bool> {
    let busy = |inner: &Store| -> Store {
        Arc::new(Busy {
            inner: inner.clone(),
            traffic: traffic.clone(),
        })
    };
    let (archive, target) = (busy(archive), busy(target));
    tokio::select! {
        biased;
        () = traffic.stopped.notified() => Ok(true),
        done = restore_now(args, &archive, &target) => done.map(|()| false),
    }
}

/// What the guide has the operator do after a killed command.
pub(super) async fn clear_locks(archive: &Store, target: &Store) {
    for (store, lock) in [
        (target, "apps/acme/shop/restore-lock"),
        (archive, "prune-lock"),
    ] {
        if optional(store, lock).await.unwrap().is_some() {
            store.delete(&Key::from(lock)).await.unwrap();
        }
    }
}

pub(super) async fn journal(target: &Store) -> Option<Value> {
    optional(target, "apps/acme/shop/restoring")
        .await
        .unwrap()
        .map(|bytes| serde_json::from_slice(&bytes).unwrap())
}

/// Everything the bucket holds, but for what each operation draws anew: its
/// ID, here, in the alarms' keys and in what it says that it restored (with the
/// time), the epoch of its files, its lock and its change marker.
pub(super) async fn contents(target: &Store) -> BTreeMap<String, Vec<u8>> {
    let epoch = restored_epoch(target).await;
    let nonce = optional(target, "apps/acme/shop/restored").await.unwrap();
    let nonce = nonce.map(|n| String::from_utf8(n).unwrap());
    let mut all = BTreeMap::new();
    for path in keys_of(target).await {
        let bytes = read(target, &path, MAX).await.unwrap();
        if path.ends_with("/restore-lock") || path.ends_with("/changed") {
            continue;
        }
        let mut name = path.replace(&epoch, "EPOCH");
        if let Some(nonce) = &nonce {
            name = name.replace(nonce, "ID");
        }
        let restored = wasmkeep_cluster::restored_to::decode(&bytes);
        let bytes = if nonce.as_deref().map(str::as_bytes) == Some(&bytes[..]) {
            b"ID".to_vec()
        } else if let Some(restored) = restored.filter(|r| Some(&r.id) == nonce.as_ref()) {
            format!("up to {}, ID", restored.generation).into_bytes()
        } else {
            bytes
        };
        all.insert(name, bytes);
    }
    all
}

/// The orders a restore keeps, looked at where it stopped: an actor reads as
/// it was backed up or not at all, and nothing of a later step is there
/// before all of an earlier one.
pub(super) async fn orders_hold(
    target: &Store,
    whole: &BTreeMap<String, Vec<u8>>,
    in_place: bool,
    at: &str,
) {
    if journal(target).await.is_none_or(|j| j["phase"] != "copy") {
        return;
    }
    let now = contents(target).await;
    let under = |all: &BTreeMap<String, Vec<u8>>, prefix: &str| -> BTreeSet<String> {
        let keys = all.keys().filter(|k| k.starts_with(prefix));
        keys.cloned().collect()
    };
    let actors = "state/acme/shop/actors/counter/";
    for name in ["alice", "bob", "carol", "dave", "eve"] {
        let root = format!("{actors}{name}/");
        let held = under(&now, &root);
        let tails = |all: &BTreeSet<String>| {
            Listing::from_keys(all.iter().map(|k| k.strip_prefix(&root).unwrap()))
        };
        if let Ok(plan) = plan_restore(&tails(&held))
            && !held.is_empty()
        {
            let expected = under(whole, &root);
            let head = plan_restore(&tails(&expected)).unwrap().head();
            assert_eq!(plan.head(), head, "{at}: {name} reads as an older state");
            // A first segment is a whole database, as a snapshot at its
            // position is: that one alone may still be missing.
            let first = format!("{root}{}", snapshot(1));
            let missing: Vec<_> = expected
                .difference(&held)
                .filter(|k| **k != first)
                .collect();
            assert!(missing.is_empty(), "{at}: {name} reads without {missing:?}");
        }
    }
    let steps = [
        actors,
        "state/acme/shop/generation-floor",
        "state/acme/shop/restored-to",
        "state/acme/shop/alarms/",
        "state/acme/shop/blobs/",
    ];
    let done = |prefix: &str| under(&now, prefix) == under(whole, prefix);
    for (i, step) in steps.iter().enumerate().skip(1) {
        if !under(&now, step).is_empty() {
            assert!(steps[..i].iter().all(|s| done(s)), "{at}: {step} too early");
        }
    }
    if in_place {
        // The deploy it replaces is still there.
        return;
    }
    if now.contains_key("apps/acme/shop/v2/manifest") {
        assert!(steps.iter().all(|s| done(s)), "{at}: a deploy too early");
    }
    if now.contains_key("apps/acme/shop/current") {
        for path in under(whole, "apps/acme/shop/") {
            let pointer = path.ends_with("/restored") || path.ends_with("/current");
            assert!(pointer || now.contains_key(&path), "{at}: no {path} yet");
        }
    }
}

/// What a restore that nothing interrupted leaves.
pub(super) async fn reference(
    app: &App,
    live: Option<&Arc<InMemory>>,
) -> BTreeMap<String, Vec<u8>> {
    let target = Arc::new(live.map_or_else(InMemory::new, |live| live.fork()));
    let archive = dynamic(&Arc::new(app.archive.fork()));
    let target = dynamic(&target);
    restore_now(&app.args(live.is_some()), &archive, &target)
        .await
        .unwrap();
    contents(&target).await
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Then {
    Resume,
    Abort,
    Undo,
}

/// Of what an undo brings back, all but the records a restore never does and
/// the higher floor it leaves in their place.
pub(super) fn kept(all: &BTreeMap<String, Vec<u8>>) -> BTreeMap<String, Vec<u8>> {
    let mut all = all.clone();
    all.retain(|k, _| {
        ["/actors/", "/blobs/", "/v1/", "/v2/", "_assets/content"]
            .iter()
            .any(|part| k.contains(part))
            || k.contains("/secrets/")
            || k.ends_with("shop/current")
    });
    all
}

/// The command that goes on from where a restore stopped, if there is one.
pub(super) async fn go_on(
    app: &App,
    in_place: bool,
    then: Then,
    target: &Store,
) -> Option<Restore> {
    let journal = journal(target).await;
    let phase = journal.as_ref().map(|j| text(j, "phase").unwrap());
    let restored = optional(target, "apps/acme/shop/restored").await.unwrap();
    let over = phase.is_none() && restored.is_some();
    match (then, phase) {
        (Then::Abort | Then::Undo, None) | (Then::Undo, Some("prepare")) => None,
        (Then::Abort, _) => {
            let mut abort = app.args(in_place);
            abort.run = None;
            abort.abort = true;
            Some(abort)
        }
        (Then::Undo, _) => {
            let mut undo = app.args(true);
            let run = &journal.as_ref().unwrap()["before_restore"];
            undo.run = Some(run.as_str().unwrap().into());
            Some(undo)
        }
        // Over, if it left its marker and no fence; else not begun.
        (Then::Resume, None) if over => None,
        (Then::Resume, _) => Some(app.args(in_place)),
    }
}

/// What the bucket holds once that command ended.
pub(super) fn ended(
    then: Then,
    left: &BTreeMap<String, Vec<u8>>,
    whole: &BTreeMap<String, Vec<u8>>,
    before: &BTreeMap<String, Vec<u8>>,
    at: &str,
) {
    match then {
        Then::Resume => assert_eq!(left, whole, "{at}"),
        Then::Undo => assert_eq!(kept(left), kept(before), "{at}"),
        // The upgrade floor stays, as the guide says.
        Then::Abort => assert!(
            left.keys()
                .all(|k| k == "apps/acme/shop/restored" || k.starts_with("formats/")),
            "{at}: {left:?}"
        ),
    }
}

/// Kills a restore at each of its requests, one restore a request, and goes
/// on as `then` says. `part`: from this request on, every so many of them.
async fn stop_everywhere(in_place: bool, then: Then, part: (usize, usize)) {
    let app = App::new().await;
    let live = app.moved_on().await;
    let live = in_place.then_some(&live);
    let whole = reference(&app, live).await;
    let before = match live {
        Some(live) => contents(&dynamic(live)).await,
        None => BTreeMap::new(),
    };
    let args = app.args(in_place);
    let mut peak = 0;
    let mut phases = BTreeSet::new();
    for stop in (part.0..).step_by(part.1) {
        let at = format!("stopped at request {stop}");
        let archive = dynamic(&Arc::new(app.archive.fork()));
        let target = dynamic(&Arc::new(live.map_or_else(InMemory::new, |l| l.fork())));
        let traffic = Traffic::new(stop as u64, Some(stop), None, false);
        let died = killed(&args, &archive, &target, &traffic).await.unwrap();
        peak = peak.max(traffic.peak.load(Ordering::SeqCst));
        if !died {
            assert_eq!(contents(&target).await, whole, "a shuffled restore");
            break;
        }
        clear_locks(&archive, &target).await;
        orders_hold(&target, &whole, in_place, &at).await;
        let phase = journal(&target)
            .await
            .map(|j| text(&j, "phase").unwrap().to_owned());
        phases.insert(phase.clone());
        let Some(next) = go_on(&app, in_place, then, &target).await else {
            if then == Then::Resume {
                assert_eq!(contents(&target).await, whole, "{at}");
            }
            continue;
        };
        let traffic = Traffic::new(stop as u64 + 7, None, None, false);
        killed(&next, &archive, &target, &traffic)
            .await
            .unwrap_or_else(|e| panic!("{at}: {e:#}"));
        ended(then, &contents(&target).await, &whole, &before, &at);
    }
    assert!(peak > 4, "only {peak} requests at once");
    let copy = Some("copy".to_owned());
    assert!(phases.contains(&copy), "never stopped in the copy");
}

#[tokio::test(start_paused = true)]
async fn a_restore_stopped_at_any_request_resumes() {
    stop_everywhere(false, Then::Resume, (0, 1)).await;
}

#[tokio::test(start_paused = true)]
async fn a_restore_stopped_at_any_request_aborts() {
    stop_everywhere(false, Then::Abort, (0, 1)).await;
}

/// The in-place ones are longer: several tests, each of a share of the
/// requests.
macro_rules! in_place {
    ($($name:ident: $then:expr, $part:expr;)*) => {$(
        #[tokio::test(start_paused = true)]
        async fn $name() {
            stop_everywhere(true, $then, $part).await;
        }
    )*};
}
in_place! {
    an_in_place_restore_stopped_at_any_request_resumes_1: Then::Resume, (0, 4);
    an_in_place_restore_stopped_at_any_request_resumes_2: Then::Resume, (1, 4);
    an_in_place_restore_stopped_at_any_request_resumes_3: Then::Resume, (2, 4);
    an_in_place_restore_stopped_at_any_request_resumes_4: Then::Resume, (3, 4);
    an_in_place_restore_stopped_at_any_request_is_undone_1: Then::Undo, (0, 2);
    an_in_place_restore_stopped_at_any_request_is_undone_2: Then::Undo, (1, 2);
}

/// A restore in place that an older version began over an app below 0.19, and that
/// died once the clear had begun, is finished by this version: the app's own nodes
/// are registered, stopped for the restore, and no version can start one of them
/// before the restore is over. Beside a node that this version cannot read, which
/// may be live, it is not.
#[tokio::test(start_paused = true)]
async fn an_in_place_restore_begun_below_0_19_is_finished() {
    let app = App::new().await;
    let live = app.moved_on().await;
    registered_stopped(&dynamic(&live)).await;
    let whole = reference(&app, Some(&live)).await;
    let args = app.args(true);
    let mut phases = BTreeMap::<String, usize>::new();
    for stop in (0..).step_by(5) {
        let archive = dynamic(&Arc::new(app.archive.fork()));
        let target = Arc::new(live.fork());
        let traffic = Traffic::new(stop as u64, Some(stop), None, false);
        if !killed(&args, &archive, &dynamic(&target), &traffic)
            .await
            .unwrap()
        {
            break;
        }
        clear_locks(&archive, &dynamic(&target)).await;
        let Some(journal) = journal(&dynamic(&target)).await else {
            continue;
        };
        // Under the floor that the older version left, or none.
        if stop % 2 == 0 {
            set_floor(&dynamic(&target), EIGHTEEN).await;
        } else {
            let floor = Key::from(FLOOR_KEY);
            target.delete(&floor).await.unwrap();
        }
        let phase = text(&journal, "phase").unwrap().to_owned();
        *phases.entry(phase.clone()).or_default() += 1;
        let before = contents(&dynamic(&target)).await;
        let refused = async |target: &Arc<InMemory>, says: &str| {
            let e = restore_now(&args, &archive, &dynamic(target)).await;
            let e = format!("{:#}", e.unwrap_err());
            assert!(e.contains(says), "{phase} at {stop}: {e}");
        };
        if phase == "prepare" {
            // Nothing is replaced yet: the app is the old one still.
            refused(&target, "takes over an app from 0.19 on").await;
            refused(&target, "--abort").await;
            assert_eq!(contents(&dynamic(&target)).await, before, "{stop}");
            continue;
        }
        let beside = Arc::new(target.fork());
        let unread = b"wasmkeep-node 4\n".to_vec();
        put(&dynamic(&beside), "nodes/z", unread, true)
            .await
            .unwrap();
        refused(&beside, "cannot read").await;
        restore_now(&args, &archive, &dynamic(&target))
            .await
            .unwrap_or_else(|e| panic!("{phase} at {stop}: {e:#}"));
        assert_eq!(
            contents(&dynamic(&target)).await,
            whole,
            "{phase} at {stop}"
        );
    }
    for phase in ["prepare", "clear", "copy"] {
        assert!(phases.contains_key(phase), "{phases:?}");
    }
}

/// A finished in-place restore is undone by its run, whatever the order.
#[tokio::test(start_paused = true)]
async fn a_finished_in_place_restore_is_undone() {
    let app = App::new().await;
    let live = app.moved_on().await;
    let before = contents(&dynamic(&live)).await;
    let archive = dynamic(&app.archive);
    let target = dynamic(&live);
    for seed in 0..5 {
        let traffic = Traffic::new(seed, None, None, false);
        killed(&app.args(true), &archive, &target, &traffic)
            .await
            .unwrap();
        let label = read(&target, "apps/acme/shop/restored", MAX).await.unwrap();
        let label = format!("before-restore/{}", String::from_utf8(label).unwrap());
        let mut undo = app.args(true);
        undo.run = Some(String::from_utf8(read(&archive, &label, MAX).await.unwrap()).unwrap());
        let traffic = Traffic::new(seed + 100, None, None, false);
        killed(&undo, &archive, &target, &traffic).await.unwrap();
        let actors = |all: BTreeMap<String, Vec<u8>>| -> BTreeMap<_, _> {
            let mut all = all;
            all.retain(|k, _| k.contains("/actors/") || k.contains("/blobs/"));
            all
        };
        assert_eq!(
            actors(contents(&target).await),
            actors(before.clone()),
            "{seed}"
        );
    }
}

/// One request fails, refused or its answer lost, with others in flight: the
/// error is that one's, no more than the requests in flight go on, every
/// write is answered before the command ends, and a rerun finishes.
#[tokio::test(start_paused = true)]
async fn a_failure_among_others_in_flight_stops_and_resumes() {
    let app = App::new().await;
    let whole = reference(&app, None).await;
    let args = app.args(false);
    let mut failures = 0;
    for fail in 0.. {
        let lost = fail % 2 == 1;
        let archive = dynamic(&Arc::new(app.archive.fork()));
        let target = dynamic(&Arc::new(InMemory::new()));
        let traffic = Traffic::new(fail as u64, None, Some(fail), lost);
        let result = killed(&args, &archive, &target, &traffic).await;
        assert_eq!(traffic.now.load(Ordering::SeqCst), 0, "left in flight");
        if !traffic.failed.load(Ordering::SeqCst) {
            break;
        }
        let Err(e) = result else { continue };
        failures += 1;
        let e = format!("{e:#}");
        assert!(!e.contains("stopped after another"), "{fail}: {e}");
        let after = traffic.after.load(Ordering::SeqCst);
        assert!(after <= REQUESTS + 4, "{fail}: {after} more requests");
        orders_hold(&target, &whole, false, &format!("failed at {fail}")).await;
        clear_locks(&archive, &target).await;
        if journal(&target).await.is_none() && !keys_of(&target).await.is_empty() {
            continue;
        }
        restore_now(&args, &archive, &target)
            .await
            .unwrap_or_else(|e| panic!("{fail}: {e:#}"));
        assert_eq!(contents(&target).await, whole, "failed at {fail}");
    }
    assert!(failures > 50, "only {failures} failures");
}

/// Whatever part of an actor's copy is there, it reads as the whole or as a
/// broken history: every subset of what is written in any order, then each
/// step of what is written last.
#[test]
fn a_part_of_an_actor_never_reads() {
    let range = |from, to| (from..=to).map(segment).collect::<Vec<_>>();
    let with = |base, mut plan: Vec<String>| {
        plan.insert(0, snapshot(base));
        plan
    };
    for plan in [
        range(1, 1),
        range(1, 6),
        with(1, vec![]),
        with(1, range(1, 4)),
        with(4, range(4, 4)),
        with(4, range(4, 9)),
        // A snapshot whose boundary segment is gone.
        with(4, range(5, 7)),
    ] {
        let of = |keys: &[&str]| plan_restore(&Listing::from_keys(keys.iter().copied()));
        let all: Vec<&str> = plan.iter().map(String::as_str).collect();
        let whole = of(&all).unwrap();
        let (any, last) = restore::base_last(all.clone()).unwrap();
        assert_eq!(any.len() + last.len(), all.len());
        for part in 1u32..1 << any.len() {
            let held: Vec<_> = (0..any.len())
                .filter(|i| part & (1 << i) != 0)
                .map(|i| any[i])
                .collect();
            assert!(of(&held).is_err(), "{held:?} of {plan:?} reads");
        }
        for n in 1..=last.len() {
            let held = [&any[..], &last[..n]].concat();
            if let Ok(read) = of(&held) {
                assert_eq!(read.head(), whole.head(), "{held:?} of {plan:?}");
            }
        }
    }
}

/// Ten thousand items of a hundred requests, one of them fails: none starts
/// after it, those in flight end, and the error is the failure's own.
#[tokio::test(start_paused = true)]
async fn one_failure_starts_nothing_more() {
    let lanes = Lanes::many(Settle::new());
    let failed = AtomicBool::new(false);
    let (after, flying) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let result = lanes
        .each(0..10_000u64, |n| {
            let (lanes, failed, after, flying) = (&lanes, &failed, &after, &flying);
            async move {
                after.fetch_add(failed.load(Ordering::SeqCst).into(), Ordering::SeqCst);
                lanes
                    .each(0..100u64, |_| async move {
                        let _flight = lanes.start(1).await?;
                        after.fetch_add(failed.load(Ordering::SeqCst).into(), Ordering::SeqCst);
                        flying.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(200 + n)).await;
                        flying.fetch_sub(1, Ordering::SeqCst);
                        failed.fetch_or(n == 5, Ordering::SeqCst);
                        ensure!(n != 5, "the fifth");
                        Ok(())
                    })
                    .await
            }
        })
        .await;
    assert_eq!(result.unwrap_err().to_string(), "the fifth");
    assert_eq!(flying.load(Ordering::SeqCst), 0);
    // Those whose place came free in the same instant as the failure.
    let after = after.load(Ordering::SeqCst);
    assert!(after <= REQUESTS, "{after} started");
}

/// The requests in flight, and the bytes they carry, stay bounded however
/// the steps nest; an object larger than the bound travels alone.
#[tokio::test(start_paused = true)]
async fn requests_and_bytes_in_flight_are_bounded() {
    let lanes = Lanes::many(Settle::new());
    let now = Mutex::new((0usize, 0u64));
    let peak = Mutex::new((0usize, 0u64));
    lanes
        .each(0..40u64, |actor| {
            let (lanes, now, peak) = (&lanes, &now, &peak);
            async move {
                lanes
                    .each(0..20u64, |object| async move {
                        let size = match (actor + object) % 7 {
                            0 => 2 << 30,
                            1 => BYTES / 3,
                            _ => 4 << 10,
                        };
                        let _flight = lanes.start(size).await?;
                        {
                            let mut now = now.lock().unwrap();
                            *now = (now.0 + 1, now.1 + size);
                            assert!(size < BYTES || now.0 == 1, "a large one among others");
                            let mut peak = peak.lock().unwrap();
                            *peak = (peak.0.max(now.0), peak.1.max(now.1));
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        let mut now = now.lock().unwrap();
                        *now = (now.0 - 1, now.1 - size);
                        Ok(())
                    })
                    .await
            }
        })
        .await
        .unwrap();
    let peak = *peak.lock().unwrap();
    assert!(peak.0 > 8 && peak.0 <= REQUESTS, "{peak:?}");
    assert_eq!(peak.1, 2 << 30);
}

/// A bucket that answers 503 to more than two requests at once: the restore
/// lowers what it sends instead of failing or insisting, and writes the
/// same bucket.
#[tokio::test]
async fn a_bucket_that_throttles_slows_the_restore_down() {
    let app = App::new().await;
    let whole = reference(&app, None).await;
    let archive = s3::S3::start("archive", "eu-west-1").await;
    let target = s3::S3::start("target", "us-east-1").await;
    for path in keys_of(&dynamic(&app.archive)).await {
        let bytes = read(&dynamic(&app.archive), &path, MAX).await.unwrap();
        put(&archive.store, &path, bytes, false).await.unwrap();
    }
    target.throttle(2);
    let settle = Settle::new();
    restore::execute_settled(
        &app.args(false),
        &open(&archive, &settle),
        "",
        None,
        &open(&target, &settle),
        "",
        Duration::ZERO,
        settle.clone(),
    )
    .await
    .unwrap();
    // One for each request sent too many, until the pace came down.
    let refused = settle.throttled();
    assert!((1..200).contains(&refused), "{refused} answers of 503");
    assert_eq!(contents(&target.store).await, whole);
}

/// Answers 503 to every request past `most` at once.
#[derive(Debug)]
struct Narrow {
    most: AtomicUsize,
    now: AtomicUsize,
    peak: AtomicUsize,
    refused: AtomicUsize,
}
#[async_trait::async_trait]
impl object_store::client::HttpService for Wire {
    async fn call(
        &self,
        _: object_store::client::HttpRequest,
    ) -> Result<object_store::client::HttpResponse, object_store::client::HttpError> {
        let now = self.0.now.fetch_add(1, Ordering::SeqCst) + 1;
        let over = now > self.0.most.load(Ordering::SeqCst);
        if !over {
            self.0.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.0.now.fetch_sub(1, Ordering::SeqCst);
        let mut answer = object_store::client::HttpResponse::new(Vec::new().into());
        if over {
            self.0.refused.fetch_add(1, Ordering::SeqCst);
            *answer.status_mut() = 503.try_into().unwrap();
        }
        Ok(answer)
    }
}

#[derive(Debug)]
struct Wire(Arc<Narrow>);

/// The pace comes down to what the bucket takes, and back up after.
#[tokio::test(start_paused = true)]
async fn the_pace_follows_what_the_bucket_takes() {
    let settle = Settle::new();
    let bucket = Arc::new(Narrow {
        most: AtomicUsize::new(3),
        now: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        refused: AtomicUsize::new(0),
    });
    let client = wasmkeep_server::settle::observe(
        object_store::client::HttpClient::new(Wire(Arc::clone(&bucket))),
        settle.clone(),
    );
    let lanes = Lanes::many(settle.clone());
    let send = async |requests: usize| {
        lanes
            .each(0..requests, |_| async {
                let _flight = lanes.start(1).await?;
                loop {
                    let request = object_store::client::HttpRequest::new(Vec::new().into());
                    if client.execute(request).await?.status().is_success() {
                        return Ok(());
                    }
                    // As the S3 client does on its own.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap();
    };
    send(3_000).await;
    let refused = bucket.refused.load(Ordering::SeqCst);
    assert!((1..1_000).contains(&refused), "{refused} answers of 503");
    bucket.most.store(usize::MAX, Ordering::SeqCst);
    send(10_000).await;
    assert_eq!(bucket.peak.load(Ordering::SeqCst), REQUESTS);
}

/// A bucket as the command opens it, its HTTP attempts recorded.
fn open(s3: &s3::S3, settle: &Arc<Settle>) -> Store {
    let settings = Settings::of(s3.settings());
    let url = format!("s3://{}", s3.bucket);
    configured_settled(&url, &settings, None, Some(settle.clone()))
        .unwrap()
        .0
}

/// A deletion of the old state answered 503, then made again: the first
/// attempt may still land, so nothing is written before it no longer can.
#[tokio::test]
async fn an_unanswered_deletion_is_waited_out_before_the_copy() {
    let app = App::new().await;
    let live = dynamic(&app.moved_on().await);
    let target = s3::S3::start("target", "us-east-1").await;
    for path in keys_of(&live).await {
        let bytes = read(&live, &path, MAX).await.unwrap();
        put(&target.store, &path, bytes, false).await.unwrap();
    }
    target.slow_next_delete();
    let late = Duration::from_secs(2);
    let settle = Settle::new();
    let (args, archive) = (app.args(true), dynamic(&app.archive));
    let bucket = open(&target, &settle);
    let restoring =
        restore::execute_settled(&args, &archive, "", None, &bucket, "", late, settle.clone());
    let watching = async {
        let mut cleared = None;
        loop {
            let left = list_bounded(&target.store, "state/acme/shop/")
                .await
                .unwrap();
            if left.is_empty() {
                cleared.get_or_insert_with(std::time::Instant::now);
            } else if let Some(cleared) = cleared {
                return cleared.elapsed();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let (restored, empty) = tokio::join!(restoring, watching);
    restored.unwrap();
    assert_eq!(settle.throttled(), 1);
    // The attempt ended a little before the last deletion did.
    assert!(empty > late / 2, "written {empty:?} after the clear");
}

/// An oracle that is not the restore itself: what a shuffled restore wrote
/// under the actors, the files and the deploy is what the source held.
#[tokio::test(start_paused = true)]
async fn a_shuffled_restore_writes_the_sources_bytes() {
    let app = App::new().await;
    let source = dynamic(&app.source);
    let mut held = BTreeMap::new();
    for path in keys_of(&source).await {
        // A deploy's own marker, which no backup copies.
        if path.contains("/deploying/") {
            continue;
        }
        held.insert(path.clone(), read(&source, &path, MAX).await.unwrap());
    }
    let histories: Vec<_> = held
        .iter()
        .filter(|(k, _)| k.contains("/actors/"))
        .collect();
    let distinct: BTreeSet<_> = histories.iter().map(|(_, bytes)| digest(bytes)).collect();
    assert!(
        distinct.len() > 8,
        "actors that hold the same prove nothing"
    );
    for seed in 0..12 {
        let archive = dynamic(&Arc::new(app.archive.fork()));
        let target = dynamic(&Arc::new(InMemory::new()));
        let traffic = Traffic::new(seed, None, None, false);
        assert!(
            !killed(&app.args(false), &archive, &target, &traffic)
                .await
                .unwrap()
        );
        let epoch = restored_epoch(&target).await;
        let mut got = BTreeMap::new();
        for path in keys_of(&target).await {
            got.insert(path.clone(), read(&target, &path, MAX).await.unwrap());
        }
        for (path, bytes) in &held {
            let there = if let Some(rest) = path.strip_prefix("state/acme/shop/blobs/") {
                let rel = rest.split_once('/').unwrap().1;
                format!("state/acme/shop/blobs/{epoch}/{rel}")
            } else {
                path.clone()
            };
            if path.contains("/actors/") || path.contains("/blobs/") || path.starts_with("apps/") {
                assert_eq!(got.get(&there), Some(bytes), "seed {seed}: {path}");
            }
        }
        let actors = |all: &BTreeMap<String, Vec<u8>>| {
            all.keys()
                .filter(|k| k.contains("/actors/"))
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(actors(&got), actors(&held), "seed {seed}");
    }
}

/// `base_last` on histories of several generations.
#[test]
fn a_part_of_a_history_of_several_generations_never_reads() {
    let seg = |txid: u64, generation: u64, parent: u64| {
        segment_key(&Segment {
            id: SegmentId { generation, txid },
            parent_generation: parent,
        })
    };
    let snap = |txid: u64, generation: u64| snapshot_key(SegmentId { generation, txid });
    let plans: Vec<Vec<String>> = vec![
        vec![
            seg(1, 1, 0),
            seg(2, 1, 1),
            seg(3, 2, 1),
            seg(4, 2, 2),
            seg(5, 3, 2),
        ],
        vec![
            snap(2, 1),
            seg(2, 1, 1),
            seg(3, 2, 1),
            seg(4, 3, 2),
            seg(5, 3, 3),
        ],
        vec![snap(3, 2), seg(4, 3, 2), seg(5, 4, 3)],
        vec![snap(1, 1), seg(1, 1, 0), seg(2, 2, 1), seg(3, 2, 2)],
        vec![snap(1, 3), seg(2, 4, 3)],
        vec![snap(7, 2), seg(7, 2, 2)],
    ];
    for plan in plans {
        let of = |keys: &[&str]| plan_restore(&Listing::from_keys(keys.iter().copied()));
        let all: Vec<&str> = plan.iter().map(String::as_str).collect();
        let whole = of(&all).unwrap();
        let (any, last) = restore::base_last(all.clone()).unwrap();
        assert_eq!(any.len() + last.len(), all.len());
        for part in 1u32..1 << any.len() {
            let held: Vec<_> = (0..any.len())
                .filter(|i| part & (1 << i) != 0)
                .map(|i| any[i])
                .collect();
            assert!(of(&held).is_err(), "{held:?} of {plan:?} reads");
        }
        for n in 1..=last.len() {
            let held = [&any[..], &last[..n]].concat();
            if let Ok(read) = of(&held) {
                assert_eq!(read.head(), whole.head(), "{held:?} of {plan:?}");
            }
        }
    }
}

/// A copy left as 0.17.6 leaves it (a prefix of a plan, in plan order) is
/// finished by this version.
#[tokio::test(start_paused = true)]
async fn a_copy_begun_by_0_17_6_is_finished() {
    let app = App::new().await;
    let whole = reference(&app, None).await;
    let args = app.args(false);
    let mut tried = 0;
    for stop in (0..).step_by(7) {
        let archive = dynamic(&Arc::new(app.archive.fork()));
        let target = dynamic(&Arc::new(InMemory::new()));
        let traffic = Traffic::new(stop as u64, Some(stop), None, false);
        if !killed(&args, &archive, &target, &traffic).await.unwrap() {
            break;
        }
        clear_locks(&archive, &target).await;
        if journal(&target).await.is_none_or(|j| j["phase"] != "copy") {
            continue;
        }
        // Rewrite the state as a sequential copy stopped in the middle
        // would have left it: all of alice but her last segment, nothing
        // of the others, and nothing of the later steps.
        for path in keys_of(&target).await {
            if path.starts_with("state/acme/shop/") {
                target.delete(&Key::from(path)).await.unwrap();
            }
        }
        // Under the floor that version left, or none.
        if stop % 2 == 0 {
            set_floor(&target, EIGHTEEN).await;
        } else {
            target.delete(&Key::from(FLOOR_KEY)).await.unwrap();
        }
        let alice = "state/acme/shop/actors/counter/alice/";
        let source = dynamic(&app.source);
        let mut keys: Vec<_> = keys_of(&source)
            .await
            .into_iter()
            .filter(|k| k.starts_with(alice))
            .collect();
        // snapshot/ sorts first, then wal/ ascending: plan order.
        keys.sort();
        keys.pop();
        for path in keys {
            let bytes = read(&source, &path, MAX).await.unwrap();
            put(&target, &path, bytes, false).await.unwrap();
        }
        restore_now(&args, &archive, &target).await.unwrap();
        assert_eq!(contents(&target).await, whole, "stopped at {stop}");
        tried += 1;
    }
    assert!(tried > 3, "{tried}");
}
