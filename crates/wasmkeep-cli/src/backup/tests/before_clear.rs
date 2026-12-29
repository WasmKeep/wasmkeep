//! What a restore in place reads before it removes the only live copy: the
//! files of the backup, and what its undo run would take at its name.
use super::parallel::*;
use super::*;
use object_store::memory::InMemory;
use std::sync::{Mutex, atomic::Ordering};

const OLD: &[u8] = b"only in a later backup";

/// A live app with one more file than the backup to restore, which a later
/// backup holds, so the archive has an object of that digest already.
struct Live {
    app: App,
    target: Arc<InMemory>,
}

impl Live {
    async fn new() -> Self {
        let app = App::new().await;
        let target = app.moved_on().await;
        let store = dynamic(&target);
        put_file(
            &store,
            &fresh_epoch(),
            "_front/main/0",
            "old",
            OLD,
            "text/plain",
        )
        .await;
        let args = Create {
            bucket: "s3://target".into(),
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
        create(&args, &store, "", &dynamic(&app.archive), "")
            .await
            .unwrap();
        Self { app, target }
    }

    fn forks(&self) -> (Store, Store) {
        let fork = |store: &Arc<InMemory>| dynamic(&Arc::new(store.fork()));
        (fork(&self.app.archive), fork(&self.target))
    }

    fn args(&self) -> Restore {
        // The bucket its later backup names, so that one is compatible.
        self.app.args(true)
    }
}

fn data(body: &[u8]) -> Key {
    Key::from(format!("data/{}", digest(body)))
}

/// Another content of the same size, as only its digest tells.
async fn damage(archive: &Store, body: &[u8]) {
    let bytes: Vec<u8> = body.iter().map(|b| b ^ 1).collect();
    archive.put(&data(body), bytes.into()).await.unwrap();
}

async fn undo_run(target: &Store, archive: &Store) -> String {
    let id = read(target, "apps/acme/shop/restored", MAX).await.unwrap();
    let label = format!("before-restore/{}", String::from_utf8(id).unwrap());
    String::from_utf8(read(archive, &label, MAX).await.unwrap()).unwrap()
}

/// Each file of the backup in turn damaged or gone: refused with nothing
/// written or removed, and named. With the flag it is found after the clear.
#[tokio::test(start_paused = true)]
async fn a_damaged_backup_is_refused_before_anything_is_removed() {
    let live = Live::new().await;
    for name in ["a", "b", "c"] {
        for gone in [false, true] {
            let (archive, target) = live.forks();
            if gone {
                archive.delete(&data(name.as_bytes())).await.unwrap();
            } else {
                damage(&archive, name.as_bytes()).await;
            }
            let before = keys_of(&target).await;
            let why = restore_now(&live.args(), &archive, &target)
                .await
                .unwrap_err();
            let why = format!("{why:#}");
            // One gone is found by the check of its size, as before.
            assert!(why.contains(&format!("_front/main/0/{name}")), "{why}");
            assert!(
                gone || why.contains("nothing was removed or written"),
                "{why}"
            );
            assert_eq!(keys_of(&target).await, before, "{name}: written");
            if gone {
                continue;
            }
            let mut skip = live.args();
            skip.skip_file_bodies = true;
            assert!(restore_now(&skip, &archive, &target).await.is_err());
            assert_eq!(journal(&target).await.unwrap()["phase"], "copy");
        }
    }
}

/// Found by a command that goes on with a restore begun: it says that the
/// fence stands and what to do, and the abort it names works.
#[tokio::test(start_paused = true)]
async fn a_damaged_backup_found_on_a_resume_says_the_restore_was_begun() {
    let live = Live::new().await;
    let whole = contents(&dynamic(&live.target)).await;
    for stop in 0.. {
        let (archive, target) = live.forks();
        let traffic = Traffic::new(2, Some(stop), None, false);
        assert!(
            killed(&live.args(), &archive, &target, &traffic)
                .await
                .unwrap()
        );
        if journal(&target).await.is_none() {
            continue;
        }
        clear_locks(&archive, &target).await;
        damage(&archive, b"b").await;
        let why = restore_now(&live.args(), &archive, &target)
            .await
            .unwrap_err();
        let why = format!("{why:#}");
        assert!(why.contains("_front/main/0/b"), "{why}");
        assert!(
            why.contains("this restore was begun") && !why.contains("removed or written"),
            "{why}"
        );
        assert_eq!(journal(&target).await.unwrap()["phase"], "prepare");
        let mut abort = live.args();
        abort.run = None;
        abort.abort = true;
        restore_now(&abort, &archive, &target).await.unwrap();
        assert_eq!(contents(&target).await, whole);
        return;
    }
}

/// The archive's copy of a live file is damaged or gone: the undo run writes
/// it again from the live app, and the undo brings it back.
#[tokio::test(start_paused = true)]
async fn an_undo_run_repairs_the_archives_copy_of_a_live_file() {
    let live = Live::new().await;
    let before = contents(&dynamic(&live.target)).await;
    for gone in [false, true] {
        let (archive, target) = live.forks();
        if gone {
            archive.delete(&data(OLD)).await.unwrap();
        } else {
            damage(&archive, OLD).await;
        }
        restore_now(&live.args(), &archive, &target).await.unwrap();
        assert_eq!(read(&archive, data(OLD).as_ref(), MAX).await.unwrap(), OLD);
        let mut undo = live.args();
        undo.run = Some(undo_run(&target, &archive).await);
        restore_now(&undo, &archive, &target).await.unwrap();
        assert_eq!(kept(&contents(&target).await), kept(&before));
    }
    // Left out, as 0.17.6: the undo run names it, damaged.
    let (archive, target) = live.forks();
    damage(&archive, OLD).await;
    let mut skip = live.args();
    skip.skip_file_bodies = true;
    restore_now(&skip, &archive, &target).await.unwrap();
    assert_ne!(read(&archive, data(OLD).as_ref(), MAX).await.unwrap(), OLD);
}

/// The file is new in the live app, but the archive holds a damaged object
/// under its digest: written over, not taken for the same.
#[tokio::test(start_paused = true)]
async fn an_undo_run_takes_no_object_at_its_name() {
    let live = Live::new().await;
    let (archive, target) = live.forks();
    let new = b"never backed up";
    put_file(
        &target,
        &fresh_epoch(),
        "_front/main/0",
        "new",
        new,
        "text/plain",
    )
    .await;
    archive
        .put(&data(new), b"never backed UP".to_vec().into())
        .await
        .unwrap();
    restore_now(&live.args(), &archive, &target).await.unwrap();
    assert_eq!(read(&archive, data(new).as_ref(), MAX).await.unwrap(), new);
}

/// An undo run that took a damaged object at its name (made with the flag,
/// or by an older version), its command stopped before the clear: the one
/// that goes on reads it. Noted in the journal, it is refused while nothing
/// is removed; not noted yet, another run carries the file over, reads it,
/// and copies it again.
#[tokio::test(start_paused = true)]
async fn an_undo_run_made_unread_is_read_before_the_clear() {
    let live = Live::new().await;
    let (mut noted, mut carried) = (0, 0);
    for stop in 0.. {
        let (archive, target) = live.forks();
        damage(&archive, OLD).await;
        let latest = async || read(&archive, "latest", MAX).await.unwrap();
        let earlier = latest().await;
        let mut skip = live.args();
        skip.skip_file_bodies = true;
        let traffic = Traffic::new(1, Some(stop), None, false);
        assert!(
            killed(&skip, &archive, &target, &traffic).await.unwrap(),
            "never stopped in the clear"
        );
        let Some(j) = journal(&target).await else {
            continue;
        };
        if j["phase"] != "prepare" {
            break;
        }
        if latest().await == earlier {
            continue;
        }
        clear_locks(&archive, &target).await;
        let live_state = contents(&target).await;
        let resumed = restore_now(&live.args(), &archive, &target).await;
        if j["before_restore"].is_null() {
            resumed.unwrap();
            carried += 1;
        } else {
            let why = format!("{:#}", resumed.unwrap_err());
            assert!(
                why.contains("--abort, then restore again") && why.contains("/old"),
                "{why}"
            );
            let left = contents(&target).await;
            let state = |all: &BTreeMap<String, Vec<u8>>| {
                let mut all = all.clone();
                all.retain(|k, _| k.starts_with("state/"));
                all
            };
            assert_eq!(state(&left), state(&live_state));
            // What it says to do works.
            let mut abort = live.args();
            abort.run = None;
            abort.abort = true;
            restore_now(&abort, &archive, &target).await.unwrap();
            restore_now(&live.args(), &archive, &target).await.unwrap();
            noted += 1;
        }
        assert_eq!(read(&archive, data(OLD).as_ref(), MAX).await.unwrap(), OLD);
    }
    assert!(noted > 0 && carried > 0, "{noted} noted, {carried} not");
}

/// The bodies read of the archive's objects.
#[derive(Debug)]
pub(super) struct Reads {
    inner: Store,
    of: Mutex<BTreeMap<String, usize>>,
}
impl Reads {
    pub(super) fn of(inner: &Store) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            of: Mutex::default(),
        })
    }
    pub(super) fn count(&self, key: &str) -> usize {
        self.of.lock().unwrap().get(key).copied().unwrap_or(0)
    }
}
impl std::fmt::Display for Reads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("counted archive")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Reads {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(key, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        key: &Key,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(key, opts).await
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if !opts.head {
            *self.of.lock().unwrap().entry(key.to_string()).or_default() += 1;
        }
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(keys)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// Each file is read once before the clear, though both runs name it, and
/// once more to be copied; into an empty root, and with the flag, only then.
#[tokio::test(start_paused = true)]
async fn an_object_of_both_runs_is_read_once_before_the_clear() {
    let live = Live::new().await;
    for (in_place, skip, before) in [(true, false, 1), (true, true, 0), (false, false, 0)] {
        let (archive, target) = live.forks();
        let archive = Arc::new(Reads {
            inner: archive,
            of: Mutex::default(),
        });
        let target = if in_place {
            target
        } else {
            dynamic(&Arc::new(InMemory::new()))
        };
        let mut args = live.app.args(in_place);
        args.skip_file_bodies = skip;
        let store: Store = archive.clone();
        restore_now(&args, &store, &target).await.unwrap();
        let of = archive.of.lock().unwrap();
        let reads = |body: &[u8]| of.get(data(body).as_ref()).copied().unwrap_or(0);
        assert_eq!([reads(b"a"), reads(b"b"), reads(b"c")], [before + 1; 3]);
        // Only the undo run holds it, which writes it.
        assert_eq!(reads(OLD), 0);
    }
}

/// Stopped at each request, with a damaged object to copy again: aborted
/// while nothing is removed, it leaves the live app as it was; resumed or
/// undone, it ends as one that nothing stopped, and the archive is whole.
async fn stopped(then: Then, part: (usize, usize)) {
    let live = Live::new().await;
    let args = live.args();
    let before = contents(&dynamic(&live.target)).await;
    let whole = {
        let (archive, target) = live.forks();
        restore_now(&args, &archive, &target).await.unwrap();
        contents(&target).await
    };
    let mut went_on = 0;
    for stop in (part.0..).step_by(part.1) {
        let at = format!("stopped at request {stop}");
        let (archive, target) = live.forks();
        damage(&archive, OLD).await;
        let traffic = Traffic::new(stop as u64, Some(stop), None, false);
        if !killed(&args, &archive, &target, &traffic).await.unwrap() {
            assert!(traffic.peak.load(Ordering::SeqCst) > 4);
            break;
        }
        clear_locks(&archive, &target).await;
        let phase = journal(&target)
            .await
            .map(|j| text(&j, "phase").unwrap().to_owned());
        if then == Then::Abort {
            if phase.as_deref() != Some("prepare") {
                if phase.is_none()
                    && optional(&target, "apps/acme/shop/restored")
                        .await
                        .unwrap()
                        .is_none()
                {
                    assert_eq!(
                        contents(&target).await,
                        before,
                        "{at}: written before the fence"
                    );
                }
                continue;
            }
            let mut abort = live.args();
            abort.run = None;
            abort.abort = true;
            restore_now(&abort, &archive, &target).await.expect(&at);
            assert_eq!(contents(&target).await, before, "{at}");
            went_on += 1;
            continue;
        }
        let Some(next) = go_on(&live.app, true, then, &target).await else {
            continue;
        };
        restore_now(&next, &archive, &target)
            .await
            .unwrap_or_else(|e| panic!("{at}: {e:#}"));
        ended(then, &contents(&target).await, &whole, &before, &at);
        assert_eq!(
            read(&archive, data(OLD).as_ref(), MAX).await.unwrap(),
            OLD,
            "{at}"
        );
        went_on += 1;
    }
    assert!(went_on > 10, "{went_on}");
}

macro_rules! stopped {
    ($($name:ident: $then:expr, $part:expr;)*) => {$(
        #[tokio::test(start_paused = true)]
        async fn $name() {
            stopped($then, $part).await;
        }
    )*};
}
stopped! {
    a_stop_before_the_clear_aborts_to_what_was_there_1: Then::Abort, (0, 2);
    a_stop_before_the_clear_aborts_to_what_was_there_2: Then::Abort, (1, 2);
    a_stop_with_a_damaged_object_resumes_1: Then::Resume, (0, 3);
    a_stop_with_a_damaged_object_resumes_2: Then::Resume, (1, 3);
    a_stop_with_a_damaged_object_resumes_3: Then::Resume, (2, 3);
    a_stop_with_a_damaged_object_is_undone_1: Then::Undo, (0, 2);
    a_stop_with_a_damaged_object_is_undone_2: Then::Undo, (1, 2);
}
