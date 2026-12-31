//! Local copies not in use. This is a sample over time. It cannot tell
//! whether the bucket has the same data. Only directory entries and file
//! metadata are read, never SQLite, sidecar contents or the bucket.

use std::collections::BTreeSet;
use std::fs::{self, ReadDir};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Weak};
use std::time::SystemTime;

use super::*;
use crate::metrics::{LocalCopies, LocalScan};
use wasmkeep_storage::files::{ActorFiles, REPLACED, RESTORE, SHM, SIDECAR, SIDECAR_TMP, WAL};

/// Directory entries of one turn: 10,000 a minute for the whole process. With 100,000 actors
/// of three files each, all read twice, a walk takes about an hour.
const PASS: usize = 1_000;
const INDEX_LIMIT: usize = 1024;

/// The FIFO queue is shared by every app. Ten slices of
/// [`PASS`] entries a minute. A slow pass cannot build up credit. The guard
/// goes before the blocking work starts.
async fn turn() {
    use tokio::time::{Instant, sleep_until};
    static NEXT: tokio::sync::Mutex<Option<Instant>> = tokio::sync::Mutex::const_new(None);
    let mut next = NEXT.lock().await;
    if let Some(at) = *next {
        sleep_until(at).await;
    }
    *next = Some(Instant::now() + Duration::from_secs(6));
}

pub(super) struct Monitor {
    pub(super) storage: Storage,
    #[cfg(feature = "test-hooks")]
    pub(super) ahead: std::sync::atomic::AtomicU64,
    #[cfg(feature = "test-hooks")]
    pub(super) low: std::sync::atomic::AtomicBool,
    scan: Mutex<LocalScan>,
    stop: tokio::sync::watch::Sender<bool>,
}

impl Monitor {
    pub(super) fn new(storage: Storage) -> Self {
        Self {
            storage,
            #[cfg(feature = "test-hooks")]
            ahead: Default::default(),
            #[cfg(feature = "test-hooks")]
            low: Default::default(),
            scan: Mutex::default(),
            stop: tokio::sync::watch::Sender::new(false),
        }
    }

    pub(super) fn now(&self) -> SystemTime {
        let now = SystemTime::now();
        #[cfg(feature = "test-hooks")]
        let now = now + Duration::from_secs(self.ahead.load(std::sync::atomic::Ordering::Acquire));
        now
    }

    /// The end of a use of `address` here, on its database's time.
    pub(super) fn used(&self, address: &ActorAddress) {
        let path = self.storage.db_path(address.class(), address.name());
        wasmkeep_storage::ActorFiles::new(path).used(self.now());
    }

    pub(super) fn snapshot(&self) -> LocalScan {
        *self.scan.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn stop(&self) {
        self.stop.send_replace(true);
    }

    pub(super) fn start(&self, service: Weak<ServiceInner>) {
        let mut stop = self.stop.subscribe();
        tokio::spawn(async move {
            let mut walk = Walk::default();
            loop {
                tokio::select! {
                    _ = stop.changed() => return,
                    () = turn() => {}
                }
                let Some(inner) = service.upgrade() else {
                    return;
                };
                let Ok(next) = tokio::task::spawn_blocking(move || advance(&inner, walk)).await
                else {
                    return;
                };
                if let Some(next) = next {
                    walk = next;
                } else {
                    walk = Walk::default();
                    tokio::select! {
                        _ = stop.changed() => return,
                        () = tokio::time::sleep(Duration::from_secs(60)) => {}
                    }
                }
            }
        });
    }
}

/// One slice. Save work even on failure, and publish all four gauges
/// together only at the end. An unreadable directory is not an empty one.
fn advance(inner: &ServiceInner, mut walk: Walk) -> Option<Walk> {
    let monitor = inner.local_copies.as_ref()?;
    let storage = &monitor.storage;
    let root = storage.config().data_dir.join(&storage.state().dir);
    let stopped = || *monitor.stop.borrow() || inner.mailboxes.is_closed();
    let busy = |class: &str, name: &str, db: &Path| {
        let Ok(address) = ActorAddress::new(&inner.tenant, class, name) else {
            return true;
        };
        storage.is_open(db)
            || inner.mailboxes.resident_since(&address).is_some()
            || inner.sockets.reserved_by(&address) != 0
            || inner.rebalance.closing(&address)
            || inner.restore_waits.left(&address).is_some()
            || inner
                .restoring
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(&address)
            || inner
                .moves
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&address)
                .is_some_and(|m| now_ms() < m.until_ms)
            || inner
                .cluster
                .as_ref()
                .is_none_or(|c| c.local_copy_in_use(&address))
    };
    let (entries, stats) = (walk.entries, walk.stats);
    let result = walk.pass(&root, PASS, stopped, busy);
    if stopped() {
        return None;
    }
    let mut scan = monitor.scan.lock().unwrap_or_else(|p| p.into_inner());
    scan.entries += walk.entries - entries;
    scan.stats += walk.stats - stats;
    match result {
        Ok(false) => return Some(walk),
        Ok(true) => scan.last = Some(walk.report()),
        Err(_) => scan.errors += 1,
    }
    None
}

#[cfg(feature = "test-hooks")]
impl ActorService {
    /// Take one slice without waiting for the process timer.
    #[doc(hidden)]
    pub async fn report_local_copies_for_tests(&self) {
        let inner = Arc::clone(&self.inner);
        let _ = tokio::task::spawn_blocking(move || advance(&inner, Walk::default())).await;
    }
}

#[derive(Default)]
struct Walk {
    classes: Option<ReadDir>,
    class: Option<Class>,
    entries: u64,
    stats: u64,
    count: u64,
    bytes: u64,
    oldest: Option<SystemTime>,
}

/// Directory order tells us nothing about a database's neighbours. First
/// remember only names with set-aside files, then visit databases. If the
/// index fills, finish the range through its last retained name and repeat
/// above that name. Even a class with a set-aside per actor fits.
struct Class {
    name: String,
    dir: PathBuf,
    files: ReadDir,
    after: String,
    excluded: BTreeSet<String>,
    more: bool,
    counting: bool,
}

impl Class {
    fn visit(&mut self, file: &str) -> bool {
        if file <= self.after.as_str() {
            return false;
        }
        if self.counting {
            return file.ends_with(".db")
                && (!self.more || self.excluded.last().is_some_and(|end| file <= end.as_str()))
                && !self.excluded.contains(file);
        }
        // An actor name can itself contain ".db.replaced". Only the
        // suffix after the final database extension names a set-aside.
        if let Some((stem, suffix)) = file.rsplit_once(".db")
            && suffix.starts_with(REPLACED)
        {
            let db = format!("{stem}.db");
            if db <= self.after {
                return false;
            }
            self.excluded.insert(db);
            if self.excluded.len() > INDEX_LIMIT {
                self.more = true;
                self.excluded.pop_last();
            }
        }
        false
    }

    fn again(&mut self) -> io::Result<bool> {
        if self.counting {
            if !self.more {
                return Ok(false);
            }
            let Some(end) = self.excluded.pop_last() else {
                return Ok(false);
            };
            self.after = end;
            self.excluded.clear();
            self.more = false;
        }
        self.counting = !self.counting;
        self.files = fs::read_dir(&self.dir)?;
        Ok(true)
    }
}

impl Walk {
    fn pass(
        &mut self,
        root: &Path,
        limit: usize,
        stopped: impl Fn() -> bool,
        busy: impl Fn(&str, &str, &Path) -> bool,
    ) -> io::Result<bool> {
        // Charge transitions and end-of-directory too, including empty classes.
        for _ in 0..limit {
            if stopped() {
                return Ok(false);
            }
            if let Some(class) = &mut self.class {
                let Some(file) = class.files.next() else {
                    match class.again() {
                        Ok(true) => continue,
                        Ok(false) => {}
                        Err(e) if e.kind() == ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                    self.class = None;
                    continue;
                };
                self.entries += 1;
                let file = file?;
                let filename = file.file_name();
                let Some(filename) = filename.to_str() else {
                    continue;
                };
                if !class.visit(filename) {
                    continue;
                }
                let Some(name) = filename
                    .strip_suffix(".db")
                    .and_then(wasmkeep_storage::decode_segment)
                else {
                    continue;
                };
                let db = file.path();
                if let Some((bytes, modified)) = measure(&db, &mut self.stats)?
                    && !busy(&class.name, &name, &db)
                {
                    self.count += 1;
                    self.bytes = self.bytes.saturating_add(bytes);
                    self.oldest = Some(self.oldest.map_or(modified, |t| t.min(modified)));
                }
                continue;
            }
            if self.classes.is_none() {
                match fs::read_dir(root) {
                    Ok(classes) => self.classes = Some(classes),
                    Err(e) if e.kind() == ErrorKind::NotFound => return Ok(true),
                    Err(e) => return Err(e),
                }
            }
            let Some(entry) = self.classes.as_mut().and_then(Iterator::next) else {
                return Ok(true);
            };
            self.entries += 1;
            let entry = entry?;
            let Some(name) = entry
                .file_name()
                .to_str()
                .and_then(wasmkeep_storage::decode_segment)
            else {
                continue;
            };
            match entry.file_type() {
                Ok(t) if t.is_dir() => {}
                Ok(_) => continue,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
            let dir = entry.path();
            let files = match fs::read_dir(&dir) {
                Ok(files) => files,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            self.class = Some(Class {
                name,
                dir,
                files,
                after: String::new(),
                excluded: BTreeSet::new(),
                more: false,
                counting: false,
            });
        }
        Ok(false)
    }

    fn report(&self) -> LocalCopies {
        let now = SystemTime::now();
        LocalCopies {
            count: self.count,
            bytes: self.bytes,
            oldest_seconds: self
                .oldest
                .and_then(|t| now.duration_since(t).ok())
                .unwrap_or_default()
                .as_secs(),
            finished: now
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        }
    }
}

/// At most six metadata probes. Do not follow a link or treat an error as
/// proof that a WAL or temporary file is absent.
fn measure(db: &Path, stats: &mut u64) -> io::Result<Option<(u64, SystemTime)>> {
    let mut stat = |path: &Path| {
        *stats += 1;
        match fs::symlink_metadata(path) {
            Ok(meta) => Ok(Some(meta)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    };
    let Some(meta) = stat(db)?.filter(fs::Metadata::is_file) else {
        return Ok(None);
    };
    let files = ActorFiles::new(db);
    let mut bytes = meta.len();
    for suffix in [WAL, RESTORE, SIDECAR_TMP, SIDECAR, SHM] {
        if let Some(m) = stat(&files.with(suffix))? {
            if !m.is_file()
                || suffix == RESTORE
                || suffix == SIDECAR_TMP
                || (suffix == WAL && m.len() != 0)
            {
                return Ok(None);
            }
            bytes = bytes.saturating_add(m.len());
        }
    }
    Ok(Some((bytes, meta.modified()?)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn walk(root: &Path, limit: usize) -> LocalCopies {
        let mut walk = Walk::default();
        for _ in 0..1000 {
            let before = walk.entries;
            let done = walk.pass(root, limit, || false, |_, _, _| false).unwrap();
            assert!(walk.entries - before <= limit as u64);
            if done {
                return walk.report();
            }
        }
        panic!("walk did not finish")
    }

    #[test]
    fn local_copies_leave_every_file_alone_and_skip_wal_and_set_aside() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        fs::create_dir(&dir).unwrap();
        for name in ["one", "wal", "old", "older", "orphan", "partial"] {
            fs::write(dir.join(format!("{name}.db")), b"data").unwrap();
            fs::write(dir.join(format!("{name}.db.replica")), b"side").unwrap();
        }
        fs::write(dir.join("one.db-wal"), b"").unwrap();
        fs::write(dir.join("one.db-shm"), b"shm").unwrap();
        fs::write(dir.join("wal.db-wal"), b"pending").unwrap();
        fs::write(dir.join("old.db.replaced"), b"old").unwrap();
        fs::write(dir.join("older.db.replaced.123"), b"older").unwrap();
        fs::write(dir.join("orphan.db.replaced.42-wal"), b"wal").unwrap();
        fs::write(dir.join("partial.db.restore"), b"busy").unwrap();
        fs::write(dir.join("alone.db.replica"), b"side").unwrap();
        let snapshot = || {
            fs::read_dir(&dir)
                .unwrap()
                .map(|file| {
                    let file = file.unwrap();
                    (
                        file.file_name(),
                        (
                            fs::read(file.path()).unwrap(),
                            file.metadata().unwrap().modified().unwrap(),
                        ),
                    )
                })
                .collect::<BTreeMap<_, _>>()
        };
        let before = snapshot();
        let result = walk(root.path(), 2);
        assert_eq!((result.count, result.bytes), (1, 11));
        assert_eq!(snapshot(), before);
    }

    #[test]
    fn local_copies_distinguish_actor_names_and_measure_age_at_completion() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        fs::create_dir(&dir).unwrap();
        let first = fs::File::create(dir.join("one.db")).unwrap();
        first
            .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(60))
            .unwrap();
        fs::write(dir.join("one.db.replaced.1.db"), b"x").unwrap();
        let result = walk(root.path(), 1);
        assert_eq!((result.count, result.bytes), (2, 1));
        assert_eq!(result.oldest_seconds, result.finished - 60);
    }

    #[test]
    fn local_copies_stop_before_another_entry() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("t")).unwrap();
        let mut cursor = Walk::default();
        assert!(
            !cursor
                .pass(root.path(), PASS, || true, |_, _, _| false)
                .unwrap()
        );
        assert_eq!(cursor.entries, 0);
        assert!(cursor.classes.is_none());
    }

    #[test]
    fn local_copies_resume_inside_a_class_and_tolerate_churn() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        fs::create_dir(&dir).unwrap();
        for i in 0..1100 {
            fs::write(dir.join(format!("{i}.db")), b"x").unwrap();
        }
        let mut cursor = Walk::default();
        assert!(
            !cursor
                .pass(root.path(), 10, || false, |_, _, _| false)
                .unwrap()
        );
        assert!(cursor.entries <= 10);
        fs::remove_file(dir.join("5.db")).unwrap();
        fs::write(dir.join("new.db"), b"new").unwrap();
        while !cursor
            .pass(root.path(), 100, || false, |_, _, _| false)
            .unwrap()
        {
            assert!(cursor.entries < 5000);
        }
        let result = walk(root.path(), 37);
        assert_eq!((result.count, result.bytes), (1100, 1102));
    }

    #[test]
    fn local_copies_bound_the_set_aside_index_without_losing_other_names() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        fs::create_dir(&dir).unwrap();
        for i in 0..=INDEX_LIMIT {
            fs::write(dir.join(format!("x{i}.db.replaced.1")), b"old").unwrap();
            fs::write(dir.join(format!("x{i}.db")), b"x").unwrap();
        }
        for name in ["a", "x32a", "z"] {
            fs::write(dir.join(format!("{name}.db")), b"x").unwrap();
        }
        let result = walk(root.path(), 100);
        assert_eq!((result.count, result.bytes), (3, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn local_copies_share_turns_across_apps() {
        let start = tokio::time::Instant::now();
        for _ in 0..=10 {
            turn().await;
        }
        assert!(start.elapsed() >= Duration::from_secs(60));
    }
}
