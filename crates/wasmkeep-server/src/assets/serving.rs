//! Host-only serving. The request can select an index entry, never a disk or bucket key.
use super::*;
use bytes::Bytes;
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::{Request, Response, StatusCode};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

/// Bucket downloads of contents to keep, at once, per process. One more answers 503.
const FETCH_SLOTS: usize = 32;
/// Contents larger than the disk budget verified in memory at once, per process.
const STAGE_SLOTS: usize = 8;
/// Largest content verified in memory when it cannot be kept on disk; larger is 503.
const STAGE_MAX: u64 = 1024 * 1024;
/// Longest a response may read a kept file: a reader making only occasional progress
/// cannot pin an entry, and so the budget, for longer. A reader making none is closed
/// by the connection's write timeout.
// TODO: a per-app bound on concurrent asset responses, so one app's slow readers
// cannot pin the whole process budget within this lifetime.
const MAX_RESPONSE: std::time::Duration = std::time::Duration::from_secs(600);

/// One disk budget and LRU for a process; keys include the app's directory.
///
/// Every byte on disk is counted before it is written: `bytes` for kept files,
/// `reserved` for downloads in flight, and `bytes + reserved` never passes `limit`.
/// A reservation belongs to one path (`fetching`) from before the download until the
/// renamed file is admitted, and startup registration never deletes or admits a path
/// a fetch owns. A file being read is pinned and never evicted, so no unlinked file is
/// left open. A content larger than `limit` never touches the disk: up to
/// [`STAGE_MAX`] it is verified whole in memory before a byte is sent, beyond it is 503.
#[derive(Debug)]
pub struct Cache {
    limit: u64,
    stage_max: u64,
    #[cfg(test)]
    before_hash: Option<fn(&Cache)>,
    /// Runs on the blocking thread before each write of a download.
    #[cfg(test)]
    before_write: Option<fn()>,
    inner: std::sync::Mutex<Entries>,
    fetch: std::sync::Mutex<HashMap<PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    slots: Arc<tokio::sync::Semaphore>,
    stages: Arc<tokio::sync::Semaphore>,
}
#[derive(Debug, Default)]
struct Entries {
    files: HashMap<PathBuf, Entry>,
    /// Least recently used first.
    order: std::collections::BTreeMap<u64, PathBuf>,
    /// Paths a reservation owns: a download, rename or admission in progress.
    fetching: std::collections::HashSet<PathBuf>,
    registered: std::collections::HashSet<PathBuf>,
    tick: u64,
    bytes: u64,
    reserved: u64,
}
#[derive(Debug)]
struct Entry {
    size: u64,
    used: u64,
    labels: Arc<str>,
    /// Cloned by each reader; an entry with readers is not evicted.
    pin: Arc<()>,
}
impl Entries {
    fn insert(&mut self, path: PathBuf, size: u64, labels: &Arc<str>) -> Arc<()> {
        self.tick += 1;
        let used = self.tick;
        self.bytes += size;
        self.order.insert(used, path.clone());
        let pin = Arc::new(());
        self.files.insert(
            path,
            Entry {
                size,
                used,
                labels: labels.clone(),
                pin: pin.clone(),
            },
        );
        crate::metrics::asset_cache_add(labels, size);
        pin
    }
}
/// Why a content could not be served. The response stays a generic 503.
#[derive(Debug)]
enum FetchError {
    /// No room in the budget, or no fetch slot, for now.
    Busy,
    /// Larger than the disk budget and than what is verified in memory.
    Oversized,
    /// The bucket could not give the content.
    Unavailable(object_store::Error),
    /// The bytes do not match the index's size or digest.
    DigestMismatch,
    /// The kept file's size differs from the index's.
    SizeDiffers,
    Disk(std::io::Error),
    /// The download's task panicked; its reservation was released on unwind.
    Panicked,
}
impl FetchError {
    fn reason(&self) -> &'static str {
        match self {
            Self::Busy => "busy",
            Self::Oversized => "oversized",
            Self::Unavailable(_) => "unavailable",
            Self::DigestMismatch => "digest_mismatch",
            Self::SizeDiffers => "size_differs",
            Self::Disk(_) => "disk",
            Self::Panicked => "panicked",
        }
    }
}
impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => f.write_str("asset cache budget or fetch slots in use"),
            Self::Oversized => {
                f.write_str("content larger than --assets-cache-bytes and than an in-memory check")
            }
            Self::Unavailable(e) => write!(f, "bucket: {e}"),
            Self::DigestMismatch => f.write_str("content does not match its digest"),
            Self::SizeDiffers => f.write_str("cached content size differs from index"),
            Self::Disk(e) => write!(f, "disk: {e}"),
            Self::Panicked => f.write_str("download task panicked"),
        }
    }
}
/// Bytes counted in `reserved`, and ownership of `path`, until dropped or committed.
/// It lives in the download's own task, which awaits every filesystem operation to
/// completion: it is never dropped while a write still holds the file.
struct Reservation {
    cache: Arc<Cache>,
    size: u64,
    path: PathBuf,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut entries = self.cache.lock();
        entries.reserved -= self.size;
        entries.fetching.remove(&self.path);
    }
}
/// A content ready to serve.
enum Opened {
    /// A kept file, pinned while it is read.
    File(tokio::fs::File, Arc<()>),
    /// A content larger than the disk budget, verified whole in memory.
    Staged(Bytes),
}
impl Cache {
    pub fn new(limit: u64) -> Arc<Self> {
        Self::with_slots(limit, FETCH_SLOTS)
    }
    pub(crate) fn with_slots(limit: u64, slots: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            stage_max: STAGE_MAX,
            #[cfg(test)]
            before_hash: None,
            #[cfg(test)]
            before_write: None,
            inner: Default::default(),
            fetch: Default::default(),
            slots: Arc::new(tokio::sync::Semaphore::new(slots)),
            stages: Arc::new(tokio::sync::Semaphore::new(STAGE_SLOTS)),
        })
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Entries> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }
    /// Evicts unpinned entries, least recently used first, until `needed` more bytes fit.
    /// The unlink stays under the lock: a later fetch of the same digest cannot race it.
    fn evict(&self, entries: &mut Entries, needed: u64) -> std::io::Result<()> {
        while entries
            .bytes
            .saturating_add(entries.reserved)
            .saturating_add(needed)
            > self.limit
        {
            let Some(old) = entries
                .order
                .values()
                .find(|p| {
                    entries
                        .files
                        .get(*p)
                        .is_some_and(|e| Arc::strong_count(&e.pin) == 1)
                })
                .cloned()
            else {
                break;
            };
            remove_if_present(&old)?;
            let Some(entry) = entries.files.remove(&old) else {
                continue;
            };
            entries.order.remove(&entry.used);
            entries.bytes -= entry.size;
            crate::metrics::asset_cache_remove(&entry.labels, entry.size);
        }
        Ok(())
    }
    fn fits(&self, entries: &Entries, size: u64) -> bool {
        entries
            .bytes
            .saturating_add(entries.reserved)
            .saturating_add(size)
            <= self.limit
    }
    /// Counts `size` bytes for `path` before they are written; `None` when they do not fit.
    fn reserve(
        self: &Arc<Self>,
        size: u64,
        may_evict: bool,
        path: &std::path::Path,
    ) -> std::io::Result<Option<Reservation>> {
        let mut entries = self.lock();
        if may_evict {
            // Evict only when it is enough: a refused fetch must not empty the cache.
            let evictable: u64 = entries
                .files
                .values()
                .filter(|e| Arc::strong_count(&e.pin) == 1)
                .map(|e| e.size)
                .sum();
            if entries
                .bytes
                .saturating_add(entries.reserved)
                .saturating_add(size)
                .saturating_sub(evictable)
                > self.limit
            {
                return Ok(None);
            }
            self.evict(&mut entries, size)?;
        }
        if !self.fits(&entries, size) {
            return Ok(None);
        }
        entries.reserved += size;
        entries.fetching.insert(path.to_path_buf());
        Ok(Some(Reservation {
            cache: self.clone(),
            size,
            path: path.to_path_buf(),
        }))
    }
    /// Turns a reservation into the kept file at its path, and pins it for the caller.
    fn commit(&self, mut reservation: Reservation, labels: &Arc<str>) -> Arc<()> {
        let mut entries = self.lock();
        let path = reservation.path.clone();
        let pin = match entries.files.get(&path) {
            Some(entry) => entry.pin.clone(),
            None => {
                entries.reserved -= reservation.size;
                let size = std::mem::take(&mut reservation.size);
                entries.insert(path, size, labels)
            }
        };
        drop(entries);
        // Releases the path; its bytes, if any are left, after the lock.
        drop(reservation);
        pin
    }
    /// Deletes `path` unless a fetch owns it or it is kept; under the lock, so neither
    /// can begin in between.
    fn remove_unowned(&self, path: &std::path::Path) -> std::io::Result<()> {
        let entries = self.lock();
        if entries.fetching.contains(path) || entries.files.contains_key(path) {
            return Ok(());
        }
        remove_if_present(path)
    }
    fn register(&self, dir: &std::path::Path, labels: &Arc<str>) -> std::io::Result<()> {
        use std::io::Read;
        wasmkeep_storage::private::create_dir_all(dir)?;
        let first_start = self.lock().registered.insert(dir.to_path_buf());
        for file in std::fs::read_dir(dir)? {
            let file = file?;
            let name = file.file_name();
            let name = name.to_string_lossy();
            if !valid_digest(&name) {
                if first_start
                    && (name.starts_with(".fetch-") || name.starts_with(".indexes-"))
                    && file.file_type()?.is_file()
                {
                    std::fs::remove_file(file.path())?;
                }
                continue;
            }
            let path = file.path();
            {
                let entries = self.lock();
                if entries.files.contains_key(&path) || entries.fetching.contains(&path) {
                    continue;
                }
            }
            let meta = match file.metadata() {
                Ok(meta) => meta,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            if !file.file_type()?.is_file() || meta.len() > self.limit {
                self.remove_unowned(&path)?;
                continue;
            }
            #[cfg(test)]
            if let Some(hook) = self.before_hash {
                hook(self);
            }
            let mut hash = sha2::Sha256::new();
            let mut input = match std::fs::File::open(&path) {
                Ok(input) => input,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let mut buf = [0u8; 64 * 1024];
            loop {
                let n = input.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hash.update(&buf[..n]);
            }
            if format!("{:x}", hash.finalize()) != name {
                self.remove_unowned(&path)?;
                continue;
            }
            let mut entries = self.lock();
            // A fetch may own this path now (it renames over it and admits it itself),
            // or a concurrent fetch/register may already have admitted it.
            if entries.files.contains_key(&path)
                || entries.fetching.contains(&path)
                || !path.is_file()
            {
                continue;
            }
            self.evict(&mut entries, meta.len())?;
            if !self.fits(&entries, meta.len()) {
                // Downloads in flight or files being read hold the budget: drop this
                // copy, still under the lock, so no fetch can take the path meanwhile.
                remove_if_present(&path)?;
                continue;
            }
            entries.insert(path, meta.len(), labels);
        }
        Ok(())
    }
    /// A pinned kept entry for `path`, touched in the LRU.
    fn hit(
        &self,
        path: &std::path::Path,
        content: &Content,
    ) -> Result<Option<Arc<()>>, FetchError> {
        let mut entries = self.lock();
        entries.tick += 1;
        let tick = entries.tick;
        let Some(entry) = entries.files.get_mut(path) else {
            return Ok(None);
        };
        if entry.size != content.size {
            return Err(FetchError::SizeDiffers);
        }
        let (old, pin) = (std::mem::replace(&mut entry.used, tick), entry.pin.clone());
        entries.order.remove(&old);
        entries.order.insert(tick, path.to_path_buf());
        Ok(Some(pin))
    }
    async fn open(
        self: &Arc<Self>,
        state: &State,
        source: &Deployed,
        content: &Content,
        prefetch: bool,
    ) -> Result<Opened, FetchError> {
        if content.size > self.limit {
            return if prefetch {
                Err(FetchError::Busy)
            } else {
                self.stage(state, source, content).await
            };
        }
        let path = state.dir.join(&content.digest);
        // Hits do not acquire a download lock or wait for any bucket request.
        // The pin is taken under the lock, so the file can be opened outside it.
        if let Some(pin) = self.hit(&path, content)? {
            return open_pinned(&path, pin).await;
        }
        let fetch_lock = {
            let mut paths = self.fetch.lock().unwrap_or_else(|p| p.into_inner());
            paths.retain(|_, lock| lock.strong_count() != 0);
            paths
                .entry(path.clone())
                .or_default()
                .upgrade()
                .unwrap_or_else(|| {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    paths.insert(path.clone(), Arc::downgrade(&lock));
                    lock
                })
        };
        // The download runs in its own task, which owns the digest's lock, the
        // reservation and the file: a request that goes away leaves it to finish (and
        // fill the cache), so nothing is released while a write still holds the file.
        let fill = tokio::spawn({
            let (cache, state, source, content) =
                (self.clone(), state.clone(), source.clone(), content.clone());
            async move {
                let _fetch = fetch_lock.lock_owned().await;
                cache.fill(&state, &source, &content, path, prefetch).await
            }
        });
        fill.await.unwrap_or(Err(FetchError::Panicked))
    }
    /// The digest's download, under its fetch lock.
    async fn fill(
        self: &Arc<Self>,
        state: &State,
        source: &Deployed,
        content: &Content,
        path: PathBuf,
        prefetch: bool,
    ) -> Result<Opened, FetchError> {
        // The preceding fetch may have filled this path while we waited.
        if let Some(pin) = self.hit(&path, content)? {
            return open_pinned(&path, pin).await;
        }
        let dir = state.dir.clone();
        tokio::task::spawn_blocking(move || wasmkeep_storage::private::create_dir_all(&dir))
            .await
            .map_err(|e| FetchError::Disk(std::io::Error::other(e)))?
            .map_err(FetchError::Disk)?;
        // The slot comes first: a request refused for lack of one evicts nothing.
        let _slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| FetchError::Busy)?;
        // Prefetch never evicts an entry to make room for a cold one.
        let reservation = self
            .reserve(content.size, !prefetch, &path)
            .map_err(FetchError::Disk)?
            .ok_or(FetchError::Busy)?;
        // A restart never trusts a cached object until its size and digest are checked.
        if verify_disk(&path, content).await {
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(FetchError::Disk)?;
            let pin = self.commit(reservation, &state.labels);
            return Ok(Opened::File(file, pin));
        }
        // Removed on any exit before the rename. Declared after the reservation, so it
        // is unlinked first; the file is only ever written on a blocking thread awaited
        // here, so it is closed before either is dropped.
        let temporary = tempfile::Builder::new()
            .prefix(".fetch-")
            .tempfile_in(&state.dir)
            .map_err(FetchError::Disk)?;
        let mut file = temporary.reopen().map_err(FetchError::Disk)?;
        let mut stream = fetch(state, source, content).await?.into_stream();
        let result = async {
            let mut hash = sha2::Sha256::new();
            let mut size = 0u64;
            while let Some(chunk) = stream.try_next().await.map_err(FetchError::Unavailable)? {
                size += chunk.len() as u64;
                if size > content.size {
                    return Err(FetchError::DigestMismatch);
                }
                hash.update(&chunk);
                #[cfg(test)]
                let hook = self.before_write;
                file = tokio::task::spawn_blocking(move || {
                    use std::io::Write;
                    #[cfg(test)]
                    if let Some(hook) = hook {
                        hook();
                    }
                    file.write_all(&chunk).map(|()| file)
                })
                .await
                .map_err(|_| FetchError::Panicked)?
                .map_err(FetchError::Disk)?;
            }
            if size != content.size || format!("{:x}", hash.finalize()) != content.digest {
                return Err(FetchError::DigestMismatch);
            }
            tokio::task::spawn_blocking(move || {
                use std::io::Seek;
                file.rewind().map(|()| file)
            })
            .await
            .map_err(|_| FetchError::Panicked)?
            .map_err(FetchError::Disk)
        }
        .await;
        // `fetch` counted its own failures; these are the download's.
        crate::metrics::asset_fetch(
            &state.labels,
            match &result {
                Ok(_) => "ok",
                Err(FetchError::DigestMismatch) => "digest_mismatch",
                Err(_) => "unavailable",
            },
        );
        let file = result?;
        // The reservation owns the path, so registration neither deletes nor admits it
        // between the rename and the commit.
        temporary
            .persist(&path)
            .map_err(|e| FetchError::Disk(e.error))?;
        let pin = self.commit(reservation, &state.labels);
        Ok(Opened::File(tokio::fs::File::from_std(file), pin))
    }
    /// A content larger than the disk budget, verified whole in memory before any byte
    /// is sent; beyond [`STAGE_MAX`] it is refused.
    async fn stage(
        &self,
        state: &State,
        source: &Deployed,
        content: &Content,
    ) -> Result<Opened, FetchError> {
        if content.size > self.stage_max {
            return Err(FetchError::Oversized);
        }
        let _permit = self
            .stages
            .clone()
            .try_acquire_owned()
            .map_err(|_| FetchError::Busy)?;
        let mut stream = fetch(state, source, content).await?.into_stream();
        let result = async {
            let mut bytes = Vec::with_capacity(content.size as usize);
            while let Some(chunk) = stream.try_next().await.map_err(FetchError::Unavailable)? {
                if bytes.len() as u64 + chunk.len() as u64 > content.size {
                    return Err(FetchError::DigestMismatch);
                }
                bytes.extend_from_slice(&chunk);
            }
            if bytes.len() as u64 != content.size || digest(&bytes) != content.digest {
                return Err(FetchError::DigestMismatch);
            }
            Ok(Bytes::from(bytes))
        }
        .await;
        crate::metrics::asset_fetch(
            &state.labels,
            match &result {
                Ok(_) => "ok",
                Err(FetchError::DigestMismatch) => "digest_mismatch",
                Err(_) => "unavailable",
            },
        );
        result.map(Opened::Staged)
    }
}
fn remove_if_present(path: &std::path::Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
async fn open_pinned(path: &std::path::Path, pin: Arc<()>) -> Result<Opened, FetchError> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(FetchError::Disk)?;
    Ok(Opened::File(file, pin))
}
/// The bucket's object for `content`, its size checked against the index.
async fn fetch(
    state: &State,
    source: &Deployed,
    content: &Content,
) -> Result<object_store::GetResult, FetchError> {
    let object = match source.app.asset_content(&content.digest).await {
        Ok(object) => object,
        Err(e) => {
            crate::metrics::asset_fetch(&state.labels, "unavailable");
            return Err(FetchError::Unavailable(e));
        }
    };
    if object.meta.size != content.size {
        crate::metrics::asset_fetch(&state.labels, "digest_mismatch");
        return Err(FetchError::DigestMismatch);
    }
    Ok(object)
}
type BodyError = wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;
async fn verify_disk(path: &std::path::Path, content: &Content) -> bool {
    let Ok(mut file) = tokio::fs::File::open(path).await else {
        return false;
    };
    if !file
        .metadata()
        .await
        .is_ok_and(|m| m.is_file() && m.len() == content.size)
    {
        return false;
    }
    let mut hash = sha2::Sha256::new();
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        match file.read(&mut buffer).await {
            Ok(0) => break,
            Ok(n) => hash.update(&buffer[..n]),
            Err(_) => return false,
        }
    }
    format!("{:x}", hash.finalize()) == content.digest
}

/// A verified index and its app-scoped bucket source. Never exposed to a guest.
#[derive(Clone, Debug)]
pub struct Deployed {
    pub index: Arc<Index>,
    pub previous: Option<Arc<Index>>,
    pub app: crate::apps::AppRef,
}
#[derive(Clone, Debug)]
pub struct State {
    current: Option<Deployed>,
    local: Option<Arc<Local>>,
    previous: Option<Arc<Index>>,
    dir: PathBuf,
    cache: Arc<Cache>,
    labels: Arc<str>,
    /// Bounds the WARN lines a client can cause by asking for failing contents.
    warns: Arc<crate::warn_limit::WarnLimit>,
}
impl State {
    pub fn new(
        current: Option<Deployed>,
        dir: PathBuf,
        cache: Arc<Cache>,
        labels: Arc<str>,
    ) -> Self {
        let mut state = Self {
            local: None,
            previous: current.as_ref().and_then(|d| d.previous.clone()),
            current,
            dir,
            cache,
            labels,
            warns: crate::warn_limit::WarnLimit::new("asset fetch failed"),
        };
        if let Ok(bytes) = std::fs::read(state.record())
            && let Some((old, previous)) = read_record(&bytes)
        {
            let now = state.current.as_ref().map(|d| d.index.clone());
            state.previous = if old == now { previous } else { old };
        }
        state
    }
    pub fn with_local(mut self, local: Option<Arc<Local>>) -> Self {
        if local.is_some() {
            self.current = None;
            self.previous = None;
        }
        self.local = local;
        self
    }
    fn index(&self) -> Option<Arc<Index>> {
        self.local
            .as_ref()
            .map(|l| l.index())
            .or_else(|| self.current.as_ref().map(|d| d.index.clone()))
    }
    fn record(&self) -> PathBuf {
        self.dir.join("indexes")
    }
    pub(crate) fn switched(&self, current: Option<Deployed>) -> std::io::Result<Self> {
        let next = Self {
            previous: self.current.as_ref().map(|d| d.index.clone()),
            current,
            ..self.clone()
        };
        next.persist()?;
        Ok(next)
    }
    pub(crate) fn initialize(&self) -> std::io::Result<()> {
        if self.local.is_some() {
            return Ok(());
        }
        if self.dir.exists() {
            self.cache.register(&self.dir, &self.labels)?;
        }
        self.persist()
    }
    pub(crate) fn persist(&self) -> std::io::Result<()> {
        if self.current.is_none() && self.previous.is_none() && !self.record().exists() {
            return Ok(());
        }
        wasmkeep_storage::private::create_dir_all(&self.dir)?;
        let mut bytes = Vec::new();
        for index in [
            self.current.as_ref().map(|d| &d.index),
            self.previous.as_ref(),
        ] {
            let data = index.map(|i| i.bytes()).unwrap_or_default();
            bytes.extend_from_slice(&(data.len() as u64).to_le_bytes());
            bytes.extend(data);
        }
        use std::io::Write;
        let mut file = tempfile::Builder::new()
            .prefix(".indexes-")
            .tempfile_in(&self.dir)?;
        file.write_all(&bytes)?;
        file.as_file().sync_all()?;
        file.persist(self.record()).map_err(|e| e.error)?;
        std::fs::File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
    /// Best-effort prefetch never evicts an entry to make room for a cold one.
    pub(crate) fn prefetch(self: Arc<Self>) {
        if self.current.is_none() {
            return;
        }
        // apply_deployed also supports callers on ordinary threads. Prefetch is optional.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            let Some(source) = &self.current else {
                return;
            };
            for content in source.index.files.values().flat_map(File::contents) {
                let full = !self.cache.fits(&self.cache.lock(), content.size);
                if full {
                    continue;
                }
                let _ = self.cache.open(&self, source, content, true).await;
            }
        });
    }
    /// Headers the front must retain for an unmatched asset request.
    pub(crate) fn front_headers<B>(&self, req: &Request<B>) -> (bool, bool, bool) {
        let Some(index) = self.index() else {
            return (false, false, false);
        };
        let Some(path) = request_path(req.uri().path()) else {
            return (false, false, false);
        };
        if !eligible(req) || under(&index.front_first, &path) {
            return (false, false, false);
        }
        (
            index.not_found == "spa",
            under(&index.immutable, &path),
            true,
        )
    }
    pub async fn answer<B>(&self, req: &Request<B>) -> Option<Response<HyperOutgoingBody>> {
        let index = self.index()?;
        let raw = req.uri().path();
        // Check aliases even on non-GET requests, before sending anything to code.
        if let Some(decoded) = decode(raw.trim_start_matches('/'))
            && ["actor/", "_wasmkeep/"]
                .iter()
                .any(|p| decoded.starts_with(p) && !raw.starts_with(&format!("/{p}")))
        {
            return Some(crate::http::text_response(
                StatusCode::BAD_REQUEST,
                "reserved path spelling\n",
            ));
        }
        let path = request_path(raw)?;
        if under(&index.front_first, &path) || !eligible(req) {
            return None;
        }
        if let Some((status, location)) = index
            .site
            .as_ref()
            .and_then(|site| site.location(&path, req.uri().query()))
        {
            return redirect(&self.labels, status, location);
        }
        let mut name = path.clone();
        let mut chosen_index = index.as_ref();
        if path.is_empty() || path.ends_with('/') {
            name.push_str("index.html");
        }
        let mut file = index.files.get(&name);
        if file.is_none()
            && under(&index.immutable, &name)
            && let Some(previous) = &self.previous
            && under(&previous.immutable, &name)
        {
            file = previous.files.get(&name);
            chosen_index = previous;
        }
        if file.is_none()
            && !path.ends_with('/')
            && index.files.contains_key(&format!("{path}/index.html"))
        {
            let location = format!(
                "{}/{}",
                raw,
                req.uri()
                    .query()
                    .map(|q| format!("?{q}"))
                    .unwrap_or_default()
            );
            return redirect(&self.labels, 308, location);
        }
        // The address may be that of another file in the next version, and nothing refuses it.
        let mut by_its_name = true;
        if file.is_none() && index.html_extension() && !path.is_empty() && !path.ends_with('/') {
            name.push_str(".html");
            file = index.files.get(&name);
            by_its_name = false;
        }
        let mut status = 200;
        let mut outcome = "ok";
        let mut cache_control = if by_its_name && under(&chosen_index.immutable, &name) {
            "public, max-age=31536000, immutable"
        } else {
            "public, max-age=0, must-revalidate"
        };
        let mut navigation_vary = false;
        let stand_in = file.is_none();
        if stand_in {
            match index.not_found.as_str() {
                "spa" if navigation(req, &path) => {
                    name = "index.html".into();
                    file = index.files.get(&name);
                    cache_control = "no-cache";
                    navigation_vary = true;
                    outcome = "spa";
                }
                "404" => {
                    name = "404.html".into();
                    file = index.files.get(&name);
                    status = 404;
                    cache_control = "no-store";
                    outcome = "not_found";
                }
                _ => {
                    crate::metrics::asset_request(&self.labels, "to_front");
                    return None;
                }
            }
        }
        let Some(file) = file else {
            let mut response = crate::http::text_response(
                StatusCode::NOT_FOUND,
                if req.method() == hyper::Method::HEAD {
                    ""
                } else {
                    "not found\n"
                },
            );
            response.headers_mut().insert(
                "cache-control",
                hyper::header::HeaderValue::from_static("no-store"),
            );
            response.headers_mut().insert(
                "content-length",
                hyper::header::HeaderValue::from_static("10"),
            );
            crate::metrics::asset_request(&self.labels, "not_found");
            return Some(response);
        };
        // Dev files can change between polls. Snapshot bytes before deriving
        // headers/ranges so even a concurrent rewrite cannot truncate the body.
        let local_bytes = if let Some(local) = &self.local {
            let read = async {
                let input = local.open(&name)?;
                let mut input = tokio::fs::File::from_std(input).take(MAX_FILE + 1);
                let mut bytes = Vec::new();
                input.read_to_end(&mut bytes).await?;
                Ok::<_, std::io::Error>(bytes)
            }
            .await;
            match read {
                Ok(bytes) if bytes.len() as u64 <= MAX_FILE => Some(Bytes::from(bytes)),
                _ => return Some(unavailable(&self.labels)),
            }
        } else {
            None
        };
        let mut local_file;
        let file = if let Some(bytes) = &local_bytes {
            local_file = file.clone();
            local_file.identity = Content {
                digest: digest(bytes),
                size: bytes.len() as u64,
            };
            local_file.br = None;
            local_file.gzip = None;
            &local_file
        } else {
            file
        };
        let plain_tag = etag(&file.identity);
        let range = if status == 200 && header(req, "if-range").is_none_or(|h| h == plain_tag) {
            header(req, "range").and_then(|h| byte_range(h, file.identity.size))
        } else {
            None
        };
        let (encoding, content) = if range.is_some() {
            ("identity", &file.identity)
        } else {
            match negotiate(req, file) {
                Some(selected) => selected,
                None => {
                    let mut res = empty(406);
                    res.headers_mut().insert(
                        "vary",
                        hyper::header::HeaderValue::from_static("Accept-Encoding"),
                    );
                    res.headers_mut().insert(
                        "cache-control",
                        hyper::header::HeaderValue::from_static("no-store"),
                    );
                    return Some(res);
                }
            }
        };
        let tag = etag(content);
        let vary = match (file.br.is_some() || file.gzip.is_some(), navigation_vary) {
            (true, true) => Some("Accept-Encoding, Sec-Fetch-Mode, Accept"),
            (true, false) => Some("Accept-Encoding"),
            (false, true) => Some("Sec-Fetch-Mode, Accept"),
            _ => None,
        };
        let mut response = empty(status);
        let headers = response.headers_mut();
        headers.insert("etag", tag.parse().ok()?);
        headers.insert("cache-control", cache_control.parse().ok()?);
        headers.insert("content-type", file.content_type.parse().ok()?);
        headers.insert(
            "x-content-type-options",
            hyper::header::HeaderValue::from_static("nosniff"),
        );
        headers.insert(
            "accept-ranges",
            hyper::header::HeaderValue::from_static("bytes"),
        );
        if let Some(vary) = vary {
            headers.insert("vary", vary.parse().ok()?);
        }
        if status == 200
            && req
                .headers()
                .get_all("if-none-match")
                .iter()
                .filter_map(|v| v.to_str().ok())
                .flat_map(|v| v.split(','))
                .any(|v| {
                    let v = v.trim();
                    v == "*" || v.strip_prefix("W/").unwrap_or(v) == tag
                })
        {
            if let Some(site) = &index.site {
                site.apply(&path, stand_in, response.headers_mut());
            }
            *response.status_mut() = StatusCode::NOT_MODIFIED;
            crate::metrics::asset_request(&self.labels, "not_modified");
            return Some(response);
        }
        let (start, length) = match range {
            Some(Err(())) => {
                *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                response.headers_mut().insert(
                    "content-range",
                    format!("bytes */{}", file.identity.size).parse().ok()?,
                );
                return Some(response);
            }
            Some(Ok((start, end))) => {
                *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                response.headers_mut().insert(
                    "content-range",
                    format!("bytes {start}-{end}/{}", file.identity.size)
                        .parse()
                        .ok()?,
                );
                outcome = "partial";
                (start, end - start + 1)
            }
            None => {
                if encoding != "identity" {
                    response
                        .headers_mut()
                        .insert("content-encoding", encoding.parse().ok()?);
                }
                (0, content.size)
            }
        };
        response
            .headers_mut()
            .insert("content-length", length.into());
        if let Some(site) = &index.site {
            site.apply(&path, stand_in, response.headers_mut());
        }
        if let Some(bytes) = local_bytes {
            if req.method() != hyper::Method::HEAD {
                *response.body_mut() = http_body_util::Full::new(
                    bytes.slice(start as usize..(start + length) as usize),
                )
                .map_err(|never| match never {})
                .boxed_unsync();
                crate::metrics::asset_bytes(&self.labels, encoding, length);
            }
        } else {
            // A range of a content the disk cannot keep would download all of it for
            // a part each time: refused, as is anything else not verified first.
            let opened = if outcome == "partial" && content.size > self.cache.limit {
                Err(FetchError::Oversized)
            } else {
                self.cache
                    .open(self, self.current.as_ref()?, content, false)
                    .await
            };
            let opened = match opened {
                Ok(opened) => opened,
                Err(error) => {
                    if self.warns.allow(&self.labels, error.reason()) {
                        tracing::warn!(
                            app = %self.labels,
                            digest = %content.digest,
                            reason = error.reason(),
                            %error,
                            "asset fetch failed"
                        );
                    }
                    let mut res = unavailable(&self.labels);
                    if let Some(vary) = vary {
                        res.headers_mut().insert("vary", vary.parse().ok()?);
                    }
                    if req.method() == hyper::Method::HEAD {
                        *res.body_mut() = empty(503).into_body();
                    }
                    return Some(res);
                }
            };
            if req.method() == hyper::Method::HEAD {
                crate::metrics::asset_request(&self.labels, outcome);
                return Some(response);
            }
            match opened {
                Opened::File(mut file, pin) => {
                    if file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
                        return Some(unavailable(&self.labels));
                    }
                    // The pin travels with the body: the entry stays until the reader is
                    // done, or until MAX_RESPONSE ends the response.
                    let deadline = tokio::time::Instant::now() + MAX_RESPONSE;
                    let stream = futures_util::stream::try_unfold(
                        (file, length, pin),
                        move |(mut file, left, pin)| async move {
                            if left == 0 {
                                return Ok(None);
                            }
                            if tokio::time::Instant::now() >= deadline {
                                return Err(BodyError::ConnectionReadTimeout);
                            }
                            let mut buffer = vec![0u8; left.min(64 * 1024) as usize];
                            let n = file
                                .read(&mut buffer)
                                .await
                                .map_err(|_| BodyError::InternalError(None))?;
                            if n == 0 {
                                return Err(BodyError::InternalError(None));
                            }
                            buffer.truncate(n);
                            Ok(Some((
                                hyper::body::Frame::data(Bytes::from(buffer)),
                                (file, left - n as u64, pin),
                            )))
                        },
                    );
                    *response.body_mut() =
                        BodyExt::map_err(StreamBody::new(stream), wasmtime_wasi_http::Error::from)
                            .boxed_unsync();
                }
                Opened::Staged(bytes) => {
                    *response.body_mut() = http_body_util::Full::new(
                        bytes.slice(start as usize..(start + length) as usize),
                    )
                    .map_err(|never| match never {})
                    .boxed_unsync();
                }
            }
            crate::metrics::asset_bytes(&self.labels, encoding, length);
        }
        crate::metrics::asset_request(&self.labels, outcome);
        Some(response)
    }
}
type SavedIndexes = (Option<Arc<Index>>, Option<Arc<Index>>);
fn read_record(bytes: &[u8]) -> Option<SavedIndexes> {
    let mut rest = bytes;
    let mut read = || {
        let len = u64::from_le_bytes(rest.get(..8)?.try_into().ok()?) as usize;
        if len > MAX_INDEX {
            return None;
        }
        let data = rest.get(8..8 + len)?;
        rest = rest.get(8 + len..)?;
        Some(if len == 0 {
            None
        } else {
            Some(Arc::new(Index::parse(data).ok()?))
        })
    };
    let current = read()?;
    let previous = read()?;
    if !rest.is_empty() {
        return None;
    }
    Some((current, previous))
}
fn unavailable(labels: &str) -> Response<HyperOutgoingBody> {
    crate::metrics::asset_request(labels, "unavailable");
    let mut res = crate::http::text_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "asset unavailable; retry\n",
    );
    res.headers_mut()
        .insert("retry-after", hyper::header::HeaderValue::from_static("1"));
    res.headers_mut().insert(
        "cache-control",
        hyper::header::HeaderValue::from_static("no-store"),
    );
    res
}
fn redirect(labels: &str, status: u16, location: String) -> Option<Response<HyperOutgoingBody>> {
    let mut response = empty(status);
    response
        .headers_mut()
        .insert("location", location.parse().ok()?);
    response.headers_mut().insert(
        "cache-control",
        hyper::header::HeaderValue::from_static("no-cache"),
    );
    crate::metrics::asset_request(labels, "redirect");
    Some(response)
}
fn empty(status: u16) -> Response<HyperOutgoingBody> {
    crate::http::text_response(
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        "",
    )
}
fn under(prefixes: &BTreeSet<String>, path: &str) -> bool {
    prefixes.iter().any(|p| path.starts_with(p))
}
fn eligible<B>(req: &Request<B>) -> bool {
    matches!(*req.method(), hyper::Method::GET | hyper::Method::HEAD)
        && !req.headers().contains_key("upgrade")
}
fn header<'a, B>(req: &'a Request<B>, name: &str) -> Option<&'a str> {
    req.headers().get(name)?.to_str().ok()
}
fn navigation<B>(req: &Request<B>, path: &str) -> bool {
    match header(req, "sec-fetch-mode") {
        Some(mode) => mode == "navigate",
        None => {
            !path.rsplit('/').next().unwrap_or("").contains('.')
                && header(req, "accept").is_some_and(|h| {
                    h.split(',')
                        .any(|s| s.trim().split(';').next() == Some("text/html"))
                })
        }
    }
}
fn etag(content: &Content) -> String {
    format!("\"{}\"", &content.digest[..32])
}
fn negotiate<'a, B>(req: &Request<B>, file: &'a File) -> Option<(&'static str, &'a Content)> {
    let mut qualities = HashMap::new();
    for value in req
        .headers()
        .get_all("accept-encoding")
        .iter()
        .filter_map(|v| v.to_str().ok())
    {
        for item in value.split(',') {
            let mut parts = item.trim().split(';');
            let name = parts.next()?.trim().to_ascii_lowercase();
            let mut q = 1f32;
            for parameter in parts {
                if let Some(value) = parameter.trim().strip_prefix("q=") {
                    q = value
                        .parse::<f32>()
                        .ok()
                        .filter(|q| (0.0..=1.0).contains(q))
                        .unwrap_or(0.0);
                }
            }
            qualities.insert(name, q);
        }
    }
    let quality = |name: &str| {
        qualities.get(name).copied().unwrap_or_else(|| {
            if name == "identity" {
                if qualities.get("*") == Some(&0.0) {
                    0.0
                } else {
                    1.0
                }
            } else {
                qualities.get("*").copied().unwrap_or(0.0)
            }
        })
    };
    // Preference order among available encodings, while respecting explicit exclusions.
    [
        ("br", file.br.as_ref()),
        ("gzip", file.gzip.as_ref()),
        ("identity", Some(&file.identity)),
    ]
    .into_iter()
    .find_map(|(name, c)| c.filter(|_| quality(name) > 0.0).map(|c| (name, c)))
}
fn byte_range(value: &str, size: u64) -> Option<Result<(u64, u64), ()>> {
    let value = value.strip_prefix("bytes=")?;
    if value.contains(',') {
        return None;
    }
    let (first, last) = value.split_once('-')?;
    if first.is_empty() {
        let suffix = last.parse::<u64>().ok()?;
        return Some(if size == 0 || suffix == 0 {
            Err(())
        } else {
            Ok((size.saturating_sub(suffix), size - 1))
        });
    }
    let start = first.parse::<u64>().ok()?;
    let end = if last.is_empty() {
        size.saturating_sub(1)
    } else {
        last.parse::<u64>().ok()?
    };
    Some(if start >= size || end < start {
        Err(())
    } else {
        Ok((start, end.min(size - 1)))
    })
}
#[cfg(test)]
mod tests;
