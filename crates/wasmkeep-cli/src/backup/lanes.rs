//! How many requests of a restore are in flight at once (#934), and what it
//! says while it works. Everything a restore must do in an order stays in
//! that order in `restore.rs`: only the items of one step, none of which
//! waits on another, go through [`Lanes::each`].
use super::*;
use std::sync::{
    Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::Instant,
};
use wasmkeep_server::settle::Settle;

/// Requests in flight at once, however the steps nest: the most, and where
/// a restore starts. A bucket that throttles lowers it ([`Pace`]). Also the
/// items of a step under way at once: its actors, an actor's objects.
pub(super) const REQUESTS: usize = 32;
/// Bytes of the objects in flight at once. A larger object travels alone, as
/// every object did before. Small because the S3 client gives one PUT 30 s
/// in all: this much passes in that time at 10 Mbit/s.
pub(super) const BYTES: u64 = 32 << 20;
/// Archived bytes of the actors replayed at once, which are also those kept
/// in the scratch directory meanwhile. A larger actor is replayed alone.
const ROOM: u64 = 256 << 20;
/// Serialized bytes of the actors' manifests held at once, each at most
/// [`ACTOR_MAX`]: an actor with a long history lists thousands of objects.
const MANIFESTS: u64 = 64 << 20;
/// How often a step under way says where it is.
const SAY_EVERY: Duration = Duration::from_secs(10);
/// How many times a read is made again while the bucket throttles, after a
/// pause that doubles from a second.
const PATIENCE: u32 = 5;

/// Another item of the step failed: this one started nothing more.
#[derive(Debug)]
struct Stopped;
impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("stopped after another failure")
    }
}
impl std::error::Error for Stopped {}

/// The limits of one command. Whoever waits for several takes them in this
/// order, which cannot lock up: a manifest, the room, the bytes, the slot.
pub(super) struct Lanes {
    /// The most requests, and items of a step, at once.
    width: usize,
    // These in KiB: a semaphore takes 32-bit counts.
    manifests: Semaphore,
    room: Semaphore,
    bytes: Semaphore,
    slots: Semaphore,
    settle: Arc<Settle>,
    pace: Mutex<Pace>,
    stopped: AtomicBool,
    progress: Mutex<Progress>,
}

/// The requests allowed at once: halved, at most once a second, when the
/// bucket asks to slow down (503, 429); one more after enough went well.
struct Pace {
    limit: usize,
    /// Slots still in use that the last cut takes back as they are freed.
    owed: usize,
    well: usize,
    throttled: u64,
    cut: Option<Instant>,
}

#[derive(Default)]
struct Progress {
    began: Option<Instant>,
    step: &'static str,
    actors: (u64, u64),
    objects: (u64, u64),
}

/// The place of one request, or of a read and the write of what it read.
pub(super) struct Flight<'a> {
    lanes: &'a Lanes,
    slot: Option<SemaphorePermit<'a>>,
    _bytes: SemaphorePermit<'a>,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.lanes.landed(slot);
        }
    }
}

fn kib(bytes: u64, most: u64) -> u32 {
    u32::try_from(bytes.min(most).div_ceil(1 << 10)).unwrap_or(u32::MAX)
}

impl Lanes {
    /// One request at a time, in order: every command but a restore.
    pub(super) fn one() -> Self {
        Self::new(1, Settle::new())
    }

    /// A restore's. `settle` counts the answers that ask to slow down.
    pub(super) fn many(settle: Arc<Settle>) -> Self {
        Self::new(REQUESTS, settle)
    }

    fn new(width: usize, settle: Arc<Settle>) -> Self {
        Self {
            width,
            manifests: Semaphore::new(kib(MANIFESTS, MANIFESTS) as usize),
            room: Semaphore::new(kib(ROOM, ROOM) as usize),
            bytes: Semaphore::new(kib(BYTES, BYTES) as usize),
            slots: Semaphore::new(width),
            pace: Mutex::new(Pace {
                limit: width,
                owed: 0,
                well: 0,
                throttled: settle.throttled(),
                cut: None,
            }),
            settle,
            stopped: AtomicBool::new(false),
            progress: Mutex::default(),
        }
    }

    pub(super) fn width(&self) -> usize {
        self.width
    }

    /// An error once a failure ended the step: asked before each request,
    /// and between the parts of a long one.
    pub(super) fn going(&self) -> anyhow::Result<()> {
        if self.stopped.load(Ordering::Relaxed) {
            return Err(Stopped.into());
        }
        Ok(())
    }

    /// An actor's manifest, once those held leave it the memory.
    pub(super) async fn actor(
        &self,
        path: &std::path::Path,
    ) -> anyhow::Result<(Value, SemaphorePermit<'_>)> {
        self.going()?;
        let bytes = std::fs::metadata(path)?.len();
        let held = self.manifests.acquire_many(kib(bytes, MANIFESTS)).await?;
        Ok((disk_actor(path)?, held))
    }

    /// Waits for the place of a request that carries `bytes`.
    pub(super) async fn start(&self, bytes: u64) -> anyhow::Result<Flight<'_>> {
        self.going()?;
        let bytes = self.bytes.acquire_many(kib(bytes, BYTES)).await?;
        let slot = self.slots.acquire().await?;
        self.going()?;
        Ok(Flight {
            lanes: self,
            slot: Some(slot),
            _bytes: bytes,
        })
    }

    /// Waits for the room to replay an actor of `bytes` archived bytes.
    pub(super) async fn room(&self, bytes: u64) -> anyhow::Result<SemaphorePermit<'_>> {
        Ok(self.room.acquire_many(kib(bytes, ROOM)).await?)
    }

    /// Runs `work` on every item, [`Self::width`] at once. After a failure
    /// nothing more starts, here or in an item still under way, but every
    /// request in flight is waited for: a write given up unanswered could
    /// land later, and would hold the restore's lock for that long.
    pub(super) async fn each<T, F>(
        &self,
        items: impl IntoIterator<Item = T>,
        work: impl Fn(T) -> F,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = anyhow::Result<()>>,
    {
        let mut items = items.into_iter();
        let mut running = futures_util::stream::FuturesUnordered::new();
        let mut failed: Option<anyhow::Error> = None;
        loop {
            while failed.is_none() && running.len() < self.width {
                let Some(item) = items.next() else { break };
                running.push(work(item));
            }
            match running.next().await {
                None => return failed.map_or(Ok(()), Err),
                Some(Ok(())) => {}
                Some(Err(e)) => {
                    self.stopped.store(true, Ordering::Relaxed);
                    // The failure itself, never what it stopped.
                    if failed.as_ref().is_none_or(|first| first.is::<Stopped>()) {
                        failed = Some(e);
                    }
                }
            }
        }
    }

    /// Makes a read again while the bucket throttles. The history's reader
    /// gives up a request silent for 5 s and sends it again at once, three
    /// times: too short for the S3 client's own pauses after a 503.
    pub(super) async fn patient<T>(
        &self,
        read: impl AsyncFn() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        for again in 0..PATIENCE {
            let before = self.settle.throttled();
            match read().await {
                Err(_) if self.settle.throttled() != before => {
                    tokio::time::sleep(Duration::from_secs(1 << again)).await;
                    self.going()?;
                }
                done => return done,
            }
        }
        read().await
    }

    /// [`super::blob`], in a place already taken.
    pub(super) async fn blob(
        &self,
        store: &Store,
        prefix: &str,
        object: &Value,
    ) -> anyhow::Result<Vec<u8>> {
        self.patient(async || blob(store, prefix, object).await)
            .await
    }

    /// A request ended: the pace follows what the bucket answered since.
    fn landed(&self, slot: SemaphorePermit<'_>) {
        let mut pace = self.pace.lock().unwrap_or_else(PoisonError::into_inner);
        let throttled = self.settle.throttled();
        if throttled == pace.throttled {
            pace.well += 1;
            if pace.well >= pace.limit * 4 && pace.limit < self.width {
                pace.well = 0;
                pace.limit += 1;
                match pace.owed.checked_sub(1) {
                    Some(owed) => pace.owed = owed,
                    None => self.slots.add_permits(1),
                }
            }
        } else {
            pace.throttled = throttled;
            pace.well = 0;
            if pace
                .cut
                .is_none_or(|cut| cut.elapsed() >= Duration::from_secs(1))
            {
                let limit = (pace.limit / 2).max(1);
                pace.owed += pace.limit - limit;
                pace.limit = limit;
                pace.cut = Some(Instant::now());
                pace.owed -= self.slots.forget_permits(pace.owed);
            }
        }
        if pace.owed > 0 {
            pace.owed -= 1;
            slot.forget();
        }
    }

    /// A step begins, of so many actors and objects (0: not said).
    pub(super) fn step(&self, step: &'static str, actors: u64, objects: u64) {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        progress.step = step;
        progress.actors = (0, actors);
        progress.objects = (0, objects);
    }

    /// So many more of the step's actors and objects are done.
    pub(super) fn did(&self, actors: u64, objects: u64) {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        progress.actors.0 += actors;
        progress.objects.0 += objects;
    }

    fn line(&self) -> Option<String> {
        let progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        if progress.step.is_empty() {
            return None;
        }
        let mut line = progress.step.to_owned();
        for ((done, of), what) in [(progress.actors, "actors"), (progress.objects, "objects")] {
            if of > 0 {
                line.push_str(&format!(", {done} of {of} {what}"));
            }
        }
        let seconds = progress.began.map_or(0, |began| began.elapsed().as_secs());
        line.push_str(&format!(" ({} min {} s)", seconds / 60, seconds % 60));
        let pace = self.pace.lock().unwrap_or_else(PoisonError::into_inner);
        if pace.limit < self.width {
            line.push_str(&format!(
                "; the bucket asked to slow down: {} requests at once instead of {}",
                pace.limit, self.width
            ));
        }
        Some(line)
    }

    /// Runs `work`, and says on stderr where it is every [`SAY_EVERY`]:
    /// nothing for a restore shorter than that.
    pub(super) async fn watched<T>(&self, work: impl Future<Output = T>) -> T {
        self.progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .began = Some(Instant::now());
        let mut work = Box::pin(work);
        let mut say = tokio::time::interval_at(Instant::now() + SAY_EVERY, SAY_EVERY);
        say.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                done = &mut work => return done,
                _ = say.tick() => if let Some(line) = self.line() { eprintln!("{line}"); },
            }
        }
    }
}

/// The archived bytes of an actor's `keys`, as its manifest says.
pub(super) fn archived_bytes<'a>(actor: &Value, keys: impl IntoIterator<Item = &'a str>) -> u64 {
    keys.into_iter()
        .filter_map(|tail| actor["objects"][tail]["size"].as_u64())
        .fold(0, u64::saturating_add)
}

/// An actor's archived objects read ahead, several at once, into a scratch
/// directory: its checks read each of them up to three times, one after the
/// other. They run unchanged on this store, digests included.
#[derive(Debug)]
pub(super) struct Near {
    held: BTreeSet<Key>,
    near: Store,
    far: Store,
    _dir: tempfile::TempDir,
}

impl Near {
    /// Reads ahead the objects of `actor`, the smallest first, up to
    /// [`ROOM`] in all; the others stay in the archive. What is wrong in the
    /// manifest or in an object is left to the checks to refuse.
    pub(super) async fn of(
        lanes: &Lanes,
        archive: &Store,
        ap: &str,
        actor: &Value,
    ) -> anyhow::Result<Store> {
        let mut sizes = BTreeMap::new();
        for (_, object) in actor["objects"].as_object().into_iter().flatten() {
            if let (Ok(hash), Ok(size)) = (text(object, "sha256"), number(object, "size")) {
                sizes.insert(Key::from(key(ap, &format!("data/{hash}"))), size);
            }
        }
        let mut wanted: Vec<_> = sizes.into_iter().map(|(path, size)| (size, path)).collect();
        wanted.sort();
        let mut used = 0u64;
        wanted.retain(|(size, _)| {
            used = used.saturating_add(*size);
            used <= ROOM
        });
        let dir = crate::private_tempdir()?;
        let near: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
            dir.path(),
        )?);
        let held = wanted.iter().map(|(_, path)| path.clone()).collect();
        lanes
            .each(wanted, |(size, path)| {
                let near = &near;
                async move {
                    let _flight = lanes.start(size).await?;
                    let bytes = lanes
                        .patient(async || read(archive, path.as_ref(), OBJECT_MAX).await)
                        .await?;
                    put(near, path.as_ref(), bytes, false).await
                }
            })
            .await?;
        Ok(Arc::new(Self {
            held,
            near,
            far: Arc::clone(archive),
            _dir: dir,
        }))
    }
}

impl std::fmt::Display for Near {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}, read ahead", self.far)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Near {
    async fn get_opts(
        &self,
        path: &Key,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let store = if self.held.contains(path) {
            &self.near
        } else {
            &self.far
        };
        store.get_opts(path, options).await
    }
    async fn put_opts(
        &self,
        path: &Key,
        payload: object_store::PutPayload,
        options: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.far.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Key,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.far.put_multipart_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.far.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.far.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.far.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.far.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_line_says_the_step_what_is_done_and_the_pace() {
        let lanes = Lanes::many(Settle::new());
        assert_eq!(lanes.line(), None);
        lanes
            .watched(async {
                lanes.step("copying the actors' histories", 40, 120);
                lanes.did(1, 0);
                lanes.did(0, 7);
                tokio::time::sleep(Duration::from_secs(75)).await;
            })
            .await;
        let said = "copying the actors' histories, 1 of 40 actors, 7 of 120 objects (1 min 15 s)";
        assert_eq!(lanes.line().as_deref(), Some(said));
        lanes.pace.lock().unwrap().limit = 4;
        let slowed = "; the bucket asked to slow down: 4 requests at once instead of 32";
        assert_eq!(lanes.line(), Some(format!("{said}{slowed}")));
        lanes.step("copying the files", 0, 3);
        let line = lanes.line().unwrap();
        assert!(line.starts_with("copying the files, 0 of 3 objects ("));
    }
}
