//! How many requests of a restore are in flight at once (#934), and what it
//! says while it works. Everything a restore must do in an order stays in
//! that order in `restore.rs`: only the items of one step, none of which
//! waits on another, go through [`Lanes::each`].
use super::scratch::Scratch;
use super::*;
use object_store::client::{HttpError, HttpErrorKind};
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
/// Archived bytes of the actors held in the scratch directory at once. A
/// larger actor is there alone.
const ROOM: u64 = 128 << 20;
/// Bytes of the databases replayed at once, as large as they are out of the
/// archive, where they can be far smaller. A larger one is replayed alone.
pub(super) const DATABASES: u64 = 64 << 20;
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
/// order, which cannot lock up: a manifest, the room, the databases or the
/// bytes, the slot.
pub(super) struct Lanes {
    /// The most requests, and items of a step, at once.
    width: usize,
    // These in KiB: a semaphore takes 32-bit counts.
    manifests: Semaphore,
    room: Semaphore,
    databases: Semaphore,
    bytes: Semaphore,
    slots: Semaphore,
    settle: Arc<Settle>,
    pace: Mutex<Pace>,
    stopped: AtomicBool,
    progress: Mutex<Progress>,
    /// Where the command keeps its files; the system's directory without one.
    scratch: Option<Arc<Scratch>>,
}

/// The requests allowed at once, to the archive and the target together:
/// halved, at most once a second, when a bucket asks to slow down (503, 429)
/// or a request runs out of time; one more after enough went well.
struct Pace {
    limit: usize,
    /// What each byte of a body counts for: four times more after a request
    /// ran out of time, up to one body at a time, and for the whole restore.
    weight: u64,
    /// Slots still in use that the last cut takes back as they are freed.
    owed: usize,
    well: usize,
    throttled: u64,
    timed_out: u64,
    cut: Option<Instant>,
}

impl Pace {
    fn slower(&mut self, slots: &Semaphore, timed_out: bool) {
        self.well = 0;
        if self
            .cut
            .is_some_and(|cut| cut.elapsed() < Duration::from_secs(1))
        {
            return;
        }
        self.cut = Some(Instant::now());
        let limit = (self.limit / 2).max(1);
        self.owed += self.limit - limit;
        self.limit = limit;
        self.owed -= slots.forget_permits(self.owed);
        if timed_out {
            self.weight = self.weight.saturating_mul(4);
        }
    }
}

#[derive(Default)]
struct Progress {
    began: Option<Instant>,
    step: &'static str,
    actors: (u64, u64),
    objects: (u64, u64),
    bytes: (u64, u64),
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

impl std::fmt::Debug for Lanes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = f.debug_struct("Lanes");
        shown.field("width", &self.width).finish_non_exhaustive()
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
            databases: Semaphore::new(kib(DATABASES, DATABASES) as usize),
            bytes: Semaphore::new(kib(BYTES, BYTES) as usize),
            slots: Semaphore::new(width),
            pace: Mutex::new(Pace {
                limit: width,
                owed: 0,
                well: 0,
                weight: 1,
                throttled: settle.throttled(),
                timed_out: settle.timed_out(),
                cut: None,
            }),
            settle,
            stopped: AtomicBool::new(false),
            progress: Mutex::default(),
            scratch: None,
        }
    }

    /// With a directory for every file of the command, which goes with it, or
    /// with the next command if this one is killed.
    pub(super) fn with_scratch(self) -> anyhow::Result<Self> {
        Ok(self.in_scratch(Arc::new(Scratch::new()?)))
    }

    /// With one that is there already.
    pub(super) fn in_scratch(mut self, scratch: Arc<Scratch>) -> Self {
        self.scratch = Some(scratch);
        self
    }

    pub(super) fn scratch(&self) -> Option<Arc<Scratch>> {
        self.scratch.clone()
    }

    /// A directory for this account alone.
    pub(super) fn tempdir(&self) -> std::io::Result<tempfile::TempDir> {
        super::scratch::tempdir(self.scratch.as_deref())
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
        let weight = self.pace().weight;
        let bytes = bytes.saturating_mul(weight);
        let bytes = self.bytes.acquire_many(kib(bytes, BYTES)).await?;
        let slot = self.slots.acquire().await?;
        self.going()?;
        Ok(Flight {
            lanes: self,
            slot: Some(slot),
            _bytes: bytes,
        })
    }

    fn pace(&self) -> std::sync::MutexGuard<'_, Pace> {
        self.pace.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits for the room to replay databases of `bytes`, once their objects
    /// are in the scratch directory.
    pub(super) async fn databases(&self, bytes: u64) -> anyhow::Result<SemaphorePermit<'_>> {
        Ok(self.databases.acquire_many(kib(bytes, DATABASES)).await?)
    }

    /// Waits for the room to hold an actor of `bytes` archived bytes.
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

    /// Runs one request that carries `bytes`, or a read and the write of what
    /// it read, in a place of its own, and again when that may help:
    ///
    /// - one that got no answer in time, once more with no other body in
    ///   flight. The S3 client gives an object's PUT 30 s and does not send
    ///   it again: what passes one at a time passes here. A write that was
    ///   given up may still land, and lands on the same bytes.
    /// - a read, while a bucket throttles, after a pause. The history's
    ///   reader gives up a request silent for 5 s and sends it again at
    ///   once, three times: too short for the client's own pauses on a 503.
    ///
    /// Any other error is returned at once. One request at a time (every
    /// command but a restore), nothing is waited for or made again.
    pub(super) async fn carry<T>(
        &self,
        bytes: u64,
        request: impl AsyncFn() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if self.width == 1 {
            return request().await;
        }
        let (mut alone, mut again) = (false, 0);
        loop {
            let _flight = self.start(if alone { u64::MAX } else { bytes }).await?;
            let before = self.settle.throttled();
            let failure = match request().await {
                Err(e) if no_answer(&e) => e,
                done => return done,
            };
            if self.settle.throttled() != before && again < PATIENCE && gave_up_reading(&failure) {
                tokio::time::sleep(Duration::from_secs(1 << again)).await;
                again += 1;
            } else if alone {
                return Err(failure);
            } else {
                self.pace().slower(&self.slots, true);
                alone = true;
            }
        }
    }

    /// A request ended: the pace follows what the buckets answered since.
    fn landed(&self, slot: SemaphorePermit<'_>) {
        let mut pace = self.pace();
        let (throttled, timed_out) = (self.settle.throttled(), self.settle.timed_out());
        if (throttled, timed_out) != (pace.throttled, pace.timed_out) {
            let late = timed_out != pace.timed_out;
            (pace.throttled, pace.timed_out) = (throttled, timed_out);
            pace.slower(&self.slots, late);
        } else {
            pace.well += 1;
            if pace.well >= pace.limit * 4 && pace.limit < self.width {
                pace.well = 0;
                pace.limit += 1;
                match pace.owed.checked_sub(1) {
                    Some(owed) => pace.owed = owed,
                    None => self.slots.add_permits(1),
                }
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
        progress.bytes = (0, 0);
    }

    /// The step begun reads so many bytes, which it says too.
    pub(super) fn step_bytes(&self, bytes: u64) {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        progress.bytes = (0, bytes);
    }

    pub(super) fn did_bytes(&self, bytes: u64) {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        progress.bytes.0 += bytes;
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
        if progress.bytes.1 > 0 {
            let (done, of) = (progress.bytes.0 >> 20, progress.bytes.1.div_ceil(1 << 20));
            line.push_str(&format!(", {done} of {of} MiB"));
        }
        let seconds = progress.began.map_or(0, |began| began.elapsed().as_secs());
        line.push_str(&format!(" ({} min {} s)", seconds / 60, seconds % 60));
        let pace = self.pace();
        if pace.limit < self.width {
            line.push_str(&format!(
                "; the bucket or the network is slow: {} requests at once instead of {}",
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

/// The history's reader gave up: no answer, or none but refusals it takes for
/// passing. It says why in words only, a bucket's definite refusal included.
fn gave_up_reading(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| match cause.downcast_ref() {
        Some(history::Error::Bucket(why)) => {
            !why.contains("status code: 4")
                || why.contains("status code: 408")
                || why.contains("status code: 429")
        }
        _ => false,
    })
}

/// A request that ended without an answer, which it may get when sent again.
fn no_answer(e: &anyhow::Error) -> bool {
    use HttpErrorKind::{Interrupted, Timeout, Unknown};
    gave_up_reading(e)
        || e.chain().any(|cause| {
            cause.is::<tokio::time::error::Elapsed>()
                || cause
                    .downcast_ref::<HttpError>()
                    .is_some_and(|e| matches!(e.kind(), Timeout | Interrupted | Unknown))
        })
}

/// The archived bytes of an actor's `keys`, as its manifest says.
pub(super) fn archived_bytes<'a>(actor: &Value, keys: impl IntoIterator<Item = &'a str>) -> u64 {
    keys.into_iter()
        .filter_map(|tail| actor["objects"][tail]["size"].as_u64())
        .fold(0, u64::saturating_add)
}

/// The size of the largest database the history objects under `dir` replay
/// to, from their headers. One that does not read counts for nothing: the
/// checks refuse it.
pub(super) fn largest_database(dir: &std::path::Path) -> std::io::Result<u64> {
    use wasmkeep_storage::ltx::{HEADER_SIZE, Header};
    let mut largest = 0;
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            largest = largest.max(largest_database(&path)?);
            continue;
        }
        let mut head = [0u8; HEADER_SIZE];
        if std::io::Read::read_exact(&mut std::fs::File::open(&path)?, &mut head).is_ok()
            && let Ok(header) = Header::decode(&head)
        {
            largest = largest.max(u64::from(header.commit) * u64::from(header.page_size));
        }
    }
    Ok(largest)
}

/// Archived objects read ahead, several at once, into a scratch directory:
/// the checks read an actor's up to three times each, one after the other.
/// They run unchanged on this store, digests included.
#[derive(Debug)]
pub(super) struct Near {
    held: BTreeSet<Key>,
    near: Store,
    far: Store,
    _dir: tempfile::TempDir,
}

impl Near {
    /// Reads ahead `objects`, as a manifest names them, the smallest first, up
    /// to [`ROOM`] in all; the others stay in the archive. What is wrong in
    /// the manifest or in an object is left to the checks to refuse. Also the
    /// size of the largest database they replay to, all of it unknown if one
    /// of them stayed in the archive.
    pub(super) async fn of(
        lanes: &Lanes,
        archive: &Store,
        ap: &str,
        objects: impl Iterator<Item = &Value>,
    ) -> anyhow::Result<(Store, u64)> {
        let mut sizes = BTreeMap::new();
        for object in objects {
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
        let all = used <= ROOM;
        let dir = lanes.tempdir()?;
        let near: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
            dir.path(),
        )?);
        let held = wanted.iter().map(|(_, path)| path.clone()).collect();
        lanes
            .each(wanted, |(size, path)| {
                let near = &near;
                async move {
                    let bytes = lanes
                        .carry(size, async || {
                            read(archive, path.as_ref(), STORED_MAX).await
                        })
                        .await?;
                    put(near, path.as_ref(), bytes, false).await
                }
            })
            .await?;
        let database = if all {
            largest_database(dir.path())?
        } else {
            u64::MAX
        };
        let store = Arc::new(Self {
            held,
            near,
            far: Arc::clone(archive),
            _dir: dir,
        });
        Ok((store, database))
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
        let slowed = "; the bucket or the network is slow: 4 requests at once instead of 32";
        assert_eq!(lanes.line(), Some(format!("{said}{slowed}")));
        lanes.step("copying the files", 0, 3);
        let line = lanes.line().unwrap();
        assert!(line.starts_with("copying the files, 0 of 3 objects ("));
    }

    fn silent() -> anyhow::Error {
        let why = std::io::Error::other("30 s");
        anyhow::Error::from(object_store::Error::Generic {
            store: "test",
            source: Box::new(HttpError::new(HttpErrorKind::Timeout, why)),
        })
    }

    /// A definite failure comes back at once, whatever is throttled beside
    /// it; a read given up is made again while a bucket throttles.
    #[tokio::test(start_paused = true)]
    async fn only_what_may_pass_is_sent_again() {
        #[derive(Debug)]
        struct Busy;
        #[async_trait::async_trait]
        impl object_store::client::HttpService for Busy {
            async fn call(
                &self,
                _: object_store::client::HttpRequest,
            ) -> Result<object_store::client::HttpResponse, HttpError> {
                let mut answer = object_store::client::HttpResponse::new(Vec::new().into());
                *answer.status_mut() = 503.try_into().unwrap();
                Ok(answer)
            }
        }
        let settle = Settle::new();
        let client = object_store::client::HttpClient::new(Busy);
        let client = wasmkeep_server::settle::observe(client, settle.clone());
        let lanes = Lanes::many(settle);
        let forbidden = "status code: 403 Forbidden".to_owned();
        type Failure = fn(&str) -> anyhow::Error;
        let failures: [(Failure, usize); 4] = [
            (|_| anyhow::anyhow!("corrupt backup object"), 1),
            (|why| history::Error::Bucket(why.into()).into(), 1),
            (|_| history::Error::Bucket("stalled".into()).into(), 7),
            (|_| silent(), 2),
        ];
        for (failure, tries) in failures {
            let tried = std::sync::atomic::AtomicUsize::new(0);
            let result: anyhow::Result<()> = lanes
                .carry(1, async || {
                    tried.fetch_add(1, Ordering::SeqCst);
                    // Another request is throttled meanwhile.
                    let request = object_store::client::HttpRequest::new(Vec::new().into());
                    drop(client.execute(request).await);
                    Err(failure(&forbidden))
                })
                .await;
            let said = result.unwrap_err();
            assert_eq!(tried.load(Ordering::SeqCst), tries, "{said:#}");
        }
    }

    /// After a request that ran out of time, its body goes with no other in
    /// flight, and those after it fewer at a time.
    #[tokio::test(start_paused = true)]
    async fn a_body_given_up_is_sent_again_alone() {
        let lanes = Lanes::many(Settle::new());
        let bodies = Mutex::new((0u32, 0u32));
        lanes
            .each(0..64u32, |n| {
                let (lanes, bodies) = (&lanes, &bodies);
                let tried = AtomicBool::new(false);
                async move {
                    lanes
                        .carry(1 << 20, async || {
                            let company = {
                                let mut bodies = bodies.lock().unwrap();
                                bodies.0 += 1;
                                bodies.0 - 1
                            };
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            let mut bodies = bodies.lock().unwrap();
                            bodies.0 -= 1;
                            if tried.swap(true, Ordering::Relaxed) {
                                assert_eq!(company, 0, "sent again among others");
                            } else if n == 5 {
                                return Err(silent());
                            } else if n > 50 {
                                bodies.1 = bodies.1.max(company + 1);
                            }
                            Ok(())
                        })
                        .await
                }
            })
            .await
            .unwrap();
        let most = bodies.lock().unwrap().1;
        assert!((1..=8).contains(&most), "{most} at once after it");
    }

    /// The databases replayed at once are bounded by their own size, not by
    /// what they are compressed to: 32 of 8 MiB of zeros.
    #[tokio::test(start_paused = true)]
    async fn replays_are_bounded_by_the_databases_own_size() {
        let dir = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "acme".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(dir.path());
        let mut db = wasmkeep_storage::Storage::new(config, state)
            .open("counter", "zeros")
            .unwrap();
        db.exec("CREATE TABLE b(b BLOB)", &[]).unwrap();
        db.exec("INSERT INTO b VALUES(zeroblob(8388608))", &[])
            .unwrap();
        db.start_capture().unwrap();
        let bytes = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
        assert!(bytes.len() < 1 << 20, "{} bytes", bytes.len());
        let held = tempfile::tempdir().unwrap();
        std::fs::create_dir(held.path().join("wal")).unwrap();
        std::fs::write(held.path().join("wal/one.ltx"), &bytes).unwrap();
        std::fs::write(held.path().join("wal/not"), b"an object").unwrap();
        let size = largest_database(held.path()).unwrap();
        assert!((8 << 20..9 << 20).contains(&size), "{size}");

        let lanes = Lanes::many(Settle::new());
        let now = Mutex::new((0u64, 0u64));
        lanes
            .each(0..32, |_| async {
                let _databases = lanes.databases(size).await?;
                {
                    let mut now = now.lock().unwrap();
                    now.0 += size;
                    now.1 = now.1.max(now.0);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
                now.lock().unwrap().0 -= size;
                Ok(())
            })
            .await
            .unwrap();
        let most = now.lock().unwrap().1;
        assert!(most > size && most <= DATABASES, "{most}");
    }
}
