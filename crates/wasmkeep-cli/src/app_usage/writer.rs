use super::*;
#[cfg(test)]
#[path = "tests.rs"]
mod tests;
use chrono::Months;
use std::path::{Path, PathBuf};
use tokio::sync::oneshot;
use wasmkeep_server::metrics::{usage_snapshot, usage_store};
use wasmkeep_storage::private;

const INTERVAL_MS: u64 = INTERVAL as u64 * 1000;
const DELETE_LIMIT: usize = 1000;

pub(crate) struct Writer {
    stop: oneshot::Sender<()>,
    done: oneshot::Receiver<()>,
}

impl Writer {
    /// One worker for the process. Neither a slow local disk nor the bucket's
    /// retry and shutdown machinery should occupy the serving runtime.
    pub(crate) fn start(
        apps: Vec<(String, String, String)>,
        bucket: Option<String>,
        dir: PathBuf,
        kit: Option<&wasmkeep_cli::test_kit::KitBucket>,
    ) -> Self {
        let (stop, stopped) = oneshot::channel();
        let (finished, done) = oneshot::channel();
        let start = now();
        let kit = kit.map(|k| k.watched());
        let spawned = std::thread::Builder::new()
            .name("usage".into())
            .spawn(move || {
                let run = || -> anyhow::Result<()> {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?;
                    let mut bytes = [0; 16];
                    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("{e}"))?;
                    let token = u128::from_be_bytes(bytes);
                    let apps = apps
                        .into_iter()
                        .map(|(tenant, app, node)| App::new(tenant, app, node, token, start))
                        .collect();
                    rt.block_on(async {
                        let store = match (&bucket, kit) {
                            (_, Some(opened)) => {
                                let opened = opened?;
                                Some((usage_store(opened.once), opened.prefix))
                            }
                            (Some(url), _) => Some((
                                usage_store(wasmkeep_cli::open_bucket_once(url)?),
                                crate::parse_bucket(url)?.1.to_owned(),
                            )),
                            _ => None,
                        };
                        work(apps, store, dir, stopped, finished, now).await;
                        anyhow::Ok(())
                    })
                };
                if let Err(error) = run() {
                    tracing::warn!(%error, "cannot save app usage");
                }
            });
        if let Err(error) = spawned {
            tracing::warn!(%error, "cannot start saving app usage");
        }
        Self { stop, done }
    }

    pub(crate) async fn finish(self) {
        let _ = self.stop.send(());
        if tokio::time::timeout(Duration::from_secs(2), self.done)
            .await
            .is_err()
        {
            tracing::warn!("app usage did not finish in two seconds");
        }
    }
}

struct App {
    tenant: String,
    app: String,
    node: String,
    token: u128,
    baseline: Totals,
    day: NaiveDate,
    current: Record,
    sampled_at: i64,
    // A failed last PUT of a day is immutable until it lands.
    pending: Vec<(NaiveDate, Record)>,
    /// The data directory, where the store is that. Its files are written
    /// without the store, which would create them with the umask's rights.
    local: Option<PathBuf>,
}

impl App {
    fn new(tenant: String, app: String, node: String, token: u128, start: DateTime<Utc>) -> Self {
        Self {
            tenant,
            app,
            node,
            token,
            baseline: Totals::default(),
            day: start.date_naive(),
            sampled_at: start.timestamp(),
            current: Record::new(start.timestamp()),
            pending: Vec::new(),
            local: None,
        }
    }

    fn sample(&mut self, at: DateTime<Utc>, totals: Totals, stopping: bool) {
        let day = at.date_naive();
        if day < self.day {
            return;
        }
        let roll = day > self.day;
        let midnight = day.and_time(chrono::NaiveTime::MIN).and_utc().timestamp();
        let current = &mut self.current;
        // Never publish a truncated day. Even if it cannot be represented,
        // roll the baseline at midnight so the next day can be saved.
        for (i, value) in current.totals.iter_mut().enumerate() {
            let delta = totals[i].saturating_sub(self.baseline[i]);
            let Ok(n) = u64::try_from(delta) else {
                tracing::warn!(tenant = %self.tenant, app = %self.app, day = %self.day,
                    field = FIELDS[i], "daily usage exceeds u64, keeping the last saved sample");
                current.totals = Daily::default();
                break;
            };
            *value = n;
        }
        current.closed = roll || stopping;
        self.sampled_at = at.timestamp();
        if roll {
            let mut sealed = std::mem::replace(current, Record::new(midnight));
            if sealed.totals != Daily::default() {
                sealed
                    .samples
                    .push(sealed.start.div_euclid(86400) * 86400 + 86400);
                self.pending.push((self.day, sealed));
            }
            self.baseline = totals;
            self.day = day;
            self.pending.retain(|(d, _)| *d >= day - Months::new(13));
        }
    }

    async fn flush(&mut self, store: &Store, base: &Key) -> anyhow::Result<()> {
        let folder = base
            .clone()
            .join(self.tenant.as_str())
            .join(self.app.as_str());
        let file = format!("{}-{:032x}", self.node, self.token);
        let local = self.local.as_deref();
        let put = |day: NaiveDate, record: &Record| {
            let key = folder.clone().join(day.to_string()).join(file.clone());
            let body = record.encode();
            async move {
                if let Some(dir) = local {
                    return put_local(dir, &key, body.as_bytes());
                }
                tokio::time::timeout(Duration::from_secs(30), store.put(&key, body.into()))
                    .await??;
                anyhow::Ok(())
            }
        };
        let mut result = Ok(());
        if self.current.totals != Daily::default() {
            // Include this checkpoint in the body. Remember it only on
            // success, even when the whole batch times out during the PUT.
            let current = &mut self.current;
            let at = self
                .sampled_at
                .max(current.samples.last().copied().unwrap_or(current.start));
            current.samples.push(at);
            let write = put(self.day, current);
            current.samples.pop();
            match write.await {
                Ok(()) => current.samples.push(at),
                Err(error) => result = Err(error),
            }
        }
        for i in (0..self.pending.len()).rev() {
            let (day, record) = &self.pending[i];
            match put(*day, record).await {
                Ok(()) => {
                    self.pending.swap_remove(i);
                }
                Err(e) => result = Err(e),
            }
        }
        result
    }
}

/// Writes the file of `key` under `dir`: whole, and on the disk once this returns.
/// It blocks, which this worker's own thread may.
fn put_local(dir: &Path, key: &Key, body: &[u8]) -> anyhow::Result<()> {
    use std::io::Write as _;
    let dir = &dir.canonicalize()?;
    let store = object_store::local::LocalFileSystem::new_with_prefix(dir)?;
    let file = store.path_to_filesystem(key)?;
    let folder = file.parent().context("a key without a folder")?;
    wasmkeep_storage::files::create_dir_all_synced(folder, dir)?;
    // A name that the store's listings leave out.
    let mut temp = file.clone().into_os_string();
    temp.push("#1");
    let mut staged = private::create_anew(temp.as_ref())?;
    staged.write_all(body)?;
    staged.sync_all()?;
    std::fs::rename(&temp, &file)?;
    std::fs::File::open(folder)?.sync_all()?;
    Ok(())
}

async fn work(
    apps: Vec<App>,
    destination: Option<(Store, String)>,
    dir: PathBuf,
    stop: oneshot::Receiver<()>,
    mut finished: oneshot::Sender<()>,
    clock: impl Fn() -> DateTime<Utc>,
) {
    // Keep the PUTs in order, even at shutdown. Drop unfinished work
    // when the caller's two seconds run out.
    tokio::select! {
        () = turns(apps, destination, dir, stop, clock) => { let _ = finished.send(()); }
        () = finished.closed() => {}
    }
}

async fn turns(
    mut apps: Vec<App>,
    mut destination: Option<(Store, String)>,
    dir: PathBuf,
    mut stop: oneshot::Receiver<()>,
    clock: impl Fn() -> DateTime<Utc>,
) {
    let remote = destination.is_some();
    if !remote {
        for app in &mut apps {
            app.local = Some(dir.clone());
        }
    }
    let mut collector = Collector::default();
    // All apps in this process share a random start id.
    let Some(first) = apps.first() else { return };
    let offset = Duration::from_millis((first.token % 60_001) as u64);
    let mut warned = None;
    loop {
        let delay = INTERVAL_MS - clock().timestamp_millis().unsigned_abs() % INTERVAL_MS;
        let mut stopping = tokio::select! {
            biased;
            result = &mut stop => if result.is_err() { return } else { true },
            () = tokio::time::sleep(Duration::from_millis(delay)) => false,
        };
        let sample = |apps: &mut [App], stopping| {
            let at = clock();
            for app in apps {
                app.sample(at, usage_snapshot(&app.tenant, &app.app), stopping);
            }
        };
        sample(&mut apps, stopping);
        if !stopping {
            tokio::select! {
                biased;
                result = &mut stop => {
                    if result.is_err() { return }
                    stopping = true;
                    sample(&mut apps, true);
                }
                () = tokio::time::sleep(offset) => {}
            }
        }
        // Leave time for the next sample even if a backlog of old days
        // meets a slow store. Unsent final records stay in pending.
        let result = tokio::time::timeout(Duration::from_secs(120), async {
            if destination.is_none() {
                private::create_dir_all(&dir)?;
                destination = Some((local(&dir)?, String::new()));
            }
            let (store, prefix) = destination.as_ref().context("no usage store")?;
            let base = root(prefix);
            if !stopping {
                collector.turn(store, prefix, remote, &apps, clock()).await;
            }
            let mut result = Ok(());
            let mut writes =
                futures_util::stream::iter(apps.iter_mut().map(|a| a.flush(store, &base)))
                    .buffer_unordered(16);
            while let Some(answer) = writes.next().await {
                if answer.is_err() {
                    result = answer;
                }
            }
            result
        })
        .await
        .unwrap_or_else(|e| Err(e.into()));
        if let Err(error) = result
            && warned.is_none_or(|last: std::time::Instant| last.elapsed().as_secs() >= 3600)
        {
            tracing::warn!(%error, "could not save app usage under usage/, continuing to count");
            warned = Some(std::time::Instant::now());
        }
        if stopping {
            return;
        }
    }
}

#[derive(Default)]
struct Collector {
    day: Option<NaiveDate>,
    pass: Option<tokio::task::JoinHandle<bool>>,
}

impl Collector {
    async fn turn(
        &mut self,
        store: &Store,
        prefix: &str,
        remote: bool,
        apps: &[App],
        at: DateTime<Utc>,
    ) {
        if self.pass.as_ref().is_some_and(|p| !p.is_finished()) {
            return;
        }
        if let Some(pass) = self.pass.take()
            && matches!(pass.await, Ok(true))
        {
            self.day = None;
        }
        if self.day == Some(at.date_naive()) {
            return;
        }
        self.day = Some(at.date_naive());
        let nodes = apps.iter().map(|a| a.node.clone()).collect();
        let (store, prefix) = (store.clone(), prefix.to_owned());
        self.pass = Some(tokio::spawn(async move {
            match sweep(&store, &prefix, remote, nodes, at).await {
                Ok(full) => full,
                Err(error) => {
                    tracing::warn!(error = %format_args!("{error:#}"), "could not clean up old app usage");
                    false
                }
            }
        }));
    }
}

// True when the pass filled its batch. Resume on the next sample.
async fn sweep(
    store: &Store,
    prefix: &str,
    remote: bool,
    ours: Vec<String>,
    at: DateTime<Utc>,
) -> anyhow::Result<bool> {
    if remote {
        let nodes = live(store, prefix, at)
            .await
            .context("check s3:ListBucket and s3:GetObject for nodes/")?;
        let Some(first) = nodes
            .iter()
            .find(|n| !old(n) || n.version == wasmkeep_server::VERSION)
        else {
            return Ok(false);
        };
        if !ours.contains(&first.id) {
            return Ok(false);
        }
        // A fast clock can also date its own heartbeat in the future.
        // Check the bucket's time on that same object before deleting.
        let key = Key::from(prefix.trim_matches('/'))
            .join("nodes")
            .join(first.id.as_str());
        let modified = store
            .head(&key)
            .await
            .context("check s3:GetObject for nodes/")?
            .last_modified;
        if (at - modified).num_milliseconds() > horizon_ms() as i64 {
            return Ok(false);
        }
    }
    let base = root(prefix);
    let cutoff = at.date_naive() - Months::new(13);
    let mut objects = store.list(Some(&base));
    let mut left = DELETE_LIMIT;
    let list_error = if remote {
        "cannot list usage/ (check s3:ListBucket)"
    } else {
        "cannot list local usage/"
    };
    while let Some(meta) = objects.try_next().await.context(list_error)? {
        if entry(&base, &meta.location).is_some_and(|e| e.day < cutoff) {
            match store.delete(&meta.location).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) if remote => {
                    return Err(e).context("cannot delete under usage/ (check s3:DeleteObject)");
                }
                Err(e) => return Err(e.into()),
            }
            left -= 1;
            if left == 0 {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
