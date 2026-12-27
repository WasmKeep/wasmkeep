use super::*;
#[cfg(test)]
#[path = "tests.rs"]
mod tests;
use chrono::Months;
use std::path::PathBuf;
use tokio::sync::oneshot;
use wasmkeep_server::metrics::{usage_snapshot, usage_store};

const INTERVAL_MS: u64 = 300_000;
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
                        let mut store = match (&bucket, kit) {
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
                        work(apps, &mut store, dir, stopped).await;
                        anyhow::Ok(())
                    })
                };
                if let Err(error) = run() {
                    tracing::warn!(%error, "cannot save app usage");
                }
                let _ = finished.send(());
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
            current: Record {
                start: start.timestamp(),
                ..Record::default()
            },
            pending: Vec::new(),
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
        current.totals = std::array::from_fn(|i| totals[i].saturating_sub(self.baseline[i]));
        current.closed = roll || stopping;
        self.sampled_at = at.timestamp();
        if roll {
            if current.totals != Totals::default() {
                current
                    .samples
                    .push(current.start.div_euclid(86400) * 86400 + 86400);
                self.pending.push((self.day, std::mem::take(current)));
            }
            self.baseline = totals;
            self.day = day;
            *current = Record {
                start: midnight,
                ..Record::default()
            };
            self.pending.retain(|(d, _)| *d >= day - Months::new(13));
        }
    }

    async fn flush(&mut self, store: &Store, base: &Key) -> anyhow::Result<()> {
        let folder = base
            .clone()
            .join(self.tenant.as_str())
            .join(self.app.as_str());
        let file = format!("{}-{:032x}", self.node, self.token);
        let put = |day: NaiveDate, record: &Record| {
            let key = folder.clone().join(day.to_string()).join(file.clone());
            let body = record.encode();
            async move {
                tokio::time::timeout(Duration::from_secs(30), store.put(&key, body.into()))
                    .await??;
                anyhow::Ok(())
            }
        };
        let mut result = Ok(());
        if self.current.totals != Totals::default() {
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

async fn work(
    mut apps: Vec<App>,
    destination: &mut Option<(Store, String)>,
    dir: PathBuf,
    mut stop: oneshot::Receiver<()>,
) {
    let remote = destination.is_some();
    let mut swept = None;
    let mut warned = None;
    loop {
        let delay = INTERVAL_MS - crate::status::now_ms() % INTERVAL_MS;
        let stopping = tokio::select! {
            result = &mut stop => if result.is_err() { return } else { true },
            () = tokio::time::sleep(Duration::from_millis(delay)) => false,
        };
        let at = now();
        for app in &mut apps {
            app.sample(at, usage_snapshot(&app.tenant, &app.app), stopping);
        }
        // Leave time for the next sample even if a backlog of old days
        // meets a slow store. Unsent final records stay in pending.
        let result = tokio::time::timeout(Duration::from_secs(120), async {
            if destination.is_none() {
                std::fs::create_dir_all(&dir)?;
                *destination = Some((local(&dir)?, String::new()));
            }
            let (store, prefix) = destination.as_ref().context("no usage store")?;
            let base = root(prefix);
            if !stopping && swept != Some(at.date_naive()) {
                swept = Some(at.date_naive());
                let nodes = apps.iter().map(|a| a.node.clone()).collect();
                let (store, prefix) = (store.clone(), prefix.clone());
                tokio::spawn(async move {
                    if let Err(error) = sweep(&store, &prefix, remote, nodes, at.date_naive()).await
                    {
                        tracing::warn!(%error, "could not clean up old app usage");
                    }
                });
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

async fn sweep(
    store: &Store,
    prefix: &str,
    remote: bool,
    ours: Vec<String>,
    day: NaiveDate,
) -> anyhow::Result<()> {
    if remote {
        let nodes = live(store, prefix).await?;
        if let Some(first) = nodes
            .iter()
            .find(|n| !old(n) || n.version == wasmkeep_server::VERSION)
            && !ours.contains(&first.id)
        {
            return Ok(());
        }
    }
    let base = root(prefix);
    let cutoff = day - Months::new(13);
    let mut objects = store.list(Some(&base));
    let mut left = DELETE_LIMIT;
    while let Some(meta) = objects.try_next().await? {
        if entry(&base, &meta.location).is_some_and(|e| e.day < cutoff) {
            match store.delete(&meta.location).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
            left -= 1;
            if left == 0 {
                break;
            }
        }
    }
    Ok(())
}
