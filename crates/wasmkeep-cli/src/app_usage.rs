//! Saved process counters (ADR 0059). No app state is opened here.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::{ObjectStore, ObjectStoreExt as _, path::Path as Key};
use wasmkeep_cluster::{membership, object_store::ObjectStoreBucket};
use wasmkeep_server::metrics::USAGE_FIELDS as FIELDS;

mod report;
mod writer;
pub(crate) use report::{Args, run, today};
pub(crate) use writer::Writer;

type Store = Arc<dyn ObjectStore>;
type Totals = [u128; FIELDS.len()];
// ADR 0059 keeps the daily record readable by older nodes.
type Daily = [u64; FIELDS.len()];
const INTERVAL: u32 = 300;
const HEADER: &str = "wasmkeep-usage 1";

#[derive(Debug, PartialEq)]
struct Record {
    // UTC seconds since the epoch. Keep the successful sample times so a
    // later replacement cannot hide a long pause in writes.
    start: i64,
    interval: u32,
    samples: Vec<i64>,
    closed: bool,
    totals: Daily,
}

impl Record {
    fn new(start: i64) -> Self {
        Self {
            start,
            interval: INTERVAL,
            samples: Vec::new(),
            closed: false,
            totals: Daily::default(),
        }
    }

    fn encode(&self) -> String {
        let mut text = format!(
            "{HEADER}\nstart {}\ninterval {}\nclosed {}\n",
            self.start,
            self.interval,
            u8::from(self.closed)
        );
        for at in &self.samples {
            let _ = writeln!(text, "sample {at}");
        }
        for (name, value) in FIELDS.iter().zip(self.totals) {
            let _ = writeln!(text, "{name} {value}");
        }
        text
    }

    fn decode(body: &[u8], day: NaiveDate) -> anyhow::Result<Self> {
        let mut lines = std::str::from_utf8(body)?.lines();
        // Later versions keep every form 1 name and its meaning. They
        // write 0 for retired counters. A break needs a new first word.
        let version = lines
            .next()
            .and_then(|h| h.strip_prefix("wasmkeep-usage "))
            .context("missing usage header")?
            .parse::<u32>()?;
        ensure!(version >= 1, "invalid usage version");
        let mut record = Self::new(0);
        let mut seen = std::collections::BTreeSet::new();
        for line in lines {
            let (name, value) = line.split_once(' ').unwrap_or((line, ""));
            match name {
                "sample" => {
                    record.samples.push(value.parse()?);
                    continue;
                }
                "start" => record.start = value.parse()?,
                "interval" => {
                    record.interval = value.parse()?;
                    ensure!(record.interval > 0, "invalid usage interval");
                }
                "closed" => {
                    ensure!(matches!(value, "0" | "1"), "invalid close flag");
                    record.closed = value == "1";
                }
                _ => {
                    let Some(i) = FIELDS.iter().position(|&f| f == name) else {
                        continue;
                    };
                    record.totals[i] = value.parse()?;
                }
            }
            ensure!(seen.insert(name), "duplicate usage field {name}");
        }
        ensure!(seen.len() == FIELDS.len() + 3, "missing usage field");
        let midnight = day.and_time(chrono::NaiveTime::MIN).and_utc().timestamp();
        let mut previous = record.start;
        ensure!(
            (midnight..midnight + 86400).contains(&previous) && !record.samples.is_empty(),
            "invalid usage start or no samples"
        );
        for &at in &record.samples {
            ensure!(
                (previous..=midnight + 86400).contains(&at),
                "invalid usage sample"
            );
            previous = at;
        }
        Ok(record)
    }
}

fn parse_day(s: &str) -> Option<NaiveDate> {
    let day = s.parse::<NaiveDate>().ok()?;
    (s.len() == 10 && day.to_string() == s).then_some(day)
}

fn root(prefix: &str) -> Key {
    Key::from(prefix.trim_matches('/')).join("usage")
}

struct Entry {
    app: String,
    day: NaiveDate,
    node: String,
}

fn entry(base: &Key, path: &Key) -> Option<Entry> {
    // Old deployments can have any two nonempty segments. Only accept
    // keys the writer could produce, including its exact escaping.
    let prefix = format!("{base}/");
    let relative = wasmkeep_cluster::object_store::written_key(&prefix, path)?;
    let mut parts = relative.split('/');
    let tenant = parts.next()?;
    let app = parts.next()?;
    let day = parse_day(parts.next()?)?;
    let (node, start) = parts.next()?.rsplit_once('-')?;
    if parts.next().is_some()
        || tenant.is_empty()
        || app.is_empty()
        || membership::validate_node_id(node).is_err()
        || start.len() != 32
        || !start.bytes().all(|b| b.is_ascii_hexdigit())
        || Key::from(relative.as_str()).as_ref() != path.as_ref().strip_prefix(&prefix)?
    {
        return None;
    }
    Some(Entry {
        app: format!("{tenant}/{app}"),
        day,
        node: node.into(),
    })
}

fn now() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}

fn horizon_ms() -> u64 {
    wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_server::LeaseConfig::default_safe(),
    )
}

async fn live(
    store: &Store,
    prefix: &str,
    at: DateTime<Utc>,
) -> anyhow::Result<Vec<membership::NodeInfo>> {
    let directory = ObjectStoreBucket::new(store.clone(), prefix);
    let mut nodes = membership::all_heartbeats(&directory).await?;
    let at = u64::try_from(at.timestamp_millis())?;
    let horizon = horizon_ms();
    nodes.retain(|n| membership::is_live(n, at, horizon));
    Ok(nodes)
}

fn old(node: &membership::NodeInfo) -> bool {
    use wasmkeep_cluster::app_format::floor::Minor;
    Minor::of_node_version(&node.version).is_some_and(|v| {
        v < Minor {
            major: 0,
            minor: 25,
        }
    })
}

fn local(dir: &std::path::Path) -> anyhow::Result<Store> {
    Ok(Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(dir)?.with_fsync(true),
    ))
}
