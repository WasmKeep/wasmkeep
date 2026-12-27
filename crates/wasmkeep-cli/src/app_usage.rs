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
pub(crate) use report::{Args, run};
pub(crate) use writer::Writer;

type Store = Arc<dyn ObjectStore>;
type Totals = [u64; FIELDS.len()];
const HEADER: &str = "wasmkeep-usage 1";

#[derive(Debug, Default, PartialEq)]
struct Record {
    // UTC seconds since the epoch. Keep the successful sample times so a
    // later replacement cannot hide a long pause in writes.
    start: i64,
    samples: Vec<i64>,
    closed: bool,
    totals: Totals,
}

impl Record {
    fn encode(&self) -> String {
        let mut text = format!(
            "{HEADER}\nstart {}\nclosed {}\n",
            self.start,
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
        let version = lines
            .next()
            .and_then(|h| h.strip_prefix("wasmkeep-usage "))
            .context("missing usage header")?
            .parse::<u32>()?;
        ensure!(version >= 1, "invalid usage version");
        let mut record = Self::default();
        let mut seen = std::collections::BTreeSet::new();
        for line in lines {
            let (name, value) = line.split_once(' ').unwrap_or((line, ""));
            match name {
                "sample" => {
                    record.samples.push(value.parse()?);
                    continue;
                }
                "start" => record.start = value.parse()?,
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
        ensure!(seen.len() == FIELDS.len() + 2, "missing usage field");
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

struct Entry<'a> {
    tenant: &'a str,
    app: &'a str,
    day: NaiveDate,
    node: &'a str,
}

fn entry<'a>(base: &Key, path: &'a Key) -> Option<Entry<'a>> {
    let mut parts = path
        .as_ref()
        .strip_prefix(base.as_ref())?
        .strip_prefix('/')?
        .split('/');
    let tenant = parts.next()?;
    let app = parts.next()?;
    let day = parse_day(parts.next()?)?;
    let (node, start) = parts.next()?.rsplit_once('-')?;
    if parts.next().is_some()
        || !wasmkeep_runtime::is_identifier(tenant)
        || !wasmkeep_runtime::is_identifier(app)
        || membership::validate_node_id(node).is_err()
        || start.len() != 32
        || !start.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    Some(Entry {
        tenant,
        app,
        day,
        node,
    })
}

fn now() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}

async fn live(store: &Store, prefix: &str) -> anyhow::Result<Vec<membership::NodeInfo>> {
    let directory = ObjectStoreBucket::new(store.clone(), prefix);
    let mut nodes = membership::all_heartbeats(&directory).await?;
    let horizon = wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_server::LeaseConfig::default_safe(),
    );
    let at = crate::status::now_ms();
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
