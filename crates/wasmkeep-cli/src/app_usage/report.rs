use super::*;
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// Read one app, even after deletion.
    #[arg(
        long,
        value_name = "T/A",
        value_parser = crate::parse_app,
        allow_hyphen_values = true,
        required_unless_present = "all",
        conflicts_with = "all"
    )]
    app: Option<(String, String)>,
    /// Read every app with saved usage, including deleted apps.
    #[arg(long)]
    all: bool,
    /// Sum one UTC day.
    #[arg(long, value_name = "YYYY-MM-DD", conflicts_with = "month")]
    day: Option<String>,
    /// Sum one UTC month. Defaults to the current month.
    #[arg(long, value_name = "YYYY-MM")]
    month: Option<String>,
    /// Read usage and live node versions under s3://BUCKET[/PREFIX].
    #[arg(
        long,
        required_unless_present = "data_dir",
        conflicts_with = "data_dir"
    )]
    bucket: Option<String>,
    /// Read local usage under the data directory of a standalone server.
    #[arg(long)]
    data_dir: Option<std::path::PathBuf>,
    /// Print all counters and coverage warnings as JSON.
    #[arg(long, conflicts_with = "csv")]
    json: bool,
    /// Print all counters as CSV with a separate row per warning.
    #[arg(long)]
    csv: bool,
}

pub(crate) fn run(args: &Args) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (store, prefix) = match &args.bucket {
        Some(url) => crate::open_bucket_unchecked(url)?,
        None => (
            local(args.data_dir.as_deref().context("missing data directory")?)?,
            String::new(),
        ),
    };
    print!("{}", rt.block_on(read(args, &store, &prefix, now()))?);
    Ok(())
}

#[derive(Default)]
struct App {
    totals: Totals,
    nodes: BTreeMap<String, Vec<Record>>,
}

fn stamp(at: i64) -> String {
    DateTime::from_timestamp(at, 0)
        .map(|d| d.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

fn checkpoints<'a>(records: impl Iterator<Item = &'a Record>) -> BTreeMap<i64, u32> {
    let mut times = BTreeMap::new();
    for record in records {
        for &at in &record.samples {
            let interval = times.entry(at).or_insert(record.interval);
            *interval = (*interval).max(record.interval);
        }
    }
    times
}

impl App {
    fn warnings(&mut self, app: &str, until: i64, current: bool, warnings: &mut Vec<String>) {
        let all = checkpoints(self.nodes.values().flatten());
        for (node, records) in &mut self.nodes {
            records.sort_by_key(|r| (r.start, r.samples.last().copied(), r.closed));
            let times = checkpoints(records.iter());
            for (i, record) in records.iter().enumerate() {
                if !record.closed {
                    let last = record.samples[record.samples.len() - 1];
                    // The current run normally has no final sample. Allow
                    // two sampling intervals, including the delayed PUT,
                    // without hiding unfinished history or peer gaps.
                    if current
                        && i + 1 == records.len()
                        && (0..=2 * i64::from(record.interval)).contains(&(until - last))
                    {
                        continue;
                    }
                    let end = records.get(i + 1).map_or(until, |r| r.start).max(last);
                    let gap = if last == end {
                        format!("Last sample at {}", stamp(last))
                    } else {
                        format!("Unconfirmed {} to {}", stamp(last), stamp(end))
                    };
                    let status = if i + 1 == records.len() {
                        " (may still be running)"
                    } else {
                        ""
                    };
                    warnings.push(format!(
                        "{app} {node} start {} has no end. {gap}{status}",
                        stamp(record.start)
                    ));
                }
            }
            // A peer at either edge can be the only evidence of silence
            // before the first sample or after the last one.
            let Some((&first, &initial)) = all.first_key_value() else {
                continue;
            };
            let Some(last) = all.last_key_value() else {
                continue;
            };
            let (mut from, mut interval) = (first, initial);
            for (&to, &next) in times.iter().chain([last]) {
                if to - from > 2 * i64::from(interval.max(next))
                    && (!times.contains_key(&from)
                        || !times.contains_key(&to)
                        || all.range(from + 1..to).next().is_some())
                {
                    warnings.push(format!("{app} {node} silent while peers wrote from {} to {}. May be idle or absent", stamp(from), stamp(to)));
                }
                (from, interval) = (to, next);
            }
        }
    }
}

pub(super) async fn read(
    args: &Args,
    store: &Store,
    prefix: &str,
    at: DateTime<Utc>,
) -> anyhow::Result<String> {
    let (first, after, period) = if let Some(day) = &args.day {
        let date = parse_day(day).context("expected --day YYYY-MM-DD")?;
        (date, date.succ_opt(), day.clone())
    } else {
        let month = args
            .month
            .clone()
            .unwrap_or_else(|| at.format("%Y-%m").to_string());
        let date = parse_day(&format!("{month}-01")).context("expected --month YYYY-MM")?;
        (date, date.checked_add_months(chrono::Months::new(1)), month)
    };
    let after = after.context("date out of range")?;
    let until = after
        .and_time(chrono::NaiveTime::MIN)
        .and_utc()
        .timestamp()
        .min(at.timestamp());
    let base = root(prefix);
    let mut folder = base.clone();
    if let Some((tenant, app)) = &args.app {
        folder = folder.join(tenant.as_str()).join(app.as_str());
        if let Some(day) = &args.day {
            folder = folder.join(day.as_str());
        }
    }
    let current = (first..after).contains(&at.date_naive());
    let (mut apps, mut warnings) = collect(store, base, folder, first..after, usize::MAX).await?;
    if args.bucket.is_some() {
        match live(store, prefix, now()).await {
            Ok(nodes) => {
                for node in nodes {
                    include_node(&mut apps, &mut warnings, &node, current);
                }
            }
            Err(_) => warnings.push("Cannot read live nodes. Older nodes may be missing".into()),
        }
    }
    for (name, app) in &mut apps {
        app.warnings(name, until, current, &mut warnings);
    }
    if apps.is_empty() {
        warnings.push(format!("No saved usage for {period} UTC"));
    }
    Ok(render(args, &period, &apps, &warnings))
}

fn include_node(
    apps: &mut BTreeMap<String, App>,
    warnings: &mut Vec<String>,
    node: &membership::NodeInfo,
    current: bool,
) {
    if old(node) {
        warnings.push(format!(
            "Live node {} reports {}. Releases before 0.25 write no usage",
            node.id, node.version
        ));
    }
    // Today's membership cannot establish who served a past period.
    if current && let Some(app) = apps.get_mut(&node.app) {
        app.nodes.entry(node.id.clone()).or_default();
    }
}

async fn collect(
    store: &Store,
    base: Key,
    folder: Key,
    days: std::ops::Range<NaiveDate>,
    limit: usize,
) -> anyhow::Result<(BTreeMap<String, App>, Vec<String>)> {
    let mut apps = BTreeMap::<String, App>::new();
    let mut warnings = Vec::new();
    let load = async |key: Key| {
        let Some(e) = entry(&base, &key) else {
            return Err(format!("Unrecognised usage key {key} was not counted"));
        };
        if !days.contains(&e.day) {
            return Ok(None);
        }
        let record = crate::status::metadata(store, &key)
            .await
            .and_then(|body| Record::decode(&body, e.day))
            .map_err(|error| format!("{key} was not counted. {error}"))?;
        Ok(Some((e, record)))
    };
    let mut reads = store
        .list(Some(&folder))
        .enumerate()
        .map(|(i, item)| async move {
            ensure!(i < limit, "Incomplete usage list. Too many objects.");
            Ok::<_, anyhow::Error>(load(item?.location).await)
        })
        .buffered(16);
    while let Some(result) = reads.try_next().await? {
        let (e, record) = match result {
            Ok(Some(pair)) => pair,
            Ok(None) => continue,
            Err(warning) => {
                warnings.push(warning);
                continue;
            }
        };
        let app = apps.entry(e.app).or_default();
        for (total, n) in app.totals.iter_mut().zip(record.totals) {
            *total = total
                .checked_add(u128::from(n))
                .context("usage total overflow")?;
        }
        app.nodes.entry(e.node).or_default().push(record);
    }
    warnings.sort_unstable();
    Ok((apps, warnings))
}

/// Use the same counters and gap checks with the already bounded membership.
pub(crate) async fn today(
    store: &Store,
    prefix: &str,
    name: &str,
    nodes: &[crate::status::Node],
    at: DateTime<Utc>,
) -> anyhow::Result<serde_json::Value> {
    let (tenant, app) = name.split_once('/').context("invalid app")?;
    let day = at.date_naive();
    let base = root(prefix);
    let folder = base.clone().join(tenant).join(app).join(day.to_string());
    let (mut apps, mut warnings) = collect(
        store,
        base,
        folder,
        day..day.succ_opt().context("invalid date")?,
        256,
    )
    .await?;
    let skipped = !warnings.is_empty();
    for node in nodes.iter().filter(|n| n.live && n.info.app == name) {
        include_node(&mut apps, &mut warnings, &node.info, true);
    }
    let mut result = json!({});
    if let Some(app) = apps.get_mut(name) {
        app.warnings(name, at.timestamp(), true, &mut warnings);
        for (field, total) in FIELDS.into_iter().zip(app.totals) {
            if matches!(field, "requests" | "sql_ns") {
                result[field] = json!(total.to_string());
            }
        }
    }
    result["warnings"] = json!(warnings);
    result["partial"] = json!(skipped);
    result["day"] = json!(day.to_string());
    Ok(result)
}

fn render(args: &Args, period: &str, apps: &BTreeMap<String, App>, warnings: &[String]) -> String {
    if args.json {
        // serde_json::Value cannot hold a u128 above u64::MAX. Write
        // counters as decimal JSON numbers and let serde escape all text.
        let mut out = format!(r#"{{"period_utc":{},"apps":["#, json!(period));
        for (i, (name, app)) in apps.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            let _ = write!(out, r#"{{"app":{}"#, json!(name));
            for (field, value) in FIELDS.iter().zip(app.totals) {
                let _ = write!(out, r#","{field}":{value}"#);
            }
            out.push('}');
        }
        let _ = writeln!(out, r#"],"warnings":{}}}"#, json!(warnings));
        return out;
    }
    let mut out = String::new();
    if args.csv {
        let _ = writeln!(out, "period_utc,app,{},warning", FIELDS.join(","));
        for (name, app) in apps {
            let name = if name.contains([',', '"', '\r', '\n']) {
                format!("\"{}\"", name.replace('"', "\"\""))
            } else {
                name.clone()
            };
            let _ = writeln!(
                out,
                "{period},{name},{},",
                app.totals.map(|n| n.to_string()).join(",")
            );
        }
        for warning in warnings {
            let _ = writeln!(
                out,
                "{period},{},\"{}\"",
                ",".repeat(FIELDS.len()),
                warning.replace('"', "\"\"")
            );
        }
    } else {
        let _ = writeln!(
            out,
            "Usage for {period} UTC\n{:<24} {:>10} {:>11} {:>11} {:>11} {:>11} {:>14}",
            "APP", "REQUESTS", "GUEST S", "SQL S", "ACTOR HOURS", "BUCKET OPS", "CLIENT SENT B"
        );
        for (name, app) in apps {
            let counts: BTreeMap<_, _> = FIELDS.into_iter().zip(app.totals).collect();
            let seconds = |field| counts[field] as f64 / 1e9;
            let calls: u128 = counts
                .iter()
                .filter(|(k, _)| {
                    k.starts_with("bucket_") && !matches!(**k, "bucket_sent" | "bucket_received")
                })
                .map(|(_, v)| *v)
                .sum();
            let _ = writeln!(
                out,
                "{name:<24} {:>10} {:>11.3} {:>11.3} {:>11.4} {calls:>11} {:>14}",
                counts["requests"],
                seconds("actor_ns") + seconds("front_ns"),
                seconds("sql_ns"),
                seconds("resident_ns") / 3600.0,
                counts["client_sent"]
            );
        }
        for warning in warnings {
            let _ = writeln!(out, "Warning. {warning}");
        }
    }
    out
}
