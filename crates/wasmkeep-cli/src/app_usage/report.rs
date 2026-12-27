use super::*;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// Read one app, even after deletion.
    #[arg(long, value_name="T/A", value_parser=crate::parse_app, required_unless_present="all", conflicts_with="all")]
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

impl App {
    fn warnings(&mut self, app: &str, until: i64, warnings: &mut Vec<String>) {
        let all: BTreeSet<_> = self
            .nodes
            .values()
            .flatten()
            .flat_map(|r| r.samples.iter().copied())
            .collect();
        for (node, records) in &mut self.nodes {
            records.sort_by_key(|r| r.start);
            let times: BTreeSet<_> = records
                .iter()
                .flat_map(|r| r.samples.iter().copied())
                .collect();
            for (i, record) in records.iter().enumerate() {
                if !record.closed {
                    let last = record.samples[record.samples.len() - 1];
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
            let Some(&first) = all.first() else { continue };
            let Some(&last) = all.last() else { continue };
            let mut from = first;
            for to in times.iter().copied().chain([last]) {
                if to - from > 600
                    && (!times.contains(&from)
                        || !times.contains(&to)
                        || all.range(from + 1..to).next().is_some())
                {
                    warnings.push(format!("{app} {node} silent while peers wrote from {} to {}. May be idle or absent", stamp(from), stamp(to)));
                }
                from = to;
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
        wasmkeep_runtime::ActorAddress::new(tenant, app, "usage")?;
        folder = folder.join(tenant.as_str()).join(app.as_str());
        if let Some(day) = &args.day {
            folder = folder.join(day.as_str());
        }
    }
    let mut apps = BTreeMap::<String, App>::new();
    let mut warnings = Vec::new();
    let mut objects = store.list(Some(&folder));
    while let Some(meta) = objects.try_next().await? {
        let key = &meta.location;
        let Some(e) = entry(&base, key) else {
            warnings.push(format!("Unrecognised usage key {key:?}"));
            continue;
        };
        if !(first..after).contains(&e.day) {
            continue;
        }
        let body = crate::status::metadata(store, key)
            .await
            .with_context(|| format!("reading {key}"))?;
        let record = Record::decode(&body, e.day).with_context(|| format!("reading {key}"))?;
        let app = apps.entry(format!("{}/{}", e.tenant, e.app)).or_default();
        for (total, n) in app.totals.iter_mut().zip(record.totals) {
            *total = total.checked_add(n).context("usage total overflow")?;
        }
        app.nodes.entry(e.node.into()).or_default().push(record);
    }
    if args.bucket.is_some() {
        match live(store, prefix).await {
            Ok(nodes) => {
                for node in nodes {
                    if old(&node) {
                        warnings.push(format!(
                            "Live node {} reports {}. Releases before 0.25 write no usage",
                            node.id, node.version
                        ));
                    }
                    // Today's membership cannot establish who served a past period.
                    if (first..after).contains(&at.date_naive())
                        && let Some(app) = apps.get_mut(&node.app)
                    {
                        app.nodes.entry(node.id).or_default();
                    }
                }
            }
            Err(_) => warnings.push("Cannot read live nodes. Older nodes may be missing".into()),
        }
    }
    for (name, app) in &mut apps {
        app.warnings(name, until, &mut warnings);
    }
    if apps.is_empty() {
        warnings.push(format!("No saved usage for {period} UTC"));
    }
    Ok(render(args, &period, &apps, &warnings))
}

fn render(args: &Args, period: &str, apps: &BTreeMap<String, App>, warnings: &[String]) -> String {
    if args.json {
        let rows: Vec<_> = apps
            .iter()
            .map(|(name, app)| {
                let mut row = json!({"app": name});
                for (field, value) in FIELDS.iter().zip(app.totals) {
                    row[*field] = json!(value);
                }
                row
            })
            .collect();
        return format!(
            "{}\n",
            json!({"period_utc":period,"apps":rows,"warnings":warnings})
        );
    }
    let mut out = String::new();
    if args.csv {
        let _ = writeln!(out, "period_utc,app,{},warning", FIELDS.join(","));
        for (name, app) in apps {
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
            let seconds = |field| Duration::from_nanos(counts[field]).as_secs_f64();
            let calls: u128 = counts
                .iter()
                .filter(|(k, _)| {
                    k.starts_with("bucket_") && !matches!(**k, "bucket_sent" | "bucket_received")
                })
                .map(|(_, v)| u128::from(*v))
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
