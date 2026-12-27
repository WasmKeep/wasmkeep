use super::*;
use anyhow::{Context as _, ensure};
use chrono::{NaiveDate, SecondsFormat};
use serde_json::{Value, json};

const GAP: &str = "Changes by older commands and direct bucket writes are missing.";
const UNANSWERED: &str = "unfinished or unknown";

#[derive(Debug, clap::Args)]
#[command(group(clap::ArgGroup::new("scope").required(true).args(["app","all","cluster"])))]
pub struct Args {
    /// Bucket shared by the cluster, s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// One app, including earlier uses of its name.
    #[arg(long, value_parser = crate::parse_app, value_name = "TENANT/APP")]
    app: Option<(String, String)>,
    /// Every app, including deleted apps.
    #[arg(long)]
    all: bool,
    /// Only changes outside any app.
    #[arg(long)]
    cluster: bool,
    /// From this instant, inclusive (RFC 3339 or YYYY-MM-DD in UTC).
    #[arg(long, value_name = "TIME")]
    since: Option<String>,
    /// Through this instant or UTC day, inclusive.
    #[arg(long, value_name = "TIME")]
    until: Option<String>,
    /// Print an array of records.
    #[arg(long, conflicts_with = "csv")]
    json: bool,
    /// Print a header and one row per record.
    #[arg(long)]
    csv: bool,
}

fn bound(text: &str, end: bool) -> anyhow::Result<i64> {
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        let midnight = date.and_hms_opt(0, 0, 0).context("invalid day")?;
        return Ok(midnight.and_utc().timestamp_millis() + if end { 86_399_999 } else { 0 });
    }
    let date = DateTime::parse_from_rfc3339(text).context("expected RFC 3339 or YYYY-MM-DD")?;
    Ok(date.timestamp_millis())
}

pub fn run(args: &Args) -> anyhow::Result<()> {
    let since = args
        .since
        .as_deref()
        .map(|s| bound(s, false))
        .transpose()?
        .unwrap_or(i64::MIN);
    let until = args
        .until
        .as_deref()
        .map(|s| bound(s, true))
        .transpose()?
        .unwrap_or(i64::MAX);
    ensure!(since <= until, "--since comes after --until");
    // The reader needs no permission on the cluster marker.
    let (bucket, prefix) = crate::open_bucket_unchecked(&args.bucket)
        .map_err(|_| anyhow::anyhow!("cannot open the changes bucket"))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let records = rt.block_on(list(&bucket, &prefix, args, since..=until))?;
    eprintln!("Operator names are declared. {GAP}");
    println!("{}", render(&records, args));
    Ok(())
}

async fn list(
    bucket: &Arc<dyn ObjectStore>,
    prefix: &str,
    args: &Args,
    range: std::ops::RangeInclusive<i64>,
) -> anyhow::Result<Vec<Value>> {
    let base = root(prefix);
    let folder = if let Some((t, a)) = &args.app {
        ensure!(valid_scope(&format!("{t}/{a}")), "invalid app name");
        base.clone().join(t.clone()).join(a.clone())
    } else if args.cluster {
        base.clone().join(CLUSTER)
    } else {
        base.clone()
    };
    let mut keys = Vec::new();
    let mut listed = bucket.list(Some(&folder));
    while let Some(item) = listed
        .try_next()
        .await
        .map_err(|_| anyhow::anyhow!("cannot list changes/. Need ListBucket"))?
    {
        let Some((scope, file)) = item
            .location
            .as_ref()
            .strip_prefix(base.as_ref())
            .and_then(|s| s.strip_prefix('/'))
            .and_then(|s| s.rsplit_once('/'))
        else {
            continue;
        };
        // Path::join encodes non-ASCII bytes. Match the plain name stored
        // in the intent, but only under its canonical bucket key.
        let Ok(name) = Path::from_url_path(scope) else {
            continue;
        };
        if !valid_scope(name.as_ref())
            || (name.as_ref() == CLUSTER) != args.cluster
            || Path::from(name.as_ref()).as_ref() != scope
        {
            continue;
        }
        if let Some((ms, id)) = key_parts(file)
            && range.contains(&ms)
        {
            keys.push((ms, id.to_owned(), name.to_string(), item.location));
        }
    }
    keys.sort_unstable_by(|a, b| b.cmp(a));
    let mut rows = Vec::new();
    for (ms, id, scope, path) in keys {
        let Some(intent) = get(bucket, &path).await? else {
            continue;
        };
        let end = get(bucket, &Path::parse(format!("{path}.end"))?).await?;
        let row =
            parse(&intent, end.as_deref(), ms, &id, &scope).context("unreadable change record")?;
        rows.push(row);
    }
    Ok(rows)
}

async fn get(bucket: &Arc<dyn ObjectStore>, path: &Path) -> anyhow::Result<Option<String>> {
    let failed = || anyhow::anyhow!("cannot read changes/. Need GetObject");
    let mut stream = match bucket.get(path).await {
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(failed()),
        Ok(got) => got.into_stream(),
    };
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.try_next().await.map_err(|_| failed())? {
        ensure!(
            bytes.len() + chunk.len() <= LIMIT,
            "change record too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(Some(
        String::from_utf8(bytes).map_err(|_| anyhow::anyhow!("invalid change text"))?,
    ))
}

fn lines(body: &str) -> Option<impl Iterator<Item = (&str, &str)>> {
    let mut lines = body.lines();
    let version = lines.next()?.strip_prefix("wasmkeep-change ")?;
    if !version.bytes().all(|b| b.is_ascii_digit()) || version.trim_start_matches('0').is_empty() {
        return None;
    }
    Some(lines.filter_map(|line| line.split_once(' ')))
}

const COLUMNS: &[&str] = &[
    "time",
    "app",
    "operation",
    "operator",
    "source",
    "machine",
    "cli",
    "request",
    "version_from",
    "version_to",
    "copy_of",
    "sequence_from",
    "sequence_to",
    "secrets",
    "retention_seconds",
    "recreated",
    "outcome",
    "error",
];

fn parse(intent: &str, end: Option<&str>, ms: i64, id: &str, scope: &str) -> Option<Value> {
    let mut row = json!({"secrets":[]});
    for (key, value) in lines(intent)? {
        match key {
            "time" | "request" | "app" | "operator" | "machine" | "cli" | "operation"
            | "source" => {
                if key != "app" && !label(value) || !row[key].is_null() {
                    return None;
                }
                row[key] = json!(value);
            }
            "secret" => {
                if !valid_secret(value) {
                    return None;
                }
                row["secrets"].as_array_mut()?.push(json!(value));
            }
            "retention_seconds" => row[key] = json!(value.parse::<u64>().ok()?),
            _ => {}
        }
    }
    if row["time"].as_str()?.parse::<i64>().ok()? != ms
        || row["app"] != scope
        || row["request"] != id
        || !matches!(row["source"].as_str()?, "flag" | "environment" | "login")
        || COLUMNS[..8].iter().any(|k| row[*k].is_null())
    {
        return None;
    }
    row["time"] =
        json!(DateTime::from_timestamp_millis(ms)?.to_rfc3339_opts(SecondsFormat::Millis, true));
    // A retry can win on a later sequence. Read its target as a whole.
    let target = |body: &str, row: &mut Value| -> Option<()> {
        for (key, value) in lines(body)? {
            match key {
                "version_from" | "version_to" | "copy_of" => {
                    if !label(value) {
                        return None;
                    }
                    row[key] = json!(value);
                }
                "sequence_from" | "sequence_to" => row[key] = json!(value.parse::<u64>().ok()?),
                _ => {}
            }
        }
        Some(())
    };
    target(intent, &mut row)?;
    if let Some(end) = end {
        for (key, value) in lines(end)? {
            match key {
                "outcome"
                    if label(value)
                        || value
                            .strip_prefix("switched, then failed at ")
                            .is_some_and(label) =>
                {
                    row[key] = json!(value)
                }
                "recreated" if value == "yes" => row[key] = json!(true),
                "error" if label(value) => row[key] = json!(value),
                _ => {}
            }
        }
        target(end, &mut row)?;
    }
    if row["outcome"].is_null() {
        row["outcome"] = json!(UNANSWERED)
    }
    Some(row)
}

fn field(row: &Value, name: &str) -> String {
    match &row[name] {
        Value::String(s) => s.clone(),
        Value::Array(names) => names
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" "),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

fn render(rows: &[Value], args: &Args) -> String {
    if args.json {
        return json!(rows).to_string();
    }
    if args.csv {
        let mut out = COLUMNS.join(",");
        for row in rows {
            out.push('\n');
            let cells = COLUMNS
                .iter()
                .map(|name| format!("\"{}\"", field(row, name).replace('"', "\"\"")))
                .collect::<Vec<_>>();
            out.push_str(&cells.join(","));
        }
        return out;
    }
    let mut out = format!(
        "{:<24}  {:<16}  {:<21}  {:<21}  {}",
        "TIME (UTC)", "APP", "OPERATION", "DECLARED (SOURCE)", "OUTCOME"
    );
    for row in rows {
        let get = |name| field(row, name);
        let mut line = format!(
            "{:<24}  {:<16}  {:<21}  {:<21}  {}",
            get("time"),
            get("app"),
            get("operation"),
            format!("{} ({})", get("operator"), get("source")),
            get("outcome")
        );
        if let Some(kind) = row["error"].as_str() {
            line.push_str(&format!(" ({kind})"))
        }
        wrap(&mut out, &line, "");
        let mut parts = Vec::new();
        for key in [
            "version_from",
            "version_to",
            "copy_of",
            "sequence_from",
            "sequence_to",
            "secrets",
            "retention_seconds",
            "recreated",
            "machine",
            "cli",
            "request",
        ] {
            let value = get(key);
            if !value.is_empty() {
                parts.push(format!("{key} {value}"))
            }
        }
        wrap(&mut out, &parts.join("  "), "    ");
    }
    out
}

fn wrap(out: &mut String, text: &str, indent: &str) {
    out.push('\n');
    out.push_str(indent);
    let mut width = indent.len();
    for word in text.split_inclusive(' ') {
        if width + word.len() > 100 && width > 4 && word.len() <= 96 {
            out.push_str("\n    ");
            width = 4;
        }
        for ch in word.chars() {
            if width + ch.len_utf8() > 100 {
                out.push_str("\n    ");
                width = 4;
            }
            out.push(ch);
            width += ch.len_utf8();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn args() -> Args {
        Args {
            app: None,
            cluster: false,
            all: true,
            json: false,
            csv: false,
            since: None,
            until: None,
            bucket: String::new(),
        }
    }

    #[test]
    fn later_change_lines_do_not_redefine_known_fields() {
        let id = "0123456789abcdef";
        let later = HEADER.replace('1', "20");
        let intent = format!(
            "{later}\ntime 10\nrequest {id}\napp t/a\noperation deploy\noperator Jo\nsource login\nmachine m\ncli 1.2.3\nsequence_to 2\nunknown planted-value\n"
        );
        let end = format!(
            "{later}\noutcome switched, then failed at objects\nother planted-value\nerror bucket\n"
        );
        let row = parse(&intent, Some(&end), 10, id, "t/a").unwrap();
        assert_eq!(row["sequence_to"], 2);
        assert_eq!(row["outcome"], "switched, then failed at objects");
        assert!(!row.to_string().contains("planted"));
        assert_eq!(
            parse(&intent, None, 10, id, "t/a").unwrap()["outcome"],
            UNANSWERED
        );
        assert!(parse(&intent, None, 11, id, "t/a").is_none());
        assert!(parse(&intent.replace(&later, "unrelated 1"), None, 10, id, "t/a").is_none());
        assert!(
            render(
                &[row],
                &Args {
                    csv: true,
                    ..args()
                }
            )
            .contains("\"switched, then failed at objects\"")
        );
    }

    #[tokio::test]
    async fn distinct_scopes_inclusive_days_and_bounded_collection() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let start = bound("2024-02-29", false).unwrap();
        let end = bound("2024-02-29", true).unwrap();
        assert_eq!(end, bound("2024-03-01T00:59:59.999+01:00", true).unwrap());
        let make = |app| Change::new(&store, "p/", app, Operation::Deploy, Some("a"));
        let change = make(Some(("t", "a")));
        let now = DateTime::from_timestamp_millis(bound("2025-03-31", false).unwrap()).unwrap();
        for i in 0..102 {
            let key = change
                .folder
                .clone()
                .join(format!("{:020}-{i:016x}", start - 1));
            store.put(&key, "old".into()).await.unwrap();
        }
        let keep = change
            .folder
            .clone()
            .join(format!("{start:020}-0000000000000000"));
        store.put(&keep, "boundary".into()).await.unwrap();
        change.prune(now).await.unwrap();
        assert_eq!(
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            3
        );
        change.prune(now).await.unwrap();
        store.delete(&keep).await.unwrap();
        for app in [Some(("t", "a")), Some(("t", "café")), None] {
            let change = make(app);
            change.before(Target::Other).await.unwrap();
            assert!(
                change
                    .create(&change.intent.get().unwrap().path, "overwrite".into())
                    .await
                    .is_err()
            );
            change.finish(&Ok(())).await;
            change
                .finish(&Err::<(), _>(anyhow::anyhow!("planted-value")))
                .await;
        }
        let rows = list(&store, "p", &args(), 0..=i64::MAX).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row["outcome"] == "ok"));
        assert!(
            list(&store, "p", &args(), start..=end)
                .await
                .unwrap()
                .is_empty()
        );
        let cluster = Args {
            cluster: true,
            all: false,
            ..args()
        };
        let rows = list(&store, "p", &cluster, 0..=i64::MAX).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["app"], CLUSTER);
    }
}
