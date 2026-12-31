use super::*;
use anyhow::{Context as _, ensure};
use chrono::{NaiveDate, SecondsFormat};
use futures_util::StreamExt as _;
use serde_json::{Value, json};

const GAP: &str =
    "Older commands, failed intents with --allow-unrecorded and direct bucket writes leave gaps.";
const UNANSWERED: &str = "unfinished or unknown";

#[derive(Debug, clap::Args)]
#[command(group(clap::ArgGroup::new("scope").required(true).args(["app","all","cluster"])))]
pub struct Args {
    /// Bucket shared by the cluster, s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// One app, including earlier uses of its name.
    #[arg(long, value_parser = crate::parse_app, value_name = "TENANT/APP", allow_hyphen_values = true)]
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
        scope_folder(&base, &app_scope(t, a))?
    } else if args.cluster {
        base.clone().join(CLUSTER)
    } else {
        base.clone()
    };
    records(bucket, base, folder, args.cluster, range, false).await
}

/// Newest first. The inspector only needs a short window, including a
/// little more history to identify the deployment behind later commands.
pub async fn recent(
    bucket: &Arc<dyn ObjectStore>,
    prefix: &str,
    app: Option<(&str, &str)>,
    at: DateTime<Utc>,
) -> anyhow::Result<Vec<Value>> {
    let base = root(prefix);
    let scope = app.map_or_else(|| CLUSTER.to_owned(), |(t, a)| app_scope(t, a));
    let folder = scope_folder(&base, &scope)?;
    let start = at
        .checked_sub_months(Months::new(13))
        .context("invalid date")?;
    records(
        bucket,
        base,
        folder,
        app.is_none(),
        start.timestamp_millis()..=at.timestamp_millis(),
        true,
    )
    .await
}

// Only the intent names the actor. Do not read outcomes or print operator names.
pub(crate) async fn copies(
    bucket: &Arc<dyn ObjectStore>,
    root: &wasmkeep_cluster::state_root::StateRoot,
    actor: &wasmkeep_runtime::ActorAddress,
) -> anyhow::Result<crate::actor_copies::Found> {
    let scope = app_scope(root.tenant(), root.app());
    let folder = scope_folder(&super::root(root.prefix()), &scope)?;
    let mut listed = bucket.list(Some(&folder));
    let mut found = crate::actor_copies::Found::default();
    let mut intents = Vec::new();
    while let Some(meta) = listed.try_next().await? {
        let Some((ms, id)) = meta.location.filename().and_then(key_parts) else {
            continue;
        };
        if intents.len() == 1000 {
            return Ok(crate::actor_copies::Found::unknown(
                "Over 1000 intents. Check app changes.",
            ));
        }
        intents.push((ms, id.to_owned(), meta));
    }
    for (ms, id, meta) in intents {
        let intent = get(bucket, &meta.location, LIMIT)
            .await?
            .context("change disappeared")?;
        let row = parse(&intent, ms, &id, &scope).context("unreadable change")?;
        if row["class"] == actor.class() && row["actor"] == actor.name() {
            found.object(&meta);
        }
    }
    Ok(found)
}

async fn records(
    bucket: &Arc<dyn ObjectStore>,
    base: Path,
    folder: Path,
    cluster: bool,
    range: std::ops::RangeInclusive<i64>,
    bounded: bool,
) -> anyhow::Result<Vec<Value>> {
    let mut count = 0;
    let mut keys = Vec::new();
    let mut listed = bucket.list(Some(&folder));
    while let Some(item) = listed
        .try_next()
        .await
        .map_err(|_| anyhow::anyhow!("cannot list changes/. Need ListBucket"))?
    {
        count += 1;
        ensure!(
            !bounded || count <= 10_000,
            "Incomplete change list. More than 10,000 objects."
        );
        let Some((scope, file)) = item
            .location
            .as_ref()
            .strip_prefix(base.as_ref())
            .and_then(|s| s.strip_prefix('/'))
            .and_then(|s| s.rsplit_once('/'))
        else {
            continue;
        };
        if (scope == CLUSTER) == cluster
            && let Some((ms, id)) = key_parts(file)
            && range.contains(&ms)
            && let Some(name) = app_name(scope)
        {
            keys.push((ms, id.to_owned(), scope.to_owned(), name, item.location));
        }
    }
    keys.sort_unstable_by(|a, b| b.cmp(a));
    let mut rows = Vec::new();
    let limit = if bounded {
        if cluster { 10 } else { 30 }
    } else {
        usize::MAX
    };
    let cap = if bounded { 64 << 10 } else { LIMIT };
    // Preserve order and the command's sequential reads. Bound the latency
    // of a page with many recent changes by reading eight pairs at once.
    let mut reads = futures_util::stream::iter(keys.into_iter().take(limit))
        .map(|(ms, id, scope, name, path)| async move {
            let Some(intent) = get(bucket, &path, cap).await? else {
                ensure!(!bounded, "Change disappeared during read");
                return Ok::<_, anyhow::Error>(None);
            };
            let unreadable = |key: &Path| {
                json!({
                    "outcome": "unreadable", "key": key.as_ref(), "request": id,
                    "time": timestamp(ms),
                })
            };
            let mut row = if let Some(mut row) = parse(&intent, ms, &id, &scope) {
                let key = Path::parse(format!("{path}.end"))?;
                match get(bucket, &key, cap).await? {
                    None => row["outcome"] = json!(UNANSWERED),
                    Some(end) => {
                        let mut result = json!({});
                        if outcome(&end, &mut result).is_none() {
                            result = json!({"outcome":"unreadable","key":key.as_ref()});
                        }
                        if let (Value::Object(fields), Value::Object(extra)) = (&mut row, result) {
                            fields.extend(extra);
                        }
                    }
                }
                row
            } else {
                unreadable(&path)
            };
            row["app"] = Value::String(name);
            Ok(Some(row))
        })
        .buffered(if bounded { 8 } else { 1 });
    while let Some(row) = reads.try_next().await? {
        rows.extend(row);
    }
    Ok(rows)
}

async fn get(
    bucket: &Arc<dyn ObjectStore>,
    path: &Path,
    cap: usize,
) -> anyhow::Result<Option<String>> {
    let failed = || anyhow::anyhow!("cannot read changes/. Need GetObject");
    let mut stream = match bucket.get(path).await {
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(failed()),
        Ok(got) => got.into_stream(),
    };
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.try_next().await.map_err(|_| failed())? {
        // Empty text fails the header check. A malformed object still
        // has a key, unlike one removed while the reader was listing.
        if bytes.len() + chunk.len() > cap {
            return Ok(Some(String::new()));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Some(String::from_utf8(bytes).unwrap_or_default()))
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
    "outcome_time",
    "step",
    "key",
    "class",
    "actor",
    "nodes",
    "floor_from",
    "floor_to",
    "archive_id",
    "apps",
    "actors",
    "maps",
];

fn app_name(scope: &str) -> Option<String> {
    if scope == CLUSTER {
        return Some(CLUSTER.to_owned());
    }
    let name = wasmkeep_server::percent_decode(scope)?;
    let (tenant, app) = name.split_once('/')?;
    if tenant.is_empty() || app.is_empty() || app.contains('/') {
        return None;
    }
    (app_scope(tenant, app) == scope).then_some(name)
}

fn timestamp(ms: i64) -> Option<String> {
    Some(DateTime::from_timestamp_millis(ms)?.to_rfc3339_opts(SecondsFormat::Millis, true))
}

fn parse(intent: &str, ms: i64, id: &str, scope: &str) -> Option<Value> {
    let mut row = json!({});
    for (key, value) in lines(intent)? {
        match key {
            "time" | "request" | "app" | "operator" | "machine" | "cli" | "operation"
            | "source" => {
                if key != "app" && !label(value) || !row[key].is_null() {
                    return None;
                }
                row[key] = json!(value);
            }
            "class" | "actor" | "node" => {
                let decoded = wasmkeep_server::percent_decode(value)?;
                if decoded.is_empty() || segment(&decoded) != value {
                    return None;
                }
                if key == "node" {
                    wasmkeep_cluster::membership::validate_node_id(&decoded).ok()?;
                    if row["nodes"].is_null() {
                        row["nodes"] = json!([]);
                    }
                    row["nodes"].as_array_mut()?.push(json!(decoded));
                } else {
                    row[key] = json!(decoded);
                }
            }
            "floor_from" | "floor_to" => {
                if Minor::of_version(value)?.to_string() != value {
                    return None;
                }
                row[key] = json!(value);
            }
            "archive_id" if !archive_line(value).is_empty() => row[key] = json!(value),
            "apps" | "actors" | "maps" | "retention_seconds" | "secrets" => {
                row[key] = json!(value.parse::<u64>().ok()?)
            }
            _ => {}
        }
    }
    if row["time"].as_str()?.parse::<i64>().ok()? != ms
        || row["app"] != scope
        || row["request"] != id
        || COLUMNS[..8].iter().any(|k| row[*k].is_null())
    {
        return None;
    }
    row["time"] = json!(timestamp(ms)?);
    target(intent, &mut row)?;
    Some(row)
}

fn target(body: &str, row: &mut Value) -> Option<()> {
    for (key, value) in lines(body)? {
        match key {
            "version_from" | "version_to" | "copy_of" => {
                let id = wasmkeep_server::percent_decode(value)?;
                if id.is_empty() || version_id(&id) != value {
                    return None;
                }
                row[key] = json!(id);
            }
            "sequence_from" | "sequence_to" => row[key] = json!(value.parse::<u64>().ok()?),
            _ => {}
        }
    }
    Some(())
}

fn outcome(end: &str, row: &mut Value) -> Option<()> {
    for (key, value) in lines(end)? {
        match key {
            "time" if row["outcome_time"].is_null() => {
                row["outcome_time"] = json!(timestamp(value.parse().ok()?)?);
            }
            "outcome" | "step" | "error" if label(value) && row[key].is_null() => {
                row[key] = json!(value);
            }
            "recreated" if value == "yes" && row[key].is_null() => row[key] = json!(true),
            "time" | "outcome" | "step" | "error" | "recreated" => return None,
            _ => {}
        }
    }
    if row["outcome"].is_null()
        || row["outcome_time"].is_null()
        || (row["outcome"] == "switched-then-failed" && row["step"].is_null())
    {
        return None;
    }
    target(end, row)
}

fn field(row: &Value, name: &str) -> String {
    match &row[name] {
        Value::String(s) if s.chars().any(char::is_control) => s.escape_debug().to_string(),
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
                .map(|name| {
                    let mut cell = field(row, name);
                    if cell.trim_start().starts_with(['=', '+', '-', '@']) {
                        cell.insert(0, '\'');
                    }
                    format!("\"{}\"", cell.replace('"', "\"\""))
                })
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
        if let Some(step) = row["step"].as_str() {
            line.push_str(&format!(" at {step}"))
        }
        if let Some(kind) = row["error"].as_str() {
            line.push_str(&format!(" ({kind})"))
        }
        wrap(&mut out, &line, "");
        let mut parts = Vec::new();
        for key in [
            "key",
            "outcome_time",
            "version_from",
            "version_to",
            "copy_of",
            "sequence_from",
            "sequence_to",
            "secrets",
            "class",
            "actor",
            "nodes",
            "floor_from",
            "floor_to",
            "archive_id",
            "apps",
            "actors",
            "maps",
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
    fn app_scopes_are_canonical_and_distinct() {
        for (tenant, app, scope) in [
            ("-Team", "A_B~#%", "-Team/A_B%7E%23%25"),
            ("_cluster", "web", "%5Fcluster/web"),
            ("%5Fcluster", "web", "%255Fcluster/web"),
            ("a", "café", "a/caf%C3%A9"),
            ("a", "..", "a/%2E%2E"),
            ("a", "x\noperator y", "a/x%0Aoperator y"),
        ] {
            assert_eq!(app_scope(tenant, app), scope);
            assert_eq!(app_name(scope).unwrap(), format!("{tenant}/{app}"));
        }
        for alias in ["_cluster/web", "a/%62", "a/b%2Fc", "a/b/c", "a/%FF"] {
            assert!(app_name(alias).is_none());
        }
        let rows = [json!({"app":"-Team/web"}), json!({"app":"a/x\noperator y"})];
        let table = render(&rows, &args());
        assert!(table.contains("-Team/web"));
        assert!(table.contains(r"a/x\noperator y"));
        assert!(
            render(
                &rows,
                &Args {
                    csv: true,
                    ..args()
                }
            )
            .contains("\"'-Team/web\"")
        );
    }

    #[test]
    fn only_the_numeric_count_reaches_the_reader() {
        let id = "0123456789abcdef";
        let intent = format!(
            "{HEADER}\ntime 10\nrequest {id}\napp t/a\noperation secrets-set\noperator Jo\nsource login\nmachine m\ncli 1.2.3\nsecret\nsecret \nsecret cart/TOKEN\nsecrets 0\n"
        );
        let row = parse(&intent, 10, id, "t/a").unwrap();
        assert_eq!(row["secrets"], 0);
        assert!(!row.to_string().contains("cart/TOKEN"));
        assert!(parse(&intent.replace("secrets 0", "secrets TOKEN"), 10, id, "t/a").is_none());
    }

    #[test]
    fn later_change_lines_do_not_redefine_known_fields() {
        let id = "0123456789abcdef";
        let later = HEADER.replace('1', "20");
        let intent = format!(
            "{later}\ntime 10\nrequest {id}\napp t/a\noperation deploy\noperator Jo\nsource login\nmachine m\ncli 1.2.3\nsequence_to 2\nunknown planted-value\n"
        );
        let end = format!(
            "{later}\ntime 123\noutcome switched-then-failed\nstep objects\nother planted-value\nerror bucket\n"
        );
        let mut row = parse(&intent, 10, id, "t/a").unwrap();
        outcome(&end, &mut row).unwrap();
        assert_eq!(row["sequence_to"], 2);
        assert_eq!(row["outcome"], "switched-then-failed");
        assert_eq!(row["step"], "objects");
        assert_eq!(row["outcome_time"], "1970-01-01T00:00:00.123Z");
        assert!(render(std::slice::from_ref(&row), &args()).contains("at objects"));
        assert!(!row.to_string().contains("planted"));
        assert!(parse(&intent, 11, id, "t/a").is_none());
        assert!(parse(&intent.replace(&later, "unrelated 1"), 10, id, "t/a").is_none());
        assert!(
            render(
                &[row],
                &Args {
                    csv: true,
                    ..args()
                }
            )
            .contains("\"objects\"")
        );
    }

    #[test]
    fn machine_and_cli_use_the_label_rule() {
        for valid in ["host-2", "0.25.0-rc.1+build"] {
            assert_eq!(known_label(valid), valid);
        }
        for invalid in ["=value", "host\noperator Jo", "1.0\t", &"a".repeat(256)] {
            assert_eq!(known_label(invalid), "unknown");
        }
    }

    #[test]
    fn both_generations_of_ids_and_escaped_versions_round_trip() {
        let old = wasmkeep_server::apps::Current::parse(b"a6d0b3dd3883b630 1 3\n").unwrap();
        let new = wasmkeep_cluster::control::new_request_id();
        let copy = "-old~#%/\nstep forged";
        let text = target_lines(Target::Deploy {
            from: Some(&old),
            version: &new,
            seq: 2,
            copy_of: Some(copy),
        });
        assert!(text.contains("version_from a6d0b3dd3883b630\n"));
        assert!(text.contains(&format!("version_to {new}\n")));
        assert!(text.contains("copy_of -old%7E%23%25%2F%0Astep forged\n"));
        let mut row = json!({});
        target(&format!("{HEADER}\n{text}"), &mut row).unwrap();
        assert_eq!(row["copy_of"], copy);
        assert!(
            render(
                &[row],
                &Args {
                    csv: true,
                    ..args()
                }
            )
            .contains("'-old")
        );
    }

    #[test]
    fn only_the_requested_count_goes_in_the_intent() {
        for op in [Operation::Set(3), Operation::Unset(3), Operation::Reset(3)] {
            let mut details = String::new();
            op.append_details(&mut details);
            assert_eq!(details, "secrets 3\n");
        }
        for op in [Operation::RotateKey, Operation::FinishRotation] {
            let mut details = String::new();
            op.append_details(&mut details);
            assert!(details.is_empty());
        }
    }

    #[test]
    fn the_largest_count_fits_near_the_limit() {
        let mut body = "x".repeat(LIMIT - 60);
        let op = Operation::Unset(usize::MAX);
        op.append_details(&mut body);
        assert!(body.len() <= LIMIT);
        assert!(body.ends_with(&format!("secrets {}\n", usize::MAX)));
    }

    #[tokio::test]
    async fn a_name_that_cannot_be_a_secret_neither_leaks_nor_blocks_the_change() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let names = ["TOKEN", "not=a-name"];
        let op = Operation::Unset(names.len());
        let change = Change::new(&store, "", Some(("t", "a")), op, Some("a"));
        change.run(async { Ok(()) }).await.unwrap();
        let key = change.intent.get().unwrap().as_ref().unwrap();
        let text = store.get(key).await.unwrap().bytes().await.unwrap();
        assert!(!std::str::from_utf8(&text).unwrap().contains("not=a-name"));
        let rows = list(&store, "", &args(), 0..=i64::MAX).await.unwrap();
        assert_eq!(rows[0]["secrets"], 2);
        assert!(!std::str::from_utf8(&text).unwrap().contains("TOKEN"));
        assert_eq!(rows[0]["outcome"], "ok");
    }

    #[tokio::test]
    async fn secret_changes_hide_names_scopes_and_values() -> anyhow::Result<()> {
        use wasmkeep_server::secret_store::SecretStore;
        use wasmkeep_server::secrets::{CONNECTION_SCOPE, FRONT_SCOPE, SecretSet, SecretsKey};

        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let record = |op| {
            let change = Change::new(&bucket, "", Some(("t", "a")), op, Some("Jo"));
            let store = SecretStore::new(bucket.clone(), "", "t", "a").for_operator(change.clone());
            (change, store)
        };
        let entries = [
            ("privateclass", "CLASS_TOKEN", "planted-class-value"),
            (FRONT_SCOPE, "FRONT_TOKEN", "planted-front-value"),
            (
                CONNECTION_SCOPE,
                "private_binding",
                "postgres://user:planted_password@host/db",
            ),
        ];
        let mut set = SecretSet::default();
        for (scope, name, value) in entries {
            set.set(scope, name, value)?;
        }
        set.check_connections()?;
        let key = SecretsKey::generate()?;
        let keys = std::slice::from_ref(&key);
        let (change, store) = record(Operation::Set(set.count()));
        // A connection check can start the intent before the sequence is known.
        change.begin().await?;
        let seq = store
            .change(keys, &key, |current| current.set_all(&set))
            .await??;
        change.finish(&Ok(seq)).await;

        for (scope, name, _) in entries {
            let (change, store) = record(Operation::Unset(1));
            let seq = store
                .change(keys, &key, |current| {
                    assert!(current.unset(scope, name));
                    anyhow::Ok(())
                })
                .await??;
            change.finish(&Ok(seq)).await;
        }
        let (change, store) = record(Operation::Reset(set.count()));
        let seq = store.reset(&key, &set).await?;
        change.finish(&Ok(seq)).await;

        let new = SecretsKey::generate()?;
        let (change, store) = record(Operation::RotateKey);
        let seq = store.change(keys, &new, |_| anyhow::Ok(())).await??;
        change.finish(&Ok(seq)).await;
        assert_eq!(store.read_current(&[new]).await?.1, set);

        let (change, _) = record(Operation::Set(1));
        change.begin().await?;
        let error = SecretStoreError::Bucket(format!("{} {}", entries[2].1, entries[2].2));
        change.finish(&Err::<(), _>(error.into())).await;

        let mut objects = bucket.list(Some(&root("")));
        let mut intents = 0;
        let mut outcomes = 0;
        let mut failures = 0;
        while let Some(meta) = objects.try_next().await? {
            let key = &meta.location;
            let bytes = bucket.get(key).await?.bytes().await?;
            let body = std::str::from_utf8(&bytes)?;
            for (scope, name, value) in entries {
                for planted in [scope, name, value, "planted_password"] {
                    assert!(!key.as_ref().contains(planted));
                    assert!(!body.contains(planted));
                }
            }
            if key.as_ref().ends_with(".end") {
                outcomes += 1;
                assert!(!body.contains("secrets "));
                if body.contains("outcome failed\n") {
                    assert!(body.contains("error bucket\n"));
                    failures += 1;
                }
            } else {
                intents += 1;
                assert!(body.contains("operator Jo\n"));
                assert!(body.contains(&format!("machine {}\n", machine())));
            }
        }
        assert_eq!((intents, outcomes, failures), (7, 7, 1));
        Ok(())
    }

    fn stamp(dir: &std::path::Path, key: &Path, time: DateTime<Utc>) {
        std::fs::File::options()
            .write(true)
            .open(dir.join(key.as_ref()))
            .unwrap()
            .set_modified(time.into())
            .unwrap();
    }

    #[tokio::test]
    async fn a_clock_fourteen_months_ahead_removes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let change = Change::new(&store, "", Some(("t", "a")), Operation::Deploy, Some("a"));
        let fast = DateTime::<Utc>::from(SystemTime::now());
        let now = fast - Months::new(14);
        let folder = change.folder().unwrap();
        let key = |time: DateTime<Utc>| {
            folder
                .clone()
                .join(format!("{:020}-0000000000000000", time.timestamp_millis()))
        };
        let recent = key(now);
        let written = key(fast);
        for path in [&recent, &written] {
            store.put(path, "recent".into()).await.unwrap();
            stamp(dir.path(), path, now);
        }
        change.prune(&written).await.unwrap();
        store.head(&recent).await.unwrap();
    }

    #[tokio::test]
    async fn prune_uses_bucket_stamps_and_keeps_the_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let change = Change::new(&store, "p", Some(("t", "a")), Operation::Deploy, Some("a"));
        let folder = change.folder().unwrap();
        let put = async |id: u64, date: &str| {
            let key = folder.clone().join(format!("{:020}-{id:016x}", 10));
            store.put(&key, "test".into()).await.unwrap();
            let time = DateTime::<Utc>::from_timestamp_millis(bound(date, false).unwrap()).unwrap();
            stamp(dir.path(), &key, time);
            key
        };
        let written = put(0, "2025-03-31").await;
        let keep = put(1, "2024-02-29").await;
        for i in 2..104 {
            put(i, "2024-02-28").await;
        }
        let count = async || {
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len()
        };
        change.prune(&folder.join("missing")).await.unwrap();
        assert_eq!(count().await, 104);
        change.prune(&written).await.unwrap();
        assert_eq!(count().await, 4);
        change.prune(&written).await.unwrap();
        assert_eq!(count().await, 2);
        store.head(&keep).await.unwrap();
    }

    #[tokio::test]
    async fn distinct_scopes_and_inclusive_days() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let start = bound("2024-02-29", false).unwrap();
        let end = bound("2024-02-29", true).unwrap();
        assert_eq!(end, bound("2024-03-01T00:59:59.999+01:00", true).unwrap());
        let make = |app| Change::new(&store, "p/", app, Operation::Deploy, Some("a"));
        for app in [
            Some(("t", "a")),
            Some(("t", "café")),
            Some((CLUSTER, "web")),
            None,
        ] {
            let change = make(app);
            change.before(Target::Other).await.unwrap();
            if app == Some((CLUSTER, "web")) {
                let key = change.intent.get().unwrap().as_ref().unwrap();
                assert!(key.as_ref().starts_with("p/changes/%5Fcluster/web/"));
            }
            assert!(
                change
                    .create(
                        change.intent.get().unwrap().as_ref().unwrap(),
                        "overwrite".into()
                    )
                    .await
                    .is_err()
            );
            change.finish(&Ok(())).await;
            change
                .finish(&Err::<(), _>(anyhow::anyhow!("planted-value")))
                .await;
        }
        let rows = list(&store, "p", &args(), 0..=i64::MAX).await.unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().any(|row| row["app"] == "_cluster/web"));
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
