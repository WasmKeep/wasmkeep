//! Read-only operator data access (ADR 0033).
use anyhow::Context;
use clap::{Args, ValueEnum};
use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use wasmkeep_server::history::standing::{self, Standing};
use wasmkeep_server::history::{self, Point};
use wasmkeep_storage::{Rows, SqlValue};

#[derive(Debug, Args)]
pub(crate) struct Source {
    /// Actor's app, TENANT/APP.
    #[arg(value_name = "TENANT/APP", value_parser = crate::parse_app)]
    app: (String, String),
    /// Actor address, CLASS/NAME.
    actor: String,
    /// s3://BUCKET[/PREFIX]; endpoint, region and credentials from AWS_*.
    #[arg(long)]
    bucket: String,
    /// Capture-time boundary: RFC3339 or relative -15m, -2h, -1d.
    /// Uses LTX stamps, not upload times; only the retained current ancestry.
    #[arg(long, allow_hyphen_values = true, conflicts_with = "txid")]
    at: Option<String>,
    /// Exact retained transaction boundary on the current ancestry.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    txid: Option<u64>,
    /// Maximum replayed database bytes (twice the default server cap).
    #[arg(long, default_value_t = 2 * 1024 * 1024 * 1024u64, value_parser = clap::value_parser!(u64).range(65536..))]
    max_bytes: u64,
    /// Parent directory for the plaintext scratch copy.
    #[arg(long, value_name = "DIR")]
    tmpdir: Option<PathBuf>,
    /// Refuse an unavailable or mismatched owner hint (exit 3). A released
    /// version 2 record one generation past the head whose recorded head
    /// is the head matches (after an idle pass or a read-only wake); in
    /// version 1 such an actor is refused until it next writes.
    #[arg(long)]
    require_owner_match: bool,
    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
}

#[derive(Debug, Args)]
pub(crate) struct ExportArgs {
    #[command(flatten)]
    source: Source,
    /// New output SQLite file; existing files are never overwritten.
    #[arg(short, long, value_name = "FILE")]
    output: PathBuf,
}

#[derive(Debug, Args)]
pub(crate) struct SqlArgs {
    #[command(flatten)]
    source: Source,
    /// One read-only statement. Host/schema tables and PRAGMAs are denied.
    query: String,
    /// Output format (default: table on a terminal, csv otherwise).
    #[arg(long, value_enum)]
    format: Option<Format>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Format {
    Table,
    Csv,
    Tsv,
    Json,
    Jsonl,
}

pub(crate) fn export(args: &ExportArgs) -> anyhow::Result<()> {
    run(async {
        let from = Opening::new(&args.source).await?;
        let result = read(&args.source, &from, &args.output).await?;
        report(&result);
        println!(
            "Exported {} ({} bytes).",
            args.output.display(),
            result.bytes
        );
        Ok(())
    })
}

pub(crate) fn sql(args: &SqlArgs) -> anyhow::Result<()> {
    run(async {
        let from = Opening::new(&args.source).await?;
        let dir = match &args.source.tmpdir {
            Some(parent) => wasmkeep_cli::private_tempdir_in(parent)?,
            None => wasmkeep_cli::private_tempdir()?,
        };
        let path = dir.path().join("actor.db");
        let result = read(&args.source, &from, &path).await?;
        report(&result);
        let query = args.query.clone();
        let format = args.format;
        tokio::task::spawn_blocking(move || {
            let rows = wasmkeep_storage::readonly::query(&path, &query)?;
            let format = format.unwrap_or_else(|| {
                if std::io::stdout().is_terminal() {
                    Format::Table
                } else {
                    Format::Csv
                }
            });
            // The temporary directory lives until output completes, including errors.
            render(&rows, format, &mut std::io::stdout().lock())
        })
        .await?
    })
}

/// The actor to read, and what opens its app's history. An app that nothing
/// given opens is refused here, before a file is written.
struct Opening {
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    root: wasmkeep_cluster::state_root::StateRoot,
    actor: wasmkeep_runtime::ActorAddress,
    point: Point,
    opener: history::Opener,
}

impl Opening {
    async fn new(source: &Source) -> anyhow::Result<Self> {
        let (tenant, app) = &source.app;
        let (_, class, name) = crate::move_target(&source.actor, Some(&source.app))?;
        let actor = wasmkeep_runtime::ActorAddress::new(tenant, class, name)?;
        // Validate the app identifier with the same grammar as a tenant/class.
        wasmkeep_runtime::ActorAddress::application(tenant, app, "validation")?;
        let point = if let Some(at) = &source.at {
            Point::At(parse_at(at)?)
        } else if let Some(txid) = source.txid {
            Point::Txid(txid)
        } else {
            Point::Head
        };
        let keys = source.secrets.load()?;
        // Same builder and AWS_* environment as other CLI bucket commands. This
        // reader needs history, `state-keys/current` and optional ownership.
        let (store, prefix) = crate::open_bucket_unchecked(&source.bucket)?;
        let root = wasmkeep_cluster::state_root::StateRoot::new(&prefix, tenant, app);
        let opener = wasmkeep_cli::history_opener(&store, &root, keys).await?;
        wasmkeep_cli::print_warning(&opener).await;
        Ok(Self {
            store,
            root,
            actor,
            point,
            opener,
        })
    }
}

async fn read(source: &Source, from: &Opening, output: &Path) -> anyhow::Result<history::Export> {
    history::export_with_options(
        &from.store,
        &from.root,
        &from.actor,
        from.point,
        output,
        history::Options {
            max_bytes: source.max_bytes,
            tmpdir: source.tmpdir.as_deref(),
            require_owner_match: source.require_owner_match,
            opener: Some(&from.opener),
        },
    )
    .await
    .map_err(Into::into)
}

// Returning from select drops the export future and its TempDirs before exit.
pub(crate) use wasmkeep_cli::run_async as run;

pub(crate) fn finish(result: anyhow::Result<()>) -> anyhow::Result<()> {
    if let Err(error) = &result
        && failure_code(error) == 3
    {
        eprintln!("Error: {error}");
        wasmkeep_cli::server_log::exit(3);
    }
    result
}

fn failure_code(error: &anyhow::Error) -> i32 {
    if matches!(
        error.downcast_ref::<history::Error>(),
        Some(history::Error::OwnerMismatch { .. })
    ) {
        3
    } else {
        1
    }
}

pub(crate) fn parse_at(text: &str) -> anyhow::Result<i64> {
    if let Some(relative) = text.strip_prefix('-') {
        let (split, _) = relative
            .char_indices()
            .next_back()
            .context("--at needs RFC3339 or -15m/-2h/-1d")?;
        let (number, unit) = relative.split_at(split);
        let amount: i64 = number.parse().context("invalid relative --at amount")?;
        anyhow::ensure!(amount >= 0, "relative --at must be in the past");
        let multiplier = match unit {
            "s" => 1000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => anyhow::bail!("relative --at units: s, m, h, d"),
        };
        let ago = amount
            .checked_mul(multiplier)
            .context("relative --at is too large")?;
        let now = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        return now.checked_sub(ago).context("relative --at is too large");
    }
    Ok(chrono::DateTime::parse_from_rfc3339(text)
        .context("--at needs an RFC3339 time with timezone, or -15m/-2h/-1d")?
        .timestamp_millis())
}

fn report(result: &history::Export) {
    let stamp = chrono::DateTime::from_timestamp_millis(result.timestamp_ms)
        .map_or_else(|| result.timestamp_ms.to_string(), |t| t.to_rfc3339());
    eprintln!(
        "generation {} txid {}; captured {stamp}; {} of listed history; raw checksum {:016x}",
        result.position.generation,
        result.position.txid,
        if result.position == result.listed_head {
            "head"
        } else {
            "historical point"
        },
        result.raw_checksum
    );
    for line in standing_lines(&result.standing, result.left_out) {
        eprintln!("{line}");
    }
    match result.owner_generation {
        // Said above, and by more than the generations.
        _ if result.standing.name().is_some() => {}
        Some(g) if g == result.listed_head.generation => eprintln!(
            "Owner generation matches ({g}); this is a hint, not proof of acknowledgement. The newest segment may still be an unacknowledged tip."
        ),
        Some(g) => eprintln!(
            "Warning: newest segment generation {} differs from owner generation {g}; it may be an unacknowledged tip, overtaken by later history.",
            result.listed_head.generation
        ),
        None => eprintln!(
            "Warning: owner generation unavailable; the newest segment may be an unacknowledged tip, overtaken by later history."
        ),
    }
    if let Some(line) = recorded_line(result.owner_recorded.as_ref()) {
        eprintln!("{line}");
    }
    eprintln!(
        "LTX trailers, checksum chain, final checksum and integrity_check: ok; {} foreign-key violations; {} objects read in successful attempt, {} attempt(s); app tables: {}",
        result.verification.foreign_key_violations,
        result.objects,
        result.attempts,
        result.verification.tables.join(", ")
    );
    if let Some(label) = &result.verification.replaced {
        eprintln!("Replacement: {label}");
    } else if result.verification.tables.is_empty() {
        eprintln!(
            "Probably deleted: no application tables (no replacement label from this writer)."
        );
    }
}

/// How far what was read is certain, in an app that goes by its ownership records.
fn standing_lines(standing: &Standing, left_out: usize) -> Vec<String> {
    let mut lines = Vec::new();
    match standing {
        Standing::ByListing => return lines,
        Standing::Certified => lines.push(
            "Certified: the actor's ownership record says that its history ends there.".to_owned(),
        ),
        Standing::Provisional(why) => lines.push(format!(
            "Warning: provisional: {why}. It may lack the last writes that a node had told, or \
             hold some that the app leaves out. The \
             actor's next write settles it, or its next sleep after a wake."
        )),
    }
    if left_out > 0 {
        lines.push(format!(
            "{left_out} objects were left out: uploads of earlier holds that no later one built on."
        ));
    }
    lines
}

fn text_value(value: &SqlValue) -> String {
    match value {
        SqlValue::Null => String::new(),
        SqlValue::Integer(v) => v.to_string(),
        SqlValue::Real(v) => v.to_string(),
        SqlValue::Text(v) => v.clone(),
        SqlValue::Blob(v) => {
            use std::fmt::Write;
            let mut out = String::from("X'");
            for b in v {
                let _ = write!(out, "{b:02x}");
            }
            out.push('\'');
            out
        }
    }
}
fn json_value(value: &SqlValue) -> serde_json::Value {
    use base64::Engine;
    match value {
        SqlValue::Null => serde_json::Value::Null,
        SqlValue::Integer(v) if v.unsigned_abs() > (1 << 53) => v.to_string().into(),
        SqlValue::Integer(v) => (*v).into(),
        SqlValue::Real(v) => {
            serde_json::Number::from_f64(*v).map_or(serde_json::Value::Null, Into::into)
        }
        SqlValue::Text(v) => v.clone().into(),
        SqlValue::Blob(v) => base64::engine::general_purpose::STANDARD.encode(v).into(),
    }
}
fn unique_columns(columns: &[String]) -> Vec<String> {
    let mut used = std::collections::BTreeSet::new();
    columns
        .iter()
        .map(|name| {
            let mut candidate = name.clone();
            let mut i = 2;
            while !used.insert(candidate.clone()) {
                candidate = format!("{name}_{i}");
                i += 1;
            }
            candidate
        })
        .collect()
}
fn render(rows: &Rows, format: Format, out: &mut impl Write) -> anyhow::Result<()> {
    let columns = unique_columns(&rows.columns);
    if matches!(format, Format::Json | Format::Jsonl) {
        if matches!(format, Format::Json) {
            write!(out, "[")?;
        }
        for (index, row) in rows.values.iter().enumerate() {
            if index > 0 && matches!(format, Format::Json) {
                write!(out, ",")?;
            }
            let object: serde_json::Map<_, _> = columns
                .iter()
                .cloned()
                .zip(row.iter().map(json_value))
                .collect();
            serde_json::to_writer(&mut *out, &object)?;
            if matches!(format, Format::Jsonl) {
                writeln!(out)?;
            }
        }
        if matches!(format, Format::Json) {
            writeln!(out, "]")?;
        }
        return Ok(());
    }
    let escape = |s: &str| match format {
        Format::Csv if s.contains([',', '"', '\n', '\r']) => {
            format!("\"{}\"", s.replace('"', "\"\""))
        }
        Format::Tsv => s
            .replace('\\', "\\\\")
            .replace('\t', "\\t")
            .replace('\n', "\\n")
            .replace('\r', "\\r"),
        Format::Table => s
            .chars()
            .flat_map(|c| {
                if c.is_control() {
                    c.escape_default().collect::<Vec<_>>()
                } else {
                    vec![c]
                }
            })
            .take(80)
            .collect(),
        _ => s.to_owned(),
    };
    let lines: Vec<Vec<String>> = std::iter::once(columns)
        .chain(
            rows.values
                .iter()
                .map(|r| r.iter().map(text_value).collect()),
        )
        .map(|r| r.iter().map(|v| escape(v)).collect())
        .collect();
    let widths: Vec<usize> = (0..rows.columns.len())
        .map(|i| {
            lines
                .iter()
                .map(|r| r[i].chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    for row in lines {
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                write!(
                    out,
                    "{}",
                    match format {
                        Format::Csv => ",",
                        Format::Tsv => "\t",
                        _ => " | ",
                    }
                )?;
            }
            if matches!(format, Format::Table) {
                write!(out, "{cell:width$}", width = widths[i])?;
            } else {
                write!(out, "{cell}")?;
            }
        }
        write!(
            out,
            "{}",
            if matches!(format, Format::Csv) {
                "\r\n"
            } else {
                "\n"
            }
        )?;
    }
    Ok(())
}

#[derive(Debug, Args)]
pub(crate) struct HistoryArgs {
    /// The app, TENANT/APP.
    #[arg(value_name = "TENANT/APP", value_parser = crate::parse_app)]
    app: (String, String),
    /// The actor, CLASS/NAME.
    actor: String,
    /// The cluster's bucket, s3://BUCKET[/PREFIX]. Credentials, region and endpoint come
    /// from the AWS_* environment variables. It is only read.
    #[arg(long)]
    bucket: String,
    /// Read the history too, and rebuild the actor's database from it to check it.
    #[arg(long)]
    deep: bool,
    /// Print JSON, for scripts.
    #[arg(long)]
    json: bool,
    // Only `--deep` reads what an object holds.
    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
}
pub(crate) fn history(args: &HistoryArgs) -> anyhow::Result<()> {
    run(async {
        use wasmkeep_cluster::replication::{Listing, plan_restore};
        use wasmkeep_cluster::state_root::{Family, StateRoot};
        let (tenant, app) = &args.app;
        let (_, class, name) = crate::move_target(&args.actor, Some(&args.app))?;
        let actor = wasmkeep_runtime::ActorAddress::new(tenant, class, name)?;
        let keys = args.secrets.load()?;
        let (store, prefix) = crate::open_bucket_unchecked(&args.bucket)?;
        let root = StateRoot::new(&prefix, tenant, app);
        let encoded = wasmkeep_storage::encode_segment(actor.name());
        let tail = history::actor_tail(actor.class(), actor.name());
        let prefix = format!("{}/", root.bucket_key(Family::History, &tail));
        let gate = standing::Gate::of(&store, &root).await;
        let owner = standing::owner_of(&root, &tail);
        let list = || history::list_objects(&store, &prefix);
        let looked = standing::look(&store, &owner, &gate, list).await?;
        let objects = &looked.objects;
        let listing = Listing::from_keys(objects.keys().map(String::as_str));
        let plan = plan_restore(&listing)?;
        anyhow::ensure!(plan.head().txid != 0, "actor has no retained history");
        let chain = history::ancestry(&listing, plan.head());
        let snapshots: Vec<_> = chain
            .iter()
            .filter(|id| listing.snapshots.contains(id))
            .map(|id| serde_json::json!({"generation":id.generation,"txid":id.txid}))
            .collect();
        let oldest = chain
            .iter()
            .find(|id| listing.snapshots.contains(id) || id.txid == 1);
        let on_chain = listing
            .segments
            .iter()
            .filter(|s| chain.contains(&s.id))
            .count()
            + snapshots.len();
        let listed = objects.len() + looked.left_out.len();
        let bytes: u64 = objects
            .values()
            .chain(looked.left_out.values())
            .map(|m| m.size)
            .sum();
        let mut result = serde_json::json!({"head":{"generation":plan.head().generation,"txid":plan.head().txid}, "oldest_txid":oldest.map(|id|id.txid), "snapshots":snapshots,"objects":listed,"bytes":bytes,"off_chain":listed.saturating_sub(on_chain)});
        let standing = looked.standing(plan.head());
        standing.say(looked.left_out.len(), &mut result);
        let head_key = listing
            .segments
            .iter()
            .find(|segment| segment.id == plan.head())
            .map(wasmkeep_cluster::replication::segment_key)
            .unwrap_or_else(|| wasmkeep_cluster::replication::snapshot_key(plan.head()));
        result["head"]["landed_at"] = objects
            .get(&head_key)
            .map_or(serde_json::Value::Null, |meta| {
                serde_json::json!(meta.last_modified.to_rfc3339())
            });
        if args.deep {
            let opener = wasmkeep_cli::history_opener(&store, &root, keys).await?;
            wasmkeep_cli::print_warning(&opener).await;
            let mut stamps = Vec::new();
            for id in &chain {
                let name = listing
                    .segments
                    .iter()
                    .find(|s| s.id == *id)
                    .map(wasmkeep_cluster::replication::segment_key)
                    .or_else(|| {
                        (id.txid == 1 && listing.snapshots.contains(id))
                            .then(|| wasmkeep_cluster::replication::snapshot_key(*id))
                    });
                let Some(name) = name else {
                    continue;
                };
                let meta = objects
                    .get(&name)
                    .context("capture-time object missing from listing")?;
                let bytes = history::read_object(
                    &store,
                    &opener,
                    (actor.class(), &encoded, &name),
                    meta,
                    (2u64 << 30) + (129 << 20),
                )
                .await?;
                let (header, _) =
                    wasmkeep_storage::ltx::visit(&bytes, |_| Ok::<_, ()>(()), |_, _| Ok(()))
                        .map_err(|e| anyhow::anyhow!("invalid history capture header: {e:?}"))?;
                anyhow::ensure!(
                    header.max_txid == id.txid && !header.no_checksum(),
                    "capture header does not match history position"
                );
                stamps.push(serde_json::json!({"generation":id.generation,"txid":id.txid,"timestamp_ms":header.timestamp_ms}));
            }
            result["capture_times"] = serde_json::json!(stamps);
            let dir = wasmkeep_cli::private_tempdir()?;
            let export = history::export_with_options(
                &store,
                &root,
                &actor,
                Point::Head,
                &dir.path().join("actor.db"),
                history::Options {
                    opener: Some(&opener),
                    ..Default::default()
                },
            )
            .await?;
            result["deep"] = serde_json::json!({"generation":export.position.generation,"txid":export.position.txid,"timestamp_ms":export.timestamp_ms,"replacement":export.verification.replaced,"probably_deleted":export.verification.tables.is_empty() && export.verification.replaced.is_none()});
        }
        if args.json {
            println!("{}", result);
        } else {
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    #[test]
    fn signal_cleanup_child() {
        let Some(parent) = std::env::var_os("WASMKEEP_SIGNAL_TEST_DIR") else {
            return;
        };
        let result = run(async {
            let scratch = tempfile::tempdir_in(&parent)?;
            std::fs::write(scratch.path().join("plaintext"), b"private")?;
            std::fs::write(Path::new(&parent).join("ready"), b"")?;
            std::future::pending::<anyhow::Result<()>>().await
        });
        assert!(result.is_err());
        assert_eq!(std::fs::read_dir(parent).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn interrupt_and_termination_remove_scratch() {
        for signal in [rustix::process::Signal::INT, rustix::process::Signal::TERM] {
            let dir = tempfile::tempdir().unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "actor_read::tests::signal_cleanup_child"])
                .env("WASMKEEP_SIGNAL_TEST_DIR", dir.path())
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let start = std::time::Instant::now();
            while !dir.path().join("ready").exists() {
                if start.elapsed() > std::time::Duration::from_secs(10) {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("signal test child did not become ready");
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            rustix::process::kill_process(
                rustix::process::Pid::from_raw(child.id() as i32).unwrap(),
                signal,
            )
            .unwrap();
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                if start.elapsed() > std::time::Duration::from_secs(10) {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("signal cleanup did not finish");
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }

    #[test]
    fn owner_mismatch_has_a_distinct_exit_code() {
        assert_eq!(
            failure_code(&anyhow::Error::new(history::Error::OwnerMismatch {
                why: "another generation".into()
            })),
            3
        );
        assert_eq!(failure_code(&anyhow::anyhow!("ordinary error")), 1);
    }
    /// Where the nearest short digits read back as another double.
    #[test]
    fn a_real_is_printed_as_digits_that_read_back() {
        let lines = include_str!("../../wasmkeep-sdk/src/real-vectors.txt");
        for line in lines.lines().filter(|l| !l.starts_with('#')) {
            let v = f64::from_bits(u64::from_str_radix(&line[..16], 16).unwrap());
            for shown in [
                text_value(&SqlValue::Real(v)),
                json_value(&SqlValue::Real(v)).to_string(),
            ] {
                assert_eq!(shown.parse(), Ok(v), "{line}: {shown}");
            }
        }
    }
    #[test]
    fn output_formats_escape_values_and_preserve_types() {
        let rows = Rows {
            columns: ["v", "v", "blob", "null", "large"]
                .map(String::from)
                .to_vec(),
            values: vec![vec![
                SqlValue::Text("a,\"b\n\t\\".into()),
                SqlValue::Integer(4),
                SqlValue::Blob(vec![0, 255]),
                SqlValue::Null,
                SqlValue::Integer(i64::MAX),
            ]],
        };
        let rendered = |format| {
            let mut out = Vec::new();
            render(&rows, format, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        assert_eq!(
            rendered(Format::Csv),
            "v,v_2,blob,null,large\r\n\"a,\"\"b\n\t\\\",4,X'00ff',,9223372036854775807\r\n"
        );
        assert!(rendered(Format::Tsv).contains("a,\"b\\n\\t\\\\\t4\tX'00ff'\t\t"));
        let json: serde_json::Value = serde_json::from_str(&rendered(Format::Json)).unwrap();
        assert_eq!(json[0]["v_2"], 4);
        assert_eq!(json[0]["blob"], "AP8=");
        assert!(json[0]["null"].is_null());
        assert_eq!(json[0]["large"], i64::MAX.to_string());
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&rendered(Format::Jsonl)).unwrap(),
            json[0]
        );
        assert!(rendered(Format::Table).contains(" | "));
        assert_eq!(
            unique_columns(&["a".into(), "a".into(), "a_2".into()]),
            ["a", "a_2", "a_2_2"]
        );
    }
    #[test]
    fn timestamps_require_a_timezone_and_relative_units() {
        assert_eq!(parse_at("1970-01-01T00:00:01Z").unwrap(), 1000);
        assert_eq!(parse_at("1970-01-01T01:00:01+01:00").unwrap(), 1000);
        assert!(parse_at("-15m").is_ok());
        for invalid in [
            "-🌍",
            "yesterday",
            "2026-01-01",
            "-10x",
            "-9999999999999999999d",
        ] {
            assert!(parse_at(invalid).is_err());
        }
    }
}

/// What `actor export` says of a version 2 or 3 record's recorded head (ADR
/// 0035): the position a released owner froze, its stamp and whether it
/// is complete, and a version 3 record's witness or tail (ADR 0046);
/// `None` for a version 1 record or none.
pub(crate) fn recorded_line(
    recorded: Option<&wasmkeep_cluster::recorded_head::RecordedHead>,
) -> Option<String> {
    use wasmkeep_cluster::recorded_head::{Completeness, Position};
    let r = recorded?;
    let head = match r.head {
        Position::Unknown => "unknown".to_owned(),
        Position::Empty => "empty (before any history)".to_owned(),
        Position::Known {
            generation,
            txid,
            checksum,
        } => format!("generation {generation}, txid {txid}, checksum {checksum:016x}"),
    };
    let phase = match r.completeness {
        Completeness::Complete => "complete",
        Completeness::CompleteInherited => "complete (inherited)",
        Completeness::LowerBound => "a lower bound",
    };
    let store = |s: &wasmkeep_cluster::recorded_head::StoreId| -> String {
        s.0.iter().map(|b| format!("{b:02x}")).collect()
    };
    // Version 3 (ADR 0046): a pointer to acknowledged writes this listing
    // may lack.
    let (version, pointer) = match (&r.witness, &r.tail) {
        (Some(w), _) => (
            3,
            format!(
                " Its holder's witness is {} (store {}): writes acknowledged there may not be in \
                 this listing yet.",
                w.node.as_str(),
                store(&w.store)
            ),
        ),
        (None, Some(t)) => (
            3,
            format!(
                " It carries a tail on {} (store {}, generation {}): writes acknowledged there may \
                 not be in this listing until a hold resolves it, or `wasmkeep actor accept-loss` \
                 gives them up.",
                t.node.as_str(),
                store(&t.store),
                t.generation
            ),
        ),
        (None, None) => (2, String::new()),
    };
    let there = match r.in_bucket {
        None | Some(Position::Unknown) => String::new(),
        Some(Position::Empty) => " The bucket had confirmed nothing of it.".to_owned(),
        Some(Position::Known {
            generation, txid, ..
        }) => format!(" The bucket had confirmed it up to generation {generation}, txid {txid}."),
    };
    let lost = r.loss_accepted.map_or_else(String::new, |of| {
        format!(
            " An operator gave up writes of generation {of} (`wasmkeep actor accept-loss`): this \
             listing may never have had them."
        )
    });
    Some(format!(
        "Recorded head (wasmkeep-owner {version}): {head}, set at generation {}, {phase}; a \
         hint, not proof of what this listing holds.{pointer}{there}{lost}",
        r.set_at
    ))
}

#[cfg(test)]
mod recorded_tests {
    use super::recorded_line;
    use wasmkeep_cluster::recorded_head::{Completeness, Position, RecordedHead};

    #[test]
    fn a_version_2_record_names_its_head() {
        assert_eq!(recorded_line(None), None);
        let line = recorded_line(Some(&RecordedHead {
            head: Position::Known {
                generation: 4,
                txid: 9,
                checksum: 0xab,
            },
            set_at: 5,
            completeness: Completeness::Complete,
            loss_accepted: Some(3),
            ..RecordedHead::UNKNOWN
        }))
        .unwrap();
        assert!(
            line.contains("txid 9")
                && line.contains("set at generation 5")
                && line.contains("complete"),
            "{line}"
        );
        assert!(
            recorded_line(Some(&RecordedHead::UNKNOWN))
                .unwrap()
                .contains("unknown")
        );
        assert!(line.contains("wasmkeep-owner 2"), "{line}");
        assert!(line.contains("gave up writes of generation 3"), "{line}");
        // Version 3: labelled as such, with its pointer.
        let tail = recorded_line(Some(&RecordedHead {
            in_bucket: Some(Position::Known {
                generation: 4,
                txid: 7,
                checksum: 0xcd,
            }),
            tail: Some(wasmkeep_cluster::recorded_head::Tail {
                node: wasmkeep_cluster::recorded_head::NodeName::new("w").unwrap(),
                store: wasmkeep_cluster::recorded_head::StoreId([0xab; 16]),
                generation: 4,
            }),
            ..RecordedHead::UNKNOWN
        }))
        .unwrap();
        assert!(
            tail.contains("wasmkeep-owner 3")
                && tail.contains("tail on w")
                && tail.contains(&"ab".repeat(16))
                && tail.contains("generation 4")
                && tail.contains("accept-loss")
                && tail.contains("confirmed it up to generation 4, txid 7"),
            "{tail}"
        );
    }
}
