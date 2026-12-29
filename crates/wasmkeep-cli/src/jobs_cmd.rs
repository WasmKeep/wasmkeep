//! Per-job platform commands over the app's existing bucket request path.
use crate::app_operator::{App, nodes};
use anyhow::Context as _;
use futures_util::{StreamExt as _, stream};
use serde_json::{Value, json};
use wasmkeep_server::apps::{Current, Manifest};
use wasmkeep_server::asks::JobCall;

#[derive(Debug, clap::Subcommand)]
pub(crate) enum JobsCommand {
    /// Show every job of one deploy, with unavailable rows for missing answers.
    List(AppArgs),
    /// Show one job's state.
    Show(NamedArgs),
    /// Pause future starts; an active call may still finish.
    Pause(ChangeArgs),
    /// Resume a job from the current time.
    Resume(ChangeArgs),
    /// Request a manual run. Reuse the same id when checking an uncertain retry.
    Run(RunArgs),
}

#[derive(Debug, clap::Args)]
pub(crate) struct AppArgs {
    /// The app, TENANT/APP.
    #[arg(long, value_name="TENANT/APP", value_parser=crate::parse_app)]
    app: (String, String),
    /// Shared bucket: s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// Print the structured response.
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
}

#[derive(Debug, clap::Args)]
pub(crate) struct NamedArgs {
    #[command(flatten)]
    app: AppArgs,
    /// The job's name in the selected manifest.
    #[arg(value_parser=job_name)]
    name: String,
}

#[derive(Debug, clap::Args)]
pub(crate) struct ChangeArgs {
    #[command(flatten)]
    named: NamedArgs,
    #[command(flatten)]
    record: crate::RecordArgs,
}

#[derive(Debug, clap::Args)]
pub(crate) struct RunArgs {
    #[command(flatten)]
    change: ChangeArgs,
    /// Explicit deduplication id, 1 to 128 UTF-8 bytes. Keep it for retries.
    #[arg(long, value_parser=request_id)]
    request_id: String,
}

fn job_name(value: &str) -> Result<String, String> {
    wasmkeep_runtime::is_identifier(value)
        .then(|| value.to_owned())
        .ok_or_else(|| "invalid job name".into())
}
fn request_id(value: &str) -> Result<String, String> {
    (1..=128)
        .contains(&value.len())
        .then(|| value.to_owned())
        .ok_or_else(|| "request id must contain 1 to 128 UTF-8 bytes".into())
}

pub(crate) fn run(command: &JobsCommand) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let (args, named, mutation) = match command {
        JobsCommand::List(args) => (args, None, None),
        JobsCommand::Show(args) => (&args.app, Some(args.name.as_str()), None),
        JobsCommand::Pause(args) | JobsCommand::Resume(args) => (
            &args.named.app,
            Some(args.named.name.as_str()),
            Some(&args.record),
        ),
        JobsCommand::Run(args) => (
            &args.change.named.app,
            Some(args.change.named.name.as_str()),
            Some(&args.change.record),
        ),
    };
    let result = rt.block_on(async {
        let app = App::open(&args.app, &args.bucket, &args.secrets).await?;
        let (current, manifest) = snapshot(&app).await?;
        if let Some(name) = named {
            anyhow::ensure!(manifest.jobs.contains_key(name), "missing job {name}");
        }
        let nodes = nodes::of_app(&app).await?;
        if named.is_some() {
            anyhow::ensure!(nodes.iter().any(|n| n.live), "no node of {} is live", app.named);
        }
        let asked = app.asked();
        let value = if let Some(name) = named {
            let (call, operation) = match command {
                JobsCommand::Show(_) => (JobCall::Show { name:name.into() }, None),
                JobsCommand::Pause(_) => (JobCall::Pause { name:name.into() }, Some(wasmkeep_cli::changes::Operation::JobPause(name.into(), current.seq))),
                JobsCommand::Resume(_) => (JobCall::Resume { name:name.into() }, Some(wasmkeep_cli::changes::Operation::JobResume(name.into(), current.seq))),
                JobsCommand::Run(args) => (JobCall::Run { name:name.into(), request_id:args.request_id.clone() }, Some(wasmkeep_cli::changes::Operation::JobRun(name.into(), current.seq))),
                JobsCommand::List(_) => anyhow::bail!("list does not target one job"),
            };
            if let Some(operation) = operation {
                let change = mutation.context("missing recording arguments")?.recording().change(
                    &app.store, app.root.prefix(), Some((&args.app.0, &args.app.1)), operation);
                change.begin().await?;
                let result = asked.job(&nodes, current.seq, call, &|| change.outcome_unknown()).await;
                if result.is_ok() {
                    change.outcome_confirmed();
                    if matches!(command, JobsCommand::Run(_)) { change.requested(); }
                }
                change.finish(&result).await;
                result.with_context(|| format!("job {name}: check `wasmkeep app jobs show` before assuming failure; a submitted operation may still complete"))?
            } else { asked.job(&nodes, current.seq, call, &|| {}).await? }
        } else {
            list(&asked, &nodes, current.seq, &manifest).await
        };
        if args.json { println!("{value:#}"); }
        else {
            if matches!(command, JobsCommand::Run(_)) {
                println!("Manual run requested{}.", if value["duplicate"] == true { " (already accepted)" } else { "" });
            }
            print_lines(&app.named, &value);
        }
        Ok(())
    });
    match mutation {
        Some(record) => record.report(result),
        None => result,
    }
}

/// Select the pointer once, then use only its immutable manifest directory.
async fn snapshot(app: &App) -> anyhow::Result<(Current, Manifest)> {
    let current = app
        .app_ref
        .current()
        .await?
        .context("app is not deployed yet")?;
    let manifest = app.app_ref.manifest(&current.version).await?;
    Ok((current, manifest))
}

async fn list(
    asked: &nodes::Asked<'_>,
    nodes: &[nodes::Node],
    seq: u64,
    manifest: &Manifest,
) -> Value {
    collect_rows(seq, manifest.jobs.keys().cloned(), async |name| {
        anyhow::ensure!(nodes.iter().any(|n| n.live), "no live node");
        asked.job(nodes, seq, JobCall::Show { name }, &|| {}).await
    })
    .await
}

async fn collect_rows<F, Fut>(seq: u64, names: impl IntoIterator<Item = String>, fetch: F) -> Value
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = anyhow::Result<Value>>,
{
    let mut names: Vec<_> = names.into_iter().collect();
    names.sort();
    let rows = stream::iter(names)
        .map(|name| {
            let pending = fetch(name.clone());
            async move {
                match pending.await {
                    Ok(answer) => answer["job"].clone(),
                    Err(error) => {
                        json!({"name":name, "unavailable":true, "reason":error.to_string()})
                    }
                }
            }
        })
        .buffered(16)
        .collect::<Vec<_>>()
        .await;
    json!({"sequence":seq, "jobs":rows})
}

fn print_lines(app: &str, value: &Value) {
    println!("{app}, deploy {}", value["sequence"]);
    let rows = value["jobs"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(&value["job"]));
    for row in rows {
        let name = row["name"].as_str().unwrap_or("?");
        if row["unavailable"] == true {
            println!(
                "{name}: unavailable ({})",
                row["reason"].as_str().unwrap_or("no matching answer")
            );
        } else {
            let text = |field: &str| row[field].as_str().unwrap_or("?");
            println!(
                "{name}: {}, next {}",
                if row["paused"] == true {
                    "paused"
                } else {
                    "enabled"
                },
                row["next_ms"]
            );
            println!("  schedule {} ({})", text("cron"), text("timezone"));
            println!(
                "  target {}/{} {}",
                text("class"),
                text("actor"),
                text("path")
            );
            if let Some(id) = row["active"]["run_id"].as_str() {
                println!(
                    "  active run {id}, attempt {}, started {}",
                    row["active"]["attempt"], row["started_ms"]
                );
            } else {
                println!("  active none");
            }
            if !row["last"].is_null() {
                let last = &row["last"];
                println!(
                    "  last run {}: {}, status {}, failed {}, finished {}",
                    last["run"]["run_id"].as_str().unwrap_or("?"),
                    last["kind"].as_str().unwrap_or("?"),
                    last["status"],
                    last["failed"],
                    last["finished_ms"]
                );
            } else {
                println!("  last none");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn list_bounds_inflight_work_and_keeps_sorted_unavailable_rows() {
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let gate = tokio::sync::Barrier::new(16);
        let rows = collect_rows(
            7,
            (0..32).rev().map(|i| format!("job{i:02}")),
            async |name| {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                gate.wait().await;
                // Complete each batch out of order.
                tokio::time::sleep(std::time::Duration::from_millis(
                    32 - name[3..].parse::<u64>().unwrap(),
                ))
                .await;
                active.fetch_sub(1, Ordering::SeqCst);
                if name == "job05" {
                    anyhow::bail!("not reconciled")
                }
                Ok(json!({"sequence":7,"job":{"name":name}}))
            },
        )
        .await;
        assert_eq!(peak.load(Ordering::SeqCst), 16);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(rows["sequence"], 7);
        for (i, row) in rows["jobs"].as_array().unwrap().iter().enumerate() {
            assert_eq!(row["name"], format!("job{i:02}"));
        }
        assert_eq!(rows["jobs"][5]["unavailable"], true);
        assert_eq!(rows["jobs"][5]["reason"], "not reconciled");
    }
}
