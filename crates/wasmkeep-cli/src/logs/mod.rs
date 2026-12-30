//! One app per query. Both ends apply the same filter.
mod event;
mod journal;
mod merge;

use anyhow::{Context, Result, ensure};
pub(crate) use event::{Format, Json, Output, set_nodes};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

const LEVELS: [&str; 5] = ["trace", "debug", "info", "warn", "error"];
const DEFAULT_UNIT: &str = "wasmkeep.service";

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// Read only this TENANT/APP.
    #[arg(long, value_name = "TENANT/APP")]
    app: String,
    /// File of node names, SSH host aliases and system units.
    #[arg(long, group = "source", required_unless_present_any = ["local", "read_journal"])]
    nodes: Option<PathBuf>,
    /// Run journalctl here without SSH.
    #[arg(long, group = "source")]
    local: bool,
    /// Fixed SSH command. Pin the app and unit here. Read filters from stdin.
    #[arg(long, group = "source", requires = "unit")]
    read_journal: bool,
    /// System service on this host. Defaults to wasmkeep.service with --local.
    #[arg(long, conflicts_with = "nodes")]
    unit: Option<String>,
    /// How far back to start.
    #[arg(long, default_value = "10m", value_parser = humantime::parse_duration, conflicts_with = "read_journal")]
    since: Duration,
    /// Keep reading until Ctrl-C.
    #[arg(long, conflicts_with = "read_journal")]
    follow: bool,
    /// Read one actor.
    #[arg(long, value_name = "CLASS/NAME", conflicts_with = "read_journal")]
    actor: Option<String>,
    /// Minimum severity.
    #[arg(long, value_parser = LEVELS, default_value = "trace", conflicts_with = "read_journal")]
    level: String,
    /// Print one JSON object per event.
    #[arg(long, conflicts_with = "read_journal")]
    json: bool,
}

struct Node {
    name: String,
    host: Option<String>,
    unit: String,
}

fn label(s: &str) -> bool {
    s.len() <= 255
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn service(unit: &str) -> bool {
    unit.ends_with(".service") && unit.split('@').all(label) && unit.len() <= 255
}

fn inventory(path: &Path) -> Result<Vec<Node>> {
    use crate::project::{Source, known_keys, string, table};
    let text = std::fs::read_to_string(path)?;
    let src = Source { text: &text, path };
    let root =
        toml::de::DeTable::parse(&text).map_err(|_| anyhow::anyhow!("invalid nodes file"))?;
    let root = root.get_ref();
    known_keys(&src, root, "the file", &["nodes"]).map_err(anyhow::Error::msg)?;
    let nodes = table(&src, root, "nodes")
        .map_err(anyhow::Error::msg)?
        .context("missing [nodes]")?;
    ensure!((1..=64).contains(&nodes.len()), "list 1 to 64 nodes");
    let mut out = Vec::new();
    for key in nodes.keys() {
        let name = key.get_ref().as_ref();
        ensure!(label(name), "invalid node name");
        let t = table(&src, nodes, name)
            .map_err(anyhow::Error::msg)?
            .context("expected node table")?;
        known_keys(&src, t, name, &["host", "unit"]).map_err(anyhow::Error::msg)?;
        let read = |k| {
            string(&src, t, k, name)
                .map_err(anyhow::Error::msg)?
                .with_context(|| format!("{name} needs {k}"))
        };
        let host = read("host")?;
        let unit = read("unit")?;
        ensure!(
            label(&host) && service(&unit),
            "invalid SSH alias or unit for {name}"
        );
        out.push(Node {
            name: name.into(),
            host: Some(host),
            unit,
        });
    }
    Ok(out)
}

struct Query {
    app: String,
    unit: String,
    since: u64,
    follow: bool,
    actor: Option<String>,
    level: String,
}

impl Query {
    fn request(&self) -> Value {
        json!({
            "app": self.app,
            "unit": self.unit,
            "since": self.since,
            "follow": self.follow,
            "actor": self.actor,
            "level": self.level,
        })
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.app
                .split_once('/')
                .is_some_and(|(t, a)| wasmkeep_runtime::is_identifier(t)
                    && wasmkeep_runtime::is_identifier(a)),
            "expected TENANT/APP"
        );
        ensure!(service(&self.unit), "expected a system service name");
        ensure!(
            self.actor.as_ref().is_none_or(|s| s
                .split_once('/')
                .is_some_and(|(c, n)| wasmkeep_runtime::ActorAddress::new("app", c, n).is_ok())),
            "expected CLASS/NAME"
        );
        ensure!(LEVELS.contains(&self.level.as_str()), "invalid level");
        ensure!(
            (1..=31 * 86400).contains(&self.since),
            "use a duration from 1s to 31 days"
        );
        Ok(())
    }

    fn matches(&self, row: &Value) -> bool {
        row["v"] == 1
            && row["app"] == self.app
            && self.actor.as_ref().is_none_or(|s| {
                s.split_once('/')
                    .is_some_and(|(c, n)| row["class"] == c && row["actor"] == n)
            })
            && LEVELS
                .iter()
                .skip_while(|l| **l != self.level)
                .any(|l| row["level"] == *l)
    }
}

// Bound allocation even when a peer never sends a newline.
async fn line(input: &mut (impl AsyncBufRead + Unpin), limit: usize) -> Result<Option<String>> {
    let mut s = String::new();
    if input.take(limit as u64).read_line(&mut s).await? == 0 {
        return Ok(None);
    }
    ensure!(s.pop() == Some('\n'), "short or oversized log frame");
    Ok(Some(s))
}

pub(crate) fn run(args: Args) -> Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    if args.read_journal {
        return rt.block_on(journal::read(
            &args.app,
            args.unit.as_deref().context("missing unit")?,
        ));
    }
    let nodes = match &args.nodes {
        Some(path) => inventory(path)?,
        None => vec![Node {
            name: "local".into(),
            host: None,
            unit: args.unit.clone().unwrap_or_else(|| DEFAULT_UNIT.into()),
        }],
    };
    rt.block_on(merge::run(args, nodes))
}
