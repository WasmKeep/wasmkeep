//! The wasmkeep command-line tool: serve, dev, deploy, cluster, actor, secrets, new.

#![forbid(unsafe_code)]

mod actor_list;
mod actor_read;
mod actor_restore;
mod actor_where;
mod app_delete;
mod app_format_cmd;
mod app_usage;
mod inspect;
use wasmkeep_cli::backup;
use wasmkeep_cli::changes::{Operation, Recording};
use wasmkeep_cli::{open_bucket_unchecked, parse_app, parse_bucket};
mod actor_cmd;
mod app_operator;
mod assets;
mod build_cmd;
mod certificate_cmd;
mod cluster_cmd;
mod delete_guard;
mod deploy;
mod dev;
mod dev_project;
mod diagnose;
mod edge;
mod jobs_cmd;
mod logs;
mod map_cmd;
mod map_operator;
mod needs;
mod new_cmd;
mod node_file;
mod project;
mod restore_guard;
#[cfg(test)]
#[path = "../tests/support/sealed_app.rs"]
mod sealed_app;
mod secrets_cmd;
mod serve;
mod serve_many;
mod serve_project;
mod state_cmd;
mod status;
mod test_kit_cmd;
mod upgrade_cmd;
mod usage;

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context as _;
use clap::{Args, Parser, Subcommand};
use tracing_subscriber::EnvFilter;
use wasmkeep_runtime::{ComponentCache, Runtime, RuntimeConfig};
use wasmkeep_server::apps::AppRef;
use wasmkeep_server::{ActorConfig, ActorService, App, ClusterConfig, HttpComponent};

use actor_cmd::*;
use cluster_cmd::*;
use deploy::*;
use serve::*;

use wasmkeep_cli::changes::RecordArgs;

#[derive(Debug, Parser)]
#[command(
    name = "wasmkeep",
    version = wasmkeep_server::VERSION,
    about = "Self-hosted actor platform for Wasm components"
)]
struct Cli {
    /// Declare who makes a recorded change. Defaults to WASMKEEP_OPERATOR, then the login name.
    #[arg(long, global = true, value_name = "NAME")]
    operator: Option<String>,

    /// glibc arena cap before threads start; 0 preserves glibc/environment defaults.
    /// Default: available cores clamped to 2..8. No-op outside Linux/glibc.
    #[arg(long, global = true, default_value_t = wasmkeep_runtime::default_malloc_arena_max(), value_parser = clap::value_parser!(i32).range(0..))]
    malloc_arena_max: i32,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Read one app's system journal on this machine or across SSH hosts.
    Logs(logs::Args),
    /// Open a local bucket inspector, read-only by default.
    #[command(mut_arg("allow_unrecorded", |arg| arg.hide(true)))]
    Inspect(inspect::Args),
    /// Collect unused static assets and expired versions from an app's bucket.
    #[command(subcommand)]
    Assets(AssetsCommand),
    /// Export changed states to local Parquet files in one read-only poll.
    Feed(wasmkeep_cli::feed::CommandArgs),
    /// Create and verify lease-free online archives.
    #[command(subcommand)]
    Backup(backup::Command),
    /// Serve actors (/actor/<class>/<name>/...) and/or a front: a stateless
    /// wasi:http component (one instance per request) for every other path,
    /// which calls the actors. Over HTTP/1.1.
    Serve(Box<ServeArgs>),
    /// Build actor crates, serve them, and rebuild and hot-swap them on every
    /// source change. Each crate is served as the class named after its
    /// package, at /actor/<class>/<name>/...
    Dev(DevArgs),
    /// Upload actor classes to the bucket and make them the version every
    /// node serving the app runs (`serve --app`). Nodes switch within a few
    /// seconds, each actor at its next event; no actor is dropped.
    Deploy(DeployArgs),
    /// Wrap a WASI 0.1 reactor core module into a component with the pinned,
    /// embedded adapter, and run the deploy check on the result.
    Build(build_cmd::BuildArgs),
    /// Inspect or steer a cluster through its bucket.
    #[command(subcommand)]
    Cluster(ClusterCommand),
    /// Act on one actor of a cluster, through its bucket.
    #[command(subcommand)]
    Actor(ActorCommand),
    /// The sharded maps of an app, through its bucket and its nodes.
    #[command(subcommand)]
    Map(map_cmd::MapCommand),
    /// An app's secrets, sealed in the bucket (ADR 0016). Nodes serving the
    /// app with `--secrets-key` read them within a few seconds.
    #[command(subcommand)]
    Secrets(secrets_cmd::SecretsCommand),
    /// The certificates that an app's nodes order for its hostnames, through
    /// its bucket. `cluster status` shows them.
    #[command(subcommand)]
    Certificate(certificate_cmd::CertificateCommand),
    /// An app's state and its files, encrypted in the bucket (ADR 0051 and 0063),
    /// and the keys for it.
    #[command(subcommand)]
    State(state_cmd::StateCommand),
    /// Write a new project into an empty directory: a class (a counter),
    /// optionally a front, its wasmkeep.toml, a README, .gitignore and an
    /// .env.local example. It builds and runs with `wasmkeep dev`.
    New(new_cmd::NewArgs),
    /// Manage an app or read saved usage.
    #[command(subcommand)]
    App(AppCommand),
    /// An app of a project file on a node that can be killed at a write, for the tests of
    /// a developer: the libraries of the SDKs start it ([`test_kit_cmd`]).
    #[command(hide = true)]
    TestKit(test_kit_cmd::Args),
    /// A node of the test kit, which starts it: `serve` on the kit's own bucket, with
    /// leases of a second ([`wasmkeep_cli::test_kit`]).
    #[command(hide = true)]
    TestKitNode(Box<ServeArgs>),
    #[command(hide = true)]
    TestKitDeploy(DeployArgs),
}

#[derive(Debug, Subcommand)]
enum AssetsCommand {
    /// Collect old versions and unused contents and indexes (ADR 0030).
    Collect(AssetsCollectArgs),
}

#[derive(Debug, Args)]
struct AssetsCollectArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// The app, TENANT/APP.
    #[arg(long, value_parser = parse_app)]
    app: (String, String),
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// Minimum retention for old versions and unused assets, in seconds.
    #[arg(long, default_value_t = 3600, value_name = "SECS")]
    version_retention_secs: u64,
}

fn assets_collect(args: &AssetsCollectArgs) -> anyhow::Result<()> {
    let (store, prefix) = open_bucket(&args.bucket)?;
    let deletes = wasmkeep_cli::open_bucket_once(&args.bucket)?;
    assets_collect_in(args, store, deletes, &prefix)
}

fn assets_collect_in(
    args: &AssetsCollectArgs,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    deletes: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> anyhow::Result<()> {
    let change = args.record.recording().change(
        &store,
        prefix,
        Some((&args.app.0, &args.app.1)),
        Operation::AssetsCollect(args.version_retention_secs),
    );
    let app = AppRef::new(store, prefix, &args.app.0, &args.app.1).with_collector_store(deletes);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // It deletes from the app: refused as a deploy is (ADR 0043, sections 3
    // and 5).
    rt.block_on(app.check_writer())?;
    let (versions, assets) = rt.block_on(change.run(async {
        Ok(app
            .collect(
                wasmkeep_server::apps::KEEP_PREVIOUS,
                std::time::Duration::from_secs(args.version_retention_secs),
            )
            .await?)
    }))?;
    println!("removed {versions} old version(s) and {assets} asset object(s) from the bucket");
    Ok(())
}

#[derive(Debug, Subcommand)]
enum AppCommand {
    /// Inspect or control scheduled jobs through the app bucket.
    #[command(subcommand)]
    Jobs(jobs_cmd::JobsCommand),

    /// Sum saved usage by app for a UTC day or month (default this month).
    Usage(app_usage::Args),
    /// Read operator changes, newest first. Older commands leave gaps.
    Changes(wasmkeep_cli::changes::Args),
    /// Count an app's files in the bucket: how many, their bytes, those
    /// over 16 MiB, those that begin with the bytes WasmKeep marks sealed
    /// state with, and the requests it takes to write each once more. It
    /// reads the first bytes of every file, one request each, and changes
    /// nothing without --probe.
    Files(wasmkeep_cli::app_files::Args),
    /// Delete an app (ADR 0028): writes its tombstone first, from which
    /// deploys refuse the app and its nodes stop serving it within a few
    /// seconds (closing its WebSockets with 1001); then, once no live node
    /// of the app is left, removes every key under its two prefixes: every
    /// actor's history, the ownership records, the alarm index, the
    /// requests, every deployed version and the sealed secrets. The
    /// tombstone stays; `deploy --recreate` reuses the name. Run it again
    /// to finish a delete that stopped. Cannot be undone. The secrets
    /// key is a file of yours, outside the bucket: destroy it only if no
    /// other app uses it and you will restore no backup of this one.
    Delete(AppDeleteArgs),
    /// Show the app's ownership-format setting (ADR 0035): version 1
    /// records, the recorded-head format enabled, or an unreadable
    /// setting; with --enable, switch the app to the recorded-head format,
    /// one way, while it runs.
    Format(AppFormatArgs),
}

#[derive(Debug, Args)]
struct AppFormatArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// The app, TENANT/APP.
    #[arg(long, value_parser = parse_app)]
    app: (String, String),

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,

    /// Enable the recorded-head format for good (exit 3 if still waiting for nodes).
    /// A running app needs an upgrade floor of at least 0.28 and every live node
    /// on 0.28 or later. With all nodes stopped, wait 40 s after the last lease
    /// write. Run no backup during the switch. Open sockets close once. Exit 3
    /// after three minutes means the setting is in place but the wait is unfinished.
    /// Repeat --enable to wait again.
    #[arg(long)]
    enable: bool,
}

#[derive(Debug, Args)]
struct AppDeleteArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// Resume this operation ID without submitting another request.
    #[arg(long)]
    resume: Option<String>,
    /// The app, TENANT/APP.
    #[arg(long, value_parser = parse_app)]
    app: (String, String),

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,

    /// How long to wait for the app's live nodes to stop, in seconds;
    /// still live then, the command stops with the tombstone written and
    /// nothing removed (run it again).
    #[arg(long, default_value_t = 60, value_name = "SECS")]
    wait: u64,

    /// Remove the data even though nodes of the app still look live: only
    /// after `wasmkeep cluster fence` of each of them.
    #[arg(long)]
    force: bool,
}

#[derive(Debug, Args)]
struct DevArgs {
    /// Actor crate directories (each with a Cargo.toml using wasmkeep-sdk).
    /// Without any, the project file (./wasmkeep.toml, or --project) is
    /// run: its front and classes, as deployed (ADR 0026).
    crates: Vec<PathBuf>,

    /// The project file: a wasmkeep.toml, or a directory holding one.
    #[arg(long, value_name = "PATH", conflicts_with = "no_project")]
    project: Option<PathBuf>,

    /// Ignore ./wasmkeep.toml (with crate directories).
    #[arg(long)]
    no_project: bool,

    /// Address to listen on (default 127.0.0.1:8080, or the project
    /// file's [dev] port).
    #[arg(long)]
    listen: Option<SocketAddr>,

    /// Where actor databases live while developing (default
    /// .wasmkeep/dev; with a project file, its [dev] data-dir, or
    /// .wasmkeep/dev beside the file).
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// How often to check the sources for changes, in milliseconds.
    #[arg(long, default_value_t = 500)]
    poll_ms: u64,

    /// Let actors' outbound HTTP reach this non-public range, or this
    /// address of the machine's own, as with `serve` (for a local API:
    /// `--allow-outbound 127.0.0.1`). Repeatable.
    #[arg(long = "allow-outbound", value_name = "CIDR")]
    allow_outbound: Vec<wasmkeep_server::IpRange>,

    /// Let actors' outbound HTTP use this port, which is otherwise blocked,
    /// as with `serve` (e.g. 587 for a mail relay). Repeatable.
    #[arg(long = "allow-outbound-port", value_name = "PORT")]
    allow_outbound_port: Vec<u16>,

    /// Lines a second each actor instance may print to the node's log, as
    /// with `serve`; 0 discards what actors print.
    #[arg(long, value_name = "LINES", default_value_t = wasmkeep_server::guest_log::DEFAULT_RATE)]
    guest_log_rate: u32,

    /// Transparent huge pages for this process (Linux): `off` (the
    /// default) or `system` (whatever the kernel is set to). With the
    /// kernel's `always`, each resident actor's memory is backed by 2 MiB
    /// pages it mostly does not use: more than twice the memory per actor,
    /// for no measured gain in CPU or latency (docs/about/benchmarks.md).
    #[arg(long, value_enum, value_name = "MODE", default_value = "off")]
    transparent_huge_pages: HugePages,

    /// Also trust this certificate authority (PEM) for actors' outbound
    /// HTTPS, besides the public ones: for an internal API behind a private
    /// CA. Repeatable.
    #[arg(long = "outbound-ca", value_name = "FILE")]
    outbound_ca: Vec<PathBuf>,

    /// Configuration and secrets for a class, as CLASS=FILE: `NAME=value`
    /// lines its actors read with `env.get` (see docs/build/concepts.md). Keep the
    /// file readable only by the server's user. Repeatable; later files win.
    #[arg(long = "env", value_name = "CLASS=FILE", value_parser = parse_actor)]
    env: Vec<(String, PathBuf)>,

    /// Who may reach a class from outside, as CLASS=MODE: `open` (the
    /// default: any request, and a new name creates the actor), `existing`
    /// (only actors that exist; other actors create them with
    /// actors.call), `existing:NAME,...` (also lets outside requests create
    /// these names: a class's well-known actors), or `internal` (actors
    /// and alarms only). Repeatable.
    #[arg(long = "access", value_name = "CLASS=MODE", value_parser = parse_access)]
    access: Vec<(String, String)>,

    /// Run actor classes built for WASI 0.3, an experimental world, as
    /// `serve --experimental-wasi-0-3` does (docs/build/wasi-0-3.md): for code
    /// you trust. Without it a component that imports or exports any
    /// `wasi:*@0.3.*` interface is refused, naming the import and this
    /// flag. With a project file too.
    #[arg(long)]
    experimental_wasi_0_3: bool,
}

/// `--transparent-huge-pages`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum HugePages {
    Off,
    System,
}

/// Turns transparent huge pages off for this process (Linux), unless the
/// operator keeps the system's setting. Called before the runtime
/// allocates anything; inherited by the whole process.
fn huge_pages(mode: HugePages) {
    if mode == HugePages::System {
        return;
    }
    #[cfg(target_os = "linux")]
    if let Err(e) = rustix::thread::disable_transparent_huge_pages(true) {
        tracing::warn!(error = %e, "could not turn transparent huge pages off for this process");
    }
}

/// `--cluster-plaintext`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum ClusterPlaintext {
    Accept,
    Refuse,
}

/// Where an app's node links point (ADR 0030, section 4, decision 7): its
/// `blob-link-base`, else `https://` and its first hostname, else
/// `--advertise`, else, alone, this node's listening address when it is
/// one; never a request's `Host`.
pub(crate) fn link_base(args: &ServeArgs, hostnames: &[String]) -> Option<String> {
    args.blob_link_base
        .clone()
        .or_else(|| hostnames.first().map(|h| format!("https://{h}")))
        .or_else(|| args.advertise.clone())
        .or_else(|| (!args.listen.ip().is_unspecified()).then(|| format!("http://{}", args.listen)))
}

/// Checks `--cluster-advertise` is an `https://` address with a host (the
/// rest is checked when the node starts).
fn parse_cluster_advertise(s: &str) -> Result<String, String> {
    let host = s.strip_prefix("https://").unwrap_or_default();
    if host.is_empty() || host.starts_with(['/', ':']) {
        return Err(format!(
            "expected the https:// URL other nodes reach the cluster listener at \
             (https://10.0.0.11:7443), got {s:?}"
        ));
    }
    Ok(s.to_owned())
}

/// The connections' policy (ADR 0032, section 9): public addresses plus
/// the `--allow-connection` ranges, never the outbound ones; the blocked
/// ports lifted by `--allow-outbound-port`; public CAs plus the
/// `--outbound-ca` files.
fn connect_policy(
    allow: Vec<wasmkeep_server::connect::AllowConnection>,
    ports: Vec<u16>,
    cas: &[PathBuf],
) -> anyhow::Result<wasmkeep_server::connect::ConnectPolicy> {
    let mut roots = Vec::new();
    for path in cas {
        roots.extend(
            wasmkeep_server::egress::read_ca_file(path)
                .map_err(|e| anyhow::anyhow!("--outbound-ca: {e}"))?,
        );
    }
    if !allow.is_empty() {
        let ranges: Vec<String> = allow.iter().map(ToString::to_string).collect();
        tracing::info!(allowed = %ranges.join(", "), "connections may also reach these ranges");
    }
    Ok(wasmkeep_server::connect::ConnectPolicy::allowing(allow)
        .allowing_ports(ports)
        .trusting(roots))
}

/// The outbound policy: public addresses but the node's own, plus `allow`;
/// public CAs plus the `--outbound-ca` files.
fn egress_policy(
    allow: Vec<wasmkeep_server::IpRange>,
    ports: Vec<u16>,
    cas: &[PathBuf],
) -> anyhow::Result<wasmkeep_server::EgressPolicy> {
    let mut roots = Vec::new();
    for path in cas {
        let certs = wasmkeep_server::egress::read_ca_file(path)
            .map_err(|e| anyhow::anyhow!("--outbound-ca: {e}"))?;
        tracing::info!(file = %path.display(), certificates = certs.len(), "outbound HTTPS also trusts");
        roots.extend(certs);
    }
    let blocked: Vec<u16> = ports
        .iter()
        .copied()
        .filter(|p| !wasmkeep_server::egress::BAD_PORTS.contains(p))
        .collect();
    if !blocked.is_empty() {
        tracing::warn!(ports = ?blocked, "--allow-outbound-port: these ports are not blocked anyway");
    }
    Ok(wasmkeep_server::EgressPolicy::allowing(allow)
        .allowing_ports(ports)
        .trusting(roots))
}

/// Reads the `--env` files, refusing one for a class that is not served (a
/// typo would otherwise leave the class without its secrets), or only
/// warning about it when not `strict` (`--app`: a deploy may have removed
/// the class, and may bring it back).
pub(crate) fn load_env(
    files: &[(String, PathBuf)],
    served: &[&str],
    strict: bool,
) -> anyhow::Result<wasmkeep_server::ActorEnv> {
    let mut env = wasmkeep_server::ActorEnv::default();
    for (class, path) in files {
        anyhow::ensure!(
            class != "_front",
            "--env {class}=...: --env takes classes; give the front's values with --front-env FILE"
        );
        if !served.contains(&class.as_str()) {
            anyhow::ensure!(
                !strict,
                "--env {class}=...: no class {class} is served (classes: {})",
                served.join(", ")
            );
            tracing::warn!(%class, "--env names a class the deployed version does not have");
        }
        let vars =
            wasmkeep_server::env::read_file(path).map_err(|e| anyhow::anyhow!("--env: {e}"))?;
        env.extend(class, vars);
    }
    for (class, n) in env.summary() {
        tracing::info!(%class, values = n, "env loaded");
    }
    Ok(env)
}

/// The front's values from `--front-env` files, later files winning.
fn load_front_env(files: &[PathBuf]) -> anyhow::Result<wasmkeep_server::env::Vars> {
    let mut vars = wasmkeep_server::env::Vars::new();
    for path in files {
        let more = wasmkeep_server::env::read_file(path)
            .map_err(|e| anyhow::anyhow!("--front-env: {e}"))?;
        vars.extend(more);
    }
    if !files.is_empty() {
        tracing::info!(values = vars.len(), "front env loaded");
    }
    Ok(vars)
}

/// `--max-front-requests`, or its default: a tenth of the pool, rounded
/// up, on a node that serves actors, and the whole pool on a node that
/// serves only a front (as before the front had its own slots). A value
/// of 0, or one that leaves actors no instance beside a front, is refused;
/// so is a pool too small for the default.
fn front_requests(
    given: Option<usize>,
    pool: usize,
    front: bool,
    actors: bool,
) -> anyhow::Result<usize> {
    let both = front && actors;
    let Some(n) = given else {
        if front && !actors {
            return Ok(pool.max(1));
        }
        let n = wasmkeep_server::fds::default_front_requests(pool).max(1);
        anyhow::ensure!(
            !both || n < pool,
            "--max-instances {pool} leaves no room for both the front and actors: \
             give at least 2"
        );
        return Ok(n);
    };
    anyhow::ensure!(n > 0, "--max-front-requests must be at least 1");
    if both {
        anyhow::ensure!(
            n < pool,
            "--max-front-requests {n} leaves actors no room in --max-instances {pool}: \
             give fewer front requests or more instances"
        );
    } else {
        anyhow::ensure!(
            n <= pool,
            "--max-front-requests {n} is more than --max-instances {pool}"
        );
    }
    Ok(n)
}

fn parse_access(s: &str) -> Result<(String, String), String> {
    let (class, mode) = s
        .split_once('=')
        .ok_or_else(|| format!("expected CLASS=MODE, got {s:?}"))?;
    // Checked here so a bad mode fails at parse time, with clap's message.
    wasmkeep_server::AccessRules::default().apply(class, mode)?;
    Ok((class.to_owned(), mode.to_owned()))
}

/// The `--access` rules, refusing one for a class that is not served (a
/// typo would otherwise leave the class open).
/// `serve --writes`: the batched classes, the `peer-held` ones (ADR
/// 0046) and the `gated` ones (ADR 0067) among those `served` (given with
/// --actor). Refused for a class
/// not served, and with --app (`app`), whose version names its classes'
/// modes.
pub(crate) fn serve_writes(
    writes: &[(String, wasmkeep_server::apps::Writes)],
    served: &[&str],
    app: bool,
) -> anyhow::Result<[std::collections::BTreeSet<String>; 3]> {
    use wasmkeep_server::apps::Writes;
    anyhow::ensure!(
        writes.is_empty() || !app,
        "--writes cannot be used with --app: the deployed version names each class's mode \
         (wasmkeep deploy --writes CLASS=MODE)"
    );
    let [mut batched, mut peer_held, mut gated] =
        [(); 3].map(|()| std::collections::BTreeSet::new());
    for (class, mode) in writes {
        anyhow::ensure!(
            served.contains(&class.as_str()),
            "--writes {class}=...: no class {class} is served (classes: {})",
            served.join(", ")
        );
        batched.remove(class);
        peer_held.remove(class);
        gated.remove(class);
        match mode {
            Writes::Strict => {}
            Writes::Batched => {
                batched.insert(class.clone());
            }
            Writes::PeerHeld => {
                peer_held.insert(class.clone());
            }
            Writes::Gated => {
                gated.insert(class.clone());
            }
        }
    }
    Ok([batched, peer_held, gated])
}

pub(crate) fn access_rules(
    rules: &[(String, String)],
    served: &[&str],
) -> anyhow::Result<wasmkeep_server::AccessRules> {
    let mut out = wasmkeep_server::AccessRules::default();
    for (class, mode) in rules {
        anyhow::ensure!(
            served.contains(&class.as_str()),
            "--access {class}=...: no class {class} is served (classes: {})",
            served.join(", ")
        );
        out.apply(class, mode)
            .map_err(|e| anyhow::anyhow!("--access {class}: {e}"))?;
    }
    if !rules.is_empty() {
        tracing::info!("access rules (--access): {}", out.describe(served));
    }
    Ok(out)
}

/// Warnings for configuration that looks like a secret (stored in the
/// clear): names and the variable only, never a value.
pub(crate) fn secret_looking(class: &str, vars: &wasmkeep_server::env::Vars) -> Vec<String> {
    const WORDS: [&str; 8] = [
        "SECRET",
        "TOKEN",
        "PASSWORD",
        "PASS",
        "KEY",
        "CREDENTIAL",
        "AUTH",
        "DSN",
    ];
    let mut out = Vec::new();
    for (name, value) in vars {
        let upper = name.to_ascii_uppercase();
        let by_name = WORDS.iter().any(|w| upper.contains(w));
        // A URL with a user and password: scheme://user:pass@host
        let by_value = value.split_once("://").is_some_and(|(_, rest)| {
            let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
            authority
                .rsplit_once('@')
                .is_some_and(|(userinfo, _)| userinfo.contains(':'))
        });
        if by_name || by_value {
            out.push(format!(
                "--config {class}: {name} looks like a secret; configuration is stored in the \
                 bucket in the clear (keep secrets with `wasmkeep secrets set`)"
            ));
        }
    }
    out
}

/// Warnings about a deploy's changes: a class removed with a rule, or
/// with required names, while a class without them is added (a rename
/// leaves the new class open, or without its names). `file`: a deploy from
/// that project file, told what to set in it rather than flags it refuses.
pub(crate) fn deploy_warnings(
    diff: &wasmkeep_server::apps::Diff,
    file: Option<&str>,
) -> Vec<String> {
    let mut out = Vec::new();
    // A renamed class loses its required values (ADR 0016) as it loses
    // its rule.
    let dropped: Vec<&str> = diff
        .requires
        .iter()
        .filter(|l| l.ends_with("(class removed)"))
        .filter_map(|l| l.split(':').next())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let without_names: Vec<&str> = diff
        .added
        .iter()
        .map(String::as_str)
        .filter(|c| {
            !diff
                .requires
                .iter()
                .any(|l| l.starts_with(&format!("{c}: ")) && l.ends_with(" now required"))
        })
        .collect();
    if !dropped.is_empty() && !without_names.is_empty() {
        let fix = match file {
            Some(file) => without_names
                .iter()
                .map(|c| format!("set requires in [classes.{c}] of {file}"))
                .collect::<Vec<_>>()
                .join(", "),
            None => "give the new class its --requires".to_owned(),
        };
        out.push(format!(
            "{} had required values and was removed while {} was added: if it was \
             renamed, {fix}",
            dropped.join(", "),
            without_names.join(", ")
        ));
    }
    let restricted: Vec<&(String, Option<String>)> =
        diff.removed.iter().filter(|(_, r)| r.is_some()).collect();
    if restricted.is_empty() {
        return out;
    }
    for added in &diff.added {
        if diff.added_rule(added) == "open" {
            let fix = match file {
                Some(file) => format!("set access in [classes.{added}] of {file}"),
                None => format!("give the new class its rule (--access {added}=...)"),
            };
            out.push(format!(
                "class {added} was added and is open, while {} was removed with a rule: \
                 if it was renamed, {fix}",
                restricted
                    .iter()
                    .map(|(c, _)| c.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    out
}

/// The rules a node following an app starts with (ADR 0013): the deployed
/// version's. `--access` is refused. An app that never deployed rules does
/// not come here ([`require_rooted`]).
pub(crate) fn serve_app_rules(
    flags: &[(String, String)],
    served: &[&str],
    deployed: wasmkeep_server::AccessRules,
    tenant: &str,
    app: &str,
) -> anyhow::Result<wasmkeep_server::AccessRules> {
    if !flags.is_empty() {
        let given: Vec<String> = flags
            .iter()
            .map(|(c, m)| format!("--access {c}={m}"))
            .collect();
        anyhow::bail!(
            "--access cannot be used with --app: this app's access rules come with its \
             deploys (ADR 0013). If these rules are not deployed yet, deploy them once:\n  \
             wasmkeep deploy --app {tenant}/{app} --bucket ... {}\n\
             then start this node without --access.",
            given.join(" ")
        );
    }
    // A fact, once per start (each deploy logs its own): open is the
    // default, and a deploy with `--access CLASS=MODE` changes it.
    tracing::info!("access rules (deployed): {}", deployed.describe(served));
    Ok(deployed)
}

/// The front's scope in secrets and messages (ADR 0023).
pub(crate) const FRONT_SCOPE: &str = "_front";

fn parse_actor(s: &str) -> Result<(String, PathBuf), String> {
    let (class, path) = s
        .split_once('=')
        .ok_or_else(|| format!("expected CLASS=PATH, got {s:?}"))?;
    Ok((class.to_owned(), PathBuf::from(path)))
}

/// The status a process killed by SIGPIPE reports in a shell (128 + 13).
const BROKEN_PIPE_EXIT: i32 = 141;

/// Whether a panic is the standard library's on a print to a closed pipe
/// (`println!` to `| head` once it exits): "failed printing to stdout:
/// Broken pipe (os error 32)".
fn is_broken_pipe_panic(message: &str) -> bool {
    message.starts_with("failed printing to std")
        && (message.contains("Broken pipe") || message.contains("os error 32"))
}

/// A command whose reader went away stops quietly, as with SIGPIPE.
/// Not a server: its log's writer drops what it cannot write, and `serve` never
/// prints to stdout.
fn quiet_broken_pipes() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let payload = info.payload();
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        if is_broken_pipe_panic(message) {
            wasmkeep_cli::server_log::exit(BROKEN_PIPE_EXIT);
        }
        report(info);
    }));
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    // Configure before logging, runtimes or any worker threads are started.
    let arena_configured = wasmkeep_runtime::configure_malloc_arena_max(cli.malloc_arena_max);
    let colours = log_colours(
        std::io::IsTerminal::is_terminal(&std::io::stderr()),
        std::env::var_os("NO_COLOR"),
    );
    let builder = tracing_subscriber::fmt().with_env_filter(
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
    );
    let output = match &cli.command {
        Command::Serve(args) | Command::TestKitNode(args) => match args.log_format {
            logs::Format::Text => logs::Output::Text,
            logs::Format::Json => logs::Output::Json(logs::Json(args.node_id.clone())),
        },
        Command::Dev(_) => logs::Output::Text,
        _ => {
            quiet_broken_pipes();
            wasmkeep_server::note_panics();
            builder
                .with_writer(std::io::stderr)
                .with_ansi(colours)
                .init();
            return run(cli, arena_configured);
        }
    };

    let warnings = output.clone();
    let guard = wasmkeep_cli::server_log::start(move |n| warnings.gap(n))?;
    let queue = guard.queue;
    // The default hook writes to stderr, even on a worker whose panic is caught.
    let panics = output.clone();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        let mut said = format!("thread '{}' {info}", thread.name().unwrap_or("unnamed"));
        // As the default hook: with RUST_BACKTRACE alone.
        let trace = std::backtrace::Backtrace::capture();
        if trace.status() == std::backtrace::BacktraceStatus::Captured {
            said = format!("{said}\n{trace}");
        }
        queue.push(panics.line(said).as_bytes());
        // With unwinding, only a panic escaping main drops its guard.
        if cfg!(panic = "abort") {
            queue.drain();
        }
    }));
    wasmkeep_server::note_panics();
    let builder = builder
        .with_writer(move || queue)
        .log_internal_errors(false);
    match &output {
        logs::Output::Text => builder.with_ansi(colours).init(),
        logs::Output::Json(json) => builder.with_ansi(false).event_format(json.clone()).init(),
    }
    if let Err(error) = run(cli, arena_configured) {
        queue.push(output.error(&error).as_bytes());
        wasmkeep_cli::server_log::exit(1);
    }
    Ok(())
}

fn run(cli: Cli, arena_configured: bool) -> anyhow::Result<()> {
    if cfg!(all(target_os = "linux", target_env = "gnu")) && !arena_configured {
        anyhow::bail!("glibc rejected --malloc-arena-max {}", cli.malloc_arena_max);
    }

    match cli.command {
        Command::Inspect(args) => inspect::run(args),
        Command::Assets(AssetsCommand::Collect(args)) => args.record.report(assets_collect(&args)),
        Command::Logs(args) => logs::run(args),
        Command::Serve(args) => serve(*args),
        Command::TestKit(args) => test_kit_cmd::run(args),
        Command::TestKitNode(args) => serve_for_the_test_kit(*args),
        Command::Deploy(args) => {
            let record = args.record.clone();
            let json = args.json;
            let result = deploy(args, record.recording(), None);
            // The recorder already warned on stderr. Keep stdout for JSON.
            if json { result } else { record.report(result) }
        }
        Command::TestKitDeploy(args) => {
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            let kit = wasmkeep_cli::test_kit::KitBucket::open(&line)?;
            deploy(args, Recording::TestKit, Some(kit.watched()?))
        }
        Command::Build(args) => build_cmd::run(&args),
        Command::Cluster(ClusterCommand::Status(args)) => cluster_status(args),
        Command::Cluster(ClusterCommand::Drain(args)) => {
            args.record.report(cluster_drain(&args, true))
        }
        Command::Cluster(ClusterCommand::Undrain(args)) => {
            args.record.report(cluster_drain(&args, false))
        }
        Command::Cluster(ClusterCommand::Fence(args)) => args.record.report(cluster_fence(&args)),
        Command::Cluster(ClusterCommand::Forget(args)) => args.record.report(cluster_forget(&args)),
        Command::Cluster(ClusterCommand::Upgrade(command)) => upgrade_cmd::run(command),
        Command::Cluster(ClusterCommand::Diagnose(args)) => {
            let code = diagnose::command(&args);
            use std::io::Write as _;
            let _ = std::io::stdout().flush();
            wasmkeep_cli::server_log::exit(code);
        }
        Command::Cluster(ClusterCommand::Verify(args)) => {
            let code = wasmkeep_cli::verify::command(&args);
            use std::io::Write as _;
            let _ = std::io::stdout().flush();
            wasmkeep_cli::server_log::exit(code);
        }
        Command::Backup(args) => {
            let result = backup::run(&args);
            if let Err(error) = &result
                && backup::exit_code(error) != 1
            {
                use std::io::Write as _;
                let _ = std::io::stdout().flush();
                eprintln!("Error: {error}");
                wasmkeep_cli::server_log::exit(backup::exit_code(error));
            }
            result
        }
        Command::Feed(args) => wasmkeep_cli::feed::run(&args),
        Command::Actor(ActorCommand::Copies(args)) => {
            let (_, class, name) = move_target(&args.actor, Some(&args.app))?;
            actor_read::run(args.run(wasmkeep_runtime::ActorAddress::new(
                &args.app.0,
                class,
                name,
            )?))
        }
        Command::Actor(ActorCommand::History(args)) => actor_read::history(&args),
        Command::Actor(ActorCommand::Export(args)) => actor_read::finish(actor_read::export(&args)),
        Command::Actor(ActorCommand::Sql(args)) => actor_read::finish(actor_read::sql(&args)),
        Command::Actor(ActorCommand::Move(args)) => args.record.report(actor_move(&args)),
        Command::Actor(ActorCommand::Delete(args)) => args.record.report(actor_delete(&args)),
        Command::Actor(ActorCommand::Restore(args)) => {
            args.record.report(actor_restore::run(&args))
        }
        Command::Actor(ActorCommand::Where(args)) => actor_where::run(&args),
        Command::Actor(ActorCommand::List(args)) => actor_list::run(&args),
        Command::Actor(ActorCommand::AcceptLoss(args)) => {
            args.record.report(actor_accept_loss(&args))
        }
        Command::App(AppCommand::Usage(args)) => app_usage::run(&args),
        Command::App(AppCommand::Changes(args)) => wasmkeep_cli::changes::run(&args),
        Command::App(AppCommand::Files(args)) => wasmkeep_cli::app_files::run(&args),
        Command::App(AppCommand::Delete(args)) => args.record.report(app_delete::run(&args)),
        Command::App(AppCommand::Format(args)) => {
            let code = args.record.report(app_format_cmd::run(&args))?;
            if code != 0 {
                use std::io::Write as _;
                let _ = std::io::stdout().flush();
                wasmkeep_cli::server_log::exit(code);
            }
            Ok(())
        }
        Command::Map(command) => map_cmd::run(&command),
        Command::App(AppCommand::Jobs(command)) => jobs_cmd::run(&command),
        Command::Secrets(command) => secrets_cmd::run(command),
        Command::Certificate(command) => certificate_cmd::run(&command),
        Command::State(command) => state_cmd::run(command),
        Command::Dev(args) => dev(args),
        Command::New(args) => new_cmd::run(&args),
    }
}

/// `wasmkeep dev`: the project file if there is one and no crate is given
/// (ADR 0026), else the crates.
fn dev(args: DevArgs) -> anyhow::Result<()> {
    let project = if args.crates.is_empty() || args.project.is_some() {
        project::discover(args.project.as_deref(), args.no_project, false)?
    } else if !args.no_project && std::path::Path::new(project::FILE_NAME).exists() {
        anyhow::bail!(
            "crate directories are given beside {}: run `wasmkeep dev` alone to run the \
             project file, or pass --no-project to run the crates",
            project::FILE_NAME
        );
    } else {
        None
    };
    let egress = egress_policy(
        args.allow_outbound.clone(),
        args.allow_outbound_port.clone(),
        &args.outbound_ca,
    )?;
    if let Some(p) = project {
        let mut given = Vec::new();
        if !args.crates.is_empty() {
            given.push("crate directories");
        }
        if !args.env.is_empty() {
            given.push("--env");
        }
        if !args.access.is_empty() {
            given.push("--access");
        }
        anyhow::ensure!(
            given.is_empty(),
            "{} given with {}: with a project file, classes, rules and values come from the \
             file ([dev] env for local values); pass --no-project to run crates with flags",
            given.join(", "),
            p.path.display()
        );
        let listen = args
            .listen
            .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], p.dev.port.unwrap_or(8080))));
        let data_dir = args
            .data_dir
            .or_else(|| p.dev.data_dir.clone())
            .unwrap_or_else(|| p.dir.join(".wasmkeep/dev"));
        return dev_project::run(
            p,
            dev_project::Options {
                listen,
                data_dir,
                poll: std::time::Duration::from_millis(args.poll_ms),
                egress,
                guest_log: wasmkeep_server::GuestLog::new(args.guest_log_rate),
                no_huge_pages: args.transparent_huge_pages == HugePages::Off,
                experimental_wasi_0_3: args.experimental_wasi_0_3,
            },
        );
    }
    anyhow::ensure!(
        !args.crates.is_empty(),
        "give at least one actor crate directory, or run from a directory with a {}",
        project::FILE_NAME
    );
    {
        dev::run(dev::DevOptions {
            crates: args.crates,
            listen: args
                .listen
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 8080))),
            data_dir: args
                .data_dir
                .unwrap_or_else(|| PathBuf::from(".wasmkeep/dev")),
            poll: std::time::Duration::from_millis(args.poll_ms),
            egress,
            guest_log: wasmkeep_server::GuestLog::new(args.guest_log_rate),
            no_huge_pages: args.transparent_huge_pages == HugePages::Off,
            env: args.env,
            access: args.access,
            experimental_wasi_0_3: args.experimental_wasi_0_3,
        })
    }
}

/// How often `serve --app` reads the app's `current`: for its first
/// deploy, then for every new one.
const DEPLOY_CHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(3);

/// Refuses to follow a `current` from before 0.4.0 (no token 3, ADR
/// 0022): its rules may never have been deployed, and its classes would be
/// open. [`serve_app_rules`] rests on it.
fn require_rooted(
    current: &wasmkeep_server::apps::Current,
    tenant: &str,
    name: &str,
    bucket: &str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        current.rooted,
        "{tenant}/{name} was last deployed by a version before 0.4.0: if this bucket prefix \
         was not migrated yet, stop every node, migrate it with the 0.8.1 binary \
         (`wasmkeep cluster migrate --bucket {bucket}`, then --apply; this version has no \
         `cluster migrate`, removed in 0.9.0), bring the cluster to 0.8.1, then \
         upgrade one minor version at a time (docs/operate/upgrading.md); if it \
         was, deploy {tenant}/{name} once with this version. Then start this node"
    );
    Ok(())
}

/// Resolves on Ctrl-C (SIGINT) or SIGTERM, the signal service managers
/// (systemd, Docker, Kubernetes) send to stop a process.
pub(crate) async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM; only Ctrl-C stops gracefully");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Whether log lines carry colour codes: only on a terminal, and not under
/// `NO_COLOR` (set and not empty, <https://no-color.org>).
fn log_colours(stderr_is_terminal: bool, no_color: Option<std::ffi::OsString>) -> bool {
    stderr_is_terminal && no_color.is_none_or(|v| v.is_empty())
}

/// `wasmkeep cluster status`: prints the report; exits with 1 if no node is
/// live.
/// The heartbeat of the live node with `id`, if one has it: live as
/// `cluster status` counts it (the nodes' own horizon), by the bucket's
/// clock.
async fn live_node(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    id: &str,
) -> anyhow::Result<Option<wasmkeep_cluster::membership::NodeInfo>> {
    use wasmkeep_cluster::membership;
    let horizon_ms = wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_server::LeaseConfig::default_safe(),
    );
    let now = status::BucketClock::read(keys).await?.now_ms();
    Ok(membership::all_heartbeats(keys)
        .await
        .map_err(|e| anyhow::anyhow!("listing the heartbeats: {e}"))?
        .into_iter()
        .find(|n| n.id == id && membership::is_live(n, now, horizon_ms)))
}

/// Tells the nodes an intent changed (`control/changed`, ADR 0014,
/// amendment of 2026-11-14), so they list the intents within a heartbeat
/// period. If that write fails, the intent is still read, by every node's
/// listing a minute at the latest: a warning, not an error.
fn announce_intent(
    rt: &tokio::runtime::Runtime,
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
) {
    rt.block_on(announce_intent_async(keys));
}

/// [`announce_intent`] on the caller's runtime.
pub(crate) async fn announce_intent_async<K: wasmkeep_cluster::control::Keys>(keys: &K) {
    if let Err(e) = announce_with_retry(keys, ANNOUNCE_RETRY).await {
        eprintln!(
            "warning: the request is written, but telling the nodes failed ({e}): they read it \
             within a minute instead of a few seconds"
        );
    }
}

/// The pause before each further announce after a conflict. Some buckets
/// answer 409 or 412 to one of two overwrites of the same key at once
/// (parallel `actor move`s), though neither write has a condition.
pub(crate) const ANNOUNCE_RETRY: [std::time::Duration; 3] = [
    std::time::Duration::from_millis(100),
    std::time::Duration::from_millis(300),
    std::time::Duration::from_millis(900),
];

/// Files a request ([`create_request`]), again if the bucket does not answer: whichever
/// of the writes lands, it is one request, with the time of the first.
///
/// [`create_request`]: wasmkeep_cluster::object_store::ObjectStoreBucket::create_request
async fn file_request(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    key: &str,
    body: &[u8],
) -> Result<(), wasmkeep_cluster::lease::BucketError> {
    for pause in [200, 500, 1_000] {
        match keys.create_request(key, body.to_vec()).await {
            Err(wasmkeep_cluster::lease::BucketError::Unavailable(_)) => {
                tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
            }
            answered => return answered,
        }
    }
    keys.create_request(key, body.to_vec()).await
}

/// Rewrites `control/changed` with a new token, again after each pause of
/// `retry` while the bucket answers with a conflict. The write has no
/// condition, so a conflict only means that another writer's overwrite
/// was in flight; the body written last differs from what the nodes
/// listed with either way. Any other error is returned at once.
pub(crate) async fn announce_with_retry<K: wasmkeep_cluster::control::Keys>(
    keys: &K,
    retry: impl IntoIterator<Item = std::time::Duration>,
) -> Result<(), wasmkeep_cluster::lease::BucketError> {
    use wasmkeep_cluster::lease::BucketError;
    let mut retry = retry.into_iter();
    loop {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let token = format!("cli {} {nanos}", std::process::id());
        match wasmkeep_cluster::control::announce(keys, &token).await {
            Err(BucketError::Conflict) => {
                let Some(pause) = retry.next() else {
                    return Err(BucketError::Conflict);
                };
                // Up to 100 ms more, so that writers that collided once
                // do not again: from microseconds and the pid, since a
                // clock coarser than 100 ns leaves `nanos % 100` at 0.
                let jitter = u64::try_from((nanos / 1_000 + u128::from(std::process::id())) % 100)
                    .unwrap_or(0);
                tokio::time::sleep(pause + std::time::Duration::from_millis(jitter)).await;
            }
            r => return r,
        }
    }
}

/// Refuses an app deleted with `wasmkeep app delete` (ADR 0028): nothing
/// is written for it.
pub(crate) fn refuse_deleted(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(refuse_deleted_async(store, prefix, tenant, app))
}

/// [`refuse_deleted`] on the caller's runtime. A command that holds a
/// runtime must call this one: a second runtime would find the store's
/// pooled connections tied to the first, which runs nothing while it
/// waits, and each such request would hang until its 30 s timeout.
pub(crate) async fn refuse_deleted_async(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> anyhow::Result<()> {
    AppRef::new(std::sync::Arc::clone(store), prefix, tenant, app)
        .check_not_deleted()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))
}

/// The app (`tenant`, `app`), class and name of `actor move`'s actor:
/// `CLASS/NAME` of `app`, or, without `--app`, `default/CLASS/NAME` of the
/// implicit app `default/default` (ADR 0022). Another tenant written in
/// front is refused: its app must be named.
fn move_target(
    actor: &str,
    app: Option<&(String, String)>,
) -> anyhow::Result<((String, String), String, String)> {
    if let Some(app) = app {
        let (class, name) = actor
            .split_once('/')
            .filter(|(c, n)| !c.is_empty() && !n.is_empty())
            .ok_or_else(|| anyhow::anyhow!("expected CLASS/NAME with --app, got {actor:?}"))?;
        return Ok((app.clone(), class.to_owned(), name.to_owned()));
    }
    let (tenant, class, name) = parse_actor_address(actor).map_err(|e| anyhow::anyhow!(e))?;
    anyhow::ensure!(
        tenant == wasmkeep_server::IMPLICIT_APP_NAME,
        "{actor} is of tenant {tenant}: name its app, as `--app {tenant}/APP {class}/{name}` \
         (without --app, the actor is of the implicit app default/default)"
    );
    Ok((
        (tenant, wasmkeep_server::IMPLICIT_APP_NAME.to_owned()),
        class,
        name,
    ))
}

/// `TENANT/CLASS/NAME`; the name keeps any further `/`.
fn parse_actor_address(s: &str) -> Result<(String, String, String), String> {
    let mut parts = s.splitn(3, '/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(t), Some(c), Some(n)) if !t.is_empty() && !c.is_empty() && !n.is_empty() => {
            Ok((t.to_owned(), c.to_owned(), n.to_owned()))
        }
        _ => Err(format!("expected TENANT/CLASS/NAME, got {s:?}")),
    }
}

/// `--expire-after-idle CLASS=DURATION` (ADR 0028): the limit in seconds,
/// or `None` for `CLASS=` (removes it).
/// `--writes CLASS=MODE` (ADR 0034, section 15).
fn parse_writes(s: &str) -> Result<(String, wasmkeep_server::apps::Writes), String> {
    let (class, mode) = s
        .split_once('=')
        .ok_or_else(|| format!("expected CLASS=MODE, got {s:?}"))?;
    if class.is_empty() || class == FRONT_SCOPE {
        return Err(format!("expected a class name in {s:?}"));
    }
    Ok((
        class.to_owned(),
        wasmkeep_server::apps::Writes::parse(mode)?,
    ))
}

/// Opens `s3://BUCKET[/PREFIX]`, configured from the AWS_* environment, once
/// it is known to answer ([`answers`]).
pub(crate) fn open_bucket(
    url: &str,
) -> anyhow::Result<(std::sync::Arc<dyn object_store::ObjectStore>, String)> {
    let (store, prefix) = open_bucket_unchecked(url)?;
    answers(url, &store, &prefix)?;
    Ok((store, prefix))
}

/// [`open_bucket`], its client's attempts watched
/// ([`wasmkeep_cli::open_bucket_watched`]).
pub(crate) fn open_bucket_watched(url: &str) -> anyhow::Result<wasmkeep_cli::WatchedBucket> {
    let bucket = wasmkeep_cli::open_bucket_watched(url)?;
    answers(url, &bucket.store, &bucket.prefix)?;
    Ok(bucket)
}

/// Asks the bucket for one key, there or not, for 10 s at most: a command says
/// at once that nobody answers, or that it may not read, and names the bucket.
/// The client's own retries go on for three minutes.
pub(crate) async fn answers_async(
    url: &str,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> anyhow::Result<()> {
    use wasmkeep_cluster::lease::Bucket as _;
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        std::sync::Arc::clone(store),
        prefix,
    );
    let read = bucket.get(wasmkeep_cluster::control::CHANGED);
    match tokio::time::timeout(std::time::Duration::from_secs(10), read).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => anyhow::bail!("bucket {url}: {e}"),
        Err(_) => anyhow::bail!(
            "bucket {url}: no answer within 10 s: is its endpoint right, and can this machine reach it?"
        ),
    }
}

/// [`answers_async`] on a thread and a runtime of its own: the caller may hold a
/// runtime.
pub(crate) fn answers(
    url: &str,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> anyhow::Result<()> {
    std::thread::scope(|s| {
        s.spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(answers_async(url, store, prefix))
        })
        .join()
        .unwrap_or_else(|_| anyhow::bail!("bucket {url}: asking it failed"))
    })
}

/// Why a listener could not take `addr`, and what to do when another
/// program has the port: `flag` names it.
fn bind_error(e: std::io::Error, addr: SocketAddr, flag: &str) -> anyhow::Error {
    let what = format!("binding {addr}");
    if e.kind() == std::io::ErrorKind::AddrInUse {
        return anyhow::Error::from(e).context(format!(
            "{what}: another program uses port {} (another `wasmkeep dev` or `serve`?): stop it, \
             or choose another port with {flag} {}:PORT",
            addr.port(),
            addr.ip()
        ));
    }
    anyhow::Error::from(e).context(what)
}

#[cfg(test)]
mod tests;
