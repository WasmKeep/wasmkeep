//! Content-addressed, lease-free online archives (ADR 0033).
use crate::actor_groups::actor_groups;
use anyhow::{Context, bail, ensure};
use clap::{Args, Subcommand, ValueEnum};
use futures_util::{StreamExt, TryStreamExt};
use object_store::{ObjectMeta, ObjectStore, PutMode, PutOptions, path::Path as Key};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};
use wasmkeep_cluster::replication::{Listing, plan_restore};
use wasmkeep_server::history;
use wasmkeep_server::history::standing::{Gate, Looked, look};
use wasmkeep_server::state_keys::{FilesUse, StateKeys};

const MAX: u64 = 2 << 30;
/// The most one history object holds: a database of [`MAX`], and its framing.
const OBJECT_MAX: u64 = MAX + (MAX / 16) + (1 << 20);
/// The same as it is stored, which may be sealed.
const STORED_MAX: u64 = OBJECT_MAX + wasmkeep_server::sealed::OVERHEAD as u64;
const META_MAX: u64 = 64 << 20;
// Serialized budgets bound JSON expansion as well as resident indexes. Oversize
// archives fail explicitly; they are never silently truncated.
const ACTOR_MAX: u64 = 8 << 20;
const SPOOL_MAX: u64 = 1 << 30;
const INDEX_MAX: u64 = 64 << 20;
/// The `format` of a complete backup run. Not a cluster format: no node
/// reads it. A newer `wasmkeep` reads older runs; an older one refuses a
/// newer run (ADR 0043, section 2).
const RUN_FORMAT: u64 = 1;
/// The `format` of a run in which an app record carries its app's upgrade
/// floor (`"floor"`, ADR 0043, section 3). Written only for such a run, so
/// every other run stays readable by a `wasmkeep` of 0.8: that one ignores
/// fields it does not know, and would restore the app without its floor.
/// It refuses this number instead.
const RUN_FORMAT_FLOOR: u64 = 2;
/// The `format` of a run in which an app is encrypted in the bucket (ADR 0051,
/// section 7): its app record carries the app's wrapped data keys
/// ([`reading::CARRIED`]), and each object of its history says under which it is
/// sealed. Written only for such a run, floors or not: a `wasmkeep` from before
/// it would restore the objects without what opens them, and refuses it.
const RUN_FORMAT_SEALED: u64 = 3;
/// The `format` of a run in which an app goes by its ownership records (ADR 0068): its app
/// record says so ([`standing::BY_RECORD`]), and each of its actors carries what its history
/// was read by, and whether that is certain. Written only for such a run: an older `wasmkeep`
/// would restore a provisional actor and say nothing, and read another history out of an
/// archive of `--history all`. It refuses the number instead.
const RUN_FORMAT_BY_RECORD: u64 = 4;

/// The format of a run whose app records are `apps`: the lowest that says all
/// they hold.
fn run_format<'a>(apps: impl IntoIterator<Item = &'a Value>) -> anyhow::Result<u64> {
    let mut format = RUN_FORMAT;
    for app in apps {
        if standing::by_record(app)? {
            format = RUN_FORMAT_BY_RECORD;
        } else if reading::carried(app)?.is_some() {
            format = format.max(RUN_FORMAT_SEALED);
        } else if archived_floor(app)?.is_some() {
            format = format.max(RUN_FORMAT_FLOOR);
        }
    }
    Ok(format)
}
/// The field of a run's `complete` that says which `wasmkeep` wrote it, in every
/// format since 0.19: an older one passes over it. No format follows from it. A
/// restore goes by it in one case ([`standing::by_the_listing`]); else it is for
/// whoever reads it.
const WRITTEN_BY: &str = "written_by";
/// Which version wrote the run, for people. What is no version is not printed:
/// an archive may come from anywhere.
fn written_by(complete: &Value) -> String {
    let Some(value) = complete.get(WRITTEN_BY) else {
        return "written by a version before 0.19".into();
    };
    let version = value.as_str().filter(|v| {
        let core = v.split(['-', '+']).next().unwrap_or_default();
        let numbers: Vec<_> = core.split('.').collect();
        v.len() <= 64
            && v.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-+".contains(&b))
            && numbers.len() == 3
            && numbers.iter().all(|n| n.parse::<u32>().is_ok())
    });
    format!(
        "written by {}",
        version.unwrap_or("a version that is not known")
    )
}
/// Said once, by the `create` that writes an archive's first run of a format
/// that older versions refuse.
fn needs_newer_note(format: u64, before: Option<&Value>) -> Option<&'static str> {
    let before = before?.as_u64()?;
    if before >= format {
        return None;
    }
    match format {
        RUN_FORMAT_BY_RECORD => Some(
            "This run says how certain each actor's history is (backup format 4): this archive now needs wasmkeep 0.28 or later for create, verify, restore and prune.",
        ),
        RUN_FORMAT_SEALED => Some(
            "This run carries an app's data keys (backup format 3): this archive now needs wasmkeep 0.19 or later for create, verify, restore and prune.",
        ),
        RUN_FORMAT_FLOOR => Some(
            "This run carries an app's upgrade floor (backup format 2): this archive now needs wasmkeep 0.9 or later for create, verify, restore and prune.",
        ),
        _ => None,
    }
}
/// The upgrade floor an app record carries, if any: `"floor":"0.9"`, the
/// record's second line. Anything else is refused, as the record is.
fn archived_floor(
    app: &Value,
) -> anyhow::Result<Option<wasmkeep_cluster::app_format::floor::Minor>> {
    use wasmkeep_cluster::app_format::floor;
    match app.get("floor") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            floor::decode(Some(format!("{}\n{text}\n", floor::HEADER).as_bytes()))
                .ok()
                .flatten()
                .map(Some)
                .context("invalid upgrade floor in app record")
        }
        Some(_) => bail!("invalid upgrade floor in app record"),
    }
}
fn charge(used: &mut u64, bytes: u64, limit: u64, label: &str) -> anyhow::Result<()> {
    *used = used.checked_add(bytes).context("backup budget overflow")?;
    ensure!(
        *used <= limit,
        "backup {label} budget exceeded ({limit} bytes)"
    );
    Ok(())
}
type Store = Arc<dyn ObjectStore>;
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Copy running apps into an archive, without stopping them.
    Create(Create),
    /// Back up and fully verify one app on a UTC schedule.
    Schedule(schedule::Schedule),
    /// List an archive's runs, with their ids.
    List(From),
    /// Check that a run of the archive can be restored, reading what it holds.
    Verify(Verify),
    /// Restore an app from an archive, with the app's nodes stopped.
    Restore(Restore),
    /// Remove an archive's old runs.
    Prune(Prune),
}
#[derive(Debug, Clone, Args)]
pub struct Create {
    /// The cluster's bucket, s3://BUCKET[/PREFIX]. Credentials, region and endpoint come
    /// from the AWS_* environment variables. It is only read.
    #[arg(long)]
    bucket: String,
    /// Where the archive goes, s3://BUCKET[/PREFIX]: a bucket and an account of its own.
    #[arg(long)]
    to: String,
    /// The app to copy, TENANT/APP. Or --all.
    #[arg(long, required_unless_present = "all", conflicts_with = "all", value_parser = crate::parse_app)]
    app: Option<(String, String)>,
    /// Copy every deployed app under the prefix, instead of --app.
    #[arg(long)]
    all: bool,
    /// What to keep of each actor: `head`, its present state; or `all`, the earlier
    /// moments that the bucket still has too.
    #[arg(long, value_enum, default_value = "head")]
    history: History,
    /// Fail if listed retained history could not be archived (default for all).
    #[arg(long, action = clap::ArgAction::Set)]
    require_continuous: Option<bool>,
    /// The cluster's history retention window: with --history all, a key gone during the run from below a kept snapshot and its segment, and last modified at least this long before, was collected and is not a gap.
    #[arg(long, value_name = "SECS", default_value_t = 3600)]
    history_retention_secs: u64,
    /// Local verified content cache; contains plaintext actor data, unless the app is encrypted in the bucket.
    #[arg(long)]
    cache: Option<PathBuf>,
    /// Destination AWS_* settings, without changing the source environment.
    #[arg(long)]
    to_env: Option<PathBuf>,
    #[command(flatten)]
    secrets: crate::SecretsKeyArgs,
    /// Where the bucket is ([`endpoint_identity`]), once it was opened.
    #[arg(skip)]
    endpoint: Option<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum History {
    Head,
    All,
}
#[derive(Debug, Args)]
pub struct From {
    /// The archive that `backup create` wrote, s3://BUCKET[/PREFIX].
    #[arg(long)]
    from: String,
}
#[derive(Debug, Args)]
pub struct Prune {
    /// The archive that `backup create` wrote, s3://BUCKET[/PREFIX].
    #[arg(long)]
    from: String,
    /// Keep the newest N complete runs, and the newest N without failed actors, plus latest,
    /// recent runs and pins.
    #[arg(long)]
    keep_runs: usize,
}
#[derive(Debug, Args)]
pub struct Verify {
    /// The archive that `backup create` wrote, s3://BUCKET[/PREFIX].
    #[arg(long)]
    from: String,
    /// The run to check, by its id from `backup list`. Default: the latest that is not the
    /// undo run of a restore.
    #[arg(long)]
    run: Option<String>,
    /// Verify only N actors, and the content of N objects of each app's files, at random. Files of the same content share one object.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
    sample: Option<u64>,
    /// Do not download the files' content: only check that each is there, with its size. The report says so.
    #[arg(long)]
    skip_file_bodies: bool,
    /// Also open sealed files with the data keys in the run. Check every chunk and name.
    #[arg(long, conflicts_with_all = ["skip_file_bodies", "sample", "digests_only"])]
    deep: bool,
    /// Accept that the encrypted history of a run is not opened: check that its
    /// objects are the ones archived, and exit 0. Without this and without the
    /// key there is no verdict on such a run (exit code 2). A run of apps that
    /// are not encrypted is verified in full either way.
    #[arg(long, conflicts_with = "files")]
    digests_only: bool,
    #[command(flatten)]
    secrets: crate::SecretsKeyArgs,
}
mod files;
mod lanes;
mod prune;
mod reading;
mod rekey;
mod restore;
mod schedule;
mod scratch;
mod standing;
use lanes::Lanes;
use reading::{Address, Reading};
pub(crate) use restore::object_segment;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum DeployChoice {
    Backup,
    Keep,
}

#[derive(Debug, Clone, Args)]
pub struct Restore {
    #[command(flatten)]
    record: crate::changes::RecordArgs,
    /// Resume this operation ID without submitting another request.
    #[arg(long, conflicts_with = "abort")]
    resume: Option<String>,
    /// The archive that `backup create` wrote, s3://BUCKET[/PREFIX].
    #[arg(long)]
    from: String,
    /// The archive's AWS_* settings, for an archive under other credentials, region or endpoint than the target, which keeps the environment's.
    #[arg(long, value_name = "FILE")]
    from_env: Option<PathBuf>,
    /// The run to restore, by its id from `backup list`. Default: the latest, unless that is
    /// the undo run of a restore, which is only taken by its id.
    #[arg(long)]
    run: Option<String>,
    /// The app to restore, TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    app: (String, String),
    /// The bucket to restore into, s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// Restore to an empty root without sealed secrets, outbound calls, alarms or schedules.
    #[arg(long, conflicts_with = "in_place")]
    trial: bool,
    /// Replace the state the app has there, after a backup of it in the archive (the undo
    /// run). Without it, the app must have no state there.
    #[arg(long)]
    in_place: bool,
    /// Cancel an empty-root restore before opening; in-place restores only in prepare.
    #[arg(long, conflicts_with = "run")]
    abort: bool,
    /// Which code and secrets the app has afterwards: those in the backup, or the ones it
    /// has now. Default: `backup`; with --in-place, `keep`.
    #[arg(long, value_enum)]
    deploy: Option<DeployChoice>,
    /// With --in-place: do not read the content of the backup's files, nor of those the undo backup carries over, before the old state is removed. A damaged one is then found only after.
    #[arg(long, requires = "in_place")]
    skip_file_bodies: bool,
    /// Restore a run in which actors of the app are provisional: these may lack the last writes that a node had told, or hold a branch that the app left out.
    #[arg(long)]
    accept_provisional: bool,
    /// Allow old nodes and a partial undo backup, to make it or to restore it, with a warning;
    /// never live nodes.
    #[arg(long)]
    force: bool,
    #[command(flatten)]
    secrets: crate::SecretsKeyArgs,
    /// The secrets key file that the backup's app had, for an app that is
    /// encrypted, when it is not the target's: a backup of another cluster, or
    /// one from before the secrets key was changed. Then --secrets-key is the
    /// one that the target's nodes hold. Repeatable.
    #[arg(long = "from-secrets-key", value_name = "FILE", requires = "files")]
    from_secrets: Vec<PathBuf>,
    /// The minor version the restore writes as, when not this build's
    /// ([`Command::as_version`]).
    #[arg(skip)]
    writer: Option<wasmkeep_cluster::app_format::floor::Minor>,
    /// Where the target is ([`endpoint_identity`]), once it was opened.
    #[arg(skip)]
    endpoint: Option<String>,
}
impl Command {
    /// The same command, a restore written as a `wasmkeep` of minor version
    /// `minor` (ADR 0043): checked against the target's upgrade floor and
    /// its nodes' versions as that version's. For tests, as
    /// `wasmkeep_server::apps::AppRef::as_version`; no command sets it.
    #[must_use]
    pub fn as_version(mut self, minor: wasmkeep_cluster::app_format::floor::Minor) -> Self {
        if let Self::Restore(args) = &mut self {
            args.writer = Some(minor);
        }
        self
    }
}
struct LimitedWriter {
    bytes: Vec<u8>,
    limit: u64,
}
impl std::io::Write for LimitedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if (self.bytes.len() as u64).saturating_add(bytes.len() as u64) > self.limit {
            return Err(std::io::Error::other(
                "backup serialized memory budget exceeded",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn encode_bounded(value: &Value, limit: u64) -> anyhow::Result<Vec<u8>> {
    let mut writer = LimitedWriter {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value)?;
    Ok(writer.bytes)
}
async fn list_bounded(store: &Store, prefix: &str) -> anyhow::Result<BTreeMap<String, ObjectMeta>> {
    let mut objects = BTreeMap::new();
    let mut used = 0;
    let mut stream = store.list(Some(&Key::parse(prefix.trim_end_matches('/'))?));
    while let Some(meta) = tokio::time::timeout(std::time::Duration::from_secs(30), stream.next())
        .await
        .context("backup listing stalled")?
    {
        let meta = meta?;
        let Some(relative) = meta.location.as_ref().strip_prefix(prefix) else {
            continue;
        };
        charge(
            &mut used,
            relative.len() as u64 + meta.location.as_ref().len() as u64 + 512,
            INDEX_MAX,
            "listing memory",
        )?;
        objects.insert(relative.to_owned(), meta);
    }
    Ok(objects)
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn key(prefix: &str, tail: &str) -> String {
    if prefix.is_empty() {
        tail.into()
    } else {
        format!("{}/{tail}", prefix.trim_end_matches('/'))
    }
}
fn text<'a>(v: &'a Value, field: &str) -> anyhow::Result<&'a str> {
    v[field]
        .as_str()
        .with_context(|| format!("invalid manifest {field}"))
}
fn array<'a>(v: &'a Value, field: &str) -> anyhow::Result<&'a Vec<Value>> {
    v[field]
        .as_array()
        .with_context(|| format!("invalid manifest {field}"))
}
fn number(v: &Value, field: &str) -> anyhow::Result<u64> {
    v[field]
        .as_u64()
        .with_context(|| format!("invalid manifest {field}"))
}
fn safe_id(id: &str) -> anyhow::Result<()> {
    ensure!(
        !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid run id"
    );
    Ok(())
}
async fn read(store: &Store, path: &str, cap: u64) -> anyhow::Result<Vec<u8>> {
    Ok(history::get(store, &Key::from(path), None, cap)
        .await?
        .to_vec())
}
async fn optional(store: &Store, path: &str) -> anyhow::Result<Option<Vec<u8>>> {
    match history::get(store, &Key::from(path), None, META_MAX).await {
        Ok(bytes) => Ok(Some(bytes.to_vec())),
        Err(history::Error::Missing(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}
async fn put(store: &Store, path: &str, bytes: Vec<u8>, replace: bool) -> anyhow::Result<()> {
    match store
        .put_opts(
            &Key::from(path),
            bytes.into(),
            PutOptions {
                mode: if replace {
                    PutMode::Overwrite
                } else {
                    PutMode::Create
                },
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. })
            if !replace && path.rsplit('/').nth(1) == Some("data") =>
        {
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}
async fn json_put(
    store: &Store,
    path: &str,
    value: &Value,
    replace: bool,
) -> anyhow::Result<String> {
    let bytes = encode_bounded(value, META_MAX - 1)?;
    ensure!(
        (bytes.len() as u64) < META_MAX,
        "metadata exceeds loader cap: {path}"
    );
    let hash = digest(&bytes);
    put(store, path, bytes, replace).await?;
    Ok(hash)
}
/// The S3 setting `name` names. The error leaves the name out: in a file it
/// can be a part of a secret (`AWS_SESSION_TOKEN: abc==`).
fn setting(name: &str) -> Result<object_store::aws::AmazonS3ConfigKey, &'static str> {
    use object_store::aws::AmazonS3ConfigKey as C;
    match name.trim().to_ascii_lowercase().parse() {
        Err(_) => Err("unsupported S3 setting"),
        Ok(C::Bucket) => Err("bucket override forbidden"),
        Ok(C::VirtualHostedStyleRequest) => {
            Err("virtual-hosted addressing is forbidden for online backup")
        }
        Ok(config) => Ok(config),
    }
}

/// The `AWS_*` settings one store is opened with, and no others.
struct Settings {
    /// Their file (`--to-env`, `--from-env`); `None` for the environment's.
    file: Option<PathBuf>,
    /// The line of the file, the name and the value of each.
    values: Vec<(usize, String, String)>,
}
impl Settings {
    /// Those of the process: the variables `AmazonS3Builder::from_env` takes,
    /// which every other command opens a bucket with. A setting's name parses
    /// without its `AWS_` too, but a `BUCKET` or an `ENDPOINT` is not ours.
    fn environment() -> Self {
        Self::of(
            std::env::vars_os()
                .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v.to_str()?.to_owned())))
                .filter(|(k, _)| {
                    k.starts_with("AWS_")
                        && k.to_ascii_lowercase()
                            .parse::<object_store::aws::AmazonS3ConfigKey>()
                            .is_ok()
                })
                .collect(),
        )
    }
    fn of(environment: Vec<(String, String)>) -> Self {
        Self {
            file: None,
            values: environment.into_iter().map(|(k, v)| (0, k, v)).collect(),
        }
    }
    /// Those of a file, `NAME=value` a line. Its errors, here and in
    /// [`Self::builder`] and [`Self::refused`], name the file and the line,
    /// never a part of the line: it may hold a secret, wherever its `=` is.
    /// A file others can open is read, with a warning.
    fn read(file: &std::path::Path) -> anyhow::Result<Self> {
        use std::io::Read as _;
        let reading = || format!("reading the settings file {}", file.display());
        let open = std::fs::File::open(file).with_context(reading)?;
        if let Some(warning) =
            wasmkeep_server::env::check_credentials_file(&open, file).map_err(anyhow::Error::msg)?
        {
            eprintln!("WARNING: {warning}");
        }
        let mut text = String::new();
        open.take(wasmkeep_server::env::MAX_FILE + 1)
            .read_to_string(&mut text)
            .with_context(reading)?;
        ensure!(
            text.len() as u64 <= wasmkeep_server::env::MAX_FILE,
            "{}: larger than {} bytes",
            file.display(),
            wasmkeep_server::env::MAX_FILE
        );
        let mut values = Vec::new();
        for (i, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (k, v) = line.split_once('=').with_context(|| {
                format!("{}:{}: the line is not NAME=value", file.display(), i + 1)
            })?;
            let v = v.trim().trim_matches(['\'', '"']);
            values.push((i + 1, k.trim().to_owned(), v.to_owned()));
        }
        Ok(Self {
            file: Some(file.to_owned()),
            values,
        })
    }
    fn builder(&self) -> anyhow::Result<object_store::aws::AmazonS3Builder> {
        use object_store::aws::AmazonS3ConfigKey as C;
        let mut builder = object_store::aws::AmazonS3Builder::new();
        for (line, name, value) in &self.values {
            let config = setting(name).map_err(|why| match &self.file {
                Some(file) => anyhow::anyhow!("{}:{line}: {why}", file.display()),
                // A name `environment` knows.
                None => anyhow::anyhow!("{why}: {name}"),
            })?;
            // The region is a part of the default endpoint, which every
            // request's error shows.
            if let (Some(file), C::Region | C::DefaultRegion) = (&self.file, &config) {
                ensure!(
                    value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
                    "{}:{line}: malformed value",
                    file.display()
                );
            }
            builder = builder.with_config(config, value);
        }
        Ok(builder)
    }
    /// The refusal of these settings by the S3 client. Its error quotes the
    /// value, so a file's is replaced by the line whose value it refuses.
    fn refused(&self, error: object_store::Error) -> anyhow::Error {
        let Some(file) = &self.file else {
            return error.into();
        };
        let malformed = self.values.iter().find(|(_, name, value)| {
            setting(name).is_ok_and(|config| {
                object_store::aws::AmazonS3Builder::new()
                    .with_bucket_name("probe")
                    .with_access_key_id("probe")
                    .with_secret_access_key("probe")
                    .with_config(config, value)
                    .build()
                    .is_err()
            })
        });
        match malformed {
            Some((line, ..)) => anyhow::anyhow!("{}:{line}: malformed value", file.display()),
            None => anyhow::anyhow!(
                "{}: the S3 client refuses these settings together (an access key needs its secret, and a secret its access key)",
                file.display()
            ),
        }
    }
}
fn configured(
    url: &str,
    file: Option<&std::path::Path>,
    source_bucket: Option<&str>,
) -> anyhow::Result<(Store, String, String)> {
    let settings = match file {
        Some(file) => Settings::read(file)?,
        None => Settings::environment(),
    };
    configured_settled(url, &settings, source_bucket, None)
}

/// The archive at `url` as [`crate::open_bucket_unchecked`] opens it, with
/// every HTTP attempt recorded in `settle`.
fn open_observed(
    url: &str,
    settle: &Arc<wasmkeep_server::settle::Settle>,
) -> anyhow::Result<(Store, String)> {
    let (bucket, prefix) = crate::parse_bucket(url)?;
    let store = crate::bucket_builder(bucket, Some(settle))
        .build()
        .with_context(|| format!("opening bucket {url}"))?;
    Ok((Arc::new(store), prefix.to_owned()))
}

/// The store at `url` under `settings` and no others, with every mutating
/// HTTP attempt recorded in `settle`. An endpoint that names `other_bucket`,
/// the other side's, is refused as one that names `url`'s own.
fn configured_settled(
    url: &str,
    settings: &Settings,
    other_bucket: Option<&str>,
    settle: Option<Arc<wasmkeep_server::settle::Settle>>,
) -> anyhow::Result<(Store, String, String)> {
    use object_store::aws::AmazonS3ConfigKey as C;
    let (bucket, prefix) = crate::parse_bucket(url)?;
    ensure!(
        Key::from(prefix).as_ref() == prefix,
        "bucket prefix must be canonical"
    );
    let builder = settings.builder()?;
    let endpoint = builder
        .get_config_value(&C::S3Endpoint)
        .or_else(|| builder.get_config_value(&C::Endpoint))
        .unwrap_or_else(|| "https://s3.amazonaws.com".into());
    let parsed = reqwest::Url::parse(&endpoint).context("invalid S3 endpoint")?;
    let host = parsed
        .host_str()
        .context("S3 endpoint has no host")?
        .trim_end_matches('.');
    let service_host = host
        .strip_suffix(".amazonaws.com.cn")
        .or_else(|| host.strip_suffix(".amazonaws.com"));
    let region = |r: &str| {
        r.split('-').count() >= 3
            && r.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && r.rsplit('-')
                .next()
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    };
    let service = service_host.is_some_and(|h| {
        h == "s3"
            || h.strip_prefix("s3.").is_some_and(region)
            || h.strip_prefix("s3-").is_some_and(region)
            || h.strip_prefix("s3.dualstack.").is_some_and(region)
    });
    ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "invalid S3 endpoint scheme"
    );
    let embeds_bucket = |bucket: &str| {
        host.eq_ignore_ascii_case(bucket)
            || host
                .to_ascii_lowercase()
                .starts_with(&format!("{}.", bucket.to_ascii_lowercase()))
    };
    ensure!(
        (service_host.is_none() || service)
            && !embeds_bucket(bucket)
            && !other_bucket.is_some_and(embeds_bucket),
        "bucket-hosted S3 endpoint forbidden; use a path-style service endpoint"
    );
    ensure!(
        parsed.path() == "/"
            && parsed.query().is_none()
            && parsed.fragment().is_none()
            && parsed.username().is_empty()
            && parsed.password().is_none(),
        "S3 endpoint must be an origin without path or credentials"
    );
    let endpoint = endpoint_identity(&endpoint)?;
    let store = crate::bucket_http::Connector::new(settle)
        .for_stores(builder.with_bucket_name(bucket))
        .build()
        .map_err(|e| settings.refused(e))?;
    Ok((Arc::new(store), prefix.to_owned(), endpoint))
}
fn endpoint_identity(endpoint: &str) -> anyhow::Result<String> {
    let mut url = reqwest::Url::parse(endpoint).context("invalid S3 endpoint")?;
    let host = url.host_str().context("S3 endpoint has no host")?;
    if host.ends_with('.') {
        let host = host.trim_end_matches('.').to_owned();
        url.set_host(Some(&host))
            .context("invalid S3 endpoint host")?;
    }
    let host = url.host_str().context("S3 endpoint has no host")?;
    // AWS bucket names identify the same bucket across regional S3 endpoints.
    if url.scheme() == "https"
        && url.port().is_none()
        && (host == "s3.amazonaws.com" || host.starts_with("s3.") || host.starts_with("s3-"))
        && (host.ends_with(".amazonaws.com") || host.ends_with(".amazonaws.com.cn"))
    {
        return Ok(if host.ends_with(".cn") {
            "aws-cn"
        } else {
            "aws"
        }
        .into());
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}
#[cfg(test)]
fn destination(args: &Create) -> anyhow::Result<(Store, String)> {
    let (store, prefix, _) = configured(
        &args.to,
        args.to_env.as_deref(),
        Some(crate::parse_bucket(&args.bucket)?.0),
    )?;
    Ok((store, prefix))
}
struct CreateStores {
    source: Store,
    sp: String,
    source_endpoint: String,
    dest: Store,
    dp: String,
    dest_endpoint: String,
    writer: Settings,
}

fn create_stores(args: &Create) -> anyhow::Result<CreateStores> {
    let bucket = crate::parse_bucket(&args.bucket)?.0;
    let (source, sp, source_endpoint) = configured(&args.bucket, None, None)?;
    let writer = match &args.to_env {
        Some(file) => Settings::read(file)?,
        None => Settings::environment(),
    };
    let (dest, dp, dest_endpoint) = configured_settled(&args.to, &writer, Some(bucket), None)?;
    disjoint(
        (&source_endpoint, bucket, &sp),
        (&dest_endpoint, crate::parse_bucket(&args.to)?.0, &dp),
    )?;
    Ok(CreateStores {
        source,
        sp,
        source_endpoint,
        dest,
        dp,
        dest_endpoint,
        writer,
    })
}

fn disjoint(source: (&str, &str, &str), dest: (&str, &str, &str)) -> anyhow::Result<()> {
    let source_prefix = Key::from(source.2);
    let dest_prefix = Key::from(dest.2);
    let overlap = |a: &str, b: &str| {
        a.is_empty() || a == b || b.starts_with(&format!("{}/", a.trim_end_matches('/')))
    };
    ensure!(
        (matches!(source.0, "aws" | "aws-cn")
            && matches!(dest.0, "aws" | "aws-cn")
            && source.0 != dest.0)
            || source.1 != dest.1
            || !(overlap(source_prefix.as_ref(), dest_prefix.as_ref())
                || overlap(dest_prefix.as_ref(), source_prefix.as_ref())),
        "source and destination may overlap; choose a different bucket name or a non-overlapping prefix"
    );
    Ok(())
}
/// The two stores of a restore, each with its prefix.
struct RestoreSides {
    archive: Store,
    ap: String,
    /// What `--from-env` opened the archive at ([`endpoint_identity`], no
    /// credential in it): the journal records it. `None` without the flag.
    archive_endpoint: Option<String>,
    target: Store,
    tp: String,
    target_endpoint: String,
}
/// The archive `actor restore --from` reads, with what its client saw: the
/// reads slow down when the bucket asks for it ([`export_actor`]).
#[derive(Debug)]
pub struct ActorArchive {
    /// The archive's store.
    pub store: Store,
    /// Its prefix in the bucket.
    pub prefix: String,
    /// What [`Observed`] records of its requests.
    pub settle: Arc<wasmkeep_server::settle::Settle>,
}
impl ActorArchive {
    /// Resolve latest once so the intent names the run that export will pin.
    pub async fn run_id(&self, id: Option<&str>) -> anyhow::Result<String> {
        match id {
            Some(id) => Ok(id.to_owned()),
            None => latest_to_restore(&self.store, &self.prefix)
                .await?
                .context("backup has no complete run"),
        }
    }
}

/// The archive of `actor restore --from`, under the environment's settings.
/// Sends no request.
///
/// # Errors
/// An invalid URL or setting.
pub fn open_actor_archive(from: &str) -> anyhow::Result<ActorArchive> {
    let settle = wasmkeep_server::settle::Settle::new();
    let (store, prefix) = open_observed(from, &settle)?;
    Ok(ActorArchive {
        store,
        prefix,
        settle,
    })
}
/// The two sides of `actor restore --from ARCHIVE --from-env FILE`, opened
/// and checked as `backup restore`'s are: the archive, then the live bucket's
/// store and prefix. Sends no request.
///
/// # Errors
/// What `backup restore --from-env` refuses.
pub fn open_actor_restore(
    from: &str,
    from_env: &std::path::Path,
    bucket: &str,
) -> anyhow::Result<(ActorArchive, (Store, String))> {
    let environment = Settings::environment();
    let settle = wasmkeep_server::settle::Settle::new();
    let sides = restore_sides(from, Some(from_env), bucket, &environment, Some(&settle))?;
    let archive = ActorArchive {
        store: sides.archive,
        prefix: sides.ap,
        settle,
    };
    Ok((archive, (sides.target, sides.tp)))
}
/// Opens the two sides of a restore: the archive, under
/// `from_env`'s settings alone when it is given, then the target, always
/// under `environment`. Sends no request. Each side's endpoint is checked
/// against both buckets: with two endpoints, one that serves the other
/// side's bucket whatever the path would mix them.
fn restore_sides(
    from: &str,
    from_env: Option<&std::path::Path>,
    bucket: &str,
    environment: &Settings,
    settle: Option<&Arc<wasmkeep_server::settle::Settle>>,
) -> anyhow::Result<RestoreSides> {
    let (archive_bucket, _) = crate::parse_bucket(from)?;
    let (target_bucket, _) = crate::parse_bucket(bucket)?;
    let file = from_env.map(Settings::read).transpose()?;
    let (archive, ap, ae) = configured_settled(
        from,
        file.as_ref().unwrap_or(environment),
        Some(target_bucket),
        settle.cloned(),
    )?;
    let (target, tp, te) =
        configured_settled(bucket, environment, Some(archive_bucket), settle.cloned())?;
    disjoint((&ae, archive_bucket, &ap), (&te, target_bucket, &tp))?;
    Ok(RestoreSides {
        archive,
        ap,
        archive_endpoint: file.map(|_| ae),
        target,
        tp,
        target_endpoint: te,
    })
}
pub fn run(command: &Command) -> anyhow::Result<()> {
    crate::run_async(async {
        match command {
            Command::Prune(args) => {
                let (store, prefix, _) = configured(&args.from, None, None)?;
                prune::execute(&store, &prefix, args.keep_runs, now_ms()?).await
            }
            Command::Restore(args) => {
                // The archive's writes too (the undo run, its label): the
                // lock is held while any write of this restore may land.
                let settle = wasmkeep_server::settle::Settle::new();
                let environment = Settings::environment();
                let sides = restore_sides(
                    &args.from,
                    args.from_env.as_deref(),
                    &args.bucket,
                    &environment,
                    Some(&settle),
                )?;
                let args = Restore {
                    endpoint: Some(sides.target_endpoint),
                    ..args.clone()
                };
                use crate::changes::Operation;
                let op = if args.abort {
                    Operation::BackupRestoreAbort
                } else if args.resume.is_some() {
                    Operation::BackupRestoreResume
                } else {
                    Operation::BackupRestore
                };
                let change = args.record.recording().change(
                    &sides.target,
                    &sides.tp,
                    Some((&args.app.0, &args.app.1)),
                    op,
                );
                let result = restore::execute_recorded(
                    Some(&change),
                    &args,
                    &sides.archive,
                    &sides.ap,
                    sides.archive_endpoint.as_deref(),
                    &sides.target,
                    &sides.tp,
                    wasmkeep_server::apps::LATE_WRITES,
                    settle,
                )
                .await;
                change.finish(&result).await;
                args.record.report(result)
            }
            Command::Schedule(args) => schedule::run(args).await,
            Command::Create(args) => {
                let stores = create_stores(args)?;
                let args = Create {
                    endpoint: Some(stores.source_endpoint),
                    ..args.clone()
                };
                create(&args, &stores.source, &stores.sp, &stores.dest, &stores.dp)
                    .await
                    .map(drop)
            }
            Command::List(args) => {
                let (store, prefix) = crate::open_bucket_unchecked(&args.from)?;
                let objects = list_bounded(&store, &format!("{}/", key(&prefix, "runs"))).await?;
                for path in objects.keys().filter(|p| p.ends_with("/started")) {
                    let id = path.trim_end_matches("/started");
                    safe_id(id)?;
                    match load(&store, &prefix, id).await {
                        Ok(run) => println!(
                            "{id}: complete ({} actors, {} failed{}{}), {}",
                            run.actors.len(),
                            array(&run.complete, "failed")?.len(),
                            standing::count(&run)?
                                .map_or_else(String::new, |n| format!(", {n} provisional")),
                            run.complete[standing::BEHIND]
                                .as_u64()
                                .filter(|n| *n > 0)
                                .map_or_else(String::new, |n| format!(
                                    ", {n} behind their witness"
                                )),
                            written_by(&run.complete)
                        ),
                        Err(e) => println!("{id}: incomplete or invalid ({e})"),
                    }
                }
                Ok(())
            }
            Command::Verify(args) => {
                let settle = wasmkeep_server::settle::Settle::new();
                let (store, prefix) = open_observed(&args.from, &settle)?;
                let id = match &args.run {
                    Some(id) => id.clone(),
                    None => run_to_verify(&store, &prefix).await?,
                };
                let secrets = args.secrets.load()?;
                let keys = reading::Keys {
                    secrets: &secrets,
                    digests_only: args.digests_only,
                    only: None,
                };
                let lanes = Lanes::many(settle).with_scratch()?;
                lanes
                    .watched(verify(
                        &store,
                        &prefix,
                        id.trim(),
                        args.sample,
                        files::Bodies::selected(args.sample, args.skip_file_bodies, args.deep),
                        &keys,
                        &lanes,
                    ))
                    .await
            }
        }
    })
}
/// The field of a run's `complete` that says when it began, by the clock of the
/// bucket of the archive, since 0.19: no earlier than what any actor of it shows.
/// An older version passes over it.
const BEGAN_MS: &str = "began_ms";
/// When the run `id` began. One without [`BEGAN_MS`] says it by its id alone, on the
/// clock of the machine that made it.
fn began_ms(id: &str, complete: &Value) -> Option<i64> {
    complete[BEGAN_MS]
        .as_i64()
        .filter(|ms| *ms > 0)
        .or_else(|| run_began_ms(id))
}
/// When a run began, by its id: `backup create` gives it one of its time.
fn run_began_ms(id: &str) -> Option<i64> {
    let (time, _) = id.split_once('-')?;
    let time = chrono::NaiveDateTime::parse_from_str(time, "%Y%m%dT%H%M%SZ").ok()?;
    Some(time.and_utc().timestamp_millis())
}
/// [`latest`], for a restore that names no run. A restore in place leaves its undo run there:
/// that is the state which was replaced, and is only taken by its id.
async fn latest_to_restore(store: &Store, prefix: &str) -> anyhow::Result<Option<String>> {
    let id = latest(store, prefix).await?;
    if let Some(id) = &id {
        ensure!(
            !prune::is_undo(store, prefix, id).await?,
            "the latest run of the archive, {id}, is the undo run of a restore: it holds the state \
             that this restore replaced. To bring that state back, give --run {id}. For a backup, \
             give --run with its id from `wasmkeep backup list`. Nothing was changed"
        );
    }
    Ok(id)
}
/// The run that a `backup verify` checks which names none: the last backup. An undo run is none,
/// and says nothing of the backups, so the newest complete run before it is taken, by its id as
/// `backup prune` has it.
async fn run_to_verify(store: &Store, prefix: &str) -> anyhow::Result<String> {
    let last = latest(store, prefix).await?.context("no latest run")?;
    if !prune::is_undo(store, prefix, &last).await? {
        return Ok(last);
    }
    let listed = list_bounded(store, &format!("{}/", key(prefix, "runs"))).await?;
    for id in listed
        .keys()
        .rev()
        .filter_map(|k| k.strip_suffix("/complete"))
    {
        if !prune::is_undo(store, prefix, id).await? {
            println!("The latest run, {last}, is the undo run of a restore. Checked instead: {id}");
            return Ok(id.to_owned());
        }
    }
    bail!(
        "the archive has no complete backup, only the undo run of a restore, {last}. To check \
         that one, give --run {last}"
    )
}
async fn latest(store: &Store, prefix: &str) -> anyhow::Result<Option<String>> {
    let Some(bytes) = optional(store, &key(prefix, "latest")).await? else {
        return Ok(None);
    };
    let reference: Value = serde_json::from_slice(&bytes)?;
    let id = text(&reference, "run")?;
    safe_id(id)?;
    checked_json(
        store,
        &key(prefix, &format!("runs/{id}/complete")),
        text(&reference, "sha256")?,
    )
    .await?;
    Ok(Some(id.to_owned()))
}
struct Run {
    /// Only on restore: what its files need of the target.
    files: files::Needs,
    complete: Value,
    actors: Vec<PathBuf>,
    _spool: tempfile::TempDir,
    apps: Vec<Value>,
}
async fn checked_json(store: &Store, path: &str, hash: &str) -> anyhow::Result<Value> {
    let bytes = read(store, path, META_MAX).await?;
    ensure!(digest(&bytes) == hash, "manifest digest mismatch: {path}");
    Ok(serde_json::from_slice(&bytes)?)
}
/// `<prefix>/runs/<id>` as `complete` recorded it: its chunks' and app
/// records' keys carry the prefix the run was written under, which is not
/// the one it is read under once the archive was copied elsewhere. Read
/// from the first app record's key, `<base>/app/<tenant>/<app>`; every
/// other key of the run must be under the same base ([`moved`]).
fn recorded_base(complete: &Value, id: &str) -> anyhow::Result<String> {
    let first = array(complete, "apps")?
        .first()
        .context("missing app records")?;
    let path = text(first, "key")?;
    let run = format!("runs/{id}");
    path.rsplitn(3, '/')
        .nth(2)
        .and_then(|rest| rest.strip_suffix("/app"))
        .filter(|base| *base == run || base.ends_with(&format!("/{run}")))
        .map(str::to_owned)
        .with_context(|| format!("invalid/duplicate app record: {path} is not of run {id}"))
}
/// The key to read for `path`, a recorded key of `family` under `recorded`:
/// the same one under `base`, the run's place in the archive given. `None`
/// for a key anywhere else. The recorded place itself is never read.
fn moved(path: &str, recorded: &str, base: &str, family: &str) -> Option<String> {
    let tail = path
        .strip_prefix(recorded)?
        .strip_prefix('/')?
        .strip_prefix(family)?
        .strip_prefix('/')?;
    (!tail.is_empty()).then(|| format!("{base}/{family}/{tail}"))
}
async fn load(store: &Store, prefix: &str, id: &str) -> anyhow::Result<Run> {
    load_in(store, prefix, id, &Lanes::one()).await
}
/// [`load`], its chunks read several at once when `lanes` says so.
async fn load_in(store: &Store, prefix: &str, id: &str, lanes: &Lanes) -> anyhow::Result<Run> {
    load_with_budget(store, prefix, id, SPOOL_MAX, INDEX_MAX, lanes).await
}
async fn load_with_budget(
    store: &Store,
    prefix: &str,
    id: &str,
    spool_limit: u64,
    index_limit: u64,
    lanes: &Lanes,
) -> anyhow::Result<Run> {
    let spool = lanes.tempdir()?;
    let mut actors = Vec::new();
    let (complete, apps) = manifests(
        store,
        prefix,
        id,
        (spool_limit, index_limit),
        lanes,
        |_, _, bytes| {
            let path = spool.path().join(format!("{:08}.json", actors.len()));
            std::fs::write(&path, bytes)?;
            let n = path.as_os_str().len();
            actors.push(path);
            Ok(n)
        },
    )
    .await?;
    Ok(Run {
        files: files::Needs::default(),
        complete,
        _spool: spool,
        actors,
        apps,
    })
}

// Inspect one bounded actor at a time. Only callers that need replay spool it.
async fn manifests(
    store: &Store,
    prefix: &str,
    id: &str,
    (spool_limit, index_limit): (u64, u64),
    lanes: &Lanes,
    mut visit: impl FnMut(&Value, &Value, &[u8]) -> anyhow::Result<usize>,
) -> anyhow::Result<(Value, Vec<Value>)> {
    safe_id(id)?;
    let base = key(prefix, &format!("runs/{id}"));
    let root: Value = serde_json::from_slice(&read(store, &key(&base, "root"), META_MAX).await?)?;
    ensure!(root["run"] == id, "run root mismatch");
    let complete = checked_json(store, &key(&base, "complete"), text(&root, "sha256")?).await?;
    let started = checked_json(
        store,
        &key(&base, "started"),
        text(&complete, "started_sha256")?,
    )
    .await?;
    ensure!(
        started["run"] == id
            && started["incarnations"] == complete["incarnations"]
            && started["source"] == complete["source"],
        "started membership mismatch"
    );
    ensure!(
        [
            RUN_FORMAT,
            RUN_FORMAT_FLOOR,
            RUN_FORMAT_SEALED,
            RUN_FORMAT_BY_RECORD
        ]
        .iter()
        .any(|format| complete["format"] == *format)
            && complete["run"] == id,
        "unknown or inconsistent backup format"
    );
    ensure!(
        encode_bounded(&complete, INDEX_MAX)?.len() as u64 <= index_limit,
        "backup resident index budget exceeded"
    );
    let mut pending = Vec::new();
    let mut addresses = BTreeSet::new();
    let mut failures = Vec::new();
    let (mut provisional, mut behind) = (0u64, 0u64);
    let mut disk_bytes = 0;
    let mut index_bytes = 0;
    charge(
        &mut index_bytes,
        encode_bounded(&complete, INDEX_MAX)?.len() as u64,
        index_limit,
        "resident index",
    )?;
    charge(
        &mut index_bytes,
        encode_bounded(&started, INDEX_MAX)?.len() as u64,
        index_limit,
        "resident index",
    )?;
    let recorded = recorded_base(&complete, id)?;
    let mut part = 0;
    let mut apps = Vec::new();
    let mut seen = BTreeSet::new();
    let mut chunks = Vec::new();
    for chunk in array(&complete, "chunks")? {
        let path = text(chunk, "key")?;
        charge(
            &mut index_bytes,
            path.len() as u64 + 128,
            index_limit,
            "resident index",
        )?;
        let own = moved(path, &recorded, &base, "actors")
            .filter(|_| seen.insert(path.to_owned()))
            .with_context(|| format!("invalid/duplicate chunk: {path} (run at {recorded})"))?;
        chunks.push((own, text(chunk, "sha256")?));
    }
    // Read ahead, taken in the run's order: an actor's fragments follow each
    // other, in one chunk or in several.
    lanes.step("reading the backup's index", 0, chunks.len() as u64);
    let mut chunks = futures_util::stream::iter(chunks)
        .map(|(own, hash)| async move {
            lanes
                .carry(1 << 20, async || checked_json(store, &own, hash).await)
                .await
        })
        .buffered(lanes.width());
    while let Some(value) = chunks.try_next().await? {
        lanes.did(0, 1);
        for fragment in value.as_array().context("actor chunk is not an array")? {
            ensure!(
                number(fragment, "part")? == part,
                "actor fragment order mismatch"
            );
            let fragment_bytes = text(fragment, "json")?.as_bytes();
            let mut actor_bytes = pending.len() as u64;
            charge(
                &mut actor_bytes,
                fragment_bytes.len() as u64,
                ACTOR_MAX,
                "actor memory",
            )?;
            charge(
                &mut disk_bytes,
                fragment_bytes.len() as u64,
                spool_limit,
                "spool disk",
            )?;
            pending.extend_from_slice(fragment_bytes);
            part += 1;
            if fragment["last"] == true {
                let actor: Value = serde_json::from_slice(&pending)?;
                ensure!(
                    actor["run"] == id && actor["started_sha256"] == complete["started_sha256"],
                    "actor run binding mismatch"
                );
                charge(
                    &mut index_bytes,
                    visit(&complete, &actor, &pending)? as u64
                        + text(&actor, "prefix")?.len() as u64
                        + 256,
                    index_limit,
                    "resident index",
                )?;
                pending.clear();
                part = 0;
                ensure!(
                    actor["status"] == "copied" || actor["status"] == "failed",
                    "invalid actor status"
                );
                ensure!(
                    addresses.insert(text(&actor, "prefix")?.to_owned()),
                    "duplicate actor"
                );
                provisional += u64::from(standing::provisional(&actor).is_some());
                behind += u64::from(standing::on_witness(&actor).is_some());
                if actor["status"] == "failed" {
                    charge(
                        &mut index_bytes,
                        encode_bounded(&actor["failure"], ACTOR_MAX)?.len() as u64,
                        index_limit,
                        "resident index",
                    )?;
                    failures.push(actor["failure"].clone());
                }
            }
        }
    }
    drop(chunks);
    ensure!(part == 0, "unfinished actor fragments");
    ensure!(
        addresses.len() as u64 == number(&complete, "actors")?,
        "actor count mismatch"
    );
    ensure!(
        complete["format"] != RUN_FORMAT_BY_RECORD
            || (number(&complete, standing::COUNT)? == provisional
                && number(&complete, standing::BEHIND)? == behind),
        "provisional membership mismatch"
    );
    ensure!(
        json!(failures) == complete["failed"],
        "failed membership mismatch"
    );
    for app in array(&complete, "apps")? {
        let path = text(app, "key")?;
        let own = moved(path, &recorded, &base, "app")
            .filter(|_| seen.insert(path.to_owned()))
            .with_context(|| format!("invalid/duplicate app record: {path} (run at {recorded})"))?;
        let mut app = checked_json(store, &own, text(app, "sha256")?).await?;
        // Its file chunks, named as the run's: from here on by their keys in
        // this archive, which `files::entries` checks.
        for chunk in app
            .get_mut("files")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            let path = text(chunk, "key")?;
            chunk["key"] = json!(moved(path, &recorded, &base, "files").with_context(|| {
                format!("invalid/duplicate file chunk: {path} (run at {recorded})")
            })?);
        }
        charge(
            &mut index_bytes,
            serde_json::to_vec(&app)?.len() as u64,
            index_limit,
            "resident index",
        )?;
        ensure!(
            app["run"] == id && app["started_sha256"] == complete["started_sha256"],
            "app run binding mismatch"
        );
        apps.push(app);
    }
    ensure!(!apps.is_empty(), "missing app records");
    // The number says what the records hold, and no more: a floor and data
    // keys are read only in the format that has them, and that format has them.
    ensure!(
        complete["format"] == run_format(&apps)?,
        "unknown or inconsistent backup format"
    );
    let mut membership = BTreeSet::new();
    for app in &apps {
        ensure!(
            membership.insert(text(app, "app")?),
            "duplicate app membership"
        );
    }
    let incarnations = complete["incarnations"]
        .as_object()
        .context("invalid incarnations")?;
    ensure!(
        membership == incarnations.keys().map(String::as_str).collect(),
        "app incarnation membership mismatch"
    );
    array(&complete, "failed")?;
    Ok((complete, apps))
}

fn archived_prefix(source: &str, tenant: &str, app: &str, class: &str, name: &str) -> String {
    let root = wasmkeep_cluster::state_root::StateRoot::new(source, tenant, app);
    let path = root.whole(&wasmkeep_server::history_folder(&root, class, name));
    format!("{}/", Key::from(path))
}

pub(crate) async fn copies(
    store: &Store,
    prefix: &str,
    app: &str,
    actor: &wasmkeep_runtime::ActorAddress,
) -> anyhow::Result<crate::actor_copies::Found> {
    let listed = list_bounded(store, &format!("{}/", key(prefix, "runs"))).await?;
    let latest = latest(store, prefix).await?;
    let pins = prune::pins(store, prefix).await?;
    let mut found = crate::actor_copies::Found::default();
    let mut pinned = Vec::new();
    let of = format!("{}/{app}", actor.tenant());
    let folder = format!(
        "{}/",
        wasmkeep_server::blobs::actor_folder(actor.class(), actor.name())
    );
    let mut runs = Vec::new();
    let mut names_only = 0usize;
    let mut complete_runs = BTreeSet::new();
    for id in listed.keys().filter_map(|k| k.strip_suffix("/complete")) {
        let mut size = None;
        let mut only_name = false;
        let mut expected = None;
        let (complete, apps) = manifests(
            store,
            prefix,
            id,
            (u64::MAX, INDEX_MAX),
            &Lanes::one(),
            |run, a, _| {
                if expected.is_none() {
                    let (_, source) = crate::parse_bucket(text(run, "source")?)?;
                    expected = Some(archived_prefix(
                        source,
                        actor.tenant(),
                        app,
                        actor.class(),
                        actor.name(),
                    ));
                }
                if Some(text(a, "prefix")?) == expected.as_deref() {
                    if a["status"] == "failed" && a.get("objects").is_none() {
                        only_name = true;
                        size = Some(0);
                        return Ok(0);
                    }
                    let mut bytes = 0u64;
                    for o in a["objects"]
                        .as_object()
                        .context("missing object map")?
                        .values()
                    {
                        charge(&mut bytes, number(o, "size")?, u64::MAX, "actor bytes")?;
                    }
                    size = Some(bytes);
                }
                Ok(0)
            },
        )
        .await?;
        complete_runs.insert(id);
        for record in apps.iter().filter(|a| a["app"] == of) {
            for entry in files::entries(store, prefix, record).await? {
                if text(&entry, "rel")?.starts_with(&folder) {
                    only_name = false;
                    charge(
                        size.get_or_insert(0),
                        number(&entry, "size")?,
                        u64::MAX,
                        "actor bytes",
                    )?;
                }
            }
        }
        if let Some(bytes) = size {
            runs.push(id);
            names_only += usize::from(only_name);
            found.add(bytes, began_ms(id, &complete).context("missing run time")?);
            if pins.contains(id) {
                pinned.push(id);
            }
        }
    }
    ensure!(
        !complete_runs.is_empty()
            && latest
                .as_deref()
                .is_none_or(|id| complete_runs.contains(id)),
        "no complete runs or missing latest"
    );
    found.detail =
        json!({"runs":runs,"pinned_runs":pinned,"latest":latest,"names_only":names_only});
    found.note = format!(
        "{names_only} with only the name. {} pinned. Backup prune or the schedule decides. Latest, pins and runs up to a day old stay.",
        pinned.len()
    );
    Ok(found)
}

fn disk_actor(path: &std::path::Path) -> anyhow::Result<Value> {
    let file = std::fs::File::open(path)?;
    ensure!(
        file.metadata()?.len() <= ACTOR_MAX,
        "backup actor memory budget exceeded"
    );
    Ok(serde_json::from_reader(std::io::BufReader::new(file))?)
}
async fn blob(store: &Store, prefix: &str, object: &Value) -> anyhow::Result<Vec<u8>> {
    let hash = text(object, "sha256")?;
    ensure!(
        hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid object digest"
    );
    let bytes = read(store, &key(prefix, &format!("data/{hash}")), STORED_MAX).await?;
    ensure!(
        digest(&bytes) == hash && bytes.len() as u64 == number(object, "size")?,
        "missing or corrupt backup object {hash}"
    );
    Ok(bytes)
}
async fn check_boundary(
    reading: &Reading,
    dest: &Store,
    dp: &str,
    actor: &str,
    keys: &[String],
    objects: &serde_json::Map<String, Value>,
) -> anyhow::Result<()> {
    let listing = Listing::from_keys(keys.iter().map(String::as_str));
    let plan = plan_restore(&listing)?;
    if let Some(id) = plan.snapshot
        && let Some(segment) = listing.segments.iter().find(|s| s.id == id)
    {
        let snapshot = wasmkeep_cluster::replication::snapshot_key(id);
        let segment = wasmkeep_cluster::replication::segment_key(segment);
        let mut checksums = Vec::new();
        for name in [snapshot, segment] {
            let object = objects.get(&name).context("snapshot boundary omitted")?;
            let bytes = reading.ltx(dest, dp, actor, &name, object).await?;
            let (_, trailer) =
                wasmkeep_storage::ltx::visit(&bytes, |_| Ok::<_, ()>(()), |_, _| Ok(()))
                    .map_err(|e| anyhow::anyhow!("invalid boundary LTX: {e:?}"))?;
            checksums.push(trailer.post_apply_checksum);
        }
        ensure!(
            checksums[0] == checksums[1],
            "snapshot differs from its boundary segment checksum"
        );
    }
    Ok(())
}

/// Verified restore fences for one scheduler actor. Host metadata can run
/// ahead of the guest row; identity comparisons use the row's own sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerState {
    pub required_deploy: u64,
    row: Option<SchedulerRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SchedulerRow {
    seq: u64,
    digest: Vec<u8>,
}

impl SchedulerState {
    /// Check the selected version before restoring any history into it.
    pub fn check(
        &self,
        name: &str,
        manifest: &wasmkeep_server::apps::Manifest,
        sequence: u64,
    ) -> anyhow::Result<()> {
        ensure!(
            wasmkeep_runtime::is_identifier(name),
            "invalid scheduler name"
        );
        manifest
            .check_job_sequence(sequence)
            .map_err(anyhow::Error::msg)?;
        check_scheduler_sequence(self.required_deploy, sequence)?;
        if let Some(row) = self.row.as_ref().filter(|row| row.seq == sequence) {
            let definition = match manifest.jobs.get(name) {
                Some(job) => {
                    let rules = if job.timezone == "UTC" {
                        &[][..]
                    } else {
                        manifest
                            .zones
                            .get(&job.timezone)
                            .context("scheduler zone is missing")?
                            .as_ref()
                    };
                    Some((manifest.job_continuity[name], job, rules))
                }
                None => None,
            };
            let expected = wasmkeep_server::apps::jobs::definition_digest(definition);
            ensure!(
                row.digest == expected,
                "Scheduler {name} differs from deploy {sequence} at the same sequence. Choose a matching backup or a newer deploy."
            );
        }
        Ok(())
    }
}

/// Read the fence and identity from a verified scheduler database. Never
/// inspect an application class for a table of this name.
pub fn scheduler_state(
    database: &std::path::Path,
    verified: &wasmkeep_storage::readonly::Verification,
    app: &str,
) -> anyhow::Result<SchedulerState> {
    use wasmkeep_storage::{SqlValue, readonly};
    let host = readonly::backup_deploy_seq(database)?
        .map(|s| s.parse::<u64>())
        .transpose()
        .context("invalid scheduler deploy sequence")?
        .unwrap_or(0);
    let mut state = SchedulerState {
        required_deploy: host,
        row: None,
    };
    // A deletion leaves only host tables, including its deploy fence.
    if verified.tables.is_empty() {
        return Ok(state);
    }
    let rows = readonly::query(
        database,
        "SELECT id,form,app,seq,encoding,digest FROM scheduler LIMIT 2",
    )
    .context("cannot check scheduler row")?;
    let (seq, digest) = match rows.values.as_slice() {
        [] => return Ok(state),
        [row] => match row.as_slice() {
            [
                SqlValue::Integer(1),
                SqlValue::Integer(1),
                SqlValue::Text(owner),
                SqlValue::Text(seq),
                SqlValue::Integer(encoding),
                SqlValue::Blob(digest),
            ] if owner == app && *encoding == wasmkeep_server::apps::jobs::DIGEST_ENCODING => {
                (seq, digest)
            }
            _ => bail!(
                "invalid scheduler form, digest encoding or wrong app. Choose a matching backup."
            ),
        },
        _ => bail!("invalid scheduler row. Choose a matching backup."),
    };
    let seq = seq.parse::<u64>().context("invalid scheduler sequence")?;
    ensure!(
        seq > 0 && matches!(digest.len(), 0 | 32),
        "invalid scheduler identity"
    );
    state.required_deploy = seq.max(host);
    state.row = Some(SchedulerRow {
        seq,
        digest: digest.clone(),
    });
    Ok(state)
}

/// Read just the required sequence of a verified scheduler database.
pub fn scheduler_sequence(
    database: &std::path::Path,
    verified: &wasmkeep_storage::readonly::Verification,
    app: &str,
) -> anyhow::Result<u64> {
    Ok(scheduler_state(database, verified, app)?.required_deploy)
}

/// A restore must not put the scheduler ahead of the version it will see.
pub fn check_scheduler_sequence(required: u64, deploy: u64) -> anyhow::Result<()> {
    ensure!(
        required <= deploy,
        "Scheduler sequence {required} exceeds deploy {deploy}. Choose a matching backup or a newer deploy."
    );
    Ok(())
}

async fn replay(
    reading: &Reading,
    dest: &Store,
    dp: &str,
    actor: &Value,
) -> anyhow::Result<history::Export> {
    let tmp = reading.tempdir()?;
    let prefix = text(actor, "prefix")?;
    let local: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        tmp.path(),
    )?);
    let objects = actor["objects"].as_object().context("missing object map")?;
    let plan = array(actor, "plan")?;
    ensure!(!plan.is_empty(), "empty actor plan");
    let keys = plan
        .iter()
        .map(|v| v.as_str().map(str::to_owned).context("invalid plan key"))
        .collect::<anyhow::Result<Vec<_>>>()?;
    check_boundary(reading, dest, dp, prefix, &keys, objects).await?;
    let mut seen = BTreeSet::new();
    for value in plan {
        let path = value.as_str().context("invalid plan key")?;
        ensure!(seen.insert(path), "duplicate plan key");
        let listing = Listing::from_keys([path]);
        ensure!(
            listing.segments.len() + listing.snapshots.len() == 1,
            "invalid history key"
        );
        let object = objects.get(path).context("plan object omitted")?;
        let bytes = reading.ltx(dest, dp, prefix, path, object).await?;
        put(&local, path, bytes, false).await?;
    }
    let result = history::replay(&local, "", &tmp.path().join("verified.db"), MAX).await?;
    ensure!(
        result.position.generation == number(actor, "generation")?
            && result.position.txid == number(actor, "txid")?
            && result.raw_checksum == number(actor, "checksum")?,
        "replay differs from recorded head/checksum"
    );
    if let Some(app) = &reading.restoring {
        let address = reading::Address::of(prefix)?;
        if address.app == *app && address.class == wasmkeep_server::apps::jobs::SCHEDULER_CLASS {
            let (_, name) = app.split_once('/').context("invalid app")?;
            let state =
                scheduler_state(&tmp.path().join("verified.db"), &result.verification, name)
                    .with_context(|| format!("checking {prefix}"))?;
            let job = wasmkeep_storage::decode_segment(address.object("").1)
                .filter(|name| wasmkeep_runtime::is_identifier(name))
                .context("invalid scheduler name")?;
            reading.record_scheduler(job, state)?;
        }
    }
    let (alarm, indexed) =
        wasmkeep_storage::readonly::backup_alarm(&tmp.path().join("verified.db"))?;
    ensure!(
        actor["alarm"] == json!(alarm) && actor["alarm_indexed"] == json!(indexed),
        "manifest alarm differs from replayed database"
    );
    ensure!(
        actor["timestamp_ms"] == json!(result.timestamp_ms),
        "manifest capture time differs from replay"
    );
    Ok(result)
}
// Index recoverability once in transaction order. Parents always have a lower
// txid; generation ordering must also satisfy the historical target subset.
fn reachable_positions(listing: &Listing) -> BTreeSet<wasmkeep_cluster::replication::SegmentId> {
    use wasmkeep_cluster::replication::EMPTY;
    let mut reachable: BTreeSet<_> = listing.snapshots.iter().copied().collect();
    let mut segments = listing.segments.clone();
    segments.sort_by_key(|s| (s.id.txid, s.id.generation));
    for segment in segments {
        if segment.parent() == EMPTY
            || (segment.parent() <= segment.id && reachable.contains(&segment.parent()))
        {
            reachable.insert(segment.id);
        }
    }
    reachable
}
fn recoverable_ranges(actor: &Value) -> anyhow::Result<Vec<Value>> {
    let listing = standing::listing(actor)?;
    let mut ranges: Vec<Value> = Vec::new();
    for target in reachable_positions(&listing) {
        if let Some(last) = ranges.last_mut()
            && last["generation"] == target.generation
            && last["end"].as_u64().and_then(|n| n.checked_add(1)) == Some(target.txid)
        {
            last["end"] = json!(target.txid);
        } else {
            ranges.push(
                json!({"generation":target.generation,"start":target.txid,"end":target.txid}),
            );
        }
    }
    Ok(ranges)
}

async fn verify_ranges(
    reading: &Reading,
    store: &Store,
    prefix: &str,
    actor: &Value,
) -> anyhow::Result<()> {
    use wasmkeep_cluster::replication::{EMPTY, segment_key, snapshot_key};
    use wasmkeep_storage::{ltx, readonly, wal};
    let ranges = recoverable_ranges(actor)?;
    let of = text(actor, "prefix")?;
    ensure!(
        actor["ranges"] == json!(ranges),
        "recoverable range mismatch"
    );
    let objects = actor["objects"].as_object().context("missing objects")?;
    let listing = standing::listing(actor)?;
    let reachable = reachable_positions(&listing);
    let segments: BTreeMap<_, _> = listing.segments.iter().map(|s| (s.id, *s)).collect();
    ensure!(
        segments.len() == listing.segments.len(),
        "ambiguous history position"
    );
    let snapshots: BTreeSet<_> = listing.snapshots.iter().copied().collect();
    let mut children: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let mut pending = Vec::new();
    for id in &reachable {
        if let Some(segment) = segments.get(id)
            && segment.parent() <= *id
            && (segment.parent() == EMPTY || reachable.contains(&segment.parent()))
        {
            if segment.parent() == EMPTY {
                pending.push((*id, None));
            } else {
                children.entry(segment.parent()).or_default().push(*id);
            }
        } else {
            pending.push((*id, None));
        }
    }
    let tmp = reading.tempdir()?;
    let mut sequence = 0u64;
    let mut checked = 0;
    while let Some((id, parent)) = pending.pop() {
        let path = tmp.path().join(format!("{sequence}.db"));
        sequence += 1;
        let mut chain_checksum = None;
        if parent.is_some() || segments.get(&id).is_some_and(|s| s.parent() == EMPTY) {
            let mut restorer = if let Some((parent_path, checksum)) = parent {
                std::fs::rename(parent_path, &path)?;
                wal::Restorer::resume(&path, MAX, checksum)?
            } else {
                wal::Restorer::create(&path, MAX)?
            };
            let name = segment_key(segments.get(&id).context("range link missing")?);
            let object = objects.get(&name).context("range object missing")?;
            let bytes = reading.ltx(store, prefix, of, &name, object).await?;
            check_range_header(&bytes, id, false)?;
            restorer.apply(&bytes)?;
            let checksum = restorer.finish()?.value();
            wal::Restorer::resume(&path, MAX, checksum)?.finish()?;
            readonly::verify(&path)?;
            chain_checksum = Some(checksum);
        }
        if snapshots.contains(&id) {
            let name = snapshot_key(id);
            let object = objects.get(&name).context("snapshot missing")?;
            let bytes = reading.ltx(store, prefix, of, &name, object).await?;
            check_range_header(&bytes, id, true)?;
            let snapshot_path = tmp.path().join("snapshot.db");
            let mut restorer = wal::Restorer::create(&snapshot_path, MAX)?;
            restorer.apply(&bytes)?;
            let checksum = restorer.finish()?.value();
            wal::Restorer::resume(&snapshot_path, MAX, checksum)?.finish()?;
            readonly::verify(&snapshot_path)?;
            if let Some(chain) = chain_checksum {
                ensure!(
                    chain == checksum,
                    "snapshot differs from its boundary segment checksum"
                );
                std::fs::remove_file(snapshot_path)?;
            } else {
                // Even an unrecoverable boundary segment must agree with the snapshot.
                if let Some(segment) = segments.get(&id) {
                    let name = segment_key(segment);
                    let object = objects.get(&name).context("boundary missing")?;
                    let bytes = reading.ltx(store, prefix, of, &name, object).await?;
                    check_range_header(&bytes, id, false)?;
                    let (_, trailer) = ltx::visit(&bytes, |_| Ok::<_, ()>(()), |_, _| Ok(()))
                        .map_err(|e| anyhow::anyhow!("invalid boundary LTX: {e:?}"))?;
                    ensure!(
                        trailer.post_apply_checksum == checksum,
                        "snapshot differs from its boundary segment checksum"
                    );
                }
                std::fs::rename(snapshot_path, &path)?;
                chain_checksum = Some(checksum);
            }
        }
        let checksum = chain_checksum.context("range position has no base")?;
        checked += 1;
        // Branches get private raw files; linear history reuses the same file.
        let next = children.remove(&id).unwrap_or_default();
        for (index, child) in next.iter().enumerate() {
            let child_path = tmp.path().join(format!("pending-{sequence}-{index}.db"));
            if index + 1 == next.len() {
                std::fs::rename(&path, &child_path)?;
            } else {
                std::fs::copy(&path, &child_path)?;
            }
            pending.push((*child, Some((child_path, checksum))));
        }
        if next.is_empty() {
            std::fs::remove_file(path)?;
        }
    }
    ensure!(checked == reachable.len(), "range positions omitted");
    Ok(())
}

fn show_ranges(actor: &Value) -> anyhow::Result<()> {
    println!(
        "{} recoverable ranges: {}",
        text(actor, "prefix")?,
        actor["ranges"]
    );
    Ok(())
}

fn check_range_header(
    bytes: &[u8],
    id: wasmkeep_cluster::replication::SegmentId,
    snapshot: bool,
) -> anyhow::Result<()> {
    use wasmkeep_storage::ltx;
    let header = ltx::Header::decode(bytes.get(..ltx::HEADER_SIZE).context("short range LTX")?)?;
    ensure!(
        !header.no_checksum()
            && header.max_txid == id.txid
            && header.min_txid == if snapshot { 1 } else { id.txid },
        "range LTX header does not match position"
    );
    Ok(())
}
async fn verify(
    store: &Store,
    prefix: &str,
    id: &str,
    sample: Option<u64>,
    bodies: files::Bodies<'_>,
    keys: &reading::Keys<'_>,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    // First, so that it is said of a run that is refused below, too.
    if let Some(writer) = writer_of(store, prefix, id).await {
        println!("{id}: {writer}");
    }
    let verified = async {
        let run = load_in(store, prefix, id, lanes).await?;
        let (_, source_prefix) = crate::parse_bucket(text(&run.complete, "source")?)?;
        let reading = Reading::of_run(keys, source_prefix, &run.apps, lanes.scratch()).await?;
        verify_read(
            &reading,
            store,
            prefix,
            id,
            run,
            sample,
            bodies,
            Check::Verify,
            lanes,
        )
        .await
    }
    .await
    // Nothing is known of the run then, good or bad.
    .map_err(|e| match e.downcast_ref() {
        Some(history::Error::NeedsKey { .. }) => {
            NoVerdict(format!("{e}; give that key's file with --secrets-key")).into()
        }
        _ => e,
    });
    if let Err(refused) = &verified
        && !refused.is::<NoVerdict>()
        && !bucket_failed(refused)
        && let Err(e) = report_refusal(store, prefix, id, sample, refused).await
    {
        eprintln!("warning: writing the refusal to the run's report: {e:#}; an earlier one stands");
    }
    verified.map(drop)
}
/// [`written_by`] of a run whose `complete` is as its `root` says, whatever else
/// is wrong with it. `None`: it has none that can be believed.
async fn writer_of(store: &Store, prefix: &str, id: &str) -> Option<String> {
    safe_id(id).ok()?;
    let run = key(prefix, &format!("runs/{id}"));
    let root = read(store, &key(&run, "root"), META_MAX).await.ok()?;
    let root: Value = serde_json::from_slice(&root).ok()?;
    let hash = text(&root, "sha256").ok()?;
    let complete = checked_json(store, &key(&run, "complete"), hash).await;
    Some(written_by(&complete.ok()?))
}

/// Whether a verification ended on its way to the archive and not on what
/// the archive holds: it says nothing of the run, whose report stands.
fn bucket_failed(e: &anyhow::Error) -> bool {
    use object_store::Error as E;
    e.chain().any(|cause| {
        cause.is::<tokio::time::error::Elapsed>()
            || cause.is::<std::io::Error>()
            || matches!(
                cause.downcast_ref(),
                Some(history::Error::Bucket(_) | history::Error::Io(_))
            )
            || cause
                .downcast_ref::<E>()
                .is_some_and(|e| !matches!(e, E::NotFound { .. }))
    })
}

/// Writes that a run was refused over its last report: an earlier "verified"
/// is not true of it any more. Only for a run that is there.
async fn report_refusal(
    store: &Store,
    prefix: &str,
    id: &str,
    sample: Option<u64>,
    refused: &anyhow::Error,
) -> anyhow::Result<()> {
    safe_id(id)?;
    let run = key(prefix, &format!("runs/{id}"));
    let report = key(&run, "verified");
    if optional(store, &key(&run, "root")).await?.is_none()
        && optional(store, &report).await?.is_none()
    {
        return Ok(());
    }
    let report_body = json!({"refused":format!("{refused:#}"),"sample":sample,"at_ms":now_ms()?});
    json_put(store, &report, &report_body, true).await.map(drop)
}
/// A verification that found nothing wrong with the run, and could not look at
/// all of it: the report of an earlier one stands.
#[derive(Debug)]
struct NoVerdict(String);
impl std::fmt::Display for NoVerdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no verdict: {}", self.0)
    }
}
impl std::error::Error for NoVerdict {}

/// The exit code for the error of a [`run`]: 2 for a verification without a
/// verdict, as `cluster verify` has it, and 1 for any other.
#[must_use]
pub fn exit_code(error: &anyhow::Error) -> i32 {
    if error.is::<NoVerdict>() { 2 } else { 1 }
}

/// Replays one actor of a run, and checks every object the run holds of it.
async fn verify_actor(
    reading: &Reading,
    store: &Store,
    prefix: &str,
    actor: &Value,
) -> anyhow::Result<()> {
    replay(reading, store, prefix, actor).await?;
    verify_ranges(reading, store, prefix, actor).await?;
    let of = text(actor, "prefix")?;
    // `all` also promises retained history, not only the head's plan.
    for (tail, object) in actor["objects"].as_object().context("missing objects")? {
        let bytes = reading.ltx(store, prefix, of, tail, object).await?;
        wasmkeep_storage::ltx::visit(&bytes, |_| Ok::<_, ()>(()), |_, _| Ok(()))
            .map_err(|e| anyhow::anyhow!("invalid archived LTX: {e:?}"))?;
    }
    Ok(())
}
/// [`verify_actor`] beside others, its objects read ahead. Returns how many
/// of them are sealed. Those are opened, unless `reading` has no key for
/// them: then only the digests of the actor are checked.
async fn verify_actor_in(
    reading: &Reading,
    lanes: &Lanes,
    store: &Store,
    prefix: &str,
    actor: &Value,
) -> anyhow::Result<u64> {
    let objects = actor["objects"].as_object().context("missing objects")?;
    let _room = lanes
        .room(lanes::archived_bytes(
            actor,
            objects.keys().map(String::as_str),
        ))
        .await?;
    let (near, mut database) = lanes::Near::of(lanes, store, prefix, objects.values()).await?;
    let of = text(actor, "prefix")?;
    let sealed = reading.sealed(&near, prefix, of, objects).await?;
    if sealed > 0 && reading.is_closed(of)? {
        return reading::verify_digests(&near, prefix, actor).await;
    }
    if sealed > 0 && database < u64::MAX {
        // What a sealed object replays to is in its header, once opened.
        for (tail, object) in objects {
            let ltx = reading.ltx(&near, prefix, of, tail, object).await?;
            let header = ltx.get(..wasmkeep_storage::ltx::HEADER_SIZE);
            if let Some(Ok(header)) = header.map(wasmkeep_storage::ltx::Header::decode) {
                let size = u64::from(header.commit) * u64::from(header.page_size);
                database = database.max(size);
            }
        }
    }
    // A replay copies the plan beside its database; the ranges keep a second
    // database where a snapshot meets the segments below it.
    let plan = array(actor, "plan")?.iter().filter_map(Value::as_str);
    let copies = lanes::archived_bytes(actor, plan);
    let _databases = lanes
        .databases(database.saturating_mul(2).saturating_add(copies))
        .await?;
    verify_actor(reading, &near, prefix, actor).await?;
    Ok(sealed)
}

/// What the last line says of the encrypted history of a run, if it has any.
fn sealed_note(sealed: u64, unopened: u64) -> String {
    if unopened > 0 {
        format!(
            "; {unopened} encrypted actors checked by digest only: their {sealed} encrypted \
             objects are the ones that were archived, and were NOT opened or replayed"
        )
    } else if sealed > 0 {
        format!("; {sealed} encrypted objects opened")
    } else {
        String::new()
    }
}

/// What the last line says of a run's files, if it has any.
fn file_note(files: &files::Checked, verifying: bool) -> String {
    let &files::Checked { files, read, .. } = files;
    if files == 0 {
        String::new()
    } else if verifying && read == files {
        format!("; content of {files} files checked")
    } else if verifying && read > 0 {
        format!("; content of {read}/{files} files checked, the others by size only")
    } else if verifying {
        format!("; {files} files checked by size only, their content NOT read")
    } else {
        format!("; {files} files are there, each one's content is checked as it is copied")
    }
}

enum Check {
    Restore { partial: bool },
    Verify,
    Schedule,
}

/// Verifies a loaded run, and gives it back.
#[allow(clippy::too_many_arguments)]
async fn verify_read(
    reading: &Reading,
    store: &Store,
    prefix: &str,
    id: &str,
    mut run: Run,
    sample: Option<u64>,
    bodies: files::Bodies<'_>,
    check: Check,
    lanes: &Lanes,
) -> anyhow::Result<Run> {
    let partial = matches!(check, Check::Restore { partial: true });
    let record = !matches!(check, Check::Restore { .. });
    let scheduled = matches!(check, Check::Schedule);
    ensure!(
        partial || array(&run.complete, "failed")?.is_empty(),
        "partial run: verification refuses failed actors"
    );
    let (_, source_prefix) = crate::parse_bucket(text(&run.complete, "source")?)?;
    let mut covered = BTreeSet::new();
    let mut objects = 0;
    let mut files = files::Checked::default();
    for app in &run.apps {
        let app_name = text(app, "app")?;
        crate::parse_app(app_name).map_err(anyhow::Error::msg)?;
        let actor_prefix = format!(
            "{}/",
            key(source_prefix, &format!("state/{app_name}/actors"))
        );
        let mut members = BTreeMap::new();
        let mut under = BTreeSet::new();
        let mut wanted = (bodies == files::Bodies::Restore(app_name)).then(BTreeSet::new);
        for path in &run.actors {
            let actor = disk_actor(path)?;
            let address = text(&actor, "prefix")?;
            if address.starts_with(&actor_prefix) {
                ensure!(
                    covered.insert(address.to_owned()),
                    "actor belongs to duplicate app records"
                );
                if let Some(names) = &mut wanted
                    && let Some(namespace) = actor["blob_namespace"].as_str()
                {
                    names.insert(namespace.to_owned());
                }
                members.insert(address.to_owned(), actor["status"].clone());
                under.append(&mut reading::sealed_under(&actor)?);
                objects += actor["objects"].as_object().map_or(0, |o| o.len() as u64);
            }
        }
        ensure!(json!(members) == app["members"], "app membership mismatch");
        ensure!(
            members.len() as u64 == number(app, "actors")?,
            "app actor count mismatch"
        );
        reading.has_keys(app, &under).await?;
        verify_app(store, prefix, source_prefix, app, lanes).await?;
        let (checked, needs) =
            files::verify(store, prefix, app, bodies, reading, wanted.as_ref(), lanes).await?;
        if wanted.is_some() {
            run.files = needs;
        }
        if record {
            // A restore opens those it writes, and needs the keys of no other.
            reading.has_file_keys(app, &checked.under).await?;
        }
        if files.unknown.is_none() {
            files.unknown = checked.unknown.map(|rel| format!("{rel} of {app_name}"));
        }
        files.opened += checked.opened;
        files.files += checked.files;
        files.read += checked.read;
    }
    ensure!(
        covered.len() == run.actors.len(),
        "manifest actors lack app records"
    );
    // Random sample by fresh entropy, independent of manifest ordering.
    let nonce = lanes.tempdir()?;
    let mut actors: Vec<_> = run.actors.iter().collect();
    actors.sort_by_key(|a| digest(format!("{}{}", nonce.path().display(), a.display()).as_bytes()));
    let selected = sample.map_or(actors.len(), |n| {
        usize::try_from(n).unwrap_or(usize::MAX).min(actors.len())
    });
    // How many objects a sample has is not known before it is read.
    let objects = if sample.is_none() { objects } else { 0 };
    lanes.step("verifying the backup's actors", selected as u64, objects);
    let count = std::sync::atomic::AtomicUsize::new(0);
    // Encrypted objects, and actors of which nothing was opened.
    let (sealed, unopened) = (
        std::sync::atomic::AtomicU64::new(0),
        std::sync::atomic::AtomicU64::new(0),
    );
    lanes
        .each(actors.into_iter().take(selected), |actor| {
            let (count, sealed, unopened) = (&count, &sealed, &unopened);
            async move {
                let (actor, _held) = lanes.actor(actor).await?;
                if partial && actor["status"] == "failed" {
                    lanes.did(1, 0);
                    return Ok(());
                }
                let of_it = verify_actor_in(reading, lanes, store, prefix, &actor).await?;
                sealed.fetch_add(of_it, std::sync::atomic::Ordering::Relaxed);
                if of_it > 0 && reading.is_closed(text(&actor, "prefix")?)? {
                    unopened.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                } else {
                    if !scheduled {
                        show_ranges(&actor)?;
                    }
                    count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                lanes.did(
                    1,
                    actor["objects"].as_object().map_or(0, |o| o.len() as u64),
                );
                Ok(())
            }
        })
        .await?;
    let count = count.into_inner();
    let (sealed, unopened) = (sealed.into_inner(), unopened.into_inner());
    if bodies == files::Bodies::Deep
        && let Some(why) = reading.why_closed()
    {
        return Err(NoVerdict(format!(
            "cannot open this backup. {why}. Give its key with --secrets-key"
        ))
        .into());
    }
    if record && let Some(file) = &files.unknown {
        let why = format!(
            "the file {file} begins as an encrypted one does, and this backup does not say whether \
             that app was encrypted, nor hold its data keys: the file was NOT opened"
        );
        if bodies == files::Bodies::Deep {
            return Err(NoVerdict(format!("{why}. Make a new backup, and verify that one")).into());
        }
        eprintln!("Warning: {why}");
    }
    // An app may have files alone: no actor of it says then that nothing was opened.
    let closed = unopened > 0 || record && reading.why_closed().is_some();
    let no_verdict = closed && !reading.digests_asked();
    if scheduled {
        ensure!(
            sample.is_none()
                && count == run.actors.len()
                && unopened == 0
                && files.read == files.files,
            "incomplete verification"
        );
    }
    if record && !no_verdict {
        let mut report = json!({"checked":count,"digests_only":unopened,"total":run.actors.len(),"sample":sample,"at_ms":now_ms()?,
            "files":files.files,"file_bodies":files.read});
        if bodies == files::Bodies::Deep {
            report["sealed_files_opened"] = json!(files.opened);
        }
        if closed {
            report["verdict"] = json!("digests only");
        }
        let path = key(prefix, &format!("runs/{id}/verified"));
        let hash = json_put(store, &path, &report, true).await?;
        if scheduled {
            checked_json(store, &path, &hash)
                .await
                .context("verification report did not match")?;
        }
    }
    if !scheduled {
        println!(
            "{} {count}/{} actors in {id}{}{}{}",
            if unopened > 0 { "Checked" } else { "Verified" },
            run.actors.len(),
            if sample.is_some() {
                " (sample only)"
            } else {
                ""
            },
            sealed_note(sealed, unopened),
            file_note(&files, record)
        );
    }
    if record
        && !scheduled
        && let Some(count) = standing::count(&run)?.filter(|n| *n > 0)
    {
        println!(
            "{count} of the actors in {id} are provisional: a restore of it asks for \
             --accept-provisional."
        );
        for app in &run.apps {
            if let Some(why) = standing::by_the_listing(&run.complete, app)? {
                println!("All those of {}: {why}.", text(app, "app")?);
            }
        }
    }
    if record
        && !scheduled
        && let Some(count) = run.complete[standing::BEHIND].as_u64().filter(|n| *n > 0)
    {
        println!(
            "{count} of the actors in {id} may lack their last writes, which only a witness had \
             when the run was made."
        );
    }
    if bodies == files::Bodies::Deep && !scheduled {
        let noun = if files.opened == 1 { "file" } else { "files" };
        println!("Opened {} sealed {noun}.", files.opened);
    }
    if no_verdict {
        return Err(NoVerdict(format!(
            "{unopened} actors are encrypted, and were not opened: {}. Give that key's file with \
             --secrets-key, or accept a check of the digests with --digests-only",
            reading.why_closed().unwrap_or("no secrets key was given")
        ))
        .into());
    }
    Ok(run)
}
fn now_ms() -> anyhow::Result<u128> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis())
}
async fn save_blob(
    dest: &Store,
    dp: &str,
    source_key: &str,
    bytes: Vec<u8>,
    meta: Option<&ObjectMeta>,
    cache: Option<&std::path::Path>,
) -> anyhow::Result<Value> {
    let hash = digest(&bytes);
    let entry = json!({"key":source_key,"sha256":hash,"size":bytes.len(),"etag":meta.and_then(|m|m.e_tag.as_deref()),"version":meta.and_then(|m|m.version.as_deref())});
    if let Some(dir) = cache {
        crate::private_dir_all(dir)?;
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        std::io::Write::write_all(&mut file, &bytes)?;
        file.as_file().sync_all()?;
        match file.persist_noclobber(dir.join(&hash)) {
            Ok(_) => {}
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.error.into()),
        }
    }
    put(dest, &key(dp, &format!("data/{hash}")), bytes, false).await?;
    Ok(entry)
}
/// How many times one actor is listed, planned and read before the run
/// gives it up (ADR 0033, section 1).
const ATTEMPTS: usize = 8;
/// Of `gone`, keys listed earlier and absent from `listing` now, those
/// collection could have deleted: below a listed snapshot whose segment is
/// listed too, by the shared rule (`collectable`, which the idle pass's
/// `idle_collectable` applies as well), and last modified (as first
/// listed) at least `retention` before `now`, as collection deletes
/// nothing younger than the window. The tool does not see the ownership
/// record: a collection by any generation is judged the same way.
fn collected_by_rule<'k>(
    listing: &Listing,
    gone: impl IntoIterator<Item = (&'k String, &'k chrono::DateTime<chrono::Utc>)>,
    retention: std::time::Duration,
    now: chrono::DateTime<chrono::Utc>,
) -> BTreeSet<String> {
    use wasmkeep_cluster::replication::collectable;
    let old: Vec<&String> = gone
        .into_iter()
        .filter(|(_, modified)| {
            chrono::Duration::from_std(retention)
                .ok()
                .and_then(|w| modified.checked_add_signed(w))
                .is_some_and(|due| due <= now)
        })
        .map(|(k, _)| k)
        .collect();
    let mut with = listing.clone();
    let parsed = Listing::from_keys(old.iter().map(|k| k.as_str()));
    with.segments.extend(parsed.segments);
    with.snapshots.extend(parsed.snapshots);
    let rule: BTreeSet<String> = listing
        .snapshots
        .iter()
        .filter(|s| listing.segments.iter().any(|seg| seg.id == **s))
        .flat_map(|s| collectable(&with, s.generation, *s))
        .collect();
    old.into_iter()
        .filter(|k| rule.contains(*k))
        .cloned()
        .collect()
}
fn same(meta: &ObjectMeta, old: &Value) -> bool {
    meta.e_tag.is_some()
        && old["size"].as_u64() == Some(meta.size)
        && old["etag"].as_str() == meta.e_tag.as_deref()
        && old["version"].as_str() == meta.version.as_deref()
}
/// The largest object that an entry of an earlier run has.
fn largest_of(entry: Option<&Value>) -> u64 {
    let objects = entry.and_then(|entry| entry["objects"].as_object());
    let sizes = objects.into_iter().flat_map(|o| o.values());
    let sizes = sizes.filter_map(|object| object["size"].as_u64());
    sizes.max().unwrap_or(0)
}

/// What came of one actor in a [`Round`] of a run.
enum Took {
    /// Its entry, or why it has none.
    Entry(anyhow::Result<Value>),
    /// The run before has it as it is listed now, if its ownership record still has this ETag.
    Later(String),
}

/// How often the actors of an app are gone through.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Round {
    /// As the app's listing has them.
    Listed,
    /// Those of [`Took::Later`].
    Untouched,
    /// Those that were provisional.
    Again,
}

/// What is left for the rounds after the first: kept on disk, but for the names.
struct Looks {
    dir: tempfile::TempDir,
    /// By the actor's prefix, the ETag that its record had.
    untouched: Vec<(String, String)>,
    again: Vec<(String, PathBuf)>,
}

/// An actor to take: its prefix, what the app's listing has of it, an entry that an earlier
/// look left, and whether that entry stands as it is.
type Next = (String, BTreeMap<String, ObjectMeta>, Option<PathBuf>, bool);

impl Looks {
    fn new(lanes: &Lanes) -> anyhow::Result<Self> {
        Ok(Self {
            dir: lanes.tempdir()?,
            untouched: Vec::new(),
            again: Vec::new(),
        })
    }

    /// Keeps `actor`, provisional, for the last round.
    fn again(&mut self, prefix: String, actor: &Value) -> anyhow::Result<()> {
        let path = self
            .dir
            .path()
            .join(format!("{:08}.json", self.again.len()));
        std::fs::write(&path, encode_bounded(actor, ACTOR_MAX)?)?;
        self.again.push((prefix, path));
        Ok(())
    }

    /// The actors of `round`, of the app whose histories are under `prefix`; `old`: the
    /// entries of the run before.
    async fn round<'a>(
        &mut self,
        round: Round,
        source: &'a Store,
        prefix: &str,
        old: &'a BTreeMap<String, &'a PathBuf>,
    ) -> anyhow::Result<futures_util::stream::BoxStream<'a, anyhow::Result<Next>>> {
        let before = |actor: &str| old.get(actor).map(|path| path.to_path_buf());
        let next: Vec<anyhow::Result<Next>> = match round {
            Round::Listed => {
                let groups = actor_groups(source, prefix);
                let groups = groups.map_ok(move |(actor, group)| {
                    let from = before(&actor);
                    (actor, group, from, false)
                });
                return Ok(groups.boxed());
            }
            Round::Untouched if self.untouched.is_empty() => Vec::new(),
            Round::Untouched => {
                let state = prefix.strip_suffix("actors/");
                let owners = format!("{}owners/", state.context("invalid actors prefix")?);
                let owners = list_bounded(source, &owners).await?;
                let untouched = std::mem::take(&mut self.untouched).into_iter();
                let judged = untouched.map(|(actor, etag)| {
                    let tail = actor.strip_prefix(prefix).unwrap_or(&actor);
                    let record = owners.get(tail.trim_end_matches('/'));
                    let same = record.is_some_and(|r| r.e_tag.as_deref() == Some(&etag));
                    let from = before(&actor);
                    Ok((actor, BTreeMap::new(), from, same))
                });
                judged.collect()
            }
            Round::Again => {
                let again = std::mem::take(&mut self.again).into_iter();
                let again =
                    again.map(|(actor, path)| Ok((actor, BTreeMap::new(), Some(path), false)));
                again.collect()
            }
        };
        Ok(futures_util::stream::iter(next).boxed())
    }
}

struct Copier<'a> {
    source: &'a Store,
    dest: &'a Store,
    dp: &'a str,
    cache: Option<&'a std::path::Path>,
    /// Opens the history of the apps copied.
    reading: &'a Reading,
    all: bool,
    /// The cluster's history retention window (`--history-retention-secs`).
    retention: std::time::Duration,
}
impl Copier<'_> {
    /// Counts the objects that `previous`, the entry of the run before, has of the actor
    /// under `prefix`, of which `listed` is what the bucket has.
    async fn reuse(
        &self,
        prefix: &str,
        previous: &Value,
        listed: &BTreeMap<String, ObjectMeta>,
    ) -> anyhow::Result<()> {
        let objects = previous["objects"].as_object().context("missing objects")?;
        let reused = objects.iter().map(|(name, object)| {
            let live = listed.get(name).is_some_and(|m| same(m, object));
            (name, object, live)
        });
        self.reading.account(&Address::of(prefix)?, reused).await
    }

    async fn actor(
        &self,
        prefix: &str,
        // By the app's listing. Not used in an app that goes by its records, whose listing
        // is made between two reads of the record.
        initial: BTreeMap<String, ObjectMeta>,
        previous: Option<&Value>,
        gate: &Gate,
    ) -> anyhow::Result<Value> {
        // ADR 0054: an ended actor's last two objects (a delete's reset and
        // the snapshot at it), or nothing, may go during the run with its
        // record. Its history found empty on a later listing is a removal,
        // not a failure: the actor is left out of the run, as one removed
        // before its listing would be.
        let ended_shape = |objects: &BTreeMap<String, ObjectMeta>| {
            let listing = Listing::from_keys(objects.keys().map(String::as_str));
            objects.len() <= 2
                && objects.len() == listing.segments.len() + listing.snapshots.len()
                && listing.segments.len() <= 1
                && listing.snapshots.len() <= 1
                && listing
                    .segments
                    .iter()
                    .all(|s| listing.snapshots.iter().all(|p| *p == s.id))
        };
        let owner = standing::owner_of(prefix)?;
        let may_go = ended_shape(&initial);
        let mut listed = gate.is_shut().then_some(initial);
        let mut reason = String::new();
        // Every key any attempt listed, with its last-modified time as
        // first listed.
        let mut expected: BTreeMap<String, chrono::DateTime<chrono::Utc>> = BTreeMap::new();
        let mut validated = serde_json::Map::new();
        for attempt in 0..ATTEMPTS {
            let first = listed.is_some() && attempt == 0;
            let looked = match listed.take() {
                Some(objects) => Looked::by_listing(objects),
                None => {
                    let list = || list_bounded(self.source, prefix);
                    look(self.source, &owner, gate, list).await?
                }
            };
            if !first && may_go && looked.may_be_removed() && looked.listed().next().is_none() {
                return Ok(json!({"prefix": prefix, "removed": true}));
            }
            validated.retain(|k, entry| looked.meta(k).is_none_or(|meta| same(meta, entry)));
            for (name, meta) in looked.listed() {
                expected.entry(name.clone()).or_insert(meta.last_modified);
            }
            let mut observed_bytes = 0;
            for name in expected.keys() {
                charge(
                    &mut observed_bytes,
                    name.len() as u64 + 256,
                    ACTOR_MAX,
                    "actor observations memory",
                )?;
            }
            let bytes = looked
                .listed()
                .map(|(_, m)| m.size)
                .fold(0u64, u64::saturating_add);
            let deadline = std::time::Duration::from_secs(
                30u64
                    .saturating_add(bytes.div_ceil(1 << 20))
                    .saturating_add((looked.listed().count() as u64).div_ceil(8)),
            );
            match tokio::time::timeout(
                deadline,
                self.attempt(prefix, &looked, previous, &mut validated),
            )
            .await
            .context("backup actor copy deadline exceeded")?
            {
                Ok(mut actor) => {
                    let copied = actor["objects"].as_object().context("missing objects")?;
                    let mut gaps: Vec<_> = if self.all {
                        expected
                            .keys()
                            .filter(|k| !copied.contains_key(*k))
                            .cloned()
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let mut collected = Vec::new();
                    if !gaps.is_empty() {
                        // Listed, then gone before its read: list again. A
                        // key gone from below a listed snapshot and its
                        // segment, by the collection rule (ADR 0012; ADR
                        // 0042's idle pass applies the same), and older
                        // than the retention window, is what a collection
                        // leaves, as if it had run before the listing: not
                        // a gap. Anything else is one.
                        let now = list_bounded(self.source, prefix).await?;
                        let listing = Listing::from_keys(now.keys().map(String::as_str));
                        let by_rule = collected_by_rule(
                            &listing,
                            gaps.iter()
                                .filter(|k| !now.contains_key(*k))
                                .filter_map(|k| expected.get_key_value(k)),
                            self.retention,
                            chrono::Utc::now(),
                        );
                        (collected, gaps) = gaps.into_iter().partition(|k| by_rule.contains(k));
                        // A gap left while the actor changed, or a read
                        // that missed a key still listed: list, plan and
                        // read again, within the attempts. Then the gaps
                        // stand.
                        if !gaps.is_empty()
                            && attempt + 1 < ATTEMPTS
                            && (gaps.iter().any(|k| now.contains_key(k))
                                || now.len() != looked.listed().count()
                                || !now.keys().all(|k| looked.meta(k).is_some()))
                        {
                            reason = format!("retained history gone while read: {gaps:?}");
                            listed = gate.is_shut().then_some(now);
                            continue;
                        }
                    }
                    actor["gaps"] = json!(gaps);
                    actor["collected"] = json!(collected);
                    return Ok(actor);
                }
                Err(e)
                    if matches!(
                        e.downcast_ref::<history::Error>(),
                        Some(history::Error::Missing(_) | history::Error::Stale(_))
                    ) =>
                {
                    reason = e.to_string()
                }
                Err(e)
                    if e.downcast_ref::<wasmkeep_cluster::replication::PlanError>()
                        .is_some() =>
                {
                    reason = e.to_string()
                }
                Err(e) => return Err(e),
            }
        }
        bail!(
            "{reason}; collected faster than read: raise --history-retention-secs ({ATTEMPTS} attempts)"
        )
    }
    async fn cached_replay(
        &self,
        prefix: &str,
        previous: Option<&Value>,
        plan: &wasmkeep_cluster::replication::Plan,
        listing: &Listing,
        objects: &serde_json::Map<String, Value>,
        output: &std::path::Path,
    ) -> anyhow::Result<Option<history::Export>> {
        use wasmkeep_storage::{readonly, wal};
        let Some((cache, previous)) = self.cache.zip(previous) else {
            return Ok(None);
        };
        let position = wasmkeep_cluster::replication::SegmentId {
            generation: number(previous, "generation")?,
            txid: number(previous, "txid")?,
        };
        let offset = if plan.snapshot == Some(position) {
            0
        } else if let Some(index) = plan.segments.iter().position(|id| *id == position) {
            index + 1
        } else {
            return Ok(None);
        };
        // A cache cannot prove a newly introduced snapshot behind its head.
        // Reuse only the previously verified base, or compare a snapshot at
        // the cached position directly with that position's checksum.
        if let Some(snapshot) = plan.snapshot {
            let name = wasmkeep_cluster::replication::snapshot_key(snapshot);
            let entry = objects.get(&name).context("snapshot omitted")?;
            if snapshot == position {
                let bytes = blob(self.dest, self.dp, entry).await?;
                let (_, trailer) =
                    wasmkeep_storage::ltx::visit(&bytes, |_| Ok::<_, ()>(()), |_, _| Ok(()))
                        .map_err(|e| anyhow::anyhow!("invalid cached-boundary snapshot: {e:?}"))?;
                ensure!(
                    trailer.post_apply_checksum == number(previous, "checksum")?,
                    "new snapshot differs from cached checksum at its position"
                );
            } else if previous["objects"][&name]["sha256"] != entry["sha256"] {
                return Ok(None);
            }
        }
        let cached = reading::replayed(cache, prefix);
        if !cached.is_file() || std::fs::metadata(&cached)?.len() > MAX {
            return Ok(None);
        }
        std::fs::copy(cached, output)?;
        let mut restorer = match wal::Restorer::resume(output, MAX, number(previous, "checksum")?) {
            Ok(restorer) => restorer,
            Err(_) => {
                std::fs::remove_file(output)?;
                return Ok(None);
            }
        };
        let mut stamp = previous["timestamp_ms"]
            .as_i64()
            .context("invalid cached timestamp")?;
        for id in &plan.segments[offset..] {
            let segment = listing
                .segments
                .iter()
                .find(|s| s.id == *id)
                .context("cached chain missing link")?;
            let name = wasmkeep_cluster::replication::segment_key(segment);
            let entry = objects.get(&name).context("cached chain object omitted")?;
            let bytes = blob(self.dest, self.dp, entry).await?;
            let header = wasmkeep_storage::ltx::Header::decode(
                bytes
                    .get(..wasmkeep_storage::ltx::HEADER_SIZE)
                    .context("short cached segment")?,
            )?;
            ensure!(
                header.min_txid == id.txid && header.max_txid == id.txid && !header.no_checksum(),
                "cached segment position mismatch"
            );
            stamp = header.timestamp_ms;
            restorer.apply(&bytes)?;
        }
        let checksum = restorer.finish()?.value();
        // Independent full-file checksum, just as a fresh replay requires.
        wal::Restorer::resume(output, MAX, checksum)?.finish()?;
        let verification = readonly::verify(output)?;
        Ok(Some(history::Export {
            position: plan.head(),
            listed_head: plan.head(),
            timestamp_ms: stamp,
            owner_generation: None,
            standing: history::standing::Standing::ByListing,
            left_out: 0,
            raw_checksum: checksum,
            objects: plan.segments.len() - offset,
            attempts: 1,
            bytes: std::fs::metadata(output)?.len(),
            verification,
            owner_recorded: None,
        }))
    }

    async fn attempt(
        &self,
        prefix: &str,
        looked: &Looked,
        previous: Option<&Value>,
        validated: &mut serde_json::Map<String, Value>,
    ) -> anyhow::Result<Value> {
        let listing = Listing::from_keys(looked.objects.keys().map(String::as_str));
        let plan = plan_restore(&listing)?;
        ensure!(plan.head().txid > 0, "actor has no retained history");
        let at = Address::of(prefix)?;
        let opener = self.reading.opener(&at)?;
        // An app that is encrypted leaves nothing plain in the cache: no
        // database, and none of the plain objects it may still have.
        let sealed_app = opener.look().await?;
        if let Some(cache) = self.cache.filter(|_| sealed_app) {
            match std::fs::remove_file(reading::replayed(cache, prefix)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        let keys = history::copy_keys(&listing, &plan)?;
        let old = previous.and_then(|p| p["objects"].as_object());
        let unchanged = previous.is_some_and(|p| {
            // A run before files recorded no namespace: read it again.
            p.get("blob_namespace").is_some()
                && p["generation"].as_u64() == Some(plan.head().generation)
                && p["txid"].as_u64() == Some(plan.head().txid)
        }) && keys.iter().all(|k| {
            looked
                .meta(k)
                .zip(old.and_then(|o| o.get(k)))
                .is_some_and(|(m, o)| same(m, o))
        });
        if unchanged
            && validated.is_empty()
            && (!self.all
                || looked
                    .listed()
                    .all(|(k, m)| old.and_then(|o| o.get(k)).is_some_and(|o| same(m, o))))
        {
            let reused = old.into_iter().flatten().map(|(k, o)| {
                let live = looked.meta(k).is_some_and(|m| same(m, o));
                (k, o, live)
            });
            self.reading.account(&at, reused).await?;
            let mut actor = previous.context("previous entry")?.clone();
            if standing::mark(&mut actor, looked)? {
                let ranges = json!(recoverable_ranges(&actor)?);
                let other = actor["ranges"] != ranges;
                actor["ranges"] = ranges;
                if other && self.all {
                    verify_ranges(self.reading, self.dest, self.dp, &actor).await?;
                }
            }
            return Ok(actor);
        }
        let mut copied = if self.all {
            old.cloned().unwrap_or_default()
        } else {
            serde_json::Map::new()
        };
        // A disappeared key keeps its validated reference; a key observed with
        // a new identity must never inherit the earlier bytes, even if GET fails.
        validated.retain(|k, entry| looked.meta(k).is_none_or(|meta| same(meta, entry)));
        copied.extend(validated.clone());
        let mut wanted = keys.clone();
        if self.all {
            for (k, _) in looked.listed() {
                if !wanted.contains(k) {
                    wanted.push(k.clone());
                }
            }
        }
        for k in &wanted {
            let meta = looked.meta(k).context("plan key missing from listing")?;
            if let Some(entry) = validated
                .get(k)
                .or_else(|| old.and_then(|o| o.get(k)))
                .filter(|o| same(meta, o))
            {
                copied.insert(k.clone(), entry.clone());
                continue;
            }
            let stored =
                match history::read_stored(self.source, opener, at.object(k), meta, OBJECT_MAX)
                    .await
                {
                    Ok(stored) => stored,
                    Err(history::Error::Missing(_)) if !keys.contains(k) => continue,
                    Err(e) => return Err(e.into()),
                };
            let header = wasmkeep_storage::ltx::Header::decode(
                stored
                    .ltx
                    .get(..wasmkeep_storage::ltx::HEADER_SIZE)
                    .context("short LTX")?,
            )?;
            wasmkeep_storage::ltx::visit(&stored.ltx, |_| Ok::<_, ()>(()), |_, _| Ok(()))
                .map_err(|e| anyhow::anyhow!("invalid LTX: {e:?}"))?;
            // Asked again: the app may have been encrypted since.
            let plain_too = !opener.look().await?;
            let cache = self.cache.filter(|_| plain_too || stored.is_sealed());
            let object = stored.into_object().to_vec();
            let form = wasmkeep_server::sealed::peek(&object)?;
            let name = format!("{prefix}{k}");
            let mut entry = save_blob(self.dest, self.dp, &name, object, Some(meta), cache).await?;
            reading::say_form(&mut entry, form);
            entry["timestamp_ms"] = json!(header.timestamp_ms);
            validated.insert(k.clone(), entry.clone());
            copied.insert(k.clone(), entry);
        }
        let reused = copied.iter().filter(|(k, _)| !validated.contains_key(*k));
        let reused = reused.map(|(k, o)| (k, o, looked.meta(k).is_some_and(|m| same(m, o))));
        self.reading.account(&at, reused).await?;
        check_boundary(self.reading, self.dest, self.dp, prefix, &keys, &copied).await?;
        let tmp = self.reading.tempdir()?;
        let output = tmp.path().join("actor.db");
        let replayed = if sealed_app {
            None
        } else {
            self.cached_replay(prefix, previous, &plan, &listing, &copied, &output)
                .await?
        };
        let result = if let Some(result) = replayed {
            result
        } else {
            let local: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
                tmp.path(),
            )?);
            for k in &keys {
                let entry = copied.get(k).context("missing copied plan object")?;
                let hash = text(entry, "sha256")?;
                let cached = self
                    .cache
                    .and_then(|dir| std::fs::read(dir.join(hash)).ok())
                    .filter(|b| digest(b) == hash);
                let bytes = match cached {
                    Some(bytes) => bytes,
                    None => blob(self.dest, self.dp, entry).await?,
                };
                let ltx = self.reading.open(prefix, k, entry, bytes).await?;
                put(&local, k, ltx, false).await?;
            }
            history::replay(&local, "", &output, MAX).await?
        };
        ensure!(result.position == plan.head(), "copied plan changed head");
        let (alarm, alarm_indexed) =
            wasmkeep_storage::readonly::backup_alarm(&tmp.path().join("actor.db"))?;
        let cache = match self.cache {
            Some(cache) if !opener.look().await? => Some(cache),
            _ => None,
        };
        if let Some(cache) = cache {
            let target = reading::replayed(cache, prefix);
            let mut staged = tempfile::NamedTempFile::new_in(cache)?;
            std::io::copy(
                &mut std::fs::File::open(tmp.path().join("actor.db"))?,
                &mut staged,
            )?;
            staged.as_file().sync_all()?;
            staged.persist(target).map_err(|e| e.error)?;
        }
        let blob_namespace = files::actor_namespace(
            prefix,
            &tmp.path().join("actor.db"),
            result.verification.replaced.as_deref(),
        )?;
        let mut actor = json!({"prefix":prefix,"blob_namespace":blob_namespace,"generation":result.position.generation,"txid":result.position.txid,"checksum":result.raw_checksum,"timestamp_ms":result.timestamp_ms,"replayed_objects":result.objects,"plan":keys,"objects":copied,"replacement":result.verification.replaced,"foreign_key_violations":result.verification.foreign_key_violations,"alarm":alarm,"alarm_indexed":alarm_indexed});
        standing::mark(&mut actor, looked)?;
        actor["ranges"] = json!(recoverable_ranges(&actor)?);
        actor["gaps"] = json!([]);
        if self.all {
            verify_ranges(self.reading, self.dest, self.dp, &actor).await?;
        }
        if let Some(cache) = cache {
            let mut sidecar = tempfile::NamedTempFile::new_in(cache)?;
            serde_json::to_writer(&mut sidecar, &actor)?;
            sidecar.as_file().sync_all()?;
            sidecar
                .persist(cache.join(format!("{}.json", digest(prefix.as_bytes()))))
                .map_err(|e| e.error)?;
        }
        Ok(actor)
    }
}
#[cfg(test)]
async fn incarnation(source: &Store, base: &str) -> anyhow::Result<Option<Vec<u8>>> {
    incarnation_for(source, base, None).await
}
/// What tells one life of the app's state from the next: its `recreated` and
/// `restored` markers. Refused while the app is being restored (but for the restore
/// `undo_fence` is of) or is deleted.
///
/// **The order of the four reads matters,** and the two pairs go opposite ways:
/// each marker is read on the side of its mark where a change shows.
///
/// - A restore writes its fence, then `restored`, replaces the state, and removes
///   the fence last. So `restored` is read before the fence: with no fence after
///   it, the state of that marker is whole; and a restore that begins later changes
///   the marker before it touches the state, which the next look finds. Read after
///   the fence, it could be the new marker of a restore that began in between: a
///   backup would list what is not put back yet, and nothing would tell.
/// - A new life writes `recreated` last, once the state is gone, right before the
///   tombstone goes. So the tombstone is read before `recreated`: gone by then, the
///   new marker is there.
async fn incarnation_for(
    source: &Store,
    base: &str,
    undo_fence: Option<&[u8]>,
) -> anyhow::Result<Option<Vec<u8>>> {
    ensure!(
        optional(source, &key(base, "deleted")).await?.is_none(),
        "app is deleted"
    );
    let recreated = optional(source, &key(base, "recreated")).await?;
    let restored = optional(source, &key(base, "restored")).await?;
    ensure!(
        optional(source, &key(base, "restoring")).await?.as_deref() == undo_fence,
        "app is restoring (or undo fence changed)"
    );
    let marker = if recreated.is_none() && restored.is_none() {
        None
    } else {
        Some(encode_bounded(&json!([recreated, restored]), 64 << 10)?)
    };
    ensure!(
        marker.as_ref().is_none_or(|bytes| bytes.len() <= 64 << 10),
        "backup incarnation memory budget exceeded (64 KiB)"
    );
    Ok(marker)
}
fn insert_metadata(
    objects: &mut BTreeMap<String, Value>,
    used: &mut u64,
    name: String,
    value: Value,
) -> anyhow::Result<()> {
    charge(
        used,
        name.len() as u64 + encode_bounded(&value, ACTOR_MAX)?.len() as u64 + 128,
        INDEX_MAX,
        "app metadata memory",
    )?;
    objects.insert(name, value);
    Ok(())
}
async fn app_metadata(
    source: &Store,
    sp: &str,
    dest: &Store,
    dp: &str,
    tenant: &str,
    app: &str,
) -> anyhow::Result<Value> {
    use wasmkeep_server::apps::{Current, Manifest};
    let base = key(sp, &format!("apps/{tenant}/{app}"));
    let mut objects = BTreeMap::new();
    let mut metadata_bytes = 0;
    for family in ["", "secrets/"] {
        let current_key = key(&base, &format!("{family}current"));
        let mut settled = false;
        for _ in 0..8 {
            let current = optional(source, &current_key).await?;
            if let Some(bytes) = &current {
                if family.is_empty() {
                    let c = Current::parse(bytes).context("invalid deploy current")?;
                    ensure!(
                        c.rooted,
                        "legacy app layout must be migrated before online backup"
                    );
                    let mut version = Some(c.version);
                    for _ in 0..6 {
                        let Some(v) = version.take() else {
                            break;
                        };
                        let vp = key(&base, &v);
                        let manifest_key = key(&vp, "manifest");
                        let manifest_bytes = read(source, &manifest_key, META_MAX).await?;
                        let manifest = Manifest::decode(&manifest_bytes)
                            .map_err(|why| anyhow::anyhow!("invalid deploy manifest: {why}"))?;
                        insert_metadata(
                            &mut objects,
                            &mut metadata_bytes,
                            manifest_key.clone(),
                            save_blob(dest, dp, &manifest_key, manifest_bytes, None, None).await?,
                        )?;
                        for (class, hash) in &manifest.classes {
                            let path = key(&vp, &format!("{class}.wasm"));
                            let bytes = read(source, &path, MAX).await?;
                            ensure!(digest(&bytes) == *hash, "component digest mismatch");
                            insert_metadata(
                                &mut objects,
                                &mut metadata_bytes,
                                path.clone(),
                                save_blob(dest, dp, &path, bytes, None, None).await?,
                            )?;
                        }
                        if let Some(hash) = &manifest.front {
                            let path = key(&vp, "_front.wasm");
                            let bytes = read(source, &path, MAX).await?;
                            ensure!(digest(&bytes) == *hash, "front digest mismatch");
                            insert_metadata(
                                &mut objects,
                                &mut metadata_bytes,
                                path.clone(),
                                save_blob(dest, dp, &path, bytes, None, None).await?,
                            )?;
                        }
                        for (class, hash) in &manifest.config {
                            let path = key(&vp, &format!("{class}.config"));
                            let bytes = read(source, &path, META_MAX).await?;
                            ensure!(digest(&bytes) == *hash, "config digest mismatch");
                            insert_metadata(
                                &mut objects,
                                &mut metadata_bytes,
                                path.clone(),
                                save_blob(dest, dp, &path, bytes, None, None).await?,
                            )?;
                        }
                        // The version's assets: its index and every content
                        // it names, never a marker (ADR 0030, section 9).
                        if let Some(hash) = &manifest.assets {
                            let index_key = key(&base, &format!("_assets/index/{hash}"));
                            if !objects.contains_key(&index_key) {
                                let bytes = read(
                                    source,
                                    &index_key,
                                    wasmkeep_server::assets::MAX_INDEX as u64,
                                )
                                .await?;
                                ensure!(digest(&bytes) == *hash, "assets index digest mismatch");
                                let index = wasmkeep_server::assets::Index::parse(&bytes)
                                    .map_err(anyhow::Error::msg)?;
                                insert_metadata(
                                    &mut objects,
                                    &mut metadata_bytes,
                                    index_key.clone(),
                                    save_blob(dest, dp, &index_key, bytes, None, None).await?,
                                )?;
                                for file in index.files.values() {
                                    for content in file.contents() {
                                        let path = key(
                                            &base,
                                            &format!("_assets/content/{}", content.digest),
                                        );
                                        if objects.contains_key(&path) {
                                            continue;
                                        }
                                        let bytes =
                                            read(source, &path, wasmkeep_server::assets::MAX_FILE)
                                                .await?;
                                        ensure!(
                                            digest(&bytes) == content.digest,
                                            "asset digest mismatch"
                                        );
                                        insert_metadata(
                                            &mut objects,
                                            &mut metadata_bytes,
                                            path.clone(),
                                            save_blob(dest, dp, &path, bytes, None, None).await?,
                                        )?;
                                    }
                                }
                            }
                        }
                        version = manifest.previous;
                    }
                } else {
                    let version = std::str::from_utf8(bytes)?.trim();
                    ensure!(
                        version.len() == 16 && version.bytes().all(|b| b.is_ascii_hexdigit()),
                        "invalid secrets current"
                    );
                    let path = key(&base, &format!("secrets/{version}"));
                    let body = read(source, &path, MAX).await?;
                    insert_metadata(
                        &mut objects,
                        &mut metadata_bytes,
                        path.clone(),
                        save_blob(dest, dp, &path, body, None, None).await?,
                    )?;
                }
                insert_metadata(
                    &mut objects,
                    &mut metadata_bytes,
                    current_key.clone(),
                    save_blob(dest, dp, &current_key, bytes.clone(), None, None).await?,
                )?;
            } else if family.is_empty() {
                bail!("app has no deploy current");
            }
            if optional(source, &current_key).await? == current {
                settled = true;
                break;
            }
        }
        ensure!(settled, "deploy/secrets current kept changing");
    }
    Ok(json!({"app":format!("{tenant}/{app}"),"objects":objects.into_values().collect::<Vec<_>>()}))
}
/// Index chunks [`flush_chunk`] named, kept in a scratch directory until the
/// actors are copied, then written several at once: a copy still under way
/// holds its place among the requests, which these would wait for.
struct LateChunks {
    dir: tempfile::TempDir,
    chunks: Vec<(String, u64)>,
}

impl LateChunks {
    /// `None`: each is written as it is named, as `backup create` does.
    fn of(lanes: &Lanes) -> anyhow::Result<Option<Self>> {
        if lanes.width() == 1 {
            return Ok(None);
        }
        let (dir, chunks) = (lanes.tempdir()?, Vec::new());
        Ok(Some(Self { dir, chunks }))
    }

    fn keep(&mut self, path: String, bytes: &[u8]) -> anyhow::Result<()> {
        std::fs::write(self.dir.path().join(self.chunks.len().to_string()), bytes)?;
        self.chunks.push((path, bytes.len() as u64));
        Ok(())
    }

    async fn write(&self, dest: &Store, lanes: &Lanes) -> anyhow::Result<()> {
        lanes
            .each(
                self.chunks.iter().enumerate(),
                |(n, (path, size))| async move {
                    let bytes = std::fs::read(self.dir.path().join(n.to_string()))?;
                    lanes
                        .carry(*size, async || {
                            restore::same_or_create(dest, path, bytes.clone()).await
                        })
                        .await
                },
            )
            .await
    }
}

async fn flush_chunk(
    dest: &Store,
    base: &str,
    chunks: &mut Vec<Value>,
    actors: &mut Vec<Value>,
    late: &mut Option<LateChunks>,
) -> anyhow::Result<()> {
    if actors.is_empty() {
        return Ok(());
    }
    for actor in actors.iter() {
        let encoded = String::from_utf8(encode_bounded(actor, ACTOR_MAX)?)?;
        ensure!(
            encoded.len() as u64 <= ACTOR_MAX,
            "backup actor memory budget exceeded"
        );
        let mut rest = encoded.as_str();
        let mut part = 0;
        while !rest.is_empty() {
            let mut end = rest.len().min(1 << 20);
            while !rest.is_char_boundary(end) {
                end -= 1;
            }
            let (fragment, tail) = rest.split_at(end);
            let record = json!([{"part":part,"last":tail.is_empty(),"json":fragment}]);
            ensure!(
                (serde_json::to_vec(&record)?.len() as u64) < META_MAX,
                "manifest chunk exceeds cap"
            );
            let path = key(base, &format!("actors/{:08}", chunks.len()));
            let bytes = encode_bounded(&record, META_MAX - 1)?;
            chunks.push(json!({"key":path,"sha256":digest(&bytes)}));
            match late {
                Some(late) => late.keep(path, &bytes)?,
                None => put(dest, &path, bytes, false).await?,
            }
            rest = tail;
            part += 1;
        }
    }
    actors.clear();
    Ok(())
}

/// Whether the app of `root` goes by its ownership records. Not to know completes no run of
/// it: one that says so is of a format of its own, and one that does not would keep silent.
async fn gate_of(
    source: &Store,
    root: &wasmkeep_cluster::state_root::StateRoot,
) -> anyhow::Result<Gate> {
    match Gate::of(source, root).await {
        Gate::Unknown(why) => bail!(
            "could not tell whether {}/{} goes by its ownership records ({why}): run it again",
            root.tenant(),
            root.app()
        ),
        gate => Ok(gate),
    }
}

/// The first of `failures`, each with its actor and why, a line for each.
fn failures_said(failures: &[Value]) -> String {
    let mut said = String::new();
    for failure in failures.iter().take(10) {
        let of = |field: &str| failure[field].as_str().unwrap_or("?");
        said.push_str(&format!("\n  {}: {}", of("actor"), of("error")));
    }
    if failures.len() > 10 {
        said.push_str(&format!("\n  and {} more", failures.len() - 10));
    }
    said
}

async fn create(
    args: &Create,
    source: &Store,
    sp: &str,
    dest: &Store,
    dp: &str,
) -> anyhow::Result<String> {
    let lanes = Lanes::one().with_scratch()?;
    create_run(args, source, sp, dest, dp, Creation::Manual, None, &lanes).await
}

fn new_run_id() -> anyhow::Result<String> {
    let nonce = crate::private_tempdir()?;
    let seconds = i64::try_from(now_ms()? / 1000)?;
    let stamp = chrono::DateTime::from_timestamp(seconds, 0)
        .context("clock out of range")?
        .format("%Y%m%dT%H%M%SZ");
    let id = format!(
        "{stamp}-{}",
        &digest(nonce.path().as_os_str().as_encoded_bytes())[..8]
    );
    drop(nonce);
    Ok(id)
}

enum Creation<'a> {
    Manual,
    Scheduled(String),
    Undo(&'a [u8]),
}

#[allow(clippy::too_many_arguments)]
async fn create_run(
    args: &Create,
    source: &Store,
    sp: &str,
    dest: &Store,
    dp: &str,
    creation: Creation<'_>,
    // The archive's files already read; `None`: those carried over are not.
    known: Option<&files::Known>,
    lanes: &Lanes,
) -> anyhow::Result<String> {
    let started_at = now_ms()?;
    let scheduled = matches!(creation, Creation::Scheduled(_));
    let (id, undo_fence) = match creation {
        Creation::Scheduled(id) => (id, None),
        Creation::Manual => (new_run_id()?, None),
        Creation::Undo(fence) => (new_run_id()?, Some(fence)),
    };
    let base = key(dp, &format!("runs/{id}"));
    let mut apps = BTreeSet::new();
    if let Some((t, a)) = &args.app {
        apps.insert((t.clone(), a.clone()));
    } else {
        let root = format!("{}/", key(sp, "apps"));
        for path in list_bounded(source, &root).await?.keys() {
            let parts: Vec<_> = path.split('/').collect();
            if parts.len() == 3 && parts[2] == "current" {
                crate::parse_app(&format!("{}/{}", parts[0], parts[1]))
                    .map_err(anyhow::Error::msg)?;
                apps.insert((parts[0].into(), parts[1].into()));
            }
        }
    }
    ensure!(!apps.is_empty(), "no apps found");
    // Before anything is written: a key that is missing is told now.
    let secrets = args.secrets.load()?;
    let reading = Reading::of_source(source, sp, &apps, &secrets, lanes.scratch()).await?;
    let mut starts = BTreeMap::new();
    let mut starts_bytes = 0;
    for (t, a) in &apps {
        let name = format!("{t}/{a}");
        let marker =
            incarnation_for(source, &key(sp, &format!("apps/{t}/{a}")), undo_fence).await?;
        charge(
            &mut starts_bytes,
            name.len() as u64 + marker.as_ref().map_or(4, |m| m.len() as u64 * 4) + 256,
            INDEX_MAX,
            "incarnations memory",
        )?;
        starts.insert(name, marker);
    }
    let files_epoch = match undo_fence {
        Some(fence) => serde_json::from_slice::<Value>(fence)?["files_epoch"]
            .as_str()
            .map(str::to_owned),
        None => None,
    };
    for (t, a) in &apps {
        files::check_sizes(source, sp, t, a, files_epoch.as_deref()).await?;
    }
    let prunes = prune::markers(dest, dp).await?;
    let started = key(&base, "started");
    let started_hash = json_put(
        dest,
        &started,
        &json!({"source":args.bucket,"started_ms":now_ms()?,"run":id,"incarnations":starts}),
        false,
    )
    .await?;
    // Before any actor is listed. `actor restore` judges the run by this time, and a
    // clock of this machine that is ahead would place a split of a map before it.
    let written = object_store::ObjectStoreExt::head(dest, &Key::parse(&started)?).await;
    let written = written.context("reading back when the run began")?;
    let began = written.last_modified.timestamp_millis();
    let previous = match optional(dest, &key(dp, "latest")).await? {
        Some(_) => Some(
            load_in(
                dest,
                dp,
                &latest(dest, dp).await?.context("missing latest")?,
                lanes,
            )
            .await?,
        ),
        None => None,
    };
    let previous_format = previous.as_ref().map(|r| r.complete["format"].clone());
    let compatible = previous.as_ref().is_some_and(|r| {
        r.complete["source"] == args.bucket && r.complete["incarnations"] == json!(starts)
    });
    let old: BTreeMap<_, _> = if compatible {
        previous
            .as_ref()
            .into_iter()
            .flat_map(|r| &r.actors)
            .map(|a| Ok((text(&disk_actor(a)?, "prefix")?.to_owned(), a)))
            .collect::<anyhow::Result<_>>()?
    } else {
        BTreeMap::new()
    };
    let copier = Copier {
        source,
        dest,
        dp,
        cache: args.cache.as_deref(),
        reading: &reading,
        all: args.history == History::All,
        retention: std::time::Duration::from_secs(args.history_retention_secs),
    };
    let mut actors = Vec::new();
    let mut actor_count = 0usize;
    let mut chunks = Vec::new();
    let mut late_chunks = LateChunks::of(lanes)?;
    let mut failures = Vec::new();
    let mut app_records = Vec::new();
    let mut format = RUN_FORMAT;
    let mut sealed = false;
    // Of the apps that go by their ownership records, by name.
    let (mut provisional, mut behind) = (Vec::new(), Vec::new());
    let mut key_notes = Vec::new();
    let mut run_index_bytes = 0;
    charge(
        &mut run_index_bytes,
        encode_bounded(&json!(starts), META_MAX - 1)?.len() as u64 + 512,
        INDEX_MAX,
        "resident index",
    )?;
    let mut run_disk_bytes = 0;
    // The latest time in the source's listings: its own clock had come so far.
    let source_ms = std::sync::atomic::AtomicI64::new(i64::MIN);
    for (t, a) in apps {
        let app_start = actor_count;
        let root = wasmkeep_cluster::state_root::StateRoot::new(sp, &t, &a);
        let gate = gate_of(source, &root).await?;
        let mut looks = Looks::new(lanes)?;
        let mut members = BTreeMap::new();
        let mut under = BTreeSet::new();
        let prefix = format!("{}/", key(sp, &format!("state/{t}/{a}/actors")));
        reading
            .forget_replayed(&format!("{t}/{a}"), args.cache.as_deref(), &prefix)
            .await?;
        // First the actors as they are listed. In an app that goes by its records two rounds
        // more, before its files are copied, since a file may not be older than the row that
        // names it: those that nothing seems to have touched since the run before, judged by
        // one listing of their records, and once more those that were provisional.
        for round in [Round::Listed, Round::Untouched, Round::Again] {
            let mut copying = looks
                .round(round, source, &prefix, &old)
                .await?
                .map_ok(|(actor_prefix, group, from, known)| {
                    let copier = &copier;
                    let gate = &gate;
                    let newest = group.values().map(|m| m.last_modified.timestamp_millis());
                    let newest = newest.max().unwrap_or(i64::MIN);
                    source_ms.fetch_max(newest, std::sync::atomic::Ordering::Relaxed);
                    async move {
                        let previous = from
                            .map(|path| disk_actor(&path))
                            .transpose()?
                            .filter(|actor| actor["status"] == "copied");
                        let previous = previous.as_ref();
                        if let Some(previous) = previous.filter(|_| round == Round::Listed)
                            && !gate.is_shut()
                            && let Some(etag) = standing::still_by(previous, &group, copier.all)?
                        {
                            let later = match copier.reuse(&actor_prefix, previous, &group).await {
                                Ok(()) => Took::Later(etag.to_owned()),
                                Err(e) => Took::Entry(Err(e)),
                            };
                            return Ok((actor_prefix, later));
                        }
                        if let Some(previous) = previous.filter(|_| known) {
                            // Everything that is listed is in it.
                            let mut actor = previous.clone();
                            actor["gaps"] = json!([]);
                            actor["collected"] = json!([]);
                            return Ok((actor_prefix, Took::Entry(Ok(actor))));
                        }
                        // Its requests follow each other: one place, for the
                        // largest object it may carry.
                        let result = if lanes.width() == 1 {
                            copier.actor(&actor_prefix, group, previous, gate).await
                        } else {
                            let largest = group.values().map(|m| m.size).max();
                            let largest = largest.unwrap_or_else(|| largest_of(previous));
                            lanes
                                .carry(largest, async || {
                                    copier
                                        .actor(&actor_prefix, group.clone(), previous, gate)
                                        .await
                                })
                                .await
                        };
                        Ok::<_, anyhow::Error>((actor_prefix, Took::Entry(result)))
                    }
                })
                .try_buffer_unordered(16);
            while let Some((actor_prefix, took)) = copying.try_next().await? {
                let result = match took {
                    Took::Later(etag) => {
                        looks.untouched.push((actor_prefix, etag));
                        continue;
                    }
                    Took::Entry(Ok(mut actor))
                        if round != Round::Again && standing::provisional(&actor).is_some() =>
                    {
                        actor["status"] = json!("copied");
                        looks.again(actor_prefix, &actor)?;
                        continue;
                    }
                    Took::Entry(result) => result,
                };
                let mut actor = match result {
                    Ok(actor) if actor["removed"] == json!(true) => {
                        if !scheduled {
                            println!(
                                "{actor_prefix}: its history went during the run (an ended actor removed, \
                         ADR 0054); not in this backup"
                            );
                        }
                        continue;
                    }
                    Ok(mut actor) => {
                        actor["status"] = json!("copied");
                        if !scheduled && args.history == History::All {
                            show_ranges(&actor)?;
                        }
                        if !scheduled && !array(&actor, "gaps")?.is_empty() {
                            println!("{actor_prefix}: retained history gaps: {}", actor["gaps"]);
                        }
                        if args
                            .require_continuous
                            .unwrap_or(args.history == History::All)
                            && !array(&actor, "gaps")?.is_empty()
                        {
                            let failure = json!({"actor":actor_prefix,"error":"retained history gap", "gaps":actor["gaps"]});
                            failures.push(failure.clone());
                            actor["status"] = json!("failed");
                            actor["failure"] = failure;
                        }
                        actor
                    }
                    // Every other actor of the app would say the same: no run is
                    // completed, and `latest` stays at the last one.
                    Err(e) if reading::of_the_app(&e) => {
                        return Err(e.context(format!(
                            "the backup stopped at {actor_prefix}, and completed no run"
                        )));
                    }
                    Err(e) => {
                        let failure = json!({"actor":actor_prefix,"error":e.to_string()});
                        failures.push(failure.clone());
                        json!({"prefix":actor_prefix,"status":"failed","failure":failure})
                    }
                };
                if actor["status"] == "failed" {
                    charge(
                        &mut run_index_bytes,
                        encode_bounded(&actor["failure"], ACTOR_MAX)?.len() as u64,
                        INDEX_MAX,
                        "resident index",
                    )?;
                }
                actor["run"] = json!(id);
                actor["started_sha256"] = json!(started_hash);
                let encoded = encode_bounded(&actor, ACTOR_MAX)?;
                charge(
                    &mut run_disk_bytes,
                    encoded.len() as u64,
                    SPOOL_MAX,
                    "spool disk",
                )?;
                charge(
                    &mut run_index_bytes,
                    actor_prefix.len() as u64 + 2048 + (encoded.len() as u64 / (1 << 20)) * 512,
                    INDEX_MAX,
                    "resident index",
                )?;
                if standing::provisional(&actor).is_some() {
                    provisional.push(standing::named(&actor)?);
                }
                behind.extend(standing::behind(&actor)?);
                members.insert(actor_prefix, actor["status"].clone());
                under.append(&mut reading::sealed_under(&actor)?);
                actor_count += 1;
                actors.push(actor);
                flush_chunk(dest, &base, &mut chunks, &mut actors, &mut late_chunks).await?;
                lanes.did(1, 0);
            }
        }
        let mut previous_files = BTreeMap::new();
        if compatible {
            for old_app in previous.iter().flat_map(|r| &r.apps) {
                if old_app["app"] == format!("{t}/{a}") {
                    for entry in files::entries(dest, dp, old_app).await? {
                        previous_files.insert(text(&entry, "source")?.to_owned(), entry);
                    }
                }
            }
        }
        // Whoever may not read that is told of nothing: the copy is the same.
        let line = StateKeys::new(Arc::clone(source), sp, &t, &a)
            .current()
            .await;
        let seals = match line.map(|line| line.and_then(|line| line.files)) {
            Ok(None) => files::Seals::No,
            Ok(Some(files)) if files.used == FilesUse::SealedOnly => files::Seals::Only,
            Ok(Some(_)) | Err(_) => files::Seals::Some,
        };
        let copied = files::copy_app(
            source,
            sp,
            dest,
            dp,
            &base,
            &t,
            &a,
            &previous_files,
            args.cache.as_deref(),
            files_epoch.as_deref(),
            known,
            seals,
            source_ms.load(std::sync::atomic::Ordering::Relaxed),
            lanes,
        )
        .await?;
        drop(previous_files);
        let mut app = app_metadata(source, sp, dest, dp, &t, &a).await?;
        // The app's upgrade floor, read after its deploy: the floor is only
        // ever raised, so it is never below what the manifests just read
        // needed. An unreadable record is not archived as "none".
        let floor_key = key(
            sp,
            &wasmkeep_cluster::app_format::floor::relative_key(&t, &a),
        );
        let floor = wasmkeep_cluster::app_format::floor::decode_record(
            optional(source, &floor_key).await?.as_deref(),
        )
        .map_err(|e| {
            anyhow::anyhow!(
                "the upgrade floor of {t}/{a} ({floor_key}) is unreadable ({} bytes); backup refused",
                e.len
            )
        })?;
        if let Some(floor) = floor {
            app["floor"] = json!(floor.floor.to_string());
        }
        if gate.is_shut() {
            // Else its actors would have been copied by their listing alone, and the run would
            // not say so.
            let since = floor.is_some() && !gate_of(source, &root).await?.is_shut();
            ensure!(
                !since,
                "{t}/{a} goes by its ownership records since this run began: run it again"
            );
        } else {
            app[standing::BY_RECORD] = json!(true);
        }
        let marked = floor.is_some_and(|floor| floor.sealed);
        // Its data keys, after its whole history: see `carry`.
        carry_keys(
            &reading,
            source,
            sp,
            (&t, &a),
            &secrets,
            &under,
            marked,
            &copied,
            &mut app,
        )
        .await?;
        format = format.max(run_format([&app])?);
        sealed |= reading::carried(&app)?.is_some();
        for (field, value) in copied.fields.as_object().context("file fields")? {
            app[field] = value.clone();
        }
        key_notes.extend(encrypted_note(&app)?);
        app["run"] = json!(id);
        app["started_sha256"] = json!(started_hash);
        app["actors"] = json!(actor_count - app_start);
        app["members"] = json!(members);
        ensure!(
            incarnation_for(source, &key(sp, &format!("apps/{t}/{a}")), undo_fence).await?
                == starts[&format!("{t}/{a}")],
            "app recreated during backup"
        );
        charge(
            &mut run_index_bytes,
            encode_bounded(&app, META_MAX - 1)?.len() as u64,
            INDEX_MAX,
            "resident index",
        )?;
        let path = key(&base, &format!("app/{t}/{a}"));
        let hash = json_put(dest, &path, &app, false).await?;
        app_records.push(json!({"key":path,"sha256":hash}));
    }
    // Every chunk is in before the run can be complete.
    if let Some(late) = &late_chunks {
        late.write(dest, lanes).await?;
    }
    // Serialize publication with deletion, including the complete -> latest gap.
    let publication_lock = key(dp, "prune-lock");
    let (lock_version, lock_nonce) = restore::acquire_lock(
        dest,
        &publication_lock,
        &json!({"operation":"create", "run":id}),
    )
    .await?;
    let result: anyhow::Result<String> = async {
    ensure!(
        prunes == prune::markers(dest, dp).await?,
        "prune started during create; refusing completion, retry the run"
    );
    ensure!(
        now_ms()?.saturating_sub(started_at) < 24 * 60 * 60 * 1000,
        "backup exceeded 24 hours; refusing completion"
    );
    // Pin undo runs before publishing them, not after returning to restore.
    if undo_fence.is_some() {
        prune::pin(dest, dp, &id).await?;
    }
    // Recheck every app at the end of the entire run, including apps copied
    // before a later app took a long time.
    for (app, started) in &starts {
        ensure!(
            incarnation_for(source, &key(sp, &format!("apps/{app}")), undo_fence).await?
                == *started,
            "app deleted or recreated before completion"
        );
    }
    let mut complete = json!({"format":format,"started_sha256":started_hash,"run":id,"source":args.bucket,"incarnations":starts,"actors":actor_count,"chunks":chunks,"apps":app_records,"failed":failures,"history":if args.history==History::All{"all"}else{"head"}});
    complete[WRITTEN_BY] = json!(wasmkeep_cluster::VERSION);
    complete[BEGAN_MS] = json!(began);
    // Which of two buckets of one name: a restore into the other makes a copy,
    // which draws a data key of its own. Only a run with such an app has it.
    if sealed && let Some(endpoint) = &args.endpoint {
        complete[reading::SOURCE_ENDPOINT] = json!(endpoint);
    }
    if format == RUN_FORMAT_BY_RECORD {
        complete[standing::COUNT] = json!(provisional.len());
        complete[standing::BEHIND] = json!(behind.len());
    }
    // Made behind the fence of a restore, with no node live: what is provisional in it is
    // as the app had it, and it may be put back as it is. In every format: a restore that is
    // stopped here has not named it yet, and it is no backup that `verify` is to take.
    if undo_fence.is_some() {
        complete[standing::UNDO] = json!(true);
    }
    charge(
        &mut run_index_bytes,
        encode_bounded(&complete, META_MAX - 1)?.len() as u64,
        INDEX_MAX,
        "resident index",
    )?;
    for chunk in array(&complete, "chunks")? {
        charge(
            &mut run_index_bytes,
            text(chunk, "key")?.len() as u64 + 128,
            INDEX_MAX,
            "resident index",
        )?;
    }
    let hash = json_put(dest, &key(&base, "complete"), &complete, false).await?;
    json_put(
        dest,
        &key(&base, "root"),
        &json!({"run":id,"sha256":hash}),
        false,
    )
    .await?;
    json_put(
        dest,
        &key(dp, "latest"),
        &json!({"run":id,"sha256":hash}),
        true,
    )
    .await?;
    if !scheduled {
        println!(
            "{id}: {} actors, {} failed; no cross-actor consistency",
            actor_count,
            failures.len()
        );
        for note in key_notes {
            println!("{note}");
        }
        if let Some(note) = standing::said(&provisional, actor_count)
            && undo_fence.is_none()
        {
            println!("{note}");
        }
        if let Some(note) = standing::said_behind(&behind, actor_count) {
            println!("{note}");
        }
        if let Some(note) = needs_newer_note(format, previous_format.as_ref()) {
            println!("{note}");
        }
    }
    ensure!(
        failures.is_empty() || undo_fence.is_some(),
        "partial backup; failed actors are recorded, verification will refuse it:{}",
        failures_said(&failures)
    );
    Ok(id)
    }.await;
    #[cfg(not(test))]
    if result.is_err() {
        tokio::time::sleep(wasmkeep_server::apps::LATE_WRITES).await;
    }
    let unlock = dest
        .put_opts(
            &Key::parse(publication_lock)?,
            format!("unlocked {lock_nonce}").into_bytes().into(),
            PutOptions {
                mode: PutMode::Update(lock_version),
                ..Default::default()
            },
        )
        .await;
    let id = result?;
    unlock?;
    Ok(id)
}

/// Adds to the record of an app that is encrypted its data keys, read now that
/// its history and its files were copied, and checks that they open what was: `under` is what
/// its objects are sealed under, and `copied` says it of its files. The run is refused otherwise.
///
/// `marked`: the app's upgrade floor says that it is encrypted, or about to be.
/// Its history says it by itself, and its files are copied as they are: a run of an app that is not
/// known to be encrypted would lack the data keys of its files, and nobody would know.
#[allow(clippy::too_many_arguments)]
async fn carry_keys(
    reading: &Reading,
    source: &Store,
    sp: &str,
    (tenant, name): (&str, &str),
    secrets: &[wasmkeep_server::secrets::SecretsKey],
    under: &BTreeSet<(u64, String)>,
    marked: bool,
    copied: &files::Copied,
    app: &mut Value,
) -> anyhow::Result<()> {
    use wasmkeep_server::state_keys::Use;
    let of = format!("{tenant}/{name}");
    let failed = || format!("the backup stopped at the data keys of {of}, and completed no run");
    let live = wasmkeep_server::state_keys::StateKeys::new(Arc::clone(source), sp, tenant, name);
    let Some(seen) = reading.stands(&of).await else {
        // Any sealed object would have said otherwise as it was read.
        reading.has_keys(app, under).await.with_context(failed)?;
        let line = match live.current().await {
            Ok(line) => line,
            Err(e) if marked => return Err(e).with_context(failed),
            // It was said that nobody could look. The run does not say more than that.
            Err(_) => return Ok(()),
        };
        ensure!(
            line.is_none_or(|line| line.used == Use::Unused),
            "{}: it was encrypted while the backup ran. Run it again",
            failed()
        );
        // Without one, a command that is to encrypt it goes on, or did not end.
        if marked && let Some(file) = &copied.marked {
            bail!(
                "{}: its upgrade floor says that it is encrypted, as its file {file} is, and \
                 its state-keys/current does not say so. Bring that folder back first, from a \
                 backup or from versions the bucket kept",
                failed()
            );
        }
        if !copied.plain && line.is_none_or(|line| line.files.is_none()) {
            app[files::ENCRYPTED] = json!(false);
        }
        return Ok(());
    };
    let (now, carried) = live.carry(secrets).await.with_context(failed)?;
    ensure!(
        !now.is_behind(&seen),
        "{}: its state-keys/current went back while the backup ran",
        failed()
    );
    app[reading::CARRIED] = json!(carried);
    let keys = reading::Keys {
        secrets,
        ..Default::default()
    };
    let read = Reading::of_run(&keys, sp, std::slice::from_ref(app), None).await;
    let read = read.with_context(failed)?;
    read.has_keys(app, under).await.with_context(failed)?;
    ensure!(
        now.files.is_none() || copied.seals != files::Seals::No,
        "{}: it began to encrypt its files while the backup ran. Run it again",
        failed()
    );
    if let Some(file) = &copied.clear
        && copied.seals != files::Seals::Only
        && now.files.map(|files| files.used) == Some(FilesUse::SealedOnly)
    {
        bail!(
            "the backup stopped at the files of {of}, and completed no run: the last of them was \
             encrypted while it ran, and it had copied some before that ({file} is one), which the \
             app takes no more. Run it again"
        );
    }
    let found = read.has_file_keys(app, &copied.under).await;
    // A key that is there and does not open has lost nothing: no file is to be deleted for it.
    if let Err(e) = &found
        && e.is::<reading::NotOpened>()
    {
        return found.with_context(|| {
            format!(
                "{}. The data key is there, and so is the file: delete neither. Give each secrets \
                 key that the app has had with --secrets-key, and run it again",
                failed()
            )
        });
    }
    found.with_context(|| {
        format!(
            "{}. Bring that data key back, from a backup or from versions the bucket kept, or \
             delete the file",
            failed()
        )
    })
}

/// What `create` says of an app that is encrypted.
fn encrypted_note(app: &Value) -> anyhow::Result<Option<String>> {
    let Some(carried) = reading::carried(app)? else {
        return Ok(None);
    };
    let name = text(app, "app")?;
    let under: BTreeSet<_> = carried
        .keys()
        .filter_map(|name| name.split_once('.'))
        .filter(|(_, suffix)| *suffix != "id")
        .map(|(_, id)| id)
        .collect();
    let mut note = format!(
        "{name} is encrypted in the bucket and in this run, which carries its data keys wrapped \
         under secrets key {}. Keep that key, away from the archive: without it nothing opens \
         this run.",
        under.into_iter().collect::<Vec<_>>().join(" and ")
    );
    if app["files"]
        .as_array()
        .is_some_and(|files| !files.is_empty())
    {
        note.push_str(&if reading::seals_files(&carried) {
            " Its files are encrypted too: `wasmkeep backup verify --deep` opens each.".to_owned()
        } else {
            format!(" {name}'s files are NOT encrypted, here or in the bucket.")
        });
    }
    Ok(Some(note))
}

/// Verify the deploy's referenced files, not merely whichever entries a damaged
/// app record happened to retain. Every retained version is checked.
async fn verify_app(
    store: &Store,
    dp: &str,
    sp: &str,
    app: &Value,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    use wasmkeep_server::apps::{Current, Manifest};
    let base = key(sp, &format!("apps/{}", text(app, "app")?));
    let mut objects = BTreeMap::new();
    for object in array(app, "objects")? {
        let path = text(object, "key")?;
        ensure!(
            path.starts_with(&format!("{base}/")) && !objects.contains_key(path),
            "invalid/duplicate app object"
        );
        objects.insert(path.to_owned(), object);
    }
    lanes.step("verifying the backup's deploy", 0, objects.len() as u64);
    lanes
        .each(objects.values(), |object| async move {
            lanes
                .carry(number(object, "size")?, async || {
                    blob(store, dp, object).await
                })
                .await?;
            lanes.did(0, 1);
            Ok(())
        })
        .await?;
    let current = Current::parse(
        &blob(
            store,
            dp,
            objects
                .get(&key(&base, "current"))
                .context("deploy current missing")?,
        )
        .await?,
    )
    .context("invalid deploy current")?;
    let mut version = Some(current.version);
    for _ in 0..6 {
        let Some(v) = version.take() else {
            break;
        };
        let vp = key(&base, &v);
        let manifest = Manifest::decode(
            &blob(
                store,
                dp,
                objects
                    .get(&key(&vp, "manifest"))
                    .context("deploy manifest missing")?,
            )
            .await?,
        )
        .map_err(|why| anyhow::anyhow!("invalid deploy manifest: {why}"))?;
        for (class, hash) in &manifest.classes {
            ensure!(
                digest(
                    &blob(
                        store,
                        dp,
                        objects
                            .get(&key(&vp, &format!("{class}.wasm")))
                            .context("component missing")?
                    )
                    .await?
                ) == *hash,
                "component mismatch"
            );
        }
        if let Some(hash) = &manifest.front {
            ensure!(
                digest(
                    &blob(
                        store,
                        dp,
                        objects
                            .get(&key(&vp, "_front.wasm"))
                            .context("front missing")?
                    )
                    .await?
                ) == *hash,
                "front mismatch"
            );
        }
        for (class, hash) in &manifest.config {
            ensure!(
                digest(
                    &blob(
                        store,
                        dp,
                        objects
                            .get(&key(&vp, &format!("{class}.config")))
                            .context("configuration missing")?
                    )
                    .await?
                ) == *hash,
                "configuration mismatch"
            );
        }
        if let Some(hash) = &manifest.assets {
            let bytes = blob(
                store,
                dp,
                objects
                    .get(&key(&base, &format!("_assets/index/{hash}")))
                    .context("assets index missing")?,
            )
            .await?;
            ensure!(digest(&bytes) == *hash, "assets index mismatch");
            let index =
                wasmkeep_server::assets::Index::parse(&bytes).map_err(anyhow::Error::msg)?;
            for file in index.files.values() {
                for content in file.contents() {
                    ensure!(
                        objects
                            .get(&key(&base, &format!("_assets/content/{}", content.digest)))
                            .is_some_and(|o| o["sha256"] == content.digest),
                        "asset content missing"
                    );
                }
            }
        }
        version = manifest.previous;
    }
    if let Some(bytes) = objects.get(&key(&base, "secrets/current")) {
        let bytes = blob(store, dp, bytes).await?;
        let version = std::str::from_utf8(&bytes)?.trim();
        ensure!(
            objects.contains_key(&key(&base, &format!("secrets/{version}"))),
            "sealed secrets missing"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests;

/// Execute a create or restore against already opened stores. This is the
/// same path as the CLI; callers supply the production late-write deadline
/// (tests may shorten it for an in-memory store).
pub async fn execute_with_stores(
    command: &Command,
    source: &Store,
    sp: &str,
    target: &Store,
    tp: &str,
    late: std::time::Duration,
) -> anyhow::Result<Option<String>> {
    match command {
        Command::Create(args) => create(args, source, sp, target, tp).await.map(Some),
        Command::Restore(args) => restore::execute(args, source, sp, target, tp, late)
            .await
            .map(|()| None),
        _ => bail!("only create and restore accept opened stores"),
    }
}

/// Where `actor restore` keeps an actor's database, in the clear: removed with
/// it, or by the next command that uses one if this one is killed.
#[derive(Debug)]
pub struct ActorScratch(Arc<scratch::Scratch>);

impl ActorScratch {
    /// In the system's directory for temporary files.
    ///
    /// # Errors
    /// It cannot be made.
    pub fn new() -> anyhow::Result<Self> {
        Ok(Self(Arc::new(scratch::Scratch::new()?)))
    }

    /// A directory in it, for this account alone.
    ///
    /// # Errors
    /// It cannot be made.
    pub fn tempdir(&self) -> std::io::Result<tempfile::TempDir> {
        scratch::tempdir(Some(&self.0))
    }
}

/// One actor's database, out of a backup run.
#[derive(Debug)]
pub struct ActorExport {
    /// Where in its history it is.
    pub export: history::Export,
    /// The run.
    pub run: String,
    /// When the run began: whatever it holds of the actor was so then, or was
    /// written since.
    pub began_ms: Option<i64>,
    /// Why the run marks the actor as provisional, if it does (ADR 0068).
    pub provisional: Option<String>,
    /// The witness that may have writes of the actor which the run lacks, if one does (ADR
    /// 0068): its node.
    pub on_witness: Option<String>,
    /// Whether its app is encrypted in the run: what was exported is not, and
    /// goes nowhere that an encrypted app would not put it.
    pub encrypted: bool,
}

/// Export one actor from a verified backup run for live actor restoration.
/// Content hashes are checked before the normal history replay verifies LTX.
/// Writes the run's pin to the archive, and nothing else.
///
/// `secrets` open the run if its app is encrypted there, with the data keys it
/// carries or, for those that they do not open, with those of `live`: the app
/// that the actor goes to, its store and prefix. What is read on the way is kept
/// in `scratch`.
///
/// The run's whole index is read, several requests at once: nothing in it
/// says which part names an actor.
#[allow(clippy::too_many_arguments)]
pub async fn export_actor(
    archive: &ActorArchive,
    run_id: Option<&str>,
    tenant: &str,
    app: &str,
    class: &str,
    name: &str,
    point: history::Point,
    output: &std::path::Path,
    secrets: &[wasmkeep_server::secrets::SecretsKey],
    live: (&Store, &str),
    scratch: &ActorScratch,
) -> anyhow::Result<ActorExport> {
    let lanes = Lanes::many(Arc::clone(&archive.settle)).in_scratch(Arc::clone(&scratch.0));
    let (store, prefix) = (&archive.store, &archive.prefix);
    lanes
        .watched(export_actor_in(
            store, prefix, run_id, tenant, app, class, name, point, output, secrets, live, &lanes,
        ))
        .await
}

#[allow(clippy::too_many_arguments)]
async fn export_actor_in(
    store: &Store,
    prefix: &str,
    run_id: Option<&str>,
    tenant: &str,
    app: &str,
    class: &str,
    name: &str,
    point: history::Point,
    output: &std::path::Path,
    secrets: &[wasmkeep_server::secrets::SecretsKey],
    live: (&Store, &str),
    lanes: &Lanes,
) -> anyhow::Result<ActorExport> {
    let id = match run_id {
        Some(id) => id.to_owned(),
        None => latest_to_restore(store, prefix)
            .await?
            .context("backup has no complete run")?,
    };
    prune::pin(store, prefix, &id).await?;
    let run = load_in(store, prefix, &id, lanes).await?;
    let (_, source_prefix) = crate::parse_bucket(text(&run.complete, "source")?)?;
    let expected_prefix = archived_prefix(source_prefix, tenant, app, class, name);
    let of = format!("{tenant}/{app}");
    let live = wasmkeep_server::state_keys::StateKeys::new(Arc::clone(live.0), live.1, tenant, app);
    let keys = reading::Keys {
        secrets,
        digests_only: false,
        only: Some(reading::Only {
            app: &of,
            live: &live,
        }),
    };
    let reading = Reading::of_run(&keys, source_prefix, &run.apps, lanes.scratch()).await;
    let reading = &reading.map_err(|e| reading::of_the_run(&id, e))?;
    let archived = run.apps.iter().find(|a| a["app"] == of.as_str());
    let archived = archived.with_context(|| format!("run {id} has no record of {of}"))?;
    let tmp = lanes.tempdir()?;
    let local: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        tmp.path(),
    )?);
    let root = wasmkeep_cluster::state_root::StateRoot::new("", tenant, app);
    let address = wasmkeep_runtime::ActorAddress::new(tenant, class, name)?;
    let suffix = wasmkeep_server::history_folder(&root, class, name);
    for path in &run.actors {
        let actor = disk_actor(path)?;
        if actor["status"] == "failed" || text(&actor, "prefix")? != expected_prefix {
            continue;
        }
        // Not what was left out when the run was made: a listing alone would take it.
        let counts = standing::counts(&actor)?;
        let objects = actor["objects"].as_object().context("missing object map")?;
        let objects: Vec<_> = objects.iter().filter(|(k, _)| counts(k.as_str())).collect();
        let mut total = 0;
        for (tail, object) in &objects {
            let listing = Listing::from_keys([tail.as_str()]);
            ensure!(
                listing.segments.len() + listing.snapshots.len() == 1,
                "invalid history key"
            );
            let size = number(object, "size")?;
            charge(&mut total, size, SPOOL_MAX, "actor restore")?;
        }
        lanes.step("reading the actor's history", 0, objects.len() as u64);
        lanes
            .each(objects, |(tail, object)| {
                let (local, suffix, of) = (&local, &suffix, &expected_prefix);
                async move {
                    let bytes = lanes
                        .carry(number(object, "size")?, async || {
                            reading.ltx(store, prefix, of, tail, object).await
                        })
                        .await?;
                    put(local, &format!("{suffix}{tail}"), bytes, false).await?;
                    lanes.did(0, 1);
                    Ok(())
                }
            })
            .await?;
        let export = history::export_raw(&local, &root, &address, point, output, MAX).await?;
        let encrypted = reading.held(&of).is_some();
        return Ok(ActorExport {
            export,
            began_ms: began_ms(&id, &run.complete),
            provisional: standing::by_the_listing(&run.complete, archived)?
                .or_else(|| standing::provisional(&actor).map(str::to_owned)),
            on_witness: standing::on_witness(&actor).map(str::to_owned),
            run: id,
            encrypted,
        });
    }
    bail!("actor is not in backup run {id}")
}
