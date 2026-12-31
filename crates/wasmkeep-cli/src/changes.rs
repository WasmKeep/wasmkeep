//! Operator changes (ADR 0060). Only the CLI attaches a recorder.
//! No command line, provider message or secret set enters the encoder.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::SystemTime;
use wasmkeep_cluster::app_format::floor::Minor;

use chrono::{DateTime, Months, Utc};
use futures_util::TryStreamExt as _;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, path::Path};
use tokio::sync::OnceCell;
use wasmkeep_server::apps::DeployError;
use wasmkeep_server::operator::{Recorder, Step, Target};
use wasmkeep_server::secret_store::SecretStoreError;

mod read;
pub(crate) use read::copies;
pub use read::{Args, recent, run};

const HEADER: &str = "wasmkeep-change 1";
const CLUSTER: &str = "_cluster";
const LIMIT: usize = 4 << 20;

/// The actor as named by the validated command.
#[derive(Debug)]
pub struct Actor(pub String, pub String);

impl Actor {
    fn append(&self, out: &mut String) {
        out.push_str(&format!(
            "class {}\nactor {}\n",
            segment(&self.0),
            segment(&self.1)
        ));
    }
}

// Use the actor key escapes. Keep the whole name even when the storage
// path would shorten a long segment with a hash.
fn segment(value: &str) -> String {
    let mut out = String::new();
    for (i, b) in value.bytes().enumerate() {
        if b.is_ascii_lowercase()
            || b.is_ascii_digit()
            || matches!(b, b'-' | b'_')
            || (i > 0 && b == b'.')
        {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn archive_line(id: &str) -> String {
    if !id.is_empty()
        && id.len() <= 255
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        format!("archive_id {id}\n")
    } else {
        String::new()
    }
}

/// Only these operations and their typed fields can be written.
#[derive(Debug)]
pub enum Operation {
    Deploy,
    Rollback,
    Recreate,
    ReplaceLostVersion,
    AssetsCollect(u64),
    Set(usize),
    Unset(usize),
    Reset(usize),
    RotateKey,
    FinishRotation,
    CertificateRetry,
    CertificateNewAccount,
    StateSeal,
    StateSealFinish,
    StateSealFilesLinks,
    StateSealFilesGiveUp,
    StateSealFiles,
    StateSealFilesFinish,
    StateRewriteCurrent,
    StateRotateKey,
    StateRotateFinish,
    StateTryCopy,
    StateWasRestored(u64),
    StateGiveUpSealing,
    ClusterDrain(Vec<String>),
    ClusterUndrain(Vec<String>),
    ClusterFence(String),
    ClusterForget(String),
    ClusterUpgradeFinalize(Option<Minor>, Minor, usize),
    ActorMove(Actor, String),
    ActorDelete(Actor),
    ActorDeleteResume(Actor),
    ActorRestore(Actor, Option<String>),
    ActorRestoreResume(Actor),
    ActorAcceptLoss(Option<Actor>, Option<String>, usize),
    AppDelete,
    AppDeleteResume,
    AppFormatEnable,
    MapRepair(usize),
    JobPause(String, u64),
    JobResume(String, u64),
    JobRun(String, u64),
    BackupRestore,
    BackupRestoreResume,
    BackupRestoreAbort,
}

impl Operation {
    fn word(&self) -> &'static str {
        match self {
            Self::StateSeal => "state-seal",
            Self::StateSealFinish => "state-seal-finish",
            Self::StateSealFilesLinks => "state-seal-files-links",
            Self::StateSealFilesGiveUp => "state-seal-files-give-up",
            Self::StateSealFiles => "state-seal-files",
            Self::StateSealFilesFinish => "state-seal-files-finish",
            Self::StateRewriteCurrent => "state-rewrite-current",
            Self::StateRotateKey => "state-rotate-key",
            Self::StateRotateFinish => "state-rotate-finish",
            Self::StateTryCopy => "state-try-copy",
            Self::StateWasRestored(..) => "state-was-restored",
            Self::StateGiveUpSealing => "state-give-up-sealing",
            Self::ClusterDrain(..) => "cluster-drain",
            Self::ClusterUndrain(..) => "cluster-undrain",
            Self::ClusterFence(..) => "cluster-fence",
            Self::ClusterForget(..) => "cluster-forget",
            Self::ClusterUpgradeFinalize(..) => "cluster-upgrade-finalize",
            Self::ActorMove(..) => "actor-move",
            Self::ActorDelete(..) => "actor-delete",
            Self::ActorDeleteResume(..) => "actor-delete-resume",
            Self::ActorRestore(..) => "actor-restore",
            Self::ActorRestoreResume(..) => "actor-restore-resume",
            Self::ActorAcceptLoss(..) => "actor-accept-loss",
            Self::AppDelete => "app-delete",
            Self::AppDeleteResume => "app-delete-resume",
            Self::AppFormatEnable => "app-format-enable",
            Self::MapRepair(..) => "map-repair",
            Self::JobPause(..) => "job-pause",
            Self::JobResume(..) => "job-resume",
            Self::JobRun(..) => "job-run",
            Self::BackupRestore => "backup-restore",
            Self::BackupRestoreResume => "backup-restore-resume",
            Self::BackupRestoreAbort => "backup-restore-abort",
            Self::Deploy => "deploy",
            Self::Rollback => "rollback",
            Self::Recreate => "recreate",
            Self::ReplaceLostVersion => "replace-lost-version",
            Self::AssetsCollect(_) => "assets-collect",
            Self::Set(_) => "secrets-set",
            Self::Unset(_) => "secrets-unset",
            Self::Reset(_) => "secrets-reset",
            Self::RotateKey => "secrets-rotate-key",
            Self::FinishRotation => "secrets-rotate-finish",
            Self::CertificateRetry => "certificate-retry",
            Self::CertificateNewAccount => "certificate-new-account",
        }
    }

    fn append_details(&self, out: &mut String) {
        match self {
            Self::ClusterDrain(nodes) | Self::ClusterUndrain(nodes) => {
                for id in nodes {
                    out.push_str(&format!("node {}\n", segment(id)));
                }
            }
            Self::ClusterFence(id) | Self::ClusterForget(id) => {
                out.push_str(&format!("node {}\n", segment(id)))
            }
            Self::ClusterUpgradeFinalize(from, to, apps) => {
                if let Some(from) = from {
                    out.push_str(&format!("floor_from {from}\n"));
                }
                out.push_str(&format!("floor_to {to}\napps {apps}\n"));
            }
            Self::ActorMove(actor, node) => {
                actor.append(out);
                out.push_str(&format!("node {}\n", segment(node)));
            }
            Self::ActorDelete(actor)
            | Self::ActorDeleteResume(actor)
            | Self::ActorRestoreResume(actor) => actor.append(out),
            Self::ActorRestore(actor, id) => {
                actor.append(out);
                if let Some(id) = id {
                    out.push_str(&archive_line(id));
                }
            }
            Self::ActorAcceptLoss(actor, node, count) => {
                if let Some(actor) = actor {
                    actor.append(out);
                }
                if let Some(node) = node {
                    out.push_str(&format!("node {}\n", segment(node)));
                }
                out.push_str(&format!("actors {count}\n"));
            }
            Self::StateWasRestored(count) => out.push_str(&format!("actors {count}\n")),
            Self::JobPause(name, seq) | Self::JobResume(name, seq) | Self::JobRun(name, seq) => {
                out.push_str(&format!(
                    "class _jobs\nactor {}\nsequence_from {seq}\nsequence_to {seq}\n",
                    segment(name)
                ));
            }
            Self::MapRepair(count) => out.push_str(&format!("maps {count}\n")),
            Self::AssetsCollect(seconds) => out.push_str(&format!("retention_seconds {seconds}\n")),
            Self::Set(count) | Self::Unset(count) | Self::Reset(count) => {
                out.push_str(&format!("secrets {count}\n"));
            }
            _ => {}
        }
    }
}

// One line per field. Also keep spreadsheet formulas, terminal controls,
// URLs and assignments out of the output.
fn label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 255
        && s.trim() == s
        && !s.starts_with(['=', '+', '-', '@'])
        && s.chars()
            .all(|c| c.is_alphanumeric() || " ._@+-".contains(c))
}

// Use the same escaped segments in the key and the intent. Reserve the
// cluster folder even when an old tenant has that name.
fn app_scope(tenant: &str, app: &str) -> String {
    let scope = Path::from_iter([tenant, app]);
    if tenant == CLUSTER {
        scope.as_ref().replacen('_', "%5F", 1)
    } else {
        scope.to_string()
    }
}

fn identity(flag: Option<&str>) -> Result<(String, &'static str), &'static str> {
    let (name, source) = if let Some(name) = flag {
        (name.to_owned(), "flag")
    } else if let Some(name) = std::env::var_os("WASMKEEP_OPERATOR") {
        (name.into_string().unwrap_or_default(), "environment")
    } else {
        let name = ["LOGNAME", "USER", "USERNAME"]
            .into_iter()
            .find_map(|k| std::env::var_os(k).filter(|s| !s.is_empty()))
            .and_then(|s| s.into_string().ok())
            .filter(|s| label(s))
            .unwrap_or_else(|| "unknown".into());
        return Ok((name, "login"));
    };
    if !label(&name) {
        return Err(
            "invalid operator. Use letters, digits, spaces or ._@+- in --operator or WASMKEEP_OPERATOR",
        );
    }
    Ok((name, source))
}

fn machine() -> String {
    #[cfg(unix)]
    let name = rustix::system::uname()
        .nodename()
        .to_string_lossy()
        .into_owned();
    #[cfg(not(unix))]
    let name = std::env::var("COMPUTERNAME").unwrap_or_default();
    known_label(&name).to_owned()
}

fn known_label(value: &str) -> &str {
    if label(value) { value } else { "unknown" }
}

fn root(prefix: &str) -> Path {
    Path::from(prefix.trim_matches('/')).join("changes")
}

fn scope_folder(base: &Path, scope: &str) -> object_store::Result<Path> {
    Ok(Path::parse(format!("{base}/{scope}"))?)
}

fn key_parts(file: &str) -> Option<(i64, &str)> {
    let (digits, id) = file.split_once('-')?;
    (digits.len() == 20
        && digits.bytes().all(|c| c.is_ascii_digit())
        && id.len() == 16
        && id.bytes().all(|c| c.is_ascii_hexdigit()))
    .then_some((digits.parse().ok()?, id))
}

// Both the old content hashes and today's random ids are 16 hex
// digits. Keep any other spelling as one escaped object key segment.
fn version_id(value: &str) -> String {
    Path::from_iter([value]).to_string()
}

fn target_lines(target: Target<'_>) -> String {
    let mut text = String::new();
    let mut version = |key: &str, value: &str| {
        text.push_str(&format!("{key} {}\n", version_id(value)));
    };
    let (from, to) = match target {
        Target::Other => return text,
        Target::Deploy {
            from,
            version: to,
            seq,
            copy_of,
        } => {
            if let Some(c) = from {
                version("version_from", &c.version);
            }
            version("version_to", to);
            if let Some(old) = copy_of {
                version("copy_of", old);
            }
            (from.map(|c| c.seq), seq)
        }
        Target::Secrets { from, to } => (from, to),
    };
    if let Some(from) = from {
        text.push_str(&format!("sequence_from {from}\n"));
    }
    text.push_str(&format!("sequence_to {to}\n"));
    text
}

#[derive(Default)]
struct Progress {
    intent_failed: bool,
    recreated: bool,
    requested: bool,
    unknown: bool,
    target: String,
    deploy: Option<(String, u64)>,
    // A second proposal resets step for history, but cannot undo a switch.
    switched: bool,
    step: Option<Step>,
}

/// Only the public identifiers of the operation. Never include a provider
/// error, the plan or any configuration in the machine-readable result.
#[derive(Debug, Default)]
pub struct DeployReport {
    target: Option<(String, u64)>,
    request_id: Option<String>,
    result: DeployResult,
}

#[derive(Debug, Default)]
enum DeployResult {
    Deployed,
    Unchanged,
    #[default]
    Refused,
    Uncertain,
}

impl DeployReport {
    /// JSON callers must also stop when the deploy succeeded but the
    /// outcome write failed. Preserve the original error on all other failures.
    pub fn exit_status(&self, result: anyhow::Result<()>) -> anyhow::Result<()> {
        result?;
        anyhow::ensure!(
            !matches!(self.result, DeployResult::Uncertain),
            "deploy outcome not recorded: check app changes and cluster status before trying again"
        );
        Ok(())
    }

    pub fn json(&self, app: Option<&str>) -> String {
        serde_json::json!({
            "app": app,
            "version": self.target.as_ref().map(|(version, _)| version),
            "seq": self.target.as_ref().map(|(_, seq)| seq),
            "request_id": self.request_id,
            "result": match self.result {
                DeployResult::Deployed => "deployed",
                DeployResult::Unchanged => "unchanged",
                DeployResult::Refused => "refused",
                DeployResult::Uncertain => "uncertain",
            },
        })
        .to_string()
    }
}

const NOTICE: &str =
    "--allow-unrecorded: the intent failed. There may be no record of this change.";

#[derive(Debug, Clone, Default, clap::Args)]
pub struct RecordArgs {
    /// In an emergency, continue if the bucket cannot save the intent. Always try first.
    #[arg(long)]
    allow_unrecorded: bool,
    /// Declare who makes a recorded change. Defaults to WASMKEEP_OPERATOR, then the login name.
    #[arg(long, global = true, value_name = "NAME")]
    operator: Option<String>,
    #[arg(skip)]
    warned: Arc<AtomicBool>,
}

impl RecordArgs {
    /// The inspector always requires a durable intent.
    pub fn inspector_operator(&self) -> anyhow::Result<String> {
        anyhow::ensure!(
            !self.allow_unrecorded,
            "Use a recorded command directly for --allow-unrecorded. inspect requires history."
        );
        Ok(identity(self.operator.as_deref())
            .map_err(anyhow::Error::msg)?
            .0)
    }

    pub fn recording(&self) -> Recording<'_> {
        if self.allow_unrecorded {
            Recording::AllowUnrecorded(self.operator.as_deref(), &self.warned)
        } else {
            Recording::Operator(self.operator.as_deref())
        }
    }

    pub fn report<T>(&self, result: anyhow::Result<T>) -> anyhow::Result<T> {
        if self.warned.load(Ordering::Relaxed) {
            if result.is_err() {
                return result.map_err(|error| anyhow::anyhow!("{error:#}\n{NOTICE}"));
            }
            println!("{NOTICE}");
        }
        result
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Recording<'a> {
    Operator(Option<&'a str>),
    AllowUnrecorded(Option<&'a str>, &'a Arc<AtomicBool>),
    TestKit,
}

/// A single request. The app is absent for cluster commands.
pub struct Change {
    bucket: Arc<dyn ObjectStore>,
    base: Path,
    scope: String,
    operation: Operation,
    operator: Option<String>,
    fallback: Option<Arc<AtomicBool>>,
    test_kit: bool,
    intent: OnceCell<Option<Path>>,
    progress: Mutex<Progress>,
}

impl std::fmt::Debug for Change {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Change")
            .field("operation", &self.operation.word())
            .finish_non_exhaustive()
    }
}

impl Recording<'_> {
    #[must_use]
    pub fn change(
        self,
        bucket: &Arc<dyn ObjectStore>,
        prefix: &str,
        app: Option<(&str, &str)>,
        operation: Operation,
    ) -> Arc<Change> {
        let scope = app.map_or_else(|| CLUSTER.to_owned(), |(t, a)| app_scope(t, a));
        Arc::new(Change {
            bucket: Arc::clone(bucket),
            base: root(prefix),
            scope,
            operation,
            operator: match self {
                Self::Operator(name) | Self::AllowUnrecorded(name, _) => name.map(str::to_owned),
                Self::TestKit => None,
            },
            test_kit: matches!(self, Self::TestKit),
            fallback: match self {
                Self::AllowUnrecorded(_, flag) => Some(Arc::clone(flag)),
                _ => None,
            },
            intent: OnceCell::new(),
            progress: Mutex::default(),
        })
    }
}

impl Change {
    #[must_use]
    pub fn new(
        bucket: &Arc<dyn ObjectStore>,
        prefix: &str,
        app: Option<(&str, &str)>,
        operation: Operation,
        operator: Option<&str>,
    ) -> Arc<Self> {
        Recording::Operator(operator).change(bucket, prefix, app, operation)
    }

    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A failed switch and a failure after the switch need different advice.
    pub fn switch_step(&self) -> Option<Step> {
        self.progress().step
    }

    /// Distinguish failure to record from a refusal before the proposal.
    pub fn intent_failed(&self) -> bool {
        self.progress().intent_failed
    }

    /// Whether this deploy removed a tombstone.
    pub fn recreated(&self) -> bool {
        self.progress().recreated
    }

    async fn create(&self, path: &Path, body: String) -> object_store::Result<()> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        self.bucket
            .put_opts(path, body.into_bytes().into(), opts)
            .await?;
        Ok(())
    }

    fn folder(&self) -> object_store::Result<Path> {
        scope_folder(&self.base, &self.scope)
    }

    async fn start(&self, target: &str) -> Result<Option<Path>, String> {
        let (operator, source) = identity(self.operator.as_deref())?;
        let time = DateTime::<Utc>::from(SystemTime::now());
        let ms = time.timestamp_millis();
        let id = wasmkeep_cluster::control::new_request_id();
        let folder = self.folder().map_err(|_| "invalid change key")?;
        let path = folder.join(format!("{ms:020}-{id}"));
        let mut body = format!(
            "{HEADER}\ntime {ms}\napp {}\noperation {}\noperator {operator}\nsource {source}\nmachine {}\ncli {}\nrequest {id}\n{target}",
            self.scope,
            self.operation.word(),
            machine(),
            known_label(wasmkeep_server::VERSION),
        );
        self.operation.append_details(&mut body);
        if body.len() > LIMIT {
            return Err("change intent too large".into());
        }
        match self.create(&path, body).await {
            Ok(()) => Ok(Some(path)),
            // This request alone uses the key. A retry can find its own write.
            Err(object_store::Error::AlreadyExists { path: existing, .. })
                if existing == path.as_ref() =>
            {
                Ok(Some(path))
            }
            Err(e) => {
                let why = wasmkeep_server::secret_store::bucket_description(&e);
                if let Some(flag) = &self.fallback {
                    flag.store(true, Ordering::Relaxed);
                    eprintln!("WARNING: cannot create {path} ({why}). {NOTICE}");
                    return Ok(None);
                }
                let mut message = format!("cannot create {path} ({why}). Change refused.");
                if matches!(e, object_store::Error::PermissionDenied { .. }) {
                    message.push_str(" Need s3:PutObject with If-None-Match: *.");
                }
                message.push_str(" In an emergency only, retry with --allow-unrecorded.");
                Err(message)
            }
        }
    }

    /// A remote request may be accepted even if its publication or answer fails.
    pub fn outcome_unknown(&self) {
        self.progress().unknown = true;
    }

    /// A response matching the requested operation's identities was received.
    pub fn outcome_confirmed(&self) {
        self.progress().unknown = false;
    }

    pub fn requested(&self) {
        self.progress().requested = true;
    }

    /// A run id or a count selected by the command before the first write.
    pub async fn begin_with_details(
        &self,
        id: Option<&str>,
        apps: Option<usize>,
    ) -> anyhow::Result<()> {
        let mut lines = id.map(archive_line).unwrap_or_default();
        if let Some(count) = apps {
            lines.push_str(&format!("apps {count}\n"));
        }
        self.intent
            .get_or_try_init(|| self.start(&lines))
            .await
            .map_err(anyhow::Error::msg)?;
        Ok(())
    }

    pub async fn finish_checked<T>(
        &self,
        result: &anyhow::Result<T>,
        success: impl FnOnce(&T) -> bool,
    ) {
        if result.as_ref().is_ok_and(|value| !success(value)) {
            self.finish(&Err::<(), _>(anyhow::anyhow!("incomplete")))
                .await;
        } else {
            self.finish(result).await;
        }
    }

    pub async fn begin(&self) -> anyhow::Result<()> {
        self.before(Target::Other).await.map_err(anyhow::Error::msg)
    }

    pub fn run_blocking<T>(
        &self,
        rt: &tokio::runtime::Runtime,
        action: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        rt.block_on(self.begin())?;
        let result = action();
        rt.block_on(self.finish(&result));
        result
    }

    /// Wrap a command that has no switch of its own. The future is first
    /// polled after create succeeds. Dropping it leaves just the intent.
    pub async fn run<T>(
        &self,
        action: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        self.begin().await?;
        let result = action.await;
        self.finish(&result).await;
        result
    }

    /// For a command with an acceptance point of its own, call this once
    /// on return. Before acceptance (e.g. a declined preview) it does nothing.
    pub async fn finish<T>(&self, result: &anyhow::Result<T>) {
        self.save_outcome(result).await;
    }

    /// Save the same history as a human deploy. Automation must stop for
    /// inspection even on a confirmed switch if we could not record it.
    pub async fn finish_deploy(
        &self,
        result: &anyhow::Result<wasmkeep_server::apps::Deployed>,
    ) -> DeployReport {
        let saved = self.save_outcome(result).await;
        let request_id = self
            .intent
            .get()
            .and_then(Option::as_ref)
            .and_then(Path::filename)
            .and_then(key_parts)
            .map(|(_, id)| id.to_owned());
        let progress = self.progress();
        let status = match result {
            Ok(done) if done.unchanged => DeployResult::Unchanged,
            Ok(_) if !saved => DeployResult::Uncertain,
            Ok(_) => DeployResult::Deployed,
            Err(_) if progress.switched || matches!(progress.step, Some(Step::Switching)) => {
                DeployResult::Uncertain
            }
            Err(_) => DeployResult::Refused,
        };
        DeployReport {
            request_id,
            target: match result {
                Ok(done) => Some((done.current.version.clone(), done.current.seq)),
                Err(_) => progress.deploy.clone(),
            },
            result: status,
        }
    }

    /// False if the change should have a record of its outcome and has none.
    async fn save_outcome<T>(&self, result: &anyhow::Result<T>) -> bool {
        let intent = match self.intent.get() {
            Some(Some(intent)) => intent,
            // --allow-unrecorded: the operator took a change without a record.
            Some(None) => return true,
            None => return self.test_kit,
        };
        let body = {
            let progress = self.progress();
            let time = DateTime::<Utc>::from(SystemTime::now()).timestamp_millis();
            let (outcome, step) = match (result, progress.step) {
                _ if progress.unknown => ("unknown", None),
                _ if progress.requested => ("requested", None),
                (Ok(_), _)
                    if matches!(
                        self.operation,
                        Operation::ClusterDrain(_)
                            | Operation::ActorMove(..)
                            | Operation::StateSeal
                            | Operation::StateSealFiles
                            | Operation::StateRotateKey
                            | Operation::StateWasRestored(_)
                    ) =>
                {
                    ("requested", None)
                }
                (Ok(_), _) => ("ok", None),
                (_, Some(Step::Switching)) => ("unknown", None),
                (_, Some(Step::Switched(stage))) => ("switched-then-failed", Some(stage)),
                _ => ("failed", None),
            };
            let mut body = format!("{HEADER}\ntime {time}\noutcome {outcome}\n");
            if let Some(stage) = step {
                body.push_str(&format!("step {}\n", known_label(stage)));
            }
            body.push_str(&progress.target);
            if progress.recreated {
                body.push_str("recreated yes\n");
            }
            if let Err(e) = result {
                body.push_str(&format!("error {}\n", kind(e)));
            }
            body
        };
        let saved = match Path::parse(format!("{intent}.end")) {
            Ok(end) => self.create(&end, body).await.is_ok(),
            Err(_) => false,
        };
        if !saved {
            eprintln!(
                "warning: could not save the outcome under changes/. The command result stands."
            );
        }
        let _ = self.prune(intent).await;
        saved
    }

    // The listing gives both stamps, even for a role without GetObject.
    // It can be unordered. Keep just the oldest 100 until we see it all.
    async fn prune(&self, written: &Path) -> object_store::Result<()> {
        let folder = self.folder()?;
        let mut listed = self.bucket.list(Some(&folder));
        let mut oldest = std::collections::BTreeSet::new();
        let mut cutoff = None;
        while let Some(meta) = listed.try_next().await? {
            if meta.location == *written {
                cutoff = meta.last_modified.checked_sub_months(Months::new(13));
                continue;
            }
            let Some(file) = meta
                .location
                .as_ref()
                .strip_prefix(folder.as_ref())
                .and_then(|s| s.strip_prefix('/'))
            else {
                continue;
            };
            if key_parts(file.strip_suffix(".end").unwrap_or(file)).is_some() {
                oldest.insert((meta.last_modified, meta.location));
                if oldest.len() > 100 {
                    oldest.pop_last();
                }
            }
        }
        for (stamp, key) in oldest {
            if cutoff.is_some_and(|before| stamp < before) {
                self.bucket.delete(&key).await?;
            }
        }
        Ok(())
    }
}

fn kind(e: &anyhow::Error) -> &'static str {
    if let Some(error) = e.downcast_ref::<DeployError>() {
        return match error {
            DeployError::Bucket(_) => "bucket",
            DeployError::Conflict => "conflict",
            DeployError::Corrupt(_) => "corrupt",
            DeployError::Deleted(_) => "deleted",
            _ => "refused",
        };
    }
    if let Some(error) = e.downcast_ref::<SecretStoreError>() {
        return match error {
            SecretStoreError::Bucket(_) => "bucket",
            SecretStoreError::Busy => "conflict",
            SecretStoreError::Corrupt(_) => "corrupt",
            SecretStoreError::Missing(_) => "missing",
            SecretStoreError::Sealed(..) => "sealed",
            SecretStoreError::Unknown { .. } | SecretStoreError::Recreated { .. } => "unknown",
        };
    }
    if e.is::<object_store::Error>() {
        "bucket"
    } else {
        "command"
    }
}

#[async_trait::async_trait]
impl Recorder for Change {
    async fn before(&self, target: Target<'_>) -> Result<(), String> {
        if self.test_kit {
            return Ok(());
        }
        let lines = target_lines(target);
        self.intent
            .get_or_try_init(|| self.start(&lines))
            .await
            .inspect_err(|_| {
                self.progress().intent_failed = true;
            })?;
        // Each proposal has its own progress, even after a first switch
        // across a recreation. Keep the fact that we removed a tombstone.
        let mut progress = self.progress();
        if let Target::Deploy { version, seq, .. } = target {
            progress.deploy = Some((version.to_owned(), seq));
        }
        progress.target = lines;
        progress.step = None;
        Ok(())
    }

    fn step(&self, step: Step) {
        let mut progress = self.progress();
        progress.recreated |= matches!(step, Step::Recreated);
        progress.switched |= matches!(step, Step::Switched(_));
        progress.step = Some(step);
    }
}

#[cfg(test)]
mod job_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[tokio::test]
    async fn job_history_keeps_selected_identity_and_distinguishes_unknown_from_requested() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        for (operation, published, confirmed, requested, expected) in [
            (
                Operation::JobPause("nightly".into(), 7),
                false,
                false,
                false,
                "failed",
            ),
            (
                Operation::JobResume("nightly".into(), 7),
                true,
                false,
                false,
                "unknown",
            ),
            (
                Operation::JobRun("nightly".into(), 7),
                true,
                true,
                true,
                "requested",
            ),
            (
                Operation::JobPause("nightly".into(), 7),
                true,
                true,
                false,
                "ok",
            ),
            // Existing commands retain their prior outcome behavior.
            (Operation::MapRepair(1), false, false, false, "failed"),
        ] {
            let is_job = !matches!(operation, Operation::MapRepair(_));
            let change = Change::new(&bucket, "", Some(("acme", "shop")), operation, Some("test"));
            change.begin().await.unwrap();
            let intent = change.intent.get().unwrap().as_ref().unwrap();
            let body = bucket.get(intent).await.unwrap().bytes().await.unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            if is_job {
                assert!(
                    body.contains("class _jobs\nactor nightly\nsequence_from 7\nsequence_to 7\n")
                );
            }
            if published {
                change.outcome_unknown();
            }
            if confirmed {
                change.outcome_confirmed();
            }
            if requested {
                change.requested();
            }
            let result = if confirmed {
                Ok(())
            } else {
                Err(anyhow::anyhow!("answer lost"))
            };
            change.finish(&result).await;
            let end = Path::from(format!("{intent}.end"));
            let body = bucket.get(&end).await.unwrap().bytes().await.unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            assert!(body.contains(&format!("outcome {expected}\n")), "{body}");
        }
    }
}
