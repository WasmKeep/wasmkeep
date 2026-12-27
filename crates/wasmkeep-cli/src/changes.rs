//! Operator changes (ADR 0060). Only the CLI attaches a recorder.
//! No command line, provider message or secret set enters the encoder.
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::SystemTime;

use chrono::{DateTime, Months, Utc};
use futures_util::TryStreamExt as _;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, path::Path};
use tokio::sync::OnceCell;
use wasmkeep_server::apps::DeployError;
use wasmkeep_server::operator::{Recorder, Step, Target};
use wasmkeep_server::secret_store::SecretStoreError;

mod read;
pub use read::{Args, run};

const HEADER: &str = "wasmkeep-change 1";
const CLUSTER: &str = "_cluster";
const LIMIT: usize = 4 << 20;

/// Only these operations and their typed fields can be written.
#[derive(Debug)]
pub enum Operation {
    Deploy,
    Rollback,
    Recreate,
    ReplaceLostVersion,
    AssetsCollect(u64),
    Set(Vec<(String, Vec<String>)>),
    Unset(Vec<(String, Vec<String>)>),
    Reset(Vec<(String, Vec<String>)>),
    RotateKey,
    FinishRotation,
}

impl Operation {
    fn word(&self) -> &'static str {
        match self {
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
        }
    }

    fn append_details(&self, out: &mut String) {
        match self {
            Self::AssetsCollect(seconds) => out.push_str(&format!("retention_seconds {seconds}\n")),
            Self::Set(set) | Self::Unset(set) | Self::Reset(set) => {
                // Unset can include names that match nothing. Do not
                // copy arbitrary arguments or let them veto a change.
                const RESERVE: usize =
                    "secret \nsecrets_omitted \n".len() + usize::MAX.ilog10() as usize + 1;
                let mut omitted = 0_usize;
                for (scope, names) in set {
                    for name in names {
                        let qualified = format!("{scope}/{name}");
                        // Reserve room for the count even at the limit.
                        if valid_secret(&qualified)
                            && out.len() + qualified.len() + RESERVE <= LIMIT
                        {
                            out.push_str(&format!("secret {qualified}\n"));
                        } else {
                            omitted += 1;
                        }
                    }
                }
                if omitted > 0 {
                    out.push_str(&format!("secrets_omitted {omitted}\n"));
                }
            }
            _ => {}
        }
    }
}

fn valid_secret(value: &str) -> bool {
    use wasmkeep_server::secrets::{CONNECTION_SCOPE, FRONT_SCOPE, valid_binding};
    value.split_once('/').is_some_and(|(scope, name)| {
        if scope == CONNECTION_SCOPE {
            valid_binding(name)
        } else {
            (scope == FRONT_SCOPE || wasmkeep_runtime::is_identifier(scope))
                && wasmkeep_server::env::valid_name(name)
        }
    })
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
    recreated: bool,
    target: String,
    step: Option<Step>,
}

/// Only an explicit command flag can bypass the record on a real bucket.
#[derive(Clone, Copy, Debug)]
pub enum Recording<'a> {
    Operator(Option<&'a str>),
    WithoutRecord,
}

/// A single request. The app is absent for cluster commands.
pub struct Change {
    bucket: Arc<dyn ObjectStore>,
    base: Path,
    scope: String,
    operation: Operation,
    operator: Option<String>,
    without_record: bool,
    intent: OnceCell<Path>,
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
                Self::Operator(name) => name.map(str::to_owned),
                Self::WithoutRecord => None,
            },
            without_record: matches!(self, Self::WithoutRecord),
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
        Ok(Path::parse(format!("{}/{}", self.base, self.scope))?)
    }

    async fn start(&self, target: &str) -> Result<Path, String> {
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
        match self.create(&path, body).await {
            Ok(()) => Ok(path),
            // This request alone uses the key. A retry can find its own write.
            Err(object_store::Error::AlreadyExists { path: existing, .. })
                if existing == path.as_ref() =>
            {
                Ok(path)
            }
            Err(e) => {
                let why = wasmkeep_server::secret_store::bucket_description(&e);
                let mut message = format!("cannot create {path} ({why}). Change refused.");
                if matches!(e, object_store::Error::PermissionDenied { .. }) {
                    message.push_str(" Need s3:PutObject with If-None-Match: *.");
                    if !matches!(self.operation, Operation::AssetsCollect(_)) {
                        message
                            .push_str(" In an emergency only, --without-record leaves no record.");
                    }
                }
                Err(message)
            }
        }
    }

    /// Wrap a command that has no switch of its own. The future is first
    /// polled after create succeeds. Dropping it leaves just the intent.
    pub async fn run<T>(
        &self,
        action: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        self.before(Target::Other)
            .await
            .map_err(anyhow::Error::msg)?;
        let result = action.await;
        self.finish(&result).await;
        result
    }

    /// For a command with an acceptance point of its own, call this once
    /// on return. Before acceptance (e.g. a declined preview) it does nothing.
    pub async fn finish<T>(&self, result: &anyhow::Result<T>) {
        let Some(intent) = self.intent.get() else {
            return;
        };
        let body = {
            let progress = self.progress();
            let time = DateTime::<Utc>::from(SystemTime::now()).timestamp_millis();
            let (outcome, step) = match (result, progress.step) {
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
        if self.without_record {
            return Ok(());
        }
        let lines = target_lines(target);
        self.intent.get_or_try_init(|| self.start(&lines)).await?;
        // Each proposal has its own progress, even after a first switch
        // across a recreation. Keep the fact that we removed a tombstone.
        let mut progress = self.progress();
        progress.target = lines;
        progress.step = None;
        Ok(())
    }

    fn step(&self, step: Step) {
        let mut progress = self.progress();
        progress.recreated |= matches!(step, Step::Recreated);
        progress.step = Some(step);
    }
}
