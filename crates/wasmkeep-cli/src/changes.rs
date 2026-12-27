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
const DENIED: &str = "cannot save the intent. Need create (s3:PutObject with If-None-Match: *) under changes/. Change refused";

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

    fn details(&self) -> Result<String, &'static str> {
        let mut out = String::new();
        match self {
            Self::AssetsCollect(seconds) => out.push_str(&format!("retention_seconds {seconds}\n")),
            Self::Set(set) | Self::Unset(set) | Self::Reset(set) => {
                for (scope, names) in set {
                    for name in names {
                        let qualified = format!("{scope}/{name}");
                        if !valid_secret(&qualified) {
                            return Err("invalid secret scope or name. Change refused");
                        }
                        out.push_str(&format!("secret {qualified}\n"));
                    }
                }
            }
            _ => {}
        }
        Ok(out)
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

fn valid_scope(s: &str) -> bool {
    s == CLUSTER
        || s.split_once('/')
            .is_some_and(|(t, a)| [t, a].iter().all(|s| label(s) && !matches!(*s, "." | "..")))
}

fn identity(flag: Option<&str>) -> Result<(String, &'static str), &'static str> {
    let (name, source) = if let Some(name) = flag {
        (name.to_owned(), "flag")
    } else if let Some(name) = std::env::var_os("WASMKEEP_OPERATOR") {
        (name.into_string().unwrap_or_default(), "environment")
    } else {
        let name = ["LOGNAME", "USER", "USERNAME"]
            .into_iter()
            .find_map(|k| std::env::var(k).ok().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| "unknown".into());
        (name, "login")
    };
    if !label(&name) {
        return Err("invalid operator. Give --operator NAME with letters, digits, spaces or ._@+-");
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
    if label(&name) { name } else { "unknown".into() }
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

fn target_lines(target: Target<'_>) -> Result<String, &'static str> {
    let mut text = String::new();
    let mut version = |key: &str, value: &str| -> Result<(), &'static str> {
        if !label(value) {
            return Err("invalid version in change. Change refused");
        }
        text.push_str(&format!("{key} {value}\n"));
        Ok(())
    };
    let (from, to) = match target {
        Target::Other => return Ok(text),
        Target::Deploy {
            from,
            version: to,
            seq,
            copy_of,
        } => {
            if let Some(c) = from {
                version("version_from", &c.version)?;
            }
            version("version_to", to)?;
            if let Some(old) = copy_of {
                version("copy_of", old)?;
            }
            (from.map(|c| c.seq), seq)
        }
        Target::Secrets { from, to } => (from, to),
    };
    if let Some(from) = from {
        text.push_str(&format!("sequence_from {from}\n"));
    }
    text.push_str(&format!("sequence_to {to}\n"));
    Ok(text)
}

#[derive(Default)]
struct Progress {
    recreated: bool,
    target: String,
    step: Option<Step>,
}

struct Intent {
    path: Path,
    time: DateTime<Utc>,
}

/// A single request. The app is absent for cluster commands.
pub struct Change {
    bucket: Arc<dyn ObjectStore>,
    folder: Path,
    scope: String,
    operation: Operation,
    operator: Option<String>,
    intent: OnceCell<Intent>,
    progress: Mutex<Progress>,
}

impl std::fmt::Debug for Change {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Change")
            .field("operation", &self.operation.word())
            .finish_non_exhaustive()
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
        let scope = app.map_or_else(|| CLUSTER.to_owned(), |(t, a)| format!("{t}/{a}"));
        let folder = scope
            .split('/')
            .fold(root(prefix), |p, part| p.join(part.to_owned()));
        Arc::new(Self {
            bucket: Arc::clone(bucket),
            folder,
            scope,
            operation,
            operator: operator.map(str::to_owned),
            intent: OnceCell::new(),
            progress: Mutex::default(),
        })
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

    async fn start(&self, target: &str) -> Result<Intent, &'static str> {
        if !valid_scope(&self.scope) {
            return Err("invalid app in change. Change refused");
        }
        let (operator, source) = identity(self.operator.as_deref())?;
        let time = DateTime::<Utc>::from(SystemTime::now());
        let ms = time.timestamp_millis();
        let id = wasmkeep_cluster::control::new_request_id();
        let path = self.folder.clone().join(format!("{ms:020}-{id}"));
        let body = format!(
            "{HEADER}\ntime {ms}\napp {}\noperation {}\noperator {operator}\nsource {source}\nmachine {}\ncli {}\nrequest {id}\n{}{target}",
            self.scope,
            self.operation.word(),
            machine(),
            wasmkeep_server::VERSION,
            self.operation.details()?
        );
        if body.len() > LIMIT {
            return Err("intent too large. Change refused");
        }
        self.create(&path, body).await.map_err(|_| DENIED)?;
        Ok(Intent { path, time })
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
            let outcome = match (result, progress.step) {
                (Ok(_), _) => "ok".to_owned(),
                (_, Some(Step::Switching)) => "unknown".to_owned(),
                (_, Some(Step::Switched(stage))) => format!("switched, then failed at {stage}"),
                _ => "failed".to_owned(),
            };
            let mut body = format!("{HEADER}\noutcome {outcome}\n{}", progress.target);
            if progress.recreated {
                body.push_str("recreated yes\n");
            }
            if let Err(e) = result {
                body.push_str(&format!("error {}\n", kind(e)));
            }
            body
        };
        let saved = match Path::parse(format!("{}.end", intent.path)) {
            Ok(end) => self.create(&end, body).await.is_ok(),
            Err(_) => false,
        };
        if !saved {
            eprintln!(
                "warning: could not save the outcome under changes/. Check create permission. The command result stands."
            );
        }
        let _ = self.prune(intent.time).await;
    }

    async fn prune(&self, now: DateTime<Utc>) -> object_store::Result<()> {
        let Some(before) = now.checked_sub_months(Months::new(13)) else {
            return Ok(());
        };
        let mut listed = self.bucket.list(Some(&self.folder));
        let mut removed = 0;
        while let Some(meta) = listed.try_next().await? {
            let Some(file) = meta
                .location
                .as_ref()
                .strip_prefix(self.folder.as_ref())
                .and_then(|s| s.strip_prefix('/'))
            else {
                continue;
            };
            if let Some((time, _)) = key_parts(file.strip_suffix(".end").unwrap_or(file))
                && time < before.timestamp_millis()
            {
                self.bucket.delete(&meta.location).await?;
                removed += 1;
                if removed == 100 {
                    break;
                }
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
    async fn before(&self, target: Target<'_>) -> Result<(), &'static str> {
        let lines = target_lines(target)?;
        self.intent.get_or_try_init(|| self.start(&lines)).await?;
        self.progress().target = lines;
        Ok(())
    }

    fn step(&self, step: Step) {
        let mut progress = self.progress();
        progress.recreated |= matches!(step, Step::Recreated);
        progress.step = Some(step);
    }
}
