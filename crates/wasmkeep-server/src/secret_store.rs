//! An app's sealed secrets in the bucket ([ADR 0016](../../../docs/adr/0016-secrets-in-the-bucket.md)):
//!
//! ```text
//! apps/<tenant>/<app>/secrets/<seq:016x>   # sealed, immutable, conditional create
//! apps/<tenant>/<app>/secrets/current      # "<seq:016x>\n"
//! ```
//!
//! A change lists the objects and reads `current`, takes the next `seq`
//! after both (an object left by a command that died before moving
//! `current` is skipped, never reused), applies the change to the current
//! set, creates the new object, then moves `current` conditionally. A race
//! lost at either write starts over, so a concurrent change is never lost.

use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{
    ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, PutPayload, UpdateVersion,
};

use crate::secrets::{self, Place, SecretSet, SecretsError, SecretsKey};

/// How long a sealed object is kept after it stopped being current (the
/// one before `current` is always kept, for a node that read `current` just
/// before it moved).
pub const RETENTION: Duration = Duration::from_secs(3600);
/// Attempts at a change before giving up on a busy app.
const ATTEMPTS: usize = 16;

/// Why reading or changing an app's secrets failed. Bucket diagnostics
/// constructed here retain error categories, never opaque provider text.
#[derive(Debug, thiserror::Error)]
pub enum SecretStoreError {
    /// The bucket refused or did not answer.
    #[error("bucket: {0}")]
    Bucket(String),
    /// `current` or an object is not what this format writes.
    #[error("corrupt {0}")]
    Corrupt(String),
    /// `current` names an object that is not there.
    #[error("secrets/{0} is missing")]
    Missing(String),
    /// Sealing or opening failed.
    #[error("secrets/{0}: {1}")]
    Sealed(String, SecretsError),
    /// Other changes kept winning the race.
    #[error("the app's secrets kept changing; try again")]
    Busy,
}

fn bucket(e: object_store::Error) -> SecretStoreError {
    SecretStoreError::Bucket(bucket_description(&e))
}

/// Provider errors can contain response bodies, URLs and credential-provider
/// diagnostics. Keep the typed category without retaining their payloads,
/// including in Debug output and the follower's direct Bucket logging.
pub fn bucket_description(e: &object_store::Error) -> String {
    let category = match e {
        object_store::Error::NotFound { .. } => "object not found",
        object_store::Error::InvalidPath { .. } => "invalid object path",
        object_store::Error::NotSupported { .. } => "operation not supported",
        object_store::Error::AlreadyExists { .. } => "object already exists",
        object_store::Error::Precondition { .. } => "request precondition failed",
        object_store::Error::NotModified { .. } => "object not modified",
        object_store::Error::NotImplemented { .. } => "operation not implemented",
        object_store::Error::PermissionDenied { .. } => "permission denied",
        object_store::Error::Unauthenticated { .. } => "authentication failed",
        object_store::Error::UnknownConfigurationKey { .. } => "invalid provider configuration",
        _ => {
            return match request_failure(e) {
                Some(why) => format!("provider request failed: {why}"),
                None => "provider request failed".into(),
            };
        }
    };
    category.into()
}

/// Whether a delete was refused for want of permission. S3 answers a delete
/// of several objects at once, which is how `object_store` deletes one too,
/// with a 200 and an error for each object, so it is no `PermissionDenied`;
/// nor does `object_store` export that error. Its text ends with S3's own code.
pub(crate) fn is_denied_delete(e: &object_store::Error) -> bool {
    let mut next = std::error::Error::source(e);
    while let Some(cause) = next {
        let text = cause.to_string();
        if text.starts_with("DeleteObjects request failed for key ")
            && text.ends_with("(code: AccessDenied)")
        {
            return true;
        }
        next = cause.source();
    }
    matches!(e, object_store::Error::PermissionDenied { .. })
}

/// Why a request to the provider failed, for an operator to act on: fixed
/// text and an HTTP status, never the provider's own words. Without it a
/// wrong endpoint, a timeout and a 503 all read the same.
fn request_failure(e: &object_store::Error) -> Option<String> {
    use object_store::client::{HttpError, HttpErrorKind};

    // `object_store` does not export the error that holds the status; its
    // text starts with these words, and only the digits after are kept.
    const STATUS: &str = "Server returned non-2xx status code: ";
    const REDIRECT: &str = "Received redirect without LOCATION";
    let mut next = std::error::Error::source(e);
    while let Some(cause) = next {
        if let Some(http) = cause.downcast_ref::<HttpError>() {
            return Some(
                match http.kind() {
                    HttpErrorKind::Connect => "cannot connect to the endpoint",
                    HttpErrorKind::Timeout => "timed out",
                    HttpErrorKind::Interrupted => "the connection was interrupted",
                    HttpErrorKind::Decode => "the response could not be decoded",
                    _ => "the request could not be completed",
                }
                .into(),
            );
        }
        let text = cause.to_string();
        if text.starts_with(REDIRECT) {
            return Some("redirected, which usually means a wrong region".into());
        }
        if let Some(status) = text
            .strip_prefix(STATUS)
            .and_then(|rest| rest.get(..3))
            .filter(|code| code.bytes().all(|b| b.is_ascii_digit()))
        {
            return Some(format!("HTTP {status}"));
        }
        next = cause.source();
    }
    None
}

/// One sealed object, as listed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Listed {
    /// Its `seq`.
    pub seq: u64,
    /// When it was written, by the bucket's clock (ms since the epoch).
    pub written_ms: u64,
}

/// What [`SecretStore::retire_other_keys`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retired {
    /// Objects sealed with another key, deleted.
    pub deleted: usize,
    /// Objects it left that the kept key may not have sealed: sealed with
    /// another key above `current` (a command still running, or one that
    /// died before moving `current`), or unparseable.
    pub left: usize,
}

/// An app's secrets in the bucket.
#[derive(Debug, Clone)]
pub struct SecretStore {
    recorder: Option<Arc<dyn crate::operator::Recorder>>,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    tenant: String,
    app: String,
}

impl SecretStore {
    /// App `tenant/app` under the bucket key prefix `prefix` (may be empty;
    /// slashes around it are ignored).
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str, tenant: &str, app: &str) -> Self {
        Self {
            recorder: None,
            // Counted for the metrics page, like the app's deploy reads:
            // `serve` polls `secrets/current` every few seconds.
            store: crate::counted_store::for_app(store, prefix, tenant, app),
            prefix: prefix.trim_matches('/').to_owned(),
            tenant: tenant.to_owned(),
            app: app.to_owned(),
        }
    }

    /// Attach a recorder for one operator mutation, including its retries.
    #[must_use]
    pub fn for_operator(mut self, recorder: Arc<dyn crate::operator::Recorder>) -> Self {
        self.recorder = Some(recorder);
        self
    }

    fn place(&self) -> Place<'_> {
        Place::new(&self.prefix, &self.tenant, &self.app)
    }

    fn base(&self) -> String {
        let prefix = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", self.prefix)
        };
        format!("{prefix}apps/{}/{}/secrets", self.tenant, self.app)
    }

    fn path(&self, name: &str) -> StorePath {
        StorePath::from(format!("{}/{name}", self.base()))
    }

    /// The `seq` `current` names, with its version for a conditional
    /// replace; `None` if the app has no secrets yet.
    pub async fn current(&self) -> Result<Option<(u64, UpdateVersion)>, SecretStoreError> {
        match self.store.get(&self.path("current")).await {
            Ok(r) => {
                let version = UpdateVersion {
                    e_tag: r.meta.e_tag.clone(),
                    version: r.meta.version.clone(),
                };
                let bytes = crate::apps::bounded_bytes(r, 17)
                    .await
                    .map_err(bucket)?
                    .ok_or_else(|| SecretStoreError::Corrupt("secrets/current".into()))?;
                let seq = std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|t| t.strip_suffix('\n'))
                    .and_then(secrets::parse_object_name)
                    .ok_or_else(|| SecretStoreError::Corrupt("secrets/current".into()))?;
                Ok(Some((seq, version)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(bucket(e)),
        }
    }

    /// Every sealed object, in `seq` order. Other keys are ignored.
    pub async fn list(&self) -> Result<Vec<Listed>, SecretStoreError> {
        let base = StorePath::from(self.base());
        let metas: Vec<_> = self
            .store
            .list(Some(&base))
            .try_collect()
            .await
            .map_err(bucket)?;
        let mut out: Vec<Listed> = metas
            .iter()
            .filter_map(|m| {
                let seq = secrets::parse_object_name(m.location.filename()?)?;
                let written_ms = u64::try_from(m.last_modified.timestamp_millis()).unwrap_or(0);
                Some(Listed { seq, written_ms })
            })
            .collect();
        out.sort_by_key(|l| l.seq);
        Ok(out)
    }

    /// Opens object `seq` with whichever of `keys` sealed it. An object
    /// larger than [`secrets::MAX_OBJECT`] is refused before it is read.
    pub async fn read(&self, keys: &[SecretsKey], seq: u64) -> Result<SecretSet, SecretStoreError> {
        let name = secrets::object_name(seq);
        let bytes = match self.fetch(&self.path(&name)).await? {
            Fetched::Gone => return Err(SecretStoreError::Missing(name)),
            Fetched::TooLarge => {
                return Err(SecretStoreError::Sealed(name, SecretsError::TooLarge));
            }
            Fetched::Bytes(bytes) => bytes,
        };
        secrets::open(keys, &self.place(), seq, &bytes)
            .map_err(|e| SecretStoreError::Sealed(name, e))
    }

    /// The set `current` names (empty if none), and its `seq`.
    pub async fn read_current(
        &self,
        keys: &[SecretsKey],
    ) -> Result<(Option<u64>, SecretSet), SecretStoreError> {
        match self.current().await? {
            Some((seq, _)) => Ok((Some(seq), self.read(keys, seq).await?)),
            None => Ok((None, SecretSet::default())),
        }
    }

    /// Applies `change` to the current set (opened with `keys`), seals the
    /// result with `seal_with` as the next `seq` and makes it current.
    /// Returns the new `seq`. `change` may run more than once (a lost race
    /// starts over on the newer set).
    pub async fn change<F, E>(
        &self,
        keys: &[SecretsKey],
        seal_with: &SecretsKey,
        mut change: F,
    ) -> Result<Result<u64, E>, SecretStoreError>
    where
        F: FnMut(&mut SecretSet) -> Result<(), E>,
    {
        for _ in 0..ATTEMPTS {
            let read = self.current().await?;
            let mut set = match &read {
                Some((seq, _)) => self.read(keys, *seq).await?,
                None => SecretSet::default(),
            };
            if let Err(e) = change(&mut set) {
                return Ok(Err(e));
            }
            if let Some(seq) = self.write(read, seal_with, &set).await? {
                return Ok(Ok(seq));
            }
        }
        Err(SecretStoreError::Busy)
    }

    /// Writes `set` as the next `seq` without opening the current one (a
    /// lost key: ADR 0016, `reset`).
    pub async fn reset(
        &self,
        seal_with: &SecretsKey,
        set: &SecretSet,
    ) -> Result<u64, SecretStoreError> {
        for _ in 0..ATTEMPTS {
            let read = self.current().await?;
            if let Some(seq) = self.write(read, seal_with, set).await? {
                return Ok(seq);
            }
        }
        Err(SecretStoreError::Busy)
    }

    /// One attempt: the next `seq` after every listed object and `current`,
    /// a conditional create, a conditional move of `current`. `None`: a race
    /// was lost, start over.
    async fn write(
        &self,
        read: Option<(u64, UpdateVersion)>,
        seal_with: &SecretsKey,
        set: &SecretSet,
    ) -> Result<Option<u64>, SecretStoreError> {
        let highest = self.list().await?.last().map_or(0, |l| l.seq);
        let current = read.as_ref().map_or(0, |(s, _)| *s);
        let next = highest.max(current) + 1;
        let name = secrets::object_name(next);
        let sealed = secrets::seal(seal_with, &self.place(), next, set)
            .map_err(|e| SecretStoreError::Sealed(name.clone(), e))?;
        use crate::operator::{Step, Target};
        if let Some(recorder) = &self.recorder {
            recorder
                .before(Target::Secrets {
                    from: read.as_ref().map(|r| r.0),
                    to: next,
                })
                .await
                .map_err(SecretStoreError::Bucket)?;
        }
        let create = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self
            .store
            .put_opts(&self.path(&name), PutPayload::from(sealed), create)
            .await
        {
            Ok(_) => {}
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => {
                return Ok(None);
            }
            Err(e) => return Err(bucket(e)),
        }
        let mode = match read {
            None => PutMode::Create,
            Some((_, version)) => PutMode::Update(version),
        };
        let swap = PutOptions {
            mode,
            ..PutOptions::default()
        };
        let body = PutPayload::from(format!("{name}\n").into_bytes());
        let step = |stage| {
            if let Some(recorder) = &self.recorder {
                recorder.step(stage);
            }
        };
        step(Step::Switching);
        match self.store.put_opts(&self.path("current"), body, swap).await {
            Ok(_) => {}
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => {
                // The client may have resent a switch that landed. Only
                // this writer created next. A failed read settles nothing.
                match self.current().await? {
                    Some((seq, _)) if seq == next => {}
                    // A later writer could have replaced our switch.
                    Some((seq, _)) if seq > next => return Ok(None),
                    _ => {
                        step(Step::Conflict);
                        return Ok(None);
                    }
                }
            }
            Err(e) => return Err(bucket(e)),
        }
        // Nodes read secrets/current when the app's marker changes.
        step(Step::Switched("change-marker"));
        match crate::apps::announce_change(
            self.store.as_ref(),
            &self.prefix,
            &self.tenant,
            &self.app,
        )
        .await
        {
            Ok(()) => Ok(Some(next)),
            Err(e) => Err(SecretStoreError::Bucket(format!(
                "seq {next} is current; only the write of the app's change marker failed \
                     ({}), so its nodes may take up to a minute to open it",
                bucket_description(&e)
            ))),
        }
    }

    /// Deletes sealed objects no node needs any more. Kept: `current`, the
    /// one before it, and any that stopped being current (timed by its
    /// successor's write) or was written above `current` (by a command that
    /// may still be running) less than `retention` ago. Returns how many
    /// were deleted.
    ///
    /// Ages are told by the bucket's clock ([`Self::bucket_now`]), never by
    /// the caller's: one that runs ahead would delete what a command beside
    /// it has just written and not yet made current.
    pub async fn delete_old(&self, retention: Duration) -> Result<usize, SecretStoreError> {
        let now_ms = self.bucket_now().await?;
        self.delete_old_at(now_ms, retention).await
    }

    /// A lower bound of the bucket's clock now, in ms: the stamp of a probe
    /// object this writes (outside every app, removed after). A stamp is
    /// never later than its write, so nothing reads as older than it is.
    ///
    /// # Errors
    /// The bucket did not take the probe, or did not show it.
    pub async fn bucket_now(&self) -> Result<u64, SecretStoreError> {
        let slash = if self.prefix.is_empty() { "" } else { "/" };
        let probe = StorePath::from(format!(
            "{}{slash}probe/clock/{}",
            self.prefix,
            wasmkeep_cluster::control::new_request_id()
        ));
        self.store
            .put(&probe, PutPayload::from_static(b"wasmkeep clock probe\n"))
            .await
            .map_err(bucket)?;
        let read = self.store.head(&probe).await;
        // Best effort: a probe left behind is outside every app.
        let _ = self.store.delete(&probe).await;
        let stamp = read.map_err(bucket)?.last_modified.timestamp_millis();
        Ok(u64::try_from(stamp).unwrap_or(0))
    }

    /// [`Self::delete_old`] at `now_ms` of the bucket's clock.
    async fn delete_old_at(
        &self,
        now_ms: u64,
        retention: Duration,
    ) -> Result<usize, SecretStoreError> {
        let Some((current, _)) = self.current().await? else {
            return Ok(0);
        };
        let listed = self.list().await?;
        let retention = u64::try_from(retention.as_millis()).unwrap_or(u64::MAX);
        let old = |written: u64| now_ms.saturating_sub(written) > retention;
        let previous = listed.iter().rev().find(|l| l.seq < current).map(|l| l.seq);
        let mut doomed = Vec::new();
        for (i, l) in listed.iter().enumerate() {
            let delete = if l.seq == current || Some(l.seq) == previous {
                false
            } else if l.seq < current {
                // Its successor's write is when it stopped being current.
                listed.get(i + 1).is_some_and(|next| old(next.written_ms))
            } else {
                old(l.written_ms)
            };
            if delete {
                doomed.push(l.seq);
            }
        }
        for seq in &doomed {
            match self
                .store
                .delete(&self.path(&secrets::object_name(*seq)))
                .await
            {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(bucket(e)),
            }
        }
        Ok(doomed.len())
    }

    /// The last step of a key change: deletes the sealed objects another
    /// key sealed, so the old key opens nothing left in the bucket.
    /// Refused unless `current` opens with `key`; `current` is never
    /// deleted. Another key's objects:
    ///
    /// - below `current` are deleted, except the one just before it while
    ///   `current` is younger than `grace` (a node starting, a backup or a
    ///   command that read `current` just before it moved);
    /// - above `current` (a command still running, or one that stopped
    ///   before moving `current`) are deleted once older than `retention`,
    ///   as [`SecretStore::delete_old`] times them.
    ///
    /// Everything else of another key's, and every object that cannot be
    /// parsed or is too large to be one, is left and counted. Without
    /// `current`, nothing is deleted.
    ///
    /// `now_ms` is the bucket's clock ([`Self::bucket_now`]), not the
    /// caller's: the objects' ages are held against it.
    pub async fn retire_other_keys(
        &self,
        key: &SecretsKey,
        now_ms: u64,
        retention: Duration,
        grace: Duration,
    ) -> Result<Retired, SecretStoreError> {
        let current = self.current().await?.map(|(seq, _)| seq);
        self.retire_from(key, current, now_ms, retention, grace)
            .await
    }

    /// [`SecretStore::retire_other_keys`] with `current` as read before.
    async fn retire_from(
        &self,
        key: &SecretsKey,
        current: Option<u64>,
        now_ms: u64,
        retention: Duration,
        grace: Duration,
    ) -> Result<Retired, SecretStoreError> {
        if let Some(current) = current {
            self.read(std::slice::from_ref(key), current).await?;
        }
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let older = |written: u64, by: Duration| now_ms.saturating_sub(written) > ms(by);
        let listed = self.list().await?;
        let previous = current.and_then(|c| listed.iter().rev().find(|l| l.seq < c));
        // While `current` is young, the one before it may still be read.
        let in_grace = current.is_some_and(|c| {
            listed
                .iter()
                .find(|l| l.seq == c)
                .is_none_or(|l| !older(l.written_ms, grace))
        });
        let mut retired = Retired::default();
        for l in &listed {
            if Some(l.seq) == current {
                continue;
            }
            let path = self.path(&secrets::object_name(l.seq));
            let bytes = match self.fetch(&path).await? {
                Fetched::Gone => continue,
                Fetched::TooLarge => {
                    retired.left += 1;
                    continue;
                }
                Fetched::Bytes(bytes) => bytes,
            };
            let Ok(id) = secrets::sealed_with(&bytes) else {
                retired.left += 1;
                continue;
            };
            if id == key.id() {
                continue;
            }
            let delete = match current {
                None => false,
                Some(c) if l.seq > c => older(l.written_ms, retention),
                Some(_) => !(in_grace && previous == Some(l)),
            };
            if !delete {
                retired.left += 1;
                continue;
            }
            match self.store.delete(&path).await {
                Ok(()) => retired.deleted += 1,
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(bucket(e)),
            }
        }
        Ok(retired)
    }

    /// An object's bytes, unless it is gone or too large to be one.
    async fn fetch(&self, path: &StorePath) -> Result<Fetched, SecretStoreError> {
        match self.store.get(path).await {
            Ok(r) => Ok(
                match crate::apps::bounded_bytes(r, secrets::MAX_OBJECT)
                    .await
                    .map_err(bucket)?
                {
                    Some(bytes) => Fetched::Bytes(bytes),
                    None => Fetched::TooLarge,
                },
            ),
            Err(object_store::Error::NotFound { .. }) => Ok(Fetched::Gone),
            Err(e) => Err(bucket(e)),
        }
    }
}

enum Fetched {
    Gone,
    TooLarge,
    Bytes(Vec<u8>),
}

/// How long a node may go without opening the set `current` names before
/// it stops running the app's actors (ADR 0016).
pub const STALE_AFTER: Duration = Duration::from_secs(30);

impl SecretStore {
    /// Follows `current` every `period` and swaps each newer set into
    /// `service`. `opened` is the `seq` already applied at start;
    /// `stale_after` is [`STALE_AFTER`] outside tests.
    ///
    /// - An object this node cannot open (no key, another key, altered,
    ///   too large) blocks it at once: it refuses the app's events and hands
    ///   its actors over (`ActorService::set_secrets_blocked`).
    /// - A newer set it cannot reach (the named object missing, or `current`
    ///   naming a lower `seq` than one already opened, or an unreadable
    ///   `current` or object while the bucket answers) blocks it after
    ///   `stale_after`.
    /// - A bucket outage changes nothing: every node shares it, and leases
    ///   stop anyway.
    pub async fn follow(
        self,
        service: crate::ActorService,
        keys: Vec<SecretsKey>,
        mut opened: Option<u64>,
        period: Duration,
        stale_after: Duration,
    ) {
        let mut stale_since: Option<tokio::time::Instant> = None;
        let mut warned_lower: Option<u64> = None;
        // On the app's change marker, `current` is read
        // only after the deploy follower read the marker and then the
        // app's keys (`AppReads`): at a change, at start and every minute.
        // A read that left something to retry (a bucket outage, a newer
        // set not reachable yet, an unreadable `current`) is made again
        // every period, as below the floor, so a stale set still blocks
        // after `stale_after`; so is every read while the deploy follower
        // has not read the marker for two periods (held up in a long
        // compile, say).
        let reads = service.app_reads();
        let mut settled_at: Option<u64> = None;
        reads.set_secrets_follower();
        let mut passed: Option<u64> = None;
        loop {
            // The pass for the reads up to `passed` is over (every path
            // below ends here): the deploy follower may apply its version.
            if let Some(count) = passed {
                reads.secrets_passed(count);
            }
            // Each read of the app's keys by the deploy follower wakes this
            // one: a secret set just before a deploy that requires it is
            // open on this node as the deploy is, not a period later.
            tokio::select! {
                () = tokio::time::sleep(period) => {}
                () = reads.read_made() => {}
            }
            let read_at = reads.reads();
            passed = Some(read_at);
            if reads.on_marker()
                && settled_at == Some(read_at)
                && reads.marker_read_within(period * 2)
            {
                continue;
            }
            let current = match self.current().await {
                Ok(current) => current,
                // The bucket did not answer: every node shares that, and
                // leases stop anyway. Keep the last set.
                Err(SecretStoreError::Bucket(e)) => {
                    tracing::debug!(error = %e, "reading the app's secrets failed; keeping the last set");
                    continue;
                }
                // `current` answered with something unreadable.
                Err(e) => {
                    tracing::warn!(error = %e, "secrets/current is unreadable");
                    if stale(&mut stale_since, stale_after) {
                        service.set_secrets_blocked(true);
                    }
                    continue;
                }
            };
            let Some((seq, _)) = current else {
                // Deleted: keep the set this node has.
                stale_since = None;
                service.set_secrets_blocked(false);
                settled_at = Some(read_at);
                continue;
            };
            if opened == Some(seq) {
                stale_since = None;
                service.set_secrets_blocked(false);
                settled_at = Some(read_at);
                continue;
            }
            if opened.is_some_and(|o| seq < o) {
                if warned_lower != Some(seq) {
                    warned_lower = Some(seq);
                    tracing::warn!(seq, opened = ?opened, "secrets/current names an older seq than this node opened; refused (after restoring the bucket from a backup, restart the nodes)");
                }
            } else {
                match self.read(&keys, seq).await {
                    Ok(set) => {
                        service.apply_secrets(set);
                        opened = Some(seq);
                        stale_since = None;
                        service.set_secrets_blocked(false);
                        tracing::info!(seq, "secrets updated");
                        settled_at = Some(read_at);
                        continue;
                    }
                    // Deleted after a newer `current` was written, or not
                    // readable although `current` just answered: read
                    // `current` again next round, and block if it lasts.
                    Err(SecretStoreError::Missing(name)) => {
                        tracing::debug!(%name, "the named secrets object is gone; reading current again");
                    }
                    Err(SecretStoreError::Bucket(e)) => {
                        tracing::warn!(error = %e, "the current secrets object cannot be read");
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "cannot open the app's current secrets");
                        service.set_secrets_blocked(true);
                        settled_at = Some(read_at);
                        continue;
                    }
                }
            }
            if stale(&mut stale_since, stale_after) {
                service.set_secrets_blocked(true);
            }
        }
    }
}

/// Starts or reads the stale timer: whether it has run past `after`.
fn stale(since: &mut Option<tokio::time::Instant>, after: Duration) -> bool {
    since
        .get_or_insert_with(tokio::time::Instant::now)
        .elapsed()
        >= after
}

/// Every app under `prefix` that has secrets (`tenant/app`), for changing
/// the key of all of them.
pub async fn apps_with_secrets(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Vec<(String, String)>, SecretStoreError> {
    let prefix = prefix.trim_matches('/');
    let root = if prefix.is_empty() {
        StorePath::from("apps")
    } else {
        StorePath::from(format!("{prefix}/apps"))
    };
    let mut out = Vec::new();
    let tenants = store
        .list_with_delimiter(Some(&root))
        .await
        .map_err(bucket)?;
    for tenant in tenants.common_prefixes {
        let apps = store
            .list_with_delimiter(Some(&tenant))
            .await
            .map_err(bucket)?;
        for app in apps.common_prefixes {
            let (Some(t), Some(a)) = (tenant.filename(), app.filename()) else {
                continue;
            };
            let found = SecretStore::new(Arc::clone(store), prefix, t, a);
            if found.current().await?.is_some() {
                out.push((t.to_owned(), a.to_owned()));
            }
        }
    }
    out.sort();
    Ok(out)
}

#[cfg(test)]
mod tests;
