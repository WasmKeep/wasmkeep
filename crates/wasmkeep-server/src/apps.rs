//! Deploying actor classes through the bucket, and nodes following the
//! deployed version (ADR 0008).
//!
//! ```text
//! apps/<tenant>/<app>/<version>/<class>.wasm   as uploaded, immutable
//! apps/<tenant>/<app>/<version>/<class>.config plain configuration, immutable
//! apps/<tenant>/<app>/<version>/_front.wasm    the front (ADR 0023), immutable
//! apps/<tenant>/<app>/<version>/_front.config  its plain configuration, immutable
//! apps/<tenant>/<app>/<version>/manifest       previous, classes, rules, config digests, jobs
//! apps/<tenant>/<app>/current                  "<version> <seq>"; If-Match only
//! ```
//!
//! A version is its classes with their access rules and plain
//! configuration (ADR 0013): they change together, and every version's
//! directory holds all of it. Its id is drawn for it and never used again
//! (#578): a deploy writes a new directory, and so does a rollback, which
//! copies the version it goes back to.
//!
//! `seq` increases with every change of `current`, rollbacks included. Each
//! actor's database records the highest `seq` that ran an event on it, and a
//! node behind that refuses the actor instead of running older code.

pub mod jobs;
pub mod limits;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use wasmkeep_cluster::restore_fence::{marker_matches, start_allowed};

use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};
use sha2::{Digest, Sha256};
use wasmkeep_runtime::Runtime;
use wasmkeep_storage::private;

mod assets_deploy;
#[cfg(test)]
mod assets_tests;
mod collect;
mod delete;
mod deploy;
mod diff;
mod encrypt;
mod follow;
pub mod hold;
mod lost;
mod manifest;
mod readers;
pub mod restore_lock;
#[cfg(test)]
mod tests;
use crate::access::AccessRules;
use crate::actor::FRONT_CLASS as FRONT;
use crate::env::Vars;
pub use collect::KEEP_PREVIOUS;
pub use delete::fence_app_nodes;
pub use delete::{DeleteApp, LATE_WRITES, delete_app, delete_app_through};
pub use deploy::RollbackPlan;
pub use diff::Diff;
pub use follow::{AppReads, change_marker_fallback, slow_follower_compiles};
pub use manifest::{
    AllowConnection, CONNECTION_KINDS, Changes, Connection, Current, DEFAULT_POOL,
    DEFAULT_TRANSACTION_TIMEOUT_MS, DeployedVersion, FrontChange, MAX_ALLOW_CONNECTION, MAX_BYTES,
    MAX_CONNECTIONS, MAX_MASTER_NAME, MAX_POOL, MAX_POOL_TOTAL, MAX_ROWS,
    MAX_TRANSACTION_TIMEOUT_MS, Manifest, Part, Pooler, RedisMode, StartupSnapshot, Trial, Version,
    VersionFront, allow_connection_from_text, allow_connection_text, format_config,
};
#[cfg(test)]
pub(crate) use readers::skewed;
pub use readers::{Readers, RestoreCheck, bucket_clock_ms, live_nodes};

use diff::Settings;
use follow::read_local_marker;
use manifest::parse_config;

/// Small control records and version manifests have separate budgets from
/// component binaries and per-class configuration.
const MAX_RECORD: usize = 64 * 1024;
const MAX_MANIFEST: usize = 1024 * 1024;

/// Collects at most `limit` bytes from the GET itself. `None` means too
/// large; metadata is an early check, never a substitute for counting the
/// stream. No separate HEAD can race with replacement of the object.
pub(crate) async fn bounded_bytes(
    object: object_store::GetResult,
    limit: usize,
) -> object_store::Result<Option<Vec<u8>>> {
    use futures_util::TryStreamExt as _;
    if object.meta.size > limit as u64 {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    let mut stream = object.into_stream();
    while let Some(chunk) = stream.try_next().await? {
        if chunk.len() > limit - bytes.len() {
            return Ok(None);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Some(bytes))
}

/// Why a deploy, rollback or update failed.
#[derive(Debug, thiserror::Error)]
pub enum DeployError {
    /// A component does not implement the actor world (nothing was uploaded).
    #[error("class {0:?} is not a valid actor: {1}")]
    Invalid(String, String),
    /// The bucket did not answer, or refused a write.
    #[error("bucket: {0}")]
    Bucket(String),
    /// This node could not read its own local copy of an app marker
    /// (`.recreated`, `.restored`): not the bucket's, and not a sign the
    /// app was deleted.
    #[error("local files: {0}")]
    Local(String),
    /// Someone else changed `current` at the same moment; nothing changed.
    #[error("another deploy changed the app at the same time; retry")]
    Conflict,
    /// Nothing is deployed yet, or there is nothing to roll back to.
    #[error("{0}")]
    Nothing(&'static str),
    /// A stored object is not what this version of WasmKeep writes.
    #[error("unreadable {0}")]
    Corrupt(String),
    /// The front given is not one (nothing was uploaded), or front values
    /// were given for a version without a front (ADR 0023).
    #[error("front: {0}")]
    Front(String),
    /// Live nodes of the app do not announce the capability word `wasi3`
    /// (ADR 0048, amendment of 2026-12-05, section 6) while a component of
    /// the version targets WASI 0.3: they run without the experimental
    /// world, or predate it, and could not link it. There is no `--force`.
    #[error(
        "live nodes of {app} do not run WASI 0.3 components ({nodes}), which {what}: start \
         every node of the app with --experimental-wasi-0-3 (0.14 or later) first, then deploy \
         (this check has no --force)"
    )]
    NodesWithoutWasi3 {
        /// `tenant/app`.
        app: String,
        /// Their ids, comma separated.
        nodes: String,
        /// The classes (or `_front`) built for WASI 0.3.
        what: String,
    },
    /// The app was deleted (`wasmkeep app delete`, ADR 0028): its
    /// tombstone is in the bucket.
    #[error(
        "{0} was deleted (wasmkeep app delete): nothing is written for it; to use the name \
         again, deploy with --recreate"
    )]
    Deleted(String),
    /// `wasmkeep app delete` refused, or stopped before the data went
    /// (ADR 0028): why, and what was written.
    #[error("{0}")]
    Refused(String),
    /// A rollback would make these classes more open (ADR 0013).
    #[error("rolling back would reopen {0}; pass --allow-reopen to do it anyway")]
    Reopens(String),
    /// The caller stopped the deploy after seeing its plan
    /// ([`AppRef::deploy_changes_with`]): nothing was written.
    #[error("stopped before the switch: nothing was written")]
    Stopped,
    /// A new app's tenant or app name is outside the grammar.
    #[error(
        "{what} {name:?} must match [a-z][a-z0-9-]{{0,63}} (lowercase letters, digits and \
         '-', starting with a letter) for a new app; apps deployed before keep their names"
    )]
    Name {
        /// `tenant` or `app`.
        what: &'static str,
        /// The name given.
        name: String,
    },
}

/// How a class's plain writes reach the bucket (ADR 0034, section 1): part
/// of the class's version, like its access rule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Writes {
    /// Every event's writes are uploaded before the next event starts:
    /// the behaviour of every release before, and the default.
    #[default]
    Strict,
    /// Opt in: plain writes are uploaded behind the events, one segment in
    /// flight per actor.
    Batched,
    /// Opt in (ADR 0046): a strict class whose waits on the bucket for a
    /// write become waits on another node, the witness, that holds it.
    /// `storage.flush` still waits for the bucket. A tenure without a
    /// witness is strict throughout.
    PeerHeld,
    /// Opt in, a preview (ADR 0067): writes share uploads as in a batched
    /// class, and every answer of the actor waits until the bucket has the
    /// writes it can speak of. `exec-durable` returns once committed on
    /// this node; `storage.flush` still waits for the bucket.
    Gated,
}

impl Writes {
    /// As the project file writes it: `strict`, `batched`, `peer-held` or
    /// `gated`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Batched => "batched",
            Self::PeerHeld => "peer-held",
            Self::Gated => "gated",
        }
    }

    /// Whether the class's commits share uploads behind its events (ADR
    /// 0034): a `batched` class, and a `gated` one (ADR 0067), which is a
    /// batched hold with a gate in front of what leaves the actor.
    #[must_use]
    pub fn shares_uploads(self) -> bool {
        matches!(self, Self::Batched | Self::Gated)
    }

    /// `strict`, `batched`, `peer-held` or `gated`.
    ///
    /// # Errors
    /// Anything else, with what is accepted.
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "strict" => Ok(Self::Strict),
            "batched" => Ok(Self::Batched),
            "peer-held" => Ok(Self::PeerHeld),
            "gated" => Ok(Self::Gated),
            _ => Err(format!(
                "{s:?} is not a mode of writes (strict, batched, peer-held, gated)"
            )),
        }
    }
}

fn bucket(e: impl std::fmt::Display) -> DeployError {
    DeployError::Bucket(e.to_string())
}

// Object store diagnostics can include a signed URL or a response body.
fn provider(e: object_store::Error) -> DeployError {
    bucket(crate::secret_store::bucket_description(&e))
}

/// An object's `Last-Modified`, the bucket's clock, in ms since the epoch.
fn stamp_ms(meta: &object_store::ObjectMeta) -> u64 {
    u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0)
}

/// A deleted app, as `--recreate` found it ready.
struct Deleted {
    /// Its tombstone.
    body: String,
    /// The tombstone's stamp and version.
    seen: object_store::ObjectMeta,
    /// The latest round of deletes of an `app delete`, if there was one.
    round: Option<object_store::ObjectMeta>,
}

/// Where an app lives in the bucket.
#[derive(Debug, Clone)]
pub struct AppRef {
    recorder: Option<Arc<dyn crate::operator::Recorder>>,
    recreate_on_deploy: bool,
    /// See [`AppRef::with_secrets_keys`].
    secrets_keys: Vec<crate::secrets::SecretsKey>,
    /// See [`AppRef::that_is_encrypted`].
    encrypts: bool,
    copy: Option<crate::secrets::SecretsKey>,
    /// Whether this build lets an app begin with encrypted files.
    seals_files: bool,
    /// [`encrypt::QUIET`]. Tests have none.
    quiet: Duration,
    store: Arc<dyn ObjectStore>,
    /// `<prefix>apps/<tenant>/<app>/`
    base: String,
    /// The bucket key prefix, empty or ending in `/`.
    prefix: String,
    tenant: String,
    app: String,
    /// The minor version this writer acts as, when it is not this build's
    /// ([`AppRef::as_version`]).
    writer: Option<wasmkeep_cluster::app_format::floor::Minor>,
    /// See [`AppRef::that_will_record_heads`].
    will_record_heads: bool,
    /// What a collection and [`AppRef::recreate`] send their deletes through
    /// ([`AppRef::with_collector_store`]): `store` unless set.
    deletes: Arc<dyn ObjectStore>,
}

/// The app's tombstone, under `apps/<t>/<a>/` (ADR 0028, section 5).
pub const TOMBSTONE: &str = "deleted";

/// Rewrites the change marker of `tenant/app` under the bucket key
/// `prefix` (`apps/<t>/<a>/changed`, [`wasmkeep_cluster::app_changed`])
/// with a new body. Every writer of `current`, the tombstone, a restore's
/// fence, `recreated`, `restored` or `secrets/current` calls it right
/// after its object, and fails if it fails: a
/// node reads those six only when the marker changed, or once a minute.
///
/// # Errors
/// The bucket's.
pub async fn announce_change(
    store: &dyn ObjectStore,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> Result<(), object_store::Error> {
    let body = wasmkeep_cluster::app_changed::body(&wasmkeep_cluster::control::new_request_id());
    write_marker(store, prefix, (tenant, app), body).await
}

/// [`announce_change`], which also asks the nodes to look again for what is in the clear, or under
/// an older data key, now and not a day after their last clean round (ADR 0051, ADR 0063).
///
/// # Errors
/// The bucket's.
pub async fn ask_to_look_again(
    store: &dyn ObjectStore,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> Result<(), object_store::Error> {
    let id = wasmkeep_cluster::control::new_request_id();
    let body = wasmkeep_cluster::app_changed::body_that_asks_to_look_again(&id);
    write_marker(store, prefix, (tenant, app), body).await
}

/// Enables the recorded-head format at `key` ([`wasmkeep_cluster::app_format::key_of`]),
/// create-only; `Ok(false)` if it was already enabled. Anything else there is an error, never
/// overwritten. That no node of the app is live, nor what one sent still on its way, is the
/// caller's to see to (ADR 0035, section 5).
///
/// # Errors
/// The bucket's, or something else is there.
pub async fn enable_recorded_head(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> Result<bool, DeployError> {
    use wasmkeep_cluster::app_format::{AppFormat, ENABLED_BODY, decode};
    let path = StorePath::from(key);
    let options = object_store::PutOptions {
        mode: object_store::PutMode::Create,
        ..object_store::PutOptions::default()
    };
    let put = store.put_opts(&path, ENABLED_BODY.to_vec().into(), options);
    let created = match put.await {
        Ok(_) => true,
        Err(object_store::Error::AlreadyExists { .. }) => false,
        Err(e) => return Err(bucket(e)),
    };
    let body = store.get(&path).await.map_err(bucket)?;
    let body = body.bytes().await.map_err(bucket)?;
    if decode(Some(&body)) != Ok(AppFormat::RecordedHead) {
        let why = format!("something else is at {key}; nothing overwritten");
        return Err(DeployError::Refused(why));
    }
    Ok(created)
}

/// Writes the app's change marker with a `body` that is another than the last.
async fn write_marker(
    store: &dyn ObjectStore,
    prefix: &str,
    (tenant, app): (&str, &str),
    body: Vec<u8>,
) -> Result<(), object_store::Error> {
    let prefix = prefix.trim_matches('/');
    let prefix = if prefix.is_empty() {
        String::new()
    } else {
        format!("{prefix}/")
    };
    let key = wasmkeep_cluster::app_changed::key(&prefix, tenant, app);
    store
        .put(&StorePath::from(key), PutPayload::from(body))
        .await
        .map(|_| ())
}

/// Left by `deploy --recreate` (the tombstone's body): a node whose local
/// files of the app hold another value removes them before it serves.
pub(crate) const RECREATED: &str = "recreated";

/// The local copy of [`RECREATED`], in the app's folder under the data
/// directory.
const RECREATED_LOCAL: &str = ".recreated";

/// What a node's witness store is told of its app at a start (ADR 0046):
/// the store keeps nothing of an app that was deleted and created again,
/// whose generations start over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WitnessEpoch {
    /// The app's identity since it was last created: from the `recreated`
    /// marker alone. Not the epoch of its files, which a restore changes
    /// too: generations do not go down across a restore, and a restore
    /// that is called off must leave what a store holds.
    pub epoch: String,
    /// The app was created again since this node last prepared its local
    /// files of it: the node has not served the app since, so what its
    /// store holds under the app's name is the earlier app's. Only from a
    /// local marker that is there and differs from the bucket's. A marker
    /// that is missing proves nothing: the local files also go when a
    /// restore fences the app, and that restore may be called off.
    pub recreated_since: bool,
    /// Where that finding is kept until the store has acted on it and
    /// recorded the epoch, which removes it: a start that fails in
    /// between (nothing deployed yet, a crash) must not use it up, since
    /// the local marker is rewritten at once.
    pub evidence: Option<std::path::PathBuf>,
}

/// The file [`WitnessEpoch::evidence`] names, in the app's local folder.
const RECREATED_SINCE: &str = ".witness-recreated";

impl AppRef {
    /// App `app` of `tenant`, under the bucket key prefix `prefix` (may be
    /// empty).
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str, tenant: &str, app: &str) -> Self {
        let store = crate::counted_store::for_app(store, prefix, tenant, app);
        Self::with_store(store, prefix, tenant, app)
    }

    /// The cluster or app store already counts usage.
    pub(crate) fn on_app_store(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        tenant: &str,
        app: &str,
    ) -> Self {
        Self::with_store(crate::counted_store::nested(store), prefix, tenant, app)
    }

    fn with_store(store: Arc<dyn ObjectStore>, prefix: &str, tenant: &str, app: &str) -> Self {
        let prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_owned()
        } else {
            format!("{prefix}/")
        };
        Self {
            recorder: None,
            recreate_on_deploy: false,
            secrets_keys: Vec::new(),
            encrypts: false,
            copy: None,
            seals_files: wasmkeep_cluster::upgrade::FILES_SEALING_BUILT,
            quiet: encrypt::QUIET,
            deletes: Arc::clone(&store),
            store,
            base: format!("{prefix}apps/{tenant}/{app}/"),
            prefix,
            tenant: tenant.to_owned(),
            app: app.to_owned(),
            writer: None,
            will_record_heads: false,
        }
    }

    /// Attach a recorder for one operator deploy. When asked to recreate,
    /// leave the tombstone in place until the plan has been accepted.
    #[must_use]
    pub fn for_operator(
        mut self,
        recorder: Arc<dyn crate::operator::Recorder>,
        recreate: bool,
    ) -> Self {
        self.recorder = Some(recorder);
        self.recreate_on_deploy = recreate;
        self
    }

    /// The same app, with the secrets keys that open its data keys: what [`Self::recreate`]
    /// takes for one that was encrypted.
    #[must_use]
    pub fn with_secrets_keys(mut self, keys: Vec<crate::secrets::SecretsKey>) -> Self {
        self.secrets_keys = keys;
        self
    }

    /// The same app, whose first deploy encrypts it, state and files, before any node runs it
    /// (ADR 0063), under [the secrets keys given](Self::with_secrets_keys). `copy`: a copy of
    /// one of them that is kept elsewhere, and has to open the app's data key too. A later deploy
    /// needs neither.
    #[must_use]
    pub fn that_is_encrypted(mut self, copy: Option<crate::secrets::SecretsKey>) -> Self {
        (self.encrypts, self.copy) = (true, copy);
        self
    }

    /// The same, in a build whose gate is not open yet, and without a time to wait: for tests.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn that_seals_files(mut self) -> Self {
        (self.seals_files, self.quiet) = (true, Duration::ZERO);
        self
    }

    fn step(&self, step: crate::operator::Step) {
        if let Some(recorder) = &self.recorder {
            recorder.step(step);
        }
    }

    /// The same app, its collections sending their deletes through
    /// `store`, a client of the same bucket with no retries of its own
    /// (#577): a delete the client resent after a 5xx, 429, 408 or a
    /// failure in transit would go out without the read of the app that
    /// must come right before it (`apps::collect`). Every other request
    /// keeps the client given to [`Self::new`].
    #[must_use]
    pub fn with_collector_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.deletes = crate::counted_store::for_app(store, &self.prefix, &self.tenant, &self.app);
        self
    }

    /// The same app, written to as a `wasmkeep` of minor version `minor`
    /// (ADR 0043): its deploys are checked against the app's upgrade floor
    /// and the live nodes' versions as that version's. Tests set it to
    /// stand for a `wasmkeep` of another version, as a node's
    /// `ClusterConfig::version` does; a command leaves this build's.
    #[must_use]
    pub fn as_version(mut self, minor: wasmkeep_cluster::app_format::floor::Minor) -> Self {
        self.writer = Some(minor);
        self
    }

    /// The same app, of which the caller enables the recorded-head format before a node
    /// may start ([`enable_recorded_head`]): a restore of an app that had it, into a place
    /// where it is new. What a version needs of the app is judged as if it had it already.
    #[must_use]
    pub const fn that_will_record_heads(mut self) -> Self {
        self.will_record_heads = true;
        self
    }

    /// The minor version this writer acts as: this build's, unless
    /// [`Self::as_version`] set another.
    pub(crate) fn this_minor(&self) -> Result<wasmkeep_cluster::app_format::floor::Minor, String> {
        self.writer
            .map_or_else(wasmkeep_cluster::upgrade::this_minor, Ok)
    }

    fn path(&self, key: &str) -> StorePath {
        StorePath::from(format!("{}{key}", self.base))
    }

    /// `tenant/app`.
    #[must_use]
    pub fn name(&self) -> String {
        format!("{}/{}", self.tenant, self.app)
    }

    /// The app's tombstone (`apps/<t>/<a>/deleted`, ADR 0028), if it was
    /// deleted: its body (who and when).
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn tombstone(&self) -> Result<Option<String>, DeployError> {
        Ok(self
            .get(TOMBSTONE)
            .await?
            .map(|(bytes, _)| String::from_utf8_lossy(&bytes).into_owned()))
    }

    /// Refuse destructive app operations while a restore holds its fence.
    pub(super) async fn check_not_restoring(&self) -> Result<(), DeployError> {
        if !start_allowed(false, self.get("restoring").await?.is_some()) {
            return Err(DeployError::Refused(format!(
                "{} is restoring",
                self.name()
            )));
        }
        Ok(())
    }

    /// [`DeployError::Deleted`] if the app has a tombstone.
    ///
    /// # Errors
    /// Deleted, or the bucket did not answer.
    pub async fn check_not_deleted(&self) -> Result<(), DeployError> {
        match self.tombstone().await? {
            Some(_) => Err(DeployError::Deleted(self.name())),
            None => {
                if !start_allowed(false, self.get("restoring").await?.is_some()) {
                    return Err(DeployError::Deleted(format!("{} (restoring)", self.name())));
                }
                Ok(())
            }
        }
    }

    /// Writes the app's tombstone, `If-None-Match: *`, holding `body` (who
    /// and when): `true` if this wrote it, `false` if it was already there
    /// (an `app delete` resumed).
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn write_tombstone(&self, body: &str) -> Result<bool, DeployError> {
        self.check_not_restoring().await?;
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        let written = match self
            .store
            .put_opts(
                &self.path(TOMBSTONE),
                PutPayload::from(body.as_bytes().to_vec()),
                opts,
            )
            .await
        {
            Ok(_) => true,
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => false,
            Err(e) => return Err(bucket(e)),
        };
        // Then the change marker, also when the tombstone was there (an
        // `app delete` resumed after its marker's write failed).
        self.announce_change().await.map_err(|e| {
            DeployError::Bucket(format!(
                "{}: the tombstone is written; only the write of the app's change marker \
                 failed ({e}), so its nodes may take up to a minute to stop. Run the command \
                 again",
                self.name()
            ))
        })?;
        Ok(written)
    }

    /// Every key of the app but its tombstone and its change marker, as
    /// listed (full locations in
    /// the store's encoding, for [`Self::delete_keys`]): under `state/<t>/<a>/` (histories, ownership records, the
    /// alarm index, requests) and `apps/<t>/<a>/` (every version, the
    /// deploy history, the sealed secrets). The marker stays with the
    /// tombstone: removed, a node that read it absent before the delete
    /// would read it absent after, and not see the tombstone until its
    /// full read a minute on.
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn app_keys(&self) -> Result<Vec<String>, DeployError> {
        self.check_not_restoring().await?;
        use futures_util::TryStreamExt as _;
        let tombstone = self.path(TOMBSTONE);
        let marker = self.path(wasmkeep_cluster::app_changed::MARKER);
        // Left too: a delete that came to it a moment after a `--recreate`
        // wrote it would leave the new app without what its nodes compare
        // their files with. The next `--recreate` writes over it.
        let recreated = self.path(RECREATED);
        let mut out = Vec::new();
        for base in [
            format!("{}state/{}/{}/", self.prefix, self.tenant, self.app),
            self.base.clone(),
        ] {
            let listed: Vec<_> = self
                .store
                .list(Some(&StorePath::from(base.trim_end_matches('/'))))
                .try_collect()
                .await
                .map_err(provider)?;
            out.extend(
                listed
                    .into_iter()
                    .filter(|m| {
                        m.location != tombstone && m.location != marker && m.location != recreated
                    })
                    .map(|m| m.location.to_string()),
            );
        }
        out.sort();
        Ok(out)
    }

    /// Whether the app has any key but its tombstone, its change
    /// marker and what an earlier `--recreate` left, under either of the
    /// prefixes [`Self::app_keys`] lists: the first page of each listing
    /// at most, never the whole app (an app with a long history has
    /// hundreds of thousands of keys, minutes of listing).
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn has_keys(&self) -> Result<bool, DeployError> {
        use futures_util::TryStreamExt as _;
        let tombstone = self.path(TOMBSTONE);
        let marker = self.path(wasmkeep_cluster::app_changed::MARKER);
        let recreated = self.path(RECREATED);
        for base in [
            format!("{}state/{}/{}/", self.prefix, self.tenant, self.app),
            self.base.clone(),
        ] {
            let mut listed = self
                .store
                .list(Some(&StorePath::from(base.trim_end_matches('/'))));
            while let Some(meta) = listed.try_next().await.map_err(provider)? {
                if meta.location != tombstone
                    && meta.location != marker
                    && meta.location != recreated
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Deletes `keys` (from [`Self::app_keys`]), at most 16 at a time.
    ///
    /// The keys are listed locations, already in the store's encoding: an
    /// escaped actor name (`bg%3Alobby`) is listed as `bg%253Alobby`. Each
    /// is parsed as is, never through `StorePath::from`, which would escape
    /// its `%` once more and address a key that does not exist (a delete
    /// of it succeeds, and the key stays).
    ///
    /// # Errors
    /// A key is not a listed location, or the bucket did not answer for
    /// one of them.
    pub async fn delete_keys(&self, keys: &[String]) -> Result<(), DeployError> {
        let always = || Some(Duration::MAX);
        let done = self
            .delete_keys_within(keys, self.store.as_ref(), &always)
            .await?;
        debug_assert_eq!(done, keys.len());
        Ok(())
    }

    /// [`Self::delete_keys`] for `app delete`. Each is sent through `once`,
    /// a client of the same bucket that sends no request twice, and only
    /// while `left` says how long the caller's round still has: a delete is
    /// not sent after that, and one that got no answer by then is given up.
    /// How many keys, from the first, are dealt with; the rest is the
    /// caller's to send in a later round, after another look at the app.
    pub(crate) async fn delete_keys_within(
        &self,
        keys: &[String],
        once: &dyn ObjectStore,
        left: &(dyn Fn() -> Option<Duration> + Sync),
    ) -> Result<usize, DeployError> {
        self.check_not_restoring().await?;
        use futures_util::StreamExt as _;
        let mut done = 0;
        for batch in keys.chunks(16) {
            let results: Vec<Result<bool, DeployError>> = futures_util::stream::iter(batch)
                .map(|k| async move {
                    let location = StorePath::parse(k).map_err(bucket)?;
                    // Asked right before the request leaves.
                    let Some(left) = left() else {
                        return Ok(false);
                    };
                    match tokio::time::timeout(left, once.delete(&location)).await {
                        Ok(Ok(()) | Err(object_store::Error::NotFound { .. })) => Ok(true),
                        Ok(Err(e)) => Err(provider(e)),
                        Err(_) => Ok(false),
                    }
                })
                .buffer_unordered(16)
                .collect()
                .await;
            let mut all = true;
            for result in results {
                all &= result?;
            }
            if !all {
                break;
            }
            done += batch.len();
        }
        Ok(done)
    }

    /// Where an `app delete` says that a round of its deletes begins. Outside the app, beside
    /// the clock probes: no listing of the app has it, and nothing else writes it (the app's
    /// change marker is written by `--recreate` itself, when it draws a new data key). It
    /// stays, one small object for each name that was deleted.
    fn round_key(&self) -> StorePath {
        StorePath::from(format!(
            "{}probe/delete/{}/{}",
            self.prefix, self.tenant, self.app
        ))
    }

    /// Says that a round of deletes begins, with a new body each time: what `--recreate`
    /// waits out.
    ///
    /// # Errors
    /// The bucket.
    pub async fn begin_round(&self) -> Result<(), DeployError> {
        let body = format!("{}\n", wasmkeep_cluster::control::new_request_id());
        self.store
            .put(&self.round_key(), PutPayload::from(body.into_bytes()))
            .await
            .map(drop)
            .map_err(provider)
    }

    /// The stamp and version of the latest round of deletes (`None`: there was none).
    async fn round_seen(&self) -> Result<Option<object_store::ObjectMeta>, DeployError> {
        match self.store.head(&self.round_key()).await {
            Ok(meta) => Ok(Some(meta)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(provider(e)),
        }
    }

    // Check before showing a plan and again after acceptance. Only the
    // temporary clock probe is written. Never carry a check over the prompt.
    async fn check_recreate(&self, late: Duration) -> Result<Option<Deleted>, DeployError> {
        self.check_not_restoring().await?;
        let Some(body) = self.tombstone().await? else {
            return Ok(None);
        };
        // A writer of the tombstone and `recreated` (and of the change
        // marker after them): refused below the app's floor, before
        // anything is removed (ADR 0043, section 3).
        let readers = self.readers_now().await?;
        self.this_minor()
            .and_then(|this| readers.remover(this))
            .map_err(|why| {
                DeployError::Refused(format!("{}: {why}; the tombstone is kept", self.name()))
            })?;
        self.check_encrypted(&readers).await?;
        // A collection pass sends no delete once it can read the tombstone
        // (#563), and a delete it sent before lands within `late` of it.
        // When the tombstone's write landed, on the bucket's clock: its
        // stamp. Its `at` (the deleting machine's clock) is not used.
        let seen = match self.store.head(&self.path(TOMBSTONE)).await {
            Ok(meta) => meta,
            // Removed since it was read: another --recreate finished.
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(provider(e)),
        };
        let written = stamp_ms(&seen);
        let served = self.name();
        // An `app delete` writes this anew before each round of its
        // deletes, and sends none of that round later than half of `late`
        // after: so none of them falls into the app that begins here.
        let round = self.round_seen().await?;
        let written = round.as_ref().map_or(written, |m| written.max(stamp_ms(m)));
        let last = self
            .heartbeats_stored(&served)
            .await?
            .into_iter()
            .fold(written, u64::max);
        // A zero `late` says no request lands late: nothing to wait for.
        if !late.is_zero() {
            // The stamps are truncated to the second: one may be up to
            // that much earlier than the write it dates.
            let ready = last
                .saturating_add(wasmkeep_cluster::restore_fence::STAMP_RESOLUTION_MS)
                .saturating_add(u64::try_from(late.as_millis()).unwrap_or(u64::MAX));
            let now = self.bucket_now().await?;
            if now < ready {
                return Err(DeployError::Refused(format!(
                    "{served} was deleted moments ago: a write its nodes sent may still land; \
                     --recreate in {}s",
                    (ready - now).div_ceil(1000)
                )));
            }
        }
        if self.has_keys().await? {
            return Err(DeployError::Nothing(
                "the deleted app still has data in the bucket: run `wasmkeep app delete` again to \
                 finish removing it, then --recreate",
            ));
        }
        Ok(Some(Deleted { body, seen, round }))
    }

    /// How a deleted app that was encrypted stands, whose data keys the keys given open;
    /// `None`: it was not encrypted. Reads only.
    async fn check_encrypted(
        &self,
        readers: &Readers,
    ) -> Result<Option<(crate::state_keys::Current, crate::sealed::DataKey)>, DeployError> {
        use crate::state_keys::{Marked, NoAnswer, StateKeyError, Unread, Use};
        let app = self.name();
        let refused = |why: String| DeployError::Refused(format!("{app}: {why}. Nothing changed"));
        let keys = self.state_keys();
        let line = match keys.current().await {
            Ok(line) => line,
            // Credentials that never needed to read there: its floor tells whether it was.
            Err(StateKeyError::Bucket(NoAnswer::Denied { .. })) => {
                return match keys.unread().await.map_err(|e| refused(e.to_string()))? {
                    Unread::Never(_) => Ok(None),
                    Unread::Sealed(why) | Unread::Unknown(why) => Err(refused(why)),
                };
            }
            Err(e) => return Err(refused(e.to_string())),
        };
        let mut seen = readers.live().filter_map(crate::state_keys::seen);
        if let Some(seen) = seen.find(|seen| line.is_none_or(|line| line.is_behind(seen))) {
            return Err(refused(format!(
                "a live node saw its state-keys/current say `{}`, and what is there now is older: \
                 `wasmkeep state status` says what there is",
                seen.shown()
            )));
        }
        // A line that says that it was not encrypted may have been put back. Its floor says so
        // for good.
        if line.is_none_or(|line| line.used == Use::Unused) {
            let marked = keys.marked().await.map_err(|e| refused(e.to_string()))?;
            match (marked, line) {
                (Marked::Never | Marked::Unclear, _) => return Ok(None),
                (Marked::Sealed, Some(_)) => {}
                (Marked::Sealed, None) => {
                    return Err(refused(format!(
                        "its upgrade floor says that it was encrypted, and {}current is not \
                         there: no node would serve the app that you create again. Bring that \
                         folder back, from a backup or from versions the bucket kept, or use \
                         another name",
                        keys.folder()
                    )));
                }
            }
        }
        if self.secrets_keys.is_empty() {
            return Err(refused(format!(
                "it was encrypted, and so is the app that you create again. So that nothing of \
                 the deleted one opens in it, it gets a new data key, which takes the secrets key: \
                 add `--secrets-key FILE`, as in `wasmkeep deploy --app {app} --recreate \
                 --secrets-key FILE ...`, with the file that its nodes have"
            )));
        }
        // Its MAC, and that a key opens it.
        let read = keys.read_current(&self.secrets_keys).await;
        read.map_err(|e| refused(e.to_string()))
    }

    /// Gives a deleted app that was encrypted a data key of its own for its new life, and
    /// takes nothing under an older one from then on (ADR 0051, section 8, rule 1); once for
    /// each tombstone. `false`: `seen`, the tombstone, is there no more.
    ///
    /// Another command may do the same at the same time, and be done with it, and the new app
    /// may have written: whatever that is under must stay taken. So, in this order:
    ///
    /// 1. the line is read;
    /// 2. the tombstone, `body`, is still there: whoever takes it away has given the app its
    ///    data key before, so the line of 1 is from before that, or names that data key;
    /// 3. a data key that was drawn for this tombstone stays. Else the next one is drawn, on the
    ///    condition that the line still names that of 1.
    async fn begin_anew(
        &self,
        body: &str,
        seen: &object_store::ObjectMeta,
    ) -> Result<bool, DeployError> {
        let Some((line, key)) = self.check_encrypted(&self.readers_now().await?).await? else {
            return Ok(true);
        };
        let keys = self.state_keys();
        let refused = |e| {
            DeployError::Refused(format!(
                "{} was encrypted, and a new data key could not be drawn: {e}. It is still \
                 deleted; run this again",
                self.name()
            ))
        };
        let anew = keys.is_anew(&key, body).await.map_err(refused)?;
        if !self.is_still(seen).await? {
            return Ok(false);
        }
        if anew && line.oldest == line.number && (!self.encrypts || line.files.is_some()) {
            return Ok(true);
        }
        if self.encrypts {
            self.raise_for_files().await?;
        }
        let drawn = keys
            .begin_anew(&self.secrets_keys, line.number, body, self.encrypts)
            .await;
        drawn.map_err(refused)?;
        Ok(true)
    }

    /// Whether the tombstone is the one that was `seen`; `false`: there is none any more.
    async fn is_still(&self, seen: &object_store::ObjectMeta) -> Result<bool, DeployError> {
        match self.store.head(&self.path(TOMBSTONE)).await {
            Ok(meta) if meta.e_tag == seen.e_tag && meta.last_modified == seen.last_modified => {
                Ok(true)
            }
            Ok(_) => Err(DeployError::Refused(format!(
                "{}'s tombstone changed while --recreate checked it; run it again",
                self.name()
            ))),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(provider(e)),
        }
    }

    /// `deploy --recreate` (ADR 0028): removes the tombstone, only once
    /// nothing else is left under the app's two prefixes, and leaves the
    /// marker nodes compare their local files with
    /// (`apps/<t>/<a>/recreated`, the tombstone's body). `false` if the
    /// app has no tombstone (nothing to do). Refused until `late` has
    /// passed since the tombstone and since any of the app's nodes last
    /// wrote its heartbeat ([`LATE_WRITES`]): a write sent before then may
    /// still land. Every time is the bucket's (#577): the stamps of those
    /// writes, against the stamp of a probe this writes plus the time
    /// elapsed since it was read; no machine's clock is compared with
    /// another's.
    ///
    /// An app that was encrypted gets a new data key first, and takes nothing under an older
    /// one any more ([`Self::begin_anew`]). The name is not usable before that is
    /// done: a node that had the app stopped it at the tombstone, and one that starts it reads
    /// the line first. Stopped in
    /// between, the app is deleted as before: run again, this goes on with that data key.
    ///
    /// # Errors
    /// Something is left (run `app delete` again), too soon, or the bucket.
    pub async fn recreate(&self, late: Duration) -> Result<bool, DeployError> {
        let Some(Deleted { body, seen, round }) = self.check_recreate(late).await? else {
            return Ok(false);
        };
        // The old life's floor, or none, stays under `formats/`, and leases of
        // its nodes may too: the new app is not to be taken for an old one that
        // no node of this version starts on (ADR 0043, section 5). Stopped after
        // this, a floor was raised and nothing else.
        use wasmkeep_cluster::app_format::floor;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let floor = floor::relative_key(&self.tenant, &self.app);
        let lowest = wasmkeep_cluster::upgrade::lowest_floor().map_err(DeployError::Refused)?;
        floor::raise(&keys, &floor, lowest)
            .await
            .map_err(|e| DeployError::Refused(format!("{}: {e}", self.name())))?;
        if !self.begin_anew(&body, &seen).await? {
            return Ok(false);
        }
        // The tombstone the wait was timed from is still the one there:
        // another `app delete` since would have to be waited out anew.
        if !self.is_still(&seen).await? {
            return Ok(false);
        }
        self.store
            .put(&self.path(RECREATED), PutPayload::from(body.into_bytes()))
            .await
            .map_err(provider)?;
        // The last look before the tombstone goes: an `app delete` that began a round of
        // deletes since the check above has said so, and reads the tombstone after that.
        let same = |a: &object_store::ObjectMeta, b: &object_store::ObjectMeta| {
            a.e_tag == b.e_tag && a.last_modified == b.last_modified
        };
        let still = match (&self.round_seen().await?, &round) {
            (Some(now), Some(then)) => same(now, then),
            (None, None) => true,
            _ => false,
        };
        if !still {
            return Err(DeployError::Refused(format!(
                "{}: an `app delete` of it is at work (it began to delete while --recreate \
                 checked): it is still deleted. Run this again once that command has ended",
                self.name()
            )));
        }
        // Sent once: a repeat of one that took effect would remove the tombstone of an
        // `app delete` since. Without an answer, `--recreate` run again looks first.
        self.step(crate::operator::Step::Switching);
        match self.deletes.delete(&self.path(TOMBSTONE)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(provider(e)),
        }
        self.step(crate::operator::Step::Recreated);
        self.announce_change().await.map_err(|e| {
            DeployError::Bucket(format!(
                "{}: created again (its tombstone removed); only the write of the app's change \
                 marker failed ({e}): deploy as usual",
                self.name()
            ))
        })?;
        Ok(true)
    }

    /// A retry after a lost delete reply can still warn about older nodes.
    pub async fn was_recreated(&self) -> Result<bool, DeployError> {
        Ok(self.tombstone().await?.is_none() && self.recreated().await?.is_some())
    }

    /// The nodes whose lease of this app is still there and whose version is below what
    /// [`Self::recreate`] raised the floor to, each with its version: one that waits for
    /// the app to come back would be kept out of it, and nothing else says so, since no
    /// node of a deleted app is live.
    ///
    /// # Errors
    /// The bucket.
    pub async fn left_below_the_floor(&self) -> Result<Option<String>, DeployError> {
        use wasmkeep_cluster::upgrade;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let lowest = upgrade::lowest_floor().map_err(DeployError::Refused)?;
        let served = self.name();
        // Stopped or not, all of them.
        let older = upgrade::older_nodes(&keys, &served, lowest, "", 0, 0)
            .await
            .map_err(bucket)?;
        let named: Vec<_> = [older.not_stopped, older.stopped]
            .into_iter()
            .flatten()
            .collect();
        Ok((!named.is_empty()).then(|| named.join(", ")))
    }

    /// The bucket stamps (`Last-Modified`) of the heartbeats of the nodes
    /// that serve `served`, never the times the nodes wrote in them by
    /// their own clocks.
    async fn heartbeats_stored(&self, served: &str) -> Result<Vec<u64>, DeployError> {
        use futures_util::TryStreamExt as _;
        use wasmkeep_cluster::membership::NODES_PREFIX;
        // The bodies first, then the stamps: a heartbeat written between
        // the two reads is dated by its later write.
        let heartbeats = wasmkeep_cluster::membership::all_heartbeats(
            &wasmkeep_cluster::object_store::ObjectStoreBucket::new(
                Arc::clone(&self.store),
                self.prefix.clone(),
            ),
        )
        .await
        .map_err(bucket)?;
        let ours: Vec<StorePath> = heartbeats
            .into_iter()
            .filter(|n| n.app == served)
            .map(|n| StorePath::from(format!("{}{NODES_PREFIX}{}", self.prefix, n.id)))
            .collect();
        if ours.is_empty() {
            return Ok(Vec::new());
        }
        let folder = format!("{}{NODES_PREFIX}", self.prefix);
        let stamps: BTreeMap<StorePath, u64> = self
            .store
            .list(Some(&StorePath::from(folder.trim_end_matches('/'))))
            .map_ok(|m| (m.location.clone(), stamp_ms(&m)))
            .try_collect()
            .await
            .map_err(provider)?;
        let mut out = Vec::with_capacity(ours.len());
        for key in &ours {
            match stamps.get(key) {
                Some(stamp) => out.push(*stamp),
                // Removed between the two reads: counted as written now.
                None => out.push(self.bucket_now().await?),
            }
        }
        Ok(out)
    }

    /// A lower bound of the bucket's clock now, in ms: the stamp of a
    /// probe object this writes (outside every app, removed after). The
    /// write landed before the read returned, and a stamp is never later
    /// than its write.
    async fn bucket_now(&self) -> Result<u64, DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        bucket_clock_ms(&keys).await
    }

    /// The app's data keys (ADR 0051).
    #[must_use]
    pub fn state_keys(&self) -> crate::state_keys::StateKeys {
        let store = Arc::clone(&self.store);
        crate::state_keys::StateKeys::on_app_store(store, &self.prefix, &self.tenant, &self.app)
    }

    /// Before a node serves the app (ADR 0028): refuses an app with a
    /// tombstone, removing this node's local files of it; and, after a
    /// `--recreate`, removes local files kept from before the delete
    /// (`local` is the app's folder under the data directory), so no
    /// deleted actor comes back from a disk.
    ///
    /// Returns the app's epoch (ADR 0030, section 2), from the two
    /// markers it read: the segment every file key of this run carries
    /// ([`crate::ActorConfig::blob_epoch`]).
    ///
    /// # Errors
    /// [`DeployError::Deleted`], the bucket, or the local folder.
    pub async fn prepare_local(&self, local: &std::path::Path) -> Result<String, DeployError> {
        Ok(self.prepare_local_and_witness(local).await?.0)
    }

    /// [`Self::prepare_local`], and what this node's witness store needs to
    /// know of the app (ADR 0046): see [`WitnessEpoch`].
    ///
    /// # Errors
    /// As [`Self::prepare_local`].
    pub async fn prepare_local_and_witness(
        &self,
        local: &std::path::Path,
    ) -> Result<(String, WitnessEpoch), DeployError> {
        // One that a process did not live to finish.
        crate::data_home::finish_removal(local);
        let remove = |why: &str| {
            if local.exists() {
                crate::data_home::before_removal(local, why).map_err(DeployError::Local)?;
                tracing::warn!(dir = %local.display(), "{why}: removing this node's local files of the app");
                crate::data_home::remove(local)
                    .map_err(|e| DeployError::Bucket(format!("removing {}: {e}", local.display())))
            } else {
                Ok(())
            }
        };
        if self.tombstone().await?.is_some() {
            remove("the app was deleted")?;
            return Err(DeployError::Deleted(self.name()));
        }
        self.check_not_deleted().await?;
        // Read both before removing the directory; writing one marker and then
        // removing it for the other would invalidate the next start forever.
        let markers = [
            (RECREATED_LOCAL, self.get(RECREATED).await?),
            (".restored", self.get("restored").await?),
        ];
        let epoch = crate::blobs::epoch(
            markers[0].1.as_ref().map(|(body, _)| body.as_slice()),
            markers[1].1.as_ref().map(|(body, _)| body.as_slice()),
        );
        // A local marker this node cannot read is an error, never a reason
        // to remove the app's files.
        let mut stale = false;
        let mut recreated_since = false;
        for (file, value) in &markers {
            if let Some((body, _)) = value {
                let ours = read_local_marker(&local.join(file))?;
                let differs = !marker_matches(Some(body.as_slice()), ours.as_deref());
                stale |= differs;
                recreated_since |= differs && ours.is_some() && *file == RECREATED_LOCAL;
            }
        }
        // The `recreated` marker alone: a restore writes `restored` when
        // it is prepared, and may be called off after.
        let witness_epoch =
            crate::blobs::epoch(markers[0].1.as_ref().map(|(body, _)| body.as_slice()), None);
        if stale {
            remove("the app was recreated or restored since this node last ran it")?;
            private::create_dir_all(local).map_err(bucket)?;
            for (file, value) in markers {
                if let Some((body, _)) = value {
                    private::write(&local.join(file), &body).map_err(bucket)?;
                }
            }
        }
        // Kept in the folder just prepared, or found there from a start
        // that did not get as far as the store.
        let evidence = local.join(RECREATED_SINCE);
        if recreated_since {
            private::create_dir_all(local).map_err(bucket)?;
            private::write(&evidence, b"").map_err(bucket)?;
        }
        let recreated_since = recreated_since || evidence.exists();
        let witness = WitnessEpoch {
            epoch: witness_epoch,
            recreated_since,
            evidence: recreated_since.then_some(evidence),
        };
        Ok((epoch, witness))
    }

    /// Rewrites the app's change marker ([`announce_change`]), as every
    /// writer of `current`, the tombstone, a restore's fence, `recreated`,
    /// `restored` or `secrets/current` does right after its object.
    ///
    /// # Errors
    /// The bucket did not take it: the command fails (its object stays).
    pub async fn announce_change(&self) -> Result<(), DeployError> {
        announce_change(self.store.as_ref(), &self.prefix, &self.tenant, &self.app)
            .await
            .map_err(provider)
    }

    /// The app's change marker as read now (`None`: absent), for the
    /// deploy follower.
    async fn change_marker(&self) -> Result<Option<Vec<u8>>, DeployError> {
        Ok(self
            .get(wasmkeep_cluster::app_changed::MARKER)
            .await?
            .map(|(body, _)| body))
    }

    /// The app's [`RECREATED`] marker: `None` for an app that was never
    /// deleted and created again.
    async fn recreated(&self) -> Result<Option<Vec<u8>>, DeployError> {
        Ok(self.get(RECREATED).await?.map(|(body, _)| body))
    }

    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, UpdateVersion)>, DeployError> {
        match self.store.get(&self.path(key)).await {
            Ok(r) => {
                let version = UpdateVersion {
                    e_tag: r.meta.e_tag.clone(),
                    version: r.meta.version.clone(),
                };
                let bytes = if key.ends_with(".wasm") {
                    r.bytes().await.map_err(provider)?.to_vec()
                } else {
                    let limit = if key.ends_with("/manifest") {
                        MAX_MANIFEST
                    } else if key.ends_with(".config") {
                        crate::env::MAX_FILE as usize
                    } else {
                        MAX_RECORD
                    };
                    bounded_bytes(r, limit)
                        .await
                        .map_err(provider)?
                        .ok_or_else(|| DeployError::Corrupt(format!("{key} (size)")))?
                };
                Ok(Some((bytes, version)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(provider(e)),
        }
    }

    /// Creates an immutable object; one that already exists is the same
    /// content (its key belongs to one writer, or to its digest).
    async fn put_once(&self, key: &str, bytes: Vec<u8>) -> Result<(), DeployError> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self
            .store
            .put_opts(&self.path(key), PutPayload::from(bytes), opts)
            .await
        {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(provider(e)),
        }
    }

    /// The deployed version and its `seq`, if any.
    pub async fn current(&self) -> Result<Option<Current>, DeployError> {
        Ok(self.read_current().await?.map(|(c, _)| c))
    }

    async fn read_current(&self) -> Result<Option<(Current, UpdateVersion)>, DeployError> {
        let Some((bytes, version)) = self.get("current").await? else {
            return Ok(None);
        };
        let current =
            Current::parse(&bytes).ok_or_else(|| DeployError::Corrupt("current".into()))?;
        Ok(Some((current, version)))
    }

    /// A version's manifest.
    pub async fn manifest(&self, version: &str) -> Result<Manifest, DeployError> {
        let (bytes, _) =
            self.get(&format!("{version}/manifest"))
                .await?
                .ok_or(DeployError::Corrupt(format!(
                    "{version}/manifest (missing)"
                )))?;
        Manifest::decode(&bytes)
            .map_err(|why| DeployError::Corrupt(format!("{version}/manifest ({why})")))
    }

    /// Load a manifest that this build can run or use as the base of a deploy.
    /// Treat unsupported jobs like an unknown format, including on a follower.
    pub async fn runnable_manifest(&self, version: &str) -> Result<Manifest, DeployError> {
        let manifest = self.manifest(version).await?;
        manifest
            .require_support()
            .map_err(|why| DeployError::Corrupt(format!("{version}/manifest ({why})")))?;
        Ok(manifest)
    }

    /// Which holds of sharded maps `version` lifted on purpose, a line for each class.
    /// `None`: none, or a `wasmkeep` from before 0.21 made it, which does not say.
    pub async fn lifted_holds(&self, version: &str) -> Result<Option<String>, DeployError> {
        let said = self.get(&format!("{version}/{}", hold::LIFTED)).await?;
        Ok(said.map(|(text, _)| String::from_utf8_lossy(&text).into_owned()))
    }

    /// The deployed configuration of `class`, without any component: the
    /// one every node of the app takes, under its secrets and a node's own
    /// `--env`. `None` if the app has no deployed version or this one gives
    /// the class none.
    pub async fn deployed_config(&self, class: &str) -> Result<Option<Vars>, DeployError> {
        let Some(current) = self.current().await? else {
            return Ok(None);
        };
        let manifest = self.manifest(&current.version).await?;
        let (_, mut config) = self.settings(&current.version, &manifest).await?;
        Ok(config.remove(class))
    }

    /// The deployed configuration of each class of `version`, and the version before it.
    pub async fn configured(
        &self,
        version: &str,
    ) -> Result<(BTreeMap<String, Vars>, Option<String>), DeployError> {
        let manifest = self.manifest(version).await?;
        let (_, config) = self.settings(version, &manifest).await?;
        Ok((config, manifest.previous))
    }

    /// How the deployed version has `class` write. `None` if the app has no
    /// deployed version, or this one no such class.
    pub async fn deployed_writes(&self, class: &str) -> Result<Option<Writes>, DeployError> {
        let Some(current) = self.current().await? else {
            return Ok(None);
        };
        let manifest = self.manifest(&current.version).await?;
        Ok(manifest
            .classes
            .contains_key(class)
            .then(|| manifest.writes(class)))
    }

    /// When the bucket took the last deploy or rollback, by its clock.
    pub async fn deployed_at_ms(&self) -> Result<i64, DeployError> {
        let head = self.store.head(&self.path("current")).await;
        let head = head.map_err(|e| DeployError::Bucket(e.to_string()))?;
        Ok(head.last_modified.timestamp_millis())
    }

    /// Everything a node needs to run `version`: its components, rules and
    /// configuration, each checked against the manifest's digests. Errors
    /// name objects and lines, never a configuration value.
    pub async fn version(&self, version: &str) -> Result<Version, DeployError> {
        let manifest = self.runnable_manifest(version).await?;
        self.version_from_manifest(version, &manifest).await
    }

    /// Load the already selected deploy without rereading `current`. Its sequence
    /// remains paired with the manifest and components in that version directory.
    pub async fn deployed_version(&self, current: Current) -> Result<DeployedVersion, DeployError> {
        // A server may have waited for its first deploy since before the fence.
        if current.trial.is_some() {
            self.check_not_deleted().await?;
        }
        let version = self.version(&current.version).await?;
        version
            .manifest
            .check_job_sequence(current.seq)
            .map_err(|why| DeployError::Corrupt(format!("{}/manifest ({why})", current.version)))?;
        Ok(DeployedVersion { current, version })
    }

    // Isolated scheduler tests use the same verified loader. Production keeps
    // the runnable-manifest gate above until this build can advertise jobs.
    #[cfg(test)]
    pub(crate) async fn scheduler_startup_for_test(
        &self,
        current: Current,
    ) -> Result<DeployedVersion, DeployError> {
        let manifest = self.manifest(&current.version).await?;
        manifest
            .check_job_sequence(current.seq)
            .map_err(|why| DeployError::Corrupt(format!("{}/manifest ({why})", current.version)))?;
        manifest
            .check_schedules()
            .map_err(|why| DeployError::Corrupt(format!("{}/manifest ({why})", current.version)))?;
        let version = self
            .version_from_manifest(&current.version, &manifest)
            .await?;
        Ok(DeployedVersion { current, version })
    }

    async fn version_from_manifest(
        &self,
        version: &str,
        manifest: &Manifest,
    ) -> Result<Version, DeployError> {
        let assets = match &manifest.assets {
            Some(hash) => {
                let index = self.node_assets_index(hash).await?;
                let previous = if let Some(previous) = &manifest.previous {
                    match self.manifest(previous).await {
                        Ok(m) => match m.assets {
                            Some(hash) => self.node_assets_index(&hash).await.ok(),
                            None => None,
                        },
                        Err(_) => None,
                    }
                } else {
                    None
                };
                Some(crate::assets::Deployed {
                    index,
                    previous,
                    app: self.clone(),
                })
            }
            None => None,
        };
        let mut classes = Vec::new();
        for (class, digest) in &manifest.classes {
            let key = format!("{version}/{class}.wasm");
            let (bytes, _) = self
                .get(&key)
                .await?
                .ok_or_else(|| DeployError::Corrupt(format!("{key} (missing)")))?;
            if hex(&Sha256::digest(&bytes)) != *digest {
                return Err(DeployError::Corrupt(format!("{key} (digest)")));
            }
            classes.push((class.clone(), bytes));
        }
        let (access, mut config) = self.settings(version, manifest).await?;
        let mut requires = manifest.requires.clone();
        let front = match &manifest.front {
            Some(digest) => {
                let key = format!("{version}/{FRONT}.wasm");
                let (bytes, _) = self
                    .get(&key)
                    .await?
                    .ok_or_else(|| DeployError::Corrupt(format!("{key} (missing)")))?;
                if hex(&Sha256::digest(&bytes)) != *digest {
                    return Err(DeployError::Corrupt(format!("{key} (digest)")));
                }
                Some(VersionFront {
                    wasm: bytes,
                    config: config.remove(FRONT).unwrap_or_default(),
                    requires: requires.remove(FRONT).unwrap_or_default(),
                })
            }
            None => None,
        };
        Ok(Version {
            manifest: Arc::new(manifest.clone()),
            assets,
            classes,
            access,
            config,
            requires,
            expire: manifest.expire.clone(),
            batched: manifest.batched.clone(),
            peer_held: manifest.peer_held.clone(),
            gated: manifest.gated.clone(),
            placing: manifest.placing.clone(),
            limits: manifest.limits.clone(),
            front,
            connections: manifest.connections.clone(),
        })
    }

    async fn node_assets_index(
        &self,
        hash: &str,
    ) -> Result<Arc<crate::assets::Index>, DeployError> {
        use object_store::ObjectStoreExt;
        let key = format!("_assets/index/{hash}");
        let object = self
            .store
            .get(&self.path(&key))
            .await
            .map_err(|e| match e {
                object_store::Error::NotFound { .. } => {
                    DeployError::Corrupt(format!("{key} (missing)"))
                }
                e => bucket(e),
            })?;
        let bytes = bounded_bytes(object, crate::assets::MAX_INDEX)
            .await
            .map_err(bucket)?
            .ok_or_else(|| DeployError::Corrupt(format!("{key} (size)")))?;
        if crate::assets::digest(&bytes) != hash {
            return Err(DeployError::Corrupt(format!("{key} (digest)")));
        }
        self.parse_assets(&key, &bytes).map(Arc::new)
    }

    pub(crate) async fn asset_content(
        &self,
        hash: &str,
    ) -> object_store::Result<object_store::GetResult> {
        self.store
            .get(&self.path(&format!("_assets/content/{hash}")))
            .await
    }

    /// A version's access rules and configuration (digests checked),
    /// without its components.
    async fn settings(
        &self,
        version: &str,
        manifest: &Manifest,
    ) -> Result<(AccessRules, BTreeMap<String, Vars>), DeployError> {
        let mut access = AccessRules::default();
        for (class, spec) in &manifest.access {
            access.replace(class, spec).map_err(|_| {
                DeployError::Corrupt(format!("{version}/manifest (access {class})"))
            })?;
        }
        let mut config = BTreeMap::new();
        for (class, digest) in &manifest.config {
            let key = format!("{version}/{class}.config");
            let (bytes, _) = self
                .get(&key)
                .await?
                .ok_or_else(|| DeployError::Corrupt(format!("{key} (missing)")))?;
            if hex(&Sha256::digest(&bytes)) != *digest {
                return Err(DeployError::Corrupt(format!("{key} (digest)")));
            }
            let vars =
                parse_config(&bytes).map_err(|e| DeployError::Corrupt(format!("{key}:{e}")))?;
            config.insert(class.clone(), vars);
        }
        Ok((access, config))
    }
}

/// The third token of `current` once the app's state is under its root
/// (ADR 0022); a 0.8.x `cluster migrate` wrote it too.
pub const ROOTED_TOKEN: &str = wasmkeep_cluster::legacy_layout::ROOTED_TOKEN;

/// What a deploy or rollback made current, and what changed.
#[derive(Debug, Clone)]
pub struct Deployed {
    /// Content and index objects uploaded or repaired, excluding the marker.
    pub repaired: usize,
    /// What `current` now points at.
    pub current: Current,
    /// The version `current` pointed at before (rolled back from, for a
    /// rollback); `None` for an app's first deploy.
    pub previous: Option<String>,
    /// For a rollback: the version it went back to, which `current` names
    /// a copy of ([`AppRef::rollback`]).
    pub copy_of: Option<String>,
    /// Nothing changed: the version asked for is the current one, so no
    /// version was written and `current` (its `seq` too) was left as it
    /// was.
    pub unchanged: bool,
    /// Against the version before.
    pub diff: Diff,
    /// This change set the marker on an app deployed before it existed:
    /// its nodes take their rules from deploys from now on, and ignore
    /// `--access`. Never for a new app's first deploy (nothing changes
    /// for it).
    pub newly_marked: bool,
}

/// What a component imports that a deploy or a restore asks about.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageImports {
    /// `wasmkeep:actor/blobs`, any function of it (ADR 0030).
    pub blobs: bool,
    /// Any `wasi:*@0.3.*` import or export: a component built for WASI
    /// 0.3, linked only by a node announcing `wasi3` (ADR 0048, amendment
    /// of 2026-12-05, section 6).
    pub wasi3: bool,
}

impl StorageImports {
    /// Read from the component's type, as the front's link check reads its
    /// exports.
    #[must_use]
    pub fn of(runtime: &Runtime, component: &wasmtime::component::Component) -> Self {
        let engine = runtime.engine();
        let ty = component.component_type();
        Self {
            blobs: ty
                .imports(engine)
                .any(|(name, _)| name.starts_with("wasmkeep:actor/blobs@")),
            wasi3: ty
                .imports(engine)
                .chain(ty.exports(engine))
                .any(|(name, _)| wasmkeep_runtime::is_wasi_0_3(name)),
        }
    }
}

/// Why `wasm`, the component of `who` (`class <name>` or `the front`) that
/// a deploy publishes or brings back, may not be written by this build
/// (ADR 0052, section 9): it imports a `wasmkeep:*` interface, or a version
/// of one, this build does not link ([`wasmkeep_wit::LINKED_INTERFACES`]).
/// Checked on every component given, kept, rolled back to or restored,
/// whatever the live nodes announce: a newer component's imports are
/// judged only by a `wasmkeep` that knows them. `None`: it may be written
/// as far as this check goes; bytes that are not a component are left to
/// the compile, which refuses them wherever they are loaded.
#[must_use]
pub fn unlinked(who: &str, wasm: &[u8]) -> Option<String> {
    let imports = wasmkeep_runtime::component_imports(wasm)?;
    let name = wasmkeep_wit::unlinked_import(imports.iter().map(String::as_str))?;
    Some(format!(
        "{who} imports `{name}`, which this wasmkeep ({}) does not link: the component was \
         built for a newer wasmkeep. Deploy, roll back or restore it with a wasmkeep that links \
         it. Nothing was written",
        wasmkeep_cluster::VERSION
    ))
}

/// An error with its causes, for a message.
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        out.push_str(": ");
        out.push_str(&cause.to_string());
        source = cause.source();
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod bounded_read_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn metadata_and_stream_length_are_both_bounded() {
        let store = InMemory::new();
        let path = StorePath::from("object");
        store.put(&path, vec![0; 4].into()).await.unwrap();
        let result = store.get(&path).await.unwrap();
        assert_eq!(bounded_bytes(result, 4).await.unwrap(), Some(vec![0; 4]));
        let mut result = store.get(&path).await.unwrap();
        result.payload =
            object_store::GetResultPayload::Stream(Box::pin(futures_util::stream::pending()));
        assert_eq!(bounded_bytes(result, 3).await.unwrap(), None);
        let mut result = store.get(&path).await.unwrap();
        // Underreported metadata cannot make the collector grow past its cap.
        result.meta.size = 0;
        let polled = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&polled);
        result.payload = object_store::GetResultPayload::Stream(Box::pin(
            futures_util::stream::poll_fn(move |_| {
                let n = count.fetch_add(1, Ordering::SeqCst);
                assert!(n < 2, "read beyond the chunk that crossed the cap");
                std::task::Poll::Ready(Some(Ok(bytes::Bytes::from_static(b"abc"))))
            }),
        ));
        assert_eq!(bounded_bytes(result, 4).await.unwrap(), None);
        assert_eq!(polled.load(Ordering::SeqCst), 2);
        let mut result = store.get(&path).await.unwrap();
        result.payload =
            object_store::GetResultPayload::Stream(Box::pin(futures_util::stream::once(async {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: std::io::Error::other("read failed").into(),
                })
            })));
        assert!(bounded_bytes(result, 4).await.is_err());
    }

    #[tokio::test]
    async fn records_manifests_and_configs_have_independent_limits() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = AppRef::new(Arc::clone(&store), "", "t", "a");
        for (key, limit) in [
            ("current", MAX_RECORD),
            ("restored", MAX_RECORD),
            ("v/manifest", MAX_MANIFEST),
            ("v/api.config", crate::env::MAX_FILE as usize),
        ] {
            store
                .put(&app.path(key), vec![b'x'; limit].into())
                .await
                .unwrap();
            assert_eq!(app.get(key).await.unwrap().unwrap().0.len(), limit);
            store
                .put(&app.path(key), vec![b'x'; limit + 1].into())
                .await
                .unwrap();
            assert!(matches!(app.get(key).await, Err(DeployError::Corrupt(_))));
        }
        assert!(app.get("missing").await.unwrap().is_none());
        store
            .put(&app.path("v/api.wasm"), vec![0; MAX_MANIFEST + 1].into())
            .await
            .unwrap();
        assert_eq!(
            app.get("v/api.wasm").await.unwrap().unwrap().0.len(),
            MAX_MANIFEST + 1
        );
    }
}
