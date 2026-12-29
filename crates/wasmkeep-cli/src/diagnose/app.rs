//! `wasmkeep cluster diagnose --app`: whether one app is ready for its state to
//! be encrypted in the bucket (ADR 0051), seen from the machine that runs it,
//! with its credentials and its key file. A cluster learns by this, and not by
//! an app that stops, that a right or a key is missing.
//!
//! It reads only, and prints a key's id, never the key.

use std::path::PathBuf;
use std::sync::Arc;

use object_store::ObjectStore;
use wasmkeep_cluster::upgrade;
use wasmkeep_server::apps::Readers;
use wasmkeep_server::secret_store::{SecretStore, SecretStoreError};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{StateKeyError, StateKeys};

use super::{Check, Status, check};

/// The app that is looked at.
pub(super) struct App<'a> {
    pub(super) store: Arc<dyn ObjectStore>,
    /// `s3://BUCKET/`, for what is printed.
    pub(super) bucket: String,
    pub(super) prefix: &'a str,
    pub(super) tenant: &'a str,
    pub(super) name: &'a str,
    pub(super) key_files: &'a [PathBuf],
}

impl App<'_> {
    /// Every check, in the order they are printed.
    pub(super) async fn checks(&self) -> Vec<Check> {
        let keys = StateKeys::new(Arc::clone(&self.store), self.prefix, self.tenant, self.name);
        let (key_file, held) = self.key_files();
        vec![
            self.rights(&keys).await,
            key_file,
            self.secrets(&held).await,
            data_keys(&keys, &held).await,
            self.nodes().await,
            check(
                "bucket-rules",
                Status::Skipped,
                "not visible from here: see for yourself that no expiry rule matches formats/, \
                 and that versioning keeps what is deleted there",
            ),
        ]
    }

    /// GET and LIST on the data keys folder.
    async fn rights(&self, keys: &StateKeys) -> Check {
        const NAME: &str = "data-keys-rights";
        match keys.rights().await {
            Ok(rights) => match rights.missing(&self.bucket) {
                None => check(
                    NAME,
                    Status::Pass,
                    format!("GET and LIST on {}{}", self.bucket, rights.folder),
                ),
                Some(missing) => check(
                    NAME,
                    Status::Fail,
                    format!(
                        "{missing}. The app cannot be encrypted until every node of it has \
                         them, and nothing else needs them"
                    ),
                ),
            },
            Err(e) => check(NAME, Status::Error, e.to_string()),
        }
    }

    /// The files, read by the rules of `serve`.
    fn key_files(&self) -> (Check, Vec<SecretsKey>) {
        const NAME: &str = "secrets-key";
        if self.key_files.is_empty() {
            let why = "no --secrets-key given: give the file this node is started with, to see \
                       that it opens what is there";
            return (check(NAME, Status::Skipped, why), Vec::new());
        }
        let mut held = Vec::new();
        let mut shown = Vec::new();
        for file in self.key_files {
            match SecretsKey::load(file) {
                Ok(key) => {
                    shown.push(format!("{} (key id {})", file.display(), key.id()));
                    held.push(key);
                }
                // Not without one: what it would open is not judged by half.
                Err(e) => return (check(NAME, Status::Fail, e.to_string()), Vec::new()),
            }
        }
        (check(NAME, Status::Pass, shown.join(", ")), held)
    }

    /// Whether the key opens the app's secrets, which its nodes open now: the
    /// one proof there is, before the app has a data key, that it is theirs.
    async fn secrets(&self, held: &[SecretsKey]) -> Check {
        const NAME: &str = "secrets";
        let store = SecretStore::new(Arc::clone(&self.store), self.prefix, self.tenant, self.name);
        let failed = |e: SecretStoreError| match e {
            SecretStoreError::Bucket(why) if why == "permission denied" => check(
                NAME,
                Status::Fail,
                format!(
                    "the credentials lack GET (s3:GetObject) on {}{}apps/{}/{}/secrets/, or LIST \
                     (s3:ListBucket): without it the bucket denies the read of an object that is \
                     not there too",
                    self.bucket,
                    self.slashed(),
                    self.tenant,
                    self.name
                ),
            ),
            SecretStoreError::Bucket(_) | SecretStoreError::Busy => {
                check(NAME, Status::Error, e.to_string())
            }
            e => check(NAME, Status::Fail, e.to_string()),
        };
        match store.current().await {
            Err(e) => failed(e),
            Ok(None) => check(
                NAME,
                Status::Pass,
                "the app has none, so nothing here shows whether its other nodes hold this key: \
                 compare the key id on each",
            ),
            Ok(Some(_)) if held.is_empty() => check(
                NAME,
                Status::Skipped,
                "the app has some: no key to open them with",
            ),
            Ok(Some((seq, _))) => match store.read(held, seq).await {
                Ok(_) => check(NAME, Status::Pass, "the key opens them"),
                Err(e) => failed(e),
            },
        }
    }

    fn slashed(&self) -> String {
        let prefix = self.prefix.trim_matches('/');
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        }
    }

    /// What the live nodes say of themselves.
    async fn nodes(&self) -> Check {
        const NAME: &str = "nodes";
        // It writes nothing, so it goes by this machine's clock, as `cluster status`.
        let (store, app) = (Arc::clone(&self.store), self.name);
        let read = Readers::read_on_own_clock(store, self.prefix, self.tenant, app);
        let readers = match read.await {
            Ok(readers) => readers,
            Err(e) => return check(NAME, Status::Error, e.to_string()),
        };
        let live = readers.live().count();
        let mut warned = Vec::new();
        let without: Vec<&str> = readers
            .live()
            .filter(|node| !node.reads_secrets)
            .map(|node| node.id.as_str())
            .collect();
        if !without.is_empty() {
            warned.push(format!(
                "{} run with --no-secrets, or a version that reads no secrets: they hold no key",
                without.join(", ")
            ));
        }
        if let Some(form) = upgrade::format("wasmkeep-state-key 1")
            && let Err(blocked) = readers.gate(form)
        {
            warned.push(format!("not ready to be encrypted: {blocked}"));
        }
        warned.extend(
            readers
                .live()
                .filter_map(wasmkeep_cli::waiting::older_stores),
        );
        if live == 0 {
            warned.push("none is live, so none was asked".into());
        }
        if warned.is_empty() {
            check(NAME, Status::Pass, format!("{live} live, all ready"))
        } else {
            check(NAME, Status::Warn, warned.join("; "))
        }
    }
}

/// Whether the key opens the app's data keys, if it has any.
async fn data_keys(keys: &StateKeys, held: &[SecretsKey]) -> Check {
    const NAME: &str = "data-keys";
    let failed = |e: StateKeyError| match e {
        // Said once, by what is missing.
        StateKeyError::Bucket(_) => check(NAME, Status::Error, e.to_string()),
        e => check(NAME, Status::Fail, e.to_string()),
    };
    match keys.current().await {
        Err(e) => failed(e),
        Ok(None) => check(NAME, Status::Pass, "none: the app is not encrypted"),
        Ok(Some(_)) if held.is_empty() => check(
            NAME,
            Status::Skipped,
            "the app has some: no key to open them with",
        ),
        Ok(Some(_)) => match keys.read_current(held).await {
            Ok(Some((current, _))) => check(
                NAME,
                Status::Pass,
                format!("the key opens data key {}, the current one", current.number),
            ),
            Ok(None) => check(NAME, Status::Error, "they went away while they were read"),
            Err(e) => failed(e),
        },
    }
}

/// The exit code: 1 if something is missing, 2 if that is not known, else 0.
pub(super) fn exit_code(checks: &[Check]) -> i32 {
    let any = |status| checks.iter().any(|check| check.status == status);
    if any(Status::Fail) {
        1
    } else if any(Status::Error) {
        2
    } else {
        0
    }
}

/// The last line.
pub(super) fn summary(checks: &[Check]) -> String {
    let named = |status| -> Vec<&str> {
        let of = checks.iter().filter(|check| check.status == status);
        of.map(|check| check.name).collect()
    };
    match exit_code(checks) {
        1 => format!(
            "something is missing: {}. Mend it before the app's state is encrypted",
            named(Status::Fail).join(", ")
        ),
        2 => format!(
            "could not finish: {} did not complete (no verdict)",
            named(Status::Error).join(", ")
        ),
        _ => "nothing is missing on this machine, as far as these checks see. Run them on each \
              node, and wherever a job reads the app's history"
            .into(),
    }
}

#[cfg(test)]
mod tests;
