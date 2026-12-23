//! A deploy over a current version that lost its manifest (ADR 0012,
//! amendment of 2026-12-23): the way back that keeps the app's actors and
//! files.
//!
//! A deploy starts from the current version and a rollback reads it, so
//! with its manifest gone both are refused: nobody can tell any more which
//! classes the app had, or who may reach them. The operator can, and says
//! so with [`Changes::replace_lost`]: the deploy then writes the whole next
//! version from what it is given. It is still the app's next deploy, not a
//! first one: over the same `current`, with the next `seq` (a node or an
//! actor that ran the lost version takes it), checked against the app's
//! upgrade floor, its live nodes and every format's gate. What the lost
//! version would have been asked for, this asks of the command:
//!
//! - a rule for each class: without one a class is open to the network, and
//!   nothing can say that it was not before;
//! - every class the app is known to have had, from what is left of the
//!   version and from the ownership records of its actors: given, or named
//!   as left out.

use std::collections::BTreeSet;

use futures_util::TryStreamExt as _;
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::{AppRef, Changes, Current, DeployError, FrontChange, bucket};
use crate::actor::FRONT_CLASS as FRONT;

impl AppRef {
    /// `error`, met while reading the version `current` names, as the
    /// command that needs it reports it: [`Self::lost`] if the manifest, or
    /// a configuration it names, is absent. One that is there and cannot be
    /// read keeps its own error: a newer `wasmkeep` may read it.
    pub(super) async fn or_lost(&self, current: &Current, error: DeployError) -> DeployError {
        match self.is_lost(current, &error).await {
            Ok(true) => self.lost(current),
            Ok(false) => error,
            Err(e) => e,
        }
    }

    /// Whether `error`, met while reading the version `current` names, is
    /// that its manifest or a configuration it names is absent. Neither
    /// comes back by itself: a version's objects are written before
    /// `current` names it.
    pub(super) async fn is_lost(
        &self,
        current: &Current,
        error: &DeployError,
    ) -> Result<bool, DeployError> {
        if !matches!(error, DeployError::Corrupt(_)) {
            return Ok(false);
        }
        let version = &current.version;
        if !self.exists(&format!("{version}/manifest")).await? {
            return Ok(true);
        }
        let Ok(manifest) = self.manifest(version).await else {
            return Ok(false);
        };
        for class in manifest.config.keys() {
            if !self.exists(&format!("{version}/{class}.config")).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Why a command that needs the lost version is refused, and the way
    /// back.
    fn lost(&self, current: &Current) -> DeployError {
        DeployError::Refused(format!(
            "{}: the current version, {}, lost its manifest or a configuration in the bucket, so \
             what it was cannot be told. The app's actors and files are not concerned. Deploy it \
             whole with --replace-lost-version: every class with its access rule, and its front, \
             configuration, connections and assets. Nothing was changed",
            self.name(),
            current.version
        ))
    }

    /// Whether `changes`, given to replace the lost version `current`
    /// names, say enough to be a whole version (the module's list).
    ///
    /// # Errors
    /// What is missing, or the bucket.
    pub(super) async fn check_replaces_lost(
        &self,
        current: &Current,
        changes: &Changes,
        without: &[String],
    ) -> Result<(), DeployError> {
        let refused = |why: String| DeployError::Refused(format!("{}: {why}", self.name()));
        let classes: BTreeSet<&str> = changes
            .classes
            .iter()
            .flatten()
            .map(|(name, _)| name.as_str())
            .collect();
        let ruled: BTreeSet<&str> = changes.access.iter().map(|(c, _)| c.as_str()).collect();
        let open: Vec<&str> = classes.difference(&ruled).copied().collect();
        if !open.is_empty() {
            return Err(refused(format!(
                "--replace-lost-version needs an access rule for each class, since the ones they \
                 had are lost; without one: {}. Give --access CLASS=MODE (`open` too)",
                open.join(", ")
            )));
        }
        // What the command speaks of, a removal included.
        let mut said: BTreeSet<String> = classes.iter().map(|c| (*c).to_owned()).collect();
        said.extend(changes.config.iter().map(|(c, _)| format!("{c}.config")));
        if !matches!(changes.front, FrontChange::Keep) {
            said.insert(FRONT.to_owned());
        }
        if changes.front_config.is_some() || matches!(changes.front, FrontChange::Remove) {
            said.insert(format!("{FRONT}.config"));
        }
        for name in without {
            said.insert(name.clone());
            said.insert(format!("{name}.config"));
        }
        let missing: Vec<String> = self
            .known_parts(current)
            .await?
            .into_iter()
            .filter(|part| !said.contains(part))
            .collect();
        if !missing.is_empty() {
            return Err(refused(format!(
                "the lost version, or an actor in the bucket, had what this deploy does not \
                 give: {}. Give each, or leave it out with --without NAME (its actors stay in \
                 the bucket, and answer again once a deploy gives the class)",
                missing.join(", ")
            )));
        }
        Ok(())
    }

    /// The parts the app is known to have had: a class or the front by its
    /// name, a configuration as `<class>.config`. From the objects left of
    /// the version `current` names, and the classes of the app's ownership
    /// records.
    async fn known_parts(&self, current: &Current) -> Result<BTreeSet<String>, DeployError> {
        let mut known = BTreeSet::new();
        let left: Vec<_> = self
            .store
            .list(Some(&self.path(&current.version)))
            .try_collect()
            .await
            .map_err(bucket)?;
        for object in left {
            let Some(file) = object.location.filename() else {
                continue;
            };
            if let Some(class) = file.strip_suffix(".wasm") {
                known.insert(class.to_owned());
            } else if file.ends_with(".config") {
                known.insert(file.to_owned());
            }
        }
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let owners = StorePath::from(root.bucket_base(Family::Owners));
        let listed = self
            .store
            .list_with_delimiter(Some(&owners))
            .await
            .map_err(bucket)?;
        known.extend(
            listed
                .common_prefixes
                .iter()
                .filter_map(|p| p.filename().map(str::to_owned)),
        );
        Ok(known)
    }
}
