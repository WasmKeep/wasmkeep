//! A deploy over a current version that lost an object (ADR 0012,
//! amendment of 2026-12-23): the way back that keeps the app's actors and
//! files.
//!
//! A deploy starts from the current version and a rollback reads it, so
//! with its manifest, or a configuration the manifest names, gone from the
//! bucket, both are refused. [`Changes::replace_lost`] goes on. It is still
//! the app's next deploy, not a first one: over the same `current`, with
//! the next `seq` (a node or an actor that ran the lost version takes it),
//! checked against the app's upgrade floor, its live nodes and every
//! format's gate.
//!
//! **A configuration is lost, the manifest reads** ([`Lost::Configs`]): the
//! deploy starts from it as any other. What the manifest says is kept or
//! shown as a change, and only the lost configurations are asked for again.
//! The version's `previous` is the lost one's, which cannot be gone back to.
//!
//! **The manifest is lost** ([`Lost::Manifest`]): nobody can tell any more
//! which classes the app had, or who may reach them. The operator can, and
//! the deploy writes the whole next version from what it is given. What the
//! lost version would have been asked for, this asks of the command:
//!
//! - a rule for each class: without one a class is open to the network, and
//!   nothing can say that it was not before;
//! - every class the app is known to have had, from what is left of the
//!   version and from the ownership records of its actors: given, or named
//!   as left out.
//!
//! What is left of the lost version is removed once another is current.

use std::collections::BTreeSet;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::{AppRef, Changes, Current, DeployError, FrontChange, Manifest, provider};
use crate::actor::FRONT_CLASS as FRONT;

/// How long after it found the current version lost a deploy asks again,
/// before it replaces it: against a store whose answers lag.
const ASK_AGAIN: Duration = Duration::from_secs(2);

/// What the version `current` names has lost.
#[derive(Debug, PartialEq)]
pub(super) enum Lost {
    /// Its manifest: what it was cannot be told.
    Manifest,
    /// The configurations of these classes (`_front` for the front), which
    /// its manifest names.
    Configs(Box<Manifest>, Vec<String>),
}

impl AppRef {
    /// What the version `current` names has lost, if that is why reading it
    /// failed with `error`. An object that is there and cannot be read is
    /// not lost: a newer `wasmkeep` may read it. A lost one does not come
    /// back by itself: a version's objects are written before `current`
    /// names it.
    pub(super) async fn lost(
        &self,
        current: &Current,
        error: &DeployError,
    ) -> Result<Option<Lost>, DeployError> {
        if !matches!(error, DeployError::Corrupt(_)) {
            return Ok(None);
        }
        let version = &current.version;
        if !self.exists(&format!("{version}/manifest")).await? {
            return Ok(Some(Lost::Manifest));
        }
        let Ok(manifest) = self.runnable_manifest(version).await else {
            return Ok(None);
        };
        let mut lost = Vec::new();
        for class in manifest.config.keys() {
            if !self.exists(&format!("{version}/{class}.config")).await? {
                lost.push(class.clone());
            }
        }
        Ok((!lost.is_empty()).then(|| Lost::Configs(Box::new(manifest), lost)))
    }

    /// `error`, met while reading the version `current` names, as a command
    /// that needs that version reports it: what is lost, and the way back.
    pub(super) async fn or_lost(&self, current: &Current, error: DeployError) -> DeployError {
        let (what, how) = match self.lost(current, &error).await {
            Ok(None) => return error,
            Err(e) => return e,
            Ok(Some(Lost::Manifest)) => (
                "its manifest: what it was cannot be told".to_owned(),
                "every class with its access rule, and its front, configuration, connections \
                 and assets; a deploy from the project file gives them all",
            ),
            Ok(Some(Lost::Configs(_, classes))) => (
                format!("the configuration of {}", classes.join(", ")),
                "that configuration; the rest is kept",
            ),
        };
        DeployError::Refused(format!(
            "{}: the current version, {}, has lost {what}. The app's actors and files are not \
             concerned. Deploy with --replace-lost-version, giving {how}. Nothing was changed",
            self.name(),
            current.version
        ))
    }

    /// Asks again whether the version `current` names lost what `error`
    /// said, for a command about to replace it.
    pub(super) async fn still_lost(
        &self,
        current: &Current,
        error: &DeployError,
        found: &Lost,
    ) -> Result<(), DeployError> {
        tokio::time::sleep(ASK_AGAIN).await;
        if self.lost(current, error).await?.as_ref() == Some(found) {
            return Ok(());
        }
        Err(self.there_after_all(current))
    }

    fn there_after_all(&self, current: &Current) -> DeployError {
        DeployError::Refused(format!(
            "{}: an object of the current version, {}, that the bucket said was gone is there: \
             the bucket's answers lag. Wait, then deploy without --replace-lost-version. Nothing \
             was changed",
            self.name(),
            current.version
        ))
    }

    /// Whether `changes` say what becomes of each lost configuration of
    /// `lost`: given again, removed, or gone with its class. `without`
    /// leaves one out too.
    ///
    /// # Errors
    /// The ones it does not say.
    pub(super) fn check_replaces_configs(
        &self,
        lost: &[String],
        changes: &Changes,
        without: &[String],
    ) -> Result<(), DeployError> {
        let said = |class: &str| {
            let changed = if class == FRONT {
                changes.front_config.is_some() || matches!(changes.front, FrontChange::Remove)
            } else {
                let kept =
                    |classes: &Vec<(String, Vec<u8>)>| classes.iter().any(|(c, _)| c == class);
                changes.config.iter().any(|(c, _)| c == class)
                    || !changes.classes.as_ref().is_none_or(kept)
            };
            changed || without.iter().any(|name| name == class)
        };
        let unsaid: Vec<&str> = lost
            .iter()
            .map(String::as_str)
            .filter(|c| !said(c))
            .collect();
        if unsaid.is_empty() {
            return Ok(());
        }
        Err(DeployError::Refused(format!(
            "{}: the configuration of {} is lost, and this deploy does not give it: give it \
             (--config CLASS=FILE, --front-config FILE), or go without it with --without NAME",
            self.name(),
            unsaid.join(", ")
        )))
    }

    /// What a deploy that replaces a version without a manifest says before
    /// it switches: nothing of that version shows in its changes.
    pub(super) async fn lost_notes(&self, changes: &Changes) -> Result<Vec<String>, DeployError> {
        let mut notes = vec![
            "the version before is lost: nothing can say what its rate limits, connections, \
             static assets, idle limits, modes of writes and required names were. What this \
             deploy does not give is not there. There is no version to roll back to until the \
             next deploy"
                .to_owned(),
        ];
        if matches!(changes.assets, crate::assets::Change::Keep) {
            let index = self.path("_assets/index");
            let held = self.store.list(Some(&index)).try_next().await;
            if held.map_err(provider)?.is_some() {
                notes.push(
                    "the bucket holds static assets of this app, and this deploy gives none: \
                     they are no longer served, and a later collection removes them. Deploy from \
                     the project file, or give --assets"
                        .to_owned(),
                );
            }
        }
        Ok(notes)
    }

    /// What a deploy says of the holds of sharded maps that were in lost configuration:
    /// of the classes `lost`, or of all that it gives (`None`: the whole version is
    /// lost).
    pub(super) async fn lost_holds(
        &self,
        current: &Current,
        changes: &Changes,
        lost: Option<&[String]>,
    ) -> Option<String> {
        let given = || changes.classes.iter().flatten();
        let mut with_shards = Vec::new();
        match lost {
            None => {
                let of_maps = given().filter(|(_, wasm)| super::hold::has_shards(wasm));
                with_shards.extend(of_maps.map(|(class, _)| class.as_str()));
            }
            Some(lost) => {
                for class in lost.iter().filter(|c| *c != FRONT) {
                    let of_map = match given().find(|(c, _)| c == class) {
                        Some((_, wasm)) => super::hold::has_shards(wasm),
                        // Gone with its class.
                        None if changes.classes.is_some() => false,
                        // Kept. One that cannot be read is told too.
                        None => {
                            let kept = format!("{}/{class}.wasm", current.version);
                            let kept = self.get(&kept).await.ok().flatten();
                            kept.is_none_or(|(wasm, _)| super::hold::has_shards(&wasm))
                        }
                    };
                    if of_map {
                        with_shards.push(class);
                    }
                }
            }
        }
        super::hold::unknown(&with_shards)
    }

    /// Whether `changes`, given to replace the version `current` names,
    /// whose manifest is lost, say enough to be a whole version (the
    /// module's list).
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

    /// The parts the app is known to have had, unless the listing shows the
    /// manifest (a store whose answers lag): a class or the front by its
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
            .map_err(provider)?;
        for object in left {
            let Some(file) = object.location.filename() else {
                continue;
            };
            if file == "manifest" {
                return Err(self.there_after_all(current));
            }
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
            .map_err(provider)?;
        known.extend(
            listed
                .common_prefixes
                .iter()
                .filter_map(|p| p.filename().map(str::to_owned)),
        );
        Ok(known)
    }
}
