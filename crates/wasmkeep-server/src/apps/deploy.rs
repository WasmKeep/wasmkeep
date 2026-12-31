use std::collections::BTreeMap;
use std::time::Duration;

use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};
use sha2::{Digest, Sha256};
use wasmkeep_runtime::Runtime;

use super::lost::Lost;
use super::{
    AppRef, Changes, Current, DeployError, Deployed, Diff, FrontChange, Manifest, Settings,
    StorageImports, Writes, assets_deploy, error_chain, format_config, hex, limits, provider,
};
use crate::ActorService;
use crate::access::AccessRules;
use crate::actor::FRONT_CLASS as FRONT;
use crate::env::Vars;
use crate::operator::{Step, Target};

/// The command that publishes a version ([`AppRef::publish`]), as its
/// errors speak of it.
#[derive(Debug, Clone, Copy)]
struct Doing {
    /// `deployed` or `rolled back`.
    done: &'static str,
    /// What to do about a command that switched `current` and failed after.
    after: &'static str,
}

const DEPLOY: Doing = Doing {
    done: "deployed",
    after: "a deploy run again checks the version's objects",
};
const ROLLBACK: Doing = Doing {
    done: "rolled back",
    after: "do not run the rollback again (it would go one more version back)",
};

/// What a new version's directory gets: its manifest, objects given as
/// bytes (file and content), and objects copied inside the bucket (the
/// version they come from, and the file).
struct Contents<'a> {
    version: String,
    manifest: &'a Manifest,
    uploads: &'a [(String, Vec<u8>)],
    copies: &'a [(String, String)],
    /// The version whose manifest alone names the static assets of this one: they are
    /// neither written nor waited for, and stay as long as a manifest names them.
    assets_of: Option<&'a str>,
}

/// A read-only rollback proposal. Both manifests and the conditional
/// write token stay with the read that supplied the displayed changes.
#[derive(Debug, PartialEq)]
pub struct RollbackPlan {
    pub current: Current,
    pub previous: String,
    pub diff: Diff,
    app: String,
    read: UpdateVersion,
    manifest: Manifest,
    back: Manifest,
    /// The files of `back`, whose form is asked for once it is accepted.
    assets: Option<crate::assets::Index>,
    lifted: Vec<(String, Vec<u8>)>,
}

impl AppRef {
    /// Points `current` at `version`, conditionally on what was read.
    pub(super) async fn swap_current(
        &self,
        read: Option<UpdateVersion>,
        version: &str,
        seq: u64,
        trial: Option<Box<super::Trial>>,
    ) -> Result<(), DeployError> {
        let mode = match read {
            None => PutMode::Create,
            Some(v) => PutMode::Update(v),
        };
        let opts = PutOptions {
            mode,
            ..PutOptions::default()
        };
        // Rooted (ADR 0022), which implies marked.
        let body = Current {
            version: version.to_owned(),
            seq,
            marked: true,
            rooted: true,
            trial,
        }
        .format();
        let body = PutPayload::from(body.into_bytes());
        match self.store.put_opts(&self.path("current"), body, opts).await {
            Ok(_) => Ok(()),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Err(DeployError::Conflict),
            Err(e) => Err(provider(e)),
        }
    }

    /// The change marker after [`Self::swap_current`]: nodes on it read
    /// `current` when it changes. Retried, as the checks after a switch
    /// are; a failure is held by the caller until those checks ran, then
    /// reported (the switch is done either way).
    async fn announce_switch(&self) -> Result<(), String> {
        let mut written = self.announce_change().await;
        for wait in [250, 500] {
            if written.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(wait)).await;
            written = self.announce_change().await;
        }
        written.map_err(|e| e.to_string())
    }

    /// The objects of the version directory `version` that `manifest` names
    /// and the bucket does not hold, as keys under the app (`<version>/…`):
    /// the manifest itself, each class's component, the front's, and each
    /// `.config`. Not the static assets, which have their own markers (ADR
    /// 0030).
    ///
    /// Every writer of `current` calls it once `current` names `version`
    /// (#563). No collection deletes from a version written under a new id
    /// (#578); a restore writes back the ids it saved.
    ///
    /// # Errors
    /// The bucket did not answer the listing.
    pub async fn missing_objects(
        &self,
        version: &str,
        manifest: &Manifest,
    ) -> Result<Vec<String>, DeployError> {
        use futures_util::TryStreamExt as _;
        let held: std::collections::HashSet<String> = self
            .store
            .list(Some(&self.path(version)))
            .map_ok(|o| o.location.to_string())
            .try_collect()
            .await
            .map_err(provider)?;
        let mut named = vec!["manifest".to_owned()];
        named.extend(manifest.classes.keys().map(|c| format!("{c}.wasm")));
        if manifest.front.is_some() {
            named.push(format!("{FRONT}.wasm"));
        }
        named.extend(manifest.config.keys().map(|c| format!("{c}.config")));
        Ok(named
            .into_iter()
            .map(|file| format!("{version}/{file}"))
            .filter(|key| !held.contains(self.path(key).as_ref()))
            .collect())
    }

    /// Validates the components, uploads them and makes them current, with
    /// no rules or configuration. Deploying what is current changes nothing.
    pub async fn deploy(
        &self,
        runtime: &Runtime,
        classes: Vec<(String, Vec<u8>)>,
    ) -> Result<Current, DeployError> {
        self.deploy_version(runtime, classes, &AccessRules::default(), BTreeMap::new())
            .await
    }

    /// Deploys exactly this version: these classes, rules and
    /// configuration (stored in the clear: no secrets), and no required
    /// names (`requires`: use [`Self::deploy_changes`]). Rules and
    /// configuration must name classes of the version; a class with no
    /// values has no configuration. [`Self::deploy_changes`] is what
    /// `wasmkeep deploy` uses: this one, for tests and embedders, lifts every hold of a
    /// sharded map that it does not name, without a word.
    pub async fn deploy_version(
        &self,
        runtime: &Runtime,
        classes: Vec<(String, Vec<u8>)>,
        access: &AccessRules,
        config: BTreeMap<String, Vars>,
    ) -> Result<Current, DeployError> {
        // Exactly this version: no front either.
        let changes = Changes {
            classes: Some(classes),
            front: FrontChange::Remove,
            schedules: Some(Default::default()),
            ..Changes::default()
        };
        let set = Settings {
            access: access.clone(),
            config,
        };
        Ok(self
            .write(runtime, changes, Some(set), &mut |_| true)
            .await?
            .current)
    }

    /// `wasmkeep deploy` (ADR 0013): starting from the current version,
    /// replaces the classes if given (else keeps them, copied inside the
    /// bucket), sets the rules and configuration named, and keeps the rest.
    /// Reports what changed. Deploying what is current changes nothing.
    pub async fn deploy_changes(
        &self,
        runtime: &Runtime,
        changes: Changes,
    ) -> Result<Deployed, DeployError> {
        Box::pin(self.write(runtime, changes, None, &mut |_| true)).await
    }

    /// [`Self::deploy_changes`], showing `plan` what the deploy changes
    /// before anything is uploaded or switched (ADR 0026: the deploy says
    /// what it removes before it switches). `plan` returning `false` stops
    /// the deploy there with [`DeployError::Stopped`]. A deploy that
    /// changes nothing does not call it.
    pub async fn deploy_changes_with(
        &self,
        runtime: &Runtime,
        changes: Changes,
        mut plan: impl FnMut(&Diff) -> bool + Send,
    ) -> Result<Deployed, DeployError> {
        self.write(runtime, changes, None, &mut plan).await
    }

    /// Builds the new version on the current one and makes it current.
    /// `exact`: the version's whole rules and configuration (else the
    /// current ones, with `changes` applied).
    async fn write(
        &self,
        runtime: &Runtime,
        mut changes: Changes,
        exact: Option<Settings>,
        plan: &mut (dyn FnMut(&Diff) -> bool + Send),
    ) -> Result<Deployed, DeployError> {
        // A declined plan must leave even the tombstone alone. Only plan a
        // first deploy here. Never base it on a partially deleted version.
        let recreate =
            self.recreate_on_deploy && self.check_recreate(super::LATE_WRITES).await?.is_some();
        if !recreate {
            self.check_not_deleted().await?;
        }
        let every_rule = changes.every_rule;
        // What the components given import of `storage` beyond 0.4.1's
        // (ADR 0034, section 15): checked against the live nodes below.
        let mut imports = Vec::new();
        // The classes kept from the current version: each read by the
        // import check (ADR 0052, section 9), whatever the words.
        let mut kept = Vec::new();
        if let Some(classes) = &changes.classes {
            // A class given twice: the manifest would name the last bytes
            // and the bucket keep the first (each upload is create-only).
            let mut seen = std::collections::BTreeSet::new();
            for (name, _) in classes {
                if !seen.insert(name.as_str()) {
                    return Err(DeployError::Invalid(
                        name.clone(),
                        "class given twice".into(),
                    ));
                }
            }
            let mut compiled = Vec::new();
            for (name, bytes) in classes {
                // An import this build does not link, named before the
                // link check's own error (ADR 0052, section 9).
                if let Some(why) = super::unlinked(&format!("class {name}"), bytes) {
                    return Err(DeployError::Refused(format!("{}: {why}", self.name())));
                }
                let component = runtime
                    .compile(bytes)
                    .map_err(|e| DeployError::Invalid(name.clone(), format!("{e:#}")))?;
                compiled.push((name.clone(), component));
            }
            for (name, component) in &compiled {
                imports.push((name.clone(), StorageImports::of(runtime, component)));
            }
            ActorService::validate(runtime, &compiled)
                .map_err(|(name, e)| DeployError::Invalid(name, e))?;
        }
        // The front is checked before anything is written too (ADR 0023).
        if let FrontChange::Set(bytes) = &changes.front {
            if let Some(why) = super::unlinked("the front", bytes) {
                return Err(DeployError::Refused(format!("{}: {why}", self.name())));
            }
            let component = runtime
                .compile(bytes)
                .map_err(|e| DeployError::Front(format!("{e:#}")))?;
            let front_imports = StorageImports::of(runtime, &component);
            crate::front::validate(runtime, &component)
                .await
                .map_err(|e| DeployError::Front(error_chain(&e)))?;
            // A front that keeps files needs `blobs` as a class does.
            imports.push((FRONT.to_owned(), front_imports));
        }

        let read = self.read_current().await?;
        if recreate && read.is_some() {
            return Err(DeployError::Conflict);
        }
        self.check_encrypts(read.is_some()).await?;
        if let Some(seq) = changes.only_on
            && read.as_ref().is_none_or(|(current, _)| current.seq != seq)
        {
            return Err(DeployError::Conflict);
        }
        let mut recreated = None;
        if read.is_none() {
            self.check_new().await?;
            recreated = self.recreated().await?;
        }
        // What a version that lost an object is replaced by: what to say of
        // it, and the version before it, which the new one follows.
        let mut lost_notes = Vec::new();
        let mut lost_holds = None;
        let mut follows = None;
        let base = match &read {
            Some((current, _)) => {
                let read = async {
                    let manifest = self.runnable_manifest(&current.version).await?;
                    manifest.check_job_sequence(current.seq).map_err(|why| {
                        DeployError::Corrupt(format!("{}/manifest ({why})", current.version))
                    })?;
                    // Kept from it unless the whole set is given, so it must be
                    // readable then: a deploy never drops rules it could not read.
                    let settings = match self.settings(&current.version, &manifest).await {
                        Ok((access, config)) => Settings { access, config },
                        Err(_) if exact.is_some() => Settings::default(),
                        Err(e) => return Err(e),
                    };
                    Ok((current.clone(), manifest, settings))
                };
                match (read.await, &changes.replace_lost) {
                    (Ok(read), None) => Some(read),
                    (Ok(_), Some(_)) => {
                        return Err(DeployError::Refused(format!(
                            "{}: --replace-lost-version, and the current version, {}, is not \
                             lost: deploy without it",
                            self.name(),
                            current.version
                        )));
                    }
                    (Err(e), None) => return Err(self.or_lost(current, e).await),
                    (Err(e), Some(without)) => {
                        let Some(lost) = self.lost(current, &e).await? else {
                            return Err(e);
                        };
                        match &lost {
                            Lost::Manifest => {
                                self.check_replaces_lost(current, &changes, without).await?;
                                self.still_lost(current, &e, &lost).await?;
                                lost_notes = self.lost_notes(&changes).await?;
                                lost_holds = self.lost_holds(current, &changes, None).await;
                                None
                            }
                            Lost::Configs(manifest, classes) => {
                                self.check_replaces_configs(classes, &changes, without)?;
                                lost_holds =
                                    self.lost_holds(current, &changes, Some(classes)).await;
                                self.still_lost(current, &e, &lost).await?;
                                let mut left = (**manifest).clone();
                                left.config.retain(|class, _| !classes.contains(class));
                                let (access, config) =
                                    self.settings(&current.version, &left).await?;
                                follows = Some(manifest.previous.clone());
                                Some((
                                    current.clone(),
                                    (**manifest).clone(),
                                    Settings { access, config },
                                ))
                            }
                        }
                    }
                }
            }
            None if changes.replace_lost.is_some() => {
                return Err(DeployError::Refused(format!(
                    "{}: --replace-lost-version, and this app has no current version in this \
                     bucket: check --app, and the prefix in --bucket. Nothing was changed",
                    self.name()
                )));
            }
            None => None,
        };

        let mut old_index = None;
        // Whether what changes of the site can be told.
        let mut site_known = matches!(changes.assets, crate::assets::Change::Set(_));
        let assets = match &mut changes.assets {
            crate::assets::Change::Keep => base.as_ref().and_then(|(_, m, _)| m.assets.clone()),
            crate::assets::Change::Remove => None,
            crate::assets::Change::Set(bundle) => {
                // The protected names are the deploy's to compute, from the
                // index it replaces; never the caller's.
                self.plan_site(&mut bundle.index, recreate).await?;
                bundle.index.protected.clear();
                bundle.index.validate().map_err(DeployError::Refused)?;
                for file in bundle.index.files.values() {
                    for c in file.contents() {
                        let bytes = bundle.contents.get(&c.digest).ok_or_else(|| {
                            DeployError::Refused(format!("missing local asset {}", c.digest))
                        })?;
                        if bytes.len() as u64 != c.size || crate::assets::digest(bytes) != c.digest
                        {
                            return Err(DeployError::Refused(format!(
                                "invalid local asset {}",
                                c.digest
                            )));
                        }
                    }
                }
                let mut hash = crate::assets::digest(&bundle.index.bytes());
                // An unchanged index can repair itself even when its stored copy
                // is lost. Compare immutable names when the old index survives.
                // The old index is read even when the new one declares no
                // prefix: browsers hold the preceding version's immutable
                // files for a year, so a name it declared immutable keeps its
                // bytes whether or not the new version still declares it.
                if let Some((current, manifest, _)) = &base
                    && let Some(old_hash) = &manifest.assets
                    && old_hash != &hash
                {
                    let old = self.read_assets_index_if_present(old_hash).await?;
                    site_known = old.is_some();
                    old_index.clone_from(&old);
                    match old {
                        None => eprintln!(
                            "warning: old assets index {old_hash} is missing; immutable names cannot be compared; deploying supplied --assets"
                        ),
                        // The same files and rules: the same index, its
                        // protected names kept, and nothing new to write.
                        Some(old)
                            if crate::assets::Index {
                                protected: BTreeMap::new(),
                                ..old.clone()
                            } == bundle.index =>
                        {
                            bundle.index.protected = old.protected;
                            hash = old_hash.clone();
                        }
                        Some(old) => {
                            // The names the old index served immutable, and
                            // those it carried (#487); refused if one changes.
                            let carried = crate::assets::carry(&old, &bundle.index, current.seq)
                                .map_err(DeployError::Refused)?;
                            if !carried.is_empty() {
                                bundle.index.protected = carried;
                                if let Some((dropped, seq)) = bundle.index.trim_protected() {
                                    eprintln!(
                                        "warning: {dropped} protected asset names dropped, the oldest first (up to the version of deploy {seq}): an index keeps at most {} of them",
                                        crate::assets::MAX_PROTECTED
                                    );
                                }
                                hash = crate::assets::digest(&bundle.index.bytes());
                            }
                        }
                    }
                }
                Some(hash)
            }
        };
        // The front, and what to write for it: given, kept (copied inside
        // the bucket, as classes are), or removed.
        let mut uploads = Vec::new();
        let mut copies = Vec::new();
        let front: Option<String> = match changes.front {
            FrontChange::Set(bytes) => {
                let digest = hex(&Sha256::digest(&bytes));
                uploads.push((format!("{FRONT}.wasm"), bytes));
                Some(digest)
            }
            FrontChange::Keep => match &base {
                Some((current, manifest, _)) => manifest.front.clone().inspect(|_| {
                    copies.push((current.version.clone(), format!("{FRONT}.wasm")));
                    kept.push((current.version.clone(), FRONT.to_owned()));
                }),
                None => None,
            },
            FrontChange::Remove => None,
        };
        let has_front = front.is_some();
        // Front values for a version without a front: a mistake, not a no-op.
        let gives_values = changes
            .front_config
            .as_ref()
            .is_some_and(|c| c.as_ref().is_some_and(|v| !v.is_empty()))
            || changes
                .front_requires
                .as_ref()
                .is_some_and(|n| !n.is_empty());
        if gives_values && !has_front {
            return Err(DeployError::Front(
                "front configuration or required names for a version without a front: \
                 give the front (--front PATH)"
                    .into(),
            ));
        }
        // Removing them without a front: nothing to remove.
        let (front_config, front_requires) = if has_front {
            (changes.front_config, changes.front_requires)
        } else {
            (None, None)
        };

        // The class table, and what to write for it.
        let table: BTreeMap<String, String> = match changes.classes {
            Some(classes) => classes
                .into_iter()
                .map(|(name, bytes)| {
                    let digest = hex(&Sha256::digest(&bytes));
                    uploads.push((format!("{name}.wasm"), bytes));
                    (name, digest)
                })
                .collect(),
            None => match &base {
                Some((current, manifest, _)) => {
                    for class in manifest.classes.keys() {
                        copies.push((current.version.clone(), format!("{class}.wasm")));
                        kept.push((current.version.clone(), class.clone()));
                    }
                    manifest.classes.clone()
                }
                // A first deploy may give a front alone (ADR 0023).
                None if has_front || assets.is_some() => BTreeMap::new(),
                None => {
                    return Err(DeployError::Nothing(
                        "nothing is deployed yet: give the classes (--actor) or a front (--front)",
                    ));
                }
            },
        };
        if table.is_empty()
            && !has_front
            && assets.is_none()
            && base.as_ref().is_some_and(|(_, m, _)| m.front.is_some())
        {
            return Err(DeployError::Nothing(
                "removing the front would leave a version with no class and no front",
            ));
        }
        // What may hold values: the classes, and the front's scope while
        // the version has a front.
        let scoped = |c: &str| table.contains_key(c) || (has_front && c == FRONT);

        // Rules and values: the whole set given, or the current ones kept
        // for the classes still there (and the front's while it stays),
        // with the changes applied.
        let keep_requires = exact.is_none();
        let mut set = match exact {
            Some(set) => set,
            None => {
                let mut set = base.as_ref().map(|(_, _, s)| s.clone()).unwrap_or_default();
                set.access.retain(|c| table.contains_key(c));
                set.config.retain(|c, _| scoped(c));
                set
            }
        };
        for (class, spec) in &changes.access {
            if !table.contains_key(class) {
                return Err(DeployError::Invalid(
                    class.clone(),
                    "an access rule for a class this version does not have".into(),
                ));
            }
            set.access
                .replace(class, spec)
                .map_err(|e| DeployError::Invalid(class.clone(), e))?;
        }
        // Of what is kept: configuration that is given says for itself.
        for lift in &changes.lift_hold {
            let class = lift
                .split_once('/')
                .map_or(lift.as_str(), |(class, _)| class);
            if !changes.config.iter().any(|(c, _)| c == class) {
                super::hold::lift(&mut set.config, lift);
            }
        }
        let front_config = front_config.map(|v| (FRONT.to_owned(), v));
        for (class, vars) in changes.config.into_iter().chain(front_config) {
            if !scoped(&class) {
                return Err(DeployError::Invalid(
                    class,
                    "configuration for a class this version does not have".into(),
                ));
            }
            if let Some(Err(e)) = vars.as_ref().map(crate::env::refuse_host_names) {
                return Err(DeployError::Invalid(class, e));
            }
            match vars {
                Some(vars) if !vars.is_empty() => {
                    set.config.insert(class, vars);
                }
                _ => {
                    set.config.remove(&class);
                }
            }
        }

        // Required names: the current ones kept for the classes still
        // there and the front while it stays (unless the whole set is
        // given), with the changes applied.
        let mut requires: BTreeMap<String, std::collections::BTreeSet<String>> =
            match (keep_requires, &base) {
                (true, Some((_, m, _))) => m
                    .requires
                    .iter()
                    .filter(|(c, _)| scoped(c))
                    .map(|(c, n)| (c.clone(), n.clone()))
                    .collect(),
                _ => BTreeMap::new(),
            };
        let front_requires = front_requires.map(|n| (FRONT.to_owned(), n));
        for (class, names) in changes.requires.into_iter().chain(front_requires) {
            if !scoped(&class) {
                return Err(DeployError::Invalid(
                    class,
                    "required names for a class this version does not have".into(),
                ));
            }
            let bad =
                |n: &&String| !crate::env::valid_name(n) || n.starts_with(crate::env::HOST_PREFIX);
            if let Some(bad) = names.iter().find(bad) {
                return Err(DeployError::Invalid(class, format!("invalid name {bad:?}")));
            }
            if names.is_empty() {
                requires.remove(&class);
            } else {
                requires.insert(class, names);
            }
        }
        // Idle limits (ADR 0028): kept for the classes still there unless
        // the whole set is given, with the changes applied.
        let mut expire: BTreeMap<String, u64> = match (keep_requires, &base) {
            (true, Some((_, m, _))) => m
                .expire
                .iter()
                .filter(|(c, _)| table.contains_key(*c))
                .map(|(c, s)| (c.clone(), *s))
                .collect(),
            _ => BTreeMap::new(),
        };
        for (class, secs) in changes.expire {
            if !table.contains_key(&class) {
                return Err(DeployError::Invalid(
                    class,
                    "an idle limit for a class this version does not have".into(),
                ));
            }
            match secs {
                Some(secs)
                    if !(wasmkeep_cluster::expiry::MIN_IDLE_SECS
                        ..=wasmkeep_cluster::expiry::MAX_IDLE_SECS)
                        .contains(&secs) =>
                {
                    return Err(DeployError::Invalid(
                        class,
                        "an idle limit must be between 1h and 36500d".into(),
                    ));
                }
                Some(secs) => {
                    expire.insert(class, secs);
                }
                None => {
                    expire.remove(&class);
                }
            }
        }
        // How plain writes reach the bucket (ADR 0034): kept for the
        // classes still there unless the whole set is given, with the
        // changes applied. `strict` is the absence of a mode.
        let kept_modes =
            |set: &std::collections::BTreeSet<String>| -> std::collections::BTreeSet<String> {
                if keep_requires {
                    set.iter()
                        .filter(|c| table.contains_key(*c))
                        .cloned()
                        .collect()
                } else {
                    std::collections::BTreeSet::new()
                }
            };
        let (mut batched, mut peer_held, mut gated) = match &base {
            Some((_, m, _)) => (
                kept_modes(&m.batched),
                kept_modes(&m.peer_held),
                kept_modes(&m.gated),
            ),
            None => Default::default(),
        };
        for (class, writes) in changes.writes {
            if !table.contains_key(&class) {
                return Err(DeployError::Invalid(
                    class,
                    "a mode of writes for a class this version does not have".into(),
                ));
            }
            batched.remove(&class);
            peer_held.remove(&class);
            gated.remove(&class);
            match writes {
                Writes::Strict => {}
                Writes::Batched => {
                    batched.insert(class);
                }
                Writes::PeerHeld => {
                    peer_held.insert(class);
                }
                Writes::Gated => {
                    gated.insert(class);
                }
            }
        }
        // What the version asks of placement (ADR 0043, section 2): kept
        // for the classes still there unless the whole set is given, with
        // the changes applied, then checked as a whole.
        let mut placing = match (keep_requires, &base) {
            (true, Some((_, m, _))) => m.placing.kept(|c| table.contains_key(c)),
            _ => wasmkeep_cluster::placement::Asked::default(),
        };
        for (class, entry) in changes.apart {
            match entry {
                Some(other) => {
                    placing.apart.insert(class, other);
                }
                None => {
                    placing.apart.remove(&class);
                }
            }
        }
        for (class, entry) in changes.spread {
            match entry {
                Some(on) => {
                    placing.spread.insert(class, on);
                }
                None => {
                    placing.spread.remove(&class);
                }
            }
        }
        placing
            .check(|c| table.contains_key(c))
            .map_err(|(class, why)| DeployError::Invalid(class, why))?;
        // The connections (ADR 0032, section 3): replaced when given, else
        // kept; each checked, and each class it lists one this version has.
        let connections = match changes.connections.take() {
            Some(given) => given,
            None => base
                .as_ref()
                .map(|(_, m, _)| m.connections.clone())
                .unwrap_or_default(),
        };
        if connections.len() > super::manifest::MAX_CONNECTIONS {
            return Err(DeployError::Refused(format!(
                "{}: at most {} connections in a version",
                self.name(),
                super::manifest::MAX_CONNECTIONS
            )));
        }
        for (binding, connection) in &connections {
            connection
                .check(binding)
                .map_err(|why| DeployError::Refused(format!("{}: {why}", self.name())))?;
            for class in &connection.classes {
                if !table.contains_key(class) && !(has_front && class == FRONT) {
                    return Err(DeployError::Invalid(
                        class.clone(),
                        format!("connection {binding} lists a class this version does not have"),
                    ));
                }
            }
        }
        let schedules = super::jobs::ScheduleSet::select(
            changes.schedules.take(),
            base.as_ref().map(|(_, manifest, _)| manifest),
        );
        let mut manifest = Manifest {
            zones: schedules.zones,
            jobs: schedules.jobs,
            job_continuity: BTreeMap::new(),
            assets,
            previous: None,
            classes: table,
            front,
            access: BTreeMap::new(),
            config: BTreeMap::new(),
            requires,
            expire,
            batched,
            peer_held,
            gated,
            placing,
            connections,
            limits: changes.limits.clone().unwrap_or_else(|| {
                base.as_ref()
                    .map(|(_, m, _)| m.limits.clone())
                    .unwrap_or_default()
            }),
        };
        limits::validate(&manifest.limits).map_err(DeployError::Refused)?;
        for (class, _) in set.access.restricted() {
            if !manifest.classes.contains_key(&class) {
                return Err(DeployError::Invalid(
                    class,
                    "an access rule for a class this version does not have".into(),
                ));
            }
            if let Some(spec) = set.access.spec(&class) {
                manifest.access.insert(class, spec);
            }
        }
        // Every class's rule written, `open` included (ADR 0026): format 3.
        if every_rule {
            for class in manifest.classes.keys() {
                if !manifest.access.contains_key(class) {
                    manifest.access.insert(class.clone(), "open".to_owned());
                }
            }
        }
        // Stored as parsed, not as given: no comment (or commented-out
        // secret) is uploaded, and reformatting makes no new version.
        for (class, vars) in &set.config {
            if !manifest.classes.contains_key(class) && !(has_front && class == FRONT) {
                return Err(DeployError::Invalid(
                    class.clone(),
                    "configuration for a class this version does not have".into(),
                ));
            }
            if vars.is_empty() {
                continue;
            }
            let bytes = format_config(vars).into_bytes();
            if bytes.len() as u64 > crate::env::MAX_FILE {
                return Err(DeployError::Invalid(
                    class.clone(),
                    format!("configuration larger than {} bytes", crate::env::MAX_FILE),
                ));
            }
            manifest
                .config
                .insert(class.clone(), hex(&Sha256::digest(&bytes)));
            uploads.push((format!("{class}.config"), bytes));
        }

        if keep_requires {
            let none = Settings::default();
            let before = base.as_ref().map_or(&none, |(_, _, s)| s);
            let old = base.as_ref().map(|(_, m, _)| &m.classes);
            let known = |c: &str| {
                manifest.classes.contains_key(c) || old.is_some_and(|m| m.contains_key(c))
            };
            super::hold::check(&self.name(), (before, &set), known, &changes.lift_hold)?;
            let lifted = super::hold::lifted(before, &set);
            uploads.extend(lifted.map(|text| (super::hold::LIFTED.to_owned(), text)));
        }
        let sequence = next_sequence(read.as_ref().map(|(current, _)| current))?;
        manifest.assign_job_continuity(base.as_ref().map(|(_, manifest, _)| manifest), sequence);
        manifest
            .check_job_sequence(sequence)
            .map_err(DeployError::Refused)?;
        // Recreating a deleted app changes its tombstone before the full
        // reader check. Reject locally unsupported schedules before even
        // proposing or recording that operation or evaluating its calendar.
        manifest.require_support().map_err(DeployError::Refused)?;
        manifest
            .check_written_schedules()
            .map_err(DeployError::Refused)?;
        let mut diff = Diff::between(base.as_ref().map(|(_, m, s)| (m, s)), (&manifest, &set));
        let replaced = (!lost_notes.is_empty())
            .then(|| read.as_ref().map(|(current, _)| current.version.clone()))
            .flatten();
        if let crate::assets::Change::Set(bundle) = &changes.assets
            && site_known
        {
            // The same index was not read again.
            let old = match diff.assets {
                Some("unchanged") => Some(&bundle.index),
                _ => old_index.as_ref(),
            };
            diff.site_change(old, Some(&bundle.index));
        }
        diff.lost = lost_notes;
        diff.lost.extend(lost_holds);
        let unchanged = base
            .as_ref()
            .is_some_and(|(_, m, _)| m.identity() == manifest.identity());
        if let Some((current, _, _)) = &base {
            manifest.previous = follows.unwrap_or_else(|| Some(current.version.clone()));
        }
        // No node, and no later command, reads a larger one: `current` would name a
        // version that nothing loads.
        let size = manifest.format().len();
        if size > super::MAX_MANIFEST {
            return Err(DeployError::Refused(format!(
                "{}: this version's manifest would take {size} bytes, and a node reads 1 MiB at \
                 most: give it fewer or shorter required names, classes or rules. Nothing was \
                 written",
                self.name()
            )));
        }
        if !unchanged && !recreate {
            self.check_readers(&manifest).await?;
            self.check_imports(&imports, &kept, &manifest.gated).await?;
        } else if recreate && !manifest.jobs.is_empty() {
            // Refuse form 11 before recording intent or lifting the tombstone.
            self.check_recreated_readers(&manifest).await?;
        }
        if !unchanged && !plan(&diff) {
            return Err(DeployError::Stopped);
        }
        // The floor or the live nodes may have changed while the operator
        // read the plan. Check again before recording intent or lifting a tombstone.
        if unchanged {
            // No plan and no new readers, but repairs and collection still write.
            self.check_writer().await?;
        } else {
            if recreate {
                self.check_recreated_readers(&manifest).await?;
            } else {
                self.check_readers(&manifest).await?;
            }
            self.check_imports(&imports, &kept, &manifest.gated).await?;
        }
        let version = self
            .propose(read.as_ref().map(|r| &r.0), unchanged, None)
            .await?;
        if recreate {
            if !self.recreate(super::LATE_WRITES).await? {
                return Err(DeployError::Conflict);
            }
            self.check_not_deleted().await?;
            recreated = self.recreated().await?;
            self.check_readers(&manifest).await?;
            self.check_imports(&imports, &kept, &manifest.gated).await?;
        }
        // Accepted, and before it writes anything of the app: a fresh app is
        // born finalized (ADR 0043, section 3).
        self.born_finalized().await?;
        let encrypted = match &read {
            None => {
                self.begin_recorded_heads().await?;
                let encrypted = self.begin_encrypted(&version).await?;
                if !manifest.peer_held.is_empty() || !manifest.gated.is_empty() {
                    // It was judged by what the app would get. An older node that came
                    // meanwhile made that floor lower, and an actor that came keeps version 1.
                    self.check_readers(&manifest).await?;
                }
                encrypted
            }
            Some((current, _)) => {
                match self.ends_encrypted(current).await {
                    Ok(None) => {}
                    Ok(Some(why)) => eprintln!("warning: {}: {why}", self.name()),
                    Err(e) => {
                        eprintln!("warning: whether it still takes files in the clear: {e}");
                    }
                }
                None
            }
        };
        let supplied = match &changes.assets {
            crate::assets::Change::Set(b) => Some(b),
            _ => None,
        };
        let has_assets = manifest.assets.is_some();
        let publish = |marker: Option<assets_deploy::Marker>| async move {
            let repaired = if let (Some(hash), Some(marker)) = (&manifest.assets, &marker) {
                self.prepare_assets(hash, supplied, changes.assets_verify, marker)
                    .await?
            } else {
                0
            };
            if unchanged {
                let (current, held, _) = base
                    .as_ref()
                    .ok_or(DeployError::Nothing("no current version"))?;
                let current = current.clone();
                // What is current is checked as a deploy that writes it is
                // (#577): an object a late delete took is written again
                // from what this deploy was given.
                self.repair_current(&current, held, &uploads).await?;
                return Ok(Deployed {
                    previous: Some(current.version.clone()),
                    copy_of: None,
                    current,
                    unchanged: true,
                    diff,
                    newly_marked: false,
                    repaired,
                });
            }
            // News only for an app deployed before rules came with deploys (a
            // `current` without the marker): a new app has had them from its
            // first deploy. Every deploy marks it (ADR 0013, ADR 0022).
            let newly_marked = read.as_ref().is_some_and(|(c, _)| !c.marked);
            let previous = read.as_ref().map(|(c, _)| c.version.clone());
            let contents = Contents {
                version,
                manifest: &manifest,
                uploads: &uploads,
                copies: &copies,
                assets_of: None,
            };
            let current = self
                .publish(DEPLOY, &contents, read, recreated, marker.as_ref())
                .await?;
            Ok(Deployed {
                repaired,
                current,
                previous,
                copy_of: None,
                unchanged: false,
                diff,
                newly_marked,
            })
        };
        let done = if has_assets {
            self.with_assets_marker(|marker| publish(Some(marker)))
                .await?
        } else {
            publish(None).await?
        };
        if let Some(line) = encrypted
            && let Err(e) = self.end_encrypted(line).await
        {
            eprintln!(
                "warning: the app is deployed and encrypted, but still takes state and files in \
                 the clear, which somebody who may write to the bucket could put there: {e}. \
                 Deploy once more with the same flags: that ends it"
            );
        }
        if let Some(version) = replaced
            && let Err(e) = self.remove_replaced(&version, &done.current).await
        {
            eprintln!(
                "warning: the deploy is done; what was left of {version} could not be removed, \
                 and stays in the bucket: {e}"
            );
        }
        Ok(done)
    }

    // Draw the directory before the first write, including a floor or
    // assets marker. A repair keeps the existing directory and sequence.
    async fn propose(
        &self,
        from: Option<&Current>,
        unchanged: bool,
        copy_of: Option<&str>,
    ) -> Result<String, DeployError> {
        let (version, seq) = match from {
            Some(c) if unchanged => (c.version.clone(), c.seq),
            _ => (
                wasmkeep_cluster::control::new_request_id(),
                next_sequence(from)?,
            ),
        };
        if let Some(recorder) = &self.recorder {
            recorder
                .before(Target::Deploy {
                    from,
                    version: &version,
                    seq,
                    copy_of,
                })
                .await
                .map_err(DeployError::Refused)?;
        }
        Ok(version)
    }

    /// Writes `contents` as a new version and makes it current: what a
    /// deploy and a rollback end with. `read` is `current` as the command
    /// read it; the version is current only if it did not change since.
    ///
    /// The version gets an id of its own, drawn by `propose` and never used again
    /// (#578): what is deleted under an id stays deleted, and no delete
    /// sent before, for whatever version, whenever it lands, is of this
    /// one (`apps::collect`, "Ids"). The manifest is written first: a
    /// directory left by a command that stopped names the version it was
    /// made from, which is how a collection tells that it can go.
    ///
    /// `recreated` is the app's marker as read before a first deploy
    /// (`read` is `None`). An app deleted and created again meanwhile has
    /// no `current` either, and a delete of `app delete` may still be on
    /// its way to what was written: the version is then written once more
    /// under another id.
    async fn publish(
        &self,
        doing: Doing,
        contents: &Contents<'_>,
        mut read: Option<(Current, UpdateVersion)>,
        mut recreated: Option<Vec<u8>>,
        marker: Option<&assets_deploy::Marker>,
    ) -> Result<Current, DeployError> {
        let Contents {
            version,
            manifest,
            uploads,
            copies,
            assets_of,
        } = contents;
        let first = read.is_none();
        let text = manifest.format();
        let mut version = version.clone();
        loop {
            if let Some(marker) = marker {
                marker.check()?;
            }
            self.put_once(&format!("{version}/manifest"), text.clone().into_bytes())
                .await?;
            for (file, bytes) in *uploads {
                self.put_once(&format!("{version}/{file}"), bytes.clone())
                    .await?;
            }
            for (from, file) in *copies {
                match self
                    .store
                    .copy(
                        &self.path(&format!("{from}/{file}")),
                        &self.path(&format!("{version}/{file}")),
                    )
                    .await
                {
                    Ok(()) => {}
                    Err(object_store::Error::NotFound { .. }) => {
                        return Err(DeployError::Bucket(format!(
                            "{}: {from}/{file} is gone from the bucket: `current` was not \
                             changed; deploy again, giving every component",
                            self.name()
                        )));
                    }
                    Err(e) => return Err(provider(e)),
                }
            }
            // This version's manifest is there since the first write above. If the other
            // one still is, too, then no moment was without one that names the assets, and
            // no collection took them. A late DELETE may take it from now on.
            if let Some(other) = assets_of {
                match self
                    .store
                    .head(&self.path(&format!("{other}/manifest")))
                    .await
                {
                    Ok(_) => {}
                    Err(object_store::Error::NotFound { .. }) => {
                        return Err(DeployError::Bucket(format!(
                            "{}: the manifest of {other} was removed meanwhile, and its static \
                             files may be gone with it: `current` was not changed; deploy that \
                             version again from its files",
                            self.name()
                        )));
                    }
                    Err(e) => return Err(provider(e)),
                }
            }
            // Deleted and created again since this began: not for this app.
            if first && self.recreated().await? != recreated {
                return Err(DeployError::Conflict);
            }
            let seq = next_sequence(read.as_ref().map(|(current, _)| current))?;
            if let Some(marker) = marker {
                marker.check()?;
                marker.switching(&version, seq);
            }
            self.step(Step::Switching);
            let trial = read.as_ref().and_then(|(c, _)| c.trial.clone());
            if let Err(e) = self
                .swap_current(read.map(|(_, v)| v), &version, seq, trial.clone())
                .await
            {
                // The write may have landed without its answer, or have been
                // answered as a conflict with itself once the client sent it
                // again. `current` tells: only this command makes this id.
                let now = retried(|| self.read_current()).await;
                if let Ok(Some((now, _))) = &now
                    && let Ok(after) = self.manifest(&now.version).await
                    && after.previous.as_ref() == Some(&version)
                {
                    self.step(Step::Switched("superseded"));
                    return Err(DeployError::Bucket(format!(
                        "{}: the switch to {version} (seq {seq}) landed ({e}), and another \
                         deploy has replaced it since: `current` names {} (seq {}). Do not run \
                         this again without looking",
                        self.name(),
                        now.version,
                        now.seq
                    )));
                }
                let names = match now {
                    Ok(Some((now, _))) if now.version == version => None,
                    Ok(Some((now, _))) if matches!(e, DeployError::Conflict) && now.seq == seq => {
                        // A different writer won this sequence. A later
                        // sequence alone would not rule out our switch.
                        self.step(Step::Conflict);
                        return Err(e);
                    }
                    Ok(_) if matches!(e, DeployError::Conflict) => return Err(e),
                    Ok(_) => Some("`current` does not name it now, and may later".to_owned()),
                    // Provider diagnostics can carry signed URLs or tokens.
                    Err(_) => Some("reading `current` back failed too".to_owned()),
                };
                if let Some(names) = names {
                    return Err(DeployError::Bucket(format!(
                        "{}: switching `current` to {version} (seq {seq}) got no good answer \
                         ({e}); {names}: check what it names before running this again",
                        self.name()
                    )));
                }
            }
            // Then the change marker; a failure is reported after the
            // checks below, which run either way.
            self.step(Step::Switched("change-marker"));
            let announced = self.announce_switch().await;
            let switched = |what: &str, e: &dyn std::fmt::Display| {
                DeployError::Bucket(format!(
                    "{}: `current` was switched to {version} (seq {seq}); only {what} failed \
                     ({e}): {}",
                    self.name(),
                    doing.after
                ))
            };
            // Deleted meanwhile (ADR 0028): what this wrote is left to `app
            // delete`, which removes everything but the tombstone.
            self.step(Step::Switched("delete-check"));
            let deleted = retried(|| self.tombstone())
                .await
                .map_err(|e| switched("the check for a delete made meanwhile", &e))?;
            if deleted.is_some() {
                return Err(DeployError::Refused(format!(
                    "{} was deleted while this {}: what it wrote stays in the bucket until \
                     `wasmkeep app delete` is run again",
                    self.name(),
                    doing.done
                )));
            }
            if first {
                self.step(Step::Switched("recreation-check"));
                let now = retried(|| self.recreated())
                    .await
                    .map_err(|e| switched("the check for an app created again meanwhile", &e))?;
                if now != recreated {
                    if manifest.assets.is_some() {
                        return Err(switched(
                            "the check of its assets",
                            &"the app was deleted and created again meanwhile: deploy again with \
                              a change, giving the assets",
                        ));
                    }
                    recreated = now;
                    read = self.read_current().await?;
                    match &read {
                        Some((c, _)) if c.version == version => {
                            version = self.propose(Some(c), false, None).await?;
                            continue;
                        }
                        _ => return Err(DeployError::Conflict),
                    }
                }
            }
            // Then every object `current` now names (#563).
            self.step(Step::Switched("objects"));
            self.complete_version(&version, manifest, Some(&text), uploads, copies)
                .await
                .map_err(|e| switched("the check of its objects", &e))?;
            if let Err(e) = announced {
                self.step(Step::Switched("change-marker"));
                return Err(DeployError::Bucket(format!(
                    "{}: `current` was switched to {version} (seq {seq}) and its objects \
                     checked; only the write of the app's change marker failed ({e}), so its \
                     nodes may take up to a minute to run it: {}",
                    self.name(),
                    doing.after
                )));
            }
            return Ok(Current {
                version,
                seq,
                // Rooted (ADR 0022), so marked.
                marked: true,
                rooted: true,
                trial,
            });
        }
    }

    /// A deploy of what is already current (#577): checks the version
    /// `current` names as [`Self::complete_version`] does, and writes again
    /// a missing object it was given (a component, the front, a `.config`)
    /// whose digest is the one the manifest names. One it was not given (a
    /// component kept from the current version) it cannot write: refused,
    /// naming it. A manifest or `.config` gone is found before this, when
    /// the deploy reads the current version.
    async fn repair_current(
        &self,
        current: &Current,
        manifest: &Manifest,
        uploads: &[(String, Vec<u8>)],
    ) -> Result<(), DeployError> {
        let version = &current.version;
        if self.missing_objects(version, manifest).await?.is_empty() {
            return Ok(());
        }
        // Write into the version only while it is still current and the
        // app neither deleted nor restoring: no other writer is then
        // replacing it, and no collection deletes from it.
        self.check_not_deleted().await?;
        match self.current().await? {
            Some(now) if now.version == *version && now.seq == current.seq => {}
            _ => return Err(DeployError::Conflict),
        }
        // Only bytes whose digest is the one the held manifest names: an
        // object written again is the object that went.
        let named = |file: &str| -> Option<&String> {
            let (name, kind) = file.rsplit_once('.')?;
            match kind {
                "wasm" if name == FRONT => manifest.front.as_ref(),
                "wasm" => manifest.classes.get(name),
                "config" => manifest.config.get(name),
                _ => None,
            }
        };
        let verified: Vec<(String, Vec<u8>)> = uploads
            .iter()
            .filter(|(file, bytes)| named(file) == Some(&hex(&Sha256::digest(bytes))))
            .cloned()
            .collect();
        let done = self
            .complete_version(version, manifest, None, &verified, &[])
            .await;
        // Deleted or moved while this wrote: say so, as a deploy does. What
        // it wrote is the version's own bytes; `app delete` run again
        // removes them, and a version no longer current is the
        // collector's, as any.
        self.check_not_deleted().await?;
        done
    }

    /// Once `current` names `version`: writes again each
    /// object of it that [`Self::missing_objects`] finds gone, from the
    /// command's `uploads` and `copies` (`manifest` written as `text`, when
    /// given), then checks once more.
    async fn complete_version(
        &self,
        version: &str,
        manifest: &Manifest,
        text: Option<&str>,
        uploads: &[(String, Vec<u8>)],
        copies: &[(String, String)],
    ) -> Result<(), DeployError> {
        let missing = retried(|| self.missing_objects(version, manifest)).await?;
        if missing.is_empty() {
            return Ok(());
        }
        tracing::warn!(
            app = %self.name(),
            version,
            missing = ?missing,
            "objects of the version just made current are gone; writing them again"
        );
        for key in &missing {
            let file = key
                .strip_prefix(&format!("{version}/"))
                .unwrap_or(key.as_str());
            if file == "manifest" {
                if let Some(text) = text {
                    self.put_once(key, text.as_bytes().to_vec()).await?;
                }
            } else if let Some((_, bytes)) = uploads.iter().find(|(k, _)| k == file) {
                self.put_once(key, bytes.clone()).await?;
            } else if let Some((from, _)) = copies.iter().find(|(_, k)| k == file) {
                match self
                    .store
                    .copy(&self.path(&format!("{from}/{file}")), &self.path(key))
                    .await
                {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(provider(e)),
                }
            }
        }
        let left = self.missing_objects(version, manifest).await?;
        if left.is_empty() {
            return Ok(());
        }
        Err(DeployError::Bucket(format!(
            "{}: `current` names {version}, whose {} are gone and could not be written \
             again; deploy again, giving every component",
            self.name(),
            left.join(", ")
        )))
    }

    /// Goes back to the version deployed before the current one, with its
    /// rules and configuration, under a new, higher `seq`. Refused if that
    /// makes a class more open, unless `allow_reopen` (ADR 0013).
    ///
    /// `current` then names a copy of that version, under an id of its own
    /// (#578), whose `previous` is that version's: the next rollback goes
    /// one further back. A collection may have begun to remove the version
    /// gone back to, and its deletes may land at any later time: the copy
    /// is either made whole before `current` changes, or not at all.
    pub async fn rollback(&self, allow_reopen: bool) -> Result<Deployed, DeployError> {
        self.rollback_lifting(allow_reopen, &Default::default())
            .await
    }

    /// [`Self::rollback`], also to a version without a hold of sharded maps that these
    /// classes have now ([`Changes::lift_hold`]).
    ///
    /// # Errors
    /// As [`Self::rollback`].
    pub async fn rollback_lifting(
        &self,
        allow_reopen: bool,
        lift_hold: &std::collections::BTreeSet<String>,
    ) -> Result<Deployed, DeployError> {
        let plan = self.rollback_plan(allow_reopen, lift_hold).await?;
        self.apply_rollback(plan, None).await
    }

    /// Show one step without even writing a clock probe. Writer and
    /// component checks still run on acceptance.
    pub async fn preview_rollback(&self) -> Result<RollbackPlan, DeployError> {
        self.rollback_plan(false, &Default::default()).await
    }

    /// Accept exactly the reviewed step. Use the ETag from the matching
    /// read all the way through publish, including after copying the files.
    pub async fn rollback_if(&self, expected: &RollbackPlan) -> Result<Deployed, DeployError> {
        let plan = self.preview_rollback().await?;
        if &plan != expected {
            return Err(DeployError::Conflict);
        }
        // The reader gates write a clock probe. Record intent first.
        let version = self
            .propose(Some(&plan.current), false, Some(&plan.previous))
            .await?;
        self.apply_rollback(plan, Some(version)).await
    }

    async fn rollback_plan(
        &self,
        allow_reopen: bool,
        lift_hold: &std::collections::BTreeSet<String>,
    ) -> Result<RollbackPlan, DeployError> {
        self.check_not_deleted().await?;
        let (current, read) = self
            .read_current()
            .await?
            .ok_or(DeployError::Nothing("nothing is deployed"))?;
        let manifest = match self.runnable_manifest(&current.version).await {
            Ok(manifest) => manifest,
            Err(e) => return Err(self.or_lost(&current, e).await),
        };
        manifest
            .check_job_sequence(current.seq)
            .map_err(|why| DeployError::Corrupt(format!("{}/manifest ({why})", current.version)))?;
        let previous = manifest
            .previous
            .clone()
            .ok_or(DeployError::Nothing("no previous version to roll back to"))?;
        let mut back = self.manifest(&previous).await?;
        let sequence = next_sequence(Some(&current))?;
        back.assign_job_continuity(Some(&manifest), sequence);
        back.check_job_sequence(sequence)
            .map_err(DeployError::Refused)?;
        back.check_written_schedules()
            .map_err(DeployError::Refused)?;
        let assets = match &back.assets {
            Some(hash) => Some(self.read_assets_index(hash).await?),
            None => None,
        };
        let old_index = match &manifest.assets {
            Some(hash) if Some(hash) == back.assets.as_ref() => Ok(assets.clone()),
            Some(hash) => self.read_assets_index(hash).await.map(Some),
            None => Ok(None),
        };
        let (access, config) = match self.settings(&current.version, &manifest).await {
            Ok(settings) => settings,
            Err(e) => return Err(self.or_lost(&current, e).await),
        };
        let now = Settings { access, config };
        let (access, config) = self.settings(&previous, &back).await?;
        let then = Settings { access, config };
        let known = |c: &str| manifest.classes.contains_key(c) || back.classes.contains_key(c);
        super::hold::check(&self.name(), (&now, &then), known, lift_hold)?;
        let lifted = super::hold::lifted(&now, &then);
        let lifted: Vec<_> = lifted
            .into_iter()
            .map(|text| (super::hold::LIFTED.to_owned(), text))
            .collect();
        let mut diff = Diff::between(Some((&manifest, &now)), (&back, &then));
        match old_index {
            Ok(old) => diff.site_change(old.as_ref(), assets.as_ref()),
            Err(_) => diff.site.push(
                "changed: how is not known, the index of the current version cannot be read".into(),
            ),
        }
        if !allow_reopen && !diff.reopened.is_empty() {
            return Err(DeployError::Reopens(diff.reopened.join(", ")));
        }
        Ok(RollbackPlan {
            current,
            previous,
            diff,
            app: self.name(),
            read,
            manifest,
            back,
            assets,
            lifted,
        })
    }

    async fn apply_rollback(
        &self,
        plan: RollbackPlan,
        proposed: Option<String>,
    ) -> Result<Deployed, DeployError> {
        let RollbackPlan {
            current,
            previous,
            diff,
            read,
            manifest,
            back,
            assets,
            lifted,
            ..
        } = plan;
        if let Some(assets) = &assets {
            self.check_site(assets).await?;
        }
        // Back to a version with a front: its readers are checked as a
        // deploy writing it checks them, and its components' imports too.
        self.check_readers(&back).await?;
        let mut kept: Vec<(String, String)> = back
            .classes
            .keys()
            .map(|c| (previous.clone(), c.clone()))
            .collect();
        if back.front.is_some() {
            kept.push((previous.clone(), FRONT.to_owned()));
        }
        self.check_imports(&[], &kept, &back.gated).await?;
        let mut copies: Vec<(String, String)> = kept
            .into_iter()
            .map(|(from, class)| (from, format!("{class}.wasm")))
            .collect();
        copies.extend(
            back.config
                .keys()
                .map(|class| (previous.clone(), format!("{class}.config"))),
        );
        let contents = Contents {
            version: match proposed {
                Some(version) => version,
                None => self.propose(Some(&current), false, Some(&previous)).await?,
            },
            manifest: &back,
            uploads: &lifted,
            copies: &copies,
            // Those of the current version are its own to keep.
            assets_of: (back.assets.is_some() && back.assets != manifest.assets)
                .then_some(previous.as_str()),
        };
        let was = current.clone();
        self.born_finalized().await?;
        let current = self
            .publish(ROLLBACK, &contents, Some((current, read)), None, None)
            .await?;
        Ok(Deployed {
            repaired: 0,
            current,
            previous: Some(was.version),
            copy_of: Some(previous),
            unchanged: false,
            diff,
            newly_marked: !was.marked,
        })
    }
}

fn next_sequence(current: Option<&Current>) -> Result<u64, DeployError> {
    current
        .map_or(0, |current| current.seq)
        .checked_add(1)
        .ok_or_else(|| DeployError::Refused("deployment sequence exhausted".into()))
}

/// `read`, tried again twice: what a command reads after it switched
/// `current`, where a failure would hide that it did.
async fn retried<T, F: Future<Output = Result<T, DeployError>>>(
    read: impl Fn() -> F,
) -> Result<T, DeployError> {
    for wait in [250, 500] {
        if let Ok(value) = read().await {
            return Ok(value);
        }
        tokio::time::sleep(Duration::from_millis(wait)).await;
    }
    read().await
}
