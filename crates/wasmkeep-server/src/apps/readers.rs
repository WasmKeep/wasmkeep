use std::sync::Arc;

use object_store::ObjectStore;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::app_format::{self, AppFormat};
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::upgrade::{self, Blocked, Format};
use wasmkeep_runtime::Runtime;

use super::{AppRef, DeployError, Manifest, StorageImports, bucket};
use crate::actor::FRONT_CLASS as FRONT;

/// Who reads what a writer is about to write (ADR 0043, section 2): an
/// app's upgrade floor and the live nodes under its bucket prefix, read
/// once. Every writer, the CLI included, asks this one helper whether
/// every live node announces a word ([`Readers::without`]) and whether a
/// format may be written now ([`Readers::gate`]).
///
/// Live as `cluster status` counts it: the default horizon, on this
/// machine's clock.
#[derive(Debug, Clone)]
pub struct Readers {
    /// `tenant/app`.
    served: String,
    floor: Result<Option<Minor>, floor::Unknown>,
    /// Every live node under the prefix, of any app.
    nodes: Vec<NodeInfo>,
}

impl Readers {
    /// Reads `tenant/app`'s floor and the live heartbeats under the
    /// bucket key `prefix`.
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn read(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        tenant: &str,
        app: &str,
    ) -> Result<Self, DeployError> {
        use wasmkeep_cluster::lease::Bucket as _;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix.to_owned());
        let record = keys
            .get(&floor::relative_key(tenant, app))
            .await
            .map_err(bucket)?;
        let floor = floor::decode(record.as_ref().map(|(body, _)| body.as_slice()));
        let nodes = live_on(&keys).await?;
        Ok(Self::of(format!("{tenant}/{app}"), floor, nodes))
    }

    /// The live nodes under the bucket key `prefix`, of every app, with
    /// no app's floor: for what a whole process needs (`multi-app`).
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn read_prefix(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
    ) -> Result<Self, DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix.to_owned());
        Ok(Self::of(String::new(), Ok(None), live_on(&keys).await?))
    }

    /// From what was read already: `served` (`tenant/app`), its floor,
    /// and the live nodes under the prefix.
    pub fn of(
        served: String,
        floor: Result<Option<Minor>, floor::Unknown>,
        live: Vec<NodeInfo>,
    ) -> Self {
        Self {
            served,
            floor,
            nodes: live,
        }
    }

    /// The same, for the first deploy of an app without a floor record
    /// (ADR 0043, section 3): on the floor that deploy would create for a
    /// fresh app ([`upgrade::deploy_floor`]), so a new app's first deploy
    /// may be in a format behind the floor. The deploy creates the floor
    /// only once it is accepted, and is checked again on the floor it
    /// then finds: an app that is not fresh gets none.
    #[must_use]
    pub fn as_first_deploy(mut self, this: Minor) -> Self {
        if matches!(self.floor, Ok(None)) {
            self.floor = Ok(upgrade::deploy_floor(this, &self.nodes));
        }
        self
    }

    /// The live nodes of the app.
    pub fn live(&self) -> impl Iterator<Item = &NodeInfo> + Clone {
        self.nodes.iter().filter(|n| n.app == self.served)
    }

    /// The live nodes under the prefix, of every app.
    pub fn live_on_prefix(&self) -> &[NodeInfo] {
        &self.nodes
    }

    /// The app's floor record as read: `Ok(None)` without one.
    pub fn floor(&self) -> &Result<Option<Minor>, floor::Unknown> {
        &self.floor
    }

    /// The live nodes of the app that do not announce every word of
    /// `words`, by id. Empty: every live node announces them.
    pub fn without(&self, words: &[&str]) -> Vec<String> {
        upgrade::without(words, self.live())
    }

    /// [`Self::without`], among the live nodes of the app that `pick`
    /// keeps (those that read the app's secrets, for one).
    pub fn without_among(&self, words: &[&str], pick: impl Fn(&NodeInfo) -> bool) -> Vec<String> {
        upgrade::without(words, self.live().filter(|n| pick(n)))
    }

    /// [`Self::without`], among the live nodes of every app under the
    /// prefix.
    pub fn without_on_prefix(&self, words: &[&str]) -> Vec<String> {
        upgrade::without(words, &self.nodes)
    }

    /// Whether `format` may be written to the app now: its floor at or
    /// above the version that introduced the format, and every live node
    /// of the app announcing its words.
    ///
    /// # Errors
    /// What blocks, naming the nodes.
    pub fn gate(&self, format: &Format) -> Result<(), Blocked> {
        upgrade::gate(format, self.floor.clone(), self.live())
    }

    /// Whether a writer of minor version `this` may write to the app at
    /// all (ADR 0043, sections 3 and 5): not under a floor above its own
    /// version, nor beside a live node outside its range.
    ///
    /// # Errors
    /// Why not.
    pub fn writer(&self, this: Minor) -> Result<(), String> {
        upgrade::writer(this, self.floor.clone(), self.live())
    }
}

/// Which deploy [`AppRef::check_readers`] is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Deploy {
    /// Of an app that has a deploy already, or a rollback.
    Later,
    /// An app's first, before it is accepted: on the floor it would
    /// create.
    First,
    /// An app's first, accepted: on the floor the app then has.
    FirstAccepted,
    /// A whole-app restore, on the floor it leaves in its target
    /// ([`AppRef::check_restore`]).
    Restore,
}

/// What [`AppRef::check_restore`] found: the restore may go on.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RestoreCheck {
    /// The floor the restore must raise the target's to before it writes
    /// anything of the app ([`AppRef::settle_restored_floor`]); `None`:
    /// the target's is enough.
    pub raise: Option<Minor>,
    /// Under that floor, the live nodes of other apps under the prefix
    /// that cannot start into this app, each as `id (app, version)`.
    pub shut_out: Vec<String>,
    /// Under that floor, the app's own registered nodes, stopped for
    /// sure, that cannot come back on their version.
    pub left_behind: Option<String>,
}

/// Reads components of either world, and only compiles to read imports: one
/// instance slot, not the default pool's 1,000 (a large virtual reservation
/// beside the node's own engine, #374).
fn import_runtime() -> Result<Runtime, DeployError> {
    Runtime::new(&wasmkeep_runtime::RuntimeConfig {
        experimental_wasi_0_3: true,
        max_instances: 1,
        ..wasmkeep_runtime::RuntimeConfig::default()
    })
    .map_err(|e| DeployError::Bucket(format!("checking imports: {e:#}")))
}

impl AppRef {
    /// Whether a component of the app's deployed version imports files
    /// (`wasmkeep:actor/blobs`): one in TypeScript or Python does whether it calls
    /// them or not. `None` if the app has no deployed version.
    ///
    /// # Errors
    /// The bucket's, or an object of the version that is missing or damaged.
    pub async fn deployed_files(&self) -> Result<Option<bool>, DeployError> {
        let Some(current) = self.current().await? else {
            return Ok(None);
        };
        let manifest = self.manifest(&current.version).await?;
        let classes = manifest.classes.keys().map(String::as_str);
        let runtime = import_runtime()?;
        for class in classes.chain(manifest.front.as_ref().map(|_| FRONT)) {
            let key = format!("{}/{class}.wasm", current.version);
            let found = self.get(&key).await?;
            let (wasm, _) =
                found.ok_or_else(|| DeployError::Corrupt(format!("{key} (missing)")))?;
            let component = runtime
                .compile(&wasm)
                .map_err(|e| DeployError::Invalid(class.to_owned(), format!("{e:#}")))?;
            if StorageImports::of(&runtime, &component).blobs {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }
}

/// Now, and how long a heartbeat is live, as `cluster status` counts it.
fn now_and_horizon() -> (u64, u64) {
    let horizon = crate::heartbeat_horizon_ms(
        crate::DEFAULT_HEARTBEAT,
        &crate::LeaseConfig::default_safe(),
    );
    (
        u64::try_from(crate::alarm::now_ms_i64()).unwrap_or(0),
        horizon,
    )
}

/// The live heartbeats under `keys`' prefix.
async fn live_on(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
) -> Result<Vec<NodeInfo>, DeployError> {
    let horizon = crate::heartbeat_horizon_ms(
        crate::DEFAULT_HEARTBEAT,
        &crate::LeaseConfig::default_safe(),
    );
    let now = u64::try_from(crate::alarm::now_ms_i64()).unwrap_or(0);
    let nodes = wasmkeep_cluster::membership::all_heartbeats(keys)
        .await
        .map_err(bucket)?;
    Ok(nodes
        .into_iter()
        .filter(|n| wasmkeep_cluster::membership::is_live(n, now, horizon))
        .collect())
}

impl AppRef {
    /// What a first deploy checks before it creates the app: the names'
    /// grammar (apps that exist keep theirs). Other apps of the tenant on
    /// the prefix are fine: each app's actors live under its own state
    /// root (ADR 0022).
    pub(super) async fn check_new(&self) -> Result<(), DeployError> {
        for (what, name) in [("tenant", &self.tenant), ("app", &self.app)] {
            if !wasmkeep_runtime::is_identifier(name) {
                return Err(DeployError::Name {
                    what,
                    name: name.clone(),
                });
            }
        }
        Ok(())
    }

    /// A fresh app is born finalized (ADR 0043, section 3): the first
    /// deploy of an app that never ran (no floor, no registered node, no
    /// deploy, no state) creates its upgrade floor, so a new app needs no
    /// `finalize` before its first gated deploy. The floor is the lower
    /// of this build's minor version and the lowest version live under
    /// the bucket prefix, so no live node is shut out of the new app, and
    /// none is written when that is not above what no record means
    /// ([`upgrade::deploy_floor`]). Called once the deploy is accepted (a
    /// refused or cancelled one writes nothing) and before it writes
    /// anything of the app.
    ///
    /// # Errors
    /// The bucket did not answer, or the listing after the create shows
    /// an older node of the app that started meanwhile: the floor stays,
    /// and the deploy writes nothing else.
    pub(super) async fn born_finalized(&self) -> Result<(), DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let this = self.this_minor().map_err(DeployError::Refused)?;
        let horizon = crate::heartbeat_horizon_ms(
            crate::DEFAULT_HEARTBEAT,
            &crate::LeaseConfig::default_safe(),
        );
        let now = u64::try_from(crate::alarm::now_ms_i64()).unwrap_or(0);
        let born = upgrade::born_finalized(
            &keys,
            &self.tenant,
            &self.app,
            upgrade::FirstWriter::Deploy,
            this,
            now,
            horizon,
        )
        .await
        .map_err(bucket)?;
        match born {
            upgrade::Born::Late { floor, nodes } => Err(DeployError::Refused(format!(
                "{}: this deploy created the app's upgrade floor at {floor}, and the listing \
                 after it shows older nodes of the app that started meanwhile: {nodes}. The \
                 floor stays and nothing else was written. Such a node cannot come back on its old \
                 version: upgrade each of them (or stop it, or `wasmkeep cluster fence` it), \
                 then deploy again",
                self.name()
            ))),
            _ => Ok(()),
        }
    }

    /// What a deploy checks before it writes (ADR 0022): no migration in
    /// progress, and the tenant's actor state not left in the layout
    /// before 0.4.0 (a `current` written now is rooted, token 3).
    pub(super) async fn check_layout(&self) -> Result<(), DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        wasmkeep_cluster::legacy_layout::start_check(&keys, &self.tenant)
            .await
            .map(drop)
            .map_err(|e| match e {
                wasmkeep_cluster::legacy_layout::StartRefusal::Bucket(e) => bucket(e),
                e => DeployError::Layout(e.to_string()),
            })
    }

    /// The app's floor and live nodes ([`Readers`]): what a deploy, a
    /// delete and every other writer ask before they write.
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn readers(&self) -> Result<Readers, DeployError> {
        Readers::read(
            Arc::clone(&self.store),
            &self.prefix,
            &self.tenant,
            &self.app,
        )
        .await
    }

    /// Refuses a command that writes to the app without a manifest to
    /// judge ([`Readers::writer`]): `assets collect`.
    ///
    /// # Errors
    /// Why this version may not write, or the bucket did not answer.
    pub async fn check_writer(&self) -> Result<(), DeployError> {
        let readers = self.readers().await?;
        self.this_minor()
            .and_then(|this| readers.writer(this))
            .map_err(|why| DeployError::Refused(format!("{}: {why}", self.name())))
    }

    /// Refuses `manifest` while it may not be written (ADR 0043, section
    /// 2): its format's row of the gate table, through [`Readers::gate`].
    /// Format 5 needs `flush` (ADR 0034), and every format inherits the
    /// words of those below it (4 needs `ends`, 3 needs `front`). Format 8
    /// is the first that also needs the floor: at 0.9 or above, with every
    /// live node at 0.9 or later and announcing `apart`. Format 9 (a
    /// `peer-held` class, ADR 0046) needs every live node announcing
    /// `witness`, the floor at 0.12 and the app on the recorded-head
    /// format ([`upgrade::peer_held`]). Then the writer itself: refused
    /// under a floor above this build's version, or beside a live node
    /// outside its range.
    pub(super) async fn check_readers(&self, manifest: &Manifest) -> Result<(), DeployError> {
        self.check_readers_of(manifest, Deploy::Later).await
    }

    /// [`Self::check_readers`] for an app's first deploy: without a floor
    /// record, on the floor this deploy would create for a fresh app
    /// ([`Readers::as_first_deploy`]). Whether the app is fresh is known
    /// only once the deploy is accepted ([`Self::born_finalized`]), so a
    /// format behind the floor is checked again after that
    /// ([`Self::check_floor_after_first`]).
    pub(super) async fn check_first_readers(&self, manifest: &Manifest) -> Result<(), DeployError> {
        self.check_readers_of(manifest, Deploy::First).await
    }

    /// After [`Self::born_finalized`], for a first deploy in a format
    /// behind the floor: the gate again, on the floor the app now has.
    /// An app that only looked new (state, or a registered node) got no
    /// floor, and the deploy is refused before it writes anything of the
    /// app. A format every floor allows is not read for again.
    pub(super) async fn check_floor_after_first(
        &self,
        manifest: &Manifest,
    ) -> Result<(), DeployError> {
        let behind = upgrade::manifest_format(manifest.format_number())
            .is_some_and(|f| f.since > floor::ABSENT);
        if behind {
            self.check_readers_of(manifest, Deploy::FirstAccepted).await
        } else {
            Ok(())
        }
    }

    async fn check_readers_of(
        &self,
        manifest: &Manifest,
        deploy: Deploy,
    ) -> Result<(), DeployError> {
        let readers = self.readers().await?;
        let readers = match (deploy, self.this_minor()) {
            (Deploy::First, Ok(this)) => readers.as_first_deploy(this),
            _ => readers,
        };
        let format = self.format_for(manifest).await?;
        self.judge(&readers, manifest, deploy, format)
    }

    /// The app's ownership-format setting (ADR 0035, section 5), read only
    /// for a manifest with a `peer-held` class (ADR 0046), which needs the
    /// recorded-head format; `None` for every other manifest.
    ///
    /// # Errors
    /// The bucket did not answer.
    async fn format_for(
        &self,
        manifest: &Manifest,
    ) -> Result<Option<Result<AppFormat, app_format::Unknown>>, DeployError> {
        use wasmkeep_cluster::lease::Bucket as _;
        if manifest.peer_held.is_empty() {
            return Ok(None);
        }
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let record = keys
            .get(&app_format::key("", &self.tenant, &self.app))
            .await
            .map_err(bucket)?;
        Ok(Some(app_format::decode(
            record.as_ref().map(|(body, _)| body.as_slice()),
        )))
    }

    /// The gate and the writer's check for `manifest`, on `readers` as
    /// read (or as the write under way leaves them). `format` is the app's
    /// ownership-format setting as [`Self::format_for`] read it.
    fn judge(
        &self,
        readers: &Readers,
        manifest: &Manifest,
        deploy: Deploy,
        format: Option<Result<AppFormat, app_format::Unknown>>,
    ) -> Result<(), DeployError> {
        let number = manifest.format_number();
        let app = self.name();
        // A connection (manifest format 10, ADR 0032, section 15): the
        // live nodes without `connect` named first, then a `wasmkeep`
        // without the connector, then the floor, then the rest of the
        // gate. Its words depend on the content: a version that also has a
        // `peer-held` class passes the check below too, and only then
        // needs `witness`.
        if !manifest.connections.is_empty() {
            upgrade::connections(
                upgrade::ConnectionUse::Deploy,
                self.connections_built(),
                wasmkeep_cluster::VERSION,
                readers.floor().clone(),
                readers.live(),
            )
            .map_err(|e| DeployError::Refused(format!("{app}: {e}")))?;
            // A Redis connection (ADR 0032, section 4): a node of 0.13
            // reads the kind as one it does not carry and could not read
            // the manifest at all.
            if let Some((binding, _)) = manifest.connections.iter().find(|(_, c)| c.kind == "redis")
            {
                upgrade::connect_redis(readers.floor().clone(), readers.live()).map_err(|e| {
                    DeployError::Refused(format!("{app}: connection {binding} (redis): {e}"))
                })?;
            }
            // A MySQL connection (0.15): a node of 0.14 reads the kind as
            // one it does not carry and could not read the manifest at all.
            if let Some((binding, _)) = manifest.connections.iter().find(|(_, c)| c.kind == "mysql")
            {
                upgrade::connect_mysql(readers.floor().clone(), readers.live()).map_err(|e| {
                    DeployError::Refused(format!("{app}: connection {binding} (mysql): {e}"))
                })?;
            }
            // A NATS connection (0.15): a node of 0.14 reads the kind as
            // one it does not carry and could not read the manifest at all.
            if let Some((binding, _)) = manifest.connections.iter().find(|(_, c)| c.kind == "nats")
            {
                upgrade::connect_nats(readers.floor().clone(), readers.live()).map_err(|e| {
                    DeployError::Refused(format!("{app}: connection {binding} (nats): {e}"))
                })?;
            }
            // A connection line with `read-only` or `pooler` (0.15): a node
            // of 0.14 reads it as no connection line and refuses the
            // manifest whole.
            if let Some((binding, _)) = manifest.connections.iter().find(|(_, c)| c.has_keys()) {
                upgrade::connection_keys(true, readers.floor().clone(), readers.live()).map_err(
                    |e| DeployError::Refused(format!("{app}: connection {binding}: {e}")),
                )?;
            }
            // A connection line with `pool-total` (0.16, ADR 0055): a node
            // of 0.15 reads it as no connection line and refuses the
            // manifest whole, and keeps no claim.
            if let Some((binding, _)) = manifest.connections.iter().find(|(_, c)| c.has_total()) {
                upgrade::connection_total(true, readers.floor().clone(), readers.live()).map_err(
                    |e| DeployError::Refused(format!("{app}: connection {binding}: {e}")),
                )?;
            }
            // A connection line with `allow-connection` (0.16, #627): a
            // node of 0.15 reads it as no connection line and refuses the
            // manifest whole.
            if let Some((binding, _)) = manifest
                .connections
                .iter()
                .find(|(_, c)| c.has_allow_connection())
            {
                upgrade::connection_allow(true, readers.floor().clone(), readers.live()).map_err(
                    |e| {
                        DeployError::Refused(format!(
                            "{app}: connection {binding} (allow-connection): {e}"
                        ))
                    },
                )?;
            }
            // ADR 0055, section 8: a total below what the live nodes need
            // leaves the last of them with no share. Refused on the day of
            // the deploy; a node added later gets no share, and the status
            // says so.
            let nodes = u32::try_from(readers.live().count()).unwrap_or(u32::MAX);
            for (binding, c) in &manifest.connections {
                let Some(total) = c.pool_total else { continue };
                let least = wasmkeep_cluster::pool_total::least(c.classes.len() > 1);
                if total < least.saturating_mul(nodes) {
                    return Err(DeployError::Refused(format!(
                        "{app}: connection {binding}: pool-total {total} is below {least} x the \
                         {nodes} live nodes of the app: the last nodes by id would have no pool \
                         share; raise it to {} or more",
                        least.saturating_mul(nodes)
                    )));
                }
            }
        }
        // A `peer-held` class (manifest format 9, ADR 0046): the live
        // nodes without `witness` named first (beside a node of the
        // version before, the floor is always below the format's), then
        // the floor, then the app's ownership format, then the rest of the
        // gate, each naming what to do.
        if !manifest.peer_held.is_empty() {
            let format = format.ok_or_else(|| {
                DeployError::Refused(format!(
                    "{app}: the app's ownership-format setting was not read"
                ))
            })?;
            upgrade::peer_held(readers.floor().clone(), readers.live(), format)
                .map_err(|e| DeployError::Refused(format!("{app}: {e}")))?;
        }
        if !manifest.connections.is_empty() || !manifest.peer_held.is_empty() {
            return self
                .this_minor()
                .and_then(|this| readers.writer(this))
                .map_err(|why| DeployError::Refused(format!("{app}: {why}")));
        }
        let format = upgrade::manifest_format(number)
            .ok_or_else(|| DeployError::Refused(format!("manifest format {number} has no gate")))?;
        match readers.gate(format) {
            Ok(()) => {}
            Err(Blocked::Nodes { word, nodes, .. }) => {
                let nodes = nodes.join(", ");
                return Err(match word {
                    "apart" => DeployError::NodesWithoutApart { app, nodes },
                    "assets" => DeployError::NodesWithoutAssets { app, nodes },
                    "flush" => DeployError::NodesWithoutFlush {
                        app,
                        nodes,
                        what: "a version with a batched class (manifest format 5) needs".into(),
                    },
                    "ends" => DeployError::NodesWithoutEnds { app, nodes },
                    "front" => DeployError::NodesWithoutFront { app, nodes },
                    // `rate_limits`, the word of format 6.
                    word => DeployError::Refused(format!(
                        "manifest format {number} needs {word} on all live readers: {nodes}"
                    )),
                });
            }
            // A first deploy that gets no floor: `finalize` is no answer
            // (it needs a live node of the app), so say what works.
            Err(Blocked::Floor { needs, floor, .. })
                if matches!(deploy, Deploy::First | Deploy::FirstAccepted) =>
            {
                let older: Vec<String> = readers
                    .live_on_prefix()
                    .iter()
                    .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < needs))
                    .map(|n| format!("{} ({}, {})", n.id, n.app, n.version))
                    .collect();
                let why = if deploy == Deploy::First && !older.is_empty() {
                    format!(
                        "live nodes under the bucket prefix run an older version, and a new \
                         app's floor is never above them: {}. Upgrade those nodes to {needs} \
                         first, or",
                        older.join(", ")
                    )
                } else {
                    "the app is not new (it has state, a registered node or a tombstone), so \
                     this deploy creates no floor for it. Either"
                        .to_owned()
                };
                return Err(DeployError::Refused(format!(
                    "{app}: a version with a per-class placement key, apart-from or spread \
                     (manifest format {number}), needs the app's upgrade floor at {needs}, and \
                     it is {floor}: {why} deploy without those keys, start the app's nodes on \
                     {needs}, run `wasmkeep cluster upgrade finalize`, then deploy again with \
                     the keys"
                )));
            }
            Err(blocked) => return Err(DeployError::Refused(format!("{app}: {blocked}"))),
        }
        self.this_minor()
            .and_then(|this| readers.writer(this))
            .map_err(|why| DeployError::Refused(format!("{app}: {why}")))
    }

    /// What a whole-app restore checks before it writes anything, and
    /// again before it raises the floor (ADR 0043, section 3, "A
    /// restore"): the floor it leaves in the target
    /// ([`upgrade::restore_floor`]), then every manifest it will write
    /// (`manifests`: the current version's and the kept ones') through
    /// the same gate as a deploy or a rollback, on that floor, and the
    /// writer's check. `archived` is the floor the backup carries. When
    /// the floor has to be raised, the app's registered nodes are listed
    /// first, as `finalize` does: an older one that is not stopped for
    /// sure refuses the restore. Reads only.
    ///
    /// # Errors
    /// The refusal, naming the format, the floor or the nodes and what to
    /// do; or the bucket did not answer.
    pub async fn check_restore(
        &self,
        archived: Option<Minor>,
        manifests: &[Manifest],
    ) -> Result<RestoreCheck, DeployError> {
        let app = self.name();
        let refused = |why: String| DeployError::Refused(format!("{app}: {why}"));
        let this = self.this_minor().map_err(refused)?;
        let readers = self.readers().await?;
        let mut needs: Option<&upgrade::Format> = None;
        for manifest in manifests {
            let number = manifest.format_number();
            let format = upgrade::manifest_format(number)
                .ok_or_else(|| refused(format!("manifest format {number} has no gate")))?;
            if matches!(format.rule, upgrade::Rule::Gate(_))
                && needs.is_none_or(|n| format.since > n.since)
            {
                needs = Some(format);
            }
        }
        let plan = upgrade::restore_floor(
            this,
            readers.floor().clone(),
            archived,
            needs,
            readers.live_on_prefix(),
        )
        .map_err(refused)?;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        // A target with no registered node and no floor record, or one
        // below 0.10 (a deleted app's left under `formats/`, its nodes
        // forgotten), restored from a backup below 0.10 (or one with no
        // floor): its floor is set as a first deploy would create it,
        // but at least 0.10 for a CLI of 0.10 or later, so that the restore
        // writes the app's generation floor, not markers that no node of
        // this version reads (ADR 0045, as built in 0.11). Without it the
        // app could be started by no node: below 0.10 none gives it a
        // generation floor, `finalize` needs a node, and `markers clean`
        // (0.14's, the last) needs the floor at 0.10.
        let since = wasmkeep_cluster::generation_floor::SINCE;
        let plan = match (&plan, readers.floor()) {
            (upgrade::RestoreFloor::Keep | upgrade::RestoreFloor::Raise(_), Ok(existing))
                if floor::in_force(*existing) < since =>
            {
                let to = match plan {
                    upgrade::RestoreFloor::Raise(f) => f,
                    _ => floor::in_force(*existing),
                };
                let registered = upgrade::list_nodes(&keys)
                    .await
                    .map_err(bucket)?
                    .registered(&app, "");
                if to < since && this >= since && !registered {
                    // Older nodes serving other apps can lower the first-
                    // deploy choice, but cannot make this restore write
                    // retired markers. This app's floor shuts them out.
                    let new = upgrade::deploy_floor(this, readers.live_on_prefix())
                        .unwrap_or(this)
                        .max(since);
                    upgrade::RestoreFloor::Raise(new)
                } else {
                    plan
                }
            }
            _ => plan,
        };
        let raise = match plan {
            upgrade::RestoreFloor::Keep => None,
            upgrade::RestoreFloor::Raise(floor) => Some(floor),
            upgrade::RestoreFloor::CreateIfNew(floor) => {
                let registered = upgrade::list_nodes(&keys)
                    .await
                    .map_err(bucket)?
                    .registered(&app, "");
                if registered || self.get("current").await?.is_some() {
                    return Err(refused(format!(
                        "the backup carries no upgrade floor and holds a version in a \
                         manifest format that needs one at {floor}, and the target app is \
                         not new (it has a deploy or a registered node), so the restore \
                         creates no floor for it. Start the target's nodes on {floor}, run \
                         `wasmkeep cluster upgrade finalize`, then restore again; or restore \
                         the state alone, in place, with `--deploy keep`"
                    )));
                }
                Some(floor)
            }
        };
        let mut check = RestoreCheck {
            raise,
            ..RestoreCheck::default()
        };
        let readers = match raise {
            Some(floor) => {
                let (now, horizon) = now_and_horizon();
                let older = upgrade::older_nodes(&keys, &app, floor, "", now, horizon)
                    .await
                    .map_err(bucket)?;
                if let Some(nodes) = older.not_stopped {
                    return Err(refused(format!(
                        "the restore would raise the app's upgrade floor to {floor}, and \
                         older nodes of the app are registered and not stopped for sure: \
                         {nodes}. A stale lease is not proof of a stop (the node may be cut \
                         off or slow, and still act). Stop each, run `wasmkeep cluster fence \
                         <id>` for it, then restore again. Nothing was written"
                    )));
                }
                check.left_behind = older.stopped;
                check.shut_out = upgrade::shut_out(floor, &app, readers.live_on_prefix());
                Readers::of(
                    app.clone(),
                    Ok(Some(floor)),
                    readers.live_on_prefix().to_vec(),
                )
            }
            None => readers,
        };
        for manifest in manifests {
            let format = self.format_for(manifest).await?;
            self.judge(&readers, manifest, Deploy::Restore, format)?;
        }
        readers.writer(this).map_err(refused)?;
        Ok(check)
    }

    /// The restore's floor write and the listing after it. Raises the
    /// app's floor to `raise` when [`Self::check_restore`] said so, by
    /// conditional write and only upward. Then, on every run and whenever
    /// the app has a floor above what no record means, lists the nodes
    /// again as after a first deploy's create: a retry after a failure
    /// here finds the floor written and must still not go on beside an
    /// older node.
    ///
    /// # Errors
    /// The bucket did not answer, the record is unreadable, or the
    /// listing shows an older node of the app that is live or not stopped
    /// for sure: the floor stays, and the restore writes nothing more
    /// until it is stopped.
    pub async fn settle_restored_floor(&self, raise: Option<Minor>) -> Result<(), DeployError> {
        let app = self.name();
        let refused = |why: String| DeployError::Refused(format!("{app}: {why}"));
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        if let Some(to) = raise {
            upgrade::restore_raise(&keys, &self.tenant, &self.app, to)
                .await
                .map_err(|e| refused(e.to_string()))?;
        }
        let found = self.readers().await?.floor().clone().map_err(|e| {
            refused(format!(
                "the app's upgrade floor is unreadable ({} bytes); refusing to write",
                e.len
            ))
        })?;
        let floor = floor::in_force(found);
        if floor <= floor::ABSENT {
            return Ok(());
        }
        let (now, horizon) = now_and_horizon();
        let older = upgrade::older_nodes(&keys, &app, floor, "", now, horizon)
            .await
            .map_err(bucket)?;
        match older.not_stopped {
            None => Ok(()),
            Some(nodes) => Err(refused(format!(
                "the app's upgrade floor is {floor}, and the listing after it shows older \
                 nodes of the app that are live or not stopped for sure: {nodes}. The floor \
                 stays, and the restore wrote nothing after it. Such a node cannot come back \
                 on its old version: stop each, run `wasmkeep cluster fence <id>` for it \
                 then run the restore again"
            ))),
        }
    }

    /// Refuses a version whose components import a `storage` function a
    /// live node of the app lacks (ADR 0034, section 15): `flush` needs the
    /// word `flush`, `delete-self-durable` the word `ends` (for strict
    /// classes too: section 1, exception 2). Such a node could not link the
    /// component and would stay not ready on the version. `given` are the
    /// components a deploy was given, already read; `kept`, `(version,
    /// class)`, those it keeps or a rollback brings back, read from the
    /// bucket every time: each is refused if it imports a `wasmkeep:*`
    /// interface this build does not link ([`super::unlinked`], ADR 0052,
    /// section 9), and if it targets WASI 0.3 while a live node lacks
    /// `wasi3` (ADR 0048, amendment, section 6); it is compiled only when a
    /// live node lacks another word.
    pub(super) async fn check_imports(
        &self,
        runtime: Option<&Runtime>,
        given: &[(String, StorageImports)],
        kept: &[(String, String)],
    ) -> Result<(), DeployError> {
        let needs_any = given
            .iter()
            .any(|(_, i)| i.flush || i.delete_self_durable || i.blobs || i.connect || i.wasi3);
        if !needs_any && kept.is_empty() {
            return Ok(());
        }
        // What the version keeps or brings back, whatever the words: a
        // component this build cannot judge is refused (ADR 0052, section
        // 9), and one built for WASI 0.3 needs `wasi3` below.
        let mut kept_read = Vec::with_capacity(kept.len());
        for (version, class) in kept {
            let key = format!("{version}/{class}.wasm");
            let (bytes, _) = self
                .get(&key)
                .await?
                .ok_or_else(|| DeployError::Corrupt(format!("{key} (missing)")))?;
            let who = if class == FRONT {
                "the front".to_owned()
            } else {
                format!("class {class}")
            };
            if let Some(why) = super::unlinked(&who, &bytes) {
                return Err(DeployError::Refused(format!("{}: {why}", self.name())));
            }
            kept_read.push((class.clone(), bytes));
        }
        let readers = self.readers().await?;
        let mut wasi3: Vec<&str> = given
            .iter()
            .filter(|(_, i)| i.wasi3)
            .map(|(c, _)| c.as_str())
            .collect();
        wasi3.extend(
            kept_read
                .iter()
                .filter(|(_, bytes)| wasmkeep_runtime::wasi_0_3_name(bytes).is_some())
                .map(|(c, _)| c.as_str()),
        );
        if !wasi3.is_empty() {
            let without = readers.without(&["wasi3"]).join(", ");
            if !without.is_empty() {
                let what = if wasi3 == [FRONT] {
                    "the front targets".to_owned()
                } else {
                    format!(
                        "class{} {} target{}",
                        if wasi3.len() == 1 { "" } else { "es" },
                        wasi3.join(", "),
                        if wasi3.len() == 1 { "s" } else { "" }
                    )
                };
                return Err(DeployError::NodesWithoutWasi3 {
                    app: format!("{}/{}", self.tenant, self.app),
                    nodes: without,
                    what,
                });
            }
        }
        // An import of `wasmkeep:connect` (ADR 0032, section 15), whether
        // or not the version declares a connection: refused while a live
        // node lacks `connect`, this `wasmkeep` lacks the connector, or the
        // floor is below its version. Checked on the components given; a
        // kept one is read below only when a node lacks another word, and
        // was written past this check.
        self.check_connect_imports(&readers, given.iter())?;
        if readers.without(&["flush", "ends", "blobs"]).is_empty() {
            return Ok(());
        }
        let mut imports = given.to_vec();
        if !kept_read.is_empty() {
            let own;
            let runtime = match runtime {
                Some(r) => r,
                None => {
                    own = import_runtime()?;
                    &own
                }
            };
            for (class, bytes) in &kept_read {
                let component = runtime
                    .compile(bytes)
                    .map_err(|e| DeployError::Invalid(class.clone(), format!("{e:#}")))?;
                imports.push((class.clone(), StorageImports::of(runtime, &component)));
            }
        }
        let classes = |pick: fn(&StorageImports) -> bool| -> Vec<&str> {
            imports
                .iter()
                .filter(|(_, i)| pick(i))
                .map(|(c, _)| c.as_str())
                .collect()
        };
        self.check_connect_imports(&readers, imports.iter())?;
        let (flush, ends) = (classes(|i| i.flush), classes(|i| i.delete_self_durable));
        let blobs = classes(|i| i.blobs);
        let app = format!("{}/{}", self.tenant, self.app);
        let lacking = |word: &str| readers.without(&[word]).join(", ");
        let what = |classes: &[&str]| {
            if classes == [FRONT] {
                return "the front imports".to_owned();
            }
            let plural = if classes.len() == 1 { "" } else { "es" };
            format!(
                "class{plural} {} import{}",
                classes.join(", "),
                if classes.len() == 1 { "s" } else { "" }
            )
        };
        if !flush.is_empty() {
            let without = lacking("flush");
            if !without.is_empty() {
                return Err(DeployError::NodesWithoutFlush {
                    app,
                    nodes: without,
                    what: what(&flush),
                });
            }
        }
        if !blobs.is_empty() {
            let without = lacking("blobs");
            if !without.is_empty() {
                return Err(DeployError::NodesWithoutBlobs {
                    app,
                    nodes: without,
                    what: what(&blobs),
                });
            }
        }
        if !ends.is_empty() {
            let without = lacking("ends");
            if !without.is_empty() {
                return Err(DeployError::NodesWithoutDeleteDurable {
                    app,
                    nodes: without,
                    what: what(&ends),
                });
            }
        }
        Ok(())
    }
}

impl AppRef {
    /// [`Self::check_connect_imports`] on the live nodes as read now, only
    /// when one of `imports` imports `wasmkeep:connect`: what a deploy runs
    /// before the link check, so a component a build without the connector
    /// cannot link is refused with what blocks it, not a link error.
    pub(super) async fn check_connect_imports_early(
        &self,
        imports: &[(String, StorageImports)],
    ) -> Result<(), DeployError> {
        if !imports.iter().any(|(_, i)| i.connect) {
            return Ok(());
        }
        let readers = self.readers().await?;
        self.check_connect_imports(&readers, imports.iter())
    }

    /// Refuses `imports` when one of them imports `wasmkeep:connect` and
    /// [`upgrade::connections`] says no (ADR 0032, section 15), or
    /// `wasmkeep:connect/redis` and [`upgrade::connect_redis`] says no, or
    /// `wasmkeep:connect/mysql` and [`upgrade::connect_mysql`] says no, or
    /// `wasmkeep:connect/nats` and [`upgrade::connect_nats`] says no, or
    /// `wasmkeep:connect/postgres-transactions` and
    /// [`upgrade::connect_postgres_transactions`] says no.
    fn check_connect_imports<'a>(
        &self,
        readers: &Readers,
        imports: impl Iterator<Item = &'a (String, StorageImports)>,
    ) -> Result<(), DeployError> {
        let imports: Vec<&(String, StorageImports)> = imports.collect();
        let Some((class, _)) = imports.iter().find(|(_, i)| i.connect) else {
            return Ok(());
        };
        let who = if class == FRONT {
            "the front".to_owned()
        } else {
            format!("class {class}")
        };
        upgrade::connections(
            upgrade::ConnectionUse::Import,
            self.connections_built(),
            wasmkeep_cluster::VERSION,
            readers.floor().clone(),
            readers.live(),
        )
        .map_err(|e| DeployError::Refused(format!("{}: {who}: {e}", self.name())))?;
        // `wasmkeep:connect/redis` (ADR 0032, section 4): a node of 0.13
        // cannot link it.
        let who = |class: &str| {
            if class == FRONT {
                "the front".to_owned()
            } else {
                format!("class {class}")
            }
        };
        if let Some((class, _)) = imports.iter().find(|(_, i)| i.connect_redis) {
            upgrade::connect_redis(readers.floor().clone(), readers.live()).map_err(|e| {
                DeployError::Refused(format!(
                    "{}: {} imports `wasmkeep:connect/redis`: {e}",
                    self.name(),
                    who(class)
                ))
            })?;
        }
        // `wasmkeep:connect/mysql` (0.15): a node of 0.14 cannot link it.
        if let Some((class, _)) = imports.iter().find(|(_, i)| i.connect_mysql) {
            upgrade::connect_mysql(readers.floor().clone(), readers.live()).map_err(|e| {
                DeployError::Refused(format!(
                    "{}: {} imports `wasmkeep:connect/mysql`: {e}",
                    self.name(),
                    who(class)
                ))
            })?;
        }
        // `wasmkeep:connect/nats` (0.15): a node of 0.14 cannot link it.
        if let Some((class, _)) = imports.iter().find(|(_, i)| i.connect_nats) {
            upgrade::connect_nats(readers.floor().clone(), readers.live()).map_err(|e| {
                DeployError::Refused(format!(
                    "{}: {} imports `wasmkeep:connect/nats`: {e}",
                    self.name(),
                    who(class)
                ))
            })?;
        }
        // `wasmkeep:connect/postgres-transactions` (0.15): a node of 0.14
        // cannot link it.
        if let Some((class, _)) = imports
            .iter()
            .find(|(_, i)| i.connect_postgres_transactions)
        {
            upgrade::connect_postgres_transactions(readers.floor().clone(), readers.live())
                .map_err(|e| {
                    DeployError::Refused(format!(
                        "{}: {} imports `wasmkeep:connect/postgres-transactions`: {e}",
                        self.name(),
                        who(class)
                    ))
                })?;
        }
        Ok(())
    }
}

/// The live nodes of `tenant/app` under the bucket key `prefix`, live as
/// `cluster status` counts them (the default horizon, this machine's
/// clock).
///
/// # Errors
/// The bucket did not answer.
pub async fn live_nodes(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> Result<Vec<NodeInfo>, DeployError> {
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix.to_owned());
    let served = format!("{tenant}/{app}");
    Ok(live_on(&keys)
        .await?
        .into_iter()
        .filter(|n| n.app == served)
        .collect())
}
