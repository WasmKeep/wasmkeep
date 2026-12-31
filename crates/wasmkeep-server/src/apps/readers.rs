use std::sync::Arc;

use object_store::ObjectStore;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::app_format::{self, AppFormat};
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::upgrade::{self, Blocked, Format};

use super::{AppRef, DeployError, Manifest, StorageImports, bucket};
use crate::actor::FRONT_CLASS as FRONT;

/// Who reads what a writer is about to write (ADR 0043, section 2): an
/// app's upgrade floor and the live nodes under its bucket prefix, read
/// once. Every writer, the CLI included, asks this one helper whether
/// every live node announces a word ([`Readers::without`]) and whether a
/// format may be written now ([`Readers::gate`]).
///
/// Live by the default horizon, as `cluster status` counts it, but on the
/// bucket's clock ([`Readers::read`]): a command on a machine whose clock is
/// ahead would take every node for stopped and pass each of these checks
/// with nobody asked, and one whose clock is behind would wait for nodes
/// that stopped. `backup restore` has that clock from the lock it holds and
/// gives it ([`AppRef::readers_at`]). Only a node, which asks nothing of the
/// others here, and a command that only shows go by their own clock
/// ([`Readers::read_on_own_clock`]).
#[derive(Debug, Clone)]
pub struct Readers {
    /// `tenant/app`.
    served: String,
    floor: Result<Option<Minor>, floor::Unknown>,
    /// Every live node under the prefix, of any app.
    nodes: Vec<NodeInfo>,
    /// Why this version does not take the app over ([`upgrade::too_old`]).
    too_old: Option<String>,
}

pub(super) fn site_format() -> Result<&'static Format, DeployError> {
    upgrade::format(crate::assets::INDEX_HEADER_SITE)
        .ok_or_else(|| DeployError::Refused("site index has no upgrade gate".into()))
}

impl Readers {
    fn for_recreation(&mut self) -> Result<(), DeployError> {
        let lowest = upgrade::lowest_floor().map_err(DeployError::Refused)?;
        if let Ok(found) = &mut self.floor {
            *found = Some(floor::in_force(*found).max(lowest));
            self.too_old = None;
        }
        Ok(())
    }

    /// Reads `tenant/app`'s floor and the live heartbeats under the
    /// bucket key `prefix`, live by the bucket's clock: it writes and
    /// removes one object under `probe/clock/`.
    ///
    /// # Errors
    /// The bucket did not answer, or gave no date: then nothing says which
    /// nodes are live, and this does not go by the machine's clock instead.
    pub async fn read(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        tenant: &str,
        app: &str,
    ) -> Result<Self, DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix.to_owned());
        let now = bucket_clock_ms(&keys).await?;
        Self::read_at(&keys, tenant, app, now).await
    }

    /// [`Self::read`] by this machine's clock, and without a write: for a
    /// node, whose clock is the one its heartbeats are dated by, and for a
    /// command that shows what it finds and changes nothing.
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn read_on_own_clock(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        tenant: &str,
        app: &str,
    ) -> Result<Self, DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix.to_owned());
        let now = u64::try_from(crate::alarm::now_ms_i64()).unwrap_or(0);
        Self::read_at(&keys, tenant, app, now).await
    }

    async fn read_at(
        keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
        tenant: &str,
        app: &str,
        now: u64,
    ) -> Result<Self, DeployError> {
        use wasmkeep_cluster::lease::Bucket as _;
        let record = keys
            .get(&floor::relative_key(tenant, app))
            .await
            .map_err(bucket)?;
        let floor = floor::decode(record.as_ref().map(|(body, _)| body.as_slice()));
        let nodes = live_on(keys, now).await?;
        // An unreadable floor is the writer's refusal.
        let (floor, too_old) = match floor {
            Ok(found) => {
                let age = upgrade::too_old(keys, tenant, app, found).await;
                let age = age.map_err(bucket)?;
                (Ok(age.floor), age.too_old)
            }
            unreadable => (unreadable, None),
        };
        Ok(Self {
            too_old,
            ..Self::of(format!("{tenant}/{app}"), floor, nodes)
        })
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
            too_old: None,
        }
    }

    /// The same, for a deploy of an app that holds nothing (ADR 0043,
    /// section 3): on the floor that deploy gives it
    /// ([`AppRef::born_finalized`]) once it is accepted, if its own is below
    /// [`floor::OLDEST`].
    #[must_use]
    pub fn as_first_deploy(mut self, this: Minor) -> Self {
        if self
            .floor
            .as_ref()
            .is_ok_and(|f| floor::in_force(*f) < floor::OLDEST)
        {
            self.floor = Ok(Some(upgrade::deploy_floor(this, &self.nodes)));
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
    /// all (ADR 0043, sections 3 and 5): not to an app too old to be taken
    /// over, not under a floor above its own version, nor beside a live node
    /// outside its range. Nor to one that holds nothing and has no floor that
    /// this version takes over: a request or a record under its state would
    /// make a new app look like an old one. Its first deploy, or its first
    /// node, raises the floor.
    ///
    /// # Errors
    /// Why not.
    pub fn writer(&self, this: Minor) -> Result<(), String> {
        self.settings_writer(this)?;
        match self.floor {
            Ok(found) if floor::in_force(found) < floor::OLDEST => {
                Err("it holds nothing yet: deploy it first".to_owned())
            }
            _ => Ok(()),
        }
    }

    /// [`Self::writer`] for what may be set before the first deploy, and lies
    /// outside the app's state: its secrets, its ownership format, its assets.
    ///
    /// # Errors
    /// Why not.
    pub fn settings_writer(&self, this: Minor) -> Result<(), String> {
        match &self.too_old {
            Some(why) => Err(why.clone()),
            None => self.remover(this),
        }
    }

    /// [`Self::writer`] for a command that ends the app: an old one too may be
    /// deleted, and created again.
    ///
    /// # Errors
    /// Why not.
    pub fn remover(&self, this: Minor) -> Result<(), String> {
        upgrade::writer(this, self.floor.clone(), self.live())
    }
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
fn import_runtime() -> Result<wasmkeep_runtime::Runtime, DeployError> {
    wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig {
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

/// "Now" by the bucket's clock ([`ObjectStoreBucket::clock_ms`]), for a
/// command: what it holds the nodes' heartbeats against.
///
/// # Errors
/// The bucket did not answer, or gave no date: a caller refuses, and does
/// not go by the machine's clock instead.
///
/// [`ObjectStoreBucket::clock_ms`]: wasmkeep_cluster::object_store::ObjectStoreBucket::clock_ms
pub async fn bucket_clock_ms(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
) -> Result<u64, DeployError> {
    use wasmkeep_cluster::object_store::ClockError;
    match keys.clock_ms().await {
        Ok(now) => Ok(now),
        Err(ClockError::Bucket(e)) => Err(super::provider(e)),
        Err(e @ ClockError::NoDate) => Err(DeployError::Refused(e.to_string())),
    }
}

/// Now by the bucket's clock, and how long a heartbeat is live, as
/// `cluster status` counts it.
async fn now_and_horizon(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
) -> Result<(u64, u64), DeployError> {
    Ok((bucket_clock_ms(keys).await?, horizon_ms()))
}

/// How long a heartbeat is live.
fn horizon_ms() -> u64 {
    crate::heartbeat_horizon_ms(
        crate::DEFAULT_HEARTBEAT,
        &crate::LeaseConfig::default_safe(),
    )
}

/// The heartbeats under `keys`' prefix that are live at `now`.
async fn live_on(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    now: u64,
) -> Result<Vec<NodeInfo>, DeployError> {
    let horizon = crate::heartbeat_horizon_ms(
        crate::DEFAULT_HEARTBEAT,
        &crate::LeaseConfig::default_safe(),
    );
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

    /// A fresh app is born finalized (ADR 0043, section 3): a deploy of an app
    /// that holds nothing raises its upgrade floor to one that this version
    /// takes over ([`upgrade::born_finalized`]). Called once the deploy is
    /// accepted (a refused or cancelled one writes nothing) and before it
    /// writes anything of the app.
    ///
    /// # Errors
    /// The app is too old, the bucket did not answer, or the listing after the
    /// write shows an older node of the app that started meanwhile: the floor
    /// stays, and the deploy writes nothing else.
    pub(super) async fn born_finalized(&self) -> Result<(), DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let this = self.this_minor().map_err(DeployError::Refused)?;
        let (now, horizon) = now_and_horizon(&keys).await?;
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
                "{}: this deploy raised the app's upgrade floor to {floor}, and the listing \
                 after it shows older nodes of the app that started meanwhile: {nodes}. The \
                 floor stays and nothing else was written. Such a node cannot come back on its old \
                 version: upgrade each of them (or stop it, or `wasmkeep cluster fence` it), \
                 then deploy again",
                self.name()
            ))),
            upgrade::Born::TooOld(why) => {
                Err(DeployError::Refused(format!("{}: {why}", self.name())))
            }
            _ => Ok(()),
        }
    }

    /// Refuses an app that this version does not take over
    /// ([`upgrade::too_old`]): what a server without a cluster asks before it
    /// touches its files of the app. A node of a cluster asks as it starts.
    /// It asks nothing of the live nodes, and writes nothing.
    ///
    /// # Errors
    /// Why, or the bucket did not answer.
    pub async fn check_age(&self) -> Result<(), DeployError> {
        match self.readers().await?.too_old {
            Some(why) => Err(DeployError::Refused(format!("{}: {why}", self.name()))),
            None => Ok(()),
        }
    }

    /// Plan with the floor a first deploy will create, then ask again on the actual floor.
    pub(super) async fn plan_site(
        &self,
        index: &mut crate::assets::Index,
        recreate: bool,
    ) -> Result<(), DeployError> {
        let this = self.this_minor().map_err(DeployError::Refused)?;
        let format = site_format()?;
        if this < format.since && index.site.is_none() {
            return Ok(());
        }
        let mut readers = self.readers_now().await?;
        if recreate {
            readers.for_recreation()?;
        } else {
            readers = readers.as_first_deploy(this);
        }
        match readers.gate(format) {
            Ok(()) => {
                index.site.get_or_insert_default();
            }
            // One that asks for none of it is written as before.
            Err(Blocked::Floor { .. } | Blocked::OlderNodes { .. } | Blocked::Nodes { .. })
                if index.site.is_none() => {}
            Err(e) => {
                return Err(DeployError::Refused(format!(
                    "{}: assets headers, redirects and html-extension need the site index. {e}",
                    self.name()
                )));
            }
        }
        Ok(())
    }

    pub(super) async fn check_site(&self, index: &crate::assets::Index) -> Result<(), DeployError> {
        if index.site.is_some() {
            self.readers_now()
                .await?
                .gate(site_format()?)
                .map_err(|e| DeployError::Refused(format!("{}: {e}", self.name())))?;
        }
        Ok(())
    }

    /// The app's floor and live nodes ([`Readers`]), live by the bucket's
    /// clock: what a deploy, a delete and every other writer ask before
    /// they write.
    ///
    /// # Errors
    /// The bucket did not answer, or gave no date.
    pub(super) async fn readers_now(&self) -> Result<Readers, DeployError> {
        Readers::read(
            Arc::clone(&self.store),
            &self.prefix,
            &self.tenant,
            &self.app,
        )
        .await
    }

    /// Whether the app may go by its ownership records alone once they carry a head (ADR
    /// 0068, section 7): this version does, and the app's floor lets no older node start.
    ///
    /// # Errors
    /// The bucket did not answer, or the floor is unreadable.
    pub async fn may_go_by_records(&self) -> Result<bool, DeployError> {
        if !self.goes_by_records()? {
            return Ok(false);
        }
        // The floor alone: no node is looked for, so the bucket's clock is not asked.
        use wasmkeep_cluster::lease::Bucket as _;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let at = floor::relative_key(&self.tenant, &self.app);
        let record = keys.get(&at).await.map_err(bucket)?;
        let floor = floor::decode(record.as_ref().map(|(body, _)| body.as_slice()));
        let floor = floor.map_err(|e| {
            let why = format!("the app's upgrade floor is unreadable ({} bytes)", e.len);
            DeployError::Refused(format!("{}: {why}", self.name()))
        })?;
        Ok(floor::in_force(floor) >= upgrade::HISTORY_BY_RECORD_RELEASE)
    }

    /// The same of an app whose floor is, or will be, the one in `readers`. An unreadable one
    /// is refused by whoever judges it.
    pub(super) fn may_go_by_records_at(&self, readers: &Readers) -> Result<bool, DeployError> {
        let floor = readers.floor().clone().map(floor::in_force);
        let since = upgrade::HISTORY_BY_RECORD_RELEASE;
        Ok(self.goes_by_records()? && floor.is_ok_and(|floor| floor >= since))
    }

    /// This version goes by an app's ownership records alone.
    fn goes_by_records(&self) -> Result<bool, DeployError> {
        let this = self.this_minor().map_err(DeployError::Refused)?;
        Ok(this >= upgrade::HISTORY_BY_RECORD_RELEASE)
    }

    /// The app's floor and live nodes, live by this machine's clock
    /// ([`Readers::read_on_own_clock`]), and without a write: what a server
    /// without a cluster asks.
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn readers(&self) -> Result<Readers, DeployError> {
        let store = Arc::clone(&self.store);
        Readers::read_on_own_clock(store, &self.prefix, &self.tenant, &self.app).await
    }

    /// The app's floor and live nodes, live at `now_ms`, and without a write:
    /// for `backup restore`, which knows the bucket's clock by the lock that
    /// it wrote. Before it has the lock it writes nothing, and gives its own.
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn readers_at(&self, now_ms: u64) -> Result<Readers, DeployError> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        Readers::read_at(&keys, &self.tenant, &self.app, now_ms).await
    }

    /// Refuses a command that writes to the app without a manifest to
    /// judge, outside its state ([`Readers::settings_writer`]): `assets
    /// collect`.
    ///
    /// # Errors
    /// Why this version may not write, or the bucket did not answer.
    pub async fn check_writer(&self) -> Result<(), DeployError> {
        let readers = self.readers_now().await?;
        self.this_minor()
            .and_then(|this| readers.settings_writer(this))
            .map_err(|why| DeployError::Refused(format!("{}: {why}", self.name())))
    }

    /// Refuses `manifest` while it may not be written (ADR 0043, section
    /// 2): its format's row of the gate table, through [`Readers::gate`].
    /// Format 9 (a
    /// `peer-held` class, ADR 0046) needs every live node announcing
    /// `witness` and the app on the recorded-head
    /// format ([`upgrade::peer_held`]). Then the writer itself: refused
    /// under a floor above this build's version, beside a live node outside
    /// its range, or in an app too old to be taken over. An app that holds
    /// nothing is judged on the floor and the ownership-format setting the
    /// deploy gives it ([`Self::begins_with_heads`]).
    pub(super) async fn check_readers(&self, manifest: &Manifest) -> Result<(), DeployError> {
        let refused = |why: String| DeployError::Refused(format!("{}: {why}", self.name()));
        let this = self.this_minor().map_err(refused)?;
        let readers = self.readers_now().await?;
        if let Some(why) = &readers.too_old {
            return Err(refused(why.clone()));
        }
        let readers = readers.as_first_deploy(this);
        let format = self.format_at_first(manifest, &readers).await?;
        self.judge(&readers, manifest, format)
    }

    /// Check the destination that recreation will leave before its first
    /// write. Old or missing floors are raised by `recreate`; other floors,
    /// live nodes and ownership-format requirements are unchanged.
    pub(super) async fn check_recreated_readers(
        &self,
        manifest: &Manifest,
    ) -> Result<(), DeployError> {
        let mut readers = self.readers_now().await?;
        readers.for_recreation()?;
        let format = self.format_at_first(manifest, &readers).await?;
        self.judge(&readers, manifest, format)
    }

    /// [`Self::format_for`], of an app that this deploy may be the first of: it then has the
    /// recorded-head format once the deploy is accepted.
    async fn format_at_first(
        &self,
        manifest: &Manifest,
        readers: &Readers,
    ) -> Result<Option<Result<AppFormat, app_format::Unknown>>, DeployError> {
        Ok(match self.format_for(manifest).await? {
            Some(Ok(AppFormat::Version1)) if self.begins_with_heads(readers).await? => {
                Some(Ok(AppFormat::RecordedHead))
            }
            format => format,
        })
    }

    /// The app's ownership-format setting (ADR 0035, section 5), read only
    /// for a manifest with a `peer-held` class (ADR 0046) or a `gated` one
    /// (ADR 0067), which need the recorded-head format; `None` for every
    /// other manifest.
    ///
    /// # Errors
    /// The bucket did not answer.
    async fn format_for(
        &self,
        manifest: &Manifest,
    ) -> Result<Option<Result<AppFormat, app_format::Unknown>>, DeployError> {
        if manifest.peer_held.is_empty() && manifest.gated.is_empty() {
            return Ok(None);
        }
        let format = self.ownership_format().await?;
        Ok(Some(match format {
            Ok(AppFormat::Version1) if self.will_record_heads => Ok(AppFormat::RecordedHead),
            format => format,
        }))
    }

    /// The app's ownership-format setting (ADR 0035, section 5).
    ///
    /// # Errors
    /// The bucket did not answer.
    pub async fn ownership_format(
        &self,
    ) -> Result<Result<AppFormat, app_format::Unknown>, DeployError> {
        use wasmkeep_cluster::lease::Bucket as _;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let record = keys
            .get(&app_format::key("", &self.tenant, &self.app))
            .await
            .map_err(bucket)?;
        Ok(app_format::decode(
            record.as_ref().map(|(body, _)| body.as_slice()),
        ))
    }

    /// The gate and the writer's check for `manifest`, on `readers` as
    /// read (or as the write under way leaves them). `format` is the app's
    /// ownership-format setting as [`Self::format_for`] read it.
    fn judge(
        &self,
        readers: &Readers,
        manifest: &Manifest,
        format: Option<Result<AppFormat, app_format::Unknown>>,
    ) -> Result<(), DeployError> {
        let number = manifest.format_number();
        let app = self.name();
        if !manifest.connections.is_empty() {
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
        let records = || {
            format.clone().ok_or_else(|| {
                DeployError::Refused(format!(
                    "{app}: the app's ownership-format setting was not read"
                ))
            })
        };
        // A `peer-held` class (manifest format 9, ADR 0046): the live
        // nodes without `witness` named first, then the app's ownership
        // format, then the rest of the gate, each naming what to do.
        if !manifest.peer_held.is_empty() {
            upgrade::peer_held(readers.floor().clone(), readers.live(), records()?)
                .map_err(|e| DeployError::Refused(format!("{app}: {e}")))?;
        }
        let row = upgrade::manifest_format(number)
            .ok_or_else(|| DeployError::Refused(format!("manifest format {number} has no gate")))?;
        readers
            .gate(row)
            .map_err(|blocked| DeployError::Refused(format!("{app}: {blocked}")))?;
        // Manifest 12 says `gated` for its class. Its jobs, if it has some,
        // still need what manifest 11 asks.
        if number == 12
            && !manifest.jobs.is_empty()
            && let Some(eleven) = upgrade::manifest_format(11)
        {
            readers
                .gate(eleven)
                .map_err(|blocked| DeployError::Refused(format!("{app}: {blocked}")))?;
        }
        // A `gated` class whose holds would run `strict` is refused: the
        // answer to a plain write would not wait for the bucket (ADR 0067).
        if !manifest.gated.is_empty() {
            upgrade::gated(&records()?).map_err(|e| DeployError::Refused(format!("{app}: {e}")))?;
        }
        // No heartbeat can speak for the writer on an offline restore.
        manifest
            .require_support()
            .map_err(|why| DeployError::Refused(format!("{app}: {why}")))?;
        self.this_minor()
            .and_then(|this| readers.writer(this))
            .map_err(|why| DeployError::Refused(format!("{app}: {why}")))
    }

    /// What a whole-app restore checks before it writes anything, and
    /// again before it raises the floor (ADR 0043, section 3, "A
    /// restore"): that the target is not an app too old to be taken over
    /// ([`upgrade::too_old`]; `begun`: a restore replaces its state already,
    /// maybe one that an older version began below that floor, and what is
    /// there is the restore's to finish, once no node can still act on it),
    /// the floor the restore leaves in it, at
    /// least [`floor::OLDEST`] ([`upgrade::restore_floor`]), then every manifest it will write
    /// (`manifests`: the current version's and the kept ones') through
    /// the same gate as a deploy or a rollback, on that floor, and the
    /// writer's check. `archived` is the floor the backup carries. When
    /// the floor has to be raised, the app's registered nodes are listed
    /// first, as `finalize` does: an older one that is not stopped for
    /// sure refuses the restore. Which are live, and stopped for long enough,
    /// is told at `now_ms` ([`Self::readers_at`]). Reads only.
    ///
    /// # Errors
    /// The refusal, naming the format, the floor or the nodes and what to
    /// do; or the bucket did not answer.
    pub async fn check_restore(
        &self,
        archived: Option<Minor>,
        manifests: &[Manifest],
        begun: bool,
        now_ms: u64,
    ) -> Result<RestoreCheck, DeployError> {
        let app = self.name();
        let refused = |why: String| DeployError::Refused(format!("{app}: {why}"));
        let this = self.this_minor().map_err(refused)?;
        let readers = self.readers_at(now_ms).await?;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        if let Some(why) = &readers.too_old {
            if !begun {
                return Err(refused(format!(
                    "{why}; or restore into another app or prefix. Nothing was written"
                )));
            }
            // The app's own nodes, stopped for the restore, are looked at below,
            // with the floor it raises.
            let unread = upgrade::list_nodes(&keys).await.map_err(bucket)?.unread;
            if !unread.is_empty() {
                let unread: Vec<_> = unread.into_iter().map(|(key, _)| key).collect();
                return Err(refused(format!(
                    "a restore begun by an older version is not finished, and {} may be a live \
                     node that this one cannot read. Finish it with the `wasmkeep` that began it, \
                     or call it off with --abort",
                    unread.join(", ")
                )));
            }
        }
        let raise = upgrade::restore_floor(
            this,
            readers.floor().clone(),
            archived,
            readers.live_on_prefix(),
        )
        .map_err(refused)?;
        let mut check = RestoreCheck {
            raise,
            ..RestoreCheck::default()
        };
        let readers = match raise {
            Some(floor) => {
                let older = upgrade::older_nodes(&keys, &app, floor, "", now_ms, horizon_ms())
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
        // At such a floor the restore enables the recorded-head format, before a node may start.
        let heads = self.may_go_by_records_at(&readers)?;
        for manifest in manifests {
            let format = match self.format_for(manifest).await? {
                Some(Ok(AppFormat::Version1)) if heads => Some(Ok(AppFormat::RecordedHead)),
                format => format,
            };
            self.judge(&readers, manifest, format)?;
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
    /// older node. `now_ms` is as for [`Self::check_restore`].
    ///
    /// # Errors
    /// The bucket did not answer, the record is unreadable, or the
    /// listing shows an older node of the app that is live or not stopped
    /// for sure: the floor stays, and the restore writes nothing more
    /// until it is stopped.
    pub async fn settle_restored_floor(
        &self,
        raise: Option<Minor>,
        now_ms: u64,
    ) -> Result<(), DeployError> {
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
        let found = self
            .readers_at(now_ms)
            .await?
            .floor()
            .clone()
            .map_err(|e| {
                refused(format!(
                    "the app's upgrade floor is unreadable ({} bytes); refusing to write",
                    e.len
                ))
            })?;
        let floor = floor::in_force(found);
        if floor <= floor::ABSENT {
            return Ok(());
        }
        let older = upgrade::older_nodes(&keys, &app, floor, "", now_ms, horizon_ms())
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

    /// Refuses a version with a component that a node of the app could not
    /// link. `given` are the components a deploy was given, already read;
    /// `kept`, `(version, class)`, those it keeps or a rollback brings back,
    /// read from the bucket every time: each is refused if it imports a
    /// `wasmkeep:*` interface this build does not link ([`super::unlinked`],
    /// ADR 0052, section 9). One that targets WASI 0.3 is refused while a live
    /// node lacks `wasi3` (ADR 0048, amendment, section 6), and always in a
    /// class of `gated`: its answer takes a path in the host that has no gate
    /// yet (ADR 0067, "Beside 0.26").
    pub(super) async fn check_imports(
        &self,
        given: &[(String, StorageImports)],
        kept: &[(String, String)],
        gated: &std::collections::BTreeSet<String>,
    ) -> Result<(), DeployError> {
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
        if let Some(class) = wasi3.iter().find(|c| gated.contains(**c)) {
            return Err(DeployError::Refused(format!(
                "{}: class {class} is built for WASI 0.3 and has `writes = \"gated\"`: a gated \
                 class needs a component of WASI 0.2 in this version (its answers are held by a \
                 path that WASI 0.3 does not take). Build it for WASI 0.2, or use another mode \
                 of writes",
                self.name()
            )));
        }
        if !wasi3.is_empty() {
            let readers = self.readers_now().await?;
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
        Ok(())
    }
}

/// The live nodes of `tenant/app` under the bucket key `prefix`, live as
/// `cluster status` counts them (the default horizon), at `now_ms`: for
/// `backup restore`, see [`AppRef::readers_at`].
///
/// # Errors
/// The bucket did not answer.
pub async fn live_nodes(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
    now_ms: u64,
) -> Result<Vec<NodeInfo>, DeployError> {
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix.to_owned());
    let served = format!("{tenant}/{app}");
    Ok(live_on(&keys, now_ms)
        .await?
        .into_iter()
        .filter(|n| n.app == served)
        .collect())
}

/// [`live_nodes`] by the bucket's clock, as [`Readers::read`]: for `app delete`.
///
/// # Errors
/// The bucket did not answer, or gave no date.
pub(super) async fn live_nodes_now(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> Result<Vec<NodeInfo>, DeployError> {
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        Arc::clone(&store),
        prefix.to_owned(),
    );
    let now = bucket_clock_ms(&keys).await?;
    live_nodes(store, prefix, tenant, app, now).await
}

/// A bucket whose clock is not this machine's, for tests.
#[cfg(test)]
pub(crate) mod skewed {
    use std::sync::Arc;

    use futures_util::StreamExt as _;
    use futures_util::stream::BoxStream;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    };

    /// Every date this bucket gives is `by` away from the machine's clock:
    /// behind it (the machine's clock is ahead) or ahead of it.
    #[derive(Debug)]
    pub(crate) struct Skewed {
        pub(crate) inner: Arc<dyn ObjectStore>,
        /// Its clock is ahead of the machine's, not behind it.
        ahead: bool,
        by: std::time::Duration,
    }

    impl Skewed {
        /// A bucket in memory whose clock is `ms` behind this machine's.
        pub(crate) fn behind(ms: u64) -> Arc<dyn ObjectStore> {
            Self::by(false, ms)
        }

        /// A bucket in memory whose clock is `ms` ahead of this machine's.
        pub(crate) fn ahead(ms: u64) -> Arc<dyn ObjectStore> {
            Self::by(true, ms)
        }

        fn by(ahead: bool, ms: u64) -> Arc<dyn ObjectStore> {
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                ahead,
                by: std::time::Duration::from_millis(ms),
            })
        }

        fn dated(&self) -> impl Fn(ObjectMeta) -> ObjectMeta + Send + 'static {
            let (ahead, by) = (self.ahead, self.by);
            move |mut meta| {
                if ahead {
                    meta.last_modified += by;
                } else {
                    meta.last_modified -= by;
                }
                meta
            }
        }
    }

    impl std::fmt::Display for Skewed {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("skewed")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Skewed {
        async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &Path,
            o: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
            let mut got = self.inner.get_opts(l, o).await?;
            got.meta = self.dated()(got.meta);
            Ok(got)
        }
        fn delete_stream(
            &self,
            l: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(l)
        }
        fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            let dated = self.dated();
            self.inner.list(p).map(move |meta| meta.map(&dated)).boxed()
        }
        async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
            let mut listed = self.inner.list_with_delimiter(p).await?;
            listed.objects = listed.objects.into_iter().map(self.dated()).collect();
            Ok(listed)
        }
        async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
            self.inner.copy_opts(a, b, o).await
        }
    }
}
