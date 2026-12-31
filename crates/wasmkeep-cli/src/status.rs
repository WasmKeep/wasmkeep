//! `wasmkeep cluster status`: what the bucket says about a cluster, read
//! without asking any node. Heartbeats (`nodes/<id>`) give the nodes; each
//! app's `apps/<tenant>/<app>/current` gives its deploy. Nothing is written.
//! `usage/` can outlive every deploy and never identifies a current app.

use std::fmt::Write as _;
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
#[cfg(test)]
use object_store::ObjectStoreExt;
use object_store::path::Path as StorePath;
use serde_json::{Value, json};
use wasmkeep_cluster::membership::{self, DrainState, Load, NodeInfo};
use wasmkeep_cluster::node_lease::NodeState;
#[cfg(test)]
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::sealed_state::{self, Pass, SealedState, Use};
use wasmkeep_server::apps::Current;
use wasmkeep_server::https::bucket::{CertificateStore, Order};

/// Concurrent reads for CLI status views.
pub(crate) const STATUS_READS_AT_ONCE: usize = 32;

/// This machine's clock, in ms since the epoch.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The bucket's clock, read once for a command that asks which nodes are
/// live before it writes: the nodes' heartbeats are held against it, never
/// against this machine's clock. One that is ahead would take every node
/// for stopped, and one that is behind would take a stopped node for live.
/// Between two looks it goes on by this machine's steady clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BucketClock {
    at_ms: u64,
    asked: std::time::Instant,
    read: std::time::Instant,
}

impl BucketClock {
    /// Writes and removes one object under `probe/clock/`.
    ///
    /// # Errors
    /// The bucket did not answer, or gave no date: the command stops there.
    pub(crate) async fn read(
        keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    ) -> anyhow::Result<Self> {
        let asked = std::time::Instant::now();
        let at_ms = wasmkeep_server::apps::bucket_clock_ms(keys).await?;
        let read = std::time::Instant::now();
        Ok(Self { at_ms, asked, read })
    }

    /// The earliest it can be: a node that may live counts as live. For a
    /// command that waits until the others are gone.
    pub(crate) fn now_ms(&self) -> u64 {
        self.after(self.read)
    }

    /// The latest it can be: a node that may have stopped counts as
    /// stopped. For a command that needs others to go on.
    pub(crate) fn latest_ms(&self) -> u64 {
        self.after(self.asked)
    }

    fn after(&self, start: std::time::Instant) -> u64 {
        let since = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.at_ms.saturating_add(since)
    }
}

/// This machine's clock, for the lease library.
pub(crate) struct Wall;

impl wasmkeep_cluster::lease::Clock for Wall {
    fn now_ms(&self) -> u64 {
        now_ms()
    }

    fn steady_ms(&self) -> u64 {
        wasmkeep_cluster::lease::steady_ms()
    }
}

/// What `wasmkeep cluster forget` may delete, once checked.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Forgettable {
    /// An object that cannot be read as a node lease or heartbeat.
    Unreadable,
    /// A `released` node lease: deleted only if no ownership record names
    /// its node ([`records_naming`]).
    Released,
}

/// Whether `wasmkeep cluster forget` may delete a heartbeat object with this
/// body, last written at `written_ms`, at `now_ms`, both by the bucket's clock: older than its horizon plus a lease's ttl and grace, and than a
/// request of its process may still land
/// ([`LATE_WRITES`](wasmkeep_server::apps::LATE_WRITES), 41 s with the resolution of the
/// date): a restore of the whole app waits for that from the date of the newest lease, and
/// for nothing where there is none. A `released` node lease (ADR 0020, amendment of
/// 2026-11-20: its instance never writes again; deleted only if no record
/// names its node). A `live` one is never deleted (fence it to revoke the
/// node), nor a `fenced` one: its process did not stop cleanly, so records
/// likely still name it, and the fence is the evidence that frees them and
/// that ends that instance. A recent one may still run. An unreadable object
/// can be removed by key after its writer is stopped; the caller checks
/// ownership records and rereads it immediately before the delete.
pub(crate) fn may_forget(body: &[u8], written_ms: u64, now_ms: u64) -> Result<Forgettable, String> {
    let Some(info) = NodeInfo::decode(body) else {
        // A lease without a heartbeat payload (notably a created fence)
        // is still evidence that must be kept.
        if wasmkeep_cluster::node_lease::NodeLeaseObject::decode(body).is_some() {
            return Err("this node lease has no readable heartbeat payload: left alone".into());
        }
        return Ok(Forgettable::Unreadable);
    };
    let what = match info.lease {
        None => return Err("this heartbeat has no node lease: left alone".into()),
        Some(NodeState::Released) => Forgettable::Released,
        Some(NodeState::Live) => {
            return Err(format!(
                "{} has a live node lease (ADR 0020), never deleted: its node may run. To revoke it, `wasmkeep cluster fence {}`",
                info.id, info.id
            ));
        }
        Some(NodeState::Fenced) => {
            return Err(format!(
                "{} is fenced (ADR 0020), never deleted: the fence is what frees the actors its process held and ends that process",
                info.id
            ));
        }
    };
    let lease = wasmkeep_cluster::lease::LeaseConfig::default_safe();
    let window = wasmkeep_server::heartbeat_horizon_ms(wasmkeep_server::DEFAULT_HEARTBEAT, &lease)
        .saturating_add(lease.ttl_ms())
        .saturating_add(lease.grace_ms());
    // Also after a complete stop: that speaks to the node's next start alone, and leaves
    // out what may land late and does no harm there.
    let late = u64::try_from(wasmkeep_server::apps::LATE_WRITES.as_millis()).unwrap_or(u64::MAX);
    let window =
        window.max(late.saturating_add(wasmkeep_cluster::restore_fence::STAMP_RESOLUTION_MS));
    let over = written_ms.saturating_add(window);
    if now_ms <= over {
        return Err(format!(
            "{} stopped less than {} s ago (by the bucket's clock): a request that it sent may still reach the bucket, and a restore of the whole app waits for that only while this lease is there. Run the command again in {} s",
            info.id,
            window / 1000,
            (over - now_ms) / 1000 + 1
        ));
    }
    Ok(what)
}

/// How many ownership records of the apps under `prefix`
/// (`state/<tenant>/<app>/owners/...`) name `node`, any instance; a record
/// that cannot be read counts, to be safe. One listing per tenant and per
/// app, and one read per record.
pub(crate) async fn records_naming(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    node: &str,
) -> Result<usize, String> {
    use futures_util::TryStreamExt as _;
    use object_store::ObjectStoreExt as _;
    let prefix = prefix.trim_matches('/');
    let base = if prefix.is_empty() {
        StorePath::from("state")
    } else {
        StorePath::from(format!("{prefix}/state"))
    };
    let listed = |p: StorePath| async move {
        store
            .list_with_delimiter(Some(&p))
            .await
            .map(|l| l.common_prefixes)
            .map_err(|e| format!("listing {p}: {e}"))
    };
    let mut named = 0;
    for tenant in listed(base).await? {
        for app in listed(tenant).await? {
            let owners = app.clone().join("owners");
            let records: Vec<_> = store
                .list(Some(&owners))
                .try_collect()
                .await
                .map_err(|e| format!("listing {owners}: {e}"))?;
            for meta in records {
                let body = match store.get(&meta.location).await {
                    Ok(r) => r.bytes().await.map_err(|e| e.to_string())?,
                    Err(object_store::Error::NotFound { .. }) => continue,
                    Err(e) => return Err(format!("reading {}: {e}", meta.location)),
                };
                // A removal's mark (ADR 0054) names nobody: not an actor.
                if wasmkeep_cluster::removal::Mark::decode(&body).is_some() {
                    continue;
                }
                // As holder, or as the witness or tail of acknowledged
                // writes (ADR 0046).
                let names =
                    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).is_none_or(|r| {
                        wasmkeep_cluster::takeover::pointer(&r)
                            .is_some_and(|(w, _, _)| w.as_str() == node)
                            || r.holder.is_some_and(|(n, _)| n == node)
                    });
                if names {
                    named += 1;
                }
            }
        }
    }
    Ok(named)
}

/// `wasmkeep cluster forget <node>` on `store` under `prefix` at `now_ms`:
/// deletes `nodes/<node>` if [`may_forget`] allows it. What it did, or why
/// it refused.
///
/// A store's DELETE takes no condition. A released lease is first replaced
/// with the mark of this command, by a write conditioned on the version that
/// was checked, and the mark is deleted: a process that started under that id
/// meanwhile makes that write fail, and one that reads the mark waits for
/// it to be gone. An unreadable object goes the same way. A mark an
/// earlier run left is deleted.
///
/// Ages are told by the bucket's clock; `ahead_ms` is added to it, 0 outside
/// tests.
pub(crate) async fn forget_on(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    node: &str,
    ahead_ms: u64,
) -> Result<String, String> {
    use wasmkeep_cluster::lease::Bucket as _;
    use wasmkeep_cluster::node_lease::{Forgot, forget_finish, forget_released, forgotten};
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), prefix);
    let key = format!("nodes/{node}");
    let changed =
        || format!("{key} changed while it was checked: left alone; run the command again");
    let Some((body, version)) = bucket
        .get(&key)
        .await
        .map_err(|e| format!("reading {key}: {e:?}"))?
    else {
        return Ok(format!(
            "{node} has no heartbeat object: nothing to forget."
        ));
    };
    // A delete of the mark that gets no answer is given up, not sent
    // again for as long as the bucket client would: one that landed much
    // later would remove the lease a node created meanwhile.
    let bound = wasmkeep_cluster::node_lease::forget_delete_bound_ms(
        &wasmkeep_cluster::lease::LeaseConfig::default_safe(),
    );
    let give_up = || tokio::time::sleep(std::time::Duration::from_millis(bound));
    let unfinished = || {
        format!(
            "{key} holds this command's mark, and its delete got no answer within {} s: run \
             `wasmkeep cluster forget {node}` again",
            bound / 1000
        )
    };
    // The mark of a run that did not finish: the lease it replaced was
    // checked then, and nothing writes over a mark.
    if forgotten(&body).is_some() {
        return match forget_finish(&bucket, &key, give_up())
            .await
            .map_err(|e| format!("deleting {key}: {e:?}"))?
        {
            Forgot::Unfinished => Err(unfinished()),
            Forgot::Removed => Ok(format!(
                "Removed {node}'s node lease: an earlier `cluster forget` had replaced it with \
                 its mark and not deleted it."
            )),
            Forgot::Changed => Err(changed()),
        };
    }
    // Both by the bucket's clock: the date the bucket gave the object, and
    // not the one its node wrote into it, against the date of an object
    // written now. This machine's clock, if it is ahead, would end the wait
    // of a restore of the whole app early.
    let now_ms = wasmkeep_server::apps::bucket_clock_ms(&bucket)
        .await
        .map_err(|e| format!("{e}; nothing removed"))?
        .saturating_add(ahead_ms);
    let written_ms = bucket
        .modified_ms(&key)
        .await
        .map_err(|e| format!("reading {key}: {e:?}"))?
        .ok_or_else(changed)?;
    let what = may_forget(&body, written_ms, now_ms)?;
    {
        // Keep any object named by an ownership record, including an
        // unreadable one whose app is unknown. A new process under the
        // id replaces the object first; the reread checks its version.
        let named = records_naming(store, prefix, node).await?;
        if named > 0 {
            return Err(format!(
                "{node}'s object is kept: {named} ownership record(s) still name it, as their holder (its lease is what frees them: each is taken over by the next request for its actor) or as the witness of acknowledged writes (each actor's takeover waits for that node's store; if the node is lost for good, `wasmkeep actor accept-loss --node {node}` gives them up). Run the command again later"
            ));
        }
    }
    // An unreadable object goes the same way as a released lease: a store's
    // DELETE takes no condition, and a node that started under the id since
    // the object was read would lose its lease to one sent after a look.
    let forgot = forget_released(&bucket, &key, &version, now_ms, give_up())
        .await
        .map_err(|e| {
            format!(
                "removing {key}: {e:?}. Its mark may have been written: run the command \
                 again to finish"
            )
        })?;
    Ok(match forgot {
        Forgot::Removed if what == Forgettable::Released => {
            format!("Removed {node}'s released node lease.")
        }
        Forgot::Removed => {
            format!("Removed unreadable object {key} (no ownership record names {node}).")
        }
        Forgot::Changed => return Err(changed()),
        Forgot::Unfinished => return Err(unfinished()),
    })
}

/// One heartbeat, as seen at the time of reading.
#[derive(Debug)]
pub(crate) struct Node {
    pub(crate) info: NodeInfo,
    /// How long ago it was written, by this machine's clock (0 if the node's
    /// clock is ahead).
    pub(crate) age_ms: u64,
    /// Within the horizon the nodes themselves use.
    pub(crate) live: bool,
    /// How far its `written_at` is ahead of this machine's clock (0 if not).
    pub(crate) ahead_ms: u64,
}

impl Node {
    /// It has a cluster listener and publishes the pin to trust there.
    fn tls(&self) -> bool {
        self.info.cluster_address.is_some() && !self.info.tls_pins.is_empty()
    }

    /// Its load (payload line 10) while it is live: a stale, fenced or
    /// released heartbeat keeps the last load its node wrote, which no
    /// longer says anything.
    fn load(&self) -> Option<Load> {
        self.info.load.filter(|_| self.live)
    }

    /// Its drain state (line 9), while live: a fenced, released or stale
    /// node serves nothing whatever its last heartbeat said, and LIVE says
    /// why.
    fn state(&self) -> Option<DrainState> {
        self.info.drain.filter(|_| self.live)
    }

    pub(crate) fn stuck(&self) -> bool {
        self.state() == Some(DrainState::Stuck)
    }
}

/// One app's deploy: `Ok(None)` when it has uploads but no `current` yet.
#[derive(Debug)]
pub(crate) struct App {
    pub(crate) name: String,
    pub(crate) current: Result<Option<Current>, String>,
    /// Whether the deployed version has a front (ADR 0023), from its
    /// manifest; `None` without a deployed version or when its manifest
    /// cannot be read (which is no error here: nodes refuse it).
    pub(crate) front: Option<bool>,
    /// The deployed version's manifest format number (5 for a batched
    /// class, 6 for a rate limit, 12 for a gated class); `None` as for
    /// `front`.
    pub(crate) manifest_format: Option<u8>,
    /// The deployed version's classes with `writes = "gated"` (ADR 0067), a
    /// preview: their answers wait for the bucket.
    pub(crate) gated: Vec<String>,
    /// Its bindings with a pool total (ADR 0055): binding, total, whether
    /// several classes share it (a part is then at least 2) and whether it
    /// lists `_front` (a drained node then counts).
    pub(crate) pool_totals: Vec<PoolTotal>,
    /// The certificates that its nodes order, by hostname.
    pub(crate) certificates: Result<Vec<Ordered>, String>,
    /// Inspector only. Keep the stamp from LIST and the job definitions
    /// from the same manifest used for this report.
    pub(crate) listed_ms: Option<i64>,
    pub(crate) jobs: Option<Arc<wasmkeep_server::apps::Manifest>>,
}

/// A hostname whose certificate the nodes order, and how that stands.
#[derive(Debug)]
pub(crate) struct Ordered {
    pub(crate) host: String,
    pub(crate) order: Result<Order, String>,
}

impl Ordered {
    /// Why there is no new one, if there should be. An app may have lost the hostname since:
    /// a node tries again within a day, or a week after three certificates.
    fn failing(&self, now_ms: u64) -> Option<&str> {
        let order = self.order.as_ref().ok()?;
        let lately = |at: u64| now_ms.saturating_sub(at) < 8 * 86_400_000;
        let why = order.why.as_deref()?;
        (order.failures == 0 || order.attempted_ms.is_some_and(lately)).then_some(why)
    }

    /// Until when it waits before the next try, after one that failed.
    fn next_ms(&self) -> Option<u64> {
        let order = self.order.as_ref().ok()?;
        (order.failures > 0 && order.claim.is_none()).then_some(order.not_before_ms)
    }

    fn ends_ms(&self) -> Option<u64> {
        Some(self.order.as_ref().ok()?.serves?.1)
    }

    fn to_json(&self) -> Value {
        let order = self.order.as_ref().ok();
        json!({
            "hostname": self.host,
            // Null until the first one is there.
            "ends_at_ms": self.ends_ms(),
            "last_try_ms": order.and_then(|o| o.attempted_ms),
            "failures": order.map(|o| o.failures),
            "next_try_ms": self.next_ms(),
            // The node that orders right now.
            "ordered_by": order.and_then(|o| Some(o.claim.as_ref()?.node.as_str())),
            "why": order.and_then(|o| o.why.as_deref()),
            "error": self.order.as_ref().err(),
        })
    }
}

/// Those of `app`, `TENANT/APP`.
async fn ordered(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    app: &str,
) -> Result<Vec<Ordered>, String> {
    let (tenant, name) = app.split_once('/').unwrap_or((app, ""));
    // No key: what is asked for is not sealed.
    let of = CertificateStore::new(Arc::clone(store), prefix, tenant, name, Vec::new());
    let mut all = Vec::new();
    for host in of.hosts().await.map_err(|e| e.to_string())? {
        let order = match of.order(&host).await {
            Ok(None) => continue,
            Ok(Some((order, _))) => Ok(order),
            Err(e) => Err(e.to_string()),
        };
        all.push(Ordered { host, order });
    }
    Ok(all)
}

/// A binding with a pool total, as the deployed manifest states it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PoolTotal {
    pub(crate) binding: String,
    pub(crate) total: u32,
    pub(crate) shared: bool,
    pub(crate) front: bool,
}

/// A binding with a total as `cluster status` reports it: the app, the
/// binding, each live node's claim (`None`: it shows none), their sum, and
/// the live nodes that count for the split.
type PoolTotalView<'a> = (
    &'a str,
    &'a PoolTotal,
    Vec<(&'a str, Option<u32>)>,
    u64,
    usize,
);

/// Everything `cluster status` prints.
#[derive(Debug)]
pub(crate) struct Report {
    pub(crate) bucket: String,
    pub(crate) read_at_ms: u64,
    pub(crate) horizon_ms: u64,
    pub(crate) nodes: Vec<Node>,
    pub(crate) apps: Vec<App>,
    /// The upgrade of WasmKeep itself (ADR 0043), for each app that has
    /// registered nodes: its floor and one state.
    pub(crate) upgrades: Vec<wasmkeep_cluster::upgrade::AppUpgrade>,
    /// The node ids whose key holds the mark of a `cluster forget` (ADR
    /// 0043) written more than [`FORGET_UNFINISHED_MS`] ago: the command
    /// deletes its mark at once, so one that old was left by a run that
    /// did not finish, and keeps a node from starting under that id.
    pub(crate) unfinished_forgets: Vec<String>,
    /// This `wasmkeep`'s minor version, for the warning of a read-only
    /// command about live nodes outside its range (ADR 0043, section 5);
    /// `None`: not judged (the reader says its version, a test need not).
    pub(crate) wasmkeep: Option<wasmkeep_cluster::app_format::floor::Minor>,
}

pub(crate) use wasmkeep_cli::verify::FORGET_UNFINISHED_MS;

/// Reads the cluster under `prefix` of `store`, at `now_ms`, counting a
/// heartbeat live for `horizon_ms`.
pub(crate) async fn read(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    bucket: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> anyhow::Result<Report> {
    read_with_limit(store, prefix, bucket, now_ms, horizon_ms, None).await
}

/// Inspector-only status read with bounded listings.
pub(crate) async fn read_bounded(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    bucket: &str,
    now_ms: u64,
    horizon_ms: u64,
    max: usize,
) -> anyhow::Result<Report> {
    read_with_limit(store, prefix, bucket, now_ms, horizon_ms, Some(max)).await
}

async fn list_objects(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    max: Option<usize>,
) -> Result<
    std::collections::BTreeMap<String, object_store::ObjectMeta>,
    wasmkeep_server::history::Error,
> {
    match max {
        Some(max) => wasmkeep_server::history::list_objects_bounded(store, prefix, max).await,
        None => wasmkeep_server::history::list_objects(store, prefix).await,
    }
}

async fn read_with_limit(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    bucket: &str,
    now_ms: u64,
    horizon_ms: u64,
    max: Option<usize>,
) -> anyhow::Result<Report> {
    enum NodeBody {
        Forgotten(u64),
        Heartbeat(Box<NodeInfo>),
        Skip,
    }
    let node_prefix = format!("{}/nodes", prefix.trim_end_matches('/'))
        .trim_start_matches('/')
        .to_owned();
    let read_nodes = async {
        let objects = list_objects(&store, &node_prefix, max).await?;
        futures_util::stream::iter(objects.into_keys().map(|key| {
            let location = StorePath::from(format!("{node_prefix}/{key}"));
            let store = &store;
            async move {
                let body = metadata(store, &location).await?;
                let classified = if let Some(at) = wasmkeep_cluster::node_lease::forgotten(&body) {
                    NodeBody::Forgotten(at)
                } else if let Some(info) = NodeInfo::decode(&body) {
                    NodeBody::Heartbeat(Box::new(info))
                } else {
                    NodeBody::Skip
                };
                Ok::<_, anyhow::Error>((key, classified))
            }
        }))
        .buffer_unordered(STATUS_READS_AT_ONCE)
        .try_collect::<Vec<_>>()
        .await
    };
    let (objects, apps) = tokio::try_join!(read_nodes, read_apps(&store, prefix, bucket, max))?;
    let mut heartbeats = Vec::new();
    let mut unfinished_forgets = Vec::new();
    for (key, body) in objects {
        // Not a node: shown only when its command left it there.
        if let NodeBody::Forgotten(at) = body {
            if now_ms.saturating_sub(at) > FORGET_UNFINISHED_MS
                && wasmkeep_cluster::membership::validate_node_id(&key).is_ok()
            {
                unfinished_forgets.push(key);
            }
            continue;
        }
        if let NodeBody::Heartbeat(info) = body
            && key == info.id
            && wasmkeep_cluster::membership::validate_node_id(&info.id).is_ok()
        {
            heartbeats.push(*info);
        }
    }
    heartbeats.sort_by(|a, b| a.id.cmp(&b.id));
    unfinished_forgets.sort();
    // Each app's upgrade floor, one read per app with registered nodes.
    let floors = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        Arc::clone(&store),
        prefix.to_owned(),
    );
    let mut upgrades: Vec<_> = futures_util::stream::iter(
        wasmkeep_cluster::upgrade::apps_of(&heartbeats)
            .into_iter()
            .map(|app| {
                let floors = &floors;
                let heartbeats = &heartbeats;
                async move {
                    wasmkeep_cluster::upgrade::status_of(
                        floors, &app, heartbeats, now_ms, horizon_ms,
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("reading the upgrade floor of {app}: {e}"))
                }
            }),
    )
    .buffer_unordered(STATUS_READS_AT_ONCE)
    .try_collect()
    .await?;
    upgrades.sort_by(|a, b| a.app.cmp(&b.app));
    let nodes = heartbeats
        .into_iter()
        .map(|info| Node {
            age_ms: now_ms.saturating_sub(info.written_at_ms),
            ahead_ms: info.written_at_ms.saturating_sub(now_ms),
            live: membership::is_live(&info, now_ms, horizon_ms),
            info,
        })
        .collect();
    Ok(Report {
        bucket: bucket.to_owned(),
        read_at_ms: now_ms,
        horizon_ms,
        nodes,
        apps,
        upgrades,
        unfinished_forgets,
        wasmkeep: None,
    })
}

/// App names from delimiter listings, independent of deployment history.
/// The inspector retains its bounded recursive listing contract.
/// Component bodies are never downloaded.
async fn read_apps(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    _bucket: &str,
    max: Option<usize>,
) -> anyhow::Result<Vec<App>> {
    let root = if prefix.is_empty() {
        StorePath::from("apps")
    } else {
        StorePath::from(format!("{prefix}/apps"))
    };
    let mut stamps = std::collections::BTreeMap::new();
    let names: std::collections::BTreeSet<String> = if max.is_some() {
        let objects = list_objects(store, root.as_ref(), max).await?;
        for (key, meta) in &objects {
            if let Some(app) = key.strip_suffix("/current") {
                stamps.insert(app.to_owned(), meta.last_modified.timestamp_millis());
            }
        }
        objects
            .keys()
            .filter_map(|key| {
                let mut parts = key.split('/');
                Some(format!("{}/{}", parts.next()?, parts.next()?))
            })
            .collect()
    } else {
        let tenants = wasmkeep_server::history::list_with_delimiter(store, &root)
            .await?
            .common_prefixes;
        let listings: Vec<_> =
            futures_util::stream::iter(tenants.into_iter().map(|tenant| async move {
                wasmkeep_server::history::list_with_delimiter(store, &tenant).await
            }))
            .buffer_unordered(STATUS_READS_AT_ONCE)
            .try_collect()
            .await?;
        let base = format!("{root}/");
        listings
            .into_iter()
            .flat_map(|listing| {
                listing
                    .common_prefixes
                    .into_iter()
                    .chain(listing.objects.into_iter().map(|object| object.location))
            })
            .filter_map(|app| app.as_ref().strip_prefix(&base).map(str::to_owned))
            .collect()
    };
    let mut apps: Vec<_> = futures_util::stream::iter(names.into_iter().map(|name| {
        let listed_ms = stamps.get(&name).copied();
        let app = name
            .split('/')
            .fold(root.clone(), |path, part| path.join(part));
        async move {
            let current = current(store, &app).await.map_err(|e| e.to_string());
            let certificates = match max {
                None => ordered(store, prefix, &name).await,
                Some(_) => Ok(Vec::new()),
            };
            let manifest = match &current {
                Ok(Some(c)) => manifest(store, &app, &c.version).await.ok(),
                _ => None,
            };
            let front = manifest.as_ref().map(|m| m.front.is_some());
            let manifest_format = manifest.as_ref().map(|m| m.format_number());
            let gated = manifest
                .as_ref()
                .map(|m| m.gated.iter().cloned().collect())
                .unwrap_or_default();
            let pool_totals = manifest
                .as_ref()
                .map(|m| {
                    m.connections
                        .iter()
                        .filter_map(|(binding, c)| {
                            Some(PoolTotal {
                                binding: binding.clone(),
                                total: c.pool_total?,
                                shared: c.classes.len() > 1,
                                front: c.classes.contains(crate::FRONT_SCOPE),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            App {
                name,
                current,
                front,
                manifest_format,
                gated,
                pool_totals,
                certificates,
                listed_ms,
                jobs: manifest
                    .filter(|m| max.is_some() && !m.jobs.is_empty())
                    .map(Arc::new),
            }
        }
    }))
    .buffer_unordered(STATUS_READS_AT_ONCE)
    .collect()
    .await;

    apps.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(apps)
}

impl Report {
    fn live(&self) -> impl Iterator<Item = &Node> {
        self.nodes.iter().filter(|n| n.live)
    }

    /// Actors resident on the live nodes serving `app`, summed over those
    /// that say (payload line 10); `None` if none does.
    fn app_actors(&self, app: &str) -> Option<u64> {
        self.live()
            .filter(|n| n.info.app == app)
            .filter_map(Node::load)
            .map(|l| l.actors)
            .reduce(u64::saturating_add)
    }

    /// Whether `app`'s spread actors are on their homes (ADR 0040, section
    /// 14), from its live nodes' load lines: `balanced` when every one
    /// publishes `misplaced=0`, `rebalancing` while some do not, or
    /// `paused` with the reason a node's pass waits for (a node draining or
    /// not serving, one of the app stopped or gone quiet within the away
    /// bound, two minor versions live). `None` without a live node
    /// publishing the count (a version before it). A node with
    /// rebalancing switched off counts as the others do: its heartbeat
    /// does not say so.
    fn app_rebalance(&self, app: &str) -> Option<(&'static str, Option<String>)> {
        let nodes: Vec<&Node> = self.live().filter(|n| n.info.app == app).collect();
        let counts: Vec<Option<u64>> = nodes
            .iter()
            .map(|n| n.load().and_then(|l| l.misplaced))
            .collect();
        if counts.iter().all(Option::is_none) {
            return None;
        }
        if let Some(n) = nodes
            .iter()
            .find(|n| n.state() != Some(DrainState::Serving))
        {
            let why = match n.state() {
                Some(DrainState::Draining | DrainState::Drained | DrainState::Stuck) => {
                    format!("{} drains", n.info.id)
                }
                _ => format!("{} not serving", n.info.id),
            };
            return Some(("paused", Some(why)));
        }
        // Listed but not live, written within the away bound: the passes
        // wait for it (ADR 0040, section 14, amendment of 2026-11-28).
        let away = u64::try_from(wasmkeep_cluster::rebalance::AWAY.as_millis()).unwrap_or(u64::MAX);
        if let Some(n) = self
            .nodes
            .iter()
            .find(|n| !n.live && n.info.app == app && n.age_ms < away)
        {
            return Some(("paused", Some(format!("{} stopped or silent", n.info.id))));
        }
        let minor = |n: &&Node| wasmkeep_cluster::rebalance::minor(&n.info.version);
        if nodes
            .iter()
            .any(|n| minor(n).is_none() || minor(n) != minor(&nodes[0]))
        {
            return Some(("paused", Some("mixed versions".to_owned())));
        }
        if counts.iter().all(|c| *c == Some(0)) {
            Some(("balanced", None))
        } else {
            Some(("rebalancing", None))
        }
    }

    /// Whether any node is live: `cluster status` fails otherwise.
    pub(crate) fn any_live(&self) -> bool {
        self.live().next().is_some()
    }

    /// The WasmKeep versions live nodes run, each with its nodes.
    fn versions(&self) -> Vec<(&str, Vec<&str>)> {
        let mut out: Vec<(&str, Vec<&str>)> = Vec::new();
        for n in self.live() {
            match out.iter_mut().find(|(v, _)| *v == n.info.version) {
                Some((_, ids)) => ids.push(&n.info.id),
                None => out.push((&n.info.version, vec![&n.info.id])),
            }
        }
        out.sort();
        out
    }

    /// Live nodes with and without a cluster listener.
    fn tls_split(&self) -> (Vec<&str>, Vec<&str>) {
        let (tls, plain): (Vec<&Node>, Vec<&Node>) = self.live().partition(|n| n.tls());
        fn ids(v: Vec<&Node>) -> Vec<&str> {
            v.into_iter().map(|n| n.info.id.as_str()).collect()
        }
        (ids(tls), ids(plain))
    }

    /// For each binding with a pool total of each app (ADR 0055, section
    /// 11): the app, the total, each live node's claim (`None`: it shows
    /// none), their sum, and the live nodes that count for the split.
    fn pool_totals(&self) -> Vec<PoolTotalView<'_>> {
        let mut out = Vec::new();
        for app in &self.apps {
            for total in &app.pool_totals {
                let nodes: Vec<&Node> = self.live().filter(|n| n.info.app == app.name).collect();
                let claims: Vec<(&str, Option<u32>)> = nodes
                    .iter()
                    .map(|n| {
                        (
                            n.info.id.as_str(),
                            n.info.pool_claims.get(&total.binding).copied(),
                        )
                    })
                    .collect();
                let sum = claims.iter().filter_map(|(_, c)| *c).map(u64::from).sum();
                let counting = nodes
                    .iter()
                    .filter(|n| total.front || n.state() != Some(DrainState::Drained))
                    .count();
                out.push((app.name.as_str(), total, claims, sum, counting));
            }
        }
        out
    }

    /// The pool total lines (ADR 0055, section 11): one per binding with a
    /// total.
    fn pool_total_lines(&self) -> Vec<String> {
        self.pool_totals()
            .into_iter()
            .map(|(app, total, claims, sum, _)| {
                let claims: Vec<String> = claims
                    .iter()
                    .map(|(node, c)| {
                        format!(
                            "{node}={}",
                            c.map_or_else(|| "?".to_owned(), |c| c.to_string())
                        )
                    })
                    .collect();
                format!(
                    "pool total of {app} {}: total {}, claims {}, sum {sum}",
                    total.binding,
                    total.total,
                    if claims.is_empty() {
                        "-".to_owned()
                    } else {
                        claims.join(" ")
                    }
                )
            })
            .collect()
    }

    /// The live nodes whose clock is further from the middle of all than the skew (the default
    /// timings) and what it is measured to, each with how far.
    fn clocks_off(&self) -> Vec<(&str, i64)> {
        let skew = wasmkeep_server::LeaseConfig::default_safe().max_skew_ms();
        // Several nodes of a process have one clock.
        let mut said = std::collections::BTreeMap::new();
        for n in self.live() {
            if let Some(ms) = n.info.clock_ms {
                let process = n.info.process.as_deref().unwrap_or(&n.info.id);
                said.entry(process).or_insert((n.info.id.as_str(), ms));
            }
        }
        let mut found = Vec::new();
        for (process, (node, ms)) in &said {
            let others = said.iter().filter(|(p, _)| *p != process);
            let others: Vec<i64> = others.map(|(_, (_, ms))| *ms).collect();
            let off = wasmkeep_cluster::clock_check::off_by(*ms, &others, skew).unwrap_or(0);
            if off.unsigned_abs() > wasmkeep_cluster::clock_check::told_from_ms(skew) {
                found.push((*node, off));
            }
        }
        found
    }

    /// What an operator should look at, one line each.
    pub(crate) fn warnings(&self) -> Vec<String> {
        let mut out = Vec::new();
        // ADR 0055, section 8: a total below what the nodes need leaves
        // the last nodes by id with no share; a live node that shows no
        // claim holds every raise back.
        for (app, total, claims, _, counting) in self.pool_totals() {
            let least = wasmkeep_cluster::pool_total::least(total.shared);
            let nodes = u32::try_from(counting).unwrap_or(u32::MAX);
            if total.total < least.saturating_mul(nodes) {
                out.push(format!(
                    "{app}: {}: total {} below {least} × {counting} nodes: the last nodes by id \
                     have no pool share and answer `no pool share`; raise pool-total",
                    total.binding, total.total
                ));
            }
            let missing: Vec<&str> = claims
                .iter()
                .filter(|(_, c)| c.is_none())
                .map(|(n, _)| *n)
                .collect();
            if !missing.is_empty() {
                out.push(format!(
                    "{app}: {}: {} show no claim: no node raises its claim until they do",
                    total.binding,
                    missing.join(", ")
                ));
            }
        }
        if !self.any_live() {
            out.push(if self.nodes.is_empty() {
                "no node has a heartbeat under this prefix".to_owned()
            } else {
                "no node is live: every heartbeat is older than the horizon".to_owned()
            });
        }
        let (tls, plain) = self.tls_split();
        if !tls.is_empty() && !plain.is_empty() {
            out.push(format!(
                "mixed plain and TLS nodes: {} still plain while {} use the cluster listener; \
                 give every node a cluster listener, then drop --cluster-plaintext accept (ADR 0011)",
                plain.join(", "),
                tls.join(", ")
            ));
        }
        let stuck: Vec<&str> = self
            .live()
            .filter(|n| n.stuck())
            .map(|n| n.info.id.as_str())
            .collect();
        if !stuck.is_empty() {
            out.push(format!(
                "draining but stuck: {} still hold actors and have no node to hand them to; \
                 start or undrain a node that serves the same app (ADR 0014)",
                stuck.join(", ")
            ));
        }
        // ADR 0051: a node that serves nothing of an encrypted app.
        for n in self.live() {
            let Some(sealed) = &n.info.sealed_state else {
                continue;
            };
            let folder = format!("formats/{}/state-keys/", n.info.app);
            let Some(why) = &sealed.refused else {
                if sealed.unread.is_some() {
                    out.push(format!(
                        "{} may not read whether {} is encrypted in the bucket: give its \
                         credentials GET and LIST on {folder}. It serves the app, which was never \
                         encrypted, and cannot be while this node runs",
                        n.info.id, n.info.app
                    ));
                }
                continue;
            };
            if why == wasmkeep_cluster::sealed_state::HALF_WAY {
                out.push(format!(
                    "{} refuses {}: `wasmkeep state seal` was stopped before it had encrypted the \
                     app, and no other node serves it. Run it again, or `wasmkeep state \
                     give-up-sealing`. If it had ended, somebody put an older {folder}current back",
                    n.info.id, n.info.app
                ));
                continue;
            }
            let what = if sealed.unread.is_some() {
                format!("its credentials need GET and LIST on {folder}")
            } else if sealed.lacks.is_empty() {
                format!("its log says what is wrong ({why})")
            } else {
                format!("it lacks secrets key {}", sealed.lacks.join(" or "))
            };
            out.push(format!(
                "{} refuses {}, whose state is encrypted in the bucket: {what}",
                n.info.id, n.info.app
            ));
        }
        for app in self.encrypted().iter().filter(|app| app.stuck > 0) {
            out.push(format!(
                "{}: {} actor(s) whose old history the nodes cannot encrypt again: the log of a \
                 node says why, and `wasmkeep state seal --finish` (or `rotate-key --finish`) \
                 names each with what to do",
                app.name, app.stuck
            ));
        }
        // ADR 0046, amendment of 2026-12-27.
        for n in &self.nodes {
            out.extend(wasmkeep_cli::waiting::older_stores(&n.info));
        }
        out.extend(self.nodes.iter().filter_map(certificate_ends));
        for app in &self.apps {
            match &app.certificates {
                Ok(all) => out.extend(
                    all.iter()
                        .filter_map(|of| self.certificate_fails(&app.name, of)),
                ),
                Err(e) => out.push(format!("{}: its certificates were not read: {e}", app.name)),
            }
        }
        for id in &self.unfinished_forgets {
            out.push(format!(
                "{id}: forget did not finish; run `wasmkeep cluster forget {id}` (no node \
                 starts under that id until then)"
            ));
        }
        // ADR 0016, ADR 0051: a node run with --no-secrets beside others that
        // read the app's secrets. It runs its actors without them now, and
        // could not serve an encrypted app.
        let mut readers: std::collections::BTreeMap<&str, [Vec<&str>; 2]> =
            std::collections::BTreeMap::new();
        for n in self.live() {
            let sides = readers.entry(n.info.app.as_str()).or_default();
            sides[usize::from(n.info.reads_secrets)].push(n.info.id.as_str());
        }
        for (app, [without, with]) in readers {
            if !with.is_empty() && !without.is_empty() {
                out.push(format!(
                    "{app}: {} run with --no-secrets beside {}, which read the app's secrets: an \
                     actor finds them or not by the node it runs on. Give every node of the app \
                     the same --secrets-key. A node without one cannot serve the app once its \
                     state is encrypted (ADR 0051)",
                    without.join(", "),
                    with.join(", ")
                ));
            }
        }
        for (node, off) in self.clocks_off() {
            let how = if off < 0 { "behind" } else { "ahead of" };
            out.push(format!(
                "the clock of {node} is {} {how} the other nodes', more than the lease allows \
                 for. Look at the time service of that machine (`timedatectl`, `chronyc \
                 tracking`) and have it set the clock",
                rough(off.unsigned_abs())
            ));
        }
        // Beyond the skew nodes allow each other (the default timings).
        let skew = wasmkeep_server::LeaseConfig::default_safe().max_skew_ms();
        let ahead: Vec<String> = self
            .live()
            .filter(|n| n.info.lease.is_some() && n.ahead_ms > skew)
            .map(|n| format!("{} ({})", n.info.id, rough(n.ahead_ms)))
            .collect();
        if !ahead.is_empty() {
            out.push(format!(
                "node leases dated ahead of this clock: {}. They never go stale, so no node \
                 fences them and their actors stay held until that date; fix the clock that is \
                 wrong (theirs, or this machine's if it is behind). `wasmkeep cluster fence` \
                 stops such a node, but its fence keeps the date: its actors free 15 s after it \
                 (ADR 0020)",
                ahead.join(", ")
            ));
        }
        // Fenced or released with the date still ahead: not live, and its
        // actors still held until that date plus ttl and grace.
        let lease = wasmkeep_server::LeaseConfig::default_safe();
        let hold = lease.ttl_ms().saturating_add(lease.grace_ms());
        let held: Vec<String> = self
            .nodes
            .iter()
            .filter(|n| {
                matches!(
                    n.info.lease,
                    Some(
                        wasmkeep_cluster::node_lease::NodeState::Fenced
                            | wasmkeep_cluster::node_lease::NodeState::Released
                    )
                ) && n.ahead_ms > skew
            })
            .map(|n| {
                format!(
                    "{} (free in {})",
                    n.info.id,
                    rough(n.ahead_ms.saturating_add(hold))
                )
            })
            .collect();
        if !held.is_empty() {
            out.push(format!(
                "fenced or released nodes dated ahead of this clock: {}. Their actors stay held \
                 until that date plus 15 s; fix the clock that is wrong",
                held.join(", ")
            ));
        }
        // ADR 0043, section 5: what the skew check refuses, and a live
        // node below an app's floor.
        for upgrade in &self.upgrades {
            if upgrade.state.exit_code() == 1 {
                out.push(format!("upgrade of {}", upgrade.line()));
            }
        }
        // And what this `wasmkeep` itself does not run beside: it reads
        // and goes on, as `cluster upgrade status` does.
        if let Some(this) = self.wasmkeep {
            out.extend(
                self.upgrades
                    .iter()
                    .filter_map(|u| crate::upgrade_cmd::reader_warning(u, this)),
            );
        }
        let versions = self.versions();
        if versions.len() > 1 {
            let list: Vec<String> = versions
                .iter()
                .map(|(v, ids)| format!("{v} on {}", ids.join(", ")))
                .collect();
            out.push(format!(
                "live nodes run different WasmKeep versions ({}): upgrade every node before you enable or deploy what needs a new capability word",
                list.join("; ")
            ));
        }
        out
    }

    /// The live node ids whose heartbeats name process `process`.
    pub(crate) fn process_nodes(&self, process: &str) -> Vec<String> {
        let mut ids: Vec<String> = self
            .nodes
            .iter()
            .filter(|n| n.live && n.info.process.as_deref() == Some(process))
            .map(|n| n.info.id.clone())
            .collect();
        ids.sort();
        ids
    }

    /// Each process the live heartbeats name, with its node ids, sorted.
    fn processes(&self) -> Vec<(String, Vec<String>)> {
        let mut names: Vec<String> = self
            .nodes
            .iter()
            .filter(|n| n.live)
            .filter_map(|n| n.info.process.clone())
            .collect();
        names.sort();
        names.dedup();
        names
            .into_iter()
            .map(|p| {
                let nodes = self.process_nodes(&p);
                (p, nodes)
            })
            .collect()
    }

    fn certificate_row(&self, app: &str, of: &Ordered) -> [String; 5] {
        let day = |at: Option<u64>| at.map_or_else(|| "-".to_owned(), date);
        let order = of.order.as_ref().ok();
        let now = match order.map(|o| (o.claim.as_ref(), o.why.as_ref())) {
            None => "not read".to_owned(),
            Some((Some(claim), _)) => format!("{} orders it", claim.node),
            Some((None, None)) => "well".to_owned(),
            Some((None, Some(_))) => match of.next_ms() {
                Some(at) => format!("failed, tried again after {}", date(at)),
                None => "cannot be ordered".to_owned(),
            },
        };
        [
            of.host.clone(),
            app.to_owned(),
            day(of.ends_ms()),
            day(order.and_then(|o| o.attempted_ms)),
            now,
        ]
    }

    /// What to say of a hostname whose certificate is not ordered.
    fn certificate_fails(&self, app: &str, of: &Ordered) -> Option<String> {
        let host = &of.host;
        if let Err(e) = &of.order {
            return Some(format!(
                "{app}: how the certificate of {host} stands was not read: {e}"
            ));
        }
        let why = of.failing(self.read_at_ms)?;
        let has = match of.ends_ms() {
            None => "has none yet".to_owned(),
            Some(ends) if ends <= self.read_at_ms => "has ended: clients refuse it".to_owned(),
            Some(ends) => format!("is good until {}", date(ends)),
        };
        let next = match of.next_ms().filter(|at| *at > self.read_at_ms) {
            Some(at) => format!("The nodes try again after {}", date(at)),
            None => "The nodes try again".to_owned(),
        };
        Some(format!(
            "{app}: no new certificate for {host}, which {has}: {why}. {next}; once it is mended, \
             `wasmkeep certificate retry --app {app} --host {host}` has them try at once"
        ))
    }

    pub(crate) fn to_json(&self) -> Value {
        let (tls, plain) = self.tls_split();
        let nodes: Vec<Value> = self
            .nodes
            .iter()
            .map(|n| {
                json!({
                    "id": n.info.id,
                    "ahead_ms": n.ahead_ms,
                    "live": n.live,
                    "age_ms": n.age_ms,
                    "written_at_ms": n.info.written_at_ms,
                    // How far its clock is ahead of the bucket's, as it says; null from a
                    // version that does not, or until it was measured.
                    "clock_ms": n.info.clock_ms,
                    "version": n.info.version,
                    "app": n.info.app,
                    "address": n.info.address,
                    "cluster_address": n.info.cluster_address,
                    "tls_pins": n.info.tls_pins.iter().map(membership::pin_hex).collect::<Vec<_>>(),
                    "tls": n.tls(),
                    // Line 11's capability words, in the order a node
                    // writes them.
                    "words": n.info.capabilities().collect::<Vec<_>>(),
                    // ADR 0046: the witness stores it set aside as older
                    // copies of its disk, by id.
                    "witness_older": n.info.witness_says.older.iter()
                        .map(|id| wasmkeep_cluster::witness::beat::hex(*id)).collect::<Vec<_>>(),
                    // When the first certificate of its HTTPS port ends; null
                    // without that port.
                    "https_ends_at": n.info.https_ends,
                    // Line 9, while live; null otherwise, or from a
                    // version without it.
                    "state": n.state().map(DrainState::as_str),
                    // ADR 0020: live, released or fenced; null for a
                    // heartbeat in an older format.
                    "lease": n.info.lease.map(NodeState::as_str),
                    // Payload line 10, while live; null otherwise, from a
                    // version without it, or (events) before a minute.
                    "actors": n.load().map(|l| l.actors),
                    "sockets": n.load().map(|l| l.sockets),
                    "events_per_min": n.load().and_then(|l| l.events_per_min),
                    "front_per_min": n.load().and_then(|l| l.front_per_min),
                    // ADR 0041: its app's rooms, and its resident fill in
                    // thousandths; null from a version without them.
                    "actor_room": n.load().and_then(|l| l.actor_room),
                    "socket_room": n.load().and_then(|l| l.socket_room),
                    "fill": resident_fill(n.load()),
                    // ADR 0040, section 14: its spread actors away from
                    // their home; null from a version without it.
                    "misplaced": n.load().and_then(|l| l.misplaced),
                    // ADR 0038: the process the node id runs in.
                    "process": n.info.process,
                    // ADR 0051: what it says of an app whose state is
                    // encrypted, ids and numbers; null from a node that says
                    // nothing of it.
                    "sealed_state": n.info.sealed_state.as_ref().map(|s| json!({
                        "secrets_keys": s.secrets,
                        "data_keys": s.keys,
                        "seen": s.seen.as_ref().map(|seen| json!({
                            "data_key": seen.number,
                            "oldest_accepted": seen.oldest,
                            "use": seen.used,
                        })),
                        "refused": s.refused,
                        "unread": s.unread,
                        "lacks_secrets_key": s.lacks,
                        "seals_under": s.seals,
                    })),
                })
            })
            .collect();
        let encrypted = self.encrypted();
        let apps: Vec<Value> = self
            .apps
            .iter()
            .map(|a| {
                let actors = self.app_actors(&a.name);
                let rebalance = self.app_rebalance(&a.name);
                let mut app = match &a.current {
                    Ok(Some(c)) => {
                        json!({"app": a.name, "version": c.version, "seq": c.seq, "actors": actors, "front": a.front, "manifest_format": a.manifest_format})
                    }
                    Ok(None) => {
                        json!({"app": a.name, "version": null, "seq": null, "actors": actors, "front": null, "manifest_format": null})
                    }
                    Err(e) => {
                        json!({"app": a.name, "version": null, "seq": null, "actors": actors, "front": null, "manifest_format": null, "error": e})
                    }
                };
                if let Ok(Some(c)) = &a.current && let Some(t) = &c.trial {
                    app["trial"] = json!(format!("trial of {}", t.run));
                    app["trial_started_ms"] = json!(t.started_ms);
                }
                // Only of a version that has one (ADR 0067).
                if !a.gated.is_empty() {
                    app["gated"] = json!(a.gated);
                }
                // ADR 0040, section 14: `balanced`, `rebalancing` or
                // `paused` (with why); null without a node publishing it.
                app["rebalance"] = json!(rebalance.as_ref().map(|(w, _)| *w));
                app["rebalance_paused"] = json!(rebalance.and_then(|(_, why)| why));
                // ADR 0055, section 11: each binding with a total, each
                // live node's claim (null: none shown) and their sum.
                app["pool_totals"] = json!(
                    self.pool_totals()
                        .into_iter()
                        .filter(|(name, ..)| *name == a.name)
                        .map(|(_, total, claims, sum, _)| {
                            let claims: serde_json::Map<String, Value> = claims
                                .into_iter()
                                .map(|(n, c)| (n.to_owned(), json!(c)))
                                .collect();
                            json!({"binding": total.binding, "total": total.total, "claims": claims, "sum": sum})
                        })
                        .collect::<Vec<_>>()
                );
                // Only of an app that has some ordered.
                if let Some(all) = a.certificates.as_ref().ok().filter(|all| !all.is_empty()) {
                    app["certificates"] = all.iter().map(Ordered::to_json).collect();
                }
                // ADR 0051: only of an app that is encrypted.
                if let Some(encrypted) = encrypted.iter().find(|e| e.name == a.name) {
                    app["encrypted"] = encrypted.to_json();
                }
                app
            })
            .collect();
        let versions: Vec<&str> = self.versions().into_iter().map(|(v, _)| v).collect();
        json!({
            "bucket": self.bucket,
            "read_at_ms": self.read_at_ms,
            "horizon_ms": self.horizon_ms,
            "nodes": nodes,
            "processes": self
                .processes()
                .into_iter()
                .map(|(p, nodes)| json!({"process": p, "nodes": nodes}))
                .collect::<Vec<_>>(),
            "apps": apps,
            "summary": {
                "nodes": self.nodes.len(),
                "live": self.live().count(),
                "live_tls": tls.len(),
                "live_plain": plain.len(),
                "mixed_tls": !tls.is_empty() && !plain.is_empty(),
                "versions": versions,
                "mixed_versions": versions.len() > 1,
                "finalize_pending": self
                    .upgrades
                    .iter()
                    .filter(|u| u.state == wasmkeep_cluster::upgrade::State::FinalizePending)
                    .map(|u| u.app.as_str())
                    .collect::<Vec<_>>(),
            },
            // ADR 0043: each app's upgrade floor and the state of its
            // upgrade, as `cluster upgrade status --json` lists them.
            "upgrade": self
                .upgrades
                .iter()
                .map(crate::upgrade_cmd::app_json)
                .collect::<Vec<_>>(),
            "warnings": self.warnings(),
        })
    }

    pub(crate) fn to_text(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "Cluster {} (live: heartbeat within {})\n",
            self.bucket,
            age(self.horizon_ms)
        );
        if self.nodes.is_empty() {
            out.push_str("No nodes.\n");
        } else {
            let rows: Vec<[String; 16]> = self
                .nodes
                .iter()
                .map(|n| {
                    [
                        n.info.id.clone(),
                        match (n.live, n.info.lease) {
                            (false, None) => "no".to_owned(),
                            (true, _) => "yes".to_owned(),
                            // Not live whatever its age (ADR 0020).
                            (false, Some(s @ (NodeState::Fenced | NodeState::Released))) => {
                                format!("no ({})", s.as_str())
                            }
                            (false, Some(NodeState::Live)) => "no".to_owned(),
                        },
                        age(n.age_ms),
                        n.state().map_or("-", DrainState::as_str).to_owned(),
                        count(n.load().map(|l| l.actors)),
                        count(n.load().map(|l| l.sockets)),
                        count(n.load().and_then(|l| l.events_per_min)),
                        count(n.load().and_then(|l| l.front_per_min)),
                        resident_fill(n.load())
                            .map_or_else(|| "-".to_owned(), |f| format!("{}.{}%", f / 10, f % 10)),
                        count(n.load().and_then(|l| l.misplaced)),
                        n.info.version.clone(),
                        or_dash(&n.info.app),
                        n.info.address.clone(),
                        or_dash(n.info.cluster_address.as_deref().unwrap_or_default()),
                        match (n.info.cluster_address.is_some(), n.info.tls_pins.len()) {
                            (false, 0) => "plain".to_owned(),
                            // An address whose pins line was malformed.
                            (true, 0) => "no pin".to_owned(),
                            (true, 1) => "pinned".to_owned(),
                            (true, k) => format!("pinned ({k})"),
                            (false, _) => "no address".to_owned(),
                        },
                        or_dash(&n.info.capabilities().collect::<Vec<_>>().join(" ")),
                    ]
                })
                .collect();
            table(
                &mut out,
                [
                    "NODE",
                    "LIVE",
                    "AGE",
                    "STATE",
                    "ACTORS",
                    "SOCKETS",
                    "EV/MIN",
                    "FRONT/MIN",
                    "FILL",
                    "AWAY",
                    "VERSION",
                    "APP",
                    "ADDRESS",
                    "CLUSTER ADDRESS",
                    "TLS",
                    "WORDS",
                ],
                &rows,
            );
        }
        let clocks: Vec<String> = self
            .live()
            .map(|n| match n.info.clock_ms {
                Some(ms) => format!("{} {:+.1} s", n.info.id, ms as f64 / 1_000.0),
                // An older version, a bucket whose answers have no date, or just started.
                None => format!("{} unknown", n.info.id),
            })
            .collect();
        if !clocks.is_empty() {
            let _ = writeln!(out, "clocks, against the bucket's: {}", clocks.join(", "));
        }
        // Node ids of one process (ADR 0038): grouped by the process their
        // heartbeats name.
        let processes = self.processes();
        if !processes.is_empty() {
            out.push('\n');
            let rows: Vec<[String; 2]> = processes
                .into_iter()
                .map(|(p, nodes)| [p, nodes.join(", ")])
                .collect();
            table(&mut out, ["PROCESS", "LIVE NODE IDS"], &rows);
        }
        // What the nodes of encrypted apps hold (ADR 0051).
        let rows: Vec<[String; 6]> = self
            .nodes
            .iter()
            .filter(|n| n.live)
            .filter_map(|n| Some((n, n.info.sealed_state.as_ref()?)))
            .map(|(n, s)| {
                let numbers: Vec<String> = s.keys.iter().map(u64::to_string).collect();
                [
                    n.info.id.clone(),
                    or_dash(&n.info.app),
                    or_dash(&s.secrets.join(" ")),
                    or_dash(&numbers.join(" ")),
                    s.seen.as_ref().map_or_else(
                        || "-".to_owned(),
                        |seen| {
                            format!("{}, key {}, oldest {}", seen.used, seen.number, seen.oldest)
                        },
                    ),
                    s.refused.as_deref().map_or_else(
                        || {
                            let unread = s.unread.as_ref();
                            unread.map_or_else(
                                || "yes".to_owned(),
                                |why| format!("yes, but may not read its keys ({why})"),
                            )
                        },
                        |why| {
                            let lacks = if s.lacks.is_empty() {
                                String::new()
                            } else {
                                format!(", lacks secrets key {}", s.lacks.join(" or "))
                            };
                            format!("no ({why}{lacks})")
                        },
                    ),
                ]
            })
            .collect();
        if !rows.is_empty() {
            out.push('\n');
            let head = [
                "NODE",
                "ENCRYPTED STATE OF",
                "SECRETS KEYS",
                "DATA KEYS",
                "SEEN",
                "SERVED",
            ];
            table(&mut out, head, &rows);
        }
        let encrypted = self.encrypted();
        if !encrypted.is_empty() {
            out.push('\n');
            let rows: Vec<[String; 5]> = encrypted
                .iter()
                .map(|app| {
                    let drawn = app.drawn.filter(|ms| *ms > 0 && *ms <= self.read_at_ms);
                    [
                        app.name.clone(),
                        app.stage.to_owned(),
                        app.number.to_string(),
                        drawn.map_or_else(|| "-".into(), |ms| age(self.read_at_ms - ms)),
                        app.old.clone(),
                    ]
                })
                .collect();
            let head = ["ENCRYPTED APP", "NOW", "DATA KEY", "AGE", "OLD HISTORY"];
            table(&mut out, head, &rows);
        }
        let rows: Vec<[String; 5]> = self
            .apps
            .iter()
            .flat_map(|app| {
                let all = app.certificates.as_deref().unwrap_or_default();
                all.iter().map(|of| self.certificate_row(&app.name, of))
            })
            .collect();
        if !rows.is_empty() {
            out.push('\n');
            let head = ["AUTOMATIC CERTIFICATE", "APP", "ENDS", "LAST TRY", "NOW"];
            table(&mut out, head, &rows);
        }
        out.push('\n');
        if self.apps.is_empty() {
            out.push_str("No deployed apps.\n");
        } else {
            let rows: Vec<[String; 7]> = self
                .apps
                .iter()
                .map(|a| {
                    let [version, seq] = match &a.current {
                        Ok(Some(c)) => [
                            c.trial.as_ref().map_or_else(
                                || c.version.clone(),
                                |t| format!("{} (trial of {})", c.version, t.run),
                            ),
                            c.seq.to_string(),
                        ],
                        Ok(None) => ["(none)".into(), "-".into()],
                        Err(e) => [format!("({e})"), "-".into()],
                    };
                    [
                        a.name.clone(),
                        version,
                        seq,
                        count(self.app_actors(&a.name)),
                        match a.front {
                            Some(true) => "yes".to_owned(),
                            Some(false) => "no".to_owned(),
                            None => "-".to_owned(),
                        },
                        a.manifest_format
                            .map_or_else(|| "-".to_owned(), |f| f.to_string()),
                        match self.app_rebalance(&a.name) {
                            Some((word, Some(why))) => format!("{word} ({why})"),
                            Some((word, None)) => word.to_owned(),
                            None => "-".to_owned(),
                        },
                    ]
                })
                .collect();
            table(
                &mut out,
                [
                    "APP",
                    "DEPLOYED VERSION",
                    "SEQ",
                    "ACTORS",
                    "FRONT",
                    "FORMAT",
                    "REBALANCE",
                ],
                &rows,
            );
        }
        let (tls, plain) = self.tls_split();
        let versions: Vec<&str> = self.versions().into_iter().map(|(v, _)| v).collect();
        let _ = writeln!(
            out,
            "\n{} of {} nodes live; TLS: {} with a cluster listener, {} plain; version{}: {}",
            self.live().count(),
            self.nodes.len(),
            tls.len(),
            plain.len(),
            if versions.len() == 1 { "" } else { "s" },
            if versions.is_empty() {
                "-".to_owned()
            } else {
                versions.join(", ")
            }
        );
        // One line per app: its upgrade floor and the state of its
        // upgrade (ADR 0043). What needs attention is a warning below.
        for upgrade in self.upgrades.iter().filter(|u| u.state.exit_code() != 1) {
            let _ = writeln!(out, "upgrade of {}", upgrade.line());
        }
        for line in self.pool_total_lines() {
            let _ = writeln!(out, "{line}");
        }
        for w in self.warnings() {
            let _ = writeln!(out, "warning: {w}");
        }
        out
    }
}

/// How one encrypted app stands, by what its live nodes say (ADR 0051).
struct Encrypted {
    name: String,
    /// `converting`, `encrypted only`, `rotating`.
    stage: &'static str,
    number: u64,
    /// When that data key was drawn, if a node opened it.
    drawn: Option<u64>,
    /// What there is still to do, in words.
    old: String,
    /// Actors that the nodes know of and have not done yet, and those they cannot do.
    left: u64,
    stuck: u64,
    /// `--finish` would find nothing in its way, as far as the nodes know.
    can_finish: bool,
}

impl Report {
    /// The apps that a live node says are encrypted, by name.
    fn encrypted(&self) -> Vec<Encrypted> {
        let mut apps: std::collections::BTreeMap<&str, Vec<(&str, &SealedState)>> =
            std::collections::BTreeMap::new();
        for node in self.live() {
            if let Some(said) = &node.info.sealed_state {
                let nodes = apps.entry(node.info.app.as_str()).or_default();
                nodes.push((node.info.id.as_str(), said));
            }
        }
        apps.iter()
            .filter_map(|(app, nodes)| Encrypted::of(app, nodes))
            .collect()
    }
}

impl Encrypted {
    fn of(app: &str, nodes: &[(&str, &SealedState)]) -> Option<Self> {
        let lines = nodes.iter().filter_map(|(_, said)| {
            Some((
                sealed_state::Current::seen(said.seen.as_ref()?)?,
                said.drawn,
            ))
        });
        // Each field only goes up, so the furthest node has the line as it is.
        let further = |a: (sealed_state::Current, _), b: (sealed_state::Current, _)| {
            if a.0.is_behind(&b.0) { b } else { a }
        };
        let (line, drawn) = lines.reduce(further)?;
        let stage = match (line.used, line.oldest == line.number) {
            (Use::Unused, _) => return None,
            (Use::Sealed, true) => "converting",
            (Use::Sealed, false) => "converting, rotating",
            (Use::SealedOnly, true) => "encrypted only",
            (Use::SealedOnly, false) => "rotating",
        };
        let sum = |of: fn(&SealedState) -> Option<u64>| -> u64 {
            nodes.iter().filter_map(|(_, said)| of(said)).sum()
        };
        let (left, stuck) = (sum(|said| said.left), sum(|said| said.stuck));
        let behind = nodes
            .iter()
            .filter(|(_, said)| said.seals.is_none_or(|seals| seals < line.number));
        let behind: Vec<&str> = behind.map(|(node, _)| *node).collect();
        let is = |pass| nodes.iter().any(|(_, said)| said.pass == Some(pass));
        let done = stage == "encrypted only";
        let clean = is(Pass::Clean) && !is(Pass::Waits) && left + stuck == 0;
        let old = if done {
            "none".to_owned()
        } else if !behind.is_empty() {
            format!(
                "waits: {} not under data key {}",
                behind.join(", "),
                line.number
            )
        } else if clean {
            "none found: `--finish` can run".to_owned()
        } else if nodes.iter().all(|(_, said)| said.pass == Some(Pass::Off)) {
            "nobody works on it (--no-resealing)".to_owned()
        } else if !is(Pass::Runs) && !is(Pass::Clean) {
            "not begun: waits for what nodes may still send".to_owned()
        } else if stuck > 0 {
            format!("{left} actor(s) known to be left, {stuck} stuck")
        } else if left > 0 {
            format!("{left} actor(s) known to be left")
        } else {
            "none known to be left; the nodes look once more".to_owned()
        };
        Some(Self {
            name: app.to_owned(),
            stage,
            number: line.number,
            drawn,
            old,
            left,
            stuck,
            can_finish: !done && clean && behind.is_empty(),
        })
    }

    fn to_json(&self) -> Value {
        json!({
            "stage": self.stage,
            "data_key": self.number,
            "data_key_drawn_ms": self.drawn.filter(|ms| *ms > 0),
            "actors_left": self.left,
            "actors_stuck": self.stuck,
            "finish_can_run": self.can_finish,
        })
    }
}

/// A count, or `-` when unknown.
/// A node's resident fill in thousandths (ADR 0041, section 2), from its
/// load line's rooms; `None` without them.
fn resident_fill(load: Option<membership::Load>) -> Option<u64> {
    let load = load?;
    Some(wasmkeep_cluster::placement::fill(
        load.actors,
        load.actor_room?,
    ))
}

fn count(n: Option<u64>) -> String {
    n.map_or_else(|| "-".to_owned(), |n| n.to_string())
}

fn or_dash(s: &str) -> String {
    if s.is_empty() {
        "-".into()
    } else {
        s.to_owned()
    }
}

/// `850ms`, `4.2s`, `12m`, `3h`, `5d`.
pub(crate) fn age(ms: u64) -> String {
    match ms {
        0..1_000 => format!("{ms}ms"),
        1_000..60_000 => format!("{:.1}s", ms as f64 / 1_000.0),
        60_000..3_600_000 => format!("{}m", ms / 60_000),
        3_600_000..172_800_000 => format!("{}h", ms / 3_600_000),
        _ => format!("{}d", ms / 86_400_000),
    }
}

/// A moment, to the minute: `2027-03-01 12:00 UTC`.
pub(crate) fn date(ms: u64) -> String {
    let at = i64::try_from(ms).ok();
    let at = at.and_then(chrono::DateTime::from_timestamp_millis);
    at.map_or_else(
        || "a time that is no date".to_owned(),
        |at| at.format("%Y-%m-%d %H:%M UTC").to_string(),
    )
}

/// Left-aligned columns, two spaces apart.
pub(crate) fn table<const N: usize>(out: &mut String, header: [&str; N], rows: &[[String; N]]) {
    let mut width = header.map(str::len);
    for row in rows {
        for (w, cell) in width.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let mut line = |cells: [&str; N]| {
        let mut s = String::new();
        for (i, (cell, w)) in cells.iter().zip(width).enumerate() {
            if i + 1 == N {
                s.push_str(cell);
            } else {
                let _ = write!(s, "{cell:<w$}  ");
            }
        }
        out.push_str(s.trim_end());
        out.push('\n');
    };
    line(header);
    for row in rows {
        line(std::array::from_fn(|i| row[i].as_str()));
    }
}

/// What to say of a live node whose certificate for HTTPS ends within 14 days, or has: as of
/// the node's own last heartbeat.
fn certificate_ends(n: &Node) -> Option<String> {
    let left = i128::from(n.info.https_ends?) - i128::from(n.info.written_at_ms / 1_000);
    if !n.live || left >= 14 * 86_400 {
        return None;
    }
    let when = if left <= 0 {
        "has ended: clients refuse it".to_owned()
    } else {
        format!("ends in {} days", left / 86_400)
    };
    Some(format!(
        "{}: a certificate of its HTTPS port {when}. One from a file: renew it, and the node \
         takes it within 15 seconds, or its log says why not. One that the nodes order: what \
         is said of its hostname here tells why it is not renewed",
        n.info.id
    ))
}

/// A duration for a warning: whole hours, minutes or seconds.
fn rough(ms: u64) -> String {
    match ms {
        3_600_000.. => format!("{} h", ms / 3_600_000),
        60_000.. => format!("{} min", ms / 60_000),
        _ => format!("{} s", ms / 1_000),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)] // test code

    use std::sync::atomic::{AtomicU64, Ordering};

    use object_store::PutPayload;
    use object_store::memory::InMemory;
    use wasmkeep_cluster::lease::Clock;
    use wasmkeep_cluster::membership::Membership;

    use super::*;

    const HORIZON: u64 = 10_000;
    const NOW: u64 = 1_000_000;
    /// How far past the bucket's clock `cluster forget` is run: every wait is over.
    const AHEAD: u64 = 3_600_000;

    struct At(Arc<AtomicU64>);
    impl Clock for At {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }

        fn steady_ms(&self) -> u64 {
            self.now_ms()
        }
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(f)
    }

    /// Writes node `id`'s heartbeat as of `at_ms`, with a cluster listener
    /// when `tls`.
    async fn beat(store: &Arc<dyn ObjectStore>, id: &str, at_ms: u64, tls: bool, app: &str) {
        beat_with(store, id, at_ms, tls, app, None).await;
    }

    /// [`beat`], saying `load` on payload line 10 when given.
    async fn beat_with(
        store: &Arc<dyn ObjectStore>,
        id: &str,
        at_ms: u64,
        tls: bool,
        app: &str,
        load: Option<membership::Load>,
    ) {
        let bucket = ObjectStoreBucket::new(Arc::clone(store), "demo");
        let m = Membership::new(
            bucket,
            At(Arc::new(AtomicU64::new(at_ms))),
            id,
            format!("http://{id}:8080"),
            9_000,
            1_000,
        )
        .unwrap()
        .with_app(app)
        .with_place(true);
        m.set_witness_enabled(true);
        let m = if tls {
            m.with_cluster_tls(format!("https://{id}:7443"), vec![[0xab; 32]])
        } else {
            m
        };
        if let Some(load) = load {
            m.set_load(load);
        }
        // As a node writes it: its node lease, format 3 (ADR 0020).
        let body = wasmkeep_cluster::node_lease::NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(format!("i-{id}")),
            written_at_ms: at_ms,
        }
        .encode_with(&m.lease_payload());
        store
            .put(
                &StorePath::from(format!("demo/nodes/{id}")),
                PutPayload::from(body),
            )
            .await
            .unwrap();
    }

    /// Node `id`'s heartbeat for `acme/shop` as of [`NOW`], with a claim
    /// for `main` when given (ADR 0055).
    async fn beat_claiming(store: &Arc<dyn ObjectStore>, id: &str, claim: Option<u32>) {
        let bucket = ObjectStoreBucket::new(Arc::clone(store), "demo");
        let m = Membership::new(
            bucket,
            At(Arc::new(AtomicU64::new(NOW))),
            id,
            format!("http://{id}:8080"),
            9_000,
            1_000,
        )
        .unwrap()
        .with_app("acme/shop");
        if let Some(claim) = claim {
            m.set_pool_claims(std::collections::BTreeMap::from([(
                "main".to_owned(),
                claim,
            )]));
        }
        let body = wasmkeep_cluster::node_lease::NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(format!("i-{id}")),
            written_at_ms: NOW,
        }
        .encode_with(&m.lease_payload());
        store
            .put(
                &StorePath::from(format!("demo/nodes/{id}")),
                PutPayload::from(body),
            )
            .await
            .unwrap();
    }

    /// A certificate of a live node that ends soon, or has, is told with what to do.
    /// The object that gives the date is slow to write, or to remove.
    #[test]
    fn a_slow_clock_read_makes_no_stopped_node_live() {
        let read = std::time::Instant::now();
        let asked = read
            .checked_sub(std::time::Duration::from_secs(20))
            .unwrap();
        let clock = BucketClock {
            at_ms: 1_000,
            asked,
            read,
        };
        assert!(clock.now_ms() < 11_000, "{}", clock.now_ms());
        assert!(clock.latest_ms() >= 21_000, "{}", clock.latest_ms());
    }

    #[test]
    fn a_certificate_that_ends_is_shown() {
        let day = 86_400;
        let now = NOW / 1_000;
        for (ends, says) in [
            (Some(now + 14 * day), None),
            (Some(now + 14 * day - 1), Some("ends in 13 days")),
            (Some(now), Some("has ended")),
            (Some(now - 1), Some("has ended")),
            (None, None),
        ] {
            let m = Membership::new(
                ObjectStoreBucket::new(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>, "demo"),
                At(Arc::new(AtomicU64::new(NOW))),
                "b",
                "http://b:8080",
                9_000,
                1_000,
            )
            .unwrap()
            .with_app("acme/shop");
            let lease = wasmkeep_cluster::node_lease::NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("i-b".into()),
                written_at_ms: NOW,
            };
            let known = NodeInfo::decode(&lease.encode_with(&m.lease_payload()));
            let info = NodeInfo {
                https_ends: ends,
                ..known.unwrap()
            };
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            block_on(async {
                let at = StorePath::from("demo/nodes/b");
                let body = lease.encode_with(&info.payload());
                store.put(&at, PutPayload::from(body)).await.unwrap();
            });
            let r = report(store);
            let said = r.warnings().join("\n");
            match says {
                Some(says) => assert!(said.contains(says), "{said}"),
                None => assert!(!said.contains("certificate"), "{said}"),
            }
            assert_eq!(r.to_json()["nodes"][0]["https_ends_at"], json!(ends));
        }
    }

    /// Each hostname whose certificate the nodes order: when it ends, the last try, and why
    /// that failed, with what to do. Not a word for an app without any.
    #[test]
    fn certificates_that_nodes_order_are_shown() {
        use wasmkeep_server::https::bucket::Claim;
        let day = 86_400_000;
        let now = NOW + 100 * day;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let of = |app: &str| CertificateStore::new(Arc::clone(&store), "demo", "acme", app, vec![]);
        let failed = Order {
            failures: 4,
            not_before_ms: now + day / 2,
            why: Some("port 80 answered 404".into()),
            attempted_ms: Some(now - day / 2),
            ..Order::default()
        };
        let good = Order {
            attempted_ms: Some(now - 60 * day),
            serves: Some((3, now + 30 * day)),
            ..Order::default()
        };
        let all = [
            ("shop", "good.test", good.clone()),
            ("shop", "new.test", failed.clone()),
            // Of a hostname that the app has no more: nobody tries.
            (
                "shop",
                "gone.test",
                Order {
                    attempted_ms: Some(now - 9 * day),
                    ..failed.clone()
                },
            ),
            (
                "shop",
                "busy.test",
                Order {
                    claim: Some(Claim {
                        node: "node-2".into(),
                        id: "1".into(),
                        at_ms: now,
                    }),
                    attempted_ms: Some(now),
                    ..Order::default()
                },
            ),
            // Not one attempt: what is there does not open.
            (
                "other",
                "lost.test",
                Order {
                    why: Some("sealed with key 1".into()),
                    serves: Some((1, now - day)),
                    ..Order::default()
                },
            ),
        ];
        block_on(async {
            put(&store, "demo/apps/acme/plain/current", "junk").await;
            for (app, host, order) in &all {
                of(app)
                    .write_order(host, order, None)
                    .await
                    .unwrap()
                    .unwrap();
            }
            put(
                &store,
                "demo/apps/acme/other/tls/odd.test/order",
                "of later\n",
            )
            .await;
        });
        let mut r = report(Arc::clone(&store));
        r.read_at_ms = now;
        let said = r.warnings();
        let about = |host: &str| -> Vec<_> { said.iter().filter(|w| w.contains(host)).collect() };
        for quiet in ["good.test", "gone.test", "busy.test"] {
            assert_eq!(about(quiet), Vec::<&String>::new());
        }
        for (host, parts) in [
            (
                "new.test",
                vec![
                    "has none yet",
                    "port 80 answered 404",
                    "try again after",
                    "certificate retry --app acme/shop --host new.test",
                ],
            ),
            ("lost.test", vec!["has ended", "sealed with key 1"]),
            ("odd.test", vec!["was not read"]),
        ] {
            let said = about(host);
            assert_eq!(said.len(), 1, "{host}");
            for part in parts {
                assert!(said[0].contains(part), "{part}: {}", said[0]);
            }
        }
        let text = r.to_text();
        for line in [
            "good.test".to_owned(),
            date(now + 30 * day),
            "node-2 orders it".to_owned(),
            format!("failed, tried again after {}", date(now + day / 2)),
            "cannot be ordered".to_owned(),
        ] {
            assert!(text.contains(&line), "{line}: {text}");
        }
        let json = r.to_json();
        let apps = json["apps"].as_array().unwrap();
        let app = |name: &str| apps.iter().find(|a| a["app"] == name).unwrap();
        assert!(app("acme/plain").get("certificates").is_none());
        let of_new = &app("acme/shop")["certificates"][3];
        assert_eq!(of_new["hostname"], "new.test");
        assert_eq!(of_new["ends_at_ms"], Value::Null);
        assert_eq!(of_new["next_try_ms"], now + day / 2);
        assert_eq!(of_new["why"], "port 80 answered 404");
    }

    /// ADR 0046: a node that set its witness store aside as an older copy says so
    /// until the folder is gone, and an actor that waits for that store is told
    /// why the node does not answer for it.
    #[test]
    fn an_older_witness_store_is_shown_with_what_to_do() {
        use wasmkeep_cli::waiting::Heard;
        use wasmkeep_cluster::witness::{StoreId, beat};
        let body = |older: Vec<StoreId>| {
            let m = Membership::new(
                ObjectStoreBucket::new(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>, "demo"),
                At(Arc::new(AtomicU64::new(NOW))),
                "b",
                "http://b:8080",
                9_000,
                1_000,
            )
            .unwrap()
            .with_app("acme/shop");
            m.set_witness_source(Box::new(move || {
                let says = beat::Says {
                    beat: Some(beat::Mark { number: 3, run: 1 }),
                    older: older.clone(),
                    ..beat::Says::default()
                };
                (Some(StoreId([2; 16])), says)
            }));
            wasmkeep_cluster::node_lease::NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("i-b".into()),
                written_at_ms: NOW,
            }
            .encode_with(&m.lease_payload())
        };
        let id = StoreId([0xab; 16]);
        let node = wasmkeep_cluster::recorded_head::NodeName::new("b").unwrap();
        let awaited = wasmkeep_cluster::takeover::Awaited {
            node,
            store: wasmkeep_cluster::recorded_head::StoreId(id.0),
            generation: 1,
        };
        for older in [true, false] {
            let body = body(if older { vec![id] } else { Vec::new() });
            assert_eq!(
                Heard::of(Some(&body), &awaited, NOW),
                Heard::Replaced { older }
            );
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            block_on(async {
                let at = StorePath::from("demo/nodes/b");
                store.put(&at, PutPayload::from(body)).await.unwrap();
            });
            let r = report(store);
            let folder = format!("witness-older-{}", "ab".repeat(16));
            assert_eq!(r.to_text().contains(&folder), older, "{}", r.to_text());
            let ids = if older {
                json!(["ab".repeat(16)])
            } else {
                json!([])
            };
            assert_eq!(r.to_json()["nodes"][0]["witness_older"], ids);
        }
    }

    /// ADR 0055, section 11: a line per binding with a total, each live
    /// node's claim and their sum; a warning when the total is below what
    /// the nodes need, and one naming a live node that shows no claim.
    #[test]
    fn pool_totals_show_each_claim_their_sum_and_what_is_short() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat_claiming(&store, "a", Some(1)).await;
            beat_claiming(&store, "b", Some(1)).await;
            beat_claiming(&store, "c", None).await;
        });
        let mut r = report(store);
        r.apps = vec![App {
            name: "acme/shop".into(),
            current: Ok(None),
            front: None,
            manifest_format: None,
            gated: Vec::new(),
            jobs: None,
            listed_ms: None,
            certificates: Ok(Vec::new()),
            pool_totals: vec![PoolTotal {
                binding: "main".into(),
                total: 2,
                shared: false,
                front: false,
            }],
        }];
        let text = r.to_text();
        assert!(
            text.contains("pool total of acme/shop main: total 2, claims a=1 b=1 c=?, sum 2\n"),
            "{text}"
        );
        assert!(text.contains("main: total 2 below 1 × 3 nodes"), "{text}");
        assert!(text.contains("main: c show no claim"), "{text}");
        let j = r.to_json();
        let total = &j["apps"][0]["pool_totals"][0];
        assert_eq!(total["sum"], 2);
        assert_eq!(total["claims"]["a"], 1);
        assert!(total["claims"]["c"].is_null());
    }

    async fn put(store: &Arc<dyn ObjectStore>, key: &str, body: &str) {
        store
            .put(&StorePath::from(key), PutPayload::from(body.to_owned()))
            .await
            .unwrap();
    }

    fn report(store: Arc<dyn ObjectStore>) -> Report {
        block_on(read(store, "demo", "s3://b/demo", NOW, HORIZON)).unwrap()
    }

    /// ADR 0040, section 14: each node's `misplaced` count, and one word
    /// per app: `balanced` when every live node publishes 0,
    /// `rebalancing` while one does not, `paused` with the node that
    /// drains or the mixed versions; `-` from nodes of a version before it.
    #[test]
    fn the_rebalance_is_shown_per_node_and_per_app() {
        let away = |n| {
            Some(membership::Load {
                misplaced: Some(n),
                ..membership::Load::default()
            })
        };
        let rewrite = |store: Arc<dyn ObjectStore>, id: &'static str, from: String, to: &str| {
            let to = to.to_owned();
            async move {
                let key = StorePath::from(format!("demo/nodes/{id}"));
                let body = store.get(&key).await.unwrap().bytes().await.unwrap();
                let body = String::from_utf8(body.to_vec()).unwrap();
                assert!(body.contains(&from), "{body}");
                let body = body.replacen(&from, &to, 1);
                store.put(&key, PutPayload::from(body)).await.unwrap();
            }
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            for (id, app, n) in [
                ("a", "acme/one", 0),
                ("b", "acme/one", 0),
                ("c", "acme/two", 0),
                ("d", "acme/two", 3),
                ("e", "acme/three", 0),
                ("f", "acme/three", 0),
                ("g", "acme/four", 0),
                ("h", "acme/four", 1),
            ] {
                beat_with(&store, id, NOW, false, app, away(n)).await;
            }
            beat(&store, "i", NOW, false, "acme/five").await;
            // k serves acme/six; l, of the same app, stopped a minute ago.
            beat_with(&store, "k", NOW, false, "acme/six", away(0)).await;
            beat_with(&store, "l", NOW - 60_000, false, "acme/six", away(0)).await;
            // f drains; h runs another minor version.
            rewrite(
                Arc::clone(&store),
                "f",
                "\nserving\n".into(),
                "\ndraining\n",
            )
            .await;
            rewrite(
                Arc::clone(&store),
                "h",
                format!("\n{}\n", wasmkeep_cluster::VERSION),
                "\n0.1.0\n",
            )
            .await;
            for app in ["one", "two", "three", "four", "five", "six"] {
                put(
                    &store,
                    &format!("demo/apps/acme/{app}/current"),
                    "0123456789abcdef 1\n",
                )
                .await;
            }
        });
        let r = report(store);
        let j = r.to_json();
        let node = |id: &str| {
            j["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["id"] == id)
                .unwrap()
                .clone()
        };
        assert_eq!(node("d")["misplaced"], 3);
        assert_eq!(node("a")["misplaced"], 0);
        assert_eq!(node("i")["misplaced"], Value::Null);
        let app = |name: &str| {
            let a = j["apps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["app"] == name)
                .unwrap()
                .clone();
            (a["rebalance"].clone(), a["rebalance_paused"].clone())
        };
        assert_eq!(app("acme/one"), (json!("balanced"), Value::Null));
        assert_eq!(
            app("acme/six"),
            (json!("paused"), json!("l stopped or silent"))
        );
        assert_eq!(app("acme/two"), (json!("rebalancing"), Value::Null));
        assert_eq!(app("acme/three"), (json!("paused"), json!("f drains")));
        assert_eq!(app("acme/four"), (json!("paused"), json!("mixed versions")));
        assert_eq!(app("acme/five"), (Value::Null, Value::Null));
        let text = r.to_text();
        assert!(text.contains("AWAY"), "{text}");
        assert!(text.contains("REBALANCE"), "{text}");
        assert!(text.contains("paused (f drains)"), "{text}");
    }

    /// A node whose clock is off from the others' is named, with how far and what to do;
    /// that all are off from the bucket is nobody's fault.
    #[test]
    fn a_node_whose_clock_is_off_is_named() {
        let warned = |clocks: &[(&str, Option<i64>)]| {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            block_on(async {
                for (id, ms) in clocks {
                    beat(&store, id, NOW, false, "acme/shop").await;
                    let key = StorePath::from(format!("demo/nodes/{id}"));
                    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
                    let mut node = NodeInfo::decode(&body).unwrap();
                    node.clock_ms = *ms;
                    let body = wasmkeep_cluster::node_lease::NodeLeaseObject {
                        state: NodeState::Live,
                        instance: node.instance.clone(),
                        written_at_ms: NOW,
                    }
                    .encode_with(&node.payload());
                    store.put(&key, PutPayload::from(body)).await.unwrap();
                }
            });
            let r = report(store);
            let warnings = r.warnings().into_iter();
            let of_clocks = warnings.filter(|w| w.starts_with("the clock of"));
            (
                of_clocks.collect::<Vec<_>>(),
                r.to_json()["nodes"][0]["clock_ms"].clone(),
                r.to_text(),
            )
        };
        let clocks = [("a", Some(-8_000)), ("b", Some(100)), ("c", Some(-90))];
        let (off, clock, text) = warned(&clocks);
        assert_eq!((off.len(), clock), (1, json!(-8_000)), "{off:?}");
        assert!(
            off[0].contains("of a is 7 s behind") && off[0].contains("chronyc"),
            "{off:?}"
        );
        assert!(
            text.contains("clocks, against the bucket's: a -8.0 s, b +0.1 s, c -0.1 s\n"),
            "{text}"
        );
        let (off, clock, text) = warned(&[("a", None), ("b", Some(9_000))]);
        assert_eq!((off.len(), clock), (0, json!(null)), "{off:?}");
        assert!(text.contains("a unknown, b +9.0 s"), "{text}");
        assert!(
            warned(&[("a", Some(9_000)), ("b", Some(9_300))])
                .0
                .is_empty()
        );
        // What two right clocks can be measured apart.
        let clocks = [("a", Some(952)), ("b", Some(-50)), ("c", Some(-50))];
        assert!(warned(&clocks).0.is_empty());
        let clocks = [("a", Some(1_551)), ("b", Some(50)), ("c", Some(50))];
        assert_eq!(warned(&clocks).0.len(), 1);
    }

    /// A live node lease dated ahead of this clock by more than the allowed
    /// skew never goes stale: flagged, with how far ahead, in the text and
    /// the JSON. One within the skew is not.
    #[test]
    fn a_node_lease_dated_ahead_is_flagged() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, false, "acme/shop").await;
            beat(&store, "b", NOW + 600, false, "acme/shop").await;
            beat(&store, "c", NOW + 3_600_000, false, "acme/shop").await;
            // d fenced, its kept date an hour ahead: not live, actors held
            // (its heartbeat with the state a fence writes).
            beat(&store, "d", NOW + 3_600_000, false, "acme/shop").await;
            let key = StorePath::from("demo/nodes/d");
            let live = store.get(&key).await.unwrap().bytes().await.unwrap();
            let fenced =
                String::from_utf8(live.to_vec())
                    .unwrap()
                    .replacen("\nlive ", "\nfenced ", 1);
            store.put(&key, PutPayload::from(fenced)).await.unwrap();
        });
        let r = report(store);
        let held: Vec<String> = r
            .warnings()
            .into_iter()
            .filter(|w| w.starts_with("fenced or released nodes dated ahead"))
            .collect();
        assert!(
            held.len() == 1 && held[0].contains("d (free in 1 h)"),
            "{held:?}"
        );
        let warnings = r.warnings();
        let ahead: Vec<&String> = warnings
            .iter()
            .filter(|w| w.starts_with("node leases dated ahead"))
            .collect();
        assert_eq!(ahead.len(), 1, "{warnings:?}");
        assert!(
            ahead[0].contains("c (1 h)") && !ahead[0].contains(" b "),
            "{}",
            ahead[0]
        );
        let j = r.to_json();
        let by_id = |id: &str| {
            j["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["id"] == id)
                .unwrap()["ahead_ms"]
                .clone()
        };
        assert_eq!(by_id("c"), 3_600_000);
        assert_eq!(by_id("a"), 0);
    }

    #[test]
    fn unreadable_objects_can_be_forgotten_but_fences_cannot() {
        for body in [
            b"wasmkeep-node 2\nb\nhttp://b\n0.3.0\n1\nt/a\n".as_slice(),
            b"junk",
        ] {
            assert_eq!(may_forget(body, NOW, NOW), Ok(Forgettable::Unreadable));
        }
        assert!(may_forget(b"wasmkeep-node 3\nfenced -\n1\n", 1, NOW).is_err());
    }

    #[tokio::test]
    async fn forget_deletes_a_retired_heartbeat_by_its_key() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        put(
            &store,
            "demo/nodes/retired",
            "wasmkeep-node 2\nuntrusted-payload-id\nhttp://old\n0.3.0\n1\nt/a\n",
        )
        .await;
        let done = forget_on(&store, "demo", "retired", AHEAD).await.unwrap();
        assert!(done.contains("unreadable object nodes/retired"), "{done}");
        assert!(
            store
                .head(&StorePath::from("demo/nodes/retired"))
                .await
                .is_err()
        );
    }

    /// A `released` node lease ([ADR 0020](../../docs/adr/0020-one-lease-per-node.md),
    /// amendment of 2026-11-20): its instance never writes again, so
    /// `cluster forget` deletes it once it is as old as a retired
    /// heartbeat must be, unless an ownership record of any app on the
    /// prefix still names that node (the released object is what frees
    /// such a record; deleted, the record would stay held). A fenced or
    /// live one is never deleted.
    #[test]
    fn a_released_lease_no_record_names_may_be_forgotten() {
        use wasmkeep_cluster::node_lease::OwnerRecord;
        use wasmkeep_cluster::state_root::{Family, StateRoot};
        let lease = |state: &str, at: u64| {
            format!(
                "wasmkeep-node 3\n{state} beef\n{at}\nb\nhttp://b\n0.0.0\nt/\n\n\nserving\n\ntake\n"
            )
        };
        let put = |store: &Arc<dyn ObjectStore>, key: String, body: Vec<u8>| {
            block_on(store.put(&StorePath::from(key), body.into())).unwrap();
        };
        let exists = |store: &Arc<dyn ObjectStore>| {
            block_on(store.head(&StorePath::from("nodes/b"))).is_ok()
        };
        // Released long ago, no record names it: removed.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        put(
            &store,
            "nodes/b".into(),
            lease("released", NOW - 600_000).into_bytes(),
        );
        let done = block_on(forget_on(&store, "", "b", AHEAD));
        assert!(done.is_ok(), "{done:?}");
        assert!(!exists(&store));
        // A record of an app on the prefix still names it: kept.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        put(
            &store,
            "nodes/b".into(),
            lease("released", NOW - 600_000).into_bytes(),
        );
        let root = StateRoot::new("", "acme", "shop");
        let record = OwnerRecord {
            holder: Some(("b".to_owned(), "beef".to_owned())),
            generation: 3,
            recorded: None,
        };
        put(
            &store,
            root.key(Family::Owners, "counter/alice").into(),
            record.encode(),
        );
        let other = OwnerRecord {
            holder: Some(("c".to_owned(), "cafe".to_owned())),
            generation: 1,
            recorded: None,
        };
        put(
            &store,
            root.key(Family::Owners, "counter/bob").into(),
            other.encode(),
        );
        let why = block_on(forget_on(&store, "", "b", AHEAD)).unwrap_err();
        assert!(why.contains("1 ownership record"), "{why}");
        assert!(exists(&store));
        // Recent: its node may have released moments ago; kept.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        put(
            &store,
            "nodes/b".into(),
            lease("released", NOW - 1_000).into_bytes(),
        );
        assert!(block_on(forget_on(&store, "", "b", 0)).is_err());
        assert!(exists(&store));
        // Fenced, or live: never.
        for state in ["fenced", "live"] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            put(
                &store,
                "nodes/b".into(),
                lease(state, NOW - 600_000).into_bytes(),
            );
            let why = block_on(forget_on(&store, "", "b", AHEAD)).unwrap_err();
            assert!(why.contains("never deleted"), "{state}: {why}");
            assert!(exists(&store));
        }
    }

    /// A released lease stays for as long as a request of its process may still land, also
    /// after a complete stop: a restore of the whole app counts its wait from the lease,
    /// and waits for nothing once it is gone.
    #[test]
    fn a_released_lease_is_kept_while_a_request_of_its_process_may_land() {
        let released = |words: &str, age_ms: u64| {
            let at = NOW - age_ms;
            let head = format!("wasmkeep-node 3\nreleased beef\n{at}\nb\nhttp://b\n0.19.0\n");
            format!("{head}acme/shop\n\n\nserving\n\n{words}\n").into_bytes()
        };
        for words in ["take", "take complete=beef"] {
            assert_eq!(
                wasmkeep_cluster::node_lease::is_stopped_complete(&released(words, 0)),
                words != "take"
            );
            for (age_ms, left) in [(1_001, "40 s"), (25_001, "16 s"), (41_000, "1 s")] {
                let why = may_forget(&released(words, age_ms), NOW - age_ms, NOW).unwrap_err();
                assert!(why.contains(&format!("again in {left}")), "{age_ms}: {why}");
            }
            let gone = may_forget(&released(words, 41_001), NOW - 41_001, NOW);
            assert_eq!(gone, Ok(Forgettable::Released));
        }
    }

    /// How long ago a node stopped is told by the bucket: by the date it gave the
    /// lease, against the date of an object written now. A lease that its node
    /// dated an hour ago, on a clock that was behind, or that the operator's
    /// machine takes for old, on a clock that is ahead, is kept for its 41 s.
    #[test]
    fn a_released_lease_is_dated_by_the_bucket() {
        let released = |at: u64| {
            let head = format!("wasmkeep-node 3\nreleased beef\n{at}\nb\nhttp://b\n0.19.0\n");
            format!("{head}acme/shop\n\n\nserving\n\ntake\n").into_bytes()
        };
        let hour = 3_600_000;
        let why = may_forget(&released(NOW - 900_000), NOW - 1_000, NOW).unwrap_err();
        assert!(why.contains("again in 41 s"), "{why}");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let put = |body: Vec<u8>| block_on(store.put(&"nodes/b".into(), body.into())).unwrap();
        put(released(now_ms() - hour));
        let why = block_on(forget_on(&store, "", "b", 0)).unwrap_err();
        assert!(why.contains("stopped less than 41 s ago"), "{why}");
        assert!(block_on(store.head(&"nodes/b".into())).is_ok());
        // And one that its node dated an hour ahead goes once the bucket says so.
        put(released(now_ms() + hour));
        let done = block_on(forget_on(&store, "", "b", 42_000)).unwrap();
        assert!(done.starts_with("Removed"), "{done}");
    }

    /// ADR 0043, section 5: `cluster status` is read-only, so beside a
    /// live node outside this `wasmkeep`'s range, or under a floor above
    /// it, it warns as `cluster upgrade status` does, in the text and the
    /// JSON, and goes on. A stopped node outside the range is not one.
    #[test]
    fn a_reader_outside_the_live_nodes_range_warns_and_goes_on() {
        let lease = |id: &str, state: &str, version: &str| {
            format!(
                "wasmkeep-node 3\n{state} beef\n{NOW}\n{id}\nhttp://{id}\n{version}\nacme/shop\n\n\nserving\n\ntake\n"
            )
            .into_bytes()
        };
        let v = |minor: u32| wasmkeep_cluster::app_format::floor::Minor { major: 0, minor };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let put = |key: &str, body: Vec<u8>| {
            block_on(store.put(&StorePath::from(key), body.into())).unwrap();
        };
        put("demo/nodes/a", lease("a", "live", "0.11.0"));
        put("demo/nodes/b", lease("b", "released", "0.7.4"));
        let mut r = report(Arc::clone(&store));
        let before = r.warnings();
        for this in [10, 11, 12] {
            r.wasmkeep = Some(v(this));
            assert_eq!(r.warnings(), before, "0.{this}");
        }
        r.wasmkeep = Some(v(9));
        let warnings = r.warnings();
        let own = "this `wasmkeep` (0.9) runs only beside the version before and the one after, \
                   and acme/shop has live nodes outside that: a (0.11.0); commands that write \
                   are refused";
        assert_eq!(warnings.len(), before.len() + 1, "{warnings:?}");
        assert!(warnings.contains(&own.to_owned()), "{warnings:?}");
        assert!(r.to_text().contains(&format!("warning: {own}")));
        assert!(
            r.to_json()["warnings"]
                .as_array()
                .unwrap()
                .contains(&serde_json::Value::from(own))
        );
        // The same sentence as `cluster upgrade status`.
        assert!(
            crate::upgrade_cmd::status_text("s3://b/demo", &r.upgrades, v(9))
                .contains(&format!("warning: {own}"))
        );
        // A floor above the reader.
        put(
            "demo/formats/acme/shop/floor",
            b"wasmkeep-floor 1\n0.11\n".to_vec(),
        );
        let mut r = report(Arc::clone(&store));
        r.wasmkeep = Some(v(10));
        assert!(
            r.warnings()
                .iter()
                .any(|w| w.contains("this `wasmkeep` (0.10) is older than the cluster")),
            "{:?}",
            r.warnings()
        );
    }

    /// `cluster forget` removes a released lease through its mark (a
    /// conditional write, then the delete), whatever the app's floor says.
    #[test]
    fn forget_marks_a_released_lease_whatever_the_floor() {
        for floor in [None, Some("0.18"), Some("0.19"), Some("junk")] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let put = |key: &str, body: String| {
                block_on(store.put(&StorePath::from(key), body.into())).unwrap();
            };
            if let Some(floor) = floor {
                let floor = format!("wasmkeep-floor 1\n{floor}\n");
                put("formats/acme/shop/floor", floor);
            }
            let released = |at: u64| {
                format!(
                    "wasmkeep-node 3\nreleased beef\n{at}\nb\nhttp://b\n0.18.0\nacme/shop\n\n\nserving\n\ntake\n"
                )
            };
            let exists = || block_on(store.head(&StorePath::from("nodes/b"))).is_ok();
            // A recent release is left alone.
            put("nodes/b", released(NOW - 1_000));
            assert!(block_on(forget_on(&store, "", "b", 0)).is_err());
            assert!(exists());
            put("nodes/b", released(NOW - 600_000));
            assert_eq!(
                block_on(forget_on(&store, "", "b", AHEAD)).as_deref(),
                Ok("Removed b's released node lease.")
            );
            assert!(!exists());
        }
    }

    /// A `cluster forget` that wrote its mark and stopped before its
    /// delete is ended by the next run, whatever the mark's age. Until
    /// then the mark is not a node: `cluster status` shows none for it,
    /// and `cluster fence` does not write over it.
    #[test]
    fn forget_ends_a_removal_an_earlier_run_left_half_way() {
        use wasmkeep_cluster::node_lease::{OperatorFence, encode_forgotten, operator_fence};
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(store.put(&StorePath::from("nodes/b"), encode_forgotten(NOW).into())).unwrap();
        // Just written: its command is about to delete it. Nothing shown.
        let report = block_on(read(Arc::clone(&store), "", "mem", NOW, 10_000)).unwrap();
        assert!(report.nodes.is_empty() && report.upgrades.is_empty());
        assert!(report.unfinished_forgets.is_empty());
        assert!(report.warnings().iter().all(|w| !w.contains("forget")));
        // Still there seconds later: one line, with the command to run.
        let later = NOW + FORGET_UNFINISHED_MS + 1;
        let report = block_on(read(Arc::clone(&store), "", "mem", later, 10_000)).unwrap();
        assert!(report.nodes.is_empty() && report.upgrades.is_empty());
        let lines: Vec<String> = report
            .warnings()
            .into_iter()
            .filter(|w| w.contains("forget"))
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("b: forget did not finish; run `wasmkeep cluster forget b`"),
            "{lines:?}"
        );
        assert!(report.to_text().contains(&format!("warning: {}", lines[0])));
        let bucket = ObjectStoreBucket::new(Arc::clone(&store), "");
        assert_eq!(
            block_on(operator_fence(
                &bucket,
                &Wall,
                "nodes/b",
                wasmkeep_cluster::node_lease::FenceCreate::by_client(
                    wasmkeep_cluster::node_lease::CREATED_FENCE_AHEAD_MS
                )
            )),
            Ok(OperatorFence::Forgotten)
        );
        let done = block_on(forget_on(&store, "", "b", AHEAD)).unwrap();
        assert!(done.contains("an earlier `cluster forget`"), "{done}");
        assert!(block_on(store.head(&StorePath::from("nodes/b"))).is_err());
        // Nothing left: nothing to forget.
        let done = block_on(forget_on(&store, "", "b", AHEAD)).unwrap();
        assert!(done.contains("nothing to forget"), "{done}");
    }

    /// ADR 0038, M6: node ids of one process are grouped by the process
    /// their heartbeats name (`process=<id>`).
    #[test]
    fn node_ids_are_grouped_by_their_process() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            for (id, app, process) in [
                ("shop-1", "acme/shop", " process=edge-1"),
                ("blog-1", "acme/blog", " process=edge-1"),
                ("shop-2", "acme/shop", ""),
            ] {
                let body = format!(
                    "wasmkeep-node 3\nlive beef\n{NOW}\n{id}\nhttp://{id}\n1\n{app}\n\n\nserving\n\ntake multi-app{process}\n"
                );
                put(&store, &format!("demo/nodes/{id}"), &body).await;
            }
        });
        let r = report(store);
        let text = r.to_text();
        assert!(text.contains("PROCESS"), "{text}");
        assert!(
            text.lines()
                .any(|l| l.starts_with("edge-1") && l.contains("blog-1, shop-1")),
            "{text}"
        );
        let j = r.to_json();
        assert_eq!(j["processes"][0]["process"], "edge-1");
        assert_eq!(
            j["processes"][0]["nodes"],
            serde_json::json!(["blog-1", "shop-1"])
        );
        assert_eq!(j["nodes"][0]["process"], "edge-1");
        assert_eq!(j["nodes"][2]["process"], serde_json::Value::Null);
        assert_eq!(r.process_nodes("edge-1"), ["blog-1", "shop-1"]);
    }

    #[test]
    fn a_fenced_or_released_node_lease_is_shown_as_such() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            for (id, state) in [("a", "live"), ("b", "fenced"), ("c", "released")] {
                let body = format!(
                    "wasmkeep-node 3\n{state} beef\n{NOW}\n{id}\nhttp://{id}\n1\nacme/shop\n\n\nserving\n\ntake\n"
                );
                put(&store, &format!("demo/nodes/{id}"), &body).await;
            }
        });
        let r = report(store);
        let text = r.to_text();
        assert!(text.contains("no (fenced)"), "{text}");
        assert!(text.contains("no (released)"), "{text}");
        assert!(text.contains("1 of 3 nodes live"), "{text}");
        let j = r.to_json();
        assert_eq!(j["nodes"][0]["lease"], "live");
        assert_eq!(j["nodes"][1]["lease"], "fenced");
        assert_eq!(j["nodes"][2]["lease"], "released");
    }

    #[test]
    fn a_stale_heartbeat_is_listed_but_not_live() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW - 1_200, false, "acme/shop").await;
            // Exactly at the horizon still counts, as on the nodes.
            beat(&store, "b", NOW - HORIZON, false, "acme/shop").await;
            beat(&store, "c", NOW - HORIZON - 1, false, "acme/shop").await;
            // A node whose clock runs ahead of ours.
            beat(&store, "d", NOW + 500, false, "acme/shop").await;
            // Another cluster's prefix is not read.
            put(
                &store,
                "other/nodes/z",
                "wasmkeep-node 2\nz\nhttp://z\n1\n0\n\n",
            )
            .await;
        });
        let r = report(store);
        let rows: Vec<_> = r
            .nodes
            .iter()
            .map(|n| (n.info.id.as_str(), n.live, n.age_ms))
            .collect();
        assert_eq!(
            rows,
            [
                ("a", true, 1_200),
                ("b", true, HORIZON),
                ("c", false, HORIZON + 1),
                ("d", true, 0)
            ]
        );
        assert!(r.any_live());
        assert!(r.warnings().is_empty(), "{:?}", r.warnings());
        let text = r.to_text();
        assert!(text.contains("3 of 4 nodes live"), "{text}");
        assert!(text.contains("10.0s"), "{text}");
        let j = r.to_json();
        assert_eq!(j["summary"]["live"], 3);
        assert_eq!(j["nodes"][2]["id"], "c");
        assert_eq!(j["nodes"][2]["live"], false);
        assert_eq!(j["nodes"][2]["age_ms"], HORIZON + 1);
    }

    /// A node with --no-secrets beside others of its app is named; one alone, or
    /// beside another app's, is somebody's choice.
    #[test]
    fn a_node_without_secrets_beside_others_is_flagged() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, true, "acme/shop").await;
            beat(&store, "b", NOW, true, "acme/shop").await;
            beat(&store, "c", NOW, true, "acme/blog").await;
            // A heartbeat's line 10, as --no-secrets leaves it.
            for id in ["b", "c"] {
                let at = StorePath::from(format!("demo/nodes/{id}"));
                let body = store.get(&at).await.unwrap().bytes().await.unwrap();
                let body = String::from_utf8(body.to_vec()).unwrap();
                assert_eq!(body.matches("\nsecrets\n").count(), 1, "{body}");
                let body = body.replace("\nsecrets\n", "\n\n");
                store.put(&at, PutPayload::from(body)).await.unwrap();
            }
        });
        let warned = report(store).warnings();
        let warned: Vec<_> = warned
            .iter()
            .filter(|w| w.contains("--no-secrets"))
            .collect();
        assert_eq!(warned.len(), 1, "{warned:?}");
        let says = "acme/shop: b run with --no-secrets beside a, which read";
        assert!(warned[0].starts_with(says), "{}", warned[0]);
    }

    #[test]
    fn a_mixed_plain_and_tls_cluster_is_flagged() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, true, "acme/shop").await;
            beat(&store, "b", NOW, false, "acme/shop").await;
            // A stale plain node does not count: it is gone.
            beat(&store, "c", NOW - 60_000, false, "acme/shop").await;
        });
        let r = report(store);
        let w = r.warnings();
        assert_eq!(w.len(), 1, "{w:?}");
        assert!(w[0].contains("b still plain while a use"), "{}", w[0]);
        let j = r.to_json();
        assert_eq!(j["summary"]["mixed_tls"], true);
        assert_eq!(j["summary"]["live_tls"], 1);
        assert_eq!(j["summary"]["live_plain"], 1);
        assert_eq!(j["nodes"][0]["cluster_address"], "https://a:7443");
        assert_eq!(j["nodes"][0]["tls_pins"][0], "ab".repeat(32));
        assert_eq!(j["nodes"][1]["cluster_address"], Value::Null);
        assert_eq!(j["nodes"][1]["tls"], false);
        let text = r.to_text();
        assert!(text.contains("pinned"), "{text}");
        assert!(
            text.contains("warning: mixed plain and TLS nodes"),
            "{text}"
        );

        // Once every live node has a listener, no warning.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, true, "acme/shop").await;
            beat(&store, "b", NOW, true, "acme/shop").await;
            beat(&store, "c", NOW - 60_000, false, "acme/shop").await;
        });
        assert!(report(store).warnings().is_empty());
    }

    #[test]
    fn drain_states_are_shown_and_a_stuck_node_is_flagged() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, false, "acme/shop").await;
            let base = |id: &str| {
                format!(
                    "wasmkeep-node 3\nlive i-{id}\n{NOW}\n{id}\nhttp://{id}:8080\n{}\nacme/shop\n",
                    wasmkeep_cluster::VERSION.to_owned()
                )
            };
            put(&store, "demo/nodes/b", &format!("{}\n\nstuck\n", base("b"))).await;
            put(
                &store,
                "demo/nodes/c",
                &format!("{}\n\ndrained\n", base("c")),
            )
            .await;
            // A node from before ADR 0014: no line 9.
            put(&store, "demo/nodes/d", &base("d")).await;
        });
        let r = report(store);
        let j = r.to_json();
        let states: Vec<&Value> = (0..4).map(|i| &j["nodes"][i]["state"]).collect();
        assert_eq!(
            states,
            [
                &json!("serving"),
                &json!("stuck"),
                &json!("drained"),
                &Value::Null
            ]
        );
        // These hand-written heartbeats announce no capability words and no
        // secrets, so two other warnings come first (ADR 0035, 0016); the
        // drain one is what this test checks.
        let w: Vec<String> = r
            .warnings()
            .into_iter()
            .filter(|w| !w.contains("recorded-head") && !w.contains("--no-secrets"))
            .collect();
        assert_eq!(w.len(), 1, "{w:?}");
        assert!(w[0].starts_with("draining but stuck: b "), "{}", w[0]);
        let text = r.to_text();
        assert!(text.contains("STATE"), "{text}");
        assert!(text.contains("stuck"), "{text}");
    }

    /// ADR 0051: what the nodes of an encrypted app hold, and which of them
    /// refuse it for want of which key. Without one, the text is as it was.
    #[test]
    fn the_nodes_of_an_encrypted_app_are_shown_with_the_key_they_lack() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(beat(&store, "a", NOW, false, "acme/shop"));
        let before = report(Arc::clone(&store));
        assert!(!before.to_text().contains("ENCRYPTED STATE OF"));
        assert!(before.to_json()["nodes"][0]["sealed_state"].is_null());
        let line = |id: &str, line: &str| {
            format!(
                "wasmkeep-node 3\nlive i-{id}\n{NOW}\n{id}\nhttp://{id}:8080\n{}\nacme/shop\n\n\n\
                 draining\nsecrets\ntake\nload actors=0 sockets=0\nsealed-state {line}\n",
                wasmkeep_cluster::VERSION
            )
        };
        block_on(async {
            let good = line("b", "secrets=00112233445566aa keys=0,1 seen=1:0:sealed");
            put(&store, "demo/nodes/b", &good).await;
            let bad = line("c", "lacks=00112233445566aa refused=no-key");
            put(&store, "demo/nodes/c", &bad).await;
            put(&store, "demo/nodes/d", &line("d", "unread=denied")).await;
        });
        let r = report(store);
        let nodes = &r.to_json()["nodes"];
        assert_eq!(nodes[1]["sealed_state"]["data_keys"], json!([0, 1]));
        assert_eq!(nodes[1]["sealed_state"]["seen"]["use"], "sealed");
        let lacks = &nodes[2]["sealed_state"]["lacks_secrets_key"];
        assert_eq!(lacks, &json!(["00112233445566aa"]));
        let text = r.to_text();
        assert!(text.contains("sealed, key 1, oldest 0"), "{text}");
        assert!(
            text.contains("no (no-key, lacks secrets key 00112233445566aa)"),
            "{text}"
        );
        assert!(text.contains("yes, but may not read its keys"), "{text}");
        assert_eq!(nodes[3]["sealed_state"]["unread"], "denied");
        let denied = r.warnings().into_iter().find(|w| w.starts_with("d may"));
        assert!(denied.unwrap().contains("formats/acme/shop/state-keys/"));
        let warned = r
            .warnings()
            .into_iter()
            .find(|w| w.starts_with("c refuses"));
        assert!(
            warned
                .unwrap()
                .contains("lacks secrets key 00112233445566aa")
        );
    }

    /// ADR 0051: one line for each encrypted app says where it is, by what its live nodes
    /// say, and whether `--finish` can run.
    #[test]
    fn an_encrypted_app_is_one_line() {
        let said = |line: &str| SealedState::parse(&format!("sealed-state {line}")).unwrap();
        let of = |lines: &[&str]| {
            let nodes: Vec<SealedState> = lines.iter().map(|line| said(line)).collect();
            let nodes: Vec<(&str, &SealedState)> = ["a", "b"].into_iter().zip(&nodes).collect();
            let app = Encrypted::of("acme/shop", &nodes)?;
            Some((app.stage, app.number, app.old.clone(), app.can_finish))
        };
        let sealed = "seen=0:0:sealed seals=0";
        for (lines, stage, old, can) in [
            (
                ["seen=0:0:sealed seals=0 pass=clean left=0 stuck=0", sealed],
                "converting",
                "none found: `--finish` can run",
                true,
            ),
            (
                [
                    "seen=0:0:sealed seals=0 pass=clean",
                    "seen=0:0:sealed pass=runs left=2",
                ],
                "converting",
                "waits: b not under data key 0",
                false,
            ),
            (
                [
                    "seen=0:0:sealed seals=0 pass=clean",
                    "seals=0 pass=runs left=2 stuck=1",
                ],
                "converting",
                "2 actor(s) known to be left, 1 stuck",
                false,
            ),
            (
                ["seen=0:0:sealed seals=0 pass=waits", sealed],
                "converting",
                "not begun: waits for what nodes may still send",
                false,
            ),
            (
                ["seen=2:1:sealed-only seals=2 pass=off", "seals=2 pass=off"],
                "rotating",
                "nobody works on it (--no-resealing)",
                false,
            ),
            (
                [
                    "seen=2:2:sealed-only seals=2",
                    "seen=2:1:sealed-only seals=2",
                ],
                "encrypted only",
                "none",
                false,
            ),
        ] {
            let found = of(&lines).unwrap();
            assert_eq!(
                (found.0, found.2.as_str(), found.3),
                (stage, old, can),
                "{lines:?}"
            );
        }
        assert_eq!(of(&["seen=0:0:unused"]), None);
        assert_eq!(of(&["secrets=00112233445566aa"]), None);
    }

    /// Payload line 10: a live node's load per node, summed per app. A node
    /// not live (stale, fenced or released, which keep their last payload)
    /// or of a version without the line shows `-`, never a stale count.
    #[test]
    fn load_is_shown_for_live_nodes_and_summed_per_app() {
        let load = |actors, sockets, events_per_min, front_per_min| {
            Some(membership::Load {
                actors,
                sockets,
                events_per_min,
                front_per_min,
                ..membership::Load::default()
            })
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat_with(
                &store,
                "a",
                NOW,
                false,
                "acme/shop",
                // ADR 0041: with its rooms, so its fill shows.
                load(3, 1, Some(120), Some(45)).map(|l| membership::Load {
                    actor_room: Some(7),
                    socket_room: Some(99),
                    ..l
                }),
            )
            .await;
            beat_with(&store, "b", NOW, false, "acme/shop", load(2, 0, None, None)).await;
            // c: a version without line 10.
            beat(&store, "c", NOW, false, "acme/shop").await;
            // d: stale, its last load kept.
            beat_with(
                &store,
                "d",
                NOW - 60_000,
                false,
                "acme/shop",
                load(40, 4, Some(9), Some(9)),
            )
            .await;
            // e: fenced, its last load kept.
            beat_with(
                &store,
                "e",
                NOW,
                false,
                "beta/new",
                load(50, 5, Some(9), Some(9)),
            )
            .await;
            let key = StorePath::from("demo/nodes/e");
            let live = store.get(&key).await.unwrap().bytes().await.unwrap();
            let fenced =
                String::from_utf8(live.to_vec())
                    .unwrap()
                    .replacen("\nlive ", "\nfenced ", 1);
            store.put(&key, PutPayload::from(fenced)).await.unwrap();
            put(
                &store,
                "demo/apps/acme/shop/current",
                "0123456789abcdef 4\n",
            )
            .await;
            put(&store, "demo/apps/beta/new/current", "fedcba9876543210 1\n").await;
            // acme/shop's version has a front, beta/new's has not.
            put(
                &store,
                "demo/apps/acme/shop/0123456789abcdef/manifest",
                "wasmkeep-manifest 3\nfront main 44\n",
            )
            .await;
            put(
                &store,
                "demo/apps/beta/new/fedcba9876543210/manifest",
                "wasmkeep-manifest 1\nclass chat 11\n",
            )
            .await;
        });
        let r = report(store);
        let j = r.to_json();
        let cells = |i: usize| {
            let n = &j["nodes"][i];
            (
                n["actors"].clone(),
                n["sockets"].clone(),
                n["events_per_min"].clone(),
                n["front_per_min"].clone(),
            )
        };
        assert_eq!(cells(0), (json!(3), json!(1), json!(120), json!(45)));
        assert_eq!(cells(1), (json!(2), json!(0), Value::Null, Value::Null));
        // The rooms and the resident fill (ADR 0041), null without rooms.
        assert_eq!(j["nodes"][0]["actor_room"], 7);
        assert_eq!(j["nodes"][0]["socket_room"], 99);
        assert_eq!(j["nodes"][0]["fill"], 300);
        assert_eq!(j["nodes"][1]["fill"], Value::Null);
        for i in 2..5 {
            assert_eq!(
                cells(i),
                (Value::Null, Value::Null, Value::Null, Value::Null),
                "{i}"
            );
        }
        // Each version's manifest format, and each node's words: those that not
        // every node says.
        assert_eq!(j["apps"][0]["manifest_format"], 3);
        assert_eq!(j["apps"][1]["manifest_format"], 1);
        let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
        let mut words = vec!["place", "witness"];
        if this >= wasmkeep_cluster::upgrade::GATED_RELEASE {
            words.push(wasmkeep_cluster::membership::GATED_WORD);
        }
        if this >= wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE {
            words.push(wasmkeep_cluster::ancestry::WORD);
        }
        assert_eq!(j["nodes"][0]["words"], serde_json::json!(words));
        let text = r.to_text();
        assert!(text.contains("WORDS") && text.contains("FORMAT"), "{text}");
        assert!(text.contains("place witness"), "{text}");
        assert_eq!(j["apps"][0]["actors"], 5);
        assert_eq!(j["apps"][1]["actors"], Value::Null);
        assert_eq!(j["apps"][0]["front"], true);
        assert_eq!(j["apps"][1]["front"], false);

        let text = r.to_text();
        let row = |id: &str| {
            text.lines()
                .find(|l| l.starts_with(&format!("{id} ")))
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>()
        };
        let header: Vec<&str> = text.lines().nth(2).unwrap().split_whitespace().collect();
        assert_eq!(
            header[3..8],
            ["STATE", "ACTORS", "SOCKETS", "EV/MIN", "FRONT/MIN"],
            "{text}"
        );
        assert_eq!(row("a")[4..8], ["3", "1", "120", "45"], "{text}");
        assert_eq!(header[8], "FILL", "{text}");
        assert_eq!(row("a")[8], "30.0%", "{text}");
        assert_eq!(row("b")[8], "-", "{text}");
        assert_eq!(row("b")[4..8], ["2", "0", "-", "-"], "{text}");
        for id in ["c", "d"] {
            assert_eq!(row(id)[4..8], ["-", "-", "-", "-"], "{text}");
        }
        // e's LIVE cell is two words: `no (fenced)`.
        assert_eq!(row("e")[5..9], ["-", "-", "-", "-"], "{text}");
        // STATE too: a node not live serves nothing, whatever its last
        // heartbeat said; LIVE says why.
        assert_eq!(row("a")[3], "serving", "{text}");
        assert_eq!(row("d")[3], "-", "{text}");
        assert_eq!(row("e")[4], "-", "{text}");
        assert_eq!(j["nodes"][0]["state"], json!("serving"));
        for i in [3, 4] {
            assert_eq!(j["nodes"][i]["state"], Value::Null, "{i}");
        }
        assert!(
            text.contains("APP        DEPLOYED VERSION  SEQ  ACTORS  FRONT  FORMAT"),
            "{text}"
        );
        assert_eq!(
            row("acme/shop"),
            ["acme/shop", "0123456789abcdef", "4", "5", "yes", "3", "-"]
        );
        assert_eq!(
            row("beta/new"),
            ["beta/new", "fedcba9876543210", "1", "-", "no", "1", "-"]
        );
    }

    /// ADR 0043: `cluster status` shows each app's upgrade floor and the
    /// state of its upgrade in one line, `finalize pending` among them,
    /// and warns about a live node below the floor.
    #[test]
    fn the_upgrade_floor_and_finalize_pending_are_shown() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let node = async |id: &str, version: &str| {
            put(
                &store,
                &format!("demo/nodes/{id}"),
                &format!(
                    "wasmkeep-node 3\nlive i-{id}\n{NOW}\n{id}\nhttp://{id}:8080\n{version}\nacme/shop\n\n\nserving\n\ntake\n"
                ),
            )
            .await;
        };
        block_on(async {
            node("a", "0.9.0").await;
            node("b", "0.9.1").await;
        });
        let r = report(Arc::clone(&store));
        let text = r.to_text();
        assert!(
            text.contains(
                "\nupgrade of acme/shop: floor none (0.8), finalize pending: every live node \
                 runs 0.9 and the floor is 0.8: run `wasmkeep cluster upgrade finalize`"
            ),
            "{text}"
        );
        let j = r.to_json();
        assert_eq!(j["summary"]["finalize_pending"], json!(["acme/shop"]));
        assert_eq!(j["upgrade"][0]["app"], "acme/shop");
        assert_eq!(j["upgrade"][0]["state"], "finalize pending");
        assert_eq!(j["upgrade"][0]["floor"], Value::Null);
        assert_eq!(j["upgrade"][0]["floor_in_force"], "0.8");
        assert!(r.warnings().iter().all(|w| !w.contains("upgrade of")));

        // Finalized: one version, nothing pending.
        block_on(put(
            &store,
            "demo/formats/acme/shop/floor",
            "wasmkeep-floor 1\n0.9\n",
        ));
        let r = report(Arc::clone(&store));
        assert!(
            r.to_text().contains(
                "\nupgrade of acme/shop: floor 0.9, one version: every live node runs 0.9\n"
            ),
            "{}",
            r.to_text()
        );
        assert_eq!(r.to_json()["summary"]["finalize_pending"], json!([]));
        assert_eq!(r.to_json()["upgrade"][0]["floor"], "0.9");

        // A live node below the floor: a warning, naming it.
        block_on(node("late", "0.8.1"));
        let r = report(Arc::clone(&store));
        let w = r.warnings();
        assert!(
            w.iter().any(|w| w.starts_with(
                "upgrade of acme/shop: floor 0.9, node below the floor: late (0.8.1) live below \
                 the floor 0.9"
            )),
            "{w:?}"
        );
        assert_eq!(r.to_json()["upgrade"][0]["blocks"], json!(["late"]));
        // No app, no line.
        let empty = report(Arc::new(InMemory::new()));
        assert!(!empty.to_text().contains("upgrade of"));
        assert_eq!(empty.to_json()["upgrade"], json!([]));
    }

    #[test]
    fn mixed_versions_are_flagged() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, false, "acme/shop").await;
            // A node of another version (format 3, no app).
            put(
                &store,
                "demo/nodes/b",
                &format!("wasmkeep-node 3\nlive i-b\n{NOW}\nb\nhttp://b:8080\n0.0.1\n\n"),
            )
            .await;
        });
        let r = report(store);
        let w = r.warnings();
        assert_eq!(w.len(), 1, "{w:?}");
        assert!(
            w[0].contains("upgrade every node before you enable or deploy"),
            "{}",
            w[0]
        );
        assert!(w[0].contains("0.0.1 on b"), "{}", w[0]);
        assert_eq!(r.to_json()["summary"]["mixed_versions"], true);
        assert_eq!(r.to_json()["nodes"][1]["app"], "");
    }

    #[test]
    fn trial_is_visible_in_status_and_the_inspect_data() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(put(
            &store,
            "demo/apps/acme/shop/current",
            "wasmkeep-trial 1 run-1 123 abc 4\n",
        ));
        let r = report(store);
        assert_eq!(r.to_json()["apps"][0]["trial"], "trial of run-1");
        assert!(r.to_text().contains("trial of run-1"));
    }

    #[test]
    fn deployed_apps_are_read_from_current() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            let load = membership::Load {
                actors: 7,
                sockets: 0,
                events_per_min: None,
                front_per_min: None,
                ..membership::Load::default()
            };
            beat_with(&store, "a", NOW, false, "acme/shop", Some(load)).await;
            put(
                &store,
                "demo/usage/acme/gone/2026-12-27/n-00000000000000000000000000000001",
                "saved",
            )
            .await;
            put(
                &store,
                "demo/apps/acme/shop/current",
                "0123456789abcdef 4\n",
            )
            .await;
            put(&store, "demo/apps/acme/shop/0123456789abcdef/manifest", "m").await;
            put(
                &store,
                "demo/apps/acme/shop/0123456789abcdef/chat.wasm",
                "w",
            )
            .await;
            put(&store, "demo/apps/acme/admin/current", "garbage").await;
            put(&store, "demo/apps/beta/new/fedcba9876543210/manifest", "m").await;
            // Another prefix's app is not listed.
            put(&store, "other/apps/x/y/current", "v 1").await;
        });
        let r = report(store);
        let j = r.to_json();
        assert_eq!(
            j["apps"],
            json!([
                {"app": "acme/admin", "version": null, "seq": null, "actors": null, "front": null, "manifest_format": null, "error": "unreadable current", "rebalance": null, "rebalance_paused": null, "pool_totals": []},
                // An unreadable manifest: not known, and no error.
                {"app": "acme/shop", "version": "0123456789abcdef", "seq": 4, "actors": 7, "front": null, "manifest_format": null, "rebalance": null, "rebalance_paused": null, "pool_totals": []},
                {"app": "beta/new", "version": null, "seq": null, "actors": null, "front": null, "manifest_format": null, "rebalance": null, "rebalance_paused": null, "pool_totals": []},
            ])
        );
        let text = r.to_text();
        assert!(
            text.contains("acme/shop   0123456789abcdef      4    7       -      -       -\n"),
            "{text}"
        );
    }

    #[test]
    fn no_live_node_is_an_error() {
        let empty = report(Arc::new(InMemory::new()));
        assert!(!empty.any_live());
        assert!(empty.warnings()[0].contains("no node has a heartbeat"));
        assert!(empty.to_text().contains("No nodes."));

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(beat(&store, "a", NOW - HORIZON - 1, false, "acme/shop"));
        let r = report(store);
        assert!(!r.any_live());
        assert!(r.warnings()[0].contains("no node is live"));
        assert_eq!(r.to_json()["summary"]["live"], 0);
    }

    #[test]
    fn a_cluster_address_without_a_valid_pin_is_not_tls() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        block_on(async {
            beat(&store, "a", NOW, true, "acme/shop").await;
            put(
                &store,
                "demo/nodes/b",
                &format!("wasmkeep-node 3\nlive i-b\n{NOW}\nb\nhttp://b:8080\n0.0.0\nacme/shop\nhttps://b:7443\nnot-a-pin\n"),
            )
            .await;
        });
        let r = report(store);
        let j = r.to_json();
        assert_eq!(j["nodes"][1]["cluster_address"], "https://b:7443");
        assert_eq!(j["nodes"][1]["tls"], false);
        assert_eq!(j["summary"]["mixed_tls"], true);
        assert!(r.to_text().contains("no pin"), "{}", r.to_text());
    }

    #[test]
    fn ages_read_at_a_glance() {
        assert_eq!(age(850), "850ms");
        assert_eq!(age(4_200), "4.2s");
        assert_eq!(age(12 * 60_000 + 5), "12m");
        assert_eq!(age(3 * 3_600_000), "3h");
        assert_eq!(age(5 * 86_400_000), "5d");
    }
}

#[cfg(test)]
#[tokio::test]
async fn oversized_current_is_reported() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from("apps/t/a/current"),
            bytes::Bytes::from(vec![b'x'; (4 << 20) + 1]).into(),
        )
        .await
        .unwrap();
    let apps = read_apps(&store, "", "memory", None).await.unwrap();
    assert!(apps[0].current.as_ref().unwrap_err().contains("cap"));
}

/// Bound headers and streamed bodies, including stores that understate length.
pub(crate) async fn metadata(
    store: &Arc<dyn ObjectStore>,
    key: &StorePath,
) -> anyhow::Result<bytes::Bytes> {
    Ok(wasmkeep_server::history::get(store, key, None, 4 << 20).await?)
}
pub(crate) async fn current(
    store: &Arc<dyn ObjectStore>,
    app: &StorePath,
) -> anyhow::Result<Option<Current>> {
    match wasmkeep_server::history::get(store, &app.clone().join("current"), None, 4 << 20).await {
        Ok(body) => Current::parse(&body)
            .map(Some)
            .ok_or_else(|| anyhow::anyhow!("unreadable current")),
        Err(wasmkeep_server::history::Error::Missing(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}
pub(crate) async fn manifest(
    store: &Arc<dyn ObjectStore>,
    app: &StorePath,
    version: &str,
) -> anyhow::Result<wasmkeep_server::apps::Manifest> {
    let body = metadata(store, &app.clone().join(version).join("manifest")).await?;
    wasmkeep_server::apps::Manifest::decode(&body)
        .map_err(|why| anyhow::anyhow!("unreadable manifest: {why}"))
}

#[cfg(test)]
mod hostile_metadata {
    use super::*;
    #[derive(Debug)]
    struct HugeMetadata {
        inner: Arc<dyn ObjectStore>,
    }
    impl std::fmt::Display for HugeMetadata {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("huge metadata")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for HugeMetadata {
        async fn put_opts(
            &self,
            _: &StorePath,
            _: object_store::PutPayload,
            _: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            panic!("source PUT")
        }
        async fn put_multipart_opts(
            &self,
            _: &StorePath,
            _: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            panic!("source multipart")
        }
        async fn get_opts(
            &self,
            path: &StorePath,
            opts: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let mut result = self.inner.get_opts(path, opts).await?;
            result.meta.size = 8 << 30;
            result.payload =
                object_store::GetResultPayload::Stream(Box::pin(futures_util::stream::poll_fn(
                    |_| panic!("oversized metadata body must never be polled"),
                )));
            Ok(result)
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        fn delete_stream(
            &self,
            _: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            panic!("source DELETE")
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            _: &StorePath,
            _: &StorePath,
            _: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            panic!("source COPY")
        }
    }

    #[tokio::test]
    async fn huge_current_headers_are_refused_without_polling_body() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        inner
            .put(
                &StorePath::from("apps/t/a/current"),
                bytes::Bytes::new().into(),
            )
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(HugeMetadata { inner });
        let apps = read_apps(&store, "", "memory", None).await.unwrap();
        assert!(apps[0].current.as_ref().unwrap_err().contains("byte cap"));
    }
}

#[cfg(test)]
#[tokio::test]
async fn large_app_listing_is_unbounded_except_for_inspector() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    for i in 0..10_001 {
        store
            .put(
                &StorePath::from(format!("apps/t/a/v/{i}")),
                bytes::Bytes::new().into(),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        read(store.clone(), "", "memory", 0, 0)
            .await
            .unwrap()
            .apps
            .len(),
        1
    );
    let error = match read_bounded(store, "", "memory", 0, 0, 10_000).await {
        Err(error) => error,
        Ok(_) => panic!("inspector bound"),
    };
    assert!(
        error
            .to_string()
            .contains("listing exceeds 10000 object limit")
    );
}

#[cfg(test)]
mod discovery_requests {
    use super::*;
    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<dyn ObjectStore>,
        gets: std::sync::atomic::AtomicUsize,
        lists: std::sync::atomic::AtomicUsize,
        entries: std::sync::atomic::AtomicUsize,
        reverse: bool,
        completed: std::sync::Mutex<Vec<String>>,
        stalls: std::sync::atomic::AtomicUsize,
    }
    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("counting store")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            _: &StorePath,
            _: object_store::PutPayload,
            _: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            panic!("source PUT")
        }
        async fn put_multipart_opts(
            &self,
            _: &StorePath,
            _: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            panic!("source multipart")
        }
        async fn get_opts(
            &self,
            path: &StorePath,
            opts: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self.reverse {
                let rank = path
                    .as_ref()
                    .split('/')
                    .find_map(|part| match part {
                        "a" => Some(3),
                        "b" => Some(2),
                        "c" => Some(1),
                        _ => None,
                    })
                    .unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(rank * 10)).await;
                self.completed.lock().unwrap().push(path.to_string());
            }
            self.inner.get_opts(path, opts).await
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            assert!(
                self.reverse,
                "app discovery must not recursively list {prefix:?}"
            );
            self.inner.list(prefix)
        }

        fn delete_stream(
            &self,
            _: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            panic!("source DELETE")
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.lists
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self
                .stalls
                .try_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |n| n.checked_sub(1),
                )
                .is_ok()
            {
                std::future::pending::<()>().await;
            }
            let listing = self.inner.list_with_delimiter(prefix).await?;
            self.entries.fetch_add(
                listing.common_prefixes.len() + listing.objects.len(),
                std::sync::atomic::Ordering::Relaxed,
            );
            Ok(listing)
        }
        async fn copy_opts(
            &self,
            _: &StorePath,
            _: &StorePath,
            _: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            panic!("source COPY")
        }
    }

    fn wrapped(inner: Arc<dyn ObjectStore>, reverse: bool, stalls: usize) -> Arc<CountingStore> {
        Arc::new(CountingStore {
            inner,
            gets: 0.into(),
            lists: 0.into(),
            entries: 0.into(),
            reverse,
            completed: Default::default(),
            stalls: stalls.into(),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn reverse_reads_keep_all_status_and_directory_outputs_sorted() {
        use wasmkeep_cluster::membership::Directory;
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        // A history beside the old two-field current and format 1 manifest.
        inner
            .put(
                &StorePath::from("changes/t/gone/00000000000000000010-0123456789abcdef"),
                "unreadable".into(),
            )
            .await
            .unwrap();
        for id in ["a", "b", "c"] {
            for (key, body) in [
                (
                    format!("nodes/{id}"),
                    format!(
                        "wasmkeep-node 3\nlive i-{id}\n100\n{id}\nhttp://{id}:8080\n0.9.0\nt/{id}\n"
                    ),
                ),
                (
                    format!("apps/t/{id}/current"),
                    "0123456789abcdef 1\n".into(),
                ),
                (
                    format!("apps/t/{id}/0123456789abcdef/manifest"),
                    "wasmkeep-manifest 1\nclass chat 11\n".into(),
                ),
                (
                    format!("formats/t/{id}/floor"),
                    "wasmkeep-floor 1\n0.9\n".into(),
                ),
            ] {
                inner
                    .put(&StorePath::from(key), bytes::Bytes::from(body).into())
                    .await
                    .unwrap();
            }
        }
        let wrapped = wrapped(inner, true, 0);
        let store: Arc<dyn ObjectStore> = wrapped.clone();
        let report = read(store.clone(), "", "memory", 100, 100).await.unwrap();
        assert_eq!(
            report
                .nodes
                .iter()
                .map(|n| n.info.id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        assert_eq!(
            report
                .apps
                .iter()
                .map(|a| a.name.as_str())
                .collect::<Vec<_>>(),
            ["t/a", "t/b", "t/c"]
        );
        assert_eq!(
            report
                .upgrades
                .iter()
                .map(|a| a.app.as_str())
                .collect::<Vec<_>>(),
            ["t/a", "t/b", "t/c"]
        );
        for prefix in ["nodes/", "apps/", "formats/"] {
            let completed = wrapped.completed.lock().unwrap();
            let paths: Vec<_> = completed
                .iter()
                .filter(|p| p.starts_with(prefix) && !p.ends_with("manifest"))
                .map(String::as_str)
                .collect();
            let expected = match prefix {
                "nodes/" => vec!["nodes/c", "nodes/b", "nodes/a"],
                "apps/" => vec!["apps/t/c/current", "apps/t/b/current", "apps/t/a/current"],
                _ => vec![
                    "formats/t/c/floor",
                    "formats/t/b/floor",
                    "formats/t/a/floor",
                ],
            };
            assert_eq!(paths, expected);
        }
        let bucket = ObjectStoreBucket::new(store, "");
        let keys: Vec<_> = ["nodes/a", "nodes/b", "nodes/c"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        for bodies in [
            bucket.read(&keys).await.unwrap(),
            bucket.list("nodes").await.unwrap(),
        ] {
            assert_eq!(
                bodies
                    .iter()
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>(),
                keys
            );
            for (key, body) in bodies {
                assert_eq!(
                    NodeInfo::decode(&body).unwrap().id,
                    key.strip_prefix("nodes/").unwrap()
                );
            }
        }
    }

    #[tokio::test]
    async fn current_manifest_and_direct_tenant_object_match_bounded_discovery() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        for (key, body) in [
            ("apps/t/a/current", "0123456789abcdef 7\n"),
            (
                "apps/t/a/0123456789abcdef/manifest",
                "wasmkeep-manifest 1\nclass chat 11\n",
            ),
            ("apps/t/x", "file"),
        ] {
            store
                .put(
                    &StorePath::from(key),
                    bytes::Bytes::from_static(body.as_bytes()).into(),
                )
                .await
                .unwrap();
        }
        for max in [None, Some(10)] {
            let apps = read_apps(&store, "", "memory", max).await.unwrap();
            assert_eq!(
                apps.iter().map(|a| a.name.as_str()).collect::<Vec<_>>(),
                ["t/a", "t/x"]
            );
            assert_eq!(apps[0].current.as_ref().unwrap().as_ref().unwrap().seq, 7);
            assert_eq!(apps[0].manifest_format, Some(1));
            assert_eq!(apps[0].front, Some(false));
            assert!(apps[1].current.as_ref().unwrap().is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delimiter_stalls_are_retried_and_eventually_fail() {
        use std::sync::atomic::Ordering;
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let retry = wrapped(inner.clone(), false, 1);
        let store: Arc<dyn ObjectStore> = retry.clone();
        assert!(
            read_apps(&store, "", "memory", None)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(retry.lists.load(Ordering::Relaxed), 2);
        let stalled = wrapped(inner, false, usize::MAX);
        let store: Arc<dyn ObjectStore> = stalled.clone();
        let error = read_apps(&store, "", "memory", None).await.unwrap_err();
        assert!(error.to_string().contains("listing kept stalling"));
        assert_eq!(stalled.lists.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn app_discovery_requests_do_not_grow_with_deployment_history() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for prefix in ["", "demo/nested"] {
            let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let root = StorePath::from(prefix).join("apps");
            for name in ["z/shop", "a/shop", "a/blog"] {
                inner
                    .put(
                        &StorePath::from(format!("{root}/{name}/v0/manifest")),
                        bytes::Bytes::new().into(),
                    )
                    .await
                    .unwrap();
            }
            for history in [0, 2_000] {
                for i in 0..history {
                    inner
                        .put(
                            &StorePath::from(format!("{root}/a/shop/v{i}/component.wasm")),
                            bytes::Bytes::new().into(),
                        )
                        .await
                        .unwrap();
                }
                let counting = Arc::new(CountingStore {
                    inner: Arc::clone(&inner),
                    gets: AtomicUsize::new(0),
                    lists: AtomicUsize::new(0),
                    entries: AtomicUsize::new(0),
                    reverse: false,
                    completed: Default::default(),
                    stalls: AtomicUsize::new(0),
                });
                let store: Arc<dyn ObjectStore> = counting.clone();
                let apps = read_apps(&store, prefix, "memory", None).await.unwrap();
                assert_eq!(
                    apps.iter().map(|app| app.name.as_str()).collect::<Vec<_>>(),
                    ["a/blog", "a/shop", "z/shop"]
                );
                // For the names, and one for each app's certificates.
                assert_eq!(counting.lists.load(Ordering::Relaxed), 3 + 3);
                assert_eq!(counting.entries.load(Ordering::Relaxed), 5);
                assert_eq!(counting.gets.load(Ordering::Relaxed), 3);
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn status_reports_manifest_11_with_tzif1() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let manifest = include_bytes!("../../../scripts/mixed-version/manifest-11-tzif1");
    store
        .put(&StorePath::from("apps/t/a/current"), "v1 1 3\n".into())
        .await
        .unwrap();
    store
        .put(
            &StorePath::from("apps/t/a/v1/manifest"),
            manifest.to_vec().into(),
        )
        .await
        .unwrap();
    store
        .put(
            &StorePath::from("state/t/a/actors/_jobs/nightly/wal/1-1-0.ltx"),
            "data".into(),
        )
        .await
        .unwrap();
    let report = read(store.clone(), "", "memory", 100, 100).await.unwrap();
    assert_eq!(report.apps.len(), 1);
    assert_eq!(report.apps[0].name, "t/a");
    let apps = read_apps(&store, "", "memory", None).await.unwrap();
    assert_eq!(apps[0].manifest_format, Some(11));
}
