//! What a node process shares between the apps it serves (ADR 0038,
//! section 2): the cluster's TLS identity and the trust table built from
//! the heartbeats, the clients to other nodes, and the listing of
//! `nodes/`. Owned by the process ([`crate::Supervisor`]); each app's
//! [`Cluster`] holds it.
//!
//! The first app's cluster builds the transport (the certificate named for
//! the process, or that app's node id); every other app of the process
//! shares it, and must publish the same cluster address under the same
//! bucket prefix. One node id joins a process once at a time.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use wasmkeep_cluster::lease::BucketError;
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::object_store::ObjectStoreBucket;

use super::{Clients, Cluster, ClusterConfig, ClusterPlaintext};
use crate::cluster_tls::{ClusterConnector, ClusterTls};

/// `data` without links, so that one directory has one name; as given if it is not
/// there.
fn real(data: &Path) -> PathBuf {
    std::fs::canonicalize(data).unwrap_or_else(|_| data.to_owned())
}

/// A node process: what its apps share. Made with [`NodeProcess::new`]
/// and given to the app's [`ClusterConfig::process`]; a cluster made
/// without one has a process of its own.
pub struct NodeProcess {
    /// The process's name ([`NodeProcess::named`]): its certificate's, and
    /// `process=` in each of its node ids' heartbeats.
    name: Option<String>,
    transport: Mutex<Option<Arc<Transport>>>,
    /// The node ids whose clusters are in the process now, each with the
    /// number of its place ([`Joined`]).
    joined: Mutex<std::collections::BTreeMap<String, u64>>,
    /// Numbers places, so a place left early is never confused with the
    /// node id's next one.
    places: std::sync::atomic::AtomicU64,
    /// Set by a supervisor serving several apps ([`Self::serve_several`]).
    several: AtomicBool,
    /// The apps it is to serve from each data directory ([`Self::serve_from`]).
    stores: Mutex<std::collections::BTreeMap<PathBuf, std::collections::BTreeSet<String>>>,
}

impl std::fmt::Debug for NodeProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeProcess")
            .field("name", &self.name)
            .field("serves", &self.serving())
            .finish()
    }
}

impl NodeProcess {
    /// A process serving no app yet.
    pub fn new() -> Arc<Self> {
        Self::make(None)
    }

    /// A process named `name` (`[process] id`, ADR 0038): its one
    /// certificate is the process's, named for it, whichever of its apps
    /// made it.
    pub fn named(name: &str) -> Arc<Self> {
        Self::make(Some(name.to_owned()))
    }

    fn make(name: Option<String>) -> Arc<Self> {
        Arc::new(Self {
            name,
            transport: Mutex::new(None),
            joined: Mutex::new(std::collections::BTreeMap::new()),
            places: std::sync::atomic::AtomicU64::new(0),
            several: AtomicBool::new(false),
            stores: Mutex::default(),
        })
    }

    /// Names every app (`tenant/app`) that the process will serve with a witness
    /// store, each with its data directory, before the first of them starts: a
    /// store answers for none before it heard all of its own (ADR 0046, amendment
    /// of 2026-12-27). Without this it waits for those that have opened it.
    pub fn serve_from(&self, apps: impl IntoIterator<Item = (PathBuf, String)>) {
        let mut stores = self.stores.lock().unwrap_or_else(|p| p.into_inner());
        for (data, app) in apps {
            stores.entry(real(&data)).or_default().insert(app);
        }
    }

    /// The apps named for the data directory `data`.
    pub(crate) fn apps_from(&self, data: &Path) -> std::collections::BTreeSet<String> {
        let stores = self.stores.lock().unwrap_or_else(|p| p.into_inner());
        stores.get(&real(data)).cloned().unwrap_or_default()
    }

    /// The process's name, if it has one.
    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Marks the process as serving several apps: its runtimes then require
    /// the sender and the forward proof on every hop (ADR 0038, section 5).
    pub fn serve_several(&self) {
        self.several.store(true, Ordering::Release);
    }

    /// Whether it serves several apps (marked, or several joined now).
    pub(crate) fn several(&self) -> bool {
        self.several.load(Ordering::Acquire)
            || self.joined.lock().unwrap_or_else(|p| p.into_inner()).len() > 1
    }

    /// The name of its certificate, once made: the process's, or the
    /// node id of the app that made it.
    #[cfg(test)]
    pub(crate) fn certificate_name(&self) -> Option<String> {
        self.transport()?.tls.as_ref().map(|t| t.name().to_owned())
    }

    /// The process's cluster TLS identity, once an app's cluster made it.
    pub(crate) fn cluster_tls(&self) -> Option<Arc<ClusterTls>> {
        self.transport
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|t| t.tls.clone())
    }

    /// The node ids whose clusters are in the process now.
    pub fn serving(&self) -> Vec<String> {
        self.joined
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    /// The node id of the first app this process serves now.
    pub fn serves(&self) -> Option<String> {
        self.serving().into_iter().next()
    }

    /// The transport, once an app's cluster made it.
    #[cfg(test)]
    pub(crate) fn transport(&self) -> Option<Arc<Transport>> {
        self.transport
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The transport for the app whose cluster `config` describes: made
    /// from that configuration by the first app, shared by the others;
    /// `nodes` reads the bucket's `nodes/` (the cluster's counted store,
    /// under its prefix). Refuses a node id already in the process, and an
    /// app whose cluster address, plaintext mode or prefix differs from
    /// the transport's. The node id leaves when the guard is dropped.
    pub(crate) fn attach(
        self: &Arc<Self>,
        config: &ClusterConfig,
        nodes: ObjectStoreBucket,
    ) -> Result<(Arc<Transport>, Joined), crate::Error> {
        let mut slot = self.transport.lock().unwrap_or_else(|p| p.into_inner());
        let refuse_plaintext = config.cluster_plaintext == ClusterPlaintext::Refuse;
        let advertise = config.cluster_tls.as_ref().map(|t| t.advertise.clone());
        let transport = match slot.as_ref() {
            Some(t) => {
                let same_address = t.tls.as_ref().map(|tls| tls.advertise().to_owned())
                    == advertise
                        .as_ref()
                        .map(|a| a.trim_end_matches('/').to_owned());
                if !same_address
                    || t.refuse_plaintext != refuse_plaintext
                    || t.prefix != config.prefix
                {
                    return Err(crate::Error::Config(format!(
                        "node {} does not share this process's cluster listener, plaintext mode \
                         and bucket prefix: the apps of one process share them",
                        config.node_id
                    )));
                }
                Arc::clone(t)
            }
            None => {
                if refuse_plaintext && config.cluster_tls.is_none() {
                    return Err(crate::Error::ClusterTls(
                        "refusing plain HTTP between nodes needs a cluster listener".into(),
                    ));
                }
                let tls = match &config.cluster_tls {
                    Some(t) => Some(Arc::new(
                        ClusterTls::generate(
                            self.name.as_deref().unwrap_or(&config.node_id),
                            &t.advertise,
                        )
                        .map_err(crate::Error::ClusterTls)?,
                    )),
                    None => None,
                };
                let connector = ClusterConnector::new(tls.clone(), refuse_plaintext);
                let t = Arc::new(Transport {
                    polls: Default::default(),
                    ending_marks: Default::default(),
                    tls,
                    refuse_plaintext,
                    prefix: config.prefix.clone(),
                    clients: RwLock::new(Clients::new(&connector)),
                    connector,
                    nodes,
                    live: RwLock::default(),
                    heard: Mutex::default(),
                    notes: std::sync::atomic::AtomicU64::new(0),
                    hears_anew: tokio::sync::Mutex::default(),
                    #[cfg(test)]
                    heard_anew: std::sync::atomic::AtomicU64::new(0),
                    keep_gone_ms: std::sync::atomic::AtomicU64::new(0),
                    lease_reads: Arc::new(
                        wasmkeep_cluster::node_lease::NewestReads::new()
                            .with_report(report_lease_read),
                    ),
                    fence_turns: Mutex::default(),
                    instances: Mutex::default(),
                    rounds: wasmkeep_cluster::membership::SharedReads::new(),
                    round_joined: Arc::new(tokio::sync::Notify::new()),
                    round: Mutex::default(),
                    landed: tokio::sync::watch::Sender::new(0),
                    early_ended: tokio::sync::watch::Sender::new(0),
                    round_task: Mutex::default(),
                });
                // The process's rounds of heartbeat reads: its own task,
                // held by no runtime (ADR 0020, amendment of 2026-12-18).
                let task = tokio::spawn(super::view::round_loop(Arc::downgrade(&t)));
                *t.round_task.lock().unwrap_or_else(|p| p.into_inner()) = Some(task.abort_handle());
                *slot = Some(Arc::clone(&t));
                t
            }
        };
        let mut joined = self.joined.lock().unwrap_or_else(|p| p.into_inner());
        if joined.contains_key(&config.node_id) {
            return Err(crate::Error::Config(format!(
                "node {} already runs in this process",
                config.node_id
            )));
        }
        let place = self.places.fetch_add(1, Ordering::Relaxed);
        joined.insert(config.node_id.clone(), place);
        Ok((
            transport,
            Joined {
                process: Arc::clone(self),
                node: config.node_id.clone(),
                place,
            },
        ))
    }
}

/// A node id's place in its process; it leaves when this is dropped.
#[derive(Debug)]
pub(crate) struct Joined {
    process: Arc<NodeProcess>,
    node: String,
    place: u64,
}

impl Joined {
    /// Whether this place is still the node id's in the process: false
    /// once it left (a stopped runtime).
    pub(crate) fn current(&self) -> bool {
        self.process
            .joined
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&self.node)
            == Some(&self.place)
    }

    /// The process.
    pub(crate) fn process(&self) -> &Arc<NodeProcess> {
        &self.process
    }

    /// Leaves the process now (a stopped runtime, ADR 0038, section 3);
    /// again when dropped, which then does nothing.
    pub(crate) fn leave(&self) {
        let mut joined = self
            .process
            .joined
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if joined.get(&self.node) == Some(&self.place) {
            joined.remove(&self.node);
        }
    }
}

impl Drop for Joined {
    fn drop(&mut self) {
        self.leave();
    }
}

/// The process's transport to other nodes, and its view of `nodes/`.
pub(crate) struct Transport {
    pub(super) polls: super::periodic::Polls,
    /// Only one app may recheck and delete stale marks at a time.
    pub(super) ending_marks: tokio::sync::Mutex<()>,
    /// Refuse mode (ADR 0011, phase B), as its first app chose it.
    refuse_plaintext: bool,
    /// The bucket prefix its apps share.
    prefix: String,
    /// The process's TLS identity and its peers' pins, with a cluster
    /// listener (ADR 0011).
    pub(crate) tls: Option<Arc<ClusterTls>>,
    /// The clients to other nodes; replaced (with empty connection pools)
    /// when a peer's cluster address changes hands, so a connection pooled
    /// to its previous holder is never used again.
    clients: RwLock<Arc<Clients>>,
    pub(crate) connector: ClusterConnector,
    /// The bucket, for `nodes/`.
    nodes: ObjectStoreBucket,
    /// The live nodes as every runtime of the process last listed them:
    /// each one's app, and until when its heartbeat is live (ms). The
    /// sender of a hop is checked against it, as its pin is against the
    /// process's pins (ADR 0038, section 5).
    live: RwLock<std::collections::HashMap<String, (String, u64)>>,
    /// Each node's heartbeat as last read by any app of the process (a
    /// listing or one read of its object; `None`: found gone), with when
    /// that read was issued (ADR 0020, amendment of 2026-11-20). The read
    /// issued last wins, whichever lands last, so a body read earlier never
    /// undoes a fence or a new key read since, by this app or another. A
    /// read that fails changes nothing: its node stays as last read,
    /// trusted until that heartbeat's own horizon and no longer.
    heard: Mutex<Heard>,
    /// How many times `heard` was written: a runtime whose view was made at this count has all
    /// that is in it. Moved under its lock.
    notes: std::sync::atomic::AtomicU64,
    /// One listing at a time that an app's encryption asks for, for all apps that wait for one
    /// ([`Cluster::hears_since`]): when the last one began, and whether it was read.
    pub(super) hears_anew: tokio::sync::Mutex<Option<(std::time::Instant, bool)>>,
    /// How many of them began.
    #[cfg(test)]
    pub(super) heard_anew: std::sync::atomic::AtomicU64,
    /// How long (ms) a node found gone stays in `heard` as gone: longer
    /// than any read of the process's apps may take, so that a read issued
    /// before lands while it is still remembered (the most any app asked,
    /// [`Transport::keep_gone_for`]). Zero: for ever.
    keep_gone_ms: std::sync::atomic::AtomicU64,
    /// The newest body of each node's lease that any read of the process
    /// found, heartbeat reads and the reads that judge an ownership record
    /// alike: never moved back by a later read (ADR 0020, amendment on
    /// lease reads). Every app's ownership records are judged against it,
    /// so a stale read is read again instead of freeing a record.
    pub(super) lease_reads: Arc<wasmkeep_cluster::node_lease::NewestReads>,
    /// For each node that an app of this process looked to fence: the turn to do so,
    /// and the lease (its instance and date) that one of them fenced last.
    fence_turns: Mutex<std::collections::HashMap<String, FenceTurn>>,
    /// The instances each node id ran under in this process, one runtime
    /// after another ([`Transport::note_instance`]): a heartbeat of an
    /// earlier one is a stopped predecessor's, never a twin's.
    instances: Mutex<std::collections::HashMap<String, Vec<String>>>,
    /// The runtimes the process's rounds of heartbeat reads apply to
    /// (ADR 0020, amendment of 2026-12-18): one task of the process
    /// ([`super::view::round_loop`]) reads each node once a round for all
    /// of them, and every read of the process is applied to each.
    pub(super) rounds: wasmkeep_cluster::membership::SharedReads<std::sync::Weak<Cluster>>,
    /// Wakes the rounds when a runtime joins.
    pub(super) round_joined: Arc<tokio::sync::Notify>,
    /// The rounds as they go ([`RoundState`]).
    round: Mutex<RoundState>,
    /// Counts the rounds landed: each runtime plans its early reads again
    /// from the trust each one renewed.
    landed: tokio::sync::watch::Sender<u64>,
    /// Counts the early reads of the process that ended: a runtime that
    /// waited for another's ([`wasmkeep_cluster::membership::EarlyReads`])
    /// plans again.
    early_ended: tokio::sync::watch::Sender<u64>,
    /// The task of the rounds ([`super::view::round_loop`]), ended with
    /// the transport.
    round_task: Mutex<Option<tokio::task::AbortHandle>>,
}

impl Drop for Transport {
    fn drop(&mut self) {
        // The rounds wait for a runtime to join while none is: they end
        // here, not on their next wake.
        if let Some(task) = self
            .round_task
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            task.abort();
        }
    }
}

/// The process's rounds of heartbeat reads as they go.
#[derive(Debug, Default)]
struct RoundState {
    /// When the next round is issued.
    next: Option<tokio::time::Instant>,
    /// Last round issue, batch of reads landing, or round completion.
    progress_at: Option<tokio::time::Instant>,
    /// Whether the last round's reads all answered.
    failed: bool,
}

/// Counts what the process's newest lease reads report. Each kind is logged
/// at most once per [`LEASE_READ_WARN_MS`]; reads crossing a known fence are
/// debug events, with a separate limit so they do not suppress stale warnings.
fn report_lease_read(event: &wasmkeep_cluster::node_lease::ReadEvent) {
    use std::sync::atomic::{AtomicU64, Ordering};
    use wasmkeep_cluster::node_lease::{BehindReason, ReadEvent};
    static WARNED: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
    let m = &crate::metrics::METRICS;
    let (counter, slot) = match event {
        ReadEvent::Behind {
            reason: BehindReason::FenceCrossing,
            ..
        } => (None, 3),
        ReadEvent::Behind { .. } => (Some(&m.lease_reads_behind), 0),
        ReadEvent::Exhausted { .. } => (Some(&m.lease_reads_stale), 1),
        ReadEvent::Unpinned { .. } => (Some(&m.lease_reads_unpinned), 2),
    };
    if let Some(counter) = counter {
        crate::metrics::inc(counter);
    }
    let now = crate::cluster_tls::now_ms();
    let last = WARNED[slot].load(Ordering::Relaxed);
    if now.saturating_sub(last) < LEASE_READ_WARN_MS
        || WARNED[slot]
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    match event {
        ReadEvent::Behind {
            node,
            held_ms,
            read_ms,
            reason: BehindReason::FenceCrossing,
        } => tracing::debug!(
            node = %node,
            held_written_at_ms = held_ms,
            read_written_at_ms = read_ms,
            "a live node lease read precedes a known fence of the same instance and date; reading it again"
        ),
        ReadEvent::Behind {
            node,
            held_ms,
            read_ms,
            ..
        } => tracing::warn!(
            node = %node,
            held_written_at_ms = held_ms,
            read_written_at_ms = read_ms,
            "a node lease read returned an older or superseded body (a stale read); reading it again"
        ),
        ReadEvent::Exhausted { node } => tracing::warn!(
            node = %node,
            "every read of a node lease was behind the newest known state: the acquisition is refused for now (ADR 0020, lease reads)"
        ),
        ReadEvent::Unpinned {
            node,
            held_ms,
            read_ms,
            ..
        } => tracing::warn!(
            node = %node,
            held_written_at_ms = held_ms,
            read_written_at_ms = read_ms,
            "no read confirmed a node lease body for ttl plus grace: the newest older body read meanwhile now counts as its newest (a clock ahead or stepped back)"
        ),
    }
}

/// At most one log of each kind per this long (ms).
const LEASE_READ_WARN_MS: u64 = 10_000;

/// [`Transport::note_heartbeats`]'s state.
#[derive(Debug, Default)]
struct Heard {
    /// Each node's heartbeat as last read, with when that read was issued.
    bodies: std::collections::HashMap<String, (std::time::Instant, Option<NodeInfo>)>,
    /// When the process first read each node's current heartbeat.
    first_seen: wasmkeep_cluster::membership::FirstSeen,
    /// The last listing of all nodes: when it was issued, and the note that it was.
    listed: Option<(std::time::Instant, u64)>,
}

/// Heartbeats just read, to record ([`Transport::note_heartbeats`]).
pub(super) enum Heartbeats {
    /// A listing of `nodes/`: every node there is.
    Listed(Vec<NodeInfo>),
    /// Reads of some nodes' objects, each with what it found.
    Read(Vec<(String, HeartbeatRead)>),
}

/// See [`Transport::fence_turn`].
type FenceTurn = Arc<tokio::sync::Mutex<Option<OwnFence>>>;

/// A fence of this process that landed.
#[derive(Debug, Clone)]
pub(super) struct OwnFence {
    instance: String,
    written_at_ms: u64,
    at: std::time::Instant,
}

impl OwnFence {
    /// Now, of the lease that `instance` wrote at `written_at_ms`.
    pub(super) fn landed(instance: String, written_at_ms: u64) -> Self {
        Self {
            instance,
            written_at_ms,
            at: std::time::Instant::now(),
        }
    }

    /// Whether that lease needs no look now. Not for good: once an operator removed the
    /// fence, a write of the dead process may land over the absence, late and a second time.
    /// None is under way any more after [`UNRESOLVED_WAIT_MS`], so what lies there then is
    /// to be fenced.
    ///
    /// [`UNRESOLVED_WAIT_MS`]: wasmkeep_cluster::node_lease::UNRESOLVED_WAIT_MS
    pub(super) fn still_ends(&self, instance: &str, written_at_ms: u64) -> bool {
        let known_for =
            std::time::Duration::from_millis(wasmkeep_cluster::node_lease::UNRESOLVED_WAIT_MS);
        self.instance == instance
            && self.written_at_ms == written_at_ms
            && self.at.elapsed() < known_for
    }
}

impl Transport {
    /// The turn to fence `node`, one for the apps of this process, with the lease that
    /// one of them fenced last.
    pub(super) fn fence_turn(&self, node: &str) -> FenceTurn {
        let mut turns = self.fence_turns.lock().unwrap_or_else(|p| p.into_inner());
        // Names that come once: those nobody uses go, when they are many.
        if turns.len() >= 1_024 {
            turns.retain(|_, turn| Arc::strong_count(turn) > 1);
        }
        Arc::clone(turns.entry(node.to_owned()).or_default())
    }

    /// As if every fence of this process had landed `by` earlier.
    #[cfg(test)]
    pub(super) async fn age_fences(&self, by: std::time::Duration) {
        let turns: Vec<FenceTurn> = {
            let turns = self.fence_turns.lock().unwrap_or_else(|p| p.into_inner());
            turns.values().cloned().collect()
        };
        for turn in turns {
            if let Some(fence) = turn.lock().await.as_mut() {
                fence.at -= by;
            }
        }
    }

    /// When the process's next round of heartbeat reads is issued, if it
    /// is still to come.
    pub(super) fn next_round(&self) -> Option<tokio::time::Instant> {
        let next = self.round.lock().unwrap_or_else(|p| p.into_inner()).next;
        next.filter(|n| *n > tokio::time::Instant::now())
    }

    /// A round issued now, the next one at `next`.
    pub(super) fn round_issued(&self, next: tokio::time::Instant) {
        let mut round = self.round.lock().unwrap_or_else(|p| p.into_inner());
        round.next = Some(next);
        round.progress_at = Some(tokio::time::Instant::now());
    }

    /// The next round moved to `next` (a runtime with a shorter period
    /// joined).
    pub(super) fn round_moved(&self, next: tokio::time::Instant) {
        self.round.lock().unwrap_or_else(|p| p.into_inner()).next = Some(next);
    }

    /// The round landed; `ok` if every read answered.
    pub(super) fn round_landed(&self, ok: bool) {
        {
            let mut round = self.round.lock().unwrap_or_else(|p| p.into_inner());
            round.failed = !ok;
            round.progress_at = Some(tokio::time::Instant::now());
        }
        self.landed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// A shared round may take several batches at the concurrency cap.
    pub(super) fn round_progress(&self) {
        self.round
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .progress_at = Some(tokio::time::Instant::now());
    }

    /// Milliseconds since the shared rounds last made progress, if ever.
    pub(super) fn rounds_quiet_ms(&self) -> Option<u64> {
        let round = self.round.lock().unwrap_or_else(|p| p.into_inner());
        let last = round.progress_at?;
        Some(u64::try_from(last.elapsed().as_millis()).unwrap_or(u64::MAX))
    }

    /// The early reads of `read` ended, those of `failed` without an
    /// answer ([`wasmkeep_cluster::membership::SharedReads::early_reads_ended`]).
    pub(super) fn early_reads_ended(&self, read: &[String], failed: &[String]) {
        self.rounds.early_reads_ended(read, failed);
        self.early_ended.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Changes each time early reads of the process end.
    pub(super) fn early_reads_watch(&self) -> tokio::sync::watch::Receiver<u64> {
        self.early_ended.subscribe()
    }

    /// Changes each time a round lands ([`Self::round_landed`]).
    pub(super) fn rounds_landed(&self) -> tokio::sync::watch::Receiver<u64> {
        self.landed.subscribe()
    }

    /// Ends the process's rounds, as a panic in them would.
    #[cfg(test)]
    pub(super) fn end_rounds(&self) {
        if let Some(task) = self
            .round_task
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            task.abort();
        }
    }

    /// Whether the last round's reads all answered (true before any).
    pub(super) fn last_round_ok(&self) -> bool {
        !self.round.lock().unwrap_or_else(|p| p.into_inner()).failed
    }

    /// Notes that a runtime of node `id` runs under `instance` in this
    /// process. Its runtimes run one at a time (a node id joins the process
    /// once), so every earlier instance noted for `id` has stopped.
    pub(super) fn note_instance(&self, id: &str, instance: &str) {
        let mut instances = self.instances.lock().unwrap_or_else(|p| p.into_inner());
        let ran = instances.entry(id.to_owned()).or_default();
        if !ran.iter().any(|i| i == instance) {
            ran.push(instance.to_owned());
            // The last few: an older one's heartbeat was replaced since.
            if ran.len() > 16 {
                ran.remove(0);
            }
        }
    }

    /// Whether node `id` ran under `instance` in this process.
    pub(super) fn ran_here(&self, id: &str, instance: &str) -> bool {
        self.instances
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .is_some_and(|ran| ran.iter().any(|i| i == instance))
    }

    /// Records heartbeats read by a listing or reads issued at `issued`,
    /// then runs `apply` on the result while still holding it, so that two
    /// apps of the process never apply their views out of order (each
    /// applies the newest the process has):
    ///
    /// - a node's entry is replaced only by a read issued later than the
    ///   one it holds, and a listing marks the nodes it leaves out gone;
    /// - never by a `live` body of the instance a held `fenced` or
    ///   `released` body names: that process cannot write again, so such a
    ///   body was served before the fence or the release landed, however
    ///   late its read was issued;
    /// - each heartbeat is judged by its `written_at`, or by when the
    ///   process first read it if that is earlier (a clock ahead,
    ///   [`wasmkeep_cluster::membership::FirstSeen`]): the same for every
    ///   app, and kept while the process runs (a restart of the process
    ///   starts it again).
    ///
    /// `apply` gets every node as last read (by id), the same judged, and
    /// the nodes this call replaced. `lease` is the app's lease, whose skew
    /// orders a created fence in the newest lease bodies read
    /// ([`wasmkeep_cluster::node_lease::older_than`]).
    pub(super) fn note_heartbeats<R>(
        &self,
        read: Heartbeats,
        issued: std::time::Instant,
        lease: &wasmkeep_cluster::lease::LeaseConfig,
        apply: impl FnOnce(&[NodeInfo], &[NodeInfo], &[String]) -> R,
    ) -> R {
        let now = crate::cluster_tls::now_ms();
        // Whatever the issue order below: the newest lease bodies seen
        // only move forward.
        let observe = |id: &str, n: &NodeInfo| {
            if let Some(state) = n.lease {
                self.lease_reads.observe_at(
                    id,
                    &wasmkeep_cluster::node_lease::NodeLeaseObject {
                        state,
                        instance: n.instance.clone(),
                        written_at_ms: n.written_at_ms,
                    },
                    Some(now),
                    lease,
                );
            }
        };
        match &read {
            Heartbeats::Listed(listed) => listed.iter().for_each(|n| observe(&n.id, n)),
            Heartbeats::Read(reads) => {
                for (id, r) in reads {
                    match r {
                        HeartbeatRead::Found(n) => observe(id, n),
                        // A current answer: the newest lease body held for
                        // it is not merely pinned by its date.
                        HeartbeatRead::Gone => self.lease_reads.gone_at(id, now, lease),
                        HeartbeatRead::Failed(_) => {}
                    }
                }
            }
        }
        let mut heard = self.heard.lock().unwrap_or_else(|p| p.into_inner());
        let note = self
            .notes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        if matches!(read, Heartbeats::Listed(_)) && heard.listed.is_none_or(|(at, _)| at <= issued)
        {
            heard.listed = Some((issued, note));
        }
        let Heard {
            bodies, first_seen, ..
        } = &mut *heard;
        let stopped_instance = |held: Option<&(std::time::Instant, Option<NodeInfo>)>| {
            held.and_then(|(_, b)| b.as_ref())
                .filter(|b| {
                    matches!(
                        b.lease,
                        Some(
                            wasmkeep_cluster::node_lease::NodeState::Fenced
                                | wasmkeep_cluster::node_lease::NodeState::Released
                        )
                    )
                })
                .and_then(|b| b.instance.clone())
        };
        let mut put = |id: String, body: Option<NodeInfo>| {
            let held = bodies.get(&id);
            if held.is_some_and(|(at, _)| *at > issued) {
                return false;
            }
            let stale_live = body.as_ref().is_some_and(|b| {
                b.lease == Some(wasmkeep_cluster::node_lease::NodeState::Live)
                    && b.instance.is_some()
                    && stopped_instance(held) == b.instance
            });
            if stale_live {
                return false;
            }
            bodies.insert(id, (issued, body));
            true
        };
        let mut fresh = Vec::new();
        match read {
            Heartbeats::Listed(listed) => {
                let mut listed_ids = std::collections::HashSet::new();
                for n in listed {
                    let id = n.id.clone();
                    listed_ids.insert(id.clone());
                    if put(id.clone(), Some(n)) {
                        fresh.push(id);
                    }
                }
                drop(put);
                // A node already found gone keeps when it was found so:
                // a listing that leaves it out again tells nothing new, and
                // must not keep it remembered for ever.
                let gone: Vec<String> = bodies
                    .iter()
                    .filter(|(id, (_, body))| body.is_some() && !listed_ids.contains(*id))
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in gone {
                    if bodies.get(&id).is_some_and(|(at, _)| *at <= issued) {
                        bodies.insert(id, (issued, None));
                    }
                }
                // A node this listing leaves out is gone to the newest
                // lease reads, unless a read issued after it found a body:
                // its entry is kept however long it stays gone (a removed
                // lease's stale bodies stay behind, ADR 0020, amendment of
                // 2026-11-30).
                self.lease_reads.listed(
                    |id| {
                        listed_ids.contains(id)
                            || bodies
                                .get(id)
                                .is_some_and(|(at, body)| body.is_some() && *at > issued)
                    },
                    now,
                    lease,
                );
            }
            Heartbeats::Read(reads) => {
                for (id, read) in reads {
                    match read {
                        HeartbeatRead::Found(n) => {
                            if put(id.clone(), Some(*n)) {
                                fresh.push(id);
                            }
                        }
                        HeartbeatRead::Gone => {
                            put(id, None);
                        }
                        HeartbeatRead::Failed(_) => {}
                    }
                }
                drop(put);
            }
        }
        // A node found gone is remembered only while a read issued before
        // that could still land: none takes longer than `keep_gone_ms`.
        let keep = self.keep_gone_ms.load(std::sync::atomic::Ordering::Relaxed);
        if keep > 0 {
            let keep = std::time::Duration::from_millis(keep);
            bodies.retain(|_, (at, body)| {
                body.is_some() || issued.saturating_duration_since(*at) <= keep
            });
        }
        let mut all: Vec<NodeInfo> = bodies.values().filter_map(|(_, b)| b.clone()).collect();
        all.sort_by(|a, b| a.id.cmp(&b.id));
        first_seen.retain(|id| all.iter().any(|n| n.id == id));
        let judged: Vec<NodeInfo> = all
            .iter()
            .map(|n| {
                let mut n = n.clone();
                n.written_at_ms = first_seen.written_at(&n.id, n.written_at_ms, now);
                n
            })
            .collect();
        apply(&all, &judged, &fresh)
    }

    /// Node ids found gone are remembered at least `keep` (an app's
    /// longest read, twice).
    pub(super) fn keep_gone_for(&self, keep: std::time::Duration) {
        self.keep_gone_ms.fetch_max(
            u64::try_from(keep.as_millis()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Which note of the heartbeats is the last ([`Self::notes`]).
    pub(super) fn notes(&self) -> u64 {
        self.notes.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether all nodes that there are were listed since `at`, by a listing that is in a view
    /// made at `note`. A node that took another's place is known by nothing else.
    pub(super) fn listed_since(&self, at: std::time::Instant, note: u64) -> bool {
        let heard = self.heard.lock().unwrap_or_else(|p| p.into_inner());
        let listed = heard.listed;
        listed.is_some_and(|(issued, listed)| issued >= at && note >= listed)
    }

    /// The nodes whose heartbeat as last read may still be written to: not
    /// gone, and not `released` or `fenced` (that instance never writes
    /// again). What a round reads by key.
    pub(super) fn heard_writers(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .heard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .bodies
            .iter()
            .filter(|(_, (_, body))| {
                body.as_ref().is_some_and(|b| {
                    !matches!(
                        b.lease,
                        Some(
                            wasmkeep_cluster::node_lease::NodeState::Released
                                | wasmkeep_cluster::node_lease::NodeState::Fenced
                        )
                    )
                })
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    /// The node ids in the heartbeats as last read, gone ones included.
    #[cfg(test)]
    pub(super) fn heard_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .heard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .bodies
            .keys()
            .cloned()
            .collect();
        ids.sort();
        ids
    }

    /// Node `id`'s heartbeat as last read.
    #[cfg(test)]
    pub(super) fn heard_body(&self, id: &str) -> Option<NodeInfo> {
        self.heard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .bodies
            .get(id)
            .and_then(|(_, b)| b.clone())
    }

    /// The clients to other nodes, as they are now.
    pub(super) fn clients(&self) -> Arc<Clients> {
        Arc::clone(&self.clients.read().unwrap_or_else(|p| p.into_inner()))
    }

    /// Renews the trust table from the live `nodes` (their pins trusted
    /// for `horizon_ms` after their heartbeat was written); when an
    /// address changed hands (or its node left), drops every pooled
    /// connection, so none to a previous holder is used. `all`: every node
    /// as last read; a live sender none of them names any more (its object
    /// is gone) is dropped at once, as its pins are, rather than at its
    /// horizon.
    pub(super) fn refresh_trust(&self, nodes: &[NodeInfo], all: &[NodeInfo], horizon_ms: u64) {
        {
            let now = crate::cluster_tls::now_ms();
            let mut live = self.live.write().unwrap_or_else(|p| p.into_inner());
            for n in nodes {
                let until = n.written_at_ms.saturating_add(horizon_ms);
                let at = live.entry(n.id.clone()).or_insert((n.app.clone(), 0));
                if until >= at.1 {
                    *at = (n.app.clone(), until);
                }
            }
            // `u64::MAX`: a test's peer ([`Self::live_for_tests`]).
            live.retain(|id, (_, until)| {
                (cfg!(test) && *until == u64::MAX)
                    || (*until >= now && all.iter().any(|n| n.id == *id))
            });
        }
        if let Some(tls) = &self.tls {
            tls.forget_gone(all);
        }
        if let Some(tls) = &self.tls
            && tls.refresh(nodes, horizon_ms)
        {
            *self.clients.write().unwrap_or_else(|p| p.into_inner()) =
                Clients::new(&self.connector);
        }
    }

    /// The app of node `id`, if a runtime of the process last listed it live.
    pub(super) fn live_app(&self, id: &str) -> Option<String> {
        let now = crate::cluster_tls::now_ms();
        self.live
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .filter(|(_, until)| *until >= now)
            .map(|(app, _)| app.clone())
    }

    /// Tests: node `id` of `app` live for good ([`Self::live_app`]).
    #[cfg(test)]
    pub(super) fn live_for_tests(&self, id: &str, app: &str) {
        self.live
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id.to_owned(), (app.to_owned(), u64::MAX));
    }

    /// Every readable heartbeat under `nodes/`, live or not, sorted by id:
    /// one listing.
    pub(super) async fn list_nodes(&self) -> Result<Vec<NodeInfo>, BucketError> {
        wasmkeep_cluster::membership::all_heartbeats(&self.nodes).await
    }

    /// The heartbeats of the nodes `ids` names, read at once, at most
    /// [`HEARTBEAT_READ_CONCURRENCY`] in flight, each within `attempt` (ADR
    /// 0020, amendments of 2026-11-20 and 2026-11-24): one slow or hung
    /// read costs one attempt, not the others' reads. Each with what its
    /// read found, in the order given, once all have landed.
    #[cfg(test)]
    pub(super) async fn read_each(
        &self,
        ids: &[String],
        attempt: std::time::Duration,
    ) -> Vec<(String, HeartbeatRead)> {
        use futures_util::StreamExt as _;
        let mut landed: Vec<Landed> = self.read_stream(ids, attempt).collect().await;
        landed.sort_by_key(|l| ids.iter().position(|id| *id == l.id));
        landed.into_iter().map(|l| (l.id, l.read)).collect()
    }

    /// [`Self::read_each`]'s reads, each as it lands, in whatever order:
    /// a hung read holds up no other, and the next read is sent as soon
    /// as any read in flight lands, so what answered can be applied at once.
    pub(super) fn read_stream(
        &self,
        ids: &[String],
        attempt: std::time::Duration,
    ) -> impl futures_util::Stream<Item = Landed> + use<> {
        use futures_util::StreamExt as _;
        // Owned, each its own future, collected first: nothing borrowed is
        // held across the reads. Each read's attempt starts when it is
        // sent.
        let reads: Vec<_> = ids
            .iter()
            .map(|id| {
                let (nodes, id) = (self.nodes.clone(), id.clone());
                async move {
                    let sent = std::time::Instant::now();
                    let (id, read) = read_one(nodes, id, attempt).await;
                    Landed {
                        sent,
                        took: sent.elapsed(),
                        id,
                        read,
                    }
                }
            })
            .collect();
        futures_util::stream::iter(reads).buffer_unordered(HEARTBEAT_READ_CONCURRENCY)
    }
}

/// One heartbeat read that landed ([`Transport::read_stream`]).
pub(super) struct Landed {
    /// When it was sent, and how long it took.
    pub(super) sent: std::time::Instant,
    pub(super) took: std::time::Duration,
    pub(super) id: String,
    pub(super) read: HeartbeatRead,
}

/// The most heartbeat reads a round has in flight at once: a round of a
/// prefix with many nodes does not send a GET (and open a connection) per
/// node in one burst. Twice what a listing's reads use. Reads land in any
/// order, and a new one is sent as each lands, so hung reads do not queue
/// behind one another.
pub(super) const HEARTBEAT_READ_CONCURRENCY: usize = 32;

/// One read of node `id`'s heartbeat, within `attempt`.
async fn read_one(
    nodes: ObjectStoreBucket,
    id: String,
    attempt: std::time::Duration,
) -> (String, HeartbeatRead) {
    let started = std::time::Instant::now();
    let keys = [id];
    let read = tokio::time::timeout(
        attempt,
        wasmkeep_cluster::membership::heartbeats_of(&nodes, &keys),
    )
    .await;
    crate::metrics::METRICS
        .heartbeat_read_ms
        .observe(started.elapsed());
    let [id] = keys;
    let read = match read {
        Ok(Ok(found)) => match found.into_iter().find(|n| n.id == id) {
            Some(n) => HeartbeatRead::Found(Box::new(n)),
            None => HeartbeatRead::Gone,
        },
        Ok(Err(e)) => HeartbeatRead::Failed(e.to_string()),
        Err(_) => HeartbeatRead::Failed(format!("no answer within {attempt:?}")),
    };
    (id, read)
}

/// What one read of a node's heartbeat object found.
#[derive(Debug, Clone)]
pub(super) enum HeartbeatRead {
    /// Its heartbeat.
    Found(Box<NodeInfo>),
    /// No object (`cluster forget`), or one this version cannot read: no
    /// longer a node, as a listing would leave it out.
    Gone,
    /// No answer in time, or an error: what was last read of it stands.
    Failed(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStore;
    use wasmkeep_cluster::state_root::StateRoot;

    use crate::cluster::Cluster;

    #[test]
    fn a_crossed_fence_is_debug_and_does_not_hide_a_stale_read_warning() {
        use wasmkeep_cluster::node_lease::{BehindReason, ReadEvent};
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(log.reopen().unwrap())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let counter = &crate::metrics::METRICS.lease_reads_behind;
        let before = counter.load(std::sync::atomic::Ordering::Relaxed);
        for reason in [
            BehindReason::FenceCrossing,
            BehindReason::OlderOrSuperseded,
            BehindReason::FenceCrossing,
        ] {
            report_lease_read(&ReadEvent::Behind {
                node: "b".into(),
                held_ms: 21_000,
                read_ms: 21_000,
                reason,
            });
        }
        assert_eq!(
            counter.load(std::sync::atomic::Ordering::Relaxed),
            before + 1
        );
        let logged = std::fs::read_to_string(log.path()).unwrap();
        let lines: Vec<_> = logged.lines().collect();
        assert_eq!(lines.len(), 2, "{logged}");
        assert!(
            lines[0].contains("DEBUG") && lines[0].contains("known fence"),
            "{logged}"
        );
        assert!(
            lines[1].contains("WARN") && lines[1].contains("older or superseded"),
            "{logged}"
        );
    }

    fn config(id: &str, store: &Arc<dyn ObjectStore>, process: &Arc<NodeProcess>) -> ClusterConfig {
        let mut config =
            ClusterConfig::over_one_client(id, format!("http://{id}"), Arc::clone(store));
        config.process = Some(Arc::clone(process));
        config
    }

    /// Two data directories have two stores, and a link to one is that one.
    #[cfg(unix)]
    #[test]
    fn a_process_knows_the_apps_of_each_data_directory() {
        let dir = tempfile::tempdir().unwrap();
        let (one, two) = (dir.path().join("one"), dir.path().join("two"));
        std::fs::create_dir(&one).unwrap();
        std::fs::create_dir(&two).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&one, &link).unwrap();
        let process = NodeProcess::new();
        assert!(process.apps_from(&one).is_empty());
        process.serve_from([
            (one.clone(), "t/a".to_owned()),
            (link.clone(), "t/b".to_owned()),
            (two.clone(), "t/c".to_owned()),
        ]);
        let apps = |data| process.apps_from(data).into_iter().collect::<Vec<_>>();
        assert_eq!(apps(&one), ["t/a", "t/b"]);
        assert_eq!(apps(&link), ["t/a", "t/b"]);
        assert_eq!(apps(&two), ["t/c"]);
    }

    #[tokio::test]
    async fn the_certificate_is_named_for_the_process() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let tls = |id: &str, process: &Arc<NodeProcess>| {
            let mut c = config(id, &store, process);
            c.cluster_tls = Some(crate::cluster::ClusterTlsConfig::new("https://n.test:7443"));
            c
        };
        let named = NodeProcess::named("edge-1");
        Cluster::new(&tls("shop-1", &named), &StateRoot::new("", "acme", "shop")).unwrap();
        assert_eq!(named.certificate_name().as_deref(), Some("edge-1"));
        // Unnamed (`serve --app`): the app's node id, as before.
        let unnamed = NodeProcess::new();
        Cluster::new(
            &tls("shop-2", &unnamed),
            &StateRoot::new("", "acme", "shop"),
        )
        .unwrap();
        assert_eq!(unnamed.certificate_name().as_deref(), Some("shop-2"));
    }

    #[tokio::test]
    async fn apps_of_a_process_share_its_transport_and_a_node_id_joins_once() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let process = NodeProcess::new();
        assert!(process.transport().is_none());
        let shop = Cluster::new(
            &config("shop-1", &store, &process),
            &StateRoot::new("", "acme", "shop"),
        )
        .unwrap();
        let transport = process.transport().expect("made by the first app");
        assert!(Arc::ptr_eq(&shop.transport, &transport));
        assert!(!process.several());
        // A second app shares it.
        let blog = Cluster::new(
            &config("blog-1", &store, &process),
            &StateRoot::new("", "acme", "blog"),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&blog.transport, &transport));
        assert_eq!(process.serving(), ["blog-1", "shop-1"]);
        assert!(process.several());
        // One node id once: a second runtime of shop-1 is refused...
        let e = Cluster::new(
            &config("shop-1", &store, &process),
            &StateRoot::new("", "acme", "shop"),
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("already runs in this process"), "{e}");
        // ...until the first has left.
        drop(shop);
        assert_eq!(process.serving(), ["blog-1"]);
        Cluster::new(
            &config("shop-1", &store, &process),
            &StateRoot::new("", "acme", "shop"),
        )
        .unwrap();
        // An app with another cluster address is refused.
        let mut other = config("misc-1", &store, &process);
        other.cluster_tls = Some(crate::cluster::ClusterTlsConfig::new("https://o.test:7443"));
        let e = Cluster::new(&other, &StateRoot::new("", "acme", "misc"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("does not share"), "{e}");
        // A cluster made without a process has one of its own.
        let solo = Cluster::new(
            &ClusterConfig::over_one_client("solo", "http://solo", Arc::clone(&store)),
            &StateRoot::new("", "acme", "solo"),
        )
        .unwrap();
        assert!(!Arc::ptr_eq(&solo.transport, &transport));
    }
}
