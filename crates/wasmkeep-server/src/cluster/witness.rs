//! The witness on a node (ADR 0046): its store and the receiving side of the
//! three calls. The body is signed by wasmkeep-call v4; no header is added
//! to its signed set. Wire actor names are relative to the signed app
//! (`witness_client::witness_actor`); the disk prefixes them with that app
//! to isolate tenants. The sending side is `witness_client`.
//!
//! Each app's runtime also sweeps its tenures ([`sweep_loop`]; ADR 0046,
//! amendments of 2026-12-12 and 2026-12-15): one no owner has called about
//! for [`SWEEP_AGE`] has its last segment held read back from the actor's
//! history in the bucket, and the history listed from its first held
//! segment on; once the bucket shows every segment held, what the tenure
//! holds up to there is dropped, as the landing its owner owed would have
//! dropped it, [`SWEEP_STEP`] segments under one turn of the store's lock.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::{Request, Response, StatusCode};
use wasmkeep_cluster::witness::{
    ANSWER_WAIT, Answer, BACKLOG_AGE, Disk, Error, Held, STORE_BYTES, Shown, Store, StoreId, Swept,
    codec::{Message, REQUEST_BYTES},
};
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

use super::{APP, Cluster, SIGNATURE_WINDOW_MS, Signed, body_sha256, now_ms};

pub(crate) const PATH: &str = "/_wasmkeep/witness";
/// The largest body of a call: an append of the largest segment a store
/// takes.
const BODY_LIMIT: usize = REQUEST_BYTES;
/// How long a drain waits for what the store holds of this app before it
/// reports drained all the same, naming what is left.
const DRAIN_WAIT: Duration = Duration::from_secs(30);
/// How long after its last call a tenure still counts as live for a stop
/// or a drain that waits: the age past which its owner's backlog stops
/// acknowledging (so a write on a live hold waits for its own landing),
/// plus the time the owner takes to tell that landing. A tenure quiet for
/// longer is usually one no owner is landing here now (killed, cut off, its
/// last `landed` lost, or held before this process), though a live owner
/// may still be waiting on a slow upload; either way its bytes stay on disk
/// under the same store id for a takeover that needs them to seal. Safety
/// rests on that, not on the guess: a stop that does not wait removes
/// nothing.
const QUIET: Duration = BACKLOG_AGE.saturating_add(ANSWER_WAIT);
/// What the background removal of finished tenures waits between two of
/// them, with the store's lock free.
const RETIRE_PAUSE: Duration = Duration::from_millis(2);
/// Where each app's epoch is kept, beside the store (not in it: the store
/// reads every file under its own directory as a tenure's).
const EPOCHS: &str = "witness-apps";
/// How long no owner (and no takeover) may have called about a tenure
/// that holds bytes before a sweep asks the bucket for its last segment
/// ([`ClusterConfig::witness_sweep_age`](super::ClusterConfig)): a day.
/// Counted on this process's monotonic clock from the tenure's last call,
/// or from the store's opening for a tenure not called about since: a
/// node restarted more often than this sweeps nothing. The sweep's safety
/// does not rest on it: it drops only segments the bucket shows
/// ([`Store::sweep`]).
pub(crate) const SWEEP_AGE: Duration = Duration::from_secs(24 * 3600);
/// The tenures one sweep pass asks the bucket about, at most: a listing of
/// its history's snapshots and of its segment keys from its first held
/// one (a page for most), and one GET of one segment (at most one append's
/// bytes) each. The oldest first; one the bucket did not show covered is
/// asked again an age later.
const SWEEP_TENURES: usize = 16;
/// How long a sweep waits for the bucket's answer, and again for the
/// segment's bytes.
const SWEEP_READ: Duration = Duration::from_secs(30);
/// The segments a sweep drops under one turn of the store's lock (#620):
/// a remove and a directory fsync each, so a call of any app on the store
/// waits behind one step at most, well within an owner's answer wait
/// ([`ANSWER_WAIT`]), where a tenure holds up to 8192.
const SWEEP_STEP: usize = 64;
/// The segment keys a sweep lists from a tenure's first held segment on,
/// at most: what a tenure can hold, and a page more. A listing that ends
/// first shows less, and keeps bytes.
const SWEEP_KEYS: usize = wasmkeep_cluster::witness::TENURE_ENTRIES + 1000;

/// What a sweep read of a tenure's history in the bucket
/// ([`Cluster::witness_sweep_read`]).
#[derive(Debug, Default, Clone)]
pub(crate) struct SweepRead {
    /// The bytes under the last held segment's key: `None` for no such
    /// object, or one of another length (not read).
    pub(crate) last: Option<bytes::Bytes>,
    /// The keys listed, relative to the history (`wal/...`,
    /// `snapshot/...`): the segments from the first held one on, and the
    /// snapshots.
    pub(crate) keys: std::collections::BTreeSet<String>,
}

type Stores = BTreeMap<PathBuf, Weak<NodeStore>>;
static STORES: LazyLock<Mutex<Stores>> = LazyLock::new(Mutex::default);

/// One store per data directory, shared by its app runtimes. The OS lock
/// excludes a second process even when both start over the same directory.
#[derive(Debug)]
pub(crate) struct NodeStore {
    /// The store's id: drawn once, never replaced.
    id: StoreId,
    /// The store and what its calls need. Held across a call's fsyncs, so
    /// nothing that only reads a count takes it ([`Shares`]).
    state: Mutex<State>,
    /// What the store holds, by app: read by the drain's passes, the
    /// gauges and the runtimes' starts and stops without waiting behind a
    /// call's fsyncs. Taken after `state` when both are held, and never
    /// across a disk operation.
    shares: Mutex<Shares>,
    /// Whether a task is removing the tenures that are over.
    retiring: std::sync::atomic::AtomicBool,
    /// Whether a failed removal was logged.
    retire_failed: std::sync::atomic::AtomicBool,
    changed: tokio::sync::Notify,
    /// Whether a process stop said which bytes it did not wait for: each
    /// app's runtime waits on the same store, and one line says it.
    unwaited_told: std::sync::atomic::AtomicBool,
    /// When this process opened the store: the start of the quiet of a
    /// tenure not called about since ([`SWEEP_AGE`]).
    opened: tokio::time::Instant,
}

#[derive(Debug)]
struct State {
    store: Store<RealDisk>,
    receipts: BTreeMap<(u64, [u8; 32]), (String, Message)>,
    /// When each tenure (its prefixed actor and generation) last had a call
    /// in this process, kept for [`QUIET`]: what a waiting drain waits for.
    calls: BTreeMap<(String, u64), tokio::time::Instant>,
    /// Since when each tenure holding bytes has had no call in this
    /// process, or since a sweep last judged it: what a sweep reads
    /// against [`SWEEP_AGE`]. A tenure missing here is quiet since the
    /// store was opened. Kept only for tenures that hold bytes.
    quiet: BTreeMap<(String, u64), tokio::time::Instant>,
    /// Nanoseconds the disk spent in fsyncs since it was last read: one
    /// call's, read under this state's lock after it.
    fsync_ns: Arc<AtomicU64>,
}

/// The apps served over a store and the bytes it holds of each.
#[derive(Debug, Default)]
struct Shares {
    apps: BTreeMap<String, usize>,
    used: BTreeMap<String, usize>,
    /// Every app's bytes: the store's own count, as of its last call.
    bytes: usize,
}

impl NodeStore {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn shares(&self) -> std::sync::MutexGuard<'_, Shares> {
        self.shares.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Removes the files of the tenures that are over and hold nothing
    /// (`Store::retire`), one tenure per turn of the store's lock, so a
    /// call waits behind one tenure's removal at most.
    ///
    /// `pause` between two turns: a `std` mutex is not fair, and a loop
    /// that took it again at once could keep a call waiting past the
    /// second its owner gives it. A removal that fails leaves that tenure
    /// for the next start (the store goes on: `Store::retire`), and is
    /// logged once per process.
    fn retire(&self, pause: Duration) {
        loop {
            let retired = self.state().store.retire();
            match retired {
                Ok(Some((actor, generation))) => {
                    tracing::debug!(actor = %crate::logging::text(&actor), generation, "a finished tenure was removed from the witness store");
                }
                // A poisoned store retires nothing more, and says so at
                // every try: not a removal that failed.
                Ok(None) | Err(Error::Poisoned) => return,
                Err(error) => {
                    if !self.retire_failed.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            ?error,
                            "removing a finished tenure from the witness store failed: its files stay until this node's next start, and the store goes on (logged once)"
                        );
                    }
                }
            }
            if !pause.is_zero() {
                std::thread::sleep(pause);
            }
        }
    }

    /// [`Self::retire`] off the caller's path: on a blocking thread of the
    /// runtime, or at once without one. One task at a time; a tenure
    /// queued while it ends is taken by the next call's.
    fn retire_soon(self: &Arc<Self>) {
        if self.retiring.swap(true, Ordering::AcqRel) {
            return;
        }
        let node = Arc::clone(self);
        let run = move |pause| {
            node.retire(pause);
            node.retiring.store(false, Ordering::Release);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || run(RETIRE_PAUSE))),
            Err(_) => run(Duration::ZERO),
        }
    }
}

/// An app's membership lasts as long as its runtime. Orphan bytes remain
/// charged to the node after its last runtime leaves; the sweep, which
/// runs in each app's runtime ([`sweep_loop`]), does not reach them.
#[derive(Debug)]
pub(crate) struct Witness {
    node: Arc<NodeStore>,
    app: String,
    draining: std::sync::atomic::AtomicBool,
    /// Whether this node is asked to drain: an append is then refused, not
    /// answered "no room" ([`Witness::set_node_draining`]).
    node_draining: std::sync::atomic::AtomicBool,
    /// When the current drain first found the store holding this app's
    /// bytes, and whether what was left was reported.
    drain_waits: Mutex<Option<(tokio::time::Instant, bool)>>,
    /// What a test runs between two steps of a sweep.
    #[cfg(test)]
    between_steps: Mutex<StepHook>,
}

/// What a test runs between two steps of a sweep, with the store's lock
/// free.
#[cfg(test)]
#[derive(Default)]
struct StepHook(Option<StepFn>);

#[cfg(test)]
type StepFn = Box<dyn FnMut(&Witness) + Send>;

#[cfg(test)]
impl std::fmt::Debug for StepHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StepHook")
    }
}

impl Witness {
    /// Opens the store for `app` with no epoch: its tenures are kept as
    /// they are.
    #[cfg(test)]
    pub(crate) fn open(data: &Path, app: &str) -> Result<Self, crate::Error> {
        Self::open_at(data, app, None)
    }

    /// Opens the store for `app` at `epoch`, the app's identity since it
    /// was last created ([`crate::apps::WitnessEpoch`]). The epoch the
    /// store last served the app at is kept beside it; under another, the
    /// app was deleted and created again since the store held its tenures:
    /// they are of an app that is gone, and are removed before any call is
    /// answered. The new app's generations start over, and an old tenure
    /// of a higher generation would refuse its appends and answer its
    /// seals "behind". A restore does not change this epoch, started or
    /// called off: generations do not go down across one.
    ///
    /// With no epoch on record (a store written before one was kept), the
    /// tenures are kept, unless the app was created again since this node
    /// last prepared its local files: it has not served the app since, so
    /// they are the earlier app's.
    pub(crate) fn open_at(
        data: &Path,
        app: &str,
        epoch: Option<&crate::apps::WitnessEpoch>,
    ) -> Result<Self, crate::Error> {
        let witness = Self::open_inner(data, app).and_then(|w| {
            if let Some(epoch) = epoch {
                w.settle_epoch(data, epoch)?;
            }
            Ok(w)
        });
        witness.map_err(|e| {
            crate::Error::Config(format!(
                "cannot open witness store {}: {e:?}",
                data.display()
            ))
        })
    }

    fn open_inner(data: &Path, app: &str) -> Result<Self, Error> {
        let data = fs::canonicalize(data).map_err(|_| Error::Disk)?;
        let root = data.join("witness");
        let mut stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
        stores.retain(|_, v| v.strong_count() != 0);
        let node = match stores.get(&root).and_then(Weak::upgrade) {
            Some(node) => node,
            None => {
                let fsync_ns = Arc::new(AtomicU64::new(0));
                let disk = RealDisk::open(root.clone(), Arc::clone(&fsync_ns))?;
                let mut id = [0; 16];
                ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut id)
                    .map_err(|_| Error::Disk)?;
                let store = Store::open(disk, StoreId(id), STORE_BYTES)?;
                for (actor, generation) in store.landings_at_base() {
                    tracing::warn!(actor = %crate::logging::text(actor), generation, "the witness store held a landing at its tenure's base (written by 0.12.0): tolerated, nothing is lost");
                }
                let mut used = BTreeMap::new();
                for a in store.entries() {
                    let app = app_of(&a.actor).ok_or(Error::Corrupt)?;
                    *used.entry(app.to_owned()).or_default() += a.bytes.len();
                }
                let over = store.retirable();
                let node = Arc::new(NodeStore {
                    id: store.id(),
                    shares: Mutex::new(Shares {
                        apps: BTreeMap::new(),
                        used,
                        bytes: store.bytes(),
                    }),
                    state: Mutex::new(State {
                        store,
                        receipts: BTreeMap::new(),
                        calls: BTreeMap::new(),
                        quiet: BTreeMap::new(),
                        fsync_ns,
                    }),
                    retiring: std::sync::atomic::AtomicBool::new(false),
                    retire_failed: std::sync::atomic::AtomicBool::new(false),
                    changed: tokio::sync::Notify::new(),
                    unwaited_told: std::sync::atomic::AtomicBool::new(false),
                    opened: tokio::time::Instant::now(),
                });
                stores.insert(root, Arc::downgrade(&node));
                if over > 0 {
                    tracing::info!(
                        tenures = over,
                        "the witness store holds finished tenures (each below a later tenure of its actor, with nothing held): removing them"
                    );
                    node.retire_soon();
                }
                node
            }
        };
        *node.shares().apps.entry(app.to_owned()).or_default() += 1;
        Ok(Self {
            node,
            app: app.to_owned(),
            draining: std::sync::atomic::AtomicBool::new(false),
            node_draining: std::sync::atomic::AtomicBool::new(false),
            drain_waits: Mutex::new(None),
            #[cfg(test)]
            between_steps: Mutex::new(StepHook::default()),
        })
    }

    pub(crate) fn id(&self) -> StoreId {
        self.node.id
    }

    /// Holds one segment of `actor` at `generation`, as an owner's append
    /// would leave it.
    #[cfg(test)]
    pub(crate) fn hold_for_test(&self, actor: &str, generation: u64) {
        use wasmkeep_cluster::witness::{Append, Position};
        let held = self.apply(
            Message::Append {
                store: self.id(),
                append: Append {
                    actor: actor.into(),
                    generation,
                    segment: Position {
                        generation,
                        txid: 1,
                    },
                    parent: Position::default(),
                    bytes: vec![7; 32],
                },
            },
            None,
        );
        assert_eq!(held, Ok(Message::Held { store: self.id() }));
    }

    /// See [`Self::open_at`]. One app at a time in the process (a node
    /// file starts its apps together), each with a temporary file of its
    /// own.
    fn settle_epoch(&self, data: &Path, epoch: &crate::apps::WitnessEpoch) -> Result<(), Error> {
        let _one = STORES.lock().unwrap_or_else(|p| p.into_inner());
        let data = fs::canonicalize(data).map_err(|_| Error::Disk)?;
        let dir = data.join(EPOCHS);
        let file = dir.join(format!("{}.epoch", self.app));
        let known = match fs::read_to_string(&file) {
            Ok(known) => Some(known),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return Err(Error::Disk),
        };
        // The finding is acted on, or moot, once the epoch is on record.
        let acted = || match epoch.evidence.as_deref().map(fs::remove_file) {
            Some(Err(e)) if e.kind() != std::io::ErrorKind::NotFound => Err(Error::Disk),
            _ => Ok(()),
        };
        if known.as_deref() == Some(epoch.epoch.as_str()) {
            return acted();
        }
        if known.is_some() || epoch.recreated_since {
            let (tenures, bytes) = self.forget_app()?;
            if tenures > 0 {
                tracing::warn!(app = %crate::logging::named(&self.app), tenures, bytes, "the app was created again since this node's witness store last served it: what the store held of the earlier app was removed");
            }
        }
        // The tenures first, the epoch after: cut between the two, the
        // next start under a recorded epoch removes them again.
        let parent = file.parent().ok_or(Error::Disk)?;
        fs::create_dir_all(parent).map_err(|_| Error::Disk)?;
        let name = file
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(Error::Disk)?;
        let temp = parent.join(format!(".{name}.pending"));
        let sync = |dir: &Path| File::open(dir).and_then(|d| d.sync_all());
        let written = File::create(&temp)
            .and_then(|mut f| {
                f.write_all(epoch.epoch.as_bytes())
                    .and_then(|()| f.sync_all())
            })
            .and_then(|()| fs::rename(&temp, &file))
            // The file's directory, and the ones this may have created,
            // into the data directory.
            .and_then(|()| sync(parent))
            .and_then(|()| sync(&dir))
            .and_then(|()| sync(&data));
        written.map_err(|_| Error::Disk)?;
        acted()
    }

    /// Removes everything the store holds of this app, tenure by tenure:
    /// the app was deleted, or created again. Returns the tenures and the
    /// bytes removed.
    pub(crate) fn forget_app(&self) -> Result<(usize, usize), Error> {
        let prefix = format!("{}/", self.app);
        let mut tenures = 0;
        let before = self.node.shares().used.get(&self.app).copied().unwrap_or(0);
        loop {
            let mut s = self.node.state();
            let forgotten = s.store.forget(&prefix);
            let bytes = s.store.bytes();
            drop(s);
            let mut shares = self.node.shares();
            let left = shares.used.get(&self.app).copied().unwrap_or(0);
            let now = left.saturating_sub(shares.bytes.saturating_sub(bytes));
            shares.used.insert(self.app.clone(), now);
            shares.bytes = bytes;
            drop(shares);
            match forgotten? {
                Some(_) => tenures += 1,
                None => break,
            }
        }
        // Nothing of the app is left, whatever a call counted meanwhile.
        self.node.shares().used.insert(self.app.clone(), 0);
        self.node.changed.notify_waiters();
        Ok((tenures, before))
    }

    pub(crate) fn empty(&self) -> bool {
        self.node.shares().used.get(&self.app).copied().unwrap_or(0) == 0
    }

    /// Whether this node is asked to drain (not merely stopping). A
    /// draining witness refuses an append instead of answering "no room":
    /// the refusal ends the level for that tenure, whose writes then wait
    /// for the bucket and leave nothing more here, where "no room" would
    /// have every later write ask again, and be held again by a node
    /// about to be removed if its drain were only slow. A replay of a held
    /// append, landings and seals are answered as before.
    pub(crate) fn set_node_draining(&self, draining: bool) {
        self.node_draining
            .store(draining, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn set_draining(&self, draining: bool) {
        self.draining
            .store(draining, std::sync::atomic::Ordering::Release);
        if !draining {
            *self.drain_waits.lock().unwrap_or_else(|p| p.into_inner()) = None;
        }
    }

    /// Stop new appends, but keep landed and seal available to peers, and
    /// wait for this app's live tenures ([`QUIET`]) to land.
    /// A deadline never deletes bytes or changes the durable store id.
    pub(crate) async fn drain(&self, limit: Duration) -> bool {
        self.wait_live(limit, false).await
    }

    /// A process stop waits on the whole store's live tenures, unserved
    /// apps' included. Bytes no owner is landing here (no call on their
    /// tenure for [`QUIET`]) are not waited for: they stay on disk, under
    /// the same store id, for a takeover that needs them to seal.
    pub(crate) async fn drain_store(&self, limit: Duration) -> bool {
        self.wait_live(limit, true).await
    }

    /// Whether every live tenure (of this app, or of the whole store) is
    /// empty or has gone quiet within `limit`. Never removes a byte.
    async fn wait_live(&self, limit: Duration, whole_store: bool) -> bool {
        self.set_draining(true);
        let app = (!whole_store).then_some(self.app.as_str());
        let waited = tokio::time::timeout(limit, async {
            loop {
                let changed = self.node.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let Some(until) = self.live_until(app) else {
                    return;
                };
                tokio::select! {
                    () = changed => {}
                    () = tokio::time::sleep_until(until) => {}
                }
            }
        })
        .await
        .is_ok();
        if waited && whole_store {
            let (bytes, tenures) = self.held(None);
            if bytes > 0 && !self.node.unwaited_told.swap(true, Ordering::Relaxed) {
                tracing::info!(bytes, tenures = %tenures, "bytes on this node's witness store were not waited for: no owner has called about their tenures for {QUIET:?} (a lost landing, an owner gone, or held before this process); they stay on disk, where a takeover that needs them seals them");
            }
        }
        waited
    }

    /// When the last tenure still live (holding bytes, of `app` if given,
    /// called about within [`QUIET`]) goes quiet; none if there is none.
    fn live_until(&self, app: Option<&str>) -> Option<tokio::time::Instant> {
        let mut s = self.node.state();
        let now = tokio::time::Instant::now();
        s.calls.retain(|_, at| *at + QUIET > now);
        let prefix = app.map(|a| format!("{a}/"));
        let held: std::collections::BTreeSet<(&str, u64)> = s
            .store
            .entries()
            .filter(|a| prefix.as_deref().is_none_or(|p| a.actor.starts_with(p)))
            .map(|a| (a.actor.as_str(), a.generation))
            .collect();
        s.calls
            .iter()
            .filter(|((actor, generation), _)| held.contains(&(actor.as_str(), *generation)))
            .map(|(_, at)| *at + QUIET)
            .max()
    }

    /// One pass of a node's drain: whether the store holds nothing more of
    /// this app, without waiting. Bytes can stay behind (a `landed` is
    /// best effort: an owner tells its last one again when its hold ends,
    /// but an owner that was killed tells nothing, and the sweep drops a
    /// tenure the bucket covers only a day after its last call), so once
    /// the drain has found them for [`DRAIN_WAIT`] it
    /// reports drained all the same, and says once what is left: their
    /// tenures wait for a takeover that seals them, or for the loss to be
    /// accepted, if their node is then removed.
    pub(crate) async fn drain_pass(&self) -> bool {
        self.set_draining(true);
        // Behind a call in flight: an append admitted before the drain may
        // be syncing, and the counts move only once it is held.
        drop(self.node.state());
        if self.empty() {
            return true;
        }
        let mut waits = self.drain_waits.lock().unwrap_or_else(|p| p.into_inner());
        let (since, reported) = waits.get_or_insert_with(|| (tokio::time::Instant::now(), false));
        if since.elapsed() < DRAIN_WAIT {
            return false;
        }
        if !*reported {
            *reported = true;
            let (bytes, tenures) = self.held(Some(&self.app));
            tracing::warn!(app = %crate::logging::named(&self.app), bytes, tenures = %tenures, "the drain reports drained with bytes left on this node's witness store: writes the bucket may not hold yet (a takeover of their actors seals them here, so keep this node's data directory until they land or the loss is accepted)");
        }
        true
    }

    /// What the store holds of `app` (of every app if none): its bytes, and
    /// its tenures as `actor@generation` (relative to `app` if given).
    fn held(&self, app: Option<&str>) -> (usize, String) {
        let s = self.node.state();
        let prefix = app.map_or_else(String::new, |a| format!("{a}/"));
        let mut bytes = 0;
        let mut tenures: Vec<String> = s
            .store
            .entries()
            .filter(|a| a.actor.starts_with(&prefix))
            .inspect(|a| bytes += a.bytes.len())
            .map(|a| format!("{}@{}", &a.actor[prefix.len()..], a.generation))
            .collect();
        tenures.dedup();
        let more = tenures.len().saturating_sub(20);
        tenures.truncate(20);
        if more > 0 {
            tenures.push(format!("and {more} more"));
        }
        (bytes, tenures.join(" "))
    }

    /// A call this node makes to its own store: a takeover by the node a
    /// record names as its witness seals here (ADR 0046, section 3.3). No
    /// signature to check; the store id is checked as for any call.
    pub(crate) fn local(&self, message: Message) -> Result<Message, String> {
        self.apply(message, None)
            .map_err(|status| format!("refused locally ({status})"))
    }

    fn apply(
        &self,
        message: Message,
        auth: Option<(&Cluster, &Signed)>,
    ) -> Result<Message, StatusCode> {
        use crate::metrics::{WitnessAnswer, witness_answered};
        let call = call_of(&message);
        let answered = |answer| {
            if let Some(call) = call {
                witness_answered(call, answer);
            }
        };
        let mut s = self.node.state();
        let now = now_ms();
        while s
            .receipts
            .first_key_value()
            .is_some_and(|((ts, _), _)| ts.saturating_add(SIGNATURE_WINDOW_MS) < now)
        {
            s.receipts.pop_first();
        }
        if let Some((cluster, signed)) = auth {
            let key = (signed.ts, signed.mac);
            let cached = matches!(message, Message::Append { .. })
                .then(|| s.receipts.get(&key))
                .flatten()
                .filter(|(instance, _)| *instance == cluster.instance);
            // A full receipt cache keeps the level: "no room", and the
            // owner's write waits for the bucket. Its signature is not
            // spent, so nothing is answered twice.
            if matches!(message, Message::Append { .. })
                && cached.is_none()
                && s.receipts.len() >= super::signing::MAX_SEEN
            {
                crate::metrics::inc(&crate::metrics::METRICS.witness_no_room);
                answered(WitnessAnswer::NoRoom);
                return Ok(Message::NoRoom {
                    store: s.store.id(),
                });
            }
            // Keep the ordinary start-floor and public-port burn checks.
            // Only Used, with a receipt from this very runtime, may reuse
            // the original answer; no state transition runs a second time.
            if let Some((_, reply)) = cached
                && !cluster.seen_public.holds(&signed.mac, signed.ts)
                && cluster.seen.peek(signed.mac, signed.ts, now) == super::signing::Spent::Used
            {
                answered(answer_of(&Ok(reply.clone())));
                return Ok(reply.clone());
            }
            if let Err(why) = cluster.first_use(signed, false) {
                answered(WitnessAnswer::Refused);
                return Err(why.status());
            }
        }
        let id = s.store.id();
        let before = s.store.bytes();
        // Left by the store's opening or an earlier call: not this call's.
        s.fsync_ns.store(0, Ordering::Relaxed);
        let append = matches!(message, Message::Append { .. });
        let mut drain_refused = false;
        // Any call about a tenure, whatever its answer, says its owner (or
        // a takeover) is at work on it now.
        let tenure = match &message {
            Message::Append { append, .. } => Some((append.actor.as_str(), append.generation)),
            Message::Landed {
                actor, generation, ..
            }
            | Message::Seal {
                actor, generation, ..
            } => Some((actor.as_str(), *generation)),
            _ => None,
        }
        .map(|(actor, generation)| (format!("{}/{actor}", self.app), generation));
        if let Some(tenure) = tenure {
            let now = tokio::time::Instant::now();
            s.calls.retain(|_, at| *at + QUIET > now);
            s.quiet.insert(tenure.clone(), now);
            s.calls.insert(tenure, now);
        }
        let result = match message {
            Message::Append { store, mut append } => {
                append.actor = format!("{}/{}", self.app, append.actor);
                let replay = s.store.holds(&append);
                if let Err(error) = s.store.ready(store) {
                    Err(error)
                } else if !replay
                    && self
                        .node_draining
                        .load(std::sync::atomic::Ordering::Acquire)
                {
                    // Refused: the level ends for that tenure. A drain's
                    // refusals are not the store's errors.
                    drain_refused = true;
                    Err(Error::Sealed)
                } else if !replay
                    && (self.draining.load(std::sync::atomic::Ordering::Acquire)
                        || !self.node.shares().room(&self.app, append.bytes.len()))
                {
                    Ok(Message::NoRoom { store: id })
                } else {
                    s.store.append(store, append).map(|answer| match answer {
                        Answer::Held => Message::Held { store: id },
                        Answer::NoRoom => Message::NoRoom { store: id },
                    })
                }
            }
            Message::Landed {
                store,
                actor,
                generation,
                head,
            } => s
                .store
                .landed(store, &format!("{}/{actor}", self.app), generation, head)
                .map(|()| Message::LandedOk { store: id }),
            Message::Seal {
                store,
                actor,
                generation,
                head,
            } => s
                .store
                .seal(store, &format!("{}/{actor}", self.app), generation, head)
                .map(|mut entries| {
                    for a in &mut entries {
                        a.actor = a.actor[self.app.len() + 1..].to_owned();
                    }
                    Message::Tail { store: id, entries }
                }),
            _ => return Err(StatusCode::BAD_REQUEST),
        };
        let after = s.store.bytes();
        self.account(before, after);
        if call.is_some() {
            answered(answer_of(&result));
        }
        let fsync = s.fsync_ns.swap(0, Ordering::Relaxed);
        if fsync > 0 {
            crate::metrics::METRICS
                .witness_fsync_seconds
                .observe(Duration::from_nanos(fsync));
        }
        let reply = result.unwrap_or_else(|_| {
            if !drain_refused {
                crate::metrics::inc(&crate::metrics::METRICS.witness_errors);
            }
            Message::Failed { store: id }
        });
        if matches!(reply, Message::NoRoom { .. }) {
            crate::metrics::inc(&crate::metrics::METRICS.witness_no_room);
        }
        if append && let Some((cluster, signed)) = auth {
            // Same cap as the normal call replay record; a full receipt
            // cache refuses new receipts rather than evicting a live one.
            if s.receipts.len() < super::signing::MAX_SEEN {
                s.receipts.insert(
                    (signed.ts, signed.mac),
                    (cluster.instance.clone(), reply.clone()),
                );
            }
        }
        let over = s.store.retirable() > 0;
        drop(s);
        self.node.changed.notify_waiters();
        // After the answer is decided, never before it: a tenure this call
        // passed or emptied is removed off its path.
        if over {
            self.node.retire_soon();
        }
        Ok(reply)
    }
}

impl Witness {
    /// The store's bytes went from `before` to `after` in a call of this
    /// app's: its share and the store's count follow. Under the state's
    /// lock, so two calls' changes are counted in their order.
    fn account(&self, before: usize, after: usize) {
        account_in(&self.node, &self.app, before, after);
    }

    /// One pass of this app's sweep (ADR 0046, amendments of 2026-12-12
    /// and 2026-12-15): of the tenures of this app that hold bytes and
    /// have been quiet for `age` (no call, and no judgment of a sweep), the
    /// oldest [`SWEEP_TENURES`]. For each, the bucket is asked, with the
    /// store's lock free, for its last segment held under the actor's
    /// history key, and for a listing of the history from its first held
    /// segment on; then the store drops what the bucket shows of the tenure
    /// ([`Store::sweep`]), [`SWEEP_STEP`] segments under one turn of its
    /// lock, and only while no call came about the tenure since it was
    /// judged.
    ///
    /// Kept, and judged again an age later: a segment the bucket does not
    /// show (not there, its history removed with its actor, other bytes
    /// under its key, an earlier one not listed), an actor named by a
    /// digest (no history key can be read from it), a bucket that does not
    /// answer. Neither an absent history nor the age is taken as proof of
    /// anything.
    pub(crate) async fn sweep_pass(&self, cluster: &Cluster, age: Duration) -> SweepPass {
        self.sweep_with(age, |tail, held| async move {
            cluster.witness_sweep_read(&tail, &held).await
        })
        .await
    }

    /// [`Self::sweep_pass`], the bucket read by `read` (the history key's
    /// tail and the tenure judged).
    async fn sweep_with<F, R>(&self, age: Duration, read: F) -> SweepPass
    where
        F: Fn(String, Held) -> R,
        R: std::future::Future<Output = Result<SweepRead, String>>,
    {
        let prefix = format!("{}/", self.app);
        let opened = self.node.opened;
        let due: Vec<(Held, tokio::time::Instant)> = {
            let mut s = self.node.state();
            let now = tokio::time::Instant::now();
            let held: Vec<Held> = s.store.held().collect();
            let holding: std::collections::BTreeSet<(&str, u64)> = held
                .iter()
                .map(|h| (h.actor.as_str(), h.generation))
                .collect();
            s.quiet
                .retain(|(actor, generation), _| holding.contains(&(actor.as_str(), *generation)));
            let mut due: Vec<(Held, tokio::time::Instant)> = held
                .iter()
                .filter(|h| h.actor.starts_with(&prefix))
                .filter_map(|h| {
                    let since = s
                        .quiet
                        .get(&(h.actor.clone(), h.generation))
                        .copied()
                        .unwrap_or(opened);
                    (now.saturating_duration_since(since) >= age).then(|| (h.clone(), since))
                })
                .collect();
            due.sort_by_key(|(_, since)| *since);
            due.truncate(SWEEP_TENURES);
            due
        };
        let mut pass = SweepPass::default();
        for (held, since) in due {
            let actor = &held.actor[prefix.len()..];
            let read: Result<SweepRead, &'static str> = match super::witness_client::history_tail(actor) {
                None => Err("unnamed"),
                Some(tail) => read(tail.to_owned(), held.clone())
                    .await
                    .map_err(|why| {
                        tracing::debug!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, error = %why, "the witness store's sweep could not read a tenure's history from the bucket: kept");
                        "failed"
                    }),
            };
            let read = Arc::new(read);
            // The judgment's own stamp, once it is taken: a step finding
            // another one stops there.
            let mut stamp: Option<tokio::time::Instant> = None;
            let mut dropped = 0;
            let outcome = loop {
                // Under the store's lock, on a blocking thread, one step at
                // a time (#620): a step is a persist, then a remove and a
                // directory fsync per segment, at most [`SWEEP_STEP`] of
                // them; between two steps the lock is free, and the tenure
                // is what a landing told at the last segment dropped leaves.
                let (node, app, judged) = (Arc::clone(&self.node), self.app.clone(), held.clone());
                let read = Arc::clone(&read);
                let step = tokio::task::spawn_blocking(move || {
                    let key = (judged.actor.clone(), judged.generation);
                    let mut s = node.state();
                    // A call came about the tenure since it was judged (an
                    // owner or a takeover at work on it), or its stamp was
                    // let go when it held nothing for a moment: the next
                    // pass sees it. Only an optimisation: `Store::sweep`
                    // checks what it drops itself, at every step.
                    // After the first step, a call at the judgment's very
                    // instant counts as one since.
                    let quiet = s.quiet.get(&key).copied().unwrap_or(opened);
                    let called = stamp
                        .is_some_and(|stamp| s.calls.get(&key).is_some_and(|call| *call >= stamp));
                    if quiet != stamp.unwrap_or(since) || called {
                        return None;
                    }
                    // Judged: not again before another age, whatever came
                    // of it.
                    let stamp = *stamp.get_or_insert_with(|| {
                        let now = tokio::time::Instant::now();
                        s.quiet.insert(key, now);
                        now
                    });
                    let read = match &*read {
                        Ok(read) => read,
                        Err(outcome) => return Some((stamp, Err(*outcome))),
                    };
                    let shown = Shown {
                        last: read.last.as_deref(),
                        keys: &read.keys,
                    };
                    let before = s.store.bytes();
                    let swept = s.store.sweep(&judged, shown, SWEEP_STEP);
                    let after = s.store.bytes();
                    account_in(&node, &app, before, after);
                    let over = s.store.retirable() > 0;
                    Some((stamp, Ok((swept, over))))
                })
                .await;
                let (swept, over) = match step {
                    // A call since the judgment, or since the last step.
                    Ok(None) => break Ok(Swept::Gone),
                    Ok(Some((taken, Ok(decided)))) => {
                        stamp = Some(taken);
                        decided
                    }
                    Ok(Some((_, Err(outcome)))) => break Err(outcome),
                    // The blocking thread panicked: what the store holds
                    // stays, as after a failed disk.
                    Err(_) => break Err("failed"),
                };
                if matches!(swept, Ok(Swept::More(_) | Swept::Dropped(_))) {
                    self.node.changed.notify_waiters();
                    if over {
                        self.node.retire_soon();
                    }
                }
                match swept {
                    Ok(Swept::More(bytes)) => {
                        dropped += bytes;
                        #[cfg(test)]
                        self.between_steps();
                        // The store's lock is not fair: a pause with it
                        // free lets a waiting call in before the next step,
                        // as retirement does.
                        tokio::time::sleep(RETIRE_PAUSE).await;
                    }
                    Ok(Swept::Dropped(bytes)) => {
                        dropped += bytes;
                        break Ok(Swept::Dropped(dropped));
                    }
                    Ok(other) => break Ok(other),
                    Err(error) => {
                        tracing::warn!(
                            ?error,
                            "the witness store's sweep failed on its disk: what it holds stays"
                        );
                        break Err("failed");
                    }
                }
            };
            match outcome {
                Ok(Swept::Dropped(bytes)) => {
                    crate::metrics::witness_swept("dropped", bytes);
                    pass.dropped += 1;
                    tracing::info!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, bytes, "swept a tenure from this node's witness store: no owner had called about it for {age:?}, and the bucket shows its segments held");
                }
                Ok(Swept::NotCovered) => {
                    crate::metrics::witness_swept("not_in_bucket", 0);
                    pass.kept += 1;
                    tracing::debug!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, "the bucket does not show the segments a quiet tenure holds on this node's witness store: kept");
                }
                // Landed, sealed and told, or forgotten since the judgment,
                // or a call came about it: nothing more to do, and what
                // earlier steps dropped is counted.
                Ok(Swept::Gone | Swept::More(_)) => {
                    if dropped > 0 {
                        crate::metrics::witness_swept("dropped", dropped);
                        pass.dropped += 1;
                        tracing::info!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, bytes = dropped, "swept part of a tenure from this node's witness store; the rest is for a later pass");
                    }
                }
                Err(outcome) => {
                    if dropped > 0 {
                        crate::metrics::witness_swept("dropped", dropped);
                    }
                    crate::metrics::witness_swept(outcome, 0);
                    pass.kept += 1;
                }
            }
        }
        pass
    }

    /// What a test runs between two steps of a sweep, with the store's
    /// lock free.
    #[cfg(test)]
    fn between_steps(&self) {
        let mut hook = self.between_steps.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(hook) = hook.0.as_mut() {
            hook(self);
        }
    }
}

/// [`Witness::account`] for `app` on `node`: the store's bytes now
/// `after`, the app's share moved by what changed since `before`. Called
/// under the store's state lock.
fn account_in(node: &NodeStore, app: &str, before: usize, after: usize) {
    let mut shares = node.shares();
    shares.bytes = after;
    let used = shares.used.entry(app.to_owned()).or_default();
    *used = used
        .saturating_add(after.saturating_sub(before))
        .saturating_sub(before.saturating_sub(after));
}

/// What one pass of a sweep did: the tenures it emptied, and those it
/// judged and kept.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SweepPass {
    pub(crate) dropped: usize,
    pub(crate) kept: usize,
}

/// The sweep of an app's runtime ([`Witness::sweep_pass`]), every quarter
/// of the cluster's sweep age (ten minutes at most), while both live.
pub(crate) async fn sweep_loop(witness: std::sync::Weak<Witness>, cluster: Weak<Cluster>) {
    let Some(age) = cluster.upgrade().map(|c| c.witness_sweep_age) else {
        return;
    };
    let every = (age / 4).clamp(Duration::from_millis(200), Duration::from_secs(600));
    loop {
        tokio::time::sleep(every).await;
        let (Some(witness), Some(cluster)) = (witness.upgrade(), cluster.upgrade()) else {
            return;
        };
        witness.sweep_pass(&cluster, age).await;
    }
}

impl Shares {
    fn room(&self, app: &str, bytes: usize) -> bool {
        let part = STORE_BYTES / self.apps.len().max(1);
        let floor = part / 2;
        let reserved: usize = self
            .apps
            .keys()
            .filter(|a| a.as_str() != app)
            .map(|a| floor.saturating_sub(self.used.get(a).copied().unwrap_or(0)))
            .sum();
        // No waiter is parked: a refused append gets NoRoom immediately.
        // Like uploads, idle shares can be borrowed, never their floors.
        self.bytes
            .checked_add(bytes)
            .and_then(|n| n.checked_add(reserved))
            .is_some_and(|n| n <= STORE_BYTES)
    }
}

impl Drop for Witness {
    fn drop(&mut self) {
        let mut s = self.node.shares();
        if let Some(count) = s.apps.get_mut(&self.app) {
            *count -= 1;
            if *count == 0 {
                s.apps.remove(&self.app);
            }
        }
    }
}

/// The call a message asks, for `wasmkeep_witness_calls_total`.
pub(crate) fn call_of(message: &Message) -> Option<crate::metrics::WitnessCall> {
    use crate::metrics::WitnessCall;
    match message {
        Message::Append { .. } => Some(WitnessCall::Append),
        Message::Landed { .. } => Some(WitnessCall::Landed),
        Message::Seal { .. } => Some(WitnessCall::Seal),
        _ => None,
    }
}

/// How the store answered, for `wasmkeep_witness_calls_total`: before an
/// error is flattened into `Failed`, so that "behind" (`Error::Gap`: an
/// append whose parent is not the tenure's head, a seal at a head behind
/// what the store knows landed) and a refusal stay apart from a disk that
/// failed.
fn answer_of(result: &Result<Message, Error>) -> crate::metrics::WitnessAnswer {
    use crate::metrics::WitnessAnswer;
    match result {
        Ok(Message::Held { .. }) => WitnessAnswer::Held,
        Ok(Message::NoRoom { .. }) => WitnessAnswer::NoRoom,
        Ok(Message::LandedOk { .. } | Message::Tail { .. }) => WitnessAnswer::Ok,
        Ok(Message::Failed { .. }) | Err(Error::Disk | Error::Poisoned | Error::Corrupt) => {
            WitnessAnswer::Failed
        }
        Err(Error::Gap) => WitnessAnswer::Behind,
        Ok(_) | Err(Error::Invalid | Error::WrongStore | Error::Sealed | Error::Conflict) => {
            WitnessAnswer::Refused
        }
    }
}

fn app_of(actor: &str) -> Option<&str> {
    let first = actor.find('/')?;
    let second = actor[first + 1..].find('/')? + first + 1;
    Some(&actor[..second])
}

/// Current held bytes and orphan bytes (apps no longer served here).
/// No file is removed by sampling these gauges.
pub(crate) fn gauges() -> (usize, usize) {
    let stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
    let mut total = (0, 0);
    for node in stores.values().filter_map(Weak::upgrade) {
        let s = node.shares();
        total.0 += s.bytes;
        total.1 += s
            .used
            .iter()
            .filter(|(app, _)| !s.apps.contains_key(*app))
            .map(|(_, bytes)| bytes)
            .sum::<usize>();
    }
    total
}

/// Each served app's part and usage, using the same units as uploads.
pub(crate) fn each_share(mut f: impl FnMut(&str, usize, usize)) {
    let stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
    for node in stores.values().filter_map(Weak::upgrade) {
        let s = node.shares();
        let part = STORE_BYTES / s.apps.len().max(1);
        for app in s.apps.keys() {
            f(app, part, s.used.get(app).copied().unwrap_or(0));
        }
    }
}

impl Cluster {
    /// Where a sweep reads a held segment back (#621): the actor's history
    /// folder in the bucket (`tail`, as [`super::witness_client::history_tail`]
    /// gives it, under this node's prefix and the app's root), then the
    /// segment's key. The same key [`Cluster::history_key`] and
    /// `replication::segment_key` give its uploaders, so a prefix that
    /// does not match makes the sweep keep everything, never drop it.
    pub(crate) fn witness_sweep_location(&self, tail: &str, key: &str) -> String {
        format!(
            "{}/{key}",
            self.root.bucket_key(super::Family::History, tail)
        )
    }

    /// What the bucket shows of `held`'s tenure, in the history whose key
    /// ends in `tail` ([`super::witness_client::history_tail`]): the
    /// history's snapshots, its segment keys from the tenure's first held
    /// segment on (#621), and, if the last held segment's key is listed,
    /// what the bucket holds under it. An error for a bucket that refused
    /// or did not answer within [`SWEEP_READ`].
    pub(crate) async fn witness_sweep_read(
        &self,
        tail: &str,
        held: &Held,
    ) -> Result<SweepRead, String> {
        let keys = tokio::time::timeout(SWEEP_READ, self.witness_sweep_list(tail, held))
            .await
            .map_err(|_| "no answer".to_owned())??;
        let last = if keys.contains(&held.key()) {
            self.witness_sweep_get(tail, held).await?
        } else {
            None
        };
        Ok(SweepRead { last, keys })
    }

    /// The keys a sweep lists of the history whose key ends in `tail`,
    /// relative to it: every snapshot, then the segments from `held`'s
    /// first held one on (in transaction order), until one past the last
    /// held segment and past the highest snapshot of its generation, or
    /// [`SWEEP_KEYS`] of them.
    async fn witness_sweep_list(
        &self,
        tail: &str,
        held: &Held,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        use futures_util::TryStreamExt as _;
        use wasmkeep_cluster::replication::Listing;
        let folder = self.witness_sweep_location(tail, "");
        let relative = |location: &super::StorePath| {
            location
                .as_ref()
                .strip_prefix(folder.as_str())
                .map(str::to_owned)
        };
        let mut keys = std::collections::BTreeSet::new();
        let snapshots = super::StorePath::from(self.witness_sweep_location(tail, "snapshot"));
        let mut listing = self.store.list(Some(&snapshots));
        while let Some(meta) = listing.try_next().await.map_err(|e| e.to_string())? {
            keys.extend(relative(&meta.location));
        }
        let until = Listing::from_keys(keys.iter().map(String::as_str))
            .snapshots
            .iter()
            .filter(|s| s.generation == held.generation)
            .map(|s| s.txid)
            .chain([held.segment.txid])
            .max()
            .unwrap_or(held.segment.txid);
        let wal = super::StorePath::from(self.witness_sweep_location(tail, "wal"));
        let from = super::StorePath::from(self.witness_sweep_location(tail, &held.first_key()));
        let mut listing = self.store.list_with_offset(Some(&wal), &from);
        let mut listed = 0;
        while listed < SWEEP_KEYS
            && let Some(meta) = listing.try_next().await.map_err(|e| e.to_string())?
        {
            let Some(key) = relative(&meta.location) else {
                continue;
            };
            let past = Listing::from_keys([key.as_str()])
                .segments
                .first()
                .is_some_and(|s| s.id.txid > until);
            if past {
                break;
            }
            keys.insert(key);
            listed += 1;
        }
        Ok(keys)
    }

    /// What the bucket holds under the key of `held`'s last segment, in the
    /// history whose key ends in `tail`: its bytes; `None` for no such
    /// object, or one of another length (not read).
    async fn witness_sweep_get(
        &self,
        tail: &str,
        held: &Held,
    ) -> Result<Option<bytes::Bytes>, String> {
        let location = super::StorePath::from(self.witness_sweep_location(tail, &held.key()));
        let got = match tokio::time::timeout(
            SWEEP_READ,
            super::ObjectStoreExt::get(self.store.as_ref(), &location),
        )
        .await
        {
            Err(_) => return Err("no answer".into()),
            Ok(Err(object_store::Error::NotFound { .. })) => return Ok(None),
            Ok(Err(e)) => return Err(e.to_string()),
            Ok(Ok(got)) => got,
        };
        if usize::try_from(got.meta.size).ok() != Some(held.len) {
            return Ok(None);
        }
        match tokio::time::timeout(SWEEP_READ, got.bytes()).await {
            Err(_) => Err("no answer".into()),
            Ok(Err(e)) => Err(e.to_string()),
            Ok(Ok(bytes)) => Ok(Some(bytes)),
        }
    }

    pub(crate) fn witness_started(&self, witness: &Arc<Witness>) {
        self.membership.set_witness_store(witness.id());
        self.set_local_witness(witness);
    }

    pub(crate) fn witness_enabled(&self) -> bool {
        self.membership.witness_enabled()
    }

    fn witness_signed<B>(&self, req: &Request<B>) -> Result<Signed, StatusCode> {
        if !self.witness_enabled() {
            return Err(StatusCode::NOT_FOUND);
        }
        if req
            .extensions()
            .get::<crate::http::ArrivedOnClusterPort>()
            .is_none()
        {
            return Err(StatusCode::NOT_FOUND);
        }
        if req.method() != hyper::Method::POST
            || req.uri().query().is_some()
            || req.headers().get(APP).and_then(|v| v.to_str().ok()) != Some(self.serves())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        // The existing cluster-port check requires a live sender of this
        // app, and binds its identity to the unchanged v4 call signature.
        let signed = self
            .signed_hop(req)
            .map_err(|_| StatusCode::FORBIDDEN)?
            .ok_or(StatusCode::FORBIDDEN)?;
        if signed
            .sender
            .as_deref()
            .and_then(|sender| self.transport.live_app(sender))
            .as_deref()
            != Some(self.serves())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(signed)
    }

    pub(crate) async fn witness_received<B>(
        self: &Arc<Self>,
        witness: Arc<Witness>,
        req: Request<B>,
    ) -> Response<HyperOutgoingBody>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let signed = match self.witness_signed(&req) {
            Ok(signed) => signed,
            Err(StatusCode::NOT_FOUND) => {
                return crate::http::text_response(StatusCode::NOT_FOUND, "not found\n");
            }
            Err(status) => return crate::http::text_response(status, "not a witness call\n"),
        };
        let body = match tokio::time::timeout(
            Duration::from_secs(1),
            http_body_util::Limited::new(req.into_body(), BODY_LIMIT).collect(),
        )
        .await
        {
            Ok(Ok(body)) => body.to_bytes(),
            _ => {
                return crate::http::text_response(
                    StatusCode::BAD_REQUEST,
                    "invalid witness body\n",
                );
            }
        };
        if signed.body != body_sha256(&body) {
            return crate::http::text_response(
                StatusCode::FORBIDDEN,
                "body does not match signature\n",
            );
        }
        let cluster = Arc::clone(self);
        let result = tokio::task::spawn_blocking(move || {
            let message = Message::decode(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
            witness
                .apply(message, Some((&cluster, &signed)))?
                .encode()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        })
        .await;
        match result {
            Ok(Ok(bytes)) => Response::new(
                http_body_util::Full::new(bytes::Bytes::from(bytes))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            ),
            Ok(Err(status)) => crate::http::text_response(status, "witness call refused\n"),
            Err(_) => crate::http::text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "witness task failed\n",
            ),
        }
    }
}

/// Atomic replacement in the destination directory. Only committed names
/// are read. An installation or a removal syncs the one directory it
/// changed, and the parent of each directory created since the last sync,
/// so a newly created tenure and its wal directory survive with the file.
/// (Every ancestor up to the data directory was synced for every file
/// before: about eight directory syncs where one changed.) A start syncs
/// each directory it reads once, which settles whatever a process that
/// died between a rename and its sync left.
#[derive(Debug)]
struct RealDisk {
    root: PathBuf,
    _lock: File,
    pending: Option<Pending>,
    /// Directories created whose parents are not synced yet.
    unsynced: Vec<PathBuf>,
    /// Directory syncs so far.
    directory_syncs: u64,
    /// Nanoseconds spent in fsyncs (a file's, then its installation's and
    /// its parents'), added up until the store's state reads them.
    fsync_ns: Arc<AtomicU64>,
}
#[derive(Debug)]
enum Pending {
    Write {
        key: PathBuf,
        temp: PathBuf,
        file: File,
        synced: bool,
    },
    Remove(PathBuf),
}
impl RealDisk {
    fn open(root: PathBuf, fsync_ns: Arc<AtomicU64>) -> Result<Self, Error> {
        // A directory left without its id by an interrupted first start
        // is opened again: `Store::open` draws an id only over a directory
        // with no files, and refuses one that holds files without an id.
        match fs::create_dir(&root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(_) => return Err(Error::Disk),
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join(".lock"))
            .map_err(|_| Error::Disk)?;
        lock.try_lock().map_err(|_| Error::Disk)?;
        let mut disk = Self {
            root,
            _lock: lock,
            pending: None,
            unsynced: Vec::new(),
            directory_syncs: 0,
            fsync_ns,
        };
        // The store's own directory, in the data directory.
        if let Some(data) = disk.root.parent().map(Path::to_path_buf) {
            disk.sync_dir(&data)?;
        }
        Ok(disk)
    }

    fn sync_dir(&mut self, dir: &Path) -> Result<(), Error> {
        self.directory_syncs += 1;
        File::open(dir)
            .and_then(|f| f.sync_all())
            .map_err(|_| Error::Disk)
    }

    /// Syncs `dir`, and the parent of every directory created since the
    /// last sync (whichever file they were created for: a file that could
    /// not be staged leaves its directories behind).
    fn sync_changed(&mut self, dir: &Path) -> Result<(), Error> {
        let mut dirs = vec![dir.to_path_buf()];
        for created in std::mem::take(&mut self.unsynced) {
            if let Some(parent) = created.parent()
                && !dirs.iter().any(|d| d == parent)
            {
                dirs.push(parent.to_path_buf());
            }
        }
        for (n, dir) in dirs.iter().enumerate() {
            if let Err(e) = self.sync_dir(dir) {
                // Still owed: a failure the store survives (a finished
                // tenure's removal) must not lose the link of a directory
                // a later file is installed under. Each is a child of the
                // directory it is synced into.
                let owed = dirs[n.max(1)..].iter().map(|d| d.join(".owed"));
                self.unsynced.extend(owed);
                return Err(e);
            }
        }
        Ok(())
    }

    /// After a tenure's last file went: removes its directory and every
    /// directory above it that this leaves empty, below `tenures/`.
    /// Returns the lowest directory left, the one that changed.
    fn prune(&mut self, tenure: &Path) -> PathBuf {
        let top = self.root.join("tenures");
        // Left by a write that could not be staged; nothing is pending.
        let _ = fs::remove_file(tenure.join("wal").join(".pending"));
        let _ = fs::remove_dir(tenure.join("wal"));
        let _ = fs::remove_file(tenure.join(".pending"));
        let mut dir = tenure.to_path_buf();
        while dir != top && dir != self.root && fs::remove_dir(&dir).is_ok() {
            self.unsynced.retain(|d| !d.starts_with(&dir));
            if !dir.pop() {
                break;
            }
        }
        dir
    }
}
impl Disk for RealDisk {
    fn files(&mut self) -> Result<BTreeMap<String, Vec<u8>>, Error> {
        /// Reads `dir` into `out`; whether it holds anything. A directory
        /// below `tenures/` left empty (a retirement cut short) is removed.
        fn walk(
            root: &Path,
            dir: &Path,
            out: &mut BTreeMap<String, Vec<u8>>,
            dirs: &mut Vec<PathBuf>,
        ) -> Result<bool, Error> {
            let mut any = false;
            for entry in fs::read_dir(dir).map_err(|_| Error::Disk)? {
                let entry = entry.map_err(|_| Error::Disk)?;
                let path = entry.path();
                let name = entry.file_name();
                let name = name.to_str().ok_or(Error::Corrupt)?;
                let kind = entry.file_type().map_err(|_| Error::Disk)?;
                if kind.is_file() && dir == root && name == ".lock" {
                    continue;
                }
                if kind.is_file() && name == ".pending" {
                    // Never installed, and nothing is pending at a start.
                    any |= fs::remove_file(&path).is_err();
                    continue;
                }
                if kind.is_dir() {
                    let kept = walk(root, &path, out, dirs)?;
                    if !kept && dir != root && fs::remove_dir(&path).is_ok() {
                        continue;
                    }
                    any = true;
                    dirs.push(path);
                } else if kind.is_file() {
                    any = true;
                    let key = path
                        .strip_prefix(root)
                        .map_err(|_| Error::Corrupt)?
                        .to_str()
                        .ok_or(Error::Corrupt)?
                        .to_owned();
                    out.insert(key, fs::read(&path).map_err(|_| Error::Disk)?);
                } else {
                    return Err(Error::Corrupt);
                }
            }
            Ok(any)
        }
        let mut out = BTreeMap::new();
        let mut dirs = vec![self.root.clone()];
        walk(&self.root, &self.root, &mut out, &mut dirs)?;
        // A process can die after rename but before the directory fsync.
        // Stabilize every complete installation found on recovery before
        // a replay can answer Held from the recovered state: each
        // directory once, whatever the number of files under it.
        for dir in dirs {
            self.sync_dir(&dir)?;
        }
        Ok(out)
    }
    fn stage(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::Disk);
        }
        let key = self.root.join(key);
        let parent = key.parent().ok_or(Error::Invalid)?;
        // Each directory created is remembered until its parent is synced.
        let mut missing = Vec::new();
        let mut dir = parent;
        while !dir.exists() {
            missing.push(dir.to_path_buf());
            dir = dir.parent().ok_or(Error::Disk)?;
        }
        for dir in missing.into_iter().rev() {
            match fs::create_dir(&dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(Error::Disk),
            }
            self.unsynced.push(dir);
        }
        let temp = parent.join(".pending");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp)
            .map_err(|_| Error::Disk)?;
        file.write_all(bytes).map_err(|_| Error::Disk)?;
        self.pending = Some(Pending::Write {
            key,
            temp,
            file,
            synced: false,
        });
        Ok(())
    }
    fn sync_file(&mut self, key: &str) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let synced = self.sync_file_timed(key);
        self.synced_for(started);
        synced
    }
    fn sync_directory(&mut self) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let synced = self.sync_directory_timed();
        self.synced_for(started);
        synced
    }
    fn remove(&mut self, key: &str) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::Disk);
        }
        self.pending = Some(Pending::Remove(self.root.join(key)));
        Ok(())
    }
}
impl RealDisk {
    fn synced_for(&self, started: std::time::Instant) {
        let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.fsync_ns.fetch_add(ns, Ordering::Relaxed);
    }
    fn sync_file_timed(&mut self, key: &str) -> Result<(), Error> {
        match &mut self.pending {
            Some(Pending::Write {
                key: target,
                file,
                synced,
                ..
            }) if *target == self.root.join(key) => {
                file.sync_all().map_err(|_| Error::Disk)?;
                *synced = true;
                Ok(())
            }
            _ => Err(Error::Disk),
        }
    }
    fn sync_directory_timed(&mut self) -> Result<(), Error> {
        let changed = match self.pending.take().ok_or(Error::Disk)? {
            Pending::Write {
                key,
                temp,
                synced: true,
                ..
            } => {
                fs::rename(temp, &key).map_err(|_| Error::Disk)?;
                key.parent().ok_or(Error::Disk)?.to_path_buf()
            }
            Pending::Remove(key) => {
                fs::remove_file(&key).map_err(|_| Error::Disk)?;
                let dir = key.parent().ok_or(Error::Disk)?;
                // A tenure's base is the last of its files to go
                // (`Store::retire`): its directory goes with it.
                if key.file_name().is_some_and(|name| name == "base") {
                    self.prune(dir)
                } else {
                    dir.to_path_buf()
                }
            }
            _ => return Err(Error::Disk),
        };
        self.sync_changed(&changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmkeep_cluster::witness::{Append, Position};

    fn append(id: StoreId, byte: u8) -> Message {
        Message::Append {
            store: id,
            append: Append {
                actor: "counter/a".into(),
                generation: 1,
                segment: Position {
                    generation: 1,
                    txid: 1,
                },
                parent: Position::default(),
                bytes: vec![byte; 32],
            },
        }
    }
    fn files(dir: &Path) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                paths.extend(files(&path));
            } else {
                paths.push(path);
            }
        }
        paths.sort();
        paths
    }

    /// `wasmkeep_witness_calls_total` counts each answer by call and kind,
    /// and `wasmkeep_witness_fsync_seconds` observes each call that wrote.
    #[test]
    fn answers_are_counted_by_call_and_kind_and_fsyncs_are_timed() {
        use crate::metrics::{METRICS, WitnessAnswer as A, WitnessCall as C};
        let count =
            |c: C, a: A| METRICS.witness_calls[c as usize][a as usize].load(Ordering::Relaxed);
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        let before = [
            count(C::Append, A::Held),
            count(C::Append, A::Behind),
            count(C::Append, A::Refused),
            count(C::Landed, A::Ok),
            count(C::Seal, A::Ok),
            count(C::Seal, A::Behind),
        ];
        let fsyncs = METRICS.witness_fsync_seconds.count();
        assert_eq!(
            w.apply(append(id, 1), None),
            Ok(Message::Held { store: id })
        );
        assert!(
            METRICS.witness_fsync_seconds.count() > fsyncs,
            "a held append synced"
        );
        // Not the child of the tenure's head: behind.
        let Message::Append {
            append: mut append_gap,
            ..
        } = append(id, 2)
        else {
            unreachable!()
        };
        append_gap.segment.txid = 5;
        append_gap.parent = Position {
            generation: 1,
            txid: 4,
        };
        assert_eq!(
            w.apply(
                Message::Append {
                    store: id,
                    append: append_gap
                },
                None
            ),
            Ok(Message::Failed { store: id })
        );
        // Another store's id: refused.
        assert_eq!(
            w.apply(append(StoreId([9; 16]), 1), None),
            Ok(Message::Failed { store: id })
        );
        let at = Position {
            generation: 1,
            txid: 1,
        };
        assert_eq!(
            w.apply(
                Message::Landed {
                    store: id,
                    actor: "counter/a".into(),
                    generation: 1,
                    head: at,
                },
                None
            ),
            Ok(Message::LandedOk { store: id })
        );
        let seal = |head| Message::Seal {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head,
        };
        // A head behind what the store knows landed: behind.
        assert_eq!(
            w.apply(seal(Position::default()), None),
            Ok(Message::Failed { store: id })
        );
        assert!(matches!(w.apply(seal(at), None), Ok(Message::Tail { .. })));
        let after = [
            count(C::Append, A::Held),
            count(C::Append, A::Behind),
            count(C::Append, A::Refused),
            count(C::Landed, A::Ok),
            count(C::Seal, A::Ok),
            count(C::Seal, A::Behind),
        ];
        for (i, (b, a)) in before.iter().zip(after).enumerate() {
            assert!(a > *b, "series {i} did not move: {before:?} {after:?}");
        }
        let page = crate::metrics::render(crate::metrics::Gauges::default());
        assert!(
            page.contains("wasmkeep_witness_calls_total{call=\"seal\",answer=\"behind\"} "),
            "{page}"
        );
        assert!(page.contains("wasmkeep_witness_fsync_seconds_bucket{le=\"0.032\"} "));
    }

    #[test]
    fn a_store_directory_left_without_its_id_opens_again() {
        let dir = tempfile::tempdir().unwrap();
        // An earlier start died after creating the directory and its lock,
        // before the id was written.
        fs::create_dir(dir.path().join("witness")).unwrap();
        fs::write(dir.path().join("witness").join(".lock"), b"").unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        drop(w);
        assert_eq!(Witness::open(dir.path(), "t/shop").unwrap().id(), id);
    }

    #[test]
    fn a_replayed_append_writes_one_file_and_a_seal_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        let request = append(id, 1);
        assert_eq!(
            w.apply(request.clone(), None),
            Ok(Message::Held { store: id })
        );
        let before = files(dir.path());
        assert_eq!(
            w.apply(request.clone(), None),
            Ok(Message::Held { store: id })
        );
        assert_eq!(files(dir.path()), before);
        assert_eq!(
            before
                .iter()
                .filter(|p| p.extension().is_some_and(|s| s == "ltx"))
                .count(),
            1
        );
        let seal = Message::Seal {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head: Position::default(),
        };
        let tail = w.apply(seal.clone(), None).unwrap();
        assert!(matches!(&tail, Message::Tail { entries, .. } if entries.len() == 1));
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        assert_eq!(w.apply(seal, None), Ok(tail));
        assert_eq!(w.apply(request, None), Ok(Message::Failed { store: id }));
        assert!(!w.empty());
    }

    #[test]
    fn actor_directories_named_like_temporary_files_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        for name in [".pending/a", ".lock/a"] {
            let mut request = append(id, 1);
            if let Message::Append { append, .. } = &mut request {
                append.actor = name.into();
            }
            assert_eq!(w.apply(request, None), Ok(Message::Held { store: id }));
        }
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 64);
    }

    #[test]
    fn a_missing_or_unknown_store_id_is_never_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        drop(w);
        let id = dir.path().join("witness/id");
        fs::write(&id, b"wasmkeep-witness-store 2\nunknown").unwrap();
        assert!(Witness::open(dir.path(), "t/shop").is_err());
        assert_eq!(fs::read(&id).unwrap(), b"wasmkeep-witness-store 2\nunknown");
        // A store that holds entries is never given a new id: without its
        // id it refuses to open. (An empty one draws a new id, which no
        // record names, so a taker asking for the old one waits.)
        fs::remove_file(&id).unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let fresh = w.id();
        assert!(matches!(
            w.apply(append(fresh, 1), None),
            Ok(Message::Held { .. })
        ));
        drop(w);
        fs::remove_file(&id).unwrap();
        assert!(Witness::open(dir.path(), "t/shop").is_err());
        assert!(!id.exists());
    }

    /// A failed installation (here a rename refused: a directory where the
    /// base goes) poisons the store until it is reopened: it never answers
    /// "held" after it.
    #[test]
    fn a_disk_failure_poisoning_the_store_never_answers_held() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let blocker = dir
            .path()
            .join("witness/tenures/t/shop/counter/a@0000000000000001/base");
        fs::create_dir_all(blocker.join("in-the-way")).unwrap();
        let request = append(w.id(), 1);
        assert!(matches!(
            w.apply(request.clone(), None),
            Ok(Message::Failed { .. })
        ));
        fs::remove_dir_all(&blocker).unwrap();
        assert!(matches!(w.apply(request, None), Ok(Message::Failed { .. })));
        assert!(w.empty());
    }

    #[test]
    fn apps_have_shares_recovered_bytes_and_counted_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let a = Witness::open(dir.path(), "t/a").unwrap();
        let b = Witness::open(dir.path(), "t/b").unwrap();
        assert_eq!(a.id(), b.id());
        {
            let s = a.node.shares();
            assert!(s.room("t/a", STORE_BYTES * 3 / 4));
            assert!(!s.room("t/a", STORE_BYTES * 3 / 4 + 1));
            assert!(!s.room("t/a", STORE_BYTES + 1));
        }
        assert!(matches!(
            a.apply(append(a.id(), 1), None),
            Ok(Message::Held { .. })
        ));
        assert!(matches!(
            b.apply(append(b.id(), 2), None),
            Ok(Message::Held { .. })
        ));
        drop(a);
        assert_eq!(gauges(), (64, 32));
        drop(b);
        let a = Witness::open(dir.path(), "t/a").unwrap();
        assert_eq!(gauges(), (64, 32));
        assert_eq!(a.node.shares().used["t/a"], 32);
    }

    #[tokio::test]
    async fn drain_is_bounded_and_landed_wakes_it_without_removing_anything() {
        let dir = tempfile::tempdir().unwrap();
        let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        assert!(!w.drain(Duration::from_millis(10)).await);
        assert!(!w.empty());
        let mut new = append(id, 2);
        if let Message::Append { append, .. } = &mut new {
            append.actor = "counter/b".into();
        }
        assert_eq!(w.apply(new, None), Ok(Message::NoRoom { store: id }));
        let wait = Arc::clone(&w);
        let waiting = tokio::spawn(async move { wait.drain(Duration::from_secs(1)).await });
        tokio::task::yield_now().await;
        w.apply(
            Message::Landed {
                store: id,
                actor: "counter/a".into(),
                generation: 1,
                head: Position {
                    generation: 1,
                    txid: 1,
                },
            },
            None,
        )
        .unwrap();
        assert!(waiting.await.unwrap());
        assert!(w.empty());
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        assert!(w.empty());
    }

    /// Bytes a previous process left (a `landed` that never arrived) are
    /// not waited for by a stop: no owner calls about them in this process.
    /// They stay on disk, under the same store id, for a takeover to seal.
    #[tokio::test(start_paused = true)]
    async fn a_stop_does_not_wait_for_bytes_a_previous_process_left() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        let started = tokio::time::Instant::now();
        assert!(w.drain_store(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the stop waited {:?} for bytes nobody will land",
            started.elapsed()
        );
        assert!(w.drain(Duration::from_secs(10)).await);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!w.empty(), "nothing swept");
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);
    }

    /// A tenure of this process whose last call is older than
    /// [`QUIET`] (its owner killed, its last `landed` lost) is not waited
    /// for either; one still being called about is, until it lands.
    #[tokio::test(start_paused = true)]
    async fn a_stop_waits_for_live_tenures_only() {
        let dir = tempfile::tempdir().unwrap();
        let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        tokio::time::advance(QUIET + Duration::from_millis(1)).await;
        let started = tokio::time::Instant::now();
        assert!(w.drain_store(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "waited {:?}",
            started.elapsed()
        );
        assert!(!w.empty(), "nothing swept");
        w.set_draining(false);

        // A live tenure beside the orphan: the stop waits for its landing.
        let mut live = append(id, 2);
        if let Message::Append { append, .. } = &mut live {
            append.actor = "counter/b".into();
        }
        assert_eq!(w.apply(live, None), Ok(Message::Held { store: id }));
        assert!(!w.drain_store(Duration::from_millis(10)).await);
        let wait = Arc::clone(&w);
        let started = tokio::time::Instant::now();
        let waiting = tokio::spawn(async move { wait.drain_store(Duration::from_secs(10)).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!waiting.is_finished(), "a live tenure is waited for");
        w.apply(
            Message::Landed {
                store: id,
                actor: "counter/b".into(),
                generation: 1,
                head: Position {
                    generation: 1,
                    txid: 1,
                },
            },
            None,
        )
        .unwrap();
        assert!(waiting.await.unwrap());
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);

        // A live tenure that never lands is waited for until it has been
        // quiet for [`QUIET`], not for the whole limit.
        w.set_draining(false);
        let mut quiet = append(id, 3);
        if let Message::Append { append, .. } = &mut quiet {
            append.actor = "counter/c".into();
        }
        assert_eq!(w.apply(quiet, None), Ok(Message::Held { store: id }));
        let started = tokio::time::Instant::now();
        assert!(w.drain_store(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() >= QUIET - Duration::from_millis(1)
                && started.elapsed() < QUIET + Duration::from_millis(100),
            "waited {:?}",
            started.elapsed()
        );
    }

    /// A tenant named like the store's own file, and an actor's name the
    /// disk cannot hold: refused for that call, never poisoning the store
    /// that holds every other app's writes.
    #[test]
    fn one_bad_path_poisons_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let odd = Witness::open(dir.path(), "id/shop").unwrap();
        let other = Witness::open(dir.path(), "t/shop").unwrap();
        let id = odd.id();
        assert_eq!(
            odd.apply(append(id, 1), None),
            Ok(Message::Held { store: id })
        );
        let mut long = append(id, 2);
        if let Message::Append { append, .. } = &mut long {
            append.actor = format!("counter/{}", "x".repeat(300));
        }
        assert!(matches!(
            other.apply(long, None),
            Ok(Message::Failed { .. })
        ));
        assert_eq!(
            other.apply(append(id, 3), None),
            Ok(Message::Held { store: id })
        );
        drop((odd, other));
        let w = Witness::open(dir.path(), "id/shop").unwrap();
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 64);
    }

    /// Bytes left on the store (a `landed` that never arrived) never keep a
    /// drain from reporting: a pass does not wait for them, and once the
    /// drain has waited its bound it reports, saying what is left.
    #[tokio::test(start_paused = true)]
    async fn a_drain_with_leftover_bytes_reports_once_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        w.apply(append(w.id(), 1), None).unwrap();
        let started = tokio::time::Instant::now();
        assert!(!w.drain_pass().await);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a pass waited {:?}",
            started.elapsed()
        );
        tokio::time::advance(DRAIN_WAIT + Duration::from_secs(1)).await;
        let started = tokio::time::Instant::now();
        assert!(w.drain_pass().await, "reported once its bound passed");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!w.empty(), "nothing swept");
    }

    // Invoked only by the parent test, which kills this process between
    // writing a partial temporary segment and syncing/installing it.
    #[test]
    fn kill_writer() {
        let Some(dir) = std::env::var_os("WASMKEEP_WITNESS_KILL_DIR") else {
            return;
        };
        let root = PathBuf::from(dir).join("witness");
        let mut store = Store::open(
            RealDisk::open(root.clone(), Arc::default()).unwrap(),
            StoreId([3; 16]),
            STORE_BYTES,
        )
        .unwrap();
        let Message::Append { mut append, .. } = append(store.id(), 1) else {
            unreachable!()
        };
        append.actor = "t/shop/counter/a".into();
        store.append(store.id(), append).unwrap();
        let mut disk = store.into_disk();
        disk.stage("tenures/t/shop/counter/a@0000000000000001/wal/0000000000000002-0000000000000001-0000000000000001.ltx", b"torn").unwrap();
        fs::write(root.join("../ready"), b"ready").unwrap();
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn a_torn_file_after_a_kill_is_not_held() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cluster::witness::tests::kill_writer",
                "--test-threads",
                "1",
            ])
            .env("WASMKEEP_WITNESS_KILL_DIR", dir.path())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !dir.path().join("ready").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        let ready = dir.path().join("ready").exists();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(ready, "child reached the partial write");
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), StoreId([3; 16]));
        let tail = w
            .apply(
                Message::Seal {
                    store: w.id(),
                    actor: "counter/a".into(),
                    generation: 1,
                    head: Position::default(),
                },
                None,
            )
            .unwrap();
        assert!(
            matches!(tail, Message::Tail { entries, .. } if entries.len() == 1 && entries[0].segment.txid == 1)
        );
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);
    }

    fn segment(id: StoreId, actor: &str, generation: u64, txid: u64) -> Message {
        Message::Append {
            store: id,
            append: Append {
                actor: actor.into(),
                generation,
                segment: Position { generation, txid },
                parent: Position {
                    generation: if txid == 1 { 0 } else { generation - 1 },
                    txid: txid - 1,
                },
                bytes: vec![7; 32],
            },
        }
    }
    fn landed(id: StoreId, actor: &str, generation: u64, txid: u64) -> Message {
        Message::Landed {
            store: id,
            actor: actor.into(),
            generation,
            head: Position { generation, txid },
        }
    }

    /// A tenure that holds nothing is removed, directory and all, once a
    /// later tenure of its actor is on the store; the store opens again
    /// without it. Before, every acquisition left a directory for good.
    #[test]
    fn a_finished_tenure_is_removed_with_its_directory() {
        let dir = tempfile::tempdir().unwrap();
        let tenures = dir.path().join("witness/tenures/t/shop");
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        for (actor, generations) in [("counter/a", 3), ("solo/x", 1)] {
            for generation in 1..=generations {
                assert_eq!(
                    w.apply(segment(id, actor, generation, generation), None),
                    Ok(Message::Held { store: id })
                );
                assert_eq!(
                    w.apply(landed(id, actor, generation, generation), None),
                    Ok(Message::LandedOk { store: id })
                );
            }
        }
        let kept = |name: &str| tenures.join(name).exists();
        assert!(!kept("counter/a@0000000000000001"));
        assert!(!kept("counter/a@0000000000000002"));
        assert!(kept("counter/a@0000000000000003/base"));
        assert!(kept("solo/x@0000000000000001/base"));
        assert_eq!(w.node.state().store.tenures(), 2);
        // A late append of a tenure that is over is refused.
        assert_eq!(
            w.apply(segment(id, "counter/a", 1, 2), None),
            Ok(Message::Failed { store: id })
        );
        assert!(!kept("counter/a@0000000000000001"));
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        assert_eq!(w.node.state().store.tenures(), 2);
        assert!(w.empty());
    }

    /// An app deleted and created again starts its generations over. The
    /// store keeps the epoch it last served the app at: under another, what
    /// it held of the earlier app is removed before any call, so the new
    /// app's first tenure is held. Left there, the old tenure (generation
    /// 9) refused every append of the new app below it.
    #[test]
    fn an_app_created_again_never_meets_its_old_tenures() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
        let other = Witness::open_at(dir.path(), "t/shop2", Some(&epoch("first"))).unwrap();
        let id = w.id();
        for generation in [8, 9] {
            assert_eq!(
                w.apply(segment(id, "counter/a", generation, generation), None),
                Ok(Message::Held { store: id })
            );
        }
        assert_eq!(
            other.apply(segment(id, "counter/a", 9, 9), None),
            Ok(Message::Held { store: id })
        );
        // The generation going down, with the old tenures there.
        assert_eq!(
            w.apply(segment(id, "counter/a", 1, 1), None),
            Ok(Message::Failed { store: id })
        );
        drop(w);
        // The same epoch: the same app, everything kept.
        let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
        assert!(!w.empty());
        assert_eq!(w.node.state().store.tenures(), 3);
        drop(w);
        let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("second"))).unwrap();
        assert!(w.empty());
        assert_eq!(w.node.state().store.tenures(), 1, "the other app's");
        assert!(!other.empty());
        assert!(
            !dir.path()
                .join("witness/tenures/t/shop/counter/a@0000000000000009")
                .exists()
        );
        assert_eq!(
            w.apply(segment(id, "counter/a", 1, 1), None),
            Ok(Message::Held { store: id })
        );
        let sealed = w.apply(
            Message::Seal {
                store: id,
                actor: "counter/a".into(),
                generation: 1,
                head: Position::default(),
            },
            None,
        );
        assert!(matches!(sealed, Ok(Message::Tail { entries, .. }) if entries.len() == 1));
        drop(w);
        // Kept across a restart at the new epoch.
        let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("second"))).unwrap();
        assert!(!w.empty());
        // A deleted app's tenures go when its node stops serving it.
        assert_eq!(w.forget_app().unwrap(), (1, 32));
        assert!(w.empty());
        assert_eq!(w.node.state().store.tenures(), 1);
    }

    fn epoch(epoch: &str) -> crate::apps::WitnessEpoch {
        crate::apps::WitnessEpoch {
            epoch: epoch.into(),
            recreated_since: false,
            evidence: None,
        }
    }

    /// A store with no epoch on record, on a node that has not served the
    /// app since it was created again (its local marker differed from the
    /// bucket's): what the store holds under the app's name is the earlier
    /// app's, and goes. Another app's stays.
    #[test]
    fn a_store_with_no_epoch_forgets_an_app_created_again_since_the_node_served_it() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let other = Witness::open(dir.path(), "t/shop2").unwrap();
        let id = w.id();
        w.apply(segment(id, "counter/a", 9, 9), None).unwrap();
        other.apply(segment(id, "counter/a", 9, 9), None).unwrap();
        drop(w);
        let evidence = dir.path().join("evidence");
        fs::write(&evidence, b"").unwrap();
        let again = crate::apps::WitnessEpoch {
            epoch: "second".into(),
            recreated_since: true,
            evidence: Some(evidence.clone()),
        };
        let w = Witness::open_at(dir.path(), "t/shop", Some(&again)).unwrap();
        assert!(w.empty());
        assert!(!other.empty());
        assert!(!evidence.exists(), "acted on, and the epoch recorded");
        assert_eq!(
            w.apply(segment(id, "counter/a", 1, 1), None),
            Ok(Message::Held { store: id })
        );
        drop(w);
        // The epoch is on record now: the same answer again changes nothing.
        let w = Witness::open_at(dir.path(), "t/shop", Some(&again)).unwrap();
        assert!(!w.empty());
    }

    /// Two apps of one tenant started together (a node file starts its
    /// apps at once) each record their own epoch. With one temporary file
    /// for the tenant, one app's record could hold the other's epoch, and
    /// its next start then removed everything the store held of it.
    #[test]
    fn two_apps_of_one_tenant_starting_together_keep_their_own_epochs() {
        for round in 0..40 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_path_buf();
            let start = Arc::new(std::sync::Barrier::new(2));
            let threads: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|app| {
                    let (path, start) = (path.clone(), Arc::clone(&start));
                    std::thread::spawn(move || {
                        start.wait();
                        let name = format!("t/{app}");
                        let w = Witness::open_at(&path, &name, Some(&epoch(app))).unwrap();
                        let id = w.id();
                        w.apply(segment(id, "counter/a", 1, 1), None).unwrap();
                    })
                })
                .collect();
            for t in threads {
                t.join().unwrap();
            }
            for app in ["a", "b"] {
                let record = path.join(format!("witness-apps/t/{app}.epoch"));
                assert_eq!(fs::read_to_string(record).unwrap(), app, "round {round}");
                let w = Witness::open_at(&path, &format!("t/{app}"), Some(&epoch(app))).unwrap();
                assert!(!w.empty(), "round {round}: {app} lost what its store held");
            }
        }
    }

    /// A poisoned store ends the background removal of finished tenures
    /// instead of being asked again every few milliseconds for good.
    #[test]
    fn retiring_stops_on_a_poisoned_store() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        // A directory where a base goes: the installation fails, and the
        // store is poisoned.
        let blocker = dir
            .path()
            .join("witness/tenures/t/shop/counter/a@0000000000000001/base");
        fs::create_dir_all(blocker.join("in-the-way")).unwrap();
        assert_eq!(
            w.apply(append(id, 1), None),
            Ok(Message::Failed { store: id })
        );
        assert_eq!(w.node.state().store.retire(), Err(Error::Poisoned));
        let node = Arc::clone(&w.node);
        let done = std::thread::spawn(move || node.retire(Duration::from_millis(1)));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !done.is_finished() {
            assert!(std::time::Instant::now() < deadline, "the loop never ended");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A store that kept no epoch (written before one was kept) keeps its
    /// tenures at its first start with one: they may hold writes a
    /// takeover still needs.
    #[test]
    fn a_store_with_no_epoch_on_record_keeps_its_tenures() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        drop(w);
        let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
        assert!(!w.empty());
        drop(w);
        let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
        assert!(!w.empty());
    }

    /// A store left by a version that kept every tenure is cleaned at the
    /// start, and an actor's last tenure takes its class's directory with
    /// it only when nothing else is there.
    #[test]
    fn a_start_removes_the_tenures_an_earlier_version_left() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        drop(w);
        let root = dir.path().join("witness/tenures/t/shop/counter");
        let position = |g: u64, t: u64| format!("{g:016x} {t:016x}\n");
        for generation in 1..=4_u64 {
            let tenure = root.join(format!("a@{generation:016x}"));
            fs::create_dir_all(tenure.join("wal")).unwrap();
            fs::write(
                tenure.join("base"),
                position(generation - 1, generation - 1),
            )
            .unwrap();
            fs::write(tenure.join("landed"), position(generation, generation)).unwrap();
        }
        // Left empty by a removal cut short.
        fs::create_dir_all(
            dir.path()
                .join("witness/tenures/t/shop/gone/b@0000000000000001/wal"),
        )
        .unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        assert_eq!(w.node.state().store.tenures(), 1);
        let left: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(left, ["a@0000000000000004"]);
        assert!(!dir.path().join("witness/tenures/t/shop/gone").exists());
    }

    /// A node asked to drain refuses a new append (which ends the level
    /// for that tenure: nothing more is held here), where it answered "no
    /// room" and was asked again at every write. What it holds is still
    /// answered: a replay, a landing, a seal.
    #[test]
    fn a_draining_node_refuses_new_appends_and_answers_for_what_it_holds() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        assert_eq!(
            w.apply(append(id, 1), None),
            Ok(Message::Held { store: id })
        );
        w.set_node_draining(true);
        assert_eq!(
            w.apply(segment(id, "counter/a", 1, 2), None),
            Ok(Message::Failed { store: id })
        );
        assert_eq!(
            w.apply(segment(id, "counter/b", 1, 1), None),
            Ok(Message::Failed { store: id })
        );
        assert_eq!(
            w.apply(append(id, 1), None),
            Ok(Message::Held { store: id }),
            "the replay of a held append"
        );
        assert_eq!(
            w.apply(landed(id, "counter/a", 1, 1), None),
            Ok(Message::LandedOk { store: id })
        );
        assert!(w.empty());
        // A stop alone keeps the level: "no room".
        w.set_node_draining(false);
        w.set_draining(true);
        assert_eq!(
            w.apply(segment(id, "counter/b", 1, 1), None),
            Ok(Message::NoRoom { store: id })
        );
        w.set_draining(false);
        assert_eq!(
            w.apply(segment(id, "counter/b", 1, 1), None),
            Ok(Message::Held { store: id })
        );
    }

    /// A file installed in a directory that exists syncs that directory
    /// alone; a new tenure syncs each directory it created into its parent
    /// once. Every ancestor up to the data directory was synced for every
    /// file before.
    #[test]
    fn an_installation_syncs_only_the_directories_it_changed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("witness");
        let mut disk = RealDisk::open(root.clone(), Arc::new(AtomicU64::new(0))).unwrap();
        let install = |disk: &mut RealDisk, key: &str| {
            let before = disk.directory_syncs;
            disk.stage(key, b"x").unwrap();
            disk.sync_file(key).unwrap();
            disk.sync_directory().unwrap();
            disk.directory_syncs - before
        };
        let tenure = "tenures/t/shop/counter/a@0000000000000001";
        // The file's directory, and the parents of the five created.
        assert_eq!(install(&mut disk, &format!("{tenure}/base")), 6);
        assert_eq!(install(&mut disk, &format!("{tenure}/sealed")), 1);
        // Its wal directory, into the tenure's.
        assert_eq!(install(&mut disk, &format!("{tenure}/wal/1.ltx")), 2);
        assert_eq!(install(&mut disk, &format!("{tenure}/wal/2.ltx")), 1);
        let remove = |disk: &mut RealDisk, key: &str| {
            let before = disk.directory_syncs;
            disk.remove(key).unwrap();
            disk.sync_directory().unwrap();
            disk.directory_syncs - before
        };
        for file in ["wal/1.ltx", "wal/2.ltx", "sealed"] {
            assert_eq!(remove(&mut disk, &format!("{tenure}/{file}")), 1);
        }
        assert!(root.join(tenure).join("wal").exists());
        // The last file of the tenure: its directories go, up to the
        // store's `tenures/`, which is the one synced.
        assert_eq!(remove(&mut disk, &format!("{tenure}/base")), 1);
        assert!(root.join("tenures").exists());
        assert!(!root.join("tenures/t").exists());
        // A start syncs each directory once, whatever it holds.
        for n in 0..20 {
            install(&mut disk, &format!("{tenure}/wal/{n}.ltx"));
        }
        let before = disk.directory_syncs;
        assert_eq!(disk.files().unwrap().len(), 20);
        assert_eq!(disk.directory_syncs - before, 7);
    }

    /// Segment `txid` of `actor`'s tenure 1, its bytes all `byte`.
    fn held_segment(id: StoreId, actor: &str, txid: u64, byte: u8) -> Message {
        Message::Append {
            store: id,
            append: Append {
                actor: actor.into(),
                generation: 1,
                segment: Position {
                    generation: 1,
                    txid,
                },
                parent: Position {
                    generation: u64::from(txid > 1),
                    txid: txid - 1,
                },
                bytes: vec![byte; 32],
            },
        }
    }

    /// What an in-order bucket shows of `held`'s tenure of segments made
    /// by [`held_segment`]: every key from its first held segment to its
    /// last, and `last` under the last one's.
    fn shows(held: &Held, last: Option<Vec<u8>>) -> SweepRead {
        SweepRead {
            last: last.map(bytes::Bytes::from),
            keys: (held.first.txid..=held.segment.txid)
                .map(|txid| {
                    format!(
                        "wal/{txid:016x}-{:016x}-{:016x}.ltx",
                        held.generation,
                        u64::from(txid > 1)
                    )
                })
                .collect(),
        }
    }

    /// What a sweep's bucket read was asked.
    #[derive(Default)]
    struct Bucket {
        asked: Mutex<Vec<(String, String)>>,
    }

    impl Bucket {
        fn asked(&self) -> Vec<(String, String)> {
            self.asked.lock().unwrap().clone()
        }
    }

    /// The issue's case: the owner's last landing never came, and nothing
    /// called about the tenure since. Before the age nothing is asked;
    /// after it the bucket returns the segment, and the bytes go, so a
    /// drain no longer waits for them or warns.
    #[tokio::test(start_paused = true)]
    async fn a_quiet_tenure_the_bucket_holds_is_swept_and_a_drain_reports_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        w.apply(held_segment(w.id(), "counter/a", 1, 5), None)
            .unwrap();
        w.apply(held_segment(w.id(), "counter/a", 2, 6), None)
            .unwrap();
        let age = Duration::from_secs(60);
        let bucket = Bucket::default();
        let read = |tail: String, held: Held| {
            bucket.asked.lock().unwrap().push((tail, held.key()));
            let read = shows(&held, Some(vec![6; 32]));
            async move { Ok(read) }
        };
        assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
        assert!(bucket.asked().is_empty(), "nothing is asked before the age");
        tokio::time::advance(age).await;
        assert_eq!(
            w.sweep_with(age, read).await,
            SweepPass {
                dropped: 1,
                kept: 0
            }
        );
        assert_eq!(
            bucket.asked(),
            vec![(
                "counter/a".to_owned(),
                "wal/0000000000000002-0000000000000001-0000000000000001.ltx".to_owned()
            )],
            "the history key's tail and the segment's key in it"
        );
        assert!(w.empty());
        assert_eq!(w.node.state().store.bytes(), 0);
        let started = tokio::time::Instant::now();
        assert!(w.drain_pass().await, "nothing left to wait for");
        assert_eq!(started.elapsed(), Duration::ZERO);
        // The tenure is the actor's newest: its landing mark stays, and a
        // takeover with a listing behind it is told so.
        let behind = w.apply(
            Message::Seal {
                store: w.id(),
                actor: "counter/a".into(),
                generation: 1,
                head: Position {
                    generation: 1,
                    txid: 1,
                },
            },
            None,
        );
        assert_eq!(behind, Ok(Message::Failed { store: w.id() }));
    }

    /// A segment the bucket does not return (not there, a history removed
    /// whole, other bytes under its key, a bucket that does not answer) or
    /// an actor named by a digest: kept, and not asked again before
    /// another age.
    #[tokio::test(start_paused = true)]
    async fn a_tenure_the_bucket_does_not_show_covered_is_kept_and_judged_an_age_later() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        for actor in ["counter/a", "counter/b", "counter/c", "counter/H0123"] {
            w.apply(held_segment(w.id(), actor, 1, 5), None).unwrap();
        }
        let age = Duration::from_secs(60);
        let bucket = Bucket::default();
        let read = |tail: String, held: Held| {
            bucket
                .asked
                .lock()
                .unwrap()
                .push((tail.clone(), held.key()));
            async move {
                match tail.as_str() {
                    "counter/a" => Ok(SweepRead::default()),
                    "counter/b" => Ok(shows(&held, Some(vec![9; 32]))),
                    _ => Err("no answer".to_owned()),
                }
            }
        };
        tokio::time::advance(age).await;
        assert_eq!(
            w.sweep_with(age, read).await,
            SweepPass {
                dropped: 0,
                kept: 4
            }
        );
        let tails: Vec<String> = bucket.asked().into_iter().map(|(t, _)| t).collect();
        assert_eq!(
            tails,
            ["counter/a", "counter/b", "counter/c"],
            "never the digest"
        );
        assert_eq!(w.node.state().store.bytes(), 4 * 32);
        tokio::time::advance(age / 2).await;
        assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
        assert_eq!(bucket.asked().len(), 3, "not asked again before an age");
        tokio::time::advance(age / 2).await;
        assert_eq!(w.sweep_with(age, read).await.kept, 4);
        assert_eq!(bucket.asked().len(), 6);
        assert_eq!(w.node.state().store.bytes(), 4 * 32);
    }

    /// An owner that calls while the bucket is read: the judgment is left
    /// (its stamp moved), and the tenure is quiet again only from that
    /// call.
    #[tokio::test(start_paused = true)]
    async fn a_call_while_the_bucket_is_read_leaves_the_tenure_for_later() {
        let dir = tempfile::tempdir().unwrap();
        let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
        w.apply(held_segment(w.id(), "counter/a", 1, 5), None)
            .unwrap();
        let age = Duration::from_secs(60);
        tokio::time::advance(age).await;
        let owner = Arc::clone(&w);
        let read = |_tail: String, held: Held| {
            let owner = Arc::clone(&owner);
            async move {
                owner
                    .apply(held_segment(owner.id(), "counter/a", 2, 6), None)
                    .unwrap();
                Ok(shows(&held, Some(vec![5; 32])))
            }
        };
        assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
        assert_eq!(w.node.state().store.bytes(), 64);
        tokio::time::advance(age / 2).await;
        let none = |_: String, _: Held| async { Ok(SweepRead::default()) };
        assert_eq!(w.sweep_with(age, none).await, SweepPass::default());
    }

    /// One app's sweep judges its own tenures only, on a store two apps
    /// share.
    #[tokio::test(start_paused = true)]
    async fn an_apps_sweep_judges_only_its_own_tenures() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let other = Witness::open(dir.path(), "t/other").unwrap();
        other
            .apply(held_segment(w.id(), "counter/a", 1, 5), None)
            .unwrap();
        let age = Duration::from_secs(60);
        tokio::time::advance(age).await;
        let all = |_: String, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
        assert_eq!(w.sweep_with(age, all).await, SweepPass::default());
        assert!(!other.empty());
        assert_eq!(other.sweep_with(age, all).await.dropped, 1);
        assert!(other.empty());
    }

    /// #621: a sweep's read of the bucket, under every node prefix: the
    /// history's snapshots, its segment keys from the tenure's first held
    /// one up to its last held (and no further: the snapshot here is below
    /// it), never another actor's whose name starts the same, and the last
    /// held segment's bytes.
    #[tokio::test]
    async fn a_sweep_lists_and_reads_the_history_where_its_uploaders_wrote_it() {
        use object_store::ObjectStoreExt as _;
        let segment = |txid: u64, generation: u64, parent: u64| {
            format!("wal/{txid:016x}-{generation:016x}-{parent:016x}.ltx")
        };
        let snapshot = "snapshot/0000000000000001-0000000000000001.ltx".to_owned();
        for prefix in ["", "p", "p/"] {
            let store: Arc<dyn object_store::ObjectStore> =
                Arc::new(object_store::memory::InMemory::new());
            let mut config =
                super::super::ClusterConfig::new("n1", "http://n1", Arc::clone(&store));
            config.prefix = prefix.into();
            let c = Cluster::new(
                &config,
                &wasmkeep_cluster::state_root::StateRoot::new("ignored/", "acme", "blog"),
            )
            .unwrap();
            let address = wasmkeep_runtime::ActorAddress::new("acme", "chat", "room-1").unwrap();
            let sibling = wasmkeep_runtime::ActorAddress::new("acme", "chat", "room-10").unwrap();
            let wire = super::super::witness_actor(&address).unwrap();
            let tail = super::super::witness_client::history_tail(&wire).unwrap();
            let dir = tempfile::tempdir().unwrap();
            let w = Witness::open(dir.path(), "acme/blog").unwrap();
            for txid in 2..=3 {
                w.apply(held_segment(w.id(), &wire, txid, 5), None).unwrap();
            }
            let held = w.node.state().store.held().next().unwrap();
            let history = c.history_key(&address);
            let objects = [
                (format!("{history}/{}", segment(1, 1, 0)), vec![5; 32]),
                (format!("{history}/{}", segment(2, 1, 1)), vec![5; 32]),
                (format!("{history}/{}", segment(3, 1, 1)), vec![5; 32]),
                (format!("{history}/{}", segment(4, 1, 1)), vec![5; 32]),
                (format!("{history}/{snapshot}"), vec![1]),
                (
                    format!("{}/{}", c.history_key(&sibling), segment(2, 1, 1)),
                    vec![5; 32],
                ),
            ];
            for (key, bytes) in objects {
                store
                    .put(&super::super::StorePath::from(key), bytes.into())
                    .await
                    .unwrap();
            }
            let read = c.witness_sweep_read(tail, &held).await.unwrap();
            assert_eq!(
                read.last.as_deref(),
                Some(&[5; 32][..]),
                "prefix {prefix:?}"
            );
            assert_eq!(
                read.keys,
                [segment(2, 1, 1), segment(3, 1, 1), snapshot.clone()].into(),
                "prefix {prefix:?}"
            );
            // Other bytes under the last segment's key: not read.
            store
                .put(
                    &super::super::StorePath::from(format!("{history}/{}", segment(3, 1, 1))),
                    vec![5; 8].into(),
                )
                .await
                .unwrap();
            assert_eq!(c.witness_sweep_read(tail, &held).await.unwrap().last, None);
        }
    }

    /// Holds segments `1..=n` of `actor`'s tenure 1.
    fn hold(w: &Witness, actor: &str, n: u64) {
        for txid in 1..=n {
            w.apply(held_segment(w.id(), actor, txid, 5), None).unwrap();
        }
    }

    /// #620: a large tenure is dropped [`SWEEP_STEP`] segments under one
    /// turn of the store's lock: between two steps the lock is free, and
    /// another tenure's append is answered.
    #[tokio::test(start_paused = true)]
    async fn a_large_tenure_is_swept_in_steps_with_the_lock_free_between_them() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let n = 2 * SWEEP_STEP as u64 + 1;
        hold(&w, "counter/a", n);
        let age = Duration::from_secs(60);
        tokio::time::advance(age).await;
        let steps = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let seen = Arc::clone(&steps);
        w.between_steps.lock().unwrap().0 = Some(Box::new(move |w: &Witness| {
            let step = seen.fetch_add(1, Ordering::SeqCst) + 1;
            // Answered while the sweep is between two steps.
            assert_eq!(
                w.apply(held_segment(w.id(), "counter/b", step, 6), None),
                Ok(Message::Held { store: w.id() })
            );
            let left = w.node.state().store.bytes();
            assert_eq!(
                left,
                (n as usize - step as usize * SWEEP_STEP) * 32 + step as usize * 32
            );
        }));
        let read = |_: String, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
        assert_eq!(
            w.sweep_with(age, read).await,
            SweepPass {
                dropped: 1,
                kept: 0
            }
        );
        assert_eq!(steps.load(Ordering::SeqCst), 2, "three steps, two gaps");
        // What is left is the other tenure's, appended between the steps.
        assert_eq!(w.node.state().store.bytes(), 2 * 32);
    }

    /// #620: the owner calls about the tenure between two steps (it came
    /// back): the sweep stops there, and what is left, up to the segment
    /// judged and above it, is for a pass an age after that call.
    #[tokio::test(start_paused = true)]
    async fn a_call_between_two_steps_stops_the_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let n = 2 * SWEEP_STEP as u64 + 1;
        hold(&w, "counter/a", n);
        let age = Duration::from_secs(60);
        tokio::time::advance(age).await;
        w.between_steps.lock().unwrap().0 = Some(Box::new(move |w: &Witness| {
            w.apply(held_segment(w.id(), "counter/a", n + 1, 5), None)
                .unwrap();
        }));
        let read = |_: String, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
        assert_eq!(w.sweep_with(age, read).await.dropped, 1, "in part");
        let left = (n as usize + 1 - SWEEP_STEP) * 32;
        assert_eq!(w.node.state().store.bytes(), left);
        w.between_steps.lock().unwrap().0 = None;
        tokio::time::advance(age / 2).await;
        assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
        assert_eq!(w.node.state().store.bytes(), left);
    }
}
