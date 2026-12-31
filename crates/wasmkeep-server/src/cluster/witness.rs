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
//!
//! A disk put back from an older copy has the right store id: before an app's
//! lease is written again it is compared with the store's beat ([`beat`]),
//! and an older store is set aside ([`NodeStore::set_aside`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use crate::actor::reclaim::{Ground, removed_ground};
use http_body_util::BodyExt;
use hyper::{Request, Response, StatusCode};
use wasmkeep_cluster::takeover::Over;
use wasmkeep_cluster::witness::{
    ANSWER_WAIT, Answer, BACKLOG_AGE, Disk, Error, Held, STORE_BYTES, Shown, Store, StoreId, Swept,
    beat::{self, Beat, Older, Said, Says},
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
/// that holds bytes before a sweep asks the bucket about it
/// ([`ClusterConfig::witness_sweep_age`](super::ClusterConfig)): an hour.
/// Counted on this process's monotonic clock from the tenure's last call,
/// or from the store's opening for a tenure not called about since: a
/// node restarted more often than this sweeps nothing. The sweep's safety
/// does not rest on it: it drops only segments of a tenure the ownership
/// record shows over, or that the bucket shows ([`Store::sweep`]).
pub(crate) const SWEEP_AGE: Duration = Duration::from_secs(3600);
/// How long after its start a node looks, once, for tenures it holds that were
/// given up while it was away ([`Witness::say_given_up`]).
const SAID_AFTER: Duration = Duration::from_secs(5);
/// The tenures it looks at then, one GET of an ownership record each.
const SAID_TENURES: usize = 100;
/// The tenures one sweep pass asks the bucket about, at most: one GET of
/// the actor's ownership record each and, unless that shows the tenure
/// over, a listing of its history's segment keys from its first held one
/// to its last (a page for most), and one GET of one segment (at most one
/// append's bytes). The oldest first; one the bucket did not show covered is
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
/// The list requests of ownership records one pass sends at most to find the
/// names of digests ([`Names`]), whatever the number of tenures, and the
/// keys of each (few in this crate's tests).
const SWEEP_NAME_PAGES: usize = if cfg!(test) { 2 } else { 100 };
const SWEEP_NAME_PAGE_KEYS: usize = if cfg!(test) { 2 } else { 1000 };
/// How long after a listing that showed no key for a digest the next one
/// looks for it.
const SWEEP_NAMES_AGAIN: Duration = Duration::from_secs(24 * 3600);
/// The segment keys a sweep lists at most, from a tenure's first held
/// transaction to its last held one. They count every generation's keys
/// in that range, not only the tenure's (late segments of an earlier
/// owner, a later one's after a loss), so the bound is a tenure's most
/// held and a page more: a listing that stops at it shows less, and keeps
/// bytes.
const SWEEP_KEYS: usize = wasmkeep_cluster::witness::TENURE_ENTRIES + 1000;

/// What a sweep read of a tenure's history in the bucket
/// ([`Cluster::witness_sweep_read`]).
#[derive(Debug, Default, Clone)]
pub(crate) struct SweepRead {
    /// The bytes under the last held segment's key: `None` for no such
    /// object, one of another length (not read), or one that the app takes no
    /// more ([`Cluster::witness_sweep_get`]).
    pub(crate) last: Option<bytes::Bytes>,
    /// The segment keys listed, relative to the history (`wal/...`), from
    /// the first held one to the last.
    pub(crate) keys: BTreeSet<String>,
    /// Why the tenure is over, by the actor's ownership record: the history
    /// was not read.
    pub(crate) over: Option<Over>,
}

/// A tenure that holds bytes ([`Witness::holding`]).
#[derive(Debug, Clone)]
pub(crate) struct Quiet {
    /// The actor, as the store names it, without its app.
    pub(crate) actor: String,
    pub(crate) generation: u64,
    /// Which tenure of that name ([`Held::serial`]).
    pub(crate) serial: u64,
    /// The last call, or the store's opening.
    pub(crate) since: tokio::time::Instant,
    /// What the actor's keys end in; `None` for one held by a digest whose
    /// name is not found.
    pub(crate) tail: Option<String>,
}

impl Quiet {
    pub(crate) fn key(&self) -> (String, u64, u64) {
        (self.actor.clone(), self.generation, self.serial)
    }
}

/// What an absent record rests on this pass, read once, by the first tenure
/// whose actor has none: [`removed_ground`].
#[derive(Debug, Default)]
pub(crate) struct Removed {
    /// The folder of the reclaim's marker, and the app's in the store:
    /// `None` takes no actor for removed.
    dirs: Option<(PathBuf, PathBuf)>,
    ground: tokio::sync::OnceCell<Option<Ground>>,
}

const STORE: &str = "witness";

/// The folder of `app`'s tenures in the witness store over `data`.
pub(crate) fn folder_of(data: &Path, app: &str) -> PathBuf {
    data.join(STORE).join("tenures").join(app)
}

/// What a sweep knows of the actors this store holds by a digest of their
/// name (`witness_client::witness_actor`): their keys, once a listing of
/// their class's ownership records showed one of that digest. In memory: a
/// restart looks again. Kept only for tenures that hold bytes.
#[derive(Debug, Default)]
struct Names {
    /// The tail of its keys (`<class>/<segment>`), by actor.
    found: BTreeMap<String, String>,
    /// By tenure, when a whole listing begun after the tenure was held
    /// last showed no key of its actor, and how many such listings did, each
    /// [`SWEEP_NAMES_AGAIN`] after the one before.
    missed: BTreeMap<Looked, (tokio::time::Instant, u32)>,
    /// The listing under way.
    at: Option<Search>,
    /// The tenures whose actor had no record, on the ground of a removal,
    /// at the judgment before this one.
    absent: BTreeSet<Looked>,
}

/// A listing of a class's ownership records for the names of digests, over
/// as many passes as it takes.
#[derive(Debug)]
struct Search {
    class: String,
    /// The last key read, as written.
    after: Option<String>,
    /// The tenures looked for since its first key: only these it can miss.
    looking: BTreeSet<Looked>,
    /// A key was met that this version does not read: it may be any
    /// actor's, so the listing proves none missing.
    unread: bool,
}

/// The files of the stores' beats, in the data directory, each with its store's
/// id after this. Not in the store's own directory, where a node of an earlier
/// version refuses a file that it does not know. By store, so that a store that
/// is put aside and back by hand finds its own.
const BEAT: &str = "witness-beat-";
/// The directory that an older store is set aside in, its id after this.
const OLDER: &str = "witness-older-";
/// How long a lease write waits for the beat's file. A disk slower than that
/// leaves the lease its last number for that write, and never the lease late.
pub(super) const BEAT_WAIT: Duration = Duration::from_millis(500);
/// How long after it was opened a store waits for the apps that this process serves
/// from it before it answers for one of them: the start check of a node that was
/// killed takes 15 s, for all its apps at once.
const HEARD_WAIT: Duration = Duration::from_secs(20);
/// How long an app's start waits for the comparison, which writes only if the store
/// is an older copy. A disk that hangs then ends the start, for another try.
const COMPARE_WAIT: Duration = Duration::from_secs(10);

/// How long an app's start waits for this process to finish closing the
/// store it opens: closing its files is all that is left by then.
const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// A disk error of the store: `doing` to `path`, and what the system said.
fn io(doing: &str, path: &Path) -> impl FnOnce(std::io::Error) -> Error {
    move |e| Error::Disk(format!("{doing} {}: {e}", path.display()))
}

/// Puts `bytes` in the place of `file`, on disk once this returns.
fn install(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let (Some(parent), Some(name)) = (file.parent(), file.file_name()) else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    let temp = parent.join(format!(".{}.pending", name.to_string_lossy()));
    let mut f = File::create(&temp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(&temp, file)?;
    File::open(parent)?.sync_all()
}

/// Tenure folders for this actor, including stores set aside as older.
/// Never open the store: opening it can lock or repair it.
pub fn witness_folders(
    data: &Path,
    app: &str,
    address: &wasmkeep_runtime::ActorAddress,
) -> std::io::Result<Vec<PathBuf>> {
    let Some(actor) = super::witness_actor(address) else {
        return Ok(vec![]);
    };
    let prefix = wasmkeep_cluster::witness::actor_prefix(&format!("{app}/{actor}"));
    let mut folders = Vec::new();
    for dir in std::iter::once(data.join(STORE)).chain(set_aside_in(data)?.into_iter().map(|v| v.0))
    {
        let path = dir.join(&prefix);
        if let (Some(parent), Some(name)) = (path.parent(), path.file_name())
            && parent.try_exists()?
        {
            for entry in fs::read_dir(parent)? {
                let entry = entry?;
                if entry
                    .file_name()
                    .as_encoded_bytes()
                    .starts_with(name.as_encoded_bytes())
                {
                    folders.push(entry.path());
                }
            }
        }
    }
    Ok(folders)
}

/// The stores set aside in `data`, by their directories' names.
fn set_aside_in(data: &Path) -> std::io::Result<Vec<(PathBuf, StoreId)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(data)? {
        let entry = entry?;
        let name = entry.file_name();
        let id = name.to_str().and_then(|n| n.strip_prefix(OLDER));
        if let Some(id) = id.and_then(|n| n.get(..32)).and_then(beat::unhex) {
            found.push((entry.path(), id));
        }
    }
    found.sort();
    Ok(found)
}

/// A path the store cannot have: a bug, not the disk's.
fn odd(path: &Path) -> Error {
    Error::Disk(format!("{} is not a path of the store", path.display()))
}

/// Closings a test holds, by the store's directory: each says that it has
/// begun, then waits for the other sender to go, before the store's lock
/// file is closed.
#[cfg(test)]
static HELD_CLOSINGS: Mutex<BTreeMap<PathBuf, HeldClosing>> = Mutex::new(BTreeMap::new());
#[cfg(test)]
type HeldClosing = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

/// Set once a store of this process is closed, its lock file included.
#[derive(Debug, Default)]
struct Closed {
    done: Mutex<bool>,
    told: std::sync::Condvar,
}

impl Closed {
    fn is(&self) -> bool {
        *self.done.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Waits for it, `left` at most, and takes the time waited from
    /// `left`; whether it is closed.
    fn wait(&self, left: &mut Duration) -> bool {
        let started = std::time::Instant::now();
        let done = self.done.lock().unwrap_or_else(|p| p.into_inner());
        let waited = self.told.wait_timeout_while(done, *left, |done| !*done);
        *left = left.saturating_sub(started.elapsed());
        *waited.unwrap_or_else(|p| p.into_inner()).0
    }
}

/// Tells it as it goes: the last field of a [`NodeStore`], so after the
/// others, the disk's lock file among them, are gone.
#[derive(Debug)]
struct TellClosed(Arc<Closed>);

impl Drop for TellClosed {
    fn drop(&mut self) {
        *self.0.done.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.0.told.notify_all();
    }
}

/// The stores of this process, by directory. One no app serves any more
/// is closed without this lock, by whoever drops it last: until `Closed`
/// says it is, its entry stays, and its lock file may still be held.
/// Nothing waits for that with this lock held.
type Stores = BTreeMap<PathBuf, (Weak<NodeStore>, Arc<Closed>)>;
static STORES: LazyLock<Mutex<Stores>> = LazyLock::new(Mutex::default);

/// One store per data directory, shared by its app runtimes. The OS lock
/// excludes a second process even when both start over the same directory.
#[derive(Debug)]
pub(crate) struct NodeStore {
    /// The data directory it is in.
    data: PathBuf,
    /// The store and what its calls need. Held across a call's fsyncs, so
    /// nothing that only reads a count takes it ([`Shares`]).
    state: Mutex<State>,
    /// The store's id and its beat (ADR 0046, amendment of 2026-12-27). Taken
    /// after `state` when both are held, and never across a disk operation.
    beat: Mutex<Beat>,
    /// Held by whoever writes the beat's file or replaces the store, across its
    /// fsyncs. Taken before `state` and `beat`.
    beating: Mutex<()>,
    /// Set once a lease says that the store is an older copy, until it is set aside,
    /// however long the disk takes for that or whatever fails.
    found_older: std::sync::atomic::AtomicBool,
    /// The apps that opened the store and whose leases were not compared yet.
    unheard: std::sync::atomic::AtomicUsize,
    /// The stores set aside in the data directory as older copies.
    older: Mutex<Vec<(PathBuf, StoreId)>>,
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
    /// One line a minute for each kind of failure of a call.
    failed: Arc<crate::warn_limit::WarnLimit>,
    /// Last: dropped after the store above.
    _closed: TellClosed,
}

#[derive(Debug)]
struct State {
    store: Store<RealDisk>,
    /// Where the store's directory is, if it was set aside and no fresh store could
    /// be opened yet.
    moved_to: Option<PathBuf>,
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

    fn beat(&self) -> std::sync::MutexGuard<'_, Beat> {
        self.beat.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether the store answers: every app that opened it, or that this process is
    /// to serve from it, was compared, or [`HEARD_WAIT`] is over. Once for all.
    fn settled(&self) -> bool {
        let mut beat = self.beat();
        if !beat.settled() {
            let heard = self.unheard.load(Ordering::Acquire) == 0 && beat.heard_all();
            if heard || self.opened.elapsed() >= HEARD_WAIT {
                beat.settle();
            }
        }
        beat.settled()
    }

    /// The stores set aside that are still in the data directory.
    fn older(&self) -> Vec<StoreId> {
        let mut older = self.older.lock().unwrap_or_else(|p| p.into_inner());
        older.retain(|(path, _)| path.exists());
        older.iter().map(|(_, id)| *id).collect()
    }

    /// The store's disk is an older copy: moves it out of the way, whole, and
    /// opens an empty store with an id of its own in its place, for every app of
    /// this process. Nothing it holds is used: a takeover that needs it waits, as
    /// for a disk that was replaced. The caller holds `beating`.
    ///
    /// Killed after the move, the node starts with no store, so with a fresh one.
    fn set_aside(&self, app: &str, older: Older) -> Result<(), Error> {
        let mut s = self.state();
        let old = s.store.id();
        // For a call that was let in before that was known, also if a step below
        // fails. The next try, or the next start, goes on from there.
        s.store.close();
        let root = self.data.join(STORE);
        // Moved by a try before this one, which then failed.
        let aside = match s.moved_to.take() {
            Some(aside) => aside,
            None => {
                let name = format!("{OLDER}{}", beat::hex(old));
                let mut aside = self.data.join(&name);
                let mut n = 1;
                while aside.exists() {
                    n += 1;
                    aside = self.data.join(format!("{name}-{n}"));
                }
                fs::rename(&root, &aside).map_err(io("setting aside", &root))?;
                aside
            }
        };
        let fresh = File::open(&self.data)
            .and_then(|d| d.sync_all())
            .map_err(io("syncing", &self.data))
            .and_then(|()| fresh_store(root.clone(), &s.fsync_ns));
        let mut store = match fresh {
            Ok(store) => store,
            Err(e) => {
                s.moved_to = Some(aside);
                return Err(e);
            }
        };
        store.follows(&s.store);
        let id = store.id();
        let held = s.store.bytes();
        s.store = store;
        s.receipts.clear();
        s.calls.clear();
        s.quiet.clear();
        let mut shares = self.shares();
        shares.used.clear();
        shares.bytes = 0;
        drop(shares);
        self.beat().replaced(id);
        self.older
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((aside.clone(), old));
        drop(s);
        self.changed.notify_waiters();
        tracing::error!(
            app = %crate::logging::named(app),
            store = %beat::hex(old),
            new_store = %beat::hex(id),
            lease_beat = %older.lease,
            disk_beat = %older.disk.map_or_else(|| "none".to_owned(), |mark| mark.to_string()),
            bytes = held,
            set_aside = %aside.display(),
            "this node's witness store is an older copy of its disk: its lease says a change that the disk does not have. Nothing of it is used: it is set aside, and an empty store is in its place. Actors whose last writes only the right disk has answer 503: put that data directory back, or see docs/operate/cluster-operations.md, \"A witness with an older disk\""
        );
        Ok(())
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
                            error = %crate::logging::text(&error),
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

/// Opens the store in `root`, which draws its id if it is new.
fn fresh_store(root: PathBuf, fsync_ns: &Arc<AtomicU64>) -> Result<Store<RealDisk>, Error> {
    #[cfg(test)]
    if let Some(path) = tests::REFUSED.lock().unwrap().take_if(|p| **p == *root) {
        return Err(Error::Disk(format!("{} is refused", path.display())));
    }
    let disk = RealDisk::open(root, Arc::clone(fsync_ns))?;
    Store::open(disk, StoreId(random()?), STORE_BYTES)
}

/// A store's id, or a run.
fn random<const N: usize>() -> Result<[u8; N], Error> {
    let mut bytes = [0; N];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes)
        .map_err(|_| Error::Disk("the system gave no random bytes".into()))?;
    Ok(bytes)
}

/// An app's membership lasts as long as its runtime. Orphan bytes remain
/// charged to the node after its last runtime leaves; the sweep, which
/// runs in each app's runtime ([`sweep_loop`]), does not reach them.
#[derive(Debug)]
pub(crate) struct Witness {
    node: Arc<NodeStore>,
    app: String,
    /// Whether this app's lease was compared with the store's beat
    /// ([`Self::compare`]): no call is answered before.
    compared: std::sync::atomic::AtomicBool,
    /// Whether a write of the beat for this app is under way.
    beats: std::sync::atomic::AtomicBool,
    draining: std::sync::atomic::AtomicBool,
    /// Whether this node is asked to drain: an append is then refused, not
    /// answered "no room" ([`Witness::set_node_draining`]).
    node_draining: std::sync::atomic::AtomicBool,
    /// When the current drain first found the store holding this app's
    /// bytes, and whether what was left was reported.
    drain_waits: Mutex<Option<(tokio::time::Instant, bool)>>,
    /// The names behind the digests its sweep judges.
    names: Mutex<Names>,
    /// Held while [`Self::find_names`] lists: one listing goes on at a time.
    finding: tokio::sync::Mutex<()>,
    /// The folder of the reclaim's marker of this bucket root
    /// ([`crate::actor::reclaim::MARKER`]), once the node serves.
    marker_dir: std::sync::OnceLock<PathBuf>,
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
        Self::open_compared(data, app, None)
    }

    /// [`Self::open_among`] no others.
    #[cfg(test)]
    pub(crate) fn open_at(
        data: &Path,
        app: &str,
        epoch: Option<&crate::apps::WitnessEpoch>,
    ) -> Result<Self, crate::Error> {
        Self::open_among(data, app, epoch, BTreeSet::new())
    }

    /// [`Self::open_at`], for an app whose node had no lease.
    #[cfg(test)]
    pub(crate) fn open_compared(
        data: &Path,
        app: &str,
        epoch: Option<&crate::apps::WitnessEpoch>,
    ) -> Result<Self, crate::Error> {
        let witness = Self::open_among(data, app, epoch, BTreeSet::new())?;
        witness.compare(&[]).unwrap();
        Ok(witness)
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
    ///
    /// It answers nothing before [`Self::compare`].
    ///
    /// `serves`: the apps that this process serves from `data`, if it knows them.
    pub(crate) fn open_among(
        data: &Path,
        app: &str,
        epoch: Option<&crate::apps::WitnessEpoch>,
        serves: BTreeSet<String>,
    ) -> Result<Self, crate::Error> {
        let witness = Self::open_inner(data, app, CLOSE_WAIT, serves).and_then(|w| {
            if let Some(epoch) = epoch {
                w.settle_epoch(data, epoch)?;
            }
            Ok(w)
        });
        witness.map_err(|e| {
            crate::Error::Config(format!("cannot open witness store {}: {e}", data.display()))
        })
    }

    fn open_inner(
        data: &Path,
        app: &str,
        wait: Duration,
        serves: BTreeSet<String>,
    ) -> Result<Self, Error> {
        let data = fs::canonicalize(data).map_err(io("resolving", data))?;
        let root = data.join(STORE);
        // Only what is spent waiting for a closing counts, not the time
        // the registry's lock takes.
        let mut left = wait;
        let mut stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
        let open = loop {
            stores.retain(|_, (_, closed)| !closed.is());
            let Some((node, closed)) = stores.get(&root) else {
                break None;
            };
            if let Some(node) = node.upgrade() {
                break Some(node);
            }
            // Its last app has let it go, and it is still closing: opened
            // now, this process's own lock would refuse it.
            let closed = Arc::clone(closed);
            drop(stores);
            if !closed.wait(&mut left) {
                return Err(Error::Disk(format!(
                    "waited {wait:?} for this process to close {}, which its last app let go",
                    root.display()
                )));
            }
            stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
        };
        let node = match open {
            Some(node) => node,
            None => {
                let fsync_ns = Arc::new(AtomicU64::new(0));
                let store = fresh_store(root.clone(), &fsync_ns)?;
                let file = data.join(format!("{BEAT}{}", beat::hex(store.id())));
                let bytes = match fs::read(&file) {
                    Ok(bytes) => Some(bytes),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => return Err(io("reading", &file)(e)),
                };
                let run = u64::from_le_bytes(random()?);
                let beat = Beat::open(store.id(), bytes.as_deref(), run, serves);
                let beat = beat.map_err(|_| {
                    Error::Disk(format!("{} is not this store's beat", file.display()))
                })?;
                let older = set_aside_in(&data).map_err(io("listing", &data))?;
                for (actor, generation) in store.landings_at_base() {
                    tracing::warn!(actor = %crate::logging::text(actor), generation, "the witness store held a landing at its tenure's base (written by 0.12.0): tolerated, nothing is lost");
                }
                let mut used = BTreeMap::new();
                for a in store.entries() {
                    let app = app_of(&a.actor).ok_or(Error::Corrupt)?;
                    *used.entry(app.to_owned()).or_default() += a.bytes.len();
                }
                let over = store.retirable();
                let closed = Arc::new(Closed::default());
                let node = Arc::new(NodeStore {
                    data: data.clone(),
                    beat: Mutex::new(beat),
                    beating: Mutex::new(()),
                    found_older: std::sync::atomic::AtomicBool::new(false),
                    unheard: std::sync::atomic::AtomicUsize::new(0),
                    older: Mutex::new(older),
                    shares: Mutex::new(Shares {
                        apps: BTreeMap::new(),
                        used,
                        bytes: store.bytes(),
                    }),
                    state: Mutex::new(State {
                        store,
                        moved_to: None,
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
                    failed: crate::warn_limit::WarnLimit::once("witness store call failed"),
                    _closed: TellClosed(Arc::clone(&closed)),
                });
                stores.insert(root, (Arc::downgrade(&node), closed));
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
        node.unheard.fetch_add(1, Ordering::AcqRel);
        Ok(Self {
            node,
            app: app.to_owned(),
            compared: std::sync::atomic::AtomicBool::new(false),
            beats: std::sync::atomic::AtomicBool::new(false),
            draining: std::sync::atomic::AtomicBool::new(false),
            node_draining: std::sync::atomic::AtomicBool::new(false),
            drain_waits: Mutex::new(None),
            names: Mutex::default(),
            finding: tokio::sync::Mutex::default(),
            marker_dir: std::sync::OnceLock::new(),
            #[cfg(test)]
            between_steps: Mutex::new(StepHook::default()),
        })
    }

    /// The store's id now: another one once it was set aside.
    pub(crate) fn id(&self) -> StoreId {
        self.node.beat().store()
    }

    /// Compares what this node's lease of the app says (`lease`: the numbers of
    /// every store it names) with the store's beat, before that lease is written
    /// again. A store that is an older copy is set aside, for every app of this
    /// process. It answered none of them yet, unless this one is very late
    /// ([`HEARD_WAIT`]). Those lost nothing by its answers: their own leases said no
    /// more than its disk has.
    pub(crate) fn compare(&self, lease: &[Said]) -> Result<(), Error> {
        let older = || self.node.beat().compare(&self.app, lease).err();
        if older().is_some() {
            // Before anything that can hang: it answers for no app any more.
            self.node.found_older.store(true, Ordering::Release);
            // Behind a beat that is being written, as only this is: and by then
            // another app may have found the same.
            let _one = self.node.beating.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(older) = older() {
                self.node.set_aside(&self.app, older)?;
            }
            self.node.found_older.store(false, Ordering::Release);
        }
        self.node.beat().compared(&self.app, lease);
        if !self.compared.swap(true, Ordering::AcqRel) {
            self.node.unheard.fetch_sub(1, Ordering::AcqRel);
        }
        Ok(())
    }

    /// The first write of this app's lease was acknowledged ([`Beat::began`]).
    pub(crate) fn began(&self) {
        self.node.beat().began(&self.app);
    }

    /// Whether the store answers for this app: [`Self::compare`] was done, and the
    /// other apps were waited for ([`NodeStore::settled`]).
    fn answers(&self) -> bool {
        self.compared.load(Ordering::Acquire)
            && !self.node.found_older.load(Ordering::Acquire)
            && self.node.settled()
    }

    /// Before this node's lease of the app is written: the store's number raised
    /// on disk if the store changed since the last one, for [`Self::says`]. Not
    /// waited for longer than [`BEAT_WAIT`].
    pub(crate) async fn beat(self: &Arc<Self>) {
        // The one before still waits for the disk: this one would too.
        if self.beats.swap(true, Ordering::AcqRel) {
            return;
        }
        let witness = Arc::clone(self);
        let written = tokio::task::spawn_blocking(move || {
            witness.raise();
            witness.beats.store(false, Ordering::Release);
        });
        let _ = tokio::time::timeout(BEAT_WAIT, written).await;
    }

    fn raise(&self) {
        if !self.answers() {
            return;
        }
        let _one = self.node.beating.lock().unwrap_or_else(|p| p.into_inner());
        let (store, raised) = {
            let mut beat = self.node.beat();
            (beat.store(), beat.raise(&self.app))
        };
        let Some(raised) = raised else {
            return;
        };
        let file = self.node.data.join(format!("{BEAT}{}", beat::hex(store)));
        match install(&file, &raised.bytes) {
            Ok(()) => self.node.beat().written(raised),
            Err(error) => {
                self.node.beat().failed(raised);
                let app: Arc<str> = Arc::from(self.app.as_str());
                if self.node.failed.allow(&app, "beat") {
                    tracing::warn!(app = %crate::logging::named(&self.app), file = %file.display(), %error, "the number of this node's witness store could not be written: the lease goes on without the last changes, and until it can be, an older copy of this disk may not be told from it (one line a minute)");
                }
            }
        }
    }

    /// What this node's lease of the app says of the store, as of now.
    pub(crate) fn says(&self) -> (StoreId, Says) {
        let beat = self.node.beat();
        let (store, says) = (beat.store(), beat.says(&self.app));
        drop(beat);
        let older = self.node.older();
        (store, Says { older, ..says })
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
        let data = fs::canonicalize(data).map_err(io("resolving", data))?;
        let dir = data.join(EPOCHS);
        let file = dir.join(format!("{}.epoch", self.app));
        let known = match fs::read_to_string(&file) {
            Ok(known) => Some(known),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(io("reading", &file)(e)),
        };
        // The finding is acted on, or moot, once the epoch is on record.
        let acted = || match epoch.evidence.as_deref() {
            Some(path) => match fs::remove_file(path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io("removing", path)(e)),
                _ => Ok(()),
            },
            None => Ok(()),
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
        let parent = file.parent().ok_or_else(|| odd(&file))?;
        fs::create_dir_all(parent).map_err(io("creating", parent))?;
        let sync = |dir: &Path| File::open(dir).and_then(|d| d.sync_all());
        let written = install(&file, epoch.epoch.as_bytes())
            // And the directories this may have created, into the data
            // directory.
            .and_then(|()| sync(&dir))
            .and_then(|()| sync(&data));
        written.map_err(io("recording the app's epoch in", &file))?;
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
                tracing::info!(bytes, tenures = %tenures, "bytes on this node's witness store were not waited for: no owner has called about their tenures for {QUIET:?} (a lost landing, an owner gone, or held before this process); they stay on disk for a takeover that still asks for them (none does once `wasmkeep actor accept-loss` gave them up)");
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
        let held: BTreeSet<(&str, u64)> = s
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
    /// tenure that is over only an hour after its last call), so once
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
        // Not known yet whether its disk is an older copy: no answer, which every
        // caller takes for a node that is not there yet.
        if !self.answers() {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        let call = call_of(&message);
        let called = match &call {
            Some(crate::metrics::WitnessCall::Append) => "append",
            Some(crate::metrics::WitnessCall::Landed) => "landed",
            Some(crate::metrics::WitnessCall::Seal) => "seal",
            None => "other",
        };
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
                && cluster.seen.peek(signed.mac, signed.ts, now_ms) == super::signing::Spent::Used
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
            // On disk, and not answered yet.
            self.node.beat().moved(&self.app);
            crate::metrics::METRICS
                .witness_fsync_seconds
                .observe(Duration::from_nanos(fsync));
        }
        // The store's own failures; a refusal of the call is not one.
        let mut failure = None;
        let reply = result.unwrap_or_else(|error| {
            if !drain_refused {
                crate::metrics::inc(&crate::metrics::METRICS.witness_errors);
            }
            failure = match error {
                Error::Disk(_) => Some(("disk", error)),
                Error::Poisoned => Some(("poisoned", error)),
                Error::Corrupt => Some(("corrupt", error)),
                _ => None,
            };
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
        if let Some((reason, error)) = failure
            && self
                .node
                .failed
                .allow(&Arc::from(self.app.as_str()), reason)
        {
            let app = crate::logging::named(&self.app);
            let error = crate::logging::text(&error);
            tracing::warn!(%app, call = called, reason, %error, "this node's witness store failed a call, answered as failed (one line a minute for each reason)");
        }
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

    /// One pass of this app's sweep (ADR 0046, amendments of 2026-12-12,
    /// 2026-12-15 and 2026-12-23): of the tenures of this app that hold
    /// bytes and have been quiet for `age` (no call, and no judgment of a
    /// sweep), the oldest [`SWEEP_TENURES`]. For each, the bucket is asked,
    /// with the store's lock free, for the actor's ownership record and,
    /// unless that shows the tenure over, for its last segment held under
    /// the actor's history key and a listing of the history from its first
    /// held segment on; then the store drops what the bucket shows of the tenure
    /// ([`Store::sweep`]), [`SWEEP_STEP`] segments under one turn of its
    /// lock, and only while no call came about the tenure since it was
    /// judged.
    ///
    /// Kept, and judged again an age later: a tenure the record does not
    /// show over, with a segment the bucket does not show (not there, other
    /// bytes under its key, an earlier one not listed), and a bucket that
    /// does not answer. Neither an absent history nor the age is taken as
    /// proof of anything.
    ///
    /// A tenure of an actor named by a digest is judged once its name is
    /// found ([`Self::find_names`]), and takes no place of the
    /// [`SWEEP_TENURES`] before.
    pub(crate) async fn sweep_pass(&self, cluster: &Cluster, age: Duration) -> SweepPass {
        self.find_names(cluster, age).await;
        // Read after the tenures of this pass are judged, like all it
        // reads: a floor of before a tenure began would be of nothing.
        let removed = Removed {
            dirs: self
                .marker_dir
                .get()
                .map(|dir| (dir.clone(), folder_of(&self.node.data, &self.app))),
            ..Removed::default()
        };
        let removed = &removed;
        self.sweep_with(age, |tail, held| async move {
            let read = cluster
                .witness_sweep_read(tail.as_deref(), &held, removed)
                .await?;
            Ok(self.absent_twice(tail.is_some(), &held, read))
        })
        .await
    }

    /// Says, once after the store was opened, which of the tenures it held then
    /// an operator gave up meanwhile (`wasmkeep actor accept-loss`): nobody will
    /// ask for them, and the sweep drops them an `age` after the start, so this
    /// is when a person can still do something. By the ownership record alone, of
    /// the first [`SAID_TENURES`] whose name the store knows; once a later hold
    /// was released, the record no longer tells a loss from a landing, and
    /// nothing is said.
    async fn say_given_up(&self, cluster: &Cluster, age: Duration) {
        let prefix = format!("{}/", self.app);
        let held: Vec<(Held, String)> = {
            let s = self.node.state();
            let held = s.store.held().filter_map(|held| {
                let name = held.actor.strip_prefix(&prefix)?;
                let tail = super::witness_client::history_tail(name)?.to_owned();
                Some((held, tail))
            });
            held.take(SAID_TENURES).collect()
        };
        let removed = Removed::default();
        for (held, tail) in held {
            let over = cluster
                .witness_sweep_over(Some(&tail), &held, &removed)
                .await;
            if over == Ok(Some(Over::LossAccepted)) {
                tracing::warn!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(&held.actor[prefix.len()..]), generation = held.generation, "this node's witness store has writes of an actor whose loss was accepted while the node was away: no takeover will ask for them, and they are dropped {age:?} after the start");
            }
        }
    }

    /// `read`, but an absent record by its key takes the tenure's actor for
    /// removed only if the judgment before this one did too, an age ago at
    /// least; as for a digest, that two listings stand for.
    fn absent_twice(&self, by_key: bool, held: &Held, mut read: SweepRead) -> SweepRead {
        let looked = (held.actor.clone(), held.generation, held.serial());
        let mut names = self.names();
        if read.over != Some(Over::Removed) {
            names.absent.remove(&looked);
        } else if by_key && names.absent.insert(looked) {
            read.over = None;
        }
        // Two listings missed this one, and it is not known to be of this
        // root: it takes a place again only after two more.
        if !by_key
            && read.over.is_none()
            && let Some((_, times)) =
                names
                    .missed
                    .get_mut(&(held.actor.clone(), held.generation, held.serial()))
        {
            *times = 0;
        }
        read
    }

    /// Where the reclaim keeps the marker of the bucket root this node is at
    /// (once, before the sweep starts).
    pub(crate) fn set_marker_dir(&self, dir: PathBuf) {
        let _ = self.marker_dir.set(dir);
    }

    fn names(&self) -> std::sync::MutexGuard<'_, Names> {
        self.names.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Looks for the keys of the actors that this store holds by a digest
    /// and whose tenures are due, in one listing per class of the ownership
    /// records ([`Search`]), [`SWEEP_NAME_PAGES`] pages a pass, from where
    /// the last pass stopped. It ends once every digest due is found, and
    /// asks nothing while none is due. A name found is remembered while the
    /// store holds bytes of the actor; a digest a whole listing did not show
    /// is looked for again a day later ([`SWEEP_NAMES_AGAIN`]).
    ///
    /// It decides nothing: a tenure it finds the keys of is judged as any
    /// other. A digest that two such listings did not show has no record
    /// ([`Names::gone`]).
    async fn find_names(&self, cluster: &Cluster, age: Duration) {
        let _finding = self.finding.lock().await;
        for _ in 0..SWEEP_NAME_PAGES {
            let wanted = self.names_wanted(age);
            let search = {
                let mut names = self.names();
                let at = names.at.take().filter(|at| {
                    wanted
                        .iter()
                        .any(|(actor, ..)| self.is_of(actor, &at.class))
                });
                match at {
                    Some(at) => at,
                    None => {
                        let Some((first, ..)) = wanted.first() else {
                            return;
                        };
                        let Some((class, _)) = first[self.app.len() + 1..].rsplit_once('/') else {
                            return;
                        };
                        Search {
                            class: class.to_owned(),
                            after: None,
                            looking: wanted
                                .iter()
                                .filter(|(actor, ..)| self.is_of(actor, class))
                                .cloned()
                                .collect(),
                            unread: false,
                        }
                    }
                }
            };
            let actors: BTreeSet<String> = wanted
                .into_iter()
                .map(|(actor, ..)| actor)
                .filter(|actor| self.is_of(actor, &search.class))
                .collect();
            let class = search.class.clone();
            if let Err(why) = self.search(cluster, search, actors).await {
                tracing::debug!(app = %crate::logging::named(&self.app), class = %crate::logging::text(&class), error = %why, "the witness store's sweep could not list a class's ownership records for the names of digests: it goes on from there at its next pass");
                return;
            }
        }
    }

    /// Whether `actor` (as the store names it) is one of `class`.
    fn is_of(&self, actor: &str, class: &str) -> bool {
        actor[self.app.len() + 1..]
            .rsplit_once('/')
            .is_some_and(|(c, _)| c == class)
    }

    /// Reads the next page of `search`'s listing for `actors`, and keeps what
    /// is left of it for the next one; all of it if the bucket does not
    /// answer.
    async fn search(
        &self,
        cluster: &Cluster,
        mut search: Search,
        mut actors: BTreeSet<String>,
    ) -> Result<(), String> {
        use super::witness_client::{KeyName, key_name};
        use wasmkeep_cluster::store::Store as _;
        // Keys as written, relative to the bucket's prefix.
        let folder = format!(
            "{}/",
            cluster
                .root
                .key(super::Family::Owners, search.class.as_str())
        );
        crate::metrics::inc(&crate::metrics::METRICS.witness_name_pages);
        let read = tokio::time::timeout(
            SWEEP_READ,
            cluster
                .control_keys
                .list_page(&folder, search.after.as_deref(), SWEEP_NAME_PAGE_KEYS),
        )
        .await
        .map_err(|_| "no answer".to_owned())
        .and_then(|page| page.map_err(|e| e.to_string()));
        let page = match read {
            Ok(page) => page,
            Err(why) => {
                self.names().at = Some(search);
                return Err(why);
            }
        };
        for meta in page.objects {
            let Some(segment) = meta.key.strip_prefix(&folder) else {
                search.unread = true;
                continue;
            };
            match key_name(segment) {
                KeyName::Plain => {}
                KeyName::Unread => search.unread = true,
                KeyName::Digest(digest) => {
                    let actor = format!("{}/{}/H{digest}", self.app, search.class);
                    if actors.remove(&actor) {
                        let tail = format!("{}/{segment}", search.class);
                        self.names().found.insert(actor, tail);
                    }
                }
            }
        }
        if page.next.is_none() {
            self.searched(search);
        } else if !actors.is_empty() {
            search.after = page.next;
            self.names().at = Some(search);
        }
        // Every one found: the next to come due starts a listing of its own.
        Ok(())
    }

    /// `search` read its class to the end: what it looked for from its first
    /// key and did not find is missed.
    fn searched(&self, search: Search) {
        let now = tokio::time::Instant::now();
        let mut names = self.names();
        for tenure in search.looking {
            if names.found.contains_key(&tenure.0) {
                continue;
            }
            crate::metrics::witness_swept("unnamed", 0);
            let missed = names.missed.entry(tenure).or_insert((now, 0));
            missed.0 = now;
            if !search.unread {
                missed.1 += 1;
            }
        }
    }

    /// The tenures due whose actor a digest names and whose keys are not
    /// known, nor looked for in vain within [`SWEEP_NAMES_AGAIN`]. What is
    /// kept for tenures that hold nothing any more is forgotten.
    fn names_wanted(&self, age: Duration) -> BTreeSet<Looked> {
        let prefix = format!("{}/", self.app);
        let now = tokio::time::Instant::now();
        let mut held = BTreeSet::new();
        let mut due = BTreeSet::new();
        {
            let s = self.node.state();
            for h in s.store.held() {
                let Some(name) = h.actor.strip_prefix(&prefix) else {
                    continue;
                };
                if super::witness_client::history_tail(name).is_some() {
                    continue;
                }
                let serial = h.serial();
                let key = (h.actor, h.generation);
                let since = s.quiet.get(&key).copied().unwrap_or(self.node.opened);
                let looked = (key.0, key.1, serial);
                if now.saturating_duration_since(since) >= age {
                    due.insert(looked.clone());
                }
                held.insert(looked);
            }
        }
        let mut names = self.names();
        let Names { found, missed, .. } = &mut *names;
        found.retain(|actor, _| {
            held.range((actor.clone(), 0, 0)..)
                .next()
                .is_some_and(|(a, ..)| a == actor)
        });
        missed.retain(|tenure, _| held.contains(tenure));
        due.retain(|tenure| {
            !found.contains_key(&tenure.0)
                && missed
                    .get(tenure)
                    .is_none_or(|(at, _)| now.saturating_duration_since(*at) >= SWEEP_NAMES_AGAIN)
        });
        due
    }

    /// The tenures of this app that hold bytes, the longest quiet first (ADR
    /// 0046, amendment of 2026-12-25). A call is the store's, whatever its
    /// answer; a sweep's judgment counts as one. The names behind digests are
    /// looked for once a tenure is quiet for `age`.
    pub(crate) async fn holding(&self, cluster: &Cluster, age: Duration) -> Vec<Quiet> {
        self.find_names(cluster, age).await;
        let prefix = format!("{}/", self.app);
        let mut quiet: Vec<Quiet> = {
            let s = self.node.state();
            let names = self.names();
            s.store
                .held()
                .filter_map(|h| {
                    let actor = h.actor.strip_prefix(&prefix)?.to_owned();
                    let key = (h.actor.clone(), h.generation);
                    let since = s.quiet.get(&key).copied().unwrap_or(self.node.opened);
                    Some(Quiet {
                        tail: super::witness_client::history_tail(&actor)
                            .map(str::to_owned)
                            .or_else(|| names.found.get(&h.actor).cloned()),
                        actor,
                        generation: h.generation,
                        serial: h.serial(),
                        since,
                    })
                })
                .collect()
        };
        quiet.sort_by_key(|q| q.since);
        quiet
    }

    /// [`Self::sweep_pass`], the bucket read by `read` (the tail of the
    /// actor's keys, `None` for one that has no record, and the tenure
    /// judged).
    async fn sweep_with<F, R>(&self, age: Duration, read: F) -> SweepPass
    where
        F: Fn(Option<String>, Held) -> R,
        R: std::future::Future<Output = Result<SweepRead, String>>,
    {
        let prefix = format!("{}/", self.app);
        let opened = self.node.opened;
        type Due = (Held, tokio::time::Instant, Option<String>);
        let due: Vec<Due> = {
            let mut s = self.node.state();
            let now = tokio::time::Instant::now();
            let held: Vec<Held> = s.store.held().collect();
            let holding: BTreeSet<(&str, u64)> = held
                .iter()
                .map(|h| (h.actor.as_str(), h.generation))
                .collect();
            s.quiet
                .retain(|(actor, generation), _| holding.contains(&(actor.as_str(), *generation)));
            let mut names = self.names();
            names
                .absent
                .retain(|(actor, generation, _)| holding.contains(&(actor.as_str(), *generation)));
            let mut due: Vec<Due> = held
                .iter()
                .filter(|h| h.actor.starts_with(&prefix))
                .filter_map(|h| {
                    let since = s
                        .quiet
                        .get(&(h.actor.clone(), h.generation))
                        .copied()
                        .unwrap_or(opened);
                    if now.saturating_duration_since(since) < age {
                        return None;
                    }
                    let name = &h.actor[prefix.len()..];
                    let tail = super::witness_client::history_tail(name)
                        .map(str::to_owned)
                        .or_else(|| names.found.get(&h.actor).cloned());
                    // A digest whose name is not known takes no place.
                    (tail.is_some() || names.gone(h)).then(|| (h.clone(), since, tail))
                })
                .collect();
            due.sort_by_key(|(_, since, _)| *since);
            due.truncate(SWEEP_TENURES);
            due
        };
        let mut pass = SweepPass::default();
        for (held, since, tail) in due {
            let actor = &held.actor[prefix.len()..];
            let read: Result<SweepRead, &'static str> =
                read(tail, held.clone()).await.map_err(|why| {
                    tracing::debug!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, error = %why, "the witness store's sweep could not read what the bucket says of a tenure: kept");
                    "failed"
                });
            // What a drop is counted and logged as.
            let (by, because) = match read.as_ref().ok().and_then(|r| r.over) {
                None => ("dropped", "the bucket shows its segments held"),
                Some(Over::Record) => ("over", "its ownership record shows it over"),
                Some(Over::LossAccepted) => (
                    "loss_accepted",
                    "its loss was accepted, so the bucket may never have held them",
                ),
                Some(Over::Removed) => ("removed", "its actor's ownership record was removed"),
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
                        over: read.over.is_some(),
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
                            error = %crate::logging::text(&error),
                            "the witness store's sweep failed on its disk: what it holds stays"
                        );
                        break Err("failed");
                    }
                }
            };
            match outcome {
                Ok(Swept::Dropped(bytes)) => {
                    crate::metrics::witness_swept(by, bytes);
                    pass.dropped += 1;
                    tracing::info!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, bytes, by, "swept a tenure from this node's witness store: no owner had called about it for {age:?}, and {because}");
                }
                Ok(Swept::NotCovered) => {
                    crate::metrics::witness_swept("not_in_bucket", 0);
                    pass.kept += 1;
                    tracing::debug!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, "a quiet tenure on this node's witness store that its ownership record does not show over, nor the bucket its segments: kept");
                }
                // Landed, sealed and told, or forgotten since the judgment,
                // or a call came about it: nothing more to do, and what
                // earlier steps dropped is counted.
                Ok(Swept::Gone | Swept::More(_)) => {
                    if dropped > 0 {
                        crate::metrics::witness_swept(by, dropped);
                        pass.dropped += 1;
                        tracing::info!(app = %crate::logging::named(&self.app), actor = %crate::logging::text(actor), generation = held.generation, bytes = dropped, by, "swept part of a tenure from this node's witness store; the rest is for a later pass");
                    }
                }
                Err(outcome) => {
                    if dropped > 0 {
                        crate::metrics::witness_swept(by, dropped);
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
    tokio::time::sleep(every.min(SAID_AFTER)).await;
    match (witness.upgrade(), cluster.upgrade()) {
        (Some(witness), Some(cluster)) => witness.say_given_up(&cluster, age).await,
        _ => return,
    }
    loop {
        tokio::time::sleep(every).await;
        let (Some(witness), Some(cluster)) = (witness.upgrade(), cluster.upgrade()) else {
            return;
        };
        if witness.answers() {
            witness.sweep_pass(&cluster, age).await;
        }
    }
}

/// A tenure as a listing looks for it: its actor and generation, and which
/// of that name the store knows ([`Held::serial`]).
type Looked = (String, u64, u64);

impl Removed {
    /// `held`'s actor has no record: whether its tenure is over by that,
    /// under this pass's ground ([`Ground`]).
    async fn over(&self, cluster: &Cluster, held: &Held) -> Result<Option<Over>, String> {
        let Some((marker, tenures)) = &self.dirs else {
            return Ok(None);
        };
        let ground = self
            .ground
            .get_or_try_init(|| removed_ground(cluster, marker, tenures))
            .await?;
        let Some(ground) = ground else {
            return Ok(None);
        };
        if !wasmkeep_cluster::takeover::removed_over(ground.floor, held.generation) {
            return Ok(None);
        }
        // When the tenure began, by the file that is written once then.
        let base = tenures
            .parent()
            .and_then(Path::parent)
            .map(|root| root.join(format!("{}@{:016x}/base", held.actor, held.generation)));
        let began = tokio::task::spawn_blocking(move || {
            fs::symlink_metadata(base?)
                .ok()?
                .modified()
                .ok()?
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .ok()
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(0))
        })
        .await
        .map_err(|e| e.to_string())?;
        Ok(began
            .is_some_and(|at| at > ground.since_ms)
            .then_some(Over::Removed))
    }
}

impl Names {
    /// Two whole listings, a day apart, each begun with `held`'s tenure on
    /// the store, showed no record of its actor: it had one when the tenure
    /// began, so it was removed since.
    fn gone(&self, held: &Held) -> bool {
        self.missed
            .get(&(held.actor.clone(), held.generation, held.serial()))
            .is_some_and(|(_, times)| *times >= 2)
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
        if !*self.compared.get_mut() {
            self.node.unheard.fetch_sub(1, Ordering::AcqRel);
        }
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
        Ok(Message::Failed { .. }) | Err(Error::Disk(_) | Error::Poisoned | Error::Corrupt) => {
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
    for node in stores.values().filter_map(|(node, _)| node.upgrade()) {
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

/// The stores set aside as older copies in this process's data directories.
pub(crate) fn older_stores() -> usize {
    let stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
    let nodes = stores.values().filter_map(|(node, _)| node.upgrade());
    nodes.map(|node| node.older().len()).sum()
}

/// Each served app's part and usage, using the same units as uploads.
pub(crate) fn each_share(mut f: impl FnMut(&str, usize, usize)) {
    let stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
    for node in stores.values().filter_map(|(node, _)| node.upgrade()) {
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

    /// What the bucket shows of `held`'s tenure, for the actor whose keys
    /// end in `tail` (`None`: its record is known gone). First whether its
    /// ownership record, or its absence under the app's generation floor
    /// (`removed`), shows the tenure over (#622): then
    /// nothing more is read. Otherwise, in its history, its segment keys
    /// from the tenure's first held segment to its last held one (#621),
    /// and, if the last held segment's key is listed, what the bucket holds
    /// under it. An error for a bucket that refused or did not answer within
    /// [`SWEEP_READ`].
    pub(crate) async fn witness_sweep_read(
        &self,
        tail: Option<&str>,
        held: &Held,
        removed: &Removed,
    ) -> Result<SweepRead, String> {
        // Read after the judgment, so never an earlier incarnation's record
        // for a tenure of a later one; and the drop checks that the tenure
        // is still the one judged.
        let over = self.witness_sweep_over(tail, held, removed).await?;
        let Some(tail) = tail.filter(|_| over.is_none()) else {
            return Ok(SweepRead {
                over,
                ..SweepRead::default()
            });
        };
        let keys = tokio::time::timeout(SWEEP_READ, self.witness_sweep_list(tail, held))
            .await
            .map_err(|_| "no answer".to_owned())??;
        let last = if keys.contains(&held.key()) {
            self.witness_sweep_get(tail, held).await?
        } else {
            None
        };
        Ok(SweepRead {
            last,
            keys,
            over: None,
        })
    }

    /// Why `held`'s tenure is over, by the ownership record of the actor
    /// whose keys end in `tail`. A removal's mark, or a record this version
    /// cannot read, shows nothing.
    async fn witness_sweep_over(
        &self,
        tail: Option<&str>,
        held: &Held,
        removed: &Removed,
    ) -> Result<Option<Over>, String> {
        let Some(tail) = tail else {
            return removed.over(self, held).await;
        };
        let key = self.location(&self.root.key(super::Family::Owners, tail));
        let read = async {
            super::ObjectStoreExt::get(self.store.as_ref(), &key)
                .await?
                .bytes()
                .await
        };
        let body = match tokio::time::timeout(SWEEP_READ, read).await {
            Err(_) => return Err("no answer".into()),
            Ok(Err(object_store::Error::NotFound { .. })) => return removed.over(self, held).await,
            Ok(Err(e)) => return Err(e.to_string()),
            Ok(Ok(body)) => body,
        };
        Ok(wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)
            .and_then(|record| wasmkeep_cluster::takeover::over(&record, held.generation)))
    }

    /// The segment keys a sweep lists of the history whose key ends in
    /// `tail`, relative to it: from `held`'s first held transaction to its
    /// last held one (in transaction order, every generation's), or
    /// [`SWEEP_KEYS`] of them.
    async fn witness_sweep_list(
        &self,
        tail: &str,
        held: &Held,
    ) -> Result<BTreeSet<String>, String> {
        use futures_util::TryStreamExt as _;
        use wasmkeep_cluster::replication::Listing;
        // As a listing spells it: it escapes the `%` of an escaped name.
        let folder = format!(
            "{}/",
            super::StorePath::from(self.root.bucket_key(super::Family::History, tail))
        );
        let relative = |location: &super::StorePath| {
            location
                .as_ref()
                .strip_prefix(folder.as_str())
                .map(str::to_owned)
        };
        let mut keys = BTreeSet::new();
        let until = held.segment.txid;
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
    /// object, one of another length (not read), or one that the app takes no
    /// more: it landed after a data key rotation or a conversion had ended (ADR
    /// 0051), nobody can open it there, and what is held here is the only copy
    /// that a takeover can still use.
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
            Ok(Ok(bytes)) => Ok(Some(bytes).filter(|bytes| self.sealing().counts(bytes))),
        }
    }

    pub(crate) fn witness_started(&self, witness: &Arc<Witness>) {
        self.set_local_witness(witness);
        // The last one said, once the runtime let its store go: the release is
        // written after that.
        let last = Mutex::new((witness.id(), Says::default()));
        let witness = Arc::downgrade(witness);
        self.membership.set_witness_source(Box::new(move || {
            let mut last = last.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(witness) = witness.upgrade() {
                *last = witness.says();
            }
            (Some(last.0), last.1.clone())
        }));
        self.witness_known.send_replace(Some(true));
    }

    /// The app's start ends without a store: the lease task does too.
    pub(crate) fn witness_not_opened(&self) {
        self.witness_known.send_replace(Some(false));
    }

    /// Waits until the node's witness store is open, or it is known to open none;
    /// `false` if it could not be opened.
    pub(super) async fn witness_open(&self) -> bool {
        let mut known = self.witness_known.subscribe();
        let known = known.wait_for(Option::is_some).await;
        known.is_ok_and(|known| *known == Some(true))
    }

    /// Before each write of this node's lease: [`Witness::beat`].
    pub(super) async fn witness_beat(&self) {
        if let Some(witness) = self.local_witness() {
            witness.beat().await;
        }
    }

    /// The first write of this node's lease was acknowledged.
    pub(super) fn witness_began(&self) {
        if let Some(witness) = self.local_witness() {
            witness.began();
        }
    }

    /// Before the first write of this node's lease: what the lease that is there
    /// says of the store, compared with it ([`Witness::compare`]). A node that
    /// opens no store keeps those words in its lease, for the day it does.
    pub(super) async fn compare_witness(&self) -> Result<(), String> {
        let said = self
            .witness_said
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(witness) = self.local_witness() else {
            if self.witness_enabled() {
                return Err("this node's witness store was closed before its lease was \
                            written"
                    .to_owned());
            }
            let says = Says {
                past: said,
                ..Says::default()
            };
            self.membership
                .set_witness_source(Box::new(move || (None, says.clone())));
            return Ok(());
        };
        let compared = tokio::task::spawn_blocking(move || witness.compare(&said));
        let Ok(compared) = tokio::time::timeout(COMPARE_WAIT, compared).await else {
            return Err(format!(
                "this node's witness store is an older copy of its disk, and was not set aside \
                 within {COMPARE_WAIT:?}: its disk does not answer"
            ));
        };
        match compared {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(format!(
                "this node's witness store is an older copy of its disk, and could not be set \
                 aside: {e}"
            )),
            Err(e) => Err(format!("comparing the witness store with the lease: {e}")),
        }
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

#[path = "witness/reserve.rs"]
pub(crate) mod reserve;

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
    /// The room kept for landings and seals.
    reserve: reserve::Reserve,
}
/// Why a file was not staged.
enum Unstaged {
    /// The disk, or the user's part of it, is full.
    Full(Error),
    Other(Error),
}
impl From<Unstaged> for Error {
    fn from(why: Unstaged) -> Self {
        match why {
            Unstaged::Full(e) | Unstaged::Other(e) => e,
        }
    }
}
/// [`io`], telling a full disk from the rest.
fn unstaged(doing: &str, path: &Path) -> impl FnOnce(std::io::Error) -> Unstaged {
    move |e| {
        use std::io::ErrorKind::{QuotaExceeded, StorageFull};
        let full = matches!(e.kind(), StorageFull | QuotaExceeded);
        let e = io(doing, path)(e);
        if full {
            Unstaged::Full(e)
        } else {
            Unstaged::Other(e)
        }
    }
}
#[derive(Debug)]
enum Synced {
    No,
    Yes,
    /// It failed, and is not tried again: a second one can say that all is well when it is not.
    Failed(Error),
}
#[derive(Debug)]
enum Pending {
    Write {
        key: PathBuf,
        temp: PathBuf,
        file: File,
        synced: Synced,
    },
    Remove(PathBuf),
}
#[cfg(test)]
impl Drop for RealDisk {
    fn drop(&mut self) {
        let held = HELD_CLOSINGS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.root);
        if let Some((begun, held)) = held {
            let _ = begun.send(());
            let _ = held.recv();
        }
    }
}
impl RealDisk {
    fn open(root: PathBuf, fsync_ns: Arc<AtomicU64>) -> Result<Self, Error> {
        // A directory left without its id by an interrupted first start
        // is opened again: `Store::open` draws an id only over a directory
        // with no files, and refuses one that holds files without an id.
        match fs::create_dir(&root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io("creating", &root)(e)),
        }
        let path = root.join(".lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(io("opening", &path))?;
        lock.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => Error::Disk(format!(
                "{} is locked: another process, or this one under another path, uses this data directory",
                path.display()
            )),
            std::fs::TryLockError::Error(e) => io("locking", &path)(e),
        })?;
        let data = root.parent().unwrap_or(&root).to_path_buf();
        let mut disk = Self {
            reserve: reserve::Reserve::open(&data),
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
            .map_err(io("syncing", dir))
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
            for entry in fs::read_dir(dir).map_err(io("listing", dir))? {
                let entry = entry.map_err(io("listing", dir))?;
                let path = entry.path();
                let name = entry.file_name();
                let name = name.to_str().ok_or(Error::Corrupt)?;
                let kind = entry.file_type().map_err(io("looking at", &path))?;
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
                    out.insert(key, fs::read(&path).map_err(io("reading", &path))?);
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
        Ok(self.write(key, bytes)?)
    }
    fn stage_kept(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        // Before it is tried: a rename that finds no room for its folder has begun to install,
        // and the store then refuses everything until the node starts again.
        if self.reserve.kept() && self.reserve.short() {
            self.reserve.give_back();
        }
        match self.write_synced(key, bytes) {
            Err(Unstaged::Full(_)) if self.reserve.kept() => {
                self.reserve.give_back();
                Ok(self.write_synced(key, bytes)?)
            }
            staged => Ok(staged?),
        }
    }
    fn keeps_room(&mut self) -> bool {
        self.reserve.keep()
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
            return Err(Error::Disk(format!("{key} while another file is staged")));
        }
        self.pending = Some(Pending::Remove(self.root.join(key)));
        Ok(())
    }
}
impl RealDisk {
    /// [`Self::write`], and the file synced: a file system that finds out only then that it is
    /// full still installed nothing. Any other error is [`Disk::sync_file`]'s to tell, after
    /// which the store refuses everything.
    fn write_synced(&mut self, key: &str, bytes: &[u8]) -> Result<(), Unstaged> {
        self.write(key, bytes)?;
        let started = std::time::Instant::now();
        let synced = match &mut self.pending {
            Some(Pending::Write { file, synced, .. }) => {
                let done = file.sync_all();
                #[cfg(test)]
                let done = tests::refuses_sync(&self.root).map_or(done, Err);
                match done.map_err(unstaged("syncing", &self.root.join(key))) {
                    Err(Unstaged::Other(e)) => {
                        *synced = Synced::Failed(e);
                        Ok(())
                    }
                    done => {
                        *synced = Synced::Yes;
                        done
                    }
                }
            }
            _ => Ok(()),
        };
        self.synced_for(started);
        if synced.is_err()
            && let Some(Pending::Write { temp, .. }) = self.pending.take()
        {
            let _ = fs::remove_file(temp);
        }
        synced
    }
    /// Writes the file beside where it is to be.
    fn write(&mut self, key: &str, bytes: &[u8]) -> Result<(), Unstaged> {
        if self.pending.is_some() {
            let busy = format!("{key} while another file is staged");
            return Err(Unstaged::Other(Error::Disk(busy)));
        }
        let key = self.root.join(key);
        let parent = key.parent().ok_or(Unstaged::Other(Error::Invalid))?;
        #[cfg(test)]
        if let Some(error) = tests::refuses(&self.root) {
            return Err(unstaged("writing", &key)(error));
        }
        // Each directory created is remembered until its parent is synced.
        let mut missing = Vec::new();
        let mut dir = parent;
        while !dir.exists() {
            missing.push(dir.to_path_buf());
            dir = dir.parent().ok_or_else(|| Unstaged::Other(odd(&key)))?;
        }
        for dir in missing.into_iter().rev() {
            match fs::create_dir(&dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(unstaged("creating", &dir)(e)),
            }
            self.unsynced.push(dir);
        }
        let temp = parent.join(".pending");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp)
            .map_err(unstaged("opening", &temp))?;
        file.write_all(bytes).map_err(|e| {
            // What was written of it takes room that somebody else needs.
            let _ = fs::remove_file(&temp);
            unstaged("writing", &temp)(e)
        })?;
        self.pending = Some(Pending::Write {
            key,
            temp,
            file,
            synced: Synced::No,
        });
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
                match synced {
                    Synced::Yes => return Ok(()),
                    Synced::Failed(e) => return Err(e.clone()),
                    Synced::No => {}
                }
                let done = file.sync_all();
                #[cfg(test)]
                let done = tests::refuses_sync(&self.root).map_or(done, Err);
                if let Err(e) = done.map_err(io("syncing", target)) {
                    *synced = Synced::Failed(e.clone());
                    return Err(e);
                }
                *synced = Synced::Yes;
                Ok(())
            }
            _ => Err(Error::Disk(format!("{key} is not the file staged"))),
        }
    }
    fn sync_directory_timed(&mut self) -> Result<(), Error> {
        let nothing = || Error::Disk("no file is staged and synced".into());
        let changed = match self.pending.take().ok_or_else(nothing)? {
            Pending::Write {
                key,
                temp,
                synced: Synced::Yes,
                ..
            } => {
                fs::rename(temp, &key).map_err(io("installing", &key))?;
                key.parent().ok_or_else(|| odd(&key))?.to_path_buf()
            }
            Pending::Remove(key) => {
                fs::remove_file(&key).map_err(io("removing", &key))?;
                let dir = key.parent().ok_or_else(|| odd(&key))?;
                // A tenure's base is the last of its files to go
                // (`Store::retire`): its directory goes with it.
                if key.file_name().is_some_and(|name| name == "base") {
                    self.prune(dir)
                } else {
                    dir.to_path_buf()
                }
            }
            _ => return Err(nothing()),
        };
        self.sync_changed(&changed)
    }
}

#[cfg(test)]
mod tests;
