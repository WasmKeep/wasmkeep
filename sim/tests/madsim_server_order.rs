//! ADR 0035, follow-up S7, under madsim: hand-overs run in the server's
//! own order, end to end, over a bucket whose LIST lags its writes.
//!
//! The other recorded-head simulations each test one piece (the hold
//! cell, local evidence, `prove`, `linked_back`). This one composes the
//! real `wasmkeep-cluster` functions in the order the server calls them,
//! each step citing the server code it transcribes:
//!
//! - **Acquisition** (`cluster/lease_hold.rs`, `LeaseHold::acquire_with`):
//!   the real `Owners::acquire_prepared` with the recorded-head format
//!   enabled, the node's `LocalHeads::prepare` as its preparation hook,
//!   `transferred` on success and `finished` on failure.
//! - **The restore**: the server's own code (`tenure::Restores`), over a
//!   bucket and a disk of the simulation's: at most ten listings within the
//!   deadline, what each proves of the floor, the local file, the replay, and
//!   the hold that takes the head that was found or is late. A process is
//!   paused in it now and then, and some are given up in the middle.
//! - **Uploads**: the server's own code (`tenure::Uploads`), paused where a
//!   process may be, to a bucket that now and then loses an answer or fails:
//!   create-only segments acknowledged into the cell, a periodic snapshot
//!   labelled at the head (`ship_snapshot`) that never advances it, then
//!   collection by the real `collectable`, each delete under the lease.
//! - **The end**, concurrent with uploads: a release (frozen, registered,
//!   `Owners::release` after a seeded delay, `LocalHeads::released`), a
//!   lapse (validity first, then the freeze and registration of
//!   `end_all`, a pending release retried later, the node fenced) or a
//!   process crash (nothing registered, nothing released, a new instance,
//!   the local file and sidecar kept on disk).
//!
//! Releases make their uploads visible to LIST late: at once, within 5 s
//! (recovered inside the discovery bound), or after 20 s (refused, then
//! recovered on a later cycle). A lapse or crash leaves its uploads
//! visible at once: crash-time LIST lag is the documented unsupported
//! case (ADR 0035, case 14) and is not claimed here.
//!
//! Safety, every seed: an activation descends from the last acknowledged
//! write of every earlier hold (so from its own floor); no acknowledgement
//! or verification succeeds on an ended hold, none advances an unverified
//! one; no stale release changes a successor's record. Liveness,
//! separately: every hand-over activates within its cycles, and one whose
//! lag fits the discovery bound activates on its first cycle. Counters
//! make sure the refusal, relisting, `linked_back`, local-file, replay,
//! lapse, crash, collection and late-upload paths are all exercised.
//!
//! Shapes scheduled on a share of hand-overs: a lapse or crash during
//! discovery (the validity check before each pause, and `verify` after
//! the end, are late), and review M1's interleaving (a release with an
//! upload in flight, then a read-only holder that snapshots at the head
//! it restored and crashes). Releases' objects are listed out of order
//! within their lag, so missing links are relisted.
//!
//! Broken in the server's restore (each must be caught): using the local file at
//! the plan's head before the floor is proven, taking a snapshot base as
//! proof without `linked_back`, listing again for a hold that ended, and opening
//! the actor though the hold did not take what was found. In the simulation: a
//! snapshot at the head labelled over another database (caught on the
//! `linked_back` route, where the base is trusted on its label alone). In an app
//! whose nodes go by the ownership record alone, which each seed runs too: a restore that
//! takes what the record says is not of the history, and an actor that is opened
//! though its hold has to anchor; and in one, the release of a hold that ran nothing, sent
//! once its node's lease is back, that says that it took the history. And the
//! upload itself, broken: one that is acknowledged without a look at the hold
//! loses a write here, for the record of a hold that was let go meanwhile does
//! not ask for it.
//!
//! In such an app what a hold restored is told once it runs, so every later
//! activation must descend from that too, not from the last write alone.
//!
//! Not here: a tail to resolve, and a database on the node where the bucket has
//! none. The rest of a hold, its acquisition and its end, is transcribed.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::local_heads::{LocalHeads, Requirement};
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, NodeLeaseObject, NodeState, OwnerRecord, Owners, Released,
};
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{
    EMPTY, Listing, Plan, Segment, SegmentId, collectable, segment_key, snapshot_key,
};
use wasmkeep_cluster::tenure::{
    Alone, Anchors, Cell, Chain, Discovery, Failure, HistoryStore, Landed, LeaseView, NodeValidity,
    NotRestored, Note, ReleaseFault, Releases, Releasing, RestoreFault, RestoreNote, Restored,
    Restores, Restoring, Stall, UploadFault, Uploads, Without,
};
use wasmkeep_sim::driver::{SimTimer, stall_by};
use wasmkeep_sim::rng::Rng;

const KEY: &str = "owners/t/c/a";
const EPOCH_MS: u64 = 1_000_000;
const NODES: [&str; 3] = ["a", "b", "c"];

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

thread_local! {
    static START: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

#[derive(Clone, Copy)]
struct SimClock;

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        let start = START.with(std::cell::Cell::get).expect("started");
        EPOCH_MS + u64::try_from(start.elapsed().as_millis()).unwrap_or(0)
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms()
    }
}

/// A history object: a segment's pre- and post-apply database checksums,
/// or a snapshot's (both equal).
#[derive(Debug, Clone, Copy)]
struct Body {
    pre: u64,
    post: u64,
}

/// As it is sent and read back.
type Sent = [u8; 16];

impl Body {
    fn encode(self) -> Sent {
        let mut sent = [0; 16];
        sent[..8].copy_from_slice(&self.pre.to_le_bytes());
        sent[8..].copy_from_slice(&self.post.to_le_bytes());
        sent
    }

    fn decode(sent: &Sent) -> Self {
        let number = |at: &[u8]| u64::from_le_bytes(at.try_into().unwrap());
        Self {
            pre: number(&sent[..8]),
            post: number(&sent[8..]),
        }
    }
}

type Validity = NodeValidity<SimClock, SimTimer>;
type View = LeaseView<SimClock, SimTimer>;

/// The base bound of an upload's attempt.
const UPLOAD_IDLE: Duration = Duration::from_millis(200);

/// The bucket for one upload. What was sent lands also when nobody waits for its answer.
struct MemHistory<'a> {
    ctx: &'a Ctx,
    rng: &'a Mutex<Rng>,
    view: &'a View,
    /// When the object becomes listed.
    lag: Duration,
    /// Shared with the requests under way.
    landed: Arc<AtomicBool>,
}

impl<'a> MemHistory<'a> {
    fn new(ctx: &'a Ctx, rng: &'a Mutex<Rng>, view: &'a View, lag: Duration) -> Self {
        Self {
            ctx,
            rng,
            view,
            lag: object_lag(rng, lag),
            landed: Arc::default(),
        }
    }

    /// Whether the object landed, once nothing of the upload is under way.
    async fn settled(&self) -> bool {
        while Arc::strong_count(&self.landed) > 1 {
            sleep(Duration::from_millis(1)).await;
        }
        self.landed.load(Ordering::SeqCst)
    }
}

impl HistoryStore for MemHistory<'_> {
    type Key = String;
    type Object = Sent;
    type Bytes = Sent;
    type Refused = Infallible;

    fn bytes(object: &Sent) -> &[u8] {
        object
    }

    fn create<'s>(
        &'s self,
        key: &'s String,
        object: &'s Sent,
    ) -> Result<impl Future<Output = Result<(), Failure>>, Self::Refused> {
        Ok(async move {
            if !self.view.validity.get().valid_in(0, SimClock.now()) {
                self.ctx.fail(format!("{key} was sent after the lease"));
            }
            let (takes, meets, under_way) = {
                let mut rng = self.rng.lock().unwrap();
                let (takes, meets) = (rng.below(30), rng.below(20));
                if self.ctx.by_record {
                    (40 + takes, meets, rng.below(400))
                } else {
                    (takes, meets, 0)
                }
            };
            // By the record, a write of a hold that is over may land once a later one runs.
            let late = self.ctx.by_record.then(|| self.view.clone());
            let (mem, landed) = (self.ctx.mem.clone(), Arc::clone(&self.landed));
            let (key, body, lag) = (key.clone(), Body::decode(object), self.lag);
            let request = madsim::task::spawn(async move {
                sleep(Duration::from_millis(1 + takes)).await;
                let failed = Err(Failure::Other("503".into()));
                match meets {
                    0 => return failed,
                    2 => return Err(Failure::Definite("403".into())),
                    _ => {}
                }
                let late = late.is_some_and(|hold| !hold.is_valid());
                let lag = lag + Duration::from_millis(if late { under_way } else { 0 });
                if !mem.create(key, body, lag) {
                    return Err(Failure::Exists);
                }
                landed.store(true, Ordering::SeqCst);
                // Now and then the answer is lost.
                if meets == 1 { failed } else { Ok(()) }
            });
            request.await.unwrap()
        })
    }

    async fn size(&self, key: &String) -> Result<u64, Failure> {
        sleep(Duration::from_millis(1)).await;
        match self.ctx.mem.get(key) {
            Some(_) => Ok(16),
            None => Err(Failure::Missing("404".into())),
        }
    }

    async fn read(&self, key: &String, _max: u64) -> Result<Option<Sent>, Failure> {
        sleep(Duration::from_millis(1)).await;
        match self.ctx.mem.get(key) {
            Some(body) => Ok(Some(body.encode())),
            None => Err(Failure::Missing("404".into())),
        }
    }

    fn looks_first(&self) -> bool {
        false
    }

    async fn taken(&self, key: &String) -> Result<bool, Failure> {
        self.size(key).await.map(|_| true)
    }

    fn note(&self, _what: &'static str, _key: &String, _note: Note<'_>) {}
}

/// Key -> (body, version).
type Records = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;
/// Key -> (object, listed from).
type History = Arc<Mutex<BTreeMap<String, (Body, Instant)>>>;

/// The bucket: records and node leases strongly consistent; history
/// objects created once, readable at once, listed only from `visible`.
#[derive(Clone, Default)]
struct Mem {
    records: Records,
    history: History,
    versions: Arc<Mutex<u64>>,
}

impl Mem {
    fn bump(&self) -> u64 {
        let mut v = self.versions.lock().unwrap();
        *v += 1;
        *v
    }

    fn set(&self, key: &str, body: Vec<u8>) {
        let v = self.bump();
        self.records.lock().unwrap().insert(key.into(), (body, v));
    }

    fn record(&self) -> Option<OwnerRecord> {
        self.records
            .lock()
            .unwrap()
            .get(KEY)
            .and_then(|(b, _)| OwnerRecord::decode(b))
    }

    /// `PutMode::Create` (`replica.rs`, `put_bounded_by` and `put_once`).
    fn create(&self, key: String, body: Body, lag: Duration) -> bool {
        let mut h = self.history.lock().unwrap();
        if h.contains_key(&key) {
            return false;
        }
        h.insert(key, (body, Instant::now() + lag));
        true
    }

    fn list(&self) -> Vec<String> {
        let now = Instant::now();
        self.history
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (_, at))| *at <= now)
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn get(&self, key: &str) -> Option<Body> {
        self.history.lock().unwrap().get(key).map(|(b, _)| *b)
    }

    fn delete(&self, key: &str) {
        self.history.lock().unwrap().remove(key);
    }
}

impl Bucket for Mem {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        sleep(Duration::from_millis(2)).await;
        Ok(self
            .records
            .lock()
            .unwrap()
            .get(key)
            .map(|(b, v)| (b.clone(), Version(v.to_string()))))
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        sleep(Duration::from_millis(2)).await;
        if self.records.lock().unwrap().contains_key(key) {
            return Err(BucketError::Conflict);
        }
        let v = self.bump();
        self.records.lock().unwrap().insert(key.into(), (body, v));
        Ok(Version(v.to_string()))
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        sleep(Duration::from_millis(2)).await;
        let found = self
            .records
            .lock()
            .unwrap()
            .get(key)
            .map(|(_, v)| v.to_string());
        if found.as_deref() != Some(expected.0.as_str()) {
            return Err(BucketError::Conflict);
        }
        let v = self.bump();
        self.records.lock().unwrap().insert(key.into(), (body, v));
        Ok(Version(v.to_string()))
    }
}

fn mix(pre: u64, id: SegmentId) -> u64 {
    let mut z = pre ^ id.generation.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ id.txid.rotate_left(17);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    (z ^ (z >> 27)) | 1
}

fn position_of(head: SegmentId, sum: u64) -> Position {
    if head == EMPTY {
        Position::Empty
    } else {
        Position::Known {
            generation: head.generation,
            txid: head.txid,
            checksum: sum,
        }
    }
}

/// Every database state ever built, by checksum: the one it was built on.
type Lineage = Arc<Mutex<HashMap<u64, u64>>>;

/// Whether state `sum` descends from (or is) state `from`.
fn descends(lineage: &Lineage, mut sum: u64, from: u64) -> bool {
    let l = lineage.lock().unwrap();
    loop {
        if sum == from {
            return true;
        }
        if sum == 0 {
            return false;
        }
        let Some(&p) = l.get(&sum) else {
            return false;
        };
        sum = p;
    }
}

/// One process of a node.
struct Proc {
    owners: Owners<Mem, SimClock>,
    instance: String,
    local: Mutex<LocalHeads>,
    /// Lapsed holds whose release has not landed (`Pending::end_all`), each with the lease
    /// it was acquired in.
    pending: Mutex<Vec<(Hold, Arc<Validity>)>>,
}

/// One node: its process (replaced on a crash) and its disk.
struct Node {
    name: &'static str,
    proc: Mutex<Arc<Proc>>,
    restarts: Mutex<u64>,
    /// The local database's sidecar: the position it names and the
    /// checksum the file has (`replica.rs`, `local_is_at`).
    file: Mutex<Option<(SegmentId, u64)>>,
}

fn proc_for(mem: &Mem, name: &str, instance: String) -> Arc<Proc> {
    let cfg = LeaseConfig::new(1_000, 500, 200, 300).unwrap();
    let owners = Owners::new(mem.clone(), SimClock, name, &instance, "nodes/", cfg);
    owners.set_recorded_head(true);
    Arc::new(Proc {
        owners,
        instance,
        local: Mutex::new(LocalHeads::default()),
        pending: Mutex::new(Vec::new()),
    })
}

fn live(mem: &Mem, node: &str, instance: &str) {
    mem.set(
        &format!("nodes/{node}"),
        NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: SimClock.now_ms(),
        }
        .encode(),
    );
}

fn fence(mem: &Mem, node: &str, instance: &str) {
    mem.set(
        &format!("nodes/{node}"),
        NodeLeaseObject {
            state: NodeState::Fenced,
            instance: Some(instance.into()),
            written_at_ms: 0,
        }
        .encode(),
    );
}

/// The rule under test, or a broken ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Breaks {
    None,
    /// The local file at the plan's head used before the floor is proven.
    LocalFirst,
    /// A snapshot base taken as proof without `linked_back`.
    SnapshotProves,
    /// A snapshot at the head labelled over another database (in review
    /// M1's shape, where only the `linked_back` route takes it as base).
    Mislabel,
    /// An upload acknowledged without asking whether the hold may still act.
    Unchecked,
    /// The history is listed again whether the hold still lives or not.
    PausesUnasked,
    /// The actor is opened whether the hold takes what was found or not.
    OpensUnverified,
    /// What the record says is not of the history is restored too.
    LeavesNothingOut,
    /// The actor is opened though its hold has to anchor it first.
    NeverAnchors,
    /// A release that waited for the lease to be back says what it would have before.
    StampsAfterALapse,
}

impl Breaks {
    fn upload(self) -> UploadFault {
        match self {
            Self::Unchecked => UploadFault::Unchecked,
            _ => UploadFault::None,
        }
    }

    fn restore(self) -> RestoreFault {
        match self {
            Self::LocalFirst => RestoreFault::LocalFirst,
            Self::SnapshotProves => RestoreFault::SnapshotProves,
            Self::PausesUnasked => RestoreFault::PausesUnasked,
            Self::OpensUnverified => RestoreFault::OpensUnverified,
            Self::LeavesNothingOut => RestoreFault::LeavesNothingOut,
            Self::None
            | Self::Mislabel
            | Self::Unchecked
            | Self::NeverAnchors
            | Self::StampsAfterALapse => RestoreFault::None,
        }
    }

    fn release(self) -> ReleaseFault {
        match self {
            Self::StampsAfterALapse => ReleaseFault::StandsUnasked,
            _ => ReleaseFault::None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    Empty,
    Local,
    Replay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Counter {
    Activations,
    FirstCycle,
    MissingLinks,
    Late,
    /// Restores given up in the middle.
    Cuts,
    Refusals,
    Relists,
    LinkedBack,
    /// Of those, over a snapshot of another database ([`Breaks::Mislabel`]).
    TookAMislabel,
    LocalFile,
    Replays,
    /// Restores that left some of what is listed out, by the record.
    LeftOut,
    Anchored,
    /// The hold ended before its anchor was answered.
    NotAnchored,
    /// Releases, sent once the lease was back, of holds that restored and ran nothing.
    RanNothing,
    Lapses,
    Crashes,
    Collections,
    LateUploads,
    Resends,
    StaleReleases,
}

#[derive(Default)]
struct Outcome {
    violation: Option<String>,
    /// The violating activation took the `linked_back` route.
    via_linked_back: bool,
    counts: BTreeMap<Counter, u64>,
}

struct Ctx {
    mem: Mem,
    lineage: Lineage,
    breaks: Breaks,
    /// The app's nodes go by the ownership record alone (ADR 0068).
    by_record: bool,
    out: Mutex<Outcome>,
    /// Whether the last gate took the `linked_back` route.
    linked: AtomicBool,
    /// The last acknowledged write of any hold, or what a later one told of the actor by the
    /// record: (position, checksum).
    acked: Mutex<(SegmentId, u64)>,
}

impl Ctx {
    fn count(&self, c: Counter) {
        *self.out.lock().unwrap().counts.entry(c).or_default() += 1;
    }

    fn fail(&self, why: String) {
        self.out.lock().unwrap().violation.get_or_insert(why);
    }
}

/// A node's disk and the bucket, as the server's restore has them.
struct NodeRestore<'a> {
    ctx: &'a Ctx,
    node: &'a Node,
    rng: &'a Mutex<Rng>,
    view: &'a View,
    /// The plan was found to be built on the floor.
    built_on_it: bool,
    /// Listings that began after the hold had ended.
    after_the_end: u64,
}

/// An actor's database, once restored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Opened {
    head: SegmentId,
    sum: u64,
    via: Via,
}

type Fail = NotRestored<Infallible>;

impl NodeRestore<'_> {
    async fn takes(&self, up_to: u64) {
        let latency = self.rng.lock().unwrap().below(up_to);
        sleep(Duration::from_millis(1 + latency)).await;
    }
}

impl Restoring for NodeRestore<'_> {
    type Actor = Opened;
    type Built = u64;
    type Error = Infallible;

    async fn by_record(&mut self, _now: bool) -> Result<bool, Fail> {
        Ok(self.ctx.by_record)
    }

    async fn resolve_tail(
        &mut self,
        _recorded: Option<Requirement>,
    ) -> Result<Option<wasmkeep_cluster::witness::Position>, Fail> {
        Ok(None)
    }

    async fn list(&mut self) -> Result<Listing, Fail> {
        self.ctx.linked.store(false, Ordering::SeqCst);
        self.built_on_it = false;
        self.after_the_end += u64::from(!self.view.is_valid());
        self.takes(20).await;
        let keys = self.ctx.mem.list();
        Ok(Listing::from_keys(keys.iter().map(String::as_str)))
    }

    fn leave_out(&mut self, _kept: &Listing) {}

    fn looks_first(&self) -> bool {
        false
    }

    async fn again_without(&mut self, _listing: &mut Listing) -> Result<Without, Fail> {
        Ok(Without::default())
    }

    fn planned(&mut self, plan: &Plan) -> Opened {
        if self.built_on_it {
            let base = plan.snapshot.expect("a base that is built on it");
            let body = self.ctx.mem.get(&snapshot_key(base)).map(|body| body.post);
            if body.is_some_and(|sum| !self.ctx.lineage.lock().unwrap().contains_key(&sum)) {
                self.ctx.count(Counter::TookAMislabel);
            }
        }
        Opened {
            head: plan.head(),
            sum: 0,
            via: Via::Empty,
        }
    }

    /// Modelled as the empty database.
    async fn adopt_empty(&mut self, _actor: &mut Opened) -> Result<(), Fail> {
        Ok(())
    }

    async fn local_sum(&mut self, actor: &mut Opened, plan: &Plan) -> Option<u64> {
        let (at, sum) = (*self.node.file.lock().unwrap())?;
        (actor.sum, actor.via) = (sum, Via::Local);
        (at == plan.head()).then_some(sum)
    }

    /// Each object applied in order, its pre-apply checksum checked.
    async fn replay(
        &mut self,
        _actor: &mut Opened,
        plan: &Plan,
        listing: &Listing,
    ) -> Result<(u64, Chain), Fail> {
        let mut state = 0u64;
        let mut chain = Chain::new();
        for id in plan.snapshot.iter().chain(&plan.segments).copied() {
            let snapshot = Some(id) == plan.snapshot;
            let key = if snapshot {
                snapshot_key(id)
            } else {
                segment_key(listing.segments.iter().find(|s| s.id == id).unwrap())
            };
            self.takes(5).await;
            let Some(body) = self.ctx.mem.get(&key) else {
                return Err(NotRestored::Incomplete(format!("{key} is gone")));
            };
            if !snapshot && body.pre != state {
                return Err(NotRestored::Incomplete(format!(
                    "{key} is of another state"
                )));
            }
            state = body.post;
            chain.push((id, Some(state)));
        }
        Ok((state, chain))
    }

    async fn install(
        &mut self,
        actor: &mut Opened,
        plan: &Plan,
        built: u64,
        _chain: Chain,
    ) -> Result<u64, Fail> {
        self.takes(3).await;
        *self.node.file.lock().unwrap() = Some((plan.head(), built));
        (actor.sum, actor.via) = (built, Via::Replay);
        Ok(built)
    }

    fn jittered(&mut self, pause: Duration) -> Duration {
        let base = u64::try_from(pause.as_millis()).unwrap();
        let jitter = self.rng.lock().unwrap().below(base / 5 + 1);
        Duration::from_millis(base + jitter)
    }

    fn found(&mut self, _actor: &Opened, _discovery: &Discovery<'_>) {}

    fn not_found(&mut self, why: Fail, _discovery: &Discovery<'_>) -> Fail {
        why
    }

    fn note(&mut self, note: RestoreNote) {
        match note {
            RestoreNote::MissingLink => self.ctx.count(Counter::MissingLinks),
            RestoreNote::Again(_) => self.ctx.count(Counter::Relists),
            RestoreNote::BuiltOnIt => {
                self.ctx.count(Counter::LinkedBack);
                self.ctx.linked.store(true, Ordering::SeqCst);
                self.built_on_it = true;
            }
            RestoreNote::LocalIsCurrent | RestoreNote::LocalDiffers => {}
        }
    }
}

/// The server's restore of the hold behind `view`, given up after `cut` as an event is; `None`
/// if it was.
async fn restore(
    ctx: &Ctx,
    node: &Node,
    rng: &Mutex<Rng>,
    view: &View,
    cut: Option<Duration>,
) -> Option<Result<Restored<Opened>, Fail>> {
    let mut on = NodeRestore {
        ctx,
        node,
        rng,
        view,
        built_on_it: false,
        after_the_end: 0,
    };
    let restored = {
        let whole = Restores::of(view).with_fault(ctx.breaks.restore());
        let whole = whole.restore(&mut on);
        match cut {
            Some(after) => madsim::time::timeout(after, whole).await.ok(),
            None => Some(whole.await),
        }
    };
    // Nothing waits between the hold's answer and here.
    let knows = view.acknowledged_head();
    match &restored {
        Some(Ok(Restored { actor, .. })) => {
            if knows != Some(position_of(actor.head, actor.sum)) {
                ctx.fail(format!(
                    "{actor:?} was opened by a hold that did not take it ({knows:?})"
                ));
            }
        }
        _ if knows.is_some() => ctx.fail("a hold knows a head that it did not restore".into()),
        _ => {}
    }
    if on.after_the_end > 1 {
        ctx.fail(format!(
            "{} listings for a hold that had ended",
            on.after_the_end
        ));
    }
    if let Some(Ok(Restored { left_out: 1.., .. })) = restored {
        ctx.count(Counter::LeftOut);
    }
    restored
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Release,
    Lapse,
    Crash,
}

/// The end of a hold, as the server's paths do it.
async fn end_hold(
    ctx: &Ctx,
    node: &Node,
    proc: &Arc<Proc>,
    cell: &Cell,
    valid: &Arc<Validity>,
    ending: Ending,
    delay: u64,
) {
    match ending {
        Ending::Release => {
            // `LeaseHold::release`: frozen and registered, then the
            // conditional release.
            let Some(hold) = hold_cell::end(cell) else {
                return;
            };
            proc.local.lock().unwrap().register(&hold);
            sleep(Duration::from_millis(delay)).await;
            if proc.owners.release(&hold).await == Released::Released {
                proc.local
                    .lock()
                    .unwrap()
                    .released(&hold.key, hold.generation);
            }
        }
        Ending::Lapse => {
            // The epoch moves, then `end_all` freezes and registers.
            valid.invalidate();
            sleep(Duration::from_millis(delay % 3)).await;
            if let Some(hold) = hold_cell::end(cell) {
                proc.local.lock().unwrap().register(&hold);
                proc.pending.lock().unwrap().push((hold, Arc::clone(valid)));
            }
            fence(&ctx.mem, node.name, &proc.instance);
            ctx.count(Counter::Lapses);
        }
        Ending::Crash => {
            valid.invalidate();
            let _ = hold_cell::end(cell);
            fence(&ctx.mem, node.name, &proc.instance);
            let n = {
                let mut r = node.restarts.lock().unwrap();
                *r += 1;
                *r
            };
            *node.proc.lock().unwrap() = proc_for(&ctx.mem, node.name, format!("i{n}"));
            ctx.count(Counter::Crashes);
        }
    }
}

/// `end_hold` at `end_at` ms from now, on its own task.
#[allow(clippy::too_many_arguments)]
fn spawn_end(
    ctx: &Arc<Ctx>,
    node: &Arc<Node>,
    proc: &Arc<Proc>,
    cell: &Cell,
    valid: &Arc<Validity>,
    ending: Ending,
    end_at: u64,
    delay: u64,
) -> madsim::task::JoinHandle<()> {
    let (ctx, node, proc, cell, valid) = (
        Arc::clone(ctx),
        Arc::clone(node),
        Arc::clone(proc),
        Arc::clone(cell),
        Arc::clone(valid),
    );
    madsim::task::spawn(async move {
        sleep(Duration::from_millis(end_at)).await;
        end_hold(&ctx, &node, &proc, &cell, &valid, ending, delay).await;
    })
}

/// How a hand-over is scheduled.
#[derive(Debug, Clone, Copy, Default)]
struct Shape {
    /// Its lapse or crash comes during discovery.
    early: bool,
    /// Review M1's shape: a read-only holder snapshots at the head it
    /// restored, then crashes.
    m1: bool,
    /// Its first restore is given up after this long.
    cut: Option<Duration>,
    /// It crashes with its first write under way, which lands all the same (an app that
    /// goes by its records).
    dies: bool,
}

/// What a pass over the pending releases does of each is transcribed below.
struct Passing;

impl Releasing for Passing {
    fn identity_taken(&self) -> bool {
        false
    }

    fn attempt(&self) -> Duration {
        Duration::from_secs(1)
    }

    async fn gate(&self, _hold: &Hold) {}

    fn landed(&self, _hold: &Hold, _landed: Landed) {}

    fn superseded(&self, _hold: &Hold) {}

    fn pending(&self, _hold: Hold, _gave_up: bool) {}
}

/// A pending release retried (`Pending` in lease_hold.rs); a stale one
/// must not change a successor's record.
async fn retry_pending(ctx: &Ctx, proc: &Arc<Proc>) {
    let entries = std::mem::take(&mut *proc.pending.lock().unwrap());
    for (hold, valid) in entries {
        let before = ctx.mem.record();
        // The node's lease is back, in a later epoch.
        let _ = valid.publish(Some(SimClock.now().plus(600_000_000)));
        let releases =
            Releases::new(&Passing, &proc.owners, &valid).with_fault(ctx.breaks.release());
        let r = releases.one_try(&hold).await.released;
        let after = ctx.mem.record();
        if let (Some(b), Some(a)) = (&before, &after)
            && b.generation > hold.generation
        {
            ctx.count(Counter::StaleReleases);
            if a.generation != b.generation || a.holder != b.holder || r == Released::Released {
                ctx.fail(format!(
                    "a stale release at {} changed the record at {}",
                    hold.generation, b.generation
                ));
            }
        }
        // It ran nothing, and wrote nothing: what it found stays as it was found.
        if r == Released::Released
            && hold.head.by_record.since.is_some()
            && hold.head.acknowledged.is_some()
            && !hold.head.by_record.activated
            && !hold.head.anchored
        {
            ctx.count(Counter::RanNothing);
            let took = |record: &Option<OwnerRecord>| {
                let said = record.as_ref().and_then(|record| record.recorded);
                said.is_some_and(|said| said.set_at == hold.generation)
            };
            // Its anchor may have landed without the hold hearing of it. Then the record
            // says so already, and the release never takes that back.
            match (took(&before), took(&after)) {
                (false, true) => ctx.fail(format!(
                    "the release of generation {} was sent in a later lease, and says that it \
                     took a history of which it told nothing",
                    hold.generation
                )),
                (true, false) => ctx.fail(format!(
                    "the release of generation {} took back an anchor that had landed",
                    hold.generation
                )),
                _ => {}
            }
        }
        match r {
            Released::Released => proc
                .local
                .lock()
                .unwrap()
                .released(&hold.key, hold.generation),
            Released::Pending | Released::Unchanged => {
                proc.pending.lock().unwrap().push((hold, valid));
            }
            Released::Superseded => {}
        }
    }
}

/// `LeaseHold::acquire_with`.
async fn acquire(proc: &Arc<Proc>) -> Result<Hold, AcquireError> {
    let mut tried = None;
    let acquired = proc
        .owners
        .acquire_prepared(
            KEY,
            || true,
            async || Ok(1),
            |record, attempted| {
                tried = Some(attempted);
                let mut local = proc.local.lock().unwrap();
                Ok(local
                    .prepare(KEY, record, attempted, proc.owners.node(), &proc.instance)
                    .zip(local.get(KEY).map(|e| e.generation)))
            },
        )
        .await;
    match (&acquired, tried) {
        (Ok(_), _) => proc.local.lock().unwrap().transferred(KEY),
        (Err(_), Some(attempted)) => proc.local.lock().unwrap().finished(KEY, attempted),
        (Err(_), None) => {}
    }
    acquired
}

/// One hand-over: acquire, restore (cycles until activated), upload while
/// the end comes at a seeded moment.
#[allow(clippy::too_many_lines)]
async fn hand_over(
    ctx: &Arc<Ctx>,
    node: &Arc<Node>,
    rng: &Arc<Mutex<Rng>>,
    ending: Ending,
    lag: Duration,
    before: Duration,
    shape: Shape,
) {
    let mut cycles = 0;
    // A lapse or crash during discovery (`Shape::early`): the end is
    // armed before the restore, on the first cycle.
    let mut early = None;
    let mut late_cycle = false;
    let (view, proc, head, sum) = loop {
        cycles += 1;
        if cycles > 12 {
            ctx.fail(format!("node {} never activated", node.name));
            return;
        }
        let proc = Arc::clone(&node.proc.lock().unwrap());
        retry_pending(ctx, &proc).await;
        live(&ctx.mem, node.name, &proc.instance);
        let hold = match acquire(&proc).await {
            Ok(h) => h,
            Err(e) => {
                ctx.fail(format!("acquisition by {} failed: {e:?}", node.name));
                return;
            }
        };
        let generation = hold.generation;
        let cell = Arc::new(Mutex::new(Some(hold)));
        let valid = Arc::new(NodeValidity::with(SimClock, SimTimer));
        let _ = valid.publish(Some(SimClock.now().plus(600_000_000)));
        // An advancing acknowledgement before verification is late.
        if hold_cell::acknowledge(&cell, || true, Some(Position::Empty)).is_ok() {
            ctx.fail("an unverified hold acknowledged an upload".into());
        }
        if cycles == 1 && shape.early {
            let within = if rng.lock().unwrap().chance(50) {
                60
            } else {
                400
            };
            let end_at = rng.lock().unwrap().below(within);
            early = Some(spawn_end(
                ctx, node, &proc, &cell, &valid, ending, end_at, 0,
            ));
        }
        let view = LeaseView {
            cell: Arc::clone(&cell),
            epoch: 0,
            validity: Arc::clone(&valid),
        };
        let cut = shape.cut.filter(|_| cycles == 1);
        let Some(mut restored) = restore(ctx, node, rng, &view, cut).await else {
            // Its event was given up: the hold is released as it was acquired.
            ctx.count(Counter::Cuts);
            end_hold(ctx, node, &proc, &cell, &valid, Ending::Release, 0).await;
            late_cycle = true;
            continue;
        };
        // What a node learns of the actor before it may run (`tenure::activate`).
        if ctx.by_record && shape.early && restored.is_ok() {
            let takes = rng.lock().unwrap().below(300);
            sleep(Duration::from_millis(takes)).await;
            if cell.lock().unwrap().is_none() {
                late_cycle = true;
                restored = Err(NotRestored::Late);
            }
        }
        if let Ok(opened) = &restored {
            let anchors = Anchors::new(&proc.owners, Duration::from_millis(200));
            if !opened.must_anchor || ctx.breaks == Breaks::NeverAnchors {
                view.activated();
            } else if anchors.anchor(&view, Alone::by(&())).await.is_ok() {
                ctx.count(Counter::Anchored);
                view.activated();
            } else {
                ctx.count(Counter::NotAnchored);
                late_cycle = true;
                restored = Err(NotRestored::Late);
            }
        }
        if restored.is_err()
            && let Some(ender) = early.take()
        {
            // Ended during discovery: late (or refused) with nothing
            // uploaded; a new cycle, its end drawn after activation.
            if matches!(restored, Err(NotRestored::Late)) {
                ctx.count(Counter::Late);
            }
            ender.await.unwrap();
            end_hold(ctx, node, &proc, &cell, &valid, Ending::Release, 0).await;
            late_cycle = true;
            sleep(Duration::from_secs(1)).await;
            continue;
        }
        match restored {
            Ok(Restored { actor, .. }) => {
                let Opened { head, sum, via } = actor;
                let (last, last_sum) = *ctx.acked.lock().unwrap();
                if !descends(&ctx.lineage, sum, last_sum) {
                    if ctx.out.lock().unwrap().violation.is_none() {
                        ctx.out.lock().unwrap().via_linked_back = ctx.linked.load(Ordering::SeqCst);
                    }
                    ctx.fail(format!(
                        "generation {generation} activated at {head:?} ({via:?}), \
                         not descending from the acknowledged {last:?}"
                    ));
                }
                if ctx.by_record {
                    *ctx.acked.lock().unwrap() = (head, sum);
                }
                ctx.count(Counter::Activations);
                match via {
                    Via::Local => ctx.count(Counter::LocalFile),
                    Via::Replay => ctx.count(Counter::Replays),
                    Via::Empty => {}
                }
                if cycles == 1 {
                    ctx.count(Counter::FirstCycle);
                } else if before <= Duration::from_secs(5) && !late_cycle {
                    // Liveness: the predecessor's uploads became visible
                    // within the discovery bound.
                    ctx.fail(format!(
                        "generation {generation}: a lag within the bound took {cycles} cycles"
                    ));
                }
                break (view, proc, head, sum);
            }
            Err(_) => {
                ctx.count(Counter::Refusals);
                // The activation failed: the hold is dropped and released,
                // unverified, with what it inherited.
                end_hold(ctx, node, &proc, &cell, &valid, Ending::Release, 0).await;
                // The cooldown (lease_hold.rs, `refused`), then a new cycle.
                sleep(Duration::from_secs(1 << cycles.min(4))).await;
            }
        }
    };
    let (cell, valid) = (Arc::clone(&view.cell), Arc::clone(&view.validity));
    let Some(generation) = cell.lock().unwrap().as_ref().map(|hold| hold.generation) else {
        // Opened by a hold that had ended: said already.
        if let Some(ender) = early.take() {
            ender.await.unwrap();
        }
        return;
    };

    // The end, concurrent with uploads: armed during discovery, or now
    // (after a read-only holder's snapshot in the M1 shape).
    let end_at = if shape.m1 {
        100 + rng.lock().unwrap().below(200)
    } else if shape.dies {
        rng.lock().unwrap().below(40)
    } else {
        rng.lock().unwrap().below(300)
    };
    let delay = rng.lock().unwrap().below(50);
    let ender = match early.take() {
        Some(e) => e,
        None => spawn_end(ctx, node, &proc, &cell, &valid, ending, end_at, delay),
    };

    let (mut head, mut sum) = (head, sum);

    // A periodic snapshot due right after restore (review M1: labelled at
    // an earlier generation's head, never collected by this owner).
    // Zero writes: an activation for a read-only event.
    let snapshot_first = shape.m1 || !shape.dies && rng.lock().unwrap().chance(30);
    let reads_only = ctx.by_record && rng.lock().unwrap().chance(40);
    let writes = if shape.dies {
        1
    } else if shape.m1 || reads_only {
        0
    } else {
        rng.lock().unwrap().below(8)
    };
    for i in 0..=writes {
        if (i == 0 && snapshot_first) || (i > 0 && rng.lock().unwrap().chance(20)) {
            if head != EMPTY
                && ship_snapshot(
                    ctx,
                    rng,
                    &view,
                    head,
                    // Broken: the snapshot holds another database.
                    if shape.m1 && ctx.breaks == Breaks::Mislabel {
                        sum ^ 0x5a5a
                    } else {
                        sum
                    },
                    generation,
                    lag,
                )
                .await
            {
                ctx.count(Counter::Collections);
            }
            if cell.lock().unwrap().is_none() {
                break;
            }
        }
        if i == writes {
            break;
        }
        // The next transaction: a first snapshot at (g, 1) on an empty
        // plan (`SnapshotKind::First`), else a segment on the head.
        let id = SegmentId {
            generation,
            txid: head.txid + 1,
        };
        let post = mix(sum, id);
        ctx.lineage.lock().unwrap().insert(post, sum);
        let key = if head == EMPTY {
            snapshot_key(id)
        } else {
            segment_key(&Segment {
                id,
                parent_generation: head.generation,
            })
        };
        let to = MemHistory::new(ctx, rng, &view, lag);
        let object = Body { pre: sum, post }.encode();
        let mut resends = 0;
        let position = Some(position_of(id, post));
        let sent = Uploads::new(&to, &view, UPLOAD_IDLE)
            .with_fault(ctx.breaks.upload())
            .put_bounded("segment", &key, &object, position, None, &mut resends)
            .await;
        if resends > 0 {
            ctx.count(Counter::Resends);
        }
        let landed = to.settled().await;
        if landed {
            *node.file.lock().unwrap() = Some((id, post));
        }
        if sent.is_err() {
            if landed && !view.is_valid() {
                // Landed after the end: a late upload, never acknowledged.
                ctx.count(Counter::LateUploads);
            }
            break;
        }
        *ctx.acked.lock().unwrap() = (id, post);
        (head, sum) = (id, post);
        let gap = rng.lock().unwrap().below(40);
        sleep(Duration::from_millis(gap)).await;
    }
    ender.await.unwrap();
    // After the end: nothing more is acknowledged or verified.
    if hold_cell::acknowledge(&cell, || true, None).is_ok()
        || hold_cell::verify(&cell, || true, Position::Empty).is_ok()
    {
        ctx.fail("an ended hold acknowledged or verified".into());
    }
}

/// When one object becomes listed: a lag within the discovery bound is
/// drawn per object, so children are listed before parents and snapshots
/// before their segments; a long one holds every object back.
fn object_lag(rng: &Mutex<Rng>, lag: Duration) -> Duration {
    if lag >= Duration::from_secs(20) {
        return lag;
    }
    let ms = u64::try_from(lag.as_millis()).unwrap();
    Duration::from_millis(rng.lock().unwrap().below(ms + 1))
}

/// `Replica::ship_snapshot` (periodic, at the head) then collection.
#[allow(clippy::too_many_arguments)]
async fn ship_snapshot(
    ctx: &Ctx,
    rng: &Mutex<Rng>,
    view: &View,
    head: SegmentId,
    sum: u64,
    generation: u64,
    lag: Duration,
) -> bool {
    // `put_once`: a create; one already there is not this upload's.
    let to = MemHistory::new(ctx, rng, view, lag);
    let object = Body {
        pre: sum,
        post: sum,
    };
    let before = view.acknowledged_head();
    let sent = Uploads::new(&to, view, UPLOAD_IDLE)
        .put_once(
            "snapshot",
            &snapshot_key(head),
            &object.encode(),
            UPLOAD_IDLE * 2,
        )
        .await;
    if sent.is_err() {
        return false;
    }
    // A snapshot at the head: a check, never an advance.
    if view.acknowledged_head() != before {
        ctx.fail("a snapshot moved the head".into());
    }
    // Collection after an acknowledged snapshot (ADR 0012), from a
    // listing that may lag.
    let listing = Listing::from_keys(ctx.mem.list().iter().map(String::as_str));
    let doomed = collectable(&listing, generation, head);
    for key in &doomed {
        let (mem, key) = (ctx.mem.clone(), key.clone());
        let gone = view.while_valid(async move {
            let request = madsim::task::spawn(async move {
                sleep(Duration::from_millis(1)).await;
                mem.delete(&key);
            });
            request.await.unwrap();
        });
        if !view.is_valid() || gone.await.is_none() {
            break;
        }
    }
    !doomed.is_empty()
}

/// `by_record`: in an app whose nodes go by the ownership record alone.
fn simulate(seed: u64, by_record: bool, breaks: Breaks) -> Outcome {
    let mut pauses = Rng::new(seed ^ 0x57A1_1ED0);
    let _stalls = stall_by(move |at| {
        let anchors = matches!(at, Stall::BeforeAnchor | Stall::Anchored);
        if pauses.chance(if anchors { 20 } else { 2 }) {
            pauses.below(300)
        } else {
            0
        }
    });
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        START.with(|s| s.set(Some(Instant::now())));
        let mem = Mem::default();
        let ctx = Arc::new(Ctx {
            mem: mem.clone(),
            lineage: Arc::default(),
            breaks,
            by_record,
            out: Mutex::new(Outcome::default()),
            linked: AtomicBool::new(false),
            acked: Mutex::new((EMPTY, 0)),
        });
        let rng = Arc::new(Mutex::new(Rng::new(seed ^ 0x0035_5707)));
        let nodes: Vec<Arc<Node>> = NODES
            .iter()
            .map(|&name| {
                Arc::new(Node {
                    name,
                    proc: Mutex::new(proc_for(&mem, name, "i0".into())),
                    restarts: Mutex::new(0),
                    file: Mutex::new(None),
                })
            })
            .collect();
        let rounds = 4 + rng.lock().unwrap().below(6);
        let mut before = Duration::ZERO;
        for _ in 0..rounds {
            let pick = usize::try_from(rng.lock().unwrap().below(3)).unwrap();
            let (ending, lag, shape) = {
                let mut r = rng.lock().unwrap();
                let shape = match r.below(10) {
                    _ if ctx.by_record && r.chance(50) => Shape {
                        dies: true,
                        ..Shape::default()
                    },
                    0 => Shape {
                        early: true,
                        ..Shape::default()
                    },
                    1..=2 => Shape {
                        m1: true,
                        ..Shape::default()
                    },
                    3 => Shape {
                        cut: Some(Duration::from_millis(r.below(60))),
                        ..Shape::default()
                    },
                    _ => Shape::default(),
                };
                let ending = match r.below(10) {
                    _ if shape.m1 || shape.dies => Ending::Crash,
                    n if shape.early => {
                        if n < 5 {
                            Ending::Lapse
                        } else {
                            Ending::Crash
                        }
                    }
                    0..=5 => Ending::Release,
                    6..=7 => Ending::Lapse,
                    _ => Ending::Crash,
                };
                // Crash-time LIST lag is the unsupported case: a lapse or
                // a crash leaves its uploads visible at once.
                let lag = match (ending, r.below(3)) {
                    (Ending::Release, 1) => Duration::from_millis(r.below(5_000)),
                    (Ending::Release, 2) => Duration::from_secs(20),
                    _ => Duration::ZERO,
                };
                (ending, lag, shape)
            };
            hand_over(&ctx, &nodes[pick], &rng, ending, lag, before, shape).await;
            before = lag;
            if ctx.out.lock().unwrap().violation.is_some() {
                break;
            }
            // A lapsed process's pending releases are sent again late,
            // now and then before anyone else acquires.
            for n in &nodes {
                if rng.lock().unwrap().chance(30) {
                    let p = Arc::clone(&n.proc.lock().unwrap());
                    retry_pending(&ctx, &p).await;
                }
            }
        }
        let ctx = Arc::try_unwrap(ctx).ok().expect("one owner");
        ctx.out.into_inner().unwrap()
    })
}

#[test]
fn hand_overs_in_the_server_order_keep_every_acknowledged_write() {
    let mut totals: BTreeMap<Counter, u64> = BTreeMap::new();
    for (seed, by_record) in (0..seeds()).flat_map(|seed| [(seed, false), (seed, true)]) {
        let o = simulate(seed, by_record, Breaks::None);
        if let Some(v) = o.violation {
            panic!("seed {seed}, by the record: {by_record}: {v}");
        }
        for (c, n) in o.counts {
            *totals.entry(c).or_default() += n;
        }
    }
    eprintln!("{} seeds: {totals:?}", seeds());
    for c in [
        Counter::Activations,
        Counter::FirstCycle,
        Counter::MissingLinks,
        Counter::Late,
        Counter::Cuts,
        Counter::Refusals,
        Counter::Relists,
        Counter::LinkedBack,
        Counter::LocalFile,
        Counter::Replays,
        Counter::LeftOut,
        Counter::Anchored,
        Counter::NotAnchored,
        Counter::RanNothing,
        Counter::Lapses,
        Counter::Crashes,
        Counter::Collections,
        Counter::LateUploads,
        Counter::Resends,
        Counter::StaleReleases,
    ] {
        assert!(
            totals.get(&c).copied().unwrap_or(0) > 0,
            "{c:?} never exercised"
        );
    }
}

#[test]
fn broken_orderings_are_caught() {
    for breaks in [
        Breaks::LocalFirst,
        Breaks::SnapshotProves,
        Breaks::Mislabel,
        Breaks::Unchecked,
        Breaks::PausesUnasked,
        Breaks::OpensUnverified,
        Breaks::LeavesNothingOut,
        Breaks::NeverAnchors,
        Breaks::StampsAfterALapse,
    ] {
        let mut mislabelled = 0;
        let by_record = matches!(
            breaks,
            Breaks::LeavesNothingOut | Breaks::NeverAnchors | Breaks::StampsAfterALapse
        );
        let caught = (0..seeds())
            .filter(|&seed| {
                let o = simulate(seed, by_record, breaks);
                mislabelled += u64::from(o.counts.contains_key(&Counter::TookAMislabel));
                // A mislabelled snapshot must be caught where only its
                // label is trusted: after `linked_back`.
                o.violation.is_some() && (breaks != Breaks::Mislabel || o.via_linked_back)
            })
            .count() as u64;
        eprintln!("{} seeds: {breaks:?} caught on {caught}", seeds());
        let floor = if breaks == Breaks::Mislabel {
            eprintln!("{mislabelled} seeds in which `linked_back` took such a snapshot");
            // The others have a local file at that head, and read nothing of it.
            (mislabelled / 3).max(1)
        } else if breaks == Breaks::StampsAfterALapse {
            // The lease has to end between a restore and the actor, and nobody may take the
            // actor before it is back.
            (seeds() / 50).max(1)
        } else {
            (seeds() / 20).max(1)
        };
        assert!(
            caught >= floor,
            "{breaks:?}: caught on {caught}, want {floor}"
        );
    }
}
