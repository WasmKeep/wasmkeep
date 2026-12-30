//! A node on node leases ([ADR 0020]) as the server runs one, for the
//! simulations. As in the server, the lease runs on a task of its own
//! ([`LeaseTask`], spawned by the simulation): its renewals (conditional
//! writes through [`NodeLease`]), the validity its holds act by
//! ([`NodeValidity`], the server's own, as is the [`LeaseView`] of each hold: a lapse ends
//! every hold into the pending releases, a lost lease drops them), fencing stale peers
//! ([`FenceWatch`], [`fence`]), and pending releases and unresolved acquires
//! retried with [`holds::retry`]. The actor workload runs on the node's
//! main task with a [`LeaseNode`]: [`LeaseNode::acquire`],
//! [`LeaseNode::release`], and [`LeaseNode::may_act`] or the hold's own
//! view ([`LeaseNode::view`]) wherever the server asks `LeaseView::is_valid`. A release is
//! sent once, by the server's own code ([`Releases`]). A renewal can time out, a lease lapse, a
//! release land and another node take the actor while the workload's own
//! upload is still in flight, as in production. A hold may also be parked
//! ([`LeaseNode::park`], ADR 0024: an actor hibernating with sockets open)
//! in the server's parked set ([`Parked`]), woken by an acquisition and
//! released by [`LeaseNode::release_parked`], a lapse or a clean stop.
//!
//! [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::holds::{self, Parked, PendingEntry, Retried};
use wasmkeep_cluster::lease::{Bucket, Clock, LeaseConfig, Now, Until, Version};
use wasmkeep_cluster::node_lease::{
    AcquireError, Fence, FenceWatch, Hold, NewestReads, NodeLease, NodeLeaseError, NodeLeaseObject,
    NodeState, Owners, ReadEvent, ReadFault, Released, Renewals, fence, fence_turn_ms,
    stopped_complete,
};

use wasmkeep_cluster::membership::{Next, ReaderFault, SharedReads};

use wasmkeep_cluster::tenure::{self, Cell, Landed, LeaseReturn, Releases, Releasing};

use crate::driver::{Env, SimTimer};

/// A node's lease validity and a view of one of its holds, as the server has them.
pub type NodeValidity<C> = tenure::NodeValidity<C, SimTimer>;
pub type LeaseView<C> = tenure::LeaseView<C, SimTimer>;

/// What a node is set up with.
#[derive(Debug, Clone)]
pub struct NodeSetup {
    /// Its id (`nodes/<id>`).
    pub id: String,
    /// The other nodes' ids, watched for fencing.
    pub peers: Vec<String>,
    /// The prefix of node lease objects, ending in `/`.
    pub nodes_prefix: String,
    /// The lease timing.
    pub config: LeaseConfig,
    /// One lease write's limit, ms: a third of `ttl - safety`, as the
    /// server's lease task bounds it. The lease and peers clients should
    /// time out after it; the fence watch counts it.
    pub attempt_ms: u64,
    /// Rules deliberately broken, for the simulations' broken variants
    /// (all off: the server's rules).
    pub breaks: Breaks,
}

/// Rules of the node a simulation may break, to show its checks catch it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Breaks {
    /// A due fence overwrites the peer's object whatever is there when it
    /// writes (it reads again right before, after a pause, and replaces
    /// that version): a renewal landing in between is overwritten.
    pub unconditional_fence: bool,
    /// The look at the moment a peer's lease and grace end fences it as it was last
    /// read, without a new read: one that wrote since is fenced all the same.
    pub look_without_reading: bool,
    /// A node remembers a lease as ended also when a fence's read showed some other end,
    /// which may be an old one of an instance before, and never looks at it again.
    pub remembers_any_end: bool,
    /// Its lease ends by the wall clock alone, which somebody may set.
    pub wall_clock_alone: bool,
    /// A node remembers its own fence for good, and not only for as long as a write of the
    /// dead process may be under way.
    pub remembers_for_good: bool,
    /// The resolver releases what an unresolved acquire wrote even while a
    /// hold of the actor lives here.
    pub resolve_while_held: bool,
    /// A lapse ends no hold: holds stay through it and act again once the
    /// lease is valid, whatever epoch they were acquired in.
    pub epoch_ignored: bool,
    /// What is sent under the lease asks whether it is valid only before it is made.
    pub guard_looks_once: bool,
    /// A retry pass's entries are not counted while they are out of the
    /// pending set: nothing reads as pending meanwhile.
    pub pending_uncounted: bool,
    /// A wake of a parked actor takes the parked hold back without
    /// writing the record (keeping ownership across hibernation, ADR
    /// 0020's rejected first draft): the woken hold shares its generation.
    pub wake_reuses_parked: bool,
    /// A lapse forgets the parked holds instead of making them pending
    /// releases: their records keep naming this node with nothing here to
    /// release them.
    pub lapse_forgets_parked: bool,
    /// The resolver counts a parked hold as held here at any generation,
    /// not only at its own: an unresolved wake that landed is skipped.
    pub resolver_ignores_parked_generation: bool,
    /// A wake whose outcome is unknown drops the parked hold.
    pub unknown_wake_drops_parked: bool,
    /// The resolver ends an unresolved acquire on its first read of an
    /// unchanged record (no wait, ADR 0020 before its amendment): a write
    /// landing after that read leaves the record naming this node with
    /// nothing here to release it.
    pub resolver_ends_unchanged: bool,
    /// The resolver waits for an unresolved acquire's unchanged record
    /// without a bound: an entry whose write never lands stays, and a
    /// drain never ends.
    pub resolver_never_ends: bool,
    /// The resolver leaves unresolved acquires where they are, unread.
    pub resolver_never_tries: bool,
    /// A hold given up keeps acting until its release is answered: the
    /// release is sent before the hold leaves the live set (the server
    /// empties the hold's cell first, ADR 0020 section 1's amendment).
    pub release_before_stop: bool,
    /// A hold acts while it is in the live set, whatever the lease's
    /// validity: with [`Self::release_before_stop`], a hold an event gives
    /// up after a lapse acts until its release is answered.
    pub act_on_cell_only: bool,
    /// A fault in the process's newest lease reads (ADR 0020, amendment
    /// on lease reads): off (every body judged as read, the rule before),
    /// the read back judging as read, or an exhausted read judged anyway.
    pub read_fault: ReadFault,
    /// The start check takes the mark of a lease's removal (`cluster
    /// forget`, or the live nodes' removal of released leases) for an
    /// object like any other: read twice unchanged, its first write
    /// replaces it, and the removal's delete then removes that lease.
    pub start_over_mark: bool,
    /// The server's start as it was before ADR 0020's amendment of
    /// 2026-11-29: a first write that got no answer is still tried again,
    /// but a later try whose condition failed goes back to the start check,
    /// and the check takes a fence of this process's own instance for a
    /// stopped predecessor's, so the instance can write `live` after its
    /// own end.
    pub start_over_own_end: bool,
    /// A start over the lease of a complete stop does not wait for its date, so the two
    /// instances' bodies may be dated in the other order.
    pub follow_whatever_the_date: bool,
    /// A start takes the word of a complete stop from any `released` body that has one,
    /// whichever instance the word names.
    pub word_of_any_instance: bool,
    /// The start check counts its wait from when it asked for the lease, not from when it
    /// had the answer.
    pub wait_from_the_question: bool,
    /// The end of the process first read, found by a later read, may shorten the wait that
    /// began with the first read, and never begins one of its own.
    pub end_only_shortens: bool,
}

/// A lease's payload as the server writes it, for the simulations of its words.
pub const PAYLOAD: &[u8] = b"id\naddress\n0\napp\n\n\nserving\n\n\n";

/// What holds up the start check's first read and the one after it (ms): the server makes
/// the first while it compiles the app's components, and the second after that.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Opening {
    /// The bucket looks at the lease only so long after it was asked.
    pub question_ms: u64,
    /// Its answer arrives only so long after it looked.
    pub answer_ms: u64,
    /// Between that answer and the next read, at least.
    pub compile_ms: u64,
}

/// How long the resolver waits for an unresolved acquire's unchanged record
/// (ms; the server waits [`wasmkeep_cluster::node_lease::UNRESOLVED_WAIT_MS`]):
/// the simulated bucket applies a slow request up to 2.5 s after it
/// arrives (`Faults::slow_one_in`), and the entry is made only after the
/// write's own timeout and a read back; half a second more for margin.
pub const UNRESOLVED_WAIT_MS: u64 = 3_000;

/// A hold an actor workload keeps: what [`LeaseNode::may_act`] checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    /// The record's key.
    pub key: String,
    /// The hold's own generation.
    pub generation: u64,
    /// The epoch it was acquired in.
    pub epoch: u64,
}

/// How long an unresolved acquire may stay, by the node's own count (steady
/// clock, ms) and not the entry's deadline, which a broken wait may not
/// bound.
#[derive(Debug, Clone, Copy)]
struct Wait {
    /// [`UNRESOLVED_WAIT_MS`] after it was last made.
    due: u64,
    /// When the resolver last could not learn anything of it: the lease was
    /// not valid, an acquisition had the actor's lock, or the bucket gave no
    /// answer for a whole attempt.
    hindered: u64,
    /// A read issued once it was due was answered, and it stayed.
    outstayed: bool,
}

/// What the lease task and the workload share.
#[derive(Debug, Default)]
struct Shared {
    /// Live holds by record key, each in its cell.
    holds: HashMap<String, Cell>,
    /// Holds parked by hibernations with sockets open (ADR 0024).
    parked: Parked<()>,
    pending: Vec<PendingEntry>,
    /// What [`LeaseNode::overdue_unresolved`] asks of each unresolved
    /// acquire (key, generation).
    waits: HashMap<(String, u64), Wait>,
    /// Releases sent and retry passes under way: their entries are in
    /// neither `holds` nor `pending` meanwhile, and the set must not read
    /// as empty (the server's `InFlight`).
    in_flight: u32,
    /// Actors whose record an acquisition or the resolver is working on:
    /// the server's lock per actor. Taken by either side for its whole
    /// read and write; the other side backs off.
    acquiring: HashSet<String>,
    /// The lease was lost: the process exits.
    lost: bool,
    /// A clean stop asked the lease task to write `released`.
    stop: bool,
    /// And to say in it that the stop of this instance was complete.
    complete: Option<String>,
    /// The lease task has ended.
    stopped: bool,
    fences: u64,
    /// Peers' lease objects the process's reader read for this node since
    /// its lease task last looked ([`ProcessReads`]): each peer, what its
    /// read found (`None`: absent), and when it landed.
    inbox: Vec<(String, Option<NodeLeaseObject>, Now)>,
    /// When a round of peer reads last landed for this node.
    round_at: Option<u64>,
}

/// A runtime of a process, as [`ProcessReads`] knows it: its shared state
/// and the peers it watches.
type Reader = (std::sync::Weak<Mutex<Shared>>, Arc<[String]>);

/// The process's one reader of peers' lease objects (ADR 0020, amendment
/// of 2026-12-18), as the server's process runs it for its runtimes: a
/// node started with [`LeaseNode::try_start_in`] joins it, and from then
/// on its lease task reads no peer itself. Each round reads each node once
/// for every runtime of the process, raises the process's newest reads,
/// and leaves each read in the inbox of every runtime watching that peer,
/// whose own fence watch judges it ([`SharedReads`]). A runtime that stops
/// leaves the rounds; they go on for the others. Should the rounds end
/// (their task aborted, as a panic would), each runtime finds them quiet
/// past its period and reads its peers itself
/// ([`SharedReads::rounds_stalled`]). Spawn [`Self::run`] once per
/// process.
#[derive(Debug)]
pub struct ProcessReads<B, C> {
    rounds: SharedReads<Reader>,
    reads: Arc<NewestReads>,
    bucket: B,
    clock: C,
    config: LeaseConfig,
    period_ms: u64,
    /// When a round was last issued or landed.
    active_ms: Mutex<Option<u64>>,
}

impl<B: Bucket, C: Clock + Copy> ProcessReads<B, C> {
    /// A process reading through `bucket` every `period_ms`, breaking
    /// `fault` (`ReaderFault::None`: the server's rule).
    pub fn new(
        bucket: B,
        clock: C,
        config: LeaseConfig,
        period_ms: u64,
        fault: ReaderFault,
    ) -> Arc<Self> {
        Arc::new(Self {
            rounds: SharedReads::with_fault(fault),
            reads: Arc::new(NewestReads::new().with_report(|e| {
                if matches!(e, ReadEvent::Unpinned { .. }) {
                    UNPINS.with(|u| u.borrow_mut().push(e.clone()));
                }
            })),
            bucket,
            clock,
            config,
            period_ms,
            active_ms: Mutex::new(None),
        })
    }

    /// How long the rounds have been quiet at `now_ms` (no round issued or
    /// landed), if one ever was.
    fn quiet_ms(&self, now_ms: u64) -> Option<u64> {
        self.active_ms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .map(|at| now_ms.saturating_sub(at))
    }

    /// The process's table of newest lease reads.
    pub fn reads(&self) -> &Arc<NewestReads> {
        &self.reads
    }

    /// The rounds, until they end ([`ReaderFault::EndsWithFirst`] only):
    /// with no runtime joined, a period's wait and look again.
    pub async fn run(self: Arc<Self>, env: impl Env) {
        let alive = |(shared, _): &Reader| shared.upgrade().is_some_and(|s| !lock(&s).stopped);
        loop {
            let started = self.clock.now_ms();
            let watched: Vec<String> = self
                .rounds
                .runtimes(alive)
                .iter()
                .flat_map(|(_, peers)| peers.iter().cloned())
                .collect();
            let round = match self.rounds.round(watched, alive) {
                Next::Read(round) => round,
                Next::Idle => {
                    env.sleep_ms(self.period_ms).await;
                    continue;
                }
                Next::Ended => return,
            };
            *self
                .active_ms
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(started);
            for id in &round.ids {
                let key = format!("{NODES_PREFIX}{id}");
                let read = self.bucket.get(&key).await;
                let now = self.clock.now_ms();
                // Read one after another here, where the server's round
                // reads all at once within one attempt: each read that
                // ends shows the rounds going.
                *self
                    .active_ms
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(now);
                let Ok(read) = read else {
                    // No answer: each runtime keeps what it last had.
                    continue;
                };
                let seen = read.and_then(|(body, _)| NodeLeaseObject::decode(&body));
                match &seen {
                    Some(o) => self.reads.observe_at(id, o, Some(now), &self.config),
                    None => self.reads.gone_at(id, now, &self.config),
                }
                for (shared, peers) in &round.runtimes {
                    if let Some(s) = shared.upgrade()
                        && peers.contains(id)
                    {
                        lock(&s)
                            .inbox
                            .push((id.clone(), seen.clone(), self.clock.now()));
                    }
                }
            }
            let now = self.clock.now_ms();
            *self
                .active_ms
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(now);
            for (shared, _) in &round.runtimes {
                if let Some(s) = shared.upgrade() {
                    lock(&s).round_at = Some(now);
                }
            }
            let next = started.saturating_add(round.period_ms.min(self.period_ms));
            env.sleep_ms(next.saturating_sub(self.clock.now_ms())).await;
        }
    }
}

/// A runtime's place in its process's reads: the reader, its token, and
/// when it joined (ms).
type InProcess<B, C> = (Arc<ProcessReads<B, C>>, u64, u64);

/// The nodes' lease objects' prefix in [`ProcessReads`]'s bucket.
const NODES_PREFIX: &str = "nodes/";

thread_local! {
    /// Fences written by any node in this simulation (a simulation runs on
    /// one thread): what [`take_fences`] returns.
    static FENCES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

thread_local! {
    /// Of those, the ones written at the moment a lease and its grace ended, between
    /// two rounds: what [`take_looks`] returns.
    static LOOKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The fences written between two rounds so far, and a reset.
pub fn take_looks() -> u64 {
    LOOKS.with(|f| f.replace(0))
}

/// The fences nodes wrote in this simulation so far, and a reset: for
/// checks that takeovers by fence happened, so a pass is not vacuous.
pub fn take_fences() -> u64 {
    FENCES.with(|f| f.replace(0))
}

thread_local! {
    /// Times a hold from before a lapse was allowed to act after it
    /// ([`Breaks::epoch_ignored`]): what [`take_old_epoch_acts`] returns.
    static OLD_EPOCH_ACTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How often in this simulation so far a hold acquired before a lapse was
/// allowed to act after the lease was valid again (the epoch rule broken),
/// and a reset: so a run of that variant shows it reached its case.
pub fn take_old_epoch_acts() -> u64 {
    OLD_EPOCH_ACTS.with(|k| k.replace(0))
}

thread_local! {
    /// The unpins ([`ReadEvent::Unpinned`]) of every process's table of
    /// newest lease reads in this simulation: what [`take_unpins`] returns.
    static UNPINS: std::cell::RefCell<Vec<ReadEvent>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The unpins of the processes' tables of newest lease reads in this
/// simulation so far, and a reset: so a run shows which body a newest held
/// was replaced by.
pub fn take_unpins() -> Vec<ReadEvent> {
    UNPINS.with(|u| u.take())
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn lock_cell(cell: &Cell) -> MutexGuard<'_, Option<Hold>> {
    cell.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn in_cell(hold: Hold) -> Cell {
    Arc::new(Mutex::new(Some(hold)))
}

fn is_at(cell: &Cell, held: &Held) -> bool {
    lock_cell(cell)
        .as_ref()
        .is_some_and(|hold| hold.generation == held.generation)
}

/// Ends the live hold at `key`: its view may act no more.
fn take(s: &mut Shared, key: &str) -> Option<Hold> {
    let cell = s.holds.remove(key)?;
    hold_cell::end(&cell)
}

fn take_all(s: &mut Shared) -> Vec<Hold> {
    let ended = s.holds.drain();
    ended
        .filter_map(|(_, cell)| hold_cell::end(&cell))
        .collect()
}

/// The actor workload's side of a node on node leases.
#[derive(Debug)]
pub struct LeaseNode<B, C> {
    setup: NodeSetup,
    clock: C,
    owners: Owners<B, C>,
    /// Published and read with `shared` locked wherever the holds are looked at too.
    validity: Arc<NodeValidity<C>>,
    shared: Arc<Mutex<Shared>>,
}

/// The node's lease, on a task of its own: spawn [`LeaseTask::run`].
#[derive(Debug)]
pub struct LeaseTask<B, C> {
    setup: NodeSetup,
    clock: C,
    lease: NodeLease<B, C>,
    owners: Owners<B, C>,
    peers_bucket: B,
    watch: FenceWatch,
    /// By peer, the lease this process fenced last (the server's `fence_turns`),
    /// and when.
    fenced: HashMap<String, (String, u64, u64)>,
    validity: Arc<NodeValidity<C>>,
    shared: Arc<Mutex<Shared>>,
    /// Its place in its process's reads, if it joined them
    /// ([`LeaseNode::try_start_in`]): its peers are read there.
    /// The process's reads joined: its token, and when it joined.
    in_process: Option<InProcess<B, C>>,
}

/// The buckets a node uses, one client each: its lease's, the lease
/// task's ownership records (pending retries), the peers' reads and
/// fences, and the workload's ownership records.
#[derive(Debug)]
pub struct NodeBuckets<B> {
    /// The node lease's writes.
    pub lease: B,
    /// The lease task's record writes (pending releases, resolutions).
    pub task_records: B,
    /// Reads of peers' lease objects, and fences.
    pub peers: B,
    /// The workload's record writes (acquire, release).
    pub records: B,
}

impl<B: Bucket, C: Clock + Copy> LeaseNode<B, C> {
    /// [`Self::try_start`], for a simulation whose process is never
    /// started again under a new instance. Panics if the start stops
    /// (see there), which needs a first write that landed unanswered and
    /// then a bucket out of reach for ttl plus grace: a simulation that
    /// can reach it uses [`Self::try_start`].
    pub async fn start(
        setup: NodeSetup,
        instance: &str,
        clock: C,
        buckets: NodeBuckets<B>,
        payload: Vec<u8>,
        env: &impl Env,
    ) -> (Self, LeaseTask<B, C>) {
        #![expect(
            clippy::panic,
            reason = "a simulation with no supervisor cannot start its process again: it fails loudly"
        )]
        let id = setup.id.clone();
        match Self::try_start(setup, instance, clock, buckets, payload, env).await {
            Some(started) => started,
            None => panic!(
                "{id}/{instance}: the start check found this instance's own lease ended; \
                 a simulation that reaches this starts its process with try_start"
            ),
        }
    }

    /// Starts a process with `instance`, as the server does: the start
    /// check (the object read for ttl plus grace, absent or unchanged; a
    /// fence or release naming the instance first read ends the wait once
    /// its `written_at` is that old), then the first write, conditioned on
    /// the version read last, tried again while it gets no answer. A first
    /// write whose condition failed on its first try goes back to the
    /// check. Returns the workload's side and the lease task, to spawn.
    ///
    /// `None`: the start stopped (ADR 0020, amendment of 2026-11-29),
    /// because a try of the first write whose condition failed came after
    /// one that got no answer (which may have landed and been fenced or
    /// replaced since), or because a read of the check found a fence naming
    /// `instance` (a backstop). The instance never writes `live` again: the
    /// caller starts the process again under a new one, as the server's
    /// supervisor does.
    pub async fn try_start(
        setup: NodeSetup,
        instance: &str,
        clock: C,
        buckets: NodeBuckets<B>,
        payload: Vec<u8>,
        env: &impl Env,
    ) -> Option<(Self, LeaseTask<B, C>)> {
        Self::try_start_in(setup, instance, clock, buckets, payload, env, None).await
    }

    /// [`Self::try_start`] with the server's whole check ([`polled_check`]), its first reads
    /// held up by `opening`.
    pub async fn try_start_after(
        opening: Opening,
        setup: NodeSetup,
        instance: &str,
        clock: C,
        buckets: NodeBuckets<B>,
        payload: Vec<u8>,
        env: &impl Env,
    ) -> Option<(Self, LeaseTask<B, C>)> {
        Self::start_node(
            Some(opening),
            setup,
            instance,
            clock,
            buckets,
            payload,
            env,
            None,
        )
        .await
    }

    /// [`Self::try_start`] in a process whose one reader reads its peers
    /// (`process`, [`ProcessReads`]): once started, its lease task reads
    /// no peer itself, and its ownership records are judged against the
    /// process's newest reads.
    pub async fn try_start_in(
        setup: NodeSetup,
        instance: &str,
        clock: C,
        buckets: NodeBuckets<B>,
        payload: Vec<u8>,
        env: &impl Env,
        process: Option<&Arc<ProcessReads<B, C>>>,
    ) -> Option<(Self, LeaseTask<B, C>)> {
        Self::start_node(None, setup, instance, clock, buckets, payload, env, process).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_node(
        mut opening: Option<Opening>,
        setup: NodeSetup,
        instance: &str,
        clock: C,
        buckets: NodeBuckets<B>,
        payload: Vec<u8>,
        env: &impl Env,
        process: Option<&Arc<ProcessReads<B, C>>>,
    ) -> Option<(Self, LeaseTask<B, C>)> {
        let key = format!("{}{}", setup.nodes_prefix, setup.id);
        let cfg = setup.config;
        let mut lease = NodeLease::new(buckets.lease, clock, &key, instance, cfg);
        lease.set_payload(payload);
        let before = setup.breaks.start_over_own_end;
        // The server's spacing between tries of the first write.
        let spacing = Renewals::new(&cfg, cfg.ttl_ms() / 3).spacing_ms;
        loop {
            let own = (!before).then_some(instance);
            let (bucket, breaks) = (&buckets.peers, &setup.breaks);
            let checked = if let Some(opening) = &mut opening {
                // The first check's alone.
                let opening = std::mem::take(opening);
                polled_check(bucket, &clock, &key, &cfg, env, breaks, own, opening).await
            } else {
                start_check(bucket, &clock, &key, &cfg, env, breaks, own).await
            };
            let expected = match checked {
                Checked::Write(expected) => expected,
                // The server's start stops; a supervisor starts it again.
                Checked::MarkStayed => {
                    MARKS_STAYED.with(|m| m.set(m.get() + 1));
                    continue;
                }
                Checked::OwnEnded => return None,
            };
            let mut unanswered = false;
            let written = loop {
                match lease.start(expected.as_ref()).await {
                    Ok(()) => break true,
                    // No answer: it may have landed. Tried again; a try
                    // after it landed fails its condition, and the re-read
                    // adopts it if it is still this process's `live` body.
                    Err(NodeLeaseError::Unavailable(_)) => {
                        unanswered = true;
                        env.sleep_ms(spacing).await;
                    }
                    // After a try that got no answer: that one may have
                    // landed and been fenced or replaced since. The start
                    // stops.
                    Err(_) if unanswered && !before => return None,
                    Err(_) => break false,
                }
            };
            if written {
                break;
            }
        }
        let wait = if setup.breaks.resolver_ends_unchanged {
            0
        } else if setup.breaks.resolver_never_ends {
            u64::MAX
        } else {
            UNRESOLVED_WAIT_MS
        };
        // One table of newest lease reads for the process, as the server's
        // transport holds one for all its apps. Its runs of behind reads
        // are timed by `std::time::Instant`, which madsim serves as the
        // simulation's global time: neither skewed nor stepped back with
        // the node's clock, as a monotonic clock is.
        let reads = match process {
            Some(p) => Arc::clone(p.reads()),
            None => Arc::new(
                NewestReads::with_fault(setup.breaks.read_fault).with_report(|e| {
                    if matches!(e, ReadEvent::Unpinned { .. }) {
                        UNPINS.with(|u| u.borrow_mut().push(e.clone()));
                    }
                }),
            ),
        };
        let owners = |b| {
            Owners::new(b, clock, &setup.id, instance, &setup.nodes_prefix, cfg)
                .with_unresolved_wait_ms(wait)
                .with_reads(Arc::clone(&reads))
        };
        let validity = NodeValidity::with(clock, SimTimer);
        #[cfg(madsim)]
        let validity = if setup.breaks.epoch_ignored {
            validity.with_fault(tenure::ValidityFault::EpochIgnored)
        } else if setup.breaks.guard_looks_once {
            validity.with_fault(tenure::ValidityFault::LooksOnce)
        } else {
            validity
        };
        let _ = validity.publish(lease.valid_until());
        let validity = Arc::new(validity);
        let shared = Arc::new(Mutex::new(Shared::default()));
        // Past its first write, as the server's runtime joins once its
        // start check passed.
        let in_process = process.map(|p| {
            let token = p.rounds.join(
                &setup.id,
                cfg.ttl_ms() / 3,
                (Arc::downgrade(&shared), setup.peers.clone().into()),
            );
            (Arc::clone(p), token, clock.now_ms())
        });
        let task = LeaseTask {
            in_process,
            setup: setup.clone(),
            clock,
            watch: FenceWatch::new(&cfg, setup.attempt_ms),
            fenced: HashMap::new(),
            owners: owners(buckets.task_records),
            peers_bucket: buckets.peers,
            lease,
            validity: Arc::clone(&validity),
            shared: Arc::clone(&shared),
        };
        let node = Self {
            owners: owners(buckets.records),
            setup,
            clock,
            validity,
            shared,
        };
        Some((node, task))
    }

    /// When a round of peer reads last landed for this node (its own, or
    /// its process's).
    pub fn last_round_ms(&self) -> Option<u64> {
        lock(&self.shared).round_at
    }

    /// This node's id.
    pub fn id(&self) -> &str {
        &self.setup.id
    }

    /// This node's clock.
    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Until when (this node's clock) its lease is valid, if it is.
    pub fn valid_until_ms(&self) -> Option<u64> {
        self.validity.get().until.map(|until| until.wall_ms)
    }

    /// Whether the lease was lost: the process exits.
    pub fn lost(&self) -> bool {
        lock(&self.shared).lost
    }

    /// Lease reads this process found older than one it read before, and
    /// read again ([`NewestReads::behind_count`]).
    pub fn behind_reads(&self) -> u64 {
        self.owners.reads().behind_count()
    }

    /// Fences this node wrote over peers.
    pub fn fences(&self) -> u64 {
        lock(&self.shared).fences
    }

    /// Whether the actor workload may act on `held` now: the hold still
    /// lives here, and it may act in its epoch ([`LeaseView::is_valid`]).
    pub fn may_act(&self, held: &Held) -> bool {
        let Some(view) = self.view(held) else {
            return false;
        };
        let may = self.setup.breaks.act_on_cell_only || view.is_valid();
        if may && self.setup.breaks.epoch_ignored && held.epoch != self.validity.epoch() {
            OLD_EPOCH_ACTS.with(|k| k.set(k.get() + 1));
        }
        may
    }

    /// The validity of this node's lease, which what it sends without a hold goes by.
    pub fn validity(&self) -> &Arc<NodeValidity<C>> {
        &self.validity
    }

    /// The view of `held` that the server's code works with, if it still lives here.
    pub fn view(&self, held: &Held) -> Option<LeaseView<C>> {
        let s = lock(&self.shared);
        let cell = s.holds.get(&held.key).filter(|cell| is_at(cell, held))?;
        Some(LeaseView {
            cell: Arc::clone(cell),
            epoch: held.epoch,
            validity: Arc::clone(&self.validity),
        })
    }

    /// Whether `held` still lives on this node (not released, not ended by
    /// a lapse, not lost), whether or not it may act now: an actor stays
    /// resident on such a hold and asks [`Self::may_act`] each time.
    pub fn still_held(&self, held: &Held) -> bool {
        lock(&self.shared)
            .holds
            .get(&held.key)
            .is_some_and(|cell| is_at(cell, held))
    }

    /// Whether the node lease alone is valid now, whatever happened to the
    /// holds (for broken variants that ignore a hold's end: never what the
    /// server asks before acting).
    pub fn lease_valid(&self) -> bool {
        self.validity.valid()
    }

    /// Acquires the record at `key` (generation + 1, or `first_generation`
    /// for a new record), only while a hold of the current epoch may act,
    /// asked right before the write. An outcome unknown is kept as an
    /// unresolved acquire.
    pub async fn acquire(&self, key: &str, first_generation: u64) -> Result<Held, AcquireError> {
        let owners = &self.owners;
        self.acquire_via(key, async |valid: &dyn Fn() -> bool| {
            owners
                .acquire(key, valid, async || Ok(first_generation))
                .await
        })
        .await
    }

    /// An idle expiry's acquisition (ADR 0028, section 4): the server's
    /// [`Owners::acquire_unchanged`], with the record's version as listed
    /// `listed`, through [`Self::acquire_via`].
    pub async fn acquire_unchanged(&self, key: &str, listed: &str) -> Result<Held, AcquireError> {
        let owners = &self.owners;
        self.acquire_via(key, async |valid: &dyn Fn() -> bool| {
            owners
                .acquire_unchanged(key, |v: &Version| v.0 == listed, valid)
                .await
        })
        .await
    }

    /// [`Self::acquire`] with the record's read and write done by `write`
    /// (given the question to ask right before writing): for broken
    /// variants of the acquisition; the lock, the epoch and the pending
    /// set as for the server's.
    pub async fn acquire_via(
        &self,
        key: &str,
        write: impl AsyncFnOnce(&dyn Fn() -> bool) -> Result<Hold, AcquireError>,
    ) -> Result<Held, AcquireError> {
        let ignored = self.setup.breaks.epoch_ignored;
        let epoch = {
            let mut s = lock(&self.shared);
            // The resolver holds this actor (the server's lock per actor):
            // back off, as an acquisition waiting for that lock would.
            if !s.acquiring.insert(key.to_owned()) {
                return Err(AcquireError::Unavailable);
            }
            self.validity.epoch()
        };
        let valid = || self.validity.valid_in(epoch);
        let got = write(&valid).await;
        let mut s = lock(&self.shared);
        s.acquiring.remove(key);
        // A parked hold of this actor: dropped if the write may have moved
        // the record (the server's rule, `Parked::after_wake`).
        let _ = s.parked.after_wake(key, &got);
        if self.setup.breaks.unknown_wake_drops_parked
            && matches!(got, Err(AcquireError::Unresolved { .. }))
        {
            let _ = s.parked.take(key);
        }
        match got {
            Ok(hold) => {
                let held = Held {
                    key: key.to_owned(),
                    generation: hold.generation,
                    epoch,
                };
                // A lapse during the acquisition: the hold was dead from
                // the start; it is released like the others.
                if self.validity.epoch() == epoch || ignored {
                    s.holds.insert(key.to_owned(), in_cell(hold));
                } else {
                    s.pending.push(PendingEntry::Release(hold));
                }
                Ok(held)
            }
            Err(e) => {
                if let Some(entry) = PendingEntry::unresolved(&self.owners, key, &e) {
                    if let PendingEntry::Unresolved { generation, .. } = &entry {
                        let now = self.clock.steady_ms();
                        let wait = Wait {
                            due: now.saturating_add(UNRESOLVED_WAIT_MS),
                            hindered: now,
                            outstayed: false,
                        };
                        s.waits.insert((key.to_owned(), *generation), wait);
                    }
                    holds::add(&mut s.pending, entry);
                }
                Err(e)
            }
        }
    }

    /// Wakes the parked actor at `key` as an event would: an acquisition
    /// ([`Self::acquire`]), which writes the record at a new generation.
    /// With [`Breaks::wake_reuses_parked`], a parked hold is taken back
    /// instead, unwritten, in the current epoch.
    pub async fn wake(&self, key: &str, first_generation: u64) -> Result<Held, AcquireError> {
        if self.setup.breaks.wake_reuses_parked {
            let mut s = lock(&self.shared);
            if let Some((hold, ())) = s.parked.take(key) {
                let held = Held {
                    key: key.to_owned(),
                    generation: hold.generation,
                    epoch: self.validity.epoch(),
                };
                s.holds.insert(key.to_owned(), in_cell(hold));
                return Ok(held);
            }
        }
        self.acquire(key, first_generation).await
    }

    /// Parks `held` (ADR 0024): it stops acting at once, and its record
    /// keeps naming this node, unwritten. In one step under the node's
    /// lock, and only if it may still act in its epoch; otherwise it is
    /// released as [`Self::release`] does. `true` if parked.
    pub async fn park(&self, held: &Held) -> bool {
        {
            let mut s = lock(&self.shared);
            let Some(cell) = s.holds.remove(&held.key) else {
                return false;
            };
            if self.validity.valid_in(held.epoch)
                && let Some(hold) = hold_cell::end(&cell)
            {
                if let Some(earlier) = s.parked.park(hold, ()) {
                    s.pending.push(PendingEntry::Release(earlier));
                }
                return true;
            }
            s.holds.insert(held.key.clone(), cell);
        }
        self.release(held).await;
        false
    }

    /// Whether an unresolved acquire waits in the pending set that the
    /// resolver should have ended, while the lease is valid. The first
    /// answered read issued [`UNRESOLVED_WAIT_MS`] or more after it was made
    /// ends it, whatever it finds ([`holds::retry`]), so it is overdue at once
    /// if such a read left it. It is overdue too if the resolver did not
    /// read for `slack_ms` past that time with nothing in its way. A
    /// bucket that does not answer is in its way: without an answer nothing
    /// says whether the write landed, and the server keeps the entry too.
    pub fn overdue_unresolved(&self, slack_ms: u64) -> bool {
        let now = self.clock.steady_ms();
        let s = lock(&self.shared);
        self.validity.valid()
            && s.pending.iter().any(|e| match e {
                PendingEntry::Unresolved {
                    key, generation, ..
                } => s.waits.get(&(key.clone(), *generation)).is_some_and(|w| {
                    w.outstayed || w.due.max(w.hindered).saturating_add(slack_ms) < now
                }),
                PendingEntry::Release(_) => false,
            })
    }

    /// Whether an acquisition or the resolver holds the actor's lock for
    /// `key` now: [`Self::acquire`] backs off with
    /// [`AcquireError::Unavailable`] meanwhile, where the server's
    /// acquisition waits for the lock (`LeaseHold::acquire_for`). A
    /// simulation that times what follows waits while this holds, then
    /// acquires with no await between.
    pub fn locked(&self, key: &str) -> bool {
        lock(&self.shared).acquiring.contains(key)
    }

    /// Whether the record at `key` is parked here.
    pub fn is_parked(&self, key: &str) -> bool {
        lock(&self.shared).parked.contains(key)
    }

    /// A probe of this node's state for `key`, for checks run from other
    /// nodes' tasks: (parked here, lease valid now, its epoch).
    pub fn probe(&self, key: &str) -> impl Fn() -> (bool, bool, u64) + Send + Sync + 'static
    where
        C: Send + Sync + 'static,
    {
        let shared = Arc::clone(&self.shared);
        let validity = Arc::clone(&self.validity);
        let key = key.to_owned();
        move || {
            let s = lock(&shared);
            (s.parked.contains(&key), validity.valid(), validity.epoch())
        }
    }

    /// The validity's epoch now: it moves on every lapse, a lost lease and
    /// a clean stop (the server closes every socket then).
    pub fn epoch(&self) -> u64 {
        self.validity.epoch()
    }

    /// Releases the parked record at `key` (its last socket closed, a
    /// drain): taken out of the parked set under the actor's lock (an
    /// acquisition holding it now: `false`, try later), then released as a
    /// hold is. `true` if nothing is left to do for it.
    pub async fn release_parked(&self, key: &str) -> bool {
        let hold = {
            let mut s = lock(&self.shared);
            if s.acquiring.contains(key) {
                return false;
            }
            let Some((hold, ())) = s.parked.take(key) else {
                return true;
            };
            s.in_flight += 1;
            hold
        };
        self.sent_once(hold).await;
        lock(&self.shared).in_flight -= 1;
        true
    }

    /// Gives `held` up: it stops acting at once; the release is sent, and
    /// kept pending if it does not land. `true` if it landed (or was
    /// superseded) now. Whether the lease is valid or not, as the server
    /// sends the release of a hold its actor dropped: after a lapse its
    /// lease task has not seen yet, that release lands at once if the
    /// bucket takes it ([`Self::release_outcome`]).
    pub async fn release(&self, held: &Held) -> bool {
        self.release_outcome(held)
            .await
            .is_none_or(|r| matches!(r, Released::Released | Released::Superseded))
    }

    /// [`Self::release`], with what the release did (`None`: nothing was
    /// held).
    pub async fn release_outcome(&self, held: &Held) -> Option<Released> {
        self.release_written(held).await.map(|(r, _)| r)
    }

    /// [`Self::release_outcome`], with the version the release wrote when
    /// its own answer said it landed, or that was read back: what an
    /// idle pass remembers (ADR 0042, section 3).
    pub async fn release_written(&self, held: &Held) -> Option<(Released, Option<Version>)> {
        let hold = {
            let mut s = lock(&self.shared);
            let hold = if self.setup.breaks.release_before_stop {
                s.holds
                    .get(&held.key)
                    .and_then(|cell| lock_cell(cell).clone())
            } else {
                take(&mut s, &held.key)
            };
            let hold = hold?;
            s.in_flight += 1;
            hold
        };
        let known = hold.clone();
        let sent = self.sent_once(hold).await;
        let mut s = lock(&self.shared);
        if self.setup.breaks.release_before_stop
            && s.holds
                .get(&held.key)
                .is_some_and(|cell| lock_cell(cell).as_ref() == Some(&known))
        {
            take(&mut s, &held.key);
        }
        s.in_flight -= 1;
        Some(sent)
    }

    /// The server's release of a hold, sent once, by its own code: what it did, and the
    /// version that it wrote. One that did not land waits in the pending set.
    async fn sent_once(&self, hold: Hold) -> (Released, Option<Version>) {
        let giving = Giving {
            node: self,
            written: Mutex::default(),
        };
        let releases = Releases::new(&giving, &self.owners, &*self.validity);
        let released = match releases.once_or_keep(hold).await {
            LeaseReturn::Released => Released::Released,
            LeaseReturn::Superseded => Released::Superseded,
            LeaseReturn::Pending => Released::Pending,
        };
        (released, lock(&giving.written).take())
    }

    /// [`Self::release`] whose answer is lost: the release is sent and may
    /// land, but the node learns nothing, so the hold waits in the pending
    /// set and its retry, if the write landed, conflicts with it and comes
    /// back superseded (ADR 0042, a release whose answer was lost). `false`
    /// (not landed, as far as the node knows) unless nothing was held.
    pub async fn release_answer_lost(&self, held: &Held) -> bool {
        let hold = {
            let mut s = lock(&self.shared);
            let Some(hold) = take(&mut s, &held.key) else {
                return true;
            };
            s.in_flight += 1;
            hold
        };
        let _ = self.owners.release_written(&hold).await;
        let mut s = lock(&self.shared);
        s.in_flight -= 1;
        s.pending.push(PendingEntry::Release(hold));
        false
    }

    /// A clean stop: every hold released, then the lease task makes the
    /// lease invalid here and writes it `released`, which frees whatever
    /// did not land. Waits for the lease task to end.
    pub async fn clean_stop(&self, env: &impl Env) {
        self.stop(env, None).await;
    }

    /// [`Self::clean_stop`], the lease saying that the stop of this process's instance
    /// was complete if `complete` names it.
    pub async fn stop(&self, env: &impl Env, complete: Option<&str>) {
        lock(&self.shared).complete = complete.map(str::to_owned);
        let held: Vec<Hold> = {
            let mut s = lock(&self.shared);
            let mut held = take_all(&mut s);
            held.extend(s.parked.take_all().into_iter().map(|(h, ())| h));
            held
        };
        for hold in held {
            self.sent_once(hold).await;
        }
        lock(&self.shared).stop = true;
        while !lock(&self.shared).stopped {
            env.sleep_ms(50).await;
        }
    }

    /// Another node the record at `key` names, if any (one read, a hint
    /// that grants nothing: `Owners::other_owner`). Every holder counts as
    /// live here; the server asks its membership view.
    pub async fn other_owner(&self, key: &str) -> Result<Option<String>, AcquireError> {
        self.owners.other_owner(key, |_, _| true).await
    }

    /// Whether a release of the hold of `key` at `generation` may still be
    /// retried in the background: in the pending set, or anything in
    /// flight (a pass takes the entries out while it tries them).
    pub fn release_pending(&self, key: &str, generation: u64) -> bool {
        let s = lock(&self.shared);
        s.in_flight > 0
            || s.pending.iter().any(|e| {
                matches!(e, PendingEntry::Release(hold) if hold.key == key && hold.generation == generation)
            })
    }

    /// Whether nothing waits for its outcome and no record is parked (a
    /// drain is drained only then).
    pub fn nothing_pending(&self) -> bool {
        let s = lock(&self.shared);
        s.pending.is_empty() && s.in_flight == 0 && s.parked.is_empty()
    }
}

/// What a release asks and tells of its node.
struct Giving<'a, B, C> {
    node: &'a LeaseNode<B, C>,
    /// The version of the one that landed.
    written: Mutex<Option<Version>>,
}

impl<B: Bucket, C: Clock + Copy> Releasing for Giving<'_, B, C> {
    fn identity_taken(&self) -> bool {
        self.node.lost()
    }

    fn attempt(&self) -> Duration {
        Duration::from_millis(self.node.setup.attempt_ms.min(1_000))
    }

    /// No node here has a gate that closes.
    async fn gate(&self, _hold: &Hold) {}

    fn landed(&self, _hold: &Hold, landed: Landed) {
        *lock(&self.written) = landed.version;
    }

    fn superseded(&self, _hold: &Hold) {}

    fn pending(&self, hold: Hold, _gave_up: bool) {
        let mut s = lock(&self.node.shared);
        s.pending.push(PendingEntry::Release(hold));
    }
}

impl<B: Bucket, C: Clock + Copy> LeaseTask<B, C> {
    /// The lease, until it is lost or a clean stop: renewed every third of
    /// the ttl (from the previous send), its outcome recorded in the
    /// validity (a lapse ends every hold into the pending releases), peers
    /// watched and fenced when due, pending entries tried again.
    pub async fn run(mut self, env: impl Env) {
        // The server's schedule (ADR 0020, amendment of 2026-11-27), with a
        // heartbeat period of a third of the ttl: a spacing after the last
        // acknowledged write, a failed renewal tried again soon.
        let renewals = Renewals::new(&self.setup.config, self.setup.config.ttl_ms() / 3);
        loop {
            let sent = self.clock.now_ms();
            if lock(&self.shared).stop {
                return self.stop().await;
            }
            let renewed = self.lease.renew().await;
            if matches!(renewed, Err(NodeLeaseError::Lost(_))) {
                self.leave_process();
                let mut s = lock(&self.shared);
                self.validity.invalidate();
                take_all(&mut s);
                let _ = s.parked.take_all();
                s.pending.clear();
                s.lost = true;
                s.stopped = true;
                return;
            }
            {
                let mut s = lock(&self.shared);
                let until = self.until();
                if self.validity.publish(until) && !self.setup.breaks.epoch_ignored {
                    let ended = take_all(&mut s);
                    s.pending
                        .extend(ended.into_iter().map(PendingEntry::Release));
                    let parked = s.parked.take_all();
                    if !self.setup.breaks.lapse_forgets_parked {
                        s.pending
                            .extend(parked.into_iter().map(|(h, ())| PendingEntry::Release(h)));
                    }
                }
            }
            self.fence_stale_peers(&env).await;
            self.retry_pending().await;
            let next = renewals.next_ms(
                self.lease.written_at_ms(),
                sent,
                self.clock.now_ms(),
                renewed.is_err(),
            );
            // Between two renewals: a peer whose lease and grace end is looked at then.
            loop {
                let now = self.clock.now_ms();
                let turn = |peer: &str| self.turn_ms(peer);
                let ripe = self.watch.next_ripe_in(self.clock.now(), turn);
                let ripe = ripe.map(|left| now.saturating_add(left));
                let wake = ripe.map_or(next, |at| at.max(now + 1).min(next));
                env.sleep_ms(wake.saturating_sub(now)).await;
                if self.clock.now_ms() >= next {
                    break;
                }
                self.fence_ripe_peers().await;
            }
        }
    }

    /// Until when the lease is valid, as the last write says.
    fn until(&self) -> Option<Until> {
        let mut until = self.lease.valid_until()?;
        if self.setup.breaks.wall_clock_alone {
            until.steady_ms = u64::MAX;
        }
        Some(until)
    }

    fn turn_ms(&self, peer: &str) -> u64 {
        fence_turn_ms(&self.setup.id, peer, self.watch.watched())
    }

    /// Fences the lease of `peer` that `instance` wrote at `written_at_ms`, on the fence's
    /// own read, unless this process did: whether it did now.
    async fn fence_unless_done(&mut self, peer: &str, instance: &str, written_at_ms: u64) -> bool {
        let now = self.clock.now_ms();
        let for_good = self.setup.breaks.remembers_for_good;
        if let Some((of, written, at)) = self.fenced.get(peer)
            && of == instance
            && *written == written_at_ms
            && (for_good || now.saturating_sub(*at) < UNRESOLVED_WAIT_MS)
        {
            return false;
        }
        let key = format!("{}{peer}", self.setup.nodes_prefix);
        let (bucket, config) = (&self.peers_bucket, &self.setup.config);
        let found = fence(bucket, &self.clock, config, &key, instance, written_at_ms).await;
        let any_end = self.setup.breaks.remembers_any_end && found == Fence::NotLive;
        if found == Fence::Fenced || any_end {
            // The broken rule kept what it had not fenced itself for good.
            let at = if any_end {
                u64::MAX
            } else {
                self.clock.now_ms()
            };
            let this = (instance.to_owned(), written_at_ms, at);
            self.fenced.insert(peer.to_owned(), this);
        }
        found == Fence::Fenced
    }

    /// The peers whose lease and grace ended since they were last read (the server's
    /// `fences_ripe`), each fenced on the fence's own read. The server fences on a task of
    /// its own. Here a slow fence holds the next renewal back, so leases run out more often
    /// than they would there.
    async fn fence_ripe_peers(&mut self) {
        let until = self.validity.get().until;
        self.watch.own_lease(until, self.clock.now());
        let turns: HashMap<String, u64> = {
            let peers = self.setup.peers.iter();
            peers.map(|p| (p.clone(), self.turn_ms(p))).collect()
        };
        let turn = |peer: &str| turns.get(peer).copied().unwrap_or(0);
        for (peer, instance, written_at_ms) in self.watch.take_ripe(self.clock.now(), turn) {
            let key = format!("{}{peer}", self.setup.nodes_prefix);
            let left = self.validity.left_ms();
            if left < self.setup.attempt_ms {
                continue;
            }
            let fenced = if self.setup.breaks.look_without_reading {
                let seen = NodeLeaseObject {
                    state: NodeState::Fenced,
                    instance: Some(instance),
                    written_at_ms,
                };
                let there = self.peers_bucket.get(&key).await.ok().flatten();
                match there {
                    Some((_, version)) => {
                        let body = seen.encode();
                        let written = self.peers_bucket.replace(&key, body, &version).await;
                        written.is_ok()
                    }
                    None => false,
                }
            } else {
                self.fence_unless_done(&peer, &instance, written_at_ms)
                    .await
            };
            if fenced {
                lock(&self.shared).fences += 1;
                FENCES.with(|f| f.set(f.get() + 1));
                LOOKS.with(|f| f.set(f.get() + 1));
            }
        }
    }

    /// Leaves the process's reads, if it joined them.
    fn leave_process(&mut self) {
        if let Some((p, token, _)) = self.in_process.take() {
            p.rounds.leave(token);
        }
    }

    async fn stop(mut self) {
        self.leave_process();
        {
            let mut s = lock(&self.shared);
            self.validity.invalidate();
            take_all(&mut s);
            let parked = s.parked.take_all();
            s.pending
                .extend(parked.into_iter().map(|(h, ())| PendingEntry::Release(h)));
        }
        self.retry_pending_while_stopping().await;
        let complete = lock(&self.shared).complete.take();
        if let Some(instance) = complete {
            // The words are the payload's ninth line: a payload of the server's shape.
            self.lease.set_payload(stopped_complete(PAYLOAD, &instance));
        }
        let _ = self.lease.release().await;
        lock(&self.shared).stopped = true;
    }

    async fn fence_stale_peers(&mut self, env: &impl Env) {
        let cfg = self.setup.config;
        let until = self.validity.get().until;
        self.watch.own_lease(until, self.clock.now());
        // Joined to its process's reads: what the process's reader read for
        // it since (which raised the process's newest reads already), each
        // judged by this node's own watch.
        if let Some((p, _, joined_ms)) = &self.in_process {
            let (p, joined_ms) = (Arc::clone(p), *joined_ms);
            let reads = std::mem::take(&mut lock(&self.shared).inbox);
            for (peer, seen, seen_at) in reads {
                self.judge(env, &peer, seen, seen_at).await;
            }
            // Quiet rounds (their task ended): read the peers alone, as
            // before joining.
            let period_ms = cfg.ttl_ms() / 3;
            let now = self.clock.now_ms();
            let since_joined = now.saturating_sub(joined_ms);
            let quiet = p
                .quiet_ms(now)
                .map_or(since_joined, |q| q.min(since_joined));
            if !p.rounds.rounds_stalled(Some(quiet), period_ms) {
                return;
            }
        }
        for peer in self.setup.peers.clone() {
            let key = format!("{}{peer}", self.setup.nodes_prefix);
            let read = self.peers_bucket.get(&key).await;
            let now = self.clock.now_ms();
            // As the server's heartbeat rounds do: every lease body read
            // raises the process's newest reads, and an absent one (or one
            // they cannot read) is a current answer.
            if matches!(read, Ok(None)) {
                self.owners.reads().gone_at(&peer, now, &cfg);
            }
            let seen = read
                .ok()
                .flatten()
                .and_then(|(body, _)| NodeLeaseObject::decode(&body));
            if let Some(o) = &seen {
                self.owners.reads().observe_at(&peer, o, Some(now), &cfg);
            }
            self.judge(env, &peer, seen, self.clock.now()).await;
        }
        lock(&self.shared).round_at = Some(self.clock.now_ms());
    }

    /// `peer`'s lease object as a read at `seen_at` found it (`None`:
    /// absent or unreadable), to this node's fence watch: fenced when due.
    async fn judge(
        &mut self,
        env: &impl Env,
        peer: &str,
        seen: Option<NodeLeaseObject>,
        seen_at: Now,
    ) {
        let key = format!("{}{peer}", self.setup.nodes_prefix);
        match seen.filter(|o| o.state == NodeState::Live) {
            Some(o) => {
                let Some(instance) = o.instance.clone() else {
                    return;
                };
                let due = self
                    .watch
                    .observe(peer, &instance, o.written_at_ms, seen_at);
                // Only with room left in this node's own lease for the
                // fence's read and write (the server's rule).
                let left = self.validity.left_ms();
                let room = left >= self.setup.attempt_ms;
                let fenced = due
                    && room
                    && if self.setup.breaks.unconditional_fence {
                        self.overwrite_fenced(env, &key, &o).await
                    } else {
                        self.fence_unless_done(peer, &instance, o.written_at_ms)
                            .await
                    };
                if fenced {
                    lock(&self.shared).fences += 1;
                    FENCES.with(|f| f.set(f.get() + 1));
                }
            }
            None => self.watch.forget(peer),
        }
    }

    /// The broken fence: after a pause, `seen` marked fenced over whatever
    /// the object is by then.
    async fn overwrite_fenced(&self, env: &impl Env, key: &str, seen: &NodeLeaseObject) -> bool {
        env.sleep_ms(self.setup.attempt_ms).await;
        let Ok(Some((_, now))) = self.peers_bucket.get(key).await else {
            return false;
        };
        let body = NodeLeaseObject {
            state: NodeState::Fenced,
            ..seen.clone()
        }
        .encode();
        self.peers_bucket.replace(key, body, &now).await.is_ok()
    }

    /// The resolver could not learn anything of `entry` now.
    fn hindered(&self, entry: &PendingEntry) {
        if let PendingEntry::Unresolved {
            key, generation, ..
        } = entry
            && let Some(wait) = lock(&self.shared)
                .waits
                .get_mut(&(key.clone(), *generation))
        {
            wait.hindered = self.clock.steady_ms();
        }
    }

    async fn retry_pending(&mut self) {
        let entries = {
            let mut s = lock(&self.shared);
            if s.pending.is_empty() {
                return;
            }
            let now = self.clock.now();
            if !self.validity.valid() {
                for wait in s.waits.values_mut() {
                    wait.hindered = now.steady_ms;
                }
                return;
            }
            // For the whole pass: the entries are out of the set while
            // they are tried.
            if !self.setup.breaks.pending_uncounted {
                s.in_flight += 1;
            }
            std::mem::take(&mut s.pending)
        };
        for entry in entries {
            if !self.validity.valid() {
                self.hindered(&entry);
                lock(&self.shared).pending.push(entry);
                continue;
            }
            if self.setup.breaks.resolver_never_tries
                && matches!(entry, PendingEntry::Unresolved { .. })
            {
                lock(&self.shared).pending.push(entry);
                continue;
            }
            // An unresolved acquire is resolved holding its actor's lock,
            // from the read to the release; an acquisition holding it now:
            // later.
            let key = entry.key().to_owned();
            let locked = matches!(entry, PendingEntry::Unresolved { .. });
            let tried = match &entry {
                PendingEntry::Unresolved { generation, .. } => Some(*generation),
                PendingEntry::Release(_) => None,
            };
            if locked && !lock(&self.shared).acquiring.insert(key.clone()) {
                self.hindered(&entry);
                lock(&self.shared).pending.push(entry);
                continue;
            }
            let shared = &self.shared;
            let held_here = !self.setup.breaks.resolve_while_held;
            let any_generation = self.setup.breaks.resolver_ignores_parked_generation;
            let began = self.clock.steady_ms();
            let retried = holds::retry(&self.owners, entry, |k, generation| {
                let s = lock(shared);
                let parked = if any_generation {
                    s.parked.contains(k)
                } else {
                    s.parked.holds_at(k, generation)
                };
                held_here && (s.holds.contains_key(k) || parked)
            })
            .await;
            match &retried {
                Retried::Waiting(PendingEntry::Unresolved {
                    key, generation, ..
                }) => {
                    let mut s = lock(&self.shared);
                    if let Some(wait) = s.waits.get_mut(&(key.clone(), *generation)) {
                        wait.outstayed |= began >= wait.due;
                    }
                }
                // Only a whole attempt without an answer: one that said so
                // sooner was answered.
                Retried::Pending(entry)
                    if self.clock.steady_ms() + 1 >= began + self.setup.attempt_ms =>
                {
                    self.hindered(entry);
                }
                _ => {}
            }
            let still = retried.still();
            // An unresolved acquire that ended: a hold parked at an
            // earlier generation is forgotten if the record no longer names
            // it (the server's `forget_parked_behind`).
            if let (None, Some(tried)) = (&still, tried) {
                let parked = lock(&self.shared).parked.generation(&key);
                if let Some(g) = parked.filter(|g| *g < tried)
                    && matches!(self.owners.still_names_this(&key, g).await, Ok(false))
                {
                    let _ = lock(&self.shared).parked.take_at(&key, g);
                }
            }
            let mut s = lock(&self.shared);
            if locked {
                s.acquiring.remove(&key);
            }
            if let Some(entry) = still {
                holds::add(&mut s.pending, entry);
            }
        }
        if !self.setup.breaks.pending_uncounted {
            lock(&self.shared).in_flight -= 1;
        }
    }

    /// A clean stop's last tries of the pending releases, without asking
    /// the validity (already invalidated): the `released` write that
    /// follows frees whatever does not land anyway.
    async fn retry_pending_while_stopping(&mut self) {
        let entries = std::mem::take(&mut lock(&self.shared).pending);
        for entry in entries {
            let _ = holds::retry(&self.owners, entry, |_, _| false).await;
        }
    }
}

thread_local! {
    /// Start checks that found a removal's mark still there after their
    /// bound (a simulation runs on one thread): what [`take_marks_stayed`]
    /// returns.
    static MARKS_STAYED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The start checks that gave up on a mark that stayed, in this
/// simulation so far, and a reset.
pub fn take_marks_stayed() -> u64 {
    MARKS_STAYED.with(|m| m.replace(0))
}

/// What a start check concluded.
enum Checked {
    /// Write the first lease over this version (`None`: create).
    Write(Option<Version>),
    /// A removal's mark stayed past the bound: this start stops.
    MarkStayed,
    /// A read found a fence naming this process's own instance: this
    /// start stops, and the instance never writes `live`.
    OwnEnded,
}

/// Whether `read` is a fence naming `own` (`None`: the rule before,
/// never). Only this process writes `released` under its instance, after
/// its start.
fn own_ended<E>(read: &Result<Option<(Vec<u8>, Version)>, E>, own: Option<&str>) -> bool {
    let Some(own) = own else {
        return false;
    };
    matches!(read, Ok(Some((body, _))) if NodeLeaseObject::decode(body)
        .is_some_and(|o| o.state == NodeState::Fenced && o.instance.as_deref() == Some(own)))
}

/// Whether a read found a removal's mark.
fn mark<E>(read: &Result<Option<(Vec<u8>, Version)>, E>) -> bool {
    matches!(read, Ok(Some((body, _))) if wasmkeep_cluster::node_lease::forgotten(body).is_some())
}

/// The server's rule for a mark found by the start check (ADR 0043, the
/// mark of `cluster forget`): nothing is judged; the key is read every
/// half period until it is absent, then the whole check runs again. A
/// mark still there four times ttl plus grace after it was first read
/// stops the start.
async fn wait_for_no_mark<B: Bucket>(
    bucket: &B,
    key: &str,
    cfg: &LeaseConfig,
    env: &impl Env,
) -> bool {
    let bound = (cfg.ttl_ms() + cfg.grace_ms()) * 4;
    let started = env.global_ms();
    loop {
        env.sleep_ms(cfg.ttl_ms() / 2).await;
        if matches!(bucket.get(key).await, Ok(None)) {
            return true;
        }
        if env.global_ms() - started >= bound {
            return false;
        }
    }
}

/// The start check (see [`LeaseNode::try_start`]): the version to
/// condition the first write on (`None` to create the object), a mark that
/// stayed, or a read showing the process's own instance (`own`) ended.
///
/// Simpler than the server's, whose reads in between it leaves out, and it knows nothing of
/// complete stops, which no simulation that uses it writes. What is about the wait itself
/// uses [`polled_check`].
async fn start_check<B: Bucket, C: Clock>(
    bucket: &B,
    clock: &C,
    key: &str,
    cfg: &LeaseConfig,
    env: &impl Env,
    breaks: &Breaks,
    own: Option<&str>,
) -> Checked {
    let over_mark = breaks.start_over_mark;
    let ttl_grace = cfg.ttl_ms() + cfg.grace_ms();
    let window = wasmkeep_cluster::node_lease::fence_window_ms(cfg);
    // The server's rule: a start that met a removal (a mark, or the
    // released lease it watched gone) watches the absent key the client's
    // request budget longer (here the simulated bucket's, the resolver's
    // wait).
    let mut met_removal = false;
    loop {
        let first = match bucket.get(key).await {
            Ok(first) => first,
            Err(_) => {
                env.sleep_ms(100).await;
                continue;
            }
        };
        if own_ended(&Ok::<_, ()>(first.clone()), own) {
            return Checked::OwnEnded;
        }
        if !over_mark && mark(&Ok::<_, ()>(first.clone())) {
            if !wait_for_no_mark(bucket, key, cfg, env).await {
                return Checked::MarkStayed;
            }
            met_removal = true;
            continue;
        }
        let wait = if met_removal && first.is_none() {
            wasmkeep_cluster::node_lease::after_removal_wait_ms(cfg, UNRESOLVED_WAIT_MS)
        } else {
            ttl_grace
        };
        let first_live = first
            .as_ref()
            .and_then(|(b, _)| NodeLeaseObject::decode(b))
            .filter(|o| o.state == NodeState::Live)
            .and_then(|o| o.instance);
        env.sleep_ms(wait).await;
        let second = bucket.get(key).await;
        if own_ended(&second, own) {
            return Checked::OwnEnded;
        }
        if !over_mark && mark(&second) {
            if !wait_for_no_mark(bucket, key, cfg, env).await {
                return Checked::MarkStayed;
            }
            met_removal = true;
            continue;
        }
        // The released or fenced lease first read, gone: removed.
        if matches!(&second, Ok(None))
            && first
                .as_ref()
                .and_then(|(b, _)| NodeLeaseObject::decode(b))
                .is_some_and(|o| matches!(o.state, NodeState::Released | NodeState::Fenced))
        {
            met_removal = true;
        }
        // An operator's created fence, read first and unchanged: the first
        // write lands no earlier than its `written_at` plus twice the skew
        // on this clock (ADR 0020, amendment on lease reads). One written
        // over no object meanwhile starts the check again from it: this
        // check reads twice, so it cannot tell what else was written in
        // between, as the server's polling does.
        if let Ok(Some((now, version))) = &second
            && first.as_ref().is_some_and(|(was, _)| was == now)
            && let Some(o) =
                NodeLeaseObject::decode(now).filter(wasmkeep_cluster::node_lease::created_fence)
        {
            let left = o
                .written_at_ms
                .saturating_add(window)
                .saturating_sub(clock.now_ms());
            if left == 0 {
                return Checked::Write(Some(version.clone()));
            }
            env.sleep_ms(left).await;
            if matches!(bucket.get(key).await, Ok(Some((again, _))) if &again == now) {
                return Checked::Write(Some(version.clone()));
            }
            continue;
        }
        match (first, second) {
            (None, Ok(None)) => return Checked::Write(None),
            (Some((was, _)), Ok(Some((now, version)))) if now == was => {
                return Checked::Write(Some(version));
            }
            // A fence or a release over the process first read: it lapsed
            // once its kept written_at is ttl plus grace old.
            (Some(_), Ok(Some((now, version)))) => {
                if let Some(o) = NodeLeaseObject::decode(&now)
                    && o.state != NodeState::Live
                    && first_live.is_some()
                    && o.instance == first_live
                {
                    let stale = o.written_at_ms.saturating_add(ttl_grace);
                    let left = stale.saturating_sub(clock.now_ms());
                    env.sleep_ms(left).await;
                    if matches!(bucket.get(key).await, Ok(Some((again, _))) if again == now) {
                        return Checked::Write(Some(version));
                    }
                }
            }
            _ => {}
        }
    }
}

/// [`start_check`] as the server's `check_identity_once` does it, run again until it says
/// something ([`LeaseNode::try_start_after`]): reads every half renewal period, the wait on
/// a clock that only goes forward (`Env::global_ms`), dates on the node's own.
#[allow(clippy::too_many_arguments)]
async fn polled_check<B: Bucket, C: Clock>(
    bucket: &B,
    clock: &C,
    key: &str,
    cfg: &LeaseConfig,
    env: &impl Env,
    breaks: &Breaks,
    own: Option<&str>,
    opening: Opening,
) -> Checked {
    let over_mark = breaks.start_over_mark;
    let ttl_grace = cfg.ttl_ms() + cfg.grace_ms();
    let window = wasmkeep_cluster::node_lease::fence_window_ms(cfg);
    let period = cfg.ttl_ms() / 3;
    // A moment on the node's clock, on the one the wait runs on (now, if passed).
    let at_ms = |ms: u64| env.global_ms() + ms.saturating_sub(clock.now_ms());
    // When a process that ended after its last live write at `written` lapsed for sure.
    let lapsed_at = |written: u64| at_ms(written.saturating_add(ttl_grace));
    // Over the lease of a complete stop, its successor waits for its date alone.
    let follows_at_once = |body: &[u8]| {
        let from = if breaks.word_of_any_instance {
            let o = NodeLeaseObject::decode(body)?;
            let said = String::from_utf8_lossy(body).contains("complete=");
            (o.state == NodeState::Released && said)
                .then(|| o.written_at_ms.saturating_add(window))?
        } else {
            wasmkeep_cluster::node_lease::follows_at_once_from_ms(body, cfg)?
        };
        Some(if breaks.follow_whatever_the_date {
            env.global_ms()
        } else {
            at_ms(from)
        })
    };
    let ended = |o: &NodeLeaseObject| matches!(o.state, NodeState::Released | NodeState::Fenced);
    // The server's rule: a start that met a removal (a mark, or the
    // released lease it watched gone) watches the absent key the client's
    // request budget longer (here the simulated bucket's, the resolver's
    // wait).
    let mut met_removal = false;
    let mut opening = Some(opening);
    'again: loop {
        let opening = opening.take().unwrap_or_default();
        let asked = env.global_ms();
        env.sleep_ms(opening.question_ms).await;
        let mut last = match bucket.get(key).await {
            Ok(first) => first,
            Err(_) => {
                env.sleep_ms(100).await;
                continue;
            }
        };
        env.sleep_ms(opening.answer_ms).await;
        let began = if breaks.wait_from_the_question {
            asked
        } else {
            env.global_ms()
        };
        env.sleep_ms(opening.compile_ms).await;
        if own_ended(&Ok::<_, ()>(last.clone()), own) {
            return Checked::OwnEnded;
        }
        if !over_mark && mark(&Ok::<_, ()>(last.clone())) {
            if !wait_for_no_mark(bucket, key, cfg, env).await {
                return Checked::MarkStayed;
            }
            met_removal = true;
            continue;
        }
        let mut deadline = began + ttl_grace;
        if met_removal && last.is_none() {
            deadline = began
                + wasmkeep_cluster::node_lease::after_removal_wait_ms(cfg, UNRESOLVED_WAIT_MS);
        }
        // The process the first read names, if live.
        let mut first_instance = None;
        if let Some((body, _)) = &last
            && let Some(o) = NodeLeaseObject::decode(body)
        {
            if o.state == NodeState::Live {
                first_instance = o.instance;
            } else if wasmkeep_cluster::node_lease::created_fence(&o) {
                deadline = deadline.max(at_ms(o.written_at_ms.saturating_add(window)));
            } else {
                deadline = follows_at_once(body).unwrap_or_else(|| lapsed_at(o.written_at_ms));
            }
        }
        loop {
            let left = deadline.saturating_sub(env.global_ms());
            env.sleep_ms(left.min(period / 2)).await;
            let now = loop {
                match bucket.get(key).await {
                    Ok(now) => break now,
                    Err(_) => env.sleep_ms(100).await,
                }
            };
            if own_ended(&Ok::<_, ()>(now.clone()), own) {
                return Checked::OwnEnded;
            }
            if !over_mark && mark(&Ok::<_, ()>(now.clone())) {
                if !wait_for_no_mark(bucket, key, cfg, env).await {
                    return Checked::MarkStayed;
                }
                met_removal = true;
                continue 'again;
            }
            // The released or fenced lease last read, gone: removed.
            let was = last
                .as_ref()
                .and_then(|(body, _)| NodeLeaseObject::decode(body));
            if now.is_none() && was.as_ref().is_some_and(ended) {
                met_removal = true;
                continue 'again;
            }
            if now.as_ref().map(|(body, _)| body) != last.as_ref().map(|(body, _)| body) {
                // A fence or a release over the process first read, or an operator's fence
                // over no object. Anything else is another process: the server's start
                // stops, and its supervisor starts it again.
                let Some((body, end)) = now
                    .as_ref()
                    .and_then(|(body, _)| Some((body, NodeLeaseObject::decode(body)?)))
                    .filter(|(_, o)| {
                        ended(o)
                            && ((first_instance.is_some() && o.instance == first_instance)
                                || (last.is_none() && o.instance.is_none()))
                    })
                else {
                    continue 'again;
                };
                let own_wait =
                    follows_at_once(body).unwrap_or_else(|| lapsed_at(end.written_at_ms));
                if breaks.end_only_shortens {
                    deadline = deadline.min(own_wait);
                } else {
                    let own_wait = own_wait.min(env.global_ms() + ttl_grace);
                    deadline = if end.instance.is_none() {
                        deadline.max(own_wait)
                    } else {
                        own_wait
                    };
                }
                if end.instance.is_none() {
                    deadline = deadline.max(at_ms(end.written_at_ms.saturating_add(window)));
                }
                first_instance = None;
            }
            last = now;
            if env.global_ms() < deadline {
                continue;
            }
            // Over a created fence, on the clock that dates the first write.
            let from = last
                .as_ref()
                .and_then(|(body, _)| NodeLeaseObject::decode(body))
                .filter(wasmkeep_cluster::node_lease::created_fence)
                .map_or(0, |o| o.written_at_ms.saturating_add(window));
            if clock.now_ms() < from {
                deadline = at_ms(from);
                continue;
            }
            return Checked::Write(last.map(|(_, version)| version));
        }
    }
}

/// The heartbeat and ownership reads can finish in either order. Reporting
/// a crossing must never allow the late live read to undo a fence.
#[test]
fn a_live_read_and_its_fence_in_either_order() {
    use wasmkeep_cluster::node_lease::BehindReason;
    let config = LeaseConfig::default_safe();
    let live = NodeLeaseObject {
        instance: Some("i".into()),
        written_at_ms: 1_000,
        state: NodeState::Live,
    };
    let fence = NodeLeaseObject {
        state: NodeState::Fenced,
        ..live.clone()
    };
    for fence_first in [false, true] {
        let reported = Arc::new(Mutex::new(Vec::new()));
        let seen = reported.clone();
        let reads = NewestReads::new().with_report(move |event| {
            if let ReadEvent::Behind { reason, .. } = event {
                seen.lock().unwrap_or_else(|p| p.into_inner()).push(*reason);
            }
        });
        if fence_first {
            reads.observe("b", &fence, &config);
        }
        assert_eq!(reads.behind("b", &live, 10, &config), fence_first);
        reads.observe("b", &fence, &config);
        assert!(!reads.behind("b", &fence, 11, &config));
        assert_eq!(reads.newest("b").as_ref(), Some(&fence));
        let expected = fence_first.then_some(BehindReason::FenceCrossing);
        assert_eq!(
            *reported.lock().unwrap_or_else(|p| p.into_inner()),
            expected.into_iter().collect::<Vec<_>>()
        );
    }
}
