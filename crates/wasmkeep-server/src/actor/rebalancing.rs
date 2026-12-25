//! Spread actors return home after a node rejoins ([ADR 0040, section
//! 14](../../../../docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md)).
//!
//! Once per heartbeat period, and again each time one of its moves ends,
//! the pass asks [`wasmkeep_cluster::rebalance::decide`] which spread actors
//! this node holds away from their home may move now, and moves them with
//! the owner's side of a move (ADR 0017), started from memory: no move key
//! is written or read. At most two at once, at most 500 sockets closed a
//! period, per app on this node; paused while a node drains, a live node is
//! not `serving`, a node of the app stopped or went quiet less than the
//! away bound ago, or two minor versions run.
//!
//! While a move (this pass's, an operator's) or a drain's hand-over closes
//! an actor's sockets, the actor is marked closing ([`State::mark_closing`]):
//! an upgrade for it here is answered `503` with `Retry-After: 1`, so a
//! client that reconnects at once (relayed back by a node that still names
//! this one) does not reopen a socket the move must wait for. A move that
//! does not finish for a cause of this node's backs that actor off (10 s,
//! doubling); one the target refused or did not answer backs the target
//! off, for moves and for cold sockets alike.
//!
//! With `--rebalance-by-load` ([ADR
//! 0057](../../../../docs/adr/0057-moving-running-actors-by-load.md)), the
//! same pass also asks [`wasmkeep_cluster::rebalance::by_load::decide`]
//! whether this node has stayed above the app's fill long enough to give
//! ordinary actors away, and starts at most one such move a pass, one per
//! 3 s at most, sharing the two moves in flight and the socket budget with
//! the moves home, which go first. A move by load is the same owner's move,
//! keyed `rebalance/load/<address>`.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use super::moving::{Awaiting, MoveEnd};
use super::*;
use wasmkeep_cluster::rebalance;
use wasmkeep_cluster::rebalance::by_load;

/// The first backoff, of an actor or a target; it doubles on each failure
/// in a row, up to [`BACKOFF_MAX`].
const BACKOFF_MIN: Duration = Duration::from_secs(10);
const BACKOFF_MAX: Duration = Duration::from_secs(160);

/// A run of failures: when the next try may come, and the next wait.
#[derive(Clone, Copy, Debug)]
struct Backoff {
    until: tokio::time::Instant,
    next: Duration,
}

impl Backoff {
    /// One more failure, from `before` (none: the first).
    fn after(before: Option<Self>, first: Duration) -> Self {
        let wait = before.map_or(first, |b| b.next);
        Self {
            until: tokio::time::Instant::now() + wait,
            next: wait.saturating_mul(2).min(BACKOFF_MAX.max(first)),
        }
    }

    fn active(&self) -> bool {
        self.until > tokio::time::Instant::now()
    }
}

/// The answer of a cold take shared by the upgrades that wait for it,
/// once the take ends: the owner to relay to, or `None` to wake the actor
/// where it landed.
type Cold = tokio::sync::watch::Receiver<Option<Option<String>>>;

/// Cold takes under way, one per actor, each removed by its own task.
type ColdTakes = Arc<Mutex<HashMap<ActorAddress, Cold>>>;

/// Removes a cold take's entry when its task ends, however it ends: only
/// that take's own, never one started after it.
struct ColdEnd {
    cold: ColdTakes,
    address: ActorAddress,
    mine: Cold,
}

impl Drop for ColdEnd {
    fn drop(&mut self) {
        let mut cold = lock(&self.cold);
        if cold
            .get(&self.address)
            .is_some_and(|c| c.same_channel(&self.mine))
        {
            cold.remove(&self.address);
        }
    }
}

/// The answer of a cold take, once it ends; `None` (wake it here) if its
/// task ended without one.
async fn answer_of(mut cold: Cold) -> Option<String> {
    cold.wait_for(Option::is_some)
        .await
        .map_or(None, |answer| answer.clone().flatten())
}

/// This node's rebalance state, shared by the pass, the take path and the
/// WebSocket upgrade.
pub(super) struct State {
    /// Actors this node acquired through a take call while not their home
    /// in its own view, and when.
    taken: Mutex<HashMap<ActorAddress, tokio::time::Instant>>,
    /// Actors a take call is under way for here, each with the number of
    /// marks held on it ([`State::mark_taking`]).
    taking: Marks,
    /// The passes that found a spread actor held here (test hooks).
    #[cfg(feature = "test-hooks")]
    passes_holding: AtomicU64,
    /// Moves that started waiting for their target, and that saw it back,
    /// after closing sockets (test hooks).
    #[cfg(feature = "test-hooks")]
    target_waits: AtomicU64,
    #[cfg(feature = "test-hooks")]
    targets_back: AtomicU64,
    /// Take calls received here wait while this holds `true`; how many
    /// reached that wait, and how many upgrades awaited a cold take another
    /// upgrade started (test hooks).
    #[cfg(feature = "test-hooks")]
    takes_held: tokio::sync::watch::Sender<bool>,
    /// Move and hand-over jobs wait, once they claimed their attempt, while
    /// this holds `true` (test hooks).
    #[cfg(feature = "test-hooks")]
    move_jobs_held: tokio::sync::watch::Sender<bool>,
    #[cfg(feature = "test-hooks")]
    pub(super) hand_overs: super::drain::Hooks,
    #[cfg(feature = "test-hooks")]
    takes_waiting: AtomicU64,
    /// Sockets about to be registered with their actor wait while this
    /// holds `true`; how many reached that wait (test hooks).
    #[cfg(feature = "test-hooks")]
    opens_held: tokio::sync::watch::Sender<bool>,
    #[cfg(feature = "test-hooks")]
    opens_waiting: AtomicU64,
    /// Delete requests found pending, for an actor this node does not hold,
    /// wait while this holds `true`; how many reached that wait (test hooks).
    #[cfg(feature = "test-hooks")]
    deletes_held: tokio::sync::watch::Sender<bool>,
    #[cfg(feature = "test-hooks")]
    deletes_waiting: AtomicU64,
    /// Take calls received here answered `503`, which their sender sends
    /// again (test hooks).
    #[cfg(feature = "test-hooks")]
    takes_refused: AtomicU64,
    #[cfg(feature = "test-hooks")]
    cold_joins: AtomicU64,
    /// The held spread actors away from their home as of the last pass;
    /// `u64::MAX` before the first.
    misplaced: AtomicU64,
    pass: Mutex<Pass>,
    /// The move jobs' attempt tokens, by a key of their own (never an
    /// operator's request key).
    active: super::moving::Active,
    /// Actors whose sockets a move or a drain's hand-over is closing, each
    /// with the number of marks held on it.
    closing: Marks,
    /// Targets a move or a cold take failed on, each with the instance
    /// (its heartbeat's) that failed.
    targets: Mutex<HashMap<String, (Backoff, Option<String>)>>,
    /// Cold takes under way, one per actor.
    cold: ColdTakes,
    /// The origin of the clock moves by load read (ADR 0057, section 2).
    epoch: tokio::time::Instant,
    /// For how long this node has been above, in seconds, as of the last
    /// pass; `u64::MAX` when it is not or cannot tell (`above=-`).
    above: AtomicU64,
    /// Moves by load started here (test hooks).
    #[cfg(feature = "test-hooks")]
    load_starts: AtomicU64,
    /// While `true`, no period refills the socket budget: one period, as
    /// long as a test needs (test hooks).
    #[cfg(feature = "test-hooks")]
    refills_held: std::sync::atomic::AtomicBool,
    /// How many residents the last pass counted as leaving (test hooks).
    #[cfg(feature = "test-hooks")]
    load_leaving: AtomicU64,
}

impl Default for State {
    fn default() -> Self {
        Self {
            taken: Mutex::default(),
            taking: Marks::default(),
            #[cfg(feature = "test-hooks")]
            passes_holding: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            target_waits: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            targets_back: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            takes_held: tokio::sync::watch::channel(false).0,
            #[cfg(feature = "test-hooks")]
            move_jobs_held: tokio::sync::watch::channel(false).0,
            #[cfg(feature = "test-hooks")]
            hand_overs: super::drain::Hooks::default(),
            #[cfg(feature = "test-hooks")]
            takes_waiting: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            opens_held: tokio::sync::watch::channel(false).0,
            #[cfg(feature = "test-hooks")]
            opens_waiting: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            deletes_held: tokio::sync::watch::channel(false).0,
            #[cfg(feature = "test-hooks")]
            deletes_waiting: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            takes_refused: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            cold_joins: AtomicU64::new(0),
            misplaced: AtomicU64::new(u64::MAX),
            pass: Mutex::new(Pass {
                in_flight: HashSet::new(),
                sockets_left: rebalance::SOCKETS_PER_PERIOD,
                sockets_reserved: 0,
                backoff: HashMap::new(),
                paused: None,
                load_in_flight: HashSet::new(),
                load_given: HashMap::new(),
                trigger: by_load::Trigger::default(),
                load_started: None,
                load_k: wasmkeep_cluster::placement::Budget::default(),
                load_paused: None,
            }),
            active: Arc::default(),
            closing: Marks::default(),
            targets: Mutex::default(),
            cold: Arc::default(),
            epoch: tokio::time::Instant::now(),
            above: AtomicU64::new(u64::MAX),
            #[cfg(feature = "test-hooks")]
            load_starts: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            refills_held: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-hooks")]
            load_leaving: AtomicU64::new(0),
        }
    }
}

#[cfg(feature = "test-hooks")]
impl ActorService {
    /// Tests: how many of this node's residents its last pass of moves by
    /// load counted as leaving.
    pub fn load_moves_leaving_for_tests(&self) -> u64 {
        self.inner.rebalance.load_leaving.load(Ordering::Relaxed)
    }

    /// Tests: `class/name` kept resident here in the mailbox it has, as
    /// events that never stop would.
    pub fn pin_for_tests(
        &self,
        class: &str,
        name: &str,
    ) -> Option<(wasmkeep_runtime::ResidentPin, u64)> {
        let address = ActorAddress::new(&self.inner.tenant, class, name).ok()?;
        let pin = self.inner.mailboxes.pin(&address)?;
        Some((pin, self.inner.mailboxes.resident_since(&address)?))
    }
}

/// Actors marked, each with the number of marks held on it.
type Marks = Arc<Mutex<HashMap<ActorAddress, usize>>>;

/// A held mark on an actor, counted in `marks` until dropped: a closing
/// mark ([`State::mark_closing`]) or a taking one ([`State::mark_taking`]).
/// It owns its share of the marks, so a job can carry it.
pub(super) struct Mark {
    marks: Marks,
    address: ActorAddress,
}

impl Mark {
    fn new(marks: &Marks, address: &ActorAddress) -> Self {
        *lock(marks).entry(address.clone()).or_insert(0) += 1;
        Self {
            marks: Arc::clone(marks),
            address: address.clone(),
        }
    }
}

impl Drop for Mark {
    fn drop(&mut self) {
        let mut marks = lock(&self.marks);
        if let Some(n) = marks.get_mut(&self.address) {
            *n -= 1;
            if *n == 0 {
                marks.remove(&self.address);
            }
        }
    }
}

struct Pass {
    in_flight: HashSet<ActorAddress>,
    /// The period's socket budget, less what moves closed and what moves
    /// under way reserved.
    sockets_left: i64,
    /// What the moves under way reserved of it, settled at their end
    /// ([`Pass::settle_sockets`]).
    sockets_reserved: i64,
    /// Actors a move of did not finish for a cause of this node's.
    backoff: HashMap<ActorAddress, Backoff>,
    /// The last pause logged.
    paused: Option<rebalance::Pause>,
    /// Moves by load under way (also in `in_flight`, whose two slots they
    /// share with the moves home).
    load_in_flight: HashSet<ActorAddress>,
    /// Actors a move by load released, each with when its mailbox was
    /// registered: counted among this node's residents until that mailbox
    /// closes ([`Pass::leaving`]).
    load_given: HashMap<ActorAddress, u64>,
    /// The time above (ADR 0057, section 2), kept in memory.
    trigger: by_load::Trigger,
    /// When the last move by load started.
    load_started: Option<tokio::time::Instant>,
    /// Moves by load started toward each peer since its heartbeat was
    /// first seen (`k`).
    load_k: wasmkeep_cluster::placement::Budget,
    /// The last pause of moves by load logged.
    load_paused: Option<by_load::Pause>,
}

impl Pass {
    /// A move by load of `address` ended, its mailbox registered `since` when
    /// it started: unless the actor is still `held` here, it was released
    /// (whether the take then succeeded, failed, or the release is still
    /// pending) and leaves once that mailbox closes.
    fn given(&mut self, address: &ActorAddress, since: Option<u64>, held: bool) {
        if let (Some(since), false) = (since, held) {
            self.load_given.insert(address.clone(), since);
        }
    }

    /// How many of this node's `residents` it is giving away by load: those
    /// whose move is under way, those released whose mailbox has not closed
    /// yet, and what is out of the mailboxes (`registered` of them) with its
    /// state still closing. A released actor counts no more once this node
    /// holds it again (its take failed and an event claimed it here), or
    /// once another mailbox took its place (`since`).
    fn leaving(
        &mut self,
        residents: u64,
        registered: usize,
        since: impl Fn(&ActorAddress) -> Option<u64>,
        held: impl Fn(&ActorAddress) -> bool,
    ) -> u64 {
        self.load_given
            .retain(|a, before| since(a) == Some(*before) && !held(a));
        let under_way = self
            .load_in_flight
            .iter()
            .filter(|a| !self.load_given.contains_key(a) && since(a).is_some())
            .count();
        let n = |v: usize| u64::try_from(v).unwrap_or(u64::MAX);
        residents
            .saturating_sub(n(registered))
            .saturating_add(n(under_way))
            .saturating_add(n(self.load_given.len()))
    }

    /// A move starts, expected to close `n` sockets: reserved until it
    /// ends.
    fn reserve_sockets(&mut self, n: i64) {
        self.sockets_left = self.sockets_left.saturating_sub(n);
        self.sockets_reserved = self.sockets_reserved.saturating_add(n);
    }

    /// A move that reserved `reserved` ended having closed `closed`: what
    /// it closed is charged, not what it was expected to.
    fn settle_sockets(&mut self, reserved: i64, closed: i64) {
        self.sockets_reserved = self.sockets_reserved.saturating_sub(reserved);
        self.sockets_left = self
            .sockets_left
            .saturating_add(reserved)
            .saturating_sub(closed);
    }

    /// The period's refill. The cap bounds what was not reserved: a
    /// reservation refunded after the refill must not raise the budget
    /// above it (a deficit carries over, as before).
    fn refill_sockets(&mut self) {
        let unreserved = rebalance::Budget {
            in_flight: 0,
            sockets_left: self.sockets_left.saturating_add(self.sockets_reserved),
        }
        .refilled(rebalance::SOCKETS_PER_PERIOD)
        .sockets_left;
        self.sockets_left = unreserved.saturating_sub(self.sockets_reserved);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl State {
    fn pass(&self) -> std::sync::MutexGuard<'_, Pass> {
        lock(&self.pass)
    }

    /// This node acquired `address` through a take call now, while not
    /// its home in its own view.
    pub(super) fn taken(&self, address: &ActorAddress) {
        lock(&self.taken).insert(address.clone(), tokio::time::Instant::now());
    }

    /// The load key `above` (ADR 0057, section 10): for how long this node
    /// has been above, in seconds, `None` for `-`.
    pub(super) fn above(&self) -> Option<u64> {
        let n = self.above.load(Ordering::Relaxed);
        (n != u64::MAX).then_some(n)
    }

    /// Moves by load this node started so far.
    #[cfg(feature = "test-hooks")]
    pub(super) fn load_starts(&self) -> u64 {
        self.load_starts.load(Ordering::Relaxed)
    }

    /// The load key `misplaced` (ADR 0040, section 14): unknown until
    /// the first pass.
    pub(super) fn misplaced(&self) -> Option<u64> {
        let n = self.misplaced.load(Ordering::Relaxed);
        (n != u64::MAX).then_some(n)
    }

    /// Whether a move or a drain's hand-over is closing `address`'s
    /// sockets now.
    pub(super) fn closing(&self, address: &ActorAddress) -> bool {
        lock(&self.closing).contains_key(address)
    }

    /// Runs `open` (a socket's registration) unless `address` is marked
    /// closing, under the mark's lock: a mark taken after it sees the
    /// socket registered, so the move closes it.
    pub(super) fn open_unless_closing<T>(
        &self,
        address: &ActorAddress,
        open: impl FnOnce() -> Result<T, crate::websocket::OpenError>,
    ) -> Result<T, crate::websocket::OpenError> {
        let closing = lock(&self.closing);
        if closing.contains_key(address) {
            return Err(crate::websocket::OpenError::Moving);
        }
        open()
    }

    /// Marks `address` closing until the mark is dropped: a move's or a
    /// drain's hand-over, from before it closes the sockets until its
    /// release (a parked room's move: until its take), an early return or
    /// a cancelled future included. Marks nest.
    pub(super) fn mark_closing(&self, address: &ActorAddress) -> Mark {
        Mark::new(&self.closing, address)
    }

    /// Marks a take call for `address` under way until the mark is
    /// dropped: taken before the take job is submitted, carried by the
    /// job, and dropped once the job has recorded the take
    /// ([`Self::taken`]), or with the job if it never runs. The job holds
    /// the actor from its acquisition, before the take is recorded, and a
    /// pass in between must not move the actor at once (ADR 0040, section
    /// 14, rule 7). Marks nest.
    pub(super) fn mark_taking(&self, address: &ActorAddress) -> Mark {
        Mark::new(&self.taking, address)
    }

    /// When this node recorded a take of `address`, if it counts still.
    #[cfg(feature = "test-hooks")]
    pub(super) fn taken_ago(&self, address: &ActorAddress) -> Option<Duration> {
        lock(&self.taken).get(address).map(|at| at.elapsed())
    }

    /// The passes so far that found a spread actor held here.
    #[cfg(feature = "test-hooks")]
    pub(super) fn passes_holding(&self) -> u64 {
        self.passes_holding.load(Ordering::Relaxed)
    }

    /// A move started waiting for its target after closing sockets.
    #[cfg(feature = "test-hooks")]
    pub(super) fn note_target_wait(&self) {
        self.target_waits.fetch_add(1, Ordering::Relaxed);
    }

    /// A move waiting for its target saw it back.
    #[cfg(feature = "test-hooks")]
    pub(super) fn note_target_back(&self) {
        self.targets_back.fetch_add(1, Ordering::Relaxed);
    }

    /// The moves' waits for their target so far, and how many saw it back.
    #[cfg(feature = "test-hooks")]
    pub(super) fn target_waits(&self) -> (u64, u64) {
        (
            self.target_waits.load(Ordering::Relaxed),
            self.targets_back.load(Ordering::Relaxed),
        )
    }

    /// Take calls received from now on wait while `held` (released at
    /// once when it turns `false`).
    #[cfg(feature = "test-hooks")]
    pub(super) fn hold_takes(&self, held: bool) {
        self.takes_held.send_replace(held);
    }

    /// A take call received here answered `503`.
    #[cfg(feature = "test-hooks")]
    pub(super) fn note_take_refused(&self) {
        self.takes_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Take calls received here answered `503`.
    #[cfg(feature = "test-hooks")]
    pub(super) fn takes_refused(&self) -> u64 {
        self.takes_refused.load(Ordering::Relaxed)
    }

    /// A take call received here: counted if takes are held.
    #[cfg(feature = "test-hooks")]
    pub(super) fn note_take_call(&self) {
        if *self.takes_held.borrow() {
            self.takes_waiting.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A take here (a take call's, or this node's own as a move's
    /// target): waits while takes are held.
    #[cfg(feature = "test-hooks")]
    pub(super) async fn take_gate(&self) {
        let mut held = self.takes_held.subscribe();
        let _ = held.wait_for(|h| !*h).await;
    }

    /// The take calls received while takes were held, so far.
    #[cfg(feature = "test-hooks")]
    pub(super) fn takes_waiting(&self) -> u64 {
        self.takes_waiting.load(Ordering::Relaxed)
    }

    /// Sockets about to be registered wait from now on while `held`
    /// (released at once when it turns `false`).
    #[cfg(feature = "test-hooks")]
    pub(super) fn hold_opens(&self, held: bool) {
        self.opens_held.send_replace(held);
    }

    /// A socket about to be registered: waits while they are held.
    #[cfg(feature = "test-hooks")]
    pub(super) async fn open_gate(&self) {
        let mut held = self.opens_held.subscribe();
        if *held.borrow() {
            self.opens_waiting.fetch_add(1, Ordering::Relaxed);
        }
        let _ = held.wait_for(|h| !*h).await;
    }

    /// The sockets that waited to be registered, so far.
    #[cfg(feature = "test-hooks")]
    pub(super) fn opens_waiting(&self) -> u64 {
        self.opens_waiting.load(Ordering::Relaxed)
    }

    /// Delete requests found pending wait from now on while `held` (let go
    /// at once when it turns `false`).
    #[cfg(feature = "test-hooks")]
    pub(super) fn hold_deletes(&self, held: bool) {
        self.deletes_held.send_replace(held);
    }

    /// A delete request found pending: waits while they are held.
    #[cfg(feature = "test-hooks")]
    pub(super) async fn delete_gate(&self) {
        let mut held = self.deletes_held.subscribe();
        if *held.borrow() {
            self.deletes_waiting.fetch_add(1, Ordering::Relaxed);
        }
        let _ = held.wait_for(|h| !*h).await;
    }

    /// The delete requests that waited while they were held, so far.
    #[cfg(feature = "test-hooks")]
    pub(super) fn deletes_waiting(&self) -> u64 {
        self.deletes_waiting.load(Ordering::Relaxed)
    }

    /// The upgrades that started waiting for a cold take another one
    /// started, so far.
    #[cfg(feature = "test-hooks")]
    pub(super) fn cold_joins(&self) -> u64 {
        self.cold_joins.load(Ordering::Relaxed)
    }

    /// Move and hand-over jobs, once they claimed their attempt, wait from
    /// now on while `held`, as a slow flush or release would.
    #[cfg(feature = "test-hooks")]
    pub(super) fn hold_move_jobs(&self, held: bool) {
        self.move_jobs_held.send_replace(held);
    }

    /// What a move job's claim waits on ([`super::moving::Claim`]).
    #[cfg(feature = "test-hooks")]
    pub(super) fn move_jobs_held(&self) -> tokio::sync::watch::Receiver<bool> {
        self.move_jobs_held.subscribe()
    }

    /// The claim of a drain's hand-over attempt, held as a move job's is.
    #[cfg(feature = "test-hooks")]
    pub(super) fn hand_over_claim(&self) -> Arc<super::moving::Claim> {
        let claim = Arc::new(super::moving::Claim::held_by(self.move_jobs_held()));
        self.hand_overs.note(&claim);
        claim
    }

    /// The socket budget is refilled no more while `held`.
    #[cfg(feature = "test-hooks")]
    pub(super) fn hold_refills(&self, held: bool) {
        self.refills_held.store(held, Ordering::Relaxed);
    }

    /// What is left of the period's socket budget.
    #[cfg(feature = "test-hooks")]
    pub(super) fn sockets_left(&self) -> i64 {
        self.pass().sockets_left
    }

    /// Whether moves by load leave out `peer` as a target (ADR 0057,
    /// section 3): suspected, backed off after a failed move or cold take,
    /// or in placement's backoff after a failed forward (`placing`). It
    /// takes it out as a target, and pauses nothing.
    fn load_target_failed(&self, peer: &crate::cluster::RebalancePeer, placing: &[String]) -> bool {
        peer.suspected
            || self.target_backed_off(&peer.node, peer.instance.as_deref())
            || placing.contains(&peer.node)
    }

    /// Forgets what this node kept of peers no longer there (`live` says
    /// which are): the moves by load counted toward each (a node coming
    /// back has a new heartbeat, whose count starts at 0), and target
    /// backoffs ended more than the longest wait ago (`horizon` the
    /// first), as actor backoffs are. An active backoff stays.
    fn forget_departed(&self, live: impl Fn(&str) -> bool, horizon: Duration) {
        self.pass().load_k.retain(&live);
        let longest = BACKOFF_MAX.max(horizon);
        let now = tokio::time::Instant::now();
        lock(&self.targets).retain(|node, (b, _)| live(node) || b.until + longest > now);
    }

    /// Whether `target`, whose heartbeat now names `instance`, is backed
    /// off after a failed move or cold take. A backoff concerns the
    /// instance that failed: it ends when the node's heartbeat shows
    /// another one (ADR 0040, section 14, amendment of 2026-12-05).
    pub(super) fn target_backed_off(&self, target: &str, instance: Option<&str>) -> bool {
        lock(&self.targets)
            .get(target)
            .is_some_and(|(b, failed)| b.active() && failed.as_deref() == instance)
    }

    /// A move or a cold take to `target`, its heartbeat naming `instance`,
    /// failed: it is left out for `first` (the heartbeat horizon), doubling
    /// on each failure in a row of that instance.
    pub(super) fn target_failed(&self, target: &str, instance: Option<String>, first: Duration) {
        let mut targets = lock(&self.targets);
        let before = targets
            .get(target)
            .filter(|(_, failed)| *failed == instance)
            .map(|(b, _)| *b);
        targets.insert(target.to_owned(), (Backoff::after(before, first), instance));
    }

    /// A move or a cold take asked `asked`, a process of `target`
    /// ([`Cluster::take`]), in vain: that process is left out as a target
    /// ([`Self::target_failed`]) and, if it `failed` rather than asked for a
    /// retry, suspected. Nothing if `target`'s heartbeat names another one
    /// now: a take can end long after the node restarted, and the new
    /// process failed nothing (ADR 0040, section 14).
    pub(super) fn blame(
        &self,
        cluster: &Cluster,
        target: &str,
        asked: Option<String>,
        failed: bool,
    ) {
        if cluster.replaced_since(target, asked.as_deref()) {
            return;
        }
        let instance = asked.clone().or_else(|| cluster.peer_instance(target));
        let horizon = Duration::from_millis(cluster.heartbeat_horizon());
        self.target_failed(target, instance, horizon);
        if failed {
            cluster.suspect_asked(target, asked);
        }
    }

    /// `target` took an actor: its failures are forgotten.
    pub(super) fn target_took(&self, target: &str) {
        lock(&self.targets).remove(target);
    }

    /// The answer of the cold take of `address` under way on this node,
    /// once it comes; `None` when none is under way. It never starts one.
    pub(super) async fn cold_under_way(&self, address: &ActorAddress) -> Option<Option<String>> {
        let cold = lock(&self.cold).get(address).cloned()?;
        #[cfg(feature = "test-hooks")]
        self.cold_joins.fetch_add(1, Ordering::Relaxed);
        Some(answer_of(cold).await)
    }

    /// Runs `take` for `address` unless a cold take of it is under way, in
    /// which case its answer is awaited instead: one take per actor. The
    /// take runs in a task of its own, so an upgrade that goes away (its
    /// client disconnected) never cancels a take other upgrades wait for,
    /// and the task removes its entry when it ends, whatever happens.
    pub(super) async fn cold_take<F>(&self, address: &ActorAddress, take: F) -> Option<String>
    where
        F: std::future::Future<Output = Option<String>> + Send + 'static,
    {
        let cold = {
            let mut cold = lock(&self.cold);
            match cold.get(address) {
                Some(under_way) => under_way.clone(),
                None => {
                    let (answer, under_way) = tokio::sync::watch::channel(None);
                    cold.insert(address.clone(), under_way.clone());
                    let end = ColdEnd {
                        cold: Arc::clone(&self.cold),
                        address: address.clone(),
                        mine: under_way.clone(),
                    };
                    tokio::spawn(async move {
                        let _end = end;
                        answer.send_replace(Some(take.await));
                    });
                    under_way
                }
            }
        };
        answer_of(cold).await
    }
}

/// Once per heartbeat period, draining or not: the period's socket budget
/// is refilled, and the pass runs (a draining node only counts).
pub(super) fn tick(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, awaiting: &Awaiting) {
    let settings = cluster.rebalance_settings();
    {
        let mut pass = inner.rebalance.pass();
        #[cfg(feature = "test-hooks")]
        let held = inner.rebalance.refills_held.load(Ordering::Relaxed);
        #[cfg(not(feature = "test-hooks"))]
        let held = false;
        if !held {
            pass.refill_sockets();
        }
        // Ended backoffs keep their next wait until a move succeeds, but
        // one older than the longest wait is forgotten.
        pass.backoff
            .retain(|_, b| b.until + BACKOFF_MAX > tokio::time::Instant::now());
    }
    // A take older than the stay no longer counts; with moves by load on,
    // one older than the stay and the rest time: each rule checks its own
    // (ADR 0057, section 3). Off, nothing changes.
    let keep = if cluster.load_moves_on() {
        settings.stay.max(cluster.load_move_settings().rest)
    } else {
        settings.stay
    };
    lock(&inner.rebalance.taken).retain(|_, at| at.elapsed() < keep);
    kick(inner, cluster, awaiting);
}

/// Tests: one pass, outside the drain loop.
#[cfg(feature = "test-hooks")]
pub(super) fn pass_for_tests(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>) {
    kick(inner, cluster, &Awaiting::default());
}

/// Decides, and starts the moves that may start now.
fn kick(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, awaiting: &Awaiting) {
    // One refresh's peers and nodes away, never one of each.
    let (peers, gone) = cluster.rebalance_view();
    let away: Vec<(&str, Duration)> = gone.iter().map(|g| (g.node.as_str(), g.ago)).collect();
    inner.rebalance.forget_departed(
        |node| peers.iter().any(|p| p.node == node),
        Duration::from_millis(cluster.heartbeat_horizon()),
    );
    let held = held_spread(inner, cluster);
    #[cfg(feature = "test-hooks")]
    if !held.is_empty() {
        inner
            .rebalance
            .passes_holding
            .fetch_add(1, Ordering::Relaxed);
    }
    let keys: Vec<String> = held
        .iter()
        .map(|h| crate::cluster::encode_address(&h.address))
        .collect();
    // Read before the pass's lock, as the spread actors are.
    // Only once this node has been above long enough, as of the last
    // pass: the pass that crosses the time starts its first move one pass
    // later.
    let past = cluster.load_moves_on() && {
        let now = inner.rebalance.epoch.elapsed();
        let above_for = cluster.load_move_settings().above_for;
        inner
            .rebalance
            .pass()
            .trigger
            .above_for(now)
            .is_some_and(|a| a >= above_for)
    };
    let ordinary = if past {
        held_ordinary(inner, cluster)
    } else {
        Vec::new()
    };
    // Placement's lock, before the pass's.
    let placing = if cluster.load_moves_on() {
        cluster.placement_backed_off()
    } else {
        Vec::new()
    };
    // Declared first so an unwind releases the lock before queued jobs
    // give their reservations back.
    let mut jobs = Vec::new();
    let mut pass = inner.rebalance.pass();
    let view: Vec<rebalance::Peer<'_>> = peers
        .iter()
        .map(|p| rebalance::Peer {
            node: &p.node,
            version: &p.version,
            drain: p.drain,
            drain_requested: p.drain_requested,
            reachable: p.reachable,
            serving_for: p.serving_for,
            can_take: p.can_take,
            load: p.load,
            failed: p.suspected
                || inner
                    .rebalance
                    .target_backed_off(&p.node, p.instance.as_deref()),
        })
        .collect();
    let mine: Vec<rebalance::Held<'_>> = held
        .iter()
        .zip(&keys)
        .map(|(h, key)| rebalance::Held {
            key,
            taken: h.taken,
            busy: h.busy
                || pass.in_flight.contains(&h.address)
                || pass.backoff.get(&h.address).is_some_and(Backoff::active),
            sockets: h.sockets,
        })
        .collect();
    let local = rebalance::Local {
        node: &cluster.node_id,
        version: &cluster.own_version,
        on: cluster.rebalance_on(),
        draining: cluster.draining(),
        lease_valid: cluster.node_lease_valid(),
        away: &away,
    };
    let budget = rebalance::Budget {
        in_flight: pass.in_flight.len(),
        sockets_left: pass.sockets_left,
    };
    let verdict = rebalance::decide(local, &view, &mine, budget, cluster.rebalance_settings());
    inner
        .rebalance
        .misplaced
        .store(verdict.misplaced, Ordering::Relaxed);
    crate::metrics::rebalance_state(&inner.app_labels, verdict.misplaced, verdict.paused);
    if verdict.paused != pass.paused {
        if verdict.misplaced > 0 || pass.paused.is_some() {
            match verdict.paused {
                Some(why) => {
                    tracing::info!(app = %crate::logging::named(&inner.app_name), misplaced = verdict.misplaced, reason = why.as_str(), "rebalance paused");
                }
                None => {
                    tracing::info!(app = %crate::logging::named(&inner.app_name), misplaced = verdict.misplaced, "rebalance resumed");
                }
            }
        }
        pass.paused = verdict.paused;
    }
    let homing_now = !verdict.moves.is_empty()
        || verdict
            .skipped
            .iter()
            .any(|(_, why)| *why == rebalance::Skip::Budget);
    for m in &verdict.moves {
        let Some(i) = keys.iter().position(|k| k == m.key) else {
            continue;
        };
        let h = &held[i];
        // Still this node's, under the pass's lock: a hibernation, a lapse
        // or another move may have taken it since the list was read.
        if !(cluster.holds_here(&h.address) || cluster.is_parked(&h.address)) {
            continue;
        }
        let charged = i64::try_from(h.sockets).unwrap_or(i64::MAX);
        jobs.push(move_job(
            Started::reserve(
                Arc::clone(inner),
                &mut pass,
                h.address.clone(),
                charged,
                false,
            ),
            Arc::clone(cluster),
            Arc::clone(awaiting),
            m.target.to_owned(),
        ));
    }
    // Moves home first (ADR 0057, section 7): one to start now, or one in
    // flight, holds moves by load.
    let homing = homing_now || pass.in_flight.len() > pass.load_in_flight.len();
    let rlocal = rebalance::Local {
        on: cluster.load_moves_on(),
        ..local
    };
    if let Some((started, target)) = by_load_pass(
        inner, cluster, &mut pass, &peers, &placing, rlocal, homing, ordinary,
    ) {
        jobs.push(move_job(
            started,
            Arc::clone(cluster),
            Arc::clone(awaiting),
            target,
        ));
    }
    spawn_after_pass(pass, jobs);
}

/// One pass of moves by load (ADR 0057), under the pass's lock: at most one
/// move reserved, returned for spawning after the lock is released.
#[allow(clippy::too_many_arguments)]
fn by_load_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    pass: &mut Pass,
    peers: &[crate::cluster::RebalancePeer],
    placing: &[String],
    local: rebalance::Local<'_>,
    homing: bool,
    held: Vec<Ordinary>,
) -> Option<(Started<ServiceInner>, String)> {
    // Off is inert: no count, no key, no metrics.
    if !cluster.load_moves_on() {
        inner.rebalance.above.store(u64::MAX, Ordering::Relaxed);
        return None;
    }
    let settings = cluster.load_move_settings();
    let now = inner.rebalance.epoch.elapsed();
    let room = super::load::rooms(inner);
    let leaving = pass.leaving(
        room.actors,
        inner.mailboxes.resident(),
        |a| inner.mailboxes.resident_since(a),
        |a| cluster.holds_here(a),
    );
    #[cfg(feature = "test-hooks")]
    inner
        .rebalance
        .load_leaving
        .store(leaving, Ordering::Relaxed);
    let keys: Vec<String> = held
        .iter()
        .map(|h| crate::cluster::encode_address(&h.address))
        .collect();
    let claims: Vec<Vec<(&str, u32)>> = peers
        .iter()
        .map(|p| {
            p.pool_claims
                .iter()
                .map(|(b, c)| (b.as_str(), *c))
                .collect()
        })
        .collect();
    let view: Vec<by_load::Peer<'_>> = peers
        .iter()
        .zip(&claims)
        .map(|(p, claims)| by_load::Peer {
            node: rebalance::Peer {
                node: &p.node,
                version: &p.version,
                drain: p.drain,
                drain_requested: p.drain_requested,
                reachable: p.reachable,
                serving_for: p.serving_for,
                can_take: p.can_take,
                load: p.load,
                failed: inner.rebalance.load_target_failed(p, placing),
            },
            usable: p.usable,
            word: p.load_moves,
            sent: pass.load_k.sent(&p.node, &p.beat),
            claims,
        })
        .collect();
    let pools: Vec<Vec<&str>> = held
        .iter()
        .map(|h| h.pools.iter().map(String::as_str).collect())
        .collect();
    let mine: Vec<by_load::Held<'_>> = held
        .iter()
        .zip(&keys)
        .zip(&pools)
        .map(|((h, key), pools)| by_load::Held {
            key,
            resident_for: h.resident_for,
            taken: h.taken,
            fixed: h.fixed,
            busy: h.busy
                || pass.in_flight.contains(&h.address)
                || pass.backoff.get(&h.address).is_some_and(Backoff::active),
            in_event: h.in_event,
            sockets: h.sockets,
            pools,
        })
        .collect();
    let budget = by_load::Budget {
        in_flight: pass.in_flight.len(),
        in_flight_max: cluster.rebalance_settings().in_flight,
        sockets_left: pass.sockets_left,
        since_start: pass.load_started.map(|t| t.elapsed()),
    };
    let verdict = by_load::decide(
        by_load::Local {
            node: local,
            actors: room.actors,
            actor_room: room.actor_room,
            leaving,
            homing,
        },
        &view,
        &mine,
        budget,
        &mut pass.trigger,
        now,
        cluster.rebalance_settings(),
        settings,
    );
    inner.rebalance.above.store(
        verdict.above_for.map_or(u64::MAX, |a| a.as_secs()),
        Ordering::Relaxed,
    );
    crate::metrics::load_moves_state(
        &inner.app_labels,
        verdict.paused,
        verdict.above_for,
        &verdict.kept,
    );
    if verdict.paused != pass.load_paused {
        if verdict.above_for.is_some() || pass.load_paused.is_some() {
            match verdict.paused {
                Some(why) => {
                    tracing::info!(app = %crate::logging::named(&inner.app_name), reason = why.as_str(), "moves by load paused");
                }
                None => {
                    tracing::info!(app = %crate::logging::named(&inner.app_name), "moves by load resumed");
                }
            }
        }
        pass.load_paused = verdict.paused;
    }
    let m = verdict.start?;
    let i = keys.iter().position(|k| k == m.key)?;
    let h = &held[i];
    if !cluster.holds_here(&h.address) {
        return None;
    }
    let beat = peers
        .iter()
        .find(|p| p.node == m.target)
        .map(|p| p.beat.clone())
        .unwrap_or_default();
    pass.load_k.charge(m.target, &beat);
    pass.load_started = Some(tokio::time::Instant::now());
    let charged = i64::try_from(h.sockets).unwrap_or(i64::MAX);
    crate::metrics::load_move_started(&inner.app_labels);
    #[cfg(feature = "test-hooks")]
    inner.rebalance.load_starts.fetch_add(1, Ordering::Relaxed);
    tracing::info!(
        app = %crate::logging::app(&h.address),
        actor = %crate::logging::actor(&h.address),
        target = m.target,
        fill = verdict.s.unwrap_or(0),
        cluster_fill = verdict.m.unwrap_or(0),
        target_fill = m.target_fill,
        sockets = h.sockets,
        "moving an actor by load"
    );
    Some((
        Started::reserve(Arc::clone(inner), pass, h.address.clone(), charged, true),
        m.target.to_owned(),
    ))
}

/// Holds the reservation even before this future's first poll.
async fn move_job(
    started: Started<ServiceInner>,
    cluster: Arc<Cluster>,
    awaiting: Awaiting,
    target: String,
) {
    let inner = Arc::clone(&started.owner);
    let address = started.address.clone();
    let end = if started.by_load {
        let since = inner.mailboxes.resident_since(&address);
        let moved = async {
            let ended = move_by_load(&inner, &cluster, &address, &target).await;
            // Noted before the move leaves `load_in_flight`, so no pass
            // counts the actor as this node's in between.
            let held = cluster.holds_here(&address);
            inner.rebalance.pass().given(&address, since, held);
            ended
        };
        run_move(started, moved).await
    } else {
        run_move(
            started,
            move_home(&inner, &cluster, &awaiting, &address, &target),
        )
        .await
    };
    judge_target(&inner, &cluster, &target, end);
    // Closed loop: the next move starts when one ends.
    kick(&inner, &cluster, &awaiting);
}

impl AsRef<State> for ServiceInner {
    fn as_ref(&self) -> &State {
        &self.rebalance
    }
}

/// Hands prepared jobs to Tokio after the pass that reserved them ends.
/// A closed runtime can drop a job synchronously while spawning it.
fn spawn_after_pass<F>(pass: std::sync::MutexGuard<'_, Pass>, jobs: Vec<F>)
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    drop(pass);
    for job in jobs {
        tokio::spawn(job);
    }
}

impl AsRef<State> for State {
    fn as_ref(&self) -> &State {
        self
    }
}

/// A started move's share of the pass: its `in_flight` entry (and its
/// `load_in_flight` one, for a move by load) and the sockets it reserved.
/// Given back when the move ends ([`Self::end`]), or, if its task panics or
/// is dropped first, when this is dropped (issue #848): what the move
/// closed is unknown then, so its reservation is charged in full.
/// Created under the pass's lock and moved into the task: a task dropped
/// before its first poll gives its share back too (issue #856).
struct Started<O: AsRef<State>> {
    owner: Arc<O>,
    address: ActorAddress,
    charged: i64,
    by_load: bool,
    ended: bool,
}

impl<O: AsRef<State>> Started<O> {
    /// Reserves the move's share under its owner's pass lock. The returned
    /// guard owns it before the task is spawned or polled.
    fn reserve(
        owner: Arc<O>,
        pass: &mut Pass,
        address: ActorAddress,
        charged: i64,
        by_load: bool,
    ) -> Self {
        pass.in_flight.insert(address.clone());
        if by_load {
            pass.load_in_flight.insert(address.clone());
        }
        pass.reserve_sockets(charged);
        Self {
            owner,
            address,
            charged,
            by_load,
            ended: false,
        }
    }

    /// The move ended having closed `closed`: charged, under `pass` (the
    /// pass's lock, held by the caller).
    fn end(mut self, pass: &mut Pass, closed: u64) {
        self.give_back(pass, i64::try_from(closed).unwrap_or(i64::MAX));
        self.ended = true;
    }

    fn give_back(&self, pass: &mut Pass, closed: i64) {
        pass.in_flight.remove(&self.address);
        if self.by_load {
            pass.load_in_flight.remove(&self.address);
        }
        pass.settle_sockets(self.charged, closed);
    }
}

impl<O: AsRef<State>> Drop for Started<O> {
    fn drop(&mut self) {
        if !self.ended {
            let state: &State = (*self.owner).as_ref();
            let mut pass = state.pass();
            self.give_back(&mut pass, self.charged);
        }
    }
}

/// A started move's task: runs `moved`, then gives the move's share of the
/// pass back ([`Started`]) and backs the actor off after an end of this
/// node's. Its reservation was taken by the pass, before the task existed.
async fn run_move<O: AsRef<State>>(
    started: Started<O>,
    moved: impl std::future::Future<Output = (MoveEnd, u64)>,
) -> MoveEnd {
    let (end, closed) = moved.await;
    let owner = Arc::clone(&started.owner);
    let address = started.address.clone();
    let state: &State = (*owner).as_ref();
    let mut pass = state.pass();
    started.end(&mut pass, closed);
    match end {
        MoveEnd::Moved | MoveEnd::Elsewhere => {
            pass.backoff.remove(&address);
        }
        MoveEnd::Busy | MoveEnd::Unavailable { .. } | MoveEnd::Gone => {
            let before = pass.backoff.get(&address).copied();
            pass.backoff
                .insert(address, Backoff::after(before, BACKOFF_MIN));
        }
        MoveEnd::Refused { .. } => {}
    }
    end
}

/// One ordinary actor this node holds resident, as moves by load read it.
struct Ordinary {
    address: ActorAddress,
    resident_for: Duration,
    taken: Option<Duration>,
    fixed: bool,
    busy: bool,
    in_event: bool,
    sockets: u64,
    pools: Vec<String>,
}

/// The actors this node holds resident, under a valid hold, with what moves
/// by load read of each (ADR 0057, section 3). Parked holds are not
/// resident, and are left out.
fn held_ordinary(inner: &ServiceInner, cluster: &Cluster) -> Vec<Ordinary> {
    let addresses: Vec<ActorAddress> = inner
        .mailboxes
        .addresses()
        .into_iter()
        .filter(|a| a.class() != super::FRONT_CLASS && cluster.holds_here(a))
        .collect();
    if addresses.is_empty() {
        return Vec::new();
    }
    let requested: HashSet<(String, String)> = cluster
        .moves()
        .into_iter()
        .map(|m| (m.class, m.name))
        .collect();
    let deleting: HashSet<(String, String)> = cluster
        .deletes()
        .into_iter()
        .map(|d| (d.class, d.name))
        .collect();
    let app_deleted = inner.tombstone_seen.load(Ordering::Acquire);
    // Whether each class spreads or is kept apart: never moved by load.
    // `apart` is set on both classes of a pair (`Placing::companion` reads
    // an entry either way round), so this covers each side.
    let fixed: HashMap<String, bool> = read(&inner.classes)
        .iter()
        .map(|(name, c)| (name.clone(), c.spread || c.apart.is_some()))
        .collect();
    // The reads that take other locks first (the mailboxes', the
    // sockets', the cluster's, the connectors'), each on its own; then the
    // four busy maps together, as `held_spread` holds them, calling into
    // nothing else.
    let mut pools: HashMap<String, Vec<String>> = HashMap::new();
    let read: Vec<Ordinary> = addresses
        .into_iter()
        .filter_map(|address| {
            let fixed = *fixed.get(address.class())?;
            let resident_for = inner.mailboxes.resident_for(&address)?;
            let named = (address.class().to_owned(), address.name().to_owned());
            Some(Ordinary {
                resident_for,
                taken: None,
                fixed,
                busy: app_deleted
                    || requested.contains(&named)
                    || deleting.contains(&named)
                    || cluster.is_parked(&address),
                in_event: inner.mailboxes.busy(&address),
                sockets: u64::try_from(inner.sockets.of(&address, None).len()).unwrap_or(u64::MAX),
                pools: pools
                    .entry(address.class().to_owned())
                    .or_insert_with(|| inner.connectors.totals_of(address.class()))
                    .clone(),
                address,
            })
        })
        .collect();
    let moving = lock(&inner.moves);
    let restoring = lock(&inner.restoring);
    let taken = lock(&inner.rebalance.taken);
    let taking = lock(&inner.rebalance.taking);
    read.into_iter()
        .map(|mut o| {
            o.taken = taken.get(&o.address).map(|at| at.elapsed());
            o.busy = o.busy
                || moving.contains_key(&o.address)
                || restoring.contains_key(&o.address)
                || taking.contains_key(&o.address);
            o
        })
        .collect()
}

/// Moves `address` to `target` by load, as the rebalance moves a spread
/// actor home: how it ended, and how many sockets it closed.
async fn move_by_load(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    target: &str,
) -> (MoveEnd, u64) {
    if !cluster.holds_here(address) {
        // Counted, as every start ends with an outcome.
        crate::metrics::load_move(&inner.app_labels, outcome(&MoveEnd::Busy), 0);
        return (MoveEnd::Busy, 0);
    }
    // `rebalance/` keeps the attempt wanted without an operator's request.
    let key = format!("rebalance/load/{}", crate::cluster::encode_address(address));
    let token = super::moving::ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    let active = &inner.rebalance.active;
    let _entry = super::moving::ActiveEntry::insert(active, key.clone(), token);
    let (end, closed) =
        super::moving::move_resident(inner, cluster, active, target, key, address, token).await;
    crate::metrics::load_move(&inner.app_labels, outcome(&end), closed);
    (end, closed)
}

/// `outcome` of the moves' metrics.
fn outcome(end: &MoveEnd) -> &'static str {
    match end {
        MoveEnd::Moved => "moved",
        MoveEnd::Elsewhere => "taken_elsewhere",
        MoveEnd::Busy | MoveEnd::Unavailable { .. } => "busy",
        MoveEnd::Refused { .. } | MoveEnd::Gone => "failed",
    }
}

/// What a move's end says of its target: one that took the actor has its
/// failures forgotten; one that refused the take or did not answer is
/// backed off for a heartbeat horizon and suspected; one alive that asked
/// for a retry for the take's retries (a `503`, or a refused handshake) is
/// backed off, so the next edges do not wait on it too, but not suspected
/// (routing goes on sending it requests).
pub(super) fn judge_target(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    target: &str,
    end: MoveEnd,
) {
    match end {
        MoveEnd::Moved => inner.rebalance.target_took(target),
        MoveEnd::Refused { asked } => inner.rebalance.blame(cluster, target, asked, true),
        MoveEnd::Unavailable { asked } => inner.rebalance.blame(cluster, target, asked, false),
        // A deleted actor's take refused says nothing of the target.
        MoveEnd::Elsewhere | MoveEnd::Busy | MoveEnd::Gone => {}
    }
}

/// One spread actor this node holds.
struct HeldHere {
    address: ActorAddress,
    taken: Option<Duration>,
    busy: bool,
    sockets: u64,
}

/// The spread actors this node holds now: resident with the hold, or
/// parked with sockets (ADR 0024).
fn held_spread(inner: &ServiceInner, cluster: &Cluster) -> Vec<HeldHere> {
    let spread: HashSet<String> = read(&inner.classes)
        .iter()
        .filter(|(_, c)| c.spread)
        .map(|(name, _)| name.clone())
        .collect();
    if spread.is_empty() {
        return Vec::new();
    }
    let mut addresses: Vec<ActorAddress> = inner
        .mailboxes
        .addresses()
        .into_iter()
        .filter(|a| spread.contains(a.class()) && cluster.holds_here(a))
        .collect();
    for (a, _) in cluster.parked() {
        if spread.contains(a.class()) && !addresses.contains(&a) {
            addresses.push(a);
        }
    }
    let requested: HashSet<(String, String)> = cluster
        .moves()
        .into_iter()
        .map(|m| (m.class, m.name))
        .collect();
    let moving = lock(&inner.moves);
    let restoring = lock(&inner.restoring);
    let taken = lock(&inner.rebalance.taken);
    let taking = lock(&inner.rebalance.taking);
    addresses
        .into_iter()
        .map(|address| HeldHere {
            taken: taken.get(&address).map(|at| at.elapsed()),
            busy: moving.contains_key(&address)
                || restoring.contains_key(&address)
                || taking.contains_key(&address)
                || requested.contains(&(address.class().to_owned(), address.name().to_owned())),
            sockets: u64::try_from(inner.sockets.of(&address, None).len()).unwrap_or(u64::MAX),
            address,
        })
        .collect()
}

/// Moves `address` to `target` as an operator's move would, from memory:
/// how it ended, and how many sockets it closed.
async fn move_home(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    awaiting: &Awaiting,
    address: &ActorAddress,
    target: &str,
) -> (MoveEnd, u64) {
    // Parked or resident now, not when the list was read: a parked room
    // may have woken since, and a resident one hibernated with sockets.
    let parked = cluster.is_parked(address);
    if !parked && !cluster.holds_here(address) {
        return (MoveEnd::Busy, 0);
    }
    let sockets = u64::try_from(inner.sockets.of(address, None).len()).unwrap_or(u64::MAX);
    tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %target, sockets, parked, "rebalance: moving a spread actor to its home");
    // The closing mark is held by the move itself (`move_parked`,
    // `move_resident`).
    let (end, closed) = if parked {
        super::moving::move_parked(inner, cluster, awaiting, target, address).await
    } else {
        let key = format!("rebalance/{}", crate::cluster::encode_address(address));
        let token = super::moving::ATTEMPTS.fetch_add(1, Ordering::Relaxed);
        let active = &inner.rebalance.active;
        let _entry = super::moving::ActiveEntry::insert(active, key.clone(), token);
        super::moving::move_resident(inner, cluster, active, target, key, address, token).await
    };
    crate::metrics::rebalance_move(&inner.app_labels, outcome(&end), closed);
    (end, closed)
}

#[cfg(test)]
mod cold_tests {
    use super::*;

    /// Waits until `done`, at most 5 s.
    async fn until(done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "never happened");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The upgrade that started a cold take goes away (its client
    /// disconnected, and the server dropped its future) while the take is
    /// under way: the take goes on, an upgrade that waits for it gets its
    /// real answer, and nothing is left of it once it is answered, so the
    /// next upgrade starts a take of its own (ADR 0040, section 14).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cold_take_whose_upgrade_went_away_still_answers_the_others_and_leaves_nothing() {
        let state = Arc::new(State::default());
        let address = ActorAddress::new("default", "edge", "lobby.e1").unwrap();
        let (go, wait) = tokio::sync::oneshot::channel::<()>();
        let first = {
            let (state, address) = (Arc::clone(&state), address.clone());
            tokio::spawn(async move {
                state
                    .cold_take(&address, async move {
                        let _ = wait.await;
                        Some("a".to_owned())
                    })
                    .await
            })
        };
        until(|| lock(&state.cold).contains_key(&address)).await;
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let later = {
            let (state, address) = (Arc::clone(&state), address.clone());
            tokio::spawn(async move { state.cold_under_way(&address).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = go.send(());
        assert_eq!(later.await.unwrap(), Some(Some("a".to_owned())));
        until(|| !lock(&state.cold).contains_key(&address)).await;
        assert_eq!(state.cold_under_way(&address).await, None);
    }
}

#[cfg(test)]
mod load_tests {
    use super::*;

    /// A move reserves 100 sockets, the period's refill comes, and the move
    /// ends having closed none: the budget is back at the period's 500, not
    /// above it. Another move closing 200 meanwhile leaves 300.
    #[test]
    fn a_reservation_refunded_after_a_refill_creates_no_credit() {
        let cap = rebalance::SOCKETS_PER_PERIOD;
        let state = State::default();
        let mut pass = state.pass();
        pass.reserve_sockets(100);
        assert_eq!(pass.sockets_left, cap - 100);
        pass.refill_sockets();
        pass.settle_sockets(100, 0);
        assert_eq!(pass.sockets_left, cap);
        drop(pass);

        let state = State::default();
        let mut pass = state.pass();
        pass.reserve_sockets(100);
        pass.refill_sockets();
        pass.reserve_sockets(200);
        pass.settle_sockets(200, 200);
        pass.settle_sockets(100, 0);
        assert_eq!(pass.sockets_left, cap - 200);
        assert_eq!(pass.sockets_reserved, 0);
        // A deficit still carries over into the next period.
        pass.reserve_sockets(100);
        pass.settle_sockets(100, 800);
        assert_eq!(pass.sockets_left, cap - 1000);
        pass.refill_sockets();
        assert_eq!(pass.sockets_left, cap - 1000 + cap);
        drop(pass);

        // Ended before the refill, as before: the refill caps it.
        let state = State::default();
        let mut pass = state.pass();
        pass.reserve_sockets(100);
        pass.settle_sockets(100, 0);
        pass.refill_sockets();
        assert_eq!(pass.sockets_left, cap);
    }

    /// An actor released by a move counts as leaving, however the take
    /// ended, until its mailbox closes; not once this node holds it again,
    /// nor when another mailbox took the old one's place. One the move kept
    /// here never does.
    #[test]
    fn a_released_actor_counts_as_leaving_until_it_goes_or_is_held_again() {
        let address = ActorAddress::new("t", "c", "x").unwrap();
        let leaving = |since: Option<u64>, held: bool, given: (Option<u64>, bool)| {
            let state = State::default();
            let mut pass = state.pass();
            pass.given(&address, given.0, given.1);
            // Three residents, all in their mailboxes.
            let now = pass.leaving(3, 3, |_| since, |_| held);
            // A second look finds what the first one kept.
            assert_eq!(pass.leaving(3, 3, |_| since, |_| held), now);
            now
        };
        let released = (Some(7), false);
        assert_eq!(leaving(Some(7), false, released), 1, "not closed yet");
        assert_eq!(leaving(Some(7), true, released), 0, "claimed here again");
        assert_eq!(leaving(Some(8), false, released), 0, "a new mailbox");
        assert_eq!(leaving(None, false, released), 0, "gone");
        assert_eq!(leaving(Some(7), true, (Some(7), true)), 0, "kept");

        // Under way and noted at once: counted once.
        let state = Arc::new(State::default());
        let _move = started(&state, &address, 0);
        let mut pass = state.pass();
        assert_eq!(pass.leaving(3, 3, |_| Some(7), |_| true), 1, "under way");
        pass.given(&address, Some(7), false);
        assert_eq!(pass.leaving(3, 3, |_| Some(7), |_| false), 1);
        // One more resident than mailboxes: its state still closes.
        assert_eq!(pass.leaving(4, 3, |_| Some(7), |_| false), 2);
    }

    /// A move started as the pass starts one: its `in_flight` entries and
    /// its sockets reserved.
    fn started(state: &Arc<State>, address: &ActorAddress, charged: i64) -> Started<State> {
        let mut pass = state.pass();
        Started::reserve(Arc::clone(state), &mut pass, address.clone(), charged, true)
    }

    /// A task dropped before its first poll still owns its reservation
    /// (issue #856), as when the runtime stops just after the pass spawns it.
    #[test]
    fn an_unpolled_move_gives_its_share_of_the_pass_back() {
        let cap = rebalance::SOCKETS_PER_PERIOD;
        let state = Arc::new(State::default());
        let address = ActorAddress::new("t", "c", "a1").unwrap();
        let reservation = started(&state, &address, 100);
        let task = run_move(reservation, async {
            panic!("an unpolled move must not run");
        });
        drop(task);
        let pass = state.pass();
        assert!(
            pass.in_flight.is_empty(),
            "an unpolled move stayed in flight"
        );
        assert!(pass.load_in_flight.is_empty());
        assert_eq!(
            pass.sockets_reserved, 0,
            "an unpolled move kept its reservation"
        );
        assert_eq!(pass.sockets_left, cap - 100);
    }

    /// Tokio drops an unpolled job inside `spawn` when its runtime has
    /// already stopped. Both kinds of moves must settle without trying to
    /// take a pass lock still held by their caller (issue #856).
    #[test]
    fn a_closed_runtime_gives_back_reserved_moves_without_deadlocking() {
        let (done, finished) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let handle = runtime.handle().clone();
            drop(runtime);
            let _entered = handle.enter();
            let state = Arc::new(State::default());
            let mut jobs = Vec::new();
            let mut pass = state.pass();
            for (name, by_load) in [("home", false), ("load", true)] {
                let address = ActorAddress::new("t", "c", name).unwrap();
                let reservation =
                    Started::reserve(Arc::clone(&state), &mut pass, address, 100, by_load);
                jobs.push(run_move(reservation, async {
                    panic!("a closed runtime must not poll the move");
                }));
            }
            spawn_after_pass(pass, jobs);
            let pass = state.pass();
            assert!(pass.in_flight.is_empty() && pass.load_in_flight.is_empty());
            assert_eq!(pass.sockets_reserved, 0);
            assert_eq!(pass.sockets_left, rebalance::SOCKETS_PER_PERIOD - 200);
            done.send(()).unwrap();
        });
        finished
            .recv_timeout(Duration::from_secs(2))
            .expect("spawning on a closed runtime deadlocked while settling reservations");
        thread.join().unwrap();
    }

    /// A move task that panics (issue #848) gives its share of the pass
    /// back: its `in_flight` entries and its socket reservation, charged as
    /// reserved since what it closed is unknown. Before, both stayed for
    /// good: the actor never moved again, a slot of the pass was taken, and
    /// every refill was short by the reservation.
    #[tokio::test]
    async fn a_move_task_that_panics_gives_its_share_of_the_pass_back() {
        let cap = rebalance::SOCKETS_PER_PERIOD;
        let state = Arc::new(State::default());
        let address = ActorAddress::new("t", "c", "a1").unwrap();
        let reservation = started(&state, &address, 100);
        let task = tokio::spawn(run_move(reservation, async move {
            if !cap.is_negative() {
                panic!("a move task panics");
            }
            (MoveEnd::Moved, 0)
        }));
        assert!(task.await.unwrap_err().is_panic());
        let pass = state.pass();
        assert!(pass.in_flight.is_empty(), "in flight for good");
        assert!(pass.load_in_flight.is_empty(), "in flight for good");
        assert_eq!(pass.sockets_reserved, 0, "reserved for good");
        assert_eq!(pass.sockets_left, cap - 100);
    }

    /// A move that ends gives its share back as before: what it closed is
    /// charged, and a busy end backs the actor off.
    #[tokio::test]
    async fn a_move_that_ends_gives_its_share_of_the_pass_back() {
        let cap = rebalance::SOCKETS_PER_PERIOD;
        let state = Arc::new(State::default());
        let address = ActorAddress::new("t", "c", "a1").unwrap();
        let reservation = started(&state, &address, 100);
        let end = run_move(reservation, async { (MoveEnd::Busy, 30) }).await;
        assert_eq!(end, MoveEnd::Busy);
        let pass = state.pass();
        assert!(pass.in_flight.is_empty() && pass.load_in_flight.is_empty());
        assert_eq!((pass.sockets_reserved, pass.sockets_left), (0, cap - 30));
        assert!(pass.backoff.get(&address).is_some_and(Backoff::active));
    }

    fn peer(node: &str, suspected: bool) -> crate::cluster::RebalancePeer {
        crate::cluster::RebalancePeer {
            node: node.into(),
            version: String::new(),
            drain: None,
            drain_requested: false,
            reachable: true,
            serving_for: None,
            can_take: true,
            load: None,
            last_load: None,
            suspected,
            instance: Some("i1".into()),
            load_moves: true,
            usable: None,
            beat: "i1/1".into(),
            pool_claims: std::collections::BTreeMap::new(),
        }
    }

    /// A peer in placement's backoff after a failed forward is no target
    /// of moves by load (ADR 0057, section 3), as a suspected one or one
    /// backed off after a failed take is not.
    #[test]
    fn a_peer_in_placement_backoff_is_no_load_target() {
        let state = State::default();
        let placing = vec!["b".to_owned()];
        assert!(state.load_target_failed(&peer("b", false), &placing));
        assert!(!state.load_target_failed(&peer("c", false), &placing));
        assert!(state.load_target_failed(&peer("c", true), &placing));
        state.target_failed("c", Some("i1".into()), Duration::from_secs(10));
        assert!(state.load_target_failed(&peer("c", false), &[]));
    }

    /// Nodes replaced one after another under new ids: their moves by load
    /// counted and their ended target backoffs are forgotten once they are
    /// gone from the view; an active backoff, and a live node's, stay.
    #[tokio::test(start_paused = true)]
    async fn departed_nodes_are_forgotten() {
        let state = State::default();
        let horizon = Duration::from_secs(10);
        let long_over = horizon + BACKOFF_MAX + Duration::from_secs(1);
        for i in 0..20 {
            let node = format!("n{i}");
            state.pass().load_k.charge(&node, "h1");
            state.target_failed(&node, None, horizon);
            tokio::time::advance(long_over).await;
            state.forget_departed(|n| n == node, horizon);
        }
        assert_eq!(state.pass().load_k.len(), 1);
        assert_eq!(lock(&state.targets).len(), 1);
        // Gone, its backoff still running: kept until it ends and the
        // longest wait has passed.
        state.target_failed("fresh", None, horizon);
        state.forget_departed(|_| false, horizon);
        assert!(lock(&state.targets).contains_key("fresh"));
        assert!(state.pass().load_k.is_empty());
        // Live, its backoff long over: kept (its next wait still doubles).
        state.target_failed("live", None, horizon);
        tokio::time::advance(long_over).await;
        state.forget_departed(|n| n == "live", horizon);
        let targets = lock(&state.targets);
        assert_eq!(targets.keys().collect::<Vec<_>>(), vec!["live"]);
    }
}
