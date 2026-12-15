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

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use super::moving::{Awaiting, MoveEnd};
use super::*;
use wasmkeep_cluster::rebalance;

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
    #[cfg(feature = "test-hooks")]
    takes_waiting: AtomicU64,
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
            takes_waiting: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            takes_refused: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            cold_joins: AtomicU64::new(0),
            misplaced: AtomicU64::new(u64::MAX),
            pass: Mutex::new(Pass {
                in_flight: HashSet::new(),
                sockets_left: rebalance::SOCKETS_PER_PERIOD,
                backoff: HashMap::new(),
                paused: None,
            }),
            active: Arc::default(),
            closing: Marks::default(),
            targets: Mutex::default(),
            cold: Arc::default(),
        }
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
    sockets_left: i64,
    /// Actors a move of did not finish for a cause of this node's.
    backoff: HashMap<ActorAddress, Backoff>,
    /// The last pause logged.
    paused: Option<rebalance::Pause>,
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

    /// The upgrades that started waiting for a cold take another one
    /// started, so far.
    #[cfg(feature = "test-hooks")]
    pub(super) fn cold_joins(&self) -> u64 {
        self.cold_joins.load(Ordering::Relaxed)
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
        pass.sockets_left = rebalance::Budget {
            in_flight: 0,
            sockets_left: pass.sockets_left,
        }
        .refilled(rebalance::SOCKETS_PER_PERIOD)
        .sockets_left;
        // Ended backoffs keep their next wait until a move succeeds, but
        // one older than the longest wait is forgotten.
        pass.backoff
            .retain(|_, b| b.until + BACKOFF_MAX > tokio::time::Instant::now());
    }
    // A take older than the stay no longer counts.
    lock(&inner.rebalance.taken).retain(|_, at| at.elapsed() < settings.stay);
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
        pass.in_flight.insert(h.address.clone());
        let charged = i64::try_from(h.sockets).unwrap_or(i64::MAX);
        pass.sockets_left = pass.sockets_left.saturating_sub(charged);
        let (inner, cluster, awaiting) =
            (Arc::clone(inner), Arc::clone(cluster), Arc::clone(awaiting));
        let (address, target) = (h.address.clone(), m.target.to_owned());
        tokio::spawn(async move {
            let (end, closed) = move_home(&inner, &cluster, &awaiting, &address, &target).await;
            {
                let mut pass = inner.rebalance.pass();
                pass.in_flight.remove(&address);
                // What it closed is charged, not what it was expected to.
                let closed = i64::try_from(closed).unwrap_or(i64::MAX);
                pass.sockets_left = pass
                    .sockets_left
                    .saturating_add(charged)
                    .saturating_sub(closed);
                match end {
                    MoveEnd::Moved | MoveEnd::Elsewhere => {
                        pass.backoff.remove(&address);
                    }
                    MoveEnd::Busy | MoveEnd::Unavailable => {
                        let before = pass.backoff.get(&address).copied();
                        pass.backoff
                            .insert(address.clone(), Backoff::after(before, BACKOFF_MIN));
                    }
                    MoveEnd::Refused => {}
                }
            }
            judge_target(&inner, &cluster, &target, end);
            // Closed loop: the next move starts when one ends.
            kick(&inner, &cluster, &awaiting);
        });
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
    let horizon = Duration::from_millis(cluster.heartbeat_horizon());
    match end {
        MoveEnd::Moved => inner.rebalance.target_took(target),
        MoveEnd::Refused => {
            inner
                .rebalance
                .target_failed(target, cluster.peer_instance(target), horizon);
            cluster.suspect(target);
        }
        MoveEnd::Unavailable => {
            inner
                .rebalance
                .target_failed(target, cluster.peer_instance(target), horizon);
        }
        MoveEnd::Elsewhere | MoveEnd::Busy => {}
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
        lock(active).insert(key.clone(), token);
        let ended = super::moving::move_resident(
            inner,
            cluster,
            active,
            target,
            key.clone(),
            address,
            token,
        )
        .await;
        let mut active = lock(active);
        if active.get(&key) == Some(&token) {
            active.remove(&key);
        }
        ended
    };
    let outcome = match end {
        MoveEnd::Moved => "moved",
        MoveEnd::Elsewhere => "taken_elsewhere",
        MoveEnd::Busy => "busy",
        MoveEnd::Refused => "failed",
        MoveEnd::Unavailable => "busy",
    };
    crate::metrics::rebalance_move(&inner.app_labels, outcome, closed);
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
