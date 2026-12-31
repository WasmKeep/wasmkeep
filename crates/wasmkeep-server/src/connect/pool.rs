//! An app's connectors: its bindings, their URLs and one pool per binding
//! (ADR 0032, sections 7 and 8).
//!
//! An [`AppConnectors`] belongs to one app's service: the app's actors and
//! its front share it, and nothing else does. Two apps never share a pool,
//! a connection or a URL, even with the same binding name and URL.
//!
//! A binding holds at most `pool` connections (idle, in use or closing),
//! the version's `pool` within the node's per-binding limit, counted
//! across its pool generations ([`Slots`]): a pool retired by a new URL or
//! a changed `pool` keeps its calls' slots counted until they end, and a
//! connection is uncounted only once closed. A connection goes
//! back to the pool only after its call ended with every answer read (for
//! PostgreSQL, the server ready and `DISCARD ALL` done); any other end (a
//! timeout, a cap passed, a broken or cut call) closes it. A PostgreSQL
//! connection then sends the cancel and keeps its slot counted as
//! `closing` until the cancel connection was answered or
//! `statement_timeout` passed. Redis has no cancel: a connection closed
//! while the server may still be running its command (a timeout, a stopped
//! event, a pipeline or a block whose answers passed a cap) keeps its slot
//! `closing` for [`REDIS_CLOSING`]; one the server closed, or whose single
//! command's answer passed a cap, frees it at once. A MySQL connection is
//! closed and its statement ended with `KILL QUERY` on a second
//! connection, its slot `closing` until the kill was answered or the
//! server-side timeout passed, as a PostgreSQL cancel. A NATS call leaves
//! nothing running on its server: its connection, closed, frees its slot
//! at once.
//!
//! A binding with a total for the whole cluster (`pool-total`, ADR 0055)
//! is bounded on this node by its confirmed claim as well
//! ([`AppConnectors::set_bound`]): the cluster's claims task sets it,
//! lowering it at once and raising it only once a raise was confirmed, and
//! every rule sized by `pool` (a class's `pool - 1`, the connections lent
//! to transactions, the waiters) uses the node's bound instead. A bound of
//! 0 opens nothing: every call answers `unavailable("no pool share")` at
//! once. A node outside a cluster has the whole total.
//!
//! A PostgreSQL connection may also be lent to one event for a
//! transaction across calls ([`Lent`], [`super::pg_tx`]): it stays in use,
//! counted against the bound and its class, out of the idle list (so no
//! other call and no [`Endpoints::fit`] sees it), until the transaction
//! ends. At most `pool - 1` connections of a binding are lent at once (all
//! of a pool of 1), so calls outside transactions keep one.
//!
//! A binding's connections may go to several endpoints (the hosts of its
//! URL, or ones its kind learned): the bound counts them all together, and
//! which endpoint a connection goes to, and whether an idle one still
//! serves a call, is the kind's to say ([`super::endpoints`]). Every
//! connection, to whichever endpoint, is opened by [`open`] through the
//! connection policy. With the pool full, a call whose endpoint has no idle
//! connection waits for one of its own in use or opening ([`Busy`]) rather
//! than close another endpoint's idle one, unless that one sat idle
//! [`EVICT_IDLE`] or the call waited [`PATIENCE`] and its endpoint keeps
//! another (#662); an endpoint with no connection at all gets one at once.
//!
//! When the app's connectors close ([`AppConnectors::close_all`]: its
//! tombstone, the service stopping), the transactions across calls the
//! pools lent end at once, rolled back, a statement running in one
//! cancelled (#631). A half-open breaker's probe is not held back by the
//! connect backoff (#637).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::time::Instant;
use wasmkeep_wit::wasmkeep::connect::postgres::{Outcome, Rows, Statement, Value};
use wasmkeep_wit::wasmkeep::connect::redis::Reply;

use super::breaker::{Admit, Breaker, Change, Heard, Phase, SILENCE};
use super::endpoints::{self, Endpoints, Fit, Keys};
use super::policy::{ConnectFailure, ConnectPolicy, Gated};
use super::wire::{self, ReadError, Route, Startup};
use super::{CONNECT_FAILED, Failure, mysql, nats, redis, s3, sql};
use crate::apps::Connection;
use crate::secrets::{ConnectionKind, ConnectionUrl, Endpoint, parse_connection_url};

/// A PostgreSQL call's timeout when it asks for none (ADR 0032, section 8).
pub(super) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
/// A Redis or NATS call's timeout when it asks for none (ADR 0032,
/// section 8).
const DEFAULT_REDIS_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a Redis connection closed while its command may still run
/// keeps its slot `closing`: Redis has no cancel, and runs one command at
/// a time, so this bounds how fast a node opens connections for commands
/// it gave up on, not how long the server works (ADR 0032, section 7).
pub(super) const REDIS_CLOSING: Duration = Duration::from_secs(2);
/// The longest a call waits for a connection (ADR 0032, section 7).
pub(super) const MAX_WAIT: Duration = Duration::from_secs(1);
/// An idle connection is closed after this long.
pub(super) const IDLE_CLOSE: Duration = Duration::from_secs(60);
/// How long an idle connection that serves other calls than this one (a
/// cluster's other primaries) is kept for them while this call's own
/// endpoint has a connection in use to wait for: past it, the full pool
/// closes it to open one for this call (#662).
const EVICT_IDLE: Duration = Duration::from_millis(250);
/// How long a call waits for its own endpoint's connection in use, the
/// pool full, while another endpoint's connection sits idle (half its wait,
/// if shorter): past it, it closes that one for its own if its endpoint
/// keeps another, so no call waits out its wait beside a spare idle
/// connection (#662).
const PATIENCE: Duration = Duration::from_millis(500);
/// The request cap: SQL and parameters (ADR 0032, section 8).
pub(super) const MAX_REQUEST: usize = 4 * 1024 * 1024;
/// Statements in a `batch`, at most.
pub(super) const MAX_STATEMENTS: usize = 100;
/// The most a request may weigh as the host's copy of it ([`lifted_bytes`]):
/// the storage call bound, so a connector call the host takes is lifted
/// well under the runtime's host-call limit and never meets its trap.
pub(crate) const MAX_LIFTED: usize = wasmkeep_storage::DEFAULT_MAX_CALL_BYTES;
/// The first wait after a failed connect, doubled to [`MAX_BACKOFF`].
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
/// A connect's own timeout when the URL gives no `connect_timeout`.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// What a call on a binding with a total answers on a node whose bound
/// for it is 0 (ADR 0055, section 8): nothing was sent, so it is safe to
/// try again.
pub(crate) const NO_SHARE: &str = "no pool share";
/// What a call answers while its binding's breaker is open
/// ([`super::breaker`]): nothing was dialled or sent, so it is safe to try
/// again; a text of its own, so a server that is down is told from a full
/// pool (`pool busy`).
pub(crate) const BREAKER_OPEN: &str = "breaker open";
/// The `binding` label of a name the deployed version does not declare.
pub(crate) const UNDECLARED: &str = "_undeclared";

/// What a call asks for.
pub(crate) enum Work {
    /// One statement that returns rows.
    Query(Statement),
    /// One statement that returns no rows.
    Exec(Statement),
    /// Several statements in one transaction.
    Batch(Vec<Statement>),
    /// One Redis command.
    Command(Vec<Vec<u8>>),
    /// Redis commands in one round trip.
    Pipeline(Vec<Vec<Vec<u8>>>),
    /// Redis commands as `MULTI` ... `EXEC`.
    Atomic(Vec<Vec<Vec<u8>>>),
    /// A MySQL statement, or several in one transaction.
    Mysql(mysql::Call),
    /// A NATS publish or request.
    Nats(nats::Call),
    S3(s3::Call),
}

impl Work {
    fn statements(&self) -> &[Statement] {
        match self {
            Self::Query(s) | Self::Exec(s) => std::slice::from_ref(s),
            Self::Batch(s) => s,
            Self::Command(_)
            | Self::Pipeline(_)
            | Self::Atomic(_)
            | Self::Mysql(_)
            | Self::Nats(_)
            | Self::S3(_) => &[],
        }
    }

    /// Several statements in one transaction: a connection that breaks
    /// before its `COMMIT` left leaves nothing of it.
    fn is_batch(&self) -> bool {
        matches!(self, Self::Batch(_) | Self::Mysql(mysql::Call::Batch(_)))
    }

    /// A call that writes by its kind: refused on a `read-only` binding.
    fn writes(&self) -> bool {
        match self {
            Self::Exec(_) | Self::Batch(_) => true,
            Self::Mysql(call) => call.writes(),
            _ => false,
        }
    }

    /// The kind of server this call is for.
    pub(crate) fn kind(&self) -> ConnectionKind {
        match self {
            Self::Query(_) | Self::Exec(_) | Self::Batch(_) => ConnectionKind::Postgres,
            Self::Command(_) | Self::Pipeline(_) | Self::Atomic(_) => ConnectionKind::Redis,
            Self::Mysql(_) => ConnectionKind::Mysql,
            Self::Nats(_) => ConnectionKind::Nats,
            Self::S3(_) => ConnectionKind::S3,
        }
    }

    /// Several commands or statements, none given: answered at once.
    fn is_empty_list(&self) -> bool {
        match self {
            Self::Batch(s) => s.is_empty(),
            Self::Pipeline(c) | Self::Atomic(c) => c.is_empty(),
            Self::Mysql(mysql::Call::Batch(s)) => s.is_empty(),
            _ => false,
        }
    }
}

/// What a call answered.
#[derive(Debug)]
pub(crate) enum Answer {
    Rows(Rows),
    Changed(u64),
    Batch(Vec<Outcome>),
    /// A Redis command's reply.
    Reply(Reply),
    /// One result per Redis command.
    Replies(Vec<Result<Reply, String>>),
    /// A MySQL call's answer.
    Mysql(mysql::Answer),
    /// A NATS call's answer.
    Nats(nats::Answer),
    S3(s3::Answer),
}

/// A pooled connection: the endpoint it was opened to, and the kind's
/// own connection.
pub(super) struct Conn {
    /// Where it was opened: a host of the URL's list, or one the kind
    /// named. Never in a log line, a metric or an error.
    pub(super) at: Endpoint,
    pub(super) link: Link,
    /// Bytes its server sent so far ([`Heard`]).
    pub(super) heard: Arc<AtomicU64>,
    /// Counted among its pool's connections in use at its endpoint while
    /// out of the idle list ([`Busy`]); `None` while idle.
    pub(super) busy: Option<Busy>,
}

/// A pool's connections by endpoint that are in use, or that a connect is
/// opening there: what a checkout asks before it closes another endpoint's
/// idle connection for room (#662). Were a connect not counted, every call
/// waiting for an endpoint would close another connection to open its own
/// for as long as the first one takes: with connects slower than calls,
/// the calls then reopen connections for ever. Its lock is the innermost:
/// taken under the pool's, never the other way.
type BusyAt = Arc<Mutex<HashMap<Endpoint, usize>>>;

/// One connection in use at `at`, or being opened to it, counted in its
/// pool's [`BusyAt`] until dropped or put back idle. Built under the pool's
/// lock by the checkout that hands an idle connection or a slot out, and by
/// the connect before it hands over what it opened, so no checkout sees one
/// uncounted.
pub(super) struct Busy {
    of: BusyAt,
    at: Endpoint,
}

impl Busy {
    fn new(of: &BusyAt, at: Endpoint) -> Self {
        *lock(of).entry(at.clone()).or_default() += 1;
        Self {
            of: Arc::clone(of),
            at,
        }
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        let mut of = lock(&self.of);
        if let Some(n) = of.get_mut(&self.at) {
            *n -= 1;
            if *n == 0 {
                of.remove(&self.at);
            }
        }
    }
}

/// A kind's connection.
pub(super) enum Link {
    Pg(wire::Conn),
    Redis(redis::Conn),
    /// Boxed: a MySQL session carries its route and login for `KILL QUERY`.
    Mysql(Box<mysql::wire::Conn>),
    Nats(nats::Conn),
    S3(s3::Connection),
}

impl Conn {
    fn idle_since(&self) -> Instant {
        match &self.link {
            Link::Pg(c) => c.idle_since,
            Link::Redis(c) => c.idle_since,
            Link::Mysql(c) => c.idle_since,
            Link::Nats(c) => c.idle_since,
            Link::S3(c) => c.idle_since,
        }
    }

    fn set_idle_since(&mut self, at: Instant) {
        match &mut self.link {
            Link::Pg(c) => c.idle_since = at,
            Link::Redis(c) => c.idle_since = at,
            Link::Mysql(c) => c.idle_since = at,
            Link::Nats(c) => c.idle_since = at,
            Link::S3(c) => c.idle_since = at,
        }
    }

    fn is_clean(&mut self) -> bool {
        match &mut self.link {
            Link::Pg(c) => c.is_clean(),
            Link::Redis(c) => c.is_clean(),
            Link::Mysql(c) => c.is_clean(),
            Link::Nats(c) => c.is_clean(),
            Link::S3(c) => c.reusable(),
        }
    }

    /// Gives the connection its socket of the node's budget, held for its
    /// life.
    fn hold(&mut self, socket: tokio::sync::OwnedSemaphorePermit) {
        match &mut self.link {
            Link::Pg(c) => c.socket = Some(socket),
            Link::Redis(c) => c.socket = Some(socket),
            Link::Mysql(c) => c.socket = Some(socket),
            Link::Nats(c) => c.socket = Some(socket),
            Link::S3(c) => c.socket = Some(socket),
        }
    }
}

/// One app's bindings, URLs and pools.
pub(crate) struct AppConnectors {
    /// The app's metric labels ([`crate::metrics::app_labels`]).
    app: Arc<str>,
    policy: ConnectPolicy,
    /// URLs from this node's files (`--connection`, `[dev] connections`):
    /// they win over the sealed ones by name.
    node_urls: BTreeMap<String, String>,
    /// Each pool's choice of endpoints, by its URL and the binding's keys
    /// ([`endpoints::for_url`]; a test's own).
    endpoints: fn(&ConnectionUrl, Keys) -> Box<dyn Endpoints>,
    state: Mutex<State>,
    /// A cluster's claims task sets the bounds of the bindings with a
    /// total ([`Self::claims_managed`]); without one, a node holds the
    /// whole total.
    managed: AtomicBool,
    /// Whether this node's lease is valid now, in a cluster: a checkout on
    /// a binding with a total verifies it first (ADR 0055, section 4).
    lease: Arc<std::sync::OnceLock<LeaseCheck>>,
    /// Set once by [`Self::close_all`]: the transactions the pools lent
    /// end at once ([`super::pg_tx`], #631).
    closed: tokio::sync::watch::Sender<bool>,
    /// The app's budget of server error lines in the log (#608).
    server_text: super::server_error::ServerTextLog,
    /// Called as `set_bindings` starts (tests: what holds the class lock
    /// then).
    #[cfg(test)]
    pub(crate) on_bindings: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// Whether this node's lease is valid now.
pub(crate) type LeaseCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// A binding with a total in the deployed version, as the claims task
/// sees it (ADR 0055).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Total {
    pub(crate) binding: String,
    /// `pool-total`.
    pub(crate) total: u32,
    /// The most this node holds: the version's `pool` (its ceiling)
    /// within the node's per-binding limit.
    pub(crate) ceiling: u32,
    /// Several classes share it: a part is at least 2.
    pub(crate) shared: bool,
    /// It lists `_front`: a `drained` node, whose front still runs, has a
    /// part too.
    pub(crate) front: bool,
}

#[derive(Default)]
struct State {
    /// The deployed version's connections.
    bindings: BTreeMap<String, Connection>,
    /// The app's sealed URLs (`_connection` secrets).
    sealed: BTreeMap<String, String>,
    pools: HashMap<String, Arc<Pool>>,
    /// Each binding's count across its pool generations ([`Slots`]).
    slots: HashMap<String, Arc<Slots>>,
    /// Bindings already reported without a URL.
    warned: BTreeSet<String>,
    /// Pools retired while they may still hold connections (a lent
    /// transaction, a call running), by binding: revoked as well when
    /// the binding's `allow-connection` changes (#627).
    retired: Vec<Retired>,
}

impl std::fmt::Debug for AppConnectors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppConnectors")
            .field("app", &self.app)
            .field("node_urls", &self.node_urls.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A pool retired while something may still hold it or its policy (a
/// lent transaction, a call running, a sentinel question in the
/// background): revoked as well when its binding's list changes (#627).
struct Retired {
    binding: String,
    /// Its `allow-connection`, as a manifest line writes it.
    allow: String,
    policy: ConnectPolicy,
    pool: std::sync::Weak<Pool>,
}

impl Retired {
    /// Nothing holds the pool or a clone of its policy any more.
    fn gone(&self) -> bool {
        self.pool.strong_count() == 0 && !self.policy.held_elsewhere()
    }

    fn revoke(&self) {
        self.policy.revoke();
        if let Some(pool) = self.pool.upgrade() {
            pool.revoke();
        }
    }
}

/// Retires `pool` of `binding`, and keeps it among the pools a later
/// change of the binding's list revokes (#627).
fn retire_kept(retired: &mut Vec<Retired>, binding: &str, pool: &Arc<Pool>) {
    pool.retire();
    retired.retain(|r| !r.gone());
    retired.push(Retired {
        binding: binding.to_owned(),
        allow: pool.keys.allow_connection.clone(),
        policy: pool.policy.clone(),
        pool: Arc::downgrade(pool),
    });
}

impl AppConnectors {
    /// An app's connectors under `policy`, with this node's own URLs.
    pub(crate) fn new(
        app: Arc<str>,
        policy: ConnectPolicy,
        node_urls: BTreeMap<String, String>,
    ) -> Self {
        Self {
            app,
            policy,
            node_urls,
            endpoints: endpoints::for_url,
            state: Mutex::default(),
            managed: AtomicBool::new(false),
            lease: Arc::default(),
            closed: tokio::sync::watch::Sender::new(false),
            server_text: super::server_error::ServerTextLog::default(),
            #[cfg(test)]
            on_bindings: Mutex::default(),
        }
    }

    /// Whether [`Self::close_all`] ran, and its signal: a transaction
    /// across calls ends on it ([`super::pg_tx`]).
    pub(super) fn closing(&self) -> tokio::sync::watch::Receiver<bool> {
        self.closed.subscribe()
    }

    /// The app's metric labels.
    pub(crate) fn labels(&self) -> Arc<str> {
        Arc::clone(&self.app)
    }

    /// The bindings with a total, in the deployed version.
    pub(crate) fn totals(&self) -> Vec<Total> {
        let state = lock(&self.state);
        state
            .bindings
            .iter()
            .filter_map(|(binding, c)| {
                Some(Total {
                    binding: binding.clone(),
                    total: c.pool_total?,
                    ceiling: self.ceiling(c),
                    shared: c.classes.len() > 1,
                    front: c.classes.contains(crate::actor::FRONT_CLASS),
                })
            })
            .collect()
    }

    /// The bindings with a pool total (ADR 0055) that `class` uses: a move
    /// by load sends its actor only to a node with a claim for each (ADR
    /// 0057, section 3).
    pub(crate) fn totals_of(&self, class: &str) -> Vec<String> {
        lock(&self.state)
            .bindings
            .iter()
            .filter(|(_, c)| {
                c.pool_total.is_some() && c.classes.iter().any(|k| k.as_str() == class)
            })
            .map(|(binding, _)| binding.clone())
            .collect()
    }

    /// The most this node holds for `c`: its `pool` within the node's
    /// per-binding limit.
    fn ceiling(&self, c: &Connection) -> u32 {
        c.pool.min(self.policy.max_per_binding).max(1)
    }

    /// How a checkout on a binding with a total learns whether this node's
    /// lease is valid (a cluster's; set once, and seen by the pools built
    /// before it too).
    pub(crate) fn set_lease_check(&self, check: LeaseCheck) {
        let _ = self.lease.set(check);
    }

    /// From now on a cluster's claims task sets the bounds of the bindings
    /// with a total: one that has none yet holds no more than it holds now
    /// (nothing, at a start) until the task confirms a claim.
    pub(crate) fn claims_managed(&self) {
        self.managed.store(true, Ordering::SeqCst);
        let mut state = lock(&self.state);
        let State {
            bindings, slots, ..
        } = &mut *state;
        for (binding, c) in bindings.iter() {
            if c.pool_total.is_some() {
                let s = slots.entry(binding.clone()).or_default();
                let mut s = lock(&s.state);
                s.bound = Some(s.bound.map_or(s.open, |b| b.min(s.open)));
            }
        }
    }

    /// Sets this node's bound for `binding` (its confirmed claim, ADR
    /// 0055), if the deployed version still gives it a total: checked under
    /// the lock a deploy swaps the bindings under, so a bound computed
    /// before a deploy that dropped the total never lands on it. A lower
    /// bound takes effect at once: no connection is opened past it, the
    /// idle ones past it are closed now, and the ones in use as their calls
    /// end. `false` if the binding has no total (nothing set).
    pub(crate) fn set_bound(&self, binding: &str, bound: u32) -> bool {
        let mut state = lock(&self.state);
        if !state
            .bindings
            .get(binding)
            .is_some_and(|c| c.pool_total.is_some())
        {
            return false;
        }
        let slots = Arc::clone(state.slots.entry(binding.to_owned()).or_default());
        lock(&slots.state).bound = Some(usize::try_from(bound).unwrap_or(usize::MAX));
        if let Some(pool) = state.pools.get(binding) {
            pool.trim();
        }
        drop(state);
        slots.changed.notify_waiters();
        true
    }

    /// This node's bound for `binding`, if it has a total.
    pub(crate) fn bound(&self, binding: &str) -> Option<u32> {
        let state = lock(&self.state);
        let slots = state.slots.get(binding)?;
        let bound = lock(&slots.state).bound?;
        Some(u32::try_from(bound).unwrap_or(u32::MAX))
    }

    /// The connections this node holds for `binding`, every pool
    /// generation together: idle, in use and `closing` (what its claim may
    /// never be below).
    pub(crate) fn held(&self, binding: &str) -> u32 {
        let state = lock(&self.state);
        state.slots.get(binding).map_or(0, |s| {
            u32::try_from(lock(&s.state).open).unwrap_or(u32::MAX)
        })
    }

    /// Waits, up to `limit`, until this node holds no connection for any
    /// binding with a total (idle, in use or `closing`, every generation):
    /// what a clean stop waits for before its `released` write. `false` if
    /// some remain.
    pub(crate) async fn totals_closed(&self, limit: Duration) -> bool {
        let until = Instant::now() + limit;
        loop {
            if self.totals().iter().all(|t| self.held(&t.binding) == 0) {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// This node's lease lapsed (ADR 0055, section 4): every binding with
    /// a total holds a bound of 0, its idle connections closed now and the
    /// rest as their calls end (the actors' events are stopped with the
    /// lease). The claims task raises it again from 0 once the lease is
    /// valid.
    pub(crate) fn lease_lapsed(&self) {
        for total in self.totals() {
            self.set_bound(&total.binding, 0);
        }
    }

    /// Chooses each pool's endpoints with `endpoints` (tests: a kind that
    /// sends each call to an endpoint of its own).
    #[cfg(test)]
    pub(super) fn steering(
        mut self,
        endpoints: fn(&ConnectionUrl, Keys) -> Box<dyn Endpoints>,
    ) -> Self {
        self.endpoints = endpoints;
        self
    }

    /// The deployed version's connections, swapped in with it. A pool
    /// whose binding is gone is retired: it takes no new call and closes
    /// once its calls ended. A changed `pool` or class list applies from
    /// the next call.
    pub(crate) fn set_bindings(&self, bindings: BTreeMap<String, Connection>) {
        #[cfg(test)]
        if let Some(seen) = lock(&self.on_bindings).clone() {
            seen();
        }
        let mut state = lock(&self.state);
        let managed = self.managed.load(Ordering::SeqCst);
        // A binding with a total: outside a cluster the node has it whole
        // (within its ceiling); in one, a total new to it holds no more
        // than what it holds now until the claims task says (ADR 0055,
        // section 6). A binding without one is bounded by `pool` alone.
        for (binding, c) in &bindings {
            let ceiling = self.ceiling(c);
            let s = Arc::clone(state.slots.entry(binding.clone()).or_default());
            let mut s = lock(&s.state);
            s.bound = match c.pool_total {
                None => None,
                Some(total) if !managed => {
                    Some(usize::try_from(total.min(ceiling)).unwrap_or(usize::MAX))
                }
                // Still a total: the claims task's bound stays.
                Some(_)
                    if state
                        .bindings
                        .get(binding)
                        .is_some_and(|old| old.pool_total.is_some()) =>
                {
                    Some(s.bound.unwrap_or(s.open))
                }
                // A total new to it (added, or back after the binding lost
                // it or left the version): what it holds now, never more.
                Some(_) => Some(s.open),
            };
        }
        // A binding gone from the version keeps no bound for a later one.
        for (binding, s) in &state.slots {
            if !bindings.contains_key(binding) {
                lock(&s.state).bound = None;
            }
        }
        state.bindings = bindings;
        // A binding whose `allow-connection` changed (#627): its pool is
        // revoked now, not at its next call, so nothing of it (a lent
        // transaction, a sentinel question, a connect under way) reaches a
        // server the new list may leave out.
        let changed: Vec<String> = state
            .pools
            .iter()
            .filter(|(b, pool)| {
                state.bindings.get(*b).is_some_and(|c| {
                    pool.keys.allow_connection
                        != crate::apps::allow_connection_text(&c.allow_connection)
                })
            })
            .map(|(b, _)| b.clone())
            .collect();
        for binding in changed {
            if let Some(pool) = state.pools.remove(&binding) {
                pool.revoke();
                retire_kept(&mut state.retired, &binding, &pool);
            }
        }
        // And the pools retired before (a rotated URL, a binding that
        // left the version) that still lend a transaction or run a call:
        // revoked whenever their list is not the binding's new one.
        let State {
            bindings, retired, ..
        } = &mut *state;
        retired.retain(|r| {
            if r.gone() {
                return false;
            }
            // A binding that left the version keeps its old pools' terms
            // (ADR 0032, amendment "pool follow-ups"): its list did not
            // change, it went.
            let same = bindings
                .get(&r.binding)
                .is_none_or(|c| r.allow == crate::apps::allow_connection_text(&c.allow_connection));
            if !same {
                r.revoke();
            }
            true
        });
        let gone: Vec<String> = state
            .pools
            .keys()
            .filter(|b| !state.bindings.contains_key(*b))
            .cloned()
            .collect();
        for binding in gone {
            if let Some(pool) = state.pools.remove(&binding) {
                retire_kept(&mut state.retired, &binding, &pool);
            }
        }
    }

    /// The app's secrets changed: a binding whose URL changed gets a new
    /// pool at its next call, and the old one is retired; one whose URL
    /// stayed keeps its pool.
    pub(crate) fn set_sealed(&self, sealed: BTreeMap<String, String>) {
        let mut state = lock(&self.state);
        state.sealed = sealed;
        let mut stale = Vec::new();
        for (binding, pool) in &state.pools {
            let url = self.node_urls.get(binding).or(state.sealed.get(binding));
            if url.is_none_or(|u| parse_connection_url(binding, u).ok().as_ref() != Some(&pool.url))
            {
                stale.push(binding.clone());
            }
        }
        for binding in stale {
            if let Some(pool) = state.pools.remove(&binding) {
                retire_kept(&mut state.retired, &binding, &pool);
            }
            state.warned.remove(&binding);
        }
    }

    /// Closes every pool (the app's tombstone, or the service stopping):
    /// their idle connections at once, the ones in use as their calls end,
    /// and the transactions across calls they lent at once, each rolled
    /// back and a statement running in one cancelled (ADR 0032, section 7;
    /// #631).
    pub(crate) fn close_all(&self) {
        self.closed.send_replace(true);
        let mut state = lock(&self.state);
        for (_, pool) in state.pools.drain() {
            pool.retire();
        }
        // A binding with a total holds nothing more: no claim to keep.
        for (binding, c) in &state.bindings {
            if c.pool_total.is_some()
                && let Some(s) = state.slots.get(binding)
            {
                lock(&s.state).bound = Some(0);
            }
        }
    }

    /// `binding`'s `allow-connection` in the deployed version, as a
    /// manifest line writes it (tests).
    #[cfg(test)]
    pub(crate) fn allow_connection_of(&self, binding: &str) -> Option<String> {
        lock(&self.state)
            .bindings
            .get(binding)
            .map(|c| crate::apps::allow_connection_text(&c.allow_connection))
    }

    /// The `binding` label for `name`: itself if the deployed version
    /// declares it, else one fixed label (ADR 0032, section 9).
    fn label<'a>(&self, name: &'a str) -> &'a str {
        if lock(&self.state).bindings.contains_key(name) {
            name
        } else {
            UNDECLARED
        }
    }

    /// The binding's pool and caps for `class`, or why the call is refused.
    fn pool_for(
        &self,
        class: &str,
        binding: &str,
        kind: ConnectionKind,
    ) -> Result<(Arc<Pool>, Connection), Failure> {
        if self.policy.trial {
            return Err(Failure::NotAllowed(crate::egress::TRIAL_DENIED.into()));
        }
        let mut state = lock(&self.state);
        let Some(connection) = state.bindings.get(binding).cloned() else {
            return Err(Failure::NotAllowed(format!(
                "no connection named {binding} in the deployed version"
            )));
        };
        if !connection.classes.contains(class) {
            return Err(Failure::NotAllowed(format!(
                "class {class} is not listed for connection {binding}"
            )));
        }
        if connection.kind != kind.name() {
            return Err(Failure::NotAllowed(format!(
                "connection {binding} is of kind {}, not {}",
                connection.kind,
                kind.name()
            )));
        }
        let Some(url) = self
            .node_urls
            .get(binding)
            .or(state.sealed.get(binding))
            .cloned()
        else {
            if state.warned.insert(binding.to_owned()) {
                tracing::warn!(app = %self.app, binding, "connection {binding} has no URL: its calls fail until one is set (`wasmkeep secrets set --connection {binding}`)");
            }
            return Err(Failure::NotAllowed(format!(
                "connection {binding} has no URL"
            )));
        };
        let url = parse_connection_url(binding, &url).map_err(|e| {
            if state.warned.insert(binding.to_owned()) {
                tracing::warn!(app = %self.app, binding, "{e}");
            }
            Failure::NotAllowed(format!("connection {binding}: its URL is refused"))
        })?;
        if url.kind != kind {
            if state.warned.insert(binding.to_owned()) {
                tracing::warn!(app = %self.app, binding, "connection {binding}: its URL is not a {} URL", kind.name());
            }
            return Err(Failure::NotAllowed(format!(
                "connection {binding}: its URL is not a {} URL",
                kind.name()
            )));
        }
        let size = usize::try_from(connection.pool.min(self.policy.max_per_binding))
            .unwrap_or(1)
            .max(1);
        // Each class of a shared binding holds at most `pool - 1`: a pool
        // of 1 after the node's limit would leave a class none, or let one
        // take it whole.
        if size < 2 && connection.classes.len() > 1 {
            return Err(Failure::NotAllowed(format!(
                "connection {binding}: a pool of 1 cannot be shared by several classes"
            )));
        }
        let keys = Keys::of(&connection);
        if let Some(pool) = state.pools.get(binding)
            && pool.url == url
            && pool.size == size
            && pool.keys == keys
        {
            return Ok((Arc::clone(pool), connection));
        }
        let slots = Arc::clone(state.slots.entry(binding.to_owned()).or_default());
        let pool = Pool::new(
            Arc::clone(&self.app),
            binding,
            (self.endpoints)(&url, keys.clone()),
            (url, keys),
            size,
            self.policy.max_call + Duration::from_secs(1),
            // Every socket of the pool is dialled under the binding's own
            // `allow-connection` as well as the node's policy (#627).
            self.policy.scoped(binding, &connection.allow_connection),
            slots,
            Arc::clone(&self.lease),
        );
        if let Some(old) = state.pools.insert(binding.to_owned(), Arc::clone(&pool)) {
            retire_kept(&mut state.retired, binding, &old);
        }
        // Its breaker shown closed once its predecessor's is no longer.
        pool.breaker.show();
        Ok((pool, connection))
    }

    /// Runs one call for `class`, whose event's calls must end by
    /// `deadline`: refused, run, and counted.
    pub(crate) async fn call(
        &self,
        class: &str,
        deadline: Instant,
        binding: &str,
        work: Work,
        timeout_ms: Option<u32>,
    ) -> Result<Answer, Failure> {
        let started = std::time::Instant::now();
        let label = self.label(binding);
        let kind = work.kind().name();
        // A call dropped before it answered (its event was stopped) is
        // still counted: as an unknown outcome, which it is.
        let mut record = Recorded {
            app: &self.app,
            binding: label,
            kind,
            started,
            outcome: None,
        };
        let mut span = crate::traces::connect(label, kind);
        let result = span
            .run(self.run(class, deadline, binding, work, timeout_ms, started))
            .await;
        let outcome = match &result {
            Ok(_) => "ok",
            Err(f) => f.outcome(),
        };
        span.attribute("outcome", outcome);
        record.outcome = Some(outcome);
        drop(record);
        if let Err(f) = &result {
            crate::metrics::connect_error(&self.app, label, kind, f.error_kind());
            self.log_server_error(f, label);
        }
        result
    }

    /// Runs one call of a transaction across calls (`begin`, a statement,
    /// `commit`), counted as [`Self::call`] counts its own: when it ends,
    /// or as `unknown_outcome` when it is dropped first (its event cut at
    /// its wall time, #631), and inside a `connect` span.
    pub(super) async fn counted<T>(
        &self,
        binding: &str,
        call: impl std::future::Future<Output = Result<T, Failure>>,
    ) -> Result<T, Failure> {
        let (label, kind) = (self.label(binding), ConnectionKind::Postgres.name());
        let mut record = Recorded {
            app: &self.app,
            binding: label,
            kind,
            started: std::time::Instant::now(),
            outcome: None,
        };
        let mut span = crate::traces::connect(label, kind);
        let result = span.run(call).await;
        let outcome = match &result {
            Ok(_) => "ok",
            Err(f) => f.outcome(),
        };
        span.attribute("outcome", outcome);
        record.outcome = Some(outcome);
        drop(record);
        if let Err(f) = &result {
            crate::metrics::connect_error(&self.app, label, kind, f.error_kind());
            self.log_server_error(f, label);
        }
        result
    }

    /// Logs a SQL server's error text for the operator, within the app's
    /// budget and the process's (#608); `label` is the binding's metrics
    /// label. The password was replaced where the call ran, with its own
    /// pool's ([`Failure::redact`]).
    pub(crate) fn log_server_error(&self, failure: &Failure, label: &str) {
        self.server_text.log(failure, &self.app, label);
    }

    fn s3_log<'a>(&'a self, binding: &'a str) -> s3::Log<'a> {
        s3::Log {
            server: &self.server_text,
            app: &self.app,
            binding,
        }
    }

    /// How long a `begin` on `binding` waited for its connection.
    pub(super) fn begin_waited(&self, binding: &str, waited: Duration) {
        crate::metrics::connect_begin_wait(&self.app, self.label(binding), waited);
    }

    /// A transaction on `binding` rolled back, for `reason`.
    pub(super) fn rolled_back(&self, binding: &str, reason: &str) {
        crate::metrics::connect_rollback(&self.app, self.label(binding), reason);
    }

    /// The node's budget of calls in flight, and this app's part of it,
    /// for one call of a transaction: held until its answer is read.
    pub(super) fn budget(&self) -> Result<CallBudget, Failure> {
        let Ok(node) = Arc::clone(&self.policy.calls).try_acquire_owned() else {
            return Err(Failure::Unavailable("node busy".into()));
        };
        let Ok(app) = Arc::clone(&self.policy.app_calls).try_acquire_owned() else {
            return Err(Failure::Unavailable("node busy".into()));
        };
        Ok(CallBudget(node, app))
    }

    /// Lends a PostgreSQL connection of `binding` to a transaction of
    /// `class` (ADR 0032, section 6): refused on a `read-only` binding
    /// before anything is sent; else a connection taken as a call takes
    /// one, within the call, transaction and event deadlines, once the
    /// binding has a connection it may lend. The binding's connection
    /// line, and the call's budget, come with it.
    pub(super) async fn lend(
        &self,
        class: &str,
        deadline: Instant,
        binding: &str,
        timeout_ms: Option<u32>,
    ) -> Result<(Lent, Connection, CallBudget, Instant, Instant), Failure> {
        let started = Instant::now();
        let (pool, connection) = self.pool_for(class, binding, ConnectionKind::Postgres)?;
        if connection.read_only {
            return Err(Failure::NotAllowed(format!(
                "connection {binding} is read-only: a transaction is refused"
            )));
        }
        let now = Instant::now();
        if deadline <= now {
            return Err(Failure::Timeout);
        }
        let asked = timeout_ms.map_or(DEFAULT_TIMEOUT, |ms| Duration::from_millis(u64::from(ms)));
        if asked.is_zero() {
            return Err(Failure::Timeout);
        }
        let tx_deadline = deadline.min(started + connection.transaction_timeout());
        let end = tx_deadline.min(now + asked);
        // The binding's breaker: refused at once while it is open, as a
        // call is; its probe goes with the lend, for `BEGIN` to decide.
        let probe = pool.admit()?;
        if pool.cap_now() == 0 {
            crate::metrics::connect_no_share(&self.app, binding);
            return Err(Failure::Unavailable(NO_SHARE.into()));
        }
        let budget = self.budget()?;
        let wait = end.min(now + MAX_WAIT);
        // A connection the binding may lend: the others' transactions
        // never hold its last one. Its waiters count as the pool's do: at
        // most `4 x pool`.
        let busy = || {
            Failure::Unavailable(
                "pool busy: the binding's transactions hold every connection they may".into(),
            )
        };
        let lendable = match Arc::clone(&pool.lendable).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let waiters = pool.lend_waiting.fetch_add(1, Ordering::SeqCst);
                let _leave = LendWaiter(&pool.lend_waiting);
                if waiters >= 4 * pool.cap_now() {
                    return Err(busy());
                }
                let Ok(Ok(permit)) =
                    tokio::time::timeout_at(wait, Arc::clone(&pool.lendable).acquire_owned()).await
                else {
                    crate::metrics::connect_pool_wait(&self.app, binding, started.elapsed());
                    return Err(busy());
                };
                permit
            }
        };
        // At most the node's bound less one lent at once (one, for a bound
        // of 1), every generation together: a bound lowered under a total
        // lends no more until enough transactions ended.
        let lent_slot = loop {
            let changed = pool.slots.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(slot) = LentSlot::take(&pool.slots, pool.cap_now()) {
                break slot;
            }
            if tokio::time::timeout_at(wait, changed).await.is_err() {
                return Err(busy());
            }
        };
        let work = Work::Exec(Statement {
            sql: String::new(),
            params: Vec::new(),
            rows: false,
        });
        let to_try = pool.endpoints.to_try(&pool.url, &work);
        let multi = connection.classes.len() > 1;
        let lease = pool
            .checkout(
                class,
                multi,
                wait,
                &work,
                to_try.first(),
                probe.as_ref().map(|p| p.trip),
            )
            .await;
        crate::metrics::connect_pool_wait(&self.app, binding, started.elapsed());
        let conn = match lease? {
            Lease::Idle(conn) => *conn,
            Lease::New(coming) => {
                // The connect owns the slot until it hands the connection
                // over, as for a call ([`Self::piece`]).
                let (_task, mut waiting) = start_opening(&pool, class, to_try, coming);
                let opened = match waiting.rx.as_mut() {
                    Some(rx) => tokio::time::timeout_at(end, rx).await,
                    None => return Err(Failure::Unavailable(CONNECT_FAILED.into())),
                };
                match opened {
                    Ok(Ok(Ok(conn))) => {
                        waiting.rx = None;
                        conn
                    }
                    Ok(Ok(Err(failure))) => return Err(failure),
                    Ok(Err(_)) => return Err(Failure::Unavailable(CONNECT_FAILED.into())),
                    Err(_) => return Err(Failure::Unavailable("no connection in time".into())),
                }
            }
        };
        crate::metrics::connect_lent(&pool.app, &pool.binding, 1);
        let lent = Lent {
            pool,
            class: class.to_owned(),
            conn: Some(conn),
            busy: false,
            poisoned: false,
            _lendable: lendable,
            _lent: lent_slot,
            probe,
            own_end: now + asked,
        };
        Ok((lent, connection, budget, end, tx_deadline))
    }

    async fn run(
        &self,
        class: &str,
        deadline: Instant,
        binding: &str,
        work: Work,
        timeout_ms: Option<u32>,
        started: std::time::Instant,
    ) -> Result<Answer, Failure> {
        let kind = work.kind();
        let (pool, connection) = self.pool_for(class, binding, kind)?;
        // A `read-only` binding: nothing that writes by its kind is sent,
        // nor connected for (`query` runs read-only on the server).
        if connection.read_only && work.writes() {
            return Err(Failure::NotAllowed(format!(
                "connection {binding} is read-only: exec and batch are refused"
            )));
        }
        check_request(&work)?;
        if work.is_empty_list() {
            return Ok(match work {
                Work::Batch(_) => Answer::Batch(Vec::new()),
                Work::Mysql(_) => Answer::Mysql(mysql::Answer::Batch(Vec::new())),
                _ => Answer::Replies(Vec::new()),
            });
        }
        let expired = || {
            if kind == ConnectionKind::S3 {
                Failure::Unavailable("no time left".into())
            } else {
                Failure::Timeout
            }
        };
        let now = Instant::now();
        if deadline <= now {
            return Err(expired());
        }
        let default = match kind {
            ConnectionKind::Postgres | ConnectionKind::Mysql | ConnectionKind::S3 => {
                DEFAULT_TIMEOUT
            }
            ConnectionKind::Redis | ConnectionKind::Nats => DEFAULT_REDIS_TIMEOUT,
        };
        let asked = timeout_ms.map_or(default, |ms| Duration::from_millis(u64::from(ms)));
        // No time asked for: nothing is sent.
        if asked.is_zero() {
            return Err(expired());
        }
        let end = deadline.min(now + asked);
        // The call's own timeout is what ends it, not the event's
        // deadline: only then is a silent timeout the server's.
        let own = now + asked <= deadline;
        // The binding's breaker: while it is open the call answers
        // `unavailable` at once, dialling and sending nothing; half-open,
        // this call may be its probe, released however it ends.
        // No share: nothing is asked of anyone, a sentinel included.
        if pool.cap_now() == 0 {
            crate::metrics::connect_no_share(&self.app, binding);
            return Err(Failure::Unavailable(NO_SHARE.into()));
        }
        let probe = pool.admit()?;
        // The probe's connect is not held back by the backoff, once per
        // opening of the breaker (#637).
        let probing = probe.as_ref().map(|p| p.trip);
        // The node's budget, from asking for a connection until the answer
        // is read.
        let Ok(_node) = Arc::clone(&self.policy.calls).try_acquire_owned() else {
            return Err(Failure::Unavailable("node busy".into()));
        };
        // This app's part of it, in a process serving several (ADR 0038):
        // one app cannot take the others' calls.
        let Ok(_app) = Arc::clone(&self.policy.app_calls).try_acquire_owned() else {
            return Err(Failure::Unavailable("node busy".into()));
        };
        if let Work::S3(request) = &work {
            request.admit(&connection)?;
            let target = pool
                .url
                .s3
                .as_ref()
                .ok_or_else(|| Failure::Unavailable(CONNECT_FAILED.into()))?;
            // Even during a rotation, a probe shares the binding's limit
            // with requests still running on the previous URL.
            let slot = || async {
                let lease = pool
                    .checkout(
                        class,
                        connection.classes.len() > 1,
                        end.min(Instant::now() + MAX_WAIT),
                        &work,
                        pool.url.hosts.first(),
                        probing,
                    )
                    .await?;
                drop(lease);
                Ok(SlotGuard {
                    pool: Arc::clone(&pool),
                    class: class.to_owned(),
                    armed: true,
                    coming: None,
                })
            };
            if let Err(e) = s3::checked(
                &pool.bucket_checked,
                &pool.policy,
                target,
                end,
                Some(self.s3_log(binding)),
                slot,
            )
            .await
            {
                if matches!(e, Failure::Unavailable(_)) {
                    pool.unanswered();
                }
                return Err(e);
            }
            if pool.retired.load(Ordering::SeqCst) {
                return Err(Failure::Unavailable("pool retired".into()));
            }
            if let Some(link) = request.link(target, &pool.policy, end).await? {
                // The secret can change during the signing address lookup.
                if pool.retired.load(Ordering::SeqCst) {
                    return Err(Failure::Unavailable("pool retired".into()));
                }
                pool.answered();
                return Ok(Answer::S3(link));
            }
        }
        // A Redis cluster binding: the call is routed by slot and sent a
        // piece at a time, each piece through `piece` below, all under the
        // call's one deadline, its one place in the node's budget, and the
        // one count and span of `call`.
        if let Some(topology) = pool.endpoints.cluster() {
            let call = redis::cluster::Call {
                topology,
                policy: &pool.policy,
                url: &pool.url,
                caps: (connection.max_rows, connection.max_bytes),
                end,
                binding,
            };
            let answer = redis::cluster::run(call, work, |w, caps| {
                self.piece(
                    &pool,
                    &connection,
                    class,
                    binding,
                    (end, own, caps, probing),
                    std::time::Instant::now(),
                    w,
                )
            })
            .await;
            pool.topology_changes(topology);
            return answer;
        }
        let caps = (connection.max_rows, connection.max_bytes);
        // A Redis Sentinel binding: the primary is asked of the sentinels
        // (and checked against the policy) before the call, and asked
        // again after a call that met trouble on it.
        if let Some(primary) = pool.endpoints.sentinel() {
            let ask = redis::sentinel::Ask {
                policy: &pool.policy,
                url: &pool.url,
                end,
            };
            let answer = redis::sentinel::run(primary, ask, || {
                self.piece(
                    &pool,
                    &connection,
                    class,
                    binding,
                    (end, own, caps, probing),
                    started,
                    work,
                )
            })
            .await;
            // No sentinel named a primary is not counted: that answer also
            // stands for sentinels refused by the allowlist, TLS or their
            // login, and is repeated from cache. The primary's own connects
            // and silent calls are.
            return answer;
        }
        self.piece(
            &pool,
            &connection,
            class,
            binding,
            (end, own, caps, probing),
            started,
            work,
        )
        .await
    }

    /// A call, or one piece of a cluster call: a connection of `pool`
    /// that serves `work` (idle, or opened), `work` run on it before
    /// `end` under the answer's `caps` (rows or nodes, bytes; a cluster
    /// pipeline's part gets what its earlier parts left), and the
    /// connection back to the pool or closed.
    #[expect(
        clippy::too_many_arguments,
        reason = "the call's own state, passed down"
    )]
    async fn piece(
        &self,
        pool: &Arc<Pool>,
        connection: &Connection,
        class: &str,
        binding: &str,
        (end, own, caps, probe): (Instant, bool, (u64, u64), Option<u64>),
        started: std::time::Instant,
        work: Work,
    ) -> Result<Answer, Failure> {
        let pool = Arc::clone(pool);
        let kind = work.kind();
        let now = Instant::now();
        let multi = connection.classes.len() > 1;
        // Where a new connection would go, asked once per call: with
        // nowhere, the call takes an idle connection or nothing, and never
        // closes another endpoint's for room.
        let to_try = pool.endpoints.to_try(&pool.url, &work);
        let lease = pool
            .checkout(
                class,
                multi,
                end.min(now + MAX_WAIT),
                &work,
                to_try.first(),
                probe,
            )
            .await;
        crate::metrics::connect_pool_wait(&self.app, binding, started.elapsed());
        let lease = lease?;
        let mut call = InFlight {
            pool: Arc::clone(&pool),
            class: class.to_owned(),
            conn: None,
            sent: false,
            committing: false,
            executed: false,
            phase: redis::Phase::Idle,
            settled: false,
            finished: false,
        };
        match lease {
            Lease::Idle(conn) => call.conn = Some(*conn),
            Lease::New(coming) => {
                // The connect runs on its own, under its own connect timeout,
                // and owns the slot until it hands the connection over: a
                // call whose deadline comes first answers `unavailable`, and
                // the connection, once open, goes idle for the next call. A
                // deadline cut is never counted as a failed connect.
                call.finished = true;
                let (_task, mut waiting) = start_opening(&pool, class, to_try, coming);
                let opened = match waiting.rx.as_mut() {
                    Some(rx) => tokio::time::timeout_at(end, rx).await,
                    None => return Err(Failure::Unavailable(CONNECT_FAILED.into())),
                };
                match opened {
                    Ok(Ok(Ok(conn))) => {
                        waiting.rx = None;
                        call.finished = false;
                        call.conn = Some(conn);
                    }
                    Ok(Ok(Err(failure))) => return Err(failure),
                    Ok(Err(_)) => return Err(Failure::Unavailable(CONNECT_FAILED.into())),
                    Err(_) => return Err(Failure::Unavailable("no connection in time".into())),
                }
            }
        }
        if Instant::now() >= end {
            call.finish(true);
            return Err(Failure::Unavailable("no connection in time".into()));
        }
        // Only the S3 client knows when the first write left. Let it
        // classify the deadline too. Never race it with a second timer.
        if let Work::S3(request) = work {
            let Some(Link::S3(conn)) = call.conn.as_mut().map(|c| &mut c.link) else {
                return Err(Failure::Unavailable(CONNECT_FAILED.into()));
            };
            let result = request
                .run(conn, end, caps, &pool.policy, self.s3_log(binding))
                .await;
            let reusable = conn.reusable();
            // Running out of local bytes says nothing about the endpoint.
            if matches!(result, Err(s3::Error::Busy)) {
                call.finish(reusable);
                return Err(s3::Error::Busy.into());
            }
            let result = result.map_err(Failure::from);
            if !reusable && matches!(result, Err(Failure::Unknown(_) | Failure::Unavailable(_))) {
                pool.unanswered();
            } else {
                pool.answered();
            }
            call.finish(reusable);
            return result.map(Answer::S3);
        }
        // What the server sent so far, and since when the call runs: a
        // timeout with nothing heard back is a failure for the breaker.
        let heard = call
            .conn
            .as_ref()
            .map(|c| (Arc::clone(&c.heard), c.heard.load(Ordering::Relaxed)));
        let since = Instant::now();
        let mut ran = tokio::time::timeout_at(end, call.run(&work, caps, end)).await;
        if let Ok(Ok((Err(f), _))) = &mut ran {
            f.redact(&pool.url.password);
        }
        // The Redis server's error texts this call handed on in the node's
        // words (#808), however it ended: to the log, with the password of
        // the pool it ran on replaced.
        if let Some(Link::Redis(conn)) = call.conn.as_mut().map(|c| &mut c.link) {
            for mut e in conn.take_server_texts() {
                e.redact(&pool.url.password);
                self.server_text
                    .log_redis(&e, &self.app, self.label(binding));
            }
        }
        match &ran {
            Ok(Ok(_)) => pool.answered(),
            Err(_) if own && call.sent && silent(heard.as_ref(), since) => pool.unanswered(),
            _ => {}
        }
        match ran {
            Err(_) | Ok(Err(ReadError::Expired)) => {
                let (sent, committing) = (call.sent, call.committing);
                call.abandon();
                Err(if committing {
                    // Its COMMIT may have left: the batch may be kept, as
                    // when the answer is lost (#608).
                    Failure::Unknown(
                        "COMMIT got no answer in time: the batch may have been kept".into(),
                    )
                } else if sent {
                    Failure::Timeout
                } else {
                    Failure::Unavailable("no connection in time".into())
                })
            }
            Ok(Ok((answer, reusable))) => {
                // The answer is final. Cleanup cannot change it or justify
                // cancelling a statement that has already finished.
                call.sent = false;
                if let Some(conn) = &call.conn {
                    pool.endpoints.observe(conn);
                }
                let reusable = reusable
                    && matches!(tokio::time::timeout_at(end, call.cleanup()).await, Ok(true));
                call.finish(reusable);
                answer
            }
            // A Redis connection that broke before a byte of the call
            // left (a sentinel binding's check of its server's role):
            // nothing of it ran.
            Ok(Err(_)) if kind == ConnectionKind::Redis && !call.sent => {
                call.abandon();
                Err(Failure::Unavailable(
                    "the connection broke before the call was sent".into(),
                ))
            }
            Ok(Err(e)) if kind == ConnectionKind::Redis => {
                let phase = call.phase;
                // The server closed it, or was sending a single command's
                // answer when it passed a cap: nothing of this call still
                // runs there. A pipeline's later commands, or a block whose
                // `EXEC` was not yet read, may.
                call.settled = matches!(e, ReadError::Broken)
                    || (matches!(e, ReadError::TooLarge) && matches!(work, Work::Command(_)));
                call.abandon();
                Err(redis_failure(&e, &work, phase))
            }
            // A MySQL connection that broke before a statement's execution
            // left (at its prepare: a stale idle connection the server had
            // closed): nothing of the call ran (#608).
            Ok(Err(ReadError::Broken)) if kind == ConnectionKind::Mysql && !call.executed => {
                call.abandon();
                Err(Failure::Unavailable(
                    "the connection broke before the statement ran".into(),
                ))
            }
            Ok(Err(e)) => {
                let committing = call.committing;
                call.abandon();
                Err(match e {
                    // Once COMMIT may have left, nothing promises the batch
                    // was not kept.
                    _ if committing => Failure::Unknown(
                        "the answer to COMMIT was lost: the batch may have been kept".into(),
                    ),
                    ReadError::Expired => Failure::Timeout,
                    ReadError::TooLarge => Failure::TooLarge,
                    ReadError::Broken if work.is_batch() => {
                        Failure::Unknown(
                            "the connection broke before COMMIT was sent: the server rolls the batch back"
                                .into(),
                        )
                    }
                    ReadError::Broken => Failure::Unknown("the connection broke".into()),
                    ReadError::Protocol => {
                        Failure::Unknown("the server's answer did not follow the protocol".into())
                    }
                })
            }
        }
    }
}

/// Why a connect gave no connection.
enum OpenError {
    /// The node's connector sockets are all in use: not the server's fault,
    /// and no backoff.
    Busy,
    /// The connect failed.
    Failed(ConnectFailure),
}

impl From<ConnectFailure> for OpenError {
    fn from(f: ConnectFailure) -> Self {
        Self::Failed(f)
    }
}

/// Spawns the connect for a slot of `pool` that `class` holds: the task,
/// and what the call waits on. The slot's guard is built here and moved
/// into the task, so a task dropped before its first poll (aborted, or the
/// runtime shutting down) still frees the slot.
fn start_opening(
    pool: &Arc<Pool>,
    class: &str,
    to_try: Vec<Endpoint>,
    coming: Busy,
) -> (tokio::task::JoinHandle<()>, Opening) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    // The pool's own policy: the node's, narrowed to the binding (#627).
    let (policy, task_pool) = (pool.policy.clone(), Arc::clone(pool));
    let task = spawn_holding_slot(pool, class, coming, move |slot| {
        opening(policy, task_pool, to_try, slot, tx)
    });
    let waiting = Opening {
        rx: Some(rx),
        pool: Arc::clone(pool),
        class: class.to_owned(),
    };
    (task, waiting)
}

/// Spawns `body` with the guard of the slot `class` holds in `pool`, built
/// before the spawn and moved into the task: however the task ends
/// (finished, panicked, aborted, never polled, or dropped with its
/// runtime), the slot is freed unless `body` disarmed it.
fn spawn_holding_slot<F, Fut>(
    pool: &Arc<Pool>,
    class: &str,
    coming: Busy,
    body: F,
) -> tokio::task::JoinHandle<()>
where
    F: FnOnce(SlotGuard) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let slot = SlotGuard {
        pool: Arc::clone(pool),
        class: class.to_owned(),
        armed: true,
        coming: Some(coming),
    };
    tokio::spawn(body(slot))
}

/// A connect on its own, holding a slot of `pool` for `class`: hands the
/// connection to the call waiting for it, or puts it idle when that call
/// has gone; on a failure, frees the slot and counts the failure.
///
/// `slot` frees the slot (and the binding's one attempt while failing)
/// however the task ends, a panic, a cancelled task or one never polled
/// included; it is disarmed once the slot passed to the caller or went
/// back to the pool.
async fn opening(
    policy: ConnectPolicy,
    pool: Arc<Pool>,
    to_try: Vec<Endpoint>,
    mut slot: SlotGuard,
    tx: tokio::sync::oneshot::Sender<Result<Conn, Failure>>,
) {
    let class = slot.class.clone();
    match open(&policy, &pool, &to_try).await {
        Ok(mut conn) => {
            conn.busy = Some(Busy::new(&pool.busy_at, conn.at.clone()));
            slot.coming = None;
            pool.connected(&conn.at);
            slot.armed = false;
            if let Err(Ok(conn)) = tx.send(Ok(conn)) {
                pool.release(&class, Some(conn));
            }
        }
        Err(OpenError::Busy) => {
            drop(slot);
            let _ = tx.send(Err(Failure::Unavailable("node busy".into())));
        }
        Err(OpenError::Failed(why)) => {
            pool.failed_connect(why);
            drop(slot);
            // Refused by the binding's own `allow-connection` (#627): a
            // setting of the app's, not a server's state, so it is named
            // (never the address). Nothing was opened, so it says nothing
            // of which addresses answer.
            let failure = if why == ConnectFailure::OutsideBinding {
                Failure::NotAllowed(outside_binding(&pool.binding, "its URL names a server"))
            } else {
                Failure::Unavailable(CONNECT_FAILED.into())
            };
            let _ = tx.send(Err(failure));
        }
    }
}

/// What a call answers when the binding's own `allow-connection` refused
/// the server `what` names (#627): the binding and the key, never the
/// address.
pub(super) fn outside_binding(binding: &str, what: &str) -> String {
    format!(
        "connection {binding}: {what} outside the binding's allow-connection: nothing was sent \
         to it"
    )
}

/// The half-open breaker's one call through: dropped without a verdict
/// (refused by the pool, cut by its deadline, its event stopped, a
/// panic), it lets the next call probe, so a binding never stays refused
/// for want of an answer.
pub(super) struct Probe {
    pool: Arc<Pool>,
    epoch: u64,
    /// The breaker's opening it probes: its connect skips the backoff
    /// once per opening ([`Pool::checkout`]).
    trip: u64,
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.pool.breaker.release(self.epoch);
    }
}

/// Whether a call sent at `since` with `heard` at `before` timed out
/// without its server sending anything back, for at least [`SILENCE`]:
/// a failure for the breaker.
fn silent(heard: Option<&(Arc<AtomicU64>, u64)>, since: Instant) -> bool {
    heard.is_some_and(|(h, before)| h.load(Ordering::Relaxed) == *before)
        && since.elapsed() >= SILENCE
}

/// A pool slot a task holds: freed when the task ends without handing it on.
struct SlotGuard {
    pool: Arc<Pool>,
    class: String,
    armed: bool,
    /// The connection it opens, counted at the endpoint it goes to first.
    coming: Option<Busy>,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        // Before the slot is freed, which wakes the calls that wait for it.
        self.coming = None;
        if self.armed {
            lock(&self.pool.state).attempting = false;
            self.pool.release(&self.class, None);
        }
    }
}

/// A `closing` slot a task holds: freed when the task ends, however.
struct ClosingGuard {
    pool: Arc<Pool>,
    class: String,
}

impl Drop for ClosingGuard {
    fn drop(&mut self) {
        self.pool.closed(&self.class);
    }
}

/// A call waiting for its connect. Dropped (its deadline passed, or its
/// event was stopped) after the connection was sent but before it was
/// taken, it puts the connection idle, so the slot is never lost.
struct Opening {
    rx: Option<tokio::sync::oneshot::Receiver<Result<Conn, Failure>>>,
    pool: Arc<Pool>,
    class: String,
}

impl Drop for Opening {
    fn drop(&mut self) {
        if let Some(mut rx) = self.rx.take() {
            rx.close();
            if let Ok(Ok(conn)) = rx.try_recv() {
                self.pool.release(&self.class, Some(conn));
            }
        }
    }
}

/// Opens one connection for `pool` under its own connect timeout, to the
/// first endpoint of `to_try` that opens and that the pool's kind accepts:
/// a socket of the node's connector budget, then for each endpoint in turn
/// an equal share of the time left, its addresses checked by the policy,
/// TLS verified against its own name unless plain, authentication.
async fn open(policy: &ConnectPolicy, pool: &Pool, to_try: &[Endpoint]) -> Result<Conn, OpenError> {
    // Held by the connection for its life, through `closing`.
    let Ok(socket) = Arc::clone(&policy.sockets).try_acquire_owned() else {
        return Err(OpenError::Busy);
    };
    let own = pool
        .url
        .connect_timeout
        .filter(|s| *s > 0)
        .map_or(CONNECT_TIMEOUT, |s| Duration::from_secs(s.min(60)));
    let deadline = Instant::now() + own;
    // The cause logged and counted: the first that says more than
    // `failed` (a refusal by the policy, TLS, authentication). A host the
    // binding's own `allow-connection` refused is the cause only when
    // every host tried was (#627): one outside the list beside one that is
    // down is an outage, not a refusal.
    let mut cause: Option<ConnectFailure> = None;
    let mut outside = 0usize;
    for (i, at) in to_try.iter().enumerate() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        // One endpoint that never answers cannot spend the whole connect.
        let left = u32::try_from(to_try.len() - i).unwrap_or(u32::MAX);
        let until = now + (deadline - now) / left;
        let why = match open_one(policy, pool, at, until).await {
            Ok(mut conn) if pool.endpoints.accept(&conn, i) => {
                conn.hold(socket);
                return Ok(conn);
            }
            // Not the right endpoint: closed, and the next is tried.
            Ok(_) => ConnectFailure::Failed,
            Err(why) => why,
        };
        if why == ConnectFailure::OutsideBinding {
            outside += 1;
            continue;
        }
        if cause.is_none_or(|c| c == ConnectFailure::Failed) {
            cause = Some(why);
        }
    }
    if outside > 0 && outside == to_try.len() {
        return Err(OpenError::Failed(ConnectFailure::OutsideBinding));
    }
    Err(OpenError::Failed(cause.unwrap_or(ConnectFailure::Failed)))
}

/// Opens one connection to `at` before `deadline`: its addresses resolved
/// and checked by the policy, TLS verified against its name unless plain,
/// the kind's handshake.
async fn open_one(
    policy: &ConnectPolicy,
    pool: &Pool,
    at: &Endpoint,
    deadline: Instant,
) -> Result<Conn, ConnectFailure> {
    let url = &pool.url;
    if let Some(target) = &url.s3 {
        let conn = s3::Connection::open(Arc::clone(target), policy, deadline).await?;
        return Ok(Conn {
            at: at.clone(),
            link: Link::S3(conn),
            heard: Arc::default(),
            busy: None,
        });
    }
    let (tcp, addr) = policy
        .connect(&at.host, at.port, url.plain, deadline)
        .await?;
    // Until the connection has authenticated, each write checks the
    // address again (#627): a revocation since the socket opened stops
    // the TLS hello, the startup message, the login, `AUTH` or `CONNECT`.
    let (tcp, armed) = Gated::new(tcp, &addr);
    let checked = addr.clone();
    let conn = open_session(policy, pool, at, deadline, tcp, addr).await;
    match conn {
        Ok(conn) => {
            armed.store(false, Ordering::SeqCst);
            Ok(conn)
        }
        Err(_) if !checked.permitted() => Err(ConnectFailure::Refused),
        Err(why) => Err(why),
    }
}

/// [`open_one`]'s session on a socket the policy opened: TLS and the
/// kind's handshake.
async fn open_session(
    policy: &ConnectPolicy,
    pool: &Pool,
    at: &Endpoint,
    deadline: Instant,
    tcp: Gated<tokio::net::TcpStream>,
    addr: super::policy::Checked,
) -> Result<Conn, ConnectFailure> {
    let (url, keys) = (&pool.url, &pool.keys);
    let (tcp, heard) = Heard::new(tcp);
    let tls = if url.plain {
        None
    } else {
        let config = policy.tls_config().map_err(|_| ConnectFailure::Tls)?;
        let name = match at.host.parse::<std::net::IpAddr>() {
            Ok(ip) => rustls::pki_types::ServerName::from(ip),
            Err(_) => rustls::pki_types::ServerName::try_from(at.host.clone())
                .map_err(|_| ConnectFailure::Tls)?,
        };
        Some((config, name))
    };
    if url.kind == ConnectionKind::Mysql {
        // TLS starts inside MySQL's own handshake, after the server's
        // greeting: the connection's first exchange.
        let route = mysql::wire::Route {
            addr,
            tls,
            login: std::sync::Arc::new(mysql::wire::Login {
                user: url.user.clone(),
                password: url.password.clone(),
                database: url.database.clone(),
            }),
        };
        let startup = mysql::wire::Startup {
            server_timeout_ms: u64::try_from(
                (policy.max_call + Duration::from_secs(1)).as_millis(),
            )
            .unwrap_or(u64::MAX),
            read_only: keys.read_only,
            probe: url.hosts.len() > 1,
        };
        let conn = tokio::time::timeout_at(
            deadline,
            mysql::wire::Conn::start(Box::new(tcp), route, startup),
        )
        .await
        .map_err(|_| ConnectFailure::Failed)??;
        return Ok(Conn {
            at: at.clone(),
            link: Link::Mysql(Box::new(conn)),
            heard: Arc::clone(&heard),
            busy: None,
        });
    }
    if url.kind == ConnectionKind::Nats {
        // TLS starts after the server's `INFO`, which comes in the clear.
        let startup = nats::Startup {
            user: &url.user,
            password: &url.password,
            tls: tls.as_ref(),
        };
        let conn = tokio::time::timeout_at(deadline, nats::Conn::start(tcp, &startup))
            .await
            .map_err(|_| ConnectFailure::Failed)??;
        return Ok(Conn {
            at: at.clone(),
            link: Link::Nats(conn),
            heard: Arc::clone(&heard),
            busy: None,
        });
    }
    if url.kind == ConnectionKind::Redis {
        let io = tokio::time::timeout_at(deadline, redis::secure(tcp, tls.as_ref()))
            .await
            .map_err(|_| ConnectFailure::Failed)??;
        let startup = redis::Startup {
            user: &url.user,
            password: &url.password,
            db: &url.database,
            at,
            cluster: pool.endpoints.cluster().cloned(),
            sentinel: pool.endpoints.sentinel().cloned(),
            sentinel_auth: false,
        };
        let conn = tokio::time::timeout_at(deadline, redis::Conn::start(io, &startup))
            .await
            .map_err(|_| ConnectFailure::Failed)??;
        return Ok(Conn {
            at: at.clone(),
            link: Link::Redis(conn),
            heard: Arc::clone(&heard),
            busy: None,
        });
    }
    let route = Route { addr, tls };
    let startup = Startup {
        user: &url.user,
        password: &url.password,
        database: &url.database,
        application_name: url.application_name.as_deref(),
        server_timeout_ms: u64::try_from((policy.max_call + Duration::from_secs(1)).as_millis())
            .unwrap_or(u64::MAX),
        plain: url.plain,
        read_only: keys.read_only,
        pooler: keys.pooler,
        probe: url.hosts.len() > 1,
    };
    let io = tokio::time::timeout_at(deadline, wire::secure(tcp, route.tls.as_ref()))
        .await
        .map_err(|_| ConnectFailure::Failed)??;
    let conn = tokio::time::timeout_at(deadline, wire::Conn::start(io, route, &startup))
        .await
        .map_err(|_| ConnectFailure::Failed)??;
    Ok(Conn {
        at: at.clone(),
        link: Link::Pg(conn),
        heard,
        busy: None,
    })
}

/// Counts one call when it ends, answered or dropped.
struct Recorded<'a> {
    app: &'a str,
    binding: &'a str,
    kind: &'static str,
    started: std::time::Instant,
    outcome: Option<&'static str>,
}

impl Drop for Recorded<'_> {
    fn drop(&mut self) {
        let outcome = self.outcome.unwrap_or("unknown_outcome");
        crate::metrics::connect_call(
            self.app,
            self.binding,
            self.kind,
            outcome,
            self.started.elapsed(),
        );
    }
}

/// Refuses a request before anything is sent: a statement that controls
/// the transaction or the session, too many statements, too many
/// parameters, or more than [`MAX_REQUEST`] bytes of SQL and parameters.
pub(super) fn check_request(work: &Work) -> Result<(), Failure> {
    match work {
        Work::Command(args) => return check_redis(std::slice::from_ref(args)),
        Work::Pipeline(commands) | Work::Atomic(commands) => return check_redis(commands),
        Work::Mysql(call) => return mysql::check(call),
        Work::Nats(call) => return nats::check(call),
        Work::S3(call) => return call.check(),
        _ => {}
    }
    let statements = work.statements();
    if statements.len() > MAX_STATEMENTS {
        return Err(Failure::TooLarge);
    }
    let in_batch = matches!(work, Work::Batch(_));
    let mut bytes = 0usize;
    for statement in statements {
        if let Some(why) = sql::refused(&statement.sql, in_batch) {
            return Err(Failure::NotAllowed(why));
        }
        // The protocol carries SQL as a NUL-terminated string.
        if statement.sql.contains('\0') {
            return Err(Failure::NotAllowed(
                "a statement may not hold a NUL byte".into(),
            ));
        }
        if statement.params.len() > usize::from(u16::MAX) {
            return Err(Failure::TooLarge);
        }
        bytes = bytes.saturating_add(statement.sql.len());
        for p in &statement.params {
            bytes = bytes.saturating_add(sql::param_len(p));
        }
    }
    if bytes > MAX_REQUEST {
        return Err(Failure::TooLarge);
    }
    // [`MAX_REQUEST`] charges at least 8 bytes a parameter, so today it
    // refuses first: a request under it lifts to at most five times its
    // bytes, about 20 MiB. Checked as well, so a later change to either
    // cap cannot let a request reach the host-call trap.
    if lifted_bytes(statements) > MAX_LIFTED {
        return Err(Failure::TooLarge);
    }
    Ok(())
}

/// Refuses Redis commands before anything is sent: more than
/// [`redis::MAX_COMMANDS`], a refused or empty command, or more than
/// [`MAX_REQUEST`] bytes on the wire.
fn check_redis(commands: &[Vec<Vec<u8>>]) -> Result<(), Failure> {
    if commands.len() > redis::MAX_COMMANDS {
        return Err(Failure::TooLarge);
    }
    let mut bytes = 0usize;
    for args in commands {
        if let Some(why) = redis::refused(args) {
            return Err(Failure::NotAllowed(why));
        }
        if args.len() > redis::MAX_ARGS {
            return Err(Failure::TooLarge);
        }
        bytes = bytes.saturating_add(redis::wire_len(args));
    }
    if bytes > MAX_REQUEST || redis::lifted_len(commands) > MAX_LIFTED {
        return Err(Failure::TooLarge);
    }
    Ok(())
}

/// What a Redis call that broke answers (ADR 0032, section 10): nothing
/// sent is `unavailable`; an `atomic` whose block may have left ran whole
/// or not at all.
fn redis_failure(e: &ReadError, work: &Work, phase: redis::Phase) -> Failure {
    match e {
        ReadError::Expired => Failure::Timeout,
        ReadError::TooLarge => Failure::TooLarge,
        ReadError::Protocol => {
            Failure::Unknown("the server's answer did not follow the protocol".into())
        }
        ReadError::Broken => match (work, phase) {
            (Work::Atomic(_), redis::Phase::Multi) => Failure::Unknown(
                "the connection broke before the block was sent: none of it ran".into(),
            ),
            (Work::Atomic(_), _) => Failure::Unknown(
                "the connection broke after the block was sent: it ran whole or not at all".into(),
            ),
            _ => Failure::Unknown("the connection broke".into()),
        },
    }
}

/// What the host's copy of `statements` weighs, counted as the runtime's
/// host-call limit counts a lift: a slot per statement and per parameter
/// (the lifted types' sizes), plus the bytes of each string and list.
pub(super) fn lifted_bytes(statements: &[Statement]) -> usize {
    statements.iter().fold(
        statements
            .len()
            .saturating_mul(std::mem::size_of::<Statement>()),
        |total, statement| {
            statement.params.iter().fold(
                total.saturating_add(statement.sql.len()).saturating_add(
                    statement
                        .params
                        .len()
                        .saturating_mul(std::mem::size_of::<Value>()),
                ),
                |total, p| total.saturating_add(sql::payload_len(p)),
            )
        },
    )
}

/// A connection counted among a binding's lent ones, every pool generation
/// together, until dropped.
struct LentSlot(Arc<Slots>);

impl LentSlot {
    /// A place among the lent connections of a binding whose bound is
    /// `cap`: at most `cap - 1` (one, for a bound of 1); `None` when taken.
    fn take(slots: &Arc<Slots>, cap: usize) -> Option<Self> {
        let mut s = lock(&slots.state);
        if s.lent >= cap.saturating_sub(1).max(1) {
            return None;
        }
        s.lent += 1;
        Some(Self(Arc::clone(slots)))
    }
}

impl Drop for LentSlot {
    fn drop(&mut self) {
        lock(&self.0.state).lent -= 1;
        self.0.changed.notify_waiters();
    }
}

/// A transaction counted among its pool's waiters for a connection to
/// lend, until it leaves.
struct LendWaiter<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for LendWaiter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A call's place in the node's budget of calls in flight and in its
/// app's part of it: freed when dropped.
pub(super) struct CallBudget(
    #[allow(dead_code)] tokio::sync::OwnedSemaphorePermit,
    #[allow(dead_code)] tokio::sync::OwnedSemaphorePermit,
);

/// A PostgreSQL connection lent to one transaction across calls (ADR 0032,
/// section 6). Its slot stays in use, counted against the pool's bound
/// and its class, and the connection out of the idle list, so no other
/// call, event or actor can take it, until the lend ends:
/// [`Self::give_back`] when the session is idle again, else closed.
/// Dropped, it is closed (the server rolls back what was open), and the
/// cancel is sent first if a statement may still be running
/// ([`Self::busy`]).
pub(super) struct Lent {
    pool: Arc<Pool>,
    class: String,
    conn: Option<Conn>,
    /// A message of a statement, or of the transaction's end, may have
    /// left and its answer is not read yet.
    pub(super) busy: bool,
    /// The server refused a write as read-only (one host): the connection
    /// is never reused.
    pub(super) poisoned: bool,
    /// One of the connections the binding may lend.
    _lendable: tokio::sync::OwnedSemaphorePermit,
    /// Its place among the binding's lent connections, every generation.
    _lent: LentSlot,
    /// The breaker's probe, when this lend is one: `BEGIN` decides it.
    probe: Option<Probe>,
    /// When `begin`'s own timeout ends.
    own_end: Instant,
}

/// What times a lent connection's rollback ([`Lent::timer`]).
pub(super) struct RollbackTimer(Arc<Pool>);

impl RollbackTimer {
    /// A rollback of the lending pool's binding took `took`.
    pub(super) fn rolled_back_in(&self, took: Duration) {
        crate::metrics::connect_rollback_time(&self.0.app, &self.0.binding, took);
    }
}

impl Lent {
    /// What times this connection's rollback, once it is gone.
    /// A SQL error of this connection's server, its pool's password
    /// replaced in its text ([`Failure::redact`]).
    pub(super) fn server_error(&self, e: super::PgError) -> Failure {
        if let Some(conn) = &self.conn {
            self.pool.endpoints.observe(conn);
        }
        let mut f = Failure::Sql(e);
        f.redact(&self.pool.url.password);
        f
    }

    pub(super) fn timer(&self) -> RollbackTimer {
        RollbackTimer(Arc::clone(&self.pool))
    }

    /// The session.
    pub(super) fn wire(&mut self) -> Option<&mut wire::Conn> {
        match self.conn.as_mut().map(|c| &mut c.link) {
            Some(Link::Pg(conn)) => Some(conn),
            _ => None,
        }
    }

    /// Whether its pool was revoked: the binding's `allow-connection`
    /// changed (#627).
    pub(super) fn revoked(&self) -> bool {
        self.pool.policy.is_revoked()
    }

    /// Its pool's revocation signal ([`Self::revoked`]).
    pub(super) fn revocation(&self) -> tokio::sync::watch::Receiver<bool> {
        self.pool.revocation()
    }

    /// Whether the binding reaches a pooler in transaction mode.
    pub(super) fn pooler(&self) -> bool {
        self.pool.keys.pooler
    }

    /// `statement_timeout`, as the binding's sessions open with it.
    pub(super) fn server_timeout(&self) -> Duration {
        self.pool.server_timeout
    }

    /// The breaker's probe, if this lend is one: held by `begin` until
    /// `BEGIN` was answered or not.
    pub(super) fn take_probe(&mut self) -> Option<Probe> {
        self.probe.take()
    }

    /// When `begin`'s own timeout ends: a cut at an earlier deadline is
    /// not the server's silence.
    pub(super) fn own_end(&self) -> Instant {
        self.own_end
    }

    /// Bytes the server sent so far, and the counter.
    pub(super) fn heard(&self) -> Option<(Arc<AtomicU64>, u64)> {
        self.conn
            .as_ref()
            .map(|c| (Arc::clone(&c.heard), c.heard.load(Ordering::Relaxed)))
    }

    /// The server answered: the binding's breaker closes.
    pub(super) fn answered(&self) {
        self.pool.answered();
    }

    /// A message sent at `since` timed out with nothing heard since
    /// `heard`: a failure for the binding's breaker if long enough.
    pub(super) fn timed_out(&self, heard: Option<&(Arc<AtomicU64>, u64)>, since: Instant) {
        if silent(heard, since) {
            self.pool.unanswered();
        }
    }

    /// The lend ends with the session idle: the connection back to the
    /// pool if `reusable`, else closed.
    pub(super) fn give_back(mut self, reusable: bool) {
        if let Some(conn) = self.conn.take() {
            let keep = reusable && !self.poisoned;
            self.pool.release(&self.class, keep.then_some(conn));
        }
    }

    /// The lend ends with the session in an unknown state: closed, the
    /// cancel sent if a statement may be running.
    pub(super) fn abandon(self) {
        drop(self);
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        crate::metrics::connect_lent(&self.pool.app, &self.pool.binding, -1);
        match self.conn.take().map(|c| c.link) {
            Some(Link::Pg(conn)) if self.busy => self.pool.close_cancelling(&self.class, conn),
            // Closed before its slot is freed.
            Some(link) => {
                drop(link);
                self.pool.release(&self.class, None);
            }
            None => {}
        }
    }
}

/// A call holding a pool slot. Dropped before it finished (the event was
/// stopped: its wall, its lease, a trap), it closes the connection and
/// sends the cancel, as a timeout does.
struct InFlight {
    pool: Arc<Pool>,
    class: String,
    conn: Option<Conn>,
    /// A byte of the call may have left.
    sent: bool,
    /// A batch's `COMMIT` may have left.
    committing: bool,
    /// A MySQL statement's execution may have left (its prepare alone
    /// runs nothing).
    executed: bool,
    /// How far a Redis `atomic` got.
    phase: redis::Phase,
    /// A Redis call that ended with nothing of it left running on the
    /// server: its slot is freed at once.
    settled: bool,
    finished: bool,
}

impl InFlight {
    async fn run(
        &mut self,
        work: &Work,
        caps: (u64, u64),
        end: Instant,
    ) -> Result<(Result<Answer, Failure>, bool), ReadError> {
        let conn = match &mut self.conn.as_mut().ok_or(ReadError::Broken)?.link {
            Link::Redis(conn) => {
                // A sentinel binding's connection whose role was not
                // confirmed for a while: asked again before anything of
                // the call is sent.
                if (conn.role_due() && !conn.confirm_primary().await?) || !conn.still_primary() {
                    return Ok((
                        Err(Failure::Unavailable(redis::sentinel::NOT_PRIMARY.into())),
                        false,
                    ));
                }
                // A script on a server whose user may run `MIGRATE` or
                // `CLUSTER MEET`: refused, nothing sent (#604).
                let commands = match work {
                    Work::Command(args) => std::slice::from_ref(args),
                    Work::Pipeline(commands) | Work::Atomic(commands) => commands.as_slice(),
                    _ => &[],
                };
                if let Some(why) = conn.refuses_scripts(&self.pool.binding, commands) {
                    return Ok((Err(Failure::NotAllowed(why)), true));
                }
                let mut budget = redis::Budget::new(caps.0, caps.1);
                return Ok(match work {
                    Work::Command(args) => {
                        let answer = conn.command(args, &mut budget, end, &mut self.sent).await?;
                        (answer.map(Answer::Reply).map_err(Failure::Server), true)
                    }
                    Work::Pipeline(commands) => {
                        let answers = conn
                            .pipeline(commands, &mut budget, end, &mut self.sent)
                            .await?;
                        (Ok(Answer::Replies(answers)), true)
                    }
                    Work::Atomic(commands) => {
                        wire::before_send(end)?;
                        self.sent = true;
                        let answer = conn
                            .atomic(commands, &mut budget, end, &mut self.phase)
                            .await?;
                        let answer = match answer {
                            Ok(answers) => Ok(Answer::Replies(answers)),
                            Err(redis::Refusal::Transient(e)) => Err(Failure::Unavailable(e)),
                            Err(redis::Refusal::Refused(e)) => Err(Failure::NotAllowed(e)),
                        };
                        (answer, true)
                    }
                    _ => return Err(ReadError::Protocol),
                });
            }
            Link::Mysql(conn) => {
                let Work::Mysql(call) = work else {
                    return Err(ReadError::Protocol);
                };
                return Ok(match call {
                    mysql::Call::Query(s) | mysql::Call::Exec(s) => {
                        let statement = wasmkeep_wit::wasmkeep::connect::mysql::Statement {
                            sql: s.sql.clone(),
                            params: s.params.clone(),
                            rows: matches!(call, mysql::Call::Query(_)),
                        };
                        let (answer, reusable) = conn
                            .run_one(&statement, caps, end, &mut self.sent, &mut self.executed)
                            .await?;
                        let answer = answer.map(|o| match o {
                            wasmkeep_wit::wasmkeep::connect::mysql::Outcome::Rows(r) => {
                                Answer::Mysql(mysql::Answer::Rows(r))
                            }
                            wasmkeep_wit::wasmkeep::connect::mysql::Outcome::Changed(c) => {
                                Answer::Mysql(mysql::Answer::Changed(c))
                            }
                        });
                        (answer, reusable)
                    }
                    mysql::Call::Batch(statements) => {
                        let (answer, reusable) = conn
                            .run_batch(
                                statements,
                                caps,
                                end,
                                (&mut self.sent, &mut self.executed),
                                &mut self.committing,
                            )
                            .await?;
                        (
                            answer.map(|o| Answer::Mysql(mysql::Answer::Batch(o))),
                            reusable,
                        )
                    }
                });
            }
            Link::Nats(conn) => {
                let Work::Nats(call) = work else {
                    return Err(ReadError::Protocol);
                };
                let (answer, reusable) = conn.run(call, caps, end, &mut self.sent).await?;
                return Ok((answer.map(Answer::Nats), reusable));
            }
            Link::S3(_) => return Err(ReadError::Protocol),
            Link::Pg(conn) => conn,
        };
        match work {
            Work::Command(_)
            | Work::Pipeline(_)
            | Work::Atomic(_)
            | Work::Mysql(_)
            | Work::Nats(_)
            | Work::S3(_) => Err(ReadError::Protocol),
            Work::Query(s) | Work::Exec(s) => {
                let keep = matches!(work, Work::Query(_));
                let statement = Statement {
                    sql: s.sql.clone(),
                    params: s.params.clone(),
                    rows: keep,
                };
                let (answer, reusable) =
                    conn.run_one(&statement, caps, end, &mut self.sent).await?;
                let answer = match answer {
                    Ok(Outcome::Rows(rows)) => Ok(Answer::Rows(rows)),
                    Ok(Outcome::Changed(n)) => Ok(Answer::Changed(n)),
                    Err(e) => Err(Failure::Sql(e)),
                };
                Ok((answer, reusable))
            }
            Work::Batch(statements) => {
                let (answer, reusable) = conn
                    .run_batch(statements, caps, end, &mut self.sent, &mut self.committing)
                    .await?;
                Ok((answer.map(Answer::Batch).map_err(Failure::Sql), reusable))
            }
        }
    }

    /// Finish only the protocol work needed to reuse the connection.
    async fn cleanup(&mut self) -> bool {
        match self.conn.as_mut().map(|c| &mut c.link) {
            Some(Link::Pg(conn)) => conn.reset_done().await,
            // No reset was sent for a failed prepare.
            Some(Link::Mysql(conn)) => !self.executed || conn.reset_done().await,
            Some(Link::Redis(conn)) => {
                conn.settle().await;
                conn.is_clean()
            }
            Some(Link::Nats(conn)) => conn.cleanup().await,
            Some(Link::S3(_)) | None => false,
        }
    }

    /// The call ended with the server ready: the connection goes back to
    /// the pool if its reset succeeded, else it is closed.
    fn finish(mut self, reusable: bool) {
        self.finished = true;
        let conn = self.conn.take().filter(|_| reusable);
        self.pool.release(&self.class, conn);
    }

    /// The call ended with the connection in an unknown state.
    fn abandon(mut self) {
        self.abandon_now();
    }

    fn abandon_now(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        match self.conn.take().map(|c| c.link) {
            Some(Link::Pg(conn)) if self.sent => self.pool.close_cancelling(&self.class, conn),
            Some(Link::Mysql(conn)) if self.sent => self.pool.close_killing(&self.class, *conn),
            Some(Link::Redis(conn)) if self.sent && !self.settled => {
                self.pool.close_holding(&self.class, conn, REDIS_CLOSING);
            }
            // Closed before its slot is freed.
            link => {
                drop(link);
                self.pool.release(&self.class, None);
            }
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.abandon_now();
    }
}

/// What a checkout hands out: an idle connection, or a slot to open one in,
/// counted at the endpoint its connect goes to first.
enum Lease {
    Idle(Box<Conn>),
    New(Busy),
}

/// One binding's connections on this node, for one URL.
pub(super) struct Pool {
    bucket_checked: tokio::sync::OnceCell<()>,
    app: Arc<str>,
    binding: String,
    /// The kind's choice of endpoints for this binding and URL.
    endpoints: Box<dyn Endpoints>,
    pub(super) url: ConnectionUrl,
    /// The binding's `read-only` and `pooler`, as its sessions open.
    keys: Keys,
    pub(super) size: usize,
    /// `statement_timeout`: how long a statement the host gave up on may
    /// still run on the server.
    server_timeout: Duration,
    /// The process's connector sockets ([`ConnectPolicy::sockets`]): a
    /// cancel through a pooler takes a second one while the connection
    /// it cancels stays open.
    sockets: Arc<tokio::sync::Semaphore>,
    /// The node's policy narrowed to the binding's `allow-connection`
    /// ([`ConnectPolicy::scoped`], #627): every socket the pool opens (a
    /// connection, a sentinel's question, a cluster's node) is dialled
    /// under it, and only under it.
    policy: ConnectPolicy,
    /// Set once the binding's list changed and this pool was revoked
    /// ([`Self::revoke`], #627): what a lent transaction waits on.
    revoked: tokio::sync::watch::Sender<bool>,
    state: Mutex<PoolState>,
    /// The binding's count, shared with its other generations.
    slots: Arc<Slots>,
    /// Whether this node's lease is valid now, in a cluster.
    lease: Arc<std::sync::OnceLock<LeaseCheck>>,
    retired: AtomicBool,
    /// Connections that may be lent to transactions at once: `size - 1`,
    /// or 1 for a pool of 1 ([`Lent`]).
    lendable: Arc<tokio::sync::Semaphore>,
    /// Transactions waiting for one of them.
    lend_waiting: std::sync::atomic::AtomicUsize,
    /// The binding's breaker ([`super::breaker`]): a new pool, a new one.
    breaker: Breaker,
    /// Its connections in use, by endpoint.
    busy_at: BusyAt,
}

/// One binding's connections on this node across its pool generations
/// (#595): a new URL, a changed `pool` or changed keys build a new pool,
/// and the one before is retired while its calls and `closing` slots end.
/// The bound counts them all, so a binding never holds more than `pool`
/// while generations overlap. Kept for as long as the app's connectors,
/// a binding that leaves the version and comes back included.
#[derive(Default)]
pub(super) struct Slots {
    state: Mutex<SlotsState>,
    /// A slot of any generation was freed, or an idle connection put back.
    changed: tokio::sync::Notify,
}

#[derive(Default)]
struct SlotsState {
    /// Connections every generation holds: idle, in use (a connect in
    /// progress included) and `closing`. A connection leaves it only once
    /// it is dropped (its socket closed).
    open: usize,
    /// Slots in use or `closing`, by class, every generation together.
    by_class: HashMap<String, usize>,
    /// For a binding with a total (ADR 0055), this node's confirmed claim;
    /// `None` for one bounded by `pool` alone.
    bound: Option<usize>,
    /// Connections lent to transactions, every generation together.
    lent: usize,
}

impl SlotsState {
    /// One connection dropped, or a connect that gave none.
    fn gone(&mut self) {
        self.open -= 1;
    }

    /// A slot of `class` freed.
    fn unheld(&mut self, class: &str) {
        if let Some(n) = self.by_class.get_mut(class) {
            *n -= 1;
        }
    }

    fn held(&mut self, class: &str) {
        *self.by_class.entry(class.to_owned()).or_default() += 1;
    }
}

#[derive(Default)]
struct PoolState {
    idle: Vec<Conn>,
    in_use: usize,
    closing: usize,
    waiting: usize,
    /// After a failed connect: no attempt before this.
    backoff_until: Option<Instant>,
    backoff: Duration,
    /// While connects fail, one attempt at a time.
    attempting: bool,
    /// The breaker's opening whose probe already skipped the backoff
    /// (#637): later probes of it, or later pieces of that probe's call,
    /// wait it out.
    bypassed: Option<u64>,
    /// The last failure logged, so a failure is logged once per change.
    logged: Option<ConnectFailure>,
    /// Where the last connection opened went, for a binding with one
    /// right endpoint at a time: another one is a failover seen.
    last_at: Option<Endpoint>,
    /// A cluster binding's map changes counted so far (`topology`,
    /// `moved`).
    topology_seen: (u64, u64),
}

impl Pool {
    #[expect(clippy::too_many_arguments, reason = "a pool's own state, given once")]
    fn new(
        app: Arc<str>,
        binding: &str,
        endpoints: Box<dyn Endpoints>,
        (url, keys): (ConnectionUrl, Keys),
        size: usize,
        server_timeout: Duration,
        policy: ConnectPolicy,
        slots: Arc<Slots>,
        lease: Arc<std::sync::OnceLock<LeaseCheck>>,
    ) -> Arc<Self> {
        let sockets = Arc::clone(&policy.sockets);
        let (shown_app, shown_binding) = (Arc::clone(&app), binding.to_owned());
        let breaker = Breaker::new(Box::new(move |phase: Phase| {
            crate::metrics::connect_breaker(&shown_app, &shown_binding, phase.value());
        }));
        let pool = Arc::new(Self {
            bucket_checked: Default::default(),
            app,
            binding: binding.to_owned(),
            endpoints,
            url,
            keys,
            size,
            server_timeout,
            sockets,
            policy,
            revoked: tokio::sync::watch::Sender::new(false),
            state: Mutex::default(),
            slots,
            lease,
            retired: AtomicBool::new(false),
            lendable: Arc::new(tokio::sync::Semaphore::new(size.saturating_sub(1).max(1))),
            lend_waiting: std::sync::atomic::AtomicUsize::new(0),
            breaker,
            busy_at: BusyAt::default(),
        });
        // Idle connections close after a minute, so a quiet cluster holds
        // none.
        let weak = Arc::downgrade(&pool);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(reap(weak));
        }
        pool
    }

    /// [`Self::cap`] now.
    fn cap_now(&self) -> usize {
        self.cap(&lock(&self.slots.state))
    }

    fn gauge(&self, state: &str, delta: i64) {
        crate::metrics::connect_pool(&self.app, &self.binding, state, delta);
    }

    /// This node's bound for the binding: the pool's size, within the
    /// node's confirmed claim for a binding with a total.
    fn cap(&self, slots: &SlotsState) -> usize {
        match slots.bound {
            None => self.size,
            // A lease that is not valid holds nothing, before its lapse is
            // even noticed (ADR 0055, section 4).
            Some(_) if self.lease.get().is_some_and(|valid| !valid()) => 0,
            Some(b) => b.min(self.size),
        }
    }

    /// Closes idle connections past the bound, oldest first.
    fn trim(&self) {
        let closed = {
            let mut state = lock(&self.state);
            let mut slots = lock(&self.slots.state);
            let mut closed = 0usize;
            while slots.open > self.cap(&slots) && !state.idle.is_empty() {
                drop(state.idle.remove(0));
                slots.gone();
                closed += 1;
            }
            closed
        };
        self.gauge("idle", -i64::try_from(closed).unwrap_or(0));
    }

    /// Waits for a slot for `work` until `until`: an idle connection the
    /// kind says serves it, or room for a new one when the kind named
    /// somewhere to open it (`to`, the endpoint its connect tries first).
    /// `probe`: the half-open breaker's one call, which the connect backoff
    /// does not hold back (#637): the breaker already allows one attempt at
    /// a time, and its pause is the wait.
    async fn checkout(
        &self,
        class: &str,
        multi: bool,
        until: Instant,
        work: &Work,
        to: Option<&Endpoint>,
        probe: Option<u64>,
    ) -> Result<Lease, Failure> {
        // Counted among the waiters from its first wait until it leaves,
        // however it leaves: a call dropped while it waits included.
        let mut queue = Queued {
            pool: self,
            queued: false,
        };
        // Past this, the call no longer waits for its own endpoint's
        // connection while another's sits idle (#662): [`PATIENCE`], or
        // half its wait if shorter, so a short one is not spent waiting.
        let now = Instant::now();
        let patient_until = now + PATIENCE.min(until.saturating_duration_since(now) / 2);
        loop {
            let notified = self.slots.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // When an idle connection kept for its own endpoint may be
            // closed for room, if that is what this call waits for.
            let mut wake: Option<Instant> = None;
            {
                let mut state = lock(&self.state);
                if self.retired.load(Ordering::SeqCst) {
                    queue.leave(&mut state);
                    return Err(Failure::Unavailable("pool busy".into()));
                }
                // The binding's count, every generation's: taken after the
                // pool's own lock, always in that order.
                let mut slots = lock(&self.slots.state);
                // This node's bound: `pool`, or its claim for a binding
                // with a total (ADR 0055). Nothing is waited for without
                // one.
                let cap = self.cap(&slots);
                if cap == 0 {
                    drop(slots);
                    queue.leave(&mut state);
                    crate::metrics::connect_no_share(&self.app, &self.binding);
                    return Err(Failure::Unavailable(NO_SHARE.into()));
                }
                let class_cap = if multi { (cap - 1).max(1) } else { cap };
                let held = slots.by_class.get(class).copied().unwrap_or(0);
                if held < class_cap {
                    // The newest first. A stale, broken or no longer right
                    // connection is closed; one that serves other calls
                    // stays.
                    let mut i = state.idle.len();
                    while i > 0 {
                        i -= 1;
                        let conn = &mut state.idle[i];
                        let fit = if conn.idle_since().elapsed() < IDLE_CLOSE && conn.is_clean() {
                            self.endpoints.fit(conn, work)
                        } else {
                            Fit::Close
                        };
                        match fit {
                            Fit::Skip => {}
                            Fit::Close => {
                                drop(state.idle.remove(i));
                                slots.gone();
                                self.gauge("idle", -1);
                            }
                            Fit::Use => {
                                let mut conn = state.idle.remove(i);
                                conn.busy = Some(Busy::new(&self.busy_at, conn.at.clone()));
                                self.gauge("idle", -1);
                                state.in_use += 1;
                                slots.held(class);
                                drop(slots);
                                queue.leave(&mut state);
                                self.gauge("in_use", 1);
                                return Ok(Lease::Idle(Box::new(conn)));
                            }
                        }
                    }
                    // Nowhere to open one: nothing is closed for room, and
                    // nothing is waited for.
                    let Some(to) = to else {
                        drop(slots);
                        queue.leave(&mut state);
                        return Err(Failure::Unavailable(CONNECT_FAILED.into()));
                    };
                    // Full, and what is idle serves other calls: one goes,
                    // so one bound holds every endpoint and none starves
                    // another; but not while this call's endpoint has a
                    // connection to wait for (in use, or opening) and the
                    // others' idle ones still serve theirs (#662).
                    // A connect that could not start now (the backoff
                    // after a failed connect, or one attempt already
                    // under way) closes nothing for room.
                    let now = Instant::now();
                    let bypass = probe.filter(|trip| state.bypassed != Some(*trip));
                    let backoff = bypass.is_none() && state.backoff_until.is_some_and(|t| t > now);
                    let blocked = backoff || state.attempting;
                    if blocked && (slots.open < cap || !state.idle.is_empty()) {
                        drop(slots);
                        queue.leave(&mut state);
                        // During the backoff after a refusal by the
                        // binding's own `allow-connection`, the same
                        // answer as the refusal (#627).
                        if state.logged == Some(ConnectFailure::OutsideBinding) {
                            return Err(Failure::NotAllowed(outside_binding(
                                &self.binding,
                                "its URL names a server",
                            )));
                        }
                        return Err(Failure::Unavailable(CONNECT_FAILED.into()));
                    }
                    if slots.open >= cap && !state.idle.is_empty() {
                        match self.victim(&state.idle, to, patient_until) {
                            Ok(i) => {
                                drop(state.idle.remove(i));
                                slots.gone();
                                self.gauge("idle", -1);
                            }
                            Err(at) => wake = Some(at),
                        }
                    }
                    if slots.open < cap {
                        // The probe's skip of the backoff, used once.
                        if let Some(trip) = bypass
                            && state.backoff_until.is_some_and(|t| t > now)
                        {
                            state.bypassed = Some(trip);
                        }
                        if state.backoff_until.is_some() {
                            state.attempting = true;
                        }
                        state.in_use += 1;
                        slots.open += 1;
                        slots.held(class);
                        drop(slots);
                        queue.leave(&mut state);
                        self.gauge("in_use", 1);
                        return Ok(Lease::New(Busy::new(&self.busy_at, to.clone())));
                    }
                }
                drop(slots);
                if !queue.queued {
                    if state.waiting >= 4 * cap {
                        return Err(Failure::Unavailable("pool busy".into()));
                    }
                    state.waiting += 1;
                    queue.queued = true;
                }
            }
            let waits_until = wake.map_or(until, |w| w.min(until));
            if tokio::time::timeout_at(waits_until, notified)
                .await
                .is_err()
                && waits_until >= until
            {
                return Err(Failure::Unavailable("pool busy".into()));
            }
        }
    }

    /// Which idle connection a call for `to` closes to make room, the pool
    /// full and none of them serving it. Any, when `to` has no connection
    /// in use or opening (it must get one). Else one idle for at
    /// least [`EVICT_IDLE`], or, once the call is past `patient_until`
    /// ([`PATIENCE`]), one whose endpoint keeps another connection: an
    /// endpoint's last connection still in demand is never taken for
    /// another's. Of those, the oldest whose endpoint keeps another, else
    /// the oldest; none: `Err` with when the call looks again. Run under
    /// the pool's lock.
    fn victim(
        &self,
        idle: &[Conn],
        to: &Endpoint,
        patient_until: Instant,
    ) -> Result<usize, Instant> {
        let busy = lock(&self.busy_at);
        let waits = busy.contains_key(to);
        let impatient = Instant::now() >= patient_until;
        let held = |at: &Endpoint| {
            busy.get(at).copied().unwrap_or(0) + idle.iter().filter(|c| &c.at == at).count()
        };
        let candidates: Vec<usize> = (0..idle.len())
            .filter(|&i| {
                !waits
                    || idle[i].idle_since().elapsed() >= EVICT_IDLE
                    || (impatient && held(&idle[i].at) > 1)
            })
            .collect();
        let oldest =
            |among: &mut dyn Iterator<Item = usize>| among.min_by_key(|&i| idle[i].idle_since());
        let spare = oldest(
            &mut candidates
                .iter()
                .copied()
                .filter(|&i| held(&idle[i].at) > 1),
        );
        match spare.or_else(|| oldest(&mut candidates.iter().copied())) {
            Some(i) => Ok(i),
            None => {
                let aged = idle.iter().map(|c| c.idle_since() + EVICT_IDLE).min();
                let next = if impatient {
                    aged
                } else {
                    Some(aged.map_or(patient_until, |at| at.min(patient_until)))
                };
                Err(next.unwrap_or_else(Instant::now))
            }
        }
    }

    /// A call's slot back, with its connection to keep (`Some`) or closed.
    fn release(&self, class: &str, conn: Option<Conn>) {
        let mut state = lock(&self.state);
        state.in_use -= 1;
        self.gauge("in_use", -1);
        let mut slots = lock(&self.slots.state);
        slots.unheld(class);
        // Past a lowered bound, a connection is closed as its call ends.
        let over = slots.open > self.cap(&slots);
        match conn {
            Some(mut conn) if !self.retired.load(Ordering::SeqCst) && !over => {
                conn.busy = None;
                conn.set_idle_since(Instant::now());
                state.idle.push(conn);
                self.gauge("idle", 1);
            }
            // Closed, and only then uncounted.
            conn => {
                drop(conn);
                slots.gone();
            }
        }
        drop(slots);
        drop(state);
        self.slots.changed.notify_waiters();
    }

    /// A call's connection in an unknown state: closed at once, never
    /// reused, the cancel sent for whatever it was running, and its slot
    /// counted `closing` until the cancel connection was answered or
    /// `statement_timeout` passed (ADR 0032, section 7).
    fn close_cancelling(self: &Arc<Self>, class: &str, conn: wire::Conn) {
        {
            let mut state = lock(&self.state);
            // Still counted against its class while it closes: a class
            // cannot take a shared pool whole through closing slots.
            state.in_use -= 1;
            state.closing += 1;
        }
        self.gauge("in_use", -1);
        self.gauge("closing", 1);
        let owned = class.to_owned();
        let route: Route = conn.route.clone();
        let key = conn.cancel_key();
        // The connection's socket of the node's budget stays taken until
        // the slot leaves `closing`: the cancel's connection uses it.
        let mut conn = conn;
        let socket = conn.socket.take();
        // Through a pooler, a cancel reaches the server session only while
        // the client that sent the statement is still connected to the
        // pooler: that connection is closed once the cancel was tried, not
        // before, holding a second socket of the node's budget for the
        // cancel's own connection meanwhile. With none to spare, or
        // directly, it is closed at once (through a pooler the statement
        // then runs on until the server's own timeout).
        let spare = if self.keys.pooler {
            Arc::clone(&self.sockets).try_acquire_owned().ok()
        } else {
            None
        };
        let held = if spare.is_some() {
            Some(conn)
        } else {
            wire::discard(conn);
            None
        };
        let pool = Arc::clone(self);
        let until = self.server_timeout;
        let guard = ClosingGuard {
            pool: Arc::clone(&pool),
            class: owned,
        };
        let done = async move {
            let _guard = guard;
            // Freed early only once the server answered the cancel; a cancel
            // that could not be sent (no key, refused, TLS) keeps the slot
            // until the statement's own timeout has passed.
            let started = tokio::time::Instant::now();
            let answered = match key {
                Some(key) => matches!(
                    tokio::time::timeout(until, wire::cancel(&route, key)).await,
                    Ok(true)
                ),
                None => false,
            };
            if let Some(conn) = held {
                wire::discard(conn);
            }
            drop(spare);
            if !answered {
                tokio::time::sleep_until(started + until).await;
            }
            drop(socket);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(done);
            }
            // The future is dropped unrun: its guard frees the slot.
            Err(_) => drop(done),
        }
    }

    /// A MySQL connection in an unknown state: closed at once, never
    /// reused, and its statement ended with `KILL QUERY` on a second
    /// connection to the same checked address, with the same login and
    /// TLS. That connection takes the closed one's socket of the node's
    /// budget, held until the slot leaves `closing`: when the kill was
    /// answered, or the server-side timeout passed (ADR 0032, section 7).
    fn close_killing(self: &Arc<Self>, class: &str, mut conn: mysql::wire::Conn) {
        {
            let mut state = lock(&self.state);
            state.in_use -= 1;
            state.closing += 1;
        }
        self.gauge("in_use", -1);
        self.gauge("closing", 1);
        let route = conn.route.clone();
        let thread = conn.thread;
        let socket = conn.socket.take();
        drop(conn);
        let until = self.server_timeout;
        let guard = ClosingGuard {
            pool: Arc::clone(self),
            class: class.to_owned(),
        };
        let done = async move {
            let _guard = guard;
            let started = tokio::time::Instant::now();
            let answered = matches!(
                tokio::time::timeout(until, mysql::wire::kill(&route, thread)).await,
                Ok(true)
            );
            if !answered {
                tokio::time::sleep_until(started + until).await;
            }
            drop(socket);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(done);
            }
            Err(_) => drop(done),
        }
    }

    /// A Redis connection closed while the server may still run its
    /// command: closed at once, never reused, its slot (and its socket of
    /// the node's budget) counted `closing` for `hold`.
    fn close_holding(self: &Arc<Self>, class: &str, mut conn: redis::Conn, hold: Duration) {
        {
            let mut state = lock(&self.state);
            state.in_use -= 1;
            state.closing += 1;
        }
        self.gauge("in_use", -1);
        self.gauge("closing", 1);
        let socket = conn.socket.take();
        drop(conn);
        let guard = ClosingGuard {
            pool: Arc::clone(self),
            class: class.to_owned(),
        };
        let done = async move {
            let _guard = guard;
            tokio::time::sleep(hold).await;
            drop(socket);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(done);
            }
            Err(_) => drop(done),
        }
    }

    /// A closing slot of `class` is free.
    fn closed(&self, class: &str) {
        {
            let mut state = lock(&self.state);
            state.closing -= 1;
            let mut slots = lock(&self.slots.state);
            slots.unheld(class);
            slots.gone();
        }
        self.gauge("closing", -1);
        self.slots.changed.notify_waiters();
    }

    /// A connection opened to `at`.
    fn connected(&self, at: &Endpoint) {
        let mut state = lock(&self.state);
        state.backoff_until = None;
        state.backoff = Duration::ZERO;
        state.attempting = false;
        state.logged = None;
        let change = self.failover_change();
        let moved = change.is_some() && state.last_at.as_ref().is_some_and(|last| last != at);
        if change.is_some() {
            state.last_at = Some(at.clone());
        }
        drop(state);
        crate::metrics::connect_connect(&self.app, &self.binding, "ok");
        if let Some(change) = change.filter(|_| moved) {
            crate::metrics::connect_failover(&self.app, &self.binding, change, 1);
        }
        self.answered();
    }

    /// What a new connection to another endpoint than the last means for
    /// this binding: `None` for one whose connections spread over several
    /// endpoints at once (a cluster's shards, a `read-only` binding's
    /// standbys).
    fn failover_change(&self) -> Option<&'static str> {
        if self.keys.read_only || self.endpoints.cluster().is_some() {
            return None;
        }
        match self.url.kind {
            ConnectionKind::Postgres | ConnectionKind::Mysql => Some("primary"),
            ConnectionKind::Redis if self.endpoints.sentinel().is_some() => Some("primary"),
            ConnectionKind::Redis | ConnectionKind::Nats | ConnectionKind::S3 => Some("server"),
        }
    }

    /// The cluster map's changes since the last look, counted.
    fn topology_changes(&self, topology: &redis::cluster::Topology) {
        let (replaced, moved) = {
            let mut state = lock(&self.state);
            // Read under the lock: two calls never count one change twice.
            let now = topology.changes();
            let seen = std::mem::replace(&mut state.topology_seen, now);
            (now.0.saturating_sub(seen.0), now.1.saturating_sub(seen.1))
        };
        if replaced > 0 {
            crate::metrics::connect_failover(&self.app, &self.binding, "topology", replaced);
        }
        if moved > 0 {
            crate::metrics::connect_failover(&self.app, &self.binding, "moved", moved);
        }
    }

    /// Whether a call starts, by the binding's breaker: refused while it
    /// is open, with a text of its own (`breaker open`, not the pool's
    /// `pool busy`: #674); the half-open probe holds its [`Probe`] until it
    /// ends.
    fn admit(self: &Arc<Self>) -> Result<Option<Probe>, Failure> {
        match self.breaker.admit(Instant::now()) {
            Admit::Call => Ok(None),
            Admit::Probe(epoch) => Ok(Some(Probe {
                pool: Arc::clone(self),
                epoch,
                trip: self.breaker.trips(),
            })),
            Admit::Refused => Err(Failure::Unavailable(BREAKER_OPEN.into())),
        }
    }

    /// The server did not answer (a connect, or a call sent that heard
    /// nothing back).
    fn unanswered(&self) {
        if let Some(Change::Tripped(pause)) = self.breaker.failure(Instant::now())
            && !self.retired.load(Ordering::SeqCst)
        {
            crate::metrics::connect_breaker_trip(&self.app, &self.binding);
            // The binding, never a part of the URL.
            tracing::warn!(app = %self.app, binding = %self.binding, pause_secs = pause.as_secs(), "connection {}: its server did not answer; calls answer unavailable (breaker open) for {} s, then one goes through", self.binding, pause.as_secs());
        }
    }

    /// The server answered.
    fn answered(&self) {
        if let Some(Change::Closed) = self.breaker.success()
            && !self.retired.load(Ordering::SeqCst)
        {
            tracing::info!(app = %self.app, binding = %self.binding, "connection {}: its server answers again", self.binding);
        }
    }

    fn failed_connect(&self, why: ConnectFailure) {
        let mut state = lock(&self.state);
        state.backoff = (state.backoff * 2).clamp(MIN_BACKOFF, MAX_BACKOFF);
        state.backoff_until = Some(Instant::now() + state.backoff);
        state.attempting = false;
        let log = state.logged != Some(why);
        state.logged = Some(why);
        drop(state);
        crate::metrics::connect_connect(&self.app, &self.binding, why.label());
        // Only a server that did not answer counts for the breaker: one
        // refused by the allowlist, TLS or the login is not down.
        if why == ConnectFailure::Failed {
            self.unanswered();
        }
        if log {
            // The binding and the cause, never a part of the URL.
            tracing::warn!(app = %self.app, binding = %self.binding, cause = why.label(), "connection {} could not be opened ({}{}); retried with backoff", self.binding, why.label(), why.hint());
        }
    }

    /// The binding's `allow-connection` changed (#627): retired, and its
    /// policy revoked, so nothing that holds it (a connect under way, a
    /// sentinel question in the background, a cancel) opens another
    /// socket; the transactions it lent end at once, their connections
    /// closed without another byte (the server rolls back).
    fn revoke(&self) {
        self.policy.revoke();
        self.retire();
        self.revoked.send_replace(true);
    }

    /// Whether [`Self::revoke`] ran, and its signal.
    pub(super) fn revocation(&self) -> tokio::sync::watch::Receiver<bool> {
        self.revoked.subscribe()
    }

    /// Takes no new call, closes its idle connections at once; calls
    /// running finish and their connections close.
    fn retire(&self) {
        self.retired.store(true, Ordering::SeqCst);
        self.breaker.retire();
        let closed = {
            let mut state = lock(&self.state);
            let idle = std::mem::take(&mut state.idle);
            let closed = idle.len();
            // Closed before they are uncounted.
            drop(idle);
            lock(&self.slots.state).open -= closed;
            closed
        };
        self.gauge("idle", -i64::try_from(closed).unwrap_or(0));
        self.slots.changed.notify_waiters();
    }
}

/// A checkout counted among its pool's waiters.
struct Queued<'a> {
    pool: &'a Pool,
    queued: bool,
}

impl Queued<'_> {
    fn leave(&mut self, state: &mut PoolState) {
        if self.queued {
            state.waiting -= 1;
            self.queued = false;
        }
    }
}

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        if self.queued {
            lock(&self.pool.state).waiting -= 1;
        }
    }
}

async fn reap(pool: Weak<Pool>) {
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        let Some(pool) = pool.upgrade() else {
            return;
        };
        let reaped = {
            let mut state = lock(&pool.state);
            let (stale, kept): (Vec<Conn>, Vec<Conn>) = std::mem::take(&mut state.idle)
                .into_iter()
                .partition(|c| c.idle_since().elapsed() >= IDLE_CLOSE);
            state.idle = kept;
            let reaped = stale.len();
            // Counted until closed (#595): a checkout cannot take the slot
            // of a connection whose socket is still open.
            drop(stale);
            lock(&pool.slots.state).open -= reaped;
            reaped
        };
        pool.gauge("idle", -i64::try_from(reaped).unwrap_or(0));
        if reaped > 0 {
            pool.slots.changed.notify_waiters();
        }
        if pool.retired.load(Ordering::SeqCst) {
            return;
        }
    }
}

/// A call any endpoint serves, for a checkout a test makes by hand.
#[cfg(test)]
fn any_query() -> Work {
    Work::Query(Statement {
        sql: "SELECT 1".into(),
        params: Vec::new(),
        rows: true,
    })
}

/// What [`AppConnectors::abort_a_connect`] saw.
#[cfg(test)]
#[derive(Debug)]
pub(super) struct Aborted {
    pub(super) attempting_before: bool,
    pub(super) attempting_after: bool,
    pub(super) sockets_during: usize,
    pub(super) sockets_after: usize,
    pub(super) counts: Option<(usize, usize, usize)>,
    /// The next checkout after the abort got a new connection's slot (and,
    /// on a failing binding, its one attempt) at once.
    pub(super) next_checkout: bool,
}

#[cfg(test)]
impl AppConnectors {
    /// Put an in-memory S3 connection in a new pool after the bucket check.
    pub(super) async fn ready_s3(&self, class: &str, binding: &str, conn: s3::Connection) {
        let work = Work::S3(s3::Call::Head("key".into()));
        self.ready_link(class, binding, &work, |_, _| Link::S3(conn))
            .await;
    }

    /// Seed a pool with a scripted session, already through its handshake.
    pub(super) async fn ready_link(
        &self,
        class: &str,
        binding: &str,
        work: &Work,
        make: impl FnOnce(&dyn Endpoints, &Endpoint) -> Link,
    ) {
        let (pool, config) = self.pool_for(class, binding, work.kind()).unwrap();
        if matches!(work, Work::S3(_)) {
            pool.bucket_checked.set(()).unwrap();
        }
        let at = &pool.url.hosts[0];
        let link = make(pool.endpoints.as_ref(), at);
        let lease = pool
            .checkout(
                class,
                config.classes.len() > 1,
                Instant::now() + MAX_WAIT,
                work,
                Some(at),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(lease, Lease::New(_)));
        pool.release(
            class,
            Some(Conn {
                at: at.clone(),
                link,
                heard: Arc::default(),
                busy: None,
            }),
        );
    }

    /// Where the breaker of this app's pool of `binding` stands.
    pub(super) fn breaker(&self, binding: &str) -> Option<Phase> {
        lock(&self.state)
            .pools
            .get(binding)
            .map(|p| p.breaker.phase())
    }

    /// Connections this app's pool of `binding` holds: (idle, in use,
    /// closing).
    pub(super) fn counts(&self, binding: &str) -> Option<(usize, usize, usize)> {
        let state = lock(&self.state);
        let pool = state.pools.get(binding)?;
        let p = lock(&pool.state);
        Some((p.idle.len(), p.in_use, p.closing))
    }

    /// Takes a slot of `binding` for a new connection as a call does (with
    /// the binding failing, so the slot carries its one attempt, when
    /// `failing`), starts its connect through the production spawn path, and
    /// aborts the task once `reached` holds (`None`: before its first poll).
    pub(super) async fn abort_a_connect(
        &self,
        class: &str,
        binding: &str,
        failing: bool,
        reached: Option<&(dyn Fn() -> bool + Sync)>,
    ) -> Aborted {
        let (pool, connection) = self
            .pool_for(class, binding, ConnectionKind::Postgres)
            .unwrap();
        if failing {
            // A connect failed and its wait has passed: the next takes the
            // binding's one attempt.
            let mut state = lock(&pool.state);
            state.backoff_until = Some(Instant::now());
            state.backoff = MIN_BACKOFF;
        }
        let lease = pool
            .checkout(
                class,
                connection.classes.len() > 1,
                Instant::now() + MAX_WAIT,
                &any_query(),
                pool.url.hosts.first(),
                None,
            )
            .await
            .unwrap();
        let Lease::New(coming) = lease else {
            panic!("an idle connection");
        };
        let attempting_before = lock(&pool.state).attempting;
        let (task, waiting) = start_opening(&pool, class, pool.url.hosts.clone(), coming);
        if let Some(reached) = reached {
            let until = Instant::now() + Duration::from_secs(10);
            while !reached() {
                assert!(
                    Instant::now() < until,
                    "the connect never reached its point"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let sockets_during = self.policy.sockets.available_permits();
        task.abort();
        let _ = task.await;
        drop(waiting);
        // One lock at a time: `counts` takes the pool's lock too.
        let attempting_after = lock(&pool.state).attempting;
        let sockets_after = self.policy.sockets.available_permits();
        let counts = self.counts(binding);
        let next = tokio::time::timeout(
            Duration::from_secs(5),
            pool.checkout(
                class,
                connection.classes.len() > 1,
                Instant::now() + Duration::from_secs(1),
                &any_query(),
                pool.url.hosts.first(),
                None,
            ),
        )
        .await;
        let next_checkout = matches!(next, Ok(Ok(Lease::New(_))));
        if next_checkout {
            // Given back as an opening task would on a failure.
            drop(SlotGuard {
                pool: Arc::clone(&pool),
                class: class.to_owned(),
                armed: true,
                coming: None,
            });
        }
        Aborted {
            attempting_before,
            sockets_during,
            sockets_after,
            attempting_after,
            counts,
            next_checkout,
        }
    }

    /// Takes a slot of `binding` for a new connection as a call does, with
    /// the binding failing so the slot carries its one attempt, spawns a
    /// task through [`spawn_holding_slot`] (the path [`start_opening`]
    /// takes), and panics in that task.
    /// Returns whether the task panicked and the pool's state after it.
    #[allow(clippy::panic)]
    pub(super) async fn panic_holding_a_slot(
        &self,
        class: &str,
        binding: &str,
    ) -> (bool, bool, bool, Option<(usize, usize, usize)>) {
        let (pool, connection) = self
            .pool_for(class, binding, ConnectionKind::Postgres)
            .unwrap();
        {
            let mut state = lock(&pool.state);
            state.backoff_until = Some(Instant::now());
            state.backoff = MIN_BACKOFF;
        }
        let lease = pool
            .checkout(
                class,
                connection.classes.len() > 1,
                Instant::now() + MAX_WAIT,
                &any_query(),
                pool.url.hosts.first(),
                None,
            )
            .await
            .unwrap();
        let Lease::New(coming) = lease else {
            panic!("an idle connection");
        };
        let attempting_before = lock(&pool.state).attempting;
        let task = spawn_holding_slot(&pool, class, coming, |slot| async move {
            let _slot = slot;
            tokio::task::yield_now().await;
            panic!("a connect task panics");
        });
        let panicked = task.await.is_err_and(|e| e.is_panic());
        let attempting_after = lock(&pool.state).attempting;
        (
            panicked,
            attempting_before,
            attempting_after,
            self.counts(binding),
        )
    }

    /// Sets the connect backoff of this app's pool of `binding`, as failed
    /// connects would: no attempt for `wait` from now.
    pub(super) fn set_backoff(&self, binding: &str, wait: Duration) {
        let state = lock(&self.state);
        if let Some(pool) = state.pools.get(binding) {
            let mut p = lock(&pool.state);
            p.backoff = wait;
            p.backoff_until = Some(Instant::now() + wait);
        }
    }

    /// Connector sockets of the policy not in use.
    pub(super) fn sockets_available(&self) -> usize {
        self.policy.sockets.available_permits()
    }

    /// Calls waiting for a connection of `binding`.
    pub(super) fn waiting(&self, binding: &str) -> Option<usize> {
        let state = lock(&self.state);
        let pool = state.pools.get(binding)?;
        Some(lock(&pool.state).waiting)
    }
}

#[test]
fn trial_blocks_all_pools_before_looking_up_the_binding() {
    let mut policy = ConnectPolicy::allowing(vec![]);
    policy.trial = true;
    let app = AppConnectors::new("acme/shop".into(), policy, BTreeMap::new());
    use ConnectionKind::*;
    for kind in [Postgres, Redis, Mysql, Nats, S3] {
        assert!(
            matches!(app.pool_for("front","db",kind), Err(Failure::NotAllowed(why)) if why.contains("trial"))
        );
    }
}
