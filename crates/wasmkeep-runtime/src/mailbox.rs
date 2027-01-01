//! One mailbox per actor: events run one at a time, in arrival order.
//!
//! Each resident actor is a tokio task that owns its state `S` (in practice
//! a Wasmtime store plus its database handle) and runs queued jobs strictly
//! sequentially. Different actors run in parallel. After `idle_timeout`
//! without events the task drops its state and exits (hibernation); the next
//! event creates it again through the factory.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::pool::WaitClass;
use crate::{ActorAddress, Residency};

/// A boxed, `Send` future borrowing for `'a`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Error type a factory may return.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Timing notifications for an executed mailbox job. Queue/admission wait is excluded.
#[derive(Debug, Clone, Copy)]
pub enum JobTiming {
    /// The state exists and the job is about to run. Initialization is part
    /// of this job's elapsed time (zero for an already resident state).
    Started { initialization: Duration },
    /// The job returned or panicked, before a panicking state is dropped.
    Finished { elapsed: Duration },
}

type Observer<S> = dyn Fn(&ActorAddress, Option<&S>, JobTiming) + Send + Sync;

type Factory<S> =
    dyn Fn(ActorAddress, Residency) -> BoxFuture<'static, Result<S, BoxError>> + Send + Sync;
/// A queued event. It receives the actor state, or the error that kept the
/// state from being created, and reports to its caller either way.
type Job<S> = Box<dyn for<'a> FnOnce(Result<&'a mut S, MailboxError>) -> BoxFuture<'a, ()> + Send>;
/// The step before a drop: asked of the state, awaited before it is dropped.
type Step<S> = dyn for<'a> Fn(&'a mut S, DropCause) -> BoxFuture<'a, StepOutcome> + Send + Sync;

/// A test hook, run before a waiting admission takes a slot.
type BeforeTake = dyn Fn(&ActorAddress) + Send + Sync;

/// Why an actor's state is about to be dropped: what the step before the
/// drop is told (ADR 0034, section 6). It picks its own deadline for an
/// idle or evicted actor; a stop gives the stop's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DropCause {
    /// Idle for the idle timeout.
    Idle,
    /// Asked to hibernate to make room ([`Mailboxes::hibernate`] or a
    /// capacity eviction).
    Evicted,
    /// The mailboxes are closed: no event will reach this state again.
    Stop {
        /// When the stop gives up on the actor, if the stop set one
        /// ([`Mailboxes::close_by`]). The step should end by then.
        deadline: Option<tokio::time::Instant>,
        /// Whether the stop wants the state flushed (a clean stop) or
        /// dropped without waiting (an app deleted).
        flush: bool,
    },
}

/// What the step before a drop answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StepOutcome {
    /// The state may be dropped: it has nothing pending.
    Ready,
    /// The state may be dropped: it gave up what it had pending, and has
    /// already accounted for that itself. Outside a stop an event queued
    /// as the step ended still keeps the state, which then serves it.
    GaveUp,
    /// The state should stay resident; the drop is tried again at the next
    /// idle check, and an eviction looks for another actor (or asks this
    /// one again at once if it is the only idle one: a step answers `Keep`
    /// only after trying for its deadline). During a stop the state is
    /// dropped anyway (no event can reach it); a `Keep` from a hibernation
    /// step as a stop begins runs the stop's step instead.
    Keep,
}

/// Mailbox settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailboxConfig {
    /// Events that may wait in one actor's queue; more are refused with
    /// [`MailboxError::Full`].
    pub queue_capacity: usize,
    /// How long an actor stays resident without events before its state is
    /// dropped.
    pub idle_timeout: Duration,
    /// Maximum actors whose tasks or retained resources may still be alive.
    /// At this limit, a new name is refused with [`MailboxError::Capacity`]
    /// and the least recently active idle actor is asked to hibernate.
    /// A retry can enter only after the old actor's resources have closed.
    pub max_resident: usize,
    /// How long an event may wait for resources an earlier state of its
    /// actor left behind (work still holding its [`Residency`]) to close
    /// before it fails with [`MailboxError::Capacity`]. A new state is
    /// never built beside them. Default: none, the event fails at once.
    pub release_wait: Duration,
}

impl Default for MailboxConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 1024,
            idle_timeout: Duration::from_secs(30),
            max_resident: usize::MAX,
            release_wait: Duration::ZERO,
        }
    }
}

/// What a set's resident room is computed from ([`Mailboxes::resident_share`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResidentShare {
    /// Its residents, reservations not yet returned counted.
    pub residents: usize,
    /// Its own cap (`max_resident`).
    pub cap: usize,
    /// Its floor in the process's pool; 0 without one.
    pub floor: usize,
    /// The pool's limit; its own cap without one.
    pub limit: usize,
    /// The pool's residents, every member counted; its own without one.
    pub process: usize,
}

/// Why an event did not run.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MailboxError {
    /// The actor's queue is full; retry later (maps to 429).
    #[error("actor {0} is overloaded")]
    Full(ActorAddress),
    /// The event did not run because resident capacity is unavailable.
    /// Retry after retiring actors or a failed state's resources close.
    #[error("no resident capacity for actor {0}")]
    Capacity(ActorAddress),
    /// Creating the actor's state failed. The next event tries again.
    #[error("actor {address} failed to start")]
    Init {
        /// The actor.
        address: ActorAddress,
        /// What the factory returned.
        #[source]
        source: BoxError,
    },
    /// The event did not complete: it panicked (a host bug; the actor's
    /// in-memory state is discarded and later events run normally), or the
    /// runtime is shutting down. The event may have partly run.
    #[error("actor {0} stopped before answering")]
    Gone(ActorAddress),
    /// The node is shutting down: it takes no new events.
    #[error("not accepting events for {0}: shutting down")]
    Closed(ActorAddress),
}

/// The set of resident actors and their queues. Cheap to clone.
pub struct Mailboxes<S> {
    inner: Arc<Inner<S>>,
}

impl<S> Clone for Mailboxes<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S> std::fmt::Debug for Mailboxes<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mailboxes")
            .field("config", &self.inner.config)
            .field("resident", &self.resident())
            .finish()
    }
}

/// Time spent with mailboxes registered, summed across actors.
/// Only registration, removal and a scrape touch this lock.
#[derive(Debug, Default)]
pub struct ResidentTime(Mutex<Residence>);

#[derive(Debug, Default)]
struct Residence {
    last: Option<tokio::time::Instant>,
    actors: u32,
    elapsed: Duration,
}

impl ResidentTime {
    fn update(&self, change: impl FnOnce(u32) -> u32) -> Duration {
        let mut r = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let now = tokio::time::Instant::now();
        if let Some(last) = r.last.replace(now) {
            let actors = r.actors;
            r.elapsed += now.saturating_duration_since(last) * actors;
        }
        r.actors = change(r.actors);
        r.elapsed
    }

    /// Includes the time of actors still resident at this instant.
    pub fn elapsed(&self) -> Duration {
        self.update(|n| n)
    }
}

struct Inner<S> {
    resident_time: std::sync::OnceLock<Arc<ResidentTime>>,
    config: MailboxConfig,
    factory: Box<Factory<S>>,
    observer: std::sync::OnceLock<Box<Observer<S>>>,
    /// Run before a state is dropped; none: dropped at once.
    step: Option<Box<Step<S>>>,
    actors: Mutex<Registry<S>>,
    /// Set by `close`: actors finish what is queued, then drop their state.
    closed: tokio::sync::watch::Sender<bool>,
    /// What the stop asked for (`close_by`), set before `closed`:
    /// its deadline and whether to flush.
    stop: Mutex<(Option<tokio::time::Instant>, bool)>,
    /// Steps before a drop running now.
    stepping: std::sync::atomic::AtomicUsize,
    /// One count per admitted actor, retained until its task, state and all
    /// cloned residencies have dropped (deregistration happens earlier).
    tasks: Arc<std::sync::atomic::AtomicUsize>,
    /// Final resource release, an actor becoming idle, or shutdown may let
    /// a bounded admission wait make progress.
    capacity_changed: Arc<tokio::sync::Notify>,
    residency_released: Arc<dyn Fn() + Send + Sync>,
    /// `submit_wait` callers currently waiting for a slot: how many slots
    /// evictions should be freeing.
    waiting: std::sync::atomic::AtomicUsize,
    /// Those refused a slot, by class and ticket: a slot that comes back
    /// goes to the caller that has waited longest (#714), of the class
    /// whose turn it is (#716). Its pool's queue instead, if it joined one.
    queue: crate::pool::WaitQueue,
    /// The pool its residents are drawn from too, if it joined one.
    pool: std::sync::OnceLock<Arc<crate::ResidentPool>>,
    /// Tries to queue a job (for tests: a waiter must not spin).
    tries: std::sync::atomic::AtomicUsize,
    /// Run between the order check and taking a slot (for tests: a slot
    /// that comes back in between).
    before_take: std::sync::OnceLock<Box<BeforeTake>>,
}

impl<S: Send + 'static> Mailboxes<S> {
    /// Creates an empty set. `factory` builds an actor's state the first
    /// time it handles an event (and again after hibernation).
    pub fn new<F, Fut>(config: MailboxConfig, factory: F) -> Self
    where
        F: Fn(ActorAddress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, BoxError>> + Send + 'static,
    {
        Self::new_with_residency(config, move |address, _residency| factory(address))
    }

    /// Creates mailboxes whose factory may retain its capacity reservation.
    /// Clone the [`Residency`] into resources or blocking work that may
    /// outlive the actor task, and release it after those resources close.
    /// The mailbox itself also holds the reservation until its task and state drop.
    pub fn new_with_residency<F, Fut>(config: MailboxConfig, factory: F) -> Self
    where
        F: Fn(ActorAddress, Residency) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, BoxError>> + Send + 'static,
    {
        Self::build(config, factory, None)
    }

    /// [`Self::new_with_residency`], with a step run before each drop of a
    /// state (ADR 0034, section 6): when an actor is about to hibernate,
    /// be evicted or stop, `step` is given its state and the cause, and the
    /// state is dropped only once the step's future resolves.
    ///
    /// - The step runs with the actor still registered, before the check
    ///   that nothing is queued, so no second state is built beside it;
    ///   the state is dropped before the actor leaves the registry too.
    /// - An event that arrives during the step wins: the step's future is
    ///   dropped (it must be cancel-safe), the event runs on the same state
    ///   and the idle wait starts over. The check is made again after any
    ///   step, so an event queued as it ends also keeps the state. One
    ///   queued while the state is being dropped (still registered) runs
    ///   on a new state, built once the old one is gone.
    /// - During a stop no event can arrive ([`Self::close`]), and
    ///   [`StepOutcome::Keep`] is not honoured. A stop that begins during
    ///   another cause's step drops that step's future and runs the step
    ///   again with [`DropCause::Stop`].
    /// - A panic in the step drops the state, as a panicking event does.
    pub fn new_with_step<F, Fut, P>(config: MailboxConfig, factory: F, step: P) -> Self
    where
        F: Fn(ActorAddress, Residency) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, BoxError>> + Send + 'static,
        P: for<'a> Fn(&'a mut S, DropCause) -> BoxFuture<'a, StepOutcome> + Send + Sync + 'static,
    {
        Self::build(config, factory, Some(Box::new(step)))
    }

    fn build<F, Fut>(config: MailboxConfig, factory: F, step: Option<Box<Step<S>>>) -> Self
    where
        F: Fn(ActorAddress, Residency) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, BoxError>> + Send + 'static,
    {
        let capacity_changed = Arc::new(tokio::sync::Notify::new());
        let changed = Arc::clone(&capacity_changed);
        let residency_released = Arc::new(move || changed.notify_waiters());
        Self {
            inner: Arc::new(Inner {
                config,
                factory: Box::new(move |address, residency| Box::pin(factory(address, residency))),
                observer: std::sync::OnceLock::new(),
                resident_time: std::sync::OnceLock::new(),
                step,
                actors: Mutex::new(HashMap::new()),
                closed: tokio::sync::watch::Sender::new(false),
                stop: Mutex::new((None, true)),
                stepping: std::sync::atomic::AtomicUsize::new(0),
                tasks: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                capacity_changed,
                residency_released,
                waiting: std::sync::atomic::AtomicUsize::new(0),
                queue: Mutex::new(crate::pool::Waiters::default()),
                pool: std::sync::OnceLock::new(),
                tries: std::sync::atomic::AtomicUsize::new(0),
                before_take: std::sync::OnceLock::new(),
            }),
        }
    }

    /// Install once before submitting any work.
    pub fn count_residence(&self, total: Arc<ResidentTime>) {
        let actors = lock(&self.inner);
        if self.inner.resident_time.set(Arc::clone(&total)).is_ok() {
            total.update(|n| n + actors.len() as u32);
        }
    }

    /// Installs a synchronous job observer once, before submitting work.
    /// Covers all submission APIs, including resident-only maintenance jobs.
    /// Failed state creation reports Finished with no state. An observer panic
    /// discards the state; subsequent queued jobs can create it again.
    /// Adds no allocation per job; disabled mailboxes read no timing clock.
    pub fn observe_jobs(
        &self,
        observer: impl Fn(&ActorAddress, Option<&S>, JobTiming) + Send + Sync + 'static,
    ) {
        let _ = self.inner.observer.set(Box::new(observer));
    }

    /// Queues `job` for `address` and returns a future for its result.
    ///
    /// Accepted jobs are queued before this function returns, so jobs submitted
    /// in sequence run in that order. It runs with exclusive access to the
    /// actor's state; no other job for this actor runs until it finishes.
    pub fn submit<T, F>(
        &self,
        address: &ActorAddress,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S) -> BoxFuture<'a, T> + Send + 'static,
    {
        let (reply, answer) = oneshot::channel::<Result<T, MailboxError>>();
        let job: Job<S> = Box::new(move |state| {
            Box::pin(async move {
                let result = match state {
                    Ok(state) => Ok(job(state).await),
                    Err(e) => Err(e),
                };
                let _ = reply.send(result);
            })
        });
        let queued = self.enqueue(address, job, None).map_err(|(error, _)| error);
        let address = address.clone();
        async move {
            queued?;
            answer.await.map_err(|_| MailboxError::Gone(address))?
        }
    }

    /// Like [`Self::submit`], only to an actor already registered: never
    /// creates a mailbox (nor evicts another actor for one). `Gone` if the
    /// actor is not resident.
    pub fn submit_if_resident<T, F>(
        &self,
        address: &ActorAddress,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S) -> BoxFuture<'a, T> + Send + 'static,
    {
        let (reply, answer) = oneshot::channel::<Result<T, MailboxError>>();
        let job: Job<S> = Box::new(move |state| {
            Box::pin(async move {
                let result = match state {
                    Ok(state) => Ok(job(state).await),
                    Err(e) => Err(e),
                };
                let _ = reply.send(result);
            })
        });
        let queued = {
            let actors = lock(&self.inner);
            if *self.inner.closed.borrow() {
                Err(MailboxError::Closed(address.clone()))
            } else {
                match actors.get(address) {
                    Some(entry) => entry.tx.try_send(job).map_err(|e| match e {
                        mpsc::error::TrySendError::Full(_) => MailboxError::Full(address.clone()),
                        mpsc::error::TrySendError::Closed(_) => MailboxError::Gone(address.clone()),
                    }),
                    None => Err(MailboxError::Gone(address.clone())),
                }
            }
        };
        let address = address.clone();
        async move {
            queued?;
            answer.await.map_err(|_| MailboxError::Gone(address))?
        }
    }

    /// Installs, once, a hook run with the registry locked between a
    /// waiting admission's order check and its taking a slot, for tests.
    #[doc(hidden)]
    pub fn before_take(&self, hook: impl Fn(&ActorAddress) + Send + Sync + 'static) {
        let _ = self.inner.before_take.set(Box::new(hook));
    }

    /// How many times a job was offered to the registry, for tests.
    #[doc(hidden)]
    pub fn tries(&self) -> usize {
        self.inner.tries.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many registered actors are marked as on their way out, for
    /// tests.
    #[doc(hidden)]
    pub fn leaving(&self) -> usize {
        lock(&self.inner)
            .values()
            .filter(|e| {
                e.activity
                    .evicting
                    .load(std::sync::atomic::Ordering::SeqCst)
            })
            .count()
    }

    /// Draws this set's residents from `pool` too (ADR 0038, section 8),
    /// with `floor` (default: what the explicit floors leave of the pool's
    /// limit, divided by twice the number of members without one, so the
    /// floors never add up to more than the limit): its own `max_resident`
    /// stays its cap. Set once, before the first event.
    pub fn join_pool(&self, pool: &Arc<crate::ResidentPool>, floor: Option<usize>) {
        if self.inner.pool.set(Arc::clone(pool)).is_ok() {
            let member: Arc<dyn crate::pool::Member> = Arc::clone(&self.inner) as _;
            pool.join(Arc::downgrade(&member), floor);
        }
    }

    /// [`Self::submit_if_resident`], which waits at most `limit` for a place if the queue is
    /// full: first come, first served among those who wait, and before any job that comes
    /// while they do. For work that has to get through to an actor whose queue never empties.
    pub fn submit_if_resident_within<T, F>(
        &self,
        address: &ActorAddress,
        limit: Duration,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S) -> BoxFuture<'a, T> + Send + 'static,
    {
        let (reply, answer) = oneshot::channel::<Result<T, MailboxError>>();
        let job: Job<S> = Box::new(move |state| {
            Box::pin(async move {
                let result = match state {
                    Ok(state) => Ok(job(state).await),
                    Err(e) => Err(e),
                };
                let _ = reply.send(result);
            })
        });
        let queue = {
            let actors = lock(&self.inner);
            if *self.inner.closed.borrow() {
                Err(MailboxError::Closed(address.clone()))
            } else {
                match actors.get(address) {
                    Some(entry) => match entry.tx.try_send(job) {
                        Ok(()) => Ok(None),
                        Err(mpsc::error::TrySendError::Full(job)) => {
                            Ok(Some((entry.tx.clone(), job)))
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            Err(MailboxError::Gone(address.clone()))
                        }
                    },
                    None => Err(MailboxError::Gone(address.clone())),
                }
            }
        };
        let address = address.clone();
        async move {
            if let Some((queue, job)) = queue? {
                match tokio::time::timeout(limit, queue.send(job)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => return Err(MailboxError::Gone(address)),
                    Err(_) => return Err(MailboxError::Full(address)),
                }
            }
            answer.await.map_err(|_| MailboxError::Gone(address))?
        }
    }

    /// The figures its resident room is computed from (ADR 0041, section
    /// 2), read now: numbers only.
    pub fn resident_share(&self) -> ResidentShare {
        let residents = self.inner.tasks.load(std::sync::atomic::Ordering::SeqCst);
        let cap = self.inner.config.max_resident;
        match self.inner.pool.get() {
            Some(pool) => ResidentShare {
                residents,
                cap,
                floor: pool.floor_of(Arc::as_ptr(&self.inner).cast::<()>()),
                limit: pool.limit(),
                process: pool.used(),
            },
            None => ResidentShare {
                residents,
                cap,
                floor: 0,
                limit: cap,
                process: residents,
            },
        }
    }

    /// Queues immediately when possible, like [`Self::submit`]. A cold
    /// address may wait at most `limit` for capacity while an idle actor
    /// closes its resources. Only an unaccepted job is retried; accepted
    /// events keep their normal ordering and are never replayed.
    /// Dropping this future cancels an unaccepted job; an accepted job runs
    /// even when its caller stops waiting, as with `submit`.
    pub fn submit_wait<T, F>(
        &self,
        address: &ActorAddress,
        limit: Duration,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S) -> BoxFuture<'a, T> + Send + 'static,
    {
        self.submit_wait_inner(address, limit, WaitClass::Prompt, job, None)
    }

    /// [`Self::submit_wait`] for a caller of `class`: the slots freed while
    /// callers of both classes wait go mostly to [`WaitClass::Prompt`]
    /// ones, and at least one in [`PATIENT_SHARE`](crate::PATIENT_SHARE)
    /// to [`WaitClass::Patient`] ones (#716). Within a class, the caller
    /// that has waited longest goes first, across a shared pool too.
    pub fn submit_wait_as<T, F>(
        &self,
        address: &ActorAddress,
        limit: Duration,
        class: WaitClass,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S) -> BoxFuture<'a, T> + Send + 'static,
    {
        self.submit_wait_inner(address, limit, class, job, None)
    }

    /// Like [`Self::submit_wait`], passing the time since the accepted
    /// enqueue attempt to `job` when it starts. Capacity retries are not
    /// included; creating the mailbox's state is. Failed admission or state
    /// creation never invokes `job`. Untimed submissions allocate no queue timer.
    pub fn submit_wait_timed<T, F>(
        &self,
        address: &ActorAddress,
        limit: Duration,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S, Duration) -> BoxFuture<'a, T> + Send + 'static,
    {
        self.submit_wait_timed_as(address, limit, WaitClass::Prompt, job)
    }

    /// [`Self::submit_wait_timed`] for a caller of `class`, as
    /// [`Self::submit_wait_as`].
    pub fn submit_wait_timed_as<T, F>(
        &self,
        address: &ActorAddress,
        limit: Duration,
        class: WaitClass,
        job: F,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S, Duration) -> BoxFuture<'a, T> + Send + 'static,
    {
        let queued = Arc::new(Mutex::new(std::time::Instant::now()));
        let started = Arc::clone(&queued);
        self.submit_wait_inner(
            address,
            limit,
            class,
            move |state| {
                let elapsed = started.lock().unwrap_or_else(|p| p.into_inner()).elapsed();
                job(state, elapsed)
            },
            Some(queued),
        )
    }

    fn submit_wait_inner<T, F>(
        &self,
        address: &ActorAddress,
        limit: Duration,
        class: WaitClass,
        job: F,
        queued: Option<Arc<Mutex<std::time::Instant>>>,
    ) -> impl Future<Output = Result<T, MailboxError>> + Send + 'static
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut S) -> BoxFuture<'a, T> + Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        let job: Job<S> = Box::new(move |state| {
            Box::pin(async move {
                let result = match state {
                    Ok(state) => Ok(job(state).await),
                    Err(error) => Err(error),
                };
                let _ = reply.send(result);
            })
        });
        let deadline = tokio::time::Instant::now() + limit;
        let mailboxes = self.clone();
        let address = address.clone();
        // Register before checking capacity, including before the returned
        // future is polled, so even a quick retirement cannot lose its wake.
        let mut changed = Box::pin(Arc::clone(&self.inner.capacity_changed).notified_owned());
        changed.as_mut().enable();
        // Counted as demand while it waits, so the wake-ups it gets (after
        // any event on the node) evict only while fewer slots are on their
        // way back than callers are waiting for.
        let mut demand = Some(Waiting::new(Arc::clone(&self.inner), class));
        let ticket = demand.as_ref().map(|waiting| (waiting.ticket, class));
        let enqueue = move |mailboxes: &Self, address: &ActorAddress, job| {
            if let Some(queued) = &queued {
                *queued.lock().unwrap_or_else(|p| p.into_inner()) = std::time::Instant::now();
            }
            mailboxes.enqueue(address, job, ticket)
        };
        let first = enqueue(self, &address, job);
        // Queued behind the callers already refused only once refused
        // itself: a job for a resident actor never touches the queue.
        if let (Err((MailboxError::Capacity(_), _)), Some(waiting)) = (&first, demand.as_mut()) {
            waiting.queue_up();
        }
        async move {
            let mut attempt = first;
            loop {
                match attempt {
                    Ok(()) => {
                        demand.take();
                        break;
                    }
                    Err((error @ MailboxError::Capacity(_), job)) => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(error);
                        }
                        tokio::select! {
                            biased;
                            () = tokio::time::sleep_until(deadline) => return Err(error),
                            () = &mut changed => {}
                        }
                        changed = Box::pin(
                            Arc::clone(&mailboxes.inner.capacity_changed).notified_owned(),
                        );
                        changed.as_mut().enable();
                        attempt = enqueue(&mailboxes, &address, job);
                        if let (Err((MailboxError::Capacity(_), _)), Some(waiting)) =
                            (&attempt, demand.as_mut())
                        {
                            waiting.queue_up();
                        }
                    }
                    Err((error, _)) => return Err(error),
                }
            }
            answer.await.map_err(|_| MailboxError::Gone(address))?
        }
    }

    /// `ticket`: the caller is a `submit_wait` already counted in
    /// `waiting`, with this ticket and class. Refused a slot, it is in
    /// `queue` when this returns: put there under the lock that refused
    /// it, if one did, so no caller behind it ever finds it missing.
    fn enqueue(
        &self,
        address: &ActorAddress,
        job: Job<S>,
        ticket: Option<(u64, WaitClass)>,
    ) -> Result<(), (MailboxError, Job<S>)> {
        let counted = ticket.is_some();
        self.inner
            .tries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut actors = lock(&self.inner);
        // Checked under the registry lock that `close` takes too, so no job
        // slips in after an actor decided its queue was empty.
        if *self.inner.closed.borrow() {
            return Err((MailboxError::Closed(address.clone()), job));
        }
        let job = match actors.get(address) {
            Some(entry) => match entry.tx.try_send(job) {
                Ok(()) => return Ok(()),
                Err(mpsc::error::TrySendError::Full(job)) => {
                    return Err((MailboxError::Full(address.clone()), job));
                }
                // The actor's task ended without deregistering (it panicked).
                Err(mpsc::error::TrySendError::Closed(job)) => job,
            },
            None => job,
        };
        // Free slots go to the callers that have waited longest, one each:
        // a caller takes one only if more are free than callers wait ahead
        // of it. Waiters are woken together and the last woken tends to run
        // first, so otherwise the newest took the slot, and a caller that
        // missed its first chance (a due alarm among new names arriving all
        // the time) kept losing until its wait ran out (#714). Ahead of it
        // are the older callers of its class, and those of the other class
        // whose turn comes first: prompt callers go first, patient ones
        // get one slot in PATIENT_SHARE (#716). With no slot free, the
        // usual path below asks for one.
        if let Some((ticket, class)) = ticket {
            let free = self.free();
            // Those ahead that could take one: of this set, or of another
            // member under its own cap.
            if free > 0 {
                let mut queue = lock_queue(&self.inner);
                if queue.ahead(class, ticket, free, None) {
                    self.queue_in(&mut queue, ticket, class);
                    return Err((MailboxError::Capacity(address.clone()), job));
                }
            }
        }
        if let Some(hook) = self.inner.before_take.get() {
            hook(address);
        }
        let pool = self.inner.pool.get().map(|p| {
            let back = Arc::clone(p);
            let back: Arc<dyn Fn() + Send + Sync> = Arc::new(move || back.released());
            (&p.used, p.limit(), back)
        });
        let Some(residency) = Residency::try_acquire_in(
            &self.inner.tasks,
            self.inner.config.max_resident,
            pool,
            Some(Arc::clone(&self.inner.residency_released)),
        ) else {
            // The shared pool is full (this set is under its own cap):
            // room is made across its members, by their floors (ADR 0038,
            // section 8), with no registry held.
            if let Some(pool) = self.inner.pool.get()
                && self.inner.tasks.load(std::sync::atomic::Ordering::SeqCst)
                    < self.inner.config.max_resident
            {
                drop(actors);
                if let Some((ticket, class)) = ticket {
                    self.queue_in(&mut lock_queue(&self.inner), ticket, class);
                }
                pool.make_room(Arc::as_ptr(&self.inner).cast::<()>(), usize::from(!counted));
                return Err((MailboxError::Capacity(address.clone()), job));
            }
            // Slots already on their way back: actors asked to go that are
            // still registered, and actors gone from the registry whose
            // state or resources are still closing. Evict only for demand
            // they do not cover, so waiters woken again and again (after
            // every event on the node) do not each empty another actor.
            let tasks = self.inner.tasks.load(std::sync::atomic::Ordering::SeqCst);
            let evicting = actors
                .values()
                .filter(|e| {
                    e.activity
                        .evicting
                        .load(std::sync::atomic::Ordering::SeqCst)
                })
                .count();
            let returning = tasks.saturating_sub(actors.len()) + evicting;
            let demand = self.inner.waiting.load(std::sync::atomic::Ordering::SeqCst)
                + usize::from(!counted);
            if returning < demand {
                evict_one(&self.inner, &actors, 0);
            }
            if let Some((ticket, class)) = ticket {
                self.queue_in(&mut lock_queue(&self.inner), ticket, class);
            }
            return Err((MailboxError::Capacity(address.clone()), job));
        };
        // Took a slot. One may have come back between the check above and
        // here (none was free then): the slot is this caller's only if it
        // still has fewer ahead of it than slots free, counting its own;
        // else it goes back, and its return wakes those ahead. A caller
        // on its first try enters the queue under the same lock, so the
        // callers behind it find it there when they are woken. Then the
        // caller leaves the queue and the classes' turn moves on, before
        // anyone woken looks at the queue again.
        //
        // In a pool, `free` is the smaller of this set's free slots and the
        // pool's, as in the check above: with this set at its own cap and
        // other slots free in the pool, a waiter of another set counts as
        // ahead though a pool slot is free for it. The caller then gives
        // back a slot it could have kept: one wake of every waiter, and it
        // tries again; no slot is lost.
        if let Some((ticket, class)) = ticket {
            let mut queue = lock_queue(&self.inner);
            let set = Arc::as_ptr(&self.inner).cast::<()>();
            if queue.ahead(class, ticket, self.free() + 1, Some(set)) {
                self.queue_in(&mut queue, ticket, class);
                drop(queue);
                drop(actors);
                drop(residency);
                return Err((MailboxError::Capacity(address.clone()), job));
            }
            queue.took(class, ticket);
        }
        let (entry, task) = self.new_actor(address.clone(), residency);
        // A fresh queue has room for at least one job.
        let sent = entry
            .tx
            .try_send(job)
            .map_err(|error| (MailboxError::Gone(address.clone()), error.into_inner()));
        actors.insert(address.clone(), entry);
        if let Some(time) = self.inner.resident_time.get() {
            time.update(|n| n + 1);
        }
        // Spawned with the registry unlocked: a runtime shutting down drops
        // the task inside `spawn`, and its registration then takes the
        // registry's lock to remove itself (and the job queued above, with
        // its caller's answer, drops with it).
        drop(actors);
        task.spawn();
        sent
    }

    /// Puts the refused caller with `ticket` in `queue` (again, if it was).
    fn queue_in(&self, queue: &mut crate::pool::Waiters, ticket: u64, class: WaitClass) {
        let member: Arc<dyn crate::pool::Member> = Arc::clone(&self.inner) as _;
        queue.insert(class, ticket, Arc::downgrade(&member));
    }

    /// Slots free now: of this set's cap, and in a pool, of the pool's
    /// limit too (a set under its own cap may have none, #714).
    fn free(&self) -> usize {
        let own = self
            .inner
            .config
            .max_resident
            .saturating_sub(self.inner.tasks.load(std::sync::atomic::Ordering::SeqCst));
        match self.inner.pool.get() {
            Some(pool) => own.min(pool.limit().saturating_sub(pool.used())),
            None => own,
        }
    }

    /// An actor's registry entry and the task that runs it, not spawned
    /// yet.
    fn new_actor(&self, address: ActorAddress, residency: Residency) -> (Entry<S>, ActorTask<S>) {
        let (tx, rx) = mpsc::channel(self.inner.config.queue_capacity.max(1));
        let inner = Arc::clone(&self.inner);
        let entry = Entry {
            tx,
            activity: Arc::new(Activity::default()),
        };
        let own = entry.clone();
        // Reserved before the task runs, so admission and `drained` cannot
        // miss an actor whose factory has not started yet.
        let registration = Registration {
            inner,
            address,
            tx: own.tx.clone(),
            residency,
        };
        (
            entry,
            ActorTask {
                registration,
                own,
                rx,
            },
        )
    }
}

/// An actor's task before it is spawned ([`Mailboxes::new_actor`]).
struct ActorTask<S> {
    registration: Registration<S>,
    own: Entry<S>,
    rx: mpsc::Receiver<Job<S>>,
}

impl<S: Send + 'static> ActorTask<S> {
    fn spawn(self) {
        tokio::spawn(run_actor(self.registration, self.own, self.rx));
    }
}

impl<S> Mailboxes<S> {
    /// Pins `address` resident ([`ResidentPin`]), if it is registered and
    /// still accepts events, and the set is not closed. A drop already under
    /// way (its step before the drop running) is not stopped by the pin
    /// alone: a job queued after pinning wins over that step, and runs on
    /// the same state unless the state was already gone.
    pub fn pin(&self, address: &ActorAddress) -> Option<ResidentPin> {
        let actors = lock(&self.inner);
        if *self.inner.closed.borrow() {
            return None;
        }
        let entry = actors.get(address).filter(|e| !e.tx.is_closed())?;
        entry
            .activity
            .pins
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(ResidentPin {
            activity: Arc::clone(&entry.activity),
            capacity_changed: Arc::clone(&self.inner.capacity_changed),
            pool: self.inner.pool.get().cloned(),
        })
    }

    /// Asks an actor to hibernate once its accepted events have finished
    /// (once its last pin goes, if it is pinned).
    pub fn hibernate(&self, address: &ActorAddress) {
        if let Some(entry) = lock(&self.inner).get(address) {
            entry
                .activity
                .hibernate
                .store(true, std::sync::atomic::Ordering::SeqCst);
            entry.activity.evict.notify_one();
        }
    }

    /// How many jobs wait in `address`'s queue, not counting the one
    /// running (0 without a mailbox): a long maintenance job checks it to
    /// stop early when an event is waiting behind it.
    pub fn waiting(&self, address: &ActorAddress) -> usize {
        lock(&self.inner)
            .get(address)
            .map_or(0, |entry| entry.tx.max_capacity() - entry.tx.capacity())
    }

    /// Whether a job of `address` runs now or waits in its queue (false
    /// without a mailbox). Advisory: an event may arrive right after.
    pub fn busy(&self, address: &ActorAddress) -> bool {
        lock(&self.inner).get(address).is_some_and(|entry| {
            entry
                .activity
                .last
                .load(std::sync::atomic::Ordering::Relaxed)
                == u64::MAX
                || entry.tx.max_capacity() > entry.tx.capacity()
        })
    }

    /// How long `address` has been resident here (its mailbox registered),
    /// if it is.
    pub fn resident_for(&self, address: &ActorAddress) -> Option<Duration> {
        lock(&self.inner)
            .get(address)
            .map(|entry| Duration::from_millis(clock_ms().saturating_sub(entry.activity.since)))
    }

    /// When `address`'s mailbox was registered here, on this process's clock
    /// (ms): another value later means another mailbox.
    pub fn resident_since(&self, address: &ActorAddress) -> Option<u64> {
        lock(&self.inner)
            .get(address)
            .map(|entry| entry.activity.since)
    }

    /// Whether this address has a registered mailbox that still accepts events.
    pub fn contains(&self, address: &ActorAddress) -> bool {
        lock(&self.inner)
            .get(address)
            .is_some_and(|entry| !entry.tx.is_closed())
    }

    /// The registered actors' addresses (in no particular order).
    pub fn addresses(&self) -> Vec<ActorAddress> {
        lock(&self.inner).keys().cloned().collect()
    }

    /// Number of registered actors. Retiring actors and detached resources
    /// may still reserve capacity after leaving this registry.
    pub fn resident(&self) -> usize {
        lock(&self.inner).len()
    }

    /// Stops taking events (new ones fail with [`MailboxError::Closed`]),
    /// for good. Each resident actor finishes the events already queued,
    /// then drops its state as hibernation does, without waiting for the
    /// idle timeout.
    pub fn close(&self) {
        self.close_by(None, true);
    }

    /// [`Self::close`], telling each actor's step before its drop
    /// ([`Self::new_with_step`]) the stop's `deadline` and whether to
    /// `flush` ([`DropCause::Stop`]). Only the first close counts.
    pub fn close_by(&self, deadline: Option<tokio::time::Instant>, flush: bool) {
        let _actors = lock(&self.inner);
        if !*self.inner.closed.borrow() {
            *self
                .inner
                .stop
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = (deadline, flush);
        }
        self.inner.closed.send_replace(true);
        self.inner.capacity_changed.notify_waiters();
    }

    /// How many actors are in their step before a drop now. A stop that
    /// reached its deadline with steps still running gives them a moment
    /// to return.
    pub fn steps_running(&self) -> usize {
        self.inner
            .stepping
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether `close` was called.
    pub fn is_closed(&self) -> bool {
        *self.inner.closed.borrow()
    }

    /// Waits until every actor task, state and retained [`Residency`] has
    /// dropped (after `close`), or `limit` passes. Returns whether all did.
    pub async fn drained(&self, limit: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        while self.inner.tasks.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }
}

type Registry<S> = HashMap<ActorAddress, Entry<S>>;

/// A resident actor's queue, and what eviction needs to know about it.
struct Entry<S> {
    tx: mpsc::Sender<Job<S>>,
    activity: Arc<Activity>,
}

impl<S> Clone for Entry<S> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            activity: Arc::clone(&self.activity),
        }
    }
}

/// When an actor last finished an event (`u64::MAX` while one runs), and
/// how to ask it to hibernate.
struct Activity {
    last: std::sync::atomic::AtomicU64,
    /// When the actor became resident ([`clock_ms`]).
    since: u64,
    evict: tokio::sync::Notify,
    /// Selected for capacity eviction or already dropping state.
    evicting: std::sync::atomic::AtomicBool,
    /// [`ResidentPin`]s held on the actor: while any is, neither its idle
    /// timeout nor an eviction drops its state.
    pins: std::sync::atomic::AtomicUsize,
    /// A [`Mailboxes::hibernate`] asked and not yet acted on: kept while
    /// the actor is pinned (an eviction sharing `evict` does not swallow
    /// it), asked again when the last pin goes, cleared once the state is
    /// dropped (a drop step an event cancels keeps it).
    hibernate: std::sync::atomic::AtomicBool,
}

impl Activity {
    fn pinned(&self) -> bool {
        self.pins.load(std::sync::atomic::Ordering::SeqCst) > 0
    }
}

/// Keeps an actor resident while held ([`Mailboxes::pin`]): its idle
/// timeout does not drop its state, and it is never chosen for eviction.
/// Its events still run. Released when dropped: the last pin wakes the
/// callers waiting for a slot (in its set and in its pool), which may now
/// evict it, and asks again for a hibernation asked meanwhile. Its drop
/// never takes the set's registry lock.
#[must_use = "the actor is pinned only while this is held"]
pub struct ResidentPin {
    activity: Arc<Activity>,
    capacity_changed: Arc<tokio::sync::Notify>,
    pool: Option<Arc<crate::ResidentPool>>,
}

impl std::fmt::Debug for ResidentPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResidentPin").finish_non_exhaustive()
    }
}

impl Drop for ResidentPin {
    fn drop(&mut self) {
        let last = self
            .activity
            .pins
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst)
            == 1;
        if !last {
            return;
        }
        if self
            .activity
            .hibernate
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            self.activity.evict.notify_one();
        }
        self.capacity_changed.notify_waiters();
        if let Some(pool) = &self.pool {
            pool.released();
        }
    }
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            last: std::sync::atomic::AtomicU64::new(clock_ms()),
            since: clock_ms(),
            evict: tokio::sync::Notify::new(),
            evicting: std::sync::atomic::AtomicBool::new(false),
            pins: std::sync::atomic::AtomicUsize::new(0),
            hibernate: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

/// Orders the callers waiting for a slot, across the sets of a pool too.
static NEXT_TICKET: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// One `submit_wait` caller waiting for a slot, for as long as it lives:
/// counted in its set, and in its pool (the one it counted in, if any).
/// Its `ticket` is drawn when it arrives, and queued (in its pool's queue,
/// if any, else its set's) once it is refused.
struct Waiting<S: Send + 'static> {
    inner: Arc<Inner<S>>,
    pool: Option<Arc<crate::ResidentPool>>,
    ticket: u64,
    class: WaitClass,
    queued: bool,
}

impl<S: Send + 'static> Waiting<S> {
    fn new(inner: Arc<Inner<S>>, class: WaitClass) -> Self {
        inner
            .waiting
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let ticket = NEXT_TICKET.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let pool = inner.pool.get().cloned();
        if let Some(pool) = &pool {
            pool.wait_started();
        }
        Self {
            inner,
            pool,
            ticket,
            class,
            queued: false,
        }
    }

    /// Refused a slot: queued (by `enqueue`, under the lock that refused
    /// it), so that callers who came later wait behind it; it leaves the
    /// queue when this drops.
    fn queue_up(&mut self) {
        self.queued = true;
    }

    fn queue(&self) -> &crate::pool::WaitQueue {
        self.pool
            .as_ref()
            .map_or(&self.inner.queue, |pool| &pool.queue)
    }
}

impl<S: Send + 'static> Drop for Waiting<S> {
    fn drop(&mut self) {
        self.inner
            .waiting
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        let others = self.queued && {
            let mut queue = self.queue().lock().unwrap_or_else(|p| p.into_inner());
            queue.remove(self.class, self.ticket);
            !queue.is_empty()
        };
        if let Some(pool) = &self.pool {
            pool.wait_ended();
        }
        // One fewer ahead of the callers behind it. A free slot it held
        // back from them may now be theirs; or it took that slot, and a
        // caller it held back (without asking for a slot, since one was
        // free) must now ask for one. In a pool, they may be another
        // member's.
        if others {
            match &self.pool {
                Some(pool) => pool.released(),
                None => self.inner.capacity_changed.notify_waiters(),
            }
        }
    }
}

/// An actor of `inner` went idle: its set's waiters may evict it, and so
/// may those of the other members of its pool, if any wait.
///
/// Called after the idle time is stored in `last`. The pool skips the
/// wake-up when nobody waits, so a waiter arriving meanwhile must not miss
/// both: it counts itself in the pool, then reads `last` in its eviction
/// scan; the actor stores `last`, then reads the pool's count. All four
/// are `SeqCst`, so at least one of them sees the other.
fn went_idle<S>(inner: &Inner<S>) {
    inner.capacity_changed.notify_waiters();
    if let Some(pool) = inner.pool.get() {
        pool.went_idle();
    }
}

impl<S: Send + 'static> crate::pool::Member for Inner<S> {
    fn oldest_idle(&self, floor: usize) -> Option<u64> {
        oldest_idle(&lock(self), floor).map(|(last, _)| last)
    }

    fn evict_oldest(&self, floor: usize) -> bool {
        evict_one(self, &lock(self), floor)
    }

    fn returning(&self) -> usize {
        let actors = lock(self);
        let evicting = actors
            .values()
            .filter(|e| {
                e.activity
                    .evicting
                    .load(std::sync::atomic::Ordering::SeqCst)
            })
            .count();
        self.tasks
            .load(std::sync::atomic::Ordering::SeqCst)
            .saturating_sub(actors.len())
            + evicting
    }

    fn waiting(&self) -> usize {
        self.waiting.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn wake(&self) {
        self.capacity_changed.notify_waiters();
    }

    fn has_room(&self) -> bool {
        self.tasks.load(std::sync::atomic::Ordering::SeqCst) < self.config.max_resident
    }
}

/// Only registered actors without a departure mark count toward the
/// floor. Reservations still closing have already left the registry.
fn oldest_idle<S>(actors: &Registry<S>, floor: usize) -> Option<(u64, &Entry<S>)> {
    let mut staying = 0;
    let oldest = actors
        .values()
        .filter(|e| {
            !e.activity
                .evicting
                .load(std::sync::atomic::Ordering::SeqCst)
        })
        .inspect(|_| staying += 1)
        .filter(|e| !e.activity.pinned() && e.tx.capacity() == e.tx.max_capacity())
        .map(|e| (e.activity.last.load(std::sync::atomic::Ordering::SeqCst), e))
        .filter(|(last, _)| *last != u64::MAX)
        .min_by_key(|(last, _)| *last);
    oldest.filter(|_| staying > floor)
}

/// The pool's earlier scan is advisory. Count again under the same
/// registry lock that reserves the departure, including for local caps.
fn evict_one<S>(inner: &Inner<S>, actors: &Registry<S>, floor: usize) -> bool {
    let Some((_, entry)) = oldest_idle(actors, floor) else {
        return false;
    };
    entry
        .activity
        .evicting
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // A job can start between the scan and the mark. Paired with
    // the busy store and mark check at job start, one side must see
    // the other even if the job never finishes.
    if entry
        .activity
        .last
        .load(std::sync::atomic::Ordering::SeqCst)
        == u64::MAX
    {
        withdraw_eviction(inner, &entry.activity);
    } else {
        entry.activity.evict.notify_one();
    }
    true
}

/// The slot is no longer coming back. Wake local and pooled waiters
/// without cancelling an explicit hibernation sharing the same notify.
fn withdraw_eviction<S>(inner: &Inner<S>, activity: &Activity) {
    if activity
        .evicting
        .swap(false, std::sync::atomic::Ordering::SeqCst)
    {
        went_idle(inner);
    }
}

/// Milliseconds on a monotonic clock.
fn clock_ms() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(std::time::Instant::now);
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX - 1)
}

/// The queue of `inner`'s refused callers: its pool's, if it joined one.
fn lock_queue<S>(inner: &Inner<S>) -> std::sync::MutexGuard<'_, crate::pool::Waiters> {
    inner
        .pool
        .get()
        .map_or(&inner.queue, |pool| &pool.queue)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

fn lock<S>(inner: &Inner<S>) -> std::sync::MutexGuard<'_, Registry<S>> {
    inner.actors.lock().unwrap_or_else(|p| p.into_inner())
}

/// Removes only this task's registration, including when its future unwinds.
struct Registration<S> {
    inner: Arc<Inner<S>>,
    address: ActorAddress,
    tx: mpsc::Sender<Job<S>>,
    // Released after Drop removes the registration, including before the first poll.
    residency: Residency,
}

impl<S> Registration<S> {
    fn remove(&self, actors: &mut Registry<S>) {
        if actors
            .get(&self.address)
            .is_some_and(|e| e.tx.same_channel(&self.tx))
        {
            actors.remove(&self.address);
            if let Some(time) = self.inner.resident_time.get() {
                time.update(|n| n - 1);
            }
        }
    }
}

impl<S> Drop for Registration<S> {
    fn drop(&mut self) {
        self.remove(&mut lock(&self.inner));
    }
}

async fn run_actor<S: Send + 'static>(
    registration: Registration<S>,
    own: Entry<S>,
    mut rx: mpsc::Receiver<Job<S>>,
) {
    // Locals (including state) drop before registration and its residency.
    let inner = &registration.inner;
    let address = &registration.address;
    let task_residency = &registration.residency;
    let mut state: Option<S> = None;
    let mut closed = inner.closed.subscribe();
    'events: loop {
        let next = tokio::select! {
            // Queued events first: closing finishes them.
            biased;
            Some(job) = rx.recv() => Ok(job),
            _ = tokio::time::sleep(inner.config.idle_timeout) => Err(false),
            _ = closed.wait_for(|c| *c) => Err(false),
            // Asked to make room: hibernate as if idle for long enough.
            () = own.activity.evict.notified() => Err(true),
        };
        let job = match next {
            Ok(job) => job,
            // Pinned: neither the idle timeout nor an eviction drops it (a
            // stop does). An eviction asked just before the pin is
            // withdrawn, and the waiters woken to choose another actor; a
            // hibernation asked meanwhile keeps its intent, which the last
            // pin's drop asks again.
            // A wake-up whose reason is gone: the hibernation it asked for
            // was done with a state since dropped (a panic, a drop a job
            // raced), or the eviction was withdrawn. Nothing to drop for it.
            Err(true)
                if !own
                    .activity
                    .evicting
                    .load(std::sync::atomic::Ordering::SeqCst)
                    && !own
                        .activity
                        .hibernate
                        .load(std::sync::atomic::Ordering::SeqCst) =>
            {
                continue 'events;
            }
            Err(evicted) if own.activity.pinned() && !*inner.closed.borrow() => {
                if evicted {
                    withdraw_eviction(inner, &own.activity);
                }
                continue 'events;
            }
            Err(evicted) => 'drop: {
                // The step before the drop (ADR 0034, section 6), with the
                // actor still registered: an event that arrives during it
                // wins, and runs on this same state.
                // Counted until the state is dropped or kept, so a stop
                // waiting for the steps also waits for their drops.
                let mut running = None;
                let stepped = match (state.as_mut(), inner.step.as_deref()) {
                    (Some(s), Some(step)) => {
                        let mut cause = drop_cause(inner, evicted);
                        running = Some(Stepping::new(&inner.stepping));
                        loop {
                            let stopping = matches!(cause, DropCause::Stop { .. });
                            let s = &mut *s;
                            // Built inside the guard, so a panic while the
                            // step is called is contained too.
                            let stepping =
                                CatchUnwind(std::pin::pin!(async move { step(s, cause).await }));
                            tokio::select! {
                                biased;
                                Some(job) = rx.recv() => break Stepped::Job(job),
                                outcome = stepping => match outcome {
                                    // Kept by a hibernation's step as a stop
                                    // began: the stop's step runs instead.
                                    Ok(StepOutcome::Keep)
                                        if !stopping && *inner.closed.borrow() =>
                                    {
                                        cause = drop_cause(inner, evicted);
                                    }
                                    outcome => break Stepped::Done(outcome),
                                },
                                // A stop during a hibernation's step: the
                                // step starts over with the stop's deadline.
                                _ = closed.wait_for(|c| *c), if !stopping => {
                                    cause = drop_cause(inner, evicted);
                                }
                            }
                        }
                    }
                    _ => Stepped::Done(Ok(StepOutcome::Ready)),
                };
                match stepped {
                    Stepped::Job(job) => {
                        // Only explicit hibernation survives the job.
                        if evicted
                            && own
                                .activity
                                .hibernate
                                .load(std::sync::atomic::Ordering::SeqCst)
                        {
                            own.activity.evict.notify_one();
                        }
                        break 'drop job;
                    }
                    // Contained like a panicking event: the state goes.
                    Stepped::Done(Err(())) => {
                        own.activity
                            .hibernate
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        state = None;
                    }
                    Stepped::Done(Ok(StepOutcome::Keep)) if !*inner.closed.borrow() => {
                        // Stays resident: no longer on its way out, so an
                        // admission evicts another actor instead.
                        own.activity
                            .evicting
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        own.activity
                            .last
                            .store(clock_ms(), std::sync::atomic::Ordering::SeqCst);
                        went_idle(inner);
                        continue 'events;
                    }
                    Stepped::Done(Ok(_)) => {}
                }
                // Nothing queued: the state goes (hibernation), with the
                // actor still registered, so an event arriving meanwhile
                // queues here instead of building a second state beside
                // this one; it then runs on a new state, built after this
                // one is gone. (A queued event keeps the state.)
                // Counted as on its way out meanwhile, so an admission does
                // not evict another actor for the slot this one returns; a
                // mark an eviction set during the step is kept. A panic in
                // the drop is contained, so the actor still leaves the
                // registry (or serves what was queued) as below.
                if rx.is_empty() && state.is_some() {
                    // A hibernation asked is done once the state goes (not
                    // when its step starts: a cancelled step keeps it).
                    own.activity
                        .hibernate
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                    // Serialize this departure with the floor check,
                    // but never hold the registry while dropping state.
                    let actors = lock(inner);
                    own.activity
                        .evicting
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    drop(actors);
                    let mut gone = state.take();
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        drop(gone.take());
                    }));
                }
                // Deregister under the lock that `enqueue` sends under, and
                // only if nothing was queued meanwhile; otherwise keep going.
                let mut actors = lock(inner);
                if rx.is_empty() {
                    registration.remove(&mut actors);
                    drop(actors);
                    drop(running);
                    return;
                }
                // The queued job wins the biased receive. Leave the mark
                // for job start to withdraw after publishing busy, so a
                // woken waiter cannot select this actor again. Only an
                // unfulfilled explicit hibernation needs another wake.
                if evicted
                    && own
                        .activity
                        .hibernate
                        .load(std::sync::atomic::Ordering::SeqCst)
                {
                    own.activity.evict.notify_one();
                }
                continue 'events;
            }
        };
        // Busy: never chosen for eviction while an event runs.
        own.activity
            .last
            .store(u64::MAX, std::sync::atomic::Ordering::SeqCst);
        if own
            .activity
            .evicting
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            withdraw_eviction(inner, &own.activity);
        }

        // Factory invocation, polling and timing observers are host code too.
        // Contain their panics without losing events already in the queue.
        let outcome = CatchUnwind(std::pin::pin!(async {
            let observer = inner.observer.get();
            let started = observer.map(|_| std::time::Instant::now());
            let initializing = state.is_none();
            if state.is_none() {
                // A panicking event may have left work holding the old state's
                // resources. Never build a second state under that same slot:
                // wait for them a while (`release_wait`), then refuse.
                if !task_residency.is_exclusive() {
                    let deadline = tokio::time::Instant::now() + inner.config.release_wait;
                    // A clone's release is not signalled (only the last one's):
                    // checked every few milliseconds, on this rare path only.
                    while !task_residency.is_exclusive() && tokio::time::Instant::now() < deadline {
                        tokio::time::sleep_until(
                            deadline.min(tokio::time::Instant::now() + Duration::from_millis(5)),
                        )
                        .await;
                    }
                }
                if !task_residency.is_exclusive() {
                    job(Err(MailboxError::Capacity(address.clone()))).await;
                    if let (Some(observer), Some(started)) = (observer, started) {
                        observer(
                            address,
                            None,
                            JobTiming::Finished {
                                elapsed: started.elapsed(),
                            },
                        );
                    }
                    return false;
                }
                match (inner.factory)(address.clone(), task_residency.clone()).await {
                    Ok(s) => state = Some(s),
                    Err(source) => {
                        // This event fails with the cause; the next one retries.
                        job(Err(MailboxError::Init {
                            address: address.clone(),
                            source,
                        }))
                        .await;
                        if let (Some(observer), Some(started)) = (observer, started) {
                            observer(
                                address,
                                None,
                                JobTiming::Finished {
                                    elapsed: started.elapsed(),
                                },
                            );
                        }
                        return false;
                    }
                }
            }
            if let Some(s) = state.as_mut() {
                // A panic in one event must not take the queue down with it:
                // events already queued behind it would be lost. Contain it, drop
                // the possibly inconsistent state, and keep serving. The caller
                // of the panicking event sees `Gone` (its reply was dropped).
                if let (Some(observer), Some(started)) = (observer, started) {
                    observer(
                        address,
                        Some(s),
                        JobTiming::Started {
                            initialization: if initializing {
                                started.elapsed()
                            } else {
                                Duration::ZERO
                            },
                        },
                    );
                }
                let panicked = CatchUnwind(std::pin::pin!(async { job(Ok(s)).await }))
                    .await
                    .is_err();
                if let (Some(observer), Some(started)) = (observer, started) {
                    observer(
                        address,
                        Some(s),
                        JobTiming::Finished {
                            elapsed: started.elapsed(),
                        },
                    );
                }
                return panicked;
            }
            false
        }))
        .await;
        if !matches!(outcome, Ok(false)) && state.is_some() {
            // A hibernation asked of the state that goes is done with it:
            // never carried over to the one the next event builds.
            own.activity
                .hibernate
                .store(false, std::sync::atomic::Ordering::SeqCst);
            drop(state.take());
        }
        own.activity
            .last
            .store(clock_ms(), std::sync::atomic::Ordering::SeqCst);
        went_idle(inner);
    }
}

/// How the step before a drop ended.
enum Stepped<S> {
    /// An event arrived first. The task itself keeps a sender alive.
    Job(Job<S>),
    /// The step's answer, or `Err` if it panicked.
    Done(Result<StepOutcome, ()>),
}

/// What the step before a drop is told: a stop whenever the mailboxes are
/// closed, whatever woke the actor.
fn drop_cause<S>(inner: &Inner<S>, evicted: bool) -> DropCause {
    if *inner.closed.borrow() {
        let (deadline, flush) = *inner
            .stop
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        DropCause::Stop { deadline, flush }
    } else if evicted {
        DropCause::Evicted
    } else {
        DropCause::Idle
    }
}

/// One step before a drop running, for as long as it lives (also when the
/// step is abandoned for an event, or panics).
struct Stepping<'a>(&'a std::sync::atomic::AtomicUsize);

impl<'a> Stepping<'a> {
    fn new(count: &'a std::sync::atomic::AtomicUsize) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Stepping<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Runs a pinned future, turning a panic during any poll into `Err(())`.
struct CatchUnwind<F>(F);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, ()>;

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let fut = &mut self.get_mut().0;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Pin::new(fut).poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(_panic) => std::task::Poll::Ready(Err(())),
        }
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use crate::ResidentPool;

    fn addr(name: &str) -> ActorAddress {
        ActorAddress::new("t", "c", name).unwrap()
    }

    fn app(pool: &Arc<ResidentPool>, floor: usize) -> Mailboxes<()> {
        let m = Mailboxes::new(MailboxConfig::default(), |_| async { Ok(()) });
        m.join_pool(pool, Some(floor));
        m
    }

    fn touch(_: &mut ()) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    #[tokio::test(start_paused = true)]
    async fn resident_time_counts_live_and_retired_mailboxes_once() {
        let pool = ResidentPool::new(4);
        let a = app(&pool, 0);
        let b = app(&pool, 0);
        let first = Arc::new(ResidentTime::default());
        let second = Arc::new(ResidentTime::default());
        a.count_residence(Arc::clone(&first));
        b.count_residence(Arc::clone(&second));
        a.submit(&addr("one"), touch).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        a.submit(&addr("two"), touch).await.unwrap();
        b.submit(&addr("one"), touch).await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(first.elapsed(), Duration::from_secs(5));
        a.close();
        while a.resident() != 0 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(first.elapsed(), Duration::from_secs(5));
        assert_eq!(second.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test]
    async fn concurrent_admissions_count_pending_departures_against_the_floor() {
        let pool = ResidentPool::new(3);
        let a = app(&pool, 1);
        let b = app(&pool, 0);
        a.submit(&addr("one"), touch).await.unwrap();
        a.submit(&addr("two"), touch).await.unwrap();
        let (started, running) = oneshot::channel();
        let _busy = b.submit(&addr("busy"), move |_| {
            started.send(()).unwrap();
            Box::pin(std::future::pending::<()>())
        });
        running.await.unwrap();

        // Submission enqueues synchronously. Without yielding on this
        // thread the first eviction cannot finish before the second try.
        let wait = Duration::from_secs(1);
        use crate::pool::Member;
        // Pause one caller after the advisory scan. Another caller
        // reserves a departure before the first can take the lock again.
        assert!(a.inner.oldest_idle(1).is_some());
        let _other = b.submit_wait(&addr("x"), wait, touch);
        assert_eq!(a.leaving(), 1);
        assert!(
            !a.inner.evict_oldest(1),
            "stale selection crossed the floor"
        );
        assert_eq!(a.leaving(), 1, "A must keep its floor");
    }

    #[tokio::test(start_paused = true)]
    async fn overtaken_eviction_wakes_admission_to_choose_an_idle_peer() {
        let pool = ResidentPool::new(2);
        let a = app(&pool, 0);
        let b = app(&pool, 0);
        a.submit(&addr("one"), touch).await.unwrap();
        a.submit(&addr("two"), touch).await.unwrap();
        let admission = b.submit_wait(&addr("new"), Duration::from_secs(1), touch);
        let victim = lock(&a.inner)
            .iter()
            .find(|(_, e)| {
                e.activity
                    .evicting
                    .load(std::sync::atomic::Ordering::SeqCst)
            })
            .unwrap()
            .0
            .clone();
        // Queue work before the eviction can run and keep the victim
        // busy past the deadline. Only the other resident can leave.
        let _busy = a.submit(&victim, |_| Box::pin(std::future::pending::<()>()));
        let _queued = a.submit(&victim, touch);
        admission.await.expect("idle peer should give up its slot");
        assert!(a.contains(&victim));
    }
}
