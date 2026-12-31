//! PostgreSQL transactions across calls (ADR 0032, section 6): `begin`
//! lends one pooled connection to the event ([`super::pool::Lent`]), its
//! statements run on it with the guest's code between them, and `commit` or
//! `rollback` gives it back.
//!
//! What holds, whatever the guest does:
//!
//! - **One event, one transaction.** An event has at most one open
//!   transaction, across bindings ([`EventTransactions`]); the lent
//!   connection is out of the pool's idle list, so no other event, actor or
//!   app can take it, and the event's own `query`, `exec` and `batch` on
//!   that binding are refused (they would wait on the connection the event
//!   holds). A handle kept past its event (in a global) answers
//!   `not-allowed`: the transaction ended with the event.
//! - **Bounded.** The node rolls the transaction back at the binding's
//!   `transaction-timeout-ms` from `begin`, or at the event's deadline if
//!   sooner, with a timer of its own, whatever the guest is doing; every
//!   later call answers `timeout`. Every call on it ends by then too. The
//!   server holds the same bound (`idle_in_transaction_session_timeout`
//!   for the transaction alone) should the node stop.
//! - **Rolled back** when the handle is dropped, when the event ends or
//!   traps ([`EventTransactions::end_event`], and the host dropped), or at
//!   the timeout. The connection goes back to the pool once `ROLLBACK`
//!   (and `DISCARD ALL`) answered; through a pooler in transaction mode,
//!   which gets no `DISCARD ALL`, it is closed instead. A connection whose
//!   state is unknown is closed, the cancel sent first if a statement may
//!   be running.
//! - **Never done what was not.** Only `COMMIT`'s own tag is a commit; a
//!   `COMMIT` whose answer is lost, or not read in time, is
//!   `unknown-outcome`.
//! - **One call at a time** on a transaction: a second call while one is
//!   in flight is `not-allowed` (ADR 0052).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::time::Instant;
use wasmkeep_wit::wasmkeep::connect::postgres::{Outcome, Statement};

use super::Failure;
use super::pool::{AppConnectors, Lent, Work, check_request};
use super::wire::ReadError;

/// The longest the node waits for the answer to a `ROLLBACK` it sends:
/// past it the connection is closed, which rolls back as well.
const ROLLBACK_WAIT: Duration = Duration::from_secs(1);

/// Why a transaction ended: what a later call on it answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    Committed,
    RolledBack,
    /// The server refused its `COMMIT` (a deferred constraint, a
    /// serialization failure) and rolled it back.
    CommitRefused,
    /// Its timeout passed: later calls answer `timeout`.
    TimedOut,
    /// Its event ended (or trapped) with it open.
    WithItsEvent,
    /// Its handle was dropped.
    Dropped,
    /// A call on it timed out, broke or passed a cap: its connection was
    /// closed, which rolled it back.
    Broken,
    /// Its `COMMIT` may have left and its answer was lost: it may have
    /// been kept.
    Unknown,
    /// A deploy changed its binding's `allow-connection` (#627): its
    /// connection closed at once, with no `ROLLBACK` and no cancel sent
    /// (the server rolls back when it sees the close).
    Narrowed,
    /// Its app's connectors were closed (the app's tombstone, the service
    /// stopping): rolled back at once, a statement running cancelled.
    Closed,
}

impl Ended {
    /// The `reason` of `wasmkeep_connect_rollbacks_total` for an open
    /// transaction ended so.
    fn rollback_reason(self) -> Option<&'static str> {
        match self {
            Self::RolledBack => Some("rollback"),
            Self::TimedOut => Some("timeout"),
            Self::WithItsEvent => Some("event_end"),
            Self::Dropped => Some("dropped"),
            Self::CommitRefused => Some("commit_refused"),
            Self::Broken => Some("broken"),
            Self::Closed | Self::Narrowed => Some("closed"),
            Self::Committed | Self::Unknown => None,
        }
    }

    fn failure(self) -> Failure {
        let why = match self {
            Self::TimedOut => return Failure::Timeout,
            Self::Committed => "it was committed",
            Self::RolledBack => "it was rolled back",
            Self::CommitRefused => "its COMMIT was refused, and it was rolled back",
            Self::WithItsEvent => "it was rolled back when its event ended",
            Self::Dropped => "it was dropped",
            Self::Broken => "a call on it failed, and it was rolled back",
            Self::Unknown => "the answer to its COMMIT was lost: it may have been kept",
            Self::Closed => "the app's connections were closed, and it was rolled back",
            Self::Narrowed => {
                "the binding's allow-connection changed: its connection was closed, which \
                 rolled it back"
            }
        };
        Failure::NotAllowed(format!("the transaction has ended: {why}"))
    }
}

enum State {
    Open(Box<Lent>),
    Ended(Ended),
}

/// One transaction: what the guest's handle, its event and its timer
/// share.
struct Shared {
    connectors: Arc<AppConnectors>,
    binding: String,
    /// When the node rolls it back: `transaction-timeout-ms` from `begin`,
    /// or the event's deadline if sooner.
    deadline: Instant,
    /// The binding's caps for an answer.
    caps: (u64, u64),
    /// Still open: read without the lock, by the event's other calls.
    open: AtomicBool,
    /// Its event ended: whatever the lock's holder is doing, no later call
    /// runs on it.
    revoked: AtomicBool,
    /// Its pool was revoked: the binding's `allow-connection` changed
    /// (#627).
    narrowed: tokio::sync::watch::Receiver<bool>,
    state: tokio::sync::Mutex<State>,
    /// A pending end or the final outcome: what a call that finds the
    /// state lock taken answers. Published before an end queues for the
    /// lock; a call already holding it can still record its own outcome.
    ending: std::sync::Mutex<Option<Ended>>,
    timer: std::sync::Mutex<Option<tokio::task::AbortHandle>>,
}

impl Drop for Shared {
    fn drop(&mut self) {
        // The lent connection, if still open, drops with the state: closed,
        // and the server rolls back.
        if let Some(timer) = lock(&self.timer).take() {
            timer.abort();
        }
    }
}

fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Shared {
    /// An open transaction ended `why`, rolled back: counted once.
    fn count_rollback(&self, why: Ended) {
        if let Some(reason) = why.rollback_reason() {
            self.connectors.rolled_back(&self.binding, reason);
        }
    }

    /// What a call answers when it finds the transaction's lock taken: the
    /// error of a transaction ended, if the node is rolling it back (the
    /// timer's rollback is the same expiry as a call finds later), else
    /// that a call is in flight.
    fn locked(&self) -> Failure {
        match *lock(&self.ending) {
            Some(why) => why.failure(),
            None => in_flight(),
        }
    }

    fn stop_timer(&self) {
        if let Some(timer) = lock(&self.timer).take() {
            timer.abort();
        }
    }

    /// Ends the transaction if it is still open (`why`), rolling it back;
    /// waits for a call in flight on it to end first.
    async fn end(&self, why: Ended) {
        // The mutex can reserve its next turn for us before this task
        // resumes. Calls during that handoff must see the pending end,
        // while an outcome already recorded by the holder takes priority.
        lock(&self.ending).get_or_insert(why);
        let mut state = self.state.lock().await;
        if let State::Open(_) = &*state {
            let State::Open(lent) = std::mem::replace(&mut *state, State::Ended(why)) else {
                return;
            };
            self.ended(&mut state, why);
            self.count_rollback(why);
            roll_back(*lent).await;
        } else if let State::Ended(why) = &*state {
            // A call dropped while holding the connection leaves Broken
            // in state without going through `ended`.
            *lock(&self.ending) = Some(*why);
        }
    }

    /// Takes the lent connection out of an open transaction for one call,
    /// leaving it ended as `Broken` until the call puts it back: a call
    /// dropped half way leaves a transaction that answers an error, and a
    /// connection closed (the cancel sent if busy). A transaction past its
    /// deadline is rolled back here and answers `timeout`.
    async fn take(&self, state: &mut State) -> Result<Lent, Failure> {
        match std::mem::replace(state, State::Ended(Ended::Broken)) {
            State::Ended(why) => {
                *state = State::Ended(why);
                Err(why.failure())
            }
            State::Open(lent) if self.revoked.load(Ordering::SeqCst) => {
                self.ended(state, Ended::WithItsEvent);
                self.count_rollback(Ended::WithItsEvent);
                roll_back(*lent).await;
                Err(Ended::WithItsEvent.failure())
            }
            State::Open(lent) if *self.narrowed.borrow() => {
                self.ended(state, Ended::Narrowed);
                self.count_rollback(Ended::Narrowed);
                roll_back(*lent).await;
                Err(Ended::Narrowed.failure())
            }
            State::Open(lent) if *self.connectors.closing().borrow() => {
                self.ended(state, Ended::Closed);
                self.count_rollback(Ended::Closed);
                roll_back(*lent).await;
                Err(Ended::Closed.failure())
            }
            State::Open(lent) if Instant::now() >= self.deadline => {
                self.ended(state, Ended::TimedOut);
                self.count_rollback(Ended::TimedOut);
                roll_back(*lent).await;
                Err(Failure::Timeout)
            }
            State::Open(lent) => Ok(*lent),
        }
    }

    fn ended(&self, state: &mut State, why: Ended) {
        *state = State::Ended(why);
        *lock(&self.ending) = Some(why);
        self.open.store(false, Ordering::SeqCst);
    }

    /// Its event ended: from now on no call runs on it, at once (before
    /// the host's next event can reach a kept handle), and it is rolled
    /// back: here if no task holds its lock, else by the task that does,
    /// or the next call.
    fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
        self.open.store(false, Ordering::SeqCst);
        let lent = match self.state.try_lock() {
            Ok(mut state) => {
                match std::mem::replace(&mut *state, State::Ended(Ended::WithItsEvent)) {
                    State::Open(lent) => {
                        *lock(&self.ending) = Some(Ended::WithItsEvent);
                        Some(lent)
                    }
                    ended @ State::Ended(_) => {
                        *state = ended;
                        None
                    }
                }
            }
            Err(_) => None,
        };
        let Some(lent) = lent else {
            return;
        };
        self.count_rollback(Ended::WithItsEvent);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(roll_back(*lent));
            }
            // No runtime: closed here, which rolls back.
            Err(_) => drop(lent),
        }
    }
}

/// Rolls back the transaction on `lent` and ends the lend: the connection
/// back to the pool once `ROLLBACK` and the reset answered (closed through
/// a pooler in transaction mode), else closed.
async fn roll_back(lent: Lent) {
    // Timed until the connection is given back or closed (#631): the
    // `ROLLBACK` is given up to `ROLLBACK_WAIT`.
    let started = std::time::Instant::now();
    let pool = lent.timer();
    roll_back_untimed(lent).await;
    pool.rolled_back_in(started.elapsed());
}

async fn roll_back_untimed(mut lent: Lent) {
    // Its pool revoked (#627): not another byte to a server the binding's
    // list may now leave out; closing it rolls the transaction back.
    if lent.busy || lent.revoked() {
        lent.abandon();
        return;
    }
    let pooler = lent.pooler();
    // From here an answer not read leaves the session unknown.
    lent.busy = true;
    let mut committing = false;
    let ended = match lent.wire() {
        Some(conn) => {
            tokio::time::timeout(ROLLBACK_WAIT, async {
                let (answer, status) = conn.end_transaction(false, &mut committing).await?;
                Ok::<_, ReadError>((answer, conn.reset_after(status).await))
            })
            .await
        }
        None => Ok(Err(ReadError::Protocol)),
    };
    match ended {
        Ok(Ok((Ok(()), reusable))) => {
            lent.busy = false;
            lent.give_back(reusable && !pooler);
        }
        _ => lent.abandon(),
    }
}

/// An open transaction's handle, as the guest's resource holds it.
pub(crate) struct TxHandle {
    shared: Arc<Shared>,
}

impl TxHandle {
    /// One statement inside the transaction (`rows`: a `query`), within
    /// `timeout_ms` (default 5 s), the transaction's deadline and the
    /// event's.
    pub(crate) async fn run(
        &self,
        event_deadline: Instant,
        statement: Statement,
        timeout_ms: Option<u32>,
    ) -> Result<Outcome, Failure> {
        let shared = &self.shared;
        shared
            .connectors
            .counted(
                &shared.binding,
                self.run_counted(event_deadline, statement, timeout_ms),
            )
            .await
    }

    async fn run_counted(
        &self,
        event_deadline: Instant,
        statement: Statement,
        timeout_ms: Option<u32>,
    ) -> Result<Outcome, Failure> {
        let shared = &self.shared;
        // `SET LOCAL` passes, as in a batch; what controls the transaction
        // or the session does not.
        let work = Work::Batch(vec![statement]);
        check_request(&work)?;
        let Work::Batch(mut one) = work else {
            unreachable!("built above")
        };
        let Some(statement) = one.pop() else {
            unreachable!("one statement")
        };
        let Ok(mut state) = shared.state.try_lock() else {
            return Err(shared.locked());
        };
        let now = Instant::now();
        let asked = timeout_ms.map_or(super::pool::DEFAULT_TIMEOUT, |ms| {
            Duration::from_millis(u64::from(ms))
        });
        if let State::Ended(why) = &*state {
            return Err(why.failure());
        }
        if asked.is_zero() || event_deadline <= now {
            return Err(Failure::Timeout);
        }
        let budget = shared.connectors.budget()?;
        let mut lent = shared.take(&mut state).await?;
        let end = event_deadline.min(shared.deadline).min(now + asked);
        let mut sent = false;
        lent.busy = true;
        let closing = shared.connectors.closing();
        let narrowed = shared.narrowed.clone();
        let ran = match lent.wire() {
            Some(conn) => {
                // Closed or revoked first (#627): a statement not yet
                // written is not written.
                tokio::select! {
                    biased;
                    () = closed(closing) => Err(Ended::Closed),
                    () = closed(narrowed) => Err(Ended::Narrowed),
                    ran = tokio::time::timeout_at(
                        end,
                        conn.run_in_transaction(&statement, shared.caps, end, &mut sent),
                    ) => Ok(ran),
                }
            }
            None => Ok(Ok(Err(ReadError::Protocol))),
        };
        drop(budget);
        // The app's pools closed under it (#631), or its pool revoked by a
        // change of the binding's list (#627): cut, the transaction rolled
        // back (the cancel sent only while the policy still allows it).
        let ran = match ran {
            Ok(ran) => ran,
            Err(why) => {
                lent.abandon();
                shared.ended(&mut state, why);
                shared.count_rollback(why);
                shared.stop_timer();
                return Err(Failure::Unknown(match why {
                    Ended::Narrowed => "the binding's allow-connection changed: the \
                                        transaction's connection was closed, which rolled it back"
                        .into(),
                    _ => {
                        "the app's connections were closed: the transaction was rolled back".into()
                    }
                }));
            }
        };
        match ran {
            Ok(Ok((answer, poisoned))) => {
                lent.busy = false;
                // The server no longer takes writes: the connection is
                // closed when the transaction ends, never reused.
                lent.poisoned |= poisoned;
                let answer = answer.map_err(|e| lent.server_error(e));
                *state = State::Open(Box::new(lent));
                answer
            }
            Ok(Err(e)) => {
                lent.abandon();
                shared.ended(&mut state, Ended::Broken);
                shared.count_rollback(Ended::Broken);
                shared.stop_timer();
                Err(match e {
                    // Nothing of the transaction is kept: its connection
                    // closed before any COMMIT.
                    ReadError::Expired => Failure::Timeout,
                    ReadError::TooLarge => Failure::TooLarge,
                    ReadError::Broken => Failure::Unknown(
                        "the connection broke: the transaction was rolled back".into(),
                    ),
                    ReadError::Protocol => Failure::Unknown(
                        "the server's answer did not follow the protocol: the transaction was \
                         rolled back"
                            .into(),
                    ),
                })
            }
            Err(_) => {
                lent.abandon();
                let why = if end >= shared.deadline {
                    Ended::TimedOut
                } else {
                    Ended::Broken
                };
                shared.ended(&mut state, why);
                shared.count_rollback(why);
                shared.stop_timer();
                Err(if sent {
                    Failure::Timeout
                } else {
                    Failure::Unavailable("no connection in time".into())
                })
            }
        }
    }

    /// Commits: `Ok` only on the server's `COMMIT` tag; an answer lost, or
    /// not read by the transaction's deadline, once `COMMIT` may have left,
    /// is `unknown-outcome`.
    pub(crate) async fn commit(&self, event_deadline: Instant) -> Result<(), Failure> {
        self.shared
            .connectors
            .counted(&self.shared.binding, self.commit_counted(event_deadline))
            .await
    }

    async fn commit_counted(&self, event_deadline: Instant) -> Result<(), Failure> {
        let shared = &self.shared;
        let Ok(mut state) = shared.state.try_lock() else {
            return Err(shared.locked());
        };
        if let State::Ended(why) = &*state {
            return Err(why.failure());
        }
        let budget = shared.connectors.budget()?;
        let mut lent = shared.take(&mut state).await?;
        let end = event_deadline.min(shared.deadline);
        if Instant::now() >= end {
            shared.stop_timer();
            shared.ended(&mut state, Ended::TimedOut);
            shared.count_rollback(Ended::TimedOut);
            // Closing an uncommitted session rolls it back.
            lent.give_back(false);
            return Err(Failure::Timeout);
        }
        let mut committing = false;
        lent.busy = true;
        let ended = match lent.wire() {
            Some(conn) => {
                tokio::time::timeout_at(end, conn.end_transaction(true, &mut committing)).await
            }
            None => Ok(Err(ReadError::Protocol)),
        };
        drop(budget);
        shared.stop_timer();
        match ended {
            Ok(Ok((answer, status))) => {
                let kept = answer.is_ok();
                let answer = answer.map_err(|e| lent.server_error(e));
                let why = if kept {
                    Ended::Committed
                } else {
                    Ended::CommitRefused
                };
                shared.ended(&mut state, why);
                shared.count_rollback(why);
                // The outcome is known: the reset after it only decides
                // whether the connection is reused. Through a pooler a
                // COMMIT that kept nothing leaves no reset to trust. The
                // guest waits for it: no longer than the call has left (a
                // connection whose reset is not answered then is closed),
                // and never past `ROLLBACK_WAIT`.
                let reset_end = end.min(Instant::now() + ROLLBACK_WAIT);
                let reset = match lent.wire() {
                    Some(conn) => {
                        tokio::time::timeout_at(reset_end, conn.reset_after(status)).await
                    }
                    None => Ok(false),
                };
                match reset {
                    Ok(reusable) => {
                        lent.busy = false;
                        let pooler = lent.pooler();
                        lent.give_back(reusable && (kept || !pooler));
                    }
                    Err(_) => lent.abandon(),
                }
                answer
            }
            Ok(Err(_)) if committing => {
                lent.abandon();
                shared.ended(&mut state, Ended::Unknown);
                Err(Failure::Unknown(
                    "the answer to COMMIT was lost: the transaction may have been kept".into(),
                ))
            }
            Ok(Err(_)) => {
                lent.abandon();
                shared.ended(&mut state, Ended::Broken);
                shared.count_rollback(Ended::Broken);
                Err(Failure::Unknown(
                    "the connection broke before COMMIT was sent: the transaction was rolled back"
                        .into(),
                ))
            }
            Err(_) => {
                lent.abandon();
                let why = if committing {
                    Ended::Unknown
                } else {
                    Ended::Broken
                };
                shared.ended(&mut state, why);
                shared.count_rollback(why);
                Err(if committing {
                    Failure::Unknown(
                        "COMMIT got no answer in time: the transaction may have been kept".into(),
                    )
                } else {
                    Failure::Timeout
                })
            }
        }
    }

    /// Rolls back. A transaction already ended answers why; a `ROLLBACK`
    /// whose answer is lost still rolled back (its connection is closed).
    pub(crate) async fn rollback(&self) -> Result<(), Failure> {
        let shared = &self.shared;
        let Ok(mut state) = shared.state.try_lock() else {
            return Err(shared.locked());
        };
        let lent = shared.take(&mut state).await?;
        shared.ended(&mut state, Ended::RolledBack);
        shared.count_rollback(Ended::RolledBack);
        shared.stop_timer();
        roll_back(lent).await;
        Ok(())
    }

    /// The guest dropped its handle: rolled back if still open.
    pub(crate) async fn dropped(self) {
        self.shared.end(Ended::Dropped).await;
        self.shared.stop_timer();
    }

    /// Whether this is the transaction `other` names.
    fn is(&self, other: &Arc<Shared>) -> bool {
        Arc::ptr_eq(&self.shared, other)
    }
}

/// Waits until the app's connectors are closed ([`AppConnectors::close_all`]):
/// at once if they are; never if their signal is gone.
async fn closed(mut closing: tokio::sync::watch::Receiver<bool>) {
    if closing.wait_for(|c| *c).await.is_err() {
        std::future::pending::<()>().await;
    }
}

fn in_flight() -> Failure {
    Failure::NotAllowed("a call on this transaction is already in flight".into())
}

/// The transaction of the event running now, if any (ADR 0032, section 6:
/// one per event): what `begin` checks, and what the end of the event
/// rolls back.
#[derive(Default)]
pub(crate) struct EventTransactions {
    current: Option<Arc<Shared>>,
}

impl std::fmt::Debug for EventTransactions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventTransactions")
            .field("open", &self.open_binding())
            .finish()
    }
}

impl EventTransactions {
    /// The binding of the event's open transaction.
    fn open_binding(&self) -> Option<&str> {
        self.current
            .as_ref()
            .filter(|s| s.open.load(Ordering::SeqCst))
            .map(|s| s.binding.as_str())
    }

    /// A plain call (`query`, `exec`, `batch`) to `binding` by this event,
    /// refused while the event holds a transaction there: it would wait
    /// for a connection while the event keeps one, and with a pool of one
    /// wait for the connection it keeps.
    pub(crate) fn check_plain_call(&self, binding: &str) -> Result<(), Failure> {
        if self.open_binding() == Some(binding) {
            return Err(Failure::NotAllowed(format!(
                "this event holds a transaction on connection {binding}: run the statement in \
                 it, or end it first"
            )));
        }
        Ok(())
    }

    /// The event ended (or its instance is going): its open transaction is
    /// rolled back, its connection given back. The handle, if the guest
    /// kept it, answers `not-allowed` from now on.
    pub(crate) fn end_event(&mut self) {
        let Some(shared) = self.current.take() else {
            return;
        };
        shared.stop_timer();
        shared.revoke();
    }

    /// The guest dropped `tx`: if it was the event's, the event has none.
    pub(crate) fn forget(&mut self, tx: &TxHandle) {
        if self.current.as_ref().is_some_and(|c| tx.is(c)) {
            self.current = None;
        }
    }
}

impl Drop for EventTransactions {
    fn drop(&mut self) {
        self.end_event();
    }
}

/// `begin` for `class` on `binding`, within `timeout_ms` and the event's
/// `deadline`: refused when the event has an open transaction, on a
/// `read-only` binding, or without `connectors`, before anything is sent.
pub(crate) async fn begin(
    event: &mut EventTransactions,
    connectors: Option<Arc<AppConnectors>>,
    class: &str,
    deadline: Instant,
    binding: &str,
    timeout_ms: Option<u32>,
) -> Result<TxHandle, Failure> {
    let Some(connectors) = connectors else {
        return Err(Failure::NotAllowed(format!(
            "no connection named {binding} in the deployed version"
        )));
    };
    connectors
        .counted(
            binding,
            begin_counted(event, &connectors, class, deadline, binding, timeout_ms),
        )
        .await
}

async fn begin_counted(
    event: &mut EventTransactions,
    connectors: &Arc<AppConnectors>,
    class: &str,
    deadline: Instant,
    binding: &str,
    timeout_ms: Option<u32>,
) -> Result<TxHandle, Failure> {
    if let Some(open) = event.open_binding() {
        return Err(Failure::NotAllowed(format!(
            "one transaction per event: this event's transaction on connection {open} is still \
             open"
        )));
    }
    // Its life counts from here: the wait for a connection included.
    let started = Instant::now();
    let lent = connectors.lend(class, deadline, binding, timeout_ms).await;
    connectors.begin_waited(binding, started.elapsed());
    let (mut lent, connection, budget, end, tx_deadline) = lent?;
    // The binding's breaker, if this `begin` is its probe: decided by the
    // answer to `BEGIN`, released when this ends without one.
    let _probe = lent.take_probe();
    if Instant::now() >= end {
        lent.give_back(true);
        return Err(Failure::Unavailable("no connection in time".into()));
    }
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1);
    // The server's own bounds, should the node stop: a statement, and a
    // stretch idle in the transaction, at most what is left of its life
    // and a second. (Its whole life is the node's to bound.)
    let left = tx_deadline.saturating_duration_since(Instant::now()) + Duration::from_secs(1);
    let statement_ms = millis(lent.server_timeout().min(left));
    let idle_ms = millis(left);
    let mut sent = false;
    lent.busy = true;
    let heard = lent.heard();
    let since = Instant::now();
    let begun = match lent.wire() {
        Some(conn) => {
            tokio::time::timeout_at(end, conn.begin(statement_ms, idle_ms, end, &mut sent)).await
        }
        None => Ok(Err(ReadError::Protocol)),
    };
    drop(budget);
    match &begun {
        Ok(Ok(_)) => lent.answered(),
        // Only the call's own timeout says the server is silent: the
        // event's or the transaction's deadline cut it, not the server.
        Err(_) if sent && end >= lent.own_end() => lent.timed_out(heard.as_ref(), since),
        _ => {}
    }
    match begun {
        Ok(Err(ReadError::Expired)) => {
            lent.busy = false;
            lent.give_back(true);
            return Err(Failure::Unavailable("no connection in time".into()));
        }
        Ok(Ok(Ok(()))) => lent.busy = false,
        Ok(Ok(Err(e))) => {
            // A session the server refused BEGIN on is not reused.
            lent.busy = false;
            let failure = lent.server_error(e);
            lent.give_back(false);
            return Err(failure);
        }
        Ok(Err(_)) => {
            lent.abandon();
            return Err(Failure::Unknown(
                "the connection broke at BEGIN: no transaction was opened".into(),
            ));
        }
        Err(_) => {
            lent.abandon();
            return Err(if sent {
                Failure::Timeout
            } else {
                Failure::Unavailable("no connection in time".into())
            });
        }
    }
    let shared = Arc::new(Shared {
        connectors: Arc::clone(connectors),
        binding: binding.to_owned(),
        deadline: tx_deadline,
        caps: (connection.max_rows, connection.max_bytes),
        open: AtomicBool::new(true),
        revoked: AtomicBool::new(false),
        narrowed: lent.revocation(),
        state: tokio::sync::Mutex::new(State::Open(Box::new(lent))),
        ending: std::sync::Mutex::new(None),
        timer: std::sync::Mutex::new(None),
    });
    // The node's own bound: rolled back at the deadline, whatever the guest
    // is doing. The timer holds the transaction weakly: one dropped before
    // is gone already.
    let weak: Weak<Shared> = Arc::downgrade(&shared);
    // The app's pools closed (#631), before or after this: rolled back at
    // once, as at the deadline.
    let closing = connectors.closing();
    // Its pool revoked by a change of the binding's list (#627): ended
    // at once, its connection closed.
    let narrowed = shared.narrowed.clone();
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let timer = handle.spawn(async move {
            let why = tokio::select! {
                () = tokio::time::sleep_until(tx_deadline) => Ended::TimedOut,
                () = closed(closing) => Ended::Closed,
                () = closed(narrowed) => Ended::Narrowed,
            };
            if let Some(shared) = weak.upgrade() {
                shared.end(why).await;
            }
        });
        *lock(&shared.timer) = Some(timer.abort_handle());
    }
    event.current = Some(Arc::clone(&shared));
    Ok(TxHandle { shared })
}

#[cfg(test)]
impl TxHandle {
    /// Whether the transaction is still open.
    pub(crate) fn is_open(&self) -> bool {
        self.shared.open.load(Ordering::SeqCst)
    }
}

/// What a host (an actor's, a front's) gives the guest functions of
/// `wasmkeep:connect/postgres-transactions`.
pub(crate) trait TxHost {
    /// The table the guest's handles are kept in.
    fn tx_table(&mut self) -> &mut wasmtime::component::ResourceTable;
    /// The event's transaction.
    fn tx_event(&mut self) -> &mut EventTransactions;
    /// The caller: its app's connectors, its class and its event's call
    /// deadline; or why it may call nothing now (an actor this node no
    /// longer holds).
    fn tx_caller(&self) -> Result<(Option<Arc<AppConnectors>>, String, Instant), Failure>;
}

type WitTransaction = wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction;
type WitError = wasmkeep_wit::wasmkeep::connect::postgres::Error;
use wasmtime::component::Resource;

/// `begin`.
pub(crate) async fn host_begin<H: TxHost>(
    host: &mut H,
    binding: String,
    timeout_ms: Option<u32>,
) -> wasmtime::Result<Result<Resource<WitTransaction>, WitError>> {
    let (connectors, class, deadline) = match host.tx_caller() {
        Ok(caller) => caller,
        Err(f) => return Ok(Err(f.into_wit())),
    };
    match begin(
        host.tx_event(),
        connectors,
        &class,
        deadline,
        &binding,
        timeout_ms,
    )
    .await
    {
        Ok(tx) => {
            let entry = host.tx_table().push(tx)?;
            Ok(Ok(Resource::new_own(entry.rep())))
        }
        Err(f) => Ok(Err(f.into_wit())),
    }
}

/// The transaction a guest handle names, and the event's deadline.
fn handle<H: TxHost>(
    host: &mut H,
    tx: &Resource<WitTransaction>,
) -> wasmtime::Result<Result<(TxHandle, Instant), Failure>> {
    let deadline = match host.tx_caller() {
        Ok((_, _, deadline)) => deadline,
        Err(f) => return Ok(Err(f)),
    };
    let entry: Resource<TxHandle> = Resource::new_borrow(tx.rep());
    let found = host.tx_table().get(&entry)?;
    Ok(Ok((
        TxHandle {
            shared: Arc::clone(&found.shared),
        },
        deadline,
    )))
}

/// `transaction.query` (`rows`) and `transaction.exec`.
pub(crate) async fn host_run<H: TxHost>(
    host: &mut H,
    tx: &Resource<WitTransaction>,
    statement: Statement,
    timeout_ms: Option<u32>,
) -> wasmtime::Result<Result<Outcome, WitError>> {
    let (tx, deadline) = match handle(host, tx)? {
        Ok(found) => found,
        Err(f) => return Ok(Err(f.into_wit())),
    };
    Ok(tx
        .run(deadline, statement, timeout_ms)
        .await
        .map_err(Failure::into_wit))
}

/// `transaction.commit`.
pub(crate) async fn host_commit<H: TxHost>(
    host: &mut H,
    tx: &Resource<WitTransaction>,
) -> wasmtime::Result<Result<(), WitError>> {
    let (tx, deadline) = match handle(host, tx)? {
        Ok(found) => found,
        Err(f) => return Ok(Err(f.into_wit())),
    };
    Ok(tx.commit(deadline).await.map_err(Failure::into_wit))
}

/// `transaction.rollback`: allowed even once the node no longer holds the
/// actor, since it only gives back what the event holds.
pub(crate) async fn host_rollback<H: TxHost>(
    host: &mut H,
    tx: &Resource<WitTransaction>,
) -> wasmtime::Result<Result<(), WitError>> {
    let entry: Resource<TxHandle> = Resource::new_borrow(tx.rep());
    let tx = TxHandle {
        shared: Arc::clone(&host.tx_table().get(&entry)?.shared),
    };
    Ok(tx.rollback().await.map_err(Failure::into_wit))
}

/// The guest dropped its handle: rolled back if still open.
pub(crate) async fn host_drop<H: TxHost>(
    host: &mut H,
    tx: Resource<WitTransaction>,
) -> wasmtime::Result<()> {
    let entry: Resource<TxHandle> = Resource::new_own(tx.rep());
    let tx = host.tx_table().delete(entry)?;
    host.tx_event().forget(&tx);
    tx.dropped().await;
    Ok(())
}

/// `query`'s rows, or `exec`'s count, from a statement's outcome.
pub(crate) fn rows(outcome: Outcome) -> wasmkeep_wit::wasmkeep::connect::postgres::Rows {
    match outcome {
        Outcome::Rows(rows) => rows,
        Outcome::Changed(_) => wasmkeep_wit::wasmkeep::connect::postgres::Rows {
            columns: Vec::new(),
            values: Vec::new(),
        },
    }
}

/// `exec`'s count.
pub(crate) fn changed(outcome: Outcome) -> u64 {
    match outcome {
        Outcome::Changed(n) => n,
        Outcome::Rows(_) => 0,
    }
}

/// Implements `wasmkeep:connect/postgres-transactions` for a host type
/// that is a [`TxHost`].
macro_rules! impl_pg_transactions_host {
    ($host:ty) => {
        impl wasmkeep_wit::wasmkeep::connect::postgres_transactions::HostTransaction for $host {
            async fn query(
                &mut self,
                tx: wasmtime::component::Resource<
                    wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction,
                >,
                sql: String,
                params: Vec<wasmkeep_wit::wasmkeep::connect::postgres::Value>,
                options: wasmkeep_wit::wasmkeep::connect::postgres::Options,
            ) -> wasmtime::Result<
                Result<
                    wasmkeep_wit::wasmkeep::connect::postgres::Rows,
                    wasmkeep_wit::wasmkeep::connect::postgres::Error,
                >,
            > {
                self.leaving(
                    wasmkeep_wit::ways_out::POSTGRES_TRANSACTIONS,
                    "[method]transaction.query",
                )
                .await?;
                let statement = $crate::connect::statement(sql, params, true);
                Ok(
                    $crate::connect::pg_tx::host_run(self, &tx, statement, options.timeout_ms)
                        .await?
                        .map($crate::connect::pg_tx::rows),
                )
            }

            async fn exec(
                &mut self,
                tx: wasmtime::component::Resource<
                    wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction,
                >,
                sql: String,
                params: Vec<wasmkeep_wit::wasmkeep::connect::postgres::Value>,
                options: wasmkeep_wit::wasmkeep::connect::postgres::Options,
            ) -> wasmtime::Result<Result<u64, wasmkeep_wit::wasmkeep::connect::postgres::Error>>
            {
                self.leaving(
                    wasmkeep_wit::ways_out::POSTGRES_TRANSACTIONS,
                    "[method]transaction.exec",
                )
                .await?;
                let statement = $crate::connect::statement(sql, params, false);
                Ok(
                    $crate::connect::pg_tx::host_run(self, &tx, statement, options.timeout_ms)
                        .await?
                        .map($crate::connect::pg_tx::changed),
                )
            }

            async fn commit(
                &mut self,
                tx: wasmtime::component::Resource<
                    wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction,
                >,
            ) -> wasmtime::Result<Result<(), wasmkeep_wit::wasmkeep::connect::postgres::Error>>
            {
                self.leaving(
                    wasmkeep_wit::ways_out::POSTGRES_TRANSACTIONS,
                    "[method]transaction.commit",
                )
                .await?;
                $crate::connect::pg_tx::host_commit(self, &tx).await
            }

            async fn rollback(
                &mut self,
                tx: wasmtime::component::Resource<
                    wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction,
                >,
            ) -> wasmtime::Result<Result<(), wasmkeep_wit::wasmkeep::connect::postgres::Error>>
            {
                self.leaving(
                    wasmkeep_wit::ways_out::POSTGRES_TRANSACTIONS,
                    "[method]transaction.rollback",
                )
                .await?;
                $crate::connect::pg_tx::host_rollback(self, &tx).await
            }

            async fn drop(
                &mut self,
                tx: wasmtime::component::Resource<
                    wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction,
                >,
            ) -> wasmtime::Result<()> {
                $crate::connect::pg_tx::host_drop(self, tx).await
            }
        }

        impl wasmkeep_wit::wasmkeep::connect::postgres_transactions::Host for $host {
            async fn begin(
                &mut self,
                binding: String,
                options: wasmkeep_wit::wasmkeep::connect::postgres::Options,
            ) -> wasmtime::Result<
                Result<
                    wasmtime::component::Resource<
                        wasmkeep_wit::wasmkeep::connect::postgres_transactions::Transaction,
                    >,
                    wasmkeep_wit::wasmkeep::connect::postgres::Error,
                >,
            > {
                self.leaving(wasmkeep_wit::ways_out::POSTGRES_TRANSACTIONS, "begin")
                    .await?;
                $crate::connect::pg_tx::host_begin(self, binding, options.timeout_ms).await
            }
        }
    };
}
pub(crate) use impl_pg_transactions_host;
