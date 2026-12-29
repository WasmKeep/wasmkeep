//! In-memory alarm timer for all actors on this node.
//!
//! The source of truth is each actor's `_wasmkeep_alarm` row. This timer is a
//! cache of "who is due when", updated from the committed row at the end of
//! every event, filled by a scan of the data directory at startup, and drained
//! by delivering due alarms as mailbox events.
//!
//! An event that ends with the time a delivery already handed to the
//! mailbox is for leaves that delivery as it is (ADR 0009, amendment of
//! 2026-11-19): it runs after the event and reads the same alarm.

use std::collections::{BTreeSet, HashMap, HashSet, hash_map::RandomState};
use std::hash::BuildHasher;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, oneshot};

/// How many times in a row a delivery the mailbox dropped is delivered
/// again (with the admission backoff) before its registration is given up:
/// the actor's next event or the sweep delivers the alarm then.
pub(crate) const MAX_DROPPED_REDELIVERIES: u32 = 6;

/// How many deliveries may be in flight at once (handed to the mailbox and
/// not yet ended). Due alarms beyond it wait in the timer, in due order,
/// until a delivery ends: after a restart or an outage, thousands of
/// overdue alarms would otherwise each start a task and read their actor's
/// record at once.
pub(crate) const MAX_DELIVERIES_IN_FLIGHT: usize = 256;

/// The longest the timer sleeps before it looks at the clock again. Its
/// sleep runs on the monotonic clock while due times are wall-clock times:
/// a machine suspended for an hour would otherwise deliver an alarm up to
/// that late.
const MAX_SLEEP: Duration = Duration::from_secs(30);

/// Within how long a deploy brings the alarms that could not run before it, spread by actor.
const SOON_MS: u64 = 1_000;

/// One of the [`MAX_DELIVERIES_IN_FLIGHT`] places: held by a delivery until
/// it ends.
pub(crate) type DeliverySlot = tokio::sync::OwnedSemaphorePermit;
use wasmkeep_runtime::ActorAddress;

enum Cmd {
    Set(ActorAddress, u64),
    /// From an event's end: like `Set`, unless the delivery in flight is
    /// for the same time (`alarm_index::delivery_covers`).
    Sync(ActorAddress, u64),
    /// Like `Set`, unless `address` is already registered for an earlier
    /// time.
    SetIfEarlier(ActorAddress, u64),
    /// Like `Set`, for an alarm that could not run, under the classes of this
    /// deploy sequence: another deploy brings it forward.
    BackOff(ActorAddress, u64, u64),
    /// Keep the due time for handoff. Only a new deploy can run it here.
    AfterDeploy(ActorAddress, u64, u64),
    /// This deploy's classes are the node's now.
    Deployed(u64),
    /// From the bucket's index: like `SetIfEarlier`, but a registration due
    /// within `horizon` ms (a retry this node is backing off) keeps its time.
    Sweep(ActorAddress, u64, u64),
    /// For each (address, at): whether a `Sweep` of it would change
    /// nothing (horizon in ms).
    Pending(Vec<(ActorAddress, u64)>, u64, oneshot::Sender<Vec<bool>>),
    /// Retry a mailbox admission failure (`false`) or a delivery the mailbox
    /// dropped (`true`), retaining its original due-time hint and leaving
    /// any newer registration alone.
    Retry(ActorAddress, Delivery, bool),
    Complete(ActorAddress, Delivery),
    Clear(ActorAddress),
    /// Like `Clear`, only if `address` is registered to wake at this time.
    ClearIf(ActorAddress, u64),
    /// The start's scan of the stored alarms begins.
    ScanBegins,
    /// The scan's alarms, as it read them, and its end.
    Scanned(Vec<(ActorAddress, u64)>),
    /// Every registration: (address, its wake time, or its due-time hint
    /// while a delivery is in flight).
    List(oneshot::Sender<Vec<(ActorAddress, u64)>>),
}

/// Sends updates to the timer task. Cheap to clone.
#[derive(Clone, Debug)]
pub(crate) struct AlarmHandle {
    tx: mpsc::UnboundedSender<Cmd>,
    #[cfg(test)]
    admission_retries: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl AlarmHandle {
    /// Fire `address` at `at` (ms since the Unix epoch), replacing any time
    /// already registered for it.
    pub(crate) fn set(&self, address: ActorAddress, at: u64) {
        let _ = self.tx.send(Cmd::Set(address, at));
    }

    /// The committed alarm `at` an event of `address` ended with: like
    /// [`set`](Self::set), unless the delivery this timer handed to the
    /// mailbox and has not heard back from is for `at`. That delivery runs
    /// after the event and reads the same alarm; registering again would
    /// deliver the round twice. If its result comes back with nothing
    /// registered since, it is delivered again ([`complete`](Self::complete)).
    pub(crate) fn sync(&self, address: ActorAddress, at: u64) {
        let _ = self.tx.send(Cmd::Sync(address, at));
    }

    /// Fire `address` at `at`, as [`set`](Self::set) does: its alarm came due and could not
    /// run, under the classes of deploy `seq`. Another deploy may have mended that, so
    /// [`deployed`](Self::deployed) brings it forward.
    pub(crate) fn back_off(&self, address: ActorAddress, at: u64, seq: u64) {
        let _ = self.tx.send(Cmd::BackOff(address, at, seq));
    }

    pub(crate) fn after_deploy(&self, address: ActorAddress, hint: u64, seq: u64) {
        let _ = self.tx.send(Cmd::AfterDeploy(address, hint, seq));
    }

    /// The node runs the classes of deploy `seq` from now on, or has new secrets for them: every
    /// alarm that waits since it could not run is due within [`SOON_MS`]. Sent before an event
    /// can take one of these classes.
    pub(crate) fn deployed(&self, seq: u64) {
        let _ = self.tx.send(Cmd::Deployed(seq));
    }

    /// Fire `address` at `at`, unless an earlier time is registered for it.
    pub(crate) fn set_if_earlier(&self, address: ActorAddress, at: u64) {
        let _ = self.tx.send(Cmd::SetIfEarlier(address, at));
    }

    /// Fire `address` at `at` (overdue, from the bucket's index), unless
    /// this node already has it registered earlier, or soon: within
    /// `horizon` from now, as a retry with backoff would be.
    pub(crate) fn sweep(&self, address: ActorAddress, at: u64, horizon: Duration) {
        let horizon = u64::try_from(horizon.as_millis()).unwrap_or(u64::MAX);
        let _ = self.tx.send(Cmd::Sweep(address, at, horizon));
    }

    /// For each overdue index entry (address, due time), whether
    /// [`sweep`](Self::sweep) would leave this node's registration as it is
    /// (a delivery in flight, admission backoff, or a time registered
    /// earlier or within `horizon`): delivering it would run nothing. All
    /// `false` if the timer is gone.
    pub(crate) async fn pending(
        &self,
        entries: Vec<(ActorAddress, u64)>,
        horizon: Duration,
    ) -> Vec<bool> {
        let len = entries.len();
        let horizon = u64::try_from(horizon.as_millis()).unwrap_or(u64::MAX);
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Cmd::Pending(entries, horizon, tx)).is_err() {
            return vec![false; len];
        }
        rx.await.unwrap_or_else(|_| vec![false; len])
    }

    /// Retry a refused delivery with exponential backoff and jitter. The
    /// delay ceiling starts at 100 ms and doubles up to 5 s; each delay is
    /// sampled from the upper half of that range. Newer Set/Clear wins.
    pub(crate) fn retry(&self, address: ActorAddress, delivery: Delivery) {
        let _ = self.tx.send(Cmd::Retry(address, delivery, false));
    }

    /// Deliver again, with the same backoff as [`retry`](Self::retry), a
    /// delivery the mailbox dropped before it answered (the actor failed to
    /// start, or the event stopped): nothing else would arm its alarm
    /// until the actor's next event or a sweep. At most
    /// [`MAX_DROPPED_REDELIVERIES`] times in a row; then the registration
    /// is given up, for the next event or the sweep. Newer Set/Clear wins.
    pub(crate) fn redeliver(&self, address: ActorAddress, delivery: Delivery) {
        let _ = self.tx.send(Cmd::Retry(address, delivery, true));
    }

    /// Release delivery state after the event ran. This cannot clear a
    /// registration made by the actor event; if an event's [`sync`](Self::sync)
    /// was left to this delivery and nothing registered since, the alarm is
    /// delivered again instead.
    pub(crate) fn complete(&self, address: ActorAddress, delivery: Delivery) {
        let _ = self.tx.send(Cmd::Complete(address, delivery));
    }

    /// The scan for the stored alarms begins, before any event runs:
    /// [`scanned`](Self::scanned) ends it, whatever it found.
    pub(crate) fn scan_begins(&self) {
        let _ = self.tx.send(Cmd::ScanBegins);
    }

    /// Fires each actor at the time that the scan read for it, unless an event told
    /// this timer of the actor since [`scan_begins`](Self::scan_begins): what the event
    /// committed counts, also that there is no alarm any more, and the scan may have
    /// read the database before it.
    pub(crate) fn scanned(&self, found: Vec<(ActorAddress, u64)>) {
        let _ = self.tx.send(Cmd::Scanned(found));
    }

    /// Per-timer observation for synchronized service tests. Unlike the
    /// process metric, concurrent tests cannot satisfy this observation.
    #[cfg(test)]
    pub(crate) fn admission_retries(&self) -> u64 {
        self.admission_retries
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Forget `address`.
    pub(crate) fn clear(&self, address: ActorAddress) {
        let _ = self.tx.send(Cmd::Clear(address));
    }

    /// Every actor this timer holds an alarm for, with its time. Empty if
    /// the timer is gone.
    pub(crate) async fn registered(&self) -> Vec<(ActorAddress, u64)> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Cmd::List(tx)).is_err() {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    /// Forget `address` if it is registered to wake at `at`: a newer
    /// registration (another time) stays.
    pub(crate) fn clear_if(&self, address: ActorAddress, at: u64) {
        let _ = self.tx.send(Cmd::ClearIf(address, at));
    }
}

/// Milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// [`now_ms`] as a signed timestamp, for file formats that store one.
pub(crate) fn now_ms_i64() -> i64 {
    i64::try_from(now_ms()).unwrap_or(i64::MAX)
}

/// A due-time hint and the identity of this particular delivery. A late
/// retry/acknowledgment must not revive a cleared or replaced alarm, even
/// when the new committed due-time happens to equal the old one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Delivery {
    pub(crate) hint: u64,
    /// Registered by the sweep, from the bucket's index: the hint is an
    /// index entry's time, which may be named by no state.
    pub(crate) swept: bool,
    generation: u64,
}

#[derive(Clone, Copy)]
enum Backoff {
    None,
    Timed,
    /// Keep the hint for handoff. No timer entry until a later deploy.
    AfterDeploy(u64),
}

#[derive(Clone, Copy)]
struct Registration {
    /// None while the mailbox admission/result is outstanding.
    wake: Option<u64>,
    delivery: Delivery,
    refusals: u32,
    /// An event's `Sync` was left to this delivery while it was in flight.
    covered: bool,
    /// Drops by the mailbox redelivered in a row (`MAX_DROPPED_REDELIVERIES`).
    drops: u32,
    backoff: Backoff,
}

#[derive(Default)]
struct Timer {
    /// The latest deploy that this timer was told of.
    deployed: Option<u64>,
    due: BTreeSet<(u64, ActorAddress)>,
    by_address: HashMap<ActorAddress, Registration>,
    generation: u64,
    /// The actors that events told of while the start's scan runs; `None` when none does.
    told: Option<HashSet<ActorAddress>>,
    jitter: RandomState,
    #[cfg(test)]
    admission_retries: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl Timer {
    fn next_generation(&mut self) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.generation
    }

    fn clear(&mut self, address: &ActorAddress) {
        if let Some(old) = self.by_address.remove(address)
            && let Some(wake) = old.wake
        {
            self.due.remove(&(wake, address.clone()));
        }
    }

    fn set(&mut self, address: ActorAddress, at: u64) {
        self.register(address, at, false);
    }

    fn register(&mut self, address: ActorAddress, at: u64, swept: bool) {
        self.clear(&address);
        let generation = self.next_generation();
        self.by_address.insert(
            address.clone(),
            Registration {
                wake: Some(at),
                delivery: Delivery {
                    hint: at,
                    swept,
                    generation,
                },
                refusals: 0,
                covered: false,
                drops: 0,
                backoff: Backoff::None,
            },
        );
        self.due.insert((at, address));
    }

    /// When a deploy brings `address`'s waiting alarm.
    fn soon(&self, address: &ActorAddress, now: u64) -> u64 {
        now.saturating_add(self.jitter.hash_one(address) % SOON_MS)
    }

    /// Whether a sweep of `address` at `at` leaves its registration as is.
    fn sweep_keeps(&self, address: &ActorAddress, at: u64, now: u64, horizon: u64) -> bool {
        self.by_address.get(address).is_some_and(|old| {
            // The index may still contain the same overdue alarm.
            // It must not bypass admission backoff or duplicate an
            // in-flight delivery. An explicit Set still wins.
            old.wake.is_none()
                || matches!(old.backoff, Backoff::AfterDeploy(_))
                || (old.refusals > 0 && old.delivery.hint == at)
                || old
                    .wake
                    .is_some_and(|wake| wake <= at || wake <= now.saturating_add(horizon))
        })
    }

    fn apply(&mut self, cmd: Cmd, now: u64) {
        if let Some(told) = &mut self.told
            && let Cmd::Set(a, _)
            | Cmd::Sync(a, _)
            | Cmd::SetIfEarlier(a, _)
            | Cmd::BackOff(a, ..)
            | Cmd::AfterDeploy(a, ..)
            | Cmd::Clear(a) = &cmd
        {
            told.insert(a.clone());
        }
        match cmd {
            Cmd::ScanBegins => self.told = Some(HashSet::new()),
            Cmd::Scanned(found) => {
                let told = self.told.take().unwrap_or_default();
                for (address, at) in found {
                    // One registered without an event (a sweep of the bucket's index)
                    // is due, and its delivery reads the database.
                    if !told.contains(&address) && !self.by_address.contains_key(&address) {
                        self.set(address, at);
                    }
                }
            }
            Cmd::Set(address, at) => self.set(address, at),
            Cmd::Sync(address, at) => {
                let in_flight = self
                    .by_address
                    .get(&address)
                    .and_then(|r| r.wake.is_none().then_some(r.delivery.hint));
                if wasmkeep_cluster::alarm_index::delivery_covers(in_flight, at) {
                    if let Some(r) = self.by_address.get_mut(&address) {
                        r.covered = true;
                    }
                } else {
                    self.set(address, at);
                }
            }
            Cmd::SetIfEarlier(address, at) => {
                if !self
                    .by_address
                    .get(&address)
                    .is_some_and(|old| old.wake.is_some_and(|wake| wake <= at))
                {
                    self.set(address, at);
                }
            }
            Cmd::BackOff(address, at, seq) => {
                // The deploy landed while the event ran on the classes before it.
                let overtaken = self.deployed.is_some_and(|deployed| deployed != seq);
                let at = if overtaken {
                    at.min(self.soon(&address, now))
                } else {
                    at
                };
                self.set(address.clone(), at);
                if let Some(r) = self.by_address.get_mut(&address) {
                    r.backoff = Backoff::Timed;
                }
            }
            Cmd::AfterDeploy(address, hint, seq) => {
                self.set(address.clone(), hint);
                // The deploy can overtake this event. In that case the
                // original alarm is already due on the new classes.
                if self.deployed.is_none_or(|current| current <= seq) {
                    self.due.remove(&(hint, address.clone()));
                    if let Some(r) = self.by_address.get_mut(&address) {
                        r.backoff = Backoff::AfterDeploy(seq);
                    }
                }
            }
            Cmd::Deployed(seq) => {
                self.deployed = Some(seq);
                let waiting: Vec<_> = self
                    .by_address
                    .iter()
                    .filter_map(|(address, r)| {
                        let wake = r.wake?;
                        let at = match r.backoff {
                            Backoff::Timed => self.soon(address, now).min(wake),
                            Backoff::AfterDeploy(previous) if seq > previous => wake,
                            _ => return None,
                        };
                        Some((address.clone(), at))
                    })
                    .collect();
                for (address, at) in waiting {
                    self.set(address, at);
                }
            }
            Cmd::Sweep(address, at, horizon) => {
                if !self.sweep_keeps(&address, at, now, horizon) {
                    self.register(address, at, true);
                }
            }
            Cmd::Pending(entries, horizon, reply) => {
                let kept = entries
                    .iter()
                    .map(|(address, at)| self.sweep_keeps(address, *at, now, horizon))
                    .collect();
                let _ = reply.send(kept);
            }
            Cmd::Retry(address, delivery, dropped) => {
                let Some(old) = self.by_address.get(&address).copied() else {
                    return;
                };
                if old.delivery != delivery || old.wake.is_some() {
                    return;
                }
                // Bounded: an actor that never starts would otherwise be
                // activated every 5 s at most, forever, with no node-wide
                // cap. Given up, its alarm waits for the actor's next event
                // (the next `Sync` registers anew: nothing is in flight) or
                // the sweep, as before 0.7.0.
                if dropped && old.drops >= MAX_DROPPED_REDELIVERIES {
                    self.clear(&address);
                    return;
                }
                let ceiling = (100_u64 << old.refusals.min(6)).min(5000);
                let floor = ceiling / 2;
                let random = self.jitter.hash_one((&address, delivery.generation));
                let delay = floor + random % (ceiling - floor + 1);
                let wake = now.saturating_add(delay);
                let generation = self.next_generation();
                // The retried delivery is handed over after any event that
                // was left to this one: it reads that event's alarm.
                self.by_address.insert(
                    address.clone(),
                    Registration {
                        wake: Some(wake),
                        delivery: Delivery {
                            generation,
                            ..delivery
                        },
                        refusals: old.refusals.saturating_add(1),
                        covered: false,
                        drops: old.drops.saturating_add(u32::from(dropped)),
                        backoff: Backoff::None,
                    },
                );
                self.due.insert((wake, address));
                if dropped {
                    crate::metrics::inc(&crate::metrics::METRICS.alarm_dropped_deliveries);
                } else {
                    crate::metrics::inc(&crate::metrics::METRICS.alarm_admission_retries);
                    #[cfg(test)]
                    self.admission_retries
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            Cmd::Complete(address, delivery) => {
                let Some(old) = self.by_address.get(&address).copied() else {
                    return;
                };
                if old.delivery != delivery || old.wake.is_some() {
                    return;
                }
                if wasmkeep_cluster::alarm_index::deliver_again(old.covered) {
                    // An event committed this time while the delivery was
                    // out, and its run registered nothing since: the alarm
                    // may still be due (the run ended first, or did not
                    // run `on-alarm`). The new delivery reads it.
                    self.set(address, delivery.hint);
                } else {
                    self.clear(&address);
                }
            }
            Cmd::Clear(address) => self.clear(&address),
            Cmd::List(reply) => {
                let all = self
                    .by_address
                    .iter()
                    .map(|(a, r)| (a.clone(), r.wake.unwrap_or(r.delivery.hint)))
                    .collect();
                let _ = reply.send(all);
            }
            Cmd::ClearIf(address, at) => {
                if self
                    .by_address
                    .get(&address)
                    .is_some_and(|r| r.wake == Some(at))
                {
                    self.clear(&address);
                }
            }
        }
    }

    fn wait(&self, now: u64) -> Duration {
        self.due.first().map_or(MAX_SLEEP, |(at, _)| {
            Duration::from_millis(at.saturating_sub(now)).min(MAX_SLEEP)
        })
    }

    fn pop_due(&mut self, now: u64) -> Option<(ActorAddress, Delivery)> {
        while let Some((at, _)) = self.due.first() {
            if *at > now {
                return None;
            }
            if let Some((_, address)) = self.due.pop_first()
                && let Some(registration) = self.by_address.get_mut(&address)
            {
                registration.wake = None;
                return Some((address, registration.delivery));
            }
        }
        None
    }
}

/// Starts the timer task; `fire` is called for each due actor with its
/// original due-time hint (once per registration: the actor's next event
/// re-registers it if still pending, unless this delivery is for the same
/// time; then its completion does), and a slot that the delivery holds
/// until it ends: at most [`MAX_DELIVERIES_IN_FLIGHT`] are in flight.
pub(crate) fn spawn(
    fire: impl Fn(ActorAddress, Delivery, DeliverySlot) + Send + 'static,
) -> AlarmHandle {
    spawn_bounded(MAX_DELIVERIES_IN_FLIGHT, fire)
}

/// [`spawn`], with at most `limit` deliveries in flight.
fn spawn_bounded(
    limit: usize,
    fire: impl Fn(ActorAddress, Delivery, DeliverySlot) + Send + 'static,
) -> AlarmHandle {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut timer = Timer::default();
    #[cfg(test)]
    let admission_retries = std::sync::Arc::clone(&timer.admission_retries);
    let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(limit));
    tokio::spawn(async move {
        loop {
            let wait = timer.wait(now_ms());
            // Something is due: wait for a slot (all may be taken), not
            // for the clock.
            let due = wait.is_zero();
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    None => return, // every handle dropped
                    Some(cmd) => timer.apply(cmd, now_ms()),
                },
                slot = std::sync::Arc::clone(&slots).acquire_owned(), if due => {
                    let Ok(slot) = slot else { return };
                    if let Some((address, delivery)) = timer.pop_due(now_ms()) {
                        fire(address, delivery, slot);
                    }
                }
                () = tokio::time::sleep(wait), if !due => {}
            }
        }
    });
    AlarmHandle {
        tx,
        #[cfg(test)]
        admission_retries,
    }
}

#[cfg(test)]
mod tests;
