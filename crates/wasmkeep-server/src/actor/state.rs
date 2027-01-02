//! One actor's state, owned by its mailbox task: ownership, the instance,
//! replication, and preparing and finishing each event.

use wasmkeep_cluster::tenure;

use super::*;

/// The waits before each new try of a capture that failed reading a file
/// ([`wasmkeep_storage::wal::CaptureError::is_transient`]). A failed
/// capture consumes nothing, so a later try returns the same commits; after
/// the last one, replication stops as for any other capture error. Tried
/// again in place, never left for a later event: a strict class uploads an
/// event's writes before the next event starts, and an actor given up or
/// left idle must not hold commits that were never captured.
const CAPTURE_RETRIES: [Duration; 2] = [Duration::from_millis(10), Duration::from_millis(50)];

/// Whether a capture that failed with `e` on try `attempt` (from 0) is
/// tried again, after the wait returned.
pub(super) fn capture_retry(
    attempt: usize,
    e: &wasmkeep_storage::wal::CaptureError,
) -> Option<Duration> {
    let wait = CAPTURE_RETRIES.get(attempt).copied();
    if e.is_transient() && wait.is_some() {
        crate::traces::warn!(error = %e, attempt = attempt + 1, "a capture failed reading the WAL; trying again");
        return wait;
    }
    None
}

/// A line of its own when a guest trapped on its resource table's cap, so
/// an operator tells it apart from a bug in the guest (the front logs the
/// same). `event` names what trapped.
pub(super) fn log_table_full(app: &str, address: &ActorAddress, event: &str, e: &wasmtime::Error) {
    if crate::guest_tables::is_table_full(e) {
        crate::traces::warn!(app = %crate::logging::named(app), actor = %crate::logging::actor(address), event, cap = crate::MAX_GUEST_RESOURCES, "guest trapped: it held as many host resources as a store allows");
    }
}

/// How what is told of a start that failed once guest code ran goes out,
/// under a gated hold (ADR 0067).
pub(super) struct GuestRan {
    /// The gate of the hold it ran under, which may have ended since.
    pub(super) gate: crate::replica::Gate,
    /// How the start functions ended, if they did not return.
    ended: Option<Ended>,
}

/// How an actor event answered a request.
pub(super) enum Outcome<B> {
    /// The guest's response.
    Served(Response<HyperOutgoingBody>),
    /// The event failed (trap, timeout, bad response, bucket down...).
    Failed(String),
    /// Guest code ran and answered nothing, under a gated hold: what it wrote stays, so
    /// never [`Self::Refused`], which a sender may take for "not run" (ADR 0067, G7).
    Ended(Ended),
    /// An answer whose writes are not known to be saved, under a gated hold: the host's
    /// `503` with an unknown outcome, never the guest's (ADR 0067, G7).
    Unknown,
    /// Another node owns the actor; the request is handed back untouched so
    /// the caller can forward it there.
    NotOwner(String, Request<B>),
    /// This node may not run the actor now: 503 with `Retry-After` ("this
    /// node cannot run the actor now"), or an `actors.call` failed with
    /// why. Logged and counted by cause where it is answered (#663).
    Refused(NotNow),
    /// This node is draining: the request is handed back for the chosen
    /// peer, which does not own the actor yet, so it is no owner hint
    /// (ADR 0014).
    Elsewhere(String, Request<B>),
    /// The actor does not exist and the request may not create it
    /// ([`crate::access::Access::Existing`]).
    Missing,
    /// An outside request to an internal class
    /// ([`crate::access::Access::Internal`]).
    Forbidden,
}

/// Why this node cannot run an actor's event now: a fixed cause (the
/// metric's label and the log's rate-limit key) and the text.
#[derive(Debug)]
pub(super) struct NotNow {
    pub(super) cause: crate::metrics::Unavailable,
    pub(super) why: String,
    /// When to come back, if it is known: how long the actor still waits
    /// after a restore.
    pub(super) after: Option<Duration>,
    pub(super) job_unsent: bool,
}

impl NotNow {
    pub(super) fn new(cause: crate::metrics::Unavailable, why: impl Into<String>) -> Self {
        Self {
            cause,
            why: why.into(),
            after: None,
            job_unsent: false,
        }
    }

    pub(super) fn job_not_sent() -> Self {
        Self {
            job_unsent: true,
            ..Self::new(
                crate::metrics::Unavailable::Deploy,
                wasmkeep_sdk::jobs::JOB_NOT_SENT,
            )
        }
    }

    /// The actor was restored, and waits `left` more (ADR 0058).
    fn restored(left: Duration) -> Self {
        Self {
            after: Some(left),
            ..Self::new(
                crate::metrics::Unavailable::Restored,
                super::restore_wait::why(left),
            )
        }
    }
}

/// A request `dispatch` hands back to be sent to another node: its owner,
/// or (`elsewhere`) the peer a draining node chose (ADR 0014).
pub(super) struct Handback<B> {
    pub(super) node: String,
    pub(super) req: Request<B>,
    pub(super) elsewhere: bool,
}

/// Whether an event may reach the actor, decided with its class's rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Admitted {
    Yes,
    /// The class's values lack a name it requires (ADR 0016).
    Unconfigured(String),
    /// Outside, `existing`, and the actor does not exist.
    Missing,
    /// Outside, `internal`.
    Forbidden,
    /// Outside, `existing`, and whether the actor exists could not be told
    /// now (the bucket did not answer): retry.
    Unavailable(String),
}

#[derive(Clone, Copy)]
pub(super) struct EventLimits {
    pub(super) cpu: Duration,
    pub(super) wall: Duration,
    pub(super) retry_initial: Duration,
    pub(super) retry_max: Duration,
    /// `--max-unsent-age` (ADR 0034, section 3).
    pub(super) max_unsent_age: Duration,
}

/// The longest a draining node waits for the record of an actor's
/// companion before choosing its peer without it (ADR 0041, amendment of
/// 2026-11-22).
const COMPANION_READ: Duration = Duration::from_secs(1);

/// Per-actor state owned by its mailbox task.
pub(super) struct ActorState {
    pub(super) timing: Arc<super::timing::Timing>,
    /// Moves under way on this node (ADR 0017), shared with the service:
    /// while one is set for this actor, events go to its target instead of
    /// being run or claimed here, whatever state they find (a stub
    /// hibernated, evicted or rebuilt still sees it).
    pub(super) moves: drain::Moves,
    /// This node cannot open the app's secrets (ADR 0016): shared with the
    /// service.
    pub(super) secrets_blocked: Arc<std::sync::atomic::AtomicBool>,
    pub(super) address: ActorAddress,
    /// The app's epoch (`ActorConfig::blob_epoch`), part of every actor's
    /// incarnation.
    pub(super) epoch: Arc<str>,
    /// What this hold knows of its incarnation (`incarnation.rs`).
    pub(super) incarnation: Option<super::incarnation::Known>,
    /// The hold that counted a restore of the whole app in its database, until
    /// that is known to be uploaded ([`Self::count_put_back`]).
    pub(super) uncounted_here: Option<u64>,
    /// Its app's metric labels ([`crate::metrics::app_labels`]).
    pub(super) app_labels: Arc<str>,
    pub(super) usage: Arc<crate::metrics::usage::Usage>,
    /// Its app, `tenant/app`, for log lines (ADR 0038, section 9).
    pub(super) app_name: Arc<str>,
    pub(super) class: Arc<ActorClass>,
    pub(super) runtime: Runtime,
    pub(super) storage: Storage,
    pub(super) sql_queue: Option<Arc<crate::sql_queue::SqlQueue>>,
    pub(super) limits: EventLimits,
    pub(super) alarms: AlarmHandle,
    /// Consecutive failed deliveries of an alarm, for backoff.
    pub(super) alarm_failures: u32,
    /// Set while the actor is made ready ([`Self::ensure_ready`]): an event
    /// that ends meanwhile is a start that failed.
    pub(super) starting: Option<super::alarm_delivery::Start>,
    /// Set under a gated hold if the last [`Self::ensure_ready`] failed once
    /// guest code ran (a start function, or `on-init`), not with a failure
    /// of the host before: what is told of it waits for what that code read
    /// and wrote (ADR 0067).
    pub(super) guest_ran: Option<GuestRan>,
    /// The latest alarm time this actor ran `on-alarm` for, with the lease
    /// generation of the hold that ran it (`None` on a single node): a
    /// local delivery of that time again, once the alarm moved, need not
    /// clear it as a stale hint (`alarm_index::stale_clear_skippable`).
    pub(super) delivered_alarm: Option<(Option<u64>, u64)>,
    /// The service, for `actors.call` (set right after construction).
    pub(super) service: ServiceSlot,
    /// The node's WebSocket connections.
    pub(super) sockets: Arc<Sockets>,
    /// Actors waiting on the current event, outermost first.
    pub(super) chain: Chain,
    /// The database while no instance holds it (between rebuilds).
    pub(super) db: Option<ResidentDb>,
    pub(super) live: Option<Live>,
    /// The node's cluster, if it is in one.
    pub(super) cluster: Option<Arc<Cluster>>,
    /// This node's hold on the actor: its lease and, once restored, its
    /// replication to the bucket. Ended only through [`Held`]'s `release`,
    /// `park` or `drop_now` (ADR 0034, section 6); released, or parked
    /// with sockets open, when the state is dropped (hibernation).
    pub(super) held: Option<Held>,
    /// Another node's lease seen on the bucket: (owner, expiry in ms).
    pub(super) owner_hint: Option<(String, u64)>,
    /// The last [`Self::ensure_owner_with`] took the actor, whatever came of it then.
    pub(super) acquired: bool,
    /// The last `ensure_ready` failed because the actor already ran a newer
    /// deploy than this node has: a temporary refusal (503), not an error.
    pub(super) behind_deploy: bool,
    /// Instantiation was interrupted, the first snapshot did not reach the
    /// bucket, or the hold could not take the mode of its class in time;
    /// callers may retry in a fresh mailbox.
    pub(super) activation_interrupted: bool,
    /// The last `ensure_ready` failed because the actor was restored and
    /// must still wait this long before it runs (`restore_wait.rs`).
    pub(super) waiting: Option<Duration>,
    /// What the actor's outbound HTTP may reach.
    pub(super) egress: Arc<crate::egress::EgressPolicy>,
    /// The app's share of the threads that SQL may hold.
    pub(super) sql_threads: crate::sql_threads::SqlThreads,
    /// Where the instance's stdout and stderr go.
    pub(super) guest_log: crate::guest_log::GuestLog,
    /// Shared with open databases and blocking work until their files close.
    pub(super) residency: Residency,
    /// The actor's garbage collection (ADR 0012): one pass at a time, and
    /// one pending request while it runs.
    pub(super) collecting: Arc<Collection>,
    /// The step before a drop last found the hold at its barrier: a drop
    /// with anything still pending is then `unbarriered`, not a panic's.
    pub(super) stepped: bool,
    /// Whether a completion job of this state waits in its queue
    /// (`uploads::post_completion`).
    pub(super) completion_waiting: Arc<std::sync::atomic::AtomicBool>,
    /// The generation of the hold under which a guest event last ran:
    /// only such a hold takes an idle snapshot (ADR 0042, section 2), not
    /// one a maintenance job took (a delete's fence, a blob sweep).
    pub(super) event_hold: Option<u64>,
    /// The witness a strict class's next tenure acknowledges on (ADR 0046),
    /// named in the hold at acquisition. A test-only switch until a node
    /// picks witnesses: no node sets it.
    #[cfg(test)]
    pub(super) peer_level: Option<crate::replica::PeerLevel>,
}

/// The database drops before its reservation, including on a blocking thread
/// whose awaiting event was cancelled. Cloning reserves no additional slot.
pub(super) type ResidentDb = wasmkeep_runtime::Retained<ActorDb>;

/// The replica, shared with the instance for `exec-durable`.
pub(super) type SharedReplica = Arc<tokio::sync::Mutex<Replica>>;

pub(super) struct Live {
    timing: Arc<super::timing::Timing>,
    pub(super) store: Store<ActorHost>,
    pub(super) meter: CpuMeter,
    pub(super) core: ActorCore,
    /// Its HTTP export, of WASI 0.2 or 0.3 (ADR 0048).
    pub(super) proxy: super::wasi3::Handler,
    /// The running event: when it started and its kind, for metrics.
    pub(super) event: Option<(std::time::Instant, &'static str)>,
    /// When it is to end, or the last one was.
    pub(super) ends: super::host::Ends,
}

impl Live {
    /// A new event: the full CPU budget, and its clock started. An event
    /// still open (one that ended without being recorded) is dropped, never
    /// recorded later with a stale start. It may take `wall`: what runs it is
    /// given [`Self::ends`].
    pub(super) fn start_event(&mut self, kind: &'static str, wall: Duration) {
        self.meter.reset_event(&mut self.store);
        self.event = Some((std::time::Instant::now(), kind));
        self.ends = super::host::Ends::after(wall);
        self.store.data_mut().begins(self.ends);
    }

    /// For who runs the event ([`super::host::limit`]).
    pub(super) fn waits(&self) -> super::host::Waits {
        super::host::Waits::new(&self.meter, self.store.data())
    }

    /// Records the running event once: its outcome (`failed` for a trap, a
    /// cut or a guest error) and how long it ran.
    /// Counted under its app, `app` ([`crate::metrics::app_labels`]).
    pub(super) fn record_event(
        &mut self,
        app: &str,
        class: &str,
        metrics: Option<&crate::metrics::ClassMetrics>,
        failed: bool,
    ) {
        let Some((started, kind)) = self.event.take() else {
            return;
        };
        let outcome = if failed { "failed" } else { "ok" };
        if crate::traces::recording() {
            crate::traces::attribute("outcome", outcome);
            crate::traces::attribute("cpu_seconds", self.meter.used().as_secs_f64());
        }
        let elapsed = started.elapsed();
        self.timing.guest(elapsed);
        if kind == "request"
            && let Some(metrics) = metrics
        {
            metrics.request(app, class, failed, elapsed);
            if let Some(fuel) = self.meter.fuel_used(&self.store) {
                metrics.request_fuel(app, class, fuel);
            }
            return;
        }
        crate::metrics::record_event(app, class, kind, outcome, elapsed);
        if let Some(fuel) = self.meter.fuel_used(&self.store) {
            crate::metrics::record_event_fuel(app, class, kind, fuel);
        }
    }
}

/// An instance leaving memory: hibernated, evicted, discarded after a trap,
/// replaced by a new version, or shut down.
impl Drop for Live {
    fn drop(&mut self) {
        crate::metrics::inc(&crate::metrics::METRICS.hibernations);
    }
}

/// The state leaving memory (hibernation, eviction, shutdown): its hold is
/// released, unless the actor still has a socket open on this node, in
/// which case the hold is parked (ADR 0024): the record keeps naming this
/// node, so the next event for the actor, wherever it lands, wakes it
/// here, where its sockets are. Never while this node drains, moves the
/// actor or cannot open the app's secrets: those give the actor up. Both
/// at the hold's barrier (ADR 0034, section 6).
impl Drop for ActorState {
    fn drop(&mut self) {
        // A use that wrote nothing moved no file's time: its end does, for
        // the reclaim of unused copies. Not for a job that took no hold.
        if (self.event_hold.is_some() || self.acquired || self.held.is_some())
            && self
                .cluster
                .as_ref()
                .is_some_and(|c| c.local_copy_retention.is_some())
            && let Some(inner) = self.service.get().and_then(std::sync::Weak::upgrade)
            && let Some(monitor) = &inner.local_copies
        {
            monitor.used(&self.address);
        }
        // A batched hold is parked or released only at the barrier its step
        // before the drop found; otherwise it is dropped now, never parked:
        // after a panic (the mailbox's `CatchUnwind` drops the state outside
        // the step), whatever its marks say, since the panicked event may
        // have committed after them. A strict hold is always flushed.
        // Check before taking the hold: its capture token tells a lost
        // database from one never opened.
        let unmarked = if self.batched_replica().is_some() {
            self.unmarked_commits()
        } else {
            Some(false)
        };
        let Some(hold) = self.held.take() else {
            return;
        };
        let barrier = hold.barrier_at_drop(self.stepped, unmarked);
        if let Barrier::GaveUp(reason) = barrier {
            if reason == Dropped::Unbarriered {
                crate::traces::error!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), "a batched hold dropped without a barrier; its pending writes are given up");
            }
            hold.drop_now_with(reason, u64::from(unmarked != Some(false)));
            return;
        }
        let parkable = hold.is_valid()
            && self.cluster.as_ref().is_some_and(|c| !c.draining())
            && !self
                .secrets_blocked
                .load(std::sync::atomic::Ordering::Acquire)
            && !self
                .moves
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(&self.address)
            && self.sockets.has_open(&self.address);
        if parkable {
            hold.park(barrier, &self.address);
            // The last socket's slot may have gone between the check above
            // and the park, its nudge finding nothing parked yet.
            if !self.sockets.has_open(&self.address)
                && let Some(cluster) = self.cluster.clone()
            {
                let address = self.address.clone();
                tokio::spawn(async move {
                    cluster.release_parked(&address, "last_socket").await;
                });
            }
        } else {
            hold.release(barrier);
        }
    }
}

/// Why the event `req` asks for must not start any more, if so (ADR 0058,
/// section 1.2): it is a node's call, sent too long ago for an answer to be
/// waited for, or a call by an actor this node lost since. Neither depends
/// on seeing the caller leave, which [`ActorState::abandoned`] does: a
/// machine that vanished closes nothing.
fn too_late<B>(req: &Request<B>) -> Option<NotNow> {
    let late = |why: &str| Some(NotNow::new(crate::metrics::Unavailable::Late, why));
    let extensions = req.extensions();
    if extensions
        .get::<crate::cluster::StartBy>()
        .is_some_and(crate::cluster::StartBy::passed)
    {
        return late("the call was sent too long ago; not run");
    }
    if extensions
        .get::<crate::cluster::CallerHold>()
        .is_some_and(|hold| !hold.is_valid())
    {
        return late("this node no longer holds the calling actor; not run");
    }
    None
}

/// Draws the incarnation of an actor the bucket has nothing of, if it is a
/// new one ([`wasmkeep_cluster::blob_sweep::begins`]), whatever its class
/// imports: a later version may import `blobs`.
fn begin_incarnation(db: &mut ResidentDb) -> Result<(), String> {
    let mut read = |key| {
        db.meta(key)
            .map_err(|e| format!("reading whether the actor is new ({key}): {e}"))
    };
    let (stored, ran) = (read(BLOB_INCARNATION_KEY)?, read(INIT_VERSION_KEY)?);
    if !wasmkeep_cluster::blob_sweep::begins(stored.as_deref(), ran.as_deref()) {
        return Ok(());
    }
    let fresh = crate::blobs::random_id().map_err(|e| format!("{e:?}"))?;
    db.set_meta(BLOB_INCARNATION_KEY, &fresh)
        .map_err(|e| format!("writing the blob incarnation: {e}"))
}

impl ActorState {
    /// A guest event's mailbox job is starting, before ownership, restore
    /// and guest preparation. Internal maintenance jobs are not events.
    pub(super) fn record_mailbox_wait(&self, waited: Duration) {
        self.timing.mailbox_wait_nanos.store(
            u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        if let Some(metrics) = &self.class.metrics {
            metrics.mailbox_wait(&self.app_labels, self.address.class(), waited);
        } else {
            crate::metrics::METRICS
                .mailbox_wait_seconds
                .get_in(&self.app_labels, &[("class", self.address.class())])
                .observe(waited);
        }
    }

    /// The mailbox's step before this state is dropped (ADR 0034, section
    /// 6): waits for the hold to reach its barrier, by the site's deadline.
    /// A strict hold is there once no snapshot of it is uploading off the
    /// mailbox, and the drop goes on as before (`Drop for ActorState`
    /// releases or parks).
    ///
    /// For a hibernation or an eviction (never a stop), at the barrier, the
    /// hold then takes its idle snapshot if one is wanted (ADR 0042,
    /// section 2, [`Self::idle_snapshot`]), waits for its one attempt, and
    /// collects what it makes unnecessary. A job arriving meanwhile cancels
    /// the step, not the upload; whatever the step is, no upload outlives
    /// the hold that started it unwaited (a late snapshot of erased data
    /// must not land after another node's erasure).
    ///
    /// Past a clean stop's deadline the hold gives up (`GaveUp(stop)`),
    /// counted and released here; past a hibernation's, it stays resident.
    /// An app deleted is not flushed: its holds end as they are, as before
    /// (counted `app_deleted` once a hold can have anything pending).
    pub(super) fn before_drop(&mut self, cause: DropCause) -> BoxFuture<'_, StepOutcome> {
        Box::pin(async move {
            let _timed = self.timing.work(super::timing::Work::Hibernate);
            self.stepped = false;
            let idle = matches!(cause, DropCause::Idle | DropCause::Evicted);
            // A snapshot that takes minutes is waited for by an actor that nobody needs
            // to make room; an event that comes ends the wait.
            if let Some(flights) = self.cluster.as_ref().map(|c| &c.periodic_flights) {
                if cause != DropCause::Idle {
                    flights.give_way(&self.address);
                } else if flights.is_long(&self.address) {
                    self.settle_flight(None).await;
                }
            }
            if self.batched_replica().is_none() {
                // A tenure with a witness flushes its backlog first, as a
                // batched hold does (ADR 0046): a hold that cannot is given
                // up, and its release keeps the witness as a tail.
                if self.peer_held() {
                    let (deadline, stopping) = match cause {
                        DropCause::Stop { flush: false, .. } => {
                            self.drop_hold(Dropped::AppDeleted);
                            return StepOutcome::Ready;
                        }
                        DropCause::Stop { deadline, .. } => (deadline, true),
                        _ => (Some(self.upload_deadline().await), false),
                    };
                    match self.flush_to_barrier(deadline).await {
                        Some(Barrier::Flushed) => {}
                        Some(Barrier::GaveUp(reason)) => {
                            self.drop_hold(reason);
                            return StepOutcome::GaveUp;
                        }
                        None if stopping => {
                            self.give_up_at_stop();
                            return StepOutcome::GaveUp;
                        }
                        None => return StepOutcome::Keep,
                    }
                }
                if let DropCause::Stop { deadline, flush } = cause {
                    // A snapshot uploading sends no request it has not
                    // started, and the one under way ends first.
                    self.cancel_periodic_upload();
                    if !self.settle_flight(deadline).await && flush {
                        self.give_up_at_stop();
                        return StepOutcome::GaveUp;
                    }
                    // `Ready` means the local flight settled, not that the
                    // bucket is quiet: an upload whose one attempt
                    // (`put_once`) timed out ended as `Failed`, but its
                    // request may still land later. For a restore that is
                    // harmless: it is a copy at the head of segments
                    // already acknowledged, so a restore finds the same
                    // database with or without it, and collection follows
                    // only an upload that ended `Created` or `Existed`. It
                    // is not harmless after a delete: landing after the
                    // erase, it would put the erased database back in the
                    // bucket. A delete therefore owes a second erase,
                    // queued by its release for once such a request can no
                    // longer land (`ClusterConfig::late_landing`).
                    return StepOutcome::Ready;
                }
                if let Some(finish) = self.idle_snapshot(false).await {
                    finish.await;
                }
                // Bounded by the upload's one attempt.
                self.settle_flight(None).await;
                return StepOutcome::Ready;
            }
            let (deadline, stopping) = match cause {
                // An app deleted: its holds end as they are, counted.
                DropCause::Stop { flush: false, .. } => {
                    self.drop_hold(Dropped::AppDeleted);
                    return StepOutcome::Ready;
                }
                DropCause::Stop { deadline, .. } => (deadline, true),
                // A hibernation or an eviction: one upload budget.
                _ => (Some(self.upload_deadline().await), false),
            };
            match self.flush_to_barrier(deadline).await {
                Some(Barrier::Flushed) => {
                    // Copied while batched capture still holds the head,
                    // uploaded while the capture ends.
                    let finish = if idle {
                        self.idle_snapshot(true).await
                    } else {
                        None
                    };
                    self.end_capture_at_barrier().await;
                    if let Some(finish) = finish {
                        finish.await;
                    }
                    self.stepped = true;
                    StepOutcome::Ready
                }
                Some(Barrier::GaveUp(reason)) => {
                    self.drop_hold(reason);
                    StepOutcome::GaveUp
                }
                None if stopping => {
                    self.give_up_at_stop();
                    StepOutcome::GaveUp
                }
                None => StepOutcome::Keep,
            }
        })
    }

    /// The idle snapshot of a hold that hibernates at its barrier (ADR 0042,
    /// section 2): in a cluster with idle compaction on, a hold under which
    /// a guest event ran, that may still act and wrote the head, with no
    /// snapshot at the head, enough written since the last one and no
    /// periodic snapshot waiting out a failure
    /// ([`Replica::start_idle_snapshot`]), while the node has one of its
    /// [`IDLE_SNAPSHOTS_AT_ONCE`] free (`busy` otherwise). An upload a
    /// step cut short left ends first.
    ///
    /// The database is copied here, in the step (`batched`: as of its
    /// captured position, which at a `Flushed` barrier is the acknowledged
    /// head); its encoding and upload run in a task of their own, recorded
    /// as a flight. Returns what the step then waits for: that upload's
    /// end, its outcome taken into the replica, and once it is created (or
    /// found there) ADR 0012's collection below it under this same hold,
    /// within one upload budget, honouring the retention window. Without
    /// that collection an actor that writes a little at each wake would
    /// never be collected: the idle snapshot restarts the count a periodic
    /// snapshot, and its collection, waits for. `None` if none started.
    ///
    /// [`Replica::start_idle_snapshot`]: crate::replica::Replica::start_idle_snapshot
    /// [`IDLE_SNAPSHOTS_AT_ONCE`]: crate::replica::IDLE_SNAPSHOTS_AT_ONCE
    pub(super) async fn idle_snapshot(&mut self, batched: bool) -> Option<BoxFuture<'static, ()>> {
        use crate::replica::{Asked, IdleSkip, PeriodicOutcome};
        let cluster = self.cluster.clone()?;
        // The older history that `state seal` or `state rotate-key` left goes also where
        // idle actors keep theirs.
        let resealing = cluster.resealing_begun();
        if !cluster.idle_compaction && resealing.is_none() {
            return None;
        }
        let generation = self.hold_generation()?;
        if self.event_hold != Some(generation) {
            return None;
        }
        let hold = self.held.as_ref()?;
        if !hold.is_valid() {
            return None;
        }
        let slot = hold.replica()?.clone();
        self.settle_flight(None).await;
        // The checks that need nothing of the database first: most
        // hibernations want none.
        let possible = slot.lock().await.idle_snapshot_possible();
        if let Err(skip) = possible {
            if let (IdleSkip::NotWriter, Some(goal)) = (&skip, resealing) {
                return self.collect_resealed_at_rest(goal).await;
            }
            self.no_idle_snapshot(&skip);
            return None;
        }
        let bytes = match self.db_at().run(|db| db.captured_bytes()).await {
            Ok(Some(Some(bytes))) => bytes,
            _ => return None,
        };
        if bytes > crate::replica::IDLE_SNAPSHOT_MAX_BYTES {
            self.no_idle_snapshot(&IdleSkip::TooLarge);
            return None;
        }
        let wanted = slot.lock().await.idle_snapshot_wanted(bytes, Asked::AtRest);
        // Asked for only if the actor's old history needs it (ADR 0051, section 7).
        let owed = match (&wanted, resealing) {
            (Ok(()) | Err(IdleSkip::BelowThreshold), Some(goal)) => {
                self.owes_a_snapshot(goal).await
            }
            _ => false,
        };
        match wanted {
            Ok(()) if cluster.idle_compaction || owed => {}
            Err(IdleSkip::BelowThreshold) if owed => {}
            Ok(()) => return None,
            Err(skip) => {
                self.no_idle_snapshot(&skip);
                return None;
            }
        }
        let Ok(permit) = Arc::clone(&cluster.idle_snapshot_slots).try_acquire_owned() else {
            crate::metrics::idle_snapshot("busy");
            return None;
        };
        let asked = if owed { Asked::Owed } else { Asked::AtRest };
        let job = self
            .start_head_snapshot(&slot, batched, asked, None)
            .await?;
        let (position, collector) = (job.position(), job.collector());
        let upload = tokio::spawn(async move {
            let _permit = permit;
            job.run().await
        });
        let (address, retention) = (self.address.clone(), cluster.history_retention);
        Some(Box::pin(async move {
            let outcome = upload.await.unwrap_or(PeriodicOutcome::Failed);
            let budget = {
                let mut replica = slot.lock().await;
                replica.settle_periodic();
                replica.upload_budget()
            };
            if matches!(outcome, PeriodicOutcome::Created | PeriodicOutcome::Existed) {
                let request = CollectRequest {
                    collector,
                    snapshot: position,
                    retention,
                    erase: None,
                };
                let collected =
                    tokio::time::timeout(budget, run_collection(&address, &request)).await;
                if collected.is_err() {
                    tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "collection after an idle snapshot cut at its budget; the next pass collects");
                }
            }
        }))
    }

    /// Copies the database at the acknowledged head and starts its snapshot there
    /// ([`Replica::start_idle_snapshot`]), the caller being where
    /// [`Self::idle_snapshot`] is. `None`: not started, logged, and the actor given up
    /// if it may not go on.
    ///
    /// [`Replica::start_idle_snapshot`]: crate::replica::Replica::start_idle_snapshot
    pub(super) async fn start_head_snapshot(
        &mut self,
        slot: &SharedReplica,
        batched: bool,
        asked: crate::replica::Asked,
        copy: Option<crate::replica::CopyRoom>,
    ) -> Option<crate::replica::PeriodicSnapshot> {
        use crate::replica::IdleSkip;
        let copied = self
            .db_at()
            .run(move |db| {
                if batched {
                    db.snapshot_at_captured()
                } else {
                    db.snapshot()
                }
            })
            .await;
        let all = match copied {
            Ok(Some(Ok(all))) => all,
            // Commits not shipped: as `replicate` treats them, replication
            // stops and the actor is given up.
            Ok(Some(Err(wasmkeep_storage::wal::CaptureError::Pending(_)))) => {
                let reason = "changes appeared during an idle snapshot";
                slot.lock().await.fail(reason);
                self.abandon(reason);
                return None;
            }
            other => {
                let error = match other {
                    Ok(Some(Err(e))) => e.to_string(),
                    Err(e) => e,
                    _ => "no database".to_owned(),
                };
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %error, "an idle snapshot could not be copied");
                return None;
            }
        };
        let mut replica = slot.lock().await;
        match replica.start_idle_snapshot(all, asked, copy).await {
            Ok(job) => Some(job),
            Err(IdleSkip::Refused(reason)) => {
                crate::metrics::idle_snapshot("refused");
                drop(replica);
                self.abandon(&format!("idle snapshot refused: {reason}"));
                None
            }
            Err(skip) => {
                drop(replica);
                self.no_idle_snapshot(&skip);
                None
            }
        }
    }

    fn no_idle_snapshot(&self, skip: &crate::replica::IdleSkip) {
        tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), ?skip, "no idle snapshot");
    }

    /// Whether the actor's database holds commits after its last boundary,
    /// read where it is now; `None` if it cannot tell (the connection is
    /// with database work cut short, or was lost under a batched hold, or
    /// the read failed, or the upload task is reading the capture). Asked
    /// where a hold ends, on a thread of the runtime with the lease alive:
    /// it never waits for the task's read of the disk.
    pub(super) fn unmarked_commits(&self) -> Option<bool> {
        match (self.live.as_ref(), self.db.as_ref()) {
            (Some(live), _) => live
                .store
                .data()
                .db
                .as_deref()
                .and_then(|db| db.try_has_unmarked_commits()?.ok()),
            (None, Some(db)) => db.try_has_unmarked_commits()?.ok(),
            // Closed under a live capture token: lost, not clean (#812).
            (None, None) if self.database_lost() => None,
            (None, None) => Some(false),
        }
    }

    /// The actor's replication, while this node holds it restored.
    pub(super) fn replica(&self) -> Option<&SharedReplica> {
        self.held.as_ref()?.replica()
    }

    /// Ends the hold, if any, now ([`Held::drop_now`]). A failure under a lease that is
    /// gone is counted as what ended the lease: an upload under way is given up with it,
    /// and that is often seen first.
    pub(super) fn drop_hold(&mut self, reason: Dropped) {
        let lapsed = self.held.as_ref().is_some_and(|hold| !hold.is_valid());
        let reason = if reason == Dropped::Failure && lapsed {
            self.invalid_hold_reason()
        } else {
            reason
        };
        if let Some(hold) = self.held.take() {
            self.cancel_periodic_upload();
            hold.drop_now(reason);
        }
    }

    /// Why a hold that may no longer act ended (ADR 0034, section 6):
    /// `LostLease` once another writer replaced this node's lease (a fence,
    /// a twin, a deletion: the node stops), `Lapse` when it only ran out.
    pub(super) fn invalid_hold_reason(&self) -> Dropped {
        self.lost_lease_or(Dropped::Lapse)
    }

    /// `LostLease` once another writer replaced this node's lease, else
    /// `reason`: the stop that follows a lost lease counts what it gives up
    /// as lost, not as the stop's.
    pub(super) fn lost_lease_or(&self, reason: Dropped) -> Dropped {
        if self.cluster.as_ref().is_some_and(|c| c.identity_taken()) {
            Dropped::LostLease
        } else {
            reason
        }
    }

    /// The hold ends without its barrier: a periodic snapshot it left
    /// uploading sends no request it has not started, and the next hold's
    /// resets still wait for it (ADR 0034, section 7).
    pub(super) fn cancel_periodic_upload(&self) {
        if let Some(cluster) = &self.cluster {
            cluster.periodic_flights.cancel(&self.address);
        }
    }

    /// Ends the hold, if any, at its barrier, the lease released in the
    /// background ([`Held::release`]).
    pub(super) fn release_hold(&mut self) {
        if let Some(hold) = self.held.take() {
            let barrier = hold.barrier();
            hold.release(barrier);
        }
    }

    /// A request event: runs it if this node owns the actor, otherwise hands
    /// the request back with the owner's id.
    pub(super) async fn owned_request<B>(
        &mut self,
        req: Request<B>,
        response_tx: oneshot::Sender<Outcome<B>>,
        chain: Chain,
        outside: bool,
        apart: bool,
    ) -> Option<super::routing::Ended>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        let mut trace = crate::traces::event(&req);
        if trace.recording() {
            trace.attribute("tenant", self.address.tenant().to_owned());
            trace.attribute("app", self.app_name.to_string());
            if let Some(cluster) = &self.cluster {
                trace.attribute("node", cluster.node_id.clone());
            }
            trace.attribute("class", self.address.class().to_owned());
            trace.attribute("actor", self.address.name().to_owned());
            trace.attribute("kind", if outside { "request" } else { "call" });
            trace.attribute("woken", self.live.is_none());
            trace.attribute(
                "mailbox_wait_seconds",
                self.timing
                    .mailbox_wait_nanos
                    .load(std::sync::atomic::Ordering::Relaxed) as f64
                    / 1e9,
            );
            trace.attribute("outcome", "not_run");
        }
        trace
            .run(async {
                if self.abandoned(&response_tx) {
                    return None;
                }
                if let Some(refused) = too_late(&req) {
                    let _ = response_tx.send(Outcome::Refused(refused));
                    return None;
                }
                if let Some(refused) = self.job_version_refusal(&req) {
                    let _ = response_tx.send(Outcome::Refused(refused));
                    return None;
                }
                let admission = self.admit(outside).await;
                if let Some(refused) = self.job_admission(&req) {
                    let _ = response_tx.send(Outcome::Refused(refused));
                    return None;
                }
                match admission {
                    Ok(Admitted::Yes) => {}
                    Ok(Admitted::Missing) => {
                        let _ = response_tx.send(Outcome::Missing);
                        return None;
                    }
                    Ok(Admitted::Unconfigured(name)) => {
                        let _ = response_tx.send(Outcome::Refused(NotNow::new(
                            crate::metrics::Unavailable::Unconfigured,
                            format!("{name} is not set"),
                        )));
                        return None;
                    }
                    Ok(Admitted::Forbidden) => {
                        let _ = response_tx.send(Outcome::Forbidden);
                        return None;
                    }
                    Ok(Admitted::Unavailable(why)) => {
                        let _ = response_tx.send(Outcome::Refused(NotNow::new(
                            crate::metrics::Unavailable::Existence,
                            why,
                        )));
                        return None;
                    }
                    Err(e) => {
                        let _ = response_tx.send(Outcome::Failed(e));
                        return None;
                    }
                }
                // `apart`: a wake-up of this node's own, of an actor nobody holds
                // (ADR 0041, amendment of 2026-11-22); any other is acquired here.
                let ownership = self.ensure_owner_with(None, apart).await;
                if let Some(refused) = self.job_admission(&req) {
                    let _ = response_tx.send(Outcome::Refused(refused));
                    return None;
                }
                match ownership {
                    // Asked again after the wait for ownership (a takeover's restore
                    // can be long): whoever sent it may have gone meanwhile.
                    Ok(()) if self.abandoned(&response_tx) => return None,
                    // Boxed: the engine's asynchronous support (WASI 0.3) makes
                    // the guest call's future larger than clippy's bound.
                    Ok(()) => return Box::pin(self.request(req, response_tx, chain)).await,
                    Err(OwnershipError::NotOwner { owner, .. }) => {
                        let _ = response_tx.send(Outcome::NotOwner(owner, req));
                    }
                    // Sent to the peer like to an owner: it claims (or, if the
                    // request was already forwarded, answers 503).
                    Err(OwnershipError::Elsewhere { peer }) => {
                        let _ = response_tx.send(Outcome::Elsewhere(peer, req));
                    }
                    // Not now (the bucket did not answer, say): temporary, like a
                    // refusal (503 with Retry-After), not the actor's error (review
                    // finding D4). Logged where it is answered, rate-limited (#663).
                    Err(OwnershipError::Unavailable(e)) => {
                        let _ = response_tx.send(Outcome::Refused(NotNow::new(
                            crate::metrics::Unavailable::Ownership,
                            e,
                        )));
                    }
                    // A fault a retry will not fix: the actor's error (500).
                    Err(OwnershipError::Broken(e)) => {
                        let _ = response_tx.send(Outcome::Failed(e));
                    }
                    Err(OwnershipError::Refused(why)) => {
                        let _ = response_tx.send(Outcome::Refused(NotNow::new(
                            crate::metrics::Unavailable::Refused,
                            why,
                        )));
                    }
                }
                // Every other way answers.
                None
            })
            .await
    }

    /// Starts an event: takes the class (with its sequence, rules and
    /// values) as the service has it now, then decides with *that* class's
    /// rules whether an `outside` event may reach the actor (ADR 0010, ADR
    /// 0013). The event runs on that class: nothing later takes another.
    ///
    /// `Err` is the class no longer being served, or a failed existence
    /// check.
    pub(super) async fn admit(&mut self, outside: bool) -> Result<Admitted, String> {
        self.refresh_class().await?;
        // A required value missing (ADR 0016): refused, inside or out.
        if let Some(name) = self.class.missing_required(self.address.class()) {
            return Ok(Admitted::Unconfigured(name.to_owned()));
        }
        if !outside {
            return Ok(Admitted::Yes);
        }
        match self.rule() {
            crate::access::Access::Open => Ok(Admitted::Yes),
            crate::access::Access::Internal => Ok(Admitted::Forbidden),
            crate::access::Access::Existing => match self.exists().await {
                Ok(true) => Ok(Admitted::Yes),
                Ok(false) => Ok(Admitted::Missing),
                Err(e) => Ok(Admitted::Unavailable(format!("existence check: {e}"))),
            },
        }
    }

    /// Admission for an event of a socket the front handed over (ADR
    /// 0027): inside, so an `internal` class is not refused, but, as for
    /// every socket event, it never creates the actor: under any class but
    /// `open` the actor must exist (one deleted under the socket stays
    /// deleted, its close events included).
    pub(super) async fn admit_socket_event(&mut self) -> Result<Admitted, String> {
        match self.admit(false).await? {
            Admitted::Yes => {}
            other => return Ok(other),
        }
        if self.rule() == crate::access::Access::Open {
            return Ok(Admitted::Yes);
        }
        match self.exists().await {
            Ok(true) => Ok(Admitted::Yes),
            Ok(false) => Ok(Admitted::Missing),
            Err(e) => Ok(Admitted::Unavailable(format!("existence check: {e}"))),
        }
    }

    /// This actor's mode under the rules of the class the event took.
    pub(super) fn rule(&self) -> crate::access::Access {
        self.class
            .rules
            .for_actor(self.address.class(), self.address.name())
    }

    /// Whether the actor exists, checked without creating anything: no
    /// database opened, no lease taken. It does if it is in memory, has a
    /// database on this node, or (in a cluster) anything in the bucket.
    pub(super) async fn exists(&mut self) -> Result<bool, String> {
        if self.live.is_some()
            || self.db.is_some()
            || self.held.as_ref().is_some_and(Held::is_valid)
        {
            return Ok(true);
        }
        let path = self
            .storage
            .db_path(self.address.class(), self.address.name());
        let local = tokio::task::spawn_blocking(move || path.exists())
            .await
            .map_err(|e| e.to_string())?;
        if local {
            return Ok(true);
        }
        match &self.cluster {
            Some(cluster) => crate::replica::exists_in_bucket(cluster, &self.address)
                .await
                .map_err(|e| e.to_string()),
            None => Ok(false),
        }
    }

    /// Makes sure this node holds the actor's lease before an event runs.
    /// Without a cluster every actor is local. A lost or expired lease drops
    /// the instance (it may be stale: another node may have run events since)
    /// and is acquired again.
    pub(super) async fn ensure_owner(&mut self) -> Result<(), OwnershipError> {
        self.ensure_owner_with(None, false).await
    }

    /// The node that holds `companion` now: this one from memory, another
    /// from its record (one read, bounded). Read only while this node
    /// drains an actor kept apart (ADR 0041, amendment of 2026-11-22).
    pub(super) async fn companion_owner(
        companion: Option<ActorAddress>,
        cluster: &Cluster,
    ) -> Vec<String> {
        let Some(companion) = companion.filter(|_| cluster.placement_on()) else {
            return Vec::new();
        };
        if cluster.holds_for_events(&companion) {
            return vec![cluster.node_id.clone()];
        }
        use wasmkeep_cluster::node_lease::Route;
        match tokio::time::timeout(COMPANION_READ, cluster.route(&companion)).await {
            Ok(Ok(Route::Owner(owner))) => vec![owner],
            _ => Vec::new(),
        }
    }

    /// [`Self::ensure_owner`]; with `listed` (an idle expiry, ADR 0028), the
    /// acquisition takes the record only if it names nobody and is still
    /// the version the listing showed, and a hold already here or a learned
    /// owner is never taken as one (the caller refuses those first).
    ///
    /// `apart`: a wake-up of this node's own (an unforwarded request, a
    /// call from an actor or the front here, an alarm nobody handed here)
    /// whose route read answered that nobody holds the actor. An actor kept
    /// apart from a companion this node holds (ADR 0041, amendment of
    /// 2026-11-22) is then not acquired here while a peer can take it:
    /// `Elsewhere`, as a drain of this one actor, and the peer acquires the
    /// event it is sent (it never sends it on). A big room's edge (ADR 0040,
    /// amendment of 2026-11-22) goes the same way to the rendezvous choice
    /// over the live nodes when that is not this node. `false` for everything
    /// else: an event another node sent, a handed alarm, a take, an
    /// upgrade, the operator passes.
    pub(super) async fn ensure_owner_with(
        &mut self,
        listed: Option<(&str, u64)>,
        apart: bool,
    ) -> Result<(), OwnershipError> {
        let blocked = self
            .secrets_blocked
            .load(std::sync::atomic::Ordering::Acquire);
        let Some(cluster) = self.cluster.clone() else {
            // One node: nobody to hand to; refuse rather than run with an
            // older set (ADR 0016).
            if blocked {
                return Err(OwnershipError::Refused(
                    "this node cannot open the app's secrets".into(),
                ));
            }
            return Ok(());
        };
        if listed.is_none() {
            self.give_up_stopped_hold().await;
        }
        if listed.is_none() && self.held.as_ref().is_some_and(Held::is_valid) {
            // Held, but this node cannot open the app's current secrets:
            // never run the actor with an older set. The drain hands it
            // over; until then its events are refused (ADR 0016).
            if blocked {
                return Err(OwnershipError::Refused(
                    "this node cannot open the app's secrets".into(),
                ));
            }
            // The same for how its state is encrypted (ADR 0051).
            if let Some(why) = cluster.sealing().refusal() {
                return Err(OwnershipError::Refused(why));
            }
            // Every event and every job that takes the actor for a purpose
            // of its own comes here first, on a hold it finds as on one it
            // acquires: found on a judgement's, it is activity all the same.
            if let Some(h) = self.held.as_ref() {
                h.lease().used();
            }
            return Ok(());
        }
        if listed.is_none()
            && let Some((owner, until)) = &self.owner_hint
            && now_ms() < *until
        {
            return Err(OwnershipError::NotOwner {
                owner: owner.clone(),
                until_ms: *until,
            });
        }
        Box::pin(self.acquire_owner(cluster, listed, apart, blocked)).await
    }

    async fn acquire_owner(
        &mut self,
        cluster: Arc<Cluster>,
        listed: Option<(&str, u64)>,
        apart: bool,
        blocked: bool,
    ) -> Result<(), OwnershipError> {
        self.acquired = false;
        let _timed = self.timing.work(super::timing::Work::Restore);
        // Whatever ran before may be stale now: close it all. The database
        // is rebuilt from the bucket unless it is already current.
        self.drop_hold(self.invalid_hold_reason());
        self.live = None;
        self.db = None;
        // A move under way (ADR 0017): as a drain of this one actor, with the
        // move's target as the peer, until it ends or its deadline passes.
        if let Some(target) = self.moving_target() {
            return Err(OwnershipError::Elsewhere { peer: target });
        }
        // A draining node takes no lease it does not hold in memory: not a
        // free one, and not its own one either (ADR 0014). Checked after
        // the close above, so a lapsed hold is released, not kept renewing.
        // With no eligible peer it claims as usual: draining never makes an
        // actor unreachable.
        // An actor kept apart from a companion goes to a peer that does
        // not hold it, if there is one (ADR 0041, amendment of 2026-11-22).
        // A stopping node does the same from its signal on (issue #484):
        // what it acquired now it would release at its stop.
        let takes = cluster.takes_actors();
        let avoid = if takes {
            Vec::new()
        } else {
            Self::companion_owner(companion_of(&self.class, &self.address), &cluster).await
        };
        if !takes && let Some(peer) = cluster.chosen_peer_apart(&self.address, &avoid) {
            // Parked here (ADR 0024): released now, so the peer can take it
            // instead of finding it held by this node until the drain's
            // next pass.
            if cluster.is_parked(&self.address) {
                cluster.release_parked(&self.address, "drain").await;
            }
            return Err(OwnershipError::Elsewhere { peer });
        }
        // Kept apart from a companion this node holds (ADR 0041, amendment
        // of 2026-11-22): a wake-up of this node's own goes to a peer, as
        // a drain sends it. No peer (one node alive, every peer draining
        // or suspected): acquired here, as without the rule.
        // Off with placement (`--no-placement`). Not for an actor parked
        // here (ADR 0024): its record names this node.
        if apart && listed.is_none() && cluster.placement_on() && !cluster.is_parked(&self.address)
        {
            let here = companion_of(&self.class, &self.address)
                .is_some_and(|c| cluster.holds_for_events(&c));
            if here {
                match cluster.apart_peer(&self.address, true) {
                    Some(peer) => {
                        crate::metrics::placement_apart(&self.app_labels, "sent");
                        tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %peer, "wake-up sent apart from its companion");
                        return Err(OwnershipError::Elsewhere { peer });
                    }
                    None => crate::metrics::placement_apart(&self.app_labels, "alone"),
                }
            } else if self.class.spread {
                // A big room's edge (ADR 0040, amendment of 2026-11-22):
                // woken on the rendezvous choice over the live nodes, this
                // one included, so a room's edges spread whichever node
                // wakes them (the pusher's, by its calls). Sent there as a
                // drain sends it; the peer acquires and never sends it on.
                // Here when this node is the choice or no peer can take it.
                match cluster.spread_peer(&self.address) {
                    Some(peer) => {
                        crate::metrics::placement_spread(&self.app_labels, "sent");
                        tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %peer, "wake-up spread to its node");
                        return Err(OwnershipError::Elsewhere { peer });
                    }
                    None => crate::metrics::placement_spread(&self.app_labels, "here"),
                }
            }
        }
        // A drain claims when no peer can take the actor; a node that
        // cannot open the secrets refuses instead (ADR 0016).
        if blocked {
            return Err(OwnershipError::Refused(
                "this node cannot open the app's secrets".into(),
            ));
        }
        let peer_held = self.uses_witness(&cluster);
        match LeaseHold::acquire_for(&cluster, &self.address, listed, peer_held).await {
            Ok(hold) => {
                self.owner_hint = None;
                self.acquired = true;
                let (view, generation) = (hold.view(), hold.generation().unwrap_or(0));
                // Its level (ADR 0046) is fixed now, for the tenure.
                let level = self.peer_level_for(&cluster, &view);
                // The hold takes the class's mode now, and keeps it until
                // a `Flushed` barrier (ADR 0034, section 1).
                self.held = Some(Held::new(hold, self.class.writes));
                let path = self
                    .storage
                    .db_path(self.address.class(), self.address.name());
                // A call cut short may still be closing the old connection
                // on a blocking thread; never replace the file under it.
                let deadline = std::time::Instant::now() + self.limits.wall;
                while self.storage.is_open(&path) {
                    if std::time::Instant::now() > deadline {
                        self.release_hold();
                        return Err(OwnershipError::Unavailable(
                            "the actor's previous database connection is still open".into(),
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                // Its directory durable before a restore puts a file in it.
                let prepared = {
                    let (storage, a) = (self.storage.clone(), self.address.clone());
                    tokio::task::spawn_blocking(move || storage.prepare_dir(a.class(), a.name()))
                        .await
                };
                if !matches!(prepared, Ok(Ok(()))) {
                    self.release_hold();
                    return Err(OwnershipError::Unavailable(format!(
                        "the actor's directory could not be made durable: {prepared:?}"
                    )));
                }
                match Replica::restore(
                    &cluster,
                    &self.address,
                    view,
                    generation,
                    path,
                    self.storage.config().max_db_bytes,
                )
                .await
                {
                    Ok(mut replica) => {
                        // A tenure that names no witness, on a node that
                        // may name one later (ADR 0046): its backlog starts
                        // with the level off. Never an idle expiry's hold,
                        // which runs no event and ends at once.
                        let tended =
                            level.is_none() && listed.is_none() && self.uses_witness(&cluster);
                        let peer_held = level.is_some_and(|l| replica.start_peer_held(l))
                            || (tended && replica.start_tended(cluster.witness_calls()));
                        if !peer_held {
                            // A record that names a witness this tenure does
                            // not acknowledge on: nothing of it goes there.
                            replica.bucket_acknowledged(None);
                        }
                        if let Some(hold) = self.held.as_mut() {
                            // Counted while the hold runs a `peer-held`
                            // class's mode: at the level or strict.
                            let mark = replica.tenure_mark(
                                &self.app_labels,
                                hold.writes() == crate::apps::Writes::PeerHeld,
                            );
                            hold.count_tenure(mark);
                            hold.restored(Arc::new(tokio::sync::Mutex::new(replica)), peer_held);
                        }
                        Ok(())
                    }
                    Err(e) => {
                        crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "restore failed");
                        self.release_hold(); // another node may try
                        // The bucket not answering is temporary; a history
                        // that cannot be restored, or local file trouble,
                        // is not.
                        Err(match e {
                            // The hold lapsed before its verified head was
                            // recorded (ADR 0035, section 2): retryable.
                            crate::replica::ReplicaError::Bucket(_)
                            | crate::replica::ReplicaError::Late
                            | crate::replica::ReplicaError::Visibility(_)
                            | crate::replica::ReplicaError::Witness(_) => {
                                OwnershipError::Unavailable(e.to_string())
                            }
                            crate::replica::ReplicaError::Keys(why) => OwnershipError::Refused(why),
                            _ => OwnershipError::Broken(e.to_string()),
                        })
                    }
                }
            }
            Err(e) => {
                // The holder changes only when its lease runs out or is
                // released, so skip the bucket for a while. Forwarding to a stale owner is still
                // safe: that node acquires (or refuses) for itself.
                // At most a second, though: the holder may release early
                // (hibernation) and another node take over.
                if let OwnershipError::NotOwner { owner, until_ms } = &e {
                    let until = (*until_ms).min(now_ms().saturating_add(HINT_MS));
                    self.owner_hint = Some((owner.clone(), until));
                    // Another node's actor now: its periodic snapshots
                    // are that node's to schedule.
                    cluster.snapshot_waits.forget(&self.address);
                }
                Err(e)
            }
        }
    }

    /// Whether this actor's class acknowledges on a witness (ADR 0046): a
    /// class the version marks `peer-held`, on a node that announces
    /// `witness`. Its acquisitions then name a witness while the gate of
    /// `wasmkeep-owner 3` is open; every other class is as before.
    fn uses_witness(&self, cluster: &Cluster) -> bool {
        self.class.writes == crate::apps::Writes::PeerHeld && cluster.witness_enabled()
    }

    /// The level a tenure just acquired acknowledges at (ADR 0046): on the
    /// witness its record names, for a class that uses the level; `None`
    /// for a strict tenure. A hold that carries a tail names none (rule 4).
    /// A unit test may name one in the hold alone, with its own calls.
    fn peer_level_for(
        &self,
        cluster: &Arc<Cluster>,
        view: &crate::cluster::LeaseView,
    ) -> Option<crate::replica::PeerLevel> {
        #[cfg(test)]
        if let Some(level) = self.peer_level.clone()
            && self.class.writes == crate::apps::Writes::PeerHeld
            && view.name_witness(level.witness)
        {
            return Some(level);
        }
        if !self.uses_witness(cluster) {
            return None;
        }
        let witness = view.peers().filter(|p| p.tail.is_none())?.witness?;
        Some(crate::replica::PeerLevel {
            witness,
            calls: cluster.witness_calls(),
        })
    }

    /// Whether this node's hold acknowledges on a witness (ADR 0046).
    pub(super) fn peer_held(&self) -> bool {
        self.held.as_ref().is_some_and(Held::peer_held)
    }

    /// Whether a request's sender has gone while it waited in this actor's
    /// queue (a client's connection closed, or an actor's call timed out):
    /// it is not run, since nobody would get its answer and nothing it
    /// would write was acknowledged. One that has started runs to its end.
    /// A client's departure shows only once its request was received
    /// whole (no body, or one that arrived in the first read): hyper does
    /// not watch the connection while a body streams.
    fn abandoned<T>(&self, response_tx: &oneshot::Sender<T>) -> bool {
        if !response_tx.is_closed() {
            return false;
        }
        crate::metrics::inc(&crate::metrics::METRICS.requests_abandoned);
        tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), "a request's sender left before it ran; not run");
        true
    }

    /// Why no event of this hold starts any more, if a clean stop's time is
    /// over: the stop would cut it at once, and the caller be told that it may
    /// have run. An event in the line for room can get it in that very moment.
    /// Only where a stop ends events (ADR 0034, section 10): a strict hold's
    /// run on.
    fn stopped(&self) -> Option<NotNow> {
        let held = self.held.as_ref()?;
        let over = held.writes().shares_uploads()
            && self
                .stop_deadline()
                .is_some_and(|at| at <= tokio::time::Instant::now());
        over.then(|| NotNow::new(crate::metrics::Unavailable::Stopping, "the node stops"))
    }

    pub(super) async fn request<B>(
        &mut self,
        req: Request<B>,
        response_tx: oneshot::Sender<Outcome<B>>,
        chain: Chain,
    ) -> Option<super::routing::Ended>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        let mut req = req;
        crate::traces::inject_current(&mut req);
        self.chain = chain;
        // Again, as `abandoned` was just now: the acquisition can be long.
        let late = self.job_admission(&req).or_else(|| too_late(&req));
        if let Some(refused) = late.or_else(|| self.stopped()) {
            let _ = response_tx.send(Outcome::Refused(refused));
            return None;
        }
        if let Err(e) = self.ensure_ready().await {
            if let Some(refused) = self.job_admission(&req) {
                let _ = response_tx.send(Outcome::Refused(refused));
                return None;
            }
            // A newer deploy or an interrupted activation is temporary:
            // retry (503), rather than reporting an actor error.
            let outcome = if std::mem::take(&mut self.behind_deploy) {
                Outcome::Refused(NotNow::new(crate::metrics::Unavailable::Deploy, e))
            } else if let Some(left) = self.waiting.take() {
                Outcome::Refused(NotNow::restored(left))
            } else if self.activation_interrupted {
                Outcome::Refused(NotNow::new(crate::metrics::Unavailable::Activation, e))
            } else {
                Outcome::Failed(e)
            };
            // A start function or `on-init` ran, and what it says of its
            // failure can come from rows: under a gated hold that waits as
            // an answer does (ADR 0067, section 2), and is never "not run".
            // What the host says itself, of a start that failed before
            // guest code ran, goes at once.
            match self.guest_ran.take() {
                Some(ran) => Box::pin(self.start_told(ran, outcome, response_tx)).await,
                None => {
                    let _ = response_tx.send(outcome);
                }
            }
            return None;
        }
        // Under a gated hold what the event answers needs room first (ADR
        // 0067, amendment of 2027-01-01): the event waits for it here,
        // before it starts and before its time does.
        let mut response_tx = response_tx;
        let room = match self.held.as_ref().and_then(Held::gate) {
            Some(gate) => match self.place_at_gate(&gate, "start", &mut response_tx).await {
                Ok(place) => Some(super::gated::answer::AnswerRoom::new(gate, place)),
                Err(why) => {
                    Box::pin(self.not_placed(why, response_tx)).await;
                    return None;
                }
            },
            None => None,
        };
        self.install_call_context().await;
        self.stamp_incarnation(&mut req);
        // And last, just before the guest: so can an activation be.
        let late = self.job_admission(&req).or_else(|| too_late(&req));
        let late = late.or_else(|| self.stopped());
        if late.is_some() || self.abandoned(&response_tx) {
            // `ensure_ready` may have run `on-init`: finished like any
            // event, so that its writes are replicated. Boxed: rarely taken.
            Box::pin(self.finish_event(false)).await;
            if let Some(refused) = late {
                let _ = response_tx.send(Outcome::Refused(refused));
            }
            return None;
        }
        // Under a gated hold what the event answers goes through the gate
        // (ADR 0067, section 2): a task of its own carries it to the
        // caller, piece by piece, and is told how the event ended if it
        // answered nothing.
        let (response_tx, carried) = match &room {
            Some(room) => {
                let carried = super::gated::carry(room.clone(), self.left(), response_tx);
                (carried.answer, Some(carried.ended))
            }
            None => (response_tx, None),
        };
        // Its side of the room ends here, however the event does.
        let room = room.map(super::gated::answer::EventRoom);
        let admission = self.job_guard(&req);
        let Some(live) = self.live.as_mut() else {
            let _ = response_tx.send(Outcome::Failed("actor not ready".into()));
            return None;
        };
        if let Some(batched) = live.store.data_mut().batched.as_mut() {
            batched.room = room.as_ref().map(|room| room.0.clone());
        }
        live.start_event("request", self.limits.wall);
        let ends = live.ends;
        let waits = live.waits();
        let proxy = match &live.proxy {
            super::wasi3::Handler::P2(proxy) => proxy,
            super::wasi3::Handler::P3(_) => {
                // Boxed: its future is large and rarely taken.
                return Box::pin(self.request_wasi3(req, response_tx)).await;
            }
        };
        #[cfg(feature = "test-hooks")]
        let panic_after_guest = self
            .service
            .get()
            .and_then(std::sync::Weak::upgrade)
            .is_some_and(|inner| {
                inner
                    .panic_next_request
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
            });

        // Whether the answer was handed over (served, or failed with why):
        // otherwise its sender is dropped with the event, and the caller
        // learns why from what this returns (#814).
        let mut answered = false;
        // Goes before the instance does, however the event ends.
        let (run, answers) = crate::http::ending::Run::begins();
        let outcome = async {
            // `limit` may first wait for a batched replica's mutex. The
            // selected version must still hold when it polls the guest.
            if let Some(refused) = admission.and_then(|check| check.refusal()) {
                let _ = response_tx.send(Outcome::Refused(refused));
                answered = true;
                return Ok(());
            }
            let req = live
                .store
                .data_mut()
                .http()
                .new_incoming_request(Scheme::Http, crate::http::CappedBody::of(req))?;
            let (out_tx, out_rx) = oneshot::channel();
            let out = live.store.data_mut().response_outparam(out_tx)?;
            let words = room.as_ref().map(|room| room.0.clone());
            let forward = async move {
                // `false`: nothing to hand over. The sender goes, and the caller
                // is told how the event ended: it may have written.
                let mut result = match out_rx.await {
                    #[cfg(feature = "test-hooks")]
                    Ok(Ok(_)) if panic_after_guest => request_panic_for_tests(),
                    Ok(Ok(response)) => Outcome::Served(answers.answer(response)),
                    Ok(Err(code)) => Outcome::Failed(format!("guest error code: {code:?}")),
                    Err(_) => return false,
                };
                if let (Some(room), Outcome::Failed(text)) = (&words, &mut result) {
                    super::gated::answer::cut_words(text);
                    // Without room its carrier waits for it.
                    room.words(text.len());
                }
                let _ = response_tx.send(result);
                true
            };
            let handle = proxy
                .wasi_http_incoming_handler()
                .call_handle(&mut live.store, req, out);
            let mut handle = std::pin::pin!(handle);
            let mut forward = std::pin::pin!(forward);
            tokio::select! {
                // Response set: hand it over, then let the guest finish
                // (it may still be streaming the body).
                handed = &mut forward => {
                    answered = handed;
                    handle.await
                }
                // The guest returned or trapped first. A response it set is
                // already queued and is delivered by one more poll; if it set
                // none, the outparam lives in the store and would never
                // resolve, so stop waiting (the caller gets a 500 now).
                handled = &mut handle => {
                    answered = tokio::time::timeout(Duration::ZERO, forward).await.unwrap_or(false);
                    handled
                }
            }
        };
        let limited = limit(ends, waits, self.held.as_ref(), outcome).await;
        let (result, mut ended) = match limited {
            Ok(Ok(())) => (Ok(()), (!answered).then_some(Ended::NoResponse)),
            Ok(Err(e)) => {
                log_table_full(&self.app_name, &self.address, "fetch", &e);
                // The caller gets the trap, in one line: the guest's
                // backtrace is in this node's log (below).
                let trap = Ended::trapped(&e);
                let e = format!("{e:#}");
                (Err(e), (!answered).then_some(trap))
            }
            Err(cut) => (
                Err(format!("event {cut}")),
                (!answered).then_some(Ended::Cut(cut)),
            ),
        };
        match &result {
            Ok(()) => run.ended_well(),
            Err(e) => {
                drop(run);
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %crate::logging::text(e), "guest trapped; instance discarded");
            }
        }
        // What the event had of its room and its answer does not need goes
        // back before anything is waited for (rule 5). The host's words for
        // an event that answered nothing take the place.
        if let (Some(room), Some(ended)) = (&room, &mut ended) {
            ended.cut_words();
            room.0.ended_without(ended.words().len());
        }
        drop(room);
        self.finish_event(result.is_err()).await;
        // The host's answer for an event that ran and set none is held as
        // the guest's would be, behind the event's own writes.
        if let Some(carried) = carried {
            let _ = carried.send(ended);
            return None;
        }
        ended
    }

    /// Tells the caller of a start that failed once guest code ran, under a
    /// gated hold: what was said of it waits at the gate as an answer does.
    /// The actor waits here for the room of its words, so that no more than
    /// one such text of an actor is ever without.
    async fn start_told<B: Send + 'static>(
        &mut self,
        ran: GuestRan,
        mut outcome: Outcome<B>,
        mut to: oneshot::Sender<Outcome<B>>,
    ) {
        let GuestRan { gate, mut ended } = ran;
        if let Some(ended) = &mut ended {
            ended.cut_words();
        }
        if let Outcome::Failed(text) = &mut outcome {
            super::gated::answer::cut_words(text);
        }
        let place = match self.place_at_gate(&gate, "words", &mut to).await {
            Ok(place) => place,
            Err(super::uploads::NoPlace::CallerLeft) => return,
            // The hold ended meanwhile: not known to be saved, and never
            // "not run" (G7).
            Err(why) => {
                crate::metrics::gated_answer_unknown(match &why {
                    super::uploads::NoPlace::Shut(why) => why.reason,
                    _ => "hold_ended",
                });
                let _ = to.send(Outcome::Unknown);
                return;
            }
        };
        let room = super::gated::answer::AnswerRoom::new(gate, place);
        let carried = super::gated::carry(room.clone(), self.left(), to);
        let room = super::gated::answer::EventRoom(room);
        if let Some(ended) = ended {
            room.0.ended_without(ended.words().len());
            drop(carried.answer);
            let _ = carried.ended.send(Some(ended));
        } else {
            if let Outcome::Failed(text) = &outcome {
                room.0.ended_without(text.len());
            }
            let _ = carried.answer.send(outcome);
        }
    }

    /// An event that got no place in the gates does not start. Finished as
    /// one that is late is: the start before it may have run `on-init`.
    async fn not_placed<B>(
        &mut self,
        why: super::uploads::NoPlace,
        to: oneshot::Sender<Outcome<B>>,
    ) {
        self.finish_event(false).await;
        let (reason, why) = match why {
            super::uploads::NoPlace::CallerLeft => {
                self.abandoned(&to);
                return;
            }
            super::uploads::NoPlace::Shut(why) => {
                (crate::metrics::Unavailable::Ownership, why.to_string())
            }
            super::uploads::NoPlace::Stopped(why) => (crate::metrics::Unavailable::Stopping, why),
        };
        let _ = to.send(Outcome::Refused(NotNow::new(reason, why)));
    }

    /// Switches to the current version of this actor's class if it was
    /// replaced: the instance is dropped (the database is kept) and the next
    /// lines of `ensure_ready` instantiate the new component.
    /// Takes the class (and its deploy sequence) as the service has it now.
    /// New code drops the instance, so the next one runs it; the same code
    /// under a newer sequence keeps the instance (its sequence is recorded
    /// before the event runs). A class no longer served refuses the event.
    pub(super) async fn refresh_class(&mut self) -> Result<(), String> {
        let Some(inner) = self.service.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(());
        };
        let current = read(&inner.classes).get(self.address.class()).cloned();
        let Some(current) = current else {
            self.drop_instance().await;
            return Err(format!("{CLASS_GONE}: {}", self.address.class()));
        };
        if !Arc::ptr_eq(&current, &self.class) {
            // New code, or new values (a guest may have cached one, or
            // derived state from it): a new instance. The database is kept,
            // and `on-init` reruns only for new code (it is keyed on it).
            let same = current.version == self.class.version && current.env == self.class.env;
            if !same {
                self.drop_instance().await;
            }
            self.class = current;
        }
        // A deploy that changed the class's mode reaches a resident hold
        // at a `Flushed` barrier, never at each use (ADR 0034, section 1):
        // `prepare` switches it before the next event (`switch_writes`).
        Ok(())
    }

    /// Gives the instance what `actors.call` needs for the current event,
    /// which starts now: its calls give up while the margin of its wall
    /// remains, before the wall cuts the event.
    pub(super) async fn install_call_context(&mut self) {
        let wall = self.limits.wall;
        let ctx = CallContext {
            service: self.service.get().cloned(),
            me: self.address.clone(),
            incarnation: self.incarnation(),
            hold: self
                .held
                .as_ref()
                .filter(|_| self.cluster.is_some())
                .map(|h| crate::cluster::CallerHold(h.lease().view())),
            chain: Arc::clone(&self.chain),
            deadline: tokio::time::Instant::now() + (wall - super::call_margin(wall)),
        };
        let (stop, batched) = self.batched_event().await;
        // A write of a file needs this node to hold the actor (ADR 0030,
        // section 3); alone, it always does.
        let gate = match (&self.cluster, &self.held) {
            (None, _) => crate::blobs::host::Gate::Free,
            (Some(_), Some(held)) => crate::blobs::host::Gate::Held(held.lease().view()),
            (Some(_), None) => crate::blobs::host::Gate::Unheld,
        };
        if let Some(live) = self.live.as_mut() {
            let host = live.store.data_mut();
            host.call = Some(ctx);
            host.replica_stop = stop.clone();
            host.egress.replica_stop = stop;
            host.batched = batched;
            host.blob.new_event(gate);
        }
    }

    /// What guest code that starts now runs under, if the hold shares
    /// uploads: the flag of a replication that stopped, and the hold's
    /// flush deadline, completion and gate. For an event, and for the
    /// start functions of an instance (ADR 0067): they are guest code
    /// too, and can read what an earlier event of the hold committed.
    async fn batched_event(
        &mut self,
    ) -> (
        Option<tokio::sync::watch::Receiver<Option<crate::replica::Stop>>>,
        Option<BatchedEvent>,
    ) {
        let wall = self.limits.wall;
        // The gate follows the hold's mode at every event, including a
        // redeploy which reused this instance. Never carry a batched gate
        // into a strict event or miss it when the hold switches to batched.
        let stop = if self
            .held
            .as_ref()
            .is_some_and(|h| h.writes().shares_uploads())
        {
            match self.replica() {
                Some(replica) => {
                    let replica = replica.lock().await;
                    // ADR 0067, G8: what the hold restored may be told once
                    // no earlier hold can change it. It is settled, or the
                    // activation wrote the hold's record again before any
                    // guest code ran (ADR 0068, section 3). Until then the
                    // gate stays shut to it.
                    if !replica.unanchored().1
                        && let Some(gate) = self.held.as_ref().and_then(Held::gate)
                    {
                        gate.base_settled();
                    }
                    Some(replica.failure_flag())
                }
                None => None,
            }
        } else {
            None
        };
        // A batched flush waits until the wall less one second at most
        // (ADR 0034, section 4).
        crate::traces::attribute("write_batched", stop.is_some());
        // Guest code starts with no transaction open: one that an event
        // left open was rolled back at its end.
        if let Some(gate) = self.held.as_ref().and_then(Held::gate) {
            gate.transaction(false);
        }
        let batched = stop.is_some().then(|| BatchedEvent {
            flush_until: tokio::time::Instant::now() + wall.saturating_sub(Duration::from_secs(1)),
            completion: self.completion(),
            gate: self.held.as_ref().and_then(Held::gate),
            answer_set: false,
            room: None,
        });
        (stop, batched)
    }

    /// In a cluster, makes sure the database is being captured, and uploads
    /// the first snapshot if the bucket had nothing for this actor.
    pub(super) async fn start_replication(&mut self, db: ResidentDb) -> Result<ResidentDb, String> {
        let Some(slot) = self.replica().cloned() else {
            return Ok(db);
        };
        let needs_snapshot = slot.lock().await.needs_snapshot();
        let mut db = db;
        // A new actor's incarnation is in its first snapshot: in the bucket
        // before any code runs that could write a file, at no request more.
        if needs_snapshot && let Err(e) = begin_incarnation(&mut db) {
            self.db = Some(db);
            return Err(e);
        }
        // The first snapshot may carry an alarm set before this node joined
        // a cluster: the index must list it before the bucket holds it.
        let db = if needs_snapshot {
            match self.index_first_alarm(db).await {
                Ok(db) => db,
                Err(e) => {
                    self.abandon(&format!("before the first snapshot: {e}"));
                    self.activation_interrupted = true;
                    return Err(format!("replication: {e}"));
                }
            }
        } else {
            db
        };
        // A database kept from an instance dropped under a batched hold
        // still captures in batched mode.
        // A failure keeps the connection (back in `self.db`): closed here,
        // under a batched hold that lives on, it would take the commits
        // not captured yet with it (#812).
        let work = super::host::Unrun::new(db);
        let ran = tokio::task::spawn_blocking(move || {
            let mut db = work.run();
            let read = (|| {
                if db.captured_checksum().is_none() {
                    db.start_capture()
                        .map_err(|e| format!("start capture: {e}"))?;
                }
                if needs_snapshot {
                    return Ok(Some(db.snapshot().map_err(|e| format!("snapshot: {e}"))?));
                }
                Ok(None)
            })();
            (db, read)
        })
        .await;
        let (db, snapshot) = match ran {
            Ok((db, Ok(snapshot))) => (db, snapshot),
            Ok((db, Err(e))) => {
                self.db = Some(db);
                return Err(e);
            }
            // The work panicked or never ran: its database is gone.
            Err(e) => {
                let reason = format!("database worker failed: {e}");
                self.abandon(&reason);
                return Err(reason);
            }
        };
        if let Some(all) = snapshot {
            let shipped = slot
                .lock()
                .await
                .ship_snapshot(&all, crate::replica::SnapshotKind::First)
                .await;
            if let Err(e) = shipped {
                self.abandon(&format!("first snapshot: {e}"));
                self.activation_interrupted = true;
                return Err(format!("replication: {e}"));
            }
        }
        Ok(db)
    }

    /// After an event: uploads what it committed (and a periodic snapshot).
    /// If replication failed, here or during the event, the actor stops: the
    /// lease is released and the next event restores from the bucket.
    pub(super) async fn replicate(&mut self) {
        let Some(slot) = self.replica().cloned() else {
            return;
        };
        // A batched hold uploads off the actor's path (ADR 0034, section
        // 2), and asks for no periodic snapshot outside a barrier (section
        // 7, slice S11): its restores replay every segment until then.
        if let Some(slot) = self.batched_replica() {
            self.replicate_batched(slot).await;
            return;
        }
        let snapshots = self.snapshots();
        let Some(live) = self.live.as_mut() else {
            return;
        };
        let mut replica = slot.lock().await;
        replica.settle_periodic();
        // An upload of the backlog that failed since (ADR 0046) gives the
        // actor up here, as a failed inline upload does.
        replica.settle_peer();
        if replica.failed().is_none() {
            // On failure the replica records why; handled below.
            let shipped = live.store.data_mut().ship_committed(&mut replica).await;
            if let Err(e) = shipped {
                replica.fail(format!("capture: {e:#}"));
            }
        }
        // With a backlog, the event's own segment is still on its way to the
        // bucket: the snapshot is sent off the mailbox, once it is there (ADR
        // 0046, amendment of 2026-12-24).
        let aside = replica.has_backlog() && self.cluster.is_some();
        let due = replica.failed().is_none()
            && replica.snapshot_due()
            // Of one that takes minutes, a strict hold would wait for the end.
            && !replica.snapshot_uploading()
            && (aside || replica.backlog_empty());
        // Its room before the copy. Without any it stays due; or, with nothing on
        // its way, it is taken here as a strict hold's is, or a database larger
        // than the room there ever is would have none.
        let copy = if due && aside {
            let bytes = with_db(&mut live.store, |db| db.captured_bytes()).await;
            let bytes = bytes.ok().flatten().unwrap_or(u64::MAX);
            crate::replica::COPIES.take(bytes)
        } else {
            None
        };
        let aside = copy.is_some();
        if due && (aside || replica.backlog_empty()) {
            match with_db(&mut live.store, |db| db.snapshot()).await {
                Ok(Ok(all)) if aside => match replica.start_periodic_snapshot(all, copy).await {
                    Ok(job) => snapshots.upload(job),
                    Err(e) => {
                        crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "a periodic snapshot could not start");
                    }
                },
                Ok(Ok(all)) => match replica
                    .ship_snapshot(&all, crate::replica::SnapshotKind::Periodic)
                    .await
                {
                    // Created and acknowledged: collect what it makes
                    // unnecessary (ADR 0012), in the background.
                    Ok(true) => {
                        if let Some(cluster) = &self.cluster {
                            spawn_collection(
                                self.address.clone(),
                                Arc::clone(&self.collecting),
                                CollectRequest {
                                    collector: replica.collector(),
                                    snapshot: replica.head(),
                                    retention: cluster.history_retention,
                                    erase: None,
                                },
                            );
                        }
                    }
                    Ok(false) => {}
                    Err(e) => {
                        crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "periodic snapshot failed");
                    }
                },
                Ok(Err(wasmkeep_storage::wal::CaptureError::Pending(_))) => {
                    replica.fail("changes appeared during a snapshot");
                }
                other => {
                    crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), ?other, "periodic snapshot failed")
                }
            }
        }
        if let Some(reason) = replica.failed().map(str::to_owned) {
            drop(replica);
            self.abandon(&reason);
        }
    }

    /// After `delete-self` in a cluster: records the empty database in the
    /// bucket's history, so no node restores the deleted data.
    ///
    /// `files_removed`: whether the local database files were removed. If
    /// not, reopening them would give the old data back, so the empty
    /// database is made in a scratch directory instead; the stale local
    /// file no longer matches what the bucket and its sidecar name, so the
    /// next restore sets it aside rather than using it.
    ///
    /// `operator_delete`: the operator delete marker the empty database
    /// carries (ADR 0028). An error means the delete is not recorded: the
    /// actor was given up, and its data is still the bucket's.
    pub(super) async fn replicate_delete(
        &mut self,
        files_removed: bool,
        operator_delete: Option<String>,
        operator_restore: Option<String>,
        erase_now: bool,
        incarnations: (String, String),
    ) -> Result<(), String> {
        let Some(slot) = self.replica().cloned() else {
            return Ok(());
        };
        let (old_incarnation, new_incarnation) = incarnations;
        // Deleted once more, its files as they are ([`Self::delete_again`]).
        let same_files = old_incarnation == new_incarnation;
        let new_for_reset = new_incarnation.clone();
        let replacement = {
            let replica = slot.lock().await;
            format!(
                "delete {} {} {}",
                replica.head().txid.saturating_add(1),
                crate::alarm::now_ms_i64(),
                replica.generation()
            )
        };
        let storage = self.storage.clone();
        let a = self.address.clone();
        let residency = self.residency.clone();
        let opened = tokio::task::spawn_blocking(move || {
            if !files_removed {
                return empty_database_snapshot(
                    &storage,
                    &a,
                    operator_delete.as_deref(),
                    operator_restore.as_deref(),
                    &replacement,
                    &new_for_reset,
                )
                .map(|all| (None, all));
            }
            let mut db = residency.retain(
                storage
                    .open(a.class(), a.name())
                    .map_err(|e| format!("{e:#}"))?,
            );
            mark_deleted(
                &mut db,
                operator_delete.as_deref(),
                operator_restore.as_deref(),
                &replacement,
                &new_for_reset,
            )?;
            db.start_capture().map_err(|e| e.to_string())?;
            let all = db.snapshot().map_err(|e| e.to_string())?;
            Ok::<_, String>((Some(db), all))
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r);
        let mut refused = None;
        let result = match opened {
            Ok((db, all)) => {
                self.db = db;
                // The sweep record first (ADR 0030, section 5): in the
                // bucket before any byte of the reset, or no delete.
                let recorded = match self.blobs() {
                    _ if same_files => Ok(()),
                    Some(blobs) if blobs.on_a_bucket() => blobs
                        .write_record(
                            self.address.class(),
                            self.address.name(),
                            &old_incarnation,
                            wasmkeep_cluster::blob_sweep::State::Pending,
                        )
                        .await
                        .map_err(|e| format!("writing the sweep record: {e}")),
                    // Files are off on this bucket: none to sweep.
                    Some(_) => Ok(()),
                    // No service to write the record with: no delete.
                    None => Err("no service to write the sweep record with".to_owned()),
                };
                let mut replica = slot.lock().await;
                let empty = all.clone();
                let shipped = match recorded {
                    Ok(()) => replica.ship_reset(all).await.map_err(|e| e.to_string()),
                    Err(e) => Err(e),
                };
                match shipped {
                    Ok(()) => {
                        // A delete's reset under this hold: its release
                        // writes the entry, never clears one (ADR 0054,
                        // amendment 16). Written again later, the actor is
                        // noted again by its next activation.
                        self.forget_woke_ended();
                        // Acknowledged under a valid hold: the delete is
                        // done, and the old namespace is swept.
                        if !same_files
                            && self.held.as_ref().is_some_and(Held::is_valid)
                            && let Some(blobs) = self.blobs()
                        {
                            crate::blobs::sweep::sweep_after_delete(
                                blobs,
                                self.address.class().to_owned(),
                                self.address.name().to_owned(),
                                old_incarnation.clone(),
                            );
                        }
                        // A snapshot of the empty database at the reset,
                        // then everything before it goes, whatever the
                        // retention window: erasing the data is the point
                        // of the delete (ADR 0012).
                        match replica
                            .ship_snapshot(&empty, crate::replica::SnapshotKind::AfterDelete)
                            .await
                        {
                            Ok(true) => {
                                let head = replica.head();
                                self.owe_second_erase(head);
                                // ADR 0054, section 3: this hold's release,
                                // if nothing is acknowledged after the
                                // reset, writes the actor's ended entry.
                                self.note_ended_shape_at(head);
                                let request = CollectRequest {
                                    collector: replica.collector(),
                                    snapshot: head,
                                    retention: Duration::ZERO,
                                    erase: self
                                        .cluster
                                        .as_ref()
                                        .map(|c| Erase::of(c, &self.address, head)),
                                };
                                if files_removed && !erase_now {
                                    spawn_collection(
                                        self.address.clone(),
                                        Arc::clone(&self.collecting),
                                        request,
                                    );
                                } else {
                                    // The actor is given up right after
                                    // (below), which would stop a pass in
                                    // the background: erase now, within
                                    // one upload budget (it holds the
                                    // mailbox); what it does not finish
                                    // is owed to the idle pass.
                                    let budget = replica.upload_budget();
                                    collect_or_owe(&self.address, &request, Some(budget)).await;
                                }
                            }
                            Ok(false) => {}
                            // Not a bucket's failure but a bug (ADR 0034,
                            // section 7): replication stopped, and the
                            // actor is given up below.
                            Err(crate::replica::ReplicaError::Refused(e)) => {
                                refused = Some(format!("snapshot after a delete refused: {e}"));
                            }
                            // The delete itself is recorded (the reset);
                            // only its history stays until the actor
                            // writes again.
                            Err(e) => {
                                crate::metrics::inc(
                                    &crate::metrics::METRICS.history_collect_failures,
                                );
                                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "snapshot after a delete failed; its history is not erased");
                            }
                        }
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        };
        // A deleted actor leaves no wait behind on this node; the replica
        // in memory keeps its own for as long as it lives.
        if let Some(cluster) = &self.cluster {
            cluster.snapshot_waits.forget(&self.address);
        }
        if let Err(e) = &result {
            self.abandon(&format!("recording the delete: {e}"));
        } else if let Some(reason) = refused {
            self.abandon(&reason);
        }
        result
    }

    /// After the snapshot at a delete's reset at `head`, before its erase:
    /// an upload given up on (an idle or periodic snapshot's one attempt,
    /// on this node or an earlier holder's) may land after the erase lists
    /// the history, and put the erased database back. A second erase is
    /// owed to the idle pass the delete's own release queues, due once
    /// such a request can no longer land (`ClusterConfig::late_landing`),
    /// whether the first one finishes or not (#472).
    fn owe_second_erase(&self, head: wasmkeep_cluster::replication::SegmentId) {
        if let Some(cluster) = &self.cluster {
            cluster
                .idle_passes
                .owe_erase(&cluster.owner_key(&self.address), head);
        }
    }

    /// After a `delete-self-durable` whose reset is in the bucket (ADR
    /// 0028): the snapshot of the empty database at it, then the erase,
    /// at once and bounded (the actor is given up right after).
    async fn after_durable_delete(&mut self, empty: wasmkeep_storage::wal::Changes) {
        // The reset is in the bucket: as after any delete, this hold's
        // release writes the entry, never clears one (ADR 0054, amendment
        // 16).
        self.forget_woke_ended();
        let Some(slot) = self.replica().cloned() else {
            return;
        };
        let mut replica = slot.lock().await;
        match replica
            .ship_snapshot(&empty, crate::replica::SnapshotKind::AfterDelete)
            .await
        {
            Ok(true) => {
                let head = replica.head();
                self.owe_second_erase(head);
                // ADR 0054, section 3: this hold's release, if nothing is
                // acknowledged after the reset, writes the actor's entry.
                self.note_ended_shape_at(head);
                let request = CollectRequest {
                    collector: replica.collector(),
                    snapshot: head,
                    retention: Duration::ZERO,
                    erase: self
                        .cluster
                        .as_ref()
                        .map(|c| Erase::of(c, &self.address, head)),
                };
                // Within one upload budget: it holds the mailbox. What it
                // does not finish is owed to the idle pass.
                let budget = replica.upload_budget();
                drop(replica);
                collect_or_owe(&self.address, &request, Some(budget)).await;
            }
            Ok(false) => {}
            // A bug, not the bucket (ADR 0034, section 7): already logged
            // by the replica; the actor is given up right after anyway.
            Err(crate::replica::ReplicaError::Refused(_)) => {}
            Err(e) => {
                crate::metrics::inc(&crate::metrics::METRICS.history_collect_failures);
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "snapshot after a delete failed; its history is not erased");
            }
        }
        if let Some(cluster) = &self.cluster {
            cluster.snapshot_waits.forget(&self.address);
        }
    }

    /// Removes the actor's local files, its database closed.
    pub(super) fn remove_files(
        &self,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send + 'static {
        let storage = self.storage.clone();
        let a = self.address.clone();
        async move {
            match tokio::task::spawn_blocking(move || storage.delete(a.class(), a.name())).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(format!("{e:#}")),
                Err(e) => Err(e.to_string()),
            }
        }
    }

    /// The end of every delete but the durable one's (ADR 0028, section
    /// 1): with the database closed, removes its files and records the
    /// empty database in the bucket, then the alarm entry `stale` the
    /// actor's state named. `operator_delete`: the marker the empty
    /// database carries. Called with the actor held.
    /// `erase_now`: erase the history before returning, for a caller that
    /// gives the actor up right after (a pass in the background would
    /// stop with the hold).
    pub(super) async fn delete_recorded(
        &mut self,
        stale: Option<Entry>,
        operator_delete: Option<String>,
        erase_now: bool,
    ) -> Result<(), String> {
        self.record_delete(stale, operator_delete, erase_now, false)
            .await
    }

    /// Records once more that the actor is deleted, as it is: for the pass that seals old
    /// history again ([ADR 0051], section 7). Whatever else a delete does, does not
    /// happen: it stays in the namespace of its files, which are not swept, since what a
    /// later life of it stored would be there. The history before goes at once.
    ///
    /// [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md
    pub(super) async fn delete_again(
        &mut self,
        stale: Option<Entry>,
        operator_delete: Option<String>,
    ) -> Result<(), String> {
        self.record_delete(stale, operator_delete, true, true).await
    }

    /// [`Self::delete_recorded`]; `same_files`: [`Self::delete_again`].
    async fn record_delete(
        &mut self,
        stale: Option<Entry>,
        operator_delete: Option<String>,
        erase_now: bool,
        same_files: bool,
    ) -> Result<(), String> {
        // A batched hold resets only at its acknowledged head (ADR 0034,
        // section 7): flushed first, with one upload budget; otherwise the
        // delete is not recorded, and the actor is given up.
        if self.batched_replica().is_some() {
            let deadline = self.upload_deadline().await;
            if self.flush_to_barrier(Some(deadline)).await != Some(Barrier::Flushed) {
                let reason = "the delete's flush did not reach its barrier";
                self.abandon(reason);
                return Err(reason.into());
            }
            self.end_capture_at_barrier().await;
        }
        let operator_restore = self
            .restore_meta(OPERATOR_RESTORE_KEY)
            .await
            .unwrap_or_default();
        // The incarnation this delete ends, and the next one (ADR 0030,
        // section 2): never defaulted from a value that cannot be read.
        let read = self.restore_meta(BLOB_INCARNATION_KEY).await;
        let incarnations = read
            .map_err(|e| format!("reading the blob incarnation: {e}"))
            .and_then(|v| wasmkeep_cluster::blob_sweep::incarnation_of(v.as_deref()))
            .and_then(|old| {
                let new = if same_files {
                    old.clone()
                } else {
                    crate::blobs::random_id().map_err(|e| format!("{e:?}"))?
                };
                Ok((old, new))
            });
        let (old_incarnation, new_incarnation) = match incarnations {
            Ok(both) => both,
            // As wherever else it fails: what waits for the reset ends with the hold.
            Err(e) => {
                self.abandon(&format!("before recording the delete: {e}"));
                return Err(e);
            }
        };
        self.end_incarnation();
        if let Some(mut live) = self.live.take() {
            let _ = live.store.data_mut().drain_db().await;
        }
        self.db = None; // close before removing the files
        let removal_error = self.remove_files().await.err();
        let files_removed = removal_error.is_none();
        if let Some(e) = &removal_error
            && self.replica().is_some()
        {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "deleting the actor database failed; the bucket records it empty anyway");
        }
        let recorded = self
            .replicate_delete(
                files_removed,
                operator_delete,
                operator_restore,
                erase_now,
                (old_incarnation, new_incarnation),
            )
            .await;
        // ADR 0067: the reset is in the bucket, behind the flush above.
        // The answers of a gated hold that waited for it may go, before
        // anything below lets the hold go.
        if recorded.is_ok()
            && let Some(gate) = self.held.as_ref().and_then(Held::gate)
        {
            gate.reset_recorded();
        }
        // A node without a bucket: the database names its incarnation, and
        // the next one draws another; the old files go now.
        if files_removed
            && self.replica().is_none()
            && let Some(blobs) = self.blobs()
        {
            blobs
                .remove_local(self.address.class(), self.address.name(), None)
                .await;
        }
        // No bucket records the reset: the files that stay are the actor's
        // only state, and its next event opens them (some of them may be
        // gone: the WAL is removed before the database). The delete is not
        // done (ADR 0028, section 1).
        if let Some(e) = removal_error.filter(|_| self.replica().is_none()) {
            crate::traces::error!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "deleting the actor database failed; its files stay on this node, and the delete is not done");
            self.live = None;
            self.db = None;
            self.release_hold();
            return Err(format!("removing the actor's files: {e}"));
        }
        // Only once the delete is in the bucket: until then the state there may have
        // the alarm, and only this entry lists it.
        if recorded.is_ok() {
            self.retire_ended_alarm_entry(stale).await;
        }
        if !files_removed {
            // The old files are still here: give the actor up, so its
            // next event restores from the bucket, which sets them
            // aside (their sidecar no longer matches) instead of
            // serving them.
            self.live = None;
            self.db = None;
            // Flushed: the reset is the acknowledged head (ADR 0034,
            // section 7), or recording it failed and the hold is gone.
            self.release_hold();
        }
        recorded
    }

    /// ADR 0054, section 3: the release of this hold, if nothing is
    /// acknowledged after the delete's reset at `head`, writes the actor's
    /// ended entry.
    pub(super) fn note_ended_shape_at(&self, head: wasmkeep_cluster::replication::SegmentId) {
        if let (Some(cluster), Some(generation)) = (&self.cluster, self.hold_generation()) {
            cluster.note_ended_shape(
                &cluster.owner_key(&self.address),
                generation,
                wasmkeep_cluster::recorded_head::Position::Known {
                    generation: head.generation,
                    txid: head.txid,
                    checksum: 0,
                },
            );
        }
    }

    /// A delete's reset shipped under this hold: whatever its restore
    /// found, its release clears no entry (ADR 0054, amendment 16).
    fn forget_woke_ended(&self) {
        if let Some(cluster) = &self.cluster {
            cluster.forget_woke_ended(&cluster.owner_key(&self.address));
        }
    }

    /// ADR 0054, section 3, amendment 16: a hold whose restore found the
    /// actor deleted (at the reset or its fence) is noted, so
    /// that its release, if it wrote, clears the entries an earlier release
    /// left in the ended index; otherwise idle expiry would skip the actor,
    /// written again, until the removal pass judged it.
    async fn note_woke_ended(&mut self, db: &mut ResidentDb) -> Result<(), String> {
        let (Some(cluster), Some(generation), Some(slot)) =
            (self.cluster.clone(), self.hold_generation(), self.replica())
        else {
            return Ok(());
        };
        let head = slot.lock().await.head();
        let replaced = db
            .meta("replaced")
            .map_err(|e| format!("reading the delete mark: {e}"))?;
        // Only a hint for clearing the index on a write. Removal itself
        // must also prove the parent link and the complete history.
        let Some(reset) = wasmkeep_cluster::expiry::delete_position(replaced.as_deref()) else {
            return Ok(());
        };
        if reset == head
            || (reset.txid.checked_add(1) == Some(head.txid)
                && reset.generation < head.generation
                // Only a hint: a read error means not noted.
                && db.only_delete_fence(head.generation).unwrap_or(false))
        {
            cluster.note_woke_ended(&cluster.owner_key(&self.address), generation);
        }
        Ok(())
    }

    /// The actor's blob incarnation, read from its database once per
    /// instance (after the restore), by `blob_sweep::start`: a database a
    /// delete reset without an incarnation (a node without `blobs`) draws a
    /// fresh one, written into it before any file call and uploaded with
    /// its next change, and never runs at `0`. On a node without a bucket
    /// the database is the only record of it, so one without any (a new
    /// actor, or the next one after a delete) draws one too, and the files
    /// of any other incarnation of the address go; a class that imports no
    /// `blobs` writes nothing (it cannot reach files).
    pub(super) async fn blob_incarnation(
        &mut self,
        db: &mut ResidentDb,
        blobs: Option<&crate::blobs::Blobs>,
    ) -> Result<String, String> {
        use wasmkeep_cluster::blob_sweep::{Start, start};
        let stored = db
            .meta(BLOB_INCARNATION_KEY)
            .map_err(|e| format!("reading the blob incarnation: {e}"))?;
        let replaced = db
            .meta("replaced")
            .map_err(|e| format!("reading the delete mark: {e}"))?;
        let local = blobs.is_some_and(|b| !b.on_a_bucket()) && self.cluster.is_none();
        let started = match start(stored.as_deref(), replaced.as_deref())? {
            Start::Use(i) if !(local && stored.is_none()) => Start::Use(i),
            Start::Use(i) if !self.class_imports_blobs() => {
                // On disk, a class without files: nothing to draw yet.
                return Ok(i);
            }
            _ => Start::Draw,
        };
        let incarnation = match started {
            Start::Use(i) => i,
            Start::Draw => {
                let fresh = crate::blobs::random_id().map_err(|e| format!("{e:?}"))?;
                db.set_meta(BLOB_INCARNATION_KEY, &fresh)
                    .map_err(|e| format!("writing the blob incarnation: {e}"))?;
                fresh
            }
        };
        if local && let Some(blobs) = blobs {
            blobs
                .remove_local(
                    self.address.class(),
                    self.address.name(),
                    Some(&incarnation),
                )
                .await;
        }
        Ok(incarnation)
    }

    /// Whether the actor's class imports `wasmkeep:actor/blobs`.
    fn class_imports_blobs(&self) -> bool {
        let engine = self.runtime.engine();
        self.class
            .pre
            .component()
            .component_type()
            .imports(engine)
            .any(|(name, _)| name.starts_with("wasmkeep:actor/blobs@"))
    }

    /// The app's files, if the service is still there.
    pub(super) fn blobs(&self) -> Option<Arc<crate::blobs::Blobs>> {
        self.service
            .get()
            .and_then(std::sync::Weak::upgrade)
            .map(|s| Arc::clone(&s.blobs))
    }

    /// Gives the actor up after a replication failure: everything local may
    /// be ahead of the bucket, so it is closed and rebuilt on the next event.
    pub(super) fn abandon(&mut self, reason: &str) {
        crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %reason, "replication failed; giving the actor up");
        // The hold first: a batched hold's capture token goes before the
        // database it guards closes (ADR 0034, section 2).
        self.drop_hold(Dropped::Failure);
        self.live = None;
        self.db = None;
    }

    /// The instance goes, its database stays for the next one: recovered
    /// first from database work a cancelled wait left running
    /// (`pending_db`; a step before the drop cut by an arriving job, say).
    /// Taken from the instance without it, the connection would close on
    /// its own once that work ended, its capture with it, under a batched
    /// hold that lives on: the next instance would open the file again and
    /// checkpoint the uncaptured commits into the main file, in no segment
    /// (#757). A database worker that failed gives the hold up, as `finish`
    /// does: `false` then (the database is gone with it), `true` otherwise.
    pub(super) async fn drop_instance(&mut self) -> bool {
        let Some(live) = self.live.as_mut() else {
            return true;
        };
        // Borrowed: a cancelled drain leaves the instance and its work as
        // they were.
        if let Err(e) = live.store.data_mut().drain_db().await {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "database worker failed");
            self.drop_hold(Dropped::Failure);
            self.live = None;
            self.db = None;
            return false;
        }
        if let Some(mut live) = self.live.take() {
            self.db = live.store.data_mut().db.take();
        }
        true
    }

    /// What the start functions of `store` ran of SQL ends here, whether they
    /// succeeded or not, as an event's does: a transaction they left open is
    /// rolled back, their turn goes to another, and what follows has a budget
    /// of its own. Before the host records anything: it would do so inside
    /// their transaction. A database worker that failed, or a database that
    /// cannot roll back, gives the hold up; `store` must then go too.
    async fn start_ended(&mut self, store: &mut wasmtime::Store<ActorHost>) -> Result<(), String> {
        let host = store.data_mut();
        let failed = match host.drain_db().await {
            Ok(()) => match host.db.as_mut().map(|db| db.end_start()) {
                None | Some(Ok(_)) => return Ok(()),
                Some(Err(e)) => format!("ending the SQL of a start: {e}"),
            },
            Err(e) => format!("database worker failed: {e:#}"),
        };
        crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %failed, "the database of a start is given up");
        self.drop_hold(Dropped::Failure);
        self.db = None;
        Err(failed)
    }

    /// A store `prepare` built and gives up on: its database goes back to
    /// `self.db`, recovered first from work a cut wait left running, so
    /// the connection never closes under a batched hold that lives on
    /// ([`Self::start_ended`]).
    pub(super) async fn keep_store_db(&mut self, mut store: wasmtime::Store<ActorHost>) {
        if self.start_ended(&mut store).await.is_ok() {
            self.db = store.data_mut().db.take();
        }
    }

    /// An instance whose start functions ran and that is not made: its
    /// database is kept, and under a gated hold the rest is done as at the
    /// end of an event, since what is told of it waits for that (ADR 0067):
    /// what is open is rolled back, a new alarm gets its entry in the index,
    /// and what was committed is marked.
    ///
    /// Not after a durable delete: the database that is open here is the deleted one.
    async fn start_failed(&mut self, store: wasmtime::Store<ActorHost>) {
        let deleted = store.data().deleted.is_some();
        self.keep_store_db(store).await;
        if deleted {
            self.db = None;
            if let Err(e) = self.remove_files().await {
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "deleting the actor database failed after a durable delete in a start that failed");
            }
            self.abandon("its start failed after it deleted the actor durably");
            return;
        }
        let gate = self.held.as_ref().and_then(Held::gate);
        if let (Some(gate), Some(slot), Some(db)) = (gate, self.batched_replica(), self.db.as_mut())
        {
            let at = match db.alarm() {
                Ok(at) => at,
                Err(e) => {
                    self.abandon(&format!("reading the alarm of a failed start: {e}"));
                    return;
                }
            };
            gate.not_deleting();
            self.publish_alarm(at, self.alarm_keep_window()).await;
            self.replicate_batched(slot).await;
        }
    }

    /// Guest code runs next: under a gated hold what is told of its failure
    /// goes through the gate that the hold has now.
    fn guest_runs(&mut self) {
        let gate = self.held.as_ref().and_then(Held::gate);
        self.guest_ran = gate.map(|gate| GuestRan { gate, ended: None });
    }

    /// The refusal of an actor that deploy `recorded` ran on, newer than its class here.
    fn behind(&mut self, recorded: u64) -> String {
        if let Some(inner) = self.service.get().and_then(std::sync::Weak::upgrade) {
            inner.deploy_wakeup.notify_one();
        }
        self.behind_deploy = true;
        let node = self.class.seq;
        if self.address.class() == wasmkeep_sdk::jobs::SCHEDULER_CLASS {
            let why = format!("The actor already ran deploy {recorded}. This node runs {node}");
            return wasmkeep_sdk::jobs::recovery(self.address.name(), &why);
        }
        format!("the actor already ran deploy {recorded}; this node runs {node} and is updating")
    }

    /// No old code on newer data (ADR 0008): an actor whose database a newer
    /// deploy already ran on is refused here until this node catches up;
    /// otherwise the actor records the deploy it now runs.
    pub(super) async fn check_deploy_seq(&mut self) -> Result<(), String> {
        if self.service.get().is_none_or(|s| s.strong_count() == 0) {
            return Ok(());
        }
        // The sequence the code was deployed under, not the node's: the two
        // may differ for an event that took its class just before a deploy
        // landed, and recording the node's would mark old code as new.
        let node = self.class.seq;
        let Some(live) = self.live.as_mut() else {
            return Ok(());
        };
        if node == 0 {
            live.store.data_mut().checked_seq = Some(0);
            return Ok(());
        }
        let recorded = with_db(&mut live.store, |db| db.meta(DEPLOY_SEQ_KEY))
            .await
            .map_err(|e| format!("{e:#}"))?
            .map_err(|e| e.to_string())?
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        if recorded > node {
            self.drop_instance().await;
            return Err(self.behind(recorded));
        }
        if recorded < node {
            let value = node.to_string();
            with_db(&mut live.store, move |db| {
                db.set_meta(DEPLOY_SEQ_KEY, &value)
            })
            .await
            .map_err(|e| format!("{e:#}"))?
            .map_err(|e| e.to_string())?;
        }
        live.store.data_mut().checked_seq = Some(node);
        Ok(())
    }

    /// Opens the database, instantiates the component and runs `on-init`
    /// when this component version has not been initialised yet.
    ///
    /// A host failure part way (an I/O error recording the deploy sequence
    /// or the `on-init` version, say) may come after commits: `on-init`'s
    /// writes, an alarm it set. The event is then finished like any other,
    /// so those are synced with the timer, indexed and replicated, not left
    /// only on this disk where a failover loses them; and the instance is
    /// dropped, so the next event redoes every step it may have missed.
    pub(super) async fn ensure_ready(&mut self) -> Result<(), String> {
        self.ensure_ready_as(super::alarm_delivery::Start::Event)
            .await
    }

    /// [`Self::ensure_ready`], to deliver an alarm: if it fails, the caller
    /// registers the retry.
    pub(super) async fn ensure_ready_for_alarm(&mut self) -> Result<(), String> {
        self.ensure_ready_as(super::alarm_delivery::Start::Alarm)
            .await
    }

    async fn ensure_ready_as(&mut self, start: super::alarm_delivery::Start) -> Result<(), String> {
        self.behind_deploy = false;
        self.activation_interrupted = false;
        self.waiting = None;
        self.starting = Some(start);
        self.guest_ran = None;
        let ready = match self.prepare().await {
            // `on-init`'s own outcome: its event is already finished.
            Ok(outcome) => outcome,
            Err(e) => {
                self.finish(false, true).await;
                self.drop_instance().await;
                Err(e)
            }
        };
        self.starting = None;
        if ready.is_ok() {
            self.guest_ran = None;
        }
        ready
    }

    /// `ensure_ready`'s steps. `Err` is a host failure before any event was
    /// finished; `Ok` carries `on-init`'s outcome, or `Ok(())` when it
    /// needed no run. Runs on the class the event took when it started
    /// (`admit`, or `refresh_class` for alarms): never a newer one, whose
    /// rules the event did not check.
    pub(super) async fn prepare(&mut self) -> Result<Result<(), String>, String> {
        let _timed = self
            .live
            .is_none()
            .then(|| self.timing.work(super::timing::Work::Restore));
        self.stepped = false;
        debug_assert!(
            self.held
                .as_ref()
                .is_none_or(|h| !h.lease().keeps_idle_since()),
            "an event runs on a hold that would release as idle since before it"
        );
        self.switch_writes().await?;
        if self.live.is_none() {
            Box::pin(self.instantiate()).await?;
        }
        // Before every event whose class's sequence this instance has not
        // recorded yet: a new instance, or the same code redeployed.
        if self
            .live
            .as_ref()
            .is_some_and(|l| l.store.data().checked_seq != Some(self.class.seq))
        {
            self.check_deploy_seq().await?;
        }
        if let Err(e) = self.ensure_batched_capture().await {
            self.abandon(&e);
            return Err(e);
        }
        self.begin_life_after_uncounted().await?;

        self.install_call_context().await;
        let live = self.live.as_mut().ok_or("actor not ready")?;
        // Known for this instance: on-init already ran (or was found done)
        // for this version. The database does not change under a live
        // instance except through the guest, which cannot touch host meta.
        if live.store.data().init_version.as_deref() == Some(self.class.version.as_str()) {
            return Ok(Ok(()));
        }
        Box::pin(self.initialize()).await
    }

    async fn instantiate(&mut self) -> Result<(), String> {
        // A batched hold whose database closed while its capture token
        // lived (it ends only at a barrier, before any close there):
        // the connection was lost under the hold, with commits that may
        // be in no segment. Never opened again under it (#812).
        self.refuse_lost_database()?;
        let mut db = match self.db.take() {
            Some(db) => db,
            None => {
                // A host panic can retire the old mailbox while its
                // blocking worker still owns this actor's connection.
                // A fresh reservation must not overlap that SQL work.
                let path = self
                    .storage
                    .db_path(self.address.class(), self.address.name());
                let deadline = tokio::time::Instant::now() + self.limits.wall;
                while self.storage.is_open(&path) {
                    if tokio::time::Instant::now() >= deadline {
                        return Err("the actor's previous database connection is still open".into());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let storage = self.storage.clone();
                let a = self.address.clone();
                let residency = self.residency.clone();
                tokio::task::spawn_blocking(move || {
                    storage
                        .open(a.class(), a.name())
                        .map(|db| residency.retain(db))
                })
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| format!("{e:#}"))?
            }
        };
        // The head as restored, before replication starts, decides
        // whether this hold woke a deleted actor.
        // Every exit below keeps the connection (back in `self.db`) or
        // gives the hold up: a batched hold's database never closes
        // under it with commits no segment holds (#812).
        if let Err(e) = self.note_woke_ended(&mut db).await {
            self.db = Some(db);
            return Err(e);
        }
        let mut starting = super::activating::Starting::new(self, db);
        let (db, blobs, incarnation) = match tenure::activate(&mut starting).await {
            // From here on what was restored is told (ADR 0068, section 3).
            Ok(activated) => starting
                .started(activated)
                .ok_or("the actor's database is not here")?,
            Err(tenure::NotActivated::Failed(e)) => return Err(e),
            Err(tenure::NotActivated::NotAnchored(why)) => {
                // Nothing ran: the event is not run, and another node may take the actor.
                let db = starting.not_started();
                self.drop_hold(Dropped::Failure);
                drop(db);
                self.activation_interrupted = true;
                if let Some(service) = self.service.get().and_then(std::sync::Weak::upgrade) {
                    service.mailboxes.hibernate(&self.address);
                }
                return Err(format!("activation not anchored: {why}; retry"));
            }
        };
        // The start functions of a hold that shares uploads run as its
        // events do: the database captures as the hold's does, and the
        // flush deadline, the completion and the gate of a gated hold
        // are in place before the instance is made. The hold can have
        // commits that are not uploaded then, when the instance before
        // this one trapped or a deploy replaced it. So `exec-durable`
        // and `flush` in a start function are the hold's flush (ADR
        // 0034, section 4): taken for a strict hold's, they found a
        // database that captures in batches, failed, and stopped the
        // hold's replication. And under a gated hold what a start
        // function sends waits for the bucket (ADR 0067), with what an
        // earlier event committed and what it wrote itself.
        let shared = self.batched_replica().is_some();
        let mut db = if shared {
            self.db = Some(db);
            if let Err(e) = self.ensure_batched_capture().await {
                self.abandon(&e);
                return Err(e);
            }
            self.db.take().ok_or("the actor's database is not here")?
        } else {
            db
        };
        // Before its start functions, which can write too; what runs is recorded once
        // they have ended ([`Self::check_deploy_seq`]).
        if self.class.seq != 0 {
            let recorded = db.meta(DEPLOY_SEQ_KEY).map_err(|e| e.to_string());
            let recorded = recorded.map(|v| v.and_then(|v| v.parse::<u64>().ok()));
            let refused = match recorded {
                Ok(Some(recorded)) if recorded > self.class.seq => Some(self.behind(recorded)),
                Ok(_) => None,
                Err(e) => Some(e),
            };
            if let Some(refused) = refused {
                self.db = Some(db);
                return Err(refused);
            }
        }
        let mut host = ActorHost::new(
            db,
            Arc::clone(&self.sockets),
            crate::egress::EgressHooks::new(Arc::clone(&self.egress)).with_usage(&self.usage),
        );
        host.sql_queue = self.sql_queue.clone();
        host.replica = self.replica().cloned();
        host.sql_threads = self.sql_threads.clone();
        host.deleter = Some((self.storage.clone(), self.address.clone()));
        host.wasi = self.guest_log.wasi(
            crate::logging::named(&self.app_name).to_string(),
            crate::logging::actor(&self.address).to_string(),
        );
        host.env = Arc::clone(&self.class.env);
        if shared {
            let (stop, batched) = self.batched_event().await;
            host.replica_stop = stop.clone();
            host.egress.replica_stop = stop;
            host.batched = batched;
        }
        // Its own namespace, at its incarnation (ADR 0030, slice B4);
        // writes wait for the event's hold.
        host.blob = crate::blobs::host::Caller::new(
            blobs,
            crate::blobs::Namespace::actor(self.address.class(), self.address.name(), &incarnation),
            crate::blobs::host::Gate::Unheld,
        );
        host.alarm_index = self
            .cluster
            .as_ref()
            .map(|c| (Arc::clone(c), self.address.clone()));
        let (mut store, meter) = self.runtime.new_counted_async_store(
            host,
            self.limits.cpu,
            Arc::clone(&self.usage.actor_ns),
        );
        let started = std::time::Instant::now();
        self.guest_runs();
        let ends = super::host::Ends::after(self.limits.wall);
        store.data_mut().begins(ends);
        let waits = super::host::Waits::new(&meter, store.data());
        // Instantiation executes guest start functions, which can wait on
        // host I/O just like an event. Keep both the wall and ownership
        // guard active until all those functions return.
        let instance = match limit(
            ends,
            waits,
            self.held.as_ref(),
            self.class.pre.instantiate_async(&mut store),
        )
        .await
        {
            Ok(Ok(i)) => {
                crate::metrics::METRICS
                    .instantiate_seconds
                    .observe(started.elapsed());
                i
            }
            Ok(Err(e)) => {
                log_table_full(&self.app_name, &self.address, "instantiate", &e);
                if let Some(ran) = &mut self.guest_ran {
                    ran.ended = Some(Ended::trapped(&e));
                }
                self.start_failed(store).await;
                return Err(format!("instantiate: {e:#}"));
            }
            Err(cut) => {
                // Cancelling instantiation does not stop its blocking SQL
                // worker. Keep ownership until it can no longer commit.
                if let Err(e) = store.data_mut().drain_db().await {
                    crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "activation database worker failed");
                }
                // End the capture/hold before the unfinished store closes.
                // Start functions may have written, so give up rather than
                // treating an incomplete activation as a flushed event.
                self.drop_hold(match cut {
                    Cut::Lease => self.invalid_hold_reason(),
                    Cut::Stop => self.lost_lease_or(Dropped::Stop),
                    Cut::Wall(_) | Cut::Replica => Dropped::Failure,
                });
                self.activation_interrupted = true;
                if let Some(ran) = &mut self.guest_ran {
                    ran.ended = Some(Ended::Cut(cut));
                }
                if let Some(service) = self.service.get().and_then(std::sync::Weak::upgrade) {
                    service.mailboxes.hibernate(&self.address);
                }
                return Err(format!("activation {cut}; retry"));
            }
        };
        let core = match ActorCore::new(&mut store, &instance) {
            Ok(core) => core,
            Err(e) => {
                self.start_failed(store).await;
                return Err(format!("{e:#}"));
            }
        };
        let wasi3 = super::wasi3::targets(self.runtime.engine(), self.class.pre.component());
        let proxy = match super::wasi3::Handler::new(&mut store, &instance, wasi3) {
            Ok(proxy) => proxy,
            Err(e) => {
                self.start_failed(store).await;
                return Err(format!("{e:#}"));
            }
        };
        self.start_ended(&mut store).await?;
        self.live = Some(Live {
            ends,
            timing: Arc::clone(&self.timing),
            store,
            meter,
            core,
            proxy,
            event: None,
        });
        self.guest_ran = None;
        crate::metrics::inc(&crate::metrics::METRICS.activations);
        Ok(())
    }

    async fn initialize(&mut self) -> Result<Result<(), String>, String> {
        let live = self.live.as_mut().ok_or("actor not ready")?;
        let current = with_db_inline(&mut live.store, |db| db.meta(INIT_VERSION_KEY))
            .map_err(|e| format!("{e:#}"))?
            .map_err(|e| e.to_string())?;
        if current.as_deref() == Some(self.class.version.as_str()) {
            live.store.data_mut().init_version = current;
            return Ok(Ok(()));
        }

        live.start_event("init", self.limits.wall);
        self.guest_runs();
        let live = self.live.as_mut().ok_or("actor not ready")?;
        let init = limit(
            live.ends,
            live.waits(),
            self.held.as_ref(),
            live.core.call_on_init(&mut live.store),
        )
        .await;
        // A guest error leaves the instance usable; a trap or timeout does not.
        let trapped = !matches!(init, Ok(Ok(_)));
        live.record_event(
            &self.app_labels,
            self.address.class(),
            None,
            !matches!(init, Ok(Ok(Ok(())))),
        );
        let outcome = match init {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(msg))) => Err(format!("on-init failed: {msg}")),
            Ok(Err(trap)) => {
                log_table_full(&self.app_name, &self.address, "init", &trap);
                Err(format!("on-init trapped: {trap:#}"))
            }
            Err(cut) => Err(format!("on-init {cut}")),
        };
        if outcome.is_ok() {
            // `finish` does not run for a successful init (an alarm whose
            // delivery it cleared or postponed returns without one): its
            // file streams and outbound requests end here, as every other
            // event's do there, not at the actor's next event.
            live.store.data_mut().end_event_streams();
            let version = self.class.version.clone();
            let recorded = version.clone();
            let epoch = Arc::clone(&self.epoch);
            let incarnation = with_db(&mut live.store, move |db| {
                db.end_event().map_err(|e| e.to_string())?;
                super::incarnation::record_init(&epoch, db, &recorded)
            })
            .await
            .map_err(|e| format!("{e:#}"))??;
            live.store.data_mut().init_version = Some(version);
            let wasi3 = live.proxy.wasi3();
            self.set_incarnation(incarnation);
            // A WASI 0.3 instance never outlives an event, `on-init`'s
            // included (ADR 0048, section 4): the event that follows runs
            // on a fresh instance, which finds `on-init` done.
            if wasi3 {
                // A failed drain gave the hold up and closed the database:
                // the next instance must not open it unheld.
                if !self.drop_instance().await {
                    return Err("database worker failed after on-init".into());
                }
                return self.prepare().await;
            }
        } else {
            self.finish_event(trapped).await;
        }
        Ok(outcome)
    }

    /// Rolls back a transaction left open, re-registers the committed alarm
    /// with the timer, then drops the instance if it trapped and deletes the
    /// actor if it asked to be deleted.
    pub(super) async fn finish_event(&mut self, trapped: bool) {
        self.finish(trapped, true).await;
    }

    ///
    /// Returns the alarm index entry the replicated state names
    /// (`Some(None)`: none, as after a delete), if known: what
    /// `clear_stale_hint` must spare.
    pub(super) async fn finish(
        &mut self,
        trapped: bool,
        sync_alarm: bool,
    ) -> Option<Option<Entry>> {
        self.event_hold = self.hold_generation().or(self.event_hold);
        let live = self.live.as_mut()?;
        live.record_event(
            &self.app_labels,
            self.address.class(),
            self.class.metrics.as_ref(),
            trapped,
        );
        // A WASI 0.3 instance never outlives its event (ADR 0048, section 4).
        let fresh_each_event = live.proxy.wasi3();
        // A wall-clock cut cancels the guest future, not spawn_blocking.
        // Recover its connection before rollback, replication, deletion or
        // another event can open this database again.
        if let Err(e) = live.store.data_mut().drain_db().await {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "database worker failed");
            // A plain delete still needs its reset. A durable one was
            // already counted in the call.
            let host = live.store.data();
            if host.delete_requested && host.deleted.is_none() && !host.delete_retry {
                crate::metrics::delete_failed("self");
            }
            self.drop_hold(Dropped::Failure);
            self.live = None;
            self.db = None;
            // Read again with the database: a durable delete may be done.
            self.incarnation = None;
            return None;
        }
        // Host bookkeeping, microseconds on the actor's own connection:
        // inline rather than a hop to the blocking pool.
        let committed = with_db_inline(&mut live.store, |db| {
            db.end_event()?;
            db.alarm()
        });
        let delete = live.store.data().delete_requested;
        if delete {
            // Here, before any way out: the next life's is not this one's.
            self.incarnation = None;
        }
        // `delete-self-durable` already recorded the delete (ADR 0028).
        let host = live.store.data_mut();
        host.end_event_streams();
        // A single node's durable delete that could not remove the files:
        // removed now, as for `delete-self`.
        let durable = host
            .deleted
            .take()
            .or_else(|| std::mem::take(&mut host.delete_retry).then_some(None));
        // The operator delete marker, carried over to the empty database.
        let carried = if delete && durable.is_none() {
            match with_db_inline(&mut live.store, |db| db.meta(OPERATOR_DELETE_KEY)) {
                Ok(Ok(v)) => v,
                // A request whose key is still listed may then be carried
                // out again on the new actor (ADR 0028).
                other => {
                    crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), ?other, "reading the operator delete marker failed; the delete does not carry it");
                    None
                }
            }
        } else {
            None
        };
        // The committed alarm, for the bucket's index (if it could be read). Of an
        // event that deletes the actor too: until its reset is in the bucket, the
        // database there may hold the alarm, and a node that dies in between leaves it
        // to whoever reads the index. A durable delete's reset is there already.
        let indexed = if durable.is_some() {
            Some(None)
        } else {
            match &committed {
                Ok(Ok(at)) => Some(*at),
                _ => None,
            }
        };
        let gated = self.held.as_ref().and_then(Held::gate).is_some();
        if delete {
            self.alarms.clear(self.address.clone());
            // Under `existing`, a deleted actor's sockets go with it (an
            // open class keeps them: the next message recreates the actor).
            // Their close events do not run: they would create it again.
            // Under a gated hold the close says that the actor is deleted,
            // which is so once the reset is in the bucket (ADR 0067): a
            // delete that is not durable yet closes them below.
            if self.rule() != crate::access::Access::Open && !(gated && durable.is_none()) {
                self.sockets
                    .close_deleted(&self.address, 1000, "actor deleted");
            }
        } else if sync_alarm {
            match committed {
                // Left to a delivery in flight for the same time (ADR 0009,
                // amendment of 2026-11-19).
                Ok(Ok(Some(at))) => self.tell_timer(at),
                Ok(Ok(None)) => self.alarms.clear(self.address.clone()),
                _ => {
                    crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), "could not read the alarm")
                }
            }
        }
        // The new entry before the event is replicated, the old one removed
        // after: a crash in between leaves an extra entry, never a missing one.
        // An alarm moved a little later keeps its earlier entry (ADR 0009,
        // amendment of 2026-12-18).
        let published = match indexed {
            Some(at) => self.publish_alarm(at, self.alarm_keep_window()).await,
            // The recorded entry stays until the reset is.
            None if delete => self.indexed_entry().await.map(|named| Published {
                named,
                replaced: None,
            }),
            // Not known: the index may not match what is replicated.
            None => self.index_missed("the committed alarm is unreadable").await,
        };
        let (mut named, mut stale) = match published {
            Some(Published { named, replaced }) => (Some(named), replaced),
            None => (None, None),
        };
        // After a durable delete the replica's head is the reset; what the
        // event wrote before it is not kept.
        if durable.is_none() {
            self.replicate().await;
            // Replication may have given the actor up. Without its hold
            // there is no replica to record the reset.
            if delete && self.cluster.is_some() && self.held.is_none() {
                crate::metrics::delete_failed("self");
                return None;
            }
            #[cfg(test)]
            super::batched_state_tests::fail_delete_drain_if_requested(self);
        }
        if durable.is_none() {
            self.retire_alarm_entry(stale.take()).await;
            if delete {
                // It goes with the delete, once that is recorded.
                stale = named.take().flatten();
            }
        }
        // Through `drop_instance`: the replication above may have left
        // database work running (a clean stop's deadline cuts its wait for
        // a hand-off), which would otherwise close the connection under
        // the hold once it ended (#812).
        if (trapped || delete || fresh_each_event) && !self.drop_instance().await {
            // The worker failed: the hold is given up and the database
            // gone, as for a failure at the top. A delete asked for is not
            // recorded, as when `delete_recorded` fails: given up, the
            // actor's data stays the bucket's, and it counts as a failed
            // delete. (A durable delete never gets here: it skips the
            // replication that could leave work running.)
            if delete {
                crate::metrics::delete_failed("self");
            }
            return None;
        }
        // The alarm entry a batched hold's database names is not the
        // replicated state's until its segment is acknowledged (ADR 0034,
        // section 9): nothing may be cleared on it (slice S10).
        if !delete && self.batched_replica().is_some() {
            named = None;
        }
        if delete {
            self.end_incarnation();
            // The reset is uploaded at the acknowledged head: a durable
            // delete flushed in its call; `delete_recorded` flushes first.
            // Past that, the database goes: so does the capture token.
            if durable.is_some()
                && let Some(held) = self.held.as_mut()
            {
                held.end_capture();
            }
            match durable {
                // Recorded in the call: the snapshot at the reset and the
                // erase, the alarm entry, the files; then the actor is
                // given up, so its next event restores the empty database
                // (the local one still holds the old data until removed).
                Some(Some(empty)) => {
                    self.db = None;
                    // The bucket holds the reset: files that stay are set
                    // aside by the next restore (their sidecar no longer
                    // matches), never served.
                    if let Err(e) = self.remove_files().await {
                        crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "deleting the actor database failed after a durable delete; the bucket records it empty anyway");
                    }
                    self.after_durable_delete(empty).await;
                    self.retire_ended_alarm_entry(stale).await;
                    self.live = None;
                    self.db = None;
                    // Flushed: the reset is the acknowledged head (ADR
                    // 0034, section 7).
                    self.release_hold();
                }
                // One node: the files went in the call (or, if that failed,
                // now).
                Some(None) => {
                    self.db = None;
                    if let Err(e) = self.remove_files().await {
                        crate::traces::error!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "deleting the actor database failed after a durable delete; its files stay on this node");
                    }
                }
                None => match self.delete_recorded(stale, carried, false).await {
                    Ok(()) => {
                        if gated && self.rule() != crate::access::Access::Open {
                            self.sockets
                                .close_deleted(&self.address, 1000, "actor deleted");
                        }
                        crate::metrics::deleted("self");
                    }
                    Err(_) => crate::metrics::delete_failed("self"),
                },
            }
            // The bucket's state is now the empty database (or, if
            // recording the delete failed, the actor was given up and
            // nothing may be removed: `may_index` refuses).
            named = Some(None);
        }
        named
    }
}

/// How long the next strict capture's result is kept on the database's worker
/// once the capture is made ([`crate::ActorService::hold_next_capture_for_tests`]).
#[cfg(feature = "test-hooks")]
pub(super) static CAPTURE_HOLD_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The panic of [`crate::ActorService::panic_next_request_for_tests`]: a
/// host bug part way through a request event, on purpose.
#[cfg(feature = "test-hooks")]
#[allow(clippy::panic)]
fn request_panic_for_tests() -> ! {
    panic!("test hook: a request event panics after its guest answered")
}
