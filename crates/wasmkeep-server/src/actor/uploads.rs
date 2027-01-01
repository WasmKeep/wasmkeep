//! Batched plain writes on the actor's side (ADR 0034, sections 2 to 4
//! and 6): boundaries, the capture step, the completion job, the wait at
//! an event's end, `flush` and the barriers.
//!
//! The replica's uploader (`replica::batched::Ticket`) does the upload;
//! this module decides when. At each mailbox gap the actor marks a
//! boundary, applies an outcome that landed, and, when nothing is in
//! flight, captures up to the last boundary within the cap and hands the
//! segment to its upload task, without waiting for it. A small driver task
//! waits for the segment to land and posts the completion job, which
//! applies the outcome and captures again. The driver owns nothing of the
//! actor's state: the outcome is in the replica's cell, and the job finds
//! the state through the mailbox, or not at all (then the next boundary,
//! flush or step before a drop applies it).
//!
//! Before it posts the job, the driver takes the next segment itself if it
//! can (ADR 0067, section 4): it captures the boundaries marked so far
//! through the database's reader, on a blocking thread, and starts their
//! upload, whatever event the mailbox runs. A write that ended while a
//! segment was in flight so goes up when that segment lands, not after
//! the event that runs then. The sidecar and the waiters stay with the
//! mailbox, and so does every capture the driver cannot take at once.
//!
//! A periodic snapshot (section 7) starts at the same point: when one is
//! due and the uploader is idle, the database at the captured position
//! (the acknowledged head) is copied in the gap, and its encoding, upload
//! and collection run on a task of their own while events go on.
//!
//! Strict classes never come here.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::replica::UploadBudget;
use wasmkeep_cluster::alarm_index::{self, Entry};
use wasmkeep_storage::CaptureHold;
use wasmkeep_storage::wal::WalBoundary;

/// The node's budget of batched segments in flight (ADR 0034, section 2).
static NODE_BUDGET: LazyLock<UploadBudget> = LazyLock::new(UploadBudget::node);

/// [`NODE_BUDGET`] divided between the apps a process serves (ADR 0038,
/// section 8), checked before it.
pub(crate) static UPLOAD_SHARES: LazyLock<std::sync::Arc<crate::shares::Shares>> =
    LazyLock::new(|| {
        std::sync::Arc::new(crate::shares::Shares::new(
            crate::replica::NODE_UPLOAD_BYTES,
        ))
    });

/// Room for a segment of `app` estimated at `estimated` bytes: its app's
/// share first, then the node's budget, in the order captures asked.
/// Cancel-safe: a dropped wait takes nothing.
pub(crate) async fn reserve_upload(
    app: &str,
    estimated: u64,
) -> Result<crate::replica::BudgetPermit, crate::replica::ReplicaError> {
    let share = UPLOAD_SHARES
        .acquire(app, NODE_BUDGET.charge(estimated))
        .await;
    Ok(NODE_BUDGET.reserve(estimated).await?.with_share(share))
}

/// The bytes of the node's budget of batched segments in flight in use
/// now: `wasmkeep_upload_budget_bytes_in_use` (ADR 0034, section 16).
pub(crate) fn upload_budget_in_use() -> usize {
    let budget = LazyLock::force(&NODE_BUDGET);
    usize::try_from(budget.total().saturating_sub(budget.available())).unwrap_or(usize::MAX)
}

/// Takes the whole node budget of batched uploads until the guard is
/// dropped, as a node whose budget is full: for tests.
#[doc(hidden)]
pub fn hold_node_upload_budget() -> impl Drop + Send {
    NODE_BUDGET.hold_all()
}

/// Takes the whole room of the copies that wait for their segment
/// ([`crate::replica::Copies`]) until the guard is dropped: for tests.
#[doc(hidden)]
pub fn hold_node_snapshot_copies() -> impl Drop + Send {
    crate::replica::COPIES.hold_all()
}

/// How far a batched flush got by its deadline (ADR 0034, section 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FlushError {
    /// The wait ran out while the upload went on: `not durable: still
    /// uploading`. The replica stays healthy.
    StillUploading,
    /// Replication stopped: the actor is to be given up.
    Stopped(String),
}

impl FlushError {
    /// What the guest's `flush` (or `exec-durable`) answers.
    pub(super) fn to_sql(&self) -> SqlError {
        let message = match self {
            Self::StillUploading => STILL_UPLOADING.to_owned(),
            Self::Stopped(e) if e.starts_with(REPLICATION_STOPPED) => e.clone(),
            Self::Stopped(e) => format!("{REPLICATION_STOPPED}: {e}"),
        };
        SqlError {
            kind: SqlErrorKind::Internal,
            message,
        }
    }
}

/// Where a batched step reaches the actor's database.
pub(super) enum DbAt<'a> {
    /// The instance's: run on the blocking pool, and kept across a
    /// cancelled wait ([`ActorHost::with_db`]), so a capture under way
    /// completes and hands its segment over whatever happens to the wait.
    Host(&'a mut ActorHost),
    /// The database while no instance holds it: run synchronously, so no
    /// cancellation can part it from the state, and on a multi-threaded
    /// runtime through `block_in_place`, so its I/O (a capture of at most
    /// the cap, a checkpoint, an fsync) does not stall the worker's other
    /// tasks.
    Resident(&'a mut ActorDb),
    /// No database open: nothing local to capture.
    Closed,
}

impl DbAt<'_> {
    pub(super) async fn run<T: Send + 'static>(
        &mut self,
        f: impl FnOnce(&mut ActorDb) -> T + Send + 'static,
    ) -> Result<Option<T>, String> {
        match self {
            Self::Host(host) => host
                .with_db(f)
                .await
                .map(Some)
                .map_err(|e| format!("{e:#}")),
            Self::Resident(db) => {
                let multi = tokio::runtime::Handle::try_current().is_ok_and(|h| {
                    h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                });
                // The server always runs on a multi-threaded runtime (`serve`
                // builds one, and so do the cluster tests of batched holds);
                // only this crate's unit tests take the inline branch, whose
                // work blocks their single thread for the length of one
                // capture of at most the cap, or one checkpoint.
                debug_assert!(
                    multi || cfg!(test),
                    "batched database work off an instance needs a multi-threaded runtime"
                );
                Ok(Some(if multi {
                    tokio::task::block_in_place(|| f(db))
                } else {
                    f(db)
                }))
            }
            Self::Closed => Ok(None),
        }
    }
}

/// Who to tell when a segment lands: the actor's mailbox, through the
/// service. Cheap to clone; holds no state of the actor.
#[derive(Clone)]
pub(super) struct Completion {
    pub(super) service: Option<std::sync::Weak<ServiceInner>>,
    pub(super) address: ActorAddress,
    /// Whether a completion job of this state waits in the queue
    /// ([`post_completion`]).
    waiting: Arc<AtomicBool>,
    /// What a periodic snapshot started at this gap needs; `None`: none
    /// starts here.
    pub(super) snapshots: Option<Snapshots>,
}

/// What a periodic snapshot started in a mailbox gap needs: the actor's
/// timing (its copy is `work="snapshot_copy"`), and where its collection
/// goes once it landed. Holds no state of the actor.
#[derive(Clone)]
pub(super) struct Snapshots {
    timing: Arc<super::timing::Timing>,
    address: ActorAddress,
    collecting: Arc<Collection>,
    /// The history retention of a cluster node; `None`: no collection.
    retention: Option<Duration>,
}

/// Starts a periodic snapshot at an idle uploader (ADR 0034, section 7):
/// copies the database at the captured position, which with nothing in
/// flight is the acknowledged head, labels it there, and hands its
/// encoding and upload to a task of its own, which asks for collection
/// below that head once the snapshot is acknowledged. Commits after the
/// head (marked or not) stay in the WAL for the segments that follow.
/// `Err`: the snapshot was refused, and replication stopped.
async fn start_snapshot(
    replica: &mut crate::replica::Replica,
    db: &mut DbAt<'_>,
    snapshots: &Snapshots,
) -> Result<(), String> {
    let started = std::time::Instant::now();
    // Not now when batched capture is off (a job after a barrier ended
    // it): the next event enables it again.
    let copied = db
        .run(|db| {
            db.batched_capture_enabled()
                .then(|| db.snapshot_at_captured())
        })
        .await
        .map(Option::flatten);
    snapshots
        .timing
        .apart(super::timing::Work::SnapshotCopy, started.elapsed());
    let all = match copied {
        Ok(Some(Ok(all))) => all,
        Ok(None) => return Ok(()),
        other => {
            let error = match other {
                Ok(Some(Err(e))) => e.to_string(),
                Err(e) => e,
                _ => String::new(),
            };
            tracing::warn!(app = %crate::logging::app(&snapshots.address), actor = %crate::logging::actor(&snapshots.address), %error, "a periodic snapshot could not be copied");
            replica.periodic_try_failed();
            return Ok(());
        }
    };
    let job = match replica.start_periodic_snapshot(all, None).await {
        Ok(job) => job,
        Err(crate::replica::ReplicaError::Refused(e)) => {
            return Err(format!(
                "{REPLICATION_STOPPED}: periodic snapshot refused: {e}"
            ));
        }
        Err(e) => {
            tracing::warn!(app = %crate::logging::app(&snapshots.address), actor = %crate::logging::actor(&snapshots.address), error = %e, "a periodic snapshot could not start");
            return Ok(());
        }
    };
    snapshots.clone().upload(job);
    Ok(())
}

impl Snapshots {
    /// Runs `job` in a task of its own, and collects below its position once it
    /// landed.
    pub(super) fn upload(self, job: crate::replica::PeriodicSnapshot) {
        let snapshots = self;
        tokio::spawn(async move {
            let (position, collector) = (job.position(), job.collector());
            // Collection only once it is created and acknowledged, and below
            // the head it is labelled at, not the head it lands at.
            if job.run().await == crate::replica::PeriodicOutcome::Created
                && let Some(retention) = snapshots.retention
            {
                spawn_collection(
                    snapshots.address,
                    snapshots.collecting,
                    CollectRequest {
                        collector,
                        snapshot: position,
                        retention,
                        erase: None,
                    },
                );
            }
        });
    }
}

impl Completion {
    /// Spawns the driver of one segment: it waits for `landed`, then posts
    /// the completion job if the actor is resident and none waits already
    /// ([`post_completion`]). A `Full` or `Gone` answer is dropped: the
    /// outcome waits in the replica's cell.
    ///
    /// Before the job, it captures and starts the next segment itself if it
    /// can ([`Self::capture_next`]), with a driver of its own.
    fn spawn(&self, slot: &SharedReplica, mut landing: crate::replica::Landing) {
        let completion = self.clone();
        let slot = Arc::downgrade(slot);
        tokio::spawn(async move {
            landing.landed().await;
            completion.capture_next(&slot, &landing).await;
            let Completion {
                service,
                address,
                waiting,
                ..
            } = completion;
            let Some(inner) = service.and_then(|w| w.upgrade()) else {
                return;
            };
            let job = post_completion(&inner.mailboxes, &address, &waiting);
            drop(inner);
            if let Some(job) = job {
                job.await;
            }
        });
    }

    /// The upload task's own capture (ADR 0067, section 4): the segment
    /// that landed is applied in memory and the boundaries marked since go
    /// up as the next one, without the mailbox. The replica's lock is held
    /// for one step that waits for nothing; the capture, the encoding and
    /// the sealing run on a blocking thread, with no lock of the replica.
    /// Whatever it does not do at once (no room in the node's budget, the
    /// connection at the capture, a snapshot due, a failure) is left to the
    /// mailbox, as before.
    async fn capture_next(
        &self,
        slot: &std::sync::Weak<tokio::sync::Mutex<crate::replica::Replica>>,
        landing: &crate::replica::Landing,
    ) {
        // A hold that ended dropped its replica: nothing to take.
        let Some(slot) = slot.upgrade() else {
            return;
        };
        // Only a segment the bucket has, that nobody applied: otherwise the
        // replica is not locked at all, so a hold that is flushed never
        // finds it in use.
        let Some(mut claim) = landing.claim() else {
            return;
        };
        let next = slot
            .lock()
            .await
            .capture_next(&mut claim, |app, estimated| {
                use futures_util::FutureExt as _;
                reserve_upload(app, estimated).now_or_never()?.ok()
            });
        let Some(next) = next else {
            return;
        };
        self.hand_off(slot, next).await;
        // The claim ends here: the waits of the mailbox look again.
        drop(claim);
    }

    /// Captures the segment `next` put in flight and hands it to its
    /// upload task, off the replica's lock, with a driver for its landing.
    async fn hand_off(&self, slot: SharedReplica, next: crate::replica::NextCapture) {
        // Before the hand-off, as in `pump`.
        self.spawn(&slot, next.landing);
        drop(slot);
        let (ticket, reader, oldest) = (next.ticket, next.reader, next.oldest);
        let handed = tokio::task::spawn_blocking(move || ticket.hand_off_by(&reader)).await;
        if let (Ok(Ok(Some(_))), Some(at)) = (handed, oldest) {
            crate::metrics::METRICS
                .unsent_age_seconds
                .observe(at.elapsed());
        }
    }
}

/// The capture for an answer whose body has no room at the gate (ADR 0067,
/// section 2): the guest waits in its write, so the event does not end, and
/// the mailbox captures nothing. The task that carries the answer asks here
/// instead, while the body stands, and so does an event that waits for room
/// where it sets its answer. Holds no state of the actor.
#[derive(Clone)]
pub(super) struct Left {
    completion: Completion,
    slot: std::sync::Weak<tokio::sync::Mutex<crate::replica::Replica>>,
    /// One at a time: a capture asked for while one runs is not begun.
    busy: Arc<AtomicBool>,
}

impl Left {
    pub(super) fn new(completion: Completion, slot: &SharedReplica) -> Self {
        Self {
            completion,
            slot: Arc::downgrade(slot),
            busy: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The actor whose answer it is, for a log.
    pub(super) fn address(&self) -> &ActorAddress {
        &self.completion.address
    }

    /// Captures what is marked and not in flight, if that can be done now
    /// ([`crate::replica::Replica::capture_waited`]), on a task of its
    /// own: the one that asks may be dropped at any time.
    pub(super) fn capture(&self) {
        if self.busy.swap(true, Ordering::AcqRel) {
            return;
        }
        let left = self.clone();
        tokio::spawn(async move {
            struct Done(Arc<AtomicBool>);
            impl Drop for Done {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _done = Done(Arc::clone(&left.busy));
            // A hold that ended dropped its replica: nothing to take.
            let Some(slot) = left.slot.upgrade() else {
                return;
            };
            let (claim, next) = slot.lock().await.capture_waited(|app, estimated| {
                use futures_util::FutureExt as _;
                reserve_upload(app, estimated).now_or_never()?.ok()
            });
            if let Some(next) = next {
                left.completion.hand_off(slot, next).await;
            }
            drop(claim);
        });
    }
}

/// The mark that a completion job waits in the queue, held by the job:
/// gone when it starts, and when it never runs (refused by a full queue,
/// or dropped with it).
struct Waiting(Arc<AtomicBool>);

impl Drop for Waiting {
    fn drop(&mut self) {
        // Read and written, as in `post_completion`: what a landing
        // recorded before it found the mark is seen after this.
        self.0.swap(false, Ordering::AcqRel);
    }
}

/// Queues the completion job (ADR 0034, section 2) of `address`, unless
/// one waits already (`waiting`, its state's mark): `None` then. The job
/// carries nothing and applies whatever has landed when it runs, so the
/// one ahead does this landing's work too. One job a landing filled the
/// queue of a busy actor, whose events' ends apply and start segments
/// faster than the queue empties, and its callers were refused.
///
/// The landing is recorded before the mark is looked at, and the job takes
/// the mark away before it looks at the landings. So one that finds the
/// mark is seen by the job that has it, and one that comes once that job
/// started finds none, and queues another.
pub(super) fn post_completion(
    mailboxes: &wasmkeep_runtime::Mailboxes<ActorState>,
    address: &ActorAddress,
    waiting: &Arc<AtomicBool>,
) -> Option<impl Future<Output = ()> + Send + 'static> {
    if waiting.swap(true, Ordering::AcqRel) {
        return None;
    }
    let mark = Waiting(Arc::clone(waiting));
    let job = mailboxes.submit_if_resident(address, move |state: &mut ActorState| {
        drop(mark);
        state.complete_uploads()
    });
    Some(async move {
        let _ = job.await;
    })
}

/// Turns batched capture on for `db` under `token`, starting capture first
/// if it has not (a database opened without an event, for an alarm's check
/// for state: nothing uncaptured under this hold yet).
///
/// Enabled now, it returns the alarm entry the database names
/// (`ALARM_INDEXED_KEY`): at a barrier, so the acknowledged head's (ADR
/// 0034, section 9), and the capture's reader for the upload task (ADR
/// 0067, section 4). `None`: it was enabled already.
fn enable_batched(db: &mut ActorDb, token: &CaptureHold) -> Result<Option<Enabled>, String> {
    if db.batched_capture_enabled() {
        return Ok(None);
    }
    if db.captured_checksum().is_none() {
        db.start_capture()
            .map_err(|e| format!("start capture: {e}"))?;
    }
    let named = named_entry(db)?;
    db.enable_batched_capture(token)
        .map_err(|e| format!("batched capture: {e}"))?;
    Ok(Some(Enabled {
        named,
        reader: db.capture_reader(),
    }))
}

/// What a database whose batched capture was just enabled gives its hold.
pub(super) struct Enabled {
    /// The alarm entry its committed state names.
    named: Option<Entry>,
    /// Its capture, for the upload task.
    reader: Option<wasmkeep_storage::wal::CaptureReader>,
}

/// The alarm entry `db`'s committed state names.
fn named_entry(db: &mut ActorDb) -> Result<Option<Entry>, String> {
    Ok(db
        .meta(ALARM_INDEXED_KEY)
        .map_err(|e| format!("alarm index entry: {e}"))?
        .as_deref()
        .and_then(alarm_index::parse_meta))
}

impl ActorHost {
    /// [`enable_batched`] on the instance's database, recovered first from
    /// database work a cancelled step left running (`pending_db`).
    pub(super) async fn ensure_batched_capture(
        &mut self,
        token: &CaptureHold,
    ) -> Result<Option<Enabled>, String> {
        self.drain_db().await.map_err(|e| format!("{e:#}"))?;
        let db = self
            .db
            .as_mut()
            .ok_or_else(|| "actor database unavailable".to_owned())?;
        enable_batched(db, token)
    }
}

/// Marks a boundary at the last commit and records it with the replica.
/// A database not capturing in batched mode has nothing to mark.
async fn mark(slot: &SharedReplica, db: &mut DbAt<'_>) -> Result<Option<WalBoundary>, String> {
    let marked = db
        .run(|db| {
            if !db.batched_capture_enabled() {
                return Ok::<_, String>(None);
            }
            // The entry the state at the boundary names, read with it: what
            // a segment ending there lists (ADR 0034, section 9).
            let marked = db.mark_boundary().map_err(|e| format!("boundary: {e}"))?;
            match marked {
                Some(b) => Ok(Some(Some((b, named_entry(db)?)))),
                None => Ok(Some(None)),
            }
        })
        .await?
        .transpose()?
        .flatten();
    // `None`: no database, or none that captures. Nothing says then where
    // the database stands, so the gate of a gated hold is told nothing, and
    // what waits for the next boundary goes on waiting (ADR 0067, G1).
    let Some(marked) = marked else {
        return Ok(None);
    };
    let mut replica = slot.lock().await;
    if let Some((boundary, named)) = &marked {
        replica.note_named_boundary(*boundary, std::time::Instant::now(), named.clone());
    }
    replica.settle_gate(marked.as_ref().map(|(b, _)| *b));
    Ok(marked.map(|(b, _)| b))
}

/// Applies an outcome that landed, then, if nothing is in flight and
/// something is uncaptured, starts the next segment: reserve its room in
/// the node budget, prepare it, and capture, encode and hand it off in one
/// step on the database. Never waits for an upload. Waits for room in the
/// budget without holding the replica, and only until `deadline`:
/// `Ok(false)` if it passed first (nothing captured). `Err`: replication
/// stopped, and the caller gives the actor up.
pub(super) async fn pump(
    slot: &SharedReplica,
    db: &mut DbAt<'_>,
    completion: Option<&Completion>,
    deadline: Option<tokio::time::Instant>,
) -> Result<bool, String> {
    let mut replica = slot.lock().await;
    replica.apply().await.map_err(|e| e.to_string())?;
    if let Some(reason) = replica.failed() {
        return Err(format!("{REPLICATION_STOPPED}: {reason}"));
    }
    if !replica.uploader_idle() {
        return Ok(true);
    }
    // A gap with nothing in flight: where a periodic snapshot starts, if
    // one is due. Never inside a flush or a clean stop (they pass a
    // deadline), nor at a barrier (no completion).
    if deadline.is_none()
        && let Some(snapshots) = completion.and_then(|c| c.snapshots.as_ref())
        && replica.batched_snapshot_due()
    {
        start_snapshot(&mut replica, db, snapshots).await?;
    }
    let plan = db
        .run(|db| {
            db.batched_capture_enabled()
                .then(|| db.next_bounded_capture())
                .flatten()
        })
        .await?;
    // No database open: its marked commits, if any, are in no segment and
    // can no longer be captured. Never forgotten as captured (#812).
    let Some(plan) = plan else {
        if replica.unacknowledged_events() > 0 {
            return Err(format!(
                "{REPLICATION_STOPPED}: the database closed with boundaries not captured"
            ));
        }
        return Ok(true);
    };
    let Some(plan) = plan else {
        // The database has nothing left to capture: its count holds.
        replica.forget_marked();
        return Ok(true);
    };
    // Waits for room in FIFO order, the actor held meanwhile (ADR 0034,
    // section 3, rule 3, applied at once rather than past the age bound),
    // the replica free for the completions and the deadline kept.
    // When the oldest commit this capture would take was marked: its age
    // is sampled once the capture is handed off, budget wait included.
    let oldest = replica.oldest_unsent();
    let app = replica.app();
    drop(replica);
    if NODE_BUDGET.available() < NODE_BUDGET.charge(plan.boundary.estimated_bytes) {
        crate::metrics::inc(
            &crate::metrics::METRICS
                .batched_waits
                .get(&[("reason", "budget")]),
        );
    }
    let reserve = reserve_upload(&app, plan.boundary.estimated_bytes);
    let permit = match deadline {
        Some(at) => tokio::select! {
            biased;
            permit = reserve => permit,
            () = tokio::time::sleep_until(at) => return Ok(false),
        },
        None => reserve.await,
    }
    .map_err(|e| e.to_string())?;
    // The reservation can win the race just past the deadline: nothing is
    // started then, and what follows is bounded by it too. Capture,
    // encoding and the hand-off themselves are never cut: once started on
    // the database they complete (the instance's worker keeps them, a
    // resident database runs them synchronously, at most the cap), and
    // only the wait for them ends at the deadline.
    let past = |at: &tokio::time::Instant| tokio::time::Instant::now() >= *at;
    if deadline.as_ref().is_some_and(past) {
        return Ok(false);
    }
    let prepared = async {
        let mut replica = slot.lock().await;
        if !replica.uploader_idle() {
            return Ok(None);
        }
        let ticket = replica
            .prepare(plan, permit)
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(Some((ticket, replica.landing())))
    };
    // Cancel-safe: a ticket dropped before its capture takes nothing.
    let prepared = match deadline {
        Some(at) => match tokio::time::timeout_at(at, prepared).await {
            Ok(p) => p?,
            Err(_) => return Ok(false),
        },
        None => prepared.await?,
    };
    let Some((ticket, landing)) = prepared else {
        return Ok(true);
    };
    // Before the hand-off: if the wait for it ends at the deadline, the
    // segment's outcome is still driven to the mailbox.
    if let Some(completion) = completion {
        completion.spawn(slot, landing);
    }
    let hand_off = db.run(move |db| ticket.hand_off(db));
    let handed = match deadline {
        Some(at) => match tokio::time::timeout_at(at, hand_off).await {
            Ok(h) => h?,
            Err(_) => return Ok(false),
        },
        None => hand_off.await?,
    };
    match handed {
        Some(Ok(_)) => {
            if let Some(at) = oldest {
                crate::metrics::METRICS
                    .unsent_age_seconds
                    .observe(at.elapsed());
            }
        }
        Some(Err(e)) => return Err(e.to_string()),
        // Unreachable: a closed database has no plan.
        None => return Err("no database to capture from".into()),
    }
    Ok(true)
}

/// The wait at an event's end (ADR 0034, sections 2 and 3): an event over
/// the cap waits for its own segment, and while the event-start rule does
/// not hold (the oldest uncaptured commit is older than `max_unsent`, the
/// next segment is already full, or the WAL wants a checkpoint), the actor
/// waits for the segment in flight to land and the next capture to start.
/// Bounded: each turn waits for one upload, whose task has its budget.
///
/// Each turn reads the database first and the replica after. The upload task
/// moves a marked event one way only, from the database's marks into the
/// segment in flight, and puts the segment in flight (under the replica's
/// lock) before it takes the event out of the marks. So an event the first
/// read no longer finds in the marks is in flight or acknowledged at the
/// second, later one. In the other order the task could land a segment and
/// capture an oversize event between the two reads, and neither would show it.
pub(super) async fn hold_at_event_end(
    slot: &SharedReplica,
    db: &mut DbAt<'_>,
    completion: &Completion,
    max_unsent: Duration,
    stop: Option<tokio::time::Instant>,
) -> Result<(), String> {
    loop {
        if stop.is_some_and(|at| tokio::time::Instant::now() >= at) {
            return Ok(());
        }
        let (full, pressure) = db
            .run(|db| (db.next_segment_full(), db.wal_wants_checkpoint()))
            .await?
            .unwrap_or((false, false));
        #[cfg(test)]
        paused_at(&AT_EVENT_END).await;
        let (oversize, old, idle, landed) = {
            let r = slot.lock().await;
            (
                r.in_flight_oversize(),
                r.oldest_unsent().is_some_and(|t| t.elapsed() >= max_unsent),
                r.uploader_idle(),
                r.moved(),
            )
        };
        if !(oversize || old || full || pressure) {
            return Ok(());
        }
        let reason = if old { "age" } else { "bytes" };
        crate::metrics::inc(
            &crate::metrics::METRICS
                .batched_waits
                .get(&[("reason", reason)]),
        );
        if idle {
            pump(slot, db, Some(completion), stop).await?;
            if slot.lock().await.uploader_idle() {
                // Nothing left to capture: relieve the WAL if it asks.
                if pressure {
                    let _ = db.run(ActorDb::checkpoint_batched_capture).await?;
                }
                return Ok(());
            }
            continue;
        }
        match stop {
            Some(at) => tokio::select! {
                () = landed => {}
                () = tokio::time::sleep_until(at) => return Ok(()),
            },
            None => landed.await,
        }
        pump(slot, db, Some(completion), stop).await?;
    }
}

/// Ends when what is on its way to the bucket moves, for a caller that has
/// just pumped. With nothing on its way it never ends: `moved` alone would
/// be ready at once, again and again, and the caller's loop would not park.
async fn upload_moved(slot: &SharedReplica) {
    let moved = {
        let replica = slot.lock().await;
        (!replica.uploader_idle()).then(|| replica.moved())
    };
    match moved {
        Some(moved) => moved.await,
        None => std::future::pending().await,
    }
}

/// Why an event got no place in the gates, and does not start.
#[derive(Debug)]
pub(super) enum NoPlace {
    /// Its caller left while it waited.
    CallerLeft,
    /// Nothing more opens in the actor's gate.
    Shut(crate::replica::Shut),
    /// Its clean stop's deadline passed, or the hold's replication stopped.
    Stopped(String),
}

/// A boundary where the database stands, in the middle of an event of a
/// gated hold (ADR 0067, section 1): where the guest sets its answer, at
/// `exec-durable`, and at each commit after the answer. Its capture starts
/// at once if nothing is in flight; otherwise the upload task takes it when
/// the segment in flight lands. Never waits for an upload.
pub(super) async fn boundary_here(
    slot: &SharedReplica,
    db: &mut DbAt<'_>,
    completion: Option<&Completion>,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    mark(slot, db).await?;
    pump(slot, db, completion, Some(deadline)).await.map(|_| ())
}

/// Nothing is left to capture or on its way: that the database is then the
/// acknowledged head's, as [`crate::replica::Replica::ship_captured`] asks of
/// a strict one. A batched capture is handed over on the database's worker,
/// so a cut cannot lose one; this is the same check before the same answer.
async fn nothing_lost(slot: &SharedReplica, db: &mut DbAt<'_>) -> Result<(), String> {
    match db.run(|db| db.captured_checksum()).await? {
        Some(Some(at)) => slot
            .lock()
            .await
            .nothing_lost(Some(at))
            .map_err(|e| e.to_string()),
        // No database open, or none capturing yet: nothing ran on it.
        _ => Ok(()),
    }
}

/// Flushes every commit made before the call (ADR 0034, section 4): marks
/// a boundary there, then applies, captures and waits, the flushing event
/// doing the completions itself, until the acknowledged head covers it or
/// `deadline` passes. With less than a second of the wall left the caller
/// passes a deadline already past: the boundary is recorded, its capture
/// started, and the answer given at once.
pub(super) async fn flush_through(
    slot: &SharedReplica,
    db: &mut DbAt<'_>,
    completion: Option<&Completion>,
    deadline: tokio::time::Instant,
) -> Result<(), FlushError> {
    let marked = mark(slot, db).await.map_err(FlushError::Stopped)?;
    let target = slot.lock().await.flush_target(marked);
    let Some(target) = target else {
        // Nothing to wait for, but the upload task may have applied the
        // last segment in memory and left its sidecar due: acknowledged
        // says that the sidecar names it (ADR 0034, section 5).
        slot.lock()
            .await
            .apply()
            .await
            .map_err(|e| FlushError::Stopped(e.to_string()))?;
        return nothing_lost(slot, db).await.map_err(FlushError::Stopped);
    };
    loop {
        let started = pump(slot, db, completion, Some(deadline))
            .await
            .map_err(FlushError::Stopped)?;
        if !started {
            return Err(FlushError::StillUploading);
        }
        #[cfg(test)]
        paused_at(&AFTER_PUMP).await;
        let landed = {
            let r = slot.lock().await;
            if r.acknowledged_covers(target) {
                return Ok(());
            }
            r.moved()
        };
        tokio::select! {
            () = landed => {}
            () = tokio::time::sleep_until(deadline) => return Err(FlushError::StillUploading),
        }
    }
}

/// Tests: the next flush stops between its apply and its look at the
/// replica, where a turn of the upload task can end. The first half says
/// that it is there, the second lets it go on. (A test runs in a process
/// of its own.)
#[cfg(test)]
type Pause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);
#[cfg(test)]
static AFTER_PUMP: std::sync::Mutex<Option<Pause>> = std::sync::Mutex::new(None);

/// Between the two reads of [`hold_at_event_end`].
#[cfg(test)]
static AT_EVENT_END: std::sync::Mutex<Option<Pause>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(super) fn pause_after_pump() -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    pause_at(&AFTER_PUMP)
}

#[cfg(test)]
pub(super) fn pause_at_event_end() -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    pause_at(&AT_EVENT_END)
}

#[cfg(test)]
fn pause_at(
    point: &std::sync::Mutex<Option<Pause>>,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, there) = tokio::sync::oneshot::channel();
    let (go, gone) = tokio::sync::oneshot::channel();
    *point.lock().unwrap() = Some((reached, gone));
    (there, go)
}

#[cfg(test)]
async fn paused_at(point: &std::sync::Mutex<Option<Pause>>) {
    let armed = point.lock().unwrap().take();
    if let Some((reached, go)) = armed {
        let _ = reached.send(());
        let _ = go.await;
    }
}

/// Whether a barrier waits for a periodic snapshot uploading.
#[derive(Clone, Copy)]
enum Snapshot {
    /// It ends first: the caller ends the hold, switches modes or resets.
    Settled,
    /// It may go on: the caller only judges the acknowledged head.
    MayUpload,
}

/// Flushes the hold to its barrier (ADR 0034, section 6): nothing
/// uncaptured, nothing in flight. `Some(Flushed)` there; `Some(GaveUp)` if
/// replication stopped; `None` if `deadline` passed first. Cancel-safe.
async fn to_barrier(
    slot: &SharedReplica,
    db: &mut DbAt<'_>,
    completion: Option<&Completion>,
    deadline: Option<tokio::time::Instant>,
    snapshot: Snapshot,
) -> Option<Barrier> {
    if mark(slot, db).await.is_err() {
        return Some(Barrier::GaveUp(Dropped::Failure));
    }
    loop {
        match pump(slot, db, completion, deadline).await {
            Ok(true) => {}
            Ok(false) => return None,
            Err(_) => return Some(Barrier::GaveUp(Dropped::Failure)),
        }
        let (done, landed) = {
            let r = slot.lock().await;
            (r.nothing_pending(), r.moved())
        };
        if done {
            match db.run(|db| db.has_pending_boundaries()).await {
                Ok(Some(true)) => continue,
                Ok(_) => {
                    if nothing_lost(slot, db).await.is_err() {
                        return Some(Barrier::GaveUp(Dropped::Failure));
                    }
                    // A periodic snapshot still uploading ends first (one
                    // short attempt), where the caller ends the hold,
                    // switches modes or resets (ADR 0034, section 7).
                    let settled = match snapshot {
                        Snapshot::Settled => slot.lock().await.periodic_upload_settled(),
                        Snapshot::MayUpload => None,
                    };
                    if let Some(settled) = settled {
                        match deadline {
                            Some(at) => tokio::select! {
                                () = settled => {}
                                () = tokio::time::sleep_until(at) => return None,
                            },
                            None => settled.await,
                        }
                        slot.lock().await.settle_periodic();
                    }
                    return Some(Barrier::Flushed);
                }
                Err(_) => return Some(Barrier::GaveUp(Dropped::Failure)),
            }
        }
        match deadline {
            Some(at) => tokio::select! {
                () = landed => {}
                () = tokio::time::sleep_until(at) => return None,
            },
            None => landed.await,
        }
    }
}

impl ActorState {
    /// The replica of a batched hold, if this node holds the actor
    /// restored under one.
    pub(super) fn batched_replica(&self) -> Option<SharedReplica> {
        let held = self.held.as_ref()?;
        held.writes()
            .shares_uploads()
            .then(|| held.replica().cloned())
            .flatten()
    }

    /// What the task that carries an answer of this hold asks for a
    /// capture with, while a body stands full at the gate.
    pub(super) fn left(&self) -> Option<Left> {
        Some(Left::new(self.completion(), &self.batched_replica()?))
    }

    pub(super) fn completion(&self) -> Completion {
        Completion {
            service: self.service.get().cloned(),
            address: self.address.clone(),
            waiting: Arc::clone(&self.completion_waiting),
            snapshots: Some(self.snapshots()),
        }
    }

    /// What a periodic snapshot uploading off the mailbox needs.
    pub(super) fn snapshots(&self) -> Snapshots {
        Snapshots {
            timing: Arc::clone(&self.timing),
            address: self.address.clone(),
            collecting: Arc::clone(&self.collecting),
            retention: self.cluster.as_ref().map(|c| c.history_retention),
        }
    }

    /// Whether the actor's database is closed under a hold whose capture
    /// token lives: its connection was lost with commits that may be in no
    /// segment. The token ends only at a `Flushed` barrier (or before a
    /// deleted database closes), so no clean close leaves it (#812).
    pub(super) fn database_lost(&self) -> bool {
        self.live.is_none() && self.db.is_none() && self.held.as_ref().is_some_and(Held::captures)
    }

    /// Before any opening of the database file while no connection is
    /// held: refused, and the hold given up, if the connection was lost
    /// under a batched hold. Opened again, the file would start a new
    /// capture whose first checkpoint moves the commits no segment holds
    /// into the main file, and the flushes after it would find nothing
    /// pending (#812). Also after database work that ended without giving
    /// its connection back. The next event restores from the bucket.
    pub(super) fn refuse_lost_database(&mut self) -> Result<(), String> {
        if !self.database_lost() {
            return Ok(());
        }
        let reason = "the database closed under its batched hold";
        self.abandon(reason);
        Err(format!("{REPLICATION_STOPPED}: {reason}"))
    }

    /// Before an event or a job starts on the hold it finds: gives the actor up if the hold's
    /// uploads stopped, as [`Self::complete_uploads`] does when its turn in the mailbox comes.
    /// What was queued before that turn would run on an instance whose writes are all
    /// refused (ADR 0034, section 8: no queued event starts on that state).
    pub(super) async fn give_up_stopped_hold(&mut self) {
        let Some(slot) = self.batched_replica() else {
            return;
        };
        let stopped = slot.lock().await.uploads_stopped();
        if let Some(why) = stopped {
            self.abandon(&why);
        }
    }

    /// The actor's database, wherever it is now.
    pub(super) fn db_at(&mut self) -> DbAt<'_> {
        if let Some(live) = self.live.as_mut() {
            DbAt::Host(live.store.data_mut())
        } else if let Some(db) = self.db.as_mut() {
            DbAt::Resident(db)
        } else {
            DbAt::Closed
        }
    }

    /// The completion job: applies what landed and captures again. Acts
    /// only on the hold it finds: never acquires, restores or builds
    /// anything, and is no event (it runs no guest code and writes nothing
    /// to the owner record, which is what idle expiry reads, ADR 0028).
    pub(super) fn complete_uploads(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _timed = self.timing.work(super::timing::Work::CompleteUploads);
            self.stepped = false;
            let Some(slot) = self.batched_replica() else {
                return;
            };
            let completion = self.completion();
            let stop = self.stop_deadline();
            let pumped = pump(&slot, &mut self.db_at(), Some(&completion), stop).await;
            if let Err(e) = pumped {
                self.abandon(&e);
            }
        })
    }

    /// After an event of a batched hold (in place of strict's inline
    /// upload): a boundary, the outcome that landed, the next capture,
    /// then the wait the event-start rule asks for. A failure gives the
    /// actor up (section 8: no queued event starts on that state).
    pub(super) async fn replicate_batched(&mut self, slot: SharedReplica) {
        let completion = self.completion();
        let max_unsent = self.limits.max_unsent_age;
        // A clean stop's deadline bounds every wait here, also of a stop
        // that begins meanwhile: past it the step before the drop gives up,
        // counting what is left (section 10).
        let stop = self.stop_deadline();
        let stopped = self.stop_reached();
        // This boundary gates the next guest event, after this one's
        // answer and event-duration observation. Include capture/budget
        // waits as well as the event-start rule's upload wait, and the
        // copy of a periodic snapshot started here, but never its upload,
        // which runs off the mailbox. Strict holds never construct this
        // timer.
        let timing = crate::metrics::METRICS
            .event_start_rule_wait_seconds
            .get_in(&self.app_labels, &[("class", self.address.class())]);
        let started = std::time::Instant::now();
        let mut db = self.db_at();
        let done = async {
            mark(&slot, &mut db).await?;
            let waits = async {
                pump(&slot, &mut db, Some(&completion), stop).await?;
                hold_at_event_end(&slot, &mut db, &completion, max_unsent, stop).await
            };
            tokio::select! {
                biased;
                done = waits => done,
                () = stopped => Ok(()),
            }
        }
        .await;
        timing.observe(started.elapsed());
        if let Err(e) = done {
            self.abandon(&e);
        }
    }

    /// The place of an event that can answer, before it starts, or for the
    /// words of one that failed as it started (ADR 0067, amendment of
    /// 2027-01-01, rule 2): room for a small answer in `gate`, and nothing
    /// more to do while some is free. Otherwise the event waits here, in
    /// its actor's queue, in the order asked. What the upload task leaves to
    /// the mailbox is captured here meanwhile, or nothing would free the
    /// room. Every step that lets held answers go came before, a delete's
    /// reset too (rule 8). Ends when the caller leaves, when nothing more
    /// opens in the gate, and at a clean stop's deadline. `at`: one of
    /// [`crate::metrics::GATED_ROOM_WAITS_AT`].
    pub(super) async fn place_at_gate<T>(
        &mut self,
        gate: &crate::replica::Gate,
        at: &'static str,
        to: &mut tokio::sync::oneshot::Sender<T>,
    ) -> Result<crate::replica::Place, NoPlace> {
        match gate.try_place(crate::replica::PLACE_BYTES) {
            Some(place) => Ok(place),
            // Boxed: rarely taken.
            None => Box::pin(self.wait_for_place(gate, at, to)).await,
        }
    }

    async fn wait_for_place<T>(
        &mut self,
        gate: &crate::replica::Gate,
        at: &'static str,
        to: &mut tokio::sync::oneshot::Sender<T>,
    ) -> Result<crate::replica::Place, NoPlace> {
        let mut asked = std::pin::pin!(gate.ask_place(crate::replica::PLACE_BYTES, at));
        let mut shut = std::pin::pin!(gate.stops());
        let stop = self.stop_deadline();
        let stopped = self.stop_reached();
        let waits = async {
            loop {
                // None once the hold is gone: then the gate is shut too.
                let slot = self.batched_replica();
                if let Some(slot) = &slot {
                    let completion = self.completion();
                    let pumped = pump(slot, &mut self.db_at(), Some(&completion), stop).await;
                    if let Err(e) = pumped {
                        self.abandon(&e);
                        return Err(NoPlace::Stopped(e));
                    }
                }
                tokio::select! {
                    biased;
                    () = to.closed() => return Err(NoPlace::CallerLeft),
                    why = &mut shut => return Err(NoPlace::Shut(why)),
                    place = &mut asked => return Ok(place),
                    () = async {
                        match &slot {
                            Some(slot) => upload_moved(slot).await,
                            None => std::future::pending().await,
                        }
                    } => {}
                }
            }
        };
        tokio::select! {
            biased;
            waited = waits => waited,
            () = stopped => Err(NoPlace::Stopped("the node stops".into())),
        }
    }

    /// A wait in the mailbox, outside any event, until the hold's gate is
    /// open to `position` (ADR 0067): what an event left to the mailbox is
    /// captured here meanwhile, a periodic snapshot that is due included,
    /// since nobody else can while the mailbox stands. Without that the
    /// wait would never end, and a sleep, a drain and a move would queue
    /// behind it. Ends at a clean stop's deadline, as the waits at an
    /// event's end do. `Err`: what the position speaks of is not known to
    /// be in the bucket.
    pub(super) async fn wait_at_gate(
        &mut self,
        gate: &crate::replica::Gate,
        position: crate::replica::GatePosition,
    ) -> Result<(), String> {
        let Some(slot) = self.batched_replica() else {
            return gate.wait(position).await.map_err(|why| why.to_string());
        };
        let completion = self.completion();
        let stop = self.stop_deadline();
        let mut stopped = std::pin::pin!(self.stop_reached());
        let mut opened = std::pin::pin!(gate.wait(position));
        loop {
            let pumped = pump(&slot, &mut self.db_at(), Some(&completion), stop).await;
            if let Err(e) = pumped {
                self.abandon(&e);
                return Err(e);
            }
            tokio::select! {
                biased;
                opened = &mut opened => return opened.map_err(|why| why.to_string()),
                () = upload_moved(&slot) => {}
                () = &mut stopped => return Err("the node stops".into()),
            }
        }
    }

    /// Flushes the hold to its barrier by `deadline` (ADR 0034, section 6),
    /// a periodic snapshot uploading included: what a hold's end, a mode
    /// switch, a delete or a restore of one actor waits for. A strict hold
    /// is there at once; so is one with nothing restored.
    pub(super) async fn flush_to_barrier(
        &mut self,
        deadline: Option<tokio::time::Instant>,
    ) -> Option<Barrier> {
        self.flush_to(deadline, Snapshot::Settled).await
    }

    /// [`Self::flush_to_barrier`] for a judgement on the acknowledged head
    /// that leaves the hold as it is (an alarm's R2, a stale hint's
    /// clear): a periodic snapshot may go on uploading meanwhile.
    pub(super) async fn flush_to_acknowledged_head(
        &mut self,
        deadline: Option<tokio::time::Instant>,
    ) -> Option<Barrier> {
        self.flush_to(deadline, Snapshot::MayUpload).await
    }

    async fn flush_to(
        &mut self,
        deadline: Option<tokio::time::Instant>,
        snapshot: Snapshot,
    ) -> Option<Barrier> {
        let _timed = self.timing.work(super::timing::Work::FlushToBarrier);
        self.held.as_ref()?;
        if matches!(snapshot, Snapshot::Settled)
            && let Some(cluster) = &self.cluster
        {
            cluster.periodic_flights.give_way(&self.address);
        }
        let Some(slot) = self.batched_replica() else {
            // The caller ends the hold, or resets: a periodic snapshot that still
            // waits for its segment is given up, not waited out (ADR 0046).
            if matches!(snapshot, Snapshot::Settled) && self.peer_held() {
                self.cancel_periodic_upload();
            }
            // A strict hold is at its barrier once a snapshot uploading off
            // the mailbox (an idle one a cut step left, ADR 0042) ended.
            if matches!(snapshot, Snapshot::Settled) && !self.settle_flight(deadline).await {
                return None;
            }
            // A tenure with a witness (ADR 0046) is there once the bucket
            // holds its backlog; a failed upload gives it up.
            if self.peer_held()
                && let Some(slot) = self.replica().cloned()
            {
                let drained = async { slot.lock().await.drain_backlog(deadline).await };
                let drained = match deadline {
                    Some(at) => tokio::time::timeout_at(at, drained)
                        .await
                        .unwrap_or(Ok(false)),
                    None => drained.await,
                };
                match drained {
                    Ok(true) => {}
                    Ok(false) => return None,
                    Err(_) => return Some(Barrier::GaveUp(Dropped::Failure)),
                }
            }
            return self.held.as_ref().map(Held::barrier);
        };
        // Every wait of the flush, the database work a cut event left
        // running and the replica's lock included, ends by the deadline:
        // each is cancel-safe, so what it did not finish stays pending and
        // is counted where the hold ends.
        let flushed = async {
            // A job that skips `prepare` (a hand-over, a delete, an alarm)
            // may find capture ended by a step before a drop that an event
            // cut short: enabled again first, as before an event.
            if let Err(e) = self.ensure_batched_capture().await {
                tracing::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "batched capture could not start");
                return Some(Barrier::GaveUp(Dropped::Failure));
            }
            // The database closed while the hold's capture token lived
            // (the token ends only at a barrier, before any close there):
            // its connection was lost under the hold, with commits that
            // may be in no segment. Never `Flushed` (#812).
            if self.database_lost() {
                tracing::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), "the database closed under its batched hold; the hold is given up");
                return Some(Barrier::GaveUp(Dropped::Failure));
            }
            // No completion jobs: the step before a drop applies them
            // itself, and a job it posted would cut it short (the mailbox
            // serves a job that arrives during the step first).
            to_barrier(&slot, &mut self.db_at(), None, deadline, snapshot).await
        };
        match deadline {
            Some(at) => tokio::time::timeout_at(at, flushed).await.unwrap_or(None),
            None => flushed.await,
        }
    }

    /// Waits, by `deadline`, for the actor's periodic or idle snapshot
    /// uploading off the mailbox now to end, this hold's or one an earlier
    /// hold on this node left ([`crate::replica::PeriodicFlights`]), and
    /// takes its outcome into the replica. `false` if the deadline came
    /// first. Cancel-safe.
    pub(super) fn settle_flight(
        &self,
        deadline: Option<tokio::time::Instant>,
    ) -> impl std::future::Future<Output = bool> + Send + use<> {
        let slot = self.replica().cloned();
        let settled = self
            .cluster
            .as_ref()
            .and_then(|c| c.periodic_flights.settled(&self.address));
        async move {
            let wait = async move {
                if let Some(settled) = settled {
                    settled.await;
                }
                if let Some(slot) = slot {
                    slot.lock().await.settle_periodic();
                }
            };
            match deadline {
                Some(at) => tokio::time::timeout_at(at, wait).await.is_ok(),
                None => {
                    wait.await;
                    true
                }
            }
        }
    }

    /// A clean stop's deadline, if one began on this node.
    pub(super) fn stop_deadline(&self) -> Option<tokio::time::Instant> {
        self.held.as_ref()?.lease().stop_deadline()
    }

    /// Resolves at a clean stop's deadline, also of one that begins only
    /// later. Never without a hold.
    fn stop_reached(&self) -> impl Future<Output = ()> + Send + use<> {
        let reached = self.held.as_ref().map(|held| held.lease().stop_reached());
        async move {
            match reached {
                Some(reached) => reached.await,
                None => std::future::pending().await,
            }
        }
    }

    /// A clean stop's deadline passed with the hold not flushed: it ends
    /// given up, counted `stop` with the commits after its last boundary
    /// (ADR 0034, section 10), or `lost_lease` when the stop follows a lost
    /// node lease.
    pub(super) fn give_up_at_stop(&mut self) {
        let unmarked = self.unmarked_commits();
        let reason = self.lost_lease_or(Dropped::Stop);
        if let Some(hold) = self.held.take() {
            self.cancel_periodic_upload();
            hold.drop_now_with(reason, u64::from(unmarked != Some(false)));
        }
    }

    /// One upload's budget from now: the deadline of a hibernation's flush
    /// and of a mode switch's (ADR 0034, sections 1 and 6).
    pub(super) fn upload_deadline(
        &self,
    ) -> impl std::future::Future<Output = tokio::time::Instant> + Send + 'static {
        let replica = self.replica().cloned();
        async move {
            let budget = match replica {
                Some(r) => r.lock().await.upload_budget(),
                None => Duration::from_secs(21),
            };
            tokio::time::Instant::now() + budget
        }
    }

    /// At a `Flushed` barrier: the database leaves batched capture (its WAL
    /// checkpointed, its close behaviour restored), and the hold drops its
    /// capture token. The next event of a batched hold enables it again
    /// ([`Self::ensure_batched_capture`]).
    pub(super) async fn end_capture_at_barrier(&mut self) {
        if !self.held.as_ref().is_some_and(Held::captures) {
            return;
        }
        let finished = self
            .db_at()
            .run(|db| {
                if db.batched_capture_enabled() {
                    db.finish_batched_capture()
                } else {
                    Ok(())
                }
            })
            .await;
        if !matches!(finished, Ok(None | Some(Ok(())))) {
            tracing::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), ?finished, "leaving batched capture failed; its WAL stays");
        }
        if let Some(held) = self.held.as_mut() {
            held.end_capture();
        }
    }

    /// Before an event of a batched hold, and before any flush to its
    /// barrier: its database captures in batched mode, under the hold's
    /// token. A strict hold, or one not restored, has nothing to do.
    pub(super) async fn ensure_batched_capture(&mut self) -> Result<(), String> {
        if self.batched_replica().is_none() {
            return Ok(());
        }
        // No database open (a hold restored, nothing opened yet): nothing
        // to enable, and no token is made, so a live token always means a
        // database was captured under it (`database_lost`, #812).
        if self.live.is_none() && self.db.is_none() {
            return Ok(());
        }
        let Some(held) = self.held.as_mut() else {
            return Ok(());
        };
        let token = held.capture_token();
        let enabled = if let Some(live) = self.live.as_mut() {
            live.store.data_mut().ensure_batched_capture(token).await?
        } else {
            match self.db.as_mut() {
                Some(db) => enable_batched(db, token)?,
                None => None,
            }
        };
        let (Some(enabled), Some(slot)) = (enabled, self.batched_replica()) else {
            return Ok(());
        };
        let mut replica = slot.lock().await;
        // The upload task captures through this from here, until the
        // capture ends at a barrier or the hold does (ADR 0067, section 4).
        replica.set_capture_reader(enabled.reader);
        // Enabled at a barrier: from here this hold's segments list and
        // retire their alarm entries, starting from the one the
        // acknowledged head names (ADR 0034, section 9).
        if let Some(cluster) = self.cluster.clone() {
            let epoch = replica.lease_epoch();
            replica.set_alarm_index(
                crate::replica::AlarmIndex::of(cluster, self.address.clone(), epoch),
                enabled.named,
            );
            // A failed snapshot's wait a restore set aside, the hold due
            // by bytes all the same (ADR 0034, section 7).
            replica.resume_batched_snapshot_wait();
        }
        Ok(())
    }

    /// A deploy changed the class's mode of writes: the hold switches at a
    /// `Flushed` barrier (ADR 0034, section 1). Strict to batched needs no
    /// flush, nor does strict to `peer-held` (ADR 0046): the new mode's
    /// level starts at the next hold. A hold at that level keeps it until
    /// it ends, so once its class is of another mode it is let go between
    /// two events ([`super::switching`]). Batched or gated to another mode
    /// flushes with one upload budget as its deadline; past it the hold
    /// keeps its mode and tries again at the next event, and on a failure
    /// it is given up. Past it into `gated` the event is not run: the old
    /// mode would tell what this one says it holds back (ADR 0067).
    pub(super) async fn switch_writes(&mut self) -> Result<(), String> {
        self.switch_writes_by(None).await
    }

    /// [`Self::switch_writes`], its flush ended by `deadline`, or by one upload's
    /// budget from now.
    pub(super) async fn switch_writes_by(
        &mut self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), String> {
        let want = self.class.writes;
        let Some(held) = self.held.as_mut() else {
            return Ok(());
        };
        let want = held.mode_for(want);
        // A tenure with a witness keeps its mode and its level until it
        // ends (ADR 0046).
        if held.peer_held() {
            if self.in_a_mode_it_left()
                && let Some(cluster) = &self.cluster
                && let Some(inner) = self.service.get().and_then(std::sync::Weak::upgrade)
            {
                inner
                    .switching
                    .left_its_mode(&inner, cluster, &self.address);
            }
            return Ok(());
        }
        if held.writes() == want {
            return Ok(());
        }
        // Out of a mode that shares uploads, and between two of them
        // (`exec-durable` means another thing in each, ADR 0067): a flush
        // first. Into one from a strict shape: nothing is pending.
        if !held.writes().shares_uploads() {
            held.switch_writes(want, Barrier::Flushed);
            tracing::info!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), writes = want.as_str(), "the hold now runs the class's new mode of writes");
            return Ok(());
        }
        let deadline = match deadline {
            Some(at) => at,
            None => self.upload_deadline().await,
        };
        match self.flush_to_barrier(Some(deadline)).await {
            Some(Barrier::Flushed) => {
                self.end_capture_at_barrier().await;
                if let Some(held) = self.held.as_mut()
                    && held.switch_writes(want, Barrier::Flushed)
                {
                    tracing::info!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), writes = want.as_str(), "the hold now runs the class's new mode of writes");
                }
                Ok(())
            }
            Some(Barrier::GaveUp(_)) => {
                self.abandon("replication stopped before switching to strict writes");
                Err(format!("{REPLICATION_STOPPED} before switching modes"))
            }
            // Also where the hold can only run strict for it ([`Held::mode_for`]).
            None if self.class.writes == crate::apps::Writes::Gated => {
                self.activation_interrupted = true;
                Err("the class holds back what its writes are behind (writes = \"gated\") from this deploy on, and the actor's earlier writes are not in the bucket yet: not run, try again".into())
            }
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod share_tests {
    use super::*;

    /// One app's segments fill its share of the node's upload budget; the
    /// other app's next segment gets its room at once, and every permit
    /// comes back.
    #[tokio::test]
    async fn a_saturating_apps_uploads_leave_the_others_share() {
        let (_a, _b) = (UPLOAD_SHARES.join("a/a"), UPLOAD_SHARES.join("b/b"));
        let one = wasmkeep_storage::wal::DEFAULT_SEGMENT_BYTES;
        let wait = std::time::Duration::from_millis(50);
        let mut held = Vec::new();
        while let Ok(permit) = tokio::time::timeout(wait, reserve_upload("a/a", one)).await {
            held.push(permit.unwrap());
        }
        assert_eq!(
            held.len() as u64,
            crate::replica::NODE_UPLOAD_BYTES * 3 / 4 / one,
            "a stops at b's floor, half of b's part"
        );
        let b = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reserve_upload("b/b", one),
        )
        .await
        .expect("b within its share is not kept waiting")
        .unwrap();
        drop(held);
        drop(b);
        assert_eq!(upload_budget_in_use(), 0);
        assert_eq!(UPLOAD_SHARES.used("a/a"), 0);
        assert_eq!(UPLOAD_SHARES.used("b/b"), 0);
    }

    /// An app alone in the process has the whole budget, as before.
    #[tokio::test]
    async fn an_app_alone_has_the_whole_upload_budget() {
        let _a = UPLOAD_SHARES.join("a/a");
        let one = wasmkeep_storage::wal::DEFAULT_SEGMENT_BYTES;
        let mut held = Vec::new();
        for _ in 0..crate::replica::NODE_UPLOAD_BYTES / one {
            held.push(reserve_upload("a/a", one).await.unwrap());
        }
        assert_eq!(
            upload_budget_in_use() as u64,
            crate::replica::NODE_UPLOAD_BYTES
        );
    }
}
