//! The gate of a `gated` hold (ADR 0067): what leaves the actor waits here
//! until the segment that covers it is in the bucket, uploaded while the hold
//! was valid.
//!
//! - A **position** is the last boundary at the moment the host takes
//!   something from the guest ([`Gate::position`]). While the guest's
//!   database may hold what no boundary covers yet (a statement ran since the
//!   last one, a transaction is open), it is the next boundary
//!   ([`Position::Next`]).
//! - The gate **opens** to a boundary where its upload ends
//!   ([`Cell::opened`], called by the upload task with the outcome it
//!   records), or when the mailbox acknowledged it (a snapshot, a flush):
//!   both mean the bucket has it under this hold (G2).
//! - It belongs to **one hold** (G5): it is the replica's, and a replica is
//!   one hold's. When the hold ends it shuts ([`Gate::shut`]), and what waits
//!   above the open position fails (G4). What is at or below it still goes.
//! - Each wait ends once (G3): open, shut, a failed upload, or a lease that
//!   ran out.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use tokio::sync::watch;
use wasmkeep_storage::wal::WalBoundary;

use super::batched::{Acked, Shared};
use crate::cluster::LeaseView;

/// Answers one actor's gate holds at most (ADR 0067, section 5).
pub(crate) const ACTOR_ANSWERS: usize = 1_024;
/// Bytes one actor's gate holds at most.
pub(crate) const ACTOR_BYTES: u64 = 4 << 20;
/// Bytes the gates of one process hold at most.
pub(crate) const PROCESS_BYTES: u64 = 64 << 20;
/// Bytes of one body in the gate; past it the guest waits in its write.
pub(crate) const BODY_BYTES: u64 = 1 << 20;

/// What every gate of the process holds, and a count of the times some of
/// it was freed.
struct Process {
    answers: AtomicUsize,
    bytes: AtomicU64,
    freed: watch::Sender<u64>,
}

fn process() -> &'static Process {
    static PROCESS: std::sync::OnceLock<Process> = std::sync::OnceLock::new();
    PROCESS.get_or_init(|| Process {
        answers: AtomicUsize::new(0),
        bytes: AtomicU64::new(0),
        freed: watch::Sender::new(0),
    })
}

/// A boundary by its capture session and its number in it.
type At = (u64, u64);

/// Where something that leaves the actor stands in its writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Position {
    /// At this boundary; `None`: at what the hold restored, before any
    /// boundary of its own.
    At(Option<At>),
    /// At the first boundary settled after this many: taken while the
    /// database held what no boundary covered.
    Next(u64),
}

/// The boundaries of the hold, as the gate knows them.
#[derive(Debug, Default)]
struct Marks {
    /// The last boundary marked.
    last: Option<At>,
    /// How many times a boundary was settled ([`Cell::settled`]).
    settled: u64,
    /// The guest's database may hold what `last` does not cover.
    dirty: bool,
    /// The event asked for the actor's delete: what is taken from now on
    /// speaks of it, and waits until the reset is in the bucket
    /// ([`Gate::reset_recorded`]), past the boundaries settled meanwhile.
    deleting: bool,
}

/// Why a wait at the gate failed: for a log and a metric, never for the
/// caller, who is told "unknown".
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Shut {
    /// One of [`SHUT_REASONS`]: the `reason` of
    /// `wasmkeep_gated_answers_unknown_total`.
    pub(crate) reason: &'static str,
    text: Arc<str>,
}

/// Why a held answer could not be told: the hold ended first (a stop, a
/// move, a delete, a give-up), an upload failed for good, the hold's lease
/// ran out, or the capture started again before the boundary was
/// acknowledged.
pub(crate) const SHUT_REASONS: [&str; 4] = [
    "hold_ended",
    "upload_failed",
    "lease_lost",
    "capture_restarted",
];

impl Shut {
    fn new(reason: &'static str, text: impl AsRef<str>) -> Self {
        debug_assert!(SHUT_REASONS.contains(&reason));
        Self {
            reason,
            text: Arc::from(text.as_ref()),
        }
    }
}

impl std::fmt::Display for Shut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

/// Answers and bytes every gate of this process holds now: the gauges
/// `wasmkeep_gated_answers` and `wasmkeep_gated_answer_bytes`.
pub(crate) fn held_by_process() -> (usize, u64) {
    let p = process();
    (
        p.answers.load(Ordering::Acquire),
        p.bytes.load(Ordering::Acquire),
    )
}

/// The gate's state, in what a replica shares with its upload tasks.
#[derive(Debug)]
pub(super) struct Cell {
    marks: watch::Sender<Marks>,
    /// Per capture session, the last boundary an upload task saw land in the
    /// bucket while the hold was valid.
    open: watch::Sender<BTreeMap<u64, u64>>,
    /// Whether what the hold restored may be told (G8): no earlier hold
    /// can change it any more.
    settled_base: watch::Sender<bool>,
    shut: watch::Sender<Option<Shut>>,
    answers: AtomicUsize,
    bytes: AtomicU64,
    freed: watch::Sender<u64>,
    /// Whether the guest's connection is inside an open transaction, as
    /// the host found it after the last statement.
    transaction: AtomicBool,
}

impl Cell {
    pub(super) fn new() -> Self {
        Self {
            marks: watch::Sender::new(Marks::default()),
            open: watch::Sender::new(BTreeMap::new()),
            settled_base: watch::Sender::new(false),
            shut: watch::Sender::new(None),
            answers: AtomicUsize::new(0),
            bytes: AtomicU64::new(0),
            freed: watch::Sender::new(0),
            transaction: AtomicBool::new(false),
        }
    }

    /// A segment that ends at `boundary` is in the bucket, and its upload
    /// ended while the hold was valid: said by the task that saw it end,
    /// with the outcome it records.
    pub(super) fn opened(&self, boundary: WalBoundary) {
        self.open.send_if_modified(|open| {
            let at = open.entry(boundary.session).or_insert(0);
            let moved = *at < boundary.sequence;
            *at = (*at).max(boundary.sequence);
            moved
        });
    }

    /// A boundary was marked where the database stands (`marked`), or
    /// nothing was committed since the last one (`None`): the database
    /// holds nothing above the last boundary now.
    pub(super) fn settled(&self, marked: Option<WalBoundary>) {
        self.marks.send_modify(|m| {
            if let Some(b) = marked {
                m.last = Some((b.session, b.sequence));
            }
            if m.deleting {
                return;
            }
            m.settled += 1;
            m.dirty = false;
        });
    }

    fn shut(&self, why: &str) {
        self.shut.send_if_modified(|shut| {
            if shut.is_some() {
                return false;
            }
            *shut = Some(Shut::new("hold_ended", why));
            true
        });
    }
}

/// A hold's gate, as those who wait at it and the events that run under the
/// hold see it. It holds what the replica shares, not the replica.
#[derive(Debug, Clone)]
pub(crate) struct Gate {
    shared: Arc<Shared>,
    acked: watch::Receiver<Acked>,
    lease: LeaseView,
}

/// How often a wait looks at the hold's lease: a hold that lapsed with
/// nothing in flight has no upload left to fail.
const LEASE_LOOK: std::time::Duration = std::time::Duration::from_millis(250);

impl Gate {
    pub(super) fn new(
        shared: Arc<Shared>,
        acked: watch::Receiver<Acked>,
        lease: LeaseView,
    ) -> Self {
        Self {
            shared,
            acked,
            lease,
        }
    }

    fn cell(&self) -> &Cell {
        &self.shared.gate
    }

    /// The position of what the host takes from the guest now.
    pub(crate) fn position(&self) -> Position {
        let marks = self.cell().marks.borrow();
        if marks.dirty {
            Position::Next(marks.settled)
        } else {
            Position::At(marks.last)
        }
    }

    /// The guest's database may have changed, or a transaction may be
    /// open: what is taken from now on waits for the next boundary.
    pub(crate) fn touched(&self) {
        self.cell().marks.send_if_modified(|m| {
            let was = std::mem::replace(&mut m.dirty, true);
            !was
        });
    }

    /// Whether the guest's connection is inside an open transaction now:
    /// said by the host after each statement, and `false` when an event
    /// starts. No boundary can be marked while it is.
    pub(crate) fn transaction(&self, open: bool) {
        self.cell().transaction.store(open, Ordering::Release);
    }

    /// Whether what stands at `position` waits for a boundary that an
    /// open transaction keeps from being marked: it has none yet, and the
    /// guest is inside a transaction. It can go only after the commit.
    pub(crate) fn behind_transaction(&self, position: Position) -> bool {
        let Position::Next(n) = position else {
            return false;
        };
        let cell = self.cell();
        cell.marks.borrow().settled <= n && cell.transaction.load(Ordering::Acquire)
    }

    /// The running event asked for the actor's delete (`delete-self`):
    /// what is taken from now on waits for the reset, which is recorded
    /// after the event's last boundary.
    pub(crate) fn deleting(&self) {
        self.cell().marks.send_modify(|m| {
            m.dirty = true;
            m.deleting = true;
        });
    }

    /// Whether what is taken now waits for a reset ([`Self::deleting`]).
    pub(crate) fn is_deleting(&self) -> bool {
        self.cell().marks.borrow().deleting
    }

    /// The delete that [`Self::deleting`] waits for does not come: the start
    /// function that asked for it failed, and its instance is gone. The next
    /// boundary covers what is taken again.
    pub(crate) fn not_deleting(&self) {
        self.cell().marks.send_modify(|m| m.deleting = false);
    }

    /// The reset of the actor is in the bucket, written under this hold
    /// after a flush of all before it: the database is empty, and that is
    /// what the hold stands on from now on, as on what it restored.
    pub(crate) fn reset_recorded(&self) {
        self.base_settled();
        self.cell().marks.send_modify(|m| {
            m.last = None;
            m.settled += 1;
            m.dirty = false;
            m.deleting = false;
        });
    }

    /// What the hold restored may be told from now on (G8).
    pub(crate) fn base_settled(&self) {
        self.cell().settled_base.send_if_modified(|settled| {
            let was = std::mem::replace(settled, true);
            !was
        });
    }

    /// The hold ended, or can acknowledge nothing more: what still waits
    /// above the open position fails with `why`. The first reason stays.
    pub(crate) fn shut(&self, why: &str) {
        self.cell().shut(why);
    }

    fn covered(&self, at: At) -> bool {
        let by_task = self
            .cell()
            .open
            .borrow()
            .get(&at.0)
            .is_some_and(|s| *s >= at.1);
        by_task
            || self
                .acked
                .borrow()
                .prefixes
                .get(&at.0)
                .is_some_and(|s| *s >= at.1)
    }

    /// Whether nothing more opens: the hold ended, an upload failed, or
    /// the lease ran out.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped().is_some()
    }

    /// Why nothing more opens, if so.
    fn stopped(&self) -> Option<Shut> {
        if let Some(shut) = &*self.cell().shut.borrow() {
            return Some(shut.clone());
        }
        if let Some(stop) = &*self.shared.failure.borrow() {
            return Some(Shut::new(
                "upload_failed",
                format!("replication stopped: {}", stop.reason),
            ));
        }
        (!self.lease.is_valid()).then(|| Shut::new("lease_lost", "the hold's lease ran out"))
    }

    /// Waits until the gate is open to `position`: `Ok` once the bucket has
    /// every commit it can speak of, uploaded under this hold. `Err` once
    /// that can no longer come, or cannot be told: the caller says
    /// "unknown". What is covered goes out even if the hold ended since.
    pub(crate) async fn wait(&self, position: Position) -> Result<(), Shut> {
        let mut gate = self.clone();
        let cell = self.cell();
        let mut marks = cell.marks.subscribe();
        let mut open = cell.open.subscribe();
        let mut base = cell.settled_base.subscribe();
        let mut shut = cell.shut.subscribe();
        let mut failure = self.shared.failure.subscribe();
        let mut acked_alive = true;
        let mut at = match position {
            Position::At(at) => Some(at),
            Position::Next(_) => None,
        };
        loop {
            if at.is_none()
                && let Position::Next(n) = position
            {
                let m = marks.borrow_and_update();
                if m.settled > n {
                    at = Some(m.last);
                }
            }
            let covered = match at {
                None => false,
                Some(None) => *base.borrow_and_update(),
                Some(Some(b)) => {
                    open.borrow_and_update();
                    gate.acked.borrow_and_update();
                    self.covered(b)
                }
            };
            if covered {
                return Ok(());
            }
            shut.borrow_and_update();
            failure.borrow_and_update();
            if let Some(why) = self.stopped() {
                return Err(why);
            }
            // A capture that started again before the boundary was
            // acknowledged: nothing of that session comes any more.
            if let Some(Some(b)) = at
                && gate.acked.borrow().closed.contains(&b.0)
                && !self.covered(b)
            {
                return Err(Shut::new(
                    "capture_restarted",
                    "the capture restarted before this boundary was acknowledged",
                ));
            }
            tokio::select! {
                _ = marks.changed() => {}
                _ = open.changed() => {}
                _ = base.changed() => {}
                _ = shut.changed() => {}
                _ = failure.changed() => {}
                r = gate.acked.changed(), if acked_alive => acked_alive = r.is_ok(),
                () = tokio::time::sleep(LEASE_LOOK) => {}
            }
        }
    }

    /// Counts one answer of `bytes` in the gate, until what is returned is
    /// dropped.
    pub(crate) fn hold(&self, bytes: u64) -> HeldBytes {
        self.cell().answers.fetch_add(1, Ordering::AcqRel);
        process().answers.fetch_add(1, Ordering::AcqRel);
        let mut held = HeldBytes {
            shared: Arc::clone(&self.shared),
            bytes: 0,
        };
        held.add(bytes);
        held
    }

    /// Whether another event of the actor may end with an answer to hold
    /// (ADR 0067, section 5).
    pub(crate) fn has_room(&self) -> bool {
        let cell = self.cell();
        cell.answers.load(Ordering::Acquire) < ACTOR_ANSWERS
            && cell.bytes.load(Ordering::Acquire) < ACTOR_BYTES
            && process().bytes.load(Ordering::Acquire) < PROCESS_BYTES
    }

    /// Answers and bytes this gate holds.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, u64) {
        let cell = self.cell();
        (
            cell.answers.load(Ordering::Acquire),
            cell.bytes.load(Ordering::Acquire),
        )
    }

    /// Ends when some room was freed in this gate or in the process, or
    /// nothing more opens. Made before the look it follows
    /// ([`Self::has_room`]), so nothing freed in between is missed.
    pub(crate) fn freed(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut own = self.cell().freed.subscribe();
        let mut all = process().freed.subscribe();
        let mut shut = self.cell().shut.subscribe();
        let mut failure = self.shared.failure.subscribe();
        async move {
            tokio::select! {
                _ = own.changed() => {}
                _ = all.changed() => {}
                _ = shut.changed() => {}
                _ = failure.changed() => {}
                () = tokio::time::sleep(LEASE_LOOK) => {}
            }
        }
    }
}

/// One answer's place in its gate, and the bytes of it that wait there.
#[derive(Debug)]
pub(crate) struct HeldBytes {
    shared: Arc<Shared>,
    bytes: u64,
}

impl HeldBytes {
    /// `bytes` more wait in the gate.
    pub(crate) fn add(&mut self, bytes: u64) {
        self.bytes += bytes;
        self.shared.gate.bytes.fetch_add(bytes, Ordering::AcqRel);
        process().bytes.fetch_add(bytes, Ordering::AcqRel);
    }

    /// `bytes` left the gate.
    pub(crate) fn sub(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        if bytes == 0 {
            return;
        }
        self.bytes -= bytes;
        self.shared.gate.bytes.fetch_sub(bytes, Ordering::AcqRel);
        process().bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.shared.gate.freed.send_modify(|n| *n += 1);
        process().freed.send_modify(|n| *n += 1);
    }
}

impl Drop for HeldBytes {
    fn drop(&mut self) {
        self.sub(self.bytes);
        self.shared.gate.answers.fetch_sub(1, Ordering::AcqRel);
        process().answers.fetch_sub(1, Ordering::AcqRel);
        self.shared.gate.freed.send_modify(|n| *n += 1);
        process().freed.send_modify(|n| *n += 1);
    }
}
