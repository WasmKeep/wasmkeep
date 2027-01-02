//! The gate of a `gated` hold (ADR 0067): what leaves the actor waits here
//! until the segment that covers it is in the bucket, uploaded while the hold
//! was valid.
//!
//! - A **position** is the last boundary at the moment the host takes
//!   something from the guest ([`Gate::position`]). While the guest's
//!   database may hold what no boundary covers yet (a statement ran since the
//!   last one, a transaction is open), it is the next boundary
//!   ([`Position::Next`]): the first one settled from then on, however late
//!   a wait looks.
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
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::watch;
use wasmkeep_storage::wal::WalBoundary;

use super::batched::{Acked, Shared};
use crate::cluster::LeaseView;

mod room;
#[cfg(any(test, feature = "test-hooks"))]
pub use room::Limits;
pub(crate) use room::{Place, PlaceAsked, Room};

/// What an event has before it starts, and while it runs: room for a small
/// answer, or for the host's words if it fails (ADR 0067, amendment of
/// 2027-01-01, rule 2).
pub(crate) const PLACE_BYTES: u64 = 4 << 10;
/// Room that one frame of a body is read into: the most that a guest writes
/// at once.
pub(crate) const FRAME_BYTES: u64 = 32 << 10;
/// Bytes of one body in the gate; past it the guest waits in its write.
pub(crate) const BODY_BYTES: u64 = 1 << 20;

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
    /// The boundaries settled, oldest first, each with the count of the
    /// last time it was: for a wait that looks late. Those that the bucket
    /// has are left out, but for the newest.
    passed: VecDeque<(u64, Option<At>)>,
    /// The guest's database may hold what `last` does not cover.
    dirty: bool,
    /// The event asked for the actor's delete: what is taken from now on
    /// speaks of it, and waits until the reset is in the bucket
    /// ([`Gate::reset_recorded`]), past the boundaries settled meanwhile.
    deleting: bool,
}

/// The most boundaries a gate remembers: as many as an actor may have
/// answers. A wait older than all of them takes the oldest, which covers it.
const PASSED: usize = 1024;

impl Marks {
    /// `last` is settled once more.
    fn settle(&mut self) {
        self.settled += 1;
        self.dirty = false;
        match self.passed.back_mut() {
            Some((count, at)) if *at == self.last => *count = self.settled,
            _ => self.passed.push_back((self.settled, self.last)),
        }
        if self.passed.len() > PASSED {
            self.passed.pop_front();
        }
    }

    /// The first boundary settled after `n` times, if there is one yet.
    fn first_after(&self, n: u64) -> Option<Option<At>> {
        let first = self.passed.partition_point(|(count, _)| *count <= n);
        self.passed.get(first).map(|(_, at)| *at)
    }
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
    /// The actor's part of the process's room.
    own: Arc<room::Own>,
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
            own: Arc::default(),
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
        let open = self.open.borrow();
        self.marks.send_modify(|m| {
            if let Some(b) = marked {
                m.last = Some((b.session, b.sequence));
            }
            if m.deleting {
                return;
            }
            m.settle();
            let has = |at: &Option<At>| {
                at.is_some_and(|(session, n)| open.get(&session).is_some_and(|o| *o >= n))
            };
            while m.passed.get(1).is_some_and(|(_, at)| has(at)) {
                m.passed.pop_front();
            }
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

    /// Whether what stands at `position` waits for a reset that only the
    /// end of the running event can bring: it was taken after the event
    /// asked for the actor's delete.
    pub(crate) fn behind_delete(&self, position: Position) -> bool {
        let Position::Next(n) = position else {
            return false;
        };
        let marks = self.cell().marks.borrow();
        marks.deleting && marks.settled <= n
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
            m.settle();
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
    #[cfg(test)]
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
                at = marks.borrow_and_update().first_after(n);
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

    /// Ends once nothing more opens ([`Self::stopped`]), with why.
    pub(crate) fn stops(&self) -> impl Future<Output = Shut> + Send + 'static {
        let gate = self.clone();
        async move {
            let mut shut = gate.cell().shut.subscribe();
            let mut failure = gate.shared.failure.subscribe();
            loop {
                shut.borrow_and_update();
                failure.borrow_and_update();
                if let Some(why) = gate.stopped() {
                    return why;
                }
                tokio::select! {
                    _ = shut.changed() => {}
                    _ = failure.changed() => {}
                    () = tokio::time::sleep(LEASE_LOOK) => {}
                }
            }
        }
    }

    /// A place of `bytes` for one answer, if there is room now and nobody
    /// waits for it. With room free this is all that an event of a gated
    /// hold does for its place.
    pub(crate) fn try_place(&self, bytes: u64) -> Option<Place> {
        Room::process().try_place(&self.cell().own, bytes)
    }

    /// A place of `bytes` for one answer, in the order asked.
    pub(crate) fn ask_place(&self, bytes: u64, at: &'static str) -> PlaceAsked {
        Room::process().ask(&self.cell().own, bytes, at)
    }

    /// Answers and bytes that this gate has given room to.
    #[cfg(test)]
    pub(crate) fn taken(&self) -> (usize, u64) {
        self.cell().own.taken()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn boundary(session: u64, sequence: u64) -> WalBoundary {
        WalBoundary {
            session,
            sequence,
            offset: 0,
            commit: 0,
            distinct_pages: 0,
            estimated_bytes: 0,
        }
    }

    fn after(cell: &Cell, n: u64) -> Option<Option<At>> {
        cell.marks.borrow().first_after(n)
    }

    #[test]
    fn the_next_boundary_is_the_first_settled_after_it() {
        let cell = Cell::new();
        assert_eq!(after(&cell, 0), None);
        cell.settled(None);
        cell.settled(Some(boundary(1, 1)));
        // Nothing committed since: the same boundary, settled once more.
        cell.settled(None);
        cell.settled(Some(boundary(1, 2)));
        let found: Vec<_> = (0..5).map(|n| after(&cell, n)).collect();
        let (one, two) = (Some(Some((1, 1))), Some(Some((1, 2))));
        assert_eq!(found, [Some(None), one, one, two, None]);
    }

    #[test]
    fn what_the_bucket_has_is_forgotten_but_for_the_newest() {
        let cell = Cell::new();
        for n in 1..=5 {
            cell.settled(Some(boundary(1, n)));
        }
        cell.opened(boundary(1, 3));
        cell.settled(Some(boundary(1, 6)));
        let kept: Vec<_> = cell
            .marks
            .borrow()
            .passed
            .iter()
            .map(|(_, at)| *at)
            .collect();
        assert_eq!(kept, [3, 4, 5, 6].map(|n| Some((1, n))));
        // One that was forgotten finds the newest that the bucket has; one
        // that is not in the bucket finds itself.
        assert_eq!(after(&cell, 0), Some(Some((1, 3))));
        assert_eq!(after(&cell, 3), Some(Some((1, 4))));
    }

    #[test]
    fn a_gate_that_forgets_gives_a_later_boundary_never_an_earlier_one() {
        let cell = Cell::new();
        let all = PASSED as u64 + 10;
        for n in 1..=all {
            cell.settled(Some(boundary(1, n)));
        }
        assert_eq!(cell.marks.borrow().passed.len(), PASSED);
        for n in 0..all {
            let found = after(&cell, n).flatten().expect("one was settled after it");
            assert!(found.1 > n, "{n} found {found:?}");
        }
        assert_eq!(after(&cell, all), None);
    }

    #[test]
    fn a_delete_is_waited_for_past_the_boundaries_before_it() {
        let cell = Cell::new();
        cell.settled(Some(boundary(1, 1)));
        cell.marks.send_modify(|m| m.deleting = true);
        cell.settled(Some(boundary(1, 2)));
        assert_eq!(after(&cell, 1), None, "the boundary before the reset");
    }
}
