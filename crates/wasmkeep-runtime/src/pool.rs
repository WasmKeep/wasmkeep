//! A resident limit shared by several mailboxes (ADR 0038, section 8): the
//! apps of one process draw their residents from one pool, sized from the
//! instance pool. Each member has a floor (by default what the explicit
//! floors leave of the limit, divided by twice the number of members
//! without one); when the pool is full, a wake-up evicts the least
//! recently active idle resident of a member above its floor, whichever
//! member that is, else one of its own member's idle residents, and waits
//! only when neither exists. An actor of any member going idle wakes the
//! waiters of every member while any wait: it may be the one to evict.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// What the pool asks of a member mailbox.
pub(crate) trait Member: Send + Sync {
    /// Residents it holds (reservations not yet returned).
    fn resident(&self) -> usize;
    /// Its least recently active idle resident not being evicted: when it
    /// was last active (ms), if any.
    fn oldest_idle(&self) -> Option<u64>;
    /// Asks that resident to hibernate.
    fn evict_oldest(&self);
    /// Slots already on their way back (evicting, or closing).
    fn returning(&self) -> usize;
    /// Its callers waiting for a slot.
    fn waiting(&self) -> usize;
    /// Wakes its waiters: a slot came back to the pool.
    fn wake(&self);
    /// Whether it is under its own cap: a slot of the pool could be its.
    fn has_room(&self) -> bool;
}

/// Which callers a waiting admission queues with (#716). Callers that
/// may wait only briefly (requests, calls, alarms, maintenance: 250 ms in
/// the server) are [`WaitClass::Prompt`]; callers that wait up to an event's
/// wall time (WebSocket opens and messages waking an actor) are
/// [`WaitClass::Patient`]. Within a class, a freed slot goes to the caller
/// that has waited longest; across classes, the prompt ones go first, and
/// at least one slot in [`PATIENT_SHARE`] goes to a patient one while both
/// wait, so neither can starve the other.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WaitClass {
    /// A caller whose wait is short: it goes ahead of patient callers.
    #[default]
    Prompt,
    /// A caller whose wait is long: it gets at least one freed slot in
    /// [`PATIENT_SHARE`] while prompt callers wait too.
    Patient,
}

/// While callers of both classes wait, at least one slot in this many goes
/// to a [`WaitClass::Patient`] one.
pub const PATIENT_SHARE: usize = 4;

/// Callers refused a slot and still waiting for one, by ticket (oldest
/// first), each with its mailbox set: the set's own, or its pool's, shared
/// by every member (#714).
pub(crate) type WaitQueue = Mutex<std::collections::BTreeMap<u64, Weak<dyn Member>>>;

/// A member, and its floor if it set one.
type Joined = (Weak<dyn Member>, Option<usize>);

/// A resident limit shared by mailboxes.
pub struct ResidentPool {
    limit: usize,
    pub(crate) used: Arc<AtomicUsize>,
    /// Callers waiting for a slot, in every member.
    waiting: AtomicUsize,
    /// Those refused a slot, in every member: a freed slot of the pool goes
    /// to the one that has waited longest.
    pub(crate) queue: WaitQueue,
    members: Mutex<Vec<Joined>>,
}

impl std::fmt::Debug for ResidentPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResidentPool")
            .field("limit", &self.limit)
            .field("used", &self.used.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl ResidentPool {
    /// A pool of `limit` residents.
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: Arc::new(AtomicUsize::new(0)),
            waiting: AtomicUsize::new(0),
            queue: Mutex::new(std::collections::BTreeMap::new()),
            members: Mutex::new(Vec::new()),
        })
    }

    /// The limit.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Residents of every member now.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::SeqCst)
    }

    pub(crate) fn join(&self, member: Weak<dyn Member>, floor: Option<usize>) {
        let mut members = self.members.lock().unwrap_or_else(|p| p.into_inner());
        members.retain(|(m, _)| m.strong_count() > 0);
        members.push((member, floor));
    }

    /// The members alive now, each with its floor.
    fn members(&self) -> Vec<(Arc<dyn Member>, usize)> {
        let mut members = self.members.lock().unwrap_or_else(|p| p.into_inner());
        members.retain(|(m, _)| m.strong_count() > 0);
        // The default floor shares what the explicit floors leave, so the
        // floors never add up to more than the limit.
        let explicit: usize = members.iter().filter_map(|(_, floor)| *floor).sum();
        let defaulted = members.iter().filter(|(_, floor)| floor.is_none()).count();
        let default = self.limit.saturating_sub(explicit) / (2 * defaulted.max(1));
        members
            .iter()
            .filter_map(|(m, floor)| Some((m.upgrade()?, floor.unwrap_or(default))))
            .collect()
    }

    /// The floor of `member` (by its address), as [`Self::make_room`]
    /// counts it: its own, or the default for the members alive now.
    pub(crate) fn floor_of(&self, member: *const ()) -> usize {
        self.members()
            .into_iter()
            .find(|(m, _)| std::ptr::eq(Arc::as_ptr(m).cast::<()>(), member))
            .map_or(0, |(_, floor)| floor)
    }

    /// Called by the member `caller` (by its address) whose wake-up found
    /// the pool full (`extra`: that caller, if it is not counted among the
    /// waiters): evicts the least recently active idle resident of a member
    /// above its floor, else the caller's own least recently active idle
    /// resident (taking nothing from another member), unless enough slots
    /// are already on their way back for the waiters. Called with no
    /// member's registry locked.
    pub(crate) fn make_room(&self, caller: *const (), extra: usize) {
        let members = self.members();
        let returning: usize = members.iter().map(|(m, _)| m.returning()).sum();
        let demand: usize = members.iter().map(|(m, _)| m.waiting()).sum::<usize>() + extra;
        if returning >= demand {
            return;
        }
        let victim = members
            .iter()
            .filter(|(m, floor)| m.resident() > *floor)
            .filter_map(|(m, _)| Some((m.oldest_idle()?, m)))
            .min_by_key(|(last, _)| *last);
        if let Some((_, m)) = victim {
            m.evict_oldest();
            return;
        }
        // No member above its floor has an idle resident (every member at
        // its floor, say): the caller may still trade one of its own idle
        // residents for the new one, rather than wait for an idle timeout.
        if let Some((m, _)) = members
            .iter()
            .find(|(m, _)| std::ptr::eq(Arc::as_ptr(m).cast::<()>(), caller))
            && m.oldest_idle().is_some()
        {
            m.evict_oldest();
        }
    }

    /// A slot came back: every member's waiters may try again.
    pub(crate) fn released(&self) {
        for (m, _) in self.members() {
            m.wake();
        }
    }

    /// A caller of a member starts waiting for a slot.
    pub(crate) fn wait_started(&self) {
        self.waiting.fetch_add(1, Ordering::SeqCst);
    }

    /// A caller of a member stops waiting for a slot.
    pub(crate) fn wait_ended(&self) {
        self.waiting.fetch_sub(1, Ordering::SeqCst);
    }

    /// An actor of a member went idle (its event ended): a waiter of any
    /// member whose wake-up found every candidate busy may evict it now,
    /// so all of them try again. Nothing is done while nobody waits, the
    /// common case after an event: one atomic read.
    pub(crate) fn went_idle(&self) {
        if self.waiting.load(Ordering::SeqCst) > 0 {
            self.released();
        }
    }
}
