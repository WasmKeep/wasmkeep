//! A resident limit shared by several mailboxes (ADR 0038, section 8): the
//! apps of one process draw their residents from one pool, sized from the
//! instance pool. Each member has a floor (by default what the explicit
//! floors leave of the limit, divided by twice the number of members
//! without one); when the pool is full, a wake-up evicts the least
//! recently active idle resident of a member above its floor, whichever
//! member that is, else one of its own member's idle residents, and waits
//! only when neither exists. An actor of any member going idle wakes the
//! waiters of every member while any wait: it may be the one to evict.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// What the pool asks of a member mailbox.
pub(crate) trait Member: Send + Sync {
    /// Last activity of the oldest idle candidate above the floor.
    fn oldest_idle(&self, floor: usize) -> Option<u64>;
    /// Rechecks the floor and marks a victim under one registry lock.
    fn evict_oldest(&self, floor: usize) -> bool;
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

/// Callers refused a slot and still waiting for one: the set's own, or its
/// pool's, shared by every member (#714).
pub(crate) type WaitQueue = Mutex<Waiters>;

/// Callers refused a slot, per class, by ticket (oldest first), each with
/// its mailbox set; and how the last slots were shared between the
/// classes.
#[derive(Default)]
pub(crate) struct Waiters {
    prompt: BTreeMap<u64, Weak<dyn Member>>,
    patient: BTreeMap<u64, Weak<dyn Member>>,
    /// Slots taken by prompt callers in a row while patient ones waited.
    /// It may stay above zero after the last patient caller leaves (out of
    /// time) and before the next prompt one takes a slot: a patient caller
    /// that comes then may take the next slot a little early. Harmless.
    streak: usize,
}

impl Waiters {
    fn class(&self, class: WaitClass) -> &BTreeMap<u64, Weak<dyn Member>> {
        match class {
            WaitClass::Prompt => &self.prompt,
            WaitClass::Patient => &self.patient,
        }
    }

    pub(crate) fn insert(&mut self, class: WaitClass, ticket: u64, member: Weak<dyn Member>) {
        match class {
            WaitClass::Prompt => self.prompt.insert(ticket, member),
            WaitClass::Patient => self.patient.insert(ticket, member),
        };
    }

    pub(crate) fn remove(&mut self, class: WaitClass, ticket: u64) {
        match class {
            WaitClass::Prompt => self.prompt.remove(&ticket),
            WaitClass::Patient => self.patient.remove(&ticket),
        };
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.prompt.is_empty() && self.patient.is_empty()
    }

    /// Whether `free` slots all go to callers ahead of the caller of
    /// `class` with `ticket` (queued or not), skipping those whose set is
    /// at its own cap. `holding`: the caller's set (by its address) if the
    /// caller holds one of the `free` slots, so its set has room for one
    /// of them whatever its count says. The slots are handed out in turn as [`Self::took`]
    /// records them: to the oldest prompt caller, except that after
    /// `PATIENT_SHARE - 1` prompt ones in a row the oldest patient caller
    /// takes the next; a class with nobody left gives its turn to the
    /// other. Every caller woken computes the same order from the same
    /// queue, so no dispatcher is needed. Looks at `free` callers at most,
    /// plus those it skips: callers whose set is at its own cap, under
    /// this queue's lock (a pool's, for every member). Those are bounded by
    /// the callers waiting, not by `free`; a follow-up may stop at a set
    /// already seen at its cap.
    pub(crate) fn ahead(
        &self,
        class: WaitClass,
        ticket: u64,
        free: usize,
        holding: Option<*const ()>,
    ) -> bool {
        let room = |member: &Weak<dyn Member>| {
            member.upgrade().is_some_and(|m| {
                m.has_room()
                    || holding.is_some_and(|set| std::ptr::eq(Arc::as_ptr(&m).cast::<()>(), set))
            })
        };
        let other_class = match class {
            WaitClass::Prompt => WaitClass::Patient,
            WaitClass::Patient => WaitClass::Prompt,
        };
        let mut own = self
            .class(class)
            .range(..ticket)
            .filter(|(_, member)| room(member));
        let mut other = self
            .class(other_class)
            .values()
            .filter(|member| room(member))
            .peekable();
        let mut streak = self.streak;
        for _ in 0..free {
            let patient_turn = streak + 1 >= PATIENT_SHARE;
            let taker = if (patient_turn == (class == WaitClass::Patient)) || other.peek().is_none()
            {
                // This class's turn: the next caller ahead, or this one.
                if own.next().is_none() {
                    return false;
                }
                class
            } else {
                other.next();
                other_class
            };
            streak = match taker {
                WaitClass::Prompt => streak.saturating_add(1),
                WaitClass::Patient => 0,
            };
        }
        true
    }

    /// The caller of `class` with `ticket` took a slot: it leaves the
    /// queue, and the share between the classes moves on.
    pub(crate) fn took(&mut self, class: WaitClass, ticket: u64) {
        self.remove(class, ticket);
        self.streak = match class {
            WaitClass::Prompt if !self.patient.is_empty() => self.streak.saturating_add(1),
            _ => 0,
        };
    }
}

/// A member, and its floor if it set one.
type Joined = (Weak<dyn Member>, Option<usize>);

/// A resident limit shared by mailboxes.
pub struct ResidentPool {
    limit: usize,
    pub(crate) used: Arc<AtomicUsize>,
    /// Callers waiting for a slot, in every member.
    waiting: AtomicUsize,
    /// Those refused a slot, in every member: a freed slot of the pool goes
    /// to the one that has waited longest, of the class whose turn it is.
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
            queue: Mutex::new(Waiters::default()),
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
            .filter_map(|(m, floor)| Some((m.oldest_idle(*floor)?, m, *floor)))
            .min_by_key(|(last, _, _)| *last);
        if let Some((_, m, floor)) = victim {
            if !m.evict_oldest(floor) {
                // The candidate changed during the scan. Another member
                // may still have an idle resident, with no wake-up due.
                self.released();
            }
            return;
        }
        // No member above its floor has an idle resident (every member at
        // its floor, say): the caller may still trade one of its own idle
        // residents for the new one, rather than wait for an idle timeout.
        if let Some((m, _)) = members
            .iter()
            .find(|(m, _)| std::ptr::eq(Arc::as_ptr(m).cast::<()>(), caller))
        {
            m.evict_oldest(0);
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
