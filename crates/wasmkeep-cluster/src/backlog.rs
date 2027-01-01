//! The owner's backlog in a tenure with a witness ([ADR 0046]): the
//! segments the witness was asked to hold that the bucket does not hold
//! yet, in order, uploaded one at a time.
//!
//! This is the owner's side as rules over the hold cell
//! ([`crate::hold_cell`]), with no network and no clock of its own, so the
//! server and the simulation drive the same code:
//!
//! - a segment is [`Queue::push`]ed before it is sent to the witness and to
//!   the bucket, in transaction order;
//! - when the witness answers, [`Queue::answered`] decides: acknowledged
//!   at this level only if the witness answered "held", the level has not
//!   ended, the backlog counting this segment is within its bounds, **and**
//!   the hold is still valid, checked under the hold cell's lock **after**
//!   the round trip. Then the hold's acknowledged head moves to the
//!   segment (the recorded head of ADR 0035 advances at the witness's
//!   answer, because that is the acknowledgement);
//! - a write that was not acknowledged waits: [`Queue::recheck`] judges it
//!   again whenever the backlog shrinks, until it is acknowledged or its
//!   own segment lands;
//! - when the bucket answers for the oldest segment, [`Queue::landed`]
//!   drops it: a segment not acknowledged yet is acknowledged there, as a
//!   strict write is, and an empty backlog marks the hold drained, so its
//!   release drops the witness (rule 5). Both under the queue's lock,
//!   which every caller holds around these calls (the queue lock first,
//!   then the hold cell's), so no acknowledgement slips between "empty"
//!   and "drained";
//! - a segment that reached the bucket without the witness holding it (it
//!   answered "no room", the segment was too large to send, a reset or a
//!   first snapshot went to the bucket alone) leaves the witness's head
//!   behind the next append's parent: the witness is owed a `landed` at
//!   that position, which the owner sends before its next append
//!   ([`Queue::take_owed`]) while the level lasts. A landing of a segment
//!   the witness held is told when it can be, at no write's expense, after
//!   the level ended too;
//! - once the level ended no append follows, so a landing still owed is
//!   told like the others ([`Queue::take_owed_after_end`]): the witness may
//!   hold that segment all the same (its answer was late, or lost), and
//!   would keep it for good. The end of the hold tells the last landing
//!   once more ([`Queue::bucket_head`]), for the ones that were lost;
//! - a level that ended can come back (ADR 0046, the holder's second
//!   write): on the same store once it was told where the bucket is
//!   ([`Queue::resume`]), or on the store a rewritten record names
//!   ([`Queue::renamed`]). Both only with every segment queued in the
//!   bucket, and never while a rewrite of the record is unresolved. Each
//!   raises the backlog's naming number ([`Queue::naming`]): an answer
//!   asked under an earlier number neither acknowledges nor ends the level
//!   ([`Queue::answered_under`]).
//!
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use crate::hold_cell::{self, Late};
use crate::node_lease::Hold;
use crate::recorded_head::Position;
use crate::witness::{Backlog, Decision, Owner, Patience, WitnessReply};

/// A deliberately broken variant of the rules, for the simulation's
/// mutation tests only (simulation builds).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fault {
    /// The real code.
    #[default]
    None,
    /// The hold is marked drained at every acknowledgement on the witness,
    /// so a release with a backlog writes neither field.
    CompleteWithBacklog,
    /// The acknowledged head moves only when a segment lands, never at the
    /// witness's answer.
    HeadAtLanding,
    /// The witness is never told, before the next append, of a segment
    /// that reached the bucket without it.
    OwedDropped,
    /// A level comes back, and a record is written again, with segments
    /// still queued.
    WithBacklog,
    /// A level comes back while a rewrite of the record is unresolved.
    LevelDuringAttempt,
    /// An answer asked under an earlier naming number is taken as one of
    /// this level.
    NamingUnchecked,
    /// What is kept of a hold that ended has the writes that were not
    /// acknowledged too.
    FreezeWhole,
}

/// Why a level does not come back now, or a record is not written again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotNow {
    /// Segments are still queued, or the uploads stopped: acknowledged
    /// writes may be on the witness only.
    Backlog,
    /// The level has not ended.
    LevelOn,
    /// The bucket's head moved since the store was told where it is: the
    /// next append would not follow the store's head.
    Moved,
    /// A rewrite of the record is unresolved: the record may name either
    /// store.
    Unresolved,
    /// The hold names no witness, ended, or is no longer valid.
    Late,
}

/// One segment of the backlog.
#[derive(Debug)]
struct Entry<T> {
    txid: u64,
    /// The position the hold's head takes when it is acknowledged.
    position: Position,
    bytes: usize,
    queued_ms: u64,
    /// The witness's answer, once it came.
    reply: Option<WitnessReply>,
    acknowledged: bool,
    payload: T,
}

/// What [`Queue::landed`] did.
#[derive(Debug)]
pub struct Landed<T> {
    /// The segment was acknowledged at its landing (the witness had not
    /// answered for it, or not within the bounds).
    pub acknowledged: bool,
    /// The witness answered "held" for it: it may be told of the landing
    /// whenever (otherwise the landing is owed, [`Queue::take_owed`]).
    pub held: bool,
    /// The backlog is empty now.
    pub empty: bool,
    /// What was queued with the segment.
    pub payload: T,
}

/// The backlog of one tenure with a witness. `T` is what the caller keeps
/// with each segment (its key and bytes on a node).
#[derive(Debug)]
pub struct Queue<T> {
    entries: VecDeque<Entry<T>>,
    owner: Owner,
    stopped: Option<String>,
    /// Segments that landed once the hold could no longer acknowledge
    /// them: their writes are never acknowledged.
    refused: std::collections::BTreeSet<u64>,
    /// The newest segment that reached the bucket without the witness
    /// holding it, not told yet.
    owed: Option<u64>,
    /// The newest segment of this tenure the bucket is known to hold.
    bucket_head: Option<u64>,
    /// The hold is not drained since an acknowledgement on the witness, as its
    /// cell says, and as it stays once the hold ended ([`Self::leaves_tail`]).
    tail: bool,
    /// The newest segment that the witness was asked to hold.
    asked: Option<u64>,
    /// The hold ended with a segment queued that the witness was asked to hold
    /// and that was not acknowledged ([`Self::leaves_more`]).
    more: bool,
    /// Raised each time the level comes back.
    naming: u64,
    #[cfg(madsim)]
    fault: Fault,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Queue<T> {
    /// An empty backlog, the level on.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            owner: Owner::default(),
            stopped: None,
            refused: std::collections::BTreeSet::new(),
            owed: None,
            bucket_head: None,
            tail: false,
            asked: None,
            more: false,
            naming: 0,
            #[cfg(madsim)]
            fault: Fault::None,
        }
    }

    /// As patient as `patience` with the witness and the bucket.
    #[must_use]
    pub fn with_patience(mut self, patience: Patience) -> Self {
        self.owner = Owner::new(patience);
        self
    }

    /// The broken variant `fault` (simulation builds).
    #[cfg(madsim)]
    #[must_use]
    pub fn with_fault(mut self, fault: Fault) -> Self {
        self.fault = fault;
        self
    }

    /// Whether the level ended for this tenure: a witness that did not
    /// answer within a second, or answered with an error (ADR 0046,
    /// section 3.2). Every later write waits for the bucket.
    pub fn level_ended(&self) -> bool {
        self.owner.ended()
    }

    /// Why the uploads stopped, if they did: replication failed, and the
    /// actor is to be given up with its backlog on the witness.
    pub fn stopped(&self) -> Option<&str> {
        self.stopped.as_deref()
    }

    /// Stops the uploads for `reason`; the first reason is kept.
    pub fn stop(&mut self, reason: impl Into<String>) {
        self.stopped.get_or_insert_with(|| reason.into());
    }

    /// Takes the queue from a hold that ended, for good: its acknowledged
    /// segments, in order, and the last of the tenure that the bucket is
    /// known to hold ([`crate::owner_tail`]). Cut at the first segment that
    /// was not acknowledged: no later one can have been, since a store holds
    /// a segment only after the one before, and nothing lands out of order.
    /// The rest is dropped here, with whatever its payload keeps.
    pub fn freeze(&mut self, reason: impl Into<String>) -> (Option<u64>, Vec<T>) {
        self.stop(reason);
        let entries = std::mem::take(&mut self.entries);
        let asked = self.asked;
        self.more = entries
            .iter()
            .any(|e| !e.acknowledged && asked.is_some_and(|asked| e.txid <= asked));
        debug_assert!(
            entries
                .iter()
                .skip_while(|e| e.acknowledged)
                .all(|e| !e.acknowledged),
            "an acknowledged segment after one that is not"
        );
        #[cfg(madsim)]
        let whole = self.fault == Fault::FreezeWhole;
        #[cfg(not(madsim))]
        let whole = false;
        let kept = entries
            .into_iter()
            .take_while(|e| e.acknowledged || whole)
            .map(|e| e.payload)
            .collect();
        (self.bucket_head, kept)
    }

    /// Whether the release of a hold that ends now names its witness as a tail
    /// (rule 5), and of one that ended, whether it does: an upload that lands
    /// after that leaves the record as it is.
    pub fn leaves_tail(&self) -> bool {
        self.tail
    }

    /// The witness is about to be asked to hold segment `txid`, which is queued:
    /// said under the lock that queued it, so that a hold that ends meanwhile
    /// knows of it.
    pub fn asking(&mut self, txid: u64) {
        self.asked = self.asked.max(Some(txid));
    }

    /// Of a hold that ended ([`Self::freeze`]): whether its witness may hold a
    /// write that was never acknowledged, and that is not in what was kept. It
    /// was asked to hold a segment that was still queued then; its answer was no
    /// acknowledgement, came too late, or never.
    pub fn leaves_more(&self) -> bool {
        self.more
    }

    /// Marks the hold drained. Not one that ended ([`Late`]): its release has
    /// what was true then.
    fn mark_drained(&mut self, cell: &Mutex<Option<Hold>>) {
        if hold_cell::drained(cell).is_ok() {
            self.tail = false;
        }
    }

    /// Whether the bucket holds every segment queued.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The segments queued.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// The backlog at `now_ms` (the caller's monotonic clock): its bytes
    /// and the age of its oldest segment.
    pub fn bounds(&self, now_ms: u64) -> Backlog {
        Backlog {
            bytes: self.entries.iter().map(|e| e.bytes).sum(),
            oldest_age: Duration::from_millis(
                self.entries
                    .front()
                    .map_or(0, |e| now_ms.saturating_sub(e.queued_ms)),
            ),
        }
    }

    /// Queues segment `txid`, which moves the hold's head to `position`
    /// once acknowledged, `bytes` long, at `now_ms`. Segments are queued
    /// in transaction order, each once.
    pub fn push(&mut self, txid: u64, position: Position, bytes: usize, now_ms: u64, payload: T) {
        debug_assert!(
            self.entries.back().is_none_or(|e| e.txid < txid),
            "segments are queued in order"
        );
        self.entries.push_back(Entry {
            txid,
            position,
            bytes,
            queued_ms: now_ms,
            reply: None,
            acknowledged: false,
            payload,
        });
    }

    /// The oldest segment, the next to upload.
    pub fn front(&self) -> Option<(u64, &T)> {
        self.entries.front().map(|e| (e.txid, &e.payload))
    }

    /// Whether segment `txid` is still queued (not landed).
    pub fn holds(&self, txid: u64) -> bool {
        self.entries.iter().any(|e| e.txid == txid)
    }

    /// The backlog's naming number: raised each time the level comes back
    /// ([`Self::resume`], [`Self::renamed`]). A caller reads it when it
    /// asks the witness, and gives it back with the answer
    /// ([`Self::answered_under`]).
    pub fn naming(&self) -> u64 {
        self.naming
    }

    /// Whether every segment queued is in the bucket and the uploads go
    /// on: nothing this tenure acknowledged is on its witness only.
    pub fn settled(&self) -> bool {
        #[cfg(madsim)]
        if self.fault == Fault::WithBacklog {
            return self.stopped.is_none();
        }
        self.entries.is_empty() && self.stopped.is_none()
    }

    /// Whether the hold may write its record again now (ADR 0046): only
    /// with the level off and every segment queued in the bucket. The
    /// caller keeps this backlog's lock until the hold recorded its
    /// attempt ([`hold_cell::rewriting`]).
    ///
    /// # Errors
    /// [`NotNow::LevelOn`] or [`NotNow::Backlog`].
    pub fn rewritable(&self) -> Result<(), NotNow> {
        if !self.owner.ended() {
            return Err(NotNow::LevelOn);
        }
        if !self.settled() {
            return Err(NotNow::Backlog);
        }
        Ok(())
    }

    /// Ends the level on purpose: its witness is leaving (it is asked to
    /// drain, or withdrew the word) or answers as another store. Every later write waits for the bucket, as
    /// after a witness that did not answer.
    pub fn end_level(&mut self) {
        self.owner.end();
    }

    /// [`Self::answered`] for an answer asked under naming number
    /// `naming`. One of an earlier number was asked of a level that ended
    /// since: it neither acknowledges nor ends the level that came back.
    /// Its write waits for its landing, or was acknowledged there.
    #[allow(clippy::too_many_arguments)]
    pub fn answered_under(
        &mut self,
        naming: u64,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        txid: u64,
        reply: WitnessReply,
        elapsed: Duration,
        now_ms: u64,
    ) -> Decision {
        let stale = naming != self.naming;
        #[cfg(madsim)]
        let stale = stale && self.fault != Fault::NamingUnchecked;
        if stale {
            return match self.index(txid) {
                Some(_) => Decision::Wait,
                None => self.after_landing(txid, Decision::Bucket),
            };
        }
        self.answered(cell, valid, txid, reply, elapsed, now_ms)
    }

    /// The level comes back on the store the record names throughout
    /// (ADR 0046, a resume), which was just told the bucket holds the
    /// tenure up to `told` (`None`: nothing of this tenure landed, and it
    /// was told the hold's head of an earlier generation) and answered
    /// under its id. Under `cell`'s lock with `valid` checked there.
    /// The new naming number.
    ///
    /// # Errors
    /// [`NotNow`]: the level has not ended, segments are queued or the
    /// uploads stopped, the bucket's head moved past `told` (the store's
    /// head would not be the next append's parent), the hold names no
    /// witness, ended or is not valid, or a rewrite of its record is
    /// unresolved.
    pub fn resume(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        told: Option<u64>,
    ) -> Result<u64, NotNow> {
        if !self.owner.ended() {
            return Err(NotNow::LevelOn);
        }
        if self.bucket_head != told {
            return Err(NotNow::Moved);
        }
        self.reopen(cell, valid)
    }

    /// The level starts on the store a rewritten record names (ADR 0046):
    /// the hold took the new record ([`hold_cell::renamed`]), and nothing
    /// of the tenure is on that store. Under `cell`'s lock with `valid`
    /// checked there. The new naming number.
    ///
    /// # Errors
    /// [`NotNow`], as [`Self::resume`] but for the bucket's head: a store
    /// that holds nothing of the tenure takes any parent.
    pub fn renamed(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
    ) -> Result<u64, NotNow> {
        self.reopen(cell, valid)
    }

    fn reopen(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
    ) -> Result<u64, NotNow> {
        if !self.settled() {
            return Err(NotNow::Backlog);
        }
        {
            let guard = cell
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(hold) = guard.as_ref() else {
                return Err(NotNow::Late);
            };
            if !valid() || hold.head.acknowledged.is_none() {
                return Err(NotNow::Late);
            }
            let peers = &hold.head.peers;
            let unresolved = peers.rewrite.is_some();
            #[cfg(madsim)]
            let unresolved = unresolved && self.fault != Fault::LevelDuringAttempt;
            if unresolved {
                return Err(NotNow::Unresolved);
            }
            if peers.witness.is_none() || peers.tail.is_some() {
                return Err(NotNow::Late);
            }
        }
        self.owner.restart();
        // The store was told where the bucket is: nothing is owed.
        self.owed = None;
        self.naming += 1;
        Ok(self.naming)
    }

    /// The witness answered `reply` for segment `txid`, `elapsed` after it
    /// was asked. Decides the write's acknowledgement (see the module's
    /// documentation): [`Decision::PeerHeld`] acknowledged now, under
    /// `cell`'s lock with `valid` checked there; [`Decision::Bucket`] its
    /// segment already landed, and was acknowledged then;
    /// [`Decision::Wait`] not yet; [`Decision::Invalid`] the hold may no
    /// longer acknowledge anything.
    pub fn answered(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        txid: u64,
        reply: WitnessReply,
        elapsed: Duration,
        now_ms: u64,
    ) -> Decision {
        let Some(i) = self.index(txid) else {
            // Landed first: the answer still ends the level if it was
            // missing or an error.
            let bounds = self.bounds(now_ms);
            let decision = self.owner.decide(reply, elapsed, true, bounds, true);
            return self.after_landing(txid, decision);
        };
        self.entries[i].reply = Some(reply);
        self.decide(cell, valid, i, reply, elapsed, now_ms)
    }

    /// Judges segment `txid` again, after the backlog changed: its
    /// witness's answer stands, its time does not count again.
    pub fn recheck(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        txid: u64,
        now_ms: u64,
    ) -> Decision {
        let Some(i) = self.index(txid) else {
            return self.after_landing(txid, Decision::Bucket);
        };
        let reply = self.entries[i].reply.unwrap_or(WitnessReply::Pending);
        self.decide(cell, valid, i, reply, Duration::ZERO, now_ms)
    }

    /// The decision for a write whose segment left the backlog: acknowledged
    /// at its landing, unless that landing found the hold unable to.
    fn after_landing(&self, txid: u64, decision: Decision) -> Decision {
        if self.refused.contains(&txid) {
            Decision::Invalid
        } else {
            decision
        }
    }

    fn index(&self, txid: u64) -> Option<usize> {
        self.entries.iter().position(|e| e.txid == txid)
    }

    fn decide(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        i: usize,
        reply: WitnessReply,
        elapsed: Duration,
        now_ms: u64,
    ) -> Decision {
        if self.entries[i].acknowledged {
            return Decision::PeerHeld;
        }
        let bounds = self.bounds(now_ms);
        // Validity is not judged here: it is checked below, under the
        // hold cell's lock, after the round trip.
        let decision = self.owner.decide(reply, elapsed, true, bounds, false);
        if decision != Decision::PeerHeld {
            return decision;
        }
        let advance = Some(self.entries[i].position);
        #[cfg(madsim)]
        let advance = advance.filter(|_| self.fault != Fault::HeadAtLanding);
        match hold_cell::acknowledge_on_witness(cell, valid, advance) {
            Ok(()) => {
                self.entries[i].acknowledged = true;
                self.tail = true;
                #[cfg(madsim)]
                if self.fault == Fault::CompleteWithBacklog {
                    self.mark_drained(cell);
                }
                Decision::PeerHeld
            }
            Err(Late) => Decision::Invalid,
        }
    }

    /// The bucket holds segment `txid`, the oldest: it leaves the backlog.
    /// Not acknowledged yet, it is acknowledged now under `cell`'s lock
    /// with `valid` checked there ([`Late`] otherwise: the write is not
    /// acknowledged, and the segment is the bucket's all the same). An
    /// empty backlog marks the hold drained. `None` if `txid` is not the
    /// oldest segment queued.
    ///
    /// # Errors
    /// [`Late`]: the segment was not acknowledged, and the hold may no
    /// longer acknowledge it.
    pub fn landed(
        &mut self,
        cell: &Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        txid: u64,
    ) -> Option<Result<Landed<T>, Late>> {
        if self.entries.front()?.txid != txid {
            return None;
        }
        let entry = self.entries.pop_front()?;
        self.bucket_head = self.bucket_head.max(Some(txid));
        let held = entry.reply == Some(WitnessReply::Held);
        if !held {
            self.owe(txid);
        }
        let at_landing = !entry.acknowledged;
        #[cfg(madsim)]
        let at_landing = at_landing || self.fault == Fault::HeadAtLanding;
        let acknowledged = if at_landing {
            hold_cell::acknowledge(cell, valid, Some(entry.position))
        } else {
            hold_cell::reached_the_bucket(cell, entry.position);
            Ok(())
        };
        if acknowledged.is_err() {
            self.refused.insert(txid);
        }
        let empty = self.entries.is_empty();
        if empty {
            self.mark_drained(cell);
        }
        Some(acknowledged.map(|()| Landed {
            acknowledged: at_landing,
            held,
            empty,
            payload: entry.payload,
        }))
    }

    /// Segment `txid` reached the bucket alone, acknowledged there with
    /// nothing on the witness (a reset, a first snapshot): the witness is
    /// owed its landing before the next append.
    pub fn bypassed(&mut self, txid: u64) {
        self.bucket_head = self.bucket_head.max(Some(txid));
        self.owe(txid);
    }

    /// Owed after the level ended too: the witness may hold a segment whose
    /// answer was late or lost, and drops it only when told.
    fn owe(&mut self, txid: u64) {
        self.owed = Some(self.owed.map_or(txid, |o| o.max(txid)));
    }

    /// The landing the witness is owed once the level ended, taken: no
    /// append follows, so the caller tells it in the background, as it
    /// tells the landing of a segment the witness held. `None` while the
    /// level lasts (it is told before the next append then).
    pub fn take_owed_after_end(&mut self) -> Option<u64> {
        if self.owner.ended() {
            self.owed.take()
        } else {
            None
        }
    }

    /// The newest segment of this tenure the bucket is known to hold, if
    /// any landed: what the end of the hold tells the witness once more.
    pub fn bucket_head(&self) -> Option<u64> {
        self.bucket_head
    }

    /// The landing the witness is owed before the next append, taken: the
    /// caller tells it (`landed` at this transaction of its generation)
    /// before it sends the append, or ends the level if it cannot.
    pub fn take_owed(&mut self) -> Option<u64> {
        let owed = self.owed.take();
        #[cfg(madsim)]
        let owed = owed.filter(|_| self.fault != Fault::OwedDropped);
        owed
    }

    /// Marks the hold drained if the backlog is empty: after a write
    /// acknowledged by the bucket alone (a reset, the first snapshot), or
    /// when the tenure starts with nothing queued.
    pub fn drained_if_empty(&mut self, cell: &Mutex<Option<Hold>>) {
        if self.entries.is_empty() {
            self.mark_drained(cell);
        }
    }
}

#[cfg(test)]
mod tests;
