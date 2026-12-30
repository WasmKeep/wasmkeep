//! The hold cell as the home of a hold's acknowledged head ([ADR 0035],
//! section 2): acknowledgement and ending take the same short synchronous
//! lock, so an ending hold freezes every acknowledgement that won the race
//! and refuses every later one. No await belongs under it.
//!
//! The server keeps each live hold in an `Arc<Mutex<Option<Hold>>>`; the
//! simulations drive these same functions. A hold's head starts
//! unverified ([`HoldHead::acknowledged`] is `None`) and becomes known
//! once its restore is verified ([`verify`]); from then on each durable
//! upload advances it ([`acknowledge`] with a position), while an upload
//! that does not move the database position (a periodic snapshot, the
//! snapshot after a reset) only checks validity ([`acknowledge`] with
//! none). Ending ([`end`]) takes the hold, head included, out of the
//! cell: what a release, a park or a pending release then carries.
//!
//! The hold also carries what [ADR 0046]'s second amendment asks of it
//! ([`Peers`]): the witness of its tenure, the tail it acquired, whether
//! it resolved that tail ([`resolved`]) and whether its backlog on the
//! witness is empty ([`drained`]). Its release writes the record those
//! say ([`crate::node_lease::Owners::release`]).
//!
//! A hold may also write its own record a second time, at the same
//! generation, to name another witness or none ([ADR 0046], the holder's
//! second write): [`rewriting`] records what it is about to write,
//! [`rewrite_sending`] marks it sent, [`renamed`] takes the new record
//! once its write is known to have landed, and [`rewrite_dropped`] forgets
//! an attempt nothing was sent for. The same write anchors what the hold
//! restored ([`anchoring`], ADR 0068). [`Named`] is what the tenure has
//! written so far: a tenure never writes a record it wrote before.
//!
//! [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::sync::Mutex;

use crate::lease::Version;
use crate::node_lease::Hold;
use crate::recorded_head::{Position, StoreId, Tail, Witness};

/// How many stores one tenure may name. A tenure that has named this many
/// names no other: it stays as it is.
pub const NAMINGS: usize = 8;

/// What a tenure's records have named so far, the one it acquired with
/// included: each store at most once, and "no witness" at most once. A
/// record of one tenure is its pointer and its recorded head, so a
/// pointer never written twice is bytes never written twice: a write
/// conditioned on a record's bytes, however late it lands, never lands on
/// a later record of the tenure.
///
/// An acquired record that names nothing does not count as the tenure's
/// "no witness" when its recorded head is set below its generation (#681):
/// every rewrite sets it at the generation, so a rewritten "no witness"
/// never has the acquired record's bytes. One rewritten "no witness" is
/// allowed then, not two: two would carry the same bytes whenever nothing
/// was acknowledged between them.
///
/// The anchor of a tenure (ADR 0068) keeps the pointer that the record has.
/// It is written once, and its recorded head is the first one set at the
/// generation, so its bytes are not the acquired record's. One that names
/// nothing is not the tenure's "no witness" either: that may follow once
/// the head it carries is another.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Named {
    stores: [Option<StoreId>; NAMINGS],
    nothing: bool,
    /// The head that the anchor carried, if it named nothing.
    anchored_at: Option<Position>,
}

impl Named {
    /// What a tenure acquired naming `witness` beside `tail` starts with:
    /// its witness, or "no witness" if it carries neither, unless
    /// `set_below` (its recorded head is set below its generation, so no
    /// rewrite can repeat its bytes). A record with a tail is neither: no
    /// rewrite writes a tail.
    pub fn acquired(witness: Option<Witness>, tail: Option<Tail>, set_below: bool) -> Self {
        let mut named = Self::default();
        match (witness, tail) {
            (Some(w), _) => named.stores[0] = Some(w.store),
            (None, None) => named.nothing = !set_below,
            (None, Some(_)) => {}
        }
        named
    }

    /// Whether this tenure wrote `pointer` (a witness's store, or none)
    /// before.
    pub fn has(&self, pointer: Option<Witness>) -> bool {
        match pointer {
            Some(w) => self.stores.contains(&Some(w.store)),
            None => self.nothing,
        }
    }

    /// Whether the tenure named `store` before.
    pub fn store(&self, store: StoreId) -> bool {
        self.stores.contains(&Some(store))
    }

    /// Whether no other store can be named.
    pub fn full(&self) -> bool {
        self.stores.iter().all(Option::is_some)
    }

    fn add(&mut self, pointer: Option<Witness>) -> bool {
        match pointer {
            None => self.nothing = true,
            Some(w) => match self.stores.iter_mut().find(|s| s.is_none()) {
                Some(slot) => *slot = Some(w.store),
                None => return false,
            },
        }
        true
    }

    /// Whether the tenure may write a record that names nothing and carries `head`.
    fn may_name_nothing(&self, head: Position) -> bool {
        !self.nothing && self.anchored_at != Some(head)
    }

    fn remove(&mut self, pointer: Option<Witness>) {
        match pointer {
            None => self.nothing = false,
            Some(w) => {
                if let Some(slot) = self.stores.iter_mut().find(|s| **s == Some(w.store)) {
                    *slot = None;
                }
            }
        }
    }
}

/// A record a hold is writing over its own, at its generation: the
/// pointer, the recorded head and the idle origin it carries, fixed when
/// the attempt starts. Sent again unchanged until it is known to have
/// landed or the record is another holder's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attempt {
    /// The witness the record will name, or none.
    pub witness: Option<Witness>,
    /// The recorded head it carries: the hold's acknowledged head when the
    /// attempt started, as a lower bound set at the hold's generation.
    pub head: Position,
    /// The idle origin it carries.
    pub idle_since_ms: Option<u64>,
    /// The accepted loss it carries ([`HoldHead::loss_accepted`]).
    pub loss_accepted: Option<u64>,
    /// It anchors the hold ([`anchoring`]): the record goes on naming what it named.
    pub anchors: bool,
    /// Whether its write was ever sent: only then can the record be it.
    pub sent: bool,
}

/// The witnesses a hold answers for (ADR 0046, second amendment). Every
/// flag defaults to the side that keeps a pointer: a hold that says
/// nothing releases its tail, and turns its witness into a tail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Peers {
    /// The witness of this tenure, as its record names it. None while
    /// nothing picks one, and always none beside a tail (rule 4).
    pub witness: Option<Witness>,
    /// The tail its record carries (rule 1): resolved before the hold
    /// restores (rule 2).
    pub tail: Option<Tail>,
    /// The tail was resolved: sealed, its writes uploaded and the store
    /// told they landed. Its release then drops the tail (rule 3).
    pub tail_resolved: bool,
    /// The backlog on the witness was empty when the hold ended: its
    /// release then drops the witness (rule 5). Set when the hold is
    /// acquired naming a witness (nothing is on it yet) and whenever the
    /// backlog empties; an acknowledgement on the witness
    /// ([`acknowledge_on_witness`]) clears it, one by the bucket does not.
    pub drained: bool,
    /// The record this hold is writing over its own, until that write is
    /// known to have landed ([`renamed`]). While it is there the record
    /// may be the old one or the new one: nothing is acknowledged on any
    /// witness, and the hold's release looks for it.
    pub rewrite: Option<Attempt>,
    /// What this tenure's records have named.
    pub named: Named,
}

/// A hold that would keep both a tail and a witness, which no record can
/// carry (ADR 0046, rule 4): its release is not written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BothKept;

impl Peers {
    /// The tail a release of this hold at `generation` keeps (rules 3
    /// and 5): an unresolved tail unchanged, else a witness with a
    /// backlog as a tail at the hold's own generation, else none.
    ///
    /// # Errors
    /// [`BothKept`] if both would be kept, which no hold can be in (rule
    /// 4): such a release is not written.
    pub fn released_tail(&self, generation: u64) -> Result<Option<Tail>, BothKept> {
        let tail = self.tail.filter(|_| !self.tail_resolved);
        let witness = self.witness.filter(|_| !self.drained).map(|w| Tail {
            node: w.node,
            store: w.store,
            generation,
        });
        match (tail, witness) {
            (Some(_), Some(_)) => Err(BothKept),
            (t, w) => Ok(t.or(w)),
        }
    }
}

/// What a hold knows of its database position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HoldHead {
    /// The verified, acknowledged position: `None` until the restore was
    /// verified, then the last position an acknowledged upload reached.
    pub acknowledged: Option<Position>,
    /// How much of [`Self::acknowledged`] the bucket has, as it said: what the restore
    /// verified, then each upload that it answered for. Behind it while acknowledged writes
    /// are on the witness only.
    pub in_bucket: Option<Position>,
    /// The requirement this hold inherited at acquisition (ADR 0035,
    /// section 2: from this process's local evidence, and later the
    /// record's): what its restore must reach, and what it freezes again,
    /// unchanged, if it ends unverified.
    pub inherited: Option<crate::local_heads::Requirement>,
    /// Acquired in the recorded-head format (`wasmkeep-owner 2`): its
    /// release writes its frozen head, and its restore must reach what it
    /// inherited (ADR 0035, sections 1 and 3).
    pub recorded: bool,
    /// An idle origin carried from the record it acquired (Unix ms; ADR
    /// 0035, section 3), kept until a verified activation clears it.
    pub idle_since_ms: Option<u64>,
    /// The generation of an accepted loss, as the record it acquired says (ADR 0068, section
    /// 4): in every record that this hold writes, unchanged.
    pub loss_accepted: Option<u64>,
    /// It was acquired where no record was: the actor's first hold, as far as the bucket
    /// can say (ADR 0068, section 2).
    pub first_record: bool,
    /// Its record is known to carry a head with the hold's own generation as the stamp: a
    /// second write of it landed, of whatever kind. The hold is anchored (ADR 0068).
    pub anchored: bool,
    /// What its release may say of the history, in an app that goes by its records.
    pub by_record: ByRecord,
    /// Its witness and tail (ADR 0046).
    pub peers: Peers,
}

/// What a hold did that its release goes by, in an app that goes by its records (ADR 0068,
/// section 4). In another one the release of a verified hold always stamps what it verified.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ByRecord {
    /// The app does, as the hold found before it restored or listed: the epoch of this
    /// node's lease then. `None`: it does not, or nobody asked.
    pub since: Option<u64>,
    /// It went on to run the actor, so what it restored may have been told.
    pub activated: bool,
    /// It restored the history to say that this is it, and told nobody ([`prove`]).
    pub proven: bool,
    /// How many objects of its own it sent to the history of which it is not known whether
    /// they are there, or may still land.
    pub unconfirmed: u32,
    /// It restored nothing, and by its own listing the history still ends where the hold
    /// just before it stamped ([`passes_on`]).
    pub passes_on: bool,
}

impl HoldHead {
    /// Whether the release of a hold that verified `head` says that it took `head` as the
    /// actor's history, with its own generation as the stamp.
    ///
    /// In an app that goes by its records, one that ended before it activated told nobody,
    /// and what it found stays, but for four that know more than the record does (ADR
    /// 0068, section 4):
    ///
    /// - it wrote `head` itself: the bucket answered for it, or it was read back;
    /// - it brought a witness's tail to the bucket, which `head` reaches, and its record
    ///   lets go of the tail;
    /// - the hold just before stamped this very head;
    /// - it restored for this alone ([`prove`]).
    ///
    /// None of them with an object of its own of which nobody knows what became: the next
    /// hold would be settled by the stamp, and tell what that object then goes on from.
    ///
    /// `stands`: this node's lease is the one it did that in, and is valid.
    pub fn took(&self, head: Position, generation: u64, stands: bool) -> bool {
        if self.by_record.since.is_none() || self.by_record.activated || self.anchored {
            return true;
        }
        let own = matches!(head, Position::Known { generation: g, .. } if g == generation);
        let passes_on = || {
            let stamp = self.inherited.as_ref().and_then(crate::ancestry::Stamp::of);
            let end = crate::ancestry::end_of(head);
            let stamped = crate::ancestry::stamped_just_before;
            self.peers.tail.is_none() && end.is_some_and(|e| stamped(e, generation, stamp))
        };
        stands
            && self.by_record.unconfirmed == 0
            && (own || self.by_record.proven || self.peers.tail_resolved || passes_on())
    }

    /// Whether whoever wrote the record it acquired may have gone by it, with the gate open
    /// (ADR 0068, section 6), by what it says: how far a lost witness's history was in the
    /// bucket, an accepted loss, or a stamp of a hold that did not write the head it names,
    /// as an anchor is, and what a restore of the whole app leaves. A node that has read the
    /// gate as shut before that reads it again: it would go on from what is left out.
    ///
    /// A hold that only read leaves such a stamp with the gate shut too. The next one then
    /// asks once for nothing.
    pub fn may_be_of_an_open_gate(&self) -> bool {
        self.loss_accepted.is_some()
            || self.inherited.is_some_and(|found| {
                let of = match found.head {
                    Position::Known { generation, .. } => generation,
                    Position::Empty | Position::Unknown => 0,
                };
                found.in_bucket.is_some() || found.set_at > of
            })
    }

    /// What the hold's release says beside a head at `at` of what the bucket has
    /// ([`Requirement::in_bucket`](crate::local_heads::Requirement::in_bucket)): nothing if
    /// that is `at` itself, or in an app that does not go by its records.
    pub(crate) fn behind(&self, at: Position) -> Option<Position> {
        self.by_record.since?;
        let known = matches!(at, Position::Known { .. });
        self.in_bucket.filter(|there| known && *there != at)
    }

    /// What the release of a hold that may not say that it took the history
    /// ([`Self::took`]) says of a tail that it brought to the bucket: the end that it
    /// verified, which reaches the tail's, by the stamp of the hold that wrote that end.
    /// The hold that the tail is of took it so far, or one after it that had the tail. The
    /// record then lets go of the tail, and nobody asks its witness again for what is in the
    /// bucket.
    ///
    /// The stamp is below the hold's own, so the next hold is not settled by it. `None` if
    /// the end is the hold's own, or is not of the tail and not the one it found: then the
    /// record keeps the tail.
    pub(crate) fn brought(&self, generation: u64) -> Option<crate::local_heads::Requirement> {
        self.by_record.since?;
        let tail = self.peers.tail.filter(|_| self.peers.tail_resolved)?;
        let (at, found) = (self.acknowledged?, self.inherited?);
        let of = match at {
            Position::Known { generation, .. } => generation,
            Position::Empty | Position::Unknown => 0,
        };
        let set_at = found.set_at.max(of).max(tail.generation);
        ((of >= tail.generation || at == found.head) && of < generation && set_at < generation)
            .then_some(crate::local_heads::Requirement {
                head: at,
                set_at,
                completeness: crate::recorded_head::Completeness::LowerBound,
                in_bucket: None,
            })
    }

    /// The tail that the hold's release keeps, which says `requirement` of the history
    /// ([`Peers::released_tail`]). A tail that was resolved stays all the same if that is
    /// not the hold's own word: then nothing else says how far those acknowledged writes
    /// reach.
    ///
    /// # Errors
    /// As [`Peers::released_tail`].
    pub fn released_tail(
        &self,
        requirement: Option<&crate::local_heads::Requirement>,
        generation: u64,
    ) -> Result<Option<Tail>, BothKept> {
        let kept = self.peers.released_tail(generation)?;
        let brought = self.brought(generation);
        let own = requirement.is_some_and(|r| r.set_at == generation || Some(*r) == brought);
        if self.by_record.since.is_some() && !own {
            return Ok(kept.or(self.peers.tail));
        }
        Ok(kept)
    }
}

/// An upload completed when its hold could no longer acknowledge it: the
/// hold ended, its lease epoch moved or its validity ran out, or (for an
/// upload that advances the head) the restore was never verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Late;

/// The acknowledgement critical section: under the cell's lock, the hold
/// must still be there and `valid` (its epoch and deadline, checked
/// without awaiting) must hold; then `advance`, if given, becomes the
/// acknowledged head. An advancing upload of an unverified hold is late.
pub fn acknowledge(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    advance: Option<Position>,
) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    if let Some(position) = advance {
        if hold.head.acknowledged.is_none() {
            return Err(Late);
        }
        hold.head.acknowledged = Some(position);
        hold.head.in_bucket = Some(position);
    }
    Ok(())
}

/// The bucket answered for a write that was acknowledged on the witness before, up to
/// `position` ([`HoldHead::in_bucket`]). Nothing for a hold that ended.
pub fn reached_the_bucket(cell: &Mutex<Option<Hold>>, position: Position) {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(hold) = guard.as_mut() {
        hold.head.in_bucket = Some(position);
    }
}

/// [`acknowledge`] for a write the witness holds and the bucket may not
/// (ADR 0046, rule 5): the hold is no longer drained, so its release keeps
/// the witness as a tail until its backlog is seen empty again.
pub fn acknowledge_on_witness(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    advance: Option<Position>,
) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    if let Some(position) = advance {
        if hold.head.acknowledged.is_none() {
            return Err(Late);
        }
        hold.head.acknowledged = Some(position);
    }
    hold.head.peers.drained = false;
    Ok(())
}

/// After a successful restore: the verified head, set under the same lock
/// and validity check, before activation is allowed.
pub fn verify(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    position: Position,
) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    hold.head.acknowledged = Some(position);
    hold.head.in_bucket = Some(position);
    // A verified activation starts a new idle period at its release.
    hold.head.idle_since_ms = None;
    Ok(())
}

/// The hold found that the app goes by its records, in `epoch` of this node's lease, before
/// it restored or listed ([`ByRecord::since`]).
pub fn goes_by_record(cell: &Mutex<Option<Hold>>, epoch: u64) {
    on_record(cell, |by| by.since = Some(epoch));
}

/// The hold goes on to run the actor ([`ByRecord::activated`]). Nothing for one that ended:
/// what it runs then is acknowledged to nobody.
pub fn activated(cell: &Mutex<Option<Hold>>) {
    on_record(cell, |by| by.activated = true);
}

/// The hold restored a sleeping actor to have its release say that this is its history, as
/// an anchor would and for the price of one record less (ADR 0068, section 4). Whether it
/// will: not for one that ended or is late, in an app that does not go by its records, for
/// an actor without history, nor where a witness has a part of it.
pub fn prove(cell: &Mutex<Option<Hold>>, valid: impl FnOnce() -> bool) -> bool {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut().filter(|_| valid()) else {
        return false;
    };
    let head = &mut hold.head;
    head.by_record.proven = head.by_record.since.is_some()
        && matches!(head.acknowledged, Some(Position::Known { .. }))
        && head.peers.tail.is_none()
        && head.peers.witness.is_none();
    head.by_record.proven
}

/// An object of the hold's own goes to the history now ([`ByRecord::unconfirmed`]).
pub fn sending(cell: &Mutex<Option<Hold>>) {
    on_record(cell, |by| by.unconfirmed = by.unconfirmed.saturating_add(1));
}

/// What became of one that was sent ([`sending`]) is known: it is there, and acknowledged
/// before this, or it is not and will not land.
pub fn answered(cell: &Mutex<Option<Hold>>) {
    on_record(cell, |by| by.unconfirmed = by.unconfirmed.saturating_sub(1));
}

fn on_record(cell: &Mutex<Option<Hold>>, change: impl FnOnce(&mut ByRecord)) {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(hold) = guard.as_mut() {
        change(&mut hold.head.by_record);
    }
}

/// What an idle pass's own `listing`, taken in its hold, says of the stamp it found
/// ([`ByRecord::passes_on`]). Each listing says it anew.
///
/// Never for a record whose tail is not resolved (what the witness has may go on from that
/// end), nor for a hold that restored: that one knows more ([`HoldHead::took`]).
pub fn passes_on(cell: &Mutex<Option<Hold>>, listing: &crate::replication::Listing) {
    use crate::ancestry::{Stamp, decide, stamped_just_before};
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return;
    };
    let head = &mut hold.head;
    head.by_record.passes_on = false;
    if head.by_record.since.is_none()
        || head.acknowledged.is_some()
        || head.peers.tail.is_some()
        || head.peers.witness.is_some()
    {
        return;
    }
    let Ok(decided) = decide(listing.clone(), head.inherited.as_ref()) else {
        return;
    };
    let stamp = head.inherited.as_ref().and_then(Stamp::of);
    head.by_record.passes_on = stamped_just_before(decided.plan.head(), hold.generation, stamp);
}

/// After the hold resolved its tail (ADR 0046, rule 2: sealed, uploaded,
/// landed): marked under the same lock and validity check, so that its
/// release drops the tail. Nothing to mark without a tail.
pub fn resolved(cell: &Mutex<Option<Hold>>, valid: impl FnOnce() -> bool) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    if hold.head.peers.tail.is_some() {
        hold.head.peers.tail_resolved = true;
    }
    Ok(())
}

/// The hold's backlog on its witness is empty (ADR 0046, rule 5), under
/// the same lock: until the next acknowledgement on the witness, its
/// release drops the witness. Nothing to mark without a witness.
pub fn drained(cell: &Mutex<Option<Hold>>) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if hold.head.peers.witness.is_some() {
        hold.head.peers.drained = true;
    }
    Ok(())
}

/// Why a hold does not write its record again now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoRewrite {
    /// The hold ended, or is no longer valid.
    Late,
    /// Its restore is not verified, or it carries a tail not resolved.
    NotReady,
    /// Acknowledged writes may be on its witness only.
    Backlog,
    /// A rewrite of this hold is not resolved yet.
    Unresolved,
    /// The record already names that.
    Same,
    /// The tenure wrote that pointer before, or can name no other store:
    /// it has no value left to write.
    Spent,
    /// The record that would be written may not be: its format is not
    /// enabled or its gate is closed, or it would name this node.
    Gate,
}

/// A deliberately broken variant of [`rewriting`], for the simulation's
/// mutation tests only (simulation builds).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RewriteFault {
    /// A tenure returns to a pointer it wrote before.
    pub names_again: bool,
    /// The record keeps the head its hold inherited.
    pub keeps_head: bool,
    /// A witness with a backlog is dropped.
    pub with_backlog: bool,
    /// "No witness" is written again in one tenure.
    pub none_again: bool,
}

/// The first step of a hold's second write of its record (ADR 0046):
/// under the cell's lock and validity check, the hold records the record
/// it is about to write, naming `witness` or none, with its acknowledged
/// head at this moment as the recorded head. From here until [`renamed`]
/// the hold acknowledges nothing on any witness.
///
/// Refused unless the hold's restore is verified, its tail (if any) is
/// resolved, nothing it acknowledged may be on its witness only, no other
/// attempt is unresolved, and the tenure never wrote that pointer before.
/// The caller holds the backlog's lock, if the tenure has one, and has
/// seen it empty.
pub fn rewriting(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    witness: Option<Witness>,
) -> Result<Attempt, NoRewrite> {
    rewriting_inner(cell, valid, witness, false, (false, false, false, false))
}

/// The first step of the write that anchors the hold (ADR 0068, section 3): its record once
/// more, with the head that it verified and its own generation as the stamp. It keeps the
/// witness that the record names, if any: what is acknowledged there later must be found by
/// the next hold. Only a tail that was resolved goes. Once in a tenure.
///
/// # Errors
/// As [`rewriting`]; never [`NoRewrite::Same`].
pub fn anchoring(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
) -> Result<Attempt, NoRewrite> {
    rewriting_inner(cell, valid, None, true, (false, false, false, false))
}

/// [`rewriting`], broken as `fault` says (simulation builds).
#[cfg(madsim)]
pub fn rewriting_with(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    witness: Option<Witness>,
    fault: RewriteFault,
) -> Result<Attempt, NoRewrite> {
    rewriting_inner(
        cell,
        valid,
        witness,
        false,
        (
            fault.names_again,
            fault.keeps_head,
            fault.with_backlog,
            fault.none_again,
        ),
    )
}

fn rewriting_inner(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    witness: Option<Witness>,
    anchors: bool,
    (names_again, keeps_head, with_backlog, none_again): (bool, bool, bool, bool),
) -> Result<Attempt, NoRewrite> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(NoRewrite::Late);
    };
    if !valid() {
        return Err(NoRewrite::Late);
    }
    let peers = &mut hold.head.peers;
    let Some(acknowledged) = hold.head.acknowledged else {
        return Err(NoRewrite::NotReady);
    };
    if !hold.head.recorded || (peers.tail.is_some() && !peers.tail_resolved) {
        return Err(NoRewrite::NotReady);
    }
    if peers.rewrite.is_some() {
        return Err(NoRewrite::Unresolved);
    }
    if peers.witness.is_some() && !peers.drained && !with_backlog {
        return Err(NoRewrite::Backlog);
    }
    let witness = if anchors { peers.witness } else { witness };
    if anchors {
        if hold.head.anchored || (witness.is_none() && peers.named.has(None)) {
            return Err(NoRewrite::Spent);
        }
        if witness.is_none() {
            peers.named.anchored_at = Some(acknowledged);
        }
    } else {
        if peers.tail.is_none() && peers.witness == witness {
            return Err(NoRewrite::Same);
        }
        let written = match witness {
            None => !peers.named.may_name_nothing(acknowledged) && !none_again,
            Some(_) => peers.named.has(witness),
        };
        if written && !names_again {
            return Err(NoRewrite::Spent);
        }
        if !peers.named.has(witness) && !peers.named.add(witness) {
            return Err(NoRewrite::Spent);
        }
    }
    // The head the record will carry: everything this tenure acknowledged
    // so far, which the store it leaves was the only other one to know.
    let head = if keeps_head {
        hold.head
            .inherited
            .map_or(Position::Empty, |inherited| inherited.head)
    } else {
        acknowledged
    };
    let attempt = Attempt {
        witness,
        head,
        idle_since_ms: hold.head.idle_since_ms,
        loss_accepted: hold.head.loss_accepted,
        anchors,
        sent: false,
    };
    peers.rewrite = Some(attempt);
    Ok(attempt)
}

/// The hold's attempt is about to be sent: marked so under the cell's
/// lock and validity check, and the hold as it is then, for the write
/// (its key, its version, its attempt). [`Late`] once the hold ended or is
/// no longer valid, or without an attempt: nothing is sent.
pub fn rewrite_sending(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
) -> Result<Hold, Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    let Some(attempt) = hold.head.peers.rewrite.as_mut() else {
        return Err(Late);
    };
    attempt.sent = true;
    Ok(hold.clone())
}

/// Forgets an attempt nothing was sent for (the store it would name did
/// not answer): the record cannot be it, and its pointer was never
/// written. False, and nothing changes, for an attempt that was sent.
pub fn rewrite_dropped(cell: &Mutex<Option<Hold>>) -> bool {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return false;
    };
    match hold.head.peers.rewrite {
        Some(attempt) if !attempt.sent => {
            let named = &mut hold.head.peers.named;
            if attempt.anchors {
                named.anchored_at = None;
            } else {
                named.remove(attempt.witness);
            }
            hold.head.peers.rewrite = None;
            true
        }
        _ => false,
    }
}

/// The hold's attempt is known to have landed, as `version`: the hold
/// takes that version and the pointer it wrote, with no tail and nothing
/// on the new witness yet (an anchor's is the one it had, with what is on
/// it). No validity is asked: the record is what it
/// is. [`Late`] if the hold ended (its release then finds the attempt in
/// it) or carries no attempt.
pub fn renamed(cell: &Mutex<Option<Hold>>, version: Version) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    let Some(attempt) = hold.head.peers.rewrite.take() else {
        return Err(Late);
    };
    hold.version = version;
    hold.head.anchored = true;
    let peers = &mut hold.head.peers;
    peers.witness = attempt.witness;
    peers.tail = None;
    peers.tail_resolved = false;
    if !attempt.anchors {
        peers.drained = attempt.witness.is_some();
    }
    Ok(())
}

/// Ends the hold: takes it out of the cell, its head frozen. Every
/// acknowledgement that took the lock first is in it; every later one is
/// [`Late`].
pub fn end(cell: &Mutex<Option<Hold>>) -> Option<Hold> {
    cell.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::Version;

    /// #681: an acquired record that names nothing is the tenure's "no
    /// witness" only if a rewrite could repeat its bytes (its recorded
    /// head not set below its generation). One rewritten "no witness" is
    /// allowed, never two.
    #[test]
    fn an_acquired_record_set_below_its_generation_leaves_no_witness_free() {
        let mut free = Named::acquired(None, None, true);
        assert!(!free.has(None));
        assert!(free.add(None));
        assert!(free.has(None), "one rewritten \"no witness\", not two");
        assert!(Named::acquired(None, None, false).has(None));
    }

    fn cell() -> Mutex<Option<Hold>> {
        Mutex::new(Some(Hold {
            key: "owners/x".into(),
            generation: 3,
            version: Version("v".into()),
            previous: None,
            died_at_ms: None,
            head: HoldHead::default(),
        }))
    }

    fn at(txid: u64) -> Position {
        Position::Known {
            generation: 3,
            txid,
            checksum: txid * 7,
        }
    }

    /// ADR 0068, section 6: whose record makes a node read a gate again that it knows as shut.
    #[test]
    fn a_record_of_an_open_gate_is_told_by_its_stamp_and_its_lines() {
        use crate::local_heads::Requirement;
        use crate::recorded_head::Completeness;
        let of = |found: Option<Requirement>, loss_accepted| {
            let head = HoldHead {
                inherited: found,
                loss_accepted,
                ..HoldHead::default()
            };
            head.may_be_of_an_open_gate()
        };
        let wrote = Requirement {
            head: at(1),
            set_at: 3,
            completeness: Completeness::Complete,
            in_bucket: None,
        };
        assert!(!of(None, None));
        assert!(!of(Some(wrote), None), "its last hold wrote its head");
        assert!(of(Some(Requirement { set_at: 4, ..wrote }), None));
        let in_bucket = Some(at(1));
        assert!(of(Some(Requirement { in_bucket, ..wrote }), None));
        assert!(of(Some(wrote), Some(3)));
    }

    /// ADR 0068, section 4: a hold that restored for this alone stamps what it found, in an
    /// app that goes by its records; not once it is late or has an object on its way, nor
    /// where it found nothing or a witness has a part.
    #[test]
    fn a_hold_that_proves_a_history_stamps_it() {
        use crate::recorded_head::{NodeName, StoreId, Witness};
        let there = Position::Known {
            generation: 1,
            txid: 4,
            checksum: 9,
        };
        let of = |found: Position, by_record: bool, change: &dyn Fn(&mut HoldHead)| {
            let c = cell();
            if by_record {
                goes_by_record(&c, 1);
            }
            verify(&c, || true, found).unwrap();
            change(&mut c.lock().unwrap().as_mut().unwrap().head);
            let will = prove(&c, || true);
            let head = c.lock().unwrap().as_ref().unwrap().head;
            assert_eq!(will, head.by_record.proven);
            head
        };
        let took = |head: &HoldHead| head.took(there, 3, true);
        let none = |_: &mut HoldHead| {};
        let proven = of(there, true, &none);
        assert!(proven.by_record.proven && took(&proven));
        assert!(!proven.took(there, 3, false), "its lease was another");
        assert!(!took(&of(there, true, &|h| h.by_record.unconfirmed = 1)));
        assert!(!of(Position::Empty, true, &none).by_record.proven);
        assert!(!of(there, false, &none).by_record.proven);
        let witness = Witness {
            node: NodeName::new("w").unwrap(),
            store: StoreId([1; 16]),
        };
        let named = of(there, true, &|h| h.peers.witness = Some(witness));
        assert!(!named.by_record.proven && !took(&named));
        let c = cell();
        goes_by_record(&c, 1);
        verify(&c, || true, there).unwrap();
        assert!(!prove(&c, || false), "late");
    }

    /// ADR 0046, rule 5: "drained" lasts only until the next write is
    /// acknowledged on the witness; one acknowledged by the bucket keeps it.
    #[test]
    fn an_acknowledgement_on_the_witness_after_a_drain_undoes_it() {
        use crate::recorded_head::{NodeName, StoreId, Witness};
        let c = cell();
        c.lock().unwrap().as_mut().unwrap().head.peers.witness = Some(Witness {
            node: NodeName::new("w").unwrap(),
            store: StoreId([1; 16]),
        });
        verify(&c, || true, Position::Empty).unwrap();
        drained(&c).unwrap();
        acknowledge(&c, || true, None).unwrap();
        assert!(c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        acknowledge(&c, || true, Some(at(1))).unwrap();
        assert!(c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        acknowledge_on_witness(&c, || true, Some(at(2))).unwrap();
        assert!(!c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        drained(&c).unwrap();
        acknowledge_on_witness(&c, || true, None).unwrap();
        assert!(!c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        assert_eq!(acknowledge_on_witness(&c, || false, None), Err(Late));
        drained(&c).unwrap();
        let ended = end(&c).unwrap();
        assert!(ended.head.peers.drained);
        assert_eq!(ended.head.peers.released_tail(3), Ok(None));
        // Without a witness there is nothing to drain.
        let c = cell();
        drained(&c).unwrap();
        assert!(!end(&c).unwrap().head.peers.drained);
    }

    #[test]
    fn an_unverified_hold_acknowledges_no_position() {
        let c = cell();
        assert_eq!(acknowledge(&c, || true, Some(at(1))), Err(Late));
        // A check-only acknowledgement is not a position.
        assert_eq!(acknowledge(&c, || true, None), Ok(()));
        assert_eq!(end(&c).unwrap().head.acknowledged, None);
    }

    #[test]
    fn acknowledgements_advance_the_head_until_the_hold_ends() {
        let c = cell();
        verify(&c, || true, Position::Empty).unwrap();
        acknowledge(&c, || true, Some(at(1))).unwrap();
        acknowledge(&c, || true, Some(at(2))).unwrap();
        // A periodic snapshot's check never moves the head.
        acknowledge(&c, || true, None).unwrap();
        // An invalid lease refuses, and changes nothing.
        assert_eq!(acknowledge(&c, || false, Some(at(3))), Err(Late));
        let ended = end(&c).unwrap();
        assert_eq!(ended.head.acknowledged, Some(at(2)));
        // After the end, everything is late: nothing revives the hold.
        assert_eq!(acknowledge(&c, || true, Some(at(3))), Err(Late));
        assert_eq!(acknowledge(&c, || true, None), Err(Late));
        assert_eq!(verify(&c, || true, at(3)), Err(Late));
        assert!(end(&c).is_none());
    }

    /// Whichever takes the lock first wins: an acknowledgement before the
    /// end is in the frozen head; one after it is late. Raced on threads.
    #[test]
    fn the_frozen_head_includes_every_acknowledgement_that_succeeded() {
        for _ in 0..200 {
            let c = std::sync::Arc::new(cell());
            verify(&c, || true, Position::Empty).unwrap();
            let acker = {
                let c = std::sync::Arc::clone(&c);
                std::thread::spawn(move || {
                    let mut last = None;
                    for txid in 1..=50 {
                        if acknowledge(&c, || true, Some(at(txid))).is_ok() {
                            last = Some(at(txid));
                        } else {
                            break;
                        }
                    }
                    last
                })
            };
            let ended = end(&c).unwrap();
            let last_ok = acker.join().unwrap();
            assert_eq!(
                ended.head.acknowledged,
                last_ok.or(Some(Position::Empty)),
                "the frozen head is the last successful acknowledgement"
            );
        }
    }

    /// ADR 0068, section 4: what an idle pass's listing says of the stamp it found. Its
    /// release then moves the stamp on to the pass, with the head as it was.
    #[test]
    fn an_idle_pass_moves_the_stamp_on_only_from_the_hold_just_before() {
        use crate::local_heads::Requirement;
        use crate::recorded_head::{Completeness, NodeName, StoreId, Tail};
        use crate::replication::{Listing, Segment, SegmentId, segment_key, snapshot_key};
        let id = |generation, txid| SegmentId { generation, txid };
        let segment = |generation, txid, parent_generation| {
            segment_key(&Segment {
                id: id(generation, txid),
                parent_generation,
            })
        };
        let history = |more: Option<String>| {
            let mut keys = vec![snapshot_key(id(1, 1)), segment(1, 2, 1)];
            keys.extend(more);
            Listing::from_keys(keys.iter().map(String::as_str))
        };
        let found = |set_at| Requirement {
            in_bucket: None,
            head: Position::Known {
                generation: 1,
                txid: 2,
                checksum: 14,
            },
            set_at,
            completeness: Completeness::Complete,
        };
        let pass = |set_at| {
            let c = cell();
            c.lock().unwrap().as_mut().unwrap().head.inherited = Some(found(set_at));
            goes_by_record(&c, 1);
            c
        };
        let says = |c: &Mutex<Option<Hold>>| {
            Requirement::released(c.lock().unwrap().as_ref().unwrap(), true).unwrap()
        };
        let c = pass(2);
        assert_eq!(says(&c), found(2), "it did not list yet");
        passes_on(&c, &history(None));
        assert_eq!(says(&c), found(3));
        // Of a hold below the stamp, off the chain: left out.
        passes_on(&c, &history(Some(segment(1, 3, 0))));
        assert_eq!(says(&c), found(3));
        // The hold before went on from the end that it stamped: the record does not say.
        // Each listing says it anew.
        passes_on(&c, &history(Some(segment(2, 3, 1))));
        assert_eq!(says(&c), found(2));
        passes_on(&c, &history(None));
        let ended = end(&c).unwrap();
        assert_eq!(
            Requirement::released(&ended, false),
            Some(found(2)),
            "no lease"
        );
        // An older stamp: a hold lies between.
        let c = pass(1);
        passes_on(&c, &history(None));
        assert_eq!(says(&c), found(1));
        // A tail may go on from there.
        let c = pass(2);
        c.lock().unwrap().as_mut().unwrap().head.peers.tail = Some(Tail {
            node: NodeName::new("w").unwrap(),
            store: StoreId([1; 16]),
            generation: 2,
        });
        passes_on(&c, &history(None));
        assert_eq!(says(&c), found(2));
        // An app that does not go by its records.
        let c = pass(2);
        c.lock().unwrap().as_mut().unwrap().head.by_record = ByRecord::default();
        passes_on(&c, &history(None));
        assert_eq!(says(&c), found(2));
    }
}
