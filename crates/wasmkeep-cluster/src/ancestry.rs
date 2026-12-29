//! Which history is an actor's ([ADR 0068]): the one decision, from the listing
//! and the head that the ownership record carries, for everybody who reads an
//! actor's history. Pure functions of names and numbers.
//!
//! A node that dies with an upload under way leaves an object that can land
//! at any later time. The planner ([`plan_restore`]) takes the newest segment
//! of the highest generation, so such an object can win over what a later hold
//! read, told and wrote in the record. The record knows better: "head `H`,
//! stamp `S`" says that hold `S` took `H` as the actor's history. So an object
//! of a hold below `S` that is not on the chain to `H`, and that no segment of
//! `S` or a later hold goes on from, is on a branch that nobody built on. It is
//! left out before anything is planned ([`decide`]).
//!
//! What it holds was never acknowledged as durable: every such write was in the
//! bucket, or brought there from a witness's tail, before hold `S` verified `H`.
//! One that a later hold did go on from is another matter: that hold's writes
//! were acknowledged, and stand on it.
//!
//! How far the end is proven is asked apart: [`is_settled`] for a hold that has
//! just acquired, [`is_certified`] for a reader that holds nothing. The proof of
//! ADR 0035 ([`crate::local_heads::prove`]) is unchanged, and is asked of the
//! plan that comes out here.
//!
//! [ADR 0068]: ../../../docs/adr/0068-which-history-is-an-actors.md

use std::collections::{BTreeMap, BTreeSet};

use crate::local_heads::Requirement;
use crate::recorded_head::Position;
use crate::replication::{EMPTY, Listing, Plan, PlanError, SegmentId, plan_restore};

/// The capability word (heartbeat line 11) of a node that does what ADR 0068 says.
/// All of it is behind one gate ([`crate::upgrade::history_by_record`]).
pub const WORD: &str = "history-by-record";

/// What a record says of the history: the hold of generation `hold` took `end` as
/// its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stamp {
    /// The generation of the hold that said so (`set-at`).
    pub hold: u64,
    /// Where the history ended for it.
    pub end: SegmentId,
}

impl Stamp {
    /// The stamp of a record's head; `None` for a head that is not known.
    pub fn of(recorded: &Requirement) -> Option<Self> {
        Some(Self {
            hold: recorded.set_at,
            end: end_of(recorded.head)?,
        })
    }
}

/// Where a history with this head ends; `None` for a head that is not known.
pub fn end_of(head: Position) -> Option<SegmentId> {
    match head {
        Position::Known {
            generation, txid, ..
        } => Some(SegmentId { generation, txid }),
        Position::Empty => Some(EMPTY),
        Position::Unknown => None,
    }
}

/// An actor's history, as decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decided {
    /// The objects that count.
    pub listing: Listing,
    /// What a restore of them reads; [`Plan::head`] is where the history ends.
    pub plan: Plan,
    /// How many objects were left out: each on a branch that nobody built on.
    pub left_out: usize,
}

/// Which of the objects in `listing` are the actor's history, by the head that its
/// record carries (`None`: there is no record, or it says nothing), and what a
/// restore reads.
///
/// Nothing is left out if the chain to the recorded head is not all listed: the
/// listing may be behind, and the proof of ADR 0035 says so.
///
/// # Errors
/// What counts is no history that can be restored.
pub fn decide(mut listing: Listing, recorded: Option<&Requirement>) -> Result<Decided, PlanError> {
    let left_out = leave_out(&mut listing, recorded);
    let plan = plan_restore(&listing)?;
    Ok(Decided {
        listing,
        plan,
        left_out,
    })
}

/// The first half of [`decide`], for whoever looks at the objects themselves before it
/// plans: takes out of `listing` what is of a hold below the stamp, not on the chain to its
/// end, and not what the stamp's hold or a later one built on, and says how many objects
/// these were.
pub fn leave_out(listing: &mut Listing, recorded: Option<&Requirement>) -> usize {
    recorded
        .and_then(Stamp::of)
        .map_or(0, |stamp| leave_out_by(listing, stamp))
}

/// [`leave_out`] by the stamp alone: for whoever kept it with the objects, as a backup does.
pub fn leave_out_by(listing: &mut Listing, stamp: Stamp) -> usize {
    let Some(chain) = chain_to(listing, stamp.end) else {
        return 0;
    };
    let built_on = built_on(listing, stamp.hold);
    let gone = |id: SegmentId| {
        id.generation < stamp.hold && !chain.contains(&id) && !built_on.contains(&id)
    };
    let segments = listing.segments.iter().map(|s| s.id);
    let count = segments
        .chain(listing.snapshots.iter().copied())
        .filter(|id| gone(*id))
        .count();
    if count > 0 {
        listing.segments.retain(|s| !gone(s.id));
        listing.snapshots.retain(|id| !gone(*id));
    }
    count
}

/// Whether a restore that goes by `recorded` finds its head in `listing`: the history that
/// [`decide`] plans goes through it, or was built on it, by the proofs of ADR 0035 that ask
/// no object for its bytes. If not, no node opens the actor with that head in its record.
///
/// # Errors
/// As [`decide`].
pub fn has_head(listing: Listing, recorded: &Requirement) -> Result<bool, PlanError> {
    use crate::local_heads::{Proof, collected_by_its_holder, linked_back, prove};
    let decided = decide(listing, Some(recorded))?;
    let (plan, listing) = (&decided.plan, &decided.listing);
    let chain: Vec<_> = plan
        .snapshot
        .into_iter()
        .chain(plan.segments.iter().copied())
        .map(|id| (id, None))
        .collect();
    let floor = Some(recorded);
    Ok(match prove(floor, &chain) {
        Proof::Proven | Proof::NeedsReplay => true,
        Proof::Missing | Proof::Conflict => plan.snapshot.is_some_and(|base| {
            linked_back(floor, base, listing) || collected_by_its_holder(floor, base, listing)
        }),
    })
}

/// The positions that a segment of `hold` or of a later one goes on from.
///
/// Who goes by the record builds on nothing that its stamp leaves out. But a hold that did
/// not, from before the gate opened, may have taken a late upload that went on from the
/// recorded head, and written on it.
fn built_on(listing: &Listing, hold: u64) -> BTreeSet<SegmentId> {
    let parents: BTreeMap<SegmentId, SegmentId> = listing
        .segments
        .iter()
        .map(|s| (s.id, s.parent()))
        .collect();
    let mut found = BTreeSet::new();
    for later in listing.segments.iter().filter(|s| s.id.generation >= hold) {
        let mut at = later.parent();
        // What was walked once is not again.
        while at != EMPTY && found.insert(at) {
            match parents.get(&at) {
                Some(&parent) => at = parent,
                None => break,
            }
        }
    }
    found
}

/// The positions of the chain that ends at `end`, as far down as it is listed; `None`
/// if it breaks off above every snapshot, so that a part of it is not listed.
fn chain_to(listing: &Listing, end: SegmentId) -> Option<BTreeSet<SegmentId>> {
    let parents: BTreeMap<SegmentId, SegmentId> = listing
        .segments
        .iter()
        .map(|s| (s.id, s.parent()))
        .collect();
    let snapshots: BTreeSet<SegmentId> = listing.snapshots.iter().copied().collect();
    let mut chain = BTreeSet::new();
    let (mut at, mut based) = (end, false);
    // Each step lowers the transaction, so this ends.
    while at != EMPTY {
        chain.insert(at);
        based |= snapshots.contains(&at);
        match parents.get(&at) {
            Some(&parent) => at = parent,
            // Below a snapshot a collection takes what it likes.
            None => return based.then_some(chain),
        }
    }
    Some(chain)
}

/// Whether nothing that hold `hold`, which has just acquired, may still see land can
/// replace a history that ends at `end`. `stamp`: the record's, as acquired.
/// `had_record`: whether the actor had a record before this hold.
///
/// The hold just before wrote the end, so no hold lies between whose upload could be
/// on its way; or that hold stamped this very end. An empty history is settled only
/// for an actor that had no record: its end is of no hold.
///
/// There is no clock in it: nothing bounds how late an upload lands.
pub fn is_settled(end: SegmentId, hold: u64, stamp: Option<Stamp>, had_record: bool) -> bool {
    if end == EMPTY {
        return !had_record;
    }
    hold.checked_sub(1) == Some(end.generation) || stamped_just_before(end, hold, stamp)
}

/// Whether the hold just before `hold` stamped `end`. Then `hold` may put its own
/// generation there without having told anything, and the one after it finds a settled
/// history: no hold lies between whose upload could be on its way.
///
/// What a hold that ran nothing goes by, the idle pass's among them. Not that the hold
/// before wrote the end: who restores nothing cannot tell.
pub fn stamped_just_before(end: SegmentId, hold: u64, stamp: Option<Stamp>) -> bool {
    stamp.is_some_and(|s| hold.checked_sub(1) == Some(s.hold) && s.end == end)
}

/// Whether a reader that holds nothing may keep or write back a history that ends at
/// `end`, by the record at generation `generation` with `stamp`: the record names this
/// end, or its own generation wrote it. The reader read the record before the listing
/// and again after it, and both are the same.
///
/// Never the test of a hold ([`is_settled`]): one that has listed and not yet written
/// its record may take another end than the one that is listed now.
pub fn is_certified(end: SegmentId, generation: u64, stamp: Option<Stamp>) -> bool {
    stamp.is_some_and(|s| s.end == end) || (end != EMPTY && end.generation == generation)
}

#[cfg(test)]
mod tests;
