//! A node's local evidence of each actor's acknowledged head ([ADR 0035],
//! section 2): the head each ended, parked or pending hold froze, kept by
//! actor key from the moment the hold ends until an acquisition here lands
//! (the new hold inherited it, or proved it another incarnation's), its
//! release lands, or a read of the record proves that another holder came
//! after it ([`LocalHeads::prepare`]).
//!
//! An acquisition reads it under the actor's lock, after the record's
//! authoritative read and before its conditional write (the preparation
//! hook of [`crate::node_lease::Owners::acquire_prepared`]), so a same-
//! process re-acquire never starts from less than what this process
//! acknowledged, even while its release is still queued, in flight or
//! pending, or the hold is parked. The new hold carries the requirement
//! ([`crate::hold_cell::HoldHead::inherited`]); once its write has landed
//! the entry is transferred to it ([`LocalHeads::transferred`]).
//!
//! A read that shows no record, or one below the entry, is another
//! incarnation's or stale, and does not say which: nothing is carried, and
//! the entry stays until that acquisition's conditional write lands, which
//! a stale read's never does.
//!
//! Process-local: a crash loses it (ADR 0035, section 4). Until the record
//! itself carries the head (`wasmkeep-owner 2` written on release), this
//! is the only place the requirement lives.
//!
//! [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md

use std::collections::HashMap;

use crate::node_lease::{Hold, OwnerRecord};
use crate::recorded_head::{Completeness, Position};

/// A required position: the head, the ownership generation in which it was
/// established (`set-at`), and whether it covers every acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Requirement {
    /// The position.
    pub head: Position,
    /// When it was established (never moved by a mere change of owner).
    pub set_at: u64,
    /// Whether it covers every acknowledgement of its holder.
    pub completeness: Completeness,
    /// The last position that the bucket confirmed to its holder, or the one that hold began
    /// from, where `head` may be on a witness only (ADR 0068, section 4).
    pub in_bucket: Option<Position>,
}

impl Requirement {
    /// The requirement a version 2 record carries; `None` for an unknown
    /// position (no evidence) or a version 1 record.
    pub fn of_record(record: &OwnerRecord) -> Option<Self> {
        let r = record.recorded.as_ref()?;
        (r.head != Position::Unknown).then_some(Self {
            head: r.head,
            set_at: r.set_at,
            completeness: r.completeness,
            in_bucket: r.in_bucket,
        })
    }

    /// What is left of it once the witness that may have the rest is given up: the same
    /// stamp, on the last head that the bucket confirmed. `None` if it names no such head.
    pub fn without_the_witness(&self) -> Option<Self> {
        Some(Self {
            head: self.in_bucket?,
            completeness: Completeness::LowerBound,
            in_bucket: None,
            ..*self
        })
    }

    /// As stored in a record at `generation`, released (`held == false`)
    /// or held. A held record stores `lower-bound`: this version writes no
    /// `complete-inherited` phase, so it never needs the pre-upload
    /// demotion (ADR 0035, section 1); a released one keeps `complete`
    /// only from a hold that froze it.
    pub fn stored(
        requirement: Option<Self>,
        held: bool,
        idle_since_ms: Option<u64>,
    ) -> crate::recorded_head::RecordedHead {
        use crate::recorded_head::RecordedHead;
        match requirement {
            None => RecordedHead {
                idle_since_ms,
                ..RecordedHead::UNKNOWN
            },
            Some(r) => RecordedHead {
                head: r.head,
                set_at: r.set_at,
                completeness: match (held, r.completeness) {
                    (false, Completeness::Complete) => Completeness::Complete,
                    _ => Completeness::LowerBound,
                },
                idle_since_ms,
                in_bucket: r.in_bucket,
                ..RecordedHead::UNKNOWN
            },
        }
    }

    /// What an ended hold proves. A verified hold froze every
    /// acknowledgement under its cell's lock: its acknowledged head,
    /// complete, established in its own generation (the head itself may
    /// be older). An unverified one proves only what it inherited,
    /// unchanged, stamp included; nothing if it inherited nothing.
    ///
    /// In an app that goes by its records, so does a verified one that ended before it told
    /// anything ([`HoldHead::took`](crate::hold_cell::HoldHead::took)). But one whose second
    /// write of its record was sent counts as landed while it is not known: the stamp may be
    /// in the bucket, and is never taken back.
    pub fn frozen(hold: &Hold) -> Option<Self> {
        let sent = hold.head.peers.rewrite.is_some_and(|attempt| attempt.sent);
        Self::left(hold, sent, true)
    }

    /// What the release of an ended hold writes, if no second write of its record landed
    /// unseen: [`Self::frozen`] without that doubt. The release is conditional on the version
    /// that the hold knows, so a write that did land is found by it.
    ///
    /// `stands`: see [`HoldHead::took`](crate::hold_cell::HoldHead::took).
    pub fn released(hold: &Hold, stands: bool) -> Option<Self> {
        Self::left(hold, false, stands)
    }

    fn left(hold: &Hold, stamped: bool, stands: bool) -> Option<Self> {
        let (own, head) = (hold.generation, &hold.head);
        match (head.acknowledged, head.inherited) {
            (Some(at), _) if stamped || head.took(at, own, stands) => Some(Self {
                head: at,
                set_at: own,
                completeness: Completeness::Complete,
                in_bucket: head.behind(at),
            }),
            // An idle pass, whose own listing still ends there.
            (None, Some(found)) if head.by_record.passes_on && stands => Some(Self {
                set_at: own,
                ..found
            }),
            (_, found) => head.brought(own).or(found),
        }
    }
}

/// The requirement an acquisition carries, from this process's local
/// evidence (`local`, with the generation of the hold that froze it) and
/// the record's (`record`, with the record's generation). Not a numeric
/// maximum of positions: whichever was established by the later hold of
/// this lineage covers the other. A local entry at or above the record's
/// generation is this process's own hold, which inherited the record's
/// requirement and verified or kept it; a record above the entry (after
/// retirement, only this process's own attempt, whose bytes carried the
/// entry) covers it.
pub fn combine(
    local: Option<(Requirement, u64)>,
    record: Option<(Requirement, u64)>,
) -> Option<Requirement> {
    match (local, record) {
        (Some((l, gl)), Some((r, gr))) => Some(if gl >= gr { l } else { r }),
        (Some((l, _)), None) => Some(l),
        (None, Some((r, _))) => Some(r),
        (None, None) => None,
    }
}

/// Whether a restore's selected chain covers a required floor (ADR 0035,
/// section 3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proof {
    /// Proven: no floor to reach, the exact position with its checksum,
    /// or a validated object on the chain in a generation above the
    /// floor's stamp.
    Proven,
    /// The exact position is on the chain: proven once its checksum, known
    /// only by replaying it, matches.
    NeedsReplay,
    /// Nothing on the chain proves it: the listing may be behind; list
    /// again within the bound, then refuse.
    Missing,
    /// The exact position is on the chain with another checksum: a
    /// conflicting history, not a visibility miss.
    Conflict,
}

/// Proves `floor` against the selected chain `chain`: each object's
/// position, ascending (base snapshot first), with the database checksum
/// after it when known (replayed). A larger transaction id, or a
/// generation above the floor's head generation but not above its stamp,
/// proves nothing; so does an object on another branch (not in `chain`).
/// Every generation above the stamp could upload only after verifying its
/// predecessor's requirement, by induction this floor (capability gating:
/// no writer that skips this check writes after a floor was established).
pub fn prove(
    floor: Option<&Requirement>,
    chain: &[(crate::replication::SegmentId, Option<u64>)],
) -> Proof {
    let Some(floor) = floor else {
        return Proof::Proven;
    };
    let Position::Known {
        generation,
        txid,
        checksum,
    } = floor.head
    else {
        return Proof::Proven;
    };
    if let Some((_, sum)) = chain
        .iter()
        .find(|(id, _)| id.generation == generation && id.txid == txid)
    {
        return match sum {
            Some(s) if *s == checksum => Proof::Proven,
            Some(_) => Proof::Conflict,
            None => Proof::NeedsReplay,
        };
    }
    if chain.iter().any(|(id, _)| id.generation > floor.set_at) {
        return Proof::Proven;
    }
    Proof::Missing
}

/// Whether an object at one of `left`, which a restore would leave out since the app takes
/// it no more (ADR 0051, section 7), may hold an acknowledged write, though what else is
/// there is one whole chain up to `head` and proves `floor`.
///
/// One that others lie past cannot: the chain covers it, or it is on another branch, as
/// for any restore. One past the end can, unless the last holder recorded where its
/// acknowledged writes ended. After a crash `floor` is that of the hold before, and says
/// nothing of what was acknowledged since.
pub fn may_be_needed(
    left: &[crate::replication::SegmentId],
    head: crate::replication::SegmentId,
    floor: Option<&Requirement>,
) -> bool {
    let recorded = floor.is_some_and(|floor| {
        matches!(floor.head, Position::Known { .. }) && floor.completeness == Completeness::Complete
    });
    let past = |id: &crate::replication::SegmentId| {
        (id.generation, id.txid) > (head.generation, head.txid)
    };
    !recorded && left.iter().any(past)
}

/// Proof 1 beyond the planner's snapshot stop (ADR 0035, section 3): the
/// plan starts from snapshot `base`, above an exact floor the chain does
/// not show. Proven if the floor's own position is listed (a segment or a
/// snapshot) and `base` links back to it through listed segments, each
/// naming its parent: the selected chain descends from the floor, though
/// the restore never replays it.
pub fn linked_back(
    floor: Option<&Requirement>,
    base: crate::replication::SegmentId,
    listing: &crate::replication::Listing,
) -> bool {
    use crate::replication::SegmentId;
    let Some(Requirement {
        head: Position::Known {
            generation, txid, ..
        },
        ..
    }) = floor
    else {
        return false;
    };
    let target = SegmentId {
        generation: *generation,
        txid: *txid,
    };
    let listed =
        listing.segments.iter().any(|s| s.id == target) || listing.snapshots.contains(&target);
    if !listed {
        return false;
    }
    descends(base, target, listing)
}

/// Proof 4 (ADR 0035, amendment of 2026-12-24), asked only once the chain has
/// proven nothing ([`Proof::Missing`]): the floor was collected by the holder
/// that set it. Proven if the plan starts from snapshot `base` of the stamp's own
/// generation, past the floor, whose segment is listed: what a collection leaves
/// ([`crate::replication::collectable`]).
///
/// A holder may set a floor and go on (ADR 0046, W7). Its later snapshots make
/// the object at that head unneeded, and no later generation tells. But it had
/// verified that head, or written it, and one generation writes one line: what it
/// holds past the floor's transaction was built on it.
///
/// Only the stamp's generation: one below it may have left a snapshot of an
/// upload that landed late, beside what the stamp's holder built on.
pub fn collected_by_its_holder(
    floor: Option<&Requirement>,
    base: crate::replication::SegmentId,
    listing: &crate::replication::Listing,
) -> bool {
    let Some(Requirement {
        head: Position::Known { txid, .. },
        set_at,
        ..
    }) = floor
    else {
        return false;
    };
    base.generation == *set_at && base.txid > *txid && listing.segments.iter().any(|s| s.id == base)
}

/// Whether the history at `from` was built on `target`: listed segments lead
/// from it back to `target`, each naming its parent. A position that is
/// merely listed is not enough: an upload that landed after its hold ended
/// stays listed, off the chain, until a later snapshot passes it.
pub fn descends(
    from: crate::replication::SegmentId,
    target: crate::replication::SegmentId,
    listing: &crate::replication::Listing,
) -> bool {
    let parents: std::collections::BTreeMap<_, _> = listing
        .segments
        .iter()
        .map(|s| (s.id, s.parent()))
        .collect();
    let mut at = from;
    // Each step lowers the txid: at most one step per transaction.
    while at.txid > target.txid {
        let Some(&parent) = parents.get(&at) else {
            return false;
        };
        at = parent;
    }
    at == target
}

/// One actor's local evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalHead {
    /// The ownership generation of the hold that froze it.
    pub generation: u64,
    /// What it requires.
    pub requirement: Requirement,
    /// Generations this process tried to acquire the actor at while the
    /// entry lived: a released record at one of them may be this
    /// process's own unresolved acquisition, which inherited nothing it
    /// could publish, so it retires nothing.
    attempts: Vec<u64>,
    /// The generations tried by the acquisitions that carry it and have not
    /// finished (landed, failed, or their unresolved write resolved), one
    /// each: while any lasts, a landed release only marks it
    /// ([`LocalHeads::released`]). By generation, so that an acquisition
    /// that carried an earlier entry of the key ends no reservation of this
    /// one: every one of this entry tried a generation above it.
    reserved: Vec<u64>,
    /// The release of its hold landed while it was reserved.
    released: bool,
}

/// How many attempted generations an entry remembers.
const ATTEMPTS_KEPT: usize = 64;

/// The local evidence, by ownership record key. No runtime: the server
/// keeps it under a synchronous mutex taken after its live-hold set and
/// never across an await.
#[derive(Debug, Default)]
pub struct LocalHeads {
    by_key: HashMap<String, LocalHead>,
}

impl LocalHeads {
    /// Registers what `hold` froze as it ended (before its cell empties or
    /// its release is sent). An entry of a later generation is kept: it
    /// already covers this one by inheritance.
    pub fn register(&mut self, hold: &Hold) {
        let Some(requirement) = Requirement::frozen(hold) else {
            return;
        };
        match self.by_key.get(&hold.key) {
            Some(e) if e.generation > hold.generation => {}
            _ => {
                self.by_key.insert(
                    hold.key.clone(),
                    LocalHead {
                        generation: hold.generation,
                        requirement,
                        attempts: Vec::new(),
                        reserved: Vec::new(),
                        released: false,
                    },
                );
            }
        }
    }

    /// The preparation of an acquisition of `key` at `attempted`, after
    /// the authoritative read found `record` (`None`: absent) and before
    /// the conditional write: the requirement the acquisition carries, its
    /// entry reserved for it until [`Self::finished`] or
    /// [`Self::transferred`]. `None` reserves nothing.
    ///
    /// The entry goes at once only on a proof no later read can undo: the
    /// record names another holder (not this node's process
    /// `node`/`instance`) at the entry's generation or above, or names
    /// nobody at a strictly higher generation that this process never
    /// tried. Above it, that is a remote successor. At the entry's own
    /// generation it is another incarnation of the key (#800): this process
    /// wrote that generation, and only one holder can.
    ///
    /// An absent record, or one below the entry's generation, whoever it
    /// names, is another incarnation's too, if the read is current: only a
    /// delete, a whole-app replacement or a removal (ADR 0054) removes a
    /// record, each with the history it names, and a key's generations only
    /// rise. The acquisition then carries nothing, neither floor nor
    /// `set-at`. But a stale read looks the same, so the entry stays, and
    /// goes once the acquisition's write has landed
    /// ([`Self::transferred`]): conditional on what was read, a stale read's
    /// never does.
    ///
    /// A record naming this process at a higher generation is its own
    /// unresolved acquisition: it inherited the entry, and keeps it. A
    /// record released at the entry's generation, or at one this process
    /// tried, may be its own, and keeps it too. The caller never calls this
    /// for an unreadable record or a failed read: they prove nothing.
    pub fn prepare(
        &mut self,
        key: &str,
        record: Option<&OwnerRecord>,
        attempted: u64,
        node: &str,
        instance: &str,
    ) -> Option<Requirement> {
        let entry = self.by_key.get(key)?;
        let record = record.filter(|r| r.generation >= entry.generation)?;
        let succeeded = match &record.holder {
            Some((n, i)) => !(n == node && i == instance),
            None => {
                record.generation > entry.generation && !entry.attempts.contains(&record.generation)
            }
        };
        if succeeded {
            self.by_key.remove(key);
            return None;
        }
        let entry = self.by_key.get_mut(key)?;
        entry.reserved.push(attempted);
        if !entry.attempts.contains(&attempted) {
            if entry.attempts.len() >= ATTEMPTS_KEPT {
                entry.attempts.remove(0);
            }
            entry.attempts.push(attempted);
        }
        Some(entry.requirement)
    }

    /// Keeps the entry of the hold at `generation` past its release, as an
    /// acquisition that carries it does, until [`Self::finished`] at that
    /// same generation: a release that writes no head (an app whose records
    /// carry none) would leave the next hold here nothing to reach.
    pub fn keep(&mut self, key: &str, generation: u64) {
        if let Some(e) = self.by_key.get_mut(key)
            && e.generation == generation
        {
            // No attempt is made at the entry's own generation: this ends no
            // reservation of an acquisition, nor one of theirs this.
            e.reserved.push(generation);
        }
    }

    /// The acquisition of `key` at `attempted` failed, or its unresolved
    /// write was resolved, without a hold to inherit the entry: its
    /// reservation ends, if [`Self::prepare`] gave it one of this entry.
    pub fn finished(&mut self, key: &str, attempted: u64) {
        if let Some(e) = self.by_key.get_mut(key)
            && let Some(at) = e.reserved.iter().position(|g| *g == attempted)
        {
            e.reserved.swap_remove(at);
            if e.reserved.is_empty() && e.released {
                self.by_key.remove(key);
            }
        }
    }

    /// The write of an acquisition of `key` landed, and its hold is about
    /// to be registered: whatever entry the key has ends. Either the hold
    /// inherited it, and registers its own when it ends, or the write
    /// proved it another incarnation's (see [`Self::prepare`]), at whatever
    /// generation. Called before the hold is registered: an entry the new
    /// hold itself leaves must not be the one that goes.
    ///
    /// Never for the record of a hold that ended here, met after a stale
    /// read: `Owners` gives no hold on it
    /// ([`crate::node_lease::AcquireError::StaleRecord`]).
    pub fn transferred(&mut self, key: &str) {
        self.by_key.remove(key);
    }

    /// The release of the hold at `generation` landed. Its entry ends
    /// (unless a later one replaced it), once no acquisition that read it
    /// is still unfinished: one may yet be registered or unresolved, and
    /// inherit it.
    pub fn released(&mut self, key: &str, generation: u64) {
        match self.by_key.get_mut(key) {
            Some(e) if e.generation == generation && !e.reserved.is_empty() => e.released = true,
            Some(e) if e.generation == generation => {
                self.by_key.remove(key);
            }
            _ => {}
        }
    }

    /// The entry of `key`, if any.
    pub fn get(&self, key: &str) -> Option<&LocalHead> {
        self.by_key.get(key)
    }

    /// How many actors have an entry.
    pub fn len(&self) -> usize {
        self.by_key.len()
    }

    /// Whether none has.
    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }
}

#[cfg(test)]
mod tests;
