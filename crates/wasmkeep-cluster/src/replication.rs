//! Restore planning (ADR 0007): which objects of an actor's bucket prefix to
//! apply, given a listing, so that every acknowledged write is restored and
//! nothing a stale owner uploaded after losing its lease is.
//!
//! Every segment's key names the generation of the segment it was built on,
//! so the objects form a tree of histories; the current one is the chain
//! ending at the newest segment of the highest generation. Pure functions of
//! names only: checksums are verified while applying.

use std::collections::{BTreeMap, BTreeSet};

/// A position in an actor's history: transaction `txid` as written by
/// lease generation `generation`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentId {
    /// Lease generation of the owner that wrote it.
    pub generation: u64,
    /// Transaction id.
    pub txid: u64,
}

/// The empty database, before transaction 1.
pub const EMPTY: SegmentId = SegmentId {
    generation: 0,
    txid: 0,
};

/// One uploaded transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Segment {
    /// Which transaction, by whom.
    pub id: SegmentId,
    /// Generation of the segment at `txid - 1` it was built on (0 for
    /// transaction 1, built on the empty database).
    pub parent_generation: u64,
}

impl Segment {
    /// The position this segment was applied on top of.
    pub fn parent(&self) -> SegmentId {
        if self.id.txid <= 1 {
            return EMPTY;
        }
        SegmentId {
            generation: self.parent_generation,
            txid: self.id.txid - 1,
        }
    }
}

/// What an actor's prefix holds, parsed from a listing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listing {
    /// `wal/<txid>-<generation>-<parent generation>.ltx`
    pub segments: Vec<Segment>,
    /// `snapshot/<txid>-<generation>.ltx`: the database at that position.
    pub snapshots: Vec<SegmentId>,
}

/// The objects to download and apply, in order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    /// The snapshot to start from; `None` to start from the empty database.
    pub snapshot: Option<SegmentId>,
    /// Segments after it, ascending.
    pub segments: Vec<SegmentId>,
}

impl Plan {
    /// Where the database is after applying the plan.
    pub fn head(&self) -> SegmentId {
        self.segments
            .last()
            .copied()
            .or(self.snapshot)
            .unwrap_or(EMPTY)
    }
}

/// Why a prefix cannot be restored without losing data.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// The current history refers to a segment that is not there.
    #[error("segment {missing:?} is missing from the current history")]
    Missing {
        /// The missing position.
        missing: SegmentId,
    },
    /// Two segment keys at one position (another parent generation): the
    /// history is not one chain. Create-only is per key, and the planner,
    /// `linked_back` and the replay index segments by position.
    #[error("two segments at {at:?}: the history has two objects for one position")]
    Duplicate {
        /// The position.
        at: SegmentId,
    },
}

/// Plans a restore (ADR 0007):
///
/// 1. The head is the newest segment of the highest generation.
/// 2. Follow parent links back to the empty database, stopping early at the
///    newest snapshot on the way.
/// 3. Apply that snapshot, then the segments after it, in order.
///
/// Uploads that landed after their owner lost the lease are on no chain
/// that a later generation built on, so they are not restored (unless
/// nobody wrote after them, in which case they are simply late commits).
pub fn plan_restore(listing: &Listing) -> Result<Plan, PlanError> {
    let mut parents: BTreeMap<SegmentId, SegmentId> = BTreeMap::new();
    for s in &listing.segments {
        // The same key listed twice is one object.
        if parents
            .insert(s.id, s.parent())
            .is_some_and(|p| p != s.parent())
        {
            return Err(PlanError::Duplicate { at: s.id });
        }
    }
    let snapshots: BTreeSet<SegmentId> = listing.snapshots.iter().copied().collect();

    let newest =
        |ids: &mut dyn Iterator<Item = SegmentId>| ids.max_by_key(|id| (id.generation, id.txid));
    let Some(head) =
        newest(&mut parents.keys().copied()).or_else(|| newest(&mut snapshots.iter().copied()))
    else {
        return Ok(Plan::default());
    };

    let mut chain = Vec::new();
    let mut at = head;
    let snapshot = loop {
        if at == EMPTY {
            break None;
        }
        if snapshots.contains(&at) {
            break Some(at);
        }
        let Some(&parent) = parents.get(&at) else {
            return Err(PlanError::Missing { missing: at });
        };
        chain.push(at);
        at = parent;
    };
    chain.reverse();
    Ok(Plan {
        snapshot,
        segments: chain,
    })
}

/// Whether what a hold restored is the actor's state from now on: nothing that an
/// earlier hold sent can still land and be picked in its place (ADR 0007, amendment
/// of 2026-12-29).
///
/// [`plan_restore`] takes the newest object of the highest generation. So an upload
/// of a hold between the one that wrote the history's end and the judging one, which
/// lands late, becomes the state at the next restore, and what the judging hold
/// restored never was. Until it is anchored, a hold tells nobody what it restored:
/// it first uploads something of its own, which is then the highest generation.
///
/// `end` is the generation that the history ends in (`None`: it is empty), `hold` the
/// judging hold's, and `quiet_for` how long the actor's record had gone unwritten when
/// this hold took it, by the bucket's stamp against the bucket's time (`None`: not
/// known, which anchors nothing). Anchored:
///
/// - an empty history: there is nothing to take back, and nothing is created for it;
/// - the end is this hold's own: it has uploaded;
/// - the end is of the hold just before: there is no hold in between;
/// - the record was quiet for `quiet` ms: nothing of an earlier hold lands any more
///   ([`crate::blob_sweep::QUIET_MS`]).
///
/// An upload of the hold that wrote the end can still land above it. That is a write
/// whose caller was told nothing, which takes effect late: no answer is taken back.
pub fn anchored(end: Option<u64>, hold: u64, quiet_for: Option<u64>, quiet: u64) -> bool {
    match end {
        None => true,
        Some(end) => {
            end == hold
                || crate::blob_sweep::settled(Some(end), hold.saturating_sub(1), quiet_for, quiet)
        }
    }
}

/// Key of a segment under an actor's prefix. Transaction first, so a
/// listing is in transaction order.
pub fn segment_key(segment: &Segment) -> String {
    format!(
        "wal/{:016x}-{:016x}-{:016x}.ltx",
        segment.id.txid, segment.id.generation, segment.parent_generation
    )
}

/// Key of a snapshot under an actor's prefix.
pub fn snapshot_key(id: SegmentId) -> String {
    format!("snapshot/{:016x}-{:016x}.ltx", id.txid, id.generation)
}

/// The objects of an actor's prefix that garbage collection may delete
/// (ADR 0012), as keys relative to the prefix: after a periodic snapshot
/// `snapshot` at `P = (h, t)`, which the owner of generation
/// `owner_generation` uploaded and had acknowledged, every segment or
/// snapshot below `t`, and every one of a generation below `h`, except the
/// snapshot itself and the segment at `P`.
///
/// The segment at `P` is kept because the planner picks the head from
/// segments first: with only the snapshot left, a segment of an earlier
/// generation landing late would become a head whose parent is gone.
///
/// Nothing is collectable (an empty list) unless the snapshot is the
/// owner's own (its generation is `owner_generation`) and both it and the
/// segment at `P` are in the listing. The caller is responsible for the
/// rest of ADR 0012's conditions: the snapshot's upload was created and
/// acknowledged by the owner, and its lease is valid when deleting.
pub fn collectable(listing: &Listing, owner_generation: u64, snapshot: SegmentId) -> Vec<String> {
    let at_p = listing.segments.iter().any(|s| s.id == snapshot);
    if snapshot.generation != owner_generation || !at_p || !listing.snapshots.contains(&snapshot) {
        return Vec::new();
    }
    let below = |id: SegmentId| id.txid < snapshot.txid || id.generation < snapshot.generation;
    let segments = listing
        .segments
        .iter()
        .filter(|s| s.id != snapshot && below(s.id))
        .map(segment_key);
    let snapshots = listing
        .snapshots
        .iter()
        .filter(|&&id| id != snapshot && below(id))
        .map(|&id| snapshot_key(id));
    segments.chain(snapshots).collect()
}

/// Splits `gone`, which [`collectable`] gave: first what a delete with its
/// reset at `reset` made unneeded, which an erase deletes whatever the retention
/// window (ADR 0012); then the rest, which keeps it: the reset itself and the
/// snapshot at it, which hold no row and say when the delete came, and what was
/// written since.
pub fn split_erased(gone: Vec<String>, reset: SegmentId) -> (Vec<String>, Vec<String>) {
    let before = |id: SegmentId| id.txid < reset.txid || id.generation < reset.generation;
    gone.into_iter().partition(|key| {
        let one = Listing::from_keys([key.as_str()]);
        one.segments.iter().any(|s| before(s.id)) || one.snapshots.iter().any(|id| before(*id))
    })
}

/// The idle pass's deletion rule (ADR 0042, section 3): for a holder that
/// acquired a *released* ownership record of generation
/// `released_generation` unchanged, and uploads nothing, the snapshot it
/// may compact from and the keys it may delete, relative to the prefix.
///
/// The snapshot `S` is the newest one of generation `released_generation`
/// whose segment (at the same position `P`) is also listed; the keys are
/// [`collectable`]`(listing, released_generation, S)`: every object with a
/// txid below `P`'s or a generation below `released_generation`, except `S`
/// and the segment at `P`. What is kept besides those two is what has both
/// a txid at or above `P`'s and a generation at or above
/// `released_generation`. A later generation's object below `P`'s txid
/// would be deleted; the precondition below is what makes one impossible
/// (every later hold restores from a listing that has `P`, and builds
/// above it). `None` if there is no such snapshot: nothing to do.
///
/// Why the released generation and not any snapshot at the head: a
/// snapshot key names the position's generation, not its uploader. A hold
/// that restored and wrote nothing can upload a snapshot at a previous
/// owner's head, and collecting from it can break a restore (ADR 0012,
/// condition 2). With the record still naming `released_generation`, no
/// hold existed after it, so only that generation can have uploaded a
/// snapshot keyed with it, and it snapshots only at its acknowledged
/// head. The caller is responsible for that precondition (the record
/// acquired unchanged since the release) and for the retention window.
pub fn idle_collectable(
    listing: &Listing,
    released_generation: u64,
) -> Option<(SegmentId, Vec<String>)> {
    let snapshot = listing
        .snapshots
        .iter()
        .filter(|s| s.generation == released_generation)
        .filter(|&&s| listing.segments.iter().any(|seg| seg.id == s))
        .max_by_key(|s| s.txid)
        .copied()?;
    Some((
        snapshot,
        collectable(listing, released_generation, snapshot),
    ))
}

/// What the holder of generation `own` may delete below a snapshot that is there, while
/// the acknowledged head of its hold is `head` (ADR 0051, section 7): the snapshot, and
/// the keys, as [`idle_collectable`] gives them.
///
/// Once it wrote, a snapshot of its own (ADR 0012). Before that, one of the hold right
/// before it, at or below the head that this one restored. Every acquisition raises the
/// generation by one, so no other hold was in between, whose upload could still come and
/// need what lies below: that is the danger which ADR 0012's second condition is about.
///
/// **What that stands on: no hold lies unseen between the head's generation and `own`.**
/// While the ownership record is there it says so itself, since every write of it raises
/// the generation, that of `actor accept-loss` too. An actor without a record gets its
/// first generation above the keys that its history has and above the app's generation
/// floor ([`crate::generation_floor::seed`]). So whatever takes a record away raises the
/// floor to its generation before:
///
/// - a removal ([`crate::removal`]), before its mark, and whoever finishes a mark that was
///   left, before anything is deleted; a round of the removal pass raises it once for all
///   that it will take;
/// - `backup restore --in-place`, to one above every record, mark and history that it
///   replaces. In between, the app is closed to every acquisition;
/// - `app delete` takes the floor too, with every history: nothing is left to delete below.
///
/// The floor that a new app gets is 0, only while nothing of it is there. A record that
/// somebody deletes by hand is not covered, here as for every other rule on generations.
///
/// And one above the restored head is not its to count on: it landed after the restore,
/// and what this hold writes next follows the head, which would go.
pub fn holder_collectable(
    listing: &Listing,
    own: u64,
    head: SegmentId,
) -> Option<(SegmentId, Vec<String>)> {
    if head.generation != own && head.generation.checked_add(1) != Some(own) {
        return None;
    }
    let (snapshot, gone) = idle_collectable(listing, head.generation)?;
    (snapshot.txid <= head.txid).then_some((snapshot, gone))
}

fn hex16(s: &str) -> Option<u64> {
    (s.len() == 16 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| u64::from_str_radix(s, 16).ok())
        .flatten()
}

impl Listing {
    /// The highest generation any segment or snapshot names (as its own or
    /// as its parent), 0 for none: an actor's first ownership record goes
    /// above it, so no hold reuses a generation its keys already carry
    /// (ADR 0020, section 6).
    pub fn highest_generation(&self) -> u64 {
        let segments = self
            .segments
            .iter()
            .flat_map(|s| [s.id.generation, s.parent_generation]);
        let snapshots = self.snapshots.iter().map(|s| s.generation);
        segments.chain(snapshots).max().unwrap_or(0)
    }

    /// Sorts keys relative to an actor's prefix into a listing; anything
    /// else is ignored.
    pub fn from_keys<'a>(keys: impl IntoIterator<Item = &'a str>) -> Self {
        let mut listing = Self::default();
        for key in keys {
            if let Some(name) = key
                .strip_prefix("wal/")
                .and_then(|n| n.strip_suffix(".ltx"))
            {
                let mut parts = name.split('-');
                if let (Some(t), Some(g), Some(p), None) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                    && let (Some(txid), Some(generation), Some(parent_generation)) =
                        (hex16(t), hex16(g), hex16(p))
                    && txid > 0
                {
                    listing.segments.push(Segment {
                        id: SegmentId { generation, txid },
                        parent_generation,
                    });
                }
            } else if let Some(name) = key
                .strip_prefix("snapshot/")
                .and_then(|n| n.strip_suffix(".ltx"))
                && let Some((t, g)) = name.split_once('-')
                && let (Some(txid), Some(generation)) = (hex16(t), hex16(g))
            {
                listing.snapshots.push(SegmentId { generation, txid });
            }
        }
        listing
    }
}

#[cfg(test)]
mod tests;
