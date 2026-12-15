//! The takeover of a write held by a witness ([ADR 0046], section 3 and its
//! second amendment): who the witness of a tenure is, how a hold resolves
//! the tail its record carries before it restores, and the operator's
//! acceptance of a loss. The node and the simulations drive these same
//! functions.
//!
//! - [`choose_witness`]: the rendezvous choice for the actor over the live
//!   nodes that announce `witness` and publish their store's id, the owner
//!   left out (section 3.2). None means a strict tenure.
//! - [`resolve`]: rule 2. A tail already covered by the chain the restore
//!   selects (a segment of a later generation, rule 6) is resolved without
//!   asking its store. Otherwise the named store is asked to seal the
//!   tail's generation at the head of that chain; what it returns above
//!   that head is checked to be one chain, uploaded in order, and only then
//!   is the store told it landed. The hold is marked resolved last, under
//!   its cell's lock. Each step can be repeated: a seal asked twice answers
//!   the same, and an upload puts the same bytes under the same key.
//! - [`accept_loss`]: the operator's write that gives a pointer up, one
//!   generation up, naming nobody, with neither field and no recorded head.
//!
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::future::Future;

use crate::hold_cell::Late;
use crate::lease::{Bucket, BucketError};
use crate::node_lease::OwnerRecord;
use crate::recorded_head::{NodeName, RecordedHead, StoreId as RecordStore, Tail, Witness};
use crate::replication::{Listing, Segment, SegmentId, plan_restore};
use crate::witness::codec::Message;
use crate::witness::{Append, Position, StoreId};

/// The witness of a tenure of the actor at `key` (its encoded address, as
/// placement takes it) acquired by `owner`: the highest rendezvous weight
/// among `candidates` (each a live node of the app that announces
/// `witness`, with its store's id from its heartbeat), the owner left out.
/// Equal to the second weight over every candidate when the owner is the
/// first. `None`: no such node, a strict tenure.
pub fn choose_witness<'a>(
    key: &str,
    owner: &str,
    candidates: impl IntoIterator<Item = (&'a str, StoreId)>,
) -> Option<Witness> {
    let candidates: Vec<(&str, StoreId)> = candidates
        .into_iter()
        .filter(|(node, _)| *node != owner)
        .collect();
    let best = crate::placement::best(key, candidates.iter().map(|(n, _)| *n))?;
    let (node, store) = candidates.iter().find(|(n, _)| *n == best)?;
    Some(Witness {
        node: NodeName::new(node)?,
        store: RecordStore(store.0),
    })
}

/// [`choose_witness`] for a tenure that writes its record again (ADR
/// 0046, the holder's second write): over the candidates this tenure has
/// not named (`named`), `leaving` (the store its record names now, if it
/// is to be left) left out too. A tenure names each store at most once.
pub fn choose_witness_again<'a>(
    key: &str,
    owner: &str,
    candidates: impl IntoIterator<Item = (&'a str, StoreId)>,
    named: &crate::hold_cell::Named,
    leaving: Option<RecordStore>,
) -> Option<Witness> {
    choose_witness(
        key,
        owner,
        candidates.into_iter().filter(|(_, store)| {
            let store = RecordStore(store.0);
            !named.store(store) && leaving != Some(store)
        }),
    )
}

/// The witness an acquisition of a `peer-held` tenure writes in the new
/// record, the gate of `wasmkeep-owner 3` read open (ADR 0046, amendment
/// of 2026-12-14): none on a node that tends its tenures (`tends`, the
/// floor at [`REWRITE_SINCE`]), whose holder names the store `chosen`
/// would give by a second write of its record once its restore is
/// verified and that store answered under its id. A record written at
/// acquisition from a view that may still list a node that stopped would
/// otherwise point at that node's store before the tenure can acknowledge
/// anything, and a tenure lost before its restore finished would leave a
/// takeover a tail on a store that may since have been replaced. Below
/// that floor no record is written twice: the witness is named here, as
/// before.
pub fn named_at_acquisition(
    tends: bool,
    chosen: impl FnOnce() -> Option<Witness>,
) -> Option<Witness> {
    if tends { None } else { chosen() }
}

/// The first release in which a holder writes its own record a second
/// time, or takes its level back on the store its record names.
pub const REWRITE_SINCE: crate::app_format::floor::Minor = crate::app_format::floor::Minor {
    major: 0,
    minor: 13,
};

/// Whether a hold may write its record again, or resume its level, in an
/// app whose upgrade floor is `floor` (`None`: no floor recorded) and
/// whose gate of `wasmkeep-owner 3` reads `owner_3_gate` (ADR 0046): only
/// with that gate open and the floor at [`REWRITE_SINCE`] or above. Below
/// that floor a node of the release before may be live, and a holder
/// behaves as that release does: it never writes its record twice. There
/// is no format of its own: a rewritten record is a `wasmkeep-owner 3`
/// record, or a version 2 one. The floor does not tell 0.13.0 from 0.13.1,
/// which may run side by side above it: what a store of 0.13.0 refuses is
/// asked of it only where [`opens`] says so.
pub fn may_rewrite(floor: Option<crate::app_format::floor::Minor>, owner_3_gate: bool) -> bool {
    owner_3_gate && crate::app_format::floor::in_force(floor) >= REWRITE_SINCE
}

/// Whether a hold may tell a store where the bucket is at `at`, for its
/// tenure `generation`, before its level comes back there or a second
/// write of its record names it: `at` is of the tenure's own generation,
/// or the store's node announces `witness-open` now (`announces_open`,
/// read from the live view at each action, never kept). A store of 0.13.0
/// refuses a position of an earlier generation, which a hold that has
/// landed nothing of its own generation yet would send (generation 0, an
/// empty history, is earlier too); the floor does not fence such a store,
/// since 0.13.0 and 0.13.1 share it and a node may roll back.
pub fn opens(generation: u64, at: Position, announces_open: bool) -> bool {
    at.generation == generation || announces_open
}

/// The store id of a record's pointer, as the witness's calls name it.
pub fn store_of(tail: &Tail) -> StoreId {
    StoreId(tail.store.0)
}

/// Whether the chain whose head is `head` already covers `tail` (rule 6):
/// it holds a segment of a later generation, which was uploaded only by a
/// hold that resolved the tail first (ADR 0035, section 3).
pub fn covered(tail: &Tail, head: Position) -> bool {
    head.generation > tail.generation
}

/// Whether a chain whose head is `head` reaches `top`: `top` itself or a
/// later position in its generation, or any later generation. What a
/// restore after a resolution must list before it restores, so that a
/// listing behind the tail's uploads is listed again, not restored.
pub fn reaches(head: Position, top: Position) -> bool {
    head.generation > top.generation || (head.generation == top.generation && head.txid >= top.txid)
}

/// What a store answered a seal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sealed {
    /// Sealed: what it holds above the head, in order.
    Tail(Vec<Append>),
    /// The head given is behind what the store knows landed (a listing
    /// behind the bucket): list again.
    Behind,
}

/// Why a store's answer counts as no answer (section 3.3, the store id):
/// the takeover waits, as for a silent witness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Silence {
    /// No answer in time, or the node is not reachable.
    NoAnswer(String),
    /// The store that answered has another id: its node came back with
    /// another disk, and "nothing held" from it proves nothing.
    OtherStore,
    /// The store answered with an error (a poisoned disk, a refusal).
    Failed(String),
}

impl std::fmt::Display for Silence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoAnswer(why) => write!(f, "no answer: {why}"),
            Self::OtherStore => f.write_str("another store answered under that node"),
            Self::Failed(why) => write!(f, "it answered with an error: {why}"),
        }
    }
}

/// The head of the chain a restore of `listing` selects
/// ([`plan_restore`]): `Position::default()` for an empty history.
///
/// # Errors
/// The listing is not one restorable history.
pub fn listed_head(listing: &Listing) -> Result<Position, String> {
    let head = plan_restore(listing).map_err(|e| e.to_string())?.head();
    Ok(Position {
        generation: head.generation,
        txid: head.txid,
    })
}

/// What a store's answer to a seal means for a takeover, the store named
/// `store` (the second amendment, the store id): its tail; "behind" for a
/// refusal by that store (it refuses a head behind what it knows landed,
/// and answers every refusal alike, so one that keeps refusing is waited
/// for); anything from another store id is no answer.
///
/// # Errors
/// The answer counts as none.
pub fn sealed(answer: Message, store: StoreId) -> Result<Sealed, Silence> {
    sealed_inner(answer, store, Fault::None)
}

/// [`sealed`] with a deliberate fault (simulation builds only).
///
/// # Errors
/// As [`sealed`].
#[cfg(madsim)]
pub fn sealed_with(answer: Message, store: StoreId, fault: Fault) -> Result<Sealed, Silence> {
    sealed_inner(answer, store, fault)
}

fn sealed_inner(answer: Message, store: StoreId, fault: Fault) -> Result<Sealed, Silence> {
    let _ = fault;
    match answer {
        Message::Tail { store: s, entries } if s == store => Ok(Sealed::Tail(entries)),
        #[cfg(madsim)]
        Message::Failed { store: s } if s == store && fault == Fault::FailedAsEmpty => {
            Ok(Sealed::Tail(Vec::new()))
        }
        Message::Failed { store: s } if s == store => Ok(Sealed::Behind),
        other => match answered_by(&other) {
            Some(s) if s != store => Err(Silence::OtherStore),
            _ => Err(Silence::Failed(format!("{other:?}"))),
        },
    }
}

/// The store an answer names.
pub fn answered_by(message: &Message) -> Option<StoreId> {
    match message {
        Message::Held { store }
        | Message::NoRoom { store }
        | Message::LandedOk { store }
        | Message::Tail { store, .. }
        | Message::Failed { store } => Some(*store),
        _ => None,
    }
}

/// What a resolution needs from its caller: the bucket and the store.
pub trait TailCalls {
    /// A fresh listing of the actor's history: the chain a restore would
    /// select now is planned from it ([`listed_head`]).
    fn listing(&mut self) -> impl Future<Output = Result<Listing, String>> + Send;
    /// Asks `tail`'s store to seal its generation at `head`.
    fn seal(
        &mut self,
        tail: &Tail,
        head: Position,
    ) -> impl Future<Output = Result<Sealed, Silence>> + Send;
    /// Uploads one segment of the tail to the bucket, under the key its
    /// owner would have used, create-only (an object already there with
    /// the same bytes is this upload's). [`resolve`] calls it one segment
    /// at a time, in order, and stops at the first failure: a tenure's
    /// segments land in order, which the witness store's sweep rests on
    /// (#621).
    fn upload(&mut self, append: &Append) -> impl Future<Output = Result<(), String>> + Send;
    /// Tells `tail`'s store the bucket holds its generation up to `at`.
    fn landed(
        &mut self,
        tail: &Tail,
        at: Position,
    ) -> impl Future<Output = Result<(), Silence>> + Send;
    /// The store sealed `tail` at `head` and returned `entries` segments,
    /// checked as one chain: called once, before the first upload, so that
    /// a takeover interrupted between its seal and its uploads can be told
    /// apart (the node logs and counts it). Nothing by default.
    fn started(&mut self, tail: &Tail, head: Position, entries: usize) {
        let _ = (tail, head, entries);
    }
}

/// How a tail was resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    /// Covered by a later generation in the bucket (rule 6): the store was
    /// not asked.
    Covered {
        /// The head of the chain that covers it: what the restore must
        /// list ([`reaches`]).
        head: Position,
    },
    /// Sealed, and what the store returned uploaded.
    Uploaded {
        /// Segments uploaded.
        count: usize,
        /// The position the restore must list before it restores
        /// ([`reaches`]): the last segment uploaded, else the head sealed.
        top: Position,
        /// Whether the store was told they landed. Not required: the bucket
        /// holds them; a store not told keeps their files until it is.
        landed: bool,
    },
}

/// Why a tail was not resolved. The hold keeps it, and its release keeps
/// it in the record (rule 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unresolved {
    /// The store did not answer, or its answer counts as none.
    Silent(Silence),
    /// The bucket failed a listing or an upload.
    Bucket(String),
    /// Every listing was behind what the store knows landed.
    Behind,
    /// What the store returned is not one chain on the bucket's head.
    NotAChain(String),
    /// The hold ended or lapsed before it was marked resolved.
    Late,
}

impl std::fmt::Display for Unresolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Silent(s) => write!(f, "the witness's store: {s}"),
            Self::Bucket(why) => write!(f, "the bucket: {why}"),
            Self::Behind => f.write_str("every listing was behind what the store knows landed"),
            Self::NotAChain(why) => write!(f, "the sealed tail is not one chain: {why}"),
            Self::Late => f.write_str("the hold ended before its tail was resolved"),
        }
    }
}

/// Listings a resolution tries before it gives up on a store that says
/// the bucket's head is behind.
pub const LISTINGS: usize = 3;

/// A deliberately broken resolution, for the simulations' mutation tests
/// only (simulation builds).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fault {
    /// The real code.
    #[default]
    None,
    /// Rule 6 judged at the tail's own generation as well: a chain that
    /// ends in the tail's generation is taken as covering it.
    CoveredAtItsGeneration,
    /// The store is told the tail landed before it is uploaded.
    LandedFirst,
    /// A refusal by the named store is read as an empty tail.
    FailedAsEmpty,
}

#[cfg(not(madsim))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Fault {
    #[default]
    None,
}

/// Resolves `tail` for the actor named `actor` on the witness (rule 2),
/// then marks the hold resolved with `mark` (its cell's lock and validity
/// check). See the module documentation.
///
/// # Errors
/// Why it was not resolved: the hold keeps the tail.
pub async fn resolve<C: TailCalls + Send>(
    tail: &Tail,
    actor: &str,
    calls: &mut C,
    mark: impl FnOnce() -> Result<(), Late> + Send,
) -> Result<Resolved, Unresolved> {
    resolve_inner(tail, actor, calls, mark, Fault::None).await
}

/// [`resolve`] with a deliberate fault (simulation builds only).
///
/// # Errors
/// As [`resolve`].
#[cfg(madsim)]
pub async fn resolve_with<C: TailCalls + Send>(
    tail: &Tail,
    actor: &str,
    calls: &mut C,
    mark: impl FnOnce() -> Result<(), Late> + Send,
    fault: Fault,
) -> Result<Resolved, Unresolved> {
    resolve_inner(tail, actor, calls, mark, fault).await
}

async fn resolve_inner<C: TailCalls + Send>(
    tail: &Tail,
    actor: &str,
    calls: &mut C,
    mark: impl FnOnce() -> Result<(), Late> + Send,
    fault: Fault,
) -> Result<Resolved, Unresolved> {
    let mut tries = 0;
    let (head, entries) = loop {
        let listing = calls.listing().await.map_err(Unresolved::Bucket)?;
        let head = listed_head(&listing).map_err(Unresolved::Bucket)?;
        #[cfg(madsim)]
        let covers = covered(tail, head)
            || (fault == Fault::CoveredAtItsGeneration && head.generation == tail.generation);
        #[cfg(not(madsim))]
        let covers = covered(tail, head);
        if covers {
            mark().map_err(|_| Unresolved::Late)?;
            return Ok(Resolved::Covered { head });
        }
        match calls.seal(tail, head).await.map_err(Unresolved::Silent)? {
            Sealed::Tail(entries) => match chain(tail, actor, &listing, head, &entries) {
                Ok(()) => break (head, entries),
                // Its base is not in this listing: one behind the bucket.
                Err(Chain::Unlisted) => {}
                Err(Chain::Broken(why)) => return Err(Unresolved::NotAChain(why)),
            },
            Sealed::Behind => {}
        }
        tries += 1;
        if tries >= LISTINGS {
            return Err(Unresolved::Behind);
        }
    };
    calls.started(tail, head, entries.len());
    let top = entries.last().map_or(head, |a| a.segment);
    let mut landed = false;
    #[cfg(madsim)]
    if fault == Fault::LandedFirst && !entries.is_empty() {
        landed = calls.landed(tail, top).await.is_ok();
    }
    for append in &entries {
        calls.upload(append).await.map_err(Unresolved::Bucket)?;
    }
    if !entries.is_empty() && !landed {
        landed = calls.landed(tail, top).await.is_ok();
    }
    let _ = fault;
    mark().map_err(|_| Unresolved::Late)?;
    Ok(Resolved::Uploaded {
        count: entries.len(),
        top,
        landed,
    })
}

/// Why what a store returned is not uploaded.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Chain {
    /// Not one chain of the tail's generation on the listed history.
    Broken(String),
    /// Its base is not on a chain of this listing: list again.
    Unlisted,
}

/// Whether `entries`, as a store returned them for `tail` sealed at
/// `head` (the head of `listing`), are one chain on that history: the
/// actor's, of the tail's generation, each the child of the one before,
/// the first the child of `head`, or, for a head of an earlier generation
/// (an earlier owner's late segment landed on the tenure's base), of a
/// base the restore selects once they are uploaded: a restore of `listing`
/// with them added ends at the last of them.
fn chain(
    tail: &Tail,
    actor: &str,
    listing: &Listing,
    head: Position,
    entries: &[Append],
) -> Result<(), Chain> {
    let Some(first) = entries.first() else {
        return Ok(());
    };
    let base = if first.parent != head && head.generation < tail.generation {
        first.parent
    } else {
        head
    };
    linked(tail, actor, base, entries).map_err(Chain::Broken)?;
    if base == head {
        return Ok(());
    }
    let mut with = listing.clone();
    with.segments.extend(entries.iter().map(|a| Segment {
        id: SegmentId {
            generation: a.segment.generation,
            txid: a.segment.txid,
        },
        parent_generation: a.parent.generation,
    }));
    let top = entries.last().map_or(head, |a| a.segment);
    match plan_restore(&with) {
        Ok(plan)
            if plan.head()
                == (SegmentId {
                    generation: top.generation,
                    txid: top.txid,
                }) =>
        {
            Ok(())
        }
        Ok(plan) => Err(Chain::Broken(format!(
            "a restore with it would end at {:?}, not {top:?}",
            plan.head()
        ))),
        Err(crate::replication::PlanError::Missing { .. }) => Err(Chain::Unlisted),
        Err(e) => Err(Chain::Broken(e.to_string())),
    }
}

/// Whether `entries` are the actor's, of the tail's generation, each the
/// child of the one before, the first the child of `base`.
fn linked(tail: &Tail, actor: &str, base: Position, entries: &[Append]) -> Result<(), String> {
    let mut parent = base;
    for a in entries {
        if a.actor != actor
            || a.generation != tail.generation
            || a.segment.generation != a.generation
        {
            return Err(format!(
                "a segment of {}@{} answered for {actor}@{}",
                a.actor, a.generation, tail.generation
            ));
        }
        if a.parent != parent {
            return Err(format!(
                "segment {:?} follows {:?}, not {parent:?}",
                a.segment, a.parent
            ));
        }
        parent = a.segment;
    }
    Ok(())
}

/// What a record's pointer gave up by [`accept_loss`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GivenUp {
    /// The witness or tail's node.
    pub node: NodeName,
    /// Its store.
    pub store: RecordStore,
    /// The generation whose writes it may have held: a tail's, or the
    /// generation of a record that named a witness.
    pub generation: u64,
    /// The generation the operator's record is written at.
    pub written_at: u64,
}

/// What [`accept_loss`] did to one record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Loss {
    /// Written: the record names nobody, one generation up, with neither
    /// field and its recorded head unknown.
    Accepted(GivenUp),
    /// No record under the key.
    Absent,
    /// The record carries neither a witness nor a tail: nothing to give up.
    NoPointer,
    /// The record's pointer is not the one asked about.
    NotNamed,
    /// Its holder is not free by the evidence an acquisition needs.
    Held {
        /// The holder's node.
        node: String,
    },
    /// The record cannot be decoded: left alone.
    Corrupt,
    /// The record changed between the read and the write: nothing written.
    Changed,
}

/// The record an operator's acceptance of a loss writes over `record`
/// (the second amendment, "Accepting a loss"): one generation up, naming
/// nobody, with neither field and its recorded head (ADR 0035) unknown, so
/// that no hold waits for a head the bucket never reaches (ADR 0035,
/// section 3). `None` if `record` carries no pointer or is version 1.
pub fn loss_accepted(record: &OwnerRecord) -> Option<OwnerRecord> {
    if !record.carries() {
        return None;
    }
    Some(OwnerRecord {
        holder: None,
        generation: record.generation.checked_add(1)?,
        recorded: Some(RecordedHead::UNKNOWN),
    })
}

/// The pointer `record` carries: its tail, or its witness at its own
/// generation.
pub fn pointer(record: &OwnerRecord) -> Option<(NodeName, RecordStore, u64)> {
    if let Some(t) = record.tail() {
        return Some((t.node, t.store, t.generation));
    }
    record
        .witness()
        .map(|w| (w.node, w.store, record.generation))
}

/// What the ownership records of an app say of one node as a witness
/// ([`records_naming`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Naming {
    /// Records whose pointer (their witness, or the tail they carry) names
    /// the node, whatever its store id.
    pub records: usize,
    /// Objects that could not be read as a record: each may name it.
    pub unreadable: usize,
    /// The keys of the first few that name it, after the folder.
    pub first: Vec<String>,
}

impl Naming {
    /// Whether no record can name the node.
    pub fn none(&self) -> bool {
        self.records == 0 && self.unreadable == 0
    }
}

/// Which ownership records under `owners` (an app's `owners/` folder, with
/// its `/`) name `node` as their witness or as the witness of an earlier
/// tenure: one listing and one read per record, as the removal of node
/// leases and `actor accept-loss --node` read them. A takeover of such an
/// actor after an unclean stop of its owner asks that node's store to seal,
/// and waits while it does not answer, whether or not the store holds
/// anything: a record names its witness even with an empty backlog. So a
/// drained node is not done with while this finds a record.
///
/// # Errors
/// The bucket did not answer.
pub async fn records_naming<B: crate::store::Store>(
    bucket: &B,
    owners: &str,
    node: &str,
) -> Result<Naming, BucketError> {
    let mut naming = Naming::default();
    for meta in bucket.list(owners).await? {
        // Gone since the listing: names nobody.
        let Some((body, _)) = bucket.get(&meta.key).await? else {
            continue;
        };
        match crate::node_lease::OwnerObject::decode(&body) {
            None => naming.unreadable += 1,
            Some(crate::node_lease::OwnerObject::Removed(_)) => {}
            Some(crate::node_lease::OwnerObject::Record(record)) => {
                if pointer(&record).is_some_and(|(named, _, _)| named.as_str() == node) {
                    naming.records += 1;
                    if naming.first.len() < 10 {
                        let name = meta.key.strip_prefix(owners).unwrap_or(&meta.key);
                        naming.first.push(name.to_owned());
                    }
                }
            }
        }
    }
    Ok(naming)
}

/// Gives up the pointer of the record at `key` (the second amendment,
/// "Accepting a loss"): read, judged and written conditionally on the
/// version read. `names` says whether its pointer is the one asked about;
/// `holder_free(node, instance)` whether its holder is free by the
/// evidence an acquisition needs (its node lease, read now).
///
/// # Errors
/// The bucket did not answer: nothing known to be written.
pub async fn accept_loss<B: Bucket>(
    bucket: &B,
    key: &str,
    names: impl FnOnce(&OwnerRecord) -> bool,
    holder_free: impl AsyncFnOnce(&str, &str) -> Result<bool, BucketError>,
) -> Result<Loss, BucketError> {
    let Some((body, version)) = bucket.get(key).await? else {
        return Ok(Loss::Absent);
    };
    // A removal's mark (ADR 0054): an ended actor, with no pointer.
    if crate::removal::Mark::decode(&body).is_some() {
        return Ok(Loss::NoPointer);
    }
    let Some(record) = OwnerRecord::decode(&body) else {
        return Ok(Loss::Corrupt);
    };
    let (Some(written), Some((node, store, generation))) =
        (loss_accepted(&record), pointer(&record))
    else {
        return Ok(Loss::NoPointer);
    };
    if !names(&record) {
        return Ok(Loss::NotNamed);
    }
    if let Some((holder, instance)) = &record.holder
        && !holder_free(holder, instance).await?
    {
        return Ok(Loss::Held {
            node: holder.clone(),
        });
    }
    match bucket.replace(key, written.encode(), &version).await {
        Ok(_) => Ok(Loss::Accepted(GivenUp {
            node,
            store,
            generation,
            written_at: written.generation,
        })),
        Err(BucketError::Conflict) => Ok(Loss::Changed),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::recorded_head::Position as Head;

    fn tail(generation: u64) -> Tail {
        Tail {
            node: NodeName::new("w").unwrap(),
            store: RecordStore([7; 16]),
            generation,
        }
    }

    fn p(generation: u64, txid: u64) -> Position {
        Position { generation, txid }
    }

    fn append(txid: u64, parent: Position) -> Append {
        Append {
            actor: "counter/a".into(),
            generation: 4,
            segment: p(4, txid),
            parent,
            bytes: vec![txid as u8],
        }
    }

    /// A node is counted for every record that names it as its witness or
    /// carries it as a tail, held or released, and for nothing else: not
    /// for a record it holds, nor one that names another node.
    #[tokio::test]
    async fn records_naming_a_node_as_witness_are_counted() {
        use crate::control::Keys as _;
        use crate::object_store::ObjectStoreBucket;
        let bucket = ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "wk",
        );
        let owners = "state/acme/shop/owners/";
        let witness = |node: &str| Witness {
            node: NodeName::new(node).unwrap(),
            store: RecordStore([7; 16]),
        };
        let record = |holder: Option<&str>, witness: Option<Witness>, tail: Option<Tail>| {
            OwnerRecord {
                holder: holder.map(|n| (n.to_owned(), "i".to_owned())),
                generation: 3,
                recorded: Some(RecordedHead {
                    witness,
                    tail,
                    ..RecordedHead::UNKNOWN
                }),
            }
            .encode()
        };
        let put = async |name: &str, body: Vec<u8>| {
            bucket
                .put_body(&format!("{owners}{name}"), body)
                .await
                .unwrap();
        };
        assert_eq!(
            records_naming(&bucket, owners, "w").await.unwrap(),
            Naming::default()
        );
        // Held elsewhere, naming it: the case a drain used to miss.
        put("c/held", record(Some("a"), Some(witness("w")), None)).await;
        // A tail carried by a released record.
        put("c/tail", record(None, None, Some(tail(2)))).await;
        // Held by it, naming another; naming nobody; another app's.
        put("c/own", record(Some("w"), Some(witness("b")), None)).await;
        put("c/plain", record(Some("a"), None, None)).await;
        bucket
            .put_body(
                "state/acme/blog/owners/c/x",
                record(Some("a"), Some(witness("w")), None),
            )
            .await
            .unwrap();
        let naming = records_naming(&bucket, owners, "w").await.unwrap();
        assert_eq!((naming.records, naming.unreadable), (2, 0));
        assert_eq!(naming.first, ["c/held", "c/tail"]);
        assert!(!naming.none());
        assert!(records_naming(&bucket, owners, "z").await.unwrap().none());
        // What cannot be read may name any node.
        put("c/junk", b"junk".to_vec()).await;
        let naming = records_naming(&bucket, owners, "z").await.unwrap();
        assert_eq!((naming.records, naming.unreadable), (0, 1));
        assert!(!naming.none());
        // A migration tombstone (0.8.x) no longer decodes since 0.15: it is
        // counted unreadable, never as naming nobody (#641).
        put(
            "c/moved",
            b"wasmkeep-owner moved\nstate/acme/shop/\n".to_vec(),
        )
        .await;
        let naming = records_naming(&bucket, owners, "z").await.unwrap();
        assert_eq!((naming.records, naming.unreadable), (0, 2));
        assert!(!naming.none());
    }

    #[test]
    fn the_witness_is_the_best_weight_with_the_owner_left_out() {
        let nodes = [
            ("a", StoreId([1; 16])),
            ("b", StoreId([2; 16])),
            ("c", StoreId([3; 16])),
        ];
        for key in ["c/x", "c/y", "c/z", "room/1"] {
            let all = crate::placement::best(key, nodes.iter().map(|(n, _)| *n)).unwrap();
            // The owner is the first weight: the witness is the second.
            let w = choose_witness(key, all, nodes.iter().copied()).unwrap();
            assert_ne!(w.node.as_str(), all);
            let second =
                crate::placement::best(key, nodes.iter().map(|(n, _)| *n).filter(|n| *n != all))
                    .unwrap();
            assert_eq!(w.node.as_str(), second);
            let (_, store) = nodes.iter().find(|(n, _)| *n == second).unwrap();
            assert_eq!(w.store.0, store.0);
            // Another owner: the first weight is the witness.
            let other = nodes.iter().map(|(n, _)| *n).find(|n| *n != all).unwrap();
            assert_eq!(
                choose_witness(key, other, nodes.iter().copied())
                    .unwrap()
                    .node
                    .as_str(),
                all
            );
        }
        // Only the owner, or nobody: a strict tenure.
        assert_eq!(choose_witness("c/x", "a", [("a", StoreId([1; 16]))]), None);
        assert_eq!(choose_witness("c/x", "a", []), None);
    }

    /// #581: a node that tends its tenures names none at acquisition (its
    /// holder names the store after the restore); below the floor that
    /// allows a second write, the acquisition names it, as before.
    #[test]
    fn a_tending_node_names_no_witness_at_acquisition() {
        let w = choose_witness("c/x", "a", [("b", StoreId([2; 16]))]);
        assert!(w.is_some());
        let mut asked = false;
        assert_eq!(
            named_at_acquisition(true, || {
                asked = true;
                w
            }),
            None
        );
        assert!(!asked, "nothing is chosen for a record that names none");
        assert_eq!(named_at_acquisition(false, || w), w);
    }

    #[test]
    fn rule_6_and_reaching_the_top() {
        assert!(covered(&tail(4), p(5, 1)));
        assert!(!covered(&tail(4), p(4, 9)));
        assert!(!covered(&tail(4), p(3, 9)));
        assert!(reaches(p(4, 3), p(4, 3)));
        assert!(reaches(p(5, 1), p(4, 3)));
        assert!(!reaches(p(4, 2), p(4, 3)));
        assert!(!reaches(p(3, 9), p(4, 3)));
    }

    #[test]
    fn a_tail_is_one_chain_on_the_head() {
        let head = p(3, 7);
        let ok = [append(1, head), append(2, p(4, 1))];
        let l = l(head);
        assert_eq!(chain(&tail(4), "counter/a", &l, head, &ok), Ok(()));
        assert!(chain(&tail(4), "counter/a", &l, p(4, 6), &ok).is_err());
        let gap = [append(1, head), append(3, p(4, 2))];
        assert!(chain(&tail(4), "counter/a", &l, head, &gap).is_err());
        assert!(chain(&tail(5), "counter/a", &l, head, &ok).is_err());
        assert!(chain(&tail(4), "counter/b", &l, head, &ok).is_err());
        assert_eq!(chain(&tail(4), "counter/a", &l, head, &[]), Ok(()));
    }

    /// A listing whose restore ends at `at`: one snapshot there.
    fn l(at: Position) -> Listing {
        Listing {
            segments: vec![],
            snapshots: (at != Position::default())
                .then_some(SegmentId {
                    generation: at.generation,
                    txid: at.txid,
                })
                .into_iter()
                .collect(),
        }
    }

    /// A listing of one chain of segments, `(generation, txid)` each the
    /// child of the one before, from the empty database.
    fn segments(chain: &[(u64, u64)]) -> Listing {
        let mut parent = 0;
        Listing {
            segments: chain
                .iter()
                .map(|&(generation, txid)| {
                    let s = Segment {
                        id: SegmentId { generation, txid },
                        parent_generation: parent,
                    };
                    parent = generation;
                    s
                })
                .collect(),
            snapshots: vec![],
        }
    }

    /// Calls answered from fixed values, recording their order.
    struct Script {
        head: Vec<Listing>,
        seal: Vec<Result<Sealed, Silence>>,
        fail_upload: Option<usize>,
        log: Vec<String>,
    }
    impl TailCalls for Script {
        async fn listing(&mut self) -> Result<Listing, String> {
            self.log.push("head".into());
            Ok(self.head.remove(0))
        }
        async fn seal(&mut self, _: &Tail, head: Position) -> Result<Sealed, Silence> {
            self.log
                .push(format!("seal {}:{}", head.generation, head.txid));
            self.seal.remove(0)
        }
        async fn upload(&mut self, a: &Append) -> Result<(), String> {
            self.log.push(format!("upload {}", a.segment.txid));
            if self.fail_upload == Some(a.segment.txid as usize) {
                return Err("stopped".into());
            }
            Ok(())
        }
        async fn landed(&mut self, _: &Tail, at: Position) -> Result<(), Silence> {
            self.log.push(format!("landed {}", at.txid));
            Ok(())
        }
        fn started(&mut self, _: &Tail, head: Position, entries: usize) {
            self.log.push(format!(
                "started {}:{} {entries}",
                head.generation, head.txid
            ));
        }
    }

    fn block<F: Future>(f: F) -> F::Output {
        futures_util::FutureExt::now_or_never(f).expect("no real waits")
    }

    #[test]
    fn a_resolution_seals_uploads_in_order_tells_and_marks_last() {
        let head = p(3, 7);
        let mut s = Script {
            head: vec![l(p(3, 6)), l(head)],
            seal: vec![
                Ok(Sealed::Behind),
                Ok(Sealed::Tail(vec![append(1, head), append(2, p(4, 1))])),
            ],
            fail_upload: None,
            log: vec![],
        };
        let mut marked = false;
        let out = block(resolve(&tail(4), "counter/a", &mut s, || {
            marked = true;
            Ok(())
        }));
        assert_eq!(
            out,
            Ok(Resolved::Uploaded {
                count: 2,
                top: p(4, 2),
                landed: true
            })
        );
        assert!(marked);
        assert_eq!(
            s.log,
            [
                "head",
                "seal 3:6",
                "head",
                "seal 3:7",
                "started 3:7 2",
                "upload 1",
                "upload 2",
                "landed 2"
            ]
        );
    }

    #[test]
    fn a_covered_tail_asks_nobody_and_failures_keep_it() {
        let mut s = Script {
            head: vec![l(p(5, 1))],
            seal: vec![],
            fail_upload: None,
            log: vec![],
        };
        assert_eq!(
            block(resolve(&tail(4), "counter/a", &mut s, || Ok(()))),
            Ok(Resolved::Covered { head: p(5, 1) })
        );
        assert_eq!(s.log, ["head"]);
        // Silent, behind three times, a failed upload, a lapse: unresolved,
        // and the hold never marked.
        let head = p(3, 7);
        let cases: Vec<(Script, Unresolved)> = vec![
            (
                Script {
                    head: vec![l(head)],
                    seal: vec![Err(Silence::OtherStore)],
                    fail_upload: None,
                    log: vec![],
                },
                Unresolved::Silent(Silence::OtherStore),
            ),
            (
                Script {
                    head: vec![l(head), l(head), l(head)],
                    seal: vec![Ok(Sealed::Behind), Ok(Sealed::Behind), Ok(Sealed::Behind)],
                    fail_upload: None,
                    log: vec![],
                },
                Unresolved::Behind,
            ),
            (
                Script {
                    head: vec![l(head)],
                    seal: vec![Ok(Sealed::Tail(vec![append(1, head), append(2, p(4, 1))]))],
                    fail_upload: Some(2),
                    log: vec![],
                },
                Unresolved::Bucket("stopped".into()),
            ),
        ];
        for (mut s, expected) in cases {
            let out = block(resolve(&tail(4), "counter/a", &mut s, || {
                panic!("marked unresolved")
            }));
            assert_eq!(out, Err(expected));
            assert!(
                !s.log.iter().any(|l| l.starts_with("landed")),
                "{:?}",
                s.log
            );
        }
        let mut s = Script {
            head: vec![l(head)],
            seal: vec![Ok(Sealed::Tail(vec![]))],
            fail_upload: None,
            log: vec![],
        };
        assert_eq!(
            block(resolve(&tail(4), "counter/a", &mut s, || Err(Late))),
            Err(Unresolved::Late)
        );
    }

    /// An earlier owner's late segment landed on the position the tenure was
    /// restored from: the head is of an earlier generation, and what the
    /// store returns builds on the base below it. Uploaded once the base is
    /// on a listed chain; a listing without the base is listed again.
    #[test]
    fn a_tail_on_a_base_below_a_late_segment_of_an_earlier_generation() {
        let tail = tail(2);
        let entries = |actor: &str| {
            vec![
                Append {
                    actor: actor.into(),
                    generation: 2,
                    segment: p(2, 9),
                    parent: p(1, 8),
                    bytes: vec![9],
                },
                Append {
                    actor: actor.into(),
                    generation: 2,
                    segment: p(2, 10),
                    parent: p(2, 9),
                    bytes: vec![10],
                },
            ]
        };
        let full: Vec<(u64, u64)> = (1..=9).map(|t| (1, t)).collect();
        let mut s = Script {
            // First a listing that holds only a snapshot at the late
            // segment: the base is not on it.
            head: vec![l(p(1, 9)), segments(&full)],
            seal: vec![
                Ok(Sealed::Tail(entries("counter/a"))),
                Ok(Sealed::Tail(entries("counter/a"))),
            ],
            fail_upload: None,
            log: vec![],
        };
        let out = block(resolve(&tail, "counter/a", &mut s, || Ok(())));
        assert_eq!(
            out,
            Ok(Resolved::Uploaded {
                count: 2,
                top: p(2, 10),
                landed: true
            })
        );
        assert_eq!(
            s.log,
            [
                "head",
                "seal 1:9",
                "head",
                "seal 1:9",
                "started 1:9 2",
                "upload 9",
                "upload 10",
                "landed 10"
            ]
        );
        // A base the listed chain does not hold below a head of the tail's
        // own generation is no chain.
        let own = segments(&[(1, 1), (2, 2)]);
        assert!(matches!(
            chain(&tail, "counter/a", &own, p(2, 2), &entries("counter/a")),
            Err(Chain::Broken(_))
        ));
        // Another actor's segments are no chain either.
        let full = segments(&full);
        assert!(matches!(
            chain(&tail, "counter/a", &full, p(1, 9), &entries("counter/b")),
            Err(Chain::Broken(_))
        ));
        assert_eq!(
            chain(&tail, "counter/a", &full, p(1, 9), &entries("counter/a")),
            Ok(())
        );
    }

    #[test]
    fn a_seal_answer_from_the_named_store_only() {
        let store = StoreId([7; 16]);
        let other = StoreId([8; 16]);
        assert_eq!(
            sealed(
                Message::Tail {
                    store,
                    entries: vec![]
                },
                store
            ),
            Ok(Sealed::Tail(vec![]))
        );
        assert_eq!(sealed(Message::Failed { store }, store), Ok(Sealed::Behind));
        assert_eq!(
            sealed(Message::Failed { store: other }, store),
            Err(Silence::OtherStore)
        );
        assert_eq!(
            sealed(
                Message::Tail {
                    store: other,
                    entries: vec![]
                },
                store
            ),
            Err(Silence::OtherStore)
        );
        assert!(matches!(
            sealed(Message::Held { store }, store),
            Err(Silence::Failed(_))
        ));
    }

    /// A bucket of one record, for [`accept_loss`].
    #[derive(Default)]
    struct One(std::sync::Mutex<Option<(Vec<u8>, u64)>>);
    impl Bucket for One {
        async fn get(
            &self,
            _: &str,
        ) -> Result<Option<(Vec<u8>, crate::lease::Version)>, BucketError> {
            Ok(self
                .0
                .lock()
                .unwrap()
                .clone()
                .map(|(b, v)| (b, crate::lease::Version(v.to_string()))))
        }
        async fn create(&self, _: &str, _: Vec<u8>) -> Result<crate::lease::Version, BucketError> {
            unreachable!()
        }
        async fn replace(
            &self,
            _: &str,
            body: Vec<u8>,
            expected: &crate::lease::Version,
        ) -> Result<crate::lease::Version, BucketError> {
            let mut o = self.0.lock().unwrap();
            let v = o.as_ref().map_or(0, |(_, v)| *v);
            if v.to_string() != expected.0 {
                return Err(BucketError::Conflict);
            }
            *o = Some((body, v + 1));
            Ok(crate::lease::Version((v + 1).to_string()))
        }
    }

    fn record(holder: Option<(&str, &str)>, witness: bool, tail_gen: Option<u64>) -> OwnerRecord {
        OwnerRecord {
            holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
            generation: 6,
            recorded: Some(RecordedHead {
                head: Head::Known {
                    generation: 5,
                    txid: 3,
                    checksum: 9,
                },
                set_at: 6,
                completeness: crate::recorded_head::Completeness::LowerBound,
                idle_since_ms: None,
                witness: witness.then(|| Witness {
                    node: NodeName::new("w").unwrap(),
                    store: RecordStore([7; 16]),
                }),
                tail: tail_gen.map(tail),
            }),
        }
    }

    #[test]
    fn accepting_a_loss_clears_both_fields_and_the_head_one_generation_up() {
        for (r, generation) in [
            (record(Some(("a", "i")), true, None), 6),
            (record(None, false, Some(4)), 4),
        ] {
            let bucket = One(std::sync::Mutex::new(Some((r.encode(), 1))));
            let out = block(accept_loss(&bucket, "k", |_| true, async |_, _| Ok(true))).unwrap();
            assert_eq!(
                out,
                Loss::Accepted(GivenUp {
                    node: NodeName::new("w").unwrap(),
                    store: RecordStore([7; 16]),
                    generation,
                    written_at: 7,
                })
            );
            let after = OwnerRecord::decode(&bucket.0.lock().unwrap().clone().unwrap().0).unwrap();
            assert_eq!(after.holder, None);
            assert_eq!(after.generation, 7);
            assert_eq!(after.recorded, Some(RecordedHead::UNKNOWN));
            assert!(!after.carries());
            // Again: nothing left to give up.
            assert_eq!(
                block(accept_loss(&bucket, "k", |_| true, async |_, _| Ok(true))).unwrap(),
                Loss::NoPointer
            );
        }
        // A live holder is left alone; another node's pointer too.
        let held = record(Some(("a", "i")), true, None);
        let bucket = One(std::sync::Mutex::new(Some((held.encode(), 1))));
        assert_eq!(
            block(accept_loss(&bucket, "k", |_| true, async |_, _| Ok(false))).unwrap(),
            Loss::Held { node: "a".into() }
        );
        assert_eq!(
            block(accept_loss(&bucket, "k", |_| false, async |_, _| Ok(true))).unwrap(),
            Loss::NotNamed
        );
        assert_eq!(
            OwnerRecord::decode(&bucket.0.lock().unwrap().clone().unwrap().0),
            Some(held)
        );
        assert_eq!(
            block(accept_loss(
                &One::default(),
                "k",
                |_| true,
                async |_, _| Ok(true)
            ))
            .unwrap(),
            Loss::Absent
        );
    }
}
