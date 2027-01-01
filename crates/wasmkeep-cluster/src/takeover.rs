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
//!   A store that gives no answer that counts ([`Silence`]: none in time, an
//!   error, another store's) has one stand-in: what this very process
//!   kept of the tenure, if it was the owner ([`crate::owner_tail`]).
//! - [`accept_loss`]: the operator's write that gives a pointer up, one
//!   generation up, naming nobody, with neither field and no recorded head;
//!   [`accept_loss_by_record`], the one that keeps the head and stamp if the
//!   bucket has them, in an app that goes by its records (ADR 0068).
//!
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::future::Future;

use crate::hold_cell::Late;
use crate::lease::{Bucket, BucketError};
use crate::local_heads::Requirement;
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

/// Whether a hold may tell a store where the bucket is at `at`, for its
/// tenure `generation`, before its level comes back there or a second
/// write of its record names it: `at` is of the tenure's own generation,
/// or the store's node announces `witness` now (`announces`, read from the
/// live view at each action, never kept): one started again without the
/// witness answers no such call.
pub fn opens(generation: u64, at: Position, announces: bool) -> bool {
    at.generation == generation || announces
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
    /// What this process kept of the tenure that `tail` names, its own, as a
    /// store would answer a seal at `head` ([`crate::owner_tail`]): asked only
    /// when the store named gives no answer that counts ([`Silence`]).
    /// With it, whether the store may hold a write after these that was never
    /// acknowledged ([`crate::owner_tail::Kept::more`]).
    /// `None`: nothing. By default nothing is.
    fn kept(&mut self, tail: &Tail, head: Position) -> Option<(Sealed, bool)> {
        let _ = (tail, head);
        None
    }
    /// Whether the actor's record, read now, still carries `tail`: asked
    /// once before the first upload of what this process kept.
    fn carried(&mut self, tail: &Tail) -> impl Future<Output = Result<bool, String>> + Send {
        let _ = tail;
        async { Ok(false) }
    }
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
        /// Whether they are what this process kept, its witness silent.
        kept: bool,
        /// Then, whether that witness may hold a write after them that was
        /// never acknowledged. The restore is without it. So the hold writes
        /// its record anew, without the tail, before its actor runs: a later
        /// hold that asked the witness would bring the write back after this
        /// one's reads did not show it.
        more: bool,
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
    /// The record, read again, carries the tail no more: what this process
    /// kept is not uploaded.
    Moved,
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
            Self::Moved => f.write_str("the record carries the tail no more"),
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
    /// What this process kept is looked at before rule 6.
    KeptBeforeCovered,
    /// The record is not read again before what this process kept is
    /// uploaded.
    KeptUnchecked,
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
    let (head, entries, kept, more) = loop {
        let listing = calls.listing().await.map_err(Unresolved::Bucket)?;
        let head = listed_head(&listing).map_err(Unresolved::Bucket)?;
        #[cfg(madsim)]
        let covers = covered(tail, head)
            || (fault == Fault::CoveredAtItsGeneration && head.generation == tail.generation);
        #[cfg(madsim)]
        let covers =
            covers && !(fault == Fault::KeptBeforeCovered && calls.kept(tail, head).is_some());
        #[cfg(not(madsim))]
        let covers = covered(tail, head);
        if covers {
            mark().map_err(|_| Unresolved::Late)?;
            return Ok(Resolved::Covered { head });
        }
        // The witness first, at each takeover: what this process kept is for
        // one whose answer counts as none.
        let (sealed, kept, more) = match calls.seal(tail, head).await {
            Ok(sealed) => (sealed, false, false),
            Err(silence) => match calls.kept(tail, head) {
                Some((sealed, more)) => (sealed, true, more),
                None => return Err(Unresolved::Silent(silence)),
            },
        };
        match sealed {
            Sealed::Tail(entries) => match chain(tail, actor, &listing, head, &entries) {
                Ok(()) => break (head, entries, kept, more),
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
    #[cfg(madsim)]
    let check = kept && fault != Fault::KeptUnchecked;
    #[cfg(not(madsim))]
    let check = kept;
    if check && !calls.carried(tail).await.map_err(Unresolved::Bucket)? {
        return Err(Unresolved::Moved);
    }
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
    // A silent store is not waited for again: its own sweep reads the record.
    if !entries.is_empty() && !landed && !kept {
        landed = calls.landed(tail, top).await.is_ok();
    }
    let _ = fault;
    mark().map_err(|_| Unresolved::Late)?;
    Ok(Resolved::Uploaded {
        count: entries.len(),
        top,
        landed,
        kept,
        more,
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
    /// What the record says of the history now.
    pub head: Kept,
}

/// The recorded head after an accepted loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kept {
    /// As it was, stamp included: the bucket has it.
    Recorded,
    /// The last one that the bucket confirmed to the hold whose writes were given up, by the
    /// same stamp: the recorded one was on the witness only.
    InBucket,
    /// None.
    Unknown,
}

/// What [`accept_loss`] did to one record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Loss {
    /// Written: the record names nobody, one generation up, with neither
    /// field. Its recorded head is unknown, or one that the bucket has ([`GivenUp::head`]).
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
    /// The history that is listed is not whole, so nobody can say what the bucket has of it
    /// (why). Left alone: what would be given up may be what it lacks.
    NotWhole(String),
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

/// [`loss_accepted`] in an app that goes by its records (ADR 0068, section 4): what the
/// store alone had goes, and the record says of which generation. The stamp stays on a head
/// that the bucket has, by `listing`: the recorded one, or else the last one that the bucket
/// confirmed to the hold whose writes these were. Then what a hold of before left on its way
/// is still not of the history. With neither the head is unknown, or no hold would ever
/// reach it. `None` as [`loss_accepted`].
///
/// # Errors
/// What is listed is no history that can be restored.
pub fn loss_accepted_by_record(
    record: &OwnerRecord,
    listing: &Listing,
) -> Result<Option<(OwnerRecord, Kept)>, crate::replication::PlanError> {
    let (Some((_, _, given_up)), Some(written)) = (pointer(record), loss_accepted(record)) else {
        return Ok(None);
    };
    let recorded = Requirement::of_record(record);
    let in_bucket = recorded.and_then(|r| r.without_the_witness());
    let (mut kept, mut broken) = ((None, Kept::Unknown), None);
    for (head, which) in [(recorded, Kept::Recorded), (in_bucket, Kept::InBucket)] {
        let Some(head) = head else { continue };
        match crate::ancestry::has_head(listing.clone(), &head) {
            Ok(true) => {
                (kept, broken) = ((Some(head), which), None);
                break;
            }
            Ok(false) => {}
            // It may be what a hold of before left on its way that breaks off: the other
            // head can still leave that out.
            Err(why) => broken = Some(why),
        }
    }
    if let Some(why) = broken {
        return Err(why);
    }
    let recorded = RecordedHead {
        loss_accepted: Some(given_up),
        in_bucket: None,
        ..Requirement::stored(kept.0, false, None)
    };
    let recorded = Some(recorded);
    Ok(Some((
        OwnerRecord {
            recorded,
            ..written
        },
        kept.1,
    )))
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

/// A store that an actor's takeover asks before it restores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Awaited {
    /// The witness's node.
    pub node: NodeName,
    /// Its store.
    pub store: RecordStore,
    /// The generation whose writes it may have.
    pub generation: u64,
}

/// Whom the actor of `record` waits for, or will at its next event: its record
/// points at a store that may have writes the bucket lacks, and nobody live
/// holds it (`holder_live`, of the process the record names). An actor that is
/// held asks its witness for nothing.
pub fn awaited(record: &OwnerRecord, holder_live: bool) -> Option<Awaited> {
    if record.holder.is_some() && holder_live {
        return None;
    }
    pointer(record).map(|(node, store, generation)| Awaited {
        node,
        store,
        generation,
    })
}

/// Whether `record`, the actor's ownership record as read now, shows that
/// no takeover will ask a store for the actor's tenure at `generation`
/// again (ADR 0046, amendment of 2026-12-23), so that what a store still
/// holds of it is read by nobody:
///
/// - the tenure ended: a later one was acquired, or the record is the
///   tenure's own release;
/// - and the record points at no store for it or an earlier one. A record
///   loses such a pointer in three ways only: the backlog landed (rule 5),
///   a takeover resolved the tail and verified its restore (rules 2 and
///   3), or an operator accepted the loss.
///
/// Neither is undone: generations only rise, and a pointer is only ever
/// copied from the record before. A tenure still held at `generation`, or
/// one whose tail any later record still carries, is not over: its bytes
/// may be the only copy of acknowledged writes.
pub fn tenure_over(record: &OwnerRecord, generation: u64) -> bool {
    let ended = record.generation > generation
        || (record.generation == generation && record.holder.is_none());
    ended && pointer(record).is_none_or(|(_, _, of)| of > generation)
}

/// Whether the next takeover of the actor of `record` asks the store `store` of
/// `node` for the actor's tenure at `generation`: then what the store holds of it
/// may be writes that the bucket lacks. Never of a tenure that is over
/// ([`tenure_over`]) once its holder went.
pub fn owed_to(record: &OwnerRecord, node: &str, store: StoreId, generation: u64) -> bool {
    pointer(record)
        .is_some_and(|(n, s, of)| n.as_str() == node && s.0 == store.0 && of == generation)
}

/// Why nothing asks a store for a tenure any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Over {
    /// The record moved on and points at none of it ([`tenure_over`]): its
    /// writes reached the bucket, or a loss was accepted that the record no
    /// longer shows.
    Record,
    /// As [`Over::Record`], and the record says that the tenure's writes were
    /// given up ([`loss_accepted_by_record`]), or still has the unknown head
    /// that an accepted loss leaves ([`loss_accepted`]), kept until a hold's
    /// restore is verified and released: the bucket may never have held
    /// what the store does.
    LossAccepted,
    /// The actor's record was removed ([`removed_over`]).
    Removed,
}

/// [`tenure_over`], with why.
pub fn over(record: &OwnerRecord, generation: u64) -> Option<Over> {
    tenure_over(record, generation).then(|| {
        let lost = record.recorded.as_ref().is_some_and(|r| {
            r.loss_accepted == Some(generation) || r.head == crate::recorded_head::Position::Unknown
        });
        if record.generation > generation && lost {
            Over::LossAccepted
        } else {
            Over::Record
        }
    })
}

/// Whether the tenure at `generation` of an actor that has no ownership
/// record, though it had one at `generation`, is over (ADR 0046, amendment
/// of 2026-12-23): the app's generation floor, read too, is `floor`, at or
/// above it.
///
/// A record that is gone once is gone for good with its pointer: the next
/// one is written over nothing, and carries no tail. Only a removal (ADR
/// 0054, which takes a record with no pointer), a whole-app restore or a
/// delete of the app takes one away. The floor is a second witness of that:
/// a removal raises it to the record's generation before it writes its
/// mark, and a floor that is not there says that the state was not removed
/// by one, or not read where it is. An unreadable record is not an absent
/// one, and neither is a mark.
pub fn removed_over(floor: u64, generation: u64) -> bool {
    floor >= generation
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
    let nothing = async || Ok(Listing::default());
    give_up(bucket, key, names, holder_free, false, nothing).await
}

/// [`accept_loss`] in an app that goes by its records, whose gate is open
/// ([`crate::upgrade::history_by_record`]): it writes [`loss_accepted_by_record`].
///
/// `listed` lists the actor's whole history, after the record was read. The write is
/// conditional on what was read before it: a hold that began meanwhile makes this
/// [`Loss::Changed`].
///
/// # Errors
/// The bucket did not answer, for the listing too: nothing known to be written.
pub async fn accept_loss_by_record<B: Bucket>(
    bucket: &B,
    key: &str,
    names: impl FnOnce(&OwnerRecord) -> bool,
    holder_free: impl AsyncFnOnce(&str, &str) -> Result<bool, BucketError>,
    listed: impl AsyncFnOnce() -> Result<Listing, BucketError>,
) -> Result<Loss, BucketError> {
    give_up(bucket, key, names, holder_free, true, listed).await
}

async fn give_up<B: Bucket>(
    bucket: &B,
    key: &str,
    names: impl FnOnce(&OwnerRecord) -> bool,
    holder_free: impl AsyncFnOnce(&str, &str) -> Result<bool, BucketError>,
    by_record: bool,
    listed: impl AsyncFnOnce() -> Result<Listing, BucketError>,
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
    let (Some(mut written), Some((node, store, generation))) =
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
    let mut head = Kept::Unknown;
    if by_record {
        match loss_accepted_by_record(&record, &listed().await?) {
            Ok(Some(kept)) => (written, head) = kept,
            Ok(None) => return Ok(Loss::NoPointer),
            Err(why) => return Ok(Loss::NotWhole(why.to_string())),
        }
    }
    match bucket.replace(key, written.encode(), &version).await {
        Ok(_) => Ok(Loss::Accepted(GivenUp {
            node,
            store,
            generation,
            written_at: written.generation,
            head,
        })),
        Err(BucketError::Conflict) => Ok(Loss::Changed),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
